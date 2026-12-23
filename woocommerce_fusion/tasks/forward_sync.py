"""Forward-only WooCommerce order synchronization guardrails.

This module deliberately fails closed.  It is the single policy boundary for
order writes made by the Fusion integration and is also used by the legacy
woocommerceconnector order writer.

Only orders whose WooCommerce ``date_created_gmt`` is strictly after the
activation cutoff may create ERPNext synchronization records or receive an
outbound write.  The module never attempts to repair, replay, or mutate an
order that falls before the cutoff.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from contextlib import contextmanager
from datetime import datetime, timezone
from typing import Any, Dict, Iterator, Optional

import frappe


CONTROL_DOCTYPE = "WooCommerce Integration Settings"
EVENT_DOCTYPE = "WooCommerce Forward Sync Event"
RELEASE_ID = "woo-forward-only-20260822-r2"
CONTROL_STATE_DISABLED = "Disabled"
CONTROL_STATE_ARMED = "Armed"
CONTROL_STATE_ACTIVE = "Active"
CONTROL_STATE_BLOCKED = "Blocked"
LOCK_TIMEOUT_SECONDS = 900
MAX_EVENT_ATTEMPTS = 4
MAX_FORWARD_ORDERS_PER_CYCLE = 500
RETRY_DELAYS_SECONDS = (300, 900, 3600)
UTC = timezone.utc
UTC_FORMATS = (
	"%Y-%m-%dT%H:%M:%S.%fZ",
	"%Y-%m-%dT%H:%M:%SZ",
	"%Y-%m-%dT%H:%M:%S.%f",
	"%Y-%m-%dT%H:%M:%S",
)
ORDER_PATH_RE = re.compile(r"(?:^|/)orders/(\d+)(?:/|$)")

logger = logging.getLogger("woocommerce_forward")
_UNSET = object()


class ForwardSyncError(Exception):
	"""Base error carrying a safe, non-sensitive reason code."""

	def __init__(self, reason: str):
		self.reason = reason
		super().__init__(reason)


class ForwardSyncNoop(ForwardSyncError):
	"""A job was safely rejected without touching ERPNext or WooCommerce."""


class ForwardSyncBlocked(ForwardSyncError):
	"""A future synchronization cannot proceed safely and must fail closed."""


class ForwardSyncRemoteError(ForwardSyncError):
	"""A bounded remote read/write did not produce a safe result."""


def _safe_log(reason: str, *, server: str = "", order_id: Any = "", method: str = "") -> None:
	"""Emit only operational metadata; never include documents or payloads."""
	try:
		logger.warning(
			"forward_sync reason=%s server=%s order_id=%s method=%s",
			reason,
			server or "redacted",
			str(order_id) if order_id != "" else "redacted",
			method or "redacted",
		)
	except Exception:
		# Observability must never turn a fail-closed decision into a retry storm.
		pass


def _parse_utc(value: Any, fieldname: str) -> datetime:
	if not isinstance(value, str) or not value:
		raise ForwardSyncBlocked(f"INVALID_UTC_{fieldname.upper()}")
	for fmt in UTC_FORMATS:
		try:
			return datetime.strptime(value, fmt).replace(tzinfo=UTC)
		except ValueError:
			continue
	raise ForwardSyncBlocked(f"INVALID_UTC_{fieldname.upper()}")


def format_utc(value: datetime) -> str:
	if value.tzinfo is None:
		value = value.replace(tzinfo=UTC)
	return value.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def format_woocommerce_gmt_query(value: Any, fieldname: str = "gmt_query") -> str:
	"""Format a UTC value for WooCommerce's dates_are_gmt query parser.

	The live WooCommerce endpoint treats an ISO timestamp with a trailing ``Z``
	and ``dates_are_gmt=true`` as an incompatible filter and returns no rows.
	Keep the value UTC internally, but send a GMT wall-clock timestamp without a
	time-zone suffix on list queries.
	"""
	if isinstance(value, datetime):
		parsed = value if value.tzinfo is not None else value.replace(tzinfo=UTC)
	else:
		parsed = _parse_utc(value, fieldname)
	return parsed.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%S")


def normalize_utc(value: Any, fieldname: str) -> str:
	return format_utc(_parse_utc(value, fieldname))


def verified_utc_now() -> datetime:
	"""Require the host and MariaDB UTC clocks to agree before activation/use."""
	host_now = datetime.now(UTC)
	try:
		db_value = frappe.db.sql("SELECT UTC_TIMESTAMP(6)", as_list=True)[0][0]
	except Exception as err:
		raise ForwardSyncBlocked("UTC_DATABASE_CLOCK_UNAVAILABLE") from err

	if isinstance(db_value, datetime):
		db_now = db_value.replace(tzinfo=UTC)
	else:
		try:
			db_now = datetime.fromisoformat(str(db_value)).replace(tzinfo=UTC)
		except ValueError as err:
			raise ForwardSyncBlocked("UTC_DATABASE_CLOCK_INVALID") from err

	if abs((host_now - db_now).total_seconds()) > 5:
		raise ForwardSyncBlocked("UTC_CLOCKS_DISAGREE")
	return db_now


def _single_values() -> Dict[str, Any]:
	fields = (
		"forward_sync_state",
		"forward_activation_cutoff_utc",
		"forward_cursor_modified_gmt",
		"forward_cursor_order_id",
		"forward_release_id",
		"forward_pending_cycle_id",
		"forward_pending_high_water_modified_gmt",
		"forward_pending_high_water_order_id",
	)
	values: Dict[str, Any] = {}
	try:
		for fieldname in fields:
			values[fieldname] = frappe.db.get_single_value(CONTROL_DOCTYPE, fieldname, cache=False)
	except Exception as err:
		# This is expected during the guarded deployment window before metadata is migrated.
		raise ForwardSyncBlocked("CONTROL_SCHEMA_UNAVAILABLE") from err
	return values


def read_control(*, require_active: bool = True) -> Dict[str, Any]:
	values = _single_values()
	state = values.get("forward_sync_state") or CONTROL_STATE_DISABLED
	values["forward_sync_state"] = state
	if state not in {
		CONTROL_STATE_DISABLED,
		CONTROL_STATE_ARMED,
		CONTROL_STATE_ACTIVE,
		CONTROL_STATE_BLOCKED,
	}:
		raise ForwardSyncBlocked("CONTROL_STATE_INVALID")

	if require_active and state != CONTROL_STATE_ACTIVE:
		raise ForwardSyncBlocked("CONTROL_NOT_ACTIVE")

	cutoff = values.get("forward_activation_cutoff_utc")
	if state == CONTROL_STATE_ACTIVE:
		if not values.get("forward_release_id") or values.get("forward_release_id") != RELEASE_ID:
			raise ForwardSyncBlocked("CONTROL_RELEASE_MISMATCH")
		_parse_utc(cutoff, "activation_cutoff")
		cursor = values.get("forward_cursor_modified_gmt")
		_parse_utc(cursor, "cursor_modified")
		if int(values.get("forward_cursor_order_id") or 0) < 0:
			raise ForwardSyncBlocked("CURSOR_ORDER_ID_INVALID")
		pending_cycle = values.get("forward_pending_cycle_id")
		pending_high_water = values.get("forward_pending_high_water_modified_gmt")
		if pending_cycle and pending_high_water:
			_parse_utc(pending_high_water, "pending_high_water")

	return values


def _set_control(values: Dict[str, Any]) -> None:
	try:
		frappe.db.set_value(
			CONTROL_DOCTYPE,
			CONTROL_DOCTYPE,
			values,
			update_modified=False,
		)
	except Exception as err:
		raise ForwardSyncBlocked("CONTROL_WRITE_FAILED") from err


def arm_forward_sync() -> Dict[str, str]:
	"""Arm this release without allowing any order activity yet."""
	values = read_control(require_active=False)
	if values.get("forward_sync_state") not in {CONTROL_STATE_DISABLED, CONTROL_STATE_ARMED}:
		raise ForwardSyncBlocked("CONTROL_NOT_ARMABLE")
	_set_control(
		{
			"forward_sync_state": CONTROL_STATE_ARMED,
			"forward_release_id": RELEASE_ID,
			"forward_pending_cycle_id": None,
			"forward_pending_high_water_modified_gmt": None,
			"forward_pending_high_water_order_id": 0,
		}
	)
	frappe.db.commit()
	return {"state": CONTROL_STATE_ARMED, "release_id": RELEASE_ID}


def activate_forward_sync() -> Dict[str, str]:
	"""Set the one-time UTC cutoff and initialize the forward cursor atomically.

	This function is intentionally not called by a hook or scheduler.  It must
	be invoked only after every order-capable process has been verified on this
	release and all old workers are gone.
	"""
	values = read_control(require_active=False)
	if values.get("forward_sync_state") != CONTROL_STATE_ARMED:
		raise ForwardSyncBlocked("CONTROL_NOT_ARMED")
	if values.get("forward_release_id") != RELEASE_ID:
		raise ForwardSyncBlocked("CONTROL_RELEASE_MISMATCH")

	cutoff = format_utc(verified_utc_now())
	_set_control(
		{
			"forward_sync_state": CONTROL_STATE_ACTIVE,
			"forward_activation_cutoff_utc": cutoff,
			"forward_cursor_modified_gmt": cutoff,
			"forward_cursor_order_id": 0,
			"forward_pending_cycle_id": None,
			"forward_pending_high_water_modified_gmt": None,
			"forward_pending_high_water_order_id": 0,
			"forward_release_id": RELEASE_ID,
		}
	)
	frappe.db.commit()
	return {"state": CONTROL_STATE_ACTIVE, "release_id": RELEASE_ID, "cutoff_utc": cutoff}


def block_forward_sync(reason: str) -> None:
	"""Explicit operator-controlled fail-closed state; never called automatically."""
	values = read_control(require_active=False)
	if values.get("forward_sync_state") == CONTROL_STATE_ACTIVE:
		_set_control({"forward_sync_state": CONTROL_STATE_BLOCKED})
		frappe.db.commit()
	_safe_log(reason)


def activate_recovery_release(expected_cursor_utc: str, expected_pending_cycle_id: str) -> Dict[str, str]:
	"""Activate this release without moving the approved forward cursor.

	This operator-only transition is deliberately narrow: it requires the
	forward poller to be blocked, verifies the existing cutoff/cursor/pending
	cycle, clears only the obsolete pending-cycle fields, and changes no order,
	event, queue, payment, stock, or synchronization record.
	"""
	values = read_control(require_active=False)
	if values.get("forward_sync_state") != CONTROL_STATE_BLOCKED:
		raise ForwardSyncBlocked("CONTROL_NOT_BLOCKED")
	cutoff = normalize_utc(values.get("forward_activation_cutoff_utc"), "activation_cutoff")
	cursor = normalize_utc(values.get("forward_cursor_modified_gmt"), "cursor_modified")
	if cursor != normalize_utc(expected_cursor_utc, "expected_cursor"):
		raise ForwardSyncBlocked("RECOVERY_CURSOR_MISMATCH")
	if (values.get("forward_pending_cycle_id") or "") != (expected_pending_cycle_id or ""):
		raise ForwardSyncBlocked("RECOVERY_PENDING_CYCLE_MISMATCH")

	_set_control(
		{
			"forward_sync_state": CONTROL_STATE_ACTIVE,
			"forward_release_id": RELEASE_ID,
			"forward_pending_cycle_id": None,
			"forward_pending_high_water_modified_gmt": None,
			"forward_pending_high_water_order_id": 0,
		}
	)
	frappe.db.commit()
	return {"state": CONTROL_STATE_ACTIVE, "release_id": RELEASE_ID, "cutoff_utc": cutoff, "cursor_utc": cursor}


def order_created_after_cutoff(created_gmt: Any, cutoff_utc: Any) -> bool:
	return _parse_utc(created_gmt, "order_created") > _parse_utc(cutoff_utc, "activation_cutoff")


def guard_job_order(woocommerce_order: Any) -> Dict[str, Any]:
	"""Guard a child job before it may change an ERPNext business record."""
	control = read_control()
	created_gmt = getattr(woocommerce_order, "date_created_gmt", None)
	if not created_gmt:
		raise ForwardSyncNoop("ORDER_CREATION_GMT_MISSING")
	try:
		if not order_created_after_cutoff(created_gmt, control["forward_activation_cutoff_utc"]):
			raise ForwardSyncNoop("PRE_CUTOFF_NOOP")
	except ForwardSyncBlocked as err:
		raise ForwardSyncNoop(err.reason) from err
	return control


def _order_id_from_endpoint(endpoint: str) -> str:
	match = ORDER_PATH_RE.search(endpoint.split("?", 1)[0].strip("/"))
	return match.group(1) if match else ""


def _canonical(value: Any) -> str:
	return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def payload_hash(payload: Dict[str, Any]) -> str:
	return hashlib.sha256(_canonical(payload).encode("utf-8")).hexdigest()


def request_key(server: str, order_id: Any, snapshot_modified_gmt: str, payload: Dict[str, Any]) -> str:
	server_hash = hashlib.sha256(str(server).encode("utf-8")).hexdigest()[:10]
	return "fw-{0}-{1}-{2}".format(
		server_hash,
		str(order_id),
		payload_hash({"modified_gmt": snapshot_modified_gmt, "payload": payload})[:48],
	)


def _read_order(api_client: Any, order_id: Any) -> Dict[str, Any]:
	try:
		response = api_client.get(f"orders/{int(order_id)}")
	except Exception as err:
		raise ForwardSyncRemoteError("ORDER_READ_FAILED") from err
	if getattr(response, "status_code", None) != 200:
		raise ForwardSyncRemoteError(f"ORDER_READ_HTTP_{getattr(response, 'status_code', 'UNKNOWN')}")
	try:
		record = response.json()
	except Exception as err:
		raise ForwardSyncRemoteError("ORDER_READ_JSON_INVALID") from err
	if not isinstance(record, dict) or not record.get("id"):
		raise ForwardSyncRemoteError("ORDER_READ_SHAPE_INVALID")
	# Keep the complete order only in worker memory so Sales Order creation can
	# use this one verified GET. Callers must never log or persist this payload.
	return record


def ensure_current_order(
	api_client: Any,
	server: str,
	order_id: Any,
	snapshot: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
	control = read_control()
	snapshot = snapshot or {}
	snapshot_created = snapshot.get("date_created_gmt")
	if snapshot_created:
		try:
			if not order_created_after_cutoff(snapshot_created, control["forward_activation_cutoff_utc"]):
				raise ForwardSyncNoop("PRE_CUTOFF_NOOP")
		except ForwardSyncBlocked as err:
			raise ForwardSyncNoop(err.reason) from err

	current = _read_order(api_client, order_id)
	current_created = current.get("date_created_gmt")
	if not current_created:
		raise ForwardSyncBlocked("CURRENT_ORDER_CREATION_GMT_MISSING")
	if not order_created_after_cutoff(current_created, control["forward_activation_cutoff_utc"]):
		raise ForwardSyncNoop("PRE_CUTOFF_NOOP")

	if snapshot_created and normalize_utc(snapshot_created, "snapshot_created") != normalize_utc(
		current_created, "current_created"
	):
		raise ForwardSyncBlocked("ORDER_CREATION_VERSION_CHANGED")

	snapshot_modified = snapshot.get("date_modified_gmt")
	current_modified = current.get("date_modified_gmt")
	if not snapshot_modified or not current_modified:
		raise ForwardSyncBlocked("ORDER_MODIFIED_GMT_MISSING")
	if normalize_utc(snapshot_modified, "snapshot_modified") != normalize_utc(
		current_modified, "current_modified"
	):
		raise ForwardSyncBlocked("STALE_ORDER_SNAPSHOT")
	return current


def _event_values(request_key_value: str) -> Optional[Dict[str, Any]]:
	try:
		return frappe.db.get_value(
			EVENT_DOCTYPE,
			request_key_value,
			[
				"state",
				"attempts",
				"cycle_id",
				"server",
				"order_id",
				"order_created_gmt",
				"snapshot_modified_gmt",
				"job_id",
			],
			as_dict=True,
		)
	except Exception as err:
		raise ForwardSyncBlocked("EVENT_SCHEMA_UNAVAILABLE") from err


def _save_event(request_key_value: str, values: Dict[str, Any], *, commit: bool = False) -> None:
	try:
		existing = _event_values(request_key_value)
		if existing:
			frappe.db.set_value(EVENT_DOCTYPE, request_key_value, values, update_modified=True)
		else:
			doc_values = {
				"doctype": EVENT_DOCTYPE,
				"name": request_key_value,
				"request_key": request_key_value,
			}
			doc_values.update(values)
			frappe.get_doc(doc_values).insert(ignore_permissions=True, ignore_if_duplicate=True)
		if commit:
			frappe.db.commit()
	except ForwardSyncBlocked:
		raise
	except Exception as err:
		raise ForwardSyncBlocked("EVENT_WRITE_FAILED") from err


def mark_cycle_event(
	request_key_value: str,
	state: str,
	*,
	reason: Any = _UNSET,
	attempts: Any = _UNSET,
	job_id: Any = _UNSET,
	correlation_id: Any = _UNSET,
	payload_hash_value: Any = _UNSET,
	cycle_id: Any = _UNSET,
	server: Any = _UNSET,
	order_id: Any = _UNSET,
	order_created_gmt: Any = _UNSET,
	snapshot_modified_gmt: Any = _UNSET,
	http_status: Any = _UNSET,
	response_modified_gmt: Any = _UNSET,
	commit: bool = False,
) -> None:
	# Omitted fields are never written. This is the durability boundary that
	# prevents lifecycle updates from erasing server/GMT/order metadata.
	values: Dict[str, Any] = {"state": state}
	optional_values = {
		"reason_code": reason,
		"attempts": attempts,
		"job_id": job_id,
		"correlation_id": correlation_id,
		"payload_hash": payload_hash_value,
		"cycle_id": cycle_id,
		"server": server,
		"order_id": order_id,
		"order_created_gmt": order_created_gmt,
		"snapshot_modified_gmt": snapshot_modified_gmt,
		"http_status": http_status,
		"response_modified_gmt": response_modified_gmt,
	}
	for fieldname, value in optional_values.items():
		if value is not _UNSET:
			values[fieldname] = None if value == "" else value
	_save_event(request_key_value, values, commit=commit)


@contextmanager
def order_lock(server: str, order_id: Any) -> Iterator[None]:
	try:
		cache = frappe.cache()
		key = cache.make_key(f"woocommerce-forward-order-lock:{server}:{int(order_id)}")
		lock = cache.lock(key, timeout=LOCK_TIMEOUT_SECONDS, blocking_timeout=0.25)
		if not lock.acquire(blocking=True):
			raise ForwardSyncBlocked("ORDER_LOCK_BUSY")
	except ForwardSyncBlocked:
		raise
	except Exception as err:
		raise ForwardSyncBlocked("ORDER_LOCK_UNAVAILABLE") from err

	try:
		yield
	finally:
		try:
			if lock.owned():
				lock.release()
		except Exception:
			# The TTL remains the safety boundary if release fails.
			_safe_log("ORDER_LOCK_RELEASE_FAILED", server=server, order_id=order_id)


@contextmanager
def forward_job_context() -> Iterator[None]:
	previous = getattr(frappe.flags, "woocommerce_forward_sync_job", False)
	frappe.flags.woocommerce_forward_sync_job = True
	try:
		yield
	finally:
		frappe.flags.woocommerce_forward_sync_job = previous


def _safe_payload(record: Dict[str, Any], *, allow_status: bool) -> Dict[str, Any]:
	payload = dict(record or {})
	if "status" in payload and not allow_status:
		payload.pop("status", None)
	return {key: value for key, value in payload.items() if key in {"status", "line_items"}}


def _status_transition_is_safe(current_status: str, desired_status: str, allow_status: bool) -> None:
	if desired_status == current_status:
		raise ForwardSyncNoop("STATUS_ALREADY_CURRENT")
	if not allow_status:
		raise ForwardSyncBlocked("STATUS_WRITE_NOT_EXPLICIT")
	if desired_status == "pending" and current_status in {
		"processing",
		"completed",
		"ready-pickup",
		"pickup",
		"delivered",
		"processing-lp",
		"partial-shipped",
	}:
		raise ForwardSyncBlocked("ILLEGAL_STATUS_DOWNGRADE")


def _payload_matches(current: Dict[str, Any], payload: Dict[str, Any]) -> bool:
	for key in ("status", "line_items"):
		if key in payload and _canonical(current.get(key)) != _canonical(payload.get(key)):
			return False
	return True


def guarded_order_put(
	api_client: Any,
	server: str,
	order_id: Any,
	record: Dict[str, Any],
	*,
	snapshot: Optional[Dict[str, Any]] = None,
	allow_status: bool = False,
	business_event: str = "",
) -> Any:
	"""Perform a versioned, idempotent, future-only WooCommerce order PUT."""
	if not getattr(frappe.flags, "woocommerce_forward_sync_job", False) and not business_event:
		raise ForwardSyncBlocked("WRITE_CONTEXT_MISSING")

	payload = _safe_payload(record, allow_status=allow_status)
	if not payload:
		raise ForwardSyncNoop("NO_SAFE_ORDER_FIELDS")

	snapshot = snapshot or {}
	order_id = int(order_id)
	current = ensure_current_order(api_client, server, order_id, snapshot=snapshot)
	if "status" in payload:
		_status_transition_is_safe(str(current.get("status") or ""), str(payload["status"]), allow_status)

	modified_gmt = normalize_utc(snapshot.get("date_modified_gmt"), "snapshot_modified")
	request_key_value = request_key(server, order_id, modified_gmt, payload)
	correlation_id = request_key_value

	with order_lock(server, order_id):
		current = ensure_current_order(api_client, server, order_id, snapshot=snapshot)
		if "status" in payload:
			_status_transition_is_safe(str(current.get("status") or ""), str(payload["status"]), allow_status)

		existing = _event_values(request_key_value)
		if existing and existing.get("state") == "acknowledged":
			raise ForwardSyncNoop("IDEMPOTENT_ALREADY_ACKNOWLEDGED")
		if existing and existing.get("state") == "ambiguous":
			raise ForwardSyncBlocked("AMBIGUOUS_WRITE_REQUIRES_REVIEW")
		attempts = int(existing.get("attempts") or 0) if existing else 0
		if attempts >= MAX_EVENT_ATTEMPTS:
			raise ForwardSyncBlocked("RETRY_LIMIT_REACHED")
		attempts += 1

		mark_cycle_event(
			request_key_value,
			"prepared",
			attempts=attempts,
			reason=business_event,
			correlation_id=correlation_id,
			payload_hash_value=payload_hash(payload),
			server=server,
			order_id=order_id,
			order_created_gmt=normalize_utc(current["date_created_gmt"], "current_created"),
			snapshot_modified_gmt=modified_gmt,
			commit=True,
		)

		try:
			response = api_client.put(f"orders/{order_id}", data=payload)
		except Exception as err:
			# A timeout is ambiguous.  One read-after-write is allowed; a second PUT is not.
			try:
				observed = _read_order(api_client, order_id)
				if _payload_matches(observed, payload):
					mark_cycle_event(
						request_key_value,
						"acknowledged",
						attempts=attempts,
						correlation_id=correlation_id,
						server=server,
						order_id=order_id,
						response_modified_gmt=observed.get("date_modified_gmt") or "",
						http_status=200,
						commit=True,
					)
					return observed
			except Exception:
				pass
			mark_cycle_event(
				request_key_value,
				"ambiguous",
				attempts=attempts,
				reason="WRITE_OUTCOME_AMBIGUOUS",
				correlation_id=correlation_id,
				server=server,
				order_id=order_id,
				commit=True,
			)
			raise ForwardSyncRemoteError("WRITE_OUTCOME_AMBIGUOUS") from err

		status_code = getattr(response, "status_code", None)
		if status_code != 200:
			mark_cycle_event(
				request_key_value,
				"failed",
				attempts=attempts,
				reason=f"WRITE_HTTP_{status_code or 'UNKNOWN'}",
				correlation_id=correlation_id,
				server=server,
				order_id=order_id,
				http_status=status_code,
				commit=True,
			)
			raise ForwardSyncRemoteError(f"WRITE_HTTP_{status_code or 'UNKNOWN'}")

		try:
			observed = _read_order(api_client, order_id)
		except Exception as err:
			mark_cycle_event(
				request_key_value,
				"ambiguous",
				attempts=attempts,
				reason="POST_WRITE_READ_FAILED",
				correlation_id=correlation_id,
				server=server,
				order_id=order_id,
				http_status=status_code,
				commit=True,
			)
			raise ForwardSyncRemoteError("POST_WRITE_READ_FAILED") from err

		if not _payload_matches(observed, payload):
			mark_cycle_event(
				request_key_value,
				"ambiguous",
				attempts=attempts,
				reason="POST_WRITE_STATE_MISMATCH",
				correlation_id=correlation_id,
				server=server,
				order_id=order_id,
				http_status=status_code,
				commit=True,
			)
			raise ForwardSyncRemoteError("POST_WRITE_STATE_MISMATCH")

		mark_cycle_event(
			request_key_value,
			"acknowledged",
			attempts=attempts,
			correlation_id=correlation_id,
			server=server,
			order_id=order_id,
			http_status=status_code,
			response_modified_gmt=observed.get("date_modified_gmt") or "",
			commit=True,
		)
		return response


def normalize_request_metadata(endpoint: str, method: str, data: Any, response: Any = None) -> Dict[str, Any]:
	"""Return bounded metadata suitable for an internal request log."""
	path = endpoint.split("?", 1)[0]
	order_id = _order_id_from_endpoint(path)
	data_dict = data if isinstance(data, dict) else {}
	response_json: Dict[str, Any] = {}
	if response is not None:
		try:
			candidate = response.json()
			if isinstance(candidate, dict):
				response_json = candidate
		except Exception:
			pass
	return {
		"method": str(method or "").upper(),
		"endpoint": path[:240],
		"order_id": order_id or None,
		"status": data_dict.get("status") if order_id else None,
		"status_present": bool(order_id and "status" in data_dict),
		"response_status": getattr(response, "status_code", None),
		"response_status_value": response_json.get("status") if order_id else None,
		"response_modified_gmt": response_json.get("date_modified_gmt") if order_id else None,
	}


def event_for_cycle(cycle_id: str, server: str, order_id: Any, modified_gmt: str) -> str:
	"""Return an event identity independent of a scheduler batch/cycle."""
	return "forward-{0}-{1}-{2}".format(
		hashlib.sha256(str(server).encode("utf-8")).hexdigest()[:8],
		int(order_id),
		hashlib.sha256(modified_gmt.encode("utf-8")).hexdigest()[:16],
	)
