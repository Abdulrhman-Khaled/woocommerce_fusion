import json
import hashlib
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, Optional, Tuple, Union

import frappe
from erpnext.selling.doctype.sales_order.sales_order import SalesOrder
from erpnext.selling.doctype.sales_order_item.sales_order_item import SalesOrderItem
from erpnext.stock.get_item_details import get_conversion_factor
from frappe import _
from frappe.utils import get_datetime, now_datetime
from frappe.utils.data import cstr, now
from frappe.utils.background_jobs import is_job_enqueued
from jsonpath_ng.ext import parse

from woocommerce_fusion.exceptions import SyncDisabledError, WooCommerceOrderNotFoundError
from woocommerce_fusion.tasks.forward_sync import (
	EVENT_DOCTYPE,
	CONTROL_STATE_ACTIVE,
	MAX_EVENT_ATTEMPTS,
	MAX_FORWARD_ORDERS_PER_CYCLE,
	RETRY_DELAYS_SECONDS,
	ForwardSyncError,
	ForwardSyncBlocked,
	ForwardSyncNoop,
	ForwardSyncRemoteError,
	_safe_log,
	event_for_cycle,
	format_woocommerce_gmt_query,
	forward_job_context,
	format_utc,
	guard_job_order,
	mark_cycle_event,
	normalize_utc,
	order_lock,
	read_control,
	verified_utc_now,
)
from woocommerce_fusion.tasks.sku_utils import (
	get_erpnext_item_by_sku,
	is_sku_based_sync_enabled,
	link_woocommerce_product_to_item,
	normalize_sku,
)
from woocommerce_fusion.tasks.sync import SynchroniseWooCommerce
from woocommerce_fusion.tasks.sync_items import run_item_sync
from woocommerce_fusion.woocommerce.doctype.woocommerce_order.woocommerce_order import (
	WC_ORDER_STATUS_MAPPING,
	WC_ORDER_STATUS_MAPPING_REVERSE,
	WooCommerceOrder,
)
from woocommerce_fusion.woocommerce.woocommerce_api import (
	generate_woocommerce_record_name_from_domain_and_id,
)


def run_sales_order_sync_from_hook(doc, method):
	if (
		doc.doctype == "Sales Order"
		and not doc.flags.get("created_by_sync", None)
		and doc.woocommerce_server
	):
		forward_enqueued_at_utc = None
		try:
			control = read_control(require_active=False)
			if control.get("forward_sync_state") == CONTROL_STATE_ACTIVE:
				forward_enqueued_at_utc = format_utc(verified_utc_now())
		except ForwardSyncError as err:
			_safe_log(err.reason)
			return

		job_id = f"woocommerce-forward-sales-order:{doc.name}:{doc.modified}"
		frappe.enqueue(
			run_sales_order_sync,
			queue="long",
			sales_order_name=doc.name,
			forward_enqueued_at_utc=forward_enqueued_at_utc,
			job_id=job_id,
		)


@frappe.whitelist()
def run_sales_order_sync(
	sales_order_name: Optional[str] = None,
	sales_order: Optional[SalesOrder] = None,
	woocommerce_order_name: Optional[str] = None,
	woocommerce_order: Optional[WooCommerceOrder] = None,
	enqueue=False,
	forward_event_key: Optional[str] = None,
	forward_cycle_id: Optional[str] = None,
	forward_job_id: Optional[str] = None,
	forward_snapshot_created_gmt: Optional[str] = None,
	forward_snapshot_modified_gmt: Optional[str] = None,
	forward_enqueued_at_utc: Optional[str] = None,
):
	"""
	Helper funtion that prepares arguments for order sync
	"""
	# Forward events must never instantiate the virtual WooCommerce Order first:
	# that legacy path performs an extra core GET plus a shipment-tracking GET.
	# The durable worker below validates metadata, records its attempt, and uses
	# exactly one current-order GET.
	if forward_event_key:
		return process_forward_event(
			forward_event_key,
			forward_job_id=forward_job_id,
		)

	# Validate inputs, at least one of the parameters should be provided
	if not any([sales_order_name, sales_order, woocommerce_order_name, woocommerce_order]):
		raise ValueError(
			"At least one of sales_order_name, sales_order, woocommerce_order_name, woocommerce_order is required"
		)

	# Get ERPNext Sales Order and WooCommerce Order if they exist
	if woocommerce_order or woocommerce_order_name:
		if not woocommerce_order:
			woocommerce_order = frappe.get_doc(
				{"doctype": "WooCommerce Order", "name": woocommerce_order_name}
			)
			woocommerce_order.load_from_db()

		# Trigger sync
		sync = SynchroniseSalesOrder(woocommerce_order=woocommerce_order)
		if enqueue:
				frappe.enqueue(
					run_sales_order_sync,
					queue="long",
					woocommerce_order_name=woocommerce_order.name,
					forward_enqueued_at_utc=forward_enqueued_at_utc,
					job_id=forward_job_id or f"woocommerce-forward-order:{woocommerce_order.name}",
			)
		else:
				sync.run(
					forward_event_key=forward_event_key,
					forward_cycle_id=forward_cycle_id,
					forward_job_id=forward_job_id,
					forward_snapshot_created_gmt=forward_snapshot_created_gmt,
					forward_snapshot_modified_gmt=forward_snapshot_modified_gmt,
					forward_enqueued_at_utc=forward_enqueued_at_utc,
				)

	elif sales_order_name or sales_order:
		if not sales_order:
			sales_order = frappe.get_doc("Sales Order", sales_order_name)
		if not sales_order.woocommerce_server:
			frappe.throw(_("No WooCommerce Server defined for Sales Order {0}").format(sales_order_name))
		# Trigger sync for every linked server
		sync = SynchroniseSalesOrder(sales_order=sales_order)
		if enqueue:
				frappe.enqueue(
					run_sales_order_sync,
					queue="long",
					sales_order_name=sales_order.name,
					forward_enqueued_at_utc=forward_enqueued_at_utc,
					job_id=forward_job_id or f"woocommerce-forward-sales-order:{sales_order.name}",
			)
		else:
				sync.run(
					forward_event_key=forward_event_key,
					forward_cycle_id=forward_cycle_id,
					forward_job_id=forward_job_id,
					forward_snapshot_created_gmt=forward_snapshot_created_gmt,
					forward_snapshot_modified_gmt=forward_snapshot_modified_gmt,
					forward_enqueued_at_utc=forward_enqueued_at_utc,
				)

	return (
		sync.sales_order if sync else None,
		sync.woocommerce_order if sync else None,
	)


def sync_woocommerce_orders_modified_since(date_time_from=None):
	"""Compatibility entry point that never accepts a historical cursor."""
	if date_time_from is not None:
		raise ForwardSyncBlocked("HISTORICAL_CURSOR_FORBIDDEN")
	return sync_woocommerce_orders_forward_only()


def _forward_order_api():
	apis = WooCommerceOrder._init_api()
	if len(apis) != 1:
		raise ForwardSyncBlocked("FORWARD_SYNC_REQUIRES_ONE_ENABLED_SERVER")
	return apis[0]


def _fetch_forward_order_records(
	api,
	cutoff_utc: str,
	cursor_modified_gmt: str,
	cursor_order_id: int,
	high_water_gmt: str,
):
	"""Fetch a bounded ordered window with a one-second dedupe overlap."""
	cursor_dt = datetime.strptime(
		normalize_utc(cursor_modified_gmt, "cursor_modified"), "%Y-%m-%dT%H:%M:%S.%fZ"
	).replace(tzinfo=timezone.utc)
	query_start = format_utc(cursor_dt - timedelta(seconds=1))
	params = {
		"per_page": 100,
		"page": 1,
		"after": format_woocommerce_gmt_query(cutoff_utc, "activation_cutoff"),
		"modified_after": format_woocommerce_gmt_query(query_start, "cursor_overlap"),
		"modified_before": format_woocommerce_gmt_query(high_water_gmt, "high_water"),
		"dates_are_gmt": "true",
		"orderby": "modified",
		"order": "asc",
		"status": "any",
	}
	try:
		first_response = api.api.get("orders", params=params)
	except Exception as err:
		raise ForwardSyncRemoteError("FORWARD_ORDER_LIST_FAILED") from err
	if first_response.status_code != 200:
		raise ForwardSyncRemoteError(f"FORWARD_ORDER_LIST_HTTP_{first_response.status_code}")
	try:
		first_page = first_response.json()
	except Exception as err:
		raise ForwardSyncRemoteError("FORWARD_ORDER_LIST_JSON_INVALID") from err
	if not isinstance(first_page, list):
		raise ForwardSyncRemoteError("FORWARD_ORDER_LIST_SHAPE_INVALID")

	try:
		total_pages = int(first_response.headers.get("X-WP-TotalPages", 1))
	except (TypeError, ValueError):
		raise ForwardSyncRemoteError("FORWARD_ORDER_PAGE_COUNT_INVALID")
	if total_pages > MAX_FORWARD_ORDERS_PER_CYCLE // 100:
		raise ForwardSyncBlocked("FORWARD_CYCLE_LIMIT_REACHED")

	raw_records = list(first_page)
	for page in range(2, total_pages + 1):
		params["page"] = page
		try:
			response = api.api.get("orders", params=params)
		except Exception as err:
			raise ForwardSyncRemoteError("FORWARD_ORDER_PAGE_FAILED") from err
		if response.status_code != 200:
			raise ForwardSyncRemoteError(f"FORWARD_ORDER_PAGE_HTTP_{response.status_code}")
		try:
			page_records = response.json()
		except Exception as err:
			raise ForwardSyncRemoteError("FORWARD_ORDER_PAGE_JSON_INVALID") from err
		if not isinstance(page_records, list):
			raise ForwardSyncRemoteError("FORWARD_ORDER_PAGE_SHAPE_INVALID")
		raw_records.extend(page_records)
		if len(raw_records) > MAX_FORWARD_ORDERS_PER_CYCLE:
			raise ForwardSyncBlocked("FORWARD_CYCLE_LIMIT_REACHED")

	cutoff_key = normalize_utc(cutoff_utc, "activation_cutoff")
	cursor_key = normalize_utc(cursor_modified_gmt, "cursor_modified")
	cursor_tuple = (cursor_key, int(cursor_order_id or 0))
	high_water_key = normalize_utc(high_water_gmt, "high_water")
	seen = {}
	for record in raw_records:
		if not isinstance(record, dict) or not record.get("id"):
			raise ForwardSyncBlocked("FORWARD_ORDER_METADATA_INVALID")
		created_gmt = record.get("date_created_gmt")
		modified_gmt = record.get("date_modified_gmt")
		if not created_gmt or not modified_gmt:
			raise ForwardSyncBlocked("FORWARD_ORDER_GMT_MISSING")
		created_key = normalize_utc(created_gmt, "order_created")
		modified_key = normalize_utc(modified_gmt, "order_modified")
		if created_key <= cutoff_key:
			# Historical records are read only for filtering and are never persisted.
			continue
		order_key = (modified_key, int(record["id"]))
		if order_key <= cursor_tuple or order_key > (high_water_key, 2**63 - 1):
			continue
		seen[(int(record["id"]), modified_key)] = record

	return sorted(seen.values(), key=lambda item: (normalize_utc(item["date_modified_gmt"], "order_modified"), int(item["id"])))


def _forward_order_doc(record: Dict[str, Any], api) -> WooCommerceOrder:
	record = dict(record)
	WooCommerceOrder.pre_init_document(record, woocommerce_server_url=api.woocommerce_server_url)
	return frappe.get_doc(record)


def _forward_event(event_name: str) -> Optional[Dict[str, Any]]:
	try:
		return frappe.db.get_value(
			EVENT_DOCTYPE,
			event_name,
			[
				"name",
				"cycle_id",
				"state",
				"attempts",
				"job_id",
				"server",
				"order_id",
				"order_created_gmt",
				"snapshot_modified_gmt",
				"modified",
			],
			as_dict=True,
		)
	except Exception as err:
		raise ForwardSyncBlocked("EVENT_SCHEMA_UNAVAILABLE") from err


def _event_is_current_release(event: Dict[str, Any], control: Dict[str, Any]) -> bool:
	if not event or not str(event.get("name") or "").startswith("forward-"):
		return False
	if not event.get("server") or not event.get("order_id"):
		return False
	if not event.get("order_created_gmt") or not event.get("snapshot_modified_gmt"):
		return False
	try:
		return normalize_utc(event["order_created_gmt"], "event_created") > normalize_utc(
			control["forward_activation_cutoff_utc"], "activation_cutoff"
		)
	except ForwardSyncError:
		return False


def _existing_sales_orders(server: str, order_id: Any):
	return frappe.get_all(
		"Sales Order",
		filters={"woocommerce_server": server, "woocommerce_id": str(int(order_id))},
		fields=["name"],
		limit_page_length=2,
	)


def _finish_forward_event(
	event: Dict[str, Any], state: str, reason: Optional[str], attempts: int, job_id: str
) -> None:
	mark_cycle_event(
		event["name"],
		state,
		reason=reason,
		attempts=attempts,
		job_id=job_id,
		commit=True,
	)


def process_forward_event(
	forward_event_key: str,
	*,
	expected_attempt: Optional[int] = None,
	forward_job_id: Optional[str] = None,
):
	"""Create one Sales Order from one durable post-cutoff event.

	All expected and unexpected failures are converted to sanitized event state,
	so they cannot escape into Frappe's broken RQ failure callback.
	"""
	event: Optional[Dict[str, Any]] = None
	attempts = 0
	job_id = forward_job_id or ""
	try:
		control = read_control()
		event = _forward_event(forward_event_key)
		if not _event_is_current_release(event or {}, control):
			_safe_log("LEGACY_OR_INVALID_EVENT_NOOP")
			return
		if event["state"] in {"acknowledged", "skipped", "blocked", "ambiguous"}:
			return

		attempts = int(event.get("attempts") or 0)
		target_attempt = int(expected_attempt or (attempts + 1))
		if target_attempt != attempts + 1 or target_attempt > MAX_EVENT_ATTEMPTS:
			_safe_log("EVENT_ATTEMPT_SEQUENCE_REJECTED", server=event["server"], order_id=event["order_id"])
			return

		with order_lock(event["server"], event["order_id"]):
			event = _forward_event(forward_event_key)
			if not event or event["state"] in {"acknowledged", "skipped", "blocked", "ambiguous"}:
				return
			attempts = int(event.get("attempts") or 0)
			if target_attempt != attempts + 1:
				return

			mark_cycle_event(
				forward_event_key,
				"started",
				reason=None,
				attempts=target_attempt,
				job_id=job_id,
				commit=True,
			)
			attempts = target_attempt

			existing = _existing_sales_orders(event["server"], event["order_id"])
			if len(existing) > 1:
				raise ForwardSyncBlocked("DUPLICATE_SALES_ORDER_DETECTED")
			if len(existing) == 1:
				_finish_forward_event(event, "acknowledged", "SALES_ORDER_ALREADY_EXISTS", attempts, job_id)
				return

			api = _forward_order_api()
			if api.woocommerce_server != event["server"]:
				raise ForwardSyncBlocked("EVENT_SERVER_MISMATCH")
			from woocommerce_fusion.tasks.forward_sync import ensure_current_order

			current = ensure_current_order(
				api.api,
				event["server"],
				event["order_id"],
				snapshot={
					"date_created_gmt": event["order_created_gmt"],
					"date_modified_gmt": event["snapshot_modified_gmt"],
				},
			)
			woocommerce_order = _forward_order_doc(current, api)
			with forward_job_context():
				guard_job_order(woocommerce_order)
				sync = SynchroniseSalesOrder(woocommerce_order=woocommerce_order)
				sync.get_erpnext_sales_order()
				if not sync.sales_order:
					sync.create_sales_order(woocommerce_order)

			existing = _existing_sales_orders(event["server"], event["order_id"])
			if len(existing) != 1:
				raise ForwardSyncBlocked("SALES_ORDER_IDEMPOTENCY_CHECK_FAILED")
			mark_cycle_event(
				forward_event_key,
				"acknowledged",
				reason=None,
				attempts=attempts,
				job_id=job_id,
				response_modified_gmt=current.get("date_modified_gmt"),
				commit=True,
			)
	except ForwardSyncNoop as err:
		frappe.db.rollback()
		if event and str(event.get("name") or "").startswith("forward-"):
			try:
				_finish_forward_event(event, "skipped", err.reason, attempts, job_id)
			except Exception:
				_safe_log("EVENT_TERMINAL_WRITE_FAILED", server=event.get("server", ""), order_id=event.get("order_id", ""))
		_safe_log(err.reason, server=(event or {}).get("server", ""), order_id=(event or {}).get("order_id", ""))
	except ForwardSyncError as err:
		frappe.db.rollback()
		if err.reason == "CONTROL_NOT_ACTIVE":
			_safe_log(err.reason)
			return
		if event and str(event.get("name") or "").startswith("forward-"):
			state = "skipped" if err.reason in {
				"STALE_ORDER_SNAPSHOT",
				"ORDER_CREATION_VERSION_CHANGED",
				"PRE_CUTOFF_NOOP",
			} else ("blocked" if attempts >= MAX_EVENT_ATTEMPTS else "failed")
			try:
				_finish_forward_event(event, state, err.reason, attempts, job_id)
			except Exception:
				_safe_log("EVENT_TERMINAL_WRITE_FAILED", server=event.get("server", ""), order_id=event.get("order_id", ""))
		_safe_log(err.reason, server=(event or {}).get("server", ""), order_id=(event or {}).get("order_id", ""))
	except Exception as err:
		frappe.db.rollback()
		reason = f"UNEXPECTED_{type(err).__name__.upper()}"[:140]
		if event and str(event.get("name") or "").startswith("forward-"):
			state = "blocked" if attempts >= MAX_EVENT_ATTEMPTS else "failed"
			try:
				_finish_forward_event(event, state, reason, attempts, job_id)
			except Exception:
				_safe_log("EVENT_TERMINAL_WRITE_FAILED", server=event.get("server", ""), order_id=event.get("order_id", ""))
		_safe_log(reason, server=(event or {}).get("server", ""), order_id=(event or {}).get("order_id", ""))


def _create_forward_events(control: Dict[str, Any], api, high_water_gmt: str) -> int:
	cursor_modified_gmt = normalize_utc(control["forward_cursor_modified_gmt"], "cursor_modified")
	cutoff_gmt = normalize_utc(control["forward_activation_cutoff_utc"], "activation_cutoff")
	records = _fetch_forward_order_records(
		api,
		cutoff_gmt,
		cursor_modified_gmt,
		int(control.get("forward_cursor_order_id") or 0),
		high_water_gmt,
	)
	cycle_id = "scan-" + hashlib.sha256(high_water_gmt.encode("utf-8")).hexdigest()[:20]
	created = 0
	for record in records:
		created_gmt = normalize_utc(record["date_created_gmt"], "order_created")
		modified_gmt = normalize_utc(record["date_modified_gmt"], "order_modified")
		name = event_for_cycle(cycle_id, api.woocommerce_server, record["id"], modified_gmt)
		if not frappe.db.exists(EVENT_DOCTYPE, name):
			frappe.get_doc(
				{
					"doctype": EVENT_DOCTYPE,
					"name": name,
					"request_key": name,
					"cycle_id": cycle_id,
					"server": api.woocommerce_server,
					"order_id": int(record["id"]),
					"order_created_gmt": created_gmt,
					"snapshot_modified_gmt": modified_gmt,
					"state": "queued",
					"attempts": 0,
				}
			).insert(ignore_permissions=True, ignore_if_duplicate=True)
			created += 1

	frappe.db.set_value(
		"WooCommerce Integration Settings",
		"WooCommerce Integration Settings",
		{
			"forward_cursor_modified_gmt": high_water_gmt,
			"forward_cursor_order_id": 0,
		},
		update_modified=False,
	)
	frappe.db.commit()
	return created


def _retry_due(event: Dict[str, Any]) -> bool:
	state = event.get("state")
	attempts = int(event.get("attempts") or 0)
	if state == "queued":
		return True
	if state not in {"failed", "started"}:
		return False
	if attempts >= MAX_EVENT_ATTEMPTS:
		return False
	delay = RETRY_DELAYS_SECONDS[min(max(attempts - 1, 0), len(RETRY_DELAYS_SECONDS) - 1)]
	if state == "started":
		delay = max(delay, 900)
	return (now_datetime() - get_datetime(event.get("modified"))).total_seconds() >= delay


def _dispatch_forward_events(control: Dict[str, Any]) -> int:
	events = frappe.get_all(
		EVENT_DOCTYPE,
		filters={"state": ["in", ["queued", "failed", "started"]]},
		fields=[
			"name",
			"state",
			"attempts",
			"job_id",
			"server",
			"order_id",
			"order_created_gmt",
			"snapshot_modified_gmt",
			"modified",
		],
		order_by="modified asc",
		limit_page_length=MAX_FORWARD_ORDERS_PER_CYCLE,
	)
	enqueued = 0
	for event in events:
		if not _event_is_current_release(event, control) or not _retry_due(event):
			continue
		attempts = int(event.get("attempts") or 0)
		if attempts >= MAX_EVENT_ATTEMPTS:
			mark_cycle_event(event["name"], "blocked", reason="RETRY_LIMIT_REACHED", commit=True)
			continue
		target_attempt = attempts + 1
		job_id = f"woocommerce-forward:{event['name']}:attempt-{target_attempt}"
		if (event.get("job_id") and is_job_enqueued(event["job_id"])) or is_job_enqueued(job_id):
			continue
		mark_cycle_event(event["name"], "queued", job_id=job_id, commit=True)
		try:
			frappe.enqueue(
				process_forward_event,
				queue="long",
				timeout=600,
				job_id=job_id,
				forward_event_key=event["name"],
				expected_attempt=target_attempt,
				forward_job_id=job_id,
			)
			enqueued += 1
		except Exception:
			mark_cycle_event(
				event["name"],
				"failed",
				reason="FORWARD_CHILD_ENQUEUE_FAILED",
				job_id=job_id,
				commit=True,
			)
			_safe_log("FORWARD_CHILD_ENQUEUE_FAILED", server=event.get("server", ""), order_id=event.get("order_id", ""))
	return enqueued


def sync_woocommerce_orders_forward_only():
	"""Discover post-cutoff changes and dispatch durable events independently."""
	discovered = 0
	enqueued = 0
	try:
		with order_lock("__forward_cursor__", 0):
			control = read_control()
			high_water = verified_utc_now().replace(microsecond=0) - timedelta(seconds=5)
			high_water_gmt = format_utc(high_water)
			if normalize_utc(high_water_gmt, "high_water") <= normalize_utc(
				control["forward_cursor_modified_gmt"], "cursor_modified"
			):
				return _dispatch_forward_events(control)
			api = _forward_order_api()
			discovered = _create_forward_events(control, api, high_water_gmt)
	except ForwardSyncNoop as err:
		_safe_log(err.reason)
	except ForwardSyncError as err:
		_safe_log(err.reason)
	except Exception as err:
		frappe.db.rollback()
		_safe_log(f"FORWARD_DISCOVERY_{type(err).__name__.upper()}"[:140])

	try:
		control = read_control()
		enqueued = _dispatch_forward_events(control)
	except ForwardSyncError as err:
		_safe_log(err.reason)
	except Exception as err:
		frappe.db.rollback()
		_safe_log(f"FORWARD_DISPATCH_{type(err).__name__.upper()}"[:140])
	return discovered + enqueued


class SynchroniseSalesOrder(SynchroniseWooCommerce):
	"""
	Class for managing synchronisation of a WooCommerce Order with an ERPNext Sales Order
	"""

	def __init__(
		self,
		sales_order: Optional[SalesOrder] = None,
		woocommerce_order: Optional[WooCommerceOrder] = None,
	) -> None:
		super().__init__()
		self.sales_order = sales_order
		self.woocommerce_order = woocommerce_order
		self.settings = frappe.get_cached_doc("WooCommerce Integration Settings")

	def run(
		self,
		forward_event_key: Optional[str] = None,
		forward_cycle_id: Optional[str] = None,
		forward_job_id: Optional[str] = None,
		forward_snapshot_created_gmt: Optional[str] = None,
		forward_snapshot_modified_gmt: Optional[str] = None,
		forward_enqueued_at_utc: Optional[str] = None,
	):
		"""
		Run synchronisation
		"""
		try:
			with forward_job_context():
				control = read_control(require_active=False)
				if control.get("forward_sync_state") == CONTROL_STATE_ACTIVE and not forward_event_key:
					if not forward_enqueued_at_utc:
						raise ForwardSyncNoop("LEGACY_ORDER_JOB_FORBIDDEN")
					if normalize_utc(forward_enqueued_at_utc, "forward_enqueued") <= normalize_utc(
						control["forward_activation_cutoff_utc"], "activation_cutoff"
					):
						raise ForwardSyncNoop("PRE_CUTOFF_JOB_NOOP")

				if forward_event_key:
					existing = frappe.db.get_value(
						EVENT_DOCTYPE, forward_event_key, ["attempts", "state"], as_dict=True
					)
					attempts = int(existing.get("attempts") or 0) + 1 if existing else 1
					mark_cycle_event(
						forward_event_key,
						"started",
						attempts=attempts,
						job_id=forward_job_id or "",
						cycle_id=forward_cycle_id or "",
						commit=True,
					)

				self.get_corresponding_sales_order_or_woocommerce_order()
				if not self.woocommerce_order:
					raise ForwardSyncNoop("ORDER_NOT_RESOLVED")
				guard_job_order(self.woocommerce_order)
				self._verify_current_order_snapshot(
					forward_snapshot_created_gmt,
					forward_snapshot_modified_gmt,
				)
				self.sync_wc_order_with_erpnext_order()

			if forward_event_key:
				mark_cycle_event(
					forward_event_key,
					"acknowledged",
					attempts=attempts,
					job_id=forward_job_id or "",
					cycle_id=forward_cycle_id or "",
					commit=True,
				)
		except ForwardSyncNoop as err:
			if forward_event_key:
				mark_cycle_event(
					forward_event_key,
					"skipped",
					reason=err.reason,
					attempts=attempts if "attempts" in locals() else 0,
					job_id=forward_job_id or "",
					cycle_id=forward_cycle_id or "",
					commit=True,
				)
			_safe_log(err.reason)
			return
		except ForwardSyncError as err:
			if forward_event_key:
				frappe.db.rollback()
				current_attempts = attempts if "attempts" in locals() else 1
				if err.reason in {"CYCLE_SNAPSHOT_STALE", "STALE_ORDER_SNAPSHOT", "ORDER_CREATION_VERSION_CHANGED"}:
					state = "skipped"
				else:
					state = "blocked" if current_attempts >= MAX_EVENT_ATTEMPTS else "failed"
				mark_cycle_event(
					forward_event_key,
					state,
					reason=err.reason,
					attempts=current_attempts,
					job_id=forward_job_id or "",
					cycle_id=forward_cycle_id or "",
					commit=True,
				)
			_safe_log(err.reason)
			return
		except Exception as err:
			if forward_event_key:
				frappe.db.rollback()
				current_attempts = attempts if "attempts" in locals() else 1
				state = "blocked" if current_attempts >= MAX_EVENT_ATTEMPTS else "failed"
				mark_cycle_event(
					forward_event_key,
					state,
					reason=type(err).__name__,
					attempts=current_attempts,
					job_id=forward_job_id or "",
					cycle_id=forward_cycle_id or "",
					commit=True,
				)
				_safe_log(type(err).__name__)
				return
			raise

	def _verify_current_order_snapshot(
		self,
		forward_snapshot_created_gmt: Optional[str] = None,
		forward_snapshot_modified_gmt: Optional[str] = None,
	):
		if not self.woocommerce_order.current_wc_api:
			self.woocommerce_order.init_api()
		server_domain, order_id = self.woocommerce_order.name.split("~", 1)
		api = next(
			(api for api in self.woocommerce_order.wc_api_list if server_domain in api.woocommerce_server_url),
			None,
		)
		if not api:
			raise ForwardSyncBlocked("ORDER_SERVER_NOT_FOUND")
		from woocommerce_fusion.tasks.forward_sync import ensure_current_order

		snapshot = {
			"date_created_gmt": forward_snapshot_created_gmt or self.woocommerce_order.date_created_gmt,
			"date_modified_gmt": forward_snapshot_modified_gmt or self.woocommerce_order.date_modified_gmt,
		}
		if forward_snapshot_created_gmt and normalize_utc(
			self.woocommerce_order.date_created_gmt, "loaded_created"
		) != normalize_utc(forward_snapshot_created_gmt, "cycle_created"):
			raise ForwardSyncBlocked("CYCLE_SNAPSHOT_STALE")
		if forward_snapshot_modified_gmt and normalize_utc(
			self.woocommerce_order.date_modified_gmt, "loaded_modified"
		) != normalize_utc(forward_snapshot_modified_gmt, "cycle_modified"):
			raise ForwardSyncBlocked("CYCLE_SNAPSHOT_STALE")

		ensure_current_order(
			api.api,
			server_domain,
			int(order_id),
			snapshot=snapshot,
		)

	def get_corresponding_sales_order_or_woocommerce_order(self):
		"""
		If we have an ERPNext Sales Order, get the corresponding WooCommerce Order
		If we have a WooCommerce Order, get the corresponding ERPNext Sales Order

		Assumes that both exist, and that the Sales Order is linked to the WooCommerce Order
		"""
		if self.sales_order and not self.woocommerce_order and self.sales_order.woocommerce_id:
			# Validate that this Sales Order's WooCommerce Server has sync enabled
			wc_server = frappe.get_cached_doc("WooCommerce Server", self.sales_order.woocommerce_server)
			if not wc_server.enable_sync:
				raise SyncDisabledError(wc_server)

			wc_orders = get_list_of_wc_orders(sales_order=self.sales_order)

			# If we can't find a linked WooCommerce Order (it may have been deleted), we can't proceed
			if len(wc_orders) == 0:
				raise WooCommerceOrderNotFoundError(self.sales_order)

			self.woocommerce_order = wc_orders[0]

		if self.woocommerce_order and not self.sales_order:
			self.get_erpnext_sales_order()

	def get_erpnext_sales_order(self):
		"""
		Get erpnext item for a WooCommerce Product
		"""
		filters = [
			["Sales Order", "woocommerce_id", "is", "set"],
			["Sales Order", "woocommerce_server", "is", "set"],
		]
		filters.append(["Sales Order", "woocommerce_id", "=", self.woocommerce_order.id])
		filters.append(
			[
				"Sales Order",
				"woocommerce_server",
				"=",
				self.woocommerce_order.woocommerce_server,
			]
		)

		sales_orders = frappe.get_all(
			"Sales Order",
			filters=filters,
			fields=["name"],
		)
		if len(sales_orders) > 0:
			self.sales_order = frappe.get_doc("Sales Order", sales_orders[0].name)

	def sync_wc_order_with_erpnext_order(self):
		"""
		Syncronise Sales Order between ERPNext and WooCommerce
		"""
		if self.sales_order and not self.woocommerce_order:
			# create missing order in WooCommerce
			pass
		elif self.woocommerce_order and not self.sales_order:
			# create missing order in ERPNext
			self.create_sales_order(self.woocommerce_order)
		elif self.sales_order and self.woocommerce_order:
			# both exist, check sync hash
			if (
				self.woocommerce_order.woocommerce_date_modified
				!= self.sales_order.custom_woocommerce_last_sync_hash
			):
				if get_datetime(self.woocommerce_order.woocommerce_date_modified) > get_datetime(
					self.sales_order.modified
				):
					self.update_sales_order(self.woocommerce_order, self.sales_order)
				if get_datetime(self.woocommerce_order.woocommerce_date_modified) < get_datetime(
					self.sales_order.modified
				):
					self.update_woocommerce_order(self.woocommerce_order, self.sales_order)

			# If the Sales Order exists and has been submitted in the mean time, sync Payment Entries
			if (
				self.sales_order.docstatus == 1
				and not self.sales_order.woocommerce_payment_entry
				and not self.sales_order.custom_attempted_woocommerce_auto_payment_entry
			):
				self.sales_order.reload()
				if self.create_and_link_payment_entry(self.woocommerce_order, self.sales_order):
					self.sales_order.save()

	def update_sales_order(self, woocommerce_order: WooCommerceOrder, sales_order: SalesOrder):
		"""
		Update the ERPNext Sales Order with fields from it's corresponding WooCommerce Order
		"""
		# Ignore cancelled Sales Orders
		if sales_order.docstatus != 2:
			so_dirty = False

			# Update the woocommerce_status field if necessary
			wc_order_status = WC_ORDER_STATUS_MAPPING_REVERSE[woocommerce_order.status]
			if sales_order.woocommerce_status != wc_order_status:
				sales_order.woocommerce_status = wc_order_status
				so_dirty = True

			if sales_order.custom_woocommerce_customer_note != woocommerce_order.customer_note:
				sales_order.custom_woocommerce_customer_note = woocommerce_order.customer_note

			# Update the payment_method_title field if necessary, use the payment method ID
			# if the title field is too long
			payment_method = (
				woocommerce_order.payment_method_title
				if len(woocommerce_order.payment_method_title) < 140
				else woocommerce_order.payment_method
			)
			if sales_order.woocommerce_payment_method != payment_method:
				sales_order.woocommerce_payment_method = payment_method
				so_dirty = True

			if not sales_order.woocommerce_payment_entry:
				if self.create_and_link_payment_entry(woocommerce_order, sales_order):
					so_dirty = True

			if so_dirty:
				sales_order.flags.created_by_sync = True
				sales_order.save()

	def create_and_link_payment_entry(
		self, wc_order: WooCommerceOrder, sales_order: SalesOrder
	) -> bool:
		"""
		Create a Payment Entry for a WooCommerce Order that has been marked as Paid
		"""
		wc_server = frappe.get_cached_doc("WooCommerce Server", sales_order.woocommerce_server)
		if not wc_server:
			raise ValueError("Could not find woocommerce_server in list of servers")

		# Validate that WooCommerce order has been paid, and that sales order doesn't have a linked Payment Entry yet
		if (
			wc_server.enable_payments_sync
			and wc_order.payment_method
			and ((wc_server.ignore_date_paid) or (not wc_server.ignore_date_paid and wc_order.date_paid))
			and not sales_order.woocommerce_payment_entry
			and sales_order.docstatus == 1
		):
			# If the grand total is 0, skip payment entry creation
			if sales_order.grand_total == None or float(sales_order.grand_total) == 0:
				return True

			# Get Company Bank Account for this Payment Method
			payment_method_bank_account_mapping = json.loads(wc_server.payment_method_bank_account_mapping)

			if wc_order.payment_method not in payment_method_bank_account_mapping:
				raise KeyError(
					f"WooCommerce payment method {wc_order.payment_method} not found in WooCommerce Server"
				)

			company_bank_account = payment_method_bank_account_mapping[wc_order.payment_method]

			if company_bank_account:
				# Get G/L Account for this Payment Method
				payment_method_gl_account_mapping = json.loads(wc_server.payment_method_gl_account_mapping)
				company_gl_account = payment_method_gl_account_mapping[wc_order.payment_method]

				# Create a new Payment Entry
				company = frappe.get_value("Account", company_gl_account, "company")
				meta_data = wc_order.get("meta_data", None)

				# Attempt to get Payfast Transaction ID
				payment_reference_no = wc_order.get("transaction_id", None)

				# Attempt to get Yoco Transaction ID
				if not payment_reference_no:
					payment_reference_no = (
						next(
							(data["value"] for data in meta_data if data["key"] == "yoco_order_payment_id"),
							None,
						)
						if meta_data and type(meta_data) is list
						else None
					)

				# Determine if the reference should be Sales Order or Sales Invoice
				reference_doctype = "Sales Order"
				reference_name = sales_order.name
				total_amount = sales_order.grand_total
				if sales_order.per_billed > 0:
					si_item_details = frappe.get_all(
						"Sales Invoice Item",
						fields=["name", "parent"],
						filters={"sales_order": sales_order.name},
					)
					if len(si_item_details) > 0:
						reference_doctype = "Sales Invoice"
						reference_name = si_item_details[0].parent
						total_amount = sales_order.grand_total

				# Create Payment Entry
				payment_entry_dict = {
					"company": company,
					"payment_type": "Receive",
					"reference_no": payment_reference_no or wc_order.payment_method_title,
					"reference_date": wc_order.date_paid or sales_order.transaction_date,
					"party_type": "Customer",
					"party": sales_order.customer,
					"posting_date": wc_order.date_paid or sales_order.transaction_date,
					"paid_amount": float(wc_order.total),
					"received_amount": float(wc_order.total),
					"bank_account": company_bank_account,
					"paid_to": company_gl_account,
				}
				payment_entry = frappe.new_doc("Payment Entry")
				payment_entry.update(payment_entry_dict)
				row = payment_entry.append("references")
				row.reference_doctype = reference_doctype
				row.reference_name = reference_name
				row.total_amount = total_amount
				row.allocated_amount = total_amount
				payment_entry.save()

				# Link created Payment Entry to Sales Order
				sales_order.woocommerce_payment_entry = payment_entry.name

			sales_order.custom_attempted_woocommerce_auto_payment_entry = 1
			return True

	def update_woocommerce_order(self, wc_order: WooCommerceOrder, sales_order: SalesOrder) -> None:
		"""
		Update the WooCommerce Order with fields from it's corresponding ERPNext Sales Order
		"""
		wc_order_dirty = False

		# Routine polling must not mirror an ERPNext snapshot's order status back
		# to WooCommerce.  Explicit status events use the guarded API path and
		# carry a current GMT version plus a business-event flag.
		if self.woocommerce_order.flags.get("forward_status_event"):
			sales_order_wc_status = (
				WC_ORDER_STATUS_MAPPING[sales_order.woocommerce_status]
				if sales_order.woocommerce_status
				else None
			)
			if sales_order_wc_status != wc_order.status:
				wc_order.status = sales_order_wc_status
				wc_order_dirty = True

		# Get the Item WooCommerce ID's
		for so_item in sales_order.items:
			so_item.woocommerce_id = frappe.get_value(
				"Item WooCommerce Server",
				filters={"parent": so_item.item_code, "woocommerce_server": wc_order.woocommerce_server},
				fieldname="woocommerce_id",
			)

		# Update the line_items field if necessary
		wc_server = frappe.get_cached_doc("WooCommerce Server", wc_order.woocommerce_server)
		if wc_server.sync_so_items_to_wc:
			sales_order_items_changed = False
			line_items = json.loads(wc_order.line_items)
			# Check if count of line items are different
			if len(line_items) != len(sales_order.items):
				sales_order_items_changed = True
			# Check if any line item properties changed
			else:
				sku_mode = is_sku_based_sync_enabled()
				for i, so_item in enumerate(sales_order.items):
					same_product = False
					if sku_mode:
						line_sku = normalize_sku(line_items[i].get("sku"))
						so_sku = normalize_sku(so_item.item_code)
						if line_sku and so_sku and line_sku == so_sku:
							same_product = True
						elif so_item.woocommerce_id and int(so_item.woocommerce_id) == line_items[i].get("product_id"):
							same_product = True
						elif not so_item.woocommerce_id:
							break
					else:
						if not so_item.woocommerce_id:
							break
						same_product = int(so_item.woocommerce_id) == line_items[i]["product_id"]

					if (
						not same_product
						or so_item.qty != line_items[i]["quantity"]
						or so_item.rate != get_tax_inc_price_for_woocommerce_line_item(line_items[i])
					):
						sales_order_items_changed = True
						break

			if sales_order_items_changed:
				sku_mode = is_sku_based_sync_enabled()
				# Build the correct lines
				new_line_items = []
				for i, so_item in enumerate(sales_order.items):
					existing_line = line_items[i] if i < len(line_items) else None
					product_id = so_item.woocommerce_id
					variation_id = None
					if (
						sku_mode
						and existing_line
						and normalize_sku(existing_line.get("sku"))
						and normalize_sku(existing_line.get("sku")) == normalize_sku(so_item.item_code)
					):
						product_id = existing_line.get("product_id") or product_id
						variation_id = existing_line.get("variation_id")
					line_payload = {
						"product_id": product_id,
						"quantity": so_item.qty,
						"price": so_item.rate,
						"meta_data": existing_line.get("meta_data", []) if existing_line else [],
					}
					if variation_id:
						line_payload["variation_id"] = variation_id
					new_line_items.append(line_payload)
				# Process Order Item Line Field Mappings
				for i, line_item in enumerate(new_line_items):
					self.set_wc_order_line_items_mapped_fields(line_item, sales_order.items[i])

				# Set the product_id for existing lines to null, to clear the line items for the WooCommerce order
				replacement_line_items = [
					{"id": line_item["id"], "product_id": None} for line_item in json.loads(wc_order.line_items)
				]
				replacement_line_items.extend(new_line_items)

				wc_order.line_items = json.dumps(replacement_line_items)
				wc_order_dirty = True

		if wc_order_dirty:
			wc_order.save()

	def set_wc_order_line_items_mapped_fields(
		self, woocommerce_order_line_item: Dict, so_item: SalesOrderItem
	) -> Tuple[bool, WooCommerceOrder]:
		"""
		If there exist any Field Mappings on `WooCommerce Server`, attempt to set their values from
		ERPNext to WooCommerce
		"""
		wc_line_item_dirty = False
		if woocommerce_order_line_item and self.sales_order and self.woocommerce_order:
			wc_server = frappe.get_cached_doc(
				"WooCommerce Server", self.woocommerce_order.woocommerce_server
			)
			if wc_server.order_line_item_field_map:
				for map in wc_server.order_line_item_field_map:
					erpnext_item_field_name = map.erpnext_field_name.split(" | ")
					erpnext_item_field_value = getattr(so_item, erpnext_item_field_name[0])

					# We expect woocommerce_field_name to be valid JSONPath
					jsonpath_expr = parse(map.woocommerce_field_name)
					woocommerce_order_line_field_matches = jsonpath_expr.find(woocommerce_order_line_item)

					if len(woocommerce_order_line_field_matches) == 0:
						if self.woocommerce_order.name:
							# The field should exist, else raise an error
							raise ValueError(
								_("Field <code>{0}</code> not found in Item Line of WooCommerce Order {1}").format(
									map.woocommerce_field_name, self.woocommerce_order.name
								)
							)

					# JSONPath parsing typically returns a list, we'll only take the first value
					woocommerce_order_line_field_value = woocommerce_order_line_field_matches[0].value

					if erpnext_item_field_value != woocommerce_order_line_field_value:
						jsonpath_expr.update(woocommerce_order_line_item, erpnext_item_field_value)
						wc_line_item_dirty = True

		return wc_line_item_dirty, woocommerce_order_line_item

	def create_sales_order(self, wc_order: WooCommerceOrder) -> None:
		"""
		Create an ERPNext Sales Order from the given WooCommerce Order
		"""
		customer_docname = self.create_or_link_customer_and_address(wc_order)
		self.create_missing_items(wc_order, json.loads(wc_order.line_items), wc_order.woocommerce_server)

		new_sales_order = frappe.new_doc("Sales Order")
		self.sales_order = new_sales_order
		new_sales_order.customer = customer_docname
		new_sales_order.po_no = new_sales_order.woocommerce_id = wc_order.id
		new_sales_order.custom_woocommerce_customer_note = wc_order.customer_note

		new_sales_order.woocommerce_status = WC_ORDER_STATUS_MAPPING_REVERSE[wc_order.status]
		wc_server = frappe.get_cached_doc("WooCommerce Server", wc_order.woocommerce_server)

		new_sales_order.woocommerce_server = wc_order.woocommerce_server
		payment_method = (
			wc_order.payment_method_title
			if len(wc_order.payment_method_title) < 140
			else wc_order.payment_method
		)
		new_sales_order.woocommerce_payment_method = payment_method
		created_date = wc_order.date_created.split("T")[0]
		new_sales_order.transaction_date = created_date
		delivery_date = self.get_delivery_date_from_meta(wc_order)
		delivery_time = self.get_delivery_time_from_meta(wc_order)
		if delivery_time:
			new_sales_order.custom_time_slot = delivery_time
		if delivery_date:
			new_sales_order.delivery_date = delivery_date
		else:
			delivery_after = wc_server.delivery_after_days or 7
			new_sales_order.delivery_date = frappe.utils.add_days(created_date, delivery_after)

		new_sales_order.company = wc_server.company
		new_sales_order.currency = wc_order.currency

		if (
			(wc_server.enable_shipping_methods_sync)
			and (shipping_lines := json.loads(wc_order.shipping_lines))
			and len(wc_server.shipping_rule_map) > 0
		):
			if len(wc_order.shipping_lines) > 0:
				shipping_rule_mapping = next(
					(
						rule
						for rule in wc_server.shipping_rule_map
						if rule.wc_shipping_method_id == shipping_lines[0]["method_title"]
					),
					None,
				)
				new_sales_order.shipping_rule = shipping_rule_mapping.shipping_rule

		self.set_items_in_sales_order(new_sales_order, wc_order)
		self.set_fee_lines_in_sales_order(new_sales_order, wc_order)
		new_sales_order.flags.ignore_mandatory = True
		new_sales_order.flags.created_by_sync = True
		new_sales_order.insert()
		if wc_server.submit_sales_orders:
			new_sales_order.submit()

		new_sales_order.reload()
		self.create_and_link_payment_entry(wc_order, new_sales_order)
		new_sales_order.save()

	def get_delivery_date_from_meta(self, wc_order):
		try:
			meta_data = json.loads(wc_order.meta_data or "[]")
			for meta in meta_data:
				if meta.get("key") == "delivery_date" and meta.get("value"):
					return meta["value"]
		except Exception:
			frappe.log_error(
				frappe.get_traceback(),
				"WooCommerce delivery_date parse error"
			)

		return None

	def get_delivery_time_from_meta(self, wc_order):
		try:
			meta_data = json.loads(wc_order.meta_data or "[]")
			for meta in meta_data:
				if meta.get("key") == "billing_time" and meta.get("value"):
					return meta["value"]
		except Exception:
			frappe.log_error(
				frappe.get_traceback(),
				"WooCommerce billing_time parse error"
			)

		return None


	def create_or_link_customer_and_address(self, wc_order: WooCommerceOrder) -> str:
		"""
		Create or update Customer and Address records, with special handling for guest orders using order ID.
		"""
		raw_billing_data = json.loads(wc_order.billing)
		raw_shipping_data = json.loads(wc_order.shipping)
		first_name = raw_billing_data.get("first_name", "").strip()
		last_name = raw_billing_data.get("last_name", "").strip()
		email = raw_billing_data.get("email", "").strip()
		company_name = raw_billing_data.get("company", "").strip()
		individual_name = f"{first_name} {last_name}".strip() or email

		# Determine if the order is from a guest user
		is_guest = wc_order.customer_id is None or wc_order.customer_id == 0

		# Use the WooCommerce order ID as the identifier for guest orders
		order_id = wc_order.id

		customer_woo_com_email = raw_billing_data.get("email")
		if not customer_woo_com_email and not is_guest:
			# Log raw_billing_data
			frappe.log_error(
				"WooCommerce Error",
				f"Email is required to create or link a customer. \n\nCustomer Data: {raw_billing_data}",
			)
			return None

		# Use order ID for guest users, otherwise use email
		wc_server = frappe.get_cached_doc("WooCommerce Server", wc_order.woocommerce_server)
		if is_guest:
			customer_identifier = f"Guest-{order_id}"
		elif company_name and wc_server.enable_dual_accounts:
			customer_identifier = f"{customer_woo_com_email}-{company_name}"
		else:
			customer_identifier = customer_woo_com_email

		# Check if customer exists using the identifier

		existing_customer = frappe.get_value(
			"Customer", {"woocommerce_identifier": customer_identifier}, "name"
		)

		if not existing_customer:
			# Create Customer
			customer = frappe.new_doc("Customer")
			customer.woocommerce_identifier = customer_identifier
			customer.customer_type = "Company" if company_name else "Individual"
			customer.woocommerce_is_guest = is_guest
		else:
			# Edit Customer
			customer = frappe.get_doc("Customer", existing_customer)

		customer.customer_name = company_name if company_name else individual_name
		customer.woocommerce_identifier = customer_identifier

		# Check if vat_id exists in raw_billing_data and is a valid string
		vat_id = raw_billing_data.get("vat_id")

		if isinstance(vat_id, str) and vat_id.strip():
			customer.tax_id = vat_id

		customer.flags.ignore_mandatory = True

		try:
			customer.save()
		except Exception:
			error_message = f"{frappe.get_traceback()}\n\nCustomer Data{str(customer.as_dict())}"
			frappe.log_error("WooCommerce Error", error_message)
		finally:
			self.customer = customer

		self.create_or_update_address(wc_order)
		contact = create_contact(raw_billing_data, self.customer)
		self.customer.reload()
		self.customer.customer_primary_contact = contact.name
		try:
			self.customer.save()
		except Exception:
			error_message = f"{frappe.get_traceback()}\n\nCustomer Data{str(customer.as_dict())}"
			frappe.log_error("WooCommerce Error", error_message)

		return customer.name

	def create_missing_items(self, wc_order, items_list, woocommerce_site):
		"""
		Searching for items linked to multiple WooCommerce sites
		"""
		sku_mode = is_sku_based_sync_enabled()
		for item_data in items_list:
			item_woo_com_id = cstr(item_data.get("variation_id") or item_data.get("product_id"))

			if sku_mode:
				sku = normalize_sku(item_data.get("sku"))
				if sku:
					existing_item = get_erpnext_item_by_sku(sku, include_disabled=True)
					if existing_item:
						if item_woo_com_id and item_woo_com_id != "0":
							link_woocommerce_product_to_item(existing_item, woocommerce_site, item_woo_com_id)
						continue

			# Deleted items will have a "0" for variation_id/product_id
			if item_woo_com_id != "0":
				woocommerce_product_name = generate_woocommerce_record_name_from_domain_and_id(
					woocommerce_site, item_woo_com_id
				)
				run_item_sync(woocommerce_product_name=woocommerce_product_name)

	def set_items_in_sales_order(self, new_sales_order, wc_order):
		"""
		Customised version of set_items_in_sales_order to allow searching for items linked to
		multiple WooCommerce sites
		"""
		wc_server = frappe.get_cached_doc("WooCommerce Server", new_sales_order.woocommerce_server)
		if not wc_server.warehouse:
			frappe.throw(_("Please set Warehouse in WooCommerce Server"))

		sku_mode = is_sku_based_sync_enabled()

		for item in json.loads(wc_order.line_items):
			woocomm_item_id = item.get("variation_id") or item.get("product_id")

			if sku_mode:
				sku = normalize_sku(item.get("sku"))
				found_item = None
				if sku:
					found_item = get_erpnext_item_by_sku(sku, include_disabled=False)
					if not found_item and frappe.db.exists(
						"Item", {"item_code": sku, "disabled": 1}
					):
						frappe.throw(
							_("Item {0} matches WooCommerce SKU {0} but is disabled in ERPNext").format(
								sku
							)
						)
				if not found_item:
					if woocomm_item_id == 0:
						found_item = create_placeholder_item(new_sales_order)
					elif not sku:
						iws = frappe.qb.DocType("Item WooCommerce Server")
						itm = frappe.qb.DocType("Item")
						item_codes = (
							frappe.qb.from_(iws)
							.join(itm)
							.on(iws.parent == itm.name)
							.where(
								(iws.woocommerce_id == cstr(woocomm_item_id))
								& (iws.woocommerce_server == new_sales_order.woocommerce_server)
								& (itm.disabled == 0)
							)
							.select(iws.parent)
							.limit(1)
						).run(as_dict=True)
						found_item = frappe.get_doc("Item", item_codes[0].parent) if item_codes else None

				if not found_item:
					frappe.throw(
						_("No enabled ERPNext Item found for WooCommerce SKU {0} (product ID {1})").format(
							sku or "(blank)", woocomm_item_id
						)
					)
			else:
				# Deleted items will have a "0" for variation_id/product_id
				if woocomm_item_id == 0:
					found_item = create_placeholder_item(new_sales_order)
				else:
					iws = frappe.qb.DocType("Item WooCommerce Server")
					itm = frappe.qb.DocType("Item")
					item_codes = (
						frappe.qb.from_(iws)
						.join(itm)
						.on(iws.parent == itm.name)
						.where(
							(iws.woocommerce_id == cstr(woocomm_item_id))
							& (iws.woocommerce_server == new_sales_order.woocommerce_server)
							& (itm.disabled == 0)
						)
						.select(iws.parent)
						.limit(1)
					).run(as_dict=True)

					found_item = frappe.get_doc("Item", item_codes[0].parent) if item_codes else None

				if not found_item:
					frappe.throw(
						_("No enabled ERPNext Item is linked to WooCommerce item {0}").format(woocomm_item_id)
					)

			stock_uom = found_item.stock_uom
			order_uom = wc_server.uom or stock_uom
			conversion_factor = 1.0
			if order_uom != stock_uom:
				conversion_factor = (
					get_conversion_factor(found_item.name, order_uom).get("conversion_factor") or 0
				)
				if not conversion_factor:
					frappe.throw(
						_("No valid UOM conversion exists for item {0}").format(found_item.name)
					)

			rate = item.get("price")
			# If we are applying a Sales Taxes and Charges Template (as opposed to Actual Tax), then we need to
			# determine if the item price should include tax or not
			if wc_server.enable_tax_lines_sync and not wc_server.use_actual_tax_type:
				tax_template = frappe.get_cached_doc(
					"Sales Taxes and Charges Template", wc_server.sales_taxes_and_charges_template
				)
				if tax_template.taxes[0].included_in_print_rate:
					rate = get_tax_inc_price_for_woocommerce_line_item(item)

			new_sales_order_line = {
				"item_code": found_item.name,
				"item_name": found_item.item_name,
				"description": found_item.item_name,
				"delivery_date": new_sales_order.delivery_date,
				"qty": item.get("quantity"),
				"rate": rate,
				"uom": order_uom,
				"stock_uom": stock_uom,
				"conversion_factor": conversion_factor,
				"warehouse": wc_server.warehouse,
				"discount_percentage": 100 if item.get("price") == 0 else 0,
			}

			# Process Order Item Line Field Mappings
			self.set_sales_order_item_fields(woocommerce_order_line_item=item, so_item=new_sales_order_line)

			new_sales_order.append(
				"items",
				new_sales_order_line,
			)

			if wc_server.enable_tax_lines_sync:
				if not wc_server.use_actual_tax_type:
					new_sales_order.taxes_and_charges = wc_server.sales_taxes_and_charges_template

					# Trigger taxes calculation
					new_sales_order.set_missing_lead_customer_details()
				else:
					ordered_items_tax = item.get("total_tax")
					add_tax_details(new_sales_order, ordered_items_tax, "Ordered Item tax", wc_server.tax_account)

		# If a Shipping Rule is added, shipping charges will be determined by the Shipping Rule. If not, then
		# get it from the WooCommerce Order
		if not new_sales_order.shipping_rule:
			add_tax_details(
				new_sales_order, wc_order.shipping_tax, "Shipping Tax", wc_server.f_n_f_tax_account
			)
			add_tax_details(
				new_sales_order,
				wc_order.shipping_total,
				"Shipping Total",
				wc_server.f_n_f_account,
			)

		# Handle scenario where Woo Order has no items, then manually set the total
		if len(new_sales_order.items) == 0:
			new_sales_order.base_grand_total = float(wc_order.total)
			new_sales_order.grand_total = float(wc_order.total)
			new_sales_order.base_rounded_total = float(wc_order.total)
			new_sales_order.rounded_total = float(wc_order.total)

	def set_fee_lines_in_sales_order(self, new_sales_order, wc_order):
		"""
		If enabled, Synchronise Fee Lines from Woo Order to ERPNext Sales Order
		"""
		wc_server = frappe.get_cached_doc("WooCommerce Server", new_sales_order.woocommerce_server)
		if wc_server.enable_order_fees_sync:
			if not wc_server.account_for_order_fee_lines:
				frappe.throw(_("Please set 'Account for Order Fee Lines' in WooCommerce Server"))
			if not wc_server.account_for_negative_order_fee_lines:
				frappe.throw(_("Please set 'Account for Negative Order Fee Lines' in WooCommerce Server"))
			if not wc_order.fee_lines:
				return
			for fee_line in json.loads(wc_order.fee_lines):

				# Add line for fee in Taxes and Charges table
				new_sales_order.append(
					"taxes",
					{
						"charge_type": "Actual",
						"account_head": wc_server.account_for_order_fee_lines
						if float(fee_line["total"]) > 0
						else wc_server.account_for_negative_order_fee_lines,
						"tax_amount": fee_line["total"],
						"description": fee_line["name"],
					},
				)

				# Add line for fee's taxes in Taxes and Charges table
				if fee_line["tax_status"] == "taxable" or len(fee_line["taxes"]) > 0:
					if not wc_server.tax_account_for_order_fee_lines:
						frappe.throw(_("Please set 'Tax Account for Order Fee Lines' in WooCommerce Server"))

					for fee_line_tax in fee_line["taxes"]:
						new_sales_order.append(
							"taxes",
							{
								"charge_type": "Actual",
								"account_head": wc_server.tax_account_for_order_fee_lines,
								"tax_amount": fee_line_tax["total"],
								"description": fee_line["name"] + " " + _("Tax"),
							},
						)

	def set_sales_order_item_fields(
		self, woocommerce_order_line_item: Dict, so_item: Union[SalesOrderItem, Dict]
	) -> Tuple[bool, WooCommerceOrder]:
		"""
		If there exist any Order Item Line Field Mappings on `WooCommerce Server`, attempt to set their values from
		the WooCommerce Order Line Item to the ERPNext Sales Order Item

		Returns true if woocommerce_order_line_item was changed
		"""
		so_item_dirty = False
		if so_item and self.woocommerce_order:
			wc_server = frappe.get_cached_doc(
				"WooCommerce Server", self.woocommerce_order.woocommerce_server
			)
			if wc_server.order_line_item_field_map:
				for map in wc_server.order_line_item_field_map:
					erpnext_item_field_name = map.erpnext_field_name.split(" | ")

					# We expect woocommerce_field_name to be valid JSONPath
					jsonpath_expr = parse(map.woocommerce_field_name)
					woocommerce_order_line_item_field_matches = jsonpath_expr.find(woocommerce_order_line_item)

					if len(woocommerce_order_line_item_field_matches) > 0:
						if type(so_item) is dict:
							so_item[erpnext_item_field_name[0]] = woocommerce_order_line_item_field_matches[0].value
						else:
							setattr(
								so_item, erpnext_item_field_name[0], woocommerce_order_line_item_field_matches[0].value
							)
							so_item_dirty = True
			return so_item_dirty, so_item

	def create_or_update_address(self, wc_order: WooCommerceOrder):
		"""
		If the address(es) exist, update it, else create it
		"""
		addresses = get_addresses_linking_to(
			"Customer", self.customer.name, fields=["name", "is_primary_address", "is_shipping_address"]
		)

		existing_billing_address = next(
			(addr for addr in addresses if addr.is_primary_address == 1), None
		)
		existing_shipping_address = next(
			(addr for addr in addresses if addr.is_shipping_address == 1), None
		)

		raw_billing_data = json.loads(wc_order.billing)
		raw_shipping_data = json.loads(wc_order.shipping)

		address_keys_to_compare = [
			"first_name",
			"last_name",
			"company",
			"address_1",
			"address_2",
			"city",
			"state",
			"postcode",
			"country",
		]
		address_keys_same = [
			True if raw_billing_data[key] == raw_shipping_data[key] else False
			for key in address_keys_to_compare
		]

		if all(address_keys_same):
			# Use one address for both billing and shipping
			address = existing_billing_address or existing_shipping_address
			if address:
				self.update_address(
					address.name, raw_billing_data, self.customer, is_primary_address=1, is_shipping_address=1
				)
			else:
				self.create_address(
					raw_billing_data, self.customer, "Billing", is_primary_address=1, is_shipping_address=1
				)
		else:
			# Handle billing address
			if existing_billing_address:
				self.update_address(
					existing_billing_address.name,
					raw_billing_data,
					self.customer,
					is_primary_address=1,
					is_shipping_address=0,
				)
			else:
				self.create_address(
					raw_billing_data, self.customer, "Billing", is_primary_address=1, is_shipping_address=0
				)

			# Handle shipping address
			if existing_shipping_address:
				self.update_address(
					existing_shipping_address.name,
					raw_shipping_data,
					self.customer,
					is_primary_address=0,
					is_shipping_address=1,
				)
			else:
				self.create_address(
					raw_shipping_data, self.customer, "Shipping", is_primary_address=0, is_shipping_address=1
				)

	def create_address(
		self, raw_data: Dict, customer, address_type, is_primary_address=0, is_shipping_address=0
	):
		title_convention = frappe.db.get_value(
			"WooCommerce Server", self.woocommerce_order.woocommerce_server, "address_title_convention"
		)
		address = frappe.new_doc("Address")

		address.address_type = address_type
		address.address_line1 = raw_data.get("address_1", "Not Provided")
		address.address_line2 = raw_data.get("address_2", "Not Provided")
		address.city = raw_data.get("city", "Not Provided")
		address.country = frappe.get_value("Country", {"code": raw_data.get("country", "IN").lower()})
		address.state = raw_data.get("state")
		address.pincode = raw_data.get("postcode")
		address.phone = raw_data.get("phone")
		address.address_title = (
			customer.customer_name
			if title_convention == "Customer Name only"
			else f"{customer.name}-{address.address_type}"
		)
		address.is_primary_address = is_primary_address
		address.is_shipping_address = is_shipping_address
		address.append("links", {"link_doctype": "Customer", "link_name": customer.name})

		meta_data = self.woocommerce_order.meta_data
		address.state       = self.get_meta_value(meta_data, "billing_area")
		address.custom_block      = self.get_meta_value(meta_data, "billing_block")
		address.custom_street     = self.get_meta_value(meta_data, "billing_street")
		address.custom_gada       = self.get_meta_value(meta_data, "billing_gada")
		address.custom_house      = self.get_meta_value(meta_data, "billing_house")
		address.custom_floor      = self.get_meta_value(meta_data, "billing_floor")
		address.custom_apartment  = self.get_meta_value(meta_data, "billing_apartment")

		address.flags.ignore_mandatory = True
		address.save()

	def update_address(
		self, address_name, raw_data: Dict, customer, is_primary_address=0, is_shipping_address=0
	):
		title_convention = frappe.db.get_value(
			"WooCommerce Server", self.woocommerce_order.woocommerce_server, "address_title_convention"
		)
		address = frappe.get_doc("Address", address_name)

		address.address_line1 = raw_data.get("address_1", "Not Provided")
		address.address_line2 = raw_data.get("address_2", "Not Provided")
		address.city = raw_data.get("city", "Not Provided")
		address.country = frappe.get_value("Country", {"code": raw_data.get("country", "IN").lower()})
		address.state = raw_data.get("state")
		address.pincode = raw_data.get("postcode")
		address.phone = raw_data.get("phone")
		address.address_title = (
			customer.customer_name
			if title_convention == "Customer Name only"
			else f"{customer.name}-{address.address_type}"
		)
		address.is_primary_address = is_primary_address
		address.is_shipping_address = is_shipping_address

		meta_data = self.woocommerce_order.meta_data
		address.state       = self.get_meta_value(meta_data, "billing_area")
		address.custom_block      = self.get_meta_value(meta_data, "billing_block")
		address.custom_street     = self.get_meta_value(meta_data, "billing_street")
		address.custom_gada       = self.get_meta_value(meta_data, "billing_gada")
		address.custom_house      = self.get_meta_value(meta_data, "billing_house")
		address.custom_floor      = self.get_meta_value(meta_data, "billing_floor")
		address.custom_apartment  = self.get_meta_value(meta_data, "billing_apartment")

		address.flags.ignore_mandatory = True
		address.save()

	def get_meta_value(self, meta_data, key):
		try:
			parsed = json.loads(meta_data) if isinstance(meta_data, str) else meta_data
			for meta in parsed:
				if meta.get("key") == key or meta.get("key") == f"_{key}":
					return meta.get("value")
		except Exception:
			frappe.log_error(frappe.get_traceback(), f"WooCommerce meta parse error for key: {key}")
		return None


def get_list_of_wc_orders(
	date_time_from: Optional[datetime] = None,
	sales_order: Optional[SalesOrder] = None,
	status: Optional[str] = None,
):
	"""
	Fetches a list of WooCommerce Orders within a specified date range or linked with a Sales Order, using pagination.

	At least one of date_time_from, or sales_order parameters are required
	"""
	if not any([date_time_from, sales_order]):
		raise ValueError("At least one of date_time_from or sales_order parameters are required")

	wc_records_per_page_limit = 100
	page_length = wc_records_per_page_limit
	new_results = True
	start = 0
	filters = []
	wc_orders = []

	wc_settings = frappe.get_cached_doc("WooCommerce Integration Settings")
	minimum_creation_date = wc_settings.minimum_creation_date

	# Build filters
	if date_time_from:
		filters.append(["WooCommerce Order", "date_modified", ">", date_time_from])
	if minimum_creation_date:
		filters.append(["WooCommerce Order", "date_created", ">", minimum_creation_date])
	if sales_order:
		filters.append(["WooCommerce Order", "id", "=", sales_order.woocommerce_id])
	if status:
		filters.append(["WooCommerce Order", "status", "=", status])

	while new_results:
		woocommerce_order = frappe.get_doc({"doctype": "WooCommerce Order"})
		new_results = woocommerce_order.get_list(
			args={"filters": filters, "page_lenth": page_length, "start": start, "as_doc": True}
		)
		for wc_order in new_results:
			wc_orders.append(wc_order)
		start += page_length
		if len(new_results) < page_length:
			new_results = []

	return wc_orders


def rename_address(address, customer):
	old_address_title = address.name
	new_address_title = customer.name + "-" + address.address_type
	address.address_title = customer.customer_name
	address.save()

	frappe.rename_doc("Address", old_address_title, new_address_title)


def create_contact(data, customer):
	email = data.get("email", None)
	phone = data.get("phone", None)

	if not email and not phone:
		return

	contact = frappe.new_doc("Contact")
	contact.first_name = data.get("first_name")
	contact.last_name = data.get("last_name")
	contact.is_primary_contact = 1
	contact.is_billing_contact = 1

	if phone:
		contact.add_phone(phone, is_primary_mobile_no=1, is_primary_phone=1)

	if email:
		contact.add_email(email, is_primary=1)

	contact.append("links", {"link_doctype": "Customer", "link_name": customer.name})

	contact.flags.ignore_mandatory = True
	contact.save()

	return contact


def add_tax_details(sales_order, price, desc, tax_account_head):
	sales_order.append(
		"taxes",
		{
			"charge_type": "Actual",
			"account_head": tax_account_head,
			"tax_amount": price,
			"description": desc,
		},
	)


def get_tax_inc_price_for_woocommerce_line_item(line_item: Dict):
	"""
	WooCommerce's Line Item "price" field will always show the tax excluding amount.
	This function calculates the tax inclusive rate for an item
	"""
	return (float(line_item.get("subtotal")) + float(line_item.get("subtotal_tax"))) / float(
		line_item.get("quantity")
	)


def create_placeholder_item(sales_order: SalesOrder):
	"""
	Create a placeholder Item for deleted WooCommerce Products
	"""
	wc_server = frappe.get_cached_doc("WooCommerce Server", sales_order.woocommerce_server)
	if not frappe.db.exists("Item", "DELETED_WOOCOMMERCE_PRODUCT"):
		item = frappe.new_doc("Item")
		item.item_code = "DELETED_WOOCOMMERCE_PRODUCT"
		item.item_name = "Deletet WooCommerce Product"
		item.description = "Deletet WooCommerce Product"
		item.item_group = "All Item Groups"
		item.stock_uom = wc_server.uom
		item.is_stock_item = 0
		item.is_fixed_asset = 0
		item.opening_stock = 0
		item.flags.created_by_sync = True
		item.save()
	else:
		item = frappe.get_doc("Item", "DELETED_WOOCOMMERCE_PRODUCT")
	return item


def get_addresses_linking_to(doctype, docname, fields=None):
	"""Return a list of Addresses containing a link to the given document."""
	return frappe.get_all(
		"Address",
		fields=fields,
		filters=[
			["Dynamic Link", "link_doctype", "=", doctype],
			["Dynamic Link", "link_name", "=", docname],
		],
	)
