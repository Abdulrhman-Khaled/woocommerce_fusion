from typing import Any, Dict, List, Optional

import frappe
from frappe.utils.data import cstr


def is_sku_based_sync_enabled() -> bool:
	"""
	Dynamically check whether SKU-based multilingual sync is enabled for the current site.
	Never cache at module import time because multiple sites share one bench process.
	"""
	conf = getattr(frappe, "conf", None)
	if not conf:
		return False
	return bool(conf.get("woocommerce_sku_based_sync"))


def normalize_sku(sku: Optional[Any]) -> Optional[str]:
	"""Return a stripped SKU string, or None when blank."""
	if sku is None:
		return None
	normalized = cstr(sku).strip()
	return normalized or None


def get_erpnext_item_by_sku(sku: Optional[str], include_disabled: bool = True):
	"""Return the ERPNext Item document matching item_code == sku, or None."""
	normalized = normalize_sku(sku)
	if not normalized:
		return None

	filters: Dict[str, Any] = {"item_code": normalized}
	if not include_disabled:
		filters["disabled"] = 0

	item_name = frappe.db.get_value("Item", filters, "name")
	if not item_name:
		return None
	return frappe.get_doc("Item", item_name)


def link_woocommerce_product_to_item(
	item,
	woocommerce_server: str,
	woocommerce_id: Any,
	sync_hash: Optional[str] = None,
) -> int:
	"""
	Ensure (woocommerce_server, woocommerce_id) is linked in item.woocommerce_servers
	without creating duplicate Items or duplicate server/ID rows.

	Returns the 1-based idx of the matching child row.
	"""
	wc_id_str = cstr(woocommerce_id).strip()
	existing_rows = list(getattr(item, "woocommerce_servers", None) or [])

	for row in existing_rows:
		if (
			row.woocommerce_server == woocommerce_server
			and cstr(row.woocommerce_id).strip() == wc_id_str
		):
			if sync_hash is not None and getattr(row, "name", None):
				frappe.db.set_value(
					"Item WooCommerce Server",
					row.name,
					"woocommerce_last_sync_hash",
					sync_hash,
					update_modified=False,
				)
				row.woocommerce_last_sync_hash = sync_hash
			return row.idx

	matched_row = None
	for row in existing_rows:
		if row.woocommerce_server == woocommerce_server and not cstr(row.woocommerce_id).strip():
			row.woocommerce_id = wc_id_str
			row.enabled = 1
			if sync_hash is not None:
				row.woocommerce_last_sync_hash = sync_hash
			matched_row = row
			break

	if matched_row is None:
		row_data: Dict[str, Any] = {
			"woocommerce_server": woocommerce_server,
			"woocommerce_id": wc_id_str,
			"enabled": 1,
		}
		if sync_hash is not None:
			row_data["woocommerce_last_sync_hash"] = sync_hash
		matched_row = item.append("woocommerce_servers", row_data)

	item.flags.created_by_sync = True
	item.flags.ignore_mandatory = True
	item.save()

	for row in getattr(item, "woocommerce_servers", None) or []:
		if (
			row.woocommerce_server == woocommerce_server
			and cstr(row.woocommerce_id).strip() == wc_id_str
		):
			return row.idx

	return getattr(matched_row, "idx", len(getattr(item, "woocommerce_servers", None) or []))


def is_item_sync_disabled_for_server(item, woocommerce_server_name: str) -> bool:
	"""
	Return True only if the Item has rows for woocommerce_server_name and ALL of them are disabled.
	Items without any pre-linked row remain eligible for SKU-based sync.
	"""
	rows = [
		row
		for row in (getattr(item, "woocommerce_servers", None) or [])
		if row.woocommerce_server == woocommerce_server_name
	]
	return len(rows) > 0 and all(not row.enabled for row in rows)


def build_wc_product_endpoint(product_id: int, parent_id: int = 0) -> str:
	"""Build the WooCommerce REST endpoint for a simple/variable product or variation."""
	if parent_id:
		return f"products/{int(parent_id)}/variations/{int(product_id)}"
	return f"products/{int(product_id)}"


def extract_translation_ids(product: Dict[str, Any]) -> List[int]:
	"""Extract unique positive integer translation product IDs from WPML/Polylang metadata."""
	translations = product.get("translations") if isinstance(product, dict) else None
	if not isinstance(translations, dict):
		return []

	result: List[int] = []
	seen = set()
	for value in translations.values():
		try:
			tid = int(value)
		except (TypeError, ValueError):
			continue
		if tid > 0 and tid not in seen:
			seen.add(tid)
			result.append(tid)
	return result


def fetch_wc_product_by_id(wc_api, product_id: int) -> Optional[Dict[str, Any]]:
	"""Fetch a single WooCommerce product by ID; return None on non-200 or invalid shape."""
	try:
		response = wc_api.get(f"products/{int(product_id)}")
	except Exception:
		return None
	if getattr(response, "status_code", None) != 200:
		return None
	try:
		data = response.json()
	except Exception:
		return None
	if not isinstance(data, dict) or not data.get("id"):
		return None
	return data


def _parse_product_list_response(response) -> Optional[List[Dict[str, Any]]]:
	if response is None or getattr(response, "status_code", None) != 200:
		return None
	try:
		data = response.json()
	except Exception:
		return None
	if not isinstance(data, list):
		return None
	return data


def _extract_total_pages(response, fallback: int = 1) -> int:
	headers = getattr(response, "headers", None) or {}
	for key in ("X-WP-TotalPages", "x-wp-totalpages"):
		if key in headers:
			try:
				return max(1, int(headers[key]))
			except (TypeError, ValueError):
				return fallback
	return fallback


def fetch_wc_products_by_sku(wc_api, sku: str) -> List[Dict[str, Any]]:
	"""
	Query WooCommerce products matching the exact normalized SKU across languages.
	Tries `lang=all` first (WPML), then falls back to no `lang` param (Polylang / standard).
	"""
	normalized = normalize_sku(sku)
	if not normalized:
		return []

	products: Optional[List[Dict[str, Any]]] = None
	try:
		resp = wc_api.get(
			"products", params={"sku": normalized, "per_page": 100, "lang": "all"}
		)
		parsed = _parse_product_list_response(resp)
		if parsed:
			products = parsed
	except Exception:
		products = None

	if not products:
		try:
			resp = wc_api.get("products", params={"sku": normalized, "per_page": 100})
			parsed = _parse_product_list_response(resp)
			if parsed is not None:
				products = parsed
		except Exception:
			products = []

	deduped: Dict[int, Dict[str, Any]] = {}
	for prod in products or []:
		if not isinstance(prod, dict) or not prod.get("id"):
			continue
		if normalize_sku(prod.get("sku")) != normalized:
			continue
		pid = int(prod["id"])
		if pid not in deduped:
			deduped[pid] = prod

	return list(deduped.values())


def get_wc_product_targets_for_item(wc_server, wc_api, item) -> List[Dict[str, Any]]:
	"""
	Resolve all SKU-verified WooCommerce product/variation targets (across EN/AR translations)
	for an ERPNext Item on the given WooCommerce Server.

	Each returned dict has shape: {"id": int, "parent_id": int, "sku": str, "product": Optional[Dict]}.
	"""
	sku = normalize_sku(getattr(item, "item_code", None))
	if not sku:
		return []

	targets: Dict[int, Dict[str, Any]] = {}

	# Step A: SKU query + translation IDs
	for prod in fetch_wc_products_by_sku(wc_api, sku):
		pid = int(prod["id"])
		parent_id = int(prod.get("parent_id") or 0)
		targets[pid] = {
			"id": pid,
			"parent_id": parent_id,
			"sku": sku,
			"product": prod,
		}
		for trans_id in extract_translation_ids(prod):
			if trans_id in targets:
				continue
			trans_prod = fetch_wc_product_by_id(wc_api, trans_id)
			if trans_prod and normalize_sku(trans_prod.get("sku")) == sku:
				targets[trans_id] = {
					"id": int(trans_prod["id"]),
					"parent_id": int(trans_prod.get("parent_id") or 0),
					"sku": sku,
					"product": trans_prod,
				}

	# Step B: Variations under parent variable products
	variant_of = getattr(item, "variant_of", None)
	if variant_of:
		parent_item = frappe.get_doc("Item", variant_of)
		candidate_parent_ids: List[int] = []
		seen_parent_ids = set()

		parent_sku = normalize_sku(getattr(parent_item, "item_code", None))
		if parent_sku:
			for parent_prod in fetch_wc_products_by_sku(wc_api, parent_sku):
				ppid = int(parent_prod["id"])
				if ppid not in seen_parent_ids:
					seen_parent_ids.add(ppid)
					candidate_parent_ids.append(ppid)
				for trans_id in extract_translation_ids(parent_prod):
					if trans_id not in seen_parent_ids:
						seen_parent_ids.add(trans_id)
						candidate_parent_ids.append(trans_id)

		for row in getattr(parent_item, "woocommerce_servers", None) or []:
			if row.woocommerce_server == wc_server.name and row.woocommerce_id:
				try:
					ppid = int(row.woocommerce_id)
				except (TypeError, ValueError):
					continue
				if ppid > 0 and ppid not in seen_parent_ids:
					seen_parent_ids.add(ppid)
					candidate_parent_ids.append(ppid)

		for parent_id in candidate_parent_ids:
			try:
				resp = wc_api.get(
					f"products/{parent_id}/variations",
					params={"sku": sku, "per_page": 100},
				)
				variations = _parse_product_list_response(resp) or []
			except Exception:
				continue
			for variation in variations:
				if not isinstance(variation, dict) or not variation.get("id"):
					continue
				if normalize_sku(variation.get("sku")) != sku:
					continue
				vid = int(variation["id"])
				targets[vid] = {
					"id": vid,
					"parent_id": int(parent_id),
					"sku": sku,
					"product": variation,
				}

	# Step C: Stored item.woocommerce_servers rows, strictly SKU-verified
	for row in getattr(item, "woocommerce_servers", None) or []:
		if (
			row.woocommerce_server != wc_server.name
			or not row.enabled
			or not row.woocommerce_id
		):
			continue
		try:
			wc_id = int(row.woocommerce_id)
		except (TypeError, ValueError):
			continue
		if wc_id <= 0 or wc_id in targets:
			continue
		prod = fetch_wc_product_by_id(wc_api, wc_id)
		if prod and normalize_sku(prod.get("sku")) == sku:
			targets[wc_id] = {
				"id": int(prod["id"]),
				"parent_id": int(prod.get("parent_id") or 0),
				"sku": sku,
				"product": prod,
			}

	return list(targets.values())


def _index_product_entry(
	index: Dict[str, Dict[int, Dict[str, Any]]],
	product: Dict[str, Any],
	parent_id_override: Optional[int] = None,
) -> Optional[str]:
	norm_sku = normalize_sku(product.get("sku"))
	if not norm_sku:
		return None
	pid = int(product["id"])
	parent_id = (
		int(parent_id_override)
		if parent_id_override is not None
		else int(product.get("parent_id") or 0)
	)
	index.setdefault(norm_sku, {})[pid] = {
		"id": pid,
		"parent_id": parent_id,
		"sku": norm_sku,
		"product": product,
	}
	return norm_sku


def fetch_all_wc_products_indexed_by_sku(wc_api) -> Dict[str, List[Dict[str, Any]]]:
	"""
	Paginate all WooCommerce products (and variations of variable products) across languages,
	returning a mapping of normalized_sku -> list of target dicts.
	"""
	index: Dict[str, Dict[int, Dict[str, Any]]] = {}
	seen_ids = set()
	variable_product_ids: List[int] = []
	seen_variable_ids = set()

	def _record_product(prod: Dict[str, Any]) -> None:
		if not isinstance(prod, dict) or not prod.get("id"):
			return
		pid = int(prod["id"])
		if pid in seen_ids:
			return
		seen_ids.add(pid)
		_index_product_entry(index, prod)
		if prod.get("type") == "variable" and pid not in seen_variable_ids:
			seen_variable_ids.add(pid)
			variable_product_ids.append(pid)

	# Page 1: try lang=all first, fallback to no lang param
	use_lang_all = True
	first_resp = None
	first_page: Optional[List[Dict[str, Any]]] = None
	try:
		candidate_resp = wc_api.get("products", params={"per_page": 100, "page": 1, "lang": "all"})
		parsed = _parse_product_list_response(candidate_resp)
		if parsed:
			first_resp = candidate_resp
			first_page = parsed
	except Exception:
		first_page = None

	if not first_page:
		use_lang_all = False
		try:
			candidate_resp = wc_api.get("products", params={"per_page": 100, "page": 1})
			parsed = _parse_product_list_response(candidate_resp)
			if parsed is not None:
				first_resp = candidate_resp
				first_page = parsed
		except Exception:
			return {}

	if not first_page:
		return {}

	all_products: List[Dict[str, Any]] = list(first_page)
	total_pages = _extract_total_pages(first_resp, fallback=1)

	if total_pages > 1:
		for page in range(2, total_pages + 1):
			params: Dict[str, Any] = {"per_page": 100, "page": page}
			if use_lang_all:
				params["lang"] = "all"
			try:
				resp = wc_api.get("products", params=params)
				page_items = _parse_product_list_response(resp)
			except Exception:
				break
			if not page_items:
				break
			all_products.extend(page_items)
	elif len(first_page) == 100 and "X-WP-TotalPages" not in (getattr(first_resp, "headers", None) or {}) and "x-wp-totalpages" not in (getattr(first_resp, "headers", None) or {}):
		page = 2
		while True:
			params = {"per_page": 100, "page": page}
			if use_lang_all:
				params["lang"] = "all"
			try:
				resp = wc_api.get("products", params=params)
				page_items = _parse_product_list_response(resp)
			except Exception:
				break
			if not page_items:
				break
			all_products.extend(page_items)
			if len(page_items) < 100:
				break
			page += 1

	pending_translation_ids: List[int] = []
	for prod in all_products:
		if not isinstance(prod, dict) or not prod.get("id"):
			continue
		_record_product(prod)
		for trans_id in extract_translation_ids(prod):
			if trans_id not in seen_ids:
				pending_translation_ids.append(trans_id)

	for trans_id in pending_translation_ids:
		if trans_id in seen_ids:
			continue
		trans_prod = fetch_wc_product_by_id(wc_api, trans_id)
		if trans_prod:
			_record_product(trans_prod)

	# Fetch variations for every discovered variable product
	for parent_id in variable_product_ids:
		v_page = 1
		while True:
			try:
				v_resp = wc_api.get(
					f"products/{parent_id}/variations",
					params={"per_page": 100, "page": v_page},
				)
				variations = _parse_product_list_response(v_resp)
			except Exception:
				break
			if not variations:
				break
			for variation in variations:
				if not isinstance(variation, dict) or not variation.get("id"):
					continue
				vid = int(variation["id"])
				if vid in seen_ids:
					continue
				seen_ids.add(vid)
				_index_product_entry(index, variation, parent_id_override=parent_id)
			v_total_pages = _extract_total_pages(v_resp, fallback=0)
			if v_total_pages and v_page >= v_total_pages:
				break
			if len(variations) < 100:
				break
			v_page += 1

	return {sku: list(id_map.values()) for sku, id_map in index.items()}
