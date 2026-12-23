from typing import Any, Dict, List, Optional

import frappe

from woocommerce_fusion.tasks.sku_utils import (
	_extract_total_pages,
	_parse_product_list_response,
	extract_translation_ids,
	fetch_wc_product_by_id,
	normalize_sku,
)
from woocommerce_fusion.tasks.utils import APIWithRequestLogging

verify_ssl = not frappe._dev_server


def _fetch_all_raw_wc_products(wc_api) -> List[Dict[str, Any]]:
	"""
	Read-only helper that fetches all WooCommerce products (including variations
	and translation counterparts) for pre-flight SKU auditing.
	"""
	use_lang_all = True
	first_resp = None
	first_page: Optional[List[Dict[str, Any]]] = None
	try:
		candidate = wc_api.get("products", params={"per_page": 100, "page": 1, "lang": "all"})
		parsed = _parse_product_list_response(candidate)
		if parsed:
			first_resp = candidate
			first_page = parsed
	except Exception:
		first_page = None

	if not first_page:
		use_lang_all = False
		try:
			candidate = wc_api.get("products", params={"per_page": 100, "page": 1})
			parsed = _parse_product_list_response(candidate)
			if parsed is not None:
				first_resp = candidate
				first_page = parsed
		except Exception:
			return []

	if not first_page:
		return []

	raw_products: List[Dict[str, Any]] = list(first_page)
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
			raw_products.extend(page_items)

	by_id: Dict[int, Dict[str, Any]] = {}
	variable_ids: List[int] = []

	for prod in raw_products:
		if not isinstance(prod, dict) or not prod.get("id"):
			continue
		pid = int(prod["id"])
		by_id[pid] = prod
		if prod.get("type") == "variable":
			variable_ids.append(pid)

	for prod in list(by_id.values()):
		for trans_id in extract_translation_ids(prod):
			if trans_id in by_id:
				continue
			trans_prod = fetch_wc_product_by_id(wc_api, trans_id)
			if trans_prod:
				tid = int(trans_prod["id"])
				by_id[tid] = trans_prod
				if trans_prod.get("type") == "variable":
					variable_ids.append(tid)

	for parent_id in sorted(set(variable_ids)):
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
				if vid not in by_id:
					v_copy = dict(variation)
					v_copy.setdefault("parent_id", parent_id)
					by_id[vid] = v_copy
			v_total_pages = _extract_total_pages(v_resp, fallback=0)
			if v_total_pages and v_page >= v_total_pages:
				break
			if len(variations) < 100:
				break
			v_page += 1

	return list(by_id.values())


def _audit_single_server(wc_server) -> Dict[str, Any]:
	wc_api = APIWithRequestLogging(
		url=wc_server.woocommerce_server_url,
		consumer_key=wc_server.api_consumer_key,
		consumer_secret=wc_server.api_consumer_secret,
		version="wc/v3",
		timeout=40,
		verify_ssl=verify_ssl,
	)

	products = _fetch_all_raw_wc_products(wc_api)
	products_by_id = {int(p["id"]): p for p in products if p.get("id")}

	wc_products_missing_sku: List[Dict[str, Any]] = []
	wc_skus = set()
	wc_sku_by_id: Dict[int, Optional[str]] = {}
	seen_translation_groups = set()
	wc_translation_sku_mismatches: List[Dict[str, Any]] = []

	for prod in products:
		pid = int(prod["id"])
		sku = normalize_sku(prod.get("sku"))
		wc_sku_by_id[pid] = sku
		if not sku:
			wc_products_missing_sku.append(
				{
					"id": pid,
					"parent_id": int(prod.get("parent_id") or 0),
					"type": prod.get("type"),
					"lang": prod.get("lang"),
					"name": prod.get("name"),
				}
			)
		else:
			wc_skus.add(sku)

		trans_ids = extract_translation_ids(prod)
		if trans_ids:
			group_ids = tuple(sorted(set([pid] + trans_ids)))
			if group_ids not in seen_translation_groups:
				seen_translation_groups.add(group_ids)
				group_skus = {}
				for gid in group_ids:
					gprod = products_by_id.get(gid)
					if gprod is not None:
						group_skus[str(gid)] = {
							"sku": normalize_sku(gprod.get("sku")),
							"lang": gprod.get("lang"),
						}
				distinct_skus = {entry["sku"] for entry in group_skus.values()}
				if len(distinct_skus) > 1 or None in distinct_skus:
					wc_translation_sku_mismatches.append(
						{
							"product_ids": list(group_ids),
							"entries": group_skus,
						}
					)

	# Inspect ERPNext Items
	erpnext_items = frappe.get_all(
		"Item",
		fields=["name", "item_code", "item_name", "disabled"],
	)
	items_by_code = {item.item_code: item for item in erpnext_items}

	erpnext_disabled_sku_collisions: List[Dict[str, Any]] = []
	wc_skus_missing_in_erpnext: List[str] = []

	for sku in sorted(wc_skus):
		item = items_by_code.get(sku)
		if not item:
			wc_skus_missing_in_erpnext.append(sku)
		elif item.disabled:
			erpnext_disabled_sku_collisions.append(
				{
					"sku": sku,
					"item_code": item.item_code,
					"item_name": item.item_name,
				}
			)

	# Check ERPNext items linked to WooCommerce IDs whose SKU != item_code
	linked_rows = frappe.get_all(
		"Item WooCommerce Server",
		filters={"woocommerce_server": wc_server.name},
		fields=["parent", "woocommerce_id", "enabled"],
	)
	erpnext_duplicate_or_mismatched_items: List[Dict[str, Any]] = []
	for row in linked_rows:
		wc_id_raw = (row.woocommerce_id or "").strip()
		if not wc_id_raw:
			continue
		try:
			wc_id = int(wc_id_raw)
		except (TypeError, ValueError):
			continue
		wc_sku = wc_sku_by_id.get(wc_id)
		item = items_by_code.get(row.parent)
		item_code = item.item_code if item else row.parent
		if wc_id in wc_sku_by_id and normalize_sku(item_code) != wc_sku:
			bins = frappe.get_all(
				"Bin",
				filters={"item_code": item_code},
				fields=["actual_qty"],
			)
			total_qty = sum(float(b.actual_qty or 0) for b in bins)
			erpnext_duplicate_or_mismatched_items.append(
				{
					"item_code": item_code,
					"disabled": bool(item.disabled) if item else None,
					"linked_woocommerce_id": wc_id,
					"wc_sku": wc_sku,
					"enabled": bool(row.enabled),
					"total_actual_qty": total_qty,
				}
			)

	return {
		"woocommerce_server": wc_server.name,
		"summary": {
			"total_wc_products_scanned": len(products),
			"distinct_wc_skus": len(wc_skus),
			"wc_products_missing_sku": len(wc_products_missing_sku),
			"wc_translation_sku_mismatches": len(wc_translation_sku_mismatches),
			"erpnext_disabled_sku_collisions": len(erpnext_disabled_sku_collisions),
			"erpnext_duplicate_or_mismatched_items": len(erpnext_duplicate_or_mismatched_items),
			"wc_skus_missing_in_erpnext": len(wc_skus_missing_in_erpnext),
		},
		"wc_products_missing_sku": wc_products_missing_sku,
		"wc_translation_sku_mismatches": wc_translation_sku_mismatches,
		"erpnext_disabled_sku_collisions": erpnext_disabled_sku_collisions,
		"erpnext_duplicate_or_mismatched_items": erpnext_duplicate_or_mismatched_items,
		"wc_skus_missing_in_erpnext": wc_skus_missing_in_erpnext,
	}


@frappe.whitelist()
def audit_sku_readiness(woocommerce_server: Optional[str] = None) -> Dict[str, Any]:
	"""
	Read-only pre-flight audit reporting SKU readiness and conflicts before enabling
	`woocommerce_sku_based_sync` on a site. Makes ZERO writes to ERPNext or WooCommerce.
	"""
	if getattr(frappe, "request", None):
		frappe.only_for("System Manager")

	if woocommerce_server:
		server_names = [woocommerce_server]
	else:
		server_names = frappe.get_all(
			"WooCommerce Server",
			filters={"enable_sync": 1},
			pluck="name",
		)

	servers_report = []
	for server_name in server_names:
		wc_server = frappe.get_cached_doc("WooCommerce Server", server_name)
		servers_report.append(_audit_single_server(wc_server))

	return {
		"site": getattr(getattr(frappe, "local", None), "site", None),
		"servers": servers_report,
	}
