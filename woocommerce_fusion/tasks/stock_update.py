import math

import frappe

from woocommerce_fusion.tasks.sku_utils import (
	build_wc_product_endpoint,
	fetch_all_wc_products_indexed_by_sku,
	get_wc_product_targets_for_item,
	is_item_sync_disabled_for_server,
	is_sku_based_sync_enabled,
	normalize_sku,
)
from woocommerce_fusion.tasks.utils import APIWithRequestLogging

verify_ssl = not frappe._dev_server


def update_stock_levels_for_woocommerce_item(doc, method):
	if not frappe.flags.in_test:
		if doc.doctype in ("Stock Entry", "Stock Reconciliation", "Sales Invoice", "Delivery Note"):
			# Check if there are any enabled WooCommerce Servers with stock sync enabled
			if (
				len(
					frappe.get_list(
						"WooCommerce Server", filters={"enable_sync": 1, "enable_stock_level_synchronisation": 1}
					)
				)
				> 0
			):
				if doc.doctype == "Sales Invoice":
					if doc.update_stock == 0:
						return
				item_codes = [row.item_code for row in doc.items]
				for item_code in item_codes:
					frappe.enqueue(
						"woocommerce_fusion.tasks.stock_update.update_stock_levels_on_woocommerce_site",
						enqueue_after_commit=True,
						item_code=item_code,
					)


def _calculate_stock_quantity(bins, wc_server) -> int:
	warehouse_names = {row.warehouse for row in wc_server.warehouses}
	return math.floor(
		sum(
			bin.actual_qty
			if not wc_server.subtract_reserved_stock
			else bin.actual_qty - bin.reserved_qty
			for bin in bins
			if bin.warehouse in warehouse_names
		)
	)


def update_stock_levels_for_all_enabled_items_in_background():
	"""
	Get all enabled ERPNext Items and post stock updates to WooCommerce
	"""
	if is_sku_based_sync_enabled():
		frappe.enqueue(
			"woocommerce_fusion.tasks.stock_update.sync_all_stock_levels_by_sku",
			queue="long",
			timeout=3600,
		)
		return

	erpnext_items = []
	current_page_length = 500
	start = 0

	# Get all items, 500 records at a time
	while current_page_length == 500:
		items = frappe.db.get_all(
			doctype="Item",
			filters={"disabled": 0},
			fields=["name"],
			start=start,
			page_length=500,
		)
		erpnext_items.extend(items)
		current_page_length = len(items)
		start += current_page_length

	for item in erpnext_items:
		frappe.enqueue(
			"woocommerce_fusion.tasks.stock_update.update_stock_levels_on_woocommerce_site",
			item_code=item.name,
		)


def sync_all_stock_levels_by_sku():
	"""
	Bulk SKU-based stock sync using paginated WooCommerce catalog fetch.
	Only sends PUT requests when stock_quantity actually changed.
	"""
	server_names = frappe.get_list(
		"WooCommerce Server",
		filters={"enable_sync": 1, "enable_stock_level_synchronisation": 1},
		pluck="name",
	)
	for server_name in server_names:
		wc_server = frappe.get_cached_doc("WooCommerce Server", server_name)
		wc_api = APIWithRequestLogging(
			url=wc_server.woocommerce_server_url,
			consumer_key=wc_server.api_consumer_key,
			consumer_secret=wc_server.api_consumer_secret,
			version="wc/v3",
			timeout=40,
			verify_ssl=verify_ssl,
		)
		sku_index = fetch_all_wc_products_indexed_by_sku(wc_api)
		if not sku_index:
			continue

		matching_items = frappe.db.get_all(
			doctype="Item",
			filters={
				"disabled": 0,
				"is_stock_item": 1,
				"item_code": ["in", list(sku_index.keys())],
			},
			fields=["name", "item_code"],
		)
		for item_row in matching_items:
			item = frappe.get_doc("Item", item_row.name)
			if is_item_sync_disabled_for_server(item, server_name):
				continue
			sku = normalize_sku(item.item_code)
			targets = sku_index.get(sku) or []
			if not targets:
				continue
			bins = frappe.get_list(
				"Bin",
				{"item_code": item.item_code},
				["name", "warehouse", "reserved_qty", "actual_qty"],
			)
			stock_qty = _calculate_stock_quantity(bins, wc_server)
			data_to_post = {"stock_quantity": stock_qty}

			for target in targets:
				product = target.get("product")
				if product is not None and product.get("stock_quantity") == stock_qty:
					continue
				endpoint = build_wc_product_endpoint(target["id"], target["parent_id"])
				try:
					response = wc_api.put(endpoint=endpoint, data=data_to_post)
				except Exception as err:
					error_message = (
						f"operation=stock_update endpoint_type=product exception={type(err).__name__}"
					)
					frappe.log_error("WooCommerce Error", error_message)
					continue
				if response.status_code != 200:
					error_message = (
						f"operation=stock_update endpoint_type=product response_status={response.status_code}"
					)
					frappe.log_error("WooCommerce Error", error_message)


@frappe.whitelist()
def update_stock_levels_on_woocommerce_site(item_code):
	"""
	Updates stock levels of an item on all its associated WooCommerce sites.

	This function fetches the item from the database, then for each associated
	WooCommerce site, it retrieves the current inventory, calculates the new stock quantity,
	and posts the updated stock levels back to the WooCommerce site.
	"""
	item = frappe.get_doc("Item", item_code)

	if is_sku_based_sync_enabled():
		if not item.is_stock_item or item.disabled or not normalize_sku(getattr(item, "item_code", None)):
			return False

		bins = frappe.get_list(
			"Bin", {"item_code": item_code}, ["name", "warehouse", "reserved_qty", "actual_qty"]
		)
		server_names = frappe.get_list(
			"WooCommerce Server",
			filters={"enable_sync": 1, "enable_stock_level_synchronisation": 1},
			pluck="name",
		)
		for server_name in server_names:
			if is_item_sync_disabled_for_server(item, server_name):
				continue
			wc_server = frappe.get_cached_doc("WooCommerce Server", server_name)
			if not wc_server or not wc_server.enable_sync or not wc_server.enable_stock_level_synchronisation:
				continue
			wc_api = APIWithRequestLogging(
				url=wc_server.woocommerce_server_url,
				consumer_key=wc_server.api_consumer_key,
				consumer_secret=wc_server.api_consumer_secret,
				version="wc/v3",
				timeout=40,
				verify_ssl=verify_ssl,
			)
			targets = get_wc_product_targets_for_item(wc_server, wc_api, item)
			if not targets:
				continue

			data_to_post = {"stock_quantity": _calculate_stock_quantity(bins, wc_server)}
			for target in targets:
				endpoint = build_wc_product_endpoint(target["id"], target["parent_id"])
				try:
					response = wc_api.put(endpoint=endpoint, data=data_to_post)
				except Exception as err:
					error_message = (
						f"operation=stock_update endpoint_type=product exception={type(err).__name__}"
					)
					frappe.log_error("WooCommerce Error", error_message)
					raise err
				if response.status_code != 200:
					error_message = (
						f"operation=stock_update endpoint_type=product response_status={response.status_code}"
					)
					frappe.log_error("WooCommerce Error", error_message)
					raise ValueError(error_message)

		return True

	if len(item.woocommerce_servers) == 0 or not item.is_stock_item or item.disabled:
		return False
	else:
		bins = frappe.get_list(
			"Bin", {"item_code": item_code}, ["name", "warehouse", "reserved_qty", "actual_qty"]
		)

		for wc_site in item.woocommerce_servers:
			if wc_site.woocommerce_id:
				woocommerce_id = wc_site.woocommerce_id
				woocommerce_server = wc_site.woocommerce_server
				wc_server = frappe.get_cached_doc("WooCommerce Server", woocommerce_server)

				if (
					not wc_server
					or not wc_server.enable_sync
					or not wc_site.enabled
					or not wc_server.enable_stock_level_synchronisation
				):
					continue

				wc_api = APIWithRequestLogging(
					url=wc_server.woocommerce_server_url,
					consumer_key=wc_server.api_consumer_key,
					consumer_secret=wc_server.api_consumer_secret,
					version="wc/v3",
					timeout=40,
					verify_ssl=verify_ssl,
				)

				# Sum all quantities from select warehouses and round the total down (WooCommerce API doesn't accept float values)
				data_to_post = {
					"stock_quantity": math.floor(
						sum(
							bin.actual_qty
							if not wc_server.subtract_reserved_stock
							else bin.actual_qty - bin.reserved_qty
							for bin in bins
							if bin.warehouse in [row.warehouse for row in wc_server.warehouses]
						)
					)
				}

				try:
					parent_item_id = item.variant_of
					if parent_item_id:
						parent_item = frappe.get_doc("Item", parent_item_id)
						# Get the parent item's woocommerce_id
						for parent_wc_site in parent_item.woocommerce_servers:
							if parent_wc_site.woocommerce_server == woocommerce_server:
								parent_woocommerce_id = parent_wc_site.woocommerce_id
								break
						if not parent_woocommerce_id:
							continue
						endpoint = f"products/{parent_woocommerce_id}/variations/{woocommerce_id}"
					else:
						endpoint = f"products/{woocommerce_id}"
					response = wc_api.put(endpoint=endpoint, data=data_to_post)
				except Exception as err:
					error_message = f"operation=stock_update endpoint_type=product exception={type(err).__name__}"
					frappe.log_error("WooCommerce Error", error_message)
					raise err
				if response.status_code != 200:
					error_message = f"operation=stock_update endpoint_type=product response_status={response.status_code}"
					frappe.log_error("WooCommerce Error", error_message)
					raise ValueError(error_message)

		return True
