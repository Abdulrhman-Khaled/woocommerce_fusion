import json
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, patch

import frappe
from frappe import _dict
from frappe.tests.utils import FrappeTestCase

from woocommerce_fusion.tasks import sku_utils
from woocommerce_fusion.tasks.sku_audit import audit_sku_readiness
from woocommerce_fusion.tasks.stock_update import (
	sync_all_stock_levels_by_sku,
	update_stock_levels_on_woocommerce_site,
)
from woocommerce_fusion.tasks.sync_item_prices import SynchroniseItemPrice
from woocommerce_fusion.tasks.sync_items import (
	ERPNextItemToSync,
	SynchroniseItem,
	get_item_price_rate,
)
from woocommerce_fusion.tasks.sync_sales_orders import SynchroniseSalesOrder


def _mock_response(status_code=200, json_data=None, headers=None):
	resp = Mock()
	resp.status_code = status_code
	resp.json.return_value = json_data
	resp.headers = headers or {}
	return resp


class _FakeItemDoc:
	def __init__(self, item_code, item_name="Test EN", disabled=0, is_stock_item=1, variant_of=None, image=None, servers=None):
		self.name = item_code
		self.item_code = item_code
		self.item_name = item_name
		self.description = "Original Desc"
		self.disabled = disabled
		self.is_stock_item = is_stock_item
		self.variant_of = variant_of
		self.stock_uom = "Nos"
		self.image = image
		self.has_variants = 0
		self.attributes = []
		self.woocommerce_servers = []
		self.flags = _dict()
		self.save_count = 0
		for row in (servers or []):
			self.append("woocommerce_servers", row)

	def append(self, field, row_data=None):
		row = _dict(row_data or {})
		row.setdefault("woocommerce_server", None)
		row.setdefault("woocommerce_id", None)
		row.setdefault("enabled", 1)
		row.setdefault("woocommerce_last_sync_hash", None)
		row.setdefault("name", f"iws-{len(self.woocommerce_servers) + 1}")
		row.idx = len(self.woocommerce_servers) + 1
		if field == "woocommerce_servers":
			self.woocommerce_servers.append(row)
		elif field == "attributes":
			self.attributes.append(row)
		return row

	def save(self):
		self.save_count += 1


class TestSkuUtils(FrappeTestCase):
	def test_feature_flag_gating_off_and_on(self):
		with patch.object(frappe, "conf", {}):
			self.assertFalse(sku_utils.is_sku_based_sync_enabled())
		with patch.object(frappe, "conf", {"woocommerce_sku_based_sync": 0}):
			self.assertFalse(sku_utils.is_sku_based_sync_enabled())
		with patch.object(frappe, "conf", {"woocommerce_sku_based_sync": 1}):
			self.assertTrue(sku_utils.is_sku_based_sync_enabled())

	def test_normalize_sku(self):
		self.assertIsNone(sku_utils.normalize_sku(None))
		self.assertIsNone(sku_utils.normalize_sku(""))
		self.assertIsNone(sku_utils.normalize_sku("   "))
		self.assertEqual(sku_utils.normalize_sku("  SKU-123  "), "SKU-123")

	def test_fetch_wc_products_by_sku_lang_all_and_fallback(self):
		# lang=all succeeds
		api = Mock()
		api.get.return_value = _mock_response(
			200,
			[
				{"id": 101, "sku": "MEAT-1", "lang": "en"},
				{"id": 202, "sku": "MEAT-1", "lang": "ar"},
				{"id": 303, "sku": "MEAT-10", "lang": "en"},  # non-exact match filtered out
			],
		)
		res = sku_utils.fetch_wc_products_by_sku(api, " MEAT-1 ")
		self.assertEqual([p["id"] for p in res], [101, 202])

		# lang=all returns empty -> fallback without lang param
		api2 = Mock()
		api2.get.side_effect = [
			_mock_response(200, []),
			_mock_response(200, [{"id": 101, "sku": "MEAT-1"}, {"id": 202, "sku": "MEAT-1"}]),
		]
		res2 = sku_utils.fetch_wc_products_by_sku(api2, "MEAT-1")
		self.assertEqual([p["id"] for p in res2], [101, 202])
		self.assertEqual(api2.get.call_count, 2)
		self.assertNotIn("lang", api2.get.call_args_list[1].kwargs["params"])

	def test_get_wc_product_targets_for_item_translations_and_strict_sku_check(self):
		wc_server = _dict(name="shop.example.com")
		item = _FakeItemDoc(
			"MEAT-1",
			servers=[
				# Dummy/stale row pointing to a product with a DIFFERENT SKU
				{"woocommerce_server": "shop.example.com", "woocommerce_id": "999", "enabled": 1},
			],
		)

		api = Mock()

		def _get(endpoint, params=None):
			if endpoint == "products" and params and params.get("sku") == "MEAT-1":
				return _mock_response(
					200,
					[
						{
							"id": 101,
							"sku": "MEAT-1",
							"translations": {"en": 101, "ar": 202, "bad": 303},
						}
					],
				)
			if endpoint == "products/202":
				return _mock_response(200, {"id": 202, "sku": "MEAT-1", "parent_id": 0})
			if endpoint == "products/303":
				return _mock_response(200, {"id": 303, "sku": "OTHER-SKU", "parent_id": 0})
			if endpoint == "products/999":
				return _mock_response(200, {"id": 999, "sku": "DIFFERENT-SKU", "parent_id": 0})
			return _mock_response(404, {})

		api.get.side_effect = _get
		targets = sku_utils.get_wc_product_targets_for_item(wc_server, api, item)
		self.assertEqual(sorted(t["id"] for t in targets), [101, 202])

	def test_get_wc_product_targets_for_variant_distinct_parents(self):
		wc_server = _dict(name="shop.example.com")
		parent_item = _FakeItemDoc("SHIRT", servers=[])
		variant_item = _FakeItemDoc("SHIRT-RED", variant_of="SHIRT")

		api = Mock()

		def _get(endpoint, params=None):
			if endpoint == "products" and params and params.get("sku") == "SHIRT-RED":
				return _mock_response(200, [])
			if endpoint == "products" and params and params.get("sku") == "SHIRT":
				return _mock_response(
					200,
					[{"id": 10, "sku": "SHIRT", "type": "variable", "translations": {"en": 10, "ar": 20}}],
				)
			if endpoint == "products/10/variations":
				return _mock_response(200, [{"id": 101, "sku": "SHIRT-RED", "stock_quantity": 5}])
			if endpoint == "products/20/variations":
				return _mock_response(200, [{"id": 202, "sku": "SHIRT-RED", "stock_quantity": 5}])
			return _mock_response(200, [])

		api.get.side_effect = _get
		with patch("woocommerce_fusion.tasks.sku_utils.frappe.get_doc", return_value=parent_item):
			targets = sku_utils.get_wc_product_targets_for_item(wc_server, api, variant_item)

		pairs = sorted((t["parent_id"], t["id"]) for t in targets)
		self.assertEqual(pairs, [(10, 101), (20, 202)])

	def test_fetch_all_wc_products_indexed_by_sku(self):
		api = Mock()

		def _get(endpoint, params=None):
			if endpoint == "products" and params.get("page") == 1:
				return _mock_response(
					200,
					[
						{"id": 10, "sku": "VAR-PARENT", "type": "variable", "translations": {"en": 10, "ar": 20}},
						{"id": 100, "sku": "SIMPLE-1", "type": "simple", "stock_quantity": 3},
					],
					headers={"X-WP-TotalPages": "2"},
				)
			if endpoint == "products" and params.get("page") == 2:
				return _mock_response(
					200,
					[{"id": 200, "sku": "SIMPLE-1", "type": "simple", "stock_quantity": 3}],
				)
			if endpoint == "products/20":
				return _mock_response(200, {"id": 20, "sku": "VAR-PARENT", "type": "variable"})
			if endpoint == "products/10/variations":
				return _mock_response(200, [{"id": 11, "sku": "VAR-CHILD", "stock_quantity": 1}])
			if endpoint == "products/20/variations":
				return _mock_response(200, [{"id": 21, "sku": "VAR-CHILD", "stock_quantity": 1}])
			return _mock_response(200, [])

		api.get.side_effect = _get
		index = sku_utils.fetch_all_wc_products_indexed_by_sku(api)
		self.assertEqual(sorted(t["id"] for t in index["SIMPLE-1"]), [100, 200])
		self.assertEqual(sorted((t["parent_id"], t["id"]) for t in index["VAR-CHILD"]), [(10, 11), (20, 21)])


class TestSkuItemSync(FrappeTestCase):
	def test_en_and_ar_same_sku_link_to_single_item_no_overwrite(self):
		existing = _FakeItemDoc(
			"MEAT-1",
			item_name="English Ribeye",
			servers=[{"woocommerce_server": "shop.example.com", "woocommerce_id": "101", "enabled": 1}],
		)
		wc_ar = _dict(
			woocommerce_server="shop.example.com",
			woocommerce_id="202",
			sku="MEAT-1",
			woocommerce_name="ريب آي عربي",
			images="[]",
			woocommerce_date_modified="2026-01-01T12:00:00",
		)
		sync = SynchroniseItem(servers=[])
		sync.woocommerce_product = wc_ar

		with (
			patch.object(frappe, "conf", {"woocommerce_sku_based_sync": 1}),
			patch("woocommerce_fusion.tasks.sku_utils.frappe.db.get_value", return_value="MEAT-1"),
			patch("woocommerce_fusion.tasks.sku_utils.frappe.get_doc", return_value=existing),
			patch("woocommerce_fusion.tasks.sync_items.frappe.get_cached_doc", return_value=_dict(enable_image_sync=0)),
			patch.object(SynchroniseItem, "set_sync_hash") as mock_hash,
			patch.object(SynchroniseItem, "update_item") as mock_update_item,
			patch.object(SynchroniseItem, "update_woocommerce_product") as mock_update_wc,
		):
			sync.get_erpnext_item()
			sync.sync_wc_product_with_erpnext_item()

		self.assertEqual(existing.item_name, "English Ribeye")
		self.assertEqual(
			sorted(r.woocommerce_id for r in existing.woocommerce_servers),
			["101", "202"],
		)
		mock_update_item.assert_not_called()
		mock_update_wc.assert_not_called()
		mock_hash.assert_called_once()

	def test_blank_sku_is_skipped_and_logged(self):
		wc_prod = _dict(
			woocommerce_server="shop.example.com",
			woocommerce_id="555",
			sku="   ",
			woocommerce_name="No SKU Item",
		)
		sync = SynchroniseItem(servers=[])
		sync.woocommerce_product = wc_prod

		with (
			patch.object(frappe, "conf", {"woocommerce_sku_based_sync": 1}),
			patch("woocommerce_fusion.tasks.sync_items.frappe.log_error") as mock_log,
			patch.object(SynchroniseItem, "create_item") as mock_create,
		):
			sync.sync_wc_product_with_erpnext_item()

		mock_create.assert_not_called()
		mock_log.assert_called_once()

	def test_create_item_handles_duplicate_entry_race(self):
		existing = _FakeItemDoc("MEAT-1", item_name="English Ribeye")
		new_item_mock = _FakeItemDoc("MEAT-1")
		new_item_mock.insert = Mock(side_effect=frappe.DuplicateEntryError("dup"))

		wc_prod = _dict(
			woocommerce_server="shop.example.com",
			woocommerce_id="202",
			sku="MEAT-1",
			type="simple",
			woocommerce_name="ريب آي",
			images="[]",
		)
		sync = SynchroniseItem(servers=[])
		with (
			patch.object(frappe, "conf", {"woocommerce_sku_based_sync": 1}),
			patch("woocommerce_fusion.tasks.sync_items.frappe.get_cached_doc", return_value=_dict(name="shop.example.com", uom="Nos", item_group="All Item Groups", enable_image_sync=0, item_field_map=[])),
			patch("woocommerce_fusion.tasks.sync_items.frappe.new_doc", return_value=new_item_mock),
			patch("woocommerce_fusion.tasks.sku_utils.frappe.db.get_value", return_value="MEAT-1"),
			patch("woocommerce_fusion.tasks.sku_utils.frappe.get_doc", return_value=existing),
			patch.object(SynchroniseItem, "set_sync_hash") as mock_hash,
		):
			sync.create_item(wc_prod)

		self.assertEqual(sync.item.item, existing)
		self.assertEqual(existing.woocommerce_servers[0].woocommerce_id, "202")
		mock_hash.assert_called_once()

	def test_create_item_variation_without_parent_sku_creates_standalone(self):
		new_item_mock = _FakeItemDoc("VAR-ALONE")
		new_item_mock.insert = Mock()
		wc_prod = _dict(
			woocommerce_server="shop.example.com",
			woocommerce_id="303",
			parent_id="10",
			sku="VAR-ALONE",
			type="variation",
			attributes='[{"name":"Size","option":"L"}]',
			woocommerce_name="Alone Var",
			images="[]",
		)
		sync = SynchroniseItem(servers=[])
		with (
			patch.object(frappe, "conf", {"woocommerce_sku_based_sync": 1}),
			patch("woocommerce_fusion.tasks.sync_items.frappe.get_cached_doc", return_value=_dict(name="shop.example.com", uom="Nos", item_group="All Item Groups", enable_image_sync=0, item_field_map=[])),
			patch("woocommerce_fusion.tasks.sync_items.frappe.new_doc", return_value=new_item_mock),
			patch("woocommerce_fusion.tasks.sync_items.run_item_sync", return_value=(None, None)),
			patch.object(SynchroniseItem, "set_sync_hash"),
		):
			sync.create_item(wc_prod)

		self.assertEqual(new_item_mock.item_code, "VAR-ALONE")
		self.assertIsNone(new_item_mock.variant_of)
		self.assertEqual(new_item_mock.attributes, [])
		new_item_mock.insert.assert_called_once()

	def test_erpnext_to_wc_links_existing_wc_sku_instead_of_creating(self):
		item = _FakeItemDoc(
			"MEAT-1",
			servers=[{"woocommerce_server": "shop.example.com", "woocommerce_id": None, "enabled": 1}],
		)
		sync = SynchroniseItem(servers=[])
		sync.item = ERPNextItemToSync(item=item, item_woocommerce_server_idx=1)

		wc_server = _dict(
			name="shop.example.com",
			woocommerce_server_url="https://shop.example.com",
			api_consumer_key="ck",
			api_consumer_secret="cs",
		)
		with (
			patch.object(frappe, "conf", {"woocommerce_sku_based_sync": 1}),
			patch("woocommerce_fusion.tasks.sync_items.frappe.get_cached_doc", return_value=wc_server),
			patch("woocommerce_fusion.tasks.sync_items.APIWithRequestLogging"),
			patch(
				"woocommerce_fusion.tasks.sync_items.fetch_wc_products_by_sku",
				return_value=[{"id": 101, "sku": "MEAT-1", "date_modified": "2026-01-01", "translations": {"en": 101, "ar": 202}}],
			),
			patch(
				"woocommerce_fusion.tasks.sync_items.fetch_wc_product_by_id",
				return_value={"id": 202, "sku": "MEAT-1", "date_modified": "2026-01-02"},
			),
			patch.object(SynchroniseItem, "create_woocommerce_product") as mock_create_wc,
		):
			sync.sync_wc_product_with_erpnext_item()

		mock_create_wc.assert_not_called()
		self.assertEqual(sorted(r.woocommerce_id for r in item.woocommerce_servers), ["101", "202"])

	def test_get_item_price_rate_uses_item_code(self):
		item = _FakeItemDoc("CODE-99", item_name="Friendly Name", servers=[{"woocommerce_server": "s", "woocommerce_id": "1"}])
		wrapped = ERPNextItemToSync(item=item, item_woocommerce_server_idx=1)
		with (
			patch("woocommerce_fusion.tasks.sync_items.frappe.get_cached_doc", return_value=_dict(enable_price_list_sync=1, price_list="Standard Selling")),
			patch("woocommerce_fusion.tasks.sync_items.frappe.get_all", return_value=[_dict(price_list_rate=12.5, valid_upto=None)]) as mock_get_all,
		):
			rate = get_item_price_rate(wrapped)
		self.assertEqual(rate, 12.5)
		self.assertEqual(mock_get_all.call_args.kwargs["filters"]["item_code"], "CODE-99")


class TestSkuSalesOrderSync(FrappeTestCase):
	def test_create_missing_items_links_existing_sku_and_skips_sync(self):
		existing = _FakeItemDoc("MEAT-1")
		sync = SynchroniseSalesOrder()
		items_list = [
			{"product_id": 101, "variation_id": 0, "sku": "MEAT-1"},
			{"product_id": 202, "variation_id": 0, "sku": "MEAT-1"},
		]
		with (
			patch.object(frappe, "conf", {"woocommerce_sku_based_sync": 1}),
			patch("woocommerce_fusion.tasks.sku_utils.frappe.db.get_value", return_value="MEAT-1"),
			patch("woocommerce_fusion.tasks.sku_utils.frappe.get_doc", return_value=existing),
			patch("woocommerce_fusion.tasks.sync_sales_orders.run_item_sync") as mock_run_item_sync,
		):
			sync.create_missing_items(None, items_list, "shop.example.com")

		mock_run_item_sync.assert_not_called()
		self.assertEqual(sorted(r.woocommerce_id for r in existing.woocommerce_servers), ["101", "202"])

	def test_set_items_in_sales_order_matches_by_sku_for_en_and_ar(self):
		item_doc = _FakeItemDoc("MEAT-1", item_name="English Ribeye")
		sync = SynchroniseSalesOrder()
		wc_server = _dict(
			warehouse="Stores - C",
			uom=None,
			enable_tax_lines_sync=0,
			f_n_f_tax_account="Tax - C",
			f_n_f_account="Freight - C",
			order_line_item_field_map=[],
		)
		so = SimpleNamespace(
			woocommerce_server="shop.example.com",
			delivery_date="2026-01-10",
			shipping_rule="Standard",
			items=[],
		)
		so.append = lambda field, row: so.items.append(row)
		wc_order = _dict(
			line_items=json.dumps([
				{"product_id": 101, "variation_id": 0, "sku": "MEAT-1", "quantity": 2, "price": 5},
				{"product_id": 202, "variation_id": 0, "sku": "MEAT-1", "quantity": 1, "price": 5},
			]),
			shipping_tax=0,
			shipping_total=0,
			total=15,
		)
		with (
			patch.object(frappe, "conf", {"woocommerce_sku_based_sync": 1}),
			patch("woocommerce_fusion.tasks.sync_sales_orders.frappe.get_cached_doc", return_value=wc_server),
			patch("woocommerce_fusion.tasks.sku_utils.frappe.db.get_value", return_value="MEAT-1"),
			patch("woocommerce_fusion.tasks.sku_utils.frappe.get_doc", return_value=item_doc),
		):
			sync.set_items_in_sales_order(so, wc_order)

		self.assertEqual([line["item_code"] for line in so.items], ["MEAT-1", "MEAT-1"])

	def test_set_items_in_sales_order_throws_on_disabled_sku(self):
		sync = SynchroniseSalesOrder()
		wc_server = _dict(warehouse="Stores - C")
		so = SimpleNamespace(woocommerce_server="shop.example.com", items=[])
		wc_order = _dict(
			line_items=json.dumps([{"product_id": 101, "variation_id": 0, "sku": "OLD-SKU", "quantity": 1, "price": 5}])
		)
		with (
			patch.object(frappe, "conf", {"woocommerce_sku_based_sync": 1}),
			patch("woocommerce_fusion.tasks.sync_sales_orders.frappe.get_cached_doc", return_value=wc_server),
			patch("woocommerce_fusion.tasks.sku_utils.frappe.db.get_value", return_value=None),
			patch("woocommerce_fusion.tasks.sync_sales_orders.frappe.db.exists", return_value=True),
			patch("woocommerce_fusion.tasks.sync_sales_orders.frappe.throw", side_effect=Exception("disabled SKU")) as mock_throw,
		):
			with self.assertRaises(Exception):
				sync.set_items_in_sales_order(so, wc_order)
		self.assertIn("disabled", str(mock_throw.call_args.args[0]).lower())

	def test_update_woocommerce_order_preserves_ar_product_id(self):
		sync = SynchroniseSalesOrder()
		wc_order = _dict(
			woocommerce_server="shop.example.com",
			status="processing",
			line_items=json.dumps([
				{"id": 1, "product_id": 202, "variation_id": 203, "sku": "MEAT-1", "quantity": 1, "subtotal": "10", "subtotal_tax": "0", "meta_data": []}
			]),
			flags=_dict(),
			save=Mock(),
		)
		sync.woocommerce_order = wc_order
		sales_order = SimpleNamespace(
			woocommerce_status="Processing",
			items=[_dict(item_code="MEAT-1", qty=3, rate=10)],  # qty changed 1 -> 3
		)
		with (
			patch.object(frappe, "conf", {"woocommerce_sku_based_sync": 1}),
			patch("woocommerce_fusion.tasks.sync_sales_orders.frappe.get_value", return_value="101"),  # EN id
			patch("woocommerce_fusion.tasks.sync_sales_orders.frappe.get_cached_doc", return_value=_dict(sync_so_items_to_wc=1, order_line_item_field_map=[])),
		):
			sync.update_woocommerce_order(wc_order, sales_order)

		wc_order.save.assert_called_once()
		saved_lines = json.loads(wc_order.line_items)
		# Replacement line keeps Arabic product_id=202 and variation_id=203
		new_line = saved_lines[-1]
		self.assertEqual(new_line["product_id"], 202)
		self.assertEqual(new_line["variation_id"], 203)
		self.assertEqual(new_line["quantity"], 3)


class TestSkuStockAndPriceSync(FrappeTestCase):
	def test_stock_update_pushes_to_en_and_ar_and_ignores_dummy_item(self):
		real_item = _FakeItemDoc("MEAT-1", is_stock_item=1, disabled=0)
		dummy_item = _FakeItemDoc(
			"999",
			is_stock_item=1,
			disabled=0,
			servers=[{"woocommerce_server": "shop.example.com", "woocommerce_id": "202", "enabled": 1}],
		)
		wc_server = _dict(
			name="shop.example.com",
			woocommerce_server_url="https://shop.example.com",
			api_consumer_key="ck",
			api_consumer_secret="cs",
			enable_sync=1,
			enable_stock_level_synchronisation=1,
			subtract_reserved_stock=0,
			warehouses=[_dict(warehouse="Main - C")],
		)
		mock_api = Mock()
		mock_api.put.return_value = _mock_response(200, {})

		def _get(endpoint, params=None):
			if endpoint == "products" and params and params.get("sku") == "MEAT-1":
				return _mock_response(200, [{"id": 101, "sku": "MEAT-1"}, {"id": 202, "sku": "MEAT-1"}])
			if endpoint == "products" and params and params.get("sku") == "999":
				return _mock_response(200, [])
			if endpoint == "products/202":
				return _mock_response(200, {"id": 202, "sku": "MEAT-1"})
			return _mock_response(200, [])

		mock_api.get.side_effect = _get

		with (
			patch.object(frappe, "conf", {"woocommerce_sku_based_sync": 1}),
			patch("woocommerce_fusion.tasks.stock_update.APIWithRequestLogging", return_value=mock_api),
			patch("woocommerce_fusion.tasks.stock_update.frappe.get_cached_doc", return_value=wc_server),
			patch(
				"woocommerce_fusion.tasks.stock_update.frappe.get_list",
				side_effect=[
					[_dict(warehouse="Main - C", actual_qty=10, reserved_qty=0)],
					["shop.example.com"],
					[_dict(warehouse="Main - C", actual_qty=-3, reserved_qty=0)],
					["shop.example.com"],
				],
			),
			patch("woocommerce_fusion.tasks.stock_update.frappe.get_doc", side_effect=[real_item, dummy_item]),
		):
			update_stock_levels_on_woocommerce_site("MEAT-1")
			update_stock_levels_on_woocommerce_site("999")

		# Only real_item pushed (101 & 202); dummy_item pushed nothing
		self.assertEqual(mock_api.put.call_count, 2)
		endpoints = sorted(c.kwargs["endpoint"] for c in mock_api.put.call_args_list)
		self.assertEqual(endpoints, ["products/101", "products/202"])
		for c in mock_api.put.call_args_list:
			self.assertEqual(c.kwargs["data"], {"stock_quantity": 10})

	def test_bulk_stock_sync_skips_unchanged_targets(self):
		item_doc = _FakeItemDoc("MEAT-1", is_stock_item=1, disabled=0)
		wc_server = _dict(
			name="shop.example.com",
			woocommerce_server_url="https://shop.example.com",
			api_consumer_key="ck",
			api_consumer_secret="cs",
			enable_sync=1,
			enable_stock_level_synchronisation=1,
			subtract_reserved_stock=0,
			warehouses=[_dict(warehouse="Main - C")],
		)
		mock_api = Mock()
		mock_api.put.return_value = _mock_response(200, {})
		sku_index = {
			"MEAT-1": [
				{"id": 101, "parent_id": 0, "sku": "MEAT-1", "product": {"id": 101, "stock_quantity": 10}},  # unchanged
				{"id": 202, "parent_id": 0, "sku": "MEAT-1", "product": {"id": 202, "stock_quantity": 4}},  # changed
			]
		}
		with (
			patch("woocommerce_fusion.tasks.stock_update.APIWithRequestLogging", return_value=mock_api),
			patch("woocommerce_fusion.tasks.stock_update.fetch_all_wc_products_indexed_by_sku", return_value=sku_index),
			patch("woocommerce_fusion.tasks.stock_update.frappe.get_cached_doc", return_value=wc_server),
			patch(
				"woocommerce_fusion.tasks.stock_update.frappe.get_list",
				side_effect=[["shop.example.com"], [_dict(warehouse="Main - C", actual_qty=10, reserved_qty=0)]],
			),
			patch("woocommerce_fusion.tasks.stock_update.frappe.db.get_all", return_value=[_dict(name="MEAT-1", item_code="MEAT-1")]),
			patch("woocommerce_fusion.tasks.stock_update.frappe.get_doc", return_value=item_doc),
		):
			sync_all_stock_levels_by_sku()

		self.assertEqual(mock_api.put.call_count, 1)
		self.assertEqual(mock_api.put.call_args.kwargs["endpoint"], "products/202")
		self.assertEqual(mock_api.put.call_args.kwargs["data"], {"stock_quantity": 10})

	def test_price_sync_updates_only_regular_price_on_en_and_ar(self):
		item_doc = _FakeItemDoc("MEAT-1")
		wc_server = _dict(
			name="shop.example.com",
			woocommerce_server_url="https://shop.example.com",
			api_consumer_key="ck",
			api_consumer_secret="cs",
			enable_sync=1,
			enable_price_list_sync=1,
			price_list="Standard Selling",
			price_list_delay_per_item=0,
		)
		mock_api = Mock()
		mock_api.put.return_value = _mock_response(200, {})
		sku_index = {
			"MEAT-1": [
				{"id": 101, "parent_id": 0, "sku": "MEAT-1", "product": {"id": 101, "regular_price": "10.00"}},
				{"id": 202, "parent_id": 0, "sku": "MEAT-1", "product": {"id": 202, "regular_price": "15.00"}},
			]
		}
		sync = SynchroniseItemPrice(servers=[wc_server])
		sync.wc_server = wc_server
		sync.item_price_list = [_dict(name="IP-1", item_code="MEAT-1", price_list_rate=15.0)]

		with (
			patch.object(frappe, "conf", {"woocommerce_sku_based_sync": 1}),
			patch("woocommerce_fusion.tasks.sync_item_prices.APIWithRequestLogging", return_value=mock_api),
			patch("woocommerce_fusion.tasks.sync_item_prices.fetch_all_wc_products_indexed_by_sku", return_value=sku_index),
			patch("woocommerce_fusion.tasks.sync_item_prices.frappe.get_doc", return_value=item_doc),
			patch("woocommerce_fusion.tasks.sync_item_prices.sleep"),
		):
			sync.sync_items_with_woocommerce_products()

		# Only EN (10.00 -> 15.0) needed update; AR already at 15.00
		self.assertEqual(mock_api.put.call_count, 1)
		self.assertEqual(mock_api.put.call_args.kwargs["endpoint"], "products/101")
		self.assertEqual(mock_api.put.call_args.kwargs["data"], {"regular_price": "15.0"})


class TestSkuAudit(FrappeTestCase):
	def test_audit_sku_readiness_is_read_only_and_reports_issues(self):
		wc_server = _dict(
			name="shop.example.com",
			woocommerce_server_url="https://shop.example.com",
			api_consumer_key="ck",
			api_consumer_secret="cs",
		)
		mock_api = Mock()
		mock_api.get.side_effect = [
			_mock_response(
				200,
				[
					{"id": 1, "sku": "", "type": "simple", "lang": "en", "name": "No SKU"},
					{"id": 2, "sku": "SKU-OK", "type": "simple", "lang": "en", "translations": {"en": 2, "ar": 3}},
					{"id": 3, "sku": "SKU-DIFF", "type": "simple", "lang": "ar", "translations": {"en": 2, "ar": 3}},
					{"id": 4, "sku": "SKU-DIS", "type": "simple", "lang": "en"},
				],
			)
		]
		with (
			patch("woocommerce_fusion.tasks.sku_audit.APIWithRequestLogging", return_value=mock_api),
			patch("woocommerce_fusion.tasks.sku_audit.frappe.get_all") as mock_get_all,
			patch("woocommerce_fusion.tasks.sku_audit.frappe.get_cached_doc", return_value=wc_server),
		):
			mock_get_all.side_effect = [
				["shop.example.com"],
				[
					_dict(name="SKU-OK", item_code="SKU-OK", item_name="OK", disabled=0),
					_dict(name="SKU-DIS", item_code="SKU-DIS", item_name="Disabled", disabled=1),
					_dict(name="DUMMY-2", item_code="DUMMY-2", item_name="Dummy", disabled=0),
				],
				[_dict(parent="DUMMY-2", woocommerce_id="2", enabled=1)],
				[_dict(actual_qty=7)],
			]
			report = audit_sku_readiness()

		srv = report["servers"][0]
		self.assertEqual(srv["summary"]["wc_products_missing_sku"], 1)
		self.assertEqual(srv["summary"]["wc_translation_sku_mismatches"], 1)
		self.assertEqual(srv["summary"]["erpnext_disabled_sku_collisions"], 1)
		self.assertEqual(srv["summary"]["erpnext_duplicate_or_mismatched_items"], 1)
		self.assertEqual(srv["erpnext_duplicate_or_mismatched_items"][0]["total_actual_qty"], 7.0)
		mock_api.put.assert_not_called()
