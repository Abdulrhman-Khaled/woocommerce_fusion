import json
import frappe

def after_insert(doc, method):
    if not doc.woocommerce_order_json:
        return
    
    try:
        wc_order = json.loads(doc.woocommerce_order_json)
        meta_data = wc_order.get("meta_data", [])
        
        for meta in meta_data:
            if meta.get("key") == "billing_time":
                doc.custom_time_slot = meta.get("value")
                doc.save()
                break
    except Exception as e:
        frappe.log_error(str(e), "WooCommerce Time Slot Sync")