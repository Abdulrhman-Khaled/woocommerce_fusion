import traceback

import frappe
import requests
from frappe.utils.caching import redis_cache
from woocommerce import API
from woocommerce_fusion.tasks.forward_sync import normalize_request_metadata


class APIWithRequestLogging(API):
	"""WooCommerce API with Request Logging."""

	def _fix_trailing_slash(self, endpoint):
		if "?" not in endpoint and not endpoint.endswith("/"):
			endpoint = endpoint + "/"
		return endpoint

	def _API__request(self, method, endpoint, data, params=None, **kwargs):
		"""Log bounded request metadata without persisting request/response bodies."""
		result = None
		try:
			endpoint = self._fix_trailing_slash(endpoint)
			result = super()._API__request(method, endpoint, data, params, **kwargs)
			if not frappe.flags.in_test and is_woocommerce_request_logging_enabled(self.url):
				event = normalize_request_metadata(endpoint, method, data, result)
				event["time_elapsed"] = result.elapsed.total_seconds() if result is not None else None
				frappe.enqueue(
					"woocommerce_fusion.tasks.utils.log_woocommerce_request",
					request_event=event,
				)
			return result
		except Exception as e:
			if not frappe.flags.in_test and is_woocommerce_request_logging_enabled(self.url):
				event = normalize_request_metadata(endpoint, method, data, result)
				event["error"] = type(e).__name__
				frappe.enqueue(
					"woocommerce_fusion.tasks.utils.log_woocommerce_request",
					request_event=event,
				)
			raise e


@redis_cache(ttl=86400)
def is_woocommerce_request_logging_enabled(woocommerce_server_url: str) -> bool:
	"""
	Checks if WooCommerce request logging is enabled for the given WooCommerce server URL.
	Args:
	        woocommerce_server_url (str): The URL of the WooCommerce server.
	Returns:
	        bool: True if request logging is enabled, False otherwise.
	"""
	enabled = frappe.get_all(
		"WooCommerce Server",
		filters={"woocommerce_server_url": woocommerce_server_url},
		fields=["enable_woocommerce_request_logs"],
	)
	if not enabled:
		return False
	return enabled[0].enable_woocommerce_request_logs


def log_woocommerce_request(request_event: dict = None, event: dict = None):
	"""Persist only sanitized WooCommerce request metadata."""
	event = request_event or event or {}
	response_status = event.get("response_status")
	request_log = frappe.get_doc(
		{
			"doctype": "WooCommerce Request Log",
			"user": None,
			"url": None,
			"endpoint": event.get("endpoint"),
			"method": event.get("method"),
			"params": None,
			"data": frappe.as_json(
				{
					"order_id": event.get("order_id"),
					"status": event.get("status"),
					"status_present": event.get("status_present"),
				}
			),
			"response": frappe.as_json(
				{
					"http_status": response_status,
					"status": event.get("response_status_value"),
					"date_modified_gmt": event.get("response_modified_gmt"),
				}
			),
			"error": event.get("error"),
			"status": "Success" if response_status in [200, 201] else "Error",
			"time_elapsed": event.get("time_elapsed"),
		}
	)
	request_log.save(ignore_permissions=True)
