from frappe.model.document import Document


class WooCommerceForwardSyncEvent(Document):
	"""Future-only synchronization metadata; never populated for pre-cutoff orders."""

	pass


