package api

const (
	// KindVoucherReceived is an incoming token transfer.
	KindVoucherReceived = "voucher.received"
	// KindOfframpCompleted is a finished cash-out. Every client in the field declares it.
	KindOfframpCompleted = "offramp.completed"
	// KindMessageReceived is a new direct message.
	KindMessageReceived = "message.received"
	// KindMessageRequest is a request to start a direct conversation.
	KindMessageRequest = "message.request"
	// KindMessageAccepted is an accepted conversation request.
	KindMessageAccepted = "message.accepted"
	// KindHelpdeskReply is a support reply in the caller's helpdesk conversation.
	KindHelpdeskReply = "helpdesk.reply"
	// KindPoolVoucherAdmitted is emitted when a Pool registry admits a Voucher.
	KindPoolVoucherAdmitted    = "pool.voucher_admitted"
	KindSafeProposed           = "safe.proposed"
	KindSafeConfirmed          = "safe.confirmed"
	KindSafeApproved           = "safe.approved"
	KindSafeRejectionProposed  = "safe.rejection_proposed"
	KindSafeRejectionConfirmed = "safe.rejection_confirmed"
	KindSafeRejectionApproved  = "safe.rejection_approved"

	// MaxDeclaredKinds bounds the kinds one device may declare.
	MaxDeclaredKinds = 64
)

// V1Kinds is the set a device gets when it declares none. It is every kind the
// first client release can parse.
func V1Kinds() []string {
	return []string{KindVoucherReceived, KindOfframpCompleted}
}
