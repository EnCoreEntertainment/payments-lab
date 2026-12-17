package domain

import "time"

// Outbox / webhook event types.
const (
	EventPaymentCaptured = "payment.captured"
	EventPaymentCanceled = "payment.canceled"
	EventPaymentExpired  = "payment.expired"
	EventRefundCreated   = "refund.created"
)

// AggregatePayment is the aggregate_type for payment-related events.
const AggregatePayment = "payment"

// Event is the envelope stored in outbox.payload and published to RabbitMQ /
// delivered to webhooks.
type Event struct {
	EventID       string    `json:"event_id"`
	EventType     string    `json:"event_type"`
	AggregateType string    `json:"aggregate_type"`
	AggregateID   string    `json:"aggregate_id"`
	OccurredAt    time.Time `json:"occurred_at"`
	Data          any       `json:"data"`
}

// IsKnownEventType reports whether t is an event type produced by the service.
func IsKnownEventType(t string) bool {
	switch t {
	case EventPaymentCaptured, EventPaymentCanceled, EventPaymentExpired, EventRefundCreated:
		return true
	default:
		return false
	}
}
