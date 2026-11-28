// Package webhook defines the domain types shared by hookrelay's storage,
// HTTP API and dispatcher layers. It has no dependencies on any of them.
package webhook

import (
	"errors"
	"strings"
	"time"
)

// Status is the lifecycle state of a delivery.
type Status string

// Delivery states. A delivery starts pending, and ends either succeeded or
// dead (dead-lettered after exhausting its retry budget). Manual redelivery
// moves a terminal delivery back to pending.
const (
	StatusPending   Status = "pending"
	StatusSucceeded Status = "succeeded"
	StatusDead      Status = "dead"
)

// Sentinel errors returned by store implementations. Callers match them with
// errors.Is.
var (
	ErrNotFound            = errors.New("not found")
	ErrIdempotencyConflict = errors.New("idempotency key already used with a different request")
	ErrLeaseLost           = errors.New("delivery lease lost")
	ErrInvalidState        = errors.New("invalid delivery state for this operation")
)

// Endpoint is a subscriber URL that receives events.
type Endpoint struct {
	ID     string
	URL    string
	Secret string
	// EventTypes holds the patterns this endpoint subscribes to (see
	// MatchEventType). An empty list subscribes to every event.
	EventTypes []string
	// MaxInFlight caps concurrent requests to this endpoint. Zero or less
	// means no per-endpoint cap (the dispatcher's worker count still applies).
	MaxInFlight int
	CreatedAt   time.Time
}

// Accepts reports whether the endpoint subscribes to eventType.
func (e Endpoint) Accepts(eventType string) bool {
	if len(e.EventTypes) == 0 {
		return true
	}
	for _, p := range e.EventTypes {
		if MatchEventType(p, eventType) {
			return true
		}
	}
	return false
}

// Event is a payload submitted by a producer.
type Event struct {
	ID      string
	Type    string
	Payload []byte // raw JSON
	// IdempotencyKey is the producer-supplied key, empty if none was given.
	IdempotencyKey string
	// Fingerprint identifies the request content so that a reused
	// idempotency key with a different body can be rejected.
	Fingerprint string
	CreatedAt   time.Time
}

// Delivery tracks sending one event to one endpoint.
type Delivery struct {
	ID         string
	EventID    string
	EndpointID string
	Status     Status
	// Attempts counts attempts in the current retry cycle; redelivery resets it.
	Attempts      int
	NextAttemptAt time.Time
	LastError     string
	CreatedAt     time.Time
	UpdatedAt     time.Time
}

// Attempt records a single HTTP request made for a delivery.
type Attempt struct {
	ID         string
	DeliveryID string
	// Number is the 1-based position of the attempt in the delivery's whole
	// history, across redeliveries. Stores assign it.
	Number     int
	StartedAt  time.Time
	Duration   time.Duration
	StatusCode int // 0 when no response was received
	Error      string
}

// Task is a leased delivery bundled with everything needed to send it.
type Task struct {
	Delivery   Delivery
	Endpoint   Endpoint
	Event      Event
	LeaseToken string
}

// LeaseRequest asks a store for due deliveries.
type LeaseRequest struct {
	Now time.Time
	// Duration is how long the lease is valid. A delivery whose lease expires
	// without completion becomes due again, which gives at-least-once
	// semantics when a worker dies mid-delivery.
	Duration time.Duration
	Limit    int
}

// Completion reports the outcome of an attempt for a leased delivery.
type Completion struct {
	DeliveryID string
	LeaseToken string
	Attempt    Attempt
	// Status is the delivery's new status.
	Status Status
	// NextAttemptAt is when a pending delivery should be retried.
	NextAttemptAt time.Time
	Now           time.Time
}

// IngestResult is returned when an event is stored.
type IngestResult struct {
	Event Event
	// Deliveries is the number of endpoints the event fanned out to.
	Deliveries int
	// Replayed is true when the idempotency key matched an earlier event and
	// nothing new was stored.
	Replayed bool
}

const maxEventTypeLen = 128

// ValidEventType reports whether s is a well-formed event type: one or more
// dot-separated segments of ASCII letters, digits, '_' or '-'.
func ValidEventType(s string) bool {
	if s == "" || len(s) > maxEventTypeLen {
		return false
	}
	for seg := range strings.SplitSeq(s, ".") {
		if seg == "" {
			return false
		}
		for _, r := range seg {
			if !isSegmentRune(r) {
				return false
			}
		}
	}
	return true
}

func isSegmentRune(r rune) bool {
	return r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '_' || r == '-'
}

// ValidPattern reports whether p is a valid subscription pattern for
// MatchEventType.
func ValidPattern(p string) bool {
	if p == "*" {
		return true
	}
	if prefix, ok := strings.CutSuffix(p, ".*"); ok {
		return ValidEventType(prefix)
	}
	return ValidEventType(p)
}

// MatchEventType reports whether eventType matches pattern. A pattern is an
// exact event type ("invoice.paid"), a prefix wildcard ("invoice.*") that
// matches any type below the prefix ("invoice.paid", "invoice.line.added" but
// not "invoice" itself), or "*" which matches everything.
func MatchEventType(pattern, eventType string) bool {
	if pattern == "*" {
		return true
	}
	if prefix, ok := strings.CutSuffix(pattern, "*"); ok && strings.HasSuffix(prefix, ".") {
		return len(eventType) > len(prefix) && strings.HasPrefix(eventType, prefix)
	}
	return pattern == eventType
}
