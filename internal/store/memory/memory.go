// Package memory is an in-memory store. It implements the same contract as
// the SQLite store (verified by the shared storetest suite) and is used in
// tests and for throwaway local runs.
package memory

import (
	"cmp"
	"context"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/Joaquinkabdot/hookrelay/internal/id"
	"github.com/Joaquinkabdot/hookrelay/internal/webhook"
)

type delivery struct {
	webhook.Delivery
	leaseToken string
}

// Store is a concurrency-safe in-memory store. A single mutex serialises all
// operations, which mirrors SQLite's single-writer model and makes leasing
// trivially atomic.
type Store struct {
	mu             sync.Mutex
	endpoints      map[string]webhook.Endpoint
	endpointOrder  []string
	events         map[string]webhook.Event
	byIdemKey      map[string]string // idempotency key -> event ID
	deliveries     map[string]*delivery
	eventDelivered map[string][]string // event ID -> delivery IDs
	attempts       map[string][]webhook.Attempt
}

// New returns an empty store.
func New() *Store {
	return &Store{
		endpoints:      make(map[string]webhook.Endpoint),
		events:         make(map[string]webhook.Event),
		byIdemKey:      make(map[string]string),
		deliveries:     make(map[string]*delivery),
		eventDelivered: make(map[string][]string),
		attempts:       make(map[string][]webhook.Attempt),
	}
}

// Ping always succeeds.
func (s *Store) Ping(context.Context) error { return nil }

// Close is a no-op.
func (s *Store) Close() error { return nil }

// CreateEndpoint stores ep.
func (s *Store) CreateEndpoint(_ context.Context, ep webhook.Endpoint) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.endpoints[ep.ID]; ok {
		return fmt.Errorf("endpoint %s already exists", ep.ID)
	}
	ep.EventTypes = slices.Clone(ep.EventTypes)
	s.endpoints[ep.ID] = ep
	s.endpointOrder = append(s.endpointOrder, ep.ID)
	return nil
}

// GetEndpoint returns the endpoint with the given ID.
func (s *Store) GetEndpoint(_ context.Context, endpointID string) (webhook.Endpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ep, ok := s.endpoints[endpointID]
	if !ok {
		return webhook.Endpoint{}, fmt.Errorf("endpoint %s: %w", endpointID, webhook.ErrNotFound)
	}
	ep.EventTypes = slices.Clone(ep.EventTypes)
	return ep, nil
}

// ListEndpoints returns all endpoints in creation order.
func (s *Store) ListEndpoints(context.Context) ([]webhook.Endpoint, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]webhook.Endpoint, 0, len(s.endpointOrder))
	for _, epID := range s.endpointOrder {
		ep := s.endpoints[epID]
		ep.EventTypes = slices.Clone(ep.EventTypes)
		out = append(out, ep)
	}
	return out, nil
}

// IngestEvent stores ev and fans it out to every subscribed endpoint, or
// replays the earlier result if ev.IdempotencyKey was already used.
func (s *Store) IngestEvent(_ context.Context, ev webhook.Event) (webhook.IngestResult, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ev.IdempotencyKey != "" {
		if prevID, ok := s.byIdemKey[ev.IdempotencyKey]; ok {
			prev := s.events[prevID]
			if prev.Fingerprint != ev.Fingerprint {
				return webhook.IngestResult{}, webhook.ErrIdempotencyConflict
			}
			return webhook.IngestResult{Event: cloneEvent(prev), Deliveries: len(s.eventDelivered[prevID]), Replayed: true}, nil
		}
		s.byIdemKey[ev.IdempotencyKey] = ev.ID
	}
	ev = cloneEvent(ev)
	s.events[ev.ID] = ev
	for _, epID := range s.endpointOrder {
		if !s.endpoints[epID].Accepts(ev.Type) {
			continue
		}
		d := &delivery{Delivery: webhook.Delivery{
			ID:            id.New("dlv"),
			EventID:       ev.ID,
			EndpointID:    epID,
			Status:        webhook.StatusPending,
			NextAttemptAt: ev.CreatedAt,
			CreatedAt:     ev.CreatedAt,
			UpdatedAt:     ev.CreatedAt,
		}}
		s.deliveries[d.ID] = d
		s.eventDelivered[ev.ID] = append(s.eventDelivered[ev.ID], d.ID)
	}
	return webhook.IngestResult{Event: cloneEvent(ev), Deliveries: len(s.eventDelivered[ev.ID])}, nil
}

// GetEvent returns the event with the given ID.
func (s *Store) GetEvent(_ context.Context, eventID string) (webhook.Event, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ev, ok := s.events[eventID]
	if !ok {
		return webhook.Event{}, fmt.Errorf("event %s: %w", eventID, webhook.ErrNotFound)
	}
	return cloneEvent(ev), nil
}

// ListDeliveries returns the deliveries of an event.
func (s *Store) ListDeliveries(_ context.Context, eventID string) ([]webhook.Delivery, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ids := s.eventDelivered[eventID]
	out := make([]webhook.Delivery, 0, len(ids))
	for _, dID := range ids {
		out = append(out, s.deliveries[dID].Delivery)
	}
	return out, nil
}

// ListAttempts returns every attempt made for an event's deliveries, ordered
// by delivery and attempt number.
func (s *Store) ListAttempts(_ context.Context, eventID string) ([]webhook.Attempt, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []webhook.Attempt
	for _, dID := range s.eventDelivered[eventID] {
		out = append(out, s.attempts[dID]...)
	}
	return out, nil
}

// Redeliver resets a succeeded or dead delivery so it is sent again at now
// with a fresh retry budget.
func (s *Store) Redeliver(_ context.Context, deliveryID string, now time.Time) (webhook.Delivery, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, ok := s.deliveries[deliveryID]
	if !ok {
		return webhook.Delivery{}, fmt.Errorf("delivery %s: %w", deliveryID, webhook.ErrNotFound)
	}
	if d.Status == webhook.StatusPending {
		return webhook.Delivery{}, fmt.Errorf("delivery %s is %s: %w", deliveryID, d.Status, webhook.ErrInvalidState)
	}
	d.Status = webhook.StatusPending
	d.Attempts = 0
	d.NextAttemptAt = now
	d.LastError = ""
	d.UpdatedAt = now
	d.leaseToken = ""
	return d.Delivery, nil
}

// LeaseDue leases up to req.Limit pending deliveries that are due, oldest
// first. Leased deliveries are hidden until the lease expires.
func (s *Store) LeaseDue(_ context.Context, req webhook.LeaseRequest) ([]webhook.Task, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var due []*delivery
	for _, d := range s.deliveries {
		if d.Status == webhook.StatusPending && !d.NextAttemptAt.After(req.Now) {
			due = append(due, d)
		}
	}
	slices.SortFunc(due, func(a, b *delivery) int {
		return cmp.Or(a.NextAttemptAt.Compare(b.NextAttemptAt), cmp.Compare(a.ID, b.ID))
	})
	if len(due) > req.Limit {
		due = due[:req.Limit]
	}
	tasks := make([]webhook.Task, 0, len(due))
	token := id.New("lease")
	for _, d := range due {
		d.leaseToken = token
		d.NextAttemptAt = req.Now.Add(req.Duration)
		d.UpdatedAt = req.Now
		ep := s.endpoints[d.EndpointID]
		ep.EventTypes = slices.Clone(ep.EventTypes)
		tasks = append(tasks, webhook.Task{
			Delivery:   d.Delivery,
			Endpoint:   ep,
			Event:      cloneEvent(s.events[d.EventID]),
			LeaseToken: token,
		})
	}
	return tasks, nil
}

// Complete records an attempt and moves the delivery to its next state. It
// fails with ErrLeaseLost if the lease expired and was taken by someone else.
func (s *Store) Complete(_ context.Context, c webhook.Completion) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, err := s.leased(c.DeliveryID, c.LeaseToken)
	if err != nil {
		return err
	}
	d.Status = c.Status
	d.Attempts++
	d.NextAttemptAt = c.NextAttemptAt
	if c.Status != webhook.StatusPending {
		d.NextAttemptAt = c.Now
	}
	d.LastError = c.Attempt.Error
	d.UpdatedAt = c.Now
	d.leaseToken = ""
	a := c.Attempt
	a.DeliveryID = d.ID
	a.Number = len(s.attempts[d.ID]) + 1
	s.attempts[d.ID] = append(s.attempts[d.ID], a)
	return nil
}

// Release gives a leased delivery back without recording an attempt, making
// it due again at the given time.
func (s *Store) Release(_ context.Context, deliveryID, leaseToken string, at time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	d, err := s.leased(deliveryID, leaseToken)
	if err != nil {
		return err
	}
	d.NextAttemptAt = at
	d.leaseToken = ""
	return nil
}

func (s *Store) leased(deliveryID, leaseToken string) (*delivery, error) {
	d, ok := s.deliveries[deliveryID]
	if !ok {
		return nil, fmt.Errorf("delivery %s: %w", deliveryID, webhook.ErrNotFound)
	}
	if d.Status != webhook.StatusPending || d.leaseToken == "" || d.leaseToken != leaseToken {
		return nil, fmt.Errorf("delivery %s: %w", deliveryID, webhook.ErrLeaseLost)
	}
	return d, nil
}

func cloneEvent(ev webhook.Event) webhook.Event {
	ev.Payload = slices.Clone(ev.Payload)
	return ev
}
