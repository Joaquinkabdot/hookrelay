// Package storetest is a contract test suite that every store implementation
// must pass, so the in-memory store used in tests cannot drift from the
// SQLite store used in production.
package storetest

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/Joaquinkabdot/hookrelay/internal/id"
	"github.com/Joaquinkabdot/hookrelay/internal/webhook"
)

// Store is the full method set exercised by the suite.
type Store interface {
	CreateEndpoint(ctx context.Context, ep webhook.Endpoint) error
	GetEndpoint(ctx context.Context, endpointID string) (webhook.Endpoint, error)
	ListEndpoints(ctx context.Context) ([]webhook.Endpoint, error)
	IngestEvent(ctx context.Context, ev webhook.Event) (webhook.IngestResult, error)
	GetEvent(ctx context.Context, eventID string) (webhook.Event, error)
	ListDeliveries(ctx context.Context, eventID string) ([]webhook.Delivery, error)
	ListAttempts(ctx context.Context, eventID string) ([]webhook.Attempt, error)
	Redeliver(ctx context.Context, deliveryID string, now time.Time) (webhook.Delivery, error)
	LeaseDue(ctx context.Context, req webhook.LeaseRequest) ([]webhook.Task, error)
	Complete(ctx context.Context, c webhook.Completion) error
	Release(ctx context.Context, deliveryID, leaseToken string, at time.Time) error
	Ping(ctx context.Context) error
}

// t0 is millisecond-aligned because SQLite stores millisecond timestamps.
var t0 = time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

// Run runs the contract suite. newStore must return a fresh, empty store.
func Run(t *testing.T, newStore func(t *testing.T) Store) {
	tests := []struct {
		name string
		fn   func(t *testing.T, s Store)
	}{
		{"Endpoints", testEndpoints},
		{"IngestFansOutByFilter", testIngestFanOut},
		{"Idempotency", testIdempotency},
		{"LeaseOnlyDue", testLeaseOnlyDue},
		{"LeaseExpiry", testLeaseExpiry},
		{"ConcurrentLeasesAreExclusive", testConcurrentLeases},
		{"CompleteRetryAndSuccess", testCompleteRetryAndSuccess},
		{"CompleteWithStaleLease", testStaleLease},
		{"Release", testRelease},
		{"RedeliverDead", testRedeliver},
		{"NotFound", testNotFound},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.fn(t, newStore(t))
		})
	}
}

func mustEndpoint(t *testing.T, s Store, eventTypes ...string) webhook.Endpoint {
	t.Helper()
	ep := webhook.Endpoint{
		ID:          id.New("ep"),
		URL:         "https://example.test/hook",
		Secret:      "whsec_x",
		EventTypes:  eventTypes,
		MaxInFlight: 2,
		CreatedAt:   t0,
	}
	if err := s.CreateEndpoint(context.Background(), ep); err != nil {
		t.Fatalf("CreateEndpoint: %v", err)
	}
	return ep
}

func newEvent(eventType, key string) webhook.Event {
	return webhook.Event{
		ID:             id.New("evt"),
		Type:           eventType,
		Payload:        []byte(`{"n":1}`),
		IdempotencyKey: key,
		Fingerprint:    "fp-" + eventType,
		CreatedAt:      t0,
	}
}

func mustIngest(t *testing.T, s Store, ev webhook.Event) webhook.IngestResult {
	t.Helper()
	res, err := s.IngestEvent(context.Background(), ev)
	if err != nil {
		t.Fatalf("IngestEvent: %v", err)
	}
	return res
}

func mustLease(t *testing.T, s Store, now time.Time, limit int) []webhook.Task {
	t.Helper()
	tasks, err := s.LeaseDue(context.Background(), webhook.LeaseRequest{Now: now, Duration: time.Minute, Limit: limit})
	if err != nil {
		t.Fatalf("LeaseDue: %v", err)
	}
	return tasks
}

func testEndpoints(t *testing.T, s Store) {
	ctx := context.Background()
	a := mustEndpoint(t, s, "invoice.*", "user.created")
	b := mustEndpoint(t, s)

	got, err := s.GetEndpoint(ctx, a.ID)
	if err != nil {
		t.Fatalf("GetEndpoint: %v", err)
	}
	if got.URL != a.URL || got.Secret != a.Secret || got.MaxInFlight != 2 || !got.CreatedAt.Equal(t0) ||
		fmt.Sprint(got.EventTypes) != fmt.Sprint(a.EventTypes) {
		t.Errorf("GetEndpoint = %+v, want %+v", got, a)
	}
	list, err := s.ListEndpoints(ctx)
	if err != nil {
		t.Fatalf("ListEndpoints: %v", err)
	}
	if len(list) != 2 || list[0].ID != a.ID || list[1].ID != b.ID {
		t.Fatalf("ListEndpoints = %+v, want [%s %s]", list, a.ID, b.ID)
	}
	if len(list[1].EventTypes) != 0 {
		t.Errorf("unfiltered endpoint has event types %v", list[1].EventTypes)
	}
}

func testIngestFanOut(t *testing.T, s Store) {
	ctx := context.Background()
	invoices := mustEndpoint(t, s, "invoice.*")
	all := mustEndpoint(t, s)
	mustEndpoint(t, s, "user.deleted")

	res := mustIngest(t, s, newEvent("invoice.paid", ""))
	if res.Deliveries != 2 || res.Replayed {
		t.Fatalf("IngestEvent = %+v, want 2 deliveries, not replayed", res)
	}
	ds, err := s.ListDeliveries(ctx, res.Event.ID)
	if err != nil {
		t.Fatalf("ListDeliveries: %v", err)
	}
	got := map[string]bool{}
	for _, d := range ds {
		got[d.EndpointID] = true
		if d.Status != webhook.StatusPending || d.Attempts != 0 || !d.NextAttemptAt.Equal(t0) {
			t.Errorf("new delivery %+v is not pending and due at ingest time", d)
		}
	}
	if len(ds) != 2 || !got[invoices.ID] || !got[all.ID] {
		t.Fatalf("deliveries went to %v, want %s and %s", got, invoices.ID, all.ID)
	}

	ev, err := s.GetEvent(ctx, res.Event.ID)
	if err != nil {
		t.Fatalf("GetEvent: %v", err)
	}
	if ev.Type != "invoice.paid" || string(ev.Payload) != `{"n":1}` || !ev.CreatedAt.Equal(t0) {
		t.Errorf("GetEvent = %+v", ev)
	}
}

func testIdempotency(t *testing.T, s Store) {
	ctx := context.Background()
	mustEndpoint(t, s)
	first := mustIngest(t, s, newEvent("invoice.paid", "key-1"))

	retry := newEvent("invoice.paid", "key-1") // same content, new ID
	again := mustIngest(t, s, retry)
	if !again.Replayed || again.Event.ID != first.Event.ID || again.Deliveries != 1 {
		t.Fatalf("replay = %+v, want replay of %s with 1 delivery", again, first.Event.ID)
	}
	if _, err := s.GetEvent(ctx, retry.ID); !errors.Is(err, webhook.ErrNotFound) {
		t.Errorf("replayed request stored a new event (err=%v)", err)
	}

	conflict := newEvent("invoice.refunded", "key-1") // different fingerprint
	if _, err := s.IngestEvent(ctx, conflict); !errors.Is(err, webhook.ErrIdempotencyConflict) {
		t.Fatalf("reused key with different body: err = %v, want ErrIdempotencyConflict", err)
	}

	other := mustIngest(t, s, newEvent("invoice.paid", "key-2"))
	if other.Replayed || other.Event.ID == first.Event.ID {
		t.Fatalf("different key was treated as a replay: %+v", other)
	}
	noKey1, noKey2 := mustIngest(t, s, newEvent("invoice.paid", "")), mustIngest(t, s, newEvent("invoice.paid", ""))
	if noKey1.Replayed || noKey2.Replayed {
		t.Fatal("events without idempotency key must never be replayed")
	}
}

func testLeaseOnlyDue(t *testing.T, s Store) {
	mustEndpoint(t, s)
	ev := mustIngest(t, s, newEvent("invoice.paid", ""))

	if tasks := mustLease(t, s, t0.Add(-time.Second), 10); len(tasks) != 0 {
		t.Fatalf("leased %d deliveries before they were due", len(tasks))
	}
	tasks := mustLease(t, s, t0, 10)
	if len(tasks) != 1 {
		t.Fatalf("leased %d deliveries, want 1", len(tasks))
	}
	task := tasks[0]
	if task.LeaseToken == "" || task.Event.ID != ev.Event.ID || string(task.Event.Payload) != `{"n":1}` ||
		task.Endpoint.Secret != "whsec_x" || task.Endpoint.URL == "" {
		t.Fatalf("task is missing data: %+v", task)
	}
	if again := mustLease(t, s, t0, 10); len(again) != 0 {
		t.Fatalf("leased delivery was leased again: %+v", again)
	}
}

func testLeaseExpiry(t *testing.T, s Store) {
	mustEndpoint(t, s)
	mustIngest(t, s, newEvent("invoice.paid", ""))
	first := mustLease(t, s, t0, 10)
	if len(first) != 1 {
		t.Fatalf("leased %d, want 1", len(first))
	}
	if got := mustLease(t, s, t0.Add(59*time.Second), 10); len(got) != 0 {
		t.Fatal("lease expired early")
	}
	second := mustLease(t, s, t0.Add(time.Minute), 10)
	if len(second) != 1 || second[0].LeaseToken == first[0].LeaseToken {
		t.Fatalf("expired lease was not re-leased with a new token: %+v", second)
	}
}

func testConcurrentLeases(t *testing.T, s Store) {
	mustEndpoint(t, s)
	const events = 50
	for range events {
		mustIngest(t, s, newEvent("invoice.paid", ""))
	}
	var (
		mu     sync.Mutex
		seen   = map[string]int{}
		wg     sync.WaitGroup
		errsMu sync.Mutex
		errs   []error
	)
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				tasks, err := s.LeaseDue(context.Background(), webhook.LeaseRequest{Now: t0, Duration: time.Minute, Limit: 3})
				if err != nil {
					errsMu.Lock()
					errs = append(errs, err)
					errsMu.Unlock()
					return
				}
				if len(tasks) == 0 {
					return
				}
				mu.Lock()
				for _, task := range tasks {
					seen[task.Delivery.ID]++
				}
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	if len(errs) > 0 {
		t.Fatalf("LeaseDue errors: %v", errs)
	}
	if len(seen) != events {
		t.Fatalf("leased %d distinct deliveries, want %d", len(seen), events)
	}
	for dID, n := range seen {
		if n != 1 {
			t.Errorf("delivery %s leased %d times", dID, n)
		}
	}
}

func testCompleteRetryAndSuccess(t *testing.T, s Store) {
	ctx := context.Background()
	mustEndpoint(t, s)
	ev := mustIngest(t, s, newEvent("invoice.paid", ""))

	task := mustLease(t, s, t0, 1)[0]
	retryAt := t0.Add(30 * time.Second)
	if err := s.Complete(ctx, webhook.Completion{
		DeliveryID: task.Delivery.ID, LeaseToken: task.LeaseToken, Status: webhook.StatusPending,
		NextAttemptAt: retryAt, Now: t0,
		Attempt: webhook.Attempt{ID: id.New("att"), StartedAt: t0, Duration: 1500 * time.Microsecond, StatusCode: 503, Error: "unexpected status 503"},
	}); err != nil {
		t.Fatalf("Complete (retry): %v", err)
	}
	if got := mustLease(t, s, retryAt.Add(-time.Millisecond), 1); len(got) != 0 {
		t.Fatal("retry leased before its scheduled time")
	}
	task = mustLease(t, s, retryAt, 1)[0]
	if task.Delivery.Attempts != 1 || task.Delivery.LastError != "unexpected status 503" {
		t.Fatalf("delivery after one failure = %+v", task.Delivery)
	}
	if err := s.Complete(ctx, webhook.Completion{
		DeliveryID: task.Delivery.ID, LeaseToken: task.LeaseToken, Status: webhook.StatusSucceeded, Now: retryAt,
		Attempt: webhook.Attempt{ID: id.New("att"), StartedAt: retryAt, Duration: 2 * time.Millisecond, StatusCode: 200},
	}); err != nil {
		t.Fatalf("Complete (success): %v", err)
	}

	ds, err := s.ListDeliveries(ctx, ev.Event.ID)
	if err != nil {
		t.Fatalf("ListDeliveries: %v", err)
	}
	if d := ds[0]; d.Status != webhook.StatusSucceeded || d.Attempts != 2 || d.LastError != "" {
		t.Fatalf("final delivery = %+v, want succeeded after 2 attempts", d)
	}
	if got := mustLease(t, s, t0.Add(time.Hour), 10); len(got) != 0 {
		t.Fatal("succeeded delivery was leased")
	}
	attempts, err := s.ListAttempts(ctx, ev.Event.ID)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	if len(attempts) != 2 {
		t.Fatalf("got %d attempts, want 2", len(attempts))
	}
	a1, a2 := attempts[0], attempts[1]
	if a1.Number != 1 || a1.StatusCode != http.StatusServiceUnavailable || a1.Duration != 1500*time.Microsecond || !a1.StartedAt.Equal(t0) ||
		a1.DeliveryID != task.Delivery.ID || a1.Error == "" {
		t.Errorf("attempt 1 = %+v", a1)
	}
	if a2.Number != 2 || a2.StatusCode != http.StatusOK || a2.Error != "" {
		t.Errorf("attempt 2 = %+v", a2)
	}
}

func testStaleLease(t *testing.T, s Store) {
	ctx := context.Background()
	mustEndpoint(t, s)
	mustIngest(t, s, newEvent("invoice.paid", ""))
	stale := mustLease(t, s, t0, 1)[0]
	fresh := mustLease(t, s, t0.Add(time.Minute), 1)[0] // stale lease expired

	err := s.Complete(ctx, webhook.Completion{
		DeliveryID: stale.Delivery.ID, LeaseToken: stale.LeaseToken, Status: webhook.StatusSucceeded, Now: t0,
		Attempt: webhook.Attempt{ID: id.New("att"), StartedAt: t0},
	})
	if !errors.Is(err, webhook.ErrLeaseLost) {
		t.Fatalf("Complete with stale lease: err = %v, want ErrLeaseLost", err)
	}
	if err := s.Complete(ctx, webhook.Completion{
		DeliveryID: fresh.Delivery.ID, LeaseToken: fresh.LeaseToken, Status: webhook.StatusSucceeded, Now: t0,
		Attempt: webhook.Attempt{ID: id.New("att"), StartedAt: t0, StatusCode: 204},
	}); err != nil {
		t.Fatalf("Complete with current lease: %v", err)
	}
	// Completing twice with the same token must also fail.
	err = s.Complete(ctx, webhook.Completion{
		DeliveryID: fresh.Delivery.ID, LeaseToken: fresh.LeaseToken, Status: webhook.StatusSucceeded, Now: t0,
		Attempt: webhook.Attempt{ID: id.New("att"), StartedAt: t0},
	})
	if !errors.Is(err, webhook.ErrLeaseLost) {
		t.Fatalf("second Complete: err = %v, want ErrLeaseLost", err)
	}
}

func testRelease(t *testing.T, s Store) {
	ctx := context.Background()
	mustEndpoint(t, s)
	mustIngest(t, s, newEvent("invoice.paid", ""))
	task := mustLease(t, s, t0, 1)[0]
	at := t0.Add(time.Second)
	if err := s.Release(ctx, task.Delivery.ID, task.LeaseToken, at); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if err := s.Release(ctx, task.Delivery.ID, task.LeaseToken, at); !errors.Is(err, webhook.ErrLeaseLost) {
		t.Fatalf("double Release: err = %v, want ErrLeaseLost", err)
	}
	if got := mustLease(t, s, t0, 1); len(got) != 0 {
		t.Fatal("released delivery due before release time")
	}
	again := mustLease(t, s, at, 1)
	if len(again) != 1 || again[0].Delivery.Attempts != 0 {
		t.Fatalf("released delivery = %+v, want leasable with 0 attempts", again)
	}
}

func testRedeliver(t *testing.T, s Store) {
	ctx := context.Background()
	mustEndpoint(t, s)
	ev := mustIngest(t, s, newEvent("invoice.paid", ""))
	task := mustLease(t, s, t0, 1)[0]

	if _, err := s.Redeliver(ctx, task.Delivery.ID, t0); !errors.Is(err, webhook.ErrInvalidState) {
		t.Fatalf("Redeliver pending: err = %v, want ErrInvalidState", err)
	}
	if err := s.Complete(ctx, webhook.Completion{
		DeliveryID: task.Delivery.ID, LeaseToken: task.LeaseToken, Status: webhook.StatusDead, Now: t0,
		Attempt: webhook.Attempt{ID: id.New("att"), StartedAt: t0, Error: "connection refused"},
	}); err != nil {
		t.Fatalf("Complete (dead): %v", err)
	}
	if got := mustLease(t, s, t0.Add(24*time.Hour), 10); len(got) != 0 {
		t.Fatal("dead delivery was leased")
	}

	later := t0.Add(time.Hour)
	d, err := s.Redeliver(ctx, task.Delivery.ID, later)
	if err != nil {
		t.Fatalf("Redeliver: %v", err)
	}
	if d.Status != webhook.StatusPending || d.Attempts != 0 || d.LastError != "" || !d.NextAttemptAt.Equal(later) {
		t.Fatalf("redelivered = %+v", d)
	}
	task = mustLease(t, s, later, 1)[0]
	if err := s.Complete(ctx, webhook.Completion{
		DeliveryID: task.Delivery.ID, LeaseToken: task.LeaseToken, Status: webhook.StatusSucceeded, Now: later,
		Attempt: webhook.Attempt{ID: id.New("att"), StartedAt: later, StatusCode: 200},
	}); err != nil {
		t.Fatalf("Complete after redelivery: %v", err)
	}
	attempts, err := s.ListAttempts(ctx, ev.Event.ID)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	if len(attempts) != 2 || attempts[1].Number != 2 {
		t.Fatalf("attempt history after redelivery = %+v, want numbers to continue", attempts)
	}
}

func testNotFound(t *testing.T, s Store) {
	ctx := context.Background()
	if _, err := s.GetEndpoint(ctx, "ep_missing"); !errors.Is(err, webhook.ErrNotFound) {
		t.Errorf("GetEndpoint: err = %v", err)
	}
	if _, err := s.GetEvent(ctx, "evt_missing"); !errors.Is(err, webhook.ErrNotFound) {
		t.Errorf("GetEvent: err = %v", err)
	}
	if _, err := s.Redeliver(ctx, "dlv_missing", t0); !errors.Is(err, webhook.ErrNotFound) {
		t.Errorf("Redeliver: err = %v", err)
	}
	if err := s.Ping(ctx); err != nil {
		t.Errorf("Ping: %v", err)
	}
}
