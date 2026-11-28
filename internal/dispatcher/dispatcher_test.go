package dispatcher_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Joaquinkabdot/hookrelay/internal/backoff"
	"github.com/Joaquinkabdot/hookrelay/internal/clock"
	"github.com/Joaquinkabdot/hookrelay/internal/dispatcher"
	"github.com/Joaquinkabdot/hookrelay/internal/id"
	"github.com/Joaquinkabdot/hookrelay/internal/metrics"
	"github.com/Joaquinkabdot/hookrelay/internal/store/memory"
	"github.com/Joaquinkabdot/hookrelay/internal/webhook"
	"github.com/Joaquinkabdot/hookrelay/pkg/signature"
)

const secret = "whsec_dispatcher_test"

var t0 = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

type fixture struct {
	store *memory.Store
	clock *clock.Fake
	disp  *dispatcher.Dispatcher
	cfg   dispatcher.Config
}

func testConfig() dispatcher.Config {
	return dispatcher.Config{
		Workers:        8,
		MaxAttempts:    3,
		RequestTimeout: 2 * time.Second,
		LeaseDuration:  time.Minute,
		PollInterval:   100 * time.Millisecond,
		Backoff:        backoff.Policy{Base: 10 * time.Second, Max: time.Hour},
		UserAgent:      "hookrelay-test",
	}
}

func newFixture(t *testing.T, mutate func(*dispatcher.Config)) *fixture {
	t.Helper()
	cfg := testConfig()
	if mutate != nil {
		mutate(&cfg)
	}
	f := &fixture{store: memory.New(), clock: clock.NewFake(t0), cfg: cfg}
	f.disp = dispatcher.New(cfg, dispatcher.Deps{
		Store:   f.store,
		Metrics: metrics.New(),
		Clock:   f.clock,
		Jitter:  func() float64 { return 0 }, // delay = Delay(n)/2: deterministic
	})
	return f
}

func (f *fixture) endpoint(t *testing.T, url string, maxInFlight int) {
	t.Helper()
	ep := webhook.Endpoint{ID: id.New("ep"), URL: url, Secret: secret, MaxInFlight: maxInFlight, CreatedAt: t0}
	if err := f.store.CreateEndpoint(context.Background(), ep); err != nil {
		t.Fatalf("CreateEndpoint: %v", err)
	}
}

func (f *fixture) ingest(t *testing.T) webhook.Event {
	t.Helper()
	res, err := f.store.IngestEvent(context.Background(), webhook.Event{
		ID: id.New("evt"), Type: "invoice.paid", Payload: []byte(`{"amount":4200}`), Fingerprint: "fp", CreatedAt: f.clock.Now(),
	})
	if err != nil {
		t.Fatalf("IngestEvent: %v", err)
	}
	return res.Event
}

func (f *fixture) runOnce(t *testing.T) int {
	t.Helper()
	n, err := f.disp.RunOnce(context.Background())
	if err != nil {
		t.Fatalf("RunOnce: %v", err)
	}
	return n
}

func (f *fixture) delivery(t *testing.T, eventID string) webhook.Delivery {
	t.Helper()
	ds, err := f.store.ListDeliveries(context.Background(), eventID)
	if err != nil || len(ds) != 1 {
		t.Fatalf("ListDeliveries = %v, %v; want exactly one", ds, err)
	}
	return ds[0]
}

func (f *fixture) attempts(t *testing.T, eventID string) []webhook.Attempt {
	t.Helper()
	as, err := f.store.ListAttempts(context.Background(), eventID)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	return as
}

// statusServer answers with the next status code from codes, repeating the
// last one, and verifies every request's signature.
func statusServer(t *testing.T, codes ...int) (*httptest.Server, *atomic.Int32) {
	t.Helper()
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := int(calls.Add(1))
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read body: %v", err)
		}
		v := signature.Verifier{Secrets: [][]byte{[]byte(secret)}, Tolerance: -1}
		if err := v.Verify(body, r.Header.Get(signature.HeaderName)); err != nil {
			t.Errorf("request %d: bad signature: %v", n, err)
		}
		w.WriteHeader(codes[min(n, len(codes))-1])
	}))
	t.Cleanup(srv.Close)
	return srv, &calls
}

func TestDeliverSuccess(t *testing.T) {
	f := newFixture(t, nil)
	type captured struct {
		header http.Header
		body   []byte
	}
	requests := make(chan captured, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		requests <- captured{header: r.Header.Clone(), body: body}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer srv.Close()
	f.endpoint(t, srv.URL, 0)
	ev := f.ingest(t)

	if n := f.runOnce(t); n != 1 {
		t.Fatalf("RunOnce attempted %d deliveries, want 1", n)
	}

	d := f.delivery(t, ev.ID)
	if d.Status != webhook.StatusSucceeded || d.Attempts != 1 {
		t.Fatalf("delivery = %+v, want succeeded after 1 attempt", d)
	}
	if as := f.attempts(t, ev.ID); len(as) != 1 || as[0].StatusCode != http.StatusNoContent || as[0].Error != "" {
		t.Fatalf("attempts = %+v", as)
	}

	got := <-requests
	v := signature.Verifier{Secrets: [][]byte{[]byte(secret)}, Now: f.clock.Now}
	if err := v.Verify(got.body, got.header.Get(signature.HeaderName)); err != nil {
		t.Errorf("signature does not verify: %v", err)
	}
	wantHeaders := map[string]string{
		"Content-Type":              "application/json",
		"User-Agent":                "hookrelay-test",
		dispatcher.HeaderEventID:    ev.ID,
		dispatcher.HeaderEventType:  "invoice.paid",
		dispatcher.HeaderDeliveryID: d.ID,
		dispatcher.HeaderAttempt:    "1",
	}
	for k, want := range wantHeaders {
		if g := got.header.Get(k); g != want {
			t.Errorf("header %s = %q, want %q", k, g, want)
		}
	}
	var env struct {
		ID   string          `json:"id"`
		Type string          `json:"type"`
		Data json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(got.body, &env); err != nil {
		t.Fatalf("body is not JSON: %v", err)
	}
	if env.ID != ev.ID || env.Type != "invoice.paid" || string(env.Data) != `{"amount":4200}` {
		t.Errorf("envelope = %+v", env)
	}
	if n := f.runOnce(t); n != 0 {
		t.Errorf("succeeded delivery was attempted again")
	}
}

func TestRetryThenSuccess(t *testing.T) {
	f := newFixture(t, nil)
	srv, calls := statusServer(t, http.StatusInternalServerError, http.StatusServiceUnavailable, http.StatusOK)
	f.endpoint(t, srv.URL, 0)
	ev := f.ingest(t)

	// Attempt 1 fails; with jitter 0 the retry waits Base/2 = 5s.
	f.runOnce(t)
	d := f.delivery(t, ev.ID)
	if d.Status != webhook.StatusPending || d.Attempts != 1 || d.LastError != "unexpected status 500" {
		t.Fatalf("after attempt 1: %+v", d)
	}
	if want := t0.Add(5 * time.Second); !d.NextAttemptAt.Equal(want) {
		t.Fatalf("next attempt at %v, want %v", d.NextAttemptAt, want)
	}

	// Not due yet: nothing happens without the clock moving.
	f.clock.Advance(4 * time.Second)
	if n := f.runOnce(t); n != 0 {
		t.Fatalf("retried %d deliveries before backoff elapsed", n)
	}

	// Attempt 2 fails; the delay doubles to 10s.
	f.clock.Advance(time.Second)
	f.runOnce(t)
	d = f.delivery(t, ev.ID)
	if want := f.clock.Now().Add(10 * time.Second); d.Attempts != 2 || !d.NextAttemptAt.Equal(want) {
		t.Fatalf("after attempt 2: %+v, want next attempt at %v", d, want)
	}

	f.clock.Advance(10 * time.Second)
	f.runOnce(t)
	d = f.delivery(t, ev.ID)
	if d.Status != webhook.StatusSucceeded || d.Attempts != 3 || d.LastError != "" {
		t.Fatalf("after attempt 3: %+v, want succeeded", d)
	}
	if calls.Load() != 3 {
		t.Errorf("server saw %d requests, want 3", calls.Load())
	}
	as := f.attempts(t, ev.ID)
	if len(as) != 3 || as[0].StatusCode != http.StatusInternalServerError || as[1].StatusCode != http.StatusServiceUnavailable || as[2].StatusCode != http.StatusOK {
		t.Fatalf("attempt history = %+v", as)
	}
}

func TestDeadLetterAfterMaxAttempts(t *testing.T) {
	f := newFixture(t, nil) // MaxAttempts: 3
	srv, calls := statusServer(t, http.StatusBadGateway)
	f.endpoint(t, srv.URL, 0)
	ev := f.ingest(t)

	for range 10 {
		f.runOnce(t)
		f.clock.Advance(time.Hour)
	}
	d := f.delivery(t, ev.ID)
	if d.Status != webhook.StatusDead || d.Attempts != 3 || d.LastError != "unexpected status 502" {
		t.Fatalf("delivery = %+v, want dead after 3 attempts", d)
	}
	if calls.Load() != 3 {
		t.Fatalf("server saw %d requests, want 3", calls.Load())
	}

	// Manual redelivery restores a full retry budget.
	if _, err := f.store.Redeliver(context.Background(), d.ID, f.clock.Now()); err != nil {
		t.Fatalf("Redeliver: %v", err)
	}
	f.runOnce(t)
	if d := f.delivery(t, ev.ID); d.Status != webhook.StatusPending || d.Attempts != 1 {
		t.Fatalf("after redelivery attempt: %+v", d)
	}
	if as := f.attempts(t, ev.ID); len(as) != 4 || as[3].Number != 4 {
		t.Fatalf("attempt history after redelivery = %+v", as)
	}
}

func TestTimeoutIsARetryableFailure(t *testing.T) {
	f := newFixture(t, func(c *dispatcher.Config) { c.RequestTimeout = 50 * time.Millisecond })
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
		case <-r.Context().Done():
		}
	}))
	defer srv.Close()
	defer close(release)
	f.endpoint(t, srv.URL, 0)
	ev := f.ingest(t)

	f.runOnce(t)
	d := f.delivery(t, ev.ID)
	if d.Status != webhook.StatusPending || d.Attempts != 1 || d.LastError != "timed out after 50ms" {
		t.Fatalf("delivery = %+v, want pending with a timeout error", d)
	}
	if as := f.attempts(t, ev.ID); len(as) != 1 || as[0].StatusCode != 0 {
		t.Fatalf("attempts = %+v, want one attempt without status code", as)
	}
}

func TestConnectionErrorAndRedirectsFail(t *testing.T) {
	// Windows retries refused connections for ~2s; a short timeout keeps the
	// test fast. Either way the attempt fails without a status code.
	f := newFixture(t, func(c *dispatcher.Config) { c.RequestTimeout = 300 * time.Millisecond })
	closed := httptest.NewServer(http.NotFoundHandler())
	closed.Close() // nothing listens here any more
	redirect := httptest.NewServer(http.RedirectHandler("https://example.com", http.StatusFound))
	defer redirect.Close()

	f.endpoint(t, closed.URL, 0)
	f.endpoint(t, redirect.URL, 0)
	ev := f.ingest(t)
	f.runOnce(t)

	as := f.attempts(t, ev.ID)
	if len(as) != 2 {
		t.Fatalf("got %d attempts, want 2", len(as))
	}
	byStatus := map[int]webhook.Attempt{}
	for _, a := range as {
		byStatus[a.StatusCode] = a
	}
	if a, ok := byStatus[0]; !ok || a.Error == "" {
		t.Errorf("connection error not recorded: %+v", as)
	}
	if a, ok := byStatus[http.StatusFound]; !ok || a.Error != "unexpected status 302" {
		t.Errorf("redirect was followed or not recorded: %+v", as)
	}
}

// concurrencyServer blocks each request for hold and records the maximum
// number of requests it saw at once.
type concurrencyServer struct {
	*httptest.Server
	cur, peak, total atomic.Int32
}

func newConcurrencyServer(t *testing.T, hold time.Duration) *concurrencyServer {
	t.Helper()
	cs := &concurrencyServer{}
	cs.Server = httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		n := cs.cur.Add(1)
		defer cs.cur.Add(-1)
		for {
			p := cs.peak.Load()
			if n <= p || cs.peak.CompareAndSwap(p, n) {
				break
			}
		}
		time.Sleep(hold)
		cs.total.Add(1)
	}))
	t.Cleanup(cs.Close)
	return cs
}

func TestPerEndpointConcurrencyLimit(t *testing.T) {
	f := newFixture(t, func(c *dispatcher.Config) { c.Workers = 10 })
	limited := newConcurrencyServer(t, 30*time.Millisecond)
	unlimited := newConcurrencyServer(t, 30*time.Millisecond)
	f.endpoint(t, limited.URL, 2)
	f.endpoint(t, unlimited.URL, 0)
	const events = 8
	for range events {
		f.ingest(t)
	}

	for i := 0; limited.total.Load()+unlimited.total.Load() < 2*events; i++ {
		if i > 50 {
			t.Fatalf("deliveries did not complete: limited=%d unlimited=%d", limited.total.Load(), unlimited.total.Load())
		}
		f.runOnce(t)
		f.clock.Advance(f.cfg.PollInterval) // skipped deliveries become due again
	}
	if p := limited.peak.Load(); p > 2 {
		t.Errorf("limited endpoint saw %d concurrent requests, limit is 2", p)
	}
	if p := unlimited.peak.Load(); p > 10 {
		t.Errorf("unlimited endpoint saw %d concurrent requests, worker limit is 10", p)
	}
	if limited.total.Load() != events || unlimited.total.Load() != events {
		t.Errorf("delivered limited=%d unlimited=%d, want %d each", limited.total.Load(), unlimited.total.Load(), events)
	}
}

// TestCompetingDispatchersDeliverExactlyOnce runs two dispatchers against one
// store, as two replicas would, and checks that leasing prevents duplicates.
func TestCompetingDispatchersDeliverExactlyOnce(t *testing.T) {
	st := memory.New()
	var (
		mu   sync.Mutex
		seen = map[string]int{}
	)
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen[r.Header.Get(dispatcher.HeaderEventID)]++
		mu.Unlock()
	}))
	defer srv.Close()
	if err := st.CreateEndpoint(context.Background(), webhook.Endpoint{ID: "ep_1", URL: srv.URL, Secret: secret, CreatedAt: t0}); err != nil {
		t.Fatal(err)
	}
	const events = 100
	for i := range events {
		if _, err := st.IngestEvent(context.Background(), webhook.Event{
			ID: "evt_" + strconv.Itoa(i), Type: "invoice.paid", Payload: []byte(`{}`), Fingerprint: "fp", CreatedAt: time.Now(),
		}); err != nil {
			t.Fatal(err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for range 2 {
		cfg := testConfig()
		cfg.PollInterval = 5 * time.Millisecond
		d := dispatcher.New(cfg, dispatcher.Deps{Store: st, Metrics: metrics.New()})
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := d.Run(ctx); err != nil {
				t.Errorf("Run: %v", err)
			}
		}()
	}
	deadline := time.Now().Add(10 * time.Second)
	for {
		mu.Lock()
		n := len(seen)
		mu.Unlock()
		if n == events {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("only %d of %d events delivered", n, events)
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	wg.Wait()
	for evID, n := range seen {
		if n != 1 {
			t.Errorf("event %s delivered %d times", evID, n)
		}
	}
}

// TestRunDrainsInFlightOnShutdown checks that cancelling Run does not abandon
// a request mid-flight: Run returns only after the attempt is recorded.
func TestRunDrainsInFlightOnShutdown(t *testing.T) {
	f := newFixture(t, func(c *dispatcher.Config) { c.PollInterval = 5 * time.Millisecond })
	started := make(chan struct{})
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		close(started)
		<-release
	}))
	defer srv.Close()
	f.endpoint(t, srv.URL, 0)
	ev := f.ingest(t)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- f.disp.Run(ctx) }()
	<-started
	cancel()
	select {
	case err := <-done:
		t.Fatalf("Run returned (err=%v) while a delivery was in flight", err)
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatalf("Run: %v", err)
	}
	if d := f.delivery(t, ev.ID); d.Status != webhook.StatusSucceeded {
		t.Fatalf("in-flight delivery was not recorded: %+v", d)
	}
}
