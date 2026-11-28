// Package dispatcher delivers pending webhook deliveries to subscriber
// endpoints: it leases due deliveries from the store, sends signed HTTP
// requests from a bounded pool of workers, enforces per-endpoint concurrency
// limits and schedules retries with exponential backoff until a delivery
// succeeds or is dead-lettered.
package dispatcher

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"time"

	"github.com/Joaquinkabdot/hookrelay/internal/backoff"
	"github.com/Joaquinkabdot/hookrelay/internal/clock"
	"github.com/Joaquinkabdot/hookrelay/internal/id"
	"github.com/Joaquinkabdot/hookrelay/internal/metrics"
	"github.com/Joaquinkabdot/hookrelay/internal/webhook"
	"github.com/Joaquinkabdot/hookrelay/pkg/signature"
)

// Headers sent with every delivery, in addition to signature.HeaderName.
const (
	HeaderEventID    = "Hookrelay-Event-Id"
	HeaderEventType  = "Hookrelay-Event-Type"
	HeaderDeliveryID = "Hookrelay-Delivery-Id"
	HeaderAttempt    = "Hookrelay-Attempt"
)

// maxDrain bounds how much of a response body is read so the connection can
// be reused; hookrelay ignores response bodies.
const maxDrain = 64 << 10

// Store is the subset of storage the dispatcher needs.
type Store interface {
	LeaseDue(ctx context.Context, req webhook.LeaseRequest) ([]webhook.Task, error)
	Complete(ctx context.Context, c webhook.Completion) error
	Release(ctx context.Context, deliveryID, leaseToken string, at time.Time) error
}

// Config tunes delivery behaviour.
type Config struct {
	// Workers is the maximum number of concurrent delivery requests.
	Workers int
	// MaxAttempts is the retry budget; a delivery that fails this many
	// times in a row is dead-lettered.
	MaxAttempts int
	// RequestTimeout bounds each HTTP request.
	RequestTimeout time.Duration
	// LeaseDuration is how long a leased delivery stays invisible to other
	// workers. It must comfortably exceed RequestTimeout.
	LeaseDuration time.Duration
	// PollInterval is how often the store is polled when idle. It is also
	// the delay before a delivery skipped because its endpoint was at its
	// concurrency limit becomes due again.
	PollInterval time.Duration
	Backoff      backoff.Policy
	UserAgent    string
}

// Deps are the dispatcher's collaborators. Store and Metrics are required.
type Deps struct {
	Store   Store
	Metrics *metrics.Metrics
	// Client sends deliveries. Nil means a client that does not follow
	// redirects (a 3xx counts as a failed attempt).
	Client *http.Client
	Clock  clock.Clock    // nil means clock.Real
	Logger *slog.Logger   // nil discards logs
	Jitter func() float64 // nil means rand.Float64; must return [0, 1)
}

// Dispatcher runs deliveries. Create it with New.
type Dispatcher struct {
	cfg     Config
	store   Store
	metrics *metrics.Metrics
	client  *http.Client
	clock   clock.Clock
	log     *slog.Logger
	jitter  func() float64

	dispatchMu sync.Mutex    // serialises dispatch passes
	slots      chan struct{} // one token per busy worker
	wake       chan struct{} // new work may be available
	wg         sync.WaitGroup

	mu       sync.Mutex
	inFlight map[string]int // endpoint ID -> active requests
}

// New returns a Dispatcher.
func New(cfg Config, deps Deps) *Dispatcher {
	d := &Dispatcher{
		cfg:      cfg,
		store:    deps.Store,
		metrics:  deps.Metrics,
		client:   deps.Client,
		clock:    deps.Clock,
		log:      deps.Logger,
		jitter:   deps.Jitter,
		slots:    make(chan struct{}, max(cfg.Workers, 1)),
		wake:     make(chan struct{}, 1),
		inFlight: make(map[string]int),
	}
	if d.client == nil {
		d.client = &http.Client{
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		}
	}
	if d.clock == nil {
		d.clock = clock.Real{}
	}
	if d.log == nil {
		d.log = slog.New(slog.DiscardHandler)
	}
	if d.jitter == nil {
		d.jitter = rand.Float64
	}
	return d
}

// Notify tells the dispatcher that new deliveries may be due, so it polls
// immediately instead of waiting for the next poll interval. It never blocks.
func (d *Dispatcher) Notify() {
	select {
	case d.wake <- struct{}{}:
	default:
	}
}

// Run delivers due deliveries until ctx is cancelled. On cancellation it
// stops leasing new work and waits for in-flight requests (each bounded by
// RequestTimeout) to finish and be recorded before returning, so a graceful
// shutdown never abandons an attempt half-way.
func (d *Dispatcher) Run(ctx context.Context) error {
	defer d.wg.Wait()
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-timer.C:
		case <-d.wake:
		}
		if _, err := d.dispatch(ctx); err != nil && ctx.Err() == nil {
			d.log.ErrorContext(ctx, "dispatch failed", "err", err)
		}
		timer.Reset(d.cfg.PollInterval)
	}
}

// RunOnce leases the deliveries that are due now (up to the worker count),
// delivers them and waits for them to finish. It returns how many deliveries
// were attempted. It is useful in tests and one-shot tooling; long-running
// processes use Run.
func (d *Dispatcher) RunOnce(ctx context.Context) (int, error) {
	n, err := d.dispatch(ctx)
	d.wg.Wait()
	return n, err
}

// dispatch leases as many due deliveries as there are idle workers and starts
// them. Deliveries whose endpoint is already at its concurrency limit are
// released back to the store with a short delay.
func (d *Dispatcher) dispatch(ctx context.Context) (int, error) {
	d.dispatchMu.Lock()
	defer d.dispatchMu.Unlock()

	idle := cap(d.slots) - len(d.slots)
	if idle == 0 {
		return 0, nil
	}
	now := d.clock.Now()
	tasks, err := d.store.LeaseDue(ctx, webhook.LeaseRequest{Now: now, Duration: d.cfg.LeaseDuration, Limit: idle})
	if err != nil {
		return 0, fmt.Errorf("lease due deliveries: %w", err)
	}
	started := 0
	for _, t := range tasks {
		if !d.acquireEndpoint(t.Endpoint) {
			if err := d.store.Release(ctx, t.Delivery.ID, t.LeaseToken, now.Add(d.cfg.PollInterval)); err != nil {
				d.log.WarnContext(ctx, "release delivery failed", "delivery_id", t.Delivery.ID, "err", err)
			}
			continue
		}
		d.slots <- struct{}{}
		d.wg.Add(1)
		started++
		// In-flight requests are detached from ctx so that shutdown lets
		// them finish (bounded by RequestTimeout) and record their outcome.
		go d.work(context.WithoutCancel(ctx), t)
	}
	return started, nil
}

func (d *Dispatcher) acquireEndpoint(ep webhook.Endpoint) bool {
	d.mu.Lock()
	defer d.mu.Unlock()
	if ep.MaxInFlight > 0 && d.inFlight[ep.ID] >= ep.MaxInFlight {
		return false
	}
	d.inFlight[ep.ID]++
	return true
}

func (d *Dispatcher) work(ctx context.Context, t webhook.Task) {
	defer func() {
		d.mu.Lock()
		if d.inFlight[t.Endpoint.ID]--; d.inFlight[t.Endpoint.ID] <= 0 {
			delete(d.inFlight, t.Endpoint.ID)
		}
		d.mu.Unlock()
		<-d.slots
		d.wg.Done()
		d.Notify() // a worker is free; there may be more due work
	}()
	d.metrics.InFlightAdd(1)
	defer d.metrics.InFlightAdd(-1)
	d.deliver(ctx, t)
}

// deliver performs one attempt and records its outcome.
func (d *Dispatcher) deliver(ctx context.Context, t webhook.Task) {
	attempt := t.Delivery.Attempts + 1
	start := d.clock.Now()
	status, sendErr := d.send(ctx, t, attempt, start)
	end := d.clock.Now()
	elapsed := end.Sub(start)

	c := webhook.Completion{
		DeliveryID: t.Delivery.ID,
		LeaseToken: t.LeaseToken,
		Now:        end,
		Attempt: webhook.Attempt{
			ID:         id.New("att"),
			DeliveryID: t.Delivery.ID,
			StartedAt:  start,
			Duration:   elapsed,
			StatusCode: status,
		},
	}
	var outcome string
	switch {
	case sendErr == nil:
		c.Status, outcome = webhook.StatusSucceeded, metrics.OutcomeSuccess
	case attempt >= d.cfg.MaxAttempts:
		c.Status, outcome = webhook.StatusDead, metrics.OutcomeDead
		c.Attempt.Error = sendErr.Error()
	default:
		c.Status, outcome = webhook.StatusPending, metrics.OutcomeRetry
		c.Attempt.Error = sendErr.Error()
		c.NextAttemptAt = end.Add(d.cfg.Backoff.Delay(attempt, d.jitter()))
	}
	d.metrics.AttemptFinished(outcome, elapsed)

	log := d.log.With("delivery_id", t.Delivery.ID, "event_id", t.Event.ID, "endpoint_id", t.Endpoint.ID,
		"attempt", attempt, "status_code", status, "duration", elapsed, "outcome", outcome)
	if sendErr != nil {
		log = log.With("err", sendErr)
	}
	if err := d.store.Complete(ctx, c); err != nil {
		// The lease will expire and the delivery will be retried: this is
		// where at-least-once (rather than exactly-once) comes from.
		log.ErrorContext(ctx, "record attempt failed", "store_err", err)
		return
	}
	switch outcome {
	case metrics.OutcomeSuccess:
		log.InfoContext(ctx, "delivered")
	case metrics.OutcomeRetry:
		log.WarnContext(ctx, "delivery failed, will retry", "next_attempt_at", c.NextAttemptAt)
	default:
		log.ErrorContext(ctx, "delivery dead-lettered")
	}
}

// envelope is the JSON body POSTed to subscribers.
type envelope struct {
	ID        string          `json:"id"`
	Type      string          `json:"type"`
	CreatedAt time.Time       `json:"created_at"`
	Data      json.RawMessage `json:"data"`
}

// send makes the HTTP request and returns the response status code (0 if
// none) and a non-nil error unless the subscriber answered 2xx.
func (d *Dispatcher) send(ctx context.Context, t webhook.Task, attempt int, now time.Time) (int, error) {
	body, err := json.Marshal(envelope{ID: t.Event.ID, Type: t.Event.Type, CreatedAt: t.Event.CreatedAt, Data: t.Event.Payload})
	if err != nil {
		return 0, fmt.Errorf("encode body: %w", err)
	}
	ctx, cancel := context.WithTimeout(ctx, d.cfg.RequestTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, t.Endpoint.URL, bytes.NewReader(body))
	if err != nil {
		return 0, fmt.Errorf("build request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", d.cfg.UserAgent)
	req.Header.Set(HeaderEventID, t.Event.ID)
	req.Header.Set(HeaderEventType, t.Event.Type)
	req.Header.Set(HeaderDeliveryID, t.Delivery.ID)
	req.Header.Set(HeaderAttempt, strconv.Itoa(attempt))
	req.Header.Set(signature.HeaderName, signature.Sign([]byte(t.Endpoint.Secret), now, body))

	resp, err := d.client.Do(req)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) {
			return 0, fmt.Errorf("timed out after %s", d.cfg.RequestTimeout)
		}
		return 0, fmt.Errorf("send: %w", err)
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxDrain))
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return resp.StatusCode, fmt.Errorf("unexpected status %d", resp.StatusCode)
	}
	return resp.StatusCode, nil
}
