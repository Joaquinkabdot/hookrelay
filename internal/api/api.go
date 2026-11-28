// Package api implements hookrelay's HTTP API: endpoint management, event
// ingestion with idempotency keys, delivery inspection, manual redelivery,
// health and metrics.
package api

import (
	"context"
	"log/slog"
	"net/http"
	"time"

	"github.com/Joaquinkabdot/hookrelay/internal/clock"
	"github.com/Joaquinkabdot/hookrelay/internal/metrics"
	"github.com/Joaquinkabdot/hookrelay/internal/webhook"
)

// Store is the subset of storage the API needs.
type Store interface {
	CreateEndpoint(ctx context.Context, ep webhook.Endpoint) error
	GetEndpoint(ctx context.Context, endpointID string) (webhook.Endpoint, error)
	ListEndpoints(ctx context.Context) ([]webhook.Endpoint, error)
	IngestEvent(ctx context.Context, ev webhook.Event) (webhook.IngestResult, error)
	GetEvent(ctx context.Context, eventID string) (webhook.Event, error)
	ListDeliveries(ctx context.Context, eventID string) ([]webhook.Delivery, error)
	ListAttempts(ctx context.Context, eventID string) ([]webhook.Attempt, error)
	Redeliver(ctx context.Context, deliveryID string, now time.Time) (webhook.Delivery, error)
	Ping(ctx context.Context) error
}

// Config tunes the API.
type Config struct {
	// MaxBodyBytes limits request bodies.
	MaxBodyBytes int64
	// DefaultMaxInFlight is used when an endpoint is created without
	// max_in_flight.
	DefaultMaxInFlight int
	// APIToken, if set, is required as a Bearer token on /v1 routes.
	APIToken string
}

// Deps are the API's collaborators. Store and Metrics are required.
type Deps struct {
	Store   Store
	Metrics *metrics.Metrics
	Clock   clock.Clock  // nil means clock.Real
	Logger  *slog.Logger // nil discards logs
	// OnWork, if set, is called when new deliveries become due (after an
	// ingest or a redelivery) so the dispatcher can pick them up without
	// waiting for its next poll.
	OnWork func()
}

// Server serves the API.
type Server struct {
	cfg     Config
	store   Store
	metrics *metrics.Metrics
	clock   clock.Clock
	log     *slog.Logger
	onWork  func()
}

// New returns a Server.
func New(cfg Config, deps Deps) *Server {
	s := &Server{
		cfg:     cfg,
		store:   deps.Store,
		metrics: deps.Metrics,
		clock:   deps.Clock,
		log:     deps.Logger,
		onWork:  deps.OnWork,
	}
	if s.clock == nil {
		s.clock = clock.Real{}
	}
	if s.log == nil {
		s.log = slog.New(slog.DiscardHandler)
	}
	if s.onWork == nil {
		s.onWork = func() {}
	}
	return s
}

// Handler returns the HTTP handler with all routes and middleware.
func (s *Server) Handler() http.Handler {
	v1 := http.NewServeMux()
	v1.HandleFunc("POST /v1/endpoints", s.createEndpoint)
	v1.HandleFunc("GET /v1/endpoints", s.listEndpoints)
	v1.HandleFunc("GET /v1/endpoints/{id}", s.getEndpoint)
	v1.HandleFunc("POST /v1/events", s.ingestEvent)
	v1.HandleFunc("GET /v1/events/{id}", s.getEvent)
	v1.HandleFunc("GET /v1/events/{id}/deliveries", s.listDeliveries)
	v1.HandleFunc("POST /v1/deliveries/{id}/redeliver", s.redeliver)

	mux := http.NewServeMux()
	mux.Handle("/v1/", s.requireToken(v1))
	mux.HandleFunc("GET /healthz", s.healthz)
	mux.Handle("GET /metrics", s.metrics.Handler())
	return s.logRequests(mux)
}
