package api

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/Joaquinkabdot/hookrelay/internal/id"
	"github.com/Joaquinkabdot/hookrelay/internal/webhook"
)

const (
	maxIdempotencyKeyLen = 255
	maxEventTypes        = 64
	maxMaxInFlight       = 1000
	minSecretLen         = 16
)

type endpointJSON struct {
	ID          string    `json:"id"`
	URL         string    `json:"url"`
	Secret      string    `json:"secret,omitempty"`
	EventTypes  []string  `json:"event_types"`
	MaxInFlight int       `json:"max_in_flight"`
	CreatedAt   time.Time `json:"created_at"`
}

func toEndpointJSON(ep webhook.Endpoint, withSecret bool) endpointJSON {
	out := endpointJSON{
		ID: ep.ID, URL: ep.URL, EventTypes: ep.EventTypes, MaxInFlight: ep.MaxInFlight, CreatedAt: ep.CreatedAt,
	}
	if out.EventTypes == nil {
		out.EventTypes = []string{}
	}
	if withSecret {
		out.Secret = ep.Secret
	}
	return out
}

type eventJSON struct {
	ID             string          `json:"id"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	IdempotencyKey string          `json:"idempotency_key,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	Deliveries     *int            `json:"deliveries,omitempty"`
}

func toEventJSON(ev webhook.Event) eventJSON {
	return eventJSON{ID: ev.ID, Type: ev.Type, Payload: ev.Payload, IdempotencyKey: ev.IdempotencyKey, CreatedAt: ev.CreatedAt}
}

type attemptJSON struct {
	Number     int       `json:"number"`
	StartedAt  time.Time `json:"started_at"`
	DurationMS float64   `json:"duration_ms"`
	StatusCode int       `json:"status_code,omitempty"`
	Error      string    `json:"error,omitempty"`
}

type deliveryJSON struct {
	ID            string         `json:"id"`
	EventID       string         `json:"event_id"`
	EndpointID    string         `json:"endpoint_id"`
	Status        webhook.Status `json:"status"`
	Attempts      int            `json:"attempts"`
	NextAttemptAt *time.Time     `json:"next_attempt_at,omitempty"`
	LastError     string         `json:"last_error,omitempty"`
	CreatedAt     time.Time      `json:"created_at"`
	UpdatedAt     time.Time      `json:"updated_at"`
	AttemptLog    []attemptJSON  `json:"attempt_log,omitempty"`
}

func toDeliveryJSON(d webhook.Delivery, attempts []webhook.Attempt) deliveryJSON {
	out := deliveryJSON{
		ID: d.ID, EventID: d.EventID, EndpointID: d.EndpointID, Status: d.Status, Attempts: d.Attempts,
		LastError: d.LastError, CreatedAt: d.CreatedAt, UpdatedAt: d.UpdatedAt,
	}
	if d.Status == webhook.StatusPending {
		next := d.NextAttemptAt
		out.NextAttemptAt = &next
	}
	for _, a := range attempts {
		out.AttemptLog = append(out.AttemptLog, attemptJSON{
			Number: a.Number, StartedAt: a.StartedAt, DurationMS: float64(a.Duration.Microseconds()) / 1000,
			StatusCode: a.StatusCode, Error: a.Error,
		})
	}
	return out
}

func (s *Server) createEndpoint(w http.ResponseWriter, r *http.Request) {
	var req struct {
		URL         string   `json:"url"`
		Secret      string   `json:"secret"`
		EventTypes  []string `json:"event_types"`
		MaxInFlight *int     `json:"max_in_flight"`
	}
	if !s.decode(w, r, &req) {
		return
	}
	if err := validateURL(req.URL); err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	if len(req.EventTypes) > maxEventTypes {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("at most %d event_types are allowed", maxEventTypes))
		return
	}
	for _, p := range req.EventTypes {
		if !webhook.ValidPattern(p) {
			writeError(w, http.StatusBadRequest, fmt.Sprintf("invalid event type pattern %q", p))
			return
		}
	}
	maxInFlight := s.cfg.DefaultMaxInFlight
	if req.MaxInFlight != nil {
		maxInFlight = *req.MaxInFlight
	}
	if maxInFlight < 1 || maxInFlight > maxMaxInFlight {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("max_in_flight must be between 1 and %d", maxMaxInFlight))
		return
	}
	secret := req.Secret
	switch {
	case secret == "":
		secret = "whsec_" + rand.Text()
	case len(secret) < minSecretLen:
		writeError(w, http.StatusBadRequest, fmt.Sprintf("secret must be at least %d characters", minSecretLen))
		return
	}

	ep := webhook.Endpoint{
		ID:          id.New("ep"),
		URL:         req.URL,
		Secret:      secret,
		EventTypes:  req.EventTypes,
		MaxInFlight: maxInFlight,
		CreatedAt:   s.now(),
	}
	if err := s.store.CreateEndpoint(r.Context(), ep); err != nil {
		s.internalError(w, r, err)
		return
	}
	w.Header().Set("Location", "/v1/endpoints/"+ep.ID)
	// The secret is returned only once, at creation.
	writeJSON(w, http.StatusCreated, toEndpointJSON(ep, true))
}

func validateURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return errors.New("url must be an absolute http or https URL")
	}
	if u.User != nil {
		return errors.New("url must not contain credentials")
	}
	return nil
}

func (s *Server) listEndpoints(w http.ResponseWriter, r *http.Request) {
	eps, err := s.store.ListEndpoints(r.Context())
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	out := make([]endpointJSON, 0, len(eps))
	for _, ep := range eps {
		out = append(out, toEndpointJSON(ep, false))
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": out})
}

func (s *Server) getEndpoint(w http.ResponseWriter, r *http.Request) {
	ep, err := s.store.GetEndpoint(r.Context(), r.PathValue("id"))
	if err != nil {
		s.storeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toEndpointJSON(ep, false))
}

func (s *Server) ingestEvent(w http.ResponseWriter, r *http.Request) {
	key := r.Header.Get("Idempotency-Key")
	if len(key) > maxIdempotencyKeyLen {
		writeError(w, http.StatusBadRequest, fmt.Sprintf("Idempotency-Key must be at most %d bytes", maxIdempotencyKeyLen))
		return
	}
	var req struct {
		Type    string          `json:"type"`
		Payload json.RawMessage `json:"payload"`
	}
	if !s.decode(w, r, &req) {
		return
	}
	if !webhook.ValidEventType(req.Type) {
		writeError(w, http.StatusBadRequest, "type must be dot-separated segments of letters, digits, '_' or '-' (max 128 bytes)")
		return
	}
	if len(req.Payload) == 0 {
		writeError(w, http.StatusBadRequest, "payload is required")
		return
	}
	var payload bytes.Buffer
	if err := json.Compact(&payload, req.Payload); err != nil {
		writeError(w, http.StatusBadRequest, "payload must be valid JSON")
		return
	}

	ev := webhook.Event{
		ID:             id.New("evt"),
		Type:           req.Type,
		Payload:        payload.Bytes(),
		IdempotencyKey: key,
		Fingerprint:    fingerprint(req.Type, payload.Bytes()),
		CreatedAt:      s.now(),
	}
	res, err := s.store.IngestEvent(r.Context(), ev)
	if errors.Is(err, webhook.ErrIdempotencyConflict) {
		writeError(w, http.StatusUnprocessableEntity, "Idempotency-Key was already used with a different request")
		return
	}
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	s.metrics.EventIngested(res.Replayed)

	out := toEventJSON(res.Event)
	out.Deliveries = &res.Deliveries
	w.Header().Set("Location", "/v1/events/"+res.Event.ID)
	if res.Replayed {
		w.Header().Set("Idempotent-Replayed", "true")
		writeJSON(w, http.StatusOK, out)
		return
	}
	if res.Deliveries > 0 {
		s.onWork()
	}
	writeJSON(w, http.StatusAccepted, out)
}

// fingerprint identifies an ingest request's content (type and compacted
// payload) so a reused idempotency key with a different body is detected.
func fingerprint(eventType string, payload []byte) string {
	h := sha256.New()
	h.Write([]byte(eventType))
	h.Write([]byte{0})
	h.Write(payload)
	return hex.EncodeToString(h.Sum(nil))
}

func (s *Server) getEvent(w http.ResponseWriter, r *http.Request) {
	ev, err := s.store.GetEvent(r.Context(), r.PathValue("id"))
	if err != nil {
		s.storeError(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, toEventJSON(ev))
}

func (s *Server) listDeliveries(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	eventID := r.PathValue("id")
	if _, err := s.store.GetEvent(ctx, eventID); err != nil {
		s.storeError(w, r, err)
		return
	}
	deliveries, err := s.store.ListDeliveries(ctx, eventID)
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	attempts, err := s.store.ListAttempts(ctx, eventID)
	if err != nil {
		s.internalError(w, r, err)
		return
	}
	byDelivery := make(map[string][]webhook.Attempt, len(deliveries))
	for _, a := range attempts {
		byDelivery[a.DeliveryID] = append(byDelivery[a.DeliveryID], a)
	}
	out := make([]deliveryJSON, 0, len(deliveries))
	for _, d := range deliveries {
		out = append(out, toDeliveryJSON(d, byDelivery[d.ID]))
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": out})
}

func (s *Server) redeliver(w http.ResponseWriter, r *http.Request) {
	d, err := s.store.Redeliver(r.Context(), r.PathValue("id"), s.now())
	if errors.Is(err, webhook.ErrInvalidState) {
		writeError(w, http.StatusConflict, "delivery is still pending; only succeeded or dead deliveries can be redelivered")
		return
	}
	if err != nil {
		s.storeError(w, r, err)
		return
	}
	s.onWork()
	writeJSON(w, http.StatusAccepted, toDeliveryJSON(d, nil))
}

func (s *Server) healthz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.store.Ping(ctx); err != nil {
		s.log.ErrorContext(ctx, "health check failed", "err", err)
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "unavailable"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

// now returns the current time truncated to the store's millisecond
// precision, so responses match what is later read back.
func (s *Server) now() time.Time { return s.clock.Now().UTC().Truncate(time.Millisecond) }
