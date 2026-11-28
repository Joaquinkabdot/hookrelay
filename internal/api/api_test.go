package api_test

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Joaquinkabdot/hookrelay/internal/api"
	"github.com/Joaquinkabdot/hookrelay/internal/clock"
	"github.com/Joaquinkabdot/hookrelay/internal/id"
	"github.com/Joaquinkabdot/hookrelay/internal/metrics"
	"github.com/Joaquinkabdot/hookrelay/internal/store/memory"
	"github.com/Joaquinkabdot/hookrelay/internal/webhook"
)

var t0 = time.Date(2026, 5, 6, 7, 8, 9, 0, time.UTC)

type harness struct {
	handler  http.Handler
	store    *memory.Store
	notified int
}

func newHarness(t *testing.T, cfg api.Config) *harness {
	t.Helper()
	if cfg.MaxBodyBytes == 0 {
		cfg.MaxBodyBytes = 1 << 20
	}
	if cfg.DefaultMaxInFlight == 0 {
		cfg.DefaultMaxInFlight = 4
	}
	h := &harness{store: memory.New()}
	h.handler = api.New(cfg, api.Deps{
		Store:   h.store,
		Metrics: metrics.New(),
		Clock:   clock.NewFake(t0),
		OnWork:  func() { h.notified++ },
	}).Handler()
	return h
}

type response struct {
	code   int
	header http.Header
	body   string
}

func (r response) decode(t *testing.T, v any) {
	t.Helper()
	if err := json.Unmarshal([]byte(r.body), v); err != nil {
		t.Fatalf("decode %q: %v", r.body, err)
	}
}

func (h *harness) do(t *testing.T, method, path, body string, headers ...string) response {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	rec := httptest.NewRecorder()
	h.handler.ServeHTTP(rec, req)
	b, _ := io.ReadAll(rec.Body)
	return response{code: rec.Code, header: rec.Header(), body: string(b)}
}

func TestCreateEndpointValidation(t *testing.T) {
	tests := []struct {
		name string
		body string
		want int
	}{
		{"minimal", `{"url":"https://example.com/hook"}`, http.StatusCreated},
		{"full", `{"url":"http://localhost:9000/x","secret":"a-sufficiently-long-secret","event_types":["invoice.*","user.created"],"max_in_flight":10}`, http.StatusCreated},
		{"missing url", `{}`, http.StatusBadRequest},
		{"relative url", `{"url":"/hook"}`, http.StatusBadRequest},
		{"ftp url", `{"url":"ftp://example.com"}`, http.StatusBadRequest},
		{"credentials in url", `{"url":"https://user:pass@example.com"}`, http.StatusBadRequest},
		{"short secret", `{"url":"https://example.com","secret":"short"}`, http.StatusBadRequest},
		{"bad pattern", `{"url":"https://example.com","event_types":["invoice.*.paid"]}`, http.StatusBadRequest},
		{"zero max_in_flight", `{"url":"https://example.com","max_in_flight":0}`, http.StatusBadRequest},
		{"unknown field", `{"url":"https://example.com","retries":3}`, http.StatusBadRequest},
		{"not json", `url=https://example.com`, http.StatusBadRequest},
		{"trailing data", `{"url":"https://example.com"} {}`, http.StatusBadRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, api.Config{})
			if res := h.do(t, "POST", "/v1/endpoints", tt.body); res.code != tt.want {
				t.Fatalf("status = %d, want %d (body %s)", res.code, tt.want, res.body)
			}
		})
	}
}

func TestEndpointSecretShownOnlyOnCreate(t *testing.T) {
	h := newHarness(t, api.Config{})
	res := h.do(t, "POST", "/v1/endpoints", `{"url":"https://example.com/hook","event_types":["invoice.*"]}`)
	var created struct {
		ID          string   `json:"id"`
		Secret      string   `json:"secret"`
		EventTypes  []string `json:"event_types"`
		MaxInFlight int      `json:"max_in_flight"`
	}
	res.decode(t, &created)
	if !strings.HasPrefix(created.Secret, "whsec_") || created.MaxInFlight != 4 || len(created.EventTypes) != 1 {
		t.Fatalf("created = %+v", created)
	}
	if loc := res.header.Get("Location"); loc != "/v1/endpoints/"+created.ID {
		t.Errorf("Location = %q", loc)
	}

	for _, path := range []string{"/v1/endpoints", "/v1/endpoints/" + created.ID} {
		res := h.do(t, "GET", path, "")
		if res.code != http.StatusOK || strings.Contains(res.body, "whsec_") || !strings.Contains(res.body, created.ID) {
			t.Errorf("GET %s = %d %s; want 200 without secret", path, res.code, res.body)
		}
	}
	if res := h.do(t, "GET", "/v1/endpoints/ep_missing", ""); res.code != http.StatusNotFound {
		t.Errorf("missing endpoint: status %d", res.code)
	}
}

type ingestResponse struct {
	ID         string          `json:"id"`
	Type       string          `json:"type"`
	Payload    json.RawMessage `json:"payload"`
	Deliveries int             `json:"deliveries"`
}

func TestIngestIdempotency(t *testing.T) {
	h := newHarness(t, api.Config{})
	h.do(t, "POST", "/v1/endpoints", `{"url":"https://example.com/hook"}`)
	body := `{"type":"invoice.paid","payload":{"amount": 4200}}`

	first := h.do(t, "POST", "/v1/events", body, "Idempotency-Key", "order-42")
	if first.code != http.StatusAccepted {
		t.Fatalf("first ingest: %d %s", first.code, first.body)
	}
	var ev ingestResponse
	first.decode(t, &ev)
	if ev.Deliveries != 1 || string(ev.Payload) != `{"amount":4200}` || h.notified != 1 {
		t.Fatalf("first ingest = %+v (notified %d)", ev, h.notified)
	}

	// Same key, same content (whitespace differences are irrelevant).
	replay := h.do(t, "POST", "/v1/events", `{"payload":{"amount":4200},"type":"invoice.paid"}`, "Idempotency-Key", "order-42")
	var again ingestResponse
	replay.decode(t, &again)
	if replay.code != http.StatusOK || replay.header.Get("Idempotent-Replayed") != "true" || again.ID != ev.ID {
		t.Fatalf("replay = %d %s %+v; want 200 replay of %s", replay.code, replay.header, again, ev.ID)
	}
	if h.notified != 1 {
		t.Errorf("replay notified the dispatcher")
	}

	conflict := h.do(t, "POST", "/v1/events", `{"type":"invoice.paid","payload":{"amount":1}}`, "Idempotency-Key", "order-42")
	if conflict.code != http.StatusUnprocessableEntity {
		t.Fatalf("conflicting reuse = %d, want 422", conflict.code)
	}

	other := h.do(t, "POST", "/v1/events", body)
	var fresh ingestResponse
	other.decode(t, &fresh)
	if other.code != http.StatusAccepted || fresh.ID == ev.ID {
		t.Fatalf("ingest without key = %d %+v; want a new event", other.code, fresh)
	}
}

func TestIngestValidation(t *testing.T) {
	tests := []struct {
		name    string
		body    string
		headers []string
		want    int
	}{
		{"ok", `{"type":"a.b","payload":[1,2]}`, nil, http.StatusAccepted},
		{"scalar payload", `{"type":"a.b","payload":"text"}`, nil, http.StatusAccepted},
		{"missing type", `{"payload":{}}`, nil, http.StatusBadRequest},
		{"bad type", `{"type":"a..b","payload":{}}`, nil, http.StatusBadRequest},
		{"missing payload", `{"type":"a.b"}`, nil, http.StatusBadRequest},
		{"invalid json", `{"type":"a.b","payload":{}`, nil, http.StatusBadRequest},
		{"too large", `{"type":"a.b","payload":"` + strings.Repeat("x", 300) + `"}`, nil, http.StatusRequestEntityTooLarge},
		{"long idempotency key", `{"type":"a.b","payload":{}}`, []string{"Idempotency-Key", strings.Repeat("k", 256)}, http.StatusBadRequest},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h := newHarness(t, api.Config{MaxBodyBytes: 256})
			if res := h.do(t, "POST", "/v1/events", tt.body, tt.headers...); res.code != tt.want {
				t.Fatalf("status = %d, want %d (body %s)", res.code, tt.want, res.body)
			}
		})
	}
}

func TestDeliveriesAndRedeliver(t *testing.T) {
	h := newHarness(t, api.Config{})
	h.do(t, "POST", "/v1/endpoints", `{"url":"https://example.com/a","event_types":["invoice.*"]}`)
	h.do(t, "POST", "/v1/endpoints", `{"url":"https://example.com/b","event_types":["user.*"]}`)
	var ev ingestResponse
	h.do(t, "POST", "/v1/events", `{"type":"invoice.paid","payload":{}}`).decode(t, &ev)

	if res := h.do(t, "GET", "/v1/events/"+ev.ID, ""); res.code != http.StatusOK || !strings.Contains(res.body, `"invoice.paid"`) {
		t.Fatalf("GET event = %d %s", res.code, res.body)
	}
	type deliveriesResponse struct {
		Data []struct {
			ID            string     `json:"id"`
			Status        string     `json:"status"`
			NextAttemptAt *time.Time `json:"next_attempt_at"`
			AttemptLog    []struct {
				Number     int    `json:"number"`
				StatusCode int    `json:"status_code"`
				Error      string `json:"error"`
			} `json:"attempt_log"`
		} `json:"data"`
	}
	var list deliveriesResponse
	h.do(t, "GET", "/v1/events/"+ev.ID+"/deliveries", "").decode(t, &list)
	if len(list.Data) != 1 || list.Data[0].Status != "pending" || list.Data[0].NextAttemptAt == nil {
		t.Fatalf("deliveries = %+v, want one pending delivery (filter excludes user.*)", list)
	}
	dlvID := list.Data[0].ID

	if res := h.do(t, "POST", "/v1/deliveries/"+dlvID+"/redeliver", ""); res.code != http.StatusConflict {
		t.Fatalf("redeliver pending = %d, want 409", res.code)
	}

	// Simulate the dispatcher dead-lettering the delivery.
	ctx := context.Background()
	tasks, err := h.store.LeaseDue(ctx, webhook.LeaseRequest{Now: t0, Duration: time.Minute, Limit: 1})
	if err != nil || len(tasks) != 1 {
		t.Fatalf("LeaseDue = %v, %v", tasks, err)
	}
	if err := h.store.Complete(ctx, webhook.Completion{
		DeliveryID: dlvID, LeaseToken: tasks[0].LeaseToken, Status: webhook.StatusDead, Now: t0,
		Attempt: webhook.Attempt{ID: id.New("att"), StartedAt: t0, StatusCode: 500, Error: "unexpected status 500"},
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	list = deliveriesResponse{}
	h.do(t, "GET", "/v1/events/"+ev.ID+"/deliveries", "").decode(t, &list)
	d := list.Data[0]
	if d.Status != "dead" || d.NextAttemptAt != nil || len(d.AttemptLog) != 1 || d.AttemptLog[0].StatusCode != http.StatusInternalServerError {
		t.Fatalf("dead delivery = %+v", d)
	}

	before := h.notified
	res := h.do(t, "POST", "/v1/deliveries/"+dlvID+"/redeliver", "")
	if res.code != http.StatusAccepted || !strings.Contains(res.body, `"status":"pending"`) || h.notified != before+1 {
		t.Fatalf("redeliver dead = %d %s", res.code, res.body)
	}

	for _, path := range []string{"/v1/events/evt_missing", "/v1/events/evt_missing/deliveries"} {
		if res := h.do(t, "GET", path, ""); res.code != http.StatusNotFound {
			t.Errorf("GET %s = %d, want 404", path, res.code)
		}
	}
	if res := h.do(t, "POST", "/v1/deliveries/dlv_missing/redeliver", ""); res.code != http.StatusNotFound {
		t.Errorf("redeliver missing = %d, want 404", res.code)
	}
}

func TestAPIToken(t *testing.T) {
	h := newHarness(t, api.Config{APIToken: "s3cret-token"})
	tests := []struct {
		name, path, auth string
		want             int
	}{
		{"no token", "/v1/endpoints", "", http.StatusUnauthorized},
		{"wrong token", "/v1/endpoints", "Bearer nope", http.StatusUnauthorized},
		{"right token", "/v1/endpoints", "Bearer s3cret-token", http.StatusOK},
		{"healthz is public", "/healthz", "", http.StatusOK},
		{"metrics is public", "/metrics", "", http.StatusOK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if res := h.do(t, "GET", tt.path, "", "Authorization", tt.auth); res.code != tt.want {
				t.Fatalf("status = %d, want %d", res.code, tt.want)
			}
		})
	}
}

func TestHealthAndMetrics(t *testing.T) {
	h := newHarness(t, api.Config{})
	if res := h.do(t, "GET", "/healthz", ""); res.code != http.StatusOK || !strings.Contains(res.body, `"ok"`) {
		t.Fatalf("healthz = %d %s", res.code, res.body)
	}
	h.do(t, "POST", "/v1/events", `{"type":"a.b","payload":{}}`, "Idempotency-Key", "k")
	h.do(t, "POST", "/v1/events", `{"type":"a.b","payload":{}}`, "Idempotency-Key", "k")
	res := h.do(t, "GET", "/metrics", "")
	for _, want := range []string{
		`hookrelay_events_ingested_total{replayed="false"} 1`,
		`hookrelay_events_ingested_total{replayed="true"} 1`,
		"go_goroutines",
	} {
		if !strings.Contains(res.body, want) {
			t.Errorf("metrics output lacks %q", want)
		}
	}
	if res := h.do(t, "DELETE", "/v1/endpoints", ""); res.code != http.StatusMethodNotAllowed {
		t.Errorf("DELETE /v1/endpoints = %d, want 405", res.code)
	}
}
