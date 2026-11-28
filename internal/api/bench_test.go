package api_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/Joaquinkabdot/hookrelay/internal/api"
	"github.com/Joaquinkabdot/hookrelay/internal/metrics"
	"github.com/Joaquinkabdot/hookrelay/internal/store/memory"
	"github.com/Joaquinkabdot/hookrelay/internal/store/sqlite"
)

// BenchmarkIngest measures POST /v1/events end to end through the handler
// (decode, validate, fingerprint, store, fan-out to 2 of 3 endpoints),
// without network I/O.
func BenchmarkIngest(b *testing.B) {
	stores := map[string]func(b *testing.B) api.Store{
		"memory": func(*testing.B) api.Store { return memory.New() },
		"sqlite": func(b *testing.B) api.Store {
			s, err := sqlite.Open(context.Background(), filepath.Join(b.TempDir(), "bench.db"))
			if err != nil {
				b.Fatal(err)
			}
			b.Cleanup(func() { _ = s.Close() })
			return s
		},
	}
	for _, name := range []string{"memory", "sqlite"} {
		b.Run(name, func(b *testing.B) {
			h := api.New(api.Config{MaxBodyBytes: 1 << 20, DefaultMaxInFlight: 4},
				api.Deps{Store: stores[name](b), Metrics: metrics.New()}).Handler()
			for _, ep := range []string{`["invoice.*"]`, `[]`, `["user.*"]`} {
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/v1/endpoints",
					strings.NewReader(`{"url":"https://example.com/hook","event_types":`+ep+`}`)))
				if rec.Code != http.StatusCreated {
					b.Fatalf("create endpoint: %d %s", rec.Code, rec.Body)
				}
			}
			body := `{"type":"invoice.paid","payload":{"id":"in_123","amount":4200,"currency":"eur","customer":"cus_9"}}`
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				req := httptest.NewRequest(http.MethodPost, "/v1/events", strings.NewReader(body))
				req.Header.Set("Idempotency-Key", strconv.Itoa(i))
				i++
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				if rec.Code != http.StatusAccepted {
					b.Fatalf("ingest: %d %s", rec.Code, rec.Body)
				}
			}
		})
	}
}
