// Package metrics exposes hookrelay's Prometheus metrics. Each Metrics value
// owns its own registry, so there is no global state and tests can create as
// many as they like.
package metrics

import (
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Attempt outcomes used as the "outcome" label.
const (
	OutcomeSuccess = "success"
	OutcomeRetry   = "retry"
	OutcomeDead    = "dead"
)

// Metrics holds the service's collectors.
type Metrics struct {
	reg             *prometheus.Registry
	eventsIngested  *prometheus.CounterVec
	attempts        *prometheus.CounterVec
	attemptDuration prometheus.Histogram
	inFlight        prometheus.Gauge
}

// New creates the collectors and registers them, together with the Go
// runtime and process collectors, on a fresh registry.
func New() *Metrics {
	m := &Metrics{
		reg: prometheus.NewRegistry(),
		eventsIngested: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hookrelay_events_ingested_total",
			Help: "Events accepted on POST /v1/events. replayed=\"true\" counts idempotent replays.",
		}, []string{"replayed"}),
		attempts: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "hookrelay_delivery_attempts_total",
			Help: "Delivery attempts by outcome (success, retry, dead).",
		}, []string{"outcome"}),
		attemptDuration: prometheus.NewHistogram(prometheus.HistogramOpts{
			Name:    "hookrelay_delivery_attempt_duration_seconds",
			Help:    "Duration of delivery HTTP requests, including failures.",
			Buckets: prometheus.ExponentialBuckets(0.005, 2, 12), // 5ms .. ~10s
		}),
		inFlight: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "hookrelay_deliveries_in_flight",
			Help: "Delivery requests currently in progress.",
		}),
	}
	m.reg.MustRegister(
		m.eventsIngested, m.attempts, m.attemptDuration, m.inFlight,
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return m
}

// Handler serves the metrics in the Prometheus text exposition format.
func (m *Metrics) Handler() http.Handler {
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{Registry: m.reg})
}

// EventIngested counts an accepted event.
func (m *Metrics) EventIngested(replayed bool) {
	m.eventsIngested.WithLabelValues(strconv.FormatBool(replayed)).Inc()
}

// AttemptFinished records the outcome and duration of a delivery attempt.
func (m *Metrics) AttemptFinished(outcome string, d time.Duration) {
	m.attempts.WithLabelValues(outcome).Inc()
	m.attemptDuration.Observe(d.Seconds())
}

// InFlightAdd adjusts the in-flight gauge by delta.
func (m *Metrics) InFlightAdd(delta float64) { m.inFlight.Add(delta) }
