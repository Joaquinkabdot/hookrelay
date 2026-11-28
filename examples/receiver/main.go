// Command receiver is a minimal webhook subscriber that verifies hookrelay
// signatures. It is used by docker-compose.yml as a demo endpoint.
//
//	WEBHOOK_SECRET=whsec_... go run ./examples/receiver
//
// Set FAIL_RATE (0..1) to make it randomly answer 503 so you can watch
// retries and backoff happen.
package main

import (
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"time"

	"github.com/Joaquinkabdot/hookrelay/pkg/signature"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))
	secret := os.Getenv("WEBHOOK_SECRET")
	if secret == "" {
		log.Error("WEBHOOK_SECRET is required")
		os.Exit(1)
	}
	failRate, _ := strconv.ParseFloat(os.Getenv("FAIL_RATE"), 64)
	addr := os.Getenv("ADDR")
	if addr == "" {
		addr = ":9000"
	}

	verifier := signature.Verifier{Secrets: [][]byte{[]byte(secret)}}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /webhooks", func(w http.ResponseWriter, r *http.Request) {
		body, err := verifier.VerifyRequest(r, 1<<20)
		if err != nil {
			log.Warn("rejected request", "err", err)
			http.Error(w, "invalid signature", http.StatusUnauthorized)
			return
		}
		if rand.Float64() < failRate {
			log.Info("simulating failure", "event_id", r.Header.Get("Hookrelay-Event-Id"), "attempt", r.Header.Get("Hookrelay-Attempt"))
			http.Error(w, "try again later", http.StatusServiceUnavailable)
			return
		}
		log.Info("received", "event_id", r.Header.Get("Hookrelay-Event-Id"),
			"type", r.Header.Get("Hookrelay-Event-Type"), "attempt", r.Header.Get("Hookrelay-Attempt"), "body", string(body))
		w.WriteHeader(http.StatusNoContent)
	})

	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	log.Info("receiver listening", "addr", addr)
	if err := srv.ListenAndServe(); err != nil {
		log.Error("server stopped", "err", err)
		os.Exit(1)
	}
}
