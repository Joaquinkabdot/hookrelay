package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Joaquinkabdot/hookrelay/pkg/signature"
)

// syncBuffer is a goroutine-safe log sink.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

func freeAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

// TestEndToEnd boots the real binary wiring with SQLite, registers a
// subscriber, ingests an event and waits for a verified delivery.
func TestEndToEnd(t *testing.T) {
	const secret = "whsec_end_to_end_secret"
	received := make(chan []byte, 1)
	subscriber := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := signature.Verifier{Secrets: [][]byte{[]byte(secret)}}.VerifyRequest(r, 1<<20)
		if err != nil {
			http.Error(w, err.Error(), http.StatusUnauthorized)
			return
		}
		received <- body
	}))
	defer subscriber.Close()

	addr := freeAddr(t)
	env := map[string]string{
		"HOOKRELAY_ADDR":          addr,
		"HOOKRELAY_DB":            t.TempDir() + "/e2e.db",
		"HOOKRELAY_POLL_INTERVAL": "50ms",
		"HOOKRELAY_API_TOKEN":     "e2e-token",
	}
	ctx, cancel := context.WithCancel(context.Background())
	logs := &syncBuffer{}
	done := make(chan error, 1)
	go func() { done <- run(ctx, nil, func(k string) string { return env[k] }, logs, io.Discard) }()

	base := "http://" + addr
	call := func(method, path, body string) *http.Response {
		t.Helper()
		req, _ := http.NewRequest(method, base+path, strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer e2e-token")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		return resp
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := http.Get(base + "/healthz")
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("server did not become healthy: %v\n%s", err, logs)
		}
		time.Sleep(20 * time.Millisecond)
	}

	resp := call("POST", "/v1/endpoints", fmt.Sprintf(`{"url":%q,"secret":%q}`, subscriber.URL, secret))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		t.Fatalf("create endpoint: %d", resp.StatusCode)
	}
	resp = call("POST", "/v1/events", `{"type":"invoice.paid","payload":{"amount":4200}}`)
	var ev struct {
		ID string `json:"id"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&ev)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("ingest: %d", resp.StatusCode)
	}

	select {
	case body := <-received:
		if !strings.Contains(string(body), ev.ID) || !strings.Contains(string(body), `"amount":4200`) {
			t.Fatalf("unexpected body %s", body)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("delivery not received\n%s", logs)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("run did not shut down")
	}
	if !strings.Contains(logs.String(), `"msg":"delivered"`) {
		t.Errorf("expected a delivered log line, got:\n%s", logs)
	}
}

func TestRunRejectsInvalidConfig(t *testing.T) {
	err := run(context.Background(), []string{"-workers=0"}, func(string) string { return "" }, io.Discard, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "workers") {
		t.Fatalf("err = %v", err)
	}
}
