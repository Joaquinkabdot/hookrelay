# hookrelay

[![CI](https://github.com/Joaquinkabdot/hookrelay/actions/workflows/ci.yml/badge.svg)](https://github.com/Joaquinkabdot/hookrelay/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/Joaquinkabdot/hookrelay/pkg/signature.svg)](https://pkg.go.dev/github.com/Joaquinkabdot/hookrelay/pkg/signature)

A small, fast webhook delivery service written in Go. Producers POST events to hookrelay, which stores them durably and delivers them to subscriber endpoints. Each request is HMAC-signed. Failures are retried with exponential backoff and jitter, every endpoint has its own concurrency limit, and anything that keeps failing ends up in a dead-letter state where it can be redelivered by hand.

It is a single static binary with SQLite storage and no CGO, built on the standard library's `net/http`, `log/slog` and `database/sql`.

## Why

Sending webhooks well is harder than calling `http.Post` in a goroutine. A real system has to deal with:

- **Subscribers that are down.** Deliveries have to survive restarts and be retried without hammering a service that is trying to recover.
- **Producers that retry.** Producers time out and send the same event again, and they should not cause duplicates.
- **Slow subscribers.** One slow endpoint must not starve the others or open hundreds of connections.
- **Forged or replayed requests.** Subscribers need a cheap way to check that a request really came from you and is recent.

hookrelay handles all of these in roughly 2,600 lines of plain Go, not counting tests.

## Features

- **Durable ingest**: `POST /v1/events` stores the event and fans it out to matching endpoints in one SQLite transaction before it answers `202`.
- **Idempotency keys**: if a producer resends with the same `Idempotency-Key`, it gets the original event back (`200`, `Idempotent-Replayed: true`). Reusing a key with a different body is rejected with `422`.
- **Event-type filters**: an endpoint can subscribe to `invoice.paid`, to `invoice.*` or to everything.
- **Signed requests**: a `Hookrelay-Signature: t=<unix>,v1=<hex hmac>` header in the Stripe style. Because the timestamp is part of the MAC, old requests can be rejected as replays. A standalone, stdlib-only verifier lives in [`pkg/signature`](pkg/signature).
- **Retries**: capped exponential backoff with equal jitter. Any non-2xx response, timeout, connection error or redirect counts as a failed attempt.
- **Dead-letter and redelivery**: after `max-attempts` consecutive failures a delivery becomes `dead`. `POST /v1/deliveries/{id}/redeliver` gives it a fresh retry budget and keeps the attempt history.
- **Per-endpoint concurrency limits** (`max_in_flight`), on top of a global worker pool.
- **Leasing**: a worker leases a delivery before sending it, so two workers or replicas never send the same attempt at once. If a worker crashes, its lease expires and the delivery is retried.
- **Observability**: JSON structured logs, Prometheus `/metrics` and a `/healthz` endpoint that pings the store.
- **Graceful shutdown**: on SIGTERM the service stops accepting requests and lets in-flight deliveries finish and be recorded.
- **Ops**: configured through flags or `HOOKRELAY_*` environment variables, with a distroless non-root Docker image and a docker-compose demo.

## Architecture

```mermaid
flowchart LR
    P[Producer] -- "POST /v1/events<br/>Idempotency-Key" --> API

    subgraph hookrelay
        API[HTTP API<br/>net/http + slog] -- "1 tx: event + deliveries" --> DB[(SQLite<br/>WAL)]
        API -. notify .-> D
        D[Dispatcher] -- "lease due deliveries<br/>(UPDATE … WHERE id IN (SELECT … LIMIT n))" --> DB
        D --> W[Worker pool<br/>global limit + per-endpoint max_in_flight]
        W -- "record attempt<br/>(guarded by lease token)" --> DB
    end

    W -- "POST + Hookrelay-Signature" --> S1[Subscriber A]
    W -- "POST + Hookrelay-Signature" --> S2[Subscriber B]

    W -- "non-2xx / timeout / error" --> R{attempts < max?}
    R -- yes --> B["next_attempt_at = now + backoff(n)"] --> DB
    R -- no --> DLQ[status = dead] --> DB
    O[Operator] -- "POST /v1/deliveries/{id}/redeliver" --> API
```

A delivery goes through these states:

```mermaid
stateDiagram-v2
    [*] --> pending: event ingested
    pending --> pending: attempt failed, retry scheduled
    pending --> succeeded: 2xx
    pending --> dead: failed max-attempts times
    succeeded --> pending: redeliver
    dead --> pending: redeliver
```

### Packages

| Package | Responsibility |
|---|---|
| `cmd/hookrelay` | Wiring, signal handling and graceful shutdown |
| `internal/api` | HTTP handlers and validation, idempotency fingerprinting, bearer-token auth, request logging |
| `internal/dispatcher` | Leasing, the bounded worker pool, per-endpoint limits, signing, retry and dead-letter decisions |
| `internal/store/sqlite` | Durable store with embedded, versioned SQL migrations |
| `internal/store/memory` | In-memory store used in tests |
| `internal/store/storetest` | Contract test suite that **both** stores must pass |
| `internal/backoff`, `internal/clock` | Pure backoff math, plus a clock interface so retry timing can be tested without sleeping |
| `internal/webhook` | Domain types, event-type matching, sentinel errors |
| `internal/metrics` | Prometheus collectors on a private registry (no global state) |
| `pkg/signature` | Public package that subscribers import to verify requests |

Each consumer defines the interface it needs (`api.Store`, `dispatcher.Store`). `main` combines them into a single interface and satisfies it with either backend.

## Delivery semantics

- **At-least-once.** A delivery is marked succeeded only after the subscriber answers 2xx and the result is committed. If the process dies between those two steps, the lease expires and the request is sent again. Subscribers should **deduplicate on `Hookrelay-Event-Id`**, which never changes across retries and redeliveries.
- **No ordering guarantee.** Retries, jitter and parallel workers mean event B can arrive before event A. Use the `created_at` field in the payload if order matters.
- **Idempotent ingest.** The key is stored together with a SHA-256 fingerprint of `type` and the compacted JSON `payload`. Formatting differences don't count as changes, so `{"a": 1}` and `{"a":1}` are the same request.
- **Fan-out at ingest time.** The set of endpoints that receive an event is fixed when the event is ingested. Endpoints created later don't receive older events.
- **Retry schedule.** Attempt `n` fails, then hookrelay waits a random duration in `[d/2, d)`, where `d = min(backoff-base · 2^(n-1), backoff-max)`. With the defaults (base 10s, max 6h, 12 attempts) a delivery is retried 11 times over roughly 2.8 to 5.7 hours before it is dead-lettered.

## Signature scheme

Every delivery is a JSON `POST` with these headers:

```
Content-Type: application/json
Hookrelay-Event-Id: evt_…            # stable across retries: use it to deduplicate
Hookrelay-Event-Type: invoice.paid
Hookrelay-Delivery-Id: dlv_…
Hookrelay-Attempt: 1
Hookrelay-Signature: t=1732780800,v1=c981719103d17ccb82ce8adf68fc7876b3d1acabefd348fce8b018ce55392747
```

The body looks like this:

```json
{"id":"evt_…","type":"invoice.paid","created_at":"2026-11-28T10:00:00Z","data":{"amount":4200}}
```

`v1` is `hex(HMAC-SHA256(secret, "<t>.<raw body>"))`. To verify a request:

1. Parse `t` and every `v1` from the header. Several `v1` entries can appear during secret rotation.
2. Reject the request if `|now - t|` is more than your tolerance (5 minutes by default). This blocks replays.
3. Compute the HMAC over the **raw** body bytes and compare it in constant time.

In Go:

```go
import "github.com/Joaquinkabdot/hookrelay/pkg/signature"

v := signature.Verifier{Secrets: [][]byte{[]byte(os.Getenv("WEBHOOK_SECRET"))}}

mux.HandleFunc("POST /webhooks", func(w http.ResponseWriter, r *http.Request) {
    body, err := v.VerifyRequest(r, 1<<20) // reads and verifies the raw body
    if err != nil {
        http.Error(w, "invalid signature", http.StatusUnauthorized)
        return
    }
    // body is authentic: decode it, dedupe on Hookrelay-Event-Id, return 2xx quickly.
})
```

Other languages only need an HMAC-SHA256 function. You can check a header from the shell:

```sh
printf '%s.%s' "$t" "$raw_body" | openssl dgst -sha256 -hmac "$WEBHOOK_SECRET"
```

The format is pinned by a known-answer test computed with `openssl` and by fuzz tests that cover parsing and the sign/verify round trip. A runnable subscriber is in [`examples/receiver`](examples/receiver/main.go).

## Running

### With Go (1.26+)

```sh
go run ./cmd/hookrelay                      # SQLite at ./hookrelay.db, listens on :8080
HOOKRELAY_LOG_FORMAT=text go run ./cmd/hookrelay -workers 32 -max-attempts 5
```

### With Docker

```sh
docker build -t hookrelay .
docker run -p 8080:8080 -v hookrelay-data:/data hookrelay
```

`docker compose up --build` starts hookrelay together with a demo receiver that verifies signatures and fails 30% of requests, so you can watch retries happen. The comment at the top of [`docker-compose.yml`](docker-compose.yml) has the curl commands to try.

## Configuration

Every flag can also be set as an environment variable: `-max-attempts` becomes `HOOKRELAY_MAX_ATTEMPTS`. Flags take precedence over environment variables. Invalid values are reported together at startup.

| Flag / env var | Default | Description |
|---|---|---|
| `-addr` / `HOOKRELAY_ADDR` | `:8080` | HTTP listen address |
| `-store` / `HOOKRELAY_STORE` | `sqlite` | `sqlite` or `memory` (not durable) |
| `-db` / `HOOKRELAY_DB` | `hookrelay.db` | SQLite database path (`/data/hookrelay.db` in the image) |
| `-workers` / `HOOKRELAY_WORKERS` | `16` | Maximum concurrent delivery requests |
| `-max-attempts` / `HOOKRELAY_MAX_ATTEMPTS` | `12` | Attempts before a delivery is dead-lettered |
| `-backoff-base` / `HOOKRELAY_BACKOFF_BASE` | `10s` | Delay after the first failure (doubles with each retry) |
| `-backoff-max` / `HOOKRELAY_BACKOFF_MAX` | `6h` | Upper bound for a single delay |
| `-request-timeout` / `HOOKRELAY_REQUEST_TIMEOUT` | `10s` | Timeout for each delivery request |
| `-lease-duration` / `HOOKRELAY_LEASE_DURATION` | `1m` | How long a worker owns a delivery. Must be longer than `request-timeout` |
| `-poll-interval` / `HOOKRELAY_POLL_INTERVAL` | `500ms` | Idle polling interval. Ingest also wakes the dispatcher right away |
| `-default-max-in-flight` / `HOOKRELAY_DEFAULT_MAX_IN_FLIGHT` | `4` | Per-endpoint concurrency used when an endpoint doesn't set one |
| `-max-body-bytes` / `HOOKRELAY_MAX_BODY_BYTES` | `262144` | Maximum API request body size |
| `-api-token` / `HOOKRELAY_API_TOKEN` | *(empty)* | If set, `/v1/*` requires `Authorization: Bearer <token>`. Set it through the environment variable so it doesn't show up in process listings |
| `-log-level` / `HOOKRELAY_LOG_LEVEL` | `info` | `debug`, `info`, `warn` or `error` |
| `-log-format` / `HOOKRELAY_LOG_FORMAT` | `json` | `json` or `text` |
| `-shutdown-timeout` / `HOOKRELAY_SHUTDOWN_TIMEOUT` | `30s` | Maximum time to drain on shutdown |

## API

All `/v1` routes accept and return JSON. Errors look like `{"error": "..."}`.

| Method & path | Description |
|---|---|
| `POST /v1/endpoints` | Create an endpoint. The response includes the `secret`, which is **only returned here** |
| `GET /v1/endpoints` | List endpoints (without secrets) |
| `GET /v1/endpoints/{id}` | Get one endpoint |
| `POST /v1/events` | Ingest an event. Optional `Idempotency-Key` header |
| `GET /v1/events/{id}` | Get an event |
| `GET /v1/events/{id}/deliveries` | List the event's deliveries, each with its full attempt log |
| `POST /v1/deliveries/{id}/redeliver` | Requeue a `succeeded` or `dead` delivery (`409` if it is still pending) |
| `GET /healthz` | `200 {"status":"ok"}` when the store is reachable |
| `GET /metrics` | Prometheus metrics |

```sh
# Register an endpoint for all invoice events (hookrelay generates the secret if you omit it)
curl -s localhost:8080/v1/endpoints -d '{
  "url": "https://example.com/webhooks",
  "event_types": ["invoice.*"],
  "max_in_flight": 8
}'
# {"id":"ep_…","url":"https://example.com/webhooks","secret":"whsec_…","event_types":["invoice.*"],"max_in_flight":8,"created_at":"…"}

# Send an event. Retrying with the same key is safe.
curl -s localhost:8080/v1/events \
  -H 'Idempotency-Key: order-1042-paid' \
  -d '{"type": "invoice.paid", "payload": {"invoice": "in_1042", "amount": 4200}}'
# 202 {"id":"evt_…","type":"invoice.paid","payload":{…},"idempotency_key":"order-1042-paid","created_at":"…","deliveries":1}

# Inspect deliveries and attempts
curl -s localhost:8080/v1/events/evt_…/deliveries
# {"data":[{"id":"dlv_…","status":"pending","attempts":2,"next_attempt_at":"…","last_error":"unexpected status 503",
#           "attempt_log":[{"number":1,"status_code":503,"duration_ms":…},{"number":2,…}]}]}

# Requeue a dead-lettered delivery
curl -s -X POST localhost:8080/v1/deliveries/dlv_…/redeliver
```

Metrics include `hookrelay_events_ingested_total{replayed}`, `hookrelay_delivery_attempts_total{outcome="success|retry|dead"}`, `hookrelay_delivery_attempt_duration_seconds` (histogram) and `hookrelay_deliveries_in_flight`, as well as the Go runtime and process collectors.

## Testing

```sh
make test     # go test ./...
make race     # go test -race ./...  (needs CGO + a C compiler; CI runs it on Linux)
make cover
make bench
make fuzz     # 30s of fuzzing on the signature header parser
make lint     # go vet + golangci-lint
```

What the tests cover:

- **Table-driven unit tests** for backoff (bounds, cap, overflow), event-type matching and validation, signature parsing and verification (tampering, replay windows, rotation), config precedence and validation, and API validation (including idempotency replay and conflict, body limits and auth).
- **A store contract suite** (`internal/store/storetest`) that runs against both SQLite and the in-memory store: fan-out filtering, idempotency, leasing only due work, lease expiry, **8 goroutines racing to lease 50 deliveries with every delivery leased exactly once**, stale-lease rejection, release and redelivery history.
- **Dispatcher tests against `httptest.Server`** with a fake clock, so no test sleeps to wait for a retry: success (signature and headers checked), retry-then-success with exact backoff times, dead-letter followed by redelivery, timeouts, connection errors, redirects not being followed, per-endpoint concurrency limits, **two dispatchers on one store delivering 100 events exactly once**, and draining in-flight work on shutdown.
- **An end-to-end test** that boots the real `run()` with SQLite and an API token, then registers a subscriber that verifies signatures and waits for the delivery.
- **Fuzz tests** for the header parser (round trip) and for sign/verify.

CI (GitHub Actions) runs `go vet`, a gofmt check and golangci-lint, then `go test -race -cover` on the two latest Go releases, a short fuzzing run and a static build. It also builds the Docker image and smoke-tests `/healthz`.

### Measured numbers

All of the figures below come from real runs. Nothing is estimated.

**Benchmarks.** These were measured in CI on a GitHub Actions `ubuntu-latest` runner (AMD EPYC 9V74, 4 vCPUs as reported by `lscpu`), Go 1.27.4 linux/amd64, with `go test -run '^$' -bench . -benchmem -count 5 ./pkg/signature ./internal/api`. The values are the median of the 5 runs. The raw output is in the `bench` job of each CI run.

| Benchmark | ns/op (median of 5) | Throughput | Allocations |
|---|---|---|---|
| `Sign` 256 B body | 914 (range 729 to 1,139) | 280 MB/s | 713 B, 10 allocs |
| `Sign` 4 KiB body | 2,882 | 1.42 GB/s | 713 B, 10 allocs |
| `Sign` 64 KiB body | 36,854 | 1.78 GB/s | 713 B, 10 allocs |
| `Verify` 4 KiB body | 2,963 | 1.38 GB/s | 593 B, 10 allocs |
| `Ingest` (HTTP handler, memory store) | 12,168 | n/a | about 10 KB, 63 allocs |
| `Ingest` (HTTP handler, SQLite store on the runner's disk) | 361,761 (range 338,572 to 412,554) | n/a | about 15 KB, 220 allocs |

`Ingest` covers the whole `POST /v1/events` handler: decoding, validation, fingerprinting and a store transaction that fans out to 2 of 3 endpoints. It does not include network I/O. With SQLite, a sequential client therefore gets roughly 2,800 durable ingests per second on that runner (1 / 362 µs). The cost is dominated by the SQLite commit.

**Tests.** There are 35 `Test` functions (the 11-case store contract suite runs against both backends), 2 fuzz targets, 1 runnable example with checked output and 3 benchmark functions, plus many table-driven subtests. They pass in CI under `-race` on Go 1.26 and 1.27, and locally on Windows 11 without `-race`, since the race detector needs CGO and there is no C compiler on that machine.

**Coverage.** Per-package statement coverage from `go test -cover ./...`, identical locally and in CI:

| Package | Coverage |
|---|---|
| `internal/backoff`, `internal/config`, `internal/webhook` | 100.0% |
| `internal/store/memory` | 97.7% |
| `pkg/signature` | 96.9% |
| `internal/dispatcher` | 93.7% |
| `internal/api` | 89.3% |
| `internal/store/sqlite` | 77.3% (mostly driver error branches that are hard to trigger) |
| `cmd/hookrelay` | 70.9% |

The `go tool cover` total is 68.5%. That figure counts packages without tests of their own (`clock`, `id`, `metrics`, the `storetest` helpers and the example receiver) as 0%, even though other packages' tests exercise them. Measured across packages with `-coverpkg=./internal/...,./pkg/...,./cmd/...`, total coverage is **85.1%** (measured locally on an AMD Ryzen 5 3500U laptop running Windows 11).

## Technical decisions and trade-offs

- **SQLite with a single connection.** SQLite allows one writer at a time, so the pool is capped at one connection and write transactions use `BEGIN IMMEDIATE`. Go's pool queues waiters, which avoids `SQLITE_BUSY` retry loops, and WAL mode with `synchronous=NORMAL` keeps commits cheap. This is plenty for one node. The cost is that writes don't scale with cores, and multiple replicas would need a shared database (see Next steps).
- **Leasing with a visibility timeout instead of row locks.** Leasing sets `next_attempt_at` to the lease expiry and stores a random `lease_token`. The delivery then drops out of the "due" query without an extra column or index, and a crashed worker's deliveries come back on their own. Completions must present the token, so a worker whose lease expired cannot overwrite the result of whoever took the delivery over. The same design maps directly onto Postgres `FOR UPDATE SKIP LOCKED`.
- **Fan-out at ingest.** Delivery rows are created in the same transaction as the event, so "accepted" means "will be delivered" and each endpoint gets its own retry state. The cost is more rows per event and no backfill for new endpoints.
- **Per-endpoint limits in the dispatcher.** When an endpoint is at `max_in_flight`, extra leased deliveries are released back with a short delay instead of blocking a worker. This is simple and keeps workers free for other endpoints. With a large backlog for one saturated endpoint, some lease/release churn is expected.
- **Every non-2xx is retried.** A 4xx is usually a subscriber bug that gets fixed and deployed, which is what retries and redelivery are for. 3xx responses are not followed: a redirect could send a signed payload somewhere unexpected.
- **Equal jitter rather than full jitter.** Every retry waits at least half of the nominal delay, which keeps the schedule predictable while still spreading out deliveries that failed at the same moment.
- **Clock and jitter are injected.** Retry timing is tested with exact expected timestamps, so tests neither sleep nor flake.
- **Interfaces defined where they are consumed**, and dependencies passed in through `Deps` structs. There are no package-level singletons, and Prometheus uses a private registry.
- **`pkg/signature` uses only the standard library**, so subscribers can import it without pulling in hookrelay's dependencies.

## Next steps

- A Postgres store using `SELECT … FOR UPDATE SKIP LOCKED` for multi-replica deployments. The `storetest` contract suite is ready to validate it.
- Encrypt endpoint secrets at rest, plus a secret-rotation API (the verifier already accepts several secrets).
- SSRF protection: refuse private, loopback and link-local destinations unless they are allow-listed.
- Honour `Retry-After` on 429/503 and automatically disable endpoints that keep failing.
- Retention: expire idempotency keys and old attempts after a configurable TTL.
- Pagination and filtering on the list endpoints, and an endpoint for listing dead-lettered deliveries.
- OpenTelemetry tracing across ingest and delivery.

## License

[MIT](LICENSE)
