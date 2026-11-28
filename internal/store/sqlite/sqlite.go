// Package sqlite is the default, durable store, backed by SQLite through the
// pure-Go modernc.org/sqlite driver (no CGO required).
package sqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/Joaquinkabdot/hookrelay/internal/id"
	"github.com/Joaquinkabdot/hookrelay/internal/webhook"

	_ "modernc.org/sqlite" // registers the "sqlite" database/sql driver
)

// Store persists endpoints, events, deliveries and attempts in SQLite.
type Store struct {
	db *sql.DB
}

// Open opens (creating if needed) the database at path and applies pending
// migrations.
//
// The database runs in WAL mode with a busy timeout, and write transactions
// start with BEGIN IMMEDIATE so they take the write lock up front instead of
// failing on lock upgrade. SQLite allows a single writer at a time, so the
// pool is limited to one connection: contention is resolved by Go's
// connection pool queue rather than by SQLITE_BUSY retries.
func Open(ctx context.Context, path string) (*Store, error) {
	pragmas := []string{
		"_pragma=busy_timeout(5000)",
		"_pragma=journal_mode(WAL)",
		"_pragma=synchronous(NORMAL)",
		"_pragma=foreign_keys(ON)",
		"_txlock=immediate",
	}
	db, err := sql.Open("sqlite", path+"?"+strings.Join(pragmas, "&"))
	if err != nil {
		return nil, fmt.Errorf("open sqlite %q: %w", path, err)
	}
	db.SetMaxOpenConns(1)
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("connect sqlite %q: %w", path, err)
	}
	if err := migrate(ctx, db); err != nil {
		_ = db.Close()
		return nil, err
	}
	return &Store{db: db}, nil
}

// Close closes the database.
func (s *Store) Close() error { return s.db.Close() }

// Ping checks that the database is reachable.
func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

// CreateEndpoint stores ep.
func (s *Store) CreateEndpoint(ctx context.Context, ep webhook.Endpoint) error {
	types, err := json.Marshal(nonNil(ep.EventTypes))
	if err != nil {
		return fmt.Errorf("encode event types: %w", err)
	}
	_, err = s.db.ExecContext(ctx,
		`INSERT INTO endpoints (id, url, secret, event_types, max_in_flight, created_at) VALUES (?, ?, ?, ?, ?, ?)`,
		ep.ID, ep.URL, ep.Secret, string(types), ep.MaxInFlight, millis(ep.CreatedAt))
	if err != nil {
		return fmt.Errorf("insert endpoint: %w", err)
	}
	return nil
}

const endpointColumns = `id, url, secret, event_types, max_in_flight, created_at`

// GetEndpoint returns the endpoint with the given ID.
func (s *Store) GetEndpoint(ctx context.Context, endpointID string) (webhook.Endpoint, error) {
	row := s.db.QueryRowContext(ctx, `SELECT `+endpointColumns+` FROM endpoints WHERE id = ?`, endpointID)
	ep, err := scanEndpoint(row)
	if errors.Is(err, sql.ErrNoRows) {
		return webhook.Endpoint{}, fmt.Errorf("endpoint %s: %w", endpointID, webhook.ErrNotFound)
	}
	return ep, err
}

// ListEndpoints returns all endpoints in creation order.
func (s *Store) ListEndpoints(ctx context.Context) ([]webhook.Endpoint, error) {
	return listEndpoints(ctx, s.db)
}

type querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func listEndpoints(ctx context.Context, q querier) ([]webhook.Endpoint, error) {
	rows, err := q.QueryContext(ctx, `SELECT `+endpointColumns+` FROM endpoints ORDER BY rowid`)
	if err != nil {
		return nil, fmt.Errorf("list endpoints: %w", err)
	}
	defer rows.Close()
	var out []webhook.Endpoint
	for rows.Next() {
		ep, err := scanEndpoint(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ep)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list endpoints: %w", err)
	}
	return out, nil
}

// IngestEvent stores ev and fans it out to every subscribed endpoint in one
// transaction, or replays the earlier result if ev.IdempotencyKey was already
// used.
func (s *Store) IngestEvent(ctx context.Context, ev webhook.Event) (webhook.IngestResult, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return webhook.IngestResult{}, fmt.Errorf("begin ingest: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck // no-op after Commit

	if ev.IdempotencyKey != "" {
		prev, err := scanEvent(tx.QueryRowContext(ctx,
			`SELECT `+eventColumns+` FROM events WHERE idempotency_key = ?`, ev.IdempotencyKey))
		switch {
		case err == nil:
			if prev.Fingerprint != ev.Fingerprint {
				return webhook.IngestResult{}, webhook.ErrIdempotencyConflict
			}
			var n int
			if err := tx.QueryRowContext(ctx, `SELECT COUNT(*) FROM deliveries WHERE event_id = ?`, prev.ID).Scan(&n); err != nil {
				return webhook.IngestResult{}, fmt.Errorf("count deliveries: %w", err)
			}
			return webhook.IngestResult{Event: prev, Deliveries: n, Replayed: true}, nil
		case !errors.Is(err, sql.ErrNoRows):
			return webhook.IngestResult{}, err
		}
	}

	if _, err := tx.ExecContext(ctx,
		`INSERT INTO events (id, type, payload, idempotency_key, fingerprint, created_at) VALUES (?, ?, ?, ?, ?, ?)`,
		ev.ID, ev.Type, ev.Payload, nullString(ev.IdempotencyKey), ev.Fingerprint, millis(ev.CreatedAt)); err != nil {
		return webhook.IngestResult{}, fmt.Errorf("insert event: %w", err)
	}

	// Subscriptions are matched in Go: patterns are cheap to evaluate and the
	// endpoint table is small. A large multi-tenant deployment would index
	// subscriptions instead.
	endpoints, err := listEndpoints(ctx, tx)
	if err != nil {
		return webhook.IngestResult{}, err
	}
	n := 0
	now := millis(ev.CreatedAt)
	for _, ep := range endpoints {
		if !ep.Accepts(ev.Type) {
			continue
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO deliveries (id, event_id, endpoint_id, status, next_attempt_at, created_at, updated_at)
			 VALUES (?, ?, ?, 'pending', ?, ?, ?)`,
			id.New("dlv"), ev.ID, ep.ID, now, now, now); err != nil {
			return webhook.IngestResult{}, fmt.Errorf("insert delivery: %w", err)
		}
		n++
	}
	if err := tx.Commit(); err != nil {
		return webhook.IngestResult{}, fmt.Errorf("commit ingest: %w", err)
	}
	return webhook.IngestResult{Event: ev, Deliveries: n}, nil
}

const eventColumns = `id, type, payload, COALESCE(idempotency_key, ''), fingerprint, created_at`

// GetEvent returns the event with the given ID.
func (s *Store) GetEvent(ctx context.Context, eventID string) (webhook.Event, error) {
	ev, err := scanEvent(s.db.QueryRowContext(ctx, `SELECT `+eventColumns+` FROM events WHERE id = ?`, eventID))
	if errors.Is(err, sql.ErrNoRows) {
		return webhook.Event{}, fmt.Errorf("event %s: %w", eventID, webhook.ErrNotFound)
	}
	return ev, err
}

const deliveryColumns = `id, event_id, endpoint_id, status, attempts, next_attempt_at, last_error, created_at, updated_at`

// ListDeliveries returns the deliveries of an event.
func (s *Store) ListDeliveries(ctx context.Context, eventID string) ([]webhook.Delivery, error) {
	rows, err := s.db.QueryContext(ctx,
		`SELECT `+deliveryColumns+` FROM deliveries WHERE event_id = ? ORDER BY rowid`, eventID)
	if err != nil {
		return nil, fmt.Errorf("list deliveries: %w", err)
	}
	defer rows.Close()
	var out []webhook.Delivery
	for rows.Next() {
		d, err := scanDelivery(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list deliveries: %w", err)
	}
	return out, nil
}

// ListAttempts returns every attempt made for an event's deliveries, ordered
// by delivery and attempt number.
func (s *Store) ListAttempts(ctx context.Context, eventID string) ([]webhook.Attempt, error) {
	rows, err := s.db.QueryContext(ctx, `
		SELECT a.id, a.delivery_id, a.number, a.started_at, a.duration_us, a.status_code, a.error
		FROM attempts a JOIN deliveries d ON d.id = a.delivery_id
		WHERE d.event_id = ?
		ORDER BY d.rowid, a.number`, eventID)
	if err != nil {
		return nil, fmt.Errorf("list attempts: %w", err)
	}
	defer rows.Close()
	var out []webhook.Attempt
	for rows.Next() {
		var (
			a                   webhook.Attempt
			startedAt, duration int64
		)
		if err := rows.Scan(&a.ID, &a.DeliveryID, &a.Number, &startedAt, &duration, &a.StatusCode, &a.Error); err != nil {
			return nil, fmt.Errorf("scan attempt: %w", err)
		}
		a.StartedAt = fromMillis(startedAt)
		a.Duration = time.Duration(duration) * time.Microsecond
		out = append(out, a)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("list attempts: %w", err)
	}
	return out, nil
}

// Redeliver resets a succeeded or dead delivery so it is sent again at now
// with a fresh retry budget.
func (s *Store) Redeliver(ctx context.Context, deliveryID string, now time.Time) (webhook.Delivery, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return webhook.Delivery{}, fmt.Errorf("begin redeliver: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck // no-op after Commit

	d, err := scanDelivery(tx.QueryRowContext(ctx, `SELECT `+deliveryColumns+` FROM deliveries WHERE id = ?`, deliveryID))
	if errors.Is(err, sql.ErrNoRows) {
		return webhook.Delivery{}, fmt.Errorf("delivery %s: %w", deliveryID, webhook.ErrNotFound)
	}
	if err != nil {
		return webhook.Delivery{}, err
	}
	if d.Status == webhook.StatusPending {
		return webhook.Delivery{}, fmt.Errorf("delivery %s is %s: %w", deliveryID, d.Status, webhook.ErrInvalidState)
	}
	if _, err := tx.ExecContext(ctx, `
		UPDATE deliveries
		SET status = 'pending', attempts = 0, next_attempt_at = ?, lease_token = NULL, last_error = '', updated_at = ?
		WHERE id = ?`, millis(now), millis(now), deliveryID); err != nil {
		return webhook.Delivery{}, fmt.Errorf("update delivery: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return webhook.Delivery{}, fmt.Errorf("commit redeliver: %w", err)
	}
	d.Status, d.Attempts, d.NextAttemptAt, d.LastError, d.UpdatedAt = webhook.StatusPending, 0, now, "", now
	return d, nil
}

// LeaseDue leases up to req.Limit pending deliveries that are due, oldest
// first. Leasing pushes next_attempt_at to the lease expiry, so a leased
// delivery is invisible to other workers until its lease runs out; the
// UPDATE ... WHERE id IN (SELECT ...) runs atomically under SQLite's write
// lock, so two workers can never lease the same delivery.
func (s *Store) LeaseDue(ctx context.Context, req webhook.LeaseRequest) ([]webhook.Task, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("begin lease: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck // no-op after Commit

	token := id.New("lease")
	res, err := tx.ExecContext(ctx, `
		UPDATE deliveries SET lease_token = ?, next_attempt_at = ?, updated_at = ?
		WHERE id IN (
			SELECT id FROM deliveries
			WHERE status = 'pending' AND next_attempt_at <= ?
			ORDER BY next_attempt_at, id
			LIMIT ?
		)`, token, millis(req.Now.Add(req.Duration)), millis(req.Now), millis(req.Now), req.Limit)
	if err != nil {
		return nil, fmt.Errorf("lease deliveries: %w", err)
	}
	n, err := res.RowsAffected()
	if err != nil {
		return nil, fmt.Errorf("lease deliveries: rows affected: %w", err)
	}
	if n == 0 {
		return nil, nil
	}

	rows, err := tx.QueryContext(ctx, `
		SELECT d.id, d.event_id, d.endpoint_id, d.status, d.attempts, d.next_attempt_at, d.last_error, d.created_at, d.updated_at,
		       p.id, p.url, p.secret, p.event_types, p.max_in_flight, p.created_at,
		       e.id, e.type, e.payload, COALESCE(e.idempotency_key, ''), e.fingerprint, e.created_at
		FROM deliveries d
		JOIN endpoints p ON p.id = d.endpoint_id
		JOIN events e ON e.id = d.event_id
		WHERE d.lease_token = ?
		ORDER BY d.created_at, d.id`, token)
	if err != nil {
		return nil, fmt.Errorf("load leased deliveries: %w", err)
	}
	defer rows.Close()
	var tasks []webhook.Task
	for rows.Next() {
		var (
			t                                             webhook.Task
			dNext, dCreated, dUpdated, pCreated, eCreated int64
			status, eventTypes                            string
		)
		if err := rows.Scan(
			&t.Delivery.ID, &t.Delivery.EventID, &t.Delivery.EndpointID, &status, &t.Delivery.Attempts,
			&dNext, &t.Delivery.LastError, &dCreated, &dUpdated,
			&t.Endpoint.ID, &t.Endpoint.URL, &t.Endpoint.Secret, &eventTypes, &t.Endpoint.MaxInFlight, &pCreated,
			&t.Event.ID, &t.Event.Type, &t.Event.Payload, &t.Event.IdempotencyKey, &t.Event.Fingerprint, &eCreated,
		); err != nil {
			return nil, fmt.Errorf("scan leased delivery: %w", err)
		}
		t.Delivery.Status = webhook.Status(status)
		t.Delivery.NextAttemptAt = fromMillis(dNext)
		t.Delivery.CreatedAt, t.Delivery.UpdatedAt = fromMillis(dCreated), fromMillis(dUpdated)
		t.Endpoint.CreatedAt = fromMillis(pCreated)
		t.Event.CreatedAt = fromMillis(eCreated)
		if err := json.Unmarshal([]byte(eventTypes), &t.Endpoint.EventTypes); err != nil {
			return nil, fmt.Errorf("decode event types of %s: %w", t.Endpoint.ID, err)
		}
		t.LeaseToken = token
		tasks = append(tasks, t)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("load leased deliveries: %w", err)
	}
	if err := rows.Close(); err != nil {
		return nil, fmt.Errorf("close leased rows: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("commit lease: %w", err)
	}
	return tasks, nil
}

// Complete records an attempt and moves the delivery to its next state in one
// transaction. It fails with ErrLeaseLost if the lease is no longer held.
func (s *Store) Complete(ctx context.Context, c webhook.Completion) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin complete: %w", err)
	}
	defer tx.Rollback() //nolint:errcheck // no-op after Commit

	next := c.NextAttemptAt
	if c.Status != webhook.StatusPending {
		next = c.Now
	}
	res, err := tx.ExecContext(ctx, `
		UPDATE deliveries
		SET status = ?, attempts = attempts + 1, next_attempt_at = ?, lease_token = NULL, last_error = ?, updated_at = ?
		WHERE id = ? AND lease_token = ? AND status = 'pending'`,
		string(c.Status), millis(next), c.Attempt.Error, millis(c.Now), c.DeliveryID, c.LeaseToken)
	if err != nil {
		return fmt.Errorf("update delivery: %w", err)
	}
	if err := requireOneRow(res, c.DeliveryID); err != nil {
		return err
	}
	a := c.Attempt
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO attempts (id, delivery_id, number, started_at, duration_us, status_code, error)
		VALUES (?, ?, (SELECT COALESCE(MAX(number), 0) + 1 FROM attempts WHERE delivery_id = ?), ?, ?, ?, ?)`,
		a.ID, c.DeliveryID, c.DeliveryID, millis(a.StartedAt), a.Duration.Microseconds(), a.StatusCode, a.Error); err != nil {
		return fmt.Errorf("insert attempt: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit complete: %w", err)
	}
	return nil
}

// Release gives a leased delivery back without recording an attempt, making
// it due again at the given time.
func (s *Store) Release(ctx context.Context, deliveryID, leaseToken string, at time.Time) error {
	res, err := s.db.ExecContext(ctx, `
		UPDATE deliveries SET lease_token = NULL, next_attempt_at = ?
		WHERE id = ? AND lease_token = ? AND status = 'pending'`,
		millis(at), deliveryID, leaseToken)
	if err != nil {
		return fmt.Errorf("release delivery: %w", err)
	}
	return requireOneRow(res, deliveryID)
}

func requireOneRow(res sql.Result, deliveryID string) error {
	n, err := res.RowsAffected()
	if err != nil {
		return fmt.Errorf("rows affected: %w", err)
	}
	if n != 1 {
		return fmt.Errorf("delivery %s: %w", deliveryID, webhook.ErrLeaseLost)
	}
	return nil
}

type scanner interface {
	Scan(dest ...any) error
}

func scanEndpoint(s scanner) (webhook.Endpoint, error) {
	var (
		ep         webhook.Endpoint
		eventTypes string
		createdAt  int64
	)
	if err := s.Scan(&ep.ID, &ep.URL, &ep.Secret, &eventTypes, &ep.MaxInFlight, &createdAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return webhook.Endpoint{}, err
		}
		return webhook.Endpoint{}, fmt.Errorf("scan endpoint: %w", err)
	}
	if err := json.Unmarshal([]byte(eventTypes), &ep.EventTypes); err != nil {
		return webhook.Endpoint{}, fmt.Errorf("decode event types of %s: %w", ep.ID, err)
	}
	if len(ep.EventTypes) == 0 {
		ep.EventTypes = nil
	}
	ep.CreatedAt = fromMillis(createdAt)
	return ep, nil
}

func scanEvent(s scanner) (webhook.Event, error) {
	var (
		ev        webhook.Event
		createdAt int64
	)
	if err := s.Scan(&ev.ID, &ev.Type, &ev.Payload, &ev.IdempotencyKey, &ev.Fingerprint, &createdAt); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return webhook.Event{}, err
		}
		return webhook.Event{}, fmt.Errorf("scan event: %w", err)
	}
	ev.CreatedAt = fromMillis(createdAt)
	return ev, nil
}

func scanDelivery(s scanner) (webhook.Delivery, error) {
	var (
		d                      webhook.Delivery
		status                 string
		next, created, updated int64
	)
	if err := s.Scan(&d.ID, &d.EventID, &d.EndpointID, &status, &d.Attempts, &next, &d.LastError, &created, &updated); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return webhook.Delivery{}, err
		}
		return webhook.Delivery{}, fmt.Errorf("scan delivery: %w", err)
	}
	d.Status = webhook.Status(status)
	d.NextAttemptAt, d.CreatedAt, d.UpdatedAt = fromMillis(next), fromMillis(created), fromMillis(updated)
	return d, nil
}

func millis(t time.Time) int64 { return t.UnixMilli() }

func fromMillis(ms int64) time.Time { return time.UnixMilli(ms).UTC() }

func nullString(s string) sql.NullString { return sql.NullString{String: s, Valid: s != ""} }

func nonNil(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}
