// Package delivery stores events, endpoints and deliveries, and runs the dispatcher that sends them.
package delivery

import (
	"context"
	"encoding/json"
	"errors"
	"net/url"
	"regexp"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Shashwat-tank/hookpost/internal/apierr"
	"github.com/Shashwat-tank/hookpost/internal/store"
)

// SecretOverlap is how long a rotated-out secret keeps signing deliveries.
const SecretOverlap = 24 * time.Hour

// MaxEndpoints caps enabled endpoints, to keep fan-out bounded.
const MaxEndpoints = 50

// Endpoint is a customer URL that receives events.
type Endpoint struct {
	ID                  string     `json:"id"`
	Object              string     `json:"object"`
	URL                 string     `json:"url"`
	Description         string     `json:"description"`
	EventTypes          []string   `json:"event_types"`
	Enabled             bool       `json:"enabled"`
	DisabledReason      string     `json:"disabled_reason,omitempty"`
	ConsecutiveFailures int        `json:"consecutive_failures"`
	LastSuccessAt       *time.Time `json:"last_success_at"`
	Secret              string     `json:"secret,omitempty"` // only returned on create and rotate
	CreatedAt           time.Time  `json:"created"`
}

// Event is something that happened in the sender's system.
type Event struct {
	ID         string          `json:"id"`
	Object     string          `json:"object"`
	Type       string          `json:"type"`
	Data       json.RawMessage `json:"data"`
	CreatedAt  time.Time       `json:"created"`
	Deliveries *int            `json:"deliveries_queued,omitempty"`
}

// Delivery is the state of sending one event to one endpoint.
type Delivery struct {
	ID             string     `json:"id"`
	Object         string     `json:"object"`
	EventID        string     `json:"event"`
	EventType      string     `json:"event_type"`
	EndpointID     string     `json:"endpoint"`
	Status         string     `json:"status"`
	Attempts       int        `json:"attempts"`
	NextAttemptAt  *time.Time `json:"next_attempt_at"`
	LastStatusCode *int       `json:"last_status_code"`
	LastError      string     `json:"last_error"`
	CreatedAt      time.Time  `json:"created"`
	UpdatedAt      time.Time  `json:"updated"`
	AttemptLog     []Attempt  `json:"attempt_log,omitempty"`
}

// Attempt is one HTTP request made for a delivery.
type Attempt struct {
	Attempt      int       `json:"attempt"`
	StatusCode   *int      `json:"status_code"`
	Error        string    `json:"error,omitempty"`
	DurationMS   int       `json:"duration_ms"`
	ResponseBody string    `json:"response_body,omitempty"`
	CreatedAt    time.Time `json:"created"`
}

// Store is the data access layer.
type Store struct{ pool *pgxpool.Pool }

// NewStore returns a Store.
func NewStore(pool *pgxpool.Pool) *Store { return &Store{pool: pool} }

var (
	typeRe   = regexp.MustCompile(`^[a-z0-9_]+(\.[a-z0-9_]+)*$`)
	filterRe = regexp.MustCompile(`^(\*|[a-z0-9_]+(\.[a-z0-9_]+)*(\.\*)?)$`)
)

// ValidEventType reports whether s is a well-formed event type such as "order.paid".
func ValidEventType(s string) bool { return len(s) <= 100 && typeRe.MatchString(s) }

// Matches reports whether an event type passes an endpoint's filters (empty = everything).
// This mirrors the SQL used at fan-out time and exists for tests and the dashboard.
func Matches(filters []string, typ string) bool {
	if len(filters) == 0 {
		return true
	}
	for _, f := range filters {
		if f == "*" || f == typ || (strings.HasSuffix(f, ".*") && strings.HasPrefix(typ, strings.TrimSuffix(f, "*"))) {
			return true
		}
	}
	return false
}

func validateURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" || len(raw) > 2000 || u.User != nil {
		return apierr.Invalid("url", "url must be an absolute http(s) URL without credentials")
	}
	return nil
}

func validateFilters(fs []string) ([]string, error) {
	if len(fs) > 20 {
		return nil, apierr.Invalid("event_types", "at most 20 event type filters")
	}
	out := make([]string, 0, len(fs))
	for _, f := range fs {
		f = strings.TrimSpace(f)
		if !filterRe.MatchString(f) {
			return nil, apierr.Invalid("event_types", "invalid filter %q: use 'order.paid', 'order.*' or '*'", f)
		}
		out = append(out, f)
	}
	return out, nil
}

const endpointCols = `id, url, description, event_types, enabled, disabled_reason, consecutive_failures, last_success_at, created_at`

func scanEndpoint(row pgx.Row) (*Endpoint, error) {
	e := &Endpoint{Object: "endpoint"}
	err := row.Scan(&e.ID, &e.URL, &e.Description, &e.EventTypes, &e.Enabled, &e.DisabledReason, &e.ConsecutiveFailures, &e.LastSuccessAt, &e.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, apierr.NotFound("endpoint", "")
	}
	return e, err
}

// CreateEndpoint registers a URL. The returned Endpoint carries its signing secret.
func (s *Store) CreateEndpoint(ctx context.Context, rawURL, desc string, filters []string) (*Endpoint, error) {
	if err := validateURL(rawURL); err != nil {
		return nil, err
	}
	filters, err := validateFilters(filters)
	if err != nil {
		return nil, err
	}
	if len(desc) > 300 {
		return nil, apierr.Invalid("description", "description is limited to 300 chars")
	}
	var n int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM endpoints WHERE enabled`).Scan(&n); err != nil {
		return nil, err
	}
	if n >= MaxEndpoints {
		return nil, apierr.Invalid("url", "at most %d enabled endpoints", MaxEndpoints)
	}
	secret := store.NewID("whsec")
	e, err := scanEndpoint(s.pool.QueryRow(ctx, `INSERT INTO endpoints (id, url, description, event_types, secret)
		VALUES ($1,$2,$3,$4,$5) RETURNING `+endpointCols, store.NewID("ep"), rawURL, desc, filters, secret))
	if err != nil {
		return nil, err
	}
	e.Secret = secret
	return e, nil
}

// GetEndpoint returns one endpoint (without its secret).
func (s *Store) GetEndpoint(ctx context.Context, id string) (*Endpoint, error) {
	e, err := scanEndpoint(s.pool.QueryRow(ctx, `SELECT `+endpointCols+` FROM endpoints WHERE id=$1`, id))
	if _, ok := apierr.As(err); ok {
		return nil, apierr.NotFound("endpoint", id)
	}
	return e, err
}

// ListEndpoints returns all endpoints, newest first.
func (s *Store) ListEndpoints(ctx context.Context) ([]*Endpoint, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+endpointCols+` FROM endpoints ORDER BY seq DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []*Endpoint{}
	for rows.Next() {
		e, err := scanEndpoint(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// EndpointPatch holds optional changes; nil fields are left alone.
type EndpointPatch struct {
	URL         *string   `json:"url"`
	Description *string   `json:"description"`
	EventTypes  *[]string `json:"event_types"`
	Enabled     *bool     `json:"enabled"`
}

// UpdateEndpoint applies a patch. Re-enabling clears the failure streak, and pending
// deliveries that were paused while it was disabled resume on the next dispatcher tick.
func (s *Store) UpdateEndpoint(ctx context.Context, id string, p EndpointPatch) (*Endpoint, error) {
	cur, err := s.GetEndpoint(ctx, id)
	if err != nil {
		return nil, err
	}
	if p.URL != nil {
		if err := validateURL(*p.URL); err != nil {
			return nil, err
		}
		cur.URL = *p.URL
	}
	if p.Description != nil {
		cur.Description = *p.Description
	}
	if p.EventTypes != nil {
		if cur.EventTypes, err = validateFilters(*p.EventTypes); err != nil {
			return nil, err
		}
	}
	reenable := p.Enabled != nil && *p.Enabled && !cur.Enabled
	if p.Enabled != nil {
		cur.Enabled = *p.Enabled
	}
	return scanEndpoint(s.pool.QueryRow(ctx, `UPDATE endpoints SET url=$2, description=$3, event_types=$4, enabled=$5,
			disabled_reason = CASE WHEN $5 THEN '' WHEN disabled_reason = '' THEN 'disabled by user' ELSE disabled_reason END,
			consecutive_failures = CASE WHEN $6 THEN 0 ELSE consecutive_failures END,
			updated_at=now()
		WHERE id=$1 RETURNING `+endpointCols, id, cur.URL, cur.Description, cur.EventTypes, cur.Enabled, reenable))
}

// RotateSecret issues a new secret. The old one keeps signing for SecretOverlap.
func (s *Store) RotateSecret(ctx context.Context, id string) (*Endpoint, error) {
	secret := store.NewID("whsec")
	e, err := scanEndpoint(s.pool.QueryRow(ctx, `UPDATE endpoints SET previous_secret = secret,
			previous_secret_expires_at = now() + make_interval(secs => $3), secret = $2, updated_at = now()
		WHERE id=$1 RETURNING `+endpointCols, id, secret, SecretOverlap.Seconds()))
	if _, ok := apierr.As(err); ok {
		return nil, apierr.NotFound("endpoint", id)
	}
	if err != nil {
		return nil, err
	}
	e.Secret = secret
	return e, nil
}

// Secrets returns the secrets currently valid for an endpoint (newest first).
func (s *Store) Secrets(ctx context.Context, id string) ([]string, error) {
	var cur string
	var prev *string
	err := s.pool.QueryRow(ctx, `SELECT secret, CASE WHEN previous_secret_expires_at > now() THEN previous_secret END
		FROM endpoints WHERE id=$1`, id).Scan(&cur, &prev)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, apierr.NotFound("endpoint", id)
	}
	if err != nil {
		return nil, err
	}
	if prev != nil {
		return []string{cur, *prev}, nil
	}
	return []string{cur}, nil
}

// DeleteEndpoint removes an endpoint and its delivery history.
func (s *Store) DeleteEndpoint(ctx context.Context, id string) error {
	tag, err := s.pool.Exec(ctx, `DELETE FROM endpoints WHERE id=$1`, id)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return apierr.NotFound("endpoint", id)
	}
	return nil
}

// fanOut queues a delivery of eventID to every enabled endpoint whose filters match typ
// (or only to endpointID when it is set). Filters ending in ".*" match by prefix.
const fanOut = `INSERT INTO deliveries (id, event_id, endpoint_id)
	SELECT 'dlv_' || substr(md5(random()::text || clock_timestamp()::text || e.id), 1, 20), $1, e.id
	FROM endpoints e
	WHERE e.enabled AND ($3 = '' OR e.id = $3)
	  AND (cardinality(e.event_types) = 0 OR EXISTS (
	      SELECT 1 FROM unnest(e.event_types) f
	      WHERE f = '*' OR f = $2 OR (right(f, 2) = '.*' AND starts_with($2, left(f, -1)))))`

// CreateEvent stores an event and queues its deliveries in one transaction.
func (s *Store) CreateEvent(ctx context.Context, typ string, data json.RawMessage) (*Event, error) {
	if !ValidEventType(typ) {
		return nil, apierr.Invalid("type", "type must look like 'order.paid' (lowercase letters, digits, _ and dots)")
	}
	if len(data) == 0 {
		data = json.RawMessage(`{}`)
	}
	if !json.Valid(data) {
		return nil, apierr.Invalid("data", "data must be valid JSON")
	}
	e := &Event{ID: store.NewID("evt"), Object: "event", Type: typ}
	err := store.InTx(ctx, s.pool, func(tx pgx.Tx) error {
		if err := tx.QueryRow(ctx, `INSERT INTO events (id, type, payload) VALUES ($1,$2,$3) RETURNING payload, created_at`,
			e.ID, typ, data).Scan(&e.Data, &e.CreatedAt); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, fanOut, e.ID, typ, "")
		if err != nil {
			return err
		}
		n := int(tag.RowsAffected())
		e.Deliveries = &n
		return nil
	})
	return e, err
}

// GetEvent returns one event.
func (s *Store) GetEvent(ctx context.Context, id string) (*Event, error) {
	e := &Event{Object: "event"}
	err := s.pool.QueryRow(ctx, `SELECT id, type, payload, created_at FROM events WHERE id=$1`, id).Scan(&e.ID, &e.Type, &e.Data, &e.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, apierr.NotFound("event", id)
	}
	return e, err
}

// ListEvents pages through events newest first, optionally filtered by type.
func (s *Store) ListEvents(ctx context.Context, limit int, typ, startingAfter string) ([]*Event, bool, error) {
	rows, err := s.pool.Query(ctx, `SELECT id, type, payload, created_at FROM events
		WHERE ($2 = '' OR type = $2) AND ($3 = '' OR seq < (SELECT seq FROM events WHERE id = $3))
		ORDER BY seq DESC LIMIT $1`, limit+1, typ, startingAfter)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	out := []*Event{}
	for rows.Next() {
		e := &Event{Object: "event"}
		if err := rows.Scan(&e.ID, &e.Type, &e.Data, &e.CreatedAt); err != nil {
			return nil, false, err
		}
		out = append(out, e)
	}
	more := len(out) > limit
	if more {
		out = out[:limit]
	}
	return out, more, rows.Err()
}

// ReplayEvent queues a fresh delivery of an old event, to one endpoint or to all matching ones.
func (s *Store) ReplayEvent(ctx context.Context, eventID, endpointID string) (int, error) {
	ev, err := s.GetEvent(ctx, eventID)
	if err != nil {
		return 0, err
	}
	if endpointID != "" {
		if _, err := s.GetEndpoint(ctx, endpointID); err != nil {
			return 0, err
		}
	}
	tag, err := s.pool.Exec(ctx, fanOut, ev.ID, ev.Type, endpointID)
	if err != nil {
		return 0, err
	}
	return int(tag.RowsAffected()), nil
}

const deliveryCols = `d.id, d.event_id, ev.type, d.endpoint_id, d.status, d.attempts,
	CASE WHEN d.status = 'pending' THEN d.next_attempt_at END, d.last_status_code, d.last_error, d.created_at, d.updated_at`

func scanDelivery(row pgx.Row) (*Delivery, error) {
	d := &Delivery{Object: "delivery"}
	err := row.Scan(&d.ID, &d.EventID, &d.EventType, &d.EndpointID, &d.Status, &d.Attempts, &d.NextAttemptAt,
		&d.LastStatusCode, &d.LastError, &d.CreatedAt, &d.UpdatedAt)
	return d, err
}

// DeliveryFilter narrows ListDeliveries.
type DeliveryFilter struct {
	Event, Endpoint, Status, StartingAfter string
	Limit                                  int
}

// ListDeliveries pages through deliveries newest first.
func (s *Store) ListDeliveries(ctx context.Context, f DeliveryFilter) ([]*Delivery, bool, error) {
	rows, err := s.pool.Query(ctx, `SELECT `+deliveryCols+` FROM deliveries d JOIN events ev ON ev.id = d.event_id
		WHERE ($2 = '' OR d.event_id = $2) AND ($3 = '' OR d.endpoint_id = $3) AND ($4 = '' OR d.status = $4)
		  AND ($5 = '' OR d.seq < (SELECT seq FROM deliveries WHERE id = $5))
		ORDER BY d.seq DESC LIMIT $1`, f.Limit+1, f.Event, f.Endpoint, f.Status, f.StartingAfter)
	if err != nil {
		return nil, false, err
	}
	defer rows.Close()
	out := []*Delivery{}
	for rows.Next() {
		d, err := scanDelivery(rows)
		if err != nil {
			return nil, false, err
		}
		out = append(out, d)
	}
	more := len(out) > f.Limit
	if more {
		out = out[:f.Limit]
	}
	return out, more, rows.Err()
}

// GetDelivery returns a delivery with its full attempt log.
func (s *Store) GetDelivery(ctx context.Context, id string) (*Delivery, error) {
	d, err := scanDelivery(s.pool.QueryRow(ctx, `SELECT `+deliveryCols+` FROM deliveries d JOIN events ev ON ev.id = d.event_id WHERE d.id=$1`, id))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, apierr.NotFound("delivery", id)
	}
	if err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `SELECT attempt, status_code, error, duration_ms, response_body, created_at
		FROM attempts WHERE delivery_id=$1 ORDER BY id`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	d.AttemptLog = []Attempt{}
	for rows.Next() {
		var a Attempt
		if err := rows.Scan(&a.Attempt, &a.StatusCode, &a.Error, &a.DurationMS, &a.ResponseBody, &a.CreatedAt); err != nil {
			return nil, err
		}
		d.AttemptLog = append(d.AttemptLog, a)
	}
	return d, rows.Err()
}

// RetryDelivery puts a finished delivery back in the queue with a fresh retry budget.
func (s *Store) RetryDelivery(ctx context.Context, id string) (*Delivery, error) {
	tag, err := s.pool.Exec(ctx, `UPDATE deliveries SET status='pending', attempts=0, next_attempt_at=now(), updated_at=now()
		WHERE id=$1 AND status <> 'pending'`, id)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() == 0 {
		d, err := s.GetDelivery(ctx, id)
		if err != nil {
			return nil, err
		}
		return nil, apierr.Conflict("delivery_pending", "delivery %s is already pending (next attempt %s)", id, d.NextAttemptAt.Format(time.RFC3339))
	}
	return s.GetDelivery(ctx, id)
}
