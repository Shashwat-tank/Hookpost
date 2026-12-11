package delivery

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Shashwat-tank/hookpost/internal/store"
	"github.com/Shashwat-tank/hookpost/pkg/signature"
)

// Headers sent with every delivery, besides the signature.
const (
	HeaderEventID    = "Hookpost-Event-Id"
	HeaderEventType  = "Hookpost-Event-Type"
	HeaderDeliveryID = "Hookpost-Delivery-Id"
	HeaderAttempt    = "Hookpost-Attempt"
)

// Dispatcher sends pending deliveries. Any number of dispatchers, in any number of processes,
// can run against one database: rows are claimed with FOR UPDATE SKIP LOCKED and leased by
// pushing next_attempt_at forward, so a crashed worker's claim simply expires and is retried.
// Delivery is at-least-once; receivers dedupe on the Hookpost-Event-Id header.
type Dispatcher struct {
	Pool         *pgxpool.Pool
	Client       *http.Client
	Batch        int           // deliveries claimed per tick
	MaxAttempts  int           // attempts before a delivery is marked failed
	BaseBackoff  time.Duration // wait after the first failure; doubles each time
	MaxBackoff   time.Duration
	Lease        time.Duration // how long a claim lasts before another worker may take it
	Interval     time.Duration // poll interval when idle
	DisableAfter int           // consecutive failed attempts before an endpoint is disabled (0 = never)
	Log          *slog.Logger
}

// NewDispatcher returns a Dispatcher with production defaults. With allowPrivate false the
// HTTP client refuses to connect to loopback, private and link-local addresses (SSRF guard).
func NewDispatcher(pool *pgxpool.Pool, allowPrivate bool, log *slog.Logger) *Dispatcher {
	return &Dispatcher{
		Pool:         pool,
		Client:       NewClient(allowPrivate),
		Batch:        25,
		MaxAttempts:  8,
		BaseBackoff:  10 * time.Second,
		MaxBackoff:   time.Hour,
		Lease:        time.Minute,
		Interval:     time.Second,
		DisableAfter: 20,
		Log:          log,
	}
}

// ErrBlockedAddress is returned when an endpoint URL resolves to a non-public address.
var ErrBlockedAddress = errors.New("destination address is not public")

// NewClient returns the HTTP client used for deliveries: short timeouts, no redirects, no proxy
// (a proxy would bypass the address check), and unless allowPrivate, no connections to internal
// networks. The check runs on the resolved IP at dial time, so DNS tricks can't get around it.
func NewClient(allowPrivate bool) *http.Client {
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	if !allowPrivate {
		dialer.Control = func(_, address string, _ syscall.RawConn) error {
			host, _, err := net.SplitHostPort(address)
			if err != nil {
				return err
			}
			ip := net.ParseIP(host)
			if ip == nil || ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() ||
				ip.IsUnspecified() || ip.IsMulticast() || ip.IsInterfaceLocalMulticast() {
				return ErrBlockedAddress
			}
			return nil
		}
	}
	return &http.Client{
		Timeout:       10 * time.Second,
		Transport:     &http.Transport{DialContext: dialer.DialContext, MaxIdleConnsPerHost: 8, ResponseHeaderTimeout: 10 * time.Second},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// Backoff returns the wait before retry number attempt (1-based): exponential from base,
// capped at max, with ±20% jitter so failing endpoints don't get synchronized retry storms.
func Backoff(attempt int, base, max time.Duration) time.Duration {
	d := base
	for i := 1; i < attempt && d < max; i++ {
		d *= 2
	}
	if d > max {
		d = max
	}
	return time.Duration(float64(d) * (0.8 + 0.4*rand.Float64()))
}

// Run delivers due webhooks until ctx is canceled.
func (d *Dispatcher) Run(ctx context.Context) {
	t := time.NewTicker(d.Interval)
	defer t.Stop()
	for {
		n, err := d.Tick(ctx)
		if err != nil && ctx.Err() == nil {
			d.Log.Error("dispatcher tick", "err", err)
		}
		if n == d.Batch && err == nil {
			continue // probably more due; don't wait for the ticker
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

type job struct {
	id       string
	attempts int
	event    Event
	endpoint string
	url      string
	secrets  []string
}

// Tick claims one batch of due deliveries, sends them concurrently and records each result.
// It returns how many it attempted.
func (d *Dispatcher) Tick(ctx context.Context) (int, error) {
	rows, err := d.Pool.Query(ctx, `
		WITH due AS (
			SELECT dl.id FROM deliveries dl JOIN endpoints ep ON ep.id = dl.endpoint_id
			WHERE dl.status = 'pending' AND dl.next_attempt_at <= now() AND ep.enabled
			ORDER BY dl.next_attempt_at LIMIT $1
			FOR UPDATE OF dl SKIP LOCKED)
		UPDATE deliveries dl
		SET attempts = dl.attempts + 1, next_attempt_at = now() + make_interval(secs => $2), updated_at = now()
		FROM due, events ev, endpoints ep
		WHERE dl.id = due.id AND ev.id = dl.event_id AND ep.id = dl.endpoint_id
		RETURNING dl.id, dl.attempts, ev.id, ev.type, ev.payload, ev.created_at, ep.id, ep.url, ep.secret,
			CASE WHEN ep.previous_secret_expires_at > now() THEN ep.previous_secret END`,
		d.Batch, d.Lease.Seconds())
	if err != nil {
		return 0, err
	}
	var jobs []job
	for rows.Next() {
		var j job
		var secret string
		var prev *string
		j.event.Object = "event"
		if err := rows.Scan(&j.id, &j.attempts, &j.event.ID, &j.event.Type, &j.event.Data, &j.event.CreatedAt,
			&j.endpoint, &j.url, &secret, &prev); err != nil {
			rows.Close()
			return 0, err
		}
		j.secrets = []string{secret}
		if prev != nil {
			j.secrets = append(j.secrets, *prev)
		}
		jobs = append(jobs, j)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, err
	}

	var wg sync.WaitGroup
	for _, j := range jobs {
		wg.Add(1)
		go func(j job) {
			defer wg.Done()
			res := d.send(ctx, j)
			// Record even if ctx was canceled mid-flight, so the attempt isn't lost.
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if err := d.record(rctx, j, res); err != nil {
				d.Log.Error("record attempt", "delivery", j.id, "err", err)
			}
		}(j)
	}
	wg.Wait()
	return len(jobs), nil
}

type result struct {
	code     int
	err      error
	duration time.Duration
	body     string
}

func (d *Dispatcher) send(ctx context.Context, j job) result {
	body, err := json.Marshal(j.event)
	if err != nil {
		return result{err: err}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, j.url, bytes.NewReader(body))
	if err != nil {
		return result{err: err}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("User-Agent", "Hookpost/1.0 (+https://github.com/Shashwat-tank/hookpost)")
	req.Header.Set(HeaderEventID, j.event.ID)
	req.Header.Set(HeaderEventType, j.event.Type)
	req.Header.Set(HeaderDeliveryID, j.id)
	req.Header.Set(HeaderAttempt, strconv.Itoa(j.attempts))
	req.Header.Set(signature.Header, signature.Sign(time.Now(), body, j.secrets...))

	start := time.Now()
	resp, err := d.Client.Do(req)
	if err != nil {
		return result{err: err, duration: time.Since(start)}
	}
	defer resp.Body.Close()
	snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	res := result{code: resp.StatusCode, duration: time.Since(start), body: strings.ToValidUTF8(string(snippet), "")}
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		res.err = fmt.Errorf("endpoint returned HTTP %d", resp.StatusCode)
	}
	return res
}

func (d *Dispatcher) record(ctx context.Context, j job, res result) error {
	var code *int
	if res.code != 0 {
		code = &res.code
	}
	msg := ""
	if res.err != nil {
		msg = res.err.Error()
		if len(msg) > 300 {
			msg = msg[:300]
		}
	}
	return store.InTx(ctx, d.Pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO attempts (delivery_id, attempt, status_code, error, duration_ms, response_body)
			VALUES ($1, (SELECT count(*) + 1 FROM attempts WHERE delivery_id = $1), $2, $3, $4, $5)`,
			j.id, code, msg, res.duration.Milliseconds(), res.body); err != nil {
			return err
		}
		if res.err == nil {
			if _, err := tx.Exec(ctx, `UPDATE deliveries SET status='succeeded', last_status_code=$2, last_error='', updated_at=now() WHERE id=$1`,
				j.id, code); err != nil {
				return err
			}
			_, err := tx.Exec(ctx, `UPDATE endpoints SET consecutive_failures=0, last_success_at=now() WHERE id=$1`, j.endpoint)
			return err
		}

		if j.attempts >= d.MaxAttempts {
			if _, err := tx.Exec(ctx, `UPDATE deliveries SET status='failed', last_status_code=$2, last_error=$3, updated_at=now() WHERE id=$1`,
				j.id, code, msg); err != nil {
				return err
			}
		} else {
			wait := Backoff(j.attempts, d.BaseBackoff, d.MaxBackoff)
			if _, err := tx.Exec(ctx, `UPDATE deliveries SET last_status_code=$2, last_error=$3,
				next_attempt_at = now() + make_interval(secs => $4), updated_at=now() WHERE id=$1`, j.id, code, msg, wait.Seconds()); err != nil {
				return err
			}
		}
		// Circuit breaker: an endpoint that keeps failing is switched off instead of being hammered.
		// Its pending deliveries stay queued and resume when it is re-enabled.
		var failures int
		var enabled bool
		if err := tx.QueryRow(ctx, `UPDATE endpoints SET consecutive_failures = consecutive_failures + 1 WHERE id=$1
			RETURNING consecutive_failures, enabled`, j.endpoint).Scan(&failures, &enabled); err != nil {
			return err
		}
		if d.DisableAfter > 0 && failures >= d.DisableAfter && enabled {
			d.Log.Warn("disabling endpoint", "endpoint", j.endpoint, "consecutive_failures", failures)
			_, err := tx.Exec(ctx, `UPDATE endpoints SET enabled=FALSE, disabled_reason=$2, updated_at=now() WHERE id=$1`,
				j.endpoint, fmt.Sprintf("auto-disabled after %d consecutive failed attempts", failures))
			return err
		}
		return nil
	})
}
