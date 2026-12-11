package api

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"html/template"
	"io"
	"math/rand/v2"
	"net/http"
	"sync"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Shashwat-tank/hookpost/internal/delivery"
	"github.com/Shashwat-tank/hookpost/internal/store"
	"github.com/Shashwat-tank/hookpost/pkg/signature"
)

//go:embed dashboard.html
var dashboardHTML string

var dashboardTmpl = template.Must(template.New("dash").Parse(dashboardHTML))

// demoSinks are receivers built into the server so the public demo has somewhere to deliver.
var demoSinks = []struct {
	id, mode, desc string
	filters        []string
}{
	{"ep_demo_reliable", "reliable", "Demo receiver: always answers 200", []string{"*"}},
	{"ep_demo_flaky", "flaky", "Demo receiver: fails ~40% of requests", []string{"order.*", "customer.*"}},
	{"ep_demo_down", "down", "Demo receiver: always 503 (watch the circuit breaker)", []string{"invoice.*"}},
}

// Demo serves the public dashboard and the demo receivers.
type Demo struct {
	Key   string
	store *delivery.Store

	mu   sync.Mutex
	hits []sinkHit
}

type sinkHit struct {
	Endpoint   string    `json:"endpoint"`
	EventID    string    `json:"event"`
	Type       string    `json:"type"`
	Attempt    string    `json:"attempt"`
	Verified   bool      `json:"verified"`
	Responded  int       `json:"responded"`
	ReceivedAt time.Time `json:"received_at"`
}

// SetupDemo registers the demo receivers (pointing at publicURL) and seeds a few events once.
func SetupDemo(ctx context.Context, pool *pgxpool.Pool, st *delivery.Store, key, publicURL string) (*Demo, error) {
	for _, s := range demoSinks {
		url := fmt.Sprintf("%s/demo/sinks/%s/%s", publicURL, s.mode, s.id)
		if _, err := pool.Exec(ctx, `INSERT INTO endpoints (id, url, description, event_types, secret) VALUES ($1,$2,$3,$4,$5)
			ON CONFLICT (id) DO UPDATE SET url = EXCLUDED.url`, s.id, url, s.desc, s.filters, store.NewID("whsec")); err != nil {
			return nil, err
		}
	}
	var n int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM events`).Scan(&n); err != nil {
		return nil, err
	}
	if n == 0 {
		for _, e := range []struct{ typ, data string }{
			{"customer.created", `{"customer":"cus_1042","email":"ada@example.com"}`},
			{"order.created", `{"order":"ord_5001","amount":4999,"currency":"usd"}`},
			{"order.paid", `{"order":"ord_5001","amount":4999,"currency":"usd"}`},
			{"invoice.finalized", `{"invoice":"in_778","amount_due":12000}`},
		} {
			if _, err := st.CreateEvent(ctx, e.typ, json.RawMessage(e.data)); err != nil {
				return nil, err
			}
		}
	}
	return &Demo{Key: key, store: st}, nil
}

func (d *Demo) isDemoEndpoint(id string) bool {
	for _, s := range demoSinks {
		if s.id == id {
			return true
		}
	}
	return false
}

func (d *Demo) routes(m *http.ServeMux) {
	m.HandleFunc("GET /{$}", d.dashboard)
	m.HandleFunc("POST /demo/sinks/{mode}/{id}", d.sink)
	m.HandleFunc("GET /demo/sinks", d.sinkLog)
}

func (d *Demo) dashboard(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_ = dashboardTmpl.Execute(w, map[string]string{"Key": d.Key})
}

// sink does what a real receiver should: verify the signature, then answer quickly.
func (d *Demo) sink(w http.ResponseWriter, r *http.Request) {
	id, mode := r.PathValue("id"), r.PathValue("mode")
	body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	if err != nil || !d.isDemoEndpoint(id) {
		http.Error(w, "unknown receiver", http.StatusNotFound)
		return
	}
	hit := sinkHit{Endpoint: id, ReceivedAt: time.Now().UTC(), Attempt: r.Header.Get(delivery.HeaderAttempt)}
	var ev struct {
		ID   string `json:"id"`
		Type string `json:"type"`
	}
	_ = json.Unmarshal(body, &ev)
	hit.EventID, hit.Type = ev.ID, ev.Type

	secrets, err := d.store.Secrets(r.Context(), id)
	if err == nil {
		for _, s := range secrets {
			if signature.Verify(r.Header.Get(signature.Header), s, body, 5*time.Minute, time.Now()) == nil {
				hit.Verified = true
			}
		}
	}
	msg := "ok"
	switch {
	case !hit.Verified:
		hit.Responded, msg = http.StatusBadRequest, "signature verification failed"
	case mode == "down":
		hit.Responded, msg = http.StatusServiceUnavailable, "receiver is down for maintenance"
	case mode == "flaky" && rand.Float64() < 0.4:
		hit.Responded, msg = []int{500, 502, 503}[rand.IntN(3)], "upstream hiccup, try again"
	default:
		hit.Responded = http.StatusOK
	}
	d.mu.Lock()
	d.hits = append([]sinkHit{hit}, d.hits...)
	if len(d.hits) > 50 {
		d.hits = d.hits[:50]
	}
	d.mu.Unlock()
	writeJSON(w, hit.Responded, map[string]any{"received": ev.ID, "verified": hit.Verified, "message": msg})
}

func (d *Demo) sinkLog(w http.ResponseWriter, _ *http.Request) {
	d.mu.Lock()
	out := append([]sinkHit{}, d.hits...)
	d.mu.Unlock()
	writeJSON(w, http.StatusOK, list{Object: "list", Data: out})
}
