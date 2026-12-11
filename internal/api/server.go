// Package api is the HTTP layer: auth, rate limiting, idempotency, JSON handlers and the demo dashboard.
package api

import (
	"bytes"
	"context"
	"crypto/subtle"
	"encoding/json"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Shashwat-tank/hookpost/internal/apierr"
	"github.com/Shashwat-tank/hookpost/internal/delivery"
	"github.com/Shashwat-tank/hookpost/internal/ratelimit"
	"github.com/Shashwat-tank/hookpost/internal/store"
)

func conflict(msg string) *apierr.Error {
	return &apierr.Error{Status: http.StatusConflict, Type: "idempotency_error", Code: "request_in_progress", Message: msg}
}

// Config wires the server together.
type Config struct {
	Pool    *pgxpool.Pool
	Store   *delivery.Store
	APIKeys []string
	Limiter *ratelimit.Limiter
	Log     *slog.Logger
	Demo    *Demo // nil unless demo mode is on
}

// Server is the HTTP handler.
type Server struct {
	cfg Config
	mux *http.ServeMux
}

// New builds the router.
func New(cfg Config) *Server {
	s := &Server{cfg: cfg, mux: http.NewServeMux()}
	m := s.mux

	m.HandleFunc("GET /healthz", s.health)

	m.Handle("POST /v1/events", s.write(s.createEvent))
	m.Handle("GET /v1/events", s.read(s.listEvents))
	m.Handle("GET /v1/events/{id}", s.read(s.getEvent))
	m.Handle("POST /v1/events/{id}/replay", s.write(s.replayEvent))

	m.Handle("POST /v1/endpoints", s.write(s.createEndpoint))
	m.Handle("GET /v1/endpoints", s.read(s.listEndpoints))
	m.Handle("GET /v1/endpoints/{id}", s.read(s.getEndpoint))
	m.Handle("PATCH /v1/endpoints/{id}", s.read(s.updateEndpoint))
	m.Handle("DELETE /v1/endpoints/{id}", s.read(s.deleteEndpoint))
	m.Handle("POST /v1/endpoints/{id}/rotate_secret", s.write(s.rotateSecret))

	m.Handle("GET /v1/deliveries", s.read(s.listDeliveries))
	m.Handle("GET /v1/deliveries/{id}", s.read(s.getDelivery))
	m.Handle("POST /v1/deliveries/{id}/retry", s.write(s.retryDelivery))

	m.Handle("GET /v1/stats", s.read(s.stats))

	if cfg.Demo != nil {
		cfg.Demo.routes(m)
	}
	return s
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	rec := &statusWriter{ResponseWriter: w, status: http.StatusOK}
	w.Header().Set("Request-Id", store.NewID("req"))
	defer func() {
		if p := recover(); p != nil {
			s.cfg.Log.Error("panic", "path", r.URL.Path, "panic", p)
			writeError(rec, nil)
		}
		if r.URL.Path != "/healthz" && !strings.HasPrefix(r.URL.Path, "/demo/sinks/") {
			s.cfg.Log.Info("request", "method", r.Method, "path", r.URL.Path, "status", rec.status, "ms", time.Since(start).Milliseconds())
		}
	}()
	s.mux.ServeHTTP(rec, r)
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusWriter) WriteHeader(code int) { w.status = code; w.ResponseWriter.WriteHeader(code) }

type ctxKey int

const (
	keyAPIKey ctxKey = iota
	keyBody
)

func apiKeyFrom(ctx context.Context) string { s, _ := ctx.Value(keyAPIKey).(string); return s }
func bodyFrom(ctx context.Context) []byte   { b, _ := ctx.Value(keyBody).([]byte); return b }

// read wraps a handler with auth, rate limiting and body buffering.
func (s *Server) read(h http.HandlerFunc) http.Handler { return s.authed(h) }

// write additionally makes the handler idempotent when the client sends an Idempotency-Key.
func (s *Server) write(h http.HandlerFunc) http.Handler { return s.authed(idempotent(s.cfg.Pool, h)) }

func (s *Server) authed(next http.HandlerFunc) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key, hasBearer := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !hasBearer || !s.validKey(key) {
			w.Header().Set("WWW-Authenticate", `Bearer realm="hookpost"`)
			writeError(w, &apierr.Error{Status: http.StatusUnauthorized, Type: "authentication_error", Code: "invalid_api_key",
				Message: "provide a valid API key as 'Authorization: Bearer <key>'"})
			return
		}
		if s.cfg.Limiter != nil {
			res := s.cfg.Limiter.Allow(key + "|" + clientIP(r))
			w.Header().Set("RateLimit-Remaining", strconv.Itoa(res.Remaining))
			if !res.Allowed {
				w.Header().Set("Retry-After", strconv.Itoa(int(res.RetryAfter.Seconds())+1))
				writeError(w, &apierr.Error{Status: http.StatusTooManyRequests, Type: "rate_limit_error", Code: "rate_limited",
					Message: "too many requests; retry after the Retry-After interval"})
				return
			}
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 256<<10+1))
		if err != nil {
			writeError(w, apierr.BadRequest("could not read request body"))
			return
		}
		if len(body) > 256<<10 {
			writeError(w, &apierr.Error{Status: http.StatusRequestEntityTooLarge, Type: "invalid_request_error", Code: "body_too_large", Message: "request body is limited to 256 KiB"})
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		ctx := context.WithValue(context.WithValue(r.Context(), keyAPIKey, key), keyBody, body)
		next(w, r.WithContext(ctx))
	})
}

func (s *Server) validKey(key string) bool {
	if key == "" {
		return false
	}
	ok := false
	for _, k := range s.cfg.APIKeys { // check every key so timing doesn't reveal which one matched
		if subtle.ConstantTimeCompare([]byte(k), []byte(key)) == 1 {
			ok = true
		}
	}
	return ok
}

// clientIP uses the first X-Forwarded-For hop (set by the hosting load balancer), else the socket address.
func clientIP(r *http.Request) string {
	if f := r.Header.Get("X-Forwarded-For"); f != "" {
		ip, _, _ := strings.Cut(f, ",")
		return strings.TrimSpace(ip)
	}
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	_ = enc.Encode(v)
}

func writeError(w http.ResponseWriter, err error) {
	e, ok := apierr.As(err)
	if !ok {
		e = &apierr.Error{Status: http.StatusInternalServerError, Type: "api_error", Code: "internal", Message: "internal server error"}
	}
	writeJSON(w, e.Status, map[string]any{"error": e})
}

func decode(r *http.Request, v any) error {
	body := bodyFrom(r.Context())
	if len(bytes.TrimSpace(body)) == 0 {
		return nil
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return apierr.BadRequest("invalid JSON body: %s", err.Error())
	}
	return nil
}

func limit(r *http.Request) int {
	n, err := strconv.Atoi(r.URL.Query().Get("limit"))
	if err != nil || n <= 0 {
		return 20
	}
	return min(n, 100)
}

type list struct {
	Object  string `json:"object"`
	Data    any    `json:"data"`
	HasMore bool   `json:"has_more"`
}

func (s *Server) health(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := s.cfg.Pool.Ping(ctx); err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "db_unavailable"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}
