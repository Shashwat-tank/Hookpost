package delivery

import (
	"context"
	"time"
)

// Stats summarizes the last 24 hours of traffic.
type Stats struct {
	Window          string           `json:"window"`
	Events          int64            `json:"events"`
	Deliveries      map[string]int64 `json:"deliveries"`
	Attempts        int64            `json:"attempts"`
	AttemptSuccess  float64          `json:"attempt_success_rate"`
	FirstTrySuccess float64          `json:"first_attempt_success_rate"`
	LatencyP50MS    float64          `json:"latency_p50_ms"`
	LatencyP95MS    float64          `json:"latency_p95_ms"`
	Endpoints       []EndpointHealth `json:"endpoints"`
}

// EndpointHealth is per-endpoint success over the window.
type EndpointHealth struct {
	ID                  string  `json:"id"`
	Attempts            int64   `json:"attempts"`
	SuccessRate         float64 `json:"success_rate"`
	Pending             int64   `json:"pending"`
	ConsecutiveFailures int     `json:"consecutive_failures"`
	Enabled             bool    `json:"enabled"`
}

// Stats computes delivery health for the last 24 hours.
func (s *Store) Stats(ctx context.Context) (*Stats, error) {
	st := &Stats{Window: "24h", Deliveries: map[string]int64{"pending": 0, "succeeded": 0, "failed": 0}, Endpoints: []EndpointHealth{}}
	since := time.Now().Add(-24 * time.Hour)

	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM events WHERE created_at > $1`, since).Scan(&st.Events); err != nil {
		return nil, err
	}
	rows, err := s.pool.Query(ctx, `SELECT status, count(*) FROM deliveries WHERE created_at > $1 GROUP BY status`, since)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var k string
		var n int64
		if err := rows.Scan(&k, &n); err != nil {
			rows.Close()
			return nil, err
		}
		st.Deliveries[k] = n
	}
	rows.Close()

	err = s.pool.QueryRow(ctx, `SELECT count(*),
			COALESCE(avg(CASE WHEN status_code BETWEEN 200 AND 299 THEN 1.0 ELSE 0.0 END), 0),
			COALESCE(avg(CASE WHEN status_code BETWEEN 200 AND 299 THEN 1.0 ELSE 0.0 END) FILTER (WHERE attempt = 1), 0),
			COALESCE(percentile_cont(0.5) WITHIN GROUP (ORDER BY duration_ms), 0),
			COALESCE(percentile_cont(0.95) WITHIN GROUP (ORDER BY duration_ms), 0)
		FROM attempts WHERE created_at > $1`, since).
		Scan(&st.Attempts, &st.AttemptSuccess, &st.FirstTrySuccess, &st.LatencyP50MS, &st.LatencyP95MS)
	if err != nil {
		return nil, err
	}

	rows, err = s.pool.Query(ctx, `SELECT e.id, e.enabled, e.consecutive_failures,
			count(a.id),
			COALESCE(avg(CASE WHEN a.status_code BETWEEN 200 AND 299 THEN 1.0 ELSE 0.0 END), 0),
			(SELECT count(*) FROM deliveries p WHERE p.endpoint_id = e.id AND p.status = 'pending')
		FROM endpoints e
		LEFT JOIN deliveries d ON d.endpoint_id = e.id
		LEFT JOIN attempts a ON a.delivery_id = d.id AND a.created_at > $1
		GROUP BY e.id, e.enabled, e.consecutive_failures, e.seq ORDER BY e.seq DESC`, since)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var h EndpointHealth
		if err := rows.Scan(&h.ID, &h.Enabled, &h.ConsecutiveFailures, &h.Attempts, &h.SuccessRate, &h.Pending); err != nil {
			return nil, err
		}
		st.Endpoints = append(st.Endpoints, h)
	}
	return st, rows.Err()
}
