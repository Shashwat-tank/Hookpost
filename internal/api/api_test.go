package api_test

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/Shashwat-tank/hookpost/internal/api"
	"github.com/Shashwat-tank/hookpost/internal/delivery"
	"github.com/Shashwat-tank/hookpost/internal/ratelimit"
	"github.com/Shashwat-tank/hookpost/internal/testdb"
)

const key = "sk_test_123"

type client struct {
	t   *testing.T
	url string
}

func setup(t *testing.T, limiter *ratelimit.Limiter, demo bool) *client {
	t.Helper()
	pool := testdb.Open(t)
	st := delivery.NewStore(pool)
	cfg := api.Config{Pool: pool, Store: st, APIKeys: []string{key}, Limiter: limiter, Log: slog.New(slog.NewTextHandler(io.Discard, nil))}
	if demo {
		d, err := api.SetupDemo(context.Background(), pool, st, "sk_test_demo", "https://demo.example")
		if err != nil {
			t.Fatal(err)
		}
		cfg.Demo = d
		cfg.APIKeys = append(cfg.APIKeys, "sk_test_demo")
	}
	srv := httptest.NewServer(api.New(cfg))
	t.Cleanup(srv.Close)
	return &client{t: t, url: srv.URL}
}

type resp struct {
	status int
	header http.Header
	body   map[string]any
	raw    string
}

func (c *client) do(method, path, body string, headers ...string) resp {
	c.t.Helper()
	req, _ := http.NewRequest(method, c.url+path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer "+key)
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	out := resp{status: res.StatusCode, header: res.Header, raw: string(raw)}
	_ = json.Unmarshal(raw, &out.body)
	return out
}

func (r resp) errCode() string {
	e, _ := r.body["error"].(map[string]any)
	s, _ := e["code"].(string)
	return s
}

func (r resp) count() int {
	d, _ := r.body["data"].([]any)
	return len(d)
}

func TestAuth(t *testing.T) {
	c := setup(t, nil, false)
	for _, h := range []string{"", "Bearer sk_wrong", "sk_test_123"} {
		req, _ := http.NewRequest("GET", c.url+"/v1/events", nil)
		if h != "" {
			req.Header.Set("Authorization", h)
		}
		res, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		res.Body.Close()
		if res.StatusCode != 401 {
			t.Errorf("Authorization %q: got %d, want 401", h, res.StatusCode)
		}
	}
	if r := c.do("GET", "/v1/events", ""); r.status != 200 {
		t.Fatalf("good key: %d", r.status)
	}
}

func TestEndpointAndEventFlow(t *testing.T) {
	c := setup(t, nil, false)
	r := c.do("POST", "/v1/endpoints", `{"url":"https://example.com/hooks","description":"orders","event_types":["order.*"]}`)
	if r.status != 201 || !strings.HasPrefix(r.body["secret"].(string), "whsec_") {
		t.Fatalf("create endpoint: %d %s", r.status, r.raw)
	}
	ep := r.body["id"].(string)
	if r := c.do("GET", "/v1/endpoints/"+ep, ""); r.body["secret"] != nil {
		t.Fatal("secret leaked on GET")
	}

	r = c.do("POST", "/v1/events", `{"type":"order.paid","data":{"order":"ord_1"}}`)
	if r.status != 202 || r.body["deliveries_queued"] != float64(1) {
		t.Fatalf("create event: %d %s", r.status, r.raw)
	}
	ev := r.body["id"].(string)
	if r := c.do("POST", "/v1/events", `{"type":"invoice.paid","data":{}}`); r.body["deliveries_queued"] != float64(0) {
		t.Fatalf("filter ignored: %s", r.raw)
	}

	r = c.do("GET", "/v1/deliveries?event="+ev, "")
	if r.count() != 1 {
		t.Fatalf("deliveries: %s", r.raw)
	}
	dlv := r.body["data"].([]any)[0].(map[string]any)["id"].(string)
	if r := c.do("GET", "/v1/deliveries/"+dlv, ""); r.body["status"] != "pending" {
		t.Fatalf("delivery: %s", r.raw)
	}
	if r := c.do("POST", "/v1/deliveries/"+dlv+"/retry", ""); r.status != 409 || r.errCode() != "delivery_pending" {
		t.Fatalf("retry pending: %d %s", r.status, r.raw)
	}
	if r := c.do("POST", "/v1/events/"+ev+"/replay", `{"endpoint":"`+ep+`"}`); r.body["deliveries_queued"] != float64(1) {
		t.Fatalf("replay: %s", r.raw)
	}

	r = c.do("PATCH", "/v1/endpoints/"+ep, `{"enabled":false}`)
	if r.body["enabled"] != false || r.body["disabled_reason"] != "disabled by user" {
		t.Fatalf("disable: %s", r.raw)
	}
	r = c.do("POST", "/v1/endpoints/"+ep+"/rotate_secret", "")
	if r.status != 200 || r.body["secret"] == nil {
		t.Fatalf("rotate: %s", r.raw)
	}
	if r := c.do("GET", "/v1/stats", ""); r.body["events"] != float64(2) {
		t.Fatalf("stats: %s", r.raw)
	}
	if r := c.do("DELETE", "/v1/endpoints/"+ep, ""); r.body["deleted"] != true {
		t.Fatalf("delete: %s", r.raw)
	}
	if r := c.do("GET", "/v1/endpoints/"+ep, ""); r.status != 404 {
		t.Fatalf("deleted endpoint still found: %d", r.status)
	}
}

func TestErrors(t *testing.T) {
	c := setup(t, nil, false)
	cases := []struct {
		method, path, body string
		status             int
		code               string
	}{
		{"POST", "/v1/endpoints", `{"url":"ftp://x"}`, 400, "parameter_invalid"},
		{"POST", "/v1/endpoints", `{"url":"https://x.com","nope":1}`, 400, "bad_request"},
		{"POST", "/v1/events", `{"type":"Bad Type"}`, 400, "parameter_invalid"},
		{"POST", "/v1/events", `{not json`, 400, "bad_request"},
		{"GET", "/v1/events/evt_missing", "", 404, "resource_missing"},
		{"GET", "/v1/endpoints/ep_missing", "", 404, "resource_missing"},
		{"PATCH", "/v1/endpoints/ep_missing", `{"enabled":true}`, 404, "resource_missing"},
		{"POST", "/v1/deliveries/dlv_missing/retry", "", 404, "resource_missing"},
	}
	for _, tc := range cases {
		r := c.do(tc.method, tc.path, tc.body)
		if r.status != tc.status || r.errCode() != tc.code {
			t.Errorf("%s %s %s: got %d %q, want %d %q", tc.method, tc.path, tc.body, r.status, r.errCode(), tc.status, tc.code)
		}
	}
}

func TestIdempotentEventCreation(t *testing.T) {
	c := setup(t, nil, false)
	body := `{"type":"order.paid","data":{"order":"ord_42"}}`
	first := c.do("POST", "/v1/events", body, "Idempotency-Key", "order-42-paid")
	second := c.do("POST", "/v1/events", body, "Idempotency-Key", "order-42-paid")
	if first.status != 202 || second.status != 202 || first.body["id"] != second.body["id"] {
		t.Fatalf("retry created a second event: %s / %s", first.raw, second.raw)
	}
	if second.header.Get("Idempotent-Replayed") != "true" || first.header.Get("Idempotent-Replayed") != "" {
		t.Fatal("Idempotent-Replayed header wrong")
	}
	if r := c.do("GET", "/v1/events", ""); r.count() != 1 {
		t.Fatalf("want 1 event, got %d", r.count())
	}
	reused := c.do("POST", "/v1/events", strings.Replace(body, "42", "43", 1), "Idempotency-Key", "order-42-paid")
	if reused.status != 422 || reused.errCode() != "idempotency_key_reused" {
		t.Fatalf("key reuse: %d %s", reused.status, reused.raw)
	}
	// 4xx responses are stored and replayed too.
	a := c.do("POST", "/v1/events", `{"type":"BAD"}`, "Idempotency-Key", "k-bad")
	b := c.do("POST", "/v1/events", `{"type":"BAD"}`, "Idempotency-Key", "k-bad")
	if a.status != 400 || b.status != 400 || b.header.Get("Idempotent-Replayed") != "true" {
		t.Fatalf("4xx replay: %d %d", a.status, b.status)
	}
}

// Many copies of one request racing with one key must create exactly one event.
func TestConcurrentIdempotentRequests(t *testing.T) {
	c := setup(t, nil, false)
	body := []byte(`{"type":"order.paid","data":{}}`)
	var wg sync.WaitGroup
	statuses := make([]int, 20)
	for i := range statuses {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			req, _ := http.NewRequest("POST", c.url+"/v1/events", bytes.NewReader(body))
			req.Header.Set("Authorization", "Bearer "+key)
			req.Header.Set("Idempotency-Key", "race")
			res, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Error(err)
				return
			}
			res.Body.Close()
			statuses[i] = res.StatusCode
		}(i)
	}
	wg.Wait()
	for _, s := range statuses {
		if s != 202 && s != 409 {
			t.Fatalf("unexpected status %d in %v", s, statuses)
		}
	}
	if r := c.do("GET", "/v1/events", ""); r.count() != 1 {
		t.Fatalf("want exactly 1 event, got %d (statuses %v)", r.count(), statuses)
	}
}

func TestPagination(t *testing.T) {
	c := setup(t, nil, false)
	for i := 0; i < 5; i++ {
		c.do("POST", "/v1/events", `{"type":"order.paid"}`)
	}
	p1 := c.do("GET", "/v1/events?limit=3", "")
	if p1.count() != 3 || p1.body["has_more"] != true {
		t.Fatalf("page 1: %s", p1.raw)
	}
	lastID := p1.body["data"].([]any)[2].(map[string]any)["id"].(string)
	p2 := c.do("GET", "/v1/events?limit=3&starting_after="+lastID, "")
	if p2.count() != 2 || p2.body["has_more"] != false {
		t.Fatalf("page 2: %s", p2.raw)
	}
}

func TestRateLimit(t *testing.T) {
	c := setup(t, ratelimit.New(1, 3), false)
	for i := 0; i < 3; i++ {
		if r := c.do("GET", "/v1/events", ""); r.status != 200 {
			t.Fatalf("request %d: %d", i, r.status)
		}
	}
	r := c.do("GET", "/v1/events", "")
	if r.status != 429 || r.errCode() != "rate_limited" || r.header.Get("Retry-After") == "" {
		t.Fatalf("want 429 with Retry-After, got %d", r.status)
	}
}

func TestDemoProtectsBuiltInEndpoints(t *testing.T) {
	c := setup(t, nil, true)
	if r := c.do("GET", "/v1/endpoints", ""); r.count() != 3 {
		t.Fatalf("demo endpoints: %s", r.raw)
	}
	if r := c.do("DELETE", "/v1/endpoints/ep_demo_reliable", ""); r.status != 400 {
		t.Fatalf("demo endpoint deleted: %d", r.status)
	}
	if r := c.do("PATCH", "/v1/endpoints/ep_demo_down", `{"url":"https://evil.example"}`); r.status != 400 {
		t.Fatalf("demo endpoint URL changed: %d", r.status)
	}
	if r := c.do("PATCH", "/v1/endpoints/ep_demo_down", `{"enabled":false}`); r.status != 200 {
		t.Fatalf("demo endpoint toggle: %d %s", r.status, r.raw)
	}
	res, err := http.Get(c.url + "/")
	if err != nil || res.StatusCode != 200 {
		t.Fatalf("dashboard: %v %v", res, err)
	}
	page, _ := io.ReadAll(res.Body)
	res.Body.Close()
	if !strings.Contains(string(page), `"sk_test_demo"`) {
		t.Fatal("dashboard missing demo key")
	}
	// A sink rejects unsigned requests.
	res, _ = http.Post(c.url+"/demo/sinks/reliable/ep_demo_reliable", "application/json", strings.NewReader(`{}`))
	if res.StatusCode != 400 {
		t.Fatalf("unsigned sink request: %d", res.StatusCode)
	}
	res.Body.Close()
}

func TestHealth(t *testing.T) {
	c := setup(t, nil, false)
	res, err := http.Get(c.url + "/healthz")
	if err != nil || res.StatusCode != 200 {
		t.Fatalf("healthz: %v %v", res, err)
	}
	res.Body.Close()
}
