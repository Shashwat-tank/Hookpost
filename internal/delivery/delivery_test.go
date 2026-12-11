package delivery_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/Shashwat-tank/hookpost/internal/apierr"
	"github.com/Shashwat-tank/hookpost/internal/delivery"
	"github.com/Shashwat-tank/hookpost/internal/testdb"
	"github.com/Shashwat-tank/hookpost/pkg/signature"
)

var ctx = context.Background()

// must unwraps a (value, error) pair; an unexpected error fails the test via panic.
func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}
	return v
}

func wantCode(t *testing.T, err error, code string) {
	t.Helper()
	if e, ok := apierr.As(err); !ok || e.Code != code {
		t.Fatalf("want error code %q, got %v", code, err)
	}
}

func dispatcher(pool *pgxpool.Pool) *delivery.Dispatcher {
	d := delivery.NewDispatcher(pool, true, slog.New(slog.NewTextHandler(io.Discard, nil)))
	d.BaseBackoff, d.MaxBackoff = time.Millisecond, time.Millisecond
	d.MaxAttempts = 4
	d.DisableAfter = 0
	return d
}

// drain runs dispatcher ticks until nothing is due for a few rounds.
func drain(t *testing.T, d *delivery.Dispatcher) {
	t.Helper()
	idle := 0
	for i := 0; i < 100 && idle < 3; i++ {
		n, err := d.Tick(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			idle++
		} else {
			idle = 0
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// receiver is a test webhook endpoint that answers with codes in order, then 200.
type receiver struct {
	*httptest.Server
	mu     sync.Mutex
	codes  []int
	calls  atomic.Int32
	bodies [][]byte
	hdrs   []http.Header
}

func newReceiver(t *testing.T, codes ...int) *receiver {
	r := &receiver{codes: codes}
	r.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		body, _ := io.ReadAll(req.Body)
		r.mu.Lock()
		r.bodies = append(r.bodies, body)
		r.hdrs = append(r.hdrs, req.Header.Clone())
		code := http.StatusOK
		if n := int(r.calls.Add(1)); n <= len(r.codes) {
			code = r.codes[n-1]
		}
		r.mu.Unlock()
		w.WriteHeader(code)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(r.Close)
	return r
}

func TestMatches(t *testing.T) {
	cases := []struct {
		filters []string
		typ     string
		want    bool
	}{
		{nil, "order.paid", true},
		{[]string{"*"}, "order.paid", true},
		{[]string{"order.paid"}, "order.paid", true},
		{[]string{"order.*"}, "order.paid", true},
		{[]string{"order.*"}, "order.refund.created", true},
		{[]string{"order.*"}, "orders.paid", false},
		{[]string{"order.*"}, "order", false},
		{[]string{"invoice.*", "order.paid"}, "order.created", false},
	}
	for _, c := range cases {
		if got := delivery.Matches(c.filters, c.typ); got != c.want {
			t.Errorf("Matches(%v, %q) = %v, want %v", c.filters, c.typ, got, c.want)
		}
	}
}

func TestBackoff(t *testing.T) {
	for attempt, want := range map[int]time.Duration{1: time.Second, 2: 2 * time.Second, 4: 8 * time.Second, 30: time.Minute} {
		for i := 0; i < 50; i++ {
			got := delivery.Backoff(attempt, time.Second, time.Minute)
			if got < want*8/10 || got > want*12/10 {
				t.Fatalf("Backoff(%d) = %s, want %s ±20%%", attempt, got, want)
			}
		}
	}
}

func TestClientBlocksPrivateAddresses(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	defer srv.Close()
	if _, err := delivery.NewClient(false).Get(srv.URL); !errors.Is(err, delivery.ErrBlockedAddress) {
		t.Fatalf("want blocked address, got %v", err)
	}
	resp, err := delivery.NewClient(true).Get(srv.URL)
	if err != nil {
		t.Fatalf("allowPrivate client failed: %v", err)
	}
	resp.Body.Close()
}

// Fan-out must respect each endpoint's filters and skip disabled endpoints, and the
// event plus its deliveries must be written together.
func TestFanOutRouting(t *testing.T) {
	st := delivery.NewStore(testdb.Open(t))
	all := must(st.CreateEndpoint(ctx, "https://a.example/hook", "", nil))
	orders := must(st.CreateEndpoint(ctx, "https://b.example/hook", "", []string{"order.*"}))
	paid := must(st.CreateEndpoint(ctx, "https://c.example/hook", "", []string{"order.paid", "invoice.*"}))
	off := must(st.CreateEndpoint(ctx, "https://d.example/hook", "", nil))
	f := false
	must(st.UpdateEndpoint(ctx, off.ID, delivery.EndpointPatch{Enabled: &f}))

	for typ, want := range map[string][]string{
		"order.paid":        {all.ID, orders.ID, paid.ID},
		"order.created":     {all.ID, orders.ID},
		"invoice.finalized": {all.ID, paid.ID},
		"customer.created":  {all.ID},
	} {
		ev := must(st.CreateEvent(ctx, typ, json.RawMessage(`{"x":1}`)))
		if *ev.Deliveries != len(want) {
			t.Errorf("%s: queued %d deliveries, want %d", typ, *ev.Deliveries, len(want))
		}
		ds, _, _ := st.ListDeliveries(ctx, delivery.DeliveryFilter{Event: ev.ID, Limit: 10})
		got := map[string]bool{}
		for _, d := range ds {
			got[d.EndpointID] = true
		}
		for _, id := range want {
			if !got[id] {
				t.Errorf("%s: no delivery to %s", typ, id)
			}
		}
	}
}

func TestValidation(t *testing.T) {
	st := delivery.NewStore(testdb.Open(t))
	for _, bad := range []string{"", "ftp://x.com", "not a url", "/relative", "https://user:pw@x.com/"} {
		_, err := st.CreateEndpoint(ctx, bad, "", nil)
		wantCode(t, err, "parameter_invalid")
	}
	for _, f := range []string{"Order.Paid", "order.*.paid", "%", "order..paid"} {
		_, err := st.CreateEndpoint(ctx, "https://x.com", "", []string{f})
		wantCode(t, err, "parameter_invalid")
	}
	for _, typ := range []string{"", "Order", "order paid", "order.*"} {
		_, err := st.CreateEvent(ctx, typ, nil)
		wantCode(t, err, "parameter_invalid")
	}
	_, err := st.CreateEvent(ctx, "order.paid", json.RawMessage(`{bad`))
	wantCode(t, err, "parameter_invalid")
	_, err = st.GetDelivery(ctx, "dlv_missing")
	wantCode(t, err, "resource_missing")
}

func TestDeliverySignedAndRetriedUntilSuccess(t *testing.T) {
	pool := testdb.Open(t)
	st := delivery.NewStore(pool)
	rcv := newReceiver(t, 500, 503)
	ep := must(st.CreateEndpoint(ctx, rcv.URL, "", nil))
	ev := must(st.CreateEvent(ctx, "order.paid", json.RawMessage(`{"order":"ord_1"}`)))

	drain(t, dispatcher(pool))

	ds, _, _ := st.ListDeliveries(ctx, delivery.DeliveryFilter{Limit: 10})
	d := must(st.GetDelivery(ctx, ds[0].ID))
	if d.Status != "succeeded" || d.Attempts != 3 || len(d.AttemptLog) != 3 {
		t.Fatalf("delivery: %+v", d)
	}
	if *d.AttemptLog[0].StatusCode != 500 || *d.AttemptLog[2].StatusCode != 200 || d.AttemptLog[2].ResponseBody != `{"ok":true}` {
		t.Fatalf("attempt log: %+v", d.AttemptLog)
	}
	h := rcv.hdrs[2]
	if err := signature.Verify(h.Get(signature.Header), ep.Secret, rcv.bodies[2], time.Minute, time.Now()); err != nil {
		t.Fatalf("receiver could not verify signature: %v", err)
	}
	if h.Get(delivery.HeaderEventID) != ev.ID || h.Get(delivery.HeaderAttempt) != "3" || h.Get(delivery.HeaderEventType) != "order.paid" {
		t.Fatalf("headers: %v", h)
	}
	var got delivery.Event
	if err := json.Unmarshal(rcv.bodies[0], &got); err != nil || got.ID != ev.ID || string(got.Data) != `{"order":"ord_1"}` {
		t.Fatalf("body: %s", rcv.bodies[0])
	}
	if e := must(st.GetEndpoint(ctx, ep.ID)); e.ConsecutiveFailures != 0 || e.LastSuccessAt == nil {
		t.Fatalf("endpoint health not reset after success: %+v", e)
	}
}

func TestDeliveryFailsAfterMaxAttemptsAndCanBeRedelivered(t *testing.T) {
	pool := testdb.Open(t)
	st := delivery.NewStore(pool)
	rcv := newReceiver(t, 502, 502, 502, 502)
	must(st.CreateEndpoint(ctx, rcv.URL, "", nil))
	must(st.CreateEvent(ctx, "order.paid", nil))
	disp := dispatcher(pool)
	drain(t, disp)

	ds, _, _ := st.ListDeliveries(ctx, delivery.DeliveryFilter{Limit: 10})
	if ds[0].Status != "failed" || ds[0].Attempts != 4 || rcv.calls.Load() != 4 {
		t.Fatalf("calls=%d delivery=%+v", rcv.calls.Load(), ds[0])
	}

	must(st.RetryDelivery(ctx, ds[0].ID))
	_, err := st.RetryDelivery(ctx, ds[0].ID)
	wantCode(t, err, "delivery_pending")
	drain(t, disp)
	d := must(st.GetDelivery(ctx, ds[0].ID))
	if d.Status != "succeeded" || len(d.AttemptLog) != 5 || d.AttemptLog[4].Attempt != 5 {
		t.Fatalf("after redelivery: status=%s log=%d", d.Status, len(d.AttemptLog))
	}
}

func TestCircuitBreakerDisablesAndResumes(t *testing.T) {
	pool := testdb.Open(t)
	st := delivery.NewStore(pool)
	rcv := newReceiver(t, 503, 503, 503)
	ep := must(st.CreateEndpoint(ctx, rcv.URL, "", nil))
	disp := dispatcher(pool)
	disp.DisableAfter, disp.MaxAttempts = 3, 10
	must(st.CreateEvent(ctx, "order.paid", nil))
	drain(t, disp)

	e := must(st.GetEndpoint(ctx, ep.ID))
	if e.Enabled || e.DisabledReason == "" || rcv.calls.Load() != 3 {
		t.Fatalf("endpoint not disabled after 3 failures: %+v calls=%d", e, rcv.calls.Load())
	}
	// New events are not queued for a disabled endpoint, and the paused delivery waits.
	if ev := must(st.CreateEvent(ctx, "order.paid", nil)); *ev.Deliveries != 0 {
		t.Fatal("event queued for disabled endpoint")
	}
	drain(t, disp)
	if rcv.calls.Load() != 3 {
		t.Fatal("disabled endpoint was still called")
	}

	tr := true
	e = must(st.UpdateEndpoint(ctx, ep.ID, delivery.EndpointPatch{Enabled: &tr}))
	if e.ConsecutiveFailures != 0 || e.DisabledReason != "" {
		t.Fatalf("re-enable did not reset health: %+v", e)
	}
	drain(t, disp)
	ds, _, _ := st.ListDeliveries(ctx, delivery.DeliveryFilter{Endpoint: ep.ID, Limit: 10})
	if len(ds) != 1 || ds[0].Status != "succeeded" {
		t.Fatalf("paused delivery did not resume: %+v", ds)
	}
}

func TestSecretRotationSignsWithBoth(t *testing.T) {
	pool := testdb.Open(t)
	st := delivery.NewStore(pool)
	rcv := newReceiver(t)
	ep := must(st.CreateEndpoint(ctx, rcv.URL, "", nil))
	rotated := must(st.RotateSecret(ctx, ep.ID))
	if rotated.Secret == ep.Secret || rotated.Secret == "" {
		t.Fatal("rotation did not issue a new secret")
	}
	must(st.CreateEvent(ctx, "order.paid", nil))
	drain(t, dispatcher(pool))
	h := rcv.hdrs[0].Get(signature.Header)
	for _, s := range []string{ep.Secret, rotated.Secret} {
		if err := signature.Verify(h, s, rcv.bodies[0], time.Minute, time.Now()); err != nil {
			t.Errorf("secret %s… rejected during overlap: %v", s[:10], err)
		}
	}
	secrets := must(st.Secrets(ctx, ep.ID))
	if len(secrets) != 2 || secrets[0] != rotated.Secret {
		t.Fatalf("Secrets = %v", secrets)
	}
}

func TestReplayEvent(t *testing.T) {
	pool := testdb.Open(t)
	st := delivery.NewStore(pool)
	rcv := newReceiver(t)
	a := must(st.CreateEndpoint(ctx, rcv.URL, "", nil))
	must(st.CreateEndpoint(ctx, rcv.URL+"/b", "", []string{"order.*"}))
	ev := must(st.CreateEvent(ctx, "order.paid", nil))
	if n := must(st.ReplayEvent(ctx, ev.ID, a.ID)); n != 1 {
		t.Fatalf("replay to one endpoint queued %d", n)
	}
	if n := must(st.ReplayEvent(ctx, ev.ID, "")); n != 2 {
		t.Fatalf("replay to all queued %d", n)
	}
	drain(t, dispatcher(pool))
	if rcv.calls.Load() != 5 {
		t.Fatalf("receiver got %d calls, want 5", rcv.calls.Load())
	}
	_, err := st.ReplayEvent(ctx, "evt_missing", "")
	wantCode(t, err, "resource_missing")
}

// Two dispatchers racing over the same queue must never send a delivery twice.
func TestConcurrentDispatchersDeliverEachOnce(t *testing.T) {
	pool := testdb.Open(t)
	st := delivery.NewStore(pool)
	var mu sync.Mutex
	seen := map[string]int{}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen[r.Header.Get(delivery.HeaderDeliveryID)]++
		mu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}))
	defer srv.Close()
	must(st.CreateEndpoint(ctx, srv.URL, "", nil))
	for i := 0; i < 60; i++ {
		must(st.CreateEvent(ctx, "order.paid", nil))
	}
	var wg sync.WaitGroup
	for w := 0; w < 4; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d := dispatcher(pool)
			d.Batch = 7
			drain(t, d)
		}()
	}
	wg.Wait()
	if len(seen) != 60 {
		t.Fatalf("delivered %d distinct deliveries, want 60", len(seen))
	}
	for id, n := range seen {
		if n != 1 {
			t.Fatalf("delivery %s sent %d times", id, n)
		}
	}
}

func TestStats(t *testing.T) {
	pool := testdb.Open(t)
	st := delivery.NewStore(pool)
	rcv := newReceiver(t, 500)
	must(st.CreateEndpoint(ctx, rcv.URL, "", nil))
	must(st.CreateEvent(ctx, "order.paid", nil))
	must(st.CreateEvent(ctx, "order.paid", nil))
	drain(t, dispatcher(pool))
	s := must(st.Stats(ctx))
	if s.Events != 2 || s.Deliveries["succeeded"] != 2 || s.Attempts != 3 || s.FirstTrySuccess != 0.5 {
		t.Fatalf("stats: %+v", s)
	}
	if len(s.Endpoints) != 1 || s.Endpoints[0].Attempts != 3 {
		t.Fatalf("endpoint stats: %+v", s.Endpoints)
	}
}
