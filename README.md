# hookpost

[![CI](https://github.com/Shashwat-tank/hookpost/actions/workflows/ci.yml/badge.svg)](https://github.com/Shashwat-tank/hookpost/actions/workflows/ci.yml)

**A webhook delivery service written in Go.** Your app sends hookpost an event. Hookpost sends it to every customer endpoint subscribed to that event type. Each delivery is signed with HMAC-SHA256. Failed deliveries are retried with exponential backoff, and every attempt is logged. Endpoints that keep failing are switched off by a circuit breaker. It's the part of a platform like Stripe or GitHub that tells other systems what happened.

**Live demo:** [hookpost.onrender.com](https://hookpost.onrender.com) (free tier, so the first load can take ~30s while it wakes up) · stack: Go 1.25 standard library `net/http`, PostgreSQL (`pgx`), Docker, GitHub Actions

![Dashboard](docs/dashboard.png)

The demo dashboard has three built-in receivers:
- `reliable` always answers 200.
- `flaky` fails about 40% of requests.
- `down` always fails, so you can watch the circuit breaker turn it off.

Send an event or a burst of events and watch them fan out, retry and recover. Click any delivery to see each attempt with its status code, latency and response body, then redeliver it. "Resend same request" shows idempotency at work: the server replays its first answer and doesn't send a duplicate event.

## What it does

| | |
|---|---|
| **Event fan-out with routing** | `POST /v1/events` stores the event and queues one delivery per matching endpoint. Endpoints can filter by exact type (`order.paid`) or by prefix (`order.*`). |
| **Never loses an event** | The event and its deliveries are written in one Postgres transaction (a transactional outbox). If the API answers `202`, the deliveries are queued. If the write fails, nothing is sent. |
| **Signed payloads** | `Hookpost-Signature: t=<unix>,v1=<hex>`. The signature is an HMAC-SHA256 of `"<t>.<body>"`. Receivers check it in constant time and reject old timestamps, which stops replayed requests. |
| **Secret rotation without downtime** | After a rotation, deliveries are signed with both the new and the old secret for 24 hours, so receivers can switch over at their own pace. |
| **Retries with backoff and jitter** | Waits double after each failure (10s, 20s, 40s, up to 1h), with ±20% random jitter so failing endpoints don't all retry at the same moment. After 8 attempts the delivery is marked `failed`. |
| **Attempt log** | Every HTTP attempt is saved with its status code, error, duration and the first 1 KB of the response. |
| **Circuit breaker** | After 20 failed attempts in a row, the endpoint is disabled. Its queued deliveries wait, and they resume when the endpoint is re-enabled. |
| **Manual recovery** | `POST /v1/deliveries/{id}/retry` puts a delivery back in the queue with a fresh retry budget. `POST /v1/events/{id}/replay` sends an old event again. |
| **Idempotent API** | Send an `Idempotency-Key` header with any `POST`. A retry with the same key gets the stored response back (marked `Idempotent-Replayed: true`). Reusing a key for a different request returns `422`. A concurrent duplicate returns `409`. |
| **Scales out** | Any number of dispatchers, in any number of processes, can share one queue. They claim rows with `FOR UPDATE SKIP LOCKED` and hold them on a lease, so if a worker crashes, its claim expires and another worker picks the job up. |
| **SSRF guard** | The delivery client checks the resolved IP when it connects and refuses loopback, private and link-local addresses, so DNS rebinding can't get around it. It doesn't follow redirects or use a proxy. |
| **Rate limiting** | A token bucket per API key and client IP, with `429` and `Retry-After`. |

## Architecture

```
          POST /v1/events                       ┌──────────────────────────┐
 your app ───────────────▶  API  ── one tx ──▶  │ events  +  deliveries    │  Postgres
          (Idempotency-Key)                     │ (outbox)   (pending)     │
                                                └────────────┬─────────────┘
                                 claim batch: FOR UPDATE SKIP LOCKED + lease
                                                             │
                                  ┌──────────────────────────▼───────┐
                                  │ dispatcher(s)  ── signed POST ──▶ customer endpoint
                                  │   success → succeeded, reset breaker
                                  │   failure → attempt log, backoff, maybe trip breaker
                                  └──────────────────────────────────┘
```

| Package | Responsibility |
|---|---|
| `cmd/hookpost` | Wires config, HTTP server, dispatcher and housekeeping (key expiry, history retention). |
| `internal/delivery` | Event, endpoint and delivery storage; the dispatcher, backoff and SSRF-safe HTTP client; stats. |
| `internal/api` | Routing, auth, rate limiting, idempotency middleware, JSON handlers, demo dashboard and receivers. |
| `internal/store` | Connection pool, embedded schema, transactions, IDs. |
| `pkg/signature` | Public package that receivers import to verify deliveries. |
| `examples/receiver` | A minimal consumer that verifies signatures and deduplicates retries. |

### Delivery guarantees

Delivery is **at least once**. If a receiver answers `200` but the response is lost, hookpost retries, so receivers should dedupe on the `Hookpost-Event-Id` header (see `examples/receiver`). Hookpost doesn't promise ordering. A retried `order.created` can arrive after `order.paid`, so receivers should treat events as signals and fetch the latest state when order matters. These are the same trade-offs most production webhook systems make.

## API

All endpoints take `Authorization: Bearer <api key>` and return JSON. Lists are paged with `limit` and `starting_after`.

| Method & path | |
|---|---|
| `POST /v1/events` | `{"type":"order.paid","data":{...}}` → `202` with `deliveries_queued` |
| `GET /v1/events`, `GET /v1/events/{id}` | `?type=` filter |
| `POST /v1/events/{id}/replay` | `{"endpoint":"ep_..."}` or `{}` for all matching |
| `POST /v1/endpoints` | `{"url","description","event_types":["order.*"]}` → includes `secret` (shown once) |
| `GET /v1/endpoints`, `GET/PATCH/DELETE /v1/endpoints/{id}` | `PATCH` takes `url`, `description`, `event_types`, `enabled` |
| `POST /v1/endpoints/{id}/rotate_secret` | new secret; old one stays valid 24h |
| `GET /v1/deliveries` | `?event=&endpoint=&status=` |
| `GET /v1/deliveries/{id}` | includes `attempt_log` |
| `POST /v1/deliveries/{id}/retry` | redeliver a finished delivery |
| `GET /v1/stats` | 24h counts, first-try success rate, p50/p95 latency, per-endpoint health |

```bash
curl -X POST localhost:8080/v1/endpoints -H "Authorization: Bearer sk_test_local" \
  -d '{"url":"https://example.com/webhooks","event_types":["order.*"]}'

curl -X POST localhost:8080/v1/events -H "Authorization: Bearer sk_test_local" \
  -H "Idempotency-Key: order-5001-paid" -d '{"type":"order.paid","data":{"order":"ord_5001"}}'
```

Verifying a delivery in Go:

```go
import "github.com/Shashwat-tank/hookpost/pkg/signature"

body, _ := io.ReadAll(r.Body)
if err := signature.Verify(r.Header.Get(signature.Header), secret, body, 5*time.Minute, time.Now()); err != nil {
    http.Error(w, "bad signature", http.StatusBadRequest)
    return
}
```

## Run it

```bash
docker compose up --build      # Postgres + hookpost in demo mode → http://localhost:8080
```

Or with a local Postgres: `DATABASE_URL=postgres://... make run`.

| Env var | Default | |
|---|---|---|
| `DATABASE_URL` | required | Postgres connection string |
| `API_KEYS` | | comma-separated keys |
| `DEMO_MODE` | `false` | dashboard at `/`, demo receivers, demo key `sk_test_demo`, short retry timings |
| `PUBLIC_URL` | `RENDER_EXTERNAL_URL` | base URL the demo receivers are registered under |
| `MAX_ATTEMPTS`, `RETRY_BASE`, `RETRY_MAX`, `DISABLE_AFTER` | `8`, `10s`, `1h`, `20` | delivery policy |
| `RATE_LIMIT_RPS`, `RATE_LIMIT_BURST` | `10`, `40` | per key + IP |
| `ALLOW_PRIVATE_WEBHOOKS` | `false` | allow private/loopback targets (local dev only) |
| `RETENTION` | `168h` | delete delivered history older than this |

## Tests

```bash
make test-unit                 # no database needed
make test DB=postgres://...    # full suite against a real Postgres, with the race detector
```

The integration tests run against real Postgres in CI. Among other things they check that:
- event fan-out follows each endpoint's routing filters
- deliveries are retried until they succeed, with the attempt log and signature headers checked
- a delivery fails after its last attempt and can be redelivered
- the circuit breaker trips, then resumes when the endpoint is re-enabled
- both secrets sign during a rotation
- an event can be replayed
- **four dispatchers racing over 60 deliveries send each one exactly once**
- 20 concurrent requests with the same Idempotency-Key create exactly one event
- rate limiting and authentication work

## Possible next steps

- Per-endpoint concurrency limits and ordered delivery per key.
- Splitting the dispatcher into its own process with Postgres `LISTEN/NOTIFY` wake-ups instead of polling.
- Prometheus metrics and OpenTelemetry traces.
- Multi-tenant apps with scoped API keys.

## License

MIT
