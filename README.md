# Tomato Live — Order Dispatch & Live Tracking Backend

Backend service for single-city food delivery order dispatch and real-time tracking (context: 50,000 orders/day; not a measured capacity claim). Built with **Go 1.26**, **Gin**, **pgx/v5**, **PostgreSQL 16**, **Redis 7**, and **go-redis/v9**.

> **Deployment & submission status:** Implemented and verified locally with multi-instance Docker Compose (`api-1` + `api-2`), PostgreSQL 16, Redis 7, automated integration/race tests, smoke sequence, and load simulations. **Not deployed to a public remote URL and not pushed to GitHub** (publish/deploy require explicit authorization). Before submission, create a **public** GitHub repository created after the challenge brief unlocked, deploy to HTTPS hosting with continuous workers and SSE buffering disabled, and verify the portal countdown/timezone (screenshots show Sunday 27 Dec, 11:59 PM).

---

## Architecture

One deployable Go binary (`cmd/server`) runs independent HTTP, outbox relay, Redis Streams dispatch workers, offer expiry sweeper, reconciler, presence sweeper, and batched location snapshotter components. PostgreSQL owns durable state and invariants; Redis owns geospatial lookup, heartbeat freshness, stream transport, Pub/Sub fan-out, and token-bucket rate limits.

```mermaid
flowchart LR
  Clients["Customers / Restaurants / Riders / Ops"] --> API["Go Gin HTTP API (api-1, api-2)"]
  API --> Auth["JWT Auth & RBAC"]
  Auth --> Orders["Order State Machine & Idempotency"]
  Auth --> Pay["Payment Webhook HMAC Verifier"]
  Auth --> Loc["Location Ingestion (Lua)"]
  Auth --> Support["Grounded AI Support (Tools)"]
  Orders --> PG[("PostgreSQL 16")]
  Pay --> PG
  Loc --> Redis[("Redis 7 GEO + Presence + Streams + Pub/Sub")]
  PG --> Outbox["Transactional Outbox Relay"]
  Outbox --> Redis
  Redis --> Workers["Async Dispatch Workers"]
  Workers --> PG
  Workers --> Redis
  PG --> SSE["SSE Tracking Gateway"]
  Redis --> SSE
  SSE --> Clients
  PG --> Support
  Redis --> Support
```

```mermaid
sequenceDiagram
  participant C as Customer
  participant R as Restaurant
  participant API as HTTP API
  participant PG as PostgreSQL
  participant RD as Redis
  participant W as Dispatch Worker
  participant D as Rider

  C->>API: POST /api/orders (Idempotency-Key)
  API->>PG: Advisory lock + insert order + idempotency key
  API-->>C: 201 PLACED
  API->>API: POST /api/payments/webhook (HMAC raw body)
  API->>PG: Order lock + payment_events unique + PAID
  R->>API: POST /api/orders/:id/status {ACCEPTED}
  R->>API: POST /api/orders/:id/status {READY}
  API->>PG: READY + dispatch_generation++ + dispatch_jobs + outbox
  API-->>R: 200 READY (no rider search in HTTP handler)
  W->>PG: SKIP LOCKED lease outbox row
  W->>RD: XADD dispatch:orders
  W->>RD: XREADGROUP + GEOSEARCH fresh (<60s)
  W->>PG: Lock orders asc -> riders asc, insert PENDING offer (30s DB clock)
  D->>API: GET /api/riders/:id/offers
  D->>API: POST /api/riders/:id/offers/:offerId/accept
  API->>PG: Lock orders -> offer -> rider, clock_timestamp() check, load < capacity
  API-->>D: 200 ACCEPTED (order stays READY)
  API->>RD: Publish tracking:order:<id>
  D->>API: POST /api/orders/:id/status {PICKED_UP -> DELIVERED}
  API->>PG: Guarded assignment release, load - 1
```

---

## Contract Summary (Mandated vs Design Defaults)

**Exact organizer endpoints (no `/v1` prefix, no wrapper object):**

| Method & Path | Auth | Notes |
| --- | --- | --- |
| `POST /api/eval/actors` | None when `ENABLE_EVAL_HOOKS=true` (404 otherwise) | Seeds exact counts, unique actors, usable JWTs, Redis GEO + 60s presence near `near`. Never mints admins. |
| `POST /api/orders` | Customer JWT + `Idempotency-Key` | Returns top-level order JSON (`id`, `status`, numeric `total`, `payment_status`, ...). Replays original response byte-for-byte on same key + payload; `409 IDEMPOTENCY_CONFLICT` on changed payload. |
| `POST /api/orders/:id/status` | Role/owner JWT | Legal state transitions only (`ACCEPTED`, `READY`, `PICKED_UP`, `DELIVERED`, `CANCELLED`). |
| `GET /api/orders/:id` | Owner, owning restaurant, assigned rider, or admin | Returns current order with live privacy-safe ETA. |
| `GET /api/orders/:id/track` | Owning customer or admin | Long-lived `text/event-stream` SSE with `snapshot`, `status`, `offer`, `assigned`, `location`, `route_updated`, `terminal`. |
| `POST /api/riders/:id/location` | Own rider JWT | Atomic Redis Lua ping (`lat`, `lng`, optional `seq`, `client_ts_ms`, `speed_mps`, `heading`). Offline at age >= 60s. |
| `GET /api/riders/:id/offers` | Own rider JWT (or admin) | Returns `{"offers":[{"offer_id":"...","order_id":"...",...}]}` excluding expired offers even before sweeper runs. |
| `POST /api/riders/:id/offers/:offerId/accept` | Own rider JWT | Supports empty body. Checks ownership, generation, `clock_timestamp() < expires_at`, freshness, batch route, and conditional load. |
| `POST /api/riders/:id/offers/:offerId/reject` | Own rider JWT | Immediate cascade to next eligible rider. |
| `POST /api/payments/webhook` | `X-Signature` HMAC-SHA256 (no JWT) | Verified over raw unmodified bytes (`<t>.<raw>`) with `hmac.Equal` before JSON decode. Default replay code: `409 WEBHOOK_REPLAY` (configurable to `200` via `WEBHOOK_REPLAY_STATUS`). |
| `POST /api/support/ask` | Owning customer or admin | Grounded server-bound read-only tool calls returning `answer`, `order_id`, `status`, `delay_reason`, `eta_seconds`, `as_of`, `tool_trace`. |
| `GET /docs` / `GET /openapi.json` | Public | Interactive Swagger UI and OpenAPI 3.0.3 spec with Bearer auth. |

Additional routes: `POST /api/auth/register`, `POST /api/auth/login`, `GET /api/auth/me`, `GET /api/orders`, `GET /api/restaurants`, `GET /api/riders/:id`, `GET /healthz`, `GET /readyz`, and admin-only `GET /api/admin/ops/metrics`, `GET /api/admin/support/delay-summary`, `GET /api/admin/surge`, `POST /api/admin/orders/:id/redispatch`.

**Proposed defaults (not specified in screenshots):**
- Create order body: `{"restaurant_id":"...","items":[{"name":"Meal","quantity":1,"price":250}],"total":250,"dropoff":{"lat":13.09,"lng":80.28}}` (also supports flat `dropoff_lat`/`dropoff_lng`, rejects conflicting values; accepts positive `total` with optional `items` or computes from `items`; rejects conflicting totals).
- Status body: `{"status":"ACCEPTED","reason":"optional cancel reason"}`.
- Location body: `{"lat":13.083,"lng":80.271,"seq":1}`.
- Support body: `{"order_id":"...","question":"Why is it late?"}`.
- Currency/precision: default `INR`, decimal JSON numbers with up to 2 fractional digits parsed exactly into integer minor units (`100 = 1.00`, no float drift). Webhook `amount` uses the same external units as `total`.
- Cancellation permissions: customer owner or owning restaurant before pickup (`PLACED`, `ACCEPTED`, `READY`).
- Webhook replay status: `409 WEBHOOK_REPLAY` (configurable to `200` via `WEBHOOK_REPLAY_STATUS`).

---

## State Machine

| From | To | Rule |
| --- | --- | --- |
| `PLACED` | `ACCEPTED` | Owning restaurant (or admin) only after `payment_status = PAID` (`409 PAYMENT_REQUIRED` otherwise) |
| `ACCEPTED` | `READY` | Owning restaurant (or admin); bumps `dispatch_generation`, writes `dispatch_jobs` + `outbox` atomically |
| `READY` | `PICKED_UP` | Assigned rider (or admin) with an unreleased assignment |
| `PICKED_UP` | `DELIVERED` | Assigned rider (or admin); guarded release decrements `current_load` once |
| `PLACED`, `ACCEPTED`, `READY` | `CANCELLED` | Owner customer, owning restaurant, or admin before pickup; cancels open offers/jobs and releases any slot once |
| `DELIVERED`, `CANCELLED` | None | Terminal (`409 INVALID_TRANSITION`) |

---

## Error Format & Codes

Every error uses `{"error":{"code":"...","message":"...","details":{}}}`:
`INVALID_INPUT` (400), `IDEMPOTENCY_KEY_REQUIRED` (400), `UNAUTHORIZED` (401), `INVALID_SIGNATURE` (401), `FORBIDDEN` (403), `NOT_FOUND` (404), `METHOD_NOT_ALLOWED` (405), `INVALID_TRANSITION` (409), `PAYMENT_REQUIRED` (409), `PAYMENT_ALREADY_CAPTURED` (409), `PAYMENT_AMOUNT_MISMATCH` (409), `WEBHOOK_REPLAY` (409), `IDEMPOTENCY_CONFLICT` (409), `OFFER_EXPIRED` (409), `ORDER_ALREADY_ASSIGNED` (409), `RIDER_AT_CAPACITY` (409), `RIDER_OFFLINE` (409), `BATCH_INCOMPATIBLE` (409), `CONFLICT` (409), `PAYLOAD_TOO_LARGE` (413), `RATE_LIMITED` (429 + `Retry-After`), `SERVICE_UNAVAILABLE` (503), `INTERNAL_ERROR` (500).

---

## Setup & Commands

Copy `.env.example` to `.env` and supply secrets. Never commit `.env`.

| Variable | Evaluation Default | Production Guidance |
| --- | --- | --- |
| `DATABASE_URL` | `postgres://tomato:tomato@postgres:5432/tomato_live?sslmode=disable` | Managed Postgres 16 with TLS |
| `REDIS_URL` | `redis://redis:6379/0` | Persistent Redis 7 (AOF enabled) |
| `JWT_SECRET` | Dev placeholder (>=16 chars) | Strong random >=32 bytes |
| `WEBHOOK_SECRET` | `whsec_aiopen_r2_test` (isolated eval only) | Unique secret; server refuses eval secret when `ENV=production` |
| `ENABLE_EVAL_HOOKS` | `true` (isolated eval only) | `false` (server refuses `true` when `ENV=production`) |
| `ENABLE_TEST_FAULT_HOOKS` | `false` | `false` (refused in production) |
| `WEBHOOK_REPLAY_STATUS` | `409` | `409` (or `200` if fixture demands 2xx) |
| `OFFER_TIMEOUT_SECONDS` | `30` | `30` |
| `RIDER_OFFLINE_SECONDS` | `60` | `60` |
| `BATCHING_ENABLED` / `SURGE_ENABLED` / `RATE_LIMIT_ENABLED` | `true` | `true` |
| `LLM_PROVIDER` / `LLM_API_URL` / `LLM_API_KEY` / `LLM_MODEL` | `none` (safe deterministic tool runner) | OpenAI-compatible endpoint if configured |

**Linux / macOS (with `make`):**
```sh
make up                  # start postgres, redis, api-1
make migrate             # apply versioned SQL migrations (advisory lock)
make test                # unit tests
make race                # go test -race
make integration         # real Postgres + Redis integration suite
make smoke               # full E2E smoke including real 30s timeout
make simulate-demo       # 200 orders, 100 moving riders -> artifacts/demo_report.json
make simulate-eval       # 300 orders over 120s, 100 moving riders -> artifacts/eval_report.json
make verify-invariants   # independent SQL integrity audit
make bonus-demo          # live batching, surge, and rate-limit tests
```

**Windows PowerShell (without `make`):**
```powershell
docker compose up -d --build
# Run smoke test:
.\scripts\smoke.ps1 -BaseUrl "http://localhost:8080" -WebhookSecret "whsec_aiopen_r2_test"
# Build & run evaluation simulator + invariant audit:
go build -o bin/tomato-server.exe ./cmd/server
go build -o bin/tomato-simulator.exe ./cmd/simulator
.\bin\tomato-simulator.exe --profile=eval --base-url="http://localhost:8080" --webhook-secret="whsec_aiopen_r2_test" --seed=42 --out="artifacts/eval_report.json"
$env:DATABASE_URL="postgres://tomato:tomato@localhost:5432/tomato_live?sslmode=disable"
.\bin\tomato-server.exe audit
# Provision admin explicitly (never via public HTTP):
.\bin\tomato-server.exe create-admin -email admin@example.com -password "ChangeThisStrongPass123!"
```

**Webhook signer example:**
```sh
BODY='{"id":"evt-001","type":"payment.succeeded","data":{"order_id":"ord_123","amount":250}}'
SIG="$(WEBHOOK_SECRET=whsec_aiopen_r2_test ./scripts/sign_webhook.sh "$BODY")"
curl -X POST http://localhost:8080/api/payments/webhook \
  -H "Content-Type: application/json" -H "X-Signature: $SIG" --data-raw "$BODY"
```

**SSE streaming (`curl` and browser `fetch`):**
```sh
curl -N -H "Authorization: Bearer $CUSTOMER_TOKEN" \
  http://localhost:8080/api/orders/$ORDER_ID/track
```
```js
const resp = await fetch(`/api/orders/${orderId}/track`, {
  headers: { Authorization: `Bearer ${customerToken}`, "Last-Event-ID": lastId || "" }
});
const reader = resp.body.getReader();
const decoder = new TextDecoder();
while (true) {
  const { value, done } = await reader.read();
  if (done) break;
  console.log(decoder.decode(value, { stream: true }));
}
```

---

## Measured Results (Local Multi-Instance Docker: `api-1` + `api-2` + PG16 + Redis 7)

All simulations ran with `seed=42`, `go1.27.5` (simulator host, 8 CPUs), containers built from `golang:1.26-alpine` on `alpine:3.21`.

| Profile | Riders / Orders | Injection Window | Counts at Injection End | Final Delivered (Drain) | Unexpected Errs | HTTP p50/p95/p99 | READY->Offer p50/p95/p99 | READY->Assign p50/p95/p99 | GPS->SSE p50/p95 (n) | Audit |
| --- | --- | --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `demo` (G2) | 100 / 200 | 61.24s | 200 ready, 200 assigned, 197 delivered | **200 / 200** (1.50s) | **0** | 14.39 / 37.57 / 51.82 ms (18,267 req) | 295.75 / 472.11 / 516.82 ms | 313.41 / 498.58 / 542.55 ms | 2.99 / 4.60 ms (n=4) | **passed** |
| `eval` | **100 / 300** | **121.16s** | 300 created/paid/ready/offered/assigned/picked_up, 297 delivered | **300 / 300** (1.00s) | **0** | 14.43 / 41.22 / 53.76 ms (35,060 req) | 373.47 / 403.95 / 420.58 ms | 393.43 / 423.61 / 434.58 ms | 4.34 / 6.95 ms (n=2) | **passed** |
| `saturation` (paused delivery) | 100 / 240 | 46.44s | 240 ready, 166 assigned, 74 queued, 0 delivered | **240 / 240** (10.01s) | **0** (2 intentional rejects) | 26.73 / 79.72 / 182.26 ms (16,927 req) | 742.18 / 19,860.30 / 25,021.29 ms | 776.64 / 19,935.93 / 25,057.79 ms | 7.34 / 30.51 ms (n=97) | **passed** |
| `reject-timeout` | 20 / 20 | 15.84s | 20 ready, 20 assigned, 18 delivered | **20 / 20** (2.00s) | **0** (20 intentional rejects, 40 attempts) | 17.54 / 50.80 / 95.87 ms (1,117 req) | 303.50 / 488.55 / 498.06 ms | 748.71 / 919.13 / 922.73 ms | 6.57 / 13.04 ms (n=5) | **passed** |

Mid-run `eval` container resource snapshot: `api-1` 32.62 MiB / 25.88% CPU, `api-2` 11.78 MiB / 8.73% CPU, `postgres` 204.1 MiB / 16.63% CPU, `redis` 7.02 MiB / 10.18% CPU.

Independent database invariant audit (`./bin/tomato-server audit`) returned **0** across every single run for: `load_mismatches`, `multi_rider_assignments`, `orphan_active_assignments`, `duplicate_winning_offers`, `duplicate_pending_offers`, `transient_load_breaches`, `duplicate_payment_captures`, and `assigned_before_paid`.

> **Note on GPS->SSE sample counts:** In `demo`/`eval`, simulated trips complete in ~2s while rider GPS pings run every 5s, so only 2–4 pings land mid-trip on observed SSE connections. In `saturation` (paused delivery), 97 live GPS-to-SSE events were captured (`0` disconnects, p50 7.34 ms / p95 30.51 ms / p99 79.67 ms).

**Race detector & long timers (Linux `golang:1.26-alpine`):** `go vet ./...` passed and `go test -race -count=1 -v -timeout 5m ./internal/... ./tests/...` with `INTEGRATION_TEST=1` and `RUN_LONG_TIMERS=1` exited `0` with zero data races:
- `internal/payments` (1.046s), `internal/platform/geo` (1.035s), `internal/platform/money` (1.039s) — PASS
- `tests` (142.365s) — all 10/10 PASS including `TestRealOfflineSilence60sAndRealTimeout30s` (103.21s), `TestDispatchRacesAndRecovery` (6.58s), `TestBonusLive` (4.15s), `TestSupportGroundedStates` (3.94s), `TestIncompatibleBatchAndOfflineRevival` (3.65s), `TestTrackingSSEAndAISupport` (3.24s), `TestCompetingOrdersForOneSlotAndSSEReconnect` (3.14s), `TestIdempotencyAndStateMachine` (3.05s), `TestPaymentWebhookIntegrity` (2.74s), `TestContractAndAuth` (7.60s).

---

## Three-Minute Walkthrough

1. **Preventing double assignment (strict lock order + partial unique indexes):** Every mutating path locks rows in global ascending order: `orders (ORDER BY id ASC)` -> `dispatch_offers (ORDER BY id ASC)` -> `riders (ORDER BY id ASC)` (`internal/dispatch/dispatch.go`, `internal/orders/orders.go`). PostgreSQL backs this up with `one_pending_offer`, `one_winning_offer`, and `one_active_assignment` partial unique indexes (`migrations/0001_initial.sql`). On acceptance, `UPDATE riders SET current_load = current_load + 1 WHERE id = $1 AND current_load < capacity RETURNING current_load` enforces capacity atomically alongside `CHECK (current_load BETWEEN 0 AND capacity)` and immutable `rider_load_events`.
2. **Late acceptance after timeout / lock wait:** Inside `HandleAcceptOffer` (`internal/dispatch/dispatch.go`), after acquiring row locks, PostgreSQL evaluates `clock_timestamp() >= expires_at`. If the request waited on a lock past expiry, `expireOfferAndScheduleNextInTx` transitions the offer to `EXPIRED`, bumps `dispatch_generation`, writes the next `dispatch_jobs` + `outbox` row, **commits** the cleanup, and returns `409 OFFER_EXPIRED`. Tested with a test-only failpoint hook in `TestDispatchRacesAndRecovery` and a real 30-second wait in `scripts/smoke.ps1` and `TestRealOfflineSilence60sAndRealTimeout30s`.
3. **Scaling location writes & offline exclusion:** `POST /api/riders/:id/location` (`internal/riders/riders.go`) never writes synchronously to PostgreSQL. One atomic Redis Lua script (`LocationPingScript` in `internal/platform/redisx/redis.go`) updates `riders:geo`, `riders:last_seen`, `rider:loc:<id>`, 60s TTL `rider:presence:<id>`, movement history (`rider:hist:<id>`), and `riders:dirty_snapshots` using Redis server `TIME`. Search and acceptance fail closed at age >= 60s via `CheckRiderFreshScript`. `RemoveStaleGEOScript` only deletes stale GEO members if `last_seen` has not advanced. Batched Postgres snapshots flush asynchronously every 3s.
4. **Queue & crash recovery:** `READY` commits state, `dispatch_jobs`, and `outbox` atomically. `RunOutboxRelay` leases with `FOR UPDATE SKIP LOCKED` and a `lease_token`, publishing to `dispatch:orders` outside DB locks. Workers consume via `XREADGROUP` + `XAUTOCLAIM` with `consumer_receipts` inside the same DB transaction so crash-before-ACK duplicates are harmless. `RunReconciler` recovers orphan `READY` orders even if Redis Streams are deleted (`TestDispatchRacesAndRecovery`).
5. **Payments & replay policy:** `HandleWebhook` (`internal/payments/payments.go`) caps body at 1 MiB, verifies `HMAC-SHA256(secret, "<t>.<raw>")` with `hmac.Equal` and 300s timestamp tolerance *before* JSON decoding, inserts unique `provider_event_id` under the order lock, verifies exact minor-unit amount, blocks second captures (`one_captured_payment`), ignores delayed failures, preserves `CANCELLED` + flags `REFUND_REVIEW` on cancel-payment race, and returns `409 WEBHOOK_REPLAY` with zero side effects on duplicates.

---

## Requirement Evidence Matrix

| Req | Status | Implementation | Verification |
| --- | --- | --- | --- |
| M1 Auth, roles, validation, errors, OpenAPI | Locally verified | `internal/auth/auth.go`, `internal/httpx/httpx.go`, `internal/docs/docs.go` | `TestContractAndAuth` |
| M2 State machine & idempotent creation | Locally verified | `internal/orders/orders.go`, `migrations/0001_initial.sql` | `TestIdempotencyAndStateMachine` (50 concurrent creates across 2 instances) |
| M3 Redis GEO locations & 60s offline | Locally verified | `internal/riders/riders.go`, `internal/platform/redisx/redis.go` | `TestIncompatibleBatchAndOfflineRevival`, `TestRealOfflineSilence60sAndRealTimeout30s`, eval 2,444 pings |
| M4 Async dispatch, 30s timeout, concurrency safety | Locally verified | `internal/dispatch/dispatch.go` | `TestDispatchRacesAndRecovery`, `TestCompetingOrdersForOneSlotAndSSEReconnect`, smoke, eval 300 orders |
| M5 SSE live tracking & dynamic ETA | Locally verified | `internal/tracking/tracking.go`, `internal/orders/orders.go` | `TestTrackingSSEAndAISupport`, `TestCompetingOrdersForOneSlotAndSSEReconnect`, saturation 97 GPS->SSE |
| M6 Signed payments, replay, unpaid block | Locally verified | `internal/payments/payments.go`, `internal/platform/money/money.go` | `TestVerifySignature`, `TestPaymentWebhookIntegrity` |
| M7 Grounded AI support & ops classification | Locally verified (mock LLM + fallback; no live external LLM key provided) | `internal/support/support.go` | `TestTrackingSSEAndAISupport` (hallucination sanitization), `TestSupportGroundedStates` |
| G1 Dispatch race integration tests | Locally verified | `tests/integration_test.go` | All integration tests + Linux `-race` |
| G2 Simulator (200 orders, 100 riders) | Locally verified | `cmd/simulator/main.go` | `artifacts/demo_report.json` (200/200 delivered, 0 violations) |
| Bonus 1: 2-order batching | Locally verified | `internal/platform/geo/geo.go`, `internal/dispatch/dispatch.go` | `TestEvaluateTwoOrderBatch`, `TestBonusLive`, `TestIncompatibleBatchAndOfflineRevival` |
| Bonus 2: Surge-aware dispatch | Locally verified | `internal/dispatch/dispatch.go` (`computeSurgeScoreForCell`, `sortBatchBySurgeAndAge`, `GET /api/admin/surge`) | `TestBonusLive` |
| Bonus 3: Token-bucket rate limiting | Locally verified | `internal/httpx/httpx.go`, `internal/platform/redisx/redis.go` | `TestBonusLive` (`429` + `Retry-After` + actor isolation) |

## Known Limitations & Unverified Items

- **No public deployment yet:** Remote HTTPS proxy streaming (no buffering, idle timeout tuning) and remote smoke test remain to be run once a host is authorized.
- **No external LLM API key supplied:** Live external OpenAI/Gemini API inference was not exercised; tool-calling loop and hallucination sanitization were verified against a local OpenAI-compatible mock HTTP server (`TestTrackingSSEAndAISupport`) plus the deterministic server-side tool fallback.
- **GitHub submission checks:** Confirm repo visibility (public), creation timestamp after brief unlock, and portal submission deadline before submitting.
- **Hosting note:** `POST /api/eval/actors` and `WEBHOOK_SECRET=whsec_aiopen_r2_test` are enabled only in isolated evaluation deployments (`ENV=evaluation`). Setting `ENV=production` refuses both at startup.
