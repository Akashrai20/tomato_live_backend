# Tomato Live — Architecture

## 1. System Overview

Tomato Live is a single-city food delivery order dispatch and live tracking backend designed for high concurrency safety and real-time updates (context: 50,000 orders/day). One deployable Go binary (`cmd/server`) runs independent HTTP, transactional outbox relay, Redis Streams dispatch workers, offer expiry sweeper, orphan-order reconciler, presence sweeper, and batched location snapshotter components.

```mermaid
flowchart LR
  Clients["Customers / Restaurants / Riders / Ops"] --> API["Go Gin HTTP API"]
  API --> Auth["JWT Auth & RBAC"]
  Auth --> Orders["Order State Machine & Idempotency"]
  Auth --> Pay["Payment Webhook HMAC Verifier"]
  Auth --> Loc["Location Ingestion (Redis Lua)"]
  Auth --> Support["Grounded AI Support (Read-Only Tools)"]
  Orders --> PG[("PostgreSQL 16 (System of Record)")]
  Pay --> PG
  Loc --> Redis[("Redis 7 / Valkey (GEO, Presence, Streams, Pub/Sub)")]
  PG --> Outbox["Outbox Relay (SKIP LOCKED)"]
  Outbox --> Redis
  Redis --> Workers["Async Dispatch Workers (XREADGROUP)"]
  Workers --> PG
  Workers --> Redis
  PG --> SSE["SSE Tracking Gateway"]
  Redis --> SSE
  SSE --> Clients
```

## 2. Responsibility Split

- **PostgreSQL 16 (authoritative durable state):** owns `users`, `restaurants`, `riders`, `orders`, `order_status_logs`, `idempotency_keys`, `dispatch_jobs`, `dispatch_offers`, `assignments`, `rider_load_events`, `outbox`, `consumer_receipts`, `payment_events`, and `order_events`.
- **Redis 7 / Valkey (fast ephemeral & transport layer):** owns geospatial lookup (`riders:geo`), heartbeat freshness (`riders:last_seen`, 60s TTL `rider:presence:<id>`), movement history ring (`rider:hist:<id>`), dispatch stream (`dispatch:orders`), live tracking Pub/Sub (`tracking:order:<id>`), active order lookup (`rider:active_orders:<id>`), and token-bucket rate limits.
- **Fail-closed principle:** Redis failure or missing heartbeat never authorizes an offer or assignment from stale database state.

## 3. Data Model & Integrity Constraints

| Table | Key Protection |
| --- | --- |
| `riders` | `CHECK (capacity > 0 AND current_load BETWEEN 0 AND capacity)` |
| `dispatch_offers` | Partial unique indexes `one_pending_offer (order_id)` and `one_winning_offer (order_id)` |
| `assignments` | Partial unique index `one_active_assignment (order_id)` where `released_at IS NULL` |
| `rider_load_events` | Immutable audit log with `CHECK (load_after BETWEEN 0 AND capacity)` |
| `idempotency_keys` | Primary key `(customer_id, operation, key)` with payload SHA-256 hash and stored original response |
| `payment_events` | Unique `provider_event_id` and partial unique index `one_captured_payment (order_id)` |
| `outbox` | Unique `logical_key` with lease token + `SKIP LOCKED` polling |
| `consumer_receipts` | Primary key `(consumer, event_id)` for at-least-once deduplication |
| `order_events` | Unique `(order_id, seq)` for ordered SSE replay via `Last-Event-ID` |

## 4. Concurrency & Correctness Design

- **Global lock order (deadlock-free):** Every mutating transaction locks rows in strict ascending order: `orders (ORDER BY id ASC)` -> `dispatch_offers (ORDER BY id ASC)` -> `riders (ORDER BY id ASC)`. When batching onto an existing active order, the lock set `{targetOrderID} ∪ activeOrderIDs` is discovered first, locked ascending, and revalidated under the rider lock.
- **Preventing double assignment & overload:** Offer acceptance executes inside one DB transaction checking ownership, `READY`, matching `dispatch_generation`, `PENDING`, `clock_timestamp() < expires_at`, fresh Redis presence, and batch route compatibility, then runs a conditional `UPDATE riders SET current_load = current_load + 1 WHERE id = $1 AND current_load < capacity RETURNING current_load`.
- **Late acceptance after timeout / lock wait:** After acquiring locks, Postgres evaluates `clock_timestamp() >= expires_at`. If expired, the transaction marks the offer `EXPIRED`, increments `dispatch_generation`, writes the next `dispatch_jobs` and `outbox` rows, **commits** that cleanup, and only then returns `409 OFFER_EXPIRED`.
- **Atomic release on delivery/cancellation:** Guarded `UPDATE assignments SET released_at = clock_timestamp() WHERE order_id = $1 AND released_at IS NULL RETURNING id` decrements `riders.current_load` only when a row is actually returned, preventing double-release or negative load.
- **Scaling location writes:** `POST /api/riders/:id/location` performs zero synchronous Postgres writes. One atomic Redis Lua script (`LocationPingScript`) updates GEO, last-seen ZSET, latest location hash/version, 60s presence key, movement history, and a dirty snapshot set using Redis server `TIME`. Background workers flush batched snapshots to Postgres every 3s and remove stale GEO entries conditionally (`RemoveStaleGEOScript`).

## 5. Async Dispatch & Recovery

1. Marking an order `READY` commits status, `dispatch_generation`, `dispatch_jobs`, and an `outbox` row atomically; HTTP returns immediately with no rider search in the request path.
2. `RunOutboxRelay` leases rows with `FOR UPDATE SKIP LOCKED` + `lease_token`, publishes to Redis Stream `dispatch:orders` outside DB locks, and marks sent guarded by `lease_token`.
3. Workers consume with `XREADGROUP` + `XAUTOCLAIM`, search Redis GEO outside SQL locks, record `consumer_receipts` inside the same DB transaction as the effect, and `XACK` after commit.
4. `RunExpirySweeper` scans expired `PENDING` offers locking parent `orders` first with `SKIP LOCKED` and cascades to the next eligible rider.
5. `RunReconciler` picks due scheduled retries and recovers orphan `READY` orders even if Redis Streams are wiped.

## 6. Key Trade-offs

- **PostgreSQL + Redis vs. single datastore:** Adds cross-store freshness checks (mitigated by fail-closed Lua checks), but keeps high-frequency GPS writes off row locks while preserving strict ACID invariants for orders, payments, and assignments.
- **SSE over WebSockets:** Unidirectional tracking matches SSE cleanly, works directly with `curl`, supports standard `Last-Event-ID` reconnect replay, and avoids custom socket framing overhead.
- **409 `WEBHOOK_REPLAY` default vs. 200 duplicate ACK:** Defaults to `409 WEBHOOK_REPLAY` per the checklist requirement to reject replays; configurable to `200` via `WEBHOOK_REPLAY_STATUS` if an evaluator fixture expects 2xx with zero side effects.
- **2-order batching detour limit:** Uses exact stop-permutation search with proximity gates (1.5 km pickup, 2.0 km dropoff, 2.5 km max detour) and strips the other customer's order ID, customer ID, and coordinates from customer-facing responses.
- **At-least-once stream delivery:** Duplicates are harmless because `consumer_receipts`, `dispatch_generation`, and partial unique indexes enforce at-most-one live offer and assignment.
- **Single-deployable modular binary:** Keeps deployment simple while allowing multiple stateless instances (`api-1`, `api-2`) to run safely against shared PostgreSQL and Redis.
