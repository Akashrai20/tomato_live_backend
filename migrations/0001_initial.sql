-- Forward-only schema for Tomato Live (PostgreSQL 16)
-- All timestamps are UTC TIMESTAMPTZ. Money values are integer minor units (e.g., paise/cents, 100 = 1.00).

CREATE TABLE IF NOT EXISTS users (
    id            TEXT PRIMARY KEY,
    email         TEXT NOT NULL UNIQUE,
    password_hash TEXT NOT NULL,
    role          TEXT NOT NULL CHECK (role IN ('customer', 'restaurant', 'rider', 'admin')),
    display_name  TEXT NOT NULL,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS restaurants (
    id            TEXT PRIMARY KEY,
    owner_user_id TEXT NOT NULL REFERENCES users(id),
    name          TEXT NOT NULL,
    lat           DOUBLE PRECISION NOT NULL CHECK (lat >= -85.05112878 AND lat <= 85.05112878),
    lng           DOUBLE PRECISION NOT NULL CHECK (lng >= -180.0 AND lng <= 180.0),
    is_active     BOOLEAN NOT NULL DEFAULT TRUE,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS restaurants_owner_idx ON restaurants(owner_user_id);

CREATE TABLE IF NOT EXISTS riders (
    id                 TEXT PRIMARY KEY,
    user_id            TEXT NOT NULL UNIQUE REFERENCES users(id),
    capacity           INT NOT NULL,
    current_load       INT NOT NULL DEFAULT 0,
    last_lat           DOUBLE PRECISION NULL CHECK (last_lat IS NULL OR (last_lat >= -85.05112878 AND last_lat <= 85.05112878)),
    last_lng           DOUBLE PRECISION NULL CHECK (last_lng IS NULL OR (last_lng >= -180.0 AND last_lng <= 180.0)),
    last_location_seq  BIGINT NOT NULL DEFAULT 0,
    last_seen_at       TIMESTAMPTZ NULL,
    online_status      TEXT NOT NULL DEFAULT 'OFFLINE' CHECK (online_status IN ('ONLINE', 'OFFLINE')),
    version            BIGINT NOT NULL DEFAULT 0,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CONSTRAINT valid_load CHECK (capacity > 0 AND current_load BETWEEN 0 AND capacity)
);

CREATE TABLE IF NOT EXISTS orders (
    id                     TEXT PRIMARY KEY,
    customer_id            TEXT NOT NULL REFERENCES users(id),
    restaurant_id          TEXT NOT NULL REFERENCES restaurants(id),
    rider_id               TEXT NULL REFERENCES riders(id),
    status                 TEXT NOT NULL CHECK (status IN ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED')),
    payment_status         TEXT NOT NULL DEFAULT 'UNPAID' CHECK (payment_status IN ('UNPAID', 'PAID', 'FAILED', 'REFUND_REVIEW')),
    currency               TEXT NOT NULL DEFAULT 'INR',
    total_minor            BIGINT NOT NULL CHECK (total_minor > 0),
    items                  JSONB NOT NULL DEFAULT '[]'::jsonb,
    pickup_lat             DOUBLE PRECISION NOT NULL CHECK (pickup_lat >= -85.05112878 AND pickup_lat <= 85.05112878),
    pickup_lng             DOUBLE PRECISION NOT NULL CHECK (pickup_lng >= -180.0 AND pickup_lng <= 180.0),
    dropoff_lat            DOUBLE PRECISION NOT NULL CHECK (dropoff_lat >= -85.05112878 AND dropoff_lat <= 85.05112878),
    dropoff_lng            DOUBLE PRECISION NOT NULL CHECK (dropoff_lng >= -180.0 AND dropoff_lng <= 180.0),
    accepted_at            TIMESTAMPTZ NULL,
    ready_at               TIMESTAMPTZ NULL,
    assigned_at            TIMESTAMPTZ NULL,
    picked_up_at           TIMESTAMPTZ NULL,
    delivered_at           TIMESTAMPTZ NULL,
    cancelled_at           TIMESTAMPTZ NULL,
    cancelled_by           TEXT NULL,
    cancel_reason          TEXT NULL,
    dispatch_generation    BIGINT NOT NULL DEFAULT 0,
    dispatch_cycle         INT NOT NULL DEFAULT 0,
    dispatch_exhausted     BOOLEAN NOT NULL DEFAULT FALSE,
    version                BIGINT NOT NULL DEFAULT 0,
    event_seq              BIGINT NOT NULL DEFAULT 0,
    is_batched             BOOLEAN NOT NULL DEFAULT FALSE,
    route_plan             JSONB NULL,
    surge_score            DOUBLE PRECISION NOT NULL DEFAULT 1.0,
    surge_cell             TEXT NULL,
    last_search_at         TIMESTAMPTZ NULL,
    last_search_reason     TEXT NULL,
    last_search_candidates INT NULL,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS orders_customer_idx ON orders(customer_id, created_at DESC);
CREATE INDEX IF NOT EXISTS orders_restaurant_idx ON orders(restaurant_id, created_at DESC);
CREATE INDEX IF NOT EXISTS orders_rider_active_idx ON orders(rider_id) WHERE rider_id IS NOT NULL AND status IN ('READY', 'PICKED_UP');
CREATE INDEX IF NOT EXISTS orders_ready_unassigned_idx ON orders(ready_at, id) WHERE status = 'READY' AND rider_id IS NULL;
CREATE INDEX IF NOT EXISTS orders_surge_cell_idx ON orders(surge_cell, ready_at) WHERE status = 'READY' AND rider_id IS NULL;

CREATE TABLE IF NOT EXISTS order_status_logs (
    id                  BIGSERIAL PRIMARY KEY,
    order_id            TEXT NOT NULL REFERENCES orders(id),
    from_status         TEXT NULL,
    to_status           TEXT NOT NULL,
    actor_id            TEXT NULL,
    actor_role          TEXT NOT NULL,
    reason              TEXT NULL,
    dispatch_generation BIGINT NOT NULL DEFAULT 0,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS order_status_logs_order_idx ON order_status_logs(order_id, id);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    customer_id     TEXT NOT NULL REFERENCES users(id),
    operation       TEXT NOT NULL,
    key             TEXT NOT NULL,
    request_hash    TEXT NOT NULL,
    response_status INT NOT NULL,
    response_body   BYTEA NOT NULL,
    order_id        TEXT NULL REFERENCES orders(id),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (customer_id, operation, key)
);

CREATE TABLE IF NOT EXISTS dispatch_jobs (
    id                 BIGSERIAL PRIMARY KEY,
    order_id           TEXT NOT NULL REFERENCES orders(id),
    generation         BIGINT NOT NULL,
    cycle              INT NOT NULL DEFAULT 0,
    status             TEXT NOT NULL CHECK (status IN ('SCHEDULED', 'PROCESSING', 'OFFERED', 'ASSIGNED', 'RETRY_WAIT', 'CANCELLED', 'EXHAUSTED')),
    attempt_count      INT NOT NULL DEFAULT 0,
    next_run_at        TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    last_error         TEXT NULL,
    last_search_reason TEXT NULL,
    surge_score        DOUBLE PRECISION NOT NULL DEFAULT 1.0,
    created_at         TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (order_id, generation)
);
CREATE INDEX IF NOT EXISTS dispatch_jobs_due_idx ON dispatch_jobs(next_run_at, id) WHERE status IN ('SCHEDULED', 'RETRY_WAIT');

CREATE TABLE IF NOT EXISTS dispatch_offers (
    id                  TEXT PRIMARY KEY,
    order_id            TEXT NOT NULL REFERENCES orders(id),
    rider_id            TEXT NOT NULL REFERENCES riders(id),
    dispatch_generation BIGINT NOT NULL,
    dispatch_cycle      INT NOT NULL DEFAULT 0,
    status              TEXT NOT NULL CHECK (status IN ('PENDING', 'ACCEPTED', 'REJECTED', 'EXPIRED', 'CANCELLED')),
    distance_km         DOUBLE PRECISION NOT NULL,
    is_batched          BOOLEAN NOT NULL DEFAULT FALSE,
    detour_km           DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    route_plan          JSONB NULL,
    surge_score         DOUBLE PRECISION NOT NULL DEFAULT 1.0,
    offered_at          TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    expires_at          TIMESTAMPTZ NOT NULL,
    responded_at        TIMESTAMPTZ NULL
);

CREATE UNIQUE INDEX IF NOT EXISTS one_pending_offer ON dispatch_offers(order_id) WHERE status = 'PENDING';
CREATE UNIQUE INDEX IF NOT EXISTS one_winning_offer ON dispatch_offers(order_id) WHERE status = 'ACCEPTED';
CREATE INDEX IF NOT EXISTS offer_deadlines ON dispatch_offers(expires_at, order_id) WHERE status = 'PENDING';
CREATE INDEX IF NOT EXISTS rider_pending_offers ON dispatch_offers(rider_id, expires_at) WHERE status = 'PENDING';
CREATE INDEX IF NOT EXISTS offer_order_cycle_idx ON dispatch_offers(order_id, dispatch_cycle, rider_id);

CREATE TABLE IF NOT EXISTS assignments (
    id                 BIGSERIAL PRIMARY KEY,
    order_id           TEXT NOT NULL REFERENCES orders(id),
    rider_id           TEXT NOT NULL REFERENCES riders(id),
    offer_id           TEXT NOT NULL UNIQUE REFERENCES dispatch_offers(id),
    assigned_at        TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    released_at        TIMESTAMPTZ NULL,
    release_reason     TEXT NULL,
    rider_capacity     INT NOT NULL CHECK (rider_capacity > 0),
    load_after_assign  INT NOT NULL,
    load_after_release INT NULL,
    CHECK (load_after_assign BETWEEN 1 AND rider_capacity),
    CHECK (load_after_release IS NULL OR load_after_release BETWEEN 0 AND rider_capacity)
);

CREATE UNIQUE INDEX IF NOT EXISTS one_active_assignment ON assignments(order_id) WHERE released_at IS NULL;
CREATE INDEX IF NOT EXISTS active_rider_work ON assignments(rider_id) WHERE released_at IS NULL;

CREATE TABLE IF NOT EXISTS rider_load_events (
    id          BIGSERIAL PRIMARY KEY,
    rider_id    TEXT NOT NULL REFERENCES riders(id),
    order_id    TEXT NOT NULL REFERENCES orders(id),
    event_type  TEXT NOT NULL CHECK (event_type IN ('ASSIGN', 'RELEASE')),
    delta       INT NOT NULL CHECK (delta IN (-1, 1)),
    load_after  INT NOT NULL,
    capacity    INT NOT NULL CHECK (capacity > 0),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CHECK (load_after BETWEEN 0 AND capacity)
);
CREATE INDEX IF NOT EXISTS rider_load_events_rider_idx ON rider_load_events(rider_id, id);

CREATE TABLE IF NOT EXISTS outbox (
    id              BIGSERIAL PRIMARY KEY,
    logical_key     TEXT NOT NULL UNIQUE,
    stream_name     TEXT NOT NULL,
    event_type      TEXT NOT NULL,
    aggregate_id    TEXT NOT NULL,
    payload         JSONB NOT NULL,
    attempts        INT NOT NULL DEFAULT 0,
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    lease_token     TEXT NULL,
    lease_until     TIMESTAMPTZ NULL,
    published_at    TIMESTAMPTZ NULL,
    last_error      TEXT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS outbox_unpublished ON outbox(next_attempt_at, id) WHERE published_at IS NULL;

CREATE TABLE IF NOT EXISTS consumer_receipts (
    consumer     TEXT NOT NULL,
    event_id     TEXT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (consumer, event_id)
);

CREATE TABLE IF NOT EXISTS payment_events (
    id                BIGSERIAL PRIMARY KEY,
    provider_event_id TEXT NOT NULL UNIQUE,
    order_id          TEXT NULL REFERENCES orders(id),
    event_type        TEXT NOT NULL,
    amount_minor      BIGINT NOT NULL,
    outcome           TEXT NOT NULL CHECK (outcome IN ('CAPTURED', 'FAILED', 'REFUND_REVIEW', 'IGNORED', 'REJECTED')),
    raw_sha256        TEXT NOT NULL,
    details           JSONB NOT NULL DEFAULT '{}'::jsonb,
    received_at       TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE UNIQUE INDEX IF NOT EXISTS one_captured_payment ON payment_events(order_id) WHERE outcome = 'CAPTURED';
CREATE INDEX IF NOT EXISTS payment_events_order_idx ON payment_events(order_id, id);

CREATE TABLE IF NOT EXISTS order_events (
    id         BIGSERIAL PRIMARY KEY,
    order_id   TEXT NOT NULL REFERENCES orders(id),
    seq        BIGINT NOT NULL,
    event_type TEXT NOT NULL,
    payload    JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    UNIQUE (order_id, seq)
);
CREATE INDEX IF NOT EXISTS order_events_order_id_idx ON order_events(order_id, id);
