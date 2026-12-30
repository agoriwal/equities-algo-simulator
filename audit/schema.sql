CREATE TABLE IF NOT EXISTS order_events (
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    seq BIGINT NOT NULL,
    ts_ns BIGINT NOT NULL,
    order_id BIGINT NOT NULL,
    event_type TEXT NOT NULL,
    payload JSONB NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW (),
    PRIMARY KEY (topic, partition_id, kafka_offset)
);

CREATE TABLE IF NOT EXISTS order_events_dead (
    id BIGSERIAL PRIMARY KEY,
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    raw_payload TEXT NOT NULL,
    error_reason TEXT NOT NULL,
    failed_at TIMESTAMPTZ NOT NULL DEFAULT NOW ()
);

CREATE TABLE IF NOT EXISTS parent_orders (
    order_id BIGINT PRIMARY KEY,
    client_id TEXT NOT NULL,
    cl_ord_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    ord_type TEXT NOT NULL,
    tif TEXT NOT NULL,
    strategy TEXT NOT NULL,
    limit_price BIGINT NOT NULL,
    order_qty BIGINT NOT NULL,
    cum_qty BIGINT NOT NULL DEFAULT 0,
    leaves_qty BIGINT NOT NULL,
    state TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW ()
);

CREATE TABLE IF NOT EXISTS child_slices (
    child_order_id BIGINT PRIMARY KEY,
    order_id BIGINT NOT NULL REFERENCES parent_orders (order_id),
    venue_id TEXT NOT NULL,
    price BIGINT NOT NULL,
    qty BIGINT NOT NULL,
    status TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW ()
);

CREATE TABLE IF NOT EXISTS executions (
    exec_seq BIGINT PRIMARY KEY,
    order_id BIGINT NOT NULL REFERENCES parent_orders (order_id),
    child_order_id BIGINT NOT NULL,
    venue_id TEXT NOT NULL,
    fill_price BIGINT NOT NULL,
    fill_qty BIGINT NOT NULL,
    ts_ns BIGINT NOT NULL
);
