CREATE TABLE IF NOT EXISTS inventory_by_product_zone (
    product_id text,
    zone_id text,
    available int,
    reserved int,
    last_event_ts timestamp,
    PRIMARY KEY ((product_id, zone_id))
);

CREATE TABLE IF NOT EXISTS inventory_by_product (
    product_id text,
    zone_id text,
    available int,
    reserved int,
    last_event_ts timestamp,
    total_available int STATIC,
    total_reserved int STATIC,
    PRIMARY KEY ((product_id), zone_id)
);

CREATE TABLE IF NOT EXISTS inventory_by_zone (
    zone_id text,
    product_id text,
    available int,
    reserved int,
    last_event_ts timestamp,
    PRIMARY KEY ((zone_id), product_id)
);

CREATE TABLE IF NOT EXISTS orders (
    order_id text,
    product_id text,
    zone_id text,
    quantity int,
    status text STATIC,
    PRIMARY KEY ((order_id), product_id, zone_id)
);

CREATE TABLE IF NOT EXISTS events_by_product (
    product_id text,
    event_ts timestamp,
    event_id text,
    zone_id text,
    event_type text,
    available_delta int,
    reserved_delta int,
    order_id text,
    PRIMARY KEY ((product_id), event_ts, event_id, zone_id)
) WITH CLUSTERING ORDER BY (event_ts DESC, event_id ASC, zone_id ASC);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id text PRIMARY KEY,
    processed_at timestamp
);
