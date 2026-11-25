CREATE TABLE IF NOT EXISTS analytics.movie_events_queue
(
    event_id         String,
    user_id          String,
    movie_id         String,
    event_type       Enum8('VIEW_STARTED' = 1, 'VIEW_FINISHED' = 2, 'VIEW_PAUSED' = 3,
                           'VIEW_RESUMED' = 4, 'LIKED' = 5, 'SEARCHED' = 6),
    timestamp        DateTime64(3, 'UTC'),
    device_type      Enum8('MOBILE' = 1, 'DESKTOP' = 2, 'TV' = 3, 'TABLET' = 4),
    session_id       String,
    progress_seconds Nullable(Int32)
)
ENGINE = Kafka
SETTINGS
    kafka_broker_list = '{{KAFKA_BROKERS}}',
    kafka_topic_list = '{{KAFKA_TOPIC}}',
    kafka_group_name = 'clickhouse-movie-events',
    kafka_format = 'AvroConfluent',
    format_avro_schema_registry_url = '{{SCHEMA_REGISTRY_URL}}',
    kafka_handle_error_mode = 'stream';

CREATE TABLE IF NOT EXISTS analytics.movie_events
(
    event_id         UUID,
    user_id          String,
    movie_id         LowCardinality(String),
    event_type       Enum8('VIEW_STARTED' = 1, 'VIEW_FINISHED' = 2, 'VIEW_PAUSED' = 3,
                           'VIEW_RESUMED' = 4, 'LIKED' = 5, 'SEARCHED' = 6),
    event_time       DateTime64(3, 'UTC'),
    event_date       Date DEFAULT toDate(event_time),
    device_type      Enum8('MOBILE' = 1, 'DESKTOP' = 2, 'TV' = 3, 'TABLET' = 4),
    session_id       String,
    progress_seconds Nullable(UInt32),
    kafka_partition  UInt16,
    kafka_offset     UInt64,
    ingested_at      DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, user_id, event_id);

CREATE TABLE IF NOT EXISTS analytics.movie_events_errors
(
    received_at     DateTime64(3, 'UTC') DEFAULT now64(3),
    kafka_partition UInt16,
    kafka_offset    UInt64,
    raw_message     String,
    error           String
)
ENGINE = MergeTree
ORDER BY received_at
TTL toDateTime(received_at) + INTERVAL 30 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.movie_events_mv TO analytics.movie_events AS
SELECT
    toUUID(event_id)                           AS event_id,
    user_id,
    movie_id,
    event_type,
    timestamp                                  AS event_time,
    device_type,
    session_id,
    CAST(progress_seconds, 'Nullable(UInt32)') AS progress_seconds,
    _partition                                 AS kafka_partition,
    _offset                                    AS kafka_offset
FROM analytics.movie_events_queue
WHERE length(_error) = 0 AND toUUIDOrNull(movie_events_queue.event_id) IS NOT NULL;

CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.movie_events_errors_mv TO analytics.movie_events_errors AS
SELECT
    _partition                                                             AS kafka_partition,
    _offset                                                                AS kafka_offset,
    _raw_message                                                           AS raw_message,
    if(length(_error) > 0, _error, concat('invalid event_id: ', event_id)) AS error
FROM analytics.movie_events_queue
WHERE length(_error) > 0 OR toUUIDOrNull(event_id) IS NULL;

CREATE TABLE IF NOT EXISTS analytics.user_first_view
(
    user_id         String,
    first_view_date AggregateFunction(min, Date)
)
ENGINE = AggregatingMergeTree
ORDER BY user_id;

CREATE MATERIALIZED VIEW IF NOT EXISTS analytics.user_first_view_mv TO analytics.user_first_view AS
SELECT user_id, minState(event_date) AS first_view_date
FROM analytics.movie_events
WHERE event_type = 'VIEW_STARTED'
GROUP BY user_id;
