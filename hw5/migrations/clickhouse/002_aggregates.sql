CREATE TABLE IF NOT EXISTS analytics.agg_daily_metrics
(
    metric_date Date,
    metric_name LowCardinality(String),
    dimension   String DEFAULT '',
    value       Float64,
    computed_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(computed_at)
PARTITION BY toYYYYMM(metric_date)
ORDER BY (metric_date, metric_name, dimension);

CREATE TABLE IF NOT EXISTS analytics.agg_top_movies
(
    metric_date    Date,
    rank           UInt16,
    movie_id       String,
    views          UInt64,
    unique_viewers UInt64,
    computed_at    DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(computed_at)
PARTITION BY toYYYYMM(metric_date)
ORDER BY (metric_date, rank);

CREATE TABLE IF NOT EXISTS analytics.agg_retention_cohort
(
    cohort_date    Date,
    day_number     UInt8,
    cohort_size    UInt64,
    retained_users UInt64,
    retention_pct  Float64,
    computed_at    DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree(computed_at)
PARTITION BY toYYYYMM(cohort_date)
ORDER BY (cohort_date, day_number);
