import os
from dataclasses import dataclass

env = os.environ.get


@dataclass(frozen=True)
class Settings:
    ch_host: str = env("CLICKHOUSE_HOST", "clickhouse")
    ch_user: str = env("CLICKHOUSE_USER", "analytics")
    ch_password: str = env("CLICKHOUSE_PASSWORD", "analytics")
    pg_dsn: str = env("POSTGRES_DSN", "postgresql://metrics:metrics@postgres:5432/metrics")
    agg_interval_seconds: int = int(env("AGG_INTERVAL_SECONDS", "300"))
    top_movies_limit: int = int(env("TOP_MOVIES_LIMIT", "10"))
    export_cron: str = env("EXPORT_CRON", "15 0 * * *")
    export_days: int = int(env("EXPORT_DAYS", "7"))
    s3_endpoint: str = env("S3_ENDPOINT_URL", "http://s3:8333")
    s3_access_key: str = env("S3_ACCESS_KEY", "s3")
    s3_secret_key: str = env("S3_SECRET_KEY", "s3")
    s3_bucket: str = env("S3_BUCKET", "movie-analytics")
