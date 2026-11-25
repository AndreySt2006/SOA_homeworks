import os
from dataclasses import dataclass
from pathlib import Path

env = os.environ.get


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str = env("KAFKA_BOOTSTRAP_SERVERS", "kafka1:29092,kafka2:29092,kafka3:29092")
    topic: str = env("KAFKA_TOPIC", "movie-events")
    schema_registry_url: str = env("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
    schema_path: Path = Path(env("SCHEMA_PATH", "/schemas/movie_event.avsc"))
    publish_max_attempts: int = int(env("PUBLISH_MAX_ATTEMPTS", "5"))
    publish_backoff_base_s: float = float(env("PUBLISH_BACKOFF_BASE_SECONDS", "0.2"))
    publish_backoff_max_s: float = float(env("PUBLISH_BACKOFF_MAX_SECONDS", "5"))
    generator_enabled: bool = env("GENERATOR_ENABLED", "true").lower() == "true"
    generator_seed: int = int(env("GENERATOR_SEED", "42"))
    generator_backfill_days: int = int(env("GENERATOR_BACKFILL_DAYS", "14"))
    generator_new_users_per_day: int = int(env("GENERATOR_NEW_USERS_PER_DAY", "40"))
    generator_sessions_per_minute: float = float(env("GENERATOR_SESSIONS_PER_MINUTE", "30"))
    generator_time_scale: float = float(env("GENERATOR_TIME_SCALE", "600"))  # live sessions run this much faster than real time
    generator_state_dir: Path = Path(env("GENERATOR_STATE_DIR", "/data"))
