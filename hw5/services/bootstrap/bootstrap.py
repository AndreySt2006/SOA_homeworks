import logging
import os
import re
import time
from pathlib import Path

import clickhouse_connect
import psycopg
from confluent_kafka.admin import AdminClient, NewTopic
from confluent_kafka.schema_registry import Schema, SchemaRegistryClient

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s bootstrap %(message)s")
log = logging.getLogger("bootstrap")

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka1:29092,kafka2:29092,kafka3:29092")
TOPIC = os.environ.get("KAFKA_TOPIC", "movie-events")
PARTITIONS = int(os.environ.get("KAFKA_TOPIC_PARTITIONS", "3"))
REPLICATION = int(os.environ.get("KAFKA_TOPIC_REPLICATION_FACTOR", "3"))
MIN_ISR = os.environ.get("KAFKA_TOPIC_MIN_INSYNC_REPLICAS", "2")
SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
SCHEMA_PATH = Path(os.environ.get("SCHEMA_PATH", "/schemas/movie_event.avsc"))
MIGRATIONS_DIR = Path(os.environ.get("MIGRATIONS_DIR", "/migrations"))
PG_DSN = os.environ.get("POSTGRES_DSN", "postgresql://metrics:metrics@postgres:5432/metrics")


def retry(fn, attempts=30, delay=2.0):
    for attempt in range(1, attempts + 1):
        try:
            return fn()
        except Exception as exc:
            if attempt == attempts:
                raise
            log.warning("%s (attempt %d/%d)", exc, attempt, attempts)
            time.sleep(delay)


def create_topic():
    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP})
    if TOPIC not in retry(lambda: admin.list_topics(timeout=10)).topics:
        topic = NewTopic(TOPIC, PARTITIONS, REPLICATION, config={"min.insync.replicas": MIN_ISR})
        try:
            admin.create_topics([topic])[TOPIC].result()
        except Exception as exc:
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise
    partitions = admin.list_topics(topic=TOPIC, timeout=10).topics[TOPIC].partitions
    log.info("topic %s: %s", TOPIC, {p.id: p.replicas for p in partitions.values()})


def register_schema():
    client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    subject = f"{TOPIC}-value"
    retry(client.get_subjects)
    client.set_compatibility(subject_name=subject, level="BACKWARD")
    schema_id = client.register_schema(subject, Schema(SCHEMA_PATH.read_text(), schema_type="AVRO"))
    log.info("schema %s: version=%d id=%d", subject, client.get_latest_version(subject).version, schema_id)


def split_sql(sql, params):
    for key, value in params.items():
        sql = sql.replace("{{" + key + "}}", value)
    return [s.strip() for s in re.sub(r"--[^\n]*", "", sql).split(";") if s.strip()]


def migrate_clickhouse():
    client = retry(lambda: clickhouse_connect.get_client(
        host=os.environ.get("CLICKHOUSE_HOST", "clickhouse"),
        username=os.environ.get("CLICKHOUSE_USER", "analytics"),
        password=os.environ.get("CLICKHOUSE_PASSWORD", "analytics"),
    ))
    client.command("CREATE DATABASE IF NOT EXISTS analytics")
    client.command("CREATE TABLE IF NOT EXISTS analytics.schema_migrations (version String) ENGINE = MergeTree ORDER BY version")
    applied = {r[0] for r in client.query("SELECT version FROM analytics.schema_migrations").result_rows}
    params = {"KAFKA_BROKERS": KAFKA_BOOTSTRAP, "KAFKA_TOPIC": TOPIC, "SCHEMA_REGISTRY_URL": SCHEMA_REGISTRY_URL}
    for path in sorted((MIGRATIONS_DIR / "clickhouse").glob("*.sql")):
        if path.name not in applied:
            for stmt in split_sql(path.read_text(), params):
                client.command(stmt)
            client.insert("analytics.schema_migrations", [[path.name]], column_names=["version"])
            log.info("clickhouse migration %s applied", path.name)


def migrate_postgres():
    with retry(lambda: psycopg.connect(PG_DSN)) as conn:
        conn.execute("CREATE TABLE IF NOT EXISTS schema_migrations (version TEXT PRIMARY KEY)")
        applied = {r[0] for r in conn.execute("SELECT version FROM schema_migrations")}
        for path in sorted((MIGRATIONS_DIR / "postgres").glob("*.sql")):
            if path.name not in applied:
                conn.execute(path.read_text())
                conn.execute("INSERT INTO schema_migrations VALUES (%s)", (path.name,))
                log.info("postgres migration %s applied", path.name)


if __name__ == "__main__":
    create_topic()
    register_schema()
    migrate_clickhouse()
    migrate_postgres()
