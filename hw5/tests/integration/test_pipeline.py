"""Producer HTTP API -> Kafka -> ClickHouse; unique user ids and cleanup keep reruns isolated."""

from __future__ import annotations

import os
import uuid
from datetime import datetime, timedelta, timezone

import httpx
import pytest
from confluent_kafka.admin import AdminClient, ConfigResource

from conftest import wait_for

SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092")
TOPIC = os.environ.get("KAFKA_TOPIC", "movie-events")


@pytest.fixture
def test_user(ch):
    user_id = f"it-{uuid.uuid4().hex[:12]}"
    yield user_id
    ch.command("DELETE FROM analytics.movie_events WHERE user_id = {u:String}", parameters={"u": user_id})
    ch.command("DELETE FROM analytics.user_first_view WHERE user_id = {u:String}", parameters={"u": user_id})


def fetch_event(ch, event_id: str):
    res = ch.query(
        "SELECT user_id, toString(movie_id), toString(event_type), event_time, toString(device_type), "
        "session_id, progress_seconds, kafka_partition "
        "FROM analytics.movie_events FINAL WHERE event_id = {id:UUID}",
        parameters={"id": event_id},
    )
    return res.result_rows


def test_schema_is_registered_with_version():
    versions = httpx.get(f"{SCHEMA_REGISTRY_URL}/subjects/{TOPIC}-value/versions").json()
    assert 1 in versions
    latest = httpx.get(f"{SCHEMA_REGISTRY_URL}/subjects/{TOPIC}-value/versions/latest").json()
    assert latest.get("schemaType", "AVRO") == "AVRO"  # Schema Registry omits the type for Avro
    assert "MovieEvent" in latest["schema"]


def test_topic_partitions_and_replication():
    admin = AdminClient({"bootstrap.servers": KAFKA})
    topic = admin.list_topics(topic=TOPIC, timeout=10).topics[TOPIC]
    assert len(topic.partitions) >= 3
    assert all(len(p.replicas) >= 2 for p in topic.partitions.values())
    res = ConfigResource(ConfigResource.Type.TOPIC, TOPIC)
    cfg = admin.describe_configs([res])[res].result()
    assert int(cfg["min.insync.replicas"].value) >= 1


def test_event_travels_from_producer_to_clickhouse(producer, ch, test_user):
    ts = datetime.now(timezone.utc).replace(microsecond=123000) - timedelta(seconds=5)
    payload = {
        "user_id": test_user,
        "movie_id": "movie-it-0001",
        "event_type": "VIEW_PAUSED",
        "timestamp": ts.isoformat(),
        "device_type": "TABLET",
        "session_id": f"session-{uuid.uuid4().hex[:8]}",
        "progress_seconds": 1234,
    }
    resp = producer.post("/events", json=payload)
    assert resp.status_code == 201, resp.text
    body = resp.json()
    event_id = body["event_id"]
    uuid.UUID(event_id)
    assert body["partition"] in range(3)

    rows = wait_for(lambda: fetch_event(ch, event_id), timeout=60, what="event in ClickHouse")
    assert len(rows) == 1
    user_id, movie_id, event_type, event_time, device, session_id, progress, partition = rows[0]
    assert user_id == test_user
    assert movie_id == payload["movie_id"]
    assert event_type == "VIEW_PAUSED"
    assert event_time.replace(tzinfo=timezone.utc) == ts
    assert device == "TABLET"
    assert session_id == payload["session_id"]
    assert progress == 1234
    assert partition == body["partition"]


def test_client_event_id_and_null_progress(producer, ch, test_user):
    event_id = str(uuid.uuid4())
    payload = {
        "event_id": event_id,
        "user_id": test_user,
        "movie_id": "movie-it-0002",
        "event_type": "LIKED",
        "device_type": "MOBILE",
        "session_id": "s-like",
    }
    resp = producer.post("/events", json=payload)
    assert resp.status_code == 201, resp.text
    assert resp.json()["event_id"] == event_id
    rows = wait_for(lambda: fetch_event(ch, event_id), timeout=60, what="LIKED event in ClickHouse")
    assert rows[0][2] == "LIKED"
    assert rows[0][6] is None  # progress_seconds is NULL for non-view events


def test_events_of_one_user_share_a_partition(producer, test_user):
    partitions = set()
    for i, event_type in enumerate(["VIEW_STARTED", "VIEW_PAUSED", "VIEW_RESUMED", "VIEW_FINISHED"]):
        resp = producer.post("/events", json={
            "user_id": test_user, "movie_id": "movie-it-0003", "event_type": event_type,
            "device_type": "TV", "session_id": "s-order", "progress_seconds": i * 600,
        })
        assert resp.status_code == 201, resp.text
        partitions.add(resp.json()["partition"])
    assert len(partitions) == 1


@pytest.mark.parametrize(
    "bad",
    [
        {"event_type": "WATCHED"},
        {"device_type": "FRIDGE"},
        {"progress_seconds": None},
        {"progress_seconds": -5},
        {"timestamp": "2026-01-01T00:00:00"},  # no timezone
        {"user_id": ""},
    ],
)
def test_invalid_events_are_rejected(producer, bad):
    payload = {
        "user_id": "it-invalid", "movie_id": "m", "event_type": "VIEW_STARTED",
        "device_type": "TV", "session_id": "s", "progress_seconds": 0,
    }
    payload.update(bad)
    resp = producer.post("/events", json=payload)
    assert resp.status_code == 422, resp.text
