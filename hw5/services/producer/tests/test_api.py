"""HTTP layer of the producer with Kafka replaced by a fake publisher."""

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

import app.main as main
from app.kafka_publisher import DeliveryResult, PublishError, load_schema, validate_record
from app.config import Settings

SCHEMA = Path(__file__).resolve().parents[3] / "schemas" / "movie_event.avsc"


class FakePublisher:
    def __init__(self, settings):
        self.parsed = load_schema(Settings(schema_path=SCHEMA))[1]
        self.sent = []
        self.fail = False

    def start(self):
        pass

    def close(self):
        pass

    def is_healthy(self):
        return not self.fail

    async def publish(self, record):
        validate_record(record, self.parsed)
        if self.fail:
            raise PublishError("all brokers down")
        self.sent.append(record)
        return DeliveryResult(record["event_id"], 1, len(self.sent))


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(main, "KafkaPublisher", FakePublisher)
    monkeypatch.setattr(main, "settings", Settings(schema_path=SCHEMA, generator_enabled=False))
    with TestClient(main.app) as c:
        yield c


EVENT = {
    "user_id": "u-1", "movie_id": "m-1", "event_type": "VIEW_STARTED",
    "timestamp": "2026-11-20T10:00:00Z", "device_type": "TV", "session_id": "s-1", "progress_seconds": 0,
}


def test_publish_returns_event_id(client):
    resp = client.post("/events", json=EVENT)
    assert resp.status_code == 201
    body = resp.json()
    assert body["partition"] == 1 and body["offset"] == 1
    sent = main.app.state.publisher.sent[0]
    assert sent["event_id"] == body["event_id"]
    assert sent["user_id"] == "u-1"


def test_validation_error_is_422_and_nothing_is_sent(client):
    resp = client.post("/events", json={**EVENT, "event_type": "NOPE"})
    assert resp.status_code == 422
    assert main.app.state.publisher.sent == []


def test_kafka_unavailable_is_503(client):
    main.app.state.publisher.fail = True
    assert client.post("/events", json=EVENT).status_code == 503
    assert client.get("/health").status_code == 503
