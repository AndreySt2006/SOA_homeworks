import random
from collections import defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pytest
from pydantic import ValidationError

from app.config import Settings
from app.generator import EventGenerator
from app.kafka_publisher import EventValidationError, backoff_delay, load_schema, validate_record
from app.models import MovieEventIn

SCHEMA = Path(__file__).resolve().parents[3] / "schemas" / "movie_event.avsc"


@pytest.fixture(scope="module")
def parsed_schema():
    return load_schema(Settings(schema_path=SCHEMA))[1]


def valid_payload(**overrides):
    payload = {
        "user_id": "u-1",
        "movie_id": "m-1",
        "event_type": "VIEW_STARTED",
        "timestamp": "2026-11-20T10:00:00Z",
        "device_type": "TV",
        "session_id": "s-1",
        "progress_seconds": 0,
    }
    payload.update(overrides)
    return payload


def test_valid_event_matches_avro_schema(parsed_schema):
    event = MovieEventIn(**valid_payload())
    record = event.to_avro()
    validate_record(record, parsed_schema)
    assert record["timestamp"].tzinfo == timezone.utc


def test_timestamp_is_normalized_to_utc():
    event = MovieEventIn(**valid_payload(timestamp="2026-11-20T12:00:00+02:00"))
    assert event.timestamp == datetime(2026, 11, 20, 10, 0, tzinfo=timezone.utc)


@pytest.mark.parametrize(
    "overrides",
    [
        {"event_type": "WATCHED"},
        {"device_type": "FRIDGE"},
        {"progress_seconds": -1},
        {"progress_seconds": None},  # required for VIEW_*
        {"event_type": "LIKED", "progress_seconds": 10},  # must be null for LIKED
        {"timestamp": "2026-11-20T10:00:00"},  # no timezone
        {"timestamp": (datetime.now(timezone.utc) + timedelta(days=1)).isoformat()},
        {"user_id": ""},
        {"event_id": "not-a-uuid"},
        {"unknown_field": 1},
    ],
)
def test_invalid_events_are_rejected(overrides):
    with pytest.raises(ValidationError):
        MovieEventIn(**valid_payload(**overrides))


def test_avro_validation_rejects_bad_record(parsed_schema):
    record = MovieEventIn(**valid_payload()).to_avro()
    record["event_type"] = "UNKNOWN"
    with pytest.raises(EventValidationError):
        validate_record(record, parsed_schema)


def test_backoff_grows_exponentially_and_is_capped():
    rng = random.Random(1)
    delays = [backoff_delay(a, 0.2, 5.0, rng) for a in range(1, 10)]
    for attempt, d in enumerate(delays, start=1):
        exp = min(5.0, 0.2 * 2 ** (attempt - 1))
        assert exp / 2 <= d <= exp
    assert max(delays) <= 5.0


def test_generator_produces_realistic_valid_sessions(parsed_schema):
    gen = EventGenerator(random.Random(7), n_movies=20)
    start_day = date(2026, 11, 1)
    for k in range(10):
        day = start_day + timedelta(days=k)
        for _ in range(20):
            gen.new_user(day)
        for user_events in gen.day_sessions(day):
            sessions = defaultdict(list)
            for e in user_events:
                validate_record(e, parsed_schema)
                MovieEventIn(**e)  # passes API validation too
                sessions[e["session_id"]].append(e)
            # one user's events are ordered by time
            ts = [e["timestamp"] for e in user_events]
            assert ts == sorted(ts)
            for events in sessions.values():
                types = [e["event_type"] for e in events]
                assert "VIEW_STARTED" in types
                start_idx = types.index("VIEW_STARTED")
                if "VIEW_FINISHED" in types:
                    assert types.index("VIEW_FINISHED") > start_idx
                    assert types.count("VIEW_FINISHED") == 1
                if "LIKED" in types:
                    assert "VIEW_FINISHED" in types
                progress = [e["progress_seconds"] for e in events if e["progress_seconds"] is not None]
                assert progress == sorted(progress)
                assert progress[0] == 0
                assert len({e["movie_id"] for e in events}) == 1
                # pause/resume pairs alternate
                pr = [t for t in types if t in ("VIEW_PAUSED", "VIEW_RESUMED")]
                for i, t in enumerate(pr):
                    assert t == ("VIEW_PAUSED" if i % 2 == 0 else "VIEW_RESUMED")


def test_generator_retention_decays():
    gen = EventGenerator(random.Random(3))
    user = gen.new_user(date(2026, 11, 1))
    p = [gen.return_probability(user, date(2026, 11, 1) + timedelta(days=d)) for d in range(10)]
    assert p[0] == 1.0
    assert all(p[i] >= p[i + 1] for i in range(1, 9))
