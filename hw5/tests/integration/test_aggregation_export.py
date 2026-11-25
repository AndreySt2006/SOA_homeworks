"""Known events on a random 2001 date -> /recompute -> PostgreSQL -> /export -> S3."""

from __future__ import annotations

import json
import os
import random
import uuid
from datetime import date, datetime, time, timedelta, timezone

import boto3
import psycopg
import pytest

from conftest import wait_for

PG_DSN = os.environ.get("POSTGRES_DSN", "postgresql://metrics:metrics@localhost:5432/metrics")
BUCKET = os.environ.get("S3_BUCKET", "movie-analytics")


@pytest.fixture
def scenario(producer, ch):
    day = date(2001, 1, 1) + timedelta(days=random.randint(0, 350))
    tag = uuid.uuid4().hex[:8]
    u1, u2, u3 = (f"it-agg-{tag}-{i}" for i in (1, 2, 3))
    at = lambda d, h: datetime.combine(d, time(h), tzinfo=timezone.utc).isoformat()  # noqa: E731
    nxt = day + timedelta(days=1)
    events = [
        # u1: watched a movie to the end on day D and came back on D+1
        (u1, "VIEW_STARTED", at(day, 10), 0, "movie-it-A"),
        (u1, "VIEW_PAUSED", at(day, 11), 1800, "movie-it-A"),
        (u1, "VIEW_RESUMED", at(day, 12), 1800, "movie-it-A"),
        (u1, "VIEW_FINISHED", at(day, 13), 3600, "movie-it-A"),
        (u1, "LIKED", at(day, 13), None, "movie-it-A"),
        (u1, "VIEW_STARTED", at(nxt, 10), 0, "movie-it-B"),
        # u2: started and abandoned
        (u2, "VIEW_STARTED", at(day, 15), 0, "movie-it-A"),
        (u2, "VIEW_PAUSED", at(day, 16), 600, "movie-it-A"),
        # u3: only searched (not part of the viewing cohort)
        (u3, "SEARCHED", at(day, 18), None, "movie-it-B"),
    ]
    ids = []
    for user, etype, ts, progress, movie in events:
        resp = producer.post("/events", json={
            "user_id": user, "movie_id": movie, "event_type": etype, "timestamp": ts,
            "device_type": "DESKTOP", "session_id": f"{user}-{ts[:10]}", "progress_seconds": progress,
        })
        assert resp.status_code == 201, resp.text
        ids.append(resp.json()["event_id"])

    wait_for(
        lambda: ch.query(
            "SELECT count() FROM analytics.movie_events WHERE event_id IN {ids:Array(UUID)}",
            parameters={"ids": ids},
        ).result_rows[0][0] == len(ids),
        timeout=90,
        what="all scenario events in ClickHouse",
    )
    yield day, (u1, u2, u3)

    # the scheduler may also have aggregated neighbouring dates
    users = [u1, u2, u3]
    lo, hi = day - timedelta(days=7), day + timedelta(days=1)
    for table in ("movie_events", "user_first_view"):
        ch.command(f"DELETE FROM analytics.{table} WHERE user_id IN {{u:Array(String)}}", parameters={"u": users})
    for table, col in (("agg_daily_metrics", "metric_date"), ("agg_top_movies", "metric_date"),
                       ("agg_retention_cohort", "cohort_date")):
        ch.command(f"DELETE FROM analytics.{table} WHERE {col} BETWEEN {{lo:Date}} AND {{hi:Date}}",
                   parameters={"lo": lo, "hi": hi})
    with psycopg.connect(PG_DSN) as conn:
        conn.execute("DELETE FROM daily_metrics WHERE metric_date BETWEEN %s AND %s", (lo, hi))
    s3 = s3_client()
    s3.delete_object(Bucket=BUCKET, Key=f"daily/{day.isoformat()}/aggregates.json")


def s3_client():
    return boto3.client(
        "s3",
        endpoint_url=os.environ.get("S3_ENDPOINT_URL", "http://localhost:9002"),
        aws_access_key_id=os.environ.get("S3_ACCESS_KEY", "s3"),
        aws_secret_access_key=os.environ.get("S3_SECRET_KEY", "s3"),
        region_name="us-east-1",
    )


def pg_metrics(day: date) -> dict[tuple[str, str], float]:
    with psycopg.connect(PG_DSN) as conn:
        rows = conn.execute(
            "SELECT metric_name, dimension, value FROM daily_metrics WHERE metric_date = %s", (day,)
        ).fetchall()
    return {(n, d): v for n, d, v in rows}


def test_recompute_writes_correct_metrics_to_postgres_and_exports_to_s3(aggregator, scenario):
    day, _ = scenario

    resp = aggregator.post("/recompute", params={"date": day.isoformat()})
    assert resp.status_code == 200, resp.text
    assert resp.json()["events_processed"] == 8  # events of day D (u1's D+1 event is not counted)

    m = pg_metrics(day)
    assert m[("dau", "")] == 3
    assert m[("view_starts", "")] == 2
    assert m[("view_finishes", "")] == 1
    assert m[("view_conversion", "")] == pytest.approx(0.5)
    assert m[("avg_view_seconds", "")] == pytest.approx(3600)
    assert m[("retention_cohort_size", "")] == 2  # u1, u2 (u3 never started a view)
    assert m[("retention_d1", "")] == pytest.approx(0.5)  # only u1 came back on D+1
    assert m[("retention_cohort_pct", "day_0")] == pytest.approx(100)
    assert m[("top_movie_rank", "movie-it-A")] == 1
    assert m[("top_movie_views", "movie-it-A")] == 2

    # idempotency: the second recomputation updates, never duplicates
    assert aggregator.post("/recompute", params={"date": day.isoformat()}).status_code == 200
    assert pg_metrics(day) == m

    # S3 export, re-export overwrites the same object
    for _ in range(2):
        resp = aggregator.post("/export", params={"date": day.isoformat()})
        assert resp.status_code == 200, resp.text
    key = f"daily/{day.isoformat()}/aggregates.json"
    assert resp.json()["uri"] == f"s3://{BUCKET}/{key}"
    s3 = s3_client()
    listed = s3.list_objects_v2(Bucket=BUCKET, Prefix=f"daily/{day.isoformat()}/")
    assert [o["Key"] for o in listed["Contents"]] == [key]
    doc = json.loads(s3.get_object(Bucket=BUCKET, Key=key)["Body"].read())
    assert doc["date"] == day.isoformat()
    assert doc["summary"]["dau"] == 3
    assert doc["summary"]["retention_d1"] == pytest.approx(0.5)
    assert all({"metric_name", "dimension", "value", "computed_at"} <= set(row) for row in doc["metrics"])
