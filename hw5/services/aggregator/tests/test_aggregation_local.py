

import importlib.util
import json
import random
import re
from collections import defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path

import boto3
import psycopg
import pytest

from app.clickhouse_repo import ClickHouseRepo
from app.config import Settings
from app.exporter import S3Exporter
from app.main import run_cycle
from app.pg_repo import PostgresRepo

ROOT = Path(__file__).resolve().parents[3]
COLUMNS = ["event_id", "user_id", "movie_id", "event_type", "event_time", "device_type",
           "session_id", "progress_seconds", "kafka_partition", "kafka_offset"]


def to_row(e, offset):
    return [e["event_id"], e["user_id"], e["movie_id"], e["event_type"], e["timestamp"].replace(tzinfo=None),
            e["device_type"], e["session_id"], e["progress_seconds"], offset % 3, offset]


@pytest.fixture(scope="module")
def events(ch_client):
    spec = importlib.util.spec_from_file_location("gen", ROOT / "services/producer/app/generator.py")
    gen_module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gen_module)
    gen = gen_module.EventGenerator(random.Random(11), n_movies=25)
    today = datetime.now(timezone.utc).date()
    result = []
    for k in range(12, 0, -1):
        for _ in range(25):
            gen.new_user(today - timedelta(days=k))
        for user_events in gen.day_sessions(today - timedelta(days=k)):
            result += user_events
    ch_client.insert("analytics.movie_events", [to_row(e, i) for i, e in enumerate(result)], COLUMNS)
    return result


@pytest.fixture(scope="module")
def repos(ch_client, migrated_pg):
    return ClickHouseRepo(ch_client), PostgresRepo(migrated_pg, attempts=1)


def ground_truth(events, today):
    by_date, active, first_view = defaultdict(list), defaultdict(set), {}
    for e in events:
        d = e["timestamp"].date()
        by_date[d].append(e)
        active[d].add(e["user_id"])
        if e["event_type"] == "VIEW_STARTED":
            first_view[e["user_id"]] = min(first_view.get(e["user_id"], d), d)
    truth = {}
    for d, evs in by_date.items():
        starts = sum(e["event_type"] == "VIEW_STARTED" for e in evs)
        fins = [e["progress_seconds"] for e in evs if e["event_type"] == "VIEW_FINISHED"]
        cohort = {u for u, fd in first_view.items() if fd == d}
        views = defaultdict(int)
        for e in evs:
            views[e["movie_id"]] += e["event_type"] == "VIEW_STARTED"
        truth[d] = {
            "dau": len({e["user_id"] for e in evs}),
            "conversion": len(fins) / starts,
            "avg_view": sum(fins) / len(fins),
            "cohort_size": len(cohort),
            "retention": {n: 100 * len(cohort & active[d + timedelta(days=n)]) / len(cohort)
                          for n in range(8) if d + timedelta(days=n) <= today},
            "top": sorted(((m, v) for m, v in views.items() if v), key=lambda kv: (-kv[1], kv[0]))[:10],
        }
    return truth


def pg_value(dsn, d, name, dim=""):
    with psycopg.connect(dsn) as c:
        row = c.execute("SELECT value FROM daily_metrics WHERE metric_date=%s AND metric_name=%s AND dimension=%s",
                        (d, name, dim)).fetchone()
    return row and row[0]


def test_cycle_matches_ground_truth(repos, events, ch_client, migrated_pg):
    ch, pg = repos
    truth = ground_truth(events, ch.now()[1])
    aggregates = {a.metric_date: a for a in run_cycle(ch, pg)}
    assert set(aggregates) == set(truth)
    for d, t in truth.items():
        a = aggregates[d]
        assert a.scalars["dau"] == t["dau"]
        assert a.scalars["view_conversion"] == pytest.approx(t["conversion"])
        assert a.scalars["avg_view_seconds"] == pytest.approx(t["avg_view"])
        assert a.cohort_size == t["cohort_size"]
        assert {day: pct for day, _, pct in a.cohort} == pytest.approx(t["retention"], abs=1e-3)
        assert [(m, v) for _, m, v, _ in a.top_movies] == t["top"]
        assert pg_value(migrated_pg, d, "dau") == t["dau"]
        if 1 in t["retention"]:
            assert pg_value(migrated_pg, d, "retention_d1") == pytest.approx(t["retention"][1] / 100, abs=1e-5)
    assert run_cycle(ch, pg) == []  # nothing new -> nothing to recompute


def test_recompute_is_idempotent_and_removes_stale_rows(repos, events, migrated_pg):
    ch, pg = repos
    d = min(e["timestamp"].date() for e in events)
    with psycopg.connect(migrated_pg) as c:
        c.execute("INSERT INTO daily_metrics VALUES (%s, 'top_movie_views', 'gone', 1, now() - interval '1 day')", (d,))
    run_cycle(ch, pg, [d])

    def count():
        with psycopg.connect(migrated_pg) as c:
            return c.execute("SELECT count(*) FROM daily_metrics WHERE metric_date=%s", (d,)).fetchone()[0]

    before = count()
    run_cycle(ch, pg, [d])
    assert count() == before
    assert pg_value(migrated_pg, d, "top_movie_views", "gone") is None


def test_duplicates_ignored_and_new_data_recomputed(repos, events, ch_client, migrated_pg):
    ch, pg = repos
    d = max(e["timestamp"].date() for e in events)
    dau = pg_value(migrated_pg, d, "dau")
    dup = next(e for e in events if e["timestamp"].date() == d)
    new = {**dup, "event_id": "00000000-0000-4000-8000-000000000001", "user_id": "new-user"}
    ch_client.insert("analytics.movie_events", [to_row(dup, 10**6), to_row(new, 10**6 + 1)], COLUMNS)
    assert [a.metric_date for a in run_cycle(ch, pg)] == [d - timedelta(days=k) for k in range(7, -1, -1)]
    assert pg_value(migrated_pg, d, "dau") == dau + 1


def test_s3_export_overwrites(repos, events, s3_endpoint):
    exporter = S3Exporter(Settings(s3_endpoint=s3_endpoint, s3_access_key="x", s3_secret_key="x"), repos[1])
    d = datetime.now(timezone.utc).date() - timedelta(days=1)
    exporter.export(d)
    exporter.export_recent()
    s3 = boto3.client("s3", endpoint_url=s3_endpoint, aws_access_key_id="x", aws_secret_access_key="x",
                      region_name="us-east-1")
    keys = [o["Key"] for o in s3.list_objects_v2(Bucket="movie-analytics")["Contents"]]
    assert sorted(keys) == [f"daily/{d - timedelta(days=k)}/aggregates.json" for k in range(6, -1, -1)]
    doc = json.loads(s3.get_object(Bucket="movie-analytics", Key=f"daily/{d}/aggregates.json")["Body"].read())
    assert {"dau", "view_conversion", "avg_view_seconds", "retention_d1"} <= set(doc["summary"])


def test_grafana_queries(repos, events, ch_client):
    frm, to = "toDateTime(now() - INTERVAL 30 DAY)", "toDateTime(now())"
    results = {}
    for p in json.loads((ROOT / "grafana/dashboards/movie-analytics.json").read_text())["panels"]:
        sql = re.sub(r"\$__dateFilter\((\w+)\)", rf"\1 >= toDate({frm}) AND \1 <= toDate({to})", p["targets"][0]["rawSql"])
        results[p["title"]] = ch_client.query(sql.replace("$__fromTime", frm).replace("$__toTime", to))
        assert results[p["title"]].result_rows, p["title"]
    cohort = results["Retention Cohort Heatmap"]
    assert cohort.column_names == ["Cohort", "Users"] + [f"Day {d}" for d in range(8)]
    assert cohort.result_rows[-1][2] == 100 and None not in cohort.result_rows[-1]
    assert cohort.result_rows[0][-1] is None  # future days stay empty, not 0
