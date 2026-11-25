import logging
import threading
import time
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone

import clickhouse_connect
import psycopg
from apscheduler.schedulers.background import BackgroundScheduler
from apscheduler.triggers.cron import CronTrigger
from fastapi import FastAPI, HTTPException, Query, Response

from .clickhouse_repo import ClickHouseRepo
from .config import Settings
from .exporter import NoDataError, S3Exporter
from .pg_repo import PostgresRepo

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
logging.getLogger("apscheduler").setLevel(logging.WARNING)
log = logging.getLogger("aggregator")
settings = Settings()
lock = threading.Lock()


def run_cycle(ch: ClickHouseRepo, pg: PostgresRepo, dates: list[date] | None = None):
    with lock:
        started = time.monotonic()
        computed_at, today = ch.now()
        dates = ch.dates_to_recompute(today) if dates is None else dates
        log.info("aggregation started: %d dates", len(dates))
        aggregates = [ch.compute(d, today) for d in dates]
        pg_rows = pg.save(aggregates, computed_at)
        ch_rows = ch.save(aggregates, computed_at)
        log.info("aggregation finished: dates=%d events=%d pg_rows=%d ch_rows=%d in %.2fs", len(dates),
                 sum(a.events_processed for a in aggregates), pg_rows, ch_rows, time.monotonic() - started)
        return aggregates


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.ch = ClickHouseRepo(clickhouse_connect.get_client(
        host=settings.ch_host, username=settings.ch_user, password=settings.ch_password,
        autogenerate_session_id=False), settings.top_movies_limit)  # client is shared by threads
    app.state.pg = PostgresRepo(settings.pg_dsn)
    app.state.exporter = S3Exporter(settings, app.state.pg)

    def scheduled():
        try:
            run_cycle(app.state.ch, app.state.pg)
        except Exception:
            log.exception("aggregation failed, will retry next cycle")
    scheduler = BackgroundScheduler(timezone=timezone.utc)
    scheduler.add_job(scheduled, "interval", seconds=settings.agg_interval_seconds,
                      next_run_time=datetime.now(timezone.utc) + timedelta(seconds=30))
    scheduler.add_job(app.state.exporter.export_recent, CronTrigger.from_crontab(settings.export_cron, timezone.utc))
    scheduler.start()
    yield
    scheduler.shutdown(wait=False)


app = FastAPI(title="Aggregation Service", lifespan=lifespan)


@app.get("/health")
def health(response: Response):
    try:
        app.state.ch.now()
        psycopg.connect(settings.pg_dsn, connect_timeout=3).close()
    except Exception as exc:
        response.status_code = 503
        return {"status": str(exc)}
    return {"status": "ok"}


@app.post("/recompute")
def recompute(day: date = Query(alias="date")):
    try:
        agg = run_cycle(app.state.ch, app.state.pg, [day])[0]
    except Exception as exc:
        raise HTTPException(500, f"aggregation failed: {exc}") from exc
    return {"date": day.isoformat(), "events_processed": agg.events_processed,
            "metrics": dict((n, v) for n, dim, v in agg.metric_rows())}


@app.post("/export")
def export(day: date = Query(alias="date")):
    try:
        return app.state.exporter.export(day)
    except NoDataError as exc:
        raise HTTPException(404, str(exc)) from exc
    except Exception as exc:
        raise HTTPException(503, f"export failed: {exc}") from exc
