import logging
import time
from datetime import date, datetime

import psycopg

log = logging.getLogger("aggregator.pg")

UPSERT = """
INSERT INTO daily_metrics (metric_date, metric_name, dimension, value, computed_at)
VALUES (%s, %s, %s, %s, %s)
ON CONFLICT (metric_date, metric_name, dimension) DO UPDATE
SET value = EXCLUDED.value, computed_at = EXCLUDED.computed_at
"""


class PostgresRepo:
    def __init__(self, dsn: str, attempts: int = 5):
        self.dsn = dsn
        self.attempts = attempts

    def _tx(self, fn):
        for attempt in range(1, self.attempts + 1):
            try:
                with psycopg.connect(self.dsn, connect_timeout=5) as conn:
                    return fn(conn)
            except psycopg.OperationalError as exc:
                if attempt == self.attempts:
                    raise
                log.warning("postgres error, retry %d/%d: %s", attempt, self.attempts, exc)
                time.sleep(min(2**attempt, 30))

    def save(self, aggregates, computed_at: datetime) -> int:
        rows = [(a.metric_date, n, dim, v, computed_at) for a in aggregates for n, dim, v in a.pg_rows()]

        def tx(conn):
            conn.cursor().executemany(UPSERT, rows)
            conn.execute("DELETE FROM daily_metrics WHERE metric_date = ANY(%s) AND computed_at < %s",
                         ([a.metric_date for a in aggregates], computed_at))
            return len(rows)

        return self._tx(tx) if rows else 0

    def fetch_metrics(self, d: date) -> list[dict]:
        rows = self._tx(lambda c: c.execute(
            "SELECT metric_name, dimension, value, computed_at FROM daily_metrics "
            "WHERE metric_date = %s ORDER BY metric_name, dimension", (d,)).fetchall())
        return [{"metric_name": n, "dimension": dim, "value": v, "computed_at": ts.isoformat()} for n, dim, v, ts in rows]
