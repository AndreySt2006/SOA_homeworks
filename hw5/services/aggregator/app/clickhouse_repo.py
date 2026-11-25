from dataclasses import dataclass, field
from datetime import date, datetime, timedelta

from . import queries as q


@dataclass
class DateAggregates:
    metric_date: date
    scalars: dict[str, float] = field(default_factory=dict)
    top_movies: list[tuple[int, str, int, int]] = field(default_factory=list)  # rank, movie, views, viewers
    cohort_size: int = 0
    cohort: list[tuple[int, int, float]] = field(default_factory=list)  # day, retained, pct

    @property
    def events_processed(self) -> int:
        return int(self.scalars["events_total"])

    def retention(self, day: int) -> float | None:
        return next((pct / 100 for d, _, pct in self.cohort if d == day), None)

    def metric_rows(self) -> list[tuple[str, str, float]]:
        rows = [(name, "", value) for name, value in self.scalars.items()]
        rows.append(("retention_cohort_size", "", self.cohort_size))
        rows += [(f"retention_d{d}", "", self.retention(d)) for d in (1, 7) if self.retention(d) is not None]
        return rows

    def pg_rows(self) -> list[tuple[str, str, float]]:
        rows = self.metric_rows()
        for rank, movie, views, _ in self.top_movies:
            rows += [("top_movie_views", movie, views), ("top_movie_rank", movie, rank)]
        rows += [("retention_cohort_pct", f"day_{day}", pct) for day, _, pct in self.cohort]
        return rows


class ClickHouseRepo:
    def __init__(self, client, top_limit: int = 10):
        self.client = client
        self.top_limit = top_limit

    def _rows(self, sql: str, **params) -> list[tuple]:
        return self.client.query(sql, parameters=params).result_rows

    def now(self) -> tuple[datetime, date]:
        return self._rows("SELECT now64(3, 'UTC'), today()")[0]

    def dates_to_recompute(self, today: date) -> list[date]:
        dirty = [r[0] for r in self._rows(q.DIRTY_DATES)]
        if not dirty:
            return []
        floor = self._rows("SELECT min(event_date) FROM analytics.movie_events")[0][0]
        return sorted({d - timedelta(days=k) for d in dirty for k in range(q.MAX_DAY + 1)
                       if floor <= d - timedelta(days=k) <= today})

    def compute(self, d: date, today: date) -> DateAggregates:
        res = self.client.query(q.DAILY_METRICS, parameters={"d": d})
        agg = DateAggregates(d, {k: float(v) for k, v in zip(res.column_names, res.result_rows[0])})
        agg.top_movies = self._rows(q.TOP_MOVIES, d=d, limit=self.top_limit)
        agg.cohort_size = self._rows(q.COHORT_SIZE, d=d)[0][0]
        retained = dict(self._rows(q.COHORT_RETENTION, d=d))
        if agg.cohort_size:
            agg.cohort = [(day, retained.get(day, 0), round(100 * retained.get(day, 0) / agg.cohort_size, 4))
                          for day in range(q.MAX_DAY + 1) if d + timedelta(days=day) <= today]
        return agg

    def save(self, aggregates: list[DateAggregates], computed_at: datetime) -> int:
        metrics = [[a.metric_date, n, dim, v, computed_at] for a in aggregates for n, dim, v in a.metric_rows()]
        top = [[a.metric_date, *m, computed_at] for a in aggregates for m in a.top_movies]
        cohort = [[a.metric_date, day, a.cohort_size, n, pct, computed_at] for a in aggregates for day, n, pct in a.cohort]
        if top:
            self.client.insert("analytics.agg_top_movies", top,
                               column_names=["metric_date", "rank", "movie_id", "views", "unique_viewers", "computed_at"])
        if cohort:
            self.client.insert("analytics.agg_retention_cohort", cohort, column_names=[
                "cohort_date", "day_number", "cohort_size", "retained_users", "retention_pct", "computed_at"])
        self.client.insert("analytics.agg_daily_metrics", metrics,
                           column_names=["metric_date", "metric_name", "dimension", "value", "computed_at"])
        for sql in q.DELETE_STALE:
            self.client.command(sql, parameters={"dates": [a.metric_date for a in aggregates], "ts": computed_at})
        return len(metrics) + len(top) + len(cohort)
