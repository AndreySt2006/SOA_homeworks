MAX_DAY = 7

DAILY_METRICS = """
SELECT
    count()                                                               AS events_total,
    uniqExact(user_id)                                                    AS dau,
    countIf(event_type = 'VIEW_STARTED')                                  AS view_starts,
    countIf(event_type = 'VIEW_FINISHED')                                 AS view_finishes,
    if(view_starts = 0, 0, view_finishes / view_starts)                   AS view_conversion,
    ifNotFinite(avgIf(progress_seconds, event_type = 'VIEW_FINISHED'), 0) AS avg_view_seconds
FROM analytics.movie_events FINAL
WHERE event_date = {d:Date}
"""

TOP_MOVIES = """
SELECT rank, movie_id, views, unique_viewers
FROM
(
    SELECT
        toString(movie_id)                                    AS movie_id,
        count()                                               AS views,
        uniqExact(user_id)                                    AS unique_viewers,
        row_number() OVER (ORDER BY views DESC, movie_id ASC) AS rank
    FROM analytics.movie_events FINAL
    WHERE event_date = {d:Date} AND event_type = 'VIEW_STARTED'
    GROUP BY movie_id
)
WHERE rank <= {limit:UInt32}
ORDER BY rank
"""

COHORT_USERS = """
SELECT user_id FROM analytics.user_first_view
GROUP BY user_id
HAVING minMerge(first_view_date) = {d:Date}
"""

COHORT_SIZE = f"SELECT count() FROM ({COHORT_USERS})"

COHORT_RETENTION = f"""
SELECT toUInt8(dateDiff('day', {{d:Date}}, event_date)) AS day_number, uniqExact(user_id)
FROM analytics.movie_events
WHERE event_date BETWEEN {{d:Date}} AND {{d:Date}} + {MAX_DAY}
  AND user_id IN ({COHORT_USERS})
GROUP BY day_number
"""

DIRTY_DATES = """
SELECT r.event_date
FROM (SELECT event_date, max(ingested_at) AS last_ingest FROM analytics.movie_events GROUP BY event_date) AS r
LEFT JOIN
(
    SELECT metric_date, max(computed_at) AS last_computed
    FROM analytics.agg_daily_metrics WHERE metric_name = 'dau' GROUP BY metric_date
) AS a ON r.event_date = a.metric_date
WHERE r.last_ingest > a.last_computed
ORDER BY r.event_date
"""

DELETE_STALE = [
    f"DELETE FROM analytics.{table} WHERE {col} IN {{dates:Array(Date)}} AND computed_at < {{ts:DateTime64(3, 'UTC')}}"
    for table, col in (("agg_daily_metrics", "metric_date"), ("agg_top_movies", "metric_date"),
                       ("agg_retention_cohort", "cohort_date"))
]
