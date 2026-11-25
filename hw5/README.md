# ДЗ №5 — Online Cinema: Event Streaming + Analytics Pipeline

```
producer (FastAPI + генератор) --Avro--> Kafka x3 (KRaft) <--> Schema Registry
                                            |
                         ClickHouse: Kafka Engine -> MV -> movie_events (ReplacingMergeTree)
                                            |
                 aggregator (по расписанию + HTTP) -> agg_* в ClickHouse -> Grafana
                                            |
                                        PostgreSQL -> SeaweedFS S3 (s3://movie-analytics/daily/YYYY-MM-DD/aggregates.json)
```

## Запуск

```bash
docker compose up -d --build                        # всё, включая миграции и генерацию данных
docker compose --profile test run --rm --build tests # интеграционные тесты (make test)
```

| Сервис | Адрес |
|---|---|
| Producer API | http://localhost:8000/docs |
| Aggregator API | http://localhost:8001/docs |
| Grafana (admin/admin) | http://localhost:3000 |
| S3 API (SeaweedFS) | http://localhost:9002 |
| Schema Registry | http://localhost:8081 |

Контейнер `bootstrap` при каждом старте создаёт топик, регистрирует схему и применяет миграции ClickHouse/PostgreSQL (с учётом уже применённых), после чего завершается. Остальные сервисы стартуют только после его успешного завершения.

## 1. Схема и топик

- Схема: `schemas/movie_event.avsc` (Avro), subject `movie-events-value`, compatibility `BACKWARD`; bootstrap пишет в лог её версию и id.
- Топик `movie-events`: 3 партиции, `replication.factor=3`, `min.insync.replicas=2`.
- **Ключ партиционирования — `user_id`.** Все события пользователя (а значит и его сессии) попадают в одну партицию в порядке отправки: STARTED → PAUSED → RESUMED → FINISHED не перемешиваются. Retention и когорты тоже считаются по пользователю. Ключ `movie_id` дал бы горячие партиции на популярных фильмах (распределение просмотров близко к Ципфу) и не сохранил бы порядок событий сессии, если пользователь переключается между фильмами.

## 2. Продюсер

- `POST /events`: JSON → pydantic-валидация (enum-ы, UUID, timestamp с таймзоной, не в будущем, `progress_seconds` обязателен для VIEW_* и null для остальных) → проверка по Avro-схеме → Kafka. Ответ 201 `{event_id, partition, offset}`, 422 при ошибке валидации, 503 если Kafka недоступна после всех ретраев.
- Kafka: `acks=all`, `enable.idempotence=true`; ретраи на уровне приложения с exponential backoff и jitter; в лог пишется `event_id`, `event_type`, `timestamp`, partition и offset.
- Сериализатор не регистрирует схемы сам (`auto.register.schemas=false`), поэтому публикация со схемой, которой нет в Registry, невозможна.
- Генератор (`GENERATOR_ENABLED=true`): один раз догружает историю за 14 дней (новые пользователи каждый день, вероятность возврата убывает с «возрастом» пользователя), затем генерирует живой поток сессий. Внутри сессии время растёт, а `progress_seconds` не убывает.

## 3. ClickHouse

`migrations/clickhouse/001_raw_events.sql`:
- `movie_events_queue` — Kafka Engine, формат `AvroConfluent`: схема берётся из Schema Registry по id из сообщения.
- `movie_events` — `ReplacingMergeTree(ingested_at)`, `PARTITION BY toYYYYMM(event_date)`, `ORDER BY (event_date, user_id, event_id)`: все запросы фильтруют по дате, retention дополнительно фильтрует по пользователю, а `event_id` в ключе убирает дубли при at-least-once доставке.
- `movie_events_mv` перекладывает данные из Kafka-таблицы в `movie_events`. Битые сообщения (`kafka_handle_error_mode='stream'`) уходят в `movie_events_errors` и не останавливают консьюмер.
- `user_first_view` (AggregatingMergeTree + MV, `minState`) инкрементально хранит дату первого просмотра каждого пользователя — это ключ когорты.

## 5. Сервис агрегации

- Отдельный контейнер, читает только ClickHouse. Расписание задаётся `AGG_INTERVAL_SECONDS` (по умолчанию 300).
- Пересчитываются только «грязные» даты, где `max(ingested_at) > computed_at`, плюс 7 предыдущих дат, потому что новая активность меняет retention их когорт.
- `POST /recompute?date=YYYY-MM-DD` — ручной пересчёт за дату.
- Начало и конец цикла логируются: число дат, событий, записанных строк и время.
- Метрики: DAU (`uniqExact`), конверсия (`countIf` FINISHED / STARTED), среднее время просмотра (`avgIf` по VIEW_FINISHED), топ фильмов (`row_number() OVER`), retention D1/D7 и матрица когорт Day 0..7.
- Результаты лежат в ClickHouse (`agg_daily_metrics`, `agg_top_movies`, `agg_retention_cohort`) и в PostgreSQL (`daily_metrics`: дата, метрика, измерение, значение, `computed_at`).
- Запись в PostgreSQL идемпотентна: `INSERT ... ON CONFLICT DO UPDATE`, а строки, не попавшие в новый пересчёт (например, фильм выпал из топа), удаляются. При ошибке соединения — ретрай с backoff.
- Сначала пишется PostgreSQL, потом ClickHouse. Если PostgreSQL упал, дата остаётся «грязной» и пересчитывается в следующем цикле.

## 6. Grafana

Datasource и дашборд подключаются через provisioning (`grafana/`). Все панели читают только агрегаты:
- Retention Cohort Heatmap — таблица «когорта × Day 0..7» с цветовым градиентом; дни, которые ещё не наступили, остаются пустыми;
- DAU, конверсия + retention D1/D7, среднее время просмотра, топ фильмов.

## 7. Экспорт в S3

S3-хранилище — SeaweedFS (S3-совместимый аналог MinIO): MinIO убрал публичные образы с Docker Hub и quay.io.


- Cron `EXPORT_CRON` (по умолчанию `15 0 * * *` UTC) выгружает последние `EXPORT_DAYS=7` полных дней в `s3://movie-analytics/daily/YYYY-MM-DD/aggregates.json`: `summary` с основными метриками и `metrics` — все строки с `computed_at`.
- Повторная выгрузка перезаписывает тот же ключ. Так как каждый запуск заново выгружает 7 дней, неудачный экспорт (PostgreSQL или S3 недоступны) повторяется на следующем запуске; ошибка пишется в лог.
- Ручной запуск: `POST /export?date=YYYY-MM-DD`.

## 8. Отказоустойчивость

3 брокера Kafka в KRaft (каждый — broker + controller), `RF=3`, `min.insync.replicas=2`, Schema Registry, healthcheck у всех долгоживущих сервисов. Кластер переживает потерю одного брокера без остановки записи:

```bash
docker compose stop kafka2
curl -X POST localhost:8000/events -H 'content-type: application/json' \
  -d '{"user_id":"u1","movie_id":"m1","event_type":"LIKED","device_type":"TV","session_id":"s1"}'
docker compose start kafka2
```

## Тесты

- `tests/integration` (в docker, против поднятого стека):
  - событие проходит путь HTTP → Kafka → ClickHouse и сохраняет все поля;
  - схема зарегистрирована, у топика нужные партиции и реплики;
  - события одного пользователя попадают в одну партицию;
  - некорректные события получают 422;
  - сценарий с заранее известными метриками на случайной дате 2001 года проверяет запись в PostgreSQL, идемпотентность и экспорт в S3.
  
  Каждый тест использует уникальные id и удаляет свои данные, поэтому запуск можно повторять.
- `make unit` — без docker:
  - валидация и генератор продюсера;
  - реальные миграции и запросы ClickHouse на встроенном chdb в сравнении с расчётом на Python;
  - PostgreSQL (локальный или `TEST_POSTGRES_DSN`);
  - S3 через moto;
  - все SQL-запросы дашборда.
