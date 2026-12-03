# Smart Warehouse: Kafka + Cassandra (ДЗ №6)

Event-driven управление складом: producer пишет Avro-события в `warehouse-events`, consumer применяет их к состоянию в кластере Cassandra из 3 нод, проблемные события уходят в `warehouse-events-dlq`.

## Запуск

```bash
docker compose up -d --build
```

Поднимаются Kafka (KRaft), Schema Registry, 3 ноды Cassandra (стартуют по очереди), consumer, Prometheus, Grafana и kafka-exporter. Одноразовые контейнеры `kafka-init` и `schema-init` создают топики и регистрируют схемы V1/V2. Миграции Cassandra (`app/migrations/*.cql`) consumer применяет сам при старте. Применённые миграции записываются в таблицу `schema_migrations`, поэтому каждая выполняется ровно один раз.

| Что | Где |
|---|---|
| consumer `/health`, `/metrics` | http://localhost:8000 |
| Schema Registry | http://localhost:8081 |
| Prometheus (алерты: `/alerts`) | http://localhost:9090 |
| Grafana, дашборд «Warehouse consumer» | http://localhost:3000 |

Вспомогательные функции для демонстрации:

```bash
send() { docker compose run --rm producer "$1"; }                # отправить событие (JSON)
cql()  { docker exec cassandra-1 cqlsh -e "USE warehouse; $1"; }  # запрос в Cassandra
```

В событии `event_id` и `event_timestamp` необязательны: по умолчанию подставляются UUID и текущее время. Если в событии есть `supplier_id`, producer сериализует его схемой V2, иначе схемой V1.

## Модель событий

Все типы событий лежат в одном топике и описаны одной Avro-записью `WarehouseEvent` (`app/schemas`). Обязательные поля: `event_id`, `event_type` и `event_timestamp`. Остальные поля nullable, нужное подмножество зависит от типа события: `product_id`, `zone_id`, `to_zone_id`, `quantity`, `order_id`, `items[]`. Один subject `warehouse-events-value` (TopicNameStrategy) позволяет версионировать схему в одном месте.

Ключ сообщения выбирается так:
- для `PRODUCT_*` и `INVENTORY_COUNTED` это `product_id`: все события одного товара попадают в одну партицию и обрабатываются по порядку;
- для `ORDER_*` это `order_id`: `ORDER_COMPLETED` никогда не обгонит `ORDER_CREATED`.

## Модель данных Cassandra

Каждая таблица спроектирована под конкретный запрос. JOIN нет, данные денормализованы.

| Таблица | PRIMARY KEY | Запрос | Обоснование |
|---|---|---|---|
| `inventory_by_product_zone` | `((product_id, zone_id))` | остаток товара в зоне | Составной partition key: запрос всегда точечный по обоим полям, одна строка на партицию, данные равномерно распределены по кластеру. |
| `inventory_by_product` | `((product_id), zone_id)` + static `total_available`, `total_reserved` | все зоны товара + итог | Одна партиция на товар: один запрос возвращает все зоны. `zone_id` в clustering делает строки уникальными и сортирует их. Итоги хранятся в static-колонках (одно значение на партицию), consumer пересчитывает их суммой строк партиции, поэтому итог не может «уплыть» от строк. |
| `inventory_by_zone` | `((zone_id), product_id)` | все товары в зоне | Партиция на зону, товары в clustering. |
| `orders` | `((order_id), product_id, zone_id)` + static `status` | заказ с позициями | Позиции лежат в clustering, статус хранится один на заказ (static). |
| `events_by_product` | `((product_id), event_ts, event_id, zone_id)` DESC | аудит по товару | Свежие события идут первыми. `event_id` и `zone_id` в ключе нужны для уникальности: одно перемещение даёт две строки. В проде партицию стоит дробить по месяцам. |
| `processed_events` | `(event_id)` | дедупликация | Точечная проверка «событие уже обработано?». |

Примеры запросов:

```sql
SELECT * FROM inventory_by_product_zone WHERE product_id = ? AND zone_id = ?;
SELECT * FROM inventory_by_product WHERE product_id = ?;
SELECT * FROM inventory_by_zone WHERE zone_id = ?;
```

Почему не `counter`: counter-таблицы нельзя смешивать с обычными в одном logged batch, и инкремент не идемпотентен. Поэтому consumer читает текущее состояние (одна партиция `inventory_by_product` на товар), считает новые абсолютные значения и записывает их.

## Обработка события

1. **Дедупликация.** Если `event_id` уже есть в `processed_events`, событие пропускается (`result=duplicate`).
2. **Валидация.** Проверяются тип, обязательные поля, `quantity > 0` (для `INVENTORY_COUNTED` достаточно `>= 0`), различие зон в `PRODUCT_MOVED` и непустые позиции без дублей в заказе.
3. **Чтение состояния** затронутых товаров и, для `ORDER_COMPLETED`, позиций заказа.
4. **Порядок событий.** Если `event_timestamp` старше `last_event_ts` хотя бы одной затронутой пары товар+зона, событие игнорируется (`result=ignored_out_of_order`).
5. **Изменение остатков** по таблице из задания. Если остаток или резерв уходит в минус, событие отправляется в DLQ (`INSUFFICIENT_STOCK`).
6. **Один `LOGGED BATCH`** содержит все три таблицы остатков, итоги, историю, заказ и отметку в `processed_events`. Logged batch через batchlog гарантирует, что применятся либо все записи, либо ни одна. Поэтому частичного обновления таблиц не бывает, а отметка «обработано» не появится без самого изменения.
7. **Commit offset** выполняется синхронно и только после успешного batch или после отправки в DLQ (at-least-once). Если процесс упал между batch и commit, событие придёт повторно и будет отброшено на шаге 1.

В лог пишется строка на каждое событие: `event_id event_type partition offset schema result`.

### Ошибки

- **Ошибки события** (валидация, бизнес-правила, неизвестный формат) отправляются в `warehouse-events-dlq`, offset коммитится, consumer продолжает работу. Сообщение в DLQ содержит `original_event`, `error_reason`, `error_code`, `failed_at` и `kafka_metadata`. Если сообщение не удалось десериализовать, в `original_event.raw_base64` кладутся исходные байты.
- **Временные ошибки Cassandra** (Unavailable, Timeout, NoHostAvailable) не являются виной события, поэтому оно не уходит в DLQ. Consumer увеличивает `cassandra_write_errors_total`, не коммитит offset, через секунду делает `seek` на то же сообщение и повторяет попытку.

Ограничение: read-modify-write безопасен, пока работает один экземпляр consumer'а. События заказа идут по ключу `order_id`, поэтому при нескольких экземплярах они могли бы параллельно менять тот же товар.

## Consistency levels

Keyspace создаётся с `NetworkTopologyStrategy {'dc1': 3}`. Для записи и чтения используется **QUORUM** (2 из 3).

- **Запись QUORUM:** данные гарантированно лежат на большинстве нод.
- **Чтение QUORUM, а не ONE:** consumer читает состояние, чтобы вычислить новое. При R + W = 2 + 2 > RF = 3 кворум чтения всегда пересекается с кворумом последней записи, то есть consumer видит последнее значение. С ONE чтение может попасть на реплику, которая отстала (например, нода только что вернулась и ещё не получила hinted handoff). Тогда остаток посчитается от устаревшего значения, и ошибка запишется уже кворумом. Цена такого выбора — немного большая задержка чтения.
- **Отказоустойчивость:** при одной упавшей ноде QUORUM (2 из 3) по-прежнему достижим, и система работает без ошибок.

## Schema Evolution

- Стратегия совместимости: **BACKWARD** на subject `warehouse-events-value`. Consumer с новой схемой обязан читать данные, записанные старой.
- V2 = V1 + поле `supplier_id: ["null","string"]` со значением по умолчанию `null`.
- `register_schemas.py` выставляет BACKWARD, регистрирует V1, проверяет совместимость V2 через `/compatibility` и регистрирует V2.
- Consumer десериализует сообщение **схемой писателя**: её id лежит в заголовке сообщения, саму схему consumer берёт из Registry. Поэтому V1 и V2 читаются из одного топика одновременно. Версию consumer определяет явно: если поле `supplier_id` присутствует, это V2, иначе V1 (номер версии виден в логе как `schema=v1/v2`). `supplier_id` пишется в `events_by_product.supplier_id`. Колонку добавляет миграция `002_add_supplier_id.cql`, у событий V1 там `null`.

### Как добавить новую версию события

1. Скопировать последнюю `.avsc` в `warehouse_event_vN.avsc`. Новые поля добавлять только nullable и с `default`. Не удалять поля без default и не менять типы.
2. Добавить её в `register_schemas.py`. Регистрация упадёт, если схема несовместима.
3. Если поле нужно хранить, добавить миграцию `00N_*.cql` с `ALTER TABLE ... ADD ...`.
4. В consumer читать поле через `event.get("field")`: старые версии его не содержат.
5. Сначала задеплоить consumer, затем перевести producer на новую схему. Это и есть смысл BACKWARD.

## Мониторинг

`/metrics`:
- `consumer_lag{partition}` (gauge): HEAD топика минус закоммиченный offset, обновляется раз в 5 секунд;
- `events_processed_total{event_type}`;
- `event_processing_duration_seconds` (histogram);
- `cassandra_write_errors_total`.

`/health` отвечает 200, если отвечают и Kafka (metadata-запрос), и Cassandra. Иначе отвечает 503.

Алерт `ConsumerLagHigh` (лаг больше 10 в течение 15 секунд) считается по метрике kafka-exporter `kafka_consumergroup_lag`. Exporter читает offset'ы группы прямо из брокера. Если consumer остановлен, его собственный `/metrics` недоступен и `consumer_lag` перестаёт обновляться, поэтому алерт обязан опираться на внешний источник. Дашборд показывает обе метрики лага, throughput, ошибки Cassandra и p95 времени обработки.

## E2E-сценарии

**1. Базовый цикл**
```bash
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":100}'
cql "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-001' AND zone_id='ZONE-A'"   # 100
cql "SELECT * FROM inventory_by_product WHERE product_id='SKU-001'"                              # total_available=100
send '{"event_type":"PRODUCT_RESERVED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":30}'  # 70 / 30
send '{"event_type":"PRODUCT_MOVED","product_id":"SKU-001","zone_id":"ZONE-A","to_zone_id":"ZONE-B","quantity":20}'  # A=50, B=20
send '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-001","zone_id":"ZONE-A","quantity":10}'   # A=40
send '{"event_type":"ORDER_CREATED","order_id":"ORD-1","items":[{"product_id":"SKU-001","zone_id":"ZONE-A","quantity":15}]}'  # reserved 45
send '{"event_type":"ORDER_COMPLETED","order_id":"ORD-1"}'                                         # reserved 30
cql "SELECT * FROM orders WHERE order_id='ORD-1'"
```

**2. Идемпотентность**
```bash
send '{"event_id":"dup-1","event_type":"PRODUCT_RECEIVED","product_id":"SKU-002","zone_id":"ZONE-A","quantity":50}'
send '{"event_id":"dup-1","event_type":"PRODUCT_RECEIVED","product_id":"SKU-002","zone_id":"ZONE-A","quantity":50}'
cql "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-002' AND zone_id='ZONE-A'"   # 50
docker logs consumer | grep dup-1                                                                 # applied, duplicate
```

**3. Консистентность таблиц**
```bash
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-003","zone_id":"ZONE-A","quantity":100}'
cql "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-003' AND zone_id='ZONE-A'"
cql "SELECT * FROM inventory_by_product WHERE product_id='SKU-003'"
cql "SELECT * FROM inventory_by_zone WHERE zone_id='ZONE-A'"
```

**4. События вне порядка**
```bash
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-004","zone_id":"ZONE-A","quantity":100,"event_timestamp":"2026-12-03T12:00:00Z"}'
send '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-004","zone_id":"ZONE-A","quantity":20,"event_timestamp":"2026-12-03T12:05:00Z"}'
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-004","zone_id":"ZONE-A","quantity":50,"event_timestamp":"2026-12-03T12:02:00Z"}'
cql "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-004' AND zone_id='ZONE-A'"   # 80
```

**5. DLQ**
```bash
send '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-005","zone_id":"ZONE-A","quantity":-5}'
docker exec kafka kafka-console-consumer --bootstrap-server kafka:29092 --topic warehouse-events-dlq --from-beginning --timeout-ms 5000
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-005","zone_id":"ZONE-A","quantity":5}'  # обработано
```

**6. Кластер и отказоустойчивость**
```bash
docker exec cassandra-1 nodetool status                     # 3 × UN
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-006","zone_id":"ZONE-A","quantity":200}'
docker stop cassandra-2
send '{"event_type":"PRODUCT_SHIPPED","product_id":"SKU-006","zone_id":"ZONE-A","quantity":50}'
cql "SELECT * FROM inventory_by_product_zone WHERE product_id='SKU-006' AND zone_id='ZONE-A'"   # 150
docker exec -it cassandra-1 cqlsh
  CONSISTENCY ONE;    SELECT * FROM warehouse.inventory_by_product WHERE product_id='SKU-006';  -- ok
  CONSISTENCY QUORUM; SELECT * FROM warehouse.inventory_by_product WHERE product_id='SKU-006';  -- ok (2/3)
  CONSISTENCY ALL;    SELECT * FROM warehouse.inventory_by_product WHERE product_id='SKU-006';  -- Unavailable
docker start cassandra-2 && sleep 30 && docker exec cassandra-1 nodetool status   # 3 × UN
```

**7. Мониторинг**
```bash
curl -i localhost:8000/health
curl -s localhost:8000/metrics | grep -E 'events_processed_total|consumer_lag'
for i in $(seq 1 10); do send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-007","zone_id":"ZONE-A","quantity":1}'; done
docker stop consumer
for i in $(seq 1 15); do send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-007","zone_id":"ZONE-A","quantity":1}'; done
# Grafana: лаг растёт; Prometheus /alerts: ConsumerLagHigh → FIRING
docker start consumer        # лаг падает до 0
```

**8. Schema Evolution**
```bash
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-008","zone_id":"ZONE-A","quantity":10}'
send '{"event_type":"PRODUCT_RECEIVED","product_id":"SKU-008","zone_id":"ZONE-A","quantity":10,"supplier_id":"SUP-001"}'
cql "SELECT event_ts, event_id, supplier_id FROM events_by_product WHERE product_id='SKU-008'"   # null и SUP-001
curl -s localhost:8081/subjects/warehouse-events-value/versions                                   # [1,2]
curl -s localhost:8081/config/warehouse-events-value                                              # BACKWARD
```
