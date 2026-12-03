import base64
import json
import logging
import os
import threading
import time
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from cassandra import ConsistencyLevel, OperationTimedOut, RequestExecutionException
from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile, NoHostAvailable
from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy
from cassandra.query import BatchStatement, BatchType
from confluent_kafka import Consumer, Producer, TopicPartition
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest

TOPIC = "warehouse-events"
DLQ_TOPIC = "warehouse-events-dlq"
GROUP_ID = "warehouse-state-consumer"
EVENT_TYPES = {
    "PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_MOVED", "PRODUCT_RESERVED",
    "PRODUCT_RELEASED", "INVENTORY_COUNTED", "ORDER_CREATED", "ORDER_COMPLETED",
}
TRANSIENT_CASSANDRA_ERRORS = (RequestExecutionException, OperationTimedOut, NoHostAvailable)

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logging.getLogger("cassandra").setLevel(logging.WARNING)
log = logging.getLogger("consumer")

EVENTS = Counter("events_processed_total", "Processed events", ["event_type"])
DURATION = Histogram("event_processing_duration_seconds", "Time to process one event")
WRITE_ERRORS = Counter("cassandra_write_errors_total", "Failed Cassandra requests")
LAG = Gauge("consumer_lag", "Latest offset minus committed offset", ["partition"])

CQL = {
    "processed": "SELECT event_id FROM processed_events WHERE event_id = ?",
    "product": "SELECT zone_id, available, reserved, last_event_ts FROM inventory_by_product WHERE product_id = ?",
    "order": "SELECT status, product_id, zone_id, quantity FROM orders WHERE order_id = ?",
    "upsert_pz": "INSERT INTO inventory_by_product_zone (product_id, zone_id, available, reserved, last_event_ts) VALUES (?, ?, ?, ?, ?)",
    "upsert_p": "INSERT INTO inventory_by_product (product_id, zone_id, available, reserved, last_event_ts) VALUES (?, ?, ?, ?, ?)",
    "upsert_z": "INSERT INTO inventory_by_zone (zone_id, product_id, available, reserved, last_event_ts) VALUES (?, ?, ?, ?, ?)",
    "totals": "UPDATE inventory_by_product SET total_available = ?, total_reserved = ? WHERE product_id = ?",
    "history": "INSERT INTO events_by_product (product_id, event_ts, event_id, zone_id, event_type, available_delta, reserved_delta, order_id, supplier_id) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
    "order_item": "INSERT INTO orders (order_id, product_id, zone_id, quantity, status) VALUES (?, ?, ?, ?, 'CREATED')",
    "order_done": "UPDATE orders SET status = 'COMPLETED' WHERE order_id = ?",
    "mark": "INSERT INTO processed_events (event_id, processed_at) VALUES (?, toTimestamp(now()))",
}


class EventError(Exception):
    def __init__(self, code, reason):
        super().__init__(reason)
        self.code = code


def connect():
    profile = ExecutionProfile(
        load_balancing_policy=TokenAwarePolicy(DCAwareRoundRobinPolicy(local_dc="dc1")),
        # QUORUM writes + QUORUM reads overlap (2 + 2 > RF 3), so read-modify-write always sees the latest state
        consistency_level=ConsistencyLevel.QUORUM,
    )
    cluster = Cluster(os.environ["CASSANDRA_HOSTS"].split(","), execution_profiles={EXEC_PROFILE_DEFAULT: profile})
    return cluster.connect()


def migrate(session):
    session.execute("CREATE KEYSPACE IF NOT EXISTS warehouse "
                    "WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3}")
    session.set_keyspace("warehouse")
    session.execute("CREATE TABLE IF NOT EXISTS schema_migrations (name text PRIMARY KEY, applied_at timestamp)")
    applied = {r.name for r in session.execute("SELECT name FROM schema_migrations")}
    for path in sorted(Path("migrations").glob("*.cql")):
        if path.name in applied:
            continue
        for statement in path.read_text().split(";"):
            if statement.strip():
                session.execute(statement)
        session.execute("INSERT INTO schema_migrations (name, applied_at) VALUES (%s, toTimestamp(now()))", (path.name,))
        log.info("applied migration %s", path.name)


def validate(e):
    t = e["event_type"]
    if t not in EVENT_TYPES:
        raise EventError("VALIDATION_ERROR", f"Unknown event_type: {t}")
    if t.startswith("ORDER_"):
        required = ["order_id"]
    else:
        required = ["product_id", "zone_id", "quantity"] + (["to_zone_id"] if t == "PRODUCT_MOVED" else [])
    missing = [f for f in required if e.get(f) is None]
    if missing:
        raise EventError("VALIDATION_ERROR", f"Missing fields: {', '.join(missing)}")

    if t == "ORDER_CREATED":
        items = e["items"]
        if not items:
            raise EventError("VALIDATION_ERROR", "Order has no items")
        if len({(i["product_id"], i["zone_id"]) for i in items}) != len(items):
            raise EventError("VALIDATION_ERROR", "Duplicate product/zone in order items")
        quantities = [i["quantity"] for i in items]
    elif t == "ORDER_COMPLETED":
        quantities = []
    else:
        quantities = [e["quantity"]]
    min_quantity = 0 if t == "INVENTORY_COUNTED" else 1
    for q in quantities:
        if q < min_quantity:
            raise EventError("VALIDATION_ERROR",
                             f"Invalid quantity: {q} (must be {'non-negative' if min_quantity == 0 else 'positive'})")
    if t == "PRODUCT_MOVED" and e["zone_id"] == e["to_zone_id"]:
        raise EventError("VALIDATION_ERROR", "Source and target zones are the same")


def build_ops(e, items, cur):
    """Returns (product_id, zone_id, available_delta, reserved_delta) per affected zone."""
    t, p, z, q = e["event_type"], e.get("product_id"), e.get("zone_id"), e.get("quantity")
    if t == "PRODUCT_RECEIVED":
        return [(p, z, q, 0)]
    if t == "PRODUCT_SHIPPED":
        return [(p, z, -q, 0)]
    if t == "PRODUCT_MOVED":
        return [(p, z, -q, 0), (p, e["to_zone_id"], q, 0)]
    if t == "PRODUCT_RESERVED":
        return [(p, z, -q, q)]
    if t == "PRODUCT_RELEASED":
        return [(p, z, q, -q)]
    if t == "INVENTORY_COUNTED":
        return [(p, z, q - cur(p, z)["available"], 0)]
    if t == "ORDER_CREATED":
        return [(i["product_id"], i["zone_id"], -i["quantity"], i["quantity"]) for i in items]
    return [(i["product_id"], i["zone_id"], 0, -i["quantity"]) for i in items]  # ORDER_COMPLETED


def process(e):
    if session.execute(stmts["processed"], (e["event_id"],)).one():
        return "duplicate"
    validate(e)
    t = e["event_type"]
    ts = e["event_timestamp"].astimezone(timezone.utc).replace(tzinfo=None)

    items = e["items"] if t == "ORDER_CREATED" else []
    if t.startswith("ORDER_"):
        rows = list(session.execute(stmts["order"], (e["order_id"],)))
        if t == "ORDER_CREATED" and rows:
            raise EventError("INVALID_ORDER_STATE", f"Order {e['order_id']} already exists")
        if t == "ORDER_COMPLETED":
            if not rows or rows[0].status != "CREATED":
                raise EventError("INVALID_ORDER_STATE", f"Order {e['order_id']} is not in CREATED state")
            items = [{"product_id": r.product_id, "zone_id": r.zone_id, "quantity": r.quantity} for r in rows]

    stock = {
        p: {r.zone_id: {"available": r.available, "reserved": r.reserved, "ts": r.last_event_ts}
            for r in session.execute(stmts["product"], (p,)) if r.zone_id}
        for p in ({i["product_id"] for i in items} or {e["product_id"]})
    }

    def cur(p, z):
        return stock[p].setdefault(z, {"available": 0, "reserved": 0, "ts": None})

    ops = build_ops(e, items, cur)
    batch = BatchStatement(batch_type=BatchType.LOGGED)
    batch.add(stmts["mark"], (e["event_id"],))

    if any(cur(p, z)["ts"] and ts < cur(p, z)["ts"] for p, z, _, _ in ops):
        session.execute(batch)
        return "ignored_out_of_order"

    for p, z, da, dr in ops:
        s = cur(p, z)
        s["available"] += da
        s["reserved"] += dr
        s["ts"] = ts
        if s["available"] < 0 or s["reserved"] < 0:
            raise EventError("INSUFFICIENT_STOCK", f"Not enough stock for {p} in {z}")
        batch.add(stmts["history"], (p, ts, e["event_id"], z, t, da, dr, e.get("order_id"), e.get("supplier_id")))

    touched = {(p, z) for p, z, _, _ in ops}
    for p, z in touched:
        s = stock[p][z]
        batch.add(stmts["upsert_pz"], (p, z, s["available"], s["reserved"], ts))
        batch.add(stmts["upsert_p"], (p, z, s["available"], s["reserved"], ts))
        batch.add(stmts["upsert_z"], (z, p, s["available"], s["reserved"], ts))
    for p in {p for p, _ in touched}:
        zones = stock[p].values()
        batch.add(stmts["totals"], (sum(s["available"] for s in zones), sum(s["reserved"] for s in zones), p))

    if t == "ORDER_CREATED":
        for i in items:
            batch.add(stmts["order_item"], (e["order_id"], i["product_id"], i["zone_id"], i["quantity"]))
    elif t == "ORDER_COMPLETED":
        batch.add(stmts["order_done"], (e["order_id"],))

    session.execute(batch)
    return "applied"


def send_dlq(msg, original, code, reason):
    dlq.produce(DLQ_TOPIC, key=msg.key(), value=json.dumps({
        "original_event": original,
        "error_reason": reason,
        "error_code": code,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "kafka_metadata": {"partition": msg.partition(), "offset": msg.offset()},
    }, default=str))
    if dlq.flush(10):
        raise RuntimeError("DLQ delivery timed out")
    log.warning("sent to DLQ partition=%d offset=%d code=%s reason=%s", msg.partition(), msg.offset(), code, reason)


def update_lag():
    assignment = consumer.assignment()
    if not assignment:
        return
    for tp in consumer.committed(assignment, timeout=5):
        low, high = consumer.get_watermark_offsets(tp, timeout=5, cached=False)
        LAG.labels(str(tp.partition)).set(high - (tp.offset if tp.offset >= 0 else low))


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/metrics":
            self.reply(200, generate_latest(), CONTENT_TYPE_LATEST)
        elif self.path == "/health":
            try:
                consumer.list_topics(TOPIC, timeout=3)
                session.execute("SELECT release_version FROM system.local", timeout=3)
                self.reply(200, b"OK")
            except Exception as ex:
                self.reply(503, f"UNAVAILABLE: {ex}".encode())
        else:
            self.reply(404, b"")

    def reply(self, code, body, content_type="text/plain"):
        self.send_response(code)
        self.send_header("Content-Type", content_type)
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


if __name__ == "__main__":
    session = connect()
    migrate(session)
    stmts = {name: session.prepare(cql) for name, cql in CQL.items()}

    deserialize = AvroDeserializer(SchemaRegistryClient({"url": os.environ["SCHEMA_REGISTRY_URL"]}))
    consumer = Consumer({
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"],
        "group.id": GROUP_ID,
        "enable.auto.commit": False,
        "auto.offset.reset": "earliest",
    })
    dlq = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"]})
    consumer.subscribe([TOPIC])
    threading.Thread(target=ThreadingHTTPServer(("", 8000), Handler).serve_forever, daemon=True).start()
    log.info("consumer started, group=%s topic=%s", GROUP_ID, TOPIC)

    next_lag_update = 0.0
    while True:
        msg = consumer.poll(1.0)
        if time.monotonic() >= next_lag_update:
            try:
                update_lag()
            except Exception as ex:
                log.warning("lag update failed: %s", ex)
            next_lag_update = time.monotonic() + 5
        if msg is None:
            continue
        if msg.error():
            log.error("kafka error: %s", msg.error())
            continue

        try:
            event = deserialize(msg.value(), SerializationContext(msg.topic(), MessageField.VALUE))
        except Exception as ex:
            send_dlq(msg, {"raw_base64": base64.b64encode(msg.value() or b"").decode()}, "DESERIALIZATION_ERROR", str(ex))
            consumer.commit(message=msg, asynchronous=False)
            continue

        # V1 writer schema has no supplier_id field; V2 adds it as nullable with default null
        schema_version = 2 if "supplier_id" in event else 1
        started = time.perf_counter()
        try:
            result = process(event)
            EVENTS.labels(event["event_type"]).inc()
            DURATION.observe(time.perf_counter() - started)
            log.info("event_id=%s event_type=%s partition=%d offset=%d schema=v%d result=%s",
                     event["event_id"], event["event_type"], msg.partition(), msg.offset(), schema_version, result)
        except EventError as ex:
            send_dlq(msg, event, ex.code, str(ex))
        except TRANSIENT_CASSANDRA_ERRORS as ex:
            # Not the event's fault: don't commit, re-read the same offset after a pause
            WRITE_ERRORS.inc()
            log.error("cassandra error at partition=%d offset=%d, retrying: %s", msg.partition(), msg.offset(), ex)
            consumer.seek(TopicPartition(msg.topic(), msg.partition(), msg.offset()))
            time.sleep(1)
            continue
        except Exception as ex:
            log.exception("processing failed")
            send_dlq(msg, event, "PROCESSING_ERROR", repr(ex))

        consumer.commit(message=msg, asynchronous=False)
