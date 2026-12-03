import json
import os
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext

TOPIC = "warehouse-events"

event = json.loads(sys.argv[1])
event.setdefault("event_id", str(uuid.uuid4()))
ts = datetime.fromisoformat(event["event_timestamp"]) if "event_timestamp" in event else datetime.now(timezone.utc)
event["event_timestamp"] = ts if ts.tzinfo else ts.replace(tzinfo=timezone.utc)

version = 2 if "supplier_id" in event else 1
serialize = AvroSerializer(
    SchemaRegistryClient({"url": os.environ["SCHEMA_REGISTRY_URL"]}),
    Path(f"schemas/warehouse_event_v{version}.avsc").read_text(),
    conf={"auto.register.schemas": False},
)
key = event.get("order_id") if event["event_type"].startswith("ORDER_") else event.get("product_id")

producer = Producer({"bootstrap.servers": os.environ["KAFKA_BOOTSTRAP"]})
producer.produce(TOPIC, key=key, value=serialize(event, SerializationContext(TOPIC, MessageField.VALUE)))
producer.flush()
print(f"sent {event['event_type']} event_id={event['event_id']} schema=v{version}")
