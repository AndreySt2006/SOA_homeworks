import os
import sys
from pathlib import Path

from confluent_kafka.schema_registry import Schema, SchemaRegistryClient

SUBJECT = "warehouse-events-value"

sr = SchemaRegistryClient({"url": os.environ["SCHEMA_REGISTRY_URL"]})
v1, v2 = (Schema(Path(f"schemas/warehouse_event_v{n}.avsc").read_text(), "AVRO") for n in (1, 2))

sr.set_compatibility(subject_name=SUBJECT, level="BACKWARD")
print("registered v1, id =", sr.register_schema(SUBJECT, v1))
if not sr.test_compatibility(SUBJECT, v2):
    sys.exit("v2 is not BACKWARD compatible with the latest registered version")
print("registered v2, id =", sr.register_schema(SUBJECT, v2))
