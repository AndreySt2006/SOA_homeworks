import asyncio
import json
import logging
import random
import threading
from dataclasses import dataclass

import fastavro
from confluent_kafka import KafkaError, KafkaException, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import MessageField, SerializationContext
from fastavro.validation import ValidationError, validate

from .config import Settings

log = logging.getLogger("producer.kafka")


class EventValidationError(ValueError):
    pass


class PublishError(RuntimeError):
    pass


class _RetriableError(Exception):
    pass


@dataclass(frozen=True)
class DeliveryResult:
    event_id: str
    partition: int
    offset: int


def backoff_delay(attempt, base, cap, rng=random):
    exp = min(cap, base * 2 ** (attempt - 1))
    return exp / 2 + rng.uniform(0, exp / 2)


def load_schema(settings):
    schema_str = settings.schema_path.read_text()
    return schema_str, fastavro.parse_schema(json.loads(schema_str))


def validate_record(record, parsed_schema):
    try:
        validate(record, parsed_schema, raise_errors=True)
    except ValidationError as exc:
        raise EventValidationError(f"event does not match Avro schema: {exc}") from exc


class KafkaPublisher:
    def __init__(self, settings: Settings):
        self._settings = settings
        schema_str, self._parsed_schema = load_schema(settings)
        registry = SchemaRegistryClient({"url": settings.schema_registry_url})
        # the schema is registered by bootstrap; publishing with an unregistered version fails
        self._serializer = AvroSerializer(registry, schema_str, conf={"auto.register.schemas": False})
        self._producer = Producer({
            "bootstrap.servers": settings.kafka_bootstrap,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 10,
            "delivery.timeout.ms": 15000,
        })
        self._stop = threading.Event()
        self._poller = threading.Thread(target=self._poll_loop, daemon=True)

    def start(self):
        self._poller.start()

    def close(self):
        self._producer.flush(10)
        self._stop.set()

    def _poll_loop(self):
        while not self._stop.is_set():
            self._producer.poll(0.1)

    def is_healthy(self):
        try:
            return self._settings.topic in self._producer.list_topics(self._settings.topic, timeout=3).topics
        except KafkaException:
            return False

    async def publish(self, record: dict) -> DeliveryResult:
        validate_record(record, self._parsed_schema)
        value = self._serializer(record, SerializationContext(self._settings.topic, MessageField.VALUE))
        s = self._settings
        for attempt in range(1, s.publish_max_attempts + 1):
            try:
                msg = await self._produce_once(record["user_id"].encode(), value)
                break
            except _RetriableError as exc:
                if attempt == s.publish_max_attempts:
                    raise PublishError(str(exc)) from exc
                delay = backoff_delay(attempt, s.publish_backoff_base_s, s.publish_backoff_max_s)
                log.warning("retry %d event_id=%s in %.2fs: %s", attempt, record["event_id"], delay, exc)
                await asyncio.sleep(delay)
        log.info("published event_id=%s event_type=%s timestamp=%s partition=%d offset=%d",
                 record["event_id"], record["event_type"], record["timestamp"].isoformat(),
                 msg.partition(), msg.offset())
        return DeliveryResult(record["event_id"], msg.partition(), msg.offset())

    async def _produce_once(self, key, value):
        loop = asyncio.get_running_loop()
        fut = loop.create_future()

        def resolve(err, msg):
            if err is None:
                fut.set_result(msg)
            elif err.retriable() or err.code() == KafkaError._MSG_TIMED_OUT:
                fut.set_exception(_RetriableError(err.str()))
            else:
                fut.set_exception(PublishError(err.str()))

        try:
            self._producer.produce(self._settings.topic, key=key, value=value,
                                   on_delivery=lambda err, msg: loop.call_soon_threadsafe(resolve, err, msg))
        except (BufferError, KafkaException) as exc:
            raise _RetriableError(str(exc)) from exc
        return await fut
