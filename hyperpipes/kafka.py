"""A Kafka or Redpanda consumer configured from the environment, shared by the consumer and bridges."""

from __future__ import annotations

from typing import Iterator

from confluent_kafka import Consumer, KafkaError, Message

from .config import env
from .events import Event, from_headers


def consumer_config(group: str) -> dict:
    """Plain consumer settings. Offsets are committed by hand, after your code has handled a record."""
    conf = {
        "bootstrap.servers": env("KAFKA_BOOTSTRAP", "localhost:9092"),
        "group.id": group,
        "enable.auto.commit": False,
        "auto.offset.reset": env("KAFKA_OFFSET_RESET", "earliest"),
        "security.protocol": env("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"),
    }
    if env("KAFKA_SASL_MECHANISM"):
        conf["sasl.mechanisms"] = env("KAFKA_SASL_MECHANISM")
        conf["sasl.username"] = env("KAFKA_SASL_USERNAME", "")
        conf["sasl.password"] = env("KAFKA_SASL_PASSWORD", "")
    if env("KAFKA_CA_LOCATION"):
        conf["ssl.ca.location"] = env("KAFKA_CA_LOCATION")
    return conf


def subscribe(group: str) -> Consumer:
    """Subscribe to every HyperPipes topic, or the list in HP_TOPICS (comma separated)."""
    consumer = Consumer(consumer_config(group))
    topics = env("HP_TOPICS")
    # A leading ^ makes librdkafka treat the name as a regex, so new tables are picked up too.
    consumer.subscribe([t.strip() for t in topics.split(",")] if topics else ["^solana\\..*"])
    return consumer


def to_event(msg: Message) -> Event:
    return from_headers(msg.topic(), msg.key(), dict(msg.headers() or []), msg.value())


def records(consumer: Consumer, timeout: float = 1.0) -> Iterator[Message]:
    """Yield records forever, skipping partition-end notices and raising real errors."""
    while True:
        msg = consumer.poll(timeout)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            raise RuntimeError(msg.error())
        yield msg
