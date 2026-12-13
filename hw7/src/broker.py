import json
import os
from datetime import datetime, timezone
from pathlib import Path

from confluent_kafka import Consumer, KafkaException, Producer
from jsonschema import Draft202012Validator, FormatChecker

ROOT = Path(__file__).resolve().parents[1]
BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:19092")
VACANCIES = "vacancies"
ANSWERS = "answers"
DECISION_GROUP = "hw7-php-decision"
SINK_GROUP = "hw7-php-iceberg"
SCHEMAS = {
    topic: Draft202012Validator(
        json.loads((ROOT / "schemas" / f"{topic}.schema.json").read_text(encoding="utf-8")),
        format_checker=FormatChecker(),
    )
    for topic in (VACANCIES, ANSWERS)
}


def now():
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def log(event, **values):
    print(json.dumps({"at": now(), "event": event, **values}, ensure_ascii=False), flush=True)


def load_batch(path):
    with Path(path).open(encoding="utf-8") as stream:
        return [json.loads(line) for line in stream]


def producer():
    return Producer({
        "bootstrap.servers": BOOTSTRAP,
        "enable.idempotence": True,
        "acks": "all",
        "message.timeout.ms": 20000,
    })


def consumer(topic, group_id):
    client = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": group_id,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
        "enable.auto.offset.store": False,
        "session.timeout.ms": 10000,
    })
    client.subscribe([topic])
    return client


def poll(client, timeout):
    msg = client.poll(timeout)
    if msg is not None and msg.error():
        raise KafkaException(msg.error())
    return msg


def publish(client, topic, payload):
    SCHEMAS[topic].validate(payload)
    delivery = []

    def on_delivery(error, msg):
        delivery.append((error, msg))

    client.produce(
        topic, key=str(payload["vacancy_id"]),
        value=json.dumps(payload, ensure_ascii=False).encode(),
        on_delivery=on_delivery,
    )
    if client.flush(21) or not delivery:
        raise TimeoutError(f"Нет подтверждения Kafka для {topic}")
    error, msg = delivery[0]
    if error:
        raise KafkaException(error)
    return msg


def decode(topic, msg):
    payload = json.loads(msg.value())
    SCHEMAS[topic].validate(payload)
    if msg.key() != str(payload["vacancy_id"]).encode():
        raise ValueError(f"Ключ Kafka не совпадает с vacancy_id: {topic}@{msg.offset()}")
    return payload


def commit(client, message):
    partitions = client.commit(message=message, asynchronous=False)
    for partition in partitions:
        if partition.error is not None:
            raise KafkaException(partition.error)
