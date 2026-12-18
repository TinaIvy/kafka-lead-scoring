"""Shared settings and small helpers for the Kafka lead-scoring demo."""

import json
import os
import time

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092")

TOPIC_LEADS = "leads"
TOPIC_CALLS = "calls"
TOPIC_SCORES = "lead-scores"

HOT_THRESHOLD = 70
WARM_THRESHOLD = 40


def now_iso():
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime()) + "Z"


def to_bytes(event):
    return json.dumps(event).encode("utf-8")


def from_bytes(raw):
    return json.loads(raw.decode("utf-8"))


def make_producer():
    from confluent_kafka import Producer

    return Producer({"bootstrap.servers": BOOTSTRAP})


def make_consumer(group_id, topics, offset_reset="earliest"):
    """A consumer in the given group.

    offset_reset only matters the first time a group reads a topic:
    "earliest" replays the whole history, "latest" only sees new events.
    """
    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": BOOTSTRAP,
            "group.id": group_id,
            "auto.offset.reset": offset_reset,
            "enable.auto.commit": True,
        }
    )
    consumer.subscribe(topics)
    return consumer


def publish(producer, topic, key, event):
    """Send one event. The key is the lead id, so all events of one lead
    land in the same partition and keep their order."""

    def on_delivery(err, msg):
        if err is not None:
            print("[producer] delivery failed: {}".format(err))

    producer.produce(topic, key=key, value=to_bytes(event), callback=on_delivery)
    producer.poll(0)
