"""Kafka settings shared by producers and consumers.

Configuration comes from the environment so nothing about a deployment is hard-coded.
"""

from __future__ import annotations

import os

from sentineltrade.common.events import TOPIC_BY_EVENT_TYPE

DEAD_LETTER_TOPIC = "dead-letter-events"
EVENT_TOPICS: tuple[str, ...] = tuple(sorted(set(TOPIC_BY_EVENT_TYPE.values())))


def bootstrap_servers() -> str:
    return os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")


def producer_config(servers: str | None = None) -> dict:
    return {
        "bootstrap.servers": servers or bootstrap_servers(),
        "enable.idempotence": True,  # implies acks=all and safe retries without reordering
        "acks": "all",
        # The same key-to-partition mapping as Java clients, which Spark uses.
        "partitioner": "murmur2_random",
        "linger.ms": 5,
    }


def consumer_config(group_id: str, servers: str | None = None) -> dict:
    return {
        "bootstrap.servers": servers or bootstrap_servers(),
        "group.id": group_id,
        "enable.auto.commit": False,  # offsets are committed only after records are handled
        "auto.offset.reset": "earliest",
        "partition.assignment.strategy": "range",  # keeps co-partitioned topics together
    }
