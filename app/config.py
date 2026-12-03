import os
import zlib
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
BROKERS = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
REGISTRY = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
NODES = os.getenv("CASSANDRA_NODES", "cassandra-1,cassandra-2,cassandra-3").split(",")
TOPIC = "warehouse-events"
DLQ = "warehouse-events-dlq"
SUBJECT = TOPIC + "-value"
GROUP = "warehouse-state-consumer"
PARTITIONS = 3
VERSIONS = (1, 2)
DEFAULT_CAPACITY = 10000


def partition_for(warehouse):
    return zlib.crc32(warehouse.encode("utf-8")) % PARTITIONS


def utc_now():
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")
