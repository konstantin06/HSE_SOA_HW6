import json
import logging
import signal
import threading

from confluent_kafka import KafkaException
from prometheus_client import CollectorRegistry, Counter, Histogram

from app.avro import Codec
from app.broker import commit_offset, publish, reader, writer
from app.config import DLQ, TOPIC
from app.domain import ORDER_TYPES, PRODUCT_TYPES
from app.monitor import admin_probe, http_server, readiness, start_lag
from app.processing import handle_message
from app.storage import Store, connect


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    registry = CollectorRegistry()
    processed = Counter("events_processed_total", "Applied warehouse events", ["event_type"], registry=registry)
    for kind in sorted(PRODUCT_TYPES | ORDER_TYPES):
        processed.labels(kind)
    duration = Histogram("event_processing_duration_seconds", "Time per event attempt", registry=registry)
    errors = Counter("cassandra_write_errors_total", "Failed Cassandra writes", registry=registry)
    cluster, session = connect("warehouse")
    store = Store(session, errors.inc)
    codec, producer, admin = Codec(), writer(), admin_probe()
    stopped = threading.Event()
    joined = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stopped.set())
    signal.signal(signal.SIGINT, lambda *_: stopped.set())
    lag_stop = start_lag(registry)
    server = http_server(8000, registry, lambda: readiness(admin, store, joined.is_set()))
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def to_dlq(failure):
        meta = failure["kafka_metadata"]
        key = f'{meta["topic"]}:{meta["partition"]}:{meta["offset"]}'
        publish(producer, DLQ, key, json.dumps(failure, ensure_ascii=False).encode())

    try:
        while not stopped.is_set():
            consumer = reader()
            try:
                consumer.subscribe([TOPIC], on_assign=lambda *_: joined.set(),
                                   on_revoke=lambda *_: joined.clear(), on_lost=lambda *_: joined.clear())
                while not stopped.is_set():
                    message = consumer.poll(1)
                    if message is None:
                        continue
                    if message.error():
                        raise KafkaException(message.error())
                    with duration.time():
                        outcome, event = handle_message(message, codec, store, to_dlq,
                                                        lambda msg: commit_offset(consumer, msg))
                    if outcome == "applied":
                        processed.labels(event["event_type"]).inc()
                    logging.info("result=%s event_id=%s event_type=%s offset=%s partition=%s",
                                 outcome, event.get("event_id"), event.get("event_type"),
                                 message.offset(), message.partition())
            except Exception:
                logging.exception("Ошибка обработки, повтор с последнего подтверждённого offset")
            finally:
                joined.clear()
                consumer.close()
            stopped.wait(2)
    finally:
        lag_stop.set()
        server.shutdown()
        server.server_close()
        cluster.shutdown()


if __name__ == "__main__":
    main()
