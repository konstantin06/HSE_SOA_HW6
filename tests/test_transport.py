import base64
import io
import json
import threading
import time
import unittest
from contextlib import contextmanager
from http.server import ThreadingHTTPServer
from types import SimpleNamespace
from unittest.mock import Mock, patch
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from uuid import uuid4

from confluent_kafka import Producer, TopicPartition
from fastavro import schemaless_reader
from prometheus_client import CollectorRegistry, Gauge

from app import broker
from app.avro import Codec
from app.config import ROOT, SUBJECT, TOPIC, partition_for
from app.domain import EventError
from app.monitor import http_server, readiness
from app.processing import handle_message
from app.wms import Handler
from tests.test_processing import MemoryStore


def schema_reply(path):
    for version, schema_id in ((1, 27), (2, 94)):
        if path == f"/subjects/{SUBJECT}/versions/{version}":
            schema = (ROOT / "schemas" / f"warehouse-v{version}.avsc").read_text()
            return {"id": schema_id, "version": version, "schema": schema}
    raise AssertionError(path)


@contextmanager
def running(server):
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        yield f"http://127.0.0.1:{server.server_port}"
    finally:
        server.shutdown()
        thread.join()
        server.server_close()


class AvroTests(unittest.TestCase):
    def setUp(self):
        self.codec = Codec()
        self.event = {"event_id": str(uuid4()), "event_type": "PRODUCT_RECEIVED", "warehouse_id": "WH-1",
                      "timestamp": "2026-04-01T12:00:00Z", "product_id": "SKU", "zone_id": "A", "quantity": 5}
        patcher = patch("app.avro.registry", side_effect=schema_reply)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_reader_v2_can_read_v1_with_default(self):
        value = self.codec.encode(self.event, 1)
        self.assertEqual(value[:5], b"\x00\x00\x00\x00\x1b")
        _, old = self.codec.schema(1)
        _, new = self.codec.schema(2)
        self.assertIsNone(schemaless_reader(io.BytesIO(value[5:]), old, new)["supplier_id"])
        self.assertEqual(self.codec.decode(value)[1], 1)
        self.assertNotIn("supplier_id", self.codec.decode(value)[0])

    def test_v2_supplier_round_trip(self):
        event, version = self.codec.decode(self.codec.encode({**self.event, "supplier_id": "SUP-001"}, 2))
        self.assertEqual((event["supplier_id"], version), ("SUP-001", 2))

    def test_invalid_frames(self):
        known = self.codec.encode(self.event, 2)
        for bad in (None, b"", b"text", b"\x00\x00\x00\x00\xff", known[:6], known + b"X"):
            with self.subTest(bad=bad), self.assertRaises(EventError):
                self.codec.decode(bad)

    def test_supplier_rejected_for_v1(self):
        with self.assertRaises(EventError):
            self.codec.encode({**self.event, "supplier_id": "SUP"}, 1)


class MonitorTests(unittest.TestCase):
    def test_lag_uses_committed_and_low_watermarks(self):
        client = Mock()
        client.list_topics.return_value.topics = {TOPIC: SimpleNamespace(error=None, partitions={0: None, 1: None})}
        client.committed.return_value = [TopicPartition(TOPIC, 0, 7), TopicPartition(TOPIC, 1, -1001)]
        client.get_watermark_offsets.side_effect = [(4, 12), (3, 9)]
        self.assertEqual(broker.lag_by_partition(client), {0: 5, 1: 6})

    def test_live_health_and_metrics_http(self):
        admin, store = Mock(), Mock()
        admin.list_topics.return_value.topics = {TOPIC: SimpleNamespace(error=None, partitions={0: None})}
        metrics = CollectorRegistry()
        Gauge("consumer_lag", "Lag", ["partition"], registry=metrics).labels("0").set(4)
        with running(http_server(0, metrics, lambda: readiness(admin, store))) as url:
            with urlopen(url + "/health") as response:
                self.assertEqual(json.load(response), {"kafka": True, "cassandra": True})
            with urlopen(url + "/metrics") as response:
                self.assertIn(b'consumer_lag{partition="0"} 4.0', response.read())
            for dep in ("cassandra", "kafka"):
                with self.subTest(dep=dep):
                    store.zone.side_effect = TimeoutError if dep == "cassandra" else None
                    admin.list_topics.side_effect = TimeoutError if dep == "kafka" else None
                    with self.assertRaises(HTTPError) as error:
                        urlopen(url + "/health")
                    self.assertEqual(error.exception.code, 503)
                    self.assertFalse(json.load(error.exception)[dep])


class BrokerPathTests(unittest.TestCase):
    def test_http_avro_consume_dlq_and_resume(self):
        mock_broker = Producer({"test.mock.num.brokers": 1, "log_level": 0})
        address = next(iter(mock_broker.list_topics(timeout=5).brokers.values()))
        with patch("app.broker.BROKERS", f"{address.host}:{address.port}"), patch("app.avro.registry", side_effect=schema_reply):
            server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
            server.codec, server.producer = Codec(), broker.writer()
            with running(server) as url:
                wh, sku, zone = "WH-1", "SKU", "A"
                part = partition_for(wh)
                store, consumer, codec = MemoryStore(), broker.reader(), Codec()
                def post(data, version):
                    req = Request(f"{url}/events?version={version}", data=json.dumps(data).encode(),
                                  headers={"Content-Type": "application/json"})
                    with urlopen(req, timeout=15) as res:
                        self.assertEqual(res.status, 202)
                        return json.load(res)
                def poll(client):
                    end = time.monotonic() + 25
                    while time.monotonic() < end:
                        msg = client.poll(0.5)
                        if msg is not None and not msg.error():
                            return msg
                    self.fail("Сообщение не доставлено тестовым брокером")
                def deliver(msg):
                    def publish_failure(body):
                        broker.publish(server.producer, "warehouse-events-dlq", b"failed", json.dumps(body).encode(), 0)
                    return handle_message(msg, codec, store, publish_failure, lambda m: broker.commit_offset(consumer, m))[0]
                try:
                    common = {"product_id": sku, "zone_id": zone, "warehouse_id": wh}
                    initial = {"event_id": str(uuid4()), "event_type": "PRODUCT_RECEIVED", "quantity": 5, **common}
                    ack = post(initial, 1)
                    consumer.subscribe([TOPIC])
                    self.assertEqual(deliver(poll(consumer)), "applied")
                    post(initial, 1)
                    self.assertEqual(deliver(poll(consumer)), "duplicate")
                    post({"event_type": "PRODUCT_SHIPPED", "quantity": -5, **common}, 2)
                    self.assertEqual(deliver(poll(consumer)), "dlq")
                    committed = consumer.committed([TopicPartition(TOPIC, part)], timeout=5)[0].offset
                    self.assertEqual(committed, ack["offset"] + 3)
                    consumer.close()
                    consumer = broker.reader()
                    consumer.subscribe([TOPIC])
                    post({"event_type": "PRODUCT_RECEIVED", "quantity": 3, "supplier_id": "S", **common}, 2)
                    resumed = poll(consumer)
                    self.assertEqual(resumed.offset(), committed)
                    self.assertEqual(deliver(resumed), "applied")
                    self.assertEqual(store.stock(wh, sku, zone).available, 8)
                    consumer.assign([TopicPartition("warehouse-events-dlq", 0, 0)])
                    failure = json.loads(poll(consumer).value())
                    self.assertEqual(failure["original_event"]["quantity"], -5)
                    self.assertEqual(codec.decode(base64.b64decode(failure["raw_value_base64"]))[0], failure["original_event"])
                finally:
                    consumer.close()
                    server.producer.flush(3)
                    server.producer = None
