import base64
import unittest
from copy import deepcopy
from datetime import datetime, timedelta, timezone
from unittest.mock import Mock
from uuid import uuid4

from app.config import TOPIC, partition_for
from app.domain import EventError, Order, Stock, Total, Zone
from app.processing import handle_message, process_event


class MemoryStore:
    def __init__(self):
        self.stocks = {}
        self.totals = {}
        self.zones = {}
        self.orders = {}
        self.receipts = {}
        self.history = {}
        self.fail_at = None

    def stock(self, wh, sku, zone):
        return deepcopy(self.stocks.get((wh, sku, zone), Stock()))

    def total(self, wh, sku):
        return deepcopy(self.totals.get((wh, sku), Total()))

    def zone(self, wh, zone):
        return deepcopy(self.zones.get((wh, zone), Zone()))

    def order(self, wh, order):
        return deepcopy(self.orders.get((wh, order)))

    def receipt(self, eid):
        return deepcopy(self.receipts.get(eid))

    def claim(self, eid, plan):
        self.receipts.setdefault(eid, {"done": False, "plan": deepcopy(plan)})
        return self.receipt(eid)

    def apply(self, plan):
        wh = plan["warehouse_id"]
        for sku, zone, row in plan.get("stocks", []):
            self.stocks[wh, sku, zone] = Stock(**row)
        if self.fail_at == "partial":
            raise TimeoutError("Ответ от реплики потерян")
        for sku, row in plan.get("totals", []):
            self.totals[wh, sku] = Total(**row)
        for zone, row in plan.get("zones", []):
            self.zones[wh, zone] = Zone(**row)
        if plan.get("order"):
            key, row = plan["order"]
            self.orders[wh, key] = Order(**row)
        self.history[plan["event_id"]] = deepcopy(plan)
        if self.fail_at == "after_batch":
            raise TimeoutError("Ответ на batch потерян")

    def finish(self, eid):
        self.receipts[eid] = {"done": True, "plan": None}


class WarehouseTests(unittest.TestCase):
    def setUp(self):
        self.store = MemoryStore()
        self.seq = 0
        self.wh = "WH-1"

    def make(self, kind, **fields):
        self.seq += 1
        at = datetime(2026, 4, 1, tzinfo=timezone.utc) + timedelta(seconds=self.seq)
        return {"event_id": str(uuid4()), "warehouse_id": self.wh, "event_type": kind,
                "timestamp": at.isoformat(), "product_id": "SKU", "zone_id": "A", **fields}

    def apply(self, event, version=2):
        return process_event(self.store, event, version, partition_for(self.wh), self.seq)

    def send(self, kind, **fields):
        return self.apply(self.make(kind, **fields))

    def counts(self, zone="A", sku="SKU"):
        row = self.store.stock(self.wh, sku, zone)
        return row.available, row.reserved

    def test_eight_operations(self):
        self.send("PRODUCT_RECEIVED", quantity=100)
        self.send("PRODUCT_RESERVED", quantity=30)
        self.assertEqual(self.counts(), (70, 30))
        self.send("PRODUCT_MOVED", from_zone_id="A", to_zone_id="B", quantity=20)
        self.assertEqual(self.counts(), (50, 30))
        self.assertEqual(self.counts("B"), (20, 0))
        self.send("PRODUCT_SHIPPED", quantity=10)
        self.assertEqual(self.counts(), (40, 30))
        self.send("ORDER_CREATED", order_id="O1", items=[{"product_id": "SKU", "zone_id": "A", "quantity": 15}])
        self.assertEqual(self.counts(), (25, 45))
        self.send("ORDER_COMPLETED", order_id="O1")
        self.assertEqual(self.counts(), (25, 30))
        self.assertEqual(self.store.order(self.wh, "O1").status, "COMPLETED")
        self.send("PRODUCT_RELEASED", quantity=5)
        self.send("INVENTORY_COUNTED", counted_quantity=0)
        self.assertEqual(self.counts(), (0, 25))
        total = self.store.total(self.wh, "SKU")
        self.assertEqual((total.available, total.reserved), (20, 25))
        self.assertEqual(self.store.zone(self.wh, "A").occupied, 25)

    def test_duplicate_event_at_another_offset(self):
        event = self.make("PRODUCT_RECEIVED", quantity=50)
        self.assertEqual(self.apply(event), "applied")
        self.seq += 1
        self.assertEqual(self.apply(event), "duplicate")
        self.assertEqual(self.counts(), (50, 0))
        self.assertEqual(len(self.store.history), 1)

    def test_partial_write_is_replayed_from_durable_plan(self):
        self.send("PRODUCT_RECEIVED", quantity=100)
        event = self.make("PRODUCT_MOVED", from_zone_id="A", to_zone_id="B", quantity=20)
        self.store.fail_at = "partial"
        with self.assertRaises(TimeoutError):
            self.apply(event)
        self.assertFalse(self.store.receipt(event["event_id"])["done"])
        self.store.fail_at = None
        self.assertEqual(self.apply(event), "applied")
        self.assertEqual(self.counts(), (80, 0))
        self.assertEqual(self.counts("B"), (20, 0))
        self.assertEqual(self.store.total(self.wh, "SKU").available, 100)
        self.assertEqual(self.store.zone(self.wh, "B").occupied, 20)

    def test_lost_batch_ack_does_not_apply_quantity_twice(self):
        event = self.make("PRODUCT_RECEIVED", quantity=9)
        self.store.fail_at = "after_batch"
        with self.assertRaises(TimeoutError):
            self.apply(event)
        self.store.fail_at = None
        self.apply(event)
        self.assertEqual(self.counts(), (9, 0))

    def test_stale_and_equal_timestamps(self):
        self.send("PRODUCT_RECEIVED", quantity=100, timestamp="2026-04-01T12:00:00Z")
        self.send("PRODUCT_SHIPPED", quantity=20, timestamp="2026-04-01T15:05:00+03:00")
        for minute in ("02", "05"):
            outcome = self.send("PRODUCT_RECEIVED", quantity=50, timestamp=f"2026-04-01T12:{minute}:00Z")
            self.assertEqual(outcome, "stale")
        self.assertEqual(self.counts(), (80, 0))

    def test_multi_item_order_and_stale_completion(self):
        self.send("PRODUCT_RECEIVED", quantity=20)
        self.send("PRODUCT_RECEIVED", product_id="OTHER", quantity=10)
        items = [{"product_id": "SKU", "zone_id": "A", "quantity": 3}] * 2
        items += [{"product_id": "OTHER", "zone_id": "A", "quantity": 5}]
        self.send("ORDER_CREATED", items=items, order_id="O")
        self.assertEqual(self.counts(), (14, 6))
        late = self.make("ORDER_COMPLETED", order_id="O")
        self.send("PRODUCT_RECEIVED", product_id="OTHER", quantity=1)
        self.assertEqual(self.apply(late), "stale")
        self.assertEqual(self.store.order(self.wh, "O").status, "CREATED")
        self.assertEqual(self.counts(), (14, 6))
        self.send("ORDER_COMPLETED", order_id="O")
        self.assertEqual(self.counts(), (14, 0))
        self.assertEqual(self.counts(sku="OTHER"), (6, 0))

    def test_rejected_order_changes_no_lines(self):
        self.send("PRODUCT_RECEIVED", quantity=20)
        with self.assertRaises(EventError):
            self.send("ORDER_CREATED", order_id="O", items=[
                {"product_id": "SKU", "zone_id": "A", "quantity": 10},
                {"product_id": "ZZZ", "zone_id": "B", "quantity": 2}])
        self.assertIsNone(self.store.order(self.wh, "O"))
        self.assertEqual(self.counts(), (20, 0))

    def test_order_reserve_cannot_be_released_by_standalone_event(self):
        self.send("PRODUCT_RECEIVED", quantity=4)
        self.send("ORDER_CREATED", order_id="O", items=[{"product_id": "SKU", "zone_id": "A", "quantity": 3}])
        with self.assertRaises(EventError):
            self.send("PRODUCT_RELEASED", quantity=3)
        self.assertEqual(self.counts(), (1, 3))

    def test_named_reserve_is_adopted_by_order(self):
        self.send("PRODUCT_RECEIVED", quantity=30)
        self.send("PRODUCT_RESERVED", order_id="O", quantity=10)
        self.assertEqual(self.store.order(self.wh, "O").status, "DRAFT")
        self.send("PRODUCT_RELEASED", order_id="O", quantity=3)
        self.assertEqual(self.counts(), (23, 7))
        self.send("ORDER_CREATED", order_id="O", items=[{"product_id": "SKU", "zone_id": "A", "quantity": 12}])
        self.assertEqual(self.counts(), (18, 12))
        self.send("ORDER_COMPLETED", order_id="O")
        self.assertEqual(self.counts(), (18, 0))

    def test_named_release_does_not_spend_another_order_reserve(self):
        self.send("PRODUCT_RECEIVED", quantity=10)
        self.send("PRODUCT_RESERVED", order_id="O", quantity=10)
        with self.assertRaises(EventError):
            self.send("PRODUCT_RELEASED", order_id="OTHER", quantity=2)
        self.assertEqual(self.counts(), (0, 10))

    def test_zone_capacity_includes_reserved_and_other_products(self):
        self.store.zones[self.wh, "A"] = Zone(5, 0)
        self.send("PRODUCT_RECEIVED", quantity=5)
        self.send("PRODUCT_RESERVED", quantity=3)
        with self.assertRaisesRegex(EventError, "вместимости"):
            self.send("PRODUCT_RECEIVED", product_id="OTHER", quantity=1)
        self.assertEqual(self.store.zone(self.wh, "A").occupied, 5)

    def test_rejects_invalid_input(self):
        for kind, fields in (
            ("PRODUCT_SHIPPED", {"quantity": -5}), ("PRODUCT_RECEIVED", {"quantity": True}),
            ("PRODUCT_MOVED", {"from_zone_id": "A", "to_zone_id": "A", "quantity": 1}),
            ("ORDER_COMPLETED", {"order_id": "missing"}), ("ORDER_CREATED", {"items": [], "order_id": "O"}),
            ("INVENTORY_COUNTED", {"counted_quantity": -1}), ("INVENTORY_COUNTED", {"event_id": "abc"}),
            ("PRODUCT_RECEIVED", {"quantity": 1, "timestamp": "2026-04-01"}),
            ("UNKNOWN", {}), ("PRODUCT_RECEIVED", {"product_id": "", "quantity": 1})
        ):
            with self.subTest(kind=kind, fields=fields), self.assertRaises(EventError):
                self.send(kind, **fields)
        self.assertFalse(self.store.stocks)

    def test_warehouses_keep_separate_balances(self):
        self.send("PRODUCT_RECEIVED", quantity=2)
        self.wh = "WH-2"
        self.send("PRODUCT_RECEIVED", quantity=8)
        self.assertEqual(self.counts(), (8, 0))
        self.wh = "WH-1"
        self.assertEqual(self.counts(), (2, 0))

    def test_versions_in_history(self):
        old = self.make("PRODUCT_RECEIVED", quantity=2)
        new = self.make("PRODUCT_RECEIVED", quantity=5, supplier_id="SUP-001")
        self.apply(old, 1)
        self.apply(new, 2)
        self.assertIsNone(self.store.history[old["event_id"]]["supplier_id"])
        self.assertEqual(self.store.history[new["event_id"]]["supplier_id"], "SUP-001")
        self.assertEqual(self.counts(), (7, 0))


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        self.store = MemoryStore()
        self.event = {"event_type": "PRODUCT_RECEIVED", "product_id": "SKU", "zone_id": "A", "quantity": 7,
                      "timestamp": "2026-04-01T00:00:00Z", "warehouse_id": "WH-1", "event_id": str(uuid4())}
        self.codec = Mock()
        self.codec.decode.return_value = (self.event, 2)
        self.message = Mock()
        self.message.partition.return_value = partition_for("WH-1")
        self.message.offset.return_value = 13
        self.message.topic.return_value = TOPIC
        self.message.value.return_value = b"avro"
        self.message.key.return_value = b"WH-1"
        self.message.headers.return_value = [("x", b"123"), ("x", None)]
        self.message.timestamp.return_value = (1, 42)
        self.commit = Mock()
        self.dlq = Mock()

    def handle(self):
        return handle_message(self.message, self.codec, self.store, self.dlq, self.commit)[0]

    def test_commit_after_cassandra_confirmation(self):
        self.commit.side_effect = lambda _: self.assertTrue(self.store.receipt(self.event["event_id"])["done"])
        self.assertEqual(self.handle(), "applied")
        self.commit.assert_called_once_with(self.message)

    def test_no_commit_on_storage_failure(self):
        self.store.fail_at = "partial"
        with self.assertRaises(TimeoutError):
            self.handle()
        self.commit.assert_not_called()
        self.dlq.assert_not_called()

    def test_commit_failure_then_redelivery(self):
        self.commit.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            self.handle()
        self.commit.side_effect = None
        self.assertEqual(self.handle(), "duplicate")
        self.assertEqual(self.store.stock("WH-1", "SKU", "A").available, 7)

    def test_dlq_ack_before_commit_and_continuation(self):
        self.event["quantity"] = -5
        self.commit.side_effect = lambda _: self.dlq.assert_called_once()
        self.assertEqual(self.handle(), "dlq")
        failure = self.dlq.call_args.args[0]
        self.assertEqual(failure["original_event"], self.event)
        self.assertIn("-5", failure["error_reason"])
        self.assertEqual(failure["kafka_metadata"]["headers_base64"], [["x", "MTIz"], ["x", None]])
        self.assertEqual(failure["kafka_metadata"]["offset"], 13)
        self.event["quantity"] = 1
        self.assertEqual(self.handle(), "applied")

    def test_dlq_unavailable_keeps_offset(self):
        self.event["quantity"] = -5
        self.dlq.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            self.handle()
        self.commit.assert_not_called()

    def test_unreadable_bytes_preserved(self):
        self.codec.decode.side_effect = EventError("Не Avro", "DECODE_ERROR")
        self.assertEqual(self.handle(), "dlq")
        failure = self.dlq.call_args.args[0]
        self.assertEqual(base64.b64decode(failure["raw_value_base64"]), b"avro")
        self.assertIsNone(failure["original_event"])

    def test_registry_outage_keeps_offset(self):
        self.codec.decode.side_effect = ConnectionError
        with self.assertRaises(ConnectionError):
            self.handle()
        self.commit.assert_not_called()
        self.dlq.assert_not_called()

    def test_wrong_partition_goes_to_dlq(self):
        self.message.partition.return_value = (partition_for("WH-1") + 1) % 3
        self.assertEqual(self.handle(), "dlq")
        self.assertEqual(self.dlq.call_args.args[0]["error_code"], "ROUTING_ERROR")
