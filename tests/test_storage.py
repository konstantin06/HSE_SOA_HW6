import unittest
from unittest.mock import Mock, patch
from uuid import uuid4

from cassandra import ConsistencyLevel, InvalidRequest
from cassandra.query import BatchType

from app.domain import EventError
from app.storage import Store


class BatchTests(unittest.TestCase):
    def setUp(self):
        self.session = Mock()
        self.session.prepare.side_effect = lambda query: query
        self.on_error = Mock()
        self.store = Store(self.session, self.on_error)
        self.plan = {
            "warehouse_id": "WH-1", "at": "2026-04-01T12:00:00.000000+00:00", "event_id": str(uuid4()),
            "event_type": "PRODUCT_MOVED", "outcome": "applied", "schema_version": 2,
            "supplier_id": None, "partition": 1, "offset": 25,
            "stocks": [["SKU", "A", {"available": 80, "reserved": 0, "order_hold": 0}],
                       ["SKU", "B", {"available": 20, "reserved": 0, "order_hold": 0}]],
            "totals": [["SKU", {"available": 100, "reserved": 0, "last_at": "2026-04-01T12:00:00.000000+00:00"}]],
            "zones": [["A", {"occupied": 80, "capacity": 10000}], ["B", {"occupied": 20, "capacity": 10000}]],
            "order": None,
        }

    @patch("app.storage.BatchStatement")
    def test_single_logged_batch_contains_all_projections(self, factory):
        self.store.apply(self.plan)
        factory.assert_called_once_with(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)
        batch = factory.return_value
        self.session.execute.assert_called_once_with(batch, None)
        rows = {}
        for call in batch.add.call_args_list:
            query, values = call.args
            self.assertEqual(query.count("?"), len(values))
            rows.setdefault(query.split()[2], []).append(values)
        self.assertEqual(set(rows), {"inventory_by_product_zone", "inventory_by_zone", "inventory_by_product",
                                     "zones_by_warehouse", "events_by_day"})
        self.assertEqual([r[3:5] for r in rows["inventory_by_product_zone"]], [(80, 0), (20, 0)])
        self.assertEqual([r[3:5] for r in rows["inventory_by_zone"]], [(80, 0), (20, 0)])
        self.assertEqual(rows["inventory_by_product"][0][2:4], (100, 0))
        self.assertEqual(len({r[-1] for records in rows.values() for r in records}), 1)

    @patch("app.storage.BatchStatement")
    def test_failed_write_counts_and_propagates(self, _factory):
        self.session.execute.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            self.store.apply(self.plan)
        self.on_error.assert_called_once_with()

    @patch("app.storage.BatchStatement")
    def test_rejected_batch_size_is_a_permanent_error(self, _factory):
        self.session.execute.side_effect = InvalidRequest("Batch too large")
        with self.assertRaises(EventError) as failure:
            self.store.apply(self.plan)
        self.assertEqual(failure.exception.code, "BATCH_LIMIT")

    @patch("app.storage.Cluster")
    def test_quorum_on_reads_and_writes(self, cluster):
        from app.storage import connect
        from cassandra.cluster import EXEC_PROFILE_DEFAULT
        connect("warehouse")
        profile = cluster.call_args.kwargs["execution_profiles"][EXEC_PROFILE_DEFAULT]
        self.assertEqual(profile.consistency_level, ConsistencyLevel.QUORUM)
        self.assertEqual(profile.serial_consistency_level, ConsistencyLevel.SERIAL)
