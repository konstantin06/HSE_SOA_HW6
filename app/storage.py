import json
from datetime import date
from uuid import UUID

from cassandra import ConsistencyLevel, InvalidRequest
from cassandra.cluster import Cluster, ExecutionProfile, EXEC_PROFILE_DEFAULT
from cassandra.policies import DCAwareRoundRobinPolicy
from cassandra.query import BatchStatement, BatchType

from app.config import NODES
from app.domain import EventError, Order, Stock, Total, Zone


def connect(keyspace=None, wait_for_all=False):
    profile = ExecutionProfile(
        load_balancing_policy=DCAwareRoundRobinPolicy(local_dc="dc1"),
        consistency_level=ConsistencyLevel.QUORUM,
        serial_consistency_level=ConsistencyLevel.SERIAL,
        request_timeout=8,
    )
    cluster = Cluster(NODES, protocol_version=4, connect_timeout=4,
                      execution_profiles={EXEC_PROFILE_DEFAULT: profile})
    try:
        return cluster, cluster.connect(keyspace, wait_for_all_pools=wait_for_all)
    except Exception:
        cluster.shutdown()
        raise


class Store:
    def __init__(self, session, on_write_error=None):
        self.session = session
        self.statements = {}
        self.on_write_error = on_write_error

    def prepared(self, query):
        if query not in self.statements:
            self.statements[query] = self.session.prepare(query)
        return self.statements[query]

    def one(self, query, *values):
        return self.session.execute(self.prepared(query), values).one()

    def write(self, statement, values=None):
        try:
            return self.session.execute(statement, values)
        except Exception:
            if self.on_write_error:
                self.on_write_error()
            raise

    def stock(self, warehouse, sku, zone):
        row = self.one("SELECT available_quantity, reserved_quantity, order_hold FROM inventory_by_product_zone "
                       "WHERE product_id=? AND zone_id=? AND warehouse_id=?", sku, zone, warehouse)
        return Stock(*row) if row else Stock()

    def total(self, warehouse, sku):
        row = self.one("SELECT total_available, total_reserved, last_at FROM inventory_by_product "
                       "WHERE product_id=? AND warehouse_id=?", sku, warehouse)
        return Total(*row) if row else Total()

    def zone(self, warehouse, zone):
        row = self.one("SELECT capacity, occupied FROM zones_by_warehouse WHERE warehouse_id=? AND zone_id=?",
                       warehouse, zone)
        return Zone(*row) if row else Zone()

    def order(self, warehouse, order_id):
        row = self.one("SELECT status, items, last_at FROM orders_by_id WHERE warehouse_id=? AND order_id=?",
                       warehouse, order_id)
        return Order(row.status, json.loads(row.items), row.last_at) if row else None

    def receipt(self, event_id):
        row = self.one("SELECT done, plan FROM processed_events WHERE event_id=?", UUID(event_id))
        if row:
            return {"done": row.done, "plan": None if row.done else json.loads(row.plan)}
        return None

    def claim(self, event_id, plan):
        statement = self.prepared("INSERT INTO processed_events (event_id, done, plan) VALUES (?, false, ?) "
                                  "IF NOT EXISTS")
        result = self.write(statement, (UUID(event_id), json.dumps(plan))).one()
        if result.applied:
            return {"done": False, "plan": plan}
        return self.receipt(event_id)

    def apply(self, plan):
        warehouse = plan["warehouse_id"]
        stamp = 1704067200000000 + plan["offset"]
        batch = BatchStatement(batch_type=BatchType.LOGGED, consistency_level=ConsistencyLevel.QUORUM)

        def add(query, *values):
            batch.add(self.prepared(query + " USING TIMESTAMP ?"), (*values, stamp))

        for sku, zone, stock in plan.get("stocks", []):
            counts = stock["available"], stock["reserved"]
            add("INSERT INTO inventory_by_product_zone "
                "(product_id, zone_id, warehouse_id, available_quantity, reserved_quantity, order_hold) "
                "VALUES (?, ?, ?, ?, ?, ?)", sku, zone, warehouse, *counts, stock["order_hold"])
            add("INSERT INTO inventory_by_zone "
                "(zone_id, warehouse_id, product_id, available_quantity, reserved_quantity) "
                "VALUES (?, ?, ?, ?, ?)", zone, warehouse, sku, *counts)
        for sku, total in plan.get("totals", []):
            add("INSERT INTO inventory_by_product (product_id, warehouse_id, total_available, total_reserved, last_at) "
                "VALUES (?, ?, ?, ?, ?)", sku, warehouse, total["available"], total["reserved"], total["last_at"])
        for zone_id, zone in plan.get("zones", []):
            add("INSERT INTO zones_by_warehouse (warehouse_id, zone_id, capacity, occupied) VALUES (?, ?, ?, ?)",
                warehouse, zone_id, zone["capacity"], zone["occupied"])
        if plan.get("order"):
            order_id, order = plan["order"]
            add("INSERT INTO orders_by_id (warehouse_id, order_id, status, items, last_at) VALUES (?, ?, ?, ?, ?)",
                warehouse, order_id, order["status"], json.dumps(order["items"]), order["last_at"])
        add("INSERT INTO events_by_day (warehouse_id, event_day, occurred_at, event_id, event_type, outcome, "
            "schema_version, supplier_id, kafka_partition, kafka_offset) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
            warehouse, date.fromisoformat(plan["at"][:10]), plan["at"], UUID(plan["event_id"]),
            plan["event_type"], plan["outcome"], plan["schema_version"], plan["supplier_id"],
            plan["partition"], plan["offset"])
        try:
            self.write(batch)
        except InvalidRequest as exc:
            if "batch too large" in str(exc).lower():
                raise EventError("Размер события превышает лимит Cassandra BATCH", "BATCH_LIMIT") from exc
            raise

    def finish(self, event_id):
        statement = self.prepared("UPDATE processed_events SET done=true, plan=null WHERE event_id=? IF done=false")
        self.write(statement, (UUID(event_id),))
