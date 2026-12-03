import json
import sys
import time
from datetime import datetime, timezone
from urllib.request import Request, urlopen
from uuid import UUID, uuid4

from cassandra import ConsistencyLevel, ReadFailure, ReadTimeout, Unavailable
from cassandra.query import SimpleStatement
from confluent_kafka import TopicPartition
from prometheus_client.parser import text_string_to_metric_families

from app.avro import registry
from app.broker import reader
from app.config import DLQ, GROUP, SUBJECT, TOPIC, partition_for, utc_now
from app.storage import Store, connect


def http(url, body=None, raw=False):
    data = json.dumps(body).encode() if body is not None else None
    req = Request(url, data=data, headers={"Content-Type": "application/json"})
    with urlopen(req, timeout=15) as reply:
        return reply.read().decode() if raw else json.load(reply)


def expect(actual, expected):
    if actual != expected:
        raise AssertionError(f"Получено {actual!r}, ожидалось {expected!r}")


def wait_for(check, label, seconds=90):
    deadline = time.monotonic() + seconds
    last = None
    while time.monotonic() < deadline:
        try:
            last = check()
            if last:
                return last
        except (OSError, TimeoutError) as exc:
            last = repr(exc)
        time.sleep(0.5)
    raise AssertionError(f"Истекло ожидание: {label}, последнее значение: {last!r}")


class Stand:
    def __init__(self, warehouse):
        self.wh = warehouse
        self.cluster, self.session = connect("warehouse")
        self.store = Store(self.session)
        self.kafka = reader()

    def close(self):
        self.kafka.close()
        self.cluster.shutdown()

    def send(self, kind, version=2, wait=True, **fields):
        event = {"event_id": str(uuid4()), "event_type": kind, "warehouse_id": self.wh,
                 "timestamp": utc_now(), **fields}
        ack = http(f"http://wms:8080/events?version={version}", event)
        if wait:
            part = TopicPartition(TOPIC, ack["partition"])
            def committed():
                position = self.kafka.committed([part], timeout=5)[0]
                return not position.error and position.offset > ack["offset"]
            wait_for(committed, f"commit {GROUP} {ack}")
        return event

    def in_zone(self, sku, zone, available, reserved):
        row = self.store.stock(self.wh, sku, zone)
        expect((row.available, row.reserved), (available, reserved))
        projected = self.store.one("SELECT available_quantity, reserved_quantity FROM inventory_by_zone "
                                   "WHERE zone_id=? AND warehouse_id=? AND product_id=?", zone, self.wh, sku)
        expect(tuple(projected) if projected else None, (available, reserved))

    def total(self, sku, available, reserved):
        row = self.store.total(self.wh, sku)
        expect((row.available, row.reserved), (available, reserved))

    def history(self, event):
        at = datetime.fromisoformat(event["timestamp"].replace("Z", "+00:00")).astimezone(timezone.utc)
        row = self.store.one("SELECT outcome, supplier_id, schema_version FROM events_by_day "
                             "WHERE warehouse_id=? AND event_day=? AND occurred_at=? AND event_id=?",
                             self.wh, at.date(), at.isoformat(timespec="microseconds"),
                             UUID(event["event_id"]))
        if not row:
            raise AssertionError(f"Нет записи истории для {event['event_id']}")
        return row


def basic(s):
    a, b = "ZONE-A", "ZONE-B"
    base = {"product_id": "SKU-001", "zone_id": a}
    s.send("PRODUCT_RECEIVED", quantity=100, **base)
    s.in_zone("SKU-001", a, 100, 0)
    s.total("SKU-001", 100, 0)
    s.send("PRODUCT_RESERVED", quantity=30, **base)
    s.in_zone("SKU-001", a, 70, 30)
    s.send("PRODUCT_MOVED", product_id="SKU-001", from_zone_id=a, to_zone_id=b, quantity=20)
    s.in_zone("SKU-001", a, 50, 30)
    s.in_zone("SKU-001", b, 20, 0)
    s.send("PRODUCT_SHIPPED", quantity=10, **base)
    s.in_zone("SKU-001", a, 40, 30)
    s.send("ORDER_CREATED", order_id="O-1", items=[{**base, "quantity": 15}])
    s.in_zone("SKU-001", a, 25, 45)
    expect(s.store.order(s.wh, "O-1").status, "CREATED")
    s.send("ORDER_COMPLETED", order_id="O-1")
    s.in_zone("SKU-001", a, 25, 30)
    expect(s.store.order(s.wh, "O-1").status, "COMPLETED")
    s.send("PRODUCT_RELEASED", quantity=5, **base)
    s.in_zone("SKU-001", a, 30, 25)
    s.send("INVENTORY_COUNTED", counted_quantity=7, **base)
    s.in_zone("SKU-001", a, 7, 25)
    s.total("SKU-001", 27, 25)
    print("1. Все восемь операций, остатки и статусы заказа: OK")

    first = s.send("PRODUCT_RECEIVED", product_id="SKU-002", zone_id=a, quantity=50)
    s.send(first["event_type"], **{k: v for k, v in first.items() if k != "event_type"})
    s.in_zone("SKU-002", a, 50, 0)
    s.total("SKU-002", 50, 0)
    print("2. Повтор event_id оставил 50 единиц: OK")

    s.send("PRODUCT_RECEIVED", product_id="SKU-003", zone_id=a, quantity=100)
    s.in_zone("SKU-003", a, 100, 0)
    s.total("SKU-003", 100, 0)
    print("3. Одинаковый остаток в трёх таблицах: OK")

    base = {"product_id": "SKU-004", "zone_id": a}
    for kind, amount, stamp in (("PRODUCT_RECEIVED", 100, "12:00"), ("PRODUCT_SHIPPED", 20, "12:05"),
                                ("PRODUCT_RECEIVED", 50, "12:02")):
        last = s.send(kind, quantity=amount, timestamp=f"2026-04-01T{stamp}:00Z", **base)
    s.in_zone("SKU-004", a, 80, 0)
    expect(s.history(last).outcome, "stale")
    print("4. Поздняя приёмка пропущена, осталось 80: OK")

    dlq_part = TopicPartition(DLQ, 0)
    _, end = s.kafka.get_watermark_offsets(dlq_part, timeout=5)
    s.kafka.assign([TopicPartition(DLQ, 0, end)])
    try:
        bad = s.send("PRODUCT_SHIPPED", product_id="SKU-005", zone_id=a, quantity=-5)
        def find_bad():
            msg = s.kafka.poll(1)
            if not msg or msg.error():
                return None
            body = json.loads(msg.value())
            if (body["original_event"] or {}).get("event_id") == bad["event_id"]:
                return body
        failure = wait_for(find_bad, "запись в DLQ")
        expect(failure["original_event"]["quantity"], -5)
        expect(failure["error_code"], "VALIDATION_ERROR")
        expect(failure["kafka_metadata"]["topic"], TOPIC)
        if not failure["raw_value_base64"] or not failure["failed_at"] or "-5" not in failure["error_reason"]:
            raise AssertionError(failure)
    finally:
        s.kafka.unassign()
    s.send("PRODUCT_RECEIVED", product_id="SKU-005", zone_id=a, quantity=5)
    s.in_zone("SKU-005", a, 5, 0)
    print("5. quantity=-5 в DLQ, следующее событие принято: OK")

    base = {"product_id": "SKU-008", "zone_id": a}
    old = s.send("PRODUCT_RECEIVED", version=1, quantity=4, **base)
    new = s.send("PRODUCT_RECEIVED", version=2, quantity=6, supplier_id="SUP-001", **base)
    s.in_zone("SKU-008", a, 10, 0)
    expect(tuple(s.history(old)), ("applied", None, 1))
    expect(tuple(s.history(new)), ("applied", "SUP-001", 2))
    expect(registry(f"/subjects/{SUBJECT}/versions")[:2], [1, 2])
    expect(registry(f"/config/{SUBJECT}")["compatibilityLevel"], "BACKWARD")
    print("8. В одном топике V1 и V2, поставщики null и SUP-001: OK")


def before_stop(s):
    s.send("PRODUCT_RECEIVED", product_id="SKU-006", zone_id="ZONE-A", quantity=200)
    s.in_zone("SKU-006", "ZONE-A", 200, 0)


def one_down(s):
    s.send("PRODUCT_SHIPPED", product_id="SKU-006", zone_id="ZONE-A", quantity=50)
    s.in_zone("SKU-006", "ZONE-A", 150, 0)
    expect(http("http://consumer:8000/health"), {"kafka": True, "cassandra": True})
    query = "SELECT total_available FROM inventory_by_product WHERE product_id=%s AND warehouse_id=%s"
    for level in (ConsistencyLevel.ONE, ConsistencyLevel.QUORUM):
        stmt = SimpleStatement(query, consistency_level=level)
        expect(s.session.execute(stmt, ("SKU-006", s.wh)).one().total_available, 150)
        print(f"6. CL={ConsistencyLevel.value_to_name[level]}: чтение 150")
    try:
        s.session.execute(SimpleStatement(query, consistency_level=ConsistencyLevel.ALL), ("SKU-006", s.wh))
    except (Unavailable, ReadFailure, ReadTimeout) as exc:
        print(f"6. CL=ALL: {type(exc).__name__}, как ожидалось")
    else:
        raise AssertionError("CL=ALL неожиданно выполнился на двух нодах")


def restored(s):
    query = "SELECT total_available FROM inventory_by_product WHERE product_id=%s AND warehouse_id=%s"
    stmt = SimpleStatement(query, consistency_level=ConsistencyLevel.ALL)
    def all_replicas():
        try:
            return s.session.execute(stmt, ("SKU-006", s.wh)).one().total_available == 150
        except (Unavailable, ReadTimeout, ReadFailure):
            return False
    wait_for(all_replicas, "возвращение всех трёх реплик")
    print("6. После возврата ноды CL=ALL снова читает остаток 150: OK")


def backlog(s):
    sku = "SKU-007"
    base = {"product_id": sku, "zone_id": "ZONE-A"}
    events = [
        ("PRODUCT_RECEIVED", {**base, "quantity": 100}),
        ("PRODUCT_RESERVED", {**base, "quantity": 5}),
        ("PRODUCT_MOVED", {"product_id": sku, "from_zone_id": "ZONE-A", "to_zone_id": "ZONE-B", "quantity": 3}),
        ("PRODUCT_SHIPPED", {**base, "quantity": 2}),
        ("PRODUCT_RELEASED", {**base, "quantity": 2}),
        ("INVENTORY_COUNTED", {**base, "counted_quantity": 80}),
        ("ORDER_CREATED", {"order_id": "Q-1", "items": [{**base, "quantity": 4}]}),
        ("ORDER_COMPLETED", {"order_id": "Q-1"}),
        ("PRODUCT_RECEIVED", {**base, "quantity": 1}),
        ("PRODUCT_SHIPPED", {**base, "quantity": 1}),
    ]
    for kind, fields in events:
        s.send(kind, wait=False, **fields)
    part = partition_for(s.wh)
    def firing():
        alerts = http("http://prometheus:9090/api/v1/alerts")["data"]["alerts"]
        return any(a["labels"].get("alertname") == "WarehouseConsumerLag" and
                   a["labels"].get("partition") == str(part) and a["state"] == "firing" for a in alerts)
    wait_for(firing, f"активный алерт для партиции {part}")
    print(f"7. Consumer остановлен, отправлено 10 событий, алерт активен для партиции {part}")


def drained(s):
    wait_for(lambda: s.store.stock(s.wh, "SKU-007", "ZONE-A").available == 76 and
             s.store.order(s.wh, "Q-1") and s.store.order(s.wh, "Q-1").status == "COMPLETED" and
             s.kafka.committed([TopicPartition(TOPIC, partition_for(s.wh))], timeout=4)[0].offset ==
             s.kafka.get_watermark_offsets(TopicPartition(TOPIC, partition_for(s.wh)), timeout=4)[1],
             "обработка накопившихся событий")
    s.in_zone("SKU-007", "ZONE-A", 76, 3)
    s.total("SKU-007", 79, 3)
    def healthy_metrics():
        families = text_string_to_metric_families(http("http://consumer:8000/metrics", raw=True))
        samples = [sample for family in families for sample in family.samples]
        names = {sample.name for sample in samples}
        count = sum(sample.value for sample in samples if sample.name == "events_processed_total")
        lag = [sample.value for sample in samples if sample.name == "consumer_lag" and
               sample.labels.get("partition") == str(partition_for(s.wh))]
        required = {"event_processing_duration_seconds_count", "cassandra_write_errors_total"}
        return required <= names and count >= 10 and lag == [0]
    wait_for(healthy_metrics, "метрики, throughput и нулевой lag")
    def cleared():
        alerts = http("http://prometheus:9090/api/v1/alerts")["data"]["alerts"]
        return not any(a["labels"].get("alertname") == "WarehouseConsumerLag" and
                       a["labels"].get("partition") == str(partition_for(s.wh)) for a in alerts)
    wait_for(cleared, "снятие алерта")
    dashboard = http("http://grafana:3000/api/dashboards/uid/warehouse")["dashboard"]
    if len(dashboard["panels"]) < 3:
        raise AssertionError("На дашборде меньше трёх панелей")
    print("7. После запуска lag=0, счётчик вырос, алерт снят, дашборд доступен: OK")


if __name__ == "__main__":
    action, warehouse = sys.argv[1:3]
    if action == "ready":
        wait_for(lambda: all(http("http://consumer:8000/health").values()), "готовность consumer", 180)
    else:
        stand = Stand(warehouse)
        try:
            {"basic": basic, "before-stop": before_stop, "one-down": one_down, "restored": restored,
             "backlog": backlog, "drained": drained}[action](stand)
        finally:
            stand.close()
