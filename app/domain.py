from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import datetime, timezone
from uuid import UUID

from app.config import DEFAULT_CAPACITY

PRODUCT_TYPES = {
    "PRODUCT_RECEIVED", "PRODUCT_SHIPPED", "PRODUCT_MOVED", "PRODUCT_RESERVED",
    "PRODUCT_RELEASED", "INVENTORY_COUNTED",
}
ORDER_TYPES = {"ORDER_CREATED", "ORDER_COMPLETED"}


class EventError(ValueError):
    def __init__(self, message, code="VALIDATION_ERROR"):
        super().__init__(message)
        self.code = code


@dataclass
class Stock:
    available: int = 0
    reserved: int = 0
    order_hold: int = 0


@dataclass
class Total:
    available: int = 0
    reserved: int = 0
    last_at: str = ""


@dataclass
class Zone:
    capacity: int = DEFAULT_CAPACITY
    occupied: int = 0


@dataclass
class Order:
    status: str
    items: list
    last_at: str


def identifier(record, name):
    value = record.get(name)
    if not isinstance(value, str) or not value.strip():
        raise EventError(f"{name} должно быть непустой строкой")
    return value


def quantity(record, name="quantity", minimum=1):
    value = record.get(name)
    if type(value) is not int or value < minimum:
        raise EventError(f"{name}={value}, ожидается целое число от {minimum}")
    return value


def event_time(event):
    try:
        stamp = datetime.fromisoformat(identifier(event, "timestamp").replace("Z", "+00:00"))
        if stamp.utcoffset() is None:
            raise ValueError
        return stamp.astimezone(timezone.utc).isoformat(timespec="microseconds")
    except (ValueError, OverflowError) as exc:
        raise EventError("timestamp должен содержать дату, время и часовой пояс") from exc


def event_uuid(event):
    try:
        return str(UUID(identifier(event, "event_id")))
    except ValueError as exc:
        raise EventError("event_id должен быть UUID") from exc


def item_list(amounts):
    return [{"product_id": sku, "zone_id": zone, "quantity": amount}
            for (sku, zone), amount in sorted(amounts.items()) if amount]


def quantities(items):
    return {(item["product_id"], item["zone_id"]): item["quantity"] for item in items}


def order_items(event):
    lines = event.get("items")
    if not isinstance(lines, list) or not lines:
        raise EventError("Заказ должен содержать хотя бы одну позицию")
    amounts = defaultdict(int)
    for line in lines:
        if not isinstance(line, dict):
            raise EventError("Неверный формат позиции заказа")
        key = identifier(line, "product_id"), identifier(line, "zone_id")
        amounts[key] += quantity(line)
    return item_list(amounts)


def product_changes(event, stock):
    kind = event["event_type"]
    sku = identifier(event, "product_id")
    if kind == "PRODUCT_MOVED":
        source = identifier(event, "from_zone_id")
        target = identifier(event, "to_zone_id")
        if source == target:
            raise EventError("Для перемещения нужны разные зоны")
        amount = quantity(event)
        return [(sku, source, -amount, 0, 0), (sku, target, amount, 0, 0)]
    zone = identifier(event, "zone_id")
    if kind == "INVENTORY_COUNTED":
        counted = quantity(event, "counted_quantity", minimum=0)
        return [(sku, zone, counted - stock(sku, zone).available, 0, 0)]
    amount = quantity(event)
    changes = {
        "PRODUCT_RECEIVED": (amount, 0),
        "PRODUCT_SHIPPED": (-amount, 0),
        "PRODUCT_RESERVED": (-amount, amount),
        "PRODUCT_RELEASED": (amount, -amount),
    }
    available, reserved = changes[kind]
    return [(sku, zone, available, reserved, 0)]


def plan_event(store, event):
    warehouse = identifier(event, "warehouse_id")
    kind = identifier(event, "event_type")
    at = event_time(event)
    stocks = {}
    totals = {}
    zones = {}
    order_id = None
    next_order = None
    old = None

    def stock(sku, zone):
        if (sku, zone) not in stocks:
            stocks[sku, zone] = store.stock(warehouse, sku, zone)
        return stocks[sku, zone]

    named_hold = kind in {"PRODUCT_RESERVED", "PRODUCT_RELEASED"} and event.get("order_id") is not None
    if kind in ORDER_TYPES or named_hold:
        order_id = identifier(event, "order_id")
        old = store.order(warehouse, order_id)
        if old and at <= old.last_at:
            return {"outcome": "stale"}
    if kind in PRODUCT_TYPES:
        changes = product_changes(event, stock)
        if named_hold:
            if old and old.status == "COMPLETED":
                raise EventError("Заказ уже завершён", "ORDER_STATE")
            sku, zone, available, reserved, _ = changes[0]
            holds = quantities(old.items) if old else {}
            holds[sku, zone] = holds.get((sku, zone), 0) + reserved
            if holds[sku, zone] < 0:
                raise EventError("В этом заказе недостаточно резерва", "STOCK_LIMIT")
            changes = [(sku, zone, available, reserved, reserved)]
            next_order = Order(old.status if old else "DRAFT", item_list(holds), at)
    elif kind == "ORDER_CREATED":
        if old and old.status != "DRAFT":
            raise EventError("Заказ с этим номером уже существует", "ORDER_STATE")
        items = order_items(event)
        before = quantities(old.items) if old else {}
        after = quantities(items)
        changes = []
        for sku, zone in sorted(before.keys() | after.keys()):
            delta = after.get((sku, zone), 0) - before.get((sku, zone), 0)
            changes.append((sku, zone, -delta, delta, delta))
        next_order = Order("CREATED", items, at)
    elif kind == "ORDER_COMPLETED":
        if not old or old.status != "CREATED":
            raise EventError("Для завершения нужен заказ в статусе CREATED", "ORDER_STATE")
        next_order = Order("COMPLETED", old.items, at)
        changes = [(i["product_id"], i["zone_id"], 0, -i["quantity"], -i["quantity"])
                   for i in old.items]
    else:
        raise EventError(f"Неизвестное событие {kind}", "UNKNOWN_EVENT_TYPE")

    for sku in sorted({line[0] for line in changes}):
        totals[sku] = store.total(warehouse, sku)
        if at <= totals[sku].last_at:
            return {"outcome": "stale"}

    for sku, zone_id, available, reserved, held in changes:
        row = stock(sku, zone_id)
        row.available += available
        row.reserved += reserved
        row.order_hold += held
        if min(row.available, row.reserved, row.order_hold) < 0 or row.reserved < row.order_hold:
            raise EventError(f"Недостаточно свободного остатка или резерва {sku} в {zone_id}", "STOCK_LIMIT")
        total = totals[sku]
        total.available += available
        total.reserved += reserved
        total.last_at = at
        if available + reserved:
            if zone_id not in zones:
                zones[zone_id] = store.zone(warehouse, zone_id)
            zones[zone_id].occupied += available + reserved

    for zone_id, zone in zones.items():
        if not 0 <= zone.occupied <= zone.capacity:
            raise EventError(f"Количество в {zone_id} выходит за пределы вместимости {zone.capacity}", "ZONE_LIMIT")

    return {
        "outcome": "applied",
        "stocks": [[sku, zone, asdict(row)] for (sku, zone), row in stocks.items()],
        "totals": [[sku, asdict(row)] for sku, row in totals.items()],
        "zones": [[zone, asdict(row)] for zone, row in zones.items()],
        "order": [order_id, asdict(next_order)] if next_order else None,
    }
