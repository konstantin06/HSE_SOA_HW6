import base64

from app.config import partition_for, utc_now
from app.domain import EventError, event_time, event_uuid, identifier, plan_event


def process_event(store, event, version, partition, offset):
    event_id = event_uuid(event)
    record = store.receipt(event_id)
    if record is None:
        try:
            plan = plan_event(store, event)
        except EventError:
            record = store.receipt(event_id)
            if record is None:
                raise
        else:
            plan.update({
                "warehouse_id": event["warehouse_id"], "event_id": event_id,
                "event_type": event["event_type"], "at": event_time(event),
                "schema_version": version, "supplier_id": None if version == 1 else event.get("supplier_id"),
                "partition": partition, "offset": offset,
            })
            record = store.claim(event_id, plan)
    if record["done"]:
        return "duplicate"
    plan = record["plan"]
    store.apply(plan)
    store.finish(event_id)
    return plan["outcome"]


def encoded(raw):
    return base64.b64encode(raw).decode("ascii") if raw is not None else None


def handle_message(message, codec, store, publish_dlq, commit):
    event = None
    partition, offset = message.partition(), message.offset()
    try:
        event, version = codec.decode(message.value())
        warehouse = identifier(event, "warehouse_id")
        if message.key() != warehouse.encode() or partition != partition_for(warehouse):
            raise EventError("Ключ или партиция не соответствуют warehouse_id", "ROUTING_ERROR")
        outcome = process_event(store, event, version, partition, offset)
    except EventError as exc:
        headers = [[key, encoded(value)] for key, value in (message.headers() or [])]
        failure = {
            "original_event": event, "raw_value_base64": encoded(message.value()),
            "error_reason": str(exc), "error_code": exc.code, "failed_at": utc_now(),
            "kafka_metadata": {"topic": message.topic(), "partition": partition, "offset": offset,
                               "key_base64": encoded(message.key()), "headers_base64": headers,
                               "timestamp_ms": message.timestamp()[1]},
        }
        publish_dlq(failure)
        outcome = "dlq"
    commit(message)
    return outcome, event or {}
