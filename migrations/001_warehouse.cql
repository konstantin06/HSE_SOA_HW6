CREATE KEYSPACE IF NOT EXISTS warehouse
WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (
    product_id text, zone_id text, warehouse_id text,
    available_quantity bigint, reserved_quantity bigint, order_hold bigint,
    PRIMARY KEY (product_id, zone_id, warehouse_id)
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
    product_id text, warehouse_id text, total_available bigint, total_reserved bigint, last_at text,
    PRIMARY KEY (product_id, warehouse_id)
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (
    zone_id text, warehouse_id text, product_id text, available_quantity bigint, reserved_quantity bigint,
    PRIMARY KEY (zone_id, warehouse_id, product_id)
);

CREATE TABLE IF NOT EXISTS warehouse.zones_by_warehouse (
    warehouse_id text, zone_id text, capacity bigint, occupied bigint,
    PRIMARY KEY (warehouse_id, zone_id)
);

CREATE TABLE IF NOT EXISTS warehouse.orders_by_id (
    warehouse_id text, order_id text, status text, items text, last_at text,
    PRIMARY KEY ((warehouse_id, order_id))
);

CREATE TABLE IF NOT EXISTS warehouse.processed_events (
    event_id uuid PRIMARY KEY, done boolean, plan text
);

CREATE TABLE IF NOT EXISTS warehouse.events_by_day (
    warehouse_id text, event_day date, occurred_at text, event_id uuid,
    event_type text, outcome text, schema_version int, kafka_partition int, kafka_offset bigint,
    PRIMARY KEY ((warehouse_id, event_day), occurred_at, event_id)
) WITH CLUSTERING ORDER BY (occurred_at DESC, event_id ASC);
