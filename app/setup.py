import time

from confluent_kafka.admin import AdminClient, NewTopic

from app.avro import registry
from app.config import BROKERS, DLQ, PARTITIONS, ROOT, SUBJECT, TOPIC, VERSIONS
from app.storage import connect


def setup_topics():
    admin = AdminClient({"bootstrap.servers": BROKERS})
    topics = admin.list_topics(timeout=6).topics
    for name, partitions in ((TOPIC, PARTITIONS), (DLQ, 1)):
        if name not in topics:
            jobs = admin.create_topics([NewTopic(name, num_partitions=partitions, replication_factor=1)])
            jobs[name].result(15)
        elif len(topics[name].partitions) != partitions:
            raise RuntimeError(f"Для {name} ожидается {partitions} партиций")


def setup_schemas():
    registry(f"/config/{SUBJECT}", "PUT", {"compatibility": "BACKWARD"})
    for version in VERSIONS:
        schema = (ROOT / "schemas" / f"warehouse-v{version}.avsc").read_text()
        body = {"schemaType": "AVRO", "schema": schema}
        if version > 1:
            check = registry(f"/compatibility/subjects/{SUBJECT}/versions/{version - 1}", "POST", body)
            if not check["is_compatible"]:
                raise ValueError(f"Схема V{version} несовместима с V{version - 1}")
        registry(f"/subjects/{SUBJECT}/versions", "POST", body)
        stored = registry(f"/subjects/{SUBJECT}", "POST", body)
        if stored["version"] != version:
            raise ValueError(f"Для схемы V{version} Registry вернул версию {stored['version']}")


def migrate():
    cluster, session = connect(wait_for_all=True)
    try:
        if len([h for h in cluster.metadata.all_hosts() if h.is_up]) < 3:
            raise RuntimeError("Ожидание трёх нод Cassandra")
        for path in sorted((ROOT / "migrations").glob("*.cql")):
            for query in path.read_text().split(";"):
                if query.strip():
                    session.execute(query.strip())
            print(f"Миграция {path.name}", flush=True)
    finally:
        cluster.shutdown()


def main():
    for step in (setup_topics, setup_schemas, migrate):
        for attempt in range(60):
            try:
                step()
                print(f"{step.__name__}: OK", flush=True)
                break
            except ValueError:
                raise
            except Exception as exc:
                if attempt == 59:
                    raise
                print(f"{step.__name__}: {exc}", flush=True)
                time.sleep(3)


if __name__ == "__main__":
    main()
