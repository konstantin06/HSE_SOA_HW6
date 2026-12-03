import json
import logging
import threading
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from confluent_kafka.admin import AdminClient
from prometheus_client import CollectorRegistry, CONTENT_TYPE_LATEST, Gauge, generate_latest

from app.broker import lag_by_partition, reader
from app.config import BROKERS, TOPIC


def start_lag(registry):
    gauge = Gauge("consumer_lag", "Uncommitted messages", ["topic", "partition"], registry=registry)
    stopped = threading.Event()

    def update():
        probe = reader()
        try:
            while not stopped.is_set():
                try:
                    for partition, lag in lag_by_partition(probe).items():
                        gauge.labels(TOPIC, str(partition)).set(lag)
                except Exception as exc:
                    gauge.clear()
                    logging.warning("Чтение lag: %s", exc)
                stopped.wait(2)
        finally:
            probe.close()

    threading.Thread(target=update, daemon=True).start()
    return stopped


def readiness(admin, store, joined=True):
    checks = {}
    try:
        meta = admin.list_topics(TOPIC, timeout=3).topics[TOPIC]
        checks["kafka"] = joined and not meta.error and bool(meta.partitions)
    except Exception:
        checks["kafka"] = False
    try:
        store.zone("WH-1", "ZONE-A")
        checks["cassandra"] = True
    except Exception:
        checks["cassandra"] = False
    return checks


def http_server(port, registry, health=None):
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path == "/metrics":
                code, kind, data = 200, CONTENT_TYPE_LATEST, generate_latest(registry)
            elif self.path == "/health" and health is not None:
                result = health()
                code = 200 if all(result.values()) else 503
                kind, data = "application/json", json.dumps(result).encode()
            else:
                code, kind, data = 404, "text/plain", b"Not found"
            self.send_response(code)
            self.send_header("Content-Type", kind)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, *args):
            pass

    return ThreadingHTTPServer(("0.0.0.0", port), Handler)


def admin_probe():
    return AdminClient({"bootstrap.servers": BROKERS, "socket.timeout.ms": 5000})


if __name__ == "__main__":
    metrics = CollectorRegistry()
    start_lag(metrics)
    http_server(8001, metrics).serve_forever()
