import json
import logging
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

from app.avro import Codec
from app.broker import publish, writer
from app.config import TOPIC, partition_for, utc_now
from app.domain import EventError, identifier


class Handler(BaseHTTPRequestHandler):
    def reply(self, status, document):
        data = json.dumps(document, ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def do_GET(self):
        if self.path == "/health":
            self.reply(200, {"service": "WMS"})
        else:
            self.reply(404, {"error": "Нет ресурса"})

    def do_POST(self):
        path = urlsplit(self.path)
        if path.path != "/events":
            self.reply(404, {"error": "Нет ресурса"})
            return
        try:
            version = int(parse_qs(path.query).get("version", ["2"])[0])
            length = int(self.headers.get("Content-Length", 0))
            if not 0 < length <= 1048576:
                raise EventError("Допустимый размер запроса от 1 байта до 1 МиБ")
            event = json.loads(self.rfile.read(length))
            if not isinstance(event, dict):
                raise EventError("Ожидается объект JSON")
            event.setdefault("event_id", str(uuid4()))
            event.setdefault("timestamp", utc_now())
            event.setdefault("warehouse_id", "WH-1")
            warehouse = identifier(event, "warehouse_id")
            value = self.server.codec.encode(event, version)
            ack = publish(self.server.producer, TOPIC, warehouse, value, partition_for(warehouse))
            self.reply(202, {"event_id": event["event_id"], "schema_version": version, **ack})
        except (ValueError, TypeError) as exc:
            self.reply(400, {"error": str(exc)})
        except Exception as exc:
            logging.exception("WMS не получил подтверждение")
            self.reply(503, {"error": str(exc)})


if __name__ == "__main__":
    server = ThreadingHTTPServer(("0.0.0.0", 8080), Handler)
    server.codec = Codec()
    server.producer = writer()
    server.serve_forever()
