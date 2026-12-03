import io
import json
import struct
from functools import lru_cache
from urllib.request import Request, urlopen

from fastavro import parse_schema, schemaless_reader, schemaless_writer

from app.config import REGISTRY, SUBJECT, VERSIONS
from app.domain import EventError


def registry(path, method="GET", body=None):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/vnd.schemaregistry.v1+json"}
    req = Request(REGISTRY + path, data=data, headers=headers, method=method)
    with urlopen(req, timeout=5) as reply:
        return json.load(reply)


class Codec:
    @lru_cache(maxsize=8)
    def schema(self, version):
        definition = registry(f"/subjects/{SUBJECT}/versions/{version}")
        return definition["id"], parse_schema(json.loads(definition["schema"]))

    def encode(self, event, version):
        if version not in VERSIONS:
            raise EventError(f"Версия схемы {version} не поддерживается", "SCHEMA_ERROR")
        schema_id, writer = self.schema(version)
        unknown = event.keys() - {field["name"] for field in writer["fields"]}
        if unknown:
            raise EventError(f"Лишние поля для V{version}: {sorted(unknown)}", "SCHEMA_ERROR")
        data = io.BytesIO()
        data.write(struct.pack(">BI", 0, schema_id))
        try:
            schemaless_writer(data, writer, event)
        except (ValueError, TypeError, OverflowError) as exc:
            raise EventError(str(exc), "SCHEMA_ERROR") from exc
        return data.getvalue()

    def decode(self, value):
        if not value or len(value) < 5 or value[0] != 0:
            raise EventError("Нет заголовка Confluent Avro", "DECODE_ERROR")
        schema_id = int.from_bytes(value[1:5], "big")
        for version in VERSIONS:
            known_id, writer = self.schema(version)
            if known_id != schema_id:
                continue
            body = io.BytesIO(value[5:])
            try:
                event = schemaless_reader(body, writer)
                if body.read(1):
                    raise ValueError("Лишние байты после записи Avro")
            except (EOFError, ValueError, TypeError, IndexError, OverflowError) as exc:
                raise EventError(f"Неверные данные Avro: {exc}", "DECODE_ERROR") from exc
            return event, version
        raise EventError(f"Неизвестная схема id={schema_id}", "UNKNOWN_SCHEMA")
