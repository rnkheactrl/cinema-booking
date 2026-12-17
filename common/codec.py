import io
import json
import struct
import uuid
from datetime import datetime, timezone
from pathlib import Path

from fastavro import parse_schema, schemaless_reader, schemaless_writer

DIR = Path(__file__).resolve().parent.parent / "schemas"
NAMES: dict[int, str] = {int(i): n for i, n in json.loads((DIR / "registry.json").read_text()).items()}
SCHEMAS = {i: parse_schema(json.loads((DIR / f"{n}.avsc").read_text())) for i, n in NAMES.items()}
LATEST: dict[str, int] = {}
for _id, _name in NAMES.items():
    _type, _v = _name.split(".v")
    if _type not in LATEST or int(_v) > int(NAMES[LATEST[_type]].split(".v")[1]):
        LATEST[_type] = _id


class BadMessage(Exception):
    pass


def encode(event_type: str, data: dict, schema_id: int | None = None) -> bytes:
    schema_id = schema_id or LATEST[event_type]
    record = {"event_id": uuid.uuid4(), "occurred_at": datetime.now(timezone.utc), **data}
    out = io.BytesIO()
    out.write(struct.pack(">bI", 0, schema_id))
    schemaless_writer(out, SCHEMAS[schema_id], record)
    return out.getvalue()


def decode(raw: bytes, reader_id: int | None = None) -> tuple[str, dict]:
    try:
        magic, writer_id = struct.unpack(">bI", raw[:5])
        if magic != 0 or writer_id not in SCHEMAS:
            raise ValueError(f"magic={magic} schema_id={writer_id}")
        event_type = NAMES[writer_id].split(".v")[0]
        reader = SCHEMAS[reader_id or LATEST[event_type]]
        return event_type, schemaless_reader(io.BytesIO(raw[5:]), SCHEMAS[writer_id], reader)
    except Exception as e:
        raise BadMessage(repr(e)) from e
