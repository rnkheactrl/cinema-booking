import asyncio
import json
import struct
import sys

from aiokafka import AIOKafkaConsumer

from common.codec import NAMES, BadMessage, decode
from common.kafka import BOOTSTRAP

TOPIC = sys.argv[1] if len(sys.argv) > 1 else "booking-events"
COUNT = int(sys.argv[2]) if len(sys.argv) > 2 else 3


async def main():
    c = AIOKafkaConsumer(TOPIC, bootstrap_servers=BOOTSTRAP)
    await c.start()
    parts = sorted(c.assignment())
    ends, begins = await c.end_offsets(parts), await c.beginning_offsets(parts)
    print("messages in partitions:", {p.partition: ends[p] - begins[p] for p in parts})
    for p in parts:
        c.seek(p, max(begins[p], ends[p] - COUNT))
    messages = []
    while any([await c.position(p) < ends[p] for p in parts]):
        for batch in (await c.getmany(timeout_ms=1000)).values():
            messages += batch
    await c.stop()
    for m in sorted(messages, key=lambda m: m.timestamp)[-COUNT:]:
        print(f"\npartition {m.partition}, offset {m.offset}, key {m.key.decode() if m.key else None}, headers {dict(m.headers)}")
        print("  bytes  :", m.value[:48].hex(" "), "...")
        try:
            event_type, e = decode(m.value)
        except BadMessage as err:
            print("  can not be decoded:", err)
            continue
        as_json = json.dumps(e, default=str, ensure_ascii=False)
        print(f"  schema : id {struct.unpack('>I', m.value[1:5])[0]} = {NAMES[struct.unpack('>I', m.value[1:5])[0]]}")
        print(f"  record : {event_type} {as_json}")
        print(f"  size   : Avro {len(m.value)} bytes, JSON {len(as_json.encode())} bytes")

asyncio.run(main())
