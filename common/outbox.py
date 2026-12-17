import asyncio

import asyncpg
from aiokafka import AIOKafkaProducer

from common import log as L
from common.codec import encode

RELAY_LOCK = 4242
CLEANUP_EVERY = 600


async def add(conn: asyncpg.Connection, topic: str, event_type: str, key: str, data: dict):
    assert conn.is_in_transaction(), "outbox.add must be called inside the business transaction"
    await conn.execute("INSERT INTO outbox (topic, key, event_type, payload) VALUES ($1,$2,$3,$4)",
                       topic, key, event_type, encode(event_type, data))


async def relay(pool: asyncpg.Pool, producer: AIOKafkaProducer, name: str):
    while True:
        try:
            async with pool.acquire() as conn:
                if not await conn.fetchval("SELECT pg_try_advisory_lock($1)", RELAY_LOCK):
                    await asyncio.sleep(1)
                    continue
                L.log.info(f"outbox relay of {name}: I am the leader")
                idle = 0
                while True:
                    rows = await conn.fetch("SELECT id, topic, key, event_type, payload FROM outbox "
                                            "WHERE published_at IS NULL ORDER BY id LIMIT 500")
                    if not rows:
                        idle += 1
                        if idle % CLEANUP_EVERY == 0:
                            await conn.execute("DELETE FROM outbox WHERE published_at < now() - interval '1 hour'")
                        await asyncio.sleep(0.1)
                        continue
                    futures = [await producer.send(r["topic"], key=r["key"].encode(), value=r["payload"],
                                                   headers=[("event_type", r["event_type"].encode())]) for r in rows]
                    await asyncio.gather(*futures)
                    await conn.execute("UPDATE outbox SET published_at = now() WHERE id = ANY($1)", [r["id"] for r in rows])
                    if len(rows) <= 5:
                        for r in rows:
                            L.pub(f"-> {r['topic']:<14} {r['event_type']:<16} key={r['key']} ({len(r['payload'])} bytes)")
                    else:
                        L.pub(f"-> {len(rows)} events from {name}")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            L.err(f"outbox relay of {name}: {e!r}, events stay in the table, retry in 2 s")
            await asyncio.sleep(2)
