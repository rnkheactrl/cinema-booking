import asyncio
import os
from typing import Awaitable, Callable

import asyncpg
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.errors import KafkaError
from pymongo.errors import ConnectionFailure

from common import log as L
from common.codec import BadMessage, decode
from common.db import CONFLICT, UNAVAILABLE

BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka-1:9092")
BOOKING_EVENTS, PAYMENT_EVENTS, DEAD_LETTER = "booking-events", "payment-events", "dead-letter"
MAX_ATTEMPTS = 3


async def _start(factory):
    while True:
        client = factory()
        try:
            await client.start()
            return client
        except Exception as e:
            L.log.info(f"waiting for Kafka: {e!r}")
            try:
                await client.stop()
            except Exception:
                pass
            await asyncio.sleep(2)


async def create_producer() -> AIOKafkaProducer:
    return await _start(lambda: AIOKafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        acks="all",
        enable_idempotence=True,
        linger_ms=5, compression_type="gzip"))


async def already_processed(conn: asyncpg.Connection, event_id) -> bool:
    return await conn.fetchval("INSERT INTO processed_events (event_id) VALUES ($1) ON CONFLICT DO NOTHING "
                               "RETURNING event_id", event_id) is None


Handler = Callable[[str, dict], Awaitable[None]]


async def consume(group: str, topics: list[str], handler: Handler, producer: AIOKafkaProducer):
    consumer = await _start(lambda: AIOKafkaConsumer(
        *topics, bootstrap_servers=BOOTSTRAP, group_id=group,
        enable_auto_commit=False, auto_offset_reset="earliest",
        session_timeout_ms=10000, heartbeat_interval_ms=3000, max_poll_interval_ms=300000))
    L.log.info(f"consumer group '{group}' reads {topics}")
    try:
        while True:
            try:
                batches = await consumer.getmany(timeout_ms=500, max_records=200)
                if not batches:
                    continue
                await asyncio.gather(*[_partition(tp, msgs, handler, producer) for tp, msgs in batches.items()])
                await consumer.commit({tp: msgs[-1].offset + 1 for tp, msgs in batches.items()})
            except KafkaError as e:
                L.err(f"kafka: {e!r}")
                await asyncio.sleep(1)
    finally:
        await consumer.stop()


async def _partition(tp: TopicPartition, msgs, handler: Handler, producer: AIOKafkaProducer):
    for m in msgs:
        attempt = 0
        while True:
            try:
                event_type, event = decode(m.value)
                if len(msgs) <= 5:
                    L.sub(f"<- {tp.topic:<14} {event_type:<16} key={event['booking_id']} p{tp.partition}@{m.offset}")
                await handler(event_type, event)
                break
            except (*UNAVAILABLE, ConnectionFailure) as e:
                L.err(f"database is unavailable: {e!r}, retry in 2 s")
                await asyncio.sleep(2)
            except CONFLICT:
                await asyncio.sleep(0.05)
            except Exception as e:
                attempt += 1
                if isinstance(e, BadMessage) or attempt >= MAX_ATTEMPTS:
                    L.err(f"{tp.topic} p{tp.partition}@{m.offset} -> {DEAD_LETTER}: {e!r}")
                    await producer.send_and_wait(DEAD_LETTER, key=m.key, value=m.value, headers=[
                        ("source", f"{tp.topic}/{tp.partition}/{m.offset}".encode()), ("error", repr(e)[:500].encode())])
                    break
                L.err(f"handler failed ({attempt}/{MAX_ATTEMPTS}): {e!r}")
                await asyncio.sleep(attempt)
