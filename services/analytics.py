import asyncio
import os
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone

from fastapi import FastAPI

from common import log as L
from common.db import create_pool
from common.kafka import BOOKING_EVENTS, consume, create_producer

state = {}


async def on_booking_event(event_type: str, e: dict):
    async with state["pool"].acquire() as conn, conn.transaction():
        new = await conn.fetchval(
            "INSERT INTO events (event_id, occurred_at, event_type, booking_id, movie_title, seats, amount, channel) "
            "VALUES ($1,$2,$3,$4,$5,$6,$7,$8) ON CONFLICT DO NOTHING RETURNING event_id",
            e["event_id"], e["occurred_at"], event_type, e["booking_id"], e["movie_title"], len(e["seats"]), e["amount"],
            e.get("channel", "web"))
        if not new:
            return
        sold = money = bookings = cancelled = 0
        if event_type == "BookingConfirmed":
            sold, money, bookings = len(e["seats"]), e["amount"], 1
        elif event_type == "BookingCancelled":
            cancelled = 1
            if await conn.fetchval("SELECT 1 FROM events WHERE booking_id=$1 AND event_type='BookingConfirmed'", e["booking_id"]):
                sold, money, bookings = -len(e["seats"]), -e["amount"], -1
        if not (bookings or cancelled):
            return
        await conn.execute(
            "INSERT INTO sales_by_movie AS s VALUES ($1,$2,$3,$4,$5) ON CONFLICT (movie_title) DO UPDATE SET "
            "seats_sold = s.seats_sold + EXCLUDED.seats_sold, revenue = s.revenue + EXCLUDED.revenue, "
            "bookings = s.bookings + EXCLUDED.bookings, cancelled = s.cancelled + EXCLUDED.cancelled",
            e["movie_title"], sold, money, bookings, cancelled)


async def partitions():
    while True:
        try:
            today = datetime.now(timezone.utc).date()
            for d in (today, today + timedelta(days=1)):
                await state["pool"].execute("SELECT ensure_partition($1)", d)
        except Exception as e:
            L.err(f"partitions: {e!r}")
        await asyncio.sleep(3600)


@asynccontextmanager
async def lifespan(_: FastAPI):
    state["pool"] = pool = await create_pool(os.environ["ANALYTICS_DB"])
    today = datetime.now(timezone.utc).date()
    await pool.execute("SELECT ensure_partition($1)", today)
    producer = await create_producer()
    tasks = [asyncio.create_task(partitions()),
             asyncio.create_task(consume("analytics", [BOOKING_EVENTS], on_booking_event, producer))]
    yield
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await producer.stop()
    pool.terminate()


app = FastAPI(title="Analytics service", lifespan=lifespan, root_path="/api/analytics")


@app.get("/sales")
async def sales():
    return [dict(r) for r in await state["pool"].fetch("SELECT * FROM sales_by_movie ORDER BY revenue DESC")]


@app.get("/per-minute")
async def per_minute():
    return [dict(r) for r in await state["pool"].fetch(
        "SELECT date_trunc('minute', occurred_at) AS minute, count(*) FILTER (WHERE event_type='BookingCreated') AS created, "
        "count(*) FILTER (WHERE event_type='BookingConfirmed') AS confirmed, "
        "count(*) FILTER (WHERE event_type='BookingCancelled') AS cancelled "
        "FROM events WHERE occurred_at > now() - interval '1 hour' GROUP BY 1 ORDER BY 1 DESC")]


@app.get("/latency")
async def latency():
    return dict(await state["pool"].fetchrow(
        "SELECT count(*) AS bookings, "
        "round(percentile_cont(0.5)  WITHIN GROUP (ORDER BY ms)::numeric) AS p50_ms, "
        "round(percentile_cont(0.95) WITHIN GROUP (ORDER BY ms)::numeric) AS p95_ms, "
        "round(percentile_cont(0.99) WITHIN GROUP (ORDER BY ms)::numeric) AS p99_ms "
        "FROM (SELECT extract(epoch FROM f.occurred_at - c.occurred_at) * 1000 AS ms FROM events c "
        "      JOIN events f ON f.booking_id = c.booking_id AND f.event_type = 'BookingConfirmed' "
        "      WHERE c.event_type = 'BookingCreated' AND c.occurred_at > now() - interval '1 hour') t"))


@app.get("/health")
async def health():
    return {"status": "ok", "instance": L.SERVICE}
