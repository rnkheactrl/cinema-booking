import asyncio
import os
import uuid
from contextlib import asynccontextmanager

import asyncpg
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse, Response
from pydantic import BaseModel, Field

from common import log as L
from common import outbox
from common.db import CONFLICT, UNAVAILABLE, Shards
from common.kafka import BOOKING_EVENTS, PAYMENT_EVENTS, already_processed, consume, create_producer
from common.sharding import bucket_map, bucket_of, shard_of, showtime_of

HOLD_TTL = int(os.environ.get("HOLD_TTL_SEC", "60"))
MAX_SEATS_PER_CUSTOMER = 6
shards = Shards()


async def event_data(conn, booking_id: str) -> dict:
    r = await conn.fetchrow(
        "SELECT b.id AS booking_id, b.customer_name, b.customer_email, b.showtime_id, m.title AS movie_title, s.hall, "
        "       s.starts_at, b.amount, ARRAY(SELECT seat_code FROM booking_seats WHERE booking_id = b.id ORDER BY 1) AS seats "
        "FROM bookings b JOIN showtimes s ON s.id = b.showtime_id JOIN movies m ON m.id = s.movie_id WHERE b.id = $1",
        booking_id)
    return dict(r)


async def create_tx(conn, req: "BookingRequest", seats: list[str], idem_key: str) -> dict:
    async with conn.transaction():
        await conn.execute("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))",
                           f"{req.showtime_id}:{req.customer_email}")

        old = await conn.fetchrow("SELECT id, status, amount, showtime_id, customer_email FROM bookings "
                                  "WHERE idempotency_key = $1", idem_key)
        if old:
            old_seats = [r[0] for r in await conn.fetch("SELECT seat_code FROM booking_seats WHERE booking_id=$1 ORDER BY 1", old["id"])]
            if (old["showtime_id"], old["customer_email"], old_seats) != (req.showtime_id, req.customer_email, seats):
                raise HTTPException(422, "This Idempotency-Key was already used for a different request")
            return {"booking_id": old["id"], "status": old["status"], "amount": old["amount"], "repeated": True}

        show = await conn.fetchrow("SELECT m.title, s.hall, s.starts_at, s.price, s.starts_at > now() AS open "
                                   "FROM showtimes s JOIN movies m ON m.id = s.movie_id WHERE s.id=$1", req.showtime_id)
        if not show:
            raise HTTPException(404, f"Showtime {req.showtime_id} not found")
        if not show["open"]:
            raise HTTPException(400, "The showtime has already started")

        mine = await conn.fetchval(
            "SELECT count(*) FROM seats s JOIN bookings b ON b.id = s.booking_id "
            "WHERE s.showtime_id=$1 AND b.customer_email=$2", req.showtime_id, req.customer_email)
        if mine + len(seats) > MAX_SEATS_PER_CUSTOMER:
            raise HTTPException(400, f"Limit is {MAX_SEATS_PER_CUSTOMER} seats per customer, you already have {mine}")

        rows = await conn.fetch("SELECT seat_code, status FROM seats WHERE showtime_id=$1 AND seat_code = ANY($2) "
                                "ORDER BY seat_code FOR UPDATE", req.showtime_id, seats)
        if len(rows) != len(seats):
            raise HTTPException(400, "There is no such seat in this hall")
        taken = [r["seat_code"] for r in rows if r["status"] != "AVAILABLE"]
        if taken:
            raise HTTPException(409, f"Already taken: {', '.join(taken)}")

        booking_id = f"{req.showtime_id}-{uuid.uuid4().hex[:12]}"
        amount = show["price"] * len(seats)
        await conn.execute("INSERT INTO bookings (id, showtime_id, customer_name, customer_email, amount, idempotency_key) "
                           "VALUES ($1,$2,$3,$4,$5,$6)",
                           booking_id, req.showtime_id, req.customer_name, req.customer_email, amount, idem_key)
        await conn.execute("INSERT INTO booking_seats SELECT $1, unnest($2::text[])", booking_id, seats)
        await conn.execute("UPDATE seats SET status='HELD', booking_id=$1 WHERE showtime_id=$2 AND seat_code = ANY($3)",
                           booking_id, req.showtime_id, seats)
        await outbox.add(conn, BOOKING_EVENTS, "BookingCreated", booking_id,
                         {"booking_id": booking_id, "customer_name": req.customer_name, "customer_email": req.customer_email,
                          "showtime_id": req.showtime_id, "movie_title": show["title"], "hall": show["hall"],
                          "starts_at": show["starts_at"], "seats": seats, "amount": amount, "channel": req.channel})
    return {"booking_id": booking_id, "status": "PENDING", "amount": amount, "repeated": False}


async def cancel_tx(conn, booking_id: str, reason: str, only_status: tuple[str, ...]) -> bool:
    ok = await conn.fetchval("UPDATE bookings SET status='CANCELLED', cancel_reason=$2, updated_at=now() "
                             "WHERE id=$1 AND status = ANY($3) RETURNING id", booking_id, reason, list(only_status))
    if not ok:
        return False
    await conn.execute("SELECT 1 FROM seats WHERE showtime_id=$1 AND booking_id=$2 ORDER BY seat_code FOR UPDATE",
                       showtime_of(booking_id), booking_id)
    await conn.execute("UPDATE seats SET status='AVAILABLE', booking_id=NULL WHERE showtime_id=$1 AND booking_id=$2",
                       showtime_of(booking_id), booking_id)
    await outbox.add(conn, BOOKING_EVENTS, "BookingCancelled", booking_id,
                     {**await event_data(conn, booking_id), "reason": reason})
    return True


async def on_payment_event(event_type: str, e: dict):
    booking_id = e["booking_id"]
    async with shards.write[shard_of(showtime_of(booking_id), len(shards))].acquire() as conn, conn.transaction():
        if await already_processed(conn, e["event_id"]):
            return
        if event_type == "PaymentCompleted":
            ok = await conn.fetchval("UPDATE bookings SET status='CONFIRMED', updated_at=now() "
                                     "WHERE id=$1 AND status='PENDING' RETURNING id", booking_id)
            if ok:
                await conn.execute("UPDATE seats SET status='SOLD' WHERE showtime_id=$1 AND booking_id=$2",
                                   showtime_of(booking_id), booking_id)
                await outbox.add(conn, BOOKING_EVENTS, "BookingConfirmed", booking_id,
                                 {**await event_data(conn, booking_id), "payment_id": e["payment_id"]})
        elif event_type == "PaymentFailed":
            await cancel_tx(conn, booking_id, e["reason"], ("PENDING",))


async def expire_holds(pool: asyncpg.Pool, shard: int):
    while True:
        try:
            async with pool.acquire() as conn, conn.transaction():
                rows = await conn.fetch(
                    "SELECT id FROM bookings WHERE status='PENDING' AND created_at < now() - make_interval(secs => $1) "
                    "ORDER BY created_at LIMIT 50 FOR UPDATE SKIP LOCKED", float(HOLD_TTL))
                for r in rows:
                    await cancel_tx(conn, r["id"], f"No payment in {HOLD_TTL} seconds", ("PENDING",))
            if rows:
                L.db(f"shard {shard}: {len(rows)} unpaid holds expired")
        except asyncio.CancelledError:
            raise
        except Exception as e:
            L.err(f"expire_holds shard {shard}: {e!r}")
        await asyncio.sleep(2)


@asynccontextmanager
async def lifespan(_: FastAPI):
    await shards.open(os.environ["BOOKING_SHARDS"].split(), warm=8)
    producer = await create_producer()
    tasks = [asyncio.create_task(consume("booking", [PAYMENT_EVENTS], on_payment_event, producer))]
    for i, pool in enumerate(shards.write):
        tasks.append(asyncio.create_task(outbox.relay(pool, producer, f"shard {i}")))
        tasks.append(asyncio.create_task(expire_holds(pool, i)))
    yield
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await producer.stop()
    await shards.close()


app = FastAPI(title="Booking service", lifespan=lifespan, root_path="/api/booking")


async def unavailable(_: Request, e: Exception):
    L.err(f"503: {e!r}")
    return JSONResponse({"detail": "The shard is temporarily unavailable, repeat with the same Idempotency-Key"}, 503)

for _cls in UNAVAILABLE:
    app.add_exception_handler(_cls, unavailable)


class BookingRequest(BaseModel):
    customer_name: str = Field(min_length=1, max_length=100, examples=["Aruzhan"])
    customer_email: str = Field(pattern=r"^[^@\s]+@[^@\s]+\.[^@\s]+$", examples=["aruzhan@example.com"])
    showtime_id: int = Field(examples=[1])
    seats: list[str] = Field(min_length=1, max_length=MAX_SEATS_PER_CUSTOMER, examples=[["C5", "C6"]])
    channel: str = "web"


@app.post("/bookings", status_code=202)
async def create_booking(req: BookingRequest, idempotency_key: str | None = Header(default=None)):
    seats = sorted({s.strip().upper() for s in req.seats})
    req.customer_email = req.customer_email.lower()
    shard = shard_of(req.showtime_id, len(shards))
    key = idempotency_key or str(uuid.uuid4())
    for attempt in range(5):
        try:
            async with shards.write[shard].acquire() as conn:
                result = await create_tx(conn, req, seats, key)
                token = await conn.fetchval("SELECT pg_current_wal_insert_lsn()::text")
            return {**result, "shard": shard, "read_token": token}
        except asyncpg.UniqueViolationError:
            raise HTTPException(409, "This Idempotency-Key is already in use")
        except CONFLICT:
            await asyncio.sleep(0.02 * (attempt + 1))
    raise HTTPException(503, "Too much contention, try again")


@app.post("/bookings/{booking_id}/cancel")
async def cancel_booking(booking_id: str):
    async with shards.write[route(booking_id)].acquire() as conn, conn.transaction():
        if not await cancel_tx(conn, booking_id, "Cancelled by customer", ("PENDING", "CONFIRMED")):
            raise HTTPException(409, "No active booking with this id")
    return {"booking_id": booking_id, "status": "CANCELLED"}


def route(booking_id: str) -> int:
    try:
        return shard_of(showtime_of(booking_id), len(shards))
    except ValueError:
        raise HTTPException(404, "Booking not found")


BOOKING_SQL = ("SELECT b.id, b.showtime_id, b.customer_name, b.customer_email, b.amount, b.status, b.cancel_reason, b.created_at, "
               "ARRAY(SELECT seat_code FROM booking_seats WHERE booking_id=b.id ORDER BY 1) AS seats FROM bookings b ")


@app.get("/bookings/{booking_id}")
async def get_booking(booking_id: str, x_read_token: str | None = Header(default=None)):
    shard = route(booking_id)
    async with shards.read[shard].acquire() as conn:
        try:
            fresh = x_read_token is None or await conn.fetchval(
                "SELECT NOT pg_is_in_recovery() OR pg_last_wal_replay_lsn() >= $1::text::pg_lsn", x_read_token)
        except asyncpg.DataError:
            raise HTTPException(400, "Bad X-Read-Token")
        node = await conn.fetchval("SELECT current_setting('cluster_name')")
        row = await conn.fetchrow(BOOKING_SQL + "WHERE b.id=$1", booking_id) if fresh else None
    if not fresh:
        async with shards.write[shard].acquire() as conn:
            node = await conn.fetchval("SELECT current_setting('cluster_name')")
            row = await conn.fetchrow(BOOKING_SQL + "WHERE b.id=$1", booking_id)
    if not row:
        raise HTTPException(404, "Booking not found")
    return {**dict(row), "shard": shard, "read_from": node}


async def scatter(sql: str, *args) -> list[dict]:
    parts = await asyncio.gather(*[p.fetch(sql, *args) for p in shards.read])
    return [{**dict(r), "shard": i} for i, rows in enumerate(parts) for r in rows]


@app.get("/customers/{email}/bookings")
async def customer_bookings(email: str):
    rows = await scatter(BOOKING_SQL + "WHERE b.customer_email=$1 ORDER BY b.created_at DESC LIMIT 50", email.lower())
    return sorted(rows, key=lambda r: r["created_at"], reverse=True)[:50]


@app.get("/showtimes")
async def showtimes():
    rows = await scatter(
        "SELECT s.id, m.title, m.genre, m.duration_min, s.hall, s.starts_at, s.price, f.free, f.total "
        "FROM showtimes s JOIN movies m ON m.id = s.movie_id, "
        "LATERAL (SELECT count(*) FILTER (WHERE status='AVAILABLE') AS free, count(*) AS total FROM seats WHERE showtime_id = s.id) f")
    return sorted(rows, key=lambda r: r["id"])


@app.get("/showtimes/{showtime_id}/seats")
async def seat_map(showtime_id: int):
    body = await shards.read[shard_of(showtime_id, len(shards))].fetchval(
        "SELECT json_agg(s)::text FROM (SELECT row_label, seat_number, seat_code, status FROM seats "
        "WHERE showtime_id=$1 ORDER BY row_label, seat_number) s", showtime_id)
    if body is None:
        raise HTTPException(404, "Showtime not found")
    return Response(body, media_type="application/json")


@app.get("/cluster")
async def cluster():
    async def info(i):
        out = {"shard": i, "buckets": f"{bucket_map(len(shards)).index(i)}..{63 - bucket_map(len(shards))[::-1].index(i)}"}
        try:
            async with shards.write[i].acquire() as c:
                out["primary"] = await c.fetchval("SELECT current_setting('cluster_name')")
                out["replicas"] = [dict(r) for r in await c.fetch(
                    "SELECT application_name AS name, state, sync_state, "
                    "pg_wal_lsn_diff(pg_current_wal_lsn(), replay_lsn)::bigint AS lag_bytes "
                    "FROM pg_stat_replication WHERE application_name <> 'pg_basebackup'")]
                out["outbox_waiting"] = await c.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL")
                out["bookings"] = {r[0]: r[1] for r in await c.fetch("SELECT status, count(*) FROM bookings GROUP BY 1")}
                out["showtimes"] = [{"id": r[0], "bucket": bucket_of(r[0])} for r in await c.fetch("SELECT id FROM showtimes ORDER BY 1")]
        except UNAVAILABLE as e:
            out["primary"], out["error"] = None, repr(e)
        return out
    return {"instance": L.SERVICE, "shards": await asyncio.gather(*[info(i) for i in range(len(shards))])}


@app.get("/health")
async def health():
    return {"status": "ok", "instance": L.SERVICE}
