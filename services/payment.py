import asyncio
import os
import uuid
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException
from pydantic import BaseModel, Field

from common import log as L
from common import outbox
from common.db import create_pool
from common.kafka import BOOKING_EVENTS, PAYMENT_EVENTS, already_processed, consume, create_producer

BANK_DELAY = int(os.environ.get("BANK_DELAY_MS", "40")) / 1000
START_BALANCE = 20000
state = {}


async def open_account(conn, email: str):
    if await conn.fetchval("INSERT INTO accounts VALUES ($1,$2) ON CONFLICT DO NOTHING RETURNING email", email, START_BALANCE):
        await ledger(conn, None, "TOPUP", "BANK", email, START_BALANCE)


async def ledger(conn, payment_id, kind: str, source: str, target: str, amount: int):
    await conn.executemany("INSERT INTO ledger (payment_id, kind, account, amount) VALUES ($1,$2,$3,$4)",
                           [(payment_id, kind, source, -amount), (payment_id, kind, target, amount)])


async def on_booking_event(event_type: str, e: dict):
    if event_type == "BookingCreated":
        await charge(e)
    elif event_type == "BookingCancelled":
        await refund(e)


async def charge(e: dict):
    await asyncio.sleep(BANK_DELAY)
    async with state["pool"].acquire() as conn, conn.transaction():
        if await already_processed(conn, e["event_id"]):
            return
        email, amount, payment_id = e["customer_email"], e["amount"], uuid.uuid4()
        await open_account(conn, email)
        paid = await conn.fetchval("UPDATE accounts SET balance = balance - $2 WHERE email=$1 AND balance >= $2 RETURNING email",
                                   email, amount)
        status, reason = ("COMPLETED", None) if paid else ("FAILED", "Not enough money in the wallet")
        await conn.execute("INSERT INTO payments (id, booking_id, email, amount, status, failure_reason) VALUES ($1,$2,$3,$4,$5,$6)",
                           payment_id, e["booking_id"], email, amount, status, reason)
        data = {"booking_id": e["booking_id"], "payment_id": payment_id, "amount": amount}
        if paid:
            await ledger(conn, payment_id, "CHARGE", email, "CINEMA", amount)
            await outbox.add(conn, PAYMENT_EVENTS, "PaymentCompleted", e["booking_id"], data)
        else:
            await outbox.add(conn, PAYMENT_EVENTS, "PaymentFailed", e["booking_id"], {**data, "reason": reason})


async def refund(e: dict):
    async with state["pool"].acquire() as conn, conn.transaction():
        if await already_processed(conn, e["event_id"]):
            return
        p = await conn.fetchrow("UPDATE payments SET status='REFUNDED', updated_at=now() "
                                "WHERE booking_id=$1 AND status='COMPLETED' RETURNING id, email, amount", e["booking_id"])
        if not p:
            return
        await conn.execute("UPDATE accounts SET balance = balance + $2 WHERE email=$1", p["email"], p["amount"])
        await ledger(conn, p["id"], "REFUND", "CINEMA", p["email"], p["amount"])
        await outbox.add(conn, PAYMENT_EVENTS, "PaymentRefunded", e["booking_id"],
                         {"booking_id": e["booking_id"], "payment_id": p["id"], "amount": p["amount"]})


@asynccontextmanager
async def lifespan(_: FastAPI):
    state["pool"] = pool = await create_pool(os.environ["PAYMENT_DB"], max_size=12)
    producer = await create_producer()
    tasks = [asyncio.create_task(consume("payment", [BOOKING_EVENTS], on_booking_event, producer)),
             asyncio.create_task(outbox.relay(pool, producer, "payment_db"))]
    yield
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
    await producer.stop()
    pool.terminate()


app = FastAPI(title="Payment service", lifespan=lifespan, root_path="/api/payment")


class TopUp(BaseModel):
    amount: int = Field(gt=0, le=1_000_000, examples=[10000])


@app.post("/accounts/{email}/topup")
async def topup(email: str, req: TopUp):
    email = email.lower()
    async with state["pool"].acquire() as conn, conn.transaction():
        await open_account(conn, email)
        balance = await conn.fetchval("UPDATE accounts SET balance = balance + $2 WHERE email=$1 RETURNING balance", email, req.amount)
        await ledger(conn, None, "TOPUP", "BANK", email, req.amount)
    return {"email": email, "balance": balance}


@app.get("/accounts/{email}")
async def account(email: str):
    async with state["pool"].acquire() as conn, conn.transaction(isolation="repeatable_read", readonly=True):
        balance = await conn.fetchval("SELECT balance FROM accounts WHERE email=$1", email.lower())
        if balance is None:
            raise HTTPException(404, "No wallet yet, it is created by the first booking or top-up")
        rows = await conn.fetch("SELECT id, kind, amount, payment_id, created_at FROM ledger WHERE account=$1 ORDER BY id DESC LIMIT 20",
                                email.lower())
    return {"email": email.lower(), "balance": balance, "ledger": [dict(r) for r in rows]}


@app.get("/health")
async def health():
    return {"status": "ok", "instance": L.SERVICE}
