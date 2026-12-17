import asyncio
import hashlib
import os
from contextlib import asynccontextmanager
from datetime import datetime, timezone

from fastapi import FastAPI, HTTPException
from pymongo import AsyncMongoClient

from common import log as L
from common.kafka import BOOKING_EVENTS, consume, create_producer

state = {}


def qr(booking_id: str, seat: str) -> str:
    return hashlib.sha256(f"{booking_id}/{seat}".encode()).hexdigest()[:16].upper()


async def on_booking_event(event_type: str, e: dict):
    tickets = state["tickets"]
    if event_type == "BookingConfirmed":
        await tickets.update_one({"_id": e["booking_id"]}, {"$setOnInsert": {
            "status": "ACTIVE",
            "customer": {"name": e["customer_name"], "email": e["customer_email"]},
            "show": {"movie": e["movie_title"], "hall": e["hall"], "starts_at": e["starts_at"]},
            "seats": [{"code": s, "qr": qr(e["booking_id"], s)} for s in e["seats"]],
            "amount": e["amount"],
            "issued_at": datetime.now(timezone.utc),
        }}, upsert=True)
    elif event_type == "BookingCancelled":
        await tickets.update_one({"_id": e["booking_id"]}, {"$set": {"status": "REVOKED", "revoke_reason": e["reason"]}})


@asynccontextmanager
async def lifespan(_: FastAPI):
    client = AsyncMongoClient(os.environ["TICKET_DB"], serverSelectionTimeoutMS=3000)
    state["tickets"] = client.ticket_db.tickets
    producer = await create_producer()
    task = asyncio.create_task(consume("ticket", [BOOKING_EVENTS], on_booking_event, producer))
    yield
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)
    await producer.stop()
    await client.close()


app = FastAPI(title="Ticket service", lifespan=lifespan, root_path="/api/ticket")


@app.get("/tickets/{booking_id}")
async def ticket(booking_id: str):
    doc = await state["tickets"].find_one({"_id": booking_id})
    if not doc:
        raise HTTPException(404, "No ticket: the booking is not confirmed yet or was cancelled")
    return doc


@app.get("/customers/{email}/tickets")
async def customer_tickets(email: str):
    return await state["tickets"].find({"customer.email": email.lower()}).sort("issued_at", -1).limit(50).to_list()


@app.get("/scan/{code}")
async def scan(code: str):
    doc = await state["tickets"].find_one({"seats.qr": code.upper()}, {"status": 1, "show": 1, "seats.$": 1})
    if not doc or doc["status"] != "ACTIVE":
        raise HTTPException(404, "The ticket is not valid")
    return doc


@app.get("/top-customers")
async def top_customers():
    return await (await state["tickets"].aggregate([
        {"$match": {"status": "ACTIVE"}},
        {"$group": {"_id": "$customer.email", "tickets": {"$sum": {"$size": "$seats"}}, "spent": {"$sum": "$amount"}}},
        {"$sort": {"spent": -1}}, {"$limit": 10}])).to_list()


@app.get("/health")
async def health():
    return {"status": "ok", "instance": L.SERVICE}
