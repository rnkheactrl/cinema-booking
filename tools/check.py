import asyncio
import os
import sys

import asyncpg
from pymongo import AsyncMongoClient

from common.db import Shards


async def snapshot():
    shards = Shards()
    await shards.open(os.environ["BOOKING_SHARDS"].split())
    pay, ana = await asyncpg.connect(os.environ["PAYMENT_DB"]), await asyncpg.connect(os.environ["ANALYTICS_DB"])
    mongo = AsyncMongoClient(os.environ["TICKET_DB"])
    bookings, bad_seats, waiting = {}, 0, 0
    for p in shards.write:
        bookings |= {r["id"]: r for r in await p.fetch("SELECT id, status, amount FROM bookings")}
        bad_seats += await p.fetchval(
            "SELECT count(*) FROM booking_seats bs JOIN bookings b ON b.id = bs.booking_id "
            "LEFT JOIN seats s ON s.booking_id = b.id AND s.seat_code = bs.seat_code "
            "WHERE s.status IS DISTINCT FROM CASE b.status WHEN 'CONFIRMED' THEN 'SOLD' WHEN 'PENDING' THEN 'HELD' END")
        waiting += await p.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL")
    payments = {r["booking_id"]: r for r in await pay.fetch("SELECT booking_id, status, amount FROM payments")}
    waiting += await pay.fetchval("SELECT count(*) FROM outbox WHERE published_at IS NULL")
    tickets = {t["_id"]: t["status"] async for t in mongo.ticket_db.tickets.find({}, {"status": 1})}

    confirmed = {i for i, b in bookings.items() if b["status"] == "CONFIRMED"}
    completed = {i for i, p in payments.items() if p["status"] == "COMPLETED"}
    active = {i for i, s in tickets.items() if s == "ACTIVE"}
    revenue = sum(bookings[i]["amount"] for i in confirmed)
    cinema = await pay.fetchval("SELECT coalesce(sum(amount),0) FROM ledger WHERE account='CINEMA'")
    result = {
        "no PENDING bookings, outbox is empty": not waiting and all(b["status"] != "PENDING" for b in bookings.values()),
        "each seat matches its booking": bad_seats == 0,
        "CONFIRMED bookings = COMPLETED payments": confirmed == completed,
        "CONFIRMED bookings = ACTIVE tickets": confirmed == active,
        "sum of the ledger is 0": await pay.fetchval("SELECT coalesce(sum(amount),0) FROM ledger") == 0,
        "wallet balance = its ledger entries": await pay.fetchval(
            "SELECT count(*) FROM accounts a WHERE balance <> (SELECT sum(amount) FROM ledger WHERE account = a.email)") == 0,
        "revenue: booking = payment = analytics": revenue == cinema == await ana.fetchval("SELECT coalesce(sum(revenue),0) FROM sales_by_movie"),
    }
    await pay.close(); await ana.close(); await mongo.close(); await shards.close()
    return result, len(bookings), len(confirmed), revenue


async def main():
    for _ in range(30):
        result, total, confirmed, revenue = await snapshot()
        if all(result.values()):
            break
        await asyncio.sleep(1)
    print(f"bookings: {total}, confirmed: {confirmed}, revenue: {revenue} KZT")
    for name, ok in result.items():
        print(f"  {'OK  ' if ok else 'FAIL'}  {name}")
    sys.exit(0 if all(result.values()) else 1)

asyncio.run(main())
