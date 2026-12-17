import asyncio
import os

import asyncpg

DSN = os.environ["BOOKING_SHARDS"].split()[0]


async def buy(name, isolation, lock, barrier):
    c = await asyncpg.connect(DSN, target_session_attrs="primary")
    try:
        async with c.transaction(isolation=isolation):
            if lock:
                await c.execute("SELECT pg_advisory_xact_lock(77)")
            have = await c.fetchval("SELECT coalesce(sum(seats),0) FROM iso_demo.orders WHERE customer='dana'")
            print(f"    {name}: sees {have} seats ->", "buys 4" if have + 4 <= 6 else "limit, refuses")
            if not lock:
                await barrier.wait()
            if have + 4 <= 6:
                await c.execute("INSERT INTO iso_demo.orders VALUES ('dana', 4)")
        print(f"    {name}: COMMIT")
    except asyncpg.SerializationError as e:
        print(f"    {name}: ROLLBACK, {e.sqlstate} {e} (the application repeats the transaction)")
    finally:
        await c.close()


async def main():
    c = await asyncpg.connect(DSN, target_session_attrs="primary")
    for title, isolation, lock in (("READ COMMITTED", "read_committed", False), ("SERIALIZABLE", "serializable", False),
                                   ("READ COMMITTED + advisory lock", "read_committed", True)):
        await c.execute("DROP SCHEMA IF EXISTS iso_demo CASCADE; CREATE SCHEMA iso_demo; "
                        "CREATE TABLE iso_demo.orders (customer TEXT, seats INT)")
        print(title)
        barrier = asyncio.Barrier(2)
        await asyncio.gather(buy("T1", isolation, lock, barrier), buy("T2", isolation, lock, barrier))
        total = await c.fetchval("SELECT sum(seats) FROM iso_demo.orders")
        print(f"    result: {total} seats,", "the rule is BROKEN" if total > 6 else "the rule holds", "\n")
    await c.execute("DROP SCHEMA iso_demo CASCADE")
    await c.close()

asyncio.run(main())
