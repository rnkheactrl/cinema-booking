import asyncio
import collections
import multiprocessing as mp
import os
import random
import sys
import time
import uuid

import aiohttp
import uvloop

API = os.environ.get("API", "http://localhost:9000")
TOTAL = int(sys.argv[1]) if len(sys.argv) > 1 else 6000
PARALLEL = int(sys.argv[2]) if len(sys.argv) > 2 else 80
PROCESSES = 4


async def customers(total: int, parallel: int):
    codes, writes, reads = collections.Counter(), [], []
    queue = iter(range(total))
    async with aiohttp.ClientSession(API, connector=aiohttp.TCPConnector(limit=parallel)) as c:
        async def customer():
            for _ in queue:
                show = random.randint(9, 16)
                t = time.perf_counter()
                if random.random() < 0.7:
                    async with c.get(f"/api/booking/showtimes/{show}/seats") as r:
                        await r.read()
                    reads.append(time.perf_counter() - t)
                    codes[f"GET  {r.status}"] += 1
                else:
                    row, num = chr(65 + random.randrange(20)), random.randint(1, 24)
                    async with c.post("/api/booking/bookings", json={
                            "customer_name": "Load", "customer_email": f"load{uuid.uuid4().hex[:8]}@test.kz",
                            "showtime_id": show, "seats": [f"{row}{num}", f"{row}{num + 1}"]}) as r:
                        await r.read()
                    writes.append(time.perf_counter() - t)
                    codes[f"POST {r.status}"] += 1
        await asyncio.gather(*[customer() for _ in range(parallel)])
    return codes, writes, reads


def worker(args):
    return uvloop.run(customers(*args))


def pct(values, p):
    return sorted(values)[min(len(values) - 1, int(len(values) * p))] * 1000


async def wait_payments():
    start = time.perf_counter()
    async with aiohttp.ClientSession(API) as c:
        while True:
            async with c.get("/api/booking/cluster") as r:
                pending = sum(s.get("bookings", {}).get("PENDING", 0) for s in (await r.json())["shards"])
            if not pending:
                break
            print(f"  PENDING: {pending}")
            await asyncio.sleep(1)
        print(f"all bookings are paid {time.perf_counter() - start:.1f} s after the last request")
        await asyncio.sleep(1)
        async with c.get("/api/analytics/latency") as r:
            print("PENDING time of confirmed bookings, last hour:", await r.json())


if __name__ == "__main__":
    started = time.perf_counter()
    with mp.Pool(PROCESSES) as pool:
        results = pool.map(worker, [(TOTAL // PROCESSES, PARALLEL // PROCESSES)] * PROCESSES)
    spent = time.perf_counter() - started
    codes = sum((r[0] for r in results), collections.Counter())
    print(f"{TOTAL} requests, {PARALLEL} parallel clients, {spent:.1f} s -> {TOTAL / spent:.0f} requests/s")
    print("answers:", dict(sorted(codes.items())), " (409 = the seat is already taken, this is a correct answer)")
    for name, v in (("read  (replica)", sum((r[2] for r in results), [])), ("write (primary)", sum((r[1] for r in results), []))):
        print(f"{name}: p50 {pct(v, .5):.0f} ms, p95 {pct(v, .95):.0f} ms, p99 {pct(v, .99):.0f} ms")
    asyncio.run(wait_payments())
