import asyncio
import os
from datetime import datetime, timedelta, timezone

from common.db import Shards
from common.log import log
from common.sharding import bucket_of, shard_of

ALMATY = timezone(timedelta(hours=5))
MOVIES = [(1, "Interstellar", "Sci-Fi", 169), (2, "Dune: Part Two", "Sci-Fi", 166), (3, "Inside Out 2", "Animation", 96),
          (4, "Oppenheimer", "Drama", 180), (5, "The Matrix", "Sci-Fi", 136), (6, "Coco", "Animation", 105)]
SHOWTIMES = [(1, "Hall 1", 19, 2500, 8, 12), (1, "Hall 1", 22, 3000, 8, 12), (2, "IMAX", 20, 4000, 8, 12), (3, "Hall 2", 12, 1800, 8, 12),
             (3, "Hall 2", 15, 1800, 8, 12), (4, "IMAX", 18, 3500, 8, 12), (5, "Hall 1", 21, 2200, 8, 12), (6, "Hall 2", 11, 1700, 8, 12),
             (1, "Arena", 19, 1000, 20, 25), (2, "Arena", 21, 1000, 20, 25), (4, "Arena", 19, 1000, 20, 25), (5, "Arena", 21, 1000, 20, 25),
             (3, "Arena", 12, 1000, 20, 25), (6, "Arena", 14, 1000, 20, 25), (1, "Arena", 22, 1000, 20, 25), (2, "Arena", 18, 1000, 20, 25)]


async def main():
    shards = Shards()
    await shards.open(os.environ["BOOKING_SHARDS"].split())
    for pool in shards.write:
        await pool.executemany("INSERT INTO movies VALUES ($1,$2,$3,$4) ON CONFLICT DO NOTHING", MOVIES)
    today = datetime.now(ALMATY).replace(minute=0, second=0, microsecond=0)
    for sid, (movie, hall, hour, price, rows, width) in enumerate(SHOWTIMES, 1):
        shard = shard_of(sid, len(shards))
        async with shards.write[shard].acquire() as c, c.transaction():
            await c.execute("INSERT INTO showtimes VALUES ($1,$2,$3,$4,$5) ON CONFLICT (id) DO UPDATE SET starts_at = EXCLUDED.starts_at "
                            "WHERE showtimes.starts_at < now() + interval '1 day'",
                            sid, movie, hall, today.replace(hour=hour) + timedelta(days=2 + sid % 3), price)
            await c.execute("INSERT INTO seats (showtime_id, seat_code, row_label, seat_number) "
                            "SELECT $1, chr(64+r) || n, chr(64+r), n FROM generate_series(1,$2::int) r, generate_series(1,$3::int) n "
                            "ON CONFLICT DO NOTHING", sid, rows, width)
        log.info(f"showtime {sid:>2} -> bucket {bucket_of(sid):>2} -> shard {shard}")
    await shards.close()

asyncio.run(main())
