import hashlib

BUCKETS = 64


def bucket_of(showtime_id: int) -> int:
    return int.from_bytes(hashlib.md5(str(showtime_id).encode()).digest()[:4], "big") % BUCKETS


def bucket_map(shards: int) -> list[int]:
    return [b * shards // BUCKETS for b in range(BUCKETS)]


def shard_of(showtime_id: int, shards: int = 2) -> int:
    return bucket_map(shards)[bucket_of(showtime_id)]


def showtime_of(booking_id: str) -> int:
    return int(booking_id.split("-", 1)[0])
