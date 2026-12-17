import json
import uuid
from datetime import datetime, timezone

import pytest

from common.codec import BadMessage, decode, encode
from common.sharding import BUCKETS, bucket_map, bucket_of, shard_of, showtime_of

BOOKING = {"booking_id": "3-abc", "customer_name": "Aruzhan", "customer_email": "a@x.kz", "showtime_id": 3,
           "movie_title": "Dune: Part Two", "hall": "IMAX", "starts_at": datetime(2027, 1, 5, 15, tzinfo=timezone.utc),
           "seats": ["C5", "C6"], "amount": 8000}


def test_roundtrip():
    event_type, e = decode(encode("BookingCreated", {**BOOKING, "channel": "mobile"}))
    assert event_type == "BookingCreated" and e["seats"] == ["C5", "C6"] and e["channel"] == "mobile"
    assert isinstance(e["event_id"], uuid.UUID) and e["starts_at"] == BOOKING["starts_at"]


def test_new_consumer_reads_old_message():
    _, e = decode(encode("BookingCreated", BOOKING, schema_id=1), reader_id=7)
    assert e["channel"] == "web"


def test_old_consumer_reads_new_message():
    _, e = decode(encode("BookingCreated", {**BOOKING, "channel": "mobile"}, schema_id=7), reader_id=1)
    assert "channel" not in e and e["amount"] == 8000


def test_avro_is_smaller_than_json():
    raw = encode("BookingCreated", BOOKING)
    as_json = json.dumps({"event_id": str(uuid.uuid4()), "occurred_at": datetime.now(timezone.utc), **BOOKING}, default=str)
    assert len(raw) < len(as_json) / 2


@pytest.mark.parametrize("raw", [b"", b"hello", b"\x00\x00\x00\x00\x63abc", encode("BookingCreated", BOOKING)[:20]])
def test_bad_bytes(raw):
    with pytest.raises(BadMessage):
        decode(raw)


def test_routing():
    assert showtime_of("12-9f2c41d07aab") == 12
    assert all(shard_of(i) == bucket_map(2)[bucket_of(i)] for i in range(1000))
    share = sum(shard_of(i) for i in range(10000)) / 10000
    assert 0.45 < share < 0.55


def test_adding_a_shard_moves_only_its_part():
    old = bucket_map(2)
    new = list(old)
    for b in range(0, BUCKETS, 3):
        new[b] = 2
    ids = range(10000)
    moved = sum(old[bucket_of(i)] != new[bucket_of(i)] for i in ids) / 10000
    naive = sum(bucket_of(i) % 2 != i % 3 for i in ids) / 10000
    assert moved < 0.40 < naive
