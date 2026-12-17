import asyncio
import os
import random
import time
import uuid

import httpx
import pytest

API = os.environ.get("API", "http://localhost:9000")


@pytest.fixture
def api():
    with httpx.Client(base_url=API, timeout=20) as c:
        yield c


def email():
    return f"t{uuid.uuid4().hex[:10]}@test.kz"


def free_seats(api, show, n):
    seats = [s["seat_code"] for s in api.get(f"/api/booking/showtimes/{show}/seats").json() if s["status"] == "AVAILABLE"]
    return random.sample(seats, n)


def book(api, show, seats, mail, key=None, **extra):
    return api.post("/api/booking/bookings", headers={"Idempotency-Key": key or str(uuid.uuid4())},
                    json={"customer_name": "Test", "customer_email": mail, "showtime_id": show, "seats": seats, **extra})


def wait(fn, seconds=15):
    end = time.time() + seconds
    while time.time() < end:
        if fn():
            return True
        time.sleep(0.1)
    return False


def status(api, b):
    return api.get(f"/api/booking/bookings/{b['booking_id']}", headers={"X-Read-Token": b["read_token"]}).json()["status"]


@pytest.mark.parametrize("show", [9, 10])
def test_paid_booking_then_cancel_and_refund(api, show):
    mail = email()
    r = book(api, show, free_seats(api, show, 2), mail)
    assert r.status_code == 202 and r.json()["status"] == "PENDING"
    b = r.json()
    assert wait(lambda: status(api, b) == "CONFIRMED")
    assert wait(lambda: api.get(f"/api/ticket/tickets/{b['booking_id']}").status_code == 200)
    ticket = api.get(f"/api/ticket/tickets/{b['booking_id']}").json()
    assert len(ticket["seats"]) == 2 and api.get(f"/api/ticket/scan/{ticket['seats'][0]['qr']}").status_code == 200
    assert api.get(f"/api/payment/accounts/{mail}").json()["balance"] == 18000

    assert api.post(f"/api/booking/bookings/{b['booking_id']}/cancel").status_code == 200
    assert wait(lambda: api.get(f"/api/payment/accounts/{mail}").json()["balance"] == 20000)
    assert wait(lambda: api.get(f"/api/ticket/tickets/{b['booking_id']}").json()["status"] == "REVOKED")
    assert api.get(f"/api/ticket/scan/{ticket['seats'][0]['qr']}").status_code == 404


def test_no_money_releases_seats(api):
    mail, show = email(), 3
    seats = free_seats(api, show, 6)
    b = book(api, show, seats, mail).json()
    assert wait(lambda: status(api, b) == "CANCELLED")
    assert wait(lambda: all(s["status"] == "AVAILABLE" for s in api.get(f"/api/booking/showtimes/{show}/seats").json()
                            if s["seat_code"] in seats))
    assert api.get(f"/api/payment/accounts/{mail}").json()["balance"] == 20000


def test_idempotency_key(api):
    mail, key, seats = email(), str(uuid.uuid4()), free_seats(api, 9, 1)
    first, second = book(api, 9, seats, mail, key).json(), book(api, 9, seats, mail, key).json()
    assert first["booking_id"] == second["booking_id"] and second["repeated"]
    assert book(api, 9, free_seats(api, 9, 2), mail, key).status_code == 422


def test_all_or_nothing(api):
    a, b = free_seats(api, 9, 2)
    assert book(api, 9, [a], email()).status_code == 202
    assert book(api, 9, [a, b], email()).status_code == 409
    r = book(api, 9, [b], email())
    assert r.status_code == 202


def test_read_your_writes(api):
    for _ in range(20):
        b = book(api, 11, free_seats(api, 11, 1), email()).json()
        r = api.get(f"/api/booking/bookings/{b['booking_id']}", headers={"X-Read-Token": b["read_token"]})
        assert r.status_code == 200


def test_validation(api):
    assert book(api, 1, ["Z99"], email()).status_code == 400
    assert book(api, 999, ["A1"], email()).status_code == 404
    assert api.get("/api/booking/bookings/garbage").status_code == 404
    assert api.get("/api/booking/bookings/1-none").status_code == 404


async def _parallel(requests):
    async with httpx.AsyncClient(base_url=API, timeout=20) as c:
        return await asyncio.gather(*[c.post("/api/booking/bookings", json=j) for j in requests])


def test_race_for_one_seat(api):
    seat = free_seats(api, 12, 1)
    rs = asyncio.run(_parallel([{"customer_name": "R", "customer_email": email(), "showtime_id": 12, "seats": seat} for _ in range(40)]))
    assert sorted(r.status_code for r in rs) == [202] + [409] * 39


def test_race_for_customer_limit(api):
    mail, seats = email(), free_seats(api, 12, 12)
    rs = asyncio.run(_parallel([{"customer_name": "R", "customer_email": mail, "showtime_id": 12, "seats": seats[i:i + 3]}
                                for i in range(0, 12, 3)]))
    assert sorted(r.status_code for r in rs) == [202, 202, 400, 400]
