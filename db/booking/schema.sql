CREATE TABLE movies (
    id           INT  PRIMARY KEY,
    title        TEXT NOT NULL,
    genre        TEXT NOT NULL,
    duration_min INT  NOT NULL CHECK (duration_min > 0)
);

CREATE TABLE showtimes (
    id        INT  PRIMARY KEY,
    movie_id  INT  NOT NULL REFERENCES movies(id),
    hall      TEXT NOT NULL,
    starts_at TIMESTAMPTZ NOT NULL,
    price     INT  NOT NULL CHECK (price > 0)
);

CREATE TABLE bookings (
    id              TEXT PRIMARY KEY,
    showtime_id     INT  NOT NULL REFERENCES showtimes(id),
    customer_name   TEXT NOT NULL,
    customer_email  TEXT NOT NULL,
    amount          INT  NOT NULL CHECK (amount > 0),
    status          TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','CONFIRMED','CANCELLED')),
    cancel_reason   TEXT,
    idempotency_key TEXT NOT NULL UNIQUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_bookings_customer ON bookings (customer_email, created_at DESC);
CREATE INDEX ix_bookings_pending ON bookings (created_at) WHERE status = 'PENDING';

CREATE TABLE booking_seats (
    booking_id TEXT NOT NULL REFERENCES bookings(id),
    seat_code  TEXT NOT NULL,
    PRIMARY KEY (booking_id, seat_code)
);

CREATE TABLE seats (
    showtime_id INT  NOT NULL REFERENCES showtimes(id),
    seat_code   TEXT NOT NULL,
    row_label   TEXT NOT NULL,
    seat_number INT  NOT NULL,
    status      TEXT NOT NULL DEFAULT 'AVAILABLE' CHECK (status IN ('AVAILABLE','HELD','SOLD')),
    booking_id  TEXT REFERENCES bookings(id),
    PRIMARY KEY (showtime_id, seat_code),
    CHECK ((status = 'AVAILABLE') = (booking_id IS NULL))
);

CREATE TABLE outbox (
    id           BIGSERIAL PRIMARY KEY,
    topic        TEXT  NOT NULL,
    key          TEXT  NOT NULL,
    event_type   TEXT  NOT NULL,
    payload      BYTEA NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);
CREATE INDEX ix_outbox_unpublished ON outbox (id) WHERE published_at IS NULL;

CREATE TABLE processed_events (
    event_id     UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
