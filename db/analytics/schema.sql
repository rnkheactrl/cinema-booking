CREATE TABLE events (
    event_id    UUID        NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    event_type  TEXT        NOT NULL,
    booking_id  TEXT        NOT NULL,
    movie_title TEXT        NOT NULL,
    seats       INT         NOT NULL,
    amount      INT         NOT NULL,
    channel     TEXT        NOT NULL DEFAULT 'web',
    PRIMARY KEY (event_id, occurred_at)
) PARTITION BY RANGE (occurred_at);
CREATE INDEX ix_events_booking ON events (booking_id, event_type);
CREATE TABLE events_default PARTITION OF events DEFAULT;

CREATE FUNCTION ensure_partition(d DATE) RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    EXECUTE format('CREATE TABLE IF NOT EXISTS %I PARTITION OF events FOR VALUES FROM (%L) TO (%L)',
                   'events_' || to_char(d, 'YYYYMMDD'), d::timestamp AT TIME ZONE 'UTC', (d + 1)::timestamp AT TIME ZONE 'UTC');
END $$;

CREATE TABLE sales_by_movie (
    movie_title TEXT PRIMARY KEY,
    seats_sold  BIGINT NOT NULL DEFAULT 0,
    revenue     BIGINT NOT NULL DEFAULT 0,
    bookings    BIGINT NOT NULL DEFAULT 0,
    cancelled   BIGINT NOT NULL DEFAULT 0
);
