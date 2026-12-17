CREATE TABLE accounts (
    email   TEXT PRIMARY KEY,
    balance BIGINT NOT NULL CHECK (balance >= 0)
);

CREATE TABLE payments (
    id             UUID PRIMARY KEY,
    booking_id     TEXT NOT NULL UNIQUE,
    email          TEXT NOT NULL REFERENCES accounts(email),
    amount         INT  NOT NULL CHECK (amount > 0),
    status         TEXT NOT NULL CHECK (status IN ('COMPLETED','FAILED','REFUNDED')),
    failure_reason TEXT,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_payments_email ON payments (email, created_at DESC);

CREATE TABLE ledger (
    id         BIGSERIAL PRIMARY KEY,
    payment_id UUID   REFERENCES payments(id),
    account    TEXT   NOT NULL,
    amount     BIGINT NOT NULL,
    kind       TEXT   NOT NULL CHECK (kind IN ('CHARGE','REFUND','TOPUP')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX ix_ledger_account ON ledger (account, id);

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
