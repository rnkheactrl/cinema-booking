# Cinema booking

This is our final project for the Data-Intensive Applications course. It is a system for booking cinema tickets. We picked this topic because ticket sales are a good example of high load: when tickets for a popular movie go on sale, a lot of people open the same hall and click on the same seats at the same time. A seat must never be sold twice, and money must never get lost.

## Team

**Kharasova Nargiz**
- Booking service: booking seats in one transaction, `Idempotency-Key`, hold expiry (`services/booking.py`)
- Shards and PostgreSQL replication, switching to a replica (`common/sharding.py`, `common/db.py`, `infra/postgres/`)
- Kafka: outbox, consumers, retries and the dead-letter topic (`common/kafka.py`, `common/outbox.py`, `docker-compose.yml`)
- Demo script, architecture diagram, README (`demo.ps1`, `docs/`)

**Evelina Tsoi**
- Payment service: wallets and the double-entry ledger (`services/payment.py`, `db/payment/`)
- Ticket service on MongoDB: tickets and QR codes (`services/ticket.py`, `db/ticket/`)
- Analytics: the events table split by day (`services/analytics.py`, `db/analytics/`)
- Avro event schemas and the codec (`schemas/`, `common/codec.py`)
- Web page (`web/index.html`)

**Together**
- Tests and tools: end-to-end tests, load test, write skew demo, database consistency check (`tests/`, `tools/`)

![Architecture](docs/architecture.png)

## How to run it

You need Docker Desktop and about 2 GB of free memory.

```powershell
docker compose up -d --build
```

The first start downloads the images and takes a few minutes. After that it starts in about a minute. Then open http://localhost:9000 in the browser.

To run the demo (12 steps, press Enter to go to the next one):

```powershell
powershell -ExecutionPolicy Bypass -File .\demo.ps1
```

You can also run only one step, for example `-Step 9`.

To run the tests:

```powershell
docker compose run --rm tools pytest -q
```

To stop everything and delete all data:

```powershell
docker compose down -v
```

## What is inside

There are 4 services. They don't call each other over HTTP, they only send events through Kafka. Each service has its own database and no other service touches it.

| Service | What it does | Database | Reads | Writes |
|---|---|---|---|---|
| booking (2 instances) | showtimes, seats, bookings | PostgreSQL, 2 shards, each has a primary and a replica | payment-events | booking-events |
| payment | wallets, charges, refunds | PostgreSQL | booking-events | payment-events |
| ticket | e-tickets, QR check at the entrance | MongoDB | booking-events | |
| analytics | sales stats, delays | PostgreSQL, table split by day | booking-events | |
| gateway | web page, load balancing | | | |

Kafka runs on 3 brokers in KRaft mode. Every topic has 6 partitions and 3 copies of the data.

## How a booking works

1. The user picks seats and clicks "Book". Booking does everything in one transaction: it locks the seats, creates a booking with status PENDING and saves an event into the outbox table. The user gets an answer (202) right away.
2. The event goes from the outbox to Kafka. Payment reads it and tries to take the money from the wallet.
3. Payment sends back PaymentCompleted or PaymentFailed.
4. Booking changes the status to CONFIRMED. If the payment failed, it cancels the booking and frees the seats.
5. Ticket creates the e-ticket and analytics updates the sales numbers.

If nobody pays in 60 seconds, the booking expires and the seats become free again. If the money was taken after that, payment returns it.

## Why these technologies

| Choice | Why |
|---|---|
| Kafka, not RabbitMQ | Kafka keeps events in a log after they are read, so they can be read again: the analytics database can be deleted and rebuilt from the topic (demo step 10). Every service reads the same topic with its own consumer group, so adding a new subscriber does not change the producer. The message key is `booking_id`, so all events of one booking go to one partition and stay in order. With 3 brokers, `acks=all` and `min.insync.replicas=2` an event is not lost when one broker dies. KRaft uses Raft for the controller, so no ZooKeeper is needed. |
| PostgreSQL for bookings and payments | A booking needs a real transaction: lock the seats, check the limit, write the booking and the outbox event, all or nothing. PostgreSQL has row locks (`SELECT ... FOR UPDATE`), CHECK and UNIQUE constraints and built-in streaming replication. Payments keep a double-entry ledger, and both lines of an entry must be written in one transaction. |
| MongoDB for tickets | A ticket is always read as one whole thing: customer, show and seats with QR codes. It is written once from an event and never joined with other data, so one document per ticket fits well. The `$jsonSchema` validator still checks its structure, and a unique multikey index on `seats.qr` finds a ticket by its QR code at the entrance. |
| Separate PostgreSQL for analytics | Reports should not slow down bookings. The events table is split by day, so a query for the last hour reads only the newest partitions, and an old day can be removed by dropping its partition. |
| Avro, not JSON | Avro messages are more than 2 times smaller than the same JSON (`tools/peek.py` prints both sizes). A field with a default value (`channel` in `BookingCreated.v2`) can be added without breaking old consumers, and new code can still read old messages. The first bytes of each message hold the schema number, so the reader knows which schema it was written with. The schemas are kept in `schemas/registry.json` instead of a separate Schema Registry server, to save memory. |
| Saga, not two-phase commit | Every service has its own database, so one transaction across all of them is not possible. With two-phase commit the seats would stay locked if the coordinator died in the middle. A saga runs each step as a local transaction and undoes it with a compensation: a failed payment cancels the booking, and a cancelled booking returns the money. |
| Transactional outbox | The database and Kafka are two different systems. If a service wrote to one and died before writing to the other, the data and the events would not match. The event is saved in the same transaction as the data, and a relay sends it to Kafka later. |
| Shards by `showtime_id` | All seats of one showtime are on one shard, so a booking is always a local transaction on one database. Ids go into 64 buckets and the buckets are mapped to shards, so a new shard takes over only some buckets instead of moving almost all the data. |
| Asynchronous replication | Writes do not wait for the replica, so booking stays fast, and seat maps are read from the replicas. The cost: if a primary dies, its last changes may be lost. The read token (WAL position) makes sure a customer always sees their own booking. |
| FastAPI with asyncpg | The services spend most of their time waiting for the network and the databases. Async code lets one process serve many requests at the same time. |
| nginx with `least_conn` | Booking runs as 2 instances that keep no state inside, so any instance can take any request. |

## Course topics

| Topic | Where we used it |
|---|---|
| Foundations | load balancing, load test in `tools/loadtest.py`, the system keeps working when parts fail |
| Data Models & Query Languages | relational model and SQL for bookings, documents and aggregation in MongoDB for tickets, see `db/` |
| Storage & Retrieval | composite, partial and multikey indexes, a separate database for analytics |
| Encoding & Data Formats | events in Avro with schema versions, see `schemas/` and `common/codec.py` |
| Replication | PostgreSQL streaming replication, reads from replicas, failover; 3 copies in Kafka |
| Partitioning | shards by `showtime_id` through 64 buckets, Kafka partitions, analytics table split by day |
| Transactions | `create_tx` in `services/booking.py`, write skew demo in `tools/isolation_demo.py` |
| Distributed Systems | timeouts, retries, idempotency, circuit breaker in `common/db.py` |
| Consistency & Consensus | read-your-writes with the WAL position (LSN), Raft in KRaft, one outbox leader through an advisory lock |
| Event-Driven Architecture | saga with compensations, transactional outbox, dead-letter topic, rebuilding analytics from the event log |

## API

Each service has Swagger: `http://localhost:9000/api/<booking|payment|ticket|analytics>/docs`

| Request | What it does |
|---|---|
| `POST /api/booking/bookings` | book seats; with the `Idempotency-Key` header a repeated request does not create a second booking |
| `GET /api/booking/bookings/{id}` | get a booking; with the `X-Read-Token` header you always see your own last change |
| `POST /api/booking/bookings/{id}/cancel` | cancel a booking, the money goes back |
| `GET /api/booking/showtimes/{id}/seats` | seat map, read from a replica |
| `GET /api/booking/cluster` | state of the shards |
| `POST /api/payment/accounts/{email}/topup` | top up the wallet; a new wallet gets 20 000 KZT |
| `GET /api/ticket/scan/{qr}` | check a ticket at the entrance |
| `GET /api/analytics/sales` | sales by movie |

## Extra tools

Load test:

```powershell
docker compose run --rm tools python -m tools.loadtest 6000 60
```

Check that all databases agree with each other:

```powershell
docker compose run --rm tools python -m tools.check
```

Kafka UI on http://localhost:9080 (needs about 400 MB more memory):

```powershell
docker compose --profile ui up -d kafka-ui
```

## What we tested

- 40 people book the same seat at the same moment: one gets it, 39 get 409.
- We killed one Kafka broker, one booking instance, a database primary and the payment service. After each failure all the databases still matched.
- After the primary of a shard died, writes worked again in 4-6 seconds. The switch to the replica is started by hand.
- On a laptop with an i5-1035G1 ( all 16 containers on the same machine) the system handles about 160-310 requests per second.

## What is not done

- There is no login, the customer's e-mail is just sent in the request.
- The switch to a replica is manual. In a real system we would use Patroni with etcd.
- Payment, ticket and analytics have one database each, without replicas.

## Folders

```
common/    Avro codec, sharding, database connections, outbox, Kafka consumer
services/  booking, payment, ticket, analytics
schemas/   event schemas and their numbers
db/        database schemas
infra/     nginx, PostgreSQL replication
tools/     catalog seed, load test, checks, topic viewer
tests/     unit and end-to-end tests
web/       web page
docs/      architecture diagram
```

The domain and some ideas come from an earlier lab (lab 6, `cinema-eda`), but the code and the architecture were redone for this project.
