# Hotel Booking — Event-Driven Data-Intensive Application

A hotel booking system built from four Spring Boot microservices that talk to each other **only through Kafka events**.
A booking is processed as a **choreography saga**: the room is reserved, a payment is opened, the guest pays (or the card is declined), and the booking is confirmed or compensated.

**Stack:** Java 17, Spring Boot 4, Spring Data JPA / JDBC, PostgreSQL 16, Apache Kafka 3.9 (KRaft, 3 brokers), Docker Compose.

---

## 1. Architecture

```mermaid
flowchart LR
    UI["Browser UI<br/>(static page served by booking-service)"]

    subgraph BS["booking-service :8080"]
        BAPI["REST API"]
        BSAGA["Saga handler"]
        BREL["Outbox relay"]
    end
    subgraph RS["room-service :8082"]
        RH["Reservation handler"]
        RREL["Outbox relay"]
    end
    subgraph PS["payment-service :8081"]
        PAPI["REST API pay / fail"]
        PH["Payment handler"]
        PREL["Outbox relay"]
    end
    subgraph NS["notification-service :8083"]
        NH["Notification handler"]
    end

    subgraph KAFKA["Kafka cluster: 3 brokers, KRaft (Raft), RF=3, min.insync=2"]
        T1[("booking.events<br/>3 partitions")]
        T2[("room.events<br/>3 partitions")]
        T3[("payment.events<br/>3 partitions")]
        DLT[("*.DLT<br/>dead letters")]
    end

    BDB[("booking_db PRIMARY :5433<br/>bookings PARTITION BY RANGE(check_in)<br/>outbox_events, processed_events")]
    BDBR[("booking_db REPLICA :5437<br/>hot standby, read-only")]
    RDB[("room_db :5435<br/>rooms, room_reservations<br/>EXCLUDE no_double_booking")]
    PDB[("payment_db :5434<br/>payments")]
    NDB[("notification_db :5436")]

    UI -- "HTTP/JSON" --> BAPI
    UI -- "HTTP/JSON" --> PAPI
    BAPI -- "writes, read-your-writes" --> BDB
    BAPI -- "lists, stats, search" --> BDBR
    BDB -. "WAL streaming replication (async)" .-> BDBR
    BSAGA --> BDB
    BREL -- "poll outbox" --> BDB
    BREL -- "BookingCreated / Confirmed / Rejected / Cancelled" --> T1

    T1 --> RH
    RH --> RDB
    RREL -- "RoomReserved / ReservationFailed / Released" --> T2
    T2 --> PH
    T2 --> BSAGA
    PH --> PDB
    PAPI --> PDB
    PREL -- "PaymentCompleted / PaymentFailed" --> T3
    T3 --> BSAGA
    T1 --> NH
    NH --> NDB
    KAFKA -. "after 3 failed retries" .-> DLT
```

### Saga (happy path and compensations)

```mermaid
sequenceDiagram
    autonumber
    actor Guest
    participant B as booking-service
    participant K as Kafka
    participant R as room-service
    participant P as payment-service
    participant N as notification-service

    Guest->>B: POST /api/bookings
    B->>B: TX: INSERT booking (PENDING) + INSERT outbox(BookingCreated)
    B-->>Guest: 201 Created (PENDING)
    B->>K: relay publishes BookingCreated (key = bookingId)
    K->>R: BookingCreated
    alt free room exists
        R->>R: TX: lock free room (FOR UPDATE SKIP LOCKED) + INSERT reservation + outbox(RoomReserved)
        R->>K: RoomReserved
        K->>B: RoomReserved -> AWAITING_PAYMENT
        K->>P: RoomReserved -> payment PENDING
        Guest->>P: POST /api/payments/{id}/pay
        P->>P: TX: SELECT FOR UPDATE + COMPLETED + outbox(PaymentCompleted)
        P->>K: PaymentCompleted
        K->>B: -> CONFIRMED + outbox(BookingConfirmed)
    else no free room
        R->>K: RoomReservationFailed
        K->>B: -> REJECTED + outbox(BookingRejected)
    end
    opt card declined (POST /{id}/fail)
        P->>K: PaymentFailed
        K->>B: -> CANCELLED + outbox(BookingCancelled)
        K->>R: BookingCancelled -> reservation RELEASED (compensation)
    end
    K->>N: BookingConfirmed / Rejected / Cancelled -> notification
```

### Booking state machine

```
PENDING ──RoomReserved──────────> AWAITING_PAYMENT ──PaymentCompleted──> CONFIRMED
   │                                     │
   └──RoomReservationFailed──> REJECTED  └──PaymentFailed──> CANCELLED  (room released)
```

---

## 2. How to run

> If you started the old version before, stop it first (`docker compose down` in `booking-service/`), because container names are the same.

**Option A — infrastructure in Docker, services from IntelliJ (best for development)**

```bash
docker compose up -d          # 3 Kafka brokers, Kafka UI, 4 PostgreSQL + 1 replica, pgAdmin
# then run the 4 *Application classes from IntelliJ
```

**Option B — everything in Docker**

```bash
docker compose --profile apps up -d --build
```

| What | URL |
|---|---|
| UI | http://localhost:8080 |
| Kafka UI (topics, partitions, consumer groups, messages) | http://localhost:8090 |
| pgAdmin (admin@admin.com / admin123) | http://localhost:5050 |

Database schemas are in [`db/`](db/) and are applied automatically on the first start of each PostgreSQL container.
To start from a clean state: `docker compose down -v`.

---

## 3. How each required topic is implemented

| Topic | Where / how |
|---|---|
| **Foundations** | Microservices with database-per-service; async communication through Kafka; reliability (outbox, retries, DLT, replication), scalability (partitions + consumer groups, read replica), maintainability (each service owns its schema and topic, versioned event contracts). |
| **Data models & query languages** | Relational model in PostgreSQL with PK/FK/UNIQUE/CHECK constraints ([`db/`](db/)). SQL: JOIN + GROUP BY + `FILTER` + range overlap (`GET /api/rooms/availability`), aggregation (`GET /api/bookings/stats`), JPQL with locks (`PaymentRepository`), JSONB payload in outbox tables (queryable with `payload->>'eventType'`). |
| **Storage & retrieval** | B-tree indexes (status, guest name, room type), partial index on unpublished outbox rows, GiST index behind the EXCLUDE constraint, partition pruning (`GET /api/bookings/search?...&explain=true` shows the plan). |
| **Encoding & data formats** | Kafka messages are JSON text with a common envelope (`eventId`, `eventType`, `schemaVersion`, `occurredAt`, `source`, `bookingId`, `payload`). Keys are the bookingId as a string. Schema evolution: consumers ignore unknown fields, new fields are optional, `schemaVersion` marks breaking changes. REST uses JSON; PostgreSQL stores event payloads as binary JSONB. |
| **Replication** | PostgreSQL: asynchronous streaming replication `booking-db` → `booking-db-replica` (hot standby). Reads of lists/stats go to the replica, writes and read-your-writes go to the primary, automatic fallback to the primary when the replica is down (`ReadRouting`). Kafka: every partition has 3 replicas, `min.insync.replicas=2`, producers use `acks=all` + idempotence. |
| **Partitioning** | Kafka: 3 partitions per topic, key = bookingId → all events of one booking are ordered in one partition; 3 consumer threads per group. PostgreSQL: `bookings` is `PARTITION BY RANGE (check_in)` (2026, 2027-H1, 2027-H2, default). |
| **Transactions** | Local ACID transactions in every handler: state change + outbox insert + processed-event insert commit together. Pessimistic locking (`SELECT … FOR UPDATE` for payments, `FOR UPDATE SKIP LOCKED` for rooms), optimistic locking (`@Version` on bookings). Cross-service consistency with a **saga** and compensation (release room on cancellation) instead of 2PC. |
| **Consistency & consensus** | Strong consistency inside one database (constraints, EXCLUDE no-overlap). Eventual consistency between services and between primary and replica. Read-your-writes for `GET /api/bookings/{id}`. Kafka controllers use **Raft (KRaft)** — a quorum of 3 elects the controller and partition leaders; with 1 broker down the cluster still works. |
| **Event-driven architecture** | Choreography saga over 3 topics, transactional outbox, idempotent consumers, consumer groups, retries with back-off, dead letter topics. |
| **Failures** | Kafka down → events wait in the outbox. Service crash → offsets not committed, message re-read; outbox re-sends; duplicates removed by `processed_events`. Broker down → RF=3 + ISR=2 keeps writes going. Replica down → reads fall back to primary. Bad message → DLT. Race on the same room → DB constraint + retry. |

---

## 4. Demo scenarios

1. **Happy path:** book a STANDARD room → status `AWAITING_PAYMENT` → click *Оплатить* → `CONFIRMED`, notification appears.
2. **Rejected (no rooms):** there is only **one SUITE**. Book SUITE twice for the same dates → second one is `REJECTED`.
3. **Compensation:** book a room → click *Отказ карты* → booking `CANCELLED`, reservation `RELEASED`, the room is free again.
4. **Replication:** watch the *Репликация* panel: counts on primary and replica, lag in ms.
   `docker stop booking-db-replica` → the bookings table shows *primary-fallback*; `docker start booking-db-replica` → back to *replica*.
5. **Kafka broker failure:** `docker stop kafka-2` → keep booking, everything works (RF=3, ISR=2). Kafka UI shows new leaders. `docker start kafka-2`.
6. **Service down, nothing lost:** stop payment-service, create bookings, start it again → payments appear (consumer group continues from the committed offset).
7. **Kafka fully down:** `docker stop kafka-1 kafka-2 kafka-3`, create a booking → it is saved, event stays in `outbox_events` (`published_at IS NULL`); start Kafka → relay publishes it, the saga continues.
8. **Poison message → DLT:** in Kafka UI produce `hello` to `booking.events` → it goes to `booking.events.DLT`, consumers keep working.
9. **Partition pruning:** `http://localhost:8080/api/bookings/search?from=2027-01-01&to=2027-03-01&explain=true` → only `bookings_2027_h1` is scanned.
10. **Double-booking guard in SQL** (pgAdmin, room_db): insert two overlapping `RESERVED` rows for room 6 → `violates exclusion constraint "no_double_booking"`.

---

## 5. API

| Method | URL | Notes |
|---|---|---|
| POST | `/api/bookings` (8080) | `{guestName, roomType: STANDARD/DELUXE/SUITE, checkIn, checkOut}` |
| GET | `/api/bookings` | from replica, header `X-Data-Source` |
| GET | `/api/bookings/{id}` | from primary (read-your-writes) |
| GET | `/api/bookings/stats` | GROUP BY room type and status |
| GET | `/api/bookings/search?from=&to=&explain=` | range on partition key |
| GET | `/api/cluster/replication` | `pg_stat_replication` + replica state |
| GET | `/api/payments` (8081) | |
| POST | `/api/payments/{id}/pay`, `/api/payments/{id}/fail` | |
| GET | `/api/reservations`, `/api/rooms/availability?checkIn=&checkOut=` (8082) | |
| GET | `/api/notifications` (8083) | |

## 6. Event contracts (v1)

All events: `{"eventId": uuid, "eventType": str, "schemaVersion": 1, "occurredAt": iso, "source": str, "bookingId": long, "payload": {...}}`

| Topic | eventType | Payload |
|---|---|---|
| booking.events | BookingCreated | bookingId, guestName, roomType, checkIn, checkOut |
| booking.events | BookingConfirmed / BookingRejected / BookingCancelled | bookingId, guestName, status, roomType, roomNumber, totalAmount, checkIn, checkOut, reason |
| room.events | RoomReserved | bookingId, guestName, roomType, roomNumber, nights, totalAmount |
| room.events | RoomReservationFailed | bookingId, reason |
| room.events | RoomReleased | bookingId, roomNumber, reason |
| payment.events | PaymentCompleted | bookingId, paymentId, amount, roomNumber |
| payment.events | PaymentFailed | bookingId, paymentId, reason |

## 7. Key decisions

- **Kafka instead of RabbitMQ:** partitioned, replicated log; ordering per key; consumers can re-read; consumer groups scale horizontally.
- **PostgreSQL:** ACID transactions, rich constraints (EXCLUDE on date ranges), native partitioning and streaming replication.
- **Saga instead of 2PC:** services own separate databases; 2PC would block when a participant is down. A saga keeps every service available and uses compensations.
- **Outbox instead of "save then send":** sending to Kafka after commit can be lost on crash, sending before commit can publish an event for a rolled-back change.
- **JSON instead of Avro/Protobuf:** human-readable in Kafka UI and easy to debug; the price is bigger messages and no schema registry. With a schema registry, Avro would give enforced compatibility checks.
- **Async replication:** writes are fast and do not depend on the replica; the price is that the replica can be a few milliseconds behind, which is why single-booking reads go to the primary.

## 8. Project structure

```
docker-compose.yml          infrastructure + services
db/                         SQL schemas, replica bootstrap script
booking-service/            REST, saga owner, outbox, read/write splitting, UI (static/index.html)
room-service/room-service/  room inventory, no-double-booking, compensation
payment-service/payment-service/  payments with row locks
notification/notification/  guest notifications (consumer only)
docs/DEFENSE_RU.md          defense notes (Russian)
```

## Team
- Ongarbay Temirlan (GitHub: Tima-bot228)
-  Yeraly Zhunisbek (GitHub: yeralyzhunisbek)
