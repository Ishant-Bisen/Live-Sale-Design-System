# Live Ticket Sale — System Design

**Submission deadline: December 14, 7:00 PM**

## 1. Overview and requirements

Design a system for 7 million competing users and 10,000 tickets. Our approach is to evolve a simple database-backed application by identifying each bottleneck before adding infrastructure. The final design uses a distributed waiting room, horizontally scaled booking servers, preloaded Redis inventory buckets, atomic Lua reservations, PostgreSQL transactions and Kafka-driven payment and notifications.

| Category | Price | Tickets |
|---|---:|---:|
| Public | ₹250 | 5,000 |
| VIP | ₹1,000 | 3,000 |
| VVIP | ₹1,500 | 2,000 |
| Total | | 10,000 |

### Functional requirements

- Users can view categories and prices, enter a waiting room and request a ticket.
- Allocate one ticket per request; prevent overselling and duplicate requests.
- Initiate payment, confirm successful bookings and release inventory on definitive failure.
- Refund successful payments that cannot be fulfilled.
- Provide booking status, notifications and booking history.
- Recover incomplete operations after component failures.

### Non-functional requirements

| Requirement | Target |
|---|---|
| Demand | 7 million users |
| Allocation latency | Allocate 10,000 tickets within 3 seconds under healthy conditions and sufficient category demand |
| Consistency | Strong for durable ticket ownership; eventual for cache and notifications |
| Durability | No acknowledged allocation lost within configured database failure model |
| Availability | Redundant services; fail closed when ownership cannot be guaranteed |
| Fairness | Explicit queue policy, no advantage from repeated polling |
| Security | Authenticated requests, signed admission tokens, verified payment callbacks |

**Scope:** three seconds refers to durable ticket allocation, not external payment authentication or all seven million clients receiving responses. Reservations are temporary until payment succeeds. This is a design target, not a measured guarantee. Assume interchangeable tickets within a category and one ticket per request.

## 2. Capacity estimation

- Incoming demand: 7,000,000 / 3 = approximately 2.33 million requests/s if every user submits once during the window. Instantaneous peaks may be higher.
- Successful allocation rate: 10,000 / 3 = 3,334/s rounded up.
- Only 0.143% of users can receive an initial allocation.
- Admission batch: 10,000 users as an illustrative maximum, not a throughput guarantee.
- Assuming a measured 1,000 allocation attempts/s per instance, ten instances could handle 10,000 attempts/s before downstream constraints. This is illustrative, not benchmark data.
- At 10,000 transactions/s and 20 ms average transaction latency, Little's Law suggests 200 concurrent transactions. Bound connection pools across instances and test actual database capacity.

The main insight is that we should not send seven million requests to Redis inventory or PostgreSQL. Pre-warm infrastructure and control traffic before the booking tier.

## 3. Architecture evolution

### Stage 1 — Single server and database

```mermaid
flowchart LR
 U[Users] --> S[Spring Boot server]
 S --> D[(PostgreSQL)]
 S --> P[Payment gateway]
```

Initially maintain three inventory rows with category, price, available count and version. Read the available count and version, update inventory using optimistic locking and insert a booking in the same transaction.

```sql
BEGIN;
UPDATE inventory SET available = available - 1, version = version + 1
WHERE category_id = :category AND version = :observed_version
AND available > 0;
-- If exactly one row updated, insert booking; otherwise rollback.
COMMIT;
```

A unique constraint on `(user_id, idempotency_key)` prevents duplicate requests. If insertion fails, roll back the inventory update. Optimistic locking still acquires a database write lock during UPDATE.

**Problem identified:** waiting for payment inside the transaction holds the row lock and connection for an unpredictable duration. If payment succeeds externally but the database rolls back, money is still deducted. A Spring transaction cannot control the payment provider.

**Solution:** commit the inventory deduction and pending booking before payment. Use a separate transaction for confirmation or compensation. This introduces temporary reservations and a distributed consistency problem addressed later.

### Stage 2 — Horizontal scaling

```mermaid
flowchart TD
 U[Users] --> L[Load balancer]
 L --> A[Server 1]
 L --> B[Server 2]
 L --> C[Server N]
 A --> D[(PostgreSQL)]
 B --> D
 C --> D
```

Make booking servers stateless and horizontally scalable. Use bounded thread and connection pools. Java synchronized locks cannot coordinate different JVMs.

**Problem identified:** more servers move the bottleneck to the database. Millions of requests contend for three inventory rows. Optimistic version conflicts cause retries. A conditional decrement without a version read reduces retries but still serializes writes to each row.

### Stage 3 — Waiting room and admission controller

```mermaid
flowchart LR
 U[7 million users] --> E[CDN / WAF / Gateway]
 E --> W[Distributed waiting room]
 W --> A[Admission controller]
 A -->|Bounded batches| L[Load balancer]
 L --> S[Booking servers]
 S --> D[(PostgreSQL)]
```

Register users before the sale where possible. Partition waiting-room state by sale and category. Deduplicate entries by authenticated user and use FIFO within each category with deterministic tie-breaking. Issue signed short-lived admission tokens bound to user, event, category and admission ID. Enforce token replay controls and rate limits.

Release an illustrative batch of 10,000 users, initially distributed according to category inventory and demand. If all users request Public tickets, only 5,000 can succeed; category-aware admission avoids leaving VIP inventory unused. Replenish permits based on remaining inventory, completed attempts and expired permits. Use bounded in-flight requests and capacity feedback rather than releasing all 700 batches. Jitter polling or use push updates to prevent synchronized traffic spikes.

**Problem identified:** even admitted requests contend on the same inventory rows. We need faster selection and independent inventory records.

### Stage 4 — Redis and Lua

A Redis counter is a natural first optimization. But separate GET and DECR operations can race. Distributed locking adds network round trips, lock ownership and expiration complexity. A short Lua script executes the check and mutation without interleaving on the owning Redis shard.

Instead of only maintaining a counter, pre-create individual ticket IDs. Redis selects one specific ticket and marks it reserved. This also removes the need to update a shared inventory row in PostgreSQL.

```mermaid
flowchart LR
 S[Booking server] --> L[Atomic Lua script]
 L --> I[(Available ticket IDs)]
 L --> R[(Reservation metadata)]
 L --> K[(Idempotency mapping)]
 L -->|Ticket and reservation ID| S
```

**Problem identified:** a single Redis key is owned by one shard. Redis Cluster does not automatically distribute a hot key. Redis persistence and replication also do not guarantee zero lost writes in every failure.

### Stage 5 — Pre-create buckets before the sale

Split inventory into independent buckets before opening. Example: five buckets per category, 15 total. Actual bucket count is determined by load testing.

```mermaid
flowchart TD
 S[Booking servers] --> R[Bucket router]
 R --> P[Public: 5000]
 R --> V[VIP: 3000]
 R --> X[VVIP: 2000]
 P --> P1[5 buckets x 1000]
 V --> V1[5 buckets x 600]
 X --> X1[5 buckets x 400]
 P1 --> C[(Redis Cluster primaries)]
 V1 --> C
 X1 --> C
```

Before opening: generate 10,000 ticket IDs, assign immutable bucket IDs, persist records in PostgreSQL, preload Redis from a consistent snapshot, verify counts and warm scripts/connections. Distribute hash slots across physical Redis primaries; logical buckets are not necessarily separate physical shards.

Route using a stable hash of request identity. If a bucket is empty, try other eligible buckets in a bounded deterministic order. Do not declare a category sold out because one bucket is empty. Global idempotency is enforced in PostgreSQL even if retries cross Redis slots.

**Problem identified:** Redis can reserve a ticket but the application can crash before persisting it. Redis and PostgreSQL are independent systems.

### Stage 6 — Durable database transaction and rollback

Redis is the fast selection layer; PostgreSQL remains the final authority. Conditionally update the individual ticket row, insert booking and outbox records in one short transaction. Return success only after commit. Independent ticket rows eliminate the common counter contention.

If the transaction definitively rolls back, safely release the Redis reservation. If commit outcome is unknown, look up the request on the primary before releasing. A generation fence prevents delayed database writes from claiming an already released reservation (Section 9).

### Stage 7 — Payment and compensation

After durable allocation, initiate payment outside the database transaction. Booking status is PENDING_PAYMENT. On success, confirm the booking and mark ticket SOLD atomically. On definitive failure, cancel the booking and restore the ticket in a new transaction. This is a compensating transaction (Saga), not rollback of an already committed transaction.

If payment succeeds but the server crashes, use verified webhooks and reconciliation to confirm the existing allocation. If the ticket has already been released, initiate an idempotent refund. A timeout is not proof of payment failure.

### Stage 8 — Kafka, outbox and notifications

Payment and notification APIs introduce external latency. Move them to asynchronous workers. Directly publishing Kafka events after committing the database creates a dual-write gap. Insert an outbox event in the same transaction as the booking. Debezium CDC reads committed PostgreSQL WAL and publishes to Kafka.

Kafka is not on the synchronous allocation critical path. Consumers process payments, refunds, cache updates and notifications independently. Delivery can be duplicated, so consumers must be idempotent.

## 4. Final high-level architecture

```mermaid
flowchart TD
 U[7 million users] --> E[CDN / WAF / API gateway]
 E --> W[Partitioned waiting room]
 W --> A[Admission controller: 10000-user batches]
 A -->|Signed admission token| L[Load balancer]
 subgraph APP[Horizontally scaled booking tier]
 L --> B1[Spring Boot 1]
 L --> B2[Spring Boot 2]
 L --> BN[Spring Boot N]
 B1 --> R[Bucket routing and Lua client]
 B2 --> R
 BN --> R
 R --> T[Allocation transaction]
 end
 R <-->|Atomic reservation| C[(Redis Cluster: preloaded buckets)]
 T <-->|Conditional update and commit| D[(PostgreSQL: tickets / bookings / outbox)]
 T -->|Durable allocation response| E
 D -->|Synchronous replication| ST[(Standby)]
 D -->|WAL| CDC[Debezium CDC]
 CDC --> K[(Kafka)]
 K --> P[Payment worker]
 P <-->|Idempotent payment API| G[Payment gateway]
 G -->|Verified webhook| H[Outcome handler]
 H --> D
 P --> D
 K --> S[Redis projection worker]
 S --> C
 K --> N[Notification worker]
 N --> U
 K --> F[Refund worker]
 F --> G
 F --> D
 X[Reconciliation and expiry worker] --> D
 X --> C
 X --> G
 C -.-> A
 D -.-> A
```

Dotted arrows represent capacity feedback. Routing and allocation transaction are logical responsibilities inside booking instances, not mandatory separate services.

## 5. Database schema

PostgreSQL provides transactional ownership checks and unique constraints. Monetary amounts are stored in minor units (₹250 = 25,000 paise). The following is reference DDL.

```sql
CREATE TABLE events (
 event_id bigint PRIMARY KEY, sale_starts_at timestamptz NOT NULL
);
CREATE TABLE categories (
 category_id bigint PRIMARY KEY, event_id bigint NOT NULL REFERENCES events,
 name text NOT NULL, price_minor bigint NOT NULL CHECK(price_minor >= 0),
 currency char(3) NOT NULL DEFAULT 'INR', UNIQUE(event_id,name)
);
CREATE TABLE tickets (
 ticket_id bigint PRIMARY KEY, category_id bigint NOT NULL REFERENCES categories,
 bucket_id int NOT NULL, generation bigint NOT NULL DEFAULT 0,
 status text NOT NULL CHECK(status IN ('AVAILABLE','RESERVED','SOLD')),
 reservation_id uuid,
 CHECK ((status = 'AVAILABLE') = (reservation_id IS NULL))
);
CREATE TABLE bookings (
 booking_id uuid PRIMARY KEY, ticket_id bigint NOT NULL REFERENCES tickets,
 user_id bigint NOT NULL, reservation_id uuid NOT NULL UNIQUE,
 idempotency_key text NOT NULL, request_hash text NOT NULL,
 amount_minor bigint NOT NULL, currency char(3) NOT NULL,
 status text NOT NULL CHECK(status IN ('PENDING_PAYMENT','CONFIRMED',
 'CANCELLED','REFUND_PENDING','REFUNDED')),
 expires_at timestamptz NOT NULL, created_at timestamptz NOT NULL DEFAULT now(),
 updated_at timestamptz NOT NULL DEFAULT now(), UNIQUE(user_id,idempotency_key)
);
CREATE UNIQUE INDEX one_active_booking ON bookings(ticket_id)
 WHERE status IN ('PENDING_PAYMENT','CONFIRMED');
CREATE TABLE payments (
 payment_id uuid PRIMARY KEY, booking_id uuid NOT NULL UNIQUE REFERENCES bookings,
 provider_payment_id text UNIQUE, provider_idempotency_key text NOT NULL UNIQUE,
 amount_minor bigint NOT NULL, status text NOT NULL,
 updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE outbox (
 event_id uuid PRIMARY KEY, aggregate_id text NOT NULL, event_type text NOT NULL,
 payload jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE processed_events (
 consumer_name text NOT NULL, event_id text NOT NULL,
 PRIMARY KEY(consumer_name,event_id)
);
CREATE INDEX ticket_bucket ON tickets(category_id,bucket_id);
CREATE INDEX booking_history ON bookings(user_id,created_at DESC,booking_id DESC);
CREATE INDEX pending_expiry ON bookings(expires_at) WHERE status='PENDING_PAYMENT';
```

```mermaid
erDiagram
 EVENTS ||--o{ CATEGORIES : contains
 CATEGORIES ||--o{ TICKETS : contains
 TICKETS ||--o{ BOOKINGS : history
 BOOKINGS ||--o| PAYMENTS : payment_intent
 BOOKINGS ||--o{ OUTBOX : emits
```

Outbox relationship is logical. A ticket may have multiple historical cancelled bookings but only one active booking. A single payment intent per booking is assumed; multiple payment attempts would require an attempt table. Prices are calculated server-side. Avoid unnecessary indexes on the write-heavy allocation path.

## 6. API design

| Method | Endpoint | Purpose |
|---|---|---|
| GET | `/events/{id}` | Sale details and categories |
| POST | `/events/{id}/waiting-room` | Join or recover queue entry |
| GET | `/waiting-room/{entryId}` | Admission status/token |
| POST | `/bookings` | Allocate ticket |
| GET | `/bookings/{id}` | Booking status |
| GET | `/bookings/{id}/payment` | Retrieve payment session |
| POST | `/payments/webhook` | Payment callback |
| GET | `/bookings?cursor=...&limit=20` | Booking history |

```http
POST /bookings
Authorization: Bearer <token>
Idempotency-Key: unique-request-id
Content-Type: application/json

{"eventId":101,"categoryId":1,"admissionToken":"signed-token"}
```

Response after durable commit (HTTP 201):

```json
{"bookingId":"d452aa72-858e-4c4b-b59e-70ce32c88211","status":"PENDING_PAYMENT","amountMinor":25000,"currency":"INR","paymentStatus":"INITIALIZING"}
```

Identical retries return existing outcome; reused keys with different request parameters return 409. Use 409 for unavailable inventory, 429 for admission limits and 503 for temporary unavailability. Unknown commit outcomes are retryable with the same key. Status lookup remains available after admission closes.

Booking history uses composite indexing and keyset pagination:

```sql
SELECT * FROM bookings WHERE user_id=:user_id
AND (created_at,booking_id) < (:last_time,:last_id)
ORDER BY created_at DESC,booking_id DESC LIMIT 20;
```

Omit cursor predicate on first page. Encode and sign cursor values, binding them to the query scope.

## 7. Redis data model and Lua script

| Key | Type | Purpose |
|---|---|---|
| `{101:public:1}:available` | Set | Available ticket IDs |
| `{101:public:1}:generation` | Hash | Durable generation per ticket |
| `{101:public:1}:owners` | Hash | Reservation metadata |
| `{101:public:1}:expiry` | Sorted set | Provisional deadlines |
| `{101:public:1}:request:<hash>` | String | Request mapping |

All keys accessed by a script share a Redis Cluster hash tag. Request keys are scoped to authenticated user and idempotency key. The script assumes validated arguments and pre-initialized key types. Lua isolation does not automatically roll back earlier writes on runtime error.

```lua
-- KEYS: available, generation, owners, expiry, request
-- ARGV: reservation_id, user_id, deadline_ms, request_ttl_ms
local existing = redis.call('GET', KEYS[5])
if existing then return existing end
local ticket = redis.call('SPOP', KEYS[1])
if not ticket then return false end
local generation = redis.call('HGET', KEYS[2], ticket)
if not generation then
  redis.call('SADD', KEYS[1], ticket)
  return redis.error_reply('MISSING_GENERATION')
end
local value = cjson.encode({ticket=ticket,generation=generation,
 reservation=ARGV[1],user=ARGV[2]})
redis.call('HSET',KEYS[3],ticket,value)
redis.call('ZADD',KEYS[4],ARGV[3],ticket)
redis.call('SET',KEYS[5],value,'PX',ARGV[4])
return value
```

The short provisional deadline is separate from the longer payment deadline. Never automatically return a ticket to the available set just because a key expires. Expired request mappings must be removed or reconciled with ownership checks; database idempotency remains authoritative.

## 8. End-to-end booking flow

```mermaid
sequenceDiagram
 participant U as User
 participant A as Admission
 participant B as Booking service
 participant R as Redis
 participant D as PostgreSQL
 participant K as CDC / Kafka
 participant P as Payment worker
 participant G as Payment gateway
 U->>A: Join waiting room
 A-->>U: Signed admission token
 U->>B: Book with token and idempotency key
 B->>D: Check existing request
 B->>R: Atomic Lua reservation
 R-->>B: Ticket, generation, reservation ID
 B->>D: Ticket update + booking + outbox
 alt Commit succeeds
 D-->>B: Durable allocation
 B-->>U: Pending payment
 D-->>K: Committed outbox via WAL
 K->>P: BookingAllocated
 P->>G: Create payment session idempotently
 G-->>P: Session reference
 P->>D: Persist session
 U->>G: Complete payment authentication
 G->>P: Verified payment outcome
 P->>D: Outcome transaction + outbox
 D-->>K: Booking outcome event
 K-->>U: Notification via consumer
 else Definite rollback
 D-->>B: Transaction failed
 B->>R: Safe release after database fencing
 B-->>U: Retry or rejection
 end
```

### Allocation transaction

```sql
BEGIN;
UPDATE tickets SET status='RESERVED',reservation_id=:reservation_id,
 generation=generation+1
WHERE ticket_id=:ticket_id AND status='AVAILABLE'
 AND generation=:observed_generation
RETURNING generation;
-- Require exactly one updated row, otherwise ROLLBACK.
INSERT INTO bookings (...) VALUES (...);
INSERT INTO outbox (...) VALUES (...); -- BookingAllocated
COMMIT;
```

If the unique request constraint fails, roll back and read the existing booking. No Redis, Kafka or payment calls inside the transaction. The preliminary lookup is optional for optimization, but the unique constraint is mandatory. PostgreSQL READ COMMITTED is sufficient for these conditional updates.

### Payment outcome and compensation

Lock the booking row, verify provider reference, amount and currency, and enforce legal state transitions. For success, update matching ticket to SOLD and booking to CONFIRMED. For failure, transition PENDING_PAYMENT to CANCELLED and release the matching ticket. Update payment and outbox in the same transaction. Unexpected affected-row counts roll back and trigger an alert.

```sql
-- Within a transaction; only continue if one booking row changes.
UPDATE bookings SET status='CANCELLED',updated_at=now()
WHERE booking_id=:booking_id AND status='PENDING_PAYMENT'
RETURNING ticket_id,reservation_id;
UPDATE tickets SET status='AVAILABLE',reservation_id=NULL,generation=generation+1
WHERE ticket_id=:ticket_id AND reservation_id=:reservation_id
AND status='RESERVED';
-- Require one ticket row; persist payment outcome and outbox; commit.
```

Duplicate failure webhooks cannot release inventory twice because only the first pending-to-cancelled transition succeeds.

```mermaid
stateDiagram-v2
 [*] --> Available
 Available --> RedisReserved: Lua provisional claim
 RedisReserved --> PendingPayment: DB commit
 RedisReserved --> Available: Fenced recovery
 PendingPayment --> Confirmed: Payment success
 PendingPayment --> Cancelled: Failure or safe expiry
 Cancelled --> RefundPending: Late captured payment
 RefundPending --> Refunded: Refund success
 Confirmed --> [*]
 Refunded --> [*]
```

Cancelled bookings remain historical; their tickets independently become available for another booking.

## 9. Failure handling and recovery

### Redis reservation succeeds but database write fails

A recovery worker scans expired provisional reservations. Simply checking AVAILABLE and then releasing Redis is unsafe: a delayed allocation could commit between the check and release. Fence the old generation in PostgreSQL first.

```sql
UPDATE tickets SET generation=generation+1
WHERE ticket_id=:ticket_id AND status='AVAILABLE'
AND generation=:old_generation RETURNING generation;
```

Persist a release event in the same transaction. After commit, use Lua compare-and-release to verify the reservation owner and apply the new generation. A delayed allocation using the old generation cannot succeed. If zero rows change, inspect the primary: preserve a committed allocation or reconcile an already advanced generation. A definitive rollback can use the same fenced release path.

```mermaid
sequenceDiagram
 participant B as Booking worker
 participant R as Redis
 participant D as PostgreSQL
 participant X as Recovery worker
 B->>R: Reserve ticket at generation g
 Note over B: Worker crashes or stalls
 X->>R: Find expired provisional reservation
 X->>D: Fence AVAILABLE ticket at generation g
 alt Fence wins
 D-->>X: Commit generation g+1 and outbox
 X->>R: Compare owner and release at g+1
 B->>D: Delayed allocation using g
 D-->>B: Rejected stale generation
 else Allocation already committed
 D-->>X: Ticket RESERVED or SOLD
 X->>R: Preserve committed ownership
 end
```

### Redis crash and recovery

Pause admission, drain or fence old allocation workers, invalidate outstanding provisional generations and rebuild Redis from a consistent PostgreSQL snapshot. Use a new Redis namespace so stale workers cannot mutate rebuilt state. Replay committed changes after the snapshot position, validate counts and resume admission. Redis AOF and replicas reduce recovery time but do not guarantee absolute zero loss. Do not bypass Redis by sending uncontrolled traffic to PostgreSQL.

### Cache synchronization

Publish absolute ticket state and monotonically increasing generation, not blind increments. Lua projection consumers reject older generations and apply duplicates idempotently. Preserve newer provisional owners when processing older durable events. On ambiguity reconcile from the primary. Every durable ticket state change increments generation.

| Failure | Solution |
|---|---|
| Duplicate booking | Unique request key and request hash |
| Redis timeout | Retry same identity; recover reservation rather than blindly allocating again |
| Redis succeeds, DB fails | Fenced ownership-safe release |
| DB commit succeeds, response lost | Lookup existing booking on primary |
| Unknown DB commit outcome | Reconcile before releasing |
| Redis failover loses state | Pause admission, DB conditional update prevents overselling, rebuild |
| DB primary failure | Synchronous replication within failure model; fenced promotion |
| Kafka unavailable | Retain outbox/WAL, retry CDC and monitor disk pressure |
| Duplicate Kafka events | Consumer inbox and conditional state transitions |
| Payment API timeout | Keep pending and reconcile |
| Payment succeeds before crash | Verified webhook or reconciliation confirms booking |
| Payment succeeds after cancellation | Durable refund intent and idempotent refund |
| Duplicate failure callback | Conditional cancellation prevents duplicate release |
| Notification failure | Retry with backoff and dead-letter queue |
| Bucket exhaustion | Bounded fallback and category-aware admission |
| Admission overload | Backpressure and jittered polling |

## 10. Kafka and asynchronous workflows

```mermaid
flowchart TD
 D[(Booking and outbox transaction)] --> C[Debezium CDC]
 C --> K[(Kafka)]
 K -->|BookingAllocated| P[Payment worker]
 P --> G[Payment gateway]
 G --> H[Verified outcome handler]
 H --> D
 K -->|TicketStateChanged| R[Redis projection]
 K -->|BookingConfirmed or Cancelled| N[Notification worker]
 K -->|RefundRequested| F[Refund worker]
 F --> G
```

| Event | Consumer | Partition key |
|---|---|---|
| BookingAllocated | Payment worker | booking_id |
| BookingConfirmed | Notification worker | booking_id |
| BookingCancelled | Notification/recovery | booking_id |
| TicketStateChanged | Redis projection | ticket_id |
| RefundRequested | Refund worker | booking_id |
| RefundCompleted | Notification worker | booking_id |

Include event ID, schema version, correlation ID and timestamp. Kafka ordering is per partition, not across topics. CDC is at-least-once in this design. Commit consumer offsets after durable processing; database-only effects and inbox records commit together. External calls require stable provider idempotency keys and reconciliation, not just an inbox record.

Payment worker persists an intent, calls provider outside the transaction, then stores the session reference. Customer completes authentication through the provider. Reconcile pending payments periodically. On expiry, cancel or verify provider intent before releasing when possible; refund any late captured payment for a released ticket. Persist refund intent and retry until terminal outcome is verified.

## 11. Operational readiness and testing

- Pre-sale: verify 10,000 unique tickets and category totals, bucket distribution, Redis preload, database replication, CDC/Kafka readiness and provider limits.
- Monitor edge request rate, queue depth, admission rate, allocation p50/p95/p99, Redis script latency, shard skew, DB commit latency, locks, connection pools, WAL lag, Kafka lag, payment age and refund backlog.
- Security: TLS, authenticated APIs, signed admission tokens, server-side pricing, least privilege, webhook verification and no card data in logs.
- Load test seven million simulated arrivals at the edge; independently test admitted traffic and durable allocation throughput. Include category skew, abandoned admissions and retries.
- Inject crashes before/after Redis reservation, DB commit, Kafka publication and payment capture. Test failover, delayed writes, duplicate webhooks and out-of-order events.
- Acceptance: 10,000 durable allocations within three seconds under stated healthy-load assumptions; zero duplicate active owners; no acknowledged allocation loss within configured failure model; inventory reconciles after faults.

Inventory invariant: AVAILABLE + RESERVED + SOLD equals pre-created inventory per category. Redis provisional claims are not additional inventory. Track provisional claims, durable reservations and completed sales separately.

## 12. Trade-offs and alternatives

| Decision | Benefit | Cost |
|---|---|---|
| Waiting room | Protects backend | Queue fairness and edge capacity |
| Individual ticket IDs | Removes shared counter contention | More ownership metadata |
| Redis-first allocation | Fast selection and rejection | Cross-store recovery complexity |
| Bucketing | Distributes hot keys | Routing and uneven utilization |
| PostgreSQL authority | Strong durable ownership | Commit remains on critical path |
| Async payment | Short allocation path | Temporary reservations |
| Outbox + CDC | Avoids dual-write gap | WAL retention and duplicate events |
| Keyset pagination | Efficient history reads | No direct arbitrary page jump |

A simpler alternative is admission control plus PostgreSQL-only individual ticket allocation using `FOR UPDATE SKIP LOCKED`. At 3,334 successful allocations/s this may be sufficient on suitable hardware. Redis-first is our selected design for early rejection and predictable selection latency, but comparative load testing should justify its additional complexity.

## 13. Final technology stack and conclusion

Java/Spring Boot, L7 gateway and load balancer, distributed waiting room, Redis Cluster/Lua, PostgreSQL READ COMMITTED with synchronous standby, Debezium CDC, Kafka, external payment provider, Prometheus/Grafana and k6 or Gatling.

The architecture evolved by solving one bottleneck at a time: database correctness, server capacity, uncontrolled traffic, hot inventory rows, Redis atomicity, hot keys, durable cross-store consistency, payment recovery and asynchronous event delivery. Fast selection is separated from durable ownership and payment settlement.

This is a design proposal, not a deployed implementation. Bucket counts, batch sizes, server capacities and timeout policies are illustrative. No performance benchmarks have been run. GitHub renders the Mermaid diagrams in this README; the incremental design history can support the virtual review walkthrough.