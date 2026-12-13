# Flash Sale Ticket Booking System: High-Level Design

Design goal: sell 10,000 tickets in three seconds without overselling or charging a buyer twice. This is a design exercise; the system has not been benchmarked.

## Quick navigation

[Requirements](#1-requirements) · [Capacity](#2-capacity-estimates) · [Final architecture](#3-final-architecture) · [Design evolution](#4-design-evolution) · [APIs](#5-api-design) · [Database](#6-database-design) · [Booking flow](#7-end-to-end-booking-flow) · [Failures](#8-failure-handling-and-edge-cases) · [Performance](#9-final-performance-calculation)

## 1. Requirements

### Functional requirements
- Users authenticate, join a waiting room, and request tickets by event, category and quantity.
- Three categories: PUBLIC (5,000 tickets at ₹250), VIP (3,000 at ₹1,000), VVIP (2,000 at ₹1,500).
- Purchase using a pre-funded wallet; no external payment authorization during the sale.
- Return a successful booking or a definitive rejection; allow status lookup and safe retry when the outcome is unknown.
- Prevent selling the same ticket twice and charging twice for the same logical request.
- Send booking notifications asynchronously.
- No customer-facing reservation or payment hold. Internal in-flight allocation is only a technical mechanism.

### Non-functional requirements
| Requirement | Target / policy |
|---|---|
| Sale duration | 3 seconds in healthy operation |
| Inventory correctness | No overselling or duplicate ticket ownership |
| Financial correctness | Atomic wallet debit and booking; no negative balance |
| Idempotency | Same user and request key produce at most one successful booking |
| Durability | Synchronous PostgreSQL replication; safe failover required |
| Availability | Prefer correctness over availability during critical failures |
| Fairness | FIFO within each waiting-room partition, not global FIFO |
| Scalability | Absorb burst traffic without forwarding it all to PostgreSQL |

The deadline is a performance objective, not a proven guarantee. During infrastructure failures, an unknown outcome must not be reported as a definitive rejection.

## 2. Capacity estimates

| Metric | Assumption / calculation |
|---|---|
| Active users | 10 million |
| Interested users | 5 million |
| Peak incoming requests | 5M in one second × 1.2 headroom = 6M RPS |
| Rate-limited traffic | 1M RPS |
| API gateways | 1,000; average 6,000 incoming RPS each |
| Waiting room servers | 100; average 10,000 admitted RPS each |
| Admission controllers | 10 (illustrative) |
| Minimum successful throughput | 10,000 / 3 = 3,334 tickets/s rounded up |
| Target database throughput | 5,000 booking attempts/s (assuming one ticket per success) |
| Maximum gross ticket revenue | ₹7,250,000 (₹72.5 lakh) |

- Peak traffic assumes the specified arrival window; actual retries and polling may increase it.
  - For sizing, assume one ticket per booking, adequate demand in every category, sufficient wallet balances, warm infrastructure and a single region.
  - Multi-ticket requests consume permits by quantity, not simply by request count.

## 3. Final architecture

```mermaid
flowchart TD
    C[Clients] --> LB[Load balancer]
    LB --> G[API gateways: JWT and local token bucket]
    G <--> RL[Redis global token leases]
    G --> W[Waiting rooms: bounded in-memory FIFO]
    W <--> D[Redis Cluster: user dedup]
    W --> A[Admission controllers: bounded concurrency]
    A <--> P[Redis permit budget]
    A --> B[Booking services]
    B <--> I[Redis category sets and allocation metadata]
    B --> DB[(PostgreSQL primary: ACID purchase)]
    DB --> R1[(Synchronous replica 1)]
    DB --> R2[(Synchronous replica 2)]
    DB -.->|Committed outbox| CDC[Debezium CDC]
    CDC -.-> K[Kafka]
    K -.-> N[Notification Service]
    N --> U[Email / SMS / Push]
    DB -->|Durable commit ACK| B
    B -->|Booking outcome| A
```

- Redis boxes represent logical responsibilities; independent deployments or resource isolation should be considered so limiter traffic cannot starve inventory.
  - Booking success returns after durable SQL commit, not after Kafka publication.

## 4. Design evolution

### Stage 1: Simple SQL inventory counter

**Bottleneck identified**
- Shared SQL inventory rows and external payment latency.

**Refinement**
- Move allocation out of the shared SQL counter; later replace external payment with a wallet.

**Remaining trade-off**
- Redis durability and admission control still need a design.

```mermaid
flowchart LR
 C[Client] --> L[Load balancer] --> B[Booking service]
 B --> D[(SQL inventory counter)]
 B --> P[External payment API]
 classDef risk fill:#fee2e2,stroke:#b91c1c,color:#450a0a
 class D,P risk
```

- We started with one inventory counter per category. The service reads the count, decrements it using optimistic locking, inserts a booking and calls the payment API.
  - Keep the inventory update and booking in one database transaction.

- **Concurrency and payment details:** thousands of buyers contend for the same three inventory rows.
  - Optimistic locking causes conflicts and retries; pessimistic locking serializes writers.
  - An external payment API cannot join the local database transaction.
  - A payment can succeed while the booking fails or its acknowledgement is lost.

- **Decision:** remove the shared counter from the critical database write path and avoid external payment calls during the sale.
  - The initial refund/compensation idea is superseded by the pre-funded wallet design below.

### Stage 2: Kafka buffering and Redis inventory

**Bottleneck identified**
- Kafka queueing, response coordination, Redis counter durability and database bucket complexity.

**Refinement**
- Use a waiting room and direct booking calls; retain Kafka only for asynchronous events.

**Remaining trade-off**
- Millions of incoming requests still need to be throttled.

```mermaid
flowchart LR
 C[Client] --> G[Gateway] --> K[Kafka queue] --> B[Booking consumer]
 B --> R[(Redis counter)] --> D[(PostgreSQL)]
```

- Our next design put Kafka before the booking service and moved the inventory counter to Redis.
  - We considered database inventory buckets to distribute counter contention.

- **Queueing details:** Kafka adds queueing and asynchronous response coordination to a three-second synchronous sale.
  - Database buckets introduce allocation and reconciliation complexity.
  - Redis counters alone cannot guarantee durability after failover.

The waiting room already controls the burst. We removed Kafka from the booking path and dropped the database bucket idea.

### Stage 3: Distributed rate limiter

**Bottleneck identified**
- A centralized limiter contacted per request would receive up to 6M RPS; even admitted traffic is 1M RPS. Independent local limits cannot reliably enforce a global budget.

**Refinement**
- Lease batches of 1,000 tokens atomically; reduce successful Redis lease calls to about 1,000/s at 1M admitted RPS.

**Remaining trade-off**
- Lease retries, lost tokens and failover inaccuracies remain; 1M RPS is still too much for booking.

```mermaid
flowchart TD
 C[6M incoming RPS] --> L[Load balancer] --> G[1000 gateways]
 R[(Global Redis token bucket)] <-->|Batch of 1000 tokens| G
 G -->|1M RPS| W[Waiting rooms]
 G -->|Excess traffic| X[429 response]
```

- A central token bucket grants batches of tokens to gateways using an atomic Lua operation.
  - Each gateway consumes its local lease without contacting Redis per request.
  - Example: 1M tokens/s divided by batches of 1,000 ≈ 1,000 successful lease allocations/s (not including retries).
  - Use short lease validity, bounded local capacity and backoff.
  - Reject excess requests with 429 and jittered retry guidance.

- Gateway crashes can lose unused leased tokens; this is acceptable.
  - Redis Sentinel failover may lose recent grants because replication is asynchronous.
  - Temporary rate-limit inaccuracies are acceptable; booking admission remains separately bounded.
  - During limiter outage, use valid local leases then fail closed.
  - Ticket correctness does not depend on the rate limiter.

### Stage 4: Distributed waiting room

**Bottleneck identified**
- Sending 1M RPS directly to booking overwhelms SQL. A centralized queue would concentrate traffic and repeated requests waste capacity.

**Refinement**
- Distribute bounded FIFO queues across 100 servers; use Redis only for user/event deduplication.

**Remaining trade-off**
- Local FIFO is not global fairness; crashes lose queues. A separate admission budget is needed.

```mermaid
flowchart LR
 G[Gateway] --> W[100 waiting room servers]
 W <-->|User dedup only| R[(Redis Cluster)]
 W --> Q[Bounded local FIFO] --> A[Admission controller] --> B[Booking service]
```

- Use bounded concurrent in-memory FIFO queues on 100 waiting-room servers.
  - Redis Cluster stores deduplication keys `(event_id,user_id)` with expiry; shard by user using native Redis hash slots.
  - Do not store the queues themselves in Redis.
  - A queue ticket identifies its owning server; status routing must reach that server or a routing layer.

- FIFO applies only within a server. A crash loses its queue and can leave a dedup key behind until expiry.
  - Clients can rejoin after expiry; bound polling and use jitter.
  - Queue capacity and memory sizing require testing.

### Stage 5: Inventory-aware admission controller

**Bottleneck identified**
- A fixed 5,000 requests/s rate ignores remaining inventory, category demand and failed purchases; releasing all queued requests overloads SQL.

**Refinement**
- Lease 10,000 inventory permits by quantity, recover failed permits and bound execution concurrency independently.

**Remaining trade-off**
- Timeout recovery may over-admit; PostgreSQL must reject conflicting allocations.

```mermaid
flowchart TD
 W[Waiting room queues] --> A[10 admission controllers]
 P[(10000 ticket permit budget)] <-->|Atomic batch leases| A
 A --> C[Bounded execution concurrency] --> B[Booking service]
 B -->|Definitive failure| P
 B -->|Success| S[Consume permit permanently]
```

- We first considered admitting 5,000 requests/s.
  - We switched to 10,000 ticket permits shared across controllers. A separate concurrency limit controls how many bookings execute at once.

- Redis atomically leases permit batches to controllers; this budget does not refill with time.
- Initial allocation may be 1,000 permits per controller; redistribute unused permits across uneven queues and categories.
- Consume permits by requested quantity; return permits on definitive failure and replenish from waiting users.
- Timeout-based permit recovery is acceptable even if the original request is still running, because PostgreSQL prevents overselling. Release each permit at most once and bound over-admission.
- Pause when all remaining inventory is in flight; do not declare sold out until durable sales confirm it.

The 10,000 permits are an inventory budget, not a database connection count.

### Stage 6: Pre-generated ticket IDs and atomic Redis allocation

**Bottleneck identified**
- A shared counter causes contention; separate Redis read/decrement operations race, and explicit locks add coordination. A category set itself remains a hot key.

**Refinement**
- Pre-generate IDs, atomically allocate with Lua, and conditionally update distinct SQL rows. Keep category-level sets rather than adding unnecessary buckets.

**Remaining trade-off**
- Redis scripts serialize per shard; assumed 30K scripts/s needs testing. Redis failover can reintroduce IDs.

```mermaid
flowchart TD
 D[(Pre-generated SQL ticket rows)] -->|Before sale| R[Redis inventory]
 R --> P[PUBLIC set: 5000 IDs]
 R --> V[VIP set: 3000 IDs]
 R --> X[VVIP set: 2000 IDs]
 P --> L[Atomic Lua allocation]
 V --> L
 X --> L
 L --> B[Booking service] --> U[(Conditional SQL ticket update)]
```

- Pre-create 10,000 individual ticket rows in PostgreSQL before the sale.
  - Populate Redis sets with the corresponding IDs by category.
  - Example keys: `inventory:{501:PUBLIC}:v1:available` and analogous VIP/VVIP keys.

- Use one short Lua script to check `SCARD >= quantity`, perform `SPOP` for the requested quantity, and record allocation metadata atomically.
  - Related keys must share a Redis Cluster hash slot.
  - No explicit distributed lock is needed.
  - A production script also records request/allocation identity and processing metadata for recovery.

```lua
-- Illustrative allocation core; production also records ownership and recovery metadata.
local q = tonumber(ARGV[1])
if q == nil or q < 1 or q ~= math.floor(q) then return {} end
if redis.call('SCARD', KEYS[1]) < q then return {} end
return redis.call('SPOP', KEYS[1], q)
```

- Individual ticket IDs let unrelated purchases update different rows instead of competing for one counter.
  - Redis is a fast allocator, not the source of truth.
  - PostgreSQL conditionally updates tickets only if still AVAILABLE.

- Each category set is a hot key. Lua scripts execute serially on its shard.
  - At an assumed 30,000 scripts/s, 8,000 public requests require about 267 ms of service time.
  - With 10,000 scripts on one shard, about 333 ms.
  - Separate category shards can process in parallel, but hash slots do not guarantee distinct physical shards; verify placement.
  - Avoid further sharding until benchmarks justify it.

### Stage 7: Database selection

**Bottleneck identified**
- Write-heavy traffic suggests Cassandra, but ordinary writes do not enforce ticket ownership and atomic wallet/booking updates across rows. LWT adds coordination.

**Refinement**
- Choose PostgreSQL for conditional updates and a single ACID transaction across booking, ticket, wallet, ledger and outbox.

**Remaining trade-off**
- WAL, indexes, storage, synchronous replication and database connections become capacity constraints.

```mermaid
flowchart LR
 B[Booking service] --> R[(Redis: fast allocation)]
 B --> P[(PostgreSQL: authoritative ACID)]
 P --> T[Ticket ownership]
 P --> W[Wallet and ledger]
 P --> O[Booking and outbox]
```

- We considered Cassandra because the booking workload is write-heavy.
  - Ordinary Cassandra writes do not provide the conditional ownership and multi-row financial transaction semantics needed here; lightweight transactions introduce coordination costs and do not replace general multi-row ACID transactions.

- We chose PostgreSQL so the ticket, booking, wallet, ledger and outbox can share one transaction.
  - Redis for ephemeral allocation, admission and deduplication.
  - Different user wallet rows and ticket rows reduce contention, though indexes, WAL, CPU and storage remain shared bottlenecks.

### Stage 8: Payment redesign: pre-funded wallet

**Bottleneck identified**
- External payment latency and uncertain payment outcomes can exceed three seconds; holding tickets until payment also conflicts with the sale deadline.

**Refinement**
- Require pre-funded wallets and atomically debit and sell within PostgreSQL; roll back all writes on failure.

**Remaining trade-off**
- Wallet funding is outside the sale; concurrent debits on the same wallet can contend.

```mermaid
flowchart TD
 W[Pre-funded wallet] --> T[Single SQL transaction]
 T --> B[Insert booking] --> D[Debit wallet] --> S[Sell ticket] --> L[Ledger and outbox]
 L --> C{All checks pass?}
 C -->|Yes| A[Commit and confirm]
 C -->|No| R[Rollback all writes]
```

- We considered holding tickets until payment, but a buyer or payment provider could take longer than the entire sale window.
  - Require users to fund their wallets before the sale.
  - The purchase debits the wallet and sells tickets in one PostgreSQL transaction.
  - Wallet top-up, provider reconciliation and refunds outside the sale are separate workflows, not fully designed here.

### Stage 9: Idempotency and transactional outbox

**Bottleneck identified**
- Lost booking acknowledgements cause retries and potential double debit. Separate SQL and Kafka writes can lose events; CDC replay can duplicate notifications.

**Refinement**
- Enforce unique user/request keys, insert booking first, commit outbox with purchase and deduplicate downstream events.

**Remaining trade-off**
- External notification providers need idempotency for strict duplicate prevention; CDC lag and WAL retention require monitoring.

```mermaid
flowchart LR
 B[Booking service] --> D[(SQL booking + outbox)]
 D -->|Durable commit| U[User confirmation]
 D -.-> C[Debezium CDC] -.-> K[Kafka] -.-> N[Notification service]
```

- Use `UNIQUE(user_id, idempotency_key)` in PostgreSQL.
  - Insert the booking first to detect duplicates before wallet debit.
  - A retry returns the original booking; verify request parameters match the original key.
  - Redis booking idempotency is optional, not required for correctness.

- Insert an outbox event in the same transaction as the booking.
  - Debezium CDC publishes it to Kafka.
  - Notification Service consumes asynchronously.
  - Kafka is not on the critical booking path.

## 5. API design

| Method and path | Purpose |
|---|---|
| `POST /events/{eventId}/waiting-room/join` | Authenticate, deduplicate and enqueue; return queue token |
| `GET /events/{eventId}/waiting-room/status` | Return queue/admission state; rate limit polling |
| `POST /events/{eventId}/bookings` | Purchase tickets using JWT, admission token and idempotency key |
| `GET /bookings/{bookingId}` | Retrieve authorized booking |
| `GET /bookings/status?key=REQ101` | Resolve uncertain outcome by authenticated user and key |

Example purchase:

```http
POST /events/501/bookings
Authorization: Bearer <JWT>
Idempotency-Key: REQ101
Content-Type: application/json

{"category":"PUBLIC","quantity":1,"admissionToken":"opaque-token"}
```

```json
{"bookingId":9001,"status":"SOLD","ticketIds":[1001],"amount":250,"currency":"INR"}
```

- Validate token binding to event/user, category, quantity and expiry; derive price server-side.
  - Use 409 for definitive inventory or key conflicts, 429 for throttling, and 503 or a status response for uncertain/unavailable processing.
  - Do not claim rejection when commit outcome is unknown.
  - The exact HTTP contract and token format are proposed implementation details.

## 6. Database design

```mermaid
erDiagram
 USERS ||--o{ BOOKINGS : makes
 USERS ||--|| WALLETS : owns
 USERS ||--o{ WALLET_LEDGER : has
 EVENTS ||--o{ EVENT_PRICE : offers
 EVENT_PRICE ||--o{ TICKETS : defines
 EVENT_PRICE ||--o{ BOOKINGS : selected
 BOOKINGS o|--o{ TICKETS : contains
 BOOKINGS ||--o{ WALLET_LEDGER : records
 BOOKINGS ||--o{ OUTBOX : emits
```

Store money in paise or exact decimal. Proposed schema:

| Table | Important columns / constraints |
|---|---|
| users | user_id PK |
| events | event_id PK, name, sale_start, sale_end |
| event_price | price_id PK, event_id FK, category, unit_price, UNIQUE(event_id,category) |
| tickets | ticket_id PK, price_id FK, status AVAILABLE/SOLD, booking_id nullable FK |
| bookings | booking_id PK, user_id FK, price_id FK, quantity, amount, status, idempotency_key NOT NULL, request_hash, UNIQUE(user_id,idempotency_key) |
| wallets | user_id PK/FK, balance CHECK(balance >= 0) |
| wallet_ledger | ledger_id PK, user_id FK, booking_id FK, amount, type, UNIQUE(booking_id,type) for purchase debit |
| outbox | event_id UUID PK, aggregate_id, event_type, payload, created_at |
| processed_events | consumer_name, event_id, processed_at, composite PK (consumer-side database) |
| payments | optional top-up/provider transaction record, provider_reference UNIQUE; outside sale transaction |

- Indexes: primary keys and unique constraints; `tickets(price_id,status)` for inventory recovery (or partial index on available tickets), `tickets(booking_id)` for booking lookup, `bookings(user_id,created_at)` if history is needed.
  - Include timestamps in relevant tables.
  - Index costs must be included in benchmarks.
  - Ticket status and booking ownership should have consistent CHECK constraints.

### Atomic purchase transaction

```sql
BEGIN;
INSERT INTO bookings (booking_id,user_id,price_id,quantity,amount,status,idempotency_key,request_hash)
VALUES (:bid,:uid,:pid,:qty,:amount,'SOLD',:key,:hash)
ON CONFLICT (user_id,idempotency_key) DO NOTHING
RETURNING booking_id;
-- If no row returned: fetch original booking in a new statement under READ COMMITTED,
-- validate request hash, end transaction, compensate unused allocation safely.

UPDATE wallets SET balance = balance - :amount
WHERE user_id = :uid AND balance >= :amount;
-- Require exactly one updated row; otherwise ROLLBACK.

UPDATE tickets SET status = 'SOLD', booking_id = :bid
WHERE ticket_id IN (:allocated_ids) AND price_id = :pid AND status = 'AVAILABLE';
-- Require affected row count = requested quantity; otherwise ROLLBACK.

INSERT INTO wallet_ledger (...) VALUES (...);
INSERT INTO outbox (...) VALUES (...);
COMMIT;
```

- This SQL illustrates the transaction; it is not a runnable migration.
  - For multiple ticket IDs use parameterized arrays or equivalent, validate uniqueness, and acquire locks in consistent order where needed to reduce deadlocks.
  - READ COMMITTED plus conditional updates and unique constraints is sufficient for these invariants.
  - PostgreSQL serializes conflicting updates; if a stale allocation loses, the whole wallet debit rolls back.

## 7. End-to-end booking flow

```mermaid
sequenceDiagram
 participant U as User
 participant G as Gateway / waiting room
 participant A as Admission
 participant B as Booking service
 participant R as Redis
 participant D as PostgreSQL
 U->>G: Join and purchase request
 G->>A: Eligible request
 A->>B: Permit + stable request key
 B->>R: Atomic allocation
 R-->>B: Ticket IDs
 B->>D: Booking + wallet + ticket + ledger + outbox
 D-->>B: Durable commit ACK
 B-->>U: SOLD (via gateway)
 B->>R: Clean allocation metadata
```

1. Gateway authenticates and rate limits locally using leased tokens.
2. Waiting room deduplicates user and enqueues within bounded memory.
3. Admission controller grants category/quantity permits and forwards request with stable idempotency key.
4. Booking service atomically allocates IDs from Redis and records processing metadata.
5. PostgreSQL inserts booking, debits wallet, conditionally sells tickets, inserts ledger and outbox in one transaction.
6. Commit waits for required durable WAL acknowledgements. Return success only after commit is confirmed.
7. Clean up Redis allocation metadata. On confirmed failure, safely return eligible IDs and release permits once.
8. CDC publishes the committed outbox event to Kafka; Notification Service processes it idempotently.

## 8. Failure handling and edge cases

### Redis–PostgreSQL dual write and booking server crash

```mermaid
flowchart TD
 A[Allocation removed from Redis] --> B{Booking outcome}
 B -->|Committed| C[Remove processing metadata]
 B -->|Confirmed rollback| D[Return eligible IDs once]
 B -->|Crash or unknown| E[Recovery worker checks SQL]
 E -->|Sold| C
 E -->|Available and eligible| D
 E -->|Uncertain| F[Reconcile before final response]
```

- Redis allocation and SQL commit are not one transaction.
  - If SQL fails definitively, immediately compensate; do not wait for TTL.
  - A crashed server cannot compensate itself, so another worker detects failure or uses a bounded allocation timeout.
  - Track allocations in a processing sorted set with expiry scores and ownership metadata; Redis SET members do not have individual TTLs.
  - An illustrative 200 ms timeout and 50 ms sweep interval were discussed, not validated.

- Before returning IDs, check authoritative database status.
  - Sold IDs are discarded.
  - Unknown commit outcomes require reconciliation.
  - A slow original server can race with a replacement after recovery; conditional SQL updates prevent both from selling the same ID.
  - We accept occasional redundant attempts rather than enforce strict fencing on individual allocations.
  - Recovery must be idempotent and must not reinsert sold IDs indefinitely.
  - Allocation metadata and generation checks protect against stale compensation; a read of AVAILABLE alone is not an atomic guarantee against a later commit.

### Redis primary crash and rebuild

```mermaid
flowchart TD
 F[Redis failure] --> P[Pause admission and allocation]
 P --> D[Drain or safely cancel SQL transactions]
 D --> R[Recover Redis primary]
 R --> Q[Read AVAILABLE tickets from PostgreSQL]
 Q --> G[Build fresh inventory generation]
 G --> B[Reset permit budget]
 B --> S{Deadline still open?}
 S -->|Yes| A[Resume admission]
 S -->|No| X[Close sale]
```

- Pause admission, open circuit breakers, stop new allocations, drain or safely cancel in-flight SQL transactions, and resolve uncertain commits.
  - Never discard a committed purchase.
  - Promote a healthy Redis replica or replace the primary, query PostgreSQL for all AVAILABLE tickets, and bulk load fresh category sets.
  - Use a new inventory generation so delayed old compensation cannot mutate the rebuilt sets.
  - Reset permit budgets and resume only if the deadline permits.
  - A consistent drain barrier is required; if it cannot be established, keep admission paused or explicitly accept stale allocation retries.

- Illustrative rebuild of 6,000 IDs: query 5–30 ms, transfer/group 5–20 ms, bulk load 5–30 ms, publish 1–5 ms = 16–85 ms, excluding detection, failover and draining.
  - Failure detection, failover and draining can exceed three seconds.

### PostgreSQL durability and replica failure

```mermaid
flowchart TD
 B[Booking transaction] --> P[(Primary: durable WAL)]
 P --> R1[(Replica 1: durable WAL)]
 P --> R2[(Replica 2: durable WAL)]
 R1 --> A[Required ACK policy]
 R2 --> A
 A --> C[Confirm commit to booking service]
 P -.-> H[HA controller: degraded policy if eligible]
```

Normal configuration:

```ini
synchronous_standby_names = 'ANY 2 (replica1, replica2)'
synchronous_commit = on
```

- Primary and both replicas durably flush WAL before successful commit acknowledgement.
  - Replica apply may lag; use the primary for authoritative reads.
  - If one replica fails, an HA controller may explicitly reduce the requirement to `ANY 1 (replica1, replica2)` after verifying the surviving replica is eligible.
  - This preserves two durable copies, but reduces failure tolerance.
  - Never silently fall back to zero synchronous replicas.
  - When the failed replica returns, replay retained/archived WAL or rebuild from a base backup, then restore the normal policy after catch-up.
  - Alternative: three replicas with ANY 2, avoiding a policy change on one replica failure at higher cost.

- Pending: split-brain prevention and safe promotion. Synchronous replication alone does not prevent two writable primaries.
  - A safe HA design must fence the old primary, choose an eligible up-to-date standby, and coordinate promotion.
  - Until this is designed and tested, zero acknowledged-loss and zero oversell across database failover are conditional, not guaranteed.

### Concurrent idempotency

```mermaid
sequenceDiagram
 participant A as Server A
 participant B as Server B
 participant D as PostgreSQL
 A->>D: Insert user + request key
 B->>D: Insert same key (waits)
 A->>D: Debit, sell, commit
 D-->>A: Success
 D-->>B: Unique conflict
 B->>D: Fetch original booking
 Note over B: Return unused Redis allocation safely
```

- Two servers may allocate different IDs for the same user/key.
  - The unique index serializes competing booking inserts.
  - The loser waits for the winner's outcome; if committed, return the original booking and compensate unused allocation.
  - If rolled back, the other may proceed.
  - Validate identical request parameters.
  - If Redis allocation fails, check for an existing successful booking before returning sold out; a retry may already have committed.
  - The same transaction protects wallet debit.
  - Persisting definitive rejected responses across retries is not yet designed; the unique booking constraint guarantees at most one successful booking.

### CDC, Kafka and notification failures

```mermaid
sequenceDiagram
 participant D as SQL outbox
 participant C as Debezium
 participant K as Kafka
 participant N as Notification consumer
 D->>C: Committed event
 C->>K: Publish event ID
 Note over C: Crash before offset saved
 C->>K: Replay same event ID
 K->>N: Event delivery
 N->>N: Deduplicate by event ID
 Note over N: External provider idempotency required
```

- The outbox row commits with the booking, so a Kafka outage cannot leave a committed booking without a stored event.
  - Debezium may publish twice if it crashes after Kafka persistence but before source offset persistence.
  - Use stable event IDs (booking ID is sufficient only for one action per booking).
  - Consumer inserts `(consumer_name,event_id)` into processed_events and performs local business writes in the same transaction; commit Kafka offset afterward.
  - Duplicate events skip local work.
  - Kafka outage delays notifications but not booking success, until outbox/WAL retention or disk pressure becomes a concern.
  - Monitor lag and storage, retry with backoff; dead-letter handling and retention policies need implementation.

- External email/SMS calls cannot participate in the local SQL transaction.
  - Strict duplicate notification prevention requires provider idempotency or reconciliation; otherwise delivery is at least once with possible duplicates.

### Edge case checklist

| Scenario | Handling / status |
|---|---|
| Insufficient wallet | Roll back all writes; compensate allocation |
| Multi-ticket partial update | Roll back entire transaction |
| Duplicate HTTP request | Unique user/key; return original success |
| Same key, different payload | Reject conflict |
| Lost commit ACK | Query durable booking status; never blindly debit again |
| Redis stale ticket | Conditional SQL update rejects; discard sold ID |
| Gateway crash | Unused token lease expires; capacity temporarily lost |
| Waiting room crash | Queue lost; dedup expiry allows rejoin (accepted) |
| Admission timeout | Idempotent permit recovery; bounded over-admission |
| Redis outage | Pause, drain, rebuild from SQL |
| Replica outage | Controlled degraded synchronous policy |
| Primary network partition | Pending split-brain protection |
| Kafka/CDC outage | Durable outbox; delayed notifications |
| Duplicate Kafka event | Consumer idempotency; provider caveat |
| Category demand imbalance | Category-specific permits and redistribution; cannot force demand |
| Sale deadline reached | Stop new admissions; resolve in-flight outcomes |
| All tickets sold | Durable confirmation required; propagation design pending |

- Sold-out synchronization was raised but not finalized.
  - A possible next refinement is an authoritative per-category terminal status, broadcast invalidation and periodic refresh of local gateway/waiting-room caches.
  - Never infer permanent sold-out solely from an empty Redis set while allocations are in flight.
  - We have not selected a propagation mechanism yet.

## 9. Final performance calculation

### Per-request latency (illustrative, excluding queueing)

| Layer | ms |
|---|---:|
| Load balancer | 1 |
| Gateway JWT and rate limiter | 2 |
| Waiting room and dedup | 3 |
| Admission controller | 2 |
| Booking service | 2 |
| Redis allocation | 1 |
| PostgreSQL execution | 8 |
| Primary WAL flush | 1 |
| Parallel synchronous replica ACKs (slower replica) | 4 |
| Response | 3 |
| Total | 27 |

- Database transaction estimate = 13 ms.
  - Replica acknowledgements are parallel, not additive.
  - These are assumed service times; p99, queueing, connection acquisition, internet latency and retries must be measured.

### Redis capacity

- At 30,000 allocation scripts/s per shard: 10,000 / 30,000 = 333 ms on one shard.
  - If categories are on independent shards, PUBLIC = 167 ms, VIP = 100 ms, VVIP = 67 ms; parallel maximum = 167 ms.
  - These are aggregate service times at assumed saturation, not guaranteed latency.

### PostgreSQL capacity

- For one ticket per booking, five logical row modifications: booking insert, wallet update, ticket update, ledger insert, outbox insert.
  - Total 50,000 row modifications; at 5,000 TPS = 25,000 logical modifications/s.
  - Physical I/O and WAL are additional.
  - With multi-ticket bookings, ticket updates increase per transaction.

- Little's Law: average concurrency = throughput × mean transaction latency = 5,000 × 0.013 = 65.
  - An initial aggregate pool of 100–150 connections is a tuning hypothesis, not a capacity guarantee.
  - CPU, RAM, IOPS, WAL bandwidth and actual pool sizing remain unvalidated.

### End-to-end pipeline

```mermaid
flowchart LR
 A[Admission] --> R[Redis allocation] --> D[SQL commit] --> U[Response]
 D -.-> N[Async notification]
 A -.-> P[Stages overlap across bookings]
 R -.-> P
 D -.-> P
```

The stages run concurrently across bookings. Assume PostgreSQL is the bottleneck and allow 190 ms for pipeline startup and drain:

`T = 10,000 / (attempt TPS × successful fraction) + 0.19 seconds`

| Attempt TPS | Failure fraction | Estimated completion |
|---:|---:|---:|
| 2,000 | 0% | 5.19 s |
| 3,000 | 0% | 3.52 s |
| 4,000 | 0% | 2.69 s |
| 5,000 | 0% | 2.19 s |
| 5,000 | 5% | 2.30 s |
| 5,000 | 10% | 2.41 s |
| 6,000 | 0% | 1.86 s |
| 10,000 | 0% | 1.19 s |

- At 5,000 TPS with no failures, deadline buffer = 0.81 s.
  - With 5% failures, buffer ≈ 0.70 s.
  - To fit 3 seconds with 190 ms overhead requires at least 3,559 successful bookings/s (rounding up).
  - The model assumes enough replacement users, no category starvation and stable capacity; unsuccessful attempts are simplified as consuming equal capacity.
  - It excludes infrastructure failures and notification delivery.

At 5,000 attempt TPS and a 0–10% failure rate, the model gives 2.19–2.41 seconds. Both the throughput and the 190 ms overhead need measurement.