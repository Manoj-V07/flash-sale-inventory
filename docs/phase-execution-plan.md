# 12-Phase Execution Plan (Detailed Learning-First Roadmap)

> **Companion Document:** [architecture-and-feature-plan.md](file:///d:/Projects/sale-inventory/docs/architecture-and-feature-plan.md)  
> **Original Spec:** [documentation.md](file:///d:/Projects/sale-inventory/docs/documentation.md)  
> **Philosophy:** One focused concept per phase. Build a small runnable slice, **intentionally break it** to understand *why* the problem exists, apply the distributed-systems pattern that solves it, and verify the invariant before moving on.

---

## Full 12-Phase Roadmap

```mermaid
flowchart TD
    subgraph Foundation["Track A: Foundation & DB Concurrency"]
        P1["Phase 1<br/>Scaffolding &<br/>Docker Infra"] --> P2["Phase 2<br/>Backend Core &<br/>Flyway Schema"]
        P2 --> P3["Phase 3<br/>Naive DB &<br/>Witness Overselling"]
        P3 --> P4["Phase 4<br/>Pessimistic vs<br/>Optimistic Locks"]
    end

    subgraph InMemory["Track B: High-Concurrency Memory Layer"]
        P4 --> P5["Phase 5<br/>Redis & Atomic<br/>Lua Reservations"]
        P5 --> P6["Phase 6<br/>TTL Expiry &<br/>Reliable Release"]
    end

    subgraph Events["Track C: Event-Driven & Fault Tolerance"]
        P6 --> P7["Phase 7<br/>Kafka Setup &<br/>OrderRequested"]
        P7 --> P8["Phase 8<br/>Payment Sim &<br/>Saga Rollback"]
        P8 --> P9["Phase 9<br/>Idempotency, DLT<br/>& Outbox Pattern"]
    end

    subgraph Realtime["Track D: Real-Time UI & Production Readiness"]
        P9 --> P10["Phase 10<br/>SSE Streams &<br/>Redis Pub/Sub"]
        P10 --> P11["Phase 11<br/>Next.js Storefront<br/>& Admin Console"]
        P11 --> P12["Phase 12<br/>Observability,<br/>Scale-Out & Chaos"]
    end
```

### Summary Matrix

| Phase | Track | Title | Primary Concept Mastered | Difficulty | Target Time |
| :---: | :---: | :--- | :--- | :--- | :--- |
| **1** | A | Scaffolding & Docker Infrastructure | Docker Compose, networking, health checks, KRaft Kafka | Beginner | 1 session |
| **2** | A | Backend Core, Schema & Flyway | Spring Boot 3, JPA modeling, Flyway migrations, REST design | Beginner | 1–2 sessions |
| **3** | A | Naive DB Baseline & Breaking It | TOCTOU race conditions, k6 load testing, oversell detection | Beginner–Int | 1 session |
| **4** | A | DB Locking: Pessimistic vs. Optimistic | Row locks, `@Version`, retry logic, contention benchmarking | Intermediate | 1–2 sessions |
| **5** | B | Redis & Atomic Lua Reservations | Redis data types, single-threaded Lua scripts, hot-path offloading | Intermediate | 2 sessions |
| **6** | B | Reservation TTL & Reliable Release | Sorted Set (`ZSET`) sweeper, safe double-release prevention | Intermediate | 1–2 sessions |
| **7** | C | Kafka Foundations & Async Events | KRaft topics, partitions, keys, consumer groups, `202 Accepted` | Intermediate | 2 sessions |
| **8** | C | Payment Simulator & Stock Rollback | Order state machine, compensating actions (Saga basics) | Intermediate | 1–2 sessions |
| **9** | C | Idempotency, Retries, DLT & Outbox | At-least-once delivery, backoff, poison pills, dual-write safety | Int–Advanced | 2–3 sessions |
| **10** | D | Server-Sent Events & Redis Pub/Sub | One-way streaming, `SseEmitter` lifecycle, horizontal fan-out | Intermediate | 1–2 sessions |
| **11** | D | Next.js Storefront, Timeline & Admin UI | App Router, live countdowns, SSE hooks, interactive learning tools | Intermediate | 2–3 sessions |
| **12** | D | Observability, Scale-Out & Chaos | Prometheus/Grafana, multi-instance tests, failure drills | Advanced | 2 sessions |

> **Golden Rule Across All Phases:** Never skip the **Invariant Audit** check:
> `confirmedOrders <= initialStock` and `oversellCount === 0` (except intentionally in Phase 3!).

---

## Track A: Foundation & Database Concurrency

### Phase 1 — Project Scaffolding & Docker Infrastructure

- **Goal:** Stand up the entire local distributed infrastructure with a single command before writing application code.
- **Core Concepts:** Docker bridge networks, named volumes, container readiness/health checks, environment variables, Kafka KRaft mode (no ZooKeeper).
- **Tasks:**
  1. Create folders: `infra/`, `backend/`, `frontend/`, `load-tests/`.
  2. Create `infra/docker-compose.yml` with:
     - `postgres:16-alpine` (port `5432`, volume, `pg_isready` healthcheck)
     - `redis:7-alpine` or `valkey/valkey:8-alpine` (port `6379`, `redis-cli ping` healthcheck)
     - `apache/kafka` in **KRaft mode** (port `9092` external, internal broker listener)
     - `kafka-ui` (e.g., `provectuslabs/kafka-ui`, port `8085`) to inspect topics/messages visually
  3. Add `.env.example` (and `.gitignore` rules for `.env`, build outputs, `node_modules`).
- **Hands-On Lab:**
  - Bring up the stack with `docker compose -f infra/docker-compose.yml up -d`.
  - Run `docker exec` checks: `psql -c '\l'`, `redis-cli PING`, and open Kafka UI in your browser.
  - Create and delete a test key in Redis and a test topic in Kafka UI.
- **Common Pitfall:** Misconfiguring Kafka `ADVERTISED_LISTENERS` so Docker containers can talk to Kafka but your host Spring Boot app cannot (use separate `INTERNAL` and `EXTERNAL` listeners).
- **Verification / Exit Criteria:**
  - All containers show `healthy`/`running` after `docker compose up -d`.
  - `localhost:5432`, `localhost:6379`, `localhost:9092`, and Kafka UI (`localhost:8085`) are reachable from your host.
- **You Can Now Explain:** *Why KRaft replaced ZooKeeper, and how Docker internal DNS differs from `localhost`.*

---

### Phase 2 — Backend Core, Relational Modeling & Flyway Migrations

- **Goal:** Build a clean, well-structured Spring Boot backend with versioned SQL schemas, seeded data, and read/audit APIs.
- **Core Concepts:** Spring Boot 3.x (Java 21), Flyway migrations vs. Hibernate `ddl-auto`, relational constraints (`CHECK`, `UNIQUE`, `FK`), DTO separation, centralized exception handling (`@RestControllerAdvice`).
- **Tasks:**
  1. Initialize `backend/` (Maven or Gradle) with: Web, Data JPA, PostgreSQL, Flyway, Data Redis, Spring Kafka, Validation, Actuator.
  2. Configure `application.yml` with `spring.jpa.hibernate.ddl-auto: validate` (Flyway owns the schema!).
  3. Write `V1__init_schema.sql` defining: `products`, `users`, `reservations`, `orders` (`reservation_id UNIQUE`), `processed_events`.
  4. Write `V2__seed_data.sql` with 3 demo users (`alice`, `bob`, `charlie`) and 2 flash-sale items (e.g., `20` units and `5` units, active sale window).
  5. Create Entities, Repositories, DTOs, and initial endpoints:
     - `GET /api/v1/products`
     - `GET /api/v1/products/{id}`
     - `GET /api/v1/admin/audit/{productId}` (reports `initialStock`, `dbAvailableStock`, `confirmedOrders`, `oversellCount`)
     - `POST /api/v1/admin/sales/{productId}/reset`
- **Hands-On Lab:**
  - Boot the backend and inspect Flyway's `flyway_schema_history` table in Postgres.
  - Intentionally break a column name in an entity to see `ddl-auto: validate` catch schema drift immediately on startup.
- **Common Pitfall:** Using `ddl-auto: update` in learning projects hides real schema migration discipline and causes silent mismatches later.
- **Verification / Exit Criteria:**
  - Backend starts cleanly with zero warnings/errors.
  - `GET /api/v1/products` returns seeded products; `GET /api/v1/admin/audit/{id}` returns `oversellCount: 0`.
- **You Can Now Explain:** *Why Flyway + `ddl-auto: validate` is safer than auto-generated schemas.*

---

### Phase 3 — Naive DB Baseline & Witnessing Overselling

- **Goal:** Deliberately build the *broken* naive flash-sale implementation and prove it oversells under real concurrency using **k6**.
- **Core Concepts:** TOCTOU (Time-of-Check to Time-of-Use) race conditions, read/modify/write anomalies, thread interleaving, load-testing metrics (`p50`, `p95`, `p99`, `RPS`, `http_req_failed`).
- **Tasks:**
  1. Add a configurable concurrency strategy property: `app.reservation.strategy=NAIVE_DB`.
  2. Implement `POST /api/v1/flash-sales/{productId}/reservations`:
     - Reads product `available_stock` from PostgreSQL.
     - Sleeps `15–25ms` (simulating realistic app/network work between check and write).
     - If `available_stock > 0`, decrements stock and inserts a `CONFIRMED` order directly.
     - Accepts `X-User-Id` header (with a default demo user if omitted).
  3. Install **Grafana k6** and write `load-tests/thundering-herd.js`:
     - Fires **100 concurrent virtual users (VUs)** simultaneously against `20` units of stock.
- **Hands-On "Break It" Lab:**
  1. Reset sale to `20` units via `/admin/sales/{id}/reset`.
  2. Run `k6 run load-tests/thundering-herd.js`.
  3. Call `GET /api/v1/admin/audit/{id}`.
  4. **Record the numbers:** How many `200`/`201` responses? How many orders in DB? What is `oversellCount`?
- **Common Pitfall:** Testing with only 1–2 manual `curl` calls — race conditions hide until dozens of requests hit the exact same window simultaneously.
- **Verification / Exit Criteria:**
  - You reproducibly witness overselling (or `CHECK` constraint errors) with `k6`.
  - Baseline results are written down in a small benchmark table to compare with Phases 4 and 5!
- **You Can Now Explain:** *What a TOCTOU race condition is and why `if (stock > 0) { stock--; }` fails across concurrent threads/requests.*

---

### Phase 4 — Database Locking: Pessimistic vs. Optimistic

- **Goal:** Fix Phase 3's overselling using **only PostgreSQL**, and measure the real performance cost of database locking under high contention.
- **Core Concepts:** `SELECT ... FOR UPDATE` (pessimistic write lock), `@Version` (optimistic locking / CAS), transaction isolation, deadlock/timeout awareness, DB connection pool exhaustion (HikariCP).
- **Tasks:**
  1. Add `PESSIMISTIC_LOCK` strategy using `@Lock(LockModeType.PESSIMISTIC_WRITE)` on `ProductRepository`.
  2. Add `OPTIMISTIC_LOCK` strategy using the `version` column on `Product` entity, catching `ObjectOptimisticLockingFailureException` and returning `409 Conflict` (and optionally a bounded retry variant).
  3. Add a brief benchmark log comparing `NAIVE_DB` vs. `PESSIMISTIC_LOCK` vs. `OPTIMISTIC_LOCK`.
- **Hands-On Lab:**
  1. Run `k6` (100 VUs, 20 items) against `PESSIMISTIC_LOCK` → verify `oversellCount = 0`. Note **p95 latency** and HikariCP wait time.
  2. Run `k6` against `OPTIMISTIC_LOCK` → verify `oversellCount = 0`. Notice how many users fail due to version conflicts even when stock is still available!
  3. Increase k6 VUs to `300` on `PESSIMISTIC_LOCK` and observe connection pool queuing.
- **Common Pitfall:** Placing `@Transactional` too narrowly or too broadly — locking rows across slow external calls stalls the entire connection pool.
- **Verification / Exit Criteria:**
  - Both locking strategies produce `oversellCount === 0`.
  - Benchmark table updated with `p50`, `p95`, throughput, and DB behavior for all 3 DB strategies.
- **You Can Now Explain:** *When pessimistic locking beats optimistic locking, and why DB-only locking bottlenecks flash sales.*

---

## Track B: High-Concurrency In-Memory Layer

### Phase 5 — Redis & Atomic Lua Reservations

- **Goal:** Move the hot inventory reservation path completely off PostgreSQL into **Redis** using an **atomic Lua script**.
- **Core Concepts:** Redis single-threaded event loop, `STRING` / `HASH` / `ZSET` data types, `EVAL`/`EVALSHA` server-side Lua scripting, cache warming, per-user purchase limits, `Idempotency-Key` header.
- **Tasks:**
  1. Create a `RedisWarmupService` that loads `sale:{productId}:stock` and `sale:{productId}:meta` from PostgreSQL on startup and on `/admin/sales/{id}/reset`.
  2. Write `backend/src/main/resources/lua/reserve.lua` executing atomically:
     - Check stock `>= qty` (else return `SOLD_OUT`).
     - Check `sale:{productId}:buyers[userId] + qty <= maxPerUser` (else return `LIMIT_EXCEEDED`).
     - Check optional `idempotency:{key}` (return cached reservation if already used).
     - `DECRBY` stock, `HINCRBY` buyers, `HSET reservation:{id}` with `status=RESERVED`, `ZADD reservations:expiring`.
  3. Implement `REDIS_LUA` strategy returning `202 Accepted` (`reservationId`, `remainingStock`, `expiresAt`) or `409 Conflict`.
  4. Write a **Testcontainers** integration test launching 100 concurrent Java threads (`CountDownLatch`) against real Redis.
- **Hands-On Lab:**
  1. Run the exact same `k6` script (100 VUs, then 300 VUs) against `REDIS_LUA`.
  2. Compare **p95 latency** and throughput against Phase 4's DB locking results!
  3. Send two requests with the same `X-User-Id` and verify the second returns `LIMIT_EXCEEDED`.
  4. Send two requests with the same `Idempotency-Key` and verify you get the **same `reservationId`** back without decrementing stock twice.
- **Common Pitfall:** Passing dynamic keys inside Lua instead of declaring all keys in `KEYS[]` (breaks Redis Cluster compatibility and best practices).
- **Verification / Exit Criteria:**
  - Zero overselling under 300 VUs.
  - Zero PostgreSQL writes occur for `SOLD_OUT` rejections.
  - Testcontainers concurrency test passes reliably.
- **You Can Now Explain:** *Why a Redis Lua script is strictly better than calling `GET` then `DECR`, or `DECR` then `INCR` rollback.*

---

### Phase 6 — Reservation TTL & Reliable Stock Release

- **Goal:** Guarantee that unpaid or cancelled reservations return their held stock back to the pool **exactly once**.
- **Core Concepts:** Why Redis `EXPIRE` alone does *not* restore separate counters, why Keyspace Notifications are unreliable (fire-and-forget), **Sorted Set (`ZSET`) expiry polling**, atomic state guards against double-release.
- **Tasks:**
  1. Write `backend/src/main/resources/lua/release.lua`:
     - Verify `reservation:{id}` status is `RESERVED` or `PAYMENT_PROCESSING` (otherwise return `NOOP`).
     - Atomically set status to `EXPIRED` / `CANCELLED` / `FAILED`.
     - `INCRBY` stock, decrement user's buyer count, `ZREM` from `reservations:expiring`.
  2. Build `ReservationExpirySweeper` (`@Scheduled(fixedDelay = 1000)`):
     - Reads up to 100 expired IDs via `ZRANGEBYSCORE reservations:expiring -inf <nowMs>`.
     - Calls `release.lua` for each ID.
  3. Expose `DELETE /api/v1/reservations/{reservationId}` for manual user cancellation.
  4. Make TTL configurable via `app.reservation.ttl-seconds` (`20` for quick testing, `300` for production-like).
- **Hands-On "Break It & Fix It" Lab:**
  1. Set `ttl-seconds=15`. Reserve the last item. Confirm a second user gets `409 Conflict (SOLD_OUT)`.
  2. Wait 16 seconds without paying. Watch the sweeper log expiry and confirm stock is back to `1`.
  3. Fire **10 concurrent `DELETE /reservations/{id}`** calls for the same reservation → confirm stock increases by **only 1**, never 10!
- **Common Pitfall:** Doing `HGET status` in Java and then calling `INCRBY` in a separate Redis call — creates a race between manual cancel and the expiry sweeper!
- **Verification / Exit Criteria:**
  - Expired reservations reliably return stock.
  - Concurrent cancel vs. expiry never inflates stock above `initialStock`.
- **You Can Now Explain:** *Why you should use a `ZSET` sweeper instead of Redis keyspace expiry events for inventory restoration.*

---

## Track C: Event-Driven Pipeline & Fault Tolerance

### Phase 7 — Kafka Foundations & Async Order Requests

- **Goal:** Decouple the fast HTTP reservation request from downstream processing by publishing events to **Apache Kafka**.
- **Core Concepts:** Topics, partitions, message keys & ordering guarantees, consumer groups, consumer offsets, serialization/deserialization (JSON), `202 Accepted` async API contract.
- **Tasks:**
  1. Configure Kafka topic beans in Spring Boot:
     - `order-requests` (3 partitions, 1 replica)
     - `order-events` (3 partitions, 1 replica)
     - `order-requests-dlt` (1 partition, 1 replica)
  2. Create versioned event envelope `EventEnvelope<T>` (`eventId`, `eventType`, `occurredAt`, `version`, `correlationId`, `payload`).
  3. Update `POST /reservations` (`REDIS_LUA`) to publish `OrderRequested` to `order-requests` immediately after Lua succeeds.
  4. Write a minimal `@KafkaListener` logging received `OrderRequested` messages (partition, offset, key, payload).
- **Hands-On Lab:**
  1. Fire 30 reservations and watch Kafka UI:
     - First use `productId` as the message key → observe all messages land on **1 single partition** (strict ordering, limited consumer parallelism).
     - Switch key to `reservationId` → observe messages spread across **all 3 partitions** (parallel processing!).
  2. Temporarily stop the consumer listener, send 10 reservations, restart listener → confirm **all 10 queued messages** are delivered without loss.
- **Common Pitfall:** Using `productId` as partition key during a single-item flash sale accidentally serializes the entire sale onto 1 partition!
- **Verification / Exit Criteria:**
  - `POST /reservations` stays fast and emits valid JSON events to `order-requests`.
  - You can inspect headers, keys, partitions, and consumer lag in Kafka UI.
- **You Can Now Explain:** *The tradeoff between partitioning by `productId` vs. `reservationId`, and what consumer group lag represents.*

---

### Phase 8 — Async Payment Simulator & Compensating Stock Release

- **Goal:** Complete the end-to-end asynchronous order pipeline, including **compensating rollback** (Saga-style) when payment fails.
- **Core Concepts:** Eventual consistency, explicit order state machine, compensating transactions, decoupling workers (`OrderRequestConsumer` vs. `StockReleaseConsumer`).
- **Tasks:**
  1. Build `PaymentSimulator` service:
     - Configurable random delay (e.g., `500ms–1500ms`).
     - Configurable failure rate (`0%`–`100%`).
     - Per-request override via `X-Simulate-Payment: SUCCESS | FAIL | TIMEOUT | POISON_PILL` header.
  2. Upgrade `OrderRequestConsumer`:
     - Update reservation state to `PAYMENT_PROCESSING`.
     - Run `PaymentSimulator`.
     - On `SUCCESS`: persist `orders` row (`CONFIRMED`) in PostgreSQL and emit `OrderConfirmed` to `order-events`.
     - On `FAIL`: persist failed record / update status and emit `OrderFailed` to `order-events`.
  3. Build `StockReleaseConsumer` listening to `order-events` for `OrderFailed`:
     - Executes `release.lua` to return stock atomically to Redis.
- **Hands-On Lab:**
  1. Set payment failure rate to `50%` and send 20 reservations.
  2. Verify HTTP `POST /reservations` still returns in milliseconds even though payment takes `1.5s`.
  3. Run `GET /api/v1/admin/audit/{id}` once consumer lag hits `0` → confirm `confirmedOrders + activeReservations + availableStock == initialStock`.
- **Common Pitfall:** Updating Postgres and Redis inside a single giant method assuming both commit together — keeping release in a separate `OrderFailed` consumer mirrors real microservices resilience.
- **Verification / Exit Criteria:**
  - Successful payments create `CONFIRMED` orders in Postgres.
  - Failed payments trigger automatic stock restoration in Redis.
- **You Can Now Explain:** *How a compensating action restores consistency across Redis and PostgreSQL without distributed 2PC locks.*

---

### Phase 9 — Fault Tolerance: Idempotency, Retries, DLT & Outbox Pattern

- **Goal:** Make the event pipeline resilient to duplicate deliveries, transient failures, poison-pill messages, and dual-write crashes.
- **Core Concepts:** At-least-once delivery semantics, idempotent consumers, exponential backoff retries, Dead-Letter Topics (DLT), poison-pill isolation, and the **Transactional Outbox Pattern**.
- **Tasks:**
  1. Add idempotency guard inside `OrderRequestConsumer`:
     - Insert `(event_id, consumer_group)` into `processed_events` inside the **same DB transaction** as inserting the `orders` row.
     - Catch duplicate key violations cleanly (log and acknowledge, do not retry forever!).
  2. Configure Spring Kafka `DefaultErrorHandler` with `ExponentialBackOff` (e.g., 3 retries: `1s`, `2s`, `4s`) + `DeadLetterPublishingRecoverer` routing exhausted messages to `order-requests-dlt`.
  3. Add `POST /api/v1/admin/dlt/replay` (or inspect/re-drive via Kafka UI).
  4. *(High-Value Stretch)* Add `V3__outbox.sql` (`outbox_events` table) + a small `@Scheduled` Outbox Relay that polls unpublished rows and publishes `OrderConfirmed` / `OrderFailed` reliably to Kafka.
- **Hands-On "Break It & Fix It" Lab:**
  1. **Duplicate Test:** Copy an `OrderRequested` message from Kafka UI and produce the **exact same JSON** twice. Confirm only **1 order** exists in PostgreSQL!
  2. **Poison Pill Test:** Send a reservation with `X-Simulate-Payment: POISON_PILL`. Watch logs show 3 exponential-backoff retries, then inspect the message + exception headers inside `order-requests-dlt`.
  3. **Recovery Test:** Confirm healthy orders *behind* the poison pill keep processing normally.
- **Common Pitfall:** Using non-idempotent auto-increment counters or retrying permanent validation/poison-pill errors endlessly, blocking the partition.
- **Verification / Exit Criteria:**
  - Duplicate events never duplicate orders or double-release stock.
  - Poison pills cleanly land in DLT with diagnostic headers.
- **You Can Now Explain:** *Why Kafka guarantees at-least-once (not magically end-to-end exactly-once), how DLT protects throughput, and what problem the Outbox pattern solves.*

---

## Track D: Real-Time UI & Production Readiness

### Phase 10 — Real-Time Backend Push: SSE & Redis Pub/Sub Fan-Out

- **Goal:** Push live stock changes and order lifecycle updates to connected browsers in real time—in a way that scales across **multiple backend instances**.
- **Core Concepts:** Polling vs. Long Polling vs. **SSE** vs. WebSockets, Spring `SseEmitter` lifecycle/cleanup, keep-alive heartbeats, **Redis Pub/Sub** fan-out pattern.
- **Tasks:**
  1. Configure Redis Pub/Sub channels:
     - `channel:stock-updates` (`productId`, `availableStock`, `updatedAt`)
     - `channel:order-updates` (`reservationId`, `userId`, `status`, `reason`, `updatedAt`)
  2. Publish to Redis Pub/Sub whenever stock changes (reserve, cancel, expire, fail) or order state changes.
  3. Build `SseBroadcaster` service in Spring Boot:
     - Subscribe to both Redis Pub/Sub channels via `RedisMessageListenerContainer`.
     - Fan out incoming messages to all matching active `SseEmitter` clients.
     - Send periodic heartbeat comments (`: ping`) every 15s and remove dead emitters on timeout/error/completion.
  4. Expose SSE endpoints:
     - `GET /api/v1/stream/products`
     - `GET /api/v1/stream/reservations/{reservationId}`
- **Hands-On Lab:**
  1. Open two terminals running `curl -N http://localhost:8080/api/v1/stream/products`.
  2. Trigger a reservation via a third terminal → verify **both** `curl` streams print the updated stock instantaneously!
  3. Cancel or let the reservation expire → watch the stock tick back up live in both streams.
- **Common Pitfall:** Storing `SseEmitter` in local memory and publishing directly from REST controllers — works on 1 server, silently breaks when you scale to 2 servers (Phase 12!).
- **Verification / Exit Criteria:**
  - `curl -N` streams receive live JSON events with no leaks or `IOException` spam when clients disconnect.
- **You Can Now Explain:** *Why SSE fits one-way real-time feeds better than WebSockets, and why Redis Pub/Sub sits behind the emitters.*

---

### Phase 11 — Next.js Flash Sale Storefront, Live Order Timeline & Admin UI

- **Goal:** Build a crisp, reactive frontend that makes every backend distributed-systems concept **visually obvious** in real time.
- **Core Concepts:** Next.js App Router (TypeScript + Tailwind CSS), `EventSource` SSE hooks with auto-reconnect & snapshot resync, client-side `Idempotency-Key` generation, optimistic vs. confirmed UI states.
- **Tasks:**
  1. Bootstrap `frontend/` with Next.js (App Router, TypeScript, Tailwind CSS) and configure CORS in Spring Boot.
  2. Build reusable components:
     - `CountdownTimer` (live sale start/end countdown)
     - `StockBadge` (animates briefly when stock updates via SSE)
     - `UserSwitcher` (`alice`, `bob`, `charlie`, `Random User`)
     - `OrderTimeline` (`Reserved` → `Processing Payment` → `Confirmed` / `Failed` / `Expired` / `Cancelled`)
  3. Build 3 clean pages:
     - `/` — Flash Sale Storefront with product cards, live stock, payment mode selector (for learning!), and "Buy Now" button.
     - `/orders` — User's orders and live reservation tracker.
     - `/admin` — Learning dashboard: 1-click Reset Sale, Invariant Audit card (`initialStock`, `redisStock`, `confirmedOrders`, `oversellCount`), DLT replay trigger.
- **Hands-On Lab:**
  1. Open **two browsers side-by-side** (Alice & Bob). Click "Buy Now" in Alice's window → watch Bob's stock badge drop immediately with zero refresh.
  2. Buy with `FAIL` payment mode → watch the timeline transition `RESERVED` → `PAYMENT_PROCESSING` → `FAILED` while stock ticks back up in **both** windows.
  3. Toggle DevTools → Offline → Online and verify SSE reconnects and refreshes accurate stock.
- **Common Pitfall:** Trusting stale cached SSR stock on reload without opening SSE and resyncing the current snapshot.
- **Verification / Exit Criteria:**
  - Full interactive loop works cleanly end-to-end in multiple browser tabs.
- **You Can Now Explain:** *How `EventSource` handles reconnection and how UI state stays honest under eventual consistency.*

---

### Phase 12 — Observability, Horizontal Scale-Out & Chaos Verification

- **Goal:** Prove your system behaves like a real production distributed system: observable, horizontally scalable, and resilient to partial failures.
- **Core Concepts:** Micrometer metrics, Prometheus scraping, Grafana dashboards, horizontal scaling with shared state, chaos/fault-injection testing, end-to-end stress verification.
- **Tasks:**
  1. Add custom Micrometer counters/gauges in Spring Boot:
     - `flashsale.reservations.accepted` / `rejected` (tagged by reason)
     - `flashsale.orders.confirmed` / `failed` / `expired`
     - `flashsale.dlt.messages`
     - `flashsale.stock.available`
  2. Add `prometheus` and `grafana` to `infra/docker-compose.yml` with `infra/prometheus.yml` scraping Actuator `/actuator/prometheus`.
  3. Write `load-tests/mixed-checkout.js` simulating realistic traffic (buy, duplicate click, cancel, fail payment, expire).
  4. Start **two Spring Boot instances** (`SERVER_PORT=8080` and `SERVER_PORT=8081`) sharing the same Postgres, Redis, and Kafka.
- **Hands-On Chaos & Scale-Out Drills:**
  1. **Multi-Instance SSE Test:** Open Browser A pointing to `:8080` and Browser B pointing to `:8081`. Buy via `:8080` → verify Browser B on `:8081` updates live via Redis Pub/Sub!
  2. **Split Load Test:** Run `k6` with **500 VUs racing for 50 items** split across `:8080` and `:8081` → check Invariant Audit (`oversellCount === 0`).
  3. **Consumer Outage Drill:** Pause Kafka consumer (or restart one backend instance mid-sale) → observe Kafka lag grow in Grafana/Kafka UI, then drain back to `0` with **no lost or duplicate orders**.
  4. **Final Benchmark Review:** Compare your Phase 3 (`NAIVE_DB`), Phase 4 (`PESSIMISTIC`/`OPTIMISTIC`), and Phase 5–12 (`REDIS_LUA + KAFKA`) tables side-by-side.
- **Verification / Exit Criteria:**
  - Zero overselling across 2 instances under 500 concurrent VUs.
  - Grafana dashboard visualizes traffic spikes, reservation outcomes, and latency.
  - Every item on the mastery checklist below can be demonstrated and explained.

---

## Mastery Checklist (Track Your Progress)

- [ ] **Phase 1:** Docker Compose, networks, health checks, KRaft Kafka
- [ ] **Phase 2:** Flyway migrations, relational constraints, schema validation
- [ ] **Phase 3:** Reproducing TOCTOU race conditions with k6
- [ ] **Phase 4:** Pessimistic vs. optimistic DB locking & contention metrics
- [ ] **Phase 5:** Redis atomic Lua scripting, per-user limits & idempotency keys
- [ ] **Phase 6:** Reliable `ZSET` TTL expiry & double-release prevention
- [ ] **Phase 7:** Kafka topics, partitioning keys, consumer groups & `202 Accepted`
- [ ] **Phase 8:** Async payment state machine & compensating stock rollback
- [ ] **Phase 9:** At-least-once idempotency, exponential backoff, DLT & Outbox
- [ ] **Phase 10:** SSE streaming, heartbeats & Redis Pub/Sub fan-out
- [ ] **Phase 11:** Next.js live storefront, countdowns, timeline & admin console
- [ ] **Phase 12:** Prometheus/Grafana metrics, 2-instance scale-out & chaos drills
