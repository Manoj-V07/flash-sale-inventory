# Architecture & Feature Plan: Real-Time Flash Sale & Inventory Reservation System

> **Source Basis:** Analyzed from [documentation.md](file:///d:/Projects/sale-inventory/docs/documentation.md)  
> **Primary Objective:** Purely for **learning and mastering** distributed systems, high-concurrency handling, event-driven architecture, and real-time web communication using a 100% open-source stack.

---

## 1. Documentation Analysis & Critical Architectural Gaps

[documentation.md](file:///d:/Projects/sale-inventory/docs/documentation.md) clearly defines the project's purpose, problem statement, core features, 5-step workflow, and open-source tech stack. However, moving from a high-level concept to a working, bug-free system reveals several **real-world distributed-systems subtleties** that are intentionally surfaced and solved in this architecture:

| Area in `documentation.md` | Gap / Subtlety Discovered | Architectural Solution in This Plan |
| :--- | :--- | :--- |
| **Atomic Decrement (`DECR` or Lua)** | Naive `DECR` followed by `INCR` rollback creates extra round-trips and temporary negative stock reads under heavy concurrency. | Use a **Redis Lua script** that atomically checks `stock > 0`, checks per-user limit, decrements stock, creates the reservation record, and adds it to an expiry index in one single-threaded operation. |
| **Automatic Stock Release on TTL** | Redis deletes expired keys silently—it does **not** automatically increment the stock counter. Relying purely on Redis Keyspace Notifications is unreliable (fire-and-forget, lost during restarts). | Pair reservation keys with a **Redis Sorted Set (`reservations:expiring`)** scored by expiration epoch timestamp. A scheduled sweeper polls expired entries and executes an **atomic Lua release script** (safe against double-release). |
| **Dual-Write / Crash Window** | If Redis decrements stock and Spring Boot crashes *before* publishing to Kafka, stock would remain held indefinitely. | The TTL sweeper naturally heals stuck reservations. In the advanced phase, add **Transactional Outbox** / reconciliation job between PostgreSQL and Redis. |
| **Real-Time Transport (SSE vs. WS)** | Both SSE and WebSockets are mentioned without choosing one. | Standardize on **Server-Sent Events (SSE)** for primary server→client push (simpler, native browser auto-reconnect, works over HTTP/1.1 & HTTP/2). Support **Redis Pub/Sub** behind SSE so multiple backend instances fan out identically. |
| **User Identity & Auth** | Doc mentions "user records" without auth design; building full OAuth early distracts from concurrency learning. | Start with a lightweight `userId` (`X-User-Id` header + seeded demo users) so load tests and UI testing stay frictionless. Layer optional JWT auth later if desired. |
| **Payment Simulation** | "Simulates payment validation" lacks failure controls needed to actually test retries, stock release, and DLTs. | Build a **configurable Payment Simulator** (latency range, success/failure toggle, forced timeout/error modes) selectable via env vars or request header. |
| **Data Consistency & Idempotency** | Duplicate Kafka deliveries (at-least-once semantics) can create duplicate orders or double-increment released stock. | Enforce **idempotency keys** (`reservationId` / `eventId`) via PostgreSQL unique constraints, processed-event table, and conditional Redis state transitions. |
| **Database Contention Baseline** | Without seeing the naive version *fail*, it's hard to appreciate *why* Redis + Kafka exist. | Include a deliberate **Phase 1 naive PostgreSQL-only mode** that demonstrates race conditions and overselling under `k6` load testing before fixing it! |

---

## 2. Project Summary & Goals

- **Core Problem:** Preventing race conditions, overselling, DB connection pool exhaustion, and stale UI during traffic spikes (e.g., 1,000+ concurrent buyers fighting for 10 items).
- **Primary Invariant (Must Never Break):**
  $$\text{Total Confirmed Orders} + \text{Active Unexpired Reservations} + \text{Available Stock} = \text{Initial Flash Sale Stock}$$
  $$\text{Confirmed Orders} \le \text{Initial Stock} \quad (\text{Oversell Count} = 0)$$
- **Learning Outcomes:**
  1. Concurrency control: Race conditions, pessimistic vs. optimistic locking, atomic Redis Lua scripts.
  2. In-memory architecture: Redis data structures, TTL vs. reliable expiration, Pub/Sub fan-out.
  3. Event-driven pipelines: Apache Kafka (KRaft), producers/consumers, partitioning, retries, dead-letter topics (DLT), idempotency, transactional outbox.
  4. Real-time web UX: Server-Sent Events (SSE), optimistic vs. confirmed state transitions, countdown timers.
  5. Verification & operations: Docker Compose, Testcontainers, k6 load testing, Prometheus/Grafana observability.

---

## 3. High-Level System Architecture

```mermaid
flowchart LR
    subgraph Client["Frontend (Next.js App Router)"]
        UI["Flash Sale Storefront<br/>(Live Stock + Countdown)"]
        StatusUI["Order Status Tracker<br/>(SSE Listener)"]
    end

    subgraph API["Spring Boot Backend"]
        REST["REST Controllers<br/>(/products, /reservations, /orders)"]
        SSE["SSE Broadcaster<br/>(SseEmitter Registry)"]
        SWEEP["Reservation Expiry Sweeper<br/>(@Scheduled)"]
        PROD["Kafka Producer"]
        CONS["Order & Payment Consumer<br/>(+ Retry / DLT Handler)"]
        REL["Stock Release Consumer"]
    end

    subgraph Data["Data & Messaging Infrastructure"]
        REDIS[("Redis / Valkey<br/>(Stock, Reservations, Expiry ZSET, Pub/Sub)")]
        KAFKA{{"Apache Kafka (KRaft)<br/>order-requests<br/>order-events<br/>order-requests-dlt"}}
        PG[("PostgreSQL<br/>(products, reservations, orders, processed_events)")]
    end

    UI -->|"GET /products<br/>POST /reservations<br/>POST /orders/{id}/pay"| REST
    SSE -->|"SSE Stream<br/>(stock & order status)"| StatusUI
    REST -->|"Atomic Lua Script"| REDIS
    REST -->|"Publish OrderRequested"| PROD
    PROD --> KAFKA
    SWEEP -->|"Poll Expired & Atomic Release"| REDIS
    SWEEP -->|"Publish ReservationExpired"| PROD
    KAFKA --> CONS
    CONS -->|"Idempotent Write"| PG
    CONS -->|"Publish Confirmed / Failed"| KAFKA
    KAFKA --> REL
    REL -->|"Atomic Release Lua"| REDIS
    REDIS -->|"Pub/Sub: stock-updates"| SSE
    KAFKA -->|"Status Events"| SSE
```

### Component Responsibilities

| Component | Technology | Responsibility |
| :--- | :--- | :--- |
| **Storefront UI** | Next.js (React, TypeScript, Tailwind CSS) | Product grid, live countdown timer, remaining stock badge, "Buy Now" action with request idempotency key, real-time order state timeline (`Reserved` → `Processing Payment` → `Confirmed` / `Failed` / `Expired`). |
| **API & Reservation Service** | Spring Boot (Java 21) | Exposes REST endpoints, validates sale window & user identity, executes atomic Redis Lua scripts, emits Kafka events, manages SSE client connections. |
| **Expiry Sweeper** | Spring Boot (`@Scheduled`) | Periodically queries Redis `ZSET` for expired holds, atomically releases stock back to the pool, updates status, and broadcasts stock updates. |
| **Order & Payment Worker** | Spring Boot Kafka Consumer | Consumes `OrderRequested`, simulates payment with configurable latency/failure, writes idempotent order records to PostgreSQL, emits outcome events, routes poison pills to DLT. |
| **Stock Release Worker** | Spring Boot Kafka Consumer | Consumes `OrderFailed` / `ReservationExpired` events and atomically restores inventory in Redis (only once per `reservationId`). |
| **In-Memory Store** | Redis (or Valkey) | Source of truth for *hot* flash-sale counters, active reservations, per-user hold sets, expiry sorted set, and Pub/Sub channel for real-time fan-out. |
| **Event Broker** | Apache Kafka (KRaft mode) | Decouples fast HTTP reservation path from slower payment + DB writes; absorbs traffic bursts; provides durability, retries, and DLT. |
| **Relational DB** | PostgreSQL 16+ | Source of truth for *durable* records: product catalog, flash sale config, orders, payment logs, reservation audit trail, and idempotency ledger (`processed_events`). |
| **Load Generator** | Grafana k6 (or Apache JMeter) | Simulates hundreds/thousands of virtual users firing concurrent `POST /reservations` calls to verify zero overselling and measure latency. |
| **Observability (Optional Final Phase)** | Spring Actuator + Prometheus + Grafana | Visualizes request rate, p95/p99 latency, oversell counter, active reservations, Kafka lag, and DLT depth. |

---

## 4. Detailed Feature Plan

### 4.1 Core Features (Directly from Documentation)
1. **Live Flash Sale Storefront**
   - Lists active and upcoming flash sale products with image, name, original vs. sale price, total stock, and live remaining stock.
   - Real-time countdown timer (`Starts in...` / `Ends in...` / `Sold Out` / `Ended`).
   - Disable "Buy Now" button when sale hasn't started, ended, or stock hits `0`.
   - User switcher dropdown (e.g., `alice`, `bob`, `charlie`, plus "Random User") to easily test multi-user contention in the browser.

2. **Atomic Inventory Reservation**
   - Clicking **"Buy Now"** sends `POST /api/v1/flash-sales/{productId}/reservations` with an `Idempotency-Key` header.
   - Executes atomic Redis Lua script:
     - Verifies sale is active and stock >= requested quantity.
     - Verifies user hasn't exceeded `maxPerUser` limit (default: 1).
     - Decrements available stock.
     - Stores reservation hash with `status = RESERVED` and `expiresAt` (default: 5 minutes, configurable down to 15–30s for easy testing!).
     - Adds `reservationId` to `reservations:expiring` sorted set.
   - Returns `202 Accepted` with `reservationId` and `expiresAt`, or `409 Conflict` (`SOLD_OUT` / `LIMIT_EXCEEDED` / `SALE_INACTIVE`).

3. **Asynchronous Order Processing**
   - Fast API response: publishes `OrderRequested` to Kafka topic `order-requests` immediately after reservation (or upon user clicking "Pay Now" in checkout).
   - Background Kafka consumer simulates payment (e.g., 500ms–2s delay, configurable failure rate).
   - Persists order in PostgreSQL with strict state transitions and unique constraint on `reservation_id`.
   - Publishes `OrderConfirmed` or `OrderFailed` to `order-events`.

4. **Automatic Stock Release**
   - **On Payment Failure:** `OrderFailed` consumer runs atomic Lua release script.
   - **On Timeout / Expiry:** Scheduled sweeper scans `reservations:expiring` for entries where `score <= now()`, marks reservation `EXPIRED`, deletes user hold flag, increments available stock, and publishes `StockUpdated` / `ReservationExpired`.
   - **On Manual Cancel:** User can click "Cancel Reservation" to trigger immediate atomic release.

5. **Real-Time Notifications (SSE)**
   - `GET /api/v1/stream/products` streams live stock counts to *all* browsers whenever a reservation, cancellation, expiry, or failure changes stock.
   - `GET /api/v1/stream/orders/{reservationId}` (or per-user stream) pushes live state transitions:
     `RESERVED` → `PAYMENT_PROCESSING` → `CONFIRMED` | `FAILED` | `EXPIRED` | `CANCELLED`.
   - Automatic reconnection and initial snapshot resync on reconnect so no stale numbers persist.

6. **Fault Tolerance, Retries & Dead-Letter Queue**
   - **Idempotent Consumers:** `processed_events` table prevents duplicate processing if Kafka redelivers a message.
   - **Retry with Exponential Backoff:** Transient payment/DB failures retry (e.g., 3 attempts: 1s → 2s → 4s).
   - **Dead-Letter Topic (`order-requests-dlt`):** Messages failing after max retries land in DLT with original payload + error metadata headers for inspection and replay.

7. **Containerized Local Environment**
   - Single `docker compose up` starts PostgreSQL, Redis/Valkey, Kafka (KRaft), Kafka UI (e.g., Provectus/AKHQ), backend, and frontend.

### 4.2 High-Value Learning & Demo Features (Recommended Additions)
- **Concurrency Mode Switch (Learning Toggle):** Switch between `NAIVE_DB`, `PESSIMISTIC_LOCK`, `OPTIMISTIC_LOCK`, and `REDIS_LUA` in the backend config to benchmark and watch race conditions happen live before fixing them.
- **Admin / Chaos Control Panel (Minimal UI or REST):**
  - Reset & re-seed a flash sale with `N` items in 1 click.
  - Adjust simulated payment failure rate (`0%`–`100%`) and latency (`ms`).
  - Toggle "Force Poison Pill" to trigger DLT routing on demand.
  - View **Invariant Audit** (`initialStock`, `redisStock`, `activeReservations`, `confirmedOrders`, `oversellCount`).
- **Load Test Scripts (`load-tests/`):** Ready-to-run k6 scripts for thundering herd (500 VUs racing for 20 items) and sustained burst tests.

---

## 5. Data Design & State Machines

### 5.1 Order / Reservation State Machine

```mermaid
stateDiagram-v2
    [*] --> RESERVED: Atomic Redis Lua reserve succeeds
    RESERVED --> PAYMENT_PROCESSING: OrderRequested consumed
    RESERVED --> EXPIRED: TTL elapsed (Sweeper)
    RESERVED --> CANCELLED: User cancels
    PAYMENT_PROCESSING --> CONFIRMED: Payment succeeds & DB saved
    PAYMENT_PROCESSING --> FAILED: Payment fails (retries exhausted)
    PAYMENT_PROCESSING --> DEAD_LETTER: Unexpected/poison-pill error
    EXPIRED --> [*]
    CANCELLED --> [*]
    FAILED --> [*]
    CONFIRMED --> [*]
    DEAD_LETTER --> [*]
```

*Stock is returned to the pool **exactly once** when transitioning from `RESERVED` or `PAYMENT_PROCESSING` into `EXPIRED`, `CANCELLED`, or `FAILED`.*

### 5.2 PostgreSQL Schema (Core Tables)

| Table | Key Columns | Purpose & Constraints |
| :--- | :--- | :--- |
| `products` | `id (UUID PK)`, `sku (UNIQUE)`, `name`, `description`, `price_cents`, `sale_price_cents`, `total_stock (INT CHECK >= 0)`, `available_stock (INT CHECK >= 0)`, `sale_starts_at`, `sale_ends_at`, `version (BIGINT)` | Product & flash sale metadata. `version` supports optimistic locking comparison; `CHECK >= 0` guards naive DB experiments. |
| `users` | `id (UUID PK)`, `username (UNIQUE)`, `email`, `created_at` | Seeded demo users for multi-user UI & testing. |
| `reservations` | `id (UUID PK)`, `product_id (FK)`, `user_id (FK)`, `quantity`, `status`, `expires_at`, `created_at`, `updated_at` | Durable audit trail of reservations. |
| `orders` | `id (UUID PK)`, `reservation_id (UUID UNIQUE NOT NULL)`, `product_id (FK)`, `user_id (FK)`, `quantity`, `amount_cents`, `status`, `payment_reference`, `failure_reason`, `created_at`, `updated_at` | **Unique `reservation_id`** enforces idempotency — duplicate Kafka messages cannot create duplicate orders. |
| `processed_events` | `event_id (UUID PK)`, `topic`, `consumer_group`, `processed_at` | Deduplication ledger for at-least-once Kafka consumers. |
| `outbox_events` *(Phase 5/6)* | `id (UUID PK)`, `aggregate_type`, `aggregate_id`, `event_type`, `payload (JSONB)`, `published (BOOL)`, `created_at` | Reliable dual-write publishing via Transactional Outbox pattern. |

### 5.3 Redis Key Design & Atomic Lua Scripts

| Key Pattern | Redis Type | Purpose |
| :--- | :--- | :--- |
| `sale:{productId}:stock` | `STRING` (integer) | Current available inventory counter. |
| `sale:{productId}:meta` | `HASH` | Cached `saleStartsAt`, `saleEndsAt`, `maxPerUser`, `priceCents`. |
| `sale:{productId}:buyers` | `HASH` (`userId` → `qty`) | Enforces per-user purchase limits atomically. |
| `reservation:{reservationId}` | `HASH` | `productId`, `userId`, `qty`, `status`, `createdAt`, `expiresAt`. |
| `reservations:expiring` | `ZSET` | Member = `reservationId`, Score = `expiresAtEpochMs`. Polled by sweeper. |
| `channel:stock-updates` | `Pub/Sub` | Broadcasts `{ productId, availableStock, timestamp }` to all backend instances for SSE fan-out. |
| `channel:order-updates` | `Pub/Sub` | Broadcasts `{ reservationId, userId, status, reason }` to SSE clients. |

**Atomic Reserve Lua Script Logic (`reserve.lua`):**
1. Read `stock = tonumber(redis.call('GET', stockKey))`. If missing or `< qty`, return `SOLD_OUT`.
2. Read `userBought = tonumber(redis.call('HGET', buyersKey, userId)) or 0`. If `userBought + qty > maxPerUser`, return `LIMIT_EXCEEDED`.
3. `DECRBY stockKey qty`
4. `HINCRBY buyersKey userId qty`
5. `HSET reservationKey ... status 'RESERVED'`
6. `ZADD expiringZset expiresAtMs reservationId`
7. Return `OK` + remaining stock.

**Atomic Release Lua Script Logic (`release.lua`):**
1. Read `status = redis.call('HGET', reservationKey, 'status')`.
2. If not `'RESERVED'` and not `'PAYMENT_PROCESSING'`, return `NOOP` (prevents double-release!).
3. `HSET reservationKey status newStatus` (e.g., `EXPIRED`, `CANCELLED`, `FAILED`).
4. `INCRBY stockKey qty`
5. `HINCRBY buyersKey userId -qty` (cleanup if 0).
6. `ZREM expiringZset reservationId`
7. Return `RELEASED` + new stock.

---

## 6. Kafka Event Architecture

| Topic | Partitions | Key | Event Types | Producer → Consumer |
| :--- | :--- | :--- | :--- | :--- |
| `order-requests` | 3 (learn partitioning!) | `productId` or `reservationId` | `OrderRequested` | API Service → Order/Payment Consumer |
| `order-events` | 3 | `reservationId` | `OrderConfirmed`, `OrderFailed`, `ReservationExpired` | Payment Consumer / Sweeper → Stock Release Consumer + SSE Broadcaster |
| `order-requests-dlt` | 1 | `reservationId` | Failed `OrderRequested` + error headers | Error Handler → DLT Inspector / Manual Replay |

### Standard Event Envelope (JSON)
```json
{
  "eventId": "uuid-v4",
  "eventType": "OrderRequested",
  "occurredAt": "2026-12-21T15:40:00Z",
  "version": 1,
  "correlationId": "trace-uuid",
  "payload": {
    "reservationId": "uuid",
    "productId": "uuid",
    "userId": "uuid",
    "quantity": 1,
    "amountCents": 4999,
    "simulatePayment": "SUCCESS | FAIL | TIMEOUT | POISON_PILL"
  }
}
```

---

## 7. REST & SSE API Contract

| Method | Endpoint | Description | Status Codes |
| :--- | :--- | :--- | :--- |
| `GET` | `/api/v1/products` | List flash sale products with live Redis stock. | `200 OK` |
| `GET` | `/api/v1/products/{id}` | Product detail + live stock count. | `200 OK`, `404 Not Found` |
| `POST` | `/api/v1/flash-sales/{productId}/reservations` | Atomically reserve item(s). Headers: `X-User-Id`, `Idempotency-Key`. | `202 Accepted`, `409 Conflict` (`SOLD_OUT` / `LIMIT_EXCEEDED`), `400 Bad Request` |
| `GET` | `/api/v1/reservations/{reservationId}` | Check current reservation & order state. | `200 OK`, `404 Not Found` |
| `DELETE` | `/api/v1/reservations/{reservationId}` | Manually cancel active reservation and release stock. | `200 OK`, `409 Conflict` |
| `GET` | `/api/v1/orders?userId=...` | List user's orders. | `200 OK` |
| `GET` | `/api/v1/stream/products` | **SSE:** live stock updates for all products. | `200 OK (text/event-stream)` |
| `GET` | `/api/v1/stream/reservations/{reservationId}` | **SSE:** live status updates for one reservation/order. | `200 OK (text/event-stream)` |
| `POST` | `/api/v1/admin/sales/{productId}/reset` | *(Learning)* Reset sale stock & clear reservations. | `200 OK` |
| `GET` | `/api/v1/admin/audit/{productId}` | *(Learning)* Verify stock invariant (detect overselling!). | `200 OK` |
| `POST` | `/api/v1/admin/dlt/replay` | *(Learning)* Replay messages from DLT. | `202 Accepted` |

---

## 8. Recommended Monorepo Structure

```text
sale-inventory/
├── docs/
│   ├── documentation.md               # Original high-level doc
│   ├── architecture-and-feature-plan.md
│   └── phase-execution-plan.md
├── infra/
│   ├── docker-compose.yml             # Postgres, Redis/Valkey, Kafka (KRaft), Kafka UI, optional Prometheus/Grafana
│   ├── prometheus.yml                 # Metrics scrape config (final phase)
│   └── scripts/
│       └── init-db.sql                # Optional seed script
├── backend/                           # Spring Boot 3.x (Java 21, Maven/Gradle)
│   ├── src/main/java/com/flashsale/
│   │   ├── config/                    # Redis, Kafka, SSE, Scheduling configs
│   │   ├── controller/                # Product, Reservation, Order, Stream, Admin controllers
│   │   ├── service/                   # ReservationService, PaymentSimulator, StockAuditService
│   │   ├── repository/                # Spring Data JPA repositories
│   │   ├── entity/                    # Product, User, Reservation, Order, ProcessedEvent
│   │   ├── redis/                     # Lua script loaders & Redis gateway
│   │   ├── kafka/                     # Event DTOs, Producers, Consumers, DLT handler
│   │   └── scheduler/                 # ReservationExpirySweeper
│   ├── src/main/resources/
│   │   ├── application.yml
│   │   ├── db/migration/              # Flyway SQL migrations
│   │   └── lua/                       # reserve.lua, release.lua
│   └── src/test/                      # Unit + Testcontainers concurrency tests
├── frontend/                          # Next.js (App Router, TypeScript, Tailwind)
│   ├── app/                           # Pages: /, /products/[id], /orders, /admin
│   ├── components/                    # CountdownTimer, StockBadge, BuyButton, OrderTimeline
│   └── lib/                           # API client, SSE hook, types
├── load-tests/                        # k6 scripts
│   ├── thundering-herd.js             # N concurrent VUs fighting for M items
│   └── mixed-checkout.js              # Reserve + pay + fail + expire mix
└── README.md
```

---

## 9. Testing, Fault Tolerance & Security Considerations

- **Concurrency Invariant Testing:** Every phase runs a `k6` script (e.g., 200 VUs, 20 items) followed by `GET /api/v1/admin/audit/{productId}` asserting `oversellCount === 0`.
- **Integration Testing:** Use **Testcontainers** for real PostgreSQL, Redis, and Kafka instances in Spring Boot tests (no fake mocks for Lua or Kafka!).
- **Fault Injection Scenarios (Learning Focus):**
  1. Kill Kafka broker temporarily → verify graceful error / recovery.
  2. Force duplicate `OrderRequested` message → verify idempotent consumer skips duplicate.
  3. Force 50% payment failures → verify stock automatically bounces back in Redis and UI.
  4. Never pay a reservation (short TTL = 20s) → verify sweeper releases stock back to pool.
  5. Run 2 backend instances behind different ports → verify Redis Pub/Sub keeps both SSE streams in sync.
- **Security Hygiene (Lightweight):**
  - Validate positive integer quantities and server-side prices (never trust price from client).
  - Parameterized SQL / JPA queries (no SQL injection).
  - Simple rate limiting note (token bucket in Redis as an optional stretch exercise).
  - CORS restricted to local frontend origin.

---

## 10. Key Technical Decisions Summary

| Decision | Chosen Option | Alternative Considered | Why Chosen for Learning |
| :--- | :--- | :--- | :--- |
| **Atomic Counter Mechanism** | Redis Lua Script | Naive `DECR` / DB row lock | Zero race windows, single round-trip, teaches Redis scripting. |
| **Expiration Mechanism** | Redis `ZSET` + Sweeper | Keyspace Notifications | Reliable across restarts; teaches why pub/sub expiry alone is dangerous. |
| **Real-Time Protocol** | Server-Sent Events (SSE) | WebSockets | One-way push fits naturally; lower complexity; native auto-reconnect. |
| **Kafka Mode** | KRaft (No ZooKeeper) | ZooKeeper mode | Modern Kafka standard, fewer moving parts in Docker Compose. |
| **Schema Migrations** | Flyway | `ddl-auto: update` | Versioned, repeatable SQL schemas; teaches real backend discipline. |
| **Load Testing** | Grafana k6 | Apache JMeter | Lightweight JS scripts, clean CLI metrics, great threshold assertions. |
