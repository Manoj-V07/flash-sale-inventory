# Project Documentation: Real-Time Flash Sale & Inventory Reservation System

---

## 1. Purpose of the Project
The primary purpose of this project is to **learn and master distributed systems, high-concurrency handling, and event-driven architecture** using a modern full-stack ecosystem. 

Instead of building a basic CRUD application, this project simulates a high-traffic production scenario where multiple users compete for limited resources simultaneously. It provides hands-on experience with:
- Preventing race conditions and overselling under heavy load.
- Decoupling synchronous user requests from heavy background processing using message queues.
- Delivering real-time state updates to the frontend.
- Containerizing and orchestrating a multi-service architecture locally.

---

## 2. Problem Statement
In e-commerce flash sales (e.g., limited-edition product drops or ticket bookings), thousands of users attempt to purchase a small number of items within seconds. Traditional database-only architectures struggle under this load because:
1. **Race Conditions & Overselling:** Concurrent `SELECT` and `UPDATE` queries on a relational database can allow multiple users to buy the same last item.
2. **Database Bottlenecks:** Direct database writes for every incoming request cause connection pool exhaustion and high latency.
3. **Poor User Experience:** Users do not see live inventory changes and often experience timeouts or stale "In Stock" pages.

**Goal:** Design and build a resilient, real-time system that handles high-concurrency item reservations atomically, processes orders asynchronously, and streams live stock and order status updates to users without overselling.

---

## 3. Features of the Project
- **Live Flash Sale Storefront:** Product listing with real-time countdown timers and live remaining stock counts.
- **Atomic Inventory Reservation:** Instant stock validation and temporary cart/checkout holds (e.g., 5-minute TTL) so items are not oversold.
- **Asynchronous Order Processing:** Non-blocking order creation, simulated payment processing, and order confirmation via event-driven pipelines.
- **Automatic Stock Release:** If a user fails to complete payment or the reservation expires, the held stock is automatically released back into the pool.
- **Real-Time Notifications:** Live updates pushed to the user's browser (e.g., `Reserved` → `Processing Payment` → `Confirmed` or `Failed`) without manual page refreshes.
- **Fault Tolerance & Retries:** Dead-Letter Queue (DLQ) handling for failed order/payment events and idempotent consumers to prevent duplicate orders.
- **Containerized Environment:** One-command local setup for all services, databases, and brokers.

---

## 4. End-to-End Workflow

1. **Browse & Live Updates (Frontend → Backend):**
   - The user opens the Next.js storefront.
   - Next.js fetches initial product details from Spring Boot and opens a **Server-Sent Events (SSE)** or **WebSocket** connection to receive live stock updates.

2. **Reservation Request (Next.js → Spring Boot → Redis):**
   - The user clicks **"Buy Now"**.
   - Spring Boot receives the request and executes an **atomic decrement** in **Redis** (e.g., `DECR` or a Lua script).
   - If the remaining stock is `< 0`, Redis rolls back / rejects it, and Spring Boot immediately returns `409 Conflict (Sold Out)`.
   - If stock is available, Spring Boot creates a temporary reservation key in Redis with a **TTL (e.g., 5 minutes)** and returns `202 Accepted (Reserved)`.

3. **Event Publishing (Spring Boot → Kafka):**
   - Spring Boot publishes an `OrderRequested` event to a **Kafka** topic (`order-requests`).
   - The HTTP request finishes quickly, keeping the API responsive.

4. **Asynchronous Processing (Kafka → Spring Boot Consumer → PostgreSQL):**
   - A Spring Boot Kafka consumer reads the `OrderRequested` event.
   - It simulates payment validation and persists the order record in **PostgreSQL**.
   - **On Success:** Publishes an `OrderConfirmed` event.
   - **On Failure:** Publishes an `OrderFailed` event, which triggers a consumer to increment the stock back in **Redis** (releasing the reservation). Failed messages after max retries are routed to a **Dead-Letter Topic (DLT)**.

5. **Real-Time UI Feedback (Spring Boot → Next.js):**
   - As stock changes in Redis or order status updates in Kafka, Spring Boot pushes the update over **SSE/WebSockets** to Next.js.
   - The user sees their order status transition in real time, and all connected users see the updated stock count immediately.

---

## 5. Tools Used (100% Open Source)

| Category | Tool | License / Notes |
| :--- | :--- | :--- |
| **Frontend** | **Next.js** (React) | MIT License — App Router, SSR/CSR, real-time UI updates. |
| **Backend** | **Spring Boot** (Java) | Apache 2.0 License — REST APIs, Spring Data Redis, Spring Kafka, WebSocket/SSE. |
| **In-Memory Store** | **Redis** | BSD-3-Clause / RSALv2/SSPLv1 (or **Valkey**, BSD-3-Clause) — Atomic counters, TTL reservations, caching. |
| **Message Broker** | **Apache Kafka** | Apache 2.0 License — Event streaming, decoupled order pipeline, KRaft mode (no ZooKeeper). |
| **Database** | **PostgreSQL** | PostgreSQL License — Persistent storage for products, orders, and user records. |
| **Containerization** | **Docker & Docker Compose** | Apache 2.0 License — Containerizing services and orchestrating the local stack. |
| **Load Testing** | **Grafana k6** or **Apache JMeter** | AGPL-3.0 (k6) / Apache 2.0 (JMeter) — Simulating thousands of concurrent "Buy Now" requests. |
| **Version Control** | **Git** | GPL-2.0 — Source code management. |

---

If you'd like, I can save this as a `README.md` in a new project folder and start scaffolding the `docker-compose.yml` and directory structure for you.