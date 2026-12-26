# Real-Time Flash Sale & Inventory Reservation System

A hands-on learning project for mastering distributed systems, high-concurrency handling, event-driven architecture, and real-time web updates using a 100% open-source stack.

## Documentation & Plans
- [Original Documentation](docs/documentation.md)
- [Architecture & Feature Plan](docs/architecture-and-feature-plan.md)
- [12-Phase Execution Plan](docs/phase-execution-plan.md)

## Repository Structure
```text
sale-inventory/
├── docs/          # Architecture specs and phase execution plans
├── infra/         # Docker Compose stack & verification scripts
├── backend/       # Spring Boot 3 (Java 21) service (upcoming phase)
├── frontend/      # Next.js (App Router) storefront (upcoming phase)
└── load-tests/    # Grafana k6 load testing scripts (upcoming phase)
```

## Quick Start (Infrastructure)

1. Start Docker Desktop.
2. Start all infrastructure services (PostgreSQL 16, Redis 7, Kafka KRaft, Kafka UI):
   ```powershell
   docker compose -f infra/docker-compose.yml up -d
   ```
3. Run the end-to-end verification script:
   ```powershell
   .\infra\scripts\verify-infra.ps1
   ```
4. Access Kafka UI at `http://localhost:8085`.

## Local Ports
| Service | Port | Notes |
| :--- | :---: | :--- |
| PostgreSQL 16 | `5432` | DB: `flashsale`, User: `flashsale` |
| Redis 7 | `6379` | Append-only persistence enabled |
| Apache Kafka (KRaft) | `9092` | Host listener (`kafka:29092` inside Docker) |
| Kafka UI | `8085` | Local topic & message inspector |
