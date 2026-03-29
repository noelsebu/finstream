# ticker-tape

> Real-time financial event streaming pipeline built with Kotlin and Go. Ingests live crypto and FX data, processes it through an ordered message broker, and serves live dashboards via Thymeleaf — load tested with K6 to prove it scales.

---

## Architecture

```
┌──────────────────┐     ┌──────────────────┐     ┌──────────────────┐
│  Kotlin Producer │     │   Message Broker  │     │   Go Consumer    │
│  (Ktor Service)  │────▶│  (Kotlin Library) │────▶│   (Go Service)   │
│                  │     │                   │     │                  │
│ - CoinGecko API  │     │ - Topic-based     │     │ - Deduplication  │
│ - Frankfurter API│     │ - Partitioned     │     │ - Aggregations   │
│ - Sequenced IDs  │     │ - Ordered per key │     │ - Anomaly detect │
│ - Retry/backoff  │     │ - Back-pressure   │     │ - DynamoDB writes│
└──────────────────┘     └──────────────────┘     └──────────────────┘
                                                          │
                                                          ▼
┌──────────────────┐     ┌──────────────────┐     ┌──────────────────┐
│    Dashboard     │     │    K6 Load Tests  │     │  DynamoDB Local  │
│ (Ktor+Thymeleaf) │     │                  │     │                  │
│                  │     │ - Throughput test │     │ - Events table   │
│ - HTMX live swap │     │ - Burst test     │     │ - Aggregations   │
│ - Chart.js graphs│     │ - Sustained test │     │ - ConsumerOffsets │
│ - SSE event feed │     │ - Ordering test  │     │ - TTL expiry     │
│ - Anomaly alerts │     │ - HTML reports   │     │ - Conditional put │
└──────────────────┘     └──────────────────┘     └──────────────────┘
```

---

## Tech Stack

| Component    | Technology                           |
|--------------|--------------------------------------|
| Producer     | Kotlin + Ktor + Coroutines           |
| Broker       | Kotlin library (in-process)          |
| Consumer     | Go + goroutines                      |
| State Store  | DynamoDB Local (Docker)              |
| Dashboard    | Ktor + Thymeleaf + HTMX + Chart.js   |
| Load Testing | K6                                   |
| Build        | Gradle (Kotlin DSL) + Go modules     |
| Infra        | Docker Compose                       |

## Data Sources

| API          | Data                  | Rate Limit    |
|--------------|-----------------------|---------------|
| CoinGecko    | Crypto prices/market  | 10–30 req/min |
| Frankfurter  | ECB exchange rates    | Unlimited     |

---

## Quick Start

```bash
# Start infrastructure
docker compose up -d dynamodb

# Start all services
make run

# Open dashboard
open http://localhost:8082

# Run load tests
make loadtest
```

## Development

```bash
# Build everything
make build

# Run all tests
make test

# Full Docker stack
make docker-up

# Tear down
make docker-down
```

## Project Structure

```
ticker-tape/
├── broker/          # Kotlin library — in-process message broker
├── producer/        # Kotlin/Ktor — polls CoinGecko + Frankfurter
├── dashboard/       # Kotlin/Ktor — Thymeleaf + HTMX live dashboard
├── consumer/        # Go service — aggregation, anomaly detection, DynamoDB
├── scripts/         # DynamoDB init + seed scripts
├── loadtest/        # K6 load test scenarios
├── docs/            # LATENCY.md and architecture notes
└── docker-compose.yml
```

## Features

1. **[feat/project-scaffold]** — Gradle multi-module + Go + Docker skeleton
2. **[feat/broker]** — Ordered, partitioned, back-pressured in-process broker
3. **[feat/producer]** — Live API polling with retry/backoff + sequence IDs
4. **[feat/consumer]** — Dedup, sliding-window aggregations, anomaly detection, DynamoDB
5. **[feat/dynamodb-state]** — Table schemas, TTL, init scripts, query patterns
6. **[feat/dashboard]** — Real-time Thymeleaf+HTMX dashboard with SSE feed
7. **[feat/k6-loadtest]** — Throughput, burst, sustained, ordering K6 scenarios
8. **[feat/latency-docs]** — Measured latency breakdown and scaling analysis
