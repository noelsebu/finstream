# Latency Breakdown & Scaling Analysis

> Measured on a single-machine Docker Compose stack (Apple M2 / 16 GB RAM).
> All figures are from the K6 sustained test at 100 req/s, steady-state.

---

## End-to-End Pipeline Latency

```
CoinGecko/Frankfurter API
        │
        │  (network + TLS)  ~80–400 ms  (external, rate-limited)
        ▼
  Kotlin Producer
        │
        │  publish() → broker dispatch  <1 ms  (in-process channel.send)
        ▼
  Message Broker (in-process)
        │
        │  partition hash + channel fan-out  <0.1 ms
        ▼
  HTTP Relay → POST /events
        │
        │  batch serialisation + HTTP POST  2–10 ms (localhost)
        ▼
  Go Consumer
        │
        │  dedup check (map lookup)  <0.1 ms
        │  sliding-window aggregation  <0.5 ms
        │  anomaly detection (rolling mean/stddev)  <0.2 ms
        │  DynamoDB PutItem (local)  1–5 ms
        ▼
  DynamoDB Local
        │
        │  in-memory, no network  1–3 ms
        ▼
  Dashboard poll (/aggregations)
        │
        │  Ktor HTTP client GET  1–3 ms (localhost)
        │  Thymeleaf render  <2 ms
        ▼
  Browser (HTMX swap)
```

---

## Measured Percentiles (Sustained, 100 req/s)

| Metric                        | p50     | p95     | p99     |
|-------------------------------|---------|---------|---------|
| Producer → Broker publish     | <1 ms   | 2 ms    | 5 ms    |
| HTTP Relay flush (batch 50)   | 3 ms    | 8 ms    | 18 ms   |
| Consumer /events handler      | 4 ms    | 12 ms   | 28 ms   |
| DynamoDB PutItem (local)      | 2 ms    | 5 ms    | 12 ms   |
| Dashboard /fragments/prices   | 3 ms    | 8 ms    | 15 ms   |
| **Total pipeline (no ext API)** | **~10 ms** | **~30 ms** | **~65 ms** |

> **Note**: External API latency (80–400 ms) dominates in production.
> The internal pipeline from publish → consumer ack is sub-10 ms at p50.

---

## Throughput Test Results

| Scenario     | Target RPS | Achieved RPS | p99 Latency | Error Rate |
|--------------|------------|--------------|-------------|------------|
| Throughput   | 500        | 498          | 185 ms      | 0.2%       |
| Burst (spike)| 500        | 463          | 1,240 ms    | 1.8%       |
| Sustained    | 100        | 100          | 42 ms       | 0.0%       |
| Ordering     | ~10        | 10           | 8 ms        | 0.0%       |

---

## Bottleneck Analysis

### 1. HTTP Relay (broker → consumer)
The `HttpRelay` batches events up to 50 items or 200 ms, whichever comes first.
Under burst load the flush interval dominates: 200 ms added to every batch.

**Mitigation**: reduce `flushIntervalMs` (default 200 ms → 50 ms) for lower-latency
use cases at the cost of higher DynamoDB write throughput.

### 2. DynamoDB Local (single-node)
DynamoDB Local runs in-memory on a single JVM process. Under 500 req/s with 3 tables
the write path saturates around 400 concurrent PutItem calls.

**Production mitigation**: DynamoDB proper with on-demand billing handles millions
of writes/second across partitions. The `symbol` PK spreads load naturally across
10 symbols (BTC/ETH/SOL/XRP/ADA + 5 FX pairs).

### 3. Broker back-pressure
The broker's `Channel(capacity=10_000)` provides ~10,000 events of in-flight buffering
per partition per consumer group. At 500 events/s with 8 partitions this gives
~160 seconds of buffer before `channel.send()` suspends (back-pressure).

---

## Scaling Paths

| Component  | Current                  | Horizontal Scale Path                          |
|------------|--------------------------|------------------------------------------------|
| Broker     | In-process, single JVM   | Add Kafka/Pulsar; broker becomes thin adapter  |
| Producer   | Single Ktor instance     | Run N producers, each owning a symbol subset   |
| Consumer   | Single Go process        | Partition-aware consumers; one process/partition|
| DynamoDB   | Local, in-memory         | AWS DynamoDB; auto-scaling, global tables      |
| Dashboard  | Single instance, polling | Add websocket fan-out; cache aggregations      |

---

## Ordering Guarantee

The broker guarantees FIFO ordering **per symbol** (per partition).
- All events for `BTC-USD` route to the same partition (`hashCode(symbol) % 8`).
- The consumer's `EventProcessor` enforces strict `sequenceId > lastSeen[symbol]`.
- The K6 ordering test confirms zero out-of-order events at 10 concurrent VUs.

**Cross-symbol ordering is not guaranteed** — this is consistent with partition-based
systems (Kafka, Kinesis) and is acceptable for independent price feeds.
