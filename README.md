# Isogi — Fast, Single-Binary Streaming Feature Store in Rust

[![CI](https://github.com/isogi-dev/isogi/actions/workflows/ci.yml/badge.svg)](https://github.com/isogi-dev/isogi/actions/workflows/ci.yml)
[![Kafka Connect E2E](https://github.com/isogi-dev/isogi-kafka-connect/actions/workflows/e2e.yml/badge.svg)](https://github.com/isogi-dev/isogi-kafka-connect/actions/workflows/e2e.yml)
![Status](https://img.shields.io/badge/status-v0.1.0--alpha-orange)
![License](https://img.shields.io/badge/license-Apache--2.0-blue)

**Real-time rolling-window ML features in a single Rust binary — no Flink, no Spark, no Redis. Just Isogi + the Postgres you already run.**

Built for teams that need sliding-window velocity features (fraud/risk scoring, rate signals, abuse detection) with zero training-serving skew:
1. **Postgres** (mandatory Online Store) for durable, low-latency serving, tile checkpoints, transactional outbox, and optional `event_id` deduplication.
2. **DuckDB / Parquet** (default embedded Offline Store) or **ClickHouse** (HTTP, `ReplacingMergeTree` + native `ASOF LEFT JOIN`) for leak-free point-in-time training data.
3. **Kafka Connect / Redpanda Connect** ready via [`isogi-dev/isogi-kafka-connect`](https://github.com/isogi-dev/isogi-kafka-connect).

## Architecture

```text
   Kafka / Redpanda Connect / HTTP JSON
                   │
                   ▼
           POST /v1/ingest
       (optional event_id dedup)
                   │
                   ▼
    In-Memory Tiled Window Engine
  (sum/count/avg/min/max/approx_distinct,
   where filters, late folding, checkpoints)
                   │
       ┌───────────┴───────────┐
       ▼                       ▼
   Postgres              Offline Outbox
 (online_features +          Drainer
  engine_tile_state +          │
  ingest_dedup)       ┌────────┴────────┐
       │              ▼                 ▼
  [--read-cache]   DuckDB           ClickHouse
       │         (+ Parquet)      (HTTP + Parquet)
       ▼              └────────┬────────┘
 /v1/features/online           ▼
 /metrics              /v1/features/offline
 /health               isogi join / materialize
```

## Cargo Workspace Layout

- `crates/core`: Shared types, `features.yaml` parser, validation (including `where` filters), duration parsing, RFC3339/epoch-ms timestamps, error types.
- `crates/engine`: Tiled sliding-window state machine (`SUM`, `COUNT`, `AVG`, `MIN`, `MAX`, `approx_distinct` HyperLogLog), `where` filter predicates, eviction, out-of-order late-event folding, and serializable checkpoints.
- `crates/store-online`: Postgres schema migrations, batched `UNNEST` upserts (`online_features`, `engine_tile_state`, `offline_outbox`, `ingest_dedup`), registry persistence, and point lookups.
- `crates/store-offline`: Pluggable `OfflineStore` supporting embedded **DuckDB** (default, Arrow `RecordBatch` appender + `ASOF LEFT JOIN` + Parquet export + batch `join`) and **ClickHouse** over HTTP (`ReplacingMergeTree` + native `ASOF LEFT JOIN` + `FORMAT Parquet`).
- `crates/server`: Axum HTTP server wiring `/health`, `/metrics` (Prometheus), `/v1/ingest` (with optional `event_id` deduplication), `/v1/features/online`, and `/v1/features/offline`.
- `crates/cli`: Single `isogi` binary with `apply`, `serve`, `materialize`, and `join` commands (with structured `tracing` logs, optional `LOG_FORMAT=json`).

## Quickstart

### 1. Start Postgres

```bash
docker compose up -d
```

### 2. Configure environment

On macOS with Homebrew DuckDB:

```bash
export DUCKDB_LIB_DIR=/opt/homebrew/opt/duckdb/lib
export DYLD_LIBRARY_PATH=/opt/homebrew/opt/duckdb/lib
export DATABASE_URL=postgres://fs:fs@localhost:5432/feature_store
```

### 3. Apply `features.yaml`

```bash
cargo run --bin isogi -- apply --config features.yaml --database-url "$DATABASE_URL"
```

### 4. Start the server

```bash
cargo run --bin isogi -- serve \
  --config features.yaml \
  --database-url "$DATABASE_URL" \
  --duckdb-path data/offline.duckdb \
  --bind 127.0.0.1:8080
```

For single-node deployments, add `--read-cache` (or `READ_CACHE=1`, optionally `--read-cache-max-entries 250000`) to enable the bounded, sharded in-memory read-through / write-through cache in front of Postgres. Cache hit/miss/eviction counters are exposed under `read_cache` on `GET /health`.

### 5. Ingest events & query features

```bash
curl -s -X POST http://127.0.0.1:8080/v1/ingest \
  -H 'content-type: application/json' \
  -d '{
    "events": [
      {"entity_key": "user_1", "timestamp": "2026-12-19T12:00:00Z", "values": {"amount": 10.0}},
      {"entity_key": "user_1", "timestamp": "2026-12-19T12:10:00Z", "values": {"amount": 25.5}},
      {"entity_key": "user_1", "timestamp": "2026-12-19T12:20:00Z", "values": {"amount": 14.5}}
    ]
  }'

curl -s -X POST http://127.0.0.1:8080/v1/features/online \
  -H 'content-type: application/json' \
  -d '{"feature_view": "user_transactions_1h", "entity_keys": ["user_1"]}'

curl -s -X POST http://127.0.0.1:8080/v1/features/offline \
  -H 'content-type: application/json' \
  -d '{
    "feature_view": "user_transactions_1h",
    "rows": [{"entity_key": "user_1", "timestamp": "2026-12-19T12:12:00Z"}]
  }'
```

### 6. Materialize offline history to Parquet & build training datasets

```bash
cargo run --bin isogi -- materialize \
  --duckdb-path data/offline.duckdb \
  --output data/user_transactions_1h.parquet \
  --feature-view user_transactions_1h

cargo run --bin isogi -- join \
  --input data/labels.parquet \
  --output data/train.parquet \
  --feature-view user_transactions_1h \
  --config features.yaml \
  --timestamp-col label_ts \
  --duckdb-path data/offline.duckdb
```

Both `--input` and `--output` accept `.parquet` or `.csv` and preserve all original label columns with leak-free point-in-time `ASOF LEFT JOIN` semantics. Works with both DuckDB and ClickHouse (`--offline-store clickhouse`).

### Fraud / Risk Features, Idempotent Ingest & Observability

```yaml
project: ecommerce_fraud

entities:
  - name: user_id
    value_type: string

feature_views:
  - name: user_fraud_1h
    entity: user_id
    tile_size: 1m
    features:
      - name: txn_count_1h
        aggregation: count
        field: amount
        window: 1h
      - name: txn_max_1h
        aggregation: max
        field: amount
        window: 1h
      - name: declined_high_value_sum_1h
        aggregation: sum
        field: amount
        window: 1h
        where:
          amount: { gte: 100.0 }
          status: "declined"
          country: { in: ["US", "GB"] }
      - name: distinct_merchants_1h
        aggregation: approx_distinct
        field: merchant_id
        window: 1h
```

- **Aggregations:** `sum`, `count`, `avg`, `min`, `max`, and `approx_distinct` (sparse HyperLogLog sketch, checkpoint-safe across restarts).
- **Filtered windows (`where`):** Scalar equality (`status: "declined"`) or operator maps (`eq`, `neq`, `gt`, `gte`, `lt`, `lte`, `in`) evaluated over `event.values` and `event.attributes`.
- **Idempotent ingestion (`event_id`):** Pass optional `event_id` on `IngestEvent` objects to deduplicate both within a batch and across retries atomically via Postgres `ingest_dedup` (zero overhead when omitted). Set `DEDUP_RETENTION=7d` (or `24h`, etc.) to periodically prune expired markers.
- **Freshness TTL & multi-view serving:** Set optional `ttl: 1h` on a `feature_view` (or pass per-request `max_age` + `null_if_stale: true`) to flag/mask stale vectors and alert on `isogi_online_stale_total` / `isogi_offline_stale_total`. Fetch multiple views for a batch of entities in **one HTTP call and one Postgres query** via `POST /v1/features/online/batch`.
- **Metrics & logging:** Scrape Prometheus exposition metrics at `GET /metrics` (request counters, dedup/prune/stale/late-drop counters, outbox lag/drains, cache stats, and latency histograms). Control structured `tracing` logs with `RUST_LOG` and `LOG_FORMAT=json`.

### Optional: Use ClickHouse as the offline store

DuckDB is the default zero-dependency offline store. Start Postgres + ClickHouse locally with the Compose profile:

```bash
docker compose --profile clickhouse up -d
```

Then pass flags (or configure `offline_store` in `features.yaml`):

```bash
cargo run --bin isogi -- serve \
  --config features.yaml \
  --database-url "$DATABASE_URL" \
  --offline-store clickhouse \
  --clickhouse-url http://localhost:8123 \
  --clickhouse-db isogi \
  --clickhouse-table offline_feature_history \
  --clickhouse-user isogi \
  --clickhouse-password isogi
```

```yaml
offline_store:
  type: clickhouse
  url: http://localhost:8123
  database: isogi
  table: offline_feature_history
```

ClickHouse uses `ReplacingMergeTree` (deduplicated by `outbox_id`) and native `ASOF LEFT JOIN` (`join_use_nulls = 1`). `isogi materialize` (`FORMAT Parquet`) and `isogi join` both work against ClickHouse, and CI tests against a real `clickhouse/clickhouse-server:24.8-alpine` container (`crates/server/tests/clickhouse_e2e.rs`).

## Showcase: Real-Time Fraud Radar

A zero-dependency live web demo lives in [examples/fraud-demo/](examples/fraud-demo/README.md):

```bash
python3 examples/fraud-demo/server.py   # http://127.0.0.1:8090
```

Streams live payments through Isogi, scores `ALLOW` / `REVIEW` / `BLOCK` in real time using `where` filters + HyperLogLog `approx_distinct`, polls `GET /metrics`, and lets you click **Inject Fraud Burst** or **Replay Duplicate Batch** (proving `event_id` deduplication prevents double-counting).

## Testing

With Docker Compose Postgres:

```bash
export TEST_DATABASE_URL="$DATABASE_URL"
cargo test --workspace
```

With Homebrew Postgres on macOS (no Docker):

```bash
brew services start postgresql@16
export TEST_DATABASE_URL="postgres://$(whoami)@localhost:5432/postgres"
cargo test --workspace
```

To run only the unit tests without Postgres:

```bash
cargo test --workspace --lib
```

The integration suite ([crates/server/tests/mvp_e2e.rs](crates/server/tests/mvp_e2e.rs)) covers:
- End-to-end ingest → Postgres → outbox drain → DuckDB `ASOF LEFT JOIN` → checkpoint restart recovery.
- Read-cache write-through, full-vector miss fill, subset safety, and stats.
- `event_id` deduplication (in-batch + cross-request retries), fraud aggregations (`max`, `where`, `approx_distinct`), and Prometheus `GET /metrics`.

A full-stack daily E2E test (`Apache Kafka 4.4 KRaft` → `Kafka Connect` plugin JAR → `Isogi` → `Postgres 16` → `DuckDB` → `Parquet`) also runs automatically in [`isogi-dev/isogi-kafka-connect`](https://github.com/isogi-dev/isogi-kafka-connect/actions/workflows/e2e.yml).

## Benchmarks (Isogi vs Feast 0.69.0, 100k entities, same Postgres 16)

Tested over real localhost TCP HTTP/1.1 keep-alive with Feast tuned (`--workers 4 --no-access-log --max-requests 0 --gc-freeze`) — see the interactive **[benchmark & architecture site](https://isogi-dev.github.io/isogi/)** ([docs/index.html](docs/index.html)) and full methodology in [benchmarks/README.md](benchmarks/README.md).

| Metric | Isogi (PG) | Isogi (`--read-cache`) | Feast 0.69.0 (`4`w) |
|---|---:|---:|---:|
| Deploy artifact | **15.3 MB** | **15.3 MB** | 523.9 MB (venv) |
| Cold startup | **61 ms** | **56 ms** | 1,546 ms |
| Idle / loaded RSS | **33.5 / 179.0 MB** | **33.6 / 244.9 MB** | 361.2 / 513.6 MB |
| Write throughput | **56,771 raw ev/s** | **56,129 raw ev/s** | 23,570 pre-agg rows/s |
| Online 1 key (`c=16`) | 33,489 QPS (`p99 0.57 ms`) | **193,193 QPS (`p99 0.14 ms`)** | 8,236 QPS (`p99 5.13 ms`) |
| Online 10 keys (`c=64`) | 31,153 QPS (`p99 2.23 ms`) | **172,599 QPS (`p99 0.60 ms`)** | 1,894 QPS (`p99 80.53 ms`) |
| Online 100 keys (`c=64`) | 21,635 QPS (`p99 3.52 ms`) | **117,172 QPS (`p99 0.68 ms`)** | 259 QPS (`p99 446.12 ms`) |

Also verified on public **GitHub Actions `ubuntu-latest` (`4 vCPU x86_64`)** — run [`50863455552`](https://github.com/isogi-dev/isogi/actions/runs/50863455552): **29.7× smaller** (`18.9 MB`), **71× faster startup** (`51.8 ms`), **1.7× faster writes** (`14,139 ev/s`), **`130,710 QPS`** at 1 key `c=64` with `--read-cache` (**57.9× Feast**, **9.9× PG-only**), and **27,069 QPS** at 100 keys `c=64` (**53.3× Feast**, `p99 4.62 ms`).

## Known v0.1 Scope & Next Milestones

- **Dual-write durability:** `POST /v1/ingest` commits `online_features`, `engine_tile_state`, `offline_outbox`, and `ingest_dedup` (when `event_id` is present) atomically in one Postgres transaction (with in-memory engine rollback on commit failure). A background drainer flushes outbox batches into DuckDB/ClickHouse idempotently by `outbox_id` and reports lag via `offline_outbox_pending` on `/health` and `/metrics`.
- **Connectors:** Kafka Connect Sink plugin and Redpanda Connect YAML pipeline live in [`isogi-dev/isogi-kafka-connect`](https://github.com/isogi-dev/isogi-kafka-connect) with daily E2E CI.
- **Scale:** Single-node in-memory engine today; sharding/horizontal scale and remote-network/gRPC benchmarks are future milestones.

## Contributing & License

See [CONTRIBUTING.md](CONTRIBUTING.md). Licensed under the [Apache License 2.0](LICENSE).
