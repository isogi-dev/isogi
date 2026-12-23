# Isogi — Fast, Single-Binary Streaming Feature Store in Rust

[![CI](https://github.com/isogi-dev/isogi/actions/workflows/ci.yml/badge.svg)](https://github.com/isogi-dev/isogi/actions/workflows/ci.yml)
![Status](https://img.shields.io/badge/status-v0.1.0--alpha-orange)
![License](https://img.shields.io/badge/license-Apache--2.0-blue)

**Real-time rolling-window ML features in a single Rust binary — no Flink, no Spark, no Redis. Just Isogi + the Postgres you already run.**

Built for teams that need sliding-window velocity features (like fraud/risk counters: `txn_count_1h`, `txn_sum_1h`, `txn_avg_1h`) with zero training-serving skew:
1. **Postgres** (mandatory Online Store) for durable, low-latency online feature serving and rolling-window tile checkpoints.
2. **DuckDB / Parquet** (Offline Store) via Arrow `RecordBatch` appends for historical storage and leak-free point-in-time (`ASOF LEFT JOIN`) training data retrieval.

## Architecture

```text
             HTTP JSON (/v1/ingest)
                      │
                      ▼
       In-Memory Tiled Window Engine
      (1m buckets, late-event folding,
          eviction + checkpoints)
                      │
          ┌───────────┴───────────┐
          ▼                       ▼
      Postgres               DuckDB + Parquet
  (online_features +      (Arrow RecordBatch
  engine_tile_state)       + ASOF LEFT JOIN)
          │                       │
          ▼                       ▼
   /v1/features/online     /v1/features/offline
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

- **Aggregations:** `sum`, `count`, `avg`, `min`, `max`, and `approx_distinct` (sparse HyperLogLog sketch, checkpoint-safe across restarts).
- **Filtered windows (`where`):** Scalar equality (`status: "declined"`) or operator maps (`eq`, `neq`, `gt`, `gte`, `lt`, `lte`, `in`) evaluated over `event.values` and `event.attributes`.
- **Idempotent ingestion (`event_id`):** Pass optional `event_id` on `IngestEvent` objects to deduplicate both within a batch and across retries atomically via Postgres `ingest_dedup` (zero overhead when omitted).
- **Metrics & logging:** Scrape Prometheus exposition metrics at `GET /metrics` (request counters, dedup/late-drop counters, outbox lag/drains, cache stats, and latency histograms). Control structured `tracing` logs with `RUST_LOG` and `LOG_FORMAT=json`.

### Optional: Use ClickHouse as the offline store

DuckDB is the default zero-dependency offline store. To use ClickHouse instead, pass flags (or configure `offline_store` in `features.yaml`):

```bash
cargo run --bin isogi -- serve \
  --config features.yaml \
  --database-url "$DATABASE_URL" \
  --offline-store clickhouse \
  --clickhouse-url http://localhost:8123 \
  --clickhouse-db isogi \
  --clickhouse-table offline_feature_history
```

```yaml
offline_store:
  type: clickhouse
  url: http://localhost:8123
  database: isogi
  table: offline_feature_history
```

ClickHouse uses `ReplacingMergeTree` (deduplicated by `outbox_id`) and native `ASOF LEFT JOIN` (`join_use_nulls = 1`). `isogi materialize` also works with ClickHouse by streaming `FORMAT Parquet` directly to disk.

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

The end-to-end integration test (`crates/server/tests/mvp_e2e.rs`) ingests 5 events across multiple entities, verifies online features from Postgres, verifies leak-free point-in-time `ASOF LEFT JOIN` results from DuckDB, and verifies rolling-window recovery from Postgres checkpoints on restart.

## Benchmarks (Isogi vs Feast 0.69.0, 100k entities, same Postgres 16)

Tested over real localhost TCP HTTP/1.1 keep-alive with Feast tuned (`--workers 4 --no-access-log --max-requests 0 --gc-freeze`) — full table, specs, and caveats in [benchmarks/README.md](benchmarks/README.md).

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
- **Scale:** Single-node in-memory engine today; sharding/horizontal scale and `ingest_dedup` TTL compaction are future milestones.

## Contributing & License

See [CONTRIBUTING.md](CONTRIBUTING.md). Licensed under the [Apache License 2.0](LICENSE).
