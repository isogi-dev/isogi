# Isogi — Fast, Single-Binary Streaming Feature Store in Rust

A lightweight, single-binary streaming feature store written in Rust, licensed under [Apache-2.0](LICENSE).

It ingests real-time events over HTTP, computes rolling-window (tiled) aggregations in memory (`SUM`, `COUNT`, `AVG`), and writes to:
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

- `crates/core`: Shared types, `features.yaml` parser, validation, duration parsing, RFC3339/epoch-ms timestamps, error types.
- `crates/engine`: Tiled sliding-window state machine (`SUM`, `COUNT`, `AVG`), eviction, out-of-order late-event folding, and serializable checkpoints.
- `crates/store-online`: Postgres schema migrations, batched `UNNEST` upserts (`online_features` + `engine_tile_state`), registry persistence, and point lookups.
- `crates/store-offline`: DuckDB Arrow `RecordBatch` appender, `ASOF LEFT JOIN` point-in-time retrieval, and Parquet export.
- `crates/server`: Axum HTTP server wiring `/health`, `/v1/ingest`, `/v1/features/online`, and `/v1/features/offline`.
- `crates/cli`: Single `isogi` binary with `apply`, `serve`, and `materialize` commands.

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

### 6. Materialize offline history to Parquet

```bash
cargo run --bin isogi -- materialize \
  --duckdb-path data/offline.duckdb \
  --output data/user_transactions_1h.parquet \
  --feature-view user_transactions_1h
```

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

## Known v0.1 Scope & Next Milestones

- **Dual-write durability:** `POST /v1/ingest` commits `online_features`, `engine_tile_state`, and `offline_outbox` atomically in one Postgres transaction (with in-memory engine rollback on commit failure). A background drainer flushes outbox batches into DuckDB idempotently by `outbox_id` and reports lag via `offline_outbox_pending` on `/health`.
- **Benchmarks:** Reproducible ingest throughput and online lookup latency benchmarks comparing against Feast.
- **Streaming sources:** Pluggable Kafka/Kinesis consumers alongside HTTP ingest.

## Contributing & License

See [CONTRIBUTING.md](CONTRIBUTING.md). Licensed under the [Apache License 2.0](LICENSE).
