# Isogi Real-Time Fraud Radar Demo

A zero-dependency showcase app demonstrating Isogi's real-time rolling-window features, `where` filter predicates, `approx_distinct` HyperLogLog sketches, idempotent `event_id` deduplication, and live Prometheus `/metrics`.

## Start

### Option A: Docker Compose Postgres

```bash
docker compose up -d
export DATABASE_URL=postgres://fs:fs@localhost:5432/feature_store
```

### Option B: macOS Homebrew Postgres + DuckDB (no Docker)

```bash
brew services start postgresql@16
export DUCKDB_LIB_DIR=/opt/homebrew/opt/duckdb/lib
export DYLD_LIBRARY_PATH=/opt/homebrew/opt/duckdb/lib
export DATABASE_URL="postgres://$(whoami)@localhost:5432/isogi_fraud_demo"
createdb isogi_fraud_demo 2>/dev/null || true
```

### Launch Isogi + Dashboard

```bash
# Terminal 1: apply schema & start Isogi (with optional --read-cache)
cargo run --release --bin isogi -- apply \
  --config examples/fraud-demo/features.yaml \
  --database-url "$DATABASE_URL"

cargo run --release --bin isogi -- serve \
  --config examples/fraud-demo/features.yaml \
  --database-url "$DATABASE_URL" \
  --duckdb-path data/fraud_demo.duckdb \
  --bind 127.0.0.1:8080 \
  --read-cache

# Terminal 2: launch the live dashboard
python3 examples/fraud-demo/server.py
```

Open:
- **Dashboard:** http://127.0.0.1:8090
- **Health JSON:** http://127.0.0.1:8080/health
- **Prometheus Metrics:** http://127.0.0.1:8080/metrics

## What to try

- **Inject Fraud Burst** — fires 6 rapid high-value declined / multi-merchant transactions for one shopper and watches the 1h rolling vector spike to `BLOCK`.
- **Replay Duplicate Batch** — resends the last 8 events with identical `event_id`s and shows `deduped` climbing while counts/sums stay unchanged.
- **Pause / Resume** — inspect individual entities and live Prometheus metrics.

## Stop

If started in foreground terminals, press **`Ctrl+C`** in both terminals.

If running in the background:

```bash
pkill -f "examples/fraud-demo/server.py" || true
pkill -f "isogi serve" || true
```

## Reset & Rerun from scratch

```bash
# Stop both processes first, then wipe demo state:
rm -f data/fraud_demo.duckdb
dropdb --if-exists isogi_fraud_demo && createdb isogi_fraud_demo   # Homebrew Postgres

# Or with Docker Compose Postgres (truncates only demo view rows):
# psql "$DATABASE_URL" -c "DELETE FROM online_features WHERE feature_view = 'user_fraud_1h'; DELETE FROM engine_tile_state WHERE feature_view = 'user_fraud_1h'; DELETE FROM offline_outbox WHERE feature_view = 'user_fraud_1h'; DELETE FROM ingest_dedup WHERE feature_view = 'user_fraud_1h';"
```

Then run the **Launch Isogi + Dashboard** commands above again.

## Custom ports / target

```bash
ISOGI_URL=http://127.0.0.1:8080 DEMO_PORT=8090 python3 examples/fraud-demo/server.py
```
