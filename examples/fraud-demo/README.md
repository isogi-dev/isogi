# Isogi Real-Time Fraud Radar Demo

A zero-dependency showcase app demonstrating Isogi's real-time rolling-window features, `where` filter predicates, `approx_distinct` HyperLogLog sketches, idempotent `event_id` deduplication, and live Prometheus `/metrics`.

## Run in 3 commands

```bash
# 1. Start Postgres (or use Homebrew postgresql@16)
docker compose up -d
export DATABASE_URL=postgres://fs:fs@localhost:5432/feature_store

# 2. Apply schema & start Isogi (with optional --read-cache)
cargo run --release --bin isogi -- apply --config examples/fraud-demo/features.yaml --database-url "$DATABASE_URL"
cargo run --release --bin isogi -- serve --config examples/fraud-demo/features.yaml --database-url "$DATABASE_URL" --duckdb-path data/fraud_demo.duckdb --read-cache

# 3. In another terminal, launch the live dashboard
python3 examples/fraud-demo/server.py
```

Open **http://127.0.0.1:8090**:
- **Inject Fraud Burst** — fires 6 rapid high-value declined/multi-merchant transactions for one shopper and watches the 1h rolling vector spike to `BLOCK`.
- **Replay Duplicate Batch** — resends the last 8 events with identical `event_id`s and shows `deduped` climbing while counts/sums stay unchanged.
- **Pause / Resume** — inspect individual entities and live Prometheus metrics.
