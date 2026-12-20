# Isogi vs Feast Benchmarks

Reproducible head-to-head benchmark comparing **Isogi** (v0.1, Rust) against **Feast** (`0.69.0`, Python) on the **same machine**, **same Postgres 16.16 instance**, and **same fraud-velocity schema** (`user_id` → `txn_count_1h`, `txn_sum_1h`) over real localhost TCP HTTP/1.1 keep-alive connections.

## Environment

- **Hardware:** Apple M5 Pro, 48 GB RAM (macOS 27.2.1)
- **Online Store:** PostgreSQL 16.16 (Homebrew, `localhost:5432`, isolated tables/schema per system)
- **Dataset:** `100,000` distinct `user_id` entities (`VACUUM ANALYZE` run on both schemas after seeding to avoid mid-benchmark autovacuum spikes)
- **Load Generator:** [http_bench.rs](../crates/server/examples/http_bench.rs) (Rust `tokio::net::TcpStream` HTTP/1.1 keep-alive, `TCP_NODELAY`, shared identically by both servers)
- **Feast Flags (tuned fairly):** `feast serve --no-access-log --workers 4 --max-requests 0 --gc-freeze` (disables Feast's default `--max-requests 1000` worker restart and access logging)

## Footprint & Write Throughput (100,000 entities)

| Metric | Isogi (single binary) | Feast 0.69.0 (`4` workers) | Ratio |
|---|---:|---:|---:|
| Install / artifact size | **15.3 MB** | 523.9 MB (venv) | **34× smaller** |
| Cold startup to `/health` | **58 ms** | 1,526 ms | **26× faster** |
| Idle RSS memory | **33.5 MB** | 307.6 MB | **9.2× less** |
| Post-load RSS memory | **178.6 MB** *(incl. 100k entity tiles)* | 515.0 MB | **2.9× less** |
| Write throughput | **54,560 raw events/s** *(HTTP `/v1/ingest`)* | 29,882 pre-agg rows/s *(CLI materialize)* | **1.8× faster** |

## Online Serving over Real Localhost TCP (`100,000` entities in Postgres)

| Keys / req | Concurrency | Isogi QPS | Feast QPS | QPS Ratio | Isogi p50 / p99 | Feast p50 / p99 |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 1 | **10,183** | 2,011 | **5.1×** | **0.09 / 0.22 ms** | 0.49 / 0.56 ms |
| 1 | 16 | **33,383** | 8,508 | **3.9×** | **0.46 / 0.59 ms** | 0.88 / 7.55 ms |
| 1 | 64 | **33,701** | 8,940 | **3.8×** | **1.86 / 2.18 ms** | 6.54 / 15.54 ms |
| 10 | 1 | **7,748** | 816 | **9.5×** | **0.13 / 0.15 ms** | 1.23 / 1.27 ms |
| 10 | 16 | **31,565** | 2,308 | **13.7×** | **0.50 / 0.65 ms** | 6.90 / 8.94 ms |
| 10 | 64 | **31,429** | 2,246 | **14.0×** | **2.00 / 2.19 ms** | 25.21 / 71.49 ms |
| 100 | 1 | **1,844** | 117 | **15.8×** | **0.54 / 0.59 ms** | 8.49 / 9.20 ms |
| 100 | 16 | **16,982** | 266 | **63.8×** | **0.89 / 1.36 ms** | 45.59 / 133.12 ms |
| 100 | 64 | **17,457** | 264 | **66.1×** | **3.48 / 3.93 ms** | 213.29 / 582.31 ms |

*(Zero errors across every single run.)*

## Methodological Caveats (Read Before Sharing!)

- **Write path differs fundamentally:** Isogi computes rolling 1h tiled aggregations, updates Postgres (`online_features` + `engine_tile_state`), and writes `offline_outbox` durably in one transaction per HTTP batch. Feast does **not** perform streaming aggregations natively; its `materialize-incremental` path writes pre-aggregated Parquet rows directly into Postgres.
- **Storage encoding differs:** Isogi reads one `JSONB` row per entity key (`WHERE feature_view = $1 AND entity_key = ANY($2)`), while Feast stores and deserializes serialized protobuf feature values per key.
- **Why multi-key Feast falls off sharply:** At 10 and 100 keys/request, Python per-entity protobuf decoding + request serialization dominates CPU inside Feast's HTTP workers.
- **What this does *not* measure yet:** Remote network Postgres RTT, TLS, authentication, horizontal scaling, or Feast gRPC serving (`--type grpc`).

## Reproduce

```bash
# 1. Build release binaries
export DUCKDB_LIB_DIR=/opt/homebrew/opt/duckdb/lib
export DYLD_LIBRARY_PATH=/opt/homebrew/opt/duckdb/lib
cargo build --release --bin isogi
cargo build --release -p isogi-server --example http_bench

# 2. Install Feast in an isolated Python 3.11 venv
python3.11 -m venv benchmarks/.venv
benchmarks/.venv/bin/pip install "feast[postgres]" psycopg2-binary

# 3. Run the comparison (uses local Postgres 16 on localhost:5432 by default)
BENCH_ENTITIES=100000 benchmarks/.venv/bin/python benchmarks/compare_vs_feast.py
```

Raw output is saved to `benchmarks/results/latest.json` (gitignored).
