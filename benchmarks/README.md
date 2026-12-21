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

## Local 3-Way Results (incl. Optional `--read-cache`, M5 Pro, 100k entities)

| Metric | Isogi (PG-only) | Isogi (`--read-cache`) | Feast 0.69.0 (`4`w) |
|---|---:|---:|---:|
| Deploy artifact | **15.3 MB** | **15.3 MB** | 523.9 MB (venv) |
| Cold startup | **61.1 ms** | **55.9 ms** | 1,546.4 ms |
| Idle / loaded RSS | **33.5 / 179.0 MB** | **33.6 / 244.9 MB** | 361.2 / 513.6 MB |
| Write throughput | **56,771 raw ev/s** | **56,129 raw ev/s** | 23,570 pre-agg rows/s |

| Keys / req | Conc | Isogi PG QPS (p50 / p99) | Isogi `--read-cache` QPS (p50 / p99) | Feast QPS (p50 / p99) |
|---:|---:|---:|---:|---:|
| 1 | 1 | 11,165 (0.08 / 0.23 ms) | **26,043** (0.03 / 0.08 ms) | 1,641 (0.52 / 1.95 ms) |
| 1 | 16 | 33,489 (0.44 / 0.57 ms) | **193,193** (0.08 / 0.14 ms) | 8,236 (1.75 / 5.13 ms) |
| 1 | 64 | 34,598 (1.79 / 2.10 ms) | **184,605** (0.31 / 0.56 ms) | 6,610 (8.20 / 26.80 ms) |
| 10 | 1 | 8,378 (0.12 / 0.14 ms) | **36,277** (0.03 / 0.04 ms) | 616 (1.44 / 3.79 ms) |
| 10 | 16 | 31,582 (0.50 / 0.64 ms) | **166,829** (0.09 / 0.16 ms) | 1,660 (8.76 / 21.07 ms) |
| 10 | 64 | 31,153 (2.02 / 2.23 ms) | **172,599** (0.32 / 0.60 ms) | 1,894 (30.23 / 80.53 ms) |
| 100 | 1 | 2,043 (0.49 / 0.53 ms) | **17,820** (0.06 / 0.07 ms) | 108 (9.07 / 12.99 ms) |
| 100 | 16 | 18,479 (0.83 / 1.18 ms) | **103,946** (0.14 / 0.26 ms) | 248 (60.41 / 115.39 ms) |
| 100 | 64 | 21,635 (2.74 / 3.52 ms) | **117,172** (0.43 / 0.68 ms) | 259 (230.53 / 446.12 ms) |

*(Note: `--read-cache` is opt-in for single-node deployments; it caches only positive hits, writes through after Postgres `COMMIT`, rejects stale `event_ts_ms` overwrites, and keeps Postgres as the durable source of truth.)*

## Public Linux CI Results (`ubuntu-latest`, 4 vCPU `x86_64`, 100k entities)

Verified on GitHub Actions run [`50664758055`](https://github.com/isogi-dev/isogi/actions/runs/50664758055) (commit `19b0719`, Postgres 16 Docker service container, Feast tuned `--workers 4 --no-access-log --max-requests 0 --gc-freeze`):

| Metric | Isogi (single binary) | Feast 0.69.0 (`4` workers) | Ratio |
|---|---:|---:|---:|
| Install / artifact size | **18.9 MB** | 562.2 MB (venv) | **29.7× smaller** |
| Cold startup to `/health` | **55.5 ms** | 4,355.2 ms | **78.5× faster** |
| Idle RSS memory | **54.0 MB** | 568.4 MB | **10.5× less** |
| Post-load RSS memory | **224.5 MB** | 948.5 MB | **4.2× less** |
| Write throughput | **11,778 raw events/s** | 6,373 pre-agg rows/s | **1.85× faster** |

| Keys / req | Concurrency | Isogi QPS (p50 / p99) | Feast QPS (p50 / p99) | QPS Ratio |
|---:|---:|---:|---:|---:|
| 1 | 1 | **2,140** (0.44 / 0.96 ms) | 818 (1.24 / 1.41 ms) | **2.6×** |
| 1 | 16 | **6,773** (2.02 / 7.87 ms) | 1,879 (5.04 / 33.66 ms) | **3.6×** |
| 1 | 64 | **8,286** (7.50 / 11.08 ms) | 1,697 (30.93 / 107.63 ms) | **4.9×** |
| 10 | 1 | **1,964** (0.51 / 0.61 ms) | 615 (1.60 / 2.24 ms) | **3.2×** |
| 10 | 16 | **5,829** (2.64 / 5.00 ms) | 1,447 (9.39 / 30.80 ms) | **4.0×** |
| 10 | 64 | **6,615** (9.47 / 12.48 ms) | 1,394 (23.43 / 177.88 ms) | **4.7×** |
| 100 | 1 | **1,055** (0.94 / 1.08 ms) | 201 (4.94 / 5.71 ms) | **5.3×** |
| 100 | 16 | **2,670** (5.70 / 11.50 ms) | 420 (35.88 / 81.06 ms) | **6.4×** |
| 100 | 64 | **2,373** (25.28 / 43.09 ms) | 404 (125.37 / 419.30 ms) | **5.9×** |

*(Optimization note: reordering `online_features` PK from `(feature_view, entity_key)` to `(entity_key, feature_view)` cut 100-key Postgres `EXPLAIN ANALYZE` execution from `14.899 ms` / `99,900` rows discarded / `2,625` buffer hits to **`0.886 ms` / `0` rows discarded / `319` buffer hits**.)*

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
