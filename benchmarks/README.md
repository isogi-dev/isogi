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

Verified on GitHub Actions run [`50863455552`](https://github.com/isogi-dev/isogi/actions/runs/50863455552) (commit `a964052`, Postgres 16 Docker service container, Feast tuned `--workers 4 --no-access-log --max-requests 0 --gc-freeze`):

| Metric | Isogi (PG-only) | Isogi (`--read-cache`) | Feast 0.69.0 (`4`w) |
|---|---:|---:|---:|
| Install / artifact size | **18.9 MB** | **18.9 MB** | 562.2 MB (venv) |
| Cold startup to `/health` | **54.5 ms** | **51.8 ms** | 3,684.8 ms |
| Idle RSS memory | **53.8 MB** | **54.0 MB** | 419.6 MB |
| Post-load RSS memory | **227.7 MB** | **287.9 MB** | 951.4 MB |
| Write throughput | **13,398 raw ev/s** | **14,139 raw ev/s** | 8,195 pre-agg rows/s |

| Keys / req | Conc | Isogi PG QPS (p50 / p99) | Isogi `--read-cache` QPS (p50 / p99) | Feast QPS (p50 / p99) | Cache vs Feast |
|---:|---:|---:|---:|---:|---:|
| 1 | 1 | 3,069 (0.32 / 0.51 ms) | **21,231** (0.05 / 0.07 ms) | 809 (1.12 / 1.48 ms) | **26.2×** |
| 1 | 16 | 10,845 (1.20 / 5.77 ms) | **102,994** (0.13 / 0.51 ms) | 2,204 (5.83 / 20.54 ms) | **46.7×** |
| 1 | 64 | 13,174 (4.70 / 7.92 ms) | **130,710** (0.43 / 1.42 ms) | 2,259 (24.98 / 79.84 ms) | **57.9×** |
| 10 | 1 | 2,649 (0.36 / 0.65 ms) | **25,028** (0.04 / 0.06 ms) | 644 (1.52 / 1.81 ms) | **38.8×** |
| 10 | 16 | 8,961 (1.69 / 3.80 ms) | **74,788** (0.19 / 0.50 ms) | 1,807 (8.43 / 18.32 ms) | **41.4×** |
| 10 | 64 | 10,061 (6.22 / 8.95 ms) | **96,178** (0.65 / 1.28 ms) | 1,433 (36.36 / 137.02 ms) | **67.1×** |
| 100 | 1 | 1,107 (0.88 / 1.35 ms) | **9,983** (0.10 / 0.13 ms) | 234 (4.24 / 4.68 ms) | **42.7×** |
| 100 | 16 | 3,243 (4.70 / 9.00 ms) | **27,464** (0.55 / 1.03 ms) | 473 (27.31 / 86.03 ms) | **58.1×** |
| 100 | 64 | 3,507 (17.36 / 26.09 ms) | **27,069** (2.03 / 4.62 ms) | 508 (103.63 / 337.72 ms) | **53.3×** |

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
