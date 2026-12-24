# Gotchas & Things to Remember

Hard-won lessons and subtle invariants worth keeping in mind while developing **Isogi**.

## Local Dev & Testing

- **Cargo not on `PATH`:** If `rustup` was installed with `--no-modify-path`, add `. "$HOME/.cargo/env"` to your shell profile (`~/.zshrc`).
- **DuckDB library paths (macOS Homebrew):** Set both before building/testing:
  ```bash
  export DUCKDB_LIB_DIR=/opt/homebrew/opt/duckdb/lib
  export DYLD_LIBRARY_PATH=/opt/homebrew/opt/duckdb/lib
  ```
- **Postgres without Docker (macOS):** Use Homebrew instead of `docker compose up -d`:
  ```bash
  brew services start postgresql@16
  export TEST_DATABASE_URL="postgres://$(whoami)@localhost:5432/postgres"
  ```
- **No log files from E2E tests:** `cargo test` captures output in memory and hides it on pass. Use `-- --nocapture` to see stdout/stderr when debugging.
- **Edition 2024 Clippy lints:** CI runs `cargo clippy --workspace --all-targets -- -D warnings`. Watch out for `clippy::redundant_guards` (`Some([])` instead of `Some(x) if x.is_empty()`) and `clippy::collapsible_if` (use `if let ... && ...` chains).

## CI & Packaging

- **DuckDB v2.0.1 Linux asset name:** DuckDB renamed its Linux release archive from `libduckdb-linux-amd64.zip` to `duckdb-shared-libs-linux-amd64.tar.gz`. [ci.yml](../.github/workflows/ci.yml) dynamically locates `libduckdb.so` inside the extracted directory.
- **GitHub Actions `--health-cmd` has no shell:** Don't put pipes (`| grep`) in GitHub Actions `services.<name>.options` `--health-cmd` strings. For ClickHouse Alpine, use `--health-cmd "wget -q --spider http://127.0.0.1:8123/ping"` (using `127.0.0.1` instead of `localhost` also avoids IPv6 resolution quirks).
- **Crates.io:** Do not publish empty placeholder crates; wait until cutting a real release.

## Architecture & Correctness Invariants

- **Clean Postgres *before* `AppState::init` in tests:** `AppState::init` immediately loads `engine_tile_state` checkpoints from Postgres into the in-memory `StreamingEngine`. Cleaning tables *after* `init` leaves stale tile counts in memory and causes repeated test runs to accumulate (`4 → 9 → 13`).
- **In-memory engine vs Postgres atomicity:** `POST /v1/ingest` mutates `StreamingEngine` before committing to Postgres. `AppState::ingest_lock` serializes mutate → Postgres `COMMIT` → rollback, and `EngineRollback` restores touched entities on commit failure so client retries never double-count.
- **Outbox replay & `outbox_id` ordering:** Never replace DuckDB `outbox_id` deduplication with a naive `MAX(outbox_id)` high-water mark if ingest becomes concurrent — Postgres transactions can obtain `BIGSERIAL` IDs and commit in reverse order, which would skip rows. Keep the `_isogi_outbox_staging` + `WHERE NOT EXISTS` dedup insert (and `drain_lock` for a single DuckDB writer).
- **Schema evolution for existing DuckDB files:** `OfflineStore::init_schema` runs `ALTER TABLE offline_feature_history ADD COLUMN IF NOT EXISTS outbox_id BIGINT;` so pre-outbox `.duckdb` files keep working.
- **Eventual offline consistency:** After `POST /v1/ingest`, rows live durably in Postgres `offline_outbox` and drain asynchronously into DuckDB (`Notify` + `250ms` poll + startup drain + graceful shutdown flush). Tests querying `/v1/features/offline` immediately after ingest must call `state.drain_outbox_once().await` first. Monitor backlog via `offline_outbox_pending` on `GET /health`.
- **Window boundaries:** With `tile_size = 1m` and `window = 1h`, the engine keeps exactly 60 tiles `[max_tile - 59m ..= max_tile]`. Late events older than that horizon are dropped (`dropped_late`).

## Benchmarking Gotchas

- **Run `VACUUM ANALYZE` after bulk seeding:** Without it, Postgres autovacuum/autoanalyze can trigger mid-benchmark and cause massive transient spikes (we saw `104 QPS → 22,722 QPS` mid-run before adding `VACUUM ANALYZE`). Always run it equally for both Isogi and Feast.
- **Feast 0.69.0 Postgres config requirements:** Pydantic requires `password: ""` even for trust auth, and local non-SSL Postgres requires `sslmode: disable`.
- **Feast default `--max-requests 1000`:** Left at default, `feast serve` restarts its Python worker every 1,000 requests (causing ~270ms p99 spikes and connection resets under load). Pass `--no-access-log --workers 4 --max-requests 0 --gc-freeze` for a fair comparison.
- **Python 3.15 vs 3.11:** Use Python 3.11 (`benchmarks/.venv`) for Feast wheels (`pyarrow`, `numpy`, `psycopg`).
- **`online_features` PK column order matters:** Keep `PRIMARY KEY (entity_key, feature_view)` (not `(feature_view, entity_key)`). When `feature_view` has low cardinality (e.g., 1 view across 100k+ entities), Postgres can misestimate `feature_view = $1` and run a `Bitmap Index Scan` removing 99,900 rows (`~15 ms` instead of `~0.6 ms`). Putting `entity_key` first guarantees direct B-tree point seeks. (`engine_tile_state` keeps `(feature_view, entity_key)` because `load_checkpoints` scans by `feature_view`.)
- **Existing Postgres tables:** If you ran an older build with `PRIMARY KEY (feature_view, entity_key)`, recreate `online_features` (or swap its PK) so queries use the new index order.
- **Optional `--read-cache` invariants:** Keep it opt-in for single-node deployments (multi-replica instances or external SQL writes would serve stale entries until updated/evicted). On a cache miss, always fetch the **full** feature list for the view before calling `put_if_newer`, so a subset query never caches a partial vector. Only call `apply_updates` **after** Postgres `COMMIT` succeeds.
- **E2E test isolation:** `GET /health` reports total `offline_outbox_pending` across all views, so `mvp_e2e.rs` uses a file-local `TEST_LOCK` mutex alongside per-view cleanup (including `ingest_dedup`) to prevent parallel tests from interfering with each other's pending-outbox assertion.
- **Idempotent `event_id` dedup fast path:** When no events in a batch specify `event_id`, `ingest_inner` skips both the `SELECT` and `INSERT` on `ingest_dedup` so benchmarks and legacy callers pay zero overhead. When `event_id` is supplied, dedup rows are committed inside the **same Postgres transaction** as `online_features`, `engine_tile_state`, and `offline_outbox` — so a failed commit never poisons `ingest_dedup`.
- **Sparse HLL & legacy checkpoints:** `FieldAgg::{min, max}`, `TileBucket::{filtered_stats, hll_stats}` all use `#[serde(default)]` so pre-existing `engine_tile_state` JSON checkpoints load without migration. `HllSketch` uses a deterministic FNV-1a + SplitMix64 hash (not Rust's randomized `DefaultHasher`) so sketches remain valid across restarts.
- **`isogi join` timestamp columns & collisions:** `isogi join` inspects `DESCRIBE _isogi_labels` to convert epoch-ms integers, `TIMESTAMP`/`TIMESTAMPTZ`/`DATE`, and RFC3339 strings automatically. If a requested feature name already exists as a column in the input label file, the command fails fast instead of emitting ambiguous duplicate column names.
- **Same-millisecond `ASOF LEFT JOIN` tie-breaking:** DuckDB's `asof_join_sync` and `join_dataset_with_conn` deduplicate same-ms history rows with `QUALIFY row_number() OVER (PARTITION BY entity_key, event_ts_ms ORDER BY rowid DESC) = 1`; ClickHouse uses `argMax(features_json, outbox_id) ... GROUP BY entity_key, event_ts_ms` so bursts landing on the exact same millisecond resolve deterministically.
- **`DEDUP_RETENTION` prunes by `created_at`, not `event_ts_ms`:** Pruning uses ingestion wall-clock time (`created_at`) so late historical backfill events are never evicted prematurely just because their event timestamp is old.
