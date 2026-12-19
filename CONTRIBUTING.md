# Contributing

Thanks for your interest in contributing to **Isogi**, an open-source Rust streaming feature store!

## Prerequisites

- Rust toolchain (stable, edition 2024)
- Postgres 16 (via Docker Compose or local install)
- DuckDB development libraries (e.g. `brew install duckdb` on macOS, or `libduckdb` on Linux)

## Local Setup

1. Start Postgres:
   ```bash
   # Option A: Docker Compose
   docker compose up -d
   export TEST_DATABASE_URL=postgres://fs:fs@localhost:5432/feature_store

   # Option B: macOS Homebrew (no Docker)
   brew services start postgresql@16
   export TEST_DATABASE_URL="postgres://$(whoami)@localhost:5432/postgres"
   ```
2. Export DuckDB library paths (macOS Homebrew example):
   ```bash
   export DUCKDB_LIB_DIR=/opt/homebrew/opt/duckdb/lib
   export DYLD_LIBRARY_PATH=/opt/homebrew/opt/duckdb/lib
   ```
3. Run tests (including the Postgres + DuckDB end-to-end integration test):
   ```bash
   cargo test --workspace
   ```
   Or run only unit tests without Postgres:
   ```bash
   cargo test --workspace --lib
   ```

## Checks Before Submitting a PR

See [docs/GOTCHAS.md](docs/GOTCHAS.md) for common setup, CI, and correctness invariants.

```bash
cargo fmt --check
cargo clippy --workspace --all-targets -- -D warnings
TEST_DATABASE_URL=postgres://fs:fs@localhost:5432/feature_store cargo test --workspace
```

## License

By contributing, you agree that your contributions will be licensed under the [Apache License 2.0](LICENSE).
