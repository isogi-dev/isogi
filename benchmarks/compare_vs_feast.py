#!/usr/bin/env python3
"""
Reproducible head-to-head benchmark: Isogi vs Feast on the same Postgres 16 instance.

Both servers serve the exact same fraud-velocity schema (user_id -> txn_count_1h, txn_sum_1h)
over real localhost TCP HTTP/1.1 keep-alive connections, driven by the same Rust load generator
(`target/release/examples/http_bench`).
"""

import getpass
import json
import os
import shutil
import subprocess
import tempfile
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ISOGI_BIN = ROOT / "target" / "release" / "isogi"
HTTP_BENCH_BIN = ROOT / "target" / "release" / "examples" / "http_bench"
FEAST_REPO = ROOT / "benchmarks" / "feast_repo"
RESULTS_DIR = ROOT / "benchmarks" / "results"
NUM_ENTITIES = int(os.environ.get("BENCH_ENTITIES", "100000"))
BASE_TS_MS = 1_797_681_600_000  # 2026-12-19T12:00:00Z
PG_HOST = os.environ.get("PG_HOST", "localhost")
PG_PORT = int(os.environ.get("PG_PORT", "5432"))
PG_DB = os.environ.get("PG_DB", "postgres")
PG_USER = os.environ.get("PG_USER", getpass.getuser())
PG_PASSWORD = os.environ.get("PG_PASSWORD", "")
DATABASE_URL = os.environ.get(
    "BENCH_DATABASE_URL",
    f"postgres://{PG_USER}@{PG_HOST}:{PG_PORT}/{PG_DB}"
    if not PG_PASSWORD
    else f"postgres://{PG_USER}:{PG_PASSWORD}@{PG_HOST}:{PG_PORT}/{PG_DB}",
)
ISOGI_ADDR = "127.0.0.1:18080"
FEAST_ADDR = "127.0.0.1:18081"


def wait_for_health(url: str, timeout_s: float = 30.0) -> float:
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout_s:
        try:
            with urllib.request.urlopen(url, timeout=1.0) as resp:
                if resp.status == 200:
                    return (time.monotonic() - t0) * 1000.0
        except Exception:
            time.sleep(0.05)
    raise RuntimeError(f"timed out waiting for {url}")


def rss_mb(pid: int) -> float:
    """Sum RSS (in MB) for `pid` and all direct/indirect child worker processes."""
    total_kb = 0
    pids = [pid]
    seen = set()
    while pids:
        cur = pids.pop()
        if cur in seen:
            continue
        seen.add(cur)
        try:
            out = subprocess.check_output(["ps", "-o", "rss=", "-p", str(cur)], text=True).strip()
            if out:
                total_kb += int(out)
        except subprocess.CalledProcessError:
            continue
        try:
            kids = subprocess.check_output(["pgrep", "-P", str(cur)], text=True).strip()
            for line in kids.splitlines():
                if line.strip().isdigit():
                    pids.append(int(line.strip()))
        except subprocess.CalledProcessError:
            pass
    return total_kb / 1024.0


def file_size_mb(path: Path) -> float:
    if path.is_file():
        return path.stat().st_size / (1024 * 1024)
    total = 0
    for p in path.rglob("*"):
        if p.is_file():
            try:
                total += p.stat().st_size
            except OSError:
                pass
    return total / (1024 * 1024)


def run_http_bench(addr: str, path: str, body: dict, concurrency: int, requests: int, label: str, tmp: Path) -> dict:
    body_path = tmp / f"body_{abs(hash((label, concurrency, requests)))}.json"
    body_path.write_text(json.dumps(body))
    cmd = [
        str(HTTP_BENCH_BIN),
        "--addr", addr,
        "--path", path,
        "--body-file", str(body_path),
        "--concurrency", str(concurrency),
        "--requests", str(requests),
        "--warmup", "30",
        "--label", label,
    ]
    out = subprocess.check_output(cmd, text=True).strip()
    return json.loads(out.splitlines()[-1])


def post_json(url: str, payload: dict) -> dict:
    data = json.dumps(payload).encode()
    req = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(req, timeout=60) as resp:
        return json.loads(resp.read().decode())


def psql_exec(sql: str, check: bool = False):
    env = os.environ.copy()
    if PG_PASSWORD:
        env["PGPASSWORD"] = PG_PASSWORD
    subprocess.run(
        ["psql", "-h", PG_HOST, "-p", str(PG_PORT), "-U", PG_USER, "-d", PG_DB, "-c", sql],
        check=check,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env=env,
    )


def cleanup_isogi_pg():
    psql_exec(
        """
        TRUNCATE online_features, engine_tile_state, offline_outbox;
        """
    )


def prepare_feast_data(num_entities: int):
    import pandas as pd

    data_dir = FEAST_REPO / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    now = datetime.now(timezone.utc)
    df = pd.DataFrame(
        {
            "user_id": [f"user_{i}" for i in range(num_entities)],
            "event_timestamp": [now] * num_entities,
            "txn_count_1h": [float((i % 10) + 1) for i in range(num_entities)],
            "txn_sum_1h": [float((i % 500) + 10.0) for i in range(num_entities)],
        }
    )
    parquet_path = data_dir / "user_txn_1h.parquet"
    df.to_parquet(parquet_path, index=False)

    yaml_text = f"""project: isogi_bench_feast
provider: local
registry: data/registry.db
offline_store:
  type: file
online_store:
  type: postgres
  host: {PG_HOST}
  port: {PG_PORT}
  database: {PG_DB}
  db_schema: feast_bench
  user: {PG_USER}
  password: "{PG_PASSWORD}"
  sslmode: disable
"""
    (FEAST_REPO / "feature_store.yaml").write_text(yaml_text)

    # Ensure isolated schema exists in Postgres.
    env = os.environ.copy()
    if PG_PASSWORD:
        env["PGPASSWORD"] = PG_PASSWORD
    subprocess.run(
        [
            "psql", "-h", PG_HOST, "-p", str(PG_PORT), "-U", PG_USER, "-d", PG_DB,
            "-c", "DROP SCHEMA IF EXISTS feast_bench CASCADE; CREATE SCHEMA feast_bench;",
        ],
        check=True,
        stdout=subprocess.DEVNULL,
        env=env,
    )


def benchmark_isogi(tmp: Path, read_cache: bool = False) -> dict:
    mode_label = "isogi_cache" if read_cache else "isogi"
    heading = "Isogi + --read-cache" if read_cache else "Isogi (Postgres-only)"
    print(f"\n=== Benchmarking {heading} ({NUM_ENTITIES:,} entities) ===")
    cleanup_isogi_pg()
    duckdb_path = tmp / f"{mode_label}.duckdb"
    env = os.environ.copy()
    env.setdefault("DUCKDB_LIB_DIR", "/opt/homebrew/opt/duckdb/lib")
    env.setdefault("DYLD_LIBRARY_PATH", "/opt/homebrew/opt/duckdb/lib")

    # Apply config once to ensure tables exist before clean restart timing.
    subprocess.run(
        [str(ISOGI_BIN), "apply", "--config", str(ROOT / "features.yaml"), "--database-url", DATABASE_URL],
        check=True,
        env=env,
        stdout=subprocess.DEVNULL,
    )
    cleanup_isogi_pg()

    serve_cmd = [
        str(ISOGI_BIN), "serve",
        "--config", str(ROOT / "features.yaml"),
        "--database-url", DATABASE_URL,
        "--duckdb-path", str(duckdb_path),
        "--bind", ISOGI_ADDR,
    ]
    if read_cache:
        serve_cmd.extend(["--read-cache", "--read-cache-max-entries", str(max(NUM_ENTITIES, 250_000))])

    proc = subprocess.Popen(
        serve_cmd,
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        startup_ms = wait_for_health(f"http://{ISOGI_ADDR}/health")
        rss_idle = rss_mb(proc.pid)

        # Seed NUM_ENTITIES via real HTTP POST /v1/ingest in batches of 1,000.
        batch_size = 1000
        t0 = time.monotonic()
        for start in range(0, NUM_ENTITIES, batch_size):
            end = min(start + batch_size, NUM_ENTITIES)
            events = [
                {
                    "entity_key": f"user_{i}",
                    "timestamp": BASE_TS_MS + (i % 60) * 1000,
                    "values": {"amount": float((i % 500) + 10.0)},
                }
                for i in range(start, end)
            ]
            post_json(f"http://{ISOGI_ADDR}/v1/ingest", {"events": events})
        ingest_s = time.monotonic() - t0
        ingest_eps = NUM_ENTITIES / ingest_s

        # Wait for background outbox drainer to finish flushing into DuckDB.
        while True:
            with urllib.request.urlopen(f"http://{ISOGI_ADDR}/health", timeout=2.0) as resp:
                h = json.loads(resp.read().decode())
                if h.get("offline_outbox_pending", 0) == 0:
                    break
            time.sleep(0.05)

        # Let Postgres update planner stats before timing reads (applied equally to Feast).
        psql_exec("VACUUM ANALYZE online_features; VACUUM ANALYZE engine_tile_state; VACUUM ANALYZE offline_outbox;")

        if not read_cache and os.environ.get("BENCH_EXPLAIN") == "1":
            keys_sql = ",".join(f"'user_{i}'" for i in range(100))
            env_pg = os.environ.copy()
            if PG_PASSWORD:
                env_pg["PGPASSWORD"] = PG_PASSWORD
            exp = subprocess.run(
                [
                    "psql", "-h", PG_HOST, "-p", str(PG_PORT), "-U", PG_USER, "-d", PG_DB,
                    "-c", f"EXPLAIN (ANALYZE, BUFFERS) SELECT entity_key, event_ts_ms, features FROM online_features WHERE feature_view = 'user_transactions_1h' AND entity_key = ANY(ARRAY[{keys_sql}]);",
                ],
                text=True,
                capture_output=True,
                env=env_pg,
            )
            print("  --- EXPLAIN 100 keys ---\n" + exp.stdout.strip())

        print(f"  startup={startup_ms:.0f}ms  ingest={ingest_eps:,.0f} ev/s  binary={file_size_mb(ISOGI_BIN):.1f}MB  rss_idle={rss_idle:.1f}MB")

        online = []
        for keys_n in [1, 10, 100]:
            keys = [f"user_{i}" for i in range(keys_n)]
            body = {"feature_view": "user_transactions_1h", "entity_keys": keys}
            for conc in [1, 16, 64]:
                reqs = 3000 if keys_n == 1 else (2000 if keys_n == 10 else 600)
                if conc == 1:
                    reqs = min(reqs, 1000)
                r = run_http_bench(
                    ISOGI_ADDR, "/v1/features/online", body, conc, reqs,
                    f"{mode_label}_online_{keys_n}k_c{conc}", tmp,
                )
                print(f"  {r['label']:<26} qps={r['qps']:>9.1f}  p50={r['p50_ms']:>6.2f}ms  p95={r['p95_ms']:>6.2f}ms  p99={r['p99_ms']:>6.2f}ms")
                online.append({"keys": keys_n, **r})

        rss_loaded = rss_mb(proc.pid)
        return {
            "startup_ms": round(startup_ms, 1),
            "rss_idle_mb": round(rss_idle, 1),
            "rss_loaded_mb": round(rss_loaded, 1),
            "artifact_mb": round(file_size_mb(ISOGI_BIN), 1),
            "ingest_eps": round(ingest_eps, 0),
            "online": online,
        }
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
        cleanup_isogi_pg()


def benchmark_feast(tmp: Path) -> dict:
    print(f"\n=== Benchmarking Feast ({NUM_ENTITIES:,} entities) ===")
    feast_bin = ROOT / "benchmarks" / ".venv" / "bin" / "feast"
    venv_dir = ROOT / "benchmarks" / ".venv"
    prepare_feast_data(NUM_ENTITIES)

    subprocess.run([str(feast_bin), "apply"], cwd=FEAST_REPO, check=True, stdout=subprocess.DEVNULL)
    t_mat = time.monotonic()
    end_iso = datetime.now(timezone.utc).isoformat()
    subprocess.run([str(feast_bin), "materialize-incremental", end_iso], cwd=FEAST_REPO, check=True, stdout=subprocess.DEVNULL)
    mat_s = time.monotonic() - t_mat
    mat_eps = NUM_ENTITIES / mat_s

    psql_exec("VACUUM ANALYZE;")

    proc = subprocess.Popen(
        [
            str(feast_bin), "serve",
            "--host", "127.0.0.1",
            "--port", "18081",
            "--no-access-log",
            "--workers", "4",
            "--max-requests", "0",
            "--gc-freeze",
        ],
        cwd=FEAST_REPO,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        startup_ms = wait_for_health(f"http://{FEAST_ADDR}/health", timeout_s=60.0)
        rss_idle = rss_mb(proc.pid)
        print(f"  startup={startup_ms:.0f}ms  materialize={mat_eps:,.0f} rows/s  venv={file_size_mb(venv_dir):.1f}MB  rss_idle_4w={rss_idle:.1f}MB")

        online = []
        for keys_n in [1, 10, 100]:
            keys = [f"user_{i}" for i in range(keys_n)]
            body = {
                "features": [
                    "user_transactions_1h:txn_count_1h",
                    "user_transactions_1h:txn_sum_1h",
                ],
                "entities": {"user_id": keys},
            }
            for conc in [1, 16, 64]:
                reqs = 1500 if keys_n == 1 else (1000 if keys_n == 10 else 400)
                if conc == 1:
                    reqs = min(reqs, 500)
                r = run_http_bench(
                    FEAST_ADDR, "/get-online-features", body, conc, reqs,
                    f"feast_online_{keys_n}k_c{conc}", tmp,
                )
                print(f"  {r['label']:<26} qps={r['qps']:>9.1f}  p50={r['p50_ms']:>6.2f}ms  p95={r['p95_ms']:>6.2f}ms  p99={r['p99_ms']:>6.2f}ms")
                online.append({"keys": keys_n, **r})

        rss_loaded = rss_mb(proc.pid)
        return {
            "startup_ms": round(startup_ms, 1),
            "rss_idle_mb": round(rss_idle, 1),
            "rss_loaded_mb": round(rss_loaded, 1),
            "artifact_mb": round(file_size_mb(venv_dir), 1),
            "materialize_eps": round(mat_eps, 0),
            "online": online,
        }
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
        env = os.environ.copy()
        if PG_PASSWORD:
            env["PGPASSWORD"] = PG_PASSWORD
        subprocess.run(
            ["psql", "-h", PG_HOST, "-p", str(PG_PORT), "-U", PG_USER, "-d", PG_DB, "-c", "DROP SCHEMA IF EXISTS feast_bench CASCADE;"],
            check=False,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=env,
        )


def main():
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(prefix="isogi-vs-feast-") as td:
        tmp = Path(td)
        isogi_res = benchmark_isogi(tmp, read_cache=False)
        isogi_cache_res = benchmark_isogi(tmp, read_cache=True)
        feast_res = benchmark_feast(tmp)

    summary = {
        "entities": NUM_ENTITIES,
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "isogi": isogi_res,
        "isogi_cache": isogi_cache_res,
        "feast": feast_res,
    }
    out_file = RESULTS_DIR / "latest.json"
    out_file.write_text(json.dumps(summary, indent=2))
    print(f"\nSaved raw results to {out_file}")


if __name__ == "__main__":
    main()
