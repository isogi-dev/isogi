use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;

use isogi_core::{FeatureConfig, FsError, FsResult};
use isogi_server::{AppState, serve};
use isogi_store_offline::OfflineStore;
use isogi_store_online::OnlineStore;

const DEFAULT_READ_CACHE_MAX_ENTRIES: usize = 250_000;

const USAGE: &str = "\
isogi — fast, single-binary streaming feature store in Rust

USAGE:
  isogi apply --config <features.yaml> --database-url <url>
  isogi serve --config <features.yaml> --database-url <url> [--duckdb-path <path>] [--bind <addr>] [--read-cache] [--read-cache-max-entries <n>]
  isogi materialize --duckdb-path <path> --output <file.parquet> [--feature-view <name>]

ENV DEFAULTS:
  FEATURES_CONFIG        default: features.yaml
  DATABASE_URL           required for apply/serve if --database-url is omitted
  DUCKDB_PATH            default: data/offline.duckdb
  BIND_ADDR              default: 127.0.0.1:8080
  READ_CACHE             set to 1/true to enable optional in-memory read-through cache
  READ_CACHE_MAX_ENTRIES default: 250000
";

fn take_flag(args: &[String], flag: &str) -> FsResult<Option<String>> {
    let mut i = 0;
    while i < args.len() {
        if args[i] == flag {
            let val = args
                .get(i + 1)
                .ok_or_else(|| FsError::Config(format!("missing value for {flag}")))?;
            return Ok(Some(val.clone()));
        }
        i += 1;
    }
    Ok(None)
}

fn config_path_arg(args: &[String]) -> FsResult<PathBuf> {
    let path = take_flag(args, "--config")?
        .or_else(|| env::var("FEATURES_CONFIG").ok())
        .unwrap_or_else(|| "features.yaml".to_string());
    Ok(PathBuf::from(path))
}

fn database_url_arg(args: &[String]) -> FsResult<String> {
    take_flag(args, "--database-url")?
        .or_else(|| env::var("DATABASE_URL").ok())
        .ok_or_else(|| {
            FsError::Config(
                "Postgres connection string required via --database-url or DATABASE_URL".into(),
            )
        })
}

fn duckdb_path_arg(args: &[String]) -> FsResult<PathBuf> {
    let path = take_flag(args, "--duckdb-path")?
        .or_else(|| env::var("DUCKDB_PATH").ok())
        .unwrap_or_else(|| "data/offline.duckdb".to_string());
    Ok(PathBuf::from(path))
}

async fn run() -> FsResult<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    let Some(cmd) = args.first().map(String::as_str) else {
        print!("{USAGE}");
        return Ok(());
    };
    let rest = &args[1..];

    match cmd {
        "apply" => {
            let cfg_path = config_path_arg(rest)?;
            let db_url = database_url_arg(rest)?;
            let raw_yaml = fs::read_to_string(&cfg_path).map_err(|err| {
                FsError::Config(format!("failed to read {}: {err}", cfg_path.display()))
            })?;
            let config = FeatureConfig::from_yaml_str(&raw_yaml)?;
            let online = OnlineStore::connect(&db_url).await?;
            online.migrate().await?;
            online.apply_config(&config.project, &raw_yaml).await?;
            println!(
                "applied project '{}' ({} entities, {} feature_views)",
                config.project,
                config.entities.len(),
                config.feature_views.len()
            );
            Ok(())
        }
        "serve" => {
            let cfg_path = config_path_arg(rest)?;
            let db_url = database_url_arg(rest)?;
            let duckdb_path = duckdb_path_arg(rest)?;
            let bind_addr = take_flag(rest, "--bind")?
                .or_else(|| env::var("BIND_ADDR").ok())
                .unwrap_or_else(|| "127.0.0.1:8080".to_string());
            let read_cache_enabled = rest.iter().any(|a| a == "--read-cache")
                || env::var("READ_CACHE")
                    .map(|v| matches!(v.as_str(), "1" | "true" | "TRUE" | "yes"))
                    .unwrap_or(false);
            let read_cache_cap = if read_cache_enabled {
                let raw = take_flag(rest, "--read-cache-max-entries")?
                    .or_else(|| env::var("READ_CACHE_MAX_ENTRIES").ok());
                let cap = match raw {
                    Some(s) => s.parse::<usize>().map_err(|_| {
                        FsError::Config(format!("invalid --read-cache-max-entries value '{s}'"))
                    })?,
                    None => DEFAULT_READ_CACHE_MAX_ENTRIES,
                };
                if cap == 0 {
                    return Err(FsError::Config(
                        "--read-cache-max-entries must be greater than 0".into(),
                    ));
                }
                Some(cap)
            } else {
                None
            };
            let config = FeatureConfig::from_path(&cfg_path)?;
            let state =
                AppState::init_with_cache(config, &db_url, Some(&duckdb_path), read_cache_cap)
                    .await?;
            serve(state, &bind_addr).await
        }
        "materialize" => {
            let duckdb_path = duckdb_path_arg(rest)?;
            let output = take_flag(rest, "--output")?
                .map(PathBuf::from)
                .ok_or_else(|| {
                    FsError::Config("missing required --output <file.parquet>".into())
                })?;
            let feature_view = take_flag(rest, "--feature-view")?;
            let offline = OfflineStore::open(&duckdb_path)?;
            let exported = offline.export_parquet(&output, feature_view.as_deref())?;
            println!(
                "exported {exported} rows from {} to {}",
                duckdb_path.display(),
                output.display()
            );
            Ok(())
        }
        "-h" | "--help" | "help" => {
            print!("{USAGE}");
            Ok(())
        }
        other => Err(FsError::Config(format!(
            "unknown command '{other}'\n\n{USAGE}"
        ))),
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    if let Err(err) = run().await {
        eprintln!("error: {err}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}
