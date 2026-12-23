use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::ExitCode;

use isogi_core::{FeatureConfig, FsError, FsResult};
use isogi_server::{AppState, serve};
use isogi_store_offline::OfflineStore;
use isogi_store_online::OnlineStore;
use tracing_subscriber::EnvFilter;

const DEFAULT_READ_CACHE_MAX_ENTRIES: usize = 250_000;

const USAGE: &str = "\
isogi — fast, single-binary streaming feature store in Rust

USAGE:
  isogi apply --config <features.yaml> --database-url <url>
  isogi serve --config <features.yaml> --database-url <url> [--offline-store duckdb|clickhouse] [--duckdb-path <path>] [--clickhouse-url <url>] [--bind <addr>] [--read-cache] [--read-cache-max-entries <n>]
  isogi materialize [--offline-store duckdb|clickhouse] [--duckdb-path <path>] [--clickhouse-url <url>] --output <file.parquet> [--feature-view <name>]
  isogi join --input <labels.parquet|labels.csv> --output <train.parquet|train.csv> --feature-view <name> [--entity-col <col>] [--timestamp-col <col>] [--features <f1,f2,...>] [--config <features.yaml>] [--offline-store duckdb|clickhouse] [--duckdb-path <path>] [--clickhouse-url <url>]

ENV DEFAULTS:
  FEATURES_CONFIG        default: features.yaml
  DATABASE_URL           required for apply/serve if --database-url is omitted
  OFFLINE_STORE          duckdb (default) or clickhouse
  DUCKDB_PATH            default: data/offline.duckdb
  CLICKHOUSE_URL         e.g. http://localhost:8123 (required when offline-store=clickhouse)
  CLICKHOUSE_DB          default: default
  CLICKHOUSE_TABLE       default: offline_feature_history
  CLICKHOUSE_USER        optional ClickHouse username
  CLICKHOUSE_PASSWORD    optional ClickHouse password
  BIND_ADDR              default: 127.0.0.1:8080
  READ_CACHE             set to 1/true to enable optional in-memory read-through cache
  READ_CACHE_MAX_ENTRIES default: 250000
  RUST_LOG               default: isogi=info
  LOG_FORMAT             default: text (set to json for structured JSON logs)
";

fn init_tracing() {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("isogi=info,isogi_server=info"));
    let log_format = env::var("LOG_FORMAT").unwrap_or_default();
    if matches!(log_format.as_str(), "json" | "JSON") {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(filter)
            .json()
            .try_init();
    } else {
        let _ = tracing_subscriber::fmt().with_env_filter(filter).try_init();
    }
}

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

fn open_offline_store(
    args: &[String],
    config: Option<&FeatureConfig>,
) -> FsResult<(OfflineStore, String)> {
    let explicit_kind =
        take_flag(args, "--offline-store")?.or_else(|| env::var("OFFLINE_STORE").ok());
    let explicit_ch_url =
        take_flag(args, "--clickhouse-url")?.or_else(|| env::var("CLICKHOUSE_URL").ok());
    let explicit_duckdb_path =
        take_flag(args, "--duckdb-path")?.or_else(|| env::var("DUCKDB_PATH").ok());

    if explicit_kind.as_deref() == Some("clickhouse") || explicit_ch_url.is_some() {
        let url = explicit_ch_url.ok_or_else(|| {
            FsError::Config("ClickHouse URL required via --clickhouse-url or CLICKHOUSE_URL".into())
        })?;
        let db = take_flag(args, "--clickhouse-db")?
            .or_else(|| env::var("CLICKHOUSE_DB").ok())
            .unwrap_or_else(|| "default".to_string());
        let table = take_flag(args, "--clickhouse-table")?
            .or_else(|| env::var("CLICKHOUSE_TABLE").ok())
            .unwrap_or_else(|| "offline_feature_history".to_string());
        let user =
            take_flag(args, "--clickhouse-user")?.or_else(|| env::var("CLICKHOUSE_USER").ok());
        let password = take_flag(args, "--clickhouse-password")?
            .or_else(|| env::var("CLICKHOUSE_PASSWORD").ok());
        let label = format!("{url}/{db}.{table}");
        return Ok((
            OfflineStore::open_clickhouse(&url, &db, &table, user, password)?,
            label,
        ));
    }

    if let Some(kind) = explicit_kind.as_deref()
        && kind != "duckdb"
    {
        return Err(FsError::Config(format!(
            "unsupported --offline-store '{kind}' (expected 'duckdb' or 'clickhouse')"
        )));
    }

    if explicit_duckdb_path.is_none()
        && let Some(cfg) = config
        && let Some(offline_cfg) = &cfg.offline_store
    {
        let label = match offline_cfg {
            isogi_core::OfflineStoreConfig::DuckDb { path } => path.clone(),
            isogi_core::OfflineStoreConfig::ClickHouse {
                url,
                database,
                table,
                ..
            } => format!("{url}/{database}.{table}"),
        };
        return Ok((OfflineStore::from_config(offline_cfg)?, label));
    }

    let path = duckdb_path_arg(args)?;
    let label = path.display().to_string();
    Ok((OfflineStore::open(&path)?, label))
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
            init_tracing();
            let cfg_path = config_path_arg(rest)?;
            let db_url = database_url_arg(rest)?;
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
            let (offline, offline_label) = open_offline_store(rest, Some(&config))?;
            tracing::info!(
                offline_store = offline.backend_name(),
                target = %offline_label,
                "configured offline store"
            );
            let state =
                AppState::init_with_stores(config, &db_url, offline, read_cache_cap).await?;
            serve(state, &bind_addr).await
        }
        "materialize" => {
            let output = take_flag(rest, "--output")?
                .map(PathBuf::from)
                .ok_or_else(|| {
                    FsError::Config("missing required --output <file.parquet>".into())
                })?;
            let feature_view = take_flag(rest, "--feature-view")?;
            let (offline, offline_label) = open_offline_store(rest, None)?;
            let exported = offline.export_parquet(&output, feature_view.as_deref())?;
            println!(
                "exported {exported} rows from {offline_label} ({}) to {}",
                offline.backend_name(),
                output.display()
            );
            Ok(())
        }
        "join" => {
            let input = take_flag(rest, "--input")?
                .map(PathBuf::from)
                .ok_or_else(|| {
                    FsError::Config("missing required --input <labels.parquet|labels.csv>".into())
                })?;
            let output = take_flag(rest, "--output")?
                .map(PathBuf::from)
                .ok_or_else(|| {
                    FsError::Config("missing required --output <train.parquet|train.csv>".into())
                })?;
            let feature_view = take_flag(rest, "--feature-view")?
                .ok_or_else(|| FsError::Config("missing required --feature-view <name>".into()))?;

            let explicit_cfg = take_flag(rest, "--config")?;
            let config = match explicit_cfg {
                Some(p) => Some(FeatureConfig::from_path(&PathBuf::from(p))?),
                None => None,
            };

            let view_cfg = config.as_ref().and_then(|c| c.feature_view(&feature_view));
            if let Some(cfg) = &config
                && cfg.feature_view(&feature_view).is_none()
            {
                return Err(FsError::NotFound(format!(
                    "unknown feature_view '{feature_view}' in config"
                )));
            }

            let entity_col = take_flag(rest, "--entity-col")?
                .or_else(|| view_cfg.map(|v| v.entity.clone()))
                .unwrap_or_else(|| "entity_key".to_string());
            let timestamp_col =
                take_flag(rest, "--timestamp-col")?.unwrap_or_else(|| "timestamp".to_string());

            let explicit_features: Option<Vec<String>> =
                take_flag(rest, "--features")?.map(|raw| {
                    raw.split(',')
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                        .map(ToString::to_string)
                        .collect()
                });
            let requested_features: Vec<String> = match (explicit_features, view_cfg) {
                (Some(list), Some(v)) => v.resolve_features(Some(&list))?,
                (Some(list), None) => list,
                (None, Some(v)) => v.resolve_features(None)?,
                (None, None) => Vec::new(),
            };

            let (offline, offline_label) = open_offline_store(rest, config.as_ref())?;
            let stats = offline.join_dataset_file(
                &input,
                &output,
                &feature_view,
                &entity_col,
                &timestamp_col,
                &requested_features,
            )?;
            println!(
                "joined {} rows ({} matched) with {} feature(s) [{}] from {offline_label} ({}) -> {}",
                stats.input_rows,
                stats.matched_rows,
                stats.features.len(),
                stats.features.join(", "),
                offline.backend_name(),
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
