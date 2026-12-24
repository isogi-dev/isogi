use std::collections::{BTreeMap, HashSet};
use std::fs;
use std::path::Path;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::error::{FsError, FsResult};

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FeatureConfig {
    pub project: String,
    #[serde(default)]
    pub offline_store: Option<OfflineStoreConfig>,
    pub entities: Vec<EntityConfig>,
    pub feature_views: Vec<FeatureViewConfig>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "lowercase")]
pub enum OfflineStoreConfig {
    DuckDb {
        #[serde(default = "default_duckdb_path")]
        path: String,
    },
    ClickHouse {
        url: String,
        #[serde(default = "default_clickhouse_db")]
        database: String,
        #[serde(default = "default_clickhouse_table")]
        table: String,
        #[serde(default)]
        user: Option<String>,
        #[serde(default)]
        password: Option<String>,
    },
}

fn default_duckdb_path() -> String {
    "data/offline.duckdb".to_string()
}

fn default_clickhouse_db() -> String {
    "default".to_string()
}

fn default_clickhouse_table() -> String {
    "offline_feature_history".to_string()
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct EntityConfig {
    pub name: String,
    #[serde(default = "default_entity_type")]
    pub value_type: String,
    #[serde(default)]
    pub description: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FeatureViewConfig {
    pub name: String,
    pub entity: String,
    #[serde(default)]
    pub source: Option<String>,
    #[serde(default = "default_tile_size")]
    pub tile_size: String,
    #[serde(default)]
    pub ttl: Option<String>,
    pub features: Vec<FeatureSpec>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct FeatureSpec {
    pub name: String,
    pub aggregation: AggregationKind,
    #[serde(default = "default_field")]
    pub field: String,
    pub window: String,
    #[serde(default, rename = "where")]
    pub filter: Option<BTreeMap<String, FilterCondition>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum AggregationKind {
    Sum,
    Count,
    Avg,
    Min,
    Max,
    ApproxDistinct,
}

/// Filter condition for a `where:` clause on a feature spec.
/// Supports either scalar equality (`status: "declined"`) or operator maps (`amount: { gte: 100 }`).
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(untagged)]
pub enum FilterCondition {
    Ops(FilterOps),
    Eq(Value),
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct FilterOps {
    #[serde(default)]
    pub eq: Option<Value>,
    #[serde(default)]
    pub neq: Option<Value>,
    #[serde(default)]
    pub gt: Option<f64>,
    #[serde(default)]
    pub gte: Option<f64>,
    #[serde(default)]
    pub lt: Option<f64>,
    #[serde(default)]
    pub lte: Option<f64>,
    #[serde(default, rename = "in")]
    pub in_list: Option<Vec<Value>>,
}

fn default_entity_type() -> String {
    "string".to_string()
}

fn default_tile_size() -> String {
    "1m".to_string()
}

fn default_field() -> String {
    "value".to_string()
}

impl FeatureConfig {
    pub fn from_yaml_str(raw: &str) -> FsResult<Self> {
        let cfg: Self = serde_yaml::from_str(raw)
            .map_err(|err| FsError::Config(format!("failed to parse features YAML: {err}")))?;
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn from_path(path: &Path) -> FsResult<Self> {
        let raw = fs::read_to_string(path)
            .map_err(|err| FsError::Config(format!("failed to read {}: {err}", path.display())))?;
        Self::from_yaml_str(&raw)
    }

    pub fn validate(&self) -> FsResult<()> {
        if self.project.trim().is_empty() {
            return Err(FsError::Validation("project name must not be empty".into()));
        }
        if self.entities.is_empty() {
            return Err(FsError::Validation(
                "at least one entity must be defined".into(),
            ));
        }
        if self.feature_views.is_empty() {
            return Err(FsError::Validation(
                "at least one feature_view must be defined".into(),
            ));
        }

        let mut entity_names = HashSet::new();
        for entity in &self.entities {
            if entity.name.trim().is_empty() {
                return Err(FsError::Validation("entity name must not be empty".into()));
            }
            if !entity_names.insert(entity.name.as_str()) {
                return Err(FsError::Validation(format!(
                    "duplicate entity name '{}'",
                    entity.name
                )));
            }
        }

        let mut view_names = HashSet::new();
        for view in &self.feature_views {
            if view.name.trim().is_empty() {
                return Err(FsError::Validation(
                    "feature_view name must not be empty".into(),
                ));
            }
            if !view_names.insert(view.name.as_str()) {
                return Err(FsError::Validation(format!(
                    "duplicate feature_view name '{}'",
                    view.name
                )));
            }
            if !entity_names.contains(view.entity.as_str()) {
                return Err(FsError::Validation(format!(
                    "feature_view '{}' references unknown entity '{}'",
                    view.name, view.entity
                )));
            }
            if view.features.is_empty() {
                return Err(FsError::Validation(format!(
                    "feature_view '{}' must define at least one feature",
                    view.name
                )));
            }

            let tile_ms = parse_duration_ms(&view.tile_size).map_err(|err| {
                FsError::Validation(format!(
                    "feature_view '{}' invalid tile_size '{}': {err}",
                    view.name, view.tile_size
                ))
            })?;
            if let Some(ttl) = &view.ttl {
                parse_duration_ms(ttl).map_err(|err| {
                    FsError::Validation(format!(
                        "feature_view '{}' invalid ttl '{ttl}': {err}",
                        view.name
                    ))
                })?;
            }

            let mut feature_names = HashSet::new();
            for feature in &view.features {
                if feature.name.trim().is_empty() {
                    return Err(FsError::Validation(format!(
                        "feature_view '{}' has a feature with empty name",
                        view.name
                    )));
                }
                if !feature_names.insert(feature.name.as_str()) {
                    return Err(FsError::Validation(format!(
                        "duplicate feature '{}' in feature_view '{}'",
                        feature.name, view.name
                    )));
                }
                if feature.field.trim().is_empty() {
                    return Err(FsError::Validation(format!(
                        "feature '{}' in '{}' must specify a non-empty field",
                        feature.name, view.name
                    )));
                }
                let window_ms = parse_duration_ms(&feature.window).map_err(|err| {
                    FsError::Validation(format!(
                        "feature '{}' invalid window '{}': {err}",
                        feature.name, feature.window
                    ))
                })?;
                if window_ms < tile_ms {
                    return Err(FsError::Validation(format!(
                        "feature '{}' window ({}) must be >= tile_size ({})",
                        feature.name, feature.window, view.tile_size
                    )));
                }
                if window_ms % tile_ms != 0 {
                    return Err(FsError::Validation(format!(
                        "feature '{}' window ({}) must be a multiple of tile_size ({})",
                        feature.name, feature.window, view.tile_size
                    )));
                }
                if let Some(filters) = &feature.filter {
                    for (filter_field, cond) in filters {
                        if filter_field.trim().is_empty() {
                            return Err(FsError::Validation(format!(
                                "feature '{}' in '{}' has a filter with an empty field name",
                                feature.name, view.name
                            )));
                        }
                        if let FilterCondition::Ops(ops) = cond {
                            let has_any = ops.eq.is_some()
                                || ops.neq.is_some()
                                || ops.gt.is_some()
                                || ops.gte.is_some()
                                || ops.lt.is_some()
                                || ops.lte.is_some()
                                || ops.in_list.is_some();
                            if !has_any {
                                return Err(FsError::Validation(format!(
                                    "feature '{}' filter on '{}' must specify at least one operator",
                                    feature.name, filter_field
                                )));
                            }
                            for (op_name, num) in [
                                ("gt", ops.gt),
                                ("gte", ops.gte),
                                ("lt", ops.lt),
                                ("lte", ops.lte),
                            ] {
                                if let Some(n) = num
                                    && !n.is_finite()
                                {
                                    return Err(FsError::Validation(format!(
                                        "feature '{}' filter '{filter_field}.{op_name}' must be finite",
                                        feature.name
                                    )));
                                }
                            }
                            if let Some(list) = &ops.in_list
                                && list.is_empty()
                            {
                                return Err(FsError::Validation(format!(
                                    "feature '{}' filter '{filter_field}.in' must not be empty",
                                    feature.name
                                )));
                            }
                        }
                    }
                }
            }
        }

        if let Some(store) = &self.offline_store {
            match store {
                OfflineStoreConfig::DuckDb { path } => {
                    if path.trim().is_empty() {
                        return Err(FsError::Validation(
                            "offline_store duckdb path must not be empty".into(),
                        ));
                    }
                }
                OfflineStoreConfig::ClickHouse {
                    url,
                    database,
                    table,
                    ..
                } => {
                    if url.trim().is_empty() {
                        return Err(FsError::Validation(
                            "offline_store clickhouse url must not be empty".into(),
                        ));
                    }
                    validate_sql_ident(database, "clickhouse database")?;
                    validate_sql_ident(table, "clickhouse table")?;
                }
            }
        }

        Ok(())
    }

    pub fn feature_view(&self, name: &str) -> Option<&FeatureViewConfig> {
        self.feature_views.iter().find(|v| v.name == name)
    }
}

impl FeatureViewConfig {
    pub fn tile_size_ms(&self) -> FsResult<i64> {
        parse_duration_ms(&self.tile_size)
    }

    pub fn ttl_ms(&self) -> FsResult<Option<i64>> {
        self.ttl.as_deref().map(parse_duration_ms).transpose()
    }

    pub fn max_window_ms(&self) -> FsResult<i64> {
        let mut max_ms = 0i64;
        for f in &self.features {
            max_ms = max_ms.max(parse_duration_ms(&f.window)?);
        }
        Ok(max_ms)
    }

    pub fn resolve_features(&self, requested: Option<&[String]>) -> FsResult<Vec<String>> {
        match requested {
            None | Some([]) => Ok(self.features.iter().map(|f| f.name.clone()).collect()),
            Some(list) => {
                for name in list {
                    if !self.features.iter().any(|f| f.name == *name) {
                        return Err(FsError::Validation(format!(
                            "unknown feature '{}' in feature_view '{}'",
                            name, self.name
                        )));
                    }
                }
                Ok(list.to_vec())
            }
        }
    }
}

pub fn validate_sql_ident(input: &str, label: &str) -> FsResult<()> {
    let valid = !input.is_empty() && input.chars().all(|c| c.is_ascii_alphanumeric() || c == '_');
    if !valid {
        return Err(FsError::Validation(format!(
            "invalid {label} '{input}' (expected ASCII letters, digits, or '_')"
        )));
    }
    Ok(())
}

pub fn parse_duration_ms(input: &str) -> FsResult<i64> {
    let trimmed = input.trim();
    if trimmed.len() < 2 {
        return Err(FsError::Validation(format!(
            "duration '{input}' must end with s, m, h, or d"
        )));
    }
    let (num_str, unit) = trimmed.split_at(trimmed.len() - 1);
    let value: i64 = num_str.parse().map_err(|_| {
        FsError::Validation(format!("duration '{input}' has invalid integer amount"))
    })?;
    if value <= 0 {
        return Err(FsError::Validation(format!(
            "duration '{input}' must be positive"
        )));
    }
    let multiplier = match unit {
        "s" => 1_000i64,
        "m" => 60_000i64,
        "h" => 3_600_000i64,
        "d" => 86_400_000i64,
        _ => {
            return Err(FsError::Validation(format!(
                "duration '{input}' has unsupported unit '{unit}' (expected s, m, h, or d)"
            )));
        }
    };
    value
        .checked_mul(multiplier)
        .ok_or_else(|| FsError::Validation(format!("duration '{input}' overflows i64")))
}
