use std::collections::BTreeMap;

use chrono::DateTime;
use serde::{Deserialize, Deserializer, Serialize, de};
use serde_json::Value;

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct IngestRequest {
    pub events: Vec<IngestEvent>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct IngestEvent {
    #[serde(default)]
    pub event_id: Option<String>,
    #[serde(default)]
    pub feature_view: Option<String>,
    pub entity_key: String,
    #[serde(deserialize_with = "deserialize_timestamp_ms")]
    pub timestamp: i64,
    #[serde(default)]
    pub values: BTreeMap<String, f64>,
    #[serde(default)]
    pub attributes: BTreeMap<String, Value>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct IngestResponse {
    pub accepted: usize,
    pub dropped_late: usize,
    #[serde(default)]
    pub deduped: usize,
    pub updated_entities: usize,
    pub offline_rows_queued: usize,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OutboxRow {
    pub id: i64,
    pub update: FeatureUpdate,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FeatureUpdate {
    pub feature_view: String,
    pub entity_name: String,
    pub entity_key: String,
    pub event_ts_ms: i64,
    pub features: BTreeMap<String, Option<f64>>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OnlineFeaturesRequest {
    pub feature_view: String,
    pub entity_keys: Vec<String>,
    #[serde(default)]
    pub features: Option<Vec<String>>,
    #[serde(default)]
    pub max_age: Option<String>,
    #[serde(default)]
    pub null_if_stale: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OnlineViewRequest {
    pub feature_view: String,
    #[serde(default)]
    pub features: Option<Vec<String>>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OnlineBatchRequest {
    pub entity_keys: Vec<String>,
    pub views: Vec<OnlineViewRequest>,
    #[serde(default)]
    pub max_age: Option<String>,
    #[serde(default)]
    pub null_if_stale: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OnlineBatchResponse {
    pub results: Vec<OnlineFeaturesResponse>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OnlineFeatureRow {
    pub entity_key: String,
    pub event_ts_ms: Option<i64>,
    pub features: BTreeMap<String, Option<f64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub age_ms: Option<i64>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OnlineFeaturesResponse {
    pub feature_view: String,
    pub entity_name: String,
    pub results: Vec<OnlineFeatureRow>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OfflineQueryRow {
    pub entity_key: String,
    #[serde(deserialize_with = "deserialize_timestamp_ms")]
    pub timestamp: i64,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OfflineFeaturesRequest {
    pub feature_view: String,
    pub rows: Vec<OfflineQueryRow>,
    #[serde(default)]
    pub features: Option<Vec<String>>,
    #[serde(default)]
    pub max_age: Option<String>,
    #[serde(default)]
    pub null_if_stale: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OfflineFeatureRow {
    pub entity_key: String,
    pub request_ts_ms: i64,
    pub feature_ts_ms: Option<i64>,
    pub features: BTreeMap<String, Option<f64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stale: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub age_ms: Option<i64>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct OfflineFeaturesResponse {
    pub feature_view: String,
    pub entity_name: String,
    pub results: Vec<OfflineFeatureRow>,
}

pub fn deserialize_timestamp_ms<'de, D>(deserializer: D) -> Result<i64, D::Error>
where
    D: Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum RawTimestamp {
        Millis(i64),
        Rfc3339(String),
    }

    match RawTimestamp::deserialize(deserializer)? {
        RawTimestamp::Millis(ms) => Ok(ms),
        RawTimestamp::Rfc3339(s) => DateTime::parse_from_rfc3339(&s)
            .map(|dt| dt.timestamp_millis())
            .map_err(|err| de::Error::custom(format!("invalid RFC3339 timestamp '{s}': {err}"))),
    }
}
