pub mod config;
pub mod error;
pub mod types;

pub use config::{
    AggregationKind, EntityConfig, FeatureConfig, FeatureSpec, FeatureViewConfig, FilterCondition,
    FilterOps, OfflineStoreConfig, parse_duration_ms, validate_sql_ident,
};
pub use error::{FsError, FsResult};
pub use types::{
    FeatureUpdate, IngestEvent, IngestRequest, IngestResponse, OfflineFeatureRow,
    OfflineFeaturesRequest, OfflineFeaturesResponse, OfflineQueryRow, OnlineBatchRequest,
    OnlineBatchResponse, OnlineFeatureRow, OnlineFeaturesRequest, OnlineFeaturesResponse,
    OnlineViewRequest, OutboxRow,
};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_and_validates_sample_config() {
        let yaml = r#"
project: ecommerce_fraud
entities:
  - name: user_id
    value_type: string
feature_views:
  - name: user_transactions_1h
    entity: user_id
    tile_size: 1m
    features:
      - name: txn_count_1h
        aggregation: count
        field: amount
        window: 1h
      - name: txn_sum_1h
        aggregation: sum
        field: amount
        window: 1h
"#;
        let cfg = FeatureConfig::from_yaml_str(yaml).expect("valid config");
        assert_eq!(cfg.project, "ecommerce_fraud");
        assert_eq!(cfg.entities.len(), 1);
        let view = cfg.feature_view("user_transactions_1h").expect("view");
        assert_eq!(view.tile_size_ms().unwrap(), 60_000);
        assert_eq!(view.max_window_ms().unwrap(), 3_600_000);
    }

    #[test]
    fn rejects_invalid_entity_reference() {
        let yaml = r#"
project: bad
entities:
  - name: user_id
feature_views:
  - name: v1
    entity: missing_id
    features:
      - name: f1
        aggregation: count
        field: amount
        window: 1h
"#;
        assert!(FeatureConfig::from_yaml_str(yaml).is_err());
    }

    #[test]
    fn rejects_window_not_multiple_of_tile() {
        let yaml = r#"
project: bad
entities:
  - name: user_id
feature_views:
  - name: v1
    entity: user_id
    tile_size: 5m
    features:
      - name: f1
        aggregation: sum
        field: amount
        window: 12m
"#;
        assert!(FeatureConfig::from_yaml_str(yaml).is_err());
    }

    #[test]
    fn deserializes_rfc3339_and_epoch_ms_timestamps() {
        let e1: IngestEvent = serde_json::from_str(
            r#"{"entity_key":"u1","timestamp":"2026-12-19T12:00:00Z","values":{"amount":10.5}}"#,
        )
        .unwrap();
        let e2: IngestEvent = serde_json::from_str(&format!(
            r#"{{"entity_key":"u1","timestamp":{},"values":{{"amount":10.5}}}}"#,
            e1.timestamp
        ))
        .unwrap();
        assert_eq!(e1.timestamp, e2.timestamp);
    }

    #[test]
    fn parses_fraud_aggregations_and_where_filters() {
        let yaml = r#"
project: fraud
entities:
  - name: user_id
feature_views:
  - name: user_fraud_1h
    entity: user_id
    tile_size: 1m
    features:
      - name: txn_min_1h
        aggregation: min
        field: amount
        window: 1h
      - name: txn_max_1h
        aggregation: max
        field: amount
        window: 1h
      - name: distinct_merchants_1h
        aggregation: approx_distinct
        field: merchant_id
        window: 1h
      - name: high_risk_sum_1h
        aggregation: sum
        field: amount
        window: 1h
        where:
          amount: { gte: 100.0 }
          status: "declined"
          country: { in: ["US", "GB"] }
"#;
        let cfg = FeatureConfig::from_yaml_str(yaml).expect("valid fraud config");
        assert_eq!(cfg.feature_views[0].features.len(), 4);

        let bad_empty_in = yaml.replace(r#"["US", "GB"]"#, "[]");
        assert!(FeatureConfig::from_yaml_str(&bad_empty_in).is_err());

        let ev: IngestEvent = serde_json::from_str(
            r#"{"event_id":"evt-1","entity_key":"u1","timestamp":"2026-12-23T00:00:00Z","values":{"amount":250.0},"attributes":{"merchant_id":"m1","status":"declined","country":"US"}}"#,
        )
        .unwrap();
        assert_eq!(ev.event_id.as_deref(), Some("evt-1"));
        assert_eq!(ev.attributes["merchant_id"], "m1");
    }
}
