use std::collections::{BTreeMap, HashMap};

use isogi_core::{
    AggregationKind, FeatureConfig, FeatureUpdate, FeatureViewConfig, FsError, FsResult,
    IngestEvent, parse_duration_ms,
};
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct FieldAgg {
    pub count: u64,
    pub sum: f64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct TileBucket {
    pub stats: BTreeMap<String, FieldAgg>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EntityCheckpoint {
    pub feature_view: String,
    pub entity_key: String,
    pub max_event_ts_ms: i64,
    pub tiles: BTreeMap<i64, TileBucket>,
}

#[derive(Debug, Clone, Default)]
pub struct EngineBatchResult {
    pub accepted: usize,
    pub dropped_late: usize,
    pub online_updates: Vec<FeatureUpdate>,
    pub offline_updates: Vec<FeatureUpdate>,
    pub checkpoints: Vec<EntityCheckpoint>,
}

/// Snapshot of entity states touched by a single `apply_batch_with_rollback` call,
/// allowing exact in-memory reversion if the subsequent Postgres commit fails.
pub struct EngineRollback {
    entries: Vec<(String, String, Option<EntityState>)>,
}

#[derive(Debug, Clone)]
struct CompiledFeature {
    name: String,
    aggregation: AggregationKind,
    field: String,
    window_ms: i64,
}

#[derive(Debug, Clone)]
struct EntityState {
    max_event_ts_ms: i64,
    tiles: BTreeMap<i64, TileBucket>,
}

struct FeatureViewState {
    config: FeatureViewConfig,
    tile_size_ms: i64,
    max_window_ms: i64,
    features: Vec<CompiledFeature>,
    entities: HashMap<String, EntityState>,
}

impl FeatureViewState {
    fn new(config: FeatureViewConfig) -> FsResult<Self> {
        let tile_size_ms = config.tile_size_ms()?;
        let max_window_ms = config.max_window_ms()?;
        let mut features = Vec::with_capacity(config.features.len());
        for spec in &config.features {
            features.push(CompiledFeature {
                name: spec.name.clone(),
                aggregation: spec.aggregation,
                field: spec.field.clone(),
                window_ms: parse_duration_ms(&spec.window)?,
            });
        }
        Ok(Self {
            config,
            tile_size_ms,
            max_window_ms,
            features,
            entities: HashMap::new(),
        })
    }

    fn tile_start(ts_ms: i64, tile_size_ms: i64) -> i64 {
        ts_ms.div_euclid(tile_size_ms) * tile_size_ms
    }

    fn evict_expired(
        tiles: &mut BTreeMap<i64, TileBucket>,
        max_tile: i64,
        max_window_ms: i64,
        tile_size_ms: i64,
    ) {
        let min_tile = max_tile - (max_window_ms - tile_size_ms);
        tiles.retain(|&tile_start, _| tile_start >= min_tile);
    }

    fn compute_features(
        features: &[CompiledFeature],
        tile_size_ms: i64,
        state: &EntityState,
    ) -> BTreeMap<String, Option<f64>> {
        let as_of_tile = Self::tile_start(state.max_event_ts_ms, tile_size_ms);
        let mut out = BTreeMap::new();

        for feat in features {
            let min_tile = as_of_tile - (feat.window_ms - tile_size_ms);
            let mut total_count = 0u64;
            let mut total_sum = 0.0f64;

            for (_tile_ts, bucket) in state.tiles.range(min_tile..=as_of_tile) {
                if let Some(agg) = bucket.stats.get(&feat.field) {
                    total_count += agg.count;
                    total_sum += agg.sum;
                }
            }

            let value = match feat.aggregation {
                AggregationKind::Count => Some(total_count as f64),
                AggregationKind::Sum => Some(total_sum),
                AggregationKind::Avg => {
                    if total_count == 0 {
                        None
                    } else {
                        Some(total_sum / total_count as f64)
                    }
                }
            };
            out.insert(feat.name.clone(), value);
        }

        out
    }

    fn apply_event(&mut self, event: &IngestEvent) -> FsResult<Option<FeatureUpdate>> {
        if event.entity_key.trim().is_empty() {
            return Err(FsError::Validation(
                "event entity_key must not be empty".into(),
            ));
        }

        for feat in &self.features {
            if let Some(&val) = event.values.get(&feat.field)
                && !val.is_finite()
            {
                return Err(FsError::Validation(format!(
                    "event value for field '{}' must be finite",
                    feat.field
                )));
            }
        }

        let tile_size_ms = self.tile_size_ms;
        let max_window_ms = self.max_window_ms;
        let event_tile = Self::tile_start(event.timestamp, tile_size_ms);
        let state = self
            .entities
            .entry(event.entity_key.clone())
            .or_insert_with(|| EntityState {
                max_event_ts_ms: event.timestamp,
                tiles: BTreeMap::new(),
            });

        if event.timestamp > state.max_event_ts_ms {
            state.max_event_ts_ms = event.timestamp;
        }

        let max_tile = Self::tile_start(state.max_event_ts_ms, tile_size_ms);
        let min_kept_tile = max_tile - (max_window_ms - tile_size_ms);

        // Drop events that already fall outside the rolling window horizon.
        if event_tile < min_kept_tile {
            Self::evict_expired(&mut state.tiles, max_tile, max_window_ms, tile_size_ms);
            return Ok(None);
        }

        let bucket = state.tiles.entry(event_tile).or_default();
        for (field, &value) in &event.values {
            if value.is_finite() {
                let agg = bucket.stats.entry(field.clone()).or_default();
                agg.count += 1;
                agg.sum += value;
            }
        }

        Self::evict_expired(&mut state.tiles, max_tile, max_window_ms, tile_size_ms);

        let features = Self::compute_features(&self.features, tile_size_ms, state);
        Ok(Some(FeatureUpdate {
            feature_view: self.config.name.clone(),
            entity_name: self.config.entity.clone(),
            entity_key: event.entity_key.clone(),
            event_ts_ms: state.max_event_ts_ms,
            features,
        }))
    }

    fn checkpoint(&self, entity_key: &str) -> Option<EntityCheckpoint> {
        let state = self.entities.get(entity_key)?;
        Some(EntityCheckpoint {
            feature_view: self.config.name.clone(),
            entity_key: entity_key.to_string(),
            max_event_ts_ms: state.max_event_ts_ms,
            tiles: state.tiles.clone(),
        })
    }

    fn restore_checkpoint(&mut self, checkpoint: EntityCheckpoint) {
        let mut tiles = checkpoint.tiles;
        let max_tile = Self::tile_start(checkpoint.max_event_ts_ms, self.tile_size_ms);
        Self::evict_expired(&mut tiles, max_tile, self.max_window_ms, self.tile_size_ms);
        self.entities.insert(
            checkpoint.entity_key,
            EntityState {
                max_event_ts_ms: checkpoint.max_event_ts_ms,
                tiles,
            },
        );
    }
}

pub struct StreamingEngine {
    default_view: Option<String>,
    views: HashMap<String, FeatureViewState>,
}

impl StreamingEngine {
    pub fn new(config: &FeatureConfig) -> FsResult<Self> {
        let default_view = if config.feature_views.len() == 1 {
            Some(config.feature_views[0].name.clone())
        } else {
            None
        };

        let mut views = HashMap::with_capacity(config.feature_views.len());
        for view in &config.feature_views {
            views.insert(view.name.clone(), FeatureViewState::new(view.clone())?);
        }

        Ok(Self {
            default_view,
            views,
        })
    }

    fn resolve_view_name<'a>(&'a self, requested: Option<&'a str>) -> FsResult<&'a str> {
        match requested {
            Some(name) if self.views.contains_key(name) => Ok(name),
            Some(name) => Err(FsError::NotFound(format!("unknown feature_view '{name}'"))),
            None => self.default_view.as_deref().ok_or_else(|| {
                FsError::Validation(
                    "feature_view must be specified when multiple feature views are configured"
                        .into(),
                )
            }),
        }
    }

    pub fn apply_batch(&mut self, events: &[IngestEvent]) -> FsResult<EngineBatchResult> {
        let (result, _rollback) = self.apply_batch_with_rollback(events)?;
        Ok(result)
    }

    pub fn apply_batch_with_rollback(
        &mut self,
        events: &[IngestEvent],
    ) -> FsResult<(EngineBatchResult, EngineRollback)> {
        let mut order: Vec<usize> = (0..events.len()).collect();
        order.sort_by_key(|&i| events[i].timestamp);

        let mut result = EngineBatchResult::default();
        let mut latest_by_entity: HashMap<(String, String), FeatureUpdate> = HashMap::new();
        let mut saved_states: HashMap<(String, String), Option<EntityState>> = HashMap::new();

        for idx in order {
            let event = &events[idx];
            let view_name = self
                .resolve_view_name(event.feature_view.as_deref())?
                .to_string();
            let view = self
                .views
                .get_mut(&view_name)
                .ok_or_else(|| FsError::NotFound(format!("unknown feature_view '{view_name}'")))?;

            // Capture original entity state once per (view, entity_key) before mutating.
            let key = (view_name.clone(), event.entity_key.clone());
            saved_states
                .entry(key)
                .or_insert_with(|| view.entities.get(&event.entity_key).cloned());

            match view.apply_event(event) {
                Ok(Some(update)) => {
                    result.accepted += 1;
                    result.offline_updates.push(update.clone());
                    latest_by_entity.insert((view_name, event.entity_key.clone()), update);
                }
                Ok(None) => {
                    result.dropped_late += 1;
                }
                Err(err) => {
                    // Revert any earlier events in this batch before returning the error.
                    let rollback = EngineRollback {
                        entries: saved_states
                            .into_iter()
                            .map(|((v, k), s)| (v, k, s))
                            .collect(),
                    };
                    self.rollback(rollback);
                    return Err(err);
                }
            }
        }

        for ((view_name, entity_key), update) in latest_by_entity {
            if let Some(view) = self.views.get(&view_name)
                && let Some(cp) = view.checkpoint(&entity_key)
            {
                result.checkpoints.push(cp);
            }
            result.online_updates.push(update);
        }

        let rollback = EngineRollback {
            entries: saved_states
                .into_iter()
                .map(|((v, k), s)| (v, k, s))
                .collect(),
        };
        Ok((result, rollback))
    }

    pub fn rollback(&mut self, rollback: EngineRollback) {
        for (view_name, entity_key, prev_state) in rollback.entries {
            if let Some(view) = self.views.get_mut(&view_name) {
                match prev_state {
                    Some(state) => {
                        view.entities.insert(entity_key, state);
                    }
                    None => {
                        view.entities.remove(&entity_key);
                    }
                }
            }
        }
    }

    pub fn restore_checkpoints(&mut self, checkpoints: Vec<EntityCheckpoint>) -> FsResult<()> {
        for cp in checkpoints {
            if let Some(view) = self.views.get_mut(&cp.feature_view) {
                view.restore_checkpoint(cp);
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use isogi_core::FeatureConfig;

    fn sample_config() -> FeatureConfig {
        FeatureConfig::from_yaml_str(
            r#"
project: test
entities:
  - name: user_id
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
      - name: txn_avg_1h
        aggregation: avg
        field: amount
        window: 1h
"#,
        )
        .unwrap()
    }

    fn event(entity_key: &str, ts_min: i64, amount: f64) -> IngestEvent {
        let mut values = BTreeMap::new();
        values.insert("amount".to_string(), amount);
        IngestEvent {
            feature_view: Some("user_transactions_1h".to_string()),
            entity_key: entity_key.to_string(),
            timestamp: 1_700_000_000_000 + ts_min * 60_000,
            values,
        }
    }

    #[test]
    fn computes_sum_count_avg_and_evicts_old_tiles() {
        let mut engine = StreamingEngine::new(&sample_config()).unwrap();

        let batch = vec![
            event("u1", 0, 10.0),
            event("u1", 10, 20.0),
            event("u1", 59, 30.0),
        ];
        let res = engine.apply_batch(&batch).unwrap();
        assert_eq!(res.accepted, 3);
        assert_eq!(res.dropped_late, 0);
        assert_eq!(res.online_updates.len(), 1);
        let u = &res.online_updates[0];
        assert_eq!(u.features["txn_count_1h"], Some(3.0));
        assert_eq!(u.features["txn_sum_1h"], Some(60.0));
        assert_eq!(u.features["txn_avg_1h"], Some(20.0));

        // Minute 60 evicts minute 0 tile (60 one-minute tiles are [1..=60]).
        let res2 = engine.apply_batch(&[event("u1", 60, 40.0)]).unwrap();
        let u2 = &res2.online_updates[0];
        assert_eq!(u2.features["txn_count_1h"], Some(3.0));
        assert_eq!(u2.features["txn_sum_1h"], Some(90.0));
        assert_eq!(u2.features["txn_avg_1h"], Some(30.0));
    }

    #[test]
    fn handles_in_window_late_event_and_drops_expired_event() {
        let mut engine = StreamingEngine::new(&sample_config()).unwrap();
        engine.apply_batch(&[event("u1", 100, 50.0)]).unwrap();

        // Within window (100 - 30 = 70 >= 41)
        let res = engine.apply_batch(&[event("u1", 70, 25.0)]).unwrap();
        assert_eq!(res.accepted, 1);
        assert_eq!(res.dropped_late, 0);
        assert_eq!(res.online_updates[0].features["txn_sum_1h"], Some(75.0));

        // Outside window (100 - 70 = 30 < 41)
        let res_old = engine.apply_batch(&[event("u1", 30, 999.0)]).unwrap();
        assert_eq!(res_old.accepted, 0);
        assert_eq!(res_old.dropped_late, 1);
    }

    #[test]
    fn restores_window_state_from_checkpoint() {
        let cfg = sample_config();
        let mut engine1 = StreamingEngine::new(&cfg).unwrap();
        let res1 = engine1
            .apply_batch(&[event("u1", 10, 15.0), event("u1", 20, 25.0)])
            .unwrap();

        let mut engine2 = StreamingEngine::new(&cfg).unwrap();
        engine2.restore_checkpoints(res1.checkpoints).unwrap();

        let res2 = engine2.apply_batch(&[event("u1", 30, 10.0)]).unwrap();
        assert_eq!(res2.online_updates[0].features["txn_count_1h"], Some(3.0));
        assert_eq!(res2.online_updates[0].features["txn_sum_1h"], Some(50.0));
    }

    #[test]
    fn rollback_reverts_existing_and_new_entities() {
        let mut engine = StreamingEngine::new(&sample_config()).unwrap();
        engine.apply_batch(&[event("u1", 10, 20.0)]).unwrap();

        let (_res, rb) = engine
            .apply_batch_with_rollback(&[event("u1", 15, 30.0), event("u2", 15, 99.0)])
            .unwrap();
        engine.rollback(rb);

        // Retry after simulated Postgres commit failure must not double-count u1 or retain u2.
        let retry = engine.apply_batch(&[event("u1", 15, 30.0)]).unwrap();
        assert_eq!(retry.online_updates[0].features["txn_count_1h"], Some(2.0));
        assert_eq!(retry.online_updates[0].features["txn_sum_1h"], Some(50.0));
        assert!(
            !engine.views["user_transactions_1h"]
                .entities
                .contains_key("u2")
        );
    }
}
