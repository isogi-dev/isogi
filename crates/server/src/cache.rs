use std::collections::{BTreeMap, HashMap};
use std::hash::{BuildHasher, Hash, Hasher, RandomState};
use std::sync::RwLock;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

use isogi_core::{FeatureUpdate, OnlineFeatureRow};

const NUM_SHARDS: usize = 64;

#[derive(Clone)]
struct CachedEntry {
    event_ts_ms: i64,
    features: BTreeMap<String, Option<f64>>,
}

#[derive(Default)]
struct Shard {
    count: usize,
    views: HashMap<String, HashMap<String, CachedEntry>>,
}

#[derive(Debug, Clone)]
pub struct CacheStats {
    pub enabled: bool,
    pub entries: usize,
    pub max_entries: usize,
    pub hits: u64,
    pub misses: u64,
    pub evictions: u64,
}

/// Sharded, bounded, in-memory read-through / write-through cache for online feature vectors.
///
/// Uses `feature_view -> entity_key -> CachedEntry` maps per shard for zero-allocation O(1) reads
/// under a shared `RwLock::read()` (no LRU write-lock contention on the hot path), and rejects
/// stale overwrites by comparing `event_ts_ms`.
pub struct OnlineCache {
    shards: Vec<RwLock<Shard>>,
    hasher: RandomState,
    max_entries: usize,
    per_shard_cap: usize,
    entries: AtomicUsize,
    hits: AtomicU64,
    misses: AtomicU64,
    evictions: AtomicU64,
}

impl OnlineCache {
    pub fn new(max_entries: usize) -> Self {
        let max_entries = max_entries.max(1);
        let per_shard_cap = max_entries.div_ceil(NUM_SHARDS).max(1);
        let mut shards = Vec::with_capacity(NUM_SHARDS);
        for _ in 0..NUM_SHARDS {
            shards.push(RwLock::new(Shard::default()));
        }
        Self {
            shards,
            hasher: RandomState::new(),
            max_entries,
            per_shard_cap,
            entries: AtomicUsize::new(0),
            hits: AtomicU64::new(0),
            misses: AtomicU64::new(0),
            evictions: AtomicU64::new(0),
        }
    }

    fn shard_index(&self, feature_view: &str, entity_key: &str) -> usize {
        let mut h = self.hasher.build_hasher();
        feature_view.hash(&mut h);
        entity_key.hash(&mut h);
        (h.finish() as usize) % NUM_SHARDS
    }

    /// Returns a cached row for `(feature_view, entity_key)` projected to `requested_features`.
    pub fn get(
        &self,
        feature_view: &str,
        entity_key: &str,
        requested_features: &[String],
    ) -> Option<OnlineFeatureRow> {
        let idx = self.shard_index(feature_view, entity_key);
        let shard = self.shards[idx].read().ok()?;
        let found = shard
            .views
            .get(feature_view)
            .and_then(|entities| entities.get(entity_key))
            .map(|entry| {
                let features = if entry.features.len() == requested_features.len()
                    && requested_features
                        .iter()
                        .all(|name| entry.features.contains_key(name))
                {
                    entry.features.clone()
                } else {
                    let mut out = BTreeMap::new();
                    for name in requested_features {
                        out.insert(name.clone(), entry.features.get(name).copied().flatten());
                    }
                    out
                };
                OnlineFeatureRow {
                    entity_key: entity_key.to_string(),
                    event_ts_ms: Some(entry.event_ts_ms),
                    features,
                    stale: None,
                    age_ms: None,
                }
            });

        if found.is_some() {
            self.hits.fetch_add(1, Ordering::Relaxed);
        } else {
            self.misses.fetch_add(1, Ordering::Relaxed);
        }
        found
    }

    /// Inserts or updates a full feature vector only if `event_ts_ms >= existing.event_ts_ms`.
    pub fn put_if_newer(
        &self,
        feature_view: &str,
        entity_key: &str,
        event_ts_ms: i64,
        features: BTreeMap<String, Option<f64>>,
    ) {
        let idx = self.shard_index(feature_view, entity_key);
        let Ok(mut shard) = self.shards[idx].write() else {
            return;
        };

        if let Some(existing) = shard
            .views
            .get_mut(feature_view)
            .and_then(|entities| entities.get_mut(entity_key))
        {
            if event_ts_ms >= existing.event_ts_ms {
                existing.event_ts_ms = event_ts_ms;
                existing.features = features;
            }
            return;
        }

        if shard.count >= self.per_shard_cap {
            let evict_target = shard.views.iter().find_map(|(fv, entities)| {
                entities.keys().next().map(|ek| (fv.clone(), ek.clone()))
            });
            if let Some((fv, ek)) = evict_target
                && let Some(entities) = shard.views.get_mut(&fv)
            {
                entities.remove(&ek);
                if entities.is_empty() {
                    shard.views.remove(&fv);
                }
                shard.count -= 1;
                self.entries.fetch_sub(1, Ordering::Relaxed);
                self.evictions.fetch_add(1, Ordering::Relaxed);
            }
        }

        let entities = shard.views.entry(feature_view.to_string()).or_default();
        entities.insert(
            entity_key.to_string(),
            CachedEntry {
                event_ts_ms,
                features,
            },
        );
        shard.count += 1;
        self.entries.fetch_add(1, Ordering::Relaxed);
    }

    /// Write-through helper called only after Postgres commit succeeds.
    pub fn apply_updates(&self, updates: &[FeatureUpdate]) {
        for u in updates {
            self.put_if_newer(
                &u.feature_view,
                &u.entity_key,
                u.event_ts_ms,
                u.features.clone(),
            );
        }
    }

    pub fn stats(&self) -> CacheStats {
        CacheStats {
            enabled: true,
            entries: self.entries.load(Ordering::Relaxed),
            max_entries: self.max_entries,
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn feats(count: f64, sum: f64) -> BTreeMap<String, Option<f64>> {
        let mut m = BTreeMap::new();
        m.insert("txn_count_1h".to_string(), Some(count));
        m.insert("txn_sum_1h".to_string(), Some(sum));
        m
    }

    #[test]
    fn put_get_and_rejects_stale_overwrite() {
        let cache = OnlineCache::new(128);
        let req = vec!["txn_count_1h".to_string(), "txn_sum_1h".to_string()];

        assert!(cache.get("v1", "u1", &req).is_none());
        cache.put_if_newer("v1", "u1", 2_000, feats(2.0, 40.0));

        // Older timestamp must not overwrite newer entry.
        cache.put_if_newer("v1", "u1", 1_000, feats(1.0, 10.0));
        let row = cache.get("v1", "u1", &req).unwrap();
        assert_eq!(row.event_ts_ms, Some(2_000));
        assert_eq!(row.features["txn_count_1h"], Some(2.0));
        assert_eq!(row.features["txn_sum_1h"], Some(40.0));

        // Subset projection works without altering cached entry.
        let sub = cache.get("v1", "u1", &["txn_sum_1h".to_string()]).unwrap();
        assert_eq!(sub.features.len(), 1);
        assert_eq!(sub.features["txn_sum_1h"], Some(40.0));

        let stats = cache.stats();
        assert_eq!(stats.hits, 2);
        assert_eq!(stats.misses, 1);
        assert_eq!(stats.entries, 1);
    }

    #[test]
    fn evicts_when_shard_capacity_is_reached() {
        let cache = OnlineCache::new(NUM_SHARDS);
        for i in 0..256 {
            cache.put_if_newer("v1", &format!("u{i}"), 1_000, feats(1.0, 1.0));
        }
        let stats = cache.stats();
        assert!(stats.evictions > 0);
        assert!(stats.entries <= NUM_SHARDS);
    }
}
