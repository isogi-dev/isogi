use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

/// Precision `p = 8` -> `m = 256` registers (~6.5% standard error).
const P: u32 = 8;
const M: usize = 1 << P;
/// Bias-correction constant for m = 256 from Flajolet et al.
const ALPHA_M: f64 = 0.7213 / (1.0 + 1.079 / (M as f64));

/// Compact, checkpoint-friendly sparse HyperLogLog sketch.
///
/// Only non-zero registers are stored in `registers`, so per-entity 1-minute tiles with
/// a handful of distinct merchants/devices serialize to just a few dozen bytes in Postgres.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct HllSketch {
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub registers: BTreeMap<u8, u8>,
}

impl HllSketch {
    pub fn insert_str(&mut self, value: &str) {
        self.insert_bytes(value.as_bytes());
    }

    pub fn insert_bytes(&mut self, bytes: &[u8]) {
        let hash = stable_hash64(bytes);
        let idx = (hash >> (64 - P)) as u8;
        let rem = (hash << P) | (1u64 << (P - 1));
        let rank = (rem.leading_zeros() + 1) as u8;
        self.registers
            .entry(idx)
            .and_modify(|cur| *cur = (*cur).max(rank))
            .or_insert(rank);
    }

    pub fn merge_from(&mut self, other: &HllSketch) {
        for (&idx, &rank) in &other.registers {
            self.registers
                .entry(idx)
                .and_modify(|cur| *cur = (*cur).max(rank))
                .or_insert(rank);
        }
    }

    pub fn is_empty(&self) -> bool {
        self.registers.is_empty()
    }

    pub fn estimate(&self) -> f64 {
        if self.registers.is_empty() {
            return 0.0;
        }
        let m_f = M as f64;
        let zero_count = (M - self.registers.len()) as f64;
        let mut harmonic_sum = zero_count; // 2^0 == 1.0 for each zero register
        for &rank in self.registers.values() {
            harmonic_sum += 2.0_f64.powi(-(rank as i32));
        }
        let raw = ALPHA_M * m_f * m_f / harmonic_sum;

        if raw <= 2.5 * m_f && zero_count > 0.0 {
            // Linear counting for small cardinalities.
            m_f * (m_f / zero_count).ln()
        } else {
            raw
        }
    }
}

/// Deterministic 64-bit hash (FNV-1a followed by SplitMix64 finalizer).
/// Stable across Rust versions, processes, and restarts for checkpoint durability.
fn stable_hash64(bytes: &[u8]) -> u64 {
    let mut h: u64 = 0xcbf29ce484222325;
    for &b in bytes {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    // SplitMix64 avalanche finalizer for uniform leading-bit distribution.
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58476d1ce4e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d049bb133111eb);
    h ^= h >> 31;
    h
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hll_estimates_small_and_medium_cardinalities_and_merges() {
        let mut empty = HllSketch::default();
        assert_eq!(empty.estimate(), 0.0);
        empty.insert_str("m1");
        empty.insert_str("m1");
        assert!((empty.estimate() - 1.0).abs() < 0.2);

        let mut a = HllSketch::default();
        let mut b = HllSketch::default();
        for i in 0..60 {
            a.insert_str(&format!("merchant_{i}"));
        }
        for i in 30..100 {
            b.insert_str(&format!("merchant_{i}"));
        }
        a.merge_from(&b);
        let est = a.estimate();
        // True union cardinality is 100; p=8 (~6.5% std err) should be comfortably within 25%.
        assert!(
            (75.0..=125.0).contains(&est),
            "unexpected HLL estimate for 100 distinct items: {est}"
        );
    }
}
