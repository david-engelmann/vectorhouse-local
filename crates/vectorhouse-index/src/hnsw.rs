//! Deterministic pure-Rust HNSW graph index for fast approximate nearest neighbor search.

use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet};

use serde::{Deserialize, Serialize};

use crate::metric::{distance, similarity_score, DistanceMetric};

/// Tuning parameters for the HNSW graph.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
pub struct HnswConfig {
    /// Maximum bidirectional neighbors per node on upper layers (`m_max0 = 2 * m`).
    pub m: usize,
    /// Dynamic candidate list size during insertion.
    pub ef_construction: usize,
    /// Dynamic candidate list size during search.
    pub ef_search: usize,
    /// Deterministic seed used for level assignment.
    pub seed: u64,
}

impl Default for HnswConfig {
    fn default() -> Self {
        Self {
            m: 16,
            ef_construction: 100,
            ef_search: 64,
            seed: 0x5645_4354_4F52_484F,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct HnswNode {
    id: u64,
    vector: Vec<f32>,
    level: usize,
    neighbors: Vec<Vec<u64>>,
    deleted: bool,
}

#[derive(Debug, Clone, Copy)]
struct MinCandidate {
    dist: f32,
    id: u64,
}

impl PartialEq for MinCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id && self.dist.to_bits() == other.dist.to_bits()
    }
}
impl Eq for MinCandidate {}
impl PartialOrd for MinCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for MinCandidate {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .dist
            .total_cmp(&self.dist)
            .then_with(|| other.id.cmp(&self.id))
    }
}

#[derive(Debug, Clone, Copy)]
struct MaxCandidate {
    dist: f32,
    id: u64,
}

impl PartialEq for MaxCandidate {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id && self.dist.to_bits() == other.dist.to_bits()
    }
}
impl Eq for MaxCandidate {}
impl PartialOrd for MaxCandidate {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for MaxCandidate {
    fn cmp(&self, other: &Self) -> Ordering {
        self.dist
            .total_cmp(&other.dist)
            .then_with(|| self.id.cmp(&other.id))
    }
}

/// Deterministic Hierarchical Navigable Small World (HNSW) vector index.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HnswIndex {
    config: HnswConfig,
    metric: DistanceMetric,
    nodes: HashMap<u64, HnswNode>,
    entry_point: Option<u64>,
    max_level: usize,
    deleted_count: usize,
}

impl HnswIndex {
    /// Creates an empty HNSW index with the given distance metric and parameters.
    pub fn new(metric: DistanceMetric, config: HnswConfig) -> Self {
        Self {
            config: HnswConfig {
                m: config.m.max(2),
                ef_construction: config.ef_construction.max(4),
                ef_search: config.ef_search.max(4),
                seed: config.seed,
            },
            metric,
            nodes: HashMap::new(),
            entry_point: None,
            max_level: 0,
            deleted_count: 0,
        }
    }

    /// Number of active (non-deleted) nodes in the graph.
    pub fn live_len(&self) -> usize {
        self.nodes.len().saturating_sub(self.deleted_count)
    }

    /// Number of soft-deleted tombstone nodes.
    pub fn deleted_len(&self) -> usize {
        self.deleted_count
    }

    /// Inserts a vector under a unique monotonic internal ID.
    pub fn insert(&mut self, id: u64, vector: Vec<f32>) {
        if let Some(prev) = self.nodes.get_mut(&id) {
            if !prev.deleted {
                prev.deleted = true;
                self.deleted_count += 1;
            }
        }
        let level = self.assign_level(id);
        let node = HnswNode {
            id,
            vector,
            level,
            neighbors: vec![Vec::new(); level + 1],
            deleted: false,
        };
        let Some(mut current) = self.entry_point else {
            self.max_level = level;
            self.entry_point = Some(id);
            self.nodes.insert(id, node);
            return;
        };

        let query = node.vector.clone();
        let mut cur_dist = self.dist_to_node(current, &query);
        let top = self.max_level;

        // Phase 1: greedy descent from top layer down to `level + 1`.
        for lc in (level + 1..=top).rev() {
            let (next_id, next_dist) = self.greedy_closest(current, cur_dist, &query, lc);
            current = next_id;
            cur_dist = next_dist;
        }

        // Insert node before linking bidirectional edges.
        self.nodes.insert(id, node);

        // Phase 2: link neighbors from `min(level, top)` down to layer 0.
        let link_top = level.min(top);
        for lc in (0..=link_top).rev() {
            let candidates = self.search_layer(current, &query, self.config.ef_construction, lc);
            let m_max = if lc == 0 {
                self.config.m * 2
            } else {
                self.config.m
            };
            let selected: Vec<u64> = candidates
                .iter()
                .filter(|c| c.id != id)
                .take(m_max)
                .map(|c| c.id)
                .collect();

            if let Some(new_node) = self.nodes.get_mut(&id) {
                if let Some(slot) = new_node.neighbors.get_mut(lc) {
                    *slot = selected.clone();
                }
            }

            for nb_id in selected {
                let nb_vec = match self.nodes.get(&nb_id) {
                    Some(n) => n.vector.clone(),
                    None => continue,
                };
                let mut updated = match self.nodes.get(&nb_id) {
                    Some(n) => n.neighbors.get(lc).cloned().unwrap_or_default(),
                    None => continue,
                };
                if !updated.contains(&id) {
                    updated.push(id);
                }
                if updated.len() > m_max {
                    let mut scored: Vec<(f32, u64)> = updated
                        .into_iter()
                        .filter_map(|cand| {
                            self.nodes
                                .get(&cand)
                                .map(|n| (distance(self.metric, &nb_vec, &n.vector), cand))
                        })
                        .collect();
                    scored.sort_by(|a, b| a.0.total_cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
                    scored.truncate(m_max);
                    updated = scored.into_iter().map(|(_, cid)| cid).collect();
                }
                if let Some(nb_node) = self.nodes.get_mut(&nb_id) {
                    if let Some(slot) = nb_node.neighbors.get_mut(lc) {
                        *slot = updated;
                    }
                }
            }

            if let Some(best) = candidates.first() {
                current = best.id;
            }
        }

        if level > self.max_level {
            self.max_level = level;
            self.entry_point = Some(id);
        }
    }

    /// Marks an internal ID as deleted; compacts automatically when tombstones exceed 50%.
    pub fn mark_deleted(&mut self, id: u64) -> bool {
        let changed = if let Some(node) = self.nodes.get_mut(&id) {
            if !node.deleted {
                node.deleted = true;
                self.deleted_count += 1;
                true
            } else {
                false
            }
        } else {
            false
        };
        if changed && self.nodes.len() > 64 && self.deleted_count * 2 > self.nodes.len() {
            self.compact();
        }
        changed
    }

    /// Rebuilds the graph containing only active nodes to reclaim tombstones.
    pub fn compact(&mut self) {
        let mut live: Vec<(u64, Vec<f32>)> = self
            .nodes
            .values()
            .filter(|n| !n.deleted)
            .map(|n| (n.id, n.vector.clone()))
            .collect();
        live.sort_by_key(|(id, _)| *id);

        let rebuilt_cfg = self.config;
        let metric = self.metric;
        *self = Self::new(metric, rebuilt_cfg);
        for (id, vec) in live {
            self.insert(id, vec);
        }
    }

    /// Searches for up to `k` active documents matching `predicate`, ranked by higher-is-better similarity.
    pub fn search<F>(&self, query: &[f32], k: usize, mut predicate: F) -> Vec<(u64, f32)>
    where
        F: FnMut(u64) -> bool,
    {
        if k == 0 {
            return Vec::new();
        }
        let Some(mut current) = self.entry_point else {
            return Vec::new();
        };

        let mut cur_dist = self.dist_to_node(current, query);
        for lc in (1..=self.max_level).rev() {
            let (next_id, next_dist) = self.greedy_closest(current, cur_dist, query, lc);
            current = next_id;
            cur_dist = next_dist;
        }

        let ef = self.config.ef_search.max(k * 2);
        let candidates = self.search_layer(current, query, ef, 0);
        let mut hits: Vec<(u64, f32)> = candidates
            .into_iter()
            .filter_map(|c| {
                let node = self.nodes.get(&c.id)?;
                if node.deleted || !predicate(c.id) {
                    return None;
                }
                Some((c.id, similarity_score(self.metric, query, &node.vector)))
            })
            .collect();
        hits.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));

        // If selective filters or tombstones reduced recall below `k`, fall back to exact filtered scan
        // so local RAG tests get deterministic, reliable results.
        if hits.len() < k {
            let mut exact: Vec<(u64, f32)> = self
                .nodes
                .values()
                .filter(|n| !n.deleted && predicate(n.id))
                .map(|n| (n.id, similarity_score(self.metric, query, &n.vector)))
                .collect();
            exact.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
            exact.truncate(k);
            return exact;
        }

        hits.truncate(k);
        hits
    }

    fn assign_level(&self, id: u64) -> usize {
        // SplitMix64 deterministic hash mapped into (0, 1].
        let mut z = id.wrapping_add(self.config.seed);
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^= z >> 31;
        let u = (((z >> 11) as f64) + 1.0) / (((1_u64 << 53) as f64) + 1.0);
        let ml = 1.0 / (self.config.m as f64).ln();
        (-u.ln() * ml).floor().clamp(0.0, 16.0) as usize
    }

    fn dist_to_node(&self, id: u64, query: &[f32]) -> f32 {
        self.nodes
            .get(&id)
            .map(|n| distance(self.metric, query, &n.vector))
            .unwrap_or(f32::INFINITY)
    }

    fn greedy_closest(
        &self,
        mut current: u64,
        mut cur_dist: f32,
        query: &[f32],
        lc: usize,
    ) -> (u64, f32) {
        loop {
            let mut improved = false;
            let neighbors = match self.nodes.get(&current) {
                Some(n) => n.neighbors.get(lc),
                None => break,
            };
            if let Some(nbs) = neighbors {
                for &nb in nbs {
                    let d = self.dist_to_node(nb, query);
                    if d < cur_dist || (d == cur_dist && nb < current) {
                        cur_dist = d;
                        current = nb;
                        improved = true;
                    }
                }
            }
            if !improved {
                break;
            }
        }
        (current, cur_dist)
    }

    fn search_layer(&self, entry: u64, query: &[f32], ef: usize, lc: usize) -> Vec<MaxCandidate> {
        let mut visited: HashSet<u64> = HashSet::new();
        let mut candidates: BinaryHeap<MinCandidate> = BinaryHeap::new();
        let mut results: BinaryHeap<MaxCandidate> = BinaryHeap::new();

        let entry_dist = self.dist_to_node(entry, query);
        visited.insert(entry);
        candidates.push(MinCandidate {
            dist: entry_dist,
            id: entry,
        });
        results.push(MaxCandidate {
            dist: entry_dist,
            id: entry,
        });

        while let Some(cur) = candidates.pop() {
            let furthest = results.peek().map(|c| c.dist).unwrap_or(f32::INFINITY);
            if cur.dist > furthest && results.len() >= ef {
                break;
            }
            let Some(node) = self.nodes.get(&cur.id) else {
                continue;
            };
            let Some(nbs) = node.neighbors.get(lc) else {
                continue;
            };
            for &nb in nbs {
                if !visited.insert(nb) {
                    continue;
                }
                let d = self.dist_to_node(nb, query);
                let furthest = results.peek().map(|c| c.dist).unwrap_or(f32::INFINITY);
                if d < furthest || results.len() < ef {
                    candidates.push(MinCandidate { dist: d, id: nb });
                    results.push(MaxCandidate { dist: d, id: nb });
                    if results.len() > ef {
                        results.pop();
                    }
                }
            }
        }

        let mut sorted = results.into_vec();
        sorted.sort_by(|a, b| a.dist.total_cmp(&b.dist).then_with(|| a.id.cmp(&b.id)));
        sorted
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn hnsw_recalls_nearest_neighbors_and_respects_deletes() {
        let mut idx = HnswIndex::new(DistanceMetric::Cosine, HnswConfig::default());
        for i in 0..80_u64 {
            let angle = (i as f32) * 0.05;
            idx.insert(i, vec![angle.cos(), angle.sin(), (i as f32) * 0.001]);
        }
        let target = 20_u64;
        let angle = (target as f32) * 0.05;
        let q = vec![angle.cos(), angle.sin(), (target as f32) * 0.001];

        let hits = idx.search(&q, 3, |_| true);
        assert_eq!(hits[0].0, target);

        idx.mark_deleted(target);
        let after_delete = idx.search(&q, 3, |_| true);
        assert_ne!(after_delete[0].0, target);
    }

    #[test]
    fn hnsw_handles_selective_filter() {
        let mut idx = HnswIndex::new(DistanceMetric::L2, HnswConfig::default());
        for i in 0..100_u64 {
            idx.insert(i, vec![i as f32, 0.0]);
        }
        let hits = idx.search(&[50.0, 0.0], 2, |id| id == 3 || id == 97);
        assert_eq!(hits.len(), 2);
        assert!(hits.iter().any(|(id, _)| *id == 3));
        assert!(hits.iter().any(|(id, _)| *id == 97));
    }
}
