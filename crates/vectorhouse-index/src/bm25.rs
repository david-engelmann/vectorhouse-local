//! Pure-Rust BM25 inverted index and Reciprocal Rank Fusion (RRF) scorer for hybrid search.

use std::collections::HashMap;

use serde::{Deserialize, Serialize};

const K1: f64 = 1.2;
const B: f64 = 0.75;

/// Lightweight BM25 inverted index storing per-document term frequencies.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Bm25Index {
    doc_lens: HashMap<u64, usize>,
    total_len: usize,
    postings: HashMap<String, HashMap<u64, u32>>,
}

impl Bm25Index {
    /// Creates an empty BM25 index.
    pub fn new() -> Self {
        Self::default()
    }

    /// Inserts or replaces the tokenized text for an internal document ID.
    pub fn insert(&mut self, doc_id: u64, text: &str) {
        self.remove(doc_id);
        let tokens = tokenize(text);
        if tokens.is_empty() {
            self.doc_lens.insert(doc_id, 0);
            return;
        }
        let len = tokens.len();
        self.doc_lens.insert(doc_id, len);
        self.total_len += len;

        let mut counts: HashMap<String, u32> = HashMap::new();
        for tok in tokens {
            *counts.entry(tok).or_insert(0) += 1;
        }
        for (term, freq) in counts {
            self.postings.entry(term).or_default().insert(doc_id, freq);
        }
    }

    /// Removes an internal document ID from the inverted index.
    pub fn remove(&mut self, doc_id: u64) {
        if let Some(old_len) = self.doc_lens.remove(&doc_id) {
            self.total_len = self.total_len.saturating_sub(old_len);
            self.postings.retain(|_, docs| {
                docs.remove(&doc_id);
                !docs.is_empty()
            });
        }
    }

    /// Searches matching documents ranked by BM25 score (higher is better).
    pub fn search<F>(&self, query: &str, limit: usize, mut predicate: F) -> Vec<(u64, f32)>
    where
        F: FnMut(u64) -> bool,
    {
        if limit == 0 || self.doc_lens.is_empty() {
            return Vec::new();
        }
        let terms = tokenize(query);
        if terms.is_empty() {
            return Vec::new();
        }
        let n = self.doc_lens.len() as f64;
        let avgdl = (self.total_len as f64 / n).max(1.0);

        let mut scores: HashMap<u64, f64> = HashMap::new();
        for term in terms {
            let Some(docs) = self.postings.get(&term) else {
                continue;
            };
            let df = docs.len() as f64;
            let idf = ((n - df + 0.5) / (df + 0.5) + 1.0).ln();
            for (&doc_id, &tf) in docs {
                if !predicate(doc_id) {
                    continue;
                }
                let dl = self.doc_lens.get(&doc_id).copied().unwrap_or(0) as f64;
                let tf_f = f64::from(tf);
                let num = tf_f * (K1 + 1.0);
                let den = tf_f + K1 * (1.0 - B + B * (dl / avgdl));
                *scores.entry(doc_id).or_insert(0.0) += idf * (num / den);
            }
        }

        let mut ranked: Vec<(u64, f32)> =
            scores.into_iter().map(|(id, s)| (id, s as f32)).collect();
        ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
        ranked.truncate(limit);
        ranked
    }
}

/// Tokenizes text into lowercase alphanumeric terms.
pub fn tokenize(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    for ch in text.chars() {
        if ch.is_alphanumeric() {
            for lower in ch.to_lowercase() {
                current.push(lower);
            }
        } else if !current.is_empty() {
            out.push(std::mem::take(&mut current));
        }
    }
    if !current.is_empty() {
        out.push(current);
    }
    out
}

/// Fuses vector similarity hits and BM25 lexical hits using Reciprocal Rank Fusion (`1 / (k + rank)`).
pub fn rrf_fuse(
    vector_hits: &[(u64, f32)],
    bm25_hits: &[(u64, f32)],
    k: f32,
    num_results: usize,
) -> Vec<(u64, f32)> {
    let mut fused: HashMap<u64, f32> = HashMap::new();
    for (rank, &(doc_id, _)) in vector_hits.iter().enumerate() {
        *fused.entry(doc_id).or_insert(0.0) += 1.0 / (k + (rank as f32) + 1.0);
    }
    for (rank, &(doc_id, _)) in bm25_hits.iter().enumerate() {
        *fused.entry(doc_id).or_insert(0.0) += 1.0 / (k + (rank as f32) + 1.0);
    }
    let mut ranked: Vec<(u64, f32)> = fused.into_iter().collect();
    ranked.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    ranked.truncate(num_results);
    ranked
}

/// Sparse vector representation compatible with Databricks `query_vector_sparse`.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SparseVector {
    /// Non-zero feature/term indices.
    pub indices: Vec<u32>,
    /// Corresponding feature weights.
    pub values: Vec<f32>,
}

impl SparseVector {
    /// Parses a sparse vector from either `{ "indices": [...], "values": [...] }` or a term-weight
    /// JSON object `{ "delta": 1.5, "acid": 1.0 }`.
    pub fn from_json(value: &serde_json::Value) -> Option<Self> {
        let obj = value.as_object()?;
        if let (Some(idx_arr), Some(val_arr)) = (
            obj.get("indices").and_then(serde_json::Value::as_array),
            obj.get("values").and_then(serde_json::Value::as_array),
        ) {
            if idx_arr.len() != val_arr.len() {
                return None;
            }
            let mut indices = Vec::with_capacity(idx_arr.len());
            let mut values = Vec::with_capacity(val_arr.len());
            for (i, v) in idx_arr.iter().zip(val_arr.iter()) {
                let idx = i.as_u64().and_then(|n| u32::try_from(n).ok())?;
                let val = v.as_f64()? as f32;
                if !val.is_finite() {
                    return None;
                }
                indices.push(idx);
                values.push(val);
            }
            return Some(Self { indices, values });
        }

        // Term-weight map fallback: hash term strings deterministically into u32 indices.
        let mut indices = Vec::with_capacity(obj.len());
        let mut values = Vec::with_capacity(obj.len());
        for (term, w) in obj {
            let weight = w.as_f64()? as f32;
            if !weight.is_finite() {
                return None;
            }
            indices.push(fnv1a_32(&term.to_lowercase()));
            values.push(weight);
        }
        Some(Self { indices, values })
    }

    /// Computes inner product between two sparse vectors.
    pub fn dot(&self, other: &Self) -> f32 {
        let map: HashMap<u32, f32> = self
            .indices
            .iter()
            .copied()
            .zip(self.values.iter().copied())
            .collect();
        other
            .indices
            .iter()
            .zip(other.values.iter())
            .filter_map(|(i, v)| map.get(i).map(|mv| mv * v))
            .sum()
    }

    /// Builds a deterministic sparse term-frequency vector from text tokens.
    pub fn from_text(text: &str) -> Self {
        let mut counts: HashMap<u32, f32> = HashMap::new();
        for tok in tokenize(text) {
            *counts.entry(fnv1a_32(&tok)).or_insert(0.0) += 1.0;
        }
        let mut pairs: Vec<(u32, f32)> = counts.into_iter().collect();
        pairs.sort_by_key(|(i, _)| *i);
        let (indices, values) = pairs.into_iter().unzip();
        Self { indices, values }
    }
}

fn fnv1a_32(s: &str) -> u32 {
    let mut hash: u32 = 0x811C_9DC5;
    for b in s.as_bytes() {
        hash ^= u32::from(*b);
        hash = hash.wrapping_mul(0x0100_0193);
    }
    hash
}

/// Deterministic offline cross-column reranker (`columns_to_rerank`).
///
/// Combines exact phrase match bonus, query-term coverage, and term frequency across the
/// requested columns, blended with the incoming candidate score (`0.65 * rerank + 0.35 * base`).
pub fn rerank_candidates(
    query_text: &str,
    columns: &[String],
    candidates: &[(u64, &serde_json::Map<String, serde_json::Value>, f32)],
    limit: usize,
) -> Vec<(u64, f32)> {
    if candidates.is_empty() || limit == 0 {
        return Vec::new();
    }
    let query_lower = query_text.trim().to_lowercase();
    let query_terms = tokenize(&query_lower);
    if query_terms.is_empty() {
        return candidates
            .iter()
            .take(limit)
            .map(|(id, _, s)| (*id, *s))
            .collect();
    }

    let max_base = candidates
        .iter()
        .map(|(_, _, s)| *s)
        .fold(0.0_f32, f32::max)
        .max(1e-6);

    let mut raw_rerank = Vec::with_capacity(candidates.len());
    for &(id, row, base) in candidates {
        let mut combined_text = String::new();
        for col in columns {
            if let Some(val) = row.get(col) {
                if let Some(s) = val.as_str() {
                    combined_text.push_str(s);
                    combined_text.push(' ');
                } else {
                    combined_text.push_str(&val.to_string());
                    combined_text.push(' ');
                }
            }
        }
        let lower = combined_text.to_lowercase();
        let doc_terms = tokenize(&lower);
        let mut matched = 0usize;
        let mut tf_bonus = 0.0_f32;
        for qt in &query_terms {
            let count = doc_terms.iter().filter(|dt| *dt == qt).count();
            if count > 0 {
                matched += 1;
                tf_bonus += (1.0 + count as f32).ln();
            }
        }
        let coverage = matched as f32 / query_terms.len() as f32;
        let phrase_bonus = if !query_lower.is_empty() && lower.contains(&query_lower) {
            1.5
        } else {
            0.0
        };
        let rr_score = coverage * 2.0 + tf_bonus * 0.4 + phrase_bonus;
        raw_rerank.push((id, rr_score, base));
    }

    let max_rr = raw_rerank
        .iter()
        .map(|(_, rr, _)| *rr)
        .fold(0.0_f32, f32::max)
        .max(1e-6);

    let mut blended: Vec<(u64, f32)> = raw_rerank
        .into_iter()
        .map(|(id, rr, base)| {
            let score = 0.65 * (rr / max_rr) + 0.35 * (base.max(0.0) / max_base);
            (id, score)
        })
        .collect();
    blended.sort_by(|a, b| b.1.total_cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    blended.truncate(limit);
    blended
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn bm25_ranks_relevant_docs_first() {
        let mut idx = Bm25Index::new();
        idx.insert(1, "delta lake acid transactions parquet");
        idx.insert(2, "rust hnsw vector search index");
        idx.insert(3, "delta sync vector search pipeline");

        let hits = idx.search("delta vector", 3, |_| true);
        assert_eq!(hits[0].0, 3);
        let filtered = idx.search("delta", 3, |id| id == 1);
        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered[0].0, 1);
    }

    #[test]
    fn rrf_rewards_overlap() {
        let vec_hits = vec![(1, 0.9), (2, 0.8), (3, 0.7)];
        let lex_hits = vec![(2, 5.0), (4, 4.0)];
        let fused = rrf_fuse(&vec_hits, &lex_hits, 60.0, 3);
        assert_eq!(fused[0].0, 2);
    }
}
