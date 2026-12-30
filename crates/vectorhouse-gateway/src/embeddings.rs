//! Deterministic, unit-norm offline embedding generator using SHA-256 signed random projection.

use sha2::{Digest, Sha256};

/// Generates a deterministic L2-normalized embedding vector for `text`.
///
/// Combines weighted word unigrams, word bigrams, and character trigrams projected via SHA-256
/// signed feature hashing so lexically related texts naturally yield higher cosine similarity.
/// Completely offline, deterministic across platforms, and requires zero model weights.
pub fn embed_text(text: &str, model: &str, dim: usize) -> Vec<f32> {
    if dim == 0 {
        return Vec::new();
    }
    let mut vec = vec![0.0_f64; dim];
    let tokens = tokenize(text);

    for tok in &tokens {
        project_feature(&mut vec, model, "u", tok, 2.0);
        if tok.len() >= 3 {
            let chars: Vec<char> = tok.chars().collect();
            for win in chars.windows(3) {
                let tri: String = win.iter().collect();
                project_feature(&mut vec, model, "c3", &tri, 0.75);
            }
        }
    }
    for pair in tokens.windows(2) {
        let bigram = format!("{}_{}", pair[0], pair[1]);
        project_feature(&mut vec, model, "b", &bigram, 1.25);
    }

    // Fallback projection for punctuation-only or empty text so output remains non-zero and deterministic.
    if vec.iter().all(|v| *v == 0.0) {
        project_feature(&mut vec, model, "empty", text, 1.0);
    }

    let norm = vec.iter().map(|v| v * v).sum::<f64>().sqrt();
    if norm == 0.0 {
        let mut out = vec![0.0_f32; dim];
        out[0] = 1.0;
        return out;
    }
    vec.into_iter().map(|v| (v / norm) as f32).collect()
}

/// Estimates token count deterministically without an external tokenizer.
pub fn estimate_tokens(text: &str) -> usize {
    tokenize(text)
        .len()
        .max(usize::from(!text.trim().is_empty()))
}

fn project_feature(vec: &mut [f64], model: &str, kind: &str, feature: &str, weight: f64) {
    let dim = vec.len();
    // Spread each feature across two signed buckets to reduce collision variance.
    let mut hasher = Sha256::new();
    hasher.update(model.as_bytes());
    hasher.update(b"|");
    hasher.update(kind.as_bytes());
    hasher.update(b"|");
    hasher.update(feature.as_bytes());
    let digest = hasher.finalize();

    let h1 = u64::from_le_bytes([
        digest[0], digest[1], digest[2], digest[3], digest[4], digest[5], digest[6], digest[7],
    ]);
    let h2 = u64::from_le_bytes([
        digest[8], digest[9], digest[10], digest[11], digest[12], digest[13], digest[14],
        digest[15],
    ]);

    let idx1 = (h1 as usize) % dim;
    let sign1 = if (digest[16] & 1) == 0 { 1.0 } else { -1.0 };
    vec[idx1] += sign1 * weight;

    let idx2 = (h2 as usize) % dim;
    let sign2 = if (digest[17] & 1) == 0 { 1.0 } else { -1.0 };
    vec[idx2] += sign2 * (weight * 0.5);
}

fn tokenize(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut cur = String::new();
    for ch in text.chars() {
        if ch.is_alphanumeric() {
            for lc in ch.to_lowercase() {
                cur.push(lc);
            }
        } else if !cur.is_empty() {
            out.push(std::mem::take(&mut cur));
        }
    }
    if !cur.is_empty() {
        out.push(cur);
    }
    out
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn cosine(a: &[f32], b: &[f32]) -> f32 {
        a.iter().zip(b.iter()).map(|(x, y)| x * y).sum()
    }

    #[test]
    fn embeddings_are_deterministic_unit_norm_and_semantically_ordered() {
        let a1 = embed_text("delta lake vector search", "bge", 128);
        let a2 = embed_text("delta lake vector search", "bge", 128);
        let similar = embed_text("delta lake vector indexing", "bge", 128);
        let unrelated = embed_text("chocolate souffle baking oven", "bge", 128);

        assert_eq!(a1, a2);
        let norm: f32 = a1.iter().map(|x| x * x).sum::<f32>().sqrt();
        assert!((norm - 1.0).abs() < 1e-5);
        assert!(cosine(&a1, &similar) > cosine(&a1, &unrelated));
    }
}
