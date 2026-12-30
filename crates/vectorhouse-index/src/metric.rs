//! Distance metrics and vector validation helpers.

use serde::{Deserialize, Serialize};

use crate::error::IndexError;

/// Distance / similarity metric used by an index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DistanceMetric {
    /// Cosine similarity (`[-1.0, 1.0]`, higher is closer).
    #[default]
    Cosine,
    /// Inner product (higher is closer).
    DotProduct,
    /// Euclidean (L2) distance mapped to similarity `1 / (1 + d)` (`(0.0, 1.0]`, higher is closer).
    L2,
}

/// Validates that a vector is non-empty, contains only finite values, and optionally matches an expected dimension.
pub fn validate_vector(vec: &[f32], expected_dim: Option<usize>) -> Result<(), IndexError> {
    if vec.is_empty() {
        return Err(IndexError::InvalidVector("vector cannot be empty".into()));
    }
    if vec.iter().any(|v| !v.is_finite()) {
        return Err(IndexError::InvalidVector(
            "vector contains NaN or infinite values".into(),
        ));
    }
    if let Some(expected) = expected_dim {
        if vec.len() != expected {
            return Err(IndexError::DimensionMismatch {
                expected,
                actual: vec.len(),
            });
        }
    }
    Ok(())
}

/// Computes higher-is-better similarity score between two equal-length vectors.
pub fn similarity_score(metric: DistanceMetric, a: &[f32], b: &[f32]) -> f32 {
    match metric {
        DistanceMetric::Cosine => {
            let (mut dot, mut na, mut nb) = (0.0_f64, 0.0_f64, 0.0_f64);
            for (x, y) in a.iter().zip(b.iter()) {
                let xf = f64::from(*x);
                let yf = f64::from(*y);
                dot += xf * yf;
                na += xf * xf;
                nb += yf * yf;
            }
            let denom = na.sqrt() * nb.sqrt();
            if denom == 0.0 {
                0.0
            } else {
                (dot / denom) as f32
            }
        }
        DistanceMetric::DotProduct => {
            let mut dot = 0.0_f64;
            for (x, y) in a.iter().zip(b.iter()) {
                dot += f64::from(*x) * f64::from(*y);
            }
            dot as f32
        }
        DistanceMetric::L2 => {
            let mut sum = 0.0_f64;
            for (x, y) in a.iter().zip(b.iter()) {
                let d = f64::from(*x) - f64::from(*y);
                sum += d * d;
            }
            (1.0 / (1.0 + sum.sqrt())) as f32
        }
    }
}

/// Computes lower-is-better distance for HNSW graph ordering.
pub fn distance(metric: DistanceMetric, a: &[f32], b: &[f32]) -> f32 {
    match metric {
        DistanceMetric::Cosine => 1.0 - similarity_score(metric, a, b),
        DistanceMetric::DotProduct => -similarity_score(metric, a, b),
        DistanceMetric::L2 => {
            let mut sum = 0.0_f64;
            for (x, y) in a.iter().zip(b.iter()) {
                let d = f64::from(*x) - f64::from(*y);
                sum += d * d;
            }
            sum.sqrt() as f32
        }
    }
}

/// L2-normalizes a vector in place; leaves a zero vector unchanged.
pub fn normalize_l2(vec: &mut [f32]) {
    let norm = vec
        .iter()
        .map(|v| f64::from(*v) * f64::from(*v))
        .sum::<f64>()
        .sqrt();
    if norm > 0.0 {
        for v in vec.iter_mut() {
            *v = (f64::from(*v) / norm) as f32;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cosine_identical_and_orthogonal() {
        let a = [1.0_f32, 0.0, 0.0];
        let b = [0.0_f32, 1.0, 0.0];
        assert!((similarity_score(DistanceMetric::Cosine, &a, &a) - 1.0).abs() < 1e-6);
        assert!(similarity_score(DistanceMetric::Cosine, &a, &b).abs() < 1e-6);
        assert!(distance(DistanceMetric::Cosine, &a, &a).abs() < 1e-6);
    }

    #[test]
    fn l2_and_dot_scores() {
        let a = [1.0_f32, 2.0];
        let b = [1.0_f32, 2.0];
        assert!((similarity_score(DistanceMetric::L2, &a, &b) - 1.0).abs() < 1e-6);
        assert!((similarity_score(DistanceMetric::DotProduct, &a, &b) - 5.0).abs() < 1e-6);
    }

    #[test]
    fn rejects_invalid_vectors() {
        assert!(validate_vector(&[], None).is_err());
        assert!(validate_vector(&[f32::NAN, 1.0], None).is_err());
        assert!(validate_vector(&[f32::INFINITY, 1.0], None).is_err());
        assert!(matches!(
            validate_vector(&[1.0, 2.0], Some(3)),
            Err(IndexError::DimensionMismatch {
                expected: 3,
                actual: 2
            })
        ));
    }
}
