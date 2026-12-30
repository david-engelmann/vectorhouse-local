//! Per-endpoint token-bucket rate limiter.

use std::collections::HashMap;
use std::time::Instant;

use tokio::sync::Mutex;

struct Bucket {
    tokens: f64,
    last_refill: Instant,
}

/// Asynchronous per-endpoint token-bucket rate limiter.
pub struct RateLimiter {
    rps: f64,
    burst: f64,
    buckets: Mutex<HashMap<String, Bucket>>,
}

impl RateLimiter {
    /// Creates a rate limiter permitting `requests_per_second` steady rate with `burst` capacity.
    ///
    /// Setting `requests_per_second == 0` disables rate limiting.
    pub fn new(requests_per_second: u32, burst: u32) -> Self {
        let rps = f64::from(requests_per_second);
        let burst = f64::from(burst.max(requests_per_second).max(1));
        Self {
            rps,
            burst,
            buckets: Mutex::new(HashMap::new()),
        }
    }

    /// Consumes one token for `endpoint`, or returns suggested retry delay in seconds.
    pub async fn check(&self, endpoint: &str) -> Result<(), u64> {
        if self.rps <= 0.0 {
            return Ok(());
        }
        let mut guard = self.buckets.lock().await;
        let now = Instant::now();
        let bucket = guard.entry(endpoint.to_string()).or_insert(Bucket {
            tokens: self.burst,
            last_refill: now,
        });
        let elapsed = now.duration_since(bucket.last_refill).as_secs_f64();
        bucket.tokens = (bucket.tokens + elapsed * self.rps).min(self.burst);
        bucket.last_refill = now;

        if bucket.tokens >= 1.0 {
            bucket.tokens -= 1.0;
            Ok(())
        } else {
            let deficit = 1.0 - bucket.tokens;
            let wait = (deficit / self.rps).ceil().max(1.0) as u64;
            Err(wait)
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn enforces_burst_limit() {
        let limiter = RateLimiter::new(1, 2);
        assert!(limiter.check("ep-a").await.is_ok());
        assert!(limiter.check("ep-a").await.is_ok());
        assert!(limiter.check("ep-a").await.is_err());
        assert!(limiter.check("ep-b").await.is_ok());
    }
}
