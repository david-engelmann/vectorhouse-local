//! Runtime fault injection controller for testing retries, rate limits, latency, and outages.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::sync::RwLock;

use crate::error::ApiError;

/// Configurable fault injection mode applied to data/control API handlers.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "mode", rename_all = "snake_case")]
pub enum FaultMode {
    /// Normal healthy behavior (no fault injected).
    #[default]
    None,
    /// Inject a fixed artificial delay before handling each request.
    Latency {
        /// Delay duration in milliseconds.
        ms: u64,
    },
    /// Return HTTP `429 REQUEST_LIMIT_EXCEEDED`.
    RateLimit {
        /// Suggested `Retry-After` delay in seconds.
        #[serde(default = "default_retry_after")]
        retry_after_secs: u64,
    },
    /// Return HTTP `503 SERVICE_UNAVAILABLE`.
    Unavailable,
    /// Deterministically fail `percent`% of requests with `status_code` (`429`, `500`, or `503`).
    ErrorRate {
        /// Percentage of requests to fail (`0..=100`).
        percent: u8,
        /// HTTP status code returned for injected errors.
        #[serde(default = "default_error_status")]
        status_code: u16,
    },
}

fn default_retry_after() -> u64 {
    1
}

fn default_error_status() -> u16 {
    503
}

/// Thread-safe controller allowing live fault configuration via `/api/2.0/vectorhouse/fault`.
#[derive(Clone, Default)]
pub struct FaultController {
    mode: Arc<RwLock<FaultMode>>,
    counter: Arc<AtomicU64>,
}

impl FaultController {
    /// Creates a new controller initialized to `mode`.
    pub fn new(mode: FaultMode) -> Self {
        Self {
            mode: Arc::new(RwLock::new(mode)),
            counter: Arc::new(AtomicU64::new(0)),
        }
    }

    /// Returns the currently active fault injection mode.
    pub async fn get(&self) -> FaultMode {
        self.mode.read().await.clone()
    }

    /// Updates the active fault injection mode.
    pub async fn set(&self, mode: FaultMode) {
        *self.mode.write().await = mode;
    }

    /// Applies the active fault mode to an incoming request.
    pub async fn apply(&self) -> Result<(), ApiError> {
        let mode = self.get().await;
        match mode {
            FaultMode::None => Ok(()),
            FaultMode::Latency { ms } => {
                tokio::time::sleep(Duration::from_millis(ms.min(30_000))).await;
                Ok(())
            }
            FaultMode::RateLimit { retry_after_secs } => Err(ApiError::RateLimited {
                message: "Injected rate limit fault.".into(),
                retry_after_secs: retry_after_secs.max(1),
            }),
            FaultMode::Unavailable => Err(ApiError::ServiceUnavailable(
                "Injected service unavailable fault.".into(),
            )),
            FaultMode::ErrorRate {
                percent,
                status_code,
            } => {
                let seq = self.counter.fetch_add(1, Ordering::Relaxed);
                if (seq % 100) < u64::from(percent.min(100)) {
                    match status_code {
                        429 => Err(ApiError::RateLimited {
                            message: "Injected probabilistic rate limit fault.".into(),
                            retry_after_secs: 1,
                        }),
                        500 => Err(ApiError::Internal(
                            "Injected probabilistic internal error fault.".into(),
                        )),
                        _ => Err(ApiError::ServiceUnavailable(
                            "Injected probabilistic unavailable fault.".into(),
                        )),
                    }
                } else {
                    Ok(())
                }
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn fault_controller_switches_modes_cleanly() {
        let fc = FaultController::new(FaultMode::None);
        assert!(fc.apply().await.is_ok());

        fc.set(FaultMode::RateLimit {
            retry_after_secs: 2,
        })
        .await;
        assert!(matches!(
            fc.apply().await,
            Err(ApiError::RateLimited {
                retry_after_secs: 2,
                ..
            })
        ));

        fc.set(FaultMode::Unavailable).await;
        assert!(matches!(
            fc.apply().await,
            Err(ApiError::ServiceUnavailable(_))
        ));

        fc.set(FaultMode::ErrorRate {
            percent: 50,
            status_code: 503,
        })
        .await;
        let mut errs = 0;
        for _ in 0..100 {
            if fc.apply().await.is_err() {
                errs += 1;
            }
        }
        assert_eq!(errs, 50);

        fc.set(FaultMode::None).await;
        assert!(fc.apply().await.is_ok());
    }
}
