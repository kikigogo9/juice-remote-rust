//! Automatic reconnect for the Reverse Channel client.
//!
//! M7 wraps M6's single-connection [`serve_once`](crate::remote::serve_once) in a
//! loop. On a transient failure the client backs off exponentially and
//! reconnects; `Unauthorized` never retries (the token cannot fix itself) and
//! `Rejected` retries only when `--reconnect-on-reject` is set.
//!
//! The backoff delay is a pure function of the attempt counter, so it is
//! unit-tested without sleeping.

use juice_remote_core::registry::Registry;
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;

use crate::config::RemoteConfig;
use crate::error::RemoteError;
use crate::remote::serve_once;

/// Exponential backoff: `delay = min(base * 2^n, max)`, with `n` the number of
/// consecutive failures since the last successful acknowledgement. `reset`
/// brings `n` back to zero so the next delay is `base` again.
#[derive(Debug, Clone)]
pub struct ExponentialBackoff {
    base: Duration,
    max: Duration,
    n: u32,
}

impl ExponentialBackoff {
    /// Create a new backoff with the given base and max delays.
    pub fn new(base: Duration, max: Duration) -> Self {
        Self { base, max, n: 0 }
    }

    /// Return the next delay and advance the counter.
    pub fn next_delay(&mut self) -> Duration {
        let delay =
            (self.base.as_secs_f64() * 2.0_f64.powi(self.n as i32)).min(self.max.as_secs_f64());
        self.n += 1;
        Duration::from_secs_f64(delay)
    }

    /// Reset the counter so the next [`next_delay`](Self::next_delay) returns `base`.
    pub fn reset(&mut self) {
        self.n = 0;
    }
}

impl Default for ExponentialBackoff {
    fn default() -> Self {
        Self::new(Duration::from_secs(1), Duration::from_secs(30))
    }
}

/// Sleep for `delay`, returning `true` if `shutdown` was cancelled before the
/// delay elapsed.
async fn sleep_or_shutdown(delay: Duration, shutdown: &CancellationToken) -> bool {
    tokio::select! {
        _ = shutdown.cancelled() => true,
        _ = tokio::time::sleep(delay) => false,
    }
}

/// Run `serve_once` repeatedly, reconnecting on transient failures.
///
/// - `Ok(())` → shutdown requested; return `Ok(())`.
/// - `Unauthorized` → return the error (never retry).
/// - `Rejected` → return the error unless `config.reconnect.on_reject` and
///   `config.reconnect.enabled`.
/// - anything else (`Disconnected`, `ClosedBeforeAck`, `Websocket`, …) → back
///   off and reconnect.
///
/// # Errors
///
/// Returns the terminal `RemoteError` when shutdown is cancelled, when the
/// token is unauthorized, or when the name is rejected without
/// `--reconnect-on-reject`.
#[allow(clippy::result_large_err)]
pub async fn run_with_reconnect(
    name: String,
    edge_url: String,
    api_token: String,
    config: RemoteConfig,
    registry: Registry,
    shutdown: CancellationToken,
) -> Result<(), RemoteError> {
    let registry = Arc::new(registry);
    let mut backoff = ExponentialBackoff::new(config.reconnect.base, config.reconnect.max);

    loop {
        match serve_once(
            &name,
            &edge_url,
            &api_token,
            &config,
            Arc::clone(&registry),
            shutdown.clone(),
        )
        .await
        {
            Ok(()) => return Ok(()),
            Err(RemoteError::Unauthorized) => return Err(RemoteError::Unauthorized),
            Err(err @ RemoteError::Rejected { .. })
                if !config.reconnect.on_reject || !config.reconnect.enabled =>
            {
                return Err(err);
            }
            Err(RemoteError::Rejected { .. }) => {
                // Rejected but --reconnect-on-reject (and reconnect) is set:
                // back off and reconnect.
                if sleep_or_shutdown(backoff.next_delay(), &shutdown).await {
                    return Ok(());
                }
            }
            Err(RemoteError::ClosedBeforeAck) if config.reconnect.enabled => {
                // Connect/auth stage: no successful acknowledgement yet.
                if sleep_or_shutdown(backoff.next_delay(), &shutdown).await {
                    return Ok(());
                }
            }
            Err(_) if config.reconnect.enabled => {
                // Transient failure after a channel was established: reset backoff
                // to base before retrying.
                backoff.reset();
                if sleep_or_shutdown(backoff.next_delay(), &shutdown).await {
                    return Ok(());
                }
            }
            Err(err) => return Err(err),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn backoff() -> ExponentialBackoff {
        ExponentialBackoff::new(Duration::from_secs(1), Duration::from_secs(30))
    }

    #[test]
    fn delay_sequence_caps_at_max() {
        let mut b = backoff();
        let expected = [1, 2, 4, 8, 16, 30, 30, 30];
        for &expected_secs in &expected {
            let delay = b.next_delay();
            assert_eq!(
                delay,
                Duration::from_secs(expected_secs),
                "expected {expected_secs}s, got {:?}",
                delay
            );
        }
    }

    #[test]
    fn reset_returns_to_base() {
        let mut b = backoff();
        let _ = b.next_delay();
        let _ = b.next_delay();
        assert_eq!(b.next_delay(), Duration::from_secs(4));
        b.reset();
        assert_eq!(b.next_delay(), Duration::from_secs(1));
        assert_eq!(b.next_delay(), Duration::from_secs(2));
    }

    #[test]
    fn default_is_one_and_thirty_seconds() {
        let mut b = ExponentialBackoff::default();
        assert_eq!(b.next_delay(), Duration::from_secs(1));
        assert_eq!(b.next_delay(), Duration::from_secs(2));
        assert_eq!(b.next_delay(), Duration::from_secs(4));
    }
}
