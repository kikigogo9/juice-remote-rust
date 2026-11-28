//! Runtime configuration for the remote client.
//!
//! Precedence is resolved by the optional `juice-remote-cli` adapter
//! (CLI flag > environment > `remote.toml` > built-in default). This crate
//! only owns the config structs and their built-in defaults.

use std::time::Duration;

/// Tuning values for the WebSocket connection and reconnect behaviour.
///
/// Defaults match the protocol reference: 30-second ping interval, 30-second
/// ping timeout, and a 50 MiB maximum message size.
#[derive(Debug, Clone)]
pub struct RemoteConfig {
    /// Maximum WebSocket message size in bytes (default 50 MiB).
    pub max_message_size: usize,
    /// Ping interval for the WebSocket connection.
    pub ping_interval: Duration,
    /// Ping timeout for the WebSocket connection.
    pub ping_timeout: Duration,
    /// Reconnect policy.
    pub reconnect: ReconnectConfig,
}

/// Reconnect policy.
#[derive(Debug, Clone)]
pub struct ReconnectConfig {
    /// Whether automatic reconnect is enabled at all (`--no-reconnect`).
    pub enabled: bool,
    /// Whether to also retry when the server rejects the name.
    pub on_reject: bool,
}

impl Default for RemoteConfig {
    fn default() -> Self {
        Self {
            max_message_size: 50 * 1024 * 1024,
            ping_interval: Duration::from_secs(30),
            ping_timeout: Duration::from_secs(30),
            reconnect: ReconnectConfig::default(),
        }
    }
}

impl Default for ReconnectConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            on_reject: false,
        }
    }
}
