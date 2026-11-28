//! Configuration resolution for the remote client.
//!
//! Precedence (highest first): CLI flag > environment variable > `remote.toml`
//! file > built-in default. Resolution is a pure function so it can be unit
//! tested without parsing a real command line.
//!
//! `Cli` is parsed by clap; clap's `env` attribute already implements the
//! "CLI wins over env" layer. `resolve` then layers the `remote.toml` file on
//! top of the defaults for anything still missing, and validates that the three
//! required connection values (name, edge URL, token) are present.

use serde::Deserialize;
use std::time::Duration;

/// Tuning values for the WebSocket connection and reconnect behaviour.
#[derive(Debug, Clone)]
pub struct RemoteConfig {
    /// Maximum WebSocket message size in bytes (default 50 MiB).
    pub max_message_size: usize,
    /// Ping interval for the WebSocket connection.
    pub ping_interval: Duration,
    /// Ping timeout for the WebSocket connection.
    pub ping_timeout: Duration,
    /// Maximum concurrent tasks; `0` means unbounded.
    pub max_concurrent_tasks: usize,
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
    /// Base (first) backoff delay.
    pub base: Duration,
    /// Maximum backoff delay, cap of the exponential sequence.
    pub max: Duration,
}

/// Fully resolved configuration: the three required connection values plus
/// the tuning config.
#[derive(Debug, Clone)]
pub struct ResolvedConfig {
    /// Remote's declared name.
    pub name: String,
    /// Juice edge URL (trailing `/` stripped).
    pub edge_url: String,
    /// Edge token presented during the WebSocket upgrade.
    pub api_token: String,
    /// Resolved tuning and reconnect config.
    pub config: RemoteConfig,
}

impl Default for RemoteConfig {
    fn default() -> Self {
        Self {
            max_message_size: 50 * 1024 * 1024,
            ping_interval: Duration::from_secs(30),
            ping_timeout: Duration::from_secs(30),
            max_concurrent_tasks: 0, // 0 means unbounded
            reconnect: ReconnectConfig::default(),
        }
    }
}

impl Default for ReconnectConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            on_reject: false,
            base: Duration::from_secs(1),
            max: Duration::from_secs(30),
        }
    }
}

/// Error returned when required configuration is missing. The message lists
/// every missing value in one shot instead of failing on the first one.
#[derive(Debug, thiserror::Error)]
#[error("missing required configuration: {0}")]
pub struct MissingConfig(pub String);

/// Command-line interface. Each option also reads its matching environment
/// variable through clap's `env` attribute, so the environment is the default
/// source and an explicit CLI flag wins.
#[derive(Debug, clap::Parser, Clone)]
#[command(name = "juice-remote")]
pub struct Cli {
    /// Remote's declared name (env: `JUICE_REMOTE_NAME`).
    #[arg(long, env = "JUICE_REMOTE_NAME")]
    pub name: Option<String>,
    /// Juice edge URL (env: `JUICE_REMOTE_EDGE_URL`).
    #[arg(long, env = "JUICE_REMOTE_EDGE_URL")]
    pub edge_url: Option<String>,
    /// Edge token (env: `JUICE_REMOTE_EDGE_TOKEN`).
    #[arg(long, env = "JUICE_REMOTE_EDGE_TOKEN")]
    pub token: Option<String>,

    /// WebSocket ping interval in seconds (env: `JUICE_REMOTE_PING_INTERVAL`).
    #[arg(long, env = "JUICE_REMOTE_PING_INTERVAL")]
    pub ping_interval: Option<u64>,
    /// WebSocket ping timeout in seconds (env: `JUICE_REMOTE_PING_TIMEOUT`).
    #[arg(long, env = "JUICE_REMOTE_PING_TIMEOUT")]
    pub ping_timeout: Option<u64>,
    /// Maximum WebSocket message size in bytes (env: `JUICE_REMOTE_MAX_MESSAGE_SIZE`).
    #[arg(long, env = "JUICE_REMOTE_MAX_MESSAGE_SIZE")]
    pub max_message_size: Option<usize>,
    /// Maximum concurrent tasks (env: `JUICE_REMOTE_MAX_CONCURRENT_TASKS`).
    #[arg(long, env = "JUICE_REMOTE_MAX_CONCURRENT_TASKS")]
    pub max_concurrent_tasks: Option<usize>,

    /// Disable automatic reconnect entirely.
    #[arg(long)]
    pub no_reconnect: bool,
    /// Retry when the server rejects the announced name.
    #[arg(long)]
    pub reconnect_on_reject: bool,
}

/// Contents of an optional `remote.toml` file. Every field is optional so a
/// partially-written file still merges cleanly.
#[derive(Debug, Default, Deserialize, Clone)]
struct TomlConfig {
    ping_interval: Option<u64>,
    ping_timeout: Option<u64>,
    max_message_size: Option<usize>,
    max_concurrent_tasks: Option<usize>,
    reconnect: Option<TomlReconnect>,
}

#[derive(Debug, Default, Deserialize, Clone)]
struct TomlReconnect {
    enabled: Option<bool>,
    on_reject: Option<bool>,
    base: Option<u64>,
    max: Option<u64>,
}

impl RemoteConfig {
    /// Merge CLI (already resolved against env), the optional `remote.toml`
    /// file (raw TOML text), and the built-in defaults into a [`ResolvedConfig`].
    ///
    /// # Errors
    ///
    /// Returns [`MissingConfig`] listing every required value that is still
    /// absent after all precedence layers have been applied.
    pub fn resolve(cli: &Cli, file: Option<&str>) -> Result<ResolvedConfig, MissingConfig> {
        let toml: TomlConfig = file
            .and_then(|s| toml::from_str::<TomlConfig>(s).ok())
            .unwrap_or_default();

        let mut missing = Vec::new();
        let name = cli.name.as_deref().unwrap_or("").to_string();
        if name.is_empty() {
            missing.push("--name / JUICE_REMOTE_NAME");
        }
        let edge_url = cli
            .edge_url
            .as_deref()
            .unwrap_or("")
            .strip_suffix('/')
            .unwrap_or(cli.edge_url.as_deref().unwrap_or(""))
            .to_string();
        if edge_url.is_empty() {
            missing.push("--edge-url / JUICE_REMOTE_EDGE_URL");
        }
        let api_token = cli.token.as_deref().unwrap_or("").to_string();
        if api_token.is_empty() {
            missing.push("--token / JUICE_REMOTE_EDGE_TOKEN");
        }
        if !missing.is_empty() {
            return Err(MissingConfig(missing.join(", ")));
        }

        let reconnect = ReconnectConfig {
            enabled: !cli.no_reconnect
                && toml
                    .reconnect
                    .as_ref()
                    .and_then(|r| r.enabled)
                    .unwrap_or(true),
            on_reject: cli.reconnect_on_reject
                || toml
                    .reconnect
                    .as_ref()
                    .and_then(|r| r.on_reject)
                    .unwrap_or(false),
            base: Duration::from_secs(toml.reconnect.as_ref().and_then(|r| r.base).unwrap_or(1)),
            max: Duration::from_secs(toml.reconnect.as_ref().and_then(|r| r.max).unwrap_or(30)),
        };

        let config = RemoteConfig {
            max_message_size: cli
                .max_message_size
                .or(toml.max_message_size)
                .unwrap_or(50 * 1024 * 1024),
            ping_interval: Duration::from_secs(
                cli.ping_interval.or(toml.ping_interval).unwrap_or(30),
            ),
            ping_timeout: Duration::from_secs(cli.ping_timeout.or(toml.ping_timeout).unwrap_or(30)),
            max_concurrent_tasks: cli
                .max_concurrent_tasks
                .or(toml.max_concurrent_tasks)
                .unwrap_or(0),
            reconnect,
        };

        Ok(ResolvedConfig {
            name,
            edge_url,
            api_token,
            config,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cli() -> Cli {
        Cli {
            name: None,
            edge_url: None,
            token: None,
            ping_interval: None,
            ping_timeout: None,
            max_message_size: None,
            max_concurrent_tasks: None,
            no_reconnect: false,
            reconnect_on_reject: false,
        }
    }

    #[test]
    fn defaults_from_cli_only() {
        let c = Cli {
            name: Some("n".into()),
            edge_url: Some("ws://example.com".into()),
            token: Some("t".into()),
            ..cli()
        };
        let r = RemoteConfig::resolve(&c, None).unwrap();
        assert_eq!(r.name, "n");
        assert_eq!(r.edge_url, "ws://example.com");
        assert_eq!(r.api_token, "t");
        assert_eq!(r.config.max_message_size, 50 * 1024 * 1024);
        assert_eq!(r.config.ping_interval, Duration::from_secs(30));
        assert_eq!(r.config.ping_timeout, Duration::from_secs(30));
        assert!(r.config.reconnect.enabled);
        assert!(!r.config.reconnect.on_reject);
        assert_eq!(r.config.reconnect.base, Duration::from_secs(1));
        assert_eq!(r.config.reconnect.max, Duration::from_secs(30));
    }

    #[test]
    fn file_fills_missing_tuning() {
        let c = Cli {
            name: Some("n".into()),
            edge_url: Some("ws://example.com".into()),
            token: Some("t".into()),
            ..cli()
        };
        let r = RemoteConfig::resolve(
            &c,
            Some(
                r#"
ping_interval = 10
max_message_size = 1000
[reconnect]
enabled = true
on_reject = true
base = 2
max = 10
"#,
            ),
        )
        .unwrap();
        assert_eq!(r.config.ping_interval, Duration::from_secs(10));
        assert_eq!(r.config.max_message_size, 1000);
        assert!(r.config.reconnect.enabled);
        assert!(r.config.reconnect.on_reject);
        assert_eq!(r.config.reconnect.base, Duration::from_secs(2));
        assert_eq!(r.config.reconnect.max, Duration::from_secs(10));
    }

    #[test]
    fn cli_wins_over_file() {
        let c = Cli {
            name: Some("n".into()),
            edge_url: Some("ws://example.com".into()),
            token: Some("t".into()),
            ping_interval: Some(5),
            ..cli()
        };
        let r = RemoteConfig::resolve(&c, Some(r#"ping_interval = 10"#)).unwrap();
        assert_eq!(r.config.ping_interval, Duration::from_secs(5));
    }

    #[test]
    fn missing_required_reports_all_at_once() {
        let c = cli();
        let err = RemoteConfig::resolve(&c, None).unwrap_err();
        let msg = err.to_string();
        for wanted in ["--name", "--edge-url", "--token"] {
            assert!(msg.contains(wanted), "message should list {wanted}: {msg}");
        }
    }

    #[test]
    fn trailing_slash_stripped_from_edge_url() {
        let c = Cli {
            name: Some("n".into()),
            edge_url: Some("ws://example.com/".into()),
            token: Some("t".into()),
            ..cli()
        };
        let r = RemoteConfig::resolve(&c, None).unwrap();
        assert_eq!(r.edge_url, "ws://example.com");
    }
}
