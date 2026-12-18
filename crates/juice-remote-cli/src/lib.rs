//! CLI adapter for an application-owned `juice-remote` executable.
//!
//! Parses arguments, loads an optional local `remote.toml`, loads `.env`,
//! resolves configuration precedence, sets up tracing, and wires Ctrl-C to
//! graceful shutdown. Knows nothing about wire frames or WebSocket routes.
//!
//! The application owns `main()`, task registration, and error reporting:
//!
//! ```no_run
//! use std::process::ExitCode;
//!
//! #[tokio::main]
//! async fn main() -> ExitCode {
//!     let config = match juice_remote_cli::load() {
//!         Ok(config) => config,
//!         Err(error) => {
//!             eprintln!("{error}");
//!             return error.exit_code();
//!         }
//!     };
//!
//!     let mut service = juice_remote::RemoteService::new(
//!         config.name,
//!         config.edge_url,
//!         config.token,
//!     )
//!     .with_config(config.remote);
//!
//!     match juice_remote_cli::run(service).await {
//!         Ok(()) => ExitCode::SUCCESS,
//!         Err(error) => {
//!             eprintln!("{error}");
//!             error.exit_code()
//!         }
//!     }
//! }
//! ```

use serde::Deserialize;
use std::fmt;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use clap::{ArgAction, Parser};
use juice_remote::config::RemoteConfig;
use juice_remote::remote::RemoteService;
use tokio_util::sync::CancellationToken;

/// Resolved configuration from CLI, environment, and optional `remote.toml`.
///
/// The `token` is redacted from `Debug` output and is never logged by the
/// adapter.
#[derive(Clone)]
pub struct CliConfig {
    /// Remote's declared name.
    pub name: String,
    /// Juice edge URL (trailing `/` stripped).
    pub edge_url: String,
    /// Edge token presented during the WebSocket upgrade.
    pub token: String,
    /// Resolved runtime tuning and reconnect config.
    pub remote: RemoteConfig,
}

impl fmt::Debug for CliConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CliConfig")
            .field("name", &self.name)
            .field("edge_url", &self.edge_url)
            .field("token", &"<redacted>")
            .field("remote", &self.remote)
            .finish()
    }
}

/// Errors produced by the CLI adapter.
///
/// The adapter never calls `process::exit`; the application maps each variant
/// to an exit code via [`CliError::exit_code`] and prints via `Display`.
#[derive(Debug, thiserror::Error)]
pub enum CliError {
    /// `--help` was requested. `Display` holds the help text; exit code 0.
    #[error("{0}")]
    Help(String),
    /// `--version` was requested. `Display` holds the version text; exit code 0.
    #[error("{0}")]
    Version(String),
    /// Invalid CLI arguments or invalid configuration. Exit code 2.
    #[error("configuration error: {0}")]
    Config(String),
    /// Terminal runtime error (for example unauthorized or rejected name).
    /// Exit code 1.
    #[error("runtime error: {0}")]
    Runtime(String),
    /// The service task joined with an error (panic). Exit code 1.
    #[error(transparent)]
    Join(#[from] tokio::task::JoinError),
}

impl CliError {
    /// Map the error to the process exit code defined by the spec.
    pub fn exit_code(&self) -> ExitCode {
        match self {
            CliError::Help(_) | CliError::Version(_) => ExitCode::SUCCESS,
            CliError::Config(_) => ExitCode::from(2),
            CliError::Runtime(_) | CliError::Join(_) => ExitCode::from(1),
        }
    }
}

/// Parse process arguments, load optional local config, and resolve precedence.
///
/// # Errors
///
/// Returns [`CliError::Config`] for invalid arguments or configuration (exit
/// code 2), and [`CliError::Help`]`/`[`CliError::Version`] for help or version
/// requests (exit code 0). Never calls `process::exit`.
pub fn load() -> Result<CliConfig, CliError> {
    let cli = match Cli::try_parse() {
        Ok(cli) => cli,
        Err(err) => match err.kind() {
            clap::error::ErrorKind::DisplayHelp => {
                return Err(CliError::Help(err.to_string()));
            }
            clap::error::ErrorKind::DisplayVersion => {
                return Err(CliError::Version(err.to_string()));
            }
            _ => return Err(CliError::Config(err.to_string())),
        },
    };

    // `.env` is optional and never overrides an already-set process variable.
    let _ = dotenvy::dotenv();

    let toml_path: &Path = cli.config.as_deref().unwrap_or(Path::new("remote.toml"));
    let toml_text = match std::fs::read_to_string(toml_path) {
        Ok(text) => Some(text),
        Err(e) if cli.config.is_some() => {
            return Err(CliError::Config(format!(
                "failed to read config file {}: {e}",
                toml_path.display()
            )));
        }
        Err(_) => None, // default `./remote.toml` absent: continue
    };

    let env = Env::from_process();
    resolve(&cli, &env, toml_text.as_deref())
}

/// Run the supplied application until Ctrl-C, then request graceful shutdown.
///
/// # Errors
///
/// Returns [`CliError::Runtime`] for a terminal runtime error (exit code 1)
/// and [`CliError::Join`] if the service task panics.
pub async fn run(service: RemoteService) -> Result<(), CliError> {
    // Diagnostics go to stderr; stdout stays free for the application.
    let _ = tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .try_init();

    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();

    let handle = tokio::spawn(async move { service.run(shutdown).await });
    tokio::pin!(handle);

    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            shutdown_clone.cancel();
        }
        result = &mut handle => {
            return match result {
                Ok(r) => r.map_err(|e| CliError::Runtime(e.to_string())),
                Err(join_err) => Err(CliError::from(join_err)),
            };
        }
    }

    // Ctrl-C received: await graceful service shutdown.
    match handle.await {
        Ok(result) => result.map_err(|e| CliError::Runtime(e.to_string())),
        Err(join_err) => Err(CliError::from(join_err)),
    }
}

/// Command-line interface.
#[derive(Debug, Parser)]
#[command(version = env!("CARGO_PKG_VERSION"))]
struct Cli {
    /// Config file (default: `./remote.toml`).
    #[arg(long)]
    config: Option<PathBuf>,

    /// Remote's declared name (env: `JUICE_REMOTE_NAME`).
    #[arg(long)]
    name: Option<String>,

    /// Juice edge URL (ws:// or wss://) (env: `JUICE_REMOTE_EDGE_URL`).
    #[arg(long)]
    edge_url: Option<String>,

    /// Edge token (env: `JUICE_REMOTE_EDGE_TOKEN`).
    #[arg(long)]
    token: Option<String>,

    /// Enable automatic reconnect (default).
    #[arg(long, action = ArgAction::SetTrue)]
    reconnect: bool,

    /// Disable automatic reconnect; exit after a connection closes.
    #[arg(long, action = ArgAction::SetTrue)]
    no_reconnect: bool,

    /// Retry a rejected name using the standard backoff.
    #[arg(long, action = ArgAction::SetTrue)]
    reconnect_on_reject: bool,

    /// Do not retry a rejected name (default).
    #[arg(long, action = ArgAction::SetTrue)]
    no_reconnect_on_reject: bool,
}

/// Process environment variables (injectable for tests).
#[derive(Debug, Clone, Default)]
struct Env {
    name: Option<String>,
    edge_url: Option<String>,
    token: Option<String>,
    no_reconnect: Option<String>,
    reconnect_on_reject: Option<String>,
}

impl Env {
    fn from_process() -> Self {
        Self {
            name: std::env::var("JUICE_REMOTE_NAME").ok(),
            edge_url: std::env::var("JUICE_REMOTE_EDGE_URL").ok(),
            token: std::env::var("JUICE_REMOTE_EDGE_TOKEN").ok(),
            no_reconnect: std::env::var("JUICE_REMOTE_NO_RECONNECT").ok(),
            reconnect_on_reject: std::env::var("JUICE_REMOTE_RECONNECT_ON_REJECT").ok(),
        }
    }
}

/// Contents of an optional `remote.toml` file. Every field is optional;
/// unknown keys are rejected so a typo cannot silently fall back to a default.
#[derive(Debug, Default, Deserialize, Clone)]
#[serde(deny_unknown_fields)]
struct TomlConfig {
    name: Option<String>,
    edge_url: Option<String>,
    token: Option<String>,
    no_reconnect: Option<bool>,
    reconnect_on_reject: Option<bool>,
    ping_interval_secs: Option<u64>,
    ping_timeout_secs: Option<u64>,
    max_message_size_bytes: Option<usize>,
}

/// Pure resolution: CLI > environment > `remote.toml` > built-in default.
///
/// # Errors
///
/// Returns [`CliError::Config`] for invalid arguments or configuration.
///
/// All missing required values are collected and reported together.
pub(crate) fn resolve(cli: &Cli, env: &Env, toml: Option<&str>) -> Result<CliConfig, CliError> {
    let toml: TomlConfig = match toml {
        Some(text) => toml::from_str(text)
            .map_err(|e| CliError::Config(format!("invalid remote.toml: {e}")))?,
        None => TomlConfig::default(),
    };

    let mut missing = Vec::new();

    let name = cli
        .name
        .as_deref()
        .or(env.name.as_deref())
        .or(toml.name.as_deref())
        .unwrap_or("")
        .trim()
        .to_string();
    if name.is_empty() {
        missing.push("--name / JUICE_REMOTE_NAME / name in remote.toml");
    }

    let edge_url_raw = cli
        .edge_url
        .as_deref()
        .or(env.edge_url.as_deref())
        .or(toml.edge_url.as_deref())
        .unwrap_or("")
        .trim();
    validate_edge_url(edge_url_raw)?;
    if edge_url_raw.is_empty() {
        missing.push("--edge-url / JUICE_REMOTE_EDGE_URL / edge_url in remote.toml");
    }

    let token = cli
        .token
        .as_deref()
        .or(env.token.as_deref())
        .or(toml.token.as_deref())
        .unwrap_or("")
        .trim()
        .to_string();
    if token.is_empty() {
        missing.push("--token / JUICE_REMOTE_EDGE_TOKEN / token in remote.toml");
    }

    if !missing.is_empty() {
        return Err(CliError::Config(format!(
            "missing required configuration: {}",
            missing.join(", ")
        )));
    }

    let edge_url = edge_url_raw.trim_end_matches('/').to_string();

    let reconnect = resolve_reconnect(cli, env, &toml)?;
    let remote = RemoteConfig {
        max_message_size: resolve_max_message_size(&toml)?,
        ping_interval: resolve_duration(
            toml.ping_interval_secs,
            Duration::from_secs(30),
            "ping_interval_secs",
        )?,
        ping_timeout: resolve_duration(
            toml.ping_timeout_secs,
            Duration::from_secs(30),
            "ping_timeout_secs",
        )?,
        reconnect,
    };

    Ok(CliConfig {
        name,
        edge_url,
        token,
        remote,
    })
}

/// Validate that the edge URL parses, uses the `ws` or `wss` scheme, and
/// names a host.
fn validate_edge_url(raw: &str) -> Result<(), CliError> {
    if raw.is_empty() {
        return Ok(()); // reported as missing by the caller
    }
    let invalid = |why: &str| CliError::Config(format!("invalid edge URL {raw:?}: {why}"));
    let uri: http::Uri = raw.parse().map_err(|e| invalid(&format!("{e}")))?;
    if !matches!(uri.scheme_str(), Some("ws" | "wss")) {
        return Err(invalid("must use ws:// or wss://"));
    }
    if uri.host().is_none_or(str::is_empty) {
        return Err(invalid("missing host"));
    }
    Ok(())
}

/// Resolve the reconnect policy: CLI > environment > `remote.toml` > default.
///
/// `--no-reconnect` wins over `--reconnect-on-reject`: no connection failure or
/// rejection is retried when reconnect is disabled.
fn resolve_reconnect(
    cli: &Cli,
    env: &Env,
    toml: &TomlConfig,
) -> Result<juice_remote::config::ReconnectConfig, CliError> {
    if cli.reconnect && cli.no_reconnect {
        return Err(CliError::Config(
            "--reconnect and --no-reconnect are mutually exclusive".into(),
        ));
    }
    if cli.reconnect_on_reject && cli.no_reconnect_on_reject {
        return Err(CliError::Config(
            "--reconnect-on-reject and --no-reconnect-on-reject are mutually exclusive".into(),
        ));
    }

    let enabled = if cli.no_reconnect {
        false
    } else if cli.reconnect {
        true
    } else {
        match parse_bool("JUICE_REMOTE_NO_RECONNECT", env.no_reconnect.as_deref())? {
            Some(no_reconnect) => !no_reconnect,
            None => !toml.no_reconnect.unwrap_or(false),
        }
    };

    let on_reject = if cli.reconnect_on_reject {
        true
    } else if cli.no_reconnect_on_reject {
        false
    } else {
        match parse_bool(
            "JUICE_REMOTE_RECONNECT_ON_REJECT",
            env.reconnect_on_reject.as_deref(),
        )? {
            Some(v) => v,
            None => toml.reconnect_on_reject.unwrap_or(false),
        }
    };

    // `--no-reconnect` wins over `--reconnect-on-reject`.
    let on_reject = if enabled { on_reject } else { false };

    Ok(juice_remote::config::ReconnectConfig { enabled, on_reject })
}

/// Resolve `max_message_size_bytes` from `remote.toml` or the default.
fn resolve_max_message_size(toml: &TomlConfig) -> Result<usize, CliError> {
    let value = toml.max_message_size_bytes.unwrap_or(50 * 1024 * 1024);
    if value == 0 {
        Err(CliError::Config(
            "max_message_size_bytes must be positive, got 0".into(),
        ))
    } else {
        Ok(value)
    }
}

/// Resolve a duration (in seconds) from `remote.toml` or a default.
fn resolve_duration(
    value: Option<u64>,
    default: Duration,
    field: &str,
) -> Result<Duration, CliError> {
    let secs = value.unwrap_or(default.as_secs());
    if secs == 0 {
        Err(CliError::Config(format!("{field} must be positive, got 0")))
    } else {
        Ok(Duration::from_secs(secs))
    }
}

/// Parse a boolean environment value (`true`/`false`, case-insensitive).
///
/// Returns `Ok(None)` when the variable is absent. Invalid values are
/// configuration errors; they are never silently treated as false.
fn parse_bool(var: &str, raw: Option<&str>) -> Result<Option<bool>, CliError> {
    let raw = match raw {
        Some(r) => r,
        None => return Ok(None),
    };
    match raw.to_lowercase().as_str() {
        "true" => Ok(Some(true)),
        "false" => Ok(Some(false)),
        _ => Err(CliError::Config(format!(
            "invalid boolean value for {var}: {raw:?} (expected true or false)"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Cli;
    use crate::Env;
    use crate::resolve;

    fn cli() -> Cli {
        Cli {
            config: None,
            name: None,
            edge_url: None,
            token: None,
            reconnect: false,
            no_reconnect: false,
            reconnect_on_reject: false,
            no_reconnect_on_reject: false,
        }
    }

    fn env() -> Env {
        Env::default()
    }

    #[test]
    fn defaults_from_cli_only() {
        let mut c = cli();
        c.name = Some("n".into());
        c.edge_url = Some("ws://example.com".into());
        c.token = Some("t".into());
        let r = resolve(&c, &env(), None).unwrap();
        assert_eq!(r.name, "n");
        assert_eq!(r.edge_url, "ws://example.com");
        assert_eq!(r.token, "t");
        assert_eq!(r.remote.max_message_size, 50 * 1024 * 1024);
        assert_eq!(r.remote.ping_interval, Duration::from_secs(30));
        assert_eq!(r.remote.ping_timeout, Duration::from_secs(30));
        assert!(r.remote.reconnect.enabled);
        assert!(!r.remote.reconnect.on_reject);
    }

    #[test]
    fn toml_fills_missing_tuning() {
        let mut c = cli();
        c.name = Some("n".into());
        c.edge_url = Some("ws://example.com".into());
        c.token = Some("t".into());
        let r = resolve(
            &c,
            &env(),
            Some(
                r#"
ping_interval_secs = 10
max_message_size_bytes = 1000
no_reconnect = true
reconnect_on_reject = false
"#,
            ),
        )
        .unwrap();
        assert_eq!(r.remote.ping_interval, Duration::from_secs(10));
        assert_eq!(r.remote.max_message_size, 1000);
        assert!(!r.remote.reconnect.enabled);
        assert!(!r.remote.reconnect.on_reject);
    }

    #[test]
    fn cli_wins_over_toml() {
        let mut c = cli();
        c.name = Some("n".into());
        c.edge_url = Some("ws://example.com".into());
        c.token = Some("t".into());
        c.no_reconnect = true;
        let r = resolve(&c, &env(), Some(r#"no_reconnect = false"#)).unwrap();
        assert!(!r.remote.reconnect.enabled);
    }

    #[test]
    fn env_wins_over_toml() {
        let mut c = cli();
        c.name = Some("n".into());
        c.edge_url = Some("ws://example.com".into());
        c.token = Some("t".into());
        let mut e = env();
        e.no_reconnect = Some("false".into());
        let r = resolve(&c, &e, Some(r#"no_reconnect = true"#)).unwrap();
        assert!(r.remote.reconnect.enabled);
    }

    #[test]
    fn missing_required_reports_all_at_once() {
        let err = resolve(&cli(), &env(), None).unwrap_err();
        let msg = err.to_string();
        for wanted in ["--name", "--edge-url", "--token"] {
            assert!(msg.contains(wanted), "message should list {wanted}: {msg}");
        }
        assert!(matches!(err, CliError::Config(_)));
    }

    #[test]
    fn invalid_edge_url_fails() {
        let mut c = cli();
        c.name = Some("n".into());
        c.edge_url = Some("http://example.com".into());
        c.token = Some("t".into());
        let err = resolve(&c, &env(), None).unwrap_err();
        assert!(err.to_string().contains("edge URL"));
        assert!(matches!(err, CliError::Config(_)));
    }

    #[test]
    fn invalid_boolean_env_fails() {
        let mut c = cli();
        c.name = Some("n".into());
        c.edge_url = Some("ws://example.com".into());
        c.token = Some("t".into());
        let mut e = env();
        e.no_reconnect = Some("yes".into());
        let err = resolve(&c, &e, None).unwrap_err();
        assert!(err.to_string().contains("JUICE_REMOTE_NO_RECONNECT"));
        assert!(matches!(err, CliError::Config(_)));
    }

    #[test]
    fn zero_numeric_fails() {
        let mut c = cli();
        c.name = Some("n".into());
        c.edge_url = Some("ws://example.com".into());
        c.token = Some("t".into());
        let err = resolve(&c, &env(), Some(r#"max_message_size_bytes = 0"#)).unwrap_err();
        assert!(err.to_string().contains("max_message_size_bytes"));
        assert!(matches!(err, CliError::Config(_)));
    }

    #[test]
    fn mutually_exclusive_flags_fail() {
        let mut c = cli();
        c.name = Some("n".into());
        c.edge_url = Some("ws://example.com".into());
        c.token = Some("t".into());
        c.reconnect = true;
        c.no_reconnect = true;
        let err = resolve(&c, &env(), None).unwrap_err();
        assert!(err.to_string().contains("mutually exclusive"));
        assert!(matches!(err, CliError::Config(_)));
    }

    #[test]
    fn no_reconnect_wins_over_reconnect_on_reject() {
        let mut c = cli();
        c.name = Some("n".into());
        c.edge_url = Some("ws://example.com".into());
        c.token = Some("t".into());
        c.no_reconnect = true;
        c.reconnect_on_reject = true;
        let r = resolve(&c, &env(), None).unwrap();
        assert!(!r.remote.reconnect.enabled);
        assert!(!r.remote.reconnect.on_reject);
    }

    #[test]
    fn debug_redacts_token() {
        let mut c = cli();
        c.name = Some("n".into());
        c.edge_url = Some("ws://example.com".into());
        c.token = Some("secret-token".into());
        let r = resolve(&c, &env(), None).unwrap();
        let debug = format!("{r:?}");
        assert!(!debug.contains("secret-token"));
        assert!(debug.contains("<redacted>"));
    }

    #[test]
    fn trailing_slash_stripped_from_edge_url() {
        let mut c = cli();
        c.name = Some("n".into());
        c.edge_url = Some("ws://example.com//".into());
        c.token = Some("t".into());
        let r = resolve(&c, &env(), None).unwrap();
        assert_eq!(r.edge_url, "ws://example.com");
    }

    fn complete_cli() -> Cli {
        let mut c = cli();
        c.name = Some("n".into());
        c.edge_url = Some("ws://example.com".into());
        c.token = Some("t".into());
        c
    }

    #[test]
    fn malformed_toml_is_config_error() {
        let err = resolve(&complete_cli(), &env(), Some("no_reconnect = ")).unwrap_err();
        assert!(matches!(err, CliError::Config(_)), "{err}");
    }

    #[test]
    fn mistyped_toml_key_is_config_error() {
        let err = resolve(&complete_cli(), &env(), Some("no_reconect = true")).unwrap_err();
        assert!(matches!(err, CliError::Config(_)), "{err}");
    }

    #[test]
    fn edge_url_must_parse_with_host() {
        for bad in ["ws://", "ws://exa mple.com", "wss:example.com"] {
            let mut c = complete_cli();
            c.edge_url = Some(bad.into());
            let err = resolve(&c, &env(), None).unwrap_err();
            assert!(matches!(err, CliError::Config(_)), "{bad}: {err}");
        }
    }
}
