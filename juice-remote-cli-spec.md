# Spec: `juice-remote` CLI integration and application API

> **Status:** Proposed design for v0.1  
> **Basis:** `SPEC(3).md` (protocol, task registry, `RemoteService`, reconnect policy, and config requirements).  
> **Purpose:** Define the smallest stable boundary between a Rust remote application, the `juice-remote` library, and command-line configuration.

## 1. Decision

The CLI is an **adapter for an application-owned executable**, not a generic task runner.

Task handlers are Rust code registered in `Registry`. A standalone `juice-remote` binary cannot execute an application's handlers unless it adds a dynamic plugin system. A plugin system is out of scope for v0.1.

Therefore:

- The application owns `main()`, its task types, and handler registration.
- `juice-remote` owns the Juice protocol, connections, reconnecting, dispatch, and events API.
- An optional `juice-remote-cli` support crate owns argument parsing, local configuration resolution, logging setup, and Ctrl-C wiring.
- The executable name belongs to the application, for example `instrument-remote`; do not ship a generic `juice-remote` executable that has no handlers to run.

## 2. Scope

### In scope

- Start one compiled remote application.
- Resolve connection identity and runtime options from CLI, environment, and an optional TOML file.
- Register the application's compiled task handlers through the existing library API.
- Run until Ctrl-C or a terminal runtime error.
- Preserve the existing reconnect and graceful-shutdown behavior.

### Out of scope

- Dynamic task/plugin loading or scripting.
- Commands to register, inspect, or mutate tasks at runtime.
- A CLI for the Juice server's `remote-services.toml` allowlist. That file remains server-owned.
- CLI commands for event publish/subscribe. Events remain typed Rust APIs.
- A management daemon, background service installer, health server, or interactive shell.
- New wire-protocol behavior or server-side changes.

## 3. Package and dependency boundaries

```text
instrument-remote (application binary)
    ├── juice-remote-cli (optional CLI adapter)
    │       └── juice-remote
    │               └── juice-remote-core
    └── juice-remote (task registration and service API)
            └── juice-remote-core
```

| Package | Owns | Must not own |
|---|---|---|
| `juice-remote-core` | Protocol data, multipart codec, task traits, registry, pure validation | Tokio, WebSockets, CLI, process environment, filesystem |
| `juice-remote` | `RemoteService`, transport, reconnect, dispatch, publisher/subscriber, runtime config | clap, reading `.env`, reading TOML, process exit, Ctrl-C policy |
| `juice-remote-cli` | clap parsing, `.env`, TOML loading, precedence, CLI diagnostics, tracing subscriber, Ctrl-C adapter | Protocol frames, WebSocket implementation, task registry internals, wire decisions |
| Application binary | Task definitions, handler registration, app-specific startup | Reimplementing transport or config precedence |

`juice-remote-cli` is an optional support **library**, not a universal executable. Applications that already have a CLI may skip it and call `RemoteService::run` directly.

Keep CLI-only dependencies (`clap`, `dotenvy`, TOML parser, and `tracing-subscriber`) out of `juice-remote-core` and the public runtime dependency surface. Add them only to `juice-remote-cli`.

## 4. Public API contract

The existing task registration API remains unchanged:

```rust
service.register::<Ping, _>(|task| Ok(json!(task.message)))?;
service.register_async::<ReadTemperature, _, _>(|task| async move {
    // application-owned work
    Ok(json!({ "temperature": 21.5 }))
})?;
```

Add one configuration application method to the runtime API:

```rust
impl RemoteService {
    pub fn with_config(self, config: RemoteConfig) -> Self;
}

#[derive(Debug, Clone)]
pub struct RemoteConfig {
    pub ping_interval: Duration,
    pub ping_timeout: Duration,
    pub max_message_size: usize,
    pub reconnect: ReconnectConfig,
}

#[derive(Debug, Clone)]
pub struct ReconnectConfig {
    pub enabled: bool,
    pub on_reject: bool,
}
```

`RemoteService::new(name, edge_url, token)` remains the constructor for compatibility. It continues to normalize trailing `/` from `edge_url`. `with_config` replaces the default runtime settings before `run()`. Defaults are 30 seconds for ping interval, 30 seconds for ping timeout, 50 MiB for maximum message size, reconnect enabled, and reconnect-on-reject disabled.

The CLI adapter exposes only two operations:

```rust
pub struct CliConfig {
    pub name: String,
    pub edge_url: String,
    pub token: String,
    pub remote: RemoteConfig,
}

/// Parse process arguments, load optional local config, and resolve precedence.
pub fn load() -> Result<CliConfig, CliError>;

/// Run the supplied application until Ctrl-C; request graceful library shutdown.
pub async fn run(service: RemoteService) -> Result<(), CliError>;

impl CliError {
    pub fn exit_code(&self) -> ExitCode;
}
```

The adapter returns configuration; it does not construct or mutate a task registry. The application remains responsible for registering handlers before calling `run`. `CliError::exit_code()` maps help/version to 0, invalid arguments/configuration to 2, and terminal runtime failures to 1. A normal Ctrl-C shutdown returns `Ok(())` from `run()` and therefore exits with 0. The adapter reports errors through `Display`; the application decides when to print them and return the code. It never calls `process::exit`.

### Application entrypoint

```rust
use std::process::ExitCode;

#[tokio::main]
async fn main() -> ExitCode {
    let config = match juice_remote_cli::load() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("{error}");
            return error.exit_code();
        }
    };

    let mut service = RemoteService::new(config.name, config.edge_url, config.token)
        .with_config(config.remote);

    if let Err(error) = register_handlers(&mut service) {
        eprintln!("{error}");
        return ExitCode::FAILURE;
    }

    match juice_remote_cli::run(service).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            error.exit_code()
        }
    }
}
```

`run()` creates the `CancellationToken`, waits for either `RemoteService::run()` to finish or Ctrl-C, and cancels/awaits the service on Ctrl-C. It must not detach the service future or abort it as the normal shutdown path.

## 5. CLI contract

The application supplies the executable name. The v0.1 interface has one long-running mode and no subcommands.

```text
instrument-remote [OPTIONS]

Options:
  --config <PATH>          Config file (default: ./remote.toml)
  --name <NAME>            Remote name
  --edge-url <URL>         Juice edge URL (ws:// or wss://)
  --token <TOKEN>          Juice edge token
  --reconnect              Enable reconnect (default)
  --no-reconnect           Disable reconnect; exit after a connection closes
  --reconnect-on-reject    Retry a rejected name using the standard backoff
  --no-reconnect-on-reject Do not retry a rejected name (default)
  -h, --help               Print help
  -V, --version            Print version
```

The first release deliberately keeps transport tuning out of the command line. Ping interval, ping timeout, and maximum message size use `RemoteConfig` defaults or TOML values. Add CLI overrides only when an operator use case justifies them. This narrows the initial interface compared with the larger flag list in M7.

The positive/negative flag pairs are mutually exclusive and preserve tri-state parsing: an omitted pair leaves the lower-precedence config value unchanged. `--no-reconnect` wins over `--reconnect-on-reject`: no connection failure or rejection is retried.

## 6. Configuration

### Sources and precedence

Resolve each setting independently in this order:

1. Explicit CLI option.
2. Process environment (including values loaded from `.env`).
3. `remote.toml`.
4. Built-in default.

Load `.env` from the current working directory only when it exists. Existing process environment variables take precedence over values in `.env`. Do not search parent directories or user home directories.

`--config PATH` selects a different TOML file. If explicitly supplied and missing/unreadable, fail. If the default `./remote.toml` does not exist, continue with environment and defaults.

### Environment variables

| Setting | Environment variable |
|---|---|
| `name` | `JUICE_REMOTE_NAME` |
| `edge_url` | `JUICE_REMOTE_EDGE_URL` |
| `token` | `JUICE_REMOTE_EDGE_TOKEN` |
| `no_reconnect` | `JUICE_REMOTE_NO_RECONNECT` |
| `reconnect_on_reject` | `JUICE_REMOTE_RECONNECT_ON_REJECT` |

Boolean environment values accept `true`/`false` only, case-insensitive. Invalid values are configuration errors; do not silently treat them as false.

### TOML shape

```toml
name = "instrument-remote"
edge_url = "wss://juice.example.org"
token = "<token>"

no_reconnect = false
reconnect_on_reject = false

# Optional runtime tuning; defaults match protocol reference values.
ping_interval_secs = 30
ping_timeout_secs = 30
max_message_size_bytes = 52428800
```

A token may be supplied in TOML for local deployments, but it is a secret: never print it, include it in debug output, or write resolved configuration back to disk. Prefer environment injection for managed deployments.

The protocol reference defines 30-second ping interval, 30-second ping timeout, and a 50 MiB maximum message size. The existing spec mentions `max_concurrent_tasks` but does not define its default or overload behavior. Do not expose that setting in the first CLI contract until the runtime policy and default are specified.

### Required values and validation

`name`, `edge_url`, and `token` are required after resolution. Report all missing values in one actionable error. Validate that:

- `name` and `token` are non-empty after trimming;
- `edge_url` parses and uses `ws` or `wss`;
- numeric runtime settings are positive and within the runtime's supported bounds.

Do not validate whether the remote name is declared by the Juice server locally; admission remains a server handshake result.

## 7. Runtime behavior and errors

- The CLI adapter does not implement reconnect. It calls `RemoteService::run`; the runtime owns the existing retry policy.
- Unauthorized credentials are terminal and are not retried.
- Rejected names are terminal by default; `--reconnect-on-reject` enables retry.
- Transient disconnects follow the runtime's exponential backoff unless `--no-reconnect` is set.
- Ctrl-C requests graceful shutdown: stop reconnecting, close the active channel cleanly, cancel in-flight handlers, await child tasks, then return success.
- A task handler error remains a task result frame. It is not promoted to a CLI process failure while the service remains healthy.
- A transport, authentication, or terminal configuration error is returned to the application entrypoint.

### Exit status

| Outcome | Exit code |
|---|---:|
| Ctrl-C / requested graceful shutdown | `0` |
| Help or version output | `0` |
| Invalid CLI arguments or invalid configuration | `2` |
| Terminal runtime error (for example unauthorized or rejected name) | `1` |

Diagnostics and tracing output go to stderr. Never log the token or a structure containing it.

## 8. Implementation plan

1. **Runtime config boundary** — finalize `RemoteConfig`, defaults, validation, and `RemoteService::with_config`. Keep config resolution out of the runtime crate.
2. **CLI config adapter** — add `juice-remote-cli`; implement clap parsing, optional `.env` loading, TOML decoding, and a pure `resolve(cli, env, file, defaults)` function.
3. **Lifecycle adapter** — implement `run(service)` with Ctrl-C cancellation and awaited graceful shutdown. Keep reconnect logic in `juice-remote`.
4. **Reference application** — convert `instrument.rs` into an app-owned `instrument-remote` example using the adapter. Keep handlers compiled into the example.
5. **Documentation** — document required credentials, config precedence, secret handling, and the difference between local `remote.toml` and server-owned `remote-services.toml`.

## 9. Required tests

### Config adapter

- Each source overrides the lower-precedence source.
- `.env` is optional and does not override an already-set process variable.
- An explicitly selected missing config file fails; an absent default file does not.
- All missing required values are reported together.
- Invalid URL, boolean, and numeric values fail with field-specific messages.
- Error and debug formatting never expose the token.

### Lifecycle adapter

- Ctrl-C causes `CancellationToken::cancel()` and awaits `RemoteService::run()` completion.
- Shutdown sends the normal close frame and waits for dispatcher/writer children to finish.
- A terminal runtime error is propagated and mapped to exit code 1.
- A task handler error does not terminate the process.

Use the existing local mock edge. Do not make live Juice access a requirement for CLI unit or integration tests.

## 10. Acceptance criteria

- An application can register sync and async handlers and start with the example entrypoint above.
- No CLI-specific dependency is required by `juice-remote-core` or the runtime crate.
- The CLI adapter does not know protocol frame shapes or WebSocket routes.
- Config precedence is deterministic, independently unit-tested, and documented.
- Ctrl-C exits cleanly on Windows and does not detach tasks.
- Existing protocol conformance tests remain unchanged and pass.
- No server-side changes and no dynamic plugin mechanism are introduced.

## 11. Decisions still required

1. **`max_concurrent_tasks`:** define the default, queue bound, and overload behavior before exposing it. The current project spec names the setting but does not define the complete policy.
2. **Config token policy:** v0.1 permits a token in `remote.toml`; deployments may choose to require environment-only secrets later.
3. **Reconnect defaults:** retain the current proposal (reconnect transient failures by default; do not retry rejection by default) and confirm with lab operators before release.
