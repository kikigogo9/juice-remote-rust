//! Example: app-owned `instrument-remote` executable using the
//! `juice_remote_cli` adapter.
//!
//! The application owns `main()`, task types, handler registration, and error
//! reporting. The CLI adapter owns argument parsing, config resolution,
//! tracing, and Ctrl-C wiring.
//!
//! Run with:
//!
//! ```sh
//! cargo run --example instrument-remote -- \
//!   --name instrument-remote \
//!   --edge-url ws://127.0.0.1:8888 \
//!   --token <token>
//! ```

use juice_remote::remote::RemoteService;
use juice_remote_core::task::Task;
use serde::Deserialize;
use std::process::ExitCode;

/// Payload of a `Ping` task.
#[derive(Debug, Deserialize)]
struct Ping {
    message: String,
}

impl Task for Ping {
    fn type_name() -> &'static str {
        "Ping"
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let config = match juice_remote_cli::load() {
        Ok(config) => config,
        Err(error) => {
            eprintln!("{error}");
            return error.exit_code();
        }
    };

    let mut service =
        RemoteService::new(config.name, config.edge_url, config.token).with_config(config.remote);

    if let Err(error) =
        service.register::<Ping, _>(|task| Ok(serde_json::json!({ "message": task.message })))
    {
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
