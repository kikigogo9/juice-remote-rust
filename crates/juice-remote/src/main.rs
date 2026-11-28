//! Juice remote binary entry point.
//!
//! Parses CLI flags, loads config, registers the `Ping` task handler, and runs
//! the remote client until shutdown.

use clap::Parser;
use std::error::Error;
use tokio_util::sync::CancellationToken;

use juice_remote::config::{Cli, MissingConfig, RemoteConfig};
use juice_remote::remote::RemoteService;
use juice_remote_core::task::Task;

#[derive(Debug, serde::Deserialize)]
struct Ping {
    message: String,
}

impl Task for Ping {
    fn type_name() -> &'static str {
        "Ping"
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    dotenvy::dotenv().ok();

    let cli = Cli::parse();
    let file = std::fs::read_to_string("remote.toml").ok();
    let resolved = RemoteConfig::resolve(&cli, file.as_deref()).map_err(|e: MissingConfig| {
        eprintln!("{e}");
        std::process::exit(2);
    })?;

    let mut remote = RemoteService::new(resolved.name, resolved.edge_url, resolved.api_token);

    remote.register::<Ping, _>(|task| {
        println!("Received: {}", task.message);

        Ok(serde_json::json!({
            "message": task.message
        }))
    })?;

    let shutdown = CancellationToken::new();
    let shutdown_signal = shutdown.clone();

    tokio::spawn(async move {
        if tokio::signal::ctrl_c().await.is_ok() {
            println!("Shutting down...");
            shutdown_signal.cancel();
        }
    });

    println!("Connecting to Juice...");
    remote.run(shutdown).await?;
    println!("Disconnected.");

    Ok(())
}
