//! Example: a Juice remote that handles `Ping` tasks by echoing the
//! `message` field back to the server.
//!
//! Configuration is read from the environment (loaded from `.env` if
//! present): `JUICE_REMOTE_NAME`, `JUICE_REMOTE_EDGE_URL`,
//! `JUICE_REMOTE_EDGE_TOKEN`.
//!
//! Run with:
//!
//! ```sh
//! cargo run --example instrument
//! ```
//!
//! The mock edge in `crates/juice-remote/tests/mock_edge/mod.rs` can be
//! used to test this end to end.

use juice_remote::remote::RemoteService;
use juice_remote_core::task::Task;
use serde::Deserialize;
use tokio_util::sync::CancellationToken;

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
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    dotenvy::dotenv().ok();

    let name = std::env::var("JUICE_REMOTE_NAME").map_err(|e| {
        Box::<dyn std::error::Error>::from(format!("missing JUICE_REMOTE_NAME: {e}"))
    })?;
    let edge_url = std::env::var("JUICE_REMOTE_EDGE_URL").map_err(|e| {
        Box::<dyn std::error::Error>::from(format!("missing JUICE_REMOTE_EDGE_URL: {e}"))
    })?;
    let api_token = std::env::var("JUICE_REMOTE_EDGE_TOKEN").map_err(|e| {
        Box::<dyn std::error::Error>::from(format!("missing JUICE_REMOTE_EDGE_TOKEN: {e}"))
    })?;

    let mut remote = RemoteService::new(name, edge_url, api_token);

    remote.register::<Ping, _>(|task| {
        println!("Received Ping: {}", task.message);
        Ok(serde_json::json!({ "message": task.message }))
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
