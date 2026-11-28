//! Example: a Juice remote with async handlers and error propagation.
//!
//! Handles two task types:
//! - `ReadTemperature`: an async task that "reads a temperature" after an
//!   artificial delay, returning the reading.
//! - `FailTask`: always returns an error result to the server.
//!
//! Run with:
//!
//! ```sh
//! cargo run --example heaters --name heaters-remote --edge-url ws://127.0.0.1:8888 --token <token>
//! ```

use juice_remote::remote::RemoteService;
use juice_remote_core::task::{Task, TaskError};
use serde::Deserialize;
use tokio_util::sync::CancellationToken;

/// Payload of a `ReadTemperature` task.
#[derive(Debug, Deserialize)]
struct ReadTemperature {
    sensor_id: String,
}

impl Task for ReadTemperature {
    fn type_name() -> &'static str {
        "ReadTemperature"
    }
}

/// Payload of a `FailTask` task.
#[derive(Debug, Deserialize)]
struct FailTask {
    reason: String,
}

impl Task for FailTask {
    fn type_name() -> &'static str {
        "FailTask"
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

    // Async handler: simulates an instrument read with an artificial delay.
    remote.register_async::<ReadTemperature, _, _>(|task| {
        let sensor_id = task.sensor_id.clone();
        async move {
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            Ok(serde_json::json!({
                "sensor_id": sensor_id,
                "temperature_c": 21.5,
                "unit": "celsius"
            }))
        }
    })?;

    // Handler that always returns an error result.
    remote.register_async::<FailTask, _, _>(|task| {
        let reason = task.reason.clone();
        async move {
            Err(TaskError {
                ename: "InstrumentError".into(),
                evalue: format!("{reason} (simulated instrument failure)"),
                traceback: "".into(),
            })
        }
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
