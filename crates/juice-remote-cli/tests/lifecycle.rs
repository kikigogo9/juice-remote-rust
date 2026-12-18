//! Integration tests for the CLI lifecycle adapter against a local mock edge.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use futures::{SinkExt, StreamExt};
use juice_remote::config::ReconnectConfig;
use juice_remote::config::RemoteConfig;
use juice_remote::remote::RemoteService;
use juice_remote_cli::CliError;
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

/// Start a minimal mock edge that accepts any token/name, then closes after
/// the first acknowledgement.
async fn mock_edge() -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let _ = ws.next().await; // announcement
        let _ = ws.send(Message::Text(r#"{"accepted":true}"#.into())).await;
        let _ = ws.close(None).await;
    });
    (format!("ws://{address}"), handle)
}

#[tokio::test]
async fn ctrl_c_graceful_shutdown() {
    let (url, _server) = mock_edge().await;

    let mut service = RemoteService::new("test-remote", &url, "tok");
    service
        .register::<Ping, _>(|_| Ok(serde_json::json!({})))
        .unwrap();

    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();
    let handle = tokio::spawn(async move { service.run(shutdown).await });

    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    shutdown_clone.cancel();

    handle.await.unwrap().unwrap();
}

#[tokio::test]
async fn terminal_error_mapped_to_runtime() {
    // A service that can never connect returns a terminal runtime error when
    // reconnect is disabled.
    let mut service =
        RemoteService::new("test-remote", "ws://127.0.0.1:1", "tok").with_config(RemoteConfig {
            reconnect: ReconnectConfig {
                enabled: false,
                ..Default::default()
            },
            ..Default::default()
        });
    service
        .register::<Ping, _>(|_| Ok(serde_json::json!({})))
        .unwrap();

    let result = juice_remote_cli::run(service).await;
    assert!(matches!(result, Err(CliError::Runtime(_))));
}

#[derive(Debug, serde::Deserialize)]
struct Ping {
    #[allow(dead_code)]
    message: String,
}

impl juice_remote_core::task::Task for Ping {
    fn type_name() -> &'static str {
        "Ping"
    }
}
