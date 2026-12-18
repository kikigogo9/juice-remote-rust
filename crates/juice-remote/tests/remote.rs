//! Minimal handshake test against a raw WebSocket server.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use futures::{SinkExt, StreamExt};
use juice_remote::RemoteError;
use juice_remote::config::{ReconnectConfig, RemoteConfig};
use juice_remote::remote::RemoteService;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn test_connection() {
    // Start a local TCP server on a random available port.
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();

    let address = listener.local_addr().unwrap();

    // Start the mock Juice server.
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();

        // Upgrade the TCP connection to WebSocket.
        let mut ws = accept_async(stream).await.unwrap();

        // Read the announcement from the client.
        let msg = ws.next().await.unwrap().unwrap();

        match msg {
            Message::Text(text) => {
                let announcement: serde_json::Value = serde_json::from_str(text.as_str()).unwrap();
                assert_eq!(announcement["name"], "test-remote");
            }
            other => panic!("Expected announcement, got {other:?}"),
        }

        // Accept the remote.
        ws.send(Message::Text(r#"{"accepted":true}"#.into()))
            .await
            .unwrap();

        // Close the connection so the client can test disconnect handling.
        ws.close(None).await.unwrap();
    });

    // Your actual client.
    let remote = RemoteService::new("test-remote", format!("ws://{address}"), "test-token");

    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();

    // Cancel shutdown after a short delay so the client's reconnect loop
    // stops and run() returns Ok(()) (M7: shutdown ends the reconnect loop).
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        shutdown_clone.cancel();
    });

    remote.run(shutdown).await.unwrap();

    server.await.unwrap();
}

/// A server that acknowledges and then stops reading never answers the
/// client's keepalive Ping; the client must give up after `ping_timeout`
/// instead of hanging on a half-open connection.
#[tokio::test]
async fn keepalive_detects_unresponsive_server() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let _announcement = ws.next().await;
        ws.send(Message::Text(r#"{"accepted":true}"#.into()))
            .await
            .unwrap();
        // Hold the socket open without reading: no Pong is ever sent.
        tokio::time::sleep(std::time::Duration::from_secs(5)).await;
        drop(ws);
    });

    let config = RemoteConfig {
        ping_interval: Duration::from_millis(100),
        ping_timeout: Duration::from_millis(200),
        reconnect: ReconnectConfig {
            enabled: false,
            on_reject: false,
        },
        ..Default::default()
    };
    let remote =
        RemoteService::new("test-remote", format!("ws://{address}"), "tok").with_config(config);

    let result = tokio::time::timeout(Duration::from_secs(3), remote.run(CancellationToken::new()))
        .await
        .expect("client must not hang on an unresponsive server");
    match result {
        Err(RemoteError::Disconnected(reason)) => assert!(reason.contains("pong"), "{reason}"),
        other => panic!("expected ping-timeout disconnect, got {other:?}"),
    }

    server.abort();
}
