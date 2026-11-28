use futures::{SinkExt, StreamExt};
use juice_remote::remote::RemoteService;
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
