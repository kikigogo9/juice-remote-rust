//! Mock Juice edge for M6/M8 integration tests.
//!
//! A tokio-tungstenite WebSocket server implementing the documented server
//! behaviours: token auth on upgrade, announcement accept/reject, task pushes,
//! ping frames, controlled close, and frame recording in both directions.
//! Also supports pushing binary multipart frames for the events routes.

use futures::{SinkExt, StreamExt};
use http::StatusCode;
use juice_remote_core::frame::Ack;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::handshake::server::{ErrorResponse, Response},
};
use tracing::{error, info};

/// Shared mock state recorded during a connection.
#[derive(Debug, Default, Clone)]
pub struct MockState {
    /// Frames received from the client, in order.
    pub incoming: Arc<Mutex<VecDeque<String>>>,
    /// Binary frames received from the client, in order.
    pub incoming_binary: Arc<Mutex<VecDeque<Vec<u8>>>>,
    /// Frames sent to the client, in order.
    pub outgoing: Arc<Mutex<VecDeque<String>>>,
    /// Token required during the HTTP upgrade (None = accept any token).
    pub expected_token: Option<String>,
    /// Whether to accept the announced remote name.
    pub accept_name: bool,
    /// Rejection reason sent when `accept_name` is false.
    pub reject_reason: String,
    /// Whether to close right after the first accepted acknowledgement.
    pub close_after_ack: bool,
    /// Number of accepted acknowledgements sent (used to close only once).
    pub acks_sent: Arc<Mutex<usize>>,
    /// Reject this many announcements globally, then accept subsequent ones.
    /// Used by the reconnect-on-reject M7 test.
    pub reject_remaining: Arc<Mutex<usize>>,
}

impl MockState {
    #[allow(dead_code)]
    pub fn new() -> Self {
        Self::default()
    }

    #[allow(dead_code)]
    pub fn incoming_count(&self) -> usize {
        self.incoming.lock().unwrap().len()
    }

    #[allow(dead_code)]
    pub fn outgoing_count(&self) -> usize {
        self.outgoing.lock().unwrap().len()
    }

    #[allow(dead_code)]
    pub fn last_incoming(&self) -> Option<String> {
        self.incoming.lock().unwrap().back().cloned()
    }

    #[allow(dead_code)]
    pub fn last_outgoing(&self) -> Option<String> {
        self.outgoing.lock().unwrap().back().cloned()
    }

    /// Record a frame received from the client.
    pub fn record_incoming(&self, frame: &str) {
        self.incoming.lock().unwrap().push_back(frame.to_string());
    }

    /// Record a binary frame received from the client.
    pub fn record_incoming_binary(&self, bytes: &[u8]) {
        self.incoming_binary
            .lock()
            .unwrap()
            .push_back(bytes.to_vec());
    }

    /// Record a frame sent to the client.
    pub fn record_outgoing(&self, frame: &str) {
        self.outgoing.lock().unwrap().push_back(frame.to_string());
    }
}

/// A handle to push frames to a connected mock edge client.
#[derive(Debug, Clone)]
pub struct MockPusher {
    tx: mpsc::UnboundedSender<String>,
    /// Optional binary frames pushed to the client (events route).
    #[allow(dead_code)]
    bin_tx: Option<mpsc::UnboundedSender<Vec<u8>>>,
}

impl MockPusher {
    pub fn push(&self, frame: String) {
        let _ = self.tx.send(frame);
    }

    /// Push a binary multipart frame to the connected client.
    #[allow(dead_code)]
    pub fn push_binary(&self, bytes: Vec<u8>) {
        if let Some(tx) = &self.bin_tx {
            let _ = tx.send(bytes);
        }
    }
}

/// Per-connection registration so tests can push frames to the live client.
#[derive(Debug, Default, Clone)]
pub struct ConnectionRegistry {
    /// The latest connection's pusher.
    pub pusher: Arc<Mutex<Option<MockPusher>>>,
}

impl ConnectionRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn register(&self, pusher: MockPusher) {
        *self.pusher.lock().unwrap() = Some(pusher);
    }

    pub fn push_to_latest(&self, frame: String) {
        if let Some(pusher) = &*self.pusher.lock().unwrap() {
            pusher.push(frame);
        }
    }

    #[allow(dead_code)]
    pub fn push_binary_to_latest(&self, bytes: Vec<u8>) {
        if let Some(pusher) = &*self.pusher.lock().unwrap() {
            pusher.push_binary(bytes);
        }
    }
}

/// A mock edge server bound to an ephemeral port.
pub struct MockEdge {
    pub url: String,
    pub state: Arc<MockState>,
    pub connections: ConnectionRegistry,
    _server_handle: Option<tokio::task::JoinHandle<()>>,
}

impl MockEdge {
    /// Bind to `127.0.0.1:0` and start accepting connections.
    pub async fn spawn(state: Arc<MockState>, connections: ConnectionRegistry) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let _addr = listener.local_addr().unwrap();
        let url = format!("ws://{}", _addr);

        let state_clone = state.clone();
        let conns = connections.clone();
        let handle = tokio::spawn(async move {
            loop {
                match listener.accept().await {
                    Ok((stream, _peer)) => {
                        let state = state_clone.clone();
                        let conns = conns.clone();
                        tokio::spawn(async move {
                            if let Err(e) = handle_connection(stream, state, conns).await {
                                error!("mock edge connection error: {e}");
                            }
                        });
                    }
                    Err(e) => {
                        error!("mock edge accept error: {e}");
                        break;
                    }
                }
            }
        });

        Self {
            url,
            state,
            connections,
            _server_handle: Some(handle),
        }
    }

    /// Push a text frame to the latest connected client.
    pub fn push(&self, frame: String) {
        self.connections.push_to_latest(frame);
    }

    #[allow(dead_code)]
    pub fn push_binary(&self, bytes: Vec<u8>) {
        self.connections.push_binary_to_latest(bytes);
    }
}

/// Handle one WebSocket connection from a Juice remote client.
///
/// The connection stays open until the client sends a Close frame or the
/// underlying stream ends. Frames pushed by tests (via `MockPusher`) are
/// interleaved with inbound frames from the client.
async fn handle_connection(
    stream: tokio::net::TcpStream,
    state: Arc<MockState>,
    connections: ConnectionRegistry,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let expected_token = state.expected_token.clone();

    // Inspect headers during the handshake so we can reject bad tokens with 403.
    // `ErrorResponse` is Tungstenite's callback error type; its size is not ours.
    #[allow(clippy::result_large_err)]
    let callback = move |request: &http::Request<()>, mut response: Response| {
        let token = request
            .headers()
            .get("X-Juice-Edge-Token")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());

        match &expected_token {
            Some(expected) if token.as_deref() != Some(expected) => {
                *response.status_mut() = StatusCode::FORBIDDEN;
                let err_response: ErrorResponse = http::Response::builder()
                    .status(StatusCode::FORBIDDEN)
                    .body(Some("invalid token".into()))
                    .unwrap();
                Err(err_response)
            }
            _ => Ok(response),
        }
    };

    let mut ws_stream = accept_hdr_async(stream, callback).await?;
    info!("mock edge: WebSocket upgrade accepted");

    // Channel for pushing frames from the test to this connection.
    let (tx, mut rx) = mpsc::unbounded_channel::<String>();
    let (bin_tx, mut bin_rx) = mpsc::unbounded_channel::<Vec<u8>>();
    connections.register(MockPusher {
        tx,
        bin_tx: Some(bin_tx),
    });

    loop {
        tokio::select! {
            Some(frame) = rx.recv() => {
                state.record_outgoing(&frame);
                ws_stream.send(Message::Text(frame)).await?;
            }
            Some(bytes) = bin_rx.recv() => {
                ws_stream.send(Message::Binary(bytes)).await?;
            }
            msg = ws_stream.next() => match msg {
                Some(Ok(Message::Text(text))) => {
                    state.record_incoming(&text);
                    info!("mock edge <- {text}");

                    if let Ok(value) = serde_json::from_str::<serde_json::Value>(&text)
                        && value.get("name").is_some()
                    {
                            // Reject exactly `reject_remaining` announcements
                            // globally, then accept all subsequent ones.
                            let should_reject = {
                                let mut guard = state.reject_remaining.lock().unwrap();
                                if *guard > 0 {
                                    *guard -= 1;
                                    true
                                } else {
                                    false
                                }
                            };

                            let ack = if should_reject {
                                Ack {
                                    accepted: false,
                                    error: Some(state.reject_reason.clone()),
                                }
                            } else if state.accept_name {
                                Ack { accepted: true, error: None }
                            } else {
                                Ack {
                                    accepted: false,
                                    error: Some(state.reject_reason.clone()),
                                }
                            };
                            let ack_json = serde_json::to_string(&ack).unwrap();
                            state.record_outgoing(&ack_json);
                            ws_stream.send(Message::Text(ack_json)).await?;

                            if state.close_after_ack && ack.accepted {
                                let should_close = {
                                    let mut guard = state.acks_sent.lock().unwrap();
                                    if *guard == 0 {
                                        *guard += 1;
                                        true
                                    } else {
                                        false
                                    }
                                };
                                if should_close {
                                    ws_stream.close(None).await?;
                                    return Ok(());
                                }
                            }
                    }
                }
                Some(Ok(Message::Binary(bytes))) => {
                    state.record_incoming_binary(&bytes);
                }
                Some(Ok(Message::Ping(_))) => {}
                Some(Ok(Message::Pong(_))) => {}
                Some(Ok(Message::Close(_))) => return Ok(()),
                Some(Ok(Message::Frame(_))) => {}
                Some(Err(e)) => return Err(e.into()),
                None => break,
            }
        }
    }

    Ok(())
}

mod tests {
    use super::*;
    use tokio_tungstenite::tungstenite::client::ClientRequestBuilder;

    #[tokio::test]
    async fn accepts_good_token_and_announcement() {
        let state = Arc::new(MockState {
            expected_token: Some("tok".into()),
            accept_name: true,
            ..Default::default()
        });
        let connections = ConnectionRegistry::new();
        let mock = MockEdge::spawn(state.clone(), connections).await;

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let uri: http::Uri = format!("{}/hub/tasks", mock.url).parse().unwrap();
        let builder = ClientRequestBuilder::new(uri).with_header("X-Juice-Edge-Token", "tok");

        let (mut ws, _resp) = tokio_tungstenite::connect_async(builder).await.unwrap();

        ws.send(Message::Text(r#"{"name":"test-remote"}"#.into()))
            .await
            .unwrap();

        let msg = ws.next().await.unwrap().unwrap();
        match msg {
            Message::Text(text) => {
                let ack: Ack = serde_json::from_str(text.as_str()).unwrap();
                assert!(ack.accepted);
            }
            other => panic!("expected ack text, got {other:?}"),
        }

        ws.close(None).await.unwrap();
    }

    #[tokio::test]
    async fn rejects_bad_token() {
        let state = Arc::new(MockState {
            expected_token: Some("tok".into()),
            accept_name: true,
            ..Default::default()
        });
        let connections = ConnectionRegistry::new();
        let mock = MockEdge::spawn(state.clone(), connections).await;

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        let uri: http::Uri = format!("{}/hub/tasks", mock.url).parse().unwrap();
        let builder = ClientRequestBuilder::new(uri).with_header("X-Juice-Edge-Token", "bad");

        let result = tokio_tungstenite::connect_async(builder).await;
        assert!(result.is_err());
    }
}
