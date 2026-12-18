//! Events transport: publish and subscribe over the Juice edge.
//!
//! Two routes (appendix §4.4 / §3.3):
//! - `/hub/pub` — publish one bus event: open → exactly one binary multipart
//!   frame `[topic, event_json]` → close. One fresh connection per publish
//!   (parity with Python's per-publish WS).
//! - `/hub/sub` — long-lived bus stream. The server forwards all bus frames;
//!   the subscriber filters client-side by topic prefix and reconnects
//!   transparently when the connection drops. Subscriptions persist across
//!   reconnects.

use crate::error::RemoteError;
use crate::ws::{Socket, connect};
use futures::{SinkExt, StreamExt};
use juice_remote_core::multipart::{decode, encode};
use juice_remote_core::topic::{check_subscription_ambiguity, topic_matches, zmq_topic};
use std::collections::HashMap;
use tokio_tungstenite::tungstenite::Message;

/// One publish = one connection: connect `/hub/pub`, send ONE binary
/// multipart frame `[topic, event_json]`, close.
pub struct Publisher {
    edge_url: String,
    token: String,
    max_message_size: usize,
}

impl Publisher {
    /// Create a new publisher for the given edge URL and token.
    pub fn new(edge_url: String, token: String, max_message_size: usize) -> Self {
        Self {
            edge_url: edge_url.trim_end_matches('/').to_string(),
            token,
            max_message_size,
        }
    }

    /// Publish `event_json` on topic `topic_bytes`. Opens a fresh WebSocket
    /// to `/hub/pub`, sends exactly one binary multipart frame
    /// `[topic, event_json]`, then closes.
    ///
    /// # Errors
    ///
    /// Returns `RemoteError` on auth/transport failure or if the frame cannot
    /// be sent.
    #[allow(clippy::result_large_err)]
    pub async fn publish(&self, topic_bytes: &[u8], event_json: &[u8]) -> Result<(), RemoteError> {
        let mut socket = connect(
            &self.edge_url,
            "/hub/pub",
            &self.token,
            self.max_message_size,
        )
        .await?;
        let frame = encode(&[topic_bytes, event_json]);
        socket
            .send(Message::Binary(frame))
            .await
            .map_err(RemoteError::Websocket)?;
        socket.close(None).await.map_err(RemoteError::Websocket)?;
        Ok(())
    }
}

/// A bus event: a serializable payload with a stable wire name.
pub trait Event: serde::Serialize + Send + 'static {
    /// Wire name (Python `Event.name()`).
    fn name() -> &'static str;
    /// Optional topic filter; default `None`. Not used at subscription time
    /// (no instance is available there); subscriptions match the `name.` prefix
    /// which also covers `name.anything.`.
    fn topic(&self) -> Option<String> {
        let _ = self;
        None
    }
    /// The event as one JSON string (no name field; the name travels in the
    /// topic part).
    ///
    /// # Panics
    ///
    /// Panics if the event is not serializable (should not happen for `T:
    /// Serialize`).
    #[allow(clippy::expect_used)]
    fn to_json(&self) -> String {
        serde_json::to_string(self).expect("event is serializable")
    }
}

/// Error for the subscriber.
#[derive(Debug, thiserror::Error)]
pub enum SubError {
    /// Ambiguous subscription prefix detected.
    #[error("ambiguous subscription prefix: {0}")]
    AmbiguousPrefix(String),
    /// Underlying remote error.
    #[error("remote error: {0}")]
    Remote(#[from] RemoteError),
}

/// Subscriber: read `/hub/sub` until a frame matches a registered subscription.
///
/// Subscriptions are recorded before connecting and survive reconnects. The
/// connection is re-established transparently on the next `get()` after a
/// drop (lazy reconnection, no background reader task).
pub struct Subscriber {
    edge_url: String,
    token: String,
    max_message_size: usize,
    /// Registered subscriptions: topic bytes → event type name.
    subscriptions: HashMap<Vec<u8>, String>,
    conn: Option<Socket>,
}

impl Subscriber {
    /// Create a new subscriber for the given edge URL and token.
    pub fn new(edge_url: String, token: String, max_message_size: usize) -> Self {
        Self {
            edge_url: edge_url.trim_end_matches('/').to_string(),
            token,
            max_message_size,
            subscriptions: HashMap::new(),
            conn: None,
        }
    }

    /// Register a subscription for event type `T`. Rejects ambiguous name
    /// prefixes before any connection is made.
    ///
    /// # Errors
    ///
    /// Returns `SubError::AmbiguousPrefix` if `T::name()` is a
    /// `b"."`-delimited prefix of (or prefixed by) an already-registered
    /// name.
    #[allow(clippy::result_large_err)]
    pub fn subscribe<T: Event>(&mut self) -> Result<(), SubError> {
        let name = T::name();

        let existing: Vec<(Vec<u8>, &str)> = self
            .subscriptions
            .iter()
            .map(|(k, v)| (k.clone(), v.as_str()))
            .collect();
        check_subscription_ambiguity(&existing, name)
            .map_err(|e| SubError::AmbiguousPrefix(format!("{e}")))?;

        let topic_bytes = zmq_topic(name, None);
        self.subscriptions.insert(topic_bytes, name.to_string());
        Ok(())
    }

    /// Read frames until one addressed to `T` (topic `T::name().` or
    /// `T::name().<topic>.`) arrives, then decode it as `T`. Frames for other
    /// event types are skipped. Transparently reconnects when an established
    /// connection drops; subscriptions persist.
    ///
    /// # Errors
    ///
    /// Returns `RemoteError::Protocol` if `T` was never subscribed or a
    /// matching frame carries invalid event JSON, and the connect error
    /// (`Unauthorized`, `Websocket`, …) if (re)connecting fails.
    #[allow(clippy::result_large_err)]
    pub async fn get<T: Event + for<'de> serde::Deserialize<'de>>(
        &mut self,
    ) -> Result<T, RemoteError> {
        let name = T::name();
        if !self.subscriptions.values().any(|n| n == name) {
            return Err(RemoteError::Protocol(format!(
                "get::<{name}>() called without subscribing to {name}"
            )));
        }
        loop {
            let socket = match &mut self.conn {
                Some(socket) => socket,
                None => self.conn.insert(
                    connect(
                        &self.edge_url,
                        "/hub/sub",
                        &self.token,
                        self.max_message_size,
                    )
                    .await?,
                ),
            };
            match next_matching::<T>(socket, name).await {
                // Transparent reconnect: drop the connection and retry.
                Err(RemoteError::Disconnected(_) | RemoteError::Websocket(_)) => self.conn = None,
                other => return other,
            }
        }
    }

    /// Close the current connection (if any).
    pub fn close(&mut self) {
        self.conn = None;
    }
}

/// Read `socket` until a frame addressed to event type `name` arrives and
/// decode its body as `T`.
#[allow(clippy::result_large_err)]
async fn next_matching<T: for<'de> serde::Deserialize<'de>>(
    socket: &mut Socket,
    name: &str,
) -> Result<T, RemoteError> {
    while let Some(message) = socket.next().await {
        match message.map_err(RemoteError::Websocket)? {
            Message::Binary(bytes) => {
                // Truncated/malformed multipart, empty frame, unmatched topic,
                // or no event body: skip.
                let Ok(parts) = decode(&bytes) else { continue };
                let [topic, body, ..] = parts.as_slice() else {
                    continue;
                };
                if !topic_matches(topic, name) {
                    continue;
                }
                return serde_json::from_slice(body)
                    .map_err(|e| RemoteError::Protocol(format!("invalid event JSON: {e}")));
            }
            // Stray text frames ignored. Tungstenite flushes the automatic
            // Pong for a Ping during the next read.
            Message::Text(_) | Message::Ping(_) | Message::Pong(_) | Message::Frame(_) => {}
            Message::Close(_) => return Err(RemoteError::Disconnected("server closed".into())),
        }
    }
    Err(RemoteError::Disconnected("stream ended".into()))
}

impl Drop for Subscriber {
    fn drop(&mut self) {
        self.close();
    }
}
