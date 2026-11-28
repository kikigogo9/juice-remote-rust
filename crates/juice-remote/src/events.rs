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
            edge_url,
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
            edge_url,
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

    /// Read frames until one matches a registered subscription, then decode
    /// it as `T`. Transparently reconnects on connection drop; subscriptions
    /// persist.
    ///
    /// # Errors
    ///
    /// Returns `RemoteError` on auth/transport failure, or `RemoteError::Disconnected`
    /// if the connection closes without a matching frame.
    #[allow(clippy::result_large_err)]
    pub async fn get<T: Event + for<'de> serde::Deserialize<'de>>(
        &mut self,
    ) -> Result<T, RemoteError> {
        loop {
            match self.next_matching::<T>().await {
                Ok(event) => return Ok(event),
                // Transparent reconnect: drop the connection and retry.
                Err(RemoteError::Disconnected(_)) | Err(RemoteError::Websocket(_)) => {
                    self.conn = None;
                    continue;
                }
                Err(e) => return Err(e),
            }
        }
    }

    #[allow(clippy::result_large_err)]
    async fn next_matching<T: Event + for<'de> serde::Deserialize<'de>>(
        &mut self,
    ) -> Result<T, RemoteError> {
        // Subscriptions don't change mid-get; snapshot before the mutable
        // socket borrow below.
        let subs: Vec<(Vec<u8>, String)> = self.subscriptions.clone().into_iter().collect();
        let socket = self.ensure_connected().await?;
        // WebSocketStream is itself a Stream; no split needed for read-only use.
        futures::pin_mut!(socket);
        while let Some(message) = socket.next().await {
            let message = message.map_err(RemoteError::Websocket)?;
            match message {
                Message::Binary(bytes) => {
                    let parts = match decode(&bytes) {
                        Ok(p) => p,
                        Err(_) => continue, // truncated/malformed multipart: skip
                    };
                    if parts.is_empty() {
                        continue; // empty frame: skip
                    }
                    let topic = parts[0];
                    let matched = subs.iter().find(|(_, name)| topic_matches(topic, name));
                    let Some(_matched) = matched else {
                        continue; // unmatched topic: skip
                    };
                    if parts.len() < 2 {
                        continue; // no event body: skip
                    }
                    let event: T = serde_json::from_slice(parts[1])
                        .map_err(|e| RemoteError::Protocol(format!("invalid event JSON: {e}")))?;
                    return Ok(event);
                }
                Message::Text(_) => continue, // stray text frames ignored
                Message::Ping(_) => {
                    // Tungstenite answers Ping with a queued Pong on the next
                    // write/flush; read-only subscriber needs no action.
                }
                Message::Pong(_) => {}
                Message::Close(_) => return Err(RemoteError::Disconnected("server closed".into())),
                Message::Frame(_) => continue,
            }
        }
        Err(RemoteError::Disconnected("stream ended".into()))
    }

    #[allow(clippy::result_large_err, clippy::expect_used)]
    async fn ensure_connected(&mut self) -> Result<&mut Socket, RemoteError> {
        if self.conn.is_none() {
            let socket = connect(
                &self.edge_url,
                "/hub/sub",
                &self.token,
                self.max_message_size,
            )
            .await?;
            self.conn = Some(socket);
        }
        Ok(self.conn.as_mut().expect("socket just set"))
    }

    /// Close the current connection (if any).
    pub fn close(&mut self) {
        self.conn = None;
    }
}

impl Drop for Subscriber {
    fn drop(&mut self) {
        self.close();
    }
}
