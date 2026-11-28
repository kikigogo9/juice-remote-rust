//! Operational errors for the async remote client.
//!
//! Task failures (unknown type, validation, handler error/panic) are
//! **never** `RemoteError` — they are `TaskError` → error result frames, and
//! the channel stays up. Only transport, protocol, authentication, or
//! shutdown events produce a `RemoteError`.

use thiserror::Error;

/// Operational error for the remote client.
#[derive(Debug, Error)]
pub enum RemoteError {
    /// Juice rejected the edge token (HTTP 403).
    #[error("Juice rejected the edge token (HTTP 403)")]
    Unauthorized,
    /// Juice rejected the announced remote name.
    #[error("Juice rejected remote {name}: {reason}")]
    Rejected {
        /// The announced name that was rejected.
        name: String,
        /// The server's rejection reason.
        reason: String,
    },
    /// Connection closed before acknowledgement.
    #[error("connection closed before acknowledgement")]
    ClosedBeforeAck,
    /// Reverse channel closed with the given reason.
    #[error("reverse channel closed: {0}")]
    Disconnected(String),
    /// WebSocket transport error.
    #[error("websocket: {0}")]
    Websocket(#[from] tokio_tungstenite::tungstenite::Error),
    /// Invalid HTTP request.
    #[error("invalid HTTP request: {0}")]
    Request(#[from] http::Error),
    /// Reverse channel protocol error.
    #[error("reverse channel protocol error: {0}")]
    Protocol(String),
    /// JSON serialization/deserialization error.
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
}
