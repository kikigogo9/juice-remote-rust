use thiserror::Error;

#[derive(Debug, Error)]
pub enum RemoteError {
    #[error("Juice rejected the edge token (HTTP 403)")]
    Unauthorized,
    #[error("Juice rejected remote {name}: {reason}")]
    Rejected { name: String, reason: String },
    #[error("connection closed before acknowledgement")]
    ClosedBeforeAck,
    #[error("reverse channel closed: {0}")]
    Disconnected(String),
    #[error("websocket: {0}")]
    Websocket(#[from] tokio_tungstenite::tungstenite::Error),
    #[error("invalid HTTP request: {0}")]
    Request(#[from] http::Error),
    #[error("reverse channel protocol error: {0}")]
    Protocol(String),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
}
