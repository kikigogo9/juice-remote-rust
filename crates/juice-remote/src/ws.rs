//! WebSocket connection helper.
//!
//! `ws://` and `wss://` connections use different underlying streams. Uses the
//! type returned by `tokio-tungstenite::connect_async`.

use http::Uri;
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::client::{ClientRequestBuilder, IntoClientRequest};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream};

use crate::error::RemoteError;

/// A WebSocket stream to the Juice edge, possibly wrapped in TLS.
pub type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// Open and configure a WebSocket connection to the Juice edge.
///
/// # Errors
///
/// Returns `RemoteError::Unauthorized` on HTTP 403, `RemoteError::Request`
/// on invalid HTTP requests, and `RemoteError::Websocket` on other
/// transport failures.
#[allow(clippy::result_large_err)]
pub async fn connect(
    edge_url: &str,
    path: &str,
    token: &str,
    max_message_size: usize,
) -> Result<Socket, RemoteError> {
    let url = format!("{}{}", edge_url, path);
    let uri: Uri = url
        .parse::<Uri>()
        .map_err(|e| RemoteError::Request(http::Error::from(e)))?;

    let request = ClientRequestBuilder::new(uri)
        .with_header("X-Juice-Edge-Token", token)
        .into_client_request()
        .map_err(|e| RemoteError::Protocol(e.to_string()))?;
    let ws_config = WebSocketConfig {
        max_message_size: Some(max_message_size),
        ..Default::default()
    };

    let result =
        tokio_tungstenite::connect_async_with_config(request, Some(ws_config), false).await;

    match result {
        Ok((socket, _response)) => Ok(socket),
        Err(tokio_tungstenite::tungstenite::Error::Http(resp)) => match resp.status() {
            http::StatusCode::FORBIDDEN => Err(RemoteError::Unauthorized),
            _ => Err(RemoteError::Protocol(format!(
                "HTTP {} during upgrade",
                resp.status()
            ))),
        },
        Err(e) => Err(RemoteError::Websocket(e)),
    }
}
