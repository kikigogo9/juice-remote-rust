use http::Uri;
use tokio::net::TcpStream;
use tokio_tungstenite::tungstenite::client::{ClientRequestBuilder, IntoClientRequest};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, tungstenite::client::IntoClientRequest,
};

use crate::errors::RemoteError;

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
    _max_message_size: usize,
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
    let mut request = format!("{}{}", edge_url, path).as_str().into_client_request().unwrap();
    request.headers_mut().insert("X-Juice-Edge-Token", token.parse().unwrap());

    println!("{}{}", edge_url, path);
    match tokio_tungstenite::connect_async(request).await {
        Ok((ws, _response)) => {
            return Ok(ws)
        Err(tokio_tungstenite::tungstenite::Error::Http(response))
            if response.status().as_u16() == 403 =>
            {
                Err(RemoteError::Unauthorized)
            }
        Err(e) => {
            Err(RemoteError::from(e))
        }
