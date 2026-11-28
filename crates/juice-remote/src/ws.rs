use tokio::net::TcpStream;
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, tungstenite::client::IntoClientRequest,
};

use crate::errors::RemoteError;

pub type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub async fn connect(
    edge_url: &str,
    path: &str,
    token: &str,
    _max_message_size: usize,
) -> Result<Socket, RemoteError> {
    let mut request = format!("{}{}", edge_url, path).as_str().into_client_request().unwrap();
    request.headers_mut().insert("X-Juice-Edge-Token", token.parse().unwrap());

    println!("{}{}", edge_url, path);


    match tokio_tungstenite::connect_async(request).await {
        Ok((ws, _response)) => {
            return Ok(ws)
        },
        Err(tokio_tungstenite::tungstenite::Error::Http(response))
            if response.status().as_u16() == 403 =>
            {
                Err(RemoteError::Unauthorized)
            }
        Err(e) => {
            Err(RemoteError::from(e))
        }
    }

}
