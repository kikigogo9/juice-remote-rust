//! One writer task owning the WebSocket sink, plus shutdown helpers.

use crate::error::RemoteError;
use futures::SinkExt;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::sync::mpsc::UnboundedSender;
use tokio_tungstenite::tungstenite::Message;

/// Commands for the single writer task.
pub enum WriterCommand {
    /// Send a WebSocket text frame with the given payload.
    Text(String),
    /// Flush the sink so queued frames (e.g. an automatic Pong) go out.
    Flush,
    /// Send a keepalive WebSocket Ping frame.
    Ping,
    /// Send a close frame and shut down the writer task.
    Close,
}

/// Child task exit indicators for the connection `JoinSet`.
#[derive(Debug)]
pub enum ChildExit {
    /// The dispatcher child exited (normally after its input channel closed).
    Dispatcher,
    /// The writer child exited with the given result.
    Writer(Result<(), RemoteError>),
}

/// The writer task: sole owner of the WebSocket sink. Receives commands
/// through a channel and preserves outgoing message order.
///
/// # Errors
///
/// Returns `Err` if sending to the WebSocket sink fails.
#[allow(clippy::result_large_err)]
pub async fn write_pump<S>(
    mut sink: S,
    mut commands: UnboundedReceiver<WriterCommand>,
) -> Result<(), RemoteError>
where
    S: futures::Sink<Message, Error = tokio_tungstenite::tungstenite::Error> + Unpin,
{
    while let Some(cmd) = commands.recv().await {
        match cmd {
            WriterCommand::Text(text) => {
                sink.send(Message::Text(text)).await?;
                sink.flush().await?;
            }
            WriterCommand::Flush => {
                sink.flush().await?;
            }
            WriterCommand::Ping => {
                sink.send(Message::Ping(Vec::new())).await?;
            }
            WriterCommand::Close => {
                sink.close().await?;
                return Ok(());
            }
        }
    }
    Ok(())
}

/// Send one frame through the writer task.
///
/// # Errors
///
/// Returns `Err` if the writer task is gone.
#[allow(clippy::result_large_err)]
pub async fn send_text(
    writer_tx: &UnboundedSender<WriterCommand>,
    text: String,
) -> Result<(), RemoteError> {
    writer_tx
        .send(WriterCommand::Text(text))
        .map_err(|_| RemoteError::Protocol("writer task is gone".to_string()))
}

/// Ask the writer task to flush the sink (e.g. to send a queued Pong).
///
/// # Errors
///
/// Returns `Err` if the writer task is gone.
#[allow(clippy::result_large_err)]
pub async fn send_flush(writer_tx: &UnboundedSender<WriterCommand>) -> Result<(), RemoteError> {
    writer_tx
        .send(WriterCommand::Flush)
        .map_err(|_| RemoteError::Protocol("writer task is gone".to_string()))
}

/// Ask the writer task to close the socket.
pub fn send_close(writer_tx: &UnboundedSender<WriterCommand>) {
    let _ = writer_tx.send(WriterCommand::Close);
}
