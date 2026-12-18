//! Reverse Channel client: public API and single-connection state machine.

use futures::{SinkExt, StreamExt};
use juice_remote_core::frame::Ack;
use juice_remote_core::frame::Announcement;
use juice_remote_core::frame::TaskEnvelope;
use juice_remote_core::frame::TaskResult;
use juice_remote_core::registry::Registry;
use juice_remote_core::registry::RegistryError;
use juice_remote_core::task::Task;
use juice_remote_core::task::TaskError;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc::{UnboundedSender, unbounded_channel};
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

use crate::channel::{ChildExit, WriterCommand, send_close, send_flush, send_text, write_pump};
use crate::config::RemoteConfig;
use crate::dispatch::{Dispatcher, WorkItem};
use crate::error::RemoteError;
use crate::reconnect::run_with_reconnect;

/// Upper bound on post-connection cleanup (stopping handlers, flushing the
/// writer), so a peer that stops reading cannot block shutdown or reconnect.
const CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);

/// Stand-in deadline for durations too large to add to `Instant::now()`.
const FAR_FUTURE: Duration = Duration::from_secs(86_400 * 365 * 30);

/// A Juice remote client: announces a name and serves task pushes over a
/// Reverse Channel WebSocket connection.
pub struct RemoteService {
    name: String,
    edge_url: String,
    api_token: String,
    config: RemoteConfig,
    registry: Registry,
}

impl RemoteService {
    /// Create a new remote service with default configuration.
    ///
    /// `new` strips trailing `/` characters from `edge_url`. Use
    /// [`RemoteService::with_config`] to override the resolved config.
    pub fn new(
        name: impl Into<String>,
        edge_url: impl Into<String>,
        api_token: impl Into<String>,
    ) -> Self {
        let url = edge_url.into();
        RemoteService {
            name: name.into(),
            edge_url: url.trim_end_matches('/').to_string(),
            api_token: api_token.into(),
            config: RemoteConfig::default(),
            registry: Registry::default(),
        }
    }

    /// Override the resolved configuration (used by tests and advanced
    /// callers; `new` uses `RemoteConfig::default()`).
    pub fn with_config(mut self, config: RemoteConfig) -> Self {
        self.config = config;
        self
    }

    /// Register a synchronous handler for a task type.
    ///
    /// # Errors
    ///
    /// Returns `RegistryError::NameConflict` if a different task type is
    /// already registered under the same `T::type_name()`.
    pub fn register<T, F>(&mut self, handler: F) -> Result<(), RegistryError>
    where
        T: Task + Send + Sync + 'static,
        F: Fn(T) -> Result<serde_json::Value, TaskError> + Send + Sync + 'static,
    {
        self.registry.register::<T, F>(handler)
    }

    /// Register an asynchronous handler for a task type.
    ///
    /// # Errors
    ///
    /// Returns `RegistryError::NameConflict` if a different task type is
    /// already registered under the same `T::type_name()`.
    pub fn register_async<T, F, Fut>(&mut self, handler: F) -> Result<(), RegistryError>
    where
        T: Task + Send + Sync + 'static,
        F: Fn(T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<serde_json::Value, TaskError>> + Send + 'static,
    {
        self.registry.register_async(handler)
    }

    /// Run the remote client until `shutdown` is cancelled or the connection
    /// ends.
    ///
    /// # Errors
    ///
    /// Returns `RemoteError::Disconnected` when the connection drops, or
    /// `RemoteError::Unauthorized`/`RemoteError::Rejected` on auth failure.
    #[allow(clippy::result_large_err)]
    pub async fn run(self, shutdown: CancellationToken) -> Result<(), RemoteError> {
        run_with_reconnect(
            self.name,
            self.edge_url,
            self.api_token,
            self.config,
            self.registry,
            shutdown,
        )
        .await
    }
}

/// Why the serving phase of one connection ended.
enum ConnectionEnd {
    /// The caller cancelled the shutdown token.
    Shutdown,
    /// The server sent a Close frame.
    PeerClosed,
    /// The transport failed: stream error or end, writer failure, ping timeout.
    TransportFailed(String),
}

fn deadline_after(delay: Duration) -> Instant {
    let now = Instant::now();
    now.checked_add(delay).unwrap_or_else(|| now + FAR_FUTURE)
}

/// Serialize a result frame and queue it on the writer.
///
/// Returns `false` only when the writer task is gone.
async fn forward_result(writer_tx: &UnboundedSender<WriterCommand>, frame: &TaskResult) -> bool {
    match serde_json::to_string(frame) {
        Ok(json) => send_text(writer_tx, json).await.is_ok(),
        Err(e) => {
            eprintln!("failed to serialize task result: {e}");
            true
        }
    }
}

#[allow(clippy::result_large_err)]
pub(crate) async fn serve_once(
    name: &str,
    edge_url: &str,
    api_token: &str,
    config: &RemoteConfig,
    registry: Arc<Registry>,
    shutdown: CancellationToken,
) -> Result<(), RemoteError> {
    let socket = tokio::select! {
        _ = shutdown.cancelled() => return Ok(()),
        result = crate::ws::connect(edge_url, "/hub/tasks", api_token, config.max_message_size) => result?,
    };

    let (mut writer_sink, mut reader_stream) = socket.split();

    let announce_json = serde_json::to_string(&Announcement {
        name: name.to_string(),
    })?;
    // `send` flushes.
    writer_sink.send(Message::Text(announce_json)).await?;

    let ack = loop {
        let message = tokio::select! {
            _ = shutdown.cancelled() => return Ok(()),
            message = reader_stream.next() => message,
        };
        match message {
            Some(Ok(Message::Text(text))) => {
                break serde_json::from_str::<Ack>(&text).map_err(|e| {
                    RemoteError::Protocol(format!("malformed acknowledgement: {e}"))
                })?;
            }
            // Control frames may precede the ack; Tungstenite queues any Pong.
            Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => {}
            Some(Ok(Message::Binary(_))) => {
                return Err(RemoteError::Protocol(
                    "unexpected binary frame before acknowledgement".into(),
                ));
            }
            Some(Ok(Message::Close(_))) | None => return Err(RemoteError::ClosedBeforeAck),
            Some(Err(err)) => return Err(RemoteError::Websocket(err)),
        }
    };

    if !ack.accepted {
        return Err(RemoteError::Rejected {
            name: name.to_string(),
            reason: ack.error.unwrap_or_default(),
        });
    }

    let (work_tx, work_rx) = unbounded_channel();
    let (results_tx, mut results_rx) = unbounded_channel();
    let (writer_tx, writer_rx) = unbounded_channel();

    let mut children: JoinSet<ChildExit> = JoinSet::new();

    let dispatcher = Dispatcher::new(Arc::clone(&registry));
    children.spawn(async move {
        dispatcher.run_loop(work_rx, results_tx).await;
        ChildExit::Dispatcher
    });

    children.spawn(async move { ChildExit::Writer(write_pump(writer_sink, writer_rx).await) });

    // Client keepalive: ping every `ping_interval`; if nothing arrives within
    // `ping_timeout` after a ping, the connection is considered dead. A zero
    // interval or timeout disables it.
    let keepalive_enabled = !config.ping_interval.is_zero() && !config.ping_timeout.is_zero();
    let keepalive = tokio::time::sleep_until(deadline_after(config.ping_interval));
    tokio::pin!(keepalive);
    let mut awaiting_pong = false;

    let end = loop {
        tokio::select! {
            _ = shutdown.cancelled() => break ConnectionEnd::Shutdown,
            message = reader_stream.next() => {
                let message = match message {
                    Some(Ok(message)) => message,
                    Some(Err(e)) => break ConnectionEnd::TransportFailed(format!("websocket error: {e}")),
                    None => break ConnectionEnd::TransportFailed("stream ended".into()),
                };
                // Any inbound frame proves the peer is alive.
                if awaiting_pong {
                    awaiting_pong = false;
                    keepalive.as_mut().reset(deadline_after(config.ping_interval));
                }
                match message {
                    Message::Text(text) => match serde_json::from_str::<TaskEnvelope>(&text) {
                        Ok(envelope) => {
                            let work = WorkItem {
                                id: envelope.id,
                                task_type: envelope.task_type,
                                payload: envelope.payload,
                            };
                            if work_tx.send(work).is_err() {
                                break ConnectionEnd::TransportFailed("dispatcher stopped".into());
                            }
                        }
                        Err(e) => eprintln!("invalid task envelope JSON: {e}"),
                    },
                    Message::Binary(_) => eprintln!("ignoring binary frame on the task channel"),
                    Message::Ping(_) => {
                        if send_flush(&writer_tx).await.is_err() {
                            break ConnectionEnd::TransportFailed("writer task is gone".into());
                        }
                    }
                    Message::Pong(_) | Message::Frame(_) => {}
                    Message::Close(_) => break ConnectionEnd::PeerClosed,
                }
            }
            Some(result_frame) = results_rx.recv() => {
                if !forward_result(&writer_tx, &result_frame).await {
                    break ConnectionEnd::TransportFailed("writer task is gone".into());
                }
            }
            () = &mut keepalive, if keepalive_enabled => {
                if awaiting_pong {
                    break ConnectionEnd::TransportFailed(format!(
                        "no pong within {:?}",
                        config.ping_timeout
                    ));
                }
                if writer_tx.send(WriterCommand::Ping).is_err() {
                    break ConnectionEnd::TransportFailed("writer task is gone".into());
                }
                awaiting_pong = true;
                keepalive.as_mut().reset(deadline_after(config.ping_timeout));
            }
            Some(child) = children.join_next() => {
                let reason = match child {
                    Ok(ChildExit::Dispatcher) => "dispatcher exited unexpectedly".to_string(),
                    Ok(ChildExit::Writer(Ok(()))) => "writer exited unexpectedly".to_string(),
                    Ok(ChildExit::Writer(Err(e))) => format!("writer error: {e}"),
                    Err(e) => format!("connection task failed: {e}"),
                };
                break ConnectionEnd::TransportFailed(reason);
            }
        }
    };

    // Stop reading; closing the work channel makes the dispatcher cancel
    // in-flight handlers and exit.
    drop(work_tx);
    let cleanup = async {
        while let Some(child) = children.join_next().await {
            match child {
                Ok(ChildExit::Dispatcher) => break,
                Ok(ChildExit::Writer(Err(e))) => eprintln!("writer error: {e}"),
                Ok(ChildExit::Writer(Ok(()))) => {}
                Err(e) => eprintln!("connection task failed: {e}"),
            }
        }
        match &end {
            ConnectionEnd::Shutdown => {
                // Results already produced still go out, then a close frame.
                while let Ok(frame) = results_rx.try_recv() {
                    if !forward_result(&writer_tx, &frame).await {
                        break;
                    }
                }
                send_close(&writer_tx);
            }
            // Flush the close reply Tungstenite queued for the server's Close.
            ConnectionEnd::PeerClosed => {
                let _ = send_flush(&writer_tx).await;
            }
            // Never write to a dead socket.
            ConnectionEnd::TransportFailed(_) => {}
        }
        drop(results_rx);
        drop(writer_tx);
        while let Some(child) = children.join_next().await {
            match child {
                Ok(ChildExit::Writer(Err(e))) => eprintln!("writer error: {e}"),
                Ok(_) => {}
                Err(e) => eprintln!("connection task failed: {e}"),
            }
        }
    };
    if tokio::time::timeout(CLEANUP_TIMEOUT, cleanup)
        .await
        .is_err()
    {
        eprintln!("connection cleanup timed out; aborting connection tasks");
        children.abort_all();
        while children.join_next().await.is_some() {}
    }

    match end {
        ConnectionEnd::Shutdown => Ok(()),
        ConnectionEnd::PeerClosed => Err(RemoteError::Disconnected(
            "server closed the connection".into(),
        )),
        ConnectionEnd::TransportFailed(reason) => Err(RemoteError::Disconnected(reason)),
    }
}
