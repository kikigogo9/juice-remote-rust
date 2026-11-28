//! Reverse Channel client: public API and single-connection state machine.

use futures::{SinkExt, StreamExt};
use juice_remote_core::frame::Ack;
use juice_remote_core::frame::Announcement;
use juice_remote_core::frame::TaskEnvelope;
use juice_remote_core::registry::Registry;
use juice_remote_core::registry::RegistryError;
use juice_remote_core::task::Task;
use juice_remote_core::task::TaskError;
use std::sync::Arc;
use tokio::sync::mpsc::unbounded_channel;
use tokio::task::JoinSet;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

use crate::channel::{ChildExit, send_close, send_flush, send_text, write_pump};
use crate::config::RemoteConfig;
use crate::dispatch::{Dispatcher, WorkItem};
use crate::error::RemoteError;
use crate::reconnect::run_with_reconnect;
use crate::ws::Socket;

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
        let url = &edge_url.into();
        RemoteService {
            name: name.into(),
            edge_url: url.strip_suffix("/").unwrap_or(url).to_string(),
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

#[allow(clippy::result_large_err)]
pub(crate) async fn serve_once(
    name: &str,
    edge_url: &str,
    api_token: &str,
    config: &RemoteConfig,
    registry: Arc<Registry>,
    shutdown: CancellationToken,
) -> Result<(), RemoteError> {
    let socket: Socket = tokio::select! {
        _ = shutdown.cancelled() => return Ok(()),
        result = crate::ws::connect(edge_url, "/hub/tasks", api_token, config.max_message_size) => result?,
    };

    let (mut writer_sink, mut reader_stream) = socket.split();

    let announcement = Announcement {
        name: name.to_string(),
    };
    let announce_json =
        serde_json::to_string(&announcement).map_err(|e| RemoteError::Protocol(e.to_string()))?;
    writer_sink
        .send(Message::Text(announce_json))
        .await
        .map_err(RemoteError::Websocket)?;
    writer_sink.flush().await.map_err(RemoteError::Websocket)?;
    let ack = tokio::select! {
        _ = shutdown.cancelled() => return Ok(()),
        message = reader_stream.next() => match message {
            Some(Ok(Message::Text(text))) => {
                Some(serde_json::from_str::<Ack>(text.as_str()).map_err(RemoteError::Json)?)
            }
            Some(Ok(Message::Close(_))) => return Err(RemoteError::ClosedBeforeAck),
            Some(Ok(_)) => return Err(RemoteError::ClosedBeforeAck),
            Some(Err(err)) => return Err(RemoteError::Websocket(err)),
            None => return Err(RemoteError::ClosedBeforeAck),
        }
    };

    match ack {
        Some(ack) if ack.accepted => {}
        Some(ack) => {
            return Err(RemoteError::Rejected {
                name: name.to_string(),
                reason: ack.error.unwrap_or_default(),
            });
        }
        None => return Err(RemoteError::Disconnected("No message received".to_string())),
    };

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

    loop {
        tokio::select! {
            _ = shutdown.cancelled() => {
                send_close(&writer_tx);
                drop(work_tx);
                while children.join_next().await.is_some() {}
                return Ok(());
            }
            message = reader_stream.next() => match message {
                Some(Ok(Message::Text(t))) => {
                    match serde_json::from_str::<TaskEnvelope>(&t.to_string()) {
                        Ok(task_envelope) => {
                            let work = WorkItem {
                                id: task_envelope.id,
                                task_type: task_envelope.task_type,
                                payload: task_envelope.payload,
                            };
                            if work_tx.send(work).is_err() {
                                break;
                            }
                        }
                        Err(e) => eprintln!("Invalid task envelope JSON: {}", e),
                    }
                }
                Some(Ok(Message::Binary(_))) => {}
                Some(Ok(Message::Ping(_))) => {
                    if send_flush(&writer_tx).await.is_err() { break; }
                }
                Some(Ok(Message::Pong(_))) => {}
                Some(Ok(Message::Close(_))) => { break; }
                Some(Ok(Message::Frame(_))) => {}
                Some(Err(e)) => { eprintln!("WebSocket error: {}", e); break; }
                None => { break; }
            },
            Some(result_frame) = results_rx.recv() => {
                let json = serde_json::to_string(&result_frame).map_err(|e| {
                    RemoteError::Protocol(e.to_string())
                })?;
                if send_text(&writer_tx, json).await.is_err() { break; }
            }
            Some(child_result) = children.join_next() => {
                match child_result {
                    Ok(ChildExit::Dispatcher) => { eprintln!("Dispatcher exited unexpectedly"); break; }
                    Ok(ChildExit::Writer(res)) => { if let Err(e) = res { eprintln!("Writer error: {}", e); } break; }
                    Err(e) => { eprintln!("Child task panicked: {}", e); break; }
                }
            }
        }
    }

    drop(work_tx);
    send_close(&writer_tx);
    while children.join_next().await.is_some() {}

    Err(RemoteError::Disconnected("connection closed".to_string()))
}
