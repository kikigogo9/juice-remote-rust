use futures::SinkExt;
use futures::StreamExt;
use juice_remote_core::frame::Ack;
use juice_remote_core::frame::TaskEnvelope;
use juice_remote_core::frame::TaskResult;
use juice_remote_core::registry::Registry;
use juice_remote_core::registry::Dispatch;
use juice_remote_core::task::Task;
use juice_remote_core::task::TaskError;
use juice_remote_core::registry::RegistryError;
use serde::Deserialize;
use serde::Serialize;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

use crate::config::RemoteConfig;
use crate::errors::RemoteError;
use crate::ws::connect;


pub struct RemoteService {
    name: String,
    edge_url: String,
    api_token: String,
    config: RemoteConfig,
    registry: Registry,
}

impl RemoteService {
    pub fn new(
        name: impl Into<String>,
        edge_url: impl Into<String>,
        api_token: impl Into<String>,
    ) -> Self {
        let url = &edge_url.into();
        RemoteService { name: name.into(),
                        edge_url: url.strip_suffix("/").unwrap_or(url).to_string(),
                        api_token: api_token.into(),
                        config: RemoteConfig::default(),
                        registry: Registry::default()
                      }
    }

    pub fn register<T, F>(&mut self, handler: F) -> Result<(), RegistryError>
        where
        T: Task + Sync,
        F: Fn(T) -> Result<serde_json::Value, TaskError> + Send + Sync + 'static {
            self.registry.register::<T, F>(handler)
        }

    pub fn register_async<T, F, Fut>(
        &mut self,
        handler: F,
    ) -> Result<(), RegistryError>
        where
        T: Task + Sync,
        F: Fn(T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<serde_json::Value, TaskError>> + Send + 'static {
            self.registry.register_async(handler)
        }

    pub async fn run(
        self,
        shutdown: CancellationToken,
    ) -> Result<(), RemoteError> {
        serve_once(
            &self.name,
            &self.edge_url,
            &self.api_token,
            &self.config,
            self.registry,
            shutdown
        ).await
    }
}

#[derive(Debug, Deserialize, Serialize)]
pub struct Announcement {
    name: String
}

impl Task for Announcement {
    fn type_name() -> &'static str {
        return "Announcement"
    }
}

async fn serve_once(
    name: &str,
    edge_url: &str,
    api_token: &str,
    config: &RemoteConfig,
    registry: Registry,
    shutdown: CancellationToken,
) -> Result<(), RemoteError> {
    let socket = tokio::select! {
        _ = shutdown.cancelled() => {
            return Ok(());
        }

        result = connect(
            edge_url,
            "/hub/tasks",
            api_token,
            config.max_message_size
        ) => result?,
        
    };

    let (mut write, mut read) = socket.split();

    let value = &Announcement {
            name: name.to_string(),
        };
    let announce = serde_json::to_string(
        value
    ).unwrap();
    
    let send_error = write.send(Message::Text(announce.into())).await;
    if send_error.is_err() {
        let err = send_error.unwrap_err();
        return Err(RemoteError::from(err));
    }
    
    let ack = tokio::select! {
        _ = shutdown.cancelled() => {
            return Ok(());
        }

        message = read.next() => {
            match message {
                Some(Ok(msg)) => {
                    match msg {
                        Message::Text(text) => {
                            println!("Ack reply: {text}");
                            Some(serde_json::from_str::<Ack>(text.as_str()))
                        },
                        Message::Close(_) => return Err(RemoteError::ClosedBeforeAck),
                        _ => return Err(RemoteError::ClosedBeforeAck)
                    }
                }
                Some(Err(err)) => {
                    return Err(RemoteError::from(err));
                }
                None => {
                    return Err(RemoteError::ClosedBeforeAck);
                }
            }
        }

    };


    match ack {
        Some(Ok(ack)) if ack.accepted => {
            ()
        },
        Some(Ok(ack)) => return Err(RemoteError::Rejected{name: name.to_string(), reason: ack.error.unwrap_or("".to_string())}),
        Some(Err(serde_error)) => return Err(RemoteError::Json(serde_error)),
        None => return Err(RemoteError::Disconnected("No message received".to_string())),
    };

    loop {
        tokio::select! {
                _ = shutdown.cancelled() => {
                    return Ok(());
                }

                msg = read.next() => {
                    match msg {
                    Some(Ok(Message::Text(t)))  => {
                        println!("Recieved message: {t}");
                        let task_envelope = serde_json::from_str::<TaskEnvelope>(&t.to_string())?;
                        println!("Task Envelope {} {}", task_envelope.task_type, task_envelope.payload);
                        let dispatched = registry.dispatch(
                            &task_envelope.id,
                            &task_envelope.task_type,
                            &task_envelope.payload
                        );
                        let result = match dispatched {
                            Dispatch::Run(future) =>
                                TaskResult::Ok{id: task_envelope.id, status: "ok".to_string(), result: future.await.unwrap()},
                            Dispatch::Err(e) => {
                                TaskResult::Error { id: task_envelope.id, status: "error".to_string(), ename: e.ename, evalue: e.evalue, traceback: e.traceback }
                                                }
                        };
                        // println!("Task Error {} {} {}", result.ename, result.evalue, result.traceback);
                        let _ = write.send(Message::Text(serde_json::to_string(&result).unwrap().into())).await;
                        write.flush().await?;
                    }
                    Some(Ok(Message::Binary(_))) => { println!("Unexpected Binary message from tasks") }
                    Some(Ok(Message::Ping(_)))     => { write.flush().await? }
                    Some(Ok(Message::Close(err))) => return Err(RemoteError::Disconnected(err.unwrap().to_string())), /* → reconnect state */
                    _ => return Err(RemoteError::Protocol("Unknown error".to_string()))
                }
            /* graceful */
            }
        }
    }
}
