use std::sync::Arc;

use futures::StreamExt;
use futures::stream::FuturesUnordered;
use juice_remote_core::{
    frame::TaskResult,
    registry::{Dispatch, Registry},
    task::TaskError,
};
use serde_json::Value;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

/// One unit of work handed to the dispatcher.
pub struct WorkItem {
    /// Unique id of the task (verbatim from the wire envelope).
    pub id: String,
    /// Wire task type name (e.g. "Ping").
    pub task_type: String,
    /// JSON payload to deserialize into the handler's task type.
    pub payload: Value,
}

/// A completed result frame ready for the writer.
pub type ResultFrame = TaskResult;

/// Dispatches work items to registered handlers and emits result frames.
pub struct Dispatcher {
    /// The task registry, shared via `Arc`.
    registry: Arc<Registry>,
}

impl Dispatcher {
    /// Create a new dispatcher backed by the given registry.
    pub fn new(registry: Arc<Registry>) -> Self {
        Self { registry }
    }

    /// Receive work until the input channel closes, running each handler as
    /// an independent future. When the input closes, pending handlers are
    /// dropped (cancelled) and the loop returns.
    pub async fn run_loop(
        self,
        mut incoming: UnboundedReceiver<WorkItem>,
        results: UnboundedSender<ResultFrame>,
    ) {
        let registry = Arc::clone(&self.registry);
        let mut futures = FuturesUnordered::new();

        loop {
            tokio::select! {
                maybe_work = incoming.recv() => {
                    match maybe_work {
                        Some(work) => {
                            let registry = Arc::clone(&registry);
                            futures.push(async move {
                                let id = work.id;
                                let task_type = work.task_type;
                                let payload = work.payload;
                                let dispatch = registry.dispatch(&id, &task_type, &payload);
                                let res = dispatch;
                                match res {
                                    Dispatch::Run(fut) => match fut.await {
                                        Ok(value) => TaskResult::ok(id, value),
                                        Err(TaskError { ename, evalue, .. }) => {
                                            TaskResult::error(id, ename, evalue, "")
                                        }
                                    },
                                    Dispatch::Err(err) => TaskResult::error(id, err.ename, err.evalue, ""),
                                }
                            });
                        }
                        None => {
                            // Input closed: cancel any handlers still in flight.
                            futures.clear();
                            break;
                        }
                    }
                }

                Some(result_frame) = futures.next() => {
                    if results.send(result_frame).is_err() {
                        // Receiver dropped; nothing further to do here.
                    }
                }
            }
        }
    }
}
