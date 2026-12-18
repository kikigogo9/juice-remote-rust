use std::any::Any;
use std::panic::AssertUnwindSafe;
use std::sync::Arc;

use futures::FutureExt;
use juice_remote_core::{
    frame::TaskResult,
    registry::{Dispatch, Registry},
    task::TaskError,
};
use serde_json::Value;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};
use tokio::task::JoinSet;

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
    /// its own task. A handler panic becomes a `Panic` error result. When the
    /// input closes, in-flight handlers are aborted and awaited before the
    /// loop returns.
    pub async fn run_loop(
        self,
        mut incoming: UnboundedReceiver<WorkItem>,
        results: UnboundedSender<ResultFrame>,
    ) {
        let mut handlers: JoinSet<TaskResult> = JoinSet::new();

        loop {
            tokio::select! {
                maybe_work = incoming.recv() => match maybe_work {
                    Some(work) => {
                        handlers.spawn(run_one(Arc::clone(&self.registry), work));
                    }
                    None => break,
                },
                Some(joined) = handlers.join_next() => match joined {
                    Ok(frame) => {
                        if results.send(frame).is_err() {
                            eprintln!("result receiver dropped; discarding task result");
                        }
                    }
                    // Panics are caught inside `run_one`; only cancellation lands here.
                    Err(e) => eprintln!("handler task failed: {e}"),
                },
            }
        }

        // Input closed: cancel handlers still in flight and wait for them to stop.
        handlers.abort_all();
        while handlers.join_next().await.is_some() {}
    }
}

/// Run one task to completion, mapping every outcome (including a panic while
/// the handler future is created or polled) to a result frame.
async fn run_one(registry: Arc<Registry>, work: WorkItem) -> TaskResult {
    let WorkItem {
        id,
        task_type,
        payload,
    } = work;
    let outcome = AssertUnwindSafe(async {
        match registry.dispatch(&id, &task_type, &payload) {
            Dispatch::Run(fut) => fut.await,
            Dispatch::Err(err) => Err(err),
        }
    })
    .catch_unwind()
    .await;

    match outcome {
        Ok(Ok(value)) => TaskResult::ok(id, value),
        Ok(Err(TaskError { ename, evalue, .. })) => TaskResult::error(id, ename, evalue, ""),
        Err(panic) => TaskResult::error(id, "Panic", panic_message(panic.as_ref()), ""),
    }
}

/// Readable message from a panic payload (`&str` or `String`), with a fallback.
fn panic_message(payload: &(dyn Any + Send)) -> String {
    if let Some(s) = payload.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = payload.downcast_ref::<String>() {
        s.clone()
    } else {
        "handler panicked".to_string()
    }
}
