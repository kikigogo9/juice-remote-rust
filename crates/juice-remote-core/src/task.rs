use std::pin::Pin;
use std::sync::Arc;

/// A task type: JSON-deserializable payload with a stable wire name.
/// Wire name parity: Python `Task.type()` defaults to the class name;
/// all IPython tasks report "IPythonTask".
pub trait Task: serde::de::DeserializeOwned + Send + 'static {
    fn type_name() -> &'static str;
}

/// Error for one task. Mirrors the wire's error frame fields.
#[derive(Debug, Clone, PartialEq)]
pub struct TaskError {
    pub ename: String,      // e.g. "ValueError", "ValidationError", "Panic"
    pub evalue: String,
    pub traceback: String,  // "" on the remote side; Rust has no Python tracebacks
}

impl TaskError {
    /// Parity with Python `_handle_pushed_task` for unknown task types.
    pub fn unknown_task_type(name: &str) -> Self {
        TaskError { ename: "ValueError".to_string(),
                    evalue: format!("Unknown task type: {name}", name=name),
                    traceback: "".to_string()
                  }
    }
    /// Payload failed schema validation.
    pub fn validation<E: std::fmt::Display>(e: E) -> Self {
        TaskError {
            ename:"ValidationError".to_string(),
            evalue: e.to_string(),
            traceback: "".to_string()
        }
    }
}

impl<E: std::error::Error + Send + Sync + 'static> From<E> for TaskError {
    fn from(value: E) -> Self {
        TaskError { ename:std::any::type_name::<E>().to_string(),
                    evalue: value.to_string(),
                    traceback: "".to_string()
                  }
    }
}

/// A boxed, dispatchable handler. One entry per task type name in the registry.
///
/// `run` takes the runner by `Arc` and the payload by value so the returned
/// future owns everything it needs and is `'static`. That's what lets M5/M6
/// hand it to `tokio::spawn`: the handler stays alive through the `Arc`
/// refcount instead of a borrow, so the future no longer outlives anything
/// on the caller's stack.
pub trait TaskRunner: Send + Sync {
    fn run(
        self: Arc<Self>,
        payload: serde_json::Value,
    ) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, TaskError>> + Send + 'static>>;
}
