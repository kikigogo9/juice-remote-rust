//! Task trait and error types.

use std::error::Error;
use std::fmt::Display;

/// A task type: JSON-deserializable payload with a stable wire name.
/// Wire name parity: Python `Task.type()` defaults to the class name;
/// all IPython tasks report "IPythonTask".
pub trait Task: serde::de::DeserializeOwned + Send + 'static {
    /// Stable wire name for this task type (e.g. "Ping", "IPythonTask").
    fn type_name() -> &'static str;
}

/// Error for one task. Mirrors the wire's error frame fields.
#[derive(Debug, Clone, PartialEq)]
pub struct TaskError {
    /// Error name, e.g. "ValueError", "ValidationError", "Panic".
    pub ename: String,
    /// Human-readable error message.
    pub evalue: String,
    /// Traceback string; empty on the remote side (Rust has no Python tracebacks).
    pub traceback: String,
}

impl TaskError {
    /// Parity with Python `_handle_pushed_task` for unknown task types.
    pub fn unknown_task_type(name: &str) -> Self {
        Self {
            ename: "ValueError".into(),
            evalue: format!("Unknown task type: {}", name),
            traceback: "".into(),
        }
    }

    /// Payload failed schema validation.
    pub fn validation<E: Display>(e: E) -> Self {
        Self {
            ename: "ValidationError".into(),
            evalue: e.to_string(),
            traceback: "".into(),
        }
    }

    /// Convert a handler error to the wire error model.
    /// `ename` is the last path segment of `std::any::type_name::<E>()`
    /// without generic arguments (`my::Wrapper<io::Error>` → `Wrapper`);
    /// `evalue` is the error's `Display`; `traceback` is `""`.
    pub fn from_error<E: Error + Send + Sync + 'static>(error: E) -> Self {
        let type_name = std::any::type_name::<E>();
        let path = type_name.split('<').next().unwrap_or(type_name);
        let ename = path.rsplit("::").next().unwrap_or("Error").into();
        Self {
            ename,
            evalue: error.to_string(),
            traceback: "".into(),
        }
    }
}
