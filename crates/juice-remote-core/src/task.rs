//! Task trait and error types.

use std::error::Error;
use std::fmt::Display;

/// A task type: JSON-deserializable payload with a stable wire name.
pub trait Task: serde::de::DeserializeOwned + Send + 'static {
    fn type_name() -> &'static str;
}

/// Error for one task.
#[derive(Debug, Clone, PartialEq)]
pub struct TaskError {
    pub ename: String,
    pub evalue: String,
    pub traceback: String,
}

impl TaskError {
    pub fn unknown_task_type(name: &str) -> Self {
        Self {
            ename: "ValueError".into(),
            evalue: format!("Unknown task type: {}", name),
            traceback: "".into(),
        }
    }

    pub fn validation<E: Display>(e: E) -> Self {
        Self {
            ename: "ValidationError".into(),
            evalue: e.to_string(),
            traceback: "".into(),
        }
    }

    pub fn from_error<E: Error + Send + Sync + 'static>(error: E) -> Self {
        let type_name = std::any::type_name::<E>();
        let ename = type_name.split("::").last().unwrap_or("Error").into();
        Self {
            ename,
            evalue: error.to_string(),
            traceback: "".into(),
        }
    }
}
