//! Task registry.

use std::any::{TypeId, type_name};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::task::{Task, TaskError};

/// A boxed, dispatchable handler. One entry per task type name in the registry.
pub trait TaskRunner: Send + Sync {
    /// Run the handler against `payload`, borrowing `self` for the duration
    /// of the returned future so the caller (the connection loop) keeps the
    /// runner alive without `Arc` churn.
    fn run<'a>(
        &'a self,
        payload: &'a serde_json::Value,
    ) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, TaskError>> + Send + 'a>>;
}

/// Error for registry operations.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum RegistryError {
    /// Same type name registered with a different task type (`TypeId`).
    #[error("task type name conflict: existing type {existing}, new type {new}")]
    NameConflict {
        /// The wire name being registered.
        name: String,
        /// The type name of the existing handler.
        existing: String,
        /// The type name of the new handler being registered.
        new: String,
    },
}

/// The registry maps task type names to handlers.
#[derive(Default)]
pub struct Registry {
    /// Key = wire task-type name. Value = (`TypeId`, type name string, runner).
    handlers: HashMap<String, (TypeId, &'static str, Arc<dyn TaskRunner>)>,
}

impl Registry {
    /// Create an empty registry.
    pub fn new() -> Self {
        Self::default()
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
        let name = T::type_name();
        let type_id = TypeId::of::<T>();
        let type_name_str = name;

        if let Some((existing_id, existing_name, _)) = self.handlers.get(name)
            && *existing_id != type_id
        {
            return Err(RegistryError::NameConflict {
                name: name.into(),
                existing: (*existing_name).to_string(),
                new: type_name::<T>().into(),
            });
        }

        let runner: Arc<dyn TaskRunner> = Arc::new(SyncRun::<T, F> {
            f: handler,
            _t: std::marker::PhantomData,
        });
        self.handlers
            .insert(name.into(), (type_id, type_name_str, runner));
        Ok(())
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
        let name = T::type_name();
        let type_id = TypeId::of::<T>();
        let type_name_str = name;

        if let Some((existing_id, existing_name, _)) = self.handlers.get(name)
            && *existing_id != type_id
        {
            return Err(RegistryError::NameConflict {
                name: name.into(),
                existing: (*existing_name).to_string(),
                new: type_name::<T>().into(),
            });
        }

        let runner: Arc<dyn TaskRunner> = Arc::new(AsyncRun::<T, F> {
            f: handler,
            _t: std::marker::PhantomData,
        });
        self.handlers
            .insert(name.into(), (type_id, type_name_str, runner));
        Ok(())
    }

    /// Dispatch a task: look up the handler for `task_type` and return a
    /// runnable future, or a pre-built error if the type is unknown or the
    /// payload fails validation.
    ///
    /// `id` is attached when the result frame is built by the caller.
    pub fn dispatch<'a>(
        &'a self,
        id: &str,
        task_type: &str,
        payload: &'a serde_json::Value,
    ) -> Dispatch<'a> {
        let _ = id;
        match self.handlers.get(task_type) {
            Some((_, _, runner)) => Dispatch::Run(runner.run(payload)),
            None => Dispatch::Err(TaskError::unknown_task_type(task_type)),
        }
    }

    /// Return the wire names of all registered task types, for tests/logging.
    pub fn registered_types(&self) -> Vec<&'static str> {
        self.handlers.values().map(|(_, n, _)| *n).collect()
    }
}

/// The dispatch enum: either a handler ready to run, or a complete error.
pub enum Dispatch<'a> {
    /// Handler ready to run; `id` is attached when the result frame is built.
    Run(Pin<Box<dyn Future<Output = Result<serde_json::Value, TaskError>> + Send + 'a>>),
    /// Failed before running (unknown type, payload invalid) — already a complete error.
    Err(TaskError),
}

/// Concrete runner for sync handlers.
struct SyncRun<T, F> {
    f: F,
    _t: std::marker::PhantomData<T>,
}

impl<T, F> TaskRunner for SyncRun<T, F>
where
    T: Task + Send + Sync + 'static,
    F: Fn(T) -> Result<serde_json::Value, TaskError> + Send + Sync + 'static,
{
    fn run<'a>(
        &'a self,
        payload: &'a serde_json::Value,
    ) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, TaskError>> + Send + 'a>> {
        let result = match T::deserialize(payload) {
            Ok(t) => (self.f)(t),
            Err(e) => Err(TaskError::validation(e)),
        };
        Box::pin(async move { result })
    }
}

/// Concrete runner for async handlers.
struct AsyncRun<T, F> {
    f: F,
    _t: std::marker::PhantomData<T>,
}

impl<T, F, Fut> TaskRunner for AsyncRun<T, F>
where
    T: Task + Send + Sync + 'static,
    F: Fn(T) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<serde_json::Value, TaskError>> + Send + 'static,
{
    fn run<'a>(
        &'a self,
        payload: &'a serde_json::Value,
    ) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, TaskError>> + Send + 'a>> {
        let fut = async move {
            let task = T::deserialize(payload).map_err(TaskError::validation)?;
            (self.f)(task).await
        };
        Box::pin(fut)
    }
}
