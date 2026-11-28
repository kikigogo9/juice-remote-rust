//! Task registry.

use std::any::{TypeId, type_name};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::task::{Task, TaskError};

/// A boxed, dispatchable handler.
pub trait TaskRunner: Send + Sync {
    fn run<'a>(
        &'a self,
        payload: &'a serde_json::Value,
    ) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, TaskError>> + Send + 'a>>;
}

/// Error for registry operations.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum RegistryError {
    #[error("task type name conflict: existing type {existing}, new type {new}")]
    NameConflict {
        name: String,
        existing: String,
        new: String,
    },
}

/// The registry maps task type names to handlers.
#[derive(Default)]
pub struct Registry {
    handlers: HashMap<String, (TypeId, &'static str, Arc<dyn TaskRunner>)>,
}

impl Registry {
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

    pub fn dispatch<'a>(
        &'a self,
        id: &str,
        task_type: &str,
        payload: &'a serde_json::Value,
    ) -> Dispatch<'a> {
        match self.handlers.get(task_type) {
            Some((_, _, runner)) => {
                let _ = id;
                Dispatch::Run(runner.run(payload))
            }
            None => Dispatch::Err(TaskError::unknown_task_type(task_type)),
        }
    }

    pub fn registered_types(&self) -> Vec<&'static str> {
        self.handlers.values().map(|(_, n, _)| *n).collect()
    }
}

/// The dispatch enum.
pub enum Dispatch<'a> {
    Run(Pin<Box<dyn Future<Output = Result<serde_json::Value, TaskError>> + Send + 'a>>),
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
