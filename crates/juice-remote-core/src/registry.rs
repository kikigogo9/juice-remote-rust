use std::collections::HashMap;

use std::marker::PhantomData;
use std::sync::Arc;

use crate::task::TaskRunner;

use crate::task::Task;

use crate::task::TaskError;

use std::pin::Pin;

#[derive(Default)]
pub struct Registry {
    // key = wire task-type name
    handlers: HashMap<String, (std::any::TypeId, Arc<dyn TaskRunner>)>,
}

impl Registry {
    pub fn register<T, F>(&mut self, handler: F) -> Result<(), RegistryError>
        where
        T: Task + Sync,
        F: Fn(T) -> Result<serde_json::Value, TaskError> + Send + Sync + 'static {
            let name = T::type_name();
            let new_ty = std::any::TypeId::of::<T>();

            if self.handlers.contains_key(name) {
                let existing_ty = self.handlers.get(name).unwrap().0;
                if new_ty != existing_ty {
                    return Err(RegistryError::NameConflict {
                        name: name.to_string(),
                        existing: existing_ty,
                        new: new_ty
                    })
                }
            }
            let sync_run = SyncRun {f: handler, _t: PhantomData::<T>};
            let type_id = new_ty;
            let runner: Arc<dyn TaskRunner> = Arc::new( sync_run);


            self.handlers.insert(
                name.to_string(),
                (
                    type_id,
                    runner
                )
            );
            Ok(())
        }

    pub fn register_async<T, F, Fut>(&mut self, handler: F) -> Result<(), RegistryError>
        where
        T: Task + Sync,
        F: Fn(T) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<serde_json::Value, TaskError>> + Send + 'static {
            let name = T::type_name();
            let new_ty = std::any::TypeId::of::<T>();

            if self.handlers.contains_key(name) {
                let existing_ty = self.handlers.get(name).unwrap().0;
                return Err(RegistryError::NameConflict {
                    name: name.to_string(),
                    existing: existing_ty,
                    new: new_ty
                })
            }
            let async_run = AsyncRun {f: handler, _t: PhantomData::<T>};
            let type_id = new_ty;
            let runner = Arc::new( async_run);


            self.handlers.insert(
                T::type_name().to_string(),
                (
                    type_id,
                    runner
                )
            );
            Ok(())

        }

    pub fn dispatch(
        &self, _id: &str, task_type: &str, payload: &serde_json::Value,
    ) -> Dispatch {
        let Some(handler) = self.handlers.get(task_type) else {
            return Dispatch::Err(TaskError::unknown_task_type(task_type))
        };

        // Clone the runner's Arc so the returned future owns its half of the
        // handler; the future is 'static and safe to hand to tokio::spawn.
        let runner = Arc::clone(&handler.1);
        Dispatch::Run(runner.run(payload.clone()))

    }

    // pub fn registered_types(&self) -> Vec<&'static str>; // for tests/logging
}

pub enum Dispatch {
    Run(
        Pin<Box<
        dyn Future<
        Output = Result<serde_json::Value, TaskError>
        > + Send + 'static
        >>
    ),
    Err(TaskError),
}

#[derive(Debug, thiserror::Error)]
pub enum RegistryError {
    #[error("task name `{name}` is already registered to a different type")]
    NameConflict { name: String, existing: std::any::TypeId, new: std::any::TypeId },
}

pub struct SyncRun<T, F>  { pub f: F, pub _t: PhantomData<T> }
pub struct AsyncRun<T, F> { pub f: F, pub _t: PhantomData<T> }

impl<T, F> TaskRunner for SyncRun<T, F>
    where
    T: Task + Sync,
    F: Fn(T) -> Result<serde_json::Value, TaskError> + Send + Sync + 'static,
    {
        fn run(
            self: Arc<Self>,
            payload: serde_json::Value,
        ) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, TaskError>> + Send + 'static>> {
            // Sync handler: run the work now and wrap the finished result in a
            // ready future, per the M3 design.
            let result =
                serde_json::from_value(payload)
                .map_err(|err| TaskError::validation(err))
                .and_then(|task| (self.f)(task));

            Box::pin(std::future::ready(result))
        }
    }

impl<T, F, Fut> TaskRunner for AsyncRun<T, F>
    where
    T: Task + Sync,
    F: Fn(T) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<serde_json::Value, TaskError>>
    + Send
    + 'static,
    {
        fn run(
            self: Arc<Self>,
            payload: serde_json::Value,
        ) -> Pin<Box<dyn Future<Output = Result<serde_json::Value, TaskError>> + Send + 'static>> {

            Box::pin(async move {
                let task = serde_json::from_value(payload)
                    .map_err(TaskError::validation)?;

                (self.f)(task).await
            })
        }
    }

