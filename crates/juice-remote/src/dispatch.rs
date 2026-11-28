use std::sync::Arc;

use juice_remote_core::{registry::{Dispatch, Registry}, task::TaskError};

// Scaffolding for M6's RemoteService, which will hold a Dispatcher and read
// these fields; spawn_loop takes its own `registry` per the SPEC's M5 shape.
pub struct Dispatcher { registry: Arc<Registry>, max_concurrent: Option<usize> /* None = unlimited */ }

impl Dispatcher {
    pub fn new(mut self, registry: Arc<Registry>, max_concurrent: Option<usize>) {
        self.registry = registry;
        self.max_concurrent = max_concurrent;
    }
    pub fn spawn_loop(
        registry: Registry,
        mut incoming: tokio::sync::mpsc::UnboundedReceiver<WorkItem>,
        results: tokio::sync::mpsc::UnboundedSender<ResultFrame>,
    ) -> tokio::task::JoinHandle<()> {
        tokio::spawn(async move {
            let mut tasks = tokio::task::JoinSet::new();

            loop {
                tokio::select! {
                    Some(work) = incoming.recv() => {
                        let dispatch = registry.dispatch(
                            &work.id,
                            &work.task_type,
                            &work.payload,
                        );

                        match dispatch {
                            Dispatch::Run(future) => {
                                let results = results.clone();
                                let id = work.id.clone();

                                tasks.spawn(async move {
                                    let result = future.await;
                                    let _ = results.send(ResultFrame {
                                        id,
                                        task_result: result,
                                    });
                                });
                            }

                            Dispatch::Err(err) => {
                                let _ = results.send(ResultFrame {
                                    id: work.id.clone(),
                                    task_result: Err(err),
                                });
                            }
                        }
                    }

                    Some(result) = tasks.join_next(), if !tasks.is_empty() => {
                        if let Err(err) = result {
                            eprintln!("Task failed: {err}");
                        }
                    }

                    else => break,
                }
            }

            // Wait for remaining tasks to finish.
            while let Some(result) = tasks.join_next().await {
                if let Err(err) = result {
                    eprintln!("Task failed: {err}");
                }
            }
        })
    }
}

pub struct WorkItem { pub id: String, pub task_type: String, pub payload: serde_json::Value }
pub struct ResultFrame { /* TaskResult + id already inside */
    pub id: String,
    pub task_result: Result<serde_json::Value, TaskError>

}
