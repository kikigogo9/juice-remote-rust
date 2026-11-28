
use futures::executor::block_on;
use juice_remote_core::registry::{Dispatch, Registry, RegistryError};
use juice_remote_core::task::{Task};
use serde::Deserialize;

// Test task types

#[derive(Debug, Deserialize)]
struct EchoTask {
    message: String,
}

impl Task for EchoTask {
    fn type_name() -> &'static str {
        "EchoTask"
    }
}

#[derive(Debug, Deserialize)]
struct RequiredFieldTask {
    name: String,
}

impl Task for RequiredFieldTask {
    fn type_name() -> &'static str {
        "RequiredFieldTask"
    }
}

#[derive(Debug, Deserialize)]
struct OtherTask {
    #[allow(dead_code)]
    value: String,
}

impl Task for OtherTask {
    fn type_name() -> &'static str {
        // Deliberately uses the same wire name as EchoTask
        "EchoTask"
    }
}

// 1. A synchronous handler can be registered and dispatched.

#[test]
fn sync_handler_round_trip() {
    let mut registry = Registry::default();

    registry
        .register::<EchoTask, _>(|task| {
            Ok(serde_json::json!({
                "message": task.message
            }))
        })
        .unwrap();

    let payload = serde_json::json!({
        "message": "hello"
    });

    let result = match registry.dispatch("task-1", "EchoTask", &payload) {
        Dispatch::Run(future) => block_on(future).unwrap(),
        Dispatch::Err(error) => panic!("Unexpected dispatch error: {error:?}"),
    };

    assert_eq!(result, serde_json::json!({
        "message": "hello"
    }));
}

// 2. An asynchronous handler can be registered and dispatched.

#[test]
fn async_handler_round_trip() {
    let mut registry = Registry::default();

    registry
        .register_async::<EchoTask, _, _>(|task| async move {
            Ok(serde_json::json!({
                "message": task.message.to_uppercase()
            }))
        })
        .unwrap();

    let payload = serde_json::json!({
        "message": "hello"
    });

    let result = match registry.dispatch("task-2", "EchoTask", &payload) {
        Dispatch::Run(future) => block_on(future).unwrap(),
        Dispatch::Err(error) => panic!("Unexpected dispatch error: {error:?}"),
    };

    assert_eq!(result, serde_json::json!({
        "message": "HELLO"
    }));
}

// 3. An unknown task type returns the expected error.

#[test]
fn unknown_task_type_returns_error() {
    let registry = Registry::default();
    let payload = serde_json::json!({});

    match registry.dispatch("task-3", "DoesNotExist", &payload) {
        Dispatch::Err(error) => {
            assert_eq!(error.ename, "ValueError");
            assert_eq!(error.evalue, "Unknown task type: DoesNotExist");
            assert_eq!(error.traceback, "");
        }
        Dispatch::Run(_) => panic!("Expected an unknown-task error"),
    }
}

// 4a. Missing required fields cause validation errors.

#[tokio::test]
async fn missing_required_field_returns_validation_error() {
    let payload = serde_json::json!({});

    // 1. Verify Serde
    let direct = serde_json::from_value::<RequiredFieldTask>(payload.clone());
    assert!(direct.is_err(), "Serde unexpectedly accepted missing name");

    // 2. Verify the registered runner
    let mut registry = Registry::default();

    registry
        .register::<RequiredFieldTask, _>(|task| {
            Ok(serde_json::json!({ "name": task.name }))
        })
        .unwrap();

    let result = match registry.dispatch(
        "task-4",
        "RequiredFieldTask",
        &payload,
    ) {
        Dispatch::Err(error) => Err(error),
        Dispatch::Run(future) => future.await,
    };

    println!("Dispatch result: {:?}", result);

    assert!(
        result.is_err(),
        "Expected a validation error, got successful result: {:?}",
        result
    );
}

// 4b. Extra fields are tolerated.

#[test]
fn extra_unknown_fields_are_accepted() {
    let mut registry = Registry::default();

    registry
        .register::<RequiredFieldTask, _>(|task| {
            Ok(serde_json::json!({ "name": task.name }))
        })
        .unwrap();

    let payload = serde_json::json!({
        "name": "Alice",
        "extra_field": "ignored"
    });

    let result = match registry.dispatch("task-5", "RequiredFieldTask", &payload) {
        Dispatch::Run(future) => block_on(future).unwrap(),
        Dispatch::Err(error) => panic!("Unexpected error: {error:?}"),
    };

    assert_eq!(result, serde_json::json!({
        "name": "Alice"
    }));
}

// 5a. Registering the same task type again replaces its handler.

#[test]
fn re_registering_same_task_type_replaces_handler() {
    let mut registry = Registry::default();

    registry
        .register::<EchoTask, _>(|_| {
            Ok(serde_json::json!({ "handler": "first" }))
        })
        .unwrap();

    registry
        .register::<EchoTask, _>(|_| {
            Ok(serde_json::json!({ "handler": "second" }))
        })
        .unwrap();

    let payload = serde_json::json!({ "message": "hello" });

    let result = match registry.dispatch("task-6", "EchoTask", &payload) {
        Dispatch::Run(future) => block_on(future).unwrap(),
        Dispatch::Err(error) => panic!("Unexpected error: {error:?}"),
    };

    assert_eq!(result, serde_json::json!({
        "handler": "second"
    }));
}

// 5b. Registering a different Rust task type under the same
// wire name causes a name conflict.

#[test]
fn registering_different_task_type_returns_name_conflict() {
    let mut registry = Registry::default();

    registry
        .register::<EchoTask, _>(|_| {
            Ok(serde_json::json!({}))
        })
        .unwrap();

    let result = registry.register::<OtherTask, _>(|_| {
        Ok(serde_json::json!({}))
    });

    assert!(matches!(
        result,
        Err(RegistryError::NameConflict { .. })
    ));
}

// 6. The caller retains the task ID while the handler runs.
//
// Dispatch::Run contains the future, not the ID. The caller
// must use its retained ID when constructing the result frame.

#[test]
fn caller_retains_id_until_dispatch_result_is_built() {
    let mut registry = Registry::default();

    registry
        .register::<EchoTask, _>(|task| {
            Ok(serde_json::json!({ "message": task.message }))
        })
        .unwrap();

    let id = String::from("task-123");
    let payload = serde_json::json!({ "message": "hello" });

    let dispatch = registry.dispatch(&id, "EchoTask", &payload);

    let value = match dispatch {
        Dispatch::Run(future) => block_on(future).unwrap(),
        Dispatch::Err(error) => panic!("Unexpected error: {error:?}"),
    };

    // This is the ID to attach to the eventual TaskResult.
    assert_eq!(id, "task-123");
    assert_eq!(value["message"], "hello");
}

#[tokio::test]
async fn registered_task_executes_successfully() {
    let mut registry = Registry::default();

    registry
        .register::<RequiredFieldTask, _>(|task| {
            Ok(serde_json::json!({
                "name": task.name
            }))
        })
        .unwrap();

    let payload = serde_json::json!({
        "name": "Alice"
    });

    let result = match registry.dispatch(
        "task-6",
        "RequiredFieldTask",
        &payload,
    ) {
        Dispatch::Err(error) => Err(error),
        Dispatch::Run(future) => future.await,
    };

    let output = result.expect("Task execution should succeed");

    assert_eq!(
        output,
        serde_json::json!({ "name": "Alice" })
    );
}

