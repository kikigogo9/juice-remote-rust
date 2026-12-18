//! Task registry integration tests.

#![allow(clippy::unwrap_used, clippy::expect_used)]

use futures::executor::block_on;
use juice_remote_core::{
    registry::{Dispatch, Registry, RegistryError},
    task::Task,
};
use serde::Deserialize;
use serde_json::json;

#[derive(Debug, Deserialize)]
struct Ping {
    message: String,
}

impl Task for Ping {
    fn type_name() -> &'static str {
        "Ping"
    }
}

#[derive(Debug, Deserialize)]
struct Pong {
    message: String,
}

impl Task for Pong {
    fn type_name() -> &'static str {
        "Pong"
    }
}

#[test]
fn sync_handler_round_trip() {
    let mut registry = Registry::new();
    registry
        .register::<Ping, _>(|p| Ok(json!(p.message)))
        .unwrap();

    let payload = json!({"message": "hello"});
    let dispatch = registry.dispatch("id1", "Ping", &payload);
    match dispatch {
        Dispatch::Run(fut) => {
            let result = block_on(fut).unwrap();
            assert_eq!(result, json!("hello"));
        }
        _ => panic!("expected Run"),
    }
}

#[test]
fn async_handler_round_trip() {
    let mut registry = Registry::new();
    registry
        .register_async::<Ping, _, _>(|p| async move { Ok(json!(p.message.to_uppercase())) })
        .unwrap();

    let payload = json!({"message": "hello"});
    let dispatch = registry.dispatch("id2", "Ping", &payload);
    match dispatch {
        Dispatch::Run(fut) => {
            let result = block_on(fut).unwrap();
            assert_eq!(result, json!("HELLO"));
        }
        _ => panic!("expected Run"),
    }
}

#[test]
fn unknown_type() {
    let registry = Registry::new();
    let payload = json!({"foo": "bar"});
    let dispatch = registry.dispatch("id3", "UnknownTask", &payload);
    match dispatch {
        Dispatch::Err(err) => {
            assert_eq!(err.ename, "ValueError");
            assert_eq!(err.evalue, "Unknown task type: UnknownTask");
        }
        _ => panic!("expected Err"),
    }
}

#[test]
fn payload_validation_missing_field() {
    let mut registry = Registry::new();
    registry
        .register::<Ping, _>(|p| Ok(json!(p.message)))
        .unwrap();

    let payload = json!({});
    let dispatch = registry.dispatch("id4", "Ping", &payload);
    match dispatch {
        Dispatch::Run(fut) => {
            let err = block_on(fut).unwrap_err();
            assert_eq!(err.ename, "ValidationError");
            assert!(err.evalue.contains("missing field"));
        }
        _ => panic!("expected Run with validation error"),
    }
}

#[test]
fn payload_validation_extra_field_tolerated() {
    let mut registry = Registry::new();
    registry
        .register::<Ping, _>(|p| Ok(json!(p.message)))
        .unwrap();

    let payload = json!({"message": "hello", "extra": 123});
    let dispatch = registry.dispatch("id5", "Ping", &payload);
    match dispatch {
        Dispatch::Run(fut) => {
            let result = block_on(fut).unwrap();
            assert_eq!(result, json!("hello"));
        }
        _ => panic!("expected Run"),
    }
}

#[test]
fn re_registration_same_type() {
    let mut registry = Registry::new();
    registry
        .register::<Ping, _>(|p| Ok(json!(p.message)))
        .unwrap();
    registry
        .register::<Ping, _>(|_p| Ok(json!("updated")))
        .unwrap();

    let payload = json!({"message": "hello"});
    let dispatch = registry.dispatch("id6", "Ping", &payload);
    match dispatch {
        Dispatch::Run(fut) => {
            let result = block_on(fut).unwrap();
            assert_eq!(result, json!("updated"));
        }
        _ => panic!("expected Run"),
    }
}

#[test]
fn re_registration_conflicting_type() {
    let mut registry = Registry::new();
    registry
        .register::<Ping, _>(|p| Ok(json!(p.message)))
        .unwrap();

    #[derive(Deserialize)]
    struct OtherPing {
        message: String,
    }
    impl Task for OtherPing {
        fn type_name() -> &'static str {
            "Ping"
        }
    }

    let result = registry.register::<OtherPing, _>(|p| Ok(json!(p.message)));
    assert!(matches!(result, Err(RegistryError::NameConflict { .. })));
}

#[test]
fn concurrent_handlers() {
    let mut registry = Registry::new();
    registry
        .register_async::<Ping, _, _>(|p| async move { Ok(json!(p.message)) })
        .unwrap();
    registry
        .register_async::<Pong, _, _>(|p| async move { Ok(json!(p.message.to_uppercase())) })
        .unwrap();

    let payload1 = json!({"message": "hello"});
    let payload2 = json!({"message": "world"});
    let d1 = registry.dispatch("id1", "Ping", &payload1);
    let d2 = registry.dispatch("id2", "Pong", &payload2);

    let (r1, r2) = block_on(async {
        match (d1, d2) {
            (Dispatch::Run(f1), Dispatch::Run(f2)) => futures::future::join(f1, f2).await,
            _ => panic!("expected Run"),
        }
    });

    assert!(matches!(r1, Ok(v) if v == json!("hello")));
    assert!(matches!(r2, Ok(v) if v == json!("WORLD")));
}
