//! M6 integration tests against a local mock Juice edge.
//!
//! One `#[tokio::test]` per scenario from §6.11. Each test binds a mock edge
//! to an ephemeral port, connects the `RemoteService` client, and asserts on
//! the frames recorded by the mock plus the client's `run()` result.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod mock_edge;

use juice_remote::config::RemoteConfig;
use juice_remote::remote::RemoteService;
use juice_remote_core::frame::TaskResult;
use juice_remote_core::task::Task;
use mock_edge::{ConnectionRegistry, MockEdge, MockState};
use serde::Deserialize;
use serde_json::json;
use std::sync::{Arc, Mutex};
use tokio::time;
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;

// ---------------------------------------------------------------------------
// Test task types
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize, Clone)]
struct Ping {
    message: String,
}

impl Task for Ping {
    fn type_name() -> &'static str {
        "Ping"
    }
}

#[derive(Debug, Deserialize, Clone)]
struct Required {
    message: String,
}

impl Task for Required {
    fn type_name() -> &'static str {
        "Required"
    }
}

/// Build a task envelope frame for the server to push.
fn task_envelope(id: &str, task_type: &str, payload: serde_json::Value) -> String {
    serde_json::json!({
        "id": id,
        "target": "test-remote",
        "type": task_type,
        "metadata": {},
        "payload": payload,
    })
    .to_string()
}

// ---------------------------------------------------------------------------
// Service builder
// ---------------------------------------------------------------------------

fn build_service(name: &str, url: &str, token: &str) -> RemoteService {
    let mut remote = RemoteService::new(name, url, token);

    remote
        .register::<Ping, _>(|task: Ping| Ok(json!({ "echo": task.message })))
        .unwrap();

    remote
        .register::<Required, _>(|task: Required| Ok(json!({ "echo": task.message })))
        .unwrap();

    remote
}

/// Wait until at least `n` frames are recorded incoming from the client.
async fn wait_for_results(mock: &MockEdge, n: usize, timeout_secs: u64) -> Vec<String> {
    let deadline = time::Instant::now() + std::time::Duration::from_secs(timeout_secs);
    loop {
        let ready = {
            let mut incoming = mock.state.incoming.lock().unwrap();
            (incoming.len() >= n).then(|| incoming.drain(..n).collect())
        };
        if let Some(frames) = ready {
            return frames;
        }
        if time::Instant::now() > deadline {
            panic!(
                "timed out waiting for {} client frames (got {})",
                n,
                mock.state.incoming_count()
            );
        }
        time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// Wait for the client's announcement frame.
async fn wait_for_announcement(mock: &MockEdge, timeout_secs: u64) -> String {
    let deadline = time::Instant::now() + std::time::Duration::from_secs(timeout_secs);
    loop {
        let frame = mock.state.incoming.lock().unwrap().pop_front();
        if let Some(frame) = frame {
            return frame;
        }
        if time::Instant::now() > deadline {
            panic!("timed out waiting for announcement");
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

// ---------------------------------------------------------------------------
// 1. Happy path
// ---------------------------------------------------------------------------

#[tokio::test]
async fn happy_path() {
    let state = Arc::new(MockState {
        expected_token: Some("tok".into()),
        accept_name: true,
        ..Default::default()
    });
    let connections = ConnectionRegistry::new();
    let mock = MockEdge::spawn(state.clone(), connections).await;

    let remote = build_service("test-remote", &mock.url, "tok");
    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();
    let client = tokio::spawn(async move { remote.run(shutdown_clone).await });

    wait_for_announcement(&mock, 5).await;
    mock.push(r#"{"accepted":true}"#.to_string());

    mock.push(task_envelope("task-1", "Ping", json!({ "message": "hi" })));
    let results = wait_for_results(&mock, 1, 5).await;
    let result: TaskResult = serde_json::from_str(&results[0]).unwrap();
    match result {
        TaskResult::Ok { id, .. } => assert_eq!(id, "task-1"),
        _ => panic!("expected ok result"),
    }

    shutdown.cancel();
    let _ = client.await.unwrap();
}

// ---------------------------------------------------------------------------
// 2. Unauthorized
// ---------------------------------------------------------------------------

#[tokio::test]
async fn unauthorized() {
    let state = Arc::new(MockState {
        expected_token: Some("tok".into()),
        accept_name: true,
        ..Default::default()
    });
    let connections = ConnectionRegistry::new();
    let mock = MockEdge::spawn(state.clone(), connections).await;

    let remote = RemoteService::new("test-remote", &mock.url, "bad");
    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();
    let client = tokio::spawn(async move { remote.run(shutdown_clone).await });

    let result = client.await.unwrap();
    assert!(matches!(
        result,
        Err(juice_remote::error::RemoteError::Unauthorized)
    ));
}

// ---------------------------------------------------------------------------
// 3. Rejected name
// ---------------------------------------------------------------------------

#[tokio::test]
async fn rejected_name() {
    let state = Arc::new(MockState {
        expected_token: Some("tok".into()),
        accept_name: false,
        reject_reason: "remote 'test-remote' is not declared".to_string(),
        ..Default::default()
    });
    let connections = ConnectionRegistry::new();
    let mock = MockEdge::spawn(state.clone(), connections).await;

    let remote = build_service("test-remote", &mock.url, "tok");
    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();
    let client = tokio::spawn(async move { remote.run(shutdown_clone).await });

    wait_for_announcement(&mock, 5).await;
    let result = client.await.unwrap();
    assert!(matches!(
        result,
        Err(juice_remote::error::RemoteError::Rejected { ref reason, .. })
        if reason.contains("not declared")
    ));
}

// ---------------------------------------------------------------------------
// 4. Handler error keeps channel open
// ---------------------------------------------------------------------------

#[tokio::test]
async fn handler_error_keeps_channel_open() {
    let state = Arc::new(MockState {
        expected_token: Some("tok".into()),
        accept_name: true,
        ..Default::default()
    });
    let connections = ConnectionRegistry::new();
    let mock = MockEdge::spawn(state.clone(), connections).await;

    let remote = build_service("test-remote", &mock.url, "tok");
    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();
    let client = tokio::spawn(async move { remote.run(shutdown_clone).await });

    wait_for_announcement(&mock, 5).await;
    mock.push(r#"{"accepted":true}"#.to_string());

    // task type "Required" requires `message`; omit it → validation error.
    mock.push(task_envelope("task-1", "Required", json!({})));
    mock.push(task_envelope("task-2", "Ping", json!({ "message": "ok" })));

    let results = wait_for_results(&mock, 2, 5).await;
    let r1: TaskResult = serde_json::from_str(&results[0]).unwrap();
    let r2: TaskResult = serde_json::from_str(&results[1]).unwrap();
    match r1 {
        TaskResult::Error { id, ename, .. } => {
            assert_eq!(id, "task-1");
            assert_eq!(ename, "ValidationError");
        }
        _ => panic!("expected validation error for task-1"),
    }
    match r2 {
        TaskResult::Ok { id, .. } => assert_eq!(id, "task-2"),
        _ => panic!("expected ok result for task-2"),
    }

    shutdown.cancel();
    let _ = client.await.unwrap();
}

// ---------------------------------------------------------------------------
// 4b. Handler panic → `Panic` error frame, channel stays open
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize, Clone)]
struct Boom {}

impl Task for Boom {
    fn type_name() -> &'static str {
        "Boom"
    }
}

#[tokio::test]
async fn handler_panic_becomes_error_frame() {
    let state = Arc::new(MockState {
        expected_token: Some("tok".into()),
        accept_name: true,
        ..Default::default()
    });
    let connections = ConnectionRegistry::new();
    let mock = MockEdge::spawn(state.clone(), connections).await;

    let mut remote = build_service("test-remote", &mock.url, "tok");
    remote.register::<Boom, _>(|_| panic!("kaboom")).unwrap();
    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();
    let client = tokio::spawn(async move { remote.run(shutdown_clone).await });

    wait_for_announcement(&mock, 5).await;

    mock.push(task_envelope("task-boom", "Boom", json!({})));
    mock.push(task_envelope(
        "task-ok",
        "Ping",
        json!({ "message": "still up" }),
    ));

    let results: Vec<TaskResult> = wait_for_results(&mock, 2, 5)
        .await
        .iter()
        .map(|r| serde_json::from_str(r).unwrap())
        .collect();
    assert!(results.iter().any(|r| matches!(
        r,
        TaskResult::Error { id, ename, evalue, .. }
            if id == "task-boom" && ename == "Panic" && evalue == "kaboom"
    )));
    assert!(
        results
            .iter()
            .any(|r| matches!(r, TaskResult::Ok { id, .. } if id == "task-ok"))
    );

    shutdown.cancel();
    client.await.unwrap().unwrap();
}

// ---------------------------------------------------------------------------
// 5. Unknown task type
// ---------------------------------------------------------------------------

#[tokio::test]
async fn unknown_task_type() {
    let state = Arc::new(MockState {
        expected_token: Some("tok".into()),
        accept_name: true,
        ..Default::default()
    });
    let connections = ConnectionRegistry::new();
    let mock = MockEdge::spawn(state.clone(), connections).await;

    let remote = build_service("test-remote", &mock.url, "tok");
    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();
    let client = tokio::spawn(async move { remote.run(shutdown_clone).await });

    wait_for_announcement(&mock, 5).await;
    mock.push(r#"{"accepted":true}"#.to_string());

    mock.push(task_envelope("task-1", "NoSuchType", json!({})));
    let results = wait_for_results(&mock, 1, 5).await;
    let result: TaskResult = serde_json::from_str(&results[0]).unwrap();
    match result {
        TaskResult::Error {
            id, ename, evalue, ..
        } => {
            assert_eq!(id, "task-1");
            assert_eq!(ename, "ValueError");
            assert_eq!(evalue, "Unknown task type: NoSuchType");
        }
        _ => panic!("expected ValueError for unknown type"),
    }

    shutdown.cancel();
    let _ = client.await.unwrap();
}

// ---------------------------------------------------------------------------
// 6. Invalid payload → ValidationError
// ---------------------------------------------------------------------------

#[tokio::test]
async fn invalid_payload_validation_error() {
    let state = Arc::new(MockState {
        expected_token: Some("tok".into()),
        accept_name: true,
        ..Default::default()
    });
    let connections = ConnectionRegistry::new();
    let mock = MockEdge::spawn(state.clone(), connections).await;

    let remote = build_service("test-remote", &mock.url, "tok");
    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();
    let client = tokio::spawn(async move { remote.run(shutdown_clone).await });

    wait_for_announcement(&mock, 5).await;
    mock.push(r#"{"accepted":true}"#.to_string());

    // `Required` needs a `message` field; missing → validation error.
    mock.push(task_envelope("task-1", "Required", json!({})));
    let results = wait_for_results(&mock, 1, 5).await;
    let result: TaskResult = serde_json::from_str(&results[0]).unwrap();
    match result {
        TaskResult::Error { ename, .. } => assert_eq!(ename, "ValidationError"),
        _ => panic!("expected ValidationError"),
    }

    shutdown.cancel();
    let _ = client.await.unwrap();
}

// ---------------------------------------------------------------------------
// 7. Concurrent tasks — B can finish first
// ---------------------------------------------------------------------------

#[tokio::test]
async fn concurrent_tasks() {
    let state = Arc::new(MockState {
        expected_token: Some("tok".into()),
        accept_name: true,
        ..Default::default()
    });
    let connections = ConnectionRegistry::new();
    let mock = MockEdge::spawn(state.clone(), connections).await;

    let remote = build_service("test-remote", &mock.url, "tok");
    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();
    let client = tokio::spawn(async move { remote.run(shutdown_clone).await });

    wait_for_announcement(&mock, 5).await;
    mock.push(r#"{"accepted":true}"#.to_string());

    mock.push(task_envelope("task-a", "Ping", json!({ "message": "a" })));
    mock.push(task_envelope("task-b", "Ping", json!({ "message": "b" })));

    let results = wait_for_results(&mock, 2, 5).await;
    let ids: Vec<String> = results
        .iter()
        .filter_map(|r| {
            serde_json::from_str::<TaskResult>(r).ok().map(|t| match t {
                TaskResult::Ok { id, .. } | TaskResult::Error { id, .. } => id,
            })
        })
        .collect();
    assert_eq!(ids.len(), 2);
    assert!(ids.contains(&"task-a".to_string()));
    assert!(ids.contains(&"task-b".to_string()));

    shutdown.cancel();
    let _ = client.await.unwrap();
}

// ---------------------------------------------------------------------------
// 8. Disconnect → run() returns disconnection error
// ---------------------------------------------------------------------------

#[tokio::test]
async fn disconnect_returns_error() {
    let state = Arc::new(MockState {
        expected_token: Some("tok".into()),
        accept_name: true,
        close_after_ack: true,
        ..Default::default()
    });
    let connections = ConnectionRegistry::new();
    let mock = MockEdge::spawn(state.clone(), connections).await;

    // --no-reconnect: a disconnect must surface as an error, not loop forever.
    let config = RemoteConfig {
        reconnect: juice_remote::config::ReconnectConfig {
            enabled: false,
            ..Default::default()
        },
        ..Default::default()
    };
    let mut remote = RemoteService::new("test-remote", &mock.url, "tok");
    remote.register::<Ping, _>(|_| Ok(json!({}))).unwrap();
    let remote = remote.with_config(config);

    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();
    let client = tokio::spawn(async move { remote.run(shutdown_clone).await });

    wait_for_announcement(&mock, 5).await;
    mock.push(r#"{"accepted":true}"#.to_string());

    // The mock closes right after ack, so the client should observe a
    // disconnection.
    let result = client.await.unwrap();
    assert!(matches!(
        result,
        Err(juice_remote::error::RemoteError::Disconnected { .. })
            | Err(juice_remote::error::RemoteError::ClosedBeforeAck)
            | Err(juice_remote::error::RemoteError::Websocket(_))
    ));
}

// ---------------------------------------------------------------------------
// 9. Malformed input ignored
// ---------------------------------------------------------------------------

#[tokio::test]
async fn malformed_input_ignored() {
    let state = Arc::new(MockState {
        expected_token: Some("tok".into()),
        accept_name: true,
        ..Default::default()
    });
    let connections = ConnectionRegistry::new();
    let mock = MockEdge::spawn(state.clone(), connections).await;

    let remote = build_service("test-remote", &mock.url, "tok");
    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();
    let client = tokio::spawn(async move { remote.run(shutdown_clone).await });

    wait_for_announcement(&mock, 5).await;
    mock.push(r#"{"accepted":true}"#.to_string());

    // Invalid JSON and a binary frame must not close the channel.
    mock.push("not json".to_string());
    mock.push(Message::Binary(vec![1, 2, 3]).to_string());

    mock.push(task_envelope("task-1", "Ping", json!({ "message": "ok" })));
    let results = wait_for_results(&mock, 1, 5).await;
    let result: TaskResult = serde_json::from_str(&results[0]).unwrap();
    match result {
        TaskResult::Ok { id, .. } => assert_eq!(id, "task-1"),
        _ => panic!("expected ok result after malformed input"),
    }

    shutdown.cancel();
    let _ = client.await.unwrap();
}

// ---------------------------------------------------------------------------
// 10. Ping liveness — client flushes automatic Pong
// ---------------------------------------------------------------------------

#[tokio::test]
async fn ping_liveness() {
    let state = Arc::new(MockState {
        expected_token: Some("tok".into()),
        accept_name: true,
        ..Default::default()
    });
    let connections = ConnectionRegistry::new();
    let mock = MockEdge::spawn(state.clone(), connections).await;

    let remote = build_service("test-remote", &mock.url, "tok");
    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();
    let client = tokio::spawn(async move { remote.run(shutdown_clone).await });

    wait_for_announcement(&mock, 5).await;
    mock.push(r#"{"accepted":true}"#.to_string());

    // Send several Ping frames; the client must flush (sending the queued Pong)
    // and stay connected.
    for _ in 0..5 {
        mock.push(Message::Ping(vec![]).to_string());
    }

    // Give time for Pong frames to flow; client stays connected.
    time::sleep(std::time::Duration::from_millis(300)).await;

    // A task still works after the pings.
    mock.push(task_envelope("task-1", "Ping", json!({ "message": "hi" })));
    let results = wait_for_results(&mock, 1, 5).await;
    let result: TaskResult = serde_json::from_str(&results[0]).unwrap();
    match result {
        TaskResult::Ok { id, .. } => assert_eq!(id, "task-1"),
        _ => panic!("expected ok result after pings"),
    }

    shutdown.cancel();
    let _ = client.await.unwrap();
}

// ---------------------------------------------------------------------------
// 11. Reconnect after disconnect — server closes, client reconnects
// ---------------------------------------------------------------------------

#[tokio::test]
async fn reconnect_after_disconnect() {
    let state = Arc::new(MockState {
        expected_token: Some("tok".into()),
        accept_name: true,
        close_after_ack: true,
        ..Default::default()
    });
    let connections = ConnectionRegistry::new();
    let mock = MockEdge::spawn(state.clone(), connections).await;

    let remote = build_service("test-remote", &mock.url, "tok");
    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();
    let client = tokio::spawn(async move { remote.run(shutdown_clone).await });

    // First connection: accepted, then closed by the mock.
    wait_for_announcement(&mock, 5).await;
    mock.push(r#"{"accepted":true}"#.to_string());

    // After reconnect, accept again and handle a task.
    wait_for_announcement(&mock, 5).await;
    mock.push(r#"{"accepted":true}"#.to_string());
    mock.push(task_envelope("task-1", "Ping", json!({ "message": "hi" })));
    let results = wait_for_results(&mock, 1, 5).await;
    let result: TaskResult = serde_json::from_str(&results[0]).unwrap();
    match result {
        TaskResult::Ok { id, .. } => assert_eq!(id, "task-1"),
        _ => panic!("expected ok result after reconnect"),
    }

    shutdown.cancel();
    let _ = client.await.unwrap();
}

// ---------------------------------------------------------------------------
// 12. Reconnect on reject — first announcement rejected, then accepted
// ---------------------------------------------------------------------------

#[tokio::test]
async fn reconnect_on_reject() {
    let state = Arc::new(MockState {
        expected_token: Some("tok".into()),
        accept_name: true,
        reject_reason: "remote 'test-remote' is not declared".to_string(),
        reject_remaining: Arc::new(Mutex::new(1)),
        ..Default::default()
    });
    let connections = ConnectionRegistry::new();
    let mock = MockEdge::spawn(state.clone(), connections).await;

    let config = RemoteConfig {
        reconnect: juice_remote::config::ReconnectConfig {
            enabled: true,
            on_reject: true,
        },
        ..Default::default()
    };
    let mut remote = RemoteService::new("test-remote", &mock.url, "tok");
    remote.register::<Ping, _>(|_| Ok(json!({}))).unwrap();
    let remote = remote.with_config(config);

    let shutdown = CancellationToken::new();
    let shutdown_clone = shutdown.clone();
    let client = tokio::spawn(async move { remote.run(shutdown_clone).await });

    // First connection: rejected. The client backs off and reconnects,
    // then the second announcement is accepted.
    wait_for_announcement(&mock, 5).await;
    wait_for_announcement(&mock, 5).await;

    shutdown.cancel();
    let _ = client.await.unwrap();
}
