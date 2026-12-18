//! M8 integration tests for the events pub/sub transport against a local mock
//! Juice edge.
//!
//! Scenarios (per §M8):
//! - publisher sends exactly one binary multipart frame `[topic, event_json]`
//!   then closes.
//! - subscriber receives a matching frame.
//! - subscriber ignores frames for un-subscribed topics, stray text frames,
//!   and empty frames.
//! - ambiguous subscription → error before connecting.

#![allow(clippy::unwrap_used, clippy::expect_used)]

mod mock_edge;

use juice_remote::events::{Event, Publisher, Subscriber};
use juice_remote_core::multipart::{decode, encode};
use juice_remote_core::topic::zmq_topic;
use mock_edge::{ConnectionRegistry, MockEdge, MockState};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::sync::Arc;

// ---------------------------------------------------------------------------
// Test event types
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
struct TemperatureReading {
    value: f64,
    unit: String,
}

impl Event for TemperatureReading {
    fn name() -> &'static str {
        "TemperatureReading"
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Alert {
    level: String,
}

impl Event for Alert {
    fn name() -> &'static str {
        "Alert"
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn build_publisher(url: &str, token: &str) -> Publisher {
    Publisher::new(url.to_string(), token.to_string(), 50 * 1024 * 1024)
}

fn build_subscriber(url: &str, token: &str) -> Subscriber {
    Subscriber::new(url.to_string(), token.to_string(), 50 * 1024 * 1024)
}

// ---------------------------------------------------------------------------
// 1. Publisher sends exactly one binary multipart frame then closes
// ---------------------------------------------------------------------------

#[tokio::test]
async fn publisher_sends_binary_multipart_frame() {
    let state = Arc::new(MockState {
        expected_token: Some("tok".into()),
        ..Default::default()
    });
    let connections = ConnectionRegistry::new();
    let mock = MockEdge::spawn(state.clone(), connections).await;

    let publisher = build_publisher(&mock.url, "tok");
    let topic = zmq_topic("TemperatureReading", None);
    let event = TemperatureReading {
        value: 42.0,
        unit: "celsius".into(),
    };

    publisher
        .publish(&topic, event.to_json().as_bytes())
        .await
        .unwrap();

    // The client should have connected and sent one binary frame.
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let binary = mock.state.incoming_binary.lock().unwrap();
    assert_eq!(binary.len(), 1);
    let parts = decode(&binary[0]).unwrap();
    assert_eq!(parts[0], topic.as_slice());
    assert_eq!(parts[1], event.to_json().as_bytes());
    let _ = state;
    let _ = connections;
    let _ = mock;
}

// ---------------------------------------------------------------------------
// 2. Subscriber receives a matching frame
// ---------------------------------------------------------------------------

#[tokio::test]
async fn subscriber_receives_matching_frame() {
    let state = Arc::new(MockState {
        expected_token: Some("tok".into()),
        ..Default::default()
    });
    let connections = ConnectionRegistry::new();
    let mock = MockEdge::spawn(state.clone(), connections).await;

    let mut subscriber = build_subscriber(&mock.url, "tok");
    subscriber.subscribe::<TemperatureReading>().unwrap();

    let client = tokio::spawn(async move {
        let event: TemperatureReading = subscriber.get().await.unwrap();
        (event.value, event.unit)
    });

    // Give the subscriber time to connect.
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    // Push a matching binary multipart frame [topic, event_json].
    let topic = zmq_topic("TemperatureReading", None);
    let event = TemperatureReading {
        value: 7.5,
        unit: "celsius".into(),
    };
    let frame = encode(&[topic.as_slice(), event.to_json().as_bytes()]);
    mock.push_binary(frame);

    let (value, unit) = client.await.unwrap();
    assert_eq!(value, 7.5);
    assert_eq!(unit, "celsius");

    let _ = state;
    let _ = connections;
    let _ = mock;
}

// ---------------------------------------------------------------------------
// 3. Subscriber ignores un-subscribed topics, stray text, empty frames
// ---------------------------------------------------------------------------

#[tokio::test]
async fn subscriber_ignores_unmatched_and_stray_frames() {
    let state = Arc::new(MockState {
        expected_token: Some("tok".into()),
        ..Default::default()
    });
    let connections = ConnectionRegistry::new();
    let mock = MockEdge::spawn(state.clone(), connections).await;

    let mut subscriber = build_subscriber(&mock.url, "tok");
    subscriber.subscribe::<TemperatureReading>().unwrap();

    let client = tokio::spawn(async move {
        let event: TemperatureReading = subscriber.get().await.unwrap();
        event.value
    });

    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    // Unsubscribed topic: skipped.
    let alert_topic = zmq_topic("Alert", None);
    let alert_frame = encode(&[
        alert_topic.as_slice(),
        json!({"level": "high"}).to_string().as_bytes(),
    ]);
    mock.push_binary(alert_frame);

    // Stray text frame: ignored.
    mock.push(r#"not a bus frame"#.to_string());

    // Empty multipart frame: skipped.
    mock.push_binary(encode(&[]));

    // Then a matching frame.
    let topic = zmq_topic("TemperatureReading", None);
    let event = TemperatureReading {
        value: 9.0,
        unit: "kelvin".into(),
    };
    let frame = encode(&[topic.as_slice(), event.to_json().as_bytes()]);
    mock.push_binary(frame);

    let value = client.await.unwrap();
    assert_eq!(value, 9.0);

    let _ = state;
    let _ = connections;
    let _ = mock;
}

// ---------------------------------------------------------------------------
// 4. Non-ambiguous subscription succeeds
// ---------------------------------------------------------------------------

#[tokio::test]
async fn non_ambiguous_subscription_succeeds() {
    let state = Arc::new(MockState {
        expected_token: Some("tok".into()),
        ..Default::default()
    });
    let connections = ConnectionRegistry::new();
    let mock = MockEdge::spawn(state.clone(), connections).await;

    let mut subscriber = build_subscriber(&mock.url, "tok");
    subscriber.subscribe::<TemperatureReading>().unwrap();

    // TemperatureReading vs Alert: no ambiguity, so this succeeds.
    assert!(subscriber.subscribe::<Alert>().is_ok());
    let _ = mock;
    let _ = state;
    let _ = connections;
}

// ---------------------------------------------------------------------------
// 5. get::<T>() returns only frames addressed to T
// ---------------------------------------------------------------------------

#[tokio::test]
async fn get_skips_frames_for_other_subscribed_types() {
    let state = Arc::new(MockState {
        expected_token: Some("tok".into()),
        ..Default::default()
    });
    let connections = ConnectionRegistry::new();
    let mock = MockEdge::spawn(state.clone(), connections).await;

    let mut subscriber = build_subscriber(&mock.url, "tok");
    subscriber.subscribe::<TemperatureReading>().unwrap();
    subscriber.subscribe::<Alert>().unwrap();

    let client = tokio::spawn(async move {
        let alert: Alert = subscriber.get().await.unwrap();
        alert.level
    });

    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    // Subscribed, but not the type being awaited: skipped, not mis-decoded.
    let reading = TemperatureReading {
        value: 1.0,
        unit: "kelvin".into(),
    };
    let temp_topic = zmq_topic("TemperatureReading", None);
    mock.push_binary(encode(&[
        temp_topic.as_slice(),
        reading.to_json().as_bytes(),
    ]));

    let alert_topic = zmq_topic("Alert", Some("lab"));
    mock.push_binary(encode(&[
        alert_topic.as_slice(),
        json!({"level": "high"}).to_string().as_bytes(),
    ]));

    assert_eq!(client.await.unwrap(), "high");
}

#[tokio::test]
async fn get_without_subscribe_errors_instead_of_hanging() {
    let mut subscriber = build_subscriber("ws://127.0.0.1:1", "tok");
    let result = subscriber.get::<Alert>().await;
    assert!(matches!(
        result,
        Err(juice_remote::RemoteError::Protocol(_))
    ));
}
