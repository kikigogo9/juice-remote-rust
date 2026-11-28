//! juice-remote: tokio runtime + public API.
//!
//! Connects to a Juice edge over WebSocket, announces a remote name, and serves
//! task pushes from the server. Also publishes and subscribes bus events.

/// The single-writer task and shutdown helpers for one connection.
pub mod channel;
/// Configuration resolution (CLI > env > `remote.toml` > defaults).
pub mod config;
/// Task dispatcher: receives work items and emits result frames.
pub mod dispatch;
/// Operational errors for the async remote client.
pub mod error;
/// Events transport: publish and subscribe over the Juice edge.
pub mod events;
/// Automatic reconnect for the Reverse Channel client.
pub mod reconnect;
/// Reverse Channel client: public API and single-connection state machine.
pub mod remote;
/// WebSocket connection helper.
pub mod ws;

pub use error::RemoteError;
pub use events::{Event, Publisher, Subscriber};
pub use remote::RemoteService;
