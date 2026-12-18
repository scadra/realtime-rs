//! # supabase-realtime
//!
//! A client for [Supabase Realtime]: broadcast, presence and Postgres changes
//! over a WebSocket, on native targets and on `wasm32-unknown-unknown`.
//!
//! This crate is at an early stage: it connects, keeps the connection alive
//! with heartbeats, reconnects, and reports the connection status. On wasm32
//! it opens its sockets through the WebSocket of its JavaScript host: a
//! browser, a web worker, Deno, or Node 22 and later. The roadmap to 0.1.0 lists the work in order.
//!
//! ## Design
//!
//! The protocol is a synchronous state machine, the *core*: it takes events
//! (a frame arrived, a timer fired, the user called a method) with the current
//! time, and returns the effects to run (send a frame, arm a timer, report a
//! state). It does no I/O and reads no clock, so every scenario is a plain
//! unit test. An async *shell* runs the effects on a runtime and a WebSocket
//! transport. supabase-swift's `Realtime` module uses the same split.
//!
//! [Supabase Realtime]: https://supabase.com/docs/guides/realtime

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod client;
mod endpoint;
mod error;
mod heartbeat;
mod machine;
mod protocol;
mod shell;
mod status;
mod transport;

pub use client::{Heartbeats, RealtimeClient, RealtimeClientBuilder, StatusChanges};
pub use error::{ErrorKind, RealtimeError, Result};
pub use futures_core;
pub use heartbeat::HeartbeatEvent;
pub use status::RealtimeClientStatus;
// tokio-tungstenite opens sockets over TCP, which wasm32 does not have.
#[cfg(not(target_arch = "wasm32"))]
pub use transport::TungsteniteTransport;
// wasm32 opens sockets through the WebSocket of its JavaScript host.
#[cfg(target_arch = "wasm32")]
pub use transport::WebSysTransport;
pub use transport::{
    BoxFuture, WebSocketConnection, WebSocketEvent, WebSocketFrame, WebSocketSink,
    WebSocketTransport,
};
