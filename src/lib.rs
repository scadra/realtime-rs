//! # supabase-realtime
//!
//! A client for [Supabase Realtime]: broadcast, presence and Postgres changes
//! over a WebSocket, on native targets and on `wasm32-unknown-unknown`.
//!
//! This crate is at an early stage: it connects, keeps the connection alive
//! with heartbeats, reconnects, reports the connection status, subscribes,
//! unsubscribes and removes channels, public or
//! [private](RealtimeChannelConfiguration::private), and keeps their access
//! token fresh. A channel sends and receives broadcasts, as JSON or raw bytes,
//! typed by event with [`BroadcastEvent`] or not, and, on request through its
//! [`RealtimeChannelConfiguration`], receives its own broadcasts and waits for
//! the server to acknowledge each broadcast it sends. It also sends broadcasts
//! over HTTP with [`RealtimeChannel::http_send`], with no socket, and on a
//! private channel asks the server to store a broadcast with
//! [`BroadcastOptions`], which a channel that joins later asks the server to
//! replay with [`BroadcastReplay`]. A channel also receives the inserts,
//! updates and deletes of Postgres rows with
//! [`RealtimeChannel::postgres_changes`], of a table or only of the rows a
//! filter of [`PostgresChangesOptions`] matches, built with
//! [`RealtimePostgresFilter`], which quotes the values that need it and joins
//! several conditions with [`RealtimePostgresFilter::and`], and decodes a row
//! as a type with [`PostgresRow::decode`]. [`RealtimeChannel::events`]
//! reports when the server has set up those changes, as
//! [`RealtimeChannelEvent::PostgresChangesReady`], or could not, as
//! [`RealtimeChannelEvent::PostgresChangesFailed`], and a channel can wait
//! for them in its join with
//! [`RealtimeChannelConfiguration::waits_for_postgres_changes`], for at most
//! [`RealtimeChannelConfiguration::postgres_changes_timeout`]. A channel that
//! the server shuts down fails with [`ErrorKind::ChannelClosed`] and the
//! server's reason, while a join that the server closes without a reason
//! fails with [`ErrorKind::ChannelClosedByServer`]. A channel also reads
//! who is present, with [`RealtimeChannel::presence_state`], and follows it
//! with [`RealtimeChannel::presence_states`] or the joins and leaves of
//! [`RealtimeChannel::presence_changes`], under the key that
//! [`RealtimeChannelConfiguration::presence_key`] sets, and decodes the
//! payloads as a type with [`PresenceState::decode`]. Tracking this
//! client's own presence comes next. On wasm32 it opens its sockets through
//! the WebSocket of its JavaScript host: a browser, a web worker, Deno, or
//! Node 22 and later. The roadmap to 0.1.0 lists the work in order.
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
//! ## Logging
//!
//! The client logs with [`tracing`](https://docs.rs/tracing), with
//! supabase-swift's wording: each step at `DEBUG`, an odd answer of the
//! server at `WARN`, and a failure at `ERROR`.
//! Install a subscriber to see the lines, and filter them by the target
//! `supabase_realtime`. A line never holds a token, the API key, or the
//! message of an error: an error shows only its kind and its codes.
//!
//! [Supabase Realtime]: https://supabase.com/docs/guides/realtime

#![forbid(unsafe_code)]
#![warn(missing_docs)]

mod broadcast;
mod broadcast_options;
mod channel;
mod channel_configuration;
mod channel_event;
mod client;
mod endpoint;
mod error;
mod heartbeat;
mod http;
mod log_level;
mod machine;
mod postgres_change;
mod postgres_filter;
mod presence;
mod protocol;
mod shell;
mod status;
mod timestamp;
mod transport;

pub use broadcast::{BroadcastEvent, BroadcastMessage, BroadcastPayload, TypedBroadcastMessage};
pub use broadcast_options::BroadcastOptions;
pub use channel::{
    Broadcasts, ChannelEvents, ChannelStatusChanges, PostgresChanges, PresenceChanges,
    PresenceStates, RealtimeChannel, TypedBroadcasts,
};
pub use channel_configuration::{BroadcastReplay, RealtimeChannelConfiguration};
pub use channel_event::RealtimeChannelEvent;
pub use client::{Heartbeats, RealtimeClient, RealtimeClientBuilder, StatusChanges};
pub use error::{ErrorKind, RealtimeError, Result};
pub use futures_core;
pub use heartbeat::HeartbeatEvent;
pub use log_level::RealtimeServerLogLevel;
pub use postgres_change::{
    PostgresChange, PostgresChangeEvent, PostgresChangeKind, PostgresChangesOptions,
    PostgresColumn, PostgresRow,
};
pub use postgres_filter::{
    RealtimePostgresFilter, RealtimePostgresFilterValue, RealtimePostgresIsValue,
};
pub use presence::{PresenceChange, PresenceEntry, PresenceState};
/// The `serde` version of the `DeserializeOwned` bound of
/// [`BroadcastMessage::decode`].
///
/// Its traits are part of this crate's API: a move to a new `serde` major
/// version is a major release of this crate.
pub use serde;
/// The `serde_json` version of [`BroadcastPayload::Json`].
///
/// Its `Value` is part of this crate's API: a move to a new `serde_json`
/// major version is a major release of this crate.
pub use serde_json;
pub use status::{RealtimeChannelStatus, RealtimeClientStatus};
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
