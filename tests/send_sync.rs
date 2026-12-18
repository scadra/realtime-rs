//! The public types are `Send + Sync`, and the futures are `Send`, so they
//! work with `tokio::spawn`. These are compile-time checks: a change that
//! breaks one fails to compile.

// The futures of the default transport run on Tokio, which wasm32 does not
// have.
#![cfg(not(target_arch = "wasm32"))]

use std::future::Future;

use supabase_realtime::{
    ErrorKind, HeartbeatEvent, Heartbeats, RealtimeClient, RealtimeClientBuilder,
    RealtimeClientStatus, RealtimeError, StatusChanges, TungsteniteTransport, WebSocketConnection,
    WebSocketEvent, WebSocketFrame,
};

/// Checks that `T` is `Send + Sync`.
fn send_sync<T: Send + Sync>() {}

/// Checks that `T` is `Send`.
fn send<T: Send>() {}

/// Checks that the future `call` returns can go to `tokio::spawn`, with no
/// value to call it.
fn send_future<T, F>(_call: impl FnOnce(T) -> F)
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
}

#[test]
fn the_public_types_are_send_and_sync() {
    send_sync::<ErrorKind>();
    send_sync::<HeartbeatEvent>();
    send_sync::<Heartbeats>();
    send_sync::<RealtimeClient>();
    send_sync::<RealtimeClientBuilder>();
    send_sync::<RealtimeClientStatus>();
    send_sync::<RealtimeError>();
    send_sync::<StatusChanges>();
    send_sync::<TungsteniteTransport>();
    send_sync::<WebSocketEvent>();
    send_sync::<WebSocketFrame>();
}

#[test]
fn a_connection_is_send() {
    send::<WebSocketConnection>();
}

#[test]
fn the_futures_are_send() {
    send_future(|client: RealtimeClient| async move { client.connect().await });
    send_future(|client: RealtimeClient| async move { client.disconnect().await });
    send_future(|client: RealtimeClient| async move { client.disconnect_with(4000, "done").await });
    send_future(|mut changes: StatusChanges| async move { changes.next().await });
}
