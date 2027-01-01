//! The public types are `Send + Sync`, and the futures are `Send`, so they
//! work with `tokio::spawn`. These are compile-time checks: a change that
//! breaks one fails to compile.

use std::future::Future;

use supabase_realtime::{
    BroadcastMessage, BroadcastOptions, BroadcastPayload, BroadcastReplay, Broadcasts,
    ChannelEvents, ChannelStatusChanges, ErrorKind, HeartbeatEvent, Heartbeats, PostgresChange,
    PostgresChangeEvent, PostgresChangeKind, PostgresChanges, PostgresChangesOptions,
    PostgresColumn, PostgresRow, PresenceChange, PresenceChanges, PresenceEntry, PresenceState,
    PresenceStates, RealtimeChannel, RealtimeChannelConfiguration, RealtimeChannelEvent,
    RealtimeChannelStatus, RealtimeClient, RealtimeClientBuilder, RealtimeClientStatus,
    RealtimeError, RealtimePostgresFilter, RealtimePostgresIsValue, RealtimeServerLogLevel,
    StatusChanges, TypedBroadcastMessage, TypedBroadcasts, WebSocketConnection, WebSocketEvent,
    WebSocketFrame,
};
// On wasm32 the tests run in Node and in Chrome under wasm-bindgen-test.
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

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
    send_sync::<BroadcastMessage>();
    send_sync::<BroadcastPayload>();
    send_sync::<Broadcasts>();
    send_sync::<ChannelEvents>();
    send_sync::<ChannelStatusChanges>();
    send_sync::<ErrorKind>();
    send_sync::<HeartbeatEvent>();
    send_sync::<Heartbeats>();
    send_sync::<RealtimeChannel>();
    send_sync::<RealtimeChannelStatus>();
    send_sync::<RealtimeClient>();
    send_sync::<RealtimeClientBuilder>();
    send_sync::<RealtimeClientStatus>();
    send_sync::<RealtimeError>();
    send_sync::<RealtimeServerLogLevel>();
    send_sync::<StatusChanges>();
    send_sync::<RealtimeChannelConfiguration>();
    send_sync::<RealtimeChannelEvent>();
    send_sync::<BroadcastReplay>();
    send_sync::<BroadcastOptions>();
    send_sync::<PostgresChange>();
    send_sync::<PostgresChangeEvent>();
    send_sync::<PostgresChangeKind>();
    send_sync::<PostgresChanges>();
    send_sync::<PostgresChangesOptions>();
    send_sync::<PostgresColumn>();
    send_sync::<PostgresRow>();
    send_sync::<PresenceChange>();
    send_sync::<PresenceChanges>();
    send_sync::<PresenceEntry>();
    send_sync::<PresenceState>();
    send_sync::<PresenceStates>();
    send_sync::<RealtimePostgresFilter>();
    send_sync::<RealtimePostgresIsValue>();
    // A type that is neither `Send` nor `Sync` as the event type.
    send_sync::<TypedBroadcastMessage<std::rc::Rc<()>>>();
    send_sync::<TypedBroadcasts<std::rc::Rc<()>>>();
    // tokio-tungstenite opens sockets over TCP, which wasm32 does not have.
    #[cfg(not(target_arch = "wasm32"))]
    send_sync::<supabase_realtime::TungsteniteTransport>();
    // wasm32 opens sockets through the WebSocket of its JavaScript host.
    #[cfg(target_arch = "wasm32")]
    send_sync::<supabase_realtime::WebSysTransport>();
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
    send_future(|channel: RealtimeChannel| async move { channel.subscribe().await });
    send_future(|channel: RealtimeChannel| async move { channel.unsubscribe().await });
    send_future(
        |(client, channel): (RealtimeClient, RealtimeChannel)| async move {
            client.remove_channel(&channel).await
        },
    );
    send_future(|client: RealtimeClient| async move { client.remove_all_channels().await });
    send_future(|client: RealtimeClient| async move { client.set_auth(None).await });
    send_future(|mut changes: ChannelStatusChanges| async move { changes.next().await });
    // On wasm32 the request runs on the `fetch` of the JavaScript host, whose
    // future is not `Send`.
    #[cfg(not(target_arch = "wasm32"))]
    {
        send_future(|channel: RealtimeChannel| async move {
            channel.http_send("cursor", &serde_json::json!({})).await
        });
        send_future(|channel: RealtimeChannel| async move {
            channel.http_send_bytes("frame", [0]).await
        });
    }
}
