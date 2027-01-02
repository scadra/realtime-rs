//! Subscribe, unsubscribe, removal, the channel status and the access
//! token, through the public API, against a local WebSocket server.

// These tests use Tokio and TCP, which wasm32 does not have.
#![cfg(not(target_arch = "wasm32"))]

mod common;

use std::time::Duration;

use common::{Server, ServerSocket, WAIT, read_binary, read_close, read_text};
use futures_util::{FutureExt, SinkExt};
use serde_json::{Value, json};
use supabase_realtime::{
    BroadcastEvent, BroadcastOptions, BroadcastPayload, ErrorKind, PostgresChangeEvent,
    PostgresChangeKind, PostgresChangesOptions, RealtimeChannelConfiguration, RealtimeChannelEvent,
    RealtimeChannelStatus, RealtimeClient, RealtimeClientStatus, RealtimePostgresFilter,
};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::Message;

/// A client of `server` with the key `anon-key`.
fn client(server: &Server) -> RealtimeClient {
    RealtimeClient::new(server.url(), "anon-key").unwrap()
}

/// Sends the server's reply with `status` and `response` to the join `ref_`
/// of `room:lobby`.
async fn reply(socket: &mut ServerSocket, ref_: &str, status: &str, response: Value) {
    let reply = json!([
        ref_,
        ref_,
        "realtime:room:lobby",
        "phx_reply",
        {"status": status, "response": response}
    ]);
    socket.send(Message::text(reply.to_string())).await.unwrap();
}

/// Accepts the client's socket, reads its join, and confirms it.
async fn accept_and_confirm(server: &Server) -> ServerSocket {
    let (mut socket, _) = server.accept().await;
    let join = read_text(&mut socket).await;
    reply(&mut socket, join[1].as_str().unwrap(), "ok", json!({})).await;
    socket
}

#[tokio::test]
async fn sends_a_join_with_the_default_configuration() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let joined = async {
        let (mut socket, _) = server.accept().await;
        let join = read_text(&mut socket).await;
        reply(&mut socket, "1", "ok", json!({})).await;
        (join, socket)
    };
    let (subscribed, (join, _socket)) = tokio::join!(channel.subscribe(), joined);
    subscribed.unwrap();
    assert_eq!(
        join,
        json!([
            "1",
            "1",
            "realtime:room:lobby",
            "phx_join",
            {
                "config": {
                    "broadcast": {"ack": false, "self": false, "replication_ready": false},
                    "presence": {"key": "", "enabled": false},
                    "postgres_changes": [],
                    "private": false,
                },
                "version": concat!("realtime-rs/", env!("CARGO_PKG_VERSION")),
            }
        ])
    );
}

#[tokio::test]
async fn subscribes_once_the_server_confirms_the_join() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let (subscribed, _socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    assert_eq!(channel.status(), RealtimeChannelStatus::Subscribed);
}

#[tokio::test]
async fn returns_the_channel_it_created_for_a_topic() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let (subscribed, _socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    assert_eq!(
        client.channel("room:lobby").status(),
        RealtimeChannelStatus::Subscribed
    );
}

#[tokio::test]
async fn streams_each_status_of_a_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut changes = channel.status_changes();
    let (subscribed, _socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    let mut seen = Vec::new();
    for _ in 0..3 {
        seen.push(timeout(WAIT, changes.next()).await.unwrap().unwrap());
    }
    assert_eq!(
        seen,
        [
            RealtimeChannelStatus::Unsubscribed,
            RealtimeChannelStatus::Subscribing { attempt: 1 },
            RealtimeChannelStatus::Subscribed,
        ]
    );
}

#[tokio::test]
async fn fails_a_subscribe_with_the_reason_of_the_server() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let refused = async {
        let (mut socket, _) = server.accept().await;
        read_text(&mut socket).await;
        let reason = "Unauthorized: You do not have permissions to read from this Channel topic";
        reply(&mut socket, "1", "error", json!({"reason": reason})).await;
        socket
    };
    let (subscribed, _socket) = tokio::join!(channel.subscribe(), refused);
    let error = subscribed.unwrap_err();
    assert_eq!(
        (error.kind(), error.code()),
        (ErrorKind::Unauthorized, Some("Unauthorized"))
    );
}

#[tokio::test]
async fn joins_again_on_the_socket_that_replaces_a_lost_one() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let (subscribed, socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    drop(socket);
    // The first reconnect waits at most one second.
    let (mut socket, _) = server.accept().await;
    let join = read_text(&mut socket).await;
    assert_eq!((&join[1], &join[3]), (&json!("2"), &json!("phx_join")));
}

#[tokio::test]
async fn fails_a_subscribe_once_the_client_is_gone() {
    let server = Server::start().await;
    let channel = client(&server).channel("room:lobby");
    let error = channel.subscribe().await.unwrap_err();
    assert_eq!(
        (error.kind(), error.message()),
        (ErrorKind::NotConnected, "the realtime client was released")
    );
}

#[tokio::test]
async fn fails_a_subscribe_in_flight_once_the_client_is_gone() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let dropped = async {
        let (mut socket, _) = server.accept().await;
        read_text(&mut socket).await;
        drop(client);
        socket
    };
    let (subscribed, _socket) = tokio::join!(timeout(WAIT, channel.subscribe()), dropped);
    let error = subscribed.unwrap().unwrap_err();
    assert_eq!(
        (error.kind(), error.message()),
        (ErrorKind::NotConnected, "the realtime client was released")
    );
}

/// Sends the server's `phx_close` that ends the join `join_ref` of
/// `room:lobby`, as the answer to the leave `ref_`.
async fn close(socket: &mut ServerSocket, join_ref: &str, ref_: &str) {
    let close = json!([join_ref, ref_, "realtime:room:lobby", "phx_close", {}]);
    socket.send(Message::text(close.to_string())).await.unwrap();
}

#[tokio::test]
async fn sends_a_leave_and_unsubscribes_once_the_server_closes_the_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    let closed = async {
        let leave = read_text(&mut socket).await;
        close(&mut socket, "1", "2").await;
        leave
    };
    let ((), leave) = tokio::join!(channel.unsubscribe(), closed);
    assert_eq!(
        (leave, channel.status()),
        (
            json!(["1", "2", "realtime:room:lobby", "phx_leave", {}]),
            RealtimeChannelStatus::Unsubscribed
        )
    );
}

#[tokio::test]
async fn stops_a_subscribe_in_flight_on_unsubscribe() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let stopped = async {
        let (mut socket, _) = server.accept().await;
        read_text(&mut socket).await;
        channel.unsubscribe().await;
        socket
    };
    let (subscribed, _socket) = timeout(WAIT, async { tokio::join!(channel.subscribe(), stopped) })
        .await
        .unwrap();
    let error = subscribed.unwrap_err();
    assert_eq!(
        (error.kind(), error.message(), channel.status()),
        (
            ErrorKind::Cancelled,
            "the channel was unsubscribed while it was subscribing",
            RealtimeChannelStatus::Unsubscribed
        )
    );
}

#[tokio::test]
async fn sends_a_leave_when_the_last_subscribe_is_dropped() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let (mut socket, _) = {
        let subscribe = channel.subscribe();
        let accepted = async {
            let (mut socket, uri) = server.accept().await;
            read_text(&mut socket).await;
            (socket, uri)
        };
        tokio::select! {
            _ = subscribe => unreachable!("the server never answers the join"),
            accepted = accepted => accepted,
        }
    };
    assert_eq!(
        read_text(&mut socket).await,
        json!(["1", "2", "realtime:room:lobby", "phx_leave", {}])
    );
}

#[tokio::test]
async fn returns_at_once_from_an_unsubscribe_once_the_client_is_gone() {
    let server = Server::start().await;
    let channel = client(&server).channel("room:lobby");
    timeout(WAIT, channel.unsubscribe()).await.unwrap();
}

/// A client of `server` that disconnects 50 milliseconds after the last
/// channel is removed.
fn quickly_idle_client(server: &Server) -> RealtimeClient {
    RealtimeClient::builder(server.url(), "anon-key")
        .disconnect_on_empty_channels_after(Duration::from_millis(50))
        .build()
        .unwrap()
}

#[tokio::test]
async fn lists_the_channels_it_created_and_did_not_remove() {
    let server = Server::start().await;
    let client = client(&server);
    let (lobby, other) = (client.channel("room:lobby"), client.channel("room:other"));
    timeout(WAIT, client.remove_channel(&lobby)).await.unwrap();
    let topics: Vec<_> = client
        .channels()
        .iter()
        .map(|channel| channel.topic().to_owned())
        .collect();
    assert_eq!(
        (topics, other.topic()),
        (vec!["room:other".to_owned()], "room:other")
    );
}

#[tokio::test]
async fn sends_a_leave_and_returns_once_the_server_closes_a_removed_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    let closed = async {
        let leave = read_text(&mut socket).await;
        close(&mut socket, "1", "2").await;
        leave
    };
    let ((), leave) = tokio::join!(client.remove_channel(&channel), closed);
    assert_eq!(
        (leave, channel.status()),
        (
            json!(["1", "2", "realtime:room:lobby", "phx_leave", {}]),
            RealtimeChannelStatus::Unsubscribed
        )
    );
}

#[tokio::test]
async fn ends_the_status_stream_of_a_removed_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut changes = channel.status_changes();
    changes.next().await;
    timeout(WAIT, client.remove_channel(&channel))
        .await
        .unwrap();
    assert_eq!(timeout(WAIT, changes.next()).await.unwrap(), None);
}

#[tokio::test]
async fn fails_a_subscribe_on_a_removed_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    timeout(WAIT, client.remove_channel(&channel))
        .await
        .unwrap();
    let error = timeout(WAIT, channel.subscribe())
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(
        (error.kind(), error.message()),
        (
            ErrorKind::ChannelRemoved,
            "the channel was removed from the client or closed by the server"
        )
    );
}

#[tokio::test]
async fn creates_a_new_channel_for_the_topic_of_a_removed_one() {
    let server = Server::start().await;
    let client = client(&server);
    let removed = client.channel("room:lobby");
    timeout(WAIT, client.remove_channel(&removed))
        .await
        .unwrap();
    let channel = client.channel("room:lobby");
    let (subscribed, _socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    assert_eq!(
        (removed.status(), channel.status()),
        (
            RealtimeChannelStatus::Unsubscribed,
            RealtimeChannelStatus::Subscribed
        )
    );
}

#[tokio::test]
async fn removes_a_channel_that_the_server_closed() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut changes = channel.status_changes();
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    close(&mut socket, "1", "1").await;
    while timeout(WAIT, changes.next()).await.unwrap().is_some() {}
    assert_eq!(
        (
            client.channels().len(),
            channel.subscribe().await.unwrap_err().kind()
        ),
        (0, ErrorKind::ChannelRemoved)
    );
}

#[tokio::test]
async fn returns_at_once_on_a_channel_of_another_client() {
    let server = Server::start().await;
    let other = client(&server).channel("room:lobby");
    let client = client(&server);
    let _channel = client.channel("room:lobby");
    timeout(WAIT, client.remove_channel(&other)).await.unwrap();
    assert_eq!(client.channels().len(), 1);
}

#[tokio::test]
async fn disconnects_once_no_channel_was_left_for_a_while() {
    let server = Server::start().await;
    let client = quickly_idle_client(&server);
    let channel = client.channel("room:lobby");
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    let left = async {
        read_text(&mut socket).await;
        close(&mut socket, "1", "2").await;
        read_close(&mut socket).await
    };
    let ((), closed) = tokio::join!(client.remove_channel(&channel), left);
    assert_eq!(
        (closed, client.status()),
        (
            Some((1000, "Client disconnect".to_owned())),
            RealtimeClientStatus::Disconnected(None)
        )
    );
}

#[tokio::test]
async fn keeps_the_socket_for_a_channel_that_subscribes_in_time() {
    let server = Server::start().await;
    let client = RealtimeClient::builder(server.url(), "anon-key")
        .disconnect_on_empty_channels_after(Duration::from_millis(300))
        .build()
        .unwrap();
    let (connected, (mut socket, _)) = tokio::join!(client.connect(), server.accept());
    connected.unwrap();
    client.remove_channel(&client.channel("room:old")).await;
    let channel = client.channel("room:lobby");
    let confirmed = async {
        let join = read_text(&mut socket).await;
        reply(&mut socket, join[1].as_str().unwrap(), "ok", json!({})).await;
        socket
    };
    let (subscribed, _socket) = tokio::join!(channel.subscribe(), confirmed);
    subscribed.unwrap();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(client.status(), RealtimeClientStatus::Connected);
}

#[tokio::test]
async fn disconnects_at_once_after_removing_every_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let (connected, (mut socket, _)) = tokio::join!(client.connect(), server.accept());
    connected.unwrap();
    client.channel("room:one");
    client.channel("room:two");
    client.remove_all_channels().await;
    assert_eq!(
        (client.channels().len(), read_close(&mut socket).await),
        (0, Some((1000, "Client disconnect".to_owned())))
    );
}

#[tokio::test]
async fn returns_at_once_from_an_unsubscribe_of_a_channel_being_removed() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    let unsubscribed = async {
        read_text(&mut socket).await;
        timeout(WAIT, channel.unsubscribe()).await
    };
    let removal = client.remove_channel(&channel);
    tokio::select! {
        () = removal => unreachable!("the server never closes the channel"),
        unsubscribed = unsubscribed => unsubscribed.unwrap(),
    }
}

#[tokio::test]
async fn joins_with_the_access_token_set() {
    let server = Server::start().await;
    let client = client(&server);
    client.set_auth(Some("user-jwt".to_owned())).await;
    let channel = client.channel("room:lobby");
    let joined = async {
        let (mut socket, _) = server.accept().await;
        let join = read_text(&mut socket).await;
        reply(&mut socket, "1", "ok", json!({})).await;
        (join, socket)
    };
    let (subscribed, (join, _socket)) = tokio::join!(channel.subscribe(), joined);
    subscribed.unwrap();
    assert_eq!(join[4]["access_token"], json!("user-jwt"));
}

#[tokio::test]
async fn sends_a_new_access_token_to_a_subscribed_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    client.set_auth(Some("user-jwt".to_owned())).await;
    assert_eq!(
        read_text(&mut socket).await,
        json!(["1", "2", "realtime:room:lobby", "access_token", {"access_token": "user-jwt"}])
    );
}

#[tokio::test]
async fn joins_without_an_access_token_when_none_is_set() {
    let server = Server::start().await;
    let client = client(&server);
    client.set_auth(None).await;
    let channel = client.channel("room:lobby");
    let joined = async {
        let (mut socket, _) = server.accept().await;
        let join = read_text(&mut socket).await;
        reply(&mut socket, "1", "ok", json!({})).await;
        (join, socket)
    };
    let (subscribed, (join, _socket)) = tokio::join!(channel.subscribe(), joined);
    subscribed.unwrap();
    assert_eq!(join[4].get("access_token"), None, "{join}");
}

/// A client of `server` whose access token callback returns `token`.
fn client_with_callback(
    server: &Server,
    token: std::result::Result<Option<&'static str>, &'static str>,
) -> RealtimeClient {
    RealtimeClient::builder(server.url(), "anon-key")
        .access_token(move || async move { token.map(|token| token.map(str::to_owned)) })
        .build()
        .unwrap()
}

/// The `phx_join` the client sends for `channel`, which the server
/// confirms.
async fn join_of(server: &Server, channel: &supabase_realtime::RealtimeChannel) -> Value {
    let joined = async {
        let (mut socket, _) = server.accept().await;
        let join = read_text(&mut socket).await;
        reply(&mut socket, join[1].as_str().unwrap(), "ok", json!({})).await;
        (join, socket)
    };
    let (subscribed, (join, _socket)) = tokio::join!(channel.subscribe(), joined);
    subscribed.unwrap();
    join
}

#[tokio::test]
async fn joins_with_the_configuration_of_the_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel_with(
        "room:lobby",
        RealtimeChannelConfiguration::new().receives_own_broadcasts(true),
    );
    let join = join_of(&server, &channel).await;
    assert_eq!(
        join[4]["config"]["broadcast"],
        json!({"ack": false, "self": true, "replication_ready": false})
    );
}

#[tokio::test]
async fn keeps_the_configuration_of_the_live_channel_of_a_topic() {
    let server = Server::start().await;
    let client = client(&server);
    let _first = client.channel_with(
        "room:lobby",
        RealtimeChannelConfiguration::new().receives_own_broadcasts(true),
    );
    let join = join_of(&server, &client.channel("room:lobby")).await;
    assert_eq!(join[4]["config"]["broadcast"]["self"], json!(true));
}

#[tokio::test]
async fn joins_with_the_token_the_callback_returns() {
    let server = Server::start().await;
    let client = client_with_callback(&server, Ok(Some("user-jwt")));
    let join = join_of(&server, &client.channel("room:lobby")).await;
    assert_eq!(join[4]["access_token"], json!("user-jwt"));
}

#[tokio::test]
async fn joins_without_a_token_when_the_callback_returns_none() {
    let server = Server::start().await;
    let client = client_with_callback(&server, Ok(None));
    let join = join_of(&server, &client.channel("room:lobby")).await;
    assert_eq!(join[4].get("access_token"), None, "{join}");
}

#[tokio::test]
async fn joins_without_a_token_when_the_callback_fails() {
    let server = Server::start().await;
    let client = client_with_callback(&server, Err("signed out"));
    let join = join_of(&server, &client.channel("room:lobby")).await;
    assert_eq!(join[4].get("access_token"), None, "{join}");
}

#[tokio::test]
async fn stores_the_token_of_the_callback_once_set_auth_none_returns() {
    let server = Server::start().await;
    let client = client_with_callback(&server, Ok(Some("user-jwt")));
    client.set_auth(None).await;
    let join = join_of(&server, &client.channel("room:lobby")).await;
    assert_eq!(join[4]["access_token"], json!("user-jwt"));
}

/// Sends a text broadcast of `event` with `payload` on `room:lobby`.
async fn broadcast(socket: &mut ServerSocket, event: &str, payload: Value) {
    let message = json!([
        null,
        null,
        "realtime:room:lobby",
        "broadcast",
        {"type": "broadcast", "event": event, "payload": payload}
    ]);
    socket
        .send(Message::text(message.to_string()))
        .await
        .unwrap();
}

#[tokio::test]
async fn streams_the_broadcasts_of_an_event() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut cursors = channel.broadcasts("cursor");
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    broadcast(&mut socket, "cursor", json!({"x": 1})).await;
    let message = timeout(WAIT, cursors.next()).await.unwrap().unwrap();
    assert_eq!(
        (message.event(), message.payload()),
        ("cursor", &BroadcastPayload::Json(json!({"x": 1})))
    );
}

#[tokio::test]
async fn streams_a_live_broadcast_as_not_replayed_and_a_replayed_one_as_replayed() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut cursors = channel.broadcasts("cursor");
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    broadcast(&mut socket, "cursor", json!({"x": 1})).await;
    let replayed = json!([
        null,
        null,
        "realtime:room:lobby",
        "broadcast",
        {"type": "broadcast", "event": "cursor", "payload": {"x": 2}, "meta": {"replayed": true}}
    ]);
    socket
        .send(Message::text(replayed.to_string()))
        .await
        .unwrap();
    let live = timeout(WAIT, cursors.next()).await.unwrap().unwrap();
    let stored = timeout(WAIT, cursors.next()).await.unwrap().unwrap();
    assert_eq!((live.is_replayed(), stored.is_replayed()), (false, true));
}

#[tokio::test]
async fn streams_no_broadcast_of_another_event() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut cursors = channel.broadcasts("cursor");
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    broadcast(&mut socket, "Cursor", json!({})).await;
    broadcast(&mut socket, "cursor", json!({"x": 2})).await;
    let message = timeout(WAIT, cursors.next()).await.unwrap().unwrap();
    assert_eq!(
        message.payload(),
        &BroadcastPayload::Json(json!({"x": 2})),
        "{message:?}"
    );
}

#[tokio::test]
async fn streams_the_broadcasts_of_every_event_for_a_star() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut every = channel.broadcasts("*");
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    broadcast(&mut socket, "cursor", json!({})).await;
    broadcast(&mut socket, "chat", json!({})).await;
    let first = timeout(WAIT, every.next()).await.unwrap().unwrap();
    let second = timeout(WAIT, every.next()).await.unwrap().unwrap();
    assert_eq!((first.event(), second.event()), ("cursor", "chat"));
}

#[tokio::test]
async fn ends_the_broadcasts_of_a_removed_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut cursors = channel.broadcasts("cursor");
    timeout(WAIT, client.remove_channel(&channel))
        .await
        .unwrap();
    assert_eq!(timeout(WAIT, cursors.next()).await.unwrap(), None);
}

#[tokio::test]
async fn ends_at_once_the_broadcasts_asked_of_a_removed_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    timeout(WAIT, client.remove_channel(&channel))
        .await
        .unwrap();
    assert_eq!(
        timeout(WAIT, channel.broadcasts("cursor").next())
            .await
            .unwrap(),
        None
    );
}

/// Sends a binary broadcast (kind 4) of `event` on `room:lobby`, with the
/// JSON `payload`.
async fn binary_broadcast(socket: &mut ServerSocket, event: &str, payload: Value) {
    binary_frame(socket, event, 1, payload.to_string().as_bytes()).await;
}

/// Sends a binary frame (kind 4) of `event` on `room:lobby`, with the
/// payload `bytes` in `encoding`: 1 for JSON, 0 for raw bytes.
async fn binary_frame(socket: &mut ServerSocket, event: &str, encoding: u8, bytes: &[u8]) {
    let topic = "realtime:room:lobby";
    let mut frame = vec![
        4,
        u8::try_from(topic.len()).unwrap(),
        u8::try_from(event.len()).unwrap(),
        0,
        encoding,
    ];
    frame.extend_from_slice(topic.as_bytes());
    frame.extend_from_slice(event.as_bytes());
    frame.extend_from_slice(bytes);
    socket.send(Message::binary(frame)).await.unwrap();
}

#[tokio::test]
async fn streams_a_broadcast_of_a_binary_frame() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut cursors = channel.broadcasts("cursor");
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    binary_broadcast(&mut socket, "cursor", json!({"x": 1})).await;
    let message = timeout(WAIT, cursors.next()).await.unwrap().unwrap();
    assert_eq!(
        (message.event(), message.payload()),
        ("cursor", &BroadcastPayload::Json(json!({"x": 1})))
    );
}

#[tokio::test]
async fn skips_a_binary_frame_that_does_not_decode() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut cursors = channel.broadcasts("cursor");
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    socket.send(Message::binary(vec![4, 1])).await.unwrap();
    binary_broadcast(&mut socket, "cursor", json!({"x": 2})).await;
    let message = timeout(WAIT, cursors.next()).await.unwrap().unwrap();
    assert_eq!(
        message.payload(),
        &BroadcastPayload::Json(json!({"x": 2})),
        "{message:?}"
    );
}

#[tokio::test]
async fn streams_the_raw_bytes_of_a_binary_broadcast() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut frames = channel.broadcasts("frame");
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    binary_frame(&mut socket, "frame", 0, &[0xDE, 0xAD]).await;
    let message = timeout(WAIT, frames.next()).await.unwrap().unwrap();
    assert_eq!(
        message.payload(),
        &BroadcastPayload::Binary(vec![0xDE, 0xAD]),
        "{message:?}"
    );
}

#[tokio::test]
async fn sends_a_broadcast_as_a_binary_frame() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    channel.broadcast("cursor", &json!({"x": 1})).await.unwrap();
    let mut expected = vec![3, 1, 1, 19, 6, 0, 1];
    expected.extend_from_slice(b"12realtime:room:lobbycursor");
    expected.extend_from_slice(br#"{"x":1}"#);
    assert_eq!(read_binary(&mut socket).await, expected);
}

#[tokio::test]
async fn sends_the_persist_metadata_of_a_broadcast_to_store() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel_with(
        "room:lobby",
        RealtimeChannelConfiguration::new().private(true),
    );
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    channel
        .broadcast_with(
            "cursor",
            &json!({"x": 1}),
            BroadcastOptions::new().persist(),
        )
        .await
        .unwrap();
    let mut expected = vec![3, 1, 1, 19, 6, 16, 1];
    expected.extend_from_slice(b"12realtime:room:lobbycursor");
    expected.extend_from_slice(br#"{"persist":true}"#);
    expected.extend_from_slice(br#"{"x":1}"#);
    assert_eq!(read_binary(&mut socket).await, expected);
}

#[tokio::test]
async fn refuses_to_store_a_broadcast_on_a_public_channel_and_sends_nothing() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    let error = channel
        .broadcast_with(
            "cursor",
            &json!({"x": 1}),
            BroadcastOptions::new().persist(),
        )
        .await
        .unwrap_err();
    channel.broadcast("next", &json!({})).await.unwrap();
    let mut expected = vec![3, 1, 1, 19, 4, 0, 1];
    expected.extend_from_slice(b"12realtime:room:lobbynext{}");
    assert_eq!(
        (
            error.kind(),
            error.is_retryable(),
            read_binary(&mut socket).await
        ),
        (ErrorKind::InvalidRequest, false, expected)
    );
}

#[tokio::test]
async fn sends_the_persist_metadata_of_raw_bytes_to_store() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel_with(
        "room:lobby",
        RealtimeChannelConfiguration::new().private(true),
    );
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    channel
        .broadcast_bytes_with(
            "frame",
            vec![0xDE, 0xAD],
            BroadcastOptions::new().persist_for(Duration::from_secs(60)),
        )
        .await
        .unwrap();
    let mut expected = vec![3, 1, 1, 19, 5, 22, 0];
    expected.extend_from_slice(b"12realtime:room:lobbyframe");
    expected.extend_from_slice(br#"{"persist":{"ttl":60}}"#);
    expected.extend_from_slice(&[0xDE, 0xAD]);
    assert_eq!(read_binary(&mut socket).await, expected);
}

#[tokio::test]
async fn refuses_to_store_raw_bytes_on_a_public_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let error = channel
        .broadcast_bytes_with("frame", vec![1], BroadcastOptions::new().persist())
        .await
        .unwrap_err();
    assert_eq!(
        (error.kind(), error.to_string()),
        (
            ErrorKind::InvalidRequest,
            "only a private channel can store a broadcast message; set `private` on the channel configuration".to_owned()
        )
    );
}

#[tokio::test]
async fn refuses_a_payload_that_is_not_an_object_before_the_storing_on_a_public_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let error = channel
        .broadcast_with("cursor", &json!([1]), BroadcastOptions::new().persist())
        .await
        .unwrap_err();
    assert_eq!(
        error.to_string(),
        "the payload does not encode as a JSON object"
    );
}

#[tokio::test]
async fn fails_a_broadcast_on_a_channel_that_is_not_subscribed() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let sent = timeout(WAIT, channel.broadcast("cursor", &json!({}))).await;
    let error = sent.unwrap().unwrap_err();
    assert_eq!(
        (error.kind(), error.is_retryable()),
        (ErrorKind::NotSubscribed, false)
    );
}

#[tokio::test]
async fn fails_a_broadcast_whose_payload_is_not_a_json_object() {
    let server = Server::start().await;
    let client = client(&server);
    let error = client
        .channel("room:lobby")
        .broadcast("cursor", &[1, 2])
        .await
        .unwrap_err();
    assert_eq!(
        (error.kind(), error.message()),
        (
            ErrorKind::InvalidRequest,
            "the payload does not encode as a JSON object"
        )
    );
}

#[tokio::test]
async fn fails_a_broadcast_on_a_removed_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    timeout(WAIT, client.remove_channel(&channel))
        .await
        .unwrap();
    let sent = timeout(WAIT, channel.broadcast("cursor", &json!({}))).await;
    assert_eq!(sent.unwrap().unwrap_err().kind(), ErrorKind::ChannelRemoved);
}

#[tokio::test]
async fn fails_a_broadcast_whose_payload_does_not_serialize_with_the_serde_error() {
    use std::{collections::BTreeMap, error::Error};

    let server = Server::start().await;
    let client = client(&server);
    // A JSON object key must be a string, so a tuple key does not serialize.
    let payload = BTreeMap::from([((1, 2), 3)]);
    let error = client
        .channel("room:lobby")
        .broadcast("cursor", &payload)
        .await
        .unwrap_err();
    assert_eq!(
        (error.kind(), error.source().is_some()),
        (ErrorKind::InvalidRequest, true)
    );
}

#[tokio::test]
async fn fails_a_broadcast_on_a_topic_over_255_bytes_with_its_prefix() {
    let server = Server::start().await;
    let client = client(&server);
    // With `realtime:`, 9 bytes, the wire topic is 256 bytes.
    let topic = "x".repeat(247);
    let channel = client.channel(topic.as_str());
    let joined = async {
        let (mut socket, _) = server.accept().await;
        let join = read_text(&mut socket).await;
        let reply = json!([
            join[0],
            join[1],
            join[2],
            "phx_reply",
            {"status": "ok", "response": {}}
        ]);
        socket.send(Message::text(reply.to_string())).await.unwrap();
        socket
    };
    let (subscribed, _socket) = tokio::join!(channel.subscribe(), joined);
    subscribed.unwrap();
    let error = channel.broadcast("cursor", &json!({})).await.unwrap_err();
    assert_eq!(
        (error.kind(), error.message()),
        (
            ErrorKind::InvalidRequest,
            "a broadcast event and the channel topic with its `realtime:` prefix must each be at most 255 UTF-8 bytes"
        )
    );
}

#[tokio::test]
async fn sends_a_broadcast_of_raw_bytes_as_a_binary_frame() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    channel
        .broadcast_bytes("frame", vec![0xDE, 0xAD])
        .await
        .unwrap();
    let mut expected = vec![3, 1, 1, 19, 5, 0, 0];
    expected.extend_from_slice(b"12realtime:room:lobbyframe");
    expected.extend_from_slice(&[0xDE, 0xAD]);
    assert_eq!(read_binary(&mut socket).await, expected);
}

#[tokio::test]
async fn fails_a_broadcast_of_raw_bytes_on_a_channel_that_is_not_subscribed() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let sent = timeout(WAIT, channel.broadcast_bytes("frame", vec![1])).await;
    let error = sent.unwrap().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::NotSubscribed);
}

/// A position, as an app sends and reads it in a typed broadcast.
#[derive(Debug, PartialEq, serde::Deserialize, serde::Serialize)]
struct Cursor {
    x: i32,
}

impl BroadcastEvent for Cursor {
    const EVENT: &'static str = "cursor";
}

#[tokio::test]
async fn sends_a_typed_broadcast_as_the_event_of_its_type() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    channel.broadcast_event(&Cursor { x: 1 }).await.unwrap();
    let mut expected = vec![3, 1, 1, 19, 6, 0, 1];
    expected.extend_from_slice(b"12realtime:room:lobbycursor");
    expected.extend_from_slice(br#"{"x":1}"#);
    assert_eq!(read_binary(&mut socket).await, expected);
}

#[tokio::test]
async fn streams_the_typed_broadcasts_of_the_event_of_a_type() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut cursors = channel.broadcasts_of::<Cursor>();
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    broadcast(&mut socket, "chat", json!({})).await;
    broadcast(&mut socket, "cursor", json!({"x": 1})).await;
    let message = timeout(WAIT, cursors.next()).await.unwrap().unwrap();
    assert_eq!(message.payload().unwrap(), Cursor { x: 1 });
}

#[tokio::test]
async fn keeps_streaming_after_a_typed_broadcast_that_does_not_decode() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut cursors = channel.broadcasts_of::<Cursor>();
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    broadcast(&mut socket, "cursor", json!({"y": 1})).await;
    broadcast(&mut socket, "cursor", json!({"x": 2})).await;
    let first = timeout(WAIT, cursors.next()).await.unwrap().unwrap();
    let second = timeout(WAIT, cursors.next()).await.unwrap().unwrap();
    assert_eq!(
        (
            first.payload().unwrap_err().kind(),
            second.payload().unwrap()
        ),
        (ErrorKind::Decoding, Cursor { x: 2 })
    );
}

#[tokio::test]
async fn streams_the_typed_broadcasts_of_a_type_as_a_stream() {
    use futures_util::StreamExt;

    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut cursors = channel.broadcasts_of::<Cursor>();
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    broadcast(&mut socket, "cursor", json!({"x": 3})).await;
    let message = timeout(WAIT, StreamExt::next(&mut cursors))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(message.payload().unwrap(), Cursor { x: 3 });
}

/// A client whose channel of `room:lobby` acknowledges broadcasts and is
/// subscribed, the channel, and the server's socket.
async fn subscribed_acknowledging(
    server: &Server,
) -> (
    RealtimeClient,
    supabase_realtime::RealtimeChannel,
    ServerSocket,
) {
    let client = client(server);
    let channel = client.channel_with(
        "room:lobby",
        RealtimeChannelConfiguration::new().acknowledges_broadcasts(true),
    );
    let (subscribed, socket) = tokio::join!(channel.subscribe(), accept_and_confirm(server));
    subscribed.unwrap();
    (client, channel, socket)
}

#[tokio::test]
async fn returns_from_an_acknowledged_broadcast_once_the_server_replies_ok() {
    let server = Server::start().await;
    let (_client, channel, mut socket) = subscribed_acknowledging(&server).await;
    let acknowledge = async {
        read_binary(&mut socket).await;
        reply(&mut socket, "2", "ok", json!({})).await;
    };
    let payload = json!({"x": 1});
    let (sent, ()) = tokio::join!(channel.broadcast("cursor", &payload), acknowledge);
    sent.unwrap();
}

#[tokio::test]
async fn fails_an_acknowledged_broadcast_that_the_server_refuses() {
    let server = Server::start().await;
    let (_client, channel, mut socket) = subscribed_acknowledging(&server).await;
    let refuse = async {
        read_binary(&mut socket).await;
        reply(
            &mut socket,
            "2",
            "error",
            json!({"reason": "Unauthorized: You do not have permissions to write to this Channel topic"}),
        )
        .await;
    };
    let payload = json!({"x": 1});
    let (sent, ()) = tokio::join!(channel.broadcast("cursor", &payload), refuse);
    let error = sent.unwrap_err();
    assert_eq!(
        (error.kind(), error.code()),
        (ErrorKind::Server, Some("Unauthorized"))
    );
}

#[tokio::test]
async fn fails_an_acknowledged_broadcast_over_the_size_limit_as_too_large() {
    let server = Server::start().await;
    let (_client, channel, mut socket) = subscribed_acknowledging(&server).await;
    let refuse = async {
        read_binary(&mut socket).await;
        reply(
            &mut socket,
            "2",
            "error",
            json!({"reason": "payload_size_exceeded"}),
        )
        .await;
    };
    let payload = json!({"x": 1});
    let (sent, ()) = tokio::join!(channel.broadcast("cursor", &payload), refuse);
    assert_eq!(sent.unwrap_err().kind(), ErrorKind::PayloadTooLarge);
}

#[tokio::test]
async fn fails_an_acknowledged_broadcast_the_server_delivered_without_storing() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel_with(
        "room:lobby",
        RealtimeChannelConfiguration::new()
            .private(true)
            .acknowledges_broadcasts(true),
    );
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    let refuse = async {
        read_binary(&mut socket).await;
        reply(
            &mut socket,
            "2",
            "error",
            json!({"error": "persistence_unauthorized"}),
        )
        .await;
    };
    let payload = json!({"x": 1});
    let (sent, ()) = tokio::join!(
        channel.broadcast_with("cursor", &payload, BroadcastOptions::new().persist()),
        refuse
    );
    let error = sent.unwrap_err();
    assert_eq!(
        (error.kind(), error.code(), error.message()),
        (
            ErrorKind::Server,
            Some("persistence_unauthorized"),
            "the broadcast was delivered but not stored: the sender has no persistence policy"
        )
    );
}

#[tokio::test]
async fn fails_an_acknowledged_broadcast_of_a_channel_that_is_removed() {
    let server = Server::start().await;
    let (client, channel, mut socket) = subscribed_acknowledging(&server).await;
    let remove = async {
        read_binary(&mut socket).await;
        let leave = async {
            let leave = read_text(&mut socket).await;
            close(&mut socket, "1", leave[1].as_str().unwrap()).await;
        };
        tokio::join!(client.remove_channel(&channel), leave);
    };
    let payload = json!({"x": 1});
    let (sent, ()) = tokio::join!(channel.broadcast("cursor", &payload), remove);
    assert_eq!(sent.unwrap_err().kind(), ErrorKind::ChannelRemoved);
}

#[tokio::test]
async fn fails_an_acknowledged_broadcast_of_a_channel_the_server_reports_an_error_on() {
    let server = Server::start().await;
    let (_client, channel, mut socket) = subscribed_acknowledging(&server).await;
    let error = async {
        read_binary(&mut socket).await;
        let error = json!(["1", "1", "realtime:room:lobby", "phx_error", {}]);
        socket.send(Message::text(error.to_string())).await.unwrap();
    };
    let payload = json!({"x": 1});
    let (sent, ()) = tokio::join!(channel.broadcast("cursor", &payload), error);
    assert_eq!(sent.unwrap_err().kind(), ErrorKind::ChannelError);
}

#[tokio::test]
async fn fails_an_acknowledged_broadcast_of_a_channel_the_server_closes() {
    let server = Server::start().await;
    let (_client, channel, mut socket) = subscribed_acknowledging(&server).await;
    let closed = async {
        read_binary(&mut socket).await;
        close(&mut socket, "1", "1").await;
    };
    let payload = json!({"x": 1});
    let (sent, ()) = tokio::join!(channel.broadcast("cursor", &payload), closed);
    assert_eq!(sent.unwrap_err().kind(), ErrorKind::ChannelClosedByServer);
}

#[tokio::test]
async fn fails_an_acknowledged_broadcast_of_a_channel_that_loses_its_socket() {
    let server = Server::start().await;
    let (_client, channel, mut socket) = subscribed_acknowledging(&server).await;
    let lost = async {
        read_binary(&mut socket).await;
        drop(socket);
    };
    let payload = json!({"x": 1});
    let (sent, ()) = tokio::join!(channel.broadcast("cursor", &payload), lost);
    assert_eq!(sent.unwrap_err().kind(), ErrorKind::NotConnected);
}

#[tokio::test]
async fn fails_an_acknowledged_broadcast_of_a_client_that_disconnects() {
    let server = Server::start().await;
    let (client, channel, mut socket) = subscribed_acknowledging(&server).await;
    let disconnected = async {
        read_binary(&mut socket).await;
        client.disconnect().await;
    };
    let payload = json!({"x": 1});
    let (sent, ()) = tokio::join!(channel.broadcast("cursor", &payload), disconnected);
    assert_eq!(sent.unwrap_err().kind(), ErrorKind::NotConnected);
}

#[tokio::test]
async fn posts_an_http_broadcast_to_the_rest_endpoint_of_the_topic() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let payload = json!({"x": 1});
    let (sent, request) = tokio::join!(
        channel.http_send("cursor", &payload),
        server.answer_http(202, "")
    );
    sent.unwrap();
    assert_eq!(
        (request.method.as_str(), request.path.as_str()),
        (
            "POST",
            "/realtime/v1/api/broadcast/room%3Alobby/events/cursor"
        )
    );
    assert_eq!(
        serde_json::from_slice::<Value>(&request.body).unwrap(),
        payload
    );
}

#[tokio::test]
async fn sends_the_key_the_client_info_and_the_content_type_with_an_http_broadcast() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let payload = json!({"x": 1});
    let (sent, request) = tokio::join!(
        channel.http_send("cursor", &payload),
        server.answer_http(202, "")
    );
    sent.unwrap();
    assert_eq!(
        (
            request.header("apikey"),
            request.header("x-client-info"),
            request.header("content-type"),
            request.header("authorization"),
        ),
        (
            Some("anon-key"),
            Some(concat!("realtime-rs/", env!("CARGO_PKG_VERSION"))),
            Some("application/json"),
            None,
        )
    );
}

#[tokio::test]
async fn sends_the_token_the_app_set_as_the_bearer_of_an_http_broadcast() {
    let server = Server::start().await;
    let client = client(&server);
    client.set_auth(Some("user-jwt".to_owned())).await;
    let channel = client.channel("room:lobby");
    let payload = json!({"x": 1});
    let (sent, request) = tokio::join!(
        channel.http_send("cursor", &payload),
        server.answer_http(202, "")
    );
    sent.unwrap();
    assert_eq!(request.header("authorization"), Some("Bearer user-jwt"));
}

#[tokio::test]
async fn fails_an_http_broadcast_the_server_refuses_with_its_message() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let payload = json!({"x": 1});
    let (sent, _request) = tokio::join!(
        channel.http_send("cursor", &payload),
        server.answer_http(400, r#"{"error":"bad topic"}"#)
    );
    let error = sent.unwrap_err();
    assert_eq!(
        (error.kind(), error.message()),
        (ErrorKind::Server, "bad topic")
    );
}

#[tokio::test]
async fn fails_an_http_broadcast_that_does_not_reach_the_server() {
    let url = {
        let server = Server::start().await;
        server.url()
    };
    let client = RealtimeClient::new(url, "anon-key").unwrap();
    let channel = client.channel("room:lobby");
    let sent = timeout(WAIT, channel.http_send("cursor", &json!({"x": 1}))).await;
    assert_eq!(sent.unwrap().unwrap_err().kind(), ErrorKind::Transport);
}

#[tokio::test]
async fn fails_an_http_broadcast_whose_payload_does_not_encode_as_json() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    // JSON keys are strings: a map keyed by a list does not encode.
    let payload = std::collections::BTreeMap::from([(vec![1], 1)]);
    let error = channel.http_send("cursor", &payload).await.unwrap_err();
    assert_eq!(
        (error.kind(), error.message()),
        (
            ErrorKind::InvalidRequest,
            "the payload cannot be encoded as JSON"
        )
    );
}

#[tokio::test]
async fn posts_an_http_broadcast_whose_payload_is_not_a_json_object() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let payload = json!([1]);
    let (sent, request) = tokio::join!(
        channel.http_send("cursor", &payload),
        server.answer_http(202, "")
    );
    sent.unwrap();
    assert_eq!(request.body, b"[1]");
}

#[tokio::test]
async fn does_not_follow_the_redirect_of_an_http_broadcast_to_another_origin() {
    let (server, elsewhere) = (Server::start().await, Server::start().await);
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let location = format!("{}/steal", elsewhere.url());
    let redirect = [("location", location.as_str())];
    let payload = json!({"x": 1});
    // A followed redirect waits for an answer that `elsewhere` never sends.
    let (sent, _request) = tokio::join!(
        timeout(WAIT, channel.http_send("cursor", &payload)),
        server.answer_http_with(307, &redirect, "")
    );
    assert_eq!(sent.unwrap().unwrap_err().kind(), ErrorKind::Server);
    assert!(
        !elsewhere
            .is_reached_within(Duration::from_millis(200))
            .await
    );
}

#[tokio::test]
async fn fails_an_http_broadcast_of_a_released_client() {
    let server = Server::start().await;
    let channel = client(&server).channel("room:lobby");
    let error = channel
        .http_send("cursor", &json!({"x": 1}))
        .await
        .unwrap_err();
    assert_eq!(
        (error.kind(), error.message()),
        (ErrorKind::NotConnected, "the realtime client was released")
    );
}

#[tokio::test]
async fn posts_the_raw_bytes_of_an_http_broadcast_as_an_octet_stream() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let (sent, request) = tokio::join!(
        channel.http_send_bytes("frame", vec![0xDE, 0xAD]),
        server.answer_http(202, "")
    );
    sent.unwrap();
    assert_eq!(
        (
            request.path.as_str(),
            request.header("content-type"),
            request.body.as_slice()
        ),
        (
            "/realtime/v1/api/broadcast/room%3Alobby/events/frame",
            Some("application/octet-stream"),
            &[0xDE, 0xAD][..]
        )
    );
}

#[tokio::test]
async fn sends_the_token_of_the_callback_as_the_bearer_of_an_http_broadcast() {
    let server = Server::start().await;
    let client = client_with_callback(&server, Ok(Some("fresh-jwt")));
    let channel = client.channel("room:lobby");
    let payload = json!({"x": 1});
    let (sent, request) = tokio::join!(
        channel.http_send("cursor", &payload),
        server.answer_http(202, "")
    );
    sent.unwrap();
    assert_eq!(request.header("authorization"), Some("Bearer fresh-jwt"));
}

#[tokio::test]
async fn sends_no_bearer_with_an_http_broadcast_when_the_callback_returns_no_token() {
    let server = Server::start().await;
    let client = client_with_callback(&server, Ok(None));
    client.set_auth(Some("stale-jwt".to_owned())).await;
    let channel = client.channel("room:lobby");
    let payload = json!({"x": 1});
    let (sent, request) = tokio::join!(
        channel.http_send("cursor", &payload),
        server.answer_http(202, "")
    );
    sent.unwrap();
    assert_eq!(request.header("authorization"), None);
}

#[tokio::test]
async fn fails_an_http_broadcast_whose_callback_fails_without_sending_it() {
    let server = Server::start().await;
    let client = client_with_callback(&server, Err("signed out"));
    let channel = client.channel("room:lobby");
    let sent = timeout(WAIT, channel.http_send("cursor", &json!({"x": 1}))).await;
    let error = sent.unwrap().unwrap_err();
    assert_eq!(
        (
            error.kind(),
            error.message(),
            std::error::Error::source(&error).map(ToString::to_string),
        ),
        (
            ErrorKind::AccessToken,
            "the access token provider failed, so the request was not sent",
            Some("signed out".to_owned()),
        )
    );
    assert!(!server.is_reached_within(Duration::from_millis(200)).await);
}

#[tokio::test(start_paused = true)]
async fn fails_an_http_broadcast_whose_callback_does_not_answer_after_ten_seconds() {
    let server = Server::start().await;
    let client = RealtimeClient::builder(server.url(), "anon-key")
        .access_token(std::future::pending::<Result<Option<String>, std::io::Error>>)
        .build()
        .unwrap();
    let channel = client.channel("room:lobby");
    let start = tokio::time::Instant::now();
    let sent = timeout(
        Duration::from_secs(60),
        channel.http_send("cursor", &json!({"x": 1})),
    )
    .await;
    let error = sent.unwrap().unwrap_err();
    assert_eq!(
        (error.kind(), error.message(), start.elapsed()),
        (
            ErrorKind::Timeout,
            "http_send timed out",
            Duration::from_secs(10)
        )
    );
}

#[tokio::test]
async fn fails_an_http_broadcast_on_a_removed_channel_without_sending_it() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    timeout(WAIT, client.remove_channel(&channel))
        .await
        .unwrap();
    let sent = timeout(WAIT, channel.http_send("cursor", &json!({"x": 1}))).await;
    assert_eq!(sent.unwrap().unwrap_err().kind(), ErrorKind::ChannelRemoved);
    assert!(!server.is_reached_within(Duration::from_millis(200)).await);
}

#[tokio::test]
async fn posts_the_http_broadcast_of_a_private_channel_as_private() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel_with(
        "room:lobby",
        RealtimeChannelConfiguration::new().private(true),
    );
    let payload = json!({"x": 1});
    let (sent, request) = tokio::join!(
        channel.http_send("cursor", &payload),
        server.answer_http(202, "")
    );
    sent.unwrap();
    assert_eq!(
        request.path,
        "/realtime/v1/api/broadcast/room%3Alobby/events/cursor?private=true"
    );
}

#[tokio::test]
async fn asks_the_server_to_store_an_http_broadcast_after_the_private_query() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel_with(
        "room:lobby",
        RealtimeChannelConfiguration::new().private(true),
    );
    let payload = json!({"x": 1});
    let (sent, request) = tokio::join!(
        channel.http_send_with("cursor", &payload, BroadcastOptions::new().persist()),
        server.answer_http(202, "")
    );
    sent.unwrap();
    assert_eq!(
        (request.path.as_str(), request.body.as_slice()),
        (
            "/realtime/v1/api/broadcast/room%3Alobby/events/cursor?private=true&persist=true",
            br#"{"x":1}"#.as_slice()
        )
    );
}

#[tokio::test]
async fn asks_the_server_to_keep_http_bytes_for_a_ttl() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel_with(
        "room:lobby",
        RealtimeChannelConfiguration::new().private(true),
    );
    let (sent, request) = tokio::join!(
        channel.http_send_bytes_with(
            "frame",
            vec![0xDE, 0xAD],
            BroadcastOptions::new().persist_for(Duration::from_secs(60)),
        ),
        server.answer_http(202, "")
    );
    sent.unwrap();
    assert_eq!(
        request.path,
        "/realtime/v1/api/broadcast/room%3Alobby/events/frame?private=true&persist%5Bttl%5D=60"
    );
}

#[tokio::test]
async fn refuses_to_store_an_http_broadcast_on_a_public_channel_and_sends_nothing() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let error = channel
        .http_send_with("cursor", &json!({}), BroadcastOptions::new().persist())
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidRequest);
    assert!(!server.is_reached_within(Duration::from_millis(200)).await);
}

#[tokio::test]
async fn refuses_to_store_http_bytes_on_a_public_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let error = channel
        .http_send_bytes_with("frame", vec![1], BroadcastOptions::new().persist())
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidRequest);
}

#[tokio::test]
async fn refuses_to_store_an_http_broadcast_on_a_public_channel_before_seeing_it_removed() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    timeout(WAIT, client.remove_channel(&channel))
        .await
        .unwrap();
    let error = channel
        .http_send_with("cursor", &json!({}), BroadcastOptions::new().persist())
        .await
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidRequest);
}

/// The inserts on `public.todos`.
fn todo_inserts() -> PostgresChangesOptions {
    PostgresChangesOptions::new()
        .event(PostgresChangeEvent::Insert)
        .table("todos")
}

/// Accepts the client's socket, reads its join, and confirms it with
/// `response`, such as the Postgres bindings the server echoes.
async fn accept_and_echo(server: &Server, response: Value) -> ServerSocket {
    let (mut socket, _) = server.accept().await;
    let join = read_text(&mut socket).await;
    reply(&mut socket, join[1].as_str().unwrap(), "ok", response).await;
    socket
}

/// Sends a `postgres_changes` message on `room:lobby` for an insert into
/// `table` of the row whose id is `id`, which the server matched to the
/// bindings `ids`.
async fn postgres_insert(socket: &mut ServerSocket, ids: Value, table: &str, id: i64) {
    let message = json!([
        null,
        null,
        "realtime:room:lobby",
        "postgres_changes",
        {
            "ids": ids,
            "data": {"type": "INSERT", "commit_timestamp": "2024-01-02T03:04:05Z", "schema": "public", "table": table, "record": {"id": id}},
        }
    ]);
    socket
        .send(Message::text(message.to_string()))
        .await
        .unwrap();
}

#[tokio::test]
async fn sends_the_postgres_changes_streams_in_the_join() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let _todos = channel.postgres_changes(todo_inserts());
    let _users = channel.postgres_changes(
        PostgresChangesOptions::new()
            .table("users")
            .filter("id=eq.1"),
    );
    let join = join_of(&server, &channel).await;
    assert_eq!(
        join[4]["config"]["postgres_changes"],
        json!([
            {"event": "INSERT", "schema": "public", "table": "todos"},
            {"event": "*", "schema": "public", "table": "users", "filter": "id=eq.1"},
        ]),
        "{join}"
    );
}

#[tokio::test]
async fn sends_a_typed_filter_in_the_join_and_streams_its_changes() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut users = channel.postgres_changes(
        PostgresChangesOptions::new()
            .table("users")
            .filter(RealtimePostgresFilter::eq("id", "1")),
    );
    let subscribed = channel.subscribe();
    let accepted = async {
        let (mut socket, _) = server.accept().await;
        let join = read_text(&mut socket).await;
        let echoed = json!({"postgres_changes": [
            {"id": 8, "event": "*", "schema": "public", "table": "users", "filter": "id=eq.1"},
        ]});
        reply(&mut socket, join[1].as_str().unwrap(), "ok", echoed).await;
        (join, socket)
    };
    let (subscribed, (join, mut socket)) = tokio::join!(subscribed, accepted);
    subscribed.unwrap();
    postgres_insert(&mut socket, json!([8]), "users", 1).await;
    let user = timeout(WAIT, users.next()).await.unwrap().unwrap();
    assert_eq!(
        (
            &join[4]["config"]["postgres_changes"][0]["filter"],
            user.record().and_then(|row| row.get("id")),
        ),
        (&json!("id=eq.1"), Some(&json!(1))),
        "{join} {user:?}"
    );
}

#[tokio::test]
async fn sends_an_and_of_typed_conditions_in_the_join_and_streams_its_changes() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let filter = "amount=gt.100,status=not.in.(draft),title=like.%foo%";
    let mut orders =
        channel.postgres_changes(PostgresChangesOptions::new().table("orders").filter(
            RealtimePostgresFilter::and([
                RealtimePostgresFilter::gt("amount", 100),
                RealtimePostgresFilter::not(RealtimePostgresFilter::in_("status", ["draft"])),
                RealtimePostgresFilter::like("title", "%foo%"),
            ]),
        ));
    let subscribed = channel.subscribe();
    let accepted = async {
        let (mut socket, _) = server.accept().await;
        let join = read_text(&mut socket).await;
        let echoed = json!({"postgres_changes": [
            {"id": 9, "event": "*", "schema": "public", "table": "orders", "filter": filter},
        ]});
        reply(&mut socket, join[1].as_str().unwrap(), "ok", echoed).await;
        (join, socket)
    };
    let (subscribed, (join, mut socket)) = tokio::join!(subscribed, accepted);
    subscribed.unwrap();
    postgres_insert(&mut socket, json!([9]), "orders", 1).await;
    let order = timeout(WAIT, orders.next()).await.unwrap().unwrap();
    assert_eq!(
        (
            &join[4]["config"]["postgres_changes"][0]["filter"],
            order.record().and_then(|row| row.get("id")),
        ),
        (&json!(filter), Some(&json!(1))),
        "{join} {order:?}"
    );
}

#[tokio::test]
async fn hands_a_postgres_change_only_to_the_stream_of_its_binding() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut todos = channel.postgres_changes(todo_inserts());
    let mut users = channel.postgres_changes(PostgresChangesOptions::new().table("users"));
    let echoed = json!({"postgres_changes": [
        {"id": 7, "event": "INSERT", "schema": "public", "table": "todos"},
        {"id": 8, "event": "*", "schema": "public", "table": "users"},
    ]});
    let (subscribed, mut socket) =
        tokio::join!(channel.subscribe(), accept_and_echo(&server, echoed));
    subscribed.unwrap();
    postgres_insert(&mut socket, json!([7]), "todos", 1).await;
    postgres_insert(&mut socket, json!([8]), "users", 2).await;
    let todo = timeout(WAIT, todos.next()).await.unwrap().unwrap();
    let user = timeout(WAIT, users.next()).await.unwrap().unwrap();
    assert_eq!(
        (
            todo.kind(),
            todo.table(),
            todo.record().and_then(|row| row.get("id")),
            user.table(),
        ),
        (
            &PostgresChangeKind::Insert,
            "todos",
            Some(&json!(1)),
            "users"
        ),
        "{todo:?} {user:?}"
    );
}

#[tokio::test]
async fn ends_the_postgres_changes_of_a_removed_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut todos = channel.postgres_changes(todo_inserts());
    timeout(WAIT, client.remove_channel(&channel))
        .await
        .unwrap();
    assert_eq!(timeout(WAIT, todos.next()).await.unwrap(), None);
}

#[tokio::test]
async fn streams_the_postgres_changes_as_a_stream() {
    use futures_util::StreamExt;

    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut todos = channel.postgres_changes(todo_inserts());
    let echoed = json!({"postgres_changes": [
        {"id": 7, "event": "INSERT", "schema": "public", "table": "todos"},
    ]});
    let (subscribed, mut socket) =
        tokio::join!(channel.subscribe(), accept_and_echo(&server, echoed));
    subscribed.unwrap();
    postgres_insert(&mut socket, json!([7]), "todos", 1).await;
    let change = timeout(WAIT, StreamExt::next(&mut todos))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(change.table(), "todos", "{change:?}");
}

#[tokio::test]
async fn ends_at_once_the_postgres_changes_asked_of_a_removed_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    timeout(WAIT, client.remove_channel(&channel))
        .await
        .unwrap();
    assert_eq!(
        timeout(WAIT, channel.postgres_changes(todo_inserts()).next())
            .await
            .unwrap(),
        None
    );
}

#[tokio::test]
async fn streams_the_old_record_columns_and_errors_of_a_postgres_change() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut updates = channel.postgres_changes(
        PostgresChangesOptions::new()
            .event(PostgresChangeEvent::Update)
            .table("todos"),
    );
    let echoed = json!({"postgres_changes": [
        {"id": 7, "event": "UPDATE", "schema": "public", "table": "todos"},
    ]});
    let (subscribed, mut socket) =
        tokio::join!(channel.subscribe(), accept_and_echo(&server, echoed));
    subscribed.unwrap();
    let message = json!([
        null,
        null,
        "realtime:room:lobby",
        "postgres_changes",
        {
            "ids": [7],
            "data": {
                "type": "UPDATE",
                "commit_timestamp": "2024-01-02T03:04:05Z",
                "schema": "public",
                "table": "todos",
                "columns": [{"name": "id", "type": "int8"}],
                "record": {"id": 1, "done": true},
                "old_record": {"id": 1},
                "errors": ["Error 401: Unauthorized"],
            },
        }
    ]);
    socket
        .send(Message::text(message.to_string()))
        .await
        .unwrap();
    let change = timeout(WAIT, updates.next()).await.unwrap().unwrap();
    let column = change.columns().first();
    assert_eq!(
        (
            change.kind(),
            change.commit_timestamp(),
            column.map(|column| (column.name(), column.type_name())),
            change.old_record().and_then(|row| row.get("id")),
            change.errors(),
        ),
        (
            &PostgresChangeKind::Update,
            std::time::UNIX_EPOCH + Duration::from_secs(1_704_164_645),
            Some(("id", "int8")),
            Some(&json!(1)),
            &["Error 401: Unauthorized".to_owned()][..],
        ),
        "{change:?}"
    );
}

#[tokio::test]
async fn hands_a_change_to_the_stream_its_kind_fits_for_an_echoed_event_it_does_not_know() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut updates = channel.postgres_changes(
        PostgresChangesOptions::new()
            .event(PostgresChangeEvent::Update)
            .table("todos"),
    );
    let mut inserts = channel.postgres_changes(todo_inserts());
    let echoed = json!({"postgres_changes": [
        {"id": 7, "event": "TRUNCATE", "schema": "public", "table": "todos"},
    ]});
    let (subscribed, mut socket) =
        tokio::join!(channel.subscribe(), accept_and_echo(&server, echoed));
    subscribed.unwrap();
    postgres_insert(&mut socket, json!([7]), "todos", 1).await;
    let change = timeout(WAIT, inserts.next()).await.unwrap().unwrap();
    assert_eq!(
        (change.kind(), updates.next().now_or_never()),
        (&PostgresChangeKind::Insert, None),
        "{change:?}"
    );
}

#[tokio::test]
async fn fails_the_subscribe_whose_join_reply_echoes_no_list() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let _todos = channel.postgres_changes(todo_inserts());
    let echoed = json!({"postgres_changes": "not a list"});
    let (subscribed, _socket) = timeout(WAIT, async {
        tokio::join!(channel.subscribe(), accept_and_echo(&server, echoed))
    })
    .await
    .unwrap();
    let error = subscribed.unwrap_err();
    assert_eq!(
        (error.kind(), error.is_retryable(), error.message()),
        (
            ErrorKind::Server,
            false,
            "the server's join reply has `postgres_changes` the client cannot read: expected a list"
        )
    );
}

#[tokio::test]
async fn rejoins_with_a_postgres_changes_stream_opened_after_the_subscribe() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    let mut statuses = channel.status_changes();
    let mut todos = channel.postgres_changes(todo_inserts());
    let leave = read_text(&mut socket).await;
    let join = read_text(&mut socket).await;
    let echoed = json!({"postgres_changes": [
        {"id": 7, "event": "INSERT", "schema": "public", "table": "todos"},
    ]});
    reply(&mut socket, join[1].as_str().unwrap(), "ok", echoed).await;
    postgres_insert(&mut socket, json!([7]), "todos", 1).await;
    let change = timeout(WAIT, todos.next()).await.unwrap().unwrap();
    let mut seen = Vec::new();
    for _ in 0..3 {
        seen.push(timeout(WAIT, statuses.next()).await.unwrap().unwrap());
    }
    assert_eq!(
        (
            leave[3].as_str(),
            join[3].as_str(),
            &join[4]["config"]["postgres_changes"],
            change.table(),
            seen,
        ),
        (
            Some("phx_leave"),
            Some("phx_join"),
            &json!([{"event": "INSERT", "schema": "public", "table": "todos"}]),
            "todos",
            vec![
                RealtimeChannelStatus::Subscribed,
                RealtimeChannelStatus::Subscribing { attempt: 1 },
                RealtimeChannelStatus::Subscribed,
            ],
        ),
        "{leave} {join}"
    );
}

/// Sends the server's `system` report with `status` on the Postgres changes
/// of the join `join_ref` of `room:lobby`.
async fn system(socket: &mut ServerSocket, join_ref: &str, status: &str, message: &str) {
    let system = json!([
        join_ref,
        null,
        "realtime:room:lobby",
        "system",
        {"status": status, "extension": "postgres_changes", "message": message, "channel": "room:lobby"}
    ]);
    socket
        .send(Message::text(system.to_string()))
        .await
        .unwrap();
}

#[tokio::test]
async fn streams_the_ready_event_of_the_postgres_changes() {
    use futures_util::StreamExt;

    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let _todos = channel.postgres_changes(todo_inserts());
    let mut events = channel.events();
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    system(&mut socket, "1", "ok", "Subscribed to PostgreSQL").await;
    assert_eq!(
        timeout(WAIT, StreamExt::next(&mut events)).await.unwrap(),
        Some(RealtimeChannelEvent::PostgresChangesReady)
    );
}

#[tokio::test]
async fn ends_the_events_of_a_removed_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut events = channel.events();
    timeout(WAIT, client.remove_channel(&channel))
        .await
        .unwrap();
    assert_eq!(timeout(WAIT, events.next()).await.unwrap(), None);
}

#[tokio::test]
async fn ends_at_once_the_events_asked_of_a_removed_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    timeout(WAIT, client.remove_channel(&channel))
        .await
        .unwrap();
    assert_eq!(timeout(WAIT, channel.events().next()).await.unwrap(), None);
}

#[tokio::test]
async fn returns_from_subscribe_on_a_system_ok_before_the_join_reply() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let _todos = channel.postgres_changes(todo_inserts());
    let mut events = channel.events();
    let confirmed = async {
        let (mut socket, _) = server.accept().await;
        let join = read_text(&mut socket).await;
        system(
            &mut socket,
            join[0].as_str().unwrap(),
            "ok",
            "Subscribed to PostgreSQL",
        )
        .await;
        socket
    };
    let (subscribed, _socket) = tokio::join!(timeout(WAIT, channel.subscribe()), confirmed);
    subscribed.unwrap().unwrap();
    assert_eq!(
        (
            channel.status(),
            timeout(WAIT, events.next()).await.unwrap()
        ),
        (
            RealtimeChannelStatus::Subscribed,
            Some(RealtimeChannelEvent::PostgresChangesReady)
        )
    );
}

#[tokio::test]
async fn streams_the_failure_of_the_postgres_changes_and_stays_subscribed() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let _todos = channel.postgres_changes(todo_inserts());
    let mut events = channel.events();
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    system(&mut socket, "1", "error", "Unable to subscribe to changes").await;
    assert_eq!(
        (
            timeout(WAIT, events.next()).await.unwrap(),
            channel.status()
        ),
        (
            Some(RealtimeChannelEvent::PostgresChangesFailed(
                "Unable to subscribe to changes".to_owned()
            )),
            RealtimeChannelStatus::Subscribed
        )
    );
}

/// Sends the server's `system` error that shuts `room:lobby` down for
/// `reason`, then its `phx_close`, for the join `join_ref`.
async fn shut_down(socket: &mut ServerSocket, join_ref: &str, reason: &str) {
    let system = json!([
        join_ref,
        null,
        "realtime:room:lobby",
        "system",
        {"status": "error", "extension": "system", "message": reason, "channel": "room:lobby"}
    ]);
    socket
        .send(Message::text(system.to_string()))
        .await
        .unwrap();
    let close = json!([join_ref, null, "realtime:room:lobby", "phx_close", {}]);
    socket.send(Message::text(close.to_string())).await.unwrap();
}

#[tokio::test]
async fn fails_a_subscribed_channel_that_the_server_shuts_down_with_its_reason() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    let mut statuses = channel.status_changes();
    statuses.next().await;
    shut_down(&mut socket, "1", "TenantNotFound: Tenant not found").await;
    let Some(RealtimeChannelStatus::Failed(error)) = timeout(WAIT, statuses.next()).await.unwrap()
    else {
        panic!("the channel did not fail");
    };
    assert_eq!(
        (
            error.kind(),
            error.message(),
            error.code(),
            timeout(WAIT, statuses.next()).await.unwrap(),
            channel.status()
        ),
        (
            ErrorKind::ChannelClosed,
            "TenantNotFound: Tenant not found",
            Some("TenantNotFound"),
            None,
            RealtimeChannelStatus::Unsubscribed
        )
    );
}

#[tokio::test]
async fn fails_the_subscribe_with_the_reason_the_server_shuts_the_join_down_for() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let shut = async {
        let (mut socket, _) = server.accept().await;
        let join = read_text(&mut socket).await;
        shut_down(
            &mut socket,
            join[0].as_str().unwrap(),
            "Node request timeout",
        )
        .await;
        socket
    };
    let (subscribed, _socket) = tokio::join!(timeout(WAIT, channel.subscribe()), shut);
    let error = subscribed.unwrap().unwrap_err();
    assert_eq!(
        (error.kind(), error.message()),
        (ErrorKind::ChannelClosed, "Node request timeout")
    );
}

#[tokio::test]
async fn sends_the_postgres_changes_wait_in_the_join_of_a_channel_that_waits() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel_with(
        "room:lobby",
        RealtimeChannelConfiguration::new().waits_for_postgres_changes(true),
    );
    let _todos = channel.postgres_changes(todo_inserts());
    let join = join_of(&server, &channel).await;
    assert_eq!(
        (
            &join[4]["config"]["postgres_changes_options"],
            channel.status()
        ),
        (
            &json!({"wait": true, "timeout": 15000}),
            RealtimeChannelStatus::Subscribed
        ),
        "{join}"
    );
}

#[tokio::test]
async fn subscribes_a_channel_that_waits_the_longest_for_its_postgres_changes() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel_with(
        "room:lobby",
        RealtimeChannelConfiguration::new()
            .waits_for_postgres_changes(true)
            .postgres_changes_timeout(Duration::MAX),
    );
    let _todos = channel.postgres_changes(todo_inserts());
    let join = join_of(&server, &channel).await;
    assert_eq!(
        (
            &join[4]["config"]["postgres_changes_options"],
            channel.status()
        ),
        (
            &json!({"wait": true, "timeout": u64::MAX}),
            RealtimeChannelStatus::Subscribed
        ),
        "{join}"
    );
}

#[tokio::test]
async fn sends_the_presence_key_and_flag_in_the_join() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel_with(
        "room:lobby",
        RealtimeChannelConfiguration::new()
            .presence_key("u1")
            .presence_enabled(true),
    );
    let join = join_of(&server, &channel).await;
    assert_eq!(
        join[4]["config"]["presence"],
        json!({"key": "u1", "enabled": true}),
        "{join}"
    );
}

/// Sends the server's `presence_state` `payload` for the join `"1"` of
/// `room:lobby`.
async fn presence_state(socket: &mut ServerSocket, payload: Value) {
    let message = json!(["1", null, "realtime:room:lobby", "presence_state", payload]);
    socket
        .send(Message::text(message.to_string()))
        .await
        .unwrap();
}

/// Subscribes `room:lobby` with presence on, and sends it the presence of
/// `alice`, with ref `r1`, once it holds it.
async fn subscribed_with_alice(
    server: &Server,
    client: &RealtimeClient,
) -> (supabase_realtime::RealtimeChannel, ServerSocket) {
    let channel = client.channel_with(
        "room:lobby",
        RealtimeChannelConfiguration::new().presence_enabled(true),
    );
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(server));
    subscribed.unwrap();
    presence_state(
        &mut socket,
        json!({"alice": {"metas": [{"phx_ref": "r1", "phx_ref_prev": "r0", "name": "alice"}]}}),
    )
    .await;
    timeout(WAIT, async {
        while channel.presence_state().entries().is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    (channel, socket)
}

#[tokio::test]
async fn holds_the_presence_state_the_server_sends() {
    let server = Server::start().await;
    let client = client(&server);
    let (channel, _socket) = subscribed_with_alice(&server, &client).await;
    let state = channel.presence_state();
    let alice = &state.entries()["alice"];
    assert_eq!(
        (
            state.entries().len(),
            alice.len(),
            alice[0].ref_(),
            alice[0].previous_ref(),
            json!(alice[0].payload()),
        ),
        (1, 1, "r1", Some("r0"), json!({"name": "alice"})),
        "{state:?}"
    );
}

#[tokio::test]
async fn reads_an_empty_presence_state_on_a_removed_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let (channel, mut socket) = subscribed_with_alice(&server, &client).await;
    let closed = async {
        read_text(&mut socket).await;
        close(&mut socket, "1", "2").await;
    };
    tokio::join!(client.remove_channel(&channel), closed);
    let state = channel.presence_state();
    assert!(state.entries().is_empty(), "{state:?}");
}

/// Sends the server's `presence_diff` with `joins` and `leaves` to
/// `room:lobby`, without a `join_ref`, as the server fastlanes it.
async fn presence_diff(socket: &mut ServerSocket, joins: Value, leaves: Value) {
    let message = json!([
        null,
        null,
        "realtime:room:lobby",
        "presence_diff",
        {"joins": joins, "leaves": leaves}
    ]);
    socket
        .send(Message::text(message.to_string()))
        .await
        .unwrap();
}

/// Waits until the presence state of `channel` holds the keys `keys`, and
/// returns it.
async fn presence_keys(
    channel: &supabase_realtime::RealtimeChannel,
    keys: &[&str],
) -> supabase_realtime::PresenceState {
    timeout(WAIT, async {
        loop {
            let state = channel.presence_state();
            if state.entries().keys().eq(keys.iter().copied()) {
                return state;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[tokio::test]
async fn merges_the_presence_diffs_the_server_sends() {
    let server = Server::start().await;
    let client = client(&server);
    let (channel, mut socket) = subscribed_with_alice(&server, &client).await;
    presence_diff(
        &mut socket,
        json!({"bob": {"metas": [{"phx_ref": "r2", "name": "bob"}]}}),
        json!({}),
    )
    .await;
    let joined = presence_keys(&channel, &["alice", "bob"]).await;
    presence_diff(
        &mut socket,
        json!({}),
        json!({"alice": {"metas": [{"phx_ref": "r1"}]}}),
    )
    .await;
    let left = presence_keys(&channel, &["bob"]).await;
    assert_eq!(
        (
            joined.entries()["bob"][0].ref_(),
            left.entries()["bob"][0].payload().get("name"),
        ),
        ("r2", Some(&json!("bob"))),
        "{left:?}"
    );
}

#[tokio::test]
async fn applies_a_presence_diff_that_comes_before_the_state_after_it() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel_with(
        "room:lobby",
        RealtimeChannelConfiguration::new().presence_enabled(true),
    );
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    presence_diff(
        &mut socket,
        json!({"bob": {"metas": [{"phx_ref": "r2", "name": "bob"}]}}),
        json!({}),
    )
    .await;
    presence_state(
        &mut socket,
        json!({"alice": {"metas": [{"phx_ref": "r1", "name": "alice"}]}}),
    )
    .await;
    let state = presence_keys(&channel, &["alice", "bob"]).await;
    assert_eq!(state.entries()["bob"][0].ref_(), "r2", "{state:?}");
}

#[tokio::test]
async fn ignores_a_presence_diff_for_a_stale_join() {
    let server = Server::start().await;
    let client = client(&server);
    let (channel, mut socket) = subscribed_with_alice(&server, &client).await;
    let stale = json!([
        "9",
        null,
        "realtime:room:lobby",
        "presence_diff",
        {"joins": {"bob": {"metas": [{"phx_ref": "r2"}]}}, "leaves": {}}
    ]);
    socket.send(Message::text(stale.to_string())).await.unwrap();
    presence_diff(
        &mut socket,
        json!({"carol": {"metas": [{"phx_ref": "r3"}]}}),
        json!({}),
    )
    .await;
    let state = presence_keys(&channel, &["alice", "carol"]).await;
    assert!(!state.entries().contains_key("bob"), "{state:?}");
}

#[tokio::test]
async fn turns_presence_on_in_the_join_for_an_open_presence_stream() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let _changes = channel.presence_changes();
    let join = join_of(&server, &channel).await;
    assert_eq!(
        join[4]["config"]["presence"],
        json!({"key": "", "enabled": true}),
        "{join}"
    );
}

#[tokio::test]
async fn leaves_presence_off_in_the_join_once_the_presence_stream_is_dropped() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    drop(channel.presence_changes());
    let join = join_of(&server, &channel).await;
    assert_eq!(
        join[4]["config"]["presence"],
        json!({"key": "", "enabled": false}),
        "{join}"
    );
}

#[tokio::test]
async fn streams_the_joins_and_leaves_of_each_presence_sync() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut changes = channel.presence_changes();
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    presence_state(
        &mut socket,
        json!({"u1": {"metas": [{"phx_ref": "r1", "name": "ana"}]}}),
    )
    .await;
    let synced = timeout(WAIT, changes.next()).await.unwrap().unwrap();
    presence_diff(
        &mut socket,
        json!({"u2": {"metas": [{"phx_ref": "r2", "name": "bo"}]}}),
        json!({}),
    )
    .await;
    let joined = timeout(WAIT, changes.next()).await.unwrap().unwrap();
    presence_diff(
        &mut socket,
        json!({}),
        json!({"u1": {"metas": [{"phx_ref": "r1"}]}}),
    )
    .await;
    let left = timeout(WAIT, changes.next()).await.unwrap().unwrap();
    /// The keys and refs of `entries`.
    fn refs(
        entries: &std::collections::BTreeMap<String, Vec<supabase_realtime::PresenceEntry>>,
    ) -> Vec<(&str, &str)> {
        entries
            .iter()
            .flat_map(|(key, entries)| {
                entries
                    .iter()
                    .map(move |entry| (key.as_str(), entry.ref_()))
            })
            .collect()
    }
    assert_eq!(
        (
            (refs(synced.joins()), refs(synced.leaves())),
            (refs(joined.joins()), refs(joined.leaves())),
            (refs(left.joins()), refs(left.leaves())),
            json!(left.leaves()["u1"][0].payload()),
            channel
                .presence_state()
                .entries()
                .keys()
                .cloned()
                .collect::<Vec<_>>(),
        ),
        (
            (vec![("u1", "r1")], vec![]),
            (vec![("u2", "r2")], vec![]),
            (vec![], vec![("u1", "r1")]),
            json!({"name": "ana"}),
            vec!["u2".to_owned()],
        )
    );
}

#[tokio::test]
async fn streams_a_presence_change_through_the_stream_trait() {
    use futures_util::StreamExt;

    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut changes = channel.presence_changes();
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    presence_state(&mut socket, json!({"u1": {"metas": [{"phx_ref": "r1"}]}})).await;
    let change = timeout(WAIT, StreamExt::next(&mut changes))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(change.joins()["u1"][0].ref_(), "r1", "{change:?}");
}

#[tokio::test]
async fn ends_at_once_the_presence_changes_asked_of_a_removed_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    timeout(WAIT, client.remove_channel(&channel))
        .await
        .unwrap();
    let mut changes = channel.presence_changes();
    assert!(timeout(WAIT, changes.next()).await.unwrap().is_none());
}

/// The keys of `state`.
fn keys(state: &supabase_realtime::PresenceState) -> Vec<&str> {
    state.entries().keys().map(String::as_str).collect()
}

#[tokio::test]
async fn streams_the_current_presence_state_then_each_sync() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut states = channel.presence_states();
    let first = timeout(WAIT, states.next()).await.unwrap().unwrap();
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    presence_state(&mut socket, json!({"u1": {"metas": [{"phx_ref": "r1"}]}})).await;
    let synced = timeout(WAIT, states.next()).await.unwrap().unwrap();
    presence_diff(
        &mut socket,
        json!({"u2": {"metas": [{"phx_ref": "r2"}]}}),
        json!({}),
    )
    .await;
    let joined = timeout(WAIT, states.next()).await.unwrap().unwrap();
    assert_eq!(
        (keys(&first), keys(&synced), keys(&joined)),
        (vec![], vec!["u1"], vec!["u1", "u2"])
    );
}

#[tokio::test]
async fn skips_to_the_latest_presence_state_for_a_slow_consumer() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut states = channel.presence_states();
    timeout(WAIT, states.next()).await.unwrap();
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    presence_state(&mut socket, json!({"u1": {"metas": [{"phx_ref": "r1"}]}})).await;
    presence_diff(
        &mut socket,
        json!({"u2": {"metas": [{"phx_ref": "r2"}]}}),
        json!({}),
    )
    .await;
    presence_keys(&channel, &["u1", "u2"]).await;
    let latest = timeout(WAIT, states.next()).await.unwrap().unwrap();
    assert_eq!(keys(&latest), ["u1", "u2"]);
}

#[tokio::test]
async fn turns_presence_on_in_the_join_for_an_open_presence_states_stream() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let _states = channel.presence_states();
    let join = join_of(&server, &channel).await;
    assert_eq!(
        join[4]["config"]["presence"],
        json!({"key": "", "enabled": true}),
        "{join}"
    );
}

#[tokio::test]
async fn ends_at_once_the_presence_states_asked_of_a_removed_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    timeout(WAIT, client.remove_channel(&channel))
        .await
        .unwrap();
    let mut states = channel.presence_states();
    assert!(timeout(WAIT, states.next()).await.unwrap().is_none());
}

#[tokio::test]
async fn keeps_reading_the_end_of_the_presence_states_of_a_removed_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    timeout(WAIT, client.remove_channel(&channel))
        .await
        .unwrap();
    let mut states = channel.presence_states();
    let ends = (
        timeout(WAIT, states.next()).await.unwrap(),
        timeout(WAIT, states.next()).await.unwrap(),
    );
    assert_eq!(ends, (None, None));
}

#[tokio::test]
async fn ends_the_presence_states_of_a_removed_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let mut states = channel.presence_states();
    timeout(WAIT, states.next()).await.unwrap();
    timeout(WAIT, client.remove_channel(&channel))
        .await
        .unwrap();
    assert!(timeout(WAIT, states.next()).await.unwrap().is_none());
}

#[tokio::test]
async fn names_the_presence_states_in_its_debug_output() {
    let server = Server::start().await;
    let states = client(&server).channel("room:lobby").presence_states();
    assert_eq!(format!("{states:?}"), "PresenceStates { .. }");
}

#[tokio::test]
async fn reports_every_presence_entry_as_a_leave_on_an_unsubscribe() {
    let server = Server::start().await;
    let client = client(&server);
    let (channel, mut socket) = subscribed_with_alice(&server, &client).await;
    let mut changes = channel.presence_changes();
    let closed = async {
        read_text(&mut socket).await;
        close(&mut socket, "1", "2").await;
    };
    tokio::join!(channel.unsubscribe(), closed);
    let left = timeout(WAIT, changes.next()).await.unwrap().unwrap();
    let state = channel.presence_state();
    assert_eq!(
        (
            left.joins().len(),
            left.leaves()["alice"][0].ref_(),
            state.entries().len(),
        ),
        (0, "r1", 0),
        "{left:?}"
    );
}

#[tokio::test]
async fn ends_the_presence_streams_of_a_channel_the_server_closed() {
    let server = Server::start().await;
    let client = client(&server);
    let (channel, mut socket) = subscribed_with_alice(&server, &client).await;
    let mut changes = channel.presence_changes();
    let mut states = channel.presence_states();
    timeout(WAIT, states.next()).await.unwrap();
    close(&mut socket, "1", "1").await;
    let ended = (
        timeout(WAIT, changes.next()).await.unwrap(),
        timeout(WAIT, states.next()).await.unwrap(),
    );
    let state = channel.presence_state();
    assert_eq!(
        (ended, state.entries().len()),
        ((None, None), 0),
        "{state:?}"
    );
}

#[tokio::test]
async fn ends_a_presence_changes_stream_opened_after_subscribe_without_presence() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let (subscribed, _socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    let mut late = channel.presence_changes();
    assert!(timeout(WAIT, late.next()).await.unwrap().is_none());
}

#[tokio::test]
async fn ends_a_presence_states_stream_opened_after_subscribe_without_presence() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let (subscribed, _socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    let mut late = channel.presence_states();
    let first = timeout(WAIT, late.next()).await.unwrap();
    let end = timeout(WAIT, late.next()).await.unwrap();
    assert_eq!((first, end), (Some(Default::default()), None));
}

#[tokio::test]
async fn accepts_a_late_presence_stream_when_an_earlier_one_turned_presence_on() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let _early = channel.presence_changes();
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    let mut late = channel.presence_changes();
    presence_state(&mut socket, json!({"u1": {"metas": [{"phx_ref": "r1"}]}})).await;
    let change = timeout(WAIT, late.next()).await.unwrap().unwrap();
    assert_eq!(change.joins()["u1"][0].ref_(), "r1", "{change:?}");
}

#[tokio::test]
async fn accepts_a_late_presence_stream_on_a_channel_with_presence_enabled() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel_with(
        "room:lobby",
        RealtimeChannelConfiguration::new().presence_enabled(true),
    );
    let (subscribed, mut socket) = tokio::join!(channel.subscribe(), accept_and_confirm(&server));
    subscribed.unwrap();
    let mut late = channel.presence_states();
    timeout(WAIT, late.next()).await.unwrap();
    presence_state(&mut socket, json!({"u1": {"metas": [{"phx_ref": "r1"}]}})).await;
    let state = timeout(WAIT, late.next()).await.unwrap().unwrap();
    assert_eq!(keys(&state), ["u1"]);
}

#[tokio::test]
async fn decodes_the_presence_payloads_the_server_sends() {
    /// A presence payload.
    #[derive(Debug, PartialEq, serde::Deserialize)]
    struct Named {
        name: String,
    }

    let server = Server::start().await;
    let client = client(&server);
    let (channel, _socket) = subscribed_with_alice(&server, &client).await;
    let decoded = channel.presence_state().decode::<Named>();
    assert_eq!(
        decoded,
        [(
            "alice".to_owned(),
            vec![Named {
                name: "alice".to_owned()
            }]
        )]
        .into()
    );
}

/// A client whose channel of `room:lobby` is subscribed, the channel, and
/// the server's socket.
async fn subscribed(
    server: &Server,
) -> (
    RealtimeClient,
    supabase_realtime::RealtimeChannel,
    ServerSocket,
) {
    let client = client(server);
    let channel = client.channel("room:lobby");
    let (subscribed, socket) = tokio::join!(channel.subscribe(), accept_and_confirm(server));
    subscribed.unwrap();
    (client, channel, socket)
}

#[tokio::test]
async fn sends_a_track_and_returns_once_the_server_replies_ok() {
    let server = Server::start().await;
    let (_client, channel, mut socket) = subscribed(&server).await;
    let answer = async {
        let push = read_text(&mut socket).await;
        reply(&mut socket, "2", "ok", json!({})).await;
        push
    };
    let payload = json!({"name": "alice"});
    let (tracked, push) = tokio::join!(channel.track(&payload), answer);
    tracked.unwrap();
    assert_eq!(
        push,
        json!([
            "1",
            "2",
            "realtime:room:lobby",
            "presence",
            {"type": "presence", "event": "track", "payload": {"name": "alice"}}
        ])
    );
}

#[tokio::test]
async fn waits_for_the_reply_of_a_track_on_a_channel_that_does_not_acknowledge_broadcasts() {
    let server = Server::start().await;
    let (_client, channel, mut socket) = subscribed(&server).await;
    let payload = json!({"name": "alice"});
    let mut tracked = std::pin::pin!(channel.track(&payload));
    tokio::select! {
        result = &mut tracked => panic!("{result:?}"),
        _ = read_text(&mut socket) => {}
    }
    let early = timeout(Duration::from_millis(200), &mut tracked).await;
    reply(&mut socket, "2", "ok", json!({})).await;
    let late = timeout(WAIT, tracked).await.unwrap();
    assert_eq!((early.is_err(), late.is_ok()), (true, true), "{late:?}");
}

#[tokio::test]
async fn sends_a_track_payload_with_its_serde_renames() {
    /// A presence payload with renamed fields.
    #[derive(serde::Serialize)]
    #[serde(rename_all = "camelCase")]
    struct Status {
        last_seen_at: u64,
        #[serde(rename = "user")]
        name: &'static str,
    }

    let server = Server::start().await;
    let (_client, channel, mut socket) = subscribed(&server).await;
    let answer = async {
        let push = read_text(&mut socket).await;
        reply(&mut socket, "2", "ok", json!({})).await;
        push
    };
    let payload = Status {
        last_seen_at: 1,
        name: "alice",
    };
    let (tracked, push) = tokio::join!(channel.track(&payload), answer);
    tracked.unwrap();
    assert_eq!(
        push[4]["payload"],
        json!({"lastSeenAt": 1, "user": "alice"})
    );
}

#[tokio::test]
async fn sends_an_untrack_and_returns_once_the_server_replies_ok() {
    let server = Server::start().await;
    let (_client, channel, mut socket) = subscribed(&server).await;
    let answer = async {
        let push = read_text(&mut socket).await;
        reply(&mut socket, "2", "ok", json!({})).await;
        push
    };
    let (untracked, push) = tokio::join!(channel.untrack(), answer);
    untracked.unwrap();
    assert_eq!(
        push,
        json!([
            "1",
            "2",
            "realtime:room:lobby",
            "presence",
            {"type": "presence", "event": "untrack"}
        ])
    );
}

#[tokio::test(start_paused = true)]
async fn fails_an_untrack_with_no_reply_after_ten_seconds() {
    let server = Server::start().await;
    let (_client, channel, mut socket) = subscribed(&server).await;
    let mut untracked = std::pin::pin!(channel.untrack());
    tokio::select! {
        result = &mut untracked => panic!("{result:?}"),
        _ = read_text(&mut socket) => {}
    }
    let start = tokio::time::Instant::now();
    let error = timeout(Duration::from_secs(60), untracked)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(
        (error.kind(), start.elapsed()),
        (ErrorKind::Timeout, Duration::from_secs(10))
    );
}

#[tokio::test]
async fn fails_a_track_on_a_channel_that_is_not_subscribed() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let payload = json!({"name": "alice"});
    let tracked = timeout(WAIT, channel.track(&payload)).await;
    let error = tracked.unwrap().unwrap_err();
    assert_eq!(
        (error.kind(), error.message()),
        (
            ErrorKind::NotSubscribed,
            "the channel is not subscribed: call `subscribe` first"
        )
    );
}

#[tokio::test]
async fn fails_an_untrack_on_a_channel_that_is_not_subscribed() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let untracked = timeout(WAIT, channel.untrack()).await;
    assert_eq!(
        untracked.unwrap().unwrap_err().kind(),
        ErrorKind::NotSubscribed
    );
}

/// The next frame the server reads on `socket`, whatever its kind.
async fn next_frame(socket: &mut ServerSocket) -> Message {
    use futures_util::StreamExt;

    timeout(WAIT, socket.next())
        .await
        .expect("a frame")
        .expect("an open socket")
        .unwrap()
}

#[tokio::test]
async fn sends_no_presence_frame_once_the_join_of_a_refused_track_is_confirmed() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    let payload = json!({"name": "alice"});
    let joined = async {
        let (mut socket, _) = server.accept().await;
        let join = read_text(&mut socket).await;
        let tracked = timeout(WAIT, channel.track(&payload)).await;
        reply(&mut socket, join[1].as_str().unwrap(), "ok", json!({})).await;
        (tracked, socket)
    };
    let (subscribed, (tracked, mut socket)) = tokio::join!(channel.subscribe(), joined);
    subscribed.unwrap();
    assert_eq!(
        tracked.unwrap().unwrap_err().kind(),
        ErrorKind::NotSubscribed
    );
    timeout(WAIT, channel.broadcast("cursor", &json!({})))
        .await
        .unwrap()
        .unwrap();
    // The broadcast comes next, so no presence frame went out before it.
    let frame = next_frame(&mut socket).await;
    assert!(frame.is_binary(), "{frame:?}");
}

#[tokio::test]
async fn fails_a_track_whose_payload_is_not_a_json_object_and_sends_nothing() {
    let server = Server::start().await;
    let (_client, channel, mut socket) = subscribed(&server).await;
    let error = timeout(WAIT, channel.track(&[1, 2]))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(
        (error.kind(), error.message()),
        (
            ErrorKind::InvalidRequest,
            "the payload does not encode as a JSON object"
        )
    );
    timeout(WAIT, channel.broadcast("cursor", &json!({})))
        .await
        .unwrap()
        .unwrap();
    // The broadcast comes next, so the track sent nothing.
    let frame = next_frame(&mut socket).await;
    assert!(frame.is_binary(), "{frame:?}");
}

#[tokio::test]
async fn fails_a_track_whose_payload_does_not_serialize_with_the_serde_error() {
    use std::{collections::BTreeMap, error::Error};

    let server = Server::start().await;
    let (_client, channel, _socket) = subscribed(&server).await;
    // A JSON object key must be a string, so a tuple key does not serialize.
    let payload = BTreeMap::from([((1, 2), 3)]);
    let error = timeout(WAIT, channel.track(&payload))
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(
        (error.kind(), error.source().is_some()),
        (ErrorKind::InvalidRequest, true)
    );
}

#[tokio::test]
async fn fails_a_track_on_a_removed_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    timeout(WAIT, client.remove_channel(&channel))
        .await
        .unwrap();
    let payload = json!({"name": "alice"});
    let tracked = timeout(WAIT, channel.track(&payload)).await;
    assert_eq!(
        tracked.unwrap().unwrap_err().kind(),
        ErrorKind::ChannelRemoved
    );
}

#[tokio::test]
async fn fails_an_untrack_on_a_removed_channel() {
    let server = Server::start().await;
    let client = client(&server);
    let channel = client.channel("room:lobby");
    timeout(WAIT, client.remove_channel(&channel))
        .await
        .unwrap();
    let untracked = timeout(WAIT, channel.untrack()).await;
    assert_eq!(
        untracked.unwrap().unwrap_err().kind(),
        ErrorKind::ChannelRemoved
    );
}
