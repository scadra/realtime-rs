//! Subscribe and the channel status, through the public API, against a local
//! WebSocket server.

// These tests use Tokio and TCP, which wasm32 does not have.
#![cfg(not(target_arch = "wasm32"))]

mod common;

use common::{Server, ServerSocket, WAIT, read_text};
use futures_util::SinkExt;
use serde_json::{Value, json};
use supabase_realtime::{ErrorKind, RealtimeChannelStatus, RealtimeClient};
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
    let (subscribed, _socket) = tokio::join!(channel.subscribe(), stopped);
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
