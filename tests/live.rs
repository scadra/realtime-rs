//! Connect, disconnect, status, heartbeats, subscribe, unsubscribe, channel
//! removal, the access token, broadcasts, private channels, and stored
//! broadcasts and their replay, through the public API, against a real
//! Realtime server: the local stack of `supabase start`, as supabase-swift's
//! `RealtimeIntegrationTests`.
//!
//! The tests are ignored by default. To run them:
//!
//! ```sh
//! cd tests && supabase start -x studio,imgproxy,mailpit,storage-api,edge-runtime,logflare,vector,postgres-meta,supavisor,gotrue,postgrest
//! cargo test --test live -- --ignored
//! ```

// These tests use Tokio and TCP, which wasm32 does not have.
#![cfg(not(target_arch = "wasm32"))]

mod common;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::WAIT;
use serde_json::json;
use supabase_realtime::{
    BroadcastOptions, BroadcastPayload, BroadcastReplay, ErrorKind, HeartbeatEvent,
    RealtimeChannel, RealtimeChannelConfiguration, RealtimeChannelStatus, RealtimeClient,
    RealtimeClientStatus, RealtimeServerLogLevel, StatusChanges,
};
use tokio::time::timeout;

/// The anon key of every `supabase start` stack, a public demo key.
const ANON_KEY: &str = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZS1kZW1vIiwicm9sZSI6ImFub24iLCJleHAiOjE5ODM4MTI5OTZ9.CRXP1A7WOeoJeXxjNni43kdQwgnWNReilDMblYTn_I0";

/// A token of the `authenticated` role, signed with the demo JWT secret of
/// every `supabase start` stack, which the policies of
/// `tests/supabase/migrations` let read and write `rust-private:` topics.
const AUTHENTICATED_TOKEN: &str = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZS1kZW1vIiwicm9sZSI6ImF1dGhlbnRpY2F0ZWQiLCJleHAiOjE5ODM4MTI5OTZ9.ngx5ly2-mJLWvnIJcN0TidZYlRiVjae76Jt30y4MhJA";

/// The publishable key of every `supabase start` stack, a public demo key.
const PUBLISHABLE_KEY: &str = "sb_publishable_ACJWlzQHlZjBrEguHvfOxg_3BJgxAaH";

/// The Realtime URL of the stack: `SUPABASE_URL` when set, else the CLI's
/// default API port.
fn realtime_url() -> String {
    let api = std::env::var("SUPABASE_URL").unwrap_or_else(|_| "http://127.0.0.1:54321".into());
    format!("{}/realtime/v1", api.trim_end_matches('/'))
}

/// A client of the stack with `key`.
fn client(key: &str) -> RealtimeClient {
    RealtimeClient::new(realtime_url(), key).unwrap()
}

/// Reads the next `n` statuses of `changes`.
async fn next_statuses(changes: &mut StatusChanges, n: usize) -> Vec<RealtimeClientStatus> {
    let mut seen = Vec::new();
    for _ in 0..n {
        seen.push(timeout(WAIT, changes.next()).await.unwrap().unwrap());
    }
    seen
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn connects_and_disconnects() {
    let client = client(ANON_KEY);
    assert_eq!(client.status(), RealtimeClientStatus::Disconnected(None));
    client.connect().await.unwrap();
    assert_eq!(client.status(), RealtimeClientStatus::Connected);
    client.disconnect().await;
    assert_eq!(client.status(), RealtimeClientStatus::Disconnected(None));
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn streams_each_status_of_a_connection() {
    let client = client(ANON_KEY);
    let mut changes = client.status_changes();
    client.connect().await.unwrap();
    client.disconnect().await;
    assert_eq!(
        next_statuses(&mut changes, 4).await,
        [
            RealtimeClientStatus::Disconnected(None),
            RealtimeClientStatus::Connecting { attempt: 1 },
            RealtimeClientStatus::Connected,
            RealtimeClientStatus::Disconnected(None),
        ]
    );
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn keeps_one_connection_for_repeated_connects() {
    let client = client(ANON_KEY);
    let mut changes = client.status_changes();
    for _ in 0..3 {
        client.connect().await.unwrap();
    }
    client.disconnect().await;
    assert_eq!(
        next_statuses(&mut changes, 4).await,
        [
            RealtimeClientStatus::Disconnected(None),
            RealtimeClientStatus::Connecting { attempt: 1 },
            RealtimeClientStatus::Connected,
            RealtimeClientStatus::Disconnected(None),
        ]
    );
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn connects_with_a_publishable_key() {
    let client = client(PUBLISHABLE_KEY);
    client.connect().await.unwrap();
    assert_eq!(client.status(), RealtimeClientStatus::Connected);
    client.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn fails_a_connect_with_an_unknown_key_as_unauthorized() {
    let client = client("not-a-key");
    let error = client.connect().await.unwrap_err();
    assert_eq!(
        (error.kind(), error.message()),
        (
            ErrorKind::Unauthorized,
            "websocket upgrade failed with HTTP status 401"
        )
    );
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn gets_a_heartbeat_acknowledged_by_the_server() {
    let client = RealtimeClient::builder(realtime_url(), ANON_KEY)
        .heartbeat_interval(Duration::from_millis(200))
        .build()
        .unwrap();
    let mut heartbeats = client.heartbeats();
    client.connect().await.unwrap();
    let mut seen = Vec::new();
    for _ in 0..2 {
        seen.push(timeout(WAIT, heartbeats.next()).await.unwrap().unwrap());
    }
    assert_eq!(seen[0], HeartbeatEvent::Sent);
    assert!(
        matches!(seen[1], HeartbeatEvent::Acknowledged { .. }),
        "{seen:?}"
    );
    client.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn subscribes_to_a_public_channel() {
    let client = client(ANON_KEY);
    let channel = client.channel("room:lobby");
    timeout(WAIT, channel.subscribe()).await.unwrap().unwrap();
    assert_eq!(channel.status(), RealtimeChannelStatus::Subscribed);
    client.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn subscribes_two_channels_on_one_socket() {
    let client = client(ANON_KEY);
    let (first, second) = (client.channel("room:one"), client.channel("room:two"));
    let (first_joined, second_joined) = tokio::join!(
        timeout(WAIT, first.subscribe()),
        timeout(WAIT, second.subscribe())
    );
    first_joined.unwrap().unwrap();
    second_joined.unwrap().unwrap();
    assert_eq!(
        (first.status(), second.status()),
        (
            RealtimeChannelStatus::Subscribed,
            RealtimeChannelStatus::Subscribed
        )
    );
    client.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn unsubscribes_once_the_server_closes_the_channel() {
    let client = client(ANON_KEY);
    let channel = client.channel("room:lobby");
    timeout(WAIT, channel.subscribe()).await.unwrap().unwrap();
    timeout(WAIT, channel.unsubscribe()).await.unwrap();
    assert_eq!(channel.status(), RealtimeChannelStatus::Unsubscribed);
    client.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn removes_a_subscribed_channel() {
    let client = client(ANON_KEY);
    let channel = client.channel("room:lobby");
    timeout(WAIT, channel.subscribe()).await.unwrap().unwrap();
    timeout(WAIT, client.remove_channel(&channel))
        .await
        .unwrap();
    assert_eq!(
        (client.channels().len(), channel.status()),
        (0, RealtimeChannelStatus::Unsubscribed)
    );
    client.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn subscribes_with_the_access_token_set() {
    let client = client(ANON_KEY);
    client.set_auth(Some(ANON_KEY.to_owned())).await;
    let channel = client.channel("room:lobby");
    timeout(WAIT, channel.subscribe()).await.unwrap().unwrap();
    assert_eq!(channel.status(), RealtimeChannelStatus::Subscribed);
    client.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn fails_a_subscribe_whose_access_token_the_server_refuses() {
    let client = client(ANON_KEY);
    client.set_auth(Some("not-a-jwt".to_owned())).await;
    let channel = client.channel("room:lobby");
    // The server waits 5 seconds before it refuses a token.
    let error = timeout(Duration::from_secs(10), channel.subscribe())
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(
        (error.kind(), error.code()),
        (ErrorKind::Unauthorized, Some("MalformedJWT"))
    );
    client.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn joins_with_the_token_of_the_access_token_callback() {
    let client = RealtimeClient::builder(realtime_url(), ANON_KEY)
        .access_token(|| async { Ok::<_, std::convert::Infallible>(Some("not-a-jwt".to_owned())) })
        .build()
        .unwrap();
    let channel = client.channel("room:lobby");
    // The server refuses the callback's token, so the join carried it. It
    // waits 5 seconds before it refuses a token.
    let error = timeout(Duration::from_secs(10), channel.subscribe())
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(
        (error.kind(), error.code()),
        (ErrorKind::Unauthorized, Some("MalformedJWT"))
    );
    client.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn subscribes_with_a_server_log_level() {
    let client = RealtimeClient::builder(realtime_url(), ANON_KEY)
        .server_log_level(RealtimeServerLogLevel::ERROR)
        .build()
        .unwrap();
    let channel = client.channel("room:lobby");
    timeout(WAIT, channel.subscribe()).await.unwrap().unwrap();
    assert_eq!(channel.status(), RealtimeChannelStatus::Subscribed);
    client.disconnect().await;
}

/// Two clients subscribed to `topic`: the sender, and the receiver with a
/// stream of every broadcast.
async fn sender_and_receiver(
    topic: &str,
) -> (
    RealtimeClient,
    RealtimeChannel,
    RealtimeClient,
    supabase_realtime::Broadcasts,
) {
    sender_and_receiver_with(topic, RealtimeChannelConfiguration::new()).await
}

/// [`sender_and_receiver`], with the sender's channel created with
/// `configuration`.
async fn sender_and_receiver_with(
    topic: &str,
    configuration: RealtimeChannelConfiguration,
) -> (
    RealtimeClient,
    RealtimeChannel,
    RealtimeClient,
    supabase_realtime::Broadcasts,
) {
    let (sender, receiver) = (client(ANON_KEY), client(ANON_KEY));
    let sending = sender.channel_with(topic, configuration);
    let receiving = receiver.channel(topic);
    let messages = receiving.broadcasts("*");
    let (sent_join, received_join) = tokio::join!(
        timeout(WAIT, sending.subscribe()),
        timeout(WAIT, receiving.subscribe())
    );
    sent_join.unwrap().unwrap();
    received_join.unwrap().unwrap();
    (sender, sending, receiver, messages)
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn delivers_a_broadcast_to_another_client() {
    let (sender, sending, receiver, mut messages) =
        sender_and_receiver("room:broadcast-json").await;
    sending.broadcast("cursor", &json!({"x": 1})).await.unwrap();
    let message = timeout(WAIT, messages.next()).await.unwrap().unwrap();
    assert_eq!(
        (message.event(), message.payload()),
        ("cursor", &BroadcastPayload::Json(json!({"x": 1})))
    );
    sender.disconnect().await;
    receiver.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn delivers_a_broadcast_of_raw_bytes_to_another_client() {
    let (sender, sending, receiver, mut messages) =
        sender_and_receiver("room:broadcast-bytes").await;
    sending
        .broadcast_bytes("frame", vec![0xDE, 0xAD, 0xBE, 0xEF])
        .await
        .unwrap();
    let message = timeout(WAIT, messages.next()).await.unwrap().unwrap();
    assert_eq!(
        (message.event(), message.payload()),
        (
            "frame",
            &BroadcastPayload::Binary(vec![0xDE, 0xAD, 0xBE, 0xEF])
        )
    );
    sender.disconnect().await;
    receiver.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn delivers_its_own_broadcast_to_a_client_that_asks_for_it() {
    let client = client(ANON_KEY);
    let channel = client.channel_with(
        "room:broadcast-self",
        RealtimeChannelConfiguration::new().receives_own_broadcasts(true),
    );
    let mut messages = channel.broadcasts("cursor");
    timeout(WAIT, channel.subscribe()).await.unwrap().unwrap();
    channel.broadcast("cursor", &json!({"x": 1})).await.unwrap();
    let message = timeout(WAIT, messages.next()).await.unwrap().unwrap();
    assert_eq!(message.payload(), &BroadcastPayload::Json(json!({"x": 1})));
    client.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn does_not_deliver_its_own_broadcast_to_a_client_by_default() {
    let client = client(ANON_KEY);
    let channel = client.channel("room:broadcast-no-self");
    let mut messages = channel.broadcasts("cursor");
    timeout(WAIT, channel.subscribe()).await.unwrap().unwrap();
    channel.broadcast("cursor", &json!({"x": 1})).await.unwrap();
    // As supabase-swift's `broadcastWithoutOwnBroadcasts`: an echo would
    // come well within half a second.
    let echo = timeout(Duration::from_millis(500), messages.next()).await;
    assert!(echo.is_err(), "{echo:?}");
    client.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn returns_from_an_acknowledged_broadcast_that_reaches_another_client() {
    let (sender, sending, receiver, mut messages) = sender_and_receiver_with(
        "room:broadcast-ack",
        RealtimeChannelConfiguration::new().acknowledges_broadcasts(true),
    )
    .await;
    timeout(WAIT, sending.broadcast("cursor", &json!({"x": 1})))
        .await
        .unwrap()
        .unwrap();
    let message = timeout(WAIT, messages.next()).await.unwrap().unwrap();
    assert_eq!(message.payload(), &BroadcastPayload::Json(json!({"x": 1})));
    sender.disconnect().await;
    receiver.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn delivers_a_broadcast_sent_over_http_without_a_socket() {
    let (sender, receiver) = (client(ANON_KEY), client(ANON_KEY));
    let topic = "room:broadcast-http";
    let receiving = receiver.channel(topic);
    let mut messages = receiving.broadcasts("cursor");
    timeout(WAIT, receiving.subscribe()).await.unwrap().unwrap();
    timeout(
        WAIT,
        sender.channel(topic).http_send("cursor", &json!({"x": 1})),
    )
    .await
    .unwrap()
    .unwrap();
    let message = timeout(WAIT, messages.next()).await.unwrap().unwrap();
    assert_eq!(
        (message.payload(), sender.status()),
        (
            &BroadcastPayload::Json(json!({"x": 1})),
            RealtimeClientStatus::Disconnected(None)
        )
    );
    receiver.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn fails_at_once_to_subscribe_to_a_private_channel_no_policy_lets_it_read() {
    let client = client(ANON_KEY);
    let channel = client.channel_with(
        "rust-private-denied",
        RealtimeChannelConfiguration::new().private(true),
    );
    // The server waits 5 seconds before it refuses a join; a bound under the
    // 10 second join timeout shows that the refusal, not the timeout, ends it.
    let error = timeout(Duration::from_secs(9), channel.subscribe())
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(
        (
            error.kind(),
            error.code(),
            error.is_retryable(),
            channel.status(),
        ),
        (
            ErrorKind::Unauthorized,
            Some("Unauthorized"),
            false,
            RealtimeChannelStatus::Failed(error.clone()),
        )
    );
    client.disconnect().await;
}

/// A client of the stack signed in as the `authenticated` role, and its
/// private channel on `topic`, subscribed.
async fn private_subscriber(topic: &str) -> (RealtimeClient, RealtimeChannel) {
    authenticated_subscriber(topic, RealtimeChannelConfiguration::new().private(true)).await
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn delivers_a_broadcast_on_a_private_channel_a_policy_lets_it_use() {
    let topic = "rust-private:broadcast";
    let (receiver, receiving) = private_subscriber(topic).await;
    let mut messages = receiving.broadcasts("cursor");
    let (sender, sending) = private_subscriber(topic).await;
    timeout(WAIT, sending.broadcast("cursor", &json!({"x": 1})))
        .await
        .unwrap()
        .unwrap();
    let message = timeout(WAIT, messages.next()).await.unwrap().unwrap();
    assert_eq!(message.payload(), &BroadcastPayload::Json(json!({"x": 1})));
    sender.disconnect().await;
    receiver.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn delivers_a_broadcast_sent_over_http_on_a_private_channel() {
    let topic = "rust-private:broadcast-http";
    let (receiver, receiving) = private_subscriber(topic).await;
    let mut messages = receiving.broadcasts("cursor");
    let sender = client(ANON_KEY);
    sender.set_auth(Some(AUTHENTICATED_TOKEN.to_owned())).await;
    let sending = sender.channel_with(topic, RealtimeChannelConfiguration::new().private(true));
    timeout(WAIT, sending.http_send("cursor", &json!({"x": 1})))
        .await
        .unwrap()
        .unwrap();
    let message = timeout(WAIT, messages.next()).await.unwrap().unwrap();
    assert_eq!(message.payload(), &BroadcastPayload::Json(json!({"x": 1})));
    receiver.disconnect().await;
}

/// A client of the stack signed in as the `authenticated` role, and its
/// channel on `topic` with `configuration`, subscribed.
async fn authenticated_subscriber(
    topic: &str,
    configuration: RealtimeChannelConfiguration,
) -> (RealtimeClient, RealtimeChannel) {
    let client = client(ANON_KEY);
    client.set_auth(Some(AUTHENTICATED_TOKEN.to_owned())).await;
    let channel = client.channel_with(topic, configuration);
    timeout(WAIT, channel.subscribe()).await.unwrap().unwrap();
    (client, channel)
}

/// A topic of its own under `rust-private:`, so that no other run's stored
/// messages replay into it.
fn fresh_private_topic(name: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("rust-private:{name}-{nanos}")
}

/// Stores a broadcast of `note` with `payload` on `topic`, and waits until
/// the server acknowledges that it stored it.
async fn store(topic: &str, payload: &serde_json::Value) {
    let (sender, sending) = authenticated_subscriber(
        topic,
        RealtimeChannelConfiguration::new()
            .private(true)
            .acknowledges_broadcasts(true),
    )
    .await;
    timeout(
        WAIT,
        sending.broadcast_with("note", payload, BroadcastOptions::new().persist()),
    )
    .await
    .unwrap()
    .unwrap();
    sender.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn replays_a_stored_broadcast_to_a_channel_that_joins_later() {
    let topic = fresh_private_topic("replay");
    let since = SystemTime::now() - Duration::from_secs(5);
    store(&topic, &json!({"text": "stored"})).await;
    let client = client(ANON_KEY);
    client.set_auth(Some(AUTHENTICATED_TOKEN.to_owned())).await;
    let channel = client.channel_with(
        &topic,
        RealtimeChannelConfiguration::new()
            .private(true)
            .replay(BroadcastReplay::since(since).limit(10)),
    );
    let mut notes = channel.broadcasts("note");
    timeout(WAIT, channel.subscribe()).await.unwrap().unwrap();
    let note = timeout(WAIT, notes.next()).await.unwrap().unwrap();
    assert_eq!(
        (note.payload(), note.is_replayed()),
        (&BroadcastPayload::Json(json!({"text": "stored"})), true)
    );
    client.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn replays_nothing_to_a_channel_that_joins_without_a_replay_window() {
    let topic = fresh_private_topic("no-replay");
    store(&topic, &json!({"text": "stored"})).await;
    let (receiver, receiving) =
        authenticated_subscriber(&topic, RealtimeChannelConfiguration::new().private(true)).await;
    let mut notes = receiving.broadcasts("note");
    // The server pushes a replay right after its join reply, so a stored
    // message would come well within a second. The test of the replay above
    // shows that the server stores the message.
    let replayed = timeout(Duration::from_secs(1), notes.next()).await;
    assert!(replayed.is_err(), "{replayed:?}");
    receiver.disconnect().await;
}
