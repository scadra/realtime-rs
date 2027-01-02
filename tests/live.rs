//! Connect, disconnect, status, heartbeats, subscribe, unsubscribe, channel
//! removal, the access token, broadcasts, private channels, stored
//! broadcasts and their replay, Postgres changes, and presence, through the
//! public API, against a real Realtime server: the local stack of
//! `supabase start`, as supabase-swift's `RealtimeIntegrationTests`.
//!
//! The tests are ignored by default. To run them:
//!
//! ```sh
//! cd tests && supabase start -x studio,imgproxy,mailpit,storage-api,edge-runtime,logflare,vector,postgres-meta,supavisor,gotrue
//! cargo test --test live -- --ignored
//! ```

// These tests use Tokio and TCP, which wasm32 does not have.
#![cfg(not(target_arch = "wasm32"))]

mod common;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use common::WAIT;
use serde_json::json;
use supabase_realtime::{
    BroadcastOptions, BroadcastPayload, BroadcastReplay, ChannelEvents, ErrorKind, HeartbeatEvent,
    PostgresChange, PostgresChangeEvent, PostgresChangeKind, PostgresChanges,
    PostgresChangesOptions, PresenceChange, PresenceChanges, RealtimeChannel,
    RealtimeChannelConfiguration, RealtimeChannelEvent, RealtimeChannelStatus, RealtimeClient,
    RealtimeClientStatus, RealtimePostgresFilter, RealtimeServerLogLevel, StatusChanges,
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

/// The API URL of the stack: `SUPABASE_URL` when set, else the CLI's
/// default API port.
fn api_url() -> String {
    let api = std::env::var("SUPABASE_URL").unwrap_or_else(|_| "http://127.0.0.1:54321".into());
    api.trim_end_matches('/').to_owned()
}

/// The Realtime URL of the stack.
fn realtime_url() -> String {
    format!("{}/realtime/v1", api_url())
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

/// An id of its own, for a row of `rust_postgres_changes` or a public
/// topic, so that no other run's changes or presence match it.
fn fresh_id(name: &str) -> String {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_nanos();
    format!("rust-{name}-{nanos}")
}

/// Sends `body` with `method` to `rust_postgres_changes` through PostgREST,
/// with the query `query` and the `Prefer` header `prefer`, as anon, and
/// checks that PostgREST accepted it.
async fn write_rows(
    method: reqwest::Method,
    query: &str,
    body: Option<serde_json::Value>,
    prefer: Option<&str>,
) {
    // The crate brings rustls with no default provider, which a reqwest
    // client needs even for plain HTTP. rustls 0.23.48 deprecates its ring
    // provider; the crate uses it too.
    #[allow(deprecated)]
    let _ = rustls::crypto::ring::default_provider().install_default();
    let url = format!("{}/rest/v1/rust_postgres_changes{query}", api_url());
    let mut request = reqwest::Client::new()
        .request(method, url)
        .header("apikey", ANON_KEY)
        .bearer_auth(ANON_KEY);
    if let Some(body) = body {
        request = request
            .header("Content-Type", "application/json")
            .body(body.to_string());
    }
    if let Some(prefer) = prefer {
        request = request.header("Prefer", prefer);
    }
    let response = timeout(WAIT, request.send()).await.unwrap().unwrap();
    let status = response.status();
    assert!(status.is_success(), "{status}: {:?}", response.text().await);
}

/// Inserts the row `id` with `value`.
async fn insert_row(id: &str, value: &str) {
    write_rows(
        reqwest::Method::POST,
        "",
        Some(json!({"id": id, "value": value})),
        None,
    )
    .await;
}

/// Sets the value of the row `id` to `value`.
async fn update_row(id: &str, value: &str) {
    write_rows(
        reqwest::Method::PATCH,
        &format!("?id=eq.{id}"),
        Some(json!({"value": value})),
        None,
    )
    .await;
}

/// Deletes the row `id`.
async fn delete_row(id: &str) {
    write_rows(reqwest::Method::DELETE, &format!("?id=eq.{id}"), None, None).await;
}

/// The id of the row of `change`: of its record, or of its old record for
/// a delete.
fn row_id(change: &PostgresChange) -> Option<&str> {
    [change.record(), change.old_record()]
        .into_iter()
        .flatten()
        .find_map(|row| row.get("id")?.as_str())
}

/// How long the server may take to report that the Postgres changes of a
/// new join are ready, as supabase-swift's integration tests wait.
const READY_WAIT: Duration = Duration::from_secs(10);

/// Waits for the server's report on `events` that the Postgres changes of
/// the channel are ready, for at most [`READY_WAIT`]. Panics with the events
/// that came instead.
async fn wait_until_ready(events: &mut ChannelEvents) {
    let mut seen = Vec::new();
    let ready = timeout(READY_WAIT, async {
        while let Some(event) = events.next().await {
            if event == RealtimeChannelEvent::PostgresChangesReady {
                return true;
            }
            seen.push(event);
        }
        false
    })
    .await;
    assert_eq!(ready, Ok(true), "{seen:?}");
}

/// The next change of `changes` of the row `id`, after the changes of
/// other rows.
async fn next_change_of(changes: &mut PostgresChanges, id: &str) -> PostgresChange {
    loop {
        let change = timeout(WAIT, changes.next()).await.unwrap().unwrap();
        if row_id(&change) == Some(id) {
            return change;
        }
    }
}

/// Inserts `row`, or updates the row of its id, as anon.
async fn upsert_row(row: serde_json::Value) {
    write_rows(
        reqwest::Method::POST,
        "",
        Some(row),
        Some("resolution=merge-duplicates"),
    )
    .await;
}

/// The value of the row of `change`, from its record.
fn row_value(change: &PostgresChange) -> Option<&str> {
    change.record()?.get("value")?.as_str()
}

/// The ids of Swift's `postgresChangesInFilterMatchesArrayLiteralUnsafeKeys`
/// that an array literal cannot hold bare, as one row each. They are the
/// same in every run, so a run tells its rows by their value.
const UNSAFE_IDS: [&str; 9] = [
    "", "NULL", "null", "a{b", "a}b", "a(b", "a)b", "a,b", "a\"b",
];

/// Every event on `public.rust_postgres_changes`.
fn every_row_change() -> PostgresChangesOptions {
    PostgresChangesOptions::new().table("rust_postgres_changes")
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn streams_the_insert_update_and_delete_of_a_row_in_order() {
    let client = client(ANON_KEY);
    let channel = client.channel("postgres-all");
    let mut changes = channel.postgres_changes(every_row_change());
    let mut events = channel.events();
    timeout(WAIT, channel.subscribe()).await.unwrap().unwrap();
    wait_until_ready(&mut events).await;
    let id = fresh_id("all");
    // Under row level security the server checks an insert or an update
    // against the row as it is when it reads the change, so a row deleted
    // by then hides them: each write waits for its change.
    insert_row(&id, "inserted").await;
    let inserted = next_change_of(&mut changes, &id).await;
    update_row(&id, "updated").await;
    let updated = next_change_of(&mut changes, &id).await;
    delete_row(&id).await;
    let received = [inserted, updated, next_change_of(&mut changes, &id).await];
    let now = SystemTime::now();
    let near_now = |change: &PostgresChange| {
        let gap = now
            .duration_since(change.commit_timestamp())
            .unwrap_or_else(|ahead| ahead.duration());
        gap < Duration::from_secs(60)
    };
    let columns = |change: &PostgresChange| {
        change
            .columns()
            .iter()
            .map(|column| (column.name().to_owned(), column.type_name().to_owned()))
            .collect::<Vec<_>>()
    };
    let table_columns = vec![
        ("id".to_owned(), "text".to_owned()),
        ("value".to_owned(), "text".to_owned()),
        ("at".to_owned(), "timestamptz".to_owned()),
    ];
    assert!(
        received
            .iter()
            .all(|change| near_now(change) && columns(change) == table_columns),
        "{received:?}"
    );
    let value = |change: &PostgresChange| {
        change
            .record()
            .and_then(|row| row.get("value")?.as_str().map(str::to_owned))
    };
    let deleted = &received[2];
    assert_eq!(
        (
            received
                .iter()
                .map(PostgresChange::kind)
                .collect::<Vec<_>>(),
            value(&received[0]),
            value(&received[1]),
            deleted.record().is_none_or(|row| row.as_json().is_empty()),
            deleted.old_record().and_then(|row| row.get("id")),
            received
                .iter()
                .all(|change| change.table() == "rust_postgres_changes"
                    && change.errors().is_empty()),
        ),
        (
            vec![
                &PostgresChangeKind::Insert,
                &PostgresChangeKind::Update,
                &PostgresChangeKind::Delete,
            ],
            Some("inserted".to_owned()),
            Some("updated".to_owned()),
            true,
            Some(&json!(id)),
            true,
        ),
        "{received:?}"
    );
    client.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn streams_only_the_rows_its_filter_matches() {
    let client = client(ANON_KEY);
    let channel = client.channel("postgres-filter");
    let wanted = fresh_id("wanted");
    let other = fresh_id("other");
    let mut filtered = channel.postgres_changes(
        every_row_change()
            .event(PostgresChangeEvent::Insert)
            .filter(format!("id=eq.{wanted}")),
    );
    let mut events = channel.events();
    timeout(WAIT, channel.subscribe()).await.unwrap().unwrap();
    wait_until_ready(&mut events).await;
    insert_row(&other, "not filtered").await;
    insert_row(&wanted, "filtered").await;
    let change = timeout(WAIT, filtered.next()).await.unwrap().unwrap();
    assert_eq!(
        (change.kind(), row_id(&change)),
        (&PostgresChangeKind::Insert, Some(wanted.as_str())),
        "{change:?}"
    );
    client.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn streams_only_the_rows_an_and_of_typed_conditions_matches() {
    let client = client(ANON_KEY);
    let channel = client.channel("postgres-typed-and");
    let wanted = fresh_id("and-wanted");
    let mut filtered =
        channel.postgres_changes(every_row_change().filter(RealtimePostgresFilter::and([
            RealtimePostgresFilter::eq("id", wanted.as_str()),
            RealtimePostgresFilter::not(RealtimePostgresFilter::eq("value", "skip, me")),
        ])));
    let mut every = channel.postgres_changes(every_row_change());
    let mut events = channel.events();
    timeout(WAIT, channel.subscribe()).await.unwrap().unwrap();
    wait_until_ready(&mut events).await;
    insert_row(&fresh_id("and-other"), "kept").await;
    // Each write waits for its change: the server reads an insert again by
    // its primary key, so the update must not overtake it.
    insert_row(&wanted, "skip, me").await;
    next_change_of(&mut every, &wanted).await;
    update_row(&wanted, "kept").await;
    let change = timeout(WAIT, filtered.next()).await.unwrap().unwrap();
    assert_eq!(
        (change.kind(), row_id(&change), row_value(&change)),
        (
            &PostgresChangeKind::Update,
            Some(wanted.as_str()),
            Some("kept")
        ),
        "{change:?}"
    );
    client.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn streams_the_rows_of_every_unsafe_element_of_a_typed_in_list() {
    let client = client(ANON_KEY);
    let channel = client.channel("postgres-typed-in");
    let plain = fresh_id("in-plain");
    let decoy = fresh_id("in-decoy");
    let run = fresh_id("in-run");
    let ids = UNSAFE_IDS
        .iter()
        .map(|id| (*id).to_owned())
        .chain([plain])
        .collect::<Vec<_>>();
    let mut filtered = channel
        .postgres_changes(every_row_change().filter(RealtimePostgresFilter::in_("id", ids.iter())));
    let mut events = channel.events();
    timeout(WAIT, channel.subscribe()).await.unwrap().unwrap();
    wait_until_ready(&mut events).await;
    upsert_row(json!({"id": decoy, "value": run})).await;
    for id in &ids {
        upsert_row(json!({"id": id, "value": run})).await;
    }
    let mut missing = ids.clone();
    let mut decoy_seen = false;
    while !missing.is_empty() {
        let Ok(Some(change)) = timeout(WAIT, filtered.next()).await else {
            break;
        };
        decoy_seen |= row_id(&change) == Some(decoy.as_str());
        if row_value(&change) == Some(run.as_str()) {
            missing.retain(|id| Some(id.as_str()) != row_id(&change));
        }
    }
    assert_eq!((missing, decoy_seen), (Vec::<String>::new(), false));
    client.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn streams_only_the_rows_a_typed_filter_on_a_time_matches() {
    let client = client(ANON_KEY);
    let channel = client.channel("postgres-typed-time");
    let later = fresh_id("time-later");
    let mut filtered = channel.postgres_changes(
        every_row_change()
            .event(PostgresChangeEvent::Insert)
            .filter(RealtimePostgresFilter::gt(
                "at",
                UNIX_EPOCH + Duration::from_secs(1_737_465_985),
            )),
    );
    let mut events = channel.events();
    timeout(WAIT, channel.subscribe()).await.unwrap().unwrap();
    wait_until_ready(&mut events).await;
    upsert_row(json!({"id": fresh_id("time-earlier"), "value": "earlier", "at": "2025-01-21T13:26:24.999Z"})).await;
    upsert_row(json!({"id": later, "value": "later", "at": "2025-01-21T13:26:25.001Z"})).await;
    let change = timeout(WAIT, filtered.next()).await.unwrap().unwrap();
    assert_eq!(
        (change.kind(), row_id(&change)),
        (&PostgresChangeKind::Insert, Some(later.as_str())),
        "{change:?}"
    );
    client.disconnect().await;
}

/// How long a subscribe that waits for its Postgres changes may take: the
/// server's wait of 15 seconds, and the client's own 10.
const WAITING_SUBSCRIBE: Duration = Duration::from_secs(25);

#[tokio::test]
#[ignore = "needs supabase start"]
async fn streams_an_insert_made_right_after_a_subscribe_that_waits_for_the_changes() {
    let client = client(ANON_KEY);
    let channel = client.channel_with(
        "postgres-live-wait",
        RealtimeChannelConfiguration::new().waits_for_postgres_changes(true),
    );
    let id = fresh_id("wait");
    let mut inserts = channel.postgres_changes(
        every_row_change()
            .event(PostgresChangeEvent::Insert)
            .filter(RealtimePostgresFilter::eq("id", id.as_str())),
    );
    let subscribed = timeout(WAITING_SUBSCRIBE, channel.subscribe()).await;
    assert!(matches!(subscribed, Ok(Ok(()))), "{subscribed:?}");
    insert_row(&id, "waited").await;
    let change = timeout(WAIT, inserts.next()).await;
    let row = change
        .as_ref()
        .ok()
        .and_then(Option::as_ref)
        .and_then(row_id);
    assert_eq!(row, Some(id.as_str()), "{change:?}");
    client.disconnect().await;
}

/// The reason of the server's report on `events` that it could not set up
/// the Postgres changes of the channel, within [`READY_WAIT`]. Panics with
/// the events that came instead.
async fn refusal(events: &mut ChannelEvents) -> String {
    let mut seen = Vec::new();
    let refused = timeout(READY_WAIT, async {
        while let Some(event) = events.next().await {
            if let RealtimeChannelEvent::PostgresChangesFailed(reason) = event {
                return Some(reason);
            }
            seen.push(event);
        }
        None
    })
    .await;
    match refused {
        Ok(Some(reason)) => reason,
        _ => panic!("no refusal came: {refused:?} after {seen:?}"),
    }
}

/// The inserts on `public.no_such_table`, a table the stack does not have.
fn missing_table_inserts() -> PostgresChangesOptions {
    PostgresChangesOptions::new()
        .event(PostgresChangeEvent::Insert)
        .table("no_such_table")
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn reports_a_binding_on_a_missing_table_the_server_refuses_and_stays_subscribed() {
    let client = client(ANON_KEY);
    let channel = client.channel("postgres-refused-binding");
    let _missing = channel.postgres_changes(missing_table_inserts());
    let mut events = channel.events();
    timeout(WAIT, channel.subscribe()).await.unwrap().unwrap();
    let reason = refusal(&mut events).await;
    assert_eq!(
        (reason.contains("no_such_table"), channel.status()),
        (true, RealtimeChannelStatus::Subscribed),
        "{reason}"
    );
    client.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn fails_a_subscribe_that_waits_for_a_binding_on_a_missing_table() {
    let client = client(ANON_KEY);
    let channel = client.channel_with(
        "postgres-refused-binding-wait",
        RealtimeChannelConfiguration::new()
            .waits_for_postgres_changes(true)
            .postgres_changes_timeout(Duration::from_secs(2)),
    );
    let _missing = channel.postgres_changes(missing_table_inserts());
    let subscribed = timeout(WAITING_SUBSCRIBE, channel.subscribe()).await;
    let Ok(Err(error)) = subscribed else {
        panic!("the subscribe did not fail: {subscribed:?}");
    };
    assert_eq!(
        (
            error.message().contains("no_such_table"),
            matches!(channel.status(), RealtimeChannelStatus::Failed(_))
        ),
        (true, true),
        "{error:?} {:?}",
        channel.status()
    );
    client.disconnect().await;
}

/// The filters of supabase-swift's `RefusedFilter` that the server refuses,
/// on `rust_postgres_changes`, each with the part of the reason that names
/// what it refuses.
const REFUSED_FILTERS: [(&str, &str); 6] = [
    ("id=like(all).{a%}", "like(all)"),
    (r#"value->>"k"=eq.x"#, "invalid column for filter value->>"),
    (
        "id=not.not.eq.a",
        r#"Error parsing `filter` params: ["not", "eq.a"]"#,
    ),
    ("id=eq", r#"Error parsing `filter` params: ["eq"]"#),
    (
        "id=eq.a,undefined",
        r#"Error parsing `filter` params: ["undefined"]"#,
    ),
    ("id=eq.a,", "filter must not contain empty segments"),
];

#[tokio::test]
#[ignore = "needs supabase start"]
async fn reports_each_filter_the_server_refuses_and_stays_subscribed() {
    let client = client(ANON_KEY);
    let mut outcomes = Vec::new();
    for (index, (filter, part)) in REFUSED_FILTERS.into_iter().enumerate() {
        let channel = client.channel(format!("postgres-refused-filter-{index}"));
        let _refused = channel.postgres_changes(
            every_row_change()
                .event(PostgresChangeEvent::Insert)
                .filter(filter),
        );
        let mut events = channel.events();
        timeout(WAIT, channel.subscribe()).await.unwrap().unwrap();
        let reason = refusal(&mut events).await;
        outcomes.push((
            filter,
            reason.contains(part) && channel.status() == RealtimeChannelStatus::Subscribed,
            reason,
        ));
        timeout(WAIT, client.remove_channel(&channel))
            .await
            .unwrap();
    }
    assert!(
        outcomes.iter().all(|(_, refused, _)| *refused),
        "{outcomes:#?}"
    );
    client.disconnect().await;
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn fails_a_subscribed_channel_the_server_shuts_down_for_a_refused_token() {
    let client = client(ANON_KEY);
    let channel = client.channel("token-refused-while-joined");
    timeout(WAIT, channel.subscribe()).await.unwrap().unwrap();
    let mut statuses = channel.status_changes();
    let mut seen = Vec::new();
    let failed = timeout(READY_WAIT, async {
        // The stream starts with the current status.
        seen.extend(statuses.next().await);
        client.set_auth(Some("not-a-jwt".to_owned())).await;
        while let Some(status) = statuses.next().await {
            if let RealtimeChannelStatus::Failed(error) = status {
                return Some(error);
            }
            seen.push(status);
        }
        None
    })
    .await;
    let kind = failed
        .as_ref()
        .ok()
        .and_then(Option::as_ref)
        .map(|error| error.kind());
    // The stream ends once the client drops the channel.
    let ended = timeout(WAIT, statuses.next()).await;
    assert_eq!(
        (kind, ended, channel.status()),
        (
            Some(ErrorKind::ChannelClosed),
            Ok(None),
            RealtimeChannelStatus::Unsubscribed
        ),
        "{:?}",
        (failed, seen)
    );
    client.disconnect().await;
}

/// The socket of a raw Phoenix client, which tracks its presence without this
/// crate.
type RawSocket =
    tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

/// Sends the frame `frame` on `socket`.
async fn send_raw(socket: &mut RawSocket, frame: serde_json::Value) {
    use futures_util::SinkExt;
    use tokio_tungstenite::tungstenite::Message;

    timeout(WAIT, socket.send(Message::text(frame.to_string())))
        .await
        .unwrap()
        .unwrap();
}

/// Reads the frames of `socket` until the reply to the push `ref_`, and
/// panics with the frames read when none comes within [`WAIT`].
async fn raw_reply(socket: &mut RawSocket, ref_: &str) -> serde_json::Value {
    use futures_util::StreamExt;
    use tokio_tungstenite::tungstenite::Message;

    let mut seen = Vec::new();
    let reply = timeout(WAIT, async {
        while let Some(Ok(message)) = socket.next().await {
            let Message::Text(text) = message else {
                continue;
            };
            let frame: serde_json::Value = serde_json::from_str(&text).unwrap();
            if frame[1] == ref_ && frame[3] == "phx_reply" {
                return Some(frame);
            }
            seen.push(frame);
        }
        None
    })
    .await;
    match reply {
        Ok(Some(frame)) => frame,
        _ => panic!("{:?}", (reply, seen)),
    }
}

/// A raw Phoenix client that joins `topic` with the presence key `raw` and
/// tracks the payload `{"name": "raw"}`, as supabase-swift's `track` push.
async fn raw_tracker(topic: &str) -> RawSocket {
    let url = format!(
        "{}/websocket?apikey={ANON_KEY}&vsn=2.0.0",
        realtime_url().replacen("http", "ws", 1)
    );
    let (mut socket, _) = timeout(WAIT, tokio_tungstenite::connect_async(url))
        .await
        .unwrap()
        .unwrap();
    let wire_topic = format!("realtime:{topic}");
    send_raw(
        &mut socket,
        json!(["1", "1", wire_topic, "phx_join", {
            "config": {
                "broadcast": {"ack": false, "self": false},
                "presence": {"key": "raw", "enabled": true},
                "postgres_changes": [],
                "private": false,
            },
            "access_token": ANON_KEY,
        }]),
    )
    .await;
    let joined = raw_reply(&mut socket, "1").await;
    assert_eq!(joined[4]["status"], "ok", "{joined}");
    send_raw(
        &mut socket,
        json!(["1", "2", wire_topic, "presence", {
            "type": "presence",
            "event": "track",
            "payload": {"name": "raw"},
        }]),
    )
    .await;
    let tracked = raw_reply(&mut socket, "2").await;
    assert_eq!(tracked[4]["status"], "ok", "{tracked}");
    socket
}

/// Reads the presence changes of `changes` until one that `is_done`
/// accepts, and panics with the changes read when none comes within
/// [`WAIT`].
async fn presence_change_where<F>(changes: &mut PresenceChanges, is_done: F) -> PresenceChange
where
    F: Fn(&PresenceChange) -> bool,
{
    let mut seen = Vec::new();
    let found = timeout(WAIT, async {
        while let Some(change) = changes.next().await {
            if is_done(&change) {
                return Some(change);
            }
            seen.push(change);
        }
        None
    })
    .await;
    match found {
        Ok(Some(change)) => change,
        _ => panic!("{:?}", (found, seen)),
    }
}

#[tokio::test]
#[ignore = "needs supabase start"]
async fn sees_a_raw_client_join_with_its_payload_and_leave_when_its_socket_closes() {
    let client = client(ANON_KEY);
    let topic = fresh_id("presence");
    let channel = client.channel_with(
        &topic,
        RealtimeChannelConfiguration::new().presence_key("rust"),
    );
    let mut changes = channel.presence_changes();
    timeout(WAIT, channel.subscribe()).await.unwrap().unwrap();

    let mut raw = raw_tracker(&topic).await;
    let joined =
        presence_change_where(&mut changes, |change| change.joins().contains_key("raw")).await;
    let payloads: Vec<_> = joined.joins()["raw"]
        .iter()
        .map(|entry| entry.payload().clone())
        .collect();
    assert_eq!(
        payloads,
        [json!({"name": "raw"}).as_object().unwrap().clone()],
        "{joined:?}"
    );
    let state = channel.presence_state();
    assert_eq!(
        state.entries().keys().collect::<Vec<_>>(),
        ["raw"],
        "{state:?}"
    );

    timeout(WAIT, raw.close(None)).await.unwrap().unwrap();
    let left =
        presence_change_where(&mut changes, |change| change.leaves().contains_key("raw")).await;
    let state = channel.presence_state();
    assert_eq!(
        (left.leaves()["raw"].len(), state.entries().is_empty()),
        (1, true),
        "{:?}",
        (left, state)
    );
    client.disconnect().await;
}
