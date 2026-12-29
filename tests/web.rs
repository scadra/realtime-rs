//! Connect, disconnect, heartbeats, subscribe, unsubscribe, channel removal,
//! the access token, broadcasts, private channels, and stored broadcasts and
//! their replay through the public API on wasm32, over the default
//! transport, against the local stack of `supabase start`. They run in Node
//! and in a headless browser.
//!
//! The tests are ignored by default. To run them, start the stack as
//! `tests/live.rs` says, then:
//!
//! ```sh
//! cargo test --target wasm32-unknown-unknown --test web -- --include-ignored
//! WASM_BINDGEN_USE_BROWSER=1 cargo test --target wasm32-unknown-unknown --test web -- --include-ignored
//! ```

// These tests open sockets through a JavaScript host, which only wasm32 has.
#![cfg(target_arch = "wasm32")]

use std::{
    future::Future,
    pin::pin,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use futures_util::future::{Either, select};
use gloo_timers::future::TimeoutFuture;
use serde_json::json;
use supabase_realtime::{
    BroadcastOptions, BroadcastPayload, BroadcastReplay, ErrorKind, HeartbeatEvent,
    RealtimeChannelConfiguration, RealtimeChannelStatus, RealtimeClient, RealtimeClientStatus,
    RealtimeServerLogLevel, StatusChanges,
};
use wasm_bindgen_test::wasm_bindgen_test as test;

/// How long a test waits for something that is due at once, in
/// milliseconds. The runner sets no limit in Node.
const WAIT_MILLIS: u32 = 5_000;

/// The output of `future`. Panics when it takes longer than
/// [`WAIT_MILLIS`].
async fn within_wait<T>(future: impl Future<Output = T>) -> T {
    match select(pin!(future), TimeoutFuture::new(WAIT_MILLIS)).await {
        Either::Left((output, _)) => output,
        Either::Right(_) => panic!("nothing came within {WAIT_MILLIS} ms"),
    }
}

/// The anon key of every `supabase start` stack, a public demo key.
const ANON_KEY: &str = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZS1kZW1vIiwicm9sZSI6ImFub24iLCJleHAiOjE5ODM4MTI5OTZ9.CRXP1A7WOeoJeXxjNni43kdQwgnWNReilDMblYTn_I0";

/// A token of the `authenticated` role, signed with the demo JWT secret of
/// every `supabase start` stack, which the policies of
/// `tests/supabase/migrations` let read and write `rust-private:` topics.
const AUTHENTICATED_TOKEN: &str = "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZS1kZW1vIiwicm9sZSI6ImF1dGhlbnRpY2F0ZWQiLCJleHAiOjE5ODM4MTI5OTZ9.ngx5ly2-mJLWvnIJcN0TidZYlRiVjae76Jt30y4MhJA";

/// The Realtime URL of the stack: `SUPABASE_URL` at build time when set,
/// else the CLI's default API port. The JavaScript host has no environment
/// to read.
fn realtime_url() -> String {
    let api = option_env!("SUPABASE_URL").unwrap_or("http://127.0.0.1:54321");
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
        seen.push(within_wait(changes.next()).await.unwrap());
    }
    seen
}

#[test]
#[ignore = "needs supabase start"]
async fn streams_each_status_of_a_connection() {
    let client = client(ANON_KEY);
    let mut changes = client.status_changes();
    within_wait(client.connect()).await.unwrap();
    within_wait(client.disconnect()).await;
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

#[test]
#[ignore = "needs supabase start"]
async fn gets_a_heartbeat_acknowledged_by_the_server() {
    let client = RealtimeClient::builder(realtime_url(), ANON_KEY)
        .heartbeat_interval(Duration::from_millis(200))
        .build()
        .unwrap();
    let mut heartbeats = client.heartbeats();
    within_wait(client.connect()).await.unwrap();
    let seen = [
        within_wait(heartbeats.next()).await.unwrap(),
        within_wait(heartbeats.next()).await.unwrap(),
    ];
    assert_eq!(seen[0], HeartbeatEvent::Sent);
    assert!(
        matches!(seen[1], HeartbeatEvent::Acknowledged { .. }),
        "{seen:?}"
    );
    within_wait(client.disconnect()).await;
}

#[test]
#[ignore = "needs supabase start"]
async fn fails_a_connect_with_an_unknown_key_as_a_lost_connection() {
    let client = client("not-a-key");
    let error = within_wait(client.connect()).await.unwrap_err();
    assert_eq!(
        (error.kind(), error.message()),
        (ErrorKind::Transport, "websocket connection failed")
    );
}

#[test]
#[ignore = "needs supabase start"]
async fn subscribes_to_a_public_channel() {
    let client = client(ANON_KEY);
    let channel = client.channel("room:lobby");
    within_wait(channel.subscribe()).await.unwrap();
    assert_eq!(channel.status(), RealtimeChannelStatus::Subscribed);
    within_wait(client.disconnect()).await;
}

#[test]
#[ignore = "needs supabase start"]
async fn subscribes_two_channels_on_one_socket() {
    let client = client(ANON_KEY);
    let (first, second) = (client.channel("room:one"), client.channel("room:two"));
    let (first_joined, second_joined) = futures_util::future::join(
        within_wait(first.subscribe()),
        within_wait(second.subscribe()),
    )
    .await;
    first_joined.unwrap();
    second_joined.unwrap();
    assert_eq!(
        (first.status(), second.status()),
        (
            RealtimeChannelStatus::Subscribed,
            RealtimeChannelStatus::Subscribed
        )
    );
    within_wait(client.disconnect()).await;
}

#[test]
#[ignore = "needs supabase start"]
async fn unsubscribes_once_the_server_closes_the_channel() {
    let client = client(ANON_KEY);
    let channel = client.channel("room:lobby");
    within_wait(channel.subscribe()).await.unwrap();
    within_wait(channel.unsubscribe()).await;
    assert_eq!(channel.status(), RealtimeChannelStatus::Unsubscribed);
    within_wait(client.disconnect()).await;
}

#[test]
#[ignore = "needs supabase start"]
async fn removes_a_subscribed_channel() {
    let client = client(ANON_KEY);
    let channel = client.channel("room:lobby");
    within_wait(channel.subscribe()).await.unwrap();
    within_wait(client.remove_channel(&channel)).await;
    assert_eq!(
        (client.channels().len(), channel.status()),
        (0, RealtimeChannelStatus::Unsubscribed)
    );
    within_wait(client.disconnect()).await;
}

#[test]
#[ignore = "needs supabase start"]
async fn subscribes_with_the_access_token_set() {
    let client = client(ANON_KEY);
    client.set_auth(Some(ANON_KEY.to_owned())).await;
    let channel = client.channel("room:lobby");
    within_wait(channel.subscribe()).await.unwrap();
    assert_eq!(channel.status(), RealtimeChannelStatus::Subscribed);
    within_wait(client.disconnect()).await;
}

#[test]
#[ignore = "needs supabase start"]
async fn joins_with_the_token_of_the_access_token_callback() {
    let client = RealtimeClient::builder(realtime_url(), ANON_KEY)
        .access_token(|| async { Ok::<_, std::convert::Infallible>(Some("not-a-jwt".to_owned())) })
        .build()
        .unwrap();
    let channel = client.channel("room:lobby");
    // The server refuses the callback's token, so the join carried it. It
    // waits 5 seconds before it refuses a token.
    let subscribe = channel.subscribe();
    let error = match select(pin!(subscribe), TimeoutFuture::new(10_000)).await {
        Either::Left((result, _)) => result.unwrap_err(),
        Either::Right(_) => panic!("nothing came within 10000 ms"),
    };
    assert_eq!(
        (error.kind(), error.code()),
        (ErrorKind::Unauthorized, Some("MalformedJWT"))
    );
    within_wait(client.disconnect()).await;
}

#[test]
#[ignore = "needs supabase start"]
async fn subscribes_with_a_server_log_level() {
    let client = RealtimeClient::builder(realtime_url(), ANON_KEY)
        .server_log_level(RealtimeServerLogLevel::ERROR)
        .build()
        .unwrap();
    let channel = client.channel("room:lobby");
    within_wait(channel.subscribe()).await.unwrap();
    assert_eq!(channel.status(), RealtimeChannelStatus::Subscribed);
    within_wait(client.disconnect()).await;
}

#[test]
#[ignore = "needs supabase start"]
async fn delivers_a_broadcast_to_another_client() {
    let (sender, receiver) = (client(ANON_KEY), client(ANON_KEY));
    let topic = "room:web-broadcast";
    let (sending, receiving) = (sender.channel(topic), receiver.channel(topic));
    let mut messages = receiving.broadcasts("*");
    let (sent_join, received_join) = futures_util::future::join(
        within_wait(sending.subscribe()),
        within_wait(receiving.subscribe()),
    )
    .await;
    sent_join.unwrap();
    received_join.unwrap();
    within_wait(sending.broadcast("cursor", &json!({"x": 1})))
        .await
        .unwrap();
    let message = within_wait(messages.next()).await.unwrap();
    assert_eq!(
        (message.event(), message.payload()),
        ("cursor", &BroadcastPayload::Json(json!({"x": 1})))
    );
    within_wait(sender.disconnect()).await;
    within_wait(receiver.disconnect()).await;
}

#[test]
#[ignore = "needs supabase start"]
async fn delivers_its_own_broadcast_to_a_client_that_asks_for_it() {
    let client = client(ANON_KEY);
    let channel = client.channel_with(
        "room:web-broadcast-self",
        RealtimeChannelConfiguration::new().receives_own_broadcasts(true),
    );
    let mut messages = channel.broadcasts("cursor");
    within_wait(channel.subscribe()).await.unwrap();
    within_wait(channel.broadcast("cursor", &json!({"x": 1})))
        .await
        .unwrap();
    let message = within_wait(messages.next()).await.unwrap();
    assert_eq!(message.payload(), &BroadcastPayload::Json(json!({"x": 1})));
    within_wait(client.disconnect()).await;
}

#[test]
#[ignore = "needs supabase start"]
async fn returns_from_an_acknowledged_broadcast_that_reaches_another_client() {
    let (sender, receiver) = (client(ANON_KEY), client(ANON_KEY));
    let topic = "room:web-broadcast-ack";
    let sending = sender.channel_with(
        topic,
        RealtimeChannelConfiguration::new().acknowledges_broadcasts(true),
    );
    let receiving = receiver.channel(topic);
    let mut messages = receiving.broadcasts("*");
    let (sent_join, received_join) = futures_util::future::join(
        within_wait(sending.subscribe()),
        within_wait(receiving.subscribe()),
    )
    .await;
    sent_join.unwrap();
    received_join.unwrap();
    within_wait(sending.broadcast("cursor", &json!({"x": 1})))
        .await
        .unwrap();
    let message = within_wait(messages.next()).await.unwrap();
    assert_eq!(message.payload(), &BroadcastPayload::Json(json!({"x": 1})));
    within_wait(sender.disconnect()).await;
    within_wait(receiver.disconnect()).await;
}

#[test]
#[ignore = "needs supabase start"]
async fn delivers_a_broadcast_sent_over_http_without_a_socket() {
    let (sender, receiver) = (client(ANON_KEY), client(ANON_KEY));
    let topic = "room:web-broadcast-http";
    let receiving = receiver.channel(topic);
    let mut messages = receiving.broadcasts("cursor");
    within_wait(receiving.subscribe()).await.unwrap();
    within_wait(sender.channel(topic).http_send("cursor", &json!({"x": 1})))
        .await
        .unwrap();
    let message = within_wait(messages.next()).await.unwrap();
    assert_eq!(
        (message.payload(), sender.status()),
        (
            &BroadcastPayload::Json(json!({"x": 1})),
            RealtimeClientStatus::Disconnected(None)
        )
    );
    within_wait(receiver.disconnect()).await;
}

#[test]
#[ignore = "needs supabase start"]
async fn fails_at_once_to_subscribe_to_a_private_channel_no_policy_lets_it_read() {
    let client = client(ANON_KEY);
    let channel = client.channel_with(
        "rust-web-private-denied",
        RealtimeChannelConfiguration::new().private(true),
    );
    // The server waits 5 seconds before it refuses a join; a bound under the
    // 10 second join timeout shows that the refusal, not the timeout, ends it.
    let subscribe = channel.subscribe();
    let error = match select(pin!(subscribe), TimeoutFuture::new(9_000)).await {
        Either::Left((subscribed, _)) => subscribed.unwrap_err(),
        Either::Right(_) => panic!("the server did not refuse the join within 9 s"),
    };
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
    within_wait(client.disconnect()).await;
}

/// A client of the stack signed in as the `authenticated` role, and its
/// private channel on `topic`, subscribed.
async fn private_subscriber(topic: &str) -> (RealtimeClient, supabase_realtime::RealtimeChannel) {
    authenticated_subscriber(topic, RealtimeChannelConfiguration::new().private(true)).await
}

#[test]
#[ignore = "needs supabase start"]
async fn delivers_a_broadcast_on_a_private_channel_a_policy_lets_it_use() {
    let topic = "rust-private:web-broadcast";
    let (receiver, receiving) = private_subscriber(topic).await;
    let mut messages = receiving.broadcasts("cursor");
    let (sender, sending) = private_subscriber(topic).await;
    within_wait(sending.broadcast("cursor", &json!({"x": 1})))
        .await
        .unwrap();
    let message = within_wait(messages.next()).await.unwrap();
    assert_eq!(message.payload(), &BroadcastPayload::Json(json!({"x": 1})));
    within_wait(sender.disconnect()).await;
    within_wait(receiver.disconnect()).await;
}

#[test]
#[ignore = "needs supabase start"]
async fn delivers_a_broadcast_sent_over_http_on_a_private_channel() {
    let topic = "rust-private:web-broadcast-http";
    let (receiver, receiving) = private_subscriber(topic).await;
    let mut messages = receiving.broadcasts("cursor");
    let sender = client(ANON_KEY);
    within_wait(sender.set_auth(Some(AUTHENTICATED_TOKEN.to_owned()))).await;
    let sending = sender.channel_with(topic, RealtimeChannelConfiguration::new().private(true));
    within_wait(sending.http_send("cursor", &json!({"x": 1})))
        .await
        .unwrap();
    let message = within_wait(messages.next()).await.unwrap();
    assert_eq!(message.payload(), &BroadcastPayload::Json(json!({"x": 1})));
    within_wait(receiver.disconnect()).await;
}

/// A client of the stack signed in as the `authenticated` role, and its
/// channel on `topic` with `configuration`, subscribed.
async fn authenticated_subscriber(
    topic: &str,
    configuration: RealtimeChannelConfiguration,
) -> (RealtimeClient, supabase_realtime::RealtimeChannel) {
    let client = client(ANON_KEY);
    within_wait(client.set_auth(Some(AUTHENTICATED_TOKEN.to_owned()))).await;
    let channel = client.channel_with(topic, configuration);
    within_wait(channel.subscribe()).await.unwrap();
    (client, channel)
}

/// The time of the JavaScript host, `ago` in the past: on wasm32
/// `SystemTime::now()` panics.
fn host_time_ago(ago: Duration) -> SystemTime {
    let now = Duration::from_millis(js_sys::Date::now() as u64);
    UNIX_EPOCH + now.saturating_sub(ago)
}

/// A topic of its own under `rust-private:`, so that no other run's stored
/// messages replay into it.
fn fresh_private_topic(name: &str) -> String {
    format!("rust-private:web-{name}-{}", js_sys::Date::now() as u64)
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
    within_wait(sending.broadcast_with("note", payload, BroadcastOptions::new().persist()))
        .await
        .unwrap();
    within_wait(sender.disconnect()).await;
}

#[test]
#[ignore = "needs supabase start"]
async fn replays_a_stored_broadcast_to_a_channel_that_joins_later() {
    let topic = fresh_private_topic("replay");
    let since = host_time_ago(Duration::from_secs(5));
    store(&topic, &json!({"text": "stored"})).await;
    let client = client(ANON_KEY);
    within_wait(client.set_auth(Some(AUTHENTICATED_TOKEN.to_owned()))).await;
    let channel = client.channel_with(
        &topic,
        RealtimeChannelConfiguration::new()
            .private(true)
            .replay(BroadcastReplay::since(since).limit(10)),
    );
    let mut notes = channel.broadcasts("note");
    within_wait(channel.subscribe()).await.unwrap();
    let note = within_wait(notes.next()).await.unwrap();
    assert_eq!(
        (note.payload(), note.is_replayed()),
        (&BroadcastPayload::Json(json!({"text": "stored"})), true)
    );
    within_wait(client.disconnect()).await;
}

#[test]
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
    let next = notes.next();
    let replayed = match select(pin!(next), TimeoutFuture::new(1_000)).await {
        Either::Left((message, _)) => message,
        Either::Right(_) => None,
    };
    assert!(replayed.is_none(), "{replayed:?}");
    within_wait(receiver.disconnect()).await;
}
