//! Connect, disconnect, heartbeats, subscribe, unsubscribe, channel removal,
//! the access token, broadcasts, private channels, stored broadcasts and
//! their replay, and Postgres changes through the public API on wasm32, over
//! the default transport, against the local stack of `supabase start`. They
//! run in Node and in a headless browser.
//!
//! The tests are ignored by default. To run them, start the stack as
//! `tests/live.rs` says, then:
//!
//! ```sh
//! cargo test --target wasm32-unknown-unknown --test web -- --include-ignored
//! WASM_BINDGEN_USE_BROWSER=1 WASM_BINDGEN_TEST_TIMEOUT=120 cargo test --target wasm32-unknown-unknown --test web -- --include-ignored
//! ```
//!
//! In a browser, the runner stops the whole suite after 20 seconds by
//! default, which these tests outlast, so the second command sets
//! `WASM_BINDGEN_TEST_TIMEOUT` to 120 seconds, as CI does.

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
    BroadcastOptions, BroadcastPayload, BroadcastReplay, ChannelEvents, ErrorKind, HeartbeatEvent,
    PostgresChange, PostgresChangeEvent, PostgresChangeKind, PostgresChanges,
    PostgresChangesOptions, RealtimeChannelConfiguration, RealtimeChannelEvent,
    RealtimeChannelStatus, RealtimeClient, RealtimeClientStatus, RealtimePostgresFilter,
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

/// The API URL of the stack: `SUPABASE_URL` at build time when set, else
/// the CLI's default API port. The JavaScript host has no environment to
/// read.
fn api_url() -> String {
    let api = option_env!("SUPABASE_URL").unwrap_or("http://127.0.0.1:54321");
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

/// An id of its own for a row of `rust_postgres_changes`, so that no other
/// run's changes match it, in Node or in the browser.
fn fresh_row_id(name: &str) -> String {
    let random = (js_sys::Math::random() * 1e9) as u64;
    format!("rust-web-{name}-{}-{random}", js_sys::Date::now() as u64)
}

/// Sends `body` with `method` to `rust_postgres_changes` through PostgREST,
/// with the query `query` and the `Prefer` header `prefer`, as anon, and
/// checks that PostgREST accepted it. reqwest sends it through the `fetch`
/// of the JavaScript host.
async fn write_rows(
    method: reqwest::Method,
    query: &str,
    body: Option<serde_json::Value>,
    prefer: Option<&str>,
) {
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
    let response = within_wait(request.send()).await.unwrap();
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
/// new join are ready, in milliseconds, as supabase-swift's integration
/// tests wait.
const READY_WAIT_MILLIS: u32 = 10_000;

/// Waits for the server's report on `events` that the Postgres changes of
/// the channel are ready, for at most [`READY_WAIT_MILLIS`]. Panics with the
/// events that came instead.
async fn wait_until_ready(events: &mut ChannelEvents) {
    let mut seen = Vec::new();
    let ready = async {
        while let Some(event) = events.next().await {
            if event == RealtimeChannelEvent::PostgresChangesReady {
                return true;
            }
            seen.push(event);
        }
        false
    };
    let ready = match select(pin!(ready), TimeoutFuture::new(READY_WAIT_MILLIS)).await {
        Either::Left((ready, _)) => ready,
        Either::Right(_) => false,
    };
    assert!(ready, "{seen:?}");
}

/// The next change of `changes` of the row `id`, after the changes of
/// other rows.
async fn next_change_of(changes: &mut PostgresChanges, id: &str) -> PostgresChange {
    loop {
        let change = within_wait(changes.next()).await.unwrap();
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

#[test]
#[ignore = "needs supabase start"]
async fn streams_the_insert_update_and_delete_of_a_row_in_order() {
    let client = client(ANON_KEY);
    let channel = client.channel("postgres-all");
    let mut changes = channel.postgres_changes(every_row_change());
    let mut events = channel.events();
    within_wait(channel.subscribe()).await.unwrap();
    wait_until_ready(&mut events).await;
    let id = fresh_row_id("all");
    // Under row level security the server checks an insert or an update
    // against the row as it is when it reads the change, so a row deleted
    // by then hides them: each write waits for its change.
    insert_row(&id, "inserted").await;
    let inserted = next_change_of(&mut changes, &id).await;
    update_row(&id, "updated").await;
    let updated = next_change_of(&mut changes, &id).await;
    delete_row(&id).await;
    let received = [inserted, updated, next_change_of(&mut changes, &id).await];
    let now = host_time_ago(Duration::ZERO);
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
    within_wait(client.disconnect()).await;
}

#[test]
#[ignore = "needs supabase start"]
async fn streams_only_the_rows_its_filter_matches() {
    let client = client(ANON_KEY);
    let channel = client.channel("postgres-filter");
    let wanted = fresh_row_id("wanted");
    let other = fresh_row_id("other");
    let mut filtered = channel.postgres_changes(
        every_row_change()
            .event(PostgresChangeEvent::Insert)
            .filter(format!("id=eq.{wanted}")),
    );
    let mut events = channel.events();
    within_wait(channel.subscribe()).await.unwrap();
    wait_until_ready(&mut events).await;
    insert_row(&other, "not filtered").await;
    insert_row(&wanted, "filtered").await;
    let change = within_wait(filtered.next()).await.unwrap();
    assert_eq!(
        (change.kind(), row_id(&change)),
        (&PostgresChangeKind::Insert, Some(wanted.as_str())),
        "{change:?}"
    );
    within_wait(client.disconnect()).await;
}

#[test]
#[ignore = "needs supabase start"]
async fn streams_only_the_rows_an_and_of_typed_conditions_matches() {
    let client = client(ANON_KEY);
    let channel = client.channel("postgres-typed-and");
    let wanted = fresh_row_id("and-wanted");
    let mut filtered =
        channel.postgres_changes(every_row_change().filter(RealtimePostgresFilter::and([
            RealtimePostgresFilter::eq("id", wanted.as_str()),
            RealtimePostgresFilter::not(RealtimePostgresFilter::eq("value", "skip, me")),
        ])));
    let mut every = channel.postgres_changes(every_row_change());
    let mut events = channel.events();
    within_wait(channel.subscribe()).await.unwrap();
    wait_until_ready(&mut events).await;
    insert_row(&fresh_row_id("and-other"), "kept").await;
    // Each write waits for its change: the server reads an insert again by
    // its primary key, so the update must not overtake it.
    insert_row(&wanted, "skip, me").await;
    next_change_of(&mut every, &wanted).await;
    update_row(&wanted, "kept").await;
    let change = within_wait(filtered.next()).await.unwrap();
    assert_eq!(
        (change.kind(), row_id(&change), row_value(&change)),
        (
            &PostgresChangeKind::Update,
            Some(wanted.as_str()),
            Some("kept")
        ),
        "{change:?}"
    );
    within_wait(client.disconnect()).await;
}

#[test]
#[ignore = "needs supabase start"]
async fn streams_the_rows_of_every_unsafe_element_of_a_typed_in_list() {
    let client = client(ANON_KEY);
    let channel = client.channel("postgres-typed-in");
    let plain = fresh_row_id("in-plain");
    let decoy = fresh_row_id("in-decoy");
    let run = fresh_row_id("in-run");
    let ids = UNSAFE_IDS
        .iter()
        .map(|id| (*id).to_owned())
        .chain([plain])
        .collect::<Vec<_>>();
    let mut filtered = channel
        .postgres_changes(every_row_change().filter(RealtimePostgresFilter::in_("id", ids.iter())));
    let mut events = channel.events();
    within_wait(channel.subscribe()).await.unwrap();
    wait_until_ready(&mut events).await;
    upsert_row(json!({"id": decoy, "value": run})).await;
    for id in &ids {
        upsert_row(json!({"id": id, "value": run})).await;
    }
    let mut missing = ids.clone();
    let mut decoy_seen = false;
    while !missing.is_empty() {
        let Either::Left((Some(change), _)) =
            select(pin!(filtered.next()), TimeoutFuture::new(WAIT_MILLIS)).await
        else {
            break;
        };
        decoy_seen |= row_id(&change) == Some(decoy.as_str());
        if row_value(&change) == Some(run.as_str()) {
            missing.retain(|id| Some(id.as_str()) != row_id(&change));
        }
    }
    assert_eq!((missing, decoy_seen), (Vec::<String>::new(), false));
    within_wait(client.disconnect()).await;
}

#[test]
#[ignore = "needs supabase start"]
async fn streams_only_the_rows_a_typed_filter_on_a_time_matches() {
    let client = client(ANON_KEY);
    let channel = client.channel("postgres-typed-time");
    let later = fresh_row_id("time-later");
    let mut filtered = channel.postgres_changes(
        every_row_change()
            .event(PostgresChangeEvent::Insert)
            .filter(RealtimePostgresFilter::gt(
                "at",
                UNIX_EPOCH + Duration::from_secs(1_737_465_985),
            )),
    );
    let mut events = channel.events();
    within_wait(channel.subscribe()).await.unwrap();
    wait_until_ready(&mut events).await;
    upsert_row(json!({"id": fresh_row_id("time-earlier"), "value": "earlier", "at": "2025-01-21T13:26:24.999Z"})).await;
    upsert_row(json!({"id": later, "value": "later", "at": "2025-01-21T13:26:25.001Z"})).await;
    let change = within_wait(filtered.next()).await.unwrap();
    assert_eq!(
        (change.kind(), row_id(&change)),
        (&PostgresChangeKind::Insert, Some(later.as_str())),
        "{change:?}"
    );
    within_wait(client.disconnect()).await;
}

/// How long a subscribe that waits for its Postgres changes may take, in
/// milliseconds: the server's wait of 15 seconds, and the client's own 10.
const WAITING_SUBSCRIBE_MILLIS: u32 = 25_000;

#[test]
#[ignore = "needs supabase start"]
async fn streams_an_insert_made_right_after_a_subscribe_that_waits_for_the_changes() {
    let client = client(ANON_KEY);
    let channel = client.channel_with(
        "postgres-live-wait",
        RealtimeChannelConfiguration::new().waits_for_postgres_changes(true),
    );
    let id = fresh_row_id("wait");
    let mut inserts = channel.postgres_changes(
        every_row_change()
            .event(PostgresChangeEvent::Insert)
            .filter(RealtimePostgresFilter::eq("id", id.as_str())),
    );
    let subscribed = match select(
        pin!(channel.subscribe()),
        TimeoutFuture::new(WAITING_SUBSCRIBE_MILLIS),
    )
    .await
    {
        Either::Left((subscribed, _)) => subscribed,
        Either::Right(_) => {
            panic!("the subscribe did not return within {WAITING_SUBSCRIBE_MILLIS} ms")
        }
    };
    assert!(subscribed.is_ok(), "{subscribed:?}");
    insert_row(&id, "waited").await;
    let change = within_wait(inserts.next()).await;
    assert_eq!(
        change.as_ref().and_then(row_id),
        Some(id.as_str()),
        "{change:?}"
    );
    within_wait(client.disconnect()).await;
}

/// The reason of the server's report on `events` that it could not set up
/// the Postgres changes of the channel, within [`READY_WAIT_MILLIS`].
/// Panics with the events that came instead.
async fn refusal(events: &mut ChannelEvents) -> String {
    let mut seen = Vec::new();
    let refused = async {
        while let Some(event) = events.next().await {
            if let RealtimeChannelEvent::PostgresChangesFailed(reason) = event {
                return Some(reason);
            }
            seen.push(event);
        }
        None
    };
    let refused = match select(pin!(refused), TimeoutFuture::new(READY_WAIT_MILLIS)).await {
        Either::Left((refused, _)) => refused,
        Either::Right(_) => None,
    };
    match refused {
        Some(reason) => reason,
        None => panic!("no refusal came after {seen:?}"),
    }
}

/// The inserts on `public.no_such_table`, a table the stack does not have.
fn missing_table_inserts() -> PostgresChangesOptions {
    PostgresChangesOptions::new()
        .event(PostgresChangeEvent::Insert)
        .table("no_such_table")
}

#[test]
#[ignore = "needs supabase start"]
async fn reports_a_binding_on_a_missing_table_the_server_refuses_and_stays_subscribed() {
    let client = client(ANON_KEY);
    let channel = client.channel("postgres-refused-binding");
    let _missing = channel.postgres_changes(missing_table_inserts());
    let mut events = channel.events();
    within_wait(channel.subscribe()).await.unwrap();
    let reason = refusal(&mut events).await;
    assert_eq!(
        (reason.contains("no_such_table"), channel.status()),
        (true, RealtimeChannelStatus::Subscribed),
        "{reason}"
    );
    within_wait(client.disconnect()).await;
}

#[test]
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
    let subscribed = match select(
        pin!(channel.subscribe()),
        TimeoutFuture::new(WAITING_SUBSCRIBE_MILLIS),
    )
    .await
    {
        Either::Left((subscribed, _)) => subscribed,
        Either::Right(_) => {
            panic!("the subscribe did not return within {WAITING_SUBSCRIBE_MILLIS} ms")
        }
    };
    let Err(error) = subscribed else {
        panic!("the subscribe did not fail");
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
    within_wait(client.disconnect()).await;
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

#[test]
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
        within_wait(channel.subscribe()).await.unwrap();
        let reason = refusal(&mut events).await;
        outcomes.push((
            filter,
            reason.contains(part) && channel.status() == RealtimeChannelStatus::Subscribed,
            reason,
        ));
        within_wait(client.remove_channel(&channel)).await;
    }
    assert!(
        outcomes.iter().all(|(_, refused, _)| *refused),
        "{outcomes:#?}"
    );
    within_wait(client.disconnect()).await;
}

#[test]
#[ignore = "needs supabase start"]
async fn fails_a_subscribed_channel_the_server_shuts_down_for_a_refused_token() {
    let client = client(ANON_KEY);
    let channel = client.channel("token-refused-while-joined");
    within_wait(channel.subscribe()).await.unwrap();
    let mut statuses = channel.status_changes();
    let mut seen = Vec::new();
    let failed = async {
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
    };
    let failed = match select(pin!(failed), TimeoutFuture::new(READY_WAIT_MILLIS)).await {
        Either::Left((failed, _)) => failed,
        Either::Right(_) => None,
    };
    // The stream ends once the client drops the channel.
    let ended = within_wait(statuses.next()).await;
    assert_eq!(
        (
            failed.as_ref().map(|error| error.kind()),
            ended,
            channel.status()
        ),
        (
            Some(ErrorKind::ChannelClosed),
            None,
            RealtimeChannelStatus::Unsubscribed
        ),
        "{:?}",
        (failed, seen)
    );
    within_wait(client.disconnect()).await;
}
