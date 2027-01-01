//! The log lines of the client that a test can reach without a socket:
//! Swift's wording, and no secret in them.

use std::{cell::RefCell, sync::Once};

use super::{token::set_auth, *};

// On wasm32 the tests run in Node and in Chrome under wasm-bindgen-test.
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

std::thread_local! {
    /// The lines logged on this thread.
    static LOG_LINES: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
}

/// What `run` logs on this thread, at every level, one line per event.
///
/// One subscriber, set once for the process, writes each line to a buffer
/// of the thread that logged it. A subscriber per test would not do: a log
/// call that another test reached first, with no subscriber, can stay off
/// for the whole process.
fn logs_of<T>(run: impl FnOnce() -> T) -> String {
    static SUBSCRIBER: Once = Once::new();
    SUBSCRIBER.call_once(|| {
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .without_time()
            .with_ansi(false)
            .with_target(false)
            .with_writer(|| ThreadWriter)
            .finish();
        tracing::subscriber::set_global_default(subscriber)
            .expect("no other test sets a global subscriber");
    });
    // A log call that registered while the subscriber was being set
    // may have cached that it is off.
    tracing::callsite::rebuild_interest_cache();
    LOG_LINES.with(|lines| lines.borrow_mut().clear());
    run();
    LOG_LINES
        .with(|lines| String::from_utf8(lines.borrow().clone()))
        .expect("the log lines are UTF-8")
}

/// A writer to the log buffer of the current thread.
struct ThreadWriter;

impl std::io::Write for ThreadWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        LOG_LINES.with(|lines| lines.borrow_mut().extend_from_slice(bytes));
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[test]
fn logs_the_join_it_sends_at_debug() {
    let mut harness = Harness::connected(SocketId(1));
    let logs = logs_of(|| harness.handle(subscribe(WaiterId(2))));
    assert!(
        logs.contains("DEBUG Sending phx_join for channel 'room:lobby' (ref: 1, attempt: 1)"),
        "{logs}"
    );
}

#[test]
fn logs_a_connection_change_by_the_names_of_its_variants() {
    let mut harness = Harness::new();
    let logs = logs_of(|| harness.handle(connect(WaiterId(1))));
    assert!(
        logs.contains("DEBUG Connection → Connecting on Connect"),
        "{logs}"
    );
}

#[test]
fn logs_a_failed_subscribe_at_error_with_its_kind_and_code() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe(WaiterId(2)));
    let reason = "Unauthorized: You do not have permissions to read from this Channel topic";
    let logs = logs_of(|| harness.handle(reply("1", "error", json!({"reason": reason}))));
    assert!(
        logs.contains(
            "ERROR Failed to subscribe to channel 'room:lobby': Unauthorized Unauthorized"
        ),
        "{logs}"
    );
}

#[test]
fn logs_no_message_of_the_server() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe(WaiterId(2)));
    let reason = "Unauthorized: You do not have permissions to read from this Channel topic";
    let logs = logs_of(|| harness.handle(reply("1", "error", json!({"reason": reason}))));
    assert!(!logs.contains("permissions"), "{logs}");
}

#[test]
fn logs_no_token_it_sends() {
    let mut harness = Harness::subscribed(SocketId(1));
    let logs = logs_of(|| harness.handle(set_auth("secret-token")));
    assert!(
        logs.contains("Updating auth token for channel 'room:lobby'")
            && !logs.contains("secret-token"),
        "{logs}"
    );
}

#[test]
fn logs_no_field_of_the_error_a_connection_change_holds() {
    let mut harness = Harness::connected(SocketId(1));
    let error = RealtimeError::new(
        ErrorKind::Transport,
        "failed to reach wss://abc.supabase.co/realtime/v1/websocket?apikey=secret-key",
    );
    let logs = logs_of(|| harness.handle(Event::SocketFailed(error)));
    assert!(
        logs.contains("Connection → Reconnecting on SocketFailed") && !logs.contains("secret-key"),
        "{logs}"
    );
}

/// The server's `status` reply to the heartbeat with `ref_`.
fn heartbeat_reply(ref_: &str, status: &str) -> Event {
    let Value::Object(payload) = json!({"status": status, "response": {}}) else {
        unreachable!("the payload is an object");
    };
    Event::MessageReceived(Message {
        join_ref: None,
        ref_: Some(ref_.to_owned()),
        topic: "phoenix".to_owned(),
        event: "phx_reply".to_owned(),
        payload,
    })
}

#[test]
fn logs_a_heartbeat_reply_other_than_ok_at_warn() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(Event::TimerFired(TimerId::Heartbeat));
    let logs = logs_of(|| harness.handle(heartbeat_reply("1", "error")));
    assert!(
        logs.contains("WARN The server answered the heartbeat with a status other than ok"),
        "{logs}"
    );
}

#[test]
fn logs_no_warning_for_a_heartbeat_reply_that_is_ok() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(Event::TimerFired(TimerId::Heartbeat));
    let logs = logs_of(|| harness.handle(heartbeat_reply("1", "ok")));
    assert!(!logs.contains("WARN"), "{logs}");
}

#[test]
fn logs_a_frame_whose_join_ref_names_no_channel() {
    let mut harness = Harness::subscribed(SocketId(1));
    let logs = logs_of(|| harness.handle(server_message(Some("99"), None, "phx_close", json!({}))));
    assert!(
        logs.contains("Dropping 'phx_close' on 'realtime:room:lobby': no channel for join_ref 99"),
        "{logs}"
    );
}

#[test]
fn logs_an_event_for_a_topic_without_a_channel() {
    let mut harness = Harness::connected(SocketId(1));
    let logs = logs_of(|| harness.handle(server_message(None, None, "presence", json!({}))));
    assert!(
        logs.contains("Dropping 'presence' for unknown topic 'realtime:room:lobby'"),
        "{logs}"
    );
}

#[test]
fn logs_an_event_it_does_not_handle_yet_on_a_channel() {
    let mut harness = Harness::subscribed(SocketId(1));
    let logs = logs_of(|| harness.handle(server_message(None, None, "presence", json!({}))));
    assert!(
        logs.contains("Dropping 'presence' on 'room:lobby': unhandled event type"),
        "{logs}"
    );
}

#[test]
fn logs_a_broadcast_without_an_event() {
    let mut harness = Harness::subscribed(SocketId(1));
    let logs = logs_of(|| harness.handle(server_message(None, None, "broadcast", json!({}))));
    assert!(
        logs.contains("Dropping a broadcast without an event on 'room:lobby'"),
        "{logs}"
    );
}

#[test]
fn logs_a_postgres_change_without_data() {
    let mut harness = Harness::subscribed(SocketId(1));
    let logs = logs_of(|| {
        harness.handle(server_message(
            None,
            None,
            "postgres_changes",
            json!({"ids": [7]}),
        ))
    });
    assert!(
        logs.contains("DEBUG Expected \"data\" key in message payload."),
        "{logs}"
    );
}

#[test]
fn logs_a_postgres_change_that_does_not_decode_by_its_kind_only() {
    let mut harness = Harness::subscribed(SocketId(1));
    let payloads = [
        json!({"ids": [7], "data": "secret-row-value"}),
        json!({"ids": [7], "data": {
            "type": "INSERT", "schema": "public", "table": "todos",
            "record": {"password": "secret-row-value"},
        }}),
    ];
    let logs = payloads.map(|payload| {
        logs_of(|| harness.handle(server_message(None, None, "postgres_changes", payload)))
    });
    assert!(
        logs.iter().all(|logs| {
            logs.contains("DEBUG Dropping a Postgres change on 'room:lobby': Decoding")
                && !logs.contains("secret-row-value")
        }),
        "{logs:?}"
    );
}

#[test]
fn warns_of_the_echoed_bindings_it_skips_by_their_number_only() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe(WaiterId(2)));
    let logs = logs_of(|| {
        harness.handle(reply(
            "1",
            "ok",
            json!({"postgres_changes": [
                {"id": 7, "schema": "public", "table": "todos", "filter": "owner=eq.secret-filter"},
                {"id": "8", "filter": "owner=eq.secret-filter"},
            ]}),
        ))
    });
    assert!(
        logs.contains("WARN Skipped 1 unreadable Postgres bindings in a join reply")
            && !logs.contains("secret-filter"),
        "{logs}"
    );
}

#[test]
fn does_not_warn_of_an_echo_it_reads_whole() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe(WaiterId(2)));
    let logs = logs_of(|| {
        harness.handle(reply(
            "1",
            "ok",
            json!({"postgres_changes": [{"id": 7, "schema": "public"}]}),
        ))
    });
    assert!(!logs.contains("WARN"), "{logs}");
}

#[test]
fn logs_a_binary_broadcast_for_a_topic_without_a_channel() {
    let mut harness = Harness::connected(SocketId(1));
    let logs = logs_of(|| {
        harness.handle(Event::BinaryBroadcastReceived(
            crate::protocol::DecodedBroadcast {
                topic: "realtime:room:lobby".to_owned(),
                event: "cursor".to_owned(),
                payload: crate::protocol::FramePayload::Json(serde_json::Map::new()),
                meta: None,
            },
        ))
    });
    assert!(
        logs.contains("Dropping a binary broadcast for unknown topic 'realtime:room:lobby'"),
        "{logs}"
    );
}

#[test]
fn logs_a_broadcast_on_a_channel_that_is_not_subscribed() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(super::subscribe(WaiterId(2)));
    let logs = logs_of(|| {
        harness.handle(Event::Broadcast {
            channel: CHANNEL,
            event: "cursor".to_owned(),
            payload: crate::protocol::FramePayload::Json(serde_json::Map::new()),
            metadata: None,
            waiter: WaiterId(3),
        })
    });
    assert!(
        logs.contains("Dropping broadcast 'cursor' for channel 'room:lobby': not subscribed"),
        "{logs}"
    );
}

/// A type whose event is `"*"`.
struct Every;

impl crate::BroadcastEvent for Every {
    const EVENT: &'static str = "*";
}

/// A type with its own event.
struct Cursor;

impl crate::BroadcastEvent for Cursor {
    const EVENT: &'static str = "cursor";
}

#[test]
fn warns_of_a_typed_event_of_a_star() {
    let logs = logs_of(|| assert_eq!(crate::broadcast::checked_event::<Every>(), "*"));
    // The text of `type_name` may change between compilers.
    let name = std::any::type_name::<Every>();
    assert!(
        logs.contains(&format!(
            "WARN {name}::EVENT is \"*\", which matches every broadcast on the channel. Give \
             the type its own event name, or use the string-keyed broadcast API to listen to \
             every event."
        )),
        "{logs}"
    );
}

/// The warning of a negation that does not negate one condition.
const NOT_OF_NO_CONDITION: &str =
    "WARN RealtimePostgresFilter::not can only negate a single condition, not `not`/`and`.";

#[test]
fn warns_of_the_negation_of_a_negated_filter() {
    let logs = logs_of(|| {
        crate::RealtimePostgresFilter::not(crate::RealtimePostgresFilter::not(
            crate::RealtimePostgresFilter::eq("id", 1),
        ))
    });
    assert!(logs.contains(NOT_OF_NO_CONDITION), "{logs}");
}

#[test]
fn warns_of_the_negation_of_an_and() {
    let logs = logs_of(|| {
        crate::RealtimePostgresFilter::not(crate::RealtimePostgresFilter::and([
            crate::RealtimePostgresFilter::eq("id", 1),
        ]))
    });
    assert!(logs.contains(NOT_OF_NO_CONDITION), "{logs}");
}

#[test]
fn does_not_warn_of_the_negation_of_a_condition() {
    let logs =
        logs_of(|| crate::RealtimePostgresFilter::not(crate::RealtimePostgresFilter::eq("id", 1)));
    assert!(!logs.contains("WARN"), "{logs}");
}

#[test]
fn does_not_warn_of_a_typed_event_of_its_own() {
    let logs = logs_of(crate::broadcast::checked_event::<Cursor>);
    assert!(!logs.contains("WARN"), "{logs}");
}

#[test]
fn logs_a_reply_to_a_push_without_a_status() {
    let mut harness = super::push::acknowledging();
    harness.handle(super::push::broadcast(CHANNEL, WaiterId(3)));
    let logs = logs_of(|| harness.handle(super::push::push_reply("2", json!({"response": {}}))));
    assert!(
        logs.contains("DEBUG Dropping a reply without a status on 'room:lobby'"),
        "{logs}"
    );
}

#[test]
fn logs_a_push_with_no_reply_in_time() {
    let mut harness = super::push::acknowledging();
    harness.handle(super::push::broadcast(CHANNEL, WaiterId(3)));
    let logs = logs_of(|| {
        harness.handle(Event::TimerFired(TimerId::PushTimeout {
            channel: CHANNEL,
            ref_: "2".to_owned(),
        }))
    });
    assert!(
        logs.contains("DEBUG Push 2 on 'room:lobby' timed out"),
        "{logs}"
    );
}

#[test]
fn logs_a_presence_diff_dropped_before_the_state_of_a_join_without_presence() {
    let mut harness = Harness::subscribed(SocketId(1));
    let logs = logs_of(|| {
        harness.handle(server_message(
            None,
            None,
            "presence_diff",
            json!({"joins": {}, "leaves": {}}),
        ))
    });
    assert!(
        logs.contains("Dropping a presence diff on 'room:lobby': the join has no presence state"),
        "{logs}"
    );
}

#[test]
fn logs_presence_for_a_stale_join() {
    let mut harness = Harness::subscribed(SocketId(1));
    let logs =
        logs_of(|| harness.handle(server_message(Some("9"), None, "presence_state", json!({}))));
    assert!(
        logs.contains("Ignoring presence for stale join_ref 9 on 'room:lobby'"),
        "{logs}"
    );
}

#[test]
fn warns_of_a_presence_stream_opened_after_subscribe_without_presence() {
    let mut harness = Harness::subscribed(SocketId(1));
    let logs = logs_of(|| {
        harness.handle(Event::PresenceStreamOpened {
            channel: CHANNEL,
            stream: crate::machine::StreamId(1),
        })
    });
    assert!(
        logs.contains(
            "WARN Cannot open \"presence\" streams for \"room:lobby\" after `subscribe()`, \
             because presence is off for this channel. Open a presence stream before \
             subscribing, or set `presence_enabled(true)` in the channel configuration."
        ),
        "{logs}"
    );
}
