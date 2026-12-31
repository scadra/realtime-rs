//! The presence of a channel: the key and the flag its join sends, and the
//! presence state and diffs the server sends it.

use super::*;
use crate::{PostgresChangesOptions, PresenceEntry, PresenceState, machine::Delivery};

// On wasm32 the tests run in Node and in Chrome under wasm-bindgen-test.
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

/// The `subscribe` of `waiter` on the channel under test with
/// `configuration`.
fn subscribe_configured(waiter: WaiterId, configuration: RealtimeChannelConfiguration) -> Event {
    Event::Subscribe {
        channel: CHANNEL,
        topic: TOPIC.to_owned(),
        configuration,
        bindings: Vec::new(),
        waiter,
    }
}

/// The `phx_join` with `ref_` of the channel under test, with the
/// `presence` object `presence`.
fn join_with_presence(ref_: &str, presence: Value) -> Effect {
    let Effect::Send(mut message) = join(ref_) else {
        unreachable!("a join is a send");
    };
    message.payload["config"]["presence"] = presence;
    Effect::Send(message)
}

#[test]
fn sends_the_presence_key_with_presence_off() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(subscribe_configured(
            WaiterId(2),
            RealtimeChannelConfiguration::new().presence_key("u1")
        )),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join_with_presence("1", json!({"key": "u1", "enabled": false})),
            schedule_join_timeout("1"),
        ]
    );
}

#[test]
fn sends_an_empty_presence_key_with_presence_on() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(subscribe_configured(
            WaiterId(2),
            RealtimeChannelConfiguration::new().presence_enabled(true)
        )),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join_with_presence("1", json!({"key": "", "enabled": true})),
            schedule_join_timeout("1"),
        ]
    );
}

#[test]
fn sends_the_presence_key_and_flag_in_a_rejoin() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe_configured(
        WaiterId(2),
        RealtimeChannelConfiguration::new()
            .presence_key("u1")
            .presence_enabled(true),
    ));
    harness.handle(Event::TimerFired(join_timeout("1")));
    assert_eq!(
        harness.handle(Event::TimerFired(REJOIN)),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 2 }),
            join_with_presence("2", json!({"key": "u1", "enabled": true})),
            schedule_join_timeout("2"),
        ]
    );
}

/// A machine connected on `socket` whose channel joined with presence on
/// and ref `"1"`, with every effect of getting there already checked.
fn subscribed_with_presence(socket: SocketId) -> Harness {
    let mut harness = Harness::connected(socket);
    harness.handle(subscribe_configured(
        WaiterId(2),
        RealtimeChannelConfiguration::new().presence_enabled(true),
    ));
    assert_eq!(
        harness.handle(reply("1", "ok", json!({}))),
        [
            Effect::Resume(WaiterId(2), Outcome::Success),
            channel_status(RealtimeChannelStatus::Subscribed),
            cancel_join_timeout("1"),
        ]
    );
    harness
}

/// The `presence_state` `payload` for the join `"1"`.
fn presence_state(payload: Value) -> Event {
    server_message(Some("1"), None, "presence_state", payload)
}

/// The presence of `alice` on one device, with ref `r1`.
fn alice_state() -> Value {
    json!({"alice": {"metas": [{"phx_ref": "r1", "name": "alice"}]}})
}

/// The presence of `bob` on one device, with ref `r2`.
fn bob_state() -> Value {
    json!({"bob": {"metas": [{"phx_ref": "r2", "name": "bob"}]}})
}

/// The entry of `name` with ref `ref_` and the payload `{"name": name}`.
fn entry(ref_: &str, name: &str) -> PresenceEntry {
    let Value::Object(payload) = json!({"name": name}) else {
        unreachable!("the payload is an object");
    };
    PresenceEntry {
        ref_: ref_.to_owned(),
        previous_ref: None,
        payload,
    }
}

/// The delivery of the presence state that holds `entries`, by key.
fn delivered_state(entries: Vec<(&str, Vec<PresenceEntry>)>) -> Effect {
    Effect::Deliver(
        CHANNEL,
        Delivery::Presence(PresenceState {
            entries: entries
                .into_iter()
                .map(|(key, entries)| (key.to_owned(), entries))
                .collect(),
        }),
    )
}

#[test]
fn delivers_the_state_of_a_first_presence_state() {
    let mut harness = subscribed_with_presence(SocketId(1));
    assert_eq!(
        harness.handle(presence_state(alice_state())),
        [delivered_state(vec![("alice", vec![entry("r1", "alice")])])]
    );
}

#[test]
fn delivers_the_state_of_a_presence_state_that_replaces_the_state() {
    let mut harness = subscribed_with_presence(SocketId(1));
    harness.handle(presence_state(alice_state()));
    assert_eq!(
        harness.handle(presence_state(bob_state())),
        [delivered_state(vec![("bob", vec![entry("r2", "bob")])])]
    );
}

#[test]
fn delivers_the_state_of_a_presence_state_that_only_removes_entries() {
    let mut harness = subscribed_with_presence(SocketId(1));
    harness.handle(presence_state(json!({
        "alice": {"metas": [{"phx_ref": "r1", "name": "alice"}]},
        "bob": {"metas": [{"phx_ref": "r2", "name": "bob"}]},
    })));
    assert_eq!(
        harness.handle(presence_state(alice_state())),
        [delivered_state(vec![("alice", vec![entry("r1", "alice")])])]
    );
}

#[test]
fn delivers_nothing_for_a_presence_state_that_changes_nothing() {
    let mut harness = subscribed_with_presence(SocketId(1));
    harness.handle(presence_state(alice_state()));
    assert_eq!(harness.handle(presence_state(alice_state())), []);
}

#[test]
fn delivers_nothing_for_a_presence_state_with_only_malformed_metas() {
    let mut harness = subscribed_with_presence(SocketId(1));
    assert_eq!(
        harness.handle(presence_state(
            json!({"alice": {"metas": [{"name": "no ref"}]}})
        )),
        []
    );
}

/// The `presence_diff` with `joins` and `leaves`, without a `join_ref`.
fn presence_diff(joins: Value, leaves: Value) -> Event {
    server_message(
        None,
        None,
        "presence_diff",
        json!({"joins": joins, "leaves": leaves}),
    )
}

#[test]
fn delivers_the_state_a_presence_diff_join_merges_into() {
    let mut harness = subscribed_with_presence(SocketId(1));
    harness.handle(presence_state(alice_state()));
    assert_eq!(
        harness.handle(presence_diff(bob_state(), json!({}))),
        [delivered_state(vec![
            ("alice", vec![entry("r1", "alice")]),
            ("bob", vec![entry("r2", "bob")]),
        ])]
    );
}

#[test]
fn delivers_the_state_a_presence_diff_leave_removes_from() {
    let mut harness = subscribed_with_presence(SocketId(1));
    harness.handle(presence_state(json!({
        "alice": {"metas": [
            {"phx_ref": "r1", "name": "alice"},
            {"phx_ref": "r3", "name": "alice-phone"},
        ]},
    })));
    assert_eq!(
        harness.handle(presence_diff(json!({}), alice_state())),
        [delivered_state(vec![(
            "alice",
            vec![entry("r3", "alice-phone")]
        )])]
    );
}

#[test]
fn delivers_an_empty_state_once_the_last_entry_leaves() {
    let mut harness = subscribed_with_presence(SocketId(1));
    harness.handle(presence_state(alice_state()));
    assert_eq!(
        harness.handle(presence_diff(json!({}), alice_state())),
        [delivered_state(Vec::new())]
    );
}

#[test]
fn delivers_nothing_for_a_presence_diff_that_changes_nothing() {
    let mut harness = subscribed_with_presence(SocketId(1));
    harness.handle(presence_state(alice_state()));
    assert_eq!(
        harness.handle(presence_diff(alice_state(), bob_state())),
        []
    );
}

#[test]
fn waits_for_the_first_state_with_a_diff_that_comes_before_it() {
    let mut harness = subscribed_with_presence(SocketId(1));
    assert_eq!(harness.handle(presence_diff(bob_state(), json!({}))), []);
    assert_eq!(
        harness.handle(presence_state(alice_state())),
        [delivered_state(vec![
            ("alice", vec![entry("r1", "alice")]),
            ("bob", vec![entry("r2", "bob")]),
        ])]
    );
}

#[test]
fn waits_for_the_first_state_of_a_new_join_with_a_diff() {
    let mut harness = subscribed_with_presence(SocketId(1));
    harness.handle(presence_state(alice_state()));
    harness.handle(Event::BindingsChanged {
        channel: CHANNEL,
        bindings: vec![PostgresChangesOptions::new().table("todos")],
    });
    assert_eq!(harness.handle(presence_diff(bob_state(), json!({}))), []);
    assert_eq!(
        harness.handle(server_message(
            Some("3"),
            None,
            "presence_state",
            alice_state()
        )),
        [delivered_state(vec![
            ("alice", vec![entry("r1", "alice")]),
            ("bob", vec![entry("r2", "bob")]),
        ])]
    );
}

#[test]
fn drops_a_diff_before_the_first_state_of_a_join_without_presence() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(harness.handle(presence_diff(bob_state(), json!({}))), []);
    assert_eq!(
        harness.handle(presence_state(alice_state())),
        [delivered_state(vec![("alice", vec![entry("r1", "alice")])])]
    );
}

#[test]
fn merges_a_diff_after_the_first_state_of_a_join_without_presence() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(presence_state(alice_state()));
    assert_eq!(
        harness.handle(presence_diff(bob_state(), json!({}))),
        [delivered_state(vec![
            ("alice", vec![entry("r1", "alice")]),
            ("bob", vec![entry("r2", "bob")]),
        ])]
    );
}

#[test]
fn ignores_a_presence_state_for_a_stale_join() {
    let mut harness = subscribed_with_presence(SocketId(1));
    assert_eq!(
        harness.handle(server_message(
            Some("9"),
            None,
            "presence_state",
            alice_state()
        )),
        []
    );
    assert_eq!(
        harness.machine.channels[&CHANNEL].presence.state(),
        &PresenceState::default()
    );
}

#[test]
fn ignores_a_presence_diff_for_a_stale_join() {
    let mut harness = subscribed_with_presence(SocketId(1));
    harness.handle(presence_state(alice_state()));
    assert_eq!(
        harness.handle(server_message(
            Some("9"),
            None,
            "presence_diff",
            json!({"joins": bob_state(), "leaves": {}})
        )),
        []
    );
}

#[test]
fn takes_a_presence_diff_for_the_current_join() {
    let mut harness = subscribed_with_presence(SocketId(1));
    harness.handle(presence_state(alice_state()));
    assert_eq!(
        harness.handle(server_message(
            Some("1"),
            None,
            "presence_diff",
            json!({"joins": bob_state(), "leaves": {}})
        )),
        [delivered_state(vec![
            ("alice", vec![entry("r1", "alice")]),
            ("bob", vec![entry("r2", "bob")]),
        ])]
    );
}
