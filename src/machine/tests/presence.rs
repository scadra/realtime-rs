//! The presence of a channel: the key and the flag its join sends, and the
//! presence state and diffs the server sends it.

use super::*;
use std::collections::BTreeMap;

use crate::{
    PostgresChangesOptions, PresenceChange, PresenceEntry, PresenceState,
    machine::{ChannelRecord, Delivery, Phase, StreamId},
};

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
        presence: false,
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

/// The entries of each key, in a list.
type Entries<'a> = Vec<(&'a str, Vec<PresenceEntry>)>;

/// The map of `entries`.
fn by_key(entries: Entries<'_>) -> BTreeMap<String, Vec<PresenceEntry>> {
    entries
        .into_iter()
        .map(|(key, entries)| (key.to_owned(), entries))
        .collect()
}

/// The delivery of a sync whose change has `joins` and `leaves`, and whose
/// state holds `state`.
fn delivered(joins: Entries<'_>, leaves: Entries<'_>, state: Entries<'_>) -> Effect {
    Effect::Deliver(
        CHANNEL,
        Delivery::Presence {
            change: PresenceChange {
                joins: by_key(joins),
                leaves: by_key(leaves),
            },
            state: PresenceState {
                entries: by_key(state),
            },
        },
    )
}

/// The entry of `alice`, with ref `r1`.
fn alice() -> PresenceEntry {
    entry("r1", "alice")
}

/// The entry of `bob`, with ref `r2`.
fn bob() -> PresenceEntry {
    entry("r2", "bob")
}

#[test]
fn delivers_the_joins_of_a_first_presence_state() {
    let mut harness = subscribed_with_presence(SocketId(1));
    assert_eq!(
        harness.handle(presence_state(alice_state())),
        [delivered(
            vec![("alice", vec![alice()])],
            Vec::new(),
            vec![("alice", vec![alice()])]
        )]
    );
}

#[test]
fn delivers_the_joins_and_leaves_of_a_presence_state_that_replaces_the_state() {
    let mut harness = subscribed_with_presence(SocketId(1));
    harness.handle(presence_state(alice_state()));
    assert_eq!(
        harness.handle(presence_state(bob_state())),
        [delivered(
            vec![("bob", vec![bob()])],
            vec![("alice", vec![alice()])],
            vec![("bob", vec![bob()])]
        )]
    );
}

#[test]
fn delivers_the_leaves_of_a_presence_state_that_only_removes_entries() {
    let mut harness = subscribed_with_presence(SocketId(1));
    harness.handle(presence_state(json!({
        "alice": {"metas": [{"phx_ref": "r1", "name": "alice"}]},
        "bob": {"metas": [{"phx_ref": "r2", "name": "bob"}]},
    })));
    assert_eq!(
        harness.handle(presence_state(alice_state())),
        [delivered(
            Vec::new(),
            vec![("bob", vec![bob()])],
            vec![("alice", vec![alice()])]
        )]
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
fn delivers_the_join_of_a_presence_diff_with_the_merged_state() {
    let mut harness = subscribed_with_presence(SocketId(1));
    harness.handle(presence_state(alice_state()));
    assert_eq!(
        harness.handle(presence_diff(bob_state(), json!({}))),
        [delivered(
            vec![("bob", vec![bob()])],
            Vec::new(),
            vec![("alice", vec![alice()]), ("bob", vec![bob()])]
        )]
    );
}

#[test]
fn delivers_the_leave_of_a_presence_diff_with_the_other_entries_of_its_key() {
    let mut harness = subscribed_with_presence(SocketId(1));
    harness.handle(presence_state(json!({
        "alice": {"metas": [
            {"phx_ref": "r1", "name": "alice"},
            {"phx_ref": "r3", "name": "alice-phone"},
        ]},
    })));
    assert_eq!(
        harness.handle(presence_diff(json!({}), alice_state())),
        [delivered(
            Vec::new(),
            vec![("alice", vec![alice()])],
            vec![("alice", vec![entry("r3", "alice-phone")])]
        )]
    );
}

#[test]
fn delivers_an_empty_state_once_the_last_entry_leaves() {
    let mut harness = subscribed_with_presence(SocketId(1));
    harness.handle(presence_state(alice_state()));
    assert_eq!(
        harness.handle(presence_diff(json!({}), alice_state())),
        [delivered(
            Vec::new(),
            vec![("alice", vec![alice()])],
            Vec::new()
        )]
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
        [delivered(
            vec![("alice", vec![alice()]), ("bob", vec![bob()])],
            Vec::new(),
            vec![("alice", vec![alice()]), ("bob", vec![bob()])]
        )]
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
        [delivered(
            vec![("bob", vec![bob()])],
            Vec::new(),
            vec![("alice", vec![alice()]), ("bob", vec![bob()])]
        )]
    );
}

#[test]
fn drops_a_diff_before_the_first_state_of_a_join_without_presence() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(harness.handle(presence_diff(bob_state(), json!({}))), []);
    assert_eq!(
        harness.handle(presence_state(alice_state())),
        [delivered(
            vec![("alice", vec![alice()])],
            Vec::new(),
            vec![("alice", vec![alice()])]
        )]
    );
}

#[test]
fn merges_a_diff_after_the_first_state_of_a_join_without_presence() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(presence_state(alice_state()));
    assert_eq!(
        harness.handle(presence_diff(bob_state(), json!({}))),
        [delivered(
            vec![("bob", vec![bob()])],
            Vec::new(),
            vec![("alice", vec![alice()]), ("bob", vec![bob()])]
        )]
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
        [delivered(
            vec![("bob", vec![bob()])],
            Vec::new(),
            vec![("alice", vec![alice()]), ("bob", vec![bob()])]
        )]
    );
}

/// The `subscribe` of `waiter` on the channel under test, with a presence
/// stream open when `presence` holds.
fn subscribe_with_stream(waiter: WaiterId, presence: bool) -> Event {
    Event::Subscribe {
        channel: CHANNEL,
        topic: TOPIC.to_owned(),
        configuration: RealtimeChannelConfiguration::default(),
        bindings: Vec::new(),
        presence,
        waiter,
    }
}

/// The `presence` object of a join with no key, and presence `enabled`.
fn presence_flag(enabled: bool) -> Value {
    json!({"key": "", "enabled": enabled})
}

#[test]
fn turns_presence_on_for_a_subscribe_with_an_open_presence_stream() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(subscribe_with_stream(WaiterId(2), true)),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join_with_presence("1", presence_flag(true)),
            schedule_join_timeout("1"),
        ]
    );
}

#[test]
fn keeps_presence_on_for_the_rejoin_of_a_subscription_with_a_stream() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe_with_stream(WaiterId(2), true));
    harness.handle(Event::TimerFired(join_timeout("1")));
    assert_eq!(
        harness.handle(Event::TimerFired(REJOIN)),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 2 }),
            join_with_presence("2", presence_flag(true)),
            schedule_join_timeout("2"),
        ]
    );
}

#[test]
fn keeps_the_presence_flag_of_a_joined_channel_on_a_new_subscribe() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(subscribe_with_stream(WaiterId(3), true)),
        [Effect::Resume(WaiterId(3), Outcome::Success)]
    );
    harness.handle(server_message(Some("1"), Some("1"), "phx_error", json!({})));
    assert_eq!(
        harness.handle(Event::TimerFired(REJOIN)),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 2 }),
            join_with_presence("2", presence_flag(false)),
            schedule_join_timeout("2"),
        ]
    );
}

#[test]
fn keeps_the_presence_flag_of_a_joining_channel_on_a_new_subscribe() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe_with_stream(WaiterId(2), false));
    assert_eq!(harness.handle(subscribe_with_stream(WaiterId(3), true)), []);
    harness.handle(Event::TimerFired(join_timeout("1")));
    assert_eq!(
        harness.handle(Event::TimerFired(REJOIN)),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 2 }),
            join_with_presence("2", presence_flag(false)),
            schedule_join_timeout("2"),
        ]
    );
}

#[test]
fn takes_the_presence_flag_of_a_subscribe_after_an_unsubscribe() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe_with_stream(WaiterId(2), true));
    harness.handle(unsubscribe(WaiterId(3)));
    assert_eq!(
        harness.handle(subscribe_with_stream(WaiterId(4), false)),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join_with_presence("3", presence_flag(false)),
            schedule_join_timeout("3"),
        ]
    );
}

#[test]
fn takes_the_presence_flag_of_a_subscribe_during_a_leave() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(unsubscribe(WaiterId(3)));
    assert_eq!(harness.handle(subscribe_with_stream(WaiterId(4), true)), []);
    assert_eq!(
        harness.handle(server_message(Some("1"), Some("2"), "phx_close", json!({}))),
        [
            Effect::Resume(WaiterId(3), Outcome::Success),
            channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::Cancel(TimerId::LeaveTimeout {
                channel: CHANNEL,
                ref_: "2".to_owned(),
            }),
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join_with_presence("3", presence_flag(true)),
            schedule_join_timeout("3"),
        ]
    );
}

#[test]
fn waits_for_the_first_state_of_a_join_with_a_presence_stream() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe_with_stream(WaiterId(2), true));
    harness.handle(reply("1", "ok", json!({})));
    assert_eq!(harness.handle(presence_diff(bob_state(), json!({}))), []);
    assert_eq!(
        harness.handle(presence_state(alice_state())),
        [delivered(
            vec![("alice", vec![alice()]), ("bob", vec![bob()])],
            Vec::new(),
            vec![("alice", vec![alice()]), ("bob", vec![bob()])]
        )]
    );
}

/// A machine as [`subscribed_with_presence`], whose channel holds the
/// presence of `alice`.
fn subscribed_with_alice() -> Harness {
    let mut harness = subscribed_with_presence(SocketId(1));
    harness.handle(presence_state(alice_state()));
    harness
}

#[test]
fn reports_every_entry_as_a_leave_on_an_unsubscribe() {
    let mut harness = subscribed_with_alice();
    assert_eq!(
        harness.handle(unsubscribe(WaiterId(3))),
        [
            delivered(Vec::new(), vec![("alice", vec![alice()])], Vec::new()),
            leave("1", "2"),
            channel_status(RealtimeChannelStatus::Unsubscribing),
            Effect::Schedule(leave_timeout("2"), JOIN_TIMEOUT),
        ]
    );
}

#[test]
fn reports_every_entry_as_a_leave_on_a_removal() {
    let mut harness = subscribed_with_alice();
    assert_eq!(
        harness.handle(remove(WaiterId(3))),
        [
            delivered(Vec::new(), vec![("alice", vec![alice()])], Vec::new()),
            leave("1", "2"),
            channel_status(RealtimeChannelStatus::Unsubscribing),
            Effect::Schedule(leave_timeout("2"), JOIN_TIMEOUT),
        ]
    );
}

#[test]
fn reports_every_entry_as_a_leave_on_a_join_rollback() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe_with_stream(WaiterId(2), true));
    harness.handle(presence_state(alice_state()));
    assert_eq!(
        harness.handle(Event::WaiterCancelled(WaiterId(2))),
        [
            Effect::Resume(WaiterId(2), Outcome::Cancelled),
            delivered(Vec::new(), vec![("alice", vec![alice()])], Vec::new()),
            leave("1", "2"),
            channel_status(RealtimeChannelStatus::Unsubscribed),
            cancel_join_timeout("1"),
        ]
    );
}

#[test]
fn reports_no_leave_on_an_unsubscribe_without_presence() {
    let mut harness = subscribed_with_presence(SocketId(1));
    assert_eq!(
        harness.handle(unsubscribe(WaiterId(3))),
        [
            leave("1", "2"),
            channel_status(RealtimeChannelStatus::Unsubscribing),
            Effect::Schedule(leave_timeout("2"), JOIN_TIMEOUT),
        ]
    );
}

#[test]
fn waits_for_the_first_state_of_the_next_join_after_an_unsubscribe() {
    let mut harness = subscribed_with_alice();
    harness.handle(unsubscribe(WaiterId(3)));
    harness.handle(server_message(Some("1"), Some("2"), "phx_close", json!({})));
    harness.handle(subscribe_with_stream(WaiterId(4), true));
    harness.handle(reply("3", "ok", json!({})));
    assert_eq!(harness.handle(presence_diff(bob_state(), json!({}))), []);
    assert_eq!(
        harness.handle(server_message(
            Some("3"),
            None,
            "presence_state",
            alice_state()
        )),
        [delivered(
            vec![("alice", vec![alice()]), ("bob", vec![bob()])],
            Vec::new(),
            vec![("alice", vec![alice()]), ("bob", vec![bob()])]
        )]
    );
}

/// The record of a channel in `phase`, with presence on when `enabled`.
fn record_in(phase: Phase, enabled: bool) -> ChannelRecord {
    let mut record = ChannelRecord::new(
        TOPIC,
        RealtimeChannelConfiguration::new().presence_enabled(enabled),
    );
    record.phase = phase;
    record
}

/// A phase of each kind a subscription goes through.
fn subscription_phases() -> Vec<Phase> {
    vec![
        Phase::WaitingForSocket { attempt: 1 },
        Phase::RefreshingToken { attempt: 1 },
        Phase::Joining {
            ref_: "1".to_owned(),
            attempt: 1,
        },
        Phase::WaitingToRetry {
            attempt: 1,
            retry_in: Duration::from_secs(1),
            last_error: lost(),
        },
        Phase::Subscribed {
            join_ref: "1".to_owned(),
        },
    ]
}

#[test]
fn accepts_a_presence_stream_on_a_channel_without_presence_only_before_it_joins() {
    let before = [
        Phase::Unsubscribed,
        Phase::Failed(lost()),
        Phase::Leaving {
            join_ref: "1".to_owned(),
            leave_ref: "2".to_owned(),
        },
    ];
    let accepts: Vec<_> = before
        .into_iter()
        .chain(subscription_phases())
        .map(|phase| record_in(phase, false).accepts_presence_stream())
        .collect();
    assert_eq!(
        accepts,
        [true, true, true, false, false, false, false, false]
    );
}

#[test]
fn accepts_a_presence_stream_in_a_subscription_with_presence_on() {
    let accepts: Vec<_> = subscription_phases()
        .into_iter()
        .map(|phase| record_in(phase, true).accepts_presence_stream())
        .collect();
    assert_eq!(accepts, [true; 5]);
}

#[test]
fn accepts_a_presence_stream_during_a_leave_only_for_a_queued_subscribe_with_presence() {
    let leaving = || {
        let mut record = record_in(
            Phase::Leaving {
                join_ref: "1".to_owned(),
                leave_ref: "2".to_owned(),
            },
            false,
        );
        record.subscribe_waiters = vec![WaiterId(1)];
        record
    };
    let mut with_presence = leaving();
    with_presence.presence_requested = true;
    assert_eq!(
        (
            leaving().accepts_presence_stream(),
            with_presence.accepts_presence_stream()
        ),
        (false, true)
    );
}

/// The opening of the presence stream 7 on the channel under test.
fn presence_stream_opened() -> Event {
    Event::PresenceStreamOpened {
        channel: CHANNEL,
        stream: StreamId(7),
    }
}

#[test]
fn ends_a_presence_stream_opened_on_a_subscribed_channel_without_presence() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(presence_stream_opened()),
        [Effect::EndPresenceStream {
            channel: CHANNEL,
            stream: StreamId(7),
        }]
    );
}

#[test]
fn keeps_a_presence_stream_opened_on_a_subscribed_channel_with_presence() {
    let mut harness = subscribed_with_presence(SocketId(1));
    assert_eq!(harness.handle(presence_stream_opened()), []);
}

#[test]
fn keeps_a_presence_stream_opened_before_the_first_subscribe() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(harness.handle(presence_stream_opened()), []);
}
