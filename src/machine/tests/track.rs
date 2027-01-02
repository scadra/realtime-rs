//! What a channel shares of its own presence: `track` and `untrack`, which
//! wait for the server's reply.

use serde_json::{Map, Value, json};

use super::push::{acknowledging, push_reply, push_timeout};
use super::{CHANNEL, Harness, JOIN_TIMEOUT, WIRE_TOPIC};
use crate::{
    RealtimeChannelStatus, RealtimeError,
    machine::{ChannelId, Effect, Event, Outcome, SocketId, WaiterId},
    protocol::Message,
};
// On wasm32 the tests run in Node under wasm-bindgen-test.
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

/// The `presence` payload that tracks `{"name": "alice"}`.
fn track_payload() -> Map<String, Value> {
    let Value::Object(payload) = json!({
        "type": "presence",
        "event": "track",
        "payload": {"name": "alice"},
    }) else {
        unreachable!("the payload is an object");
    };
    payload
}

/// A call of `track` of `{"name": "alice"}` on the channel under test, for
/// `waiter`.
fn track(waiter: WaiterId) -> Event {
    Event::Push {
        channel: CHANNEL,
        event: "presence".to_owned(),
        payload: track_payload(),
        waiter,
    }
}

/// The send of the `presence` message `payload` with `ref_`, on the channel
/// under test that joined with ref `"1"`.
fn send(ref_: &str, payload: Map<String, Value>) -> Effect {
    Effect::Send(Message {
        join_ref: Some("1".to_owned()),
        ref_: Some(ref_.to_owned()),
        topic: WIRE_TOPIC.to_owned(),
        event: "presence".to_owned(),
        payload,
    })
}

#[test]
fn sends_a_track_on_a_subscribed_channel_and_waits_for_the_reply() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(track(WaiterId(3))),
        [
            send("2", track_payload()),
            Effect::Schedule(push_timeout("2"), JOIN_TIMEOUT),
        ]
    );
}

#[test]
fn waits_for_the_reply_of_a_track_on_a_channel_that_acknowledges_broadcasts() {
    let mut harness = acknowledging();
    assert_eq!(
        harness.handle(track(WaiterId(3))),
        [
            send("2", track_payload()),
            Effect::Schedule(push_timeout("2"), JOIN_TIMEOUT),
        ]
    );
}

#[test]
fn resumes_a_track_once_the_server_replies_ok() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(track(WaiterId(3)));
    assert_eq!(
        harness.handle(push_reply("2", json!({"status": "ok", "response": {}}))),
        [
            Effect::Resume(WaiterId(3), Outcome::Success),
            Effect::Cancel(push_timeout("2")),
        ]
    );
}

#[test]
fn gives_each_track_its_own_ref() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(track(WaiterId(3)));
    assert_eq!(
        harness.handle(track(WaiterId(4))),
        [
            send("3", track_payload()),
            Effect::Schedule(push_timeout("3"), JOIN_TIMEOUT),
        ]
    );
}

/// The `presence` payload that untracks.
fn untrack_payload() -> Map<String, Value> {
    let Value::Object(payload) = json!({"type": "presence", "event": "untrack"}) else {
        unreachable!("the payload is an object");
    };
    payload
}

/// A call of `untrack` on the channel under test, for `waiter`.
fn untrack(waiter: WaiterId) -> Event {
    Event::Push {
        channel: CHANNEL,
        event: "presence".to_owned(),
        payload: untrack_payload(),
        waiter,
    }
}

#[test]
fn sends_an_untrack_on_a_subscribed_channel_and_waits_for_the_reply() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(untrack(WaiterId(3))),
        [
            send("2", untrack_payload()),
            Effect::Schedule(push_timeout("2"), JOIN_TIMEOUT),
        ]
    );
}

#[test]
fn fails_an_untrack_with_no_reply_in_time() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(untrack(WaiterId(3)));
    assert_eq!(
        harness.handle(Event::TimerFired(push_timeout("2"))),
        [Effect::Resume(
            WaiterId(3),
            Outcome::Failure(RealtimeError::push_timeout())
        )]
    );
}

/// The failure of `waiter` on a channel that is not subscribed.
fn not_subscribed(waiter: WaiterId) -> Effect {
    Effect::Resume(waiter, Outcome::Failure(RealtimeError::not_subscribed()))
}

#[test]
fn fails_a_track_on_a_channel_that_never_subscribed() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(track(WaiterId(3))),
        [not_subscribed(WaiterId(3))]
    );
}

#[test]
fn fails_a_track_on_a_channel_that_is_joining_and_keeps_nothing_for_the_join() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(super::subscribe(WaiterId(2)));
    assert_eq!(
        harness.handle(track(WaiterId(3))),
        [not_subscribed(WaiterId(3))]
    );
    assert_eq!(
        harness.handle(super::reply("1", "ok", json!({}))),
        [
            Effect::Resume(WaiterId(2), Outcome::Success),
            super::channel_status(RealtimeChannelStatus::Subscribed),
            super::cancel_join_timeout("1"),
        ]
    );
}

#[test]
fn fails_an_untrack_on_a_channel_that_waits_for_the_socket_to_come_back() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(Event::SocketClosed {
        code: None,
        reason: None,
    });
    assert_eq!(
        harness.handle(untrack(WaiterId(3))),
        [not_subscribed(WaiterId(3))]
    );
}

#[test]
fn fails_a_track_on_a_channel_the_machine_does_not_know() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(Event::Push {
            channel: ChannelId(9),
            event: "presence".to_owned(),
            payload: track_payload(),
            waiter: WaiterId(3),
        }),
        [not_subscribed(WaiterId(3))]
    );
}

#[test]
fn keeps_the_ref_of_a_refused_track_for_the_next() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(track(WaiterId(2)));
    harness.handle(super::subscribe(WaiterId(3)));
    harness.handle(super::reply("1", "ok", json!({})));
    assert_eq!(
        harness.handle(track(WaiterId(4))),
        [
            send("2", track_payload()),
            Effect::Schedule(push_timeout("2"), JOIN_TIMEOUT),
        ]
    );
}
