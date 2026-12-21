//! What a channel sends: broadcasts.

use serde_json::Map;

use super::{CHANNEL, Harness, WIRE_TOPIC};
use crate::{
    RealtimeError,
    machine::{ChannelId, Effect, Event, Outcome, SocketId, WaiterId},
};
// On wasm32 the tests run in Node under wasm-bindgen-test.
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

/// A call of `broadcast` of `cursor` with an empty payload on `channel`,
/// for `waiter`.
fn broadcast(channel: ChannelId, waiter: WaiterId) -> Event {
    Event::Broadcast {
        channel,
        event: "cursor".to_owned(),
        payload: Map::new(),
        waiter,
    }
}

/// The send of the broadcast of `cursor` with an empty payload, with `ref_`,
/// on the channel under test that joined with ref `"1"`.
fn send(ref_: &str) -> Effect {
    Effect::SendBroadcast {
        join_ref: "1".to_owned(),
        ref_: ref_.to_owned(),
        topic: WIRE_TOPIC.to_owned(),
        event: "cursor".to_owned(),
        payload: Map::new(),
    }
}

/// The failure of `waiter` on a channel that is not subscribed.
fn not_subscribed(waiter: WaiterId) -> Effect {
    Effect::Resume(waiter, Outcome::Failure(RealtimeError::not_subscribed()))
}

#[test]
fn sends_a_broadcast_on_a_subscribed_channel_and_returns_at_once() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(broadcast(CHANNEL, WaiterId(3))),
        [send("2"), Effect::Resume(WaiterId(3), Outcome::Success)]
    );
}

#[test]
fn gives_each_broadcast_its_own_ref() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    assert_eq!(
        harness.handle(broadcast(CHANNEL, WaiterId(4))),
        [send("3"), Effect::Resume(WaiterId(4), Outcome::Success)]
    );
}

#[test]
fn fails_a_broadcast_on_a_channel_that_is_joining() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(super::subscribe(WaiterId(2)));
    assert_eq!(
        harness.handle(broadcast(CHANNEL, WaiterId(3))),
        [not_subscribed(WaiterId(3))]
    );
}

#[test]
fn fails_a_broadcast_on_a_channel_the_machine_does_not_know() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(broadcast(ChannelId(9), WaiterId(3))),
        [not_subscribed(WaiterId(3))]
    );
}

#[test]
fn fails_a_broadcast_on_a_channel_that_left_subscribed_when_the_socket_dropped() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(Event::SocketClosed {
        code: None,
        reason: None,
    });
    assert_eq!(
        harness.handle(broadcast(CHANNEL, WaiterId(3))),
        [not_subscribed(WaiterId(3))]
    );
}
