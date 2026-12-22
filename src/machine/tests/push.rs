//! What a channel sends: broadcasts.

use serde_json::Map;

use super::{CHANNEL, Harness, WIRE_TOPIC};
use crate::{
    RealtimeChannelConfiguration, RealtimeError,
    machine::{ChannelId, Effect, Event, Outcome, SocketId, WaiterId},
    protocol::FramePayload,
};
// On wasm32 the tests run in Node under wasm-bindgen-test.
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

/// A call of `broadcast` of `cursor` with an empty payload on `channel`,
/// for `waiter`.
fn broadcast(channel: ChannelId, waiter: WaiterId) -> Event {
    broadcast_of("cursor", channel, waiter)
}

/// A call of `broadcast` of `event` with an empty payload on `channel`, for
/// `waiter`.
fn broadcast_of(event: &str, channel: ChannelId, waiter: WaiterId) -> Event {
    Event::Broadcast {
        channel,
        event: event.to_owned(),
        payload: FramePayload::Json(Map::new()),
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
        payload: FramePayload::Json(Map::new()),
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

#[test]
fn sends_a_broadcast_whose_event_is_255_bytes() {
    let mut harness = Harness::subscribed(SocketId(1));
    let event = "x".repeat(255);
    assert_eq!(
        harness.handle(broadcast_of(&event, CHANNEL, WaiterId(3))),
        [
            Effect::SendBroadcast {
                join_ref: "1".to_owned(),
                ref_: "2".to_owned(),
                topic: WIRE_TOPIC.to_owned(),
                event,
                payload: FramePayload::Json(Map::new()),
            },
            Effect::Resume(WaiterId(3), Outcome::Success),
        ]
    );
}

#[test]
fn fails_a_broadcast_whose_event_is_over_255_bytes_and_sends_nothing() {
    let mut harness = Harness::subscribed(SocketId(1));
    // 128 characters of two bytes each: 256 bytes.
    let event = "é".repeat(128);
    assert_eq!(
        harness.handle(broadcast_of(&event, CHANNEL, WaiterId(3))),
        [Effect::Resume(
            WaiterId(3),
            Outcome::Failure(RealtimeError::broadcast_field_too_long())
        )]
    );
}

#[test]
fn fails_a_broadcast_on_a_channel_that_is_not_subscribed_before_checking_its_event() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(broadcast_of(&"x".repeat(256), CHANNEL, WaiterId(3))),
        [not_subscribed(WaiterId(3))]
    );
}

#[test]
fn keeps_the_ref_of_a_refused_broadcast_for_the_next() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(broadcast_of(&"x".repeat(256), CHANNEL, WaiterId(3)));
    assert_eq!(
        harness.handle(broadcast(CHANNEL, WaiterId(4))),
        [send("2"), Effect::Resume(WaiterId(4), Outcome::Success)]
    );
}

/// A machine connected on socket 1 whose channel 2 of `topic` joined with
/// ref `"1"`.
fn subscribed_to(topic: &str) -> Harness {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(Event::ChannelCreated(ChannelId(2)));
    harness.handle(Event::Subscribe {
        channel: ChannelId(2),
        topic: topic.to_owned(),
        configuration: RealtimeChannelConfiguration::default(),
        waiter: WaiterId(2),
    });
    let serde_json::Value::Object(payload) = serde_json::json!({"status": "ok", "response": {}})
    else {
        unreachable!("the payload is an object");
    };
    harness.handle(Event::MessageReceived(crate::protocol::Message {
        join_ref: Some("1".to_owned()),
        ref_: Some("1".to_owned()),
        topic: format!("realtime:{topic}"),
        event: "phx_reply".to_owned(),
        payload,
    }));
    harness
}

#[test]
fn sends_a_broadcast_on_a_wire_topic_of_255_bytes() {
    // With `realtime:`, 9 bytes, the wire topic is 255 bytes.
    let topic = "t".repeat(246);
    let mut harness = subscribed_to(&topic);
    assert_eq!(
        harness.handle(broadcast(ChannelId(2), WaiterId(3))),
        [
            Effect::SendBroadcast {
                join_ref: "1".to_owned(),
                ref_: "2".to_owned(),
                topic: format!("realtime:{topic}"),
                event: "cursor".to_owned(),
                payload: FramePayload::Json(Map::new()),
            },
            Effect::Resume(WaiterId(3), Outcome::Success),
        ]
    );
}

#[test]
fn fails_a_broadcast_on_a_wire_topic_over_255_bytes_and_sends_nothing() {
    let mut harness = subscribed_to(&"t".repeat(247));
    assert_eq!(
        harness.handle(broadcast(ChannelId(2), WaiterId(3))),
        [Effect::Resume(
            WaiterId(3),
            Outcome::Failure(RealtimeError::broadcast_field_too_long())
        )]
    );
}

#[test]
fn sends_a_broadcast_of_raw_bytes() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(Event::Broadcast {
            channel: CHANNEL,
            event: "frame".to_owned(),
            payload: FramePayload::Binary(vec![1, 2]),
            waiter: WaiterId(3),
        }),
        [
            Effect::SendBroadcast {
                join_ref: "1".to_owned(),
                ref_: "2".to_owned(),
                topic: WIRE_TOPIC.to_owned(),
                event: "frame".to_owned(),
                payload: FramePayload::Binary(vec![1, 2]),
            },
            Effect::Resume(WaiterId(3), Outcome::Success),
        ]
    );
}
