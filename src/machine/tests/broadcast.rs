//! Broadcasts the server sends to a channel.

use serde_json::{Map, Value, json};

use super::{CHANNEL, Harness, server_message};
use crate::{
    BroadcastMessage, BroadcastPayload,
    machine::{Delivery, Effect, Event, SocketId},
    protocol::{DecodedBroadcast, FramePayload},
};
// On wasm32 the tests run in Node under wasm-bindgen-test.
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

/// The delivery to the channel under test of a broadcast of `event` with
/// `payload`.
fn delivery(event: &str, payload: Value) -> Effect {
    Effect::Deliver(
        CHANNEL,
        Delivery::Broadcast(BroadcastMessage {
            event: event.to_owned(),
            payload: BroadcastPayload::Json(payload),
            replayed: false,
        }),
    )
}

#[test]
fn delivers_a_broadcast_to_the_channel_of_its_topic() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(server_message(
            None,
            None,
            "broadcast",
            json!({"type": "broadcast", "event": "cursor", "payload": {"x": 1}}),
        )),
        [delivery("cursor", json!({"x": 1}))]
    );
}

#[test]
fn marks_a_broadcast_the_server_replayed() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(server_message(
            None,
            None,
            "broadcast",
            json!({
                "type": "broadcast",
                "event": "cursor",
                "payload": {"x": 1},
                "meta": {"replayed": true, "id": "a"},
            }),
        )),
        [Effect::Deliver(
            CHANNEL,
            Delivery::Broadcast(BroadcastMessage {
                event: "cursor".to_owned(),
                payload: BroadcastPayload::Json(json!({"x": 1})),
                replayed: true,
            })
        )]
    );
}

#[test]
fn does_not_mark_a_broadcast_whose_replayed_is_not_a_bool() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(server_message(
            None,
            None,
            "broadcast",
            json!({
                "type": "broadcast",
                "event": "cursor",
                "payload": {"x": 1},
                "meta": {"replayed": "yes"},
            }),
        )),
        [delivery("cursor", json!({"x": 1}))]
    );
}

#[test]
fn delivers_a_broadcast_with_no_payload_as_null() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(server_message(
            None,
            None,
            "broadcast",
            json!({"event": "ping"})
        )),
        [delivery("ping", Value::Null)]
    );
}

#[test]
fn delivers_a_broadcast_to_a_channel_that_has_not_joined_yet() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(super::subscribe(crate::machine::WaiterId(2)));
    assert_eq!(
        harness.handle(server_message(
            None,
            None,
            "broadcast",
            json!({"event": "cursor", "payload": {}})
        )),
        [delivery("cursor", json!({}))]
    );
}

#[test]
fn drops_a_broadcast_without_an_event() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(server_message(
            None,
            None,
            "broadcast",
            json!({"payload": {}})
        )),
        []
    );
}

#[test]
fn drops_a_broadcast_whose_event_is_not_a_string() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(server_message(
            None,
            None,
            "broadcast",
            json!({"event": 1, "payload": {}})
        )),
        []
    );
}

#[test]
fn drops_a_broadcast_for_a_topic_without_a_channel() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(server_message(
            None,
            None,
            "broadcast",
            json!({"event": "cursor", "payload": {}})
        )),
        []
    );
}

/// A binary broadcast of `event` on `topic`, with `payload`.
fn binary_broadcast(topic: &str, event: &str, payload: Value) -> Event {
    let Value::Object(payload) = payload else {
        unreachable!("the payload is an object");
    };
    Event::BinaryBroadcastReceived(DecodedBroadcast {
        topic: topic.to_owned(),
        event: event.to_owned(),
        payload: FramePayload::Json(payload),
        meta: None,
    })
}

#[test]
fn delivers_a_binary_broadcast_to_the_channel_of_its_topic() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(binary_broadcast(
            super::WIRE_TOPIC,
            "cursor",
            json!({"x": 1})
        )),
        [delivery("cursor", json!({"x": 1}))]
    );
}

#[test]
fn drops_a_binary_broadcast_for_a_topic_without_a_channel() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(binary_broadcast("realtime:other", "cursor", json!({}))),
        []
    );
}

#[test]
fn marks_a_binary_broadcast_the_server_replayed() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(Event::BinaryBroadcastReceived(DecodedBroadcast {
            topic: super::WIRE_TOPIC.to_owned(),
            event: "frame".to_owned(),
            payload: FramePayload::Binary(vec![1]),
            meta: Some(Map::from_iter([("replayed".to_owned(), Value::Bool(true))])),
        })),
        [Effect::Deliver(
            CHANNEL,
            Delivery::Broadcast(BroadcastMessage {
                event: "frame".to_owned(),
                payload: BroadcastPayload::Binary(vec![1]),
                replayed: true,
            })
        )]
    );
}

#[test]
fn delivers_the_raw_bytes_of_a_binary_broadcast() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(Event::BinaryBroadcastReceived(DecodedBroadcast {
            topic: super::WIRE_TOPIC.to_owned(),
            event: "frame".to_owned(),
            payload: FramePayload::Binary(vec![1, 2, 3]),
            meta: None,
        })),
        [Effect::Deliver(
            CHANNEL,
            Delivery::Broadcast(BroadcastMessage {
                event: "frame".to_owned(),
                payload: BroadcastPayload::Binary(vec![1, 2, 3]),
                replayed: false,
            })
        )]
    );
}
