//! What a channel sends: broadcasts.

use serde_json::{Map, Value, json};

use super::{CHANNEL, Harness, JOIN_TIMEOUT, TOPIC, WIRE_TOPIC, server_message};
use crate::{
    RealtimeChannelConfiguration, RealtimeChannelStatus, RealtimeError,
    machine::{ChannelId, Effect, Event, Outcome, SocketId, TimerId, WaiterId},
    protocol::FramePayload,
};
// On wasm32 the tests run in Node under wasm-bindgen-test.
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

/// A call of `broadcast` of `cursor` with an empty payload on `channel`,
/// for `waiter`.
pub(super) fn broadcast(channel: ChannelId, waiter: WaiterId) -> Event {
    broadcast_of("cursor", channel, waiter)
}

/// A call of `broadcast` of `event` with an empty payload on `channel`, for
/// `waiter`.
fn broadcast_of(event: &str, channel: ChannelId, waiter: WaiterId) -> Event {
    Event::Broadcast {
        channel,
        event: event.to_owned(),
        payload: FramePayload::Json(Map::new()),
        metadata: None,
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
        metadata: None,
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
                metadata: None,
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
        bindings: Vec::new(),
        presence: false,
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
                metadata: None,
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
fn sends_the_metadata_of_a_broadcast_in_its_frame() {
    let mut harness = Harness::subscribed(SocketId(1));
    let metadata = Some(Map::from_iter([("persist".to_owned(), Value::Bool(true))]));
    assert_eq!(
        harness.handle(Event::Broadcast {
            channel: CHANNEL,
            event: "cursor".to_owned(),
            payload: FramePayload::Json(Map::new()),
            metadata: metadata.clone(),
            waiter: WaiterId(3),
        }),
        [
            Effect::SendBroadcast {
                join_ref: "1".to_owned(),
                ref_: "2".to_owned(),
                topic: WIRE_TOPIC.to_owned(),
                event: "cursor".to_owned(),
                payload: FramePayload::Json(Map::new()),
                metadata,
            },
            Effect::Resume(WaiterId(3), Outcome::Success),
        ]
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
            metadata: None,
            waiter: WaiterId(3),
        }),
        [
            Effect::SendBroadcast {
                join_ref: "1".to_owned(),
                ref_: "2".to_owned(),
                topic: WIRE_TOPIC.to_owned(),
                event: "frame".to_owned(),
                payload: FramePayload::Binary(vec![1, 2]),
                metadata: None,
            },
            Effect::Resume(WaiterId(3), Outcome::Success),
        ]
    );
}

/// A machine connected on socket 1 whose channel under test acknowledges
/// broadcasts and joined with ref `"1"`.
pub(super) fn acknowledging() -> Harness {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(Event::Subscribe {
        channel: CHANNEL,
        topic: TOPIC.to_owned(),
        configuration: RealtimeChannelConfiguration::new().acknowledges_broadcasts(true),
        bindings: Vec::new(),
        presence: false,
        waiter: WaiterId(2),
    });
    harness.handle(server_message(
        Some("1"),
        Some("1"),
        "phx_reply",
        json!({"status": "ok", "response": {}}),
    ));
    harness
}

/// The server's reply `payload` to the push `ref_` of the channel under
/// test.
pub(super) fn push_reply(ref_: &str, payload: Value) -> Event {
    server_message(Some("1"), Some(ref_), "phx_reply", payload)
}

/// The timeout of the push `ref_` of the channel under test.
pub(super) fn push_timeout(ref_: &str) -> TimerId {
    TimerId::PushTimeout {
        channel: CHANNEL,
        ref_: ref_.to_owned(),
    }
}

#[test]
fn sends_an_acknowledged_broadcast_and_waits_for_the_reply() {
    let mut harness = acknowledging();
    assert_eq!(
        harness.handle(broadcast(CHANNEL, WaiterId(3))),
        [send("2"), Effect::Schedule(push_timeout("2"), JOIN_TIMEOUT)]
    );
}

#[test]
fn fails_an_acknowledged_broadcast_with_no_reply_in_time() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    assert_eq!(
        harness.handle(Event::TimerFired(push_timeout("2"))),
        [Effect::Resume(
            WaiterId(3),
            Outcome::Failure(RealtimeError::push_timeout())
        )]
    );
}

#[test]
fn ignores_a_reply_that_comes_after_the_timeout() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    harness.handle(Event::TimerFired(push_timeout("2")));
    assert_eq!(
        harness.handle(push_reply("2", json!({"status": "ok", "response": {}}))),
        []
    );
}

#[test]
fn ignores_the_timeout_of_a_broadcast_the_server_acknowledged() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    harness.handle(push_reply("2", json!({"status": "ok", "response": {}})));
    assert_eq!(harness.handle(Event::TimerFired(push_timeout("2"))), []);
}

#[test]
fn resumes_an_acknowledged_broadcast_once_the_server_replies_ok() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    assert_eq!(
        harness.handle(push_reply("2", json!({"status": "ok", "response": {}}))),
        [
            Effect::Resume(WaiterId(3), Outcome::Success),
            Effect::Cancel(push_timeout("2")),
        ]
    );
}

#[test]
fn fails_an_acknowledged_broadcast_with_the_reason_of_an_error_reply() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    assert_eq!(
        harness.handle(push_reply(
            "2",
            json!({"status": "error", "response": {"reason": "Unauthorized: denied"}})
        )),
        [
            Effect::Resume(
                WaiterId(3),
                Outcome::Failure(RealtimeError::ack_error("Unauthorized: denied"))
            ),
            Effect::Cancel(push_timeout("2")),
        ]
    );
}

#[test]
fn fails_an_acknowledged_broadcast_with_the_error_of_an_error_reply() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    assert_eq!(
        harness.handle(push_reply(
            "2",
            json!({"status": "error", "response": {"error": "too big", "reason": "other"}})
        )),
        [
            Effect::Resume(
                WaiterId(3),
                Outcome::Failure(RealtimeError::ack_error("too big"))
            ),
            Effect::Cancel(push_timeout("2")),
        ]
    );
}

#[test]
fn fails_an_acknowledged_broadcast_with_a_default_reason_when_the_reply_gives_none() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    assert_eq!(
        harness.handle(push_reply("2", json!({"status": "error", "response": {}}))),
        [
            Effect::Resume(
                WaiterId(3),
                Outcome::Failure(RealtimeError::ack_error("the server rejected the push"))
            ),
            Effect::Cancel(push_timeout("2")),
        ]
    );
}

#[test]
fn keeps_waiting_after_a_reply_without_a_status() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    harness.handle(push_reply("2", json!({"response": {}})));
    assert_eq!(
        harness.handle(push_reply("2", json!({"status": "ok", "response": {}}))),
        [
            Effect::Resume(WaiterId(3), Outcome::Success),
            Effect::Cancel(push_timeout("2")),
        ]
    );
}

#[test]
fn resumes_an_acknowledged_broadcast_once() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    harness.handle(push_reply("2", json!({"status": "ok", "response": {}})));
    assert_eq!(
        harness.handle(push_reply("2", json!({"status": "ok", "response": {}}))),
        []
    );
}

#[test]
fn ignores_a_reply_with_the_ref_of_a_pending_broadcast_on_another_topic() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    let Value::Object(payload) = json!({"status": "ok", "response": {}}) else {
        unreachable!("the payload is an object");
    };
    assert_eq!(
        harness.handle(Event::MessageReceived(crate::protocol::Message {
            join_ref: Some("1".to_owned()),
            ref_: Some("2".to_owned()),
            topic: "realtime:room:other".to_owned(),
            event: "phx_reply".to_owned(),
            payload,
        })),
        []
    );
}

#[test]
fn stops_waiting_for_the_reply_of_a_broadcast_whose_caller_gave_up() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    assert_eq!(
        harness.handle(Event::WaiterCancelled(WaiterId(3))),
        [
            Effect::Resume(WaiterId(3), Outcome::Cancelled),
            Effect::Cancel(push_timeout("2")),
        ]
    );
}

#[test]
fn ignores_the_reply_of_a_broadcast_whose_caller_gave_up() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    harness.handle(Event::WaiterCancelled(WaiterId(3)));
    assert_eq!(
        harness.handle(push_reply("2", json!({"status": "ok", "response": {}}))),
        []
    );
}

#[test]
fn fails_the_acknowledged_broadcasts_of_a_removed_channel_in_order() {
    let mut harness = acknowledging();
    for waiter in 3..=11 {
        harness.handle(broadcast(CHANNEL, WaiterId(waiter)));
    }
    let effects = harness.handle(Event::RemoveChannel {
        channel: CHANNEL,
        waiter: WaiterId(12),
    });
    let mut expected: Vec<_> = (3..=11)
        .flat_map(|waiter| {
            [
                Effect::Resume(
                    WaiterId(waiter),
                    Outcome::Failure(RealtimeError::channel_removed()),
                ),
                Effect::Cancel(push_timeout(&(waiter - 1).to_string())),
            ]
        })
        .collect();
    expected.extend([
        super::leave("1", "11"),
        super::channel_status(RealtimeChannelStatus::Unsubscribing),
        Effect::Schedule(super::leave_timeout("11"), JOIN_TIMEOUT),
    ]);
    assert_eq!(effects, expected);
}

#[test]
fn fails_the_acknowledged_broadcasts_of_a_channel_the_server_reports_an_error_on() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    assert_eq!(
        harness.handle(server_message(Some("1"), Some("1"), "phx_error", json!({}))),
        [
            Effect::Resume(
                WaiterId(3),
                Outcome::Failure(RealtimeError::channel_error())
            ),
            Effect::Cancel(push_timeout("2")),
            super::channel_status(RealtimeChannelStatus::Resubscribing {
                attempt: 1,
                retry_in: std::time::Duration::from_secs(1),
                last_error: RealtimeError::channel_error(),
            }),
            Effect::Schedule(super::REJOIN, std::time::Duration::from_secs(1)),
        ]
    );
}

#[test]
fn fails_the_acknowledged_broadcasts_of_a_subscribed_channel_the_server_closes() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    let closed = RealtimeError::channel_closed_by_server();
    assert_eq!(
        harness.handle(server_message(Some("1"), Some("1"), "phx_close", json!({}))),
        [
            Effect::Resume(WaiterId(3), Outcome::Failure(closed)),
            Effect::Cancel(push_timeout("2")),
            super::channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::FinishChannel(CHANNEL),
        ]
    );
}

#[test]
fn fails_the_acknowledged_broadcasts_of_a_leaving_channel_the_server_closes() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    harness.handle(super::unsubscribe(WaiterId(4)));
    let closed = RealtimeError::channel_closed_by_server();
    assert_eq!(
        harness.handle(server_message(Some("1"), Some("3"), "phx_close", json!({}))),
        [
            Effect::Resume(WaiterId(4), Outcome::Success),
            Effect::Resume(WaiterId(3), Outcome::Failure(closed)),
            Effect::Cancel(push_timeout("2")),
            super::channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::Cancel(super::leave_timeout("3")),
        ]
    );
}

#[test]
fn fails_the_acknowledged_broadcasts_of_a_channel_whose_leave_times_out() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    harness.handle(super::unsubscribe(WaiterId(4)));
    assert_eq!(
        harness.handle(Event::TimerFired(super::leave_timeout("3"))),
        [
            Effect::Resume(WaiterId(4), Outcome::Success),
            not_subscribed(WaiterId(3)),
            Effect::Cancel(push_timeout("2")),
            super::channel_status(RealtimeChannelStatus::Unsubscribed),
        ]
    );
}

/// The socket closing with no code and no reason.
fn socket_closed() -> Event {
    Event::SocketClosed {
        code: None,
        reason: None,
    }
}

/// The effects of the client on [`socket_closed`], before those of its
/// channels.
fn lost_socket() -> Vec<Effect> {
    vec![
        Effect::PublishClientStatus(crate::RealtimeClientStatus::Reconnecting {
            attempt: 1,
            retry_in: std::time::Duration::from_millis(500),
            last_error: RealtimeError::socket_closed(None, None),
        }),
        Effect::StopSocketLoops,
        Effect::Schedule(TimerId::Reconnect, std::time::Duration::from_millis(500)),
        Effect::Cancel(TimerId::Heartbeat),
    ]
}

#[test]
fn fails_the_acknowledged_broadcasts_of_a_subscribed_channel_that_loses_its_socket() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    let mut expected = lost_socket();
    expected.extend([
        Effect::Resume(
            WaiterId(3),
            Outcome::Failure(RealtimeError::not_connected()),
        ),
        Effect::Cancel(push_timeout("2")),
        super::channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
    ]);
    assert_eq!(harness.handle(socket_closed()), expected);
}

#[test]
fn fails_the_acknowledged_broadcasts_of_a_leaving_channel_that_loses_its_socket() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    harness.handle(super::unsubscribe(WaiterId(4)));
    let mut expected = lost_socket();
    expected.extend([
        Effect::Resume(WaiterId(4), Outcome::Success),
        Effect::Resume(
            WaiterId(3),
            Outcome::Failure(RealtimeError::not_connected()),
        ),
        Effect::Cancel(push_timeout("2")),
        super::channel_status(RealtimeChannelStatus::Unsubscribed),
        Effect::Cancel(super::leave_timeout("3")),
    ]);
    assert_eq!(harness.handle(socket_closed()), expected);
}

#[test]
fn fails_the_acknowledged_broadcasts_of_a_subscribed_channel_on_a_disconnect() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    let mut expected = disconnected();
    expected.extend([
        Effect::Resume(
            WaiterId(3),
            Outcome::Failure(RealtimeError::not_connected()),
        ),
        Effect::Cancel(push_timeout("2")),
        super::channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
    ]);
    assert_eq!(harness.handle(super::disconnect()), expected);
}

#[test]
fn fails_the_acknowledged_broadcasts_of_a_leaving_channel_on_a_disconnect() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    harness.handle(super::unsubscribe(WaiterId(4)));
    let mut expected = disconnected();
    expected.extend([
        Effect::Resume(WaiterId(4), Outcome::Success),
        Effect::Resume(
            WaiterId(3),
            Outcome::Failure(RealtimeError::not_connected()),
        ),
        Effect::Cancel(push_timeout("2")),
        super::channel_status(RealtimeChannelStatus::Unsubscribed),
        Effect::Cancel(super::leave_timeout("3")),
    ]);
    assert_eq!(harness.handle(super::disconnect()), expected);
}

/// The effects of the client on [`super::disconnect`], before those of its
/// channels.
fn disconnected() -> Vec<Effect> {
    vec![
        Effect::PublishClientStatus(crate::RealtimeClientStatus::Disconnected(None)),
        Effect::CancelAllTasks,
        Effect::CloseSocket {
            socket: SocketId(1),
            code: None,
            reason: "Client disconnect".to_owned(),
        },
        Effect::Cancel(TimerId::Heartbeat),
    ]
}
