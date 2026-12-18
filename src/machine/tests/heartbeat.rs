//! The heartbeat: one per interval while connected, and a dead socket found
//! when a heartbeat has no reply by the next one.

use serde_json::{Map, Value, json};

use super::*;
use crate::{HeartbeatEvent, protocol::Message};

// On wasm32 the tests run in Node under wasm-bindgen-test.
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

/// The heartbeat with `ref_`.
fn heartbeat(ref_: &str) -> Message {
    Message {
        join_ref: None,
        ref_: Some(ref_.to_owned()),
        topic: "phoenix".to_owned(),
        event: "heartbeat".to_owned(),
        payload: Map::new(),
    }
}

/// The server's reply on `topic` to the message with `ref_`, with `status`.
fn reply(topic: &str, ref_: &str, status: &str) -> Event {
    let Value::Object(payload) = json!({"status": status, "response": {}}) else {
        unreachable!("the payload is a JSON object");
    };
    Event::MessageReceived(Message {
        join_ref: None,
        ref_: Some(ref_.to_owned()),
        topic: topic.to_owned(),
        event: "phx_reply".to_owned(),
        payload,
    })
}

/// The effects of sending the heartbeat with `ref_`.
fn sent(ref_: &str) -> Vec<Effect> {
    vec![
        Effect::Send(heartbeat(ref_)),
        Effect::PublishHeartbeat(HeartbeatEvent::Sent),
        Effect::Schedule(TimerId::Heartbeat, HEARTBEAT_INTERVAL),
    ]
}

#[test]
fn sends_a_heartbeat_when_the_timer_fires() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(Event::TimerFired(TimerId::Heartbeat)),
        sent("1")
    );
}

#[test]
fn reports_the_latency_of_an_acknowledged_heartbeat() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(Event::TimerFired(TimerId::Heartbeat));
    harness.advance(Duration::from_millis(120));
    assert_eq!(
        harness.handle(reply("phoenix", "1", "ok")),
        [Effect::PublishHeartbeat(HeartbeatEvent::Acknowledged {
            latency: Duration::from_millis(120),
        })]
    );
}

/// As in supabase-swift: any reply proves the socket is alive.
#[test]
fn acknowledges_a_heartbeat_with_a_reply_of_any_status() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(Event::TimerFired(TimerId::Heartbeat));
    assert_eq!(
        harness.handle(reply("phoenix", "1", "error")),
        [Effect::PublishHeartbeat(HeartbeatEvent::Acknowledged {
            latency: Duration::ZERO,
        })]
    );
}

#[test]
fn ignores_a_reply_with_another_ref() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(Event::TimerFired(TimerId::Heartbeat));
    assert_eq!(harness.handle(reply("phoenix", "7", "ok")), []);
}

#[test]
fn ignores_a_reply_on_another_topic() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(Event::TimerFired(TimerId::Heartbeat));
    assert_eq!(harness.handle(reply("realtime:room", "1", "ok")), []);
}

#[test]
fn sends_the_next_heartbeat_with_a_new_ref_once_the_last_is_acknowledged() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(Event::TimerFired(TimerId::Heartbeat));
    harness.handle(reply("phoenix", "1", "ok"));
    assert_eq!(
        harness.handle(Event::TimerFired(TimerId::Heartbeat)),
        sent("2")
    );
}

#[test]
fn closes_the_socket_and_reconnects_when_a_heartbeat_has_no_reply_by_the_next_one() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(Event::TimerFired(TimerId::Heartbeat));
    assert_eq!(
        harness.handle(Event::TimerFired(TimerId::Heartbeat)),
        [
            Effect::PublishHeartbeat(HeartbeatEvent::TimedOut),
            Effect::PublishClientStatus(RealtimeClientStatus::Reconnecting {
                attempt: 1,
                retry_in: Duration::from_millis(500),
                last_error: RealtimeError::heartbeat_timeout(),
            }),
            Effect::CloseSocket {
                socket: SocketId(1),
                code: Some(1001),
                reason: "error: heartbeat timeout".to_owned(),
            },
            Effect::StopSocketLoops,
            Effect::Schedule(TimerId::Reconnect, Duration::from_millis(500)),
            Effect::Cancel(TimerId::Heartbeat),
        ]
    );
}

#[test]
fn sends_no_heartbeat_when_not_connected() {
    let mut harness = Harness::new();
    assert_eq!(harness.handle(Event::TimerFired(TimerId::Heartbeat)), []);
}

#[test]
fn forgets_the_pending_heartbeat_of_a_socket_that_closed() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(Event::TimerFired(TimerId::Heartbeat));
    harness.handle(Event::SocketClosed {
        code: None,
        reason: None,
    });
    harness.handle(connect(WaiterId(2)));
    harness.handle(Event::SocketOpened(SocketId(2)));
    assert_eq!(
        harness.handle(Event::TimerFired(TimerId::Heartbeat)),
        sent("2")
    );
}

#[test]
fn counts_refs_from_one_again_after_a_disconnect() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(Event::TimerFired(TimerId::Heartbeat));
    harness.handle(Event::DisconnectRequested {
        code: None,
        reason: None,
    });
    harness.handle(connect(WaiterId(2)));
    harness.handle(Event::SocketOpened(SocketId(2)));
    assert_eq!(
        harness.handle(Event::TimerFired(TimerId::Heartbeat)),
        sent("1")
    );
}
