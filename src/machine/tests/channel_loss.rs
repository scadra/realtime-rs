//! The end of a join: the server's `phx_close` and `phx_error`, a socket
//! that went away, and a disconnect.

use super::*;

// On wasm32 the tests run in Node and in Chrome under wasm-bindgen-test.
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

/// The status of a channel that waits for the socket to send attempt 1.
fn subscribing() -> Effect {
    channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 })
}

/// The disconnect of the caller, with the defaults.
fn disconnect() -> Event {
    Event::DisconnectRequested {
        code: None,
        reason: None,
    }
}

#[test]
fn waits_for_the_next_socket_when_a_subscribed_channel_loses_it() {
    let mut harness = Harness::subscribed(SocketId(1));
    let dropped = RealtimeError::socket_closed(None, None);
    assert_eq!(
        harness.handle(Event::SocketClosed {
            code: None,
            reason: None,
        }),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Reconnecting {
                attempt: 1,
                retry_in: Duration::from_millis(500),
                last_error: dropped,
            }),
            Effect::StopSocketLoops,
            Effect::Schedule(TimerId::Reconnect, Duration::from_millis(500)),
            Effect::Cancel(TimerId::Heartbeat),
            subscribing(),
        ]
    );
}

#[test]
fn joins_again_once_the_socket_reconnects() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(Event::SocketClosed {
        code: None,
        reason: None,
    });
    harness.handle(Event::TimerFired(TimerId::Reconnect));
    assert_eq!(
        harness.handle(Event::SocketOpened(SocketId(2))),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Connected),
            Effect::InstallSocket(SocketId(2)),
            Effect::Schedule(TimerId::Heartbeat, HEARTBEAT_INTERVAL),
            join("2"),
            schedule_join_timeout("2"),
        ]
    );
}

#[test]
fn stops_the_timeout_of_a_join_whose_socket_went_away() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe(WaiterId(2)));
    assert_eq!(
        harness.handle(Event::SocketClosed {
            code: None,
            reason: None,
        }),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Reconnecting {
                attempt: 1,
                retry_in: Duration::from_millis(500),
                last_error: RealtimeError::socket_closed(None, None),
            }),
            Effect::StopSocketLoops,
            Effect::Schedule(TimerId::Reconnect, Duration::from_millis(500)),
            Effect::Cancel(TimerId::Heartbeat),
            cancel_join_timeout("1"),
        ]
    );
}

#[test]
fn fails_a_subscribe_when_the_server_stops_the_client() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe(WaiterId(2)));
    let closed = RealtimeError::socket_closed(Some(4001), Some("bye"));
    assert_eq!(
        harness.handle(Event::SocketClosed {
            code: Some(4001),
            reason: Some("bye".to_owned()),
        }),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Disconnected(Some(closed.clone()))),
            Effect::StopSocketLoops,
            Effect::Cancel(TimerId::Heartbeat),
            cancel_join_timeout("1"),
            Effect::Resume(WaiterId(2), Outcome::Failure(closed.clone())),
            channel_status(RealtimeChannelStatus::Failed(closed)),
        ]
    );
}

#[test]
fn fails_a_subscribe_whose_connect_is_refused() {
    let mut harness = Harness::new();
    harness.handle(subscribe(WaiterId(1)));
    let refused = RealtimeError::upgrade_failed(401);
    assert_eq!(
        harness.handle(Event::SocketOpenFailed(refused.clone())),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Disconnected(Some(refused.clone()))),
            Effect::Resume(WaiterId(1), Outcome::Failure(refused.clone())),
            channel_status(RealtimeChannelStatus::Failed(refused)),
        ]
    );
}

#[test]
fn waits_and_connects_again_when_the_connect_of_a_subscribe_fails() {
    let mut harness = Harness::new();
    harness.handle(subscribe(WaiterId(1)));
    let not_connected = RealtimeError::not_connected();
    assert_eq!(
        harness.handle(Event::SocketOpenFailed(lost())),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Disconnected(Some(lost()))),
            channel_status(RealtimeChannelStatus::Resubscribing {
                attempt: 1,
                retry_in: Duration::from_secs(1),
                last_error: not_connected,
            }),
            Effect::Schedule(REJOIN, Duration::from_secs(1)),
        ]
    );
    assert_eq!(
        harness.handle(Event::TimerFired(REJOIN)),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 2 }),
            Effect::PublishClientStatus(RealtimeClientStatus::Connecting { attempt: 1 }),
            Effect::OpenSocket,
        ]
    );
}

#[test]
fn joins_again_when_the_server_reports_an_error_on_a_subscribed_channel() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(server_message(Some("1"), Some("1"), "phx_error", json!({}))),
        [
            channel_status(RealtimeChannelStatus::Resubscribing {
                attempt: 1,
                retry_in: Duration::from_secs(1),
                last_error: RealtimeError::channel_error(),
            }),
            Effect::Schedule(REJOIN, Duration::from_secs(1)),
        ]
    );
}

#[test]
fn unsubscribes_a_subscribed_channel_that_the_server_closed() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(server_message(Some("1"), Some("1"), "phx_close", json!({}))),
        [channel_status(RealtimeChannelStatus::Unsubscribed)]
    );
}

#[test]
fn fails_a_join_that_the_server_closed() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe(WaiterId(2)));
    let closed = RealtimeError::channel_closed_by_server();
    assert_eq!(
        harness.handle(server_message(Some("1"), Some("1"), "phx_close", json!({}))),
        [
            Effect::Resume(WaiterId(2), Outcome::Failure(closed.clone())),
            channel_status(RealtimeChannelStatus::Failed(closed)),
            cancel_join_timeout("1"),
        ]
    );
}

#[test]
fn ignores_a_close_for_an_older_join() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(server_message(Some("7"), Some("7"), "phx_close", json!({}))),
        []
    );
}

#[test]
fn keeps_a_subscribed_channel_for_the_next_connect_on_a_disconnect() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(disconnect()),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Disconnected(None)),
            Effect::CancelAllTasks,
            Effect::CloseSocket {
                socket: SocketId(1),
                code: None,
                reason: "Client disconnect".to_owned(),
            },
            Effect::Cancel(TimerId::Heartbeat),
            subscribing(),
        ]
    );
    harness.handle(connect(WaiterId(3)));
    assert_eq!(
        harness.handle(Event::SocketOpened(SocketId(2))),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Connected),
            Effect::InstallSocket(SocketId(2)),
            Effect::Schedule(TimerId::Heartbeat, HEARTBEAT_INTERVAL),
            Effect::Resume(WaiterId(3), Outcome::Success),
            join("1"),
            schedule_join_timeout("1"),
        ]
    );
}

#[test]
fn fails_a_first_join_on_a_disconnect() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe(WaiterId(2)));
    let interrupted = RealtimeError::disconnected_while_subscribing();
    assert_eq!(
        harness.handle(disconnect()),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Disconnected(None)),
            Effect::CancelAllTasks,
            Effect::CloseSocket {
                socket: SocketId(1),
                code: None,
                reason: "Client disconnect".to_owned(),
            },
            Effect::Cancel(TimerId::Heartbeat),
            Effect::Resume(WaiterId(2), Outcome::Failure(interrupted)),
            channel_status(RealtimeChannelStatus::Unsubscribed),
            cancel_join_timeout("1"),
        ]
    );
}

#[test]
fn waits_for_the_next_socket_when_a_heartbeat_has_no_reply() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(Event::TimerFired(TimerId::Heartbeat));
    assert_eq!(
        harness.handle(Event::TimerFired(TimerId::Heartbeat)),
        [
            Effect::PublishHeartbeat(crate::HeartbeatEvent::TimedOut),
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
            subscribing(),
        ]
    );
}

#[test]
fn counts_the_next_attempt_when_a_join_waiting_to_retry_loses_the_socket() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe(WaiterId(2)));
    harness.handle(Event::TimerFired(join_timeout("1")));
    assert_eq!(
        harness.handle(Event::SocketClosed {
            code: None,
            reason: None,
        }),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Reconnecting {
                attempt: 1,
                retry_in: Duration::from_millis(500),
                last_error: RealtimeError::socket_closed(None, None),
            }),
            Effect::StopSocketLoops,
            Effect::Schedule(TimerId::Reconnect, Duration::from_millis(500)),
            Effect::Cancel(TimerId::Heartbeat),
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 2 }),
            Effect::Cancel(REJOIN),
        ]
    );
}

#[test]
fn keeps_a_rejoin_with_its_next_attempt_on_a_disconnect() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(server_message(Some("1"), Some("1"), "phx_error", json!({})));
    assert_eq!(
        harness.handle(disconnect()),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Disconnected(None)),
            Effect::CancelAllTasks,
            Effect::CloseSocket {
                socket: SocketId(1),
                code: None,
                reason: "Client disconnect".to_owned(),
            },
            Effect::Cancel(TimerId::Heartbeat),
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 2 }),
            Effect::Cancel(REJOIN),
        ]
    );
}

#[test]
fn keeps_a_channel_that_lost_its_socket_for_the_next_connect_on_a_disconnect() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(Event::SocketClosed {
        code: None,
        reason: None,
    });
    assert_eq!(
        harness.handle(disconnect()),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Disconnected(None)),
            Effect::CancelAllTasks,
        ]
    );
}

#[test]
fn keeps_a_subscribed_channel_through_two_disconnects() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(disconnect());
    assert_eq!(harness.handle(disconnect()), [Effect::CancelAllTasks]);
}

#[test]
fn connects_again_on_a_subscribe_after_a_disconnect() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(disconnect());
    assert_eq!(
        harness.handle(subscribe(WaiterId(3))),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Connecting { attempt: 1 }),
            Effect::OpenSocket,
        ]
    );
}

#[test]
fn keeps_a_subscribed_channel_without_callers_when_the_server_stops_the_client() {
    let mut harness = Harness::subscribed(SocketId(1));
    let closed = RealtimeError::socket_closed(Some(4001), None);
    assert_eq!(
        harness.handle(Event::SocketClosed {
            code: Some(4001),
            reason: None,
        }),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Disconnected(Some(closed))),
            Effect::StopSocketLoops,
            Effect::Cancel(TimerId::Heartbeat),
            subscribing(),
        ]
    );
}

#[test]
fn unsubscribes_a_failed_channel_that_the_server_closed() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe(WaiterId(2)));
    harness.handle(reply("1", "error", json!({"reason": "Unauthorized: no"})));
    assert_eq!(
        harness.handle(server_message(None, None, "phx_close", json!({}))),
        [channel_status(RealtimeChannelStatus::Unsubscribed)]
    );
}

#[test]
fn ignores_an_error_on_a_channel_that_waits_for_the_socket() {
    let mut harness = Harness::new();
    harness.handle(subscribe(WaiterId(1)));
    assert_eq!(
        harness.handle(server_message(None, None, "phx_error", json!({}))),
        []
    );
}

#[test]
fn fails_a_new_first_join_on_a_disconnect_after_a_rejoin_failed() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(Event::SocketClosed {
        code: None,
        reason: None,
    });
    harness.handle(Event::TimerFired(TimerId::Reconnect));
    harness.handle(Event::SocketOpened(SocketId(2)));
    harness.handle(server_message(Some("2"), Some("2"), "phx_close", json!({})));
    harness.handle(subscribe(WaiterId(3)));
    let interrupted = RealtimeError::disconnected_while_subscribing();
    assert_eq!(
        harness.handle(disconnect()),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Disconnected(None)),
            Effect::CancelAllTasks,
            Effect::CloseSocket {
                socket: SocketId(2),
                code: None,
                reason: "Client disconnect".to_owned(),
            },
            Effect::Cancel(TimerId::Heartbeat),
            Effect::Resume(WaiterId(3), Outcome::Failure(interrupted)),
            channel_status(RealtimeChannelStatus::Unsubscribed),
            cancel_join_timeout("3"),
        ]
    );
}
