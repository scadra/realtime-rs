//! The removal of a channel, the channel the server closes, and the
//! disconnect once no channel is left.

use super::*;

// On wasm32 the tests run in Node and in Chrome under wasm-bindgen-test.
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

/// A second channel of the client under test.
const OTHER: ChannelId = ChannelId(2);

/// A machine whose subscribed channel sent the leave `"2"` of its removal,
/// for `WaiterId(3)`.
fn removing() -> Harness {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(remove(WaiterId(3))),
        [
            leave("1", "2"),
            channel_status(RealtimeChannelStatus::Unsubscribing),
            Effect::Schedule(leave_timeout("2"), JOIN_TIMEOUT),
        ]
    );
    harness
}

/// The removed channel's effects once its leave ended: its caller returns,
/// and the channel is unsubscribed and finished.
fn removed() -> [Effect; 3] {
    [
        Effect::Resume(WaiterId(3), Outcome::Success),
        channel_status(RealtimeChannelStatus::Unsubscribed),
        Effect::Cancel(leave_timeout("2")),
    ]
}

/// The disconnect of a client that had no channel left for a while.
fn idle_disconnect(socket: SocketId) -> [Effect; 4] {
    [
        Effect::PublishClientStatus(RealtimeClientStatus::Disconnected(None)),
        Effect::CancelAllTasks,
        Effect::CloseSocket {
            socket,
            code: None,
            reason: "Client disconnect".to_owned(),
        },
        Effect::Cancel(TimerId::Heartbeat),
    ]
}

#[test]
fn removes_a_subscribed_channel_once_the_server_closes_it() {
    let mut harness = removing();
    let mut expected = removed().to_vec();
    expected.extend([
        Effect::FinishChannel(CHANNEL),
        Effect::Schedule(TimerId::IdleDisconnect, IDLE_DISCONNECT),
    ]);
    assert_eq!(
        harness.handle(server_message(Some("1"), Some("2"), "phx_close", json!({}))),
        expected
    );
}

#[test]
fn removes_a_channel_once_its_leave_times_out() {
    let mut harness = removing();
    assert_eq!(
        harness.handle(Event::TimerFired(leave_timeout("2"))),
        [
            Effect::Resume(WaiterId(3), Outcome::Success),
            channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::FinishChannel(CHANNEL),
            Effect::Schedule(TimerId::IdleDisconnect, IDLE_DISCONNECT),
        ]
    );
}

#[test]
fn removes_a_channel_that_never_joined_at_once() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(remove(WaiterId(2))),
        [
            Effect::Resume(WaiterId(2), Outcome::Success),
            Effect::Schedule(TimerId::IdleDisconnect, IDLE_DISCONNECT),
        ]
    );
}

#[test]
fn fails_the_subscribe_and_leaves_the_join_in_flight_of_a_removed_channel() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe(WaiterId(2)));
    assert_eq!(
        harness.handle(remove(WaiterId(3))),
        [
            leave("1", "2"),
            Effect::Resume(
                WaiterId(2),
                Outcome::Failure(RealtimeError::channel_removed())
            ),
            channel_status(RealtimeChannelStatus::Unsubscribing),
            cancel_join_timeout("1"),
            Effect::Schedule(leave_timeout("2"), JOIN_TIMEOUT),
        ]
    );
}

#[test]
fn removes_a_channel_that_waits_for_the_socket_at_once() {
    let mut harness = Harness::new();
    harness.handle(subscribe(WaiterId(1)));
    assert_eq!(
        harness.handle(remove(WaiterId(2))),
        [
            Effect::Resume(
                WaiterId(1),
                Outcome::Failure(RealtimeError::channel_removed())
            ),
            channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::Resume(WaiterId(2), Outcome::Success),
            Effect::FinishChannel(CHANNEL),
            Effect::Schedule(TimerId::IdleDisconnect, IDLE_DISCONNECT),
        ]
    );
}

#[test]
fn fails_a_subscribe_on_a_channel_being_removed() {
    let mut harness = removing();
    assert_eq!(
        harness.handle(subscribe(WaiterId(4))),
        [Effect::Resume(
            WaiterId(4),
            Outcome::Failure(RealtimeError::channel_removed())
        )]
    );
}

#[test]
fn fails_a_subscribe_on_a_removed_channel() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(remove(WaiterId(2)));
    assert_eq!(
        harness.handle(subscribe(WaiterId(3))),
        [Effect::Resume(
            WaiterId(3),
            Outcome::Failure(RealtimeError::channel_removed())
        )]
    );
}

#[test]
fn disconnects_once_no_channel_was_left_for_a_while() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(remove(WaiterId(2)));
    assert_eq!(
        harness.handle(Event::TimerFired(TimerId::IdleDisconnect)),
        idle_disconnect(SocketId(1))
    );
}

#[test]
fn disconnects_at_once_when_the_last_channel_goes_without_a_wait() {
    let mut harness = Harness::with_idle_disconnect(Duration::ZERO);
    harness.handle(connect(WaiterId(1)));
    harness.handle(Event::SocketOpened(SocketId(1)));
    let mut expected = vec![Effect::Resume(WaiterId(2), Outcome::Success)];
    expected.extend(idle_disconnect(SocketId(1)));
    assert_eq!(harness.handle(remove(WaiterId(2))), expected);
}

#[test]
fn keeps_the_socket_while_the_client_has_another_channel() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(Event::ChannelCreated(OTHER));
    assert_eq!(
        harness.handle(remove(WaiterId(2))),
        [Effect::Resume(WaiterId(2), Outcome::Success)]
    );
}

#[test]
fn schedules_no_disconnect_for_a_disconnected_client() {
    let mut harness = Harness::new();
    assert_eq!(
        harness.handle(remove(WaiterId(1))),
        [Effect::Resume(WaiterId(1), Outcome::Success)]
    );
}

/// The subscribe of `waiter` on the second channel, of the same topic as
/// the channel under test.
fn subscribe_other(waiter: WaiterId) -> Event {
    Event::Subscribe {
        channel: OTHER,
        topic: TOPIC.to_owned(),
        configuration: RealtimeChannelConfiguration::default(),
        bindings: Vec::new(),
        presence: false,
        waiter,
    }
}

#[test]
fn stops_the_idle_disconnect_on_a_subscribe() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(remove(WaiterId(2)));
    harness.handle(Event::ChannelCreated(OTHER));
    assert_eq!(
        harness.handle(subscribe_other(WaiterId(3))),
        [
            Effect::Cancel(TimerId::IdleDisconnect),
            Effect::PublishChannelStatus(OTHER, RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join("1"),
            Effect::Schedule(
                TimerId::JoinTimeout {
                    channel: OTHER,
                    ref_: "1".to_owned(),
                },
                JOIN_TIMEOUT
            ),
        ]
    );
}

#[test]
fn forgets_the_idle_disconnect_on_a_disconnect() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(remove(WaiterId(2)));
    harness.handle(Event::DisconnectRequested {
        code: None,
        reason: None,
    });
    harness.handle(Event::ChannelCreated(OTHER));
    assert_eq!(
        harness.handle(subscribe_other(WaiterId(3))),
        [
            Effect::PublishChannelStatus(OTHER, RealtimeChannelStatus::Subscribing { attempt: 1 }),
            Effect::PublishClientStatus(RealtimeClientStatus::Connecting { attempt: 1 }),
            Effect::OpenSocket,
        ]
    );
}

#[test]
fn ends_the_removal_on_a_disconnect() {
    let mut harness = removing();
    let mut expected = vec![
        Effect::PublishClientStatus(RealtimeClientStatus::Disconnected(None)),
        Effect::CancelAllTasks,
        Effect::CloseSocket {
            socket: SocketId(1),
            code: None,
            reason: "Client disconnect".to_owned(),
        },
        Effect::Cancel(TimerId::Heartbeat),
    ];
    expected.extend(removed());
    expected.push(Effect::FinishChannel(CHANNEL));
    assert_eq!(
        harness.handle(Event::DisconnectRequested {
            code: None,
            reason: None,
        }),
        expected
    );
}

#[test]
fn ends_the_removal_once_the_socket_is_lost() {
    let mut harness = removing();
    let mut expected = vec![
        Effect::PublishClientStatus(RealtimeClientStatus::Reconnecting {
            attempt: 1,
            retry_in: Duration::from_millis(500),
            last_error: RealtimeError::socket_closed(None, None),
        }),
        Effect::StopSocketLoops,
        Effect::Schedule(TimerId::Reconnect, Duration::from_millis(500)),
        Effect::Cancel(TimerId::Heartbeat),
    ];
    expected.extend(removed());
    expected.extend([
        Effect::FinishChannel(CHANNEL),
        Effect::Schedule(TimerId::IdleDisconnect, IDLE_DISCONNECT),
    ]);
    assert_eq!(
        harness.handle(Event::SocketClosed {
            code: None,
            reason: None,
        }),
        expected
    );
}

#[test]
fn drops_a_subscribed_channel_that_the_server_closed() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(server_message(Some("1"), Some("1"), "phx_close", json!({}))),
        [
            channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::FinishChannel(CHANNEL),
        ]
    );
}

#[test]
fn fails_a_subscribe_on_a_channel_that_the_server_closed() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(server_message(Some("1"), Some("1"), "phx_close", json!({})));
    assert_eq!(
        harness.handle(subscribe(WaiterId(3))),
        [Effect::Resume(
            WaiterId(3),
            Outcome::Failure(RealtimeError::channel_removed())
        )]
    );
}

#[test]
fn routes_a_message_without_a_join_ref_past_a_channel_being_removed() {
    let mut harness = removing();
    harness.handle(Event::ChannelCreated(OTHER));
    harness.handle(subscribe_other(WaiterId(4)));
    assert_eq!(
        harness.handle(server_message(None, None, "phx_error", json!({}))),
        [
            Effect::PublishChannelStatus(
                OTHER,
                RealtimeChannelStatus::Resubscribing {
                    attempt: 1,
                    retry_in: Duration::from_secs(1),
                    last_error: RealtimeError::channel_error(),
                }
            ),
            Effect::Schedule(TimerId::Rejoin { channel: OTHER }, Duration::from_secs(1)),
            Effect::Cancel(TimerId::JoinTimeout {
                channel: OTHER,
                ref_: "3".to_owned(),
            }),
        ]
    );
}

#[test]
fn keeps_the_socket_while_another_channel_finishes_its_removal() {
    let mut harness = removing();
    harness.handle(Event::ChannelCreated(OTHER));
    assert_eq!(
        harness.handle(Event::RemoveChannel {
            channel: OTHER,
            waiter: WaiterId(4),
        }),
        [Effect::Resume(WaiterId(4), Outcome::Success)]
    );
}

#[test]
fn fails_a_subscribe_waiting_behind_an_unsubscribe_on_removal() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(unsubscribe(WaiterId(3)));
    harness.handle(subscribe(WaiterId(4)));
    assert_eq!(
        harness.handle(remove(WaiterId(5))),
        [Effect::Resume(
            WaiterId(4),
            Outcome::Failure(RealtimeError::channel_removed())
        )]
    );
}
