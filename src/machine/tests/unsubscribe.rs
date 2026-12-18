//! The leave of a channel: `phx_leave`, the server's `phx_close` or the
//! leave timeout, and the rollback of a join whose callers gave up.

use super::*;

// On wasm32 the tests run in Node and in Chrome under wasm-bindgen-test.
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

/// A machine whose subscribed channel sent the leave `"2"` for the join
/// `"1"`, for `WaiterId(3)`.
fn leaving() -> Harness {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(unsubscribe(WaiterId(3))),
        [
            leave("1", "2"),
            channel_status(RealtimeChannelStatus::Unsubscribing),
            Effect::Schedule(leave_timeout("2"), JOIN_TIMEOUT),
        ]
    );
    harness
}

/// The server's `phx_close` that answers the leave `"2"`.
fn close_of_the_leave() -> Event {
    server_message(Some("1"), Some("2"), "phx_close", json!({}))
}

/// The disconnect of the caller, with the defaults.
fn disconnect() -> Event {
    Event::DisconnectRequested {
        code: None,
        reason: None,
    }
}

#[test]
fn sends_a_leave_and_waits_for_the_server_on_a_subscribed_channel() {
    leaving();
}

#[test]
fn unsubscribes_once_the_server_closes_the_channel() {
    let mut harness = leaving();
    assert_eq!(
        harness.handle(close_of_the_leave()),
        [
            Effect::Resume(WaiterId(3), Outcome::Success),
            channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::Cancel(leave_timeout("2")),
        ]
    );
}

#[test]
fn unsubscribes_once_the_leave_times_out() {
    let mut harness = leaving();
    assert_eq!(
        harness.handle(Event::TimerFired(leave_timeout("2"))),
        [
            Effect::Resume(WaiterId(3), Outcome::Success),
            channel_status(RealtimeChannelStatus::Unsubscribed),
        ]
    );
}

#[test]
fn ignores_the_timeout_of_another_leave() {
    let mut harness = leaving();
    assert_eq!(harness.handle(Event::TimerFired(leave_timeout("9"))), []);
}

#[test]
fn ignores_the_timeout_of_a_leave_that_ended() {
    let mut harness = leaving();
    harness.handle(close_of_the_leave());
    assert_eq!(harness.handle(Event::TimerFired(leave_timeout("2"))), []);
}

#[test]
fn ignores_the_reply_to_a_leave() {
    let mut harness = leaving();
    assert_eq!(
        harness.handle(server_message(
            Some("1"),
            Some("2"),
            "phx_reply",
            json!({"status": "ok", "response": {}})
        )),
        []
    );
}

#[test]
fn ends_a_leave_on_an_error_from_the_server() {
    let mut harness = leaving();
    assert_eq!(
        harness.handle(server_message(Some("1"), Some("1"), "phx_error", json!({}))),
        [
            Effect::Resume(WaiterId(3), Outcome::Success),
            channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::Cancel(leave_timeout("2")),
        ]
    );
}

#[test]
fn ends_a_leave_once_the_socket_is_lost() {
    let mut harness = leaving();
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
            Effect::Resume(WaiterId(3), Outcome::Success),
            channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::Cancel(leave_timeout("2")),
        ]
    );
}

#[test]
fn ends_a_leave_on_a_disconnect() {
    let mut harness = leaving();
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
            Effect::Resume(WaiterId(3), Outcome::Success),
            channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::Cancel(leave_timeout("2")),
        ]
    );
}

#[test]
fn ends_every_unsubscribe_of_a_leave_together() {
    let mut harness = leaving();
    assert_eq!(harness.handle(unsubscribe(WaiterId(4))), []);
    assert_eq!(
        harness.handle(close_of_the_leave()),
        [
            Effect::Resume(WaiterId(3), Outcome::Success),
            Effect::Resume(WaiterId(4), Outcome::Success),
            channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::Cancel(leave_timeout("2")),
        ]
    );
}

#[test]
fn stops_waiting_for_an_unsubscribe_whose_caller_gave_up() {
    let mut harness = leaving();
    assert_eq!(
        harness.handle(Event::WaiterCancelled(WaiterId(3))),
        [Effect::Resume(WaiterId(3), Outcome::Cancelled)]
    );
    assert_eq!(
        harness.handle(close_of_the_leave()),
        [
            channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::Cancel(leave_timeout("2")),
        ]
    );
}

#[test]
fn joins_again_after_the_leave_for_a_subscribe_during_it() {
    let mut harness = leaving();
    assert_eq!(harness.handle(subscribe(WaiterId(4))), []);
    assert_eq!(
        harness.handle(close_of_the_leave()),
        [
            Effect::Resume(WaiterId(3), Outcome::Success),
            channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::Cancel(leave_timeout("2")),
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join("3"),
            schedule_join_timeout("3"),
        ]
    );
}

#[test]
fn cancels_a_subscribe_during_a_leave_on_a_new_unsubscribe() {
    let mut harness = leaving();
    harness.handle(subscribe(WaiterId(4)));
    assert_eq!(
        harness.handle(unsubscribe(WaiterId(5))),
        [Effect::Resume(WaiterId(4), Outcome::Cancelled)]
    );
}

#[test]
fn rolls_back_the_join_after_a_leave_once_its_caller_gives_up() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(server_message(Some("1"), Some("1"), "phx_error", json!({})));
    harness.handle(Event::TimerFired(REJOIN));
    harness.handle(reply("2", "ok", json!({})));
    harness.handle(unsubscribe(WaiterId(3)));
    harness.handle(subscribe(WaiterId(4)));
    harness.handle(server_message(Some("2"), Some("3"), "phx_close", json!({})));
    assert_eq!(
        harness.handle(Event::WaiterCancelled(WaiterId(4))),
        [
            Effect::Resume(WaiterId(4), Outcome::Cancelled),
            leave("4", "5"),
            channel_status(RealtimeChannelStatus::Unsubscribed),
            cancel_join_timeout("4"),
        ]
    );
}

#[test]
fn returns_at_once_on_a_channel_that_never_subscribed() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(unsubscribe(WaiterId(2))),
        [Effect::Resume(WaiterId(2), Outcome::Success)]
    );
}

#[test]
fn returns_at_once_on_an_unsubscribed_channel() {
    let mut harness = leaving();
    harness.handle(close_of_the_leave());
    assert_eq!(
        harness.handle(unsubscribe(WaiterId(4))),
        [Effect::Resume(WaiterId(4), Outcome::Success)]
    );
}

#[test]
fn unsubscribes_a_failed_channel_at_once() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe(WaiterId(2)));
    harness.handle(reply("1", "error", json!({"reason": "Unauthorized: no"})));
    assert_eq!(
        harness.handle(unsubscribe(WaiterId(3))),
        [
            channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::Resume(WaiterId(3), Outcome::Success),
        ]
    );
}

#[test]
fn stops_a_join_in_flight_without_waiting_for_the_server() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe(WaiterId(2)));
    assert_eq!(
        harness.handle(unsubscribe(WaiterId(3))),
        [
            leave("1", "2"),
            Effect::Resume(WaiterId(2), Outcome::Cancelled),
            channel_status(RealtimeChannelStatus::Unsubscribed),
            cancel_join_timeout("1"),
            Effect::Resume(WaiterId(3), Outcome::Success),
        ]
    );
}

#[test]
fn stops_a_join_that_waits_for_the_socket() {
    let mut harness = Harness::new();
    harness.handle(subscribe(WaiterId(1)));
    assert_eq!(
        harness.handle(unsubscribe(WaiterId(2))),
        [
            Effect::Resume(WaiterId(1), Outcome::Cancelled),
            channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::Resume(WaiterId(2), Outcome::Success),
        ]
    );
}

#[test]
fn leaves_the_timed_out_join_of_a_channel_that_waits_to_retry() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe(WaiterId(2)));
    harness.handle(Event::TimerFired(join_timeout("1")));
    assert_eq!(
        harness.handle(unsubscribe(WaiterId(3))),
        [
            leave("1", "2"),
            Effect::Resume(WaiterId(2), Outcome::Cancelled),
            channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::Cancel(REJOIN),
            Effect::Resume(WaiterId(3), Outcome::Success),
        ]
    );
}

#[test]
fn stops_a_rejoin_the_client_started_on_unsubscribe() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(server_message(Some("1"), Some("1"), "phx_error", json!({})));
    assert_eq!(
        harness.handle(unsubscribe(WaiterId(3))),
        [
            channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::Cancel(REJOIN),
            Effect::Resume(WaiterId(3), Outcome::Success),
        ]
    );
}

#[test]
fn rolls_back_a_join_in_flight_once_its_last_caller_gives_up() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe(WaiterId(2)));
    assert_eq!(
        harness.handle(Event::WaiterCancelled(WaiterId(2))),
        [
            Effect::Resume(WaiterId(2), Outcome::Cancelled),
            leave("1", "2"),
            channel_status(RealtimeChannelStatus::Unsubscribed),
            cancel_join_timeout("1"),
        ]
    );
}

#[test]
fn rolls_back_a_join_that_waits_for_the_socket_once_its_caller_gives_up() {
    let mut harness = Harness::new();
    harness.handle(subscribe(WaiterId(1)));
    assert_eq!(
        harness.handle(Event::WaiterCancelled(WaiterId(1))),
        [
            Effect::Resume(WaiterId(1), Outcome::Cancelled),
            channel_status(RealtimeChannelStatus::Unsubscribed),
        ]
    );
}

#[test]
fn keeps_a_rejoin_the_client_started_when_a_caller_gives_up() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(server_message(Some("1"), Some("1"), "phx_error", json!({})));
    harness.handle(subscribe(WaiterId(3)));
    assert_eq!(
        harness.handle(Event::WaiterCancelled(WaiterId(3))),
        [Effect::Resume(WaiterId(3), Outcome::Cancelled)]
    );
}
