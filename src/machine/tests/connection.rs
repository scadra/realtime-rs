//! The connection lifecycle: connect, disconnect, and a socket that goes away.

use super::*;

// On wasm32 the tests run in Node under wasm-bindgen-test.
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

#[test]
fn opens_a_socket_and_publishes_connecting_on_connect() {
    let mut harness = Harness::new();
    assert_eq!(
        harness.handle(connect(WaiterId(1))),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Connecting { attempt: 1 }),
            Effect::OpenSocket,
        ]
    );
}

#[test]
fn opens_one_socket_for_two_connects_and_resumes_both_when_it_opens() {
    let mut harness = Harness::new();
    harness.handle(connect(WaiterId(1)));
    assert_eq!(harness.handle(connect(WaiterId(2))), []);
    assert_eq!(
        harness.handle(Event::SocketOpened(SocketId(1))),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Connected),
            Effect::InstallSocket(SocketId(1)),
            Effect::Schedule(TimerId::Heartbeat, HEARTBEAT_INTERVAL),
            Effect::Resume(WaiterId(1), Outcome::Success),
            Effect::Resume(WaiterId(2), Outcome::Success),
        ]
    );
}

#[test]
fn resumes_a_connect_at_once_when_connected() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(connect(WaiterId(2))),
        [Effect::Resume(WaiterId(2), Outcome::Success)]
    );
}

#[test]
fn fails_the_waiters_and_stops_when_the_socket_does_not_open() {
    let mut harness = Harness::new();
    harness.handle(connect(WaiterId(1)));
    assert_eq!(
        harness.handle(Event::SocketOpenFailed(lost())),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Disconnected(Some(lost()))),
            Effect::Resume(WaiterId(1), Outcome::Failure(lost())),
        ]
    );
}

#[test]
fn cancels_the_attempt_and_its_waiters_on_a_disconnect_while_connecting() {
    let mut harness = Harness::new();
    harness.handle(connect(WaiterId(1)));
    assert_eq!(
        harness.handle(Event::DisconnectRequested {
            code: None,
            reason: None,
        }),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Disconnected(None)),
            Effect::CancelAllTasks,
            Effect::Resume(WaiterId(1), Outcome::Cancelled),
        ]
    );
}

#[test]
fn closes_a_socket_that_opens_after_a_disconnect() {
    let mut harness = Harness::new();
    harness.handle(connect(WaiterId(1)));
    harness.handle(Event::DisconnectRequested {
        code: None,
        reason: None,
    });
    assert_eq!(
        harness.handle(Event::SocketOpened(SocketId(1))),
        [Effect::CloseSocket {
            socket: SocketId(1),
            code: None,
            reason: "Connection cancelled".to_owned(),
        }]
    );
}

#[test]
fn ignores_an_open_failure_after_a_disconnect() {
    let mut harness = Harness::new();
    harness.handle(connect(WaiterId(1)));
    harness.handle(Event::DisconnectRequested {
        code: None,
        reason: None,
    });
    assert_eq!(harness.handle(Event::SocketOpenFailed(lost())), []);
}

#[test]
fn closes_the_socket_with_the_code_and_reason_of_a_disconnect() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(Event::DisconnectRequested {
            code: Some(4000),
            reason: Some("done".to_owned()),
        }),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Disconnected(None)),
            Effect::CancelAllTasks,
            Effect::CloseSocket {
                socket: SocketId(1),
                code: Some(4000),
                reason: "done".to_owned(),
            },
            Effect::Cancel(TimerId::Heartbeat),
        ]
    );
}

#[test]
fn closes_the_socket_with_a_default_reason_on_a_disconnect_without_one() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(Event::DisconnectRequested {
            code: None,
            reason: None,
        }),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Disconnected(None)),
            Effect::CancelAllTasks,
            Effect::CloseSocket {
                socket: SocketId(1),
                code: None,
                reason: "Client disconnect".to_owned(),
            },
            Effect::Cancel(TimerId::Heartbeat),
        ]
    );
}

#[test]
fn publishes_nothing_on_a_disconnect_when_already_disconnected() {
    let mut harness = Harness::new();
    assert_eq!(
        harness.handle(Event::DisconnectRequested {
            code: None,
            reason: None,
        }),
        [Effect::CancelAllTasks]
    );
}

#[test]
fn clears_the_error_of_a_failed_connection_on_a_disconnect() {
    let mut harness = Harness::new();
    harness.handle(connect(WaiterId(1)));
    harness.handle(Event::SocketOpenFailed(lost()));
    assert_eq!(
        harness.handle(Event::DisconnectRequested {
            code: None,
            reason: None,
        }),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Disconnected(None)),
            Effect::CancelAllTasks,
        ]
    );
}

#[test]
fn stops_with_the_close_error_when_the_server_closes_with_an_application_code() {
    let mut harness = Harness::connected(SocketId(1));
    let closed = RealtimeError::socket_closed(Some(4001), Some("bye"));
    assert_eq!(
        harness.handle(Event::SocketClosed {
            code: Some(4001),
            reason: Some("bye".to_owned()),
        }),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Disconnected(Some(closed))),
            Effect::StopSocketLoops,
            Effect::Cancel(TimerId::Heartbeat),
        ]
    );
}

#[test]
fn ignores_a_socket_close_when_not_connected() {
    let mut harness = Harness::new();
    assert_eq!(
        harness.handle(Event::SocketClosed {
            code: None,
            reason: None,
        }),
        []
    );
}

#[test]
fn opens_a_new_socket_on_a_connect_after_the_server_stopped_the_client() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(Event::SocketClosed {
        code: Some(4000),
        reason: None,
    });
    assert_eq!(
        harness.handle(connect(WaiterId(2))),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Connecting { attempt: 1 }),
            Effect::OpenSocket,
        ]
    );
}

#[test]
fn resumes_a_cancelled_waiter_once_and_forgets_it() {
    let mut harness = Harness::new();
    harness.handle(connect(WaiterId(1)));
    assert_eq!(
        harness.handle(Event::WaiterCancelled(WaiterId(1))),
        [Effect::Resume(WaiterId(1), Outcome::Cancelled)]
    );
    assert_eq!(
        harness.handle(Event::SocketOpened(SocketId(1))),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Connected),
            Effect::InstallSocket(SocketId(1)),
            Effect::Schedule(TimerId::Heartbeat, HEARTBEAT_INTERVAL),
        ]
    );
}

#[test]
fn ignores_the_cancel_of_a_waiter_it_already_resumed() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(harness.handle(Event::WaiterCancelled(WaiterId(1))), []);
}
