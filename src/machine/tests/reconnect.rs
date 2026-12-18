//! The reconnect: a socket that drops is opened again after a growing,
//! jittered wait, unless the error can never succeed.

use super::*;
use crate::machine::connection::retry_delay;

// On wasm32 the tests run in Node under wasm-bindgen-test.
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

/// The error of a socket that dropped without a close frame.
fn dropped() -> RealtimeError {
    RealtimeError::socket_closed(None, None)
}

/// A machine waiting to reconnect after its socket dropped.
fn reconnecting() -> Harness {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(Event::SocketClosed {
        code: None,
        reason: None,
    });
    harness
}

/// The status of a machine waiting `retry_in` after attempt `attempt`.
fn reconnecting_status(attempt: u32, retry_in: Duration, error: RealtimeError) -> Effect {
    Effect::PublishClientStatus(RealtimeClientStatus::Reconnecting {
        attempt,
        retry_in,
        last_error: error,
    })
}

#[test]
fn waits_to_reconnect_when_the_socket_drops() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(Event::SocketClosed {
            code: None,
            reason: None,
        }),
        [
            reconnecting_status(1, Duration::from_millis(500), dropped()),
            Effect::StopSocketLoops,
            Effect::Schedule(TimerId::Reconnect, Duration::from_millis(500)),
            Effect::Cancel(TimerId::Heartbeat),
        ]
    );
}

#[test]
fn opens_a_socket_when_the_wait_is_over() {
    let mut harness = reconnecting();
    assert_eq!(
        harness.handle(Event::TimerFired(TimerId::Reconnect)),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Connecting { attempt: 2 }),
            Effect::OpenSocket,
        ]
    );
}

#[test]
fn waits_longer_after_a_retry_fails() {
    let mut harness = reconnecting();
    harness.handle(Event::TimerFired(TimerId::Reconnect));
    assert_eq!(
        harness.handle(Event::SocketOpenFailed(lost())),
        [
            reconnecting_status(2, Duration::from_secs(1), lost()),
            Effect::Schedule(TimerId::Reconnect, Duration::from_secs(1)),
        ]
    );
}

#[test]
fn stops_when_a_retry_fails_with_an_error_that_cannot_succeed() {
    let mut harness = reconnecting();
    harness.handle(Event::TimerFired(TimerId::Reconnect));
    let refused = RealtimeError::upgrade_failed(401);
    assert_eq!(
        harness.handle(Event::SocketOpenFailed(refused.clone())),
        [Effect::PublishClientStatus(
            RealtimeClientStatus::Disconnected(Some(refused))
        )]
    );
}

#[test]
fn counts_the_attempts_from_one_again_once_a_retry_connects() {
    let mut harness = reconnecting();
    harness.handle(Event::TimerFired(TimerId::Reconnect));
    harness.handle(Event::SocketOpened(SocketId(2)));
    assert_eq!(
        harness.handle(Event::SocketClosed {
            code: None,
            reason: None,
        }),
        [
            reconnecting_status(1, Duration::from_millis(500), dropped()),
            Effect::StopSocketLoops,
            Effect::Schedule(TimerId::Reconnect, Duration::from_millis(500)),
            Effect::Cancel(TimerId::Heartbeat),
        ]
    );
}

#[test]
fn tries_at_once_on_a_connect_while_waiting() {
    let mut harness = reconnecting();
    assert_eq!(
        harness.handle(connect(WaiterId(2))),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Connecting { attempt: 2 }),
            Effect::Cancel(TimerId::Reconnect),
            Effect::OpenSocket,
        ]
    );
}

#[test]
fn fails_a_connect_whose_retry_fails_and_waits_again() {
    let mut harness = reconnecting();
    harness.handle(connect(WaiterId(2)));
    assert_eq!(
        harness.handle(Event::SocketOpenFailed(lost())),
        [
            reconnecting_status(2, Duration::from_secs(1), lost()),
            Effect::Schedule(TimerId::Reconnect, Duration::from_secs(1)),
            Effect::Resume(WaiterId(2), Outcome::Failure(lost())),
        ]
    );
}

#[test]
fn stops_waiting_on_a_disconnect() {
    let mut harness = reconnecting();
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
fn scales_the_wait_by_the_jitter_of_the_event_and_caps_it() {
    let mut harness = Harness::connected(SocketId(1));
    harness.now.jitter = 1.0;
    harness.handle(Event::SocketClosed {
        code: None,
        reason: None,
    });
    for _ in 0..4 {
        harness.handle(Event::TimerFired(TimerId::Reconnect));
        harness.handle(Event::SocketOpenFailed(lost()));
    }
    harness.handle(Event::TimerFired(TimerId::Reconnect));
    assert_eq!(
        harness.handle(Event::SocketOpenFailed(lost())),
        [
            reconnecting_status(6, Duration::from_secs(30), lost()),
            Effect::Schedule(TimerId::Reconnect, Duration::from_secs(30)),
        ]
    );
}

#[test]
fn ignores_a_reconnect_timer_when_not_waiting() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(harness.handle(Event::TimerFired(TimerId::Reconnect)), []);
}

#[test]
fn doubles_the_wait_ceiling_with_each_attempt() {
    let waits: Vec<_> = (1..=5).map(|attempt| retry_delay(attempt, 1.0)).collect();
    assert_eq!(waits, [1, 2, 4, 8, 16].map(Duration::from_secs),);
}

#[test]
fn caps_the_wait_at_thirty_seconds() {
    let waits: Vec<_> = [6, 31, 1_000, u32::MAX]
        .into_iter()
        .map(|attempt| retry_delay(attempt, 1.0))
        .collect();
    assert_eq!(waits, [Duration::from_secs(30); 4]);
}

#[test]
fn scales_the_wait_by_the_jitter() {
    let waits: Vec<_> = [0.0, 0.25, 1.0]
        .into_iter()
        .map(|jitter| retry_delay(3, jitter))
        .collect();
    assert_eq!(
        waits,
        [
            Duration::ZERO,
            Duration::from_secs(1),
            Duration::from_secs(4)
        ]
    );
}
