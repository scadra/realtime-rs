//! The server's shutdown of a channel: a `system` error on the current join,
//! then `phx_close`, as supabase-swift's `serverShutdown` tests.

use super::{
    push::{acknowledging, broadcast, push_timeout},
    *,
};

// On wasm32 the tests run in Node and in Chrome under wasm-bindgen-test.
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

/// The server's `system` error that shuts the channel down for `reason`,
/// for the join `join_ref`.
fn shutdown(reason: &str, join_ref: Option<&str>) -> Event {
    server_message(
        join_ref,
        None,
        "system",
        json!({"status": "error", "extension": "system", "message": reason, "channel": TOPIC}),
    )
}

/// The server's `phx_close` of the join `join_ref`.
fn close(join_ref: &str) -> Event {
    server_message(Some(join_ref), None, "phx_close", json!({}))
}

#[test]
fn fails_a_subscribed_channel_and_its_pushes_with_the_reason_of_a_shutdown() {
    let mut harness = acknowledging();
    harness.handle(broadcast(CHANNEL, WaiterId(3)));
    let error = RealtimeError::channel_closed("Too many messages per second");
    assert_eq!(
        harness.handle(shutdown("Too many messages per second", Some("1"))),
        []
    );
    assert_eq!(
        harness.handle(close("1")),
        [
            Effect::Resume(WaiterId(3), Outcome::Failure(error.clone())),
            Effect::Cancel(push_timeout("2")),
            channel_status(RealtimeChannelStatus::Failed(error)),
            Effect::FinishChannel(CHANNEL),
        ]
    );
}

#[test]
fn keeps_the_shutdown_reason_of_a_system_message_without_a_join_ref() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(shutdown("Too many messages per second", None));
    let error = RealtimeError::channel_closed("Too many messages per second");
    assert_eq!(
        harness.handle(close("1")),
        [
            channel_status(RealtimeChannelStatus::Failed(error)),
            Effect::FinishChannel(CHANNEL),
        ]
    );
}

#[test]
fn ignores_the_shutdown_reason_of_a_join_it_does_not_know() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(shutdown("Too many messages per second", Some("9"))),
        []
    );
    assert_eq!(
        harness.handle(close("1")),
        [
            channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::FinishChannel(CHANNEL),
        ]
    );
}

#[test]
fn ignores_a_shutdown_reason_without_a_join_ref_on_a_channel_without_a_join() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(unsubscribe(WaiterId(3)));
    harness.handle(Event::TimerFired(leave_timeout("2")));
    assert_eq!(
        harness.handle(shutdown("Too many messages per second", None)),
        []
    );
    assert_eq!(
        harness.handle(subscribe(WaiterId(4))),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join("3"),
            schedule_join_timeout("3"),
        ]
    );
    assert_eq!(
        harness.handle(reply("3", "ok", json!({}))),
        [
            Effect::Resume(WaiterId(4), Outcome::Success),
            channel_status(RealtimeChannelStatus::Subscribed),
            cancel_join_timeout("3"),
        ]
    );
    assert_eq!(
        harness.handle(close("3")),
        [
            channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::FinishChannel(CHANNEL),
        ]
    );
}

#[test]
fn clears_the_shutdown_reason_on_a_rejoin() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(shutdown("Too many messages per second", Some("1")));
    harness.handle(server_message(Some("1"), None, "phx_error", json!({})));
    harness.handle(Event::TimerFired(REJOIN));
    harness.handle(reply("2", "ok", json!({})));
    assert_eq!(
        harness.handle(close("2")),
        [
            channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::FinishChannel(CHANNEL),
        ]
    );
}

#[test]
fn ends_the_leave_on_its_close_after_a_shutdown_reason() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(unsubscribe(WaiterId(3)));
    harness.handle(shutdown("Too many messages per second", Some("1")));
    assert_eq!(
        harness.handle(close("1")),
        [
            Effect::Resume(WaiterId(3), Outcome::Success),
            channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::Cancel(leave_timeout("2")),
        ]
    );
}

#[test]
fn fails_the_subscribe_with_the_reason_of_a_shutdown_during_the_join() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe(WaiterId(2)));
    let error = RealtimeError::channel_closed("Node request timeout");
    assert_eq!(
        harness.handle(shutdown("Node request timeout", Some("1"))),
        []
    );
    assert_eq!(
        harness.handle(close("1")),
        [
            Effect::Resume(WaiterId(2), Outcome::Failure(error.clone())),
            channel_status(RealtimeChannelStatus::Failed(error)),
            cancel_join_timeout("1"),
            Effect::FinishChannel(CHANNEL),
        ]
    );
}

#[test]
fn fails_the_subscribe_with_the_reason_of_a_shutdown_during_the_rejoin_wait() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe(WaiterId(2)));
    harness.handle(Event::TimerFired(join_timeout("1")));
    let error = RealtimeError::channel_closed("Node request timeout");
    harness.handle(shutdown("Node request timeout", Some("1")));
    assert_eq!(
        harness.handle(close("1")),
        [
            Effect::Resume(WaiterId(2), Outcome::Failure(error.clone())),
            channel_status(RealtimeChannelStatus::Failed(error)),
            Effect::Cancel(REJOIN),
            Effect::FinishChannel(CHANNEL),
        ]
    );
}

#[test]
fn fails_the_subscribe_as_closed_by_the_server_without_a_shutdown_reason() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe(WaiterId(2)));
    let error = RealtimeError::channel_closed_by_server();
    assert_eq!(
        harness.handle(close("1")),
        [
            Effect::Resume(WaiterId(2), Outcome::Failure(error.clone())),
            channel_status(RealtimeChannelStatus::Failed(error)),
            cancel_join_timeout("1"),
            Effect::FinishChannel(CHANNEL),
        ]
    );
}
