//! The join of a channel: `phx_join`, its reply or its timeout, and the
//! rejoins that follow.

use super::*;
use crate::{BroadcastReplay, machine::subscribe::rejoin_delay};

// On wasm32 the tests run in Node and in Chrome under wasm-bindgen-test.
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

/// The status of a channel waiting `retry_in` after attempt `attempt`.
fn resubscribing(attempt: u32, retry_in: Duration, error: RealtimeError) -> Effect {
    channel_status(RealtimeChannelStatus::Resubscribing {
        attempt,
        retry_in,
        last_error: error,
    })
}

/// A machine whose channel sent the join `"1"` on `SocketId(1)`.
fn joining() -> Harness {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe(WaiterId(2)));
    harness
}

#[test]
fn sends_a_join_on_a_connected_socket() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(subscribe(WaiterId(2))),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join("1"),
            schedule_join_timeout("1"),
        ]
    );
}

#[test]
fn sends_a_join_that_asks_for_the_own_broadcasts_of_the_client() {
    let mut harness = Harness::connected(SocketId(1));
    let configuration = RealtimeChannelConfiguration::new().receives_own_broadcasts(true);
    let Effect::Send(mut message) = join("1") else {
        unreachable!("a join is a send");
    };
    message.payload["config"]["broadcast"]["self"] = json!(true);
    assert_eq!(
        harness.handle(Event::Subscribe {
            channel: CHANNEL,
            topic: TOPIC.to_owned(),
            configuration,
            bindings: Vec::new(),
            presence: false,
            waiter: WaiterId(2),
        }),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            Effect::Send(message),
            schedule_join_timeout("1"),
        ]
    );
}

#[test]
fn sends_a_join_that_asks_for_acknowledged_broadcasts() {
    let mut harness = Harness::connected(SocketId(1));
    let configuration = RealtimeChannelConfiguration::new().acknowledges_broadcasts(true);
    let Effect::Send(mut message) = join("1") else {
        unreachable!("a join is a send");
    };
    message.payload["config"]["broadcast"]["ack"] = json!(true);
    assert_eq!(
        harness.handle(Event::Subscribe {
            channel: CHANNEL,
            topic: TOPIC.to_owned(),
            configuration,
            bindings: Vec::new(),
            presence: false,
            waiter: WaiterId(2),
        }),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            Effect::Send(message),
            schedule_join_timeout("1"),
        ]
    );
}

#[test]
fn sends_the_join_of_a_private_channel_as_private() {
    let mut harness = Harness::connected(SocketId(1));
    let configuration = RealtimeChannelConfiguration::new().private(true);
    let Effect::Send(mut message) = join("1") else {
        unreachable!("a join is a send");
    };
    message.payload["config"]["private"] = json!(true);
    assert_eq!(
        harness.handle(Event::Subscribe {
            channel: CHANNEL,
            topic: TOPIC.to_owned(),
            configuration,
            bindings: Vec::new(),
            presence: false,
            waiter: WaiterId(2),
        }),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            Effect::Send(message),
            schedule_join_timeout("1"),
        ]
    );
}

#[test]
fn sends_the_replay_window_of_a_channel_in_its_join() {
    let mut harness = Harness::connected(SocketId(1));
    let since = std::time::UNIX_EPOCH + Duration::from_millis(1500);
    let configuration = RealtimeChannelConfiguration::new()
        .private(true)
        .replay(BroadcastReplay::since(since).limit(10));
    let Effect::Send(mut message) = join("1") else {
        unreachable!("a join is a send");
    };
    message.payload["config"]["private"] = json!(true);
    message.payload["config"]["broadcast"]["replay"] = json!({"since": 1500, "limit": 10});
    assert_eq!(
        harness.handle(Event::Subscribe {
            channel: CHANNEL,
            topic: TOPIC.to_owned(),
            configuration,
            bindings: Vec::new(),
            presence: false,
            waiter: WaiterId(2),
        }),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            Effect::Send(message),
            schedule_join_timeout("1"),
        ]
    );
}

#[test]
fn resumes_the_caller_when_the_server_confirms_the_join() {
    let mut harness = joining();
    assert_eq!(
        harness.handle(reply("1", "ok", json!({}))),
        [
            Effect::Resume(WaiterId(2), Outcome::Success),
            channel_status(RealtimeChannelStatus::Subscribed),
            cancel_join_timeout("1"),
        ]
    );
}

#[test]
fn resumes_a_subscribe_on_a_subscribed_channel_at_once() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(subscribe(WaiterId(3))),
        [Effect::Resume(WaiterId(3), Outcome::Success)]
    );
}

#[test]
fn answers_a_second_subscribe_with_the_join_in_flight() {
    let mut harness = joining();
    assert_eq!(harness.handle(subscribe(WaiterId(3))), []);
    assert_eq!(
        harness.handle(reply("1", "ok", json!({}))),
        [
            Effect::Resume(WaiterId(2), Outcome::Success),
            Effect::Resume(WaiterId(3), Outcome::Success),
            channel_status(RealtimeChannelStatus::Subscribed),
            cancel_join_timeout("1"),
        ]
    );
}

#[test]
fn connects_first_when_the_client_is_disconnected() {
    let mut harness = Harness::new();
    assert_eq!(
        harness.handle(subscribe(WaiterId(1))),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            Effect::PublishClientStatus(RealtimeClientStatus::Connecting { attempt: 1 }),
            Effect::OpenSocket,
        ]
    );
    assert_eq!(
        harness.handle(Event::SocketOpened(SocketId(1))),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Connected),
            Effect::InstallSocket(SocketId(1)),
            Effect::Schedule(TimerId::Heartbeat, HEARTBEAT_INTERVAL),
            join("1"),
            schedule_join_timeout("1"),
        ]
    );
}

#[test]
fn waits_and_joins_again_when_a_join_times_out() {
    let mut harness = joining();
    assert_eq!(
        harness.handle(Event::TimerFired(join_timeout("1"))),
        [
            resubscribing(1, Duration::from_secs(1), RealtimeError::join_timeout()),
            Effect::Schedule(REJOIN, Duration::from_secs(1)),
        ]
    );
    assert_eq!(
        harness.handle(Event::TimerFired(REJOIN)),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 2 }),
            join("2"),
            schedule_join_timeout("2"),
        ]
    );
}

#[test]
fn waits_1_2_5_then_10_seconds_between_join_attempts() {
    let waits: Vec<_> = (0..=6).map(rejoin_delay).collect();
    assert_eq!(waits, [1, 1, 2, 5, 10, 10, 10].map(Duration::from_secs));
}

#[test]
fn confirms_a_join_whose_reply_comes_after_its_timeout() {
    let mut harness = joining();
    harness.handle(Event::TimerFired(join_timeout("1")));
    assert_eq!(
        harness.handle(reply("1", "ok", json!({}))),
        [
            Effect::Resume(WaiterId(2), Outcome::Success),
            channel_status(RealtimeChannelStatus::Subscribed),
            Effect::Cancel(REJOIN),
        ]
    );
}

#[test]
fn ignores_a_reply_to_a_join_that_a_newer_one_replaced() {
    let mut harness = joining();
    harness.handle(Event::TimerFired(join_timeout("1")));
    harness.handle(Event::TimerFired(REJOIN));
    assert_eq!(harness.handle(reply("1", "ok", json!({}))), []);
}

#[test]
fn fails_the_subscribe_when_the_server_refuses_it_for_good() {
    let mut harness = joining();
    let reason = "Unauthorized: You do not have permissions to read from this Channel topic";
    let refused = RealtimeError::join_error(reason);
    assert_eq!(
        harness.handle(reply("1", "error", json!({"reason": reason}))),
        [
            Effect::Resume(WaiterId(2), Outcome::Failure(refused.clone())),
            channel_status(RealtimeChannelStatus::Failed(refused)),
            cancel_join_timeout("1"),
        ]
    );
}

#[test]
fn waits_and_joins_again_after_a_join_error_that_may_pass() {
    let mut harness = joining();
    let reason = "RealtimeRestarting: try again";
    assert_eq!(
        harness.handle(reply("1", "error", json!({"reason": reason}))),
        [
            resubscribing(1, Duration::from_secs(1), RealtimeError::join_error(reason)),
            Effect::Schedule(REJOIN, Duration::from_secs(1)),
            cancel_join_timeout("1"),
        ]
    );
}

/// supabase-swift does not count `PresenceKeyTooLarge` as fatal, so a join
/// with a presence key over the server's limit retries without end.
#[test]
fn waits_and_joins_again_after_a_presence_key_too_large() {
    let mut harness = joining();
    let reason = "PresenceKeyTooLarge: Presence key is 1025 bytes, the maximum is 1024 bytes";
    assert_eq!(
        harness.handle(reply("1", "error", json!({"reason": reason}))),
        [
            resubscribing(1, Duration::from_secs(1), RealtimeError::join_error(reason)),
            Effect::Schedule(REJOIN, Duration::from_secs(1)),
            cancel_join_timeout("1"),
        ]
    );
}

#[test]
fn waits_thirty_seconds_after_a_rate_limit() {
    let mut harness = joining();
    let reason = "ClientJoinRateLimitReached: Too many joins per second";
    assert_eq!(
        harness.handle(reply("1", "error", json!({"reason": reason}))),
        [
            resubscribing(
                1,
                Duration::from_secs(30),
                RealtimeError::join_error(reason)
            ),
            Effect::Schedule(REJOIN, Duration::from_secs(30)),
            cancel_join_timeout("1"),
        ]
    );
}

#[test]
fn reads_a_refusal_whose_response_is_a_string() {
    let mut harness = joining();
    let refused = RealtimeError::join_error("PrivateOnly: this channel is private");
    assert_eq!(
        harness.handle(reply(
            "1",
            "error",
            json!("PrivateOnly: this channel is private")
        )),
        [
            Effect::Resume(WaiterId(2), Outcome::Failure(refused.clone())),
            channel_status(RealtimeChannelStatus::Failed(refused)),
            cancel_join_timeout("1"),
        ]
    );
}

#[test]
fn stops_waiting_for_a_caller_that_gave_up_while_another_waits() {
    let mut harness = joining();
    harness.handle(subscribe(WaiterId(3)));
    assert_eq!(
        harness.handle(Event::WaiterCancelled(WaiterId(2))),
        [Effect::Resume(WaiterId(2), Outcome::Cancelled)]
    );
}

#[test]
fn joins_again_on_a_subscribe_after_a_failure() {
    let mut harness = joining();
    harness.handle(reply("1", "error", json!({"reason": "Unauthorized: no"})));
    assert_eq!(
        harness.handle(subscribe(WaiterId(3))),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join("2"),
            schedule_join_timeout("2"),
        ]
    );
}

#[test]
fn joins_again_with_the_next_attempt_when_the_server_loses_a_rejoin() {
    let mut harness = joining();
    harness.handle(Event::TimerFired(join_timeout("1")));
    harness.handle(Event::TimerFired(REJOIN));
    assert_eq!(
        harness.handle(server_message(Some("2"), Some("2"), "phx_error", json!({}))),
        [
            resubscribing(2, Duration::from_secs(2), RealtimeError::channel_error()),
            Effect::Schedule(REJOIN, Duration::from_secs(2)),
            cancel_join_timeout("2"),
        ]
    );
}

#[test]
fn routes_a_reply_without_a_join_ref_by_its_ref() {
    let mut harness = joining();
    assert_eq!(
        harness.handle(server_message(
            None,
            Some("1"),
            "phx_reply",
            json!({"status": "ok", "response": {}})
        )),
        [
            Effect::Resume(WaiterId(2), Outcome::Success),
            channel_status(RealtimeChannelStatus::Subscribed),
            cancel_join_timeout("1"),
        ]
    );
}

#[test]
fn ignores_an_error_that_comes_after_the_timeout_of_its_join() {
    let mut harness = joining();
    harness.handle(Event::TimerFired(join_timeout("1")));
    assert_eq!(
        harness.handle(reply("1", "error", json!({"reason": "Unauthorized: no"}))),
        []
    );
}

#[test]
fn forgets_a_timed_out_join_once_a_newer_join_is_sent() {
    let mut harness = joining();
    harness.handle(Event::TimerFired(join_timeout("1")));
    harness.handle(Event::TimerFired(REJOIN));
    harness.handle(reply(
        "2",
        "error",
        json!({"reason": "RealtimeRestarting: try again"}),
    ));
    assert_eq!(harness.handle(reply("1", "ok", json!({}))), []);
}

#[test]
fn forgets_a_timed_out_join_that_the_server_reported_lost() {
    let mut harness = joining();
    harness.handle(Event::TimerFired(join_timeout("1")));
    assert_eq!(
        harness.handle(server_message(Some("1"), Some("1"), "phx_error", json!({}))),
        []
    );
    assert_eq!(harness.handle(reply("1", "ok", json!({}))), []);
}

#[test]
fn gives_a_refusal_without_a_reason_the_default_one() {
    let mut harness = joining();
    assert_eq!(
        harness.handle(reply("1", "error", json!({}))),
        [
            resubscribing(
                1,
                Duration::from_secs(1),
                RealtimeError::join_error("the server rejected the join")
            ),
            Effect::Schedule(REJOIN, Duration::from_secs(1)),
            cancel_join_timeout("1"),
        ]
    );
}

#[test]
fn forgets_a_timed_out_join_once_a_late_reply_confirms_it() {
    let mut harness = joining();
    harness.handle(Event::TimerFired(join_timeout("1")));
    harness.handle(reply("1", "ok", json!({})));
    harness.handle(server_message(Some("1"), Some("1"), "phx_error", json!({})));
    assert_eq!(harness.handle(reply("1", "ok", json!({}))), []);
}
