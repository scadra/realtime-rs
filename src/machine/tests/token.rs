//! The access token: the one the app sets, the joins that carry it, and the
//! `access_token` messages that send a new one to the joined channels.

use super::*;

// On wasm32 the tests run in Node and in Chrome under wasm-bindgen-test.
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

/// The app sets `token`.
pub(super) fn set_auth(token: &str) -> Event {
    Event::SetAuth(Some(AccessToken::new(token)))
}

/// The machine publishes `token` as the one an HTTP broadcast sends.
pub(super) fn publish_token(token: &str) -> Effect {
    Effect::PublishAccessToken(Some(AccessToken::new(token)))
}

/// The `access_token` message with `ref_` that sends `token` to the join
/// `join_ref` of the channel under test.
pub(super) fn push_token(join_ref: &str, ref_: &str, token: &str) -> Effect {
    let Value::Object(payload) = json!({"access_token": token}) else {
        unreachable!("the payload is an object");
    };
    Effect::Send(Message {
        join_ref: Some(join_ref.to_owned()),
        ref_: Some(ref_.to_owned()),
        topic: WIRE_TOPIC.to_owned(),
        event: "access_token".to_owned(),
        payload,
    })
}

#[test]
fn joins_with_the_token_the_app_set() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(harness.handle(set_auth("t1")), [publish_token("t1")]);
    assert_eq!(
        harness.handle(subscribe(WaiterId(2))),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join_with("1", Some("t1")),
            schedule_join_timeout("1"),
        ]
    );
}

#[test]
fn keeps_a_token_set_while_disconnected_for_the_next_join() {
    let mut harness = Harness::new();
    assert_eq!(harness.handle(set_auth("t1")), [publish_token("t1")]);
    harness.handle(subscribe(WaiterId(1)));
    assert_eq!(
        harness.handle(Event::SocketOpened(SocketId(1))),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Connected),
            Effect::InstallSocket(SocketId(1)),
            Effect::Schedule(TimerId::Heartbeat, HEARTBEAT_INTERVAL),
            join_with("1", Some("t1")),
            schedule_join_timeout("1"),
        ]
    );
}

#[test]
fn sends_a_new_token_to_a_subscribed_channel() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(
        harness.handle(set_auth("t1")),
        [publish_token("t1"), push_token("1", "2", "t1")]
    );
}

#[test]
fn ignores_a_token_that_did_not_change() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(set_auth("t1"));
    assert_eq!(harness.handle(set_auth("t1")), []);
}

#[test]
fn sends_a_new_token_to_a_join_in_flight_that_carried_another() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(set_auth("t1"));
    harness.handle(subscribe(WaiterId(2)));
    assert_eq!(
        harness.handle(set_auth("t2")),
        [publish_token("t2"), push_token("1", "2", "t2")]
    );
}

#[test]
fn sends_no_token_to_a_channel_without_a_join() {
    let mut harness = Harness::new();
    harness.handle(subscribe(WaiterId(1)));
    assert_eq!(harness.handle(set_auth("t1")), [publish_token("t1")]);
}

#[test]
fn rejoins_after_a_reconnect_with_the_latest_token() {
    let mut harness = Harness::subscribed(SocketId(1));
    harness.handle(set_auth("t1"));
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
            join_with("3", Some("t1")),
            schedule_join_timeout("3"),
        ]
    );
}

#[test]
fn prints_no_token_in_debug() {
    let token = AccessToken::new("secret-token");
    let message = Message {
        join_ref: Some("1".to_owned()),
        ref_: Some("1".to_owned()),
        topic: WIRE_TOPIC.to_owned(),
        event: "access_token".to_owned(),
        payload: serde_json::Map::from_iter([("access_token".to_owned(), json!("secret-token"))]),
    };
    let printed = format!(
        "{token:?} {message:?} {:?}",
        Event::SetAuth(Some(token.clone()))
    );
    assert!(!printed.contains("secret-token"), "{printed}");
}

#[test]
fn sends_a_token_back_to_a_join_that_last_got_another() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(set_auth("t1"));
    harness.handle(subscribe(WaiterId(2)));
    harness.handle(set_auth("t2"));
    assert_eq!(
        harness.handle(set_auth("t1")),
        [publish_token("t1"), push_token("1", "3", "t1")]
    );
}

#[test]
fn sends_a_new_token_to_the_timed_out_join_of_a_channel_waiting_to_retry() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe(WaiterId(2)));
    harness.handle(Event::TimerFired(join_timeout("1")));
    assert_eq!(
        harness.handle(set_auth("t1")),
        [publish_token("t1"), push_token("1", "2", "t1")]
    );
}

#[test]
fn sends_a_new_token_to_each_channel_in_id_order() {
    let mut harness = Harness::subscribed(SocketId(1));
    let other = ChannelId(2);
    harness.handle(Event::ChannelCreated(other));
    harness.handle(Event::Subscribe {
        channel: other,
        topic: "room:other".to_owned(),
        configuration: RealtimeChannelConfiguration::default(),
        bindings: Vec::new(),
        presence: false,
        waiter: WaiterId(3),
    });
    let Value::Object(payload) = json!({"access_token": "t1"}) else {
        unreachable!("the payload is an object");
    };
    assert_eq!(
        harness.handle(set_auth("t1")),
        [
            publish_token("t1"),
            push_token("1", "3", "t1"),
            Effect::Send(Message {
                join_ref: Some("2".to_owned()),
                ref_: Some("4".to_owned()),
                topic: "realtime:room:other".to_owned(),
                event: "access_token".to_owned(),
                payload,
            }),
        ]
    );
}
