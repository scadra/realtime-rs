//! The presence of a channel: the key and the flag its join sends.

use super::*;

// On wasm32 the tests run in Node and in Chrome under wasm-bindgen-test.
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

/// The `subscribe` of `waiter` on the channel under test with
/// `configuration`.
fn subscribe_configured(waiter: WaiterId, configuration: RealtimeChannelConfiguration) -> Event {
    Event::Subscribe {
        channel: CHANNEL,
        topic: TOPIC.to_owned(),
        configuration,
        bindings: Vec::new(),
        waiter,
    }
}

/// The `phx_join` with `ref_` of the channel under test, with the
/// `presence` object `presence`.
fn join_with_presence(ref_: &str, presence: Value) -> Effect {
    let Effect::Send(mut message) = join(ref_) else {
        unreachable!("a join is a send");
    };
    message.payload["config"]["presence"] = presence;
    Effect::Send(message)
}

#[test]
fn sends_the_presence_key_with_presence_off() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(subscribe_configured(
            WaiterId(2),
            RealtimeChannelConfiguration::new().presence_key("u1")
        )),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join_with_presence("1", json!({"key": "u1", "enabled": false})),
            schedule_join_timeout("1"),
        ]
    );
}

#[test]
fn sends_an_empty_presence_key_with_presence_on() {
    let mut harness = Harness::connected(SocketId(1));
    assert_eq!(
        harness.handle(subscribe_configured(
            WaiterId(2),
            RealtimeChannelConfiguration::new().presence_enabled(true)
        )),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            join_with_presence("1", json!({"key": "", "enabled": true})),
            schedule_join_timeout("1"),
        ]
    );
}

#[test]
fn sends_the_presence_key_and_flag_in_a_rejoin() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(subscribe_configured(
        WaiterId(2),
        RealtimeChannelConfiguration::new()
            .presence_key("u1")
            .presence_enabled(true),
    ));
    harness.handle(Event::TimerFired(join_timeout("1")));
    assert_eq!(
        harness.handle(Event::TimerFired(REJOIN)),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 2 }),
            join_with_presence("2", json!({"key": "u1", "enabled": true})),
            schedule_join_timeout("2"),
        ]
    );
}
