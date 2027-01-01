//! The access token callback: the fetch before a join, the order of its
//! results, the refresh before `exp`, and the rejoin after an expired token.

use super::{
    token::{publish_token, push_token, set_auth},
    *,
};

// On wasm32 the tests run in Node and in Chrome under wasm-bindgen-test.
#[cfg(target_arch = "wasm32")]
use wasm_bindgen_test::wasm_bindgen_test as test;

impl Harness {
    /// A machine as [`Harness::new`] whose client has an access token
    /// callback.
    fn with_callback() -> Self {
        let mut harness = Harness::new();
        harness.machine.options.has_access_token_callback = true;
        harness
    }

    /// A machine as [`Harness::with_callback`], connected on socket 1.
    fn connected_with_callback() -> Self {
        let mut harness = Harness::with_callback();
        harness.handle(connect(WaiterId(1)));
        harness.handle(Event::SocketOpened(SocketId(1)));
        harness
    }

    /// A machine as [`Harness::connected_with_callback`] whose channel
    /// joined with ref `"1"` and the token `"t1"`, which the callback
    /// returned as fetch 1.
    fn subscribed_with_callback() -> Self {
        let mut harness = Harness::connected_with_callback();
        harness.handle(subscribe(WaiterId(2)));
        harness.handle(fetched("t1", 1));
        assert_eq!(
            harness.handle(reply("1", "ok", json!({}))),
            [
                Effect::Resume(WaiterId(2), Outcome::Success),
                channel_status(RealtimeChannelStatus::Subscribed),
                cancel_join_timeout("1"),
            ]
        );
        harness
    }
}

/// The callback returned `token` for fetch `generation`.
fn fetched(token: &str, generation: u64) -> Event {
    Event::TokenFetched {
        token: Some(AccessToken::new(token)),
        generation,
    }
}

/// A call of the callback, as fetch `generation`.
fn fetch(generation: u64) -> Effect {
    Effect::FetchAccessToken { generation }
}

/// A JWT whose `exp` is `exp` seconds since the Unix epoch.
fn jwt(exp: u64) -> String {
    format!(
        "eyJhbGciOiJIUzI1NiJ9.{}.signature",
        encode_base64_url(format!(r#"{{"exp":{exp}}}"#).as_bytes())
    )
}

/// `bytes` in unpadded base64url.
fn encode_base64_url(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut text = String::new();
    for chunk in bytes.chunks(3) {
        let mut group = [0_u8; 3];
        group[..chunk.len()].copy_from_slice(chunk);
        let bits = u32::from_be_bytes([0, group[0], group[1], group[2]]);
        for index in 0..=chunk.len() {
            text.push(char::from(
                ALPHABET[(bits >> (18 - 6 * index)) as usize & 63],
            ));
        }
    }
    text
}

/// A refusal of the join `ref_` for an expired token.
fn expired(ref_: &str) -> Event {
    reply(
        ref_,
        "error",
        json!({"reason": "InvalidJWTToken: Token has expired 10 seconds ago"}),
    )
}

/// The error of [`expired`].
fn expired_error() -> RealtimeError {
    RealtimeError::join_error("InvalidJWTToken: Token has expired 10 seconds ago")
}

#[test]
fn asks_the_callback_before_the_first_join() {
    let mut harness = Harness::connected_with_callback();
    assert_eq!(
        harness.handle(subscribe(WaiterId(2))),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 1 }),
            fetch(1),
        ]
    );
}

#[test]
fn joins_with_the_token_the_callback_returned() {
    let mut harness = Harness::connected_with_callback();
    harness.handle(subscribe(WaiterId(2)));
    assert_eq!(
        harness.handle(fetched("t1", 1)),
        [
            publish_token("t1"),
            join_with("1", Some("t1")),
            schedule_join_timeout("1")
        ]
    );
}

#[test]
fn joins_with_the_stored_token_when_the_callback_fails() {
    let mut harness = Harness::connected_with_callback();
    harness.handle(set_auth("t0"));
    harness.handle(subscribe(WaiterId(2)));
    assert_eq!(
        harness.handle(Event::TokenFetchFailed { generation: 2 }),
        [join_with("1", Some("t0")), schedule_join_timeout("1")]
    );
}

#[test]
fn joins_with_the_api_key_when_the_callback_returns_no_token() {
    let mut harness = Harness::connected_with_callback();
    harness.handle(subscribe(WaiterId(2)));
    assert_eq!(
        harness.handle(Event::TokenFetched {
            token: None,
            generation: 1,
        }),
        [join("1"), schedule_join_timeout("1")]
    );
}

#[test]
fn ignores_the_result_of_a_fetch_not_in_flight() {
    let mut harness = Harness::connected_with_callback();
    harness.handle(subscribe(WaiterId(2)));
    assert_eq!(harness.handle(fetched("t1", 2)), []);
}

#[test]
fn drops_a_fetched_token_when_the_app_set_a_newer_one() {
    let mut harness = Harness::connected_with_callback();
    harness.handle(subscribe(WaiterId(2)));
    assert_eq!(harness.handle(set_auth("t2")), [publish_token("t2")]);
    assert_eq!(
        harness.handle(fetched("t1", 1)),
        [join_with("1", Some("t2")), schedule_join_timeout("1")]
    );
}

#[test]
fn does_not_ask_the_callback_again_within_the_interval() {
    let mut harness = Harness::subscribed_with_callback();
    harness.advance(TOKEN_REFRESH_INTERVAL - Duration::from_millis(1));
    assert_eq!(harness.handle(Event::SetAuth(None)), []);
}

#[test]
fn asks_the_callback_again_once_the_interval_passed() {
    let mut harness = Harness::subscribed_with_callback();
    harness.advance(TOKEN_REFRESH_INTERVAL);
    assert_eq!(harness.handle(Event::SetAuth(None)), [fetch(2)]);
}

#[test]
fn does_nothing_on_a_refresh_without_a_callback() {
    let mut harness = Harness::subscribed(SocketId(1));
    assert_eq!(harness.handle(Event::SetAuth(None)), []);
}

#[test]
fn sends_a_token_the_callback_changed_to_a_subscribed_channel() {
    let mut harness = Harness::subscribed_with_callback();
    harness.advance(TOKEN_REFRESH_INTERVAL);
    harness.handle(Event::SetAuth(None));
    assert_eq!(
        harness.handle(fetched("t2", 2)),
        [publish_token("t2"), push_token("1", "2", "t2")]
    );
}

#[test]
fn sends_the_api_key_to_a_subscribed_channel_when_the_callback_clears_the_token() {
    let mut harness = Harness::subscribed_with_callback();
    harness.advance(TOKEN_REFRESH_INTERVAL);
    harness.handle(Event::SetAuth(None));
    assert_eq!(
        harness.handle(Event::TokenFetched {
            token: None,
            generation: 2,
        }),
        [
            Effect::PublishAccessToken(None),
            push_token("1", "2", API_KEY)
        ]
    );
}

#[test]
fn schedules_the_refresh_the_leeway_before_exp() {
    let mut harness = Harness::connected_with_callback();
    let token = jwt(START_DATE.as_secs() + 3600);
    assert_eq!(
        harness.handle(set_auth(&token)),
        [
            publish_token(&token),
            Effect::Schedule(
                TimerId::TokenRefresh,
                Duration::from_secs(3600) - TOKEN_REFRESH_LEEWAY,
            )
        ]
    );
}

#[test]
fn schedules_the_refresh_no_sooner_than_the_interval() {
    let mut harness = Harness::connected_with_callback();
    let token = jwt(START_DATE.as_secs() + 30);
    assert_eq!(
        harness.handle(set_auth(&token)),
        [
            publish_token(&token),
            Effect::Schedule(TimerId::TokenRefresh, TOKEN_REFRESH_INTERVAL)
        ]
    );
}

#[test]
fn schedules_no_refresh_without_a_callback() {
    let mut harness = Harness::connected(SocketId(1));
    let token = jwt(START_DATE.as_secs() + 3600);
    assert_eq!(harness.handle(set_auth(&token)), [publish_token(&token)]);
}

#[test]
fn schedules_no_refresh_for_a_token_that_is_not_a_jwt() {
    let mut harness = Harness::connected_with_callback();
    assert_eq!(
        harness.handle(set_auth("not.a-jwt")),
        [publish_token("not.a-jwt")]
    );
}

#[test]
fn caps_the_refresh_at_one_year() {
    let mut harness = Harness::connected_with_callback();
    let token = jwt(u64::MAX / 4);
    assert_eq!(
        harness.handle(set_auth(&token)),
        [
            publish_token(&token),
            Effect::Schedule(
                TimerId::TokenRefresh,
                Duration::from_secs(365 * 24 * 60 * 60) - TOKEN_REFRESH_LEEWAY,
            )
        ]
    );
}

#[test]
fn asks_the_callback_when_the_refresh_timer_fires() {
    let mut harness = Harness::subscribed_with_callback();
    harness.advance(TOKEN_REFRESH_INTERVAL);
    assert_eq!(
        harness.handle(Event::TimerFired(TimerId::TokenRefresh)),
        [fetch(2)]
    );
}

#[test]
fn starts_the_refresh_timer_when_the_socket_opens() {
    let mut harness = Harness::with_callback();
    harness.handle(set_auth(&jwt(START_DATE.as_secs() + 3600)));
    harness.handle(connect(WaiterId(1)));
    assert_eq!(
        harness.handle(Event::SocketOpened(SocketId(1))),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Connected),
            Effect::InstallSocket(SocketId(1)),
            Effect::Schedule(TimerId::Heartbeat, HEARTBEAT_INTERVAL),
            Effect::Schedule(
                TimerId::TokenRefresh,
                Duration::from_secs(3600) - TOKEN_REFRESH_LEEWAY,
            ),
            Effect::Resume(WaiterId(1), Outcome::Success),
        ]
    );
}

#[test]
fn stops_the_refresh_timer_when_the_client_disconnects() {
    let mut harness = Harness::connected_with_callback();
    harness.handle(set_auth(&jwt(START_DATE.as_secs() + 3600)));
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
            Effect::Cancel(TimerId::TokenRefresh),
        ]
    );
}

#[test]
fn asks_the_callback_on_a_heartbeat_once_the_interval_passed() {
    let mut harness = Harness::subscribed_with_callback();
    harness.advance(HEARTBEAT_INTERVAL);
    assert_eq!(
        harness.handle(Event::TimerFired(TimerId::Heartbeat)),
        [
            Effect::Send(Message {
                join_ref: None,
                ref_: Some("2".to_owned()),
                topic: "phoenix".to_owned(),
                event: "heartbeat".to_owned(),
                payload: serde_json::Map::new(),
            }),
            Effect::PublishHeartbeat(crate::HeartbeatEvent::Sent),
            Effect::Schedule(TimerId::Heartbeat, HEARTBEAT_INTERVAL),
            fetch(2),
        ]
    );
}

#[test]
fn rejoins_with_a_fresh_token_after_an_expired_one() {
    let mut harness = Harness::connected_with_callback();
    harness.handle(subscribe(WaiterId(2)));
    harness.handle(fetched("t1", 1));
    assert_eq!(
        harness.handle(expired("1")),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 2 }),
            fetch(2),
            cancel_join_timeout("1"),
        ]
    );
    assert_eq!(
        harness.handle(fetched("t2", 2)),
        [
            publish_token("t2"),
            join_with("2", Some("t2")),
            schedule_join_timeout("2")
        ]
    );
}

#[test]
fn fails_the_subscribe_on_a_second_expired_token_in_a_row() {
    let mut harness = Harness::connected_with_callback();
    harness.handle(subscribe(WaiterId(2)));
    harness.handle(fetched("t1", 1));
    harness.handle(expired("1"));
    harness.handle(fetched("t2", 2));
    assert_eq!(
        harness.handle(expired("2")),
        [
            Effect::Resume(WaiterId(2), Outcome::Failure(expired_error())),
            channel_status(RealtimeChannelStatus::Failed(expired_error())),
            cancel_join_timeout("2"),
        ]
    );
}

#[test]
fn refreshes_an_expired_token_again_after_another_failure() {
    let mut harness = Harness::connected_with_callback();
    harness.handle(subscribe(WaiterId(2)));
    harness.handle(fetched("t1", 1));
    harness.handle(expired("1"));
    harness.handle(fetched("t2", 2));
    harness.handle(Event::TimerFired(join_timeout("2")));
    harness.advance(Duration::from_secs(1));
    // Within the interval, the rejoin goes out with the stored token.
    harness.handle(Event::TimerFired(REJOIN));
    assert_eq!(
        harness.handle(expired("3")),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 4 }),
            fetch(3),
            cancel_join_timeout("3"),
        ]
    );
}

#[test]
fn rejoins_at_once_after_an_expired_token_without_a_callback() {
    let mut harness = Harness::connected(SocketId(1));
    harness.handle(set_auth("t1"));
    harness.handle(subscribe(WaiterId(2)));
    assert_eq!(
        harness.handle(expired("1")),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 2 }),
            join_with("2", Some("t1")),
            schedule_join_timeout("2"),
            cancel_join_timeout("1"),
        ]
    );
}

#[test]
fn waits_for_the_call_after_the_one_in_flight_when_a_token_expired() {
    let mut harness = Harness::connected_with_callback();
    harness.handle(subscribe(WaiterId(2)));
    harness.handle(fetched("t1", 1));
    harness.advance(TOKEN_REFRESH_INTERVAL);
    harness.handle(Event::SetAuth(None));
    assert_eq!(
        harness.handle(expired("1")),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 2 }),
            cancel_join_timeout("1"),
        ]
    );
    assert_eq!(
        harness.handle(fetched("t2", 2)),
        [publish_token("t2"), fetch(3)]
    );
    assert_eq!(
        harness.handle(fetched("t3", 3)),
        [
            publish_token("t3"),
            join_with("2", Some("t3")),
            schedule_join_timeout("2")
        ]
    );
}

#[test]
fn waits_for_the_next_socket_when_the_socket_closes_during_a_fetch() {
    let mut harness = Harness::connected_with_callback();
    harness.handle(subscribe(WaiterId(2)));
    harness.handle(Event::SocketClosed {
        code: None,
        reason: None,
    });
    harness.handle(Event::TimerFired(TimerId::Reconnect));
    harness.handle(fetched("t1", 1));
    assert_eq!(
        harness.handle(Event::SocketOpened(SocketId(2))),
        [
            Effect::PublishClientStatus(RealtimeClientStatus::Connected),
            Effect::InstallSocket(SocketId(2)),
            Effect::Schedule(TimerId::Heartbeat, HEARTBEAT_INTERVAL),
            join_with("1", Some("t1")),
            schedule_join_timeout("1"),
        ]
    );
}

#[test]
fn unsubscribes_a_channel_waiting_for_a_token_without_a_leave() {
    let mut harness = Harness::connected_with_callback();
    harness.handle(subscribe(WaiterId(2)));
    assert_eq!(
        harness.handle(unsubscribe(WaiterId(3))),
        [
            Effect::Resume(WaiterId(2), Outcome::Cancelled),
            channel_status(RealtimeChannelStatus::Unsubscribed),
            Effect::Resume(WaiterId(3), Outcome::Success),
        ]
    );
}

#[test]
fn reads_no_expiry_from_a_token_whose_exp_is_not_a_number() {
    let mut harness = Harness::connected_with_callback();
    let token = format!(
        "eyJhbGciOiJIUzI1NiJ9.{}.signature",
        encode_base64_url(br#"{"exp":"soon"}"#)
    );
    assert_eq!(harness.handle(set_auth(&token)), [publish_token(&token)]);
}

#[test]
fn schedules_the_refresh_for_a_jwt_the_callback_returned() {
    let mut harness = Harness::connected_with_callback();
    harness.handle(subscribe(WaiterId(2)));
    let token = jwt(START_DATE.as_secs() + 3600);
    assert_eq!(
        harness.handle(fetched(&token, 1)),
        [
            publish_token(&token),
            Effect::Schedule(
                TimerId::TokenRefresh,
                Duration::from_secs(3600) - TOKEN_REFRESH_LEEWAY,
            ),
            join_with("1", Some(&token)),
            schedule_join_timeout("1"),
        ]
    );
}

#[test]
fn refreshes_an_expired_token_again_after_a_new_subscribe() {
    let mut harness = Harness::connected_with_callback();
    harness.handle(subscribe(WaiterId(2)));
    harness.handle(fetched("t1", 1));
    harness.handle(expired("1"));
    harness.handle(fetched("t2", 2));
    harness.handle(expired("2"));
    harness.handle(subscribe(WaiterId(3)));
    assert_eq!(
        harness.handle(expired("3")),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 2 }),
            fetch(3),
            cancel_join_timeout("3"),
        ]
    );
}

#[test]
fn refreshes_an_expired_token_again_after_a_lost_socket() {
    let mut harness = Harness::connected_with_callback();
    harness.handle(subscribe(WaiterId(2)));
    harness.handle(fetched("t1", 1));
    harness.handle(expired("1"));
    harness.handle(Event::SocketClosed {
        code: None,
        reason: None,
    });
    harness.handle(fetched("t2", 2));
    harness.handle(Event::TimerFired(TimerId::Reconnect));
    harness.handle(Event::SocketOpened(SocketId(2)));
    assert_eq!(
        harness.handle(expired("2")),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 3 }),
            fetch(3),
            cancel_join_timeout("2"),
        ]
    );
}

#[test]
fn refreshes_an_expired_token_again_after_a_disconnect() {
    let mut harness = Harness::subscribed_with_callback();
    harness.handle(Event::SocketClosed {
        code: None,
        reason: None,
    });
    harness.handle(Event::TimerFired(TimerId::Reconnect));
    harness.handle(Event::SocketOpened(SocketId(2)));
    harness.handle(expired("2"));
    harness.handle(Event::DisconnectRequested {
        code: None,
        reason: None,
    });
    harness.handle(fetched("t2", 2));
    harness.handle(connect(WaiterId(5)));
    harness.handle(Event::SocketOpened(SocketId(3)));
    assert_eq!(
        harness.handle(expired("1")),
        [
            channel_status(RealtimeChannelStatus::Subscribing { attempt: 3 }),
            fetch(3),
            cancel_join_timeout("1"),
        ]
    );
}

#[test]
fn does_not_ask_the_callback_on_a_heartbeat_within_the_interval() {
    let mut harness = Harness::subscribed_with_callback();
    harness.advance(Duration::from_secs(20));
    harness.handle(Event::SetAuth(None));
    harness.handle(fetched("t2", 2));
    harness.advance(Duration::from_secs(5));
    assert_eq!(
        harness.handle(Event::TimerFired(TimerId::Heartbeat)),
        [
            Effect::Send(Message {
                join_ref: None,
                ref_: Some("3".to_owned()),
                topic: "phoenix".to_owned(),
                event: "heartbeat".to_owned(),
                payload: serde_json::Map::new(),
            }),
            Effect::PublishHeartbeat(crate::HeartbeatEvent::Sent),
            Effect::Schedule(TimerId::Heartbeat, HEARTBEAT_INTERVAL),
        ]
    );
}

#[test]
fn keeps_the_fetch_in_flight_when_the_app_sets_the_same_token() {
    let mut harness = Harness::connected_with_callback();
    harness.handle(set_auth("t0"));
    harness.handle(subscribe(WaiterId(2)));
    assert_eq!(harness.handle(set_auth("t0")), []);
    assert_eq!(
        harness.handle(fetched("t1", 2)),
        [
            publish_token("t1"),
            join_with("1", Some("t1")),
            schedule_join_timeout("1")
        ]
    );
}

#[test]
fn schedules_no_refresh_for_a_token_set_while_disconnected() {
    let mut harness = Harness::with_callback();
    assert_eq!(
        harness.handle(set_auth(&jwt(START_DATE.as_secs() + 3600))),
        [publish_token(&jwt(START_DATE.as_secs() + 3600))]
    );
}

#[test]
fn reads_no_expiry_from_a_token_with_an_empty_signature() {
    let mut harness = Harness::connected_with_callback();
    let token = format!(
        "eyJhbGciOiJub25lIn0.{}.",
        encode_base64_url(format!(r#"{{"exp":{}}}"#, START_DATE.as_secs() + 3600).as_bytes())
    );
    assert_eq!(harness.handle(set_auth(&token)), [publish_token(&token)]);
}

#[test]
fn ignores_the_presence_of_the_old_join_while_refreshing_the_token() {
    let mut harness = Harness::connected_with_callback();
    harness.handle(Event::Subscribe {
        channel: CHANNEL,
        topic: TOPIC.to_owned(),
        configuration: RealtimeChannelConfiguration::new().presence_enabled(true),
        bindings: Vec::new(),
        presence: false,
        waiter: WaiterId(2),
    });
    harness.handle(fetched("t1", 1));
    harness.handle(expired("1"));
    let alice = json!({"alice": {"metas": [{"phx_ref": "r1"}]}});
    assert_eq!(
        harness.handle(server_message(
            Some("1"),
            None,
            "presence_state",
            alice.clone()
        )),
        []
    );
    assert_eq!(
        harness.machine.channels[&CHANNEL].presence.state(),
        &crate::PresenceState::default()
    );
    harness.handle(fetched("t2", 2));
    let entries: std::collections::BTreeMap<_, _> = [(
        "alice".to_owned(),
        vec![crate::PresenceEntry {
            ref_: "r1".to_owned(),
            previous_ref: None,
            payload: serde_json::Map::new(),
        }],
    )]
    .into();
    let delivery = crate::machine::Delivery::Presence {
        change: crate::PresenceChange {
            joins: entries.clone(),
            leaves: Default::default(),
        },
        state: crate::PresenceState { entries },
    };
    assert_eq!(
        harness.handle(server_message(Some("2"), None, "presence_state", alice)),
        [Effect::Deliver(CHANNEL, delivery)]
    );
}
