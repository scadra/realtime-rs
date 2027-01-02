//! Scenario tests of the machine: each feeds events and compares the whole
//! effect vector.

use std::time::Duration;

use serde_json::{Value, json};

use super::{
    AccessToken, ChannelId, CoreTime, Effect, Event, Machine, Options, Outcome, SocketId, TimerId,
    WaiterId,
};
use crate::{
    ErrorKind, RealtimeChannelConfiguration, RealtimeChannelStatus, RealtimeClientStatus,
    RealtimeError, protocol::Message,
};

mod broadcast;
mod channel_loss;
mod connection;
mod heartbeat;
mod logs;
mod postgres;
mod presence;
mod push;
mod reconnect;
mod remove;
mod shutdown;
mod subscribe;
mod token;
mod token_callback;
mod track;
mod unsubscribe;

/// The heartbeat interval of the machine under test.
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(25);

/// The join timeout of the machine under test.
const JOIN_TIMEOUT: Duration = Duration::from_secs(10);

/// The client version that the machine under test sends.
const VERSION: &str = "realtime-rs/test";

/// The wait before the machine under test disconnects once no channel is
/// left.
const IDLE_DISCONNECT: Duration = Duration::from_secs(50);

/// The jitter the harness passes, unless a test sets another.
const JITTER: f64 = 0.5;

/// The wall-clock time of the harness at its start, since the Unix epoch.
const START_DATE: Duration = Duration::from_secs(1_800_000_000);

/// The shortest time between two calls of the access token callback.
const TOKEN_REFRESH_INTERVAL: Duration = Duration::from_secs(10);

/// How long before `exp` the callback is asked for a new token.
const TOKEN_REFRESH_LEEWAY: Duration = Duration::from_secs(60);

/// The API key of the machine under test.
const API_KEY: &str = "api-key";

/// A machine under test, and the time of its next event.
struct Harness {
    machine: Machine,
    now: CoreTime,
}

impl Harness {
    /// A disconnected machine at time zero, whose client created the
    /// channel under test.
    fn new() -> Self {
        Harness::with_idle_disconnect(IDLE_DISCONNECT)
    }

    /// A machine as [`Harness::new`], which disconnects `after` once no
    /// channel is left.
    fn with_idle_disconnect(after: Duration) -> Self {
        let mut harness = Harness {
            machine: Machine::new(Options {
                heartbeat_interval: HEARTBEAT_INTERVAL,
                timeout: JOIN_TIMEOUT,
                version: VERSION.to_owned(),
                disconnect_on_empty_channels_after: after,
                has_access_token_callback: false,
                access_token_refresh_interval: TOKEN_REFRESH_INTERVAL,
                access_token_refresh_leeway: TOKEN_REFRESH_LEEWAY,
                api_key: AccessToken::new(API_KEY),
            }),
            now: CoreTime {
                elapsed: Duration::ZERO,
                jitter: JITTER,
                date: START_DATE,
            },
        };
        assert_eq!(harness.handle(Event::ChannelCreated(CHANNEL)), []);
        harness
    }

    /// Hands `event` to the machine at the current time and returns its
    /// effects.
    fn handle(&mut self, event: Event) -> Vec<Effect> {
        self.machine.handle(event, self.now)
    }

    /// Moves the time on by `by`.
    fn advance(&mut self, by: Duration) {
        self.now.elapsed += by;
        self.now.date += by;
    }

    /// A machine connected on `socket`, with every effect of getting there
    /// already checked.
    fn connected(socket: SocketId) -> Self {
        let mut harness = Harness::new();
        harness.handle(connect(WaiterId(1)));
        assert_eq!(
            harness.handle(Event::SocketOpened(socket)),
            [
                Effect::PublishClientStatus(RealtimeClientStatus::Connected),
                Effect::InstallSocket(socket),
                Effect::Schedule(TimerId::Heartbeat, HEARTBEAT_INTERVAL),
                Effect::Resume(WaiterId(1), Outcome::Success),
            ]
        );
        harness
    }
}

/// The `connect` of `waiter`.
fn connect(waiter: WaiterId) -> Event {
    Event::Connect {
        waiter: Some(waiter),
    }
}

/// A transport failure.
fn lost() -> RealtimeError {
    RealtimeError::new(ErrorKind::Transport, "lost")
}

/// The channel under test.
const CHANNEL: ChannelId = ChannelId(1);

/// The topic of the channel under test.
const TOPIC: &str = "room:lobby";

/// The topic of the channel under test on the wire.
const WIRE_TOPIC: &str = "realtime:room:lobby";

impl Harness {
    /// A machine connected on `socket` whose channel joined with ref `"1"`,
    /// with every effect of getting there already checked.
    fn subscribed(socket: SocketId) -> Self {
        let mut harness = Harness::connected(socket);
        harness.handle(subscribe(WaiterId(2)));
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

/// The `subscribe` of `waiter` on the channel under test.
fn subscribe(waiter: WaiterId) -> Event {
    Event::Subscribe {
        channel: CHANNEL,
        topic: TOPIC.to_owned(),
        configuration: RealtimeChannelConfiguration::default(),
        bindings: Vec::new(),
        presence: false,
        waiter,
    }
}

/// The `phx_join` with `ref_` of the channel under test, as supabase-swift
/// encodes it with the default configuration.
fn join(ref_: &str) -> Effect {
    join_with(ref_, None)
}

/// The `phx_join` with `ref_` of the channel under test, carrying
/// `access_token` when it is set.
fn join_with(ref_: &str, access_token: Option<&str>) -> Effect {
    let Value::Object(mut payload) = json!({
        "config": {
            "broadcast": {"ack": false, "self": false, "replication_ready": false},
            "presence": {"key": "", "enabled": false},
            "postgres_changes": [],
            "private": false,
        },
        "version": VERSION,
    }) else {
        unreachable!("the payload is an object");
    };
    if let Some(token) = access_token {
        payload.insert("access_token".to_owned(), json!(token));
    }
    Effect::Send(Message {
        join_ref: Some(ref_.to_owned()),
        ref_: Some(ref_.to_owned()),
        topic: WIRE_TOPIC.to_owned(),
        event: "phx_join".to_owned(),
        payload,
    })
}

/// A message from the server on the channel under test, for the join
/// `join_ref`.
fn server_message(
    join_ref: Option<&str>,
    ref_: Option<&str>,
    event: &str,
    payload: Value,
) -> Event {
    let Value::Object(payload) = payload else {
        unreachable!("the payload is an object");
    };
    Event::MessageReceived(Message {
        join_ref: join_ref.map(str::to_owned),
        ref_: ref_.map(str::to_owned),
        topic: WIRE_TOPIC.to_owned(),
        event: event.to_owned(),
        payload,
    })
}

/// The server's reply with `status` and `response` to the join `ref_`.
fn reply(ref_: &str, status: &str, response: Value) -> Event {
    server_message(
        Some(ref_),
        Some(ref_),
        "phx_reply",
        json!({"status": status, "response": response}),
    )
}

/// A status of the channel under test.
fn channel_status(status: RealtimeChannelStatus) -> Effect {
    Effect::PublishChannelStatus(CHANNEL, status)
}

/// The timeout of the join `ref_` of the channel under test.
fn join_timeout(ref_: &str) -> TimerId {
    TimerId::JoinTimeout {
        channel: CHANNEL,
        ref_: ref_.to_owned(),
    }
}

/// Starts the timeout of the join `ref_` of the channel under test.
fn schedule_join_timeout(ref_: &str) -> Effect {
    Effect::Schedule(join_timeout(ref_), JOIN_TIMEOUT)
}

/// Stops the timeout of the join `ref_` of the channel under test.
fn cancel_join_timeout(ref_: &str) -> Effect {
    Effect::Cancel(join_timeout(ref_))
}

/// The rejoin timer of the channel under test.
const REJOIN: TimerId = TimerId::Rejoin { channel: CHANNEL };

/// The disconnect of the caller, with the defaults.
fn disconnect() -> Event {
    Event::DisconnectRequested {
        code: None,
        reason: None,
    }
}

/// The `unsubscribe` of `waiter` on the channel under test.
fn unsubscribe(waiter: WaiterId) -> Event {
    Event::Unsubscribe {
        channel: CHANNEL,
        waiter,
    }
}

/// The `phx_leave` with `ref_` that ends the join `join_ref` of the channel
/// under test.
fn leave(join_ref: &str, ref_: &str) -> Effect {
    Effect::Send(Message {
        join_ref: Some(join_ref.to_owned()),
        ref_: Some(ref_.to_owned()),
        topic: WIRE_TOPIC.to_owned(),
        event: "phx_leave".to_owned(),
        payload: serde_json::Map::new(),
    })
}

/// The timeout of the leave `ref_` of the channel under test.
fn leave_timeout(ref_: &str) -> TimerId {
    TimerId::LeaveTimeout {
        channel: CHANNEL,
        ref_: ref_.to_owned(),
    }
}

/// The removal of the channel under test for `waiter`.
fn remove(waiter: WaiterId) -> Event {
    Event::RemoveChannel {
        channel: CHANNEL,
        waiter,
    }
}
