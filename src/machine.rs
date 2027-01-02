//! The Sans-IO core (the *machine*): the Realtime protocol as a synchronous
//! state machine, on the model of supabase-swift's `RealtimeCore`.
//!
//! It decides everything and does nothing. [`Machine::handle`] updates the
//! state and returns the effects for the shell to run, in order. It has no
//! clock, no tasks and no socket: the shell passes the time in, and runs the
//! timers. So a test drives it event by event and compares the effects with
//! `==`.

mod connection;
mod inbound;
mod leave;
mod push;
mod subscribe;
#[cfg(test)]
mod tests;
mod token;

use std::{
    collections::{BTreeMap, BTreeSet},
    fmt,
    time::Duration,
};

use serde_json::{Map, Value};

use crate::{
    BroadcastMessage, HeartbeatEvent, PostgresChange, PostgresChangesOptions, PresenceChange,
    PresenceState, RealtimeChannelConfiguration, RealtimeChannelEvent, RealtimeChannelStatus,
    RealtimeClientStatus, RealtimeError,
    postgres_change::ServerPostgresBinding,
    presence::PresenceTracker,
    protocol::{DecodedBroadcast, FramePayload, Message},
};

use token::{TokenFetchResult, Tokens};

/// One caller that waits in the shell until the machine ends its wait with
/// [`Effect::Resume`]. The shell issues it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct WaiterId(pub(crate) u64);

/// One connect attempt and the socket it opens. The shell issues it and
/// keeps the socket, which the machine cannot hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct SocketId(pub(crate) u64);

/// An access token. Its `Debug` hides it.
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct AccessToken(String);

impl AccessToken {
    /// The token `token`.
    pub(crate) fn new(token: impl Into<String>) -> Self {
        AccessToken(token.into())
    }

    /// The token.
    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for AccessToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("AccessToken(<redacted>)")
    }
}

/// One channel the client created. The shell issues it, and every event and
/// effect for the channel carries it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct ChannelId(pub(crate) u64);

/// One presence stream of a channel. The shell issues it, so the machine
/// can end a stream it does not accept.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct StreamId(pub(crate) u64);

/// When an event happens. The machine has no clock and no random source, so
/// the shell passes both in.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct CoreTime {
    /// The time since the client was created.
    pub(crate) elapsed: Duration,
    /// A random number from 0 to 1, for the jitter of the reconnect wait.
    pub(crate) jitter: f64,
    /// The wall-clock time since the Unix epoch, which a token's `exp`
    /// counts in.
    pub(crate) date: Duration,
}

/// A timer the machine starts with [`Effect::Schedule`]. Scheduling an id
/// again replaces its pending timer.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub(crate) enum TimerId {
    /// The next heartbeat is due, and the previous one must have been
    /// acknowledged.
    Heartbeat,
    /// The wait before the next reconnect attempt is over.
    Reconnect,
    /// The join `ref_` of `channel` had no reply in time.
    JoinTimeout {
        /// The channel.
        channel: ChannelId,
        /// The ref of the join.
        ref_: String,
    },
    /// The wait before the next join attempt of `channel` is over.
    Rejoin {
        /// The channel.
        channel: ChannelId,
    },
    /// No channel was left for the wait of
    /// [`Options::disconnect_on_empty_channels_after`].
    IdleDisconnect,
    /// The leave `ref_` of `channel` had no `phx_close` in time.
    LeaveTimeout {
        /// The channel.
        channel: ChannelId,
        /// The ref of the leave.
        ref_: String,
    },
    /// The access token is about to expire: the callback is asked for a new
    /// one.
    TokenRefresh,
    /// The push `ref_` of `channel` had no reply in time.
    PushTimeout {
        /// The channel.
        channel: ChannelId,
        /// The ref of the push.
        ref_: String,
    },
}

/// How a wait ends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// The call succeeded.
    Success,
    /// The call failed with this error.
    Failure(RealtimeError),
    /// The wait ended with no outcome: a disconnect interrupted it, or its
    /// caller stopped waiting.
    Cancelled,
}

/// What happened, for the machine to handle.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Event {
    /// `connect` was called, or a subscribe needs a socket. The waiter
    /// resumes once the attempt ends.
    Connect {
        /// The caller of `connect`; `None` for a subscribe.
        waiter: Option<WaiterId>,
    },
    /// The transport opened the socket of this attempt.
    SocketOpened(SocketId),
    /// The transport failed to open a socket.
    SocketOpenFailed(RealtimeError),
    /// `disconnect` was called.
    DisconnectRequested {
        /// The close code to send; `None` sends a normal closure.
        code: Option<u16>,
        /// The close reason to send; `None` sends "Client disconnect".
        reason: Option<String>,
    },
    /// The server closed the current socket.
    SocketClosed {
        /// The close code; `None` when the server sent none.
        code: Option<u16>,
        /// The close reason; `None` when the server sent none.
        reason: Option<String>,
    },
    /// The current socket failed, such as a heartbeat that was never
    /// acknowledged.
    SocketFailed(RealtimeError),
    /// The server sent a message on the current socket.
    MessageReceived(Message),
    /// The server sent a broadcast in a binary frame on the current socket.
    BinaryBroadcastReceived(DecodedBroadcast),
    /// A timer that the machine scheduled is due.
    TimerFired(TimerId),
    /// A caller stopped waiting.
    WaiterCancelled(WaiterId),
    /// `broadcast` was called on a channel.
    Broadcast {
        /// The channel.
        channel: ChannelId,
        /// The event name.
        event: String,
        /// The payload.
        payload: FramePayload,
        /// The frame metadata, such as `{"persist": true}`. `None` sends
        /// none.
        metadata: Option<Map<String, Value>>,
        /// The caller, which resumes once the frame is queued, or fails.
        waiter: WaiterId,
    },
    /// A message that waits for the server's reply was sent on a channel,
    /// such as a `presence` track, as supabase-swift's `push`.
    Push {
        /// The channel.
        channel: ChannelId,
        /// The event name.
        event: String,
        /// The payload.
        payload: Map<String, Value>,
        /// The caller, which resumes once the server replies, or fails.
        waiter: WaiterId,
    },
    /// `subscribe` was called on a channel.
    Subscribe {
        /// The channel.
        channel: ChannelId,
        /// Its topic, without the `realtime:` prefix.
        topic: String,
        /// Its options, which the record of the channel keeps from its
        /// first subscribe.
        configuration: RealtimeChannelConfiguration,
        /// The options of its open Postgres changes streams, in the order
        /// they were opened, which the join sends.
        bindings: Vec<PostgresChangesOptions>,
        /// Whether a presence stream is open, which turns presence on for
        /// the joins of a new subscription.
        presence: bool,
        /// The caller, which resumes once the join is confirmed or fails.
        waiter: WaiterId,
    },
    /// The client created `channel`.
    ChannelCreated(ChannelId),
    /// A Postgres changes stream was opened on a channel.
    BindingsChanged {
        /// The channel.
        channel: ChannelId,
        /// The options of its open Postgres changes streams, in the order
        /// they were opened.
        bindings: Vec<PostgresChangesOptions>,
    },
    /// A presence stream was opened on a channel.
    PresenceStreamOpened {
        /// The channel.
        channel: ChannelId,
        /// The stream.
        stream: StreamId,
    },
    /// `set_auth` was called. `None` asks the access token callback.
    SetAuth(Option<AccessToken>),
    /// The access token callback returned for fetch `generation`. `None`
    /// means no signed-in user.
    TokenFetched {
        /// The token.
        token: Option<AccessToken>,
        /// The fetch.
        generation: u64,
    },
    /// The access token callback failed or did not return in time for
    /// fetch `generation`.
    TokenFetchFailed {
        /// The fetch.
        generation: u64,
    },
    /// `remove_channel` was called on a channel.
    RemoveChannel {
        /// The channel.
        channel: ChannelId,
        /// The caller, which resumes once the channel is removed.
        waiter: WaiterId,
    },
    /// `unsubscribe` was called on a channel.
    Unsubscribe {
        /// The channel.
        channel: ChannelId,
        /// The caller, which resumes once the channel is unsubscribed.
        waiter: WaiterId,
    },
}

/// What the shell does once the state is updated, in the order the machine
/// returns them.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Effect {
    /// Starts a connect attempt, with a new [`SocketId`].
    OpenSocket,
    /// Starts reading the socket that opened.
    InstallSocket(SocketId),
    /// Closes a socket, either the current one or one that opened too late.
    CloseSocket {
        /// The socket to close.
        socket: SocketId,
        /// The close code; `None` sends a normal closure.
        code: Option<u16>,
        /// The close reason.
        reason: String,
    },
    /// Stops reading the socket that went away.
    StopSocketLoops,
    /// Cancels every task the client owns: a connect attempt in flight and
    /// the timers too.
    CancelAllTasks,
    /// Sends a message on the current socket, after the ones sent before.
    Send(Message),
    /// Starts a timer that fires `after` from now, and replaces the pending
    /// one of the same id.
    Schedule(TimerId, Duration),
    /// Stops a pending timer.
    Cancel(TimerId),
    /// Ends the wait of a caller.
    Resume(WaiterId, Outcome),
    /// Publishes a new connection status.
    PublishClientStatus(RealtimeClientStatus),
    /// Publishes the stored token, which an HTTP broadcast sends; `None`
    /// sends only the API key.
    PublishAccessToken(Option<AccessToken>),
    /// Publishes a step of the heartbeat cycle.
    PublishHeartbeat(HeartbeatEvent),
    /// Publishes a new status of a channel.
    PublishChannelStatus(ChannelId, RealtimeChannelStatus),
    /// Ends the status streams of a channel that is gone, and spends its
    /// handles.
    FinishChannel(ChannelId),
    /// Calls the access token callback, and reports its result as fetch
    /// `generation`.
    FetchAccessToken {
        /// The fetch.
        generation: u64,
    },
    /// Sends a broadcast as a binary frame on the current socket, after the
    /// messages sent before.
    SendBroadcast {
        /// The `ref` of the channel's join.
        join_ref: String,
        /// The broadcast's own ref.
        ref_: String,
        /// The topic on the wire, with its `realtime:` prefix.
        topic: String,
        /// The event name.
        event: String,
        /// The payload.
        payload: FramePayload,
        /// The frame metadata, such as `{"persist": true}`. `None` sends
        /// none.
        metadata: Option<Map<String, Value>>,
    },
    /// Hands `Delivery` to the streams of a channel.
    Deliver(ChannelId, Delivery),
    /// Ends a presence stream that the channel does not accept.
    EndPresenceStream {
        /// The channel.
        channel: ChannelId,
        /// The stream.
        stream: StreamId,
    },
}

/// One element for the streams of a channel.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Delivery {
    /// A broadcast, for the streams of its event.
    Broadcast(BroadcastMessage),
    /// A Postgres change, for the streams that one of the bindings the
    /// server matched it to fits.
    PostgresChange {
        /// The change.
        change: PostgresChange,
        /// The bindings the server echoed whose ids the change names.
        matched: Vec<ServerPostgresBinding>,
    },
    /// An event the server reports about the channel, for its event
    /// streams.
    Event(RealtimeChannelEvent),
    /// A presence sync that changed the entries of the channel, for its
    /// presence streams.
    Presence {
        /// The entries that joined and left.
        change: PresenceChange,
        /// The state the sync left.
        state: PresenceState,
    },
}

/// The state of the connection.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Connection {
    /// Idle or stopped, with the error when a failure, not the caller,
    /// stopped the client.
    Disconnected(Option<RealtimeError>),
    /// The transport opens a socket.
    Connecting {
        /// The number of the attempt, from 1.
        attempt: u32,
    },
    /// The socket is open.
    Connected(SocketId),
    /// Waits `retry_in` before attempt `attempt + 1`, after attempt
    /// `attempt` failed or the socket dropped with `last_error`.
    Reconnecting {
        /// The attempt that failed; 1 after a drop.
        attempt: u32,
        /// The wait before the next attempt.
        retry_in: Duration,
        /// Why the connection went away.
        last_error: RealtimeError,
    },
}

impl Connection {
    /// The status the client publishes for this state.
    fn status(&self) -> RealtimeClientStatus {
        match self {
            Connection::Disconnected(error) => RealtimeClientStatus::Disconnected(error.clone()),
            Connection::Connecting { attempt } => {
                RealtimeClientStatus::Connecting { attempt: *attempt }
            }
            Connection::Connected(_) => RealtimeClientStatus::Connected,
            Connection::Reconnecting {
                attempt,
                retry_in,
                last_error,
            } => RealtimeClientStatus::Reconnecting {
                attempt: *attempt,
                retry_in: *retry_in,
                last_error: last_error.clone(),
            },
        }
    }
}

/// The settings the machine runs with.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Options {
    /// The time between heartbeats.
    pub(crate) heartbeat_interval: Duration,
    /// How long a join, or a push that waits for its reply, waits, as
    /// supabase-swift's `requestTimeout`.
    pub(crate) timeout: Duration,
    /// The client name and version that a join sends, as supabase-swift's
    /// `X-Client-Info`.
    pub(crate) version: String,
    /// How long the socket stays open once no channel is left. Zero
    /// disconnects at once.
    pub(crate) disconnect_on_empty_channels_after: Duration,
    /// Whether the client has an access token callback.
    pub(crate) has_access_token_callback: bool,
    /// The shortest time between two calls of the access token callback.
    pub(crate) access_token_refresh_interval: Duration,
    /// How long before the token's `exp` the callback is asked for a new
    /// one.
    pub(crate) access_token_refresh_leeway: Duration,
    /// The API key, which a joined channel gets in place of a cleared token.
    pub(crate) api_key: AccessToken,
}

/// What the machine knows about one channel, as supabase-swift's
/// `ChannelRecord`. The first subscribe creates it.
#[derive(Clone, Debug, PartialEq, Eq)]
struct ChannelRecord {
    /// The topic on the WebSocket, with the `realtime:` prefix.
    wire_topic: String,
    /// The options the channel joins with.
    configuration: RealtimeChannelConfiguration,
    /// The options of the Postgres changes streams the last subscribe
    /// found open, or a later stream, which its joins send, as
    /// supabase-swift's `JoinSnapshot.bindings`.
    bindings: Vec<PostgresChangesOptions>,
    /// The bindings its last `phx_join` sent.
    joined_bindings: Vec<PostgresChangesOptions>,
    /// The bindings the server echoed in its last join reply, with the ids
    /// its change frames name.
    server_changes: Vec<ServerPostgresBinding>,
    /// The presence entries the server sent the channel.
    presence: PresenceTracker,
    /// Whether a presence stream was open when the subscription started,
    /// so its joins turn presence on, as supabase-swift's
    /// `JoinSnapshot.presenceEnabled`.
    presence_requested: bool,
    phase: Phase,
    /// The ref of the join that timed out while the channel waits to rejoin.
    /// A late `ok` for it still confirms the join.
    timed_out_join_ref: Option<String>,
    /// The callers of `subscribe` waiting for the join, in call order.
    subscribe_waiters: Vec<WaiterId>,
    /// The callers of `unsubscribe` waiting for the leave, in call order.
    leave_waiters: Vec<WaiterId>,
    /// The callers of the pushes that wait for the server's reply, by the
    /// ref of the push.
    pending_pushes: BTreeMap<String, WaiterId>,
    /// Whether the client started the join in flight on its own, after a
    /// socket loss or a `phx_error`.
    is_automatic_rejoin: bool,
    /// Whether `remove_channel` removed the channel: it ends once its leave
    /// does.
    is_removing: bool,
    /// The access token the channel last sent, in its `phx_join` or in a
    /// later `access_token`.
    sent_access_token: Option<AccessToken>,
    /// Whether the channel already rejoined with a fresh token after the
    /// server refused an expired one, in this run of refusals.
    has_refreshed_expired_token: bool,
    /// The error of the server's `system` error on the current join: the
    /// `phx_close` that follows fails the channel with it.
    shutdown_error: Option<RealtimeError>,
}

impl ChannelRecord {
    /// A channel of `topic` with `configuration` that has not joined.
    fn new(topic: &str, configuration: RealtimeChannelConfiguration) -> Self {
        ChannelRecord {
            wire_topic: format!("realtime:{topic}"),
            configuration,
            bindings: Vec::new(),
            joined_bindings: Vec::new(),
            server_changes: Vec::new(),
            presence: PresenceTracker::default(),
            presence_requested: false,
            phase: Phase::Unsubscribed,
            timed_out_join_ref: None,
            subscribe_waiters: Vec::new(),
            leave_waiters: Vec::new(),
            pending_pushes: BTreeMap::new(),
            is_automatic_rejoin: false,
            is_removing: false,
            sent_access_token: None,
            has_refreshed_expired_token: false,
            shutdown_error: None,
        }
    }

    /// Whether the joins of the subscription ask the server for presence,
    /// as supabase-swift's `joinsWithPresence`.
    fn joins_with_presence(&self) -> bool {
        self.presence_requested || self.configuration.presence_enabled
    }

    /// Whether a presence stream opened now gets events, as
    /// supabase-swift's `acceptsPresenceStream`. Before a subscription
    /// starts, the stream turns presence on for it. Once it started, its
    /// joins must ask for presence.
    fn accepts_presence_stream(&self) -> bool {
        match self.phase {
            Phase::Unsubscribed | Phase::Failed(_) => true,
            Phase::Leaving { .. } => {
                self.subscribe_waiters.is_empty() || self.joins_with_presence()
            }
            Phase::WaitingForSocket { .. }
            | Phase::RefreshingToken { .. }
            | Phase::WaitingToRetry { .. }
            | Phase::Joining { .. }
            | Phase::Subscribed { .. } => self.joins_with_presence(),
        }
    }

    /// The ref of the join the server can still confirm, or already
    /// confirmed: the frames of the channel carry it.
    fn current_join_ref(&self) -> Option<&str> {
        match &self.phase {
            Phase::Joining { ref_, .. } | Phase::Subscribed { join_ref: ref_ } => Some(ref_),
            Phase::WaitingToRetry { .. } => self.timed_out_join_ref.as_deref(),
            Phase::Unsubscribed
            | Phase::WaitingForSocket { .. }
            | Phase::RefreshingToken { .. }
            | Phase::Leaving { .. }
            | Phase::Failed(_) => None,
        }
    }

    /// The join ref that the server's frames for the channel carry: the join
    /// a leave ends, or else the current join's.
    fn inbound_join_ref(&self) -> Option<&str> {
        match &self.phase {
            Phase::Leaving { join_ref, .. } => Some(join_ref),
            _ => self.current_join_ref(),
        }
    }

    /// The attempt with which the channel waits for the next socket after a
    /// `disconnect`, or `None` when its join ends there. A subscribed channel
    /// and a rejoin the client started go on; a first join, a leave and a
    /// removed channel end.
    fn next_socket_attempt_after_disconnect(&self) -> Option<u32> {
        if self.is_removing {
            return None;
        }
        match self.phase {
            Phase::Subscribed { .. } => Some(1),
            Phase::WaitingForSocket { attempt }
            | Phase::RefreshingToken { attempt }
            | Phase::Joining { attempt, .. } => self.is_automatic_rejoin.then_some(attempt),
            Phase::WaitingToRetry { attempt, .. } => {
                self.is_automatic_rejoin.then_some(attempt + 1)
            }
            Phase::Unsubscribed | Phase::Leaving { .. } | Phase::Failed(_) => None,
        }
    }
}

/// Where a channel is in its subscription, as supabase-swift's
/// `ChannelRecord.Phase`.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Phase {
    /// No join, and none wanted.
    Unsubscribed,
    /// Join attempt `attempt` waits for an open socket.
    WaitingForSocket {
        /// The number of the attempt, from 1.
        attempt: u32,
    },
    /// Join attempt `attempt` waits for the access token callback.
    RefreshingToken {
        /// The number of the attempt, from 1.
        attempt: u32,
    },
    /// Join attempt `attempt` was sent with `ref_` and waits for its reply.
    Joining {
        /// The ref of the join.
        ref_: String,
        /// The number of the attempt, from 1.
        attempt: u32,
    },
    /// Join attempt `attempt` failed with `last_error`; the next one goes
    /// out after `retry_in`.
    WaitingToRetry {
        /// The number of the attempt that failed.
        attempt: u32,
        /// The wait before the next attempt.
        retry_in: Duration,
        /// Why the attempt failed.
        last_error: RealtimeError,
    },
    /// The server confirmed the join `join_ref`.
    Subscribed {
        /// The ref of the join.
        join_ref: String,
    },
    /// The leave `leave_ref` of the join `join_ref` waits for the server's
    /// `phx_close`.
    Leaving {
        /// The ref of the join the leave ends.
        join_ref: String,
        /// The ref of the leave.
        leave_ref: String,
    },
    /// The subscribe stopped because a retry cannot help.
    Failed(RealtimeError),
}

impl Phase {
    /// The status the channel publishes in this phase.
    fn status(&self) -> RealtimeChannelStatus {
        match self {
            Phase::Unsubscribed => RealtimeChannelStatus::Unsubscribed,
            Phase::WaitingForSocket { attempt }
            | Phase::RefreshingToken { attempt }
            | Phase::Joining { attempt, .. } => {
                RealtimeChannelStatus::Subscribing { attempt: *attempt }
            }
            Phase::WaitingToRetry {
                attempt,
                retry_in,
                last_error,
            } => RealtimeChannelStatus::Resubscribing {
                attempt: *attempt,
                retry_in: *retry_in,
                last_error: last_error.clone(),
            },
            Phase::Subscribed { .. } => RealtimeChannelStatus::Subscribed,
            Phase::Leaving { .. } => RealtimeChannelStatus::Unsubscribing,
            Phase::Failed(error) => RealtimeChannelStatus::Failed(error.clone()),
        }
    }

    /// The timer of `channel` that this phase waits on, if any.
    fn timer(&self, channel: ChannelId) -> Option<TimerId> {
        match self {
            Phase::Joining { ref_, .. } => Some(TimerId::JoinTimeout {
                channel,
                ref_: ref_.clone(),
            }),
            Phase::WaitingToRetry { .. } => Some(TimerId::Rejoin { channel }),
            Phase::Leaving { leave_ref, .. } => Some(TimerId::LeaveTimeout {
                channel,
                ref_: leave_ref.clone(),
            }),
            Phase::Unsubscribed
            | Phase::WaitingForSocket { .. }
            | Phase::RefreshingToken { .. }
            | Phase::Subscribed { .. }
            | Phase::Failed(_) => None,
        }
    }
}

/// A heartbeat that the server has not acknowledged yet.
#[derive(Clone, Debug, PartialEq, Eq)]
struct PendingHeartbeat {
    /// Its ref, which the reply carries.
    ref_: String,
    /// When it was sent, for the latency.
    sent_at: Duration,
}

/// The Realtime protocol as a synchronous state machine.
#[derive(Debug)]
pub(crate) struct Machine {
    options: Options,
    /// The time of the event being handled.
    now: CoreTime,
    connection: Connection,
    /// The callers of `connect` waiting for the attempt in flight, in call
    /// order.
    connect_waiters: Vec<WaiterId>,
    /// The last message ref issued; the next is one more.
    last_ref: u64,
    /// The heartbeat sent on the current socket that the server has not
    /// acknowledged.
    pending_heartbeat: Option<PendingHeartbeat>,
    /// The channels that subscribed at least once and are not gone.
    channels: BTreeMap<ChannelId, ChannelRecord>,
    /// The channels the client created and did not remove, as the
    /// registry of the client.
    registered: BTreeSet<ChannelId>,
    /// Whether the disconnect once no channel is left is scheduled.
    idle_disconnect_pending: bool,
    /// The access token channels join with, and the order of its updates.
    tokens: Tokens,
    /// When the access token callback was last called.
    last_token_fetch: Option<Duration>,
    /// The generation of the callback call in flight.
    token_fetch_generation: Option<u64>,
    /// Whether channels whose expired token the server refused wait for a
    /// callback call after the one in flight.
    token_refetch_queued: bool,
    /// Whether [`TimerId::TokenRefresh`] is scheduled.
    token_refresh_scheduled: bool,
}

/// The name of the variant of `value`, without its fields, as
/// supabase-swift's `caseName(of:)`: a log line never shows the fields,
/// which can hold an error's message.
fn case_name(value: &impl fmt::Debug) -> String {
    let debug = format!("{value:?}");
    debug
        .split(['(', '{', ' '])
        .next()
        .unwrap_or_default()
        .to_owned()
}

/// The topic of the wire topic `wire_topic`, without the `realtime:`
/// prefix, as the app named it.
fn topic(wire_topic: &str) -> &str {
    wire_topic.strip_prefix("realtime:").unwrap_or(wire_topic)
}

impl Machine {
    /// A disconnected machine that runs with `options`.
    pub(crate) fn new(options: Options) -> Self {
        Machine {
            options,
            now: CoreTime::default(),
            connection: Connection::Disconnected(None),
            connect_waiters: Vec::new(),
            last_ref: 0,
            pending_heartbeat: None,
            channels: BTreeMap::new(),
            registered: BTreeSet::new(),
            idle_disconnect_pending: false,
            tokens: Tokens::default(),
            last_token_fetch: None,
            token_fetch_generation: None,
            token_refetch_queued: false,
            token_refresh_scheduled: false,
        }
    }

    /// Handles `event`, which happened at `at`, and returns the effects for
    /// the shell to run, in order.
    pub(crate) fn handle(&mut self, event: Event, at: CoreTime) -> Vec<Effect> {
        self.now = at;
        match event {
            Event::Connect { waiter } => self.connect(waiter),
            Event::WaiterCancelled(waiter) => self.cancel_waiter(waiter),
            Event::SocketOpened(_) | Event::SocketOpenFailed(_) => {
                let previous = self.connection.clone();
                let mut effects = self.transition_connection(event);
                if self.connection != previous {
                    effects.extend(self.connect_attempt_ended());
                }
                effects
            }
            Event::SocketClosed { .. } | Event::SocketFailed(_) => self.socket_went_away(event),
            Event::DisconnectRequested { .. } => {
                let mut effects = self.transition_connection(event);
                effects.extend(self.disconnect_channels());
                effects
            }
            Event::TimerFired(TimerId::Heartbeat) => self.heartbeat_timer_fired(),
            Event::TimerFired(TimerId::Reconnect) => self.transition_connection(event),
            Event::TimerFired(TimerId::IdleDisconnect) => {
                let mut effects = self.transition_connection(Event::DisconnectRequested {
                    code: None,
                    reason: None,
                });
                effects.extend(self.disconnect_channels());
                effects
            }
            Event::TimerFired(TimerId::JoinTimeout { channel, ref_ }) => {
                self.join_timed_out(channel, &ref_)
            }
            Event::TimerFired(TimerId::Rejoin { channel }) => self.rejoin_timer_fired(channel),
            Event::TimerFired(TimerId::LeaveTimeout { channel, ref_ }) => {
                self.leave_timed_out(channel, &ref_)
            }
            Event::TimerFired(TimerId::PushTimeout { channel, ref_ }) => {
                self.push_timed_out(channel, &ref_)
            }
            Event::MessageReceived(message) => self.receive(message),
            Event::BinaryBroadcastReceived(broadcast) => self.receive_binary_broadcast(broadcast),
            Event::Broadcast {
                channel,
                event,
                payload,
                metadata,
                waiter,
            } => self.broadcast(channel, event, payload, metadata, waiter),
            Event::Push {
                channel,
                event,
                payload,
                waiter,
            } => self.push(channel, event, payload, waiter),
            Event::Subscribe {
                channel,
                topic,
                configuration,
                bindings,
                presence,
                waiter,
            } => self.subscribe(channel, &topic, configuration, bindings, presence, waiter),
            Event::Unsubscribe { channel, waiter } => self.unsubscribe(channel, waiter),
            Event::BindingsChanged { channel, bindings } => {
                self.bindings_changed(channel, bindings)
            }
            Event::PresenceStreamOpened { channel, stream } => {
                self.presence_stream_opened(channel, stream)
            }
            Event::ChannelCreated(channel) => {
                self.registered.insert(channel);
                Vec::new()
            }
            Event::RemoveChannel { channel, waiter } => self.remove_channel(channel, waiter),
            Event::SetAuth(token) => self.set_auth(token),
            Event::TokenFetched { token, generation } => {
                self.token_fetched(TokenFetchResult::Returned(token), generation)
            }
            Event::TokenFetchFailed { generation } => {
                self.token_fetched(TokenFetchResult::Failed, generation)
            }
            Event::TimerFired(TimerId::TokenRefresh) => self.token_refresh_timer_fired(),
        }
    }

    /// A new message ref: `"1"`, `"2"`, and so on.
    fn make_ref(&mut self) -> String {
        self.last_ref += 1;
        self.last_ref.to_string()
    }

    /// Ends the wait of a caller that stopped waiting, once: a later event
    /// never resumes it. The work the caller started goes on, except a
    /// subscribe: once its last caller is gone, the join rolls back. A
    /// waiter the machine already resumed is unknown, so nothing happens.
    fn cancel_waiter(&mut self, waiter: WaiterId) -> Vec<Effect> {
        if let Some(index) = self.connect_waiters.iter().position(|w| *w == waiter) {
            self.connect_waiters.remove(index);
            return vec![Effect::Resume(waiter, Outcome::Cancelled)];
        }
        for (channel, record) in &mut self.channels {
            let pending = record
                .pending_pushes
                .iter()
                .find(|(_, pushed)| **pushed == waiter)
                .map(|(ref_, _)| ref_.clone());
            if let Some(ref_) = pending {
                record.pending_pushes.remove(&ref_);
                return vec![
                    Effect::Resume(waiter, Outcome::Cancelled),
                    Effect::Cancel(TimerId::PushTimeout {
                        channel: *channel,
                        ref_,
                    }),
                ];
            }
            if let Some(index) = record.leave_waiters.iter().position(|w| *w == waiter) {
                record.leave_waiters.remove(index);
                return vec![Effect::Resume(waiter, Outcome::Cancelled)];
            }
            if let Some(index) = record.subscribe_waiters.iter().position(|w| *w == waiter) {
                record.subscribe_waiters.remove(index);
                let channel = *channel;
                let mut effects = vec![Effect::Resume(waiter, Outcome::Cancelled)];
                effects.extend(self.roll_back_join_without_callers(channel));
                return effects;
            }
        }
        Vec::new()
    }
}
