//! The async shell: one task that owns the machine, hands it each input in
//! order and runs the effects it returns, as supabase-swift's
//! `RealtimeClient+Connection.swift` does on its actor.

use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
    time::Duration,
};

use futures_util::{
    StreamExt,
    future::{AbortHandle, abortable},
};
use serde_json::{Map, Value};
use tokio::sync::{self, mpsc, oneshot};

use crate::{
    HeartbeatEvent, PostgresChangesOptions, RealtimeChannelConfiguration, RealtimeClientStatus,
    Result, WebSocketConnection, WebSocketEvent, WebSocketFrame, WebSocketSink, WebSocketTransport,
    client::{AccessTokenCallback, Registry},
    machine::{
        AccessToken, ChannelId, CoreTime, Effect, Event, Machine, Options, Outcome, SocketId,
        StreamId, TimerId, WaiterId,
    },
    protocol::{self, DecodedBroadcast, FramePayload, Message},
    transport::Events,
};

/// The close code of a normal closure.
const NORMAL_CLOSURE: u16 = 1000;

/// How long a close may take before the shell gives up on it, as
/// supabase-swift's default `requestTimeout`.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(10);

/// The write half of a socket, shared by its writer task and the task that
/// closes it.
type SharedSink = Arc<sync::Mutex<Box<dyn WebSocketSink>>>;

/// An input of the shell, from a client handle or from one of its tasks.
pub(crate) enum Input {
    /// `connect` was called.
    Connect {
        /// The caller.
        waiter: WaiterId,
        /// Where the outcome goes.
        reply: oneshot::Sender<Outcome>,
    },
    /// `disconnect` was called.
    Disconnect {
        /// The close code; `None` sends a normal closure.
        code: Option<u16>,
        /// The close reason; `None` sends the machine's default.
        reason: Option<String>,
        /// Signalled once the close frame is sent, or at once without a
        /// socket.
        done: oneshot::Sender<()>,
    },
    /// The caller of `waiter` stopped waiting.
    WaiterCancelled(WaiterId),
    /// A connect attempt ended.
    ConnectEnded {
        /// The attempt.
        socket: SocketId,
        /// The open connection, or the failure.
        result: Result<WebSocketConnection>,
    },
    /// The server sent a broadcast in a binary frame on a socket.
    BinaryBroadcastReceived {
        /// The socket.
        socket: SocketId,
        /// The decoded broadcast.
        broadcast: DecodedBroadcast,
    },
    /// The server sent a message on a socket.
    MessageReceived {
        /// The socket.
        socket: SocketId,
        /// The decoded message.
        message: Message,
    },
    /// The peer closed a socket, or it dropped.
    SocketClosed {
        /// The socket.
        socket: SocketId,
        /// The close code; `None` when the peer sent none.
        code: Option<u16>,
        /// The close reason; `None` when the peer sent none.
        reason: Option<String>,
    },
    /// A timer is due.
    TimerFired {
        /// The timer.
        id: TimerId,
        /// The schedule it belongs to: a timer scheduled again since has a
        /// newer one.
        generation: u64,
    },
    /// A new subscriber of the status.
    StatusChanges(mpsc::UnboundedSender<RealtimeClientStatus>),
    /// A new subscriber of the heartbeat cycle.
    Heartbeats(mpsc::UnboundedSender<HeartbeatEvent>),
    /// The client created the channel.
    ChannelCreated(ChannelId),
    /// A Postgres changes stream was opened on a channel.
    BindingsChanged {
        /// The channel.
        channel: ChannelId,
        /// The options of its open Postgres changes streams, in order.
        bindings: Vec<PostgresChangesOptions>,
    },
    /// A presence stream was opened on a channel.
    PresenceStreamOpened {
        /// The channel.
        channel: ChannelId,
        /// The stream.
        stream: StreamId,
    },
    /// `set_auth` was called.
    SetAuth {
        /// The token; `None` asks the access token callback.
        token: Option<AccessToken>,
        /// Signalled once the token is applied, or once the callback call
        /// in flight ends.
        done: oneshot::Sender<()>,
    },
    /// A call of the access token callback ended.
    TokenFetchEnded {
        /// The fetch.
        generation: u64,
        /// The token the callback returned, or `None` when it failed or did
        /// not return in time.
        result: Option<Option<AccessToken>>,
    },
    /// `remove_channel` was called on a channel, which the registry no
    /// longer holds.
    RemoveChannel {
        /// The channel.
        channel: ChannelId,
        /// The caller.
        waiter: WaiterId,
        /// Where the outcome goes.
        reply: oneshot::Sender<Outcome>,
    },
    /// `broadcast` was called on a channel.
    Broadcast {
        /// The channel.
        channel: ChannelId,
        /// The event name.
        event: String,
        /// The payload.
        payload: FramePayload,
        /// The frame metadata. `None` sends none.
        metadata: Option<Map<String, Value>>,
        /// The caller.
        waiter: WaiterId,
        /// Where the outcome goes.
        reply: oneshot::Sender<Outcome>,
    },
    /// A message that waits for the server's reply was sent on a channel,
    /// such as a `presence` track.
    Push {
        /// The channel.
        channel: ChannelId,
        /// The event name.
        event: String,
        /// The payload.
        payload: Map<String, Value>,
        /// The caller.
        waiter: WaiterId,
        /// Where the outcome goes.
        reply: oneshot::Sender<Outcome>,
    },
    /// `subscribe` was called on a channel.
    Subscribe {
        /// The channel.
        channel: ChannelId,
        /// Its topic.
        topic: String,
        /// Its options.
        configuration: RealtimeChannelConfiguration,
        /// The options of its open Postgres changes streams, in order.
        bindings: Vec<PostgresChangesOptions>,
        /// Whether a presence stream is open.
        presence: bool,
        /// The caller.
        waiter: WaiterId,
        /// Where the outcome goes.
        reply: oneshot::Sender<Outcome>,
    },
    /// `unsubscribe` was called on a channel.
    Unsubscribe {
        /// The channel.
        channel: ChannelId,
        /// The caller.
        waiter: WaiterId,
        /// Where the outcome goes.
        reply: oneshot::Sender<Outcome>,
    },
    /// The last client handle is gone.
    Shutdown,
}

/// The task that sends the frames of the installed socket, in order.
struct Writer {
    /// Its queue of frames.
    queue: mpsc::UnboundedSender<WebSocketFrame>,
    /// Stops it; the frames still queued are dropped.
    task: AbortHandle,
}

/// The shell's state. Only its task touches it, so it needs no lock, except
/// for the state in [`Shared`].
pub(crate) struct Shell {
    machine: Machine,
    /// The time the machine's events are measured from.
    clock: Clock,
    /// The sender the shell's tasks report through.
    inbox: mpsc::UnboundedSender<Input>,
    transport: Arc<dyn WebSocketTransport>,
    /// The WebSocket URL, with the API key.
    url: String,
    /// The last status published, for `RealtimeClient::status`.
    status: Arc<Mutex<RealtimeClientStatus>>,
    status_subscribers: Vec<mpsc::UnboundedSender<RealtimeClientStatus>>,
    heartbeat_subscribers: Vec<mpsc::UnboundedSender<HeartbeatEvent>>,
    /// The live channels, which the client handles share: the status of
    /// each goes there.
    channels: Arc<Mutex<Registry>>,
    /// The last token published, for an HTTP broadcast.
    published_token: Arc<Mutex<Option<AccessToken>>>,
    waiters: HashMap<WaiterId, oneshot::Sender<Outcome>>,
    /// The last socket id issued.
    last_socket: u64,
    /// The connect attempt in flight.
    connect_attempt: Option<(SocketId, AbortHandle)>,
    /// The write half of each socket that is open and not closed.
    sinks: HashMap<SocketId, SharedSink>,
    /// The events of each socket that opened and is not installed yet.
    unread: HashMap<SocketId, Events>,
    /// The installed socket and the task that reads it.
    reader: Option<(SocketId, AbortHandle)>,
    /// The task that writes to the installed socket.
    writer: Option<Writer>,
    /// Each pending timer, with its generation and the task that fires it.
    timers: HashMap<TimerId, (u64, AbortHandle)>,
    /// The last timer generation issued.
    last_timer: u64,
    /// The caller of the `disconnect` being applied.
    disconnect_done: Option<oneshot::Sender<()>>,
    /// The access token callback.
    access_token: Option<AccessTokenCallback>,
    /// How long a callback call may take before it counts as failed.
    request_timeout: Duration,
    /// The callback call in flight: its generation, the task of the call,
    /// and the task that ends it after the timeout.
    token_fetch: Option<(u64, AbortHandle, AbortHandle)>,
    /// The callers of `set_auth(None)` that wait for the call in flight.
    token_fetch_waiters: Vec<oneshot::Sender<()>>,
}

/// The state the shell shares with the client and its channel handles.
#[derive(Clone)]
pub(crate) struct Shared {
    /// The last status published, for `RealtimeClient::status`.
    pub(crate) status: Arc<Mutex<RealtimeClientStatus>>,
    /// The channels created and not removed.
    pub(crate) channels: Arc<Mutex<Registry>>,
    /// The last token the machine published, which an HTTP broadcast sends.
    pub(crate) access_token: Arc<Mutex<Option<AccessToken>>>,
}

impl Shared {
    /// The state of a client that has not connected and has no channel.
    pub(crate) fn new() -> Self {
        Shared {
            status: Arc::new(Mutex::new(RealtimeClientStatus::Disconnected(None))),
            channels: Arc::default(),
            access_token: Arc::default(),
        }
    }
}

impl Shell {
    /// A shell that opens `url` through `transport`, runs the machine with
    /// `options`, and publishes to `shared`.
    pub(crate) fn new(
        inbox: mpsc::UnboundedSender<Input>,
        transport: Arc<dyn WebSocketTransport>,
        url: String,
        access_token: Option<AccessTokenCallback>,
        options: Options,
        shared: Shared,
    ) -> Self {
        let Shared {
            status,
            channels,
            access_token: published_token,
        } = shared;
        let request_timeout = options.timeout;
        Shell {
            machine: Machine::new(options),
            clock: Clock::start(),
            inbox,
            transport,
            url,
            status,
            status_subscribers: Vec::new(),
            heartbeat_subscribers: Vec::new(),
            channels,
            published_token,
            waiters: HashMap::new(),
            last_socket: 0,
            connect_attempt: None,
            sinks: HashMap::new(),
            unread: HashMap::new(),
            reader: None,
            writer: None,
            timers: HashMap::new(),
            last_timer: 0,
            disconnect_done: None,
            access_token,
            request_timeout,
            token_fetch: None,
            token_fetch_waiters: Vec::new(),
        }
    }

    /// Applies every input in order until the last client handle is gone.
    pub(crate) async fn run(mut self, mut inputs: mpsc::UnboundedReceiver<Input>) {
        while let Some(input) = inputs.recv().await {
            let last = matches!(input, Input::Shutdown);
            self.receive(input);
            if last {
                return;
            }
        }
    }

    /// Applies one input.
    fn receive(&mut self, input: Input) {
        match input {
            Input::Connect { waiter, reply } => {
                self.waiters.insert(waiter, reply);
                self.apply(Event::Connect {
                    waiter: Some(waiter),
                });
            }
            Input::Disconnect { code, reason, done } => {
                self.disconnect_done = Some(done);
                self.apply(Event::DisconnectRequested { code, reason });
                // No socket was closed, so nothing is left to wait for.
                if let Some(done) = self.disconnect_done.take() {
                    let _ = done.send(());
                }
            }
            Input::WaiterCancelled(waiter) => self.apply(Event::WaiterCancelled(waiter)),
            Input::ConnectEnded { socket, result } => self.connect_ended(socket, result),
            Input::MessageReceived { socket, message } => {
                if self.is_installed(socket) {
                    self.apply(Event::MessageReceived(message));
                } else {
                    tracing::debug!("Ignoring an event from a stale connection");
                }
            }
            Input::BinaryBroadcastReceived { socket, broadcast } => {
                if self.is_installed(socket) {
                    self.apply(Event::BinaryBroadcastReceived(broadcast));
                } else {
                    tracing::debug!("Ignoring an event from a stale connection");
                }
            }
            Input::SocketClosed {
                socket,
                code,
                reason,
            } => {
                self.sinks.remove(&socket);
                if self.is_installed(socket) {
                    match code {
                        Some(code) => tracing::debug!("WebSocket closed. Code: {code}"),
                        None => tracing::debug!("WebSocket closed. Code: <none>"),
                    }
                    self.apply(Event::SocketClosed { code, reason });
                } else {
                    tracing::debug!("Ignoring an event from a stale connection");
                }
            }
            Input::TimerFired { id, generation } => {
                if self
                    .timers
                    .get(&id)
                    .is_some_and(|(pending, _)| *pending == generation)
                {
                    self.timers.remove(&id);
                    self.apply(Event::TimerFired(id));
                }
            }
            Input::StatusChanges(subscriber) => {
                let current = self.current_status();
                if subscriber.send(current).is_ok() {
                    self.status_subscribers.push(subscriber);
                }
            }
            Input::Heartbeats(subscriber) => self.heartbeat_subscribers.push(subscriber),
            Input::ChannelCreated(channel) => self.apply(Event::ChannelCreated(channel)),
            Input::BindingsChanged { channel, bindings } => {
                self.apply(Event::BindingsChanged { channel, bindings });
            }
            Input::PresenceStreamOpened { channel, stream } => {
                self.apply(Event::PresenceStreamOpened { channel, stream });
            }
            Input::SetAuth { token, done } => {
                // Only `set_auth(None)` waits for the callback.
                let waits = token.is_none();
                self.apply(Event::SetAuth(token));
                if waits && self.token_fetch.is_some() {
                    self.token_fetch_waiters.push(done);
                } else {
                    let _ = done.send(());
                }
            }
            Input::TokenFetchEnded { generation, result } => {
                self.token_fetch_ended(generation, result)
            }
            Input::RemoveChannel {
                channel,
                waiter,
                reply,
            } => {
                self.waiters.insert(waiter, reply);
                self.apply(Event::RemoveChannel { channel, waiter });
            }
            Input::Broadcast {
                channel,
                event,
                payload,
                metadata,
                waiter,
                reply,
            } => {
                self.waiters.insert(waiter, reply);
                self.apply(Event::Broadcast {
                    channel,
                    event,
                    payload,
                    metadata,
                    waiter,
                });
            }
            Input::Push {
                channel,
                event,
                payload,
                waiter,
                reply,
            } => {
                self.waiters.insert(waiter, reply);
                self.apply(Event::Push {
                    channel,
                    event,
                    payload,
                    waiter,
                });
            }
            Input::Subscribe {
                channel,
                topic,
                configuration,
                bindings,
                presence,
                waiter,
                reply,
            } => {
                self.waiters.insert(waiter, reply);
                self.apply(Event::Subscribe {
                    channel,
                    topic,
                    configuration,
                    bindings,
                    presence,
                    waiter,
                });
            }
            Input::Unsubscribe {
                channel,
                waiter,
                reply,
            } => {
                self.waiters.insert(waiter, reply);
                self.apply(Event::Unsubscribe { channel, waiter });
            }
            Input::Shutdown => self.shut_down(),
        }
    }

    /// Whether `socket` is the one being read.
    fn is_installed(&self, socket: SocketId) -> bool {
        self.reader.as_ref().is_some_and(|(id, _)| *id == socket)
    }

    /// Hands `event` to the machine and runs the effects it returns, in
    /// order, except that the callers resume last: a caller that returns
    /// then reads the status the same event published, as on supabase-swift's
    /// actor. No effect hands the machine an event: the tasks it starts
    /// report through the inbox.
    fn apply(&mut self, event: Event) {
        let now = CoreTime {
            elapsed: self.clock.elapsed(),
            jitter: jitter(),
            date: wall_clock(),
        };
        for effect in in_run_order(self.machine.handle(event, now)) {
            self.run_effect(effect);
        }
    }

    /// Runs one effect.
    fn run_effect(&mut self, effect: Effect) {
        match effect {
            Effect::OpenSocket => self.open_socket(),
            Effect::InstallSocket(socket) => self.install_socket(socket),
            Effect::CloseSocket {
                socket,
                code,
                reason,
            } => {
                self.unread.remove(&socket);
                if let Some(sink) = self.sinks.remove(&socket) {
                    let done = self.disconnect_done.take();
                    close(sink, code.unwrap_or(NORMAL_CLOSURE), reason, done);
                }
            }
            Effect::StopSocketLoops => self.stop_socket_loops(),
            Effect::CancelAllTasks => {
                self.stop_socket_loops();
                if let Some((_, attempt)) = self.connect_attempt.take() {
                    attempt.abort();
                }
                for (_, (_, timer)) in self.timers.drain() {
                    timer.abort();
                }
            }
            // Without a socket the message is dropped, as in supabase-swift.
            Effect::Send(message) => match &self.writer {
                Some(writer) => {
                    let _ = writer
                        .queue
                        .send(WebSocketFrame::Text(protocol::encode_text(&message)));
                }
                None => tracing::debug!(
                    "Dropping {} on '{}': no socket",
                    message.event,
                    message.topic
                ),
            },
            Effect::SendBroadcast {
                join_ref,
                ref_,
                topic,
                event,
                payload,
                metadata,
            } => self.send_broadcast(
                &join_ref,
                &ref_,
                &topic,
                &event,
                &payload,
                metadata.as_ref(),
            ),
            Effect::Schedule(id, after) => self.schedule(id, after),
            Effect::Cancel(id) => {
                if let Some((_, timer)) = self.timers.remove(&id) {
                    timer.abort();
                }
            }
            Effect::Resume(waiter, outcome) => {
                if let Some(reply) = self.waiters.remove(&waiter) {
                    let _ = reply.send(outcome);
                }
            }
            Effect::PublishClientStatus(status) => {
                *self.status.lock().unwrap_or_else(PoisonError::into_inner) = status.clone();
                self.status_subscribers
                    .retain(|subscriber| subscriber.send(status.clone()).is_ok());
            }
            Effect::PublishAccessToken(token) => {
                *self
                    .published_token
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner) = token;
            }
            Effect::PublishHeartbeat(event) => self
                .heartbeat_subscribers
                .retain(|subscriber| subscriber.send(event).is_ok()),
            // A spent channel has no entry; its handles read `Unsubscribed`.
            Effect::PublishChannelStatus(channel, status) => {
                self.registry().publish(channel, &status)
            }
            // The server closed the channel, which spends it. After
            // `remove_channel` the entry is already gone.
            Effect::FinishChannel(channel) => self.registry().finish(channel),
            Effect::FetchAccessToken { generation } => self.fetch_access_token(generation),
            Effect::Deliver(channel, delivery) => self.registry().deliver(channel, delivery),
            Effect::EndPresenceStream { channel, stream } => {
                self.registry().end_presence_stream(channel, stream)
            }
        }
    }

    /// Queues a broadcast as a binary frame for the current socket. Without
    /// a socket, or when it does not fit a frame, it is dropped and logged,
    /// as in supabase-swift.
    fn send_broadcast(
        &self,
        join_ref: &str,
        ref_: &str,
        topic: &str,
        event: &str,
        payload: &FramePayload,
        metadata: Option<&Map<String, Value>>,
    ) {
        let Some(writer) = &self.writer else {
            tracing::debug!("Dropping broadcast '{event}' on '{topic}': no socket");
            return;
        };
        match protocol::encode_broadcast_push(join_ref, ref_, topic, event, payload, metadata) {
            Ok(frame) => {
                let _ = writer.queue.send(WebSocketFrame::Binary(frame));
            }
            Err(_) => {
                tracing::error!("Failed to send binary broadcast: topic={topic}, event={event}")
            }
        }
    }

    /// Starts two tasks that race to report fetch `generation` as
    /// [`Input::TokenFetchEnded`]: the callback call, and a timer that
    /// reports a failure after the request timeout. The first to arrive
    /// wins, and the shell stops the other.
    fn fetch_access_token(&mut self, generation: u64) {
        if let Some((_, call, timeout)) = self.token_fetch.take() {
            call.abort();
            timeout.abort();
        }
        // The machine fetches only with a callback.
        let Some(callback) = &self.access_token else {
            return;
        };
        let call = call_access_token(callback);
        let inbox = self.inbox.clone();
        let call = spawn(async move {
            let result = call.await;
            let _ = inbox.send(Input::TokenFetchEnded { generation, result });
        });
        let request_timeout = self.request_timeout;
        let wait = sleep(request_timeout);
        let inbox = self.inbox.clone();
        let timeout = spawn(async move {
            wait.await;
            tracing::error!("The access token callback did not return within {request_timeout:?}");
            let _ = inbox.send(Input::TokenFetchEnded {
                generation,
                result: None,
            });
        });
        self.token_fetch = Some((generation, call, timeout));
    }

    /// Applies the first result of the fetch in flight and stops both of its
    /// tasks, so the machine hears of each fetch once. The callers of
    /// `set_auth(None)` resume after it.
    fn token_fetch_ended(&mut self, generation: u64, result: Option<Option<AccessToken>>) {
        let Some((_, call, timeout)) = self
            .token_fetch
            .take_if(|(pending, _, _)| *pending == generation)
        else {
            return;
        };
        call.abort();
        timeout.abort();
        self.apply(match result {
            Some(token) => Event::TokenFetched { token, generation },
            None => Event::TokenFetchFailed { generation },
        });
        for done in self.token_fetch_waiters.drain(..) {
            let _ = done.send(());
        }
    }

    /// The registry of channels, locked.
    fn registry(&self) -> MutexGuard<'_, Registry> {
        self.channels.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The last status published.
    fn current_status(&self) -> RealtimeClientStatus {
        self.status
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Starts a connect attempt with a new socket id. Its result comes back
    /// as [`Input::ConnectEnded`].
    fn open_socket(&mut self) {
        if let Some((_, attempt)) = self.connect_attempt.take() {
            attempt.abort();
        }
        self.last_socket += 1;
        let socket = SocketId(self.last_socket);
        let connecting = self.transport.connect(&self.url);
        let inbox = self.inbox.clone();
        let attempt = spawn(async move {
            let result = connecting.await;
            let _ = inbox.send(Input::ConnectEnded { socket, result });
        });
        self.connect_attempt = Some((socket, attempt));
    }

    /// Hands the machine the result of attempt `socket`, unless a newer
    /// attempt or a disconnect replaced it: then a socket that opened is
    /// closed.
    fn connect_ended(&mut self, socket: SocketId, result: Result<WebSocketConnection>) {
        // Logged before the check, as in supabase-swift: a failure of a
        // replaced attempt is still a failure.
        if let Err(error) = &result {
            tracing::error!("Connection failed: {}", error.log_summary());
        }
        if !self
            .connect_attempt
            .as_ref()
            .is_some_and(|(id, _)| *id == socket)
        {
            if let Ok(connection) = result {
                let (sink, _) = connection.into_parts();
                close(
                    Arc::new(sync::Mutex::new(sink)),
                    NORMAL_CLOSURE,
                    "Connection cancelled".to_owned(),
                    None,
                );
            }
            return;
        }
        self.connect_attempt = None;
        match result {
            Ok(connection) => {
                tracing::debug!("Connected to realtime WebSocket");
                let (sink, events) = connection.into_parts();
                self.sinks.insert(socket, Arc::new(sync::Mutex::new(sink)));
                self.unread.insert(socket, events);
                self.apply(Event::SocketOpened(socket));
            }
            Err(error) => self.apply(Event::SocketOpenFailed(error)),
        }
    }

    /// Starts the tasks of the socket that opened: one reads its frames and
    /// reports each message and the close through the inbox, one writes the
    /// frames the machine sends.
    fn install_socket(&mut self, socket: SocketId) {
        self.stop_socket_loops();
        let (Some(events), Some(sink)) = (self.unread.remove(&socket), self.sinks.get(&socket))
        else {
            return;
        };
        let reader = spawn(read(socket, events, self.inbox.clone()));
        self.reader = Some((socket, reader));
        let (queue, frames) = mpsc::unbounded_channel();
        let task = spawn(write(Arc::clone(sink), frames));
        self.writer = Some(Writer { queue, task });
    }

    /// Stops reading and writing the installed socket. Frames still queued
    /// are dropped.
    fn stop_socket_loops(&mut self) {
        if let Some((_, reader)) = self.reader.take() {
            reader.abort();
        }
        if let Some(writer) = self.writer.take() {
            writer.task.abort();
        }
    }

    /// Starts timer `id`, which reports [`Input::TimerFired`] `after` from
    /// now, and stops the pending one of the same id.
    fn schedule(&mut self, id: TimerId, after: Duration) {
        self.last_timer += 1;
        let generation = self.last_timer;
        let inbox = self.inbox.clone();
        // The deadline is read here, not inside the task, so a task that
        // starts late still fires `after` from the schedule, as in
        // supabase-swift's `TimerTable`.
        let wait = sleep(after);
        let fired = id.clone();
        let timer = spawn(async move {
            wait.await;
            let _ = inbox.send(Input::TimerFired {
                id: fired,
                generation,
            });
        });
        if let Some((_, pending)) = self.timers.insert(id, (generation, timer)) {
            pending.abort();
        }
    }

    /// Stops every task and closes the socket that is open.
    fn shut_down(&mut self) {
        self.stop_socket_loops();
        if let Some((_, attempt)) = self.connect_attempt.take() {
            attempt.abort();
        }
        for (_, (_, timer)) in self.timers.drain() {
            timer.abort();
        }
        if let Some((_, call, timeout)) = self.token_fetch.take() {
            call.abort();
            timeout.abort();
        }
        for (_, sink) in self.sinks.drain() {
            close(sink, NORMAL_CLOSURE, "Client deallocated".to_owned(), None);
        }
    }
}

/// A random number from 0 to 1. Each `RandomState` hashes with new keys,
/// which is random enough to spread the reconnects of many clients, and
/// needs no dependency.
// Native targets seed `RandomState` from the operating system.
#[cfg(not(target_arch = "wasm32"))]
fn jitter() -> f64 {
    use std::hash::{BuildHasher, Hasher, RandomState};

    // The top 53 bits fill the mantissa of an `f64`.
    let bits = RandomState::new().build_hasher().finish() >> 11;
    bits as f64 / (1_u64 << 53) as f64
}

/// The token of a callback `result`, or `None` for an error, which is
/// logged without its description: an error the app returns can hold any
/// text, as supabase-swift's `LogRedaction.code(of:)` says.
fn token_of(
    result: std::result::Result<Option<String>, Box<dyn std::error::Error + Send + Sync>>,
) -> Option<Option<AccessToken>> {
    match result {
        Ok(token) => Some(token.map(AccessToken::new)),
        Err(_) => {
            tracing::error!("Failed to fetch access token");
            None
        }
    }
}

/// One call of `callback`: the token it returns, or `None` when it fails.
/// The callback runs in the task that polls the call, so a callback that
/// panics stops only that task.
// Native targets run the call on any thread of the runtime.
#[cfg(not(target_arch = "wasm32"))]
fn call_access_token(
    callback: &AccessTokenCallback,
) -> impl Future<Output = Option<Option<AccessToken>>> + Send + 'static {
    let callback = Arc::clone(callback);
    async move { token_of(callback().await) }
}

/// One call of `callback`: the token it returns, or `None` when it fails.
/// The callback runs in the task that polls the call, so a callback that
/// panics stops only that task.
// wasm32 futures are not `Send`. The JavaScript host has one thread, so the
// wrapper only lets the call cross the `Send` bound of a task.
#[cfg(target_arch = "wasm32")]
fn call_access_token(
    callback: &AccessTokenCallback,
) -> impl Future<Output = Option<Option<AccessToken>>> + Send + 'static {
    let callback = Arc::clone(callback);
    send_wrapper::SendWrapper::new(async move { token_of(callback().await) })
}

/// The wall-clock time since the Unix epoch, which a token's `exp` counts
/// in. A clock set before the epoch reads zero.
// Native targets read the system clock.
#[cfg(not(target_arch = "wasm32"))]
fn wall_clock() -> Duration {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
}

/// The wall-clock time since the Unix epoch, from `Date.now`.
// wasm32 has no system clock: `SystemTime::now` panics there, and the
// JavaScript host keeps the time.
#[cfg(target_arch = "wasm32")]
fn wall_clock() -> Duration {
    Duration::from_secs_f64(js_sys::Date::now().max(0.0) / 1000.0)
}

/// A random number from 0 to 1, from `Math.random`.
// wasm32 seeds `RandomState` with the same keys on every run, so two
// clients would wait the same time: the JavaScript host draws instead.
#[cfg(target_arch = "wasm32")]
fn jitter() -> f64 {
    js_sys::Math::random()
}

/// Reads the events of `socket`: reports each text message and binary
/// broadcast that decodes, then the close, through `inbox`.
async fn read(socket: SocketId, mut events: Events, inbox: mpsc::UnboundedSender<Input>) {
    let (code, reason) = loop {
        match events.next().await {
            Some(WebSocketEvent::Frame(WebSocketFrame::Text(text))) => {
                // A frame that does not decode is dropped. Its error is not
                // logged: it quotes the frame, which the server wrote.
                match protocol::decode_text(&text) {
                    Ok(message) => {
                        let _ = inbox.send(Input::MessageReceived { socket, message });
                    }
                    Err(_) => tracing::error!("Failed to decode text frame"),
                }
            }
            // A binary frame that does not decode is dropped. Its error is
            // not logged: it quotes the frame, which the server wrote.
            Some(WebSocketEvent::Frame(WebSocketFrame::Binary(data))) => {
                match protocol::decode_binary(&data) {
                    Ok(broadcast) => {
                        let _ = inbox.send(Input::BinaryBroadcastReceived { socket, broadcast });
                    }
                    Err(_) => tracing::error!("Failed to decode binary frame"),
                }
            }
            Some(WebSocketEvent::Closed { code, reason }) => break (code, reason),
            // A stream that ends without its close event dropped.
            None => break (None, None),
        }
    };
    let _ = inbox.send(Input::SocketClosed {
        socket,
        code,
        reason,
    });
}

/// Sends each frame of `frames` on `sink`, one at a time. A failed send
/// is dropped: the reader reports the socket that went away.
async fn write(sink: SharedSink, mut frames: mpsc::UnboundedReceiver<WebSocketFrame>) {
    while let Some(frame) = frames.recv().await {
        let _ = sink.lock().await.send(frame).await;
    }
}

/// The effects of one event in the order the shell runs them: the machine's
/// order, with every [`Effect::Resume`] moved to the end.
fn in_run_order(effects: Vec<Effect>) -> Vec<Effect> {
    let (resumes, mut effects): (Vec<_>, Vec<_>) = effects
        .into_iter()
        .partition(|effect| matches!(effect, Effect::Resume(..)));
    effects.extend(resumes);
    effects
}

/// Sends a close frame on `sink` in a task, then signals `done`. The task
/// gives up after [`CLOSE_TIMEOUT`], so a peer that stops reading cannot
/// hold a `disconnect` caller.
fn close(sink: SharedSink, code: u16, reason: String, done: Option<oneshot::Sender<()>>) {
    spawn(async move {
        within(CLOSE_TIMEOUT, async {
            sink.lock().await.close(code, reason).await;
        })
        .await;
        if let Some(done) = done {
            let _ = done.send(());
        }
    });
}

/// The time since the shell started, which the machine's timers count in.
// Native targets read Tokio's clock, which tests can pause.
#[cfg(not(target_arch = "wasm32"))]
struct Clock(tokio::time::Instant);

// Native targets read Tokio's clock, which tests can pause.
#[cfg(not(target_arch = "wasm32"))]
impl Clock {
    /// A clock that starts now.
    fn start() -> Self {
        Clock(tokio::time::Instant::now())
    }

    /// The time since the clock started.
    fn elapsed(&self) -> Duration {
        self.0.elapsed()
    }
}

/// The time since the shell started, from `performance.now`.
// wasm32 has no Tokio clock: the JavaScript host keeps the time.
#[cfg(target_arch = "wasm32")]
struct Clock(f64);

// wasm32 has no Tokio clock: the JavaScript host keeps the time.
#[cfg(target_arch = "wasm32")]
impl Clock {
    /// A clock that starts now.
    fn start() -> Self {
        Clock(performance_now())
    }

    /// The time since the clock started.
    fn elapsed(&self) -> Duration {
        Duration::from_secs_f64((performance_now() - self.0).max(0.0) / 1000.0)
    }
}

// wasm32 has no Tokio clock: the JavaScript host keeps the time.
#[cfg(target_arch = "wasm32")]
#[wasm_bindgen::prelude::wasm_bindgen]
extern "C" {
    /// The milliseconds since the host started, which never go back.
    #[wasm_bindgen(js_namespace = performance, js_name = now)]
    fn performance_now() -> f64;
}

/// A wait that ends `duration` from the call, not from its first poll.
// Native targets time the wait with Tokio.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) fn sleep(duration: Duration) -> tokio::time::Sleep {
    tokio::time::sleep(duration)
}

/// A wait that ends `duration` from the call, timed by `setTimeout`.
// wasm32 has no Tokio timer: the JavaScript host times the wait. Its
// objects stay on its one thread, so the wrapper only lets the wait cross
// the `Send` bound of a task.
#[cfg(target_arch = "wasm32")]
pub(crate) fn sleep(
    duration: Duration,
) -> send_wrapper::SendWrapper<gloo_timers::future::TimeoutFuture> {
    send_wrapper::SendWrapper::new(gloo_timers::future::TimeoutFuture::new(timeout_millis(
        duration,
    )))
}

/// The milliseconds of `duration` that `setTimeout` takes: rounded up, so the
/// wait is never short, and at most `i32::MAX`, above which the host fires
/// at once.
// wasm32 has no Tokio timer: the JavaScript host times the wait.
#[cfg(target_arch = "wasm32")]
fn timeout_millis(duration: Duration) -> u32 {
    let millis = duration.as_nanos().div_ceil(1_000_000);
    millis.min(i32::MAX as u128) as u32
}

/// Runs `future` until it ends or `limit` passes.
// Native targets time the limit with Tokio.
#[cfg(not(target_arch = "wasm32"))]
async fn within(limit: Duration, future: impl Future<Output = ()>) {
    let _ = tokio::time::timeout(limit, future).await;
}

/// Runs `future` until it ends or `limit` passes.
// wasm32 has no Tokio timer: the JavaScript host times the limit.
#[cfg(target_arch = "wasm32")]
async fn within(limit: Duration, future: impl Future<Output = ()>) {
    let future = std::pin::pin!(future);
    futures_util::future::select(future, sleep(limit)).await;
}

/// Runs `future` in a task and returns the handle that stops it.
pub(crate) fn spawn<F>(future: F) -> AbortHandle
where
    F: Future<Output = ()> + Send + 'static,
{
    let (future, handle) = abortable(future);
    // wasm32 has no Tokio runtime: tasks run in the browser's event loop.
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_futures::spawn_local(async move {
        let _ = future.await;
    });
    // Native targets run tasks on the Tokio runtime the client was built in.
    #[cfg(not(target_arch = "wasm32"))]
    tokio::spawn(async move {
        let _ = future.await;
    });
    handle
}

// These tests spawn tasks on Tokio, which wasm32 does not have.
#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use tokio::time::timeout;

    use super::*;
    use crate::{BoxFuture, TungsteniteTransport};

    /// A sink that reports each close it sends.
    struct RecordingSink(mpsc::UnboundedSender<(u16, String)>);

    impl WebSocketSink for RecordingSink {
        fn send(&mut self, _frame: WebSocketFrame) -> BoxFuture<'_, Result<()>> {
            Box::pin(async { Ok(()) })
        }

        fn close(&mut self, code: u16, reason: String) -> BoxFuture<'_, ()> {
            let _ = self.0.send((code, reason));
            Box::pin(async {})
        }
    }

    /// A shell whose transport is never used.
    fn shell(inbox: mpsc::UnboundedSender<Input>) -> Shell {
        Shell::new(
            inbox,
            Arc::new(TungsteniteTransport::new()),
            "ws://127.0.0.1:1/realtime/v1/websocket".to_owned(),
            None,
            Options {
                heartbeat_interval: Duration::from_secs(25),
                timeout: Duration::from_secs(10),
                version: "realtime-rs/test".to_owned(),
                disconnect_on_empty_channels_after: Duration::from_secs(50),
                has_access_token_callback: false,
                access_token_refresh_interval: Duration::from_secs(10),
                access_token_refresh_leeway: Duration::from_secs(60),
                api_key: AccessToken::new("api-key"),
            },
            Shared::new(),
        )
    }

    #[test]
    fn resumes_the_callers_after_the_other_effects_of_an_event() {
        let effects = in_run_order(vec![
            Effect::Resume(WaiterId(1), Outcome::Success),
            Effect::PublishClientStatus(RealtimeClientStatus::Connected),
            Effect::Resume(WaiterId(2), Outcome::Success),
            Effect::OpenSocket,
        ]);
        assert_eq!(
            effects,
            [
                Effect::PublishClientStatus(RealtimeClientStatus::Connected),
                Effect::OpenSocket,
                Effect::Resume(WaiterId(1), Outcome::Success),
                Effect::Resume(WaiterId(2), Outcome::Success),
            ]
        );
    }

    #[tokio::test]
    async fn closes_a_socket_that_a_newer_attempt_or_a_disconnect_replaced() {
        let (inbox, _inputs) = mpsc::unbounded_channel();
        let mut shell = shell(inbox);
        let (closes, mut closed) = mpsc::unbounded_channel();
        let connection =
            WebSocketConnection::new(RecordingSink(closes), futures_util::stream::pending());
        shell.receive(Input::ConnectEnded {
            socket: SocketId(1),
            result: Ok(connection),
        });
        assert_eq!(
            closed.recv().await,
            Some((NORMAL_CLOSURE, "Connection cancelled".to_owned()))
        );
    }

    #[tokio::test]
    async fn fires_a_timer_from_its_schedule_even_when_its_task_starts_late() {
        let (inbox, mut inputs) = mpsc::unbounded_channel();
        let mut shell = shell(inbox);
        let scheduled = tokio::time::Instant::now();
        shell.schedule(TimerId::Heartbeat, Duration::from_millis(200));
        // Blocks the only thread, so the timer's task cannot start.
        std::thread::sleep(Duration::from_millis(150));
        let input = timeout(Duration::from_secs(5), inputs.recv()).await;
        assert!(
            matches!(input, Ok(Some(Input::TimerFired { .. }))),
            "a timer fired"
        );
        let elapsed = scheduled.elapsed();
        assert!(elapsed < Duration::from_millis(300), "{elapsed:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn fires_only_the_last_schedule_of_a_timer() {
        let (inbox, mut inputs) = mpsc::unbounded_channel();
        let mut shell = shell(inbox);
        shell.schedule(TimerId::Heartbeat, Duration::from_secs(1));
        shell.schedule(TimerId::Heartbeat, Duration::from_secs(2));
        tokio::time::sleep(Duration::from_secs(3)).await;
        let fired: Vec<_> = std::iter::from_fn(|| inputs.try_recv().ok())
            .filter_map(|input| match input {
                Input::TimerFired { generation, .. } => Some(generation),
                _ => None,
            })
            .collect();
        assert_eq!(fired, [2]);
    }
}

// These tests use no runtime, so they run on every target.
#[cfg(test)]
mod platform_tests {
    use super::*;

    // On wasm32 the tests run in Node and in Chrome under wasm-bindgen-test.
    #[cfg(target_arch = "wasm32")]
    use wasm_bindgen_test::wasm_bindgen_test as test;

    #[test]
    fn draws_a_jitter_from_zero_to_one_that_varies() {
        let draws: Vec<f64> = (0..100).map(|_| jitter()).collect();
        assert!(
            draws.iter().all(|draw| (0.0..=1.0).contains(draw)),
            "{draws:?}"
        );
        assert!(draws.windows(2).any(|pair| pair[0] != pair[1]), "{draws:?}");
    }

    // wasm32 times its waits with `setTimeout`, in whole milliseconds.
    #[cfg(target_arch = "wasm32")]
    #[test]
    fn rounds_a_timeout_up_to_the_next_millisecond() {
        let millis: Vec<_> = [
            Duration::ZERO,
            Duration::from_nanos(1),
            Duration::from_micros(1_500),
            Duration::from_secs(25),
        ]
        .into_iter()
        .map(timeout_millis)
        .collect();
        assert_eq!(millis, [0, 1, 2, 25_000]);
    }

    // wasm32 times its waits with `setTimeout`, which fires at once above
    // `i32::MAX` milliseconds.
    #[cfg(target_arch = "wasm32")]
    #[test]
    fn caps_a_timeout_at_the_longest_that_set_timeout_takes() {
        let millis: Vec<_> = [Duration::from_secs(30 * 24 * 3600), Duration::MAX]
            .into_iter()
            .map(timeout_millis)
            .collect();
        assert_eq!(millis, [i32::MAX as u32; 2]);
    }

    // wasm32 reads its clock and times its waits through the JavaScript host.
    #[cfg(target_arch = "wasm32")]
    #[test]
    async fn moves_the_clock_on_while_a_wait_runs() {
        let clock = Clock::start();
        sleep(Duration::from_millis(20)).await;
        let elapsed = clock.elapsed();
        assert!(elapsed >= Duration::from_millis(15), "{elapsed:?}");
    }

    // wasm32 times the limit with `setTimeout`.
    #[cfg(target_arch = "wasm32")]
    #[test]
    async fn stops_waiting_for_a_future_at_the_limit() {
        let clock = Clock::start();
        within(Duration::from_millis(20), std::future::pending()).await;
        let elapsed = clock.elapsed();
        assert!(elapsed >= Duration::from_millis(15), "{elapsed:?}");
    }
}
