//! The public client: a handle to the shell's task.

use std::{
    fmt,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use futures_core::Stream;
use futures_util::future::join_all;
use tokio::sync::{mpsc, oneshot, watch};

use crate::{
    BroadcastMessage, ErrorKind, HeartbeatEvent, PostgresChange, PostgresChangesOptions,
    PresenceChange, PresenceState, RealtimeChannel, RealtimeChannelConfiguration,
    RealtimeChannelEvent, RealtimeChannelStatus, RealtimeClientStatus, RealtimeError,
    RealtimeServerLogLevel, Result, WebSocketTransport, endpoint,
    http::Http,
    machine::{AccessToken, ChannelId, Delivery, Options, Outcome, StreamId, WaiterId},
    shell::{self, Input, Shared, Shell},
};

/// How long a join, a leave or a push that waits for its reply waits, and
/// how long an HTTP broadcast waits for its token and its response, as
/// supabase-swift's default `requestTimeout`.
pub(crate) const JOIN_TIMEOUT: Duration = Duration::from_secs(10);

/// The shortest time between two calls of the access token callback, as
/// supabase-swift's `accessTokenRefreshInterval`.
const ACCESS_TOKEN_REFRESH_INTERVAL: Duration = Duration::from_secs(10);

/// How long before the token's `exp` the client asks the access token
/// callback for a new one, as supabase-swift's `accessTokenRefreshLeeway`.
const ACCESS_TOKEN_REFRESH_LEEWAY: Duration = Duration::from_secs(60);

/// The client name and version that a join sends, as supabase-swift's
/// `X-Client-Info`.
const CLIENT_INFO: &str = concat!("realtime-rs/", env!("CARGO_PKG_VERSION"));

/// A client of Supabase Realtime: one WebSocket connection.
///
/// A clone is a handle to the same connection. The connection closes when
/// the last handle is dropped.
///
/// # Example
///
/// ```
/// # async fn run() -> supabase_realtime::Result<()> {
/// use supabase_realtime::RealtimeClient;
///
/// let client = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key")?;
/// client.connect().await?;
/// assert!(client.status().is_connected());
/// client.disconnect().await;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct RealtimeClient {
    inner: Arc<Inner>,
}

/// What every handle of a client shares.
pub(crate) struct Inner {
    /// The shell's inbox.
    pub(crate) inbox: mpsc::UnboundedSender<Input>,
    /// The last status the shell published.
    status: Arc<Mutex<RealtimeClientStatus>>,
    /// The last waiter id issued.
    last_waiter: AtomicU64,
    /// The channels created and not removed, which the shell also reads.
    pub(crate) channels: Arc<Mutex<Registry>>,
    /// The client of the REST endpoints.
    pub(crate) http: Http,
    /// The last token the shell published, which an HTTP broadcast sends.
    access_token: Arc<Mutex<Option<AccessToken>>>,
    /// The access token callback, which an HTTP broadcast asks for its
    /// token.
    access_token_callback: Option<AccessTokenCallback>,
}

impl Inner {
    /// A new waiter id.
    pub(crate) fn next_waiter(&self) -> WaiterId {
        WaiterId(self.last_waiter.fetch_add(1, Ordering::Relaxed) + 1)
    }

    /// The token an HTTP broadcast sends, or `None` to send only the API
    /// key, as supabase-swift's `httpSendAccessToken`. With a callback, each
    /// broadcast asks it, with no refresh interval, so its failure reaches the
    /// caller as [`ErrorKind::AccessToken`] and its `None` means no signed-in
    /// user. Without one, the token is the one stored by
    /// [`RealtimeClient::set_auth`].
    pub(crate) async fn http_access_token(&self) -> Result<Option<AccessToken>> {
        let Some(callback) = &self.access_token_callback else {
            return Ok(self
                .access_token
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .clone());
        };
        match callback().await {
            Ok(token) => Ok(token.map(AccessToken::new)),
            Err(error) => Err(RealtimeError::access_token_failed(error)),
        }
    }

    /// The registry of channels, locked.
    pub(crate) fn registry(&self) -> MutexGuard<'_, Registry> {
        self.channels.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Every channel a client created and did not remove, as supabase-swift's
/// `channelStates`. A handle with no entry is spent: `remove_channel` or a
/// server `phx_close` removed it.
#[derive(Default)]
pub(crate) struct Registry {
    /// The live channels, in creation order.
    entries: Vec<Registered>,
    /// The last channel id issued.
    last_id: u64,
    /// The last presence stream id issued.
    last_stream: u64,
}

/// A live channel, the subscribers of its status, those of its broadcasts
/// with the event each one listens to, those of its Postgres changes with
/// their options, in the order they were opened, those of its events, its
/// presence state, and the subscribers of its presence changes.
struct Registered {
    channel: RealtimeChannel,
    subscribers: Vec<mpsc::UnboundedSender<RealtimeChannelStatus>>,
    broadcasts: Vec<(String, mpsc::UnboundedSender<BroadcastMessage>)>,
    postgres: Vec<(
        PostgresChangesOptions,
        mpsc::UnboundedSender<PostgresChange>,
    )>,
    events: Vec<mpsc::UnboundedSender<RealtimeChannelEvent>>,
    presence: watch::Sender<PresenceState>,
    presence_changes: Vec<(StreamId, mpsc::UnboundedSender<PresenceChange>)>,
    /// What ends each presence state stream: dropping the sender.
    presence_state_ends: Vec<(StreamId, oneshot::Sender<()>)>,
}

impl Registry {
    /// Whether `channel` is live: created here and not removed.
    pub(crate) fn contains(&self, channel: &RealtimeChannel) -> bool {
        self.entries.iter().any(|entry| entry.channel.is(channel))
    }

    /// Adds `subscriber` to the status of `channel` and sends it the current
    /// status. A spent channel drops it, which ends its stream.
    pub(crate) fn subscribe(
        &mut self,
        channel: &RealtimeChannel,
        subscriber: mpsc::UnboundedSender<RealtimeChannelStatus>,
    ) {
        if let Some(entry) = self
            .entries
            .iter_mut()
            .find(|entry| entry.channel.is(channel))
        {
            if subscriber.send(entry.channel.status()).is_ok() {
                entry.subscribers.push(subscriber);
            }
        }
    }

    /// Adds `subscriber` to the broadcasts of `event` on `channel`, or of
    /// every event for `"*"`. A spent channel drops it, which ends its
    /// stream.
    pub(crate) fn listen(
        &mut self,
        channel: &RealtimeChannel,
        event: String,
        subscriber: mpsc::UnboundedSender<BroadcastMessage>,
    ) {
        if let Some(entry) = self
            .entries
            .iter_mut()
            .find(|entry| entry.channel.is(channel))
        {
            // A stream whose consumer is gone leaves here too, so a quiet
            // channel does not keep them.
            entry
                .broadcasts
                .retain(|(_, subscriber)| !subscriber.is_closed());
            entry.broadcasts.push((event, subscriber));
        }
    }

    /// Adds `subscriber` to the Postgres changes of `channel` that
    /// `options` asks for, and returns whether it did. A spent channel
    /// drops it, which ends its stream.
    pub(crate) fn listen_postgres(
        &mut self,
        channel: &RealtimeChannel,
        options: PostgresChangesOptions,
        subscriber: mpsc::UnboundedSender<PostgresChange>,
    ) -> bool {
        let Some(entry) = self
            .entries
            .iter_mut()
            .find(|entry| entry.channel.is(channel))
        else {
            return false;
        };
        entry.postgres.push((options, subscriber));
        true
    }

    /// Adds `subscriber` to the events of `channel`. A spent channel drops
    /// it, which ends its stream.
    pub(crate) fn listen_events(
        &mut self,
        channel: &RealtimeChannel,
        subscriber: mpsc::UnboundedSender<RealtimeChannelEvent>,
    ) {
        if let Some(entry) = self
            .entries
            .iter_mut()
            .find(|entry| entry.channel.is(channel))
        {
            // A stream whose consumer is gone leaves here too, so a quiet
            // channel does not keep them.
            entry.events.retain(|subscriber| !subscriber.is_closed());
            entry.events.push(subscriber);
        }
    }

    /// Adds `subscriber` to the presence changes of `channel`, and returns
    /// the id of its stream. A spent channel drops it, which ends its
    /// stream, and returns `None`.
    pub(crate) fn listen_presence(
        &mut self,
        channel: &RealtimeChannel,
        subscriber: mpsc::UnboundedSender<PresenceChange>,
    ) -> Option<StreamId> {
        let entry = self
            .entries
            .iter_mut()
            .find(|entry| entry.channel.is(channel))?;
        // A stream whose consumer is gone leaves here too, so a quiet
        // channel does not keep them.
        entry
            .presence_changes
            .retain(|(_, subscriber)| !subscriber.is_closed());
        self.last_stream += 1;
        let stream = StreamId(self.last_stream);
        entry.presence_changes.push((stream, subscriber));
        Some(stream)
    }

    /// A receiver of the presence state of `channel`, what ends its stream,
    /// and the id of that stream, or `None` for a spent channel.
    pub(crate) fn watch_presence(
        &mut self,
        channel: &RealtimeChannel,
    ) -> Option<(
        StreamId,
        watch::Receiver<PresenceState>,
        oneshot::Receiver<()>,
    )> {
        let entry = self
            .entries
            .iter_mut()
            .find(|entry| entry.channel.is(channel))?;
        // A stream whose consumer is gone leaves here too.
        entry
            .presence_state_ends
            .retain(|(_, end)| !end.is_closed());
        self.last_stream += 1;
        let stream = StreamId(self.last_stream);
        let (end, ended) = oneshot::channel();
        entry.presence_state_ends.push((stream, end));
        Some((stream, entry.presence.subscribe(), ended))
    }

    /// Ends the presence stream `stream` of the live channel `id`.
    pub(crate) fn end_presence_stream(&mut self, id: ChannelId, stream: StreamId) {
        if let Some(entry) = self
            .entries
            .iter_mut()
            .find(|entry| entry.channel.id() == id)
        {
            entry.presence_changes.retain(|(other, _)| *other != stream);
            entry
                .presence_state_ends
                .retain(|(other, _)| *other != stream);
        }
    }

    /// Whether a presence stream of `channel` is open, which turns presence
    /// on for the joins of its next subscription, as supabase-swift's
    /// `joinSnapshot`.
    pub(crate) fn presence_requested(&self, channel: &RealtimeChannel) -> bool {
        self.entries
            .iter()
            .find(|entry| entry.channel.is(channel))
            .is_some_and(|entry| {
                entry
                    .presence_state_ends
                    .iter()
                    .any(|(_, end)| !end.is_closed())
                    || entry
                        .presence_changes
                        .iter()
                        .any(|(_, subscriber)| !subscriber.is_closed())
            })
    }

    /// The options of the open Postgres changes streams of `channel`, in
    /// the order they were opened, which its join sends, as
    /// supabase-swift's `joinSnapshot`. A stream whose consumer is gone
    /// leaves.
    pub(crate) fn bindings(&mut self, channel: &RealtimeChannel) -> Vec<PostgresChangesOptions> {
        let Some(entry) = self
            .entries
            .iter_mut()
            .find(|entry| entry.channel.is(channel))
        else {
            return Vec::new();
        };
        entry
            .postgres
            .retain(|(_, subscriber)| !subscriber.is_closed());
        entry
            .postgres
            .iter()
            .map(|(options, _)| options.clone())
            .collect()
    }

    /// Hands `delivery` to the streams of the live channel `id` it belongs
    /// to. Event names match exactly, case included, as the server sends
    /// them.
    pub(crate) fn deliver(&mut self, id: ChannelId, delivery: Delivery) {
        let Some(entry) = self
            .entries
            .iter_mut()
            .find(|entry| entry.channel.id() == id)
        else {
            return;
        };
        match delivery {
            // A stream whose consumer is gone is dropped, whatever its event.
            Delivery::Broadcast(message) => entry.broadcasts.retain(|(event, subscriber)| {
                if event == "*" || event == message.event() {
                    subscriber.send(message.clone()).is_ok()
                } else {
                    !subscriber.is_closed()
                }
            }),
            // A change reaches only the streams that one of the bindings the
            // server matched it to fits, as in supabase-swift.
            Delivery::PostgresChange { change, matched } => {
                entry.postgres.retain(|(options, subscriber)| {
                    if matched
                        .iter()
                        .any(|binding| binding.matches(options, &change))
                    {
                        subscriber.send(change.clone()).is_ok()
                    } else {
                        !subscriber.is_closed()
                    }
                });
            }
            Delivery::Event(event) => entry
                .events
                .retain(|subscriber| subscriber.send(event.clone()).is_ok()),
            // The state goes first, so a consumer that sees the change can
            // read the state it produced.
            Delivery::Presence { change, state } => {
                entry.presence.send_replace(state);
                entry
                    .presence_changes
                    .retain(|(_, subscriber)| subscriber.send(change.clone()).is_ok());
            }
        }
    }

    /// The presence state of `channel`, as of its last sync. A spent
    /// channel reads an empty state.
    pub(crate) fn presence_state(&self, channel: &RealtimeChannel) -> PresenceState {
        self.entries
            .iter()
            .find(|entry| entry.channel.is(channel))
            .map(|entry| entry.presence.borrow().clone())
            .unwrap_or_default()
    }

    /// Publishes `status` for the live channel `id`. A spent channel keeps
    /// reading [`RealtimeChannelStatus::Unsubscribed`].
    pub(crate) fn publish(&mut self, id: ChannelId, status: &RealtimeChannelStatus) {
        if let Some(entry) = self
            .entries
            .iter_mut()
            .find(|entry| entry.channel.id() == id)
        {
            entry.channel.set_status(status.clone());
            entry
                .subscribers
                .retain(|subscriber| subscriber.send(status.clone()).is_ok());
        }
    }

    /// Spends the channel `id`: its status reads
    /// [`RealtimeChannelStatus::Unsubscribed`], and its streams end.
    pub(crate) fn finish(&mut self, id: ChannelId) {
        if let Some(index) = self
            .entries
            .iter()
            .position(|entry| entry.channel.id() == id)
        {
            self.entries
                .remove(index)
                .channel
                .set_status(RealtimeChannelStatus::Unsubscribed);
        }
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        let _ = self.inbox.send(Input::Shutdown);
    }
}

impl RealtimeClient {
    /// Creates a client of the Realtime server at `url`, such as
    /// `https://<project>.supabase.co/realtime/v1`, with the project's
    /// `api_key`, and the default transport.
    ///
    /// Fails as [`RealtimeClientBuilder::build`] does.
    pub fn new(url: impl Into<String>, api_key: impl Into<String>) -> Result<Self> {
        RealtimeClient::builder(url, api_key).build()
    }

    /// Starts the configuration of a client, as [`RealtimeClient::new`] takes
    /// it.
    pub fn builder(url: impl Into<String>, api_key: impl Into<String>) -> RealtimeClientBuilder {
        RealtimeClientBuilder {
            url: url.into(),
            api_key: api_key.into(),
            transport: None,
            heartbeat_interval: RealtimeClientBuilder::DEFAULT_HEARTBEAT_INTERVAL,
            disconnect_on_empty_channels_after:
                RealtimeClientBuilder::DEFAULT_DISCONNECT_ON_EMPTY_CHANNELS_AFTER,
            access_token: None,
            server_log_level: None,
        }
    }

    /// The current status of the connection.
    pub fn status(&self) -> RealtimeClientStatus {
        self.inner
            .status
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// A stream of the connection status: the status when the stream starts,
    /// then every change. It ends when the last client handle is dropped.
    pub fn status_changes(&self) -> StatusChanges {
        let (subscriber, changes) = mpsc::unbounded_channel();
        let _ = self.inner.inbox.send(Input::StatusChanges(subscriber));
        StatusChanges { changes }
    }

    /// A stream of each step of the heartbeat cycle, from the call on. It
    /// never replays an earlier step, and it ends when the last client
    /// handle is dropped.
    ///
    /// # Example
    ///
    /// ```
    /// # async fn run() -> supabase_realtime::Result<()> {
    /// use supabase_realtime::{HeartbeatEvent, RealtimeClient};
    ///
    /// let client = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key")?;
    /// let mut heartbeats = client.heartbeats();
    /// client.connect().await?;
    /// while let Some(event) = heartbeats.next().await {
    ///     if let HeartbeatEvent::Acknowledged { latency } = event {
    ///         println!("round trip: {latency:?}");
    ///         break;
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn heartbeats(&self) -> Heartbeats {
        let (subscriber, events) = mpsc::unbounded_channel();
        let _ = self.inner.inbox.send(Input::Heartbeats(subscriber));
        Heartbeats { events }
    }

    /// Opens the WebSocket connection and returns once it is open.
    ///
    /// A call while connected returns at once, and a call while an attempt
    /// is in flight waits for that attempt. When the first attempt fails,
    /// the client stops and this call fails.
    ///
    /// Once connected, a socket that drops is opened again after a growing,
    /// random wait of at most 30 seconds, as
    /// [`RealtimeClientStatus::Reconnecting`] reports, unless the server
    /// closed it with a code from 4000 or the error can never succeed. A call
    /// during that wait tries at once; if that attempt fails, this call fails
    /// and the automatic reconnect carries on.
    ///
    /// Fails with the error of the transport, such as
    /// [`ErrorKind::Transport`] when the socket does not open or
    /// [`ErrorKind::Unauthorized`] when the server refuses the key, or with
    /// [`ErrorKind::Cancelled`] when [`RealtimeClient::disconnect`]
    /// interrupts the attempt.
    pub async fn connect(&self) -> Result<()> {
        tracing::debug!("Connecting...");
        let waiter = self.inner.next_waiter();
        let (reply, outcome) = oneshot::channel();
        let _ = self.inner.inbox.send(Input::Connect { waiter, reply });
        match wait(&self.inner.inbox, waiter, outcome).await {
            Some(Outcome::Success) => Ok(()),
            Some(Outcome::Failure(error)) => Err(error),
            Some(Outcome::Cancelled) | None => Err(RealtimeError::cancelled()),
        }
    }

    /// The channel of `topic`, such as `"room:lobby"`: the live one this
    /// client created for it, or a new one that has not joined, with the
    /// default [`RealtimeChannelConfiguration`]. It does not subscribe: call
    /// [`RealtimeChannel::subscribe`].
    pub fn channel(&self, topic: impl Into<String>) -> RealtimeChannel {
        self.channel_with(topic, RealtimeChannelConfiguration::default())
    }

    /// The channel of `topic`, as [`RealtimeClient::channel`], with
    /// `configuration` when the call creates it.
    ///
    /// The live channel of `topic` keeps its own configuration: when it is
    /// another one, the call logs a warning and returns the channel
    /// unchanged. Remove the channel first to change its configuration.
    pub fn channel_with(
        &self,
        topic: impl Into<String>,
        configuration: RealtimeChannelConfiguration,
    ) -> RealtimeChannel {
        let topic = topic.into();
        let mut registry = self.inner.registry();
        if let Some(entry) = registry
            .entries
            .iter()
            .find(|entry| entry.channel.topic() == topic)
        {
            if *entry.channel.configuration() != configuration {
                tracing::warn!(
                    "Channel \"{topic}\" already exists with a different configuration. The \
                     existing channel is returned unchanged; remove it first to change its \
                     configuration."
                );
            }
            return entry.channel.clone();
        }
        registry.last_id += 1;
        let id = ChannelId(registry.last_id);
        let channel = RealtimeChannel::new(id, topic, configuration, Arc::downgrade(&self.inner));
        registry.entries.push(Registered {
            channel: channel.clone(),
            subscribers: Vec::new(),
            broadcasts: Vec::new(),
            postgres: Vec::new(),
            events: Vec::new(),
            presence: watch::Sender::new(PresenceState::default()),
            presence_changes: Vec::new(),
            presence_state_ends: Vec::new(),
        });
        let _ = self.inner.inbox.send(Input::ChannelCreated(id));
        channel
    }

    /// Sets the access token that channels join with, for Realtime
    /// authorization and row level security, and sends it to the channels
    /// that joined, when it changed.
    ///
    /// Until a token is set, channels join with the API key. A token set
    /// while disconnected goes with the next joins.
    ///
    /// `None` asks the callback of
    /// [`RealtimeClientBuilder::access_token`] for the token, and returns
    /// once the call ends. The callback is called at most once every 10
    /// seconds; within that time the stored token stays. Without a callback,
    /// `None` keeps the stored token.
    ///
    /// # Example
    ///
    /// ```
    /// # async fn run() -> supabase_realtime::Result<()> {
    /// use supabase_realtime::RealtimeClient;
    ///
    /// let client = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key")?;
    /// client.set_auth(Some("user-jwt".to_owned())).await;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn set_auth(&self, token: Option<String>) {
        let (done, ended) = oneshot::channel();
        let input = Input::SetAuth {
            token: token.map(AccessToken::new),
            done,
        };
        if self.inner.inbox.send(input).is_ok() {
            let _ = ended.await;
        }
    }

    /// Every channel this client created and did not remove, in creation
    /// order.
    ///
    /// [`RealtimeClient::channel`] adds a channel.
    /// [`RealtimeClient::remove_channel`],
    /// [`RealtimeClient::remove_all_channels`], and a server that closes the
    /// channel remove it.
    pub fn channels(&self) -> Vec<RealtimeChannel> {
        self.inner
            .registry()
            .entries
            .iter()
            .map(|entry| entry.channel.clone())
            .collect()
    }

    /// Unsubscribes from and removes `channel`, ending every stream of its
    /// status and of its broadcasts.
    ///
    /// The channel is removed before the call first waits: its status reads
    /// [`RealtimeChannelStatus::Unsubscribed`], its streams end, and
    /// [`RealtimeChannel::subscribe`] fails with
    /// [`ErrorKind::ChannelRemoved`]. A subscribe in flight fails the same
    /// way. A subscribed or joining channel then leaves the topic, and the
    /// call returns once the leave ends, within 10 seconds. A new channel
    /// of the topic, from [`RealtimeClient::channel`], can subscribe
    /// meanwhile.
    ///
    /// Once no channel is left, the client disconnects after
    /// [`RealtimeClientBuilder::disconnect_on_empty_channels_after`], unless
    /// a channel subscribes before.
    ///
    /// A channel that is already removed, or that another client created,
    /// returns at once.
    pub async fn remove_channel(&self, channel: &RealtimeChannel) {
        let waiter = self.inner.next_waiter();
        let (reply, outcome) = oneshot::channel();
        {
            let mut registry = self.inner.registry();
            if !registry.contains(channel) {
                return;
            }
            registry.finish(channel.id());
            // Sent under the lock, so no call that saw the channel live
            // reaches the shell after the removal.
            let _ = self.inner.inbox.send(Input::RemoveChannel {
                channel: channel.id(),
                waiter,
                reply,
            });
        }
        wait(&self.inner.inbox, waiter, outcome).await;
    }

    /// Unsubscribes from and removes every channel, as
    /// [`RealtimeClient::remove_channel`] does, then disconnects at once.
    pub async fn remove_all_channels(&self) {
        let channels = self.channels();
        join_all(channels.iter().map(|channel| self.remove_channel(channel))).await;
        self.disconnect().await;
    }

    /// Closes the WebSocket connection with a normal closure, and returns
    /// once the close frame is sent, or after 10 seconds on native targets.
    /// A [`RealtimeClient::connect`] in flight fails with
    /// [`ErrorKind::Cancelled`].
    pub async fn disconnect(&self) {
        self.close(None, None).await;
    }

    /// Closes the WebSocket connection, as [`RealtimeClient::disconnect`]
    /// does, with a close `code` and `reason` for the server.
    pub async fn disconnect_with(&self, code: u16, reason: impl Into<String>) {
        self.close(Some(code), Some(reason.into())).await;
    }

    /// Asks the shell to disconnect and waits for the close frame.
    async fn close(&self, code: Option<u16>, reason: Option<String>) {
        tracing::debug!("Closing WebSocket connection");
        let (done, sent) = oneshot::channel();
        let _ = self
            .inner
            .inbox
            .send(Input::Disconnect { code, reason, done });
        let _ = sent.await;
    }
}

impl fmt::Debug for RealtimeClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RealtimeClient")
            .field("status", &self.status())
            .finish_non_exhaustive()
    }
}

/// Waits for the outcome of `waiter`, and tells the shell when the future is
/// dropped before it comes. `None` once the shell is gone.
pub(crate) async fn wait(
    inbox: &mpsc::UnboundedSender<Input>,
    waiter: WaiterId,
    outcome: oneshot::Receiver<Outcome>,
) -> Option<Outcome> {
    let mut guard = WaitGuard {
        inbox,
        waiter: Some(waiter),
    };
    let outcome = outcome.await;
    guard.waiter = None;
    outcome.ok()
}

/// Tells the shell that a caller stopped waiting, when its future is dropped
/// before the outcome.
pub(crate) struct WaitGuard<'a> {
    pub(crate) inbox: &'a mpsc::UnboundedSender<Input>,
    /// The waiter, until its outcome arrives.
    pub(crate) waiter: Option<WaiterId>,
}

impl Drop for WaitGuard<'_> {
    fn drop(&mut self) {
        if let Some(waiter) = self.waiter {
            let _ = self.inbox.send(Input::WaiterCancelled(waiter));
        }
    }
}

/// The configuration of a [`RealtimeClient`].
///
/// ```compile_fail
/// #![deny(unused_must_use)]
/// supabase_realtime::RealtimeClient::builder("https://abc.supabase.co/realtime/v1", "key");
/// ```
#[must_use = "a builder does nothing until build is called"]
pub struct RealtimeClientBuilder {
    url: String,
    api_key: String,
    transport: Option<Arc<dyn WebSocketTransport>>,
    heartbeat_interval: Duration,
    disconnect_on_empty_channels_after: Duration,
    access_token: Option<AccessTokenCallback>,
    server_log_level: Option<RealtimeServerLogLevel>,
}

/// The error of an access token callback.
type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// What one call of the access token callback returns.
type TokenResult = std::result::Result<Option<String>, BoxError>;

/// The access token callback, as the shell calls it.
// Native targets run the shell's tasks on any thread of the runtime.
#[cfg(not(target_arch = "wasm32"))]
pub(crate) type AccessTokenCallback =
    Arc<dyn Fn() -> crate::BoxFuture<'static, TokenResult> + Send + Sync>;

/// The access token callback, as the shell calls it.
// wasm32 futures, such as those of a `fetch`, are not `Send`, so the callback
// need not be. The JavaScript host has one thread, so the wrapper only lets
// the callback cross the `Send` bound of the client.
#[cfg(target_arch = "wasm32")]
pub(crate) type AccessTokenCallback = send_wrapper::SendWrapper<
    Arc<dyn Fn() -> std::pin::Pin<Box<dyn Future<Output = TokenResult>>>>,
>;

impl RealtimeClientBuilder {
    /// How long the socket stays open once no channel is left, unless
    /// [`RealtimeClientBuilder::disconnect_on_empty_channels_after`] sets
    /// another: two default heartbeat intervals, as in supabase-swift.
    pub const DEFAULT_DISCONNECT_ON_EMPTY_CHANNELS_AFTER: Duration = Duration::from_secs(50);

    /// The time between heartbeats unless
    /// [`RealtimeClientBuilder::heartbeat_interval`] sets another, as in
    /// supabase-swift.
    pub const DEFAULT_HEARTBEAT_INTERVAL: Duration = Duration::from_secs(25);

    /// Sets how often the client sends a heartbeat to keep the connection
    /// alive: 25 seconds by default.
    ///
    /// When a heartbeat has no reply by the next one, the client treats the
    /// socket as dead and closes it, so a dead socket is found within two
    /// intervals. A lower value finds one sooner, at the cost of more
    /// traffic. On wasm32 an interval over `i32::MAX` milliseconds, about
    /// 24.8 days, waits that long, the most that `setTimeout` takes.
    pub fn heartbeat_interval(mut self, interval: Duration) -> Self {
        self.heartbeat_interval = interval;
        self
    }

    /// Sets how long the client keeps the socket open once
    /// [`RealtimeClient::remove_channel`] removed the last channel: 50
    /// seconds by default. A channel that subscribes within this time
    /// reuses the socket and stops the disconnect. Zero disconnects at once.
    ///
    /// A channel created and not removed counts, even if it never
    /// subscribed. On wasm32 a wait over `i32::MAX` milliseconds waits
    /// that long, as [`RealtimeClientBuilder::heartbeat_interval`] does.
    pub fn disconnect_on_empty_channels_after(mut self, after: Duration) -> Self {
        self.disconnect_on_empty_channels_after = after;
        self
    }

    /// Sets the callback that returns the access token channels join with,
    /// for Realtime authorization and row level security.
    ///
    /// The client calls it before each join and on each heartbeat, unless
    /// the last call is less than 10 seconds old, one minute before the
    /// token's `exp` while connected, and once after the server refuses an
    /// expired token. `Ok(None)` means no signed-in user: the client clears
    /// the token, later joins carry none, and the joined channels get the
    /// API key. An error, or no answer within 10 seconds, keeps the current
    /// token. A result that arrives after [`RealtimeClient::set_auth`] set a
    /// newer token is dropped. On wasm32, the callback and its future need
    /// not be `Send` or `Sync`.
    ///
    /// [`RealtimeChannel::http_send`](crate::RealtimeChannel::http_send)
    /// calls it for every request, with no refresh interval. An error fails
    /// the call with [`ErrorKind::AccessToken`], and `Ok(None)` sends only the
    /// API key.
    ///
    /// # Example
    ///
    /// ```
    /// # async fn run() -> supabase_realtime::Result<()> {
    /// use std::convert::Infallible;
    ///
    /// use supabase_realtime::RealtimeClient;
    ///
    /// let client = RealtimeClient::builder("https://abc.supabase.co/realtime/v1", "anon-key")
    ///     .access_token(|| async { Ok::<_, Infallible>(Some("user-jwt".to_owned())) })
    ///     .build()?;
    /// # Ok(())
    /// # }
    /// ```
    // Native targets run the callback on any thread of the runtime.
    #[cfg(not(target_arch = "wasm32"))]
    pub fn access_token<F, Fut, E>(mut self, callback: F) -> Self
    where
        F: Fn() -> Fut + Send + Sync + 'static,
        Fut: Future<Output = std::result::Result<Option<String>, E>> + Send + 'static,
        E: Into<BoxError>,
    {
        self.access_token = Some(Arc::new(move || {
            let call = callback();
            Box::pin(async move { call.await.map_err(Into::into) })
        }));
        self
    }

    /// Sets the callback that returns the access token channels join with.
    /// On wasm32, the callback and its future need not be `Send` or `Sync`;
    /// otherwise as on other targets.
    // wasm32 futures, such as those of a `fetch`, are not `Send`.
    #[cfg(target_arch = "wasm32")]
    pub fn access_token<F, Fut, E>(mut self, callback: F) -> Self
    where
        F: Fn() -> Fut + 'static,
        Fut: Future<Output = std::result::Result<Option<String>, E>> + 'static,
        E: Into<BoxError>,
    {
        let callback: Arc<dyn Fn() -> std::pin::Pin<Box<dyn Future<Output = TokenResult>>>> =
            Arc::new(move || {
                let call = callback();
                Box::pin(async move { call.await.map_err(Into::into) })
            });
        self.access_token = Some(send_wrapper::SendWrapper::new(callback));
        self
    }

    /// Sets how much the Realtime server logs for this connection. Without
    /// it, the server keeps its own level.
    ///
    /// The client sends the level as the `log_level` query item of the
    /// WebSocket URL. It does not change what the client itself logs.
    pub fn server_log_level(mut self, level: RealtimeServerLogLevel) -> Self {
        self.server_log_level = Some(level);
        self
    }

    /// Opens connections through `transport` instead of the default of the
    /// target, which [`WebSocketTransport`] names.
    pub fn transport<T>(mut self, transport: T) -> Self
    where
        T: WebSocketTransport,
    {
        self.transport = Some(Arc::new(transport));
        self
    }

    /// Creates the client and starts its task. It does not connect.
    ///
    /// Fails with [`ErrorKind::InvalidConfiguration`] when the URL does not
    /// parse, has no host, or has a scheme other than `http`, `https`, `ws`
    /// or `wss`; when the heartbeat interval is zero; when it is called
    /// outside a Tokio runtime on a native target.
    pub fn build(self) -> Result<RealtimeClient> {
        let url =
            endpoint::websocket_url(&self.url, &self.api_key, self.server_log_level.as_ref())?;
        if self.heartbeat_interval.is_zero() {
            return Err(RealtimeError::new(
                ErrorKind::InvalidConfiguration,
                "RealtimeClient configured with a heartbeat interval of zero",
            ));
        }
        let transport = match self.transport {
            Some(transport) => transport,
            None => default_transport()?,
        };
        has_runtime()?;
        let http = Http::new(&self.url, self.api_key.clone(), CLIENT_INFO)?;
        let shared = Shared::new();
        let (inbox, inputs) = mpsc::unbounded_channel();
        let options = Options {
            heartbeat_interval: self.heartbeat_interval,
            timeout: JOIN_TIMEOUT,
            version: CLIENT_INFO.to_owned(),
            disconnect_on_empty_channels_after: self.disconnect_on_empty_channels_after,
            has_access_token_callback: self.access_token.is_some(),
            access_token_refresh_interval: ACCESS_TOKEN_REFRESH_INTERVAL,
            access_token_refresh_leeway: ACCESS_TOKEN_REFRESH_LEEWAY,
            api_key: AccessToken::new(self.api_key),
        };
        let access_token_callback = self.access_token.clone();
        let shell = Shell::new(
            inbox.clone(),
            transport,
            url,
            self.access_token,
            options,
            shared.clone(),
        );
        shell::spawn(shell.run(inputs));
        Ok(RealtimeClient {
            inner: Arc::new(Inner {
                inbox,
                status: shared.status,
                last_waiter: AtomicU64::new(0),
                channels: shared.channels,
                http,
                access_token: shared.access_token,
                access_token_callback,
            }),
        })
    }
}

impl fmt::Debug for RealtimeClientBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RealtimeClientBuilder")
            .field("url", &self.url)
            .field("custom_transport", &self.transport.is_some())
            .field("access_token_callback", &self.access_token.is_some())
            .field("server_log_level", &self.server_log_level)
            .field("heartbeat_interval", &self.heartbeat_interval)
            .field(
                "disconnect_on_empty_channels_after",
                &self.disconnect_on_empty_channels_after,
            )
            .finish_non_exhaustive()
    }
}

/// The default transport: tokio-tungstenite.
// tokio-tungstenite opens sockets over TCP, which wasm32 does not have.
#[cfg(not(target_arch = "wasm32"))]
fn default_transport() -> Result<Arc<dyn WebSocketTransport>> {
    Ok(Arc::new(crate::TungsteniteTransport::new()))
}

/// The default transport: the WebSocket of the JavaScript host.
// wasm32 has no TCP: it opens sockets through its JavaScript host.
#[cfg(target_arch = "wasm32")]
fn default_transport() -> Result<Arc<dyn WebSocketTransport>> {
    Ok(Arc::new(crate::WebSysTransport::new()))
}

/// Checks that the caller runs in a Tokio runtime, which the shell's tasks
/// need.
// Native targets spawn the shell's tasks on Tokio.
#[cfg(not(target_arch = "wasm32"))]
fn has_runtime() -> Result<()> {
    tokio::runtime::Handle::try_current()
        .map(drop)
        .map_err(|error| {
            RealtimeError::new(
                ErrorKind::InvalidConfiguration,
                "RealtimeClient must be built in a Tokio runtime",
            )
            .with_source(error)
        })
}

/// Checks for a runtime, which wasm32 does not need.
// wasm32 spawns the shell's tasks in the browser's event loop.
#[cfg(target_arch = "wasm32")]
fn has_runtime() -> Result<()> {
    Ok(())
}

/// The connection status of a [`RealtimeClient`], from
/// [`RealtimeClient::status_changes`].
#[derive(Debug)]
pub struct StatusChanges {
    changes: mpsc::UnboundedReceiver<RealtimeClientStatus>,
}

impl StatusChanges {
    /// The next status, or `None` once the client is gone.
    pub async fn next(&mut self) -> Option<RealtimeClientStatus> {
        self.changes.recv().await
    }
}

impl Stream for StatusChanges {
    type Item = RealtimeClientStatus;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.changes.poll_recv(cx)
    }
}

/// The heartbeat cycle of a [`RealtimeClient`], from
/// [`RealtimeClient::heartbeats`].
#[derive(Debug)]
pub struct Heartbeats {
    events: mpsc::UnboundedReceiver<HeartbeatEvent>,
}

impl Heartbeats {
    /// The next step, or `None` once the client is gone.
    pub async fn next(&mut self) -> Option<HeartbeatEvent> {
        self.events.recv().await
    }
}

impl Stream for Heartbeats {
    type Item = HeartbeatEvent;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.events.poll_recv(cx)
    }
}

#[cfg(test)]
mod tests {
    // On wasm32 the tests run in Node under wasm-bindgen-test.
    #[cfg(target_arch = "wasm32")]
    use wasm_bindgen_test::wasm_bindgen_test as test;

    use super::*;

    #[test]
    fn tells_the_shell_when_a_waiter_stops_waiting() {
        let (inbox, mut inputs) = mpsc::unbounded_channel();
        drop(WaitGuard {
            inbox: &inbox,
            waiter: Some(WaiterId(7)),
        });
        assert!(
            matches!(inputs.try_recv(), Ok(Input::WaiterCancelled(WaiterId(7)))),
            "the shell is told"
        );
    }

    #[test]
    fn tells_the_shell_nothing_once_the_outcome_arrived() {
        let (inbox, mut inputs) = mpsc::unbounded_channel();
        drop(WaitGuard {
            inbox: &inbox,
            waiter: None,
        });
        assert!(inputs.try_recv().is_err(), "the shell is not told");
    }

    #[test]
    fn hides_the_api_key_in_the_debug_output_of_the_builder() {
        let builder = RealtimeClient::builder("https://abc.supabase.co/realtime/v1", "secret-key");
        let debug = format!("{builder:?}");
        assert!(!debug.contains("secret-key"), "{debug}");
    }

    #[test]
    fn shows_only_whether_the_builder_has_an_access_token_callback() {
        let builder = RealtimeClient::builder("https://abc.supabase.co/realtime/v1", "key")
            .access_token(|| async {
                Ok::<_, std::convert::Infallible>(Some("user-jwt".to_owned()))
            });
        let debug = format!("{builder:?}");
        assert!(debug.contains("access_token_callback: true"), "{debug}");
    }

    /// A registry with one channel, and that channel.
    fn registry_with_a_channel() -> (Registry, RealtimeChannel) {
        let channel = RealtimeChannel::new(
            ChannelId(1),
            "room:lobby".to_owned(),
            RealtimeChannelConfiguration::default(),
            std::sync::Weak::new(),
        );
        let mut registry = Registry::default();
        registry.entries.push(Registered {
            channel: channel.clone(),
            subscribers: Vec::new(),
            broadcasts: Vec::new(),
            postgres: Vec::new(),
            events: Vec::new(),
            presence: watch::Sender::new(PresenceState::default()),
            presence_changes: Vec::new(),
            presence_state_ends: Vec::new(),
        });
        (registry, channel)
    }

    /// A broadcast of `event`.
    fn broadcast(event: &str) -> Delivery {
        Delivery::Broadcast(BroadcastMessage {
            event: event.to_owned(),
            payload: crate::BroadcastPayload::Json(serde_json::Value::Null),
            replayed: false,
        })
    }

    #[test]
    fn forgets_a_dropped_broadcast_stream_once_another_is_asked() {
        let (mut registry, channel) = registry_with_a_channel();
        let (dropped, _) = mpsc::unbounded_channel();
        registry.listen(&channel, "cursor".to_owned(), dropped);
        let (kept, _messages) = mpsc::unbounded_channel();
        registry.listen(&channel, "cursor".to_owned(), kept);
        assert_eq!(registry.entries[0].broadcasts.len(), 1);
    }

    #[test]
    fn forgets_a_dropped_broadcast_stream_of_another_event_on_a_delivery() {
        let (mut registry, channel) = registry_with_a_channel();
        let (dropped, _) = mpsc::unbounded_channel();
        registry.listen(&channel, "chat".to_owned(), dropped);
        registry.deliver(ChannelId(1), broadcast("cursor"));
        assert!(registry.entries[0].broadcasts.is_empty());
    }

    #[test]
    fn keeps_a_broadcast_stream_of_another_event_on_a_delivery() {
        let (mut registry, channel) = registry_with_a_channel();
        let (kept, _messages) = mpsc::unbounded_channel();
        registry.listen(&channel, "chat".to_owned(), kept);
        registry.deliver(ChannelId(1), broadcast("cursor"));
        assert_eq!(registry.entries[0].broadcasts.len(), 1);
    }

    #[test]
    fn forgets_a_dropped_event_stream_once_another_is_asked() {
        let (mut registry, channel) = registry_with_a_channel();
        let (dropped, _) = mpsc::unbounded_channel();
        registry.listen_events(&channel, dropped);
        let (kept, _events) = mpsc::unbounded_channel();
        registry.listen_events(&channel, kept);
        assert_eq!(registry.entries[0].events.len(), 1);
    }

    /// The inserts on `public.todos`.
    fn todo_inserts() -> PostgresChangesOptions {
        PostgresChangesOptions::new()
            .event(crate::PostgresChangeEvent::Insert)
            .table("todos")
    }

    /// An insert into `todos` that the server matched to its echo of
    /// [`todo_inserts`].
    fn todo_insert() -> Delivery {
        let data = serde_json::json!({"type": "INSERT", "commit_timestamp": "2024-01-02T03:04:05Z", "schema": "public", "table": "todos"});
        Delivery::PostgresChange {
            change: PostgresChange::from_data(data.as_object().unwrap()).unwrap(),
            matched: vec![crate::postgres_change::ServerPostgresBinding {
                id: 7,
                event: Some("INSERT".to_owned()),
                schema: "public".to_owned(),
                table: Some("todos".to_owned()),
                filter: None,
            }],
        }
    }

    #[test]
    fn hands_a_change_only_to_the_streams_a_matched_binding_fits() {
        let (mut registry, channel) = registry_with_a_channel();
        let (todos, mut todo_changes) = mpsc::unbounded_channel();
        registry.listen_postgres(&channel, todo_inserts(), todos);
        let (users, mut user_changes) = mpsc::unbounded_channel();
        registry.listen_postgres(&channel, todo_inserts().table("users"), users);
        registry.deliver(ChannelId(1), todo_insert());
        let received = (
            todo_changes
                .try_recv()
                .map(|change| change.table().to_owned()),
            user_changes.try_recv().is_err(),
        );
        assert_eq!(received, (Ok("todos".to_owned()), true), "{received:?}");
    }

    #[test]
    fn lists_the_options_of_the_open_postgres_streams_in_order() {
        let (mut registry, channel) = registry_with_a_channel();
        let (first, _first) = mpsc::unbounded_channel();
        registry.listen_postgres(&channel, todo_inserts(), first);
        let (dropped, _) = mpsc::unbounded_channel();
        registry.listen_postgres(&channel, PostgresChangesOptions::new(), dropped);
        let (last, _last) = mpsc::unbounded_channel();
        registry.listen_postgres(&channel, todo_inserts().table("users"), last);
        let bindings = registry.bindings(&channel);
        assert_eq!(
            (bindings, registry.entries[0].postgres.len()),
            (vec![todo_inserts(), todo_inserts().table("users")], 2),
            "{:?}",
            registry.entries[0].postgres
        );
    }

    #[test]
    fn lists_no_bindings_for_a_spent_channel() {
        let (mut registry, channel) = registry_with_a_channel();
        let (stream, _changes) = mpsc::unbounded_channel();
        registry.listen_postgres(&channel, todo_inserts(), stream);
        registry.finish(ChannelId(1));
        let bindings = registry.bindings(&channel);
        assert!(bindings.is_empty(), "{bindings:?}");
    }

    #[test]
    fn forgets_a_dropped_postgres_stream_on_a_delivery() {
        let (mut registry, channel) = registry_with_a_channel();
        let (matched, _) = mpsc::unbounded_channel();
        registry.listen_postgres(&channel, todo_inserts(), matched);
        let (other, _) = mpsc::unbounded_channel();
        registry.listen_postgres(&channel, todo_inserts().table("users"), other);
        registry.deliver(ChannelId(1), todo_insert());
        assert!(registry.entries[0].postgres.is_empty());
    }

    #[test]
    fn keeps_a_postgres_stream_of_another_table_on_a_delivery() {
        let (mut registry, channel) = registry_with_a_channel();
        let (kept, _changes) = mpsc::unbounded_channel();
        registry.listen_postgres(&channel, todo_inserts().table("users"), kept);
        registry.deliver(ChannelId(1), todo_insert());
        assert_eq!(registry.entries[0].postgres.len(), 1);
    }

    #[test]
    fn requests_presence_while_a_presence_stream_is_open() {
        let (mut registry, channel) = registry_with_a_channel();
        let (subscriber, _changes) = mpsc::unbounded_channel();
        registry.listen_presence(&channel, subscriber);
        assert!(registry.presence_requested(&channel));
    }

    #[test]
    fn requests_no_presence_once_the_presence_stream_is_dropped() {
        let (mut registry, channel) = registry_with_a_channel();
        let (subscriber, changes) = mpsc::unbounded_channel();
        registry.listen_presence(&channel, subscriber);
        drop(changes);
        assert!(!registry.presence_requested(&channel));
    }

    #[test]
    fn forgets_a_dropped_presence_stream_once_another_is_asked() {
        let (mut registry, channel) = registry_with_a_channel();
        let (dropped, _) = mpsc::unbounded_channel();
        registry.listen_presence(&channel, dropped);
        let (kept, _changes) = mpsc::unbounded_channel();
        registry.listen_presence(&channel, kept);
        assert_eq!(registry.entries[0].presence_changes.len(), 1);
    }

    #[test]
    fn forgets_a_dropped_presence_state_stream_once_another_is_asked() {
        let (mut registry, channel) = registry_with_a_channel();
        let (kept, _receiver, _ended) = registry.watch_presence(&channel).unwrap();
        drop(registry.watch_presence(&channel));
        let (asked, _other_receiver, _other_ended) = registry.watch_presence(&channel).unwrap();
        let streams: Vec<_> = registry.entries[0]
            .presence_state_ends
            .iter()
            .map(|(stream, _)| *stream)
            .collect();
        assert_eq!(streams, [kept, asked]);
    }

    #[test]
    fn requests_no_presence_for_a_presence_state_stream_it_ended() {
        let (mut registry, channel) = registry_with_a_channel();
        let (stream, _receiver, _ended) = registry.watch_presence(&channel).unwrap();
        registry.end_presence_stream(ChannelId(1), stream);
        assert!(!registry.presence_requested(&channel));
    }

    #[test]
    fn requests_no_presence_for_a_spent_channel() {
        let (mut registry, channel) = registry_with_a_channel();
        let (subscriber, _changes) = mpsc::unbounded_channel();
        registry.listen_presence(&channel, subscriber);
        registry.finish(ChannelId(1));
        assert!(!registry.presence_requested(&channel));
    }

    #[test]
    fn requests_presence_while_a_presence_state_receiver_is_open() {
        let (mut registry, channel) = registry_with_a_channel();
        let _states = registry.watch_presence(&channel);
        assert!(registry.presence_requested(&channel));
    }

    #[test]
    fn requests_no_presence_once_the_presence_state_receiver_is_dropped() {
        let (mut registry, channel) = registry_with_a_channel();
        drop(registry.watch_presence(&channel));
        assert!(!registry.presence_requested(&channel));
    }

    #[test]
    fn ends_the_presence_changes_stream_it_is_asked_to_end() {
        let (mut registry, channel) = registry_with_a_channel();
        let (ended, mut ended_changes) = mpsc::unbounded_channel();
        let stream = registry.listen_presence(&channel, ended).unwrap();
        let (kept, mut kept_changes) = mpsc::unbounded_channel();
        registry.listen_presence(&channel, kept);
        registry.end_presence_stream(ChannelId(1), stream);
        assert_eq!(
            (ended_changes.try_recv(), kept_changes.try_recv(),),
            (
                Err(mpsc::error::TryRecvError::Disconnected),
                Err(mpsc::error::TryRecvError::Empty),
            )
        );
    }

    #[test]
    fn ends_the_presence_state_stream_it_is_asked_to_end() {
        let (mut registry, channel) = registry_with_a_channel();
        let (stream, _receiver, mut ended) = registry.watch_presence(&channel).unwrap();
        let (_, _other_receiver, mut kept) = registry.watch_presence(&channel).unwrap();
        registry.end_presence_stream(ChannelId(1), stream);
        assert_eq!(
            (ended.try_recv(), kept.try_recv()),
            (
                Err(oneshot::error::TryRecvError::Closed),
                Err(oneshot::error::TryRecvError::Empty),
            )
        );
    }

    #[test]
    fn issues_a_new_id_for_each_presence_stream() {
        let (mut registry, channel) = registry_with_a_channel();
        let (changes, _changes) = mpsc::unbounded_channel();
        let first = registry.listen_presence(&channel, changes).unwrap();
        let (second, _, _) = registry.watch_presence(&channel).unwrap();
        assert_ne!(first, second);
    }

    #[test]
    fn issues_no_presence_stream_for_a_spent_channel() {
        let (mut registry, channel) = registry_with_a_channel();
        registry.finish(ChannelId(1));
        let (changes, _changes) = mpsc::unbounded_channel();
        assert_eq!(
            (
                registry.listen_presence(&channel, changes),
                registry.watch_presence(&channel).is_none(),
            ),
            (None, true)
        );
    }
}
