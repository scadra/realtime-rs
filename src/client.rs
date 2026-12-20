//! The public client: a handle to the shell's task.

use std::{
    fmt,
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
use tokio::sync::{mpsc, oneshot};

use crate::{
    ErrorKind, HeartbeatEvent, RealtimeChannel, RealtimeChannelStatus, RealtimeClientStatus,
    RealtimeError, Result, WebSocketTransport, endpoint,
    machine::{AccessToken, ChannelId, Options, Outcome, WaiterId},
    shell::{self, Input, Shell},
};

/// How long a join waits for its reply, as supabase-swift's default
/// `requestTimeout`.
const JOIN_TIMEOUT: Duration = Duration::from_secs(10);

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
}

impl Inner {
    /// A new waiter id.
    pub(crate) fn next_waiter(&self) -> WaiterId {
        WaiterId(self.last_waiter.fetch_add(1, Ordering::Relaxed) + 1)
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
}

/// A live channel and the subscribers of its status.
struct Registered {
    channel: RealtimeChannel,
    subscribers: Vec<mpsc::UnboundedSender<RealtimeChannelStatus>>,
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
    /// client created for it, or a new one that has not joined. It does not
    /// subscribe: call [`RealtimeChannel::subscribe`].
    pub fn channel(&self, topic: impl Into<String>) -> RealtimeChannel {
        let topic = topic.into();
        let mut registry = self.inner.registry();
        if let Some(entry) = registry
            .entries
            .iter()
            .find(|entry| entry.channel.topic() == topic)
        {
            return entry.channel.clone();
        }
        registry.last_id += 1;
        let id = ChannelId(registry.last_id);
        let channel = RealtimeChannel::new(id, topic, Arc::downgrade(&self.inner));
        registry.entries.push(Registered {
            channel: channel.clone(),
            subscribers: Vec::new(),
        });
        let _ = self.inner.inbox.send(Input::ChannelCreated(id));
        channel
    }

    /// Sets the access token that channels join with, for Realtime
    /// authorization and row level security, and sends it to the channels
    /// that joined, when it changed.
    ///
    /// Until a token is set, channels join with the API key. A token set
    /// while disconnected goes with the next joins. `None` keeps the stored
    /// token.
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
        if let Some(token) = token {
            let _ = self
                .inner
                .inbox
                .send(Input::SetAuth(AccessToken::new(token)));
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
    /// status.
    ///
    /// The channel is removed before the call first waits: its status reads
    /// [`RealtimeChannelStatus::Unsubscribed`], its status streams end, and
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
    /// once the close frame is sent, or after 10 seconds on native targets. A [`RealtimeClient::connect`] in flight
    /// fails with [`ErrorKind::Cancelled`].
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
}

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
        let url = endpoint::websocket_url(&self.url, &self.api_key)?;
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
        let status = Arc::new(Mutex::new(RealtimeClientStatus::Disconnected(None)));
        let (inbox, inputs) = mpsc::unbounded_channel();
        let options = Options {
            heartbeat_interval: self.heartbeat_interval,
            timeout: JOIN_TIMEOUT,
            version: CLIENT_INFO.to_owned(),
            disconnect_on_empty_channels_after: self.disconnect_on_empty_channels_after,
        };
        let channels = Arc::new(Mutex::new(Registry::default()));
        let shell = Shell::new(
            inbox.clone(),
            transport,
            url,
            options,
            Arc::clone(&status),
            Arc::clone(&channels),
        );
        shell::spawn(shell.run(inputs));
        Ok(RealtimeClient {
            inner: Arc::new(Inner {
                inbox,
                status,
                last_waiter: AtomicU64::new(0),
                channels,
            }),
        })
    }
}

impl fmt::Debug for RealtimeClientBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RealtimeClientBuilder")
            .field("url", &self.url)
            .field("custom_transport", &self.transport.is_some())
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
}
