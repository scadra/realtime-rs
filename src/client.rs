//! The public client: a handle to the shell's task.

use std::{
    fmt,
    pin::Pin,
    sync::{
        Arc, Mutex, PoisonError,
        atomic::{AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use futures_core::Stream;
use tokio::sync::{mpsc, oneshot};

use crate::{
    ErrorKind, HeartbeatEvent, RealtimeChannel, RealtimeChannelStatus, RealtimeClientStatus,
    RealtimeError, Result, WebSocketTransport, endpoint,
    machine::{ChannelId, Options, Outcome, WaiterId},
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
    /// The channels created, in creation order, and the last channel id
    /// issued.
    channels: Mutex<(Vec<RealtimeChannel>, u64)>,
}

impl Inner {
    /// A new waiter id.
    pub(crate) fn next_waiter(&self) -> WaiterId {
        WaiterId(self.last_waiter.fetch_add(1, Ordering::Relaxed) + 1)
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
        let mut guard = WaitGuard {
            inbox: &self.inner.inbox,
            waiter: Some(waiter),
        };
        let outcome = outcome.await;
        guard.waiter = None;
        match outcome {
            Ok(Outcome::Success) => Ok(()),
            Ok(Outcome::Failure(error)) => Err(error),
            Ok(Outcome::Cancelled) | Err(_) => Err(RealtimeError::cancelled()),
        }
    }

    /// The channel of `topic`, such as `"room:lobby"`: the one this client
    /// created for it before, or a new one that has not joined. It does not
    /// subscribe: call [`RealtimeChannel::subscribe`].
    pub fn channel(&self, topic: impl Into<String>) -> RealtimeChannel {
        let topic = topic.into();
        let mut channels = self
            .inner
            .channels
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let (created, last_id) = &mut *channels;
        if let Some(channel) = created.iter().find(|channel| channel.topic() == topic) {
            return channel.clone();
        }
        *last_id += 1;
        let id = ChannelId(*last_id);
        let status = Arc::new(Mutex::new(RealtimeChannelStatus::Unsubscribed));
        let _ = self.inner.inbox.send(Input::ChannelCreated {
            channel: id,
            status: Arc::clone(&status),
        });
        let channel = RealtimeChannel::new(id, topic, status, Arc::downgrade(&self.inner));
        created.push(channel.clone());
        channel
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
}

impl RealtimeClientBuilder {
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
        };
        let shell = Shell::new(inbox.clone(), transport, url, options, Arc::clone(&status));
        shell::spawn(shell.run(inputs));
        Ok(RealtimeClient {
            inner: Arc::new(Inner {
                inbox,
                status,
                last_waiter: AtomicU64::new(0),
                channels: Mutex::new((Vec::new(), 0)),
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
