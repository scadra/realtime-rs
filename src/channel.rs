//! The public channel: a topic of a client, as supabase-swift's
//! `RealtimeChannel`.

use std::{
    fmt,
    marker::PhantomData,
    pin::{Pin, pin},
    sync::{Arc, Mutex, PoisonError, Weak},
    task::{Context, Poll},
};

use futures_core::Stream;
use futures_util::{
    StreamExt,
    future::{self, Either},
    stream,
};
use serde::{Serialize, de::DeserializeOwned};
use serde_json::{Map, Value};
use tokio::sync::{mpsc, oneshot};

use crate::{
    BroadcastEvent, BroadcastMessage, BroadcastOptions, PostgresChange, PostgresChangesOptions,
    PresenceChange, PresenceState, RealtimeChannelConfiguration, RealtimeChannelEvent,
    RealtimeChannelStatus, RealtimeError, Result, TypedBroadcastMessage,
    broadcast::checked_event,
    client::{Inner, JOIN_TIMEOUT, Registry, wait},
    machine::{ChannelId, Outcome, WaiterId},
    protocol::FramePayload,
    shell::{self, Input},
};

/// A topic of a [`RealtimeClient`](crate::RealtimeClient), from
/// [`RealtimeClient::channel`](crate::RealtimeClient::channel).
///
/// A clone is a handle to the same channel. The channel holds its client
/// weakly: once every handle of the client is gone, its calls fail.
///
/// # Example
///
/// ```
/// # async fn run() -> supabase_realtime::Result<()> {
/// use supabase_realtime::RealtimeClient;
///
/// let client = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key")?;
/// let channel = client.channel("room:lobby");
/// channel.subscribe().await?;
/// assert!(channel.status().is_subscribed());
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct RealtimeChannel {
    inner: Arc<ChannelInner>,
}

/// What every handle of a channel shares.
struct ChannelInner {
    id: ChannelId,
    /// The topic, without the `realtime:` prefix.
    topic: String,
    /// The options the channel joins with.
    configuration: RealtimeChannelConfiguration,
    /// The last status the shell published for the channel, or
    /// [`RealtimeChannelStatus::Unsubscribed`] once it is spent.
    status: Mutex<RealtimeChannelStatus>,
    client: Weak<Inner>,
}

impl RealtimeChannel {
    /// An unsubscribed channel of `topic`, with the id `id`.
    pub(crate) fn new(
        id: ChannelId,
        topic: String,
        configuration: RealtimeChannelConfiguration,
        client: Weak<Inner>,
    ) -> Self {
        RealtimeChannel {
            inner: Arc::new(ChannelInner {
                id,
                topic,
                configuration,
                status: Mutex::new(RealtimeChannelStatus::Unsubscribed),
                client,
            }),
        }
    }

    /// The id the shell and the machine know the channel by.
    pub(crate) fn id(&self) -> ChannelId {
        self.inner.id
    }

    /// Whether `other` is a handle to this channel.
    pub(crate) fn is(&self, other: &RealtimeChannel) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }

    /// Sets the status that every handle reads.
    pub(crate) fn set_status(&self, status: RealtimeChannelStatus) {
        *self
            .inner
            .status
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = status;
    }

    /// The topic, such as `"room:lobby"`.
    pub fn topic(&self) -> &str {
        &self.inner.topic
    }

    /// The options the channel joins with.
    pub(crate) fn configuration(&self) -> &RealtimeChannelConfiguration {
        &self.inner.configuration
    }

    /// The last status of the channel. A channel that
    /// [`RealtimeClient::remove_channel`](crate::RealtimeClient::remove_channel)
    /// or the server removed reads [`RealtimeChannelStatus::Unsubscribed`].
    pub fn status(&self) -> RealtimeChannelStatus {
        self.inner
            .status
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// The clients present on the channel, as of the last presence sync, as
    /// supabase-swift's `presenceState`.
    ///
    /// The server sends presence to a channel that asks for it, with
    /// [`RealtimeChannelConfiguration::presence_enabled`] or a presence
    /// stream open at [`RealtimeChannel::subscribe`]. The state is empty
    /// until the first sync after `subscribe`, and again after
    /// [`RealtimeChannel::unsubscribe`]. After a rejoin it keeps the last
    /// known clients until the server sends the new state. A channel that
    /// [`RealtimeClient::remove_channel`](crate::RealtimeClient::remove_channel)
    /// or the server removed, or one whose client is gone, reads an empty
    /// state.
    pub fn presence_state(&self) -> PresenceState {
        self.inner
            .client
            .upgrade()
            .map(|client| client.registry().presence_state(self))
            .unwrap_or_default()
    }

    /// The presence changes of the channel from now: the entries each sync
    /// adds and removes, as supabase-swift's `presenceChanges`. The first
    /// sync after a subscribe reports every present client as a join, and
    /// an unsubscribe reports every entry as a leave, so the changes add up
    /// to [`RealtimeChannel::presence_state`]. A client that tracks a new
    /// payload shows up as one change: the join of the new entry, with its
    /// [`PresenceEntry::previous_ref`](crate::PresenceEntry::previous_ref)
    /// set, and the leave of the old one. The stream keeps every change
    /// until it is read. It ends once the channel is removed or the client
    /// is gone, and at once on a removed channel.
    ///
    /// A presence stream open at [`RealtimeChannel::subscribe`] turns
    /// presence on for the joins of that subscription, and its rejoins. A
    /// stream opened once the subscription started, on a channel whose joins
    /// do not ask for presence, ends a moment later with a warning in the
    /// log. To open the stream later, turn presence on with
    /// [`RealtimeChannelConfiguration::presence_enabled`]. On a
    /// [private](RealtimeChannelConfiguration::private) channel, the server
    /// sends presence only to a caller that its `realtime.messages` policies
    /// let read presence.
    ///
    /// # Example
    ///
    /// ```
    /// # async fn run() -> supabase_realtime::Result<()> {
    /// use supabase_realtime::RealtimeClient;
    ///
    /// let client = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key")?;
    /// let channel = client.channel("room:lobby");
    /// let mut changes = channel.presence_changes();
    /// channel.subscribe().await?;
    /// while let Some(change) = changes.next().await {
    ///     for key in change.joins().keys() {
    ///         println!("{key} joined");
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn presence_changes(&self) -> PresenceChanges {
        let (subscriber, changes) = mpsc::unbounded_channel();
        if let Some(client) = self.inner.client.upgrade() {
            let mut registry = client.registry();
            if let Some(stream) = registry.listen_presence(self, subscriber) {
                // Sent under the lock, so the shell sees the stream before
                // a subscribe that comes after it.
                let _ = client.inbox.send(Input::PresenceStreamOpened {
                    channel: self.inner.id,
                    stream,
                });
            }
        }
        PresenceChanges { changes }
    }

    /// The presence state of the channel: the current one at once, then the
    /// state each sync leaves, as supabase-swift's `presenceStates`. A
    /// consumer that reads slower than the syncs come gets the latest state
    /// and skips the ones in between. The stream ends once the channel is
    /// removed or the client is gone, and at once on a removed channel.
    ///
    /// As [`RealtimeChannel::presence_changes`], a stream open at
    /// [`RealtimeChannel::subscribe`] turns presence on for the joins of
    /// that subscription, and one opened later on a channel without
    /// presence ends, after the current state.
    ///
    /// # Example
    ///
    /// ```
    /// # async fn run() -> supabase_realtime::Result<()> {
    /// use supabase_realtime::RealtimeClient;
    ///
    /// let client = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key")?;
    /// let channel = client.channel("room:lobby");
    /// let mut states = channel.presence_states();
    /// channel.subscribe().await?;
    /// while let Some(state) = states.next().await {
    ///     println!("{} present", state.entries().len());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn presence_states(&self) -> PresenceStates {
        let watched = self.inner.client.upgrade().and_then(|client| {
            let mut registry = client.registry();
            let (stream, receiver, ended) = registry.watch_presence(self)?;
            // Sent under the lock, so the shell sees the stream before a
            // subscribe that comes after it.
            let _ = client.inbox.send(Input::PresenceStreamOpened {
                channel: self.inner.id,
                stream,
            });
            Some((receiver, ended))
        });
        let states = stream::unfold((watched, true), |(watched, is_first)| async move {
            let (mut receiver, mut ended) = watched?;
            if !is_first {
                let changed = pin!(receiver.changed());
                // The registry ends the stream by dropping the other side of
                // `ended`.
                let Either::Left((Ok(()), _)) = future::select(changed, &mut ended).await else {
                    return None;
                };
            }
            let state = receiver.borrow_and_update().clone();
            Some((state, (Some((receiver, ended)), false)))
        });
        PresenceStates {
            states: Box::pin(states.fuse()),
        }
    }

    /// Every status of the channel from now: the current one first, then
    /// each change, in order. The stream ends once the channel is removed or
    /// the client is gone, and at once on a removed channel.
    pub fn status_changes(&self) -> ChannelStatusChanges {
        let (subscriber, changes) = mpsc::unbounded_channel();
        if let Some(client) = self.inner.client.upgrade() {
            client.registry().subscribe(self, subscriber);
        }
        ChannelStatusChanges { changes }
    }

    /// The broadcasts of `event` on the channel from now, or of every event
    /// for `"*"`. Event names match exactly, case included. The stream keeps
    /// every message until it is read. It ends once the channel is removed
    /// or the client is gone, and at once on a removed channel.
    ///
    /// # Example
    ///
    /// ```
    /// # async fn run() -> supabase_realtime::Result<()> {
    /// use supabase_realtime::{BroadcastPayload, RealtimeClient};
    ///
    /// let client = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key")?;
    /// let channel = client.channel("room:lobby");
    /// let mut cursors = channel.broadcasts("cursor");
    /// channel.subscribe().await?;
    /// while let Some(message) = cursors.next().await {
    ///     if let BroadcastPayload::Json(cursor) = message.payload() {
    ///         println!("{cursor}");
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn broadcasts(&self, event: impl Into<String>) -> Broadcasts {
        let (subscriber, messages) = mpsc::unbounded_channel();
        if let Some(client) = self.inner.client.upgrade() {
            client.registry().listen(self, event.into(), subscriber);
        }
        Broadcasts { messages }
    }

    /// The changes of Postgres rows that `options` asks for. The join asks
    /// the server for them: a stream opened on a subscribed channel makes it
    /// leave and join again with every stream, and it is
    /// [`RealtimeChannelStatus::Subscribing`] until the server confirms the
    /// new join. A stream opened during a join waits for its confirmation,
    /// then rejoins the same way. The stream keeps every change
    /// until it is read. It ends once the channel is removed or the client
    /// is gone, and at once on a removed channel.
    ///
    /// The server sends the changes of a table in the `supabase_realtime`
    /// publication, and only the rows the token may read under row level
    /// security.
    ///
    /// The server sets up the changes after the join, so a change made right
    /// after [`RealtimeChannel::subscribe`] returns can be missed:
    /// [`RealtimeChannel::events`] reports
    /// [`RealtimeChannelEvent::PostgresChangesReady`] once they are live, or
    /// [`RealtimeChannelEvent::PostgresChangesFailed`] when the server could
    /// not set them up, and
    /// [`RealtimeChannelConfiguration::waits_for_postgres_changes`] makes
    /// `subscribe` wait for them.
    ///
    /// Under row level security the server checks an insert or an update by
    /// reading the row again by its primary key when it reads the change, so
    /// a row deleted by then hides its insert and its update. A delete is not
    /// checked against row level security, and its old record holds only the
    /// primary key.
    ///
    /// # Example
    ///
    /// ```
    /// # async fn run() -> supabase_realtime::Result<()> {
    /// use supabase_realtime::{PostgresChangeEvent, PostgresChangesOptions, RealtimeClient};
    ///
    /// let client = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key")?;
    /// let channel = client.channel("todos");
    /// let mut inserts = channel.postgres_changes(
    ///     PostgresChangesOptions::new()
    ///         .event(PostgresChangeEvent::Insert)
    ///         .table("todos"),
    /// );
    /// channel.subscribe().await?;
    /// while let Some(change) = inserts.next().await {
    ///     if let Some(row) = change.record() {
    ///         println!("{:?}", row.get("title"));
    ///     }
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn postgres_changes(&self, options: PostgresChangesOptions) -> PostgresChanges {
        let (subscriber, changes) = mpsc::unbounded_channel();
        if let Some(client) = self.inner.client.upgrade() {
            let mut registry = client.registry();
            if registry.listen_postgres(self, options, subscriber) {
                // Sent under the lock, so the shell gets the streams of
                // each call in the order they were opened.
                let _ = client.inbox.send(Input::BindingsChanged {
                    channel: self.inner.id,
                    bindings: registry.bindings(self),
                });
            }
        }
        PostgresChanges { changes }
    }

    /// The events the server reports about the channel from now, such as
    /// [`RealtimeChannelEvent::PostgresChangesReady`] once its Postgres
    /// changes are set up. The stream keeps every event until it is read.
    /// It ends once the channel is removed or the client is gone, and at
    /// once on a removed channel. Open it before
    /// [`RealtimeChannel::subscribe`], so it sees the events of that join.
    ///
    /// # Example
    ///
    /// ```
    /// # async fn run() -> supabase_realtime::Result<()> {
    /// use supabase_realtime::{PostgresChangesOptions, RealtimeChannelEvent, RealtimeClient};
    ///
    /// let client = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key")?;
    /// let channel = client.channel("todos");
    /// let mut todos = channel.postgres_changes(PostgresChangesOptions::new().table("todos"));
    /// let mut events = channel.events();
    /// channel.subscribe().await?;
    /// while let Some(event) = events.next().await {
    ///     match event {
    ///         RealtimeChannelEvent::PostgresChangesReady => break,
    ///         RealtimeChannelEvent::PostgresChangesFailed(reason) => {
    ///             eprintln!("no changes: {reason}");
    ///             return Ok(());
    ///         }
    ///         _ => {}
    ///     }
    /// }
    /// while let Some(change) = todos.next().await {
    ///     println!("{:?}", change.kind());
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn events(&self) -> ChannelEvents {
        let (subscriber, events) = mpsc::unbounded_channel();
        if let Some(client) = self.inner.client.upgrade() {
            client.registry().listen_events(self, subscriber);
        }
        ChannelEvents { events }
    }

    /// Sends `payload` to the channel's subscribers as the broadcast
    /// `event`, in a binary frame, and returns once the frame is queued for
    /// the socket, unless the channel
    /// [acknowledges broadcasts](crate::RealtimeChannelConfiguration::acknowledges_broadcasts):
    /// then it waits for the server's reply, and fails with
    /// [`ErrorKind::PayloadTooLarge`](crate::ErrorKind::PayloadTooLarge) when
    /// the payload is over the project's size limit, with
    /// [`ErrorKind::Server`](crate::ErrorKind::Server) when the server
    /// refuses the message for another reason, or with
    /// [`ErrorKind::Timeout`](crate::ErrorKind::Timeout) when no reply comes
    /// within 10 seconds. The wait also ends when the channel goes away or
    /// loses its join:
    /// with [`ErrorKind::ChannelRemoved`](crate::ErrorKind::ChannelRemoved)
    /// once it is removed,
    /// with [`ErrorKind::NotSubscribed`](crate::ErrorKind::NotSubscribed)
    /// once it is unsubscribed without the server closing it, with
    /// [`ErrorKind::ChannelError`](crate::ErrorKind::ChannelError) when the
    /// server reports an error on it, with
    /// [`ErrorKind::ChannelClosedByServer`](crate::ErrorKind::ChannelClosedByServer)
    /// when the server closes it, with
    /// [`ErrorKind::ChannelClosed`](crate::ErrorKind::ChannelClosed) when
    /// the server shuts it down, and with
    /// [`ErrorKind::NotConnected`](crate::ErrorKind::NotConnected) when the
    /// socket goes away or the client disconnects. Dropping the call stops
    /// the wait, not the frame.
    ///
    /// The channel must be subscribed. Fails with
    /// [`ErrorKind::NotSubscribed`](crate::ErrorKind::NotSubscribed)
    /// otherwise, and nothing is kept to send later; with
    /// [`ErrorKind::InvalidRequest`](crate::ErrorKind::InvalidRequest) when
    /// `payload` does not serialize as a JSON object, or when `event`, or
    /// the topic with its `realtime:` prefix, is over 255 UTF-8 bytes, which
    /// a binary frame cannot hold; and with
    /// [`ErrorKind::ChannelRemoved`](crate::ErrorKind::ChannelRemoved) on a
    /// removed channel; and with
    /// [`ErrorKind::NotConnected`](crate::ErrorKind::NotConnected) once the
    /// client is gone. A lost connection drops the frames still queued.
    ///
    /// # Example
    ///
    /// ```
    /// # async fn run() -> supabase_realtime::Result<()> {
    /// use serde_json::json;
    /// use supabase_realtime::RealtimeClient;
    ///
    /// let client = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key")?;
    /// let channel = client.channel("room:lobby");
    /// channel.subscribe().await?;
    /// channel.broadcast("cursor", &json!({"x": 1, "y": 2})).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn broadcast<T>(&self, event: impl Into<String>, payload: &T) -> Result<()>
    where
        T: Serialize + ?Sized,
    {
        self.broadcast_with(event, payload, BroadcastOptions::new())
            .await
    }

    /// Sends `payload` as the broadcast `event`, as
    /// [`RealtimeChannel::broadcast`], with `options`: with
    /// [`BroadcastOptions::persist`], the server also stores the message.
    ///
    /// Returns and fails as [`RealtimeChannel::broadcast`], and also with
    /// [`ErrorKind::InvalidRequest`](crate::ErrorKind::InvalidRequest),
    /// before anything is sent, when `options` ask to store the message on
    /// a channel that is not
    /// [private](crate::RealtimeChannelConfiguration::private).
    ///
    /// On a channel that
    /// [acknowledges broadcasts](crate::RealtimeChannelConfiguration::acknowledges_broadcasts),
    /// a message the server delivered but did not store fails with
    /// [`ErrorKind::Server`](crate::ErrorKind::Server) and the
    /// [code](crate::RealtimeError::code) `persistence_unauthorized`, when
    /// the sender has no `persistence` policy, or `persistence_failed`; and a
    /// ttl the server refused, which it neither delivered nor stored, fails
    /// with `persistence_invalid_ttl`. These codes need a Realtime server
    /// 2.151.4 or later.
    pub async fn broadcast_with<T>(
        &self,
        event: impl Into<String>,
        payload: &T,
        options: BroadcastOptions,
    ) -> Result<()>
    where
        T: Serialize + ?Sized,
    {
        let object = json_object(payload)?;
        self.send_broadcast(event.into(), FramePayload::Json(object), &options)
            .await
    }

    /// Sends `data` to the channel's subscribers as the broadcast `event`,
    /// as raw bytes, which they read as
    /// [`BroadcastPayload::Binary`](crate::BroadcastPayload::Binary).
    ///
    /// Returns and fails as [`RealtimeChannel::broadcast`], except that
    /// `data` is never refused: here
    /// [`ErrorKind::InvalidRequest`](crate::ErrorKind::InvalidRequest) means
    /// only that `event`, or the topic with its `realtime:` prefix, is over
    /// 255 UTF-8 bytes.
    ///
    /// # Example
    ///
    /// ```
    /// # async fn run() -> supabase_realtime::Result<()> {
    /// use supabase_realtime::RealtimeClient;
    ///
    /// let client = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key")?;
    /// let channel = client.channel("room:lobby");
    /// channel.subscribe().await?;
    /// channel.broadcast_bytes("frame", vec![0xDE, 0xAD]).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn broadcast_bytes(
        &self,
        event: impl Into<String>,
        data: impl Into<Vec<u8>>,
    ) -> Result<()> {
        self.broadcast_bytes_with(event, data, BroadcastOptions::new())
            .await
    }

    /// Sends `data` as the broadcast `event`, as
    /// [`RealtimeChannel::broadcast_bytes`], with `options`: with
    /// [`BroadcastOptions::persist`], the server also stores the message.
    ///
    /// Returns and fails as [`RealtimeChannel::broadcast_with`], except that
    /// `data` is never refused.
    pub async fn broadcast_bytes_with(
        &self,
        event: impl Into<String>,
        data: impl Into<Vec<u8>>,
        options: BroadcastOptions,
    ) -> Result<()> {
        self.send_broadcast(event.into(), FramePayload::Binary(data.into()), &options)
            .await
    }

    /// Sends `message` as the broadcast of its type's
    /// [`BroadcastEvent::EVENT`](crate::BroadcastEvent::EVENT).
    ///
    /// Returns and fails as [`RealtimeChannel::broadcast`]. An event of
    /// `"*"` logs a warning, and is sent as it is.
    pub async fn broadcast_event<T>(&self, message: &T) -> Result<()>
    where
        T: BroadcastEvent + Serialize,
    {
        self.broadcast(checked_event::<T>(), message).await
    }

    /// Sends the broadcast `event` with `payload` and `options`, and waits
    /// until the frame is queued, or acknowledged on a channel that asks for
    /// it, or the call fails. Options that store the message on a channel
    /// that is not private fail at once, as supabase-swift's
    /// `checkCanPersist`, after the payload is encoded.
    async fn send_broadcast(
        &self,
        event: String,
        payload: FramePayload,
        options: &BroadcastOptions,
    ) -> Result<()> {
        if options.persists() && !self.inner.configuration.private {
            return Err(RealtimeError::persist_on_a_public_channel());
        }
        let metadata = options.frame_metadata();
        let outcome = self
            .wait_for(|_, waiter, reply| Input::Broadcast {
                channel: self.inner.id,
                event,
                payload,
                metadata,
                waiter,
                reply,
            })
            .await;
        match outcome {
            Some(Outcome::Success) => Ok(()),
            Some(Outcome::Failure(error)) => Err(error),
            Some(Outcome::Cancelled) => Err(RealtimeError::cancelled()),
            None => Err(RealtimeError::client_released()),
        }
    }

    /// Shares `payload` with the other clients of the channel, under the
    /// client's
    /// [presence key](crate::RealtimeChannelConfiguration::presence_key), as
    /// supabase-swift's `track`. Calling it again replaces the payload.
    ///
    /// Returns once the server replies, whether or not the channel
    /// [acknowledges broadcasts](crate::RealtimeChannelConfiguration::acknowledges_broadcasts).
    /// Fails with [`ErrorKind::Timeout`](crate::ErrorKind::Timeout) when no
    /// reply comes within 10 seconds, with
    /// [`ErrorKind::Server`](crate::ErrorKind::Server) when the server
    /// refuses the call, and, when the channel goes away or loses its join
    /// during the wait, as an acknowledged [`RealtimeChannel::broadcast`].
    /// Dropping the call stops the wait, not the frame.
    ///
    /// The channel must be subscribed. Fails with
    /// [`ErrorKind::NotSubscribed`](crate::ErrorKind::NotSubscribed)
    /// otherwise, and nothing is kept to send later; with
    /// [`ErrorKind::InvalidRequest`](crate::ErrorKind::InvalidRequest) when
    /// `payload` does not serialize as a JSON object, and nothing is sent;
    /// with [`ErrorKind::ChannelRemoved`](crate::ErrorKind::ChannelRemoved)
    /// on a removed channel; and with
    /// [`ErrorKind::NotConnected`](crate::ErrorKind::NotConnected) once the
    /// client is gone.
    ///
    /// # Example
    ///
    /// ```
    /// # async fn run() -> supabase_realtime::Result<()> {
    /// use serde_json::json;
    /// use supabase_realtime::RealtimeClient;
    ///
    /// let client = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key")?;
    /// let channel = client.channel("room:lobby");
    /// channel.subscribe().await?;
    /// channel.track(&json!({"status": "online"})).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn track<T>(&self, payload: &T) -> Result<()>
    where
        T: Serialize + ?Sized,
    {
        let object = json_object(payload)?;
        let mut push = Map::new();
        push.insert("type".to_owned(), Value::from("presence"));
        push.insert("event".to_owned(), Value::from("track"));
        push.insert("payload".to_owned(), Value::Object(object));
        self.push_presence(push).await
    }

    /// Removes the client's presence payload from the channel, as
    /// supabase-swift's `untrack`.
    ///
    /// Returns and fails as [`RealtimeChannel::track`], except with
    /// [`ErrorKind::InvalidRequest`](crate::ErrorKind::InvalidRequest), since
    /// there is no payload.
    ///
    /// # Example
    ///
    /// ```
    /// # async fn run() -> supabase_realtime::Result<()> {
    /// use serde_json::json;
    /// use supabase_realtime::RealtimeClient;
    ///
    /// let client = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key")?;
    /// let channel = client.channel("room:lobby");
    /// channel.subscribe().await?;
    /// channel.track(&json!({"status": "online"})).await?;
    /// channel.untrack().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn untrack(&self) -> Result<()> {
        let mut push = Map::new();
        push.insert("type".to_owned(), Value::from("presence"));
        push.insert("event".to_owned(), Value::from("untrack"));
        self.push_presence(push).await
    }

    /// Sends `payload` as a `presence` message, and waits for the server's
    /// reply, as supabase-swift's `pushPresence`.
    async fn push_presence(&self, payload: Map<String, Value>) -> Result<()> {
        let outcome = self
            .wait_for(|_, waiter, reply| Input::Push {
                channel: self.inner.id,
                event: "presence".to_owned(),
                payload,
                waiter,
                reply,
            })
            .await;
        match outcome {
            Some(Outcome::Success) => Ok(()),
            Some(Outcome::Failure(error)) => Err(error),
            Some(Outcome::Cancelled) => Err(RealtimeError::cancelled()),
            None => Err(RealtimeError::client_released()),
        }
    }

    /// Sends a broadcast of `event` with `payload` over HTTP, as
    /// supabase-swift's `httpSend`: a `POST` to the REST endpoint of the
    /// topic, which needs no socket and no subscription. It needs a Realtime
    /// server 2.97.0 or later, which has this endpoint. The request of a
    /// [private](crate::RealtimeChannelConfiguration::private) channel asks
    /// for `private=true`, so the server checks it against the policies of
    /// the topic.
    ///
    /// The request carries the client's `apikey` and `X-Client-Info`, and
    /// `Authorization: Bearer <token>` when there is a token. With an
    /// [access token callback](crate::RealtimeClientBuilder::access_token),
    /// each call asks it for the token; otherwise the token is the one
    /// [`RealtimeClient::set_auth`](crate::RealtimeClient::set_auth) stored.
    /// Without a token the server reads only `apikey`. It returns once the
    /// server accepts the broadcast with a `202`. The request is sent once,
    /// never retried, since a replay can deliver the broadcast twice.
    ///
    /// On native targets a redirect to another origin is not followed, so no
    /// other host receives the key or the payload. On wasm32 the request goes
    /// through the `fetch` of the JavaScript host, which follows redirects
    /// itself, and the returned future is not `Send`.
    ///
    /// Fails with [`ErrorKind::InvalidRequest`](crate::ErrorKind::InvalidRequest)
    /// when `payload` does not encode as JSON, and nothing is sent;
    /// with [`ErrorKind::Server`](crate::ErrorKind::Server) and the server's
    /// message when the server refuses it; with
    /// [`ErrorKind::Transport`](crate::ErrorKind::Transport) when the request
    /// does not reach the server; with
    /// [`ErrorKind::AccessToken`](crate::ErrorKind::AccessToken) when the
    /// access token callback fails, and nothing is sent; with
    /// [`ErrorKind::ChannelRemoved`](crate::ErrorKind::ChannelRemoved) on a
    /// removed channel, and nothing is sent; with
    /// [`ErrorKind::Timeout`](crate::ErrorKind::Timeout) when the token and
    /// the response take more than 10 seconds together; and with
    /// [`ErrorKind::NotConnected`](crate::ErrorKind::NotConnected) once the
    /// client is released.
    ///
    /// # Example
    ///
    /// ```
    /// # async fn run() -> supabase_realtime::Result<()> {
    /// use serde_json::json;
    /// use supabase_realtime::RealtimeClient;
    ///
    /// let client = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key")?;
    /// let channel = client.channel("room:lobby");
    /// channel.http_send("cursor", &json!({ "x": 10 })).await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn http_send<E, T>(&self, event: E, payload: &T) -> Result<()>
    where
        E: AsRef<str>,
        T: Serialize + ?Sized,
    {
        self.http_send_with(event, payload, BroadcastOptions::new())
            .await
    }

    /// Sends a broadcast of `event` with `payload` over HTTP, as
    /// [`RealtimeChannel::http_send`], with `options`: with
    /// [`BroadcastOptions::persist`], the request asks the server to store
    /// the message, in the query as `persist=true` or `persist[ttl]=3600`,
    /// never in the body.
    ///
    /// Fails as [`RealtimeChannel::http_send`], and also with
    /// [`ErrorKind::InvalidRequest`](crate::ErrorKind::InvalidRequest),
    /// before anything is sent, when `options` ask to store the message on
    /// a channel that is not
    /// [private](crate::RealtimeChannelConfiguration::private). A ttl the
    /// server does not allow fails with
    /// [`ErrorKind::Server`](crate::ErrorKind::Server), the server's message
    /// and no code.
    pub async fn http_send_with<E, T>(
        &self,
        event: E,
        payload: &T,
        options: BroadcastOptions,
    ) -> Result<()>
    where
        E: AsRef<str>,
        T: Serialize + ?Sized,
    {
        let body = serde_json::to_vec(payload)
            .map_err(|error| RealtimeError::payload_not_json().with_source(error))?;
        self.http_post(event.as_ref(), body, "application/json", &options)
            .await
    }

    /// Sends a broadcast of `event` with the raw bytes `data` over HTTP, as
    /// supabase-swift's `httpSend(event:data:)`: the body is `data` as it is,
    /// with the content type `application/octet-stream`. The server version,
    /// the headers, the single send, the platform facts and the errors are
    /// those of [`RealtimeChannel::http_send`], except that bytes never fail
    /// to encode.
    pub async fn http_send_bytes<E, D>(&self, event: E, data: D) -> Result<()>
    where
        E: AsRef<str>,
        D: Into<Vec<u8>>,
    {
        self.http_send_bytes_with(event, data, BroadcastOptions::new())
            .await
    }

    /// Sends a broadcast of `event` with the raw bytes `data` over HTTP, as
    /// [`RealtimeChannel::http_send_bytes`], with `options`, which work and
    /// fail as those of [`RealtimeChannel::http_send_with`].
    pub async fn http_send_bytes_with<E, D>(
        &self,
        event: E,
        data: D,
        options: BroadcastOptions,
    ) -> Result<()>
    where
        E: AsRef<str>,
        D: Into<Vec<u8>>,
    {
        self.http_post(
            event.as_ref(),
            data.into(),
            "application/octet-stream",
            &options,
        )
        .await
    }

    /// Posts `body` as a broadcast of `event` on the REST endpoint of the
    /// topic, with the content type `content_type` and `options`. Options
    /// that store the message on a channel that is not private fail first,
    /// as supabase-swift's `httpSend`.
    async fn http_post(
        &self,
        event: &str,
        body: Vec<u8>,
        content_type: &'static str,
        options: &BroadcastOptions,
    ) -> Result<()> {
        let private = self.inner.configuration.private;
        if options.persists() && !private {
            return Err(RealtimeError::persist_on_a_public_channel());
        }
        // The query asks for a private channel first, then for storing, as
        // supabase-swift's `broadcastURL`.
        let query: Vec<_> = private
            .then(|| ("private", "true".to_owned()))
            .into_iter()
            .chain(options.query_pair())
            .collect();
        let client = self
            .inner
            .client
            .upgrade()
            .ok_or_else(RealtimeError::client_released)?;
        if !client.registry().contains(self) {
            return Err(RealtimeError::channel_removed());
        }
        // The token fetch is inside the timeout, so a callback that hangs
        // fails the call as a timeout.
        let request = async {
            let token = client.http_access_token().await?;
            client
                .http
                .send(
                    self.topic(),
                    event,
                    &query,
                    body,
                    content_type,
                    token.as_ref(),
                )
                .await
        };
        let timeout = shell::sleep(JOIN_TIMEOUT);
        match future::select(pin!(request), pin!(timeout)).await {
            Either::Left((sent, _)) => sent,
            Either::Right(((), _)) => Err(RealtimeError::http_send_timeout()),
        }
    }

    /// The broadcasts of the event of `T` on the channel from now, as
    /// [`RealtimeChannel::broadcasts`] of
    /// [`BroadcastEvent::EVENT`](crate::BroadcastEvent::EVENT). Each message
    /// decodes as `T` with [`TypedBroadcastMessage::payload`]. An event of
    /// `"*"` logs a warning, and streams every broadcast.
    ///
    /// # Example
    ///
    /// ```
    /// # async fn run() -> supabase_realtime::Result<()> {
    /// use serde::Deserialize;
    /// use supabase_realtime::{BroadcastEvent, RealtimeClient};
    ///
    /// #[derive(Deserialize)]
    /// struct Cursor {
    ///     x: f64,
    /// }
    ///
    /// impl BroadcastEvent for Cursor {
    ///     const EVENT: &'static str = "cursor";
    /// }
    ///
    /// let client = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key")?;
    /// let channel = client.channel("room:lobby");
    /// let mut cursors = channel.broadcasts_of::<Cursor>();
    /// channel.subscribe().await?;
    /// while let Some(message) = cursors.next().await {
    ///     println!("{}", message.payload()?.x);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn broadcasts_of<T>(&self) -> TypedBroadcasts<T>
    where
        T: BroadcastEvent + DeserializeOwned,
    {
        TypedBroadcasts {
            messages: self.broadcasts(checked_event::<T>()),
            event: PhantomData,
        }
    }

    /// Joins the topic, and returns once the server confirms the join: its
    /// reply, or its report that the Postgres changes are ready, whichever
    /// comes first.
    ///
    /// The client connects first when it is not connected. A call while the
    /// channel joins waits for that join, and a call on a subscribed channel
    /// returns at once. A join the server does not confirm within 10
    /// seconds, or that it refuses with an error that may pass, is tried
    /// again after 1, 2, 5, then 10 seconds, or after 30 seconds for a rate
    /// limit, as [`RealtimeChannelStatus::Resubscribing`] reports; this call
    /// waits for the join that succeeds. Once subscribed, the channel joins
    /// again on its own after the socket reconnects.
    ///
    /// With
    /// [`RealtimeChannelConfiguration::waits_for_postgres_changes`] and a
    /// stream of Postgres changes, it returns only once the server has set
    /// them up, and fails when the server cannot set them up in time. The
    /// join timeout then grows by
    /// [`RealtimeChannelConfiguration::postgres_changes_timeout`].
    ///
    /// Fails with the server's reason when it refuses the join for good,
    /// such as [`ErrorKind::Unauthorized`](crate::ErrorKind::Unauthorized)
    /// for a refused token; with the connection's error when the client
    /// cannot connect; with
    /// [`ErrorKind::ChannelClosedByServer`](crate::ErrorKind::ChannelClosedByServer)
    /// when the server closes the channel during the join, or with
    /// [`ErrorKind::ChannelClosed`](crate::ErrorKind::ChannelClosed) and its
    /// reason when it shuts the channel down then; and with
    /// [`ErrorKind::NotConnected`](crate::ErrorKind::NotConnected) when
    /// [`RealtimeClient::disconnect`](crate::RealtimeClient::disconnect)
    /// interrupts it or the client is gone; with
    /// [`ErrorKind::Cancelled`](crate::ErrorKind::Cancelled) when
    /// [`RealtimeChannel::unsubscribe`] stops it; and with
    /// [`ErrorKind::ChannelRemoved`](crate::ErrorKind::ChannelRemoved) when
    /// [`RealtimeClient::remove_channel`](crate::RealtimeClient::remove_channel)
    /// or the server removed the channel.
    ///
    /// Dropping the future of the last call of a join that is in flight
    /// stops the join, as [`RealtimeChannel::unsubscribe`] does. A rejoin
    /// the client started on its own goes on.
    pub async fn subscribe(&self) -> Result<()> {
        let outcome = self
            .wait_for(|registry, waiter, reply| Input::Subscribe {
                channel: self.inner.id,
                topic: self.inner.topic.clone(),
                configuration: self.inner.configuration.clone(),
                bindings: registry.bindings(self),
                presence: registry.presence_requested(self),
                waiter,
                reply,
            })
            .await;
        match outcome {
            Some(Outcome::Success) => Ok(()),
            Some(Outcome::Failure(error)) => Err(error),
            Some(Outcome::Cancelled) => Err(RealtimeError::unsubscribed_while_subscribing()),
            None => Err(RealtimeError::client_released()),
        }
    }

    /// Leaves the topic, and returns once the channel is
    /// [`RealtimeChannelStatus::Unsubscribed`]. Stops a subscribe in flight,
    /// whose callers fail with
    /// [`ErrorKind::Cancelled`](crate::ErrorKind::Cancelled).
    ///
    /// A subscribed channel sends `phx_leave` and waits for the server to
    /// close the channel, for at most 10 seconds. Any other channel leaves
    /// at once. The channel stays usable: [`RealtimeChannel::subscribe`]
    /// joins again. Dropping the future stops the wait, not the leave. On a
    /// removed channel, or once the client is gone, the call returns at
    /// once.
    pub async fn unsubscribe(&self) {
        self.wait_for(|_, waiter, reply| Input::Unsubscribe {
            channel: self.inner.id,
            waiter,
            reply,
        })
        .await;
    }

    /// Sends the shell the input that `input` makes, from the locked
    /// registry, for a new waiter, and waits for its outcome. A removed channel fails with
    /// [`ErrorKind::ChannelRemoved`](crate::ErrorKind::ChannelRemoved).
    /// `None` once the client is gone.
    async fn wait_for<F>(&self, input: F) -> Option<Outcome>
    where
        F: FnOnce(&mut Registry, WaiterId, oneshot::Sender<Outcome>) -> Input,
    {
        let client = self.inner.client.upgrade()?;
        let waiter = client.next_waiter();
        let (reply, outcome) = oneshot::channel();
        {
            let mut registry = client.registry();
            if !registry.contains(self) {
                return Some(Outcome::Failure(RealtimeError::channel_removed()));
            }
            // Sent under the lock, so a removal that comes after the check
            // reaches the shell after this call.
            let _ = client.inbox.send(input(&mut registry, waiter, reply));
        }
        // The call holds the inbox, not the client: a dropped client still
        // shuts its task down, and the call then ends.
        let inbox = client.inbox.clone();
        drop(client);
        wait(&inbox, waiter, outcome).await
    }
}

/// Serializes a broadcast or presence payload, which must be a JSON object,
/// as supabase-swift's `jsonObject`. Fails with
/// [`ErrorKind::InvalidRequest`](crate::ErrorKind::InvalidRequest), with the
/// serde error as its source when there is one.
fn json_object<T>(payload: &T) -> Result<Map<String, Value>>
where
    T: Serialize + ?Sized,
{
    match serde_json::to_value(payload) {
        Ok(Value::Object(object)) => Ok(object),
        Ok(_) => Err(RealtimeError::not_a_json_object()),
        Err(error) => Err(RealtimeError::not_a_json_object().with_source(error)),
    }
}

impl fmt::Debug for RealtimeChannel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RealtimeChannel")
            .field("topic", &self.inner.topic)
            .field("status", &self.status())
            .finish_non_exhaustive()
    }
}

/// The status of a [`RealtimeChannel`], from
/// [`RealtimeChannel::status_changes`].
#[derive(Debug)]
pub struct ChannelStatusChanges {
    changes: mpsc::UnboundedReceiver<RealtimeChannelStatus>,
}

impl ChannelStatusChanges {
    /// The next status, or `None` once the channel is removed or the client
    /// is gone.
    pub async fn next(&mut self) -> Option<RealtimeChannelStatus> {
        self.changes.recv().await
    }
}

/// The events the server reports about a [`RealtimeChannel`], from
/// [`RealtimeChannel::events`].
#[derive(Debug)]
pub struct ChannelEvents {
    events: mpsc::UnboundedReceiver<RealtimeChannelEvent>,
}

impl ChannelEvents {
    /// The next event, or `None` once the channel is removed or the client
    /// is gone.
    pub async fn next(&mut self) -> Option<RealtimeChannelEvent> {
        self.events.recv().await
    }
}

impl Stream for ChannelEvents {
    type Item = RealtimeChannelEvent;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.events.poll_recv(cx)
    }
}

/// The presence changes of a [`RealtimeChannel`], from
/// [`RealtimeChannel::presence_changes`].
#[derive(Debug)]
pub struct PresenceChanges {
    changes: mpsc::UnboundedReceiver<PresenceChange>,
}

impl PresenceChanges {
    /// The next change, or `None` once the channel is removed or the client
    /// is gone.
    pub async fn next(&mut self) -> Option<PresenceChange> {
        self.changes.recv().await
    }
}

impl Stream for PresenceChanges {
    type Item = PresenceChange;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.changes.poll_recv(cx)
    }
}

/// The presence states of a [`RealtimeChannel`], from
/// [`RealtimeChannel::presence_states`].
pub struct PresenceStates {
    /// The states, fused: a poll after the end reads the end again.
    states: Pin<Box<dyn Stream<Item = PresenceState> + Send + Sync>>,
}

impl PresenceStates {
    /// The next state, or `None` once the channel is removed or the client
    /// is gone.
    pub async fn next(&mut self) -> Option<PresenceState> {
        StreamExt::next(self).await
    }
}

impl fmt::Debug for PresenceStates {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PresenceStates").finish_non_exhaustive()
    }
}

impl Stream for PresenceStates {
    type Item = PresenceState;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.states.as_mut().poll_next(cx)
    }
}

/// The broadcasts of an event on a [`RealtimeChannel`], from
/// [`RealtimeChannel::broadcasts`].
#[derive(Debug)]
pub struct Broadcasts {
    messages: mpsc::UnboundedReceiver<BroadcastMessage>,
}

impl Broadcasts {
    /// The next broadcast, or `None` once the channel is removed or the
    /// client is gone.
    pub async fn next(&mut self) -> Option<BroadcastMessage> {
        self.messages.recv().await
    }
}

/// The changes of Postgres rows on a [`RealtimeChannel`], from
/// [`RealtimeChannel::postgres_changes`].
#[derive(Debug)]
pub struct PostgresChanges {
    changes: mpsc::UnboundedReceiver<PostgresChange>,
}

impl PostgresChanges {
    /// The next change, or `None` once the channel is removed or the client
    /// is gone.
    pub async fn next(&mut self) -> Option<PostgresChange> {
        self.changes.recv().await
    }
}

impl Stream for PostgresChanges {
    type Item = PostgresChange;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.changes.poll_recv(cx)
    }
}

/// The broadcasts of the event of `T` on a [`RealtimeChannel`], from
/// [`RealtimeChannel::broadcasts_of`].
pub struct TypedBroadcasts<T> {
    messages: Broadcasts,
    // No `T` is stored, so the stream is `Send` and `Sync` for any `T`.
    event: PhantomData<fn() -> T>,
}

impl<T> TypedBroadcasts<T> {
    /// The next broadcast, or `None` once the channel is removed or the
    /// client is gone.
    pub async fn next(&mut self) -> Option<TypedBroadcastMessage<T>> {
        self.messages.next().await.map(TypedBroadcastMessage::new)
    }
}

impl<T> fmt::Debug for TypedBroadcasts<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TypedBroadcasts")
            .field("messages", &self.messages)
            .finish()
    }
}

impl<T> Stream for TypedBroadcasts<T> {
    type Item = TypedBroadcastMessage<T>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.messages)
            .poll_next(cx)
            .map(|message| message.map(TypedBroadcastMessage::new))
    }
}

impl Stream for Broadcasts {
    type Item = BroadcastMessage;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.messages.poll_recv(cx)
    }
}

impl Stream for ChannelStatusChanges {
    type Item = RealtimeChannelStatus;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.changes.poll_recv(cx)
    }
}
