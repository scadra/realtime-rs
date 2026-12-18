//! The public channel: a topic of a client, as supabase-swift's
//! `RealtimeChannel`.

use std::{
    fmt,
    pin::Pin,
    sync::{Arc, Mutex, PoisonError, Weak},
    task::{Context, Poll},
};

use futures_core::Stream;
use tokio::sync::{mpsc, oneshot};

use crate::{
    RealtimeChannelStatus, RealtimeError, Result,
    client::{Inner, WaitGuard},
    machine::{ChannelId, Outcome},
    shell::Input,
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
    /// The last status the shell published for the channel.
    status: Arc<Mutex<RealtimeChannelStatus>>,
    client: Weak<Inner>,
}

impl RealtimeChannel {
    /// A channel of `topic`, with the id `id`, whose status the shell
    /// publishes to `status`.
    pub(crate) fn new(
        id: ChannelId,
        topic: String,
        status: Arc<Mutex<RealtimeChannelStatus>>,
        client: Weak<Inner>,
    ) -> Self {
        RealtimeChannel {
            inner: Arc::new(ChannelInner {
                id,
                topic,
                status,
                client,
            }),
        }
    }

    /// The topic, such as `"room:lobby"`.
    pub fn topic(&self) -> &str {
        &self.inner.topic
    }

    /// The last status of the channel.
    pub fn status(&self) -> RealtimeChannelStatus {
        self.inner
            .status
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Every status of the channel from now: the current one first, then
    /// each change, in order. The stream ends once the client is gone.
    pub fn status_changes(&self) -> ChannelStatusChanges {
        let (subscriber, changes) = mpsc::unbounded_channel();
        if let Some(client) = self.inner.client.upgrade() {
            let _ = client.inbox.send(Input::ChannelStatusChanges {
                channel: self.inner.id,
                subscriber,
            });
        }
        ChannelStatusChanges { changes }
    }

    /// Joins the topic, and returns once the server confirms the join.
    ///
    /// The client connects first when it is not connected. A call while the
    /// channel joins waits for that join, and a call on a subscribed channel
    /// returns at once. A join with no reply within 10 seconds, or that the
    /// server refuses with an error that may pass, is tried again after 1,
    /// 2, 5, then 10 seconds, or after 30 seconds for a rate limit, as
    /// [`RealtimeChannelStatus::Resubscribing`] reports; this call waits for
    /// the join that succeeds. Once subscribed, the channel joins again on
    /// its own after the socket reconnects.
    ///
    /// Fails with the server's reason when it refuses the join for good,
    /// such as [`ErrorKind::Unauthorized`](crate::ErrorKind::Unauthorized)
    /// for a refused token; with the connection's error when the client
    /// cannot connect; with
    /// [`ErrorKind::ChannelClosedByServer`](crate::ErrorKind::ChannelClosedByServer)
    /// when the server closes the channel during the join; and with
    /// [`ErrorKind::NotConnected`](crate::ErrorKind::NotConnected) when
    /// [`RealtimeClient::disconnect`](crate::RealtimeClient::disconnect)
    /// interrupts it or the client is gone.
    pub async fn subscribe(&self) -> Result<()> {
        let Some(client) = self.inner.client.upgrade() else {
            return Err(RealtimeError::client_released());
        };
        let waiter = client.next_waiter();
        // The call holds the inbox, not the client: a dropped client still
        // shuts its task down, and the call then fails.
        let inbox = client.inbox.clone();
        drop(client);
        let (reply, outcome) = oneshot::channel();
        let _ = inbox.send(Input::Subscribe {
            channel: self.inner.id,
            topic: self.inner.topic.clone(),
            waiter,
            reply,
        });
        let mut guard = WaitGuard {
            inbox: &inbox,
            waiter: Some(waiter),
        };
        let outcome = outcome.await;
        guard.waiter = None;
        match outcome {
            Ok(Outcome::Success) => Ok(()),
            Ok(Outcome::Failure(error)) => Err(error),
            Ok(Outcome::Cancelled) => Err(RealtimeError::cancelled()),
            Err(_) => Err(RealtimeError::client_released()),
        }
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
    /// The next status, or `None` once the client is gone.
    pub async fn next(&mut self) -> Option<RealtimeChannelStatus> {
        self.changes.recv().await
    }
}

impl Stream for ChannelStatusChanges {
    type Item = RealtimeChannelStatus;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.changes.poll_recv(cx)
    }
}
