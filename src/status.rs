//! The connection status that a client publishes.

use std::time::Duration;

use crate::RealtimeError;

/// The state of the WebSocket connection of a
/// [`RealtimeClient`](crate::RealtimeClient).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RealtimeClientStatus {
    /// The WebSocket is closed. The error is set when a failure, not the
    /// caller, closed it.
    Disconnected(Option<RealtimeError>),
    /// The client is opening the WebSocket. Attempt 1 is the caller's
    /// [`RealtimeClient::connect`](crate::RealtimeClient::connect); later
    /// attempts reconnect after a drop.
    Connecting {
        /// The number of the attempt, from 1.
        attempt: u32,
    },
    /// The WebSocket is open.
    Connected,
    /// Connection attempt `attempt` failed, or the socket dropped, with
    /// `last_error`. The client opens the WebSocket again after `retry_in`.
    Reconnecting {
        /// The number of the attempt that failed; 1 after a drop.
        attempt: u32,
        /// The wait before the next attempt.
        retry_in: Duration,
        /// Why the connection went away.
        last_error: RealtimeError,
    },
}

impl RealtimeClientStatus {
    /// Whether the WebSocket is open.
    pub fn is_connected(&self) -> bool {
        matches!(self, RealtimeClientStatus::Connected)
    }

    /// The error behind [`RealtimeClientStatus::Disconnected`] or
    /// [`RealtimeClientStatus::Reconnecting`], if any.
    pub fn error(&self) -> Option<&RealtimeError> {
        match self {
            RealtimeClientStatus::Disconnected(error) => error.as_ref(),
            RealtimeClientStatus::Reconnecting { last_error, .. } => Some(last_error),
            RealtimeClientStatus::Connecting { .. } | RealtimeClientStatus::Connected => None,
        }
    }
}

/// The state of a [`RealtimeChannel`](crate::RealtimeChannel).
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RealtimeChannelStatus {
    /// The channel has not joined its topic.
    Unsubscribed,
    /// The channel sent `phx_join`, or waits for the socket to send it, and
    /// waits for the server to confirm it. Attempt 1 is the first join of a
    /// [`RealtimeChannel::subscribe`](crate::RealtimeChannel::subscribe)
    /// call; later attempts are rejoins.
    Subscribing {
        /// The number of the attempt, from 1.
        attempt: u32,
    },
    /// The server confirmed the join.
    Subscribed,
    /// Join attempt `attempt` failed with `last_error`. The channel joins
    /// again after `retry_in`.
    Resubscribing {
        /// The number of the attempt that failed.
        attempt: u32,
        /// The wait before the next attempt.
        retry_in: Duration,
        /// Why the attempt failed.
        last_error: RealtimeError,
    },
    /// The channel sent `phx_leave` and waits for the server to close it.
    Unsubscribing,
    /// [`RealtimeChannel::subscribe`](crate::RealtimeChannel::subscribe)
    /// stopped because a retry cannot help. A new call starts over. A
    /// channel that the server shut down ends here too, with
    /// [`ErrorKind::ChannelClosed`](crate::ErrorKind::ChannelClosed).
    Failed(RealtimeError),
}

impl RealtimeChannelStatus {
    /// Whether the server confirmed the join.
    pub fn is_subscribed(&self) -> bool {
        matches!(self, RealtimeChannelStatus::Subscribed)
    }

    /// The error behind [`RealtimeChannelStatus::Resubscribing`] or
    /// [`RealtimeChannelStatus::Failed`], if any.
    pub fn error(&self) -> Option<&RealtimeError> {
        match self {
            RealtimeChannelStatus::Resubscribing { last_error, .. } => Some(last_error),
            RealtimeChannelStatus::Failed(error) => Some(error),
            RealtimeChannelStatus::Unsubscribed
            | RealtimeChannelStatus::Subscribing { .. }
            | RealtimeChannelStatus::Subscribed
            | RealtimeChannelStatus::Unsubscribing => None,
        }
    }
}
