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
