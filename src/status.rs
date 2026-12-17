//! The connection status that a client publishes.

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
    /// [`RealtimeClient::connect`](crate::RealtimeClient::connect).
    Connecting {
        /// The number of the attempt, from 1.
        attempt: u32,
    },
    /// The WebSocket is open.
    Connected,
}

impl RealtimeClientStatus {
    /// Whether the WebSocket is open.
    pub fn is_connected(&self) -> bool {
        matches!(self, RealtimeClientStatus::Connected)
    }

    /// The error behind [`RealtimeClientStatus::Disconnected`], if any.
    pub fn error(&self) -> Option<&RealtimeError> {
        match self {
            RealtimeClientStatus::Disconnected(error) => error.as_ref(),
            RealtimeClientStatus::Connecting { .. } | RealtimeClientStatus::Connected => None,
        }
    }
}
