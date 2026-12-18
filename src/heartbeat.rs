//! The heartbeat cycle, as supabase-swift's `HeartbeatEvent`.

use std::time::Duration;

/// One step of the heartbeat cycle, from
/// [`RealtimeClient::heartbeats`](crate::RealtimeClient::heartbeats).
///
/// The client sends a heartbeat at each interval of
/// [`RealtimeClientBuilder::heartbeat_interval`](crate::RealtimeClientBuilder::heartbeat_interval).
/// When the next one is due and the server has not acknowledged the
/// previous one, the client reports [`HeartbeatEvent::TimedOut`] and closes
/// the socket.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum HeartbeatEvent {
    /// The client sent a heartbeat.
    Sent,
    /// The server acknowledged the heartbeat `latency` after it was sent.
    Acknowledged {
        /// The time between the heartbeat and its reply.
        latency: Duration,
    },
    /// The server did not acknowledge the previous heartbeat in time. The
    /// client closes the socket.
    TimedOut,
}
