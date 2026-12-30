//! The server's events about a channel, as supabase-swift's
//! `RealtimeChannelEvent`.

/// An event the server reports about a channel, from
/// [`RealtimeChannel::events`](crate::RealtimeChannel::events).
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum RealtimeChannelEvent {
    /// The server set up the channel's Postgres changes ("Subscribed to
    /// PostgreSQL"). The changes from now on are delivered.
    PostgresChangesReady,
}
