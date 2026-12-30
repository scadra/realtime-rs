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
    /// The server could not set up the channel's Postgres changes, for the
    /// reason it gives, such as a table that is not in the publication. The
    /// channel stays subscribed, so its broadcasts go on, and the server may
    /// set up the changes on a later try.
    PostgresChangesFailed(String),
}
