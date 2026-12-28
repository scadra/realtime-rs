//! The options of a channel, as supabase-swift's
//! `RealtimeChannelConfiguration`.

/// The options of a channel, set when
/// [`RealtimeClient::channel_with`](crate::RealtimeClient::channel_with)
/// creates it. Every option is off by default.
///
/// # Example
///
/// ```
/// # async fn run() -> supabase_realtime::Result<()> {
/// use supabase_realtime::{RealtimeChannelConfiguration, RealtimeClient};
///
/// let client = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key")?;
/// let channel = client.channel_with(
///     "room:lobby",
///     RealtimeChannelConfiguration::new()
///         .receives_own_broadcasts(true)
///         .private(true),
/// );
/// channel.subscribe().await?;
/// # Ok(())
/// # }
/// ```
///
/// ```compile_fail
/// #![deny(unused_must_use)]
/// supabase_realtime::RealtimeChannelConfiguration::new().receives_own_broadcasts(true);
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "a configuration does nothing until a channel is created with it"]
pub struct RealtimeChannelConfiguration {
    pub(crate) receives_own_broadcasts: bool,
    pub(crate) acknowledges_broadcasts: bool,
    pub(crate) private: bool,
}

impl RealtimeChannelConfiguration {
    /// The default configuration: a public channel, with every option off.
    pub fn new() -> Self {
        RealtimeChannelConfiguration::default()
    }

    /// Sets whether the server sends this client's own broadcasts back to
    /// it. Defaults to `false`.
    pub fn receives_own_broadcasts(mut self, on: bool) -> Self {
        self.receives_own_broadcasts = on;
        self
    }

    /// Sets whether [`RealtimeChannel::broadcast`](crate::RealtimeChannel::broadcast)
    /// waits for the server to acknowledge each message. Defaults to
    /// `false`.
    ///
    /// On a private channel the server refuses a broadcast that row level
    /// security denies. With acknowledgements on, that broadcast fails with
    /// [`ErrorKind::Server`](crate::ErrorKind::Server); with them off, the
    /// refusal goes unseen.
    pub fn acknowledges_broadcasts(mut self, on: bool) -> Self {
        self.acknowledges_broadcasts = on;
        self
    }

    /// Sets whether the channel is private, as supabase-swift's `isPrivate`.
    /// Defaults to `false`.
    ///
    /// For a private channel, the server works out the caller's permissions
    /// from the `realtime.messages` row level security policies and the
    /// token when the channel joins, and checks every broadcast and presence
    /// call against them. A caller the policies do not let read the topic
    /// fails its subscribe with
    /// [`ErrorKind::Unauthorized`](crate::ErrorKind::Unauthorized). See the
    /// [Realtime authorization guide](https://supabase.com/docs/guides/realtime/authorization).
    pub fn private(mut self, on: bool) -> Self {
        self.private = on;
        self
    }
}
