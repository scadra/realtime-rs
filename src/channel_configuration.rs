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
///     RealtimeChannelConfiguration::new().receives_own_broadcasts(true),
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
}
