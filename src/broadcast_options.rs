//! The options of one broadcast, as the `persist` argument of
//! supabase-swift's `broadcast`.

use serde_json::{Map, Value, json};

/// The options of one broadcast, which
/// [`RealtimeChannel::broadcast_with`](crate::RealtimeChannel::broadcast_with)
/// takes. Every option is off by default.
///
/// # Example
///
/// ```
/// # async fn run() -> supabase_realtime::Result<()> {
/// use serde_json::json;
/// use supabase_realtime::{BroadcastOptions, RealtimeChannelConfiguration, RealtimeClient};
///
/// let client = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key")?;
/// let channel = client.channel_with(
///     "room:lobby",
///     RealtimeChannelConfiguration::new()
///         .private(true)
///         .acknowledges_broadcasts(true),
/// );
/// channel.subscribe().await?;
/// channel
///     .broadcast_with("message", &json!({"text": "hi"}), BroadcastOptions::new().persist())
///     .await?;
/// # Ok(())
/// # }
/// ```
///
/// ```compile_fail
/// #![deny(unused_must_use)]
/// supabase_realtime::BroadcastOptions::new().persist();
/// ```
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "options do nothing until a broadcast is sent with them"]
pub struct BroadcastOptions {
    pub(crate) persist: bool,
}

impl BroadcastOptions {
    /// The default options: the server does not store the message.
    pub fn new() -> Self {
        BroadcastOptions::default()
    }

    /// Asks the server to store the message for its maximum retention, so
    /// that a channel that joins later with broadcast replay receives it.
    ///
    /// Storing needs a Realtime server 2.150.0 or later, a
    /// [private](crate::RealtimeChannelConfiguration::private) channel and a
    /// `persistence` policy on `realtime.messages` for the sender. An older
    /// server ignores the request and acknowledges the message as sent.
    /// Over the socket, only a channel that
    /// [acknowledges broadcasts](crate::RealtimeChannelConfiguration::acknowledges_broadcasts)
    /// learns whether the server stored the message.
    pub fn persist(mut self) -> Self {
        self.persist = true;
        self
    }

    /// The frame metadata of a broadcast over the socket: `{"persist": true}`
    /// when the message is stored, `None` otherwise.
    pub(crate) fn frame_metadata(&self) -> Option<Map<String, Value>> {
        self.persist.then(|| {
            let mut metadata = Map::new();
            metadata.insert("persist".to_owned(), json!(true));
            metadata
        })
    }
}
