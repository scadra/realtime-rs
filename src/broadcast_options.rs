//! The options of one broadcast, as the `persist` argument of
//! supabase-swift's `broadcast` and `httpSend`.

use std::time::Duration;

use serde_json::{Map, Value, json};

/// The options of one broadcast, which
/// [`RealtimeChannel::broadcast_with`](crate::RealtimeChannel::broadcast_with)
/// and
/// [`RealtimeChannel::broadcast_bytes_with`](crate::RealtimeChannel::broadcast_bytes_with)
/// take over the socket, and
/// [`RealtimeChannel::http_send_with`](crate::RealtimeChannel::http_send_with)
/// and
/// [`RealtimeChannel::http_send_bytes_with`](crate::RealtimeChannel::http_send_bytes_with)
/// over HTTP. Every option is off by default.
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
    /// How long the server stores the message. `None` stores nothing.
    persist: Option<Persist>,
}

/// How long the server stores a message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Persist {
    /// For the server's maximum retention.
    MaxRetention,
    /// For a ttl.
    For(Duration),
}

impl BroadcastOptions {
    /// The default options: the server does not store the message.
    pub fn new() -> Self {
        BroadcastOptions::default()
    }

    /// Asks the server to store the message for its maximum retention, so
    /// that a channel that joins later with broadcast replay receives it.
    ///
    /// Storing needs a Realtime server 2.150.0 or later, and 2.151.4 or
    /// later for the codes of a message the server did not store, a
    /// [private](crate::RealtimeChannelConfiguration::private) channel and a
    /// `persistence` policy on `realtime.messages` for the sender. An older
    /// server ignores the request and acknowledges the message as sent.
    /// Over the socket, only a channel that
    /// [acknowledges broadcasts](crate::RealtimeChannelConfiguration::acknowledges_broadcasts)
    /// learns whether the server stored the message. On a channel that is not
    /// private, the broadcast fails with
    /// [`ErrorKind::InvalidRequest`](crate::ErrorKind::InvalidRequest) and
    /// nothing is sent, as in supabase-swift: over the socket the server
    /// would ignore the request and still acknowledge the message.
    pub fn persist(mut self) -> Self {
        self.persist = Some(Persist::MaxRetention);
        self
    }

    /// Asks the server to store the message for `ttl`, as
    /// [`BroadcastOptions::persist`] does for the server's maximum
    /// retention.
    ///
    /// The server counts whole seconds, so a fraction is rounded up: the
    /// server keeps the message at least as long as `ttl`. The crate does
    /// not check the range, which the server owns.
    pub fn persist_for(mut self, ttl: Duration) -> Self {
        self.persist = Some(Persist::For(ttl));
        self
    }

    /// Whether the options ask the server to store the message.
    pub(crate) fn persists(&self) -> bool {
        self.persist.is_some()
    }

    /// The query pair of a broadcast over HTTP: `persist=true` or
    /// `persist[ttl]=3600` when the message is stored, `None` otherwise.
    pub(crate) fn query_pair(&self) -> Option<(&'static str, String)> {
        match self.persist? {
            Persist::MaxRetention => Some(("persist", "true".to_owned())),
            Persist::For(ttl) => Some(("persist[ttl]", ttl_seconds(ttl).to_string())),
        }
    }

    /// The frame metadata of a broadcast over the socket: `{"persist": true}`
    /// or `{"persist": {"ttl": 3600}}` when the message is stored, `None`
    /// otherwise.
    pub(crate) fn frame_metadata(&self) -> Option<Map<String, Value>> {
        let persist = match self.persist? {
            Persist::MaxRetention => json!(true),
            Persist::For(ttl) => json!({"ttl": ttl_seconds(ttl)}),
        };
        let mut metadata = Map::new();
        metadata.insert("persist".to_owned(), persist);
        Some(metadata)
    }
}

/// `ttl` in whole seconds, rounded up, as the server reads it: a signed
/// 64-bit count, as in supabase-swift.
fn ttl_seconds(ttl: Duration) -> i64 {
    let rounded_up = ttl
        .as_secs()
        .saturating_add(u64::from(ttl.subsec_nanos() > 0));
    // Saturates at the largest count instead of overflowing; the server
    // refuses that ttl anyway.
    i64::try_from(rounded_up).unwrap_or(i64::MAX)
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    // On wasm32 the tests run in Node under wasm-bindgen-test.
    #[cfg(target_arch = "wasm32")]
    use wasm_bindgen_test::wasm_bindgen_test as test;

    use serde_json::{Value, json};

    use super::BroadcastOptions;

    /// The frame metadata of `options`, as a JSON value.
    fn metadata(options: BroadcastOptions) -> Option<Value> {
        options.frame_metadata().map(Value::Object)
    }

    #[test]
    fn asks_for_no_query_pair_by_default() {
        assert_eq!(BroadcastOptions::new().query_pair(), None);
    }

    #[test]
    fn asks_for_the_maximum_retention_in_the_query() {
        assert_eq!(
            BroadcastOptions::new().persist().query_pair(),
            Some(("persist", "true".to_owned()))
        );
    }

    #[test]
    fn asks_for_a_ttl_rounded_up_in_the_query() {
        assert_eq!(
            BroadcastOptions::new()
                .persist_for(Duration::from_millis(1500))
                .query_pair(),
            Some(("persist[ttl]", "2".to_owned()))
        );
    }

    #[test]
    fn sends_no_metadata_by_default() {
        assert_eq!(metadata(BroadcastOptions::new()), None);
    }

    #[test]
    fn stores_for_the_maximum_retention_without_a_ttl() {
        assert_eq!(
            metadata(BroadcastOptions::new().persist()),
            Some(json!({"persist": true}))
        );
    }

    #[test]
    fn stores_for_a_ttl_of_whole_seconds() {
        assert_eq!(
            metadata(BroadcastOptions::new().persist_for(Duration::from_secs(3600))),
            Some(json!({"persist": {"ttl": 3600}}))
        );
    }

    #[test]
    fn rounds_a_fraction_of_a_second_up() {
        assert_eq!(
            metadata(BroadcastOptions::new().persist_for(Duration::from_millis(1500))),
            Some(json!({"persist": {"ttl": 2}}))
        );
    }

    #[test]
    fn rounds_a_nanosecond_up_to_a_second() {
        assert_eq!(
            metadata(BroadcastOptions::new().persist_for(Duration::from_nanos(1))),
            Some(json!({"persist": {"ttl": 1}}))
        );
    }

    #[test]
    fn saturates_the_largest_ttl_instead_of_overflowing() {
        assert_eq!(
            metadata(BroadcastOptions::new().persist_for(Duration::MAX)),
            Some(json!({"persist": {"ttl": i64::MAX}}))
        );
    }

    #[test]
    fn saturates_the_largest_count_of_seconds_with_a_fraction() {
        let largest = Duration::new(i64::MAX.unsigned_abs(), 1);
        assert_eq!(
            metadata(BroadcastOptions::new().persist_for(largest)),
            Some(json!({"persist": {"ttl": i64::MAX}}))
        );
    }

    #[test]
    fn keeps_the_last_of_persist_and_persist_for() {
        assert_eq!(
            metadata(
                BroadcastOptions::new()
                    .persist_for(Duration::from_secs(60))
                    .persist()
            ),
            Some(json!({"persist": true}))
        );
    }
}
