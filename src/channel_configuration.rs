//! The options of a channel, as supabase-swift's
//! `RealtimeChannelConfiguration`.

use std::time::{SystemTime, UNIX_EPOCH};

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
    /// The replay window. `None` replays nothing.
    pub(crate) replay: Option<BroadcastReplay>,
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

    /// Sets the broadcast messages the server replays from history when the
    /// channel joins, marked
    /// [replayed](crate::BroadcastMessage::is_replayed). Private channels
    /// only, and a Realtime server 2.150.0 or later. By default the server
    /// replays nothing.
    pub fn replay(mut self, replay: BroadcastReplay) -> Self {
        self.replay = Some(replay);
        self
    }
}

/// Which broadcast messages the server replays when a channel joins, as
/// supabase-swift's `RealtimeChannelConfiguration.Broadcast.Replay`.
///
/// # Example
///
/// ```
/// use std::time::{Duration, UNIX_EPOCH};
///
/// use supabase_realtime::{BroadcastReplay, RealtimeChannelConfiguration};
///
/// let since = UNIX_EPOCH + Duration::from_secs(1_767_000_000);
/// let configuration = RealtimeChannelConfiguration::new()
///     .private(true)
///     .replay(BroadcastReplay::since(since).limit(10));
/// # let _ = configuration;
/// ```
///
/// ```compile_fail
/// #![deny(unused_must_use)]
/// supabase_realtime::BroadcastReplay::since(std::time::UNIX_EPOCH).limit(10);
/// ```
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "a replay window does nothing until a channel is configured with it"]
pub struct BroadcastReplay {
    since: SystemTime,
    /// The most messages the server replays. `None` leaves it to the
    /// server's default.
    limit: Option<u32>,
}

impl BroadcastReplay {
    /// The messages sent after `since`, as many as the server's default
    /// allows.
    ///
    /// On wasm32-unknown-unknown, `SystemTime::now()` panics, and so does a
    /// time before `UNIX_EPOCH`: build `since` from `UNIX_EPOCH` and the clock
    /// of the JavaScript host.
    pub fn since(since: SystemTime) -> Self {
        BroadcastReplay { since, limit: None }
    }

    /// Sets the most messages the server replays.
    pub fn limit(mut self, limit: u32) -> Self {
        self.limit = Some(limit);
        self
    }

    /// The `broadcast.replay` object of a join: `since` in Unix
    /// milliseconds, rounded to the nearest, as supabase-swift sends it, and
    /// `limit` when set.
    pub(crate) fn join_config(&self) -> serde_json::Value {
        let mut replay = serde_json::Map::new();
        replay.insert("since".to_owned(), unix_millis(self.since).into());
        if let Some(limit) = self.limit {
            replay.insert("limit".to_owned(), limit.into());
        }
        serde_json::Value::Object(replay)
    }
}

/// `time` in milliseconds since the Unix epoch, rounded to the nearest,
/// negative before it, and saturating.
fn unix_millis(time: SystemTime) -> i64 {
    /// The milliseconds of `nanos`, rounded to the nearest.
    fn rounded(nanos: u128) -> i64 {
        i64::try_from((nanos + 500_000) / 1_000_000).unwrap_or(i64::MAX)
    }
    match time.duration_since(UNIX_EPOCH) {
        Ok(after) => rounded(after.as_nanos()),
        Err(before) => -rounded(before.duration().as_nanos()),
    }
}

#[cfg(test)]
mod tests {
    use std::time::{Duration, UNIX_EPOCH};

    use serde_json::json;

    // On wasm32 the tests run in Node under wasm-bindgen-test.
    #[cfg(target_arch = "wasm32")]
    use wasm_bindgen_test::wasm_bindgen_test as test;

    use super::BroadcastReplay;

    #[test]
    fn sends_since_in_unix_milliseconds_and_the_limit() {
        let since = UNIX_EPOCH + Duration::from_millis(1500);
        assert_eq!(
            BroadcastReplay::since(since).limit(10).join_config(),
            json!({"since": 1500, "limit": 10})
        );
    }

    #[test]
    fn leaves_out_a_limit_that_is_not_set() {
        assert_eq!(
            BroadcastReplay::since(UNIX_EPOCH).join_config(),
            json!({"since": 0})
        );
    }

    #[test]
    fn rounds_since_to_the_nearest_millisecond() {
        let since = |micros| BroadcastReplay::since(UNIX_EPOCH + Duration::from_micros(micros));
        assert_eq!(
            (since(1_499).join_config(), since(1_500).join_config()),
            (json!({"since": 1}), json!({"since": 2}))
        );
    }

    // On wasm32 a `SystemTime` cannot be before the Unix epoch.
    #[cfg(not(target_arch = "wasm32"))]
    #[test]
    fn sends_a_time_before_the_epoch_as_negative() {
        let since = UNIX_EPOCH - Duration::from_millis(1500);
        assert_eq!(
            BroadcastReplay::since(since).join_config(),
            json!({"since": -1500})
        );
    }
}
