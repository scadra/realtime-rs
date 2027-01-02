//! The options of a channel, as supabase-swift's
//! `RealtimeChannelConfiguration`.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::PostgresChangesOptions;

/// How long the server waits for the Postgres changes to be set up before
/// it refuses the join by default, as supabase-swift's
/// `subscriptionTimeout`.
const DEFAULT_POSTGRES_CHANGES_TIMEOUT: Duration = Duration::from_secs(15);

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
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
#[must_use = "a configuration does nothing until a channel is created with it"]
pub struct RealtimeChannelConfiguration {
    pub(crate) receives_own_broadcasts: bool,
    pub(crate) acknowledges_broadcasts: bool,
    pub(crate) private: bool,
    /// The replay window. `None` replays nothing.
    pub(crate) replay: Option<BroadcastReplay>,
    pub(crate) waits_for_postgres_changes: bool,
    pub(crate) postgres_changes_timeout: Duration,
    /// The key of this client's presence entry. `None` lets the server pick
    /// one.
    pub(crate) presence_key: Option<String>,
    pub(crate) presence_enabled: bool,
}

impl Default for RealtimeChannelConfiguration {
    fn default() -> Self {
        RealtimeChannelConfiguration {
            receives_own_broadcasts: false,
            acknowledges_broadcasts: false,
            private: false,
            replay: None,
            waits_for_postgres_changes: false,
            postgres_changes_timeout: DEFAULT_POSTGRES_CHANGES_TIMEOUT,
            presence_key: None,
            presence_enabled: false,
        }
    }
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
    /// [`ErrorKind::Unauthorized`](crate::ErrorKind::Unauthorized). The
    /// server sends presence on a private channel only to a caller that a
    /// `select` policy lets read the rows whose `extension` is `presence`;
    /// for any other caller the presence state stays empty. See the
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

    /// Sets whether [`RealtimeChannel::subscribe`](crate::RealtimeChannel::subscribe)
    /// returns only once the channel's Postgres changes are set up, as
    /// supabase-swift's `waitsForSubscription`. Defaults to `false`.
    ///
    /// When `false`, `subscribe` returns when the server accepts the join.
    /// The server sets up the Postgres changes after that, so a change made
    /// right after `subscribe` returns can be missed.
    /// [`RealtimeChannel::events`](crate::RealtimeChannel::events) then
    /// reports
    /// [`RealtimeChannelEvent::PostgresChangesReady`](crate::RealtimeChannelEvent::PostgresChangesReady)
    /// once the changes are live, or
    /// [`RealtimeChannelEvent::PostgresChangesFailed`](crate::RealtimeChannelEvent::PostgresChangesFailed)
    /// when the server could not set them up.
    ///
    /// When `true`, the server holds the join reply until the changes are
    /// set up, for the
    /// [`postgres_changes_timeout`](RealtimeChannelConfiguration::postgres_changes_timeout)
    /// at most, and the join timeout grows by that wait. A server that
    /// cannot set them up in time refuses the join, and `subscribe` fails.
    /// A channel with no Postgres changes stream joins as without it.
    pub fn waits_for_postgres_changes(mut self, on: bool) -> Self {
        self.waits_for_postgres_changes = on;
        self
    }

    /// Sets how long the server waits for the channel's Postgres changes to
    /// be set up before it refuses the join, as supabase-swift's
    /// `subscriptionTimeout`. Defaults to 15 seconds.
    ///
    /// Used only when the channel
    /// [waits for its Postgres changes](RealtimeChannelConfiguration::waits_for_postgres_changes).
    /// The join sends it in whole milliseconds, the rest dropped, and the
    /// server caps it.
    pub fn postgres_changes_timeout(mut self, timeout: Duration) -> Self {
        self.postgres_changes_timeout = timeout;
        self
    }

    /// Sets the key of this client's presence entry, as supabase-swift's
    /// `Presence.key`. By default the server picks a new key on each join.
    ///
    /// Set it to the user's id, so that one user is one key. Clients that
    /// share a key are grouped under it in the presence state, one entry per
    /// connection, such as a phone and a laptop. The server refuses a key
    /// over 1024 bytes, and the channel keeps trying to join, as in
    /// supabase-swift.
    pub fn presence_key(mut self, key: impl Into<String>) -> Self {
        self.presence_key = Some(key.into());
        self
    }

    /// Sets whether the channel asks the server for presence even when no
    /// presence stream is open at
    /// [`RealtimeChannel::subscribe`](crate::RealtimeChannel::subscribe), as
    /// supabase-swift's `Presence.isEnabled`. Defaults to `false`.
    ///
    /// With presence on, the server sends the channel the presence state
    /// and its changes, which
    /// [`RealtimeChannel::presence_state`](crate::RealtimeChannel::presence_state)
    /// reads. Set it when the app opens
    /// [`RealtimeChannel::presence_changes`](crate::RealtimeChannel::presence_changes)
    /// only after the channel subscribes, or reads the state with no stream
    /// open.
    pub fn presence_enabled(mut self, on: bool) -> Self {
        self.presence_enabled = on;
        self
    }

    /// The `presence` object of a join, as supabase-swift's
    /// `PresenceJoinConfig`: the key, or `""` for the server to pick one,
    /// and whether presence is `enabled`.
    pub(crate) fn presence_join_config(&self, enabled: bool) -> serde_json::Value {
        serde_json::json!({
            "key": self.presence_key.as_deref().unwrap_or_default(),
            "enabled": enabled,
        })
    }

    /// The `postgres_changes_options` object of a join, as supabase-swift's
    /// `PostgresChangesOptions`: the server's wait in whole milliseconds.
    /// `None` when the channel does not wait for the Postgres changes.
    pub(crate) fn postgres_changes_options(&self) -> Option<serde_json::Value> {
        self.waits_for_postgres_changes.then(|| {
            let timeout =
                u64::try_from(self.postgres_changes_timeout.as_millis()).unwrap_or(u64::MAX);
            serde_json::json!({"wait": true, "timeout": timeout})
        })
    }

    /// How much longer than the client's timeout the reply to a join with
    /// `bindings` may take, as supabase-swift's `extraJoinTimeout`: the
    /// server's wait for the Postgres changes, when the channel waits for
    /// them and has one.
    pub(crate) fn extra_join_timeout(&self, bindings: &[PostgresChangesOptions]) -> Duration {
        if self.waits_for_postgres_changes && !bindings.is_empty() {
            self.postgres_changes_timeout
        } else {
            Duration::ZERO
        }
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

    use super::{BroadcastReplay, RealtimeChannelConfiguration};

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

    #[test]
    fn sends_a_wait_of_15_seconds_by_default() {
        assert_eq!(
            RealtimeChannelConfiguration::new()
                .waits_for_postgres_changes(true)
                .postgres_changes_options(),
            Some(json!({"wait": true, "timeout": 15000}))
        );
    }

    #[test]
    fn sends_the_wait_in_whole_milliseconds_with_the_rest_dropped() {
        assert_eq!(
            RealtimeChannelConfiguration::new()
                .waits_for_postgres_changes(true)
                .postgres_changes_timeout(Duration::from_micros(1_500_999))
                .postgres_changes_options(),
            Some(json!({"wait": true, "timeout": 1500}))
        );
    }

    #[test]
    fn sends_no_wait_for_a_timeout_alone() {
        assert_eq!(
            RealtimeChannelConfiguration::new()
                .postgres_changes_timeout(Duration::from_secs(20))
                .postgres_changes_options(),
            None
        );
    }

    #[test]
    fn grows_the_join_timeout_by_nothing_without_the_wait() {
        assert_eq!(
            RealtimeChannelConfiguration::new()
                .postgres_changes_timeout(Duration::from_secs(20))
                .extra_join_timeout(&[crate::PostgresChangesOptions::new()]),
            Duration::ZERO
        );
    }
}
