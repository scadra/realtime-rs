//! The access token, as supabase-swift's `RealtimeCore+Token.swift` and
//! `TokenState.swift`: the token the app sets or the callback returns, its
//! refresh before `exp`, and the `access_token` messages that send a new
//! one to the joined channels.

use std::time::Duration;

use serde_json::{Map, Value};

use super::{AccessToken, ChannelId, Effect, Machine, Phase, TimerId};
use crate::protocol::Message;

/// The longest wait the refresh timer is set for: one year.
const MAXIMUM_REFRESH_DELAY: Duration = Duration::from_secs(365 * 24 * 60 * 60);

/// The access token channels join with, and the generation that keeps its
/// updates in order, as supabase-swift's `TokenState`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct Tokens {
    /// The token. `None` joins with the API key.
    token: Option<AccessToken>,
    /// The `exp` claim of the token, since the Unix epoch, when it is a JWT
    /// with one.
    expires_at: Option<Duration>,
    /// The generation of the latest update.
    generation: u64,
}

impl Tokens {
    /// The token.
    pub(super) fn token(&self) -> Option<&AccessToken> {
        self.token.as_ref()
    }

    /// Starts an update and returns its generation. Only a result applied
    /// with this generation counts.
    fn begin_refresh(&mut self) -> u64 {
        self.generation += 1;
        self.generation
    }

    /// Stores `token` and returns whether it changed. `None` clears the
    /// token and its expiry. An unchanged token, or a result from an older
    /// update, leaves the state as it was.
    fn apply(&mut self, token: Option<AccessToken>, generation: u64) -> bool {
        if generation != self.generation || token == self.token {
            return false;
        }
        self.expires_at = token.as_ref().and_then(|token| expiry(token.as_str()));
        self.token = token;
        true
    }

    /// How long from `now` until the token is refreshed: `leeway` before
    /// `exp`, never negative and at most [`MAXIMUM_REFRESH_DELAY`]. `None`
    /// when the token has no expiry.
    fn refresh_delay(&self, now: Duration, leeway: Duration) -> Option<Duration> {
        let remaining = self
            .expires_at?
            .saturating_sub(now)
            .min(MAXIMUM_REFRESH_DELAY);
        let remaining = Duration::from_secs_f64(remaining.as_secs_f64().round());
        Some(remaining.saturating_sub(leeway))
    }
}

/// The `exp` claim of `token`, since the Unix epoch, when it is a JWT with
/// a numeric one, as supabase-swift's `JWT.decodePayload`.
fn expiry(token: &str) -> Option<Duration> {
    // Empty parts are skipped, as Swift's `split(separator:)` does.
    let mut parts = token.split('.').filter(|part| !part.is_empty());
    let (Some(_), Some(payload), Some(_), None) =
        (parts.next(), parts.next(), parts.next(), parts.next())
    else {
        return None;
    };
    let claims: Map<String, Value> = serde_json::from_slice(&decode_base64_url(payload)?).ok()?;
    let exp = claims.get("exp")?.as_f64()?;
    // Clamped before the conversion: `exp` is whatever number the token
    // carries.
    Duration::try_from_secs_f64(exp.max(0.0).round()).ok()
}

/// The bytes of `text` in unpadded or padded base64url, or `None` when it
/// is not base64url.
fn decode_base64_url(text: &str) -> Option<Vec<u8>> {
    let text = text.trim_end_matches('=');
    let mut bytes = Vec::with_capacity(text.len() * 3 / 4);
    let mut buffer = 0_u32;
    let mut bits = 0;
    for byte in text.bytes() {
        let value = match byte {
            b'A'..=b'Z' => byte - b'A',
            b'a'..=b'z' => byte - b'a' + 26,
            b'0'..=b'9' => byte - b'0' + 52,
            b'-' => 62,
            b'_' => 63,
            _ => return None,
        };
        buffer = (buffer << 6) | u32::from(value);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            bytes.push((buffer >> bits) as u8);
        }
    }
    Some(bytes)
}

/// How one access token callback call ended.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum TokenFetchResult {
    /// The callback returned. `None` means no signed-in user.
    Returned(Option<AccessToken>),
    /// The callback failed or did not return in time. The stored token
    /// stays.
    Failed,
}

impl Machine {
    /// Stores `token` and sends it to the joined channels. `None` asks the
    /// access token callback for one instead. An unchanged token does
    /// nothing.
    pub(super) fn set_auth(&mut self, token: Option<AccessToken>) -> Vec<Effect> {
        let Some(token) = token else {
            return self.refresh_access_token(false);
        };
        // An unchanged token must not start a new generation: that would
        // drop a newer token from a callback call in flight.
        if self.tokens.token() == Some(&token) {
            return Vec::new();
        }
        let generation = self.tokens.begin_refresh();
        if !self.tokens.apply(Some(token.clone()), generation) {
            return Vec::new();
        }
        let mut effects = vec![Effect::PublishAccessToken(Some(token.clone()))];
        effects.extend(self.schedule_token_refresh());
        effects.extend(self.push_access_token(&token));
        effects
    }

    /// Whether a callback call is in flight.
    pub(super) fn is_fetching_token(&self) -> bool {
        self.token_fetch_generation.is_some()
    }

    /// Calls the access token callback, unless a call is in flight or,
    /// without `ignoring_interval`, the last one is more recent than the
    /// refresh interval.
    pub(super) fn refresh_access_token(&mut self, ignoring_interval: bool) -> Vec<Effect> {
        if !self.options.has_access_token_callback || self.is_fetching_token() {
            return Vec::new();
        }
        if !ignoring_interval
            && self.last_token_fetch.is_some_and(|last| {
                self.now.elapsed.saturating_sub(last) < self.options.access_token_refresh_interval
            })
        {
            return Vec::new();
        }
        self.last_token_fetch = Some(self.now.elapsed);
        let generation = self.tokens.begin_refresh();
        self.token_fetch_generation = Some(generation);
        vec![Effect::FetchAccessToken { generation }]
    }

    /// Applies the result of the fetch in flight; a result for any other
    /// fetch is ignored. Its token is dropped when a newer token was set
    /// during the fetch. `None` clears the stored token; a failure keeps it.
    /// The channels waiting for a token then join with the stored one, and a
    /// change goes to the joined channels.
    pub(super) fn token_fetched(
        &mut self,
        result: TokenFetchResult,
        generation: u64,
    ) -> Vec<Effect> {
        if self.token_fetch_generation != Some(generation) {
            tracing::debug!(
                "Ignoring the result of access token fetch {generation}: not in flight"
            );
            return Vec::new();
        }
        self.token_fetch_generation = None;
        let mut effects = Vec::new();
        let mut stored = false;
        if generation == self.tokens.generation {
            if let TokenFetchResult::Returned(token) = result {
                stored = self.tokens.apply(token, generation);
            }
            if stored {
                effects.push(Effect::PublishAccessToken(self.tokens.token().cloned()));
            }
            // Scheduled even when nothing changed, so a callback that failed
            // or returned the same token is asked again.
            effects.extend(self.schedule_token_refresh());
        } else {
            tracing::debug!("Dropping an access token fetched before a newer one was set");
        }
        let waiting: Vec<(ChannelId, u32)> = self
            .channels
            .iter()
            .filter_map(|(channel, record)| match record.phase {
                Phase::RefreshingToken { attempt } => Some((*channel, attempt)),
                _ => None,
            })
            .collect();
        if self.token_refetch_queued {
            self.token_refetch_queued = false;
            if !waiting.is_empty() {
                // The channels wait for the call that started after their
                // token was refused.
                effects.extend(self.refresh_access_token(true));
            }
        }
        if !self.is_fetching_token() {
            for (channel, attempt) in waiting {
                effects.extend(self.push_join(channel, attempt));
            }
        }
        // The server ignores an `access_token` of `null`, so a cleared token
        // is replaced by the API key on the joined channels.
        if stored {
            let token = self.tokens.token().unwrap_or(&self.options.api_key).clone();
            effects.extend(self.push_access_token(&token));
        }
        effects
    }

    /// Rejoins `channel`, whose join the server refused for an expired
    /// token, with a token the callback returns after the refusal. A call in
    /// flight started before it, so another call follows that one.
    pub(super) fn rejoin_with_fresh_token(
        &mut self,
        channel: ChannelId,
        attempt: u32,
    ) -> Vec<Effect> {
        if let Some(record) = self.channels.get_mut(&channel) {
            record.has_refreshed_expired_token = true;
        }
        if !self.options.has_access_token_callback {
            return self.send_join(channel, attempt);
        }
        if self.is_fetching_token() {
            self.token_refetch_queued = true;
            return self.wait_for_token(channel, attempt);
        }
        let mut effects = self.wait_for_token(channel, attempt);
        effects.extend(self.refresh_access_token(true));
        effects
    }

    /// Parks join attempt `attempt` of `channel` until the callback call in
    /// flight returns.
    pub(super) fn wait_for_token(&mut self, channel: ChannelId, attempt: u32) -> Vec<Effect> {
        // The join after the token replaces any older join.
        if let Some(record) = self.channels.get_mut(&channel) {
            record.timed_out_join_ref = None;
        }
        self.set_phase(channel, Phase::RefreshingToken { attempt })
    }

    /// Asks the callback for a new token once the refresh timer fired.
    pub(super) fn token_refresh_timer_fired(&mut self) -> Vec<Effect> {
        self.token_refresh_scheduled = false;
        // A client that disconnected has no channel to keep alive.
        if !self.is_connected() {
            return Vec::new();
        }
        self.refresh_access_token(false)
    }

    /// Schedules the refresh the leeway before the token's `exp`, and never
    /// sooner than the refresh interval from now. Without a connection, a
    /// callback, or a token with an `exp`, there is nothing to schedule: the
    /// next join or heartbeat refreshes the token instead.
    pub(super) fn schedule_token_refresh(&mut self) -> Vec<Effect> {
        let due = self
            .tokens
            .refresh_delay(self.now.date, self.options.access_token_refresh_leeway);
        match due {
            Some(due) if self.options.has_access_token_callback && self.is_connected() => {
                self.token_refresh_scheduled = true;
                vec![Effect::Schedule(
                    TimerId::TokenRefresh,
                    due.max(self.options.access_token_refresh_interval),
                )]
            }
            _ => self.cancel_token_refresh(),
        }
    }

    /// Stops the refresh timer when it is scheduled.
    pub(super) fn cancel_token_refresh(&mut self) -> Vec<Effect> {
        if !self.token_refresh_scheduled {
            return Vec::new();
        }
        self.token_refresh_scheduled = false;
        vec![Effect::Cancel(TimerId::TokenRefresh)]
    }

    /// Sends `token` to every subscribed channel, and to every channel whose
    /// `phx_join` went out and that last sent another token. A channel that
    /// waits to join joins with the stored token.
    fn push_access_token(&mut self, token: &AccessToken) -> Vec<Effect> {
        if !self.is_connected() {
            return Vec::new();
        }
        let channels: Vec<_> = self.channels.keys().copied().collect();
        let mut effects = Vec::new();
        for channel in channels {
            let Some(record) = self.channels.get(&channel) else {
                continue;
            };
            let Some(join_ref) = record.current_join_ref().map(str::to_owned) else {
                continue;
            };
            let is_subscribed = matches!(record.phase, Phase::Subscribed { .. });
            // Compared with the last token sent, not the join's: the server
            // may hold a token pushed after the join.
            if !is_subscribed && record.sent_access_token.as_ref() == Some(token) {
                continue;
            }
            let wire_topic = record.wire_topic.clone();
            tracing::debug!(
                "Updating auth token for channel '{}'",
                super::topic(&wire_topic)
            );
            let ref_ = self.make_ref();
            if let Some(record) = self.channels.get_mut(&channel) {
                record.sent_access_token = Some(token.clone());
            }
            effects.push(Effect::Send(Message {
                join_ref: Some(join_ref),
                ref_: Some(ref_),
                topic: wire_topic,
                event: "access_token".to_owned(),
                payload: Map::from_iter([("access_token".to_owned(), Value::from(token.as_str()))]),
            }));
        }
        effects
    }
}
