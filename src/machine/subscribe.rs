//! The join of a channel, as supabase-swift's `RealtimeCore+Subscribe.swift`:
//! `phx_join`, its reply or its timeout, and the rejoins that follow.

use std::time::Duration;

use serde_json::{Map, Value, json};

use super::{
    AccessToken, ChannelId, ChannelRecord, Connection, Delivery, Effect, Event, Machine, Outcome,
    Phase, StreamId, TimerId, WaiterId, inbound,
};
use crate::{
    PostgresChangesOptions, RealtimeChannelConfiguration, RealtimeChannelEvent, RealtimeError,
    error::JoinRecovery, postgres_change::ServerPostgresBinding, protocol::Message,
};

/// The waits between join attempts after a timeout, a lost connection, or a
/// join error that may pass, as supabase-swift's `rejoinBackoff`. The last
/// step repeats.
const REJOIN_STEPS: [Duration; 4] = [
    Duration::from_secs(1),
    Duration::from_secs(2),
    Duration::from_secs(5),
    Duration::from_secs(10),
];

/// The wait before the next join attempt after the server applied a rate
/// limit, as supabase-swift's `rateLimitBackoff`.
const RATE_LIMIT_BACKOFF: Duration = Duration::from_secs(30);

/// The wait after join attempt `attempt` failed. Attempts below 1 count as 1.
pub(super) fn rejoin_delay(attempt: u32) -> Duration {
    let step = usize::try_from(attempt.max(1) - 1).unwrap_or(usize::MAX);
    REJOIN_STEPS[step.min(REJOIN_STEPS.len() - 1)]
}

/// The payload of a `phx_join`, as supabase-swift's `RealtimeJoinConfig`
/// encodes `configuration`, the Postgres changes `bindings` in order and
/// whether `presence` is on, and
/// `access_token` when a token is set, with the `postgres_changes_options`
/// of a channel that waits for its Postgres changes. The other options of
/// broadcast come with their issues.
fn join_payload(
    version: &str,
    configuration: &RealtimeChannelConfiguration,
    bindings: &[PostgresChangesOptions],
    presence: bool,
    access_token: Option<&AccessToken>,
) -> Map<String, Value> {
    let mut broadcast = json!({
        "ack": configuration.acknowledges_broadcasts,
        "self": configuration.receives_own_broadcasts,
        "replication_ready": false,
    });
    if let Some(replay) = &configuration.replay {
        broadcast["replay"] = replay.join_config();
    }
    let mut config = json!({
        "broadcast": broadcast,
        "presence": configuration.presence_join_config(presence),
        "postgres_changes": bindings
            .iter()
            .map(PostgresChangesOptions::join_config)
            .collect::<Vec<_>>(),
        "private": configuration.private,
    });
    if let Some(options) = configuration.postgres_changes_options() {
        config["postgres_changes_options"] = options;
    }
    let mut payload = Map::from_iter([
        ("config".to_owned(), config),
        ("version".to_owned(), Value::from(version)),
    ]);
    if let Some(token) = access_token {
        payload.insert("access_token".to_owned(), Value::from(token.as_str()));
    }
    payload
}

impl Machine {
    /// Starts a subscription, or joins the one in flight. A subscribed
    /// channel resumes the caller at once. A channel keeps the
    /// `configuration` of its first subscribe, and the Postgres changes
    /// `bindings` of its last, for its next joins. An open presence stream,
    /// `presence`, turns presence on for the joins of a new subscription.
    pub(super) fn subscribe(
        &mut self,
        channel: ChannelId,
        topic: &str,
        configuration: RealtimeChannelConfiguration,
        bindings: Vec<PostgresChangesOptions>,
        presence: bool,
        waiter: WaiterId,
    ) -> Vec<Effect> {
        if !self.registered.contains(&channel) {
            return vec![Effect::Resume(
                waiter,
                Outcome::Failure(RealtimeError::channel_removed()),
            )];
        }
        let mut effects = Vec::new();
        if self.idle_disconnect_pending {
            self.idle_disconnect_pending = false;
            effects.push(Effect::Cancel(TimerId::IdleDisconnect));
        }
        let is_stopped = self.is_stopped();
        let record = self
            .channels
            .entry(channel)
            .or_insert_with(|| ChannelRecord::new(topic, configuration));
        record.bindings = bindings;
        // A new subscription: its joins carry the presence flag of this
        // call, as its rejoins do.
        if let Phase::Unsubscribed | Phase::Failed(_) | Phase::Leaving { .. } = record.phase {
            record.presence_requested = presence;
        }
        effects.extend(match record.phase {
            Phase::Subscribed { .. } => {
                tracing::debug!("Subscribe no-op for channel '{topic}': already subscribed");
                vec![Effect::Resume(waiter, Outcome::Success)]
            }
            Phase::Unsubscribed | Phase::Failed(_) => {
                tracing::debug!("Subscribe requested for channel '{topic}'");
                record.subscribe_waiters.push(waiter);
                record.has_refreshed_expired_token = false;
                record.is_automatic_rejoin = false;
                self.send_join(channel, 1)
            }
            // After `disconnect` or a 4000 to 4999 close, no socket comes
            // until a connect.
            Phase::WaitingForSocket { .. } if is_stopped => {
                record.subscribe_waiters.push(waiter);
                self.transition_connection(Event::Connect { waiter: None })
            }
            // The attempt in flight, or the join after the leave, answers
            // this caller too.
            Phase::WaitingForSocket { .. }
            | Phase::RefreshingToken { .. }
            | Phase::Joining { .. }
            | Phase::WaitingToRetry { .. }
            | Phase::Leaving { .. } => {
                record.subscribe_waiters.push(waiter);
                Vec::new()
            }
        });
        effects
    }

    /// Ends the presence stream `stream` of `channel` when the channel does
    /// not accept it, with supabase-swift's warning. A channel that never
    /// subscribed accepts it.
    pub(super) fn presence_stream_opened(
        &self,
        channel: ChannelId,
        stream: StreamId,
    ) -> Vec<Effect> {
        let Some(record) = self.channels.get(&channel) else {
            return Vec::new();
        };
        if record.accepts_presence_stream() {
            return Vec::new();
        }
        tracing::warn!(
            "Cannot open \"presence\" streams for \"{}\" after `subscribe()`, because \
             presence is off for this channel. Open a presence stream before subscribing, \
             or set `presence_enabled(true)` in the channel configuration.",
            super::topic(&record.wire_topic)
        );
        vec![Effect::EndPresenceStream { channel, stream }]
    }

    /// Starts join attempt `attempt` of `channel`: sends `phx_join` on a
    /// connected socket, and waits for the socket otherwise. With an access
    /// token callback, the join first waits for a call in flight, or for a
    /// new call unless the last one is recent.
    pub(super) fn send_join(&mut self, channel: ChannelId, attempt: u32) -> Vec<Effect> {
        if self.is_connected() {
            let fetch = self.refresh_access_token(false);
            if !self.is_fetching_token() {
                return self.push_join(channel, attempt);
            }
            let mut effects = self.wait_for_token(channel, attempt);
            effects.extend(fetch);
            effects
        } else {
            self.wait_for_socket(channel, attempt)
        }
    }

    /// Sends the `phx_join` of attempt `attempt`, and starts its timeout.
    pub(super) fn push_join(&mut self, channel: ChannelId, attempt: u32) -> Vec<Effect> {
        let ref_ = self.make_ref();
        let Some(record) = self.channels.get_mut(&channel) else {
            return Vec::new();
        };
        record.timed_out_join_ref = None;
        // A new join starts clean: the reason the old one got does not fail
        // it.
        record.shutdown_error = None;
        record.sent_access_token = self.tokens.token().cloned();
        record.joined_bindings = record.bindings.clone();
        // A new join waits for its own first presence state.
        record.presence.wait_for_next_state();
        let topic = record.wire_topic.clone();
        tracing::debug!(
            "Sending phx_join for channel '{}' (ref: {ref_}, attempt: {attempt})",
            super::topic(&topic)
        );
        let payload = join_payload(
            &self.options.version,
            &record.configuration,
            &record.bindings,
            record.joins_with_presence(),
            self.tokens.token(),
        );
        let extra_join_timeout = record.configuration.extra_join_timeout(&record.bindings);
        let mut effects = self.set_phase(
            channel,
            Phase::Joining {
                ref_: ref_.clone(),
                attempt,
            },
        );
        effects.push(Effect::Send(Message {
            join_ref: Some(ref_.clone()),
            ref_: Some(ref_.clone()),
            topic,
            event: "phx_join".to_owned(),
            payload,
        }));
        effects.push(Effect::Schedule(
            TimerId::JoinTimeout { channel, ref_ },
            // A wait the caller sets may be as long as `Duration::MAX`.
            self.options.timeout.saturating_add(extra_join_timeout),
        ));
        effects
    }

    /// Parks join attempt `attempt` until the socket opens, and connects
    /// when no attempt is in flight.
    fn wait_for_socket(&mut self, channel: ChannelId, attempt: u32) -> Vec<Effect> {
        // The join on the new socket replaces the join that timed out.
        if let Some(record) = self.channels.get_mut(&channel) {
            record.timed_out_join_ref = None;
        }
        let mut effects = self.set_phase(channel, Phase::WaitingForSocket { attempt });
        if let Connection::Disconnected(_) | Connection::Reconnecting { .. } = self.connection {
            effects.extend(self.transition_connection(Event::Connect { waiter: None }));
        }
        effects
    }

    /// Moves on the channels that wait for the socket once a connect attempt
    /// ended. They join on an open socket. When the client gives up, an error
    /// a retry cannot fix fails them, and any other makes them wait and try
    /// again.
    pub(super) fn connect_attempt_ended(&mut self) -> Vec<Effect> {
        let mut effects = Vec::new();
        let waiting: Vec<_> = self
            .channels
            .iter()
            .filter_map(|(channel, record)| match record.phase {
                Phase::WaitingForSocket { attempt } => Some((*channel, attempt)),
                _ => None,
            })
            .collect();
        for (channel, attempt) in waiting {
            match &self.connection {
                Connection::Connected(_) => effects.extend(self.send_join(channel, attempt)),
                Connection::Disconnected(Some(error)) if !error.is_retryable() => {
                    let error = error.clone();
                    effects.extend(self.fail_subscribe(channel, error));
                }
                Connection::Disconnected(Some(_)) => effects.extend(self.wait_to_rejoin(
                    channel,
                    attempt,
                    rejoin_delay(attempt),
                    RealtimeError::not_connected(),
                )),
                Connection::Disconnected(None)
                | Connection::Connecting { .. }
                | Connection::Reconnecting { .. } => {}
            }
        }
        effects
    }

    /// Applies a reply to the join in flight, a late `ok` to the join that
    /// timed out, or an `ok` to the join a `system` ok confirmed, on the
    /// channel of that join. Any other reply is left alone.
    pub(super) fn receive_join_reply(&mut self, message: &Message) -> Vec<Effect> {
        let join_ref = message.join_ref.as_deref().or(message.ref_.as_deref());
        let (Some(channel), Some(ref_)) = (self.route(message, join_ref), message.ref_.as_deref())
        else {
            return Vec::new();
        };
        let Some(record) = self.channels.get(&channel) else {
            return Vec::new();
        };
        let status = inbound::reply_status(message);
        match &record.phase {
            Phase::Joining {
                ref_: joining,
                attempt,
            } if joining == ref_ => {
                let attempt = *attempt;
                self.receive_reply(message, ref_, attempt, channel)
            }
            Phase::WaitingToRetry { attempt, .. }
                if record.timed_out_join_ref.as_deref() == Some(ref_) && status == Some("ok") =>
            {
                let attempt = *attempt;
                tracing::debug!(
                    "Late join reply for channel '{}' during the rejoin backoff",
                    super::topic(&record.wire_topic)
                );
                let mut effects = self.accept_join(channel, ref_, attempt, message);
                effects.push(Effect::Cancel(TimerId::Rejoin { channel }));
                effects
            }
            // A `system` ok confirmed the join before its reply: the reply
            // still brings the bindings the server echoed.
            Phase::Subscribed { join_ref } if join_ref == ref_ && status == Some("ok") => {
                if let Ok(Some(changes)) = server_changes(message) {
                    if let Some(record) = self.channels.get_mut(&channel) {
                        record.server_changes = changes;
                    }
                }
                Vec::new()
            }
            _ => Vec::new(),
        }
    }

    /// Applies the reply `message` to the join `ref_` in flight: `ok`
    /// confirms it, and `error` fails the attempt with the server's reason.
    fn receive_reply(
        &mut self,
        message: &Message,
        ref_: &str,
        attempt: u32,
        channel: ChannelId,
    ) -> Vec<Effect> {
        let mut effects = match inbound::reply_status(message) {
            Some("ok") => self.accept_join(channel, ref_, attempt, message),
            Some("error") => {
                tracing::debug!(
                    "Server refused the join for channel '{}' (ref: {ref_})",
                    super::topic(&message.topic)
                );
                let reason = inbound::reply_reason(message, "the server rejected the join");
                self.join_attempt_failed(channel, attempt, RealtimeError::join_error(&reason))
            }
            _ => return Vec::new(),
        };
        effects.push(Effect::Cancel(TimerId::JoinTimeout {
            channel,
            ref_: ref_.to_owned(),
        }));
        effects
    }

    /// Fails join attempt `attempt` of `channel` when its `ref_` had no reply
    /// in time, and waits to rejoin.
    pub(super) fn join_timed_out(&mut self, channel: ChannelId, ref_: &str) -> Vec<Effect> {
        let Some(record) = self.channels.get_mut(&channel) else {
            return Vec::new();
        };
        let Phase::Joining {
            ref_: joining,
            attempt,
        } = &record.phase
        else {
            return Vec::new();
        };
        if joining != ref_ {
            return Vec::new();
        }
        let attempt = *attempt;
        tracing::debug!(
            "Subscribe attempt {attempt} timed out for channel '{}'",
            super::topic(&record.wire_topic)
        );
        record.timed_out_join_ref = Some(ref_.to_owned());
        self.wait_to_rejoin(
            channel,
            attempt,
            rejoin_delay(attempt),
            RealtimeError::join_timeout(),
        )
    }

    /// Starts the next join attempt of `channel` once its wait is over.
    pub(super) fn rejoin_timer_fired(&mut self, channel: ChannelId) -> Vec<Effect> {
        let Some(Phase::WaitingToRetry { attempt, .. }) =
            self.channels.get(&channel).map(|record| &record.phase)
        else {
            return Vec::new();
        };
        let attempt = *attempt;
        self.send_join(channel, attempt + 1)
    }

    /// Applies an `ok` to the join attempt `attempt` with `ref_` of
    /// `channel`, as supabase-swift's `joinAccepted`: keeps the bindings the
    /// server echoed in `message`, then confirms the join. A reply whose
    /// `postgres_changes` is not a list fails the attempt.
    fn accept_join(
        &mut self,
        channel: ChannelId,
        ref_: &str,
        attempt: u32,
        message: &Message,
    ) -> Vec<Effect> {
        match server_changes(message) {
            Ok(Some(changes)) => {
                if let Some(record) = self.channels.get_mut(&channel) {
                    record.server_changes = changes;
                }
            }
            Ok(None) => {}
            Err(error) => return self.join_attempt_failed(channel, attempt, error),
        }
        self.confirm_join(channel, ref_)
    }

    /// Confirms the join `ref_` of `channel`: its callers resume, and it is
    /// subscribed.
    fn confirm_join(&mut self, channel: ChannelId, ref_: &str) -> Vec<Effect> {
        let Some(record) = self.channels.get_mut(&channel) else {
            return Vec::new();
        };
        tracing::debug!(
            "Server confirmed subscribe for channel '{}'",
            super::topic(&record.wire_topic)
        );
        record.timed_out_join_ref = None;
        record.has_refreshed_expired_token = false;
        let mut effects: Vec<_> = record
            .subscribe_waiters
            .drain(..)
            .map(|waiter| Effect::Resume(waiter, Outcome::Success))
            .collect();
        effects.extend(self.set_phase(
            channel,
            Phase::Subscribed {
                join_ref: ref_.to_owned(),
            },
        ));
        // A binding added while the join was in flight is not in it yet.
        effects.extend(self.rejoin_if_bindings_changed(channel));
        effects
    }

    /// Applies a `system` message, the server's report on the join's
    /// Postgres changes, as supabase-swift's `receiveSystem`: an `ok` for
    /// the current join confirms it when its reply has not come yet, and
    /// tells the channel's event streams that the changes are ready. A
    /// Postgres changes error only tells those streams, with the server's
    /// reason: the channel stays as it is.
    ///
    /// The server sends a `system` extension error right before it stops
    /// the channel, as on the tenant's events-per-second limit
    /// (`shutdown_response/2` in Realtime's `realtime_channel.ex`). The
    /// channel keeps the reason for the `phx_close` that follows.
    ///
    /// The message goes to the channel its `join_ref` names, or to the live
    /// channel of its topic when it has none.
    pub(super) fn receive_system(&mut self, message: &Message) -> Vec<Effect> {
        let Some(channel) = self.route(message, message.join_ref.as_deref()) else {
            return Vec::new();
        };
        let Some(record) = self.channels.get(&channel) else {
            return Vec::new();
        };
        let extension = message.payload.get("extension").and_then(Value::as_str);
        let is_for_current_join =
            message.join_ref.is_none() || message.join_ref.as_deref() == record.current_join_ref();
        match inbound::reply_status(message) {
            Some("ok") if is_for_current_join => {
                let mut effects = self.confirm_join_by_system(channel);
                if extension == Some("postgres_changes") {
                    effects.push(Effect::Deliver(
                        channel,
                        Delivery::Event(RealtimeChannelEvent::PostgresChangesReady),
                    ));
                }
                effects
            }
            // A message without `join_ref` counts only while the channel
            // has a join.
            Some("error")
                if extension == Some("system")
                    && is_for_current_join
                    && record.current_join_ref().is_some() =>
            {
                tracing::error!(
                    "Server is shutting down channel '{}'",
                    super::topic(&record.wire_topic)
                );
                let reason = system_reason(message);
                if let Some(record) = self.channels.get_mut(&channel) {
                    record.shutdown_error = Some(RealtimeError::channel_closed(&reason));
                }
                Vec::new()
            }
            Some("error") if extension == Some("postgres_changes") => {
                // The join stands, so broadcasts keep working.
                tracing::error!(
                    "Channel '{}' reported an error",
                    super::topic(&record.wire_topic)
                );
                vec![Effect::Deliver(
                    channel,
                    Delivery::Event(RealtimeChannelEvent::PostgresChangesFailed(system_reason(
                        message,
                    ))),
                )]
            }
            _ => Vec::new(),
        }
    }

    /// Confirms the current join of `channel` on a `system` ok, which may
    /// come before the join reply, and stops the timer of its phase, as
    /// supabase-swift's `confirmJoinBySystem`: the join in flight and its
    /// timeout, or the join that timed out and the wait to rejoin. A
    /// subscribed channel stays as it is.
    fn confirm_join_by_system(&mut self, channel: ChannelId) -> Vec<Effect> {
        let Some(record) = self.channels.get(&channel) else {
            return Vec::new();
        };
        let (ref_, timer) = match &record.phase {
            Phase::Joining { ref_, .. } => (
                ref_.clone(),
                TimerId::JoinTimeout {
                    channel,
                    ref_: ref_.clone(),
                },
            ),
            Phase::WaitingToRetry { .. } => match &record.timed_out_join_ref {
                Some(ref_) => (ref_.clone(), TimerId::Rejoin { channel }),
                None => return Vec::new(),
            },
            _ => return Vec::new(),
        };
        let mut effects = self.confirm_join(channel, &ref_);
        effects.push(Effect::Cancel(timer));
        effects
    }

    /// Keeps `bindings` as the Postgres changes streams of `channel`, for
    /// its next joins, as supabase-swift's `bindingsChanged`, and rejoins a
    /// subscribed channel with a new one.
    pub(super) fn bindings_changed(
        &mut self,
        channel: ChannelId,
        bindings: Vec<PostgresChangesOptions>,
    ) -> Vec<Effect> {
        let Some(record) = self.channels.get_mut(&channel) else {
            return Vec::new();
        };
        record.bindings = bindings;
        self.rejoin_if_bindings_changed(channel)
    }

    /// Rejoins a subscribed channel when it has a binding its join did not
    /// carry, so the server sends those changes too, as supabase-swift's
    /// `rejoinIfBindingsChanged`. A removed binding never rejoins, and a
    /// binding of every event does not stand for one of a narrower event.
    ///
    /// The channel leaves the old join and joins again with every binding.
    /// It is [`RealtimeChannelStatus::Subscribing`](crate::RealtimeChannelStatus::Subscribing)
    /// until the new join is confirmed.
    fn rejoin_if_bindings_changed(&mut self, channel: ChannelId) -> Vec<Effect> {
        let Some(record) = self.channels.get_mut(&channel) else {
            return Vec::new();
        };
        let Phase::Subscribed { join_ref } = &record.phase else {
            return Vec::new();
        };
        if record
            .bindings
            .iter()
            .all(|binding| record.joined_bindings.contains(binding))
        {
            return Vec::new();
        }
        let join_ref = join_ref.clone();
        tracing::debug!(
            "Rejoining channel '{}' to add Postgres changes bindings",
            super::topic(&record.wire_topic)
        );
        record.is_automatic_rejoin = true;
        let mut effects = self.send_leave(channel, &join_ref);
        effects.extend(self.send_join(channel, 1));
        effects
    }

    /// Decides what follows a join attempt that failed with `error`: wait and
    /// rejoin, or fail the subscribe. The first expired token of a run
    /// rejoins at once with a fresh one; the next fails the subscribe.
    pub(super) fn join_attempt_failed(
        &mut self,
        channel: ChannelId,
        attempt: u32,
        error: RealtimeError,
    ) -> Vec<Effect> {
        let Some(record) = self.channels.get(&channel) else {
            return Vec::new();
        };
        let has_refreshed = record.has_refreshed_expired_token;
        let topic = super::topic(&record.wire_topic).to_owned();
        match error.join_recovery() {
            JoinRecovery::RefreshToken if !has_refreshed => {
                tracing::debug!("Token expired for channel '{topic}', rejoining with a fresh one");
                self.rejoin_with_fresh_token(channel, attempt + 1)
            }
            JoinRecovery::Fail | JoinRecovery::RefreshToken => {
                tracing::error!(
                    "Failed to subscribe to channel '{topic}': {}",
                    error.log_summary()
                );
                self.fail_subscribe(channel, error)
            }
            JoinRecovery::BackOff => {
                self.wait_to_rejoin(channel, attempt, RATE_LIMIT_BACKOFF, error)
            }
            JoinRecovery::Retry => {
                self.wait_to_rejoin(channel, attempt, rejoin_delay(attempt), error)
            }
        }
    }

    /// Waits `delay` before the join attempt after `attempt`.
    fn wait_to_rejoin(
        &mut self,
        channel: ChannelId,
        attempt: u32,
        delay: Duration,
        last_error: RealtimeError,
    ) -> Vec<Effect> {
        // Another failure ends the run of expired-token refusals.
        if let Some(record) = self.channels.get_mut(&channel) {
            tracing::debug!(
                "Retrying subscribe for '{}' in {delay:?}",
                super::topic(&record.wire_topic)
            );
            record.has_refreshed_expired_token = false;
        }
        let mut effects = self.set_phase(
            channel,
            Phase::WaitingToRetry {
                attempt,
                retry_in: delay,
                last_error,
            },
        );
        effects.push(Effect::Schedule(TimerId::Rejoin { channel }, delay));
        effects
    }

    /// Ends the subscribe of `channel` for good: every caller waiting for it
    /// fails with `error`.
    pub(super) fn fail_subscribe(
        &mut self,
        channel: ChannelId,
        error: RealtimeError,
    ) -> Vec<Effect> {
        let Some(record) = self.channels.get_mut(&channel) else {
            return Vec::new();
        };
        record.timed_out_join_ref = None;
        let mut effects: Vec<_> = record
            .subscribe_waiters
            .drain(..)
            .map(|waiter| Effect::Resume(waiter, Outcome::Failure(error.clone())))
            .collect();
        effects.extend(self.set_phase(channel, Phase::Failed(error)));
        effects
    }

    /// Moves `channel` to `phase`, and publishes its status when the status
    /// changed.
    pub(super) fn set_phase(&mut self, channel: ChannelId, phase: Phase) -> Vec<Effect> {
        let Some(record) = self.channels.get_mut(&channel) else {
            return Vec::new();
        };
        let previous = std::mem::replace(&mut record.phase, phase);
        tracing::debug!(
            "Channel '{}': {} → {}",
            super::topic(&record.wire_topic),
            super::case_name(&previous),
            super::case_name(&record.phase)
        );
        let status = record.phase.status();
        if status == previous.status() {
            return Vec::new();
        }
        vec![Effect::PublishChannelStatus(channel, status)]
    }
}

/// The bindings the server echoed in the join reply `message`, with their
/// ids, as supabase-swift's `serverChanges(in:)`: `None` when the reply has
/// no `postgres_changes`. An entry that does not decode is skipped with a
/// warning; a `postgres_changes` that is not a list fails.
fn server_changes(message: &Message) -> Result<Option<Vec<ServerPostgresBinding>>, RealtimeError> {
    let Some(echoed) = message
        .payload
        .get("response")
        .and_then(Value::as_object)
        .and_then(|response| response.get("postgres_changes"))
    else {
        return Ok(None);
    };
    let entries = echoed
        .as_array()
        .ok_or_else(RealtimeError::unreadable_join_reply)?;
    let bindings: Vec<_> = entries
        .iter()
        .filter_map(ServerPostgresBinding::from_reply)
        .collect();
    if bindings.len() < entries.len() {
        tracing::warn!(
            "Skipped {} unreadable Postgres bindings in a join reply",
            entries.len() - bindings.len()
        );
    }
    Ok(Some(bindings))
}

/// The reason a `system` message gives: its `message`, or else its whole
/// payload as JSON text, as supabase-swift's `receiveSystem`.
fn system_reason(message: &Message) -> String {
    message
        .payload
        .get("message")
        .and_then(Value::as_str)
        .map_or_else(
            || Value::Object(message.payload.clone()).to_string(),
            str::to_owned,
        )
}
