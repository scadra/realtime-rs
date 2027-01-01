//! The end of a join, as supabase-swift's `RealtimeCore+Leave.swift`:
//! `unsubscribe`, `remove_channel`, the server's `phx_close` and
//! `phx_error`, a socket that went away, and a disconnect.

use serde_json::Map;

use super::{
    ChannelId, Connection, Delivery, Effect, Event, Machine, Outcome, Phase, TimerId, WaiterId,
};
use crate::{RealtimeError, protocol::Message};

impl Machine {
    /// Leaves the channel for `waiter`. A subscribed channel sends
    /// `phx_leave` and waits, bounded by the timeout, for the server's
    /// `phx_close`. Any other channel ends its join at once.
    pub(super) fn unsubscribe(&mut self, channel: ChannelId, waiter: WaiterId) -> Vec<Effect> {
        self.leave(channel, Some(waiter), false)
    }

    /// Removes the channel: as [`Machine::unsubscribe`], but a subscribe in
    /// flight and the pushes waiting for a reply fail with
    /// [`ErrorKind::ChannelRemoved`](crate::ErrorKind::ChannelRemoved), and
    /// a join in flight on an open socket leaves too. The channel is then
    /// finished and dropped, once the leave ends or at once when no leave is
    /// in flight.
    pub(super) fn remove_channel(&mut self, channel: ChannelId, waiter: WaiterId) -> Vec<Effect> {
        self.registered.remove(&channel);
        let Some(record) = self.channels.get_mut(&channel) else {
            let mut effects = vec![Effect::Resume(waiter, Outcome::Success)];
            effects.extend(self.disconnect_if_no_channels());
            return effects;
        };
        record.is_removing = true;
        let mut effects = self.fail_pending_pushes(channel, &RealtimeError::channel_removed());
        effects.extend(self.leave(channel, Some(waiter), true));
        if !matches!(
            self.channels.get(&channel).map(|record| &record.phase),
            Some(Phase::Leaving { .. })
        ) {
            effects.extend(self.drop_channel(channel));
            effects.extend(self.disconnect_if_no_channels());
        }
        effects
    }

    /// Leaves the channel for `waiter`, or for no caller when a join rolls
    /// back. `removing` leaves for [`Machine::remove_channel`]. The presence
    /// state empties, and every entry it held is delivered as a leave.
    fn leave(
        &mut self,
        channel: ChannelId,
        waiter: Option<WaiterId>,
        removing: bool,
    ) -> Vec<Effect> {
        let done: Vec<_> = waiter
            .map(|waiter| Effect::Resume(waiter, Outcome::Success))
            .into_iter()
            .collect();
        let subscribers = if removing {
            Outcome::Failure(RealtimeError::channel_removed())
        } else {
            Outcome::Cancelled
        };
        let pushes = if removing {
            RealtimeError::channel_removed()
        } else {
            RealtimeError::not_subscribed()
        };
        let is_connected = self.is_connected();
        let Some(record) = self.channels.get_mut(&channel) else {
            return done;
        };
        // A later subscribe is a new subscription, not a rejoin.
        record.is_automatic_rejoin = false;
        let cleared = record.presence.clear();
        let mut effects = Vec::new();
        if !cleared.is_empty() {
            effects.push(Effect::Deliver(
                channel,
                Delivery::Presence {
                    change: cleared,
                    state: record.presence.state().clone(),
                },
            ));
        }
        let topic = super::topic(&record.wire_topic).to_owned();
        effects.extend(match record.phase.clone() {
            Phase::Unsubscribed => {
                tracing::debug!("Unsubscribe no-op for channel '{topic}': already unsubscribed");
                done
            }
            Phase::Failed(_) => {
                let mut effects = self.set_phase(channel, Phase::Unsubscribed);
                effects.extend(done);
                effects
            }
            // This caller wants the channel to stay unsubscribed.
            Phase::Leaving { .. } => {
                record.leave_waiters.extend(waiter);
                record
                    .subscribe_waiters
                    .drain(..)
                    .map(|waiter| Effect::Resume(waiter, subscribers.clone()))
                    .collect()
            }
            // A join in flight leaves only for `remove_channel`: the server
            // has the join, so it answers the leave, and the channel must not
            // outlive it.
            Phase::Subscribed { join_ref } | Phase::Joining { ref_: join_ref, .. }
                if is_connected
                    && (removing || matches!(record.phase, Phase::Subscribed { .. })) =>
            {
                record.leave_waiters.extend(waiter);
                let is_joining = matches!(record.phase, Phase::Joining { .. });
                let wire_topic = record.wire_topic.clone();
                let leave_ref = self.make_ref();
                tracing::debug!(
                    "Leaving channel '{topic}' (join_ref: {join_ref}, ref: {leave_ref})"
                );
                let mut effects = vec![Effect::Send(leave_message(
                    wire_topic, &join_ref, &leave_ref,
                ))];
                let leaving = Phase::Leaving {
                    join_ref,
                    leave_ref: leave_ref.clone(),
                };
                if is_joining {
                    effects.extend(self.end_join(channel, subscribers, &pushes, leaving));
                } else {
                    effects.extend(self.set_phase(channel, leaving));
                }
                effects.push(Effect::Schedule(
                    TimerId::LeaveTimeout {
                        channel,
                        ref_: leave_ref,
                    },
                    self.options.timeout,
                ));
                effects
            }
            // The server may not know the join, or the socket is gone, so
            // `phx_close` may never come: leave without waiting.
            Phase::Subscribed { .. }
            | Phase::WaitingForSocket { .. }
            | Phase::RefreshingToken { .. }
            | Phase::Joining { .. }
            | Phase::WaitingToRetry { .. } => {
                tracing::debug!("Unsubscribing channel '{topic}' without waiting for the server");
                let join_ref = record.current_join_ref().map(str::to_owned);
                let mut effects = join_ref
                    .map(|join_ref| self.send_leave(channel, &join_ref))
                    .unwrap_or_default();
                effects.extend(self.end_join(channel, subscribers, &pushes, Phase::Unsubscribed));
                effects.extend(done);
                effects
            }
        });
        effects
    }

    /// Forgets the record of `channel` and finishes its streams.
    fn drop_channel(&mut self, channel: ChannelId) -> Vec<Effect> {
        self.channels.remove(&channel);
        self.registered.remove(&channel);
        vec![Effect::FinishChannel(channel)]
    }

    /// Once no channel is left, disconnects at once when
    /// [`Options::disconnect_on_empty_channels_after`](super::Options::disconnect_on_empty_channels_after)
    /// is zero, and schedules the disconnect otherwise. A channel the client
    /// created and did not remove counts, even with no record.
    fn disconnect_if_no_channels(&mut self) -> Vec<Effect> {
        if !self.channels.is_empty() || !self.registered.is_empty() {
            return Vec::new();
        }
        let after = self.options.disconnect_on_empty_channels_after;
        if after.is_zero() {
            return self.transition_connection(Event::DisconnectRequested {
                code: None,
                reason: None,
            });
        }
        if let Connection::Disconnected(_) = self.connection {
            return Vec::new();
        }
        self.idle_disconnect_pending = true;
        vec![Effect::Schedule(TimerId::IdleDisconnect, after)]
    }

    /// Rolls back the join in flight once no subscribe caller waits for it,
    /// as `unsubscribe` does. A rejoin the client started goes on, and a
    /// leave has nothing to roll back.
    pub(super) fn roll_back_join_without_callers(&mut self, channel: ChannelId) -> Vec<Effect> {
        let Some(record) = self.channels.get(&channel) else {
            return Vec::new();
        };
        if !record.subscribe_waiters.is_empty() || record.is_automatic_rejoin {
            return Vec::new();
        }
        match record.phase {
            Phase::WaitingForSocket { .. }
            | Phase::RefreshingToken { .. }
            | Phase::Joining { .. }
            | Phase::WaitingToRetry { .. } => {
                tracing::debug!(
                    "Rolling back the join of channel '{}': its last subscribe was cancelled",
                    super::topic(&record.wire_topic)
                );
                self.leave(channel, None, false)
            }
            Phase::Unsubscribed
            | Phase::Subscribed { .. }
            | Phase::Leaving { .. }
            | Phase::Failed(_) => Vec::new(),
        }
    }

    /// Ends the leave `ref_` of `channel`, which had no `phx_close` in time.
    pub(super) fn leave_timed_out(&mut self, channel: ChannelId, ref_: &str) -> Vec<Effect> {
        match self.channels.get(&channel).map(|record| &record.phase) {
            Some(Phase::Leaving { leave_ref, .. }) if leave_ref == ref_ => {
                if let Some(record) = self.channels.get(&channel) {
                    tracing::debug!(
                        "Leave timed out for channel '{}'",
                        super::topic(&record.wire_topic)
                    );
                }
                self.leave_ended(channel, &RealtimeError::not_subscribed(), false)
            }
            _ => Vec::new(),
        }
    }

    /// Ends the leave in flight: its callers return, the pushes waiting for
    /// a reply fail with `pushes`, and the channel is unsubscribed. A
    /// subscribe that came during the leave then joins again; a removed
    /// channel is dropped instead. `cancel_timer` stops the leave timeout.
    fn leave_ended(
        &mut self,
        channel: ChannelId,
        pushes: &RealtimeError,
        cancel_timer: bool,
    ) -> Vec<Effect> {
        let Some(record) = self.channels.get_mut(&channel) else {
            return Vec::new();
        };
        let Phase::Leaving { leave_ref, .. } = &record.phase else {
            return Vec::new();
        };
        let timer = TimerId::LeaveTimeout {
            channel,
            ref_: leave_ref.clone(),
        };
        let rejoins = !record.subscribe_waiters.is_empty();
        let is_removing = record.is_removing;
        let mut effects: Vec<_> = record
            .leave_waiters
            .drain(..)
            .map(|waiter| Effect::Resume(waiter, Outcome::Success))
            .collect();
        effects.extend(self.fail_pending_pushes(channel, pushes));
        effects.extend(self.set_phase(channel, Phase::Unsubscribed));
        if cancel_timer {
            effects.push(Effect::Cancel(timer));
        }
        if is_removing {
            effects.extend(self.drop_channel(channel));
            effects.extend(self.disconnect_if_no_channels());
        } else if rejoins {
            effects.extend(self.send_join(channel, 1));
        }
        effects
    }

    /// Sends `phx_leave` for the join `join_ref` on a connected socket.
    pub(super) fn send_leave(&mut self, channel: ChannelId, join_ref: &str) -> Vec<Effect> {
        if !self.is_connected() {
            return Vec::new();
        }
        let Some(wire_topic) = self.channels.get(&channel).map(|r| r.wire_topic.clone()) else {
            return Vec::new();
        };
        let ref_ = self.make_ref();
        vec![Effect::Send(leave_message(wire_topic, join_ref, &ref_))]
    }

    /// Applies `phx_close` for the current join of its channel, as
    /// `end_join_closed_by_server` says, with the reason of the `system`
    /// error that came before it, if any. Unless it answers a leave, it also
    /// finishes the channel and drops it, as supabase-swift does.
    pub(super) fn receive_close(&mut self, message: &Message) -> Vec<Effect> {
        let Some(channel) = self.route(message, message.join_ref.as_deref()) else {
            return Vec::new();
        };
        tracing::debug!("Server closed channel '{}'", super::topic(&message.topic));
        let is_leaving = matches!(
            self.channels.get(&channel).map(|record| &record.phase),
            Some(Phase::Leaving { .. })
        );
        let shutdown = self
            .channels
            .get(&channel)
            .and_then(|record| record.shutdown_error.clone());
        let mut effects = self.end_join_closed_by_server(channel, shutdown);
        // The answer to `phx_leave`: the channel stays, so it can subscribe
        // again.
        if !is_leaving {
            effects.extend(self.drop_channel(channel));
        }
        effects
    }

    /// Applies `phx_error` for the current join of its channel, as
    /// supabase-js does: the server lost the join, so a subscribed channel or
    /// a join in flight waits and joins again, and the pushes waiting for a
    /// reply fail with
    /// [`ErrorKind::ChannelError`](crate::ErrorKind::ChannelError).
    pub(super) fn receive_channel_error(&mut self, message: &Message) -> Vec<Effect> {
        let Some(channel) = self.route(message, message.join_ref.as_deref()) else {
            return Vec::new();
        };
        tracing::debug!(
            "Server reported an error on channel '{}'",
            super::topic(&message.topic)
        );
        let Some(record) = self.channels.get_mut(&channel) else {
            return Vec::new();
        };
        let attempt = match record.phase {
            // The lost join counts as attempt 1.
            Phase::Subscribed { .. } => {
                record.is_automatic_rejoin = true;
                1
            }
            Phase::Joining { attempt, .. } => attempt,
            // The join that timed out is gone; the wait for the next attempt
            // goes on.
            Phase::WaitingToRetry { .. } => {
                record.timed_out_join_ref = None;
                return Vec::new();
            }
            // No join is on the server yet.
            Phase::WaitingForSocket { .. } | Phase::RefreshingToken { .. } => return Vec::new(),
            Phase::Unsubscribed | Phase::Leaving { .. } | Phase::Failed(_) => {
                return self.end_join_closed_by_server(channel, None);
            }
        };
        let timer = record.phase.timer(channel);
        let mut effects = self.fail_pending_pushes(channel, &RealtimeError::channel_error());
        effects.extend(self.join_attempt_failed(channel, attempt, RealtimeError::channel_error()));
        effects.extend(timer.map(Effect::Cancel));
        effects
    }

    /// Ends the join that the server closed: a leave is over, and any other
    /// join ends.
    ///
    /// `shutdown` is the error of the server's `system` error on the
    /// current join: the server shut the channel down, so the channel fails
    /// with the server's reason, and so do its subscribe callers and pushes.
    /// Without one, a join in flight fails with `ChannelClosedByServer`, and
    /// a subscribed channel is unsubscribed. The pushes waiting for a reply
    /// fail with `ChannelClosedByServer` too.
    fn end_join_closed_by_server(
        &mut self,
        channel: ChannelId,
        shutdown: Option<RealtimeError>,
    ) -> Vec<Effect> {
        let Some(record) = self.channels.get(&channel) else {
            return Vec::new();
        };
        match record.phase {
            Phase::Leaving { .. } => {
                self.leave_ended(channel, &RealtimeError::channel_closed_by_server(), true)
            }
            Phase::WaitingForSocket { .. }
            | Phase::RefreshingToken { .. }
            | Phase::Joining { .. }
            | Phase::WaitingToRetry { .. } => {
                let error = shutdown.unwrap_or_else(RealtimeError::channel_closed_by_server);
                self.end_join(
                    channel,
                    Outcome::Failure(error.clone()),
                    &error,
                    Phase::Failed(error.clone()),
                )
            }
            Phase::Subscribed { .. } | Phase::Failed(_) => match shutdown {
                Some(error) => self.end_join(
                    channel,
                    Outcome::Failure(error.clone()),
                    &error,
                    Phase::Failed(error.clone()),
                ),
                None => self.end_join(
                    channel,
                    Outcome::Cancelled,
                    &RealtimeError::channel_closed_by_server(),
                    Phase::Unsubscribed,
                ),
            },
            Phase::Unsubscribed => Vec::new(),
        }
    }

    /// Runs a socket close or failure through the connection table. When it
    /// ends the connection, every channel loses its join and waits for the
    /// next socket.
    pub(super) fn socket_went_away(&mut self, event: Event) -> Vec<Effect> {
        if !self.is_connected() {
            return self.transition_connection(event);
        }
        let mut effects = self.transition_connection(event);
        effects.extend(self.channels_lost_socket());
        effects.extend(self.fail_subscribes_if_stopped());
        effects
    }

    /// Fails the subscribes that wait for a socket when the client does not
    /// reconnect on its own, as after a 4000 to 4999 close. A channel with no
    /// caller keeps waiting, so the next connect rejoins it.
    fn fail_subscribes_if_stopped(&mut self) -> Vec<Effect> {
        let Connection::Disconnected(Some(error)) = &self.connection else {
            return Vec::new();
        };
        let error = error.clone();
        let stopped: Vec<_> = self
            .channels
            .iter()
            .filter(|(_, record)| {
                matches!(record.phase, Phase::WaitingForSocket { .. })
                    && !record.subscribe_waiters.is_empty()
            })
            .map(|(channel, _)| *channel)
            .collect();
        stopped
            .into_iter()
            .flat_map(|channel| self.fail_subscribe(channel, error.clone()))
            .collect()
    }

    /// Moves the channels on once the socket went away without a
    /// `disconnect`: a join in flight, waiting for a token or to retry, and a
    /// subscribed channel, wait for the next socket, which joins them once, and a leave
    /// is over. A push waiting for a reply fails with
    /// [`ErrorKind::NotConnected`](crate::ErrorKind::NotConnected).
    fn channels_lost_socket(&mut self) -> Vec<Effect> {
        let channels: Vec<_> = self.channels.keys().copied().collect();
        let mut effects = Vec::new();
        let not_connected = RealtimeError::not_connected();
        for channel in channels {
            if matches!(
                self.channels.get(&channel).map(|record| &record.phase),
                Some(Phase::Leaving { .. })
            ) {
                effects.extend(self.leave_ended(channel, &not_connected, true));
                continue;
            }
            effects.extend(self.fail_pending_pushes(channel, &not_connected));
            let Some(record) = self.channels.get_mut(&channel) else {
                continue;
            };
            let attempt = match record.phase {
                Phase::Joining { attempt, .. } | Phase::RefreshingToken { attempt } => attempt,
                Phase::WaitingToRetry { attempt, .. } => attempt + 1,
                Phase::Subscribed { .. } => {
                    record.is_automatic_rejoin = true;
                    1
                }
                Phase::Unsubscribed
                | Phase::WaitingForSocket { .. }
                | Phase::Leaving { .. }
                | Phase::Failed(_) => continue,
            };
            effects.extend(self.wait_for_next_socket(channel, attempt));
        }
        effects
    }

    /// Parks join attempt `attempt` of `channel` until the next socket, and
    /// stops the timer of its old phase.
    fn wait_for_next_socket(&mut self, channel: ChannelId, attempt: u32) -> Vec<Effect> {
        let Some(record) = self.channels.get_mut(&channel) else {
            return Vec::new();
        };
        record.timed_out_join_ref = None;
        record.has_refreshed_expired_token = false;
        let timer = record.phase.timer(channel);
        let mut effects = self.set_phase(channel, Phase::WaitingForSocket { attempt });
        effects.extend(timer.map(Effect::Cancel));
        effects
    }

    /// Ends every join after `disconnect`. A subscribed channel, and a
    /// channel the client rejoins on its own, wait for the next socket, which
    /// joins them again, as supabase-js does. A subscribe in flight fails
    /// instead of connecting again, a leave is over, a removed channel is
    /// dropped, and a push waiting for a reply fails with
    /// [`ErrorKind::NotConnected`](crate::ErrorKind::NotConnected).
    pub(super) fn disconnect_channels(&mut self) -> Vec<Effect> {
        let channels: Vec<_> = self.channels.keys().copied().collect();
        let mut effects = Vec::new();
        let interrupted = Outcome::Failure(RealtimeError::disconnected_while_subscribing());
        let not_connected = RealtimeError::not_connected();
        for channel in channels {
            let Some(record) = self.channels.get_mut(&channel) else {
                continue;
            };
            if let Some(attempt) = record.next_socket_attempt_after_disconnect() {
                record.is_automatic_rejoin = true;
                record.has_refreshed_expired_token = false;
                effects.extend(self.end_join(
                    channel,
                    interrupted.clone(),
                    &not_connected,
                    Phase::WaitingForSocket { attempt },
                ));
                continue;
            }
            match record.phase {
                Phase::Unsubscribed | Phase::Failed(_) => {
                    effects.extend(self.fail_pending_pushes(channel, &not_connected));
                }
                Phase::WaitingForSocket { .. }
                | Phase::RefreshingToken { .. }
                | Phase::Joining { .. }
                | Phase::WaitingToRetry { .. }
                | Phase::Subscribed { .. }
                | Phase::Leaving { .. } => {
                    effects.extend(
                        record
                            .leave_waiters
                            .drain(..)
                            .map(|waiter| Effect::Resume(waiter, Outcome::Success)),
                    );
                    let is_removing = record.is_removing;
                    effects.extend(self.end_join(
                        channel,
                        interrupted.clone(),
                        &not_connected,
                        Phase::Unsubscribed,
                    ));
                    if is_removing {
                        effects.extend(self.drop_channel(channel));
                    }
                }
            }
        }
        effects
    }

    /// Whether the socket is open.
    pub(super) fn is_connected(&self) -> bool {
        matches!(self.connection, Connection::Connected(_))
    }

    /// Whether the client waits for a connect and does not reconnect on its
    /// own.
    pub(super) fn is_stopped(&self) -> bool {
        matches!(self.connection, Connection::Disconnected(_))
    }

    /// Stops the current join of `channel` for good: its subscribe callers
    /// resume with `outcome`, the pushes waiting for a reply fail with
    /// `pushes`, it moves to `phase`, and the timer of its old phase stops.
    fn end_join(
        &mut self,
        channel: ChannelId,
        outcome: Outcome,
        pushes: &RealtimeError,
        phase: Phase,
    ) -> Vec<Effect> {
        let Some(record) = self.channels.get_mut(&channel) else {
            return Vec::new();
        };
        record.timed_out_join_ref = None;
        let timer = record.phase.timer(channel);
        let mut effects: Vec<_> = record
            .subscribe_waiters
            .drain(..)
            .map(|waiter| Effect::Resume(waiter, outcome.clone()))
            .collect();
        effects.extend(self.fail_pending_pushes(channel, pushes));
        effects.extend(self.set_phase(channel, phase));
        effects.extend(timer.map(Effect::Cancel));
        effects
    }
}

/// The `phx_leave` with `ref_` that ends the join `join_ref` on `wire_topic`.
fn leave_message(wire_topic: String, join_ref: &str, ref_: &str) -> Message {
    Message {
        join_ref: Some(join_ref.to_owned()),
        ref_: Some(ref_.to_owned()),
        topic: wire_topic,
        event: "phx_leave".to_owned(),
        payload: Map::new(),
    }
}
