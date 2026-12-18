//! The end of a join, as supabase-swift's `RealtimeCore+Leave.swift`: the
//! server's `phx_close` and `phx_error`, a socket that went away, and a
//! disconnect.

use super::{ChannelId, Connection, Effect, Event, Machine, Outcome, Phase};
use crate::{RealtimeError, protocol::Message};

impl Machine {
    /// Applies `phx_close` for the current join of its channel: a join in
    /// flight fails, and a subscribed channel is unsubscribed.
    pub(super) fn receive_close(&mut self, message: &Message) -> Vec<Effect> {
        match self.routed_channel(&message.topic, message.join_ref.as_deref()) {
            Some(channel) => self.end_join_closed_by_server(channel),
            None => Vec::new(),
        }
    }

    /// Applies `phx_error` for the current join of its channel, as
    /// supabase-js does: the server lost the join, so a subscribed channel or
    /// a join in flight waits and joins again.
    pub(super) fn receive_channel_error(&mut self, message: &Message) -> Vec<Effect> {
        let Some(channel) = self.routed_channel(&message.topic, message.join_ref.as_deref()) else {
            return Vec::new();
        };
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
            Phase::WaitingForSocket { .. } => return Vec::new(),
            Phase::Unsubscribed | Phase::Failed(_) => {
                return self.end_join_closed_by_server(channel);
            }
        };
        let timer = record.phase.timer(channel);
        let mut effects =
            self.join_attempt_failed(channel, attempt, RealtimeError::channel_error());
        effects.extend(timer.map(Effect::Cancel));
        effects
    }

    /// Ends the join that the server closed. A join in flight fails with
    /// [`ErrorKind::ChannelClosedByServer`](crate::ErrorKind::ChannelClosedByServer),
    /// and a subscribed channel is unsubscribed.
    fn end_join_closed_by_server(&mut self, channel: ChannelId) -> Vec<Effect> {
        let Some(record) = self.channels.get(&channel) else {
            return Vec::new();
        };
        match record.phase {
            Phase::WaitingForSocket { .. }
            | Phase::Joining { .. }
            | Phase::WaitingToRetry { .. } => {
                let error = RealtimeError::channel_closed_by_server();
                self.end_join(
                    channel,
                    Outcome::Failure(error.clone()),
                    Phase::Failed(error),
                )
            }
            Phase::Subscribed { .. } | Phase::Failed(_) => {
                self.end_join(channel, Outcome::Cancelled, Phase::Unsubscribed)
            }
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
    /// `disconnect`: a join in flight or waiting to retry, and a subscribed
    /// channel, wait for the next socket, which joins them once.
    fn channels_lost_socket(&mut self) -> Vec<Effect> {
        let lost: Vec<_> = self
            .channels
            .iter()
            .filter_map(|(channel, record)| match record.phase {
                Phase::Joining { attempt, .. } => Some((*channel, attempt)),
                Phase::WaitingToRetry { attempt, .. } => Some((*channel, attempt + 1)),
                Phase::Subscribed { .. } => Some((*channel, 1)),
                Phase::Unsubscribed | Phase::WaitingForSocket { .. } | Phase::Failed(_) => None,
            })
            .collect();
        let mut effects = Vec::new();
        for (channel, attempt) in lost {
            if let Some(record) = self.channels.get_mut(&channel) {
                if let Phase::Subscribed { .. } = record.phase {
                    record.is_automatic_rejoin = true;
                }
            }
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
        let timer = record.phase.timer(channel);
        let mut effects = self.set_phase(channel, Phase::WaitingForSocket { attempt });
        effects.extend(timer.map(Effect::Cancel));
        effects
    }

    /// Ends every join after `disconnect`. A subscribed channel, and a
    /// channel the client rejoins on its own, wait for the next socket, which
    /// joins them again, as supabase-js does. A subscribe in flight fails
    /// instead of connecting again.
    pub(super) fn disconnect_channels(&mut self) -> Vec<Effect> {
        let channels: Vec<_> = self.channels.keys().copied().collect();
        let mut effects = Vec::new();
        let interrupted = Outcome::Failure(RealtimeError::disconnected_while_subscribing());
        for channel in channels {
            let Some(record) = self.channels.get_mut(&channel) else {
                continue;
            };
            if let Some(attempt) = record.next_socket_attempt_after_disconnect() {
                record.is_automatic_rejoin = true;
                effects.extend(self.end_join(
                    channel,
                    interrupted.clone(),
                    Phase::WaitingForSocket { attempt },
                ));
                continue;
            }
            match record.phase {
                Phase::Unsubscribed | Phase::Failed(_) => {}
                Phase::WaitingForSocket { .. }
                | Phase::Joining { .. }
                | Phase::WaitingToRetry { .. }
                | Phase::Subscribed { .. } => {
                    effects.extend(self.end_join(
                        channel,
                        interrupted.clone(),
                        Phase::Unsubscribed,
                    ));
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
    /// resume with `outcome`, it moves to `phase`, and the timer of its old
    /// phase stops.
    fn end_join(&mut self, channel: ChannelId, outcome: Outcome, phase: Phase) -> Vec<Effect> {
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
        effects.extend(self.set_phase(channel, phase));
        effects.extend(timer.map(Effect::Cancel));
        effects
    }
}
