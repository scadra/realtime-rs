//! The connection lifecycle, as supabase-swift's
//! `RealtimeCore+Connection.swift`.

use std::time::Duration;

use super::{
    Connection, Effect, Event, Machine, Outcome, PendingHeartbeat, TimerId, WaiterId, case_name,
};
use crate::{HeartbeatEvent, RealtimeError, protocol::Message};

/// The close code of a socket the client gives up on, rather than a normal
/// closure.
const GOING_AWAY: u16 = 1001;

/// The first close code of the application range. A close from 4000 on is an
/// auth or protocol error: reconnecting with the same token would loop.
const FIRST_APPLICATION_CLOSE_CODE: u16 = 4000;

/// The wait before the first retry, before the jitter.
const RETRY_BASE: Duration = Duration::from_secs(1);

/// The longest wait between two attempts, before the jitter.
const RETRY_CAP: Duration = Duration::from_secs(30);

/// The wait after attempt `attempt` failed, as supabase-swift's default
/// reconnect backoff: full jitter, `jitter × min(30 s, 1 s × 2^(attempt − 1))`.
/// `jitter` is from 0 to 1.
pub(super) fn retry_delay(attempt: u32, jitter: f64) -> Duration {
    let exponent = attempt.saturating_sub(1).min(30);
    let ceiling = RETRY_BASE
        .checked_mul(1 << exponent)
        .map_or(RETRY_CAP, |wait| wait.min(RETRY_CAP));
    ceiling.mul_f64(jitter.clamp(0.0, 1.0))
}

impl Machine {
    /// Starts an attempt, or joins the one in flight. A connected client
    /// resumes the caller at once.
    pub(super) fn connect(&mut self, waiter: Option<WaiterId>) -> Vec<Effect> {
        if let Connection::Connected(_) = self.connection {
            return waiter
                .map(|waiter| Effect::Resume(waiter, Outcome::Success))
                .into_iter()
                .collect();
        }
        self.connect_waiters.extend(waiter);
        self.transition_connection(Event::Connect { waiter })
    }

    /// Runs `event` through [`Machine::connection_table`] and adds what
    /// follows from a change of the connection: the published status first,
    /// then the heartbeat timer, then the waiters of an attempt that ended.
    pub(super) fn transition_connection(&mut self, event: Event) -> Vec<Effect> {
        if let Event::DisconnectRequested { .. } = event {
            self.last_ref = 0;
            // `CancelAllTasks` cancels the idle disconnect too.
            self.idle_disconnect_pending = false;
        }
        let previous = self.connection.clone();
        let event_name = tracing::enabled!(tracing::Level::DEBUG).then(|| case_name(&event));
        let effects = self.connection_table(event);
        if self.connection == previous {
            return effects;
        }
        if let Some(event_name) = event_name {
            tracing::debug!(
                "Connection → {} on {event_name}",
                case_name(&self.connection)
            );
        }
        // A heartbeat pending on the old socket can never be acknowledged on
        // the new one.
        self.pending_heartbeat = None;
        let mut result = vec![Effect::PublishClientStatus(self.connection.status())];
        result.extend(effects);
        if let Connection::Connected(_) = previous {
            result.push(Effect::Cancel(TimerId::Heartbeat));
            result.extend(self.cancel_token_refresh());
        }
        if let Connection::Connected(_) = self.connection {
            result.push(Effect::Schedule(
                TimerId::Heartbeat,
                self.options.heartbeat_interval,
            ));
            // The refresh timer runs only while connected, so every connect
            // starts it again.
            result.extend(self.schedule_token_refresh());
        }
        if let Connection::Connecting { .. } = previous {
            result.extend(self.resolve_connect_waiters());
        }
        result
    }

    /// Ends the wait of every `connect` caller once the attempt they wait
    /// for is over.
    fn resolve_connect_waiters(&mut self) -> Vec<Effect> {
        let outcome = match &self.connection {
            Connection::Connecting { .. } => return Vec::new(),
            Connection::Connected(_) => Outcome::Success,
            Connection::Reconnecting { last_error, .. } => Outcome::Failure(last_error.clone()),
            Connection::Disconnected(Some(error)) => Outcome::Failure(error.clone()),
            // No error: a disconnect interrupted the attempt.
            Connection::Disconnected(None) => Outcome::Cancelled,
        };
        self.connect_waiters
            .drain(..)
            .map(|waiter| Effect::Resume(waiter, outcome.clone()))
            .collect()
    }

    /// The connection transition table: updates the state for a connection
    /// event and returns the effects that follow. Any other event leaves the
    /// state as it is.
    fn connection_table(&mut self, event: Event) -> Vec<Effect> {
        match (&self.connection, event) {
            (Connection::Disconnected(_), Event::Connect { .. }) => {
                self.connection = Connection::Connecting { attempt: 1 };
                vec![Effect::OpenSocket]
            }
            (&Connection::Reconnecting { attempt, .. }, Event::Connect { .. }) => {
                self.connection = Connection::Connecting {
                    attempt: attempt + 1,
                };
                vec![Effect::Cancel(TimerId::Reconnect), Effect::OpenSocket]
            }
            (&Connection::Reconnecting { attempt, .. }, Event::TimerFired(TimerId::Reconnect)) => {
                self.connection = Connection::Connecting {
                    attempt: attempt + 1,
                };
                vec![Effect::OpenSocket]
            }
            (Connection::Connecting { .. }, Event::SocketOpened(socket)) => {
                self.connection = Connection::Connected(socket);
                vec![Effect::InstallSocket(socket)]
            }
            // A disconnect ran while the handshake was in flight.
            (_, Event::SocketOpened(socket)) => vec![Effect::CloseSocket {
                socket,
                code: None,
                reason: "Connection cancelled".to_owned(),
            }],
            // The caller's own attempt reports its failure and stops; so
            // does a retry that can never succeed. Any other failed retry
            // waits longer and tries again.
            (&Connection::Connecting { attempt }, Event::SocketOpenFailed(error)) => {
                if attempt > 1 && error.is_retryable() {
                    return vec![self.wait_to_retry(attempt, error)];
                }
                self.connection = Connection::Disconnected(Some(error));
                Vec::new()
            }
            (&Connection::Connected(socket), Event::DisconnectRequested { code, reason }) => {
                self.connection = Connection::Disconnected(None);
                vec![
                    Effect::CancelAllTasks,
                    Effect::CloseSocket {
                        socket,
                        code,
                        reason: reason.unwrap_or_else(|| "Client disconnect".to_owned()),
                    },
                ]
            }
            (_, Event::DisconnectRequested { .. }) => {
                self.connection = Connection::Disconnected(None);
                vec![Effect::CancelAllTasks]
            }
            (Connection::Connected(_), Event::SocketClosed { code, reason }) => {
                let error = RealtimeError::socket_closed(code, reason.as_deref());
                if code.is_some_and(|code| code >= FIRST_APPLICATION_CLOSE_CODE) {
                    self.connection = Connection::Disconnected(Some(error));
                    return vec![Effect::StopSocketLoops];
                }
                vec![Effect::StopSocketLoops, self.wait_to_retry(1, error)]
            }
            (&Connection::Connected(socket), Event::SocketFailed(error)) => {
                let reason = format!("error: {}", error.message());
                vec![
                    Effect::CloseSocket {
                        socket,
                        code: Some(GOING_AWAY),
                        reason,
                    },
                    Effect::StopSocketLoops,
                    self.wait_to_retry(1, error),
                ]
            }
            _ => Vec::new(),
        }
    }

    /// Moves to `Reconnecting` after attempt `attempt` failed with `error`,
    /// and returns the timer of the next attempt.
    fn wait_to_retry(&mut self, attempt: u32, error: RealtimeError) -> Effect {
        let retry_in = retry_delay(attempt, self.now.jitter);
        self.connection = Connection::Reconnecting {
            attempt,
            retry_in,
            last_error: error,
        };
        Effect::Schedule(TimerId::Reconnect, retry_in)
    }

    /// Sends the next heartbeat, or fails the socket when the previous one
    /// was never acknowledged.
    pub(super) fn heartbeat_timer_fired(&mut self) -> Vec<Effect> {
        let Connection::Connected(_) = self.connection else {
            return Vec::new();
        };
        if self.pending_heartbeat.is_some() {
            tracing::debug!("Heartbeat timeout - previous heartbeat not acknowledged");
            let mut effects = vec![Effect::PublishHeartbeat(HeartbeatEvent::TimedOut)];
            effects.extend(
                self.socket_went_away(Event::SocketFailed(RealtimeError::heartbeat_timeout())),
            );
            return effects;
        }
        let ref_ = self.make_ref();
        self.pending_heartbeat = Some(PendingHeartbeat {
            ref_: ref_.clone(),
            sent_at: self.now.elapsed,
        });
        let mut effects = vec![
            Effect::Send(Message {
                join_ref: None,
                ref_: Some(ref_),
                topic: "phoenix".to_owned(),
                event: "heartbeat".to_owned(),
                payload: serde_json::Map::new(),
            }),
            Effect::PublishHeartbeat(HeartbeatEvent::Sent),
            Effect::Schedule(TimerId::Heartbeat, self.options.heartbeat_interval),
        ];
        effects.extend(self.refresh_access_token(false));
        effects
    }

    /// Acknowledges the pending heartbeat when `message` replies to it. Any
    /// reply proves the socket is alive, whatever its status; a status
    /// other than `ok` is logged.
    pub(super) fn receive_heartbeat_reply(&mut self, message: &Message) -> Vec<Effect> {
        let Some(pending) = self
            .pending_heartbeat
            .take_if(|pending| message.ref_.as_ref() == Some(&pending.ref_))
        else {
            return Vec::new();
        };
        if super::inbound::reply_status(message) != Some("ok") {
            tracing::warn!("The server answered the heartbeat with a status other than ok");
        }
        let latency = self.now.elapsed.saturating_sub(pending.sent_at);
        vec![Effect::PublishHeartbeat(HeartbeatEvent::Acknowledged {
            latency,
        })]
    }
}
