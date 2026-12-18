//! The connection lifecycle, as supabase-swift's
//! `RealtimeCore+Connection.swift`.

use super::{Connection, Effect, Event, Machine, Outcome, PendingHeartbeat, TimerId, WaiterId};
use crate::{HeartbeatEvent, RealtimeError, protocol::Message};

/// The close code of a socket the client gives up on, rather than a normal
/// closure.
const GOING_AWAY: u16 = 1001;

impl Machine {
    /// Starts an attempt, or joins the one in flight. A connected client
    /// resumes the caller at once.
    pub(super) fn connect(&mut self, waiter: WaiterId) -> Vec<Effect> {
        if let Connection::Connected(_) = self.connection {
            return vec![Effect::Resume(waiter, Outcome::Success)];
        }
        self.connect_waiters.push(waiter);
        self.transition_connection(Event::Connect { waiter })
    }

    /// Runs `event` through [`Machine::connection_table`] and adds what
    /// follows from a change of the connection: the published status first,
    /// then the heartbeat timer, then the waiters of an attempt that ended.
    pub(super) fn transition_connection(&mut self, event: Event) -> Vec<Effect> {
        if let Event::DisconnectRequested { .. } = event {
            self.last_ref = 0;
        }
        let previous = self.connection.clone();
        let effects = self.connection_table(event);
        if self.connection == previous {
            return effects;
        }
        // A heartbeat pending on the old socket can never be acknowledged on
        // the new one.
        self.pending_heartbeat = None;
        let mut result = vec![Effect::PublishClientStatus(self.connection.status())];
        result.extend(effects);
        if let Connection::Connected(_) = previous {
            result.push(Effect::Cancel(TimerId::Heartbeat));
        }
        if let Connection::Connected(_) = self.connection {
            result.push(Effect::Schedule(
                TimerId::Heartbeat,
                self.options.heartbeat_interval,
            ));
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
            (Connection::Connecting { .. }, Event::SocketOpenFailed(error)) => {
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
                self.connection = Connection::Disconnected(Some(error));
                vec![Effect::StopSocketLoops]
            }
            (&Connection::Connected(socket), Event::SocketFailed(error)) => {
                let reason = format!("error: {}", error.message());
                self.connection = Connection::Disconnected(Some(error));
                vec![
                    Effect::CloseSocket {
                        socket,
                        code: Some(GOING_AWAY),
                        reason,
                    },
                    Effect::StopSocketLoops,
                ]
            }
            _ => Vec::new(),
        }
    }

    /// Sends the next heartbeat, or fails the socket when the previous one
    /// was never acknowledged.
    pub(super) fn heartbeat_timer_fired(&mut self) -> Vec<Effect> {
        let Connection::Connected(_) = self.connection else {
            return Vec::new();
        };
        if self.pending_heartbeat.is_some() {
            let mut effects = vec![Effect::PublishHeartbeat(HeartbeatEvent::TimedOut)];
            effects.extend(
                self.transition_connection(Event::SocketFailed(RealtimeError::heartbeat_timeout())),
            );
            return effects;
        }
        let ref_ = self.make_ref();
        self.pending_heartbeat = Some(PendingHeartbeat {
            ref_: ref_.clone(),
            sent_at: self.now.elapsed,
        });
        vec![
            Effect::Send(Message {
                join_ref: None,
                ref_: Some(ref_),
                topic: "phoenix".to_owned(),
                event: "heartbeat".to_owned(),
                payload: serde_json::Map::new(),
            }),
            Effect::PublishHeartbeat(HeartbeatEvent::Sent),
            Effect::Schedule(TimerId::Heartbeat, self.options.heartbeat_interval),
        ]
    }

    /// Acknowledges the pending heartbeat when `message` replies to it. Any
    /// reply proves the socket is alive, whatever its status.
    pub(super) fn receive_heartbeat_reply(&mut self, message: &Message) -> Vec<Effect> {
        let Some(pending) = self
            .pending_heartbeat
            .take_if(|pending| message.ref_.as_ref() == Some(&pending.ref_))
        else {
            return Vec::new();
        };
        let latency = self.now.elapsed.saturating_sub(pending.sent_at);
        vec![Effect::PublishHeartbeat(HeartbeatEvent::Acknowledged {
            latency,
        })]
    }
}
