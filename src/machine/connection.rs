//! The connection lifecycle, as supabase-swift's
//! `RealtimeCore+Connection.swift`.

use super::{Connection, Effect, Event, Machine, Outcome, WaiterId};
use crate::RealtimeError;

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
    /// then the waiters of an attempt that ended.
    pub(super) fn transition_connection(&mut self, event: Event) -> Vec<Effect> {
        let previous = self.connection.clone();
        let effects = self.connection_table(event);
        if self.connection == previous {
            return effects;
        }
        let mut result = vec![Effect::PublishClientStatus(self.connection.status())];
        result.extend(effects);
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
            _ => Vec::new(),
        }
    }
}
