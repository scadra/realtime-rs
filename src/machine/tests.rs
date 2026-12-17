//! Scenario tests of the machine: each feeds events and compares the whole
//! effect vector.

use super::{Effect, Event, Machine, Outcome, SocketId, WaiterId};
use crate::{ErrorKind, RealtimeClientStatus, RealtimeError};

mod connection;

/// A machine under test.
struct Harness {
    machine: Machine,
}

impl Harness {
    /// A disconnected machine.
    fn new() -> Self {
        Harness {
            machine: Machine::new(),
        }
    }

    /// Hands `event` to the machine and returns its effects.
    fn handle(&mut self, event: Event) -> Vec<Effect> {
        self.machine.handle(event)
    }

    /// A machine connected on `socket`, with every effect of getting there
    /// already checked.
    fn connected(socket: SocketId) -> Self {
        let mut harness = Harness::new();
        harness.handle(connect(WaiterId(1)));
        assert_eq!(
            harness.handle(Event::SocketOpened(socket)),
            [
                Effect::PublishClientStatus(RealtimeClientStatus::Connected),
                Effect::InstallSocket(socket),
                Effect::Resume(WaiterId(1), Outcome::Success),
            ]
        );
        harness
    }
}

/// The `connect` of `waiter`.
fn connect(waiter: WaiterId) -> Event {
    Event::Connect { waiter }
}

/// A transport failure.
fn lost() -> RealtimeError {
    RealtimeError::new(ErrorKind::Transport, "lost")
}
