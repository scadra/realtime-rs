//! Scenario tests of the machine: each feeds events and compares the whole
//! effect vector.

use std::time::Duration;

use super::{CoreTime, Effect, Event, Machine, Options, Outcome, SocketId, TimerId, WaiterId};
use crate::{ErrorKind, RealtimeClientStatus, RealtimeError};

mod connection;
mod heartbeat;
mod reconnect;

/// The heartbeat interval of the machine under test.
const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(25);

/// The jitter the harness passes, unless a test sets another.
const JITTER: f64 = 0.5;

/// A machine under test, and the time of its next event.
struct Harness {
    machine: Machine,
    now: CoreTime,
}

impl Harness {
    /// A disconnected machine at time zero.
    fn new() -> Self {
        Harness {
            machine: Machine::new(Options {
                heartbeat_interval: HEARTBEAT_INTERVAL,
            }),
            now: CoreTime {
                elapsed: Duration::ZERO,
                jitter: JITTER,
            },
        }
    }

    /// Hands `event` to the machine at the current time and returns its
    /// effects.
    fn handle(&mut self, event: Event) -> Vec<Effect> {
        self.machine.handle(event, self.now)
    }

    /// Moves the time on by `by`.
    fn advance(&mut self, by: Duration) {
        self.now.elapsed += by;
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
                Effect::Schedule(TimerId::Heartbeat, HEARTBEAT_INTERVAL),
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
