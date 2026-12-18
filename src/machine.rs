//! The Sans-IO core (the *machine*): the Realtime protocol as a synchronous
//! state machine, on the model of supabase-swift's `RealtimeCore`.
//!
//! It decides everything and does nothing. [`Machine::handle`] updates the
//! state and returns the effects for the shell to run, in order. It has no
//! clock, no tasks and no socket: the shell passes the time in, and runs the
//! timers. So a test drives it event by event and compares the effects with
//! `==`.

mod connection;
mod inbound;
#[cfg(test)]
mod tests;

use std::time::Duration;

use crate::{HeartbeatEvent, RealtimeClientStatus, RealtimeError, protocol::Message};

/// One caller that waits in the shell until the machine ends its wait with
/// [`Effect::Resume`]. The shell issues it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct WaiterId(pub(crate) u64);

/// One connect attempt and the socket it opens. The shell issues it and
/// keeps the socket, which the machine cannot hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct SocketId(pub(crate) u64);

/// When an event happens. The machine has no clock and no random source, so
/// the shell passes both in.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct CoreTime {
    /// The time since the client was created.
    pub(crate) elapsed: Duration,
    /// A random number from 0 to 1, for the jitter of the reconnect wait.
    pub(crate) jitter: f64,
}

/// A timer the machine starts with [`Effect::Schedule`]. Scheduling an id
/// again replaces its pending timer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub(crate) enum TimerId {
    /// The next heartbeat is due, and the previous one must have been
    /// acknowledged.
    Heartbeat,
    /// The wait before the next reconnect attempt is over.
    Reconnect,
}

/// How a wait ends.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Outcome {
    /// The call succeeded.
    Success,
    /// The call failed with this error.
    Failure(RealtimeError),
    /// The wait ended with no outcome: a disconnect interrupted it, or its
    /// caller stopped waiting.
    Cancelled,
}

/// What happened, for the machine to handle.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Event {
    /// `connect` was called. The waiter resumes once the attempt ends.
    Connect {
        /// The caller of `connect`.
        waiter: WaiterId,
    },
    /// The transport opened the socket of this attempt.
    SocketOpened(SocketId),
    /// The transport failed to open a socket.
    SocketOpenFailed(RealtimeError),
    /// `disconnect` was called.
    DisconnectRequested {
        /// The close code to send; `None` sends a normal closure.
        code: Option<u16>,
        /// The close reason to send; `None` sends "Client disconnect".
        reason: Option<String>,
    },
    /// The server closed the current socket.
    SocketClosed {
        /// The close code; `None` when the server sent none.
        code: Option<u16>,
        /// The close reason; `None` when the server sent none.
        reason: Option<String>,
    },
    /// The current socket failed, such as a heartbeat that was never
    /// acknowledged.
    SocketFailed(RealtimeError),
    /// The server sent a message on the current socket.
    MessageReceived(Message),
    /// A timer that the machine scheduled is due.
    TimerFired(TimerId),
    /// A caller stopped waiting.
    WaiterCancelled(WaiterId),
}

/// What the shell does once the state is updated, in the order the machine
/// returns them.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Effect {
    /// Starts a connect attempt, with a new [`SocketId`].
    OpenSocket,
    /// Starts reading the socket that opened.
    InstallSocket(SocketId),
    /// Closes a socket, either the current one or one that opened too late.
    CloseSocket {
        /// The socket to close.
        socket: SocketId,
        /// The close code; `None` sends a normal closure.
        code: Option<u16>,
        /// The close reason.
        reason: String,
    },
    /// Stops reading the socket that went away.
    StopSocketLoops,
    /// Cancels every task the client owns: a connect attempt in flight and
    /// the timers too.
    CancelAllTasks,
    /// Sends a message on the current socket, after the ones sent before.
    Send(Message),
    /// Starts a timer that fires `after` from now, and replaces the pending
    /// one of the same id.
    Schedule(TimerId, Duration),
    /// Stops a pending timer.
    Cancel(TimerId),
    /// Ends the wait of a caller.
    Resume(WaiterId, Outcome),
    /// Publishes a new connection status.
    PublishClientStatus(RealtimeClientStatus),
    /// Publishes a step of the heartbeat cycle.
    PublishHeartbeat(HeartbeatEvent),
}

/// The state of the connection.
#[derive(Clone, Debug, PartialEq, Eq)]
enum Connection {
    /// Idle or stopped, with the error when a failure, not the caller,
    /// stopped the client.
    Disconnected(Option<RealtimeError>),
    /// The transport opens a socket.
    Connecting {
        /// The number of the attempt, from 1.
        attempt: u32,
    },
    /// The socket is open.
    Connected(SocketId),
    /// Waits `retry_in` before attempt `attempt + 1`, after attempt
    /// `attempt` failed or the socket dropped with `last_error`.
    Reconnecting {
        /// The attempt that failed; 1 after a drop.
        attempt: u32,
        /// The wait before the next attempt.
        retry_in: Duration,
        /// Why the connection went away.
        last_error: RealtimeError,
    },
}

impl Connection {
    /// The status the client publishes for this state.
    fn status(&self) -> RealtimeClientStatus {
        match self {
            Connection::Disconnected(error) => RealtimeClientStatus::Disconnected(error.clone()),
            Connection::Connecting { attempt } => {
                RealtimeClientStatus::Connecting { attempt: *attempt }
            }
            Connection::Connected(_) => RealtimeClientStatus::Connected,
            Connection::Reconnecting {
                attempt,
                retry_in,
                last_error,
            } => RealtimeClientStatus::Reconnecting {
                attempt: *attempt,
                retry_in: *retry_in,
                last_error: last_error.clone(),
            },
        }
    }
}

/// The settings the machine runs with.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Options {
    /// The time between heartbeats.
    pub(crate) heartbeat_interval: Duration,
}

/// A heartbeat that the server has not acknowledged yet.
#[derive(Clone, Debug, PartialEq, Eq)]
struct PendingHeartbeat {
    /// Its ref, which the reply carries.
    ref_: String,
    /// When it was sent, for the latency.
    sent_at: Duration,
}

/// The Realtime protocol as a synchronous state machine.
#[derive(Debug)]
pub(crate) struct Machine {
    options: Options,
    /// The time of the event being handled.
    now: CoreTime,
    connection: Connection,
    /// The callers of `connect` waiting for the attempt in flight, in call
    /// order.
    connect_waiters: Vec<WaiterId>,
    /// The last message ref issued; the next is one more.
    last_ref: u64,
    /// The heartbeat sent on the current socket that the server has not
    /// acknowledged.
    pending_heartbeat: Option<PendingHeartbeat>,
}

impl Machine {
    /// A disconnected machine that runs with `options`.
    pub(crate) fn new(options: Options) -> Self {
        Machine {
            options,
            now: CoreTime::default(),
            connection: Connection::Disconnected(None),
            connect_waiters: Vec::new(),
            last_ref: 0,
            pending_heartbeat: None,
        }
    }

    /// Handles `event`, which happened at `at`, and returns the effects for
    /// the shell to run, in order.
    pub(crate) fn handle(&mut self, event: Event, at: CoreTime) -> Vec<Effect> {
        self.now = at;
        match event {
            Event::Connect { waiter } => self.connect(waiter),
            Event::WaiterCancelled(waiter) => self.cancel_waiter(waiter),
            Event::TimerFired(TimerId::Heartbeat) => self.heartbeat_timer_fired(),
            Event::TimerFired(TimerId::Reconnect) => self.transition_connection(event),
            Event::MessageReceived(message) => self.receive(message),
            event => self.transition_connection(event),
        }
    }

    /// A new message ref: `"1"`, `"2"`, and so on.
    fn make_ref(&mut self) -> String {
        self.last_ref += 1;
        self.last_ref.to_string()
    }

    /// Ends the wait of a caller that stopped waiting, once: a later event
    /// never resumes it. A waiter the machine already resumed is unknown,
    /// so nothing happens.
    fn cancel_waiter(&mut self, waiter: WaiterId) -> Vec<Effect> {
        let Some(index) = self.connect_waiters.iter().position(|w| *w == waiter) else {
            return Vec::new();
        };
        self.connect_waiters.remove(index);
        vec![Effect::Resume(waiter, Outcome::Cancelled)]
    }
}
