//! The Sans-IO core (the *machine*): the Realtime protocol as a synchronous
//! state machine, on the model of supabase-swift's `RealtimeCore`.
//!
//! It decides everything and does nothing. [`Machine::handle`] updates the
//! state and returns the effects for the shell to run, in order. It has no
//! clock, no tasks and no socket, so a test drives it event by event and
//! compares the effects with `==`.

mod connection;
#[cfg(test)]
mod tests;

use crate::{RealtimeClientStatus, RealtimeError};

/// One caller that waits in the shell until the machine ends its wait with
/// [`Effect::Resume`]. The shell issues it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct WaiterId(pub(crate) u64);

/// One connect attempt and the socket it opens. The shell issues it and
/// keeps the socket, which the machine cannot hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct SocketId(pub(crate) u64);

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
#[derive(Clone, Debug, PartialEq, Eq)]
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
    /// A caller stopped waiting.
    WaiterCancelled(WaiterId),
}

/// What the shell does once the state is updated, in the order the machine
/// returns them.
#[derive(Clone, Debug, PartialEq, Eq)]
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
    /// Cancels every task the client owns, a connect attempt in flight too.
    CancelAllTasks,
    /// Ends the wait of a caller.
    Resume(WaiterId, Outcome),
    /// Publishes a new connection status.
    PublishClientStatus(RealtimeClientStatus),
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
        }
    }
}

/// The Realtime protocol as a synchronous state machine.
#[derive(Debug)]
pub(crate) struct Machine {
    connection: Connection,
    /// The callers of `connect` waiting for the attempt in flight, in call
    /// order.
    connect_waiters: Vec<WaiterId>,
}

impl Machine {
    /// A disconnected machine.
    pub(crate) fn new() -> Self {
        Machine {
            connection: Connection::Disconnected(None),
            connect_waiters: Vec::new(),
        }
    }

    /// Handles `event` and returns the effects for the shell to run, in
    /// order.
    pub(crate) fn handle(&mut self, event: Event) -> Vec<Effect> {
        match event {
            Event::Connect { waiter } => self.connect(waiter),
            Event::WaiterCancelled(waiter) => self.cancel_waiter(waiter),
            event => self.transition_connection(event),
        }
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
