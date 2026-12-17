//! The async shell: one task that owns the machine, hands it each input in
//! order and runs the effects it returns, as supabase-swift's
//! `RealtimeClient+Connection.swift` does on its actor.

use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, Mutex, PoisonError},
    time::Duration,
};

use futures_util::{
    StreamExt,
    future::{AbortHandle, abortable},
};
use tokio::sync::{mpsc, oneshot};

use crate::{
    RealtimeClientStatus, Result, WebSocketConnection, WebSocketEvent, WebSocketSink,
    WebSocketTransport,
    machine::{Effect, Event, Machine, Outcome, SocketId, WaiterId},
    transport::Events,
};

/// The close code of a normal closure.
const NORMAL_CLOSURE: u16 = 1000;

/// How long a close may take before the shell gives up on it, as
/// supabase-swift's default `requestTimeout`.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(10);

/// An input of the shell, from a client handle or from one of its tasks.
pub(crate) enum Input {
    /// `connect` was called.
    Connect {
        /// The caller.
        waiter: WaiterId,
        /// Where the outcome goes.
        reply: oneshot::Sender<Outcome>,
    },
    /// `disconnect` was called.
    Disconnect {
        /// The close code; `None` sends a normal closure.
        code: Option<u16>,
        /// The close reason; `None` sends the machine's default.
        reason: Option<String>,
        /// Signalled once the close frame is sent, or at once without a
        /// socket.
        done: oneshot::Sender<()>,
    },
    /// The caller of `waiter` stopped waiting.
    WaiterCancelled(WaiterId),
    /// A connect attempt ended.
    ConnectEnded {
        /// The attempt.
        socket: SocketId,
        /// The open connection, or the failure.
        result: Result<WebSocketConnection>,
    },
    /// The peer closed a socket, or it dropped.
    SocketClosed {
        /// The socket.
        socket: SocketId,
        /// The close code; `None` when the peer sent none.
        code: Option<u16>,
        /// The close reason; `None` when the peer sent none.
        reason: Option<String>,
    },
    /// A new subscriber of the status.
    StatusChanges(mpsc::UnboundedSender<RealtimeClientStatus>),
    /// The last client handle is gone.
    Shutdown,
}

/// The shell's state. Only its task touches it, so it needs no lock, except
/// for the status that client handles read.
pub(crate) struct Shell {
    machine: Machine,
    /// The sender the shell's tasks report through.
    inbox: mpsc::UnboundedSender<Input>,
    transport: Arc<dyn WebSocketTransport>,
    /// The WebSocket URL, with the API key.
    url: String,
    /// The last status published, for `RealtimeClient::status`.
    status: Arc<Mutex<RealtimeClientStatus>>,
    status_subscribers: Vec<mpsc::UnboundedSender<RealtimeClientStatus>>,
    waiters: HashMap<WaiterId, oneshot::Sender<Outcome>>,
    /// The last socket id issued.
    last_socket: u64,
    /// The connect attempt in flight.
    connect_attempt: Option<(SocketId, AbortHandle)>,
    /// The write half of each socket that is open and not closed.
    sinks: HashMap<SocketId, Box<dyn WebSocketSink>>,
    /// The events of each socket that opened and is not installed yet.
    unread: HashMap<SocketId, Events>,
    /// The installed socket and the task that reads it.
    reader: Option<(SocketId, AbortHandle)>,
    /// The caller of the `disconnect` being applied.
    disconnect_done: Option<oneshot::Sender<()>>,
}

impl Shell {
    /// A shell that opens `url` through `transport` and publishes its status
    /// to `status`.
    pub(crate) fn new(
        inbox: mpsc::UnboundedSender<Input>,
        transport: Arc<dyn WebSocketTransport>,
        url: String,
        status: Arc<Mutex<RealtimeClientStatus>>,
    ) -> Self {
        Shell {
            machine: Machine::new(),
            inbox,
            transport,
            url,
            status,
            status_subscribers: Vec::new(),
            waiters: HashMap::new(),
            last_socket: 0,
            connect_attempt: None,
            sinks: HashMap::new(),
            unread: HashMap::new(),
            reader: None,
            disconnect_done: None,
        }
    }

    /// Applies every input in order until the last client handle is gone.
    pub(crate) async fn run(mut self, mut inputs: mpsc::UnboundedReceiver<Input>) {
        while let Some(input) = inputs.recv().await {
            let last = matches!(input, Input::Shutdown);
            self.receive(input);
            if last {
                return;
            }
        }
    }

    /// Applies one input.
    fn receive(&mut self, input: Input) {
        match input {
            Input::Connect { waiter, reply } => {
                self.waiters.insert(waiter, reply);
                self.apply(Event::Connect { waiter });
            }
            Input::Disconnect { code, reason, done } => {
                self.disconnect_done = Some(done);
                self.apply(Event::DisconnectRequested { code, reason });
                // No socket was closed, so nothing is left to wait for.
                if let Some(done) = self.disconnect_done.take() {
                    let _ = done.send(());
                }
            }
            Input::WaiterCancelled(waiter) => self.apply(Event::WaiterCancelled(waiter)),
            Input::ConnectEnded { socket, result } => self.connect_ended(socket, result),
            Input::SocketClosed {
                socket,
                code,
                reason,
            } => {
                self.sinks.remove(&socket);
                if self.reader.as_ref().is_some_and(|(id, _)| *id == socket) {
                    self.apply(Event::SocketClosed { code, reason });
                }
            }
            Input::StatusChanges(subscriber) => {
                let current = self.current_status();
                if subscriber.send(current).is_ok() {
                    self.status_subscribers.push(subscriber);
                }
            }
            Input::Shutdown => self.shut_down(),
        }
    }

    /// Hands `event` to the machine and runs the effects it returns, in
    /// order. No effect hands the machine an event: the tasks it starts
    /// report through the inbox.
    fn apply(&mut self, event: Event) {
        for effect in self.machine.handle(event) {
            self.run_effect(effect);
        }
    }

    /// Runs one effect.
    fn run_effect(&mut self, effect: Effect) {
        match effect {
            Effect::OpenSocket => self.open_socket(),
            Effect::InstallSocket(socket) => self.install_socket(socket),
            Effect::CloseSocket {
                socket,
                code,
                reason,
            } => {
                self.unread.remove(&socket);
                if let Some(sink) = self.sinks.remove(&socket) {
                    let done = self.disconnect_done.take();
                    close(sink, code.unwrap_or(NORMAL_CLOSURE), reason, done);
                }
            }
            Effect::StopSocketLoops => self.stop_socket_loops(),
            Effect::CancelAllTasks => {
                self.stop_socket_loops();
                if let Some((_, attempt)) = self.connect_attempt.take() {
                    attempt.abort();
                }
            }
            Effect::Resume(waiter, outcome) => {
                if let Some(reply) = self.waiters.remove(&waiter) {
                    let _ = reply.send(outcome);
                }
            }
            Effect::PublishClientStatus(status) => {
                *self.status.lock().unwrap_or_else(PoisonError::into_inner) = status.clone();
                self.status_subscribers
                    .retain(|subscriber| subscriber.send(status.clone()).is_ok());
            }
        }
    }

    /// The last status published.
    fn current_status(&self) -> RealtimeClientStatus {
        self.status
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Starts a connect attempt with a new socket id. Its result comes back
    /// as [`Input::ConnectEnded`].
    fn open_socket(&mut self) {
        if let Some((_, attempt)) = self.connect_attempt.take() {
            attempt.abort();
        }
        self.last_socket += 1;
        let socket = SocketId(self.last_socket);
        let connecting = self.transport.connect(&self.url);
        let inbox = self.inbox.clone();
        let attempt = spawn(async move {
            let result = connecting.await;
            let _ = inbox.send(Input::ConnectEnded { socket, result });
        });
        self.connect_attempt = Some((socket, attempt));
    }

    /// Hands the machine the result of attempt `socket`, unless a newer
    /// attempt or a disconnect replaced it: then a socket that opened is
    /// closed.
    fn connect_ended(&mut self, socket: SocketId, result: Result<WebSocketConnection>) {
        if !self
            .connect_attempt
            .as_ref()
            .is_some_and(|(id, _)| *id == socket)
        {
            if let Ok(connection) = result {
                let (sink, _) = connection.into_parts();
                close(
                    sink,
                    NORMAL_CLOSURE,
                    "Connection cancelled".to_owned(),
                    None,
                );
            }
            return;
        }
        self.connect_attempt = None;
        match result {
            Ok(connection) => {
                let (sink, events) = connection.into_parts();
                self.sinks.insert(socket, sink);
                self.unread.insert(socket, events);
                self.apply(Event::SocketOpened(socket));
            }
            Err(error) => self.apply(Event::SocketOpenFailed(error)),
        }
    }

    /// Starts reading the socket that opened. Frames are not read yet; the
    /// close comes back as [`Input::SocketClosed`].
    fn install_socket(&mut self, socket: SocketId) {
        self.stop_socket_loops();
        let Some(mut events) = self.unread.remove(&socket) else {
            return;
        };
        let inbox = self.inbox.clone();
        let reader = spawn(async move {
            let (code, reason) = loop {
                match events.next().await {
                    Some(WebSocketEvent::Closed { code, reason }) => break (code, reason),
                    Some(WebSocketEvent::Frame(_)) => {}
                    // A stream that ends without its close event dropped.
                    None => break (None, None),
                }
            };
            let _ = inbox.send(Input::SocketClosed {
                socket,
                code,
                reason,
            });
        });
        self.reader = Some((socket, reader));
    }

    /// Stops reading the installed socket.
    fn stop_socket_loops(&mut self) {
        if let Some((_, reader)) = self.reader.take() {
            reader.abort();
        }
    }

    /// Stops every task and closes the socket that is open.
    fn shut_down(&mut self) {
        self.stop_socket_loops();
        if let Some((_, attempt)) = self.connect_attempt.take() {
            attempt.abort();
        }
        for (_, sink) in self.sinks.drain() {
            close(sink, NORMAL_CLOSURE, "Client deallocated".to_owned(), None);
        }
    }
}

/// Sends a close frame on `sink` in a task, then signals `done`. The task
/// gives up after [`CLOSE_TIMEOUT`], so a peer that stops reading cannot
/// hold a `disconnect` caller.
fn close(
    mut sink: Box<dyn WebSocketSink>,
    code: u16,
    reason: String,
    done: Option<oneshot::Sender<()>>,
) {
    spawn(async move {
        within(CLOSE_TIMEOUT, sink.close(code, reason)).await;
        if let Some(done) = done {
            let _ = done.send(());
        }
    });
}

/// Runs `future` until it ends or `limit` passes.
// Native targets time the limit with Tokio.
#[cfg(not(target_arch = "wasm32"))]
async fn within(limit: Duration, future: impl Future<Output = ()>) {
    let _ = tokio::time::timeout(limit, future).await;
}

/// Runs `future` until it ends: wasm32 has no timer here yet.
// wasm32 has no Tokio timer; the browser transport of issue 6 brings one.
#[cfg(target_arch = "wasm32")]
async fn within(_limit: Duration, future: impl Future<Output = ()>) {
    future.await;
}

/// Runs `future` in a task and returns the handle that stops it.
pub(crate) fn spawn<F>(future: F) -> AbortHandle
where
    F: Future<Output = ()> + Send + 'static,
{
    let (future, handle) = abortable(future);
    // wasm32 has no Tokio runtime: tasks run in the browser's event loop.
    #[cfg(target_arch = "wasm32")]
    wasm_bindgen_futures::spawn_local(async move {
        let _ = future.await;
    });
    // Native targets run tasks on the Tokio runtime the client was built in.
    #[cfg(not(target_arch = "wasm32"))]
    tokio::spawn(async move {
        let _ = future.await;
    });
    handle
}

// These tests spawn tasks on Tokio, which wasm32 does not have.
#[cfg(all(test, not(target_arch = "wasm32")))]
mod tests {
    use super::*;
    use crate::{BoxFuture, TungsteniteTransport};

    /// A sink that reports each close it sends.
    struct RecordingSink(mpsc::UnboundedSender<(u16, String)>);

    impl WebSocketSink for RecordingSink {
        fn close(&mut self, code: u16, reason: String) -> BoxFuture<'_, ()> {
            let _ = self.0.send((code, reason));
            Box::pin(async {})
        }
    }

    #[tokio::test]
    async fn closes_a_socket_that_a_newer_attempt_or_a_disconnect_replaced() {
        let (inbox, _inputs) = mpsc::unbounded_channel();
        let status = Arc::new(Mutex::new(RealtimeClientStatus::Disconnected(None)));
        let mut shell = Shell::new(
            inbox,
            Arc::new(TungsteniteTransport::new()),
            "ws://127.0.0.1:1/realtime/v1/websocket".to_owned(),
            status,
        );
        let (closes, mut closed) = mpsc::unbounded_channel();
        let connection =
            WebSocketConnection::new(RecordingSink(closes), futures_util::stream::pending());
        shell.receive(Input::ConnectEnded {
            socket: SocketId(1),
            result: Ok(connection),
        });
        assert_eq!(
            closed.recv().await,
            Some((NORMAL_CLOSURE, "Connection cancelled".to_owned()))
        );
    }
}
