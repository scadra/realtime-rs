//! The WebSocket transport the client opens its connections with, as
//! supabase-swift's `WebSocketTransport`.

// tokio-tungstenite opens sockets over TCP, which wasm32 does not have.
#[cfg(not(target_arch = "wasm32"))]
mod tungstenite;
// wasm32 opens sockets through the WebSocket of its JavaScript host.
#[cfg(target_arch = "wasm32")]
mod web;

use std::{fmt, future::Future, pin::Pin};

use futures_core::Stream;

// tokio-tungstenite opens sockets over TCP, which wasm32 does not have.
#[cfg(not(target_arch = "wasm32"))]
pub use tungstenite::TungsteniteTransport;
// wasm32 opens sockets through the WebSocket of its JavaScript host.
#[cfg(target_arch = "wasm32")]
pub use web::WebSysTransport;

use crate::Result;

/// The events of a connection, boxed.
pub(crate) type Events = Pin<Box<dyn Stream<Item = WebSocketEvent> + Send>>;

/// A boxed future that is `Send`, as a transport returns.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Opens WebSocket connections for a [`RealtimeClient`](crate::RealtimeClient).
///
/// The client owns one connection at a time. The default is
/// `TungsteniteTransport` on native targets and `WebSysTransport` on
/// wasm32; set another with
/// [`RealtimeClientBuilder::transport`](crate::RealtimeClientBuilder::transport).
///
/// A transport reports its failures so that the client can act on them:
/// - An upgrade the server refused with an HTTP status is
///   [`RealtimeError::upgrade_failed`](crate::RealtimeError::upgrade_failed).
/// - A URL the transport cannot open at all, such as an unsupported scheme,
///   is an error of kind [`ErrorKind::InvalidRequest`](crate::ErrorKind::InvalidRequest).
/// - Any other failure, such as a lost network, is an error of kind
///   [`ErrorKind::Transport`](crate::ErrorKind::Transport).
pub trait WebSocketTransport: Send + Sync + 'static {
    /// Performs the HTTP upgrade to the `ws:` or `wss:` URL and returns the
    /// open connection.
    fn connect(&self, url: &str) -> BoxFuture<'static, Result<WebSocketConnection>>;
}

/// The write half of a WebSocket connection.
pub trait WebSocketSink: Send + 'static {
    /// Sends `frame`, and returns once the transport has sent it. The client
    /// sends one frame at a time, in order.
    ///
    /// Fails with an error of kind
    /// [`ErrorKind::Transport`](crate::ErrorKind::Transport) when the
    /// connection is gone.
    fn send(&mut self, frame: WebSocketFrame) -> BoxFuture<'_, Result<()>>;

    /// Sends a close frame with `code` and `reason`, and returns once the
    /// transport has sent it. The connection's events end with
    /// [`WebSocketEvent::Closed`] afterwards.
    fn close(&mut self, code: u16, reason: String) -> BoxFuture<'_, ()>;
}

/// One open WebSocket connection: its write half, and the events that the
/// peer sends.
pub struct WebSocketConnection {
    sink: Box<dyn WebSocketSink>,
    events: Events,
}

impl WebSocketConnection {
    /// Creates a connection from its write half and its events.
    ///
    /// `events` yields every frame the peer sends, then exactly one
    /// [`WebSocketEvent::Closed`], after which it ends. A close is an event,
    /// never an error.
    pub fn new<S, E>(sink: S, events: E) -> Self
    where
        S: WebSocketSink,
        E: Stream<Item = WebSocketEvent> + Send + 'static,
    {
        WebSocketConnection {
            sink: Box::new(sink),
            events: Box::pin(events),
        }
    }

    /// Splits the connection into its write half and its events.
    pub(crate) fn into_parts(self) -> (Box<dyn WebSocketSink>, Events) {
        (self.sink, self.events)
    }
}

impl fmt::Debug for WebSocketConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebSocketConnection")
            .finish_non_exhaustive()
    }
}

/// A frame on the wire.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum WebSocketFrame {
    /// A UTF-8 text frame.
    Text(String),
    /// A binary frame.
    Binary(Vec<u8>),
}

/// What a [`WebSocketConnection`] reports.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum WebSocketEvent {
    /// A frame the peer sent.
    Frame(WebSocketFrame),
    /// The last event. `code` is `None` when the peer closed without a status
    /// or the connection dropped before any close frame.
    Closed {
        /// The close status.
        code: Option<u16>,
        /// The close reason.
        reason: Option<String>,
    },
}
