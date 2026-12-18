//! The default transport on native targets, over tokio-tungstenite.

use futures_util::{
    SinkExt, StreamExt,
    stream::{self, SplitSink, SplitStream},
};
use tokio::net::TcpStream;
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream,
    tungstenite::{self, Message, protocol::CloseFrame},
};

use super::{BoxFuture, WebSocketConnection, WebSocketEvent, WebSocketFrame, WebSocketSink};
use crate::{ErrorKind, RealtimeError, Result};

/// The socket tokio-tungstenite opens.
type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// A [`WebSocketTransport`](crate::WebSocketTransport) over
/// [tokio-tungstenite](https://docs.rs/tokio-tungstenite), with TLS from
/// rustls and the Mozilla root certificates. The default on native targets.
#[derive(Clone, Copy, Debug, Default)]
#[non_exhaustive]
pub struct TungsteniteTransport;

impl TungsteniteTransport {
    /// Creates the transport.
    pub fn new() -> Self {
        TungsteniteTransport
    }
}

impl super::WebSocketTransport for TungsteniteTransport {
    fn connect(&self, url: &str) -> BoxFuture<'static, Result<WebSocketConnection>> {
        let url = url.to_owned();
        Box::pin(async move {
            let (socket, _response) = tokio_tungstenite::connect_async(url)
                .await
                .map_err(connect_error)?;
            let (sink, stream) = socket.split();
            Ok(WebSocketConnection::new(
                TungsteniteSink(sink),
                events(stream),
            ))
        })
    }
}

/// The error of a handshake that failed, as supabase-swift reports it.
fn connect_error(error: tungstenite::Error) -> RealtimeError {
    match error {
        tungstenite::Error::Http(response) => {
            RealtimeError::upgrade_failed(response.status().as_u16())
        }
        tungstenite::Error::Url(error) => {
            RealtimeError::new(ErrorKind::InvalidRequest, error.to_string()).with_source(error)
        }
        error => RealtimeError::new(ErrorKind::Transport, error.to_string()).with_source(error),
    }
}

/// The events of `stream`: its text and binary frames, then one
/// [`WebSocketEvent::Closed`].
fn events(stream: SplitStream<Socket>) -> impl futures_core::Stream<Item = WebSocketEvent> {
    stream::unfold(Some(stream), |stream| async move {
        let mut stream = stream?;
        loop {
            let event = match stream.next().await {
                Some(Ok(Message::Text(text))) => WebSocketFrame::Text(text.to_string()),
                Some(Ok(Message::Binary(data))) => WebSocketFrame::Binary(data.to_vec()),
                // tungstenite answers pings itself.
                Some(Ok(Message::Ping(_) | Message::Pong(_) | Message::Frame(_))) => continue,
                Some(Ok(Message::Close(frame))) => {
                    let (code, reason) = match frame {
                        Some(frame) => (Some(frame.code.into()), Some(frame.reason.to_string())),
                        None => (None, None),
                    };
                    return Some((WebSocketEvent::Closed { code, reason }, None));
                }
                // The connection dropped before any close frame.
                Some(Err(_)) | None => {
                    let closed = WebSocketEvent::Closed {
                        code: None,
                        reason: None,
                    };
                    return Some((closed, None));
                }
            };
            return Some((WebSocketEvent::Frame(event), Some(stream)));
        }
    })
}

/// The write half of a tokio-tungstenite socket.
struct TungsteniteSink(SplitSink<Socket, Message>);

impl WebSocketSink for TungsteniteSink {
    fn send(&mut self, frame: WebSocketFrame) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            let message = match frame {
                WebSocketFrame::Text(text) => Message::text(text),
                WebSocketFrame::Binary(data) => Message::binary(data),
            };
            self.0.send(message).await.map_err(|error| {
                RealtimeError::new(ErrorKind::Transport, error.to_string()).with_source(error)
            })
        })
    }

    fn close(&mut self, code: u16, reason: String) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let frame = CloseFrame {
                code: code.into(),
                reason: reason.into(),
            };
            // A socket that already went away needs no close frame.
            let _ = self.0.send(Message::Close(Some(frame))).await;
        })
    }
}
