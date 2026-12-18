//! The default transport on wasm32, over the `WebSocket` of the JavaScript
//! host.

use std::{
    cell::RefCell,
    future::ready,
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
};

use futures_core::Stream;
use js_sys::{ArrayBuffer, Uint8Array};
use send_wrapper::SendWrapper;
use tokio::sync::{mpsc, oneshot};
use wasm_bindgen::{JsCast, JsValue, closure::Closure};
use web_sys::{BinaryType, CloseEvent, Event, MessageEvent, WebSocket};

use super::{BoxFuture, WebSocketConnection, WebSocketEvent, WebSocketFrame, WebSocketSink};
use crate::{ErrorKind, RealtimeError, Result};

/// The close code of a normal closure, the only code below 3000 that the
/// WebSocket API sends.
const NORMAL_CLOSURE: u16 = 1000;

/// The close codes that the WebSocket API sends, besides
/// [`NORMAL_CLOSURE`].
const APPLICATION_CLOSE_CODES: std::ops::RangeInclusive<u16> = 3000..=4999;

/// The longest close reason that the WebSocket API sends, in bytes.
const MAX_CLOSE_REASON: usize = 123;

/// The close code the WebSocket API reports when the peer sent none.
const NO_STATUS_RECEIVED: u16 = 1005;

/// The close code the WebSocket API reports when the connection dropped
/// before any close frame.
const ABNORMAL_CLOSURE: u16 = 1006;

/// A [`WebSocketTransport`](crate::WebSocketTransport) over the `WebSocket`
/// of the JavaScript host: a browser, a web worker, Deno, or Node 22 and
/// later. The default on wasm32.
///
/// The host keeps two facts from the client, as it does from JavaScript:
/// - The status of a refused upgrade. A refused key fails as a lost
///   connection would, with [`ErrorKind::Transport`](crate::ErrorKind::Transport).
/// - Close codes other than 1000 and 3000 to 4999, which the host does not
///   send. The transport closes with 1000 instead, as phoenix.js does.
/// - Close reasons over 123 bytes, which the host does not send either. The
///   transport cuts the reason at a character boundary.
///
/// Since a refused key looks like a lost connection, the client tries it
/// again after a drop, with the growing wait of any reconnect.
#[derive(Clone, Copy, Debug, Default)]
#[non_exhaustive]
pub struct WebSysTransport;

impl WebSysTransport {
    /// Creates the transport.
    pub fn new() -> Self {
        WebSysTransport
    }
}

impl super::WebSocketTransport for WebSysTransport {
    fn connect(&self, url: &str) -> BoxFuture<'static, Result<WebSocketConnection>> {
        // The host's objects stay on its one thread, which wasm32 runs the
        // client on: the wrapper only lets them cross the `Send` bounds.
        Box::pin(SendWrapper::new(open(url.to_owned())))
    }
}

/// Opens a socket to `url` and waits for its `open` or its `close` event.
async fn open(url: String) -> Result<WebSocketConnection> {
    let socket = WebSocket::new(&url)
        .map_err(|error| RealtimeError::new(ErrorKind::InvalidRequest, js_message(&error)))?;
    socket.set_binary_type(BinaryType::Arraybuffer);
    let (opened, is_open) = oneshot::channel();
    let socket = Rc::new(Socket::listen(socket, opened));
    is_open
        .await
        .map_err(|_| RealtimeError::new(ErrorKind::Transport, "websocket connection failed"))?;
    let events = Events {
        events: socket.take_events(),
        _socket: Rc::clone(&socket),
    };
    Ok(WebSocketConnection::new(
        WebSysSink(SendWrapper::new(socket)),
        SendWrapper::new(events),
    ))
}

/// A socket and the listeners it calls. The last owner, the sink or the
/// events, removes the listeners and closes the socket.
struct Socket {
    socket: WebSocket,
    /// The events the listeners report, until the open connection takes
    /// them.
    events: RefCell<Option<mpsc::UnboundedReceiver<WebSocketEvent>>>,
    _on_open: Closure<dyn FnMut(Event)>,
    _on_message: Closure<dyn FnMut(MessageEvent)>,
    _on_close: Closure<dyn FnMut(CloseEvent)>,
}

impl Socket {
    /// Sets the listeners of `socket`. `opened` ends at the `open` event, and
    /// is dropped unsent when the socket closes first.
    fn listen(socket: WebSocket, opened: oneshot::Sender<()>) -> Self {
        let (sender, events) = mpsc::unbounded_channel();
        let opened = Rc::new(RefCell::new(Some(opened)));
        let sender = Rc::new(RefCell::new(Some(sender)));

        let on_open = Closure::<dyn FnMut(Event)>::new({
            let opened = Rc::clone(&opened);
            move |_: Event| {
                if let Some(opened) = opened.borrow_mut().take() {
                    let _ = opened.send(());
                }
            }
        });
        let on_message = Closure::<dyn FnMut(MessageEvent)>::new({
            let sender = Rc::clone(&sender);
            move |event: MessageEvent| {
                if let (Some(sender), Some(frame)) = (&*sender.borrow(), frame(&event.data())) {
                    let _ = sender.send(WebSocketEvent::Frame(frame));
                }
            }
        });
        let on_close = Closure::<dyn FnMut(CloseEvent)>::new(move |event: CloseEvent| {
            opened.borrow_mut().take();
            if let Some(sender) = sender.borrow_mut().take() {
                let _ = sender.send(closed(event.code(), event.reason()));
            }
        });

        socket.set_onopen(Some(on_open.as_ref().unchecked_ref()));
        socket.set_onmessage(Some(on_message.as_ref().unchecked_ref()));
        socket.set_onclose(Some(on_close.as_ref().unchecked_ref()));
        Socket {
            socket,
            events: RefCell::new(Some(events)),
            _on_open: on_open,
            _on_message: on_message,
            _on_close: on_close,
        }
    }

    /// The events of the socket.
    fn take_events(&self) -> mpsc::UnboundedReceiver<WebSocketEvent> {
        self.events
            .borrow_mut()
            .take()
            .expect("an open socket hands its events out once")
    }
}

impl Drop for Socket {
    fn drop(&mut self) {
        // The listeners go first: the host must not call a dropped closure.
        self.socket.set_onopen(None);
        self.socket.set_onmessage(None);
        self.socket.set_onclose(None);
        if matches!(
            self.socket.ready_state(),
            WebSocket::CONNECTING | WebSocket::OPEN
        ) {
            let _ = self.socket.close();
        }
    }
}

/// The frame of the data of a `message` event: a string is a text frame, an
/// `ArrayBuffer` a binary one.
fn frame(data: &JsValue) -> Option<WebSocketFrame> {
    if let Some(text) = data.as_string() {
        return Some(WebSocketFrame::Text(text));
    }
    let buffer = data.dyn_ref::<ArrayBuffer>()?;
    Some(WebSocketFrame::Binary(Uint8Array::new(buffer).to_vec()))
}

/// The event of a `close` event with `code` and `reason`. The host reports
/// 1005 for a close without a status and 1006 for a dropped connection,
/// which [`WebSocketEvent::Closed`] reports as no code.
fn closed(code: u16, reason: String) -> WebSocketEvent {
    let code = Some(code).filter(|code| !matches!(*code, NO_STATUS_RECEIVED | ABNORMAL_CLOSURE));
    let reason = Some(reason).filter(|reason| !reason.is_empty());
    WebSocketEvent::Closed { code, reason }
}

/// The code the host sends for `code`: `code` itself when the WebSocket API
/// allows it, else 1000.
fn sendable_close_code(code: u16) -> u16 {
    if code == NORMAL_CLOSURE || APPLICATION_CLOSE_CODES.contains(&code) {
        code
    } else {
        NORMAL_CLOSURE
    }
}

/// The start of `reason` that the host sends: at most 123 bytes, cut at a
/// character boundary.
fn sendable_close_reason(reason: &str) -> &str {
    let mut end = reason.len().min(MAX_CLOSE_REASON);
    while !reason.is_char_boundary(end) {
        end -= 1;
    }
    &reason[..end]
}

/// The message of a JavaScript exception.
fn js_message(error: &JsValue) -> String {
    match error.dyn_ref::<js_sys::Error>() {
        Some(error) => String::from(error.message()),
        None => format!("{error:?}"),
    }
}

/// The write half of a socket.
struct WebSysSink(SendWrapper<Rc<Socket>>);

impl WebSocketSink for WebSysSink {
    fn send(&mut self, frame: WebSocketFrame) -> BoxFuture<'_, Result<()>> {
        let socket = &self.0.socket;
        let sent = match &frame {
            _ if socket.ready_state() != WebSocket::OPEN => {
                Err(JsValue::from_str("websocket is not open"))
            }
            WebSocketFrame::Text(text) => socket.send_with_str(text),
            WebSocketFrame::Binary(data) => socket.send_with_u8_array(data),
        };
        let sent =
            sent.map_err(|error| RealtimeError::new(ErrorKind::Transport, js_message(&error)));
        Box::pin(ready(sent))
    }

    fn close(&mut self, code: u16, reason: String) -> BoxFuture<'_, ()> {
        // The host throws only for a code or a reason that it does not send,
        // and the transport sends neither.
        let _ = self
            .0
            .socket
            .close_with_code_and_reason(sendable_close_code(code), sendable_close_reason(&reason));
        Box::pin(ready(()))
    }
}

/// The events of an open socket. It holds the socket, so that the socket
/// lives while the client reads.
struct Events {
    events: mpsc::UnboundedReceiver<WebSocketEvent>,
    _socket: Rc<Socket>,
}

impl Stream for Events {
    type Item = WebSocketEvent;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.events.poll_recv(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::transport::WebSocketTransport;

    // The tests run in Node and in Chrome under wasm-bindgen-test.
    use wasm_bindgen_test::wasm_bindgen_test as test;

    #[test]
    fn keeps_a_close_code_that_the_host_sends() {
        let codes: Vec<_> = [1000, 3000, 4001, 4999]
            .into_iter()
            .map(sendable_close_code)
            .collect();
        assert_eq!(codes, [1000, 3000, 4001, 4999]);
    }

    #[test]
    fn closes_with_1000_for_a_code_that_the_host_does_not_send() {
        let codes: Vec<_> = [1001, 1011, 2999, 5000]
            .into_iter()
            .map(sendable_close_code)
            .collect();
        assert_eq!(codes, [1000; 4]);
    }

    #[test]
    fn cuts_a_long_close_reason_at_a_character_boundary() {
        let reason = format!("{}é", "a".repeat(122));
        assert_eq!(sendable_close_reason(&reason), "a".repeat(122));
    }

    #[test]
    fn reports_a_close_without_a_status_as_no_code() {
        let events: Vec<_> = [1005, 1006]
            .into_iter()
            .map(|code| closed(code, String::new()))
            .collect();
        let none = WebSocketEvent::Closed {
            code: None,
            reason: None,
        };
        assert_eq!(events, [none.clone(), none]);
    }

    #[test]
    fn reports_the_code_and_the_reason_of_a_close() {
        assert_eq!(
            closed(4001, "token expired".to_owned()),
            WebSocketEvent::Closed {
                code: Some(4001),
                reason: Some("token expired".to_owned()),
            }
        );
    }

    #[test]
    fn reads_a_string_as_a_text_frame_and_an_array_buffer_as_a_binary_one() {
        let bytes = Uint8Array::from(&[1_u8, 2, 3][..]);
        let frames = [
            frame(&JsValue::from_str("[]")),
            frame(&bytes.buffer().into()),
        ];
        assert_eq!(
            frames,
            [
                Some(WebSocketFrame::Text("[]".to_owned())),
                Some(WebSocketFrame::Binary(vec![1, 2, 3])),
            ]
        );
    }

    #[test]
    fn closes_the_socket_and_removes_its_listeners_once_dropped() {
        let host = WebSocket::new("ws://127.0.0.1:9").unwrap();
        let (opened, _is_open) = oneshot::channel();
        drop(Socket::listen(host.clone(), opened));
        let listeners = [
            host.onopen().is_none(),
            host.onmessage().is_none(),
            host.onclose().is_none(),
        ];
        assert_eq!(
            (host.ready_state(), listeners),
            (WebSocket::CLOSING, [true; 3])
        );
    }

    #[test]
    async fn refuses_a_url_whose_scheme_is_not_a_websocket_one() {
        let error = WebSysTransport::new()
            .connect("ftp://127.0.0.1")
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidRequest, "{error:?}");
    }

    #[test]
    async fn fails_a_connect_to_a_port_with_no_server() {
        let error = WebSysTransport::new()
            .connect("ws://127.0.0.1:9")
            .await
            .unwrap_err();
        assert_eq!(
            (error.kind(), error.message()),
            (ErrorKind::Transport, "websocket connection failed")
        );
    }
}
