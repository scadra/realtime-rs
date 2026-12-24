//! A local WebSocket server that plays the Realtime server's side.

// Each test file uses a different subset of these helpers.
#![allow(dead_code)]

use std::time::Duration;

use futures_util::StreamExt;
use serde_json::Value;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::oneshot,
    time::timeout,
};
use tokio_tungstenite::{
    WebSocketStream, accept_hdr_async,
    tungstenite::{
        Message,
        handshake::server::{ErrorResponse, Request, Response},
    },
};

/// How long a test waits for something that is due at once.
pub const WAIT: Duration = Duration::from_secs(5);

/// A server socket after the upgrade.
pub type ServerSocket = WebSocketStream<TcpStream>;

/// A local server that accepts WebSocket upgrades.
pub struct Server {
    listener: TcpListener,
}

impl Server {
    /// Whether a client connects within `wait`.
    pub async fn is_reached_within(&self, wait: Duration) -> bool {
        timeout(wait, self.listener.accept()).await.is_ok()
    }

    /// Binds a server on a free local port.
    pub async fn start() -> Self {
        Server {
            listener: TcpListener::bind("127.0.0.1:0").await.unwrap(),
        }
    }

    /// The Realtime URL of this server, as a client takes it.
    pub fn url(&self) -> String {
        let port = self.listener.local_addr().unwrap().port();
        format!("http://127.0.0.1:{port}/realtime/v1")
    }

    /// Answers the next HTTP request with `status` and `body`, and returns
    /// the request.
    pub async fn answer_http(&self, status: u16, body: &str) -> HttpRequest {
        self.answer_http_with(status, &[], body).await
    }

    /// [`Server::answer_http`], with the response headers
    /// `response_headers`.
    pub async fn answer_http_with(
        &self,
        status: u16,
        response_headers: &[(&str, &str)],
        body: &str,
    ) -> HttpRequest {
        let mut stream = self.next_stream().await;
        let mut read = Vec::new();
        let head_end = loop {
            let mut chunk = [0; 4096];
            let n = stream.read(&mut chunk).await.unwrap();
            assert!(n > 0, "the client closed the request early");
            read.extend_from_slice(&chunk[..n]);
            if let Some(end) = read.windows(4).position(|window| window == b"\r\n\r\n") {
                break end;
            }
        };
        let head = String::from_utf8(read[..head_end].to_vec()).unwrap();
        let mut lines = head.split("\r\n");
        let mut request_line = lines.next().unwrap().split(' ');
        let method = request_line.next().unwrap().to_owned();
        let path = request_line.next().unwrap().to_owned();
        let headers: Vec<(String, String)> = lines
            .map(|line| {
                let (name, value) = line.split_once(':').unwrap();
                (name.trim().to_ascii_lowercase(), value.trim().to_owned())
            })
            .collect();
        let length: usize = headers
            .iter()
            .find(|(name, _)| name == "content-length")
            .map_or(0, |(_, value)| value.parse().unwrap());
        let mut body_read = read[head_end + 4..].to_vec();
        while body_read.len() < length {
            let mut chunk = [0; 4096];
            let n = stream.read(&mut chunk).await.unwrap();
            assert!(n > 0, "the client closed the body early");
            body_read.extend_from_slice(&chunk[..n]);
        }
        let extra: String = response_headers
            .iter()
            .map(|(name, value)| format!("{name}: {value}\r\n"))
            .collect();
        let response = format!(
            "HTTP/1.1 {status} Status\r\n{extra}content-length: {}\r\nconnection: close\r\n\r\n{body}",
            body.len()
        );
        stream.write_all(response.as_bytes()).await.unwrap();
        stream.shutdown().await.unwrap();
        HttpRequest {
            method,
            path,
            headers,
            body: body_read,
        }
    }

    /// Accepts the next upgrade and returns its socket and the request URI.
    pub async fn accept(&self) -> (ServerSocket, String) {
        let stream = self.next_stream().await;
        let (uri_tx, uri_rx) = oneshot::channel();
        let socket = accept_hdr_async(stream, |request: &Request, response: Response| {
            let _ = uri_tx.send(request.uri().to_string());
            Ok(response)
        })
        .await
        .unwrap();
        (socket, uri_rx.await.unwrap())
    }

    /// Refuses the next upgrade with the HTTP `status`.
    pub async fn refuse(&self, status: u16) {
        let stream = self.next_stream().await;
        let _ = accept_hdr_async(stream, |_: &Request, _: Response| {
            let mut refusal = ErrorResponse::new(None);
            *refusal.status_mut() = status.try_into().unwrap();
            Err(refusal)
        })
        .await;
    }

    /// Accepts the next TCP connection without answering the upgrade.
    pub async fn stall(&self) -> TcpStream {
        self.next_stream().await
    }

    /// Whether another TCP connection arrives within `wait`.
    pub async fn has_connection_within(&self, wait: Duration) -> bool {
        timeout(wait, self.listener.accept()).await.is_ok()
    }

    /// The next TCP connection.
    async fn next_stream(&self) -> TcpStream {
        let (stream, _) = timeout(WAIT, self.listener.accept())
            .await
            .expect("a client connects")
            .unwrap();
        stream
    }
}

/// An HTTP request that [`Server::answer_http`] read.
pub struct HttpRequest {
    pub method: String,
    /// The path and the query.
    pub path: String,
    /// The headers, with lowercase names.
    pub headers: Vec<(String, String)>,
    pub body: Vec<u8>,
}

impl HttpRequest {
    /// The value of the header whose lowercase name is `name`.
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(header, _)| header == name)
            .map(|(_, value)| value.as_str())
    }
}

/// The close code and reason the server reads on `socket`.
pub async fn read_close(socket: &mut ServerSocket) -> Option<(u16, String)> {
    use tokio_tungstenite::tungstenite::Message;
    loop {
        match timeout(WAIT, socket.next()).await.expect("a close frame") {
            Some(Ok(Message::Close(frame))) => {
                return frame.map(|frame| (frame.code.into(), frame.reason.to_string()));
            }
            Some(Ok(_)) => {}
            Some(Err(_)) | None => return None,
        }
    }
}

/// A transport whose connections never end: no event arrives, and a close
/// never completes, as with a peer that stopped reading.
pub struct HangingTransport;

impl supabase_realtime::WebSocketTransport for HangingTransport {
    fn connect(
        &self,
        _url: &str,
    ) -> supabase_realtime::BoxFuture<
        'static,
        supabase_realtime::Result<supabase_realtime::WebSocketConnection>,
    > {
        Box::pin(async {
            Ok(supabase_realtime::WebSocketConnection::new(
                HangingSink,
                futures_util::stream::pending(),
            ))
        })
    }
}

/// A sink whose sends and close never complete.
struct HangingSink;

impl supabase_realtime::WebSocketSink for HangingSink {
    fn send(
        &mut self,
        _frame: supabase_realtime::WebSocketFrame,
    ) -> supabase_realtime::BoxFuture<'_, supabase_realtime::Result<()>> {
        Box::pin(std::future::pending())
    }

    fn close(&mut self, _code: u16, _reason: String) -> supabase_realtime::BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }
}

/// The next binary frame the server reads on `socket`.
pub async fn read_binary(socket: &mut ServerSocket) -> Vec<u8> {
    loop {
        match timeout(WAIT, socket.next()).await.expect("a frame") {
            Some(Ok(Message::Binary(data))) => return data.to_vec(),
            Some(Ok(_)) => {}
            other => panic!("the socket ended: {other:?}"),
        }
    }
}

/// The next text frame the server reads on `socket`, as JSON.
pub async fn read_text(socket: &mut ServerSocket) -> Value {
    loop {
        match timeout(WAIT, socket.next()).await.expect("a frame") {
            Some(Ok(Message::Text(text))) => return serde_json::from_str(&text).unwrap(),
            Some(Ok(_)) => {}
            other => panic!("the socket ended: {other:?}"),
        }
    }
}
