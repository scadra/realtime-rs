//! Connect, disconnect and status, through the public API, against a local
//! WebSocket server.

// These tests use Tokio and TCP, which wasm32 does not have.
#![cfg(not(target_arch = "wasm32"))]

mod common;

use std::time::Duration;

use common::{HangingTransport, Server, WAIT, read_close, read_text};
use futures_util::SinkExt;
use serde_json::json;
use supabase_realtime::{
    ErrorKind, HeartbeatEvent, RealtimeChannelConfiguration, RealtimeClient, RealtimeClientStatus,
    RealtimeServerLogLevel,
};
use tokio::time::timeout;
use tokio_tungstenite::tungstenite::{
    Message,
    protocol::{CloseFrame, frame::coding::CloseCode},
};

/// A client of `server` with the key `anon-key`.
fn client(server: &Server) -> RealtimeClient {
    RealtimeClient::new(server.url(), "anon-key").unwrap()
}

#[tokio::test]
async fn connects_to_the_websocket_path_with_the_key_and_version() {
    let server = Server::start().await;
    let client = client(&server);
    let (connected, (_socket, uri)) = tokio::join!(client.connect(), server.accept());
    connected.unwrap();
    assert_eq!(uri, "/realtime/v1/websocket?apikey=anon-key&vsn=2.0.0");
    assert_eq!(client.status(), RealtimeClientStatus::Connected);
}

#[tokio::test]
async fn sends_the_server_log_level_in_the_websocket_url() {
    let server = Server::start().await;
    let client = RealtimeClient::builder(server.url(), "anon-key")
        .server_log_level(RealtimeServerLogLevel::ERROR)
        .build()
        .unwrap();
    let (connected, (_socket, uri)) = tokio::join!(client.connect(), server.accept());
    connected.unwrap();
    assert_eq!(
        uri,
        "/realtime/v1/websocket?apikey=anon-key&vsn=2.0.0&log_level=error"
    );
}

#[tokio::test]
async fn starts_disconnected() {
    let server = Server::start().await;
    assert_eq!(
        client(&server).status(),
        RealtimeClientStatus::Disconnected(None)
    );
}

#[tokio::test]
async fn streams_the_status_from_the_current_one() {
    let server = Server::start().await;
    let client = client(&server);
    let mut changes = client.status_changes();
    let (connected, (mut socket, _)) = tokio::join!(client.connect(), server.accept());
    connected.unwrap();
    client.disconnect().await;
    read_close(&mut socket).await;
    let mut seen = Vec::new();
    for _ in 0..4 {
        seen.push(timeout(WAIT, changes.next()).await.unwrap().unwrap());
    }
    assert_eq!(
        seen,
        [
            RealtimeClientStatus::Disconnected(None),
            RealtimeClientStatus::Connecting { attempt: 1 },
            RealtimeClientStatus::Connected,
            RealtimeClientStatus::Disconnected(None),
        ]
    );
}

#[tokio::test]
async fn opens_one_socket_for_two_concurrent_connects() {
    let server = Server::start().await;
    let client = client(&server);
    // The socket stays open: a dropped one would make the client reconnect.
    let (first, second, _socket) =
        tokio::join!(client.connect(), client.connect(), server.accept());
    first.unwrap();
    second.unwrap();
    assert!(
        !server
            .has_connection_within(Duration::from_millis(200))
            .await
    );
}

#[tokio::test]
async fn sends_a_normal_closure_on_disconnect() {
    let server = Server::start().await;
    let client = client(&server);
    let (connected, (mut socket, _)) = tokio::join!(client.connect(), server.accept());
    connected.unwrap();
    client.disconnect().await;
    assert_eq!(
        read_close(&mut socket).await,
        Some((1000, "Client disconnect".to_owned()))
    );
    assert_eq!(client.status(), RealtimeClientStatus::Disconnected(None));
}

#[tokio::test]
async fn sends_the_code_and_reason_of_a_disconnect() {
    let server = Server::start().await;
    let client = client(&server);
    let (connected, (mut socket, _)) = tokio::join!(client.connect(), server.accept());
    connected.unwrap();
    client.disconnect_with(4000, "done").await;
    assert_eq!(
        read_close(&mut socket).await,
        Some((4000, "done".to_owned()))
    );
}

#[tokio::test]
async fn fails_a_connect_that_the_server_refuses_with_its_status() {
    let server = Server::start().await;
    let client = client(&server);
    let (connected, ()) = tokio::join!(client.connect(), server.refuse(401));
    let error = connected.unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Unauthorized, "{error:?}");
    assert_eq!(
        client.status(),
        RealtimeClientStatus::Disconnected(Some(error))
    );
}

#[tokio::test]
async fn fails_a_connect_to_a_port_nobody_listens_on() {
    let server = Server::start().await;
    let url = server.url();
    drop(server);
    let client = RealtimeClient::new(url, "anon-key").unwrap();
    let error = timeout(WAIT, client.connect()).await.unwrap().unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Transport, "{error:?}");
}

#[tokio::test]
async fn cancels_a_connect_that_a_disconnect_interrupts() {
    let server = Server::start().await;
    let client = client(&server);
    let connecting = tokio::spawn({
        let client = client.clone();
        async move { client.connect().await }
    });
    let _stalled = server.stall().await;
    client.disconnect().await;
    let error = timeout(WAIT, connecting)
        .await
        .unwrap()
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::Cancelled, "{error:?}");
    assert_eq!(client.status(), RealtimeClientStatus::Disconnected(None));
}

#[tokio::test]
async fn waits_to_reconnect_with_the_close_error_when_the_server_closes() {
    let server = Server::start().await;
    let client = client(&server);
    let mut changes = client.status_changes();
    let (connected, (mut socket, _)) = tokio::join!(client.connect(), server.accept());
    connected.unwrap();
    socket
        .send(Message::Close(Some(CloseFrame {
            code: CloseCode::Away,
            reason: "maintenance".into(),
        })))
        .await
        .unwrap();
    let (attempt, error) = loop {
        let status = timeout(WAIT, changes.next()).await.unwrap().unwrap();
        if let RealtimeClientStatus::Reconnecting {
            attempt,
            last_error,
            ..
        } = status
        {
            break (attempt, last_error);
        }
    };
    assert_eq!(
        (attempt, error.kind(), error.message(), error.close_code()),
        (
            1,
            ErrorKind::Transport,
            "websocket closed (code 1001): maintenance",
            Some(1001)
        )
    );
}

#[tokio::test]
async fn opens_a_new_socket_after_the_server_closes() {
    let server = Server::start().await;
    let client = client(&server);
    let (connected, (socket, _)) = tokio::join!(client.connect(), server.accept());
    connected.unwrap();
    drop(socket);
    // The first retry waits at most one second.
    server.accept().await;
    let mut changes = client.status_changes();
    while !timeout(WAIT, changes.next())
        .await
        .unwrap()
        .unwrap()
        .is_connected()
    {}
}

#[tokio::test]
async fn stops_with_the_close_error_when_the_server_closes_with_an_application_code() {
    let server = Server::start().await;
    let client = client(&server);
    let mut changes = client.status_changes();
    let (connected, (mut socket, _)) = tokio::join!(client.connect(), server.accept());
    connected.unwrap();
    socket
        .send(Message::Close(Some(CloseFrame {
            code: CloseCode::from(4001),
            reason: "token expired".into(),
        })))
        .await
        .unwrap();
    let error = loop {
        let status = timeout(WAIT, changes.next()).await.unwrap().unwrap();
        if let RealtimeClientStatus::Disconnected(Some(error)) = status {
            break error;
        }
    };
    assert_eq!(error.close_code(), Some(4001), "{error:?}");
    assert!(
        !server.has_connection_within(Duration::from_secs(2)).await,
        "the client reconnected"
    );
}

#[tokio::test]
async fn connects_again_after_the_server_closed() {
    let server = Server::start().await;
    let client = client(&server);
    let (connected, (socket, _)) = tokio::join!(client.connect(), server.accept());
    connected.unwrap();
    drop(socket);
    let mut changes = client.status_changes();
    while timeout(WAIT, changes.next())
        .await
        .unwrap()
        .unwrap()
        .is_connected()
    {}
    let (connected, _) = tokio::join!(client.connect(), server.accept());
    connected.unwrap();
    assert!(client.status().is_connected());
}

#[tokio::test]
async fn closes_the_socket_when_the_last_handle_is_dropped() {
    let server = Server::start().await;
    let client = client(&server);
    let (connected, (mut socket, _)) = tokio::join!(client.connect(), server.accept());
    connected.unwrap();
    drop(client);
    assert_eq!(
        read_close(&mut socket).await,
        Some((1000, "Client deallocated".to_owned()))
    );
}

#[tokio::test(start_paused = true)]
async fn gives_up_on_a_close_after_ten_seconds() {
    let client = RealtimeClient::builder("http://127.0.0.1:1/realtime/v1", "anon-key")
        .transport(HangingTransport)
        .build()
        .unwrap();
    timeout(WAIT, client.connect()).await.unwrap().unwrap();
    let start = tokio::time::Instant::now();
    timeout(Duration::from_secs(60), client.disconnect())
        .await
        .unwrap();
    assert_eq!(start.elapsed(), Duration::from_secs(10));
}

#[test]
fn refuses_to_build_outside_a_tokio_runtime() {
    let error = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key").unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidConfiguration, "{error:?}");
}

#[tokio::test]
async fn refuses_a_url_without_a_host() {
    let error = RealtimeClient::new("realtime/v1", "anon-key").unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidConfiguration, "{error:?}");
}

/// A client of `server` that sends a heartbeat every `interval`.
fn client_with_heartbeat(server: &Server, interval: Duration) -> RealtimeClient {
    RealtimeClient::builder(server.url(), "anon-key")
        .heartbeat_interval(interval)
        .build()
        .unwrap()
}

#[tokio::test]
async fn sends_a_heartbeat_on_the_phoenix_topic_after_an_interval() {
    let server = Server::start().await;
    let client = client_with_heartbeat(&server, Duration::from_millis(50));
    let (connected, (mut socket, _)) = tokio::join!(client.connect(), server.accept());
    connected.unwrap();
    assert_eq!(
        read_text(&mut socket).await,
        json!([null, "1", "phoenix", "heartbeat", {}])
    );
}

#[tokio::test]
async fn reports_a_heartbeat_and_its_acknowledgement() {
    let server = Server::start().await;
    let client = client_with_heartbeat(&server, Duration::from_millis(50));
    let mut heartbeats = client.heartbeats();
    let (connected, (mut socket, _)) = tokio::join!(client.connect(), server.accept());
    connected.unwrap();
    read_text(&mut socket).await;
    let reply = json!([null, "1", "phoenix", "phx_reply", {"status": "ok", "response": {}}]);
    socket.send(Message::text(reply.to_string())).await.unwrap();
    let sent = timeout(WAIT, heartbeats.next()).await.unwrap();
    let acknowledged = timeout(WAIT, heartbeats.next()).await.unwrap();
    assert_eq!(sent, Some(HeartbeatEvent::Sent));
    assert!(
        matches!(acknowledged, Some(HeartbeatEvent::Acknowledged { .. })),
        "{acknowledged:?}"
    );
}

#[tokio::test]
async fn closes_the_socket_with_1001_and_reconnects_when_a_heartbeat_has_no_reply() {
    let server = Server::start().await;
    let client = client_with_heartbeat(&server, Duration::from_millis(50));
    let mut changes = client.status_changes();
    let (connected, (mut socket, _)) = tokio::join!(client.connect(), server.accept());
    connected.unwrap();
    assert_eq!(
        read_close(&mut socket).await,
        Some((1001, "error: heartbeat timeout".to_owned()))
    );
    let error = loop {
        let status = timeout(WAIT, changes.next()).await.unwrap().unwrap();
        if let RealtimeClientStatus::Reconnecting { last_error, .. } = status {
            break last_error;
        }
    };
    assert_eq!(
        (error.kind(), error.message()),
        (ErrorKind::Timeout, "heartbeat timeout")
    );
}

#[tokio::test]
async fn reports_a_heartbeat_that_timed_out() {
    let server = Server::start().await;
    let client = client_with_heartbeat(&server, Duration::from_millis(50));
    let mut heartbeats = client.heartbeats();
    let (connected, (mut socket, _)) = tokio::join!(client.connect(), server.accept());
    connected.unwrap();
    read_close(&mut socket).await;
    let mut seen = Vec::new();
    for _ in 0..2 {
        seen.push(timeout(WAIT, heartbeats.next()).await.unwrap().unwrap());
    }
    assert_eq!(seen, [HeartbeatEvent::Sent, HeartbeatEvent::TimedOut]);
}

#[tokio::test]
async fn refuses_a_heartbeat_interval_of_zero() {
    let error = RealtimeClient::builder("https://abc.supabase.co/realtime/v1", "anon-key")
        .heartbeat_interval(Duration::ZERO)
        .build()
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::InvalidConfiguration, "{error:?}");
}

#[tokio::test(start_paused = true)]
async fn gives_up_on_the_access_token_callback_after_ten_seconds() {
    let client = client_with_a_hanging_callback();
    let start = tokio::time::Instant::now();
    timeout(Duration::from_secs(60), client.set_auth(None))
        .await
        .unwrap();
    assert_eq!(start.elapsed(), Duration::from_secs(10));
}

/// A client whose access token callback never returns.
fn client_with_a_hanging_callback() -> RealtimeClient {
    RealtimeClient::builder("http://127.0.0.1:1/realtime/v1", "anon-key")
        .access_token(std::future::pending::<Result<Option<String>, std::convert::Infallible>>)
        .build()
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn sets_a_token_at_once_while_the_callback_runs() {
    let client = client_with_a_hanging_callback();
    let refreshing = client.clone();
    tokio::spawn(async move { refreshing.set_auth(None).await });
    tokio::task::yield_now().await;
    let start = tokio::time::Instant::now();
    client.set_auth(Some("user-jwt".to_owned())).await;
    assert_eq!(start.elapsed(), Duration::ZERO);
}

#[tokio::test(start_paused = true)]
async fn keeps_running_after_the_access_token_callback_panics() {
    let client = RealtimeClient::builder("http://127.0.0.1:1/realtime/v1", "anon-key")
        .access_token(
            || -> std::future::Ready<Result<Option<String>, std::convert::Infallible>> {
                panic!("the callback failed")
            },
        )
        .build()
        .unwrap();
    client.set_auth(None).await;
    let mut changes = client.status_changes();
    assert_eq!(
        changes.next().await,
        Some(RealtimeClientStatus::Disconnected(None))
    );
}

std::thread_local! {
    /// The lines logged on this thread since the last [`Logs::capture`].
    static LOG_LINES: std::cell::RefCell<Vec<u8>> = const { std::cell::RefCell::new(Vec::new()) };
}

/// The log lines of one test.
///
/// One subscriber, set once for the process, writes each line to a buffer
/// of the thread that logged it. A subscriber per test would not do: a log
/// call that another test reached first, with no subscriber, can stay off
/// for the whole process. The test runtime runs the client's task on the
/// test's thread, so a test reads only its own lines.
struct Logs;

impl Logs {
    /// Starts the capture of the lines logged on this thread.
    fn capture() -> Logs {
        static SUBSCRIBER: std::sync::Once = std::sync::Once::new();
        SUBSCRIBER.call_once(|| {
            let subscriber = tracing_subscriber::fmt()
                .with_max_level(tracing::Level::TRACE)
                .without_time()
                .with_ansi(false)
                .with_target(false)
                .with_writer(|| ThreadWriter)
                .finish();
            tracing::subscriber::set_global_default(subscriber)
                .expect("no other test sets a global subscriber");
        });
        // A log call that registered while the subscriber was being set
        // may have cached that it is off.
        tracing::callsite::rebuild_interest_cache();
        LOG_LINES.with(|lines| lines.borrow_mut().clear());
        Logs
    }

    /// The lines logged on this thread since the capture started.
    fn text(&self) -> String {
        LOG_LINES.with(|lines| String::from_utf8(lines.borrow().clone()).unwrap())
    }
}

/// A writer to the log buffer of the current thread.
struct ThreadWriter;

impl std::io::Write for ThreadWriter {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        LOG_LINES.with(|lines| lines.borrow_mut().extend_from_slice(bytes));
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn logs_a_failed_access_token_callback_without_its_error() {
    let logs = Logs::capture();
    let client = RealtimeClient::builder("http://127.0.0.1:1/realtime/v1", "anon-key")
        .access_token(|| async { Err::<Option<String>, _>("secret-text") })
        .build()
        .unwrap();
    client.set_auth(None).await;
    let logs = logs.text();
    assert!(
        logs.contains("ERROR Failed to fetch access token") && !logs.contains("secret-text"),
        "{logs}"
    );
}

#[tokio::test(start_paused = true)]
async fn logs_an_access_token_callback_that_did_not_return_in_time() {
    let logs = Logs::capture();
    client_with_a_hanging_callback().set_auth(None).await;
    let logs = logs.text();
    assert!(
        logs.contains("ERROR The access token callback did not return within 10s"),
        "{logs}"
    );
}

/// A transport whose connect fails with an error that quotes the URL, as a
/// browser's does.
struct QuotingTransport;

impl supabase_realtime::WebSocketTransport for QuotingTransport {
    fn connect(
        &self,
        url: &str,
    ) -> supabase_realtime::BoxFuture<
        'static,
        supabase_realtime::Result<supabase_realtime::WebSocketConnection>,
    > {
        let message = format!("The URL '{url}' is invalid");
        Box::pin(async move {
            Err(supabase_realtime::RealtimeError::new(
                ErrorKind::InvalidRequest,
                message,
            ))
        })
    }
}

#[tokio::test]
async fn logs_a_failed_connection_without_the_message_of_its_error() {
    let logs = Logs::capture();
    let client = RealtimeClient::builder("http://127.0.0.1:1/realtime/v1", "secret-key")
        .transport(QuotingTransport)
        .build()
        .unwrap();
    let _ = timeout(WAIT, client.connect()).await.unwrap();
    let logs = logs.text();
    assert!(
        logs.contains("ERROR Connection failed: InvalidRequest") && !logs.contains("secret-key"),
        "{logs}"
    );
}

#[tokio::test]
async fn logs_a_text_frame_that_does_not_decode() {
    let logs = Logs::capture();
    let server = Server::start().await;
    let client = client(&server);
    let (connected, (mut socket, _)) = tokio::join!(client.connect(), server.accept());
    connected.unwrap();
    let mut changes = client.status_changes();
    socket.send(Message::text("not json")).await.unwrap();
    socket.close(None).await.unwrap();
    // The client reads frames in order, so once it saw the close it read
    // the frame before it.
    while timeout(WAIT, changes.next()).await.unwrap() == Some(RealtimeClientStatus::Connected) {}
    let logs = logs.text();
    assert!(logs.contains("ERROR Failed to decode text frame"), "{logs}");
}

#[tokio::test]
async fn logs_a_binary_frame_that_does_not_decode() {
    let logs = Logs::capture();
    let server = Server::start().await;
    let client = client(&server);
    let (connected, (mut socket, _)) = tokio::join!(client.connect(), server.accept());
    connected.unwrap();
    let mut changes = client.status_changes();
    socket.send(Message::binary(vec![4, 1])).await.unwrap();
    socket.close(None).await.unwrap();
    // The client reads frames in order, so once it saw the close it read
    // the frame before it.
    while timeout(WAIT, changes.next()).await.unwrap() == Some(RealtimeClientStatus::Connected) {}
    let logs = logs.text();
    assert!(
        logs.contains("ERROR Failed to decode binary frame"),
        "{logs}"
    );
}

#[tokio::test]
async fn warns_of_a_channel_asked_with_another_configuration_than_the_live_one() {
    let logs = Logs::capture();
    let client = RealtimeClient::new("http://127.0.0.1:1/realtime/v1", "anon-key").unwrap();
    let _first = client.channel("room:lobby");
    let _second = client.channel_with(
        "room:lobby",
        RealtimeChannelConfiguration::new().receives_own_broadcasts(true),
    );
    let logs = logs.text();
    assert!(
        logs.contains(
            "WARN Channel \"room:lobby\" already exists with a different configuration. The \
             existing channel is returned unchanged; remove it first to change its \
             configuration."
        ),
        "{logs}"
    );
}

#[tokio::test]
async fn does_not_warn_of_a_channel_asked_with_the_configuration_of_the_live_one() {
    let logs = Logs::capture();
    let client = RealtimeClient::new("http://127.0.0.1:1/realtime/v1", "anon-key").unwrap();
    let _first = client.channel("room:lobby");
    let _second = client.channel_with("room:lobby", RealtimeChannelConfiguration::new());
    let logs = logs.text();
    assert!(!logs.contains("WARN"), "{logs}");
}

#[tokio::test]
async fn does_not_warn_of_a_channel_asked_again_with_its_own_configuration() {
    let logs = Logs::capture();
    let client = RealtimeClient::new("http://127.0.0.1:1/realtime/v1", "anon-key").unwrap();
    let configuration = RealtimeChannelConfiguration::new().receives_own_broadcasts(true);
    let _first = client.channel_with("room:lobby", configuration.clone());
    let _second = client.channel_with("room:lobby", configuration);
    let logs = logs.text();
    assert!(!logs.contains("WARN"), "{logs}");
}
