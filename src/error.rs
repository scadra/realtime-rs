//! The error of this crate, on the model of supabase-swift's `RealtimeError`.

use std::{error, fmt, sync::Arc};

/// The result of a fallible call in this crate.
pub type Result<T, E = RealtimeError> = std::result::Result<T, E>;

/// What went wrong, so a caller can decide what to do.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ErrorKind {
    /// The server refused the WebSocket upgrade with HTTP 401 or 403: the API
    /// key is wrong.
    Unauthorized,
    /// The server refused the WebSocket upgrade with HTTP 429.
    RateLimited,
    /// The server refused the WebSocket upgrade with an HTTP status this crate
    /// has no narrower kind for.
    Server,
    /// The network path failed: the WebSocket handshake did not finish, or the
    /// socket closed. [`RealtimeError::close_code`] is the close status when
    /// the socket closed.
    Transport,
    /// [`RealtimeClient`](crate::RealtimeClient) refused its configuration,
    /// such as a URL with no host. No client was created.
    InvalidConfiguration,
    /// The transport cannot open the URL, such as a scheme it does not
    /// support. Nothing was sent.
    InvalidRequest,
    /// [`RealtimeClient::disconnect`](crate::RealtimeClient::disconnect)
    /// interrupted the call. supabase-swift throws `CancellationError` there.
    Cancelled,
    /// The server did not answer in time, such as a heartbeat with no reply
    /// by the next one.
    Timeout,
}

/// An error from the Realtime client.
///
/// `Display` shows the message. Two errors are equal when their kind,
/// message and close code are, whatever their source.
#[derive(Clone, Debug)]
pub struct RealtimeError {
    kind: ErrorKind,
    message: String,
    close_code: Option<u16>,
    /// Whether the client tries again, when this error decides it rather
    /// than its kind.
    retry_override: Option<bool>,
    source: Option<Arc<dyn error::Error + Send + Sync>>,
}

impl RealtimeError {
    /// Creates an error of `kind`. A custom
    /// [`WebSocketTransport`](crate::WebSocketTransport) reports its failures
    /// with it.
    pub fn new(kind: ErrorKind, message: impl Into<String>) -> Self {
        RealtimeError {
            kind,
            message: message.into(),
            close_code: None,
            retry_override: None,
            source: None,
        }
    }

    /// Creates the error of a WebSocket upgrade that the server refused with
    /// the HTTP `status`: 401 and 403 are [`ErrorKind::Unauthorized`], 429 is
    /// [`ErrorKind::RateLimited`], and every other status is
    /// [`ErrorKind::Server`]. The client does not try again after 401, 403
    /// or 404, as in supabase-swift.
    pub fn upgrade_failed(status: u16) -> Self {
        let kind = match status {
            401 | 403 => ErrorKind::Unauthorized,
            429 => ErrorKind::RateLimited,
            _ => ErrorKind::Server,
        };
        RealtimeError {
            retry_override: Some(!matches!(status, 401 | 403 | 404)),
            ..RealtimeError::new(
                kind,
                format!("websocket upgrade failed with HTTP status {status}"),
            )
        }
    }

    /// Sets the error that caused this one.
    #[must_use = "with_source returns a new error"]
    pub fn with_source(mut self, source: impl error::Error + Send + Sync + 'static) -> Self {
        self.source = Some(Arc::new(source));
        self
    }

    /// The error of a socket that the server closed.
    pub(crate) fn socket_closed(code: Option<u16>, reason: Option<&str>) -> Self {
        let mut message = String::from("websocket closed");
        if let Some(code) = code {
            message.push_str(&format!(" (code {code})"));
        }
        if let Some(reason) = reason.filter(|reason| !reason.is_empty()) {
            message.push_str(": ");
            message.push_str(reason);
        }
        RealtimeError {
            close_code: code,
            ..RealtimeError::new(ErrorKind::Transport, message)
        }
    }

    /// The error of a socket whose last heartbeat had no reply by the next
    /// one, as supabase-swift's `heartbeatTimeout`.
    pub(crate) fn heartbeat_timeout() -> Self {
        RealtimeError::new(ErrorKind::Timeout, "heartbeat timeout")
    }

    /// The error of a call that a disconnect interrupted.
    pub(crate) fn cancelled() -> Self {
        RealtimeError::new(
            ErrorKind::Cancelled,
            "the call was cancelled by a disconnect",
        )
    }

    /// The kind of failure.
    pub fn kind(&self) -> ErrorKind {
        self.kind
    }

    /// The message, as `Display` shows it.
    pub fn message(&self) -> &str {
        &self.message
    }

    /// The close status of a socket that closed, when the server sent one.
    pub fn close_code(&self) -> Option<u16> {
        self.close_code
    }

    /// Whether the client tries again after this error, as supabase-swift's
    /// `isRetryable`.
    ///
    /// `false` for an error the caller must act on: a refused key, a refused
    /// upgrade with HTTP 401, 403 or 404, a configuration or a request that
    /// cannot work. The client stops reconnecting when it meets one.
    pub fn is_retryable(&self) -> bool {
        self.retry_override.unwrap_or(!matches!(
            self.kind,
            ErrorKind::Unauthorized | ErrorKind::InvalidRequest | ErrorKind::InvalidConfiguration
        ))
    }
}

impl fmt::Display for RealtimeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.message)
    }
}

impl error::Error for RealtimeError {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        self.source
            .as_deref()
            .map(|source| source as &(dyn error::Error + 'static))
    }
}

impl PartialEq for RealtimeError {
    fn eq(&self, other: &Self) -> bool {
        self.kind == other.kind
            && self.message == other.message
            && self.close_code == other.close_code
    }
}

impl Eq for RealtimeError {}

#[cfg(test)]
mod tests {
    // On wasm32 the tests run in Node under wasm-bindgen-test.
    #[cfg(target_arch = "wasm32")]
    use wasm_bindgen_test::wasm_bindgen_test as test;

    use std::error::Error as _;

    use super::*;

    #[test]
    fn maps_a_refused_upgrade_to_a_kind_by_status() {
        let kinds: Vec<_> = [401, 403, 404, 429, 500]
            .into_iter()
            .map(|status| RealtimeError::upgrade_failed(status).kind())
            .collect();
        assert_eq!(
            kinds,
            [
                ErrorKind::Unauthorized,
                ErrorKind::Unauthorized,
                ErrorKind::Server,
                ErrorKind::RateLimited,
                ErrorKind::Server,
            ]
        );
    }

    #[test]
    fn retries_after_an_error_of_a_kind_that_may_succeed_later() {
        let retried: Vec<_> = [
            ErrorKind::Transport,
            ErrorKind::Server,
            ErrorKind::RateLimited,
            ErrorKind::Timeout,
            ErrorKind::Unauthorized,
            ErrorKind::InvalidRequest,
            ErrorKind::InvalidConfiguration,
        ]
        .into_iter()
        .map(|kind| RealtimeError::new(kind, "x").is_retryable())
        .collect();
        assert_eq!(retried, [true, true, true, true, false, false, false]);
    }

    #[test]
    fn does_not_retry_an_upgrade_refused_with_401_403_or_404() {
        let retried: Vec<_> = [401, 403, 404, 429, 500, 503]
            .into_iter()
            .map(|status| RealtimeError::upgrade_failed(status).is_retryable())
            .collect();
        assert_eq!(retried, [false, false, false, true, true, true]);
    }

    #[test]
    fn describes_a_closed_socket_with_its_code_and_reason() {
        let error = RealtimeError::socket_closed(Some(4001), Some("bye"));
        assert_eq!(error.to_string(), "websocket closed (code 4001): bye");
        assert_eq!(error.close_code(), Some(4001));
    }

    #[test]
    fn describes_a_closed_socket_without_a_code_or_an_empty_reason() {
        let error = RealtimeError::socket_closed(None, Some(""));
        assert_eq!(error.to_string(), "websocket closed");
    }

    #[test]
    fn ignores_the_source_when_comparing() {
        let with_source = RealtimeError::new(ErrorKind::Transport, "lost").with_source(fmt::Error);
        assert_eq!(
            with_source,
            RealtimeError::new(ErrorKind::Transport, "lost")
        );
        assert!(with_source.source().is_some(), "{with_source:?}");
    }
}
