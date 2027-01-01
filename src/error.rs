//! The error of this crate, on the model of supabase-swift's `RealtimeError`.

use std::{error, fmt, sync::Arc};

use crate::protocol::MAX_HEADER_FIELD_BYTES;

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
    /// A request that cannot work: the transport cannot open the URL, such
    /// as a scheme it does not support, or a payload to send is not a JSON
    /// object. Nothing was sent.
    InvalidRequest,
    /// [`RealtimeClient::disconnect`](crate::RealtimeClient::disconnect)
    /// interrupted the call, or
    /// [`RealtimeChannel::unsubscribe`](crate::RealtimeChannel::unsubscribe)
    /// stopped a subscribe. supabase-swift throws `CancellationError` there.
    Cancelled,
    /// The server did not answer in time, such as a heartbeat with no reply
    /// by the next one, a join or an acknowledged broadcast with no reply
    /// within the timeout, or an HTTP broadcast with no token and response
    /// within it.
    Timeout,
    /// The client is not connected, or a disconnect stopped a channel that
    /// was subscribing.
    NotConnected,
    /// The access token callback failed when an HTTP broadcast asked it for
    /// a token, so nothing was sent. [`std::error::Error::source`] is the
    /// callback's error.
    AccessToken,
    /// The server closed the channel (`phx_close`) without a reason while it
    /// was subscribing, or while a broadcast waited for its
    /// acknowledgement. A subscribed channel that the server closes this way
    /// ends
    /// [`RealtimeChannelStatus::Unsubscribed`](crate::RealtimeChannelStatus::Unsubscribed).
    /// A close that follows the server's reason is
    /// [`ErrorKind::ChannelClosed`] instead, except during a leave.
    ChannelClosedByServer,
    /// The server reported an error on the channel (`phx_error`).
    ChannelError,
    /// The server shut the channel down: it sent a `system` error, then
    /// closed the channel (`phx_close`), as on the project's
    /// messages-per-second limit.
    /// [`RealtimeChannel::status_changes`](crate::RealtimeChannel::status_changes)
    /// ends with
    /// [`RealtimeChannelStatus::Failed`](crate::RealtimeChannelStatus::Failed)
    /// with this kind, then the spent channel reads
    /// [`RealtimeChannelStatus::Unsubscribed`](crate::RealtimeChannelStatus::Unsubscribed),
    /// and a subscribe in flight or a push waiting for a reply fails with
    /// it. [`RealtimeError::message`] is the server's
    /// reason, such as `"Too many messages per second"`. The channel is
    /// spent: get a new one from
    /// [`RealtimeClient::channel`](crate::RealtimeClient::channel) to
    /// subscribe again.
    ChannelClosed,
    /// [`RealtimeClient::remove_channel`](crate::RealtimeClient::remove_channel)
    /// removed the channel, or the server closed it: get a new one from
    /// [`RealtimeClient::channel`](crate::RealtimeClient::channel).
    ChannelRemoved,
    /// A payload did not decode as the type asked for, such as a broadcast
    /// read with [`BroadcastMessage::decode`](crate::BroadcastMessage::decode).
    /// [`std::error::Error::source`] is the `serde_json` error.
    Decoding,
    /// The channel is not subscribed, so it cannot send: call
    /// [`RealtimeChannel::subscribe`](crate::RealtimeChannel::subscribe)
    /// first.
    NotSubscribed,
    /// The server refused a broadcast of a channel that
    /// [acknowledges broadcasts](crate::RealtimeChannelConfiguration::acknowledges_broadcasts)
    /// because the payload is over the project's size limit.
    PayloadTooLarge,
}

/// The server codes that a join reason starts with, after which a retry
/// cannot help, as supabase-swift's `Code.fatal`.
const FATAL_CODES: [&str; 12] = [
    "TopicNameRequired",
    "MalformedJWT",
    "JwtSignatureError",
    "JwtSignerError",
    "InvalidJWTToken",
    "Unauthorized",
    "PrivateOnly",
    "TenantNotFound",
    "RealtimeDisabledForTenant",
    "RealtimeDisabledForConfiguration",
    "UnableToReplayMessages",
    "PostgresChangesSubscribeTimeout",
];

/// The server codes of a refused token or permission, as supabase-swift's
/// `Code.authentication`.
const AUTHENTICATION_CODES: [&str; 5] = [
    "Unauthorized",
    "InvalidJWTToken",
    "MalformedJWT",
    "JwtSignatureError",
    "JwtSignerError",
];

/// The server codes of a rate limit, as supabase-swift's `Code.rateLimit`.
const RATE_LIMIT_CODES: [&str; 4] = [
    "ChannelRateLimitReached",
    "ConnectionRateLimitReached",
    "ClientJoinRateLimitReached",
    "DatabaseConnectionRateLimitReached",
];

/// What follows a join that the server refused, as supabase-swift's
/// `JoinRecovery`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum JoinRecovery {
    /// A retry cannot help: the subscribe fails.
    Fail,
    /// The token expired: a join with a fresh one can work.
    RefreshToken,
    /// A rate limit: the next join waits longer.
    BackOff,
    /// The next join waits as after a timeout.
    Retry,
}

impl JoinRecovery {
    /// The recovery that the server `code` and `reason` of a refused join
    /// call for.
    fn of(code: Option<&str>, reason: &str) -> Self {
        match code {
            Some("InvalidJWTToken") if reason.contains("expired") => JoinRecovery::RefreshToken,
            Some(code) if FATAL_CODES.contains(&code) => JoinRecovery::Fail,
            Some(code) if RATE_LIMIT_CODES.contains(&code) => JoinRecovery::BackOff,
            Some(_) => JoinRecovery::Retry,
            None if reason.contains("Token has expired") => JoinRecovery::RefreshToken,
            None if reason.contains("Too many") && reason.contains("per second")
                || reason.contains("rate limit") =>
            {
                JoinRecovery::BackOff
            }
            None if reason.contains("You no longer have permission") => JoinRecovery::Fail,
            None => JoinRecovery::Retry,
        }
    }
}

/// The code a server reason starts with, as in `"Unauthorized: You do not
/// have permissions"`: the text before the first `": "`, when it has no
/// whitespace.
fn parse_code(reason: &str) -> Option<&str> {
    let (prefix, _) = reason.split_once(": ")?;
    (!prefix.is_empty() && !prefix.contains(char::is_whitespace)).then_some(prefix)
}

/// An error from the Realtime client.
///
/// `Display` shows the message. Two errors are equal when their kind,
/// message, code and close code are, whatever their source.
#[derive(Clone, Debug)]
pub struct RealtimeError {
    kind: ErrorKind,
    message: String,
    /// The code the server's reason starts with, if any.
    code: Option<String>,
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
            code: None,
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

    /// The error of an HTTP broadcast whose access token callback failed
    /// with `error`, as supabase-swift's `AccessTokenFailure.message`.
    pub(crate) fn access_token_failed(error: Box<dyn error::Error + Send + Sync>) -> Self {
        let mut failed = RealtimeError::new(
            ErrorKind::AccessToken,
            "the access token provider failed, so the request was not sent",
        );
        failed.source = Some(Arc::from(error));
        failed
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

    /// The error of a join that the server refused with `reason`, as
    /// supabase-swift's `joinError`. A reason that starts with a code sets
    /// [`RealtimeError::code`]; the code, or else the wording, sets the kind
    /// and whether a retry can help.
    pub(crate) fn join_error(reason: &str) -> Self {
        let code = parse_code(reason);
        let recovery = JoinRecovery::of(code, reason);
        let kind = match (code, recovery) {
            (Some(code), _) if AUTHENTICATION_CODES.contains(&code) => ErrorKind::Unauthorized,
            (Some(code), _) if RATE_LIMIT_CODES.contains(&code) => ErrorKind::RateLimited,
            // Without a code, the wording is all there is.
            (None, JoinRecovery::RefreshToken | JoinRecovery::Fail) => ErrorKind::Unauthorized,
            (None, JoinRecovery::BackOff) => ErrorKind::RateLimited,
            _ => ErrorKind::Server,
        };
        RealtimeError {
            code: code.map(str::to_owned),
            retry_override: Some(recovery != JoinRecovery::Fail),
            ..RealtimeError::new(kind, reason)
        }
    }

    /// The error of a push sent with `ack` that the server refused with
    /// `reason`, as supabase-swift's `ackError`. The server answers a payload
    /// over the project's size limit with the bare reason
    /// `payload_size_exceeded`; a broadcast it did not store has the bare
    /// code `persistence_unauthorized`, `persistence_failed` or
    /// `persistence_invalid_ttl`, which gets Swift's message; any other
    /// reason that starts with a code sets [`RealtimeError::code`].
    pub(crate) fn ack_error(reason: &str) -> Self {
        if reason == "payload_size_exceeded" {
            return RealtimeError {
                retry_override: Some(false),
                ..RealtimeError::new(
                    ErrorKind::PayloadTooLarge,
                    "broadcast payload is over the project's size limit",
                )
            };
        }
        let persistence = match reason {
            "persistence_unauthorized" => {
                "the broadcast was delivered but not stored: the sender has no persistence policy"
            }
            "persistence_failed" => {
                "the broadcast was delivered but not stored: the server could not store it"
            }
            "persistence_invalid_ttl" => {
                "the broadcast was neither delivered nor stored: the server refused its ttl"
            }
            _ => {
                return RealtimeError {
                    code: parse_code(reason).map(str::to_owned),
                    ..RealtimeError::new(ErrorKind::Server, reason)
                };
            }
        };
        RealtimeError {
            code: Some(reason.to_owned()),
            ..RealtimeError::new(ErrorKind::Server, persistence)
        }
    }

    /// What follows when the server refused a join with this error. An error
    /// that cannot be retried fails the subscribe.
    pub(crate) fn join_recovery(&self) -> JoinRecovery {
        if !self.is_retryable() {
            return JoinRecovery::Fail;
        }
        JoinRecovery::of(self.code.as_deref(), &self.message)
    }

    /// The error of an HTTP broadcast with no token and response within the
    /// timeout, as supabase-swift's `httpSend`.
    pub(crate) fn http_send_timeout() -> Self {
        RealtimeError::new(ErrorKind::Timeout, "http_send timed out")
    }

    /// The error of a push sent with `ack` with no reply within the timeout,
    /// as supabase-swift's `pushTimeout`.
    pub(crate) fn push_timeout() -> Self {
        RealtimeError::new(
            ErrorKind::Timeout,
            "the server did not reply to the push within the timeout",
        )
    }

    /// The error of a join with no reply within the timeout.
    pub(crate) fn join_timeout() -> Self {
        RealtimeError::new(
            ErrorKind::Timeout,
            "the server did not confirm the join within the timeout",
        )
    }

    /// The error of a join that waited for a socket that did not open.
    pub(crate) fn not_connected() -> Self {
        RealtimeError::new(
            ErrorKind::NotConnected,
            "the realtime client is not connected",
        )
    }

    /// The error of a subscribe that a disconnect stopped.
    pub(crate) fn disconnected_while_subscribing() -> Self {
        RealtimeError {
            retry_override: Some(false),
            ..RealtimeError::new(
                ErrorKind::NotConnected,
                "the realtime client was disconnected while the channel was subscribing",
            )
        }
    }

    /// The error of a join whose `ok` reply has a `postgres_changes` that is
    /// not a list, as supabase-swift's `unreadableJoinReply`. Its cause is a
    /// fixed text, since a value that is not a list is the only failure;
    /// supabase-swift appends the text of its `DecodingError`.
    pub(crate) fn unreadable_join_reply() -> Self {
        RealtimeError {
            retry_override: Some(false),
            ..RealtimeError::new(
                ErrorKind::Server,
                "the server's join reply has `postgres_changes` the client cannot read: \
                 expected a list",
            )
        }
    }

    /// The error of a subscribe whose client is gone.
    pub(crate) fn client_released() -> Self {
        RealtimeError {
            retry_override: Some(false),
            ..RealtimeError::new(ErrorKind::NotConnected, "the realtime client was released")
        }
    }

    /// The error of the broadcast `event` whose payload did not decode as
    /// the type `type_name`.
    pub(crate) fn broadcast_decoding(event: &str, type_name: &str) -> Self {
        RealtimeError::new(
            ErrorKind::Decoding,
            format!("broadcast \"{event}\" did not decode as {type_name}"),
        )
    }

    /// The error of a Postgres row that did not decode as the type
    /// `type_name`, as supabase-swift's `PostgresRow.decode`.
    pub(crate) fn row_decoding(type_name: &str) -> Self {
        RealtimeError::new(
            ErrorKind::Decoding,
            format!("row did not decode as {type_name}"),
        )
    }

    /// The error of a presence payload that did not decode as the type
    /// `type_name`, as supabase-swift's `PresenceEntry.decode`.
    pub(crate) fn presence_decoding(type_name: &str) -> Self {
        RealtimeError::new(
            ErrorKind::Decoding,
            format!("presence payload did not decode as {type_name}"),
        )
    }

    /// The error of a payload to send over HTTP that does not serialize as
    /// JSON, as supabase-swift's `httpSend`.
    pub(crate) fn payload_not_json() -> Self {
        RealtimeError::new(
            ErrorKind::InvalidRequest,
            "the payload cannot be encoded as JSON",
        )
    }

    /// The error of a broadcast to store on a channel that is not private,
    /// which the server would ignore while it still acknowledges the
    /// message.
    pub(crate) fn persist_on_a_public_channel() -> Self {
        RealtimeError::new(
            ErrorKind::InvalidRequest,
            "only a private channel can store a broadcast message; set `private` on the channel configuration",
        )
    }

    /// The error of a broadcast whose payload is not a JSON object.
    pub(crate) fn not_a_json_object() -> Self {
        RealtimeError::new(
            ErrorKind::InvalidRequest,
            "the payload does not encode as a JSON object",
        )
    }

    /// The error of a broadcast whose event or wire topic does not fit the
    /// one-byte length of a binary frame's header field.
    pub(crate) fn broadcast_field_too_long() -> Self {
        RealtimeError::new(
            ErrorKind::InvalidRequest,
            format!(
                "a broadcast event and the channel topic with its `realtime:` prefix must each be at most {MAX_HEADER_FIELD_BYTES} UTF-8 bytes"
            ),
        )
    }

    /// The error of a send on a channel that is not subscribed.
    pub(crate) fn not_subscribed() -> Self {
        RealtimeError {
            retry_override: Some(false),
            ..RealtimeError::new(
                ErrorKind::NotSubscribed,
                "the channel is not subscribed: call `subscribe` first",
            )
        }
    }

    /// The error of a join that the server closed (`phx_close`).
    pub(crate) fn channel_closed_by_server() -> Self {
        RealtimeError::new(
            ErrorKind::ChannelClosedByServer,
            "the server closed the channel",
        )
    }

    /// The error of a channel that the server shut down for `reason`: it
    /// sent a `system` error, then `phx_close`, as supabase-swift's
    /// `channelClosed(reason:)`. A reason that starts with a code sets
    /// [`RealtimeError::code`].
    pub(crate) fn channel_closed(reason: &str) -> Self {
        RealtimeError {
            code: parse_code(reason).map(str::to_owned),
            ..RealtimeError::new(ErrorKind::ChannelClosed, reason)
        }
    }

    /// The error of a join on which the server reported an error
    /// (`phx_error`).
    pub(crate) fn channel_error() -> Self {
        RealtimeError::new(
            ErrorKind::ChannelError,
            "the server reported an error on the channel",
        )
    }

    /// The error of a call on a channel that the client removed or the
    /// server closed.
    pub(crate) fn channel_removed() -> Self {
        RealtimeError {
            retry_override: Some(false),
            ..RealtimeError::new(
                ErrorKind::ChannelRemoved,
                "the channel was removed from the client or closed by the server",
            )
        }
    }

    /// The error of a subscribe that an unsubscribe stopped.
    pub(crate) fn unsubscribed_while_subscribing() -> Self {
        RealtimeError::new(
            ErrorKind::Cancelled,
            "the channel was unsubscribed while it was subscribing",
        )
    }

    /// A description for a log line that leaves out what can leak, as
    /// supabase-swift's `LogRedaction.summary`: the kind and the codes,
    /// never the message, which can hold the server's text or a URL with
    /// the API key.
    pub(crate) fn log_summary(&self) -> String {
        let mut summary = format!("{:?}", self.kind);
        if let Some(code) = &self.code {
            summary.push_str(&format!(" {code}"));
        }
        if let Some(close_code) = self.close_code {
            summary.push_str(&format!(" (close {close_code})"));
        }
        summary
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

    /// The code the server's reason starts with, such as `"Unauthorized"` for
    /// `"Unauthorized: You do not have permissions to read from this
    /// Channel topic"`.
    pub fn code(&self) -> Option<&str> {
        self.code.as_deref()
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
    /// cannot work. The client stops reconnecting when it meets one. A
    /// payload that does not decode is not retryable either.
    pub fn is_retryable(&self) -> bool {
        self.retry_override.unwrap_or(!matches!(
            self.kind,
            ErrorKind::Unauthorized
                | ErrorKind::InvalidRequest
                | ErrorKind::InvalidConfiguration
                | ErrorKind::Decoding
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
            && self.code == other.code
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
    fn keeps_the_reason_and_its_code_in_the_error_of_a_server_shutdown() {
        let error = RealtimeError::channel_closed("TenantNotFound: Tenant not found");
        assert_eq!(
            (
                error.kind(),
                error.message(),
                error.code(),
                error.is_retryable()
            ),
            (
                ErrorKind::ChannelClosed,
                "TenantNotFound: Tenant not found",
                Some("TenantNotFound"),
                true
            )
        );
    }

    #[test]
    fn reads_no_code_in_a_bare_shutdown_reason() {
        assert_eq!(
            RealtimeError::channel_closed("Too many messages per second").code(),
            None
        );
    }

    #[test]
    fn reads_the_code_a_join_reason_starts_with() {
        let codes: Vec<_> = [
            "Unauthorized: You do not have permissions to read from this Channel topic",
            "the server rejected the join",
            "two words: no code",
            ": empty",
        ]
        .into_iter()
        .map(|reason| RealtimeError::join_error(reason).code().map(str::to_owned))
        .collect();
        assert_eq!(codes, [Some("Unauthorized".to_owned()), None, None, None]);
    }

    #[test]
    fn sets_the_kind_of_a_join_error_from_its_code_or_its_wording() {
        let kinds: Vec<_> = [
            "Unauthorized: no access",
            "ChannelRateLimitReached: too many channels",
            "Too many joins per second",
            "Token has expired 5 seconds ago",
            "TenantNotFound: no tenant",
            "You no longer have permission to this channel",
            "something else",
        ]
        .into_iter()
        .map(|reason| RealtimeError::join_error(reason).kind())
        .collect();
        assert_eq!(
            kinds,
            [
                ErrorKind::Unauthorized,
                ErrorKind::RateLimited,
                ErrorKind::RateLimited,
                ErrorKind::Unauthorized,
                ErrorKind::Server,
                ErrorKind::Unauthorized,
                ErrorKind::Server,
            ]
        );
    }

    #[test]
    fn summarizes_an_error_for_a_log_by_its_kind_and_codes_only() {
        let error = RealtimeError::socket_closed(Some(4001), Some("Unauthorized: bad key"));
        assert_eq!(
            error.log_summary(),
            format!("{:?} (close 4001)", error.kind())
        );
    }

    #[test]
    fn does_not_retry_a_call_on_a_removed_channel() {
        assert!(!RealtimeError::channel_removed().is_retryable());
    }

    #[test]
    fn picks_the_recovery_of_a_join_error() {
        let recoveries: Vec<_> = [
            "InvalidJWTToken: Token has expired 5 seconds ago",
            "PrivateOnly: this channel is private",
            "ClientJoinRateLimitReached: slow down",
            "RealtimeRestarting: try again",
            "You no longer have permission to this channel",
            "over the rate limit",
            "something else",
        ]
        .into_iter()
        .map(|reason| RealtimeError::join_error(reason).join_recovery())
        .collect();
        assert_eq!(
            recoveries,
            [
                JoinRecovery::RefreshToken,
                JoinRecovery::Fail,
                JoinRecovery::BackOff,
                JoinRecovery::Retry,
                JoinRecovery::Fail,
                JoinRecovery::BackOff,
                JoinRecovery::Retry,
            ]
        );
    }

    #[test]
    fn reports_a_push_with_no_reply_in_time_as_a_timeout() {
        let error = RealtimeError::push_timeout();
        assert_eq!(
            (error.kind(), error.to_string()),
            (
                ErrorKind::Timeout,
                "the server did not reply to the push within the timeout".to_owned()
            )
        );
    }

    #[test]
    fn reads_a_payload_over_the_size_limit_as_too_large() {
        let error = RealtimeError::ack_error("payload_size_exceeded");
        assert_eq!(
            (
                error.kind(),
                error.message(),
                error.code(),
                error.is_retryable()
            ),
            (
                ErrorKind::PayloadTooLarge,
                "broadcast payload is over the project's size limit",
                None,
                false
            )
        );
    }

    /// The kind, message, code and retry of the ack error of `reason`.
    fn ack(reason: &str) -> (ErrorKind, String, Option<String>, bool) {
        let error = RealtimeError::ack_error(reason);
        (
            error.kind(),
            error.message().to_owned(),
            error.code().map(str::to_owned),
            error.is_retryable(),
        )
    }

    #[test]
    fn reads_a_broadcast_the_sender_may_not_store() {
        assert_eq!(
            ack("persistence_unauthorized"),
            (
                ErrorKind::Server,
                "the broadcast was delivered but not stored: the sender has no persistence policy"
                    .to_owned(),
                Some("persistence_unauthorized".to_owned()),
                true
            )
        );
    }

    #[test]
    fn reads_a_broadcast_the_server_could_not_store() {
        assert_eq!(
            ack("persistence_failed"),
            (
                ErrorKind::Server,
                "the broadcast was delivered but not stored: the server could not store it"
                    .to_owned(),
                Some("persistence_failed".to_owned()),
                true
            )
        );
    }

    #[test]
    fn reads_a_broadcast_whose_ttl_the_server_refused() {
        assert_eq!(
            ack("persistence_invalid_ttl"),
            (
                ErrorKind::Server,
                "the broadcast was neither delivered nor stored: the server refused its ttl"
                    .to_owned(),
                Some("persistence_invalid_ttl".to_owned()),
                true
            )
        );
    }

    #[test]
    fn reads_another_ack_reason_as_a_server_error_with_its_code() {
        let error = RealtimeError::ack_error("Unauthorized: denied");
        assert_eq!(
            (
                error.kind(),
                error.message(),
                error.code(),
                error.is_retryable()
            ),
            (
                ErrorKind::Server,
                "Unauthorized: denied",
                Some("Unauthorized"),
                true
            )
        );
    }

    #[test]
    fn retries_after_an_error_of_a_kind_that_may_succeed_later() {
        let retried: Vec<_> = [
            ErrorKind::Transport,
            ErrorKind::Server,
            ErrorKind::RateLimited,
            ErrorKind::Timeout,
            ErrorKind::AccessToken,
            ErrorKind::Unauthorized,
            ErrorKind::InvalidRequest,
            ErrorKind::InvalidConfiguration,
            ErrorKind::Decoding,
        ]
        .into_iter()
        .map(|kind| RealtimeError::new(kind, "x").is_retryable())
        .collect();
        assert_eq!(
            retried,
            [true, true, true, true, true, false, false, false, false]
        );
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
