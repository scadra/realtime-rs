//! The log level of the Realtime server, as supabase-swift's
//! `RealtimeServerLogLevel`.

use std::borrow::Cow;

/// How much the Realtime server logs for one connection.
///
/// Set it with
/// [`RealtimeClientBuilder::server_log_level`](crate::RealtimeClientBuilder::server_log_level).
/// The client sends it as the `log_level` query item of the WebSocket URL.
/// It does not change what the client itself logs.
///
/// The type is open: a level this crate has no constant for still works.
///
/// # Example
///
/// ```
/// use supabase_realtime::RealtimeServerLogLevel;
///
/// assert_eq!(RealtimeServerLogLevel::WARNING.as_str(), "warn");
/// assert_eq!(RealtimeServerLogLevel::new("debug").as_str(), "debug");
/// ```
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RealtimeServerLogLevel(Cow<'static, str>);

impl RealtimeServerLogLevel {
    /// Informational messages and above.
    pub const INFO: RealtimeServerLogLevel = RealtimeServerLogLevel(Cow::Borrowed("info"));

    /// Warnings and errors. Sent as `warn`.
    pub const WARNING: RealtimeServerLogLevel = RealtimeServerLogLevel(Cow::Borrowed("warn"));

    /// Errors only.
    pub const ERROR: RealtimeServerLogLevel = RealtimeServerLogLevel(Cow::Borrowed("error"));

    /// The level whose value is `level`, sent as it is.
    pub fn new<T>(level: T) -> Self
    where
        T: Into<String>,
    {
        RealtimeServerLogLevel(Cow::Owned(level.into()))
    }

    /// The value sent as the `log_level` query item.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}
