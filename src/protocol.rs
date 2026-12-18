//! The Realtime protocol 2.0.0 wire format: text frames hold a JSON array.

mod text;

use std::fmt;

use serde_json::{Map, Value};

pub(crate) use text::{decode_text, encode_text};

/// One protocol message, whatever frame carried it.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Message {
    /// The `ref` of the `phx_join` that opened the channel. `None` for a
    /// message outside a channel, such as a heartbeat.
    pub(crate) join_ref: Option<String>,
    /// The message's own reference, which its reply carries. `None` for a
    /// server push that expects no reply.
    pub(crate) ref_: Option<String>,
    pub(crate) topic: String,
    pub(crate) event: String,
    pub(crate) payload: Map<String, Value>,
}

/// A frame that is not a valid protocol message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DecodeError(pub(crate) String);

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
