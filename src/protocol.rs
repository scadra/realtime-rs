//! The Realtime protocol 2.0.0 wire format: text frames hold a JSON array,
//! and binary frames carry broadcasts.

mod binary;
mod text;

use std::fmt;

use serde_json::{Map, Value};

pub(crate) use binary::{
    DecodedBroadcast, FramePayload, MAX_HEADER_FIELD_BYTES, decode_binary, encode_broadcast_push,
};
pub(crate) use text::{decode_text, encode_text};

/// One protocol message, whatever frame carried it. Its `Debug` hides the
/// `access_token` of the payload.
#[derive(Clone, PartialEq)]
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

impl fmt::Debug for Message {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut payload = self.payload.clone();
        if let Some(token) = payload.get_mut("access_token") {
            *token = Value::from("<redacted>");
        }
        f.debug_struct("Message")
            .field("join_ref", &self.join_ref)
            .field("ref_", &self.ref_)
            .field("topic", &self.topic)
            .field("event", &self.event)
            .field("payload", &payload)
            .finish()
    }
}

/// A message that cannot be put in a frame.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct EncodeError(pub(crate) String);

impl fmt::Display for EncodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A frame that is not a valid protocol message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DecodeError(pub(crate) String);

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}
