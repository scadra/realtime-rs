//! The broadcasts a channel receives, as supabase-swift's
//! `BroadcastMessage`.

use serde_json::{Map, Value};

use crate::protocol::{DecodedBroadcast, FramePayload};

/// A message sent to a channel with broadcast, from
/// [`RealtimeChannel::broadcasts`](crate::RealtimeChannel::broadcasts).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BroadcastMessage {
    pub(crate) event: String,
    pub(crate) payload: BroadcastPayload,
}

/// The payload of a [`BroadcastMessage`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum BroadcastPayload {
    /// A JSON payload, from a text frame or a JSON-encoded binary frame.
    Json(Value),
    /// Raw bytes from a binary frame.
    Binary(Vec<u8>),
}

impl BroadcastMessage {
    /// Reads the payload of a text `broadcast` message. `None` when it has
    /// no `event`.
    pub(crate) fn from_text(mut payload: Map<String, Value>) -> Option<BroadcastMessage> {
        let Some(Value::String(event)) = payload.remove("event") else {
            return None;
        };
        Some(BroadcastMessage {
            event,
            payload: BroadcastPayload::Json(payload.remove("payload").unwrap_or(Value::Null)),
        })
    }

    /// The message of a broadcast decoded from a binary frame.
    pub(crate) fn from_binary(broadcast: DecodedBroadcast) -> BroadcastMessage {
        BroadcastMessage {
            event: broadcast.event,
            payload: match broadcast.payload {
                FramePayload::Json(object) => BroadcastPayload::Json(Value::Object(object)),
                FramePayload::Binary(bytes) => BroadcastPayload::Binary(bytes),
            },
        }
    }

    /// The event name the sender chose.
    pub fn event(&self) -> &str {
        &self.event
    }

    /// The message payload.
    pub fn payload(&self) -> &BroadcastPayload {
        &self.payload
    }
}
