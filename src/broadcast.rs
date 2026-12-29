//! The broadcasts a channel receives, as supabase-swift's
//! `BroadcastMessage`.

use std::{fmt, marker::PhantomData};

use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use crate::{
    RealtimeError, Result,
    protocol::{DecodedBroadcast, FramePayload},
};

/// A type that is the payload of one broadcast event.
///
/// The type names its event, so one declaration sets the event name for
/// both sending and receiving: a typo in the name cannot make the two sides
/// disagree.
///
/// Set [`BroadcastEvent::EVENT`] to a fixed string. Clients in other
/// languages use the same name, so do not derive it from the type name. Do
/// not use `"*"`, which matches every broadcast on the channel: the client
/// logs a warning when a typed call uses it.
///
/// # Example
///
/// ```
/// # async fn run() -> supabase_realtime::Result<()> {
/// use serde::{Deserialize, Serialize};
/// use supabase_realtime::{BroadcastEvent, RealtimeClient};
///
/// #[derive(Deserialize, Serialize)]
/// struct Cursor {
///     x: f64,
///     y: f64,
/// }
///
/// impl BroadcastEvent for Cursor {
///     const EVENT: &'static str = "cursor";
/// }
///
/// let client = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key")?;
/// let channel = client.channel("room:lobby");
/// channel.subscribe().await?;
/// channel.broadcast_event(&Cursor { x: 10.0, y: 20.0 }).await?;
/// # Ok(())
/// # }
/// ```
pub trait BroadcastEvent {
    /// The broadcast event name on the wire.
    const EVENT: &'static str;
}

/// A [`BroadcastMessage`] of the event of `T`, from
/// [`RealtimeChannel::broadcasts_of`](crate::RealtimeChannel::broadcasts_of).
/// [`TypedBroadcastMessage::payload`] decodes it.
///
/// The client does not decode the payload before it delivers the message,
/// so a payload that does not decode never drops the message or ends the
/// stream: [`TypedBroadcastMessage::payload`] fails at the call instead.
pub struct TypedBroadcastMessage<T> {
    raw: BroadcastMessage,
    // No `T` is stored, so the message is `Send` and `Sync` for any `T`.
    event: PhantomData<fn() -> T>,
}

impl<T> TypedBroadcastMessage<T> {
    /// `raw`, read as a message of the event of `T`.
    pub(crate) fn new(raw: BroadcastMessage) -> Self {
        TypedBroadcastMessage {
            raw,
            event: PhantomData,
        }
    }

    /// The message as the server sent it.
    pub fn raw(&self) -> &BroadcastMessage {
        &self.raw
    }

    /// The message as the server sent it, which this one wraps.
    pub fn into_raw(self) -> BroadcastMessage {
        self.raw
    }
}

impl<T> TypedBroadcastMessage<T>
where
    T: DeserializeOwned,
{
    /// Decodes the payload as `T`, as [`BroadcastMessage::decode`].
    ///
    /// Fails with [`ErrorKind::Decoding`](crate::ErrorKind::Decoding) when
    /// the payload does not decode as `T`.
    pub fn payload(&self) -> Result<T> {
        self.raw.decode()
    }
}

impl<T> Clone for TypedBroadcastMessage<T> {
    fn clone(&self) -> Self {
        TypedBroadcastMessage {
            raw: self.raw.clone(),
            event: PhantomData,
        }
    }
}

impl<T> fmt::Debug for TypedBroadcastMessage<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TypedBroadcastMessage")
            .field("raw", &self.raw)
            .finish()
    }
}

/// The event of `T`, after a warning if it is `"*"`. The name is still
/// used, so the call behaves as its string-keyed form does.
pub(crate) fn checked_event<T>() -> &'static str
where
    T: BroadcastEvent,
{
    if T::EVENT == "*" {
        tracing::warn!(
            "{}::EVENT is \"*\", which matches every broadcast on the channel. Give \
             the type its own event name, or use the string-keyed broadcast API to listen \
             to every event.",
            std::any::type_name::<T>()
        );
    }
    T::EVENT
}

/// Whether `meta` marks a broadcast replayed: its `replayed` is `true`.
fn is_replayed(meta: Option<&Map<String, Value>>) -> bool {
    meta.and_then(|meta| meta.get("replayed"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

/// A message sent to a channel with broadcast, from
/// [`RealtimeChannel::broadcasts`](crate::RealtimeChannel::broadcasts).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct BroadcastMessage {
    pub(crate) event: String,
    pub(crate) payload: BroadcastPayload,
    pub(crate) replayed: bool,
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
    /// Reads the payload of a text `broadcast` message, and whether its
    /// `meta` marks it replayed. `None` when it has no `event`.
    pub(crate) fn from_text(mut payload: Map<String, Value>) -> Option<BroadcastMessage> {
        let Some(Value::String(event)) = payload.remove("event") else {
            return None;
        };
        let replayed = is_replayed(payload.get("meta").and_then(Value::as_object));
        Some(BroadcastMessage {
            event,
            payload: BroadcastPayload::Json(payload.remove("payload").unwrap_or(Value::Null)),
            replayed,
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
            replayed: is_replayed(broadcast.meta.as_ref()),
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

    /// Whether the server replayed this message from history when the
    /// channel joined.
    pub fn is_replayed(&self) -> bool {
        self.replayed
    }

    /// Decodes the payload as `T`. A [`BroadcastPayload::Binary`] payload is
    /// read as JSON.
    ///
    /// Fails with [`ErrorKind::Decoding`](crate::ErrorKind::Decoding) when
    /// the payload does not decode as `T`; the `serde_json` error is its
    /// source.
    ///
    /// # Example
    ///
    /// ```
    /// # async fn run() -> supabase_realtime::Result<()> {
    /// use serde::Deserialize;
    /// use supabase_realtime::RealtimeClient;
    ///
    /// #[derive(Deserialize)]
    /// struct Cursor {
    ///     x: i32,
    ///     y: i32,
    /// }
    ///
    /// let client = RealtimeClient::new("https://abc.supabase.co/realtime/v1", "anon-key")?;
    /// let channel = client.channel("room:lobby");
    /// let mut cursors = channel.broadcasts("cursor");
    /// channel.subscribe().await?;
    /// while let Some(message) = cursors.next().await {
    ///     let cursor: Cursor = message.decode()?;
    ///     println!("{}, {}", cursor.x, cursor.y);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub fn decode<T>(&self) -> Result<T>
    where
        T: DeserializeOwned,
    {
        let decoded = match &self.payload {
            BroadcastPayload::Json(value) => T::deserialize(value),
            BroadcastPayload::Binary(bytes) => serde_json::from_slice(bytes),
        };
        decoded.map_err(|error| {
            RealtimeError::broadcast_decoding(&self.event, std::any::type_name::<T>())
                .with_source(error)
        })
    }
}

#[cfg(test)]
mod tests {
    // On wasm32 the tests run in Node under wasm-bindgen-test.
    #[cfg(target_arch = "wasm32")]
    use wasm_bindgen_test::wasm_bindgen_test as test;

    use std::error::Error;

    use serde_json::json;

    use super::*;
    use crate::ErrorKind;

    /// A position, as an app reads it from a broadcast.
    #[derive(Debug, PartialEq, serde::Deserialize)]
    struct Cursor {
        x: i32,
    }

    /// A message of the event `cursor` with `payload`.
    fn message(payload: BroadcastPayload) -> BroadcastMessage {
        BroadcastMessage {
            event: "cursor".to_owned(),
            payload,
            replayed: false,
        }
    }

    #[test]
    fn decodes_a_json_payload_as_a_type() {
        let cursor: Cursor = message(BroadcastPayload::Json(json!({"x": 1})))
            .decode()
            .unwrap();
        assert_eq!(cursor, Cursor { x: 1 });
    }

    #[test]
    fn decodes_raw_bytes_as_json() {
        let cursor: Cursor = message(BroadcastPayload::Binary(br#"{"x":2}"#.to_vec()))
            .decode()
            .unwrap();
        assert_eq!(cursor, Cursor { x: 2 });
    }

    #[test]
    fn fails_with_the_event_and_the_type_a_payload_did_not_decode_as() {
        let error = message(BroadcastPayload::Json(json!({"y": 1})))
            .decode::<Cursor>()
            .unwrap_err();
        assert_eq!(
            (error.kind(), error.message(), error.source().is_some()),
            (
                ErrorKind::Decoding,
                // The text of `type_name` may change between compilers.
                format!(
                    "broadcast \"cursor\" did not decode as {}",
                    std::any::type_name::<Cursor>()
                )
                .as_str(),
                true
            )
        );
    }

    #[test]
    fn fails_for_raw_bytes_that_are_not_json() {
        let error = message(BroadcastPayload::Binary(vec![0xFF]))
            .decode::<Cursor>()
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::Decoding);
    }
}
