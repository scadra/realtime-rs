//! Binary frames of protocol 2.0.0, which carry broadcasts.
//!
//! A server broadcast (kind 4):
//! `[kind][topic_len][event_len][meta_len][encoding]`, then the topic, the
//! event, the metadata and the payload.
//!
//! Each length is one byte, so a header field holds at most 255 bytes.

use serde_json::{Map, Value};

use super::DecodeError;

/// The kind byte of a broadcast the server sends.
const USER_BROADCAST: u8 = 4;

/// The encoding byte of a raw payload.
const ENCODING_BINARY: u8 = 0;

/// The encoding byte of a JSON payload.
const ENCODING_JSON: u8 = 1;

/// The payload of a binary frame.
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum FramePayload {
    /// A JSON object.
    Json(Map<String, Value>),
    /// Raw bytes.
    Binary(Vec<u8>),
}

/// A broadcast the server sent in a binary frame.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct DecodedBroadcast {
    /// The topic on the wire, with its `realtime:` prefix.
    pub(crate) topic: String,
    pub(crate) event: String,
    pub(crate) payload: FramePayload,
}

/// Decodes a broadcast the server sent. The metadata must be a JSON object,
/// which is not kept yet.
pub(crate) fn decode_binary(frame: &[u8]) -> Result<DecodedBroadcast, DecodeError> {
    let error = |message: &str| DecodeError(message.to_owned());
    let [kind, topic_len, event_len, meta_len, encoding, ..] = *frame else {
        return Err(DecodeError(format!(
            "Binary frame too short: {} bytes.",
            frame.len()
        )));
    };
    if kind != USER_BROADCAST {
        return Err(DecodeError(format!(
            "Unexpected binary frame kind: {kind}, expected {USER_BROADCAST}."
        )));
    }
    if encoding != ENCODING_JSON && encoding != ENCODING_BINARY {
        return Err(DecodeError(format!(
            "Unknown payload encoding: {encoding}."
        )));
    }
    let rest = &frame[5..];
    let (topic_len, event_len, meta_len) = (
        usize::from(topic_len),
        usize::from(event_len),
        usize::from(meta_len),
    );
    if rest.len() < topic_len + event_len + meta_len {
        return Err(error("Binary frame too short for declared field lengths."));
    }
    let (topic, rest) = rest.split_at(topic_len);
    let (event, rest) = rest.split_at(event_len);
    let (meta, payload) = rest.split_at(meta_len);

    let topic =
        std::str::from_utf8(topic).map_err(|_| error("Failed to decode topic as UTF-8."))?;
    let event =
        std::str::from_utf8(event).map_err(|_| error("Failed to decode event as UTF-8."))?;
    if !meta.is_empty() {
        json_object(meta, "metadata")?;
    }
    let payload = if encoding == ENCODING_JSON {
        FramePayload::Json(json_object(payload, "payload")?)
    } else {
        FramePayload::Binary(payload.to_vec())
    };
    Ok(DecodedBroadcast {
        topic: topic.to_owned(),
        event: event.to_owned(),
        payload,
    })
}

/// Reads `bytes` as a JSON object; `field` names it in the error.
fn json_object(bytes: &[u8], field: &str) -> Result<Map<String, Value>, DecodeError> {
    match serde_json::from_slice(bytes) {
        Ok(Value::Object(object)) => Ok(object),
        Ok(_) => Err(DecodeError(format!("Expected object for {field}."))),
        Err(e) => Err(DecodeError(format!("Invalid JSON in {field}: {e}"))),
    }
}

#[cfg(test)]
mod tests {
    // On wasm32 the tests run in Node under wasm-bindgen-test.
    #[cfg(target_arch = "wasm32")]
    use wasm_bindgen_test::wasm_bindgen_test as test;

    use serde_json::json;

    use super::*;

    /// The map inside `value`, which must be an object.
    fn object(value: Value) -> Map<String, Value> {
        match value {
            Value::Object(map) => map,
            other => panic!("not an object: {other}"),
        }
    }

    /// A server frame (kind 4) built by hand, as supabase-swift's tests do.
    fn server_frame(
        topic: &str,
        event: &str,
        meta: &[u8],
        encoding: u8,
        payload: &[u8],
    ) -> Vec<u8> {
        let mut frame = vec![
            USER_BROADCAST,
            u8::try_from(topic.len()).unwrap(),
            u8::try_from(event.len()).unwrap(),
            u8::try_from(meta.len()).unwrap(),
            encoding,
        ];
        frame.extend_from_slice(topic.as_bytes());
        frame.extend_from_slice(event.as_bytes());
        frame.extend_from_slice(meta);
        frame.extend_from_slice(payload);
        frame
    }

    /// The error message of decoding `frame`.
    fn decode_error(frame: &[u8]) -> String {
        decode_binary(frame).unwrap_err().to_string()
    }

    #[test]
    fn decodes_a_json_broadcast() {
        let frame = server_frame("realtime:test", "my_event", b"", 1, br#"{"count":42}"#);
        assert_eq!(
            decode_binary(&frame).unwrap(),
            DecodedBroadcast {
                topic: "realtime:test".into(),
                event: "my_event".into(),
                payload: FramePayload::Json(object(json!({"count": 42}))),
            }
        );
    }

    #[test]
    fn decodes_a_binary_broadcast() {
        let frame = server_frame("realtime:test", "bin", b"", 0, &[0xDE, 0xAD, 0xBE, 0xEF]);
        assert_eq!(
            decode_binary(&frame).unwrap().payload,
            FramePayload::Binary(vec![0xDE, 0xAD, 0xBE, 0xEF])
        );
    }

    #[test]
    fn decodes_a_binary_payload_after_its_metadata() {
        let frame = server_frame("realtime:test", "evt", br#"{"key":"val"}"#, 0, &[0x01]);
        assert_eq!(
            decode_binary(&frame).unwrap().payload,
            FramePayload::Binary(vec![0x01])
        );
    }

    #[test]
    fn rejects_the_metadata_of_a_binary_payload_that_is_not_an_object() {
        assert_eq!(
            decode_error(&server_frame("t", "e", b"[1]", 0, b"")),
            "Expected object for metadata."
        );
    }

    #[test]
    fn decodes_an_empty_binary_payload() {
        let frame = server_frame("t", "e", b"", 0, b"");
        assert_eq!(
            decode_binary(&frame).unwrap().payload,
            FramePayload::Binary(vec![])
        );
    }

    /// A broadcast from the database: `id` and `replayed` in the metadata.
    #[test]
    fn decodes_a_broadcast_with_metadata() {
        let frame = server_frame(
            "realtime:test",
            "INSERT",
            br#"{"id":"0b8a1e2c-77c4-4f1b-9d2a-3f5e6a7b8c9d","replayed":true}"#,
            1,
            br#"{"record":{"id":1}}"#,
        );
        assert_eq!(
            decode_binary(&frame).unwrap().payload,
            FramePayload::Json(object(json!({"record": {"id": 1}})))
        );
    }

    #[test]
    fn decodes_metadata_of_255_bytes() {
        let prefix = r#"{"id":""#;
        let suffix = r#""}"#;
        let id = "x".repeat(255 - prefix.len() - suffix.len());
        let meta = format!("{prefix}{id}{suffix}");
        assert_eq!(meta.len(), 255);
        let frame = server_frame("realtime:test", "evt", meta.as_bytes(), 1, b"{}");
        assert_eq!(decode_binary(&frame).unwrap().event, "evt");
    }

    /// The messages of supabase-swift's serializer.
    #[test]
    fn rejects_a_frame_shorter_than_its_header() {
        assert_eq!(decode_error(&[4, 1]), "Binary frame too short: 2 bytes.");
    }

    #[test]
    fn rejects_another_kind() {
        assert_eq!(
            decode_error(&[3, 0, 0, 0, 1]),
            "Unexpected binary frame kind: 3, expected 4."
        );
    }

    #[test]
    fn rejects_an_unknown_encoding() {
        assert_eq!(
            decode_error(&[4, 0, 0, 0, 0xFF]),
            "Unknown payload encoding: 255."
        );
    }

    #[test]
    fn rejects_lengths_longer_than_the_frame() {
        let mut frame = server_frame("t", "e", b"", 1, b"{}");
        frame[3] = 255;
        assert_eq!(
            decode_error(&frame),
            "Binary frame too short for declared field lengths."
        );
    }

    /// The frame `server_frame("", "", ...)` with one invalid UTF-8 byte in
    /// the field whose length is at `length_index`.
    fn frame_with_invalid_utf8(length_index: usize) -> Vec<u8> {
        let mut frame = server_frame("", "", b"", 1, b"{}");
        frame[length_index] = 1;
        frame.insert(5, 0xFF);
        frame
    }

    #[test]
    fn rejects_a_topic_that_is_not_utf8() {
        assert_eq!(
            decode_error(&frame_with_invalid_utf8(1)),
            "Failed to decode topic as UTF-8."
        );
    }

    #[test]
    fn rejects_an_event_that_is_not_utf8() {
        assert_eq!(
            decode_error(&frame_with_invalid_utf8(2)),
            "Failed to decode event as UTF-8."
        );
    }

    #[test]
    fn rejects_metadata_that_is_not_an_object() {
        assert_eq!(
            decode_error(&server_frame("t", "e", b"[1]", 1, b"{}")),
            "Expected object for metadata."
        );
    }

    #[test]
    fn rejects_a_json_payload_that_is_not_an_object() {
        assert_eq!(
            decode_error(&server_frame("t", "e", b"", 1, b"[1]")),
            "Expected object for payload."
        );
    }

    #[test]
    fn rejects_invalid_json_in_metadata() {
        assert!(
            decode_error(&server_frame("t", "e", b"{", 1, b"{}"))
                .starts_with("Invalid JSON in metadata: ")
        );
    }

    #[test]
    fn rejects_invalid_json_in_a_json_payload() {
        assert!(
            decode_error(&server_frame("t", "e", b"", 1, b"{"))
                .starts_with("Invalid JSON in payload: ")
        );
    }
}
