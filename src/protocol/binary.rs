//! Binary frames of protocol 2.0.0, which carry broadcasts.
//!
//! A client push (kind 3):
//! `[kind][join_ref_len][ref_len][topic_len][event_len][meta_len][encoding]`,
//! then the join ref, the ref, the topic, the event, the metadata and the
//! payload.
//!
//! A server broadcast (kind 4):
//! `[kind][topic_len][event_len][meta_len][encoding]`, then the topic, the
//! event, the metadata and the payload.
//!
//! Each length is one byte, so a header field holds at most 255 bytes.

use serde_json::{Map, Value};

use super::{DecodeError, EncodeError};

/// The most bytes of a header field: its length is one byte.
pub(crate) const MAX_HEADER_FIELD_BYTES: usize = u8::MAX as usize;

/// The kind byte of a broadcast the client pushes.
const USER_BROADCAST_PUSH: u8 = 3;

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
    /// The frame metadata, such as `{"replayed": true}`. `None` when the
    /// frame has none.
    pub(crate) meta: Option<Map<String, Value>>,
}

/// Encodes a broadcast push, with `metadata` when there is some. A header
/// field over 255 bytes does not fit.
pub(crate) fn encode_broadcast_push(
    join_ref: &str,
    ref_: &str,
    topic: &str,
    event: &str,
    payload: &FramePayload,
    metadata: Option<&Map<String, Value>>,
) -> Result<Vec<u8>, EncodeError> {
    let meta = metadata.map_or_else(Vec::new, |metadata| {
        serde_json::to_vec(metadata).expect("a JSON object always serializes")
    });
    let fields = [
        join_ref.as_bytes(),
        ref_.as_bytes(),
        topic.as_bytes(),
        event.as_bytes(),
        &meta,
    ];
    // A length is one byte, so a field longer than 255 bytes does not fit.
    let mut lengths = [0u8; 5];
    for (length, field) in lengths.iter_mut().zip(fields) {
        *length = u8::try_from(field.len()).map_err(|_| {
            EncodeError(format!(
                "Binary frame header fields must not exceed {MAX_HEADER_FIELD_BYTES} bytes each."
            ))
        })?;
    }
    let (encoding, raw_len) = match payload {
        FramePayload::Json(_) => (ENCODING_JSON, 0),
        FramePayload::Binary(bytes) => (ENCODING_BINARY, bytes.len()),
    };
    let fields_len: usize = fields.iter().map(|field| field.len()).sum();
    // A JSON payload is serialized into the frame, so its size is not known
    // here.
    let mut frame = Vec::with_capacity(7 + fields_len + raw_len);
    frame.push(USER_BROADCAST_PUSH);
    frame.extend_from_slice(&lengths);
    frame.push(encoding);
    for field in fields {
        frame.extend_from_slice(field);
    }
    match payload {
        FramePayload::Json(object) => {
            serde_json::to_writer(&mut frame, object).expect("a JSON object always serializes");
        }
        FramePayload::Binary(bytes) => frame.extend_from_slice(bytes),
    }
    Ok(frame)
}

/// Decodes a broadcast the server sent. The metadata, when there is some,
/// must be a JSON object.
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
    let meta = if meta.is_empty() {
        None
    } else {
        Some(json_object(meta, "metadata")?)
    };
    let payload = if encoding == ENCODING_JSON {
        FramePayload::Json(json_object(payload, "payload")?)
    } else {
        FramePayload::Binary(payload.to_vec())
    };
    Ok(DecodedBroadcast {
        topic: topic.to_owned(),
        event: event.to_owned(),
        payload,
        meta,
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

    /// A push with an empty JSON payload.
    fn push(join_ref: &str, ref_: &str, topic: &str, event: &str) -> Result<Vec<u8>, EncodeError> {
        encode_broadcast_push(
            join_ref,
            ref_,
            topic,
            event,
            &FramePayload::Json(Map::new()),
            None,
        )
    }

    #[test]
    fn encodes_a_json_push_byte_for_byte() {
        let frame = encode_broadcast_push(
            "1",
            "2",
            "t",
            "e",
            &FramePayload::Json(object(json!({"a": 1}))),
            None,
        )
        .unwrap();
        let mut expected = vec![3, 1, 1, 1, 1, 0, 1];
        expected.extend_from_slice(b"12te");
        expected.extend_from_slice(br#"{"a":1}"#);
        assert_eq!(frame, expected);
    }

    #[test]
    fn encodes_the_metadata_of_a_push_after_its_event() {
        let frame = encode_broadcast_push(
            "1",
            "2",
            "t",
            "e",
            &FramePayload::Json(object(json!({"a": 1}))),
            Some(&object(json!({"persist": true}))),
        )
        .unwrap();
        let mut expected = vec![3, 1, 1, 1, 1, 16, 1];
        expected.extend_from_slice(b"12te");
        expected.extend_from_slice(br#"{"persist":true}"#);
        expected.extend_from_slice(br#"{"a":1}"#);
        assert_eq!(frame, expected);
    }

    #[test]
    fn encodes_a_binary_push_byte_for_byte() {
        let frame = encode_broadcast_push(
            "1",
            "2",
            "t",
            "e",
            &FramePayload::Binary(vec![0xDE, 0xAD]),
            None,
        )
        .unwrap();
        let mut expected = vec![3, 1, 1, 1, 1, 0, 0];
        expected.extend_from_slice(b"12te");
        expected.extend_from_slice(&[0xDE, 0xAD]);
        assert_eq!(frame, expected);
    }

    #[test]
    fn accepts_header_fields_of_255_bytes() {
        let field = "x".repeat(255);
        assert!(push(&field, &field, &field, &field).is_ok());
    }

    #[test]
    fn rejects_header_fields_over_255_bytes() {
        let long = "x".repeat(256);
        let errors = [
            push(&long, "2", "t", "e"),
            push("1", &long, "t", "e"),
            push("1", "2", &long, "e"),
            push("1", "2", "t", &long),
        ]
        .map(|result| result.unwrap_err().to_string());
        assert_eq!(
            errors,
            ["Binary frame header fields must not exceed 255 bytes each."; 4]
        );
    }

    #[test]
    fn counts_bytes_not_characters() {
        // 128 characters of two bytes each: 256 bytes.
        assert!(push("1", "2", "t", &"é".repeat(128)).is_err());
    }

    /// What the client pushes, the server sends back with the same fields.
    #[test]
    fn a_push_and_a_broadcast_carry_the_same_fields() {
        let payload = FramePayload::Json(object(json!({"text": "hi 🎉"})));
        let pushed = encode_broadcast_push("", "", "realtime:room", "msg", &payload, None).unwrap();
        // The server drops the refs: kind 4, no ref lengths.
        let mut received = vec![USER_BROADCAST];
        received.extend_from_slice(&pushed[3..7]);
        received.extend_from_slice(&pushed[7..]);
        let broadcast = decode_binary(&received).unwrap();
        assert_eq!(
            (
                broadcast.topic.as_str(),
                broadcast.event.as_str(),
                broadcast.payload
            ),
            ("realtime:room", "msg", payload)
        );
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
                meta: None,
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
    fn keeps_the_metadata_of_a_broadcast() {
        let frame = server_frame("t", "e", br#"{"replayed":true}"#, 0, b"");
        assert_eq!(
            decode_binary(&frame).unwrap().meta,
            Some(object(json!({"replayed": true})))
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
