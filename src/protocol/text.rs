//! Text frames of protocol 2.0.0: a JSON array
//! `[join_ref, ref, topic, event, payload]`.
//!
//! Every message that is not a binary broadcast travels this way, in both
//! directions. The server may also send a broadcast as a text frame.

use serde_json::Value;

use super::{DecodeError, Message};

/// Encodes `message` as a text frame.
pub(crate) fn encode_text(message: &Message) -> String {
    // A tuple of references serializes as the array without copying the payload.
    serde_json::to_string(&(
        &message.join_ref,
        &message.ref_,
        &message.topic,
        &message.event,
        &message.payload,
    ))
    .expect("strings and a JSON object always serialize")
}

/// Decodes a text frame.
///
/// As in supabase-swift, a `join_ref` or `ref` that is not a string decodes
/// as `None`. The topic and the event must be strings, and the payload an
/// object.
pub(crate) fn decode_text(text: &str) -> Result<Message, DecodeError> {
    let value: Value =
        serde_json::from_str(text).map_err(|e| DecodeError(format!("invalid JSON: {e}")))?;
    let Value::Array(fields) = value else {
        return Err(DecodeError("expected a JSON array".to_owned()));
    };
    let [join_ref, ref_, topic, event, payload] =
        <[Value; 5]>::try_from(fields).map_err(|fields| {
            DecodeError(format!(
                "expected JSON array with 5 elements, got {}",
                fields.len()
            ))
        })?;
    let reference = |value: Value| match value {
        Value::String(s) => Some(s),
        _ => None,
    };
    let Value::String(topic) = topic else {
        return Err(DecodeError(
            "expected string for topic at index 2".to_owned(),
        ));
    };
    let Value::String(event) = event else {
        return Err(DecodeError(
            "expected string for event at index 3".to_owned(),
        ));
    };
    let Value::Object(payload) = payload else {
        return Err(DecodeError(
            "expected object for payload at index 4".to_owned(),
        ));
    };
    Ok(Message {
        join_ref: reference(join_ref),
        ref_: reference(ref_),
        topic,
        event,
        payload,
    })
}

#[cfg(test)]
mod tests {
    // On wasm32 the tests run in Node under wasm-bindgen-test.
    #[cfg(target_arch = "wasm32")]
    use wasm_bindgen_test::wasm_bindgen_test as test;

    use serde_json::{Map, Value, json};

    use super::*;

    /// The map inside `value`, which must be an object.
    fn object(value: Value) -> Map<String, Value> {
        match value {
            Value::Object(map) => map,
            other => panic!("not an object: {other}"),
        }
    }

    /// A message with these fields; `payload` must be an object.
    fn message(
        join_ref: Option<&str>,
        ref_: Option<&str>,
        topic: &str,
        event: &str,
        payload: Value,
    ) -> Message {
        Message {
            join_ref: join_ref.map(str::to_owned),
            ref_: ref_.map(str::to_owned),
            topic: topic.to_owned(),
            event: event.to_owned(),
            payload: object(payload),
        }
    }

    /// The error message of decoding `text`.
    fn error(text: &str) -> String {
        decode_text(text).unwrap_err().to_string()
    }

    /// The encoded frame, read back as JSON: the comparison does not depend on
    /// the order of the payload's keys.
    fn encoded(message: &Message) -> Value {
        serde_json::from_str(&encode_text(message)).unwrap()
    }

    #[test]
    fn encodes_the_five_fields_in_order() {
        let join = message(
            Some("1"),
            Some("1"),
            "realtime:room",
            "phx_join",
            json!({"config": {"private": false}, "access_token": "t"}),
        );
        assert_eq!(
            encoded(&join),
            json!(["1", "1", "realtime:room", "phx_join", {"config": {"private": false}, "access_token": "t"}])
        );
    }

    #[test]
    fn encodes_missing_refs_as_null() {
        let heartbeat = message(None, Some("3"), "phoenix", "heartbeat", json!({}));
        assert_eq!(
            encoded(&heartbeat),
            json!([null, "3", "phoenix", "heartbeat", {}])
        );
    }

    #[test]
    fn decodes_a_reply() {
        let reply =
            decode_text(r#"["1","2","realtime:test","phx_reply",{"status":"ok","response":{}}]"#)
                .unwrap();
        assert_eq!(
            reply,
            message(
                Some("1"),
                Some("2"),
                "realtime:test",
                "phx_reply",
                json!({"status": "ok", "response": {}})
            )
        );
    }

    #[test]
    fn decodes_null_refs_as_none() {
        let push = decode_text(r#"[null,null,"realtime:room","presence_diff",{}]"#).unwrap();
        assert_eq!(push.join_ref, None);
        assert_eq!(push.ref_, None);
    }

    /// As in supabase-swift: a ref of another type is not an error.
    #[test]
    fn decodes_refs_of_another_type_as_none() {
        let push = decode_text(r#"[1,2,"realtime:room","broadcast",{}]"#).unwrap();
        assert_eq!(push.join_ref, None);
        assert_eq!(push.ref_, None);
    }

    #[test]
    fn round_trips_every_event_the_core_sends_or_reads() {
        let messages = [
            message(
                Some("1"),
                Some("1"),
                "realtime:room",
                "phx_join",
                json!({"config": {"broadcast": {"ack": false, "self": false}}, "access_token": "t", "version": "realtime-rs/0.1.0"}),
            ),
            message(
                Some("1"),
                Some("1"),
                "realtime:room",
                "phx_reply",
                json!({"status": "ok", "response": {"postgres_changes": []}}),
            ),
            message(None, Some("2"), "phoenix", "heartbeat", json!({})),
            message(
                Some("1"),
                Some("3"),
                "realtime:room",
                "phx_leave",
                json!({}),
            ),
            message(
                Some("1"),
                Some("4"),
                "realtime:room",
                "access_token",
                json!({"access_token": "new"}),
            ),
            message(
                Some("1"),
                None,
                "realtime:room",
                "presence_diff",
                json!({"joins": {"u1": {"metas": [{"phx_ref": "a"}]}}, "leaves": {}}),
            ),
            message(Some("1"), None, "realtime:room", "phx_close", json!({})),
        ];
        for original in messages {
            assert_eq!(
                decode_text(&encode_text(&original)).unwrap(),
                original,
                "{}",
                original.event
            );
        }
    }

    #[test]
    fn keeps_unicode_and_escapes() {
        let original = message(
            None,
            Some("1"),
            "realtime:café",
            "broadcast",
            json!({"text": "a \"quote\", a \\ and 🎉"}),
        );
        assert_eq!(decode_text(&encode_text(&original)).unwrap(), original);
    }

    #[test]
    fn rejects_text_that_is_not_json() {
        assert!(error("not json").starts_with("invalid JSON: "));
    }

    #[test]
    fn rejects_json_that_is_not_an_array() {
        assert_eq!(error(r#"{"topic":"t"}"#), "expected a JSON array");
    }

    /// The messages of supabase-swift's serializer, lowercase.
    #[test]
    fn rejects_arrays_of_another_length() {
        assert_eq!(
            error("[1, 2, 3]"),
            "expected JSON array with 5 elements, got 3"
        );
        assert_eq!(
            error(r#"[null, null, "t", "e", {}, "extra"]"#),
            "expected JSON array with 5 elements, got 6"
        );
    }

    #[test]
    fn rejects_a_topic_that_is_not_a_string() {
        assert_eq!(
            error(r#"[null, null, 1, "e", {}]"#),
            "expected string for topic at index 2"
        );
    }

    #[test]
    fn rejects_an_event_that_is_not_a_string() {
        assert_eq!(
            error(r#"[null, null, "t", null, {}]"#),
            "expected string for event at index 3"
        );
    }

    #[test]
    fn rejects_a_payload_that_is_not_an_object() {
        assert_eq!(
            error(r#"[null, null, "t", "e", []]"#),
            "expected object for payload at index 4"
        );
    }
}
