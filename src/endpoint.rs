//! The WebSocket URL of a Realtime server.

use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use url::Url;

use crate::{ErrorKind, RealtimeError, RealtimeServerLogLevel, Result};

/// The protocol version the client speaks, sent as `vsn`.
const PROTOCOL_VERSION: &str = "2.0.0";

/// Builds the WebSocket URL from the Realtime URL, such as
/// `https://<project>.supabase.co/realtime/v1`, as supabase-swift does:
/// `http` becomes `ws`, `https` becomes `wss`, the path gets `/websocket`,
/// and the query keeps its items and gets `apikey`, `vsn`, and `log_level`
/// when it is set.
///
/// Fails with [`ErrorKind::InvalidConfiguration`] for a URL that does not
/// parse, has no host, or has a scheme other than `http`, `https`, `ws` or
/// `wss`.
pub(crate) fn websocket_url(
    url: &str,
    api_key: &str,
    log_level: Option<&RealtimeServerLogLevel>,
) -> Result<String> {
    let invalid = |why: &str| {
        RealtimeError::new(
            ErrorKind::InvalidConfiguration,
            format!("RealtimeClient configured with a URL that {why}: {url}"),
        )
    };
    let mut parsed =
        Url::parse(url).map_err(|error| invalid("does not parse").with_source(error))?;
    if !parsed.has_host() {
        return Err(invalid("has no scheme or host"));
    }
    let scheme = match parsed.scheme() {
        "http" | "ws" => "ws",
        "https" | "wss" => "wss",
        _ => return Err(invalid("has a scheme other than http, https, ws or wss")),
    };
    parsed
        .set_scheme(scheme)
        .map_err(|()| invalid("cannot take a WebSocket scheme"))?;
    let path = format!("{}/websocket", parsed.path().trim_end_matches('/'));
    parsed.set_path(&path);
    parsed
        .query_pairs_mut()
        .append_pair("apikey", api_key)
        .append_pair("vsn", PROTOCOL_VERSION);
    if let Some(level) = log_level {
        parsed
            .query_pairs_mut()
            .append_pair("log_level", level.as_str());
    }
    Ok(parsed.into())
}

/// The bytes a topic or an event keeps in its path segment: the
/// unreserved characters of RFC 3986, as supabase-swift's
/// `sbURLPathComponentAllowed`. Every other byte is percent-encoded, so a
/// `/` adds no path segment.
const PATH_SEGMENT: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'.')
    .remove(b'_')
    .remove(b'~');

/// Parses the Realtime URL for its REST endpoints: `ws` becomes `http` and
/// `wss` becomes `https`. [`websocket_url`] has checked it already.
pub(crate) fn rest_url(url: &str) -> Result<Url> {
    let invalid = || {
        RealtimeError::new(
            ErrorKind::InvalidConfiguration,
            format!("RealtimeClient configured with a URL that does not parse: {url}"),
        )
    };
    let mut parsed = Url::parse(url).map_err(|error| invalid().with_source(error))?;
    let scheme = match parsed.scheme() {
        "ws" => "http",
        "wss" => "https",
        other => other,
    }
    .to_owned();
    parsed.set_scheme(&scheme).map_err(|()| invalid())?;
    Ok(parsed)
}

/// The REST URL of a broadcast of `event` on `topic`, as supabase-swift's
/// `broadcastURL`: `<url>/api/broadcast/<topic>/events/<event>`, with the
/// query of `url` kept, and the pairs of `query`, such as `private=true`,
/// after it in order. (URL rules drop a topic or an event of `.` or `..`,
/// even percent-encoded, as in postgrest-rs.)
pub(crate) fn broadcast_url(url: &Url, topic: &str, event: &str, query: &[(&str, String)]) -> Url {
    let mut broadcast = url.clone();
    let path = format!(
        "{}/api/broadcast/{}/events/{}",
        url.path().trim_end_matches('/'),
        utf8_percent_encode(topic, PATH_SEGMENT),
        utf8_percent_encode(event, PATH_SEGMENT),
    );
    broadcast.set_path(&path);
    if !query.is_empty() {
        broadcast.query_pairs_mut().extend_pairs(query);
    }
    broadcast
}

#[cfg(test)]
mod tests {
    // On wasm32 the tests run in Node under wasm-bindgen-test.
    #[cfg(target_arch = "wasm32")]
    use wasm_bindgen_test::wasm_bindgen_test as test;

    use super::*;

    #[test]
    fn turns_https_into_wss_and_adds_the_key_and_version() {
        assert_eq!(
            websocket_url("https://abc.supabase.co/realtime/v1", "key", None).unwrap(),
            "wss://abc.supabase.co/realtime/v1/websocket?apikey=key&vsn=2.0.0"
        );
    }

    #[test]
    fn turns_http_into_ws_and_keeps_the_port() {
        assert_eq!(
            websocket_url("http://127.0.0.1:54321/realtime/v1", "key", None).unwrap(),
            "ws://127.0.0.1:54321/realtime/v1/websocket?apikey=key&vsn=2.0.0"
        );
    }

    #[test]
    fn drops_a_trailing_slash_before_adding_the_path() {
        assert_eq!(
            websocket_url("https://abc.supabase.co/realtime/v1/", "key", None).unwrap(),
            "wss://abc.supabase.co/realtime/v1/websocket?apikey=key&vsn=2.0.0"
        );
    }

    #[test]
    fn keeps_the_query_items_of_the_url() {
        assert_eq!(
            websocket_url("wss://abc.supabase.co/realtime/v1?region=eu", "key", None).unwrap(),
            "wss://abc.supabase.co/realtime/v1/websocket?region=eu&apikey=key&vsn=2.0.0"
        );
    }

    #[test]
    fn escapes_a_key_with_reserved_characters() {
        assert_eq!(
            websocket_url("https://abc.supabase.co/realtime/v1", "a+b&c=d", None).unwrap(),
            "wss://abc.supabase.co/realtime/v1/websocket?apikey=a%2Bb%26c%3Dd&vsn=2.0.0"
        );
    }

    #[test]
    fn adds_the_server_log_level_after_the_version() {
        assert_eq!(
            websocket_url(
                "https://abc.supabase.co/realtime/v1",
                "key",
                Some(&RealtimeServerLogLevel::WARNING),
            )
            .unwrap(),
            "wss://abc.supabase.co/realtime/v1/websocket?apikey=key&vsn=2.0.0&log_level=warn"
        );
    }

    #[test]
    fn rejects_a_url_with_another_scheme() {
        let error = websocket_url("ftp://abc.supabase.co/realtime/v1", "key", None).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidConfiguration, "{error:?}");
    }

    #[test]
    fn rejects_a_url_without_a_host() {
        let error = websocket_url("realtime/v1", "key", None).unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidConfiguration, "{error:?}");
    }

    #[test]
    fn builds_the_broadcast_url_of_an_event() {
        let url = rest_url("https://abc.supabase.co/realtime/v1").unwrap();
        assert_eq!(
            broadcast_url(&url, "room:lobby", "cursor", &[]).as_str(),
            "https://abc.supabase.co/realtime/v1/api/broadcast/room%3Alobby/events/cursor"
        );
    }

    #[test]
    fn encodes_a_slash_of_the_topic_or_the_event_as_part_of_its_segment() {
        let url = rest_url("http://127.0.0.1:54321/realtime/v1/").unwrap();
        assert_eq!(
            broadcast_url(&url, "a/b c", "x/y", &[]).as_str(),
            "http://127.0.0.1:54321/realtime/v1/api/broadcast/a%2Fb%20c/events/x%2Fy"
        );
    }

    #[test]
    fn asks_for_a_private_channel_after_the_query_of_the_realtime_url() {
        let url = rest_url("https://abc.supabase.co/realtime/v1?log=1").unwrap();
        assert_eq!(
            broadcast_url(&url, "room", "e", &[("private", "true".to_owned())]).as_str(),
            "https://abc.supabase.co/realtime/v1/api/broadcast/room/events/e?log=1&private=true"
        );
    }

    #[test]
    fn escapes_the_brackets_of_a_query_key() {
        let url = rest_url("https://abc.supabase.co/realtime/v1").unwrap();
        assert_eq!(
            broadcast_url(&url, "room", "e", &[("persist[ttl]", "60".to_owned())]).as_str(),
            "https://abc.supabase.co/realtime/v1/api/broadcast/room/events/e?persist%5Bttl%5D=60"
        );
    }

    #[test]
    fn keeps_the_query_of_the_realtime_url_in_the_broadcast_url() {
        let url = rest_url("https://abc.supabase.co/realtime/v1?region=eu").unwrap();
        assert_eq!(
            broadcast_url(&url, "room", "e", &[]).as_str(),
            "https://abc.supabase.co/realtime/v1/api/broadcast/room/events/e?region=eu"
        );
    }

    #[test]
    fn sends_the_broadcasts_of_a_ws_url_over_http() {
        assert_eq!(
            rest_url("ws://127.0.0.1:54321/realtime/v1")
                .unwrap()
                .as_str(),
            "http://127.0.0.1:54321/realtime/v1"
        );
    }

    #[test]
    fn sends_the_broadcasts_of_a_wss_url_over_https() {
        assert_eq!(
            rest_url("wss://abc.supabase.co/realtime/v1")
                .unwrap()
                .as_str(),
            "https://abc.supabase.co/realtime/v1"
        );
    }
}
