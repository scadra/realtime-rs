//! The WebSocket URL of a Realtime server.

use url::Url;

use crate::{ErrorKind, RealtimeError, Result};

/// The protocol version the client speaks, sent as `vsn`.
const PROTOCOL_VERSION: &str = "2.0.0";

/// Builds the WebSocket URL from the Realtime URL, such as
/// `https://<project>.supabase.co/realtime/v1`, as supabase-swift does:
/// `http` becomes `ws`, `https` becomes `wss`, the path gets `/websocket`,
/// and the query keeps its items and gets `apikey` and `vsn`.
///
/// Fails with [`ErrorKind::InvalidConfiguration`] for a URL that does not
/// parse, has no host, or has a scheme other than `http`, `https`, `ws` or
/// `wss`.
pub(crate) fn websocket_url(url: &str, api_key: &str) -> Result<String> {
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
    Ok(parsed.into())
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
            websocket_url("https://abc.supabase.co/realtime/v1", "key").unwrap(),
            "wss://abc.supabase.co/realtime/v1/websocket?apikey=key&vsn=2.0.0"
        );
    }

    #[test]
    fn turns_http_into_ws_and_keeps_the_port() {
        assert_eq!(
            websocket_url("http://127.0.0.1:54321/realtime/v1", "key").unwrap(),
            "ws://127.0.0.1:54321/realtime/v1/websocket?apikey=key&vsn=2.0.0"
        );
    }

    #[test]
    fn drops_a_trailing_slash_before_adding_the_path() {
        assert_eq!(
            websocket_url("https://abc.supabase.co/realtime/v1/", "key").unwrap(),
            "wss://abc.supabase.co/realtime/v1/websocket?apikey=key&vsn=2.0.0"
        );
    }

    #[test]
    fn keeps_the_query_items_of_the_url() {
        assert_eq!(
            websocket_url("wss://abc.supabase.co/realtime/v1?region=eu", "key").unwrap(),
            "wss://abc.supabase.co/realtime/v1/websocket?region=eu&apikey=key&vsn=2.0.0"
        );
    }

    #[test]
    fn escapes_a_key_with_reserved_characters() {
        assert_eq!(
            websocket_url("https://abc.supabase.co/realtime/v1", "a+b&c=d").unwrap(),
            "wss://abc.supabase.co/realtime/v1/websocket?apikey=a%2Bb%26c%3Dd&vsn=2.0.0"
        );
    }

    #[test]
    fn rejects_a_url_with_another_scheme() {
        let error = websocket_url("ftp://abc.supabase.co/realtime/v1", "key").unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidConfiguration, "{error:?}");
    }

    #[test]
    fn rejects_a_url_without_a_host() {
        let error = websocket_url("realtime/v1", "key").unwrap_err();
        assert_eq!(error.kind(), ErrorKind::InvalidConfiguration, "{error:?}");
    }
}
