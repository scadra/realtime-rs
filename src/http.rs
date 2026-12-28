//! The REST endpoint of broadcasts, as supabase-swift's `httpSend`.

use url::Url;

use crate::{ErrorKind, RealtimeError, Result, endpoint, machine::AccessToken};

/// The HTTP client of a [`RealtimeClient`](crate::RealtimeClient), for
/// [`RealtimeChannel::http_send`](crate::RealtimeChannel::http_send).
pub(crate) struct Http {
    client: reqwest::Client,
    /// The Realtime URL, with an `http` or `https` scheme.
    url: Url,
    api_key: String,
    /// The value of `X-Client-Info`.
    client_info: &'static str,
}

impl Http {
    /// The client of the Realtime URL `url`, which sends `api_key` and
    /// `client_info` with every request.
    pub(crate) fn new(url: &str, api_key: String, client_info: &'static str) -> Result<Http> {
        Ok(Http {
            client: client()?,
            url: endpoint::rest_url(url)?,
            api_key,
            client_info,
        })
    }

    /// Posts `body` as a broadcast of `event` on `topic`, with the pairs of
    /// `query` after the query of the URL, the content type `content_type` and
    /// `token`, when there is one, as a bearer. A `202` is the server's
    /// acceptance; any other status fails with [`ErrorKind::Server`] and the
    /// message of the body.
    pub(crate) async fn send(
        &self,
        topic: &str,
        event: &str,
        query: &[(&str, String)],
        body: Vec<u8>,
        content_type: &'static str,
        token: Option<&AccessToken>,
    ) -> Result<()> {
        let mut request = self
            .client
            .post(endpoint::broadcast_url(&self.url, topic, event, query))
            .header("apikey", &self.api_key)
            .header("X-Client-Info", self.client_info)
            .header("Content-Type", content_type);
        if let Some(token) = token {
            request = request.bearer_auth(token.as_str());
        }
        let response = request.body(body).send().await.map_err(|error| {
            RealtimeError::new(ErrorKind::Transport, error.to_string()).with_source(error)
        })?;
        let status = response.status().as_u16();
        if status == 202 {
            return Ok(());
        }
        // A body that does not read keeps the status as the message.
        let body = response.bytes().await.unwrap_or_default();
        Err(RealtimeError::new(
            ErrorKind::Server,
            refusal_message(status, &body),
        ))
    }
}

/// The message of a refused request, as supabase-swift's `httpSend`: the
/// `error` or the `message` of a JSON body, or the status code.
fn refusal_message(status: u16, body: &[u8]) -> String {
    let message = serde_json::from_slice::<serde_json::Value>(body)
        .ok()
        .and_then(|body| {
            ["error", "message"]
                .iter()
                .find_map(|key| body.get(key)?.as_str().map(str::to_owned))
        });
    message.unwrap_or_else(|| format!("Status Code: {status}"))
}

/// The reqwest client. On native targets a redirect to another origin is not
/// followed, as in postgrest-rs, so no other host receives the key or the
/// payload, no request sends a `Referer` or is replayed, and the TLS is
/// rustls with ring and the webpki roots, as the WebSocket of
/// tokio-tungstenite.
fn client() -> Result<reqwest::Client> {
    // wasm32 sends through the `fetch` of its JavaScript host, which does TLS
    // and follows redirects itself.
    #[cfg(target_arch = "wasm32")]
    let builder = reqwest::Client::builder();
    // Native targets bring their own TLS and redirect policy.
    #[cfg(not(target_arch = "wasm32"))]
    let builder = {
        use reqwest::redirect::Policy;

        let mut roots = rustls::RootCertStore::empty();
        roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        // rustls 0.23.48 deprecates its ring provider, which has no
        // post-quantum key exchange, and offers no other: tokio-tungstenite
        // uses it for the WebSocket too, and aws-lc-rs needs a C toolchain.
        #[allow(deprecated)]
        let provider = rustls::crypto::ring::default_provider();
        let tls = rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(provider))
            .with_safe_default_protocol_versions()
            .map_err(|error| configuration_error().with_source(error))?
            .with_root_certificates(roots)
            .with_no_client_auth();
        let default = Policy::default();
        let policy = Policy::custom(move |attempt| {
            let origin = attempt.previous().first().map(url::Url::origin);
            if origin.as_ref() == Some(&attempt.url().origin()) {
                default.redirect(attempt)
            } else {
                attempt.stop()
            }
        });
        // A replay can deliver the broadcast twice, and reqwest replays some
        // refused HTTP/2 requests once an app enables its `http2` feature.
        reqwest::Client::builder()
            .tls_backend_preconfigured(tls)
            .redirect(policy)
            .retry(reqwest::retry::never())
            .referer(false)
    };
    builder
        .build()
        .map_err(|error| configuration_error().with_source(error))
}

/// The error of an HTTP client that does not build.
fn configuration_error() -> RealtimeError {
    RealtimeError::new(
        ErrorKind::InvalidConfiguration,
        "RealtimeClient could not build its HTTP client",
    )
}

#[cfg(test)]
mod tests {
    // On wasm32 the tests run in Node under wasm-bindgen-test.
    #[cfg(target_arch = "wasm32")]
    use wasm_bindgen_test::wasm_bindgen_test as test;

    use super::*;

    #[test]
    fn reads_the_error_of_a_refusal() {
        assert_eq!(
            refusal_message(400, br#"{"error":"bad topic"}"#),
            "bad topic"
        );
    }

    #[test]
    fn reads_the_message_of_a_refusal_without_an_error() {
        assert_eq!(refusal_message(401, br#"{"message":"denied"}"#), "denied");
    }

    #[test]
    fn reads_the_status_of_a_refusal_whose_body_is_not_json() {
        assert_eq!(refusal_message(500, b"oops"), "Status Code: 500");
    }
}
