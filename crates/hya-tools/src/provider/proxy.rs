//! Per-provider HTTP proxy (`proxy` in `models.toml`).
//!
//! reqwest is built without its `socks` feature, so only `http://` and
//! `https://` proxies work. A proxy URL may carry credentials; every function
//! here keeps them out of the strings it returns for display.

/// Checks that `raw` is an `http://` or `https://` proxy URL with a host.
///
/// The error never contains the URL, because the URL may hold credentials.
///
/// * `raw` - the configured proxy URL.
pub fn validate_proxy_url(raw: &str) -> Result<(), String> {
    let u = url::Url::parse(raw.trim()).map_err(|e| format!("invalid proxy URL: {e}"))?;
    if !matches!(u.scheme(), "http" | "https") || u.host_str().is_none() {
        return Err("invalid proxy URL: use http:// or https:// with a host".into());
    }
    Ok(())
}

/// Returns `raw` with any credentials replaced by `***`, safe to log or send
/// to a client.
///
/// * `raw` - the configured proxy URL.
#[must_use]
pub fn redact_proxy_url(raw: &str) -> String {
    let raw = raw.trim();
    let Ok(mut u) = url::Url::parse(raw) else {
        return "<invalid proxy URL>".into();
    };
    if u.username().is_empty() && u.password().is_none() {
        return raw.into();
    }
    // Both setters only fail for URLs that cannot carry userinfo, which an
    // http(s) URL with a host can; the fallback hides the whole URL anyway.
    if u.set_username("***").is_err() || u.set_password(None).is_err() {
        return "<proxy URL>".into();
    }
    u.into()
}

/// Routes every request of `builder` through `proxy`, ahead of the
/// `HTTPS_PROXY` / `HTTP_PROXY` environment, and leaves the builder alone
/// when `proxy` is `None`.
///
/// * `builder` - the client under construction.
/// * `proxy` - the provider's configured proxy URL.
pub fn apply_proxy(
    builder: reqwest::ClientBuilder,
    proxy: Option<&str>,
) -> Result<reqwest::ClientBuilder, String> {
    let Some(raw) = proxy else {
        return Ok(builder);
    };
    validate_proxy_url(raw)?;
    // `Proxy::all` ignores `NO_PROXY`: the person named this proxy for the
    // provider on purpose.
    let p = reqwest::Proxy::all(raw.trim()).map_err(|e| format!("invalid proxy URL: {e}"))?;
    Ok(builder.proxy(p))
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use crate::provider::{
        AuthPresence, CatalogDiscoveryRequest, CompletionRequest, HttpProvider, OAuthHttpClient,
        OpenAiChatProtocol, Provider, ProviderDiscoveryOutcome, ReqwestOAuthHttpClient,
        discover_models,
    };
    use futures::StreamExt as _;
    use http_body_util::Full;
    use hya_native_v3_wire::domain::{MessageId, ModelRef, SessionId};
    use hyper::{Response, server::conn::http1, service::service_fn};
    use hyper_util::rt::TokioIo;
    use std::{
        collections::BTreeMap,
        convert::Infallible,
        sync::{Arc, Mutex},
    };
    use tokio::net::TcpListener;

    /// A stand-in HTTP proxy that records each request's target (the
    /// absolute URL a real proxy would forward to) and answers every
    /// request with `body`.
    ///
    /// * `content_type` - the reply's content type.
    /// * `body` - the reply body.
    async fn fake_proxy(
        content_type: &'static str,
        body: &'static str,
    ) -> (String, Arc<Mutex<Vec<String>>>, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let log = Arc::clone(&log);
                tokio::spawn(async move {
                    let _ = http1::Builder::new()
                        .serve_connection(
                            TokioIo::new(socket),
                            service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
                                let log = Arc::clone(&log);
                                async move {
                                    log.lock().unwrap().push(req.uri().to_string());
                                    Ok::<_, Infallible>(
                                        Response::builder()
                                            .header("content-type", content_type)
                                            .body(Full::new(hyper::body::Bytes::from_static(
                                                body.as_bytes(),
                                            )))
                                            .unwrap(),
                                    )
                                }
                            }),
                        )
                        .await;
                });
            }
        });
        (url, seen, task)
    }

    fn request() -> CompletionRequest {
        CompletionRequest {
            model: ModelRef::new("gpt-test"),
            messages: Vec::new(),
            tools: Vec::new(),
            system: None,
            max_output_tokens: None,
            temperature: None,
            reasoning: None,
            headers: BTreeMap::new(),
            account_selector: None,
            skip_transient_retry: false,
        }
    }

    // `.invalid` never resolves, so a request only completes by going to the proxy.
    #[tokio::test]
    async fn http_provider_sends_requests_through_its_proxy() {
        let sse = concat!(
            "data: {\"choices\":[{\"delta\":{\"content\":\"hi\"}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n",
            "data: [DONE]\n\n"
        );
        let (proxy, seen, task) = fake_proxy("text/event-stream", sse).await;
        let provider = HttpProvider::new_openai_chat(
            "openai",
            "http://upstream.invalid:9/v1",
            None,
            ["gpt-test".to_owned()],
        )
        .unwrap()
        .with_proxy(Some(proxy));
        let mut st = provider
            .stream(request(), SessionId::new(), MessageId::new())
            .await
            .unwrap();
        while let Some(ev) = st.next().await {
            ev.unwrap();
        }
        task.abort();
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 1, "{seen:?}");
        assert!(
            seen[0].starts_with("http://upstream.invalid:9/v1/"),
            "the proxy must receive the absolute target URL: {seen:?}"
        );
    }

    #[tokio::test]
    async fn discovery_uses_the_proxy_and_fails_without_it() {
        let (proxy, seen, task) = fake_proxy("application/json", r#"{"data":[{"id":"m1"}]}"#).await;
        let discover = |proxy: Option<String>| {
            discover_models(
                CatalogDiscoveryRequest::new(
                    "openai",
                    Arc::new(OpenAiChatProtocol),
                    "http://upstream.invalid:9/v1",
                    None,
                )
                .with_proxy(proxy),
            )
        };
        match discover(Some(proxy)).await {
            ProviderDiscoveryOutcome::Discovered { models, auth } => {
                assert_eq!(auth, AuthPresence::Unauthenticated);
                assert_eq!(
                    models.iter().map(|m| m.id.as_str()).collect::<Vec<_>>(),
                    ["m1"]
                );
            }
            _ => panic!("discovery did not reach the proxy"),
        }
        task.abort();
        let seen = seen.lock().unwrap().clone();
        assert!(
            seen.iter()
                .all(|u| u.starts_with("http://upstream.invalid:9/v1/models")),
            "{seen:?}"
        );
        assert!(!seen.is_empty());
        // Control: the same request without a proxy cannot resolve the host.
        assert!(matches!(
            discover(None).await,
            ProviderDiscoveryOutcome::Failed { .. }
        ));
    }

    #[tokio::test]
    async fn oauth_client_posts_through_its_proxy() {
        let (proxy, seen, task) = fake_proxy("application/json", "{}").await;
        let client = ReqwestOAuthHttpClient::with_proxy(Some(&proxy)).unwrap();
        assert_eq!(client.proxy(), Some(proxy.as_str()));
        let res = client
            .post_form(
                "http://auth.invalid:9/oauth/token",
                &[("a".into(), "b".into())],
            )
            .await
            .unwrap();
        task.abort();
        assert_eq!(res.status, 200);
        assert_eq!(
            seen.lock().unwrap().as_slice(),
            ["http://auth.invalid:9/oauth/token"]
        );
        assert_eq!(ReqwestOAuthHttpClient::new().unwrap().proxy(), None);
        assert!(ReqwestOAuthHttpClient::with_proxy(Some("socks5://h:1")).is_err());
    }

    #[test]
    fn accepts_http_and_https_only() {
        for ok in [
            "http://127.0.0.1:7890",
            "https://proxy.example:443",
            "http://u:p@h:1",
        ] {
            assert!(validate_proxy_url(ok).is_ok(), "{}", redact_proxy_url(ok));
        }
        for bad in [
            "socks5://127.0.0.1:1080",
            "ftp://h",
            "127.0.0.1:7890",
            "http://",
            "",
        ] {
            assert!(validate_proxy_url(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn redaction_hides_credentials() {
        let r = redact_proxy_url("http://alice:s3cret@proxy:8080");
        assert!(!r.contains("alice") && !r.contains("s3cret"), "{r}");
        assert!(r.contains("proxy:8080"), "{r}");
        assert_eq!(redact_proxy_url("http://proxy:8080"), "http://proxy:8080");
        let e = validate_proxy_url("socks5://alice:s3cret@proxy:1080").unwrap_err();
        assert!(!e.contains("s3cret"), "{e}");
    }
}
