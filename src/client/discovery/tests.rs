//! Unit tests mirroring `teamspeak-js/src/client/discovery/resolver.test.ts`,
//! `teamspeak-js/src/client/discovery/resolver.paths.test.ts`,
//! `teamspeak-js/src/client/discovery/tsdns.fuzz.test.ts`, and
//! `teamspeak-js/src/client/address.fuzz.test.ts`.

use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use parking_lot::Mutex;
use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

use super::resolver::{
    MAX_DISCOVERY_RESPONSE, RESOLVE_BUDGET_MS, Resolver, ResolverOptions, SrvLookupFn, SrvRecord,
    build_resolver_from_resolv_conf, is_ip_address, join_host_port, lookup_tsdns,
    lookup_tsdns_with_timeouts, normalize_tsdns_entries, order_srv_records,
    parse_macos_resolv_conf, resolve_nickname, split_host_port,
};
use crate::Error;
use crate::core::helpers::{parse_connect_address, split_host_port as split_host_port_str};
use crate::core::types::{AbortSignal, AddrResolver, ResolveSource};

fn no_srv() -> SrvLookupFn {
    Arc::new(|_name, _signal| {
        Box::pin(async { Err(Error::Teamspeak("no SRV record".to_string())) })
    })
}

fn direct_http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(5))
        .build()
        .unwrap()
}

async fn closed_loopback_addr() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    addr.to_string()
}

/// Spawn a minimal loopback HTTP server that records each request line + headers and responds with
/// `status` and `body`.
async fn spawn_http_server(
    status: &'static str,
    body: String,
) -> (
    String,
    Arc<Mutex<Vec<String>>>,
    Arc<Mutex<Vec<String>>>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let request_targets = Arc::new(Mutex::new(Vec::new()));
    let raw_requests = Arc::new(Mutex::new(Vec::new()));
    let targets_bg = Arc::clone(&request_targets);
    let raw_bg = Arc::clone(&raw_requests);

    let handle = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let targets = Arc::clone(&targets_bg);
            let raw = Arc::clone(&raw_bg);
            let body = body.clone();
            tokio::spawn(async move {
                let mut buf = Vec::new();
                let mut tmp = [0u8; 1024];
                loop {
                    match stream.read(&mut tmp).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            buf.extend_from_slice(&tmp[..n]);
                            if buf.windows(4).any(|w| w == b"\r\n\r\n") {
                                break;
                            }
                        }
                    }
                }
                let text = String::from_utf8_lossy(&buf).to_string();
                if let Some(first_line) = text.lines().next()
                    && let Some(target) = first_line.split_whitespace().nth(1)
                {
                    targets.lock().push(target.to_string());
                }
                raw.lock().push(text);
                let resp = format!(
                    "HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
            });
        }
    });

    (
        format!("http://{addr}/lookup"),
        request_targets,
        raw_requests,
        handle,
    )
}

/// Spawn a loopback TSDNS server that writes `answer` immediately on connect and optionally
/// floods `flood_chunk` repeatedly until the peer closes.
async fn spawn_tsdns_immediate(
    answer: &'static str,
    flood_chunk: Option<Vec<u8>>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let handle = tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let flood = flood_chunk.clone();
            tokio::spawn(async move {
                if !answer.is_empty() && stream.write_all(answer.as_bytes()).await.is_err() {
                    return;
                }
                if let Some(chunk) = flood {
                    loop {
                        if stream.write_all(&chunk).await.is_err() {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(1)).await;
                    }
                } else {
                    let _ = stream.shutdown().await;
                }
            });
        }
    });
    (addr, handle)
}

/// Spawn a loopback TSDNS server that reads one query line, records it, and closes with `answer`
/// (or holds the socket open if `answer` is `None`).
async fn spawn_tsdns_serving(
    answer: Option<&'static str>,
) -> (
    String,
    Arc<Mutex<Vec<String>>>,
    Arc<AtomicUsize>,
    tokio::task::JoinHandle<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let queries = Arc::new(Mutex::new(Vec::new()));
    let connections = Arc::new(AtomicUsize::new(0));
    let queries_bg = Arc::clone(&queries);
    let conns_bg = Arc::clone(&connections);

    let handle = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            conns_bg.fetch_add(1, Ordering::SeqCst);
            let queries = Arc::clone(&queries_bg);
            tokio::spawn(async move {
                let mut reader = BufReader::new(stream);
                let mut line = String::new();
                if reader.read_line(&mut line).await.is_ok() && !line.is_empty() {
                    queries.lock().push(line);
                }
                let mut stream = reader.into_inner();
                match answer {
                    Some(resp) => {
                        if !resp.is_empty() {
                            let _ = stream.write_all(resp.as_bytes()).await;
                        }
                        let _ = stream.shutdown().await;
                    }
                    None => {
                        // Keep socket open until peer disconnects.
                        let mut sink = [0u8; 64];
                        while matches!(stream.read(&mut sink).await, Ok(n) if n > 0) {}
                    }
                }
            });
        }
    });

    (addr, queries, connections, handle)
}

// ---- Address helpers, TSDNS normalization, SRV ordering, ResolveSource ------

#[test]
fn ip_and_ipv6_host_port_helpers_handle_brackets_and_bare_ipv6() {
    assert!(is_ip_address("127.0.0.1"));
    assert!(is_ip_address("::1"));
    assert!(is_ip_address("[::1]"));
    assert!(!is_ip_address("999.999.999.999"));
    assert!(!is_ip_address("[garbage]"));

    assert_eq!(split_host_port("::1").unwrap(), ("::1", 9987));
    assert_eq!(split_host_port("[::1]:9988").unwrap(), ("::1", 9988));
    assert_eq!(split_host_port("[::1]").unwrap(), ("::1", 9987));
    assert_eq!(split_host_port("host:abc").unwrap(), ("host:abc", 9987));
    assert_eq!(join_host_port("::1", 9987), "[::1]:9987");
    assert_eq!(join_host_port("[::1]", 9987), "[::1]:9987");

    for invalid_port_addr in [
        "127.0.0.1:65536",
        "127.0.0.1:70000",
        "[::1]:99999",
        "example.com:99999999999999999999",
    ] {
        let err = split_host_port(invalid_port_addr).unwrap_err();
        assert!(
            matches!(err, Error::InvalidAddress(_)),
            "expected InvalidAddress for {invalid_port_addr}, got {err:?}"
        );
    }
}

#[test]
fn normalize_tsdns_entries_keeps_numeric_defaults_bare_to_9987_and_expands_placeholder() {
    assert_eq!(
        normalize_tsdns_entries(&["1.2.3.4:5000".into(), "[::1]:9988".into()], 4321),
        vec!["1.2.3.4:5000", "[::1]:9988"]
    );
    assert_eq!(
        normalize_tsdns_entries(
            &["1.2.3.4".into(), "[::1]".into(), "ts.example".into()],
            4321
        ),
        vec!["1.2.3.4:9987", "[::1]:9987", "ts.example:9987"]
    );
    assert_eq!(
        normalize_tsdns_entries(
            &[
                "1.2.3.4:$PORT".into(),
                "[2001:db8::1]:$PORT".into(),
                "ts.example:$PORT".into(),
            ],
            4321,
        ),
        vec!["1.2.3.4:4321", "[2001:db8::1]:4321", "ts.example:4321"]
    );
    // Out-of-range numeric ports are preserved verbatim rather than silently rewritten to :9987.
    assert_eq!(
        normalize_tsdns_entries(&["1.2.3.4:70000".into(), "[::1]:99999".into()], 4321),
        vec!["1.2.3.4:70000", "[::1]:99999"]
    );
}

#[test]
fn order_srv_records_follows_rfc2782_priority_weights_and_zero_weight_order() {
    let rec = |name: &str, priority: u16, weight: u16| SrvRecord {
        name: name.to_string(),
        port: 9987,
        priority,
        weight,
    };
    let names =
        |records: Vec<SrvRecord>| -> Vec<String> { records.into_iter().map(|r| r.name).collect() };

    // Lowest priority first regardless of input order.
    let ordered = order_srv_records(&[rec("c", 20, 1), rec("a", 5, 1), rec("b", 10, 1)], || 0.0);
    assert_eq!(names(ordered), vec!["a", "b", "c"]);

    // Within one priority: weighted selection, weight 0 last.
    let group = [rec("zero", 1, 0), rec("light", 1, 1), rec("heavy", 1, 3)];
    assert_eq!(
        names(order_srv_records(&group, || 0.1)),
        vec!["light", "heavy", "zero"]
    );
    assert_eq!(
        names(order_srv_records(&group, || 0.5)),
        vec!["heavy", "light", "zero"]
    );

    // First-choice probability is proportional to weight (1 vs 3 -> 75/100).
    let pair = [rec("light", 1, 1), rec("heavy", 1, 3)];
    let mut heavy_first = 0;
    for i in 0..100 {
        let r = f64::from(i) / 100.0;
        if order_srv_records(&pair, || r)[0].name == "heavy" {
            heavy_first += 1;
        }
    }
    assert_eq!(heavy_first, 75);

    // All-zero weights preserve input order.
    let zeros = order_srv_records(&[rec("x", 1, 0), rec("y", 1, 0)], || 0.9);
    assert_eq!(names(zeros), vec!["x", "y"]);
}

#[test]
fn resolve_source_strings_match_js_constants() {
    assert_eq!(ResolveSource::SRV.as_str(), "SRV");
    assert_eq!(ResolveSource::TSDNSSRV.as_str(), "TSDNS-SRV");
    assert_eq!(ResolveSource::TSDNSDirect.as_str(), "TSDNS-Direct");
    assert_eq!(ResolveSource::Direct.as_str(), "Direct");
}

// ---- Resolver options, validation, IP direct, nickname lookup, http_client --

#[test]
fn resolver_options_rejects_invalid_and_non_http_nickname_service_urls() {
    assert!(
        Resolver::with_options(ResolverOptions {
            nickname_service: Some("not a url".into()),
            ..ResolverOptions::default()
        })
        .is_err()
    );
    assert!(
        Resolver::with_options(ResolverOptions {
            nickname_service: Some("ftp://nick.example/lookup".into()),
            ..ResolverOptions::default()
        })
        .is_err()
    );
    assert!(
        Resolver::with_options(ResolverOptions {
            nickname_service: Some("http://nick.example/lookup".into()),
            ..ResolverOptions::default()
        })
        .is_ok()
    );
    assert!(
        Resolver::with_options(ResolverOptions {
            nickname_service: Some("https://nick.example/lookup".into()),
            ..ResolverOptions::default()
        })
        .is_ok()
    );
}

#[tokio::test]
async fn resolver_rejects_empty_address_with_invalid_address_error() {
    let err = Resolver::new().resolve("", None).await.unwrap_err();
    assert!(matches!(err, Error::InvalidAddress(_)));
}

#[tokio::test]
async fn resolver_answers_ip_addresses_directly_without_srv_lookup() {
    let srv_calls = Arc::new(AtomicUsize::new(0));
    let calls_bg = Arc::clone(&srv_calls);
    let resolver = Resolver::with_options(ResolverOptions {
        resolve_srv: Some(Arc::new(move |_name, _signal| {
            calls_bg.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(Vec::new()) })
        })),
        ..ResolverOptions::default()
    })
    .unwrap();

    let v4 = resolver.resolve("127.0.0.1:9988", None).await.unwrap();
    assert_eq!(v4.len(), 1);
    assert_eq!(v4[0].addr, "127.0.0.1:9988");
    assert_eq!(
        v4[0].source.as_deref(),
        Some(ResolveSource::Direct.as_str())
    );
    assert_eq!(v4[0].expiry, None);

    let v6 = resolver.resolve("[::1]:9988", None).await.unwrap();
    assert_eq!(v6.len(), 1);
    assert_eq!(v6[0].addr, "[::1]:9988");
    assert_eq!(
        v6[0].source.as_deref(),
        Some(ResolveSource::Direct.as_str())
    );
    assert_eq!(v6[0].expiry, None);

    let bare_v6 = resolver.resolve("::1", None).await.unwrap();
    assert_eq!(bare_v6.len(), 1);
    assert_eq!(bare_v6[0].addr, "[::1]:9987");
    assert_eq!(
        bare_v6[0].source.as_deref(),
        Some(ResolveSource::Direct.as_str())
    );
    assert_eq!(bare_v6[0].expiry, None);

    assert_eq!(srv_calls.load(Ordering::SeqCst), 0);

    // Default Resolver::new() also resolves IP addresses directly with zero network calls.
    let default_v4 = Resolver::new()
        .resolve("127.0.0.1:9987", None)
        .await
        .unwrap();
    assert_eq!(default_v4[0].addr, "127.0.0.1:9987");
    assert_eq!(
        default_v4[0].source.as_deref(),
        Some(ResolveSource::Direct.as_str())
    );
    assert_eq!(default_v4[0].expiry, None);
}

#[tokio::test]
async fn resolver_rejects_numeric_port_above_65535_without_silent_fallback() {
    let resolver = Resolver::with_options(ResolverOptions {
        resolve_srv: Some(no_srv()),
        ..ResolverOptions::default()
    })
    .unwrap();

    for addr in [
        "127.0.0.1:0",
        "[::1]:0",
        "example.com:0",
        "127.0.0.1:70000",
        "[::1]:65536",
        "example.com:70000",
        "example.com:99999999999999999999",
    ] {
        let err = resolver.resolve(addr, None).await.unwrap_err();
        assert!(
            matches!(err, Error::InvalidAddress(_)),
            "expected InvalidAddress for {addr}, got {err:?}"
        );
        let tsdns_err = lookup_tsdns(addr, "example.com", None).await.unwrap_err();
        assert!(
            matches!(tsdns_err, Error::InvalidAddress(_)),
            "expected InvalidAddress from lookup_tsdns for {addr}, got {tsdns_err:?}"
        );
    }
}

#[tokio::test]
async fn resolver_nickname_lookup_is_opt_in_and_uses_first_line_only() {
    let (url, asked, _raw, server) =
        spawn_http_server("200 OK", "127.0.0.1:9999\nignored".into()).await;
    let closed = closed_loopback_addr().await;

    // Off by default even when nickname_service is configured.
    let disabled = Resolver::with_options(ResolverOptions {
        nickname_lookup: false,
        nickname_service: Some(url.clone()),
        resolve_srv: Some(no_srv()),
        http_client: Some(direct_http_client()),
    })
    .unwrap()
    .with_tsdns_redirect(move |_| closed.clone());

    let plain = disabled.resolve("mybox:9987", None).await.unwrap();
    assert_eq!(plain[0].addr, "mybox:9987");
    assert_eq!(
        plain[0].source.as_deref(),
        Some(ResolveSource::Direct.as_str())
    );
    assert!(asked.lock().is_empty());

    // Opt-in queries /lookup?name=mybox and takes only the first line.
    let enabled = Resolver::with_options(ResolverOptions {
        nickname_lookup: true,
        nickname_service: Some(url),
        resolve_srv: Some(no_srv()),
        http_client: Some(direct_http_client()),
    })
    .unwrap();

    let looked = enabled.resolve("mybox", None).await.unwrap();
    assert_eq!(looked.len(), 1);
    assert_eq!(looked[0].addr, "127.0.0.1:9999");
    assert_eq!(
        looked[0].source.as_deref(),
        Some(ResolveSource::Direct.as_str())
    );
    assert_eq!(looked[0].expiry, None);
    assert_eq!(*asked.lock(), vec!["/lookup?name=mybox".to_string()]);

    server.abort();
}

#[tokio::test]
async fn resolver_does_not_lookup_localhost_or_recurse_on_dotless_nickname_answer() {
    let (url, asked, _raw, server) = spawn_http_server("200 OK", "innerbox".into()).await;
    let closed = closed_loopback_addr().await;

    let resolver = Resolver::with_options(ResolverOptions {
        nickname_lookup: true,
        nickname_service: Some(url),
        resolve_srv: Some(no_srv()),
        http_client: Some(direct_http_client()),
    })
    .unwrap()
    .with_tsdns_redirect(move |_| closed.clone());

    // localhost is never sent to the nickname service.
    let local = resolver.resolve("localhost", None).await.unwrap();
    assert_eq!(local[0].addr, "localhost:9987");
    assert!(asked.lock().is_empty());

    // A dot-less answer is resolved once without recursing back into nickname lookup.
    let nested = resolver.resolve("outerbox", None).await.unwrap();
    assert_eq!(nested[0].addr, "innerbox:9987");
    assert_eq!(
        nested[0].source.as_deref(),
        Some(ResolveSource::Direct.as_str())
    );
    assert_eq!(*asked.lock(), vec!["/lookup?name=outerbox".to_string()]);

    server.abort();
}

#[tokio::test]
async fn resolver_uses_custom_http_client_proxy_headers_and_timeout_for_nickname_lookup() {
    // 1. Custom http_client with explicit proxy, default header, and 3s timeout routes through proxy.
    let (proxy_url, proxy_targets, proxy_raw, proxy_server) =
        spawn_http_server("200 OK", "10.0.0.1:9987\n".into()).await;
    let proxy_base = proxy_url.trim_end_matches("/lookup");

    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        "x-tsclient-test",
        reqwest::header::HeaderValue::from_static("custom-client"),
    );
    let custom_client = reqwest::Client::builder()
        .proxy(reqwest::Proxy::http(proxy_base).unwrap())
        .default_headers(headers)
        .timeout(Duration::from_secs(3))
        .build()
        .unwrap();

    let resolver = Resolver::with_options(ResolverOptions {
        nickname_lookup: true,
        nickname_service: Some("http://nick.example/lookup".into()),
        resolve_srv: Some(no_srv()),
        http_client: Some(custom_client),
    })
    .unwrap();

    let resolved = resolver.resolve("mybox", None).await.unwrap();
    assert_eq!(resolved[0].addr, "10.0.0.1:9987");
    assert_eq!(
        *proxy_targets.lock(),
        vec!["http://nick.example/lookup?name=mybox".to_string()]
    );
    assert!(proxy_raw.lock().first().is_some_and(|req| {
        req.to_ascii_lowercase()
            .contains("x-tsclient-test: custom-client")
    }));
    proxy_server.abort();

    // 2. Custom http_client timeout bounds a hanging nickname service and falls back cleanly.
    let stall_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stall_addr = stall_listener.local_addr().unwrap();
    let stall_server = tokio::spawn(async move {
        if let Ok((mut stream, _)) = stall_listener.accept().await {
            let mut buf = [0u8; 256];
            let _ = stream.read(&mut buf).await;
            tokio::time::sleep(Duration::from_secs(10)).await;
        }
    });

    let short_timeout_client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_millis(120))
        .build()
        .unwrap();
    let closed = closed_loopback_addr().await;
    let timed_resolver = Resolver::with_options(ResolverOptions {
        nickname_lookup: true,
        nickname_service: Some(format!("http://{stall_addr}/lookup")),
        resolve_srv: Some(no_srv()),
        http_client: Some(short_timeout_client),
    })
    .unwrap()
    .with_tsdns_redirect(move |_| closed.clone());

    let started = Instant::now();
    let fallback = timed_resolver.resolve("slownick", None).await.unwrap();
    assert_eq!(fallback[0].addr, "slownick:9987");
    assert_eq!(
        fallback[0].source.as_deref(),
        Some(ResolveSource::Direct.as_str())
    );
    assert!(started.elapsed() < Duration::from_secs(2));
    stall_server.abort();
}

#[tokio::test]
async fn resolve_nickname_returns_none_on_http_error_network_error_or_empty_body() {
    let client = direct_http_client();

    let (not_found_url, _, _, s404) = spawn_http_server("404 Not Found", "not found".into()).await;
    assert_eq!(
        resolve_nickname(
            "mybox",
            &reqwest::Url::parse(&not_found_url).unwrap(),
            &client,
            None
        )
        .await,
        None
    );
    s404.abort();

    let closed = closed_loopback_addr().await;
    let refused_url = reqwest::Url::parse(&format!("http://{closed}/lookup")).unwrap();
    assert_eq!(
        resolve_nickname("mybox", &refused_url, &client, None).await,
        None
    );

    let (empty_url, _, _, sempty) = spawn_http_server("200 OK", String::new()).await;
    assert_eq!(
        resolve_nickname(
            "mybox",
            &reqwest::Url::parse(&empty_url).unwrap(),
            &client,
            None
        )
        .await,
        None
    );
    sempty.abort();
}

#[tokio::test]
async fn resolve_nickname_reads_at_most_max_discovery_response_bytes() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let written = Arc::new(AtomicUsize::new(0));
    let written_bg = Arc::clone(&written);

    let server = tokio::spawn(async move {
        if let Ok((mut stream, _)) = listener.accept().await {
            let mut req_buf = [0u8; 1024];
            let _ = stream.read(&mut req_buf).await;
            let header = "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nConnection: close\r\n\r\n";
            if stream.write_all(header.as_bytes()).await.is_err() {
                return;
            }
            let chunk = vec![b'a'; 1024];
            for _ in 0..1024 {
                if stream.write_all(&chunk).await.is_err() {
                    break;
                }
                written_bg.fetch_add(chunk.len(), Ordering::SeqCst);
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        }
    });

    let url = reqwest::Url::parse(&format!("http://{addr}/lookup")).unwrap();
    let answer = resolve_nickname("mybox", &url, &direct_http_client(), None)
        .await
        .unwrap();
    assert_eq!(answer.len(), MAX_DISCOVERY_RESPONSE);
    assert!(answer.bytes().all(|b| b == b'a'));
    server.abort();
    assert!(written.load(Ordering::SeqCst) < 64 * MAX_DISCOVERY_RESPONSE);
}

// ---- lookup_tsdns (discovery reads) -----------------------------------------

#[tokio::test]
async fn lookup_tsdns_reads_one_line_answer_and_sends_bare_host_with_newline() {
    let (addr, queries, _, server) = spawn_tsdns_serving(Some("10.0.0.1:9987\n")).await;
    assert_eq!(
        lookup_tsdns(&addr, "ts.example", None).await.unwrap(),
        vec!["10.0.0.1:9987"]
    );
    assert_eq!(*queries.lock(), vec!["ts.example\n".to_string()]);
    server.abort();
}

#[tokio::test]
async fn lookup_tsdns_reads_answer_terminated_by_eof() {
    let (addr, _, _, server) = spawn_tsdns_serving(Some("1.2.3.4:9987")).await;
    assert_eq!(
        lookup_tsdns(&addr, "ts.example", None).await.unwrap(),
        vec!["1.2.3.4:9987"]
    );
    server.abort();
}

#[tokio::test]
async fn lookup_tsdns_returns_empty_for_404_errors_and_empty_answer() {
    let (a404, s404) = spawn_tsdns_immediate("404\n", None).await;
    let (aerr, _, _, serr) = spawn_tsdns_serving(Some("errors")).await;
    let (aempty, _, _, sempty) = spawn_tsdns_serving(Some("")).await;

    assert!(
        lookup_tsdns(&a404, "ts.example", None)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        lookup_tsdns(&aerr, "ts.example", None)
            .await
            .unwrap()
            .is_empty()
    );
    assert!(
        lookup_tsdns(&aempty, "ts.example", None)
            .await
            .unwrap()
            .is_empty()
    );

    s404.abort();
    serr.abort();
    sempty.abort();
}

#[tokio::test]
async fn lookup_tsdns_lists_every_target_verbatim() {
    let (addr, server) = spawn_tsdns_immediate("1.2.3.4:9987 [::1]:9988  5.6.7.8\n", None).await;
    assert_eq!(
        lookup_tsdns(&addr, "ts.example", None).await.unwrap(),
        vec!["1.2.3.4:9987", "[::1]:9988", "5.6.7.8"]
    );
    server.abort();
}

#[tokio::test]
async fn lookup_tsdns_fails_when_connection_refused() {
    let closed = closed_loopback_addr().await;
    let err = lookup_tsdns(&closed, "ts.example", None).await.unwrap_err();
    assert!(matches!(err, Error::Teamspeak(_)));
}

#[tokio::test]
async fn lookup_tsdns_rejects_numeric_port_above_65535_and_keeps_non_numeric_host() {
    for invalid in [
        "127.0.0.1:65536",
        "127.0.0.1:70000",
        "[::1]:99999",
        "example.com:99999999999999999999",
    ] {
        let err = lookup_tsdns(invalid, "ts.example", None).await.unwrap_err();
        assert!(
            matches!(err, Error::InvalidAddress(_)),
            "expected InvalidAddress for {invalid}, got {err:?}"
        );
    }

    // Non-numeric port is treated as part of the host (matching JS address.ts:32),
    // so connecting fails cleanly rather than parsing as an out-of-range port.
    let err = lookup_tsdns("127.0.0.1:abc", "ts.example", None)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Teamspeak(_)));
}

#[tokio::test]
async fn lookup_tsdns_times_out_at_two_second_socket_idle_timeout() {
    let started = Instant::now();
    let (addr, _, _, server) = spawn_tsdns_serving(None).await;
    let err = lookup_tsdns(&addr, "ts.example", None).await.unwrap_err();
    assert!(
        matches!(err, Error::Teamspeak(ref msg) if msg.contains("did not answer in time")),
        "unexpected error: {err:?}"
    );
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_secs(2) && elapsed < Duration::from_millis(2800),
        "expected 2s socket idle timeout before 3s total cap, got {elapsed:?}"
    );
    server.abort();
}

#[tokio::test]
async fn lookup_tsdns_idle_timeout_fires_after_partial_data_and_total_timeout_caps_trickle() {
    // 1. Server writes a partial response without newline and then stalls -> idle timeout fires.
    let partial_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let partial_addr = partial_listener.local_addr().unwrap().to_string();
    let partial_server = tokio::spawn(async move {
        if let Ok((mut stream, _)) = partial_listener.accept().await {
            let mut req = [0u8; 64];
            let _ = stream.read(&mut req).await;
            let _ = stream.write_all(b"1.2.3.4").await;
            tokio::time::sleep(Duration::from_secs(5)).await;
        }
    });

    let started = Instant::now();
    let err = lookup_tsdns_with_timeouts(
        &partial_addr,
        "ts.example",
        None,
        Duration::from_millis(800),
        Duration::from_millis(120),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Teamspeak(ref msg) if msg.contains("did not answer in time")));
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(100) && elapsed < Duration::from_millis(500),
        "expected idle timeout (~120ms), got {elapsed:?}"
    );
    partial_server.abort();

    // 2. Server trickle-feeds 1 byte every 50ms (below 150ms idle timeout) -> 300ms total cap fires.
    let trickle_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let trickle_addr = trickle_listener.local_addr().unwrap().to_string();
    let trickle_server = tokio::spawn(async move {
        if let Ok((mut stream, _)) = trickle_listener.accept().await {
            let mut req = [0u8; 64];
            let _ = stream.read(&mut req).await;
            for _ in 0..30 {
                if stream.write_all(b"a").await.is_err() {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    });

    let started = Instant::now();
    let err = lookup_tsdns_with_timeouts(
        &trickle_addr,
        "ts.example",
        None,
        Duration::from_millis(260),
        Duration::from_millis(150),
    )
    .await
    .unwrap_err();
    assert!(matches!(err, Error::Teamspeak(ref msg) if msg.contains("did not answer in time")));
    let elapsed = started.elapsed();
    assert!(
        elapsed >= Duration::from_millis(240) && elapsed < Duration::from_millis(600),
        "expected total timeout (~260ms), got {elapsed:?}"
    );
    trickle_server.abort();
}

#[tokio::test]
async fn lookup_tsdns_rejects_without_connecting_when_signal_already_aborted() {
    let (addr, _, connections, server) = spawn_tsdns_serving(None).await;
    let signal = AbortSignal::new();
    signal.abort_with_reason("stop");

    let err = lookup_tsdns(&addr, "ts.example", Some(&signal))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Teamspeak(ref msg) if msg == "stop"));
    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(connections.load(Ordering::SeqCst), 0);
    server.abort();
}

#[tokio::test]
async fn lookup_tsdns_rejects_with_signal_reason_when_aborted_mid_query() {
    let (addr, _, _, server) = spawn_tsdns_serving(None).await;
    let signal = AbortSignal::new();
    let trigger = signal.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        trigger.abort_with_reason("stop");
    });

    let err = lookup_tsdns(&addr, "ts.example", Some(&signal))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Teamspeak(ref msg) if msg == "stop"));
    server.abort();
}

#[tokio::test]
async fn lookup_tsdns_rejects_oversized_response_without_newline() {
    let started = Instant::now();
    let (addr, server) = spawn_tsdns_immediate("", Some(vec![b'x'; 1024])).await;
    let err = lookup_tsdns(&addr, "ts.example", None).await.unwrap_err();
    assert!(
        matches!(err, Error::Teamspeak(ref msg) if msg.contains(&MAX_DISCOVERY_RESPONSE.to_string())),
        "unexpected error: {err:?}"
    );
    assert!(started.elapsed() < Duration::from_secs(2));
    server.abort();
}

#[tokio::test]
async fn lookup_tsdns_handles_arbitrary_chunking_tails_and_cap_boundaries() {
    async fn serve_chunks(chunks: Vec<Vec<u8>>) -> (String, tokio::task::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let handle = tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut req = [0u8; 64];
                let _ = stream.read(&mut req).await;
                for chunk in chunks {
                    if stream.write_all(&chunk).await.is_err() {
                        return;
                    }
                }
                let _ = stream.shutdown().await;
            }
        });
        (addr, handle)
    }

    struct ChunkCase {
        line: &'static [u8],
        tail: &'static [u8],
        chunk_size: usize,
        expected: &'static [&'static str],
    }

    let cases = [
        ChunkCase {
            line: b"10.0.0.1:9987",
            tail: b"ignored\nline",
            chunk_size: 1,
            expected: &["10.0.0.1:9987"],
        },
        ChunkCase {
            line: b"a b",
            tail: b"tail",
            chunk_size: 2,
            expected: &["a", "b"],
        },
        ChunkCase {
            line: b"404",
            tail: b"extra",
            chunk_size: 3,
            expected: &[],
        },
        ChunkCase {
            line: b"errors",
            tail: b"extra",
            chunk_size: 4,
            expected: &[],
        },
        ChunkCase {
            line: b"   \t  ",
            tail: b"extra",
            chunk_size: 2,
            expected: &[],
        },
        ChunkCase {
            line: b"\r",
            tail: b"extra",
            chunk_size: 1,
            expected: &[],
        },
        ChunkCase {
            line: b" 1.2.3.4:9987   [::1]:9988\r",
            tail: b"second-line",
            chunk_size: 5,
            expected: &["1.2.3.4:9987", "[::1]:9988"],
        },
        ChunkCase {
            line: b"\xff\xfe",
            tail: b"tail",
            chunk_size: 1,
            expected: &["\u{FFFD}\u{FFFD}"],
        },
    ];

    for case in cases {
        let mut full = Vec::with_capacity(case.line.len() + 1 + case.tail.len());
        full.extend_from_slice(case.line);
        full.push(b'\n');
        full.extend_from_slice(case.tail);
        let chunks: Vec<Vec<u8>> = full.chunks(case.chunk_size).map(|c| c.to_vec()).collect();
        let (addr, handle) = serve_chunks(chunks).await;
        let got = lookup_tsdns(&addr, "example.com", None).await.unwrap();
        let expected_vec: Vec<String> = case.expected.iter().map(|s| (*s).to_string()).collect();
        assert_eq!(got, expected_vec);
        handle.abort();
    }

    // Exact boundary: MAX_DISCOVERY_RESPONSE - 1 bytes before '\n' succeeds.
    let mut at_limit = vec![b'a'; MAX_DISCOVERY_RESPONSE - 1];
    at_limit.push(b'\n');
    let (ok_addr, ok_handle) = serve_chunks(vec![at_limit]).await;
    let ok_res = lookup_tsdns(&ok_addr, "example.com", None).await.unwrap();
    assert_eq!(ok_res, vec!["a".repeat(MAX_DISCOVERY_RESPONSE - 1)]);
    ok_handle.abort();

    // Over boundary: MAX_DISCOVERY_RESPONSE bytes before '\n' fails.
    let mut over_limit = vec![b'a'; MAX_DISCOVERY_RESPONSE];
    over_limit.push(b'\n');
    let (err_addr, err_handle) = serve_chunks(vec![over_limit]).await;
    let err = lookup_tsdns(&err_addr, "example.com", None)
        .await
        .unwrap_err();
    assert!(
        matches!(err, Error::Teamspeak(ref msg) if msg.contains(&MAX_DISCOVERY_RESPONSE.to_string()))
    );
    err_handle.abort();
}

// ---- End-to-end SRV, TSDNS-SRV, TSDNS-Direct, caching & custom resolve_srv --

#[tokio::test]
async fn resolver_takes_ts3_udp_srv_record_first_and_skips_tsdns() {
    let dialed = Arc::new(Mutex::new(Vec::<String>::new()));
    let dialed_bg = Arc::clone(&dialed);
    let closed = closed_loopback_addr().await;

    let resolver = Resolver::with_options(ResolverOptions {
        resolve_srv: Some(Arc::new(|name, _signal| {
            Box::pin(async move {
                if name == "_ts3._udp.example.com" {
                    Ok(vec![
                        SrvRecord {
                            name: "backup.example.com.".into(),
                            port: 10001,
                            priority: 20,
                            weight: 0,
                        },
                        SrvRecord {
                            name: "voice.example.com.".into(),
                            port: 10000,
                            priority: 10,
                            weight: 0,
                        },
                    ])
                } else {
                    Ok(Vec::new())
                }
            })
        })),
        ..ResolverOptions::default()
    })
    .unwrap()
    .with_tsdns_redirect(move |target| {
        dialed_bg.lock().push(target.to_string());
        closed.clone()
    });

    let resolved = resolver.resolve("example.com", None).await.unwrap();
    assert!(resolved.iter().all(|r| {
        r.expiry
            .is_some_and(|exp| exp > Instant::now() + Duration::from_secs(9 * 60))
    }));
    let pairs: Vec<(String, Option<String>)> =
        resolved.into_iter().map(|r| (r.addr, r.source)).collect();
    assert_eq!(
        pairs,
        vec![
            (
                "voice.example.com:10000".into(),
                Some(ResolveSource::SRV.as_str().to_string())
            ),
            (
                "backup.example.com:10001".into(),
                Some(ResolveSource::SRV.as_str().to_string())
            ),
        ]
    );
    assert!(dialed.lock().is_empty());
}

#[tokio::test]
async fn resolver_asks_tsdns_srv_servers_in_order_until_one_answers() {
    let (up_addr, queries, _, up_server) = spawn_tsdns_serving(Some("1.2.3.4:$PORT [::1]")).await;
    let closed = closed_loopback_addr().await;
    let dialed = Arc::new(Mutex::new(Vec::<String>::new()));
    let dialed_bg = Arc::clone(&dialed);

    let mut routes = HashMap::new();
    routes.insert("up.example.com:41001".to_string(), up_addr);
    let routes = Arc::new(routes);

    let resolver = Resolver::with_options(ResolverOptions {
        resolve_srv: Some(Arc::new(|name, _signal| {
            Box::pin(async move {
                if name == "_tsdns._tcp.voice.example.com" {
                    Ok(vec![
                        SrvRecord {
                            name: "down.example.com.".into(),
                            port: 41000,
                            priority: 10,
                            weight: 0,
                        },
                        SrvRecord {
                            name: "up.example.com.".into(),
                            port: 41001,
                            priority: 20,
                            weight: 0,
                        },
                    ])
                } else {
                    Ok(Vec::new())
                }
            })
        })),
        ..ResolverOptions::default()
    })
    .unwrap()
    .with_tsdns_redirect(move |target| {
        dialed_bg.lock().push(target.to_string());
        routes
            .get(target)
            .cloned()
            .unwrap_or_else(|| closed.clone())
    });

    let resolved = resolver
        .resolve("voice.example.com:4321", None)
        .await
        .unwrap();
    assert!(resolved.iter().all(|r| {
        r.expiry
            .is_some_and(|exp| exp > Instant::now() + Duration::from_secs(9 * 60))
    }));
    let pairs: Vec<(String, Option<String>)> =
        resolved.into_iter().map(|r| (r.addr, r.source)).collect();
    assert_eq!(
        pairs,
        vec![
            (
                "1.2.3.4:4321".into(),
                Some(ResolveSource::TSDNSSRV.as_str().to_string())
            ),
            (
                "[::1]:9987".into(),
                Some(ResolveSource::TSDNSSRV.as_str().to_string())
            ),
        ]
    );
    assert_eq!(
        *dialed.lock(),
        vec![
            "down.example.com:41000".to_string(),
            "up.example.com:41001".to_string(),
        ]
    );
    // Query sends bare host without port.
    assert_eq!(*queries.lock(), vec!["voice.example.com\n".to_string()]);
    up_server.abort();
}

#[tokio::test]
async fn resolver_asks_tsdns_direct_on_domains_at_41144_and_most_specific_wins() {
    let (root_addr, _, _, root_server) = spawn_tsdns_serving(Some("5.6.7.8:9000")).await;
    let (sub_addr, _, _, sub_server) = spawn_tsdns_serving(Some("9.9.9.9:9001")).await;
    let closed = closed_loopback_addr().await;

    let dialed = Arc::new(Mutex::new(Vec::<String>::new()));
    let dialed_bg = Arc::clone(&dialed);
    let routes = Arc::new(Mutex::new(HashMap::from([(
        "example.com:41144".to_string(),
        root_addr,
    )])));
    let routes_first = Arc::clone(&routes);
    let closed_first = closed.clone();

    let first_resolver = Resolver::with_options(ResolverOptions {
        resolve_srv: Some(no_srv()),
        ..ResolverOptions::default()
    })
    .unwrap()
    .with_tsdns_redirect(move |target| {
        dialed_bg.lock().push(target.to_string());
        routes_first
            .lock()
            .get(target)
            .cloned()
            .unwrap_or_else(|| closed_first.clone())
    });

    let resolved = first_resolver
        .resolve("a.voice.example.com", None)
        .await
        .unwrap();
    assert_eq!(resolved.len(), 1);
    assert_eq!(resolved[0].addr, "5.6.7.8:9000");
    assert_eq!(
        resolved[0].source.as_deref(),
        Some(ResolveSource::TSDNSDirect.as_str())
    );
    assert!(
        resolved[0]
            .expiry
            .is_some_and(|exp| exp > Instant::now() + Duration::from_secs(9 * 60))
    );

    let mut seen_dialed = dialed.lock().clone();
    seen_dialed.sort();
    assert_eq!(
        seen_dialed,
        vec![
            "a.voice.example.com:41144".to_string(),
            "example.com:41144".to_string(),
            "voice.example.com:41144".to_string(),
        ]
    );

    // Adding a more specific domain server must win over the parent domain.
    routes
        .lock()
        .insert("voice.example.com:41144".to_string(), sub_addr);
    let routes_second = Arc::clone(&routes);
    let second_resolver = Resolver::with_options(ResolverOptions {
        resolve_srv: Some(no_srv()),
        ..ResolverOptions::default()
    })
    .unwrap()
    .with_tsdns_redirect(move |target| {
        routes_second
            .lock()
            .get(target)
            .cloned()
            .unwrap_or_else(|| closed.clone())
    });

    let closer = second_resolver
        .resolve("a.voice.example.com", None)
        .await
        .unwrap();
    assert_eq!(closer.len(), 1);
    assert_eq!(closer[0].addr, "9.9.9.9:9001");
    assert_eq!(
        closer[0].source.as_deref(),
        Some(ResolveSource::TSDNSDirect.as_str())
    );

    root_server.abort();
    sub_server.abort();
}

#[tokio::test]
async fn resolver_uses_address_as_given_when_nothing_answers_and_caches_for_ten_minutes() {
    let (tsdns_addr, _, _, tsdns_server) = spawn_tsdns_serving(Some("404")).await;
    let closed = closed_loopback_addr().await;
    let srv_calls = Arc::new(AtomicUsize::new(0));
    let srv_calls_bg = Arc::clone(&srv_calls);

    let resolver = Resolver::with_options(ResolverOptions {
        resolve_srv: Some(Arc::new(move |_name, _signal| {
            srv_calls_bg.fetch_add(1, Ordering::SeqCst);
            Box::pin(async { Ok(Vec::new()) })
        })),
        ..ResolverOptions::default()
    })
    .unwrap()
    .with_tsdns_redirect(move |target| {
        if target == "example.com:41144" {
            tsdns_addr.clone()
        } else {
            closed.clone()
        }
    });

    let first = resolver
        .resolve("voice.example.com:4000", None)
        .await
        .unwrap();
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].addr, "voice.example.com:4000");
    assert_eq!(
        first[0].source.as_deref(),
        Some(ResolveSource::Direct.as_str())
    );
    assert!(
        first[0]
            .expiry
            .is_some_and(|exp| exp > Instant::now() + Duration::from_secs(9 * 60))
    );

    let calls_after_first = srv_calls.load(Ordering::SeqCst);
    assert!(calls_after_first > 0);

    let again = resolver
        .resolve("voice.example.com:4000", None)
        .await
        .unwrap();
    assert_eq!(again, first);
    assert_eq!(srv_calls.load(Ordering::SeqCst), calls_after_first);

    tsdns_server.abort();
}

#[tokio::test]
async fn resolver_custom_resolve_srv_answers_ts3_and_tsdns_lookups_with_signal() {
    let (tsdns_addr, _, _, tsdns_server) = spawn_tsdns_serving(Some("1.2.3.4:9987")).await;
    let closed = closed_loopback_addr().await;
    let asked = Arc::new(Mutex::new(Vec::<(String, bool)>::new()));
    let asked_bg = Arc::clone(&asked);

    let resolver = Resolver::with_options(ResolverOptions {
        resolve_srv: Some(Arc::new(move |name, signal| {
            asked_bg.lock().push((name.clone(), signal.is_some()));
            Box::pin(async move {
                if name == "_tsdns._tcp.example.com" {
                    Ok(vec![SrvRecord {
                        name: "tsdns.example.com.".into(),
                        port: 41144,
                        priority: 0,
                        weight: 0,
                    }])
                } else {
                    Ok(Vec::new())
                }
            })
        })),
        ..ResolverOptions::default()
    })
    .unwrap()
    .with_tsdns_redirect(move |target| {
        if target == "tsdns.example.com:41144" {
            tsdns_addr.clone()
        } else {
            closed.clone()
        }
    });

    let answer = resolver.resolve("ts.example.com", None).await.unwrap();
    assert_eq!(answer.len(), 1);
    assert_eq!(answer[0].addr, "1.2.3.4:9987");
    assert_eq!(
        answer[0].source.as_deref(),
        Some(ResolveSource::TSDNSSRV.as_str())
    );
    assert_eq!(
        *asked.lock(),
        vec![
            ("_ts3._udp.ts.example.com".to_string(), true),
            ("_tsdns._tcp.ts.example.com".to_string(), true),
            ("_tsdns._tcp.example.com".to_string(), true),
        ]
    );
    tsdns_server.abort();
}

#[tokio::test]
async fn resolver_custom_resolve_srv_error_or_empty_falls_back_to_direct() {
    let closed_a = closed_loopback_addr().await;
    let closed_b = closed_a.clone();

    let rejecting = Resolver::with_options(ResolverOptions {
        resolve_srv: Some(Arc::new(|_name, _signal| {
            Box::pin(async { Err(Error::Teamspeak("refused".into())) })
        })),
        ..ResolverOptions::default()
    })
    .unwrap()
    .with_tsdns_redirect(move |_| closed_a.clone());

    let a = rejecting.resolve("a.example.com:9988", None).await.unwrap();
    assert_eq!(a[0].addr, "a.example.com:9988");
    assert_eq!(a[0].source.as_deref(), Some(ResolveSource::Direct.as_str()));

    let empty = Resolver::with_options(ResolverOptions {
        resolve_srv: Some(Arc::new(|_name, _signal| {
            Box::pin(async { Ok(Vec::new()) })
        })),
        ..ResolverOptions::default()
    })
    .unwrap()
    .with_tsdns_redirect(move |_| closed_b.clone());

    let b = empty.resolve("b.example.com", None).await.unwrap();
    assert_eq!(b[0].addr, "b.example.com:9987");
    assert_eq!(b[0].source.as_deref(), Some(ResolveSource::Direct.as_str()));
}

#[tokio::test]
async fn resolver_aborts_promptly_when_custom_resolve_srv_ignores_signal() {
    let resolver = Resolver::with_options(ResolverOptions {
        resolve_srv: Some(Arc::new(|_name, _signal| Box::pin(std::future::pending()))),
        ..ResolverOptions::default()
    })
    .unwrap();

    let signal = AbortSignal::new();
    let trigger = signal.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        trigger.abort_with_reason("stop");
    });

    let err = resolver
        .resolve("example.com", Some(&signal))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Teamspeak(ref msg) if msg == "stop"));
}

#[tokio::test]
async fn resolver_falls_back_to_direct_when_budget_expires_and_aborts_lookup_signal() {
    assert_eq!(RESOLVE_BUDGET_MS, 10_000);
    let captured_signal = Arc::new(Mutex::new(None::<AbortSignal>));
    let captured_bg = Arc::clone(&captured_signal);

    let resolver = Resolver::with_options(ResolverOptions {
        resolve_srv: Some(Arc::new(move |_name, signal| {
            *captured_bg.lock() = signal;
            Box::pin(std::future::pending())
        })),
        ..ResolverOptions::default()
    })
    .unwrap();

    let budget = Duration::from_millis(80);
    let started = Instant::now();
    let resolved = resolver
        .resolve_with_budget("example.com:9988", None, budget)
        .await
        .unwrap();
    assert_eq!(resolved.len(), 1);
    assert_eq!(resolved[0].addr, "example.com:9988");
    assert_eq!(
        resolved[0].source.as_deref(),
        Some(ResolveSource::Direct.as_str())
    );
    assert_eq!(resolved[0].expiry, None);
    assert!(started.elapsed() >= budget);

    let lookup_signal = captured_signal.lock().clone().unwrap();
    assert!(lookup_signal.is_aborted());
}

#[tokio::test]
async fn resolver_default_http_client_nickname_lookup_bounded_by_budget_and_signal() {
    let stall_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let stall_addr = stall_listener.local_addr().unwrap();
    let stall_server = tokio::spawn(async move {
        while let Ok((mut stream, _)) = stall_listener.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 256];
                let _ = stream.read(&mut buf).await;
                tokio::time::sleep(Duration::from_secs(10)).await;
            });
        }
    });

    let resolver = Resolver::with_options(ResolverOptions {
        nickname_lookup: true,
        nickname_service: Some(format!("http://{stall_addr}/lookup")),
        resolve_srv: Some(no_srv()),
        http_client: None,
    })
    .unwrap();

    // Budget expires cleanly -> Direct fallback with expiry == None.
    let budget = Duration::from_millis(80);
    let fallback = resolver
        .resolve_with_budget("slownick", None, budget)
        .await
        .unwrap();
    assert_eq!(fallback.len(), 1);
    assert_eq!(fallback[0].addr, "slownick:9987");
    assert_eq!(
        fallback[0].source.as_deref(),
        Some(ResolveSource::Direct.as_str())
    );
    assert_eq!(fallback[0].expiry, None);

    // Caller abort signal cancels nickname lookup immediately.
    let signal = AbortSignal::new();
    let trigger = signal.clone();
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(20)).await;
        trigger.abort_with_reason("cancelled");
    });
    let err = resolver
        .resolve("slownick", Some(&signal))
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Teamspeak(ref msg) if msg == "cancelled"));
    stall_server.abort();
}

// ---- Address parsing & fuzz cases (mirrors teamspeak-js address.fuzz.test.ts) --

fn gen_hostname(rng: &mut StdRng) -> String {
    const FIRST: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789";
    const REST: &[u8] = b"abcdefghijklmnopqrstuvwxyz0123456789-";
    let labels = rng.gen_range(1..=4);
    (0..labels)
        .map(|_| {
            let mut label = String::new();
            label.push(FIRST[rng.gen_range(0..FIRST.len())] as char);
            let extra = rng.gen_range(0..=10);
            for _ in 0..extra {
                label.push(REST[rng.gen_range(0..REST.len())] as char);
            }
            label
        })
        .collect::<Vec<_>>()
        .join(".")
}

fn gen_ipv6(rng: &mut StdRng) -> String {
    (0..8)
        .map(|_| format!("{:x}", rng.gen_range(0u16..=u16::MAX)))
        .collect::<Vec<_>>()
        .join(":")
}

fn gen_arbitrary_address(rng: &mut StdRng) -> String {
    const SPECIALS: &[char] = &[
        ':', '[', ']', '.', '/', '?', '#', '@', '\\', ' ', '\t', '\n', '\r', '\0', '\x1f', '\x7f',
        '\u{FEFF}', '0', '1', '9', 'a', 'z', '-', '%',
    ];
    let len = rng.gen_range(0..=60);
    let mut out = String::with_capacity(len);
    for _ in 0..len {
        if rng.gen_bool(0.6) {
            out.push(SPECIALS[rng.gen_range(0..SPECIALS.len())]);
        } else {
            let byte = rng.gen_range(0u8..=127u8);
            out.push(char::from(byte));
        }
    }
    out
}

#[test]
fn address_fuzz_split_host_port_never_panics_and_produces_digit_ports() {
    let mut rng = StdRng::seed_from_u64(0xA11D_0001);
    for _ in 0..2000 {
        let addr = gen_arbitrary_address(&mut rng);
        let (_host, port) = split_host_port_str(&addr, "9987");
        assert!(
            port == "9987" || (!port.is_empty() && port.bytes().all(|b| b.is_ascii_digit())),
            "unexpected port {port:?} for {addr:?}"
        );
    }
}

#[test]
fn address_fuzz_split_host_port_round_trips_join_host_port() {
    let mut rng = StdRng::seed_from_u64(0xA11D_0002);
    for _ in 0..2000 {
        let host = if rng.gen_bool(0.5) {
            gen_hostname(&mut rng)
        } else {
            gen_ipv6(&mut rng)
        };
        let port = rng.gen_range(1u16..=65535u16);
        let joined = join_host_port(&host, port);
        assert_eq!(split_host_port(&joined).unwrap(), (host.as_str(), port));
        let port_str = port.to_string();
        assert_eq!(
            split_host_port_str(&joined, "9987"),
            (host.as_str(), port_str.as_str())
        );
    }
}

#[test]
fn address_fuzz_parse_connect_address_enforces_invariants_and_rejects_bom() {
    // Explicit BOM (\u{FEFF}) and malformed address rejections.
    for invalid in [
        "\u{FEFF}example.com",
        "\u{FEFF}example.com:9987",
        "example\u{FEFF}.com:9987",
        "example.com\u{FEFF}:9987",
        "\u{FEFF}:9987",
        "\u{FEFF}",
        "[\u{FEFF}::1]:9987",
        "127.0.0.1:0",
        "127.0.0.1:65536",
        "127.0.0.1:70000",
        "[::1]:99999",
        "host:abc",
        "host/path:9987",
        "host?q=1:9987",
        "host#frag:9987",
        "user@host:9987",
        "host\\name:9987",
        "host\0name:9987",
        "host\nname:9987",
        "",
        "   ",
        "[]",
        ":9987",
    ] {
        let err = parse_connect_address(invalid).unwrap_err();
        assert!(
            matches!(err, Error::InvalidAddress(_)),
            "expected InvalidAddress for {invalid:?}, got {err:?}"
        );
    }

    let mut rng = StdRng::seed_from_u64(0xA11D_0003);
    for _ in 0..3000 {
        let addr = gen_arbitrary_address(&mut rng);
        match parse_connect_address(&addr) {
            Ok((host, port)) => {
                assert!((1..=65535).contains(&port));
                assert!(!host.is_empty());
                assert!(
                    !host.chars().any(|c| {
                        c.is_whitespace()
                            || c.is_control()
                            || c == '\u{FEFF}'
                            || matches!(c, '/' | '?' | '#' | '@' | '[' | ']' | '\\')
                    }),
                    "invalid host accepted: {host:?} from {addr:?}"
                );
                if host.contains(':') {
                    assert!(
                        host.parse::<Ipv6Addr>().is_ok(),
                        "non-IPv6 colon host accepted: {host:?} from {addr:?}"
                    );
                }
            }
            Err(err) => {
                assert!(
                    matches!(err, Error::InvalidAddress(_)),
                    "expected InvalidAddress for {addr:?}, got {err:?}"
                );
            }
        }
    }
}

#[test]
fn address_fuzz_parse_connect_address_accepts_joined_host_ports_and_bare_host_defaults_to_9987() {
    let mut rng = StdRng::seed_from_u64(0xA11D_0004);
    for _ in 0..1000 {
        let host = if rng.gen_bool(0.5) {
            gen_hostname(&mut rng)
        } else {
            gen_ipv6(&mut rng)
        };
        let port = rng.gen_range(1u16..=65535u16);
        let parsed = parse_connect_address(&join_host_port(&host, port)).unwrap();
        assert_eq!(parsed, (host, port));
    }

    for _ in 0..200 {
        let host = gen_hostname(&mut rng);
        assert_eq!(split_host_port_str(&host, "9987").1, "9987");
        assert_eq!(split_host_port(&host).unwrap().1, 9987);
    }
}

// ---- macOS resolv.conf fallback parsing ------------------------------------

#[test]
fn macos_resolv_conf_skips_leading_scoped_link_local_ipv6_and_keeps_valid_ipv4() {
    let conf = "\
#
# macOS Notice
#
search lan
nameserver fe80::667:61ff:feb4:1b18%en0
nameserver 223.6.6.6
nameserver 119.29.29.29 # backup
";

    let parsed = parse_macos_resolv_conf(conf).unwrap();
    let ips: Vec<IpAddr> = parsed.name_servers().iter().map(|ns| ns.ip).collect();
    assert_eq!(
        ips,
        vec![
            IpAddr::V4(Ipv4Addr::new(223, 6, 6, 6)),
            IpAddr::V4(Ipv4Addr::new(119, 29, 29, 29)),
        ]
    );
    assert!(build_resolver_from_resolv_conf(conf).is_ok());
}

#[test]
fn macos_resolv_conf_filters_zone_ids_link_local_range_and_invalid_entries() {
    let conf = "\
domain example.com
options ndots:2
nameserver fe80::1%en0
nameserver 2001:db8::1%en0
nameserver 1.1.1.1%en0
nameserver fe80::1
nameserver fe90::1
nameserver febf:ffff:ffff:ffff:ffff:ffff:ffff:ffff
nameserver
nameserver not-an-ip
nameserver 999.999.999.999
nameserver 8.8.8.8:53
nameserver 8.8.8.8 trailing
nameserver\t1.1.1.1 ; cloudflare
nameserver 2001:4860:4860::8888
nameserver fe7f::1
nameserver fec0::1
nameserver ::1
";

    let parsed = parse_macos_resolv_conf(conf).unwrap();
    let ips: Vec<IpAddr> = parsed.name_servers().iter().map(|ns| ns.ip).collect();
    assert_eq!(
        ips,
        vec![
            IpAddr::V4(Ipv4Addr::new(1, 1, 1, 1)),
            IpAddr::V6("2001:4860:4860::8888".parse::<Ipv6Addr>().unwrap()),
            IpAddr::V6("fe7f::1".parse::<Ipv6Addr>().unwrap()),
            IpAddr::V6("fec0::1".parse::<Ipv6Addr>().unwrap()),
            IpAddr::V6(Ipv6Addr::LOCALHOST),
        ]
    );
    assert!(build_resolver_from_resolv_conf(conf).is_ok());
}

#[test]
fn macos_resolv_conf_fails_when_all_entries_are_invalid_or_filtered() {
    let all_invalid = "\
# macOS resolv.conf with no usable nameservers
nameserver fe80::667:61ff:feb4:1b18%en0
nameserver fe80::1
nameserver febf::1
nameserver 2001:db8::1%en0
nameserver invalid-host
nameserver 999.999.999.999
nameserver
nameserver 8.8.8.8 extra
";
    assert!(parse_macos_resolv_conf(all_invalid).is_err());
    assert!(build_resolver_from_resolv_conf(all_invalid).is_err());

    let empty = "\
# comments only
; semicolon comment
search example.com
";
    assert!(parse_macos_resolv_conf(empty).is_err());
    assert!(build_resolver_from_resolv_conf(empty).is_err());
}
