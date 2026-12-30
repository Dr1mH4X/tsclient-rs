//! SRV / TSDNS / nickname address resolver — mirrors `teamspeak-js/src/client/discovery/resolver.ts`.

use std::collections::HashMap;
use std::future::Future;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{Duration, Instant};

use hickory_resolver::TokioResolver;
#[cfg(any(target_os = "macos", test))]
use hickory_resolver::config::{NameServerConfig, ResolverConfig};
#[cfg(any(target_os = "macos", test))]
use hickory_resolver::net::runtime::TokioRuntimeProvider;
use hickory_resolver::proto::rr::RData;
use parking_lot::Mutex;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::Error;
use crate::core::errors::InvalidAddressError;
use crate::core::helpers::split_host_port as split_host_port_str;
use crate::core::types::{AbortSignal, AddrResolver, ResolveSource, ResolvedAddr};

const TS_DEFAULT_PORT_STR: &str = "9987";
const TS_DNS_DEFAULT_PORT: u16 = 41144;
const TS_DNS_DEFAULT_PORT_STR: &str = "41144";
const PORT_PLACEHOLDER: &str = ":$PORT";
const NICKNAME_LOOKUP_URL: &str = "https://named.myteamspeak.com/lookup";
const CACHE_TTL: Duration = Duration::from_secs(10 * 60);
#[cfg(target_os = "macos")]
const MACOS_RESOLV_CONF_PATH: &str = "/etc/resolv.conf";

/// Total resolution budget before falling back to `Direct` (10 seconds, matching JS `RESOLVE_BUDGET_MS`).
pub(crate) const RESOLVE_BUDGET_MS: u64 = 10_000;

/// Single TSDNS server total timeout (3 seconds, matching JS `TSDNS_TIMEOUT_MS`).
const TSDNS_TIMEOUT: Duration = Duration::from_secs(3);

/// Single TSDNS socket idle timeout (2 seconds, matching JS `createConnection(..., { timeout: 2_000 })`).
const TSDNS_IDLE_TIMEOUT: Duration = Duration::from_secs(2);

/// Maximum bytes read from a TSDNS server or nickname service (8 KiB, matching JS `MAX_DISCOVERY_RESPONSE`).
pub(crate) const MAX_DISCOVERY_RESPONSE: usize = 8 * 1024;

/// An SRV record, mirroring `teamspeak-js` `SrvRecord`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SrvRecord {
    pub name: String,
    pub port: u16,
    pub priority: u16,
    pub weight: u16,
}

/// Custom SRV lookup function signature for [`ResolverOptions`].
pub type SrvLookupFn = Arc<
    dyn Fn(
            String,
            Option<AbortSignal>,
        ) -> Pin<Box<dyn Future<Output = Result<Vec<SrvRecord>, Error>> + Send>>
        + Send
        + Sync,
>;

/// Configuration for [`Resolver`], mirroring `teamspeak-js` `ResolverOptions`.
#[derive(Clone, Default)]
pub struct ResolverOptions {
    /// Look dot-less names up at `named.myteamspeak.com`; defaults to `false` (opt-in).
    pub nickname_lookup: bool,
    /// Optional custom `http:` or `https:` nickname lookup endpoint URL.
    pub nickname_service: Option<String>,
    /// Optional custom SRV lookup function.
    pub resolve_srv: Option<SrvLookupFn>,
    /// Optional custom `reqwest::Client` for nickname lookups.
    pub http_client: Option<reqwest::Client>,
}

impl std::fmt::Debug for ResolverOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ResolverOptions")
            .field("nickname_lookup", &self.nickname_lookup)
            .field("nickname_service", &self.nickname_service)
            .field("resolve_srv", &self.resolve_srv.as_ref().map(|_| "<fn>"))
            .field(
                "http_client",
                &self.http_client.as_ref().map(|_| "<client>"),
            )
            .finish()
    }
}

pub(crate) fn is_ip_address(host: &str) -> bool {
    let bare = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);
    bare.parse::<IpAddr>().is_ok()
}

pub(crate) fn split_host_port(addr: &str) -> Result<(&str, u16), Error> {
    let (host, port_str) = split_host_port_str(addr, TS_DEFAULT_PORT_STR);
    let port = port_str
        .parse::<u16>()
        .ok()
        .filter(|&p| p >= 1)
        .ok_or_else(|| {
            Error::InvalidAddress(InvalidAddressError::new(
                addr,
                format!("port {port_str} is not from 1 to 65535"),
            ))
        })?;
    Ok((host, port))
}

fn join_host_port_str(host: &str, port: &str) -> String {
    let bare = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);
    if bare.contains(':') {
        format!("[{bare}]:{port}")
    } else {
        format!("{bare}:{port}")
    }
}

pub(crate) fn join_host_port(host: &str, port: u16) -> String {
    join_host_port_str(host, &port.to_string())
}

fn get_domain_list(host: &str) -> Vec<String> {
    let parts: Vec<&str> = host.split('.').collect();
    let mut list = Vec::new();
    for i in 0..parts.len().saturating_sub(1) {
        list.push(parts[i..].join("."));
    }
    list.truncate(3);
    list
}

/// Normalize TSDNS target entries: replace `:$PORT` with `port` and default bare hosts to `:9987`.
pub(crate) fn normalize_tsdns_entries(entries: &[String], port: u16) -> Vec<String> {
    let port_str = port.to_string();
    entries
        .iter()
        .map(|entry| {
            if let Some(prefix) = entry.strip_suffix(PORT_PLACEHOLDER) {
                let (host, _) = split_host_port_str(prefix, TS_DEFAULT_PORT_STR);
                join_host_port_str(host, &port_str)
            } else {
                let (host, p) = split_host_port_str(entry, TS_DEFAULT_PORT_STR);
                join_host_port_str(host, p)
            }
        })
        .collect()
}

/// Order SRV records per RFC 2782: ascending priority, then weighted random selection
/// within each priority (weight 0 records follow weighted records in original order).
pub(crate) fn order_srv_records<F>(records: &[SrvRecord], mut random: F) -> Vec<SrvRecord>
where
    F: FnMut() -> f64,
{
    let mut by_priority: std::collections::BTreeMap<u16, Vec<SrvRecord>> =
        std::collections::BTreeMap::new();
    for record in records {
        by_priority
            .entry(record.priority)
            .or_default()
            .push(record.clone());
    }

    let mut ordered = Vec::with_capacity(records.len());
    for (_priority, group) in by_priority {
        let mut weighted: Vec<SrvRecord> = group.iter().filter(|r| r.weight > 0).cloned().collect();
        let unweighted: Vec<SrvRecord> = group.into_iter().filter(|r| r.weight == 0).collect();
        let mut sum: u64 = weighted.iter().map(|r| u64::from(r.weight)).sum();
        while !weighted.is_empty() {
            let target = random().clamp(0.0, 0.999_999_999) * (sum as f64);
            let mut running = 0u64;
            let mut pick = weighted.len() - 1;
            for (i, rec) in weighted.iter().enumerate() {
                running += u64::from(rec.weight);
                if (running as f64) > target {
                    pick = i;
                    break;
                }
            }
            let chosen = weighted.remove(pick);
            sum = sum.saturating_sub(u64::from(chosen.weight));
            ordered.push(chosen);
        }
        ordered.extend(unweighted);
    }
    ordered
}

fn validate_nickname_service_url(raw: &str) -> Result<reqwest::Url, Error> {
    let url = reqwest::Url::parse(raw)
        .map_err(|_| Error::Teamspeak(format!("nicknameService is not a URL: {raw}")))?;
    if url.scheme() != "http" && url.scheme() != "https" {
        return Err(Error::Teamspeak(format!(
            "nicknameService is an http: or https: URL, not {}:",
            url.scheme()
        )));
    }
    Ok(url)
}

pub(super) async fn resolve_nickname(
    nickname: &str,
    service: &reqwest::Url,
    http_client: &reqwest::Client,
    signal: Option<&AbortSignal>,
) -> Option<String> {
    let mut url = service.clone();
    url.query_pairs_mut().append_pair("name", nickname);

    let fetch = async {
        let mut response = http_client.get(url).send().await.ok()?;
        if !response.status().is_success() {
            return None;
        }
        let mut buf = Vec::new();
        while buf.len() < MAX_DISCOVERY_RESPONSE {
            match response.chunk().await.ok()? {
                Some(chunk) => {
                    let take = (MAX_DISCOVERY_RESPONSE - buf.len()).min(chunk.len());
                    buf.extend_from_slice(&chunk[..take]);
                }
                None => break,
            }
        }
        let text = String::from_utf8_lossy(&buf);
        let line = text.lines().next()?.trim().to_string();
        if line.is_empty() { None } else { Some(line) }
    };

    match signal {
        Some(sig) => {
            if sig.is_aborted() {
                return None;
            }
            tokio::select! {
                biased;
                _ = sig.wait_for_abort() => None,
                r = fetch => r,
            }
        }
        None => fetch.await,
    }
}

#[cfg(any(target_os = "macos", test))]
pub(super) fn parse_macos_resolv_conf(contents: &str) -> Result<ResolverConfig, String> {
    let mut name_servers = Vec::new();
    for raw_line in contents.lines() {
        let line = raw_line
            .split_once(['#', ';'])
            .map_or(raw_line, |(before_comment, _)| before_comment)
            .trim();
        if line.is_empty() {
            continue;
        }
        let mut parts = line.split_whitespace();
        if parts.next() != Some("nameserver") {
            continue;
        }
        let Some(raw_addr) = parts.next() else {
            continue;
        };
        if parts.next().is_some() {
            continue;
        }
        if raw_addr.contains('%') {
            continue;
        }
        let Ok(ip) = raw_addr.parse::<IpAddr>() else {
            continue;
        };
        if matches!(ip, IpAddr::V6(v6) if v6.is_unicast_link_local()) {
            continue;
        }
        name_servers.push(NameServerConfig::udp_and_tcp(ip));
    }

    if name_servers.is_empty() {
        return Err("no usable nameserver entries in resolv.conf".to_string());
    }

    Ok(ResolverConfig::from_name_servers(name_servers))
}

#[cfg(any(target_os = "macos", test))]
pub(super) fn build_resolver_from_resolv_conf(contents: &str) -> Result<TokioResolver, String> {
    let config = parse_macos_resolv_conf(contents)?;
    TokioResolver::builder_with_config(config, TokioRuntimeProvider::default())
        .build()
        .map_err(|err| format!("failed to build TokioResolver: {err}"))
}

#[cfg(target_os = "macos")]
fn build_macos_resolv_conf_resolver() -> Result<TokioResolver, String> {
    let contents = std::fs::read_to_string(MACOS_RESOLV_CONF_PATH)
        .map_err(|err| format!("failed to read {MACOS_RESOLV_CONF_PATH}: {err}"))?;
    build_resolver_from_resolv_conf(&contents)
}

fn build_system_srv_resolver() -> Option<TokioResolver> {
    let primary_err = match TokioResolver::builder_tokio() {
        Ok(builder) => match builder.build() {
            Ok(resolver) => return Some(resolver),
            Err(err) => format!("failed to build TokioResolver: {err}"),
        },
        Err(err) => format!("TokioResolver::builder_tokio() failed: {err}"),
    };

    #[cfg(target_os = "macos")]
    {
        tracing::warn!(
            error = %primary_err,
            path = MACOS_RESOLV_CONF_PATH,
            "default system DNS resolver failed; falling back to /etc/resolv.conf on macOS"
        );
        match build_macos_resolv_conf_resolver() {
            Ok(resolver) => Some(resolver),
            Err(fallback_err) => {
                tracing::warn!(
                    error = %fallback_err,
                    path = MACOS_RESOLV_CONF_PATH,
                    "macOS /etc/resolv.conf fallback DNS resolver failed"
                );
                None
            }
        }
    }

    #[cfg(not(target_os = "macos"))]
    {
        tracing::warn!(error = %primary_err, "default system DNS resolver failed");
        None
    }
}

struct CachedResult {
    addrs: Vec<ResolvedAddr>,
    expires_at: Instant,
}

#[cfg(test)]
type TsdnsRedirectFn = Arc<dyn Fn(&str) -> String + Send + Sync>;

pub struct Resolver {
    cache: Mutex<HashMap<String, CachedResult>>,
    nickname_lookup: bool,
    nickname_service: reqwest::Url,
    resolve_srv: Option<SrvLookupFn>,
    http_client: reqwest::Client,
    #[cfg(test)]
    tsdns_redirect: Option<TsdnsRedirectFn>,
}

impl Default for Resolver {
    fn default() -> Self {
        Self::new()
    }
}

impl Resolver {
    /// Create a default resolver (`nickname_lookup: false`, fresh system DNS per SRV lookup).
    pub fn new() -> Self {
        Self::with_options(ResolverOptions::default())
            .expect("default ResolverOptions must be valid")
    }

    /// Create a resolver with custom [`ResolverOptions`], validating `nickname_service` URL.
    pub fn with_options(options: ResolverOptions) -> Result<Self, Error> {
        let nickname_service = validate_nickname_service_url(
            options
                .nickname_service
                .as_deref()
                .unwrap_or(NICKNAME_LOOKUP_URL),
        )?;
        let http_client = match options.http_client {
            Some(c) => c,
            None => reqwest::Client::builder()
                .build()
                .map_err(|e| Error::Teamspeak(e.to_string()))?,
        };
        Ok(Self {
            cache: Mutex::new(HashMap::new()),
            nickname_lookup: options.nickname_lookup,
            nickname_service,
            resolve_srv: options.resolve_srv,
            http_client,
            #[cfg(test)]
            tsdns_redirect: None,
        })
    }

    #[cfg(test)]
    pub(super) fn with_tsdns_redirect(
        mut self,
        redirect: impl Fn(&str) -> String + Send + Sync + 'static,
    ) -> Self {
        self.tsdns_redirect = Some(Arc::new(redirect));
        self
    }

    fn resolve_tsdns_target(&self, tsdns_addr: &str) -> String {
        #[cfg(test)]
        if let Some(redirect) = &self.tsdns_redirect {
            return redirect(tsdns_addr);
        }
        tsdns_addr.to_string()
    }

    fn get_valid_cache(&self, key: &str) -> Option<Vec<ResolvedAddr>> {
        let guard = self.cache.lock();
        let entry = guard.get(key)?;
        if Instant::now() > entry.expires_at {
            return None;
        }
        Some(entry.addrs.clone())
    }

    fn set_cache(&self, key: String, addrs: Vec<ResolvedAddr>) -> Vec<ResolvedAddr> {
        let expires_at = Instant::now() + CACHE_TTL;
        let result: Vec<ResolvedAddr> = addrs
            .into_iter()
            .map(|r| ResolvedAddr {
                addr: r.addr,
                source: r.source,
                expiry: Some(expires_at),
            })
            .collect();
        self.cache.lock().insert(
            key,
            CachedResult {
                addrs: result.clone(),
                expires_at,
            },
        );
        result
    }

    async fn lookup_srv_records(
        &self,
        name: &str,
        signal: Option<&AbortSignal>,
    ) -> Option<Vec<SrvRecord>> {
        let fut = async {
            if let Some(custom) = &self.resolve_srv {
                custom(name.to_string(), signal.cloned()).await.ok()
            } else {
                // Reload system DNS config on every lookup so network/VPN changes take effect
                // immediately, with no hardcoded public DNS fallback (matching JS resolveSrv).
                let resolver = build_system_srv_resolver()?;
                let response = resolver.srv_lookup(name.to_string()).await.ok()?;
                let records: Vec<SrvRecord> = response
                    .answers()
                    .iter()
                    .filter_map(|record| {
                        let RData::SRV(srv) = &record.data else {
                            return None;
                        };
                        Some(SrvRecord {
                            name: srv.target.to_string().trim_end_matches('.').to_string(),
                            port: srv.port,
                            priority: srv.priority,
                            weight: srv.weight,
                        })
                    })
                    .collect();
                Some(records)
            }
        };

        let records = match signal {
            Some(sig) => {
                if sig.is_aborted() {
                    return None;
                }
                tokio::select! {
                    biased;
                    _ = sig.wait_for_abort() => return None,
                    r = fut => r?,
                }
            }
            None => fut.await?,
        };
        if records.is_empty() {
            None
        } else {
            Some(order_srv_records(&records, rand::random::<f64>))
        }
    }

    async fn resolve_srv(
        &self,
        host: &str,
        signal: Option<&AbortSignal>,
    ) -> Option<Vec<ResolvedAddr>> {
        let lookup_name = format!("_ts3._udp.{host}");
        let ordered = self.lookup_srv_records(&lookup_name, signal).await?;
        Some(
            ordered
                .into_iter()
                .map(|srv| ResolvedAddr {
                    addr: join_host_port(srv.name.trim_end_matches('.'), srv.port),
                    source: Some(ResolveSource::SRV.as_str().to_string()),
                    expiry: None,
                })
                .collect(),
        )
    }

    async fn resolve_tsdns_srv(
        &self,
        domains: &[String],
        query_host: &str,
        port: u16,
        signal: Option<&AbortSignal>,
    ) -> Vec<String> {
        for domain in domains {
            if signal.is_some_and(AbortSignal::is_aborted) {
                return Vec::new();
            }
            let lookup_name = format!("_tsdns._tcp.{domain}");
            let Some(ordered) = self.lookup_srv_records(&lookup_name, signal).await else {
                continue;
            };
            for srv in ordered {
                if signal.is_some_and(AbortSignal::is_aborted) {
                    return Vec::new();
                }
                let tsdns_addr = join_host_port(srv.name.trim_end_matches('.'), srv.port);
                let dial_addr = self.resolve_tsdns_target(&tsdns_addr);
                if let Ok(entries) = lookup_tsdns(&dial_addr, query_host, signal).await {
                    let normalized = normalize_tsdns_entries(&entries, port);
                    if !normalized.is_empty() {
                        return normalized;
                    }
                }
            }
        }
        Vec::new()
    }

    async fn resolve_tsdns_direct(
        &self,
        domains: &[String],
        query_host: &str,
        port: u16,
        signal: Option<&AbortSignal>,
    ) -> Vec<String> {
        if domains.is_empty() {
            return Vec::new();
        }
        let mut handles = Vec::with_capacity(domains.len());
        for domain in domains {
            let tsdns_addr = join_host_port(domain, TS_DNS_DEFAULT_PORT);
            let dial_addr = self.resolve_tsdns_target(&tsdns_addr);
            let qhost = query_host.to_string();
            let sig = signal.cloned();
            handles.push(tokio::spawn(async move {
                match lookup_tsdns(&dial_addr, &qhost, sig.as_ref()).await {
                    Ok(entries) => normalize_tsdns_entries(&entries, port),
                    Err(_) => Vec::new(),
                }
            }));
        }
        let mut iter = handles.into_iter();
        while let Some(handle) = iter.next() {
            if let Ok(entries) = handle.await
                && !entries.is_empty()
            {
                for remaining in iter {
                    remaining.abort();
                }
                return entries;
            }
        }
        Vec::new()
    }

    fn resolve_inner<'a>(
        &'a self,
        addr: &'a str,
        signal: Option<&'a AbortSignal>,
        allow_nicknames: bool,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<ResolvedAddr>, Error>> + Send + 'a>> {
        Box::pin(async move {
            check_aborted(signal)?;

            if let Some(cached) = self.get_valid_cache(addr) {
                return Ok(cached);
            }

            let (host, port) = split_host_port(addr)?;

            if is_ip_address(host) {
                return Ok(vec![ResolvedAddr {
                    addr: join_host_port(host, port),
                    source: Some(ResolveSource::Direct.as_str().to_string()),
                    expiry: None,
                }]);
            }

            if allow_nicknames && self.nickname_lookup && !host.contains('.') && host != "localhost"
            {
                let nick =
                    resolve_nickname(host, &self.nickname_service, &self.http_client, signal).await;
                check_aborted(signal)?;
                if let Some(nick_addr) = nick {
                    return self.resolve_inner(&nick_addr, signal, false).await;
                }
            }

            if let Some(srv_results) = self.resolve_srv(host, signal).await {
                return Ok(self.set_cache(addr.to_string(), srv_results));
            }
            check_aborted(signal)?;

            let domain_list = get_domain_list(host);

            let tsdns_srv = self
                .resolve_tsdns_srv(&domain_list, host, port, signal)
                .await;
            check_aborted(signal)?;
            if !tsdns_srv.is_empty() {
                return Ok(self.set_cache(
                    addr.to_string(),
                    tsdns_srv
                        .into_iter()
                        .map(|a| ResolvedAddr {
                            addr: a,
                            source: Some(ResolveSource::TSDNSSRV.as_str().to_string()),
                            expiry: None,
                        })
                        .collect(),
                ));
            }

            let tsdns_direct = self
                .resolve_tsdns_direct(&domain_list, host, port, signal)
                .await;
            check_aborted(signal)?;
            if !tsdns_direct.is_empty() {
                return Ok(self.set_cache(
                    addr.to_string(),
                    tsdns_direct
                        .into_iter()
                        .map(|a| ResolvedAddr {
                            addr: a,
                            source: Some(ResolveSource::TSDNSDirect.as_str().to_string()),
                            expiry: None,
                        })
                        .collect(),
                ));
            }

            check_aborted(signal)?;
            let fallback = vec![ResolvedAddr {
                addr: join_host_port(host, port),
                source: Some(ResolveSource::Direct.as_str().to_string()),
                expiry: None,
            }];
            Ok(self.set_cache(addr.to_string(), fallback))
        })
    }
}

fn check_aborted(signal: Option<&AbortSignal>) -> Result<(), Error> {
    if let Some(sig) = signal {
        if sig.is_aborted() {
            return Err(Error::Teamspeak(
                sig.reason().unwrap_or_else(|| "aborted".to_string()),
            ));
        }
    }
    Ok(())
}

fn parse_tsdns_answer(bytes: &[u8]) -> Vec<String> {
    let line = String::from_utf8_lossy(bytes).trim().to_string();
    if line.is_empty() || line == "404" || line == "errors" {
        Vec::new()
    } else {
        line.split_whitespace().map(str::to_string).collect()
    }
}

/// Query a TSDNS server for `query_host` and return all reported targets (`Vec<String>`),
/// matching `teamspeak-js` `lookupTSDNS` (3s total timeout, 2s socket idle timeout,
/// 8 KiB response cap, IPv4+IPv6, EOF / `404` / `errors` handling).
pub async fn lookup_tsdns(
    tsdns_addr: &str,
    query_host: &str,
    signal: Option<&AbortSignal>,
) -> Result<Vec<String>, Error> {
    lookup_tsdns_with_timeouts(
        tsdns_addr,
        query_host,
        signal,
        TSDNS_TIMEOUT,
        TSDNS_IDLE_TIMEOUT,
    )
    .await
}

pub(super) async fn lookup_tsdns_with_timeouts(
    tsdns_addr: &str,
    query_host: &str,
    signal: Option<&AbortSignal>,
    total_timeout: Duration,
    idle_timeout: Duration,
) -> Result<Vec<String>, Error> {
    check_aborted(signal)?;
    let (host, port_str) = split_host_port_str(tsdns_addr, TS_DNS_DEFAULT_PORT_STR);
    let port = port_str
        .parse::<u16>()
        .ok()
        .filter(|&p| p >= 1)
        .ok_or_else(|| {
            Error::InvalidAddress(InvalidAddressError::new(
                tsdns_addr,
                format!("port {port_str} is not from 1 to 65535"),
            ))
        })?;
    let host_owned = host.to_string();
    let qhost = query_host.to_string();
    let server_label = tsdns_addr.to_string();
    let timeout_label = tsdns_addr.to_string();

    let work = async move {
        let timed_out = || {
            Error::Teamspeak(format!(
                "the TSDNS server {timeout_label} did not answer in time"
            ))
        };

        let mut stream = tokio::time::timeout(
            idle_timeout,
            tokio::net::TcpStream::connect((host_owned.as_str(), port)),
        )
        .await
        .map_err(|_| timed_out())?
        .map_err(|e| Error::Teamspeak(e.to_string()))?;

        tokio::time::timeout(
            idle_timeout,
            stream.write_all(format!("{qhost}\n").as_bytes()),
        )
        .await
        .map_err(|_| timed_out())?
        .map_err(|e| Error::Teamspeak(e.to_string()))?;

        let mut buf: Vec<u8> = Vec::new();
        let mut read_buf = [0u8; 1024];
        loop {
            let n = tokio::time::timeout(idle_timeout, stream.read(&mut read_buf))
                .await
                .map_err(|_| timed_out())?
                .map_err(|e| Error::Teamspeak(e.to_string()))?;
            if n == 0 {
                return Ok(parse_tsdns_answer(&buf));
            }
            buf.extend_from_slice(&read_buf[..n]);
            if let Some(nl_idx) = buf.iter().position(|&b| b == b'\n') {
                if nl_idx < MAX_DISCOVERY_RESPONSE {
                    return Ok(parse_tsdns_answer(&buf[..nl_idx]));
                }
            }
            if buf.len() >= MAX_DISCOVERY_RESPONSE {
                return Err(Error::Teamspeak(format!(
                    "the TSDNS server {server_label} sent {MAX_DISCOVERY_RESPONSE} bytes without ending its answer"
                )));
            }
        }
    };

    let timed = tokio::time::timeout(total_timeout, work);
    let res = match signal {
        Some(sig) => {
            tokio::select! {
                biased;
                _ = sig.wait_for_abort() => return Err(Error::Teamspeak(
                    sig.reason().unwrap_or_else(|| "aborted".to_string()),
                )),
                r = timed => r,
            }
        }
        None => timed.await,
    };

    match res {
        Ok(inner) => inner,
        Err(_) => Err(Error::Teamspeak(format!(
            "the TSDNS server {tsdns_addr} did not answer in time"
        ))),
    }
}

#[async_trait::async_trait]
impl AddrResolver for Resolver {
    async fn resolve(
        &self,
        addr: &str,
        signal: Option<&AbortSignal>,
    ) -> Result<Vec<ResolvedAddr>, Error> {
        self.resolve_with_budget(addr, signal, Duration::from_millis(RESOLVE_BUDGET_MS))
            .await
    }
}

impl Resolver {
    pub(super) async fn resolve_with_budget(
        &self,
        addr: &str,
        signal: Option<&AbortSignal>,
        budget: Duration,
    ) -> Result<Vec<ResolvedAddr>, Error> {
        if addr.is_empty() {
            return Err(Error::InvalidAddress(InvalidAddressError::new(
                addr,
                "empty address",
            )));
        }
        check_aborted(signal)?;

        let budget_signal = AbortSignal::new();
        let bridge = signal.cloned().map(|outer| {
            let inner = budget_signal.clone();
            tokio::spawn(async move {
                outer.wait_for_abort().await;
                if let Some(reason) = outer.reason() {
                    inner.abort_with_reason(reason);
                } else {
                    inner.abort();
                }
            })
        });
        struct BridgeGuard(Option<tokio::task::JoinHandle<()>>);
        impl Drop for BridgeGuard {
            fn drop(&mut self) {
                if let Some(handle) = self.0.take() {
                    handle.abort();
                }
            }
        }
        let _bridge_guard = BridgeGuard(bridge);

        match tokio::time::timeout(budget, self.resolve_inner(addr, Some(&budget_signal), true))
            .await
        {
            Ok(res) => res,
            Err(_) => {
                budget_signal.abort_with_reason("address resolution took too long");
                check_aborted(signal)?;
                let (host, port) = split_host_port(addr)?;
                Ok(vec![ResolvedAddr {
                    addr: join_host_port(host, port),
                    source: Some(ResolveSource::Direct.as_str().to_string()),
                    expiry: None,
                }])
            }
        }
    }
}
