use crate::server_info::{build_initial_server_info, measure_tcp_rtt};
use crate::types::{EngineSettings, ProbeResult, UserAgentMode};
use anyhow::{Context, Result, bail};
use parking_lot::RwLock;
use percent_encoding::percent_decode_str;
use reqwest::header::{
    ACCEPT_ENCODING, ACCEPT_RANGES, CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_RANGE,
    CONTENT_TYPE, ETAG, HeaderMap, HeaderName, HeaderValue, LAST_MODIFIED, RANGE, USER_AGENT,
};
use reqwest::{Client, StatusCode};
use std::collections::{HashMap, HashSet};
use std::net::{IpAddr, SocketAddr};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use url::Url;

const DEFAULT_UA: &str = "Dart/0.1";
const BROWSER_UA: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

#[derive(Debug, Clone)]
pub struct HttpClientConfig {
    pub proxy_url: Option<String>,
    pub user_agent_mode: UserAgentMode,
    pub connect_timeout_secs: u64,
    pub enable_dual_stack: bool,
    pub max_retries_per_worker: u32,
    pub overwrite_existing: bool,
    pub http_write_cache_mb: u32,
}

impl Default for HttpClientConfig {
    fn default() -> Self {
        Self {
            proxy_url: None,
            user_agent_mode: UserAgentMode::Auto,
            connect_timeout_secs: 15,
            enable_dual_stack: true,
            max_retries_per_worker: 5,
            overwrite_existing: false,
            http_write_cache_mb: crate::storage::DEFAULT_HTTP_WRITE_CACHE_MB,
        }
    }
}

impl From<&EngineSettings> for HttpClientConfig {
    fn from(s: &EngineSettings) -> Self {
        Self {
            proxy_url: s
                .proxy_url
                .as_deref()
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(ToString::to_string),
            user_agent_mode: s.user_agent_mode,
            connect_timeout_secs: s.connect_timeout_secs.clamp(5, 120),
            enable_dual_stack: s.enable_dual_stack,
            max_retries_per_worker: s.max_retries_per_worker.clamp(1, 20),
            overwrite_existing: s.overwrite_existing,
            http_write_cache_mb: s.http_write_cache_mb.min(crate::storage::MAX_HTTP_WRITE_CACHE_MB),
        }
    }
}

static GLOBAL_HTTP_CONFIG: OnceLock<RwLock<HttpClientConfig>> = OnceLock::new();
static HTTP_CONFIG_GEN: AtomicU64 = AtomicU64::new(1);
static SHARED_H1_CLIENT: OnceLock<RwLock<Option<(u64, Client)>>> = OnceLock::new();
static HOST_PREFER_BROWSER_UA: OnceLock<RwLock<HashSet<String>>> = OnceLock::new();
static PROBE_CACHE: OnceLock<RwLock<HashMap<String, (Instant, ProbeResult)>>> = OnceLock::new();

const PROBE_CACHE_TTL: Duration = Duration::from_secs(15);
const MAX_CACHED_PROBES: usize = 32;
const MAX_UA_HOST_ENTRIES: usize = 256;

fn http_config_lock() -> &'static RwLock<HttpClientConfig> {
    GLOBAL_HTTP_CONFIG.get_or_init(|| RwLock::new(HttpClientConfig::default()))
}

fn shared_h1_lock() -> &'static RwLock<Option<(u64, Client)>> {
    SHARED_H1_CLIENT.get_or_init(|| RwLock::new(None))
}

fn host_ua_lock() -> &'static RwLock<HashSet<String>> {
    HOST_PREFER_BROWSER_UA.get_or_init(|| RwLock::new(HashSet::new()))
}

fn probe_cache_lock() -> &'static RwLock<HashMap<String, (Instant, ProbeResult)>> {
    PROBE_CACHE.get_or_init(|| RwLock::new(HashMap::new()))
}

pub fn set_http_config(cfg: HttpClientConfig) {
    *http_config_lock().write() = cfg;
    HTTP_CONFIG_GEN.fetch_add(1, Ordering::AcqRel);
    *shared_h1_lock().write() = None;
}

pub fn get_http_config() -> HttpClientConfig {
    http_config_lock().read().clone()
}

/// Returns a cached, pooled HTTP/1.1 client so probes and unpinned HTTP/1.1 workers
/// avoid rebuilding TLS root stores and reading Windows proxy settings on every connection.
/// HTTP/1.1 never multiplexes requests onto one TCP socket, so concurrent workers sharing
/// this client still open independent TCP connections and reuse idle keep-alive sockets.
pub fn shared_http1_client() -> Result<Client> {
    let config_gen = HTTP_CONFIG_GEN.load(Ordering::Acquire);
    {
        let guard = shared_h1_lock().read();
        if let Some((cached_gen, client)) = guard.as_ref() {
            if *cached_gen == config_gen {
                return Ok(client.clone());
            }
        }
    }
    let built = build_client_internal(true, None, 32)?;
    *shared_h1_lock().write() = Some((config_gen, built.clone()));
    Ok(built)
}

/// Pre-initializes the shared HTTP/1.1 client (TLS roots + system proxy config) so
/// the first download starts with zero client-builder overhead.
pub fn prewarm_http_clients() {
    let _ = shared_http1_client();
}

fn host_key(url_str: &str) -> Option<String> {
    Url::parse(url_str)
        .ok()
        .and_then(|u| u.host_str().map(|h| h.to_ascii_lowercase()))
}

fn probe_cache_key(url: &str, custom_headers: &HashMap<String, String>) -> String {
    if custom_headers.is_empty() {
        return url.to_string();
    }
    let mut pairs: Vec<(&str, &str)> = custom_headers
        .iter()
        .map(|(k, v)| (k.trim(), v.trim()))
        .collect();
    pairs.sort_unstable();
    let mut key = String::with_capacity(url.len() + 64);
    key.push_str(url);
    for (k, v) in pairs {
        key.push('\n');
        key.push_str(k);
        key.push(':');
        key.push_str(v);
    }
    key
}

fn cache_probe_result(url: &str, custom_headers: &HashMap<String, String>, result: &ProbeResult) {
    let key = probe_cache_key(url, custom_headers);
    let now = Instant::now();
    let mut map = probe_cache_lock().write();
    map.retain(|_, (ts, _)| now.duration_since(*ts) < PROBE_CACHE_TTL);
    if map.len() >= MAX_CACHED_PROBES {
        if let Some(oldest) = map
            .iter()
            .min_by_key(|(_, (ts, _))| *ts)
            .map(|(k, _)| k.clone())
        {
            map.remove(&oldest);
        }
    }
    map.insert(key, (now, result.clone()));
}

fn take_cached_probe(url: &str, custom_headers: &HashMap<String, String>) -> Option<ProbeResult> {
    let key = probe_cache_key(url, custom_headers);
    let now = Instant::now();
    let mut map = probe_cache_lock().write();
    let (ts, res) = map.remove(&key)?;
    if now.duration_since(ts) < PROBE_CACHE_TTL {
        Some(res)
    } else {
        None
    }
}

/// Resolves all IPv6 and IPv4 socket addresses for a URL and interleaves them
/// `[v6_0, v4_0, v6_1, v4_1, ...]` so consecutive workers can spread load across dual-stack IPs.
pub async fn resolve_interleaved_addrs(url_str: &str) -> Vec<SocketAddr> {
    let Ok(parsed) = Url::parse(url_str) else {
        return Vec::new();
    };
    let Some(host) = parsed.host_str() else {
        return Vec::new();
    };
    let Some(port) = parsed.port_or_known_default() else {
        return Vec::new();
    };
    // Skip OS DNS lookup when host is already an IPv4/IPv6 literal.
    let stripped = host.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = stripped.parse::<IpAddr>() {
        return vec![SocketAddr::new(ip, port)];
    }
    let Ok(addrs) = tokio::net::lookup_host((host, port)).await else {
        return Vec::new();
    };

    let mut v6 = Vec::new();
    let mut v4 = Vec::new();
    for addr in addrs {
        if addr.is_ipv6() {
            if !v6.contains(&addr) {
                v6.push(addr);
            }
        } else if !v4.contains(&addr) {
            v4.push(addr);
        }
    }

    let mut out = Vec::with_capacity(v6.len() + v4.len());
    let max_len = v6.len().max(v4.len());
    for i in 0..max_len {
        if let Some(&a) = v6.get(i) {
            out.push(a);
        }
        if let Some(&a) = v4.get(i) {
            out.push(a);
        }
    }
    out
}

fn build_client_internal(
    force_http1: bool,
    pin: Option<(&str, SocketAddr)>,
    max_idle_per_host: usize,
) -> Result<Client> {
    let cfg = get_http_config();
    let timeout_secs = cfg.connect_timeout_secs.clamp(5, 120);
    let has_custom_proxy = cfg
        .proxy_url
        .as_deref()
        .is_some_and(|p| !p.trim().is_empty());

    let mut builder = Client::builder()
        .no_gzip()
        .no_brotli()
        .no_zstd()
        .no_deflate()
        .pool_max_idle_per_host(max_idle_per_host.max(1))
        .tcp_nodelay(true)
        .tcp_keepalive(Duration::from_secs(30))
        .http2_adaptive_window(true)
        .http2_initial_stream_window_size(Some(4 * 1024 * 1024))
        .http2_initial_connection_window_size(Some(8 * 1024 * 1024))
        .connect_timeout(Duration::from_secs(timeout_secs))
        .read_timeout(Duration::from_secs(timeout_secs.max(20)));

    if force_http1 {
        builder = builder.http1_only();
    }
    if let Some(proxy_str) = cfg.proxy_url.as_deref() {
        let trimmed = proxy_str.trim();
        if !trimmed.is_empty() {
            let proxy = reqwest::Proxy::all(trimmed)
                .with_context(|| format!("Invalid proxy URL: {trimmed}"))?;
            builder = builder.proxy(proxy);
        }
    }
    if !has_custom_proxy {
        if let Some((host, addr)) = pin {
            builder = builder.resolve(host, addr);
        }
    }

    builder.build().context("Failed to build worker HTTP client")
}

/// Builds an isolated HTTP client owned by a single download worker.
/// Never share one client across concurrent Range workers when `force_http1` is false,
/// or HTTP/2 would multiplex all streams onto a single TCP congestion window.
pub fn build_worker_client_pinned(
    force_http1: bool,
    pin: Option<(&str, SocketAddr)>,
) -> Result<Client> {
    if force_http1 && pin.is_none() {
        return shared_http1_client();
    }
    build_client_internal(force_http1, pin, 1)
}

pub fn build_worker_client(force_http1: bool) -> Result<Client> {
    build_client_internal(force_http1, None, 1)
}

/// Builds a pooled HTTP client sized for concurrent HLS/DASH segment workers so
/// keep-alive sockets stay warm across segment fetches instead of tearing down after each segment.
pub fn build_pool_client(force_http1: bool, max_idle_per_host: usize) -> Result<Client> {
    build_client_internal(force_http1, None, max_idle_per_host)
}

pub fn custom_user_agent(custom: &HashMap<String, String>) -> Option<String> {
    custom
        .iter()
        .find(|(k, _)| k.trim().eq_ignore_ascii_case("user-agent"))
        .map(|(_, v)| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

pub fn build_header_map_with_ua(
    custom: &HashMap<String, String>,
    ua_override: Option<&str>,
) -> HeaderMap {
    let mut map = HeaderMap::new();
    let mut has_ua = false;

    for (k, v) in custom {
        let lower = k.trim().to_ascii_lowercase();
        if matches!(
            lower.as_str(),
            "range" | "accept-encoding" | "host" | "connection" | "content-length"
        ) {
            continue;
        }
        if lower == "user-agent" {
            if ua_override.is_some() {
                continue;
            }
            has_ua = true;
        }
        if let (Ok(name), Ok(val)) = (
            HeaderName::from_bytes(k.trim().as_bytes()),
            HeaderValue::from_str(v.trim()),
        ) {
            map.insert(name, val);
        }
    }

    if let Some(ua) = ua_override {
        if let Ok(val) = HeaderValue::from_str(ua) {
            map.insert(USER_AGENT, val);
        }
    } else if !has_ua {
        map.insert(USER_AGENT, HeaderValue::from_static(DEFAULT_UA));
    }
    map.insert(ACCEPT_ENCODING, HeaderValue::from_static("identity"));
    map
}

pub fn build_header_map(custom: &HashMap<String, String>) -> HeaderMap {
    build_header_map_with_ua(custom, None)
}

pub fn sanitize_filename(raw: &str) -> String {
    let base = raw
        .rsplit(['/', '\\'])
        .next()
        .unwrap_or(raw)
        .trim();

    let mut cleaned: String = base
        .chars()
        .map(|c| match c {
            '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*' => '_',
            c if c.is_control() => '_',
            c => c,
        })
        .collect();

    cleaned = cleaned.trim_matches(|c| c == ' ' || c == '.').to_string();
    if cleaned.is_empty() {
        return "download.bin".to_string();
    }

    // Avoid Windows reserved device names
    let upper = cleaned.to_ascii_uppercase();
    let stem = upper.split('.').next().unwrap_or(&upper);
    if matches!(
        stem,
        "CON" | "PRN" | "AUX" | "NUL"
            | "COM1" | "COM2" | "COM3" | "COM4" | "COM5" | "COM6" | "COM7" | "COM8" | "COM9"
            | "LPT1" | "LPT2" | "LPT3" | "LPT4" | "LPT5" | "LPT6" | "LPT7" | "LPT8" | "LPT9"
    ) {
        cleaned = format!("_{cleaned}");
    }
    cleaned
}

pub fn parse_content_disposition_filename(header_val: &str) -> Option<String> {
    // Prefer RFC 5987 `filename*=UTF-8''...`
    for part in header_val.split(';') {
        let trimmed = part.trim();
        if let Some(rest) = trimmed
            .strip_prefix("filename*=")
            .or_else(|| trimmed.strip_prefix("FILENAME*="))
        {
            let val = rest.trim().trim_matches('"');
            let encoded = if let Some((_, rhs)) = val.split_once("''") {
                rhs
            } else {
                val
            };
            let decoded = percent_decode_str(encoded).decode_utf8_lossy().to_string();
            let clean = sanitize_filename(&decoded);
            if !clean.is_empty() && clean != "download.bin" {
                return Some(clean);
            }
        }
    }

    // Fallback to standard `filename="..."`
    for part in header_val.split(';') {
        let trimmed = part.trim();
        if let Some(rest) = trimmed
            .strip_prefix("filename=")
            .or_else(|| trimmed.strip_prefix("FILENAME="))
        {
            let unquoted = rest.trim().trim_matches('"').trim_matches('\'');
            let decoded = percent_decode_str(unquoted).decode_utf8_lossy().to_string();
            let clean = sanitize_filename(&decoded);
            if !clean.is_empty() && clean != "download.bin" {
                return Some(clean);
            }
        }
    }

    None
}

pub fn infer_filename_from_url(url_str: &str) -> String {
    if let Ok(parsed) = Url::parse(url_str) {
        if let Some(segments) = parsed.path_segments() {
            if let Some(last) = segments.rev().find(|s| !s.is_empty()) {
                let decoded = percent_decode_str(last).decode_utf8_lossy().to_string();
                let clean = sanitize_filename(&decoded);
                if !clean.is_empty() && clean != "download.bin" {
                    return clean;
                }
            }
        }
        if let Some(host) = parsed.host_str() {
            return sanitize_filename(&format!("{host}.bin"));
        }
    }
    "download.bin".to_string()
}

fn parse_content_range_total(val: &str) -> Option<u64> {
    // e.g. "bytes 0-0/123456" or "bytes */123456"
    let (_, total_part) = val.trim().split_once('/')?;
    let total_part = total_part.trim();
    if total_part == "*" {
        None
    } else {
        total_part.parse::<u64>().ok()
    }
}

fn parse_content_range_span(val: &str) -> Option<(u64, u64)> {
    // e.g. "bytes 0-2097151/536870912" -> Some((0, 2097152)) (exclusive end)
    let trimmed = val.trim();
    let rest = trimmed
        .strip_prefix("bytes ")
        .or_else(|| trimmed.strip_prefix("BYTES "))?;
    let (range_part, _) = rest.split_once('/')?;
    let (start_s, end_s) = range_part.trim().split_once('-')?;
    let start = start_s.trim().parse::<u64>().ok()?;
    let end_incl = end_s.trim().parse::<u64>().ok()?;
    (end_incl >= start).then_some((start, end_incl + 1))
}

pub(crate) struct DownloadProbe {
    pub result: ProbeResult,
    /// Warm HTTP client from the probe (only present when the 1-byte 206 probe body drained cleanly).
    pub warm_client: Option<(Client, Option<SocketAddr>)>,
    /// Live 200 OK or 206 Partial Content response stream starting at byte 0, avoiding a duplicate GET.
    pub initial_response: Option<reqwest::Response>,
    /// Exclusive end offset of `initial_response` when it covers a prefix `[0, end)` of a larger file.
    pub initial_range_end: Option<u64>,
    /// Background TCP RTT measurement handle so downloads start without waiting an extra RTT.
    pub rtt_task: Option<tokio::task::JoinHandle<Option<u64>>>,
    /// Background dual-stack DNS lookup so Worker #1 starts immediately without waiting for DNS.
    pub dns_task: Option<tokio::task::JoinHandle<Vec<SocketAddr>>>,
}

/// Files at or below this size use the single-request fast path (no second GET,
/// no post-probe DNS lookup, no multi-socket coordinator, no NTFS sparse ioctl).
pub const SMALL_FILE_FAST_PATH_BYTES: u64 = 2 * 1024 * 1024;

pub async fn probe_url(url: &str, custom_headers: &HashMap<String, String>) -> Result<ProbeResult> {
    let mut probed = probe_url_with_mode(url, custom_headers, false).await?;
    drop(probed.initial_response);
    drop(probed.warm_client);
    if let Some(task) = probed.dns_task.take() {
        if let Ok(addrs) = task.await {
            probed.result.resolved_addrs = addrs;
        }
    }
    if let Some(task) = probed.rtt_task.take() {
        if let Ok(Some(rtt)) = task.await {
            if let Some(info) = probed.result.server_info.as_mut() {
                info.rtt_ms = Some(rtt);
            }
        }
    }
    cache_probe_result(url, custom_headers, &probed.result);
    Ok(probed.result)
}

#[derive(Debug, Clone)]
pub(crate) struct CapturedHttpHint {
    pub total_bytes: u64,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
}

pub(crate) fn synthesize_captured_probe(
    url: &str,
    custom_headers: &HashMap<String, String>,
    filename_override: Option<&str>,
    hint: &CapturedHttpHint,
) -> DownloadProbe {
    let effective_user_agent =
        custom_user_agent(custom_headers).unwrap_or_else(|| BROWSER_UA.to_string());
    let filename = filename_override
        .filter(|s| !s.trim().is_empty())
        .map(sanitize_filename)
        .unwrap_or_else(|| infer_filename_from_url(url));
    let is_proxied = get_http_config()
        .proxy_url
        .as_deref()
        .is_some_and(|p| !p.trim().is_empty());
    let dns_task = if !is_proxied {
        let final_url = url.to_string();
        Some(tokio::spawn(async move {
            resolve_interleaved_addrs(&final_url).await
        }))
    } else {
        None
    };

    DownloadProbe {
        result: ProbeResult {
            final_url: url.to_string(),
            total_size: Some(hint.total_bytes),
            supports_range: true,
            filename,
            etag: hint.etag.clone(),
            last_modified: hint.last_modified.clone(),
            content_type: None,
            http1_supported: true,
            effective_user_agent,
            resolved_addrs: Vec::new(),
            server_info: None,
        },
        warm_client: None,
        initial_response: None,
        initial_range_end: None,
        rtt_task: None,
        dns_task,
    }
}

pub(crate) async fn probe_url_for_download(
    url: &str,
    custom_headers: &HashMap<String, String>,
) -> Result<DownloadProbe> {
    if let Some(cached) = take_cached_probe(url, custom_headers) {
        return Ok(DownloadProbe {
            result: cached,
            warm_client: None,
            initial_response: None,
            initial_range_end: None,
            rtt_task: None,
            dns_task: None,
        });
    }
    probe_url_with_mode(url, custom_headers, true).await
}

async fn probe_url_with_mode(
    url: &str,
    custom_headers: &HashMap<String, String>,
    allow_small_fast_path: bool,
) -> Result<DownloadProbe> {
    let cfg = get_http_config();
    let custom_ua = custom_user_agent(custom_headers);

    if let Some(ua) = custom_ua {
        let alternate_ua = if ua.starts_with("Mozilla/") {
            DEFAULT_UA.to_string()
        } else {
            BROWSER_UA.to_string()
        };
        return match probe_with_ua(url, custom_headers, &ua, allow_small_fast_path).await {
            Ok(res) => Ok(res),
            Err(primary_err) if cfg.user_agent_mode == UserAgentMode::Auto => {
                match probe_with_ua(url, custom_headers, &alternate_ua, allow_small_fast_path).await {
                    Ok(res) => Ok(res),
                    Err(_) => Err(primary_err),
                }
            }
            Err(e) => Err(e),
        };
    }

    match cfg.user_agent_mode {
        UserAgentMode::Dart => {
            probe_with_ua(url, custom_headers, DEFAULT_UA, allow_small_fast_path).await
        }
        UserAgentMode::Chrome => {
            probe_with_ua(url, custom_headers, BROWSER_UA, allow_small_fast_path).await
        }
        UserAgentMode::Auto => {
            let host = host_key(url);
            let prefer_browser = host
                .as_ref()
                .is_some_and(|h| host_ua_lock().read().contains(h));
            let (first_ua, second_ua) = if prefer_browser {
                (BROWSER_UA, DEFAULT_UA)
            } else {
                (DEFAULT_UA, BROWSER_UA)
            };
            match probe_with_ua(url, custom_headers, first_ua, allow_small_fast_path).await {
                Ok(res) => Ok(res),
                Err(primary_err) => {
                    match probe_with_ua(url, custom_headers, second_ua, allow_small_fast_path).await
                    {
                        Ok(res) => {
                            if let Some(h) = host {
                                let mut set = host_ua_lock().write();
                                if second_ua == BROWSER_UA {
                                    if set.len() >= MAX_UA_HOST_ENTRIES {
                                        set.clear();
                                    }
                                    set.insert(h);
                                } else {
                                    set.remove(&h);
                                }
                            }
                            Ok(res)
                        }
                        Err(_) => Err(primary_err),
                    }
                }
            }
        }
    }
}

async fn probe_with_ua(
    url: &str,
    custom_headers: &HashMap<String, String>,
    ua: &str,
    allow_small_fast_path: bool,
) -> Result<DownloadProbe> {
    let headers = build_header_map_with_ua(custom_headers, Some(ua));
    let cfg = get_http_config();
    let is_proxied = cfg
        .proxy_url
        .as_deref()
        .is_some_and(|p| !p.trim().is_empty());

    // Try HTTP/1.1 first so multi-socket TCP parallelism is used whenever supported.
    let ((client, resp, http_ttfb_ms), http1_supported) =
        match try_probe_request(url, &headers, true, allow_small_fast_path).await {
            Ok(r) => (r, true),
            Err(h1_err) => {
                let r = try_probe_request(url, &headers, false, allow_small_fast_path)
                    .await
                    .with_context(|| format!("Probe failed (HTTP/1.1: {h1_err})"))?;
                (r, false)
            }
        };

    let status = resp.status();
    if !status.is_success() && status != StatusCode::PARTIAL_CONTENT {
        // Fallback if server rejected Range=0-0 (e.g., 416 on empty file or strict proxy)
        if status == StatusCode::RANGE_NOT_SATISFIABLE {
            drop(resp);
            let req_start = Instant::now();
            let plain_resp = client.get(url).headers(headers).send().await?;
            let plain_ttfb_ms = req_start.elapsed().as_millis() as u64;
            if !plain_resp.status().is_success() {
                bail!("Server returned HTTP {}", plain_resp.status());
            }
            return Ok(finalize_probe_metadata(
                client,
                plain_resp,
                url,
                false,
                http1_supported,
                ua.to_string(),
                plain_ttfb_ms,
                is_proxied,
                cfg.enable_dual_stack,
            )
            .await);
        }
        bail!("Server returned HTTP {}", status);
    }

    let supports_range = status == StatusCode::PARTIAL_CONTENT
        || resp
            .headers()
            .get(ACCEPT_RANGES)
            .and_then(|v| v.to_str().ok())
            .map(|v| v.eq_ignore_ascii_case("bytes"))
            .unwrap_or(false);

    Ok(finalize_probe_metadata(
        client,
        resp,
        url,
        supports_range,
        http1_supported,
        ua.to_string(),
        http_ttfb_ms,
        is_proxied,
        cfg.enable_dual_stack,
    )
    .await)
}

async fn try_probe_request(
    url: &str,
    headers: &HeaderMap,
    force_http1: bool,
    allow_small_fast_path: bool,
) -> Result<(Client, reqwest::Response, u64)> {
    let client = if force_http1 {
        shared_http1_client()?
    } else {
        build_worker_client(false)?
    };
    let range_hdr = if allow_small_fast_path {
        format!("bytes=0-{}", SMALL_FILE_FAST_PATH_BYTES - 1)
    } else {
        "bytes=0-0".to_string()
    };
    let start = Instant::now();
    let resp = client
        .get(url)
        .headers(headers.clone())
        .header(RANGE, range_hdr)
        .send()
        .await?;
    let ttfb_ms = start.elapsed().as_millis() as u64;
    Ok((client, resp, ttfb_ms))
}

#[allow(clippy::too_many_arguments)]
async fn finalize_probe_metadata(
    client: Client,
    resp: reqwest::Response,
    original_url: &str,
    supports_range: bool,
    http1_supported: bool,
    effective_user_agent: String,
    http_ttfb_ms: u64,
    is_proxied: bool,
    enable_dual_stack: bool,
) -> DownloadProbe {
    let remote_addr = resp.remote_addr();
    let status = resp.status();
    let content_len = resp.content_length();
    let resp_headers = resp.headers().clone();

    let mut meta = extract_probe_metadata(
        &resp,
        original_url,
        supports_range,
        http1_supported,
        effective_user_agent,
    );

    let mut warm_client = None;
    let mut initial_response = None;
    let mut initial_range_end = None;

    let range_span = resp_headers
        .get(CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_content_range_span);

    let is_small_complete_206 = status == StatusCode::PARTIAL_CONTENT
        && meta
            .total_size
            .is_some_and(|tot| tot > 0 && tot <= SMALL_FILE_FAST_PATH_BYTES)
        && content_len == meta.total_size;
    let is_small_complete_200 = status == StatusCode::OK
        && meta
            .total_size
            .is_some_and(|tot| tot > 0 && tot <= SMALL_FILE_FAST_PATH_BYTES);
    let is_large_prefix_206 = status == StatusCode::PARTIAL_CONTENT
        && matches!(range_span, Some((0, end)) if end > 1)
        && meta
            .total_size
            .zip(range_span)
            .is_some_and(|(tot, (_, end))| tot > end);

    if is_small_complete_206 || is_small_complete_200 {
        // The entire small file is already arriving on this response — keep it for zero-extra-RTT download.
        initial_response = Some(resp);
    } else if is_large_prefix_206 {
        // Keep the open 2 MiB prefix 206 stream so Worker #1 writes bytes 0..end immediately
        // without aborting the TCP+TLS socket or wasting a second GET.
        initial_range_end = range_span.map(|(_, end)| end);
        initial_response = Some(resp);
        warm_client = Some((client, remote_addr));
    } else if status == StatusCode::PARTIAL_CONTENT && content_len == Some(1) {
        // Drain the 1-byte 206 probe payload so the keep-alive TCP+TLS socket stays warm for Worker #1.
        if matches!(
            tokio::time::timeout(Duration::from_millis(500), resp.bytes()).await,
            Ok(Ok(_))
        ) {
            warm_client = Some((client, remote_addr));
        }
    } else if status == StatusCode::OK && (!supports_range || meta.total_size.is_none()) {
        // Keep the open 200 OK body stream so single-stream downloads avoid a redundant GET.
        initial_response = Some(resp);
    } else {
        drop(resp);
    }

    let is_single_stream_fast = (is_small_complete_206 || is_small_complete_200)
        || (status == StatusCode::OK && (!supports_range || meta.total_size.is_none()))
        || meta
            .total_size
            .is_some_and(|tot| tot <= SMALL_FILE_FAST_PATH_BYTES);

    // Run dual-stack DNS asynchronously so Worker #1 starts immediately on the live probe stream.
    let need_async_dns = !is_single_stream_fast
        && !is_proxied
        && (enable_dual_stack || remote_addr.is_none());
    let dns_task = if need_async_dns {
        let final_url = meta.final_url.clone();
        Some(tokio::spawn(async move {
            resolve_interleaved_addrs(&final_url).await
        }))
    } else {
        None
    };

    let (server_info, rtt_target) = build_initial_server_info(
        &resp_headers,
        remote_addr,
        None,
        http_ttfb_ms,
        is_proxied,
    );
    meta.server_info = server_info;

    let rtt_task = rtt_target.map(|addr| {
        tokio::spawn(async move { measure_tcp_rtt(addr, Duration::from_secs(2)).await })
    });

    DownloadProbe {
        result: meta,
        warm_client,
        initial_response,
        initial_range_end,
        rtt_task,
        dns_task,
    }
}

fn extract_probe_metadata(
    resp: &reqwest::Response,
    original_url: &str,
    supports_range: bool,
    http1_supported: bool,
    effective_user_agent: String,
) -> ProbeResult {
    let final_url = resp.url().to_string();
    let resp_headers = resp.headers();

    let total_size = resp_headers
        .get(CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_content_range_total)
        .or_else(|| {
            if resp.status() == StatusCode::OK {
                resp_headers
                    .get(CONTENT_LENGTH)
                    .and_then(|v| v.to_str().ok())
                    .and_then(|s| s.trim().parse::<u64>().ok())
            } else {
                None
            }
        });

    let etag = resp_headers
        .get(ETAG)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    let last_modified = resp_headers
        .get(LAST_MODIFIED)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());
    let content_type = resp_headers
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.to_string());

    let filename = resp_headers
        .get(CONTENT_DISPOSITION)
        .and_then(|v| v.to_str().ok())
        .and_then(parse_content_disposition_filename)
        .unwrap_or_else(|| infer_filename_from_url(&final_url));
    let filename = if filename == "download.bin" {
        infer_filename_from_url(original_url)
    } else {
        filename
    };

    ProbeResult {
        final_url,
        filename,
        total_size,
        supports_range,
        etag,
        last_modified,
        content_type,
        http1_supported,
        effective_user_agent,
        resolved_addrs: Vec::new(),
        server_info: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_rfc5987_and_standard_filenames() {
        assert_eq!(
            parse_content_disposition_filename(
                "attachment; filename=\"fallback.zip\"; filename*=UTF-8''my%20installer%20v2.exe"
            )
            .as_deref(),
            Some("my installer v2.exe")
        );
        assert_eq!(
            parse_content_disposition_filename("attachment; filename=\"bad:name?.tar.gz\"")
                .as_deref(),
            Some("bad_name_.tar.gz")
        );
    }

    #[tokio::test]
    async fn resolves_ip_literals_without_dns() {
        let v4 = resolve_interleaved_addrs("http://127.0.0.1:8080/file.bin").await;
        assert_eq!(v4.len(), 1);
        assert_eq!(v4[0].to_string(), "127.0.0.1:8080");

        let v6 = resolve_interleaved_addrs("https://[::1]/file.bin").await;
        assert_eq!(v6.len(), 1);
        assert_eq!(v6[0].to_string(), "[::1]:443");
    }
}
