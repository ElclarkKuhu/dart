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
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::sync::OnceLock;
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
        }
    }
}

static GLOBAL_HTTP_CONFIG: OnceLock<RwLock<HttpClientConfig>> = OnceLock::new();

fn http_config_lock() -> &'static RwLock<HttpClientConfig> {
    GLOBAL_HTTP_CONFIG.get_or_init(|| RwLock::new(HttpClientConfig::default()))
}

pub fn set_http_config(cfg: HttpClientConfig) {
    *http_config_lock().write() = cfg;
}

pub fn get_http_config() -> HttpClientConfig {
    http_config_lock().read().clone()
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

pub(crate) struct DownloadProbe {
    pub result: ProbeResult,
    /// Warm HTTP client from the probe (only present when the 1-byte 206 probe body drained cleanly).
    pub warm_client: Option<(Client, Option<SocketAddr>)>,
    /// Live 200 OK response stream when the server does not support Range requests, avoiding a duplicate GET.
    pub initial_response: Option<reqwest::Response>,
    /// Background TCP RTT measurement handle so downloads start without waiting an extra RTT.
    pub rtt_task: Option<tokio::task::JoinHandle<Option<u64>>>,
}

/// Files at or below this size use the single-request fast path (no second GET,
/// no post-probe DNS lookup, no multi-socket coordinator, no NTFS sparse ioctl).
pub const SMALL_FILE_FAST_PATH_BYTES: u64 = 2 * 1024 * 1024;

pub async fn probe_url(url: &str, custom_headers: &HashMap<String, String>) -> Result<ProbeResult> {
    let mut probed = probe_url_with_mode(url, custom_headers, false).await?;
    drop(probed.initial_response);
    drop(probed.warm_client);
    if let Some(task) = probed.rtt_task.take() {
        if let Ok(Some(rtt)) = task.await {
            if let Some(info) = probed.result.server_info.as_mut() {
                info.rtt_ms = Some(rtt);
            }
        }
    }
    Ok(probed.result)
}

pub(crate) async fn probe_url_for_download(
    url: &str,
    custom_headers: &HashMap<String, String>,
) -> Result<DownloadProbe> {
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
        UserAgentMode::Auto => match probe_with_ua(url, custom_headers, DEFAULT_UA, allow_small_fast_path).await {
            Ok(res) => Ok(res),
            Err(primary_err) => {
                match probe_with_ua(url, custom_headers, BROWSER_UA, allow_small_fast_path).await {
                    Ok(res) => Ok(res),
                    Err(_) => Err(primary_err),
                }
            }
        },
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
    let client = build_worker_client(force_http1)?;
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

    let is_small_complete_206 = status == StatusCode::PARTIAL_CONTENT
        && meta
            .total_size
            .is_some_and(|tot| tot > 0 && tot <= SMALL_FILE_FAST_PATH_BYTES)
        && content_len == meta.total_size;
    let is_small_complete_200 = status == StatusCode::OK
        && meta
            .total_size
            .is_some_and(|tot| tot > 0 && tot <= SMALL_FILE_FAST_PATH_BYTES);

    if is_small_complete_206 || is_small_complete_200 {
        // The entire small file is already arriving on this response — keep it for zero-extra-RTT download.
        initial_response = Some(resp);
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

    let skip_extra_dns = initial_response.is_some()
        || meta
            .total_size
            .is_some_and(|tot| tot <= SMALL_FILE_FAST_PATH_BYTES);
    let addrs = if skip_extra_dns {
        Vec::new()
    } else if enable_dual_stack && !is_proxied {
        resolve_interleaved_addrs(&meta.final_url).await
    } else if !is_proxied && remote_addr.is_none() {
        resolve_interleaved_addrs(&meta.final_url).await
    } else {
        Vec::new()
    };
    let fallback_addr = addrs.first().copied();
    meta.resolved_addrs = addrs;

    let (server_info, rtt_target) = build_initial_server_info(
        &resp_headers,
        remote_addr,
        fallback_addr,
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
        rtt_task,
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
