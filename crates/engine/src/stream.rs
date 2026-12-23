use crate::http::{
    build_header_map, build_pool_client, build_worker_client, get_http_config, sanitize_filename,
};
use crate::limiter::{TokenBucket, acquire_both};
use crate::scheduler::ActiveControl;
use crate::server_info::collect_server_info;
use crate::storage::{atomic_replace, resolve_unique_path};
use crate::types::{
    DownloadId, DownloadKind, DownloadSnapshot, DownloadStatus, ServerInfo, StreamProbe,
    StreamVariant,
};
use aes::cipher::{BlockModeDecrypt, KeyIvInit, block_padding::Pkcs7};
use anyhow::{Result, anyhow, bail};
use chrono::Utc;
use parking_lot::{Mutex, RwLock};
use quick_xml::Reader;
use quick_xml::events::Event;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tracing::{info, warn};
use url::Url;

type Aes128CbcDec = cbc::Decryptor<aes::Aes128>;

pub fn detect_stream_kind(url: &str, content_type: Option<&str>) -> Option<DownloadKind> {
    if let Ok(parsed) = Url::parse(url) {
        let lower_path = parsed.path().to_ascii_lowercase();
        if lower_path.ends_with(".m3u8") || lower_path.contains(".m3u8") {
            return Some(DownloadKind::Hls);
        }
        if lower_path.ends_with(".mpd") || lower_path.contains(".mpd") {
            return Some(DownloadKind::Dash);
        }
    }
    if let Some(ct) = content_type {
        let l = ct.to_ascii_lowercase();
        if l.contains("mpegurl") {
            return Some(DownloadKind::Hls);
        }
        if l.contains("dash+xml") {
            return Some(DownloadKind::Dash);
        }
    }
    None
}

#[derive(Debug, Clone)]
struct SegmentItem {
    index: usize,
    url: String,
    key_uri: Option<String>,
    iv: Option<[u8; 16]>,
    media_seq: u64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct StreamCheckpoint {
    done_indices: Vec<usize>,
}

fn resolve_url(base: &Url, rel: &str) -> Result<String> {
    Ok(base.join(rel.trim())?.to_string())
}

fn parse_attr_map(line: &str) -> HashMap<String, String> {
    let mut map = HashMap::new();
    let mut rest = line.trim();
    while !rest.is_empty() {
        let Some((key, after_eq)) = rest.split_once('=') else {
            break;
        };
        let key = key.trim().to_ascii_uppercase();
        let after_eq = after_eq.trim_start();
        if let Some(quoted) = after_eq.strip_prefix('"') {
            if let Some((val, next)) = quoted.split_once('"') {
                map.insert(key, val.to_string());
                rest = next.trim_start_matches(',').trim_start();
            } else {
                break;
            }
        } else if let Some((val, next)) = after_eq.split_once(',') {
            map.insert(key, val.trim().to_string());
            rest = next.trim_start();
        } else {
            map.insert(key, after_eq.trim().to_string());
            break;
        }
    }
    map
}

fn parse_iv_hex(raw: &str) -> Option<[u8; 16]> {
    let cleaned = raw.trim().trim_start_matches("0x").trim_start_matches("0X");
    let padded = format!("{cleaned:0>32}");
    let bytes = hex::decode(padded).ok()?;
    if bytes.len() != 16 {
        return None;
    }
    let mut out = [0u8; 16];
    out.copy_from_slice(&bytes);
    Some(out)
}

fn suggest_video_filename(url: &str, fallback: &str) -> String {
    if let Ok(parsed) = Url::parse(url) {
        if let Some(seg) = parsed.path_segments().and_then(|s| s.rev().find(|p| !p.is_empty())) {
            let stem = seg
                .trim_end_matches(".m3u8")
                .trim_end_matches(".mpd")
                .trim_matches('.');
            if !stem.is_empty() && stem != "master" && stem != "index" && stem != "playlist" {
                return sanitize_filename(&format!("{stem}.mp4"));
            }
        }
    }
    sanitize_filename(fallback)
}

async fn fetch_text_with_server_info(
    client: &Client,
    url: &str,
    headers: &HashMap<String, String>,
) -> Result<(String, Option<ServerInfo>)> {
    let start = Instant::now();
    let resp = client
        .get(url)
        .headers(build_header_map(headers))
        .send()
        .await?;
    let http_ttfb_ms = start.elapsed().as_millis() as u64;
    if !resp.status().is_success() {
        bail!("HTTP {} fetching manifest {}", resp.status(), url);
    }
    let remote_addr = resp.remote_addr();
    let resp_headers = resp.headers().clone();
    let text = resp.text().await?;
    let is_proxied = get_http_config()
        .proxy_url
        .as_deref()
        .is_some_and(|p| !p.trim().is_empty());
    let server_info =
        collect_server_info(&resp_headers, remote_addr, None, http_ttfb_ms, is_proxied).await;
    Ok((text, server_info))
}

async fn fetch_text(client: &Client, url: &str, headers: &HashMap<String, String>) -> Result<String> {
    let (text, _) = fetch_text_with_server_info(client, url, headers).await?;
    Ok(text)
}

fn parse_hls_master_variants(text: &str, base_url: &Url) -> Vec<StreamVariant> {
    let mut variants = Vec::new();
    let lines: Vec<&str> = text.lines().map(|l| l.trim()).collect();
    let mut i = 0usize;
    while i < lines.len() {
        if let Some(attr_str) = lines[i].strip_prefix("#EXT-X-STREAM-INF:") {
            let attrs = parse_attr_map(attr_str);
            let bandwidth = attrs.get("BANDWIDTH").and_then(|b| b.parse::<u64>().ok());
            let resolution = attrs.get("RESOLUTION").cloned();
            let codecs = attrs.get("CODECS").cloned();
            // Next non-empty, non-comment line is variant URI
            let mut j = i + 1;
            while j < lines.len() && (lines[j].is_empty() || lines[j].starts_with('#')) {
                j += 1;
            }
            if j < lines.len() {
                if let Ok(v_url) = resolve_url(base_url, lines[j]) {
                    let label = match (&resolution, bandwidth) {
                        (Some(r), Some(bw)) => format!("{r} ({} kbps)", bw / 1000),
                        (Some(r), None) => r.clone(),
                        (None, Some(bw)) => format!("{} kbps", bw / 1000),
                        _ => format!("Variant {}", variants.len() + 1),
                    };
                    variants.push(StreamVariant {
                        id: v_url.clone(),
                        label,
                        bandwidth,
                        resolution,
                        codecs,
                        url: v_url,
                    });
                }
            }
            i = j;
        }
        i += 1;
    }
    variants.sort_by(|a, b| b.bandwidth.cmp(&a.bandwidth));
    variants
}

pub async fn probe_stream(
    url: &str,
    headers: &HashMap<String, String>,
    kind_hint: Option<DownloadKind>,
) -> Result<StreamProbe> {
    let client = build_worker_client(false)?;
    let text = fetch_text(&client, url, headers).await?;
    let kind = kind_hint
        .or_else(|| detect_stream_kind(url, None))
        .unwrap_or_else(|| {
            if text.contains("<MPD") {
                DownloadKind::Dash
            } else {
                DownloadKind::Hls
            }
        });

    let base_url = Url::parse(url)?;
    let suggested = suggest_video_filename(url, "video_stream.mp4");

    match kind {
        DownloadKind::Hls => {
            let variants = parse_hls_master_variants(&text, &base_url);
            let is_live = variants.is_empty() && !text.contains("#EXT-X-ENDLIST");
            Ok(StreamProbe {
                kind: DownloadKind::Hls,
                url: url.to_string(),
                suggested_filename: suggested,
                variants,
                is_live,
            })
        }
        DownloadKind::Dash => {
            let parsed = parse_dash_mpd(&text, &base_url)?;
            let mut variants: Vec<StreamVariant> = parsed
                .video_reps
                .iter()
                .map(|r| StreamVariant {
                    id: r.id.clone(),
                    label: match (r.width, r.height, r.bandwidth) {
                        (Some(w), Some(h), Some(bw)) => {
                            format!("{w}x{h} ({} kbps)", bw / 1000)
                        }
                        (None, None, Some(bw)) => format!("{} ({} kbps)", r.id, bw / 1000),
                        _ => r.id.clone(),
                    },
                    bandwidth: r.bandwidth,
                    resolution: r.width.zip(r.height).map(|(w, h)| format!("{w}x{h}")),
                    codecs: r.codecs.clone(),
                    url: url.to_string(),
                })
                .collect();
            variants.sort_by(|a, b| b.bandwidth.cmp(&a.bandwidth));
            Ok(StreamProbe {
                kind: DownloadKind::Dash,
                url: url.to_string(),
                suggested_filename: suggested,
                variants,
                is_live: parsed.is_dynamic,
            })
        }
        DownloadKind::Http | DownloadKind::Torrent | DownloadKind::Ytdl => bail!("Not a stream manifest"),
    }
}

fn parse_hls_media_playlist(text: &str, base_url: &Url) -> Result<(Option<String>, Vec<SegmentItem>)> {
    let mut media_seq: u64 = 0;
    let mut current_key_uri: Option<String> = None;
    let mut current_iv: Option<[u8; 16]> = None;
    let mut init_map_url: Option<String> = None;
    let mut segments = Vec::new();
    let mut expect_seg_uri = false;

    for raw in text.lines() {
        let line = raw.trim();
        if line.is_empty() {
            continue;
        }
        if let Some(seq_str) = line.strip_prefix("#EXT-X-MEDIA-SEQUENCE:") {
            media_seq = seq_str.trim().parse().unwrap_or(0);
        } else if let Some(map_attrs) = line.strip_prefix("#EXT-X-MAP:") {
            let attrs = parse_attr_map(map_attrs);
            if let Some(uri) = attrs.get("URI") {
                init_map_url = Some(resolve_url(base_url, uri)?);
            }
        } else if let Some(key_attrs) = line.strip_prefix("#EXT-X-KEY:") {
            let attrs = parse_attr_map(key_attrs);
            let method = attrs.get("METHOD").map(|s| s.as_str()).unwrap_or("NONE");
            if method == "NONE" {
                current_key_uri = None;
                current_iv = None;
            } else if method == "AES-128" {
                current_key_uri = attrs
                    .get("URI")
                    .map(|u| resolve_url(base_url, u))
                    .transpose()?;
                current_iv = attrs.get("IV").and_then(|s| parse_iv_hex(s));
            }
        } else if line.starts_with("#EXTINF:") {
            expect_seg_uri = true;
        } else if !line.starts_with('#') && expect_seg_uri {
            expect_seg_uri = false;
            let seg_url = resolve_url(base_url, line)?;
            let idx = segments.len();
            segments.push(SegmentItem {
                index: idx,
                url: seg_url,
                key_uri: current_key_uri.clone(),
                iv: current_iv,
                media_seq,
            });
            media_seq += 1;
        }
    }

    Ok((init_map_url, segments))
}

#[derive(Debug, Clone)]
struct DashRep {
    id: String,
    bandwidth: Option<u64>,
    width: Option<u32>,
    height: Option<u32>,
    codecs: Option<String>,
    init_url: Option<String>,
    segment_urls: Vec<String>,
}

struct ParsedDash {
    is_dynamic: bool,
    video_reps: Vec<DashRep>,
    audio_reps: Vec<DashRep>,
}

fn expand_dash_template(tmpl: &str, rep_id: &str, number: u64, time: u64, bandwidth: u64) -> String {
    let mut s = tmpl
        .replace("$RepresentationID$", rep_id)
        .replace("$Bandwidth$", &bandwidth.to_string())
        .replace("$Time$", &time.to_string())
        .replace("$Number$", &number.to_string());

    // Handle $Number%0Nd$ if present
    while let Some(pos) = s.find("$Number%0") {
        if let Some(end) = s[pos..].find("d$") {
            let width_str = &s[pos + 9..pos + end];
            if let Ok(width) = width_str.parse::<usize>() {
                let formatted = format!("{number:0width$}");
                s.replace_range(pos..pos + end + 2, &formatted);
                continue;
            }
        }
        break;
    }
    s
}

#[derive(Default, Clone)]
struct SegTemplate {
    initialization: Option<String>,
    media: Option<String>,
    start_number: u64,
    duration: Option<u64>,
    timeline: Vec<(Option<u64>, u64, i64)>, // (t, d, r)
}

fn parse_dash_mpd(xml: &str, base_url: &Url) -> Result<ParsedDash> {
    let mut reader = Reader::from_str(xml);
    reader.config_mut().trim_text(true);

    let mut is_dynamic = false;
    let mut mpd_duration_secs = 0.0f64;
    let mut period_base: Option<String> = None;
    let mut adapt_content_type = String::new();
    let mut adapt_mime = String::new();
    let mut adapt_tmpl: Option<SegTemplate> = None;

    let mut in_adapt = false;
    let mut in_rep = false;
    let mut in_base_url = false;
    let mut current_rep_id = String::new();
    let mut current_rep_bw: Option<u64> = None;
    let mut current_rep_w: Option<u32> = None;
    let mut current_rep_h: Option<u32> = None;
    let mut current_rep_codecs: Option<String> = None;
    let mut rep_base: Option<String> = None;
    let mut rep_tmpl: Option<SegTemplate> = None;
    let mut rep_seg_list_init: Option<String> = None;
    let mut rep_seg_list_urls: Vec<String> = Vec::new();
    let mut in_seg_timeline = false;

    let mut video_reps = Vec::new();
    let mut audio_reps = Vec::new();

    let mut buf = Vec::new();
    loop {
        let ev = reader.read_event_into(&mut buf);
        match ev {
            Ok(Event::Start(ref e)) | Ok(Event::Empty(ref e)) => {
                let is_empty = matches!(ev, Ok(Event::Empty(_)));
                let tag = e.name().as_ref().to_string();
                let mut attrs = HashMap::new();
                for a in e.attributes().flatten() {
                    let k = a.key.as_ref().to_string();
                    let v = a.value.to_string();
                    attrs.insert(k, v);
                }

                match tag.as_str() {
                    "MPD" => {
                        if attrs.get("type").map(|s| s == "dynamic").unwrap_or(false) {
                            is_dynamic = true;
                        }
                        if let Some(d) = attrs.get("mediaPresentationDuration") {
                            mpd_duration_secs = parse_iso8601_duration(d).unwrap_or(0.0);
                        }
                    }
                    "BaseURL" if !is_empty => {
                        in_base_url = true;
                    }
                    "AdaptationSet" => {
                        in_adapt = !is_empty;
                        adapt_content_type = attrs.get("contentType").cloned().unwrap_or_default();
                        adapt_mime = attrs.get("mimeType").cloned().unwrap_or_default();
                        adapt_tmpl = None;
                    }
                    "Representation" => {
                        in_rep = true;
                        current_rep_id = attrs.get("id").cloned().unwrap_or_else(|| "0".to_string());
                        current_rep_bw = attrs.get("bandwidth").and_then(|s| s.parse().ok());
                        current_rep_w = attrs.get("width").and_then(|s| s.parse().ok());
                        current_rep_h = attrs.get("height").and_then(|s| s.parse().ok());
                        current_rep_codecs = attrs.get("codecs").cloned();
                        rep_base = None;
                        rep_tmpl = None;
                        rep_seg_list_init = None;
                        rep_seg_list_urls.clear();
                        if adapt_mime.is_empty() {
                            if let Some(m) = attrs.get("mimeType") {
                                adapt_mime = m.clone();
                            }
                        }
                        if is_empty {
                            finalize_dash_rep(
                                base_url,
                                &period_base,
                                &rep_base,
                                &adapt_content_type,
                                &adapt_mime,
                                &adapt_tmpl,
                                &rep_tmpl,
                                &rep_seg_list_init,
                                &rep_seg_list_urls,
                                &current_rep_id,
                                current_rep_bw,
                                current_rep_w,
                                current_rep_h,
                                &current_rep_codecs,
                                mpd_duration_secs,
                                &mut video_reps,
                                &mut audio_reps,
                            );
                            in_rep = false;
                        }
                    }
                    "SegmentTemplate" => {
                        let tmpl = SegTemplate {
                            initialization: attrs.get("initialization").cloned(),
                            media: attrs.get("media").cloned(),
                            start_number: attrs
                                .get("startNumber")
                                .and_then(|s| s.parse().ok())
                                .unwrap_or(1),
                            duration: attrs.get("duration").and_then(|s| s.parse().ok()),
                            timeline: Vec::new(),
                        };
                        if in_rep {
                            rep_tmpl = Some(tmpl);
                        } else if in_adapt {
                            adapt_tmpl = Some(tmpl);
                        }
                    }
                    "SegmentTimeline" if !is_empty => {
                        in_seg_timeline = true;
                    }
                    "S" if in_seg_timeline => {
                        let t = attrs.get("t").and_then(|s| s.parse::<u64>().ok());
                        let d = attrs.get("d").and_then(|s| s.parse::<u64>().ok()).unwrap_or(0);
                        let r = attrs.get("r").and_then(|s| s.parse::<i64>().ok()).unwrap_or(0);
                        let target = if in_rep {
                            rep_tmpl.as_mut()
                        } else {
                            adapt_tmpl.as_mut()
                        };
                        if let Some(tmpl) = target {
                            tmpl.timeline.push((t, d, r));
                        }
                    }
                    "Initialization" if in_rep => {
                        if let Some(src) = attrs.get("sourceURL") {
                            rep_seg_list_init = Some(src.clone());
                        }
                    }
                    "SegmentURL" if in_rep => {
                        if let Some(media) = attrs.get("media") {
                            rep_seg_list_urls.push(media.clone());
                        }
                    }
                    _ => {}
                }
            }
            Ok(Event::Text(e)) if in_base_url => {
                let raw: &str = e.as_ref();
                let txt = quick_xml::escape::unescape(raw)
                    .map(|s| s.trim().to_string())
                    .unwrap_or_else(|_| raw.trim().to_string());
                if in_rep {
                    rep_base = Some(txt);
                } else if !in_adapt {
                    period_base = Some(txt);
                }
            }
            Ok(Event::End(ref e)) => {
                let tag = e.name().as_ref().to_string();
                match tag.as_str() {
                    "BaseURL" => in_base_url = false,
                    "SegmentTimeline" => in_seg_timeline = false,
                    "Representation" => {
                        in_rep = false;
                        finalize_dash_rep(
                            base_url,
                            &period_base,
                            &rep_base,
                            &adapt_content_type,
                            &adapt_mime,
                            &adapt_tmpl,
                            &rep_tmpl,
                            &rep_seg_list_init,
                            &rep_seg_list_urls,
                            &current_rep_id,
                            current_rep_bw,
                            current_rep_w,
                            current_rep_h,
                            &current_rep_codecs,
                            mpd_duration_secs,
                            &mut video_reps,
                            &mut audio_reps,
                        );
                    }
                    "AdaptationSet" => {
                        in_adapt = false;
                    }
                    _ => {}
                }
            }
            Ok(Event::Eof) => break,
            Err(e) => bail!("XML parse error in MPD: {}", e),
            _ => {}
        }
        buf.clear();
    }

    Ok(ParsedDash {
        is_dynamic,
        video_reps,
        audio_reps,
    })
}

#[allow(clippy::too_many_arguments)]
fn finalize_dash_rep(
    base_url: &Url,
    period_base: &Option<String>,
    rep_base: &Option<String>,
    adapt_content_type: &str,
    adapt_mime: &str,
    adapt_tmpl: &Option<SegTemplate>,
    rep_tmpl: &Option<SegTemplate>,
    rep_seg_list_init: &Option<String>,
    rep_seg_list_urls: &[String],
    current_rep_id: &str,
    current_rep_bw: Option<u64>,
    current_rep_w: Option<u32>,
    current_rep_h: Option<u32>,
    current_rep_codecs: &Option<String>,
    mpd_duration_secs: f64,
    video_reps: &mut Vec<DashRep>,
    audio_reps: &mut Vec<DashRep>,
) {
    let effective_base = if let Some(pb) = period_base {
        base_url.join(pb).unwrap_or_else(|_| base_url.clone())
    } else {
        base_url.clone()
    };
    let effective_base = if let Some(rb) = rep_base {
        effective_base.join(rb).unwrap_or(effective_base)
    } else {
        effective_base
    };

    let bw = current_rep_bw.unwrap_or(0);
    let mut init_url = None;
    let mut seg_urls = Vec::new();

    if !rep_seg_list_urls.is_empty() {
        if let Some(init) = rep_seg_list_init {
            init_url = resolve_url(&effective_base, init).ok();
        }
        for u in rep_seg_list_urls {
            if let Ok(full) = resolve_url(&effective_base, u) {
                seg_urls.push(full);
            }
        }
    } else if let Some(tmpl) = rep_tmpl.as_ref().or(adapt_tmpl.as_ref()) {
        if let Some(init) = &tmpl.initialization {
            let expanded = expand_dash_template(init, current_rep_id, 0, 0, bw);
            init_url = resolve_url(&effective_base, &expanded).ok();
        }
        if let Some(media) = &tmpl.media {
            if !tmpl.timeline.is_empty() {
                let mut cur_t = 0u64;
                let mut num = tmpl.start_number;
                for &(t_opt, d, r) in &tmpl.timeline {
                    if let Some(t) = t_opt {
                        cur_t = t;
                    }
                    let count = if r >= 0 { (r + 1) as usize } else { 1 };
                    for _ in 0..count {
                        let exp = expand_dash_template(media, current_rep_id, num, cur_t, bw);
                        if let Ok(full) = resolve_url(&effective_base, &exp) {
                            seg_urls.push(full);
                        }
                        num += 1;
                        cur_t += d;
                    }
                }
            } else if let Some(dur) = tmpl.duration {
                let approx_segs = ((mpd_duration_secs * 1000.0) / (dur as f64).max(1.0))
                    .ceil()
                    .max(1.0) as usize;
                for i in 0..approx_segs.min(10_000) {
                    let num = tmpl.start_number + i as u64;
                    let exp = expand_dash_template(media, current_rep_id, num, i as u64 * dur, bw);
                    if let Ok(full) = resolve_url(&effective_base, &exp) {
                        seg_urls.push(full);
                    }
                }
            }
        }
    } else if let Some(rb) = rep_base {
        if let Ok(full) = resolve_url(&effective_base, rb) {
            seg_urls.push(full);
        }
    }

    let rep = DashRep {
        id: current_rep_id.to_string(),
        bandwidth: current_rep_bw,
        width: current_rep_w,
        height: current_rep_h,
        codecs: current_rep_codecs.clone(),
        init_url,
        segment_urls: seg_urls,
    };
    if adapt_content_type == "audio" || adapt_mime.starts_with("audio/") {
        audio_reps.push(rep);
    } else {
        video_reps.push(rep);
    }
}

fn parse_iso8601_duration(s: &str) -> Option<f64> {
    let rest = s.strip_prefix("PT")?;
    let mut total = 0.0f64;
    let mut num = String::new();
    for ch in rest.chars() {
        if ch.is_ascii_digit() || ch == '.' {
            num.push(ch);
        } else {
            let val: f64 = num.parse().ok()?;
            num.clear();
            match ch {
                'H' => total += val * 3600.0,
                'M' => total += val * 60.0,
                'S' => total += val,
                _ => {}
            }
        }
    }
    Some(total)
}

#[allow(clippy::too_many_arguments)]
pub async fn run_stream_download(
    _id: DownloadId,
    kind: DownloadKind,
    url: String,
    headers: HashMap<String, String>,
    save_dir: PathBuf,
    filename_override: Option<String>,
    selected_variant: Option<String>,
    max_connections: u8,
    global_limiter: Arc<TokenBucket>,
    control: Arc<ActiveControl>,
    snapshot: Arc<RwLock<DownloadSnapshot>>,
) -> Result<PathBuf> {
    {
        let mut snap = snapshot.write();
        snap.status = DownloadStatus::Probing;
        snap.kind = kind;
    }

    let concurrency = max_connections.clamp(1, 16);
    let client = build_pool_client(false, concurrency as usize)?;
    let filename = filename_override
        .filter(|s| !s.trim().is_empty())
        .map(|s| sanitize_filename(&s))
        .unwrap_or_else(|| suggest_video_filename(&url, "video_stream.mp4"));

    std::fs::create_dir_all(&save_dir)?;
    let seg_dir = save_dir.join(format!(".{filename}.dart.segs"));
    std::fs::create_dir_all(&seg_dir)?;

    {
        let mut snap = snapshot.write();
        snap.filename = filename.clone();
        snap.save_path = save_dir.join(&filename);
        snap.resumable = true;
        snap.status = DownloadStatus::Downloading;
    }

    let final_path = match kind {
        DownloadKind::Hls => {
            download_hls(
                &client,
                &url,
                &headers,
                &save_dir,
                &seg_dir,
                &filename,
                selected_variant,
                concurrency,
                global_limiter,
                control,
                snapshot,
            )
            .await?
        }
        DownloadKind::Dash => {
            download_dash(
                &client,
                &url,
                &headers,
                &save_dir,
                &seg_dir,
                &filename,
                selected_variant,
                concurrency,
                global_limiter,
                control,
                snapshot,
            )
            .await?
        }
        DownloadKind::Http | DownloadKind::Torrent | DownloadKind::Ytdl => bail!("Expected HLS/DASH kind"),
    };

    let _ = std::fs::remove_dir_all(&seg_dir);
    Ok(final_path)
}

#[allow(clippy::too_many_arguments)]
async fn download_hls(
    client: &Client,
    url: &str,
    headers: &HashMap<String, String>,
    save_dir: &Path,
    seg_dir: &Path,
    filename: &str,
    selected_variant: Option<String>,
    concurrency: u8,
    global_limiter: Arc<TokenBucket>,
    control: Arc<ActiveControl>,
    snapshot: Arc<RwLock<DownloadSnapshot>>,
) -> Result<PathBuf> {
    // Fetch initial playlist once; only perform a second fetch if it is a master playlist.
    let (initial_text, initial_server_info) =
        fetch_text_with_server_info(client, url, headers).await?;
    if initial_server_info.is_some() {
        snapshot.write().server_info = initial_server_info;
    }

    let initial_base = Url::parse(url)?;
    let variants = parse_hls_master_variants(&initial_text, &initial_base);

    let (target_url, playlist_text) = if !variants.is_empty() {
        let chosen = if let Some(sel) = selected_variant {
            variants
                .iter()
                .find(|v| v.id == sel || v.url == sel)
                .map(|v| v.url.clone())
                .unwrap_or_else(|| variants[0].url.clone())
        } else {
            variants[0].url.clone()
        };
        let (media_text, media_server_info) =
            fetch_text_with_server_info(client, &chosen, headers).await?;
        if media_server_info.is_some() {
            snapshot.write().server_info = media_server_info;
        }
        (chosen, media_text)
    } else {
        (url.to_string(), initial_text)
    };

    let base_url = Url::parse(&target_url)?;
    let (init_map_url, segments) = parse_hls_media_playlist(&playlist_text, &base_url)?;
    if segments.is_empty() {
        bail!("No segments found in HLS playlist");
    }

    if let Some(init_url) = init_map_url {
        let bytes = client
            .get(&init_url)
            .headers(build_header_map(headers))
            .send()
            .await?
            .bytes()
            .await?;
        tokio::fs::write(seg_dir.join("init.mp4"), &bytes).await?;
    }

    download_segment_batch(
        client,
        &segments,
        headers,
        seg_dir,
        "seg",
        concurrency,
        global_limiter,
        Arc::clone(&control),
        Arc::clone(&snapshot),
    )
    .await?;

    if control.is_stopping() {
        handle_stream_stop(seg_dir, &control, &snapshot)?;
    }

    {
        snapshot.write().status = DownloadStatus::Muxing;
    }

    let final_path = mux_hls_segments(seg_dir, save_dir, filename, segments.len()).await?;
    mark_stream_complete(&snapshot, &final_path);
    Ok(final_path)
}

#[allow(clippy::too_many_arguments)]
async fn download_dash(
    client: &Client,
    url: &str,
    headers: &HashMap<String, String>,
    save_dir: &Path,
    seg_dir: &Path,
    filename: &str,
    selected_variant: Option<String>,
    concurrency: u8,
    global_limiter: Arc<TokenBucket>,
    control: Arc<ActiveControl>,
    snapshot: Arc<RwLock<DownloadSnapshot>>,
) -> Result<PathBuf> {
    let (xml, server_info) = fetch_text_with_server_info(client, url, headers).await?;
    if server_info.is_some() {
        snapshot.write().server_info = server_info;
    }
    let base_url = Url::parse(url)?;
    let parsed = parse_dash_mpd(&xml, &base_url)?;

    let video_rep = if let Some(sel) = selected_variant {
        parsed
            .video_reps
            .iter()
            .find(|r| r.id == sel)
            .or_else(|| parsed.video_reps.first())
            .cloned()
    } else {
        parsed
            .video_reps
            .iter()
            .max_by_key(|r| r.bandwidth.unwrap_or(0))
            .cloned()
    };

    let audio_rep = parsed
        .audio_reps
        .iter()
        .max_by_key(|r| r.bandwidth.unwrap_or(0))
        .cloned();

    let Some(v_rep) = video_rep else {
        bail!("No video representations found in DASH MPD");
    };

    let v_dir = seg_dir.join("video");
    let a_dir = seg_dir.join("audio");
    std::fs::create_dir_all(&v_dir)?;

    if let Some(init) = &v_rep.init_url {
        let b = client
            .get(init)
            .headers(build_header_map(headers))
            .send()
            .await?
            .bytes()
            .await?;
        tokio::fs::write(v_dir.join("init.bin"), &b).await?;
    }

    let v_segs: Vec<SegmentItem> = v_rep
        .segment_urls
        .iter()
        .enumerate()
        .map(|(i, u)| SegmentItem {
            index: i,
            url: u.clone(),
            key_uri: None,
            iv: None,
            media_seq: i as u64,
        })
        .collect();

    download_segment_batch(
        client,
        &v_segs,
        headers,
        &v_dir,
        "seg",
        concurrency,
        Arc::clone(&global_limiter),
        Arc::clone(&control),
        Arc::clone(&snapshot),
    )
    .await?;

    if control.is_stopping() {
        handle_stream_stop(seg_dir, &control, &snapshot)?;
    }

    let mut has_audio = false;
    if let Some(a_rep) = audio_rep {
        if !a_rep.segment_urls.is_empty() {
            has_audio = true;
            std::fs::create_dir_all(&a_dir)?;
            if let Some(init) = &a_rep.init_url {
                let b = client
                    .get(init)
                    .headers(build_header_map(headers))
                    .send()
                    .await?
                    .bytes()
                    .await?;
                tokio::fs::write(a_dir.join("init.bin"), &b).await?;
            }
            let a_segs: Vec<SegmentItem> = a_rep
                .segment_urls
                .iter()
                .enumerate()
                .map(|(i, u)| SegmentItem {
                    index: i,
                    url: u.clone(),
                    key_uri: None,
                    iv: None,
                    media_seq: i as u64,
                })
                .collect();
            download_segment_batch(
                client,
                &a_segs,
                headers,
                &a_dir,
                "seg",
                concurrency,
                global_limiter,
                Arc::clone(&control),
                Arc::clone(&snapshot),
            )
            .await?;
            if control.is_stopping() {
                handle_stream_stop(seg_dir, &control, &snapshot)?;
            }
        }
    }

    {
        snapshot.write().status = DownloadStatus::Muxing;
    }

    // Merge fMP4 init + segments into single track files for ffmpeg off the async runtime
    let v_track = seg_dir.join("video_track.mp4");
    concat_dir_track(v_dir, v_track.clone()).await?;
    let final_path = if has_audio {
        let a_track = seg_dir.join("audio_track.m4a");
        concat_dir_track(a_dir, a_track.clone()).await?;
        mux_dash_tracks(&v_track, Some(&a_track), save_dir, filename).await?
    } else {
        mux_dash_tracks(&v_track, None, save_dir, filename).await?
    };

    mark_stream_complete(&snapshot, &final_path);
    Ok(final_path)
}

async fn concat_dir_track(dir: PathBuf, out: PathBuf) -> Result<()> {
    tokio::task::spawn_blocking(move || -> Result<()> {
        let dst_file = std::fs::File::create(&out)?;
        let mut dst = BufWriter::with_capacity(256 * 1024, dst_file);
        let init = dir.join("init.bin");
        if init.exists() {
            let mut src = std::fs::File::open(init)?;
            std::io::copy(&mut src, &mut dst)?;
        }
        let mut idx = 0usize;
        loop {
            let seg = dir.join(format!("seg_{idx:06}.bin"));
            if !seg.exists() {
                break;
            }
            let mut src = std::fs::File::open(seg)?;
            std::io::copy(&mut src, &mut dst)?;
            idx += 1;
        }
        dst.flush()?;
        Ok(())
    })
    .await?
}

fn save_stream_checkpoint(cp_path: &Path, done_indices: &[usize]) -> Result<()> {
    let cp = StreamCheckpoint {
        done_indices: done_indices.to_vec(),
    };
    let tmp = cp_path.with_extension("json.tmp");
    std::fs::write(&tmp, serde_json::to_vec(&cp)?)?;
    atomic_replace(&tmp, cp_path)?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn download_segment_batch(
    client: &Client,
    segments: &[SegmentItem],
    headers: &HashMap<String, String>,
    seg_dir: &Path,
    prefix: &str,
    concurrency: u8,
    global_limiter: Arc<TokenBucket>,
    control: Arc<ActiveControl>,
    snapshot: Arc<RwLock<DownloadSnapshot>>,
) -> Result<()> {
    let total = segments.len();
    let cp_path = seg_dir.join("stream.meta.json");
    let cp: StreamCheckpoint = if cp_path.exists() {
        std::fs::read(&cp_path)
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default()
    } else {
        StreamCheckpoint::default()
    };

    let base_headers = Arc::new(build_header_map(headers));

    // Pre-fetch unique AES-128 keys concurrently
    let mut unique_keys = Vec::new();
    let mut seen_keys = HashSet::new();
    for seg in segments {
        if let Some(k_url) = &seg.key_uri {
            if seen_keys.insert(k_url.clone()) {
                unique_keys.push(k_url.clone());
            }
        }
    }

    let mut key_cache: HashMap<String, [u8; 16]> = HashMap::with_capacity(unique_keys.len());
    if !unique_keys.is_empty() {
        let mut key_tasks = Vec::with_capacity(unique_keys.len());
        for k_url in unique_keys {
            let c = client.clone();
            let h = (*base_headers).clone();
            key_tasks.push(tokio::spawn(async move {
                let resp = c.get(&k_url).headers(h).send().await?;
                if !resp.status().is_success() {
                    bail!("HTTP {} fetching AES-128 key {}", resp.status(), k_url);
                }
                let bytes = resp.bytes().await?;
                if bytes.len() == 16 {
                    let mut arr = [0u8; 16];
                    arr.copy_from_slice(&bytes);
                    Ok::<(String, [u8; 16]), anyhow::Error>((k_url, arr))
                } else {
                    bail!("Unexpected AES-128 key length {} from {}", bytes.len(), k_url);
                }
            }));
        }
        for task in key_tasks {
            let (k_url, arr) = task.await??;
            key_cache.insert(k_url, arr);
        }
    }

    // Build O(1) lookup set of already completed segments and filter pending work
    let done_lookup: HashSet<usize> = cp.done_indices.iter().copied().collect();
    let mut initial_done: Vec<usize> = Vec::with_capacity(done_lookup.len());
    let mut pending: Vec<SegmentItem> = Vec::with_capacity(total);
    for seg in segments {
        let out_file = seg_dir.join(format!("{prefix}_{:06}.bin", seg.index));
        if done_lookup.contains(&seg.index) && out_file.exists() {
            initial_done.push(seg.index);
        } else {
            pending.push(seg.clone());
        }
    }

    let key_cache = Arc::new(key_cache);
    let pending = Arc::new(pending);
    let next_idx = Arc::new(AtomicUsize::new(0));
    let done_count = Arc::new(AtomicUsize::new(initial_done.len()));
    let bytes_count = Arc::new(AtomicU64::new(0));
    let done_set: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(initial_done));
    let fatal_err: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));

    let worker_count = (concurrency as usize).min(pending.len());
    {
        let mut snap = snapshot.write();
        snap.segments_total = Some(total);
        snap.segments_done = Some(done_count.load(Ordering::Relaxed));
        snap.target_connections = concurrency;
        snap.active_connections = worker_count as u8;
    }

    if pending.is_empty() {
        return Ok(());
    }

    // Spawn a fixed pool of keep-alive workers pulling from `pending` so telemetry runs immediately.
    let mut handles = Vec::with_capacity(worker_count);
    let seg_dir_arc = Arc::new(seg_dir.to_path_buf());
    let prefix_arc = Arc::new(prefix.to_string());

    for _ in 0..worker_count {
        let client = client.clone();
        let hdrs = Arc::clone(&base_headers);
        let keys = Arc::clone(&key_cache);
        let segs = Arc::clone(&pending);
        let cursor = Arc::clone(&next_idx);
        let dir = Arc::clone(&seg_dir_arc);
        let pfx = Arc::clone(&prefix_arc);
        let global_lim = Arc::clone(&global_limiter);
        let ctrl = Arc::clone(&control);
        let done_cnt = Arc::clone(&done_count);
        let bytes_cnt = Arc::clone(&bytes_count);
        let done_list = Arc::clone(&done_set);
        let fatal = Arc::clone(&fatal_err);

        handles.push(tokio::spawn(async move {
            loop {
                if ctrl.is_stopping() || fatal.lock().is_some() {
                    break;
                }
                let i = cursor.fetch_add(1, Ordering::Relaxed);
                let Some(seg) = segs.get(i) else {
                    break;
                };
                let out_file = dir.join(format!("{}_{:06}.bin", pfx.as_str(), seg.index));
                let mut last_err = None;
                let mut succeeded = false;

                for attempt in 0..4u64 {
                    if ctrl.is_stopping() || fatal.lock().is_some() {
                        return;
                    }
                    match client.get(&seg.url).headers((*hdrs).clone()).send().await {
                        Ok(resp) if resp.status().is_success() => match resp.bytes().await {
                            Ok(raw) => {
                                let len = raw.len();
                                if global_lim.is_limited()
                                    || ctrl.per_download_limiter.is_limited()
                                {
                                    tokio::select! {
                                        biased;
                                        _ = ctrl.notify.notified() => return,
                                        _ = acquire_both(&global_lim, &ctrl.per_download_limiter, len) => {}
                                    }
                                }
                                let write_res = if let Some(k_url) = &seg.key_uri {
                                    let Some(key) = keys.get(k_url) else {
                                        last_err = Some("Missing AES-128 key".to_string());
                                        break;
                                    };
                                    let iv = seg.iv.unwrap_or_else(|| {
                                        let mut iv_bytes = [0u8; 16];
                                        iv_bytes[8..16]
                                            .copy_from_slice(&seg.media_seq.to_be_bytes());
                                        iv_bytes
                                    });
                                    let mut data = raw.to_vec();
                                    let plain_res: Result<usize> = {
                                        let dec = Aes128CbcDec::new(key.into(), &iv.into());
                                        dec.decrypt_padded::<Pkcs7>(&mut data)
                                            .map(|decrypted| decrypted.len())
                                            .map_err(|e| anyhow!("AES-128 decrypt error: {e:?}"))
                                    };
                                    match plain_res {
                                        Ok(plain_len) => {
                                            data.truncate(plain_len);
                                            tokio::fs::write(&out_file, &data)
                                                .await
                                                .map(|()| plain_len as u64)
                                                .map_err(anyhow::Error::from)
                                        }
                                        Err(e) => Err(e),
                                    }
                                } else {
                                    // Zero-copy write directly from Bytes when unencrypted
                                    tokio::fs::write(&out_file, &raw)
                                        .await
                                        .map(|()| len as u64)
                                        .map_err(anyhow::Error::from)
                                };

                                match write_res {
                                    Ok(written_len) => {
                                        bytes_cnt.fetch_add(written_len, Ordering::Relaxed);
                                        done_cnt.fetch_add(1, Ordering::Relaxed);
                                        done_list.lock().push(seg.index);
                                        succeeded = true;
                                        break;
                                    }
                                    Err(e) => {
                                        last_err = Some(e.to_string());
                                    }
                                }
                            }
                            Err(e) => {
                                last_err = Some(e.to_string());
                            }
                        },
                        Ok(resp) => {
                            last_err =
                                Some(format!("HTTP {} for segment {}", resp.status(), seg.index));
                        }
                        Err(e) => {
                            last_err = Some(e.to_string());
                        }
                    }

                    tokio::select! {
                        biased;
                        _ = ctrl.notify.notified() => return,
                        _ = tokio::time::sleep(Duration::from_millis(250 * (attempt + 1))) => {}
                    }
                }

                if !succeeded {
                    let mut guard = fatal.lock();
                    if guard.is_none() {
                        *guard = Some(
                            last_err.unwrap_or_else(|| format!("Segment {} failed", seg.index)),
                        );
                    }
                    break;
                }
            }
        }));
    }

    // Live telemetry + periodic checkpoint ticker while segments download
    let mut last_bytes = 0u64;
    let mut last_tick = Instant::now();
    let mut last_cp_save = Instant::now();
    let mut last_cp_done = done_count.load(Ordering::Relaxed);
    let mut cp_task: Option<tokio::task::JoinHandle<()>> = None;
    let mut history: VecDeque<u64> = VecDeque::with_capacity(120);
    let mut ewma = 0.0f64;
    let mut telemetry = crate::types::SmartTelemetry::new();

    loop {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let now = Instant::now();
        let dt = now.duration_since(last_tick).as_secs_f64().max(0.001);
        last_tick = now;

        let b = bytes_count.load(Ordering::Relaxed);
        let delta = b.saturating_sub(last_bytes);
        last_bytes = b;
        let raw = delta as f64 / dt;
        ewma = if ewma == 0.0 {
            raw
        } else {
            ewma * 0.78 + raw * 0.22
        };
        let inst = ewma as u64;
        if history.len() >= 120 {
            history.pop_front();
        }
        history.push_back(inst);

        let d = done_count.load(Ordering::Relaxed);
        let est_remaining = if d > 0 && total >= d {
            Some(((b as f64 / d as f64) * (total - d) as f64) as u64)
        } else {
            None
        };
        let t_sample = telemetry.update(dt, inst, est_remaining, delta);
        let active_now = handles.iter().filter(|h| !h.is_finished()).count() as u8;
        {
            let mut snap = snapshot.write();
            snap.downloaded_bytes = b;
            snap.instant_speed_bps = inst;
            snap.avg_speed_bps = t_sample.avg_bps;
            snap.disk_io_bps = t_sample.disk_io_bps;
            snap.eta_secs = t_sample.eta_secs;
            snap.active_connections = active_now;
            snap.segments_done = Some(d);
            snap.speed_history.clear();
            snap.speed_history.extend(history.iter().copied());
        }

        if now.duration_since(last_cp_save) >= Duration::from_secs(2)
            && d != last_cp_done
            && cp_task.as_ref().map_or(true, |h| h.is_finished())
        {
            last_cp_save = now;
            last_cp_done = d;
            let done_snapshot = done_set.lock().clone();
            let path_clone = cp_path.clone();
            cp_task = Some(tokio::task::spawn_blocking(move || {
                let _ = save_stream_checkpoint(&path_clone, &done_snapshot);
            }));
        }

        if d >= total
            || control.is_stopping()
            || fatal_err.lock().is_some()
            || active_now == 0
        {
            break;
        }
    }

    for h in handles {
        let _ = h.await;
    }
    if let Some(t) = cp_task.take() {
        let _ = t.await;
    }

    let final_done = done_set.lock().clone();
    let path_clone = cp_path.clone();
    let _ = tokio::task::spawn_blocking(move || save_stream_checkpoint(&path_clone, &final_done))
        .await;

    if let Some(err) = fatal_err.lock().clone() {
        bail!(err);
    }

    Ok(())
}

fn handle_stream_stop(
    seg_dir: &Path,
    control: &ActiveControl,
    snapshot: &RwLock<DownloadSnapshot>,
) -> Result<()> {
    match control.current_signal() {
        crate::scheduler::ControlSignal::Pause => {
            let mut snap = snapshot.write();
            snap.status = DownloadStatus::Paused;
            snap.instant_speed_bps = 0;
            snap.active_connections = 0;
            bail!("__PAUSED__");
        }
        crate::scheduler::ControlSignal::Cancel => {
            let _ = std::fs::remove_dir_all(seg_dir);
            let mut snap = snapshot.write();
            snap.status = DownloadStatus::Cancelled;
            snap.instant_speed_bps = 0;
            snap.active_connections = 0;
            bail!("__CANCELLED__");
        }
        crate::scheduler::ControlSignal::Run => Ok(()),
    }
}

pub fn find_ffmpeg() -> Option<PathBuf> {
    if let Ok(path_var) = std::env::var("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let exe = dir.join(if cfg!(windows) { "ffmpeg.exe" } else { "ffmpeg" });
            if exe.exists() {
                return Some(exe);
            }
        }
    }
    #[cfg(windows)]
    if let Some(local) = dirs::data_local_dir() {
        let candidate = local.join("ffmpeg").join("bin").join("ffmpeg.exe");
        if candidate.exists() {
            return Some(candidate);
        }
    }
    None
}

async fn run_ffmpeg(ffmpeg: &Path, args: &[String]) -> Result<()> {
    let mut cmd = tokio::process::Command::new(ffmpeg);
    cmd.args(args);
    #[cfg(windows)]
    {
        cmd.creation_flags(0x08000000); // CREATE_NO_WINDOW
    }
    let out = cmd.output().await?;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        bail!("ffmpeg failed: {}", stderr);
    }
    Ok(())
}

async fn mux_hls_segments(
    seg_dir: &Path,
    save_dir: &Path,
    filename: &str,
    seg_count: usize,
) -> Result<PathBuf> {
    let init_mp4 = seg_dir.join("init.mp4");
    let final_path = resolve_unique_path(save_dir, filename);

    if init_mp4.exists() {
        // fMP4 HLS: concatenate init + segments off the async runtime using buffered streaming I/O
        let raw_mp4 = seg_dir.join("raw_fmp4.mp4");
        let seg_dir_owned = seg_dir.to_path_buf();
        let init_owned = init_mp4.clone();
        let raw_owned = raw_mp4.clone();
        tokio::task::spawn_blocking(move || -> Result<()> {
            let dst_file = std::fs::File::create(&raw_owned)?;
            let mut dst = BufWriter::with_capacity(256 * 1024, dst_file);
            let mut init_src = std::fs::File::open(&init_owned)?;
            std::io::copy(&mut init_src, &mut dst)?;
            for i in 0..seg_count {
                let p = seg_dir_owned.join(format!("seg_{i:06}.bin"));
                if p.exists() {
                    let mut src = std::fs::File::open(p)?;
                    std::io::copy(&mut src, &mut dst)?;
                }
            }
            dst.flush()?;
            Ok(())
        })
        .await??;
        if let Some(ffmpeg) = find_ffmpeg() {
            let args = vec![
                "-y".to_string(),
                "-i".to_string(),
                raw_mp4.to_string_lossy().into_owned(),
                "-c".to_string(),
                "copy".to_string(),
                "-movflags".to_string(),
                "+faststart".to_string(),
                final_path.to_string_lossy().into_owned(),
            ];
            if run_ffmpeg(&ffmpeg, &args).await.is_ok() {
                return Ok(final_path);
            }
        }
        std::fs::rename(&raw_mp4, &final_path)?;
        return Ok(final_path);
    }

    // MPEG-TS segments
    if let Some(ffmpeg) = find_ffmpeg() {
        let list_path = seg_dir.join("concat.txt");
        let mut list_content = String::new();
        for i in 0..seg_count {
            let p = seg_dir.join(format!("seg_{i:06}.bin"));
            if p.exists() {
                let escaped = p.to_string_lossy().replace('\'', "'\\''");
                list_content.push_str(&format!("file '{}'\n", escaped));
            }
        }
        tokio::fs::write(&list_path, list_content).await?;
        let args = vec![
            "-y".to_string(),
            "-f".to_string(),
            "concat".to_string(),
            "-safe".to_string(),
            "0".to_string(),
            "-i".to_string(),
            list_path.to_string_lossy().into_owned(),
            "-c".to_string(),
            "copy".to_string(),
            "-bsf:a".to_string(),
            "aac_adtstoasc".to_string(),
            "-movflags".to_string(),
            "+faststart".to_string(),
            final_path.to_string_lossy().into_owned(),
        ];
        match run_ffmpeg(&ffmpeg, &args).await {
            Ok(()) => return Ok(final_path),
            Err(e) => warn!("ffmpeg concat with aac_adtstoasc failed ({e}), retrying plain copy"),
        }
        let fallback_args = vec![
            "-y".to_string(),
            "-f".to_string(),
            "concat".to_string(),
            "-safe".to_string(),
            "0".to_string(),
            "-i".to_string(),
            list_path.to_string_lossy().into_owned(),
            "-c".to_string(),
            "copy".to_string(),
            final_path.to_string_lossy().into_owned(),
        ];
        if run_ffmpeg(&ffmpeg, &fallback_args).await.is_ok() {
            return Ok(final_path);
        }
    }

    // Pure-Rust fallback if ffmpeg isn't available: concatenate TS segments directly
    let ts_name = if filename.ends_with(".mp4") {
        filename.trim_end_matches(".mp4").to_string() + ".ts"
    } else {
        filename.to_string()
    };
    let ts_path = resolve_unique_path(save_dir, &ts_name);
    let seg_dir_owned = seg_dir.to_path_buf();
    let ts_owned = ts_path.clone();
    tokio::task::spawn_blocking(move || -> Result<()> {
        let dst_file = std::fs::File::create(&ts_owned)?;
        let mut dst = BufWriter::with_capacity(256 * 1024, dst_file);
        for i in 0..seg_count {
            let p = seg_dir_owned.join(format!("seg_{i:06}.bin"));
            if p.exists() {
                let mut src = std::fs::File::open(p)?;
                std::io::copy(&mut src, &mut dst)?;
            }
        }
        dst.flush()?;
        Ok(())
    })
    .await??;
    info!("Muxed TS fallback without ffmpeg at {}", ts_path.display());
    Ok(ts_path)
}

async fn mux_dash_tracks(
    video_track: &Path,
    audio_track: Option<&Path>,
    save_dir: &Path,
    filename: &str,
) -> Result<PathBuf> {
    let final_path = resolve_unique_path(save_dir, filename);
    if let Some(ffmpeg) = find_ffmpeg() {
        let mut args = vec![
            "-y".to_string(),
            "-i".to_string(),
            video_track.to_string_lossy().into_owned(),
        ];
        if let Some(a) = audio_track {
            args.push("-i".to_string());
            args.push(a.to_string_lossy().into_owned());
        }
        args.extend([
            "-c".to_string(),
            "copy".to_string(),
            "-movflags".to_string(),
            "+faststart".to_string(),
            final_path.to_string_lossy().into_owned(),
        ]);
        run_ffmpeg(&ffmpeg, &args).await?;
        return Ok(final_path);
    }

    // Fallback: move video track if ffmpeg isn't installed
    std::fs::rename(video_track, &final_path)?;
    Ok(final_path)
}

fn mark_stream_complete(snapshot: &RwLock<DownloadSnapshot>, final_path: &Path) {
    let file_size = std::fs::metadata(final_path).map(|m| m.len()).unwrap_or(0);
    let mut snap = snapshot.write();
    snap.status = DownloadStatus::Completed;
    snap.save_path = final_path.to_path_buf();
    snap.total_bytes = Some(file_size);
    snap.downloaded_bytes = file_size;
    snap.instant_speed_bps = 0;
    snap.disk_io_bps = 0;
    snap.eta_secs = Some(0);
    snap.active_connections = 0;
    snap.completed_ranges = vec![(0, file_size)];
    snap.completed_at = Some(Utc::now());
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_dash_mpd_representations_and_timeline() {
        let xml = r#"<?xml version="1.0" encoding="utf-8"?>
<MPD type="static" mediaPresentationDuration="PT4S">
  <Period>
    <AdaptationSet contentType="video" mimeType="video/mp4">
      <SegmentTemplate initialization="v-$RepresentationID$-init.m4s" media="v-$RepresentationID$-$Number$.m4s" startNumber="1">
        <SegmentTimeline>
          <S t="0" d="2000" r="1"/>
        </SegmentTimeline>
      </SegmentTemplate>
      <Representation id="1080p" bandwidth="5000000" width="1920" height="1080" codecs="avc1.640028"/>
    </AdaptationSet>
    <AdaptationSet contentType="audio" mimeType="audio/mp4">
      <Representation id="aac" bandwidth="128000" codecs="mp4a.40.2">
        <SegmentTemplate initialization="a-init.m4s" media="a-$Number$.m4s" startNumber="1">
          <SegmentTimeline>
            <S d="2000" r="1"/>
          </SegmentTimeline>
        </SegmentTemplate>
      </Representation>
    </AdaptationSet>
  </Period>
</MPD>"#;
        let base = Url::parse("https://cdn.example.com/live/manifest.mpd").unwrap();
        let parsed = parse_dash_mpd(xml, &base).unwrap();
        assert!(!parsed.is_dynamic);
        assert_eq!(parsed.video_reps.len(), 1);
        assert_eq!(parsed.audio_reps.len(), 1);
        assert_eq!(parsed.video_reps[0].id, "1080p");
        assert_eq!(
            parsed.video_reps[0].init_url.as_deref(),
            Some("https://cdn.example.com/live/v-1080p-init.m4s")
        );
        assert_eq!(
            parsed.video_reps[0].segment_urls,
            vec![
                "https://cdn.example.com/live/v-1080p-1.m4s",
                "https://cdn.example.com/live/v-1080p-2.m4s",
            ]
        );
        assert_eq!(
            parsed.audio_reps[0].segment_urls,
            vec![
                "https://cdn.example.com/live/a-1.m4s",
                "https://cdn.example.com/live/a-2.m4s",
            ]
        );
    }
}
