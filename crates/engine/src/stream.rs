use crate::http::{build_header_map, build_worker_client, get_http_config, sanitize_filename};
use crate::limiter::{TokenBucket, acquire_both};
use crate::scheduler::ActiveControl;
use crate::server_info::collect_server_info;
use crate::storage::resolve_unique_path;
use crate::types::{
    DownloadId, DownloadKind, DownloadSnapshot, DownloadStatus, ServerInfo, StreamProbe,
    StreamVariant,
};
use aes::cipher::{BlockModeDecrypt, KeyIvInit, block_padding::Pkcs7};
use anyhow::{Result, anyhow, bail};
use chrono::Utc;
use parking_lot::RwLock;
use quick_xml::Reader;
use quick_xml::events::Event;
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Semaphore;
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
                        if let Ok(v_url) = resolve_url(&base_url, lines[j]) {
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
        DownloadKind::Http => bail!("Not a stream manifest"),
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
                let tag = String::from_utf8_lossy(e.name().as_ref()).to_string();
                let mut attrs = HashMap::new();
                for a in e.attributes().flatten() {
                    let k = String::from_utf8_lossy(a.key.as_ref()).to_string();
                    let v = String::from_utf8_lossy(&a.value).to_string();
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
                let raw = String::from_utf8_lossy(e.as_ref());
                let txt = quick_xml::escape::unescape(&raw)
                    .map(|s| s.trim().to_string())
                    .unwrap_or_else(|_| raw.trim().to_string());
                if in_rep {
                    rep_base = Some(txt);
                } else if !in_adapt {
                    period_base = Some(txt);
                }
            }
            Ok(Event::End(ref e)) => {
                let tag = String::from_utf8_lossy(e.name().as_ref()).to_string();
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

    let client = build_worker_client(false)?;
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
                max_connections.max(1).min(8),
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
                max_connections.max(1).min(8),
                global_limiter,
                control,
                snapshot,
            )
            .await?
        }
        DownloadKind::Http => bail!("Expected HLS/DASH kind"),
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
    let mut target_url = url.to_string();
    let probe = probe_stream(url, headers, Some(DownloadKind::Hls)).await?;
    if !probe.variants.is_empty() {
        target_url = if let Some(sel) = selected_variant {
            probe
                .variants
                .iter()
                .find(|v| v.id == sel || v.url == sel)
                .map(|v| v.url.clone())
                .unwrap_or_else(|| probe.variants[0].url.clone())
        } else {
            probe.variants[0].url.clone()
        };
    }

    let (playlist_text, server_info) =
        fetch_text_with_server_info(client, &target_url, headers).await?;
    if server_info.is_some() {
        snapshot.write().server_info = server_info;
    }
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

    // Merge fMP4 init + segments into single track files for ffmpeg
    let v_track = seg_dir.join("video_track.mp4");
    concat_dir_track(&v_dir, &v_track)?;
    let final_path = if has_audio {
        let a_track = seg_dir.join("audio_track.m4a");
        concat_dir_track(&a_dir, &a_track)?;
        mux_dash_tracks(&v_track, Some(&a_track), save_dir, filename).await?
    } else {
        mux_dash_tracks(&v_track, None, save_dir, filename).await?
    };

    mark_stream_complete(&snapshot, &final_path);
    Ok(final_path)
}

fn concat_dir_track(dir: &Path, out: &Path) -> Result<()> {
    use std::io::Write;
    let mut dst = std::fs::File::create(out)?;
    let init = dir.join("init.bin");
    if init.exists() {
        dst.write_all(&std::fs::read(init)?)?;
    }
    let mut idx = 0usize;
    loop {
        let seg = dir.join(format!("seg_{idx:06}.bin"));
        if !seg.exists() {
            break;
        }
        dst.write_all(&std::fs::read(seg)?)?;
        idx += 1;
    }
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
    let mut cp: StreamCheckpoint = if cp_path.exists() {
        std::fs::read(&cp_path)
            .ok()
            .and_then(|b| serde_json::from_slice(&b).ok())
            .unwrap_or_default()
    } else {
        StreamCheckpoint::default()
    };

    // Pre-fetch AES-128 keys
    let mut key_cache: HashMap<String, [u8; 16]> = HashMap::new();
    for seg in segments {
        if let Some(k_url) = &seg.key_uri {
            if !key_cache.contains_key(k_url) {
                let bytes = client
                    .get(k_url)
                    .headers(build_header_map(headers))
                    .send()
                    .await?
                    .bytes()
                    .await?;
                if bytes.len() == 16 {
                    let mut arr = [0u8; 16];
                    arr.copy_from_slice(&bytes);
                    key_cache.insert(k_url.clone(), arr);
                } else {
                    bail!("Unexpected AES-128 key length {} from {}", bytes.len(), k_url);
                }
            }
        }
    }

    let key_cache = Arc::new(key_cache);
    let sem = Arc::new(Semaphore::new(concurrency as usize));
    let done_count = Arc::new(AtomicUsize::new(cp.done_indices.len()));
    let bytes_count = Arc::new(AtomicU64::new(0));
    let done_set: Arc<parking_lot::Mutex<Vec<usize>>> =
        Arc::new(parking_lot::Mutex::new(cp.done_indices.clone()));

    {
        let mut snap = snapshot.write();
        snap.segments_total = Some(total);
        snap.segments_done = Some(cp.done_indices.len());
        snap.target_connections = concurrency;
        snap.active_connections = concurrency;
    }

    let mut handles = Vec::new();
    for seg in segments.iter().cloned() {
        let out_file = seg_dir.join(format!("{prefix}_{:06}.bin", seg.index));
        if cp.done_indices.contains(&seg.index) && out_file.exists() {
            continue;
        }
        let permit = sem.clone().acquire_owned().await?;
        if control.is_stopping() {
            drop(permit);
            break;
        }
        let client = client.clone();
        let hdrs = build_header_map(headers);
        let keys = Arc::clone(&key_cache);
        let global_lim = Arc::clone(&global_limiter);
        let ctrl = Arc::clone(&control);
        let done_cnt = Arc::clone(&done_count);
        let bytes_cnt = Arc::clone(&bytes_count);
        let done_list = Arc::clone(&done_set);

        handles.push(tokio::spawn(async move {
            let _permit = permit;
            let mut last_err = None;
            for attempt in 0..4 {
                if ctrl.is_stopping() {
                    return Ok(());
                }
                match client.get(&seg.url).headers(hdrs.clone()).send().await {
                    Ok(resp) if resp.status().is_success() => {
                        let raw = resp.bytes().await?;
                        let len = raw.len();
                        if global_lim.is_limited() || ctrl.per_download_limiter.is_limited() {
                            acquire_both(&global_lim, &ctrl.per_download_limiter, len).await;
                        }
                        let mut data = raw.to_vec();
                        if let Some(k_url) = &seg.key_uri {
                            let key = keys
                                .get(k_url)
                                .ok_or_else(|| anyhow!("Missing AES-128 key"))?;
                            let iv = seg.iv.unwrap_or_else(|| {
                                let mut iv_bytes = [0u8; 16];
                                iv_bytes[8..16].copy_from_slice(&seg.media_seq.to_be_bytes());
                                iv_bytes
                            });
                            let dec = Aes128CbcDec::new(key.into(), &iv.into());
                            let decrypted = dec
                                .decrypt_padded::<Pkcs7>(&mut data)
                                .map_err(|e| anyhow!("AES-128 decrypt error: {e:?}"))?;
                            let plain_len = decrypted.len();
                            data.truncate(plain_len);
                        }
                        tokio::fs::write(&out_file, &data).await?;
                        bytes_cnt.fetch_add(data.len() as u64, Ordering::Relaxed);
                        done_cnt.fetch_add(1, Ordering::Relaxed);
                        done_list.lock().push(seg.index);
                        return Ok::<(), anyhow::Error>(());
                    }
                    Ok(resp) => {
                        last_err = Some(anyhow!("HTTP {} for segment {}", resp.status(), seg.index));
                    }
                    Err(e) => {
                        last_err = Some(e.into());
                    }
                }
                tokio::time::sleep(Duration::from_millis(250 * (attempt + 1))).await;
            }
            Err(last_err.unwrap_or_else(|| anyhow!("Segment {} failed", seg.index)))
        }));
    }

    // Telemetry ticker while segments complete
    let mut last_bytes = 0u64;
    let mut last_tick = Instant::now();
    let mut history: VecDeque<u64> = VecDeque::from(vec![0u64; 120]);
    let mut ewma = 0.0f64;

    loop {
        tokio::time::sleep(Duration::from_millis(50)).await;
        let now = Instant::now();
        let dt = now.duration_since(last_tick).as_secs_f64().max(0.001);
        last_tick = now;

        let b = bytes_count.load(Ordering::Relaxed);
        let delta = b.saturating_sub(last_bytes);
        last_bytes = b;
        let raw = delta as f64 / dt;
        ewma = if ewma == 0.0 { raw } else { ewma * 0.78 + raw * 0.22 };
        let inst = ewma as u64;
        if history.len() >= 120 {
            history.pop_front();
        }
        history.push_back(inst);

        let d = done_count.load(Ordering::Relaxed);
        {
            let mut snap = snapshot.write();
            snap.downloaded_bytes = b;
            snap.instant_speed_bps = inst;
            snap.avg_speed_bps = inst;
            snap.segments_done = Some(d);
            snap.speed_history = history.iter().copied().collect();
        }

        if d >= total || control.is_stopping() || handles.iter().all(|h| h.is_finished()) {
            break;
        }
    }

    for h in handles {
        h.await??;
    }

    cp.done_indices = done_set.lock().clone();
    let _ = std::fs::write(&cp_path, serde_json::to_vec(&cp)?);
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

fn find_ffmpeg() -> Option<PathBuf> {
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
        // fMP4 HLS: concatenate init + segments then remux via ffmpeg if present
        let raw_mp4 = seg_dir.join("raw_fmp4.mp4");
        {
            use std::io::Write;
            let mut dst = std::fs::File::create(&raw_mp4)?;
            dst.write_all(&std::fs::read(&init_mp4)?)?;
            for i in 0..seg_count {
                let p = seg_dir.join(format!("seg_{i:06}.bin"));
                if p.exists() {
                    dst.write_all(&std::fs::read(p)?)?;
                }
            }
        }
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
    {
        use std::io::Write;
        let mut dst = std::fs::File::create(&ts_path)?;
        for i in 0..seg_count {
            let p = seg_dir.join(format!("seg_{i:06}.bin"));
            if p.exists() {
                dst.write_all(&std::fs::read(p)?)?;
            }
        }
    }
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
