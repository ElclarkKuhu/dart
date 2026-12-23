use crate::http::sanitize_filename;
use crate::limiter::TokenBucket;
use crate::scheduler::{ActiveControl, ControlSignal};
use crate::storage::atomic_replace;
use crate::stream::find_ffmpeg;
use crate::types::{
    DownloadId, DownloadKind, DownloadSnapshot, DownloadStatus, EngineSettings, SmartTelemetry,
    YtdlFormatInfo, YtdlInfo, YtdlOptions, YtdlPlaylistEntry, YtdlProbe,
};
use anyhow::{Context, Result, anyhow, bail};
use chrono::Utc;
use futures_util::StreamExt;
use parking_lot::RwLock;
use reqwest::Client;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tracing::{info, warn};
use url::Url;

const YTDLP_RELEASES_API: &str = "https://api.github.com/repos/yt-dlp/yt-dlp/releases/latest";
const YTDLP_BIN_NAME: &str = if cfg!(windows) {
    "yt-dlp.exe"
} else {
    "yt-dlp"
};
const PROG_PREFIX: &str = "DART_PROG|";
const PP_PREFIX: &str = "DART_PP|";
const DEST_PREFIX: &str = "DART_DEST|";

#[cfg(windows)]
const CREATE_NO_WINDOW: u32 = 0x0800_0000;

/// Progress notification during `yt-dlp` binary download / update.
#[derive(Debug, Clone)]
pub struct YtdlInstallProgress {
    pub downloaded_bytes: u64,
    pub total_bytes: Option<u64>,
    pub stage: &'static str,
}

/// Returns `true` if `url` is a well-known video/audio page URL that `yt-dlp` handles natively,
/// while avoiding misclassifying direct media files (`.mp4`, `.m3u8`, `.mpd`, `.torrent`, etc.).
pub fn is_ytdl_url(url: &str) -> bool {
    let trimmed = url.trim();
    let Ok(parsed) = Url::parse(trimmed) else {
        return false;
    };
    if !matches!(parsed.scheme(), "http" | "https") {
        return false;
    }
    let lower_path = parsed.path().to_ascii_lowercase();
    for ext in [
        ".mp4", ".mkv", ".webm", ".mov", ".avi", ".mp3", ".m4a", ".flac", ".ogg", ".opus", ".wav",
        ".zip", ".7z", ".rar", ".tar", ".gz", ".exe", ".msi", ".iso", ".pdf", ".m3u8", ".mpd",
        ".torrent",
    ] {
        if lower_path.ends_with(ext) {
            return false;
        }
    }

    let Some(host) = parsed.host_str().map(|h| h.to_ascii_lowercase()) else {
        return false;
    };
    let host = host.strip_prefix("www.").unwrap_or(&host);
    let host = host.strip_prefix("m.").unwrap_or(host);
    let host = host.strip_prefix("music.").unwrap_or(host);

    if matches!(
        host,
        "youtube.com"
            | "youtu.be"
            | "youtube-nocookie.com"
            | "vimeo.com"
            | "player.vimeo.com"
            | "twitch.tv"
            | "clips.twitch.tv"
            | "twitter.com"
            | "x.com"
            | "tiktok.com"
            | "vm.tiktok.com"
            | "vt.tiktok.com"
            | "instagram.com"
            | "facebook.com"
            | "fb.watch"
            | "dailymotion.com"
            | "dai.ly"
            | "soundcloud.com"
            | "on.soundcloud.com"
            | "bilibili.com"
            | "b23.tv"
            | "nicovideo.jp"
            | "rumble.com"
            | "odysee.com"
            | "streamable.com"
            | "kick.com"
            | "bandcamp.com"
    ) {
        return true;
    }

    // Match subdomains of common platforms (e.g. artist.bandcamp.com, v.redd.it)
    if host.ends_with(".youtube.com")
        || host.ends_with(".vimeo.com")
        || host.ends_with(".bandcamp.com")
        || host.ends_with(".bilibili.com")
        || host.ends_with(".dailymotion.com")
        || host == "v.redd.it"
    {
        return true;
    }

    // Reddit video/post pages
    if (host == "reddit.com" || host == "old.reddit.com") && lower_path.contains("/comments/") {
        return true;
    }

    false
}

/// Maps short quality preset names (`"best"`, `"4k"`, `"2160p"`, `"1440p"`, `"1080p"`, `"720p"`,
/// `"480p"`, `"360p"`) to `yt-dlp` format selectors; passes custom selectors through unchanged.
pub fn resolve_format_preset(spec: &str) -> String {
    match spec.trim().to_ascii_lowercase().as_str() {
        "" | "best" => "bestvideo+bestaudio/best".to_string(),
        "4k" | "2160p" | "2160" => {
            "bestvideo[height<=2160]+bestaudio/best[height<=2160]/best".to_string()
        }
        "1440p" | "1440" | "2k" => {
            "bestvideo[height<=1440]+bestaudio/best[height<=1440]/best".to_string()
        }
        "1080p" | "1080" => "bestvideo[height<=1080]+bestaudio/best[height<=1080]/best".to_string(),
        "720p" | "720" => "bestvideo[height<=720]+bestaudio/best[height<=720]/best".to_string(),
        "480p" | "480" => "bestvideo[height<=480]+bestaudio/best[height<=480]/best".to_string(),
        "360p" | "360" => "bestvideo[height<=360]+bestaudio/best[height<=360]/best".to_string(),
        "audio" | "bestaudio" => "bestaudio/best".to_string(),
        _ => spec.trim().to_string(),
    }
}

/// Directory where Dart stores its managed `yt-dlp` binary (`<data_dir>/bin`).
pub fn ytdlp_bin_dir(data_dir: &Path) -> PathBuf {
    data_dir.join("bin")
}

/// Returns the managed `yt-dlp` executable inside `<data_dir>/bin/` if it exists.
pub fn find_managed_ytdlp(data_dir: &Path) -> Option<PathBuf> {
    let managed = ytdlp_bin_dir(data_dir).join(YTDLP_BIN_NAME);
    if managed.is_file() {
        Some(managed)
    } else {
        None
    }
}

/// Maps short quality preset names (`"best"`, `"4k"`, `"2160p"`, `"1440p"`, `"1080p"`, `"720p"`,
/// `"480p"`, `"360p"`) to `yt-dlp` format selectors, choosing single-file fallbacks when `ffmpeg`
/// is unavailable. Custom selectors are passed through unchanged.
pub fn resolve_format_preset_for_ffmpeg(spec: &str, has_ffmpeg: bool) -> String {
    if has_ffmpeg {
        return resolve_format_preset(spec);
    }
    match spec.trim().to_ascii_lowercase().as_str() {
        "" | "best" => "best".to_string(),
        "4k" | "2160p" | "2160" => "best[height<=2160]/best".to_string(),
        "1440p" | "1440" | "2k" => "best[height<=1440]/best".to_string(),
        "1080p" | "1080" => "best[height<=1080]/best".to_string(),
        "720p" | "720" => "best[height<=720]/best".to_string(),
        "480p" | "480" => "best[height<=480]/best".to_string(),
        "360p" | "360" => "best[height<=360]/best".to_string(),
        "audio" | "bestaudio" => "bestaudio/best".to_string(),
        _ => spec.trim().to_string(),
    }
}

/// Resolves the `yt-dlp` executable in priority order:
/// 1. Explicit `custom_path` (if configured and exists)
/// 2. Managed copy at `<data_dir>/bin/yt-dlp[.exe]`
/// 3. `PATH` lookup
pub fn find_ytdlp(custom_path: Option<&str>, data_dir: Option<&Path>) -> Option<PathBuf> {
    if let Some(custom) = custom_path.map(str::trim).filter(|s| !s.is_empty()) {
        let p = PathBuf::from(custom);
        if p.is_file() {
            return Some(p);
        }
    }

    if let Some(dir) = data_dir {
        let managed = ytdlp_bin_dir(dir).join(YTDLP_BIN_NAME);
        if managed.is_file() {
            return Some(managed);
        }
    }

    if let Ok(path_var) = std::env::var("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let exe = dir.join(YTDLP_BIN_NAME);
            if exe.is_file() {
                return Some(exe);
            }
        }
    }

    None
}

/// Returns the version string printed by `yt-dlp --version`.
pub async fn get_ytdlp_version(exe: &Path) -> Result<String> {
    let mut cmd = Command::new(exe);
    cmd.arg("--version")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(windows)]
    cmd.creation_flags(CREATE_NO_WINDOW);

    let out = tokio::time::timeout(Duration::from_secs(10), cmd.output())
        .await
        .context("Timed out running yt-dlp --version")??;
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        bail!("yt-dlp --version failed: {}", err.trim());
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

#[derive(Deserialize)]
struct GhRelease {
    tag_name: String,
    assets: Vec<GhAsset>,
}

#[derive(Deserialize)]
struct GhAsset {
    name: String,
    browser_download_url: String,
    size: Option<u64>,
}

fn parse_sha256sums(text: &str, asset_name: &str) -> Option<String> {
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let mut parts = trimmed.split_whitespace();
        let Some(hash) = parts.next() else {
            continue;
        };
        let Some(name) = parts.next() else {
            continue;
        };
        let cleaned = name.trim_start_matches('*');
        if cleaned.eq_ignore_ascii_case(asset_name) && hash.len() == 64 {
            return Some(hash.to_ascii_lowercase());
        }
    }
    None
}

/// Downloads or updates `yt-dlp` from the official GitHub Releases repository into
/// `<data_dir>/bin/`, verifies its SHA-256 checksum against `SHA2-256SUMS`, and swaps it
/// atomically.
pub async fn install_or_update_ytdlp(
    data_dir: &Path,
    proxy_url: Option<&str>,
    mut on_progress: impl FnMut(YtdlInstallProgress) + Send,
) -> Result<(PathBuf, String)> {
    let mut builder = Client::builder()
        .user_agent("Dart-DownloadManager/0.1")
        .connect_timeout(Duration::from_secs(20))
        .timeout(Duration::from_secs(300));
    if let Some(p) = proxy_url.map(str::trim).filter(|s| !s.is_empty()) {
        if let Ok(proxy) = reqwest::Proxy::all(p) {
            builder = builder.proxy(proxy);
        }
    }
    let client = builder.build().context("Failed to build HTTP client")?;

    on_progress(YtdlInstallProgress {
        downloaded_bytes: 0,
        total_bytes: None,
        stage: "Checking latest yt-dlp release",
    });

    let release: GhRelease = client
        .get(YTDLP_RELEASES_API)
        .send()
        .await
        .context("Failed to query yt-dlp GitHub Releases")?
        .error_for_status()
        .context("GitHub Releases API returned error")?
        .json()
        .await
        .context("Failed to parse yt-dlp release metadata")?;

    let asset = release
        .assets
        .iter()
        .find(|a| a.name.eq_ignore_ascii_case(YTDLP_BIN_NAME))
        .ok_or_else(|| anyhow!("Release {} has no {} asset", release.tag_name, YTDLP_BIN_NAME))?;

    let sums_asset = release
        .assets
        .iter()
        .find(|a| a.name.eq_ignore_ascii_case("SHA2-256SUMS"))
        .ok_or_else(|| anyhow!("Release {} is missing SHA2-256SUMS checksum file", release.tag_name))?;

    let sums_text = client
        .get(&sums_asset.browser_download_url)
        .send()
        .await
        .context("Failed to download yt-dlp SHA2-256SUMS")?
        .error_for_status()
        .context("yt-dlp SHA2-256SUMS returned HTTP error")?
        .text()
        .await
        .context("Failed to read yt-dlp SHA2-256SUMS")?;

    let expected_sha = parse_sha256sums(&sums_text, &asset.name).ok_or_else(|| {
        anyhow!(
            "SHA2-256SUMS for release {} has no valid entry for {}",
            release.tag_name,
            asset.name
        )
    })?;

    let bin_dir = ytdlp_bin_dir(data_dir);
    std::fs::create_dir_all(&bin_dir)?;
    let target = bin_dir.join(YTDLP_BIN_NAME);
    let tmp = bin_dir.join(format!("{YTDLP_BIN_NAME}.tmp"));

    let resp = client
        .get(&asset.browser_download_url)
        .send()
        .await
        .context("Failed to download yt-dlp binary")?
        .error_for_status()
        .context("yt-dlp download returned HTTP error")?;

    let total_bytes = resp.content_length().or(asset.size);
    let mut stream = resp.bytes_stream();
    let mut file = tokio::fs::File::create(&tmp).await?;
    let mut hasher = Sha256::new();
    let mut downloaded = 0u64;

    on_progress(YtdlInstallProgress {
        downloaded_bytes: 0,
        total_bytes,
        stage: "Downloading yt-dlp",
    });

    while let Some(chunk) = stream.next().await {
        let bytes = chunk.context("Error reading yt-dlp download stream")?;
        file.write_all(&bytes).await?;
        hasher.update(&bytes);
        downloaded = downloaded.saturating_add(bytes.len() as u64);
        on_progress(YtdlInstallProgress {
            downloaded_bytes: downloaded,
            total_bytes,
            stage: "Downloading yt-dlp",
        });
    }
    file.flush().await?;
    drop(file);

    on_progress(YtdlInstallProgress {
        downloaded_bytes: downloaded,
        total_bytes,
        stage: "Verifying SHA-256",
    });

    let actual = hex::encode(hasher.finalize());
    if actual != expected_sha {
        let _ = std::fs::remove_file(&tmp);
        bail!("yt-dlp SHA-256 mismatch (expected {expected_sha}, got {actual})");
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let perms = std::fs::Permissions::from_mode(0o755);
        let _ = std::fs::set_permissions(&tmp, perms);
    }

    if let Err(e) = atomic_replace(&tmp, &target) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e).context("Failed to install yt-dlp binary");
    }
    let version = get_ytdlp_version(&target)
        .await
        .unwrap_or_else(|_| release.tag_name.clone());
    info!("Installed yt-dlp {} at {}", version, target.display());
    Ok((target, version))
}

/// Optional temporary Netscape-format cookies file generated from a browser `Cookie:` header.
struct TempCookieFile {
    path: PathBuf,
}

fn format_netscape_cookies(url: &str, cookie_header: &str) -> Option<String> {
    let parsed = Url::parse(url).ok()?;
    let host = parsed.host_str()?;
    let unbracketed = host.trim_start_matches('[').trim_end_matches(']');
    let is_ip_or_local =
        unbracketed.parse::<std::net::IpAddr>().is_ok() || host.eq_ignore_ascii_case("localhost");
    let (domain, include_subdomains) = if is_ip_or_local {
        (unbracketed.to_string(), "FALSE")
    } else if let Some(stripped) = host.strip_prefix("www.") {
        if stripped.contains('.') {
            (format!(".{stripped}"), "TRUE")
        } else {
            (host.to_string(), "FALSE")
        }
    } else if host.contains('.') {
        (format!(".{host}"), "TRUE")
    } else {
        (host.to_string(), "FALSE")
    };
    let secure = if parsed.scheme() == "https" {
        "TRUE"
    } else {
        "FALSE"
    };
    let mut lines = String::from("# Netscape HTTP Cookie File\n");
    let mut count = 0usize;
    for part in cookie_header.split(';') {
        let part = part.trim();
        let Some((name, value)) = part.split_once('=') else {
            continue;
        };
        let name = name.trim();
        let value = value.trim();
        if name.is_empty()
            || name.contains(['\r', '\n', '\t'])
            || value.contains(['\r', '\n', '\t'])
        {
            continue;
        }
        lines.push_str(&format!(
            "{domain}\t{include_subdomains}\t/\t{secure}\t2147483647\t{name}\t{value}\n"
        ));
        count += 1;
    }
    if count == 0 {
        None
    } else {
        Some(lines)
    }
}

fn write_temp_cookie_file(path: &Path, contents: &str) -> std::io::Result<()> {
    use std::io::Write;
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut file = opts.open(path)?;
    file.write_all(contents.as_bytes())
}

impl TempCookieFile {
    fn from_header(url: &str, cookie_header: &str) -> Option<Self> {
        let lines = format_netscape_cookies(url, cookie_header)?;
        let path =
            std::env::temp_dir().join(format!("dart-ytdl-cookies-{}.txt", uuid::Uuid::new_v4()));
        write_temp_cookie_file(&path, &lines).ok()?;
        Some(Self { path })
    }
}

impl Drop for TempCookieFile {
    fn drop(&mut self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

fn push_common_ytdlp_args(
    args: &mut Vec<String>,
    headers: &HashMap<String, String>,
    proxy_url: Option<&str>,
    cookies_from_browser: Option<&str>,
    cookie_file: Option<&Path>,
) {
    if let Some(proxy) = proxy_url.map(str::trim).filter(|s| !s.is_empty()) {
        args.push("--proxy".to_string());
        args.push(proxy.to_string());
    }
    if let Some(browser) = cookies_from_browser.map(str::trim).filter(|s| !s.is_empty()) {
        args.push("--cookies-from-browser".to_string());
        args.push(browser.to_string());
    } else if let Some(cf) = cookie_file {
        args.push("--cookies".to_string());
        args.push(cf.to_string_lossy().into_owned());
    }
    for (k, v) in headers {
        let lower = k.to_ascii_lowercase();
        if matches!(lower.as_str(), "referer" | "origin" | "user-agent" | "authorization")
            && !v.trim().is_empty()
        {
            args.push("--add-header".to_string());
            args.push(format!("{k}:{v}"));
        }
    }
    if let Some(ffmpeg) = find_ffmpeg() {
        if let Some(parent) = ffmpeg.parent() {
            args.push("--ffmpeg-location".to_string());
            args.push(parent.to_string_lossy().into_owned());
        }
    }
}

fn format_cookie_header<'a>(headers: &'a HashMap<String, String>) -> Option<&'a str> {
    headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case("cookie"))
        .map(|(_, v)| v.as_str())
        .filter(|v| !v.trim().is_empty())
}

fn infer_ytdl_filename(title: &str, ext: Option<&str>, audio_only: bool, audio_fmt: Option<&str>) -> String {
    let base = sanitize_filename(title.trim());
    let chosen_ext = if audio_only {
        audio_fmt.unwrap_or("mp3")
    } else {
        ext.unwrap_or("mp4")
    };
    let lower_base = base.to_ascii_lowercase();
    let suffix = format!(".{}", chosen_ext.to_ascii_lowercase());
    if lower_base.ends_with(&suffix) {
        base
    } else if base == "download.bin" {
        format!("video{suffix}")
    } else {
        format!("{base}{suffix}")
    }
}

/// Parses JSON output from `yt-dlp --dump-single-json --flat-playlist`.
pub fn parse_ytdl_probe_json(raw: &str, fallback_url: &str) -> Result<YtdlProbe> {
    let val: serde_json::Value =
        serde_json::from_str(raw).context("Failed to parse yt-dlp JSON metadata")?;
    let is_playlist = val
        .get("_type")
        .and_then(|v| v.as_str())
        .is_some_and(|t| t.eq_ignore_ascii_case("playlist"));

    let title = val
        .get("title")
        .and_then(|v| v.as_str())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or("Untitled Video")
        .to_string();
    let uploader = val
        .get("uploader")
        .or_else(|| val.get("channel"))
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let duration_secs = val.get("duration").and_then(|v| v.as_f64());
    let thumbnail = val
        .get("thumbnail")
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let extractor = val
        .get("extractor_key")
        .or_else(|| val.get("extractor"))
        .and_then(|v| v.as_str())
        .map(str::to_string);
    let ext = val.get("ext").and_then(|v| v.as_str());

    let mut entries = Vec::new();
    if is_playlist {
        if let Some(arr) = val.get("entries").and_then(|v| v.as_array()) {
            for (idx, item) in arr.iter().enumerate() {
                if item.is_null() {
                    continue;
                }
                let entry_id = item
                    .get("id")
                    .and_then(|v| v.as_str())
                    .unwrap_or("")
                    .to_string();
                let entry_title = item
                    .get("title")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.trim().is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| format!("Video {}", idx + 1));
                let entry_url = item
                    .get("url")
                    .or_else(|| item.get("webpage_url"))
                    .and_then(|v| v.as_str())
                    .unwrap_or(fallback_url)
                    .to_string();
                let entry_dur = item.get("duration").and_then(|v| v.as_f64());
                let entry_uploader = item
                    .get("uploader")
                    .or_else(|| item.get("channel"))
                    .and_then(|v| v.as_str())
                    .map(str::to_string);
                entries.push(YtdlPlaylistEntry {
                    index: idx + 1,
                    id: entry_id,
                    title: entry_title,
                    url: entry_url,
                    duration_secs: entry_dur,
                    uploader: entry_uploader,
                });
            }
        }
    }

    let mut formats = Vec::new();
    let mut seen_ids = HashSet::new();
    if let Some(arr) = val.get("formats").and_then(|v| v.as_array()) {
        for f in arr {
            let Some(fid) = f.get("format_id").and_then(|v| v.as_str()) else {
                continue;
            };
            if !seen_ids.insert(fid.to_string()) {
                continue;
            }
            let f_ext = f
                .get("ext")
                .and_then(|v| v.as_str())
                .unwrap_or("mp4")
                .to_string();
            if f_ext == "mhtml" {
                continue;
            }
            let vcodec = f
                .get("vcodec")
                .and_then(|v| v.as_str())
                .filter(|c| *c != "none")
                .map(str::to_string);
            let acodec = f
                .get("acodec")
                .and_then(|v| v.as_str())
                .filter(|c| *c != "none")
                .map(str::to_string);
            if vcodec.is_none() && acodec.is_none() {
                continue;
            }
            let width = f.get("width").and_then(|v| v.as_u64()).map(|n| n as u32);
            let height = f.get("height").and_then(|v| v.as_u64()).map(|n| n as u32);
            let resolution = f
                .get("resolution")
                .and_then(|v| v.as_str())
                .map(str::to_string)
                .or_else(|| width.zip(height).map(|(w, h)| format!("{w}x{h}")));
            let fps = f.get("fps").and_then(|v| v.as_f64());
            let filesize = f
                .get("filesize")
                .or_else(|| f.get("filesize_approx"))
                .and_then(|v| v.as_u64());
            let tbr = f.get("tbr").and_then(|v| v.as_f64());
            let format_note = f
                .get("format_note")
                .and_then(|v| v.as_str())
                .map(str::to_string);
            let is_video_only = vcodec.is_some() && acodec.is_none();
            let is_audio_only = acodec.is_some() && vcodec.is_none();

            let label = build_format_label(
                fid,
                &f_ext,
                height,
                fps,
                tbr,
                filesize,
                is_video_only,
                is_audio_only,
            );
            formats.push(YtdlFormatInfo {
                format_id: fid.to_string(),
                ext: f_ext,
                resolution,
                height,
                fps,
                vcodec,
                acodec,
                filesize,
                tbr,
                format_note,
                is_video_only,
                is_audio_only,
                label,
            });
        }
    }

    // Sort best video first, then audio-only by bitrate
    formats.sort_by(|a, b| {
        a.is_audio_only
            .cmp(&b.is_audio_only)
            .then_with(|| b.height.unwrap_or(0).cmp(&a.height.unwrap_or(0)))
            .then_with(|| {
                b.tbr
                    .unwrap_or(0.0)
                    .partial_cmp(&a.tbr.unwrap_or(0.0))
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
    });

    let mut sub_set = HashSet::new();
    for key in ["subtitles", "automatic_captions"] {
        if let Some(obj) = val.get(key).and_then(|v| v.as_object()) {
            for lang in obj.keys() {
                if !lang.eq_ignore_ascii_case("live_chat") {
                    sub_set.insert(lang.clone());
                }
            }
        }
    }
    let mut subtitles: Vec<String> = sub_set.into_iter().collect();
    subtitles.sort();

    let suggested_filename = if is_playlist {
        sanitize_filename(&title)
    } else {
        infer_ytdl_filename(&title, ext, false, None)
    };

    Ok(YtdlProbe {
        url: fallback_url.to_string(),
        title,
        uploader,
        duration_secs,
        thumbnail,
        extractor,
        is_playlist,
        formats,
        subtitles,
        entries,
        suggested_filename,
    })
}

#[allow(clippy::too_many_arguments)]
fn build_format_label(
    format_id: &str,
    ext: &str,
    height: Option<u32>,
    fps: Option<f64>,
    tbr: Option<f64>,
    filesize: Option<u64>,
    is_video_only: bool,
    is_audio_only: bool,
) -> String {
    let mut parts = Vec::new();
    if is_audio_only {
        parts.push(format!("Audio {ext}"));
        if let Some(b) = tbr {
            parts.push(format!("{} kbps", b.round() as u64));
        }
    } else {
        if let Some(h) = height {
            if let Some(f) = fps.filter(|&v| v > 30.5) {
                parts.push(format!("{h}p{}", f.round() as u32));
            } else {
                parts.push(format!("{h}p"));
            }
        }
        parts.push(ext.to_string());
        if is_video_only {
            parts.push("video-only".to_string());
        }
    }
    if let Some(sz) = filesize {
        let mb = sz as f64 / (1024.0 * 1024.0);
        if mb >= 1.0 {
            parts.push(format!("{mb:.1} MiB"));
        } else {
            parts.push(format!("{} KiB", sz / 1024));
        }
    }
    format!("{} ({format_id})", parts.join(" · "))
}

/// Probes a URL with `yt-dlp --dump-single-json --flat-playlist`.
pub async fn probe_ytdl(
    url: &str,
    headers: &HashMap<String, String>,
    cookies_from_browser: Option<&str>,
    settings: &EngineSettings,
    data_dir: &Path,
) -> Result<YtdlProbe> {
    let Some(exe) = find_ytdlp(settings.ytdl_path.as_deref(), Some(data_dir)) else {
        bail!("yt-dlp is not installed. Open Settings -> System & Browser to download yt-dlp.");
    };

    let cookie_file = format_cookie_header(headers)
        .and_then(|hdr| TempCookieFile::from_header(url, hdr));
    let effective_browser = cookies_from_browser
        .filter(|s| !s.trim().is_empty())
        .or_else(|| settings.ytdl_cookies_from_browser.as_deref());

    let mut args = vec![
        "--dump-single-json".to_string(),
        "--flat-playlist".to_string(),
        "--no-warnings".to_string(),
        "--no-color".to_string(),
    ];
    push_common_ytdlp_args(
        &mut args,
        headers,
        settings.proxy_url.as_deref(),
        effective_browser,
        cookie_file.as_ref().map(|c| c.path.as_path()),
    );
    args.push(url.to_string());

    let mut cmd = Command::new(&exe);
    cmd.args(&args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    #[cfg(windows)]
    cmd.creation_flags(CREATE_NO_WINDOW);

    let out = tokio::time::timeout(Duration::from_secs(60), cmd.output())
        .await
        .context("yt-dlp probe timed out after 60s")??;
    if !out.status.success() {
        let stderr = String::from_utf8_lossy(&out.stderr);
        let msg = stderr
            .lines()
            .rev()
            .find(|l| !l.trim().is_empty())
            .unwrap_or("yt-dlp failed to probe URL");
        bail!("{msg}");
    }

    let stdout = String::from_utf8_lossy(&out.stdout);
    parse_ytdl_probe_json(&stdout, url)
}

const KNOWN_MEDIA_EXTS: &[&str] = &[
    "mp4", "mkv", "webm", "mov", "avi", "flv", "m4v", "ts", "mp3", "m4a", "opus", "ogg", "flac",
    "wav", "aac", "wma",
];

fn strip_known_media_ext(name: &str) -> &str {
    if let Some((stem, ext)) = name.rsplit_once('.') {
        if !stem.is_empty()
            && KNOWN_MEDIA_EXTS
                .iter()
                .any(|known| ext.eq_ignore_ascii_case(known))
        {
            return stem;
        }
    }
    name
}

/// Builds the full `yt-dlp` command-line argument list for a download.
#[allow(clippy::too_many_arguments)]
pub fn build_ytdl_download_args(
    url: &str,
    save_dir: &Path,
    filename_override: Option<&str>,
    options: &YtdlOptions,
    headers: &HashMap<String, String>,
    max_connections: u8,
    speed_limit_bps: Option<u64>,
    settings: &EngineSettings,
    cookie_file: Option<&Path>,
) -> Vec<String> {
    build_ytdl_download_args_with_ffmpeg(
        url,
        save_dir,
        filename_override,
        options,
        headers,
        max_connections,
        speed_limit_bps,
        settings,
        cookie_file,
        find_ffmpeg().is_some(),
    )
}

#[allow(clippy::too_many_arguments)]
fn build_ytdl_download_args_with_ffmpeg(
    url: &str,
    save_dir: &Path,
    filename_override: Option<&str>,
    options: &YtdlOptions,
    headers: &HashMap<String, String>,
    max_connections: u8,
    speed_limit_bps: Option<u64>,
    settings: &EngineSettings,
    cookie_file: Option<&Path>,
    has_ffmpeg: bool,
) -> Vec<String> {
    let mut args = vec![
        "--newline".to_string(),
        "--no-color".to_string(),
        "--no-warnings".to_string(),
        "--continue".to_string(),
        "--progress-template".to_string(),
        "download:DART_PROG|%(progress.status)s|%(progress.downloaded_bytes)s|%(progress.total_bytes)s|%(progress.total_bytes_estimate)s|%(progress.speed)s|%(progress.eta)s|%(progress.fragment_index)s|%(progress.fragment_count)s|%(info.playlist_index)s|%(info.n_entries)s|%(info.title)s".to_string(),
        "--progress-template".to_string(),
        "postprocess:DART_PP|%(progress.status)s|%(progress.postprocessor)s".to_string(),
        "--print".to_string(),
        "after_move:DART_DEST|%(filepath)s".to_string(),
        "--no-simulate".to_string(),
        "--paths".to_string(),
        save_dir.to_string_lossy().into_owned(),
    ];

    let output_tmpl = if let Some(tmpl) = options
        .output_template
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        tmpl.to_string()
    } else if let Some(fname) = filename_override.map(str::trim).filter(|s| !s.is_empty()) {
        if options.is_playlist {
            "%(playlist_index)02d - %(title)s.%(ext)s".to_string()
        } else {
            let safe = sanitize_filename(fname);
            let stem = strip_known_media_ext(&safe);
            // yt-dlp interprets -o as a `%`-template; escape literal `%` in filenames.
            let escaped = stem.replace('%', "%%");
            format!("{escaped}.%(ext)s")
        }
    } else if options.is_playlist {
        "%(playlist_index)02d - %(title)s.%(ext)s".to_string()
    } else {
        "%(title)s.%(ext)s".to_string()
    };
    args.push("-o".to_string());
    args.push(output_tmpl);

    if options.is_playlist {
        args.push("--yes-playlist".to_string());
        if let Some(items) = options
            .playlist_items
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            args.push("--playlist-items".to_string());
            args.push(items.to_string());
        }
    } else {
        args.push("--no-playlist".to_string());
    }

    if options.audio_only {
        args.push("-x".to_string());
        let afmt = options
            .audio_format
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("mp3");
        args.push("--audio-format".to_string());
        args.push(afmt.to_string());
        args.push("-f".to_string());
        args.push("bestaudio/best".to_string());
    } else {
        let sel = options
            .format_selector
            .as_deref()
            .or(settings.ytdl_default_format.as_deref())
            .map(|s| resolve_format_preset_for_ffmpeg(s, has_ffmpeg))
            .unwrap_or_else(|| {
                if has_ffmpeg {
                    "bestvideo+bestaudio/best".to_string()
                } else {
                    "best".to_string()
                }
            });
        args.push("-f".to_string());
        args.push(sel);
        if has_ffmpeg && !options.embed_subtitles {
            args.push("--merge-output-format".to_string());
            args.push("mp4".to_string());
        }
    }

    if options.embed_subtitles {
        args.push("--embed-subs".to_string());
        if options.write_auto_subs {
            args.push("--write-auto-subs".to_string());
        }
        let langs = options
            .subtitle_langs
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("en.*,en");
        args.push("--sub-langs".to_string());
        args.push(langs.to_string());
    }

    if options.embed_thumbnail {
        args.push("--embed-thumbnail".to_string());
    }

    if options.embed_metadata {
        args.push("--embed-metadata".to_string());
    }

    let frags = max_connections.clamp(1, 8);
    args.push("--concurrent-fragments".to_string());
    args.push(frags.to_string());

    if let Some(limit) = speed_limit_bps.filter(|&b| b > 0) {
        args.push("--limit-rate".to_string());
        args.push(format!("{limit}"));
    }

    let effective_browser = options
        .cookies_from_browser
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| settings.ytdl_cookies_from_browser.as_deref());

    push_common_ytdlp_args(
        &mut args,
        headers,
        settings.proxy_url.as_deref(),
        effective_browser,
        cookie_file,
    );

    args.push("--".to_string());
    args.push(url.to_string());
    args
}

fn parse_opt_u64(raw: &str) -> Option<u64> {
    let t = raw.trim();
    if t.is_empty() || t.eq_ignore_ascii_case("na") || t.eq_ignore_ascii_case("none") {
        return None;
    }
    t.parse::<u64>()
        .ok()
        .or_else(|| t.parse::<f64>().ok().filter(|v| v.is_finite() && *v >= 0.0).map(|v| v.round() as u64))
}

fn parse_opt_usize(raw: &str) -> Option<usize> {
    let t = raw.trim();
    if t.is_empty() || t.eq_ignore_ascii_case("na") || t.eq_ignore_ascii_case("none") {
        return None;
    }
    t.parse::<usize>().ok()
}

fn parse_opt_str(raw: &str) -> Option<String> {
    let t = raw.trim();
    if t.is_empty() || t.eq_ignore_ascii_case("na") || t.eq_ignore_ascii_case("none") {
        return None;
    }
    Some(t.to_string())
}

#[derive(Debug, PartialEq, Eq)]
pub enum YtdlStdoutEvent {
    Progress {
        status: String,
        downloaded: Option<u64>,
        total: Option<u64>,
        speed_bps: Option<u64>,
        eta_secs: Option<u64>,
        frag_idx: Option<usize>,
        frag_count: Option<usize>,
        title: Option<String>,
        playlist_index: Option<usize>,
        playlist_total: Option<usize>,
    },
    PostProcess {
        status: String,
        processor: Option<String>,
    },
    Destination(PathBuf),
}

pub fn parse_ytdl_stdout_line(line: &str) -> Option<YtdlStdoutEvent> {
    let trimmed = line.trim();
    if let Some(rest) = trimmed.strip_prefix(PROG_PREFIX) {
        let cols: Vec<&str> = rest.splitn(11, '|').collect();
        if cols.len() < 6 {
            return None;
        }
        let status = cols[0].trim().to_string();
        let downloaded = parse_opt_u64(cols[1]);
        let total = parse_opt_u64(cols[2]).or_else(|| parse_opt_u64(cols[3]));
        let speed_bps = parse_opt_u64(cols[4]);
        let eta_secs = parse_opt_u64(cols[5]);
        let frag_idx = cols.get(6).and_then(|s| parse_opt_usize(s));
        let frag_count = cols.get(7).and_then(|s| parse_opt_usize(s));
        let playlist_index = cols.get(8).and_then(|s| parse_opt_usize(s));
        let playlist_total = cols.get(9).and_then(|s| parse_opt_usize(s));
        let title = cols.get(10).and_then(|s| parse_opt_str(s));
        return Some(YtdlStdoutEvent::Progress {
            status,
            downloaded,
            total,
            speed_bps,
            eta_secs,
            frag_idx,
            frag_count,
            title,
            playlist_index,
            playlist_total,
        });
    }
    if let Some(rest) = trimmed.strip_prefix(PP_PREFIX) {
        let mut parts = rest.splitn(2, '|');
        let status = parts.next()?.trim().to_string();
        let processor = parts.next().and_then(parse_opt_str);
        return Some(YtdlStdoutEvent::PostProcess { status, processor });
    }
    if let Some(dest) = trimmed.strip_prefix(DEST_PREFIX) {
        let path_str = dest.trim();
        if !path_str.is_empty() {
            return Some(YtdlStdoutEvent::Destination(PathBuf::from(path_str)));
        }
    }
    None
}

fn friendly_postprocessor_label(pp: Option<&str>) -> String {
    let Some(name) = pp else {
        return "Processing".to_string();
    };
    let lower = name.to_ascii_lowercase();
    if lower.contains("merger") {
        "Merging streams".to_string()
    } else if lower.contains("extractaudio") {
        "Extracting audio".to_string()
    } else if lower.contains("embedsubtitle") {
        "Embedding subtitles".to_string()
    } else if lower.contains("embedthumbnail") {
        "Embedding thumbnail".to_string()
    } else if lower.contains("metadata") {
        "Embedding metadata".to_string()
    } else if lower.contains("videoremuxer") {
        "Remuxing container".to_string()
    } else {
        name.to_string()
    }
}

async fn kill_process_tree(child: &mut tokio::process::Child) {
    #[cfg(windows)]
    if let Some(pid) = child.id() {
        let mut tk = Command::new("taskkill");
        tk.args(["/F", "/T", "/PID", &pid.to_string()])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .creation_flags(CREATE_NO_WINDOW);
        let _ = tk.status().await;
    }
    let _ = child.kill().await;
}

/// Runs a `yt-dlp` subprocess download with live progress reporting, pause/cancel support,
/// and `ffmpeg` merging/post-processing.
#[allow(clippy::too_many_arguments)]
pub async fn run_ytdl_download(
    _id: DownloadId,
    url: String,
    headers: HashMap<String, String>,
    save_dir: PathBuf,
    filename_override: Option<String>,
    options: YtdlOptions,
    max_connections: u8,
    global_limiter: Arc<TokenBucket>,
    settings: EngineSettings,
    data_dir: PathBuf,
    control: Arc<ActiveControl>,
    snapshot: Arc<RwLock<DownloadSnapshot>>,
) -> Result<PathBuf> {
    let Some(exe) = find_ytdlp(settings.ytdl_path.as_deref(), Some(&data_dir)) else {
        bail!("yt-dlp is not installed. Open Settings -> System & Browser to download yt-dlp.");
    };

    std::fs::create_dir_all(&save_dir)?;

    {
        let mut snap = snapshot.write();
        snap.kind = DownloadKind::Ytdl;
        snap.status = DownloadStatus::Probing;
        snap.resumable = true;
        let info = snap.ytdl.get_or_insert_with(YtdlInfo::default);
        info.options = options.clone();
        info.stage = Some("Starting yt-dlp".to_string());
    }

    let cookie_file = format_cookie_header(&headers)
        .and_then(|hdr| TempCookieFile::from_header(&url, hdr));

    // Combine global and per-download rate limits cleanly
    let global_limit = global_limiter.limit_bps();
    let per_limit = control.per_download_limiter.limit_bps();
    let effective_limit = match (global_limit, per_limit) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };

    let args = build_ytdl_download_args(
        &url,
        &save_dir,
        filename_override.as_deref(),
        &options,
        &headers,
        max_connections,
        effective_limit,
        &settings,
        cookie_file.as_ref().map(|c| c.path.as_path()),
    );

    info!("Launching yt-dlp for {} with {} args", url, args.len());

    let mut cmd = Command::new(&exe);
    cmd.args(&args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .stdin(Stdio::null());
    #[cfg(windows)]
    cmd.creation_flags(CREATE_NO_WINDOW);

    let mut child = cmd
        .spawn()
        .with_context(|| format!("Failed to spawn {}", exe.display()))?;

    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| anyhow!("Failed to capture yt-dlp stdout"))?;
    let stderr = child
        .stderr
        .take()
        .ok_or_else(|| anyhow!("Failed to capture yt-dlp stderr"))?;

    let stderr_tail = Arc::new(parking_lot::Mutex::new(VecDeque::<String>::new()));
    let stderr_clone = Arc::clone(&stderr_tail);
    let stderr_task = tokio::spawn(async move {
        let mut lines = BufReader::new(stderr).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            let trimmed = line.trim().to_string();
            if !trimmed.is_empty() {
                warn!("yt-dlp: {trimmed}");
                let mut q = stderr_clone.lock();
                if q.len() >= 15 {
                    q.pop_front();
                }
                q.push_back(trimmed);
            }
        }
    });

    let mut stdout_lines = BufReader::new(stdout).lines();
    let mut history: VecDeque<u64> = VecDeque::from(vec![0u64; 120]);
    let mut telemetry = SmartTelemetry::new();
    let mut last_tick = Instant::now();
    let mut last_bytes = 0u64;
    let mut final_dest: Option<PathBuf> = None;

    let exit_status = loop {
        tokio::select! {
            biased;
            _ = control.notify.notified() => {
                match control.current_signal() {
                    ControlSignal::Pause => {
                        kill_process_tree(&mut child).await;
                        let _ = stderr_task.await;
                        let mut snap = snapshot.write();
                        snap.status = DownloadStatus::Paused;
                        snap.instant_speed_bps = 0;
                        snap.active_connections = 0;
                        if let Some(y) = &mut snap.ytdl {
                            y.stage = Some("Paused".to_string());
                        }
                        bail!("__PAUSED__");
                    }
                    ControlSignal::Cancel => {
                        kill_process_tree(&mut child).await;
                        let _ = stderr_task.await;
                        let mut snap = snapshot.write();
                        snap.status = DownloadStatus::Cancelled;
                        snap.instant_speed_bps = 0;
                        snap.active_connections = 0;
                        bail!("__CANCELLED__");
                    }
                    ControlSignal::Run => {}
                }
            }
            maybe_line = stdout_lines.next_line() => {
                match maybe_line {
                    Ok(Some(line)) => {
                        let Some(ev) = parse_ytdl_stdout_line(&line) else {
                            continue;
                        };
                        match ev {
                            YtdlStdoutEvent::Progress {
                                status,
                                downloaded,
                                total,
                                speed_bps,
                                eta_secs,
                                frag_idx,
                                frag_count,
                                title,
                                playlist_index,
                                playlist_total,
                            } => {
                                let now = Instant::now();
                                let dt = now.duration_since(last_tick).as_secs_f64().max(0.05);
                                last_tick = now;

                                let cur_dl = downloaded.unwrap_or(last_bytes);
                                let delta = cur_dl.saturating_sub(last_bytes);
                                last_bytes = cur_dl;
                                let raw_speed = speed_bps.unwrap_or_else(|| (delta as f64 / dt) as u64);
                                let rem = total.map(|t| t.saturating_sub(cur_dl));
                                let sample = telemetry.update(dt, raw_speed, rem, delta);

                                if history.len() >= 120 {
                                    history.pop_front();
                                }
                                history.push_back(raw_speed);

                                let mut snap = snapshot.write();
                                if status == "downloading"
                                    || (status != "finished"
                                        && snap.status != DownloadStatus::Muxing)
                                {
                                    snap.status = DownloadStatus::Downloading;
                                }
                                snap.downloaded_bytes = cur_dl;
                                if let Some(t) = total {
                                    snap.total_bytes = Some(t);
                                }
                                snap.instant_speed_bps = raw_speed;
                                snap.avg_speed_bps = sample.avg_bps;
                                snap.disk_io_bps = sample.disk_io_bps;
                                snap.eta_secs = eta_secs.or(sample.eta_secs);
                                snap.active_connections = if status == "downloading" {
                                    max_connections.clamp(1, 8)
                                } else {
                                    0
                                };
                                snap.segments_done = frag_idx;
                                snap.segments_total = frag_count;
                                snap.speed_history.clear();
                                snap.speed_history.extend(history.iter().copied());

                                if let Some(ref t) = title {
                                    if !snap.explicit_filename && !options.is_playlist {
                                        let next_name = infer_ytdl_filename(
                                            t,
                                            None,
                                            options.audio_only,
                                            options.audio_format.as_deref(),
                                        );
                                        snap.filename = next_name.clone();
                                        snap.save_path = snap.save_dir.join(&next_name);
                                    }
                                }

                                let y = snap.ytdl.get_or_insert_with(YtdlInfo::default);
                                if let Some(t) = title {
                                    y.current_item_title = Some(t.clone());
                                    if y.title.is_none() {
                                        y.title = Some(t);
                                    }
                                }
                                if playlist_index.is_some() {
                                    y.playlist_index = playlist_index;
                                }
                                if playlist_total.is_some() {
                                    y.playlist_total = playlist_total;
                                }
                                y.stage = Some(if status == "finished" {
                                    "Stream finished".to_string()
                                } else {
                                    "Downloading".to_string()
                                });
                            }
                            YtdlStdoutEvent::PostProcess { status, processor } => {
                                let mut snap = snapshot.write();
                                if status == "started" || status == "processing" {
                                    snap.status = DownloadStatus::Muxing;
                                    snap.instant_speed_bps = 0;
                                    snap.active_connections = 0;
                                    let y = snap.ytdl.get_or_insert_with(YtdlInfo::default);
                                    y.stage = Some(friendly_postprocessor_label(processor.as_deref()));
                                } else if status == "finished"
                                    && snap.status == DownloadStatus::Muxing
                                {
                                    snap.status = DownloadStatus::Downloading;
                                    if let Some(y) = &mut snap.ytdl {
                                        y.stage = Some("Processing complete".to_string());
                                    }
                                }
                            }
                            YtdlStdoutEvent::Destination(path) => {
                                let mut snap = snapshot.write();
                                if let Some(fname) = path.file_name().and_then(|n| n.to_str()) {
                                    snap.filename = fname.to_string();
                                }
                                snap.save_path = path.clone();
                                final_dest = Some(path);
                            }
                        }
                    }
                    Ok(None) => {
                        break child.wait().await?;
                    }
                    Err(e) => {
                        warn!("Error reading yt-dlp stdout: {e}");
                        break child.wait().await?;
                    }
                }
            }
        }
    };

    let _ = stderr_task.await;
    drop(cookie_file);

    // Check if stop was requested right as child exited
    if control.signal.load(Ordering::Acquire) == ControlSignal::Pause as u8 {
        let mut snap = snapshot.write();
        snap.status = DownloadStatus::Paused;
        snap.instant_speed_bps = 0;
        snap.active_connections = 0;
        bail!("__PAUSED__");
    }
    if control.signal.load(Ordering::Acquire) == ControlSignal::Cancel as u8 {
        let mut snap = snapshot.write();
        snap.status = DownloadStatus::Cancelled;
        snap.instant_speed_bps = 0;
        snap.active_connections = 0;
        bail!("__CANCELLED__");
    }

    if !exit_status.success() {
        let tail = stderr_tail.lock();
        let err_msg = tail
            .iter()
            .rev()
            .find(|l| l.contains("ERROR:") || !l.trim().is_empty())
            .cloned()
            .unwrap_or_else(|| format!("yt-dlp exited with status {exit_status}"));
        bail!("{err_msg}");
    }

    let final_path = final_dest.unwrap_or_else(|| snapshot.read().save_path.clone());
    let file_size = std::fs::metadata(&final_path).map(|m| m.len()).unwrap_or(0);
    {
        let mut snap = snapshot.write();
        snap.status = DownloadStatus::Completed;
        snap.save_path = final_path.clone();
        if let Some(fname) = final_path.file_name().and_then(|n| n.to_str()) {
            snap.filename = fname.to_string();
        }
        if file_size > 0 {
            snap.total_bytes = Some(file_size);
            snap.downloaded_bytes = file_size;
            snap.completed_ranges = vec![(0, file_size)];
        }
        snap.instant_speed_bps = 0;
        snap.disk_io_bps = 0;
        snap.eta_secs = Some(0);
        snap.active_connections = 0;
        snap.completed_at = Some(Utc::now());
        if let Some(y) = &mut snap.ytdl {
            y.stage = Some("Completed".to_string());
        }
    }

    Ok(final_path)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_ytdl_urls_without_hijacking_direct_files() {
        assert!(is_ytdl_url("https://www.youtube.com/watch?v=dQw4w9WgXcQ"));
        assert!(is_ytdl_url("https://youtu.be/dQw4w9WgXcQ"));
        assert!(is_ytdl_url("https://music.youtube.com/playlist?list=PL123"));
        assert!(is_ytdl_url("https://vimeo.com/123456789"));
        assert!(is_ytdl_url("https://www.twitch.tv/videos/12345"));
        assert!(is_ytdl_url("https://x.com/user/status/12345"));
        assert!(is_ytdl_url("https://www.tiktok.com/@user/video/12345"));
        assert!(is_ytdl_url("https://soundcloud.com/artist/track"));
        assert!(is_ytdl_url("https://www.bilibili.com/video/BV1xx411c7mD"));
        assert!(is_ytdl_url("https://www.reddit.com/r/rust/comments/abc123/demo/"));

        // Direct files and manifests must NOT match
        assert!(!is_ytdl_url("https://cdn.example.com/archive.zip"));
        assert!(!is_ytdl_url("https://www.youtube.com/static/clip.mp4"));
        assert!(!is_ytdl_url("https://example.com/stream/master.m3u8"));
        assert!(!is_ytdl_url("https://example.com/file.torrent"));
        assert!(!is_ytdl_url("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567"));
    }

    #[test]
    fn resolves_format_presets() {
        assert_eq!(resolve_format_preset("best"), "bestvideo+bestaudio/best");
        assert!(resolve_format_preset("1080p").contains("height<=1080"));
        assert!(resolve_format_preset("720p").contains("height<=720"));
        assert_eq!(resolve_format_preset("137+140"), "137+140");
    }

    #[test]
    fn parses_stdout_progress_postprocess_and_dest() {
        let ev = parse_ytdl_stdout_line(
            "DART_PROG|downloading|1048576|10485760|NA|2097152.5|4|2|10|1|5|My Video | Part 1",
        )
        .unwrap();
        match ev {
            YtdlStdoutEvent::Progress {
                status,
                downloaded,
                total,
                speed_bps,
                eta_secs,
                frag_idx,
                frag_count,
                title,
                playlist_index,
                playlist_total,
            } => {
                assert_eq!(status, "downloading");
                assert_eq!(downloaded, Some(1048576));
                assert_eq!(total, Some(10485760));
                assert_eq!(speed_bps, Some(2097153));
                assert_eq!(eta_secs, Some(4));
                assert_eq!(frag_idx, Some(2));
                assert_eq!(frag_count, Some(10));
                assert_eq!(title.as_deref(), Some("My Video | Part 1"));
                assert_eq!(playlist_index, Some(1));
                assert_eq!(playlist_total, Some(5));
            }
            _ => panic!("Expected Progress"),
        }

        let pp = parse_ytdl_stdout_line("DART_PP|started|Merger").unwrap();
        assert_eq!(
            pp,
            YtdlStdoutEvent::PostProcess {
                status: "started".to_string(),
                processor: Some("Merger".to_string()),
            }
        );

        let dest = parse_ytdl_stdout_line(r"DART_DEST|C:\Users\Elclark\Downloads\demo.mp4").unwrap();
        assert_eq!(
            dest,
            YtdlStdoutEvent::Destination(PathBuf::from(r"C:\Users\Elclark\Downloads\demo.mp4"))
        );
    }

    #[test]
    fn parses_single_video_and_playlist_probe_json() {
        let video_json = r#"{
            "title": "Sample Video",
            "uploader": "Alice",
            "duration": 125.0,
            "extractor_key": "Youtube",
            "ext": "mp4",
            "formats": [
                { "format_id": "137", "ext": "mp4", "height": 1080, "width": 1920, "fps": 60, "vcodec": "avc1", "acodec": "none", "tbr": 4500.0, "filesize": 52428800 },
                { "format_id": "140", "ext": "m4a", "vcodec": "none", "acodec": "mp4a", "tbr": 128.0, "filesize": 2097152 },
                { "format_id": "sb0", "ext": "mhtml", "vcodec": "none", "acodec": "none" }
            ],
            "subtitles": { "en": [], "es": [] },
            "automatic_captions": { "ja": [], "live_chat": [] }
        }"#;
        let probe = parse_ytdl_probe_json(video_json, "https://youtu.be/abc").unwrap();
        assert!(!probe.is_playlist);
        assert_eq!(probe.title, "Sample Video");
        assert_eq!(probe.uploader.as_deref(), Some("Alice"));
        assert_eq!(probe.formats.len(), 2);
        assert_eq!(probe.formats[0].format_id, "137");
        assert!(probe.formats[0].is_video_only);
        assert_eq!(probe.formats[1].format_id, "140");
        assert!(probe.formats[1].is_audio_only);
        assert_eq!(probe.subtitles, vec!["en", "es", "ja"]);

        let pl_json = r#"{
            "_type": "playlist",
            "title": "My Playlist",
            "entries": [
                { "id": "1", "title": "First", "url": "https://youtu.be/1", "duration": 60 },
                { "id": "2", "title": "Second", "url": "https://youtu.be/2", "duration": 90 }
            ]
        }"#;
        let pl = parse_ytdl_probe_json(pl_json, "https://www.youtube.com/playlist?list=123").unwrap();
        assert!(pl.is_playlist);
        assert_eq!(pl.entries.len(), 2);
        assert_eq!(pl.entries[0].index, 1);
        assert_eq!(pl.entries[1].title, "Second");
    }

    #[test]
    fn builds_audio_and_subtitle_args() {
        let opts = YtdlOptions {
            audio_only: true,
            audio_format: Some("flac".to_string()),
            embed_subtitles: true,
            subtitle_langs: Some("en,ja".to_string()),
            write_auto_subs: true,
            embed_thumbnail: true,
            embed_metadata: true,
            is_playlist: true,
            playlist_items: Some("1,3-5".to_string()),
            ..Default::default()
        };
        let args = build_ytdl_download_args(
            "https://www.youtube.com/playlist?list=PL123",
            Path::new(r"C:\Downloads"),
            None,
            &opts,
            &HashMap::new(),
            4,
            Some(500_000),
            &EngineSettings::default(),
            None,
        );
        assert!(args.contains(&"-x".to_string()));
        assert!(args.contains(&"flac".to_string()));
        assert!(args.contains(&"--embed-subs".to_string()));
        assert!(args.contains(&"--write-auto-subs".to_string()));
        assert!(args.contains(&"--embed-thumbnail".to_string()));
        assert!(args.contains(&"--embed-metadata".to_string()));
        assert!(args.contains(&"--yes-playlist".to_string()));
        assert!(args.contains(&"1,3-5".to_string()));
        assert!(args.contains(&"500000".to_string()));
    }

    #[test]
    fn escapes_percent_and_preserves_non_media_dots_in_filename_override() {
        let args = build_ytdl_download_args_with_ffmpeg(
            "https://youtu.be/abc",
            Path::new(r"C:\Downloads"),
            Some("100% Pure Rust v1.2.3.mp4"),
            &YtdlOptions::default(),
            &HashMap::new(),
            4,
            None,
            &EngineSettings::default(),
            None,
            true,
        );
        let o_idx = args.iter().position(|a| a == "-o").unwrap();
        assert_eq!(args[o_idx + 1], "100%% Pure Rust v1.2.3.%(ext)s");

        let args_no_ext = build_ytdl_download_args_with_ffmpeg(
            "https://youtu.be/abc",
            Path::new(r"C:\Downloads"),
            Some("release v1.2.3"),
            &YtdlOptions::default(),
            &HashMap::new(),
            4,
            None,
            &EngineSettings::default(),
            None,
            true,
        );
        let o_idx = args_no_ext.iter().position(|a| a == "-o").unwrap();
        assert_eq!(args_no_ext[o_idx + 1], "release v1.2.3.%(ext)s");
    }

    #[test]
    fn handles_missing_ffmpeg_and_subtitle_merge_format() {
        let no_ff = build_ytdl_download_args_with_ffmpeg(
            "https://youtu.be/abc",
            Path::new(r"C:\Downloads"),
            None,
            &YtdlOptions::default(),
            &HashMap::new(),
            4,
            None,
            &EngineSettings::default(),
            None,
            false,
        );
        let f_idx = no_ff.iter().position(|a| a == "-f").unwrap();
        assert_eq!(no_ff[f_idx + 1], "best");
        assert!(!no_ff.contains(&"--merge-output-format".to_string()));

        let no_ff_preset = build_ytdl_download_args_with_ffmpeg(
            "https://youtu.be/abc",
            Path::new(r"C:\Downloads"),
            None,
            &YtdlOptions {
                format_selector: Some("1080p".to_string()),
                ..Default::default()
            },
            &HashMap::new(),
            4,
            None,
            &EngineSettings::default(),
            None,
            false,
        );
        let f_idx = no_ff_preset.iter().position(|a| a == "-f").unwrap();
        assert_eq!(no_ff_preset[f_idx + 1], "best[height<=1080]/best");

        let with_subs = build_ytdl_download_args_with_ffmpeg(
            "https://youtu.be/abc",
            Path::new(r"C:\Downloads"),
            None,
            &YtdlOptions {
                embed_subtitles: true,
                ..Default::default()
            },
            &HashMap::new(),
            4,
            None,
            &EngineSettings::default(),
            None,
            true,
        );
        assert!(!with_subs.contains(&"--merge-output-format".to_string()));

        let with_ff = build_ytdl_download_args_with_ffmpeg(
            "https://youtu.be/abc",
            Path::new(r"C:\Downloads"),
            None,
            &YtdlOptions::default(),
            &HashMap::new(),
            4,
            None,
            &EngineSettings::default(),
            None,
            true,
        );
        assert!(with_ff.contains(&"--merge-output-format".to_string()));
    }

    #[test]
    fn formats_and_sanitizes_netscape_cookies() {
        let ip = format_netscape_cookies("http://127.0.0.1:8080/watch", "sid=abc; ok=1").unwrap();
        assert!(ip.contains("127.0.0.1\tFALSE\t/\tFALSE\t2147483647\tsid\tabc\n"));
        assert!(!ip.contains(".127.0.0.1"));

        let ipv6 = format_netscape_cookies("http://[::1]:8080/watch", "sid=abc").unwrap();
        assert!(ipv6.contains("::1\tFALSE\t/\tFALSE\t2147483647\tsid\tabc\n"));

        let www = format_netscape_cookies(
            "https://www.youtube.com/watch?v=1",
            "a=1; bad\rname=2; evil=3\n4; tab=5\t6; good=ok",
        )
        .unwrap();
        assert!(www.contains(".youtube.com\tTRUE\t/\tTRUE\t2147483647\ta\t1\n"));
        assert!(www.contains(".youtube.com\tTRUE\t/\tTRUE\t2147483647\tgood\tok\n"));
        assert!(!www.contains("bad"));
        assert!(!www.contains("evil"));
        assert!(!www.contains("tab="));
    }

    #[test]
    fn parses_sha256sums() {
        let sums = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa  yt-dlp\n\
                    bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb *yt-dlp.exe\n";
        assert_eq!(
            parse_sha256sums(sums, "yt-dlp.exe").as_deref(),
            Some("bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb")
        );
        assert!(parse_sha256sums(sums, "missing.exe").is_none());
    }
}
