use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::PathBuf;
use uuid::Uuid;

pub type DownloadId = Uuid;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DownloadKind {
    Http,
    Hls,
    Dash,
    Torrent,
    Ytdl,
}

impl Default for DownloadKind {
    fn default() -> Self {
        Self::Http
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DownloadStatus {
    Queued,
    Probing,
    Downloading,
    Paused,
    Muxing,
    Seeding,
    Completed,
    Failed(String),
    Cancelled,
}

impl DownloadStatus {
    pub fn is_active(&self) -> bool {
        matches!(
            self,
            Self::Probing | Self::Downloading | Self::Muxing | Self::Seeding
        )
    }

    pub fn is_downloading(&self) -> bool {
        matches!(self, Self::Probing | Self::Downloading | Self::Muxing)
    }

    pub fn is_terminal(&self) -> bool {
        matches!(self, Self::Completed | Self::Cancelled)
    }

    pub fn label(&self) -> &str {
        match self {
            Self::Queued => "Queued",
            Self::Probing => "Probing",
            Self::Downloading => "Downloading",
            Self::Paused => "Paused",
            Self::Muxing => "Muxing",
            Self::Seeding => "Seeding",
            Self::Completed => "Completed",
            Self::Failed(_) => "Failed",
            Self::Cancelled => "Cancelled",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WorkerState {
    Connecting,
    Downloading,
    Stealing,
    Throttled,
    Retrying,
    Done,
}

impl WorkerState {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Connecting => "Connecting",
            Self::Downloading => "Downloading",
            Self::Stealing => "Stealing",
            Self::Throttled => "Throttled",
            Self::Retrying => "Retrying",
            Self::Done => "Done",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChecksumStatus {
    Verifying,
    Verified { algorithm: String, digest: String },
    Mismatch { algorithm: String, expected: String, actual: String },
    Error(String),
}

#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, Default)]
pub enum SeedingPolicy {
    /// Automatically pause and mark Completed once all selected files are verified (default).
    #[default]
    PauseOnComplete,
    /// Keep seeding indefinitely until manually paused or stopped.
    KeepSeeding,
    /// Seed until share ratio (`uploaded / downloaded`) reaches the target, then auto-pause.
    SeedToRatio(f64),
}

impl SeedingPolicy {
    pub fn label(&self) -> String {
        match self {
            Self::PauseOnComplete => "Pause on complete".to_string(),
            Self::KeepSeeding => "Keep seeding".to_string(),
            Self::SeedToRatio(ratio) => format!("Seed to ratio ({ratio:.2}x)"),
        }
    }

    pub fn target_ratio(&self) -> Option<f64> {
        match self {
            Self::SeedToRatio(r) => Some(*r),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TorrentFileInfo {
    pub index: usize,
    pub path: String,
    pub length: u64,
    #[serde(default)]
    pub downloaded_bytes: u64,
    #[serde(default = "default_true")]
    pub selected: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TorrentPeerInfo {
    /// Remote peer socket address (`IP:port`).
    pub addr: String,
    /// Peer lifecycle state (`"live"`, `"connecting"`, `"queued"`, `"dead"`, `"not needed"`).
    pub state: String,
    /// Active transport protocol (`"tcp"`, `"uTP"`, `"socks"`), if live.
    #[serde(default)]
    pub transport: Option<String>,
    /// Peer client name & version from extended handshake, if available.
    #[serde(default)]
    pub client_name: Option<String>,
    /// Cumulative bytes downloaded from this peer.
    #[serde(default)]
    pub fetched_bytes: u64,
    /// Cumulative bytes uploaded to this peer.
    #[serde(default)]
    pub uploaded_bytes: u64,
    /// Current download throughput from this peer in bytes/sec.
    #[serde(default)]
    pub down_speed_bps: u64,
    /// Current upload throughput to this peer in bytes/sec.
    #[serde(default)]
    pub up_speed_bps: u64,
    /// Verified pieces downloaded from this peer.
    #[serde(default)]
    pub pieces: u32,
    /// Total connections (outgoing + incoming) established with this peer.
    #[serde(default)]
    pub connections: u32,
    /// Total connection/protocol errors recorded for this peer.
    #[serde(default)]
    pub errors: u32,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TorrentInfo {
    pub info_hash: String,
    #[serde(default)]
    pub upload_speed_bps: u64,
    #[serde(default)]
    pub uploaded_bytes: u64,
    #[serde(default)]
    pub share_ratio: f64,
    #[serde(default)]
    pub peers_connected: u32,
    #[serde(default)]
    pub peers_total: u32,
    #[serde(default)]
    pub seeders: u32,
    #[serde(default)]
    pub total_pieces: u32,
    #[serde(default)]
    pub completed_pieces: u32,
    #[serde(default)]
    pub piece_length: u32,
    #[serde(default)]
    pub is_private: bool,
    #[serde(default)]
    pub metadata_resolved: bool,
    #[serde(default)]
    pub output_folder: Option<PathBuf>,
    #[serde(default)]
    pub selected_files: Option<Vec<usize>>,
    #[serde(default)]
    pub seeding_policy_override: Option<SeedingPolicy>,
    #[serde(default)]
    pub upload_speed_limit_bps: Option<u64>,
    #[serde(default)]
    pub files: Vec<TorrentFileInfo>,
    #[serde(skip)]
    pub peers: Vec<TorrentPeerInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TorrentProbe {
    pub source: String,
    pub info_hash: String,
    pub name: String,
    pub total_bytes: u64,
    pub piece_length: u32,
    pub total_pieces: u32,
    pub is_private: bool,
    pub trackers: Vec<String>,
    pub files: Vec<TorrentFileInfo>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct YtdlOptions {
    /// yt-dlp format selector (`-f`), e.g. `bestvideo+bestaudio/best`, `bestvideo[height<=1080]+bestaudio/best`, or `137+140`.
    #[serde(default)]
    pub format_selector: Option<String>,
    /// Extract audio track only (`-x`).
    #[serde(default)]
    pub audio_only: bool,
    /// Target audio format when `audio_only` is true (`mp3`, `m4a`, `opus`, `flac`, `wav`).
    #[serde(default)]
    pub audio_format: Option<String>,
    /// Download and embed subtitles (`--embed-subs`).
    #[serde(default)]
    pub embed_subtitles: bool,
    /// Subtitle language selector (`--sub-langs`), e.g. `en.*,en` or `all`.
    #[serde(default)]
    pub subtitle_langs: Option<String>,
    /// Include auto-generated captions when downloading subtitles (`--write-auto-subs`).
    #[serde(default)]
    pub write_auto_subs: bool,
    /// Embed thumbnail into media container (`--embed-thumbnail`).
    #[serde(default)]
    pub embed_thumbnail: bool,
    /// Embed metadata tags (`--embed-metadata`).
    #[serde(default)]
    pub embed_metadata: bool,
    /// Playlist item selection (`--playlist-items`), e.g. `"1,3,5-7"`.
    #[serde(default)]
    pub playlist_items: Option<String>,
    /// Whether the target should be downloaded as a playlist (false passes `--no-playlist`).
    #[serde(default)]
    pub is_playlist: bool,
    /// Optional yt-dlp output template (`-o`), relative to `save_dir`.
    #[serde(default)]
    pub output_template: Option<String>,
    /// Browser name for `--cookies-from-browser` (`chrome`, `edge`, `brave`, `firefox`, etc.).
    #[serde(default)]
    pub cookies_from_browser: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct YtdlFormatInfo {
    pub format_id: String,
    pub ext: String,
    #[serde(default)]
    pub resolution: Option<String>,
    #[serde(default)]
    pub height: Option<u32>,
    #[serde(default)]
    pub fps: Option<f64>,
    #[serde(default)]
    pub vcodec: Option<String>,
    #[serde(default)]
    pub acodec: Option<String>,
    #[serde(default)]
    pub filesize: Option<u64>,
    #[serde(default)]
    pub tbr: Option<f64>,
    #[serde(default)]
    pub format_note: Option<String>,
    #[serde(default)]
    pub is_video_only: bool,
    #[serde(default)]
    pub is_audio_only: bool,
    #[serde(default)]
    pub label: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct YtdlPlaylistEntry {
    pub index: usize,
    pub id: String,
    pub title: String,
    pub url: String,
    #[serde(default)]
    pub duration_secs: Option<f64>,
    #[serde(default)]
    pub uploader: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct YtdlProbe {
    pub url: String,
    pub title: String,
    #[serde(default)]
    pub uploader: Option<String>,
    #[serde(default)]
    pub duration_secs: Option<f64>,
    #[serde(default)]
    pub thumbnail: Option<String>,
    #[serde(default)]
    pub extractor: Option<String>,
    #[serde(default)]
    pub is_playlist: bool,
    #[serde(default)]
    pub formats: Vec<YtdlFormatInfo>,
    #[serde(default)]
    pub subtitles: Vec<String>,
    #[serde(default)]
    pub entries: Vec<YtdlPlaylistEntry>,
    pub suggested_filename: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct YtdlInfo {
    #[serde(default)]
    pub options: YtdlOptions,
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub extractor: Option<String>,
    #[serde(default)]
    pub playlist_index: Option<usize>,
    #[serde(default)]
    pub playlist_total: Option<usize>,
    #[serde(default)]
    pub current_item_title: Option<String>,
    #[serde(default)]
    pub stage: Option<String>,
    #[serde(default)]
    pub ytdlp_version: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DownloadRequest {
    pub url: String,
    #[serde(default)]
    pub headers: HashMap<String, String>,
    pub filename: Option<String>,
    pub save_dir: PathBuf,
    #[serde(default = "default_max_connections")]
    pub max_connections: u8,
    pub speed_limit_bps: Option<u64>,
    pub expected_checksum: Option<String>,
    #[serde(default = "default_true")]
    pub auto_start: bool,
    pub kind: Option<DownloadKind>,
    pub selected_variant: Option<String>,
    #[serde(default)]
    pub selected_files: Option<Vec<usize>>,
    #[serde(default)]
    pub seeding_policy: Option<SeedingPolicy>,
    #[serde(default)]
    pub upload_speed_limit_bps: Option<u64>,
    #[serde(default)]
    pub known_total_bytes: Option<u64>,
    #[serde(default)]
    pub known_accept_ranges: Option<bool>,
    #[serde(default)]
    pub known_etag: Option<String>,
    #[serde(default)]
    pub known_last_modified: Option<String>,
    #[serde(default)]
    pub ytdl: Option<YtdlOptions>,
}

fn default_max_connections() -> u8 {
    8
}

fn default_true() -> bool {
    true
}

impl DownloadRequest {
    pub fn new(url: impl Into<String>, save_dir: PathBuf) -> Self {
        Self {
            url: url.into(),
            headers: HashMap::new(),
            filename: None,
            save_dir,
            max_connections: 8,
            speed_limit_bps: None,
            expected_checksum: None,
            auto_start: true,
            kind: None,
            selected_variant: None,
            selected_files: None,
            seeding_policy: None,
            upload_speed_limit_bps: None,
            known_total_bytes: None,
            known_accept_ranges: None,
            known_etag: None,
            known_last_modified: None,
            ytdl: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkerSnapshot {
    pub id: u32,
    pub start: u64,
    pub current: u64,
    pub end: u64,
    pub speed_bps: u64,
    pub state: WorkerState,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ServerInfo {
    #[serde(default)]
    pub ip: Option<String>,
    #[serde(default)]
    pub is_ipv6: Option<bool>,
    #[serde(default)]
    pub rtt_ms: Option<u64>,
    #[serde(default)]
    pub http_ttfb_ms: Option<u64>,
    #[serde(default)]
    pub cdn: Option<String>,
    #[serde(default)]
    pub pop_code: Option<String>,
    #[serde(default)]
    pub location: Option<String>,
}

fn format_ms_value(ms: u64) -> String {
    if ms == 0 {
        "<1 ms".to_string()
    } else {
        format!("{ms} ms")
    }
}

impl ServerInfo {
    pub fn is_empty(&self) -> bool {
        self.ip.is_none()
            && self.rtt_ms.is_none()
            && self.http_ttfb_ms.is_none()
            && self.cdn.is_none()
            && self.pop_code.is_none()
            && self.location.is_none()
    }

    pub fn effective_rtt_ms(&self) -> Option<u64> {
        self.rtt_ms.or(self.http_ttfb_ms)
    }

    pub fn format_rtt(&self) -> Option<String> {
        if let Some(rtt) = self.rtt_ms {
            Some(format_ms_value(rtt))
        } else {
            self.http_ttfb_ms
                .map(|ttfb| format!("~{} (TTFB)", format_ms_value(ttfb)))
        }
    }

    pub fn format_rtt_detailed(&self) -> Option<String> {
        match (self.rtt_ms, self.http_ttfb_ms) {
            (Some(rtt), Some(ttfb)) => Some(format!(
                "{} (TCP) • {} (TTFB)",
                format_ms_value(rtt),
                format_ms_value(ttfb)
            )),
            (Some(rtt), None) => Some(format!("{} (TCP)", format_ms_value(rtt))),
            (None, Some(ttfb)) => Some(format!("{} (TTFB)", format_ms_value(ttfb))),
            (None, None) => None,
        }
    }

    pub fn location_label(&self) -> Option<String> {
        match (self.location.as_deref(), self.pop_code.as_deref()) {
            (Some(loc), Some(code)) => Some(format!("{loc} ({code})")),
            (None, Some(code)) => Some(code.to_string()),
            (Some(loc), None) => Some(loc.to_string()),
            (None, None) => None,
        }
    }

    pub fn compact_badge(&self) -> Option<String> {
        let place = self
            .pop_code
            .as_deref()
            .or(self.location.as_deref())
            .or(self.cdn.as_deref());
        let rtt = self.effective_rtt_ms().map(format_ms_value);
        match (place, rtt) {
            (Some(p), Some(r)) => Some(format!("{p} · {r}")),
            (Some(p), None) => Some(p.to_string()),
            (None, Some(r)) => Some(r),
            (None, None) => None,
        }
    }

    pub fn summary(&self) -> Option<String> {
        let mut parts = Vec::new();
        let loc_cdn = match (self.location_label(), self.cdn.as_deref()) {
            (Some(loc), Some(cdn)) => Some(format!("{loc} · {cdn}")),
            (Some(loc), None) => Some(loc),
            (None, Some(cdn)) => Some(cdn.to_string()),
            (None, None) => None,
        };
        if let Some(lc) = loc_cdn {
            parts.push(lc);
        }
        if let Some(rtt) = self.format_rtt() {
            parts.push(rtt);
        }
        if let Some(ip) = self.ip.as_deref() {
            parts.push(ip.to_string());
        }
        if parts.is_empty() {
            None
        } else {
            Some(parts.join(" • "))
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DownloadSnapshot {
    pub id: DownloadId,
    pub kind: DownloadKind,
    pub filename: String,
    #[serde(default)]
    pub explicit_filename: bool,
    pub url: String,
    pub final_url: Option<String>,
    pub save_dir: PathBuf,
    pub save_path: PathBuf,
    pub status: DownloadStatus,
    pub total_bytes: Option<u64>,
    pub downloaded_bytes: u64,
    pub instant_speed_bps: u64,
    pub avg_speed_bps: u64,
    #[serde(default)]
    pub disk_io_bps: u64,
    pub eta_secs: Option<u64>,
    pub resumable: bool,
    pub active_connections: u8,
    pub target_connections: u8,
    pub max_connections: u8,
    pub speed_limit_bps: Option<u64>,
    pub completed_ranges: Vec<(u64, u64)>,
    pub workers: Vec<WorkerSnapshot>,
    pub speed_history: Vec<u64>,
    pub checksum_result: Option<ChecksumStatus>,
    pub expected_checksum: Option<String>,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub headers: HashMap<String, String>,
    pub selected_variant: Option<String>,
    pub segments_total: Option<usize>,
    pub segments_done: Option<usize>,
    #[serde(default)]
    pub server_info: Option<ServerInfo>,
    #[serde(default)]
    pub torrent: Option<TorrentInfo>,
    #[serde(default)]
    pub ytdl: Option<YtdlInfo>,
    pub created_at: DateTime<Utc>,
    pub completed_at: Option<DateTime<Utc>>,
}

impl DownloadSnapshot {
    /// Formats `completed_at` in the user's local timezone as a compact label
    /// (`Today, 13:30`, `Yesterday, 21:04`, or `Dec 12, 09:15`).
    pub fn completed_at_local_label(&self) -> Option<String> {
        let done_utc = self.completed_at?;
        let now_local = chrono::Local::now();
        Some(format_local_timestamp(done_utc.with_timezone(&chrono::Local), now_local))
    }
}

fn format_local_timestamp(
    ts: chrono::DateTime<chrono::Local>,
    now: chrono::DateTime<chrono::Local>,
) -> String {
    let ts_date = ts.date_naive();
    let now_date = now.date_naive();
    if ts_date == now_date {
        format!("Today, {}", ts.format("%H:%M"))
    } else if now_date.pred_opt() == Some(ts_date) {
        format!("Yesterday, {}", ts.format("%H:%M"))
    } else {
        ts.format("%b %d, %H:%M").to_string()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum UserAgentMode {
    #[default]
    Auto,
    #[serde(alias = "BoltDm")]
    Dart,
    Chrome,
}

impl UserAgentMode {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Auto => "Auto (Smart Fallback)",
            Self::Dart => "Dart/0.1",
            Self::Chrome => "Chrome Desktop",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum UpdateChannel {
    #[default]
    Stable,
    Dev,
}

impl UpdateChannel {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Stable => "Stable",
            Self::Dev => "Dev (Rolling)",
        }
    }

    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Stable => "stable",
            Self::Dev => "dev",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EngineSettings {
    pub default_save_dir: PathBuf,
    pub max_concurrent_downloads: usize,
    pub default_max_connections: u8,
    pub global_speed_limit_bps: Option<u64>,
    pub auto_open_progress_dialog: bool,
    pub minimize_to_tray: bool,
    pub dark_mode: bool,
    #[serde(default)]
    pub auto_close_progress_dialog: bool,
    #[serde(default = "default_true")]
    pub confirm_delete_file: bool,
    #[serde(default = "default_true")]
    pub enable_dual_stack: bool,
    #[serde(default)]
    pub proxy_url: Option<String>,
    #[serde(default)]
    pub user_agent_mode: UserAgentMode,
    #[serde(default = "default_timeout_secs")]
    pub connect_timeout_secs: u64,
    #[serde(default = "default_max_retries")]
    pub max_retries_per_worker: u32,
    #[serde(default = "default_http_write_cache_mb")]
    pub http_write_cache_mb: u32,
    #[serde(default)]
    pub overwrite_existing: bool,
    #[serde(default = "default_true")]
    pub auto_verify_checksum: bool,
    #[serde(default = "default_true")]
    pub auto_check_updates: bool,
    #[serde(default)]
    pub update_channel: UpdateChannel,
    #[serde(default)]
    pub torrent_seeding_policy: SeedingPolicy,
    #[serde(default)]
    pub torrent_download_limit_bps: Option<u64>,
    #[serde(default)]
    pub torrent_upload_limit_bps: Option<u64>,
    #[serde(default = "default_true")]
    pub torrent_enable_dht: bool,
    #[serde(default = "default_true")]
    pub torrent_enable_utp: bool,
    #[serde(default)]
    pub torrent_listen_port: u16,
    #[serde(default = "default_torrent_write_cache_mb")]
    pub torrent_write_cache_mb: u32,
    #[serde(default = "default_torrent_max_peers")]
    pub torrent_max_peers: u32,
    #[serde(default = "default_true")]
    pub torrent_enable_upnp: bool,
    #[serde(default)]
    pub ytdl_path: Option<String>,
    #[serde(default)]
    pub ytdl_default_format: Option<String>,
    #[serde(default)]
    pub ytdl_cookies_from_browser: Option<String>,
    #[serde(default = "default_true")]
    pub ytdl_embed_metadata: bool,
}

fn default_timeout_secs() -> u64 {
    15
}

fn default_max_retries() -> u32 {
    5
}

fn default_http_write_cache_mb() -> u32 {
    64
}

fn default_torrent_write_cache_mb() -> u32 {
    64
}

fn default_torrent_max_peers() -> u32 {
    200
}

impl Default for EngineSettings {
    fn default() -> Self {
        let downloads_dir = dirs::download_dir()
            .or_else(|| dirs::home_dir().map(|h| h.join("Downloads")))
            .unwrap_or_else(|| PathBuf::from("."));
        Self {
            default_save_dir: downloads_dir,
            max_concurrent_downloads: 3,
            default_max_connections: 8,
            global_speed_limit_bps: None,
            auto_open_progress_dialog: true,
            minimize_to_tray: true,
            dark_mode: true,
            auto_close_progress_dialog: false,
            confirm_delete_file: true,
            enable_dual_stack: true,
            proxy_url: None,
            user_agent_mode: UserAgentMode::Auto,
            connect_timeout_secs: 15,
            max_retries_per_worker: 5,
            http_write_cache_mb: default_http_write_cache_mb(),
            overwrite_existing: false,
            auto_verify_checksum: true,
            auto_check_updates: true,
            update_channel: default_update_channel(),
            torrent_seeding_policy: SeedingPolicy::PauseOnComplete,
            torrent_download_limit_bps: None,
            torrent_upload_limit_bps: None,
            torrent_enable_dht: true,
            torrent_enable_utp: true,
            torrent_listen_port: 0,
            torrent_write_cache_mb: default_torrent_write_cache_mb(),
            torrent_max_peers: default_torrent_max_peers(),
            torrent_enable_upnp: true,
            ytdl_path: None,
            ytdl_default_format: None,
            ytdl_cookies_from_browser: None,
            ytdl_embed_metadata: true,
        }
    }
}

fn default_update_channel() -> UpdateChannel {
    if option_env!("DART_BUILD_CHANNEL") == Some("dev") {
        UpdateChannel::Dev
    } else {
        UpdateChannel::Stable
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProbeResult {
    pub final_url: String,
    pub filename: String,
    pub total_size: Option<u64>,
    pub supports_range: bool,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub content_type: Option<String>,
    pub http1_supported: bool,
    pub effective_user_agent: String,
    #[serde(default)]
    pub resolved_addrs: Vec<std::net::SocketAddr>,
    #[serde(default)]
    pub server_info: Option<ServerInfo>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamVariant {
    pub id: String,
    pub label: String,
    pub bandwidth: Option<u64>,
    pub resolution: Option<String>,
    pub codecs: Option<String>,
    pub url: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StreamProbe {
    pub kind: DownloadKind,
    pub url: String,
    pub suggested_filename: String,
    pub variants: Vec<StreamVariant>,
    pub is_live: bool,
}

/// Adaptive dual-timescale telemetry estimator for smooth speed, steady session
/// averages, disk I/O rate, and hysteresis-stabilized ETA predictions.
#[derive(Debug, Clone)]
pub struct SmartTelemetry {
    fast_ewma: f64,
    eta_ewma: f64,
    avg_ewma: f64,
    disk_ewma: f64,
    active_secs: f64,
    integrated_bytes: f64,
    stalled_secs: f64,
    eta_step_accum: f64,
    last_eta: Option<u64>,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct TelemetrySample {
    pub instant_bps: u64,
    pub avg_bps: u64,
    pub disk_io_bps: u64,
    pub eta_secs: Option<u64>,
}

impl Default for SmartTelemetry {
    fn default() -> Self {
        Self::new()
    }
}

impl SmartTelemetry {
    pub fn new() -> Self {
        Self {
            fast_ewma: 0.0,
            eta_ewma: 0.0,
            avg_ewma: 0.0,
            disk_ewma: 0.0,
            active_secs: 0.0,
            integrated_bytes: 0.0,
            stalled_secs: 0.0,
            eta_step_accum: 0.0,
            last_eta: None,
        }
    }

    pub fn update(
        &mut self,
        dt_secs: f64,
        raw_speed_bps: u64,
        remaining_bytes: Option<u64>,
        disk_delta_bytes: u64,
    ) -> TelemetrySample {
        let dt = dt_secs.clamp(0.01, 5.0);
        let raw = raw_speed_bps as f64;

        // Time-constant alpha = 1 - exp(-dt / tau)
        let alpha_fast = 1.0 - (-dt / 1.5).exp();
        let alpha_eta = 1.0 - (-dt / 15.0).exp();
        let alpha_disk = 1.0 - (-dt / 1.5).exp();

        if self.active_secs == 0.0 && raw > 0.0 {
            self.fast_ewma = raw;
            self.eta_ewma = raw;
            self.avg_ewma = raw;
        } else {
            self.fast_ewma += alpha_fast * (raw - self.fast_ewma);
            self.eta_ewma += alpha_eta * (raw - self.eta_ewma);
        }

        let raw_disk = disk_delta_bytes as f64 / dt;
        if self.active_secs == 0.0 && raw_disk > 0.0 {
            self.disk_ewma = raw_disk;
        } else {
            self.disk_ewma += alpha_disk * (raw_disk - self.disk_ewma);
        }

        // Only accumulate active transfer time once data actually starts flowing
        // so probe/connect latency does not dilute average speed on short files.
        if self.active_secs > 0.0 || raw > 0.0 {
            self.active_secs += dt;
            self.integrated_bytes += raw * dt;
            self.avg_ewma = self.integrated_bytes / self.active_secs.max(0.1);
        }

        if raw_speed_bps < 512 {
            self.stalled_secs += dt;
        } else {
            self.stalled_secs = 0.0;
        }

        let instant_bps = self.fast_ewma.max(0.0).round() as u64;
        let avg_bps = self.avg_ewma.max(0.0).round() as u64;
        let disk_io_bps = self.disk_ewma.max(0.0).round() as u64;

        let eta_secs = match remaining_bytes {
            Some(0) => {
                self.last_eta = Some(0);
                Some(0)
            }
            Some(rem) => {
                if self.stalled_secs >= 5.0 {
                    self.last_eta = None;
                    None
                } else {
                    let basis = if self.active_secs >= 3.0 && self.eta_ewma > 512.0 {
                        0.7 * self.eta_ewma + 0.3 * self.avg_ewma
                    } else if self.fast_ewma > 512.0 {
                        self.fast_ewma
                    } else {
                        self.eta_ewma
                    };
                    if basis > 512.0 {
                        let raw_eta = (rem as f64 / basis).round().max(1.0) as u64;
                        let smoothed = match self.last_eta {
                            Some(prev) if prev > 0 => {
                                let tol = (prev / 33).max(2); // ~3% hysteresis band
                                if raw_eta.abs_diff(prev) <= tol {
                                    // Drift gently by at most 1s per elapsed second so countdown stays natural
                                    self.eta_step_accum += dt;
                                    if raw_eta < prev && self.eta_step_accum >= 1.0 {
                                        self.eta_step_accum -= 1.0;
                                        prev - 1
                                    } else {
                                        prev
                                    }
                                } else {
                                    // Blend large jumps toward new estimate (time-scaled so 50ms & 250ms loops behave consistently)
                                    self.eta_step_accum = 0.0;
                                    let blend = 1.0 - (-dt / 1.5).exp();
                                    let blended = prev as f64 + blend * (raw_eta as f64 - prev as f64);
                                    blended.round().max(1.0) as u64
                                }
                            }
                            _ => raw_eta,
                        };
                        self.last_eta = Some(smoothed);
                        Some(smoothed)
                    } else {
                        self.last_eta
                    }
                }
            }
            None => None,
        };

        TelemetrySample {
            instant_bps,
            avg_bps,
            disk_io_bps,
            eta_secs,
        }
    }
}

#[cfg(test)]
mod telemetry_tests {
    use super::*;

    #[test]
    fn smart_telemetry_smooths_eta_and_detects_stall() {
        let mut t = SmartTelemetry::new();
        // Steady 10 MB/s with 100 MB remaining -> ~10s ETA
        let s1 = t.update(1.0, 10_000_000, Some(100_000_000), 10_000_000);
        assert_eq!(s1.eta_secs, Some(10));
        assert_eq!(s1.disk_io_bps, 10_000_000);

        // Brief dip to 1 MB/s for 0.25s should NOT whip ETA to 100s
        let s2 = t.update(0.25, 1_000_000, Some(99_750_000), 0);
        assert!(
            s2.eta_secs.unwrap() <= 15,
            "ETA jumped too far on brief dip: {:?}",
            s2.eta_secs
        );

        // Sustained 5+ second stall clears ETA to None
        let mut stalled = s2;
        for _ in 0..25 {
            stalled = t.update(0.25, 0, Some(99_750_000), 0);
        }
        assert_eq!(stalled.eta_secs, None);
    }

    #[test]
    fn smart_telemetry_avg_speed_not_diluted_by_connect_wait() {
        let mut t = SmartTelemetry::new();
        // 2 seconds of 0-byte connect/probe wait
        for _ in 0..8 {
            let s = t.update(0.25, 0, Some(4_800_000), 0);
            assert_eq!(s.avg_bps, 0);
        }
        // 4 seconds of 1.2 MB/s transfer
        let mut last = TelemetrySample::default();
        for _ in 0..16 {
            last = t.update(0.25, 1_200_000, Some(1_000_000), 300_000);
        }
        assert!(
            (1_150_000..=1_250_000).contains(&last.avg_bps),
            "expected ~1.2 MB/s avg, got {}",
            last.avg_bps
        );
    }

    #[test]
    fn formats_local_completion_timestamp_labels() {
        let now = chrono::Local::now();
        assert!(format_local_timestamp(now, now).starts_with("Today, "));
        let yesterday = now - chrono::Duration::days(1);
        assert!(format_local_timestamp(yesterday, now).starts_with("Yesterday, "));
        let older = now - chrono::Duration::days(10);
        let label = format_local_timestamp(older, now);
        assert!(!label.starts_with("Today") && !label.starts_with("Yesterday"));
        assert!(label.contains(", "));
    }
}
