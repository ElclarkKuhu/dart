use crate::http::{build_header_map, build_worker_client, sanitize_filename};
use crate::scheduler::{ActiveControl, ControlSignal};
use crate::storage::ensure_free_disk_space;
use crate::stream::detect_stream_kind;
use crate::types::{
    DownloadId, DownloadKind, DownloadSnapshot, DownloadStatus, EngineSettings, SeedingPolicy,
    TorrentFileInfo, TorrentInfo, TorrentProbe,
};
use anyhow::{Context, Result, anyhow, bail};
use bytes::Bytes;
use chrono::Utc;
use librqbit::api::TorrentIdOrHash;
use librqbit::dht::{DhtPersistenceConfig, Id20};
use librqbit::limits::LimitsConfig;
use librqbit::storage::filesystem::{FilesystemStorage, FilesystemStorageFactory};
use librqbit::storage::{BoxStorageFactory, StorageFactory, StorageFactoryExt, TorrentStorage};
use librqbit::{
    AddTorrent, AddTorrentOptions, AddTorrentResponse, Api, ConnectionOptions, DhtSessionConfig,
    ListenerMode, ListenerOptions, Magnet, ManagedTorrent, ManagedTorrentShared, Session,
    SessionOptions, SessionPersistenceConfig, TorrentMetadata, TorrentStatsState,
};
use parking_lot::RwLock;
use percent_encoding::percent_decode_str;
use std::any::TypeId;
use std::collections::{HashMap, HashSet};
use std::io::IoSlice;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::num::NonZeroU32;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex as AsyncMutex;
use tracing::{debug, info, warn};
use url::Url;

const MAGNET_PROBE_TIMEOUT_SECS: u64 = 45;
const POLL_INTERVAL_MS: u64 = 250;
const PERSIST_INTERVAL_SECS: u64 = 5;

/// Returns `true` if `input` is a BitTorrent `magnet:` URI.
pub fn is_magnet_uri(input: &str) -> bool {
    let trimmed = input.trim();
    if trimmed.len() < 7 {
        return false;
    }
    trimmed[..7].eq_ignore_ascii_case("magnet:")
}

/// Extracts the 40-char lowercase hex BTv1 infohash from a `magnet:` URI if present.
pub fn extract_magnet_info_hash(input: &str) -> Option<String> {
    if !is_magnet_uri(input) {
        return None;
    }
    Magnet::parse(input.trim())
        .ok()
        .and_then(|m| m.as_id20())
        .map(|id| id.as_string())
}

/// If `source` points to a local `.torrent` file path (raw path or `file://` URL),
/// returns its resolved `PathBuf`.
pub fn parse_local_torrent_path(source: &str) -> Option<PathBuf> {
    let trimmed = source.trim().trim_matches('"');
    if trimmed.is_empty() || is_magnet_uri(trimmed) {
        return None;
    }
    if trimmed.len() >= 7 && trimmed[..7].eq_ignore_ascii_case("file://") {
        if let Ok(parsed) = Url::parse(trimmed) {
            if let Ok(path) = parsed.to_file_path() {
                if has_torrent_extension(&path) {
                    return Some(path);
                }
            }
        }
        return None;
    }
    // Reject HTTP(S) or other network URLs
    if trimmed.contains("://") {
        return None;
    }
    let path = PathBuf::from(trimmed);
    if has_torrent_extension(&path) {
        Some(path)
    } else {
        None
    }
}

fn has_torrent_extension(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("torrent"))
}

/// Returns `true` if `input` is a magnet link, a local `.torrent` file path,
/// an HTTP(S) `.torrent` URL, or has a BitTorrent MIME content-type.
pub fn is_torrent_source(input: &str, content_type: Option<&str>) -> bool {
    let trimmed = input.trim();
    if is_magnet_uri(trimmed) {
        return true;
    }
    if let Some(ct) = content_type {
        let lower = ct.to_ascii_lowercase();
        if lower.contains("application/x-bittorrent") || lower.contains("application/bittorrent") {
            return true;
        }
    }
    if parse_local_torrent_path(trimmed).is_some() {
        return true;
    }
    if let Ok(parsed) = Url::parse(trimmed) {
        if matches!(parsed.scheme(), "http" | "https") {
            let lower_path = parsed.path().to_ascii_lowercase();
            if lower_path.ends_with(".torrent") {
                return true;
            }
        }
    }
    false
}

/// Unified download kind detector covering BitTorrent, HLS, DASH, and HTTP.
pub fn detect_download_kind(url: &str, content_type: Option<&str>) -> DownloadKind {
    if is_torrent_source(url, content_type) {
        return DownloadKind::Torrent;
    }
    if let Some(stream_kind) = detect_stream_kind(url, content_type) {
        return stream_kind;
    }
    DownloadKind::Http
}

/// Infers a clean human-readable display name from a magnet URI, `.torrent` path, or `.torrent` URL.
pub fn infer_torrent_display_name(source: &str) -> String {
    let trimmed = source.trim().trim_matches('"');
    if is_magnet_uri(trimmed) {
        if let Ok(magnet) = Magnet::parse(trimmed) {
            if let Some(dn) = magnet.name.as_deref() {
                let clean = sanitize_filename(dn);
                if !clean.is_empty() && clean != "download.bin" {
                    return clean;
                }
            }
            if let Some(id20) = magnet.as_id20() {
                let hex = id20.as_string();
                return format!("Torrent ({})", &hex[..hex.len().min(12)]);
            }
        }
        return "Torrent download".to_string();
    }

    if let Some(path) = parse_local_torrent_path(trimmed) {
        if let Some(stem) = path.file_stem().and_then(|s| s.to_str()) {
            let clean = sanitize_filename(stem);
            if !clean.is_empty() && clean != "download.bin" {
                return clean;
            }
        }
    }

    if let Ok(parsed) = Url::parse(trimmed) {
        if let Some(seg) = parsed
            .path_segments()
            .and_then(|s| s.rev().find(|p| !p.is_empty()))
        {
            let decoded = percent_decode_str(seg).decode_utf8_lossy().to_string();
            let stripped = strip_torrent_suffix(&decoded);
            let clean = sanitize_filename(stripped);
            if !clean.is_empty() && clean != "download.bin" {
                return clean;
            }
        }
    }

    "Torrent download".to_string()
}

fn strip_torrent_suffix(name: &str) -> &str {
    if name.len() > 8 && name[name.len() - 8..].eq_ignore_ascii_case(".torrent") {
        &name[..name.len() - 8]
    } else {
        name
    }
}

/// Parses `.torrent` metainfo bytes completely offline (no network/session needed).
pub fn parse_torrent_bytes(bytes: &[u8], source_label: &str) -> Result<TorrentProbe> {
    let parsed = librqbit::torrent_from_bytes(bytes)
        .context("Failed to decode bencoded .torrent metainfo")?;
    let info_hash = parsed.info_hash.as_string();

    let mut trackers = Vec::new();
    let mut seen_trackers = HashSet::new();
    for raw in parsed.iter_announce() {
        if let Ok(url_str) = std::str::from_utf8(raw.as_ref()) {
            let trimmed = url_str.trim();
            if !trimmed.is_empty() && seen_trackers.insert(trimmed.to_string()) {
                trackers.push(trimmed.to_string());
            }
        }
    }

    let validated = parsed
        .info
        .data
        .validate()
        .context("Invalid .torrent info dictionary")?;

    let lengths = validated.lengths();
    let total_bytes = lengths.total_length();
    let piece_length = lengths.default_piece_length();
    let total_pieces = lengths.total_pieces();
    let is_private = validated.info().private;

    let name = validated
        .name()
        .map(|n| n.into_owned())
        .filter(|n| !n.trim().is_empty())
        .unwrap_or_else(|| infer_torrent_display_name(source_label));

    let mut files = Vec::new();
    for (idx, details) in validated.iter_file_details().enumerate() {
        if details.attrs().padding {
            continue;
        }
        files.push(TorrentFileInfo {
            index: idx,
            path: details.filename.to_string(),
            length: details.len,
            downloaded_bytes: 0,
            selected: true,
        });
    }

    Ok(TorrentProbe {
        source: source_label.to_string(),
        info_hash,
        name,
        total_bytes,
        piece_length,
        total_pieces,
        is_private,
        trackers,
        files,
    })
}

/// Reads and parses a local `.torrent` file completely offline.
pub fn parse_torrent_file(path: &Path) -> Result<TorrentProbe> {
    let bytes = std::fs::read(path)
        .with_context(|| format!("Failed to read .torrent file {}", path.display()))?;
    parse_torrent_bytes(&bytes, &path.to_string_lossy())
}

/// Maps a standard BitTorrent MSB0 piece bitfield into coalesced half-open byte intervals
/// `[start, end)` suitable for Dart's `DownloadSnapshot::completed_ranges` segment map.
///
/// - When `selected_piece_ranges` is `None`, intervals span `[0, total_length)`.
/// - When `selected_piece_ranges` is `Some(ranges)`, only pieces covered by `ranges` are
///   emitted, linearly packed into `[0, selected_total_bytes)` so UI progress bars fill
///   accurately from 0% to 100% for partial-file selections.
///
/// Returns `(completed_ranges, completed_pieces_count)`.
pub fn bitfield_to_completed_ranges(
    bitfield_msb0: &[u8],
    total_pieces: u32,
    piece_length: u32,
    total_length: u64,
    selected_piece_ranges: Option<&[Range<u32>]>,
) -> (Vec<(u64, u64)>, u32) {
    if total_pieces == 0 || piece_length == 0 || total_length == 0 {
        return (Vec::new(), 0);
    }

    let piece_len_u64 = piece_length as u64;
    let mut ranges: Vec<(u64, u64)> = Vec::new();
    let mut completed_pieces = 0u32;

    if let Some(sel_ranges) = selected_piece_ranges {
        let mut selected_mask = vec![false; total_pieces as usize];
        for r in sel_ranges {
            let start = (r.start as usize).min(total_pieces as usize);
            let end = (r.end as usize).min(total_pieces as usize);
            if start < end {
                for slot in &mut selected_mask[start..end] {
                    *slot = true;
                }
            }
        }

        let mut cursor = 0u64;
        for piece_idx in 0..total_pieces {
            if !selected_mask[piece_idx as usize] {
                continue;
            }
            let p_start = (piece_idx as u64).saturating_mul(piece_len_u64);
            if p_start >= total_length {
                break;
            }
            let p_len = (total_length - p_start).min(piece_len_u64);
            let next_cursor = cursor.saturating_add(p_len);

            if is_piece_set(bitfield_msb0, piece_idx) {
                completed_pieces += 1;
                push_coalesced(&mut ranges, cursor, next_cursor);
            }
            cursor = next_cursor;
        }
    } else {
        for piece_idx in 0..total_pieces {
            if !is_piece_set(bitfield_msb0, piece_idx) {
                continue;
            }
            let start = (piece_idx as u64).saturating_mul(piece_len_u64);
            if start >= total_length {
                break;
            }
            let end = start.saturating_add(piece_len_u64).min(total_length);
            completed_pieces += 1;
            push_coalesced(&mut ranges, start, end);
        }
    }

    (ranges, completed_pieces)
}

#[inline]
fn is_piece_set(bitfield_msb0: &[u8], piece_idx: u32) -> bool {
    let idx = piece_idx as usize;
    let byte_idx = idx / 8;
    let bit_offset = idx % 8;
    bitfield_msb0
        .get(byte_idx)
        .is_some_and(|&byte| (byte & (0x80u8 >> bit_offset)) != 0)
}

#[inline]
fn push_coalesced(ranges: &mut Vec<(u64, u64)>, start: u64, end: u64) {
    if start >= end {
        return;
    }
    if let Some(last) = ranges.last_mut() {
        if start <= last.1 {
            if end > last.1 {
                last.1 = end;
            }
            return;
        }
    }
    ranges.push((start, end));
}

/// Thin storage wrapper around `librqbit`'s `FilesystemStorageFactory`.
///
/// `FilesystemStorage` already enables Windows NTFS sparse allocation (`FSCTL_SET_SPARSE`)
/// on every created/resized file so random-order piece writes never stall on NTFS zero-fill.
/// This wrapper adds Dart's pre-allocation free-disk-space check during `init()` while
/// forwarding `is_type_id()` so `librqbit`'s JSON session persistence and `.bitv` fastresume
/// remain 100% compatible.
#[derive(Clone, Default)]
struct DartSparseStorageFactory {
    inner: FilesystemStorageFactory,
    space_check_dir: Option<PathBuf>,
    only_files: Option<Vec<usize>>,
}

impl DartSparseStorageFactory {
    fn with_space_check(output_folder: PathBuf, only_files: Option<Vec<usize>>) -> Self {
        Self {
            inner: FilesystemStorageFactory::default(),
            space_check_dir: Some(output_folder),
            only_files,
        }
    }
}

impl StorageFactory for DartSparseStorageFactory {
    type Storage = DartSparseStorage;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> Result<Self::Storage> {
        let inner = self.inner.create(shared, metadata)?;
        Ok(DartSparseStorage {
            inner,
            space_check_dir: self.space_check_dir.clone(),
            only_files: self.only_files.clone(),
        })
    }

    fn is_type_id(&self, type_id: TypeId) -> bool {
        self.inner.is_type_id(type_id)
    }

    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}

struct DartSparseStorage {
    inner: FilesystemStorage,
    space_check_dir: Option<PathBuf>,
    only_files: Option<Vec<usize>>,
}

impl TorrentStorage for DartSparseStorage {
    fn init(&mut self, shared: &ManagedTorrentShared, metadata: &TorrentMetadata) -> Result<()> {
        if let Some(dir) = &self.space_check_dir {
            let mut missing_bytes = 0u64;
            for (idx, fi) in metadata.file_infos.iter().enumerate() {
                if fi.attrs.padding {
                    continue;
                }
                if let Some(sel) = &self.only_files {
                    if !sel.contains(&idx) {
                        continue;
                    }
                }
                let full_path = dir.join(&fi.relative_filename);
                let already_on_disk = std::fs::metadata(&full_path).map(|m| m.len()).unwrap_or(0);
                missing_bytes =
                    missing_bytes.saturating_add(fi.len.saturating_sub(already_on_disk));
            }
            if missing_bytes > 0 {
                ensure_free_disk_space(dir, missing_bytes)?;
            }
        }
        self.inner.init(shared, metadata)
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.inner.pread_exact(file_id, offset, buf)
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> Result<()> {
        self.inner.pwrite_all(file_id, offset, buf)
    }

    fn pwrite_all_vectored(
        &self,
        file_id: usize,
        offset: u64,
        bufs: [IoSlice<'_>; 2],
    ) -> Result<usize> {
        self.inner.pwrite_all_vectored(file_id, offset, bufs)
    }

    fn remove_file(&self, file_id: usize, filename: &Path) -> Result<()> {
        self.inner.remove_file(file_id, filename)
    }

    fn remove_directory_if_empty(&self, path: &Path) -> Result<()> {
        self.inner.remove_directory_if_empty(path)
    }

    fn ensure_file_length(&self, file_id: usize, length: u64) -> Result<()> {
        self.inner.ensure_file_length(file_id, length)
    }

    fn take(&self) -> Result<Box<dyn TorrentStorage>> {
        self.inner.take()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TorrentTransportConfig {
    enable_dht: bool,
    enable_utp: bool,
    listen_port: u16,
    enable_dual_stack: bool,
    socks_proxy: Option<String>,
}

impl TorrentTransportConfig {
    fn from_settings(s: &EngineSettings) -> Self {
        let socks_proxy = s
            .proxy_url
            .as_deref()
            .map(str::trim)
            .filter(|p| {
                let lower = p.to_ascii_lowercase();
                lower.starts_with("socks5://") || lower.starts_with("socks5h://")
            })
            .map(ToString::to_string);
        Self {
            enable_dht: s.torrent_enable_dht,
            enable_utp: s.torrent_enable_utp,
            listen_port: s.torrent_listen_port,
            enable_dual_stack: s.enable_dual_stack,
            socks_proxy,
        }
    }
}

struct SessionSlot {
    session: Arc<Session>,
    api: Api,
    transport_cfg: TorrentTransportConfig,
}

/// Lazily initialized BitTorrent runtime owned by `DownloadManager`.
/// Keeps all `librqbit` session state isolated and avoids spawning DHT/listener
/// sockets when the user only downloads HTTP/HLS/DASH files.
pub struct TorrentRuntime {
    data_dir: PathBuf,
    slot: AsyncMutex<Option<SessionSlot>>,
    session_mirror: RwLock<Option<Arc<Session>>>,
}

impl TorrentRuntime {
    pub fn new(data_dir: PathBuf) -> Self {
        Self {
            data_dir,
            slot: AsyncMutex::new(None),
            session_mirror: RwLock::new(None),
        }
    }

    pub fn torrents_data_dir(&self) -> PathBuf {
        self.data_dir.join("torrents")
    }

    pub fn cached_torrent_meta_path(&self, id: DownloadId) -> PathBuf {
        self.torrents_data_dir()
            .join("meta")
            .join(format!("{id}.torrent"))
    }

    pub fn remove_cached_torrent_meta(&self, id: DownloadId) {
        let path = self.cached_torrent_meta_path(id);
        if path.exists() {
            let _ = std::fs::remove_file(path);
        }
    }

    /// Applies updated global/torrent rate limits synchronously to the active `librqbit` session.
    pub fn apply_live_rate_limits(&self, settings: &EngineSettings) {
        if let Some(session) = self.session_mirror.read().as_ref() {
            let dl = effective_torrent_download_limit(settings);
            session.ratelimits.set_download_bps(to_nonzero_u32(dl));
            session
                .ratelimits
                .set_upload_bps(to_nonzero_u32(settings.torrent_upload_limit_bps));
        }
    }

    /// If transport settings (DHT/uTP/port/proxy) changed and no torrents are currently live,
    /// tears down the idle session so the next torrent initializes with the new network settings.
    pub async fn maybe_reload_if_idle(&self, settings: &EngineSettings) {
        let desired = TorrentTransportConfig::from_settings(settings);
        let mut guard = self.slot.lock().await;
        let should_reset = match guard.as_ref() {
            Some(existing) if existing.transport_cfg != desired => {
                let any_live = existing.session.with_torrents(|torrents| {
                    let mut found = false;
                    for (_, handle) in torrents {
                        if handle.live().is_some() {
                            found = true;
                            break;
                        }
                    }
                    found
                });
                !any_live
            }
            _ => false,
        };
        if should_reset {
            if let Some(old) = guard.take() {
                *self.session_mirror.write() = None;
                old.session.stop().await;
            }
        }
    }

    /// Lazily initializes the `librqbit` session and reconciles any fastresume-restored
    /// torrents against Dart's persisted download snapshots so nothing runs unexpectedly.
    pub async fn get_or_init_session(
        &self,
        settings: &EngineSettings,
        known_snapshots: &[(Option<String>, DownloadStatus)],
    ) -> Result<(Arc<Session>, Api)> {
        let mut guard = self.slot.lock().await;
        if let Some(existing) = guard.as_ref() {
            return Ok((Arc::clone(&existing.session), existing.api.clone()));
        }

        let transport_cfg = TorrentTransportConfig::from_settings(settings);
        let torrents_dir = self.torrents_data_dir();
        let session_dir = torrents_dir.join("session");
        std::fs::create_dir_all(&session_dir).with_context(|| {
            format!(
                "Failed to create torrent session directory {}",
                session_dir.display()
            )
        })?;

        let default_output = settings.default_save_dir.clone();
        let session = build_session(&default_output, &torrents_dir, settings, &transport_cfg).await?;

        // Reconcile torrents auto-loaded from librqbit's JSON persistence store against Dart's state:
        // - Orphan torrents no longer in Dart's list are forgotten (files untouched).
        // - Known torrents that are Paused/Completed/Cancelled/Failed in Dart are immediately paused.
        let known_by_hash: HashMap<String, DownloadStatus> = known_snapshots
            .iter()
            .filter_map(|(h, st)| h.as_ref().map(|hex| (hex.to_ascii_lowercase(), st.clone())))
            .collect();

        let restored: Vec<(usize, String, Arc<ManagedTorrent>)> = session.with_torrents(|iter| {
            iter.map(|(tid, h)| (tid, h.info_hash().as_string().to_ascii_lowercase(), Arc::clone(h)))
                .collect()
        });

        for (tid, hash, handle) in restored {
            match known_by_hash.get(&hash) {
                None => {
                    debug!(tid, hash, "Forgetting orphaned persisted torrent from session");
                    let _ = session.delete(TorrentIdOrHash::Id(tid), false).await;
                }
                Some(status) if !status.is_active() => {
                    let _ = session.pause(&handle).await;
                }
                Some(_) => {}
            }
        }

        let api = Api::new(Arc::clone(&session), None);
        *self.session_mirror.write() = Some(Arc::clone(&session));
        *guard = Some(SessionSlot {
            session: Arc::clone(&session),
            api: api.clone(),
            transport_cfg,
        });

        Ok((session, api))
    }

    /// Probes a local `.torrent` file, HTTP(S) `.torrent` URL, or `magnet:?...` URI
    /// and returns its metadata & file list without starting a download.
    pub async fn probe_torrent(
        &self,
        source: &str,
        headers: &HashMap<String, String>,
        settings: &EngineSettings,
        known_snapshots: &[(Option<String>, DownloadStatus)],
    ) -> Result<TorrentProbe> {
        let trimmed = source.trim();
        if let Some(local_path) = parse_local_torrent_path(trimmed) {
            let mut probe = parse_torrent_file(&local_path)?;
            probe.source = trimmed.to_string();
            return Ok(probe);
        }

        if is_magnet_uri(trimmed) {
            let (session, _) = self.get_or_init_session(settings, known_snapshots).await?;
            let resp = tokio::time::timeout(
                Duration::from_secs(MAGNET_PROBE_TIMEOUT_SECS),
                session.add_torrent(
                    AddTorrent::from_url(trimmed),
                    Some(AddTorrentOptions {
                        list_only: true,
                        ..Default::default()
                    }),
                ),
            )
            .await
            .context("Timed out resolving magnet metadata from peers/DHT")??;

            return match resp {
                AddTorrentResponse::ListOnly(list) => {
                    parse_torrent_bytes(&list.torrent_bytes, trimmed)
                }
                AddTorrentResponse::AlreadyManaged(_, handle)
                | AddTorrentResponse::Added(_, handle) => probe_from_handle(&handle, trimmed),
            };
        }

        let bytes = fetch_torrent_url_bytes(trimmed, headers).await?;
        parse_torrent_bytes(&bytes, trimmed)
    }

    /// Updates `only_files` on a torrent currently loaded in the session.
    pub async fn update_only_files(
        &self,
        info_hash_hex: &str,
        selected_files: &[usize],
    ) -> Result<()> {
        let id20 = Id20::from_str(info_hash_hex).context("Invalid torrent infohash")?;
        let session_opt = self.session_mirror.read().clone();
        if let Some(session) = session_opt {
            if let Some(handle) = session.get(TorrentIdOrHash::Hash(id20)) {
                let set: HashSet<usize> = selected_files.iter().copied().collect();
                session.update_only_files(&handle, &set).await?;
            }
        }
        Ok(())
    }

    /// Deletes/forgets a torrent from the active session (if loaded).
    pub async fn delete_from_session(&self, info_hash_hex: &str, delete_files: bool) {
        let Ok(id20) = Id20::from_str(info_hash_hex) else {
            return;
        };
        let session_opt = self.session_mirror.read().clone();
        if let Some(session) = session_opt {
            let _ = session
                .delete(TorrentIdOrHash::Hash(id20), delete_files)
                .await;
        }
    }
}

async fn build_session(
    default_output: &Path,
    torrents_dir: &Path,
    settings: &EngineSettings,
    transport_cfg: &TorrentTransportConfig,
) -> Result<Arc<Session>> {
    let make_opts = |listen_port: u16| SessionOptions {
        dht: if transport_cfg.enable_dht {
            Some(DhtSessionConfig {
                bootstrap_addrs: None,
                port: None,
                persistence: Some(DhtPersistenceConfig {
                    dump_interval: None,
                    config_filename: Some(torrents_dir.join("dht.json")),
                }),
            })
        } else {
            None
        },
        fastresume: true,
        persistence: Some(SessionPersistenceConfig::Json {
            folder: Some(torrents_dir.join("session")),
        }),
        listen: Some(ListenerOptions {
            mode: if transport_cfg.enable_utp {
                ListenerMode::TcpAndUtp
            } else {
                ListenerMode::TcpOnly
            },
            listen_addr: if transport_cfg.enable_dual_stack {
                SocketAddr::from((Ipv6Addr::UNSPECIFIED, listen_port))
            } else {
                SocketAddr::from((Ipv4Addr::UNSPECIFIED, listen_port))
            },
            ipv4_only: !transport_cfg.enable_dual_stack,
            ..Default::default()
        }),
        connect: Some(ConnectionOptions {
            enable_tcp: true,
            proxy_url: transport_cfg.socks_proxy.clone(),
            peer_opts: None,
        }),
        default_storage_factory: Some(DartSparseStorageFactory::default().boxed()),
        ratelimits: LimitsConfig {
            download_bps: to_nonzero_u32(effective_torrent_download_limit(settings)),
            upload_bps: to_nonzero_u32(settings.torrent_upload_limit_bps),
        },
        ipv4_only: !transport_cfg.enable_dual_stack,
        client_name_and_version: Some(format!("Dart/{}", env!("CARGO_PKG_VERSION"))),
        ..Default::default()
    };

    match Session::new_with_opts(default_output.to_path_buf(), make_opts(transport_cfg.listen_port)).await {
        Ok(s) => Ok(s),
        Err(err) if transport_cfg.listen_port != 0 => {
            warn!(
                port = transport_cfg.listen_port,
                "Failed to bind configured torrent listen port ({err:#}); falling back to automatic port"
            );
            Session::new_with_opts(default_output.to_path_buf(), make_opts(0))
                .await
                .context("Failed to initialize BitTorrent session")
        }
        Err(err) => Err(err).context("Failed to initialize BitTorrent session"),
    }
}

fn effective_torrent_download_limit(settings: &EngineSettings) -> Option<u64> {
    match (
        settings.global_speed_limit_bps.filter(|&v| v > 0),
        settings.torrent_download_limit_bps.filter(|&v| v > 0),
    ) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (Some(a), None) => Some(a),
        (None, Some(b)) => Some(b),
        (None, None) => None,
    }
}

fn to_nonzero_u32(bps: Option<u64>) -> Option<NonZeroU32> {
    let v = bps?;
    if v == 0 {
        return None;
    }
    NonZeroU32::new(v.min(u32::MAX as u64) as u32)
}

async fn fetch_torrent_url_bytes(url: &str, headers: &HashMap<String, String>) -> Result<Bytes> {
    let client = build_worker_client(false)?;
    let hdrs = build_header_map(headers);
    let resp = client
        .get(url)
        .headers(hdrs)
        .send()
        .await
        .with_context(|| format!("Failed to fetch .torrent URL {url}"))?;
    if !resp.status().is_success() {
        bail!("HTTP {} while downloading .torrent from {url}", resp.status());
    }
    let bytes = resp
        .bytes()
        .await
        .with_context(|| format!("Failed reading .torrent response body from {url}"))?;
    if bytes.is_empty() {
        bail!("Downloaded .torrent file from {url} is empty");
    }
    Ok(bytes)
}

fn probe_from_handle(handle: &ManagedTorrent, source: &str) -> Result<TorrentProbe> {
    handle.with_metadata(|m| {
        let info_hash = handle.info_hash().as_string();
        let lengths = m.lengths();
        let name = handle
            .name()
            .filter(|n| !n.trim().is_empty())
            .unwrap_or_else(|| infer_torrent_display_name(source));
        let only = handle.only_files();
        let files = m
            .file_infos
            .iter()
            .enumerate()
            .filter(|(_, fi)| !fi.attrs.padding)
            .map(|(idx, fi)| TorrentFileInfo {
                index: idx,
                path: fi.relative_filename.to_string_lossy().into_owned(),
                length: fi.len,
                downloaded_bytes: 0,
                selected: only.as_ref().is_none_or(|sel| sel.contains(&idx)),
            })
            .collect();
        TorrentProbe {
            source: source.to_string(),
            info_hash,
            name,
            total_bytes: lengths.total_length(),
            piece_length: lengths.default_piece_length(),
            total_pieces: lengths.total_pieces(),
            is_private: m.info.info().private,
            trackers: handle
                .shared()
                .trackers
                .iter()
                .map(|u| u.to_string())
                .collect(),
            files,
        }
    })
}

/// Runs a BitTorrent download (and optional seeding lifecycle) until completion,
/// pause, cancel, or fatal error.
#[allow(clippy::too_many_arguments)]
pub async fn run_torrent_download(
    id: DownloadId,
    url: String,
    headers: HashMap<String, String>,
    save_dir: PathBuf,
    explicit_filename: Option<String>,
    runtime: Arc<TorrentRuntime>,
    settings_getter: Arc<dyn Fn() -> EngineSettings + Send + Sync>,
    persist_cb: Arc<dyn Fn() + Send + Sync>,
    known_snapshots: Vec<(Option<String>, DownloadStatus)>,
    ctrl: Arc<ActiveControl>,
    snapshot: Arc<RwLock<DownloadSnapshot>>,
) -> Result<PathBuf> {
    // 1. Capture initial per-download torrent preferences from snapshot
    let (
        initial_hash,
        selected_files,
        per_dl_limit,
        per_ul_limit,
        mut base_uploaded_bytes,
    ) = {
        let mut snap = snapshot.write();
        snap.status = DownloadStatus::Probing;
        snap.resumable = true;
        let per_dl = snap.speed_limit_bps;
        let t = snap.torrent.get_or_insert_with(TorrentInfo::default);
        (
            if t.info_hash.is_empty() {
                None
            } else {
                Some(t.info_hash.clone())
            },
            t.selected_files.clone(),
            per_dl,
            t.upload_speed_limit_bps,
            t.uploaded_bytes,
        )
    };

    if let Some(ref sel) = selected_files {
        if sel.is_empty() {
            bail!("At least one file must be selected for torrent download");
        }
    }

    let settings = settings_getter();
    let (session, api) = runtime.get_or_init_session(&settings, &known_snapshots).await?;

    // Check cancellation/pause right after session init
    if let Some(early) = check_control_before_handle(&ctrl, &snapshot) {
        return early;
    }

    // 2. Determine if torrent is already loaded in session (fast-resume / unpause)
    let known_id20 = initial_hash
        .as_deref()
        .and_then(|h| Id20::from_str(h).ok())
        .or_else(|| {
            if is_magnet_uri(&url) {
                Magnet::parse(&url).ok().and_then(|m| m.as_id20())
            } else {
                None
            }
        });

    if let Some(id20) = known_id20 {
        let mut snap = snapshot.write();
        let t = snap.torrent.get_or_insert_with(TorrentInfo::default);
        if t.info_hash.is_empty() {
            t.info_hash = id20.as_string();
        }
    }

    let handle: Arc<ManagedTorrent> = if let Some(existing) =
        known_id20.and_then(|h| session.get(TorrentIdOrHash::Hash(h)))
    {
        if let Some(ref sel) = selected_files {
            let current = existing.only_files();
            if current.as_deref() != Some(sel.as_slice()) {
                let set: HashSet<usize> = sel.iter().copied().collect();
                session.update_only_files(&existing, &set).await?;
            }
        }
        if existing.live().is_none() {
            let _ = session.unpause(&existing).await;
        }
        existing
    } else {
        // 3. Resolve source into raw `.torrent` bytes + optional seen peers
        let meta_cache_path = runtime.cached_torrent_meta_path(id);
        let (torrent_bytes, initial_peers, probe) = resolve_torrent_source(
            &url,
            &headers,
            &meta_cache_path,
            &session,
            &ctrl,
            &snapshot,
        )
        .await?;

        // Check if another entry already registered the same info_hash in session
        if let Ok(id20) = Id20::from_str(&probe.info_hash) {
            if let Some(existing) = session.get(TorrentIdOrHash::Hash(id20)) {
                if let Some(ref sel) = selected_files {
                    let set: HashSet<usize> = sel.iter().copied().collect();
                    let _ = session.update_only_files(&existing, &set).await;
                }
                if existing.live().is_none() {
                    let _ = session.unpause(&existing).await;
                }
                existing
            } else {
                add_resolved_torrent_to_session(
                    &session,
                    torrent_bytes,
                    initial_peers,
                    &probe,
                    &save_dir,
                    explicit_filename.as_deref(),
                    selected_files.clone(),
                    per_dl_limit,
                    per_ul_limit,
                    &snapshot,
                )
                .await?
            }
        } else {
            add_resolved_torrent_to_session(
                &session,
                torrent_bytes,
                initial_peers,
                &probe,
                &save_dir,
                explicit_filename.as_deref(),
                selected_files.clone(),
                per_dl_limit,
                per_ul_limit,
                &snapshot,
            )
            .await?
        }
    };

    // 4. Sync static metadata from live/managed handle into snapshot
    let (
        torrent_total_length,
        piece_length,
        total_pieces,
        save_path,
        file_piece_ranges,
        file_meta_list,
    ) = extract_handle_layout(&handle, &save_dir, explicit_filename.as_deref())?;

    {
        let mut snap = snapshot.write();
        let display_name = explicit_filename
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| {
                handle
                    .name()
                    .filter(|n| !n.trim().is_empty())
                    .unwrap_or_else(|| snap.filename.clone())
            });
        snap.filename = display_name;
        snap.save_path = save_path.clone();
        snap.segments_total = Some(total_pieces as usize);
        let t = snap.torrent.get_or_insert_with(TorrentInfo::default);
        t.info_hash = handle.info_hash().as_string();
        t.total_pieces = total_pieces;
        t.piece_length = piece_length;
        t.metadata_resolved = true;
        t.output_folder = Some(handle.output_folder().to_path_buf());
        t.is_private = handle
            .with_metadata(|m| m.info.info().private)
            .unwrap_or(false);
        let only = handle.only_files();
        t.selected_files = only.clone();
        t.files = file_meta_list
            .iter()
            .map(|(idx, path, len)| TorrentFileInfo {
                index: *idx,
                path: path.clone(),
                length: *len,
                downloaded_bytes: 0,
                selected: only.as_ref().is_none_or(|sel| sel.contains(idx)),
            })
            .collect();
    }
    persist_cb();

    // 5. Telemetry & lifecycle loop
    let started_at = Instant::now();
    let initial_progress = handle.stats().progress_bytes;
    let mut last_session_uploaded = handle.stats().uploaded_bytes;
    let mut last_history_tick = Instant::now();
    let mut last_persist_tick = Instant::now();
    let mut was_already_completed = handle.stats().finished;

    loop {
        // Check pause/cancel signals immediately
        match ctrl.current_signal() {
            ControlSignal::Pause => {
                let _ = session.pause(&handle).await;
                {
                    let mut snap = snapshot.write();
                    snap.status = DownloadStatus::Paused;
                    snap.instant_speed_bps = 0;
                    snap.active_connections = 0;
                    snap.eta_secs = None;
                    if let Some(t) = &mut snap.torrent {
                        t.upload_speed_bps = 0;
                        t.peers_connected = 0;
                        t.seeders = 0;
                    }
                }
                persist_cb();
                return Err(anyhow!("__PAUSED__"));
            }
            ControlSignal::Cancel => {
                let _ = session
                    .delete(TorrentIdOrHash::Id(handle.id()), !was_already_completed)
                    .await;
                runtime.remove_cached_torrent_meta(id);
                {
                    let mut snap = snapshot.write();
                    snap.status = DownloadStatus::Cancelled;
                    snap.instant_speed_bps = 0;
                    snap.active_connections = 0;
                    snap.eta_secs = None;
                    if let Some(t) = &mut snap.torrent {
                        t.upload_speed_bps = 0;
                        t.peers_connected = 0;
                        t.seeders = 0;
                    }
                }
                persist_cb();
                return Err(anyhow!("__CANCELLED__"));
            }
            ControlSignal::Run => {}
        }

        let stats = handle.stats();

        if matches!(stats.state, TorrentStatsState::Error) {
            let err_msg = stats
                .error
                .unwrap_or_else(|| "BitTorrent engine reported an error".to_string());
            bail!("{err_msg}");
        }

        // Accumulate uploaded bytes monotonically across pause/resume cycles
        if stats.uploaded_bytes >= last_session_uploaded {
            base_uploaded_bytes =
                base_uploaded_bytes.saturating_add(stats.uploaded_bytes - last_session_uploaded);
        } else {
            // Session counter reset (e.g. after pause -> live transition)
            base_uploaded_bytes = base_uploaded_bytes.saturating_add(stats.uploaded_bytes);
        }
        last_session_uploaded = stats.uploaded_bytes;

        let live_handle = handle.live();
        let down_bps = live_handle
            .as_ref()
            .map(|l| l.down_speed_estimator().bps())
            .or_else(|| stats.live.as_ref().map(|l| l.download_speed.as_bytes()))
            .unwrap_or(0);
        let up_bps = live_handle
            .as_ref()
            .map(|l| l.up_speed_estimator().bps())
            .or_else(|| stats.live.as_ref().map(|l| l.upload_speed.as_bytes()))
            .unwrap_or(0);

        let (peers_connected, peers_total, seeders) = stats
            .live
            .as_ref()
            .map(|l| {
                (
                    l.snapshot.peer_stats.live,
                    l.snapshot.peer_stats.seen,
                    l.snapshot.peer_stats.live_seeders,
                )
            })
            .unwrap_or((0, 0, 0));

        let eta_secs = if stats.finished {
            None
        } else {
            live_handle
                .as_ref()
                .and_then(|l| l.down_speed_estimator().time_remaining())
                .map(|d| d.as_secs())
                .or_else(|| {
                    if down_bps > 0 && stats.total_bytes > stats.progress_bytes {
                        Some((stats.total_bytes - stats.progress_bytes) / down_bps)
                    } else {
                        None
                    }
                })
        };

        let ratio_denom = if stats.progress_bytes > 0 {
            stats.progress_bytes
        } else {
            stats.total_bytes
        };
        let share_ratio = if ratio_denom > 0 {
            base_uploaded_bytes as f64 / ratio_denom as f64
        } else {
            0.0
        };

        // Map verified piece bitfield into Dart's `completed_ranges` segment map
        let current_only = handle.only_files();
        let selected_ranges_opt: Option<Vec<Range<u32>>> = current_only.as_ref().map(|sel| {
            file_piece_ranges
                .iter()
                .filter(|(idx, _)| sel.contains(idx))
                .map(|(_, r)| r.clone())
                .collect()
        });

        let bitfield_result = api
            .api_dump_haves(TorrentIdOrHash::Id(handle.id()))
            .ok()
            .map(|(bf, bf_total)| {
                bitfield_to_completed_ranges(
                    bf.as_raw_slice(),
                    bf_total,
                    piece_length,
                    torrent_total_length,
                    selected_ranges_opt.as_deref(),
                )
            });

        let elapsed_secs = started_at.elapsed().as_secs_f64().max(0.1);
        let session_delta = stats.progress_bytes.saturating_sub(initial_progress);
        let avg_bps = (session_delta as f64 / elapsed_secs) as u64;

        let effective_policy = {
            let mut snap = snapshot.write();
            snap.total_bytes = Some(stats.total_bytes);
            snap.downloaded_bytes = stats.progress_bytes;
            snap.instant_speed_bps = down_bps;
            snap.avg_speed_bps = avg_bps;
            snap.eta_secs = eta_secs;
            snap.active_connections = peers_connected.min(u8::MAX as u32) as u8;
            snap.target_connections = snap.active_connections;

            if last_history_tick.elapsed() >= Duration::from_secs(1) {
                last_history_tick = Instant::now();
                if snap.speed_history.len() >= 120 {
                    snap.speed_history.remove(0);
                }
                snap.speed_history.push(down_bps);
            }

            if let Some((ranges, done_pieces)) = bitfield_result {
                snap.completed_ranges = ranges;
                snap.segments_done = Some(done_pieces as usize);
                if let Some(t) = &mut snap.torrent {
                    t.completed_pieces = done_pieces;
                }
            }

            let t = snap.torrent.get_or_insert_with(TorrentInfo::default);
            t.upload_speed_bps = up_bps;
            t.uploaded_bytes = base_uploaded_bytes;
            t.share_ratio = share_ratio;
            t.peers_connected = peers_connected;
            t.peers_total = peers_total;
            t.seeders = seeders;
            t.selected_files = current_only.clone();

            for file in &mut t.files {
                if let Some(&done) = stats.file_progress.get(file.index) {
                    file.downloaded_bytes = done.min(file.length);
                }
                file.selected = current_only
                    .as_ref()
                    .is_none_or(|sel| sel.contains(&file.index));
            }
            let policy_override = t.seeding_policy_override;

            if stats.finished {
                was_already_completed = true;
                if snap.completed_at.is_none() {
                    snap.completed_at = Some(Utc::now());
                }
            } else {
                snap.status = match stats.state {
                    TorrentStatsState::Initializing { .. } => DownloadStatus::Probing,
                    TorrentStatsState::Live => DownloadStatus::Downloading,
                    TorrentStatsState::Paused => DownloadStatus::Paused,
                    TorrentStatsState::Error => DownloadStatus::Failed("Torrent error".to_string()),
                };
            }

            policy_override.unwrap_or_else(|| settings_getter().torrent_seeding_policy)
        };

        // Evaluate seeding policy once all selected files are verified
        if stats.finished {
            let should_finish = match effective_policy {
                SeedingPolicy::PauseOnComplete => true,
                SeedingPolicy::KeepSeeding => false,
                SeedingPolicy::SeedToRatio(target) => share_ratio >= target.max(0.0),
            };

            if should_finish {
                let _ = session.pause(&handle).await;
                {
                    let mut snap = snapshot.write();
                    snap.status = DownloadStatus::Completed;
                    snap.downloaded_bytes = stats.total_bytes;
                    snap.instant_speed_bps = 0;
                    snap.active_connections = 0;
                    snap.eta_secs = None;
                    if snap.completed_at.is_none() {
                        snap.completed_at = Some(Utc::now());
                    }
                    if let Some(t) = &mut snap.torrent {
                        t.upload_speed_bps = 0;
                        t.peers_connected = 0;
                        t.seeders = 0;
                    }
                }
                persist_cb();
                info!(
                    id = %id,
                    info_hash = %handle.info_hash().as_string(),
                    "Torrent completed and paused per seeding policy ({:?})",
                    effective_policy
                );
                return Ok(save_path);
            } else {
                let mut snap = snapshot.write();
                if snap.status != DownloadStatus::Seeding {
                    snap.status = DownloadStatus::Seeding;
                    snap.instant_speed_bps = 0;
                    snap.eta_secs = None;
                }
            }
        }

        if last_persist_tick.elapsed() >= Duration::from_secs(PERSIST_INTERVAL_SECS) {
            last_persist_tick = Instant::now();
            persist_cb();
        }

        tokio::select! {
            biased;
            _ = ctrl.notify.notified() => {}
            _ = tokio::time::sleep(Duration::from_millis(POLL_INTERVAL_MS)) => {}
        }
    }
}

fn check_control_before_handle(
    ctrl: &ActiveControl,
    snapshot: &RwLock<DownloadSnapshot>,
) -> Option<Result<PathBuf>> {
    match ctrl.current_signal() {
        ControlSignal::Pause => {
            let mut snap = snapshot.write();
            snap.status = DownloadStatus::Paused;
            snap.instant_speed_bps = 0;
            snap.active_connections = 0;
            Some(Err(anyhow!("__PAUSED__")))
        }
        ControlSignal::Cancel => {
            let mut snap = snapshot.write();
            snap.status = DownloadStatus::Cancelled;
            snap.instant_speed_bps = 0;
            snap.active_connections = 0;
            Some(Err(anyhow!("__CANCELLED__")))
        }
        ControlSignal::Run => None,
    }
}

async fn resolve_torrent_source(
    url: &str,
    headers: &HashMap<String, String>,
    meta_cache_path: &Path,
    session: &Arc<Session>,
    ctrl: &ActiveControl,
    snapshot: &RwLock<DownloadSnapshot>,
) -> Result<(Bytes, Option<Vec<SocketAddr>>, TorrentProbe)> {
    if let Some(early) = check_control_before_handle(ctrl, snapshot) {
        return Err(early.unwrap_err());
    }

    // Prefer cached `.torrent` metainfo bytes on resume so expired HTTP cookies or slow DHT aren't needed again.
    if meta_cache_path.exists() {
        if let Ok(cached) = std::fs::read(meta_cache_path) {
            if let Ok(probe) = parse_torrent_bytes(&cached, url) {
                return Ok((Bytes::from(cached), None, probe));
            }
        }
    }

    if let Some(local_path) = parse_local_torrent_path(url) {
        let bytes = std::fs::read(&local_path)
            .with_context(|| format!("Failed to read .torrent file {}", local_path.display()))?;
        let probe = parse_torrent_bytes(&bytes, url)?;
        cache_meta_bytes(meta_cache_path, &bytes);
        return Ok((Bytes::from(bytes), None, probe));
    }

    if is_magnet_uri(url) {
        let add_fut = session.add_torrent(
            AddTorrent::from_url(url),
            Some(AddTorrentOptions {
                list_only: true,
                ..Default::default()
            }),
        );
        tokio::pin!(add_fut);

        let resp = loop {
            tokio::select! {
                biased;
                _ = ctrl.notify.notified() => {
                    if let Some(early) = check_control_before_handle(ctrl, snapshot) {
                        return Err(early.unwrap_err());
                    }
                }
                res = &mut add_fut => {
                    break res.context("Failed to resolve magnet metadata")?;
                }
            }
        };

        return match resp {
            AddTorrentResponse::ListOnly(list) => {
                let probe = parse_torrent_bytes(&list.torrent_bytes, url)?;
                cache_meta_bytes(meta_cache_path, &list.torrent_bytes);
                let peers = if list.seen_peers.is_empty() {
                    None
                } else {
                    Some(list.seen_peers)
                };
                Ok((list.torrent_bytes, peers, probe))
            }
            AddTorrentResponse::AlreadyManaged(_, handle)
            | AddTorrentResponse::Added(_, handle) => {
                let bytes = handle.with_metadata(|m| m.torrent_bytes.clone())?;
                let probe = parse_torrent_bytes(&bytes, url)?;
                cache_meta_bytes(meta_cache_path, &bytes);
                Ok((bytes, None, probe))
            }
        };
    }

    // HTTP / HTTPS `.torrent` URL (with custom headers for authenticated trackers)
    let fetch_fut = fetch_torrent_url_bytes(url, headers);
    tokio::pin!(fetch_fut);
    let bytes = loop {
        tokio::select! {
            biased;
            _ = ctrl.notify.notified() => {
                if let Some(early) = check_control_before_handle(ctrl, snapshot) {
                    return Err(early.unwrap_err());
                }
            }
            res = &mut fetch_fut => {
                break res?;
            }
        }
    };
    let probe = parse_torrent_bytes(&bytes, url)?;
    cache_meta_bytes(meta_cache_path, &bytes);
    Ok((bytes, None, probe))
}

fn cache_meta_bytes(path: &Path, bytes: &[u8]) {
    if let Some(parent) = path.parent() {
        let _ = std::fs::create_dir_all(parent);
    }
    let _ = std::fs::write(path, bytes);
}

#[allow(clippy::too_many_arguments)]
async fn add_resolved_torrent_to_session(
    session: &Arc<Session>,
    torrent_bytes: Bytes,
    initial_peers: Option<Vec<SocketAddr>>,
    probe: &TorrentProbe,
    save_dir: &Path,
    explicit_filename: Option<&str>,
    selected_files: Option<Vec<usize>>,
    per_dl_limit: Option<u64>,
    per_ul_limit: Option<u64>,
    snapshot: &RwLock<DownloadSnapshot>,
) -> Result<Arc<ManagedTorrent>> {
    let is_multi_file = probe.files.len() > 1;
    let output_folder = if is_multi_file {
        let folder_name = explicit_filename
            .filter(|s| !s.trim().is_empty())
            .map(sanitize_filename)
            .unwrap_or_else(|| sanitize_filename(&probe.name));
        save_dir.join(folder_name)
    } else {
        save_dir.to_path_buf()
    };

    // Update snapshot with resolved metadata before allocating files on disk
    {
        let mut snap = snapshot.write();
        if !snap.explicit_filename {
            snap.filename = probe.name.clone();
        }
        snap.total_bytes = Some(compute_selected_bytes(&probe.files, selected_files.as_deref()));
        let t = snap.torrent.get_or_insert_with(TorrentInfo::default);
        t.info_hash = probe.info_hash.clone();
        t.total_pieces = probe.total_pieces;
        t.piece_length = probe.piece_length;
        t.is_private = probe.is_private;
        t.metadata_resolved = true;
        t.output_folder = Some(output_folder.clone());
        t.files = probe
            .files
            .iter()
            .cloned()
            .map(|mut f| {
                f.selected = selected_files
                    .as_deref()
                    .is_none_or(|sel| sel.contains(&f.index));
                f
            })
            .collect();
    }

    let storage_factory =
        DartSparseStorageFactory::with_space_check(output_folder.clone(), selected_files.clone());

    let opts = AddTorrentOptions {
        paused: false,
        overwrite: true,
        only_files: selected_files,
        output_folder: Some(output_folder.to_string_lossy().into_owned()),
        initial_peers,
        ratelimits: LimitsConfig {
            download_bps: to_nonzero_u32(per_dl_limit),
            upload_bps: to_nonzero_u32(per_ul_limit),
        },
        storage_factory: Some(storage_factory.boxed()),
        ..Default::default()
    };

    let resp = session
        .add_torrent(AddTorrent::from_bytes(torrent_bytes), Some(opts))
        .await
        .context("Failed to add torrent to BitTorrent session")?;

    match resp {
        AddTorrentResponse::Added(_, handle) => Ok(handle),
        AddTorrentResponse::AlreadyManaged(_, handle) => {
            if handle.live().is_none() {
                let _ = session.unpause(&handle).await;
            }
            Ok(handle)
        }
        AddTorrentResponse::ListOnly(_) => bail!("Unexpected ListOnly response when adding torrent"),
    }
}

fn compute_selected_bytes(files: &[TorrentFileInfo], selected: Option<&[usize]>) -> u64 {
    files
        .iter()
        .filter(|f| selected.is_none_or(|sel| sel.contains(&f.index)))
        .map(|f| f.length)
        .sum()
}

type HandleLayout = (
    u64,
    u32,
    u32,
    PathBuf,
    Vec<(usize, Range<u32>)>,
    Vec<(usize, String, u64)>,
);

fn extract_handle_layout(
    handle: &ManagedTorrent,
    save_dir: &Path,
    explicit_filename: Option<&str>,
) -> Result<HandleLayout> {
    handle.with_metadata(|m| {
        let lengths = m.lengths();
        let total_length = lengths.total_length();
        let piece_length = lengths.default_piece_length();
        let total_pieces = lengths.total_pieces();

        let mut file_piece_ranges = Vec::new();
        let mut file_meta_list = Vec::new();
        for (idx, fi) in m.file_infos.iter().enumerate() {
            if fi.attrs.padding {
                continue;
            }
            file_piece_ranges.push((idx, fi.piece_range.clone()));
            file_meta_list.push((
                idx,
                fi.relative_filename.to_string_lossy().into_owned(),
                fi.len,
            ));
        }

        let output_folder = handle.output_folder();
        let save_path = if file_meta_list.len() == 1 {
            output_folder.join(&file_meta_list[0].1)
        } else if output_folder != save_dir {
            output_folder.to_path_buf()
        } else {
            let name = explicit_filename
                .filter(|s| !s.trim().is_empty())
                .map(sanitize_filename)
                .or_else(|| handle.name().map(|n| sanitize_filename(&n)))
                .unwrap_or_else(|| "torrent".to_string());
            save_dir.join(name)
        };

        (
            total_length,
            piece_length,
            total_pieces,
            save_path,
            file_piece_ranges,
            file_meta_list,
        )
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Helper that builds a valid bencoded single-file `.torrent` byte blob completely offline.
    fn make_single_file_torrent(name: &str, length: u64, piece_length: u32, trackers: &[&str]) -> Vec<u8> {
        let total_pieces = length.div_ceil(piece_length as u64) as usize;
        let pieces = vec![0xABu8; total_pieces * 20];

        let mut buf = Vec::new();
        buf.extend_from_slice(b"d");
        if let Some(first) = trackers.first() {
            write_bencode_str(&mut buf, "announce");
            write_bencode_str(&mut buf, first);
        }
        if trackers.len() > 1 {
            write_bencode_str(&mut buf, "announce-list");
            buf.extend_from_slice(b"l");
            for t in trackers {
                buf.extend_from_slice(b"l");
                write_bencode_str(&mut buf, t);
                buf.extend_from_slice(b"e");
            }
            buf.extend_from_slice(b"e");
        }
        write_bencode_str(&mut buf, "info");
        buf.extend_from_slice(b"d");
        write_bencode_str(&mut buf, "length");
        buf.extend_from_slice(format!("i{length}e").as_bytes());
        write_bencode_str(&mut buf, "name");
        write_bencode_str(&mut buf, name);
        write_bencode_str(&mut buf, "piece length");
        buf.extend_from_slice(format!("i{piece_length}e").as_bytes());
        write_bencode_str(&mut buf, "pieces");
        buf.extend_from_slice(format!("{}:", pieces.len()).as_bytes());
        buf.extend_from_slice(&pieces);
        buf.extend_from_slice(b"ee");
        buf
    }

    /// Helper that builds a valid bencoded multi-file `.torrent` byte blob completely offline.
    fn make_multi_file_torrent(
        name: &str,
        files: &[(&[&str], u64)],
        piece_length: u32,
        private: bool,
    ) -> Vec<u8> {
        let total_len: u64 = files.iter().map(|(_, l)| *l).sum();
        let total_pieces = total_len.div_ceil(piece_length as u64) as usize;
        let pieces = vec![0xCDu8; total_pieces * 20];

        let mut buf = Vec::new();
        buf.extend_from_slice(b"d");
        write_bencode_str(&mut buf, "announce");
        write_bencode_str(&mut buf, "udp://tracker.example.com:6969/announce");
        write_bencode_str(&mut buf, "info");
        buf.extend_from_slice(b"d");
        write_bencode_str(&mut buf, "files");
        buf.extend_from_slice(b"l");
        for (path_parts, len) in files {
            buf.extend_from_slice(b"d");
            write_bencode_str(&mut buf, "length");
            buf.extend_from_slice(format!("i{len}e").as_bytes());
            write_bencode_str(&mut buf, "path");
            buf.extend_from_slice(b"l");
            for part in *path_parts {
                write_bencode_str(&mut buf, part);
            }
            buf.extend_from_slice(b"ee");
        }
        buf.extend_from_slice(b"e");
        write_bencode_str(&mut buf, "name");
        write_bencode_str(&mut buf, name);
        write_bencode_str(&mut buf, "piece length");
        buf.extend_from_slice(format!("i{piece_length}e").as_bytes());
        write_bencode_str(&mut buf, "pieces");
        buf.extend_from_slice(format!("{}:", pieces.len()).as_bytes());
        buf.extend_from_slice(&pieces);
        if private {
            write_bencode_str(&mut buf, "private");
            buf.extend_from_slice(b"i1e");
        }
        buf.extend_from_slice(b"ee");
        buf
    }

    fn write_bencode_str(buf: &mut Vec<u8>, s: &str) {
        buf.extend_from_slice(format!("{}:{}", s.len(), s).as_bytes());
    }

    #[test]
    fn detects_magnet_and_torrent_sources() {
        assert!(is_magnet_uri(
            "magnet:?xt=urn:btih:08ada5a7a6183aae1e09d831df6748d566095a10&dn=Sintel"
        ));
        assert!(is_magnet_uri(
            "MAGNET:?xt=urn:btih:08ada5a7a6183aae1e09d831df6748d566095a10"
        ));
        assert!(!is_magnet_uri("https://example.com/file.bin"));

        assert_eq!(
            detect_download_kind(
                "magnet:?xt=urn:btih:08ada5a7a6183aae1e09d831df6748d566095a10",
                None
            ),
            DownloadKind::Torrent
        );
        assert_eq!(
            detect_download_kind("https://releases.ubuntu.com/ubuntu.iso.torrent?dl=1", None),
            DownloadKind::Torrent
        );
        assert_eq!(
            detect_download_kind(r"C:\Users\Alice\Downloads\linux.torrent", None),
            DownloadKind::Torrent
        );
        assert_eq!(
            detect_download_kind("file:///C:/Users/Alice/linux.TORRENT", None),
            DownloadKind::Torrent
        );
        assert_eq!(
            detect_download_kind(
                "https://tracker.example.com/download?id=42",
                Some("application/x-bittorrent")
            ),
            DownloadKind::Torrent
        );
        // Existing HTTP/HLS/DASH detection remains unaffected
        assert_eq!(
            detect_download_kind("https://cdn.example.com/live/master.m3u8", None),
            DownloadKind::Hls
        );
        assert_eq!(
            detect_download_kind("https://cdn.example.com/vod/manifest.mpd", None),
            DownloadKind::Dash
        );
        assert_eq!(
            detect_download_kind("https://cdn.example.com/archive.zip", None),
            DownloadKind::Http
        );
    }

    #[test]
    fn infers_display_names_from_magnets_and_paths() {
        assert_eq!(
            infer_torrent_display_name(
                "magnet:?xt=urn:btih:08ada5a7a6183aae1e09d831df6748d566095a10&dn=Ubuntu+24.04%20LTS.iso"
            ),
            "Ubuntu 24.04 LTS.iso"
        );
        assert_eq!(
            infer_torrent_display_name(
                "magnet:?xt=urn:btih:08ada5a7a6183aae1e09d831df6748d566095a10"
            ),
            "Torrent (08ada5a7a618)"
        );
        assert_eq!(
            infer_torrent_display_name(r"C:\Downloads\debian-12.torrent"),
            "debian-12"
        );
        assert_eq!(
            infer_torrent_display_name("https://example.org/files/Arch%20Linux.iso.torrent"),
            "Arch Linux.iso"
        );
    }

    #[test]
    fn maps_piece_bitfield_to_coalesced_completed_ranges() {
        // 10 pieces of 100 bytes, last piece truncated to 50 bytes -> total 950 bytes
        // Bits (MSB0): byte0 = 1101_0011 (pieces 0,1,3,6,7), byte1 = 1100_0000 (pieces 8,9)
        let bitfield = [0b1101_0011u8, 0b1100_0000u8];
        let (ranges, done) = bitfield_to_completed_ranges(&bitfield, 10, 100, 950, None);
        assert_eq!(done, 7);
        assert_eq!(ranges, vec![(0, 200), (300, 400), (600, 950)]);

        // Partial file selection: only pieces 6..10 selected (350 bytes total: 100+100+100+50)
        // With pieces 6,7,8,9 all set -> single full range (0, 350)
        let (sel_ranges, sel_done) =
            bitfield_to_completed_ranges(&bitfield, 10, 100, 950, Some(&[6..10]));
        assert_eq!(sel_done, 4);
        assert_eq!(sel_ranges, vec![(0, 350)]);

        // Partial selection with gap: pieces 2..6 selected (400 bytes), only piece 3 set -> (100, 200)
        let (gap_ranges, gap_done) =
            bitfield_to_completed_ranges(&bitfield, 10, 100, 950, Some(&[2..6]));
        assert_eq!(gap_done, 1);
        assert_eq!(gap_ranges, vec![(100, 200)]);

        // Empty / zero guardrails
        assert_eq!(
            bitfield_to_completed_ranges(&[], 0, 16384, 0, None),
            (Vec::new(), 0)
        );
    }

    #[test]
    fn parses_single_and_multi_file_torrents_offline() {
        let single_bytes = make_single_file_torrent(
            "ubuntu-24.04.iso",
            100_000,
            32_768,
            &[
                "https://tracker1.example/announce",
                "udp://tracker2.example:6969/announce",
            ],
        );
        let probe = parse_torrent_bytes(&single_bytes, "ubuntu-24.04.iso.torrent").unwrap();
        assert_eq!(probe.name, "ubuntu-24.04.iso");
        assert_eq!(probe.total_bytes, 100_000);
        assert_eq!(probe.piece_length, 32_768);
        assert_eq!(probe.total_pieces, 4);
        assert_eq!(probe.info_hash.len(), 40);
        assert!(!probe.is_private);
        assert_eq!(probe.files.len(), 1);
        assert_eq!(probe.files[0].index, 0);
        assert_eq!(probe.files[0].path, "ubuntu-24.04.iso");
        assert_eq!(probe.files[0].length, 100_000);
        assert_eq!(probe.trackers.len(), 2);

        let multi_bytes = make_multi_file_torrent(
            "SampleBundle",
            &[
                (&["docs", "readme.txt"], 4_096),
                (&["bin", "app.exe"], 65_536),
            ],
            16_384,
            true,
        );
        let tmp = tempfile::tempdir().unwrap();
        let torrent_file = tmp.path().join("bundle.torrent");
        std::fs::write(&torrent_file, &multi_bytes).unwrap();

        let multi_probe = parse_torrent_file(&torrent_file).unwrap();
        assert_eq!(multi_probe.name, "SampleBundle");
        assert_eq!(multi_probe.total_bytes, 69_632);
        assert_eq!(multi_probe.piece_length, 16_384);
        assert_eq!(multi_probe.total_pieces, 5);
        assert!(multi_probe.is_private);
        assert_eq!(multi_probe.files.len(), 2);
        assert_eq!(multi_probe.files[0].index, 0);
        assert_eq!(multi_probe.files[0].length, 4_096);
        assert_eq!(multi_probe.files[1].index, 1);
        assert_eq!(multi_probe.files[1].length, 65_536);
    }

    #[test]
    fn settings_and_torrent_snapshot_serde_backwards_compat() {
        // Legacy settings.json without any torrent fields should deserialize cleanly with defaults
        let legacy_json = r#"{
            "default_save_dir": "C:\\Downloads",
            "max_concurrent_downloads": 3,
            "default_max_connections": 8,
            "global_speed_limit_bps": null,
            "auto_open_progress_dialog": true,
            "minimize_to_tray": true,
            "dark_mode": true
        }"#;
        let settings: EngineSettings = serde_json::from_str(legacy_json).unwrap();
        assert_eq!(settings.torrent_seeding_policy, SeedingPolicy::PauseOnComplete);
        assert_eq!(settings.torrent_download_limit_bps, None);
        assert_eq!(settings.torrent_upload_limit_bps, None);
        assert!(settings.torrent_enable_dht);
        assert!(settings.torrent_enable_utp);
        assert_eq!(settings.torrent_listen_port, 0);

        // Round-trip SeedToRatio policy
        let mut custom = settings;
        custom.torrent_seeding_policy = SeedingPolicy::SeedToRatio(1.5);
        custom.torrent_upload_limit_bps = Some(512 * 1024);
        custom.torrent_enable_dht = false;
        custom.torrent_listen_port = 6881;
        let encoded = serde_json::to_string(&custom).unwrap();
        let decoded: EngineSettings = serde_json::from_str(&encoded).unwrap();
        assert_eq!(
            decoded.torrent_seeding_policy,
            SeedingPolicy::SeedToRatio(1.5)
        );
        assert_eq!(decoded.torrent_upload_limit_bps, Some(512 * 1024));
        assert!(!decoded.torrent_enable_dht);
        assert_eq!(decoded.torrent_listen_port, 6881);
    }
}
