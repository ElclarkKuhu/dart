use crate::http::{build_header_map, build_worker_client, sanitize_filename};
use crate::scheduler::{ActiveControl, ControlSignal};
use crate::storage::ensure_free_disk_space;
use crate::stream::detect_stream_kind;
use crate::types::{
    DownloadId, DownloadKind, DownloadSnapshot, DownloadStatus, EngineSettings, SeedingPolicy,
    TorrentFileInfo, TorrentInfo, TorrentPeerInfo, TorrentProbe,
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
    ListenerMode, ListenerOptions, Magnet, ManagedTorrent, ManagedTorrentShared,
    PeerConnectionOptions, Session, SessionOptions, SessionPersistenceConfig, TorrentMetadata,
    TorrentStatsState,
};
use parking_lot::{Mutex, RwLock};
use percent_encoding::percent_decode_str;
use std::any::TypeId;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::IoSlice;
use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr};
use std::num::NonZeroU32;
use std::ops::Range;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, Instant};
use tokio::sync::Mutex as AsyncMutex;
use tracing::{debug, info, warn};
use url::Url;

const MAGNET_PROBE_TIMEOUT_SECS: u64 = 45;
const POLL_INTERVAL_MS: u64 = 250;
const PEER_POLL_INTERVAL_MS: u64 = 1000;
const MAX_UI_PEERS: usize = 100;
const PERSIST_INTERVAL_SECS: u64 = 5;

const DEFAULT_WRITE_CACHE_MB: u32 = 64;
const MAX_WRITE_CACHE_MB: u32 = 2048;
const WRITE_CACHE_MAX_EXTENT_BYTES: usize = 2 * 1024 * 1024;
const WRITE_CACHE_RECENT_WINDOW_SEQS: u64 = 64;
const WRITE_CACHE_SMALL_EXTENT_BYTES: usize = 256 * 1024;

const MIN_TORRENT_MAX_PEERS: usize = 16;
const MAX_TORRENT_MAX_PEERS: usize = 1000;
const CONCURRENT_INIT_LIMIT: usize = 2;
const PEER_CONNECT_TIMEOUT_SECS: u64 = 5;
const PEER_RW_TIMEOUT_SECS: u64 = 10;
const PEER_KEEP_ALIVE_SECS: u64 = 60;
const PEER_MAX_REQUEST_WINDOW: usize = 256;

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

/// Unified download kind detector covering BitTorrent, HLS, DASH, YTDL, and HTTP.
pub fn detect_download_kind(url: &str, content_type: Option<&str>) -> DownloadKind {
    if is_torrent_source(url, content_type) {
        return DownloadKind::Torrent;
    }
    if let Some(stream_kind) = detect_stream_kind(url, content_type) {
        return stream_kind;
    }
    if crate::ytdl::is_ytdl_url(url) {
        return DownloadKind::Ytdl;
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

fn write_cache_bytes_from_mb(mb: u32) -> usize {
    let clamped = mb.min(MAX_WRITE_CACHE_MB) as usize;
    clamped.saturating_mul(1024 * 1024)
}

fn clamp_max_peers(max_peers: u32) -> usize {
    (max_peers as usize).clamp(MIN_TORRENT_MAX_PEERS, MAX_TORRENT_MAX_PEERS)
}

trait FlushableStorage: Send + Sync {
    fn flush_all(&self) -> Result<()>;
    fn disk_io_bytes(&self) -> u64;
}

/// Tracks weak references to active buffered torrent storages so Dart can flush dirty
/// write-back caches cleanly on completion (including when staying live to seed).
#[derive(Default)]
struct FlushRegistry {
    entries: Mutex<HashMap<String, Weak<dyn FlushableStorage>>>,
}

impl FlushRegistry {
    fn register<T: FlushableStorage + 'static>(&self, info_hash: String, target: &Arc<T>) {
        let weak: Weak<T> = Arc::downgrade(target);
        let weak: Weak<dyn FlushableStorage> = weak;
        let mut map = self.entries.lock();
        map.retain(|_, w| w.strong_count() > 0);
        map.insert(info_hash.to_ascii_lowercase(), weak);
    }

    fn flush_torrent(&self, info_hash: &str) {
        let target = {
            let map = self.entries.lock();
            map.get(&info_hash.to_ascii_lowercase())
                .and_then(|w| w.upgrade())
        };
        if let Some(storage) = target {
            if let Err(err) = storage.flush_all() {
                warn!(info_hash, "Failed flushing torrent write cache: {err:#}");
            }
        }
    }

    fn disk_io_bytes(&self, info_hash: &str) -> u64 {
        let target = {
            let map = self.entries.lock();
            map.get(&info_hash.to_ascii_lowercase())
                .and_then(|w| w.upgrade())
        };
        target.map(|s| s.disk_io_bytes()).unwrap_or(0)
    }
}

struct DirtyExtent {
    data: Vec<u8>,
    last_seq: u64,
}

#[derive(Default)]
struct CacheState {
    dirty: HashMap<usize, BTreeMap<u64, DirtyExtent>>,
    dirty_bytes: usize,
    flushing: HashMap<usize, BTreeMap<u64, Arc<Vec<u8>>>>,
    flushing_bytes: usize,
    seq: u64,
}

/// Bounded RAM write-coalescing cache for BitTorrent piece/chunk writes.
///
/// Turns thousands of random 16 KiB BitTorrent chunk writes into large, sorted sequential
/// writes (up to 2 MiB per extent, flushed in `(file_id, offset)` elevator order) while
/// serving read-through overlays (`pread_exact`) directly from RAM so SHA-1 verification
/// and uploads never read stale bytes or hammer an HDD with read-after-write seeks.
///
/// Lock ordering invariant (deadlock-free):
/// - `flush_lock` is ALWAYS acquired before `state` whenever both are needed.
/// - `state` is NEVER held across `inner.*` disk I/O.
/// - `flushing` retains in-flight extents readable until `inner.pwrite_all` completes,
///   preventing read-miss races during concurrent disk flushes.
struct WriteBackCache {
    budget_bytes: usize,
    max_extent_bytes: usize,
    flush_lock: Mutex<()>,
    state: Mutex<CacheState>,
    disk_io_bytes: AtomicU64,
}

impl WriteBackCache {
    fn new(budget_bytes: usize) -> Self {
        Self::with_max_extent(budget_bytes, WRITE_CACHE_MAX_EXTENT_BYTES)
    }

    fn with_max_extent(budget_bytes: usize, max_extent_bytes: usize) -> Self {
        Self {
            budget_bytes,
            max_extent_bytes: max_extent_bytes.max(1),
            flush_lock: Mutex::new(()),
            state: Mutex::new(CacheState::default()),
            disk_io_bytes: AtomicU64::new(0),
        }
    }

    #[cfg(test)]
    fn dirty_bytes(&self) -> usize {
        self.state.lock().dirty_bytes
    }

    fn needs_soft_flush(&self) -> bool {
        if self.budget_bytes == 0 {
            return false;
        }
        let soft_limit = (self.budget_bytes / 4).saturating_mul(3);
        let st = self.state.lock();
        soft_limit > 0 && st.dirty_bytes >= soft_limit
    }

    fn read_through<S: TorrentStorage>(
        &self,
        inner: &S,
        file_id: usize,
        offset: u64,
        buf: &mut [u8],
    ) -> Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        if self.budget_bytes == 0 {
            inner.pread_exact(file_id, offset, buf)?;
            self.disk_io_bytes.fetch_add(buf.len() as u64, Ordering::Relaxed);
            return Ok(());
        }

        let gaps = {
            let st = self.state.lock();
            let mut covered: Vec<(usize, usize)> = Vec::new();
            let read_end = offset.saturating_add(buf.len() as u64);

            // Overlay older `flushing` extents first, then newer `dirty` extents so newer
            // writes always win if both layers touch the same byte range.
            if let Some(fmap) = st.flushing.get(&file_id) {
                if let Some((&s, data)) = fmap.range(..offset).next_back() {
                    overlay_slice(s, data.as_slice(), offset, read_end, buf, &mut covered);
                }
                for (&s, data) in fmap.range(offset..read_end) {
                    overlay_slice(s, data.as_slice(), offset, read_end, buf, &mut covered);
                }
            }
            if let Some(dmap) = st.dirty.get(&file_id) {
                if let Some((&s, ext)) = dmap.range(..offset).next_back() {
                    overlay_slice(s, &ext.data, offset, read_end, buf, &mut covered);
                }
                for (&s, ext) in dmap.range(offset..read_end) {
                    overlay_slice(s, &ext.data, offset, read_end, buf, &mut covered);
                }
            }
            compute_uncovered_gaps(&mut covered, buf.len())
        };

        for (g_start, g_end) in gaps {
            inner.pread_exact(
                file_id,
                offset.saturating_add(g_start as u64),
                &mut buf[g_start..g_end],
            )?;
            self.disk_io_bytes
                .fetch_add((g_end - g_start) as u64, Ordering::Relaxed);
        }
        Ok(())
    }

    fn write_slices<S: TorrentStorage>(
        &self,
        inner: &S,
        file_id: usize,
        offset: u64,
        slices: &[&[u8]],
    ) -> Result<usize> {
        let total_len: usize = slices.iter().map(|s| s.len()).sum();
        if total_len == 0 {
            return Ok(0);
        }
        if self.budget_bytes == 0 {
            if slices.len() == 2 {
                let n = inner.pwrite_all_vectored(
                    file_id,
                    offset,
                    [IoSlice::new(slices[0]), IoSlice::new(slices[1])],
                )?;
                self.disk_io_bytes.fetch_add(n as u64, Ordering::Relaxed);
                return Ok(n);
            }
            let mut cur = offset;
            for slice in slices {
                if !slice.is_empty() {
                    inner.pwrite_all(file_id, cur, slice)?;
                    self.disk_io_bytes
                        .fetch_add(slice.len() as u64, Ordering::Relaxed);
                    cur = cur.saturating_add(slice.len() as u64);
                }
            }
            return Ok(total_len);
        }

        let (dirty_now, total_buffered) = {
            let mut st = self.state.lock();
            st.seq = st.seq.wrapping_add(1);
            let seq = st.seq;
            let mut cur_off = offset;
            let max_ext = self.max_extent_bytes;
            {
                let CacheState {
                    dirty, dirty_bytes, ..
                } = &mut *st;
                let file_map = dirty.entry(file_id).or_default();
                for slice in slices {
                    if !slice.is_empty() {
                        insert_write(file_map, dirty_bytes, cur_off, slice, seq, max_ext);
                        cur_off = cur_off.saturating_add(slice.len() as u64);
                    }
                }
            }
            (st.dirty_bytes, st.dirty_bytes.saturating_add(st.flushing_bytes))
        };

        let hard_limit = self.budget_bytes;
        let soft_limit = (hard_limit / 4).saturating_mul(3);
        let low_watermark = hard_limit / 2;

        let _ = (soft_limit, dirty_now);
        if total_buffered >= hard_limit {
            self.flush_to_watermark(inner, low_watermark, true)?;
        }

        Ok(total_len)
    }

    fn flush_to_watermark<S: TorrentStorage>(
        &self,
        inner: &S,
        target_dirty_bytes: usize,
        blocking: bool,
    ) -> Result<()> {
        let _flush_guard = if blocking {
            self.flush_lock.lock()
        } else {
            match self.flush_lock.try_lock() {
                Some(g) => g,
                None => return Ok(()),
            }
        };

        let trigger_threshold = if blocking {
            self.budget_bytes
        } else {
            (self.budget_bytes / 4).saturating_mul(3)
        };

        let batch = {
            let mut st = self.state.lock();
            if st.dirty_bytes < trigger_threshold || st.dirty_bytes <= target_dirty_bytes {
                return Ok(());
            }
            let bytes_to_flush = st.dirty_bytes.saturating_sub(target_dirty_bytes);
            let current_seq = st.seq;

            // Prioritize extents that are large enough to flush sequentially or older than
            // actively filling chunks, then write the chosen batch in `(file_id, offset)` order.
            let mut candidates: Vec<(bool, u64, usize, u64, usize)> = Vec::new();
            for (&fid, fmap) in &st.dirty {
                for (&off, ext) in fmap {
                    let is_small_and_recent = ext.data.len() < WRITE_CACHE_SMALL_EXTENT_BYTES
                        && current_seq.saturating_sub(ext.last_seq) < WRITE_CACHE_RECENT_WINDOW_SEQS;
                    candidates.push((is_small_and_recent, ext.last_seq, fid, off, ext.data.len()));
                }
            }
            candidates.sort_unstable_by_key(|&(small_recent, last_seq, fid, off, _)| {
                (small_recent, last_seq, fid, off)
            });

            let mut chosen: Vec<(usize, u64)> = Vec::new();
            let mut picked_bytes = 0usize;
            for (_, _, fid, off, len) in candidates {
                chosen.push((fid, off));
                picked_bytes = picked_bytes.saturating_add(len);
                if picked_bytes >= bytes_to_flush {
                    break;
                }
            }
            // Sort into disk elevator order: ascending `(file_id, offset)`
            chosen.sort_unstable();

            let mut out: Vec<(usize, u64, Arc<Vec<u8>>)> = Vec::with_capacity(chosen.len());
            for (fid, off) in chosen {
                if let Some(ext) = remove_dirty_extent(&mut st, fid, off) {
                    let arc = Arc::new(ext.data);
                    let len = arc.len();
                    st.flushing
                        .entry(fid)
                        .or_default()
                        .insert(off, Arc::clone(&arc));
                    st.flushing_bytes = st.flushing_bytes.saturating_add(len);
                    out.push((fid, off, arc));
                }
            }
            out
        };

        self.write_flushing_batch(inner, &batch)
    }

    fn flush_file<S: TorrentStorage>(&self, inner: &S, file_id: usize) -> Result<()> {
        if self.budget_bytes == 0 {
            return Ok(());
        }
        let _flush_guard = self.flush_lock.lock();
        let batch = {
            let mut st = self.state.lock();
            let Some(fmap) = st.dirty.remove(&file_id) else {
                return Ok(());
            };
            let mut out = Vec::with_capacity(fmap.len());
            for (off, ext) in fmap {
                let len = ext.data.len();
                st.dirty_bytes = st.dirty_bytes.saturating_sub(len);
                let arc = Arc::new(ext.data);
                st.flushing
                    .entry(file_id)
                    .or_default()
                    .insert(off, Arc::clone(&arc));
                st.flushing_bytes = st.flushing_bytes.saturating_add(len);
                out.push((file_id, off, arc));
            }
            out
        };

        self.write_flushing_batch(inner, &batch)
    }

    fn flush_all<S: TorrentStorage>(&self, inner: &S) -> Result<()> {
        if self.budget_bytes == 0 {
            return Ok(());
        }
        let _flush_guard = self.flush_lock.lock();
        let batch = {
            let mut st = self.state.lock();
            if st.dirty.is_empty() {
                return Ok(());
            }
            let drained = std::mem::take(&mut st.dirty);
            st.dirty_bytes = 0;

            let mut out: Vec<(usize, u64, Arc<Vec<u8>>)> = Vec::new();
            for (fid, fmap) in drained {
                for (off, ext) in fmap {
                    let arc = Arc::new(ext.data);
                    let len = arc.len();
                    st.flushing
                        .entry(fid)
                        .or_default()
                        .insert(off, Arc::clone(&arc));
                    st.flushing_bytes = st.flushing_bytes.saturating_add(len);
                    out.push((fid, off, arc));
                }
            }
            out.sort_unstable_by_key(|&(fid, off, _)| (fid, off));
            out
        };

        self.write_flushing_batch(inner, &batch)
    }

    fn write_flushing_batch<S: TorrentStorage>(
        &self,
        inner: &S,
        batch: &[(usize, u64, Arc<Vec<u8>>)],
    ) -> Result<()> {
        for (idx, (fid, off, data)) in batch.iter().enumerate() {
            match inner.pwrite_all(*fid, *off, data.as_slice()) {
                Ok(()) => {
                    self.disk_io_bytes
                        .fetch_add(data.len() as u64, Ordering::Relaxed);
                    let mut st = self.state.lock();
                    remove_flushing_entry(&mut st, *fid, *off, data.len());
                }
                Err(err) => {
                    let mut st = self.state.lock();
                    for (rem_fid, rem_off, rem_data) in &batch[idx..] {
                        remove_flushing_entry(&mut st, *rem_fid, *rem_off, rem_data.len());
                        restore_unwritten_extent(
                            &mut st,
                            *rem_fid,
                            *rem_off,
                            rem_data.as_slice(),
                            self.max_extent_bytes,
                        );
                    }
                    return Err(err);
                }
            }
        }
        Ok(())
    }
}

fn remove_dirty_extent(st: &mut CacheState, file_id: usize, offset: u64) -> Option<DirtyExtent> {
    let (ext, now_empty) = {
        let fmap = st.dirty.get_mut(&file_id)?;
        let ext = fmap.remove(&offset)?;
        (ext, fmap.is_empty())
    };
    st.dirty_bytes = st.dirty_bytes.saturating_sub(ext.data.len());
    if now_empty {
        st.dirty.remove(&file_id);
    }
    Some(ext)
}

fn remove_flushing_entry(st: &mut CacheState, file_id: usize, offset: u64, len: usize) {
    let (removed, now_empty) = if let Some(fmap) = st.flushing.get_mut(&file_id) {
        let removed = fmap.remove(&offset).is_some();
        (removed, fmap.is_empty())
    } else {
        (false, false)
    };
    if removed {
        st.flushing_bytes = st.flushing_bytes.saturating_sub(len);
    }
    if now_empty {
        st.flushing.remove(&file_id);
    }
}

/// Restores bytes from a failed flush back into `st.dirty` ONLY for byte ranges not already
/// superseded by newer writes in `st.dirty`.
fn restore_unwritten_extent(
    st: &mut CacheState,
    file_id: usize,
    offset: u64,
    data: &[u8],
    max_extent: usize,
) {
    if data.is_empty() {
        return;
    }
    let end = offset.saturating_add(data.len() as u64);
    let mut already_dirty: Vec<(usize, usize)> = Vec::new();
    if let Some(dmap) = st.dirty.get(&file_id) {
        if let Some((&s, ext)) = dmap.range(..offset).next_back() {
            record_overlap(s, ext.data.len(), offset, end, &mut already_dirty);
        }
        for (&s, ext) in dmap.range(offset..end) {
            record_overlap(s, ext.data.len(), offset, end, &mut already_dirty);
        }
    }
    let missing = compute_uncovered_gaps(&mut already_dirty, data.len());
    if missing.is_empty() {
        return;
    }
    let seq = st.seq;
    let CacheState {
        dirty, dirty_bytes, ..
    } = st;
    let fmap = dirty.entry(file_id).or_default();
    for (g_start, g_end) in missing {
        insert_write(
            fmap,
            dirty_bytes,
            offset.saturating_add(g_start as u64),
            &data[g_start..g_end],
            seq,
            max_extent,
        );
    }
}

fn record_overlap(
    ext_start: u64,
    ext_len: usize,
    range_start: u64,
    range_end: u64,
    out: &mut Vec<(usize, usize)>,
) {
    let ext_end = ext_start.saturating_add(ext_len as u64);
    let ov_start = ext_start.max(range_start);
    let ov_end = ext_end.min(range_end);
    if ov_start < ov_end {
        out.push((
            (ov_start - range_start) as usize,
            (ov_end - range_start) as usize,
        ));
    }
}

fn overlay_slice(
    ext_start: u64,
    ext_data: &[u8],
    read_start: u64,
    read_end: u64,
    buf: &mut [u8],
    covered: &mut Vec<(usize, usize)>,
) {
    let ext_end = ext_start.saturating_add(ext_data.len() as u64);
    let ov_start = ext_start.max(read_start);
    let ov_end = ext_end.min(read_end);
    if ov_start < ov_end {
        let src_off = (ov_start - ext_start) as usize;
        let dst_off = (ov_start - read_start) as usize;
        let ov_len = (ov_end - ov_start) as usize;
        buf[dst_off..dst_off + ov_len].copy_from_slice(&ext_data[src_off..src_off + ov_len]);
        covered.push((dst_off, dst_off + ov_len));
    }
}

fn compute_uncovered_gaps(
    covered: &mut [(usize, usize)],
    total_len: usize,
) -> Vec<(usize, usize)> {
    if total_len == 0 {
        return Vec::new();
    }
    if covered.is_empty() {
        return vec![(0, total_len)];
    }
    covered.sort_unstable_by_key(|&(s, _)| s);
    let mut gaps = Vec::new();
    let mut cursor = 0usize;
    for &(s, e) in covered.iter() {
        if s > cursor {
            gaps.push((cursor, s.min(total_len)));
        }
        if e > cursor {
            cursor = e.min(total_len);
        }
        if cursor >= total_len {
            break;
        }
    }
    if cursor < total_len {
        gaps.push((cursor, total_len));
    }
    gaps
}

/// Inserts `[offset, offset + data.len())` into a non-overlapping sorted extent map,
/// coalescing adjacent spans up to `max_extent` bytes and keeping `dirty_bytes` exact.
fn insert_write(
    map: &mut BTreeMap<u64, DirtyExtent>,
    dirty_bytes: &mut usize,
    offset: u64,
    data: &[u8],
    seq: u64,
    max_extent: usize,
) {
    if data.is_empty() {
        return;
    }
    let new_start = offset;
    let new_end = offset.saturating_add(data.len() as u64);

    // Fast path 1: overwrite strictly inside an existing extent in-place (zero allocation).
    if let Some((&s, ext)) = map.range_mut(..=new_start).next_back() {
        let e = s.saturating_add(ext.data.len() as u64);
        if new_end <= e {
            let rel_start = (new_start - s) as usize;
            let rel_end = (new_end - s) as usize;
            ext.data[rel_start..rel_end].copy_from_slice(data);
            ext.last_seq = seq;
            return;
        }
    }

    // Fast path 2: sequential append onto the immediately preceding extent (no overlap ahead).
    let has_overlap_ahead = map.range(new_start..new_end).next().is_some();
    if !has_overlap_ahead {
        let merged = if let Some((&s, ext)) = map.range_mut(..new_start).next_back() {
            let e = s.saturating_add(ext.data.len() as u64);
            if e == new_start && ext.data.len().saturating_add(data.len()) <= max_extent {
                ext.data.extend_from_slice(data);
                ext.last_seq = seq;
                *dirty_bytes = dirty_bytes.saturating_add(data.len());
                Some((s, s.saturating_add(ext.data.len() as u64), ext.data.len()))
            } else {
                None
            }
        } else {
            None
        };
        if let Some((s, merged_end, cur_len)) = merged {
            let can_merge_next = map
                .get(&merged_end)
                .is_some_and(|next| cur_len.saturating_add(next.data.len()) <= max_extent);
            if can_merge_next {
                if let Some(next) = map.remove(&merged_end) {
                    if let Some(ext_mut) = map.get_mut(&s) {
                        ext_mut.data.extend_from_slice(&next.data);
                        ext_mut.last_seq = seq;
                    }
                }
            }
            return;
        }
    }

    // General path: split/remove any overlapping entries, then insert & coalesce adjacencies.
    let mut overlap_keys = Vec::new();
    if let Some((&s, ext)) = map.range(..new_start).next_back() {
        if s.saturating_add(ext.data.len() as u64) > new_start {
            overlap_keys.push(s);
        }
    }
    for (&s, _) in map.range(new_start..new_end) {
        overlap_keys.push(s);
    }

    let mut left_prefix: Option<(u64, Vec<u8>, u64)> = None;
    let mut right_suffix: Option<(u64, Vec<u8>, u64)> = None;

    for k in overlap_keys {
        if let Some(ext) = map.remove(&k) {
            *dirty_bytes = dirty_bytes.saturating_sub(ext.data.len());
            let e = k.saturating_add(ext.data.len() as u64);
            if k < new_start {
                let keep_len = (new_start - k) as usize;
                left_prefix = Some((k, ext.data[..keep_len].to_vec(), ext.last_seq));
            }
            if e > new_end {
                let skip_len = (new_end - k) as usize;
                right_suffix = Some((new_end, ext.data[skip_len..].to_vec(), ext.last_seq));
            }
        }
    }

    if let Some((ls, ldata, lseq)) = left_prefix {
        *dirty_bytes = dirty_bytes.saturating_add(ldata.len());
        map.insert(
            ls,
            DirtyExtent {
                data: ldata,
                last_seq: lseq,
            },
        );
    }
    if let Some((rs, rdata, rseq)) = right_suffix {
        *dirty_bytes = dirty_bytes.saturating_add(rdata.len());
        map.insert(
            rs,
            DirtyExtent {
                data: rdata,
                last_seq: rseq,
            },
        );
    }

    let mut inserted_start = new_start;
    let mut merged_into_left = false;
    if let Some((&ls, lext)) = map.range_mut(..new_start).next_back() {
        if ls.saturating_add(lext.data.len() as u64) == new_start
            && lext.data.len().saturating_add(data.len()) <= max_extent
        {
            lext.data.extend_from_slice(data);
            lext.last_seq = seq;
            *dirty_bytes = dirty_bytes.saturating_add(data.len());
            inserted_start = ls;
            merged_into_left = true;
        }
    }
    if !merged_into_left {
        *dirty_bytes = dirty_bytes.saturating_add(data.len());
        map.insert(
            new_start,
            DirtyExtent {
                data: data.to_vec(),
                last_seq: seq,
            },
        );
    }

    let cur_len = map.get(&inserted_start).map(|e| e.data.len()).unwrap_or(0);
    let can_merge_right = map
        .get(&new_end)
        .is_some_and(|r| cur_len.saturating_add(r.data.len()) <= max_extent);
    if can_merge_right {
        if let Some(right) = map.remove(&new_end) {
            if let Some(cur) = map.get_mut(&inserted_start) {
                cur.data.extend_from_slice(&right.data);
                cur.last_seq = seq;
            }
        }
    }
}

struct BufferedCore<S: TorrentStorage> {
    inner: S,
    cache: WriteBackCache,
    bg_flush_in_flight: AtomicBool,
}

impl<S: TorrentStorage> BufferedCore<S> {
    fn new(inner: S, budget_bytes: usize) -> Self {
        Self {
            inner,
            cache: WriteBackCache::new(budget_bytes),
            bg_flush_in_flight: AtomicBool::new(false),
        }
    }

    #[cfg(test)]
    fn with_max_extent(inner: S, budget_bytes: usize, max_extent_bytes: usize) -> Self {
        Self {
            inner,
            cache: WriteBackCache::with_max_extent(budget_bytes, max_extent_bytes),
            bg_flush_in_flight: AtomicBool::new(false),
        }
    }
}

impl<S: TorrentStorage + 'static> BufferedCore<S> {
    fn maybe_spawn_bg_flush(self: &Arc<Self>) {
        if !self.cache.needs_soft_flush() {
            return;
        }
        if self
            .bg_flush_in_flight
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_err()
        {
            return;
        }
        let core = Arc::clone(self);
        let low = core.cache.budget_bytes / 2;
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            rt.spawn_blocking(move || {
                let _ = core.cache.flush_to_watermark(&core.inner, low, false);
                core.bg_flush_in_flight.store(false, Ordering::Release);
            });
        } else {
            let _ = self.cache.flush_to_watermark(&self.inner, low, false);
            self.bg_flush_in_flight.store(false, Ordering::Release);
        }
    }
}

impl<S: TorrentStorage> FlushableStorage for BufferedCore<S> {
    fn flush_all(&self) -> Result<()> {
        self.cache.flush_all(&self.inner)
    }

    fn disk_io_bytes(&self) -> u64 {
        self.cache.disk_io_bytes.load(Ordering::Relaxed)
    }
}

/// Storage wrapper around `librqbit`'s `FilesystemStorageFactory` providing:
/// 1. Pre-allocation free-disk-space verification during `init()`.
/// 2. Bounded RAM write-coalescing cache (`WriteBackCache`) to eliminate HDD random-16K
///    write-stall cliffs while preserving 100% read-through consistency for SHA-1 checks.
/// 3. Transparent `is_type_id()` forwarding so `librqbit`'s JSON session persistence and
///    `.bitv` fastresume remain 100% compatible.
#[derive(Clone)]
struct DartSparseStorageFactory {
    inner: FilesystemStorageFactory,
    space_check_dir: Option<PathBuf>,
    only_files: Option<Vec<usize>>,
    budget_source: Arc<AtomicUsize>,
    flush_registry: Option<Arc<FlushRegistry>>,
}

impl Default for DartSparseStorageFactory {
    fn default() -> Self {
        Self {
            inner: FilesystemStorageFactory::default(),
            space_check_dir: None,
            only_files: None,
            budget_source: Arc::new(AtomicUsize::new(write_cache_bytes_from_mb(
                DEFAULT_WRITE_CACHE_MB,
            ))),
            flush_registry: None,
        }
    }
}

impl DartSparseStorageFactory {
    fn for_session(budget_source: Arc<AtomicUsize>, flush_registry: Arc<FlushRegistry>) -> Self {
        Self {
            inner: FilesystemStorageFactory::default(),
            space_check_dir: None,
            only_files: None,
            budget_source,
            flush_registry: Some(flush_registry),
        }
    }

    fn with_space_check(
        output_folder: PathBuf,
        only_files: Option<Vec<usize>>,
        budget_source: Arc<AtomicUsize>,
        flush_registry: Arc<FlushRegistry>,
    ) -> Self {
        Self {
            inner: FilesystemStorageFactory::default(),
            space_check_dir: Some(output_folder),
            only_files,
            budget_source,
            flush_registry: Some(flush_registry),
        }
    }
}

impl StorageFactory for DartSparseStorageFactory {
    type Storage = DartSparseStorage<FilesystemStorage>;

    fn create(
        &self,
        shared: &ManagedTorrentShared,
        metadata: &TorrentMetadata,
    ) -> Result<Self::Storage> {
        let inner = self.inner.create(shared, metadata)?;
        let budget = self.budget_source.load(Ordering::Relaxed);
        Ok(DartSparseStorage {
            core: Arc::new(BufferedCore::new(inner, budget)),
            space_check_dir: self.space_check_dir.clone(),
            only_files: self.only_files.clone(),
            budget_source: Arc::clone(&self.budget_source),
            flush_registry: self.flush_registry.clone(),
            info_hash: Mutex::new(None),
        })
    }

    fn is_type_id(&self, type_id: TypeId) -> bool {
        self.inner.is_type_id(type_id)
    }

    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}

struct DartSparseStorage<S: TorrentStorage + 'static> {
    core: Arc<BufferedCore<S>>,
    space_check_dir: Option<PathBuf>,
    only_files: Option<Vec<usize>>,
    budget_source: Arc<AtomicUsize>,
    flush_registry: Option<Arc<FlushRegistry>>,
    info_hash: Mutex<Option<String>>,
}

impl<S: TorrentStorage + 'static> Drop for DartSparseStorage<S> {
    fn drop(&mut self) {
        if let Err(err) = self.core.flush_all() {
            debug!("Best-effort write cache flush on Drop failed: {err:#}");
        }
    }
}

impl<S: TorrentStorage + 'static> TorrentStorage for DartSparseStorage<S> {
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
        {
            let core = Arc::get_mut(&mut self.core)
                .ok_or_else(|| anyhow!("Buffered storage core unexpectedly shared during init"))?;
            core.inner.init(shared, metadata)?;
        }
        let hash = shared.info_hash.as_string();
        *self.info_hash.lock() = Some(hash.clone());
        if let Some(ref reg) = self.flush_registry {
            reg.register(hash, &self.core);
        }
        Ok(())
    }

    fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> Result<()> {
        self.core
            .cache
            .read_through(&self.core.inner, file_id, offset, buf)
    }

    fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> Result<()> {
        self.core
            .cache
            .write_slices(&self.core.inner, file_id, offset, &[buf])?;
        self.core.maybe_spawn_bg_flush();
        Ok(())
    }

    fn pwrite_all_vectored(
        &self,
        file_id: usize,
        offset: u64,
        bufs: [IoSlice<'_>; 2],
    ) -> Result<usize> {
        let n = self
            .core
            .cache
            .write_slices(&self.core.inner, file_id, offset, &[&bufs[0], &bufs[1]])?;
        self.core.maybe_spawn_bg_flush();
        Ok(n)
    }

    fn remove_file(&self, file_id: usize, filename: &Path) -> Result<()> {
        // Flush any dirty buffered writes for this file before deletion so no stale
        // cached extents survive and deletion failure cannot lose buffered data.
        let _ = self.core.cache.flush_file(&self.core.inner, file_id);
        self.core.inner.remove_file(file_id, filename)
    }

    fn remove_directory_if_empty(&self, path: &Path) -> Result<()> {
        self.core.inner.remove_directory_if_empty(path)
    }

    fn ensure_file_length(&self, file_id: usize, length: u64) -> Result<()> {
        self.core.cache.flush_file(&self.core.inner, file_id)?;
        self.core.inner.ensure_file_length(file_id, length)
    }

    fn take(&self) -> Result<Box<dyn TorrentStorage>> {
        self.core.flush_all()?;
        let inner_taken = self.core.inner.take()?;
        let next_budget = self.budget_source.load(Ordering::Relaxed);
        let next_core = Arc::new(BufferedCore::new(inner_taken, next_budget));
        let hash_opt = self.info_hash.lock().clone();
        if let Some(ref hash) = hash_opt {
            if let Some(ref reg) = self.flush_registry {
                reg.register(hash.clone(), &next_core);
            }
        }
        Ok(Box::new(DartSparseStorage {
            core: next_core,
            space_check_dir: None,
            only_files: None,
            budget_source: Arc::clone(&self.budget_source),
            flush_registry: self.flush_registry.clone(),
            info_hash: Mutex::new(hash_opt),
        }))
    }
}

#[derive(Debug, Clone)]
struct RawPeerSample {
    addr: String,
    state: &'static str,
    transport: Option<String>,
    client_name: Option<String>,
    fetched_bytes: u64,
    uploaded_bytes: u64,
    pieces: u32,
    connections: u32,
    errors: u32,
}

#[derive(Debug, Default)]
struct PeerSpeedTracker {
    prev: HashMap<String, (u64, u64)>,
    last_sample_at: Option<Instant>,
}

impl PeerSpeedTracker {
    fn update(
        &mut self,
        samples: Vec<RawPeerSample>,
        now: Instant,
        max_peers: usize,
    ) -> Vec<TorrentPeerInfo> {
        let elapsed_secs = self
            .last_sample_at
            .map(|prev_at| now.saturating_duration_since(prev_at).as_secs_f64())
            .unwrap_or(0.0);
        let can_compute_delta = self.last_sample_at.is_some() && elapsed_secs >= 0.05;

        let mut next_prev = HashMap::with_capacity(samples.len());
        let mut peers = Vec::with_capacity(samples.len());

        for s in samples {
            next_prev.insert(s.addr.clone(), (s.fetched_bytes, s.uploaded_bytes));
            let is_live = s.state == "live";
            let (down_speed_bps, up_speed_bps) = if can_compute_delta && is_live {
                let (prev_down, prev_up) = self.prev.get(&s.addr).copied().unwrap_or((0, 0));
                let down_delta = s.fetched_bytes.saturating_sub(prev_down);
                let up_delta = s.uploaded_bytes.saturating_sub(prev_up);
                (
                    (down_delta as f64 / elapsed_secs).round() as u64,
                    (up_delta as f64 / elapsed_secs).round() as u64,
                )
            } else {
                (0, 0)
            };

            peers.push(TorrentPeerInfo {
                addr: s.addr,
                state: s.state.to_string(),
                transport: s.transport,
                client_name: s.client_name,
                fetched_bytes: s.fetched_bytes,
                uploaded_bytes: s.uploaded_bytes,
                down_speed_bps,
                up_speed_bps,
                pieces: s.pieces,
                connections: s.connections,
                errors: s.errors,
            });
        }

        peers.sort_by(|a, b| {
            peer_state_sort_rank(&a.state)
                .cmp(&peer_state_sort_rank(&b.state))
                .then_with(|| b.down_speed_bps.cmp(&a.down_speed_bps))
                .then_with(|| b.up_speed_bps.cmp(&a.up_speed_bps))
                .then_with(|| b.fetched_bytes.cmp(&a.fetched_bytes))
                .then_with(|| a.addr.cmp(&b.addr))
        });
        peers.truncate(max_peers);

        self.prev = next_prev;
        self.last_sample_at = Some(now);
        peers
    }
}

fn peer_state_sort_rank(state: &str) -> u8 {
    match state {
        "live" => 0,
        "connecting" => 1,
        "queued" => 2,
        "not needed" => 3,
        _ => 4,
    }
}

fn collect_peer_samples(handle: &ManagedTorrent) -> Vec<RawPeerSample> {
    let Some(live) = handle.live() else {
        return Vec::new();
    };
    let snap = live.per_peer_stats_snapshot(
        serde_json::from_str(r#"{"state":"all"}"#).unwrap_or_default(),
    );
    snap.peers
        .into_iter()
        .map(|(addr, ps)| RawPeerSample {
            addr,
            state: ps.state,
            transport: ps.conn_kind.map(|k| k.to_string()),
            client_name: ps.client_name,
            fetched_bytes: ps.counters.fetched_bytes,
            uploaded_bytes: ps.counters.uploaded_bytes,
            pieces: ps.counters.downloaded_and_checked_pieces,
            connections: ps
                .counters
                .connections
                .saturating_add(ps.counters.incoming_connections),
            errors: ps.counters.errors,
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TorrentTransportConfig {
    enable_dht: bool,
    enable_utp: bool,
    enable_upnp: bool,
    listen_port: u16,
    max_peers: usize,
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
            enable_upnp: s.torrent_enable_upnp,
            listen_port: s.torrent_listen_port,
            max_peers: clamp_max_peers(s.torrent_max_peers),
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
    write_cache_budget_bytes: Arc<AtomicUsize>,
    flush_registry: Arc<FlushRegistry>,
}

impl TorrentRuntime {
    pub fn new(data_dir: PathBuf) -> Self {
        Self {
            data_dir,
            slot: AsyncMutex::new(None),
            session_mirror: RwLock::new(None),
            write_cache_budget_bytes: Arc::new(AtomicUsize::new(write_cache_bytes_from_mb(
                DEFAULT_WRITE_CACHE_MB,
            ))),
            flush_registry: Arc::new(FlushRegistry::default()),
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

    fn flush_torrent_cache(&self, info_hash: &str) {
        self.flush_registry.flush_torrent(info_hash);
    }

    fn torrent_disk_io_bytes(&self, info_hash: &str) -> u64 {
        self.flush_registry.disk_io_bytes(info_hash)
    }

    /// Applies updated global/torrent rate limits and write-cache budget synchronously.
    pub fn apply_live_rate_limits(&self, settings: &EngineSettings) {
        self.write_cache_budget_bytes.store(
            write_cache_bytes_from_mb(settings.torrent_write_cache_mb),
            Ordering::Relaxed,
        );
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

        self.write_cache_budget_bytes.store(
            write_cache_bytes_from_mb(settings.torrent_write_cache_mb),
            Ordering::Relaxed,
        );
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
        let session = build_session(
            &default_output,
            &torrents_dir,
            settings,
            &transport_cfg,
            &self.write_cache_budget_bytes,
            &self.flush_registry,
        )
        .await?;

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
    budget_source: &Arc<AtomicUsize>,
    flush_registry: &Arc<FlushRegistry>,
) -> Result<Arc<Session>> {
    let peer_opts = PeerConnectionOptions {
        connect_timeout: Some(Duration::from_secs(PEER_CONNECT_TIMEOUT_SECS)),
        read_write_timeout: Some(Duration::from_secs(PEER_RW_TIMEOUT_SECS)),
        keep_alive_interval: Some(Duration::from_secs(PEER_KEEP_ALIVE_SECS)),
        max_request_window: Some(PEER_MAX_REQUEST_WINDOW),
    };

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
            enable_upnp_port_forwarding: transport_cfg.enable_upnp,
            ipv4_only: !transport_cfg.enable_dual_stack,
            ..Default::default()
        }),
        connect: Some(ConnectionOptions {
            enable_tcp: true,
            proxy_url: transport_cfg.socks_proxy.clone(),
            peer_opts: Some(peer_opts),
        }),
        default_storage_factory: Some(
            DartSparseStorageFactory::for_session(
                Arc::clone(budget_source),
                Arc::clone(flush_registry),
            )
            .boxed(),
        ),
        concurrent_init_limit: Some(CONCURRENT_INIT_LIMIT),
        peer_limit: Some(transport_cfg.max_peers),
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
                    &runtime,
                    torrent_bytes,
                    initial_peers,
                    &probe,
                    &save_dir,
                    explicit_filename.as_deref(),
                    selected_files.clone(),
                    per_dl_limit,
                    per_ul_limit,
                    clamp_max_peers(settings.torrent_max_peers),
                    &snapshot,
                )
                .await?
            }
        } else {
            add_resolved_torrent_to_session(
                &session,
                &runtime,
                torrent_bytes,
                initial_peers,
                &probe,
                &save_dir,
                explicit_filename.as_deref(),
                selected_files.clone(),
                per_dl_limit,
                per_ul_limit,
                clamp_max_peers(settings.torrent_max_peers),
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
    let _started_at = Instant::now();
    let handle_info_hash = handle.info_hash().as_string();
    let _initial_progress = handle.stats().progress_bytes;
    let mut last_session_uploaded = handle.stats().uploaded_bytes;
    let mut last_history_tick = Instant::now();
    let mut last_telemetry_tick = Instant::now();
    let mut last_disk_bytes = runtime.torrent_disk_io_bytes(&handle_info_hash);
    let mut telemetry = crate::types::SmartTelemetry::new();
    let mut last_persist_tick = Instant::now();
    let mut last_peer_tick: Option<Instant> = None;
    let mut peer_tracker = PeerSpeedTracker::default();
    let mut last_bitfield_key: Option<(u64, Option<Vec<usize>>)> = None;
    let mut was_already_completed = handle.stats().finished;
    let mut flushed_on_finish = was_already_completed;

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
                        t.peers.clear();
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
                        t.peers.clear();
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

        let t_dt = last_telemetry_tick.elapsed().as_secs_f64();
        last_telemetry_tick = Instant::now();
        let cur_disk = runtime.torrent_disk_io_bytes(&handle_info_hash);
        let disk_delta = cur_disk.saturating_sub(last_disk_bytes);
        last_disk_bytes = cur_disk;
        let rem_bytes = if stats.finished {
            Some(0)
        } else if stats.total_bytes >= stats.progress_bytes {
            Some(stats.total_bytes - stats.progress_bytes)
        } else {
            None
        };
        let t_sample = telemetry.update(t_dt, down_bps, rem_bytes, disk_delta);
        let eta_secs = if stats.finished { None } else { t_sample.eta_secs };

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

        // Map verified piece bitfield into Dart's `completed_ranges` segment map only when
        // verified byte progress or selected file mask actually changed.
        let current_only = handle.only_files();
        let bitfield_key = (stats.progress_bytes, current_only.clone());
        let bitfield_result = if last_bitfield_key.as_ref() != Some(&bitfield_key) {
            let selected_ranges_opt: Option<Vec<Range<u32>>> = current_only.as_ref().map(|sel| {
                file_piece_ranges
                    .iter()
                    .filter(|(idx, _)| sel.contains(idx))
                    .map(|(_, r)| r.clone())
                    .collect()
            });
            let computed = api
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
            if computed.is_some() {
                last_bitfield_key = Some(bitfield_key);
            }
            computed
        } else {
            None
        };

        // Sample per-peer telemetry once per second while the torrent is live.
        let updated_peers: Option<Vec<TorrentPeerInfo>> = if live_handle.is_some()
            && last_peer_tick
                .is_none_or(|t| t.elapsed() >= Duration::from_millis(PEER_POLL_INTERVAL_MS))
        {
            let now = Instant::now();
            last_peer_tick = Some(now);
            let samples = collect_peer_samples(&handle);
            Some(peer_tracker.update(samples, now, MAX_UI_PEERS))
        } else {
            None
        };

        let effective_policy = {
            let mut snap = snapshot.write();
            snap.total_bytes = Some(stats.total_bytes);
            snap.downloaded_bytes = stats.progress_bytes;
            snap.instant_speed_bps = t_sample.instant_bps;
            snap.avg_speed_bps = t_sample.avg_bps;
            snap.disk_io_bps = t_sample.disk_io_bps;
            snap.eta_secs = eta_secs;
            snap.active_connections = peers_connected.min(u8::MAX as u32) as u8;
            snap.target_connections = snap.active_connections;

            if last_history_tick.elapsed() >= Duration::from_secs(1) {
                last_history_tick = Instant::now();
                if snap.speed_history.len() >= 120 {
                    snap.speed_history.remove(0);
                }
                snap.speed_history.push(t_sample.instant_bps);
            }

            if let Some((ranges, done_pieces)) = bitfield_result {
                snap.completed_ranges = ranges;
                snap.segments_done = Some(done_pieces as usize);
                if let Some(t) = &mut snap.torrent {
                    t.completed_pieces = done_pieces;
                }
            }

            let policy_override = {
                let t = snap.torrent.get_or_insert_with(TorrentInfo::default);
                t.upload_speed_bps = up_bps;
                t.uploaded_bytes = base_uploaded_bytes;
                t.share_ratio = share_ratio;
                t.peers_connected = peers_connected;
                t.peers_total = peers_total;
                t.seeders = seeders;
                t.selected_files = current_only.clone();
                if let Some(peers) = updated_peers {
                    t.peers = peers;
                }

                for file in &mut t.files {
                    if let Some(&done) = stats.file_progress.get(file.index) {
                        file.downloaded_bytes = done.min(file.length);
                    }
                    file.selected = current_only
                        .as_ref()
                        .is_none_or(|sel| sel.contains(&file.index));
                }
                t.seeding_policy_override
            };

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

        // Ensure all buffered writes hit disk immediately upon completion (even when seeding).
        if stats.finished && !flushed_on_finish {
            flushed_on_finish = true;
            runtime.flush_torrent_cache(&handle_info_hash);
        }

        // Evaluate seeding policy once all selected files are verified
        if stats.finished {
            let should_finish = match effective_policy {
                SeedingPolicy::PauseOnComplete => true,
                SeedingPolicy::KeepSeeding => false,
                SeedingPolicy::SeedToRatio(target) => share_ratio >= target.max(0.0),
            };

            if should_finish {
                let tid = handle.id();
                drop(live_handle);
                drop(handle);
                let _ = session.delete(TorrentIdOrHash::Id(tid), false).await;
                {
                    let mut snap = snapshot.write();
                    snap.status = DownloadStatus::Completed;
                    snap.downloaded_bytes = stats.total_bytes;
                    snap.instant_speed_bps = 0;
                    snap.disk_io_bps = 0;
                    snap.active_connections = 0;
                    snap.eta_secs = None;
                    if snap.completed_at.is_none() {
                        snap.completed_at = Some(Utc::now());
                    }
                    if let Some(t) = &mut snap.torrent {
                        t.upload_speed_bps = 0;
                        t.peers_connected = 0;
                        t.seeders = 0;
                        t.peers.clear();
                    }
                }
                persist_cb();
                info!(
                    id = %id,
                    info_hash = %handle_info_hash,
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
    runtime: &TorrentRuntime,
    torrent_bytes: Bytes,
    initial_peers: Option<Vec<SocketAddr>>,
    probe: &TorrentProbe,
    save_dir: &Path,
    explicit_filename: Option<&str>,
    selected_files: Option<Vec<usize>>,
    per_dl_limit: Option<u64>,
    per_ul_limit: Option<u64>,
    max_peers: usize,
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

    let storage_factory = DartSparseStorageFactory::with_space_check(
        output_folder.clone(),
        selected_files.clone(),
        Arc::clone(&runtime.write_cache_budget_bytes),
        Arc::clone(&runtime.flush_registry),
    );

    let opts = AddTorrentOptions {
        paused: false,
        overwrite: true,
        only_files: selected_files,
        output_folder: Some(output_folder.to_string_lossy().into_owned()),
        initial_peers,
        peer_limit: Some(max_peers),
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
        assert_eq!(settings.torrent_write_cache_mb, 64);
        assert_eq!(settings.torrent_max_peers, 200);
        assert!(settings.torrent_enable_upnp);

        // Round-trip SeedToRatio policy & performance tuning fields
        let mut custom = settings;
        custom.torrent_seeding_policy = SeedingPolicy::SeedToRatio(1.5);
        custom.torrent_upload_limit_bps = Some(512 * 1024);
        custom.torrent_enable_dht = false;
        custom.torrent_listen_port = 6881;
        custom.torrent_write_cache_mb = 128;
        custom.torrent_max_peers = 250;
        custom.torrent_enable_upnp = false;
        let encoded = serde_json::to_string(&custom).unwrap();
        let decoded: EngineSettings = serde_json::from_str(&encoded).unwrap();
        assert_eq!(
            decoded.torrent_seeding_policy,
            SeedingPolicy::SeedToRatio(1.5)
        );
        assert_eq!(decoded.torrent_upload_limit_bps, Some(512 * 1024));
        assert!(!decoded.torrent_enable_dht);
        assert_eq!(decoded.torrent_listen_port, 6881);
        assert_eq!(decoded.torrent_write_cache_mb, 128);
        assert_eq!(decoded.torrent_max_peers, 250);
        assert!(!decoded.torrent_enable_upnp);

        // Ephemeral peer list MUST NOT serialize into downloads.json
        let mut tinfo = TorrentInfo::default();
        tinfo.info_hash = "08ada5a7a6183aae1e09d831df6748d566095a10".to_string();
        tinfo.peers.push(TorrentPeerInfo {
            addr: "198.51.100.10:51413".to_string(),
            state: "live".to_string(),
            transport: Some("tcp".to_string()),
            client_name: Some("qBittorrent/4.6.5".to_string()),
            fetched_bytes: 1_048_576,
            uploaded_bytes: 0,
            down_speed_bps: 524_288,
            up_speed_bps: 0,
            pieces: 4,
            connections: 1,
            errors: 0,
        });
        let t_json = serde_json::to_string(&tinfo).unwrap();
        assert!(!t_json.contains("198.51.100.10"));
        assert!(!t_json.contains("\"peers\""));
        let t_decoded: TorrentInfo = serde_json::from_str(&t_json).unwrap();
        assert!(t_decoded.peers.is_empty());
    }

    #[derive(Default)]
    struct MemState {
        files: HashMap<usize, Vec<u8>>,
        write_ops: Vec<(usize, u64, usize)>,
        read_ops: Vec<(usize, u64, usize)>,
        removed_files: Vec<usize>,
        taken_count: usize,
    }

    #[derive(Clone, Default)]
    struct MemStorage {
        state: Arc<Mutex<MemState>>,
    }

    impl MemStorage {
        fn prefill(&self, file_id: usize, data: Vec<u8>) {
            self.state.lock().files.insert(file_id, data);
        }

        fn snapshot_file(&self, file_id: usize) -> Vec<u8> {
            self.state
                .lock()
                .files
                .get(&file_id)
                .cloned()
                .unwrap_or_default()
        }

        fn write_ops(&self) -> Vec<(usize, u64, usize)> {
            self.state.lock().write_ops.clone()
        }

        fn read_ops(&self) -> Vec<(usize, u64, usize)> {
            self.state.lock().read_ops.clone()
        }
    }

    impl TorrentStorage for MemStorage {
        fn init(&mut self, _shared: &ManagedTorrentShared, _metadata: &TorrentMetadata) -> Result<()> {
            Ok(())
        }

        fn pread_exact(&self, file_id: usize, offset: u64, buf: &mut [u8]) -> Result<()> {
            let mut st = self.state.lock();
            st.read_ops.push((file_id, offset, buf.len()));
            let file = st
                .files
                .get(&file_id)
                .ok_or_else(|| anyhow!("missing file {file_id}"))?;
            let start = offset as usize;
            let end = start + buf.len();
            if end > file.len() {
                bail!("unexpected eof reading {start}..{end} from len {}", file.len());
            }
            buf.copy_from_slice(&file[start..end]);
            Ok(())
        }

        fn pwrite_all(&self, file_id: usize, offset: u64, buf: &[u8]) -> Result<()> {
            let mut st = self.state.lock();
            st.write_ops.push((file_id, offset, buf.len()));
            let file = st.files.entry(file_id).or_default();
            let start = offset as usize;
            let end = start + buf.len();
            if end > file.len() {
                file.resize(end, 0);
            }
            file[start..end].copy_from_slice(buf);
            Ok(())
        }

        fn remove_file(&self, file_id: usize, _filename: &Path) -> Result<()> {
            let mut st = self.state.lock();
            st.removed_files.push(file_id);
            st.files.remove(&file_id);
            Ok(())
        }

        fn remove_directory_if_empty(&self, _path: &Path) -> Result<()> {
            Ok(())
        }

        fn ensure_file_length(&self, file_id: usize, length: u64) -> Result<()> {
            let mut st = self.state.lock();
            let file = st.files.entry(file_id).or_default();
            file.resize(length as usize, 0);
            Ok(())
        }

        fn take(&self) -> Result<Box<dyn TorrentStorage>> {
            self.state.lock().taken_count += 1;
            Ok(Box::new(MemStorage {
                state: Arc::clone(&self.state),
            }))
        }
    }

    fn make_test_storage(
        mem: MemStorage,
        budget: usize,
        max_extent: usize,
        registry: Option<Arc<FlushRegistry>>,
        hash: Option<&str>,
    ) -> DartSparseStorage<MemStorage> {
        let core = Arc::new(BufferedCore::with_max_extent(mem, budget, max_extent));
        if let (Some(reg), Some(h)) = (&registry, hash) {
            reg.register(h.to_string(), &core);
        }
        DartSparseStorage {
            core,
            space_check_dir: None,
            only_files: None,
            budget_source: Arc::new(AtomicUsize::new(budget)),
            flush_registry: registry,
            info_hash: Mutex::new(hash.map(ToString::to_string)),
        }
    }

    #[test]
    fn write_cache_coalesces_contiguous_and_out_of_order_writes() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<DartSparseStorage<FilesystemStorage>>();
        assert_send_sync::<DartSparseStorage<MemStorage>>();
        assert_send_sync::<DartSparseStorageFactory>();

        let mem = MemStorage::default();
        let storage = make_test_storage(mem.clone(), 512 * 1024, 256 * 1024, None, None);

        // Write 8 x 16 KiB chunks out of order (bridging gaps) via vectored writes.
        let chunk = 16 * 1024usize;
        let mut expected = vec![0u8; chunk * 8];
        for (i, b) in expected.iter_mut().enumerate() {
            *b = ((i * 31 + 7) & 0xFF) as u8;
        }

        let order = [0usize, 2, 1, 5, 4, 3, 7, 6];
        for idx in order {
            let start = idx * chunk;
            let slice = &expected[start..start + chunk];
            let (a, b) = slice.split_at(10_000);
            let written = storage
                .pwrite_all_vectored(0, start as u64, [IoSlice::new(a), IoSlice::new(b)])
                .unwrap();
            assert_eq!(written, chunk);
        }

        // Still well below budget: zero disk writes yet!
        assert!(mem.write_ops().is_empty());
        assert_eq!(storage.core.cache.dirty_bytes(), expected.len());

        // Read-through serves 100% from RAM with ZERO disk reads!
        let mut readback = vec![0u8; expected.len()];
        storage.pread_exact(0, 0, &mut readback).unwrap();
        assert_eq!(readback, expected);
        assert!(mem.read_ops().is_empty());

        // Explicit flush coalesces all 8 out-of-order chunks into ONE single 128 KiB disk write!
        storage.core.flush_all().unwrap();
        assert_eq!(storage.core.cache.dirty_bytes(), 0);
        assert_eq!(mem.write_ops(), vec![(0, 0, expected.len())]);
        assert_eq!(mem.snapshot_file(0), expected);
    }

    #[test]
    fn write_cache_read_through_partial_overlap_and_uncached_gaps() {
        let mem = MemStorage::default();
        // Disk initially holds 1024 bytes of 0xAA
        mem.prefill(0, vec![0xAA; 1024]);
        let storage = make_test_storage(mem.clone(), 64 * 1024, 4096, None, None);

        // Buffer dirty extents: [100..300) = 0xBB, [500..700) = 0xCC
        storage.pwrite_all(0, 100, &[0xBB; 200]).unwrap();
        storage.pwrite_all(0, 500, &[0xCC; 200]).unwrap();
        assert_eq!(storage.core.cache.dirty_bytes(), 400);

        // Interior overwrite inside [100..300): [150..250) = 0xDD (dirty_bytes unchanged)
        storage.pwrite_all(0, 150, &[0xDD; 100]).unwrap();
        assert_eq!(storage.core.cache.dirty_bytes(), 400);

        // Spanning overlap across [250..550) = 0xEE -> merges [100..300) and [500..700) into [100..700)
        storage.pwrite_all(0, 250, &[0xEE; 300]).unwrap();
        assert_eq!(storage.core.cache.dirty_bytes(), 600);

        // Write extending PAST disk EOF: [900..1200) = 0xFF
        storage.pwrite_all(0, 900, &[0xFF; 300]).unwrap();
        assert_eq!(storage.core.cache.dirty_bytes(), 900);

        // Read [0..1200): must combine disk gaps ([0..100), [700..900)) with RAM overlays,
        // without failing with UnexpectedEof on the buffered tail [1024..1200)!
        let mut full = vec![0u8; 1200];
        storage.pread_exact(0, 0, &mut full).unwrap();

        let mut expected = vec![0xAA; 1024];
        expected.resize(1200, 0);
        expected[100..150].fill(0xBB);
        expected[150..250].fill(0xDD);
        expected[250..550].fill(0xEE);
        expected[550..700].fill(0xCC);
        expected[900..1200].fill(0xFF);
        assert_eq!(full, expected);

        // Only the two uncached gaps ([0..100) and [700..900)) should have been read from disk!
        assert_eq!(mem.read_ops(), vec![(0, 0, 100), (0, 700, 200)]);
    }

    #[test]
    fn write_cache_evicts_and_flushes_sorted_under_budget() {
        let mem = MemStorage::default();
        // 4 KiB budget, 1 KiB max extent
        let storage = make_test_storage(mem.clone(), 4096, 1024, None, None);

        // Write 8 x 1 KiB extents in reverse file/offset order to trigger budget evictions
        let writes: Vec<(usize, u64, u8)> = vec![
            (2, 2048, 0x11),
            (0, 3072, 0x22),
            (1, 1024, 0x33),
            (0, 0, 0x44),
            (2, 0, 0x55),
            (1, 0, 0x66),
            (0, 1024, 0x77),
            (0, 2048, 0x88),
        ];

        for &(fid, off, byte) in &writes {
            storage.pwrite_all(fid, off, &vec![byte; 1024]).unwrap();
            assert!(
                storage.core.cache.dirty_bytes() <= 4096,
                "dirty bytes {} exceeded budget 4096",
                storage.core.cache.dirty_bytes()
            );
        }

        // At least one automatic flush must have occurred before explicit flush
        assert!(!mem.write_ops().is_empty());

        // Every extent must read back accurately while some are on disk and some remain in RAM
        for &(fid, off, byte) in &writes {
            let mut buf = vec![0u8; 1024];
            storage.pread_exact(fid, off, &mut buf).unwrap();
            assert!(buf.iter().all(|&b| b == byte));
        }

        // Final flush clears remaining dirty bytes in ascending `(file_id, offset)` order
        let ops_before_final = mem.write_ops().len();
        storage.core.flush_all().unwrap();
        let all_ops = mem.write_ops();
        let final_batch = &all_ops[ops_before_final..];
        assert!(final_batch.len() >= 2);
        for pair in final_batch.windows(2) {
            assert!(
                (pair[0].0, pair[0].1) <= (pair[1].0, pair[1].1),
                "final flush batch not sorted in elevator order: {final_batch:?}"
            );
        }
        assert_eq!(storage.core.cache.dirty_bytes(), 0);
        assert_eq!(mem.snapshot_file(0).len(), 4096);
        assert_eq!(mem.snapshot_file(1).len(), 2048);
        assert_eq!(mem.snapshot_file(2).len(), 3072);
    }

    #[test]
    fn write_cache_flushes_on_drop_take_remove_file_and_registry() {
        // 1. remove_file flushes file 0 and leaves file 1 dirty
        let mem = MemStorage::default();
        let storage = make_test_storage(mem.clone(), 64 * 1024, 4096, None, None);
        storage.pwrite_all(0, 0, &[0x12; 256]).unwrap();
        storage.pwrite_all(1, 0, &[0x34; 512]).unwrap();
        storage.remove_file(0, Path::new("file0.bin")).unwrap();
        assert_eq!(storage.core.cache.dirty_bytes(), 512);
        assert_eq!(mem.state.lock().removed_files, vec![0]);

        // 2. take() flushes remaining dirty data AND preserves buffering on the returned storage
        let taken = storage.take().unwrap();
        assert_eq!(storage.core.cache.dirty_bytes(), 0);
        assert_eq!(mem.snapshot_file(1), vec![0x34; 512]);
        assert_eq!(mem.state.lock().taken_count, 1);

        // Write through the taken storage and drop it -> Drop must flush to disk!
        taken.pwrite_all(1, 512, &[0x56; 256]).unwrap();
        assert_eq!(mem.snapshot_file(1).len(), 512);
        drop(taken);
        assert_eq!(mem.snapshot_file(1).len(), 768);
        assert_eq!(&mem.snapshot_file(1)[512..768], &[0x56; 256]);

        // 3. FlushRegistry flushes on demand (used when torrent completes & enters Seeding)
        let reg = Arc::new(FlushRegistry::default());
        let mem2 = MemStorage::default();
        let storage2 = make_test_storage(
            mem2.clone(),
            64 * 1024,
            4096,
            Some(Arc::clone(&reg)),
            Some("deadbeef"),
        );
        storage2.pwrite_all(0, 0, &[0x99; 1024]).unwrap();
        assert!(mem2.write_ops().is_empty());
        reg.flush_torrent("DEADBEEF");
        assert_eq!(storage2.core.cache.dirty_bytes(), 0);
        assert_eq!(mem2.snapshot_file(0), vec![0x99; 1024]);

        // 4. budget == 0 bypasses cache completely (direct unbuffered mode)
        let mem3 = MemStorage::default();
        let direct = make_test_storage(mem3.clone(), 0, 4096, None, None);
        direct.pwrite_all(0, 0, &[0x7A; 128]).unwrap();
        assert_eq!(direct.core.cache.dirty_bytes(), 0);
        assert_eq!(mem3.write_ops(), vec![(0, 0, 128)]);
    }

    #[test]
    fn write_cache_concurrent_readers_and_writers_race_free() {
        let mem = MemStorage::default();
        // Small 16 KiB budget so concurrent writers trigger frequent overlapping flushes
        let storage = Arc::new(make_test_storage(mem.clone(), 16 * 1024, 4096, None, None));

        let num_threads = 4usize;
        let pieces_per_thread = 16usize;
        let piece_size = 4096usize;

        let mut handles = Vec::new();
        for tid in 0..num_threads {
            let st = Arc::clone(&storage);
            handles.push(std::thread::spawn(move || {
                for p in 0..pieces_per_thread {
                    let piece_idx = tid * pieces_per_thread + p;
                    let base_off = (piece_idx * piece_size) as u64;
                    let tag = ((piece_idx % 251) + 1) as u8;
                    let payload = vec![tag; piece_size];

                    // Write piece in 4 x 1 KiB chunks (simulating BitTorrent sub-piece writes)
                    for c in 0..4 {
                        let c_off = c * 1024;
                        let part = &payload[c_off..c_off + 1024];
                        let (a, b) = part.split_at(500);
                        st.pwrite_all_vectored(
                            0,
                            base_off + c_off as u64,
                            [IoSlice::new(a), IoSlice::new(b)],
                        )
                        .unwrap();
                    }

                    // Immediately read back entire piece (simulating SHA-1 piece hash check)
                    let mut verify = vec![0u8; piece_size];
                    st.pread_exact(0, base_off, &mut verify).unwrap();
                    assert_eq!(verify, payload, "mismatch verifying piece {piece_idx}");
                }
            }));
        }

        for h in handles {
            h.join().unwrap();
        }

        storage.core.flush_all().unwrap();
        let disk = mem.snapshot_file(0);
        assert_eq!(disk.len(), num_threads * pieces_per_thread * piece_size);
        for piece_idx in 0..(num_threads * pieces_per_thread) {
            let tag = ((piece_idx % 251) + 1) as u8;
            let start = piece_idx * piece_size;
            assert!(
                disk[start..start + piece_size].iter().all(|&b| b == tag),
                "disk corruption in piece {piece_idx}"
            );
        }
    }

    #[test]
    fn peer_speed_tracker_computes_deltas_sorts_and_caps() {
        let mut tracker = PeerSpeedTracker::default();
        let t0 = Instant::now();

        let make_sample = |addr: &str, state: &'static str, fetched: u64, uploaded: u64| {
            RawPeerSample {
                addr: addr.to_string(),
                state,
                transport: (state == "live").then(|| "tcp".to_string()),
                client_name: (state == "live").then(|| "qBittorrent/4.6.5".to_string()),
                fetched_bytes: fetched,
                uploaded_bytes: uploaded,
                pieces: (fetched / 16384) as u32,
                connections: 1,
                errors: u32::from(state == "dead"),
            }
        };

        // Tick 0: initial sample establishes baseline -> speeds must be 0 (no artificial spike)
        let first = tracker.update(
            vec![
                make_sample("1.1.1.1:6881", "live", 100_000, 10_000),
                make_sample("2.2.2.2:6881", "live", 50_000, 5_000),
                make_sample("3.3.3.3:6881", "connecting", 0, 0),
                make_sample("4.4.4.4:6881", "dead", 200_000, 0),
            ],
            t0,
            100,
        );
        assert_eq!(first.len(), 4);
        assert!(first.iter().all(|p| p.down_speed_bps == 0 && p.up_speed_bps == 0));
        // Sorted: live (by fetched desc) -> connecting -> dead
        assert_eq!(first[0].addr, "1.1.1.1:6881");
        assert_eq!(first[1].addr, "2.2.2.2:6881");
        assert_eq!(first[2].addr, "3.3.3.3:6881");
        assert_eq!(first[3].addr, "4.4.4.4:6881");

        // Tick 1 (+2 seconds): peer 2.2.2.2 surges ahead, peer 4.4.4.4 stays dead (0 B/s),
        // new peer 5.5.5.5 connects and immediately fetches 400_000 bytes (200_000 B/s).
        let t1 = t0 + Duration::from_secs(2);
        let second = tracker.update(
            vec![
                make_sample("1.1.1.1:6881", "live", 300_000, 30_000), // +200k down / 2s = 100_000 B/s
                make_sample("2.2.2.2:6881", "live", 1_050_000, 5_000), // +1M down / 2s = 500_000 B/s
                make_sample("3.3.3.3:6881", "queued", 0, 0),
                make_sample("4.4.4.4:6881", "dead", 250_000, 0), // non-live -> forced 0 B/s
                make_sample("5.5.5.5:6881", "live", 400_000, 0), // new -> 200_000 B/s
            ],
            t1,
            100,
        );
        assert_eq!(second[0].addr, "2.2.2.2:6881");
        assert_eq!(second[0].down_speed_bps, 500_000);
        assert_eq!(second[1].addr, "5.5.5.5:6881");
        assert_eq!(second[1].down_speed_bps, 200_000);
        assert_eq!(second[2].addr, "1.1.1.1:6881");
        assert_eq!(second[2].down_speed_bps, 100_000);
        assert_eq!(second[2].up_speed_bps, 10_000);
        assert_eq!(second[3].addr, "3.3.3.3:6881");
        assert_eq!(second[4].addr, "4.4.4.4:6881");
        assert_eq!(second[4].down_speed_bps, 0);

        // Cap check: 120 peers truncated to top 100
        let many: Vec<RawPeerSample> = (0..120)
            .map(|i| make_sample(&format!("10.0.0.{i}:6881"), "live", (i as u64) * 1000, 0))
            .collect();
        let capped = tracker.update(many, t1 + Duration::from_secs(1), MAX_UI_PEERS);
        assert_eq!(capped.len(), MAX_UI_PEERS);
        assert_eq!(capped[0].addr, "10.0.0.119:6881");
    }
}
