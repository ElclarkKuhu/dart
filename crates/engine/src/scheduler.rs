use crate::http::{
    CapturedHttpHint, build_header_map, build_worker_client, build_worker_client_pinned,
    get_http_config, probe_url_for_download, synthesize_captured_probe,
};
use crate::limiter::{TokenBucket, acquire_both, adaptive_slice_bytes};
use crate::ranges::RangeSet;
use crate::storage::{HttpWriteCache, MetaCheckpoint, PositionalWriter, StageOutcome, http_write_cache_bytes_from_mb, meta_path_for};
use crate::types::{
    DownloadId, DownloadKind, DownloadSnapshot, DownloadStatus, ProbeResult, WorkerSnapshot,
    WorkerState,
};
use anyhow::{Context, Result, anyhow, bail};
use chrono::Utc;
use futures_util::StreamExt;
use parking_lot::{Mutex, RwLock};
use reqwest::{Client, StatusCode};
use reqwest::header::RANGE;
use std::collections::{HashMap, VecDeque};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::Notify;
use tracing::{debug, info, warn};

const WRITE_BUFFER_BYTES: usize = 2 * 1024 * 1024; // 2 MiB reusable double-buffer per worker (direct mode)
const WORKER_STAGE_BYTES: usize = 512 * 1024; // 512 KiB staging buffer per worker when RAM write cache is enabled
const CHECKPOINT_INTERVAL: Duration = Duration::from_secs(5);
const MIN_STEAL_REMAINING: u64 = 256 * 1024; // 256 KiB minimum slice on normal steal
const MIN_STRAGGLER_STEAL_REMAINING: u64 = 128 * 1024; // 128 KiB minimum slice on slow straggler
const MAX_SLICE_BYTES: u64 = 8 * 1024 * 1024; // 8 MiB target slice for keep-alive reuse
const ALIGN_BOUNDARY: u64 = 64 * 1024; // 64 KiB alignment
const STALL_TIMEOUT_MS: u64 = 6_000;

fn align_up_64k(val: u64) -> u64 {
    ((val + ALIGN_BOUNDARY - 1) / ALIGN_BOUNDARY) * ALIGN_BOUNDARY
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ControlSignal {
    Run,
    Pause,
    Cancel,
}

pub struct ActiveControl {
    pub signal: AtomicU8,
    pub notify: Notify,
    pub per_download_limiter: Arc<TokenBucket>,
}

impl ActiveControl {
    pub fn new(speed_limit_bps: Option<u64>) -> Arc<Self> {
        Arc::new(Self {
            signal: AtomicU8::new(ControlSignal::Run as u8),
            notify: Notify::new(),
            per_download_limiter: TokenBucket::new(speed_limit_bps),
        })
    }

    pub fn current_signal(&self) -> ControlSignal {
        match self.signal.load(Ordering::Acquire) {
            1 => ControlSignal::Pause,
            2 => ControlSignal::Cancel,
            _ => ControlSignal::Run,
        }
    }

    pub fn request_pause(&self) {
        self.signal.store(ControlSignal::Pause as u8, Ordering::Release);
        self.notify.notify_waiters();
    }

    pub fn request_cancel(&self) {
        self.signal.store(ControlSignal::Cancel as u8, Ordering::Release);
        self.notify.notify_waiters();
    }

    pub fn is_stopping(&self) -> bool {
        self.current_signal() != ControlSignal::Run
    }
}

struct WorkerTrack {
    id: u32,
    start: AtomicU64,
    current: AtomicU64,
    end: AtomicU64,
    flushed_up_to: AtomicU64,
    bytes_downloaded: AtomicU64,
    speed_bps: AtomicU64,
    last_bytes_snapshot: AtomicU64,
    last_byte_ms: AtomicU64,
    state: AtomicU8,
    finished: AtomicBool,
    abort_worker: AtomicBool,
    abort_notify: Notify,
}

impl WorkerTrack {
    fn new(id: u32, now_elapsed_ms: u64) -> Arc<Self> {
        Arc::new(Self {
            id,
            start: AtomicU64::new(0),
            current: AtomicU64::new(0),
            end: AtomicU64::new(0),
            flushed_up_to: AtomicU64::new(0),
            bytes_downloaded: AtomicU64::new(0),
            speed_bps: AtomicU64::new(0),
            last_bytes_snapshot: AtomicU64::new(0),
            last_byte_ms: AtomicU64::new(now_elapsed_ms),
            state: AtomicU8::new(WorkerState::Connecting as u8),
            finished: AtomicBool::new(false),
            abort_worker: AtomicBool::new(false),
            abort_notify: Notify::new(),
        })
    }

    fn set_state(&self, s: WorkerState) {
        self.state.store(s as u8, Ordering::Release);
    }

    fn get_state(&self) -> WorkerState {
        match self.state.load(Ordering::Acquire) {
            0 => WorkerState::Connecting,
            1 => WorkerState::Downloading,
            2 => WorkerState::Stealing,
            3 => WorkerState::Throttled,
            4 => WorkerState::Retrying,
            _ => WorkerState::Done,
        }
    }

    fn in_flight_bytes(&self) -> u64 {
        let cur = self.current.load(Ordering::Acquire);
        let flushed = self.flushed_up_to.load(Ordering::Acquire);
        cur.saturating_sub(flushed)
    }

    fn assign_range(&self, start: u64, end: u64, now_elapsed_ms: u64) {
        // Store end first so readers never observe current > end spuriously
        self.end.store(end, Ordering::Release);
        self.start.store(start, Ordering::Release);
        self.flushed_up_to.store(start, Ordering::Release);
        self.current.store(start, Ordering::Release);
        self.last_byte_ms.store(now_elapsed_ms, Ordering::Release);
    }
}

struct Coordinator {
    start_instant: Instant,
    url: String,
    final_url: String,
    host: Option<String>,
    resolved_addrs: RwLock<Vec<SocketAddr>>,
    warm_client: Mutex<Option<(Client, Option<SocketAddr>)>>,
    initial_stream: Mutex<Option<(u64, reqwest::Response)>>,
    filename: String,
    headers: HashMap<String, String>,
    force_http1: bool,
    total_size: u64,
    max_connections: u8,
    etag: Option<String>,
    last_modified: Option<String>,
    write_cache: Arc<HttpWriteCache>,
    bg_flush_task: Mutex<Option<tokio::task::JoinHandle<()>>>,
    /// Byte ranges durably written to disk (used for `.dart.meta` checkpoints and final verify).
    committed: Mutex<RangeSet>,
    committed_version: AtomicU64,
    /// Byte ranges received into RAM cache or disk (used for gap recovery, completion, and live UI segments).
    received: Mutex<RangeSet>,
    received_version: AtomicU64,
    pending_gaps: Mutex<Vec<(u64, u64)>>,
    workers: Mutex<Vec<Arc<WorkerTrack>>>,
    next_worker_id: AtomicU64,
    target_connections: AtomicU8,
    learned_ceiling: AtomicU8,
    last_throttle_ms: AtomicU64,
    cooldown_until_ms: AtomicU64,
    fatal_error: Mutex<Option<String>>,
    global_limiter: Arc<TokenBucket>,
    control: Arc<ActiveControl>,
}

impl Coordinator {
    fn elapsed_ms(&self) -> u64 {
        self.start_instant.elapsed().as_millis() as u64
    }

    fn commit_ranges(&self, ranges: &[(u64, u64)]) {
        if ranges.is_empty() {
            return;
        }
        let mut committed = self.committed.lock();
        let mut changed = false;
        for &(start, end) in ranges {
            if start < end {
                committed.insert(start, end);
                changed = true;
            }
        }
        if changed {
            self.committed_version.fetch_add(1, Ordering::Release);
        }
    }

    fn return_gap(&self, start: u64, end: u64) {
        if start < end {
            let mut gaps = self.pending_gaps.lock();
            gaps.push((start, end));
        }
    }

    fn mark_received(&self, start: u64, end: u64) {
        if start < end {
            let mut received = self.received.lock();
            received.insert(start, end);
            self.received_version.fetch_add(1, Ordering::Release);
        }
    }

    fn committed_bytes(&self) -> u64 {
        self.committed.lock().total_bytes()
    }

    fn received_bytes(&self) -> u64 {
        self.received.lock().total_bytes()
    }

    fn is_complete(&self) -> bool {
        self.committed.lock().is_complete(self.total_size)
    }

    fn is_received_complete(&self) -> bool {
        self.received.lock().is_complete(self.total_size)
    }

    fn remaining_estimated_bytes(&self) -> u64 {
        let received = self.received_bytes();
        self.total_size.saturating_sub(received)
    }

    /// Claims an unclaimed gap (sized for keep-alive socket reuse) or steals half
    /// of the slowest/largest active worker's remaining byte range.
    fn claim_next_range(&self, thief: &WorkerTrack) -> Option<(u64, u64, bool)> {
        // 1. Check pending gaps first
        {
            let mut gaps = self.pending_gaps.lock();
            gaps.retain(|&(s, e)| s < e);
            if !gaps.is_empty() {
                let (idx, _) = gaps
                    .iter()
                    .enumerate()
                    .max_by_key(|(_, (s, e))| e - s)
                    .unwrap();
                let (s, e) = gaps.swap_remove(idx);
                let len = e - s;
                let effective_conns = (self
                    .target_connections
                    .load(Ordering::Acquire)
                    .max(self.max_connections) as u64)
                    .max(1);
                let max_slice = if self.total_size >= 256 * 1024 * 1024 {
                    16 * 1024 * 1024
                } else {
                    MAX_SLICE_BYTES
                };
                // Size slices so workers finish cleanly at EOF and reuse warm keep-alive sockets
                let ideal_slice = (self.total_size / (effective_conns * 2))
                    .clamp(1024 * 1024, max_slice);
                if len > ideal_slice + MIN_STEAL_REMAINING {
                    let split = align_up_64k(s + ideal_slice).min(e - MIN_STEAL_REMAINING);
                    if split > s && split < e {
                        gaps.push((split, e));
                        return Some((s, split, false));
                    }
                }
                return Some((s, e, false));
            }
        }

        // 2. Dynamic work-stealing from the active worker with the longest ETA.
        // Retry briefly if another thief concurrently won the CAS on the top victim.
        for _ in 0..3 {
            let best_victim: Option<(Arc<WorkerTrack>, bool)> = {
                let workers = self.workers.lock();
                let mut best: Option<(Arc<WorkerTrack>, f64, bool)> = None;

                for w in workers.iter() {
                    if w.id == thief.id
                        || w.finished.load(Ordering::Acquire)
                        || w.abort_worker.load(Ordering::Acquire)
                    {
                        continue;
                    }
                    let cur = w.current.load(Ordering::Acquire);
                    let end = w.end.load(Ordering::Acquire);
                    if end <= cur {
                        continue;
                    }
                    let remaining = end - cur;
                    let measured_speed = w.speed_bps.load(Ordering::Acquire);

                    let (eligible, score, is_straggler) = if measured_speed > 0 {
                        let eta_secs = (remaining as f64) / (measured_speed as f64);
                        // Don't break a fast worker's keep-alive connection if it will finish in <150 ms
                        if eta_secs < 0.15 {
                            (false, 0.0, false)
                        } else if remaining >= MIN_STEAL_REMAINING * 2 {
                            (true, eta_secs, false)
                        } else if eta_secs >= 0.5
                            && remaining >= MIN_STRAGGLER_STEAL_REMAINING * 2
                        {
                            (true, eta_secs, true)
                        } else {
                            (false, 0.0, false)
                        }
                    } else if remaining >= MIN_STEAL_REMAINING * 2 {
                        (true, (remaining as f64) / 65_536.0, false)
                    } else {
                        (false, 0.0, false)
                    };

                    if eligible && best.as_ref().map_or(true, |(_, s, _)| score > *s) {
                        best = Some((Arc::clone(w), score, is_straggler));
                    }
                }
                best.map(|(w, _, straggler)| (w, straggler))
            };

            let Some((victim, is_straggler)) = best_victim else {
                break;
            };

            let min_half = if is_straggler {
                ALIGN_BOUNDARY
            } else {
                192 * 1024
            };
            let min_rem = if is_straggler {
                MIN_STRAGGLER_STEAL_REMAINING * 2
            } else {
                MIN_STEAL_REMAINING * 2
            };

            loop {
                let cur = victim.current.load(Ordering::Acquire);
                let old_end = victim.end.load(Ordering::Acquire);
                if old_end <= cur || (old_end - cur) < min_rem {
                    break;
                }
                let mid = align_up_64k(cur + (old_end - cur) / 2);
                if mid <= cur + min_half || old_end.saturating_sub(mid) < min_half {
                    break;
                }
                if victim
                    .end
                    .compare_exchange(old_end, mid, Ordering::AcqRel, Ordering::Acquire)
                    .is_ok()
                {
                    return Some((mid, old_end, true));
                }
            }
        }

        None
    }

    fn build_checkpoint(&self) -> (MetaCheckpoint, PathBuf) {
        let ranges = self.committed.lock().to_vec();
        let cp = MetaCheckpoint {
            url: self.url.clone(),
            final_url: Some(self.final_url.clone()),
            filename: self.filename.clone(),
            total_size: Some(self.total_size),
            etag: self.etag.clone(),
            last_modified: self.last_modified.clone(),
            resumable: true,
            completed_ranges: ranges,
            headers: self.headers.clone(),
        };
        (cp, self.write_cache.meta_path().to_path_buf())
    }

    fn save_checkpoint_sync(&self) {
        let (cp, path) = self.build_checkpoint();
        if let Err(err) = cp.save_atomic(&path) {
            warn!("Failed to write meta checkpoint: {}", err);
        }
    }

    fn spawn_checkpoint(&self) -> tokio::task::JoinHandle<()> {
        let (cp, path) = self.build_checkpoint();
        tokio::task::spawn_blocking(move || {
            if let Err(err) = cp.save_atomic(&path) {
                warn!("Failed to write meta checkpoint: {}", err);
            }
        })
    }

    fn notify_throttle(&self) {
        let now = self.elapsed_ms();
        let prev_throttle = self.last_throttle_ms.load(Ordering::Acquire);
        if prev_throttle > 0 && now.saturating_sub(prev_throttle) < 1_200 {
            self.cooldown_until_ms.store(now + 4_000, Ordering::Release);
            return;
        }
        self.last_throttle_ms.store(now.max(1), Ordering::Release);

        let prev = self.target_connections.load(Ordering::Acquire);
        let downloading_now = self
            .workers
            .lock()
            .iter()
            .filter(|w| {
                !w.finished.load(Ordering::Acquire) && w.get_state() == WorkerState::Downloading
            })
            .count() as u8;

        let next = if downloading_now >= 1 {
            downloading_now.min(prev.saturating_sub(1).max(1))
        } else if prev > 4 {
            (prev / 2).max(2)
        } else {
            prev.saturating_sub(1).max(1)
        };

        self.target_connections.store(next, Ordering::Release);
        self.cooldown_until_ms.store(now + 4_000, Ordering::Release);

        if prev <= 6 || downloading_now >= 2 {
            let cur_ceil = self.learned_ceiling.load(Ordering::Acquire);
            let new_ceil = if cur_ceil == 0 {
                next
            } else {
                cur_ceil.min(next)
            };
            self.learned_ceiling.store(new_ceil, Ordering::Release);
        }

        warn!(
            "Server throttled (429/503): scaling connections {} -> {} (active downloading: {})",
            prev, next, downloading_now
        );
    }
}

struct RttTask(Option<tokio::task::JoinHandle<()>>);

impl RttTask {
    async fn finish(mut self) {
        if let Some(handle) = self.0.take() {
            let _ = tokio::time::timeout(Duration::from_millis(100), handle).await;
        }
    }
}

impl Drop for RttTask {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

pub(crate) async fn run_http_download(
    id: DownloadId,
    url: String,
    headers: HashMap<String, String>,
    save_dir: PathBuf,
    filename_override: Option<String>,
    max_connections: u8,
    captured_hint: Option<CapturedHttpHint>,
    global_limiter: Arc<TokenBucket>,
    control: Arc<ActiveControl>,
    snapshot: Arc<RwLock<DownloadSnapshot>>,
) -> Result<PathBuf> {
    if let Some(hint) = captured_hint.filter(|h| h.total_bytes > crate::http::SMALL_FILE_FAST_PATH_BYTES) {
        let synthesized =
            synthesize_captured_probe(&url, &headers, filename_override.as_deref(), &hint);
        match run_http_download_with_probe(
            id,
            url.clone(),
            headers.clone(),
            save_dir.clone(),
            filename_override.clone(),
            max_connections,
            synthesized,
            Arc::clone(&global_limiter),
            Arc::clone(&control),
            Arc::clone(&snapshot),
        )
        .await
        {
            Ok(path) => return Ok(path),
            Err(err) if !control.is_stopping() && snapshot.read().downloaded_bytes == 0 => {
                debug!(
                    "Captured fast-start failed before committing bytes ({}); falling back to full probe",
                    err
                );
            }
            Err(err) => return Err(err),
        }
    }

    {
        let mut snap = snapshot.write();
        snap.status = DownloadStatus::Probing;
        snap.workers.clear();
    }

    let probed = probe_url_for_download(&url, &headers).await?;
    run_http_download_with_probe(
        id,
        url,
        headers,
        save_dir,
        filename_override,
        max_connections,
        probed,
        global_limiter,
        control,
        snapshot,
    )
    .await
}

async fn run_http_download_with_probe(
    _id: DownloadId,
    url: String,
    headers: HashMap<String, String>,
    save_dir: PathBuf,
    filename_override: Option<String>,
    max_connections: u8,
    probed: crate::http::DownloadProbe,
    global_limiter: Arc<TokenBucket>,
    control: Arc<ActiveControl>,
    snapshot: Arc<RwLock<DownloadSnapshot>>,
) -> Result<PathBuf> {
    let probe: ProbeResult = probed.result;
    let warm_client = probed.warm_client;
    let initial_response = probed.initial_response;
    let initial_range_end = probed.initial_range_end;
    let dns_task = probed.dns_task;
    let rtt_updater = RttTask(probed.rtt_task.map(|task| {
        let snap_ref = Arc::clone(&snapshot);
        tokio::spawn(async move {
            if let Ok(Some(rtt)) = task.await {
                if let Some(info) = snap_ref.write().server_info.as_mut() {
                    info.rtt_ms = Some(rtt);
                }
            }
        })
    }));

    let mut effective_headers = headers;
    effective_headers.retain(|k, _| !k.trim().eq_ignore_ascii_case("user-agent"));
    effective_headers.insert("User-Agent".to_string(), probe.effective_user_agent.clone());

    let filename = filename_override
        .filter(|s| !s.trim().is_empty())
        .map(|s| crate::http::sanitize_filename(&s))
        .unwrap_or_else(|| probe.filename.clone());

    let meta_path = meta_path_for(&save_dir, &filename);
    let mut initial_ranges = RangeSet::new();
    let mut resuming = false;

    if probe.supports_range {
        if let (Some(total_size), Ok(meta)) = (probe.total_size, MetaCheckpoint::load(&meta_path)) {
            let etag_matches = match (&meta.etag, &probe.etag) {
                (Some(a), Some(b)) => a == b,
                (None, None) => true,
                _ => {
                    meta.last_modified == probe.last_modified && meta.total_size == Some(total_size)
                }
            };
            if meta.total_size == Some(total_size) && etag_matches {
                initial_ranges = meta.to_range_set();
                resuming = true;
                info!(
                    "Resuming {} from {}/{} bytes",
                    filename,
                    initial_ranges.total_bytes(),
                    total_size
                );
            }
        }
    }

    {
        let mut snap = snapshot.write();
        snap.kind = DownloadKind::Http;
        snap.filename = filename.clone();
        snap.final_url = Some(probe.final_url.clone());
        snap.save_path = save_dir.join(&filename);
        snap.total_bytes = probe.total_size;
        snap.resumable = probe.supports_range && probe.total_size.is_some();
        snap.etag = probe.etag.clone();
        snap.last_modified = probe.last_modified.clone();
        snap.downloaded_bytes = initial_ranges.total_bytes();
        snap.completed_ranges = initial_ranges.to_vec();
        snap.server_info = probe.server_info.clone();
        snap.status = DownloadStatus::Downloading;
    }

    if let Some(total_size) = probe.total_size {
        if total_size == 0 {
            drop(initial_response);
            drop(warm_client);
            let writer = PositionalWriter::open_or_create(&save_dir, &filename, Some(0), false)?;
            let overwrite = get_http_config().overwrite_existing;
            let final_path =
                tokio::task::spawn_blocking(move || writer.finalize_with_overwrite(overwrite))
                    .await??;
            rtt_updater.finish().await;
            {
                let mut snap = snapshot.write();
                snap.status = DownloadStatus::Completed;
                snap.save_path = final_path.clone();
                snap.downloaded_bytes = 0;
                snap.instant_speed_bps = 0;
                snap.disk_io_bps = 0;
                snap.eta_secs = Some(0);
                snap.active_connections = 0;
                snap.workers.clear();
                snap.completed_at = Some(Utc::now());
            }
            return Ok(final_path);
        }
        if probe.supports_range {
            if !resuming
                && total_size <= crate::http::SMALL_FILE_FAST_PATH_BYTES
                && initial_response.is_some()
            {
                drop(warm_client);
                if let Some(dt) = dns_task {
                    dt.abort();
                }
                return run_single_stream(
                    probe,
                    initial_response,
                    rtt_updater,
                    filename,
                    effective_headers,
                    save_dir,
                    global_limiter,
                    control,
                    snapshot,
                )
                .await;
            }
            let multi_initial_stream = if !resuming {
                match (initial_range_end, initial_response) {
                    (Some(end), Some(resp)) if end > 0 && end < total_size => Some((end, resp)),
                    _ => None,
                }
            } else {
                drop(initial_response);
                None
            };
            return run_multi_socket(
                url,
                probe,
                warm_client,
                multi_initial_stream,
                dns_task,
                rtt_updater,
                filename,
                effective_headers,
                save_dir,
                total_size,
                initial_ranges,
                resuming,
                max_connections.max(1),
                global_limiter,
                control,
                snapshot,
            )
            .await;
        }
    }

    drop(warm_client);
    if let Some(dt) = dns_task {
        dt.abort();
    }
    run_single_stream(
        probe,
        initial_response,
        rtt_updater,
        filename,
        effective_headers,
        save_dir,
        global_limiter,
        control,
        snapshot,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn run_multi_socket(
    original_url: String,
    probe: ProbeResult,
    warm_client: Option<(Client, Option<SocketAddr>)>,
    initial_stream: Option<(u64, reqwest::Response)>,
    dns_task: Option<tokio::task::JoinHandle<Vec<SocketAddr>>>,
    rtt_updater: RttTask,
    filename: String,
    headers: HashMap<String, String>,
    save_dir: PathBuf,
    total_size: u64,
    initial_ranges: RangeSet,
    resuming: bool,
    max_connections: u8,
    global_limiter: Arc<TokenBucket>,
    control: Arc<ActiveControl>,
    snapshot: Arc<RwLock<DownloadSnapshot>>,
) -> Result<PathBuf> {
    let cfg = get_http_config();
    let dir_open = save_dir.clone();
    let name_open = filename.clone();
    let writer = tokio::task::spawn_blocking(move || {
        PositionalWriter::open_or_create(&dir_open, &name_open, Some(total_size), resuming)
    })
    .await
    .context("Storage open task panicked")??;

    if initial_ranges.is_complete(total_size) {
        let final_path =
            tokio::task::spawn_blocking(move || writer.finalize_with_overwrite(cfg.overwrite_existing))
                .await??;
        rtt_updater.finish().await;
        {
            let mut snap = snapshot.write();
            snap.status = DownloadStatus::Completed;
            snap.save_path = final_path.clone();
            snap.downloaded_bytes = total_size;
            snap.instant_speed_bps = 0;
            snap.disk_io_bps = 0;
        snap.eta_secs = Some(0);
            snap.active_connections = 0;
            snap.workers.clear();
            snap.completed_ranges = vec![(0, total_size)];
            snap.completed_at = Some(Utc::now());
        }
        return Ok(final_path);
    }

    let mut missing_gaps = initial_ranges.missing_gaps(total_size);
    if let Some((prefix_end, _)) = initial_stream.as_ref() {
        // Reserve [0, prefix_end) for Worker #1's already-open 206 probe stream
        let mut adjusted = Vec::with_capacity(missing_gaps.len());
        for (s, e) in missing_gaps {
            if e <= *prefix_end {
                continue;
            }
            if s < *prefix_end {
                adjusted.push((*prefix_end, e));
            } else {
                adjusted.push((s, e));
            }
        }
        missing_gaps = adjusted;
    }
    const MEDIUM_FILE_2CONN_MAX_BYTES: u64 = 8 * 1024 * 1024;
    const MEDIUM_FILE_4CONN_MAX_BYTES: u64 = 32 * 1024 * 1024;
    let initial_target = if total_size <= crate::http::SMALL_FILE_FAST_PATH_BYTES {
        1
    } else if total_size <= MEDIUM_FILE_2CONN_MAX_BYTES {
        max_connections.min(2).max(1)
    } else if total_size <= MEDIUM_FILE_4CONN_MAX_BYTES {
        max_connections.min(4).max(1)
    } else {
        max_connections.min(6).max(1)
    };
    let host = url::Url::parse(&probe.final_url)
        .ok()
        .and_then(|u| u.host_str().map(|s| s.to_string()));

    let cache_budget = http_write_cache_bytes_from_mb(cfg.http_write_cache_mb);
    let write_cache = Arc::new(HttpWriteCache::new(writer, cache_budget));
    let start_instant = Instant::now();
    let coord = Arc::new(Coordinator {
        start_instant,
        url: original_url,
        final_url: probe.final_url.clone(),
        host,
        resolved_addrs: RwLock::new(if cfg.enable_dual_stack {
            probe.resolved_addrs.clone()
        } else {
            Vec::new()
        }),
        warm_client: Mutex::new(warm_client),
        initial_stream: Mutex::new(initial_stream),
        filename,
        headers,
        force_http1: probe.http1_supported,
        total_size,
        max_connections,
        etag: probe.etag.clone(),
        last_modified: probe.last_modified.clone(),
        write_cache,
        bg_flush_task: Mutex::new(None),
        received: Mutex::new(initial_ranges.clone()),
        received_version: AtomicU64::new(0),
        committed: Mutex::new(initial_ranges),
        committed_version: AtomicU64::new(0),
        pending_gaps: Mutex::new(missing_gaps),
        workers: Mutex::new(Vec::new()),
        next_worker_id: AtomicU64::new(1),
        target_connections: AtomicU8::new(initial_target),
        learned_ceiling: AtomicU8::new(0),
        last_throttle_ms: AtomicU64::new(0),
        cooldown_until_ms: AtomicU64::new(0),
        fatal_error: Mutex::new(None),
        global_limiter,
        control: Arc::clone(&control),
    });

    if let Some(dt) = dns_task {
        if cfg.enable_dual_stack {
            let coord_dns = Arc::clone(&coord);
            tokio::spawn(async move {
                if let Ok(addrs) = dt.await {
                    if !addrs.is_empty() {
                        *coord_dns.resolved_addrs.write() = addrs;
                    }
                }
            });
        } else {
            dt.abort();
        }
    }

    let mut handles = Vec::new();
    for _ in 0..initial_target {
        handles.push(spawn_worker(Arc::clone(&coord)));
    }

    // Telemetry + Adaptive AIMD + Stall Watchdog loop (~50 ms cadence)
    let initial_bytes = coord.committed_bytes();
    let mut ewma_speed = 0.0f64;
    let mut last_aimd_check = Instant::now();
    let mut last_checkpoint = Instant::now();
    let mut last_worker_speed_tick = Instant::now();
    let mut last_ramp_speed = 0.0f64;
    let mut stale_ramps: u8 = 0;
    let mut plateau_until: Option<Instant> = None;
    let mut tick_count: u64 = 0;
    let mut last_snap_committed_ver: u64 = u64::MAX;
    let mut last_saved_committed_ver: u64 = 0;
    let mut checkpoint_task: Option<tokio::task::JoinHandle<()>> = None;

    let mut aimd_samples: VecDeque<(Instant, u64)> = VecDeque::with_capacity(16);
    aimd_samples.push_back((start_instant, initial_bytes));
    let mut short_samples: VecDeque<(Instant, u64)> = VecDeque::with_capacity(32);
    short_samples.push_back((start_instant, initial_bytes));
    let mut history_ring: VecDeque<u64> = VecDeque::with_capacity(120);
    let disk_counter = coord.write_cache.disk_written_counter();
    let mut last_disk_bytes = disk_counter.load(Ordering::Relaxed);
    let mut last_telemetry_tick = Instant::now();
    let mut telemetry = crate::types::SmartTelemetry::new();

    loop {
        tokio::time::sleep(Duration::from_millis(50)).await;
        tick_count += 1;

        let now = Instant::now();

        if control.is_stopping() {
            break;
        }
        if coord.fatal_error.lock().is_some() {
            break;
        }

        // Prune completed worker handles periodically to keep memory bounded
        if tick_count % 20 == 0 {
            handles.retain(|h| !h.is_finished());
        }

        // Prune finished workers & check stall watchdog; update worker speeds every 250 ms
        let now_elapsed_ms = coord.elapsed_ms();
        let update_worker_speeds = tick_count % 5 == 0;
        let worker_dt = if update_worker_speeds {
            let d = now.duration_since(last_worker_speed_tick).as_secs_f64().max(0.05);
            last_worker_speed_tick = now;
            d
        } else {
            0.25
        };

        let mut active_workers = 0usize;
        let mut downloading_workers = 0u8;
        let mut worker_snaps = Vec::new();
        let mut in_flight_total = 0u64;

        {
            let mut workers = coord.workers.lock();
            workers.retain(|w| !w.finished.load(Ordering::Acquire));
            worker_snaps.reserve(workers.len());
            for w in workers.iter() {
                active_workers += 1;
                in_flight_total += w.in_flight_bytes();

                let cur = w.current.load(Ordering::Acquire);
                let state = w.get_state();
                if state == WorkerState::Downloading {
                    downloading_workers = downloading_workers.saturating_add(1);
                }

                let speed_bps = if update_worker_speeds {
                    // Use monotonic per-worker downloaded bytes so range jumps never corrupt speed
                    let total_w = w.bytes_downloaded.load(Ordering::Acquire);
                    let prev_snap = w.last_bytes_snapshot.swap(total_w, Ordering::AcqRel);
                    let delta = total_w.saturating_sub(prev_snap);
                    let inst_w = (delta as f64) / worker_dt;
                    let prev_w_speed = w.speed_bps.load(Ordering::Acquire) as f64;
                    let new_w_speed = if prev_w_speed <= 1.0 {
                        inst_w as u64
                    } else {
                        (prev_w_speed * 0.7 + inst_w * 0.3) as u64
                    };
                    w.speed_bps.store(new_w_speed, Ordering::Release);
                    new_w_speed
                } else {
                    w.speed_bps.load(Ordering::Acquire)
                };

                // Stall detection with immediate wakeup via abort_notify
                if state == WorkerState::Downloading
                    && now_elapsed_ms.saturating_sub(w.last_byte_ms.load(Ordering::Acquire))
                        > STALL_TIMEOUT_MS
                {
                    warn!("Worker {} stalled >{}ms; preempting", w.id, STALL_TIMEOUT_MS);
                    w.abort_worker.store(true, Ordering::Release);
                    w.abort_notify.notify_one();
                }

                worker_snaps.push(WorkerSnapshot {
                    id: w.id,
                    start: w.start.load(Ordering::Acquire),
                    current: cur,
                    end: w.end.load(Ordering::Acquire),
                    speed_bps,
                    state,
                });
            }
        }

        let live_total = (initial_bytes
            + coord.write_cache.total_ingested_bytes()
            + in_flight_total)
            .min(total_size);

        // 400 ms responsive window for AIMD ramp checks
        aimd_samples.push_back((now, live_total));
        while aimd_samples.len() > 2 {
            if let Some((t, _)) = aimd_samples.front() {
                if now.duration_since(*t) > Duration::from_millis(400) {
                    aimd_samples.pop_front();
                } else {
                    break;
                }
            }
        }
        let aimd_speed_bps = if let Some((old_t, old_b)) = aimd_samples.front() {
            let span = now.duration_since(*old_t).as_secs_f64();
            if span >= 0.12 {
                (live_total.saturating_sub(*old_b) as f64) / span
            } else {
                ewma_speed
            }
        } else {
            ewma_speed
        };

        // 1.0-second sliding window for calm, responsive UI speed
        short_samples.push_back((now, live_total));
        while short_samples.len() > 2 {
            if let Some((t, _)) = short_samples.front() {
                if now.duration_since(*t) > Duration::from_secs(1) {
                    short_samples.pop_front();
                } else {
                    break;
                }
            }
        }
        let window_1s_bps = if let Some((old_t, old_b)) = short_samples.front() {
            let span = now.duration_since(*old_t).as_secs_f64();
            if span >= 0.15 {
                (live_total.saturating_sub(*old_b) as f64) / span
            } else {
                ewma_speed
            }
        } else {
            ewma_speed
        };
        ewma_speed = if ewma_speed <= 1.0 {
            window_1s_bps
        } else {
            ewma_speed * 0.72 + window_1s_bps * 0.28
        };

        let instant_bps = ewma_speed.max(0.0) as u64;
        if history_ring.len() >= 120 {
            history_ring.pop_front();
        }
        history_ring.push_back(instant_bps);

        let t_dt = now.duration_since(last_telemetry_tick).as_secs_f64();
        last_telemetry_tick = now;
        let cur_disk = disk_counter.load(Ordering::Relaxed);
        let disk_delta = cur_disk.saturating_sub(last_disk_bytes);
        last_disk_bytes = cur_disk;
        let remaining = total_size.saturating_sub(live_total);
        let t_sample = telemetry.update(t_dt, instant_bps, Some(remaining), disk_delta);
        let avg_bps = t_sample.avg_bps;
        let disk_io_bps = t_sample.disk_io_bps;
        let eta_secs = t_sample.eta_secs;

        let committed_ver = coord.committed_version.load(Ordering::Acquire);
        let received_ver = coord.received_version.load(Ordering::Acquire);
        let updated_ranges = if received_ver != last_snap_committed_ver {
            last_snap_committed_ver = received_ver;
            Some(coord.received.lock().to_vec())
        } else {
            None
        };

        {
            let mut snap = snapshot.write();
            snap.downloaded_bytes = live_total;
            snap.instant_speed_bps = instant_bps;
            snap.avg_speed_bps = avg_bps;
            snap.disk_io_bps = disk_io_bps;
            snap.eta_secs = eta_secs;
            snap.active_connections = active_workers as u8;
            snap.target_connections = coord.target_connections.load(Ordering::Acquire);
            if let Some(ranges) = updated_ranges {
                snap.completed_ranges = ranges;
            }
            snap.workers = worker_snaps;
            snap.speed_history.clear();
            snap.speed_history.extend(history_ring.iter().copied());
        }

        if coord.is_received_complete() && active_workers == 0 {
            break;
        }

        // Respawn workers if any exited early while work remains
        let target = coord.target_connections.load(Ordering::Acquire) as usize;
        let has_work = !coord.pending_gaps.lock().is_empty()
            || coord.remaining_estimated_bytes() >= MIN_STEAL_REMAINING * 2;
        if active_workers < target && has_work && active_workers > 0 {
            let needed = target - active_workers;
            for _ in 0..needed {
                handles.push(spawn_worker(Arc::clone(&coord)));
            }
        } else if active_workers == 0 && !coord.is_received_complete() {
            // Ensure at least one worker finishes remaining small gaps
            if !coord.pending_gaps.lock().is_empty() {
                handles.push(spawn_worker(Arc::clone(&coord)));
            } else {
                let gaps = coord.received.lock().missing_gaps(total_size);
                if !gaps.is_empty() {
                    *coord.pending_gaps.lock() = gaps;
                    handles.push(spawn_worker(Arc::clone(&coord)));
                }
            }
        }

        // Progressive AIMD concurrency check every 350 ms (4 -> 8 -> 12 -> 16)
        if now.duration_since(last_aimd_check) >= Duration::from_millis(350) {
            last_aimd_check = now;
            if let Some(until) = plateau_until {
                if now >= until {
                    plateau_until = None;
                    stale_ramps = 0;
                    last_ramp_speed = aimd_speed_bps;
                }
            }
            let in_cooldown = now_elapsed_ms < coord.cooldown_until_ms.load(Ordering::Acquire);
            let cur_target = coord.target_connections.load(Ordering::Acquire);
            let ceiling = coord.learned_ceiling.load(Ordering::Acquire);
            let effective_max = if ceiling > 0 {
                ceiling.min(max_connections)
            } else {
                max_connections
            };
            if !in_cooldown
                && plateau_until.is_none()
                && cur_target < effective_max
                && coord.remaining_estimated_bytes() >= 1024 * 1024
            {
                let probed_speed = aimd_speed_bps.max(window_1s_bps);
                let should_ramp = if last_ramp_speed <= 1.0 {
                    true
                } else {
                    probed_speed >= last_ramp_speed * 1.02
                };

                if should_ramp {
                    stale_ramps = 0;
                    last_ramp_speed = probed_speed;
                    let next_target = if ceiling > 0 && cur_target < 6 {
                        (cur_target + 1).min(effective_max)
                    } else if cur_target < 4 {
                        4.min(effective_max)
                    } else if cur_target < 8 {
                        8.min(effective_max)
                    } else {
                        (cur_target + 4).min(effective_max)
                    };
                    coord.target_connections.store(next_target, Ordering::Release);
                    let to_spawn = next_target.saturating_sub(active_workers as u8);
                    for i in 0..to_spawn {
                        handles.push(spawn_worker_delayed(Arc::clone(&coord), (i as u64) * 15));
                    }
                    debug!(
                        "AIMD ramping connections {} -> {} (speed {:.2} MB/s)",
                        cur_target,
                        next_target,
                        probed_speed / 1_048_576.0
                    );
                } else if downloading_workers >= (cur_target / 2).max(1) {
                    // Only count a stale ramp once at least half the current workers are actively downloading
                    stale_ramps += 1;
                    if stale_ramps >= 2 {
                        plateau_until = Some(now + Duration::from_secs(6));
                        debug!(
                            "AIMD plateau at {} connections ({:.2} MB/s); re-checking in 6s",
                            cur_target,
                            probed_speed / 1_048_576.0
                        );
                    }
                }
            }
        }

        // Non-blocking dirty-checked periodic checkpoint (only writes after a real disk flush)
        if now.duration_since(last_checkpoint) >= CHECKPOINT_INTERVAL {
            last_checkpoint = now;
            let prev_done = checkpoint_task
                .as_ref()
                .map_or(true, |h| h.is_finished());
            if prev_done && committed_ver != last_saved_committed_ver {
                last_saved_committed_ver = committed_ver;
                checkpoint_task = Some(coord.spawn_checkpoint());
            }
        }
    }

    // Wait for all workers, any in-flight background flush, and checkpoint task to exit cleanly
    for h in handles {
        let _ = h.await;
    }
    if let Some(cp_h) = checkpoint_task.take() {
        let _ = cp_h.await;
    }
    wait_bg_flush(&coord).await;

    // On Cancel, drop buffered RAM immediately without wasting disk I/O
    if control.current_signal() == ControlSignal::Cancel {
        let part_path = coord.write_cache.part_path().to_path_buf();
        let meta_path = coord.write_cache.meta_path().to_path_buf();
        drop(coord);
        let _ = std::fs::remove_file(part_path);
        let _ = std::fs::remove_file(meta_path);
        let mut snap = snapshot.write();
        snap.status = DownloadStatus::Cancelled;
        snap.instant_speed_bps = 0;
        snap.active_connections = 0;
        snap.workers.clear();
        bail!("__CANCELLED__");
    }

    // Drain any remaining RAM-cached extents to disk in ascending offset order
    if let Err(err) = flush_cache_all(&coord).await {
        let mut fatal = coord.fatal_error.lock();
        if fatal.is_none() {
            *fatal = Some(err.to_string());
        }
    }

    if let Some(err) = coord.fatal_error.lock().clone() {
        coord.save_checkpoint_sync();
        bail!(err);
    }

    if control.current_signal() == ControlSignal::Pause {
        coord.save_checkpoint_sync();
        let committed = coord.committed_bytes();
        let mut snap = snapshot.write();
        snap.status = DownloadStatus::Paused;
        snap.downloaded_bytes = committed;
        snap.instant_speed_bps = 0;
        snap.disk_io_bps = 0;
        snap.active_connections = 0;
        snap.workers.clear();
        snap.completed_ranges = coord.committed.lock().to_vec();
        bail!("__PAUSED__");
    }

    // Safety pass: verify complete
    if !coord.is_complete() {
        coord.save_checkpoint_sync();
        bail!(
            "Download ended incomplete ({}/{} bytes)",
            coord.committed_bytes(),
            total_size
        );
    }

    let write_cache = Arc::try_unwrap(coord)
        .map_err(|_| anyhow!("Worker references still alive at finalize"))?
        .write_cache;
    let writer = Arc::try_unwrap(write_cache)
        .map_err(|_| anyhow!("Write cache references still alive at finalize"))?
        .into_writer();

    let overwrite = get_http_config().overwrite_existing;
    let final_path =
        tokio::task::spawn_blocking(move || writer.finalize_with_overwrite(overwrite)).await??;
    rtt_updater.finish().await;
    {
        let mut snap = snapshot.write();
        snap.status = DownloadStatus::Completed;
        snap.save_path = final_path.clone();
        snap.downloaded_bytes = total_size;
        snap.instant_speed_bps = 0;
        snap.disk_io_bps = 0;
        snap.eta_secs = Some(0);
        snap.active_connections = 0;
        snap.workers.clear();
        snap.completed_ranges = vec![(0, total_size)];
        snap.completed_at = Some(Utc::now());
    }
    Ok(final_path)
}

fn spawn_worker(coord: Arc<Coordinator>) -> tokio::task::JoinHandle<()> {
    spawn_worker_delayed(coord, 0)
}

fn spawn_worker_delayed(coord: Arc<Coordinator>, delay_ms: u64) -> tokio::task::JoinHandle<()> {
    let id = coord.next_worker_id.fetch_add(1, Ordering::Relaxed) as u32;
    let track = WorkerTrack::new(id, coord.elapsed_ms());
    coord.workers.lock().push(Arc::clone(&track));

    tokio::spawn(async move {
        if delay_ms > 0 {
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(delay_ms)) => {}
                _ = coord.control.notify.notified() => {
                    track.set_state(WorkerState::Done);
                    track.finished.store(true, Ordering::Release);
                    return;
                }
            }
        }
        worker_loop(coord, track).await;
    })
}

type FlushHandle = tokio::task::JoinHandle<Result<(Vec<(u64, u64)>, u64, Vec<u8>)>>;

fn spawn_direct_flush(coord: &Coordinator, buf_start: u64, mut data: Vec<u8>) -> FlushHandle {
    let end = buf_start + data.len() as u64;
    let cache = Arc::clone(&coord.write_cache);
    tokio::task::spawn_blocking(move || {
        let ranges = cache.write_direct(buf_start, &data)?;
        data.clear();
        Ok((ranges, end, data))
    })
}

async fn await_direct_flush(
    coord: &Coordinator,
    track: &WorkerTrack,
    handle: FlushHandle,
) -> Result<Vec<u8>> {
    let (ranges, end, recycled) = handle.await.context("Disk write task panicked")??;
    track.flushed_up_to.store(end, Ordering::Release);
    for &(s, e) in &ranges {
        coord.mark_received(s, e);
    }
    coord.commit_ranges(&ranges);
    Ok(recycled)
}

fn trigger_bg_flush(coord: &Arc<Coordinator>) {
    if !coord.write_cache.try_claim_bg_flush() {
        return;
    }
    let coord_bg = Arc::clone(coord);
    let handle = tokio::spawn(async move {
        struct BgGuard(Arc<HttpWriteCache>);
        impl Drop for BgGuard {
            fn drop(&mut self) {
                self.0.release_bg_flush();
            }
        }
        let _guard = BgGuard(Arc::clone(&coord_bg.write_cache));
        let cache = Arc::clone(&coord_bg.write_cache);
        match tokio::task::spawn_blocking(move || cache.flush_soft()).await {
            Ok(Ok(ranges)) => coord_bg.commit_ranges(&ranges),
            Ok(Err(err)) => {
                let mut fatal = coord_bg.fatal_error.lock();
                if fatal.is_none() {
                    *fatal = Some(err.to_string());
                }
            }
            Err(err) => {
                let mut fatal = coord_bg.fatal_error.lock();
                if fatal.is_none() {
                    *fatal = Some(format!("Disk write task panicked: {err}"));
                }
            }
        }
    });
    let _prev = coord.bg_flush_task.lock().replace(handle);
}

async fn wait_bg_flush(coord: &Arc<Coordinator>) {
    let handle = coord.bg_flush_task.lock().take();
    if let Some(h) = handle {
        let _ = h.await;
    }
}

async fn flush_cache_all(coord: &Arc<Coordinator>) -> Result<()> {
    wait_bg_flush(coord).await;
    let cache = Arc::clone(&coord.write_cache);
    let ranges = tokio::task::spawn_blocking(move || cache.flush_all())
        .await
        .context("Disk write task panicked")??;
    coord.commit_ranges(&ranges);
    Ok(())
}

async fn stage_buf_to_cache(
    coord: &Arc<Coordinator>,
    track: &WorkerTrack,
    buf_start: u64,
    cursor: u64,
    write_buf: &mut Vec<u8>,
) -> Result<()> {
    if write_buf.is_empty() {
        return Ok(());
    }
    let outcome = coord.write_cache.stage_write(buf_start, write_buf);
    write_buf.clear();
    track.flushed_up_to.store(cursor, Ordering::Release);
    coord.mark_received(buf_start, cursor);
    match outcome {
        StageOutcome::Buffered {
            need_hard_flush: true,
            ..
        } => {
            let cache = Arc::clone(&coord.write_cache);
            let ranges = tokio::task::spawn_blocking(move || cache.flush_hard())
                .await
                .context("Disk write task panicked")??;
            coord.commit_ranges(&ranges);
        }
        StageOutcome::Buffered {
            need_soft_flush: true,
            ..
        } => {
            trigger_bg_flush(coord);
        }
        StageOutcome::Buffered { .. } | StageOutcome::Direct => {}
    }
    Ok(())
}

async fn worker_loop(coord: Arc<Coordinator>, track: Arc<WorkerTrack>) {
    let pin_addr = {
        let addrs = coord.resolved_addrs.read();
        if addrs.len() >= 2 {
            addrs.get((track.id as usize - 1) % addrs.len()).copied()
        } else {
            None
        }
    };
    let pin = coord.host.as_deref().zip(pin_addr);
    let mut using_pin = pin.is_some();

    // Reuse the probe's already-connected TCP+TLS keep-alive socket when compatible
    let reused_warm = {
        let mut guard = coord.warm_client.lock();
        if let Some((_, warm_addr)) = guard.as_ref() {
            let compatible = match (pin_addr, *warm_addr) {
                (None, _) => true,
                (Some(p), Some(w)) => p == w,
                (Some(_), None) => false,
            };
            if compatible {
                guard.take().map(|(c, _)| c)
            } else {
                None
            }
        } else {
            None
        }
    };

    let mut client = if let Some(warm) = reused_warm {
        using_pin = false;
        warm
    } else {
        match build_worker_client_pinned(coord.force_http1, pin) {
            Ok(c) => c,
            Err(err) => {
                *coord.fatal_error.lock() = Some(err.to_string());
                track.finished.store(true, Ordering::Release);
                return;
            }
        }
    };

    let max_retries = get_http_config().max_retries_per_worker.clamp(1, 20);
    let base_headers = build_header_map(&coord.headers);

    // Pre-allocate reusable staging/double buffers once per worker
    let cache_enabled = coord.write_cache.budget_bytes() > 0;
    let stage_threshold = if cache_enabled {
        WORKER_STAGE_BYTES
    } else {
        WRITE_BUFFER_BYTES
    };
    let buf_cap = (coord.total_size.min(stage_threshold as u64) as usize).max(64 * 1024);
    let mut write_buf = Vec::with_capacity(buf_cap);
    let mut spare_buf: Option<Vec<u8>> = None;

    'outer: loop {
        if coord.control.is_stopping() || coord.fatal_error.lock().is_some() {
            break;
        }

        // Respect AIMD backoff if target connections were reduced
        let active_count = coord
            .workers
            .lock()
            .iter()
            .filter(|w| !w.finished.load(Ordering::Acquire))
            .count();
        if active_count > coord.target_connections.load(Ordering::Acquire) as usize {
            break;
        }

        let mut preopened_resp: Option<reqwest::Response> = None;
        let (seg_start, seg_end) = if let Some((prefix_end, resp)) = coord.initial_stream.lock().take() {
            preopened_resp = Some(resp);
            (0, prefix_end)
        } else {
            track.set_state(WorkerState::Stealing);
            let Some((s, e, _stolen)) = coord.claim_next_range(&track) else {
                break;
            };
            (s, e)
        };

        track.assign_range(seg_start, seg_end, coord.elapsed_ms());
        let mut cursor = seg_start;
        let mut retries = 0u32;

        while cursor < track.end.load(Ordering::Acquire) {
            if coord.control.is_stopping() || coord.fatal_error.lock().is_some() {
                let target_end = track.end.load(Ordering::Acquire);
                coord.return_gap(cursor, target_end);
                break 'outer;
            }

            track.abort_worker.store(false, Ordering::Release);

            let req_end = track.end.load(Ordering::Acquire);
            if cursor >= req_end {
                break;
            }

            let resp = if let Some(existing) = preopened_resp.take() {
                existing
            } else {
                track.set_state(WorkerState::Connecting);
                let range_header = format!("bytes={}-{}", cursor, req_end - 1);
                let resp_res = client
                    .get(&coord.final_url)
                    .headers(base_headers.clone())
                    .header(RANGE, range_header)
                    .send()
                    .await;

                let r = match resp_res {
                    Ok(r) => r,
                    Err(err) => {
                        retries += 1;
                        if retries == 1 && using_pin {
                            using_pin = false;
                            if let Ok(fallback) = build_worker_client(coord.force_http1) {
                                client = fallback;
                                continue;
                            }
                        }
                        if retries > max_retries {
                            coord.return_gap(cursor, track.end.load(Ordering::Acquire));
                            *coord.fatal_error.lock() =
                                Some(format!("Worker {} failed: {}", track.id, err));
                            break 'outer;
                        }
                        track.set_state(WorkerState::Retrying);
                        tokio::time::sleep(Duration::from_millis(250 * (1 << retries.min(4)))).await;
                        continue;
                    }
                };

                let status = r.status();
                if status == StatusCode::TOO_MANY_REQUESTS
                    || status == StatusCode::SERVICE_UNAVAILABLE
                {
                    track.set_state(WorkerState::Throttled);
                    coord.notify_throttle();
                    coord.return_gap(cursor, track.end.load(Ordering::Acquire));
                    tokio::time::sleep(Duration::from_secs(2)).await;
                    continue 'outer;
                }

                if status != StatusCode::PARTIAL_CONTENT
                    && !(status == StatusCode::OK && cursor == 0 && req_end == coord.total_size)
                {
                    retries += 1;
                    if retries > 3 {
                        coord.return_gap(cursor, track.end.load(Ordering::Acquire));
                        *coord.fatal_error.lock() = Some(format!(
                            "Unexpected HTTP {} while fetching range starting at {}",
                            status, cursor
                        ));
                        break 'outer;
                    }
                    track.set_state(WorkerState::Retrying);
                    tokio::time::sleep(Duration::from_millis(400 * retries as u64)).await;
                    continue;
                }
                r
            };

            track.set_state(WorkerState::Downloading);
            track
                .last_byte_ms
                .store(coord.elapsed_ms(), Ordering::Release);

            let mut stream = resp.bytes_stream();
            write_buf.clear();
            let mut buf_start = cursor;
            let mut last_flush = Instant::now();
            let mut pending_flush: Option<FlushHandle> = None;
            let mut stream_err = false;

            loop {
                if coord.control.is_stopping() || track.abort_worker.load(Ordering::Acquire) {
                    break;
                }
                let dynamic_end = track.end.load(Ordering::Acquire);
                if cursor >= dynamic_end {
                    break;
                }

                let next_chunk = tokio::select! {
                    biased;
                    _ = coord.control.notify.notified() => None,
                    _ = track.abort_notify.notified() => {
                        if track.abort_worker.load(Ordering::Acquire) {
                            None
                        } else {
                            continue;
                        }
                    }
                    item = stream.next() => item,
                };

                let Some(chunk_res) = next_chunk else {
                    break;
                };

                let chunk = match chunk_res {
                    Ok(c) => c,
                    Err(_) => {
                        stream_err = true;
                        break;
                    }
                };

                if chunk.is_empty() {
                    continue;
                }

                // Truncate chunk if victim range was shrunk by a thief
                let dynamic_end = track.end.load(Ordering::Acquire);
                if cursor >= dynamic_end {
                    break;
                }
                let allowed = (dynamic_end - cursor) as usize;
                let slice = &chunk[..chunk.len().min(allowed)];

                let is_limited = coord.global_limiter.is_limited()
                    || coord.control.per_download_limiter.is_limited();
                let mut offset = 0usize;
                let chunk_now_ms = coord.elapsed_ms();
                while offset < slice.len() {
                    if coord.control.is_stopping() {
                        break;
                    }
                    let step = if is_limited {
                        let slice_cap = adaptive_slice_bytes(
                            &coord.global_limiter,
                            &coord.control.per_download_limiter,
                        );
                        slice_cap.min(slice.len() - offset)
                    } else {
                        slice.len() - offset
                    };
                    if is_limited {
                        tokio::select! {
                            biased;
                            _ = coord.control.notify.notified() => break,
                            _ = acquire_both(
                                &coord.global_limiter,
                                &coord.control.per_download_limiter,
                                step,
                            ) => {}
                        }
                    }
                    write_buf.extend_from_slice(&slice[offset..offset + step]);
                    offset += step;
                    cursor += step as u64;
                    track.bytes_downloaded.fetch_add(step as u64, Ordering::Relaxed);
                    track.current.store(cursor, Ordering::Release);
                    track.last_byte_ms.store(
                        if is_limited {
                            coord.elapsed_ms()
                        } else {
                            chunk_now_ms
                        },
                        Ordering::Release,
                    );

                    let flush_due = if cache_enabled {
                        write_buf.len() >= stage_threshold
                            || last_flush.elapsed() >= Duration::from_millis(500)
                    } else {
                        write_buf.len() >= WRITE_BUFFER_BYTES
                            || last_flush.elapsed() >= Duration::from_secs(1)
                    };
                    if flush_due {
                        if cache_enabled {
                            if let Err(err) =
                                stage_buf_to_cache(&coord, &track, buf_start, cursor, &mut write_buf)
                                    .await
                            {
                                *coord.fatal_error.lock() = Some(err.to_string());
                                break 'outer;
                            }
                        } else {
                            if let Some(prev) = pending_flush.take() {
                                match await_direct_flush(&coord, &track, prev).await {
                                    Ok(recycled) => spare_buf = Some(recycled),
                                    Err(err) => {
                                        *coord.fatal_error.lock() = Some(err.to_string());
                                        break 'outer;
                                    }
                                }
                            }
                            let next_buf = spare_buf
                                .take()
                                .unwrap_or_else(|| Vec::with_capacity(buf_cap));
                            let data = std::mem::replace(&mut write_buf, next_buf);
                            pending_flush = Some(spawn_direct_flush(&coord, buf_start, data));
                        }
                        buf_start = cursor;
                        last_flush = Instant::now();
                    }
                }

                if cursor >= track.end.load(Ordering::Acquire) {
                    break;
                }
            }

            if let Some(prev) = pending_flush.take() {
                match await_direct_flush(&coord, &track, prev).await {
                    Ok(recycled) => spare_buf = Some(recycled),
                    Err(err) => {
                        *coord.fatal_error.lock() = Some(err.to_string());
                        break 'outer;
                    }
                }
            }
            if !write_buf.is_empty() {
                if cache_enabled {
                    if let Err(err) =
                        stage_buf_to_cache(&coord, &track, buf_start, cursor, &mut write_buf).await
                    {
                        *coord.fatal_error.lock() = Some(err.to_string());
                        break 'outer;
                    }
                } else {
                    let next_buf = spare_buf
                        .take()
                        .unwrap_or_else(|| Vec::with_capacity(buf_cap));
                    let data = std::mem::replace(&mut write_buf, next_buf);
                    let h = spawn_direct_flush(&coord, buf_start, data);
                    match await_direct_flush(&coord, &track, h).await {
                        Ok(recycled) => spare_buf = Some(recycled),
                        Err(err) => {
                            *coord.fatal_error.lock() = Some(err.to_string());
                            break 'outer;
                        }
                    }
                }
            }

            if coord.control.is_stopping() {
                coord.return_gap(cursor, track.end.load(Ordering::Acquire));
                break 'outer;
            }

            let target_end = track.end.load(Ordering::Acquire);
            let premature_eof = cursor < target_end;

            if track.abort_worker.load(Ordering::Acquire) || stream_err || premature_eof {
                retries += 1;
                if retries >= 2 && using_pin {
                    using_pin = false;
                    if let Ok(fallback) = build_worker_client(coord.force_http1) {
                        client = fallback;
                    }
                }
                if retries > max_retries {
                    coord.return_gap(cursor, target_end);
                    break 'outer;
                }
                track.set_state(WorkerState::Retrying);
                tokio::time::sleep(Duration::from_millis(200 * retries.min(5) as u64)).await;
                continue;
            }

            // Reached track.end cleanly!
            break;
        }
    }

    track.set_state(WorkerState::Done);
    track.finished.store(true, Ordering::Release);
}

#[allow(clippy::too_many_arguments)]
async fn run_single_stream(
    probe: ProbeResult,
    initial_response: Option<reqwest::Response>,
    rtt_updater: RttTask,
    filename: String,
    headers: HashMap<String, String>,
    save_dir: PathBuf,
    global_limiter: Arc<TokenBucket>,
    control: Arc<ActiveControl>,
    snapshot: Arc<RwLock<DownloadSnapshot>>,
) -> Result<PathBuf> {
    let dir_open = save_dir.clone();
    let name_open = filename.clone();
    let total_open = probe.total_size;
    let writer = tokio::task::spawn_blocking(move || {
        PositionalWriter::open_or_create(&dir_open, &name_open, total_open, false)
    })
    .await
    .context("Storage open task panicked")??;
    let cache_budget = http_write_cache_bytes_from_mb(get_http_config().http_write_cache_mb);
    let write_cache = Arc::new(HttpWriteCache::new(writer, cache_budget));
    let cache_enabled = write_cache.budget_bytes() > 0;

    let resp = if let Some(existing) = initial_response {
        existing
    } else {
        let client = build_worker_client(probe.http1_supported)?;
        let hdrs = build_header_map(&headers);
        let r = client.get(&probe.final_url).headers(hdrs).send().await?;
        if !r.status().is_success() {
            bail!("Server returned HTTP {}", r.status());
        }
        r
    };

    let mut stream = resp.bytes_stream();
    let mut written = 0u64;
    let stage_threshold = if cache_enabled {
        WORKER_STAGE_BYTES
    } else {
        WRITE_BUFFER_BYTES
    };
    let buf_cap = probe
        .total_size
        .map(|s| (s.min(stage_threshold as u64) as usize).max(64 * 1024))
        .unwrap_or(stage_threshold);
    let mut write_buf = Vec::with_capacity(buf_cap);
    let mut spare_buf: Option<Vec<u8>> = None;
    let mut pending_flush: Option<tokio::task::JoinHandle<Result<Vec<u8>>>> = None;
    let mut bg_flush: Option<tokio::task::JoinHandle<Result<()>>> = None;
    let mut buf_start = 0u64;

    let start_instant = Instant::now();
    let mut ewma_speed = 0.0f64;
    let mut last_tick = Instant::now();
    let mut short_samples: VecDeque<(Instant, u64)> = VecDeque::with_capacity(32);
    short_samples.push_back((start_instant, 0));
    let mut history_ring: VecDeque<u64> = VecDeque::with_capacity(120);
    let disk_counter = write_cache.disk_written_counter();
    let mut last_disk_bytes = disk_counter.load(Ordering::Relaxed);
    let mut telemetry = crate::types::SmartTelemetry::new();

    loop {
        if control.is_stopping() {
            break;
        }
        let next = tokio::select! {
            biased;
            _ = control.notify.notified() => None,
            item = stream.next() => item,
        };
        let Some(chunk_res) = next else {
            break;
        };
        let chunk = chunk_res?;

        let is_limited = global_limiter.is_limited() || control.per_download_limiter.is_limited();
        let mut offset = 0usize;
        while offset < chunk.len() {
            if control.is_stopping() {
                break;
            }
            let step = if is_limited {
                let slice_cap = adaptive_slice_bytes(&global_limiter, &control.per_download_limiter);
                slice_cap.min(chunk.len() - offset)
            } else {
                chunk.len() - offset
            };
            if is_limited {
                tokio::select! {
                    biased;
                    _ = control.notify.notified() => break,
                    _ = acquire_both(&global_limiter, &control.per_download_limiter, step) => {}
                }
            }
            write_buf.extend_from_slice(&chunk[offset..offset + step]);
            offset += step;
            written += step as u64;

            if write_buf.len() >= stage_threshold {
                if cache_enabled {
                    let outcome = write_cache.stage_write(buf_start, &write_buf);
                    write_buf.clear();
                    match outcome {
                        StageOutcome::Buffered {
                            need_hard_flush: true,
                            ..
                        } => {
                            if let Some(bg) = bg_flush.take() {
                                bg.await.context("Disk write task panicked")??;
                            }
                            let c = Arc::clone(&write_cache);
                            tokio::task::spawn_blocking(move || c.flush_hard())
                                .await
                                .context("Disk write task panicked")??;
                        }
                        StageOutcome::Buffered {
                            need_soft_flush: true,
                            ..
                        } => {
                            let bg_done = bg_flush.as_ref().map_or(true, |h| h.is_finished());
                            if bg_done {
                                if let Some(prev_bg) = bg_flush.take() {
                                    prev_bg.await.context("Disk write task panicked")??;
                                }
                                let c = Arc::clone(&write_cache);
                                bg_flush = Some(tokio::task::spawn_blocking(move || {
                                    c.flush_soft()?;
                                    Ok(())
                                }));
                            }
                        }
                        StageOutcome::Buffered { .. } | StageOutcome::Direct => {}
                    }
                } else {
                    if let Some(prev) = pending_flush.take() {
                        let recycled = prev.await.context("Disk write task panicked")??;
                        spare_buf = Some(recycled);
                    }
                    let next_buf = spare_buf
                        .take()
                        .unwrap_or_else(|| Vec::with_capacity(buf_cap));
                    let mut data = std::mem::replace(&mut write_buf, next_buf);
                    let c = Arc::clone(&write_cache);
                    let pos = buf_start;
                    pending_flush = Some(tokio::task::spawn_blocking(move || {
                        c.write_direct(pos, &data)?;
                        data.clear();
                        Ok(data)
                    }));
                }
                buf_start = written;
            }
        }

        let now = Instant::now();
        let dt = now.duration_since(last_tick).as_secs_f64();
        if dt >= 0.05 {
            last_tick = now;
            short_samples.push_back((now, written));
            while short_samples.len() > 2 {
                if let Some((t, _)) = short_samples.front() {
                    if now.duration_since(*t) > Duration::from_secs(1) {
                        short_samples.pop_front();
                    } else {
                        break;
                    }
                }
            }
            let win_1s = if let Some((old_t, old_b)) = short_samples.front() {
                let span = now.duration_since(*old_t).as_secs_f64();
                if span >= 0.15 {
                    (written.saturating_sub(*old_b) as f64) / span
                } else {
                    ewma_speed
                }
            } else {
                ewma_speed
            };
            ewma_speed = if ewma_speed <= 1.0 {
                win_1s
            } else {
                ewma_speed * 0.72 + win_1s * 0.28
            };

                let inst = ewma_speed.max(0.0) as u64;
            if history_ring.len() >= 120 {
                history_ring.pop_front();
            }
            history_ring.push_back(inst);

            let cur_disk = disk_counter.load(Ordering::Relaxed);
            let disk_delta = cur_disk.saturating_sub(last_disk_bytes);
            last_disk_bytes = cur_disk;
            let remaining = probe.total_size.map(|tot| tot.saturating_sub(written));
            let t_sample = telemetry.update(dt, inst, remaining, disk_delta);

            let mut snap = snapshot.write();
            snap.downloaded_bytes = written;
            snap.instant_speed_bps = inst;
            snap.avg_speed_bps = t_sample.avg_bps;
            snap.disk_io_bps = t_sample.disk_io_bps;
            snap.eta_secs = t_sample.eta_secs;
            snap.active_connections = 1;
            snap.target_connections = 1;
            snap.speed_history.clear();
            snap.speed_history.extend(history_ring.iter().copied());
        }
    }

    if let Some(prev) = pending_flush.take() {
        let _ = prev.await.context("Disk write task panicked")??;
    }
    if let Some(bg) = bg_flush.take() {
        bg.await.context("Disk write task panicked")??;
    }

    if control.current_signal() == ControlSignal::Cancel {
        let p = write_cache.part_path().to_path_buf();
        drop(write_cache);
        let _ = std::fs::remove_file(p);
        let mut snap = snapshot.write();
        snap.status = DownloadStatus::Cancelled;
        snap.instant_speed_bps = 0;
        snap.active_connections = 0;
        bail!("__CANCELLED__");
    }

    if !write_buf.is_empty() {
        if cache_enabled {
            write_cache.stage_write(buf_start, &write_buf);
            write_buf.clear();
        } else {
            let c = Arc::clone(&write_cache);
            tokio::task::spawn_blocking(move || c.write_direct(buf_start, &write_buf)).await??;
        }
    }
    if cache_enabled {
        let c = Arc::clone(&write_cache);
        tokio::task::spawn_blocking(move || c.flush_all())
            .await
            .context("Disk write task panicked")??;
    }

    if control.current_signal() == ControlSignal::Pause {
        // Non-resumable stream cannot safely resume mid-file, mark Paused cleanly
        let mut snap = snapshot.write();
        snap.status = DownloadStatus::Paused;
        snap.instant_speed_bps = 0;
        snap.disk_io_bps = 0;
        snap.active_connections = 0;
        bail!("__PAUSED__");
    }

    if probe.total_size.is_none() {
        write_cache.set_len(written)?;
    }

    let writer = Arc::try_unwrap(write_cache)
        .map_err(|_| anyhow!("Write cache references still alive at finalize"))?
        .into_writer();
    let overwrite = get_http_config().overwrite_existing;
    let final_path =
        tokio::task::spawn_blocking(move || writer.finalize_with_overwrite(overwrite)).await??;
    rtt_updater.finish().await;
    let mut snap = snapshot.write();
    snap.status = DownloadStatus::Completed;
    snap.save_path = final_path.clone();
    snap.total_bytes = Some(written);
    snap.downloaded_bytes = written;
    snap.instant_speed_bps = 0;
    snap.disk_io_bps = 0;
    snap.eta_secs = Some(0);
    snap.active_connections = 0;
    snap.completed_ranges = vec![(0, written)];
    snap.completed_at = Some(Utc::now());
    Ok(final_path)
}
