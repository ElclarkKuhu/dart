use crate::http::{
    build_header_map, build_worker_client, build_worker_client_pinned, get_http_config, probe_url,
};
use crate::limiter::{TokenBucket, acquire_both};
use crate::ranges::RangeSet;
use crate::storage::{MetaCheckpoint, PositionalWriter, meta_path_for};
use crate::types::{
    DownloadId, DownloadKind, DownloadSnapshot, DownloadStatus, ProbeResult, WorkerSnapshot,
    WorkerState,
};
use anyhow::{Context, Result, anyhow, bail};
use chrono::Utc;
use futures_util::StreamExt;
use parking_lot::{Mutex, RwLock};
use reqwest::StatusCode;
use reqwest::header::RANGE;
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::sync::Notify;
use tracing::{debug, info, warn};

const WRITE_BUFFER_BYTES: usize = 2 * 1024 * 1024; // 2 MiB double-buffered per worker
const LIMITED_SLICE_BYTES: usize = 32 * 1024; // 32 KiB slices when rate-limited
const MIN_STEAL_REMAINING: u64 = 256 * 1024; // 256 KiB minimum slice on steal
const ALIGN_BOUNDARY: u64 = 64 * 1024; // 64 KiB alignment
const STALL_TIMEOUT_MS: u64 = 6_000;

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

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
    speed_bps: AtomicU64,
    last_bytes_snapshot: AtomicU64,
    last_byte_ms: AtomicU64,
    state: AtomicU8,
    finished: AtomicBool,
    abort_worker: AtomicBool,
}

impl WorkerTrack {
    fn new(id: u32) -> Arc<Self> {
        Arc::new(Self {
            id,
            start: AtomicU64::new(0),
            current: AtomicU64::new(0),
            end: AtomicU64::new(0),
            flushed_up_to: AtomicU64::new(0),
            speed_bps: AtomicU64::new(0),
            last_bytes_snapshot: AtomicU64::new(0),
            last_byte_ms: AtomicU64::new(now_ms()),
            state: AtomicU8::new(WorkerState::Connecting as u8),
            finished: AtomicBool::new(false),
            abort_worker: AtomicBool::new(false),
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

    fn assign_range(&self, start: u64, end: u64) {
        // Store end first so readers never observe current > end spuriously
        self.end.store(end, Ordering::Release);
        self.start.store(start, Ordering::Release);
        self.flushed_up_to.store(start, Ordering::Release);
        self.current.store(start, Ordering::Release);
        self.last_byte_ms.store(now_ms(), Ordering::Release);
    }
}

struct Coordinator {
    url: String,
    final_url: String,
    host: Option<String>,
    resolved_addrs: Vec<std::net::SocketAddr>,
    filename: String,
    headers: HashMap<String, String>,
    force_http1: bool,
    total_size: u64,
    etag: Option<String>,
    last_modified: Option<String>,
    writer: PositionalWriter,
    committed: Mutex<RangeSet>,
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
    fn commit_range(&self, start: u64, end: u64) {
        if start < end {
            let mut committed = self.committed.lock();
            committed.insert(start, end);
        }
    }

    fn return_gap(&self, start: u64, end: u64) {
        if start < end {
            let mut gaps = self.pending_gaps.lock();
            gaps.push((start, end));
        }
    }

    fn committed_bytes(&self) -> u64 {
        self.committed.lock().total_bytes()
    }

    fn is_complete(&self) -> bool {
        self.committed.lock().is_complete(self.total_size)
    }

    fn remaining_estimated_bytes(&self) -> u64 {
        let committed = self.committed_bytes();
        self.total_size.saturating_sub(committed)
    }

    /// Claims an unclaimed gap or steals half of the slowest/largest active worker's range.
    fn claim_next_range(&self, thief: &WorkerTrack) -> Option<(u64, u64, bool)> {
        // 1. Check pending gaps first
        {
            let mut gaps = self.pending_gaps.lock();
            // Drop any empty gaps
            gaps.retain(|&(s, e)| s < e);
            if !gaps.is_empty() {
                // Pick largest gap
                let (idx, _) = gaps
                    .iter()
                    .enumerate()
                    .max_by_key(|(_, (s, e))| e - s)
                    .unwrap();
                let (s, e) = gaps.swap_remove(idx);
                let len = e - s;
                let target_conns = (self.target_connections.load(Ordering::Acquire) as u64).max(1);
                // Split large gaps into balanced slices so incoming/ramping workers have work immediately
                let ideal_slice = (self.total_size / (target_conns * 2)).max(1024 * 1024);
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

        // 2. Dynamic work-stealing from the active worker with the longest ETA / largest remaining range
        let workers = self.workers.lock();
        let mut best_victim: Option<(Arc<WorkerTrack>, f64)> = None;

        for w in workers.iter() {
            if w.id == thief.id || w.finished.load(Ordering::Acquire) || w.abort_worker.load(Ordering::Acquire) {
                continue;
            }
            let cur = w.current.load(Ordering::Acquire);
            let end = w.end.load(Ordering::Acquire);
            if end <= cur {
                continue;
            }
            let remaining = end - cur;
            if remaining < MIN_STEAL_REMAINING * 2 {
                continue;
            }
            let speed = w.speed_bps.load(Ordering::Acquire).max(65_536) as f64;
            let score = (remaining as f64) / speed;
            if best_victim.as_ref().map_or(true, |(_, s)| score > *s) {
                best_victim = Some((Arc::clone(w), score));
            }
        }
        drop(workers);

        if let Some((victim, _)) = best_victim {
            loop {
                let cur = victim.current.load(Ordering::Acquire);
                let old_end = victim.end.load(Ordering::Acquire);
                if old_end <= cur || (old_end - cur) < MIN_STEAL_REMAINING * 2 {
                    break;
                }
                let mid = align_up_64k(cur + (old_end - cur) / 2);
                if mid <= cur + 192 * 1024 || old_end - mid < 192 * 1024 {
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

    fn save_checkpoint(&self) {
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
        if let Err(err) = cp.save_atomic(self.writer.meta_path()) {
            warn!("Failed to write meta checkpoint: {}", err);
        }
    }

    fn notify_throttle(&self) {
        let now = now_ms();
        let prev_throttle = self.last_throttle_ms.load(Ordering::Acquire);
        if now.saturating_sub(prev_throttle) < 1_200 {
            self.cooldown_until_ms.store(now + 4_000, Ordering::Release);
            return;
        }
        self.last_throttle_ms.store(now, Ordering::Release);

        let prev = self.target_connections.load(Ordering::Acquire);
        let downloading_now = self
            .workers
            .lock()
            .iter()
            .filter(|w| !w.finished.load(Ordering::Acquire) && w.get_state() == WorkerState::Downloading)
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
            let new_ceil = if cur_ceil == 0 { next } else { cur_ceil.min(next) };
            self.learned_ceiling.store(new_ceil, Ordering::Release);
        }

        warn!(
            "Server throttled (429/503): scaling connections {} -> {} (active downloading: {})",
            prev, next, downloading_now
        );
    }
}

pub async fn run_http_download(
    _id: DownloadId,
    url: String,
    headers: HashMap<String, String>,
    save_dir: PathBuf,
    filename_override: Option<String>,
    max_connections: u8,
    global_limiter: Arc<TokenBucket>,
    control: Arc<ActiveControl>,
    snapshot: Arc<RwLock<DownloadSnapshot>>,
) -> Result<PathBuf> {
    {
        let mut snap = snapshot.write();
        snap.status = DownloadStatus::Probing;
        snap.workers.clear();
    }

    let probe: ProbeResult = probe_url(&url, &headers).await?;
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
                _ => meta.last_modified == probe.last_modified && meta.total_size == Some(total_size),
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
            let writer = PositionalWriter::open_or_create(&save_dir, &filename, Some(0), false)?;
            let overwrite = get_http_config().overwrite_existing;
            let final_path = writer.finalize_with_overwrite(overwrite)?;
            return Ok(final_path);
        }
        if probe.supports_range {
            return run_multi_socket(
                url,
                probe,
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

    run_single_stream(
        probe,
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
    let writer = PositionalWriter::open_or_create(&save_dir, &filename, Some(total_size), resuming)?;

    if initial_ranges.is_complete(total_size) {
        let final_path = writer.finalize_with_overwrite(cfg.overwrite_existing)?;
        return Ok(final_path);
    }

    let missing_gaps = initial_ranges.missing_gaps(total_size);
    let initial_target = if total_size < 1024 * 1024 {
        1
    } else {
        max_connections.min(2).max(1)
    };
    let host = url::Url::parse(&probe.final_url)
        .ok()
        .and_then(|u| u.host_str().map(|s| s.to_string()));

    let coord = Arc::new(Coordinator {
        url: original_url,
        final_url: probe.final_url.clone(),
        host,
        resolved_addrs: if cfg.enable_dual_stack {
            probe.resolved_addrs.clone()
        } else {
            Vec::new()
        },
        filename,
        headers,
        force_http1: probe.http1_supported,
        total_size,
        etag: probe.etag.clone(),
        last_modified: probe.last_modified.clone(),
        writer,
        committed: Mutex::new(initial_ranges),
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

    let mut handles = Vec::new();
    for _ in 0..initial_target {
        handles.push(spawn_worker(Arc::clone(&coord)));
    }

    // Telemetry + Adaptive AIMD + Stall Watchdog loop (~50 ms cadence)
    let start_instant = Instant::now();
    let initial_bytes = coord.committed_bytes();
    let mut ewma_speed = 0.0f64;
    let mut last_aimd_check = Instant::now();
    let mut last_checkpoint = Instant::now();
    let mut last_worker_speed_tick = Instant::now();
    let mut last_ramp_speed = 0.0f64;
    let mut stale_ramps: u8 = 0;
    let mut plateau_until: Option<Instant> = None;
    let mut tick_count: u64 = 0;
    let mut short_samples: VecDeque<(Instant, u64)> = VecDeque::with_capacity(32);
    short_samples.push_back((start_instant, initial_bytes));
    let mut rolling_samples: VecDeque<(Instant, u64)> = VecDeque::with_capacity(240);
    rolling_samples.push_back((start_instant, initial_bytes));
    let mut history_ring: VecDeque<u64> = VecDeque::from(vec![0u64; 120]);

    loop {
        tokio::time::sleep(Duration::from_millis(50)).await;
        tick_count += 1;

        let now = Instant::now();

        if control.is_stopping() {
            break;
        }
        if let Some(err) = coord.fatal_error.lock().clone() {
            coord.save_checkpoint();
            bail!(err);
        }

        // Prune finished workers & check stall watchdog; update worker speeds every 250 ms
        let now_epoch = now_ms();
        let update_worker_speeds = tick_count % 5 == 0;
        let worker_dt = if update_worker_speeds {
            let d = now.duration_since(last_worker_speed_tick).as_secs_f64().max(0.05);
            last_worker_speed_tick = now;
            d
        } else {
            0.25
        };

        let mut active_workers = 0usize;
        let mut worker_snaps = Vec::new();
        let mut in_flight_total = 0u64;

        {
            let mut workers = coord.workers.lock();
            workers.retain(|w| !w.finished.load(Ordering::Acquire));
            for w in workers.iter() {
                active_workers += 1;
                in_flight_total += w.in_flight_bytes();

                let cur = w.current.load(Ordering::Acquire);
                let speed_bps = if update_worker_speeds {
                    let prev_snap = w.last_bytes_snapshot.swap(cur, Ordering::AcqRel);
                    let delta = cur.saturating_sub(prev_snap);
                    let inst_w = (delta as f64) / worker_dt;
                    let prev_w_speed = w.speed_bps.load(Ordering::Acquire) as f64;
                    let new_w_speed = if prev_w_speed <= 1.0 {
                        inst_w as u64
                    } else {
                        (prev_w_speed * 0.75 + inst_w * 0.25) as u64
                    };
                    w.speed_bps.store(new_w_speed, Ordering::Release);
                    new_w_speed
                } else {
                    w.speed_bps.load(Ordering::Acquire)
                };

                // Stall detection
                if w.get_state() == WorkerState::Downloading
                    && now_epoch.saturating_sub(w.last_byte_ms.load(Ordering::Acquire))
                        > STALL_TIMEOUT_MS
                {
                    warn!("Worker {} stalled >{}ms; preempting", w.id, STALL_TIMEOUT_MS);
                    w.abort_worker.store(true, Ordering::Release);
                }

                worker_snaps.push(WorkerSnapshot {
                    id: w.id,
                    start: w.start.load(Ordering::Acquire),
                    current: cur,
                    end: w.end.load(Ordering::Acquire),
                    speed_bps,
                    state: w.get_state(),
                });
            }
        }

        let committed_now = coord.committed_bytes();
        let live_total = (committed_now + in_flight_total).min(total_size);

        // 1.0-second sliding window for calm, responsive speed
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

        // 10-second rolling window for steady average & ETA
        rolling_samples.push_back((now, live_total));
        while rolling_samples.len() > 2 {
            if let Some((t, _)) = rolling_samples.front() {
                if now.duration_since(*t) > Duration::from_secs(10) {
                    rolling_samples.pop_front();
                } else {
                    break;
                }
            }
        }
        let avg_bps = if let Some((oldest_t, oldest_b)) = rolling_samples.front() {
            let span = now.duration_since(*oldest_t).as_secs_f64();
            if span >= 0.2 {
                ((live_total.saturating_sub(*oldest_b)) as f64 / span) as u64
            } else {
                ewma_speed as u64
            }
        } else {
            ewma_speed as u64
        };

        let instant_bps = ewma_speed.max(0.0) as u64;
        if history_ring.len() >= 120 {
            history_ring.pop_front();
        }
        history_ring.push_back(instant_bps);

        let remaining = total_size.saturating_sub(live_total);
        let eta_basis = if now.duration_since(start_instant) >= Duration::from_millis(1500)
            && avg_bps > 1024
        {
            avg_bps
        } else {
            instant_bps
        };
        let eta_secs = if eta_basis > 1024 {
            Some(remaining / eta_basis)
        } else {
            None
        };

        {
            let mut snap = snapshot.write();
            snap.downloaded_bytes = live_total;
            snap.instant_speed_bps = instant_bps;
            snap.avg_speed_bps = avg_bps;
            snap.eta_secs = eta_secs;
            snap.active_connections = active_workers as u8;
            snap.target_connections = coord.target_connections.load(Ordering::Acquire);
            snap.completed_ranges = coord.committed.lock().to_vec();
            snap.workers = worker_snaps;
            snap.speed_history = history_ring.iter().copied().collect();
        }

        if coord.is_complete() && active_workers == 0 {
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
        } else if active_workers == 0 && !coord.is_complete() {
            // Ensure at least one worker finishes remaining small gaps
            if !coord.pending_gaps.lock().is_empty() {
                handles.push(spawn_worker(Arc::clone(&coord)));
            } else if !coord.committed.lock().missing_gaps(total_size).is_empty() {
                let gaps = coord.committed.lock().missing_gaps(total_size);
                *coord.pending_gaps.lock() = gaps;
                handles.push(spawn_worker(Arc::clone(&coord)));
            }
        }

        // Progressive AIMD concurrency check every 450 ms (2 -> 4 -> 8 -> 12 -> 16)
        if now.duration_since(last_aimd_check) >= Duration::from_millis(450) {
            last_aimd_check = now;
            if let Some(until) = plateau_until {
                if now >= until {
                    plateau_until = None;
                    stale_ramps = 0;
                    last_ramp_speed = window_1s_bps;
                }
            }
            let in_cooldown = now_epoch < coord.cooldown_until_ms.load(Ordering::Acquire);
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
                let should_ramp = if last_ramp_speed <= 1.0 {
                    true
                } else {
                    window_1s_bps >= last_ramp_speed * 1.03
                };

                if should_ramp {
                    stale_ramps = 0;
                    last_ramp_speed = window_1s_bps;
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
                        handles.push(spawn_worker_delayed(Arc::clone(&coord), (i as u64) * 20));
                    }
                    debug!(
                        "AIMD ramping connections {} -> {} (1s speed {:.2} MB/s)",
                        cur_target,
                        next_target,
                        window_1s_bps / 1_048_576.0
                    );
                } else {
                    stale_ramps += 1;
                    if stale_ramps >= 2 {
                        plateau_until = Some(now + Duration::from_secs(6));
                        debug!(
                            "AIMD plateau at {} connections ({:.2} MB/s); re-checking in 6s",
                            cur_target,
                            window_1s_bps / 1_048_576.0
                        );
                    }
                }
            }
        }

        // Periodic checkpoint every 1.5s
        if now.duration_since(last_checkpoint) >= Duration::from_millis(1500) {
            last_checkpoint = now;
            coord.save_checkpoint();
        }
    }

    // Wait for all workers to flush buffers & exit cleanly
    for h in handles {
        let _ = h.await;
    }

    if let Some(err) = coord.fatal_error.lock().clone() {
        coord.save_checkpoint();
        bail!(err);
    }

    match control.current_signal() {
        ControlSignal::Pause => {
            coord.save_checkpoint();
            let committed = coord.committed_bytes();
            let mut snap = snapshot.write();
            snap.status = DownloadStatus::Paused;
            snap.downloaded_bytes = committed;
            snap.instant_speed_bps = 0;
            snap.active_connections = 0;
            snap.workers.clear();
            snap.completed_ranges = coord.committed.lock().to_vec();
            bail!("__PAUSED__");
        }
        ControlSignal::Cancel => {
            let part_path = coord.writer.part_path().to_path_buf();
            let meta_path = coord.writer.meta_path().to_path_buf();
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
        ControlSignal::Run => {}
    }

    // Safety pass: verify complete
    if !coord.is_complete() {
        coord.save_checkpoint();
        bail!(
            "Download ended incomplete ({}/{} bytes)",
            coord.committed_bytes(),
            total_size
        );
    }

    let writer = Arc::try_unwrap(coord)
        .map_err(|_| anyhow!("Worker references still alive at finalize"))?
        .writer;

    let overwrite = get_http_config().overwrite_existing;
    let final_path = tokio::task::spawn_blocking(move || writer.finalize_with_overwrite(overwrite)).await??;
    {
        let mut snap = snapshot.write();
        snap.status = DownloadStatus::Completed;
        snap.save_path = final_path.clone();
        snap.downloaded_bytes = total_size;
        snap.instant_speed_bps = 0;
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
    let track = WorkerTrack::new(id);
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

type FlushHandle = tokio::task::JoinHandle<Result<(u64, u64)>>;

fn spawn_flush(coord: &Coordinator, buf_start: u64, data: Vec<u8>) -> FlushHandle {
    let len = data.len() as u64;
    let writer = coord.writer.clone();
    tokio::task::spawn_blocking(move || {
        writer.write_all_at(buf_start, &data)?;
        Ok((buf_start, buf_start + len))
    })
}

async fn await_flush(coord: &Coordinator, track: &WorkerTrack, handle: FlushHandle) -> Result<()> {
    let (start, end) = handle.await.context("Disk write task panicked")??;
    track.flushed_up_to.store(end, Ordering::Release);
    coord.commit_range(start, end);
    Ok(())
}

async fn worker_loop(coord: Arc<Coordinator>, track: Arc<WorkerTrack>) {
    let pin_addr = if coord.resolved_addrs.len() >= 2 {
        coord
            .resolved_addrs
            .get((track.id as usize - 1) % coord.resolved_addrs.len())
            .copied()
    } else {
        None
    };
    let pin = coord.host.as_deref().zip(pin_addr);
    let mut using_pin = pin.is_some();

    let mut client = match build_worker_client_pinned(coord.force_http1, pin) {
        Ok(c) => c,
        Err(err) => {
            *coord.fatal_error.lock() = Some(err.to_string());
            track.finished.store(true, Ordering::Release);
            return;
        }
    };
    let max_retries = get_http_config().max_retries_per_worker.clamp(1, 20);
    let base_headers = build_header_map(&coord.headers);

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

        track.set_state(WorkerState::Stealing);
        let Some((seg_start, seg_end, _stolen)) = coord.claim_next_range(&track) else {
            break;
        };

        track.assign_range(seg_start, seg_end);
        let mut cursor = seg_start;
        let mut retries = 0u32;

        while cursor < track.end.load(Ordering::Acquire) {
            if coord.control.is_stopping() || coord.fatal_error.lock().is_some() {
                let target_end = track.end.load(Ordering::Acquire);
                coord.return_gap(cursor, target_end);
                break 'outer;
            }

            track.abort_worker.store(false, Ordering::Release);
            track.set_state(WorkerState::Connecting);

            let req_end = track.end.load(Ordering::Acquire);
            if cursor >= req_end {
                break;
            }

            let range_header = format!("bytes={}-{}", cursor, req_end - 1);
            let resp_res = client
                .get(&coord.final_url)
                .headers(base_headers.clone())
                .header(RANGE, range_header)
                .send()
                .await;

            let resp = match resp_res {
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
                        *coord.fatal_error.lock() = Some(format!("Worker {} failed: {}", track.id, err));
                        break 'outer;
                    }
                    track.set_state(WorkerState::Retrying);
                    tokio::time::sleep(Duration::from_millis(250 * (1 << retries.min(4)))).await;
                    continue;
                }
            };

            let status = resp.status();
            if status == StatusCode::TOO_MANY_REQUESTS || status == StatusCode::SERVICE_UNAVAILABLE {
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

            track.set_state(WorkerState::Downloading);
            track.last_byte_ms.store(now_ms(), Ordering::Release);

            let mut stream = resp.bytes_stream();
            let mut write_buf = Vec::with_capacity(WRITE_BUFFER_BYTES);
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

                // Smooth rate-limiting in 32 KiB slices if limited
                let is_limited = coord.global_limiter.is_limited()
                    || coord.control.per_download_limiter.is_limited();
                let mut offset = 0usize;
                while offset < slice.len() {
                    if coord.control.is_stopping() {
                        break;
                    }
                    let step = if is_limited {
                        LIMITED_SLICE_BYTES.min(slice.len() - offset)
                    } else {
                        slice.len() - offset
                    };
                    if is_limited {
                        acquire_both(
                            &coord.global_limiter,
                            &coord.control.per_download_limiter,
                            step,
                        )
                        .await;
                    }
                    write_buf.extend_from_slice(&slice[offset..offset + step]);
                    offset += step;
                    cursor += step as u64;
                    track.current.store(cursor, Ordering::Release);
                    track.last_byte_ms.store(now_ms(), Ordering::Release);

                    if write_buf.len() >= WRITE_BUFFER_BYTES
                        || last_flush.elapsed() >= Duration::from_secs(1)
                    {
                        if let Some(prev) = pending_flush.take() {
                            if let Err(err) = await_flush(&coord, &track, prev).await {
                                *coord.fatal_error.lock() = Some(err.to_string());
                                break 'outer;
                            }
                        }
                        let data = std::mem::take(&mut write_buf);
                        pending_flush = Some(spawn_flush(&coord, buf_start, data));
                        buf_start = cursor;
                        last_flush = Instant::now();
                    }
                }

                if cursor >= track.end.load(Ordering::Acquire) {
                    break;
                }
            }

            if let Some(prev) = pending_flush.take() {
                if let Err(err) = await_flush(&coord, &track, prev).await {
                    *coord.fatal_error.lock() = Some(err.to_string());
                    break 'outer;
                }
            }
            if !write_buf.is_empty() {
                let data = std::mem::take(&mut write_buf);
                let h = spawn_flush(&coord, buf_start, data);
                if let Err(err) = await_flush(&coord, &track, h).await {
                    *coord.fatal_error.lock() = Some(err.to_string());
                    break 'outer;
                }
            }

            if coord.control.is_stopping() {
                coord.return_gap(cursor, track.end.load(Ordering::Acquire));
                break 'outer;
            }

            if track.abort_worker.load(Ordering::Acquire) || stream_err {
                retries += 1;
                if retries > 5 {
                    coord.return_gap(cursor, track.end.load(Ordering::Acquire));
                    break 'outer;
                }
                track.set_state(WorkerState::Retrying);
                tokio::time::sleep(Duration::from_millis(200 * retries as u64)).await;
                continue;
            }

            // Reached track.end cleanly!
            break;
        }
    }

    track.set_state(WorkerState::Done);
    track.finished.store(true, Ordering::Release);
}

async fn run_single_stream(
    probe: ProbeResult,
    filename: String,
    headers: HashMap<String, String>,
    save_dir: PathBuf,
    global_limiter: Arc<TokenBucket>,
    control: Arc<ActiveControl>,
    snapshot: Arc<RwLock<DownloadSnapshot>>,
) -> Result<PathBuf> {
    let writer = PositionalWriter::open_or_create(&save_dir, &filename, probe.total_size, false)?;
    let client = build_worker_client(probe.http1_supported)?;
    let hdrs = build_header_map(&headers);

    let resp = client.get(&probe.final_url).headers(hdrs).send().await?;
    if !resp.status().is_success() {
        bail!("Server returned HTTP {}", resp.status());
    }

    let mut stream = resp.bytes_stream();
    let mut written = 0u64;
    let mut write_buf = Vec::with_capacity(WRITE_BUFFER_BYTES);
    let mut buf_start = 0u64;

    let start_instant = Instant::now();
    let mut ewma_speed = 0.0f64;
    let mut last_tick = Instant::now();
    let mut short_samples: VecDeque<(Instant, u64)> = VecDeque::with_capacity(32);
    short_samples.push_back((start_instant, 0));
    let mut rolling_samples: VecDeque<(Instant, u64)> = VecDeque::with_capacity(240);
    rolling_samples.push_back((start_instant, 0));
    let mut history_ring: VecDeque<u64> = VecDeque::from(vec![0u64; 120]);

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
                LIMITED_SLICE_BYTES.min(chunk.len() - offset)
            } else {
                chunk.len() - offset
            };
            if is_limited {
                acquire_both(&global_limiter, &control.per_download_limiter, step).await;
            }
            write_buf.extend_from_slice(&chunk[offset..offset + step]);
            offset += step;
            written += step as u64;

            if write_buf.len() >= WRITE_BUFFER_BYTES {
                let data = std::mem::take(&mut write_buf);
                let w = writer.clone();
                let pos = buf_start;
                tokio::task::spawn_blocking(move || w.write_all_at(pos, &data)).await??;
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

            rolling_samples.push_back((now, written));
            while rolling_samples.len() > 2 {
                if let Some((t, _)) = rolling_samples.front() {
                    if now.duration_since(*t) > Duration::from_secs(10) {
                        rolling_samples.pop_front();
                    } else {
                        break;
                    }
                }
            }
            let avg_bps = if let Some((old_t, old_b)) = rolling_samples.front() {
                let span = now.duration_since(*old_t).as_secs_f64();
                if span >= 0.2 {
                    ((written.saturating_sub(*old_b)) as f64 / span) as u64
                } else {
                    ewma_speed as u64
                }
            } else {
                ewma_speed as u64
            };

            let inst = ewma_speed.max(0.0) as u64;
            if history_ring.len() >= 120 {
                history_ring.pop_front();
            }
            history_ring.push_back(inst);

            let eta_basis = if now.duration_since(start_instant) >= Duration::from_millis(1500)
                && avg_bps > 1024
            {
                avg_bps
            } else {
                inst
            };

            let mut snap = snapshot.write();
            snap.downloaded_bytes = written;
            snap.instant_speed_bps = inst;
            snap.avg_speed_bps = avg_bps;
            snap.eta_secs = probe
                .total_size
                .and_then(|tot| (eta_basis > 1024).then(|| tot.saturating_sub(written) / eta_basis));
            snap.active_connections = 1;
            snap.target_connections = 1;
            snap.speed_history = history_ring.iter().copied().collect();
        }
    }

    if !write_buf.is_empty() {
        let w = writer.clone();
        tokio::task::spawn_blocking(move || w.write_all_at(buf_start, &write_buf)).await??;
    }

    match control.current_signal() {
        ControlSignal::Pause => {
            // Non-resumable stream cannot safely resume mid-file, mark Paused cleanly
            let mut snap = snapshot.write();
            snap.status = DownloadStatus::Paused;
            snap.instant_speed_bps = 0;
            snap.active_connections = 0;
            bail!("__PAUSED__");
        }
        ControlSignal::Cancel => {
            let p = writer.part_path().to_path_buf();
            drop(writer);
            let _ = std::fs::remove_file(p);
            let mut snap = snapshot.write();
            snap.status = DownloadStatus::Cancelled;
            snap.instant_speed_bps = 0;
            snap.active_connections = 0;
            bail!("__CANCELLED__");
        }
        ControlSignal::Run => {}
    }

    if probe.total_size.is_none() {
        writer.set_len(written)?;
    }

    let overwrite = get_http_config().overwrite_existing;
    let final_path = tokio::task::spawn_blocking(move || writer.finalize_with_overwrite(overwrite)).await??;
    let mut snap = snapshot.write();
    snap.status = DownloadStatus::Completed;
    snap.save_path = final_path.clone();
    snap.total_bytes = Some(written);
    snap.downloaded_bytes = written;
    snap.instant_speed_bps = 0;
    snap.eta_secs = Some(0);
    snap.active_connections = 0;
    snap.completed_ranges = vec![(0, written)];
    snap.completed_at = Some(Utc::now());
    Ok(final_path)
}
