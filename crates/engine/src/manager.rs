use crate::checksum::verify_checksum as run_checksum;
use crate::http::{HttpClientConfig, infer_filename_from_url, probe_url as http_probe, set_http_config};
use crate::limiter::TokenBucket;
use crate::scheduler::{ActiveControl, run_http_download};
use crate::storage::{MetaCheckpoint, meta_path_for, part_path_for};
use crate::store::{
    default_data_dir, load_settings, load_state, save_settings, save_state,
};
use crate::stream::{detect_stream_kind, probe_stream as stream_probe, run_stream_download};
use crate::types::{
    ChecksumStatus, DownloadId, DownloadKind, DownloadRequest, DownloadSnapshot, DownloadStatus,
    EngineSettings, ProbeResult, StreamProbe,
};
use anyhow::{Result, bail};
use chrono::Utc;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::runtime::Handle;
use tracing::{error, info};
use uuid::Uuid;

struct DownloadEntry {
    snapshot: Arc<RwLock<DownloadSnapshot>>,
    control: Option<Arc<ActiveControl>>,
}

pub struct DownloadManager {
    rt: Handle,
    data_dir: PathBuf,
    settings: RwLock<EngineSettings>,
    global_limiter: Arc<TokenBucket>,
    entries: RwLock<HashMap<DownloadId, DownloadEntry>>,
    order: RwLock<Vec<DownloadId>>,
}

impl DownloadManager {
    pub fn new(rt: Handle) -> Arc<Self> {
        Self::new_with_data_dir(rt, default_data_dir())
    }

    pub fn new_with_data_dir(rt: Handle, data_dir: PathBuf) -> Arc<Self> {
        let settings = load_settings(&data_dir);
        set_http_config(HttpClientConfig::from(&settings));
        let global_limiter = TokenBucket::new(settings.global_speed_limit_bps);
        let restored = load_state(&data_dir);

        let mut map = HashMap::new();
        let mut order = Vec::new();
        for snap in restored.downloads {
            order.push(snap.id);
            map.insert(
                snap.id,
                DownloadEntry {
                    snapshot: Arc::new(RwLock::new(snap)),
                    control: None,
                },
            );
        }

        Arc::new(Self {
            rt,
            data_dir,
            settings: RwLock::new(settings),
            global_limiter,
            entries: RwLock::new(map),
            order: RwLock::new(order),
        })
    }

    pub fn data_dir(&self) -> &PathBuf {
        &self.data_dir
    }

    pub fn settings(&self) -> EngineSettings {
        self.settings.read().clone()
    }

    pub fn update_settings(self: &Arc<Self>, new_settings: EngineSettings) -> Result<()> {
        self.global_limiter
            .set_limit(new_settings.global_speed_limit_bps);
        set_http_config(HttpClientConfig::from(&new_settings));
        save_settings(&self.data_dir, &new_settings)?;
        *self.settings.write() = new_settings;
        self.pump_queue();
        Ok(())
    }

    pub fn clear_completed(&self) -> usize {
        let mut entries = self.entries.write();
        let mut order = self.order.write();
        let mut removed = 0usize;
        order.retain(|id| {
            let remove = entries
                .get(id)
                .map(|e| {
                    matches!(
                        e.snapshot.read().status,
                        DownloadStatus::Completed | DownloadStatus::Cancelled
                    )
                })
                .unwrap_or(true);
            if remove {
                entries.remove(id);
                removed += 1;
                false
            } else {
                true
            }
        });
        drop(order);
        drop(entries);
        if removed > 0 {
            self.persist_state();
        }
        removed
    }

    pub fn set_global_limit(&self, limit_bps: Option<u64>) -> Result<()> {
        let mut s = self.settings.write();
        s.global_speed_limit_bps = limit_bps;
        self.global_limiter.set_limit(limit_bps);
        save_settings(&self.data_dir, &s)?;
        Ok(())
    }

    pub fn set_download_limit(&self, id: DownloadId, limit_bps: Option<u64>) {
        let entries = self.entries.read();
        if let Some(entry) = entries.get(&id) {
            entry.snapshot.write().speed_limit_bps = limit_bps;
            if let Some(ctrl) = &entry.control {
                ctrl.per_download_limiter.set_limit(limit_bps);
            }
        }
        self.persist_state();
    }

    pub async fn probe_url(
        url: &str,
        headers: &HashMap<String, String>,
    ) -> Result<ProbeResult> {
        http_probe(url, headers).await
    }

    pub async fn probe_stream(
        url: &str,
        headers: &HashMap<String, String>,
        kind_hint: Option<DownloadKind>,
    ) -> Result<StreamProbe> {
        stream_probe(url, headers, kind_hint).await
    }

    pub fn add_download(self: &Arc<Self>, req: DownloadRequest) -> DownloadId {
        let id = Uuid::new_v4();
        let kind = req
            .kind
            .or_else(|| detect_stream_kind(&req.url, None))
            .unwrap_or(DownloadKind::Http);
        let explicit_filename = req
            .filename
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());
        let filename = req
            .filename
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| infer_filename_from_url(&req.url));

        let save_path = req.save_dir.join(&filename);
        let snap = DownloadSnapshot {
            id,
            kind,
            filename,
            explicit_filename,
            url: req.url,
            final_url: None,
            save_dir: req.save_dir,
            save_path,
            status: if req.auto_start {
                DownloadStatus::Queued
            } else {
                DownloadStatus::Paused
            },
            total_bytes: None,
            downloaded_bytes: 0,
            instant_speed_bps: 0,
            avg_speed_bps: 0,
            eta_secs: None,
            resumable: false,
            active_connections: 0,
            target_connections: 0,
            max_connections: req.max_connections.max(1),
            speed_limit_bps: req.speed_limit_bps,
            completed_ranges: Vec::new(),
            workers: Vec::new(),
            speed_history: vec![0; 120],
            checksum_result: None,
            expected_checksum: req.expected_checksum,
            etag: None,
            last_modified: None,
            headers: req.headers,
            selected_variant: req.selected_variant,
            segments_total: None,
            segments_done: None,
            server_info: None,
            created_at: Utc::now(),
            completed_at: None,
        };

        {
            let mut entries = self.entries.write();
            entries.insert(
                id,
                DownloadEntry {
                    snapshot: Arc::new(RwLock::new(snap)),
                    control: None,
                },
            );
            self.order.write().insert(0, id);
        }

        self.persist_state();
        if req.auto_start {
            self.pump_queue();
        }
        id
    }

    pub fn start_or_resume(self: &Arc<Self>, id: DownloadId) {
        {
            let entries = self.entries.read();
            let Some(entry) = entries.get(&id) else {
                return;
            };
            let mut snap = entry.snapshot.write();
            if snap.status.is_active() || snap.status == DownloadStatus::Completed {
                return;
            }
            snap.status = DownloadStatus::Queued;
        }
        self.pump_queue();
    }

    pub fn pause(&self, id: DownloadId) {
        let entries = self.entries.read();
        if let Some(entry) = entries.get(&id) {
            if let Some(ctrl) = &entry.control {
                ctrl.request_pause();
            } else {
                let mut snap = entry.snapshot.write();
                if snap.status == DownloadStatus::Queued {
                    snap.status = DownloadStatus::Paused;
                }
            }
        }
        self.persist_state();
    }

    pub fn pause_all(&self) {
        let entries = self.entries.read();
        for entry in entries.values() {
            if let Some(ctrl) = &entry.control {
                ctrl.request_pause();
            } else {
                let mut snap = entry.snapshot.write();
                if snap.status == DownloadStatus::Queued {
                    snap.status = DownloadStatus::Paused;
                }
            }
        }
        self.persist_state();
    }

    pub fn resume_all(self: &Arc<Self>) {
        {
            let entries = self.entries.read();
            for entry in entries.values() {
                let mut snap = entry.snapshot.write();
                if matches!(snap.status, DownloadStatus::Paused | DownloadStatus::Failed(_)) {
                    snap.status = DownloadStatus::Queued;
                }
            }
        }
        self.pump_queue();
    }

    pub fn cancel(&self, id: DownloadId) {
        let entries = self.entries.read();
        if let Some(entry) = entries.get(&id) {
            if let Some(ctrl) = &entry.control {
                ctrl.request_cancel();
            } else {
                let mut snap = entry.snapshot.write();
                snap.status = DownloadStatus::Cancelled;
                let _ = std::fs::remove_file(part_path_for(&snap.save_dir, &snap.filename));
                let _ = std::fs::remove_file(meta_path_for(&snap.save_dir, &snap.filename));
            }
        }
        self.persist_state();
    }

    pub fn remove(&self, id: DownloadId, delete_files: bool) {
        let removed_snap = {
            let mut entries = self.entries.write();
            let entry = entries.remove(&id);
            self.order.write().retain(|&x| x != id);
            entry.map(|e| {
                if let Some(ctrl) = &e.control {
                    ctrl.request_cancel();
                }
                e.snapshot.read().clone()
            })
        };

        if delete_files {
            if let Some(snap) = removed_snap {
                let _ = std::fs::remove_file(&snap.save_path);
                let _ = std::fs::remove_file(part_path_for(&snap.save_dir, &snap.filename));
                let _ = std::fs::remove_file(meta_path_for(&snap.save_dir, &snap.filename));
                let seg_dir = snap
                    .save_dir
                    .join(format!(".{}.dart.segs", snap.filename));
                let _ = std::fs::remove_dir_all(seg_dir);
            }
        }
        self.persist_state();
    }

    /// Refreshes an expired URL (keeping already downloaded `.dart.part` & `.dart.meta` byte ranges).
    pub fn refresh_url(
        self: &Arc<Self>,
        id: DownloadId,
        new_url: String,
        new_headers: Option<HashMap<String, String>>,
        auto_resume: bool,
    ) -> Result<()> {
        {
            let entries = self.entries.read();
            let Some(entry) = entries.get(&id) else {
                bail!("Download not found");
            };
            let mut snap = entry.snapshot.write();
            if snap.status.is_active() {
                bail!("Pause the download before refreshing its URL");
            }
            snap.url = new_url.clone();
            snap.final_url = None;
            snap.server_info = None;
            if let Some(hdrs) = new_headers {
                snap.headers = hdrs;
            }
            let meta_path = meta_path_for(&snap.save_dir, &snap.filename);
            if let Ok(mut cp) = MetaCheckpoint::load(&meta_path) {
                cp.url = new_url;
                cp.final_url = None;
                cp.headers = snap.headers.clone();
                let _ = cp.save_atomic(&meta_path);
            }
            if matches!(snap.status, DownloadStatus::Failed(_)) {
                snap.status = DownloadStatus::Paused;
            }
        }
        self.persist_state();
        if auto_resume {
            self.start_or_resume(id);
        }
        Ok(())
    }

    pub fn verify_download_checksum(self: &Arc<Self>, id: DownloadId, expected_hex: String) {
        let Some(snap_arc) = self.get_snapshot_arc(id) else {
            return;
        };
        let path = {
            let mut snap = snap_arc.write();
            snap.expected_checksum = Some(expected_hex.clone());
            snap.checksum_result = Some(ChecksumStatus::Verifying);
            snap.save_path.clone()
        };
        let this = Arc::clone(self);
        self.rt.spawn(async move {
            let res = run_checksum(&path, &expected_hex).await;
            snap_arc.write().checksum_result = Some(res);
            this.persist_state();
        });
    }

    pub fn list_snapshots(&self) -> Vec<DownloadSnapshot> {
        let order = self.order.read();
        let entries = self.entries.read();
        order
            .iter()
            .filter_map(|id| entries.get(id).map(|e| e.snapshot.read().clone()))
            .collect()
    }

    pub fn get_snapshot(&self, id: DownloadId) -> Option<DownloadSnapshot> {
        self.entries
            .read()
            .get(&id)
            .map(|e| e.snapshot.read().clone())
    }

    fn get_snapshot_arc(&self, id: DownloadId) -> Option<Arc<RwLock<DownloadSnapshot>>> {
        self.entries
            .read()
            .get(&id)
            .map(|e| Arc::clone(&e.snapshot))
    }

    pub fn aggregate_stats(&self) -> (u64, u64, u64, usize, bool) {
        let entries = self.entries.read();
        let mut total_speed = 0u64;
        let mut active_downloaded = 0u64;
        let mut active_total = 0u64;
        let mut active_count = 0usize;
        let mut any_failed = false;

        for entry in entries.values() {
            let s = entry.snapshot.read();
            if s.status.is_active() {
                active_count += 1;
                total_speed += s.instant_speed_bps;
                active_downloaded += s.downloaded_bytes;
                if let Some(t) = s.total_bytes {
                    active_total += t;
                }
            } else if matches!(s.status, DownloadStatus::Failed(_)) {
                any_failed = true;
            }
        }
        (
            total_speed,
            active_downloaded,
            active_total,
            active_count,
            any_failed,
        )
    }

    pub fn pump_queue(self: &Arc<Self>) {
        let max_concurrent = self.settings.read().max_concurrent_downloads.max(1);
        let to_start: Vec<DownloadId> = {
            let entries = self.entries.read();
            let active_count = entries
                .values()
                .filter(|e| e.snapshot.read().status.is_active())
                .count();
            if active_count >= max_concurrent {
                return;
            }
            let slots = max_concurrent - active_count;
            let order = self.order.read();
            // Start oldest queued first (reverse of insert(0))
            order
                .iter()
                .rev()
                .filter(|id| {
                    entries
                        .get(id)
                        .map(|e| e.snapshot.read().status == DownloadStatus::Queued)
                        .unwrap_or(false)
                })
                .take(slots)
                .copied()
                .collect()
        };

        for id in to_start {
            self.launch_task(id);
        }
    }

    fn launch_task(self: &Arc<Self>, id: DownloadId) {
        let (snap_arc, ctrl, kind, url, headers, save_dir, filename_opt, max_conns, variant, expected_checksum) = {
            let mut entries = self.entries.write();
            let Some(entry) = entries.get_mut(&id) else {
                return;
            };
            let snap_read = entry.snapshot.read();
            if snap_read.status.is_active() {
                return;
            }
            let ctrl = ActiveControl::new(snap_read.speed_limit_bps);
            let kind = snap_read.kind;
            let url = snap_read.url.clone();
            let headers = snap_read.headers.clone();
            let save_dir = snap_read.save_dir.clone();
            let filename_opt = if snap_read.explicit_filename {
                Some(snap_read.filename.clone())
            } else {
                None
            };
            let max_conns = snap_read.max_connections;
            let variant = snap_read.selected_variant.clone();
            let expected_checksum = snap_read.expected_checksum.clone();
            drop(snap_read);

            entry.control = Some(Arc::clone(&ctrl));
            entry.snapshot.write().status = DownloadStatus::Probing;
            (
                Arc::clone(&entry.snapshot),
                ctrl,
                kind,
                url,
                headers,
                save_dir,
                filename_opt,
                max_conns,
                variant,
                expected_checksum,
            )
        };

        let manager = Arc::clone(self);
        let global_limiter = Arc::clone(&self.global_limiter);

        self.rt.spawn(async move {
            let result = match kind {
                DownloadKind::Http => {
                    run_http_download(
                        id,
                        url,
                        headers,
                        save_dir,
                        filename_opt,
                        max_conns,
                        global_limiter,
                        ctrl,
                        Arc::clone(&snap_arc),
                    )
                    .await
                }
                DownloadKind::Hls | DownloadKind::Dash => {
                    run_stream_download(
                        id,
                        kind,
                        url,
                        headers,
                        save_dir,
                        filename_opt,
                        variant,
                        max_conns,
                        global_limiter,
                        ctrl,
                        Arc::clone(&snap_arc),
                    )
                    .await
                }
            };

            match result {
                Ok(final_path) => {
                    info!("Download {} completed -> {}", id, final_path.display());
                    if manager.settings.read().auto_verify_checksum {
                        if let Some(expected) = expected_checksum {
                            snap_arc.write().checksum_result = Some(ChecksumStatus::Verifying);
                            let status = run_checksum(&final_path, &expected).await;
                            snap_arc.write().checksum_result = Some(status);
                        }
                    }
                }
                Err(err) => {
                    let msg = err.to_string();
                    if msg != "__PAUSED__" && msg != "__CANCELLED__" {
                        error!("Download {} failed: {}", id, msg);
                        let mut snap = snap_arc.write();
                        snap.status = DownloadStatus::Failed(msg);
                        snap.instant_speed_bps = 0;
                        snap.active_connections = 0;
                        snap.workers.clear();
                    }
                }
            }

            {
                let mut entries = manager.entries.write();
                if let Some(entry) = entries.get_mut(&id) {
                    entry.control = None;
                }
            }
            manager.persist_state();
            manager.pump_queue();
        });
    }

    pub fn persist_state(&self) {
        let snaps = self.list_snapshots();
        if let Err(err) = save_state(&self.data_dir, &snaps) {
            error!("Failed to persist state: {}", err);
        }
    }
}
