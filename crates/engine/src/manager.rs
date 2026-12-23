use crate::checksum::verify_checksum as run_checksum;
use crate::http::{
    CapturedHttpHint, HttpClientConfig, SMALL_FILE_FAST_PATH_BYTES, infer_filename_from_url,
    prewarm_http_clients, probe_url as http_probe, set_http_config,
};
use crate::limiter::TokenBucket;
use crate::scheduler::{ActiveControl, run_http_download};
use crate::storage::{MetaCheckpoint, meta_path_for, part_path_for};
use crate::store::{
    default_data_dir, load_settings, load_state, save_settings, save_state,
};
use crate::stream::{probe_stream as stream_probe, run_stream_download};
use crate::torrent::{
    TorrentRuntime, detect_download_kind, extract_magnet_info_hash, infer_torrent_display_name,
    parse_local_torrent_path, parse_torrent_file, run_torrent_download,
};
use crate::types::{
    ChecksumStatus, DownloadId, DownloadKind, DownloadRequest, DownloadSnapshot, DownloadStatus,
    EngineSettings, ProbeResult, SeedingPolicy, StreamProbe, TorrentInfo, TorrentProbe, YtdlInfo,
    YtdlOptions, YtdlProbe,
};
use crate::ytdl::{
    YtdlInstallProgress, find_ytdlp, get_ytdlp_version, install_or_update_ytdlp,
    probe_ytdl as ytdl_probe, run_ytdl_download,
};
use anyhow::{Result, bail};
use chrono::Utc;
use parking_lot::RwLock;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::runtime::Handle;
use tracing::{error, info};
use uuid::Uuid;

struct DownloadEntry {
    snapshot: Arc<RwLock<DownloadSnapshot>>,
    control: Option<Arc<ActiveControl>>,
    captured_hint: Option<CapturedHttpHint>,
}

pub struct DownloadManager {
    rt: Handle,
    data_dir: PathBuf,
    settings: RwLock<EngineSettings>,
    global_limiter: Arc<TokenBucket>,
    torrent_runtime: Arc<TorrentRuntime>,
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
        rt.spawn_blocking(prewarm_http_clients);
        let global_limiter = TokenBucket::new(settings.global_speed_limit_bps);
        let torrent_runtime = Arc::new(TorrentRuntime::new(data_dir.clone()));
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
                    captured_hint: None,
                },
            );
        }

        Arc::new(Self {
            rt,
            data_dir,
            settings: RwLock::new(settings),
            global_limiter,
            torrent_runtime,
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
        self.torrent_runtime.apply_live_rate_limits(&new_settings);
        set_http_config(HttpClientConfig::from(&new_settings));
        save_settings(&self.data_dir, &new_settings)?;
        let reload_settings = new_settings.clone();
        *self.settings.write() = new_settings;
        let runtime = Arc::clone(&self.torrent_runtime);
        self.rt.spawn(async move {
            runtime.maybe_reload_if_idle(&reload_settings).await;
        });
        self.pump_queue();
        Ok(())
    }

    pub fn clear_completed(&self) -> usize {
        let mut entries = self.entries.write();
        let mut order = self.order.write();
        let mut removed = 0usize;
        let mut removed_torrents: Vec<(DownloadId, Option<String>)> = Vec::new();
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
                if let Some(entry) = entries.remove(id) {
                    let s = entry.snapshot.read();
                    if s.kind == DownloadKind::Torrent {
                        let hash = s
                            .torrent
                            .as_ref()
                            .map(|t| t.info_hash.clone())
                            .filter(|h| !h.is_empty());
                        removed_torrents.push((*id, hash));
                    }
                }
                removed += 1;
                false
            } else {
                true
            }
        });
        drop(order);
        drop(entries);
        if !removed_torrents.is_empty() {
            let runtime = Arc::clone(&self.torrent_runtime);
            self.rt.spawn(async move {
                for (tid, hash) in removed_torrents {
                    runtime.remove_cached_torrent_meta(tid);
                    if let Some(h) = hash {
                        runtime.delete_from_session(&h, false).await;
                    }
                }
            });
        }
        if removed > 0 {
            self.persist_state();
        }
        removed
    }

    pub fn set_global_limit(&self, limit_bps: Option<u64>) -> Result<()> {
        let mut s = self.settings.write();
        s.global_speed_limit_bps = limit_bps;
        self.global_limiter.set_limit(limit_bps);
        self.torrent_runtime.apply_live_rate_limits(&s);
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

    /// Probes a video/audio page or playlist using `yt-dlp`.
    pub async fn probe_ytdl(
        &self,
        url: &str,
        headers: &HashMap<String, String>,
        cookies_from_browser: Option<&str>,
    ) -> Result<YtdlProbe> {
        let settings = self.settings();
        ytdl_probe(url, headers, cookies_from_browser, &settings, &self.data_dir).await
    }

    /// Returns the resolved `yt-dlp` binary path, if installed.
    pub fn ytdlp_path(&self) -> Option<PathBuf> {
        let settings = self.settings();
        find_ytdlp(settings.ytdl_path.as_deref(), Some(&self.data_dir))
    }

    /// Returns the installed `yt-dlp` path and version string, if available.
    pub async fn ytdlp_status(&self) -> (Option<PathBuf>, Option<String>) {
        let Some(exe) = self.ytdlp_path() else {
            return (None, None);
        };
        let ver = get_ytdlp_version(&exe).await.ok();
        (Some(exe), ver)
    }

    /// Downloads or updates the managed `yt-dlp` binary into `<data_dir>/bin/`.
    pub async fn install_ytdlp(
        &self,
        on_progress: impl FnMut(YtdlInstallProgress) + Send,
    ) -> Result<(PathBuf, String)> {
        let proxy = self.settings().proxy_url;
        install_or_update_ytdlp(&self.data_dir, proxy.as_deref(), on_progress).await
    }

    /// Probes a local `.torrent` file offline without touching the network or BitTorrent session.
    pub fn probe_torrent_file(path: &Path) -> Result<TorrentProbe> {
        parse_torrent_file(path)
    }

    /// Probes a local `.torrent` file, HTTP(S) `.torrent` URL, or `magnet:?...` URI
    /// and returns its metadata and file list.
    pub async fn probe_torrent(
        self: &Arc<Self>,
        source: &str,
        headers: &HashMap<String, String>,
    ) -> Result<TorrentProbe> {
        let settings = self.settings();
        let known = self.known_torrent_snapshots();
        self.torrent_runtime
            .probe_torrent(source, headers, &settings, &known)
            .await
    }

    /// Updates the selected file indices for an existing torrent download.
    pub fn update_torrent_files(
        self: &Arc<Self>,
        id: DownloadId,
        selected_files: Vec<usize>,
    ) -> Result<()> {
        if selected_files.is_empty() {
            bail!("At least one file must be selected");
        }
        let info_hash = {
            let entries = self.entries.read();
            let Some(entry) = entries.get(&id) else {
                bail!("Download not found");
            };
            let mut snap = entry.snapshot.write();
            if snap.kind != DownloadKind::Torrent {
                bail!("Download is not a BitTorrent download");
            }
            let t = snap.torrent.get_or_insert_with(TorrentInfo::default);
            t.selected_files = Some(selected_files.clone());
            for f in &mut t.files {
                f.selected = selected_files.contains(&f.index);
            }
            if t.info_hash.is_empty() {
                None
            } else {
                Some(t.info_hash.clone())
            }
        };
        self.persist_state();
        if let Some(hash) = info_hash {
            let runtime = Arc::clone(&self.torrent_runtime);
            self.rt.spawn(async move {
                if let Err(err) = runtime.update_only_files(&hash, &selected_files).await {
                    error!("Failed updating selected files for torrent {}: {}", id, err);
                }
            });
        }
        Ok(())
    }

    /// Overrides the seeding policy for a specific torrent (`None` reverts to global setting).
    pub fn set_torrent_seeding_policy(&self, id: DownloadId, policy: Option<SeedingPolicy>) {
        {
            let entries = self.entries.read();
            if let Some(entry) = entries.get(&id) {
                let mut snap = entry.snapshot.write();
                if snap.kind == DownloadKind::Torrent {
                    let t = snap.torrent.get_or_insert_with(TorrentInfo::default);
                    t.seeding_policy_override = policy;
                }
                if let Some(ctrl) = &entry.control {
                    ctrl.notify.notify_waiters();
                }
            }
        }
        self.persist_state();
    }

    /// Stops a currently seeding torrent cleanly and transitions it to `Completed`.
    pub fn stop_seeding(&self, id: DownloadId) {
        self.set_torrent_seeding_policy(id, Some(SeedingPolicy::PauseOnComplete));
    }

    fn known_torrent_snapshots(&self) -> Vec<(Option<String>, DownloadStatus)> {
        self.entries
            .read()
            .values()
            .filter_map(|e| {
                let s = e.snapshot.read();
                if s.kind == DownloadKind::Torrent {
                    let hash = s
                        .torrent
                        .as_ref()
                        .map(|t| t.info_hash.clone())
                        .filter(|h| !h.is_empty());
                    Some((hash, s.status.clone()))
                } else {
                    None
                }
            })
            .collect()
    }

    pub fn add_download(self: &Arc<Self>, req: DownloadRequest) -> DownloadId {
        let id = Uuid::new_v4();
        let kind = req
            .kind
            .unwrap_or_else(|| detect_download_kind(&req.url, None));
        let explicit_filename = req
            .filename
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty());

        let local_torrent_probe = if kind == DownloadKind::Torrent {
            parse_local_torrent_path(&req.url)
                .filter(|p| p.exists())
                .and_then(|p| parse_torrent_file(&p).ok())
        } else {
            None
        };

        let filename = req
            .filename
            .clone()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| local_torrent_probe.as_ref().map(|p| p.name.clone()))
            .unwrap_or_else(|| {
                if kind == DownloadKind::Torrent {
                    infer_torrent_display_name(&req.url)
                } else {
                    infer_filename_from_url(&req.url)
                }
            });

        let (initial_total_bytes, initial_segments_total, initial_torrent) =
            if kind == DownloadKind::Torrent {
                if let Some(probe) = local_torrent_probe {
                    let total_selected: u64 = probe
                        .files
                        .iter()
                        .filter(|f| {
                            req.selected_files
                                .as_deref()
                                .is_none_or(|sel| sel.contains(&f.index))
                        })
                        .map(|f| f.length)
                        .sum();
                    let files = probe
                        .files
                        .into_iter()
                        .map(|mut f| {
                            f.selected = req
                                .selected_files
                                .as_deref()
                                .is_none_or(|sel| sel.contains(&f.index));
                            f
                        })
                        .collect();
                    let info = TorrentInfo {
                        info_hash: probe.info_hash,
                        total_pieces: probe.total_pieces,
                        piece_length: probe.piece_length,
                        is_private: probe.is_private,
                        metadata_resolved: true,
                        selected_files: req.selected_files,
                        seeding_policy_override: req.seeding_policy,
                        upload_speed_limit_bps: req.upload_speed_limit_bps,
                        files,
                        ..Default::default()
                    };
                    (
                        Some(total_selected),
                        Some(probe.total_pieces as usize),
                        Some(info),
                    )
                } else {
                    let info = TorrentInfo {
                        info_hash: extract_magnet_info_hash(&req.url).unwrap_or_default(),
                        selected_files: req.selected_files,
                        seeding_policy_override: req.seeding_policy,
                        upload_speed_limit_bps: req.upload_speed_limit_bps,
                        ..Default::default()
                    };
                    (None, None, Some(info))
                }
            } else {
                (req.known_total_bytes.filter(|&n| n > 0), None, None)
            };

        let captured_hint = if kind == DownloadKind::Http
            && req.known_accept_ranges == Some(true)
            && req
                .known_total_bytes
                .is_some_and(|n| n > SMALL_FILE_FAST_PATH_BYTES)
        {
            Some(CapturedHttpHint {
                total_bytes: req.known_total_bytes.unwrap(),
                etag: req.known_etag.clone(),
                last_modified: req.known_last_modified.clone(),
            })
        } else {
            None
        };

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
            total_bytes: initial_total_bytes,
            downloaded_bytes: 0,
            instant_speed_bps: 0,
            avg_speed_bps: 0,
            disk_io_bps: 0,
            eta_secs: None,
            resumable: matches!(kind, DownloadKind::Torrent | DownloadKind::Ytdl)
                || (kind == DownloadKind::Http
                    && req.known_accept_ranges == Some(true)
                    && initial_total_bytes.is_some()),
            active_connections: 0,
            target_connections: 0,
            max_connections: req.max_connections.max(1),
            speed_limit_bps: req.speed_limit_bps,
            completed_ranges: Vec::new(),
            workers: Vec::new(),
            speed_history: Vec::new(),
            checksum_result: None,
            expected_checksum: req.expected_checksum,
            etag: req.known_etag,
            last_modified: req.known_last_modified,
            headers: req.headers,
            selected_variant: req.selected_variant,
            segments_total: initial_segments_total,
            segments_done: if kind == DownloadKind::Torrent && initial_segments_total.is_some() {
                Some(0)
            } else {
                None
            },
            server_info: None,
            torrent: initial_torrent,
            ytdl: if kind == DownloadKind::Ytdl {
                let s = self.settings();
                let mut opts = req.ytdl.unwrap_or_else(|| YtdlOptions {
                    format_selector: s.ytdl_default_format.clone(),
                    embed_metadata: s.ytdl_embed_metadata,
                    cookies_from_browser: s.ytdl_cookies_from_browser.clone(),
                    ..Default::default()
                });
                if opts.cookies_from_browser.is_none() {
                    opts.cookies_from_browser = s.ytdl_cookies_from_browser.clone();
                }
                if opts.format_selector.is_none() && !opts.audio_only {
                    opts.format_selector = s.ytdl_default_format.clone();
                }
                Some(YtdlInfo {
                    options: opts,
                    ..Default::default()
                })
            } else {
                None
            },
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
                    captured_hint,
                },
            );
            self.order.write().insert(0, id);
        }

        if req.auto_start {
            self.pump_queue();
        }
        self.persist_state();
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
        let inactive_torrent_cleanup = {
            let entries = self.entries.read();
            if let Some(entry) = entries.get(&id) {
                if let Some(ctrl) = &entry.control {
                    ctrl.request_cancel();
                    None
                } else {
                    let mut snap = entry.snapshot.write();
                    let was_completed = snap.status == DownloadStatus::Completed
                        || snap.completed_at.is_some();
                    snap.status = DownloadStatus::Cancelled;
                    if snap.kind == DownloadKind::Torrent {
                        let hash = snap
                            .torrent
                            .as_ref()
                            .map(|t| t.info_hash.clone())
                            .filter(|h| !h.is_empty());
                        Some((hash, !was_completed))
                    } else {
                        let _ = std::fs::remove_file(part_path_for(&snap.save_dir, &snap.filename));
                        let _ = std::fs::remove_file(meta_path_for(&snap.save_dir, &snap.filename));
                        None
                    }
                }
            } else {
                None
            }
        };
        if let Some((hash_opt, delete_partial)) = inactive_torrent_cleanup {
            let runtime = Arc::clone(&self.torrent_runtime);
            self.rt.spawn(async move {
                runtime.remove_cached_torrent_meta(id);
                if let Some(hash) = hash_opt {
                    runtime.delete_from_session(&hash, delete_partial).await;
                }
            });
        }
        self.persist_state();
    }

    pub fn remove(&self, id: DownloadId, delete_files: bool) {
        let removed_snap = {
            let mut entries = self.entries.write();
            let entry = entries.remove(&id);
            self.order.write().retain(|&x| x != id);
            entry.map(|e| {
                let snap = e.snapshot.read().clone();
                if let Some(ctrl) = &e.control {
                    if snap.kind == DownloadKind::Torrent {
                        // Pause the worker loop so the spawned delete_from_session is the sole
                        // authority for removing session state and honoring `delete_files`.
                        ctrl.request_pause();
                    } else {
                        ctrl.request_cancel();
                    }
                }
                snap
            })
        };

        if let Some(snap) = removed_snap {
            if snap.kind == DownloadKind::Torrent {
                let hash = snap
                    .torrent
                    .as_ref()
                    .map(|t| t.info_hash.clone())
                    .filter(|h| !h.is_empty());
                let save_path = snap.save_path.clone();
                let save_dir = snap.save_dir.clone();
                let runtime = Arc::clone(&self.torrent_runtime);
                self.rt.spawn(async move {
                    runtime.remove_cached_torrent_meta(id);
                    if let Some(h) = hash {
                        runtime.delete_from_session(&h, delete_files).await;
                    }
                    if delete_files {
                        // Fallback cleanup if the torrent was not currently loaded in the session.
                        if save_path.is_file() {
                            let _ = std::fs::remove_file(&save_path);
                        } else if save_path.is_dir()
                            && save_path != save_dir
                            && save_path.starts_with(&save_dir)
                        {
                            let _ = std::fs::remove_dir_all(&save_path);
                        }
                    }
                });
            } else if delete_files {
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
                .filter(|e| e.snapshot.read().status.is_downloading())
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
        let (
            snap_arc,
            ctrl,
            kind,
            url,
            headers,
            save_dir,
            filename_opt,
            max_conns,
            variant,
            expected_checksum,
            captured_hint,
            ytdl_opts,
        ) = {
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
            let ytdl_opts = snap_read.ytdl.as_ref().map(|y| y.options.clone());
            drop(snap_read);

            let captured_hint = entry.captured_hint.take();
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
                captured_hint,
                ytdl_opts,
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
                        captured_hint,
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
                DownloadKind::Torrent => {
                    let runtime = Arc::clone(&manager.torrent_runtime);
                    let mgr_for_settings = Arc::clone(&manager);
                    let settings_getter: Arc<dyn Fn() -> EngineSettings + Send + Sync> =
                        Arc::new(move || mgr_for_settings.settings());
                    let mgr_for_persist = Arc::clone(&manager);
                    let persist_cb: Arc<dyn Fn() + Send + Sync> =
                        Arc::new(move || mgr_for_persist.persist_state());
                    let known = manager.known_torrent_snapshots();
                    run_torrent_download(
                        id,
                        url,
                        headers,
                        save_dir,
                        filename_opt,
                        runtime,
                        settings_getter,
                        persist_cb,
                        known,
                        ctrl,
                        Arc::clone(&snap_arc),
                    )
                    .await
                }
                DownloadKind::Ytdl => {
                    let settings = manager.settings();
                    let data_dir = manager.data_dir.clone();
                    let opts = ytdl_opts.unwrap_or_else(|| YtdlOptions {
                        format_selector: settings.ytdl_default_format.clone(),
                        embed_metadata: settings.ytdl_embed_metadata,
                        cookies_from_browser: settings.ytdl_cookies_from_browser.clone(),
                        ..Default::default()
                    });
                    run_ytdl_download(
                        id,
                        url,
                        headers,
                        save_dir,
                        filename_opt,
                        opts,
                        max_conns,
                        global_limiter,
                        settings,
                        data_dir,
                        ctrl,
                        Arc::clone(&snap_arc),
                    )
                    .await
                }
            };

            match result {
                Ok(final_path) => {
                    info!("Download {} completed -> {}", id, final_path.display());
                    if manager.settings.read().auto_verify_checksum && final_path.is_file() {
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
                        if let Some(t) = &mut snap.torrent {
                            t.upload_speed_bps = 0;
                            t.peers_connected = 0;
                            t.seeders = 0;
                        }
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
