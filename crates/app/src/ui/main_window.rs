use crate::ipc::{IpcBridge, IpcCommand};
use crate::platform::{
    TaskbarProgress, TaskbarState, TrayAction, TrayController, bring_window_to_front_once,
};
use crate::ui::add_window::open_add_window;
use crate::ui::canvas_widgets::{dart_brand_mark, segment_map_bar, speed_sparkline};
use crate::ui::format::{
    format_bitrate, format_bytes, format_eta, format_percent, format_ratio, format_speed,
    format_speed_dual,
};
use crate::ui::icons::{
    ICON_CHECK, ICON_CHECK_CHECK, ICON_CHEVRON_DOWN, ICON_CHEVRON_UP,
    ICON_CIRCLE_CHECK, ICON_CLOCK, ICON_CLOSE, ICON_COPY, ICON_DELETE, ICON_DOWNLOAD,
    ICON_EXTERNAL_LINK, ICON_FILE, ICON_FILM, ICON_FOLDER_OPEN, ICON_GLOBE, ICON_INBOX, ICON_LINK,
    ICON_PANEL_BOTTOM, ICON_PANEL_BOTTOM_OPEN, ICON_PAUSE, ICON_PLAY, ICON_PLUS, ICON_ROTATE_CW,
    ICON_SEARCH, ICON_SETTINGS, ICON_SHIELD_CHECK, ICON_TRIANGLE_ALERT, btn_icon, file_type_icon,
    ui_icon,
};
use crate::ui::progress_dialog::{format_peer_transport, open_progress_dialog, peer_state_style};
use crate::ui::settings_window::{SettingsSection, open_settings_window};
use crate::ui::theme::hex;
use crate::updater_state::{AppUpdater, UiUpdateStatus};
use dart_engine::{
    ChecksumStatus, DownloadId, DownloadKind, DownloadManager, DownloadRequest, DownloadSnapshot,
    DownloadStatus, SeedingPolicy, WorkerState, free_disk_space_bytes,
};
use gpui_kit::component::Disableable as _;
use gpui_kit::component::button::{Button, ButtonVariant, ButtonVariants as _};
use gpui_kit::component::input::{Input, InputState};
use gpui_kit::component::scroll::ScrollableElement as _;
use gpui_kit::component::{ActiveTheme as _, Sizable as _, h_flex, v_flex};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SidebarFilter {
    All,
    Active,
    Queued,
    Completed,
    Streams,
    Torrents,
    Failed,
}

impl SidebarFilter {
    fn label(&self) -> &'static str {
        match self {
            Self::All => "All",
            Self::Active => "Active",
            Self::Queued => "Queued",
            Self::Completed => "Completed",
            Self::Streams => "Streams",
            Self::Torrents => "Torrents",
            Self::Failed => "Failed",
        }
    }

    fn icon(&self) -> &'static str {
        match self {
            Self::All => ICON_INBOX,
            Self::Active => ICON_DOWNLOAD,
            Self::Queued => ICON_CLOCK,
            Self::Completed => ICON_CIRCLE_CHECK,
            Self::Streams => ICON_FILM,
            Self::Torrents => ICON_GLOBE,
            Self::Failed => ICON_TRIANGLE_ALERT,
        }
    }

    fn matches(&self, s: &DownloadSnapshot) -> bool {
        match self {
            Self::All => true,
            Self::Active => s.status.is_active(),
            Self::Queued => s.status == DownloadStatus::Queued,
            Self::Completed => s.status == DownloadStatus::Completed,
            Self::Streams => matches!(s.kind, DownloadKind::Hls | DownloadKind::Dash | DownloadKind::Ytdl),
            Self::Torrents => s.kind == DownloadKind::Torrent,
            Self::Failed => matches!(s.status, DownloadStatus::Failed(_)),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SortCol {
    Added,
    Name,
    Size,
    Progress,
    Speed,
    Eta,
    Conns,
    Status,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DetailsTab {
    General,
    Files,
    Connections,
    Tools,
}

#[derive(Clone)]
struct DisplayTelemetry {
    status: DownloadStatus,
    downloaded: u64,
    total: Option<u64>,
    speed_bps: u64,
    upload_speed_bps: u64,
    avg_speed_bps: u64,
    disk_io_bps: u64,
    eta_secs: Option<u64>,
    worker_speeds: Vec<(u32, u64)>,
}

impl DisplayTelemetry {
    fn from_snap(s: &DownloadSnapshot) -> Self {
        Self {
            status: s.status.clone(),
            downloaded: s.downloaded_bytes,
            total: s.total_bytes,
            speed_bps: s.instant_speed_bps,
            upload_speed_bps: s
                .torrent
                .as_ref()
                .map(|t| t.upload_speed_bps)
                .unwrap_or(0),
            avg_speed_bps: s.avg_speed_bps,
            disk_io_bps: s.disk_io_bps,
            eta_secs: s.eta_secs,
            worker_speeds: s.workers.iter().map(|w| (w.id, w.speed_bps)).collect(),
        }
    }
}

fn smooth_speed(prev: u64, raw: u64, snap_now: bool) -> u64 {
    if snap_now || prev == 0 || raw == 0 {
        raw
    } else {
        (prev as f64 * 0.60 + raw as f64 * 0.40).round() as u64
    }
}

pub struct MainWindow {
    window_handle: AnyWindowHandle,
    manager: Arc<DownloadManager>,
    rt: tokio::runtime::Handle,
    ipc_bridge: Arc<IpcBridge>,
    updater: Arc<AppUpdater>,
    quitting: Arc<AtomicBool>,
    last_updater_rev: u64,
    tray: Option<TrayController>,
    taskbar: TaskbarProgress,

    snapshots: Vec<DownloadSnapshot>,
    display_stats: HashMap<DownloadId, DisplayTelemetry>,
    cached_total_speed: u64,
    cached_total_upload_speed: u64,
    global_speed_history: VecDeque<u64>,
    free_disk_bytes: Option<u64>,
    last_disk_dir: PathBuf,

    last_counter_tick: Instant,
    last_speed_tick: Instant,
    last_eta_tick: Instant,
    last_disk_tick: Instant,

    filter: SidebarFilter,
    sort_col: SortCol,
    sort_asc: bool,
    search_input: Entity<InputState>,
    show_inspector: bool,
    details_tab: DetailsTab,
    selected_id: Option<DownloadId>,
    last_inspected_id: Option<DownloadId>,
    copied_url_id: Option<(DownloadId, Instant)>,

    // Details Tools tab inputs
    refresh_url_input: Entity<InputState>,
    verify_hash_input: Entity<InputState>,
    file_limit_input: Entity<InputState>,
    inspector_note: Option<String>,
}

impl MainWindow {
    pub fn new(
        manager: Arc<DownloadManager>,
        rt: tokio::runtime::Handle,
        ipc_bridge: Arc<IpcBridge>,
        updater: Arc<AppUpdater>,
        quitting: Arc<AtomicBool>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let settings = manager.settings();
        if settings.auto_check_updates {
            let upd = Arc::clone(&updater);
            let rt_bg = rt.clone();
            let ch = settings.update_channel;
            rt.spawn(async move {
                tokio::time::sleep(Duration::from_secs(3)).await;
                upd.check_now(&rt_bg, ch, true);
            });
        }
        let last_updater_rev = updater.revision();
        let snapshots = manager.list_snapshots();
        let selected_id = snapshots.first().map(|s| s.id);
        let tray = TrayController::new().ok();
        let taskbar = TaskbarProgress::for_window(window);

        let search_input = cx.new(|cx| InputState::new(window, cx).placeholder("Filter..."));
        let refresh_url_input = cx.new(|cx| {
            InputState::new(window, cx).placeholder("Paste refreshed URL to resume with existing data...")
        });
        let verify_hash_input = cx.new(|cx| {
            InputState::new(window, cx).placeholder("Expected MD5 or SHA-256 hex digest")
        });
        let file_limit_input =
            cx.new(|cx| InputState::new(window, cx).placeholder("KB/s (0 = Max)"));

        // 30 Hz live ticker while any download is active; 120 ms quiet poll when idle
        cx.spawn(async move |this, cx| {
            loop {
                let any_active = this
                    .read_with(cx, |win, _| {
                        win.snapshots.iter().any(|s| s.status.is_active())
                    })
                    .unwrap_or(false);

                let delay = if any_active {
                    Duration::from_millis(33)
                } else {
                    Duration::from_millis(120)
                };
                cx.background_executor().timer(delay).await;

                let ok = this.update(cx, |win, cx| {
                    if win.poll_background(cx) {
                        cx.notify();
                    }
                });
                if ok.is_err() {
                    break;
                }
            }
        })
        .detach();

        let display_stats = snapshots
            .iter()
            .map(|s| (s.id, DisplayTelemetry::from_snap(s)))
            .collect();
        let now = Instant::now();
        let free_disk_bytes = free_disk_space_bytes(&settings.default_save_dir);

        Self {
            window_handle: window.window_handle(),
            manager,
            rt,
            ipc_bridge,
            updater,
            quitting,
            last_updater_rev,
            tray,
            taskbar,
            snapshots,
            display_stats,
            cached_total_speed: 0,
            cached_total_upload_speed: 0,
            global_speed_history: VecDeque::from(vec![0u64; 60]),
            free_disk_bytes,
            last_disk_dir: settings.default_save_dir,
            last_counter_tick: now,
            last_speed_tick: now,
            last_eta_tick: now,
            last_disk_tick: now,
            filter: SidebarFilter::All,
            sort_col: SortCol::Added,
            sort_asc: true,
            search_input,
            show_inspector: true,
            details_tab: DetailsTab::General,
            selected_id,
            last_inspected_id: None,
            copied_url_id: None,
            refresh_url_input,
            verify_hash_input,
            file_limit_input,
            inspector_note: None,
        }
    }

    fn raise_main_window(&self, cx: &mut Context<Self>) {
        cx.activate(true);
        let handle = self.window_handle;
        cx.defer(move |cx| {
            let _ = handle.update(cx, |_, window, _| {
                window.activate_window();
                bring_window_to_front_once(window);
            });
        });
    }

    /// Returns true if anything changed visually and `cx.notify()` is needed.
    fn poll_background(&mut self, cx: &mut Context<Self>) -> bool {
        if self.updater.take_quit_requested() {
            self.quitting.store(true, Ordering::SeqCst);
            self.manager.pause_all();
            cx.quit();
            return false;
        }

        let mut dirty = false;
        let rev = self.updater.revision();
        if rev != self.last_updater_rev {
            self.last_updater_rev = rev;
            dirty = true;
        }

        let new_snapshots = self.manager.list_snapshots();
        let prev_active = self.snapshots.iter().any(|s| s.status.is_active());
        let now_active = new_snapshots.iter().any(|s| s.status.is_active());
        let len_or_status_changed = new_snapshots.len() != self.snapshots.len()
            || new_snapshots.iter().any(|s| {
                self.display_stats
                    .get(&s.id)
                    .map(|d| d.status != s.status)
                    .unwrap_or(true)
            });

        self.snapshots = new_snapshots;
        if self.selected_id.is_none() && !self.snapshots.is_empty() {
            self.selected_id = Some(self.snapshots[0].id);
            dirty = true;
        }
        if let Some((_, until)) = self.copied_url_id {
            if Instant::now() >= until {
                self.copied_url_id = None;
                dirty = true;
            }
        }

        if prev_active || now_active || len_or_status_changed {
            dirty = true;
        }

        let now = Instant::now();
        let update_counters =
            len_or_status_changed || now.duration_since(self.last_counter_tick) >= Duration::from_millis(66);
        let update_speeds =
            len_or_status_changed || now.duration_since(self.last_speed_tick) >= Duration::from_millis(100);
        let update_eta =
            len_or_status_changed || now.duration_since(self.last_eta_tick) >= Duration::from_millis(330);

        // Prune removed entries
        self.display_stats
            .retain(|id, _| self.snapshots.iter().any(|s| s.id == *id));

        for s in &self.snapshots {
            let entry = self
                .display_stats
                .entry(s.id)
                .or_insert_with(|| DisplayTelemetry::from_snap(s));
            let status_changed = entry.status != s.status;
            entry.status = s.status.clone();

            if update_counters || status_changed {
                entry.downloaded = s.downloaded_bytes;
                entry.total = s.total_bytes;
            }
            if update_speeds || status_changed {
                entry.speed_bps = smooth_speed(entry.speed_bps, s.instant_speed_bps, status_changed);
                let raw_up = s.torrent.as_ref().map(|t| t.upload_speed_bps).unwrap_or(0);
                entry.upload_speed_bps =
                    smooth_speed(entry.upload_speed_bps, raw_up, status_changed);
                entry.disk_io_bps = smooth_speed(entry.disk_io_bps, s.disk_io_bps, status_changed);
                entry.worker_speeds = s
                    .workers
                    .iter()
                    .map(|w| {
                        let prev = entry
                            .worker_speeds
                            .iter()
                            .find(|(wid, _)| *wid == w.id)
                            .map(|(_, v)| *v)
                            .unwrap_or(0);
                        (w.id, smooth_speed(prev, w.speed_bps, status_changed))
                    })
                    .collect();
            }
            if update_eta || status_changed {
                entry.eta_secs = s.eta_secs;
                let next_avg = smooth_speed(entry.avg_speed_bps, s.avg_speed_bps, status_changed);
                if status_changed
                    || entry.avg_speed_bps == 0
                    || next_avg.abs_diff(entry.avg_speed_bps) > (entry.avg_speed_bps / 100).max(512)
                {
                    entry.avg_speed_bps = next_avg;
                }
            }
        }

        if update_counters {
            self.last_counter_tick = now;
        }
        if update_speeds {
            let raw_total = self.manager.aggregate_stats().0;
            self.cached_total_speed = smooth_speed(self.cached_total_speed, raw_total, len_or_status_changed);
            let raw_upload: u64 = self
                .snapshots
                .iter()
                .filter(|s| s.status.is_active())
                .filter_map(|s| s.torrent.as_ref())
                .map(|t| t.upload_speed_bps)
                .sum();
            self.cached_total_upload_speed = smooth_speed(
                self.cached_total_upload_speed,
                raw_upload,
                len_or_status_changed,
            );
            if self.global_speed_history.len() >= 60 {
                self.global_speed_history.pop_front();
            }
            self.global_speed_history.push_back(self.cached_total_speed);
            self.last_speed_tick = now;
        }
        if update_eta {
            self.last_eta_tick = now;
        }

        // Refresh disk free space every 3 seconds or when save directory changes
        let cur_dir = self.manager.settings().default_save_dir;
        if cur_dir != self.last_disk_dir
            || now.duration_since(self.last_disk_tick) >= Duration::from_secs(3)
        {
            self.last_disk_dir = cur_dir.clone();
            self.free_disk_bytes = free_disk_space_bytes(&cur_dir);
            self.last_disk_tick = now;
            dirty = true;
        }

        for cmd in self.ipc_bridge.drain() {
            dirty = true;
            match cmd {
                IpcCommand::FocusWindow => {
                    self.raise_main_window(cx);
                }
                IpcCommand::DownloadAdded(id) => {
                    self.selected_id = Some(id);
                    self.snapshots = self.manager.list_snapshots();
                    if self.manager.settings().auto_open_progress_dialog {
                        open_progress_dialog(id, Arc::clone(&self.manager), cx);
                    }
                }
                IpcCommand::AddDownload {
                    url,
                    filename,
                    headers,
                    kind,
                    mut ytdl,
                    ytdl_embed_metadata_unset,
                } => {
                    let settings = self.manager.settings();
                    if ytdl_embed_metadata_unset {
                        if let Some(ref mut opts) = ytdl {
                            opts.embed_metadata = settings.ytdl_embed_metadata;
                        }
                    }
                    let mut req = DownloadRequest::new(url, settings.default_save_dir);
                    req.filename = filename;
                    req.headers = headers;
                    req.max_connections = settings.default_max_connections;
                    req.kind = Some(kind);
                    req.ytdl = ytdl;
                    let id = self.manager.add_download(req);
                    self.selected_id = Some(id);
                    self.snapshots = self.manager.list_snapshots();
                    if settings.auto_open_progress_dialog {
                        open_progress_dialog(id, Arc::clone(&self.manager), cx);
                    }
                }
            }
        }

        let tray_actions = self
            .tray
            .as_ref()
            .map(|t| t.poll_actions())
            .unwrap_or_default();
        for act in tray_actions {
            dirty = true;
            match act {
                TrayAction::ShowMain => {
                    self.raise_main_window(cx);
                }
                TrayAction::AddUrl => {
                    let mgr = Arc::clone(&self.manager);
                    let rt = self.rt.clone();
                    cx.defer(move |cx| open_add_window(mgr, rt, cx));
                }
                TrayAction::PauseAll => {
                    self.manager.pause_all();
                }
                TrayAction::ResumeAll => {
                    self.manager.resume_all();
                }
                TrayAction::Quit => {
                    self.quitting.store(true, Ordering::SeqCst);
                    self.manager.pause_all();
                    cx.quit();
                }
            }
        }

        let (_spd, active_dl, active_tot, active_cnt, any_failed) = self.manager.aggregate_stats();
        let any_paused = self
            .snapshots
            .iter()
            .any(|s| s.status == DownloadStatus::Paused);
        if active_cnt > 0 && active_tot > 0 {
            self.taskbar
                .update(TaskbarState::Normal, active_dl, active_tot);
        } else if any_failed {
            self.taskbar.update(TaskbarState::Error, 1, 1);
        } else if any_paused {
            self.taskbar.update(TaskbarState::Paused, 1, 2);
        } else {
            self.taskbar.update(TaskbarState::NoProgress, 0, 0);
        }

        dirty
    }

    fn toggle_sort(&mut self, col: SortCol, cx: &mut Context<Self>) {
        if self.sort_col == col {
            self.sort_asc = !self.sort_asc;
        } else {
            self.sort_col = col;
            self.sort_asc = matches!(col, SortCol::Name | SortCol::Added);
        }
        cx.notify();
    }
}

impl Render for MainWindow {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let theme = cx.theme();
        let dark = theme.is_dark();
        let bg = theme.background;
        let sidebar_bg = theme.sidebar;
        let card_bg = theme.secondary;
        let border_col = theme.border;
        let muted = theme.muted_foreground;
        let fg = theme.foreground;
        let primary = theme.primary;
        let table_head_bg = theme.table_head;

        let (_, _, _, active_cnt, _) = self.manager.aggregate_stats();
        let total_speed = self.cached_total_speed;
        let settings = self.manager.settings();
        let global_cap = settings.global_speed_limit_bps;
        let search_query = self.search_input.read(cx).value().trim().to_ascii_lowercase();
        let has_search = !search_query.is_empty();

        let mut filtered: Vec<DownloadSnapshot> = self
            .snapshots
            .iter()
            .filter(|s| {
                self.filter.matches(s)
                    && (search_query.is_empty()
                        || s.filename.to_ascii_lowercase().contains(&search_query)
                        || s.url.to_ascii_lowercase().contains(&search_query))
            })
            .cloned()
            .collect();

        match self.sort_col {
            SortCol::Added => {
                if !self.sort_asc {
                    filtered.reverse();
                }
            }
            SortCol::Name => filtered.sort_by(|a, b| {
                let ord = a
                    .filename
                    .to_ascii_lowercase()
                    .cmp(&b.filename.to_ascii_lowercase());
                if self.sort_asc { ord } else { ord.reverse() }
            }),
            SortCol::Size => filtered.sort_by(|a, b| {
                let va = a.total_bytes.unwrap_or(a.downloaded_bytes);
                let vb = b.total_bytes.unwrap_or(b.downloaded_bytes);
                let ord = va.cmp(&vb);
                if self.sort_asc { ord } else { ord.reverse() }
            }),
            SortCol::Progress => filtered.sort_by(|a, b| {
                let pa = format_percent(a.downloaded_bytes, a.total_bytes);
                let pb = format_percent(b.downloaded_bytes, b.total_bytes);
                let ord = pa.total_cmp(&pb);
                if self.sort_asc { ord } else { ord.reverse() }
            }),
            SortCol::Speed => filtered.sort_by(|a, b| {
                let ord = a.instant_speed_bps.cmp(&b.instant_speed_bps);
                if self.sort_asc { ord } else { ord.reverse() }
            }),
            SortCol::Eta => filtered.sort_by(|a, b| {
                let va = a.eta_secs.unwrap_or(u64::MAX);
                let vb = b.eta_secs.unwrap_or(u64::MAX);
                let ord = va.cmp(&vb);
                if self.sort_asc { ord } else { ord.reverse() }
            }),
            SortCol::Conns => filtered.sort_by(|a, b| {
                let ord = a.active_connections.cmp(&b.active_connections);
                if self.sort_asc { ord } else { ord.reverse() }
            }),
            SortCol::Status => filtered.sort_by(|a, b| {
                let ord = a.status.label().cmp(b.status.label());
                if self.sort_asc { ord } else { ord.reverse() }
            }),
        }

        let selected_snap = self
            .selected_id
            .and_then(|id| self.snapshots.iter().find(|s| s.id == id))
            .cloned();
        let selected_can_resume = selected_snap
            .as_ref()
            .is_some_and(|s| !s.status.is_active() && s.status != DownloadStatus::Completed);
        let selected_can_pause = selected_snap
            .as_ref()
            .is_some_and(|s| s.status.is_active() || s.status == DownloadStatus::Queued);
        let has_selected = selected_snap.is_some();
        let any_completed = self
            .snapshots
            .iter()
            .any(|s| matches!(s.status, DownloadStatus::Completed | DownloadStatus::Cancelled));

        if self.selected_id != self.last_inspected_id {
            self.last_inspected_id = self.selected_id;
            self.inspector_note = None;
            let expected = selected_snap
                .as_ref()
                .and_then(|s| s.expected_checksum.clone())
                .unwrap_or_default();
            let limit_str = selected_snap
                .as_ref()
                .and_then(|s| s.speed_limit_bps)
                .map(|b| (b / 1024).to_string())
                .unwrap_or_default();
            self.verify_hash_input
                .update(cx, |st, cx| st.set_value(expected, window, cx));
            self.refresh_url_input
                .update(cx, |st, cx| st.set_value("", window, cx));
            self.file_limit_input
                .update(cx, |st, cx| st.set_value(limit_str, window, cx));
        }

        let viewport_w = window.viewport_size().width.as_f32();
        let command_bar = self.render_command_bar(
            viewport_w,
            sidebar_bg,
            border_col,
            muted,
            selected_can_resume,
            selected_can_pause,
            has_selected,
            any_completed,
            has_search,
            cx,
        );
        let sidebar = self.render_sidebar(dark, sidebar_bg, card_bg, border_col, muted, primary, active_cnt, total_speed, cx);
        let table_header = self.render_table_header(table_head_bg, border_col, fg, muted, primary, cx);

        let is_empty_list = filtered.is_empty();
        let has_any = !self.snapshots.is_empty();
        let mut table_rows = Vec::with_capacity(filtered.len());
        for (idx, snap) in filtered.into_iter().enumerate() {
            let disp = self
                .display_stats
                .get(&snap.id)
                .cloned()
                .unwrap_or_else(|| DisplayTelemetry::from_snap(&snap));
            table_rows.push(self.render_table_row(idx, snap, disp, dark, cx));
        }

        let details_pane = if self.show_inspector {
            selected_snap.map(|snap| {
                let disp = self
                    .display_stats
                    .get(&snap.id)
                    .cloned()
                    .unwrap_or_else(|| DisplayTelemetry::from_snap(&snap));
                self.render_details_pane(snap, disp, dark, sidebar_bg, card_bg, border_col, muted, primary, cx)
            })
        } else {
            None
        };

        let status_bar = self.render_status_bar(
            sidebar_bg,
            border_col,
            muted,
            self.snapshots.len(),
            active_cnt,
            self.cached_total_upload_speed,
            global_cap,
            cx,
        );
        let update_banner = self.render_update_banner(primary, border_col, muted, cx);

        v_flex()
            .size_full()
            .bg(bg)
            .text_color(fg)
            .child(command_bar)
            .when_some(update_banner, |root, banner| root.child(banner))
            .child(
                h_flex()
                    .flex_1()
                    .min_h_0()
                    .child(sidebar)
                    .child(
                        v_flex()
                            .flex_1()
                            .min_w_0()
                            .h_full()
                            .child(
                                div()
                                    .id("downloads-table-x-scroll")
                                    .flex_1()
                                    .min_w_0()
                                    .min_h_0()
                                    .overflow_x_scrollbar()
                                    .child(
                                        v_flex()
                                            .w_full()
                                            .min_w(px(1014.0))
                                            .h_full()
                                            .child(table_header)
                                            .child(
                                                div()
                                                    .id("downloads-table-scroll")
                                                    .flex_1()
                                                    .min_h_0()
                                                    .overflow_y_scrollbar()
                                    .child(
                                        v_flex()
                                            .when(is_empty_list, |col| {
                                                col.child(
                                                    v_flex()
                                                        .py_16()
                                                        .px_4()
                                                        .items_center()
                                                        .justify_center()
                                                        .gap_2p5()
                                                        .child(if has_any {
                                                            div()
                                                                .size(px(44.0))
                                                                .rounded(px(12.0))
                                                                .bg(card_bg)
                                                                .border_1()
                                                                .border_color(border_col)
                                                                .flex()
                                                                .items_center()
                                                                .justify_center()
                                                                .child(ui_icon(ICON_SEARCH, 20.0, muted))
                                                                .into_any_element()
                                                        } else {
                                                            dart_brand_mark(44.0).into_any_element()
                                                        })
                                                        .child(
                                                            v_flex()
                                                                .items_center()
                                                                .gap_1()
                                                                .child(
                                                                    div()
                                                                        .text_sm()
                                                                        .font_weight(FontWeight::SEMIBOLD)
                                                                        .text_color(fg)
                                                                        .child(if has_any {
                                                                            "No matching downloads"
                                                                        } else {
                                                                            "No downloads yet"
                                                                        }),
                                                                )
                                                                .child(
                                                                    div()
                                                                        .text_xs()
                                                                        .text_color(muted)
                                                                        .child(if has_any {
                                                                            "Clear the search filter or switch to another category."
                                                                        } else {
                                                                            "Add an HTTP link, HLS/DASH stream, or torrent to get started."
                                                                        }),
                                                                ),
                                                        )
                                                        .child(if has_any {
                                                            Button::new("empty-reset-filter")
                                                                .secondary()
                                                                .small()
                                                                .icon(btn_icon(ICON_CLOSE))
                                                                .label("Reset Filters")
                                                                .on_click(cx.listener(|this, _, window, cx| {
                                                                    this.filter = SidebarFilter::All;
                                                                    this.search_input.update(cx, |st, cx| {
                                                                        st.set_value("", window, cx)
                                                                    });
                                                                    cx.notify();
                                                                }))
                                                                .into_any_element()
                                                        } else {
                                                            Button::new("empty-add-download")
                                                                .primary()
                                                                .small()
                                                                .icon(btn_icon(ICON_PLUS))
                                                                .label("Add Download")
                                                                .on_click(cx.listener(|this, _, _, cx| {
                                                                    let mgr = Arc::clone(&this.manager);
                                                                    let rt = this.rt.clone();
                                                                    cx.defer(move |cx| open_add_window(mgr, rt, cx));
                                                                }))
                                                                .into_any_element()
                                                        }),
                                                )
                                            })
                                            .children(table_rows),
                                                    ),
                                            ),
                                    ),
                            )
                            .when_some(details_pane, |col, el| col.child(el)),
                    ),
            )
            .child(status_bar)
    }
}

impl MainWindow {
    #[allow(clippy::too_many_arguments)]
    fn render_command_bar(
        &self,
        viewport_w: f32,
        sidebar_bg: Hsla,
        border_col: Hsla,
        muted: Hsla,
        selected_can_resume: bool,
        selected_can_pause: bool,
        has_selected: bool,
        any_completed: bool,
        has_search: bool,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let compact_actions = viewport_w > 0.0 && viewport_w < 1100.0;
        let compact_settings = viewport_w > 0.0 && viewport_w < 820.0;
        let search_w = if viewport_w <= 0.0 || viewport_w >= 1180.0 {
            220.0
        } else if viewport_w >= 960.0 {
            180.0
        } else {
            148.0
        };

        h_flex()
            .w_full()
            .min_w_0()
            .h(px(46.0))
            .px_3()
            .bg(sidebar_bg)
            .border_b_1()
            .border_color(border_col)
            .justify_between()
            .items_center()
            .gap_2()
            .child(
                h_flex()
                    .flex_shrink_0()
                    .items_center()
                    .gap_1()
                    .child(
                        Button::new("cmd-add-url")
                            .primary()
                            .small()
                            .icon(btn_icon(ICON_PLUS))
                            .label("Add Download")
                            .on_click(cx.listener(|this, _, _, cx| {
                                let mgr = Arc::clone(&this.manager);
                                let rt = this.rt.clone();
                                cx.defer(move |cx| open_add_window(mgr, rt, cx));
                            })),
                    )
                    .child(div().w(px(1.0)).h(px(18.0)).bg(border_col).mx_1())
                    .child(
                        Button::new("cmd-resume-sel")
                            .ghost()
                            .small()
                            .disabled(!selected_can_resume)
                            .icon(btn_icon(ICON_PLAY))
                            .when(!compact_actions, |b| b.label("Resume"))
                            .tooltip("Resume Selected")
                            .on_click(cx.listener(|this, _, _, _| {
                                if let Some(id) = this.selected_id {
                                    this.manager.start_or_resume(id);
                                }
                            })),
                    )
                    .child(
                        Button::new("cmd-pause-sel")
                            .ghost()
                            .small()
                            .disabled(!selected_can_pause)
                            .icon(btn_icon(ICON_PAUSE))
                            .when(!compact_actions, |b| b.label("Pause"))
                            .tooltip("Pause Selected")
                            .on_click(cx.listener(|this, _, _, _| {
                                if let Some(id) = this.selected_id {
                                    this.manager.pause(id);
                                }
                            })),
                    )
                    .child(
                        Button::new("cmd-remove-sel")
                            .ghost()
                            .small()
                            .disabled(!has_selected)
                            .icon(btn_icon(ICON_DELETE))
                            .when(!compact_actions, |b| b.label("Remove"))
                            .tooltip("Remove Selected")
                            .on_click(cx.listener(|this, _, _, cx| {
                                if let Some(id) = this.selected_id {
                                    this.manager.remove(id, false);
                                    this.snapshots = this.manager.list_snapshots();
                                    this.selected_id = this.snapshots.first().map(|s| s.id);
                                    cx.notify();
                                }
                            })),
                    )
                    .child(div().w(px(1.0)).h(px(18.0)).bg(border_col).mx_1())
                    .child(
                        Button::new("cmd-resume-all")
                            .ghost()
                            .small()
                            .icon(btn_icon(ICON_PLAY))
                            .when(!compact_actions, |b| b.label("Resume All"))
                            .tooltip("Resume All")
                            .on_click(cx.listener(|this, _, _, _| {
                                this.manager.resume_all();
                            })),
                    )
                    .child(
                        Button::new("cmd-pause-all")
                            .ghost()
                            .small()
                            .icon(btn_icon(ICON_PAUSE))
                            .when(!compact_actions, |b| b.label("Pause All"))
                            .tooltip("Pause All")
                            .on_click(cx.listener(|this, _, _, _| {
                                this.manager.pause_all();
                            })),
                    )
                    .child(
                        Button::new("cmd-clear-done")
                            .ghost()
                            .small()
                            .disabled(!any_completed)
                            .icon(btn_icon(ICON_CHECK_CHECK))
                            .when(!compact_actions, |b| b.label("Clear Done"))
                            .tooltip("Clear Completed")
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.manager.clear_completed();
                                this.snapshots = this.manager.list_snapshots();
                                if this
                                    .selected_id
                                    .is_some_and(|id| !this.snapshots.iter().any(|s| s.id == id))
                                {
                                    this.selected_id = this.snapshots.first().map(|s| s.id);
                                }
                                cx.notify();
                            })),
                    ),
            )
            .child(
                h_flex()
                    .flex_shrink_0()
                    .items_center()
                    .gap_1p5()
                    .child(
                        h_flex()
                            .w(px(search_w))
                            .min_w(px(120.0))
                            .items_center()
                            .gap_1p5()
                            .child(ui_icon(ICON_SEARCH, 13.0, muted))
                            .child(div().flex_1().min_w_0().child(Input::new(&self.search_input).xsmall()))
                            .when(has_search, |row| {
                                row.child(
                                    Button::new("cmd-clear-search")
                                        .ghost()
                                        .xsmall()
                                        .icon(btn_icon(ICON_CLOSE))
                                        .tooltip("Clear Search")
                                        .on_click(cx.listener(|this, _, window, cx| {
                                            this.search_input
                                                .update(cx, |st, cx| st.set_value("", window, cx));
                                            cx.notify();
                                        })),
                                )
                            }),
                    )
                    .child(
                        Button::new("cmd-toggle-details")
                            .ghost()
                            .small()
                            .icon(btn_icon(if self.show_inspector {
                                ICON_PANEL_BOTTOM_OPEN
                            } else {
                                ICON_PANEL_BOTTOM
                            }))
                            .tooltip(if self.show_inspector {
                                "Hide Details Pane"
                            } else {
                                "Show Details Pane"
                            })
                            .on_click(cx.listener(|this, _, _, cx| {
                                this.show_inspector = !this.show_inspector;
                                cx.notify();
                            })),
                    )
                    .child(
                        Button::new("cmd-settings")
                            .secondary()
                            .small()
                            .icon(btn_icon(ICON_SETTINGS))
                            .when(!compact_settings, |b| b.label("Settings"))
                            .tooltip("Settings")
                            .on_click(cx.listener(|this, _, _, cx| {
                                let mgr = Arc::clone(&this.manager);
                                let rt = this.rt.clone();
                                let upd = Arc::clone(&this.updater);
                                cx.defer(move |cx| {
                                    open_settings_window(mgr, rt, upd, SettingsSection::General, cx);
                                });
                            })),
                    ),
            )
            .into_any_element()
    }

    #[allow(clippy::too_many_arguments)]
    fn render_sidebar(
        &self,
        dark: bool,
        sidebar_bg: Hsla,
        card_bg: Hsla,
        border_col: Hsla,
        muted: Hsla,
        primary: Hsla,
        active_cnt: usize,
        total_speed: u64,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let theme = cx.theme();
        let filters = [
            SidebarFilter::All,
            SidebarFilter::Active,
            SidebarFilter::Queued,
            SidebarFilter::Completed,
            SidebarFilter::Streams,
            SidebarFilter::Torrents,
            SidebarFilter::Failed,
        ];

        let mut rows = Vec::with_capacity(filters.len());
        for f in filters {
            let count = self.snapshots.iter().filter(|s| f.matches(s)).count();
            let active = self.filter == f;
            rows.push(
                div()
                    .id(SharedString::from(format!("nav-{:?}", f)))
                    .h(px(32.0))
                    .px_2()
                    .rounded_md()
                    .cursor_pointer()
                    .when(active, |d| d.bg(theme.list_active))
                    .when(!active, |d| d.hover(|h| h.bg(theme.sidebar_accent)))
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.filter = f;
                        cx.notify();
                    }))
                    .child(
                        h_flex()
                            .h_full()
                            .justify_between()
                            .items_center()
                            .text_xs()
                            .child(
                                h_flex()
                                    .items_center()
                                    .gap_2()
                                    .child(
                                        div()
                                            .w(px(3.0))
                                            .h(px(14.0))
                                            .rounded_full()
                                            .bg(if active {
                                                primary
                                            } else {
                                                hsla(0.0, 0.0, 0.0, 0.0)
                                            }),
                                    )
                                    .child(ui_icon(
                                        f.icon(),
                                        14.0,
                                        if active { primary } else { muted },
                                    ))
                                    .child(
                                        div()
                                            .font_weight(if active {
                                                FontWeight::SEMIBOLD
                                            } else {
                                                FontWeight::NORMAL
                                            })
                                            .child(f.label()),
                                    ),
                            )
                            .child(
                                div()
                                    .px_1p5()
                                    .py_0p5()
                                    .rounded_full()
                                    .bg(if active {
                                        primary.opacity(0.16)
                                    } else if count > 0 {
                                        border_col.opacity(0.45)
                                    } else {
                                        hsla(0.0, 0.0, 0.0, 0.0)
                                    })
                                    .font_family("Consolas")
                                    .text_color(if active {
                                        primary
                                    } else if count > 0 {
                                        muted
                                    } else {
                                        muted.opacity(0.55)
                                    })
                                    .child(count.to_string()),
                            ),
                    ),
            );
        }

        let global_history: Vec<u64> = self.global_speed_history.iter().copied().collect();

        v_flex()
            .w(px(188.0))
            .h_full()
            .bg(sidebar_bg)
            .border_r_1()
            .border_color(border_col)
            .p_2()
            .gap_0p5()
            .child(
                div()
                    .px_2()
                    .py_1()
                    .text_size(px(10.0))
                    .font_weight(FontWeight::SEMIBOLD)
                    .text_color(muted.opacity(0.8))
                    .child("DOWNLOADS"),
            )
            .children(rows)
            .child(div().flex_1())
            .child(
                v_flex()
                    .bg(card_bg)
                    .border_1()
                    .border_color(border_col)
                    .rounded(px(8.0))
                    .p_2()
                    .gap_1p5()
                    .child(
                        v_flex()
                            .gap_0p5()
                            .child(
                                h_flex()
                                    .justify_between()
                                    .items_center()
                                    .child(
                                        div()
                                            .text_xs()
                                            .font_family("Consolas")
                                            .font_weight(FontWeight::SEMIBOLD)
                                            .when(total_speed == 0, |d| d.text_color(muted))
                                            .child(format_speed(total_speed)),
                                    )
                                    .child(
                                        h_flex()
                                            .items_center()
                                            .gap_1()
                                            .child(
                                                div()
                                                    .size(px(6.0))
                                                    .rounded_full()
                                                    .bg(if active_cnt > 0 {
                                                        primary
                                                    } else {
                                                        muted.opacity(0.45)
                                                    }),
                                            )
                                            .child(
                                                div()
                                                    .text_xs()
                                                    .text_color(muted)
                                                    .child(format!("{active_cnt} active")),
                                            ),
                                    ),
                            )
                            .child(
                                div()
                                    .text_xs()
                                    .font_family("Consolas")
                                    .text_color(muted)
                                    .child(format_bitrate(total_speed)),
                            ),
                    )
                    .child(speed_sparkline(&global_history, px(34.0), dark)),
            )
            .into_any_element()
    }

    #[allow(clippy::too_many_arguments)]
    fn render_table_header(
        &self,
        head_bg: Hsla,
        border_col: Hsla,
        fg: Hsla,
        muted: Hsla,
        primary: Hsla,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let hover_bg = cx.theme().list_hover;
        let sort_icon = if self.sort_asc {
            ICON_CHEVRON_UP
        } else {
            ICON_CHEVRON_DOWN
        };
        let cur_col = self.sort_col;

        let col_hdr = |id: &'static str,
                       col: SortCol,
                       label: &'static str,
                       right: bool| {
            let active = cur_col == col;
            h_flex()
                .id(id)
                .h(px(24.0))
                .px_1p5()
                .rounded_sm()
                .items_center()
                .when(right, |d| d.justify_end())
                .gap_1()
                .cursor_pointer()
                .hover(move |h| h.bg(hover_bg))
                .on_click(cx.listener(move |this, _, _, cx| {
                    this.toggle_sort(col, cx);
                }))
                .child(
                    div()
                        .text_xs()
                        .font_weight(if active {
                            FontWeight::SEMIBOLD
                        } else {
                            FontWeight::MEDIUM
                        })
                        .text_color(if active { fg } else { muted })
                        .child(label),
                )
                .when(active, |d| d.child(ui_icon(sort_icon, 11.0, primary)))
        };

        h_flex()
            .h(px(32.0))
            .px_3()
            .bg(head_bg)
            .border_b_1()
            .border_color(border_col)
            .items_center()
            .gap_2()
            .child(
                div()
                    .flex_1()
                    .min_w(px(200.0))
                    .flex()
                    .items_center()
                    .child(col_hdr("hdr-name", SortCol::Name, "Name", false)),
            )
            .child(
                div()
                    .w(px(132.0))
                    .flex_shrink_0()
                    .flex()
                    .items_center()
                    .justify_end()
                    .child(col_hdr("hdr-size", SortCol::Size, "Size", true)),
            )
            .child(
                div()
                    .w(px(184.0))
                    .pl_3()
                    .flex_shrink_0()
                    .flex()
                    .items_center()
                    .child(col_hdr("hdr-prog", SortCol::Progress, "Progress", false)),
            )
            .child(
                div()
                    .w(px(108.0))
                    .flex_shrink_0()
                    .flex()
                    .items_center()
                    .justify_end()
                    .child(col_hdr("hdr-speed", SortCol::Speed, "Speed", true)),
            )
            .child(
                div()
                    .w(px(72.0))
                    .flex_shrink_0()
                    .flex()
                    .items_center()
                    .justify_end()
                    .child(col_hdr("hdr-eta", SortCol::Eta, "ETA", true)),
            )
            .child(
                div()
                    .w(px(60.0))
                    .flex_shrink_0()
                    .flex()
                    .items_center()
                    .justify_end()
                    .child(col_hdr("hdr-conns", SortCol::Conns, "Conns", true)),
            )
            .child(
                div()
                    .w(px(96.0))
                    .flex_shrink_0()
                    .flex()
                    .items_center()
                    .child(col_hdr("hdr-status", SortCol::Status, "Status", false)),
            )
            .child(div().w(px(82.0)).flex_shrink_0())
            .into_any_element()
    }

    fn render_table_row(
        &self,
        row_idx: usize,
        snap: DownloadSnapshot,
        disp: DisplayTelemetry,
        dark: bool,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let theme = cx.theme();
        let id = snap.id;
        let is_selected = self.selected_id == Some(id);
        let is_active = snap.status.is_active();
        let is_completed = snap.status == DownloadStatus::Completed;
        let is_seeding = snap.status == DownloadStatus::Seeding;
        let is_done_or_seeding = is_completed || is_seeding;
        let is_failed = matches!(snap.status, DownloadStatus::Failed(_));

        let row_bg = if is_selected {
            theme.colors.list_active
        } else if row_idx % 2 == 1 {
            theme.colors.list_even
        } else {
            theme.colors.list
        };

        let status_color = match &snap.status {
            DownloadStatus::Completed => hex(0x2EA067),
            DownloadStatus::Seeding => hex(0x1EA896),
            DownloadStatus::Failed(_) => hex(0xDC4C46),
            DownloadStatus::Paused => hex(0xD9822B),
            _ => theme.primary,
        };
        let torrent_accent = hex(0x1EA896);

        let (ft_icon, ft_col) = file_type_icon(&snap.filename, snap.kind);
        let pct = if is_done_or_seeding {
            100.0
        } else {
            format_percent(disp.downloaded, disp.total)
        };

        let size_str = match disp.total {
            Some(tot) if is_done_or_seeding => format_bytes(tot),
            Some(tot) => format!("{} / {}", format_bytes(disp.downloaded), format_bytes(tot)),
            None => format_bytes(disp.downloaded),
        };
        let speed_cell: AnyElement = if is_active {
            if let Some(ref t) = snap.torrent {
                if is_seeding {
                    v_flex()
                        .w(px(108.0))
                        .flex_shrink_0()
                        .items_end()
                        .justify_center()
                        .child(
                            div()
                                .text_xs()
                                .font_family("Consolas")
                                .font_weight(FontWeight::MEDIUM)
                                .text_color(torrent_accent)
                                .child(format!("↑ {}", format_speed(disp.upload_speed_bps))),
                        )
                        .child(
                            div()
                                .text_xs()
                                .font_family("Consolas")
                                .text_color(theme.muted_foreground)
                                .child(format!("R {}", format_ratio(t.share_ratio))),
                        )
                        .into_any_element()
                } else {
                    v_flex()
                        .w(px(108.0))
                        .flex_shrink_0()
                        .items_end()
                        .justify_center()
                        .child(
                            div()
                                .text_xs()
                                .font_family("Consolas")
                                .font_weight(FontWeight::MEDIUM)
                                .child(format!("↓ {}", format_speed(disp.speed_bps))),
                        )
                        .child(
                            div()
                                .text_xs()
                                .font_family("Consolas")
                                .text_color(theme.muted_foreground)
                                .child(format!("↑ {}", format_speed(disp.upload_speed_bps))),
                        )
                        .into_any_element()
                }
            } else {
                v_flex()
                    .w(px(108.0))
                    .flex_shrink_0()
                    .items_end()
                    .justify_center()
                    .child(
                        div()
                            .text_xs()
                            .font_family("Consolas")
                            .font_weight(FontWeight::MEDIUM)
                            .child(format_speed(disp.speed_bps)),
                    )
                    .child(
                        div()
                            .text_xs()
                            .font_family("Consolas")
                            .text_color(theme.muted_foreground)
                            .child(format_bitrate(disp.speed_bps)),
                    )
                    .into_any_element()
            }
        } else {
            div()
                .w(px(108.0))
                .flex_shrink_0()
                .text_xs()
                .font_family("Consolas")
                .text_color(theme.muted_foreground.opacity(0.6))
                .text_right()
                .child("—")
                .into_any_element()
        };
        let eta_str = if is_seeding {
            "Seed".to_string()
        } else if is_active {
            format_eta(disp.eta_secs)
        } else {
            "—".to_string()
        };
        let conns_str = if let Some(ref t) = snap.torrent {
            if is_active && (t.peers_connected > 0 || t.seeders > 0) {
                format!("{}/{}", t.peers_connected, t.seeders)
            } else {
                "—".to_string()
            }
        } else if is_active && snap.active_connections > 0 {
            snap.active_connections.to_string()
        } else {
            "—".to_string()
        };
        let kind_tag = match snap.kind {
            DownloadKind::Torrent => Some(("TORRENT", Some(torrent_accent))),
            DownloadKind::Ytdl => Some(("YTDL", Some(hex(0xE14B68)))),
            DownloadKind::Hls => Some(("HLS", None)),
            DownloadKind::Dash => Some(("DASH", None)),
            DownloadKind::Http => None,
        };
        let save_path = snap.save_path.clone();

        div()
            .id(SharedString::from(format!("trow-{id}")))
            .h(px(44.0))
            .px_3()
            .bg(row_bg)
            .border_b_1()
            .border_color(theme.table_row_border)
            .when(!is_selected, |d| d.hover(|h| h.bg(theme.list_hover)))
            .cursor_pointer()
            .on_click(cx.listener(move |this, ev: &ClickEvent, _, cx| {
                this.selected_id = Some(id);
                if ev.click_count() >= 2 {
                    open_progress_dialog(id, Arc::clone(&this.manager), cx);
                }
                cx.notify();
            }))
            .child(
                h_flex()
                    .h_full()
                    .items_center()
                    .gap_2()
                    // Name column
                    .child(
                        h_flex()
                            .flex_1()
                            .min_w(px(200.0))
                            .items_center()
                            .gap_2()
                            .child(
                                div()
                                    .w(px(3.0))
                                    .h(px(20.0))
                                    .rounded_full()
                                    .flex_shrink_0()
                                    .bg(if is_selected {
                                        theme.primary
                                    } else {
                                        hsla(0.0, 0.0, 0.0, 0.0)
                                    }),
                            )
                            .child(
                                div()
                                    .size(px(26.0))
                                    .rounded_md()
                                    .bg(ft_col.opacity(0.12))
                                    .border_1()
                                    .border_color(ft_col.opacity(0.24))
                                    .flex()
                                    .items_center()
                                    .justify_center()
                                    .flex_shrink_0()
                                    .child(ui_icon(ft_icon, 14.0, ft_col)),
                            )
                            .child(
                                h_flex()
                                    .flex_1()
                                    .min_w_0()
                                    .items_center()
                                    .gap_2()
                                    .child(
                                        div()
                                            .min_w_0()
                                            .text_xs()
                                            .font_weight(if is_selected {
                                                FontWeight::SEMIBOLD
                                            } else {
                                                FontWeight::MEDIUM
                                            })
                                            .truncate()
                                            .child(snap.filename.clone()),
                                    )
                                    .when_some(kind_tag, |r, (tag, accent_opt)| {
                                        r.child(
                                            div()
                                                .px_1p5()
                                                .py_0p5()
                                                .rounded_sm()
                                                .flex_shrink_0()
                                                .bg(match accent_opt {
                                                    Some(acc) => acc.opacity(0.14),
                                                    None => theme.muted,
                                                })
                                                .when_some(accent_opt, |b, acc| {
                                                    b.border_1()
                                                        .border_color(acc.opacity(0.30))
                                                        .font_weight(FontWeight::SEMIBOLD)
                                                })
                                                .text_color(match accent_opt {
                                                    Some(acc) => acc,
                                                    None => theme.muted_foreground,
                                                })
                                                .text_size(px(10.0))
                                                .child(tag),
                                        )
                                    }),
                            ),
                    )
                    // Size column
                    .child(
                        div()
                            .w(px(132.0))
                            .flex_shrink_0()
                            .text_xs()
                            .font_family("Consolas")
                            .text_color(theme.muted_foreground)
                            .text_right()
                            .truncate()
                            .child(size_str),
                    )
                    // Progress column
                    .child(if is_completed {
                        let done_label = snap
                            .completed_at_local_label()
                            .unwrap_or_else(|| "Completed".to_string());
                        h_flex()
                            .w(px(184.0))
                            .pl_3()
                            .flex_shrink_0()
                            .items_center()
                            .gap_1p5()
                            .child(ui_icon(ICON_CHECK, 12.0, status_color.opacity(0.85)))
                            .child(
                                div()
                                    .text_xs()
                                    .text_color(theme.muted_foreground)
                                    .truncate()
                                    .child(done_label),
                            )
                            .into_any_element()
                    } else {
                        h_flex()
                            .w(px(184.0))
                            .pl_3()
                            .flex_shrink_0()
                            .items_center()
                            .gap_2()
                            .child(
                                div().flex_1().child(if is_active {
                                    segment_map_bar(&snap, px(6.0), dark).into_any_element()
                                } else {
                                    let track = if dark { hex(0x262930) } else { hex(0xE5E7EB) };
                                    div()
                                        .w_full()
                                        .h(px(6.0))
                                        .rounded_full()
                                        .bg(track)
                                        .overflow_hidden()
                                        .child(
                                            div()
                                                .h_full()
                                                .w(relative(pct / 100.0))
                                                .rounded_full()
                                                .bg(status_color),
                                        )
                                        .into_any_element()
                                }),
                            )
                            .child(
                                div()
                                    .w(px(46.0))
                                    .flex_shrink_0()
                                    .text_xs()
                                    .font_family("Consolas")
                                    .text_color(if is_active || is_selected {
                                        theme.foreground
                                    } else {
                                        theme.muted_foreground
                                    })
                                    .text_right()
                                    .child(format!("{pct:.1}%")),
                            )
                            .into_any_element()
                    })
                    // Speed column
                    .child(speed_cell)
                    // ETA column
                    .child(
                        div()
                            .w(px(72.0))
                            .flex_shrink_0()
                            .text_xs()
                            .font_family("Consolas")
                            .text_color(if is_active {
                                theme.muted_foreground
                            } else {
                                theme.muted_foreground.opacity(0.6)
                            })
                            .text_right()
                            .truncate()
                            .child(eta_str),
                    )
                    // Connections column
                    .child(
                        div()
                            .w(px(60.0))
                            .flex_shrink_0()
                            .text_xs()
                            .font_family("Consolas")
                            .text_color(if is_active {
                                theme.muted_foreground
                            } else {
                                theme.muted_foreground.opacity(0.6)
                            })
                            .text_right()
                            .truncate()
                            .child(conns_str),
                    )
                    // Status column
                    .child(
                        div()
                            .w(px(96.0))
                            .flex_shrink_0()
                            .flex()
                            .items_center()
                            .child(
                                h_flex()
                                    .px_2()
                                    .py_0p5()
                                    .rounded_full()
                                    .bg(status_color.opacity(if is_completed { 0.08 } else { 0.14 }))
                                    .border_1()
                                    .border_color(status_color.opacity(if is_completed { 0.18 } else { 0.30 }))
                                    .items_center()
                                    .gap_1p5()
                                    .child(
                                        div()
                                            .size(px(6.0))
                                            .rounded_full()
                                            .bg(status_color.opacity(if is_completed { 0.75 } else { 1.0 }))
                                            .flex_shrink_0(),
                                    )
                                    .child(
                                        div()
                                            .text_xs()
                                            .font_weight(FontWeight::MEDIUM)
                                            .text_color(status_color.opacity(if is_completed { 0.85 } else { 1.0 }))
                                            .truncate()
                                            .child(match &snap.status {
                                                DownloadStatus::Completed => "Done",
                                                _ => snap.status.label(),
                                            }
                                            .to_string()),
                                    ),
                            ),
                    )
                    // Row actions column (3 compact ghost icon buttons)
                    .child(
                        h_flex()
                            .w(px(82.0))
                            .flex_shrink_0()
                            .justify_end()
                            .items_center()
                            .gap_0p5()
                            .when(is_seeding, |row| {
                                row.child(
                                    Button::new(SharedString::from(format!("rs-{id}")))
                                        .ghost()
                                        .xsmall()
                                        .icon(btn_icon(ICON_PAUSE))
                                        .tooltip("Stop Seeding")
                                        .on_click(cx.listener(move |this, _, _, _| {
                                            this.manager.stop_seeding(id);
                                        })),
                                )
                            })
                            .when(!is_completed && !is_seeding, |row| {
                                row.child(if is_active {
                                    Button::new(SharedString::from(format!("rp-{id}")))
                                        .ghost()
                                        .xsmall()
                                        .icon(btn_icon(ICON_PAUSE))
                                        .tooltip("Pause")
                                        .on_click(cx.listener(move |this, _, _, _| {
                                            this.manager.pause(id);
                                        }))
                                } else {
                                    Button::new(SharedString::from(format!("rr-{id}")))
                                        .ghost()
                                        .xsmall()
                                        .icon(btn_icon(if is_failed {
                                            ICON_ROTATE_CW
                                        } else {
                                            ICON_PLAY
                                        }))
                                        .tooltip(if is_failed { "Retry" } else { "Resume" })
                                        .on_click(cx.listener(move |this, _, _, _| {
                                            this.manager.start_or_resume(id);
                                        }))
                                })
                            })
                            .when(is_completed, |row| {
                                row.child(
                                    Button::new(SharedString::from(format!("ro-{id}")))
                                        .ghost()
                                        .xsmall()
                                        .icon(btn_icon(ICON_FILE))
                                        .tooltip("Open File")
                                        .on_click(move |_, _, _| {
                                            let _ = open::that_detached(&save_path);
                                        }),
                                )
                            })
                            .child(
                                Button::new(SharedString::from(format!("rg-{id}")))
                                    .ghost()
                                    .xsmall()
                                    .icon(btn_icon(ICON_EXTERNAL_LINK))
                                    .tooltip("Open Progress Window")
                                    .on_click(cx.listener(move |this, _, _, cx| {
                                        open_progress_dialog(id, Arc::clone(&this.manager), cx);
                                    })),
                            )
                            .child(
                                Button::new(SharedString::from(format!("rd-{id}")))
                                    .ghost()
                                    .xsmall()
                                    .icon(btn_icon(ICON_DELETE))
                                    .tooltip("Remove from List")
                                    .on_click(cx.listener(move |this, _, _, cx| {
                                        this.manager.remove(id, false);
                                        this.snapshots = this.manager.list_snapshots();
                                        if this.selected_id == Some(id) {
                                            this.selected_id = this.snapshots.first().map(|s| s.id);
                                        }
                                        cx.notify();
                                    })),
                            ),
                    ),
            )
            .into_any_element()
    }

    #[allow(clippy::too_many_arguments)]
    fn render_details_pane(
        &self,
        snap: DownloadSnapshot,
        disp: DisplayTelemetry,
        dark: bool,
        sidebar_bg: Hsla,
        card_bg: Hsla,
        border_col: Hsla,
        muted: Hsla,
        primary: Hsla,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let id = snap.id;
        let is_torrent = snap.kind == DownloadKind::Torrent;
        let is_active = snap.status.is_active();
        let is_completed = snap.status == DownloadStatus::Completed;
        let is_seeding = snap.status == DownloadStatus::Seeding;
        let is_done_or_seeding = is_completed || is_seeding;
        let save_path = snap.save_path.clone();
        let save_path_for_del = snap.save_path.clone();
        let filename_for_del = snap.filename.clone();
        let save_dir = snap.save_dir.clone();
        let url_for_copy = snap.url.clone();
        let copied_now = self.copied_url_id.is_some_and(|(cid, _)| cid == id);
        let confirm_delete_pref = self.manager.settings().confirm_delete_file;
        let worker_count = snap.workers.len();
        let torrent_files_count = snap.torrent.as_ref().map(|t| t.files.len()).unwrap_or(0);
        let torrent_peers_count = snap.torrent.as_ref().map(|t| t.peers_connected).unwrap_or(0);
        let effective_tab = if !is_torrent && self.details_tab == DetailsTab::Files {
            DetailsTab::General
        } else {
            self.details_tab
        };

        let tab_btn = |tab: DetailsTab, label: &'static str, count_badge: Option<usize>| {
            let active = effective_tab == tab;
            let fg = cx.theme().foreground;
            v_flex()
                .id(SharedString::from(format!("dtab-{:?}", tab)))
                .h_full()
                .justify_between()
                .cursor_pointer()
                .on_click(cx.listener(move |this, _, _, cx| {
                    this.details_tab = tab;
                    cx.notify();
                }))
                .child(div().h(px(2.0)))
                .child(
                    h_flex()
                        .items_center()
                        .gap_1p5()
                        .child(
                            div()
                                .text_xs()
                                .font_weight(if active {
                                    FontWeight::SEMIBOLD
                                } else {
                                    FontWeight::MEDIUM
                                })
                                .text_color(if active { fg } else { muted })
                                .child(label),
                        )
                        .when_some(count_badge, |row, cnt| {
                            row.child(
                                div()
                                    .px_1p5()
                                    .rounded_full()
                                    .bg(if active {
                                        primary.opacity(0.16)
                                    } else {
                                        border_col.opacity(0.55)
                                    })
                                    .font_family("Consolas")
                                    .text_size(px(10.0))
                                    .text_color(if active { primary } else { muted })
                                    .child(cnt.to_string()),
                            )
                        }),
                )
                .child(
                    div()
                        .h(px(2.0))
                        .w_full()
                        .rounded_full()
                        .bg(if active {
                            primary
                        } else {
                            hsla(0.0, 0.0, 0.0, 0.0)
                        }),
                )
        };

        let body: AnyElement = match effective_tab {
            DetailsTab::General => {
                let pct = format_percent(disp.downloaded, disp.total);
                let total_str = disp
                    .total
                    .map(format_bytes)
                    .unwrap_or_else(|| "Unknown".to_string());
                let status_text = match &snap.status {
                    DownloadStatus::Failed(err) => format!("Failed: {err}"),
                    other => {
                        if let Some(ref y) = snap.ytdl {
                            let mut parts = vec![other.label().to_string()];
                            if let Some(ref st) = y.stage {
                                if !st.eq_ignore_ascii_case(other.label()) {
                                    parts.push(st.clone());
                                }
                            }
                            if let (Some(idx), Some(tot)) = (y.playlist_index, y.playlist_total) {
                                parts.push(format!("Item {idx}/{tot}"));
                            }
                            parts.join(" • ")
                        } else {
                            other.label().to_string()
                        }
                    }
                };

                if let Some(ref t) = snap.torrent {
                    let hash_str = if t.info_hash.is_empty() {
                        "Pending metadata".to_string()
                    } else if t.is_private {
                        format!("{} (Private)", t.info_hash)
                    } else {
                        t.info_hash.clone()
                    };
                    let pieces_str = if t.total_pieces > 0 {
                        format!(
                            "{} / {} ({})",
                            t.completed_pieces,
                            t.total_pieces,
                            format_bytes(t.piece_length as u64)
                        )
                    } else {
                        "Pending metadata".to_string()
                    };

                    v_flex()
                        .flex_1()
                        .min_h_0()
                        .px_4()
                        .py_2p5()
                        .gap_2()
                        .child(
                            h_flex()
                                .gap_6()
                                .items_start()
                                .child(
                                    v_flex()
                                        .flex_1()
                                        .min_w_0()
                                        .gap_1()
                                        .child(kv_row("Source", snap.url.clone(), muted))
                                        .child(kv_row(
                                            "Save Path",
                                            snap.save_path.display().to_string(),
                                            muted,
                                        ))
                                        .child(kv_row("Status", status_text, muted))
                                        .child(kv_row("Info Hash", hash_str, muted)),
                                )
                                .child(
                                    v_flex()
                                        .w(px(330.0))
                                        .gap_1()
                                        .child(kv_row(
                                            "Transferred",
                                            format!(
                                                "{} / {} ({:.1}%)",
                                                format_bytes(disp.downloaded),
                                                total_str,
                                                if is_done_or_seeding { 100.0 } else { pct }
                                            ),
                                            muted,
                                        ))
                                        .child(kv_row(
                                            "Upload",
                                            format!(
                                                "↑ {} • {} • Ratio {}",
                                                format_speed(disp.upload_speed_bps),
                                                format_bytes(t.uploaded_bytes),
                                                format_ratio(t.share_ratio)
                                            ),
                                            muted,
                                        ))
                                        .child(kv_row(
                                            "Peers",
                                            format!(
                                                "{} connected ({} total) • {} seeders",
                                                t.peers_connected, t.peers_total, t.seeders
                                            ),
                                            muted,
                                        ))
                                        .child(kv_row("Pieces", pieces_str, muted)),
                                ),
                        )
                        .into_any_element()
                } else {
                    let cs_label = match &snap.checksum_result {
                        Some(ChecksumStatus::Verifying) => "Verifying...".to_string(),
                        Some(ChecksumStatus::Verified { algorithm, .. }) => {
                            format!("{algorithm} Verified")
                        }
                        Some(ChecksumStatus::Mismatch { algorithm, .. }) => {
                            format!("{algorithm} Mismatch")
                        }
                        Some(ChecksumStatus::Error(e)) => format!("Error: {e}"),
                        None => snap
                            .expected_checksum
                            .as_deref()
                            .map(|_| "Pending".to_string())
                            .unwrap_or_else(|| "—".to_string()),
                    };
                    let server_summary = snap
                        .server_info
                        .as_ref()
                        .and_then(|s| s.summary())
                        .unwrap_or_else(|| "—".to_string());

                    v_flex()
                        .flex_1()
                        .min_h_0()
                        .px_4()
                        .py_2p5()
                        .gap_2()
                        .child(
                            h_flex()
                                .gap_6()
                                .items_start()
                                .child(
                                    v_flex()
                                        .flex_1()
                                        .min_w_0()
                                        .gap_1()
                                        .child(kv_row("URL", snap.url.clone(), muted))
                                        .child(kv_row(
                                            "Save Path",
                                            snap.save_path.display().to_string(),
                                            muted,
                                        ))
                                        .child(kv_row("Status", status_text, muted))
                                        .child(kv_row("Server", server_summary, muted)),
                                )
                                .child(
                                    v_flex()
                                        .w(px(295.0))
                                        .gap_1()
                                        .child(kv_row(
                                            "Transferred",
                                            format!(
                                                "{} / {} ({:.1}%)",
                                                format_bytes(disp.downloaded),
                                                total_str,
                                                if is_completed { 100.0 } else { pct }
                                            ),
                                            muted,
                                        ))
                                        .child(kv_row(
                                            "Average",
                                            format_speed_dual(effective_avg_speed_bps(&snap, disp.avg_speed_bps)),
                                            muted,
                                        ))
                                        .child(if is_completed {
                                            kv_row(
                                                "Completed",
                                                snap.completed_at_local_label()
                                                    .unwrap_or_else(|| "—".to_string()),
                                                muted,
                                            )
                                        } else {
                                            kv_row(
                                                "Disk I/O",
                                                format_speed(disp.disk_io_bps),
                                                muted,
                                            )
                                        })
                                        .child(if is_completed {
                                            kv_row(
                                                "Mode",
                                                if snap.resumable {
                                                    format!("{} max conns • Resumable", snap.max_connections)
                                                } else {
                                                    "Single stream".to_string()
                                                },
                                                muted,
                                            )
                                        } else {
                                            kv_row(
                                                "Connections",
                                                format!(
                                                    "{} active / {} max  ({})",
                                                    snap.active_connections,
                                                    snap.max_connections,
                                                    if snap.resumable { "Resumable" } else { "Single" }
                                                ),
                                                muted,
                                            )
                                        })
                                        .child(kv_row("Checksum", cs_label, muted)),
                                ),
                        )
                        .into_any_element()
                }
            }

            DetailsTab::Files => {
                let theme = cx.theme();
                let track_bg = if dark { hex(0x2D313A) } else { hex(0xDCE1EA) };
                let fg = theme.foreground;
                let primary_fg = theme.primary_foreground;
                let list_bg = theme.colors.list;
                let list_even = theme.colors.list_even;
                let list_hover = theme.list_hover;
                let row_border = theme.table_row_border;
                let table_head_bg = theme.table_head;
                let files = snap
                    .torrent
                    .as_ref()
                    .map(|t| t.files.clone())
                    .unwrap_or_default();
                let multi_file = files.len() > 1;
                let selected_indices: Vec<usize> = files
                    .iter()
                    .filter(|f| f.selected)
                    .map(|f| f.index)
                    .collect();

                let rows: Vec<_> = files
                    .iter()
                    .enumerate()
                    .map(|(idx, f)| {
                        let file_idx = f.index;
                        let checked = f.selected;
                        let fpct = if f.length > 0 {
                            format_percent(f.downloaded_bytes, Some(f.length))
                        } else if checked {
                            100.0
                        } else {
                            0.0
                        };
                        let bar_col = if !checked {
                            muted.opacity(0.4)
                        } else if fpct >= 99.95 {
                            hex(0x2EA067)
                        } else {
                            primary
                        };
                        let sel_snap = selected_indices.clone();
                        let rbg = if idx % 2 == 1 { list_even } else { list_bg };

                        h_flex()
                            .id(SharedString::from(format!("insp-tf-{file_idx}")))
                            .h(px(28.0))
                            .px_4()
                            .bg(rbg)
                            .border_b_1()
                            .border_color(row_border)
                            .hover(move |h| h.bg(list_hover))
                            .text_xs()
                            .items_center()
                            .gap_2()
                            .when(multi_file, |r| {
                                r.cursor_pointer().on_click(cx.listener(move |this, _, _, cx| {
                                    let mut next = sel_snap.clone();
                                    if checked {
                                        if next.len() <= 1 {
                                            this.inspector_note = Some(
                                                "At least one file must remain selected."
                                                    .to_string(),
                                            );
                                            cx.notify();
                                            return;
                                        }
                                        next.retain(|&i| i != file_idx);
                                    } else if !next.contains(&file_idx) {
                                        next.push(file_idx);
                                        next.sort_unstable();
                                    }
                                    match this.manager.update_torrent_files(id, next) {
                                        Ok(()) => {
                                            this.inspector_note = Some(
                                                "Updated torrent file selection.".to_string(),
                                            );
                                        }
                                        Err(e) => {
                                            this.inspector_note =
                                                Some(format!("File selection error: {e}"));
                                        }
                                    }
                                    cx.notify();
                                }))
                            })
                            .child(
                                div()
                                    .size(px(14.0))
                                    .rounded_sm()
                                    .border_1()
                                    .border_color(if checked { primary } else { border_col })
                                    .bg(if checked { primary } else { card_bg })
                                    .flex()
                                    .items_center()
                                    .justify_center()
                                    .flex_shrink_0()
                                    .when(checked, |b| {
                                        b.child(ui_icon(ICON_CHECK, 9.0, primary_fg))
                                    }),
                            )
                            .child(
                                div()
                                    .flex_1()
                                    .min_w_0()
                                    .text_color(if checked { fg } else { muted })
                                    .truncate()
                                    .child(f.path.clone()),
                            )
                            .child(
                                h_flex()
                                    .w(px(124.0))
                                    .flex_shrink_0()
                                    .items_center()
                                    .gap_2()
                                    .child(
                                        div()
                                            .flex_1()
                                            .h(px(5.0))
                                            .rounded_full()
                                            .bg(track_bg)
                                            .overflow_hidden()
                                            .child(
                                                div()
                                                    .h_full()
                                                    .w(relative(fpct / 100.0))
                                                    .rounded_full()
                                                    .bg(bar_col),
                                            ),
                                    )
                                    .child(
                                        div()
                                            .w(px(34.0))
                                            .font_family("Consolas")
                                            .text_color(muted)
                                            .text_right()
                                            .child(format!("{fpct:.0}%")),
                                    ),
                            )
                            .child(
                                div()
                                    .w(px(144.0))
                                    .flex_shrink_0()
                                    .font_family("Consolas")
                                    .text_color(muted)
                                    .text_right()
                                    .truncate()
                                    .child(format!(
                                        "{} / {}",
                                        format_bytes(f.downloaded_bytes),
                                        format_bytes(f.length)
                                    )),
                            )
                    })
                    .collect();

                let empty = rows.is_empty();
                div()
                    .id("details-files-x-scroll")
                    .flex_1()
                    .min_w_0()
                    .min_h_0()
                    .overflow_x_scrollbar()
                    .child(
                        v_flex()
                            .w_full()
                            .min_w(px(540.0))
                            .h_full()
                            .child(
                                h_flex()
                                    .h(px(26.0))
                                    .px_4()
                                    .bg(table_head_bg)
                                    .border_b_1()
                                    .border_color(border_col)
                                    .items_center()
                                    .gap_2()
                                    .text_xs()
                                    .font_weight(FontWeight::MEDIUM)
                                    .text_color(muted)
                                    .child(div().flex_1().child("File"))
                                    .child(div().w(px(124.0)).flex_shrink_0().child("Progress"))
                                    .child(div().w(px(144.0)).flex_shrink_0().text_right().child("Size")),
                            )
                            .child(
                                div()
                                    .id("details-files-scroll")
                                    .flex_1()
                                    .min_h_0()
                                    .overflow_y_scrollbar()
                                    .child(
                                        v_flex()
                                            .when(empty, |col| {
                                                col.child(
                                                    div()
                                                        .text_xs()
                                                        .text_color(muted)
                                                        .px_4()
                                                        .py_3()
                                                        .child("Waiting for torrent metadata from peers..."),
                                                )
                                            })
                                            .children(rows),
                                    ),
                            ),
                    )
                    .into_any_element()
            }

            DetailsTab::Connections => {
                let theme = cx.theme();
                let fg = theme.foreground;
                let list_bg = theme.colors.list;
                let list_even = theme.colors.list_even;
                let list_hover = theme.list_hover;
                let row_border = theme.table_row_border;
                let table_head_bg = theme.table_head;

                if let Some(ref t) = snap.torrent {
                    let torrent_accent = hex(0x1EA896);
                    let err_red = hex(0xDC4C46);
                    let summary_text = format!(
                        "Swarm: {} connected / {} total peers • {} seeders • ↑ {} ({} uploaded, Ratio {}) • Pieces {}/{}",
                        t.peers_connected,
                        t.peers_total,
                        t.seeders,
                        format_speed(disp.upload_speed_bps),
                        format_bytes(t.uploaded_bytes),
                        format_ratio(t.share_ratio),
                        t.completed_pieces,
                        t.total_pieces,
                    );

                    let peer_rows: Vec<_> = t
                        .peers
                        .iter()
                        .enumerate()
                        .map(|(idx, p)| {
                            let (state_lbl, state_col) = peer_state_style(&p.state, muted);
                            let transport_tag = p.transport.as_deref().map(format_peer_transport);
                            let client_str = p
                                .client_name
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .unwrap_or("—")
                                .to_string();
                            let down_str = if p.down_speed_bps > 0 {
                                format_speed(p.down_speed_bps)
                            } else {
                                "—".to_string()
                            };
                            let up_str = if p.up_speed_bps > 0 {
                                format_speed(p.up_speed_bps)
                            } else {
                                "—".to_string()
                            };
                            let fetched_str = if p.fetched_bytes > 0 {
                                format_bytes(p.fetched_bytes)
                            } else {
                                "—".to_string()
                            };
                            let rbg = if idx % 2 == 1 { list_even } else { list_bg };

                            h_flex()
                                .h(px(26.0))
                                .px_4()
                                .bg(rbg)
                                .border_b_1()
                                .border_color(row_border)
                                .hover(move |h| h.bg(list_hover))
                                .items_center()
                                .text_xs()
                                .gap_2()
                                .child(
                                    h_flex()
                                        .flex_1()
                                        .min_w_0()
                                        .items_center()
                                        .gap_1p5()
                                        .child(
                                            div()
                                                .font_family("Consolas")
                                                .min_w_0()
                                                .truncate()
                                                .child(p.addr.clone()),
                                        )
                                        .when_some(transport_tag, |row, tag| {
                                            row.child(
                                                div()
                                                    .px_1()
                                                    .rounded_sm()
                                                    .bg(border_col.opacity(0.45))
                                                    .text_size(px(10.0))
                                                    .text_color(muted)
                                                    .flex_shrink_0()
                                                    .child(tag),
                                            )
                                        }),
                                )
                                .child(
                                    div()
                                        .w(px(120.0))
                                        .flex_shrink_0()
                                        .text_color(muted)
                                        .truncate()
                                        .child(client_str),
                                )
                                .child(
                                    h_flex()
                                        .w(px(80.0))
                                        .flex_shrink_0()
                                        .items_center()
                                        .child(
                                            div()
                                                .px_2()
                                                .py_0p5()
                                                .rounded_full()
                                                .bg(state_col.opacity(0.14))
                                                .text_color(state_col)
                                                .font_weight(FontWeight::MEDIUM)
                                                .truncate()
                                                .child(state_lbl),
                                        ),
                                )
                                .child(
                                    div()
                                        .w(px(84.0))
                                        .flex_shrink_0()
                                        .font_family("Consolas")
                                        .text_color(if p.down_speed_bps > 0 { fg } else { muted })
                                        .text_right()
                                        .truncate()
                                        .child(down_str),
                                )
                                .child(
                                    div()
                                        .w(px(78.0))
                                        .flex_shrink_0()
                                        .font_family("Consolas")
                                        .text_color(if p.up_speed_bps > 0 {
                                            torrent_accent
                                        } else {
                                            muted
                                        })
                                        .text_right()
                                        .truncate()
                                        .child(up_str),
                                )
                                .child(
                                    div()
                                        .w(px(80.0))
                                        .flex_shrink_0()
                                        .font_family("Consolas")
                                        .text_color(if p.fetched_bytes > 0 { fg } else { muted })
                                        .text_right()
                                        .truncate()
                                        .child(fetched_str),
                                )
                                .child(
                                    h_flex()
                                        .w(px(66.0))
                                        .flex_shrink_0()
                                        .justify_end()
                                        .items_center()
                                        .gap_0p5()
                                        .font_family("Consolas")
                                        .child(div().text_color(muted).child(p.connections.to_string()))
                                        .child(div().text_color(muted.opacity(0.6)).child("/"))
                                        .child(
                                            div()
                                                .text_color(if p.errors > 0 { err_red } else { muted })
                                                .child(p.errors.to_string()),
                                        ),
                                )
                        })
                        .collect();

                    let empty_peers = peer_rows.is_empty();
                    let empty_msg = match &snap.status {
                        DownloadStatus::Paused => {
                            "Torrent is paused — resume to reconnect to swarm peers."
                        }
                        DownloadStatus::Completed => {
                            "Transfer complete — disconnected from the swarm."
                        }
                        DownloadStatus::Failed(_) => {
                            "Torrent stopped — click Resume to retry connecting to peers."
                        }
                        _ => "Connecting to trackers and DHT — live peers will appear here shortly...",
                    };

                    v_flex()
                        .flex_1()
                        .min_h_0()
                        .child(
                            h_flex()
                                .px_4()
                                .py_1()
                                .bg(card_bg.opacity(0.45))
                                .border_b_1()
                                .border_color(border_col)
                                .items_center()
                                .child(
                                    div()
                                        .flex_1()
                                        .min_w_0()
                                        .text_xs()
                                        .font_family("Consolas")
                                        .text_color(muted)
                                        .truncate()
                                        .child(summary_text),
                                ),
                        )
                        .child(
                            div()
                                .id("details-peers-x-scroll")
                                .flex_1()
                                .min_w_0()
                                .min_h_0()
                                .overflow_x_scrollbar()
                                .child(
                                    v_flex()
                                        .w_full()
                                        .min_w(px(770.0))
                                        .h_full()
                                        .child(
                                            h_flex()
                                                .h(px(26.0))
                                                .px_4()
                                                .bg(table_head_bg)
                                                .border_b_1()
                                                .border_color(border_col)
                                                .items_center()
                                                .gap_2()
                                                .text_xs()
                                                .font_weight(FontWeight::MEDIUM)
                                                .text_color(muted)
                                                .child(div().flex_1().child("Peer"))
                                                .child(div().w(px(120.0)).flex_shrink_0().child("Client"))
                                                .child(div().w(px(80.0)).flex_shrink_0().child("State"))
                                                .child(div().w(px(84.0)).flex_shrink_0().text_right().child("Down"))
                                                .child(div().w(px(78.0)).flex_shrink_0().text_right().child("Up"))
                                                .child(div().w(px(80.0)).flex_shrink_0().text_right().child("Downloaded"))
                                                .child(div().w(px(66.0)).flex_shrink_0().text_right().child("Conns / Err")),
                                        )
                                        .child(
                                            div()
                                                .id("details-conn-scroll")
                                                .flex_1()
                                                .min_h_0()
                                                .overflow_y_scrollbar()
                                                .child(
                                                    v_flex()
                                                        .when(empty_peers, |col| {
                                                            col.child(
                                                                div()
                                                                    .text_xs()
                                                                    .text_color(muted)
                                                                    .px_4()
                                                                    .py_3()
                                                                    .child(empty_msg),
                                                            )
                                                        })
                                                        .children(peer_rows),
                                                ),
                                        ),
                                ),
                        )
                        .into_any_element()
                } else {
                    let track_bg = if dark { hex(0x2D313A) } else { hex(0xDCE1EA) };
                    let rows: Vec<_> = snap
                        .workers
                        .iter()
                        .enumerate()
                        .map(|(idx, w)| {
                            let seg_pct = if w.end > w.start {
                                (((w.current.saturating_sub(w.start)) as f64
                                    / (w.end - w.start) as f64)
                                    * 100.0)
                                    .clamp(0.0, 100.0) as f32
                            } else {
                                0.0
                            };
                            let dot_color = match w.state {
                                WorkerState::Downloading => primary,
                                WorkerState::Stealing => hex(0x38A7F5),
                                WorkerState::Throttled | WorkerState::Retrying => hex(0xD9822B),
                                WorkerState::Connecting => muted,
                                WorkerState::Done => hex(0x2EA067),
                            };
                            let w_spd = disp
                                .worker_speeds
                                .iter()
                                .find(|(wid, _)| *wid == w.id)
                                .map(|(_, v)| *v)
                                .unwrap_or(w.speed_bps);
                            let rbg = if idx % 2 == 1 { list_even } else { list_bg };

                            h_flex()
                                .h(px(26.0))
                                .px_4()
                                .bg(rbg)
                                .border_b_1()
                                .border_color(row_border)
                                .hover(move |h| h.bg(list_hover))
                                .text_xs()
                                .items_center()
                                .gap_2()
                                .child(
                                    h_flex()
                                        .w(px(48.0))
                                        .flex_shrink_0()
                                        .items_center()
                                        .gap_1p5()
                                        .child(div().size(px(6.0)).rounded_full().bg(dot_color))
                                        .child(
                                            div()
                                                .font_family("Consolas")
                                                .font_weight(FontWeight::SEMIBOLD)
                                                .child(format!("#{}", w.id)),
                                        ),
                                )
                                .child(
                                    div()
                                        .flex_1()
                                        .min_w_0()
                                        .font_family("Consolas")
                                        .text_color(muted)
                                        .truncate()
                                        .child(format!(
                                            "{} – {}",
                                            format_bytes(w.start),
                                            format_bytes(w.end)
                                        )),
                                )
                                .child(
                                    h_flex()
                                        .w(px(116.0))
                                        .flex_shrink_0()
                                        .items_center()
                                        .gap_2()
                                        .child(
                                            div()
                                                .flex_1()
                                                .h(px(5.0))
                                                .rounded_full()
                                                .bg(track_bg)
                                                .overflow_hidden()
                                                .child(
                                                    div()
                                                        .h_full()
                                                        .w(relative(seg_pct / 100.0))
                                                        .rounded_full()
                                                        .bg(dot_color),
                                                ),
                                        )
                                        .child(
                                            div()
                                                .w(px(34.0))
                                                .font_family("Consolas")
                                                .text_color(muted)
                                                .text_right()
                                                .child(format!("{seg_pct:.0}%")),
                                        ),
                                )
                                .child(
                                    h_flex()
                                        .w(px(92.0))
                                        .flex_shrink_0()
                                        .items_center()
                                        .child(
                                            div()
                                                .px_2()
                                                .py_0p5()
                                                .rounded_full()
                                                .bg(dot_color.opacity(0.14))
                                                .text_color(dot_color)
                                                .font_weight(FontWeight::MEDIUM)
                                                .truncate()
                                                .child(w.state.label()),
                                        ),
                                )
                                .child(
                                    div()
                                        .w(px(164.0))
                                        .flex_shrink_0()
                                        .font_family("Consolas")
                                        .text_color(if w_spd > 0 { fg } else { muted })
                                        .text_right()
                                        .truncate()
                                        .child(format_speed_dual(w_spd)),
                                )
                        })
                        .collect();
                    let empty = rows.is_empty();

                    div()
                        .id("details-workers-x-scroll")
                        .flex_1()
                        .min_w_0()
                        .min_h_0()
                        .overflow_x_scrollbar()
                        .child(
                            v_flex()
                                .w_full()
                                .min_w(px(664.0))
                                .h_full()
                                .child(
                                    h_flex()
                                        .h(px(26.0))
                                        .px_4()
                                        .bg(table_head_bg)
                                        .border_b_1()
                                        .border_color(border_col)
                                        .items_center()
                                        .gap_2()
                                        .text_xs()
                                        .font_weight(FontWeight::MEDIUM)
                                        .text_color(muted)
                                        .child(div().w(px(48.0)).flex_shrink_0().child("#"))
                                        .child(div().flex_1().child("Byte Range"))
                                        .child(div().w(px(116.0)).flex_shrink_0().child("Progress"))
                                        .child(div().w(px(92.0)).flex_shrink_0().child("State"))
                                        .child(div().w(px(164.0)).flex_shrink_0().text_right().child("Speed")),
                                )
                                .child(
                                    div()
                                        .id("details-conn-scroll")
                                        .flex_1()
                                        .min_h_0()
                                        .overflow_y_scrollbar()
                                        .child(
                                            v_flex()
                                                .when(empty, |col| {
                                                    col.child(
                                                        div()
                                                            .text_xs()
                                                            .text_color(muted)
                                                            .px_4()
                                                            .py_3()
                                                            .child("No active socket workers for this download."),
                                                    )
                                                })
                                                .children(rows),
                                        ),
                                ),
                        )
                        .into_any_element()
                }
            }

            DetailsTab::Tools => {
                let cur_limit_kbps = snap.speed_limit_bps.map(|b| b / 1024).unwrap_or(0);
                let preset_btns: Vec<_> = [(0u64, "Max"), (2048, "2M"), (5120, "5M"), (10240, "10M")]
                    .into_iter()
                    .map(|(kbps, lbl)| {
                        Button::new(SharedString::from(format!("insp-lim-{kbps}")))
                            .xsmall()
                            .with_variant(if cur_limit_kbps == kbps {
                                ButtonVariant::Primary
                            } else {
                                ButtonVariant::Secondary
                            })
                            .label(lbl)
                            .on_click(cx.listener(move |this, _, window, cx| {
                                let bps = if kbps == 0 { None } else { Some(kbps * 1024) };
                                this.manager.set_download_limit(id, bps);
                                this.file_limit_input.update(cx, |st, cx| {
                                    st.set_value(
                                        if kbps == 0 { String::new() } else { kbps.to_string() },
                                        window,
                                        cx,
                                    )
                                });
                                this.inspector_note = Some(if let Some(b) = bps {
                                    format!("Per-file cap set to {}/s", format_bytes(b))
                                } else {
                                    "Per-file cap removed.".to_string()
                                });
                                cx.notify();
                            }))
                    })
                    .collect();

                if let Some(ref t) = snap.torrent {
                    let cur_override = t.seeding_policy_override;
                    let policy_btns: Vec<_> = [
                        (None, "Default"),
                        (Some(SeedingPolicy::PauseOnComplete), "Auto-pause"),
                        (Some(SeedingPolicy::KeepSeeding), "Keep seeding"),
                        (Some(SeedingPolicy::SeedToRatio(1.0)), "Ratio 1.0"),
                        (Some(SeedingPolicy::SeedToRatio(2.0)), "Ratio 2.0"),
                    ]
                    .into_iter()
                    .enumerate()
                    .map(|(i, (pol, lbl))| {
                        let active = cur_override == pol;
                        Button::new(SharedString::from(format!("insp-seed-{i}")))
                            .xsmall()
                            .with_variant(if active {
                                ButtonVariant::Primary
                            } else {
                                ButtonVariant::Secondary
                            })
                            .label(lbl)
                            .on_click(cx.listener(move |this, _, _, cx| {
                                this.manager.set_torrent_seeding_policy(id, pol);
                                this.inspector_note = Some(match pol {
                                    Some(p) => format!("Torrent seeding policy: {}", p.label()),
                                    None => "Torrent seeding policy reset to global default."
                                        .to_string(),
                                });
                                cx.notify();
                            }))
                    })
                    .collect();

                    v_flex()
                        .flex_1()
                        .min_h_0()
                        .px_4()
                        .py_2p5()
                        .gap_2()
                        .child(
                            h_flex()
                                .gap_2()
                                .items_center()
                                .flex_wrap()
                                .child(
                                    div()
                                        .text_xs()
                                        .text_color(muted)
                                        .child("Seeding Policy:"),
                                )
                                .children(policy_btns)
                                .when(is_seeding, |row| {
                                    row.child(
                                        Button::new("insp-stop-seeding")
                                            .secondary()
                                            .xsmall()
                                            .icon(btn_icon(ICON_PAUSE))
                                            .label("Stop Seeding")
                                            .on_click(cx.listener(move |this, _, _, cx| {
                                                this.manager.stop_seeding(id);
                                                this.inspector_note = Some(
                                                    "Seeding stopped — marked Completed."
                                                        .to_string(),
                                                );
                                                cx.notify();
                                            })),
                                    )
                                }),
                        )
                        .child(
                            h_flex()
                                .gap_2()
                                .items_center()
                                .child(
                                    div()
                                        .text_xs()
                                        .text_color(muted)
                                        .child("Per-Download Speed Limit:"),
                                )
                                .children(preset_btns)
                                .child(div().w(px(80.0)).child(Input::new(&self.file_limit_input).xsmall()))
                                .child(
                                    Button::new("insp-apply-limit")
                                        .secondary()
                                        .xsmall()
                                        .label("Set")
                                        .on_click(cx.listener(move |this, _, _, cx| {
                                            let kbps = this
                                                .file_limit_input
                                                .read(cx)
                                                .value()
                                                .trim()
                                                .parse::<u64>()
                                                .unwrap_or(0);
                                            let bps =
                                                if kbps == 0 { None } else { Some(kbps * 1024) };
                                            this.manager.set_download_limit(id, bps);
                                            this.inspector_note = Some(if let Some(b) = bps {
                                                format!("Per-file cap set to {}/s", format_bytes(b))
                                            } else {
                                                "Per-file cap removed.".to_string()
                                            });
                                            cx.notify();
                                        })),
                                ),
                        )
                        .when_some(self.inspector_note.clone(), |col, msg| {
                            col.child(div().text_xs().text_color(primary).truncate().child(msg))
                        })
                        .into_any_element()
                } else {
                    v_flex()
                        .flex_1()
                        .min_h_0()
                        .px_4()
                        .py_2p5()
                        .gap_2()
                        .child(
                            h_flex()
                                .gap_3()
                                .child(
                                    h_flex()
                                        .flex_1()
                                        .gap_1p5()
                                        .items_center()
                                        .child(div().flex_1().child(Input::new(&self.refresh_url_input).xsmall()))
                                        .child(
                                            Button::new("btn-refresh-url")
                                                .secondary()
                                                .xsmall()
                                                .icon(btn_icon(ICON_LINK))
                                                .label("Refresh Link")
                                                .on_click(cx.listener(move |this, _, _, cx| {
                                                    let new_url = this
                                                        .refresh_url_input
                                                        .read(cx)
                                                        .value()
                                                        .trim()
                                                        .to_string();
                                                    if new_url.is_empty() {
                                                        return;
                                                    }
                                                    if is_active {
                                                        this.manager.pause(id);
                                                    }
                                                    match this.manager.refresh_url(id, new_url, None, true) {
                                                        Ok(()) => {
                                                            this.inspector_note = Some(
                                                                "URL updated — resuming download."
                                                                    .to_string(),
                                                            );
                                                        }
                                                        Err(e) => {
                                                            this.inspector_note =
                                                                Some(format!("Refresh failed: {e}"));
                                                        }
                                                    }
                                                    cx.notify();
                                                })),
                                        ),
                                )
                                .child(
                                    h_flex()
                                        .flex_1()
                                        .gap_1p5()
                                        .items_center()
                                        .child(div().flex_1().child(Input::new(&self.verify_hash_input).xsmall()))
                                        .child(
                                            Button::new("btn-verify-cs")
                                                .secondary()
                                                .xsmall()
                                                .icon(btn_icon(ICON_SHIELD_CHECK))
                                                .label("Verify Hash")
                                                .on_click(cx.listener(move |this, _, _, cx| {
                                                    let hash = this
                                                        .verify_hash_input
                                                        .read(cx)
                                                        .value()
                                                        .trim()
                                                        .to_string();
                                                    if hash.is_empty() || !is_completed {
                                                        this.inspector_note = Some(
                                                            "Finish download and enter MD5/SHA-256 hex."
                                                                .to_string(),
                                                        );
                                                        cx.notify();
                                                        return;
                                                    }
                                                    this.manager.verify_download_checksum(id, hash);
                                                    cx.notify();
                                                })),
                                        ),
                                ),
                        )
                        .child(
                            h_flex()
                                .gap_2()
                                .items_center()
                                .child(
                                    div()
                                        .text_xs()
                                        .text_color(muted)
                                        .child("Per-File Speed Limit:"),
                                )
                                .children(preset_btns)
                                .child(div().w(px(80.0)).child(Input::new(&self.file_limit_input).xsmall()))
                                .child(
                                    Button::new("insp-apply-limit")
                                        .secondary()
                                        .xsmall()
                                        .label("Set")
                                        .on_click(cx.listener(move |this, _, _, cx| {
                                            let kbps = this
                                                .file_limit_input
                                                .read(cx)
                                                .value()
                                                .trim()
                                                .parse::<u64>()
                                                .unwrap_or(0);
                                            let bps = if kbps == 0 { None } else { Some(kbps * 1024) };
                                            this.manager.set_download_limit(id, bps);
                                            this.inspector_note = Some(if let Some(b) = bps {
                                                format!("Per-file cap set to {}/s", format_bytes(b))
                                            } else {
                                                "Per-file cap removed.".to_string()
                                            });
                                            cx.notify();
                                        })),
                                ),
                        )
                        .when_some(self.inspector_note.clone(), |col, msg| {
                            col.child(div().text_xs().text_color(primary).truncate().child(msg))
                        })
                        .into_any_element()
                }
            }
        };

        v_flex()
            .h(px(220.0))
            .bg(sidebar_bg)
            .border_t_1()
            .border_color(border_col)
            .child(
                h_flex()
                    .h(px(34.0))
                    .px_3()
                    .bg(card_bg)
                    .border_b_1()
                    .border_color(border_col)
                    .justify_between()
                    .items_center()
                    .child(
                        h_flex()
                            .h_full()
                            .gap_4()
                            .items_center()
                            .child(tab_btn(DetailsTab::General, "General", None))
                            .when(is_torrent, |row| {
                                row.child(tab_btn(
                                    DetailsTab::Files,
                                    "Files",
                                    Some(torrent_files_count),
                                ))
                            })
                            .child(tab_btn(
                                DetailsTab::Connections,
                                if is_torrent { "Peers" } else { "Connections" },
                                Some(if is_torrent {
                                    torrent_peers_count as usize
                                } else {
                                    worker_count
                                }),
                            ))
                            .child(tab_btn(DetailsTab::Tools, "Tools", None)),
                    )
                    .child(
                        h_flex()
                            .gap_1()
                            .items_center()
                            .when(is_seeding, |row| {
                                row.child(
                                    Button::new("det-stop-seed")
                                        .ghost()
                                        .xsmall()
                                        .icon(btn_icon(ICON_PAUSE))
                                        .label("Stop Seeding")
                                        .on_click(cx.listener(move |this, _, _, cx| {
                                            this.manager.stop_seeding(id);
                                            cx.notify();
                                        })),
                                )
                            })
                            .child(
                                Button::new("det-copy-url")
                                    .ghost()
                                    .xsmall()
                                    .icon(btn_icon(if copied_now { ICON_CHECK } else { ICON_COPY }))
                                    .label(if copied_now { "Copied" } else { "Copy URL" })
                                    .on_click(cx.listener(move |this, _, _, cx| {
                                        cx.write_to_clipboard(ClipboardItem::new_string(
                                            url_for_copy.clone(),
                                        ));
                                        this.copied_url_id =
                                            Some((id, Instant::now() + Duration::from_secs(2)));
                                        cx.notify();
                                    })),
                            )
                            .when(is_completed || is_seeding, |row| {
                                row.child(
                                    Button::new("det-open")
                                        .ghost()
                                        .xsmall()
                                        .icon(btn_icon(ICON_FILE))
                                        .label("Open")
                                        .on_click(move |_, _, _| {
                                            let _ = open::that_detached(&save_path);
                                        }),
                                )
                            })
                            .child(
                                Button::new("det-folder")
                                    .ghost()
                                    .xsmall()
                                    .icon(btn_icon(ICON_FOLDER_OPEN))
                                    .label("Folder")
                                    .on_click(move |_, _, _| {
                                        let _ = open::that_detached(&save_dir);
                                    }),
                            )
                            .child(
                                Button::new("det-popout")
                                    .ghost()
                                    .xsmall()
                                    .icon(btn_icon(ICON_EXTERNAL_LINK))
                                    .label("Pop Out")
                                    .on_click(cx.listener(move |this, _, _, cx| {
                                        open_progress_dialog(id, Arc::clone(&this.manager), cx);
                                    })),
                            )
                            .child(
                                Button::new("det-delete-disk")
                                    .ghost()
                                    .xsmall()
                                    .icon(btn_icon(ICON_DELETE))
                                    .label("Delete")
                                    .on_click(cx.listener(move |this, _, window, cx| {
                                        if !confirm_delete_pref {
                                            this.manager.remove(id, true);
                                            this.snapshots = this.manager.list_snapshots();
                                            this.selected_id =
                                                this.snapshots.first().map(|s| s.id);
                                            cx.notify();
                                            return;
                                        }
                                        let detail = format!(
                                            "This will permanently delete \"{}\" from disk.\n\n{}",
                                            filename_for_del,
                                            save_path_for_del.display()
                                        );
                                        let rx = window.prompt(
                                            PromptLevel::Warning,
                                            "Delete file from disk?",
                                            Some(&detail),
                                            &[
                                                PromptButton::Ok("Delete File".into()),
                                                PromptButton::Cancel("Cancel".into()),
                                            ],
                                            cx,
                                        );
                                        cx.spawn(async move |this, cx| {
                                            if rx.await == Ok(0) {
                                                let _ = this.update(cx, |win, cx| {
                                                    win.manager.remove(id, true);
                                                    win.snapshots = win.manager.list_snapshots();
                                                    if win.selected_id == Some(id) {
                                                        win.selected_id =
                                                            win.snapshots.first().map(|s| s.id);
                                                    }
                                                    cx.notify();
                                                });
                                            }
                                        })
                                        .detach();
                                    })),
                            )
                            .child(
                                Button::new("det-close")
                                    .ghost()
                                    .xsmall()
                                    .icon(btn_icon(ICON_CLOSE))
                                    .tooltip("Close Details Pane")
                                    .on_click(cx.listener(|this, _, _, cx| {
                                        this.show_inspector = false;
                                        cx.notify();
                                    })),
                            ),
                    ),
            )
            .child(body)
            .into_any_element()
    }

    #[allow(clippy::too_many_arguments)]
    fn render_status_bar(
        &self,
        sidebar_bg: Hsla,
        border_col: Hsla,
        muted: Hsla,
        total_items: usize,
        active_cnt: usize,
        total_upload_speed: u64,
        global_cap: Option<u64>,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let free_str = self
            .free_disk_bytes
            .map(|b| format!("Free: {}", format_bytes(b)))
            .unwrap_or_default();
        let limit_str = match global_cap {
            Some(bps) => format!("Limit: {}/s", format_bytes(bps)),
            None => "Limit: Unlimited".to_string(),
        };

        let hover_bg = cx.theme().list_hover;

        h_flex()
            .h(px(26.0))
            .px_3()
            .bg(sidebar_bg)
            .border_t_1()
            .border_color(border_col)
            .justify_between()
            .items_center()
            .text_xs()
            .text_color(muted)
            .child(format!("{total_items} downloads  •  {active_cnt} active"))
            .child(
                h_flex()
                    .items_center()
                    .gap_2p5()
                    .when(!free_str.is_empty(), |row| {
                        row.child(div().font_family("Consolas").child(free_str))
                            .child(div().w(px(1.0)).h(px(12.0)).bg(border_col))
                    })
                    .child(
                        div()
                            .id("sb-limit-btn")
                            .px_1p5()
                            .py_0p5()
                            .rounded_sm()
                            .cursor_pointer()
                            .hover(move |h| h.bg(hover_bg))
                            .on_click(cx.listener(|this, _, _, cx| {
                                let mgr = Arc::clone(&this.manager);
                                let rt = this.rt.clone();
                                let upd = Arc::clone(&this.updater);
                                cx.defer(move |cx| {
                                    open_settings_window(mgr, rt, upd, SettingsSection::Engine, cx);
                                });
                            }))
                            .child(limit_str),
                    )
                    .when(total_upload_speed > 0, |row| {
                        row.child(div().w(px(1.0)).h(px(12.0)).bg(border_col))
                            .child(
                                div()
                                    .font_family("Consolas")
                                    .text_color(hex(0x1EA896))
                                    .child(format!("↑ {}", format_speed(total_upload_speed))),
                            )
                    }),
            )
            .into_any_element()
    }

    fn render_update_banner(
        &self,
        primary: Hsla,
        border_col: Hsla,
        muted: Hsla,
        cx: &mut Context<Self>,
    ) -> Option<AnyElement> {
        let status = self.updater.status();
        match status {
            UiUpdateStatus::Available(info) => {
                if self.updater.is_banner_dismissed(&info) {
                    return None;
                }
                let info_install = info.clone();
                let html_url = info.html_url.clone();
                let summary = info
                    .release_notes
                    .lines()
                    .find(|l| !l.trim().is_empty())
                    .map(|l| format!(" — {}", l.trim()))
                    .unwrap_or_default();

                Some(
                    h_flex()
                        .h(px(34.0))
                        .px_3()
                        .bg(primary.opacity(0.12))
                        .border_b_1()
                        .border_color(border_col)
                        .items_center()
                        .justify_between()
                        .gap_3()
                        .child(
                            h_flex()
                                .flex_1()
                                .min_w_0()
                                .items_center()
                                .gap_2()
                                .child(ui_icon(ICON_DOWNLOAD, 14.0, primary))
                                .child(
                                    div()
                                        .flex_1()
                                        .min_w_0()
                                        .text_xs()
                                        .truncate()
                                        .child(format!(
                                            "Update available: Dart {}{summary}",
                                            info.version
                                        )),
                                ),
                        )
                        .child(
                            h_flex()
                                .items_center()
                                .gap_1p5()
                                .child(
                                    Button::new("upd-banner-install")
                                        .primary()
                                        .xsmall()
                                        .label("Update & Restart")
                                        .on_click(cx.listener(move |this, _, _, cx| {
                                            this.updater.download_and_install(
                                                &this.rt,
                                                info_install.clone(),
                                            );
                                            cx.notify();
                                        })),
                                )
                                .child(
                                    Button::new("upd-banner-notes")
                                        .ghost()
                                        .xsmall()
                                        .icon(btn_icon(ICON_EXTERNAL_LINK))
                                        .label("Notes")
                                        .on_click(move |_, _, _| {
                                            let _ = open::that_detached(&html_url);
                                        }),
                                )
                                .child(
                                    Button::new("upd-banner-dismiss")
                                        .ghost()
                                        .xsmall()
                                        .icon(btn_icon(ICON_CLOSE))
                                        .tooltip("Dismiss for now")
                                        .on_click(cx.listener(|this, _, _, cx| {
                                            this.updater.dismiss_banner();
                                            cx.notify();
                                        })),
                                ),
                        )
                        .into_any_element(),
                )
            }
            UiUpdateStatus::Downloading {
                info,
                downloaded,
                total,
                stage,
            } => {
                let pct = total
                    .filter(|&t| t > 0)
                    .map(|t| (downloaded as f32 / t as f32).clamp(0.0, 1.0))
                    .unwrap_or(0.0);
                let detail = match total {
                    Some(t) if t > 0 => format!(
                        "{} Dart {} — {} / {} ({:.0}%)",
                        stage.label(),
                        info.version,
                        format_bytes(downloaded),
                        format_bytes(t),
                        pct * 100.0
                    ),
                    _ => format!(
                        "{} Dart {} — {}",
                        stage.label(),
                        info.version,
                        format_bytes(downloaded)
                    ),
                };

                Some(
                    h_flex()
                        .h(px(34.0))
                        .px_3()
                        .bg(primary.opacity(0.12))
                        .border_b_1()
                        .border_color(border_col)
                        .items_center()
                        .justify_between()
                        .gap_3()
                        .child(
                            h_flex()
                                .items_center()
                                .gap_2()
                                .child(ui_icon(ICON_ROTATE_CW, 14.0, primary))
                                .child(div().text_xs().font_family("Consolas").child(detail)),
                        )
                        .child(
                            div()
                                .w(px(140.0))
                                .h(px(6.0))
                                .rounded_full()
                                .bg(muted.opacity(0.25))
                                .overflow_hidden()
                                .child(
                                    div()
                                        .h_full()
                                        .w(relative(pct))
                                        .rounded_full()
                                        .bg(primary),
                                ),
                        )
                        .into_any_element(),
                )
            }
            UiUpdateStatus::ReadyToRestart { version } => Some(
                h_flex()
                    .h(px(34.0))
                    .px_3()
                    .bg(primary.opacity(0.15))
                    .border_b_1()
                    .border_color(border_col)
                    .items_center()
                    .gap_2()
                    .child(ui_icon(ICON_CHECK, 14.0, primary))
                    .child(
                        div()
                            .text_xs()
                            .font_weight(FontWeight::SEMIBOLD)
                            .child(format!("Update staged — restarting into Dart {version}...")),
                    )
                    .into_any_element(),
            ),
            _ => None,
        }
    }
}

fn kv_row(label: &'static str, value: String, muted: Hsla) -> impl IntoElement {
    h_flex()
        .items_center()
        .gap_2()
        .text_xs()
        .child(
            div()
                .w(px(82.0))
                .flex_shrink_0()
                .font_weight(FontWeight::MEDIUM)
                .text_color(muted)
                .child(label),
        )
        .child(
            div()
                .flex_1()
                .min_w_0()
                .font_family("Consolas")
                .truncate()
                .child(value),
        )
}

fn effective_avg_speed_bps(snap: &DownloadSnapshot, disp_avg: u64) -> u64 {
    if snap.status == DownloadStatus::Completed && snap.downloaded_bytes > 0 {
        if let Some(done_at) = snap.completed_at {
            let secs = (done_at - snap.created_at).num_seconds().max(1) as u64;
            let floor_avg = snap.downloaded_bytes / secs;
            return disp_avg.max(floor_avg);
        }
    }
    disp_avg
}
