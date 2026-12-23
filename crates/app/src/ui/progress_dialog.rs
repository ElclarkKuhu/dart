use crate::platform::bring_window_to_front_once;
use crate::ui::canvas_widgets::{segment_map_bar, sparkline_scale_max, speed_sparkline};
use crate::ui::format::{
    format_bitrate, format_bytes, format_eta, format_percent, format_ratio, format_speed,
    format_speed_dual,
};
use crate::ui::icons::{
    ICON_ACTIVITY, ICON_CHECK, ICON_CHECK_CHECK, ICON_CHEVRON_DOWN, ICON_CHEVRON_UP, ICON_CLOSE,
    ICON_COPY, ICON_FILE, ICON_FOLDER_OPEN, ICON_GLOBE, ICON_PAUSE,
    ICON_TRIANGLE_ALERT, btn_icon, file_type_icon, ui_icon,
};
use crate::ui::theme::hex;
use dart_engine::{
    ChecksumStatus, DownloadId, DownloadKind, DownloadManager, DownloadSnapshot, DownloadStatus,
    SeedingPolicy, TorrentPeerInfo, WorkerState,
};
use gpui_kit::component::button::{Button, ButtonVariant, ButtonVariants as _};
use gpui_kit::component::input::{Input, InputState};
use gpui_kit::component::scroll::ScrollableElement as _;
use gpui_kit::component::switch::Switch;
use gpui_kit::component::{ActiveTheme as _, Sizable as _, h_flex, v_flex};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub fn open_progress_dialog(id: DownloadId, manager: Arc<DownloadManager>, cx: &mut App) {
    let title = manager
        .get_snapshot(id)
        .map(|s| format!("{} - Dart", s.filename))
        .unwrap_or_else(|| "Download Progress - Dart".to_string());

    let opts = WindowOptions {
        window_bounds: Some(WindowBounds::Windowed(Bounds::centered(
            None,
            size(px(680.0), px(570.0)),
            cx,
        ))),
        window_min_size: Some(size(px(580.0), px(282.0))),
        titlebar: Some(TitlebarOptions {
            title: Some(title.into()),
            ..Default::default()
        }),
        focus: true,
        show: true,
        ..Default::default()
    };

    let _ = gpui_kit::open_window(opts, cx, |window, cx| {
        window.defer(cx, |window, _| {
            bring_window_to_front_once(window);
        });
        cx.new(|cx| ProgressDialog::new(id, manager, window, cx))
    });
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DialogTab {
    Workers,
    Files,
    Peers,
    SpeedLimit,
    Details,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CompletionAction {
    DoNothing,
    CloseWindow,
    OpenFolder,
    OpenFile,
}

impl CompletionAction {
    fn label(&self) -> &'static str {
        match self {
            Self::DoNothing => "Do nothing",
            Self::CloseWindow => "Close window",
            Self::OpenFolder => "Open folder",
            Self::OpenFile => "Open file",
        }
    }
}

pub struct ProgressDialog {
    id: DownloadId,
    manager: Arc<DownloadManager>,
    snap: Option<DownloadSnapshot>,

    // Multi-cadence display values:
    // - ~15 Hz (66ms): monotonic bytes & percent
    // - ~10 Hz (100ms): EWMA-smoothed speed readouts
    // - ~3 Hz (330ms): calm ETA & live OS titlebar percentage
    disp_downloaded: u64,
    disp_total: Option<u64>,
    disp_speed_bps: u64,
    disp_upload_speed_bps: u64,
    disp_avg_speed_bps: u64,
    disp_peak_bps: u64,
    disp_disk_io_bps: u64,
    disp_worker_speeds: Vec<(u32, u64)>,
    disp_eta: Option<u64>,

    last_counter_tick: Instant,
    last_speed_tick: Instant,
    last_eta_tick: Instant,

    tab: DialogTab,
    compact: bool,
    expanded_height: Pixels,
    completion_action: CompletionAction,
    completion_handled: bool,
    last_window_title: String,
    copied_until: Option<Instant>,
    limit_input: Entity<InputState>,
    status_note: Option<String>,
}

impl ProgressDialog {
    pub fn new(
        id: DownloadId,
        manager: Arc<DownloadManager>,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let snap = manager.get_snapshot(id);
        let settings = manager.settings();
        let initial_limit = snap
            .as_ref()
            .and_then(|s| s.speed_limit_bps)
            .map(|b| (b / 1024).to_string())
            .unwrap_or_default();

        let limit_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("KB/s (0 = Max)")
                .default_value(initial_limit)
        });

        let window_handle = window.window_handle();

        // 30 Hz visual ticker while active, slows to 250 ms when idle/completed
        cx.spawn(async move |this, cx| {
            loop {
                let is_active = this
                    .read_with(cx, |dlg, _| {
                        dlg.snap
                            .as_ref()
                            .map(|s| s.status.is_active())
                            .unwrap_or(false)
                    })
                    .unwrap_or(false);

                let delay = if is_active {
                    Duration::from_millis(33)
                } else {
                    Duration::from_millis(250)
                };
                cx.background_executor().timer(delay).await;

                let keep_going = this.update(cx, |dlg, cx| {
                    dlg.refresh_telemetry();
                    cx.notify();
                    dlg.snap.is_some()
                });
                if !matches!(keep_going, Ok(true)) {
                    let _ = window_handle.update(cx, |_, window, _| {
                        window.remove_window();
                    });
                    break;
                }
            }
        })
        .detach();

        let now = Instant::now();
        let is_torrent = snap
            .as_ref()
            .is_some_and(|s| s.kind == DownloadKind::Torrent);
        let disp_downloaded = snap.as_ref().map(|s| s.downloaded_bytes).unwrap_or(0);
        let disp_total = snap.as_ref().and_then(|s| s.total_bytes);
        let disp_speed_bps = snap.as_ref().map(|s| s.instant_speed_bps).unwrap_or(0);
        let disp_upload_speed_bps = snap
            .as_ref()
            .and_then(|s| s.torrent.as_ref())
            .map(|t| t.upload_speed_bps)
            .unwrap_or(0);
        let disp_avg_speed_bps = snap.as_ref().map(|s| s.avg_speed_bps).unwrap_or(0);
        let disp_disk_io_bps = snap.as_ref().map(|s| s.disk_io_bps).unwrap_or(0);
        let disp_peak_bps = snap
            .as_ref()
            .and_then(|s| s.speed_history.iter().copied().max())
            .unwrap_or(0);
        let disp_worker_speeds = snap
            .as_ref()
            .map(|s| s.workers.iter().map(|w| (w.id, w.speed_bps)).collect())
            .unwrap_or_default();
        let disp_eta = snap.as_ref().and_then(|s| s.eta_secs);
        let completion_action = if settings.auto_close_progress_dialog {
            CompletionAction::CloseWindow
        } else {
            CompletionAction::DoNothing
        };
        let last_window_title = snap
            .as_ref()
            .map(|s| format!("{} - Dart", s.filename))
            .unwrap_or_else(|| "Download Progress - Dart".to_string());

        Self {
            id,
            manager,
            snap,
            disp_downloaded,
            disp_total,
            disp_speed_bps,
            disp_upload_speed_bps,
            disp_avg_speed_bps,
            disp_peak_bps,
            disp_disk_io_bps,
            disp_worker_speeds,
            disp_eta,
            last_counter_tick: now,
            last_speed_tick: now,
            last_eta_tick: now,
            tab: if is_torrent {
                DialogTab::Files
            } else {
                DialogTab::Workers
            },
            compact: false,
            expanded_height: px(570.0),
            completion_action,
            completion_handled: false,
            last_window_title,
            copied_until: None,
            limit_input,
            status_note: None,
        }
    }

    fn refresh_telemetry(&mut self) {
        let prev_status = self.snap.as_ref().map(|s| s.status.clone());
        self.snap = self.manager.get_snapshot(self.id);
        let Some(ref s) = self.snap else {
            return;
        };

        if self.copied_until.is_some_and(|t| Instant::now() >= t) {
            self.copied_until = None;
        }

        let status_changed = prev_status.as_ref() != Some(&s.status);
        let now = Instant::now();

        if status_changed || now.duration_since(self.last_counter_tick) >= Duration::from_millis(66) {
            self.disp_downloaded = s.downloaded_bytes;
            self.disp_total = s.total_bytes;
            self.last_counter_tick = now;
        }

        if status_changed || now.duration_since(self.last_speed_tick) >= Duration::from_millis(100) {
            self.disp_speed_bps = smooth_speed(self.disp_speed_bps, s.instant_speed_bps, status_changed);
            let raw_up = s.torrent.as_ref().map(|t| t.upload_speed_bps).unwrap_or(0);
            self.disp_upload_speed_bps =
                smooth_speed(self.disp_upload_speed_bps, raw_up, status_changed);
            self.disp_peak_bps = s.speed_history.iter().copied().max().unwrap_or(0);
            self.disp_disk_io_bps =
                smooth_speed(self.disp_disk_io_bps, s.disk_io_bps, status_changed);
            self.disp_worker_speeds = s
                .workers
                .iter()
                .map(|w| {
                    let prev = self
                        .disp_worker_speeds
                        .iter()
                        .find(|(id, _)| *id == w.id)
                        .map(|(_, v)| *v)
                        .unwrap_or(0);
                    (w.id, smooth_speed(prev, w.speed_bps, status_changed))
                })
                .collect();
            self.last_speed_tick = now;
        }

        if status_changed || now.duration_since(self.last_eta_tick) >= Duration::from_millis(450) {
            self.disp_eta = s.eta_secs;
            let next_avg = smooth_speed(self.disp_avg_speed_bps, s.avg_speed_bps, status_changed);
            if status_changed
                || self.disp_avg_speed_bps == 0
                || next_avg.abs_diff(self.disp_avg_speed_bps) > (self.disp_avg_speed_bps / 100).max(512)
            {
                self.disp_avg_speed_bps = next_avg;
            }
            self.last_eta_tick = now;
        }
    }

    fn apply_limit_kbps(&mut self, kbps: u64, window: &mut Window, cx: &mut Context<Self>) {
        let bps = if kbps == 0 { None } else { Some(kbps * 1024) };
        self.manager.set_download_limit(self.id, bps);
        let text = if kbps == 0 {
            String::new()
        } else {
            kbps.to_string()
        };
        self.limit_input
            .update(cx, |st, cx| st.set_value(text, window, cx));
        self.status_note = Some(if let Some(b) = bps {
            format!("Speed cap: {}/s", format_bytes(b))
        } else {
            "Speed cap: Unlimited".to_string()
        });
        cx.notify();
    }

    fn toggle_compact(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let vp = window.viewport_size();
        if !self.compact {
            self.expanded_height = vp.height.max(px(500.0));
            self.compact = true;
            window.resize(size(vp.width, px(282.0)));
        } else {
            self.compact = false;
            window.resize(size(vp.width, self.expanded_height));
        }
        cx.notify();
    }
}

fn smooth_speed(prev: u64, raw: u64, snap_now: bool) -> u64 {
    if snap_now || prev == 0 || raw == 0 {
        raw
    } else {
        (prev as f64 * 0.60 + raw as f64 * 0.40).round() as u64
    }
}

fn compute_elapsed_secs(snap: &DownloadSnapshot) -> u64 {
    let end_unix = match snap.completed_at {
        Some(c) => c.timestamp(),
        None => SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs() as i64,
    };
    end_unix.saturating_sub(snap.created_at.timestamp()).max(0) as u64
}

impl Render for ProgressDialog {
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

        let Some(snap) = self.snap.clone() else {
            window.defer(cx, |window, _| window.remove_window());
            return div().size_full().bg(bg).into_any_element();
        };

        let is_torrent = snap.kind == DownloadKind::Torrent;
        let is_active = snap.status.is_active();
        let is_completed = snap.status == DownloadStatus::Completed;
        let is_seeding = snap.status == DownloadStatus::Seeding;
        let is_done_or_seeding = is_completed || is_seeding;
        let pct = if is_done_or_seeding {
            100.0
        } else {
            format_percent(self.disp_downloaded, self.disp_total)
        };

        let live_title = match &snap.status {
            DownloadStatus::Completed => format!("Done - {} - Dart", snap.filename),
            DownloadStatus::Seeding => format!(
                "Seeding (↑ {}) - {} - Dart",
                format_speed(self.disp_upload_speed_bps),
                snap.filename
            ),
            DownloadStatus::Paused => format!("Paused ({pct:.1}%) - {} - Dart", snap.filename),
            DownloadStatus::Failed(_) => format!("Failed - {} - Dart", snap.filename),
            DownloadStatus::Downloading | DownloadStatus::Probing | DownloadStatus::Muxing => {
                format!("{pct:.1}% - {} - Dart", snap.filename)
            }
            _ => format!("{} - Dart", snap.filename),
        };
        if live_title != self.last_window_title {
            self.last_window_title = live_title.clone();
            window.set_window_title(&live_title);
        }

        if is_completed && !self.completion_handled {
            self.completion_handled = true;
            let p_file = snap.save_path.clone();
            let p_dir = snap.save_dir.clone();
            match self.completion_action {
                CompletionAction::DoNothing => {}
                CompletionAction::CloseWindow => {
                    window.defer(cx, |window, _| window.remove_window());
                }
                CompletionAction::OpenFolder => {
                    let _ = open::that_detached(&p_dir);
                }
                CompletionAction::OpenFile => {
                    let _ = open::that_detached(&p_file);
                }
            }
        } else if !is_completed {
            self.completion_handled = false;
        }

        let total_str = self
            .disp_total
            .map(format_bytes)
            .unwrap_or_else(|| "Unknown".to_string());
        let elapsed_secs = compute_elapsed_secs(&snap);

        let status_color = match &snap.status {
            DownloadStatus::Completed => hex(0x2EA067),
            DownloadStatus::Seeding => hex(0x1EA896),
            DownloadStatus::Failed(_) => hex(0xDC4C46),
            DownloadStatus::Paused => hex(0xD9822B),
            _ => primary,
        };
        let torrent_accent = hex(0x1EA896);
        let ytdl_accent = hex(0xE14B68);
        let is_ytdl = snap.kind == DownloadKind::Ytdl;
        let status_pill_label = if let Some(ref y) = snap.ytdl {
            if let Some(ref st) = y.stage {
                if !st.is_empty() && !st.eq_ignore_ascii_case(snap.status.label()) && snap.status.is_active() {
                    if let (Some(idx), Some(tot)) = (y.playlist_index, y.playlist_total) {
                        format!("{st} ({idx}/{tot})")
                    } else {
                        st.clone()
                    }
                } else if let (Some(idx), Some(tot)) = (y.playlist_index, y.playlist_total) {
                    format!("{} ({idx}/{tot})", snap.status.label())
                } else {
                    snap.status.label().to_string()
                }
            } else {
                snap.status.label().to_string()
            }
        } else {
            snap.status.label().to_string()
        };

        let (ft_icon, ft_color) = file_type_icon(&snap.filename, snap.kind);
        let save_path = snap.save_path.clone();
        let dir_footer = snap.save_dir.clone();
        let url_for_copy = snap.url.clone();
        let copied_now = self.copied_until.is_some();

        let scale_max = sparkline_scale_max(&snap.speed_history);
        let effective_avg_bps = if is_completed && snap.downloaded_bytes > 0 {
            self.disp_avg_speed_bps
                .max(snap.downloaded_bytes / elapsed_secs.max(1))
        } else {
            self.disp_avg_speed_bps
        };

        let metric_strip = self.render_metric_strip(
            &snap,
            pct,
            &total_str,
            elapsed_secs,
            effective_avg_bps,
            card_bg,
            border_col,
            muted,
            status_color,
        );

        let expanded_panel = if self.compact {
            None
        } else {
            let effective_tab = if is_torrent && self.tab == DialogTab::Workers {
                DialogTab::Files
            } else if !is_torrent && matches!(self.tab, DialogTab::Files | DialogTab::Peers) {
                DialogTab::Workers
            } else {
                self.tab
            };
            let tab_body = match effective_tab {
                DialogTab::Workers => {
                    self.render_workers_tab(&snap, dark, border_col, fg, muted, primary, cx)
                }
                DialogTab::Files => self.render_files_tab(
                    &snap,
                    dark,
                    card_bg,
                    border_col,
                    fg,
                    muted,
                    primary,
                    cx,
                ),
                DialogTab::Peers => {
                    self.render_peers_tab(&snap, border_col, fg, muted, cx)
                }
                DialogTab::SpeedLimit => self.render_speed_limit_tab(&snap, muted, cx),
                DialogTab::Details => {
                    self.render_details_tab(&snap, elapsed_secs, muted, cx)
                }
            };

            let cap_tag = snap
                .speed_limit_bps
                .map(|b| format!("Limit ({}/s)", format_bytes(b)))
                .unwrap_or_else(|| "Speed Limit".to_string());

            let tab_btn = |tab: DialogTab, label: String, count_badge: Option<usize>| {
                let active = effective_tab == tab;
                v_flex()
                    .id(SharedString::from(format!("pd-tab-{:?}", tab)))
                    .h_full()
                    .justify_between()
                    .cursor_pointer()
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.tab = tab;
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
                                        .px_1()
                                        .rounded_sm()
                                        .bg(if active {
                                            primary.opacity(0.16)
                                        } else {
                                            border_col.opacity(0.55)
                                        })
                                        .text_xs()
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

            Some(
                v_flex()
                    .flex_1()
                    .min_h_0()
                    .gap_2p5()
                    // Throughput chart card with dedicated right Y-axis gutter
                    .child(
                        v_flex()
                            .bg(card_bg)
                            .border_1()
                            .border_color(border_col)
                            .rounded(px(8.0))
                            .overflow_hidden()
                            .child(
                                h_flex()
                                    .px_3()
                                    .py_1p5()
                                    .border_b_1()
                                    .border_color(border_col)
                                    .justify_between()
                                    .items_center()
                                    .text_xs()
                                    .child(
                                        h_flex()
                                            .items_center()
                                            .gap_1p5()
                                            .child(ui_icon(ICON_ACTIVITY, 12.0, muted))
                                            .child(
                                                div()
                                                    .font_weight(FontWeight::MEDIUM)
                                                    .child("Throughput"),
                                            ),
                                    )
                                    .child(
                                        div()
                                            .font_family("Consolas")
                                            .text_color(muted)
                                            .child(format!(
                                                "Avg {}  •  Peak {}  •  Disk {}",
                                                format_speed_dual(effective_avg_bps),
                                                format_speed_dual(self.disp_peak_bps),
                                                format_speed(self.disp_disk_io_bps)
                                            )),
                                    ),
                            )
                            .child(
                                h_flex()
                                    .h(px(68.0))
                                    .w_full()
                                    .child(
                                        div()
                                            .flex_1()
                                            .min_w_0()
                                            .h_full()
                                            .child(speed_sparkline(
                                                &snap.speed_history,
                                                px(68.0),
                                                dark,
                                            )),
                                    )
                                    .child(
                                        v_flex()
                                            .w(px(72.0))
                                            .h_full()
                                            .border_l_1()
                                            .border_color(border_col)
                                            .bg(sidebar_bg.opacity(0.55))
                                            .px_2()
                                            .py_1()
                                            .justify_between()
                                            .items_end()
                                            .text_xs()
                                            .font_family("Consolas")
                                            .text_color(muted)
                                            .child(format_speed(scale_max))
                                            .child(format_speed(scale_max / 2))
                                            .child("0"),
                                    ),
                            ),
                    )
                    // Tabbed bottom panel
                    .child(
                        v_flex()
                            .flex_1()
                            .min_h_0()
                            .bg(card_bg)
                            .border_1()
                            .border_color(border_col)
                            .rounded(px(8.0))
                            .overflow_hidden()
                            .child(
                                h_flex()
                                    .h(px(34.0))
                                    .px_3()
                                    .bg(sidebar_bg)
                                    .border_b_1()
                                    .border_color(border_col)
                                    .items_center()
                                    .gap_4()
                                    .when(is_torrent, |row| {
                                        let file_cnt =
                                            snap.torrent.as_ref().map(|t| t.files.len());
                                        let peer_cnt = snap
                                            .torrent
                                            .as_ref()
                                            .map(|t| t.peers_connected as usize);
                                        row.child(tab_btn(
                                            DialogTab::Files,
                                            "Files".to_string(),
                                            file_cnt,
                                        ))
                                        .child(tab_btn(
                                            DialogTab::Peers,
                                            "Peers".to_string(),
                                            peer_cnt,
                                        ))
                                    })
                                    .when(!is_torrent, |row| {
                                        row.child(tab_btn(
                                            DialogTab::Workers,
                                            "Workers".to_string(),
                                            Some(snap.workers.len()),
                                        ))
                                    })
                                    .child(tab_btn(DialogTab::SpeedLimit, cap_tag, None))
                                    .child(tab_btn(
                                        DialogTab::Details,
                                        "Details".to_string(),
                                        None,
                                    )),
                            )
                            .child(tab_body),
                    )
                    .into_any_element(),
            )
        };

        v_flex()
            .size_full()
            .bg(bg)
            .text_color(fg)
            .child(
                v_flex()
                    .flex_1()
                    .min_h_0()
                    .p_3p5()
                    .gap_2p5()
                    // Header
                    .child(
                        h_flex()
                            .justify_between()
                            .items_center()
                            .gap_2p5()
                            .child(
                                h_flex()
                                    .flex_1()
                                    .min_w_0()
                                    .items_center()
                                    .gap_2p5()
                                    .child(
                                        div()
                                            .size(px(36.0))
                                            .rounded(px(8.0))
                                            .bg(ft_color.opacity(0.12))
                                            .border_1()
                                            .border_color(ft_color.opacity(0.28))
                                            .flex()
                                            .items_center()
                                            .justify_center()
                                            .flex_shrink_0()
                                            .child(ui_icon(ft_icon, 17.0, ft_color)),
                                    )
                                    .child(
                                        v_flex()
                                            .flex_1()
                                            .min_w_0()
                                            .gap_0p5()
                                            .child(
                                                div()
                                                    .text_sm()
                                                    .font_weight(FontWeight::SEMIBOLD)
                                                    .truncate()
                                                    .child(snap.filename.clone()),
                                            )
                                            .child(
                                                div()
                                                    .text_xs()
                                                    .text_color(muted)
                                                    .truncate()
                                                    .child(snap.url.clone()),
                                            ),
                                    ),
                            )
                            .child(
                                h_flex()
                                    .gap_1p5()
                                    .items_center()
                                    .flex_shrink_0()
                                    .child(
                                        Button::new("dlg-copy-url")
                                            .ghost()
                                            .xsmall()
                                            .icon(btn_icon(if copied_now {
                                                ICON_CHECK
                                            } else {
                                                ICON_COPY
                                            }))
                                            .tooltip(if copied_now { "Copied" } else { "Copy URL" })
                                            .on_click(cx.listener(move |this, _, _, cx| {
                                                cx.write_to_clipboard(ClipboardItem::new_string(
                                                    url_for_copy.clone(),
                                                ));
                                                this.copied_until =
                                                    Some(Instant::now() + Duration::from_secs(2));
                                                this.status_note =
                                                    Some("URL copied to clipboard".to_string());
                                                cx.notify();
                                            })),
                                    )
                                    .when_some(
                                        snap.server_info.as_ref().and_then(|info| {
                                            info.compact_badge().map(|badge| {
                                                let rtt_dot = match info.effective_rtt_ms() {
                                                    Some(ms) if ms < 60 => hex(0x2EA067),
                                                    Some(ms) if ms <= 180 => hex(0xD9822B),
                                                    Some(_) => hex(0xE05A52),
                                                    None => muted,
                                                };
                                                let has_loc = info.location_label().is_some();
                                                (badge, rtt_dot, has_loc)
                                            })
                                        }),
                                        |row, (badge, rtt_dot, has_loc)| {
                                            row.child(
                                                h_flex()
                                                    .px_2()
                                                    .py_1()
                                                    .rounded_md()
                                                    .bg(card_bg)
                                                    .border_1()
                                                    .border_color(border_col)
                                                    .items_center()
                                                    .gap_1p5()
                                                    .child(
                                                        div()
                                                            .size(px(6.0))
                                                            .rounded_full()
                                                            .bg(rtt_dot),
                                                    )
                                                    .when(has_loc, |pill| {
                                                        pill.child(ui_icon(ICON_GLOBE, 11.0, muted))
                                                    })
                                                    .child(
                                                        div()
                                                            .text_xs()
                                                            .text_color(fg.opacity(0.88))
                                                            .child(badge),
                                                    ),
                                            )
                                        },
                                    )
                                    .when(is_torrent, |row| {
                                        row.child(
                                            div()
                                                .px_2()
                                                .py_1()
                                                .rounded_md()
                                                .bg(torrent_accent.opacity(0.14))
                                                .border_1()
                                                .border_color(torrent_accent.opacity(0.32))
                                                .text_xs()
                                                .font_weight(FontWeight::SEMIBOLD)
                                                .text_color(torrent_accent)
                                                .child("TORRENT"),
                                        )
                                    })
                                    .when(is_ytdl, |row| {
                                        row.child(
                                            div()
                                                .px_2()
                                                .py_0p5()
                                                .rounded_sm()
                                                .bg(ytdl_accent.opacity(0.14))
                                                .border_1()
                                                .border_color(ytdl_accent.opacity(0.32))
                                                .text_xs()
                                                .font_weight(FontWeight::SEMIBOLD)
                                                .text_color(ytdl_accent)
                                                .child("YTDL"),
                                        )
                                    })
                                    .child(
                                        h_flex()
                                            .px_2p5()
                                            .py_1()
                                            .rounded_md()
                                            .bg(status_color.opacity(0.12))
                                            .border_1()
                                            .border_color(status_color.opacity(0.28))
                                            .items_center()
                                            .gap_1p5()
                                            .child(div().size(px(6.0)).rounded_full().bg(status_color))
                                            .child(
                                                div()
                                                    .text_xs()
                                                    .font_weight(FontWeight::MEDIUM)
                                                    .text_color(status_color)
                                                    .child(status_pill_label),
                                            ),
                                    ),
                            ),
                    )
                    // 4-Card KPI Strip
                    .child(metric_strip)
                    // Unified Progress & Segment Map Card
                    .child(
                        v_flex()
                            .bg(card_bg)
                            .border_1()
                            .border_color(border_col)
                            .rounded(px(8.0))
                            .px_3()
                            .py_2p5()
                            .gap_2()
                            .child(
                                h_flex()
                                    .justify_between()
                                    .items_center()
                                    .text_xs()
                                    .child(
                                        div()
                                            .font_weight(FontWeight::MEDIUM)
                                            .child(if is_torrent {
                                                "Piece Map"
                                            } else {
                                                "Progress"
                                            }),
                                    )
                                    .child(
                                        h_flex()
                                            .items_center()
                                            .gap_3()
                                            .when(!is_completed, |row| {
                                                if let Some(ref t) = snap.torrent {
                                                    row.child(
                                                        h_flex()
                                                            .items_center()
                                                            .gap_1()
                                                            .text_color(muted)
                                                            .child(
                                                                div()
                                                                    .size(px(6.0))
                                                                    .rounded_full()
                                                                    .bg(if is_seeding {
                                                                        torrent_accent
                                                                    } else {
                                                                        primary
                                                                    }),
                                                            )
                                                            .child(if t.total_pieces > 0 {
                                                                format!(
                                                                    "{} / {} pieces ({})",
                                                                    t.completed_pieces,
                                                                    t.total_pieces,
                                                                    format_bytes(t.piece_length as u64)
                                                                )
                                                            } else {
                                                                "Resolving metadata...".to_string()
                                                            }),
                                                    )
                                                } else {
                                                    row.child(
                                                        h_flex()
                                                            .items_center()
                                                            .gap_2p5()
                                                            .text_color(muted)
                                                            .child(
                                                                h_flex()
                                                                    .items_center()
                                                                    .gap_1()
                                                                    .child(
                                                                        div()
                                                                            .size(px(6.0))
                                                                            .rounded_full()
                                                                            .bg(primary),
                                                                    )
                                                                    .child("Done"),
                                                            )
                                                            .child(
                                                                h_flex()
                                                                    .items_center()
                                                                    .gap_1()
                                                                    .child(
                                                                        div()
                                                                            .size(px(6.0))
                                                                            .rounded_full()
                                                                            .bg(hex(0x58B4FF)),
                                                                    )
                                                                    .child("Active"),
                                                            )
                                                            .child(
                                                                h_flex()
                                                                    .items_center()
                                                                    .gap_1()
                                                                    .child(
                                                                        div()
                                                                            .size(px(6.0))
                                                                            .rounded_full()
                                                                            .bg(hex(0xE09B32)),
                                                                    )
                                                                    .child("Head"),
                                                            ),
                                                    )
                                                }
                                            })
                                            .child(
                                                div()
                                                    .font_family("Consolas")
                                                    .font_weight(FontWeight::SEMIBOLD)
                                                    .text_color(status_color)
                                                    .child(format!("{pct:.2}%")),
                                            ),
                                    ),
                            )
                            .child(segment_map_bar(&snap, px(10.0), dark)),
                    )
                    // Expanded chart + tabbed Workers/Limit/Details panel
                    .when_some(expanded_panel, |col, el| col.child(el))
                    // Error or note banner
                    .when_some(
                        match &snap.status {
                            DownloadStatus::Failed(err) => Some((err.clone(), true)),
                            _ => self.status_note.clone().map(|m| (m, false)),
                        },
                        |this, (msg, is_err)| {
                            let banner_col = if is_err { hex(0xDC4C46) } else { primary };
                            this.child(
                                div()
                                    .text_xs()
                                    .px_2p5()
                                    .py_1()
                                    .rounded_sm()
                                    .bg(banner_col.opacity(0.14))
                                    .text_color(banner_col)
                                    .truncate()
                                    .child(msg),
                            )
                        },
                    ),
            )
            // Crisp Footer Bar
            .child(
                h_flex()
                    .px_3p5()
                    .py_2()
                    .bg(sidebar_bg)
                    .border_t_1()
                    .border_color(border_col)
                    .justify_between()
                    .items_center()
                    .gap_2()
                    .child(
                        h_flex()
                            .gap_2p5()
                            .items_center()
                            .child(
                                Button::new("pd-toggle-compact")
                                    .ghost()
                                    .xsmall()
                                    .icon(btn_icon(if self.compact {
                                        ICON_CHEVRON_DOWN
                                    } else {
                                        ICON_CHEVRON_UP
                                    }))
                                    .label(if self.compact { "More" } else { "Less" })
                                    .on_click(cx.listener(|this, _, window, cx| {
                                        this.toggle_compact(window, cx);
                                    })),
                            )
                            .child(
                                Switch::new("auto-close-sw")
                                    .small()
                                    .checked(self.completion_action == CompletionAction::CloseWindow)
                                    .label("Auto-close")
                                    .on_click(cx.listener(|this, checked: &bool, _, cx| {
                                        this.completion_action = if *checked {
                                            CompletionAction::CloseWindow
                                        } else {
                                            CompletionAction::DoNothing
                                        };
                                        cx.notify();
                                    })),
                            ),
                    )
                    .child(
                        h_flex()
                            .gap_1p5()
                            .items_center()
                            .child(
                                Button::new("open-dir")
                                    .secondary()
                                    .small()
                                    .icon(btn_icon(ICON_FOLDER_OPEN))
                                    .label("Folder")
                                    .on_click(move |_, _, _| {
                                        let _ = open::that_detached(&dir_footer);
                                    }),
                            )
                            .when(is_completed || is_seeding, |this| {
                                let p1 = save_path.clone();
                                this.child(
                                    Button::new("open-file")
                                        .primary()
                                        .small()
                                        .icon(btn_icon(ICON_FILE))
                                        .label(if is_torrent { "Open" } else { "Open File" })
                                        .on_click(move |_, _, _| {
                                            let _ = open::that_detached(&p1);
                                        }),
                                )
                                .when(is_seeding, |row| {
                                    row.child(
                                        Button::new("stop-seeding-btn")
                                            .secondary()
                                            .small()
                                            .icon(btn_icon(ICON_PAUSE))
                                            .label("Stop Seeding")
                                            .on_click(cx.listener(|this, _, _, cx| {
                                                this.manager.stop_seeding(this.id);
                                                this.status_note = Some(
                                                    "Seeding stopped — marked Completed."
                                                        .to_string(),
                                                );
                                                cx.notify();
                                            })),
                                    )
                                })
                                .child(
                                    Button::new("close-done-btn")
                                        .secondary()
                                        .small()
                                        .label("Close")
                                        .on_click(|_, window, _| {
                                            window.remove_window();
                                        }),
                                )
                            })
                            .when(!is_completed && !is_seeding, |this| {
                                this.child(if is_active {
                                    Button::new("pause-btn")
                                        .secondary()
                                        .small()
                                        .icon(btn_icon(crate::ui::icons::ICON_PAUSE))
                                        .label("Pause")
                                        .on_click(cx.listener(|this, _, _, _| {
                                            this.manager.pause(this.id);
                                        }))
                                } else {
                                    Button::new("resume-btn")
                                        .primary()
                                        .small()
                                        .icon(btn_icon(crate::ui::icons::ICON_PLAY))
                                        .label("Resume")
                                        .on_click(cx.listener(|this, _, _, _| {
                                            this.manager.start_or_resume(this.id);
                                        }))
                                })
                                .child(
                                    Button::new("cancel-btn")
                                        .ghost()
                                        .small()
                                        .icon(btn_icon(ICON_CLOSE))
                                        .label("Cancel")
                                        .on_click(cx.listener(|this, _, window, _| {
                                            this.manager.cancel(this.id);
                                            window.remove_window();
                                        })),
                                )
                            }),
                    ),
            )
            .into_any_element()
    }
}

impl ProgressDialog {
    #[allow(clippy::too_many_arguments)]
    fn render_metric_strip(
        &self,
        snap: &DownloadSnapshot,
        pct: f32,
        total_str: &str,
        elapsed_secs: u64,
        effective_avg_bps: u64,
        card_bg: Hsla,
        border_col: Hsla,
        muted: Hsla,
        status_color: Hsla,
    ) -> AnyElement {
        let mode_str = if let (Some(d), Some(t)) = (snap.segments_done, snap.segments_total) {
            format!("Segs {d}/{t}")
        } else if snap.resumable {
            "Resumable".to_string()
        } else {
            "Single stream".to_string()
        };

        let eta_hero = if snap.status.is_active() {
            format_eta(self.disp_eta)
        } else if snap.status == DownloadStatus::Completed {
            "Done".to_string()
        } else if snap.status == DownloadStatus::Paused {
            "Paused".to_string()
        } else {
            "--:--".to_string()
        };

        let kpi_card = |label: &'static str, hero: String, hero_col: Option<Hsla>, sub: String| {
            let mut h_el = div()
                .text_size(px(16.0))
                .font_family("Consolas")
                .font_weight(FontWeight::SEMIBOLD)
                .truncate();
            if let Some(c) = hero_col {
                h_el = h_el.text_color(c);
            }
            v_flex()
                .flex_1()
                .min_w_0()
                .bg(card_bg)
                .border_1()
                .border_color(border_col)
                .rounded(px(8.0))
                .px_3()
                .py_2p5()
                .gap_0p5()
                .child(
                    div()
                        .text_xs()
                        .font_weight(FontWeight::MEDIUM)
                        .text_color(muted)
                        .child(label),
                )
                .child(h_el.child(hero))
                .child(
                    div()
                        .text_xs()
                        .font_family("Consolas")
                        .text_color(muted)
                        .truncate()
                        .child(sub),
                )
        };

        if let Some(ref t) = snap.torrent {
            let is_seeding = snap.status == DownloadStatus::Seeding;
            let is_done = snap.status == DownloadStatus::Completed;
            if is_done {
                return h_flex()
                    .gap_2()
                    .child(kpi_card(
                        "Avg Speed",
                        format_speed(effective_avg_bps),
                        None,
                        format!("Peak {}", format_speed(self.disp_peak_bps)),
                    ))
                    .child(kpi_card(
                        "File Size",
                        format_bytes(self.disp_downloaded),
                        Some(status_color),
                        format!("{} pieces", t.total_pieces),
                    ))
                    .child(kpi_card(
                        "Share Ratio",
                        format_ratio(t.share_ratio),
                        None,
                        format!("Uploaded {}", format_bytes(t.uploaded_bytes)),
                    ))
                    .child(kpi_card(
                        "Total Time",
                        format_eta(Some(elapsed_secs)),
                        None,
                        "Completed".to_string(),
                    ))
                    .into_any_element();
            }
            let speed_hero = if is_seeding {
                format!("↑ {}", format_speed(self.disp_upload_speed_bps))
            } else {
                format_speed(self.disp_speed_bps)
            };
            let speed_col = if is_seeding {
                Some(hex(0x1EA896))
            } else {
                None
            };
            let speed_sub = if is_seeding {
                format!("Uploaded {}", format_bytes(t.uploaded_bytes))
            } else {
                format!(
                    "↑ {} • {}",
                    format_speed(self.disp_upload_speed_bps),
                    format_bytes(t.uploaded_bytes)
                )
            };

            let (third_label, third_hero, third_sub) = if is_seeding || is_done {
                (
                    "Share Ratio",
                    format_ratio(t.share_ratio),
                    format!("Uploaded {}", format_bytes(t.uploaded_bytes)),
                )
            } else {
                (
                    "Time Left",
                    eta_hero,
                    format!(
                        "Ratio {} • {}",
                        format_ratio(t.share_ratio),
                        format_eta(Some(elapsed_secs))
                    ),
                )
            };

            let peers_sub = if t.seeders == 1 {
                "1 seeder".to_string()
            } else {
                format!("{} seeders", t.seeders)
            };

            return h_flex()
                .gap_2()
                .child(kpi_card("Speed", speed_hero, speed_col, speed_sub))
                .child(kpi_card(
                    "Transferred",
                    format!("{pct:.1}%"),
                    Some(status_color),
                    format!("{} / {}", format_bytes(self.disp_downloaded), total_str),
                ))
                .child(kpi_card(third_label, third_hero, None, third_sub))
                .child(kpi_card(
                    "Peers",
                    format!("{} / {}", t.peers_connected, t.peers_total),
                    None,
                    peers_sub,
                ))
                .into_any_element();
        }

        if snap.status == DownloadStatus::Completed {
            let (fourth_label, fourth_hero, fourth_col, fourth_sub) = match &snap.checksum_result {
                Some(ChecksumStatus::Verified { algorithm, .. }) => (
                    "Integrity",
                    "Verified".to_string(),
                    Some(status_color),
                    algorithm.clone(),
                ),
                Some(ChecksumStatus::Mismatch { algorithm, .. }) => (
                    "Integrity",
                    "Mismatch".to_string(),
                    Some(hex(0xDC4C46)),
                    algorithm.clone(),
                ),
                _ => {
                    if let Some(ms) = snap.server_info.as_ref().and_then(|s| s.rtt_ms) {
                        ("Server", format!("{ms} ms"), None, mode_str)
                    } else {
                        (
                            "Mode",
                            mode_str,
                            None,
                            format!("{} max conns", snap.max_connections),
                        )
                    }
                }
            };
            return h_flex()
                .gap_2()
                .child(kpi_card(
                    "Avg Speed",
                    format_speed(effective_avg_bps),
                    None,
                    format_bitrate(effective_avg_bps),
                ))
                .child(kpi_card(
                    "File Size",
                    format_bytes(self.disp_downloaded),
                    Some(status_color),
                    "100% complete".to_string(),
                ))
                .child(kpi_card(
                    "Total Time",
                    format_eta(Some(elapsed_secs)),
                    None,
                    "Completed".to_string(),
                ))
                .child(kpi_card(fourth_label, fourth_hero, fourth_col, fourth_sub))
                .into_any_element();
        }

        h_flex()
            .gap_2()
            .child(kpi_card(
                "Speed",
                format_speed(self.disp_speed_bps),
                None,
                format_bitrate(self.disp_speed_bps),
            ))
            .child(kpi_card(
                "Transferred",
                format!("{pct:.1}%"),
                Some(status_color),
                format!("{} / {}", format_bytes(self.disp_downloaded), total_str),
            ))
            .child(kpi_card(
                "Time Left",
                eta_hero,
                None,
                format!("Elapsed {}", format_eta(Some(elapsed_secs))),
            ))
            .child(kpi_card(
                "Connections",
                format!("{} / {}", snap.active_connections, snap.target_connections),
                None,
                mode_str,
            ))
            .into_any_element()
    }

    #[allow(clippy::too_many_arguments)]
    fn render_files_tab(
        &self,
        snap: &DownloadSnapshot,
        dark: bool,
        card_bg: Hsla,
        border_col: Hsla,
        fg: Hsla,
        muted: Hsla,
        primary: Hsla,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let theme = cx.theme();
        let track_bg = if dark { hex(0x2D313A) } else { hex(0xDCE1EA) };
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
        let current_selected: Vec<usize> = files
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
                let sel_snapshot = current_selected.clone();

                let rbg = if idx % 2 == 1 { list_even } else { list_bg };
                h_flex()
                    .id(SharedString::from(format!("pd-tf-{file_idx}")))
                    .h(px(28.0))
                    .px_3()
                    .bg(rbg)
                    .border_b_1()
                    .border_color(row_border)
                    .hover(move |h| h.bg(list_hover))
                    .items_center()
                    .text_xs()
                    .gap_2()
                    .when(multi_file, |r| {
                        r.cursor_pointer().on_click(cx.listener(move |this, _, _, cx| {
                            let mut next = sel_snapshot.clone();
                            if checked {
                                if next.len() <= 1 {
                                    this.status_note = Some(
                                        "At least one torrent file must remain selected."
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
                            match this.manager.update_torrent_files(this.id, next) {
                                Ok(()) => {
                                    this.status_note = Some("Updated torrent file selection.".to_string());
                                }
                                Err(e) => {
                                    this.status_note = Some(format!("File selection error: {e}"));
                                }
                            }
                            cx.notify();
                        }))
                    })
                    .child(
                        div()
                            .size(px(13.0))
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
                            .w(px(106.0))
                            .items_center()
                            .gap_1p5()
                            .child(
                                div()
                                    .flex_1()
                                    .h(px(4.0))
                                    .rounded_full()
                                    .bg(track_bg)
                                    .overflow_hidden()
                                    .child(
                                        div()
                                            .h_full()
                                            .w(relative(fpct / 100.0))
                                            .bg(bar_col),
                                    ),
                            )
                            .child(
                                div()
                                    .w(px(32.0))
                                    .font_family("Consolas")
                                    .text_color(muted)
                                    .text_right()
                                    .child(format!("{fpct:.0}%")),
                            ),
                    )
                    .child(
                        div()
                            .w(px(132.0))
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

        let body: AnyElement = if rows.is_empty() {
            v_flex()
                .flex_1()
                .min_h_0()
                .items_center()
                .justify_center()
                .gap_1p5()
                .px_4()
                .child(ui_icon(ICON_FILE, 20.0, muted.opacity(0.75)))
                .child(
                    div()
                        .text_xs()
                        .font_weight(FontWeight::SEMIBOLD)
                        .child("Waiting for torrent metadata..."),
                )
                .child(
                    div()
                        .text_xs()
                        .text_color(muted)
                        .child("File list and per-file progress will appear once peers send metadata."),
                )
                .into_any_element()
        } else {
            div()
                .id("pd-files-scroll")
                .flex_1()
                .min_h_0()
                .overflow_y_scrollbar()
                .child(v_flex().children(rows))
                .into_any_element()
        };

        div()
            .id("pd-files-x-scroll")
            .flex_1()
            .min_w_0()
            .min_h_0()
            .overflow_x_scrollbar()
            .child(
                v_flex()
                    .w_full()
                    .min_w(px(460.0))
                    .h_full()
                    .child(
                        h_flex()
                            .h(px(26.0))
                            .px_3()
                            .bg(table_head_bg)
                            .border_b_1()
                            .border_color(border_col)
                            .items_center()
                            .gap_2()
                            .text_xs()
                            .font_weight(FontWeight::MEDIUM)
                            .text_color(muted)
                            .child(div().flex_1().child("File"))
                            .child(div().w(px(106.0)).flex_shrink_0().child("Progress"))
                            .child(div().w(px(132.0)).flex_shrink_0().text_right().child("Size")),
                    )
                    .child(body),
            )
            .into_any_element()
    }

    fn render_peers_tab(
        &self,
        snap: &DownloadSnapshot,
        border_col: Hsla,
        fg: Hsla,
        muted: Hsla,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let theme = cx.theme();
        let list_bg = theme.colors.list;
        let list_even = theme.colors.list_even;
        let list_hover = theme.list_hover;
        let row_border = theme.table_row_border;
        let table_head_bg = theme.table_head;
        let torrent_accent = hex(0x1EA896);
        let err_red = hex(0xDC4C46);
        let peers: &[TorrentPeerInfo] = snap
            .torrent
            .as_ref()
            .map(|t| t.peers.as_slice())
            .unwrap_or(&[]);

        let rows: Vec<_> = peers
            .iter()
            .enumerate()
            .map(|(idx, p)| {
                let (state_lbl, state_col) = peer_state_style(&p.state, muted);
                let transport_tag = p.transport.as_deref().map(format_peer_transport);
                let client_label = p
                    .client_name
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);

                let (speed_str, speed_col) = if p.down_speed_bps > 0 {
                    (format_speed(p.down_speed_bps), fg)
                } else if p.up_speed_bps > 0 {
                    (format!("↑ {}", format_speed(p.up_speed_bps)), torrent_accent)
                } else {
                    ("—".to_string(), muted)
                };

                let downloaded_str = if p.fetched_bytes > 0 {
                    format_bytes(p.fetched_bytes)
                } else {
                    "—".to_string()
                };
                let rbg = if idx % 2 == 1 { list_even } else { list_bg };

                h_flex()
                    .h(px(28.0))
                    .px_3()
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
                                        .text_color(muted)
                                        .flex_shrink_0()
                                        .child(tag),
                                )
                            })
                            .when_some(client_label, |row, client| {
                                row.child(
                                    div()
                                        .flex_1()
                                        .min_w_0()
                                        .text_color(muted)
                                        .truncate()
                                        .child(client),
                                )
                            }),
                    )
                    .child(
                        h_flex()
                            .w(px(78.0))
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
                            .text_color(speed_col)
                            .text_right()
                            .truncate()
                            .child(speed_str),
                    )
                    .child(
                        div()
                            .w(px(80.0))
                            .flex_shrink_0()
                            .font_family("Consolas")
                            .text_color(if p.fetched_bytes > 0 { fg } else { muted })
                            .text_right()
                            .truncate()
                            .child(downloaded_str),
                    )
                    .child(
                        h_flex()
                            .w(px(72.0))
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

        let body: AnyElement = if rows.is_empty() {
            let (empty_icon, empty_title, empty_sub) = match &snap.status {
                DownloadStatus::Paused => (
                    ICON_PAUSE,
                    "Download paused",
                    "Click Resume below to reconnect to torrent swarm peers.",
                ),
                DownloadStatus::Completed => (
                    ICON_CHECK_CHECK,
                    "Transfer complete",
                    "Torrent finished and disconnected from the swarm.",
                ),
                DownloadStatus::Failed(_) => (
                    ICON_TRIANGLE_ALERT,
                    "Download stopped",
                    "Click Resume below to retry connecting to trackers and DHT.",
                ),
                _ => (
                    ICON_GLOBE,
                    "Connecting to swarm peers...",
                    "Live peers from trackers and DHT will appear here as connections establish.",
                ),
            };
            v_flex()
                .flex_1()
                .min_h_0()
                .items_center()
                .justify_center()
                .gap_1p5()
                .px_4()
                .child(ui_icon(empty_icon, 20.0, muted.opacity(0.75)))
                .child(
                    div()
                        .text_xs()
                        .font_weight(FontWeight::SEMIBOLD)
                        .child(empty_title),
                )
                .child(div().text_xs().text_color(muted).child(empty_sub))
                .into_any_element()
        } else {
            div()
                .id("pd-peers-scroll")
                .flex_1()
                .min_h_0()
                .overflow_y_scrollbar()
                .child(v_flex().children(rows))
                .into_any_element()
        };

        div()
            .id("pd-peers-x-scroll")
            .flex_1()
            .min_w_0()
            .min_h_0()
            .overflow_x_scrollbar()
            .child(
                v_flex()
                    .w_full()
                    .min_w(px(530.0))
                    .h_full()
                    .child(
                        h_flex()
                            .h(px(26.0))
                            .px_3()
                            .bg(table_head_bg)
                            .border_b_1()
                            .border_color(border_col)
                            .items_center()
                            .gap_2()
                            .text_xs()
                            .font_weight(FontWeight::MEDIUM)
                            .text_color(muted)
                            .child(div().flex_1().child("Peer"))
                            .child(div().w(px(78.0)).flex_shrink_0().child("State"))
                            .child(div().w(px(84.0)).flex_shrink_0().text_right().child("Speed"))
                            .child(div().w(px(80.0)).flex_shrink_0().text_right().child("Downloaded"))
                            .child(div().w(px(72.0)).flex_shrink_0().text_right().child("Conns / Err")),
                    )
                    .child(body),
            )
            .into_any_element()
    }

    #[allow(clippy::too_many_arguments)]
    fn render_workers_tab(
        &self,
        snap: &DownloadSnapshot,
        dark: bool,
        border_col: Hsla,
        fg: Hsla,
        muted: Hsla,
        primary: Hsla,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let theme = cx.theme();
        let list_bg = theme.colors.list;
        let list_even = theme.colors.list_even;
        let list_hover = theme.list_hover;
        let row_border = theme.table_row_border;
        let table_head_bg = theme.table_head;
        let track_bg = if dark { hex(0x2D313A) } else { hex(0xDCE1EA) };

        let rows: Vec<_> = snap
            .workers
            .iter()
            .enumerate()
            .map(|(idx, w)| {
                let seg_pct = if w.end > w.start {
                    (((w.current.saturating_sub(w.start)) as f64 / (w.end - w.start) as f64)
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
                let w_speed = self
                    .disp_worker_speeds
                    .iter()
                    .find(|(id, _)| *id == w.id)
                    .map(|(_, v)| *v)
                    .unwrap_or(w.speed_bps);

                let rbg = if idx % 2 == 1 { list_even } else { list_bg };
                h_flex()
                    .h(px(28.0))
                    .px_3()
                    .bg(rbg)
                    .border_b_1()
                    .border_color(row_border)
                    .hover(move |h| h.bg(list_hover))
                    .items_center()
                    .text_xs()
                    .gap_2()
                    .child(
                        h_flex()
                            .items_center()
                            .gap_1p5()
                            .w(px(42.0))
                            .flex_shrink_0()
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
                            .w(px(100.0))
                            .flex_shrink_0()
                            .items_center()
                            .gap_1p5()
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
                                    .w(px(32.0))
                                    .font_family("Consolas")
                                    .text_color(muted)
                                    .text_right()
                                    .child(format!("{seg_pct:.0}%")),
                            ),
                    )
                    .child(
                        h_flex()
                            .w(px(86.0))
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
                            .w(px(144.0))
                            .flex_shrink_0()
                            .font_family("Consolas")
                            .text_color(if w_speed > 0 { fg } else { muted })
                            .text_right()
                            .truncate()
                            .child(format_speed_dual(w_speed)),
                    )
            })
            .collect();

        let empty = rows.is_empty();
        let body: AnyElement = if empty {
            let (empty_icon, empty_title, empty_sub) = match &snap.status {
                DownloadStatus::Paused => (
                    ICON_PAUSE,
                    "Download paused",
                    "Click Resume below to reconnect and continue from saved ranges.",
                ),
                DownloadStatus::Completed => (
                    ICON_CHECK_CHECK,
                    "Transfer complete",
                    "Download complete. File is ready to open.",
                ),
                DownloadStatus::Failed(_) => (
                    ICON_TRIANGLE_ALERT,
                    "Download stopped",
                    "Click Resume below to retry connecting to the server.",
                ),
                _ => (
                    ICON_ACTIVITY,
                    "Waiting for socket workers...",
                    "Connections will appear here as soon as byte ranges are assigned.",
                ),
            };
            v_flex()
                .flex_1()
                .min_h_0()
                .items_center()
                .justify_center()
                .gap_1p5()
                .px_4()
                .child(ui_icon(empty_icon, 20.0, muted.opacity(0.75)))
                .child(
                    div()
                        .text_xs()
                        .font_weight(FontWeight::SEMIBOLD)
                        .child(empty_title),
                )
                .child(div().text_xs().text_color(muted).child(empty_sub))
                .into_any_element()
        } else {
            div()
                .id("workers-scroll")
                .flex_1()
                .min_h_0()
                .overflow_y_scrollbar()
                .child(v_flex().children(rows))
                .into_any_element()
        };

        div()
            .id("pd-workers-x-scroll")
            .flex_1()
            .min_w_0()
            .min_h_0()
            .overflow_x_scrollbar()
            .child(
                v_flex()
                    .w_full()
                    .min_w(px(588.0))
                    .h_full()
                    .child(
                        h_flex()
                            .h(px(26.0))
                            .px_3()
                            .bg(table_head_bg)
                            .border_b_1()
                            .border_color(border_col)
                            .items_center()
                            .gap_2()
                            .text_xs()
                            .font_weight(FontWeight::MEDIUM)
                            .text_color(muted)
                            .child(div().w(px(42.0)).flex_shrink_0().child("#"))
                            .child(div().flex_1().child("Range"))
                            .child(div().w(px(100.0)).flex_shrink_0().child("Done"))
                            .child(div().w(px(86.0)).flex_shrink_0().child("State"))
                            .child(div().w(px(144.0)).flex_shrink_0().text_right().child("Speed")),
                    )
                    .child(body),
            )
            .into_any_element()
    }

    fn render_speed_limit_tab(
        &self,
        snap: &DownloadSnapshot,
        muted: Hsla,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let cur_kbps = snap.speed_limit_bps.map(|b| b / 1024).unwrap_or(0);
        let presets: Vec<_> = [
            (0u64, "Unlimited"),
            (1024, "1 MB/s"),
            (2048, "2 MB/s"),
            (5120, "5 MB/s"),
            (10240, "10 MB/s"),
            (25600, "25 MB/s"),
        ]
        .into_iter()
        .map(|(kbps, lbl)| {
            Button::new(SharedString::from(format!("pd-lim-{kbps}")))
                .small()
                .with_variant(if cur_kbps == kbps {
                    ButtonVariant::Primary
                } else {
                    ButtonVariant::Secondary
                })
                .label(lbl)
                .on_click(cx.listener(move |this, _, window, cx| {
                    this.apply_limit_kbps(kbps, window, cx);
                }))
        })
        .collect();

        v_flex()
            .flex_1()
            .p_3()
            .gap_3()
            .child(
                div()
                    .text_xs()
                    .text_color(muted)
                    .child("Throttle this download without affecting other active transfers."),
            )
            .child(h_flex().gap_1p5().flex_wrap().children(presets))
            .child(
                h_flex()
                    .gap_2()
                    .items_center()
                    .child(div().text_xs().text_color(muted).child("Custom (KB/s):"))
                    .child(div().w(px(120.0)).child(Input::new(&self.limit_input).xsmall()))
                    .child(
                        Button::new("apply-limit")
                            .secondary()
                            .xsmall()
                            .label("Apply")
                            .on_click(cx.listener(|this, _, window, cx| {
                                let raw = this.limit_input.read(cx).value();
                                let kbps = raw.trim().parse::<u64>().unwrap_or(0);
                                this.apply_limit_kbps(kbps, window, cx);
                            })),
                    ),
            )
            .into_any_element()
    }

    fn render_details_tab(
        &self,
        snap: &DownloadSnapshot,
        elapsed_secs: u64,
        muted: Hsla,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        let dir = snap.save_dir.clone();
        let comp_btns: Vec<_> = [
            CompletionAction::DoNothing,
            CompletionAction::CloseWindow,
            CompletionAction::OpenFolder,
            CompletionAction::OpenFile,
        ]
        .into_iter()
        .map(|act| {
            Button::new(SharedString::from(format!("comp-act-{:?}", act)))
                .xsmall()
                .with_variant(if self.completion_action == act {
                    ButtonVariant::Primary
                } else {
                    ButtonVariant::Secondary
                })
                .label(act.label())
                .on_click(cx.listener(move |this, _, _, cx| {
                    this.completion_action = act;
                    cx.notify();
                }))
        })
        .collect();

        let server_str = snap
            .server_info
            .as_ref()
            .and_then(|s| {
                let addr_part = match (&s.ip, s.is_ipv6) {
                    (Some(ip), Some(true)) => Some(format!("{ip} (IPv6)")),
                    (Some(ip), Some(false)) => Some(format!("{ip} (IPv4)")),
                    (Some(ip), None) => Some(ip.clone()),
                    (None, _) if s.http_ttfb_ms.is_some() => Some("Via proxy".to_string()),
                    (None, _) => None,
                };
                match (addr_part, s.cdn.as_deref()) {
                    (Some(a), Some(cdn)) => Some(format!("{a} • {cdn}")),
                    (Some(a), None) => Some(a),
                    (None, Some(cdn)) => Some(cdn.to_string()),
                    (None, None) => None,
                }
            })
            .unwrap_or_else(|| "—".to_string());
        let location_str = snap
            .server_info
            .as_ref()
            .and_then(|s| s.location_label())
            .unwrap_or_else(|| "—".to_string());
        let latency_str = snap
            .server_info
            .as_ref()
            .and_then(|s| s.format_rtt_detailed())
            .unwrap_or_else(|| "—".to_string());

        if let Some(ref t) = snap.torrent {
            let cur_override = t.seeding_policy_override;
            let policy_opts: Vec<(Option<SeedingPolicy>, &'static str)> = vec![
                (None, "Default"),
                (Some(SeedingPolicy::PauseOnComplete), "Auto-pause"),
                (Some(SeedingPolicy::KeepSeeding), "Keep seeding"),
                (Some(SeedingPolicy::SeedToRatio(1.0)), "Ratio 1.0"),
                (Some(SeedingPolicy::SeedToRatio(2.0)), "Ratio 2.0"),
            ];
            let policy_btns: Vec<_> = policy_opts
                .into_iter()
                .enumerate()
                .map(|(i, (pol, lbl))| {
                    let active = cur_override == pol;
                    Button::new(SharedString::from(format!("pd-seed-pol-{i}")))
                        .xsmall()
                        .with_variant(if active {
                            ButtonVariant::Primary
                        } else {
                            ButtonVariant::Secondary
                        })
                        .label(lbl)
                        .on_click(cx.listener(move |this, _, _, cx| {
                            this.manager.set_torrent_seeding_policy(this.id, pol);
                            this.status_note = Some(match pol {
                                Some(p) => format!("Seeding policy: {}", p.label()),
                                None => "Seeding policy: Global default".to_string(),
                            });
                            cx.notify();
                        }))
                })
                .collect();

            let hash_str = if t.info_hash.is_empty() {
                "Pending metadata".to_string()
            } else if t.is_private {
                format!("{} (Private)", t.info_hash)
            } else {
                t.info_hash.clone()
            };
            let pieces_str = if t.total_pieces > 0 {
                format!(
                    "{} / {} pieces ({})",
                    t.completed_pieces,
                    t.total_pieces,
                    format_bytes(t.piece_length as u64)
                )
            } else {
                "Pending metadata".to_string()
            };

            return div()
                .id("pd-details-scroll")
                .flex_1()
                .min_h_0()
                .overflow_y_scrollbar()
                .child(
                    v_flex()
                        .p_3()
                        .gap_2()
                        .child(
                            h_flex()
                                .gap_2()
                                .items_center()
                                .text_xs()
                                .child(div().w(px(86.0)).text_color(muted).child("Save to"))
                                .child(
                                    div()
                                        .flex_1()
                                        .min_w_0()
                                        .font_family("Consolas")
                                        .truncate()
                                        .child(snap.save_path.display().to_string()),
                                )
                                .child(
                                    Button::new("det-open-folder-inline")
                                        .ghost()
                                        .xsmall()
                                        .icon(btn_icon(ICON_FOLDER_OPEN))
                                        .tooltip("Open Destination Folder")
                                        .on_click(move |_, _, _| {
                                            let _ = open::that_detached(&dir);
                                        }),
                                ),
                        )
                        .child(detail_kv("Source", snap.url.clone(), muted))
                        .child(detail_kv("Info Hash", hash_str, muted))
                        .child(detail_kv("Disk I/O", format_speed(self.disp_disk_io_bps), muted))
                        .child(detail_kv(
                            "Swarm",
                            format!(
                                "{} connected / {} total peers • {} seeders",
                                t.peers_connected, t.peers_total, t.seeders
                            ),
                            muted,
                        ))
                        .child(detail_kv(
                            "Upload",
                            format!(
                                "↑ {} • {} uploaded • Ratio {}",
                                format_speed(self.disp_upload_speed_bps),
                                format_bytes(t.uploaded_bytes),
                                format_ratio(t.share_ratio)
                            ),
                            muted,
                        ))
                        .child(detail_kv(
                            "Pieces",
                            format!(
                                "{} • Elapsed {}",
                                pieces_str,
                                format_eta(Some(elapsed_secs))
                            ),
                            muted,
                        ))
                        .child(
                            h_flex()
                                .pt_1()
                                .gap_2()
                                .items_center()
                                .child(
                                    div()
                                        .w(px(86.0))
                                        .text_xs()
                                        .text_color(muted)
                                        .child("Seeding"),
                                )
                                .child(h_flex().gap_1p5().flex_wrap().children(policy_btns)),
                        )
                        .child(
                            h_flex()
                                .gap_2()
                                .items_center()
                                .child(
                                    div()
                                        .w(px(86.0))
                                        .text_xs()
                                        .text_color(muted)
                                        .child("On completion"),
                                )
                                .child(h_flex().gap_1p5().flex_wrap().children(comp_btns)),
                        ),
                )
                .into_any_element();
        }

        div()
            .id("pd-details-scroll")
            .flex_1()
            .min_h_0()
            .overflow_y_scrollbar()
            .child(
                v_flex()
                    .p_3()
                    .gap_2()
                    .child(
                        h_flex()
                            .gap_2()
                            .items_center()
                            .text_xs()
                            .child(div().w(px(86.0)).text_color(muted).child("Save to"))
                            .child(
                                div()
                                    .flex_1()
                                    .min_w_0()
                                    .font_family("Consolas")
                                    .truncate()
                                    .child(snap.save_path.display().to_string()),
                            )
                            .child(
                                Button::new("det-open-folder-inline")
                                    .ghost()
                                    .xsmall()
                                    .icon(btn_icon(ICON_FOLDER_OPEN))
                                    .tooltip("Open Destination Folder")
                                    .on_click(move |_, _, _| {
                                        let _ = open::that_detached(&dir);
                                    }),
                            ),
                    )
                    .child(detail_kv("Source URL", snap.url.clone(), muted))
                    .child(detail_kv("Server", server_str, muted))
                    .child(detail_kv("Location", location_str, muted))
                    .child(detail_kv("Latency", latency_str, muted))
                    .child(detail_kv("Disk I/O", format_speed(self.disp_disk_io_bps), muted))
                    .child(detail_kv(
                        "Engine",
                        format!(
                            "{:?} • {} max conns • {} • Elapsed {}",
                            snap.kind,
                            snap.max_connections,
                            if snap.resumable { "Resumable" } else { "Single stream" },
                            format_eta(Some(elapsed_secs))
                        ),
                        muted,
                    ))
                    .child(
                        h_flex()
                            .pt_1()
                            .gap_2()
                            .items_center()
                            .child(div().w(px(86.0)).text_xs().text_color(muted).child("On completion"))
                            .child(h_flex().gap_1p5().flex_wrap().children(comp_btns)),
                    ),
            )
            .into_any_element()
    }
}

pub(crate) fn peer_state_style(state: &str, muted: Hsla) -> (&'static str, Hsla) {
    if state.eq_ignore_ascii_case("live") {
        ("Live", hex(0x2EA067))
    } else if state.eq_ignore_ascii_case("connecting") {
        ("Connecting", hex(0xD9822B))
    } else if state.eq_ignore_ascii_case("queued") {
        ("Queued", muted)
    } else if state.eq_ignore_ascii_case("dead") {
        ("Dead", hex(0xDC4C46))
    } else if state.eq_ignore_ascii_case("not needed") {
        ("Not needed", muted.opacity(0.75))
    } else {
        ("Idle", muted)
    }
}

pub(crate) fn format_peer_transport(transport: &str) -> String {
    if transport.eq_ignore_ascii_case("tcp") {
        "TCP".to_string()
    } else if transport.eq_ignore_ascii_case("utp") {
        "uTP".to_string()
    } else if transport.eq_ignore_ascii_case("socks") {
        "SOCKS".to_string()
    } else {
        transport.to_uppercase()
    }
}

fn detail_kv(label: &'static str, value: String, muted: Hsla) -> impl IntoElement {
    h_flex()
        .gap_2()
        .items_center()
        .text_xs()
        .child(div().w(px(86.0)).text_color(muted).child(label))
        .child(
            div()
                .flex_1()
                .min_w_0()
                .font_family("Consolas")
                .truncate()
                .child(value),
        )
}
