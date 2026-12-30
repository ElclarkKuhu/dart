use crate::platform::{
    bring_window_to_front_once, is_auto_start_enabled, is_ffmpeg_available,
    is_native_host_registered, register_native_host, set_auto_start_enabled,
};
use crate::ui::canvas_widgets::dart_brand_mark;
use crate::ui::format::format_bytes;
use crate::ui::icons::{
    ICON_CHECK, ICON_COPY, ICON_DOWNLOAD, ICON_EXTERNAL_LINK, ICON_FOLDER_OPEN, ICON_GAUGE,
    ICON_GLOBE, ICON_HARD_DRIVE, ICON_ROTATE_CW, ICON_SLIDERS, btn_icon, ui_icon,
};
use crate::ui::theme::{apply_native_theme, hex};
use crate::updater_state::{AppUpdater, UiUpdateStatus};
use dart_engine::updater::{current_build_summary, current_install_dir, is_install_dir_writable};
use dart_engine::{
    DownloadManager, EngineSettings, SeedingPolicy, UpdateChannel, UserAgentMode, default_data_dir,
};
use gpui_kit::component::Disableable as _;
use gpui_kit::component::button::{Button, ButtonVariant, ButtonVariants as _};
use gpui_kit::component::input::{Input, InputState};
use gpui_kit::component::scroll::ScrollableElement as _;
use gpui_kit::component::switch::Switch;
use gpui_kit::component::{ActiveTheme as _, Sizable as _, h_flex, v_flex};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use parking_lot::Mutex;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SettingsSection {
    General,
    Engine,
    Torrents,
    Network,
    System,
    Updates,
}

impl SettingsSection {
    fn label(&self) -> &'static str {
        match self {
            Self::General => "General",
            Self::Engine => "Engine & Speed",
            Self::Torrents => "BitTorrent",
            Self::Network => "Network & Proxy",
            Self::System => "System & Browser",
            Self::Updates => "Updates",
        }
    }

    fn icon(&self) -> &'static str {
        match self {
            Self::General => ICON_SLIDERS,
            Self::Engine => ICON_GAUGE,
            Self::Torrents => ICON_GLOBE,
            Self::Network => ICON_GLOBE,
            Self::System => ICON_HARD_DRIVE,
            Self::Updates => ICON_ROTATE_CW,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum SeedingMode {
    PauseOnComplete,
    KeepSeeding,
    SeedToRatio,
}

impl SeedingMode {
    fn from_policy(policy: SeedingPolicy) -> (Self, f64) {
        match policy {
            SeedingPolicy::PauseOnComplete => (Self::PauseOnComplete, 1.5),
            SeedingPolicy::KeepSeeding => (Self::KeepSeeding, 1.5),
            SeedingPolicy::SeedToRatio(r) => (Self::SeedToRatio, if r > 0.0 { r } else { 1.0 }),
        }
    }

    fn label(&self) -> &'static str {
        match self {
            Self::PauseOnComplete => "Auto-pause on complete",
            Self::KeepSeeding => "Keep seeding",
            Self::SeedToRatio => "Seed to ratio",
        }
    }
}

static SETTINGS_WIN: OnceLock<Mutex<Option<(AnyWindowHandle, Entity<SettingsWindow>)>>> =
    OnceLock::new();

fn settings_slot() -> &'static Mutex<Option<(AnyWindowHandle, Entity<SettingsWindow>)>> {
    SETTINGS_WIN.get_or_init(|| Mutex::new(None))
}

pub fn open_settings_window(
    manager: Arc<DownloadManager>,
    rt: tokio::runtime::Handle,
    updater: Arc<AppUpdater>,
    section: SettingsSection,
    cx: &mut App,
) {
    let existing = settings_slot().lock().clone();
    if let Some((handle, entity)) = existing {
        let updated = handle.update(cx, |_, window, cx| {
            entity.update(cx, |win, cx| {
                win.section = section;
                win.refresh_system_status(cx);
                cx.notify();
            });
            window.activate_window();
            bring_window_to_front_once(window);
        });
        if updated.is_ok() {
            return;
        }
        *settings_slot().lock() = None;
    }

    let opts = WindowOptions {
        window_bounds: Some(WindowBounds::Windowed(Bounds::centered(
            None,
            size(px(740.0), px(540.0)),
            cx,
        ))),
        window_min_size: Some(size(px(640.0), px(460.0))),
        titlebar: Some(TitlebarOptions {
            title: Some("Settings - Dart".into()),
            ..Default::default()
        }),
        focus: true,
        show: true,
        ..Default::default()
    };

    if let Ok((handle, entity)) = gpui_kit::open_window(opts, cx, move |window, cx| {
        window.defer(cx, |window, _| {
            bring_window_to_front_once(window);
        });
        cx.new(|cx| SettingsWindow::new(manager, rt, updater, section, window, cx))
    }) {
        *settings_slot().lock() = Some((handle, entity));
    }
}

pub struct SettingsWindow {
    manager: Arc<DownloadManager>,
    rt: tokio::runtime::Handle,
    updater: Arc<AppUpdater>,
    last_updater_rev: u64,
    section: SettingsSection,

    dir_input: Entity<InputState>,
    concurrent_input: Entity<InputState>,
    conns_input: Entity<InputState>,
    global_limit_input: Entity<InputState>,
    http_write_cache_input: Entity<InputState>,
    retries_input: Entity<InputState>,
    proxy_input: Entity<InputState>,
    timeout_input: Entity<InputState>,
    ext_id_input: Entity<InputState>,
    torrent_dl_limit_input: Entity<InputState>,
    torrent_ul_limit_input: Entity<InputState>,
    torrent_ratio_input: Entity<InputState>,
    torrent_port_input: Entity<InputState>,
    torrent_write_cache_input: Entity<InputState>,
    torrent_max_peers_input: Entity<InputState>,
    ytdl_path_input: Entity<InputState>,
    ytdl_default_format: String,
    ytdl_cookies_browser: String,
    ytdl_embed_metadata: bool,
    ytdl_ok: bool,
    ytdl_version: Option<String>,
    ytdl_installing: bool,
    ytdl_install_msg: Option<String>,

    auto_open: bool,
    auto_close: bool,
    minimize_tray: bool,
    confirm_delete: bool,
    overwrite: bool,
    dual_stack: bool,
    auto_verify: bool,
    auto_start: bool,
    auto_check_updates: bool,
    update_channel: UpdateChannel,
    ua_mode: UserAgentMode,
    dark_mode: bool,
    torrent_seeding_mode: SeedingMode,
    torrent_enable_dht: bool,
    torrent_enable_utp: bool,
    torrent_enable_upnp: bool,

    native_host_ok: bool,
    ffmpeg_ok: bool,
    note: Option<String>,
}

impl SettingsWindow {
    pub fn new(
        manager: Arc<DownloadManager>,
        rt: tokio::runtime::Handle,
        updater: Arc<AppUpdater>,
        section: SettingsSection,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let s = manager.settings();

        let dir_input = cx.new(|cx| {
            InputState::new(window, cx)
                .default_value(s.default_save_dir.to_string_lossy().to_string())
        });
        let concurrent_input =
            cx.new(|cx| InputState::new(window, cx).default_value(s.max_concurrent_downloads.to_string()));
        let conns_input =
            cx.new(|cx| InputState::new(window, cx).default_value(s.default_max_connections.to_string()));
        let global_limit_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("0 = Unlimited")
                .default_value(
                    s.global_speed_limit_bps
                        .map(|b| (b / 1024).to_string())
                        .unwrap_or_else(|| "0".to_string()),
                )
        });
        let http_write_cache_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("0 = Off")
                .default_value(s.http_write_cache_mb.to_string())
        });
        let retries_input =
            cx.new(|cx| InputState::new(window, cx).default_value(s.max_retries_per_worker.to_string()));
        let proxy_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("http://127.0.0.1:7890 or socks5://127.0.0.1:1080 (blank = direct)")
                .default_value(s.proxy_url.clone().unwrap_or_default())
        });
        let timeout_input =
            cx.new(|cx| InputState::new(window, cx).default_value(s.connect_timeout_secs.to_string()));
        let ext_id_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("Additional Extension ID (optional)")
        });
        let (torrent_seeding_mode, init_ratio) = SeedingMode::from_policy(s.torrent_seeding_policy);
        let torrent_dl_limit_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("0 = Unlimited")
                .default_value(
                    s.torrent_download_limit_bps
                        .map(|b| (b / 1024).to_string())
                        .unwrap_or_else(|| "0".to_string()),
                )
        });
        let torrent_ul_limit_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("0 = Unlimited")
                .default_value(
                    s.torrent_upload_limit_bps
                        .map(|b| (b / 1024).to_string())
                        .unwrap_or_else(|| "0".to_string()),
                )
        });
        let torrent_ratio_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("e.g. 1.5")
                .default_value(format!("{init_ratio:.2}"))
        });
        let torrent_port_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("0 = Auto")
                .default_value(s.torrent_listen_port.to_string())
        });
        let torrent_write_cache_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("0 = Off")
                .default_value(s.torrent_write_cache_mb.to_string())
        });
        let torrent_max_peers_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("e.g. 200")
                .default_value(s.torrent_max_peers.to_string())
        });
        let ytdl_path_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("Auto-detect PATH or %LOCALAPPDATA%\\Dart\\bin\\yt-dlp.exe")
                .default_value(s.ytdl_path.clone().unwrap_or_default())
        });
        let ytdl_default_format = s
            .ytdl_default_format
            .clone()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| "best".to_string());
        let ytdl_cookies_browser = s
            .ytdl_cookies_from_browser
            .clone()
            .unwrap_or_default();
        let ytdl_ok = manager.ytdlp_path().is_some();
        if ytdl_ok {
            let mgr_status = Arc::clone(&manager);
            let rt_status = rt.clone();
            cx.spawn(async move |this, cx| {
                let res = rt_status.spawn(async move { mgr_status.ytdlp_status().await }).await;
                if let Ok((path, ver)) = res {
                    let _ = this.update(cx, |win, cx| {
                        win.ytdl_ok = path.is_some();
                        win.ytdl_version = ver;
                        cx.notify();
                    });
                }
            })
            .detach();
        }

        let last_updater_rev = updater.revision();
        cx.spawn(async move |this, cx| {
            loop {
                cx.background_executor().timer(Duration::from_millis(180)).await;
                let ok = this.update(cx, |win, cx| {
                    let rev = win.updater.revision();
                    if rev != win.last_updater_rev {
                        win.last_updater_rev = rev;
                        cx.notify();
                    }
                });
                if ok.is_err() {
                    break;
                }
            }
        })
        .detach();

        Self {
            manager,
            rt,
            updater,
            last_updater_rev,
            section,
            dir_input,
            concurrent_input,
            conns_input,
            global_limit_input,
            http_write_cache_input,
            retries_input,
            proxy_input,
            timeout_input,
            ext_id_input,
            torrent_dl_limit_input,
            torrent_ul_limit_input,
            torrent_ratio_input,
            torrent_port_input,
            torrent_write_cache_input,
            torrent_max_peers_input,
            ytdl_path_input,
            ytdl_default_format,
            ytdl_cookies_browser,
            ytdl_embed_metadata: s.ytdl_embed_metadata,
            ytdl_ok,
            ytdl_version: None,
            ytdl_installing: false,
            ytdl_install_msg: None,
            auto_open: s.auto_open_progress_dialog,
            auto_close: s.auto_close_progress_dialog,
            minimize_tray: s.minimize_to_tray,
            confirm_delete: s.confirm_delete_file,
            overwrite: s.overwrite_existing,
            dual_stack: s.enable_dual_stack,
            auto_verify: s.auto_verify_checksum,
            auto_start: is_auto_start_enabled(),
            auto_check_updates: s.auto_check_updates,
            update_channel: s.update_channel,
            ua_mode: s.user_agent_mode,
            dark_mode: s.dark_mode,
            torrent_seeding_mode,
            torrent_enable_dht: s.torrent_enable_dht,
            torrent_enable_utp: s.torrent_enable_utp,
            torrent_enable_upnp: s.torrent_enable_upnp,
            native_host_ok: is_native_host_registered(),
            ffmpeg_ok: is_ffmpeg_available(),
            note: None,
        }
    }

    fn refresh_system_status(&mut self, cx: &mut Context<Self>) {
        self.auto_start = is_auto_start_enabled();
        self.native_host_ok = is_native_host_registered();
        self.ffmpeg_ok = is_ffmpeg_available();
        self.ytdl_ok = self.manager.ytdlp_path().is_some();
        self.spawn_ytdlp_status_check(cx);
    }

    fn spawn_ytdlp_status_check(&mut self, cx: &mut Context<Self>) {
        if !self.ytdl_ok {
            self.ytdl_version = None;
            return;
        }
        let mgr = Arc::clone(&self.manager);
        let rt = self.rt.clone();
        cx.spawn(async move |this, cx| {
            let res = rt.spawn(async move { mgr.ytdlp_status().await }).await;
            if let Ok((path, ver)) = res {
                let _ = this.update(cx, |win, cx| {
                    win.ytdl_ok = path.is_some();
                    win.ytdl_version = ver;
                    cx.notify();
                });
            }
        })
        .detach();
    }

    fn load_from(&mut self, s: &EngineSettings, window: &mut Window, cx: &mut Context<Self>) {
        self.auto_open = s.auto_open_progress_dialog;
        self.auto_close = s.auto_close_progress_dialog;
        self.minimize_tray = s.minimize_to_tray;
        self.confirm_delete = s.confirm_delete_file;
        self.overwrite = s.overwrite_existing;
        self.dual_stack = s.enable_dual_stack;
        self.auto_verify = s.auto_verify_checksum;
        self.auto_check_updates = s.auto_check_updates;
        self.update_channel = s.update_channel;
        self.ua_mode = s.user_agent_mode;
        self.dark_mode = s.dark_mode;
        let (seed_mode, seed_ratio) = SeedingMode::from_policy(s.torrent_seeding_policy);
        self.torrent_seeding_mode = seed_mode;
        self.torrent_enable_dht = s.torrent_enable_dht;
        self.torrent_enable_utp = s.torrent_enable_utp;
        self.torrent_enable_upnp = s.torrent_enable_upnp;

        self.dir_input.update(cx, |st, cx| {
            st.set_value(s.default_save_dir.to_string_lossy().to_string(), window, cx)
        });
        self.concurrent_input.update(cx, |st, cx| {
            st.set_value(s.max_concurrent_downloads.to_string(), window, cx)
        });
        self.conns_input.update(cx, |st, cx| {
            st.set_value(s.default_max_connections.to_string(), window, cx)
        });
        self.global_limit_input.update(cx, |st, cx| {
            st.set_value(
                s.global_speed_limit_bps
                    .map(|b| (b / 1024).to_string())
                    .unwrap_or_else(|| "0".to_string()),
                window,
                cx,
            )
        });
        self.http_write_cache_input.update(cx, |st, cx| {
            st.set_value(s.http_write_cache_mb.to_string(), window, cx)
        });
        self.retries_input.update(cx, |st, cx| {
            st.set_value(s.max_retries_per_worker.to_string(), window, cx)
        });
        self.proxy_input.update(cx, |st, cx| {
            st.set_value(s.proxy_url.clone().unwrap_or_default(), window, cx)
        });
        self.timeout_input.update(cx, |st, cx| {
            st.set_value(s.connect_timeout_secs.to_string(), window, cx)
        });
        self.torrent_dl_limit_input.update(cx, |st, cx| {
            st.set_value(
                s.torrent_download_limit_bps
                    .map(|b| (b / 1024).to_string())
                    .unwrap_or_else(|| "0".to_string()),
                window,
                cx,
            )
        });
        self.torrent_ul_limit_input.update(cx, |st, cx| {
            st.set_value(
                s.torrent_upload_limit_bps
                    .map(|b| (b / 1024).to_string())
                    .unwrap_or_else(|| "0".to_string()),
                window,
                cx,
            )
        });
        self.torrent_ratio_input.update(cx, |st, cx| {
            st.set_value(format!("{seed_ratio:.2}"), window, cx)
        });
        self.torrent_port_input.update(cx, |st, cx| {
            st.set_value(s.torrent_listen_port.to_string(), window, cx)
        });
        self.torrent_write_cache_input.update(cx, |st, cx| {
            st.set_value(s.torrent_write_cache_mb.to_string(), window, cx)
        });
        self.torrent_max_peers_input.update(cx, |st, cx| {
            st.set_value(s.torrent_max_peers.to_string(), window, cx)
        });
        self.ytdl_path_input.update(cx, |st, cx| {
            st.set_value(s.ytdl_path.clone().unwrap_or_default(), window, cx)
        });
        self.ytdl_default_format = s
            .ytdl_default_format
            .clone()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| "best".to_string());
        self.ytdl_cookies_browser = s.ytdl_cookies_from_browser.clone().unwrap_or_default();
        self.ytdl_embed_metadata = s.ytdl_embed_metadata;
    }

    fn apply_and_save(&mut self, close_after: bool, window: &mut Window, cx: &mut Context<Self>) -> bool {
        let dir_str = self.dir_input.read(cx).value().trim().to_string();
        let default_save_dir = if dir_str.is_empty() {
            EngineSettings::default().default_save_dir
        } else {
            PathBuf::from(dir_str)
        };
        let max_concurrent_downloads = self
            .concurrent_input
            .read(cx)
            .value()
            .trim()
            .parse::<usize>()
            .unwrap_or(3)
            .clamp(1, 16);
        let default_max_connections = self
            .conns_input
            .read(cx)
            .value()
            .trim()
            .parse::<u8>()
            .unwrap_or(16)
            .clamp(1, 32);
        let global_kbps = self
            .global_limit_input
            .read(cx)
            .value()
            .trim()
            .parse::<u64>()
            .unwrap_or(0);
        let global_speed_limit_bps = if global_kbps == 0 {
            None
        } else {
            Some(global_kbps * 1024)
        };
        let http_write_cache_mb = self
            .http_write_cache_input
            .read(cx)
            .value()
            .trim()
            .parse::<u32>()
            .unwrap_or(64)
            .min(2048);
        let max_retries_per_worker = self
            .retries_input
            .read(cx)
            .value()
            .trim()
            .parse::<u32>()
            .unwrap_or(5)
            .clamp(1, 20);
        let connect_timeout_secs = self
            .timeout_input
            .read(cx)
            .value()
            .trim()
            .parse::<u64>()
            .unwrap_or(15)
            .clamp(5, 120);
        let proxy_url = Some(self.proxy_input.read(cx).value().trim().to_string())
            .filter(|s| !s.is_empty());
        let torrent_dl_kbps = self
            .torrent_dl_limit_input
            .read(cx)
            .value()
            .trim()
            .parse::<u64>()
            .unwrap_or(0);
        let torrent_download_limit_bps = if torrent_dl_kbps == 0 {
            None
        } else {
            Some(torrent_dl_kbps * 1024)
        };
        let torrent_ul_kbps = self
            .torrent_ul_limit_input
            .read(cx)
            .value()
            .trim()
            .parse::<u64>()
            .unwrap_or(0);
        let torrent_upload_limit_bps = if torrent_ul_kbps == 0 {
            None
        } else {
            Some(torrent_ul_kbps * 1024)
        };
        let torrent_seeding_policy = match self.torrent_seeding_mode {
            SeedingMode::PauseOnComplete => SeedingPolicy::PauseOnComplete,
            SeedingMode::KeepSeeding => SeedingPolicy::KeepSeeding,
            SeedingMode::SeedToRatio => {
                let raw_ratio = self
                    .torrent_ratio_input
                    .read(cx)
                    .value()
                    .trim()
                    .parse::<f64>()
                    .unwrap_or(1.5);
                let ratio = if raw_ratio.is_finite() {
                    raw_ratio.clamp(0.05, 100.0)
                } else {
                    1.5
                };
                SeedingPolicy::SeedToRatio(ratio)
            }
        };
        let torrent_listen_port = self
            .torrent_port_input
            .read(cx)
            .value()
            .trim()
            .parse::<u16>()
            .unwrap_or(0);
        let torrent_write_cache_mb = self
            .torrent_write_cache_input
            .read(cx)
            .value()
            .trim()
            .parse::<u32>()
            .unwrap_or(64)
            .min(1024);
        let torrent_max_peers = self
            .torrent_max_peers_input
            .read(cx)
            .value()
            .trim()
            .parse::<u32>()
            .unwrap_or(200)
            .clamp(16, 1000);

        if let Err(e) = set_auto_start_enabled(self.auto_start) {
            self.note = Some(format!("Startup registry error: {e}"));
        }

        let ytdl_path = Some(self.ytdl_path_input.read(cx).value().trim().to_string())
            .filter(|s| !s.is_empty());
        let ytdl_default_format = Some(self.ytdl_default_format.clone())
            .filter(|s| !s.trim().is_empty() && s != "best");
        let ytdl_cookies_from_browser = Some(self.ytdl_cookies_browser.clone())
            .filter(|s| !s.trim().is_empty());

        let new_settings = EngineSettings {
            default_save_dir,
            max_concurrent_downloads,
            default_max_connections,
            global_speed_limit_bps,
            auto_open_progress_dialog: self.auto_open,
            minimize_to_tray: self.minimize_tray,
            dark_mode: self.dark_mode,
            auto_close_progress_dialog: self.auto_close,
            confirm_delete_file: self.confirm_delete,
            enable_dual_stack: self.dual_stack,
            proxy_url,
            user_agent_mode: self.ua_mode,
            connect_timeout_secs,
            max_retries_per_worker,
            http_write_cache_mb,
            overwrite_existing: self.overwrite,
            auto_verify_checksum: self.auto_verify,
            auto_check_updates: self.auto_check_updates,
            update_channel: self.update_channel,
            torrent_seeding_policy,
            torrent_download_limit_bps,
            torrent_upload_limit_bps,
            torrent_enable_dht: self.torrent_enable_dht,
            torrent_enable_utp: self.torrent_enable_utp,
            torrent_listen_port,
            torrent_write_cache_mb,
            torrent_max_peers,
            torrent_enable_upnp: self.torrent_enable_upnp,
            ytdl_path,
            ytdl_default_format,
            ytdl_cookies_from_browser,
            ytdl_embed_metadata: self.ytdl_embed_metadata,
        };

        match self.manager.update_settings(new_settings) {
            Ok(()) => {
                apply_native_theme(self.dark_mode, cx);
                self.ytdl_ok = self.manager.ytdlp_path().is_some();
                self.ytdl_version = None;
                self.note = Some("Settings saved.".to_string());
                if close_after {
                    *settings_slot().lock() = None;
                    window.remove_window();
                } else {
                    self.spawn_ytdlp_status_check(cx);
                    cx.notify();
                }
                true
            }
            Err(e) => {
                self.note = Some(format!("Failed saving settings: {e}"));
                cx.notify();
                false
            }
        }
    }
}

impl Render for SettingsWindow {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let theme = cx.theme();
        let bg = theme.background;
        let sidebar_bg = theme.sidebar;
        let card_bg = theme.secondary;
        let border_col = theme.border;
        let muted = theme.muted_foreground;
        let fg = theme.foreground;
        let primary = theme.primary;
        let accent_bg = theme.list_active;

        let sections = [
            SettingsSection::General,
            SettingsSection::Engine,
            SettingsSection::Torrents,
            SettingsSection::Network,
            SettingsSection::System,
            SettingsSection::Updates,
        ];

        let nav_items: Vec<AnyElement> = sections
            .into_iter()
            .map(|sec| {
                let active = self.section == sec;
                div()
                    .id(SharedString::from(format!("set-nav-{:?}", sec)))
                    .h(px(32.0))
                    .px_2p5()
                    .rounded_md()
                    .cursor_pointer()
                    .relative()
                    .when(active, |d| d.bg(accent_bg))
                    .when(!active, |d| d.hover(|h| h.bg(theme.sidebar_accent)))
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.section = sec;
                        this.note = None;
                        cx.notify();
                    }))
                    .child(
                        h_flex()
                            .h_full()
                            .items_center()
                            .gap_2()
                            .when(active, |row| {
                                row.child(
                                    div()
                                        .w(px(3.0))
                                        .h(px(16.0))
                                        .rounded_full()
                                        .bg(primary),
                                )
                            })
                            .when(!active, |row| row.child(div().w(px(3.0))))
                            .child(ui_icon(
                                sec.icon(),
                                14.0,
                                if active { primary } else { muted },
                            ))
                            .child(
                                div()
                                    .text_sm()
                                    .font_weight(if active {
                                        FontWeight::SEMIBOLD
                                    } else {
                                        FontWeight::NORMAL
                                    })
                                    .child(sec.label()),
                            ),
                    )
                    .into_any_element()
            })
            .collect();

        let body = self.render_section_body(card_bg, border_col, muted, cx);

        v_flex()
            .size_full()
            .bg(bg)
            .text_color(fg)
            .child(
                h_flex()
                    .flex_1()
                    .min_h_0()
                    .child(
                        v_flex()
                            .w(px(192.0))
                            .h_full()
                            .bg(sidebar_bg)
                            .border_r_1()
                            .border_color(border_col)
                            .p_2p5()
                            .gap_1()
                            .children(nav_items),
                    )
                    .child(
                        div()
                            .id("settings-scroll-pane")
                            .flex_1()
                            .min_w_0()
                            .h_full()
                            .overflow_y_scrollbar()
                            .p_5()
                            .child(body),
                    ),
            )
            .child(
                h_flex()
                    .px_5()
                    .py_2p5()
                    .bg(sidebar_bg)
                    .border_t_1()
                    .border_color(border_col)
                    .justify_between()
                    .items_center()
                    .gap_3()
                    .child(
                        h_flex()
                            .gap_3()
                            .items_center()
                            .child(
                                Button::new("set-reset-def")
                                    .ghost()
                                    .small()
                                    .label("Reset All Defaults")
                                    .tooltip("Restore default settings across all sections")
                                    .on_click(cx.listener(|this, _, window, cx| {
                                        let def = EngineSettings::default();
                                        this.load_from(&def, window, cx);
                                        this.note =
                                            Some("Defaults loaded — click Save to apply.".into());
                                        cx.notify();
                                    })),
                            )
                            .when_some(self.note.clone(), |this, n| {
                                this.child(div().text_xs().text_color(primary).child(n))
                            }),
                    )
                    .child(
                        h_flex()
                            .gap_2()
                            .child(
                                Button::new("set-cancel-btn")
                                    .secondary()
                                    .small()
                                    .label("Cancel")
                                    .on_click(|_, window, _| {
                                        *settings_slot().lock() = None;
                                        window.remove_window();
                                    }),
                            )
                            .child(
                                Button::new("set-save-btn")
                                    .primary()
                                    .small()
                                    .icon(btn_icon(ICON_CHECK))
                                    .label("Save")
                                    .on_click(cx.listener(|this, _, window, cx| {
                                        this.apply_and_save(true, window, cx);
                                    })),
                            ),
                    ),
            )
    }
}

impl SettingsWindow {
    fn render_section_body(
        &self,
        card_bg: Hsla,
        border_col: Hsla,
        muted: Hsla,
        cx: &mut Context<Self>,
    ) -> AnyElement {
        match self.section {
            SettingsSection::General => v_flex()
                .gap_3()
                .child(section_heading("General", muted))
                .child(
                    v_flex()
                        .p_3()
                        .rounded_md()
                        .bg(card_bg)
                        .border_1()
                        .border_color(border_col)
                        .gap_2p5()
                        .child(
                            v_flex()
                                .gap_1p5()
                                .child(div().text_xs().font_weight(FontWeight::SEMIBOLD).child("Default Save Folder"))
                                .child(
                                    h_flex()
                                        .gap_2()
                                        .child(div().flex_1().child(Input::new(&self.dir_input).small()))
                                        .child(
                                            Button::new("set-browse-dir")
                                                .secondary()
                                                .small()
                                                .icon(btn_icon(ICON_FOLDER_OPEN))
                                                .label("Browse...")
                                                .on_click(cx.listener(|this, _, window, cx| {
                                                    if let Some(folder) =
                                                        rfd::FileDialog::new().pick_folder()
                                                    {
                                                        this.dir_input.update(cx, |st, cx| {
                                                            st.set_value(
                                                                folder.to_string_lossy().to_string(),
                                                                window,
                                                                cx,
                                                            )
                                                        });
                                                    }
                                                })),
                                        ),
                                ),
                        )
                        .child(div().h(px(1.0)).bg(border_col))
                        .child(
                            h_flex()
                                .justify_between()
                                .items_center()
                                .gap_3()
                                .child(
                                    v_flex()
                                        .gap_0p5()
                                        .child(div().text_xs().font_weight(FontWeight::SEMIBOLD).child("Appearance"))
                                        .child(div().text_xs().text_color(muted).child("Choose a dark or light interface theme")),
                                )
                                .child(
                                    h_flex()
                                        .gap_1p5()
                                        .child(
                                            Button::new("theme-dark-btn")
                                                .xsmall()
                                                .with_variant(if self.dark_mode {
                                                    ButtonVariant::Primary
                                                } else {
                                                    ButtonVariant::Secondary
                                                })
                                                .label("Dark")
                                                .on_click(cx.listener(|this, _, _, cx| {
                                                    this.dark_mode = true;
                                                    apply_native_theme(true, cx);
                                                    cx.notify();
                                                })),
                                        )
                                        .child(
                                            Button::new("theme-light-btn")
                                                .xsmall()
                                                .with_variant(if !self.dark_mode {
                                                    ButtonVariant::Primary
                                                } else {
                                                    ButtonVariant::Secondary
                                                })
                                                .label("Light")
                                                .on_click(cx.listener(|this, _, _, cx| {
                                                    this.dark_mode = false;
                                                    apply_native_theme(false, cx);
                                                    cx.notify();
                                                })),
                                        ),
                                ),
                        ),
                )
                .child(
                    v_flex()
                        .p_3()
                        .rounded_md()
                        .bg(card_bg)
                        .border_1()
                        .border_color(border_col)
                        .gap_2p5()
                        .child(setting_switch_item(
                            "sw-auto-open",
                            "Open progress window when a download starts",
                            "Automatically opens the pop-out transfer window",
                            self.auto_open,
                            muted,
                            cx.listener(|this, checked: &bool, _, cx| {
                                this.auto_open = *checked;
                                cx.notify();
                            }),
                        ))
                        .child(div().h(px(1.0)).bg(border_col))
                        .child(setting_switch_item(
                            "sw-auto-close",
                            "Close progress window when finished",
                            "Automatically dismisses the pop-out window on completion",
                            self.auto_close,
                            muted,
                            cx.listener(|this, checked: &bool, _, cx| {
                                this.auto_close = *checked;
                                cx.notify();
                            }),
                        )),
                )
                .child(
                    v_flex()
                        .p_3()
                        .rounded_md()
                        .bg(card_bg)
                        .border_1()
                        .border_color(border_col)
                        .gap_2p5()
                        .child(setting_switch_item(
                            "sw-overwrite",
                            "Overwrite existing files",
                            "Replace destination file instead of creating filename (1), (2), ...",
                            self.overwrite,
                            muted,
                            cx.listener(|this, checked: &bool, _, cx| {
                                this.overwrite = *checked;
                                cx.notify();
                            }),
                        ))
                        .child(div().h(px(1.0)).bg(border_col))
                        .child(setting_switch_item(
                            "sw-confirm-del",
                            "Confirm before deleting file from disk",
                            "Show a confirmation alert before permanently deleting files from disk",
                            self.confirm_delete,
                            muted,
                            cx.listener(|this, checked: &bool, _, cx| {
                                this.confirm_delete = *checked;
                                cx.notify();
                            }),
                        )),
                )
                .into_any_element(),

            SettingsSection::Engine => {
                let conc_cur = self
                    .concurrent_input
                    .read(cx)
                    .value()
                    .trim()
                    .parse::<usize>()
                    .unwrap_or(0);
                let conns_cur = self
                    .conns_input
                    .read(cx)
                    .value()
                    .trim()
                    .parse::<u8>()
                    .unwrap_or(0);
                let cap_cur = self
                    .global_limit_input
                    .read(cx)
                    .value()
                    .trim()
                    .parse::<u64>()
                    .unwrap_or(u64::MAX);
                let http_cache_cur = self
                    .http_write_cache_input
                    .read(cx)
                    .value()
                    .trim()
                    .parse::<u32>()
                    .unwrap_or(u32::MAX);

                let conc_presets: Vec<_> = [1usize, 2, 3, 5, 8]
                    .into_iter()
                    .map(|n| {
                        Button::new(SharedString::from(format!("s-conc-{n}")))
                            .xsmall()
                            .with_variant(if conc_cur == n {
                                ButtonVariant::Primary
                            } else {
                                ButtonVariant::Secondary
                            })
                            .label(n.to_string())
                            .on_click(cx.listener(move |this, _, window, cx| {
                                this.concurrent_input
                                    .update(cx, |st, cx| st.set_value(n.to_string(), window, cx));
                                cx.notify();
                            }))
                    })
                    .collect();

                let conns_presets: Vec<_> = [4u8, 8, 16, 24, 32]
                    .into_iter()
                    .map(|n| {
                        Button::new(SharedString::from(format!("s-conns-{n}")))
                            .xsmall()
                            .with_variant(if conns_cur == n {
                                ButtonVariant::Primary
                            } else {
                                ButtonVariant::Secondary
                            })
                            .label(n.to_string())
                            .on_click(cx.listener(move |this, _, window, cx| {
                                this.conns_input
                                    .update(cx, |st, cx| st.set_value(n.to_string(), window, cx));
                                cx.notify();
                            }))
                    })
                    .collect();

                let cap_presets: Vec<_> = [
                    (0u64, "Unlimited"),
                    (5120, "5 MB/s"),
                    (10240, "10 MB/s"),
                    (25600, "25 MB/s"),
                    (51200, "50 MB/s"),
                ]
                .into_iter()
                .map(|(kbps, lbl)| {
                    Button::new(SharedString::from(format!("s-cap-{kbps}")))
                        .xsmall()
                        .with_variant(if cap_cur == kbps {
                            ButtonVariant::Primary
                        } else {
                            ButtonVariant::Secondary
                        })
                        .label(lbl)
                        .on_click(cx.listener(move |this, _, window, cx| {
                            this.global_limit_input
                                .update(cx, |st, cx| st.set_value(kbps.to_string(), window, cx));
                            cx.notify();
                        }))
                })
                .collect();

                let http_cache_presets: Vec<_> = [
                    (0u32, "Off"),
                    (32, "32 MB"),
                    (64, "64 MB"),
                    (128, "128 MB"),
                    (256, "256 MB"),
                ]
                .into_iter()
                .map(|(mb, lbl)| {
                    Button::new(SharedString::from(format!("http-cache-{mb}")))
                        .xsmall()
                        .with_variant(if http_cache_cur == mb {
                            ButtonVariant::Primary
                        } else {
                            ButtonVariant::Secondary
                        })
                        .label(lbl)
                        .on_click(cx.listener(move |this, _, window, cx| {
                            this.http_write_cache_input
                                .update(cx, |st, cx| st.set_value(mb.to_string(), window, cx));
                            cx.notify();
                        }))
                })
                .collect();

                v_flex()
                    .gap_3()
                    .child(section_heading("Engine & Speed", muted))
                    .child(
                        v_flex()
                            .p_3()
                            .rounded_md()
                            .bg(card_bg)
                            .border_1()
                            .border_color(border_col)
                            .gap_2p5()
                            .child(
                                h_flex()
                                    .justify_between()
                                    .items_center()
                                    .gap_2()
                                    .child(div().text_xs().font_weight(FontWeight::SEMIBOLD).child("Max Concurrent Downloads"))
                                    .child(
                                        h_flex()
                                            .gap_1()
                                            .items_center()
                                            .children(conc_presets)
                                            .child(div().w(px(54.0)).child(Input::new(&self.concurrent_input).xsmall())),
                                    ),
                            )
                            .child(div().h(px(1.0)).bg(border_col))
                            .child(
                                h_flex()
                                    .justify_between()
                                    .items_center()
                                    .gap_2()
                                    .child(div().text_xs().font_weight(FontWeight::SEMIBOLD).child("Connections per Download"))
                                    .child(
                                        h_flex()
                                            .gap_1()
                                            .items_center()
                                            .children(conns_presets)
                                            .child(div().w(px(54.0)).child(Input::new(&self.conns_input).xsmall())),
                                    ),
                            )
                            .child(div().h(px(1.0)).bg(border_col))
                            .child(
                                v_flex()
                                    .gap_1p5()
                                    .child(
                                        h_flex()
                                            .justify_between()
                                            .items_center()
                                            .child(div().text_xs().font_weight(FontWeight::SEMIBOLD).child("Global Speed Limit"))
                                            .when(cap_cur > 0 && cap_cur != u64::MAX, |row| {
                                                row.child(
                                                    div()
                                                        .text_xs()
                                                        .font_family("Consolas")
                                                        .text_color(muted)
                                                        .child(format!("{}/s", format_bytes(cap_cur * 1024))),
                                                )
                                            }),
                                    )
                                    .child(
                                        h_flex()
                                            .gap_1()
                                            .items_center()
                                            .children(cap_presets)
                                            .child(div().flex_1().child(Input::new(&self.global_limit_input).xsmall()))
                                            .child(div().text_xs().text_color(muted).child("KB/s")),
                                    ),
                            )
                            .child(div().h(px(1.0)).bg(border_col))
                            .child(
                                v_flex()
                                    .gap_1p5()
                                    .child(
                                        h_flex()
                                            .justify_between()
                                            .items_center()
                                            .child(
                                                div()
                                                    .text_xs()
                                                    .font_weight(FontWeight::SEMIBOLD)
                                                    .child("Disk Write Cache"),
                                            ),
                                    )
                                    .child(
                                        h_flex()
                                            .gap_1()
                                            .items_center()
                                            .flex_wrap()
                                            .children(http_cache_presets)
                                            .child(
                                                div()
                                                    .w(px(68.0))
                                                    .child(Input::new(&self.http_write_cache_input).xsmall()),
                                            )
                                            .child(div().text_xs().text_color(muted).child("MB")),
                                    )
                                    .child(
                                        div()
                                            .text_xs()
                                            .text_color(muted)
                                            .child("Buffers HTTP chunks in RAM and flushes sequentially to reduce HDD freezes and drive wear."),
                                    ),
                            ),
                    )
                    .child(
                        v_flex()
                            .p_3()
                            .rounded_md()
                            .bg(card_bg)
                            .border_1()
                            .border_color(border_col)
                            .gap_2p5()
                            .child(setting_switch_item(
                                "sw-dual-stack",
                                "Dual-stack IPv4 + IPv6 connection spreading",
                                "Distribute workers across resolved IPv6 and IPv4 addresses when available",
                                self.dual_stack,
                                muted,
                                cx.listener(|this, checked: &bool, _, cx| {
                                    this.dual_stack = *checked;
                                    cx.notify();
                                }),
                            ))
                            .child(div().h(px(1.0)).bg(border_col))
                            .child(setting_switch_item(
                                "sw-auto-verify",
                                "Auto-verify checksums on completion",
                                "Automatically check MD5/SHA-256 when an expected hash was provided",
                                self.auto_verify,
                                muted,
                                cx.listener(|this, checked: &bool, _, cx| {
                                    this.auto_verify = *checked;
                                    cx.notify();
                                }),
                            )),
                    )
                    .into_any_element()
            }

            SettingsSection::Torrents => {
                let dl_cur = self
                    .torrent_dl_limit_input
                    .read(cx)
                    .value()
                    .trim()
                    .parse::<u64>()
                    .unwrap_or(u64::MAX);
                let ul_cur = self
                    .torrent_ul_limit_input
                    .read(cx)
                    .value()
                    .trim()
                    .parse::<u64>()
                    .unwrap_or(u64::MAX);
                let ratio_cur = self
                    .torrent_ratio_input
                    .read(cx)
                    .value()
                    .trim()
                    .parse::<f64>()
                    .unwrap_or(-1.0);
                let cache_cur = self
                    .torrent_write_cache_input
                    .read(cx)
                    .value()
                    .trim()
                    .parse::<u32>()
                    .unwrap_or(u32::MAX);
                let peers_cur = self
                    .torrent_max_peers_input
                    .read(cx)
                    .value()
                    .trim()
                    .parse::<u32>()
                    .unwrap_or(0);

                let cache_presets: Vec<_> = [
                    (0u32, "Off"),
                    (32, "32 MB"),
                    (64, "64 MB"),
                    (128, "128 MB"),
                    (256, "256 MB"),
                ]
                .into_iter()
                .map(|(mb, lbl)| {
                    Button::new(SharedString::from(format!("tor-cache-{mb}")))
                        .xsmall()
                        .with_variant(if cache_cur == mb {
                            ButtonVariant::Primary
                        } else {
                            ButtonVariant::Secondary
                        })
                        .label(lbl)
                        .on_click(cx.listener(move |this, _, window, cx| {
                            this.torrent_write_cache_input
                                .update(cx, |st, cx| st.set_value(mb.to_string(), window, cx));
                            cx.notify();
                        }))
                })
                .collect();

                let peers_presets: Vec<_> = [64u32, 128, 200, 300]
                    .into_iter()
                    .map(|n| {
                        Button::new(SharedString::from(format!("tor-peers-{n}")))
                            .xsmall()
                            .with_variant(if peers_cur == n {
                                ButtonVariant::Primary
                            } else {
                                ButtonVariant::Secondary
                            })
                            .label(n.to_string())
                            .on_click(cx.listener(move |this, _, window, cx| {
                                this.torrent_max_peers_input
                                    .update(cx, |st, cx| st.set_value(n.to_string(), window, cx));
                                cx.notify();
                            }))
                    })
                    .collect();

                let policy_buttons: Vec<_> = [
                    SeedingMode::PauseOnComplete,
                    SeedingMode::KeepSeeding,
                    SeedingMode::SeedToRatio,
                ]
                .into_iter()
                .map(|m| {
                    Button::new(SharedString::from(format!("tor-seed-{:?}", m)))
                        .small()
                        .with_variant(if self.torrent_seeding_mode == m {
                            ButtonVariant::Primary
                        } else {
                            ButtonVariant::Secondary
                        })
                        .label(m.label())
                        .on_click(cx.listener(move |this, _, _, cx| {
                            this.torrent_seeding_mode = m;
                            cx.notify();
                        }))
                })
                .collect();

                let ratio_presets: Vec<_> = [0.5f64, 1.0, 1.5, 2.0, 5.0]
                    .into_iter()
                    .map(|r| {
                        let active = (ratio_cur - r).abs() < 0.01;
                        Button::new(SharedString::from(format!("tor-ratio-{}", (r * 10.0) as u32)))
                            .xsmall()
                            .with_variant(if active {
                                ButtonVariant::Primary
                            } else {
                                ButtonVariant::Secondary
                            })
                            .label(format!("{r:.1}"))
                            .on_click(cx.listener(move |this, _, window, cx| {
                                this.torrent_ratio_input.update(cx, |st, cx| {
                                    st.set_value(format!("{r:.2}"), window, cx)
                                });
                                cx.notify();
                            }))
                    })
                    .collect();

                let ul_presets: Vec<_> = [
                    (0u64, "Unlimited"),
                    (512, "512 KB/s"),
                    (1024, "1 MB/s"),
                    (2048, "2 MB/s"),
                    (5120, "5 MB/s"),
                    (10240, "10 MB/s"),
                ]
                .into_iter()
                .map(|(kbps, lbl)| {
                    Button::new(SharedString::from(format!("tor-ul-{kbps}")))
                        .xsmall()
                        .with_variant(if ul_cur == kbps {
                            ButtonVariant::Primary
                        } else {
                            ButtonVariant::Secondary
                        })
                        .label(lbl)
                        .on_click(cx.listener(move |this, _, window, cx| {
                            this.torrent_ul_limit_input
                                .update(cx, |st, cx| st.set_value(kbps.to_string(), window, cx));
                            cx.notify();
                        }))
                })
                .collect();

                let dl_presets: Vec<_> = [
                    (0u64, "Unlimited"),
                    (5120, "5 MB/s"),
                    (10240, "10 MB/s"),
                    (25600, "25 MB/s"),
                    (51200, "50 MB/s"),
                ]
                .into_iter()
                .map(|(kbps, lbl)| {
                    Button::new(SharedString::from(format!("tor-dl-{kbps}")))
                        .xsmall()
                        .with_variant(if dl_cur == kbps {
                            ButtonVariant::Primary
                        } else {
                            ButtonVariant::Secondary
                        })
                        .label(lbl)
                        .on_click(cx.listener(move |this, _, window, cx| {
                            this.torrent_dl_limit_input
                                .update(cx, |st, cx| st.set_value(kbps.to_string(), window, cx));
                            cx.notify();
                        }))
                })
                .collect();

                let policy_desc = match self.torrent_seeding_mode {
                    SeedingMode::PauseOnComplete => {
                        "Stop uploading automatically as soon as all selected files finish verifying."
                    }
                    SeedingMode::KeepSeeding => {
                        "Continue seeding to peers after completion until manually paused or stopped."
                    }
                    SeedingMode::SeedToRatio => {
                        "Continue seeding until the uploaded-to-downloaded share ratio reaches your target."
                    }
                };

                v_flex()
                    .gap_3()
                    .child(section_heading("BitTorrent", muted))
                    .child(
                        v_flex()
                            .p_3()
                            .rounded_md()
                            .bg(card_bg)
                            .border_1()
                            .border_color(border_col)
                            .gap_2()
                            .child(
                                div()
                                    .text_xs()
                                    .font_weight(FontWeight::SEMIBOLD)
                                    .child("Seeding Policy"),
                            )
                            .child(h_flex().gap_1p5().flex_wrap().children(policy_buttons))
                            .child(div().text_xs().text_color(muted).child(policy_desc))
                            .when(self.torrent_seeding_mode == SeedingMode::SeedToRatio, |card| {
                                card.child(
                                    h_flex()
                                        .pt_1()
                                        .gap_1p5()
                                        .items_center()
                                        .child(
                                            div()
                                                .text_xs()
                                                .text_color(muted)
                                                .child("Target Ratio:"),
                                        )
                                        .children(ratio_presets)
                                        .child(
                                            div()
                                                .w(px(72.0))
                                                .child(Input::new(&self.torrent_ratio_input).xsmall()),
                                        ),
                                )
                            }),
                    )
                    .child(
                        v_flex()
                            .p_3()
                            .rounded_md()
                            .bg(card_bg)
                            .border_1()
                            .border_color(border_col)
                            .gap_2p5()
                            .child(
                                v_flex()
                                    .gap_1p5()
                                    .child(
                                        h_flex()
                                            .justify_between()
                                            .items_center()
                                            .child(
                                                div()
                                                    .text_xs()
                                                    .font_weight(FontWeight::SEMIBOLD)
                                                    .child("Upload Speed Limit"),
                                            )
                                            .when(ul_cur > 0 && ul_cur != u64::MAX, |row| {
                                                row.child(
                                                    div()
                                                        .text_xs()
                                                        .font_family("Consolas")
                                                        .text_color(muted)
                                                        .child(format!("{}/s", format_bytes(ul_cur * 1024))),
                                                )
                                            }),
                                    )
                                    .child(
                                        h_flex()
                                            .gap_1()
                                            .items_center()
                                            .flex_wrap()
                                            .children(ul_presets)
                                            .child(
                                                div()
                                                    .w(px(68.0))
                                                    .child(Input::new(&self.torrent_ul_limit_input).xsmall()),
                                            )
                                            .child(div().text_xs().text_color(muted).child("KB/s")),
                                    ),
                            )
                            .child(div().h(px(1.0)).bg(border_col))
                            .child(
                                v_flex()
                                    .gap_1p5()
                                    .child(
                                        h_flex()
                                            .justify_between()
                                            .items_center()
                                            .child(
                                                div()
                                                    .text_xs()
                                                    .font_weight(FontWeight::SEMIBOLD)
                                                    .child("Download Speed Limit"),
                                            )
                                            .when(dl_cur > 0 && dl_cur != u64::MAX, |row| {
                                                row.child(
                                                    div()
                                                        .text_xs()
                                                        .font_family("Consolas")
                                                        .text_color(muted)
                                                        .child(format!("{}/s", format_bytes(dl_cur * 1024))),
                                                )
                                            }),
                                    )
                                    .child(
                                        h_flex()
                                            .gap_1()
                                            .items_center()
                                            .flex_wrap()
                                            .children(dl_presets)
                                            .child(
                                                div()
                                                    .w(px(68.0))
                                                    .child(Input::new(&self.torrent_dl_limit_input).xsmall()),
                                            )
                                            .child(div().text_xs().text_color(muted).child("KB/s")),
                                    ),
                            ),
                    )
                    .child(
                        v_flex()
                            .p_3()
                            .rounded_md()
                            .bg(card_bg)
                            .border_1()
                            .border_color(border_col)
                            .gap_2p5()
                            .child(
                                v_flex()
                                    .gap_1p5()
                                    .child(
                                        h_flex()
                                            .justify_between()
                                            .items_center()
                                            .child(
                                                div()
                                                    .text_xs()
                                                    .font_weight(FontWeight::SEMIBOLD)
                                                    .child("Disk Write Cache"),
                                            ),
                                    )
                                    .child(
                                        h_flex()
                                            .gap_1()
                                            .items_center()
                                            .flex_wrap()
                                            .children(cache_presets)
                                            .child(
                                                div()
                                                    .w(px(68.0))
                                                    .child(Input::new(&self.torrent_write_cache_input).xsmall()),
                                            )
                                            .child(div().text_xs().text_color(muted).child("MB")),
                                    )
                                    .child(
                                        div()
                                            .text_xs()
                                            .text_color(muted)
                                            .child("Buffers small torrent blocks in RAM before writing to disk to reduce drive wear and stalls."),
                                    ),
                            )
                            .child(div().h(px(1.0)).bg(border_col))
                            .child(
                                v_flex()
                                    .gap_1p5()
                                    .child(
                                        h_flex()
                                            .justify_between()
                                            .items_center()
                                            .gap_2()
                                            .child(
                                                div()
                                                    .text_xs()
                                                    .font_weight(FontWeight::SEMIBOLD)
                                                    .child("Max Peers per Torrent"),
                                            )
                                            .child(
                                                h_flex()
                                                    .gap_1()
                                                    .items_center()
                                                    .children(peers_presets)
                                                    .child(
                                                        div()
                                                            .w(px(64.0))
                                                            .child(Input::new(&self.torrent_max_peers_input).xsmall()),
                                                    ),
                                            ),
                                    )
                                    .child(
                                        div()
                                            .text_xs()
                                            .text_color(muted)
                                            .child("Maximum concurrent swarm connections per torrent (16–1000)."),
                                    ),
                            ),
                    )
                    .child(
                        v_flex()
                            .p_3()
                            .rounded_md()
                            .bg(card_bg)
                            .border_1()
                            .border_color(border_col)
                            .gap_2p5()
                            .child(setting_switch_item(
                                "sw-tor-dht",
                                "Enable DHT (Distributed Hash Table)",
                                "Discover peers for magnet links and trackerless torrents without a central tracker",
                                self.torrent_enable_dht,
                                muted,
                                cx.listener(|this, checked: &bool, _, cx| {
                                    this.torrent_enable_dht = *checked;
                                    cx.notify();
                                }),
                            ))
                            .child(div().h(px(1.0)).bg(border_col))
                            .child(setting_switch_item(
                                "sw-tor-utp",
                                "Enable uTP (Micro Transport Protocol)",
                                "Use UDP-based congestion-friendly peer connections alongside TCP",
                                self.torrent_enable_utp,
                                muted,
                                cx.listener(|this, checked: &bool, _, cx| {
                                    this.torrent_enable_utp = *checked;
                                    cx.notify();
                                }),
                            ))
                            .child(div().h(px(1.0)).bg(border_col))
                            .child(setting_switch_item(
                                "sw-tor-upnp",
                                "Enable UPnP Port Forwarding",
                                "Automatically map the incoming listen port on your router for better peer connectivity",
                                self.torrent_enable_upnp,
                                muted,
                                cx.listener(|this, checked: &bool, _, cx| {
                                    this.torrent_enable_upnp = *checked;
                                    cx.notify();
                                }),
                            )),
                    )
                    .child(
                        v_flex()
                            .p_3()
                            .rounded_md()
                            .bg(card_bg)
                            .border_1()
                            .border_color(border_col)
                            .gap_1p5()
                            .child(
                                h_flex()
                                    .justify_between()
                                    .items_center()
                                    .gap_2()
                                    .child(
                                        div()
                                            .text_xs()
                                            .font_weight(FontWeight::SEMIBOLD)
                                            .child("Incoming Listen Port (0 = Auto)"),
                                    )
                                    .child(
                                        h_flex()
                                            .gap_1p5()
                                            .items_center()
                                            .child(
                                                Button::new("tor-port-auto")
                                                    .secondary()
                                                    .xsmall()
                                                    .label("Auto (0)")
                                                    .on_click(cx.listener(|this, _, window, cx| {
                                                        this.torrent_port_input.update(cx, |st, cx| {
                                                            st.set_value("0", window, cx)
                                                        });
                                                        cx.notify();
                                                    })),
                                            )
                                            .child(
                                                div()
                                                    .w(px(90.0))
                                                    .child(Input::new(&self.torrent_port_input).xsmall()),
                                            ),
                                    ),
                            )
                            .child(
                                div()
                                    .text_xs()
                                    .text_color(muted)
                                    .child("Port used for incoming peer connections (0 picks an available port automatically)."),
                            ),
                    )
                    .into_any_element()
            }

            SettingsSection::Network => {
                let ua_buttons: Vec<_> = [
                    UserAgentMode::Auto,
                    UserAgentMode::Dart,
                    UserAgentMode::Chrome,
                ]
                .into_iter()
                .map(|m| {
                    Button::new(SharedString::from(format!("net-ua-{:?}", m)))
                        .small()
                        .with_variant(if self.ua_mode == m {
                            ButtonVariant::Primary
                        } else {
                            ButtonVariant::Secondary
                        })
                        .label(m.label())
                        .on_click(cx.listener(move |this, _, _, cx| {
                            this.ua_mode = m;
                            cx.notify();
                        }))
                })
                .collect();

                v_flex()
                    .gap_3()
                    .child(section_heading("Network & Proxy", muted))
                    .child(
                        v_flex()
                            .p_3()
                            .rounded_md()
                            .bg(card_bg)
                            .border_1()
                            .border_color(border_col)
                            .gap_1p5()
                            .child(div().text_xs().font_weight(FontWeight::SEMIBOLD).child("Proxy URL (HTTP / HTTPS / SOCKS5)"))
                            .child(Input::new(&self.proxy_input).small())
                            .child(
                                div()
                                    .text_xs()
                                    .text_color(muted)
                                    .child("Leave empty to use direct connection / Windows system proxy."),
                            ),
                    )
                    .child(
                        v_flex()
                            .p_3()
                            .rounded_md()
                            .bg(card_bg)
                            .border_1()
                            .border_color(border_col)
                            .gap_1p5()
                            .child(div().text_xs().font_weight(FontWeight::SEMIBOLD).child("User-Agent"))
                            .child(h_flex().gap_1p5().flex_wrap().children(ua_buttons)),
                    )
                    .child(
                        h_flex()
                            .gap_3()
                            .child(
                                v_flex()
                                    .flex_1()
                                    .p_3()
                                    .rounded_md()
                                    .bg(card_bg)
                                    .border_1()
                                    .border_color(border_col)
                                    .gap_1p5()
                                    .child(div().text_xs().font_weight(FontWeight::SEMIBOLD).child("Connect Timeout (5–120 sec)"))
                                    .child(Input::new(&self.timeout_input).small()),
                            )
                            .child(
                                v_flex()
                                    .flex_1()
                                    .p_3()
                                    .rounded_md()
                                    .bg(card_bg)
                                    .border_1()
                                    .border_color(border_col)
                                    .gap_1p5()
                                    .child(div().text_xs().font_weight(FontWeight::SEMIBOLD).child("Max Retries per Worker (1–20)"))
                                    .child(Input::new(&self.retries_input).small()),
                            ),
                    )
                    .into_any_element()
            }

            SettingsSection::System => v_flex()
                .gap_3()
                .child(section_heading("System & Browser", muted))
                .child(
                    v_flex()
                        .p_3()
                        .rounded_md()
                        .bg(card_bg)
                        .border_1()
                        .border_color(border_col)
                        .gap_2p5()
                        .child(setting_switch_item(
                            "sw-startup",
                            "Start Dart with Windows",
                            "Start quietly in the system tray when you sign in to Windows",
                            self.auto_start,
                            muted,
                            cx.listener(|this, checked: &bool, _, cx| {
                                this.auto_start = *checked;
                                cx.notify();
                            }),
                        ))
                        .child(div().h(px(1.0)).bg(border_col))
                        .child(setting_switch_item(
                            "sw-tray",
                            "Keep running in system tray",
                            "Stay active in the notification area for Chrome, Edge, and Brave captures",
                            self.minimize_tray,
                            muted,
                            cx.listener(|this, checked: &bool, _, cx| {
                                this.minimize_tray = *checked;
                                cx.notify();
                            }),
                        )),
                )
                .child(
                    v_flex()
                        .p_3()
                        .rounded_md()
                        .bg(card_bg)
                        .border_1()
                        .border_color(border_col)
                        .gap_2p5()
                        .child(
                            v_flex()
                                .gap_2()
                                .child(
                                    h_flex()
                                        .justify_between()
                                        .items_center()
                                        .child(
                                            div()
                                                .text_xs()
                                                .font_weight(FontWeight::SEMIBOLD)
                                                .child("Browser Native Host"),
                                        )
                                        .child(status_badge(
                                            if self.native_host_ok {
                                                "Registered"
                                            } else {
                                                "Not Registered"
                                            },
                                            self.native_host_ok,
                                        )),
                                )
                                .child(
                                    div()
                                        .text_xs()
                                        .text_color(muted)
                                        .child("Auto-paired on startup. Load the extension folder in Chrome, Edge, or Brave — no Extension ID needed."),
                                )
                                .child(
                                    h_flex()
                                        .gap_2()
                                        .child(div().flex_1().child(Input::new(&self.ext_id_input).small()))
                                        .child(
                                            Button::new("set-reg-host")
                                                .secondary()
                                                .small()
                                                .label(if self.native_host_ok {
                                                    "Re-register Host"
                                                } else {
                                                    "Register Native Host"
                                                })
                                                .on_click(cx.listener(|this, _, _, cx| {
                                                    let ext_id = this
                                                        .ext_id_input
                                                        .read(cx)
                                                        .value()
                                                        .trim()
                                                        .to_string();
                                                    let extra = (!ext_id.is_empty()).then_some(ext_id.as_str());
                                                    match register_native_host(extra) {
                                                        Ok(path) => {
                                                            this.native_host_ok = is_native_host_registered();
                                                            this.note = Some(format!(
                                                                "Registered: {}",
                                                                path.display()
                                                            ));
                                                        }
                                                        Err(e) => {
                                                            this.note = Some(format!(
                                                                "Registration failed: {e}"
                                                            ));
                                                        }
                                                    }
                                                    cx.notify();
                                                })),
                                        ),
                                ),
                        )
                        .child(div().h(px(1.0)).bg(border_col))
                        .child(
                            v_flex()
                                .gap_1p5()
                                .child(
                                    h_flex()
                                        .justify_between()
                                        .items_center()
                                        .child(
                                            div()
                                                .text_xs()
                                                .font_weight(FontWeight::SEMIBOLD)
                                                .child("FFmpeg (Stream Muxing)"),
                                        )
                                        .child(status_badge(
                                            if self.ffmpeg_ok {
                                                "Ready"
                                            } else {
                                                "Not Found"
                                            },
                                            self.ffmpeg_ok,
                                        ))
                                        .child(status_badge(
                                            if self.ytdl_ok {
                                                "yt-dlp Ready"
                                            } else {
                                                "yt-dlp Missing"
                                            },
                                            self.ytdl_ok,
                                        )),
                                )
                                .child(
                                    div()
                                        .text_xs()
                                        .text_color(muted)
                                        .child(if self.ffmpeg_ok {
                                            "Detected on PATH for HLS and DASH stream remuxing."
                                        } else {
                                            "Required to remux HLS/DASH streams into MP4. Install via winget or add ffmpeg.exe to PATH."
                                        }),
                                )
                                .when(!self.ffmpeg_ok, |col| {
                                    col.child(
                                        h_flex()
                                            .gap_1p5()
                                            .items_center()
                                            .child(
                                                Button::new("set-copy-ffmpeg")
                                                    .secondary()
                                                    .xsmall()
                                                    .icon(btn_icon(ICON_COPY))
                                                    .label("Copy winget Command")
                                                    .on_click(cx.listener(|this, _, _, cx| {
                                                        cx.write_to_clipboard(ClipboardItem::new_string(
                                                            "winget install Gyan.FFmpeg".to_string(),
                                                        ));
                                                        this.note = Some(
                                                            "Copied 'winget install Gyan.FFmpeg' to clipboard.".into(),
                                                        );
                                                        cx.notify();
                                                    })),
                                            )
                                            .child(
                                                Button::new("set-recheck-ffmpeg")
                                                    .ghost()
                                                    .xsmall()
                                                    .icon(btn_icon(ICON_ROTATE_CW))
                                                    .label("Re-check")
                                                    .on_click(cx.listener(|this, _, _, cx| {
                                                        this.refresh_system_status(cx);
                                                        this.note = Some(if this.ffmpeg_ok {
                                                            "FFmpeg detected.".into()
                                                        } else {
                                                            "FFmpeg still not found on PATH.".into()
                                                        });
                                                        cx.notify();
                                                    })),
                                            ),
                                    )
                                }),
                        )
                        .child(div().h(px(1.0)).bg(border_col))
                        .child(
                            h_flex()
                                .justify_between()
                                .items_center()
                                .child(
                                    div()
                                        .text_xs()
                                        .text_color(muted)
                                        .truncate()
                                        .child(format!("Data: {}", default_data_dir().display())),
                                )
                                .child(
                                    Button::new("set-open-data")
                                        .ghost()
                                        .xsmall()
                                        .icon(btn_icon(ICON_FOLDER_OPEN))
                                        .label("Open Folder")
                                        .on_click(|_, _, _| {
                                            let _ = open::that_detached(default_data_dir());
                                        }),
                                ),
                        ),
                )
                .child(
                    v_flex()
                        .p_3()
                        .rounded_md()
                        .bg(card_bg)
                        .border_1()
                        .border_color(border_col)
                        .gap_2()
                        .child(
                            h_flex()
                                .justify_between()
                                .items_center()
                                .child(
                                    v_flex()
                                        .gap_0p5()
                                        .child(
                                            div()
                                                .text_xs()
                                                .font_weight(FontWeight::SEMIBOLD)
                                                .child("yt-dlp (Video & Audio Sites)"),
                                        )
                                        .child(
                                            div()
                                                .text_xs()
                                                .text_color(muted)
                                                .child(match (self.ytdl_ok, self.ytdl_version.as_deref()) {
                                                    (true, Some(v)) => format!("Installed ({v}) — SHA-256 verified from GitHub Releases"),
                                                    (true, None) => "Detected and ready".to_string(),
                                                    (false, _) => "Download yt-dlp to enable YouTube, Twitch, Vimeo, X, playlists & more".to_string(),
                                                }),
                                        ),
                                )
                                .child(
                                    Button::new("set-install-ytdlp")
                                        .with_variant(if self.ytdl_ok {
                                            ButtonVariant::Secondary
                                        } else {
                                            ButtonVariant::Primary
                                        })
                                        .small()
                                        .disabled(self.ytdl_installing)
                                        .icon(btn_icon(ICON_DOWNLOAD))
                                        .label(if self.ytdl_installing {
                                            "Installing..."
                                        } else if self.ytdl_ok {
                                            "Update yt-dlp"
                                        } else {
                                            "Install yt-dlp"
                                        })
                                        .on_click(cx.listener(|this, _, window, cx| {
                                            this.ytdl_installing = true;
                                            this.ytdl_install_msg = Some("Checking latest yt-dlp release...".to_string());
                                            let mgr = Arc::clone(&this.manager);
                                            let rt = this.rt.clone();
                                            let wh = window.window_handle();
                                            let progress_slot: Arc<Mutex<Option<String>>> =
                                                Arc::new(Mutex::new(None));
                                            let progress_cb = Arc::clone(&progress_slot);
                                            let done = Arc::new(
                                                std::sync::atomic::AtomicBool::new(false),
                                            );
                                            let done_cb = Arc::clone(&done);
                                            cx.spawn(async move |this, cx| {
                                                let last_stage = Arc::new(Mutex::new(""));
                                                let last_push = Arc::new(Mutex::new(
                                                    std::time::Instant::now()
                                                        - Duration::from_secs(1),
                                                ));
                                                let task = rt.spawn(async move {
                                                    let out = mgr
                                                        .install_ytdlp(move |prog| {
                                                            let now = std::time::Instant::now();
                                                            let mut prev_stage = last_stage.lock();
                                                            let mut prev_t = last_push.lock();
                                                            if *prev_stage != prog.stage
                                                                || now.duration_since(*prev_t)
                                                                    >= Duration::from_millis(120)
                                                            {
                                                                *prev_stage = prog.stage;
                                                                *prev_t = now;
                                                                let msg = match prog.total_bytes {
                                                                    Some(total)
                                                                        if total > 0
                                                                            && prog.downloaded_bytes
                                                                                > 0 =>
                                                                    {
                                                                        let pct = ((prog
                                                                            .downloaded_bytes
                                                                            as f64
                                                                            / total as f64)
                                                                            * 100.0)
                                                                            .min(100.0);
                                                                        format!(
                                                                            "{}... {:.0}% ({} / {})",
                                                                            prog.stage,
                                                                            pct,
                                                                            format_bytes(
                                                                                prog.downloaded_bytes
                                                                            ),
                                                                            format_bytes(total)
                                                                        )
                                                                    }
                                                                    _ if prog.downloaded_bytes > 0 => {
                                                                        format!(
                                                                            "{}... {}",
                                                                            prog.stage,
                                                                            format_bytes(
                                                                                prog.downloaded_bytes
                                                                            )
                                                                        )
                                                                    }
                                                                    _ => format!("{}...", prog.stage),
                                                                };
                                                                *progress_cb.lock() = Some(msg);
                                                            }
                                                        })
                                                        .await;
                                                    done_cb.store(
                                                        true,
                                                        std::sync::atomic::Ordering::Release,
                                                    );
                                                    out
                                                });
                                                while !done
                                                    .load(std::sync::atomic::Ordering::Acquire)
                                                {
                                                    cx.background_executor()
                                                        .timer(Duration::from_millis(120))
                                                        .await;
                                                    if let Some(msg) = progress_slot.lock().take() {
                                                        let _ = cx.update_window(wh, |_, _, cx| {
                                                            let _ = this.update(cx, |win, cx| {
                                                                win.ytdl_install_msg = Some(msg);
                                                                cx.notify();
                                                            });
                                                        });
                                                    }
                                                }
                                                let res = task.await;
                                                let _ = cx.update_window(wh, |_, _, cx| {
                                                    let _ = this.update(cx, |win, cx| {
                                                        win.ytdl_installing = false;
                                                        match res {
                                                            Ok(Ok((path, ver))) => {
                                                                win.ytdl_ok = true;
                                                                win.ytdl_version = Some(ver.clone());
                                                                win.ytdl_install_msg = Some(format!(
                                                                    "Installed yt-dlp {ver} at {}",
                                                                    path.display()
                                                                ));
                                                            }
                                                            Ok(Err(e)) => {
                                                                win.ytdl_install_msg = Some(format!(
                                                                    "yt-dlp install failed: {e}"
                                                                ));
                                                            }
                                                            Err(e) => {
                                                                win.ytdl_install_msg = Some(format!(
                                                                    "yt-dlp install task failed: {e}"
                                                                ));
                                                            }
                                                        }
                                                        cx.notify();
                                                    });
                                                });
                                            })
                                            .detach();
                                            cx.notify();
                                        })),
                                ),
                        )
                        .when_some(self.ytdl_install_msg.clone(), |col, msg| {
                            col.child(
                                div()
                                    .text_xs()
                                    .text_color(muted)
                                    .truncate()
                                    .child(msg),
                            )
                        })
                        .child(
                            v_flex()
                                .gap_1()
                                .child(
                                    div()
                                        .text_xs()
                                        .text_color(muted)
                                        .child("Custom yt-dlp executable path (optional)"),
                                )
                                .child(Input::new(&self.ytdl_path_input).small()),
                        )
                        .child(
                            h_flex()
                                .items_center()
                                .gap_1p5()
                                .flex_wrap()
                                .child(
                                    div()
                                        .text_xs()
                                        .text_color(muted)
                                        .child("Default quality:"),
                                )
                                .children(
                                    [
                                        ("best", "Best"),
                                        ("1080p", "1080p"),
                                        ("720p", "720p"),
                                        ("480p", "480p"),
                                    ]
                                    .into_iter()
                                    .map(|(val, lbl)| {
                                        let active = self.ytdl_default_format == val;
                                        let val_s = val.to_string();
                                        Button::new(SharedString::from(format!("set-ytdl-q-{val}")))
                                            .xsmall()
                                            .with_variant(if active {
                                                ButtonVariant::Primary
                                            } else {
                                                ButtonVariant::Secondary
                                            })
                                            .label(lbl)
                                            .on_click(cx.listener(move |this, _, _, cx| {
                                                this.ytdl_default_format = val_s.clone();
                                                cx.notify();
                                            }))
                                    }),
                                ),
                        )
                        .child(
                            h_flex()
                                .items_center()
                                .gap_1p5()
                                .flex_wrap()
                                .child(
                                    div()
                                        .text_xs()
                                        .text_color(muted)
                                        .child("Cookies from browser:"),
                                )
                                .children(
                                    [
                                        ("", "None"),
                                        ("chrome", "Chrome"),
                                        ("edge", "Edge"),
                                        ("brave", "Brave"),
                                        ("firefox", "Firefox"),
                                    ]
                                    .into_iter()
                                    .map(|(val, lbl)| {
                                        let active = self.ytdl_cookies_browser == val;
                                        let val_s = val.to_string();
                                        Button::new(SharedString::from(format!("set-ytdl-ck-{lbl}")))
                                            .xsmall()
                                            .with_variant(if active {
                                                ButtonVariant::Primary
                                            } else {
                                                ButtonVariant::Secondary
                                            })
                                            .label(lbl)
                                            .on_click(cx.listener(move |this, _, _, cx| {
                                                this.ytdl_cookies_browser = val_s.clone();
                                                cx.notify();
                                            }))
                                    }),
                                ),
                        )
                        .child(setting_switch_item(
                            "sw-ytdl-meta",
                            "Embed metadata tags by default",
                            "Writes title, artist, and upload metadata into downloaded media files",
                            self.ytdl_embed_metadata,
                            muted,
                            cx.listener(|this, checked: &bool, _, cx| {
                                this.ytdl_embed_metadata = *checked;
                                cx.notify();
                            }),
                        )),
                )
                .into_any_element(),

            SettingsSection::Updates => {
                let install_dir = current_install_dir().ok();
                let current_ver = current_build_summary(install_dir.as_deref());
                let writable = install_dir
                    .as_deref()
                    .map(is_install_dir_writable)
                    .unwrap_or(false);
                let install_path_label = install_dir
                    .as_ref()
                    .map(|p| p.display().to_string())
                    .unwrap_or_else(|| "Unknown".to_string());

                let status = self.updater.status();
                let is_busy = matches!(
                    status,
                    UiUpdateStatus::Checking
                        | UiUpdateStatus::Downloading { .. }
                        | UiUpdateStatus::ReadyToRestart { .. }
                );
                let channel = self.update_channel;

                let status_card: AnyElement = match status {
                    UiUpdateStatus::Idle => v_flex()
                        .gap_1()
                        .child(
                            div()
                                .text_xs()
                                .font_weight(FontWeight::SEMIBOLD)
                                .child("Ready to check for updates"),
                        )
                        .child(
                            div()
                                .text_xs()
                                .text_color(muted)
                                .child("Click \"Check Now\" to query GitHub Releases for the selected channel."),
                        )
                        .into_any_element(),
                    UiUpdateStatus::Checking => v_flex()
                        .gap_1()
                        .child(
                            div()
                                .text_xs()
                                .font_weight(FontWeight::SEMIBOLD)
                                .child(format!("Checking {} channel...", channel.label())),
                        )
                        .child(
                            div()
                                .text_xs()
                                .text_color(muted)
                                .child("Contacting GitHub Releases..."),
                        )
                        .into_any_element(),
                    UiUpdateStatus::UpToDate { channel, .. } => h_flex()
                        .gap_2()
                        .items_center()
                        .child(status_badge("Up to date", true))
                        .child(
                            div()
                                .text_xs()
                                .text_color(muted)
                                .child(format!("Running the latest {} build.", channel.label())),
                        )
                        .into_any_element(),
                    UiUpdateStatus::Available(info) => {
                        let info_for_install = info.clone();
                        let notes = if info.release_notes.is_empty() {
                            "New build available on GitHub Releases.".to_string()
                        } else {
                            info.release_notes
                                .lines()
                                .next()
                                .unwrap_or_default()
                                .to_string()
                        };
                        let html_url = info.html_url.clone();
                        v_flex()
                            .gap_2()
                            .child(
                                h_flex()
                                    .justify_between()
                                    .items_center()
                                    .child(
                                        h_flex()
                                            .gap_2()
                                            .items_center()
                                            .child(status_badge("Update Available", true))
                                            .child(
                                                div()
                                                    .text_xs()
                                                    .font_weight(FontWeight::SEMIBOLD)
                                                    .child(format!("Dart {}", info.version)),
                                            ),
                                    )
                                    .child(
                                        Button::new("set-upd-notes")
                                            .ghost()
                                            .xsmall()
                                            .icon(btn_icon(ICON_EXTERNAL_LINK))
                                            .label("Release Notes")
                                            .on_click(move |_, _, _| {
                                                let _ = open::that_detached(&html_url);
                                            }),
                                    ),
                            )
                            .child(div().text_xs().text_color(muted).truncate().child(notes))
                            .child(
                                h_flex()
                                    .gap_2()
                                    .child(
                                        Button::new("set-upd-install")
                                            .primary()
                                            .small()
                                            .icon(btn_icon(ICON_DOWNLOAD))
                                            .label("Download & Restart")
                                            .on_click(cx.listener(move |this, _, _, cx| {
                                                this.updater.download_and_install(
                                                    &this.rt,
                                                    info_for_install.clone(),
                                                );
                                                cx.notify();
                                            })),
                                    ),
                            )
                            .into_any_element()
                    }
                    UiUpdateStatus::Downloading {
                        info,
                        downloaded,
                        total,
                        stage,
                    } => {
                        let progress_str = match total {
                            Some(t) if t > 0 => format!(
                                "{} — {} / {} ({:.0}%)",
                                stage.label(),
                                format_bytes(downloaded),
                                format_bytes(t),
                                (downloaded as f64 / t as f64) * 100.0
                            ),
                            _ => format!("{} — {}", stage.label(), format_bytes(downloaded)),
                        };
                        v_flex()
                            .gap_1()
                            .child(
                                div()
                                    .text_xs()
                                    .font_weight(FontWeight::SEMIBOLD)
                                    .child(format!("Updating to Dart {}...", info.version)),
                            )
                            .child(
                                div()
                                    .text_xs()
                                    .font_family("Consolas")
                                    .text_color(muted)
                                    .child(progress_str),
                            )
                            .into_any_element()
                    }
                    UiUpdateStatus::ReadyToRestart { version } => v_flex()
                        .gap_1()
                        .child(
                            div()
                                .text_xs()
                                .font_weight(FontWeight::SEMIBOLD)
                                .child(format!("Restarting into Dart {version}...")),
                        )
                        .into_any_element(),
                    UiUpdateStatus::Error(err) => v_flex()
                        .gap_1()
                        .child(status_badge("Update Error", false))
                        .child(div().text_xs().text_color(muted).child(err))
                        .into_any_element(),
                };

                v_flex()
                    .gap_3()
                    .child(section_heading("Updates", muted))
                    .child(
                        v_flex()
                            .p_3()
                            .rounded_md()
                            .bg(card_bg)
                            .border_1()
                            .border_color(border_col)
                            .gap_2p5()
                            .child(
                                h_flex()
                                    .justify_between()
                                    .items_center()
                                    .gap_3()
                                    .child(
                                        h_flex()
                                            .items_center()
                                            .gap_2p5()
                                            .child(dart_brand_mark(28.0))
                                            .child(
                                                v_flex()
                                                    .gap_0p5()
                                                    .child(
                                                        div()
                                                            .text_sm()
                                                            .font_weight(FontWeight::BOLD)
                                                            .child("Dart Download Manager"),
                                                    )
                                                    .child(
                                                        h_flex()
                                                            .items_center()
                                                            .gap_2()
                                                            .child(
                                                                div()
                                                                    .text_xs()
                                                                    .font_family("Consolas")
                                                                    .text_color(muted)
                                                                    .child(current_ver),
                                                            )
                                                            .when(!writable, |r| {
                                                                r.child(status_badge("Read-Only Folder", false))
                                                            }),
                                                    ),
                                            ),
                                    )
                                    .child(
                                        Button::new("set-upd-check")
                                            .secondary()
                                            .small()
                                            .disabled(is_busy)
                                            .icon(btn_icon(ICON_ROTATE_CW))
                                            .label(if matches!(self.updater.status(), UiUpdateStatus::Checking) {
                                                "Checking..."
                                            } else {
                                                "Check Now"
                                            })
                                            .on_click(cx.listener(|this, _, _, cx| {
                                                this.updater.check_now(
                                                    &this.rt,
                                                    this.update_channel,
                                                    false,
                                                );
                                                cx.notify();
                                            })),
                                    ),
                            )
                            .child(div().h(px(1.0)).bg(border_col))
                            .child(status_card)
                            .child(
                                div()
                                    .text_xs()
                                    .text_color(muted)
                                    .truncate()
                                    .child(format!("Install: {install_path_label}")),
                            ),
                    )
                    .child(
                        v_flex()
                            .p_3()
                            .rounded_md()
                            .bg(card_bg)
                            .border_1()
                            .border_color(border_col)
                            .gap_2p5()
                            .child(setting_switch_item(
                                "sw-auto-update",
                                "Automatically check for updates on startup",
                                "Checks GitHub Releases in the background and shows a banner when a new build is ready",
                                self.auto_check_updates,
                                muted,
                                cx.listener(|this, checked: &bool, _, cx| {
                                    this.auto_check_updates = *checked;
                                    cx.notify();
                                }),
                            ))
                            .child(div().h(px(1.0)).bg(border_col))
                            .child(
                                v_flex()
                                    .gap_2()
                                    .child(
                                        div()
                                            .text_xs()
                                            .font_weight(FontWeight::SEMIBOLD)
                                            .child("Update Channel"),
                                    )
                                    .child(
                                        h_flex()
                                            .gap_1p5()
                                            .children([UpdateChannel::Stable, UpdateChannel::Dev].into_iter().map(|ch| {
                                                let active = self.update_channel == ch;
                                                Button::new(SharedString::from(format!("upd-ch-{:?}", ch)))
                                                    .with_variant(if active {
                                                        ButtonVariant::Primary
                                                    } else {
                                                        ButtonVariant::Secondary
                                                    })
                                                    .small()
                                                    .label(ch.label())
                                                    .on_click(cx.listener(move |this, _, _, cx| {
                                                        this.update_channel = ch;
                                                        cx.notify();
                                                    }))
                                            })),
                                    )
                                    .child(
                                        div()
                                            .text_xs()
                                            .text_color(muted)
                                            .child(match self.update_channel {
                                                UpdateChannel::Stable => "Tracks tagged versioned releases (v*) with SHA-256 verification.",
                                                UpdateChannel::Dev => "Tracks rolling dev-latest builds from every push to the dev branch.",
                                            }),
                                    ),
                            ),
                    )
                    .into_any_element()
            }
        }
    }
}

fn section_heading(title: &'static str, _muted: Hsla) -> impl IntoElement {
    div()
        .text_base()
        .font_weight(FontWeight::SEMIBOLD)
        .pb_0p5()
        .child(title)
}

fn setting_switch_item(
    id: &'static str,
    title: &'static str,
    desc: &'static str,
    checked: bool,
    muted: Hsla,
    on_click: impl Fn(&bool, &mut Window, &mut App) + 'static,
) -> impl IntoElement {
    h_flex()
        .justify_between()
        .items_center()
        .gap_3()
        .child(
            v_flex()
                .flex_1()
                .min_w_0()
                .gap_0p5()
                .child(div().text_xs().font_weight(FontWeight::SEMIBOLD).child(title))
                .child(div().text_xs().text_color(muted).child(desc)),
        )
        .child(Switch::new(id).small().checked(checked).on_click(on_click))
}

fn status_badge(label: &'static str, ok: bool) -> impl IntoElement {
    let col = if ok { hex(0x2EA067) } else { hex(0xD9822B) };
    div()
        .px_2()
        .py_0p5()
        .rounded_sm()
        .bg(col.opacity(0.15))
        .text_color(col)
        .text_xs()
        .font_weight(FontWeight::SEMIBOLD)
        .child(label)
}
