use crate::platform::bring_window_to_front_once;
use crate::ui::format::format_bytes;
use crate::ui::icons::{
    ICON_CHECK, ICON_COPY, ICON_FILE, ICON_FOLDER_OPEN, ICON_PAUSE, ICON_PLAY, ICON_SEARCH,
    btn_icon, ui_icon,
};
use crate::ui::progress_dialog::open_progress_dialog;
use crate::ui::theme::hex;
use dart_engine::{
    DownloadKind, DownloadManager, DownloadRequest, StreamVariant, TorrentProbe, YtdlOptions,
    YtdlProbe, is_torrent_source, is_ytdl_url,
};
use gpui_kit::component::button::{Button, ButtonVariant, ButtonVariants as _};
use gpui_kit::component::input::{Input, InputState};
use gpui_kit::component::scroll::ScrollableElement as _;
use gpui_kit::component::{ActiveTheme as _, Sizable as _, h_flex, v_flex};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, OnceLock};

enum ProbeUiOutcome {
    Http(dart_engine::ProbeResult),
    Stream(dart_engine::StreamProbe),
    Torrent(TorrentProbe),
    Ytdl(YtdlProbe),
}

fn format_duration_short(secs: f64) -> String {
    let total = secs.max(0.0).round() as u64;
    let h = total / 3600;
    let m = (total % 3600) / 60;
    let s = total % 60;
    if h > 0 {
        format!("{h}:{m:02}:{s:02}")
    } else {
        format!("{m}:{s:02}")
    }
}

fn compact_playlist_indices(indices: &[usize]) -> String {
    if indices.is_empty() {
        return String::new();
    }
    let mut parts = Vec::new();
    let mut start = indices[0];
    let mut prev = indices[0];
    for &n in &indices[1..] {
        if n == prev + 1 {
            prev = n;
        } else {
            if start == prev {
                parts.push(start.to_string());
            } else {
                parts.push(format!("{start}-{prev}"));
            }
            start = n;
            prev = n;
        }
    }
    if start == prev {
        parts.push(start.to_string());
    } else {
        parts.push(format!("{start}-{prev}"));
    }
    parts.join(",")
}

fn is_valid_source(input: &str) -> bool {
    let s = input.trim();
    !s.is_empty()
        && (s.starts_with("http://")
            || s.starts_with("https://")
            || is_torrent_source(s, None))
}

static ADD_WIN: OnceLock<Mutex<Option<AnyWindowHandle>>> = OnceLock::new();

fn add_slot() -> &'static Mutex<Option<AnyWindowHandle>> {
    ADD_WIN.get_or_init(|| Mutex::new(None))
}

pub fn open_add_window(
    manager: Arc<DownloadManager>,
    rt: tokio::runtime::Handle,
    cx: &mut App,
) {
    if let Some(handle) = *add_slot().lock() {
        let focused = handle.update(cx, |_, window, _| {
            window.activate_window();
            bring_window_to_front_once(window);
        });
        if focused.is_ok() {
            return;
        }
        *add_slot().lock() = None;
    }

    let opts = WindowOptions {
        window_bounds: Some(WindowBounds::Windowed(Bounds::centered(
            None,
            size(px(620.0), px(540.0)),
            cx,
        ))),
        window_min_size: Some(size(px(520.0), px(420.0))),
        titlebar: Some(TitlebarOptions {
            title: Some("Add Download - Dart".into()),
            ..Default::default()
        }),
        focus: true,
        show: true,
        ..Default::default()
    };

    if let Ok((handle, _)) = gpui_kit::open_window(opts, cx, move |window, cx| {
        window.defer(cx, |window, _| {
            bring_window_to_front_once(window);
        });
        cx.new(|cx| AddDownloadWindow::new(manager, rt, window, cx))
    }) {
        *add_slot().lock() = Some(handle);
    }
}

pub struct AddDownloadWindow {
    manager: Arc<DownloadManager>,
    rt: tokio::runtime::Handle,
    url_input: Entity<InputState>,
    filename_input: Entity<InputState>,
    dir_input: Entity<InputState>,
    conns_input: Entity<InputState>,
    conns_selected: u8,
    checksum_input: Entity<InputState>,
    probe_msg: Option<String>,
    probing: bool,
    variants: Vec<StreamVariant>,
    selected_variant_idx: usize,
    torrent_probe: Option<TorrentProbe>,
    selected_torrent_files: Vec<bool>,
    ytdl_probe: Option<YtdlProbe>,
    ytdl_force: bool,
    ytdl_quality: String,
    ytdl_audio_only: bool,
    ytdl_audio_format: String,
    ytdl_embed_subs: bool,
    ytdl_auto_subs: bool,
    ytdl_sub_langs_input: Entity<InputState>,
    ytdl_embed_thumb: bool,
    ytdl_embed_meta: bool,
    selected_playlist_items: Vec<bool>,
    detected_kind: Option<DownloadKind>,
    probed_url: Option<String>,
    ytdlp_installed: bool,
    pending_headers: HashMap<String, String>,
}

impl AddDownloadWindow {
    pub fn new(
        manager: Arc<DownloadManager>,
        rt: tokio::runtime::Handle,
        window: &mut Window,
        cx: &mut Context<Self>,
    ) -> Self {
        let settings = manager.settings();
        let clip_url = cx
            .read_from_clipboard()
            .and_then(|item| item.text())
            .map(|t| t.trim().to_string())
            .filter(|t| is_valid_source(t))
            .unwrap_or_default();

        let url_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("https://..., YouTube/video URL, magnet:?..., or .torrent")
                .default_value(clip_url)
        });
        let filename_input =
            cx.new(|cx| InputState::new(window, cx).placeholder("Auto-detected from server, site, or torrent"));
        let dir_input = cx.new(|cx| {
            InputState::new(window, cx)
                .default_value(settings.default_save_dir.to_string_lossy().to_string())
        });
        let conns_input = cx.new(|cx| {
            InputState::new(window, cx).default_value(settings.default_max_connections.to_string())
        });
        let checksum_input = cx.new(|cx| {
            InputState::new(window, cx).placeholder("Optional MD5 (32) or SHA-256 (64) hex")
        });
        let ytdl_sub_langs_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("en.*,en or all")
                .default_value("en.*,en")
        });
        let default_ytdl_quality = settings
            .ytdl_default_format
            .clone()
            .filter(|s| !s.trim().is_empty())
            .unwrap_or_else(|| "best".to_string());

        let ytdlp_installed = manager.ytdlp_path().is_some();

        Self {
            manager,
            rt,
            url_input,
            filename_input,
            dir_input,
            conns_input,
            conns_selected: settings.default_max_connections,
            checksum_input,
            probe_msg: None,
            probing: false,
            variants: Vec::new(),
            selected_variant_idx: 0,
            torrent_probe: None,
            selected_torrent_files: Vec::new(),
            ytdl_probe: None,
            ytdl_force: false,
            ytdl_quality: default_ytdl_quality,
            ytdl_audio_only: false,
            ytdl_audio_format: "mp3".to_string(),
            ytdl_embed_subs: false,
            ytdl_auto_subs: false,
            ytdl_sub_langs_input,
            ytdl_embed_thumb: false,
            ytdl_embed_meta: settings.ytdl_embed_metadata,
            selected_playlist_items: Vec::new(),
            detected_kind: None,
            probed_url: None,
            ytdlp_installed,
            pending_headers: HashMap::new(),
        }
    }

    fn effective_detected_kind(&self, url: &str) -> Option<DownloadKind> {
        if self.probed_url.as_deref() == Some(url) {
            self.detected_kind
        } else {
            None
        }
    }

    fn reset_probe_state(&mut self) {
        self.variants.clear();
        self.selected_variant_idx = 0;
        self.torrent_probe = None;
        self.selected_torrent_files.clear();
        self.ytdl_probe = None;
        self.selected_playlist_items.clear();
        self.detected_kind = None;
        self.probed_url = None;
    }

    fn trigger_probe(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let url = self.url_input.read(cx).value().trim().to_string();
        if !is_valid_source(&url) {
            self.probe_msg = Some(
                "Enter a valid http(s):// URL, magnet:? link, or .torrent file path.".to_string(),
            );
            cx.notify();
            return;
        }
        self.probing = true;
        let is_torrent = is_torrent_source(&url, None);
        let is_ytdl = !is_torrent && (self.ytdl_force || is_ytdl_url(&url));
        self.probe_msg = Some(if is_torrent {
            "Inspecting torrent metadata...".to_string()
        } else if is_ytdl {
            "Inspecting media with yt-dlp...".to_string()
        } else {
            "Probing URL...".to_string()
        });
        self.reset_probe_state();
        self.ytdlp_installed = self.manager.ytdlp_path().is_some();
        let probed_url = url.clone();
        let headers = self.pending_headers.clone();
        let mgr = Arc::clone(&self.manager);
        let rt = self.rt.clone();
        let window_handle = window.window_handle();

        cx.spawn(async move |this, cx| {
            let res = rt
                .spawn(async move {
                    if is_torrent {
                        let tp = mgr.probe_torrent(&url, &headers).await?;
                        Ok::<_, anyhow::Error>(ProbeUiOutcome::Torrent(tp))
                    } else if is_ytdl {
                        let yp = mgr.probe_ytdl(&url, &headers, None).await?;
                        Ok(ProbeUiOutcome::Ytdl(yp))
                    } else if let Some(kind) = dart_engine::stream::detect_stream_kind(&url, None) {
                        let sp = DownloadManager::probe_stream(&url, &headers, Some(kind)).await?;
                        Ok(ProbeUiOutcome::Stream(sp))
                    } else {
                        let p = DownloadManager::probe_url(&url, &headers).await?;
                        Ok(ProbeUiOutcome::Http(p))
                    }
                })
                .await;

            let _ = cx.update_window(window_handle, |_, window, cx| {
                let _ = this.update(cx, |win, cx| {
                    win.probing = false;
                    match res {
                        Ok(Ok(ProbeUiOutcome::Http(p))) => {
                            win.detected_kind = Some(DownloadKind::Http);
                            win.probed_url = Some(probed_url);
                            if win.filename_input.read(cx).value().trim().is_empty() {
                                win.filename_input.update(cx, |st, cx| {
                                    st.set_value(p.filename.clone(), window, cx)
                                });
                            }
                            let size_str = p
                                .total_size
                                .map(format_bytes)
                                .unwrap_or_else(|| "Unknown size".to_string());
                            let rng = if p.supports_range {
                                "Resumable"
                            } else {
                                "Single-stream"
                            };
                            let msg = match p.server_info.as_ref().and_then(|s| s.compact_badge()) {
                                Some(badge) => {
                                    format!("{} • {} • {} • {}", p.filename, size_str, rng, badge)
                                }
                                None => format!("{} • {} • {}", p.filename, size_str, rng),
                            };
                            win.probe_msg = Some(msg);
                        }
                        Ok(Ok(ProbeUiOutcome::Stream(sp))) => {
                            win.detected_kind = Some(sp.kind);
                            win.probed_url = Some(probed_url);
                            if win.filename_input.read(cx).value().trim().is_empty() {
                                win.filename_input.update(cx, |st, cx| {
                                    st.set_value(sp.suggested_filename.clone(), window, cx)
                                });
                            }
                            win.variants = sp.variants;
                            win.selected_variant_idx = 0;
                            win.probe_msg = Some(format!(
                                "{:?} stream • {} variant(s)",
                                sp.kind,
                                win.variants.len().max(1)
                            ));
                        }
                        Ok(Ok(ProbeUiOutcome::Torrent(tp))) => {
                            win.detected_kind = Some(DownloadKind::Torrent);
                            win.probed_url = Some(probed_url);
                            if !tp.name.is_empty()
                                && win.filename_input.read(cx).value().trim().is_empty()
                            {
                                win.filename_input.update(cx, |st, cx| {
                                    st.set_value(tp.name.clone(), window, cx)
                                });
                            }
                            win.selected_torrent_files = vec![true; tp.files.len()];
                            let hash_short: String = tp.info_hash.chars().take(12).collect();
                            let priv_suffix = if tp.is_private { " • Private" } else { "" };
                            win.probe_msg = Some(format!(
                                "Torrent • {} • {} file(s) • {}{}",
                                format_bytes(tp.total_bytes),
                                tp.files.len().max(1),
                                hash_short,
                                priv_suffix,
                            ));
                            win.torrent_probe = Some(tp);
                        }
                        Ok(Ok(ProbeUiOutcome::Ytdl(yp))) => {
                            win.detected_kind = Some(DownloadKind::Ytdl);
                            win.probed_url = Some(probed_url);
                            if !yp.suggested_filename.is_empty()
                                && win.filename_input.read(cx).value().trim().is_empty()
                            {
                                win.filename_input.update(cx, |st, cx| {
                                    st.set_value(yp.suggested_filename.clone(), window, cx)
                                });
                            }
                            win.selected_playlist_items = vec![true; yp.entries.len()];
                            let mut parts = vec![yp.title.clone()];
                            if let Some(ref up) = yp.uploader {
                                parts.push(up.clone());
                            }
                            if let Some(dur) = yp.duration_secs {
                                parts.push(format_duration_short(dur));
                            }
                            if yp.is_playlist {
                                parts.push(format!("{} items", yp.entries.len()));
                            } else if !yp.formats.is_empty() {
                                parts.push(format!("{} formats", yp.formats.len()));
                            }
                            win.probe_msg = Some(parts.join(" • "));
                            win.ytdl_probe = Some(yp);
                        }
                        Ok(Err(e)) => {
                            win.probe_msg = Some(format!("Probe error: {e}"));
                        }
                        Err(e) => {
                            win.probe_msg = Some(format!("Probe failed: {e}"));
                        }
                    }
                    cx.notify();
                });
            });
        })
        .detach();
    }

    fn submit(&mut self, auto_start: bool, window: &mut Window, cx: &mut Context<Self>) {
        let url = self.url_input.read(cx).value().trim().to_string();
        if !is_valid_source(&url) {
            self.probe_msg = Some(
                "Please enter a valid http(s):// URL, magnet:? link, or .torrent file path."
                    .to_string(),
            );
            cx.notify();
            return;
        }
        let is_torrent = is_torrent_source(&url, None);
        let eff_kind = self.effective_detected_kind(&url);
        let is_ytdl = !is_torrent
            && (self.ytdl_force
                || eff_kind == Some(DownloadKind::Ytdl)
                || is_ytdl_url(&url));
        let probe_matches_url = self
            .torrent_probe
            .as_ref()
            .is_some_and(|p| p.source == url);

        let selected_files = if probe_matches_url {
            if let Some(ref tp) = self.torrent_probe {
                if !tp.files.is_empty() && tp.files.len() == self.selected_torrent_files.len() {
                    let chosen: Vec<usize> = tp
                        .files
                        .iter()
                        .zip(self.selected_torrent_files.iter())
                        .filter(|(_, sel)| **sel)
                        .map(|(f, _)| f.index)
                        .collect();
                    if chosen.is_empty() {
                        self.probe_msg =
                            Some("Select at least one file from the torrent.".to_string());
                        cx.notify();
                        return;
                    }
                    if chosen.len() < tp.files.len() {
                        Some(chosen)
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                None
            }
        } else {
            None
        };

        let dir_str = self.dir_input.read(cx).value().trim().to_string();
        let save_dir = if dir_str.is_empty() {
            self.manager.settings().default_save_dir
        } else {
            PathBuf::from(dir_str)
        };
        let filename =
            Some(self.filename_input.read(cx).value().trim().to_string()).filter(|s| !s.is_empty());
        let max_conns = self
            .conns_input
            .read(cx)
            .value()
            .trim()
            .parse::<u8>()
            .unwrap_or(self.conns_selected)
            .clamp(1, 32);
        let checksum = if is_torrent || is_ytdl {
            None
        } else {
            Some(self.checksum_input.read(cx).value().trim().to_string()).filter(|s| !s.is_empty())
        };
        let selected_variant = if is_torrent || is_ytdl {
            None
        } else {
            self.variants
                .get(self.selected_variant_idx)
                .map(|v| v.id.clone())
        };

        let ytdl_opts = if is_ytdl {
            let is_playlist = self
                .ytdl_probe
                .as_ref()
                .is_some_and(|p| p.url == url && p.is_playlist);
            let playlist_items = if is_playlist {
                if let Some(ref yp) = self.ytdl_probe {
                    let chosen: Vec<usize> = yp
                        .entries
                        .iter()
                        .zip(self.selected_playlist_items.iter())
                        .filter(|(_, sel)| **sel)
                        .map(|(e, _)| e.index)
                        .collect();
                    if chosen.is_empty() {
                        self.probe_msg =
                            Some("Select at least one item from the playlist.".to_string());
                        cx.notify();
                        return;
                    }
                    if chosen.len() < yp.entries.len() {
                        Some(compact_playlist_indices(&chosen))
                    } else {
                        None
                    }
                } else {
                    None
                }
            } else {
                None
            };
            let sub_langs = if self.ytdl_embed_subs {
                Some(self.ytdl_sub_langs_input.read(cx).value().trim().to_string())
                    .filter(|s| !s.is_empty())
            } else {
                None
            };
            Some(YtdlOptions {
                format_selector: if self.ytdl_audio_only {
                    None
                } else {
                    Some(self.ytdl_quality.clone())
                },
                audio_only: self.ytdl_audio_only,
                audio_format: if self.ytdl_audio_only {
                    Some(self.ytdl_audio_format.clone())
                } else {
                    None
                },
                embed_subtitles: self.ytdl_embed_subs,
                subtitle_langs: sub_langs,
                write_auto_subs: self.ytdl_auto_subs,
                embed_thumbnail: self.ytdl_embed_thumb,
                embed_metadata: self.ytdl_embed_meta,
                playlist_items,
                is_playlist,
                output_template: None,
                cookies_from_browser: None,
            })
        } else {
            None
        };

        let mut req = DownloadRequest::new(url, save_dir);
        req.filename = filename;
        req.max_connections = max_conns;
        req.expected_checksum = checksum;
        req.auto_start = auto_start;
        req.kind = if is_torrent {
            Some(DownloadKind::Torrent)
        } else if is_ytdl {
            Some(DownloadKind::Ytdl)
        } else {
            eff_kind.filter(|k| !matches!(k, DownloadKind::Torrent | DownloadKind::Ytdl))
        };
        req.selected_variant = selected_variant;
        req.selected_files = selected_files;
        req.ytdl = ytdl_opts;
        req.headers = self.pending_headers.clone();

        let id = self.manager.add_download(req);
        if auto_start && self.manager.settings().auto_open_progress_dialog {
            open_progress_dialog(id, Arc::clone(&self.manager), cx);
        }

        *add_slot().lock() = None;
        window.remove_window();
    }
}

impl Render for AddDownloadWindow {
    fn render(&mut self, _window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let theme = cx.theme();
        let bg = theme.background;
        let sidebar_bg = theme.sidebar;
        let card_bg = theme.secondary;
        let border_col = theme.border;
        let muted = theme.muted_foreground;
        let fg = theme.foreground;
        let primary = theme.primary;
        let primary_fg = theme.primary_foreground;
        let list_hover = theme.list_hover;
        let torrent_accent = hex(0x1EA896);
        let ytdl_accent = hex(0xE14B68);

        let cur_url = self.url_input.read(cx).value();
        let trimmed_url = cur_url.trim();
        let eff_kind = self.effective_detected_kind(trimmed_url);
        let is_torrent =
            is_torrent_source(trimmed_url, None) || eff_kind == Some(DownloadKind::Torrent);
        let is_ytdl = !is_torrent
            && (self.ytdl_force
                || eff_kind == Some(DownloadKind::Ytdl)
                || is_ytdl_url(trimmed_url));
        let ytdlp_installed = self.ytdlp_installed;

        let variant_buttons: Vec<_> = self
            .variants
            .iter()
            .enumerate()
            .map(|(idx, v)| {
                let sel = self.selected_variant_idx == idx;
                Button::new(SharedString::from(format!("add-var-{idx}")))
                    .xsmall()
                    .with_variant(if sel {
                        ButtonVariant::Primary
                    } else {
                        ButtonVariant::Secondary
                    })
                    .label(v.label.clone())
                    .on_click(cx.listener(move |this, _, _, cx| {
                        this.selected_variant_idx = idx;
                        cx.notify();
                    }))
            })
            .collect();

        let conn_presets: Vec<_> = [4u8, 8, 16, 32]
            .into_iter()
            .map(|c| {
                Button::new(SharedString::from(format!("add-c-{c}")))
                    .xsmall()
                    .with_variant(if self.conns_selected == c {
                        ButtonVariant::Primary
                    } else {
                        ButtonVariant::Secondary
                    })
                    .label(c.to_string())
                    .on_click(cx.listener(move |this, _, window, cx| {
                        this.conns_selected = c;
                        this.conns_input
                            .update(cx, |st, cx| st.set_value(c.to_string(), window, cx));
                        cx.notify();
                    }))
            })
            .collect();

        let torrent_files_section: Option<AnyElement> = self.torrent_probe.as_ref().and_then(|tp| {
            if tp.files.is_empty() {
                return None;
            }
            let total_files = tp.files.len();
            let mut selected_count = 0usize;
            let mut selected_bytes = 0u64;
            for (f, &sel) in tp.files.iter().zip(self.selected_torrent_files.iter()) {
                if sel {
                    selected_count += 1;
                    selected_bytes = selected_bytes.saturating_add(f.length);
                }
            }
            let list_h = ((total_files as f32) * 24.0 + 8.0).clamp(40.0, 144.0);

            let rows: Vec<AnyElement> = tp
                .files
                .iter()
                .enumerate()
                .map(|(idx, f)| {
                    let checked = self
                        .selected_torrent_files
                        .get(idx)
                        .copied()
                        .unwrap_or(true);
                    h_flex()
                        .id(SharedString::from(format!("add-tf-{idx}")))
                        .h(px(23.0))
                        .px_2()
                        .rounded_sm()
                        .items_center()
                        .gap_2()
                        .cursor_pointer()
                        .hover(move |h| h.bg(list_hover))
                        .on_click(cx.listener(move |this, _, _, cx| {
                            if let Some(slot) = this.selected_torrent_files.get_mut(idx) {
                                *slot = !*slot;
                                cx.notify();
                            }
                        }))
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
                                    b.child(ui_icon(ICON_CHECK, 10.0, primary_fg))
                                }),
                        )
                        .child(
                            div()
                                .flex_1()
                                .min_w_0()
                                .text_xs()
                                .text_color(if checked { fg } else { muted })
                                .truncate()
                                .child(f.path.clone()),
                        )
                        .child(
                            div()
                                .font_family("Consolas")
                                .text_xs()
                                .text_color(muted)
                                .flex_shrink_0()
                                .child(format_bytes(f.length)),
                        )
                        .into_any_element()
                })
                .collect();

            Some(
                v_flex()
                    .gap_1()
                    .child(
                        h_flex()
                            .justify_between()
                            .items_center()
                            .child(
                                div().text_xs().text_color(muted).child(format!(
                                    "Files ({selected_count} / {total_files} selected • {})",
                                    format_bytes(selected_bytes)
                                )),
                            )
                            .child(
                                h_flex()
                                    .gap_1()
                                    .child(
                                        Button::new("add-tf-all")
                                            .ghost()
                                            .xsmall()
                                            .label("All")
                                            .on_click(cx.listener(|this, _, _, cx| {
                                                for s in &mut this.selected_torrent_files {
                                                    *s = true;
                                                }
                                                cx.notify();
                                            })),
                                    )
                                    .child(
                                        Button::new("add-tf-none")
                                            .ghost()
                                            .xsmall()
                                            .label("None")
                                            .on_click(cx.listener(|this, _, _, cx| {
                                                for s in &mut this.selected_torrent_files {
                                                    *s = false;
                                                }
                                                cx.notify();
                                            })),
                                    ),
                            ),
                    )
                    .child(
                        div()
                            .id("add-torrent-files-scroll")
                            .h(px(list_h))
                            .rounded_md()
                            .bg(card_bg)
                            .border_1()
                            .border_color(border_col)
                            .overflow_y_scrollbar()
                            .p_1()
                            .child(v_flex().gap_0p5().children(rows)),
                    )
                    .into_any_element(),
            )
        });

        let ytdl_options_section: Option<AnyElement> = if is_ytdl {
            let quality_presets = [
                ("best", "Best"),
                ("1080p", "1080p"),
                ("720p", "720p"),
                ("480p", "480p"),
            ];
            let quality_btns: Vec<_> = quality_presets
                .into_iter()
                .map(|(val, lbl)| {
                    let active = !self.ytdl_audio_only && self.ytdl_quality == val;
                    let val_s = val.to_string();
                    Button::new(SharedString::from(format!("ytdl-q-{val}")))
                        .xsmall()
                        .with_variant(if active {
                            ButtonVariant::Primary
                        } else {
                            ButtonVariant::Secondary
                        })
                        .label(lbl)
                        .on_click(cx.listener(move |this, _, _, cx| {
                            this.ytdl_audio_only = false;
                            this.ytdl_quality = val_s.clone();
                            cx.notify();
                        }))
                })
                .collect();

            let audio_fmt_btns: Vec<_> = ["mp3", "m4a", "opus", "flac"]
                .into_iter()
                .map(|fmt| {
                    let active = self.ytdl_audio_format == fmt;
                    let fmt_s = fmt.to_string();
                    Button::new(SharedString::from(format!("ytdl-af-{fmt}")))
                        .xsmall()
                        .with_variant(if active {
                            ButtonVariant::Primary
                        } else {
                            ButtonVariant::Secondary
                        })
                        .label(fmt.to_ascii_uppercase())
                        .on_click(cx.listener(move |this, _, _, cx| {
                            this.ytdl_audio_format = fmt_s.clone();
                            cx.notify();
                        }))
                })
                .collect();

            let playlist_section: Option<AnyElement> = self.ytdl_probe.as_ref().and_then(|yp| {
                if !yp.is_playlist || yp.entries.is_empty() {
                    return None;
                }
                let total = yp.entries.len();
                let selected_count = self.selected_playlist_items.iter().filter(|&&s| s).count();
                let list_h = ((total as f32) * 24.0 + 8.0).clamp(48.0, 128.0);
                let rows: Vec<AnyElement> = yp
                    .entries
                    .iter()
                    .enumerate()
                    .map(|(idx, e)| {
                        let checked = self
                            .selected_playlist_items
                            .get(idx)
                            .copied()
                            .unwrap_or(true);
                        h_flex()
                            .id(SharedString::from(format!("add-ytp-{idx}")))
                            .h(px(23.0))
                            .px_2()
                            .rounded_sm()
                            .items_center()
                            .gap_2()
                            .cursor_pointer()
                            .hover(move |h| h.bg(list_hover))
                            .on_click(cx.listener(move |this, _, _, cx| {
                                if let Some(slot) = this.selected_playlist_items.get_mut(idx) {
                                    *slot = !*slot;
                                    cx.notify();
                                }
                            }))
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
                                        b.child(ui_icon(ICON_CHECK, 10.0, primary_fg))
                                    }),
                            )
                            .child(
                                div()
                                    .w(px(24.0))
                                    .font_family("Consolas")
                                    .text_xs()
                                    .text_color(muted)
                                    .flex_shrink_0()
                                    .child(format!("{}.", e.index)),
                            )
                            .child(
                                div()
                                    .flex_1()
                                    .min_w_0()
                                    .text_xs()
                                    .text_color(if checked { fg } else { muted })
                                    .truncate()
                                    .child(e.title.clone()),
                            )
                            .when_some(e.duration_secs, |r, d| {
                                r.child(
                                    div()
                                        .font_family("Consolas")
                                        .text_xs()
                                        .text_color(muted)
                                        .flex_shrink_0()
                                        .child(format_duration_short(d)),
                                )
                            })
                            .into_any_element()
                    })
                    .collect();

                Some(
                    v_flex()
                        .gap_1()
                        .child(
                            h_flex()
                                .justify_between()
                                .items_center()
                                .child(
                                    div().text_xs().text_color(muted).child(format!(
                                        "Playlist ({selected_count} / {total} selected)"
                                    )),
                                )
                                .child(
                                    h_flex()
                                        .gap_1()
                                        .child(
                                            Button::new("add-ytp-all")
                                                .ghost()
                                                .xsmall()
                                                .label("All")
                                                .on_click(cx.listener(|this, _, _, cx| {
                                                    for s in &mut this.selected_playlist_items {
                                                        *s = true;
                                                    }
                                                    cx.notify();
                                                })),
                                        )
                                        .child(
                                            Button::new("add-ytp-none")
                                                .ghost()
                                                .xsmall()
                                                .label("None")
                                                .on_click(cx.listener(|this, _, _, cx| {
                                                    for s in &mut this.selected_playlist_items {
                                                        *s = false;
                                                    }
                                                    cx.notify();
                                                })),
                                        ),
                                ),
                        )
                        .child(
                            div()
                                .id("add-ytdl-playlist-scroll")
                                .h(px(list_h))
                                .rounded_md()
                                .bg(card_bg)
                                .border_1()
                                .border_color(border_col)
                                .overflow_y_scrollbar()
                                .p_1()
                                .child(v_flex().gap_0p5().children(rows)),
                        )
                        .into_any_element(),
                )
            });

            Some(
                v_flex()
                    .gap_2()
                    .p_2p5()
                    .rounded_md()
                    .bg(card_bg)
                    .border_1()
                    .border_color(border_col)
                    .when(!ytdlp_installed, |col| {
                        col.child(
                            div()
                                .text_xs()
                                .text_color(hex(0xDC4C46))
                                .child("yt-dlp is not installed yet — install it in Settings -> System & Browser."),
                        )
                    })
                    .child(
                        h_flex()
                            .items_center()
                            .gap_1p5()
                            .flex_wrap()
                            .child(div().text_xs().text_color(muted).child("Quality:"))
                            .children(quality_btns)
                            .child(
                                Button::new("ytdl-q-audio")
                                    .xsmall()
                                    .with_variant(if self.ytdl_audio_only {
                                        ButtonVariant::Primary
                                    } else {
                                        ButtonVariant::Secondary
                                    })
                                    .label("Audio Only")
                                    .on_click(cx.listener(|this, _, _, cx| {
                                        this.ytdl_audio_only = true;
                                        cx.notify();
                                    })),
                            ),
                    )
                    .when(self.ytdl_audio_only, |col| {
                        col.child(
                            h_flex()
                                .items_center()
                                .gap_1p5()
                                .child(div().text_xs().text_color(muted).child("Audio format:"))
                                .children(audio_fmt_btns),
                        )
                    })
                    .child(
                        h_flex()
                            .items_center()
                            .gap_1p5()
                            .flex_wrap()
                            .child(
                                Button::new("ytdl-opt-subs")
                                    .xsmall()
                                    .with_variant(if self.ytdl_embed_subs {
                                        ButtonVariant::Primary
                                    } else {
                                        ButtonVariant::Secondary
                                    })
                                    .label("Subtitles")
                                    .on_click(cx.listener(|this, _, _, cx| {
                                        this.ytdl_embed_subs = !this.ytdl_embed_subs;
                                        cx.notify();
                                    })),
                            )
                            .when(self.ytdl_embed_subs, |row| {
                                row.child(
                                    Button::new("ytdl-opt-autosubs")
                                        .xsmall()
                                        .with_variant(if self.ytdl_auto_subs {
                                            ButtonVariant::Primary
                                        } else {
                                            ButtonVariant::Secondary
                                        })
                                        .label("Auto-subs")
                                        .on_click(cx.listener(|this, _, _, cx| {
                                            this.ytdl_auto_subs = !this.ytdl_auto_subs;
                                            cx.notify();
                                        })),
                                )
                            })
                            .child(
                                Button::new("ytdl-opt-thumb")
                                    .xsmall()
                                    .with_variant(if self.ytdl_embed_thumb {
                                        ButtonVariant::Primary
                                    } else {
                                        ButtonVariant::Secondary
                                    })
                                    .label("Thumbnail")
                                    .on_click(cx.listener(|this, _, _, cx| {
                                        this.ytdl_embed_thumb = !this.ytdl_embed_thumb;
                                        cx.notify();
                                    })),
                            )
                            .child(
                                Button::new("ytdl-opt-meta")
                                    .xsmall()
                                    .with_variant(if self.ytdl_embed_meta {
                                        ButtonVariant::Primary
                                    } else {
                                        ButtonVariant::Secondary
                                    })
                                    .label("Metadata")
                                    .on_click(cx.listener(|this, _, _, cx| {
                                        this.ytdl_embed_meta = !this.ytdl_embed_meta;
                                        cx.notify();
                                    })),
                            ),
                    )
                    .when(self.ytdl_embed_subs, |col| {
                        col.child(
                            h_flex()
                                .items_center()
                                .gap_2()
                                .child(
                                    div()
                                        .text_xs()
                                        .text_color(muted)
                                        .flex_shrink_0()
                                        .child("Subtitle langs:"),
                                )
                                .child(
                                    div()
                                        .flex_1()
                                        .child(Input::new(&self.ytdl_sub_langs_input).xsmall()),
                                ),
                        )
                    })
                    .when_some(playlist_section, |col, el| col.child(el))
                    .into_any_element(),
            )
        } else {
            None
        };

        v_flex()
            .size_full()
            .bg(bg)
            .text_color(fg)
            .child(
                v_flex()
                    .flex_1()
                    .min_h_0()
                    .p_5()
                    .gap_3()
                    .overflow_y_scrollbar()
                    .child(
                        v_flex()
                            .gap_1()
                            .child(
                                h_flex()
                                    .justify_between()
                                    .items_center()
                                    .child(
                                        h_flex()
                                            .items_center()
                                            .gap_1p5()
                                            .child(
                                                div()
                                                    .text_xs()
                                                    .text_color(muted)
                                                    .child("URL / Magnet / .torrent"),
                                            )
                                            .when(is_torrent, |row| {
                                                row.child(
                                                    div()
                                                        .px_1p5()
                                                        .rounded_sm()
                                                        .bg(torrent_accent.opacity(0.16))
                                                        .border_1()
                                                        .border_color(torrent_accent.opacity(0.35))
                                                        .text_xs()
                                                        .font_weight(FontWeight::SEMIBOLD)
                                                        .text_color(torrent_accent)
                                                        .child("TORRENT"),
                                                )
                                            })
                                            .when(is_ytdl, |row| {
                                                row.child(
                                                    div()
                                                        .px_1p5()
                                                        .rounded_sm()
                                                        .bg(ytdl_accent.opacity(0.16))
                                                        .border_1()
                                                        .border_color(ytdl_accent.opacity(0.35))
                                                        .text_xs()
                                                        .font_weight(FontWeight::SEMIBOLD)
                                                        .text_color(ytdl_accent)
                                                        .child("YTDL"),
                                                )
                                            }),
                                    )
                                    .child(
                                        h_flex()
                                            .gap_1()
                                            .when(!is_torrent, |row| {
                                                row.child(
                                                    Button::new("add-force-ytdl-btn")
                                                        .xsmall()
                                                        .with_variant(if self.ytdl_force {
                                                            ButtonVariant::Primary
                                                        } else {
                                                            ButtonVariant::Secondary
                                                        })
                                                        .label("Use yt-dlp")
                                                        .on_click(cx.listener(|this, _, _, cx| {
                                                            this.ytdl_force = !this.ytdl_force;
                                                            if !this.ytdl_force
                                                                && this.detected_kind
                                                                    == Some(DownloadKind::Ytdl)
                                                            {
                                                                this.detected_kind = None;
                                                                this.probed_url = None;
                                                                this.ytdl_probe = None;
                                                                this.selected_playlist_items
                                                                    .clear();
                                                            }
                                                            cx.notify();
                                                        })),
                                                )
                                            })
                                            .child(
                                                Button::new("add-browse-torrent-btn")
                                                    .ghost()
                                                    .xsmall()
                                                    .icon(btn_icon(ICON_FILE))
                                                    .label("Browse .torrent")
                                                    .on_click(cx.listener(|this, _, window, cx| {
                                                        if let Some(file) = rfd::FileDialog::new()
                                                            .add_filter("BitTorrent files", &["torrent"])
                                                            .pick_file()
                                                        {
                                                            let path_str =
                                                                file.to_string_lossy().to_string();
                                                            this.url_input.update(cx, |st, cx| {
                                                                st.set_value(path_str, window, cx)
                                                            });
                                                            this.filename_input.update(cx, |st, cx| {
                                                                st.set_value("", window, cx)
                                                            });
                                                            this.trigger_probe(window, cx);
                                                        }
                                                    })),
                                            ),
                                    ),
                            )
                            .child(
                                h_flex()
                                    .gap_1p5()
                                    .child(div().flex_1().child(Input::new(&self.url_input).small()))
                                    .child(
                                        Button::new("add-paste-btn")
                                            .secondary()
                                            .small()
                                            .icon(btn_icon(ICON_COPY))
                                            .tooltip("Paste from Clipboard")
                                            .on_click(cx.listener(|this, _, window, cx| {
                                                if let Some(txt) = cx
                                                    .read_from_clipboard()
                                                    .and_then(|item| item.text())
                                                {
                                                    let cleaned = txt.trim().to_string();
                                                    this.reset_probe_state();
                                                    this.probe_msg = None;
                                                    this.url_input.update(cx, |st, cx| {
                                                        st.set_value(cleaned, window, cx)
                                                    });
                                                    cx.notify();
                                                }
                                            })),
                                    )
                                    .child(
                                        Button::new("add-probe-btn")
                                            .secondary()
                                            .small()
                                            .icon(btn_icon(ICON_SEARCH))
                                            .label(if self.probing { "Probing..." } else { "Probe" })
                                            .on_click(cx.listener(|this, _, window, cx| {
                                                this.trigger_probe(window, cx);
                                            })),
                                    ),
                            ),
                    )
                    .when_some(self.probe_msg.clone(), |this, msg| {
                        this.child(
                            div()
                                .px_2p5()
                                .py_1p5()
                                .rounded_md()
                                .bg(card_bg)
                                .border_1()
                                .border_color(border_col)
                                .text_xs()
                                .truncate()
                                .child(msg),
                        )
                    })
                    .when(!variant_buttons.is_empty(), |this| {
                        this.child(
                            v_flex()
                                .gap_1()
                                .child(div().text_xs().text_color(muted).child("Stream Quality"))
                                .child(h_flex().flex_wrap().gap_1p5().children(variant_buttons)),
                        )
                    })
                    .when_some(torrent_files_section, |this, el| this.child(el))
                    .when_some(ytdl_options_section, |this, el| this.child(el))
                    .child(
                        h_flex()
                            .gap_3()
                            .child(
                                v_flex()
                                    .flex_1()
                                    .gap_1()
                                    .child(div().text_xs().text_color(muted).child(if is_torrent || is_ytdl {
                                        "Name (optional)"
                                    } else {
                                        "Filename"
                                    }))
                                    .child(Input::new(&self.filename_input).small()),
                            )
                            .when(!is_torrent, |row| {
                                row.child(
                                    v_flex()
                                        .w(px(195.0))
                                        .gap_1()
                                        .child(
                                            div().text_xs().text_color(muted).child("Connections"),
                                        )
                                        .child(
                                            h_flex()
                                                .gap_1()
                                                .items_center()
                                                .children(conn_presets)
                                                .child(
                                                    div()
                                                        .flex_1()
                                                        .child(Input::new(&self.conns_input).xsmall()),
                                                ),
                                        ),
                                )
                            }),
                    )
                    .child(
                        v_flex()
                            .gap_1()
                            .child(div().text_xs().text_color(muted).child("Save to"))
                            .child(
                                h_flex()
                                    .gap_2()
                                    .child(div().flex_1().child(Input::new(&self.dir_input).small()))
                                    .child(
                                        Button::new("add-browse-btn")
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
                    .when(!is_torrent && !is_ytdl, |col| {
                        col.child(
                            v_flex()
                                .gap_1()
                                .child(
                                    div()
                                        .text_xs()
                                        .text_color(muted)
                                        .child("Checksum (optional)"),
                                )
                                .child(Input::new(&self.checksum_input).small()),
                        )
                    }),
            )
            .child(
                h_flex()
                    .px_5()
                    .py_2p5()
                    .bg(sidebar_bg)
                    .border_t_1()
                    .border_color(border_col)
                    .justify_end()
                    .items_center()
                    .gap_2()
                    .child(
                        Button::new("add-cancel-btn")
                            .secondary()
                            .small()
                            .label("Cancel")
                            .on_click(|_, window, _| {
                                *add_slot().lock() = None;
                                window.remove_window();
                            }),
                    )
                    .child(
                        Button::new("add-paused-btn")
                            .secondary()
                            .small()
                            .icon(btn_icon(ICON_PAUSE))
                            .label("Add Paused")
                            .on_click(cx.listener(|this, _, window, cx| {
                                this.submit(false, window, cx);
                            })),
                    )
                    .child(
                        Button::new("add-start-btn")
                            .primary()
                            .small()
                            .icon(btn_icon(ICON_PLAY))
                            .label("Download")
                            .on_click(cx.listener(|this, _, window, cx| {
                                this.submit(true, window, cx);
                            })),
                    ),
            )
    }
}
