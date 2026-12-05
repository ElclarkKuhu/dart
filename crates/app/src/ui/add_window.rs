use crate::platform::bring_window_to_front_once;
use crate::ui::format::format_bytes;
use crate::ui::icons::{
    ICON_CHECK, ICON_COPY, ICON_FILE, ICON_FOLDER_OPEN, ICON_PAUSE, ICON_PLAY, ICON_SEARCH,
    btn_icon, ui_icon,
};
use crate::ui::progress_dialog::open_progress_dialog;
use crate::ui::theme::hex;
use dart_engine::{
    DownloadKind, DownloadManager, DownloadRequest, StreamVariant, TorrentProbe, is_torrent_source,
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
            size(px(580.0), px(470.0)),
            cx,
        ))),
        window_min_size: Some(size(px(500.0), px(390.0))),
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
    detected_kind: Option<DownloadKind>,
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
                .placeholder("https://..., magnet:?xt=urn:btih:..., or path to .torrent")
                .default_value(clip_url)
        });
        let filename_input =
            cx.new(|cx| InputState::new(window, cx).placeholder("Auto-detected from server or torrent"));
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
            detected_kind: None,
            pending_headers: HashMap::new(),
        }
    }

    fn reset_probe_state(&mut self) {
        self.variants.clear();
        self.selected_variant_idx = 0;
        self.torrent_probe = None;
        self.selected_torrent_files.clear();
        self.detected_kind = None;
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
        self.probe_msg = Some(if is_torrent {
            "Inspecting torrent metadata...".to_string()
        } else {
            "Probing URL...".to_string()
        });
        self.reset_probe_state();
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
        let checksum = if is_torrent {
            None
        } else {
            Some(self.checksum_input.read(cx).value().trim().to_string()).filter(|s| !s.is_empty())
        };
        let selected_variant = if is_torrent {
            None
        } else {
            self.variants
                .get(self.selected_variant_idx)
                .map(|v| v.id.clone())
        };

        let mut req = DownloadRequest::new(url, save_dir);
        req.filename = filename;
        req.max_connections = max_conns;
        req.expected_checksum = checksum;
        req.auto_start = auto_start;
        req.kind = if is_torrent {
            Some(DownloadKind::Torrent)
        } else {
            self.detected_kind.filter(|k| *k != DownloadKind::Torrent)
        };
        req.selected_variant = selected_variant;
        req.selected_files = selected_files;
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

        let cur_url = self.url_input.read(cx).value();
        let is_torrent = is_torrent_source(cur_url.trim(), None)
            || self.detected_kind == Some(DownloadKind::Torrent);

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
                                            }),
                                    )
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
                    .child(
                        h_flex()
                            .gap_3()
                            .child(
                                v_flex()
                                    .flex_1()
                                    .gap_1()
                                    .child(div().text_xs().text_color(muted).child(if is_torrent {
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
                    .when(!is_torrent, |col| {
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
