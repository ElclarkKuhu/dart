use dart_engine::DownloadKind;
use gpui_kit::component::Icon;
use gpui_kit::{Hsla, IntoElement, Styled as _, hsla, px, svg};

pub const ICON_DOWNLOAD: &str = "icons/download.svg";
pub const ICON_PLAY: &str = "icons/play.svg";
pub const ICON_PAUSE: &str = "icons/pause.svg";
pub const ICON_PLUS: &str = "icons/plus.svg";
pub const ICON_SETTINGS: &str = "icons/settings.svg";
pub const ICON_FOLDER_OPEN: &str = "icons/folder-open.svg";
pub const ICON_DELETE: &str = "icons/delete.svg";
pub const ICON_SEARCH: &str = "icons/search.svg";
pub const ICON_COPY: &str = "icons/copy.svg";
pub const ICON_LINK: &str = "icons/link.svg";
pub const ICON_CHECK: &str = "icons/check.svg";
pub const ICON_CHECK_CHECK: &str = "icons/check-check.svg";
pub const ICON_CIRCLE_CHECK: &str = "icons/circle-check.svg";
pub const ICON_TRIANGLE_ALERT: &str = "icons/triangle-alert.svg";
pub const ICON_CLOSE: &str = "icons/close.svg";
pub const ICON_ACTIVITY: &str = "icons/activity.svg";
pub const ICON_GAUGE: &str = "icons/gauge.svg";
pub const ICON_HARD_DRIVE: &str = "icons/hard-drive.svg";
pub const ICON_FILM: &str = "icons/film.svg";
pub const ICON_CLOCK: &str = "icons/clock.svg";
pub const ICON_SLIDERS: &str = "icons/sliders-horizontal.svg";
pub const ICON_EXTERNAL_LINK: &str = "icons/external-link.svg";
pub const ICON_INBOX: &str = "icons/inbox.svg";
pub const ICON_FILE: &str = "icons/file.svg";
pub const ICON_FILE_ARCHIVE: &str = "icons/file-archive.svg";
pub const ICON_FILE_TEXT: &str = "icons/file-text.svg";
pub const ICON_GLOBE: &str = "icons/globe.svg";
pub const ICON_SHIELD_CHECK: &str = "icons/shield-check.svg";
pub const ICON_ROTATE_CW: &str = "icons/rotate-cw.svg";
pub const ICON_CHEVRON_DOWN: &str = "icons/chevron-down.svg";
pub const ICON_CHEVRON_UP: &str = "icons/chevron-up.svg";
pub const ICON_PANEL_BOTTOM: &str = "icons/panel-bottom.svg";
pub const ICON_PANEL_BOTTOM_OPEN: &str = "icons/panel-bottom-open.svg";

pub fn ui_icon(path: &'static str, size_px: f32, color: Hsla) -> impl IntoElement {
    svg()
        .path(path)
        .size(px(size_px))
        .text_color(color)
        .flex_shrink_0()
}

pub fn btn_icon(path: &'static str) -> Icon {
    Icon::empty().path(path)
}

pub fn file_type_icon(filename: &str, kind: DownloadKind) -> (&'static str, Hsla) {
    if kind == DownloadKind::Torrent {
        return (ICON_GLOBE, hsla(168.0 / 360.0, 0.70, 0.44, 1.0));
    }
    if kind == DownloadKind::Ytdl {
        return (ICON_FILM, hsla(350.0 / 360.0, 0.80, 0.62, 1.0));
    }
    if matches!(kind, DownloadKind::Hls | DownloadKind::Dash) {
        return (ICON_FILM, hsla(270.0 / 360.0, 0.78, 0.65, 1.0));
    }
    let ext = filename
        .rsplit('.')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    match ext.as_str() {
        "mp4" | "mkv" | "webm" | "mov" | "avi" | "ts" | "m4v" => {
            (ICON_FILM, hsla(270.0 / 360.0, 0.78, 0.65, 1.0))
        }
        "zip" | "7z" | "rar" | "tar" | "gz" | "bz2" | "xz" | "zst" => {
            (ICON_FILE_ARCHIVE, hsla(38.0 / 360.0, 0.90, 0.56, 1.0))
        }
        "exe" | "msi" | "iso" | "img" | "bin" | "dmg" | "apk" => {
            (ICON_HARD_DRIVE, hsla(199.0 / 360.0, 0.90, 0.54, 1.0))
        }
        "pdf" | "txt" | "md" | "json" | "csv" | "xml" | "log" => {
            (ICON_FILE_TEXT, hsla(152.0 / 360.0, 0.68, 0.48, 1.0))
        }
        _ => (ICON_FILE, hsla(215.0 / 360.0, 0.22, 0.62, 1.0)),
    }
}
