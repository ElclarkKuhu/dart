#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod ipc;
mod platform;
mod ui;
mod updater_state;

use dart_engine::DownloadManager;
use gpui_kit::*;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use ui::main_window::MainWindow;
use ui::theme::apply_native_theme;
use updater_state::AppUpdater;

#[derive(Debug, Default, PartialEq, Eq)]
struct LaunchArgs {
    background: bool,
    torrent_sources: Vec<String>,
}

fn parse_launch_args(args: &[String]) -> LaunchArgs {
    let mut parsed = LaunchArgs::default();
    for arg in args.iter().skip(1) {
        let trimmed = arg.trim();
        if trimmed.is_empty() {
            continue;
        }
        if matches!(trimmed, "--background" | "--hidden" | "--minimized") {
            parsed.background = true;
            continue;
        }
        if dart_engine::is_torrent_source(trimmed, None) {
            parsed.torrent_sources.push(trimmed.to_string());
        }
    }
    parsed
}

fn try_forward_to_running_instance(data_dir: &std::path::Path, launch: &LaunchArgs) -> bool {
    if !launch.torrent_sources.is_empty() {
        let mut forwarded = false;
        for source in &launch.torrent_sources {
            let payload = serde_json::json!({
                "type": "add_download",
                "url": source,
                "filename": serde_json::Value::Null,
                "headers": {},
                "kind": "Torrent",
            });
            let ok = ipc::send_ipc_to_running(data_dir, &payload)
                .and_then(|v| v.get("ok").and_then(|b| b.as_bool()))
                .unwrap_or(false);
            if !ok {
                return false;
            }
            forwarded = true;
        }
        return forwarded;
    }

    let payload = if launch.background {
        serde_json::json!({ "type": "ping" })
    } else {
        serde_json::json!({ "type": "focus" })
    };
    ipc::send_ipc_to_running(data_dir, &payload)
        .and_then(|v| v.get("ok").and_then(|b| b.as_bool()))
        .unwrap_or(false)
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    if let Some(parsed) = dart_engine::updater::parse_apply_update_args(&args) {
        match parsed.and_then(|a| dart_engine::updater::apply_staged_update(&a)) {
            Ok(()) => std::process::exit(0),
            Err(err) => {
                eprintln!("Dart self-update failed: {err:#}");
                std::process::exit(1);
            }
        }
    }

    let launch = parse_launch_args(&args);
    let data_dir = dart_engine::default_data_dir();

    let _single_instance_guard = match platform::SingleInstanceGuard::acquire() {
        Some(guard) => {
            // Fallback check for non-Windows or an older running instance without the mutex.
            if try_forward_to_running_instance(&data_dir, &launch) {
                std::process::exit(0);
            }
            guard
        }
        None => {
            // Another Dart instance already holds the OS mutex (or is still booting its IPC server).
            // Grant foreground focus permission and retry forwarding until it is ready, then exit.
            if !launch.background {
                platform::allow_foreground_handoff();
            }
            for _ in 0..25 {
                if try_forward_to_running_instance(&data_dir, &launch) {
                    break;
                }
                std::thread::sleep(std::time::Duration::from_millis(120));
            }
            std::process::exit(0);
        }
    };

    std::thread::spawn(dart_engine::updater::cleanup_old_update_temps);

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    std::thread::spawn(|| match platform::ensure_native_host_registered() {
        Ok(true) => tracing::info!("Auto-registered browser Native Messaging host"),
        Ok(false) => {}
        Err(err) => tracing::warn!("Could not auto-register Native Messaging host: {}", err),
    });

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("Failed to start Tokio runtime");

    let rt_handle = rt.handle().clone();
    let manager = DownloadManager::new(rt_handle.clone());
    let ipc_bridge = ipc::IpcBridge::new();
    let updater = AppUpdater::new();
    let quitting = Arc::new(AtomicBool::new(false));

    let start_hidden = launch.background || !launch.torrent_sources.is_empty();
    for source in launch.torrent_sources {
        ipc_bridge.push(ipc::IpcCommand::AddDownload {
            url: source,
            filename: None,
            headers: std::collections::HashMap::new(),
            kind: dart_engine::DownloadKind::Torrent,
            ytdl: None,
            ytdl_embed_metadata_unset: false,
        });
    }

    let ipc_data_dir = manager.data_dir().clone();
    {
        let bridge = Arc::clone(&ipc_bridge);
        let mgr = Arc::clone(&manager);
        if let Err(err) = rt.block_on(ipc::start_ipc_server(ipc_data_dir.clone(), bridge, mgr)) {
            tracing::error!("Failed to start IPC server: {}", err);
        }
    }

    let dark_mode = manager.settings().dark_mode;

    gpui_kit::application()
        .with_assets(gpui_kit::assets::AllAssets)
        .run(move |cx| {
            gpui_kit::init(cx);
            apply_native_theme(dark_mode, cx);

            let opts = WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(Bounds::centered(
                    None,
                    size(px(1160.0), px(740.0)),
                    cx,
                ))),
                window_min_size: Some(size(px(860.0), px(540.0))),
                titlebar: Some(TitlebarOptions {
                    title: Some("Dart".into()),
                    ..Default::default()
                }),
                focus: !start_hidden,
                show: !start_hidden,
                ..Default::default()
            };

            let mgr = Arc::clone(&manager);
            let handle = rt_handle.clone();
            let bridge = Arc::clone(&ipc_bridge);
            let upd = Arc::clone(&updater);
            let quit_flag = Arc::clone(&quitting);

            gpui_kit::open_window(opts, cx, move |window, cx| {
                let mgr_close = Arc::clone(&mgr);
                let quit_close = Arc::clone(&quit_flag);
                window.on_window_should_close(cx, move |window, cx| {
                    if quit_close.load(Ordering::SeqCst) {
                        return true;
                    }
                    if mgr_close.settings().minimize_to_tray {
                        platform::hide_window(window);
                        return false;
                    }
                    quit_close.store(true, Ordering::SeqCst);
                    mgr_close.pause_all();
                    cx.quit();
                    true
                });

                if !start_hidden {
                    window.defer(cx, |window, _| {
                        platform::bring_window_to_front_once(window);
                    });
                }
                cx.new(|cx| MainWindow::new(mgr, handle, bridge, upd, quit_flag, window, cx))
            })
            .expect("Failed to open Dart main window");
        });

    ipc::remove_ipc_file(&ipc_data_dir);
}

#[cfg(test)]
mod tests {
    use super::parse_launch_args;

    #[test]
    fn parses_background_and_torrent_launch_args() {
        let plain = parse_launch_args(&["dart.exe".to_string()]);
        assert!(!plain.background);
        assert!(plain.torrent_sources.is_empty());

        let bg = parse_launch_args(&["dart.exe".to_string(), "--background".to_string()]);
        assert!(bg.background);
        assert!(bg.torrent_sources.is_empty());

        let magnet = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=Ubuntu";
        let tor = parse_launch_args(&["dart.exe".to_string(), magnet.to_string()]);
        assert!(!tor.background);
        assert_eq!(tor.torrent_sources, vec![magnet.to_string()]);
    }
}
