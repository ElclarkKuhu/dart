#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod ipc;
mod platform;
mod ui;
mod updater_state;

use dart_engine::DownloadManager;
use gpui_kit::*;
use std::sync::Arc;
use ui::main_window::MainWindow;
use ui::theme::apply_native_theme;
use updater_state::AppUpdater;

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

    std::thread::spawn(dart_engine::updater::cleanup_old_update_temps);

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    match platform::ensure_native_host_registered() {
        Ok(true) => tracing::info!("Auto-registered browser Native Messaging host"),
        Ok(false) => {}
        Err(err) => tracing::warn!("Could not auto-register Native Messaging host: {}", err),
    }

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("Failed to start Tokio runtime");

    let rt_handle = rt.handle().clone();
    let manager = DownloadManager::new(rt_handle.clone());
    let ipc_bridge = ipc::IpcBridge::new();
    let updater = AppUpdater::new();

    for arg in args.iter().skip(1) {
        let trimmed = arg.trim();
        if dart_engine::is_torrent_source(trimmed, None) {
            ipc_bridge.push(ipc::IpcCommand::AddDownload {
                url: trimmed.to_string(),
                filename: None,
                headers: std::collections::HashMap::new(),
                kind: dart_engine::DownloadKind::Torrent,
            });
        }
    }

    {
        let data_dir = manager.data_dir().clone();
        let bridge = Arc::clone(&ipc_bridge);
        rt.spawn(async move {
            if let Err(err) = ipc::start_ipc_server(data_dir, bridge).await {
                tracing::error!("Failed to start IPC server: {}", err);
            }
        });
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
                focus: true,
                show: true,
                ..Default::default()
            };

        let mgr = Arc::clone(&manager);
        let handle = rt_handle.clone();
        let bridge = Arc::clone(&ipc_bridge);
        let upd = Arc::clone(&updater);

        gpui_kit::open_window(opts, cx, move |window, cx| {
            window.defer(cx, |window, _| {
                platform::bring_window_to_front_once(window);
            });
            cx.new(|cx| MainWindow::new(mgr, handle, bridge, upd, window, cx))
        })
        .expect("Failed to open Dart main window");
    });
}
