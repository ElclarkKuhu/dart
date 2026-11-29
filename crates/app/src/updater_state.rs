use dart_engine::UpdateChannel;
use dart_engine::updater::{
    UpdateCheckResult, UpdateInfo, UpdateStage, check_for_updates, current_install_dir,
    download_and_stage_update, is_install_dir_writable, launch_update_helper,
};
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

#[derive(Debug, Clone)]
pub enum UiUpdateStatus {
    Idle,
    Checking,
    UpToDate {
        current: String,
        channel: UpdateChannel,
    },
    Available(UpdateInfo),
    Downloading {
        info: UpdateInfo,
        downloaded: u64,
        total: Option<u64>,
        stage: UpdateStage,
    },
    ReadyToRestart {
        version: String,
    },
    Error(String),
}

pub struct AppUpdater {
    status: Mutex<UiUpdateStatus>,
    revision: AtomicU64,
    dismissed_key: Mutex<Option<String>>,
    quit_requested: AtomicBool,
}

impl AppUpdater {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            status: Mutex::new(UiUpdateStatus::Idle),
            revision: AtomicU64::new(0),
            dismissed_key: Mutex::new(None),
            quit_requested: AtomicBool::new(false),
        })
    }

    pub fn status(&self) -> UiUpdateStatus {
        self.status.lock().clone()
    }

    pub fn revision(&self) -> u64 {
        self.revision.load(Ordering::Relaxed)
    }

    pub fn take_quit_requested(&self) -> bool {
        self.quit_requested.swap(false, Ordering::SeqCst)
    }

    fn set_status(&self, next: UiUpdateStatus) {
        *self.status.lock() = next;
        self.revision.fetch_add(1, Ordering::SeqCst);
    }

    fn banner_key(info: &UpdateInfo) -> String {
        info.commit
            .clone()
            .unwrap_or_else(|| format!("{}:{}", info.channel.as_str(), info.tag))
    }

    pub fn dismiss_banner(&self) {
        let key = match &*self.status.lock() {
            UiUpdateStatus::Available(info) => Some(Self::banner_key(info)),
            _ => None,
        };
        if let Some(k) = key {
            *self.dismissed_key.lock() = Some(k);
            self.revision.fetch_add(1, Ordering::SeqCst);
        }
    }

    pub fn is_banner_dismissed(&self, info: &UpdateInfo) -> bool {
        self.dismissed_key
            .lock()
            .as_deref()
            .is_some_and(|k| k == Self::banner_key(info))
    }

    pub fn check_now(
        self: &Arc<Self>,
        rt: &tokio::runtime::Handle,
        channel: UpdateChannel,
        silent_errors: bool,
    ) {
        {
            let guard = self.status.lock();
            if matches!(
                *guard,
                UiUpdateStatus::Checking
                    | UiUpdateStatus::Downloading { .. }
                    | UiUpdateStatus::ReadyToRestart { .. }
            ) {
                return;
            }
        }

        if !silent_errors {
            *self.dismissed_key.lock() = None;
        }
        self.set_status(UiUpdateStatus::Checking);

        let this = Arc::clone(self);
        rt.spawn(async move {
            let install_dir = current_install_dir().ok();
            match check_for_updates(channel, None, install_dir.as_deref()).await {
                Ok(UpdateCheckResult::UpToDate { current, channel }) => {
                    this.set_status(UiUpdateStatus::UpToDate { current, channel });
                }
                Ok(UpdateCheckResult::UpdateAvailable(info)) => {
                    tracing::info!(
                        "Update available on {} channel: {}",
                        info.channel.as_str(),
                        info.version
                    );
                    this.set_status(UiUpdateStatus::Available(info));
                }
                Err(err) => {
                    tracing::warn!("Update check failed: {err:#}");
                    if silent_errors {
                        this.set_status(UiUpdateStatus::Idle);
                    } else {
                        this.set_status(UiUpdateStatus::Error(err.to_string()));
                    }
                }
            }
        });
    }

    pub fn download_and_install(
        self: &Arc<Self>,
        rt: &tokio::runtime::Handle,
        info: UpdateInfo,
    ) {
        {
            let guard = self.status.lock();
            if matches!(
                *guard,
                UiUpdateStatus::Downloading { .. } | UiUpdateStatus::ReadyToRestart { .. }
            ) {
                return;
            }
        }

        let install_dir = match current_install_dir() {
            Ok(d) => d,
            Err(e) => {
                self.set_status(UiUpdateStatus::Error(format!(
                    "Cannot determine install folder: {e}"
                )));
                return;
            }
        };

        if !is_install_dir_writable(&install_dir) {
            self.set_status(UiUpdateStatus::Error(format!(
                "Install folder '{}' is read-only. Reinstall Dart per-user or run the installer manually.",
                install_dir.display()
            )));
            return;
        }

        self.set_status(UiUpdateStatus::Downloading {
            info: info.clone(),
            downloaded: 0,
            total: info.asset_size,
            stage: UpdateStage::Downloading,
        });

        let this = Arc::clone(self);
        rt.spawn(async move {
            let progress_this = Arc::clone(&this);
            let progress_info = info.clone();
            let staged = match download_and_stage_update(&info, move |p| {
                progress_this.set_status(UiUpdateStatus::Downloading {
                    info: progress_info.clone(),
                    downloaded: p.downloaded_bytes,
                    total: p.total_bytes,
                    stage: p.stage,
                });
            })
            .await
            {
                Ok(s) => s,
                Err(err) => {
                    tracing::error!("Update download/verify failed: {err:#}");
                    this.set_status(UiUpdateStatus::Error(err.to_string()));
                    return;
                }
            };

            let relaunch_exe = install_dir.join("dart.exe");
            let pid = std::process::id();
            if let Err(err) =
                launch_update_helper(&staged, &install_dir, pid, Some(relaunch_exe.as_path()))
            {
                tracing::error!("Failed to launch update helper: {err:#}");
                this.set_status(UiUpdateStatus::Error(err.to_string()));
                return;
            }

            this.set_status(UiUpdateStatus::ReadyToRestart {
                version: info.version.clone(),
            });
            this.quit_requested.store(true, Ordering::SeqCst);
            this.revision.fetch_add(1, Ordering::SeqCst);
        });
    }
}
