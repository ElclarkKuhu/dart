use crate::types::{DownloadSnapshot, DownloadStatus, EngineSettings};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct PersistedState {
    pub downloads: Vec<DownloadSnapshot>,
}

pub fn default_data_dir() -> PathBuf {
    dirs::data_local_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join("Dart")
}

pub fn load_settings(data_dir: &Path) -> EngineSettings {
    let path = data_dir.join("settings.json");
    if let Ok(bytes) = std::fs::read(&path) {
        if let Ok(s) = serde_json::from_slice::<EngineSettings>(&bytes) {
            return s;
        }
    }
    EngineSettings::default()
}

pub fn save_settings(data_dir: &Path, settings: &EngineSettings) -> Result<()> {
    std::fs::create_dir_all(data_dir)?;
    let path = data_dir.join("settings.json");
    let tmp = data_dir.join("settings.json.tmp");
    std::fs::write(&tmp, serde_json::to_vec_pretty(settings)?)?;
    crate::storage::atomic_replace(&tmp, &path)?;
    Ok(())
}

pub fn load_state(data_dir: &Path) -> PersistedState {
    let path = data_dir.join("state.json");
    if let Ok(bytes) = std::fs::read(&path) {
        if let Ok(mut state) = serde_json::from_slice::<PersistedState>(&bytes) {
            for d in &mut state.downloads {
                if d.status.is_active() {
                    d.status = DownloadStatus::Paused;
                    d.instant_speed_bps = 0;
                    d.active_connections = 0;
                    d.workers.clear();
                    if let Some(t) = &mut d.torrent {
                        t.upload_speed_bps = 0;
                        t.peers_connected = 0;
                        t.seeders = 0;
                    }
                }
            }
            return state;
        }
    }
    PersistedState::default()
}

pub fn save_state(data_dir: &Path, downloads: &[DownloadSnapshot]) -> Result<()> {
    std::fs::create_dir_all(data_dir)?;
    let path = data_dir.join("state.json");
    let tmp = data_dir.join("state.json.tmp");
    let payload = PersistedState {
        downloads: downloads.to_vec(),
    };
    std::fs::write(&tmp, serde_json::to_vec_pretty(&payload)?)?;
    crate::storage::atomic_replace(&tmp, &path)?;
    Ok(())
}
