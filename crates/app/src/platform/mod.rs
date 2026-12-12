#[cfg(windows)]
pub mod windows;

#[cfg(windows)]
pub use windows::{
    SingleInstanceGuard, TaskbarProgress, TaskbarState, TrayAction, TrayController,
    allow_foreground_handoff, bring_window_to_front_once, ensure_native_host_registered,
    hide_window, is_auto_start_enabled, is_ffmpeg_available, is_native_host_registered,
    register_native_host, set_auto_start_enabled,
};

#[cfg(not(windows))]
pub mod fallback {
    use anyhow::Result;

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum TrayAction {
        ShowMain,
        AddUrl,
        PauseAll,
        ResumeAll,
        Quit,
    }

    pub struct TrayController;
    impl TrayController {
        pub fn new() -> Result<Self> {
            Ok(Self)
        }
        pub fn poll_actions(&self) -> Vec<TrayAction> {
            Vec::new()
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum TaskbarState {
        NoProgress,
        Normal,
        Paused,
        Error,
    }

    pub struct TaskbarProgress;
    impl TaskbarProgress {
        pub fn for_window(_window: &gpui_kit::Window) -> Self {
            Self
        }
        pub fn update(&mut self, _state: TaskbarState, _completed: u64, _total: u64) {}
    }

    pub fn register_native_host(_extension_id: Option<&str>) -> Result<std::path::PathBuf> {
        Ok(std::path::PathBuf::new())
    }

    pub fn ensure_native_host_registered() -> Result<bool> {
        Ok(false)
    }

    pub struct SingleInstanceGuard;
    impl SingleInstanceGuard {
        pub fn acquire() -> Option<Self> {
            Some(Self)
        }
    }

    pub fn allow_foreground_handoff() {}

    pub fn hide_window(_window: &gpui_kit::Window) {}

    pub fn bring_window_to_front_once(_window: &gpui_kit::Window) {}

    pub fn is_auto_start_enabled() -> bool {
        false
    }

    pub fn set_auto_start_enabled(_enabled: bool) -> Result<()> {
        Ok(())
    }

    pub fn is_native_host_registered() -> bool {
        false
    }

    pub fn is_ffmpeg_available() -> bool {
        false
    }
}

#[cfg(not(windows))]
pub use fallback::*;
