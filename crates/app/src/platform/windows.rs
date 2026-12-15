use anyhow::{Context, Result, bail};
use dart_engine::default_data_dir;
use parking_lot::Mutex;
use raw_window_handle::{HasWindowHandle, RawWindowHandle};
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tray_icon::menu::{Menu, MenuEvent, MenuId, MenuItem};
use tray_icon::{
    Icon as TrayIconImage, MouseButton, MouseButtonState, TrayIcon, TrayIconBuilder, TrayIconEvent,
};
use windows::Win32::Foundation::{CloseHandle, ERROR_ALREADY_EXISTS, GetLastError, HANDLE, HWND};
use windows::Win32::System::Com::{CLSCTX_INPROC_SERVER, COINIT_APARTMENTTHREADED, CoCreateInstance, CoInitializeEx};
use windows::Win32::System::Registry::{
    HKEY, HKEY_CURRENT_USER, KEY_READ, KEY_SET_VALUE, KEY_WRITE, REG_OPTION_NON_VOLATILE, REG_SZ,
    RegCloseKey, RegCreateKeyExW, RegDeleteValueW, RegOpenKeyExW, RegQueryValueExW, RegSetValueExW,
};
use windows::Win32::System::Threading::{AttachThreadInput, CreateMutexW, GetCurrentThreadId};
use windows::Win32::UI::Shell::{
    ITaskbarList3, TBPF_ERROR, TBPF_NOPROGRESS, TBPF_NORMAL, TBPF_PAUSED, TBPFLAG, TaskbarList,
};
use windows::Win32::UI::WindowsAndMessaging::{
    ASFW_ANY, AllowSetForegroundWindow, BringWindowToTop, GetForegroundWindow,
    GetWindowThreadProcessId, HWND_NOTOPMOST, HWND_TOPMOST, IsIconic, IsWindowVisible, SW_HIDE,
    SW_RESTORE, SW_SHOW, SWP_NOMOVE, SWP_NOSIZE, SWP_SHOWWINDOW, SetForegroundWindow,
    SetWindowPos, ShowWindow,
};
use windows::core::PCWSTR;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TrayAction {
    ShowMain,
    AddUrl,
    PauseAll,
    ResumeAll,
    Quit,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskbarState {
    NoProgress,
    Normal,
    Paused,
    Error,
}

pub struct TrayController {
    _tray: TrayIcon,
    actions: Arc<Mutex<VecDeque<TrayAction>>>,
}

impl TrayController {
    pub fn new() -> Result<Self> {
        let icon = build_embedded_tray_icon()?;
        let menu = Menu::new();
        let show_item = MenuItem::new("Show Dart", true, None);
        let add_item = MenuItem::new("Add Download URL...", true, None);
        let pause_item = MenuItem::new("Pause All", true, None);
        let resume_item = MenuItem::new("Resume All", true, None);
        let quit_item = MenuItem::new("Quit", true, None);

        let show_id: MenuId = show_item.id().clone();
        let add_id: MenuId = add_item.id().clone();
        let pause_id: MenuId = pause_item.id().clone();
        let resume_id: MenuId = resume_item.id().clone();
        let quit_id: MenuId = quit_item.id().clone();

        menu.append(&show_item)?;
        menu.append(&add_item)?;
        menu.append(&pause_item)?;
        menu.append(&resume_item)?;
        menu.append(&quit_item)?;

        let tray = TrayIconBuilder::new()
            .with_menu(Box::new(menu))
            .with_tooltip("Dart")
            .with_icon(icon)
            .build()?;

        let actions = Arc::new(Mutex::new(VecDeque::new()));
        let actions_menu = Arc::clone(&actions);
        MenuEvent::set_event_handler(Some(Arc::new(move |ev: MenuEvent| {
            let act = if ev.id == show_id {
                Some(TrayAction::ShowMain)
            } else if ev.id == add_id {
                Some(TrayAction::AddUrl)
            } else if ev.id == pause_id {
                Some(TrayAction::PauseAll)
            } else if ev.id == resume_id {
                Some(TrayAction::ResumeAll)
            } else if ev.id == quit_id {
                Some(TrayAction::Quit)
            } else {
                None
            };
            if let Some(a) = act {
                actions_menu.lock().push_back(a);
            }
        })));

        let actions_click = Arc::clone(&actions);
        TrayIconEvent::set_event_handler(Some(move |ev: TrayIconEvent| {
            if matches!(
                ev,
                TrayIconEvent::DoubleClick {
                    button: MouseButton::Left,
                    ..
                } | TrayIconEvent::Click {
                    button: MouseButton::Left,
                    button_state: MouseButtonState::Up,
                    ..
                }
            ) {
                actions_click.lock().push_back(TrayAction::ShowMain);
            }
        }));

        Ok(Self {
            _tray: tray,
            actions,
        })
    }

    pub fn poll_actions(&self) -> Vec<TrayAction> {
        self.actions.lock().drain(..).collect()
    }
}

fn build_embedded_tray_icon() -> Result<TrayIconImage> {
    const SIZE: u32 = 32;
    const SUB: usize = 4;
    let mut rgba = vec![0u8; (SIZE * SIZE * 4) as usize];

    let tip = (0.60f32, 0.0f32);
    let top_wing = (-0.46f32, -0.50f32);
    let notch = (-0.18f32, 0.0f32);
    let bot_wing = (-0.46f32, 0.50f32);

    let point_in_tri = |x: f32, y: f32, a: (f32, f32), b: (f32, f32), c: (f32, f32)| -> bool {
        let sign = |p1: (f32, f32), p2: (f32, f32), p3: (f32, f32)| {
            (p1.0 - p3.0) * (p2.1 - p3.1) - (p2.0 - p3.0) * (p1.1 - p3.1)
        };
        let d1 = sign((x, y), a, b);
        let d2 = sign((x, y), b, c);
        let d3 = sign((x, y), c, a);
        let has_neg = d1 < 0.0 || d2 < 0.0 || d3 < 0.0;
        let has_pos = d1 > 0.0 || d2 > 0.0 || d3 > 0.0;
        !(has_neg && has_pos)
    };

    for y in 0..SIZE {
        for x in 0..SIZE {
            let (mut r_acc, mut g_acc, mut b_acc, mut a_acc) = (0.0f32, 0.0f32, 0.0f32, 0.0f32);
            for sy in 0..SUB {
                for sx in 0..SUB {
                    let u = ((x as f32 + (sx as f32 + 0.5) / SUB as f32) / SIZE as f32) * 2.0 - 1.0;
                    let v = ((y as f32 + (sy as f32 + 0.5) / SUB as f32) / SIZE as f32) * 2.0 - 1.0;
                    let dx = u.abs() - (0.91 - 0.38);
                    let dy = v.abs() - (0.91 - 0.38);
                    let d = dx.max(0.0).hypot(dy.max(0.0)) + dx.max(dy).min(0.0) - 0.38;
                    if d <= 0.0 {
                        let t = ((u * 0.45 + v * 0.55 + 1.0) * 0.5).clamp(0.0, 1.0);
                        let mut br = 26.0 * (1.0 - t) + 11.0 * t;
                        let mut bg = 36.0 * (1.0 - t) + 15.0 * t;
                        let mut bb = 58.0 * (1.0 - t) + 26.0 * t;

                        if d > -0.07 {
                            let rim = (1.0 - (d.abs() / 0.07).min(1.0)) * (0.30 * (1.0 - t) + 0.10 * t);
                            br = br * (1.0 - rim) + 120.0 * rim;
                            bg = bg * (1.0 - rim) + 195.0 * rim;
                            bb = bb * (1.0 - rim) + 255.0 * rim;
                        }

                        let ut = ((u + 0.46) / 1.06).clamp(0.0, 1.0);
                        if point_in_tri(u, v, tip, top_wing, notch) {
                            br = 72.0 * (1.0 - ut) + 196.0 * ut;
                            bg = 176.0 * (1.0 - ut) + 238.0 * ut;
                            bb = 255.0;
                        } else if point_in_tri(u, v, tip, notch, bot_wing) {
                            br = 21.0 * (1.0 - ut) + 56.0 * ut;
                            bg = 91.0 * (1.0 - ut) + 152.0 * ut;
                            bb = 196.0 * (1.0 - ut) + 248.0 * ut;
                        }

                        r_acc += br;
                        g_acc += bg;
                        b_acc += bb;
                        a_acc += 1.0;
                    }
                }
            }

            let idx = ((y * SIZE + x) * 4) as usize;
            if a_acc > 0.0 {
                rgba[idx] = ((r_acc / a_acc).min(255.0)).round() as u8;
                rgba[idx + 1] = ((g_acc / a_acc).min(255.0)).round() as u8;
                rgba[idx + 2] = ((b_acc / a_acc).min(255.0)).round() as u8;
                rgba[idx + 3] = (((a_acc / (SUB * SUB) as f32) * 255.0).min(255.0)).round() as u8;
            }
        }
    }

    Ok(TrayIconImage::from_rgba(rgba, SIZE, SIZE)?)
}

pub struct TaskbarProgress {
    list: Option<ITaskbarList3>,
    hwnd: Option<HWND>,
}

impl TaskbarProgress {
    pub fn for_window(window: &gpui_kit::Window) -> Self {
        unsafe {
            let _ = CoInitializeEx(None, COINIT_APARTMENTTHREADED);
            let list: Option<ITaskbarList3> =
                CoCreateInstance(&TaskbarList, None, CLSCTX_INPROC_SERVER).ok();
            if let Some(ref tb) = list {
                let _ = tb.HrInit();
            }
            Self {
                list,
                hwnd: window_hwnd(window),
            }
        }
    }

    pub fn update(&mut self, state: TaskbarState, completed: u64, total: u64) {
        let Some(ref tb) = self.list else {
            return;
        };
        let Some(hwnd) = self.hwnd else {
            return;
        };
        if !unsafe { IsWindowVisible(hwnd) }.as_bool() {
            return;
        }
        let flag: TBPFLAG = match state {
            TaskbarState::NoProgress => TBPF_NOPROGRESS,
            TaskbarState::Normal => TBPF_NORMAL,
            TaskbarState::Paused => TBPF_PAUSED,
            TaskbarState::Error => TBPF_ERROR,
        };
        unsafe {
            let _ = tb.SetProgressState(hwnd, flag);
            if matches!(state, TaskbarState::Normal | TaskbarState::Paused | TaskbarState::Error)
                && total > 0
            {
                let _ = tb.SetProgressValue(hwnd, completed, total);
            }
        }
    }
}

fn window_hwnd(window: &gpui_kit::Window) -> Option<HWND> {
    let handle = HasWindowHandle::window_handle(window).ok()?;
    let RawWindowHandle::Win32(win32) = handle.as_raw() else {
        return None;
    };
    Some(HWND(win32.hwnd.get() as *mut std::ffi::c_void))
}

const SINGLE_INSTANCE_MUTEX_NAME: &str = "Local\\ElclarkKuhu.Dart.SingleInstance";

/// OS-level named mutex guard ensuring at most one Dart GUI instance runs per user session.
pub struct SingleInstanceGuard {
    handle: HANDLE,
}

impl SingleInstanceGuard {
    /// Acquires the single-instance named mutex.
    /// Returns `None` if another Dart instance already holds it.
    pub fn acquire() -> Option<Self> {
        let wide: Vec<u16> = SINGLE_INSTANCE_MUTEX_NAME
            .encode_utf16()
            .chain(std::iter::once(0))
            .collect();
        unsafe {
            match CreateMutexW(None, false, PCWSTR(wide.as_ptr())) {
                Ok(handle) => {
                    if GetLastError() == ERROR_ALREADY_EXISTS {
                        let _ = CloseHandle(handle);
                        None
                    } else {
                        Some(Self { handle })
                    }
                }
                Err(_) => None,
            }
        }
    }
}

impl Drop for SingleInstanceGuard {
    fn drop(&mut self) {
        unsafe {
            let _ = CloseHandle(self.handle);
        }
    }
}

/// Grants foreground focus permission so an already-running Dart instance can raise its window.
pub fn allow_foreground_handoff() {
    unsafe {
        let _ = AllowSetForegroundWindow(ASFW_ANY);
    }
}

/// Hides a GPUI window (e.g. so Dart stays running in the system tray).
pub fn hide_window(window: &gpui_kit::Window) {
    let Some(hwnd) = window_hwnd(window) else {
        return;
    };
    unsafe {
        let _ = ShowWindow(hwnd, SW_HIDE);
    }
}

/// Raises a GPUI window to the foreground once without leaving it pinned (`HWND_TOPMOST`).
pub fn bring_window_to_front_once(window: &gpui_kit::Window) {
    let Some(hwnd) = window_hwnd(window) else {
        return;
    };

    unsafe {
        if IsIconic(hwnd).as_bool() {
            let _ = ShowWindow(hwnd, SW_RESTORE);
        } else if !IsWindowVisible(hwnd).as_bool() {
            let _ = ShowWindow(hwnd, SW_SHOW);
        }

        let fg_hwnd = GetForegroundWindow();
        if !fg_hwnd.0.is_null() && fg_hwnd != hwnd {
            let fg_tid = GetWindowThreadProcessId(fg_hwnd, None);
            let cur_tid = GetCurrentThreadId();
            let attached =
                fg_tid != 0 && fg_tid != cur_tid && AttachThreadInput(cur_tid, fg_tid, true).as_bool();
            let _ = BringWindowToTop(hwnd);
            let _ = SetForegroundWindow(hwnd);
            if attached {
                let _ = AttachThreadInput(cur_tid, fg_tid, false);
            }
        }

        // Pulse TOPMOST -> NOTOPMOST once so Chrome/background focus restrictions never bury it,
        // while ensuring the window immediately behaves as a normal unpinned window afterward.
        let flags = SWP_NOMOVE | SWP_NOSIZE | SWP_SHOWWINDOW;
        let _ = SetWindowPos(hwnd, Some(HWND_TOPMOST), 0, 0, 0, 0, flags);
        let _ = SetWindowPos(hwnd, Some(HWND_NOTOPMOST), 0, 0, 0, 0, flags);
        let _ = BringWindowToTop(hwnd);
        let _ = SetForegroundWindow(hwnd);
    }
}

const NATIVE_HOST_REG_KEYS: [&str; 4] = [
    r"Software\Google\Chrome\NativeMessagingHosts\com.dart.host",
    r"Software\Microsoft\Edge\NativeMessagingHosts\com.dart.host",
    r"Software\BraveSoftware\Brave-Browser\NativeMessagingHosts\com.dart.host",
    r"Software\Chromium\NativeMessagingHosts\com.dart.host",
];

fn read_hkcu_default_string(subkey: &str) -> Option<String> {
    let wide: Vec<u16> = subkey.encode_utf16().chain(std::iter::once(0)).collect();
    let mut hkey = HKEY::default();
    let open_err = unsafe {
        RegOpenKeyExW(
            HKEY_CURRENT_USER,
            PCWSTR(wide.as_ptr()),
            None,
            KEY_READ,
            &mut hkey,
        )
    };
    if open_err.is_err() {
        return None;
    }

    let mut size = 0u32;
    let probe_err = unsafe {
        RegQueryValueExW(
            hkey,
            None,
            None,
            None,
            None,
            Some(&mut size),
        )
    };
    if probe_err.is_err() || size < 2 {
        unsafe {
            let _ = RegCloseKey(hkey);
        }
        return None;
    }

    let mut buf = vec![0u16; (size as usize).div_ceil(2)];
    let mut actual_size = (buf.len() * 2) as u32;
    let read_err = unsafe {
        RegQueryValueExW(
            hkey,
            None,
            None,
            None,
            Some(buf.as_mut_ptr() as *mut u8),
            Some(&mut actual_size),
        )
    };
    unsafe {
        let _ = RegCloseKey(hkey);
    }
    if read_err.is_err() {
        return None;
    }

    let u16_len = (actual_size as usize) / 2;
    buf.truncate(u16_len);
    while buf.last() == Some(&0) {
        buf.pop();
    }
    String::from_utf16(&buf).ok()
}

pub fn register_native_host(extra_extension_id: Option<&str>) -> Result<PathBuf> {
    use dart_engine::native_host::{
        NATIVE_HOST_NAME, build_allowed_origins, read_existing_allowed_origins,
    };

    let current = std::env::current_exe()?;
    let dir = current.parent().context("No executable parent directory")?;
    let host_exe = dir.join("dart-native-host.exe");
    if !host_exe.is_file() {
        bail!(
            "Missing {} next to dart.exe — build the full workspace first.",
            host_exe.display()
        );
    }

    let data_dir = default_data_dir();
    std::fs::create_dir_all(&data_dir)?;
    let manifest_path = data_dir.join("com.dart.host.json");

    let existing = read_existing_allowed_origins(&manifest_path);
    let allowed_origins = build_allowed_origins(&existing, extra_extension_id)?;

    let manifest = serde_json::json!({
        "name": NATIVE_HOST_NAME,
        "description": "Dart Native Messaging Host",
        "path": host_exe.to_string_lossy(),
        "type": "stdio",
        "allowed_origins": allowed_origins,
    });
    std::fs::write(&manifest_path, serde_json::to_vec_pretty(&manifest)?)?;
    write_hkcu_keys(&manifest_path)?;
    Ok(manifest_path)
}

pub fn ensure_native_host_registered() -> Result<bool> {
    use dart_engine::native_host::{default_extension_origin, is_valid_extension_origin};

    let current = std::env::current_exe()?;
    let dir = current.parent().context("No executable parent directory")?;
    let host_exe = dir.join("dart-native-host.exe");
    if !host_exe.is_file() {
        return Ok(false);
    }

    let manifest_path = default_data_dir().join("com.dart.host.json");
    let manifest_str = manifest_path.to_string_lossy();
    let host_exe_str = host_exe.to_string_lossy();
    let default_origin = default_extension_origin();

    let manifest_ok = std::fs::read(&manifest_path)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        .is_some_and(|val| {
            let path_matches = val
                .get("path")
                .and_then(|v| v.as_str())
                .is_some_and(|p| p == host_exe_str.as_ref());
            let origins_ok = val
                .get("allowed_origins")
                .and_then(|v| v.as_array())
                .is_some_and(|arr| {
                    let mut has_default = false;
                    for item in arr {
                        let Some(s) = item.as_str() else {
                            return false;
                        };
                        if !is_valid_extension_origin(s) {
                            return false;
                        }
                        if s == default_origin {
                            has_default = true;
                        }
                    }
                    has_default
                });
            path_matches && origins_ok
        });

    let registry_ok = NATIVE_HOST_REG_KEYS
        .iter()
        .all(|subkey| read_hkcu_default_string(subkey).as_deref() == Some(manifest_str.as_ref()));

    if manifest_ok && registry_ok {
        return Ok(false);
    }

    register_native_host(None)?;
    Ok(true)
}

fn write_hkcu_keys(manifest_path: &Path) -> Result<()> {
    use std::os::windows::ffi::OsStrExt;

    let val_wide: Vec<u16> = manifest_path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let val_bytes = unsafe {
        std::slice::from_raw_parts(val_wide.as_ptr() as *const u8, val_wide.len() * 2)
    };

    for subkey in NATIVE_HOST_REG_KEYS {
        let subkey_wide: Vec<u16> = subkey.encode_utf16().chain(std::iter::once(0)).collect();
        let mut hkey = Default::default();
        let err = unsafe {
            RegCreateKeyExW(
                HKEY_CURRENT_USER,
                PCWSTR(subkey_wide.as_ptr()),
                None,
                None,
                REG_OPTION_NON_VOLATILE,
                KEY_WRITE,
                None,
                &mut hkey,
                None,
            )
        };
        if err.is_err() {
            bail!("Failed creating registry key {}: {:?}", subkey, err);
        }
        let set_err = unsafe { RegSetValueExW(hkey, None, None, REG_SZ, Some(val_bytes)) };
        unsafe {
            let _ = RegCloseKey(hkey);
        }
        if set_err.is_err() {
            bail!("Failed setting registry key {}: {:?}", subkey, set_err);
        }
    }
    Ok(())
}

const RUN_SUBKEY: &str = r"Software\Microsoft\Windows\CurrentVersion\Run";
const RUN_VALUE_NAME: &str = "Dart";

pub fn is_auto_start_enabled() -> bool {
    let subkey_wide: Vec<u16> = RUN_SUBKEY.encode_utf16().chain(std::iter::once(0)).collect();
    let val_wide: Vec<u16> = RUN_VALUE_NAME
        .encode_utf16()
        .chain(std::iter::once(0))
        .collect();
    let mut hkey = HKEY::default();
    let open_err = unsafe {
        RegOpenKeyExW(
            HKEY_CURRENT_USER,
            PCWSTR(subkey_wide.as_ptr()),
            None,
            KEY_READ,
            &mut hkey,
        )
    };
    if open_err.is_err() {
        return false;
    }
    let mut size = 0u32;
    let query_err = unsafe {
        RegQueryValueExW(
            hkey,
            PCWSTR(val_wide.as_ptr()),
            None,
            None,
            None,
            Some(&mut size),
        )
    };
    unsafe {
        let _ = RegCloseKey(hkey);
    }
    query_err.is_ok() && size > 2
}

pub fn set_auto_start_enabled(enabled: bool) -> Result<()> {
    use std::os::windows::ffi::OsStrExt;

    let subkey_wide: Vec<u16> = RUN_SUBKEY.encode_utf16().chain(std::iter::once(0)).collect();
    let val_name_wide: Vec<u16> = RUN_VALUE_NAME
        .encode_utf16()
        .chain(std::iter::once(0))
        .collect();

    if enabled {
        let exe = std::env::current_exe()?;
        let quoted = format!("\"{}\" --background", exe.display());
        let data_wide: Vec<u16> = std::ffi::OsStr::new(&quoted)
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        let data_bytes = unsafe {
            std::slice::from_raw_parts(data_wide.as_ptr() as *const u8, data_wide.len() * 2)
        };
        let mut hkey = HKEY::default();
        let err = unsafe {
            RegCreateKeyExW(
                HKEY_CURRENT_USER,
                PCWSTR(subkey_wide.as_ptr()),
                None,
                None,
                REG_OPTION_NON_VOLATILE,
                KEY_SET_VALUE,
                None,
                &mut hkey,
                None,
            )
        };
        if err.is_err() {
            bail!("Failed opening Run registry key: {:?}", err);
        }
        let set_err = unsafe {
            RegSetValueExW(
                hkey,
                PCWSTR(val_name_wide.as_ptr()),
                None,
                REG_SZ,
                Some(data_bytes),
            )
        };
        unsafe {
            let _ = RegCloseKey(hkey);
        }
        if set_err.is_err() {
            bail!("Failed writing Run registry value: {:?}", set_err);
        }
    } else {
        let mut hkey = HKEY::default();
        let open_err = unsafe {
            RegOpenKeyExW(
                HKEY_CURRENT_USER,
                PCWSTR(subkey_wide.as_ptr()),
                None,
                KEY_SET_VALUE,
                &mut hkey,
            )
        };
        if open_err.is_ok() {
            let _ = unsafe { RegDeleteValueW(hkey, PCWSTR(val_name_wide.as_ptr())) };
            unsafe {
                let _ = RegCloseKey(hkey);
            }
        }
    }
    Ok(())
}

pub fn is_native_host_registered() -> bool {
    use dart_engine::native_host::{default_extension_origin, is_valid_extension_origin};

    let manifest_path = default_data_dir().join("com.dart.host.json");
    let manifest_str = manifest_path.to_string_lossy();
    let default_origin = default_extension_origin();

    let manifest_ok = std::fs::read(&manifest_path)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
        .is_some_and(|val| {
            let path_exists = val
                .get("path")
                .and_then(|v| v.as_str())
                .is_some_and(|p| Path::new(p).is_file());
            let origins_ok = val
                .get("allowed_origins")
                .and_then(|v| v.as_array())
                .is_some_and(|arr| {
                    let mut has_default = false;
                    for item in arr {
                        let Some(s) = item.as_str() else {
                            return false;
                        };
                        if !is_valid_extension_origin(s) {
                            return false;
                        }
                        if s == default_origin {
                            has_default = true;
                        }
                    }
                    has_default
                });
            path_exists && origins_ok
        });

    if !manifest_ok {
        return false;
    }

    NATIVE_HOST_REG_KEYS
        .iter()
        .any(|subkey| read_hkcu_default_string(subkey).as_deref() == Some(manifest_str.as_ref()))
}

pub fn is_ffmpeg_available() -> bool {
    use std::os::windows::process::CommandExt;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    std::process::Command::new("ffmpeg")
        .arg("-version")
        .creation_flags(CREATE_NO_WINDOW)
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false)
}
