use crate::types::UpdateChannel;
use anyhow::{Context, Result, anyhow, bail};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use tokio::io::AsyncWriteExt;

pub const DEFAULT_GITHUB_REPO: &str = "ElclarkKuhu/dart";
pub const CURRENT_VERSION: &str = env!("CARGO_PKG_VERSION");
pub const BUILD_COMMIT: Option<&str> = option_env!("DART_BUILD_COMMIT");
pub const BUILD_CHANNEL: &str = match option_env!("DART_BUILD_CHANNEL") {
    Some(ch) => ch,
    None => "stable",
};

const TEMP_DIR_PREFIX: &str = "dart-self-update-";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UpdateStage {
    Downloading,
    Verifying,
    Extracting,
    ReadyToRestart,
}

impl UpdateStage {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Downloading => "Downloading update",
            Self::Verifying => "Verifying SHA-256",
            Self::Extracting => "Extracting files",
            Self::ReadyToRestart => "Restarting Dart",
        }
    }
}

#[derive(Debug, Clone)]
pub struct UpdateProgress {
    pub downloaded_bytes: u64,
    pub total_bytes: Option<u64>,
    pub stage: UpdateStage,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UpdateInfo {
    pub channel: UpdateChannel,
    pub version: String,
    pub tag: String,
    pub commit: Option<String>,
    pub release_notes: String,
    pub published_at: Option<String>,
    pub asset_name: String,
    pub download_url: String,
    pub sha256: Option<String>,
    pub asset_size: Option<u64>,
    pub html_url: String,
}

#[derive(Debug, Clone)]
pub enum UpdateCheckResult {
    UpToDate {
        current: String,
        channel: UpdateChannel,
    },
    UpdateAvailable(UpdateInfo),
}

#[derive(Debug, Clone)]
pub struct StagedUpdate {
    pub temp_root: PathBuf,
    pub stage_dir: PathBuf,
    pub info: UpdateInfo,
}

#[derive(Debug, Clone)]
pub struct ApplyUpdateArgs {
    pub wait_pid: u32,
    pub source_dir: PathBuf,
    pub target_dir: PathBuf,
    pub commit: Option<String>,
    pub relaunch_exe: Option<PathBuf>,
}

pub fn is_dev_build() -> bool {
    BUILD_CHANNEL.eq_ignore_ascii_case("dev")
}

pub fn current_install_dir() -> Result<PathBuf> {
    let exe = std::env::current_exe().context("Failed to locate current executable")?;
    exe.parent()
        .map(Path::to_path_buf)
        .ok_or_else(|| anyhow!("Executable has no parent directory"))
}

pub fn local_installed_commit(install_dir: Option<&Path>) -> Option<String> {
    if let Some(dir) = install_dir {
        let marker = dir.join(".dev-sha");
        if let Ok(raw) = std::fs::read_to_string(&marker) {
            let trimmed = raw.trim();
            if trimmed.len() >= 7 {
                return Some(trimmed.to_string());
            }
        }
    }
    if is_dev_build() {
        return BUILD_COMMIT
            .map(str::trim)
            .filter(|s| s.len() >= 7)
            .map(str::to_string);
    }
    None
}

pub fn current_build_summary(install_dir: Option<&Path>) -> String {
    if let Some(sha) = local_installed_commit(install_dir) {
        let short = &sha[..sha.len().min(7)];
        format!("v{CURRENT_VERSION}-dev ({short})")
    } else if is_dev_build() {
        format!("v{CURRENT_VERSION}-dev")
    } else {
        format!("v{CURRENT_VERSION}")
    }
}

pub fn is_install_dir_writable(dir: &Path) -> bool {
    let probe = dir.join(format!(".dart-write-test-{}", std::process::id()));
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&probe)
    {
        Ok(_) => {
            let _ = std::fs::remove_file(&probe);
            true
        }
        Err(_) => false,
    }
}

pub fn parse_semver(raw: &str) -> Option<(u64, u64, u64)> {
    let trimmed = raw.trim().trim_start_matches(['v', 'V']);
    let core = trimmed.split(['-', '+']).next()?;
    let mut parts = core.split('.');
    let major = parts.next()?.parse::<u64>().ok()?;
    let minor = parts.next()?.parse::<u64>().ok()?;
    let patch = parts.next().unwrap_or("0").parse::<u64>().ok()?;
    Some((major, minor, patch))
}

pub fn parse_sha256sums(content: &str, asset_name: &str) -> Option<String> {
    for line in content.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let mut parts = line.split_whitespace();
        let hash = parts.next()?;
        let name = parts.next()?.trim_start_matches('*');
        if name.eq_ignore_ascii_case(asset_name) && hash.len() == 64 && hash.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Some(hash.to_ascii_lowercase());
        }
    }
    None
}

fn build_http_client() -> Result<reqwest::Client> {
    reqwest::Client::builder()
        .user_agent(format!("Dart/{CURRENT_VERSION}"))
        .connect_timeout(Duration::from_secs(15))
        .timeout(Duration::from_secs(300))
        .build()
        .context("Failed to initialize HTTP client for updater")
}

#[derive(Debug, Deserialize)]
struct GitHubRelease {
    tag_name: String,
    #[serde(default)]
    body: Option<String>,
    #[serde(default)]
    published_at: Option<String>,
    #[serde(default)]
    html_url: String,
    #[serde(default)]
    assets: Vec<GitHubAsset>,
}

#[derive(Debug, Deserialize)]
struct GitHubAsset {
    name: String,
    browser_download_url: String,
    #[serde(default)]
    size: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct DevManifest {
    #[serde(default)]
    tag: String,
    commit: String,
    #[serde(default)]
    short_commit: String,
    #[serde(default)]
    commit_message: String,
    #[serde(default)]
    built_at: String,
    #[serde(default)]
    asset: String,
    #[serde(default)]
    sha256: String,
    download_url: String,
}

pub async fn check_for_updates(
    channel: UpdateChannel,
    repo: Option<&str>,
    install_dir: Option<&Path>,
) -> Result<UpdateCheckResult> {
    let repo = repo
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_GITHUB_REPO);
    let client = build_http_client()?;

    match channel {
        UpdateChannel::Stable => check_stable(&client, repo, install_dir).await,
        UpdateChannel::Dev => check_dev(&client, repo, install_dir).await,
    }
}

async fn check_stable(
    client: &reqwest::Client,
    repo: &str,
    install_dir: Option<&Path>,
) -> Result<UpdateCheckResult> {
    let url = format!("https://api.github.com/repos/{repo}/releases/latest");
    let resp = client
        .get(&url)
        .header("Accept", "application/vnd.github+json")
        .send()
        .await
        .context("Failed to contact GitHub Releases")?;

    if resp.status() == reqwest::StatusCode::NOT_FOUND {
        bail!("No stable release published yet on GitHub. Switch to the Dev channel for rolling builds.");
    }
    if !resp.status().is_success() {
        bail!("GitHub Releases returned HTTP {}", resp.status());
    }

    let release_bytes = resp
        .bytes()
        .await
        .context("Failed to read GitHub release metadata")?;
    let release: GitHubRelease = serde_json::from_slice(&release_bytes)
        .context("Failed to parse GitHub release metadata")?;

    let zip_asset = release
        .assets
        .iter()
        .find(|a| {
            let lower = a.name.to_ascii_lowercase();
            lower.ends_with("-win64.zip") && !lower.contains("dev")
        })
        .or_else(|| {
            release
                .assets
                .iter()
                .find(|a| a.name.to_ascii_lowercase().ends_with(".zip"))
        })
        .ok_or_else(|| anyhow!("Release {} does not include a Windows .zip archive", release.tag_name))?;

    let current_ver = parse_semver(CURRENT_VERSION).unwrap_or((0, 0, 0));
    let remote_ver = parse_semver(&release.tag_name)
        .ok_or_else(|| anyhow!("Unrecognized release tag version: {}", release.tag_name))?;

    let on_dev = local_installed_commit(install_dir).is_some() || is_dev_build();
    if !on_dev && remote_ver <= current_ver {
        return Ok(UpdateCheckResult::UpToDate {
            current: current_build_summary(install_dir),
            channel: UpdateChannel::Stable,
        });
    }

    let sha256 = if let Some(sums_asset) = release
        .assets
        .iter()
        .find(|a| a.name.eq_ignore_ascii_case("SHA256SUMS.txt"))
    {
        match client.get(&sums_asset.browser_download_url).send().await {
            Ok(r) if r.status().is_success() => r
                .text()
                .await
                .ok()
                .and_then(|txt| parse_sha256sums(&txt, &zip_asset.name)),
            _ => None,
        }
    } else {
        None
    };

    let clean_ver = release.tag_name.trim_start_matches(['v', 'V']).to_string();
    Ok(UpdateCheckResult::UpdateAvailable(UpdateInfo {
        channel: UpdateChannel::Stable,
        version: format!("v{clean_ver}"),
        tag: release.tag_name.clone(),
        commit: None,
        release_notes: release.body.unwrap_or_default().trim().to_string(),
        published_at: release.published_at,
        asset_name: zip_asset.name.clone(),
        download_url: zip_asset.browser_download_url.clone(),
        sha256,
        asset_size: zip_asset.size,
        html_url: if release.html_url.is_empty() {
            format!("https://github.com/{repo}/releases/tag/{}", release.tag_name)
        } else {
            release.html_url
        },
    }))
}

async fn check_dev(
    client: &reqwest::Client,
    repo: &str,
    install_dir: Option<&Path>,
) -> Result<UpdateCheckResult> {
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let direct_url = format!("https://github.com/{repo}/releases/download/dev-latest/manifest.json?t={ts}");

    let manifest: DevManifest = match client
        .get(&direct_url)
        .header("Cache-Control", "no-cache")
        .send()
        .await
    {
        Ok(resp) if resp.status().is_success() => {
            let bytes = resp
                .bytes()
                .await
                .context("Failed to read dev manifest.json")?;
            serde_json::from_slice(&bytes).context("Failed to parse dev manifest.json")?
        }
        _ => {
            let api_url = format!("https://api.github.com/repos/{repo}/releases/tags/dev-latest");
            let resp = client
                .get(&api_url)
                .header("Accept", "application/vnd.github+json")
                .send()
                .await
                .context("Failed to query dev-latest release")?;
            if !resp.status().is_success() {
                bail!("Dev release (dev-latest) not available (HTTP {})", resp.status());
            }
            let rel_bytes = resp
                .bytes()
                .await
                .context("Failed to read dev-latest release")?;
            let release: GitHubRelease = serde_json::from_slice(&rel_bytes)
                .context("Failed to parse dev-latest release")?;
            let manifest_asset = release
                .assets
                .iter()
                .find(|a| a.name.eq_ignore_ascii_case("manifest.json"))
                .ok_or_else(|| anyhow!("dev-latest release does not contain manifest.json"))?;
            let mresp = client
                .get(&manifest_asset.browser_download_url)
                .send()
                .await
                .context("Failed to fetch dev manifest.json")?;
            if !mresp.status().is_success() {
                bail!("Failed to download dev manifest.json (HTTP {})", mresp.status());
            }
            let mbytes = mresp
                .bytes()
                .await
                .context("Failed to read dev manifest.json")?;
            serde_json::from_slice(&mbytes).context("Failed to parse dev manifest.json")?
        }
    };

    let remote_commit = manifest.commit.trim().to_string();
    let short_commit = if !manifest.short_commit.trim().is_empty() {
        manifest.short_commit.trim().to_string()
    } else {
        remote_commit[..remote_commit.len().min(7)].to_string()
    };

    if let Some(local_sha) = local_installed_commit(install_dir)
        && local_sha.eq_ignore_ascii_case(&remote_commit)
    {
        return Ok(UpdateCheckResult::UpToDate {
            current: current_build_summary(install_dir),
            channel: UpdateChannel::Dev,
        });
    }

    let asset_name = if manifest.asset.trim().is_empty() {
        "dart-dev-win64.zip".to_string()
    } else {
        manifest.asset.trim().to_string()
    };
    let sha256 = (!manifest.sha256.trim().is_empty())
        .then(|| manifest.sha256.trim().to_ascii_lowercase());

    Ok(UpdateCheckResult::UpdateAvailable(UpdateInfo {
        channel: UpdateChannel::Dev,
        version: format!("dev ({short_commit})"),
        tag: if manifest.tag.trim().is_empty() {
            "dev-latest".to_string()
        } else {
            manifest.tag.trim().to_string()
        },
        commit: Some(remote_commit),
        release_notes: manifest.commit_message.trim().to_string(),
        published_at: (!manifest.built_at.trim().is_empty()).then(|| manifest.built_at.trim().to_string()),
        asset_name,
        download_url: manifest.download_url.trim().to_string(),
        sha256,
        asset_size: None,
        html_url: format!("https://github.com/{repo}/releases/tag/dev-latest"),
    }))
}

pub async fn download_and_stage_update<F>(
    info: &UpdateInfo,
    mut on_progress: F,
) -> Result<StagedUpdate>
where
    F: FnMut(UpdateProgress) + Send,
{
    let temp_root = std::env::temp_dir().join(format!("{TEMP_DIR_PREFIX}{}", uuid::Uuid::new_v4()));
    tokio::fs::create_dir_all(&temp_root)
        .await
        .context("Failed to create temporary update directory")?;

    let zip_path = temp_root.join(&info.asset_name);
    let stage_dir = temp_root.join("stage");

    let client = build_http_client()?;
    let resp = client
        .get(&info.download_url)
        .send()
        .await
        .context("Failed to start update download")?;

    if !resp.status().is_success() {
        let _ = tokio::fs::remove_dir_all(&temp_root).await;
        bail!("Update download failed with HTTP {}", resp.status());
    }

    let total_bytes = resp.content_length().or(info.asset_size);
    let mut file = tokio::fs::File::create(&zip_path)
        .await
        .context("Failed to create temporary update archive")?;

    let mut hasher = Sha256::new();
    let mut downloaded: u64 = 0;
    let mut last_emit = Instant::now() - Duration::from_secs(1);

    on_progress(UpdateProgress {
        downloaded_bytes: 0,
        total_bytes,
        stage: UpdateStage::Downloading,
    });

    let mut stream = resp.bytes_stream();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.context("Network error while downloading update")?;
        hasher.update(&chunk);
        file.write_all(&chunk)
            .await
            .context("Disk write error while saving update")?;
        downloaded += chunk.len() as u64;

        if last_emit.elapsed() >= Duration::from_millis(80) {
            on_progress(UpdateProgress {
                downloaded_bytes: downloaded,
                total_bytes,
                stage: UpdateStage::Downloading,
            });
            last_emit = Instant::now();
        }
    }
    file.flush().await?;
    drop(file);

    on_progress(UpdateProgress {
        downloaded_bytes: downloaded,
        total_bytes,
        stage: UpdateStage::Verifying,
    });

    let actual_sha = hex::encode(hasher.finalize());
    if let Some(expected) = &info.sha256 {
        if !actual_sha.eq_ignore_ascii_case(expected) {
            let _ = tokio::fs::remove_dir_all(&temp_root).await;
            bail!("SHA-256 verification failed! Expected {expected}, got {actual_sha}");
        }
    }

    on_progress(UpdateProgress {
        downloaded_bytes: downloaded,
        total_bytes,
        stage: UpdateStage::Extracting,
    });

    let zip_clone = zip_path.clone();
    let stage_clone = stage_dir.clone();
    tokio::task::spawn_blocking(move || extract_zip_safely(&zip_clone, &stage_clone))
        .await
        .context("Extraction task panicked")??;

    if !stage_dir.join("dart.exe").is_file() {
        let _ = tokio::fs::remove_dir_all(&temp_root).await;
        bail!("Downloaded update archive does not contain dart.exe");
    }

    on_progress(UpdateProgress {
        downloaded_bytes: downloaded,
        total_bytes,
        stage: UpdateStage::ReadyToRestart,
    });

    Ok(StagedUpdate {
        temp_root,
        stage_dir,
        info: info.clone(),
    })
}

pub fn extract_zip_safely(zip_path: &Path, dest_dir: &Path) -> Result<()> {
    let file = std::fs::File::open(zip_path)
        .with_context(|| format!("Failed to open archive {}", zip_path.display()))?;
    let mut archive = zip::ZipArchive::new(file).context("Invalid zip archive")?;
    std::fs::create_dir_all(dest_dir)?;

    for i in 0..archive.len() {
        let mut entry = archive.by_index(i)?;
        let Some(rel_path) = entry.enclosed_name() else {
            bail!("Unsafe path traversal detected in update archive");
        };
        let out_path = dest_dir.join(rel_path);
        if entry.is_dir() {
            std::fs::create_dir_all(&out_path)?;
        } else {
            if let Some(parent) = out_path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let mut out_file = std::fs::File::create(&out_path)?;
            std::io::copy(&mut entry, &mut out_file)?;
            out_file.flush()?;
        }
    }
    Ok(())
}

pub fn launch_update_helper(
    staged: &StagedUpdate,
    target_dir: &Path,
    wait_pid: u32,
    relaunch_exe: Option<&Path>,
) -> Result<()> {
    if !is_install_dir_writable(target_dir) {
        bail!(
            "Install directory '{}' is not writable without administrator privileges.",
            target_dir.display()
        );
    }

    let current_exe = std::env::current_exe().context("Failed to locate current executable")?;
    let helper_exe = staged.temp_root.join("dart-updater.exe");
    std::fs::copy(&current_exe, &helper_exe).with_context(|| {
        format!(
            "Failed to stage updater helper from {} to {}",
            current_exe.display(),
            helper_exe.display()
        )
    })?;

    let mut cmd = std::process::Command::new(&helper_exe);
    cmd.arg("--apply-update")
        .arg("--pid")
        .arg(wait_pid.to_string())
        .arg("--source")
        .arg(&staged.stage_dir)
        .arg("--target")
        .arg(target_dir);

    if let Some(commit) = &staged.info.commit {
        cmd.arg("--commit").arg(commit);
    }
    if let Some(relaunch) = relaunch_exe {
        cmd.arg("--relaunch").arg(relaunch);
    }

    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        const DETACHED_PROCESS: u32 = 0x0000_0008;
        cmd.creation_flags(CREATE_NO_WINDOW | DETACHED_PROCESS);
    }

    cmd.spawn()
        .context("Failed to launch detached updater helper process")?;
    Ok(())
}

pub fn parse_apply_update_args(args: &[String]) -> Option<Result<ApplyUpdateArgs>> {
    if !args.iter().any(|a| a == "--apply-update") {
        return None;
    }

    let mut wait_pid: Option<u32> = None;
    let mut source_dir: Option<PathBuf> = None;
    let mut target_dir: Option<PathBuf> = None;
    let mut commit: Option<String> = None;
    let mut relaunch_exe: Option<PathBuf> = None;

    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--apply-update" => {}
            "--pid" => {
                i += 1;
                if let Some(val) = args.get(i) {
                    match val.parse::<u32>() {
                        Ok(p) => wait_pid = Some(p),
                        Err(e) => return Some(Err(anyhow!("Invalid --pid: {e}"))),
                    }
                }
            }
            "--source" => {
                i += 1;
                source_dir = args.get(i).map(PathBuf::from);
            }
            "--target" => {
                i += 1;
                target_dir = args.get(i).map(PathBuf::from);
            }
            "--commit" => {
                i += 1;
                commit = args.get(i).cloned();
            }
            "--relaunch" => {
                i += 1;
                relaunch_exe = args.get(i).map(PathBuf::from);
            }
            _ => {}
        }
        i += 1;
    }

    let parsed = (|| -> Result<ApplyUpdateArgs> {
        Ok(ApplyUpdateArgs {
            wait_pid: wait_pid.ok_or_else(|| anyhow!("Missing --pid argument"))?,
            source_dir: source_dir.ok_or_else(|| anyhow!("Missing --source argument"))?,
            target_dir: target_dir.ok_or_else(|| anyhow!("Missing --target argument"))?,
            commit,
            relaunch_exe,
        })
    })();

    Some(parsed)
}

pub fn apply_staged_update(args: &ApplyUpdateArgs) -> Result<()> {
    wait_for_process_exit(args.wait_pid, Duration::from_secs(15));
    stop_auxiliary_processes();

    std::fs::create_dir_all(&args.target_dir)?;

    let ext_dest = args.target_dir.join("extension");
    let ext_src = args.source_dir.join("extension");
    if ext_src.is_dir() && ext_dest.exists() {
        let _ = retry_fs(|| std::fs::remove_dir_all(&ext_dest));
    }

    copy_dir_recursive(&args.source_dir, &args.target_dir)?;

    let sha_marker = args.target_dir.join(".dev-sha");
    if let Some(commit) = &args.commit {
        let _ = std::fs::write(&sha_marker, format!("{commit}\n"));
    } else if sha_marker.exists() {
        let _ = std::fs::remove_file(&sha_marker);
    }

    if let Some(relaunch) = &args.relaunch_exe
        && relaunch.is_file()
    {
        let mut cmd = std::process::Command::new(relaunch);
        cmd.current_dir(&args.target_dir);
        let _ = cmd.spawn();
    }

    Ok(())
}

pub fn cleanup_old_update_temps() {
    let temp = std::env::temp_dir();
    let current_exe = std::env::current_exe().ok();
    let Ok(entries) = std::fs::read_dir(&temp) else {
        return;
    };

    for entry in entries.flatten() {
        let path = entry.path();
        let Some(name) = path.file_name().and_then(|n| n.to_str()) else {
            continue;
        };
        if !name.starts_with(TEMP_DIR_PREFIX) {
            continue;
        }
        if let Some(exe) = &current_exe
            && exe.starts_with(&path)
        {
            continue;
        }
        let _ = std::fs::remove_dir_all(&path);
    }
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> Result<()> {
    std::fs::create_dir_all(dst)?;
    for entry in std::fs::read_dir(src)? {
        let entry = entry?;
        let src_path = entry.path();
        let dst_path = dst.join(entry.file_name());
        if src_path.is_dir() {
            copy_dir_recursive(&src_path, &dst_path)?;
        } else {
            retry_fs(|| {
                std::fs::copy(&src_path, &dst_path)?;
                Ok(())
            })
            .with_context(|| {
                format!(
                    "Failed to copy {} -> {}",
                    src_path.display(),
                    dst_path.display()
                )
            })?;
        }
    }
    Ok(())
}

fn retry_fs<F>(mut op: F) -> std::io::Result<()>
where
    F: FnMut() -> std::io::Result<()>,
{
    let mut last_err = None;
    for attempt in 0..16 {
        match op() {
            Ok(()) => return Ok(()),
            Err(e) => {
                last_err = Some(e);
                if attempt < 15 {
                    std::thread::sleep(Duration::from_millis(250));
                }
            }
        }
    }
    Err(last_err.unwrap_or_else(|| std::io::Error::other("filesystem retry exhausted")))
}

#[cfg(windows)]
fn wait_for_process_exit(pid: u32, timeout: Duration) {
    use windows::Win32::Foundation::CloseHandle;
    use windows::Win32::System::Threading::{
        OpenProcess, PROCESS_SYNCHRONIZE, WaitForSingleObject,
    };

    if pid == 0 {
        return;
    }
    unsafe {
        if let Ok(handle) = OpenProcess(PROCESS_SYNCHRONIZE, false, pid) {
            let ms = timeout.as_millis().min(u32::MAX as u128) as u32;
            let _ = WaitForSingleObject(handle, ms);
            let _ = CloseHandle(handle);
        }
    }
    // Small grace period for Windows to release executable image mapping locks.
    std::thread::sleep(Duration::from_millis(250));
}

#[cfg(not(windows))]
fn wait_for_process_exit(_pid: u32, _timeout: Duration) {
    std::thread::sleep(Duration::from_millis(500));
}

#[cfg(windows)]
fn stop_auxiliary_processes() {
    use std::os::windows::process::CommandExt;
    const CREATE_NO_WINDOW: u32 = 0x0800_0000;
    let _ = std::process::Command::new("taskkill")
        .args(["/F", "/IM", "dart-native-host.exe"])
        .creation_flags(CREATE_NO_WINDOW)
        .output();
}

#[cfg(not(windows))]
fn stop_auxiliary_processes() {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_semver_tags() {
        assert_eq!(parse_semver("v0.1.0"), Some((0, 1, 0)));
        assert_eq!(parse_semver("0.2.15"), Some((0, 2, 15)));
        assert_eq!(parse_semver("v1.4.2-beta.1"), Some((1, 4, 2)));
        assert_eq!(parse_semver("dev-latest"), None);
    }

    #[test]
    fn parses_sha256sums_file() {
        let hash = "a".repeat(64);
        let sums = format!(
            "{hash}  dart-v0.2.0-win64.zip\n{}  dart-setup-v0.2.0-win64.exe\n",
            "b".repeat(64)
        );
        assert_eq!(
            parse_sha256sums(&sums, "dart-v0.2.0-win64.zip"),
            Some(hash)
        );
        assert_eq!(parse_sha256sums(&sums, "nonexistent.zip"), None);
    }

    #[test]
    fn parses_apply_update_cli_args() {
        let args = vec![
            "dart-updater.exe".to_string(),
            "--apply-update".to_string(),
            "--pid".to_string(),
            "4242".to_string(),
            "--source".to_string(),
            r"C:\Temp\stage".to_string(),
            "--target".to_string(),
            r"C:\Users\Me\AppData\Local\Programs\Dart".to_string(),
            "--commit".to_string(),
            "abcdef1234567".to_string(),
            "--relaunch".to_string(),
            r"C:\Users\Me\AppData\Local\Programs\Dart\dart.exe".to_string(),
        ];
        let parsed = parse_apply_update_args(&args).unwrap().unwrap();
        assert_eq!(parsed.wait_pid, 4242);
        assert_eq!(parsed.source_dir, PathBuf::from(r"C:\Temp\stage"));
        assert_eq!(parsed.commit.as_deref(), Some("abcdef1234567"));
        assert!(parsed.relaunch_exe.is_some());
    }

    #[test]
    fn extracts_valid_zip_archive() {
        let dir = tempfile::tempdir().unwrap();
        let zip_path = dir.path().join("test.zip");
        {
            let file = std::fs::File::create(&zip_path).unwrap();
            let mut zw = zip::ZipWriter::new(file);
            let opts = zip::write::SimpleFileOptions::default();
            zw.start_file("dart.exe", opts).unwrap();
            zw.write_all(b"fake-exe").unwrap();
            zw.start_file("extension/manifest.json", opts).unwrap();
            zw.write_all(b"{}").unwrap();
            zw.finish().unwrap();
        }
        let stage = dir.path().join("stage");
        extract_zip_safely(&zip_path, &stage).unwrap();
        assert_eq!(std::fs::read(stage.join("dart.exe")).unwrap(), b"fake-exe");
        assert_eq!(
            std::fs::read(stage.join("extension/manifest.json")).unwrap(),
            b"{}"
        );
    }
}
