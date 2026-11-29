use anyhow::{Context, Result, bail};
use dart_engine::{
    DownloadManager, DownloadRequest, DownloadStatus, UpdateChannel, default_data_dir,
};
use clap::{Parser, Subcommand, ValueEnum};
use futures_util::StreamExt;
use sha2::{Digest, Sha256};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

#[derive(Parser)]
#[command(name = "dart-cli", about = "Dart high-speed download engine CLI & benchmark")]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Clone, Copy, ValueEnum)]
enum CliUpdateChannel {
    Stable,
    Dev,
}

impl From<CliUpdateChannel> for UpdateChannel {
    fn from(value: CliUpdateChannel) -> Self {
        match value {
            CliUpdateChannel::Stable => UpdateChannel::Stable,
            CliUpdateChannel::Dev => UpdateChannel::Dev,
        }
    }
}

#[derive(Subcommand)]
enum Commands {
    /// Download a file or HLS/DASH stream using the Dart engine
    Download {
        url: String,
        #[arg(short, long)]
        out: Option<PathBuf>,
        #[arg(short = 'n', long, default_value_t = 16)]
        connections: u8,
        #[arg(short, long)]
        limit_kbps: Option<u64>,
        #[arg(long)]
        filename: Option<String>,
        #[arg(long)]
        checksum: Option<String>,
    },
    /// Benchmark Dart multi-socket work-stealing vs single-stream download
    Bench {
        #[arg(long, default_value_t = 32)]
        size_mb: usize,
        #[arg(long, default_value_t = 4.0)]
        per_conn_mbps: f64,
        #[arg(short = 'n', long, default_value_t = 16)]
        connections: u8,
    },
    /// Register Chrome/Edge/Brave/Chromium Native Messaging host for Dart extension
    InstallHost {
        /// Optional extra Chromium Extension ID to allow alongside the default Dart extension
        #[arg(long)]
        extension_id: Option<String>,
        #[arg(long)]
        host_exe: Option<PathBuf>,
    },
    /// Check for and install Dart updates from GitHub Releases
    Update {
        /// Update channel (defaults to stable, or dev on dev builds)
        #[arg(long, value_enum)]
        channel: Option<CliUpdateChannel>,
        /// Check only without downloading or installing
        #[arg(long)]
        check: bool,
        /// Target install directory (defaults to the directory containing dart-cli.exe)
        #[arg(long)]
        install_dir: Option<PathBuf>,
        /// Launch dart.exe automatically after applying the update
        #[arg(long)]
        relaunch: bool,
    },
}

#[tokio::main]
async fn main() -> Result<()> {
    let raw_args: Vec<String> = std::env::args().collect();
    if let Some(parsed) = dart_engine::updater::parse_apply_update_args(&raw_args) {
        return parsed.and_then(|a| dart_engine::updater::apply_staged_update(&a));
    }

    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .init();

    let cli = Cli::parse();
    match cli.command {
        Commands::Download {
            url,
            out,
            connections,
            limit_kbps,
            filename,
            checksum,
        } => cmd_download(url, out, connections, limit_kbps, filename, checksum).await,
        Commands::Bench {
            size_mb,
            per_conn_mbps,
            connections,
        } => cmd_bench(size_mb, per_conn_mbps, connections).await,
        Commands::InstallHost {
            extension_id,
            host_exe,
        } => cmd_install_host(extension_id, host_exe),
        Commands::Update {
            channel,
            check,
            install_dir,
            relaunch,
        } => cmd_update(channel.map(Into::into), check, install_dir, relaunch).await,
    }
}

async fn cmd_download(
    url: String,
    out: Option<PathBuf>,
    connections: u8,
    limit_kbps: Option<u64>,
    filename: Option<String>,
    checksum: Option<String>,
) -> Result<()> {
    let rt = tokio::runtime::Handle::current();
    let temp_state = std::env::temp_dir().join(format!("dart-cli-{}", uuid::Uuid::new_v4()));
    let mgr = DownloadManager::new_with_data_dir(rt, temp_state.clone());

    let save_dir = out.unwrap_or_else(|| mgr.settings().default_save_dir);
    let mut req = DownloadRequest::new(url, save_dir);
    req.max_connections = connections;
    req.speed_limit_bps = limit_kbps.map(|k| k * 1024);
    req.filename = filename;
    req.expected_checksum = checksum;

    let id = mgr.add_download(req);
    let start = Instant::now();

    loop {
        tokio::time::sleep(Duration::from_millis(80)).await;
        let Some(snap) = mgr.get_snapshot(id) else {
            break;
        };
        let total_str = snap
            .total_bytes
            .map(fmt_bytes)
            .unwrap_or_else(|| "?".to_string());
        let pct = snap
            .total_bytes
            .filter(|&t| t > 0)
            .map(|t| (snap.downloaded_bytes as f64 / t as f64) * 100.0)
            .unwrap_or(0.0);
        let mbps = (snap.instant_speed_bps as f64 * 8.0) / 1_000_000.0;
        print!(
            "\r[{:>6}] {:>5.1}% | {} / {} | {}/s ({:.1} Mbps) | {} conns    ",
            snap.status.label(),
            pct,
            fmt_bytes(snap.downloaded_bytes),
            total_str,
            fmt_bytes(snap.instant_speed_bps),
            mbps,
            snap.active_connections,
        );
        use std::io::Write;
        let _ = std::io::stdout().flush();

        match snap.status {
            DownloadStatus::Completed => {
                println!(
                    "\nCompleted in {:.2}s -> {}",
                    start.elapsed().as_secs_f64(),
                    snap.save_path.display()
                );
                if let Some(summary) = snap.server_info.as_ref().and_then(|s| s.summary()) {
                    println!("Server: {summary}");
                }
                if let Some(cs) = snap.checksum_result {
                    println!("Checksum: {:?}", cs);
                }
                break;
            }
            DownloadStatus::Failed(err) => {
                println!();
                let _ = std::fs::remove_dir_all(&temp_state);
                bail!("Download failed: {}", err);
            }
            DownloadStatus::Cancelled => {
                println!("\nCancelled.");
                break;
            }
            _ => {}
        }
    }

    tokio::time::sleep(Duration::from_millis(80)).await;
    let _ = std::fs::remove_dir_all(&temp_state);
    Ok(())
}

async fn cmd_bench(size_mb: usize, per_conn_mbps: f64, connections: u8) -> Result<()> {
    let total_bytes = size_mb * 1024 * 1024;
    let payload = Arc::new(generate_payload(total_bytes));
    let expected_sha = hex::encode(Sha256::digest(&*payload));
    let per_conn_bps = ((per_conn_mbps * 1_000_000.0) / 8.0).max(64_000.0);

    println!("Preparing {} MiB payload (SHA-256: {})...", size_mb, &expected_sha[..16]);
    println!(
        "Starting local throttled HTTP/1.1 server ({:.1} Mbps / {:.2} MB/s per TCP socket)...",
        per_conn_mbps,
        per_conn_bps / 1_048_576.0
    );

    let (addr, _shutdown) = start_throttled_http_server(Arc::clone(&payload), per_conn_bps).await?;
    let url = format!("http://{addr}/benchmark-payload.bin");

    // 1. Single-stream baseline (mimics Chrome single-socket download)
    let client = reqwest::Client::builder()
        .no_gzip()
        .no_brotli()
        .no_deflate()
        .http1_only()
        .build()?;
    let tmp_dir = std::env::temp_dir().join(format!("dart-bench-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&tmp_dir)?;

    let t1 = Instant::now();
    let resp = client.get(&url).send().await?;
    let mut stream = resp.bytes_stream();
    let single_path = tmp_dir.join("single.bin");
    let mut single_file = tokio::fs::File::create(&single_path).await?;
    while let Some(chunk) = stream.next().await {
        let c = chunk?;
        single_file.write_all(&c).await?;
    }
    single_file.flush().await?;
    let single_elapsed = t1.elapsed().as_secs_f64();
    let single_mbps = (total_bytes as f64 / 1_048_576.0) / single_elapsed;
    println!(
        "[1] Single-stream baseline : {:.2}s ({:.2} MB/s)",
        single_elapsed, single_mbps
    );

    // 2. Dart adaptive multi-socket work-stealing engine
    let rt = tokio::runtime::Handle::current();
    let state_dir = tmp_dir.join("state");
    let mgr = DownloadManager::new_with_data_dir(rt, state_dir);
    let mut req = DownloadRequest::new(url, tmp_dir.clone());
    req.max_connections = connections;
    req.filename = Some("dart_out.bin".to_string());

    let t2 = Instant::now();
    let id = mgr.add_download(req);
    let mut peak_conns = 0u8;
    let final_path: PathBuf;

    loop {
        tokio::time::sleep(Duration::from_millis(25)).await;
        let snap = mgr.get_snapshot(id).context("missing snapshot")?;
        peak_conns = peak_conns.max(snap.active_connections);
        match snap.status {
            DownloadStatus::Completed => {
                final_path = snap.save_path;
                break;
            }
            DownloadStatus::Failed(e) => bail!("Dart bench failed: {}", e),
            _ => {}
        }
    }
    let dart_elapsed = t2.elapsed().as_secs_f64();
    let dart_mbps = (total_bytes as f64 / 1_048_576.0) / dart_elapsed;

    // Verify integrity + zero temp leftovers + 1x disk space
    let actual_bytes = tokio::fs::read(&final_path).await?;
    let actual_sha = hex::encode(Sha256::digest(&actual_bytes));
    let part_exists = tmp_dir.join("dart_out.bin.dart.part").exists();
    let meta_exists = tmp_dir.join("dart_out.bin.dart.meta").exists();

    let speedup = single_elapsed / dart_elapsed;
    println!(
        "[2] Dart ({} max conns)    : {:.2}s ({:.2} MB/s) | Peak active: {} | Speedup: {:.2}x",
        connections, dart_elapsed, dart_mbps, peak_conns, speedup
    );
    println!(
        "    SHA-256 match: {} | Leftover .part/.meta: {} | Combine overhead: 0 ms (atomic rename)",
        actual_sha == expected_sha,
        part_exists || meta_exists
    );

    let _ = std::fs::remove_dir_all(&tmp_dir);
    if actual_sha != expected_sha {
        bail!("SHA-256 mismatch!");
    }
    Ok(())
}

fn generate_payload(len: usize) -> Vec<u8> {
    let mut out = vec![0u8; len];
    let mut state: u64 = 0x9E37_79B9_7F4A_7C15;
    for chunk in out.chunks_mut(8) {
        state = state.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        let bytes = state.to_le_bytes();
        let n = chunk.len();
        chunk.copy_from_slice(&bytes[..n]);
    }
    out
}

async fn start_throttled_http_server(
    payload: Arc<Vec<u8>>,
    per_conn_bps: f64,
) -> Result<(std::net::SocketAddr, tokio::sync::oneshot::Sender<()>)> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let (tx, mut rx) = tokio::sync::oneshot::channel();

    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = &mut rx => break,
                accepted = listener.accept() => {
                    let Ok((stream, _)) = accepted else { break };
                    let data = Arc::clone(&payload);
                    tokio::spawn(async move {
                        let _ = serve_http_conn(stream, data, per_conn_bps).await;
                    });
                }
            }
        }
    });

    Ok((addr, tx))
}

async fn serve_http_conn(
    mut stream: TcpStream,
    data: Arc<Vec<u8>>,
    per_conn_bps: f64,
) -> Result<()> {
    let mut req_buf = vec![0u8; 8192];
    loop {
        let mut filled = 0usize;
        loop {
            let n = stream.read(&mut req_buf[filled..]).await?;
            if n == 0 {
                return Ok(());
            }
            filled += n;
            if req_buf[..filled].windows(4).any(|w| w == b"\r\n\r\n") || filled == req_buf.len() {
                break;
            }
        }
        let req_str = String::from_utf8_lossy(&req_buf[..filled]);
        let mut range_req: Option<(usize, usize)> = None;
        for line in req_str.lines() {
            if let Some(val) = line.strip_prefix("Range:").or_else(|| line.strip_prefix("range:")) {
                if let Some(spec) = val.trim().strip_prefix("bytes=") {
                    if let Some((s, e)) = spec.split_once('-') {
                        let start = s.trim().parse::<usize>().unwrap_or(0);
                        let end = if e.trim().is_empty() {
                            data.len() - 1
                        } else {
                            e.trim().parse::<usize>().unwrap_or(data.len() - 1)
                        };
                        range_req = Some((start, end.min(data.len() - 1)));
                    }
                }
            }
        }

        let (status_line, start, end) = match range_req {
            Some((s, e)) if s <= e && e < data.len() => ("HTTP/1.1 206 Partial Content", s, e),
            _ => ("HTTP/1.1 200 OK", 0, data.len() - 1),
        };
        let body_len = end - start + 1;
        let headers = if status_line.contains("206") {
            format!(
                "{status_line}\r\nContent-Length: {body_len}\r\nContent-Range: bytes {start}-{end}/{}\r\nAccept-Ranges: bytes\r\nConnection: keep-alive\r\n\r\n",
                data.len()
            )
        } else {
            format!(
                "{status_line}\r\nContent-Length: {body_len}\r\nAccept-Ranges: bytes\r\nConnection: keep-alive\r\n\r\n"
            )
        };
        stream.write_all(headers.as_bytes()).await?;

        let slice = &data[start..=end];
        let chunk_size = 32 * 1024;
        let mut sent_in_window = 0usize;
        let window_start = Instant::now();
        for chunk in slice.chunks(chunk_size) {
            stream.write_all(chunk).await?;
            sent_in_window += chunk.len();
            let expected_secs = (sent_in_window as f64) / per_conn_bps;
            let actual_secs = window_start.elapsed().as_secs_f64();
            if expected_secs > actual_secs + 0.002 {
                tokio::time::sleep(Duration::from_secs_f64(expected_secs - actual_secs)).await;
            }
        }
        stream.flush().await?;
    }
}

fn cmd_install_host(extension_id: Option<String>, host_exe: Option<PathBuf>) -> Result<()> {
    use dart_engine::native_host::{
        NATIVE_HOST_NAME, build_allowed_origins, read_existing_allowed_origins,
    };

    let exe_path = match host_exe {
        Some(p) => p,
        None => std::env::current_exe()?
            .parent()
            .context("No exe parent dir")?
            .join(if cfg!(windows) {
                "dart-native-host.exe"
            } else {
                "dart-native-host"
            }),
    };

    let data_dir = default_data_dir();
    std::fs::create_dir_all(&data_dir)?;
    let manifest_path = data_dir.join("com.dart.host.json");

    let existing = read_existing_allowed_origins(&manifest_path);
    let allowed_origins = build_allowed_origins(&existing, extension_id.as_deref())?;

    let manifest = serde_json::json!({
        "name": NATIVE_HOST_NAME,
        "description": "Dart Native Messaging Host",
        "path": exe_path.to_string_lossy(),
        "type": "stdio",
        "allowed_origins": allowed_origins,
    });
    std::fs::write(&manifest_path, serde_json::to_vec_pretty(&manifest)?)?;
    println!("Wrote manifest: {}", manifest_path.display());
    println!("Allowed origins: {}", allowed_origins.join(", "));

    #[cfg(windows)]
    {
        register_windows_hkcu(&manifest_path)?;
        println!("Registered HKCU NativeMessagingHosts for Chrome, Edge, Brave, and Chromium.");
    }
    Ok(())
}

#[cfg(windows)]
fn register_windows_hkcu(manifest_path: &Path) -> Result<()> {
    use std::os::windows::ffi::OsStrExt;
    use windows::Win32::System::Registry::{
        HKEY_CURRENT_USER, KEY_WRITE, REG_OPTION_NON_VOLATILE, REG_SZ, RegCloseKey,
        RegCreateKeyExW, RegSetValueExW,
    };
    use windows::core::PCWSTR;

    let keys = [
        r"Software\Google\Chrome\NativeMessagingHosts\com.dart.host",
        r"Software\Microsoft\Edge\NativeMessagingHosts\com.dart.host",
        r"Software\BraveSoftware\Brave-Browser\NativeMessagingHosts\com.dart.host",
        r"Software\Chromium\NativeMessagingHosts\com.dart.host",
    ];

    let val_wide: Vec<u16> = manifest_path
        .as_os_str()
        .encode_wide()
        .chain(std::iter::once(0))
        .collect();
    let val_bytes = unsafe {
        std::slice::from_raw_parts(val_wide.as_ptr() as *const u8, val_wide.len() * 2)
    };

    for subkey in keys {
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
            bail!("Failed setting registry value for {}: {:?}", subkey, set_err);
        }
    }
    Ok(())
}

async fn cmd_update(
    channel_override: Option<UpdateChannel>,
    check_only: bool,
    install_dir: Option<PathBuf>,
    relaunch: bool,
) -> Result<()> {
    use dart_engine::updater::{
        UpdateCheckResult, check_for_updates, current_build_summary, current_install_dir,
        download_and_stage_update, is_dev_build, launch_update_helper,
    };
    use std::io::Write;

    let target_dir = match install_dir {
        Some(d) => d,
        None => current_install_dir()?,
    };
    let channel = channel_override.unwrap_or(if is_dev_build() {
        UpdateChannel::Dev
    } else {
        UpdateChannel::Stable
    });

    println!(
        "Current build: {} (checking {} channel...)",
        current_build_summary(Some(&target_dir)),
        channel.label()
    );

    let info = match check_for_updates(channel, None, Some(&target_dir)).await? {
        UpdateCheckResult::UpToDate { current, channel } => {
            println!("Dart {current} is already up to date ({}).", channel.label());
            return Ok(());
        }
        UpdateCheckResult::UpdateAvailable(info) => info,
    };

    println!("Update available: Dart {} ({})", info.version, info.asset_name);
    if !info.release_notes.is_empty() {
        if let Some(first_line) = info.release_notes.lines().find(|l| !l.trim().is_empty()) {
            println!("Notes: {}", first_line.trim());
        }
    }

    if check_only {
        println!("Download URL: {}", info.download_url);
        return Ok(());
    }

    let staged = download_and_stage_update(&info, |p| {
        if let Some(total) = p.total_bytes.filter(|&t| t > 0) {
            let pct = (p.downloaded_bytes as f64 / total as f64) * 100.0;
            print!(
                "\r{} — {} / {} ({:.1}%)    ",
                p.stage.label(),
                fmt_bytes(p.downloaded_bytes),
                fmt_bytes(total),
                pct
            );
        } else {
            print!(
                "\r{} — {}    ",
                p.stage.label(),
                fmt_bytes(p.downloaded_bytes)
            );
        }
        let _ = std::io::stdout().flush();
    })
    .await?;
    println!();

    let relaunch_exe = relaunch.then(|| target_dir.join("dart.exe"));
    launch_update_helper(
        &staged,
        &target_dir,
        std::process::id(),
        relaunch_exe.as_deref(),
    )?;

    println!(
        "Update staged! Applying Dart {} to {}...",
        info.version,
        target_dir.display()
    );
    Ok(())
}

fn fmt_bytes(bytes: u64) -> String {
    const UNITS: [&str; 5] = ["B", "KB", "MB", "GB", "TB"];
    let mut val = bytes as f64;
    let mut idx = 0usize;
    while val >= 1024.0 && idx < UNITS.len() - 1 {
        val /= 1024.0;
        idx += 1;
    }
    if idx == 0 {
        format!("{bytes} B")
    } else {
        format!("{val:.2} {}", UNITS[idx])
    }
}
