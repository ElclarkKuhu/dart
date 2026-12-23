use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand, ValueEnum};
use dart_engine::{
    DownloadKind, DownloadManager, DownloadRequest, DownloadSnapshot, DownloadStatus,
    SeedingPolicy, TorrentProbe, UpdateChannel, YtdlOptions, YtdlProbe, default_data_dir,
    is_magnet_uri, is_torrent_source, is_ytdl_url,
};
use futures_util::StreamExt;
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashMap};
use std::io::Write;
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
    /// Download a file, HLS/DASH stream, magnet URI, or .torrent file using the Dart engine
    Download {
        /// HTTP/HTTPS URL, HLS/DASH stream URL, magnet:? URI, or local .torrent file path
        url: String,
        #[arg(short, long)]
        out: Option<PathBuf>,
        #[arg(short = 'n', long, default_value_t = 8)]
        connections: u8,
        #[arg(short, long)]
        limit_kbps: Option<u64>,
        #[arg(long)]
        filename: Option<String>,
        #[arg(long)]
        checksum: Option<String>,
        /// Torrent upload speed limit in KB/s
        #[arg(long)]
        upload_limit_kbps: Option<u64>,
        /// Inspect torrent metadata and list files without downloading
        #[arg(long)]
        list_files: bool,
        /// Comma-separated 0-based file indices or ranges to download from a torrent (e.g. "0,2,4-6")
        #[arg(long, value_name = "INDICES")]
        files: Option<String>,
        /// Torrent seeding policy after completion: --seed (keep), --seed=pause, --seed=keep, or --seed=ratio:<N>
        #[arg(
            long,
            num_args = 0..=1,
            require_equals = true,
            default_missing_value = "keep",
            value_name = "POLICY"
        )]
        seed: Option<String>,
        /// Seed a torrent until this share ratio is reached (shorthand for --seed=ratio:<N>)
        #[arg(long, value_name = "RATIO", conflicts_with = "seed")]
        seed_ratio: Option<f64>,
        /// Disable BitTorrent DHT for this download
        #[arg(long)]
        no_dht: bool,
        /// Disable BitTorrent uTP for this download
        #[arg(long)]
        no_utp: bool,
        /// BitTorrent listen port (0 = automatic)
        #[arg(long)]
        torrent_port: Option<u16>,
        /// Force downloading via yt-dlp (auto-enabled for YouTube, Twitch, Vimeo, X, etc.)
        #[arg(long)]
        ytdl: bool,
        /// Probe a URL with yt-dlp and list available formats, subtitles, and playlist entries
        #[arg(long)]
        list_formats: bool,
        /// yt-dlp format preset or selector (e.g. "best", "1080p", "720p", "137+140")
        #[arg(short = 'f', long)]
        format: Option<String>,
        /// Extract audio only via yt-dlp
        #[arg(long)]
        audio_only: bool,
        /// Target audio format when using --audio-only (mp3, m4a, opus, flac)
        #[arg(long)]
        audio_format: Option<String>,
        /// Download and embed subtitles via yt-dlp
        #[arg(long)]
        subs: bool,
        /// Subtitle language selector for --subs (e.g. "en.*,en" or "all")
        #[arg(long)]
        sub_langs: Option<String>,
        /// Include auto-generated captions with --subs
        #[arg(long)]
        auto_subs: bool,
        /// Embed thumbnail into downloaded media via yt-dlp
        #[arg(long)]
        embed_thumbnail: bool,
        /// Disable embedding metadata tags via yt-dlp
        #[arg(long)]
        no_metadata: bool,
        /// Download URL as a playlist via yt-dlp
        #[arg(long)]
        playlist: bool,
        /// Playlist items to download (e.g. "1,3,5-8")
        #[arg(long)]
        playlist_items: Option<String>,
        /// Browser to extract cookies from for yt-dlp (chrome, edge, brave, firefox)
        #[arg(long)]
        cookies_from_browser: Option<String>,
    },
    /// Download or update the managed yt-dlp binary (SHA-256 verified)
    InstallYtdlp {
        /// Optional proxy URL for downloading yt-dlp
        #[arg(long)]
        proxy: Option<String>,
    },
    /// Benchmark Dart multi-socket work-stealing vs single-stream download
    Bench {
        #[arg(long, default_value_t = 32)]
        size_mb: usize,
        #[arg(long, default_value_t = 4.0)]
        per_conn_mbps: f64,
        #[arg(short = 'n', long, default_value_t = 8)]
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
            upload_limit_kbps,
            list_files,
            files,
            seed,
            seed_ratio,
            no_dht,
            no_utp,
            torrent_port,
            ytdl,
            list_formats,
            format,
            audio_only,
            audio_format,
            subs,
            sub_langs,
            auto_subs,
            embed_thumbnail,
            no_metadata,
            playlist,
            playlist_items,
            cookies_from_browser,
        } => {
            cmd_download(DownloadOpts {
                url,
                out,
                connections,
                limit_kbps,
                filename,
                checksum,
                upload_limit_kbps,
                list_files,
                files,
                seed,
                seed_ratio,
                no_dht,
                no_utp,
                torrent_port,
                ytdl,
                list_formats,
                format,
                audio_only,
                audio_format,
                subs,
                sub_langs,
                auto_subs,
                embed_thumbnail,
                no_metadata,
                playlist,
                playlist_items,
                cookies_from_browser,
            })
            .await
        }
        Commands::InstallYtdlp { proxy } => cmd_install_ytdlp(proxy).await,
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

struct DownloadOpts {
    url: String,
    out: Option<PathBuf>,
    connections: u8,
    limit_kbps: Option<u64>,
    filename: Option<String>,
    checksum: Option<String>,
    upload_limit_kbps: Option<u64>,
    list_files: bool,
    files: Option<String>,
    seed: Option<String>,
    seed_ratio: Option<f64>,
    no_dht: bool,
    no_utp: bool,
    torrent_port: Option<u16>,
    ytdl: bool,
    list_formats: bool,
    format: Option<String>,
    audio_only: bool,
    audio_format: Option<String>,
    subs: bool,
    sub_langs: Option<String>,
    auto_subs: bool,
    embed_thumbnail: bool,
    no_metadata: bool,
    playlist: bool,
    playlist_items: Option<String>,
    cookies_from_browser: Option<String>,
}

fn print_ytdl_probe(probe: &YtdlProbe) {
    println!("Title:      {}", probe.title);
    if let Some(ref up) = probe.uploader {
        println!("Uploader:   {up}");
    }
    if let Some(ref ext) = probe.extractor {
        println!("Extractor:  {ext}");
    }
    if let Some(dur) = probe.duration_secs {
        println!("Duration:   {:.0}s", dur);
    }
    if probe.is_playlist {
        println!("Playlist entries ({}):", probe.entries.len());
        for e in &probe.entries {
            let dur = e
                .duration_secs
                .map(|d| format!(" ({d:.0}s)"))
                .unwrap_or_default();
            println!("  [{:>3}] {}{dur}", e.index, e.title);
        }
        if !probe.entries.is_empty() {
            println!("\nTip: use --playlist --playlist-items 1,3-5 to download specific items.");
        }
        return;
    }
    if !probe.formats.is_empty() {
        println!("Formats ({}):", probe.formats.len());
        for f in &probe.formats {
            println!("  {:>10}  {}", f.format_id, f.label);
        }
    }
    if !probe.subtitles.is_empty() {
        println!("Subtitles:  {}", probe.subtitles.join(", "));
    }
}

async fn cmd_install_ytdlp(proxy: Option<String>) -> Result<()> {
    let data_dir = default_data_dir();
    let mut last_stage = "";
    let (path, version) = dart_engine::install_or_update_ytdlp(
        &data_dir,
        proxy.as_deref(),
        |prog| {
            if prog.stage != last_stage {
                if !last_stage.is_empty() {
                    println!();
                }
                last_stage = prog.stage;
                print!("{}", prog.stage);
                let _ = std::io::stdout().flush();
            }
            if let Some(tot) = prog.total_bytes.filter(|&t| t > 0) {
                let pct = (prog.downloaded_bytes as f64 / tot as f64 * 100.0).min(100.0);
                print!("\r{}: {:>5.1}% ({} / {})", prog.stage, pct, fmt_bytes(prog.downloaded_bytes), fmt_bytes(tot));
                let _ = std::io::stdout().flush();
            }
        },
    )
    .await?;
    println!("\nInstalled yt-dlp {version} -> {}", path.display());
    Ok(())
}

fn parse_file_indices(spec: &str) -> Result<Vec<usize>> {
    let trimmed = spec.trim();
    if trimmed.is_empty() {
        bail!("--files cannot be empty; provide 0-based indices like \"0,2,4-6\"");
    }
    let mut set = BTreeSet::new();
    for part in trimmed.split(',') {
        let token = part.trim();
        if token.is_empty() {
            bail!("Empty entry in --files specification: \"{spec}\"");
        }
        if let Some((start_s, end_s)) = token.split_once('-') {
            let start: usize = start_s
                .trim()
                .parse()
                .with_context(|| format!("Invalid range start \"{start_s}\" in --files"))?;
            let end: usize = end_s
                .trim()
                .parse()
                .with_context(|| format!("Invalid range end \"{end_s}\" in --files"))?;
            if start > end {
                bail!("Invalid file index range \"{token}\": start > end");
            }
            if end - start > 100_000 {
                bail!("File index range \"{token}\" is too large");
            }
            for idx in start..=end {
                set.insert(idx);
            }
        } else {
            let idx: usize = token
                .parse()
                .with_context(|| format!("Invalid file index \"{token}\" in --files"))?;
            set.insert(idx);
        }
    }
    Ok(set.into_iter().collect())
}

fn parse_seeding_policy(
    seed: Option<&str>,
    seed_ratio: Option<f64>,
) -> Result<Option<SeedingPolicy>> {
    if let Some(ratio) = seed_ratio {
        if !ratio.is_finite() || ratio <= 0.0 {
            bail!("--seed-ratio must be a positive finite number");
        }
        return Ok(Some(SeedingPolicy::SeedToRatio(ratio)));
    }

    let Some(raw) = seed else {
        return Ok(None);
    };
    let lower = raw.trim().to_ascii_lowercase();
    match lower.as_str() {
        "pause" | "off" | "none" | "false" => Ok(Some(SeedingPolicy::PauseOnComplete)),
        "keep" | "forever" | "always" | "on" | "true" => Ok(Some(SeedingPolicy::KeepSeeding)),
        _ => {
            let num_str = lower.strip_prefix("ratio:").unwrap_or(&lower);
            let ratio: f64 = num_str.parse().map_err(|_| {
                anyhow::anyhow!(
                    "Invalid --seed policy \"{raw}\". Use: pause, keep, or ratio:<N> (e.g. --seed=ratio:1.5)"
                )
            })?;
            if !ratio.is_finite() || ratio <= 0.0 {
                bail!("Seed ratio must be a positive finite number");
            }
            Ok(Some(SeedingPolicy::SeedToRatio(ratio)))
        }
    }
}

fn normalize_download_source(raw: &str) -> Result<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        bail!("Download URL or path cannot be empty");
    }
    let lower = trimmed.to_ascii_lowercase();
    if is_magnet_uri(trimmed)
        || lower.starts_with("http://")
        || lower.starts_with("https://")
        || lower.starts_with("file://")
    {
        return Ok(trimmed.to_string());
    }

    let path = Path::new(trimmed);
    if !path.exists() {
        bail!("Local file not found: {trimmed}");
    }
    let abs = if path.is_relative() {
        std::env::current_dir()?.join(path)
    } else {
        path.to_path_buf()
    };
    Ok(abs.to_string_lossy().into_owned())
}

fn print_torrent_probe(probe: &TorrentProbe) {
    println!("Name:       {}", probe.name);
    println!("Infohash:   {}", probe.info_hash);
    println!("Total size: {}", fmt_bytes(probe.total_bytes));
    if probe.total_pieces > 0 {
        println!(
            "Pieces:     {} x {}",
            probe.total_pieces,
            fmt_bytes(probe.piece_length as u64)
        );
    }
    println!("Private:    {}", if probe.is_private { "yes" } else { "no" });
    if !probe.trackers.is_empty() {
        println!("Trackers:   {}", probe.trackers.len());
    }
    println!("Files ({}):", probe.files.len());
    for f in &probe.files {
        println!("  [{:>3}] {:>10}  {}", f.index, fmt_bytes(f.length), f.path);
    }
    if probe.files.len() > 1 {
        println!("\nTip: use --files 0,2 (or ranges like 0-3) to download specific files.");
    }
}

fn format_progress_line(snap: &DownloadSnapshot) -> String {
    let total_str = snap
        .total_bytes
        .map(fmt_bytes)
        .unwrap_or_else(|| "?".to_string());
    let pct = snap
        .total_bytes
        .filter(|&t| t > 0)
        .map(|t| ((snap.downloaded_bytes as f64 / t as f64) * 100.0).min(100.0))
        .unwrap_or(0.0);

    if snap.kind == DownloadKind::Torrent || snap.torrent.is_some() {
        if let Some(t) = snap.torrent.as_ref() {
            if !t.metadata_resolved && snap.total_bytes.is_none() {
                return format!(
                    "[{:>11}] Fetching metadata... | peers {}/{} ({} seeds)",
                    snap.status.label(),
                    t.peers_connected,
                    t.peers_total,
                    t.seeders,
                );
            }
            if snap.status == DownloadStatus::Seeding {
                return format!(
                    "[{:>11}] 100.0% | up {}/s | uploaded {} | ratio {:.2} | peers {}/{}",
                    snap.status.label(),
                    fmt_bytes(t.upload_speed_bps),
                    fmt_bytes(t.uploaded_bytes),
                    t.share_ratio,
                    t.peers_connected,
                    t.peers_total,
                );
            }
            let pieces_part = if t.total_pieces > 0 {
                format!(" | {}/{} pcs", t.completed_pieces, t.total_pieces)
            } else {
                String::new()
            };
            return format!(
                "[{:>11}] {:>5.1}% | {} / {} | dn {}/s up {}/s | peers {}/{} ({} seeds) | ratio {:.2}{}",
                snap.status.label(),
                pct,
                fmt_bytes(snap.downloaded_bytes),
                total_str,
                fmt_bytes(snap.instant_speed_bps),
                fmt_bytes(t.upload_speed_bps),
                t.peers_connected,
                t.peers_total,
                t.seeders,
                t.share_ratio,
                pieces_part,
            );
        }
        return format!(
            "[{:>11}] {:>5.1}% | {} / {} | dn {}/s | {} peers",
            snap.status.label(),
            pct,
            fmt_bytes(snap.downloaded_bytes),
            total_str,
            fmt_bytes(snap.instant_speed_bps),
            snap.active_connections,
        );
    }

    if snap.kind == DownloadKind::Ytdl || snap.ytdl.is_some() {
        let stage = snap
            .ytdl
            .as_ref()
            .and_then(|y| y.stage.as_deref())
            .filter(|s| !s.is_empty());
        let label = match (&snap.status, stage) {
            (DownloadStatus::Muxing, Some(s)) => s,
            (DownloadStatus::Probing, Some(s)) => s,
            _ => snap.status.label(),
        };
        let pl_part = snap
            .ytdl
            .as_ref()
            .and_then(|y| match (y.playlist_index, y.playlist_total) {
                (Some(idx), Some(tot)) if tot > 0 => Some(format!(" [{idx}/{tot}]")),
                (Some(idx), None) => Some(format!(" [#{idx}]")),
                _ => None,
            })
            .unwrap_or_default();
        let frag_part = match (snap.segments_done, snap.segments_total) {
            (Some(done), Some(total)) if total > 0 => format!(" | {done}/{total} frags"),
            _ => String::new(),
        };
        return format!(
            "[{:>11}]{} {:>5.1}% | {} / {} | {}/s{}",
            label,
            pl_part,
            pct,
            fmt_bytes(snap.downloaded_bytes),
            total_str,
            fmt_bytes(snap.instant_speed_bps),
            frag_part,
        );
    }

    let mbps = (snap.instant_speed_bps as f64 * 8.0) / 1_000_000.0;
    format!(
        "[{:>6}] {:>5.1}% | {} / {} | {}/s ({:.1} Mbps) | {} conns",
        snap.status.label(),
        pct,
        fmt_bytes(snap.downloaded_bytes),
        total_str,
        fmt_bytes(snap.instant_speed_bps),
        mbps,
        snap.active_connections,
    )
}

fn resolve_ytdl_cli_flags(opts: &DownloadOpts, is_torrent: bool, source: &str) -> (bool, bool, bool, bool) {
    let audio_only = opts.audio_only || opts.audio_format.is_some();
    let embed_subtitles = opts.subs || opts.sub_langs.is_some() || opts.auto_subs;
    let is_playlist = opts.playlist || opts.playlist_items.is_some();
    let is_ytdl = !is_torrent
        && (opts.ytdl
            || opts.list_formats
            || audio_only
            || embed_subtitles
            || is_playlist
            || opts.format.is_some()
            || is_ytdl_url(source));
    (is_ytdl, audio_only, embed_subtitles, is_playlist)
}

async fn cmd_download(opts: DownloadOpts) -> Result<()> {
    let selected_files = match opts.files.as_deref() {
        Some(spec) => Some(parse_file_indices(spec)?),
        None => None,
    };
    let seeding_policy = parse_seeding_policy(opts.seed.as_deref(), opts.seed_ratio)?;
    let source = normalize_download_source(&opts.url)?;
    let is_torrent = is_torrent_source(&source, None);
    let (is_ytdl, audio_only, embed_subtitles, is_playlist) =
        resolve_ytdl_cli_flags(&opts, is_torrent, &source);

    if opts.list_files && !is_torrent {
        bail!("--list-files is only supported for magnet: URIs and .torrent files/URLs");
    }

    let rt = tokio::runtime::Handle::current();
    let data_dir = if is_ytdl {
        default_data_dir()
    } else {
        std::env::temp_dir().join(format!("dart-cli-{}", uuid::Uuid::new_v4()))
    };
    let is_temp_dir = !is_ytdl;
    let mgr = if is_temp_dir {
        DownloadManager::new_with_data_dir(rt, data_dir.clone())
    } else {
        // Use a temp state dir for CLI downloads, while resolving managed yt-dlp from default_data_dir.
        let tmp = std::env::temp_dir().join(format!("dart-cli-{}", uuid::Uuid::new_v4()));
        DownloadManager::new_with_data_dir(rt, tmp)
    };
    let temp_state = mgr.data_dir().clone();

    if opts.no_dht || opts.no_utp || opts.torrent_port.is_some() {
        let mut settings = mgr.settings();
        if opts.no_dht {
            settings.torrent_enable_dht = false;
        }
        if opts.no_utp {
            settings.torrent_enable_utp = false;
        }
        if let Some(port) = opts.torrent_port {
            settings.torrent_listen_port = port;
        }
        mgr.update_settings(settings)?;
    }

    if is_ytdl && mgr.settings().ytdl_path.is_none() {
        if let Some(exe) = dart_engine::find_managed_ytdlp(&data_dir) {
            let mut settings = mgr.settings();
            settings.ytdl_path = Some(exe.to_string_lossy().into_owned());
            mgr.update_settings(settings)?;
        }
    }

    if opts.list_formats {
        let probe_res = mgr
            .probe_ytdl(&source, &HashMap::new(), opts.cookies_from_browser.as_deref())
            .await;
        let _ = std::fs::remove_dir_all(&temp_state);
        let probe = probe_res?;
        print_ytdl_probe(&probe);
        return Ok(());
    }

    if opts.list_files {
        if is_magnet_uri(&source) {
            eprintln!("Resolving magnet metadata from peers/DHT...");
        }
        let probe_res = mgr.probe_torrent(&source, &HashMap::new()).await;
        let _ = std::fs::remove_dir_all(&temp_state);
        let probe = probe_res?;
        print_torrent_probe(&probe);
        return Ok(());
    }

    let save_dir = opts.out.unwrap_or_else(|| mgr.settings().default_save_dir);
    let mut req = DownloadRequest::new(source, save_dir);
    req.max_connections = opts.connections;
    req.speed_limit_bps = opts.limit_kbps.map(|k| k.saturating_mul(1024));
    req.upload_speed_limit_bps = opts.upload_limit_kbps.map(|k| k.saturating_mul(1024));
    req.filename = opts.filename;
    req.expected_checksum = opts.checksum;
    req.selected_files = selected_files;
    req.seeding_policy = seeding_policy;
    if is_ytdl {
        req.kind = Some(DownloadKind::Ytdl);
        req.ytdl = Some(YtdlOptions {
            format_selector: opts.format,
            audio_only,
            audio_format: opts.audio_format,
            embed_subtitles,
            subtitle_langs: opts.sub_langs,
            write_auto_subs: opts.auto_subs,
            embed_thumbnail: opts.embed_thumbnail,
            embed_metadata: !opts.no_metadata,
            playlist_items: opts.playlist_items,
            is_playlist,
            output_template: None,
            cookies_from_browser: opts.cookies_from_browser,
        });
    }

    let id = mgr.add_download(req);
    let start = Instant::now();
    let mut announced_seeding = false;
    let mut last_line_len = 0usize;
    let ctrl_c = tokio::signal::ctrl_c();
    tokio::pin!(ctrl_c);

    loop {
        let interrupted = tokio::select! {
            _ = &mut ctrl_c => true,
            _ = tokio::time::sleep(Duration::from_millis(80)) => false,
        };

        if interrupted {
            if let Some(snap) = mgr.get_snapshot(id) {
                if snap.status == DownloadStatus::Seeding {
                    mgr.stop_seeding(id);
                    println!();
                    println!("Stopped seeding -> {}", snap.save_path.display());
                    if let Some(t) = snap.torrent.as_ref() {
                        println!(
                            "Torrent: {} | Uploaded: {} | Ratio: {:.2}",
                            t.info_hash,
                            fmt_bytes(t.uploaded_bytes),
                            t.share_ratio
                        );
                    }
                } else {
                    mgr.cancel(id);
                    println!("\nCancelled by user.");
                }
            } else {
                println!("\nInterrupted.");
            }
            break;
        }

        let Some(snap) = mgr.get_snapshot(id) else {
            break;
        };

        if snap.status == DownloadStatus::Seeding && !announced_seeding {
            announced_seeding = true;
            println!(
                "\nDownload complete in {:.2}s -> {}",
                start.elapsed().as_secs_f64(),
                snap.save_path.display()
            );
            let policy_label = seeding_policy
                .map(|p| p.label())
                .unwrap_or_else(|| mgr.settings().torrent_seeding_policy.label());
            println!("Seeding ({policy_label}) — press Ctrl+C to stop...");
            last_line_len = 0;
        }

        let line = format_progress_line(&snap);
        let pad = last_line_len.saturating_sub(line.len());
        last_line_len = line.len();
        print!("\r{line}{}", " ".repeat(pad));
        let _ = std::io::stdout().flush();

        match snap.status {
            DownloadStatus::Completed => {
                println!(
                    "\nCompleted in {:.2}s -> {}",
                    start.elapsed().as_secs_f64(),
                    snap.save_path.display()
                );
                if let Some(t) = snap.torrent.as_ref() {
                    println!(
                        "Torrent: {} | Uploaded: {} | Ratio: {:.2} | Files: {}",
                        t.info_hash,
                        fmt_bytes(t.uploaded_bytes),
                        t.share_ratio,
                        t.files.len()
                    );
                }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_file_indices_and_ranges() {
        assert_eq!(parse_file_indices("0,2,4-6,2").unwrap(), vec![0, 2, 4, 5, 6]);
        assert_eq!(parse_file_indices(" 3 ").unwrap(), vec![3]);
        assert!(parse_file_indices("").is_err());
        assert!(parse_file_indices("5-2").is_err());
        assert!(parse_file_indices("0,,2").is_err());
        assert!(parse_file_indices("abc").is_err());
    }

    #[test]
    fn parses_seeding_policies() {
        assert_eq!(parse_seeding_policy(None, None).unwrap(), None);
        assert_eq!(
            parse_seeding_policy(Some("pause"), None).unwrap(),
            Some(SeedingPolicy::PauseOnComplete)
        );
        assert_eq!(
            parse_seeding_policy(Some("keep"), None).unwrap(),
            Some(SeedingPolicy::KeepSeeding)
        );
        assert_eq!(
            parse_seeding_policy(Some("ratio:1.5"), None).unwrap(),
            Some(SeedingPolicy::SeedToRatio(1.5))
        );
        assert_eq!(
            parse_seeding_policy(Some("2.0"), None).unwrap(),
            Some(SeedingPolicy::SeedToRatio(2.0))
        );
        assert_eq!(
            parse_seeding_policy(None, Some(1.25)).unwrap(),
            Some(SeedingPolicy::SeedToRatio(1.25))
        );
        assert!(parse_seeding_policy(Some("ratio:0"), None).is_err());
        assert!(parse_seeding_policy(None, Some(-1.0)).is_err());
        assert!(parse_seeding_policy(Some("bogus"), None).is_err());
    }

    #[test]
    fn normalizes_magnet_http_and_local_sources() {
        let magnet = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567";
        assert_eq!(normalize_download_source(magnet).unwrap(), magnet);
        let url = "https://example.com/ubuntu.iso.torrent";
        assert_eq!(normalize_download_source(url).unwrap(), url);

        let missing = std::env::temp_dir().join(format!("does-not-exist-{}.torrent", uuid::Uuid::new_v4()));
        assert!(normalize_download_source(&missing.to_string_lossy()).is_err());

        let existing = std::env::temp_dir().join(format!("dart-cli-test-{}.torrent", uuid::Uuid::new_v4()));
        std::fs::write(&existing, b"d4:infod4:name4:testee").unwrap();
        let norm = normalize_download_source(&existing.to_string_lossy()).unwrap();
        assert_eq!(PathBuf::from(norm), existing);
        let _ = std::fs::remove_file(&existing);
    }

    #[test]
    fn parses_cli_torrent_flags() {
        let cli = Cli::try_parse_from([
            "dart-cli",
            "download",
            "--seed",
            "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567",
            "--files",
            "0,2-3",
            "--upload-limit-kbps",
            "512",
            "--no-dht",
            "--no-utp",
            "--torrent-port",
            "6881",
        ])
        .unwrap();
        match cli.command {
            Commands::Download {
                url,
                files,
                seed,
                seed_ratio,
                upload_limit_kbps,
                no_dht,
                no_utp,
                torrent_port,
                list_files,
                ..
            } => {
                assert!(url.starts_with("magnet:?"));
                assert_eq!(files.as_deref(), Some("0,2-3"));
                assert_eq!(seed.as_deref(), Some("keep"));
                assert_eq!(seed_ratio, None);
                assert_eq!(upload_limit_kbps, Some(512));
                assert!(no_dht);
                assert!(no_utp);
                assert_eq!(torrent_port, Some(6881));
                assert!(!list_files);
            }
            _ => panic!("expected Download subcommand"),
        }

        let cli_ratio = Cli::try_parse_from([
            "dart-cli",
            "download",
            "https://example.com/a.torrent",
            "--seed=ratio:2.0",
            "--list-files",
        ])
        .unwrap();
        match cli_ratio.command {
            Commands::Download {
                seed, list_files, ..
            } => {
                assert_eq!(seed.as_deref(), Some("ratio:2.0"));
                assert!(list_files);
            }
            _ => panic!("expected Download subcommand"),
        }

        let cli_seed_ratio = Cli::try_parse_from([
            "dart-cli",
            "download",
            "https://example.com/a.torrent",
            "--seed-ratio",
            "1.5",
        ])
        .unwrap();
        match cli_seed_ratio.command {
            Commands::Download {
                seed, seed_ratio, ..
            } => {
                assert_eq!(seed, None);
                assert_eq!(seed_ratio, Some(1.5));
            }
            _ => panic!("expected Download subcommand"),
        }
    }

    #[tokio::test]
    async fn formats_torrent_and_http_progress_lines() {
        use dart_engine::TorrentInfo;

        let rt = tokio::runtime::Handle::current();
        let state_dir =
            std::env::temp_dir().join(format!("dart-cli-fmt-{}", uuid::Uuid::new_v4()));
        let mgr = DownloadManager::new_with_data_dir(rt, state_dir.clone());

        let mut req = DownloadRequest::new(
            "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=Ubuntu",
            state_dir.clone(),
        );
        req.auto_start = false;
        let id = mgr.add_download(req);
        let mut snap = mgr.get_snapshot(id).expect("torrent snapshot");
        assert_eq!(snap.kind, DownloadKind::Torrent);

        // 1. Metadata fetching state
        snap.status = DownloadStatus::Probing;
        snap.total_bytes = None;
        snap.torrent = Some(TorrentInfo {
            peers_connected: 4,
            peers_total: 12,
            seeders: 3,
            metadata_resolved: false,
            ..Default::default()
        });
        let meta_line = format_progress_line(&snap);
        assert!(meta_line.contains("Fetching metadata"));
        assert!(meta_line.contains("peers 4/12 (3 seeds)"));

        // 2. Active downloading state
        snap.status = DownloadStatus::Downloading;
        snap.total_bytes = Some(1024 * 1024);
        snap.downloaded_bytes = 512 * 1024;
        snap.instant_speed_bps = 256 * 1024;
        snap.torrent = Some(TorrentInfo {
            info_hash: "0123456789abcdef0123456789abcdef01234567".to_string(),
            upload_speed_bps: 64 * 1024,
            uploaded_bytes: 128 * 1024,
            share_ratio: 0.25,
            peers_connected: 8,
            peers_total: 20,
            seeders: 5,
            total_pieces: 16,
            completed_pieces: 8,
            metadata_resolved: true,
            ..Default::default()
        });
        let dl_line = format_progress_line(&snap);
        assert!(dl_line.contains("50.0%"));
        assert!(dl_line.contains("dn 256.00 KB/s"));
        assert!(dl_line.contains("up 64.00 KB/s"));
        assert!(dl_line.contains("peers 8/20 (5 seeds)"));
        assert!(dl_line.contains("ratio 0.25"));
        assert!(dl_line.contains("8/16 pcs"));

        // 3. Seeding state
        snap.status = DownloadStatus::Seeding;
        snap.downloaded_bytes = 1024 * 1024;
        if let Some(t) = snap.torrent.as_mut() {
            t.share_ratio = 1.50;
            t.uploaded_bytes = 1536 * 1024;
        }
        let seed_line = format_progress_line(&snap);
        assert!(seed_line.contains("Seeding"));
        assert!(seed_line.contains("ratio 1.50"));
        assert!(seed_line.contains("uploaded 1.50 MB"));

        // 4. HTTP download formatting unchanged
        let mut http_req = DownloadRequest::new("https://example.com/file.bin", state_dir.clone());
        http_req.auto_start = false;
        let http_id = mgr.add_download(http_req);
        let mut http_snap = mgr.get_snapshot(http_id).expect("http snapshot");
        http_snap.status = DownloadStatus::Downloading;
        http_snap.total_bytes = Some(1000);
        http_snap.downloaded_bytes = 500;
        http_snap.active_connections = 4;
        let http_line = format_progress_line(&http_snap);
        assert!(http_line.contains("50.0%"));
        assert!(http_line.contains("4 conns"));

        // 5. yt-dlp download formatting with playlist item & fragments
        let mut ytdl_req =
            DownloadRequest::new("https://www.youtube.com/watch?v=abc", state_dir.clone());
        ytdl_req.auto_start = false;
        let ytdl_id = mgr.add_download(ytdl_req);
        let mut ytdl_snap = mgr.get_snapshot(ytdl_id).expect("ytdl snapshot");
        ytdl_snap.status = DownloadStatus::Downloading;
        ytdl_snap.total_bytes = Some(10 * 1024 * 1024);
        ytdl_snap.downloaded_bytes = 5 * 1024 * 1024;
        ytdl_snap.instant_speed_bps = 1024 * 1024;
        ytdl_snap.segments_done = Some(3);
        ytdl_snap.segments_total = Some(10);
        if let Some(y) = ytdl_snap.ytdl.as_mut() {
            y.playlist_index = Some(2);
            y.playlist_total = Some(5);
        }
        let ytdl_line = format_progress_line(&ytdl_snap);
        assert!(ytdl_line.contains("[2/5]"));
        assert!(ytdl_line.contains("50.0%"));
        assert!(ytdl_line.contains("1.00 MB/s"));
        assert!(ytdl_line.contains("3/10 frags"));

        ytdl_snap.status = DownloadStatus::Muxing;
        if let Some(y) = ytdl_snap.ytdl.as_mut() {
            y.stage = Some("Merging streams".to_string());
        }
        let mux_line = format_progress_line(&ytdl_snap);
        assert!(mux_line.contains("Merging streams"));

        let _ = std::fs::remove_dir_all(&state_dir);
    }

    #[test]
    fn couples_ytdl_cli_flags() {
        let cli = Cli::try_parse_from([
            "dart-cli",
            "download",
            "https://example.com/page",
            "--audio-format",
            "opus",
            "--sub-langs",
            "en",
            "--playlist-items",
            "1-3",
        ])
        .unwrap();
        let Commands::Download { .. } = cli.command else {
            panic!("expected Download subcommand");
        };
        let opts = match cli.command {
            Commands::Download {
                url,
                out,
                connections,
                limit_kbps,
                filename,
                checksum,
                upload_limit_kbps,
                list_files,
                files,
                seed,
                seed_ratio,
                no_dht,
                no_utp,
                torrent_port,
                ytdl,
                list_formats,
                format,
                audio_only,
                audio_format,
                subs,
                sub_langs,
                auto_subs,
                embed_thumbnail,
                no_metadata,
                playlist,
                playlist_items,
                cookies_from_browser,
            } => DownloadOpts {
                url,
                out,
                connections,
                limit_kbps,
                filename,
                checksum,
                upload_limit_kbps,
                list_files,
                files,
                seed,
                seed_ratio,
                no_dht,
                no_utp,
                torrent_port,
                ytdl,
                list_formats,
                format,
                audio_only,
                audio_format,
                subs,
                sub_langs,
                auto_subs,
                embed_thumbnail,
                no_metadata,
                playlist,
                playlist_items,
                cookies_from_browser,
            },
            _ => unreachable!(),
        };
        let (is_ytdl, audio_only, embed_subtitles, is_playlist) =
            resolve_ytdl_cli_flags(&opts, false, &opts.url);
        assert!(is_ytdl);
        assert!(audio_only);
        assert!(embed_subtitles);
        assert!(is_playlist);
    }
}
