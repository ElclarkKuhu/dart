# Dart — Download Manager

Dart is a high-speed native Windows download manager built in **Rust** with a GPU-accelerated **GPUI (`gpui-kit`)** desktop UI and a **Manifest V3 Chromium extension**.

> [!NOTE]
> **AI-Built Project Notice:** Dart was designed and built with AI assistance and is under active development. Expect occasional rough edges—bug reports, edge-case reproductions, and pull requests are very welcome.

## Features

- **Single-File NTFS Sparse Storage**: Concurrent workers write directly to their byte offsets inside a single `.dart.part` file via Windows `FSCTL_SET_SPARSE` and positional I/O (`seek_write`), avoiding duplicate temp space and finalizing with an atomic rename.
- **Isolated Multi-Socket HTTP/1.1 & Dual-Stack Spreading**: Each worker owns an isolated `reqwest::Client` connection rather than multiplexing over a single TCP socket, and distributes connections across resolved IPv6/IPv4 addresses.
- **Dynamic Work-Stealing & Adaptive AIMD Concurrency**: Idle workers bisect and steal half of the slowest worker's remaining byte range on keep-alive sockets, while AIMD scales connections based on measured throughput and backs off on `429`/`503` responses.
- **GPU-Accelerated Native UI**: Live segment map, throughput sparkline, dual `MB/s` + `Mbps` readouts, Server RTT & CDN PoP location detection, pop-out progress dialogs, Windows system tray icon, and `ITaskbarList3` taskbar progress.
- **HLS (`.m3u8` + AES-128) & DASH (`.mpd`) Streams**: The browser extension captures media streams along with exact `Cookie`/`Referer`/`User-Agent` headers, and Dart downloads segments concurrently and remuxes via `ffmpeg` (when installed).
- **Resilient Transfers & Verification**: Supports MD5/SHA-256 checksum verification, global and per-download token-bucket speed limits, and refreshing expired download URLs while preserving already downloaded byte ranges.

## Download, Installer & Self-Updater

Pre-built Windows x64 installers (`dart-setup-*-win64.exe`) and portable archives (`dart-*-win64.zip` containing `dart.exe`, `dart-cli.exe`, `dart-native-host.exe`, and `extension/`) are published automatically on [GitHub Releases](https://github.com/ElclarkKuhu/dart/releases):

- **Windows Installer (`dart-setup-*-win64.exe`)**: Per-user Inno Setup installer (`%LOCALAPPDATA%\Programs\Dart`, no UAC prompt required) with Start Menu/Desktop shortcuts, optional `dart-cli` user PATH integration, optional Windows startup, automatic Chromium Native Messaging host registration, and a clean Apps & Features uninstaller.
- **Built-In Self-Updater**: Dart checks GitHub Releases automatically on startup (configurable under **Settings -> Updates**) and supports switching between **Stable (`v*`)** and **Dev (`dev-latest`)** channels. Updates are SHA-256 verified, staged safely, swapped cleanly in place, and relaunched without losing your queue or settings.
- **CLI Self-Updater**: Run `dart-cli update` (or `dart-cli update --channel dev --relaunch` / `dart-cli update --check`) from any terminal.
- **Rolling `dev` pre-release (`dev-latest`)**: Built and tested on Windows (`windows-latest`) on every push to `dev`.
- **Versioned releases (`v*`)**: Tagged builds with `SHA256SUMS.txt`.

### Building the Installer Locally

Requires [Inno Setup 6](https://jrsoftware.org/isinfo.php) (`winget install JRSoftware.InnoSetup`):

```powershell
.\scripts\build-installer.ps1
```

### Automatic Dev Updates (Windows PowerShell)

If you test `dev` builds locally without compiling Rust on your machine, use [`scripts/update-dev.ps1`](scripts/update-dev.ps1) (defaults to `ElclarkKuhu/dart`):

```powershell
# One-shot check, download, SHA-256 verify, extract, and relaunch
.\scripts\update-dev.ps1

# Continuous background watcher (polls every 60s and updates automatically)
.\scripts\update-dev.ps1 -Watch
```

By default it installs binaries into `%LOCALAPPDATA%\Dart\dev-bin` without touching your saved queue or settings in `%LOCALAPPDATA%\Dart\`.

## Workspace Structure

- `crates/engine` (`dart-engine`): Async download engine, NTFS sparse positional storage, work-stealing scheduler, token-bucket speed limiter, CDN PoP/RTT probe, HLS/DASH downloader, and MD5/SHA-256 verifier.
- `crates/cli` (`dart-cli`): CLI downloader, synthetic multi-socket benchmark, and Native Messaging host installer.
- `crates/native-host` (`dart-native-host`): Chromium Native Messaging host executable (`com.dart.host`).
- `crates/app` (`dart`): GPUI native Windows desktop app with pop-out progress dialogs, tray icon, taskbar progress, and localhost IPC server.
- `extension/`: Chrome / Edge / Brave Manifest V3 extension (download interception + HLS/DASH media sniffer).

## Build from Source

Requires the Rust stable toolchain and Windows SDK (`rc.exe` + MSVC build tools).

```powershell
# Run engine, CLI, native host, and app tests
cargo test --workspace

# Benchmark multi-socket work-stealing vs single-stream baseline
cargo run -p dart-cli --release -- bench --size-mb 32 --per-conn-mbps 4

# Build all release binaries (dart.exe, dart-cli.exe, dart-native-host.exe)
cargo build --workspace --release

# Launch the desktop UI
.\target\release\dart.exe
```

## Browser Extension Setup (Chrome / Edge / Brave)

### Using the Windows Installer (Recommended)

1. Download and run `dart-setup-*-win64.exe` from [GitHub Releases](https://github.com/ElclarkKuhu/dart/releases). The installer automatically registers the Chromium Native Messaging host (`com.dart.host`) and installs the extension files to `%LOCALAPPDATA%\Programs\Dart\extension`.
2. Open `chrome://extensions` (or `edge://extensions` / `brave://extensions`), enable **Developer mode**, click **Load unpacked**, and select `%LOCALAPPDATA%\Programs\Dart\extension`.
3. Click the Dart extension icon in your browser toolbar to verify it shows **Connected**. (If your browser assigns a custom unpacked extension ID, register it via **Dart -> Settings -> System & Browser** or `dart-cli install-host --extension-id <ID>`.)

### Using the Portable Zip or Source Build

1. Extract `dart-*-win64.zip` (or build with `cargo build --workspace --release`) and launch `dart.exe` once so it automatically registers the Chromium Native Messaging host for its executable location.
2. Open `chrome://extensions` (or `edge://extensions` / `brave://extensions`), enable **Developer mode**, click **Load unpacked**, and select the `extension\` folder.
3. Click the Dart extension icon in your browser toolbar to verify it shows **Connected**.

## License

Licensed under the [MIT License](LICENSE).
