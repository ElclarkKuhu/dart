use anyhow::Result;
use dart_engine::{DownloadId, DownloadKind, DownloadManager, DownloadRequest, YtdlOptions};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tracing::{info, warn};
use uuid::Uuid;

#[derive(Debug, Clone)]
pub enum IpcCommand {
    AddDownload {
        url: String,
        filename: Option<String>,
        headers: HashMap<String, String>,
        kind: DownloadKind,
        ytdl: Option<YtdlOptions>,
        ytdl_embed_metadata_unset: bool,
    },
    DownloadAdded(DownloadId),
    FocusWindow,
}

#[derive(Debug, Serialize, Deserialize)]
struct IpcInfoFile {
    port: u16,
    token: String,
    #[allow(dead_code)]
    pid: u32,
}

#[derive(Debug, Serialize)]
struct OutgoingEnvelope<'a> {
    token: &'a str,
    payload: &'a serde_json::Value,
}

#[derive(Debug, Deserialize)]
struct Envelope {
    token: String,
    payload: serde_json::Value,
}

pub struct IpcBridge {
    queue: Mutex<VecDeque<IpcCommand>>,
}

impl IpcBridge {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::new(VecDeque::new()),
        })
    }

    pub fn push(&self, cmd: IpcCommand) {
        self.queue.lock().push_back(cmd);
    }

    pub fn drain(&self) -> Vec<IpcCommand> {
        let mut q = self.queue.lock();
        q.drain(..).collect()
    }
}

pub async fn start_ipc_server(
    data_dir: PathBuf,
    bridge: Arc<IpcBridge>,
    manager: Arc<DownloadManager>,
) -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    let token = format!("{}{}", Uuid::new_v4().simple(), Uuid::new_v4().simple());

    std::fs::create_dir_all(&data_dir)?;
    let ipc_path = data_dir.join("ipc.json");
    let tmp_path = data_dir.join(format!("ipc.{}.tmp", std::process::id()));
    let info = IpcInfoFile {
        port,
        token: token.clone(),
        pid: std::process::id(),
    };
    let encoded = serde_json::to_vec_pretty(&info)?;
    std::fs::write(&tmp_path, &encoded)?;
    if std::fs::rename(&tmp_path, &ipc_path).is_err() {
        let _ = std::fs::remove_file(&tmp_path);
        std::fs::write(&ipc_path, &encoded)?;
    }
    info!("Dart IPC server listening on 127.0.0.1:{}", port);

    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                break;
            };
            let _ = stream.set_nodelay(true);
            let expected_token = token.clone();
            let br = Arc::clone(&bridge);
            let mgr = Arc::clone(&manager);
            tokio::spawn(async move {
                let (reader_half, mut writer_half) = stream.into_split();
                let mut reader = BufReader::new(reader_half);
                let mut line = String::new();
                loop {
                    line.clear();
                    match reader.read_line(&mut line).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {}
                    }
                    let trimmed = line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    let resp = match serde_json::from_str::<Envelope>(trimmed) {
                        Ok(env) if env.token == expected_token => {
                            handle_payload(env.payload, &br, Some(&mgr))
                        }
                        Ok(_) => {
                            serde_json::json!({ "ok": false, "error": "Unauthorized IPC token" })
                        }
                        Err(e) => {
                            warn!("Invalid IPC message: {}", e);
                            serde_json::json!({ "ok": false, "error": e.to_string() })
                        }
                    };
                    let mut out = serde_json::to_vec(&resp).unwrap_or_default();
                    out.push(b'\n');
                    if writer_half.write_all(&out).await.is_err()
                        || writer_half.flush().await.is_err()
                    {
                        break;
                    }
                }
            });
        }
    });

    Ok(())
}

/// Removes `ipc.json` on clean shutdown if it still belongs to the current process.
pub fn remove_ipc_file(data_dir: &std::path::Path) {
    let ipc_path = data_dir.join("ipc.json");
    if let Ok(raw) = std::fs::read(&ipc_path) {
        if let Ok(info) = serde_json::from_slice::<IpcInfoFile>(&raw) {
            if info.pid == std::process::id() {
                let _ = std::fs::remove_file(&ipc_path);
            }
        }
    }
}

/// Attempts to send a single IPC command to an already-running Dart desktop instance.
/// Returns `Some(response)` if a running instance accepted the request, or `None` if
/// no live Dart instance is listening.
pub fn send_ipc_to_running(
    data_dir: &std::path::Path,
    payload: &serde_json::Value,
) -> Option<serde_json::Value> {
    use std::io::{BufRead, Write};
    use std::net::{SocketAddr, TcpStream};
    use std::time::Duration;

    let raw = std::fs::read(data_dir.join("ipc.json")).ok()?;
    let info: IpcInfoFile = serde_json::from_slice(&raw).ok()?;
    let addr = SocketAddr::from(([127, 0, 0, 1], info.port));
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(400)).ok()?;
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(2)));

    let env = OutgoingEnvelope {
        token: &info.token,
        payload,
    };
    let mut line = serde_json::to_vec(&env).ok()?;
    line.push(b'\n');
    stream.write_all(&line).ok()?;
    stream.flush().ok()?;

    let mut resp_line = String::new();
    let mut reader = std::io::BufReader::new(stream);
    reader.read_line(&mut resp_line).ok()?;
    serde_json::from_str(resp_line.trim()).ok()
}

fn handle_payload(
    payload: serde_json::Value,
    bridge: &IpcBridge,
    manager: Option<&Arc<DownloadManager>>,
) -> serde_json::Value {
    let msg_type = payload
        .get("type")
        .and_then(|v| v.as_str())
        .unwrap_or("ping");

    match msg_type {
        "ping" => serde_json::json!({ "ok": true, "app": "Dart" }),
        "focus" => {
            bridge.push(IpcCommand::FocusWindow);
            serde_json::json!({ "ok": true })
        }
        "add_download" | "add_stream" | "add_torrent" | "add_ytdl" => {
            let Some(raw_url) = payload.get("url").and_then(|v| v.as_str()) else {
                return serde_json::json!({ "ok": false, "error": "Missing URL" });
            };
            let url = raw_url.trim();
            if url.is_empty() {
                return serde_json::json!({ "ok": false, "error": "Missing URL" });
            }
            let filename = payload
                .get("filename")
                .and_then(|v| v.as_str())
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            let headers: HashMap<String, String> = payload
                .get("headers")
                .and_then(|v| serde_json::from_value(v.clone()).ok())
                .unwrap_or_default();
            let ytdl_raw = payload.get("ytdl");
            let ytdl_embed_metadata_unset = ytdl_raw
                .and_then(|v| v.as_object())
                .is_some_and(|obj| !obj.contains_key("embed_metadata"));
            let ytdl: Option<YtdlOptions> = ytdl_raw
                .and_then(|v| serde_json::from_value(v.clone()).ok());
            let kind = if msg_type == "add_torrent" {
                DownloadKind::Torrent
            } else if msg_type == "add_ytdl" {
                DownloadKind::Ytdl
            } else {
                match payload
                    .get("kind")
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_ascii_lowercase())
                    .as_deref()
                {
                    Some("torrent") => DownloadKind::Torrent,
                    Some("hls") => DownloadKind::Hls,
                    Some("dash") => DownloadKind::Dash,
                    Some("ytdl") | Some("yt-dlp") => DownloadKind::Ytdl,
                    Some("http") => DownloadKind::Http,
                    _ => dart_engine::detect_download_kind(url, None),
                }
            };
            let total_bytes = payload
                .get("total_bytes")
                .and_then(|v| v.as_u64())
                .filter(|&n| n > 0);
            let accept_ranges = payload.get("accept_ranges").and_then(|v| v.as_bool());
            let etag = payload
                .get("etag")
                .and_then(|v| v.as_str())
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            let last_modified = payload
                .get("last_modified")
                .and_then(|v| v.as_str())
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());

            if let Some(mgr) = manager {
                let settings = mgr.settings();
                let mut ytdl = ytdl;
                if ytdl_embed_metadata_unset {
                    if let Some(ref mut opts) = ytdl {
                        opts.embed_metadata = settings.ytdl_embed_metadata;
                    }
                }
                let mut req = DownloadRequest::new(url.to_string(), settings.default_save_dir);
                req.filename = filename;
                req.headers = headers;
                req.max_connections = settings.default_max_connections;
                req.kind = Some(kind);
                req.ytdl = ytdl;
                req.known_total_bytes = total_bytes;
                req.known_accept_ranges = accept_ranges;
                req.known_etag = etag;
                req.known_last_modified = last_modified;
                let id = mgr.add_download(req);
                bridge.push(IpcCommand::DownloadAdded(id));
                return serde_json::json!({ "ok": true, "id": id.to_string() });
            }

            bridge.push(IpcCommand::AddDownload {
                url: url.to_string(),
                filename,
                headers,
                kind,
                ytdl,
                ytdl_embed_metadata_unset,
            });
            serde_json::json!({ "ok": true })
        }
        other => serde_json::json!({ "ok": false, "error": format!("Unknown command: {other}") }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn handles_ping_and_add_download_payloads() {
        let bridge = IpcBridge::new();
        let ping_resp = handle_payload(serde_json::json!({ "type": "ping" }), &bridge, None);
        assert_eq!(ping_resp["ok"], true);

        let add_resp = handle_payload(
            serde_json::json!({
                "type": "add_download",
                "url": "https://cdn.example.com/video.m3u8",
                "filename": "test.mp4",
                "headers": { "Referer": "https://example.com" }
            }),
            &bridge,
            None,
        );
        assert_eq!(add_resp["ok"], true);

        let cmds = bridge.drain();
        assert_eq!(cmds.len(), 1);
        match &cmds[0] {
            IpcCommand::AddDownload { url, kind, .. } => {
                assert_eq!(url, "https://cdn.example.com/video.m3u8");
                assert_eq!(*kind, DownloadKind::Hls);
            }
            _ => panic!("Expected AddDownload"),
        }
    }

    #[test]
    fn handles_magnet_and_torrent_payloads() {
        let bridge = IpcBridge::new();

        let magnet_resp = handle_payload(
            serde_json::json!({
                "type": "add_download",
                "url": "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=Ubuntu",
                "filename": null,
                "headers": {}
            }),
            &bridge,
            None,
        );
        assert_eq!(magnet_resp["ok"], true);

        let torrent_url_resp = handle_payload(
            serde_json::json!({
                "type": "add_download",
                "url": "https://tracker.example.com/download/release.torrent",
                "filename": null,
                "headers": { "Cookie": "sid=abc" },
                "kind": "Torrent"
            }),
            &bridge,
            None,
        );
        assert_eq!(torrent_url_resp["ok"], true);

        let local_resp = handle_payload(
            serde_json::json!({
                "type": "add_torrent",
                "url": "C:\\Users\\test\\ubuntu.torrent"
            }),
            &bridge,
            None,
        );
        assert_eq!(local_resp["ok"], true);

        let cmds = bridge.drain();
        assert_eq!(cmds.len(), 3);
        match &cmds[0] {
            IpcCommand::AddDownload {
                url,
                filename,
                kind,
                ..
            } => {
                assert!(url.starts_with("magnet:?"));
                assert!(filename.is_none());
                assert_eq!(*kind, DownloadKind::Torrent);
            }
            _ => panic!("Expected AddDownload for magnet"),
        }
        match &cmds[1] {
            IpcCommand::AddDownload {
                url,
                filename,
                headers,
                kind,
                ..
            } => {
                assert_eq!(url, "https://tracker.example.com/download/release.torrent");
                assert!(filename.is_none());
                assert_eq!(headers.get("Cookie").map(String::as_str), Some("sid=abc"));
                assert_eq!(*kind, DownloadKind::Torrent);
            }
            _ => panic!("Expected AddDownload for .torrent URL"),
        }
        match &cmds[2] {
            IpcCommand::AddDownload { url, kind, .. } => {
                assert_eq!(url, "C:\\Users\\test\\ubuntu.torrent");
                assert_eq!(*kind, DownloadKind::Torrent);
            }
            _ => panic!("Expected AddDownload for local .torrent"),
        }
    }

    #[test]
    fn handles_ytdl_payloads() {
        let bridge = IpcBridge::new();
        let resp = handle_payload(
            serde_json::json!({
                "type": "add_ytdl",
                "url": "https://www.youtube.com/watch?v=abc",
                "ytdl": {
                    "audio_only": true,
                    "audio_format": "mp3",
                    "embed_thumbnail": true
                }
            }),
            &bridge,
            None,
        );
        assert_eq!(resp["ok"], true);
        let cmds = bridge.drain();
        assert_eq!(cmds.len(), 1);
        match &cmds[0] {
            IpcCommand::AddDownload {
                url,
                kind,
                ytdl,
                ytdl_embed_metadata_unset,
                ..
            } => {
                assert_eq!(url, "https://www.youtube.com/watch?v=abc");
                assert_eq!(*kind, DownloadKind::Ytdl);
                assert!(*ytdl_embed_metadata_unset);
                let opts = ytdl.as_ref().expect("expected ytdl options");
                assert!(opts.audio_only);
                assert_eq!(opts.audio_format.as_deref(), Some("mp3"));
                assert!(opts.embed_thumbnail);
            }
            _ => panic!("Expected AddDownload for ytdl"),
        }
    }
}
