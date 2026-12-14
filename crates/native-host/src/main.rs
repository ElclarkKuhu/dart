use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::PathBuf;
use std::time::{Duration, Instant};

#[derive(Debug, Deserialize)]
struct IpcInfo {
    port: u16,
    token: String,
}

#[derive(Debug, Serialize)]
struct IpcEnvelope<'a> {
    token: &'a str,
    payload: &'a Value,
}

fn ipc_info_path() -> PathBuf {
    dirs::data_local_dir()
        .unwrap_or_else(|| PathBuf::from("."))
        .join("Dart")
        .join("ipc.json")
}

fn read_native_message<R: Read>(reader: &mut R) -> Result<Option<Value>> {
    let mut len_buf = [0u8; 4];
    match reader.read_exact(&mut len_buf) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let len = u32::from_le_bytes(len_buf) as usize;
    if len == 0 || len > 16 * 1024 * 1024 {
        bail!("Invalid Native Messaging payload length: {len}");
    }
    let mut msg_buf = vec![0u8; len];
    reader.read_exact(&mut msg_buf)?;
    let val: Value = serde_json::from_slice(&msg_buf)?;
    Ok(Some(val))
}

fn write_native_message<W: Write>(writer: &mut W, val: &Value) -> Result<()> {
    let bytes = serde_json::to_vec(val)?;
    let len = (bytes.len() as u32).to_le_bytes();
    writer.write_all(&len)?;
    writer.write_all(&bytes)?;
    writer.flush()?;
    Ok(())
}

struct IpcConnection {
    stream: TcpStream,
    token: String,
}

fn try_connect_ipc() -> Option<IpcConnection> {
    let path = ipc_info_path();
    let raw = std::fs::read(&path).ok()?;
    let info: IpcInfo = serde_json::from_slice(&raw).ok()?;
    let stream = TcpStream::connect(("127.0.0.1", info.port)).ok()?;
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    Some(IpcConnection {
        stream,
        token: info.token,
    })
}

fn should_launch_in_background(payload: &Value) -> bool {
    payload.get("type").and_then(|v| v.as_str()) != Some("focus")
}

fn launch_dart_app(background: bool) -> Result<()> {
    let self_exe = std::env::current_exe()?;
    let dir = self_exe.parent().context("No executable parent directory")?;
    let app_exe = dir.join(if cfg!(windows) { "dart.exe" } else { "dart" });
    if !app_exe.exists() {
        bail!("Could not find {} next to native host", app_exe.display());
    }

    let mut cmd = std::process::Command::new(app_exe);
    if background {
        cmd.arg("--background");
    }
    cmd.stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());

    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS: u32 = 0x00000008;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x00000200;
        cmd.creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP);
    }

    cmd.spawn()?;
    Ok(())
}

fn send_ipc_envelope_on(stream: &mut TcpStream, token: &str, payload: &Value) -> Result<Value> {
    let env = IpcEnvelope { token, payload };
    let mut line = serde_json::to_vec(&env)?;
    line.push(b'\n');
    stream.write_all(&line)?;
    stream.flush()?;

    let mut resp_line = String::new();
    let mut reader = std::io::BufReader::new(&*stream);
    use std::io::BufRead;
    let n = reader.read_line(&mut resp_line)?;
    if n == 0 {
        bail!("IPC server closed connection");
    }
    let resp: Value = serde_json::from_str(resp_line.trim())?;
    Ok(resp)
}

#[cfg(test)]
fn send_ipc_envelope(mut stream: TcpStream, token: &str, payload: &Value) -> Result<Value> {
    send_ipc_envelope_on(&mut stream, token, payload)
}

fn connect_or_launch_app(payload: &Value) -> Result<IpcConnection> {
    if let Some(conn) = try_connect_ipc() {
        return Ok(conn);
    }
    launch_dart_app(should_launch_in_background(payload))?;
    let deadline = Instant::now() + Duration::from_secs(6);
    loop {
        if let Some(conn) = try_connect_ipc() {
            return Ok(conn);
        }
        if Instant::now() >= deadline {
            bail!("Timed out waiting for Dart IPC server");
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}

fn forward_to_app(conn_slot: &mut Option<IpcConnection>, payload: &Value) -> Result<Value> {
    if let Some(conn) = conn_slot.as_mut() {
        if let Ok(resp) = send_ipc_envelope_on(&mut conn.stream, &conn.token, payload) {
            return Ok(resp);
        }
        *conn_slot = None;
    }

    let mut conn = connect_or_launch_app(payload)?;
    let resp = send_ipc_envelope_on(&mut conn.stream, &conn.token, payload)?;
    *conn_slot = Some(conn);
    Ok(resp)
}

fn main() {
    let stdin = std::io::stdin();
    let stdout = std::io::stdout();
    let mut in_lock = stdin.lock();
    let mut out_lock = stdout.lock();
    let mut ipc_conn: Option<IpcConnection> = None;

    while let Ok(Some(msg)) = read_native_message(&mut in_lock) {
        let reply = match forward_to_app(&mut ipc_conn, &msg) {
            Ok(v) => v,
            Err(err) => serde_json::json!({
                "ok": false,
                "error": err.to_string(),
            }),
        };
        if write_native_message(&mut out_lock, &reply).is_err() {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::{BufRead, BufReader, Cursor};
    use std::net::TcpListener;

    #[test]
    fn roundtrip_native_message_framing() {
        let input_json = serde_json::json!({ "type": "ping", "url": "https://example.com" });
        let mut wire = Vec::new();
        write_native_message(&mut wire, &input_json).unwrap();

        let mut cursor = Cursor::new(wire);
        let decoded = read_native_message(&mut cursor).unwrap().unwrap();
        assert_eq!(decoded, input_json);
    }

    #[test]
    fn roundtrip_magnet_and_torrent_native_messages() {
        let magnet = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=Ubuntu+24.04+LTS&tr=udp%3A%2F%2Ftracker.example.org%3A6969";
        let magnet_msg = serde_json::json!({
            "type": "add_download",
            "url": magnet,
            "filename": null,
            "headers": {},
            "kind": "Torrent"
        });
        let torrent_msg = serde_json::json!({
            "type": "add_download",
            "url": "https://tracker.example.org/download.php?id=42&file=ubuntu.iso.torrent",
            "filename": null,
            "headers": {
                "Cookie": "uid=1; pass=abc",
                "Referer": "https://tracker.example.org/details.php?id=42"
            },
            "kind": "Torrent"
        });

        let mut wire = Vec::new();
        write_native_message(&mut wire, &magnet_msg).unwrap();
        write_native_message(&mut wire, &torrent_msg).unwrap();

        let mut cursor = Cursor::new(wire);
        assert_eq!(read_native_message(&mut cursor).unwrap().unwrap(), magnet_msg);
        assert_eq!(read_native_message(&mut cursor).unwrap().unwrap(), torrent_msg);
        assert!(read_native_message(&mut cursor).unwrap().is_none());
    }

    #[test]
    fn forwards_magnet_and_torrent_envelopes_over_ipc() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut line = String::new();
            reader.read_line(&mut line).unwrap();
            let received: Value = serde_json::from_str(line.trim()).unwrap();

            let mut writer = stream;
            writer.write_all(b"{\"ok\":true}\n").unwrap();
            writer.flush().unwrap();
            received
        });

        let payload = serde_json::json!({
            "type": "add_download",
            "url": "magnet:?xt=urn:btih:abcdef0123456789abcdef0123456789abcdef01&dn=Test+Archive",
            "filename": null,
            "headers": {},
            "kind": "Torrent"
        });
        let stream = TcpStream::connect(addr).unwrap();
        let resp = send_ipc_envelope(stream, "secret-token", &payload).unwrap();
        assert_eq!(resp, serde_json::json!({ "ok": true }));

        let received = server.join().unwrap();
        assert_eq!(received["token"], "secret-token");
        assert_eq!(received["payload"], payload);
    }

    #[test]
    fn launches_in_background_for_downloads_and_pings() {
        assert!(should_launch_in_background(&serde_json::json!({
            "type": "add_download",
            "url": "https://example.com/file.zip"
        })));
        assert!(should_launch_in_background(&serde_json::json!({
            "type": "add_stream",
            "url": "https://example.com/video.m3u8"
        })));
        assert!(should_launch_in_background(&serde_json::json!({
            "type": "add_torrent",
            "url": "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567"
        })));
        assert!(should_launch_in_background(&serde_json::json!({
            "type": "ping"
        })));
        assert!(!should_launch_in_background(&serde_json::json!({
            "type": "focus"
        })));
    }

    #[test]
    fn reuses_persistent_ipc_connection_across_multiple_messages() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();

        let server = std::thread::spawn(move || {
            let (stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut writer = stream;
            let mut count = 0usize;
            let mut line = String::new();
            while reader.read_line(&mut line).unwrap() > 0 {
                if line.trim().is_empty() {
                    line.clear();
                    continue;
                }
                count += 1;
                let resp = format!("{{\"ok\":true,\"seq\":{count}}}\n");
                writer.write_all(resp.as_bytes()).unwrap();
                writer.flush().unwrap();
                line.clear();
            }
            count
        });

        let stream = TcpStream::connect(addr).unwrap();
        let _ = stream.set_nodelay(true);
        let mut slot = Some(IpcConnection {
            stream,
            token: "tok".to_string(),
        });

        let r1 = forward_to_app(&mut slot, &serde_json::json!({ "type": "ping" })).unwrap();
        let r2 = forward_to_app(&mut slot, &serde_json::json!({ "type": "ping" })).unwrap();
        assert_eq!(r1["seq"], 1);
        assert_eq!(r2["seq"], 2);
        drop(slot);

        assert_eq!(server.join().unwrap(), 2);
    }
}
