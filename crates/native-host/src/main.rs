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

fn try_connect_ipc() -> Option<(TcpStream, IpcInfo)> {
    let path = ipc_info_path();
    let raw = std::fs::read(&path).ok()?;
    let info: IpcInfo = serde_json::from_slice(&raw).ok()?;
    let stream = TcpStream::connect(("127.0.0.1", info.port)).ok()?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    Some((stream, info))
}

fn launch_dart_app() -> Result<()> {
    let self_exe = std::env::current_exe()?;
    let dir = self_exe.parent().context("No executable parent directory")?;
    let app_exe = dir.join(if cfg!(windows) { "dart.exe" } else { "dart" });
    if !app_exe.exists() {
        bail!("Could not find {} next to native host", app_exe.display());
    }

    let mut cmd = std::process::Command::new(app_exe);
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

fn forward_to_app(payload: &Value) -> Result<Value> {
    let (mut stream, info) = match try_connect_ipc() {
        Some(pair) => pair,
        None => {
            launch_dart_app()?;
            let deadline = Instant::now() + Duration::from_secs(6);
            loop {
                if let Some(pair) = try_connect_ipc() {
                    break pair;
                }
                if Instant::now() >= deadline {
                    bail!("Timed out waiting for Dart IPC server");
                }
                std::thread::sleep(Duration::from_millis(150));
            }
        }
    };

    let env = IpcEnvelope {
        token: &info.token,
        payload,
    };
    let mut line = serde_json::to_vec(&env)?;
    line.push(b'\n');
    stream.write_all(&line)?;
    stream.flush()?;

    let mut resp_line = String::new();
    let mut reader = std::io::BufReader::new(stream);
    use std::io::BufRead;
    reader.read_line(&mut resp_line)?;
    let resp: Value = serde_json::from_str(resp_line.trim())?;
    Ok(resp)
}

fn main() {
    let stdin = std::io::stdin();
    let stdout = std::io::stdout();
    let mut in_lock = stdin.lock();
    let mut out_lock = stdout.lock();

    while let Ok(Some(msg)) = read_native_message(&mut in_lock) {
        let reply = match forward_to_app(&msg) {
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
    use std::io::Cursor;

    #[test]
    fn roundtrip_native_message_framing() {
        let input_json = serde_json::json!({ "type": "ping", "url": "https://example.com" });
        let mut wire = Vec::new();
        write_native_message(&mut wire, &input_json).unwrap();

        let mut cursor = Cursor::new(wire);
        let decoded = read_native_message(&mut cursor).unwrap().unwrap();
        assert_eq!(decoded, input_json);
    }
}
