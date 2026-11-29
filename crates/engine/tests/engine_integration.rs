use aes::cipher::{BlockEncryptMut, KeyIvInit, block_padding::Pkcs7};
use dart_engine::{
    ChecksumStatus, DownloadKind, DownloadManager, DownloadRequest, DownloadStatus,
};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

type Aes128CbcEnc = cbc::Encryptor<aes::Aes128>;

fn deterministic_bytes(len: usize) -> Vec<u8> {
    let mut out = vec![0u8; len];
    let mut state: u64 = 0x1234_5678_9ABC_DEF0;
    for chunk in out.chunks_mut(8) {
        state = state
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        let b = state.to_le_bytes();
        chunk.copy_from_slice(&b[..chunk.len()]);
    }
    out
}

async fn read_http_request(stream: &mut TcpStream) -> Option<String> {
    let mut buf = vec![0u8; 8192];
    let mut filled = 0usize;
    loop {
        let n = stream.read(&mut buf[filled..]).await.ok()?;
        if n == 0 {
            return None;
        }
        filled += n;
        if buf[..filled].windows(4).any(|w| w == b"\r\n\r\n") || filled == buf.len() {
            break;
        }
    }
    Some(String::from_utf8_lossy(&buf[..filled]).to_string())
}

fn parse_range_header(req: &str, total: usize) -> Option<(usize, usize)> {
    for line in req.lines() {
        if let Some(v) = line.strip_prefix("Range:").or_else(|| line.strip_prefix("range:")) {
            if let Some(spec) = v.trim().strip_prefix("bytes=") {
                if let Some((s, e)) = spec.split_once('-') {
                    let start = s.trim().parse::<usize>().ok()?;
                    let end = if e.trim().is_empty() {
                        total - 1
                    } else {
                        e.trim().parse::<usize>().ok()?
                    };
                    return Some((start, end.min(total - 1)));
                }
            }
        }
    }
    None
}

async fn wait_for_status(
    mgr: &Arc<DownloadManager>,
    id: uuid::Uuid,
    timeout: Duration,
    pred: impl Fn(&DownloadStatus) -> bool,
) -> dart_engine::DownloadSnapshot {
    let deadline = tokio::time::Instant::now() + timeout;
    loop {
        if let Some(snap) = mgr.get_snapshot(id) {
            if pred(&snap.status) {
                return snap;
            }
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "Timed out waiting for download state"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test]
async fn work_stealing_overcomes_slow_first_connection_and_leaves_no_temp_files() {
    let total = 8 * 1024 * 1024;
    let data = Arc::new(deterministic_bytes(total));
    let expected_sha = hex::encode(Sha256::digest(&*data));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let req_counter = Arc::new(AtomicUsize::new(0));

    let data_srv = Arc::clone(&data);
    let cnt_srv = Arc::clone(&req_counter);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let d = Arc::clone(&data_srv);
            let cnt = Arc::clone(&cnt_srv);
            tokio::spawn(async move {
                while let Some(req) = read_http_request(&mut stream).await {
                    let req_no = cnt.fetch_add(1, Ordering::Relaxed);
                    if let Some((s, e)) = parse_range_header(&req, d.len()) {
                        let body_len = e - s + 1;
                        let hdr = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Length: {body_len}\r\nContent-Range: bytes {s}-{e}/{}\r\nAccept-Ranges: bytes\r\nContent-Disposition: attachment; filename=\"steal_test.bin\"\r\nETag: \"v1\"\r\nConnection: keep-alive\r\n\r\n",
                            d.len()
                        );
                        let _ = stream.write_all(hdr.as_bytes()).await;
                        // Make request #1 (the first real range worker after probe #0) super slow
                        let slow = req_no == 1;
                        for chunk in d[s..=e].chunks(32 * 1024) {
                            if stream.write_all(chunk).await.is_err() {
                                return;
                            }
                            if slow {
                                tokio::time::sleep(Duration::from_millis(25)).await;
                            }
                        }
                    } else {
                        let hdr = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nConnection: keep-alive\r\n\r\n",
                            d.len()
                        );
                        let _ = stream.write_all(hdr.as_bytes()).await;
                        let _ = stream.write_all(&d).await;
                    }
                }
            });
        }
    });

    let tmp = tempfile::tempdir().unwrap();
    let mgr = DownloadManager::new_with_data_dir(
        tokio::runtime::Handle::current(),
        tmp.path().join("state"),
    );

    let mut req = DownloadRequest::new(format!("http://{addr}/file"), tmp.path().to_path_buf());
    req.max_connections = 8;
    req.expected_checksum = Some(expected_sha.clone());

    let id = mgr.add_download(req);
    let snap = wait_for_status(&mgr, id, Duration::from_secs(15), |s| {
        matches!(s, DownloadStatus::Completed | DownloadStatus::Failed(_))
    })
    .await;

    assert_eq!(snap.status, DownloadStatus::Completed);
    assert_eq!(snap.filename, "steal_test.bin");
    // Wait for post-completion checksum verification
    let cs_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    let snap2 = loop {
        let s = mgr.get_snapshot(id).unwrap();
        if matches!(s.checksum_result, Some(ChecksumStatus::Verified { .. }) | Some(ChecksumStatus::Mismatch { .. }) | Some(ChecksumStatus::Error(_))) {
            break s;
        }
        assert!(tokio::time::Instant::now() < cs_deadline, "Timed out waiting for checksum: {:?}", s.checksum_result);
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert!(matches!(
        snap2.checksum_result,
        Some(ChecksumStatus::Verified { .. })
    ));

    let out_bytes = std::fs::read(&snap.save_path).unwrap();
    assert_eq!(out_bytes.len(), total);
    assert_eq!(hex::encode(Sha256::digest(&out_bytes)), expected_sha);
    assert!(!tmp.path().join("steal_test.bin.dart.part").exists());
    assert!(!tmp.path().join("steal_test.bin.dart.meta").exists());
}

#[tokio::test]
async fn pause_resume_and_expired_link_refresh_preserves_bytes() {
    let total = 4 * 1024 * 1024;
    let data = Arc::new(deterministic_bytes(total));
    let expected_sha = hex::encode(Sha256::digest(&*data));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let data_srv = Arc::clone(&data);

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let d = Arc::clone(&data_srv);
            tokio::spawn(async move {
                while let Some(req) = read_http_request(&mut stream).await {
                    let is_v1 = req.contains("GET /v1 ");
                    let is_v2 = req.contains("GET /v2 ");
                    if !is_v1 && !is_v2 {
                        let _ = stream
                            .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\n\r\n")
                            .await;
                        continue;
                    }
                    if let Some((s, e)) = parse_range_header(&req, d.len()) {
                        let body_len = e - s + 1;
                        let hdr = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Length: {body_len}\r\nContent-Range: bytes {s}-{e}/{}\r\nAccept-Ranges: bytes\r\nETag: \"same-etag\"\r\nConnection: keep-alive\r\n\r\n",
                            d.len()
                        );
                        let _ = stream.write_all(hdr.as_bytes()).await;
                        for chunk in d[s..=e].chunks(16 * 1024) {
                            if stream.write_all(chunk).await.is_err() {
                                return;
                            }
                            tokio::time::sleep(Duration::from_millis(8)).await;
                        }
                    }
                }
            });
        }
    });

    let tmp = tempfile::tempdir().unwrap();
    let mgr = DownloadManager::new_with_data_dir(
        tokio::runtime::Handle::current(),
        tmp.path().join("state"),
    );

    let mut req = DownloadRequest::new(format!("http://{addr}/v1"), tmp.path().to_path_buf());
    req.max_connections = 4;
    req.filename = Some("resumable.bin".to_string());

    let id = mgr.add_download(req);

    // Wait until some bytes are downloaded, then pause
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let s = mgr.get_snapshot(id).unwrap();
        if s.downloaded_bytes >= 128 * 1024 {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    mgr.pause(id);
    let paused = wait_for_status(&mgr, id, Duration::from_secs(5), |s| {
        matches!(s, DownloadStatus::Paused)
    })
    .await;
    assert!(paused.downloaded_bytes > 0);
    assert!(tmp.path().join("resumable.bin.dart.meta").exists());

    // Refresh to new URL (/v2) & auto-resume
    mgr.refresh_url(id, format!("http://{addr}/v2"), None, true)
        .unwrap();

    let done = wait_for_status(&mgr, id, Duration::from_secs(15), |s| {
        matches!(s, DownloadStatus::Completed | DownloadStatus::Failed(_))
    })
    .await;
    assert_eq!(done.status, DownloadStatus::Completed);
    let actual = std::fs::read(&done.save_path).unwrap();
    assert_eq!(hex::encode(Sha256::digest(&actual)), expected_sha);
}

#[tokio::test]
async fn non_range_fallback_and_429_backoff() {
    let payload = Arc::new(deterministic_bytes(512 * 1024));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let data_srv = Arc::clone(&payload);

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let d = Arc::clone(&data_srv);
            tokio::spawn(async move {
                while let Some(_req) = read_http_request(&mut stream).await {
                    // Always return 200 OK without Accept-Ranges
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        d.len()
                    );
                    let _ = stream.write_all(hdr.as_bytes()).await;
                    let _ = stream.write_all(&d).await;
                    break;
                }
            });
        }
    });

    let tmp = tempfile::tempdir().unwrap();
    let mgr = DownloadManager::new_with_data_dir(
        tokio::runtime::Handle::current(),
        tmp.path().join("state"),
    );

    let mut req = DownloadRequest::new(format!("http://{addr}/noranges.bin"), tmp.path().to_path_buf());
    req.max_connections = 8;
    let id = mgr.add_download(req);

    let done = wait_for_status(&mgr, id, Duration::from_secs(10), |s| {
        matches!(s, DownloadStatus::Completed | DownloadStatus::Failed(_))
    })
    .await;
    assert_eq!(done.status, DownloadStatus::Completed);
    assert_eq!(std::fs::read(&done.save_path).unwrap(), *payload);
}

#[tokio::test]
async fn aimd_backs_off_on_429_and_completes() {
    let total = 2 * 1024 * 1024;
    let data = Arc::new(deterministic_bytes(total));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let data_srv = Arc::clone(&data);
    let hits = Arc::new(AtomicUsize::new(0));

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let d = Arc::clone(&data_srv);
            let h = Arc::clone(&hits);
            tokio::spawn(async move {
                while let Some(req) = read_http_request(&mut stream).await {
                    let n = h.fetch_add(1, Ordering::Relaxed);
                    // Return 429 on requests #2 and #3 after probe
                    if n == 2 || n == 3 {
                        let _ = stream
                            .write_all(b"HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\nConnection: keep-alive\r\n\r\n")
                            .await;
                        continue;
                    }
                    if let Some((s, e)) = parse_range_header(&req, d.len()) {
                        let body_len = e - s + 1;
                        let hdr = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Length: {body_len}\r\nContent-Range: bytes {s}-{e}/{}\r\nAccept-Ranges: bytes\r\nConnection: keep-alive\r\n\r\n",
                            d.len()
                        );
                        let _ = stream.write_all(hdr.as_bytes()).await;
                        let _ = stream.write_all(&d[s..=e]).await;
                    }
                }
            });
        }
    });

    let tmp = tempfile::tempdir().unwrap();
    let mgr = DownloadManager::new_with_data_dir(
        tokio::runtime::Handle::current(),
        tmp.path().join("state"),
    );

    let mut req = DownloadRequest::new(format!("http://{addr}/throttled.bin"), tmp.path().to_path_buf());
    req.max_connections = 8;
    let id = mgr.add_download(req);

    let done = wait_for_status(&mgr, id, Duration::from_secs(15), |s| {
        matches!(s, DownloadStatus::Completed | DownloadStatus::Failed(_))
    })
    .await;
    assert_eq!(done.status, DownloadStatus::Completed);
    assert_eq!(std::fs::read(&done.save_path).unwrap(), *data);
}

#[tokio::test]
async fn hls_aes128_stream_downloads_and_decrypts() {
    let key = [0x11u8; 16];
    let iv = [0x22u8; 16];
    let plain_seg0 = b"SEG0_PLAIN_DATA_".repeat(64);
    let plain_seg1 = b"SEG1_PLAIN_DATA_".repeat(64);

    let mut enc0 = vec![0u8; plain_seg0.len() + 16];
    enc0[..plain_seg0.len()].copy_from_slice(&plain_seg0);
    let enc0 = Aes128CbcEnc::new(&key.into(), &iv.into())
        .encrypt_padded_mut::<Pkcs7>(&mut enc0, plain_seg0.len())
        .unwrap()
        .to_vec();

    let mut enc1 = vec![0u8; plain_seg1.len() + 16];
    enc1[..plain_seg1.len()].copy_from_slice(&plain_seg1);
    let enc1 = Aes128CbcEnc::new(&key.into(), &iv.into())
        .encrypt_padded_mut::<Pkcs7>(&mut enc1, plain_seg1.len())
        .unwrap()
        .to_vec();

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let playlist = format!(
        "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-MEDIA-SEQUENCE:0\n#EXT-X-KEY:METHOD=AES-128,URI=\"http://{addr}/key.bin\",IV=0x{}\n#EXTINF:2.0,\nseg0.ts\n#EXTINF:2.0,\nseg1.ts\n#EXT-X-ENDLIST\n",
        hex::encode(iv)
    );

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let pl = playlist.clone();
            let e0 = enc0.clone();
            let e1 = enc1.clone();
            tokio::spawn(async move {
                if let Some(req) = read_http_request(&mut stream).await {
                    let path = req
                        .lines()
                        .next()
                        .and_then(|l| l.split_whitespace().nth(1))
                        .unwrap_or("/");
                    let body: Vec<u8> = match path {
                        "/stream.m3u8" => pl.into_bytes(),
                        "/key.bin" => key.to_vec(),
                        "/seg0.ts" => e0,
                        "/seg1.ts" => e1,
                        _ => Vec::new(),
                    };
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(hdr.as_bytes()).await;
                    let _ = stream.write_all(&body).await;
                }
            });
        }
    });

    let tmp = tempfile::tempdir().unwrap();
    let mgr = DownloadManager::new_with_data_dir(
        tokio::runtime::Handle::current(),
        tmp.path().join("state"),
    );

    let mut req = DownloadRequest::new(format!("http://{addr}/stream.m3u8"), tmp.path().to_path_buf());
    req.kind = Some(DownloadKind::Hls);
    req.filename = Some("clip.ts".to_string());
    req.headers = HashMap::new();

    let id = mgr.add_download(req);
    let done = wait_for_status(&mgr, id, Duration::from_secs(10), |s| {
        matches!(s, DownloadStatus::Completed | DownloadStatus::Failed(_))
    })
    .await;

    assert_eq!(done.status, DownloadStatus::Completed);
    // Note: if ffmpeg is installed and input isn't valid MPEG-TS packets, ffmpeg concat fails and falls back to .ts concatenation!
    let mut expected = Vec::new();
    expected.extend_from_slice(&plain_seg0);
    expected.extend_from_slice(&plain_seg1);
    assert_eq!(std::fs::read(&done.save_path).unwrap(), expected);
}

#[tokio::test]
async fn probe_and_download_capture_server_rtt_and_cdn_pop() {
    let data = Arc::new(deterministic_bytes(256 * 1024));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let data_srv = Arc::clone(&data);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let d = Arc::clone(&data_srv);
            tokio::spawn(async move {
                while let Some(req) = read_http_request(&mut stream).await {
                    if let Some((s, e)) = parse_range_header(&req, d.len()) {
                        let body_len = e - s + 1;
                        let hdr = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Length: {body_len}\r\nContent-Range: bytes {s}-{e}/{}\r\nAccept-Ranges: bytes\r\nCF-RAY: 8f1a2b3c4d5e6f70-SIN\r\nConnection: keep-alive\r\n\r\n",
                            d.len()
                        );
                        if stream.write_all(hdr.as_bytes()).await.is_err() {
                            return;
                        }
                        if stream.write_all(&d[s..=e]).await.is_err() {
                            return;
                        }
                    } else {
                        let hdr = format!(
                            "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nAccept-Ranges: bytes\r\nCF-RAY: 8f1a2b3c4d5e6f70-SIN\r\nConnection: keep-alive\r\n\r\n",
                            d.len()
                        );
                        let _ = stream.write_all(hdr.as_bytes()).await;
                        let _ = stream.write_all(&d).await;
                    }
                }
            });
        }
    });

    let url = format!("http://{addr}/edge_file.bin");
    let probe = DownloadManager::probe_url(&url, &HashMap::new())
        .await
        .unwrap();
    let probe_info = probe.server_info.expect("probe should include server_info");
    assert_eq!(probe_info.ip.as_deref(), Some("127.0.0.1"));
    assert_eq!(probe_info.is_ipv6, Some(false));
    assert!(probe_info.rtt_ms.is_some());
    assert!(probe_info.http_ttfb_ms.is_some());
    assert_eq!(probe_info.cdn.as_deref(), Some("Cloudflare"));
    assert_eq!(probe_info.pop_code.as_deref(), Some("SIN"));
    assert_eq!(probe_info.location.as_deref(), Some("Singapore"));

    let tmp = tempfile::tempdir().unwrap();
    let mgr = DownloadManager::new_with_data_dir(
        tokio::runtime::Handle::current(),
        tmp.path().join("state"),
    );
    let mut req = DownloadRequest::new(url, tmp.path().to_path_buf());
    req.max_connections = 4;
    let id = mgr.add_download(req);

    let done = wait_for_status(&mgr, id, Duration::from_secs(10), |s| {
        matches!(s, DownloadStatus::Completed | DownloadStatus::Failed(_))
    })
    .await;
    assert_eq!(done.status, DownloadStatus::Completed);
    let snap_info = done
        .server_info
        .expect("completed snapshot should include server_info");
    assert_eq!(snap_info.ip.as_deref(), Some("127.0.0.1"));
    assert_eq!(snap_info.is_ipv6, Some(false));
    assert!(snap_info.rtt_ms.is_some());
    assert!(snap_info.http_ttfb_ms.is_some());
    assert_eq!(snap_info.cdn.as_deref(), Some("Cloudflare"));
    assert_eq!(snap_info.pop_code.as_deref(), Some("SIN"));
    assert_eq!(snap_info.location.as_deref(), Some("Singapore"));
    assert_eq!(std::fs::read(&done.save_path).unwrap(), *data);
}
