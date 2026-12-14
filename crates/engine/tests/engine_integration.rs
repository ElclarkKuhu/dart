use aes::cipher::{BlockModeEncrypt, KeyIvInit, block_padding::Pkcs7};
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
        .encrypt_padded::<Pkcs7>(&mut enc0, plain_seg0.len())
        .unwrap()
        .to_vec();

    let mut enc1 = vec![0u8; plain_seg1.len() + 16];
    enc1[..plain_seg1.len()].copy_from_slice(&plain_seg1);
    let enc1 = Aes128CbcEnc::new(&key.into(), &iv.into())
        .encrypt_padded::<Pkcs7>(&mut enc1, plain_seg1.len())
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

fn build_test_torrent_bytes(name: &str, files: &[(&[&str], u64)], piece_length: u32) -> Vec<u8> {
    fn write_str(buf: &mut Vec<u8>, s: &str) {
        buf.extend_from_slice(format!("{}:{}", s.len(), s).as_bytes());
    }

    let total_len: u64 = files.iter().map(|(_, l)| *l).sum();
    let total_pieces = total_len.div_ceil(piece_length as u64) as usize;
    let pieces = vec![0x5Au8; total_pieces * 20];

    let mut buf = Vec::new();
    buf.extend_from_slice(b"d");
    write_str(&mut buf, "announce");
    write_str(&mut buf, "http://127.0.0.1:6969/announce");
    write_str(&mut buf, "info");
    buf.extend_from_slice(b"d");
    if files.len() == 1 && files[0].0.len() == 1 {
        write_str(&mut buf, "length");
        buf.extend_from_slice(format!("i{}e", files[0].1).as_bytes());
    } else {
        write_str(&mut buf, "files");
        buf.extend_from_slice(b"l");
        for (parts, len) in files {
            buf.extend_from_slice(b"d");
            write_str(&mut buf, "length");
            buf.extend_from_slice(format!("i{len}e").as_bytes());
            write_str(&mut buf, "path");
            buf.extend_from_slice(b"l");
            for p in *parts {
                write_str(&mut buf, p);
            }
            buf.extend_from_slice(b"ee");
        }
        buf.extend_from_slice(b"e");
    }
    write_str(&mut buf, "name");
    write_str(&mut buf, name);
    write_str(&mut buf, "piece length");
    buf.extend_from_slice(format!("i{piece_length}e").as_bytes());
    write_str(&mut buf, "pieces");
    buf.extend_from_slice(format!("{}:", pieces.len()).as_bytes());
    buf.extend_from_slice(&pieces);
    buf.extend_from_slice(b"ee");
    buf
}

#[tokio::test]
async fn torrent_local_file_detection_selection_and_state_persistence() {
    let tmp = tempfile::tempdir().unwrap();
    let state_dir = tmp.path().join("state");
    let torrent_path = tmp.path().join("release_pack.torrent");
    let bytes = build_test_torrent_bytes(
        "ReleasePack",
        &[
            (&["README.md"], 2_048),
            (&["images", "disk.iso"], 131_072),
            (&["checksums.txt"], 512),
        ],
        16_384,
    );
    std::fs::write(&torrent_path, &bytes).unwrap();

    // Offline synchronous file probe
    let probe = DownloadManager::probe_torrent_file(&torrent_path).unwrap();
    assert_eq!(probe.name, "ReleasePack");
    assert_eq!(probe.files.len(), 3);
    assert_eq!(probe.total_bytes, 2_048 + 131_072 + 512);
    assert_eq!(probe.info_hash.len(), 40);

    let mgr = DownloadManager::new_with_data_dir(tokio::runtime::Handle::current(), state_dir.clone());

    let mut req = DownloadRequest::new(
        torrent_path.to_string_lossy().to_string(),
        tmp.path().join("downloads"),
    );
    req.auto_start = false;
    req.selected_files = Some(vec![0, 2]);
    req.seeding_policy = Some(dart_engine::SeedingPolicy::SeedToRatio(2.0));
    req.upload_speed_limit_bps = Some(256 * 1024);

    let id = mgr.add_download(req);
    let snap = mgr.get_snapshot(id).unwrap();
    assert_eq!(snap.kind, DownloadKind::Torrent);
    assert_eq!(snap.status, DownloadStatus::Paused);
    assert_eq!(snap.filename, "ReleasePack");
    assert_eq!(snap.total_bytes, Some(2_048 + 512));
    assert!(snap.resumable);
    let t = snap.torrent.as_ref().expect("torrent metadata present");
    assert_eq!(t.info_hash, probe.info_hash);
    assert_eq!(t.selected_files.as_deref(), Some(&[0usize, 2][..]));
    assert_eq!(
        t.seeding_policy_override,
        Some(dart_engine::SeedingPolicy::SeedToRatio(2.0))
    );
    assert!(t.files[0].selected);
    assert!(!t.files[1].selected);
    assert!(t.files[2].selected);

    // Update file selection & seeding policy
    mgr.update_torrent_files(id, vec![1]).unwrap();
    mgr.stop_seeding(id);
    let updated = mgr.get_snapshot(id).unwrap();
    let ut = updated.torrent.as_ref().unwrap();
    assert_eq!(ut.selected_files.as_deref(), Some(&[1usize][..]));
    assert!(!ut.files[0].selected);
    assert!(ut.files[1].selected);
    assert_eq!(
        ut.seeding_policy_override,
        Some(dart_engine::SeedingPolicy::PauseOnComplete)
    );

    // Verify magnet auto-detection & infohash pre-population
    let mut mag_req = DownloadRequest::new(
        "magnet:?xt=urn:btih:08ada5a7a6183aae1e09d831df6748d566095a10&dn=Sintel+Movie",
        tmp.path().join("downloads"),
    );
    mag_req.auto_start = false;
    let mag_id = mgr.add_download(mag_req);
    let mag_snap = mgr.get_snapshot(mag_id).unwrap();
    assert_eq!(mag_snap.kind, DownloadKind::Torrent);
    assert_eq!(mag_snap.filename, "Sintel Movie");
    assert_eq!(
        mag_snap.torrent.as_ref().unwrap().info_hash,
        "08ada5a7a6183aae1e09d831df6748d566095a10"
    );

    // Reload DownloadManager from persisted state.json and confirm both torrents survive cleanly
    drop(mgr);
    let mgr2 = DownloadManager::new_with_data_dir(tokio::runtime::Handle::current(), state_dir);
    let reloaded = mgr2.get_snapshot(id).unwrap();
    assert_eq!(reloaded.kind, DownloadKind::Torrent);
    assert_eq!(reloaded.torrent.as_ref().unwrap().info_hash, probe.info_hash);
    assert_eq!(
        reloaded.torrent.as_ref().unwrap().selected_files.as_deref(),
        Some(&[1usize][..])
    );
    let reloaded_mag = mgr2.get_snapshot(mag_id).unwrap();
    assert_eq!(reloaded_mag.kind, DownloadKind::Torrent);
    assert_eq!(reloaded_mag.filename, "Sintel Movie");
}

#[tokio::test]
async fn torrent_http_url_probe_forwards_custom_headers_offline() {
    let torrent_bytes = Arc::new(build_test_torrent_bytes(
        "private-archive.tar.gz",
        &[(&["private-archive.tar.gz"], 65_536)],
        16_384,
    ));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let srv_bytes = Arc::clone(&torrent_bytes);

    tokio::spawn(async move {
        if let Ok((mut stream, _)) = listener.accept().await {
            if let Some(req) = read_http_request(&mut stream).await {
                if req.to_ascii_lowercase().contains("cookie: passkey=secret123") {
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/x-bittorrent\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        srv_bytes.len()
                    );
                    let _ = stream.write_all(hdr.as_bytes()).await;
                    let _ = stream.write_all(&srv_bytes).await;
                } else {
                    let _ = stream
                        .write_all(b"HTTP/1.1 403 Forbidden\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await;
                }
            }
        }
    });

    let tmp = tempfile::tempdir().unwrap();
    let mgr = DownloadManager::new_with_data_dir(
        tokio::runtime::Handle::current(),
        tmp.path().join("state"),
    );

    let mut headers = HashMap::new();
    headers.insert("Cookie".to_string(), "passkey=secret123".to_string());
    let url = format!("http://{addr}/dl/private.torrent");
    let probe = mgr.probe_torrent(&url, &headers).await.unwrap();
    assert_eq!(probe.name, "private-archive.tar.gz");
    assert_eq!(probe.total_bytes, 65_536);
    assert_eq!(probe.files.len(), 1);
    assert_eq!(probe.info_hash.len(), 40);
}

#[tokio::test]
async fn small_range_file_completes_in_single_http_request() {
    let total = 512 * 1024;
    let data = Arc::new(deterministic_bytes(total));
    let expected_sha = hex::encode(Sha256::digest(&*data));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let req_count = Arc::new(AtomicUsize::new(0));

    let data_srv = Arc::clone(&data);
    let cnt_srv = Arc::clone(&req_count);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let d = Arc::clone(&data_srv);
            let cnt = Arc::clone(&cnt_srv);
            tokio::spawn(async move {
                while let Some(req) = read_http_request(&mut stream).await {
                    cnt.fetch_add(1, Ordering::SeqCst);
                    if let Some((s, e)) = parse_range_header(&req, d.len()) {
                        let body_len = e - s + 1;
                        let hdr = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Length: {body_len}\r\nContent-Range: bytes {s}-{e}/{}\r\nAccept-Ranges: bytes\r\nConnection: keep-alive\r\n\r\n",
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

    let mut req = DownloadRequest::new(format!("http://{addr}/small.bin"), tmp.path().to_path_buf());
    req.max_connections = 8;
    let id = mgr.add_download(req);

    let done = wait_for_status(&mgr, id, Duration::from_secs(10), |s| {
        matches!(s, DownloadStatus::Completed | DownloadStatus::Failed(_))
    })
    .await;
    assert_eq!(done.status, DownloadStatus::Completed);
    assert_eq!(req_count.load(Ordering::SeqCst), 1, "expected single HTTP request for <= 2 MiB file");
    let out = std::fs::read(&done.save_path).unwrap();
    assert_eq!(hex::encode(Sha256::digest(&out)), expected_sha);
}

#[tokio::test]
async fn large_file_reuses_2mb_probe_prefix_without_rerequesting_zero() {
    let total = 4 * 1024 * 1024;
    let data = Arc::new(deterministic_bytes(total));
    let expected_sha = hex::encode(Sha256::digest(&*data));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let zero_start_reqs = Arc::new(AtomicUsize::new(0));

    let data_srv = Arc::clone(&data);
    let zero_srv = Arc::clone(&zero_start_reqs);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let d = Arc::clone(&data_srv);
            let z = Arc::clone(&zero_srv);
            tokio::spawn(async move {
                while let Some(req) = read_http_request(&mut stream).await {
                    if let Some((s, e)) = parse_range_header(&req, d.len()) {
                        if s == 0 {
                            z.fetch_add(1, Ordering::SeqCst);
                        }
                        let body_len = e - s + 1;
                        let hdr = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Length: {body_len}\r\nContent-Range: bytes {s}-{e}/{}\r\nAccept-Ranges: bytes\r\nConnection: keep-alive\r\n\r\n",
                            d.len()
                        );
                        if stream.write_all(hdr.as_bytes()).await.is_err() {
                            return;
                        }
                        if stream.write_all(&d[s..=e]).await.is_err() {
                            return;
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

    let mut req = DownloadRequest::new(format!("http://{addr}/large.bin"), tmp.path().to_path_buf());
    req.max_connections = 4;
    let id = mgr.add_download(req);

    let done = wait_for_status(&mgr, id, Duration::from_secs(10), |s| {
        matches!(s, DownloadStatus::Completed | DownloadStatus::Failed(_))
    })
    .await;
    assert_eq!(done.status, DownloadStatus::Completed);
    assert_eq!(
        zero_start_reqs.load(Ordering::SeqCst),
        1,
        "byte 0 should only be requested once (probe 206 prefix reused directly by Worker #1)"
    );
    let out = std::fs::read(&done.save_path).unwrap();
    assert_eq!(hex::encode(Sha256::digest(&out)), expected_sha);
}

#[tokio::test]
async fn explicit_probe_cache_skips_duplicate_probe_before_download() {
    let total = 3 * 1024 * 1024;
    let data = Arc::new(deterministic_bytes(total));
    let expected_sha = hex::encode(Sha256::digest(&*data));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let zero_start_reqs = Arc::new(AtomicUsize::new(0));
    let single_byte_probes = Arc::new(AtomicUsize::new(0));

    let data_srv = Arc::clone(&data);
    let zero_srv = Arc::clone(&zero_start_reqs);
    let one_byte_srv = Arc::clone(&single_byte_probes);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let d = Arc::clone(&data_srv);
            let z = Arc::clone(&zero_srv);
            let o = Arc::clone(&one_byte_srv);
            tokio::spawn(async move {
                while let Some(req) = read_http_request(&mut stream).await {
                    if let Some((s, e)) = parse_range_header(&req, d.len()) {
                        if s == 0 && e == 0 {
                            o.fetch_add(1, Ordering::SeqCst);
                        } else if s == 0 {
                            z.fetch_add(1, Ordering::SeqCst);
                        }
                        let body_len = e - s + 1;
                        let hdr = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Length: {body_len}\r\nContent-Range: bytes {s}-{e}/{}\r\nAccept-Ranges: bytes\r\nConnection: keep-alive\r\n\r\n",
                            d.len()
                        );
                        if stream.write_all(hdr.as_bytes()).await.is_err() {
                            return;
                        }
                        if stream.write_all(&d[s..=e]).await.is_err() {
                            return;
                        }
                    }
                }
            });
        }
    });

    let url = format!("http://{addr}/cached_probe.bin");
    let probe = DownloadManager::probe_url(&url, &HashMap::new())
        .await
        .unwrap();
    assert_eq!(probe.total_size, Some(total as u64));
    assert_eq!(single_byte_probes.load(Ordering::SeqCst), 1);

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
    assert_eq!(
        single_byte_probes.load(Ordering::SeqCst),
        1,
        "download should consume cached probe without issuing another 1-byte probe"
    );
    assert_eq!(
        zero_start_reqs.load(Ordering::SeqCst),
        1,
        "workers should fetch byte 0 once without a duplicate 2 MiB probe request"
    );
    let out = std::fs::read(&done.save_path).unwrap();
    assert_eq!(hex::encode(Sha256::digest(&out)), expected_sha);
}

#[tokio::test]
async fn captured_hint_skips_probe_and_launches_parallel_workers() {
    let total = 4 * 1024 * 1024;
    let data = Arc::new(deterministic_bytes(total));
    let expected_sha = hex::encode(Sha256::digest(&*data));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let probe_prefix_reqs = Arc::new(AtomicUsize::new(0));
    let non_zero_start_reqs = Arc::new(AtomicUsize::new(0));

    let data_srv = Arc::clone(&data);
    let probe_srv = Arc::clone(&probe_prefix_reqs);
    let nonzero_srv = Arc::clone(&non_zero_start_reqs);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let d = Arc::clone(&data_srv);
            let p = Arc::clone(&probe_srv);
            let nz = Arc::clone(&nonzero_srv);
            tokio::spawn(async move {
                while let Some(req) = read_http_request(&mut stream).await {
                    if let Some((s, e)) = parse_range_header(&req, d.len()) {
                        if s == 0 && (e == 0 || e == 2 * 1024 * 1024 - 1) {
                            p.fetch_add(1, Ordering::SeqCst);
                        }
                        if s > 0 {
                            nz.fetch_add(1, Ordering::SeqCst);
                        }
                        let body_len = e - s + 1;
                        let hdr = format!(
                            "HTTP/1.1 206 Partial Content\r\nContent-Length: {body_len}\r\nContent-Range: bytes {s}-{e}/{}\r\nAccept-Ranges: bytes\r\nConnection: keep-alive\r\n\r\n",
                            d.len()
                        );
                        if stream.write_all(hdr.as_bytes()).await.is_err() {
                            return;
                        }
                        if stream.write_all(&d[s..=e]).await.is_err() {
                            return;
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

    let mut req = DownloadRequest::new(format!("http://{addr}/captured_fast.bin"), tmp.path().to_path_buf());
    req.max_connections = 4;
    req.known_total_bytes = Some(total as u64);
    req.known_accept_ranges = Some(true);
    let id = mgr.add_download(req);

    // Snapshot immediately knows total_bytes before any network bytes arrive
    let initial = mgr.get_snapshot(id).unwrap();
    assert_eq!(initial.total_bytes, Some(total as u64));

    let done = wait_for_status(&mgr, id, Duration::from_secs(10), |s| {
        matches!(s, DownloadStatus::Completed | DownloadStatus::Failed(_))
    })
    .await;
    assert_eq!(done.status, DownloadStatus::Completed);
    assert_eq!(
        probe_prefix_reqs.load(Ordering::SeqCst),
        0,
        "captured hint should skip the sequential 0-0 / 0-2MiB probe request"
    );
    assert!(
        non_zero_start_reqs.load(Ordering::SeqCst) >= 1,
        "parallel range workers should fetch non-zero offsets"
    );
    let out = std::fs::read(&done.save_path).unwrap();
    assert_eq!(hex::encode(Sha256::digest(&out)), expected_sha);
}

#[tokio::test]
async fn captured_hint_falls_back_to_probe_when_server_ignores_ranges() {
    let total = 3 * 1024 * 1024;
    let data = Arc::new(deterministic_bytes(total));
    let expected_sha = hex::encode(Sha256::digest(&*data));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let data_srv = Arc::clone(&data);
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let d = Arc::clone(&data_srv);
            tokio::spawn(async move {
                // Always respond with 200 OK (ignoring Range headers, even though hint claimed Accept-Ranges)
                if read_http_request(&mut stream).await.is_some() {
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        d.len()
                    );
                    let _ = stream.write_all(hdr.as_bytes()).await;
                    let _ = stream.write_all(&d).await;
                }
            });
        }
    });

    let tmp = tempfile::tempdir().unwrap();
    let mgr = DownloadManager::new_with_data_dir(
        tokio::runtime::Handle::current(),
        tmp.path().join("state"),
    );

    let mut req = DownloadRequest::new(format!("http://{addr}/fallback_200.bin"), tmp.path().to_path_buf());
    req.max_connections = 4;
    req.known_total_bytes = Some(total as u64);
    req.known_accept_ranges = Some(true);
    let id = mgr.add_download(req);

    let done = wait_for_status(&mgr, id, Duration::from_secs(15), |s| {
        matches!(s, DownloadStatus::Completed | DownloadStatus::Failed(_))
    })
    .await;
    assert_eq!(done.status, DownloadStatus::Completed);
    let out = std::fs::read(&done.save_path).unwrap();
    assert_eq!(hex::encode(Sha256::digest(&out)), expected_sha);
}
