use crate::types::ChecksumStatus;
use anyhow::{Context, Result};
use md5::Md5;
use sha2::{Digest, Sha256};
use std::io::Read;
use std::path::Path;

const HASH_BUF_BYTES: usize = 1024 * 1024; // 1 MiB sequential read buffer

pub async fn compute_hashes(path: &Path) -> Result<(String, String)> {
    let path_owned = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let mut file = std::fs::File::open(&path_owned)
            .with_context(|| format!("Failed to open {} for hashing", path_owned.display()))?;

        let mut md5_hasher = Md5::new();
        let mut sha256_hasher = Sha256::new();
        let mut buf = vec![0u8; HASH_BUF_BYTES];

        loop {
            let n = file.read(&mut buf)?;
            if n == 0 {
                break;
            }
            md5_hasher.update(&buf[..n]);
            sha256_hasher.update(&buf[..n]);
        }

        let md5_hex = hex::encode(md5_hasher.finalize());
        let sha256_hex = hex::encode(sha256_hasher.finalize());
        Ok((md5_hex, sha256_hex))
    })
    .await
    .context("Checksum worker task panicked")?
}

async fn compute_single_hash(path: &Path, is_md5: bool) -> Result<String> {
    let path_owned = path.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let mut file = std::fs::File::open(&path_owned)
            .with_context(|| format!("Failed to open {} for hashing", path_owned.display()))?;
        let mut buf = vec![0u8; HASH_BUF_BYTES];

        if is_md5 {
            let mut hasher = Md5::new();
            loop {
                let n = file.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
            }
            Ok(hex::encode(hasher.finalize()))
        } else {
            let mut hasher = Sha256::new();
            loop {
                let n = file.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
            }
            Ok(hex::encode(hasher.finalize()))
        }
    })
    .await
    .context("Checksum worker task panicked")?
}

pub async fn verify_checksum(path: &Path, expected_raw: &str) -> ChecksumStatus {
    let cleaned = expected_raw
        .trim()
        .trim_start_matches("sha256:")
        .trim_start_matches("SHA256:")
        .trim_start_matches("md5:")
        .trim_start_matches("MD5:")
        .trim()
        .to_ascii_lowercase();

    if cleaned.len() != 32 && cleaned.len() != 64 {
        return ChecksumStatus::Error(
            "Expected 32-char MD5 or 64-char SHA-256 hex digest".to_string(),
        );
    }

    let is_md5 = cleaned.len() == 32;
    let algorithm = if is_md5 { "MD5" } else { "SHA-256" };

    match compute_single_hash(path, is_md5).await {
        Ok(actual) => {
            if actual == cleaned {
                ChecksumStatus::Verified {
                    algorithm: algorithm.to_string(),
                    digest: actual,
                }
            } else {
                ChecksumStatus::Mismatch {
                    algorithm: algorithm.to_string(),
                    expected: cleaned,
                    actual,
                }
            }
        }
        Err(err) => ChecksumStatus::Error(err.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn verifies_md5_and_sha256() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("sample.bin");
        tokio::fs::write(&file, b"hello dart").await.unwrap();

        let (md5_hex, sha_hex) = compute_hashes(&file).await.unwrap();
        assert!(matches!(
            verify_checksum(&file, &sha_hex).await,
            ChecksumStatus::Verified { .. }
        ));
        assert!(matches!(
            verify_checksum(&file, &md5_hex).await,
            ChecksumStatus::Verified { .. }
        ));
        assert!(matches!(
            verify_checksum(&file, &"0".repeat(64)).await,
            ChecksumStatus::Mismatch { .. }
        ));
    }
}
