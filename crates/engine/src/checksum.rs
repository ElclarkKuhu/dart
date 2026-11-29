use crate::types::ChecksumStatus;
use anyhow::{Context, Result};
use md5::Md5;
use sha2::{Digest, Sha256};
use std::path::Path;
use tokio::io::AsyncReadExt;

pub async fn compute_hashes(path: &Path) -> Result<(String, String)> {
    let mut file = tokio::fs::File::open(path)
        .await
        .with_context(|| format!("Failed to open {} for hashing", path.display()))?;

    let mut md5_hasher = Md5::new();
    let mut sha256_hasher = Sha256::new();
    let mut buf = vec![0u8; 256 * 1024];

    loop {
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        md5_hasher.update(&buf[..n]);
        sha256_hasher.update(&buf[..n]);
    }

    let md5_hex = hex::encode(md5_hasher.finalize());
    let sha256_hex = hex::encode(sha256_hasher.finalize());
    Ok((md5_hex, sha256_hex))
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

    match compute_hashes(path).await {
        Ok((md5_hex, sha256_hex)) => {
            if cleaned.len() == 32 {
                if md5_hex == cleaned {
                    ChecksumStatus::Verified {
                        algorithm: "MD5".to_string(),
                        digest: md5_hex,
                    }
                } else {
                    ChecksumStatus::Mismatch {
                        algorithm: "MD5".to_string(),
                        expected: cleaned,
                        actual: md5_hex,
                    }
                }
            } else if sha256_hex == cleaned {
                ChecksumStatus::Verified {
                    algorithm: "SHA-256".to_string(),
                    digest: sha256_hex,
                }
            } else {
                ChecksumStatus::Mismatch {
                    algorithm: "SHA-256".to_string(),
                    expected: cleaned,
                    actual: sha256_hex,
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
