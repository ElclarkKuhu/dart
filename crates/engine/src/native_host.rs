use anyhow::bail;
use sha2::{Digest, Sha256};
use std::path::Path;

pub const NATIVE_HOST_NAME: &str = "com.dart.host";
pub const DEFAULT_EXTENSION_ID: &str = "iodflbeiedngeemcpjdehmfgnbhbjjoo";

pub fn default_extension_origin() -> String {
    format!("chrome-extension://{DEFAULT_EXTENSION_ID}/")
}

pub fn is_valid_extension_id(id: &str) -> bool {
    id.len() == 32 && id.bytes().all(|b| (b'a'..=b'p').contains(&b))
}

pub fn is_valid_extension_origin(origin: &str) -> bool {
    origin
        .strip_prefix("chrome-extension://")
        .and_then(|s| s.strip_suffix('/'))
        .is_some_and(is_valid_extension_id)
}

pub fn normalize_extension_id(raw: &str) -> anyhow::Result<Option<String>> {
    let trimmed = raw.trim();
    let stripped = trimmed
        .strip_prefix("chrome-extension://")
        .unwrap_or(trimmed)
        .trim_end_matches('/');

    if stripped.is_empty() || stripped == "*" {
        return Ok(None);
    }

    let lower = stripped.to_ascii_lowercase();
    if !is_valid_extension_id(&lower) {
        bail!(
            "Invalid Chromium Extension ID '{trimmed}'. Expected 32 letters (a-p), or leave blank for the default Dart extension."
        );
    }
    Ok(Some(lower))
}

pub fn build_allowed_origins(
    existing_origins: &[String],
    extra_extension_id: Option<&str>,
) -> anyhow::Result<Vec<String>> {
    let mut origins = vec![default_extension_origin()];

    for origin in existing_origins {
        if is_valid_extension_origin(origin) && !origins.contains(origin) {
            origins.push(origin.clone());
        }
    }

    if let Some(raw_id) = extra_extension_id
        && let Some(id) = normalize_extension_id(raw_id)?
    {
        let origin = format!("chrome-extension://{id}/");
        if !origins.contains(&origin) {
            origins.push(origin);
        }
    }

    Ok(origins)
}

pub fn read_existing_allowed_origins(manifest_path: &Path) -> Vec<String> {
    let Ok(bytes) = std::fs::read(manifest_path) else {
        return Vec::new();
    };
    let Ok(val) = serde_json::from_slice::<serde_json::Value>(&bytes) else {
        return Vec::new();
    };
    val.get("allowed_origins")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|item| item.as_str().map(str::to_string))
                .collect()
        })
        .unwrap_or_default()
}

pub fn derive_extension_id_from_spki_der(der: &[u8]) -> String {
    let digest = Sha256::digest(der);
    let mut out = String::with_capacity(32);
    for &byte in &digest[..16] {
        let hi = (byte >> 4) & 0x0f;
        let lo = byte & 0x0f;
        out.push((b'a' + hi) as char);
        out.push((b'a' + lo) as char);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn decode_base64(input: &str) -> Vec<u8> {
        let mut out = Vec::new();
        let mut buf = 0u32;
        let mut bits = 0u8;
        for b in input.bytes().filter(|b| !b.is_ascii_whitespace()) {
            if b == b'=' {
                break;
            }
            let val = match b {
                b'A'..=b'Z' => b - b'A',
                b'a'..=b'z' => b - b'a' + 26,
                b'0'..=b'9' => b - b'0' + 52,
                b'+' => 62,
                b'/' => 63,
                other => panic!("unexpected base64 byte: {other}"),
            };
            buf = (buf << 6) | u32::from(val);
            bits += 6;
            if bits >= 8 {
                bits -= 8;
                out.push(((buf >> bits) & 0xff) as u8);
            }
        }
        out
    }

    #[test]
    fn manifest_key_matches_default_extension_id() {
        let manifest_path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../extension/manifest.json");
        let raw = std::fs::read_to_string(&manifest_path).expect("read extension/manifest.json");
        let json: serde_json::Value = serde_json::from_str(&raw).expect("parse manifest.json");
        let key_b64 = json
            .get("key")
            .and_then(|v| v.as_str())
            .expect("manifest.json must contain string key");
        let spki_der = decode_base64(key_b64);
        assert_eq!(
            derive_extension_id_from_spki_der(&spki_der),
            DEFAULT_EXTENSION_ID
        );
    }

    #[test]
    fn build_allowed_origins_behavior() {
        let custom_id = "cddmenobpnmkgfkpfffceoahahbnomgm";
        let custom_origin = format!("chrome-extension://{custom_id}/");
        let existing = vec![
            "chrome-extension://*/".to_string(),
            custom_origin.clone(),
            "not-an-origin".to_string(),
            default_extension_origin(),
        ];

        let origins = build_allowed_origins(&existing, Some(&custom_origin)).unwrap();
        assert_eq!(origins, vec![default_extension_origin(), custom_origin]);

        let upper_id = "ABCDEFGHIJKLMNOPABCDEFGHIJKLMNOP";
        let origins_with_extra = build_allowed_origins(&[], Some(upper_id)).unwrap();
        assert_eq!(
            origins_with_extra,
            vec![
                default_extension_origin(),
                "chrome-extension://abcdefghijklmnopabcdefghijklmnop/".to_string()
            ]
        );

        assert!(build_allowed_origins(&[], Some("bad-id")).is_err());
    }
}
