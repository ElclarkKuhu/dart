use std::process::Command;

fn main() {
    println!("cargo:rerun-if-env-changed=DART_BUILD_COMMIT");
    println!("cargo:rerun-if-env-changed=DART_BUILD_CHANNEL");
    println!("cargo:rerun-if-env-changed=GITHUB_SHA");

    let commit = std::env::var("DART_BUILD_COMMIT")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            std::env::var("GITHUB_SHA")
                .ok()
                .filter(|s| !s.trim().is_empty())
        })
        .or_else(git_head_sha);

    if let Some(sha) = commit {
        println!("cargo:rustc-env=DART_BUILD_COMMIT={}", sha.trim());
    }

    let channel = std::env::var("DART_BUILD_CHANNEL")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| "stable".to_string());
    println!("cargo:rustc-env=DART_BUILD_CHANNEL={}", channel.trim());
}

fn git_head_sha() -> Option<String> {
    let output = Command::new("git")
        .args(["rev-parse", "HEAD"])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let sha = String::from_utf8(output.stdout).ok()?.trim().to_string();
    if sha.len() >= 7 { Some(sha) } else { None }
}
