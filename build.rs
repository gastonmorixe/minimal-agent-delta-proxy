//! Build info for `delta-proxy --version`.
//!
//! Sets these compile-time env vars (read with `env!` in `src/version.rs`):
//! `DP_GIT_SHA`, `DP_BUILD_DATE`, `DP_TARGET`, `DP_CHANNEL`, `DP_VERSION_LABEL`.

#[path = "src/target_word.rs"]
mod target_word;

use std::process::Command;
use std::time::{SystemTime, UNIX_EPOCH};

fn main() {
    for var in ["DP_CHANNEL", "DP_VERSION_LABEL", "SOURCE_DATE_EPOCH"] {
        println!("cargo:rerun-if-env-changed={var}");
    }
    println!("cargo:rerun-if-changed=build.rs");
    // The reflog changes on each commit and checkout, `.git/HEAD` does not. Git
    // gives the path, because `.git` is a file in a worktree or a submodule.
    for name in ["HEAD", "logs/HEAD"] {
        if let Some(path) = git(&["rev-parse", "--git-path", name]) {
            if std::path::Path::new(&path).exists() {
                println!("cargo:rerun-if-changed={path}");
            }
        }
    }
    // An edit of any tracked file can change the dirty mark.
    for file in git(&["ls-files"]).unwrap_or_default().lines() {
        println!("cargo:rerun-if-changed={file}");
    }

    let sha = git_sha().unwrap_or_else(|| "unknown".to_string());
    let date = rfc3339(build_epoch());
    let triple = std::env::var("TARGET").unwrap_or_default();
    let target = target_word::target_word(&triple);
    let channel = non_empty_env("DP_CHANNEL").unwrap_or_else(|| "dev".to_string());
    let label = non_empty_env("DP_VERSION_LABEL")
        .unwrap_or_else(|| std::env::var("CARGO_PKG_VERSION").unwrap_or_default());

    println!("cargo:rustc-env=DP_GIT_SHA={sha}");
    println!("cargo:rustc-env=DP_BUILD_DATE={date}");
    println!("cargo:rustc-env=DP_TARGET={target}");
    println!("cargo:rustc-env=DP_CHANNEL={channel}");
    println!("cargo:rustc-env=DP_VERSION_LABEL={label}");
}

fn non_empty_env(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.trim().is_empty())
}

fn git(args: &[&str]) -> Option<String> {
    let out = Command::new("git").args(args).output().ok()?;
    let text = String::from_utf8(out.stdout).ok()?;
    out.status.success().then(|| text.trim().to_string())
}

/// The commit, with `-dirty` after it if a tracked file has a change.
fn git_sha() -> Option<String> {
    let sha = git(&["rev-parse", "HEAD"]).filter(|s| !s.is_empty())?;
    let status = ["--no-optional-locks", "status", "--porcelain", "-uno"];
    let clean = git(&status).is_some_and(|s| s.is_empty());
    Some(if clean { sha } else { format!("{sha}-dirty") })
}

/// `SOURCE_DATE_EPOCH` when set, else now.
fn build_epoch() -> u64 {
    if let Some(epoch) = non_empty_env("SOURCE_DATE_EPOCH").and_then(|v| v.parse().ok()) {
        return epoch;
    }
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Unix seconds to `YYYY-MM-DDTHH:MM:SSZ` (UTC).
fn rfc3339(epoch: u64) -> String {
    let days = (epoch / 86_400) as i64;
    let secs = epoch % 86_400;
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}Z",
        secs / 3_600,
        (secs % 3_600) / 60,
        secs % 60
    )
}
