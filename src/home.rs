//! The home dir: `DELTA_PROXY_HOME`, its layout, modes and templates.

use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

pub const CONFIG_FILE: &str = "config.jsonc";
pub const KEYS_DIR: &str = "keys";
pub const KEYS_FILE: &str = "proxy-keys.jsonc";
pub const LOGS_DIR: &str = "logs";

pub const CONFIG_TEMPLATE: &str = r#"// delta-proxy config (JSONC: comments and trailing commas are allowed).
// Precedence: env var > this file > built-in default.
// Uncomment a field to set it. The values shown are the defaults.
{
  // "port": 8787,                                         // env PORT
  // "default_upstream_url": "https://api.openai.com/v1",  // env UPSTREAM_URL (no default: X-Delta-Upstream is then required)
  // "upstream_key": "",                                   // env UPSTREAM_KEY (only with no client Authorization, API key or gateway header, and no X-Delta-Upstream)
  // "max_body_mb": 90,                                    // env MAX_BODY_MB
  // "session_ttl_secs": 86400,                            // env SESSION_TTL_SECS
  // "media_ttl_secs": 86400,                              // env MEDIA_TTL_SECS
  // With ["ram", "disk"] a restart keeps the sessions, but prompts and media are
  // then on disk as plaintext. With ["ram"] nothing is on disk.
  "cache": {
    "layers": ["ram"],                                    // env CACHE_LAYERS=ram,disk
    // "ram": {"max_mib": 2048},                          // env CACHE_RAM_MAX_MIB
    // "disk": {"path": "cache", "max_mib": 5120, "min_free_mib": 1024} // env CACHE_DISK_PATH, CACHE_DISK_MAX_MIB, CACHE_DISK_MIN_FREE_MIB
  },
  // "upstream_idle_timeout_secs": 300,                    // env UPSTREAM_IDLE_TIMEOUT_SECS (wait for the next upstream bytes)
  // "upstream_total_timeout_secs": 900,                   // env UPSTREAM_TOTAL_TIMEOUT_SECS (one upstream request, end to end)
  // "max_response_mb": 64,                                // env MAX_RESPONSE_MB (one upstream reply on the delta route)
  // "upstream_allow_private_hosts": [],                  // env UPSTREAM_ALLOW_PRIVATE_HOSTS (comma list: exact host or host:port that may be private)
  // Extra regex deny list for forwarded client header names (full-name match, ASCII case-insensitive).
  // All client headers are forwarded, except the names in this list and the names that a Connection header has.
  // Always denied: connection, keep-alive, proxy-connection, proxy-authenticate, proxy-authorization, proxy-authentication-info, te, trailer, transfer-encoding, upgrade, close, host, content-length, expect, content-encoding, accept-encoding, content-type, x-delta-*, x-proxy-*, forwarded, via, x-forwarded-*, x-real-ip, x-client-ip, true-client-ip, fastly-client-ip, cf-*, cdn-*, tailscale-*, x-envoy-*, cookie, origin, referer, sec-fetch-*, sec-ch-ua*.
  // Exception: cf-aig-* (Cloudflare AI Gateway) is forwarded. The proxy sets its own content-type and accept-encoding.
  // "header_deny_patterns": [],                           // env HEADER_DENY_PATTERNS (JSON array, newline, or ';' list)
  // More credential headers of your clients, for example ["x-my-key"]. Clients with different values never share
  // a session or an image, and the values are redacted from upstream errors.
  // "tenant_headers": [],                                 // env TENANT_HEADERS (JSON array, newline, or ';' list)
}
"#;

pub const KEYS_TEMPLATE: &str = r#"// delta-proxy keys (JSONC: comments and trailing commas are allowed).
// A client sends one key in the X-Delta-Proxy-Key header.
// Each entry: "name" (for logs only), "key" (the secret), "enabled" (default true).
// Make a key with: openssl rand -hex 32
// The env var DELTA_PROXY_KEY (comma-separated) adds more keys.
// With no enabled key, every request except GET /healthz gets 401.
{
  "keys": [
    // { "name": "laptop", "key": "<hex>", "enabled": true },
  ]
}
"#;

/// `DELTA_PROXY_HOME` (a leading `~/` expands to `$HOME`), or
/// `$HOME/.minimal-agent/delta-proxy`. A link to a directory is resolved, so
/// that the lock and the store have one real path.
pub fn resolve_home(env: &dyn Fn(&str) -> Option<String>) -> Result<PathBuf, String> {
    named_home(env).map(|p| std::fs::canonicalize(&p).unwrap_or(p))
}
fn named_home(env: &dyn Fn(&str) -> Option<String>) -> Result<PathBuf, String> {
    let home = env("HOME").filter(|h| !h.is_empty());
    match env("DELTA_PROXY_HOME").filter(|h| !h.is_empty()) {
        Some(p) => match p.strip_prefix("~/") {
            Some(rest) => {
                let h = home.ok_or("DELTA_PROXY_HOME starts with ~/ but HOME is not set")?;
                Ok(PathBuf::from(h).join(rest))
            }
            None => Ok(PathBuf::from(p)),
        },
        None => {
            let h = home.ok_or("HOME is not set and DELTA_PROXY_HOME is not set")?;
            Ok(PathBuf::from(h).join(".minimal-agent").join("delta-proxy"))
        }
    }
}

/// Resolve without opening the store. Disk startup must check filesystem safety.
pub fn cache_path(home: &Path, raw: &str) -> Result<PathBuf, String> {
    let path = home.join(raw);
    if raw.trim().is_empty()
        || raw.contains('\0')
        || Path::new(raw)
            .components()
            .any(|c| matches!(c, std::path::Component::ParentDir))
        || path.file_name().is_none()
        || home.starts_with(&path)
        || [KEYS_DIR, LOGS_DIR, CONFIG_FILE]
            .iter()
            .any(|name| path.starts_with(home.join(name)))
    {
        return Err("cache.disk.path must name a dedicated directory".into());
    }
    Ok(path)
}

pub fn config_path(home: &Path) -> PathBuf {
    home.join(CONFIG_FILE)
}

pub fn keys_path(home: &Path) -> PathBuf {
    home.join(KEYS_DIR).join(KEYS_FILE)
}

fn ensure_dir_0700(path: &Path) -> Result<(), String> {
    std::fs::create_dir_all(path).map_err(|e| format!("cannot create {}: {e}", path.display()))?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
        .map_err(|e| format!("cannot chmod {}: {e}", path.display()))
}

/// Write `content` with mode 0600, only when the file does not exist.
fn write_template_if_missing(
    path: &Path,
    content: &str,
    notes: &mut Vec<String>,
) -> Result<(), String> {
    use std::io::Write;
    match std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(path)
    {
        Ok(mut f) => {
            f.write_all(content.as_bytes())
                .map_err(|e| format!("cannot write {}: {e}", path.display()))?;
            notes.push(format!("wrote template {}", path.display()));
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => Ok(()),
        Err(e) => Err(format!("cannot create {}: {e}", path.display())),
    }
}

/// Set a file to 0600 when group or world has any access.
fn fix_file_mode(path: &Path, notes: &mut Vec<String>) -> Result<(), String> {
    let meta =
        std::fs::metadata(path).map_err(|e| format!("cannot stat {}: {e}", path.display()))?;
    let mode = meta.permissions().mode() & 0o777;
    if mode & 0o077 != 0 {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
            .map_err(|e| format!("cannot chmod {}: {e}", path.display()))?;
        notes.push(format!(
            "WARNING: {} had mode {mode:o}, changed to 600",
            path.display()
        ));
    }
    Ok(())
}

/// Make the layout: home, `keys/` and `logs/` at 0700, a template for each
/// missing file, and 0600 for `config.jsonc` and `keys/proxy-keys.jsonc`.
/// Returns notes for the startup log.
pub fn init_home(home: &Path) -> Result<Vec<String>, String> {
    let mut notes = Vec::new();
    match std::fs::symlink_metadata(home) {
        Ok(meta) if meta.is_dir() => {}
        Ok(_) => return Err("proxy home must be a directory".into()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
        Err(e) => return Err(e.to_string()),
    }
    ensure_dir_0700(home)?;
    ensure_dir_0700(&home.join(KEYS_DIR))?;
    ensure_dir_0700(&home.join(LOGS_DIR))?;
    let cfg = config_path(home);
    let keys = keys_path(home);
    write_template_if_missing(&cfg, CONFIG_TEMPLATE, &mut notes)?;
    write_template_if_missing(&keys, KEYS_TEMPLATE, &mut notes)?;
    fix_file_mode(&cfg, &mut notes)?;
    fix_file_mode(&keys, &mut notes)?;
    Ok(notes)
}

/// A fresh, empty dir under `./target` for one test.
#[cfg(test)]
pub fn test_home(name: &str) -> PathBuf {
    let p = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target")
        .join(format!("test-home-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&p);
    p
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mode(p: &Path) -> u32 {
        std::fs::metadata(p).unwrap().permissions().mode() & 0o777
    }

    #[test]
    fn test_resolve_home() {
        let env = |k: &str| match k {
            "HOME" => Some("/h".to_string()),
            _ => None,
        };
        assert_eq!(
            resolve_home(&env).unwrap(),
            PathBuf::from("/h/.minimal-agent/delta-proxy")
        );
        let env = |k: &str| match k {
            "HOME" => Some("/h".to_string()),
            "DELTA_PROXY_HOME" => Some("~/x".to_string()),
            _ => None,
        };
        assert_eq!(resolve_home(&env).unwrap(), PathBuf::from("/h/x"));
        let env = |k: &str| match k {
            "DELTA_PROXY_HOME" => Some("/abs".to_string()),
            _ => None,
        };
        assert_eq!(resolve_home(&env).unwrap(), PathBuf::from("/abs"));
        // A link to a directory worked in v0.1.2, so it must start here too.
        let real = test_home("linked");
        std::fs::create_dir_all(&real).unwrap();
        let link = real.with_extension("link");
        let _ = std::fs::remove_file(&link);
        std::os::unix::fs::symlink(&real, &link).unwrap();
        let env = |k: &str| (k == "DELTA_PROXY_HOME").then(|| link.display().to_string());
        let home = resolve_home(&env).unwrap();
        assert_eq!(home, real.canonicalize().unwrap());
        init_home(&home).unwrap();
        std::fs::remove_file(&link).unwrap();
        std::fs::remove_dir_all(&real).unwrap();
    }

    /// Each `prefix*` and name that the template says is always denied is denied.
    #[test]
    fn test_config_template_names_the_exact_deny_list() {
        use crate::headers::{is_builtin_privacy_denied, is_builtin_safety_denied};
        let line = CONFIG_TEMPLATE
            .lines()
            .find(|l| l.contains("Always denied:"))
            .expect("the deny list line");
        let list = line.split_once("Always denied:").unwrap().1;
        let list = list.split_once('.').unwrap().0;
        let names: Vec<&str> = list.split(',').map(str::trim).collect();
        for name in &names {
            // `x-` stands for any end of the name.
            let full = name.replace('*', "x-");
            assert!(
                is_builtin_safety_denied(&full) || is_builtin_privacy_denied(&full),
                "{name} is not denied"
            );
        }
        for name in ["sec-fetch-*", "sec-ch-ua*", "x-envoy-*", "te", "referer"] {
            assert!(names.contains(&name), "{name} is absent");
        }
        assert!(!is_builtin_privacy_denied("sec-gpc"));
        assert!(CONFIG_TEMPLATE.contains("cf-aig-*"));
    }

    #[test]
    fn test_init_home_creates_layout_and_templates() {
        let home = test_home("init");
        let notes = init_home(&home).unwrap();
        assert_eq!(notes.len(), 2, "{notes:?}");
        assert_eq!(mode(&home), 0o700);
        assert_eq!(mode(&home.join(KEYS_DIR)), 0o700);
        assert_eq!(mode(&home.join(LOGS_DIR)), 0o700);
        assert_eq!(mode(&config_path(&home)), 0o600);
        assert_eq!(mode(&keys_path(&home)), 0o600);
        // Templates parse as JSONC.
        let c = crate::jsonc::read_jsonc(&config_path(&home)).unwrap();
        assert_eq!(c["cache"]["layers"], serde_json::json!(["ram"]));
        let k = crate::jsonc::read_jsonc(&keys_path(&home)).unwrap();
        assert_eq!(k["keys"], serde_json::json!([]));
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn test_init_home_fixes_modes_and_keeps_files() {
        let home = test_home("perms");
        std::fs::create_dir_all(home.join(KEYS_DIR)).unwrap();
        std::fs::set_permissions(&home, std::fs::Permissions::from_mode(0o755)).unwrap();
        std::fs::set_permissions(home.join(KEYS_DIR), std::fs::Permissions::from_mode(0o755))
            .unwrap();
        std::fs::write(config_path(&home), "{\"port\": 1}").unwrap();
        std::fs::write(keys_path(&home), "{\"keys\": []}").unwrap();
        std::fs::set_permissions(config_path(&home), std::fs::Permissions::from_mode(0o644))
            .unwrap();
        std::fs::set_permissions(keys_path(&home), std::fs::Permissions::from_mode(0o640)).unwrap();

        let notes = init_home(&home).unwrap();
        assert_eq!(
            notes
                .iter()
                .filter(|n| n.contains("changed to 600"))
                .count(),
            2,
            "{notes:?}"
        );
        assert_eq!(mode(&home), 0o700);
        assert_eq!(mode(&home.join(KEYS_DIR)), 0o700);
        assert_eq!(mode(&config_path(&home)), 0o600);
        assert_eq!(mode(&keys_path(&home)), 0o600);
        // Existing files are not overwritten.
        assert_eq!(
            std::fs::read_to_string(config_path(&home)).unwrap(),
            "{\"port\": 1}"
        );
        let _ = std::fs::remove_dir_all(&home);
    }
}
