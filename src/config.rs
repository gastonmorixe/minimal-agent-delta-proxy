//! Runtime config: env var > `config.jsonc` > built-in default, and the
//! proxy keys from `keys/proxy-keys.jsonc` plus `DELTA_PROXY_KEY`.

use serde_json::{Map, Value};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;

use crate::auth::ProxyKey;
use crate::headers::{check_tenant_headers, HeaderDenyList};
use crate::home;
use crate::jsonc::read_jsonc;
use crate::upstream::{normalize_allowed_host, normalize_upstream};

pub const DEFAULT_SESSION_TTL: Duration = Duration::from_secs(24 * 3600);
pub const DEFAULT_MEDIA_TTL: Duration = Duration::from_secs(24 * 3600);
const MIB: u64 = 1 << 20;

#[derive(Clone, Debug)]
pub struct LayerConfig {
    pub max_bytes: u64,
}

/// The cache settings (O3). With "disk" in `layers`, both layers are in use.
#[derive(Clone, Debug)]
pub struct CacheConfig {
    pub home: PathBuf,
    pub layers: Vec<String>,
    pub ram: LayerConfig,
    pub disk: LayerConfig,
    pub disk_path: PathBuf,
    pub min_free_bytes: u64,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            home: PathBuf::new(),
            layers: vec!["ram".into()],
            ram: LayerConfig {
                max_bytes: 2048 * MIB,
            },
            disk: LayerConfig {
                max_bytes: 5120 * MIB,
            },
            disk_path: "cache".into(),
            min_free_bytes: 1024 * MIB,
        }
    }
}

/// A MiB setting in bytes: env var, then file, then `default`.
fn mib(
    env: &dyn Fn(&str) -> Option<String>,
    name: &str,
    file: Option<Value>,
    default: u64,
) -> Result<u64, String> {
    let n = match (env(name), file) {
        (Some(raw), _) => raw.trim().parse().ok(),
        (None, Some(v)) => v.as_u64(),
        (None, None) => return Ok(default),
    };
    n.filter(|n| *n > 0)
        .and_then(|n: u64| n.checked_mul(MIB))
        .filter(|n| *n < 1 << 60)
        .ok_or_else(|| format!("invalid {name}: a positive count of MiB is necessary"))
}

fn load_cache(
    home: &Path,
    env: &dyn Fn(&str) -> Option<String>,
    file: Option<Value>,
    notes: &mut Vec<String>,
) -> Result<CacheConfig, String> {
    let mut file = match file {
        Some(Value::Object(m)) => m,
        None => Map::new(),
        // v0.1.2 ignored this key, so a strange value must not stop the start.
        Some(_) => {
            notes.push("WARNING: cache is not an object, so it is ignored".into());
            Map::new()
        }
    };
    let mut child = |key: &str| match file.remove(key) {
        None => Ok(Map::new()),
        Some(Value::Object(m)) => Ok(m),
        _ => Err(format!("cache.{key} must be an object")),
    };
    let (mut ram, mut disk) = (child("ram")?, child("disk")?);
    let list: Option<Vec<String>> = match (env("CACHE_LAYERS"), file.remove("layers")) {
        (Some(s), _) => Some(s.split(',').map(|l| l.trim().into()).collect()),
        (None, Some(v)) => Some(serde_json::from_value(v).map_err(|_| "invalid cache.layers")?),
        (None, None) => None,
    };
    let list = list.unwrap_or_else(|| {
        notes.push("no cache.layers: RAM only, a restart loses all sessions".into());
        vec!["ram".into()]
    });
    if list.is_empty() || list.iter().any(|l| l != "ram" && l != "disk") {
        return Err("cache.layers must be [\"ram\"] or [\"ram\", \"disk\"]".into());
    }
    let on = list.iter().any(|l| l == "disk");
    if on && list != ["ram", "disk"] {
        notes.push("WARNING: cache.layers: disk always works behind ram, using ram,disk".into());
    }
    let layers: &[&str] = if on { &["ram", "disk"] } else { &["ram"] };
    let d = CacheConfig::default();
    let path = match (env("CACHE_DISK_PATH"), disk.remove("path")) {
        (Some(p), _) | (None, Some(Value::String(p))) => p,
        (None, None) => "cache".into(),
        _ => return Err("invalid cache.disk.path".into()),
    };
    let (max, free) = (disk.remove("max_mib"), disk.remove("min_free_mib"));
    let cfg = CacheConfig {
        home: home.into(),
        layers: layers.iter().map(|l| l.to_string()).collect(),
        ram: LayerConfig {
            max_bytes: mib(
                env,
                "CACHE_RAM_MAX_MIB",
                ram.remove("max_mib"),
                d.ram.max_bytes,
            )?,
        },
        disk: LayerConfig {
            max_bytes: mib(env, "CACHE_DISK_MAX_MIB", max, d.disk.max_bytes)?,
        },
        disk_path: home::cache_path(home, &path)?,
        min_free_bytes: mib(env, "CACHE_DISK_MIN_FREE_MIB", free, d.min_free_bytes)?,
    };
    for (prefix, rest) in [("cache", &file), ("cache.ram", &ram), ("cache.disk", &disk)] {
        for key in rest.keys() {
            notes.push(format!("WARNING: unknown field {prefix}.{key}, ignored"));
        }
    }
    if on {
        notes.push(format!(
            "WARNING: plaintext session and media cache at {}",
            cfg.disk_path.display()
        ));
    }
    Ok(cfg)
}
pub const DEFAULT_PORT: u16 = 8787;
pub const DEFAULT_MAX_BODY_MB: usize = 90;
/// The longest wait for the next upstream bytes (headers or a body chunk).
pub const DEFAULT_UPSTREAM_IDLE_TIMEOUT: Duration = Duration::from_secs(300);
/// The longest time for one upstream request, from connect to the last byte.
pub const DEFAULT_UPSTREAM_TOTAL_TIMEOUT: Duration = Duration::from_secs(15 * 60);
/// The most bytes of one upstream reply on the delta route.
pub const DEFAULT_MAX_RESPONSE_BYTES: usize = 64 * 1024 * 1024;

#[derive(Clone)]
pub struct Config {
    /// Default upstream (normalized), used when `X-Delta-Upstream` is absent.
    pub upstream_url: Option<String>,
    pub upstream_key: Option<String>,
    /// Accepted proxy keys. Empty: fail closed.
    pub proxy_keys: Vec<ProxyKey>,
    pub max_body_mb: usize,
    pub session_ttl: Duration,
    pub media_ttl: Duration,
    pub cache: CacheConfig,
    /// Idle (read) timeout between upstream bytes.
    pub upstream_idle_timeout: Duration,
    /// Total timeout of one upstream request.
    pub upstream_total_timeout: Duration,
    /// The most bytes of one upstream reply on the delta route.
    pub max_response_bytes: usize,
    /// Exact hosts (`host` or `host:port`, normalized) that may be on a
    /// loopback, private or link-local address. Every other host keeps the
    /// SSRF guard. Default empty.
    pub upstream_allow_private_hosts: Vec<String>,
    /// Extra regex deny list (Layer 3) for forwarded client header names.
    pub header_deny: HeaderDenyList,
    /// More credential headers of the clients (lowercase). They separate
    /// tenants, as `headers::TENANT_EXTRA_HEADERS` do, and are redacted.
    pub tenant_headers: Vec<String>,
}

const KNOWN_CONFIG_FIELDS: &[&str] = &[
    "port",
    "default_upstream_url",
    "upstream_key",
    "max_body_mb",
    "session_ttl_secs",
    "media_ttl_secs",
    "media_cap_mb",
    "cache",
    "upstream_idle_timeout_secs",
    "upstream_total_timeout_secs",
    "max_response_mb",
    "upstream_allow_private_hosts",
    "header_deny_patterns",
    "tenant_headers",
    // Removed: known only so that the loader can refuse it with a message.
    "upstream_allow_private",
];

#[derive(Deserialize, Default)]
struct FileConfig {
    port: Option<u16>,
    default_upstream_url: Option<String>,
    upstream_key: Option<String>,
    max_body_mb: Option<usize>,
    session_ttl_secs: Option<u64>,
    media_ttl_secs: Option<u64>,
    /// Legacy: accepted, not used.
    media_cap_mb: Option<Value>,
    cache: Option<Value>,
    upstream_idle_timeout_secs: Option<u64>,
    upstream_total_timeout_secs: Option<u64>,
    max_response_mb: Option<usize>,
    upstream_allow_private_hosts: Option<Vec<String>>,
    /// Read by `pattern_list`: a serde type error would quote the value.
    header_deny_patterns: Option<Value>,
    tenant_headers: Option<Value>,
    /// Removed key. Any value refuses to start.
    upstream_allow_private: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct KeysFile {
    #[serde(default)]
    keys: Vec<KeyEntry>,
}

#[derive(Deserialize)]
struct KeyEntry {
    #[serde(default)]
    name: String,
    key: String,
    #[serde(default = "default_true")]
    enabled: bool,
}

fn default_true() -> bool {
    true
}

fn load_file_config(path: &Path, notes: &mut Vec<String>) -> Result<FileConfig, String> {
    if !path.exists() {
        return Ok(FileConfig::default());
    }
    let v = read_jsonc(path)?;
    let Some(obj) = v.as_object() else {
        return Err(format!(
            "invalid config in {}: top level must be an object",
            path.display()
        ));
    };
    for k in obj.keys() {
        if !KNOWN_CONFIG_FIELDS.contains(&k.as_str()) {
            notes.push(format!(
                "WARNING: unknown field {k:?} in {}, ignored",
                path.display()
            ));
        }
    }
    serde_json::from_value(v).map_err(|e| format!("invalid config in {}: {e}", path.display()))
}

/// Enabled keys from the keys file, then each key of `DELTA_PROXY_KEY`.
pub fn load_proxy_keys(
    path: &Path,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<Vec<ProxyKey>, String> {
    let mut out = Vec::new();
    if path.exists() {
        let file: KeysFile = serde_json::from_value(read_jsonc(path)?)
            .map_err(|e| format!("invalid keys file {}: {e}", path.display()))?;
        for (i, k) in file.keys.into_iter().enumerate() {
            let key = k.key.trim();
            if !k.enabled || key.is_empty() {
                continue;
            }
            let name = if k.name.is_empty() {
                format!("file#{i}")
            } else {
                k.name
            };
            out.push(ProxyKey::new(name, key));
        }
    }
    if let Some(list) = env("DELTA_PROXY_KEY") {
        for (i, key) in list
            .split(',')
            .map(str::trim)
            .filter(|k| !k.is_empty())
            .enumerate()
        {
            out.push(ProxyKey::new(format!("env#{i}"), key));
        }
    }
    Ok(out)
}

fn env_parse<T: std::str::FromStr>(env: &dyn Fn(&str) -> Option<String>, name: &str) -> Option<T> {
    env(name).and_then(|v| v.trim().parse().ok())
}

/// The `upstream_allow_private_hosts` list: the env var (comma separated)
/// wins over the file. Each entry is normalized. Err: refuse to start.
fn load_allowed_hosts(
    env: &dyn Fn(&str) -> Option<String>,
    file: Option<Vec<String>>,
) -> Result<Vec<String>, String> {
    let raw: Vec<String> = match env("UPSTREAM_ALLOW_PRIVATE_HOSTS") {
        Some(list) => list
            .split(',')
            .map(str::trim)
            .filter(|h| !h.is_empty())
            .map(str::to_string)
            .collect(),
        None => file.unwrap_or_default(),
    };
    raw.iter()
        .map(|h| {
            normalize_allowed_host(h).map_err(|e| format!("upstream_allow_private_hosts: {e}"))
        })
        .collect()
}

/// The strings of a JSON array. An error names the index, not the value.
fn pattern_list(name: &str, v: Value) -> Result<Vec<String>, String> {
    let Value::Array(items) = v else {
        return Err(format!("{name}: must be an array of strings"));
    };
    let item = |(i, v)| match v {
        Value::String(s) => Ok(s),
        _ => Err(format!("{name}[{i}]: must be a string")),
    };
    items.into_iter().enumerate().map(item).collect()
}

fn parse_header_deny_env(raw: &str) -> Result<Vec<String>, String> {
    parse_env_list("HEADER_DENY_PATTERNS", raw)
}

/// Parse the env var `name` from JSON array, newline-separated, or
/// semicolon-separated format. Never splits on commas (regex quantifiers like `{1,3}`).
fn parse_env_list(name: &str, raw: &str) -> Result<Vec<String>, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(Vec::new());
    }
    if trimmed.starts_with('[') {
        match serde_json::from_str::<Value>(trimmed) {
            Ok(v) => return pattern_list(name, v),
            // No header name has a `"`, so this is a broken JSON array.
            Err(e) if trimmed.contains('"') => {
                return Err(format!("{name}: invalid JSON array: {e}"));
            }
            // A character class, such as `[a-z]-foo`.
            Err(_) => {}
        }
    }
    let sep = if trimmed.contains('\n') { '\n' } else { ';' };
    Ok(trimmed
        .split(sep)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect())
}

/// Build the config for a home dir. Returns the config, the port and notes
/// for the startup log. Err: refuse to start.
pub fn load_config(
    home: &Path,
    env: &dyn Fn(&str) -> Option<String>,
) -> Result<(Config, u16, Vec<String>), String> {
    let mut notes = Vec::new();
    let file = load_file_config(&home::config_path(home), &mut notes)?;
    let port = env_parse(env, "PORT").or(file.port).unwrap_or(DEFAULT_PORT);
    let upstream_raw = env("UPSTREAM_URL")
        .filter(|u| !u.trim().is_empty())
        .or(file.default_upstream_url.filter(|u| !u.trim().is_empty()));
    let upstream_url = match upstream_raw {
        Some(u) => Some(normalize_upstream(&u).map_err(|e| format!("default upstream: {e}"))?),
        None => None,
    };
    let upstream_key = env("UPSTREAM_KEY")
        .filter(|k| !k.is_empty())
        .or(file.upstream_key.filter(|k| !k.is_empty()));
    let max_body_mb = env_parse(env, "MAX_BODY_MB")
        .or(file.max_body_mb)
        .unwrap_or(DEFAULT_MAX_BODY_MB);
    let session_ttl = env_parse(env, "SESSION_TTL_SECS")
        .or(file.session_ttl_secs)
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_SESSION_TTL);
    let media_ttl = env_parse(env, "MEDIA_TTL_SECS")
        .or(file.media_ttl_secs)
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_MEDIA_TTL);
    let cache = load_cache(home, env, file.cache, &mut notes)?;
    if file.media_cap_mb.is_some() || env("MEDIA_CAP_MB").is_some() {
        notes.push("media_cap_mb has no effect: cache.ram.max_mib limits all RAM".into());
    }
    let upstream_idle_timeout = env_parse(env, "UPSTREAM_IDLE_TIMEOUT_SECS")
        .or(file.upstream_idle_timeout_secs)
        .filter(|s| *s > 0)
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_UPSTREAM_IDLE_TIMEOUT);
    let upstream_total_timeout = env_parse(env, "UPSTREAM_TOTAL_TIMEOUT_SECS")
        .or(file.upstream_total_timeout_secs)
        .filter(|s| *s > 0)
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_UPSTREAM_TOTAL_TIMEOUT);
    let max_response_bytes = env_parse::<usize>(env, "MAX_RESPONSE_MB")
        .or(file.max_response_mb)
        .filter(|m| *m > 0)
        .map(|m| m * 1024 * 1024)
        .unwrap_or(DEFAULT_MAX_RESPONSE_BYTES);
    // The global switch was removed: it turned the SSRF guard off for every
    // host. Refuse to start, so that no operator runs with a silent change.
    if file.upstream_allow_private.is_some() {
        return Err(format!(
            "config key upstream_allow_private in {} was removed: list the exact hosts in \
             upstream_allow_private_hosts (for example [\"192.168.1.20:8000\"]) and remove the key",
            home::config_path(home).display()
        ));
    }
    if env("UPSTREAM_ALLOW_PRIVATE").is_some() {
        return Err("env var UPSTREAM_ALLOW_PRIVATE was removed: set \
             UPSTREAM_ALLOW_PRIVATE_HOSTS to a comma list of exact hosts (host or host:port)"
            .into());
    }
    let upstream_allow_private_hosts = load_allowed_hosts(env, file.upstream_allow_private_hosts)?;
    if !upstream_allow_private_hosts.is_empty() {
        notes.push(format!(
            "WARNING: upstream_allow_private_hosts: these hosts may be on loopback, private or link-local addresses: {}",
            upstream_allow_private_hosts.join(", ")
        ));
    }
    // Check the file value also when the env var wins.
    let file_header_deny = match file.header_deny_patterns {
        Some(v) => pattern_list("header_deny_patterns", v)?,
        None => Vec::new(),
    };
    let raw_header_deny = match env("HEADER_DENY_PATTERNS") {
        Some(raw) => parse_header_deny_env(&raw)?,
        None => file_header_deny,
    };
    let header_deny = HeaderDenyList::compile(&raw_header_deny)?;
    if !header_deny.is_empty() {
        notes.push(format!(
            "header_deny_patterns: {} custom deny pattern(s) loaded",
            header_deny.len()
        ));
    }
    let file_tenant_headers = match file.tenant_headers {
        Some(v) => pattern_list("tenant_headers", v)?,
        None => Vec::new(),
    };
    let raw_tenant_headers = match env("TENANT_HEADERS") {
        Some(raw) => parse_env_list("TENANT_HEADERS", &raw)?,
        None => file_tenant_headers,
    };
    let tenant_headers = check_tenant_headers(&raw_tenant_headers, &header_deny)?;
    if !tenant_headers.is_empty() {
        notes.push(format!(
            "tenant_headers: {} header(s) separate tenants",
            tenant_headers.len()
        ));
    }
    let proxy_keys = load_proxy_keys(&home::keys_path(home), env)?;
    if proxy_keys.is_empty() {
        notes.push(
            "WARNING: no proxy key configured (keys/proxy-keys.jsonc or DELTA_PROXY_KEY): every request except GET /healthz gets 401".into(),
        );
    } else {
        notes.push(format!("{} proxy key(s) loaded", proxy_keys.len()));
    }
    if upstream_url.is_none() {
        notes.push("no default upstream: requests must send X-Delta-Upstream".into());
    }
    Ok((
        Config {
            upstream_url,
            upstream_key,
            proxy_keys,
            max_body_mb,
            session_ttl,
            media_ttl,
            cache,
            upstream_idle_timeout,
            upstream_total_timeout,
            max_response_bytes,
            upstream_allow_private_hosts,
            header_deny,
            tenant_headers,
        },
        port,
        notes,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::match_proxy_key;
    use crate::home::{init_home, keys_path, test_home};

    fn no_env(_: &str) -> Option<String> {
        None
    }

    #[test]
    fn test_keys_file_with_comments_and_disabled() {
        let home = test_home("keys");
        init_home(&home).unwrap();
        std::fs::write(
            keys_path(&home),
            r#"// keys
{
  "keys": [
    { "name": "laptop", "key": "k-laptop" }, // enabled by default
    /* old key */ { "name": "old", "key": "k-old", "enabled": false },
    { "name": "ci", "key": "k-ci", "enabled": true, },
  ],
}"#,
        )
        .unwrap();
        let keys = load_proxy_keys(&keys_path(&home), &no_env).unwrap();
        assert_eq!(keys.len(), 2);
        assert_eq!(match_proxy_key(&keys, b"k-laptop"), Some("laptop"));
        assert_eq!(match_proxy_key(&keys, b"k-ci"), Some("ci"));
        assert_eq!(match_proxy_key(&keys, b"k-old"), None);
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn test_keys_env_and_file_merge() {
        let home = test_home("merge");
        init_home(&home).unwrap();
        std::fs::write(
            keys_path(&home),
            r#"{"keys": [{"name": "f", "key": "k-file"}]}"#,
        )
        .unwrap();
        let env = |k: &str| (k == "DELTA_PROXY_KEY").then(|| " k-env1 , k-env2,".to_string());
        let keys = load_proxy_keys(&keys_path(&home), &env).unwrap();
        assert_eq!(keys.len(), 3);
        assert_eq!(match_proxy_key(&keys, b"k-file"), Some("f"));
        assert_eq!(match_proxy_key(&keys, b"k-env1"), Some("env#0"));
        assert_eq!(match_proxy_key(&keys, b"k-env2"), Some("env#1"));
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn test_invalid_jsonc_refuses_to_load() {
        let home = test_home("badjsonc");
        init_home(&home).unwrap();
        std::fs::write(keys_path(&home), "{\"keys\": [ { \"key\": } ]}").unwrap();
        let err = match load_config(&home, &no_env) {
            Err(e) => e,
            Ok(_) => panic!("must fail"),
        };
        assert!(err.contains("proxy-keys.jsonc"), "{err}");
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn test_config_precedence_and_unknown_field() {
        let home = test_home("precedence");
        init_home(&home).unwrap();
        std::fs::write(
            home::config_path(&home),
            r#"{
  // file values
  "port": 9001,
  "default_upstream_url": "https://file.example/v1",
  "max_body_mb": 3,
  "media_cap_mb": 2,
  "colour": "blue",
}"#,
        )
        .unwrap();
        // File over default.
        let (cfg, port, notes) = load_config(&home, &no_env).unwrap();
        assert_eq!(port, 9001);
        assert_eq!(
            cfg.upstream_url.as_deref(),
            Some("https://file.example/v1/chat/completions")
        );
        assert_eq!(cfg.max_body_mb, 3);
        assert!(
            notes.iter().any(|n| n.contains("media_cap_mb")),
            "{notes:?}"
        );
        assert_eq!(cfg.session_ttl, DEFAULT_SESSION_TTL);
        assert!(cfg.proxy_keys.is_empty());
        assert!(notes.iter().any(|n| n.contains("\"colour\"")), "{notes:?}");
        assert!(
            notes.iter().any(|n| n.contains("no proxy key")),
            "{notes:?}"
        );
        // Env over file.
        let env = |k: &str| match k {
            "PORT" => Some("9002".to_string()),
            "UPSTREAM_URL" => Some("http://env.example/x/chat/completions".to_string()),
            "SESSION_TTL_SECS" => Some("60".to_string()),
            _ => None,
        };
        let (cfg, port, _) = load_config(&home, &env).unwrap();
        assert_eq!(port, 9002);
        assert_eq!(
            cfg.upstream_url.as_deref(),
            Some("http://env.example/x/chat/completions")
        );
        assert_eq!(cfg.session_ttl, Duration::from_secs(60));
        assert_eq!(cfg.max_body_mb, 3);
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn test_config_defaults_with_template() {
        let home = test_home("defaults");
        init_home(&home).unwrap();
        let (cfg, port, _) = load_config(&home, &no_env).unwrap();
        assert_eq!(port, DEFAULT_PORT);
        assert!(cfg.upstream_url.is_none());
        assert_eq!(cfg.max_body_mb, DEFAULT_MAX_BODY_MB);
        assert_eq!(cfg.cache.ram.max_bytes, 2048 * MIB);
        assert_eq!(cfg.upstream_idle_timeout, Duration::from_secs(300));
        assert_eq!(cfg.upstream_total_timeout, Duration::from_secs(15 * 60));
        assert_eq!(cfg.max_response_bytes, 64 * 1024 * 1024);
        assert!(cfg.upstream_allow_private_hosts.is_empty());
        assert!(cfg.header_deny.is_empty());
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn o3_cache_rejects_invalid_values() {
        let home = test_home("invalid-cache");
        init_home(&home).unwrap();
        for bad in [
            r#"{"layers":[]}"#,
            r#"{"layers":["file"]}"#,
            r#"{"ram":1}"#,
            r#"{"ram":{"max_mib":18446744073709551615}}"#,
            r#"{"ram":{"max_mib":0}}"#,
            r#"{"disk":{"path":"../escape"}}"#,
            r#"{"disk":{"path":7}}"#,
            r#"{"disk":{"min_free_mib":"1"}}"#,
        ] {
            std::fs::write(home::config_path(&home), format!(r#"{{"cache":{bad}}}"#)).unwrap();
            assert!(load_config(&home, &no_env).is_err(), "{bad}");
        }
        std::fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn o3_cache_defaults_precedence_and_unknown_keys() {
        let home = test_home("upgrade-cache");
        init_home(&home).unwrap();
        let fresh = load_config(&home, &no_env).unwrap().0.cache;
        // Only an explicit setting enables disk, also in a new home (O3).
        assert_eq!(fresh.layers, ["ram"]);
        assert_eq!(fresh.disk_path, home.join("cache"));
        for old in ["{}", r#"{"cache":null}"#, r#"{"cache":true}"#] {
            std::fs::write(home::config_path(&home), old).unwrap();
            assert_eq!(load_config(&home, &no_env).unwrap().0.cache.layers, ["ram"]);
        }
        let old = r#"{"media_cap_mb":3,"cache":{"promote":true,
            "ram":{"max_mib":5,"idle_secs":8},"disk":{"path":"data","max_mib":6,"low_pct":1}}}"#;
        std::fs::write(home::config_path(&home), old).unwrap();
        let (cfg, _, notes) = load_config(&home, &no_env).unwrap();
        assert_eq!(cfg.cache.layers, ["ram"]);
        for key in ["cache.promote", "cache.ram.idle_secs", "cache.disk.low_pct"] {
            assert!(notes.iter().any(|n| n.contains(key)), "{key}: {notes:?}");
        }
        let env = |key: &str| match key {
            "CACHE_LAYERS" => Some("disk,ram".to_string()),
            "CACHE_RAM_MAX_MIB" => Some("9".into()),
            "CACHE_DISK_MIN_FREE_MIB" => Some("7".into()),
            _ => None,
        };
        let cfg = load_config(&home, &env).unwrap().0.cache;
        assert_eq!(cfg.layers, ["ram", "disk"]);
        assert_eq!(cfg.ram.max_bytes, 9 * MIB);
        assert_eq!(cfg.disk.max_bytes, 6 * MIB);
        assert_eq!(cfg.min_free_bytes, 7 * MIB);
        assert_eq!(cfg.disk_path, home.join("data"));
        std::fs::remove_dir_all(home).unwrap();
    }

    fn allowed(cfg: &Config) -> Vec<String> {
        cfg.upstream_allow_private_hosts
            .iter()
            .map(ToString::to_string)
            .collect()
    }

    #[test]
    fn test_config_upstream_allow_private_hosts() {
        let home = test_home("allowprivatehosts");
        init_home(&home).unwrap();
        std::fs::write(
            home::config_path(&home),
            r#"{"upstream_allow_private_hosts": ["LLM.lan:8000", "127.1", "[::1]"]}"#,
        )
        .unwrap();
        let (cfg, _, notes) = load_config(&home, &no_env).unwrap();
        assert_eq!(allowed(&cfg), ["llm.lan:8000", "127.0.0.1", "[::1]"]);
        assert!(!notes.iter().any(|n| n.contains("unknown")), "{notes:?}");
        assert!(
            notes
                .iter()
                .any(|n| n.contains("upstream_allow_private_hosts")),
            "{notes:?}"
        );
        // Env wins over the file. An empty env list allows nothing.
        let env = |k: &str| {
            (k == "UPSTREAM_ALLOW_PRIVATE_HOSTS").then(|| " a.lan , b.lan:9,".to_string())
        };
        let (cfg, _, _) = load_config(&home, &env).unwrap();
        assert_eq!(allowed(&cfg), ["a.lan", "b.lan:9"]);
        let env = |k: &str| (k == "UPSTREAM_ALLOW_PRIVATE_HOSTS").then(String::new);
        let (cfg, _, _) = load_config(&home, &env).unwrap();
        assert!(cfg.upstream_allow_private_hosts.is_empty());
        // An entry with a scheme, a path or a user refuses to start.
        for bad in ["http://a.lan", "a.lan/v1", "u@a.lan"] {
            let env = move |k: &str| (k == "UPSTREAM_ALLOW_PRIVATE_HOSTS").then(|| bad.into());
            let err = load_config(&home, &env).err().expect(bad);
            assert!(err.contains("upstream_allow_private_hosts"), "{bad}: {err}");
        }
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn test_config_default_allows_no_private_host() {
        let home = test_home("allowprivatedefault");
        init_home(&home).unwrap();
        let (cfg, _, _) = load_config(&home, &no_env).unwrap();
        assert!(cfg.upstream_allow_private_hosts.is_empty());
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn test_config_old_upstream_allow_private_refuses_to_start() {
        let home = test_home("allowprivateold");
        init_home(&home).unwrap();
        std::fs::write(
            home::config_path(&home),
            r#"{"upstream_allow_private": false}"#,
        )
        .unwrap();
        let err = load_config(&home, &no_env).err().expect("file key");
        assert!(err.contains("upstream_allow_private_hosts"), "{err}");
        std::fs::write(home::config_path(&home), "{}").unwrap();
        let env = |k: &str| (k == "UPSTREAM_ALLOW_PRIVATE").then(|| "true".to_string());
        let err = load_config(&home, &env).err().expect("env var");
        assert!(err.contains("UPSTREAM_ALLOW_PRIVATE_HOSTS"), "{err}");
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn test_config_timeouts_from_file_and_env() {
        let home = test_home("timeouts");
        init_home(&home).unwrap();
        std::fs::write(
            home::config_path(&home),
            r#"{"upstream_idle_timeout_secs": 30, "upstream_total_timeout_secs": 600,
                "max_response_mb": 8}"#,
        )
        .unwrap();
        let (cfg, _, notes) = load_config(&home, &no_env).unwrap();
        assert_eq!(cfg.upstream_idle_timeout, Duration::from_secs(30));
        assert_eq!(cfg.upstream_total_timeout, Duration::from_secs(600));
        assert_eq!(cfg.max_response_bytes, 8 * 1024 * 1024);
        assert!(!notes.iter().any(|n| n.contains("unknown")), "{notes:?}");
        let env = |k: &str| match k {
            "UPSTREAM_IDLE_TIMEOUT_SECS" => Some("5".to_string()),
            "UPSTREAM_TOTAL_TIMEOUT_SECS" => Some("60".to_string()),
            "MAX_RESPONSE_MB" => Some("2".to_string()),
            _ => None,
        };
        let (cfg, _, _) = load_config(&home, &env).unwrap();
        assert_eq!(cfg.upstream_idle_timeout, Duration::from_secs(5));
        assert_eq!(cfg.upstream_total_timeout, Duration::from_secs(60));
        assert_eq!(cfg.max_response_bytes, 2 * 1024 * 1024);
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn test_config_header_deny_patterns_file_and_env_precedence() {
        let home = test_home("headerdeny");
        init_home(&home).unwrap();

        // Default is empty.
        let (cfg, _, _) = load_config(&home, &no_env).unwrap();
        assert!(cfg.header_deny.is_empty());

        // config.jsonc loads cleanly with no unknown-field warning and emits a startup note.
        std::fs::write(
            home::config_path(&home),
            r#"{"header_deny_patterns": ["x-file-.*"]}"#,
        )
        .unwrap();
        let (cfg, _, notes) = load_config(&home, &no_env).unwrap();
        assert!(!notes.iter().any(|n| n.contains("unknown")), "{notes:?}");
        assert!(
            notes.iter().any(|n| n.contains("header_deny_patterns: 1")),
            "{notes:?}"
        );
        assert!(cfg.header_deny.is_custom_denied("x-file-1"));
        assert!(!cfg.header_deny.is_custom_denied("x-other"));

        // HEADER_DENY_PATTERNS JSON array wins over config.jsonc and preserves commas in {1,3}.
        let env = |k: &str| {
            (k == "HEADER_DENY_PATTERNS").then(|| r#"["x-a-[0-9]{1,3}", "x-b-.*"]"#.to_string())
        };
        let (cfg, _, _) = load_config(&home, &env).unwrap();
        assert_eq!(cfg.header_deny.len(), 2);
        assert!(cfg.header_deny.is_custom_denied("x-a-42"));
        assert!(!cfg.header_deny.is_custom_denied("x-a-1234"));
        assert!(cfg.header_deny.is_custom_denied("x-b-foo"));
        assert!(!cfg.header_deny.is_custom_denied("x-file-1"));

        // Semicolon list splits on ';' and preserves commas.
        let env =
            |k: &str| (k == "HEADER_DENY_PATTERNS").then(|| "x-a-[0-9]{1,3};x-b-.*".to_string());
        let (cfg, _, _) = load_config(&home, &env).unwrap();
        assert_eq!(cfg.header_deny.len(), 2);
        assert!(cfg.header_deny.is_custom_denied("x-a-7"));
        assert!(cfg.header_deny.is_custom_denied("x-b-bar"));

        // Newline list splits on '\n'.
        let env = |k: &str| (k == "HEADER_DENY_PATTERNS").then(|| "x-a-.*\nx-b-.*".to_string());
        let (cfg, _, _) = load_config(&home, &env).unwrap();
        assert_eq!(cfg.header_deny.len(), 2);
        assert!(cfg.header_deny.is_custom_denied("x-a-z"));
        assert!(cfg.header_deny.is_custom_denied("x-b-z"));

        // Character-class regex is NOT misparsed as JSON.
        let env = |k: &str| (k == "HEADER_DENY_PATTERNS").then(|| "[a-z]+-debug".to_string());
        let (cfg, _, _) = load_config(&home, &env).unwrap();
        assert_eq!(cfg.header_deny.len(), 1);
        assert!(cfg.header_deny.is_custom_denied("app-debug"));
        assert!(!cfg.header_deny.is_custom_denied("app-prod"));

        // Empty env and "[]" both override config.jsonc to an empty list.
        for empty in ["", "[]"] {
            let env = move |k: &str| (k == "HEADER_DENY_PATTERNS").then(|| empty.to_string());
            let (cfg, _, _) = load_config(&home, &env).unwrap();
            assert!(cfg.header_deny.is_empty(), "{empty:?}");
            assert!(!cfg.header_deny.is_custom_denied("x-file-1"));
        }
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn test_config_header_deny_patterns_fail_closed() {
        let home = test_home("headerdenybad");
        init_home(&home).unwrap();

        // Invalid regex in config.jsonc names header_deny_patterns[0].
        std::fs::write(
            home::config_path(&home),
            r#"{"header_deny_patterns": ["[invalid"]}"#,
        )
        .unwrap();
        let err = load_config(&home, &no_env).err().expect("invalid regex");
        assert!(err.contains("header_deny_patterns[0]"), "{err}");

        // Empty pattern in config.jsonc returns Err.
        std::fs::write(
            home::config_path(&home),
            r#"{"header_deny_patterns": [""]}"#,
        )
        .unwrap();
        assert!(load_config(&home, &no_env).is_err());

        // Non-string array element in config.jsonc returns Err.
        std::fs::write(
            home::config_path(&home),
            r#"{"header_deny_patterns": [123]}"#,
        )
        .unwrap();
        assert!(load_config(&home, &no_env).is_err());

        // Reset valid file to test env errors.
        std::fs::write(home::config_path(&home), "{}").unwrap();

        // Malformed JSON array in HEADER_DENY_PATTERNS returns Err naming HEADER_DENY_PATTERNS.
        let env = |k: &str| (k == "HEADER_DENY_PATTERNS").then(|| r#"["x-foo","#.to_string());
        let err = load_config(&home, &env).err().expect("malformed json");
        assert!(err.contains("HEADER_DENY_PATTERNS"), "{err}");

        // Empty pattern in JSON env returns Err.
        let env = |k: &str| (k == "HEADER_DENY_PATTERNS").then(|| r#"[""]"#.to_string());
        assert!(load_config(&home, &env).is_err());

        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn test_config_tenant_headers() {
        let home = test_home("tenantheaders");
        init_home(&home).unwrap();
        assert!(load_config(&home, &no_env)
            .unwrap()
            .0
            .tenant_headers
            .is_empty());
        let write = |list: &str| {
            let text = format!(r#"{{"tenant_headers": {list}}}"#);
            std::fs::write(home::config_path(&home), text).unwrap();
        };
        // Lowercase, sorted, and each name one time. A header that already
        // separates tenants is left out.
        write(r#"["X-Two", " x-my-key ", "x-two", "x-api-key", "Authorization"]"#);
        let (cfg, _, notes) = load_config(&home, &no_env).unwrap();
        assert_eq!(cfg.tenant_headers, ["x-my-key", "x-two"]);
        assert!(!notes.iter().any(|n| n.contains("unknown")), "{notes:?}");
        assert!(
            notes.iter().any(|n| n.contains("tenant_headers: 2")),
            "{notes:?}"
        );
        // The env var wins, in each form.
        for list in [r#"["x-a", "x-b"]"#, "x-a;x-b", "x-a\nx-b"] {
            let env = move |k: &str| (k == "TENANT_HEADERS").then(|| list.to_string());
            let cfg = load_config(&home, &env).unwrap().0;
            assert_eq!(cfg.tenant_headers, ["x-a", "x-b"], "{list}");
        }
        // Not a header name, or a header that never goes to the upstream.
        for bad in [
            "98765",
            "[98765]",
            r#"[""]"#,
            r#"["x-98765,x-b"]"#,
            r#"["cookie"]"#,
            r#"["x-delta-98765"]"#,
            r#"["content-type"]"#,
        ] {
            write(bad);
            let err = load_config(&home, &no_env).err().expect(bad);
            assert!(err.contains("tenant_headers"), "{bad}: {err}");
            assert!(!err.contains("98765"), "no value in the error: {err}");
        }
        write(r#"["x-my-key"], "header_deny_patterns": ["x-my-.*"]"#);
        let err = load_config(&home, &no_env).err().expect("denied header");
        assert!(err.contains("tenant_headers[0]"), "{err}");
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn test_header_deny_env_empty_json_array_with_whitespace() {
        for empty in ["[]", "[ ]", " [  ] ", "[\n\t]"] {
            let list = parse_header_deny_env(empty).unwrap();
            assert!(list.is_empty(), "{empty:?}: {list:?}");
        }
    }

    #[test]
    fn test_header_deny_env_json_array_of_non_strings_fails() {
        for bad in [
            "[98765]",
            "[ 1, 2 ]",
            "[true]",
            "[null]",
            "[[]]",
            "[{}]",
            r#"["x-a", 98765]"#,
        ] {
            let err = parse_header_deny_env(bad)
                .err()
                .unwrap_or_else(|| panic!("{bad} must fail"));
            assert!(err.contains("HEADER_DENY_PATTERNS"), "{bad}: {err}");
            assert!(!err.contains("98765"), "no value in the error: {err}");
        }
        // The process start fails too.
        let home = test_home("headerdenynonstring");
        init_home(&home).unwrap();
        let env = |k: &str| (k == "HEADER_DENY_PATTERNS").then(|| "[123]".to_string());
        assert!(load_config(&home, &env).is_err());
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn test_header_deny_file_error_has_no_value() {
        let home = test_home("headerdenyfilevalue");
        init_home(&home).unwrap();
        for (bad, name) in [
            (r#"["x-a", 98765]"#, "header_deny_patterns[1]"),
            (r#""98765""#, "header_deny_patterns"),
        ] {
            let text = format!(r#"{{"header_deny_patterns": {bad}}}"#);
            std::fs::write(home::config_path(&home), text).unwrap();
            // A valid env list does not hide a bad file.
            let env = |k: &str| (k == "HEADER_DENY_PATTERNS").then(|| "x-b".to_string());
            for err in [load_config(&home, &no_env), load_config(&home, &env)] {
                let err = err.err().expect(bad);
                assert!(err.contains(name), "{bad}: {err}");
                assert!(!err.contains("98765"), "no value in the error: {err}");
            }
        }
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn test_header_deny_env_character_class_stays_a_pattern() {
        for class in ["[a-z]-foo", "[a-z]+-[0-9]{1,3}", "[0-9]", "[abc]"] {
            assert_eq!(parse_header_deny_env(class).unwrap(), [class]);
        }
        let list = parse_header_deny_env("[a-z]-foo;[0-9]-bar").unwrap();
        assert_eq!(list, ["[a-z]-foo", "[0-9]-bar"]);
        let deny = HeaderDenyList::compile(&list).unwrap();
        assert!(deny.is_custom_denied("q-foo"));
        assert!(deny.is_custom_denied("7-bar"));
        assert!(!deny.is_custom_denied("qq-foo"));
    }
}
