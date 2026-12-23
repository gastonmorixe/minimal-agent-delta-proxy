//! Runtime config: env var > `config.jsonc` > built-in default, and the
//! proxy keys from `keys/proxy-keys.jsonc` plus `DELTA_PROXY_KEY`.

use serde_json::{Map, Value};
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;

use crate::auth::ProxyKey;
use crate::home;
use crate::jsonc::read_jsonc;
use crate::upstream::{normalize_allowed_host, normalize_upstream};

pub const DEFAULT_SESSION_TTL: Duration = Duration::from_secs(24 * 3600);
pub const DEFAULT_MEDIA_TTL: Duration = Duration::from_secs(24 * 3600);
#[cfg(test)]
pub const DEFAULT_MEDIA_CAP_BYTES: usize = 256 * 1024 * 1024;
const MIB: u64 = 1 << 20;

#[derive(Clone, Debug)]
pub struct LayerConfig {
    pub max_bytes: u64,
    pub max_sessions: usize,
    pub max_media: usize,
    pub idle_secs: u64,
    pub high_pct: u64,
    pub low_pct: u64,
    pub max_age_secs: Option<u64>,
    pub max_entry_bytes: Option<u64>,
    pub tenant_max_bytes: Option<u64>,
    pub media_max_bytes: Option<u64>,
}

#[derive(Clone, Debug)]
pub struct CacheConfig {
    pub home: PathBuf,
    pub layers: Vec<String>,
    pub promote: bool,
    pub sweep_secs: u64,
    pub ram: LayerConfig,
    pub disk: LayerConfig,
    pub disk_path: PathBuf,
    pub min_free_bytes: u64,
    pub checkpoint_bytes: u64,
}

impl Default for CacheConfig {
    fn default() -> Self {
        let ram = LayerConfig {
            max_bytes: 2048 * MIB,
            max_sessions: 10000,
            max_media: 50000,
            idle_secs: 1800,
            high_pct: 90,
            low_pct: 75,
            max_age_secs: None,
            max_entry_bytes: None,
            tenant_max_bytes: None,
            media_max_bytes: None,
        };
        let disk = LayerConfig {
            max_bytes: 5120 * MIB,
            max_sessions: 50000,
            max_media: 200000,
            idle_secs: 86400,
            low_pct: 80,
            ..ram
        };
        Self {
            home: PathBuf::new(),
            layers: vec!["ram".into(), "disk".into()],
            promote: true,
            sweep_secs: 60,
            ram,
            disk,
            disk_path: "cache".into(),
            min_free_bytes: 1024 * MIB,
            checkpoint_bytes: 64 * MIB,
        }
    }
}

/// Consume each known field once. Any remaining key is an error, including in disabled layers.
struct Fields<'a> {
    prefix: &'static str,
    file: Map<String, Value>,
    env: &'a dyn Fn(&str) -> Option<String>,
}
impl<'a> Fields<'a> {
    fn child(&mut self, key: &str, prefix: &'static str) -> Result<Self, String> {
        let file = match self.file.remove(key) {
            None => Map::new(),
            Some(Value::Object(m)) => m,
            _ => return Err(format!("cache.{key} must be an object")),
        };
        Ok(Self {
            prefix,
            file,
            env: self.env,
        })
    }
    fn finish(self) -> Result<(), String> {
        if let Some(key) = self.file.keys().next() {
            return Err(format!("unknown {} field {key}", self.prefix));
        }
        Ok(())
    }
    fn get<T: serde::de::DeserializeOwned + std::str::FromStr>(
        &mut self,
        key: &str,
    ) -> Result<Option<T>, String> {
        let name = format!("{}_{}", self.prefix, key.to_ascii_uppercase());
        let file = self.file.remove(key);
        if let Some(raw) = (self.env)(&name) {
            return raw.parse().map(Some).map_err(|_| format!("invalid {name}"));
        }
        file.map(|v| serde_json::from_value(v).map_err(|_| format!("invalid {name}")))
            .transpose()
    }
    fn positive(&mut self, key: &str) -> Result<Option<u64>, String> {
        match self.get(key)? {
            Some(0) => Err(format!("{} {key} must be positive", self.prefix)),
            n => Ok(n),
        }
    }
    fn bytes(&mut self, key: &str) -> Result<Option<u64>, String> {
        self.positive(key)?
            .map(|n| {
                n.checked_mul(MIB)
                    .ok_or_else(|| format!("{} {key} overflow", self.prefix))
            })
            .transpose()
    }
    fn count(&mut self, key: &str, default: usize) -> Result<usize, String> {
        let n = self.positive(key)?.unwrap_or(default as u64);
        if n > isize::MAX as u64 {
            return Err(format!("{} {key} overflow", self.prefix));
        }
        Ok(n as usize)
    }
    fn seconds(&mut self, key: &str) -> Result<Option<u64>, String> {
        let n = self.positive(key)?;
        if n.is_some_and(|v| {
            std::time::Instant::now()
                .checked_add(Duration::from_secs(v))
                .is_none()
        }) {
            return Err(format!("{} {key} overflow", self.prefix));
        }
        Ok(n)
    }
    fn layer(mut self, defaults: LayerConfig) -> Result<LayerConfig, String> {
        let layer = LayerConfig {
            max_bytes: self.bytes("max_mib")?.unwrap_or(defaults.max_bytes),
            max_sessions: self.count("max_sessions", defaults.max_sessions)?,
            max_media: self.count("max_media", defaults.max_media)?,
            idle_secs: self.seconds("idle_secs")?.unwrap_or(defaults.idle_secs),
            high_pct: self.positive("high_pct")?.unwrap_or(defaults.high_pct),
            low_pct: self.positive("low_pct")?.unwrap_or(defaults.low_pct),
            max_age_secs: self.seconds("max_age_secs")?,
            max_entry_bytes: self.bytes("max_entry_mib")?,
            tenant_max_bytes: self.bytes("tenant_max_mib")?,
            media_max_bytes: self.bytes("media_max_mib")?,
        };
        if layer.low_pct >= layer.high_pct || layer.high_pct >= 100 {
            return Err(format!(
                "{} requires 0 < low_pct < high_pct < 100",
                self.prefix
            ));
        }
        if [
            layer.max_entry_bytes,
            layer.tenant_max_bytes,
            layer.media_max_bytes,
        ]
        .into_iter()
        .flatten()
        .any(|cap| cap > layer.max_bytes)
        {
            return Err(format!("{} subcap exceeds max_mib", self.prefix));
        }
        self.finish()?;
        Ok(layer)
    }
}

fn load_cache(
    home: &Path,
    env: &dyn Fn(&str) -> Option<String>,
    file: Map<String, Value>,
    legacy: Option<u64>,
    notes: &mut Vec<String>,
) -> Result<CacheConfig, String> {
    let mut fields = Fields {
        prefix: "CACHE",
        file,
        env,
    };
    let defaults = CacheConfig::default();
    let layer_file = fields.file.remove("layers");
    let layers: Vec<String> = if let Some(s) = env("CACHE_LAYERS") {
        s.split(',').map(|l| l.trim().to_owned()).collect()
    } else if let Some(v) = layer_file {
        serde_json::from_value(v).map_err(|_| "invalid cache.layers")?
    } else {
        notes.push("WARNING: no cache.layers choice. Using RAM only. Set cache.layers explicitly before enabling plaintext disk storage.".into());
        vec!["ram".into()]
    };
    if layers.is_empty()
        || layers
            .iter()
            .enumerate()
            .any(|(i, l)| !matches!(l.as_str(), "disk" | "ram") || layers[..i].contains(l))
    {
        return Err("cache.layers must list ram or disk or both, without repeats".into());
    }
    if fields
        .get::<String>("on_disk_error")?
        .is_some_and(|v| v != "require_disk")
    {
        return Err(
            "cache.on_disk_error supports only require_disk. Volatile fallback is unavailable"
                .into(),
        );
    }
    let promote = fields.get("promote")?.unwrap_or(defaults.promote);
    let sweep_secs = fields.seconds("sweep_secs")?.unwrap_or(defaults.sweep_secs);
    let mut ram = fields.child("ram", "CACHE_RAM")?;
    let mut disk = fields.child("disk", "CACHE_DISK")?;
    fields.finish()?;
    let old_env = env("MEDIA_CAP_MB");
    let new_env = env("CACHE_RAM_MEDIA_MAX_MIB");
    if (old_env.is_some() && new_env.is_some())
        || (legacy.is_some() && ram.file.contains_key("media_max_mib"))
    {
        return Err(
            "use only one spelling of media_cap_mb and cache.ram.media_max_mib at each level"
                .into(),
        );
    }
    if new_env.is_none() && (old_env.is_some() || legacy.is_some()) {
        let value = match old_env {
            Some(s) => s.parse::<u64>().map_err(|_| "invalid MEDIA_CAP_MB")?,
            None => legacy.unwrap(),
        };
        ram.file.insert("media_max_mib".into(), value.into());
        if !layers.iter().any(|l| l == "ram") {
            notes.push("WARNING: disk-only mode ignores legacy MEDIA_CAP_MB / media_cap_mb".into())
        }
    }
    let raw = disk
        .get::<String>("path")?
        .unwrap_or_else(|| "cache".into());
    let disk_path = home::cache_path(home, &raw)?;
    let min_free_bytes = disk
        .bytes("min_free_mib")?
        .unwrap_or(defaults.min_free_bytes);
    let checkpoint_bytes = disk
        .bytes("checkpoint_mib")?
        .unwrap_or(defaults.checkpoint_bytes);
    let ram = ram.layer(defaults.ram)?;
    let disk = disk.layer(defaults.disk)?;
    // Reserve at least one additional MiB for a small turn and commit metadata.
    if disk.max_bytes <= checkpoint_bytes || disk.max_bytes.checked_add(min_free_bytes).is_none() {
        return Err(
            "invalid cache.disk budget: reserve space for checkpoint, commit and free bytes".into(),
        );
    }
    if layers.iter().any(|l| l == "disk") {
        notes.push(format!(
            "WARNING: plaintext session and media cache at {}",
            disk_path.display()
        ))
    }
    Ok(CacheConfig {
        home: home.to_owned(),
        layers,
        promote,
        sweep_secs,
        ram,
        disk,
        disk_path,
        min_free_bytes,
        checkpoint_bytes,
    })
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
    media_cap_mb: Option<u64>,
    #[serde(default)]
    cache: Map<String, Value>,
    upstream_idle_timeout_secs: Option<u64>,
    upstream_total_timeout_secs: Option<u64>,
    max_response_mb: Option<usize>,
    upstream_allow_private_hosts: Option<Vec<String>>,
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
    let cache = load_cache(home, env, file.cache, file.media_cap_mb, &mut notes)?;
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
        assert_eq!(cfg.cache.ram.media_max_bytes, Some(2 * MIB));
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
        assert_eq!(cfg.cache.ram.media_max_bytes, None);
        assert_eq!(cfg.upstream_idle_timeout, Duration::from_secs(300));
        assert_eq!(cfg.upstream_total_timeout, Duration::from_secs(15 * 60));
        assert_eq!(cfg.max_response_bytes, 64 * 1024 * 1024);
        assert!(cfg.upstream_allow_private_hosts.is_empty());
        let _ = std::fs::remove_dir_all(&home);
    }

    #[test]
    fn cache_rejects_invalid_input() {
        let home = test_home("invalid-cache");
        init_home(&home).unwrap();
        for bad in [
            r#"null"#,
            r#"{"layers":[]}"#,
            r#"{"layers":["ram","ram"]}"#,
            r#"{"layers":["file"]}"#,
            r#"{"bad":1}"#,
            r#"{"ram":{"path":"a"}}"#,
            r#"{"disk":{"low_pct":90}}"#,
            r#"{"ram":{"high_pct":100}}"#,
            r#"{"ram":{"max_mib":18446744073709551615}}"#,
            r#"{"sweep_secs":0}"#,
            r#"{"ram":{"max_sessions":0}}"#,
            r#"{"ram":{"tenant_max_mib":2049}}"#,
            r#"{"disk":{"path":"../escape"}}"#,
            r#"{"disk":{"max_mib":64}}"#,
            r#"{"on_disk_error":"allow_volatile"}"#,
            r#"{"promote":"false"}"#,
        ] {
            std::fs::write(home::config_path(&home), format!(r#"{{"cache":{bad}}}"#)).unwrap();
            assert!(load_config(&home, &no_env).is_err(), "{bad}");
        }
        std::fs::remove_dir_all(home).unwrap();
    }

    #[test]
    fn cache_upgrade_and_field_precedence() {
        let home = test_home("upgrade-cache");
        init_home(&home).unwrap();
        let fresh = load_config(&home, &no_env).unwrap().0.cache;
        assert_eq!(fresh.layers, ["ram", "disk"]);
        assert_eq!(fresh.disk_path, home.join("cache"));
        assert_eq!(fresh.ram.media_max_bytes, None);
        std::fs::remove_file(home::config_path(&home)).unwrap();
        init_home(&home).unwrap();
        assert_eq!(load_config(&home, &no_env).unwrap().0.cache.layers, ["ram"]);
        std::fs::write(
            home::config_path(&home),
            r#"{"media_cap_mb":3,"cache":{"ram":{"idle_secs":8},"disk":{"path":"data"}}}"#,
        )
        .unwrap();
        let legacy = load_config(&home, &no_env).unwrap().0.cache;
        assert_eq!(legacy.layers, ["ram"]);
        assert_eq!(legacy.ram.media_max_bytes, Some(3 * MIB));
        let env = |key: &str| {
            Some(
                match key {
                    "CACHE_LAYERS" => "disk,ram",
                    "CACHE_RAM_MEDIA_MAX_MIB" => "9",
                    "CACHE_PROMOTE" => "false",
                    _ => return None,
                }
                .to_string(),
            )
        };
        let cfg = load_config(&home, &env).unwrap().0.cache;
        assert_eq!(cfg.layers, ["disk", "ram"]);
        assert_eq!(cfg.ram.idle_secs, 8);
        assert_eq!(cfg.ram.media_max_bytes, Some(9 * MIB));
        assert_eq!(cfg.disk.media_max_bytes, None);
        assert_eq!(cfg.disk_path, home.join("data"));
        assert!(!cfg.promote);
        let both = |k: &str| env(k).or_else(|| (k == "MEDIA_CAP_MB").then(|| "1".into()));
        assert!(load_config(&home, &both).is_err());
        std::fs::write(
            home::config_path(&home),
            r#"{"media_cap_mb":3,"cache":{"ram":{"media_max_mib":5}}}"#,
        )
        .unwrap();
        assert!(load_config(&home, &no_env).is_err());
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
}
