//! A single worker owns both indexes and all retained payloads. Jobs never wait
//! for a provider. The last owner of a reservation releases its pins, even if
//! the client goes away while its commit is queued.
use crate::{
    config::{CacheConfig, LayerConfig},
    disk::Disk,
    prefix_hash, sha256_hex, Config,
};
use axum::{http::StatusCode, response::Response};
use base64::Engine;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    fs, io,
    sync::{mpsc, Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn pinned_replacement_is_atomic() {
        let mut layer = Layer::default();
        let mut limits = CacheConfig::default().ram;
        limits.max_sessions = 1;
        let a = key("tenant", "s", "a");
        let b = key("tenant", "s", "b");
        layer.insert(a.clone(), Meta::new(1, 1, 1, 60, &limits));
        let mut pins = HashMap::new();
        pins.insert(a.clone(), 1);
        assert!(matches!(
            layer.plan(&limits, &[(b.clone(), 1)], &pins),
            Err(Error::Capacity)
        ));
        assert!(layer.entries.contains_key(&a));
        assert!(layer
            .plan(&limits, &[(a.clone(), 2)], &pins)
            .unwrap()
            .is_empty());
        pins.clear();
        assert_eq!(layer.plan(&limits, &[(b, 1)], &pins).unwrap(), vec![a]);
    }
    #[test]
    fn exclusive_home_identity() {
        use std::os::unix::fs::DirBuilderExt;
        let home = crate::home::test_home("identity");
        fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&home)
            .unwrap();
        let mut cfg = CacheConfig {
            home: home.clone(),
            disk_path: home.join("cache"),
            layers: vec!["ram".into()],
            ..Default::default()
        };
        let first = store(&cfg).unwrap();
        assert!(store(&cfg).is_err());
        assert_eq!(fs::read_dir(&home).unwrap().count(), 0);
        drop(first);
        cfg.layers = vec!["disk".into()];
        let disk = store(&cfg).unwrap();
        cfg.layers = vec!["ram".into()];
        assert!(store(&cfg).is_err());
        drop(disk);
        let id = fs::read_to_string(home.join("cache.identity")).unwrap();
        drop(store(&cfg).unwrap());
        assert_eq!(
            fs::read_to_string(home.join("cache.identity")).unwrap(),
            format!("retired:{id}")
        );
        cfg.layers = vec!["disk".into()];
        assert!(store(&cfg).is_err());
        fs::remove_dir_all(home).unwrap();
    }
    #[test]
    fn absolute_age_does_not_slide() {
        let mut limit = CacheConfig::default().disk;
        limit.max_age_secs = Some(100);
        assert_eq!(Meta::new(1, 100, 180, 60, &limit).expiry, 200);
        assert_eq!(Meta::new(1, 100, 180, 5, &limit).expiry, 185);
    }
}
pub const CHARGE: u64 = 1024;
type Pins = HashMap<String, usize>;
type Shared = Arc<Mutex<Pins>>;
type Result<T> = std::result::Result<T, Error>;
#[derive(Debug)]
pub enum Error {
    Busy,
    Unavailable,
    Capacity,
}
impl Error {
    pub fn code(&self) -> &'static str {
        match self {
            Self::Busy => "turn_in_flight",
            Self::Capacity => "cache_capacity",
            Self::Unavailable => "cache_unavailable",
        }
    }
    pub fn response(&self) -> Response {
        crate::error_response(
            if matches!(self, Self::Capacity) {
                StatusCode::INSUFFICIENT_STORAGE
            } else {
                StatusCode::SERVICE_UNAVAILABLE
            },
            self.code(),
            "cache cannot serve this turn",
        )
    }
}
pub fn key(tenant: &str, kind: &str, id: &str) -> String {
    let scope = Sha256::digest(tenant.as_bytes());
    let mut h = Sha256::new();
    for v in [&scope[..], kind.as_bytes(), id.as_bytes()] {
        h.update((v.len() as u64).to_be_bytes());
        h.update(v);
    }
    format!(
        "{kind}:{}:{}",
        hex::encode(scope),
        hex::encode(h.finalize())
    )
}
#[derive(Serialize, Deserialize)]
pub struct Session {
    pub messages: Vec<Value>,
    pub prefix_hash: String,
    prefix_len: usize,
    canon: u32,
    revision: u64,
}
pub struct Guard {
    pins: Shared,
    keys: Vec<String>,
}
impl Drop for Guard {
    fn drop(&mut self) {
        let mut pins = self.pins.lock().unwrap();
        for k in &self.keys {
            let n = pins.get_mut(k).unwrap();
            *n -= 1;
            if *n == 0 {
                pins.remove(k);
            }
        }
    }
}
pub struct Turn {
    guard: Guard,
    pub session: Option<Session>,
    pub media: HashMap<String, String>,
    uploads: HashMap<String, Vec<u8>>,
    touches: Vec<(String, u64)>,
    ttl: [Duration; 2],
    revision: u64,
    resume: bool,
}
fn is_image(url: &[u8]) -> bool {
    url.get(..11)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"data:image/"))
}
#[derive(Clone, Copy)]
struct Meta {
    image: Option<bool>,
    prefix_len: Option<usize>,
    size: u64,
    born: u64,
    used: u64,
    expiry: u64,
    version: u64,
}
impl Meta {
    fn new(size: u64, born: u64, used: u64, ttl: u64, c: &LayerConfig) -> Self {
        let expiry = used
            .saturating_add(ttl.min(c.idle_secs))
            .min(born.saturating_add(c.max_age_secs.unwrap_or(u64::MAX)));
        Self {
            size,
            born,
            used,
            expiry,
            version: 0,
            image: None,
            prefix_len: None,
        }
    }
}
#[derive(Default)]
struct Layer {
    entries: HashMap<String, Meta>,
    expiry: BTreeSet<(u64, String)>,
    lru: BTreeSet<(u64, String)>,
    bytes: u64,
    media: u64,
    count: usize,
    tenants: HashMap<String, u64>,
}
impl Layer {
    fn remove(&mut self, k: &str) {
        if let Some(m) = self.entries.remove(k) {
            self.bytes -= m.size + CHARGE;
            if k.starts_with('m') {
                self.media -= m.size + CHARGE;
                self.count -= 1;
            }
            let t = &k[2..66];
            let n = self.tenants.get_mut(t).unwrap();
            *n -= m.size + CHARGE;
            if *n == 0 {
                self.tenants.remove(t);
            }
            self.expiry.remove(&(m.expiry, k.into()));
            self.lru.remove(&(m.used, k.into()));
        }
    }
    fn insert(&mut self, k: String, m: Meta) {
        self.remove(&k);
        self.bytes += m.size + CHARGE;
        if k.starts_with('m') {
            self.media += m.size + CHARGE;
            self.count += 1;
        }
        *self.tenants.entry(k[2..66].into()).or_default() += m.size + CHARGE;
        self.expiry.insert((m.expiry, k.clone()));
        self.lru.insert((m.used, k.clone()));
        self.entries.insert(k, m);
    }
    // Simulate replacements and eviction without changing any committed state.
    fn plan(&self, c: &LayerConfig, writes: &[(String, u64)], pins: &Pins) -> Result<Vec<String>> {
        let mut used = [
            self.bytes,
            self.media,
            self.count as u64,
            (self.entries.len() - self.count) as u64,
            0,
        ];
        let tenant = &writes[0].0[2..66];
        used[4] = *self.tenants.get(tenant).unwrap_or(&0);
        let costs = |k: &str, n: u64| {
            let b = n + CHARGE;
            let m = k.starts_with('m') as u64;
            [b, b * m, m, 1 - m, b * (&k[2..66] == tenant) as u64]
        };
        let mut skip: HashSet<&str> = HashSet::new();
        for (k, n) in writes {
            if *n > c.max_entry_bytes.unwrap_or(u64::MAX) {
                return Err(Error::Capacity);
            }
            skip.insert(k);
            if let Some(old) = self.entries.get(k) {
                for (u, v) in used.iter_mut().zip(costs(k, old.size)) {
                    *u -= v;
                }
            }
            for (u, v) in used.iter_mut().zip(costs(k, *n)) {
                *u = u.checked_add(v).ok_or(Error::Capacity)?;
            }
        }
        let mut victims = vec![];
        for (i, cap) in [
            (4, c.tenant_max_bytes),
            (1, c.media_max_bytes),
            (2, Some(c.max_media as u64)),
            (3, Some(c.max_sessions as u64)),
            (0, Some(c.max_bytes)),
        ] {
            let Some(cap) = cap else { continue };
            if (used[i] as u128) * 100 < cap as u128 * c.high_pct as u128 {
                continue;
            }
            let target = (cap as u128 * c.low_pct as u128 / 100) as u64;
            for (_, k) in &self.lru {
                if used[i] <= target {
                    break;
                }
                if skip.contains(k.as_str()) || pins.contains_key(k) {
                    continue;
                }
                let cost = costs(k, self.entries[k].size);
                if cost[i] == 0 {
                    continue;
                }
                for (u, v) in used.iter_mut().zip(cost) {
                    *u -= v;
                }
                victims.push(k.clone());
                skip.insert(k);
                if victims.len() >= 1024 {
                    break;
                }
            }
            if used[i] > cap {
                return Err(Error::Capacity);
            }
        }
        Ok(victims)
    }
}
fn epoch() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs()
}
fn store(c: &CacheConfig) -> io::Result<(Option<Disk>, Option<fs::File>)> {
    use std::io::Write;
    use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
    let enabled = c.layers.iter().any(|v| v == "disk");
    if !enabled && c.home.as_os_str().is_empty() {
        return Ok((None, None));
    }
    // Lock the directory itself. A rename replaces the marker inode, and a
    // fresh RAM-only home must not need a lock file.
    let home = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(&c.home)?;
    home.try_lock()?;
    let marker = c.home.join("cache.identity");
    let old = match fs::symlink_metadata(&marker) {
        Ok(m) => {
            if !m.is_file()
                || m.nlink() != 1
                || m.mode() & 0o7777 != 0o600
                || m.uid() != fs::metadata(&c.home)?.uid()
                || m.len() > 256
            {
                return Err(io::Error::other("unsafe identity"));
            }
            Some(fs::read_to_string(&marker)?)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => return Err(e),
    };
    let publish = |data: &str| -> io::Result<()> {
        let tmp = c.home.join(format!(".identity-{}", std::process::id()));
        let mut f = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp)?;
        f.write_all(data.as_bytes())?;
        crate::disk::sync_file(&f)?;
        fs::rename(tmp, &marker)?;
        crate::disk::sync_dir(&c.home)
    };
    if !enabled {
        if let Some(id) = old {
            if !id.starts_with("retired:") && !id.starts_with("resetting:") {
                publish(&format!("retired:{id}"))?;
            }
        }
        return Ok((None, Some(home)));
    }
    let path = sha256_hex(c.disk_path.as_os_str().as_encoded_bytes());
    if let Some(id) = &old {
        if !id.starts_with(&format!("{path}:")) || !c.disk_path.join("HEAD").is_file() {
            return Err(io::Error::other("missing store"));
        }
    }
    let expected = old
        .as_ref()
        .map(|id| {
            id.strip_prefix(&format!("{path}:"))
                .and_then(|n| n.parse::<u64>().ok())
                .ok_or_else(|| io::Error::other("invalid identity"))
        })
        .transpose()?;
    let disk = Disk::open_with_limits(
        &c.disk_path,
        c.disk.max_bytes,
        c.min_free_bytes,
        c.checkpoint_bytes,
        expected,
    )?;
    let identity = format!("{path}:{}", disk.generation());
    if let Some(id) = old {
        if identity != id {
            return Err(io::Error::other("wrong generation"));
        }
    } else {
        publish(&identity)?;
    }
    Ok((Some(disk), Some(home)))
}
#[derive(Default)]
struct Stats {
    hits: u64,
    misses: u64,
    reads: u64,
    promotions: u64,
    bypasses: u64,
    expiries: u64,
    evictions: u64,
    failures: u64,
    commits: u64,
    micros: u128,
}
struct State {
    _home_lock: Option<fs::File>,
    cfg: CacheConfig,
    disk: Option<Disk>,
    index: Layer,
    ram: Layer,
    data: HashMap<String, Vec<u8>>,
    pins: Shared,
    bad: bool,
    start: Instant,
    base: u64,
    stats: Stats,
    seq: u64,
}
impl State {
    fn now(&self) -> u64 {
        self.base
            .saturating_add(self.start.elapsed().as_secs())
            .max(epoch())
    }
    fn limits(&self) -> &LayerConfig {
        if self.disk.is_some() {
            &self.cfg.disk
        } else {
            &self.cfg.ram
        }
    }
    fn invalidate(&mut self, k: &str) {
        self.data.remove(k);
        self.ram.remove(k);
    }
    fn erase(&mut self, k: &str) {
        self.invalidate(k);
        self.index.remove(k);
    }
    fn sweep(&mut self) -> Result<()> {
        if self.bad {
            return Err(Error::Unavailable);
        }
        let now = self.now();
        let expired = |layer: &Layer| {
            let pins = self.pins.lock().unwrap();
            layer
                .expiry
                .iter()
                .take(256)
                .take_while(|(d, _)| *d <= now)
                .filter(|(_, k)| !pins.contains_key(k))
                .map(|(_, k)| k.clone())
                .collect::<Vec<_>>()
        };
        let local = expired(&self.ram);
        let dead = expired(&self.index);
        for k in local {
            self.invalidate(&k);
        }
        if !dead.is_empty() {
            if let Some(d) = &mut self.disk {
                if d.commit(vec![], vec![], dead.clone()).is_err() {
                    self.bad = true;
                    return Err(Error::Unavailable);
                }
            }
            self.stats.expiries += dead.len() as u64;
            for k in dead {
                self.erase(&k);
            }
        }
        Ok(())
    }
    fn warm(&mut self, k: String, data: Vec<u8>, ttl: u64, now: u64, promote: bool) {
        if !self.cfg.layers.iter().any(|l| l == "ram") {
            return;
        }
        let m = self.index.entries[&k];
        if self.disk.is_some() {
            let c = &self.cfg.ram;
            let mut hot = Meta::new(m.size, m.born, now, ttl, c);
            hot.expiry = hot.expiry.min(m.expiry);
            hot.version = m.version;
            let plan = self
                .ram
                .plan(c, &[(k.clone(), m.size)], &self.pins.lock().unwrap());
            let Ok(victims) = plan else {
                self.stats.bypasses += 1;
                self.invalidate(&k);
                return;
            };
            for v in victims {
                self.invalidate(&v);
            }
            self.ram.insert(k.clone(), hot);
        }
        if promote {
            self.stats.promotions += 1;
        }
        self.data.insert(k, data);
    }
    fn read(&mut self, k: &str) -> Result<Option<Vec<u8>>> {
        let now = self.now();
        let Some(m) = self
            .index
            .entries
            .get(k)
            .copied()
            .filter(|m| m.expiry > now)
        else {
            self.stats.misses += 1;
            return Ok(None);
        };
        self.stats.hits += 1;
        if self.cfg.layers[0] == "ram"
            && (self.disk.is_none()
                || self
                    .ram
                    .entries
                    .get(k)
                    .is_some_and(|r| r.expiry > now && r.version == m.version))
        {
            if let Some(v) = self.data.get(k) {
                return Ok(Some(v.clone()));
            }
        }
        self.stats.reads += 1;
        let bytes = self
            .disk
            .as_ref()
            .ok_or(Error::Unavailable)?
            .read(k)
            .map_err(|_| Error::Unavailable)?;
        if self.cfg.promote && self.cfg.layers.len() == 2 {
            self.warm(k.into(), bytes.clone(), m.expiry - now, now, true);
        }
        Ok(Some(bytes))
    }
    fn load(&mut self, mut t: Turn, refs: Vec<(String, String)>) -> Result<Turn> {
        self.sweep()?;
        let sid = &t.guard.keys[0];
        if t.resume {
            if let Some(data) = self.read(sid)? {
                let s: Session = serde_json::from_slice(&data).map_err(|_| Error::Unavailable)?;
                if s.canon != 1
                    || s.prefix_len != s.messages.len()
                    || s.prefix_hash != prefix_hash(&s.messages)
                {
                    return Err(Error::Unavailable);
                }
                self.index.entries.get_mut(sid).unwrap().prefix_len = Some(s.prefix_len);
                t.revision = s.revision;
                t.session = Some(s);
            }
        } else if !self.index.entries.contains_key(sid) {
            self.stats.misses += 1;
        }
        for (hash, k) in refs {
            let data = if let Some(v) = t.uploads.get(&k) {
                v.clone()
            } else if let Some(v) = self.read(&k)? {
                t.touches.push((k.clone(), self.index.entries[&k].version));
                v
            } else {
                continue;
            };
            let url = String::from_utf8(data).map_err(|_| Error::Unavailable)?;
            let raw = url
                .rsplit_once(";base64,")
                .and_then(|(_, b)| base64::engine::general_purpose::STANDARD.decode(b).ok())
                .ok_or(Error::Unavailable)?;
            if sha256_hex(&raw) != hash {
                return Err(Error::Unavailable);
            }
            if !t.uploads.contains_key(&k) {
                self.index.entries.get_mut(&k).unwrap().image = Some(is_image(url.as_bytes()));
            }
            t.media.insert(hash, url);
        }
        Ok(t)
    }
    fn commit(&mut self, mut t: Turn, session: Vec<u8>, prefix_len: usize) -> Result<bool> {
        self.sweep()?;
        let now = self.now();
        let sid = &t.guard.keys[0];
        let c = self.limits();
        let seq = self.seq.checked_add(1).ok_or(Error::Unavailable)?;
        t.uploads.insert(sid.clone(), session);
        let sizes = t
            .uploads
            .iter()
            .map(|(k, v)| (k.clone(), v.len() as u64))
            .collect::<Vec<_>>();
        let victims = self.index.plan(c, &sizes, &self.pins.lock().unwrap())?;
        let mut meta = HashMap::new();
        let mut touches = vec![];
        for (k, v) in &t.touches {
            let old = self.index.entries.get(k).ok_or(Error::Unavailable)?;
            if old.version != *v {
                return Err(Error::Unavailable);
            }
            let mut m = Meta::new(old.size, old.born, now, t.ttl[1].as_secs(), c);
            if m.expiry <= now {
                return Err(Error::Unavailable);
            }
            m.version = old.version;
            m.image = old.image;
            touches.push((k.clone(), m.expiry));
            meta.insert(k.clone(), m);
        }
        for (k, n) in sizes {
            let born = if k == *sid && t.resume {
                self.index.entries.get(&k).ok_or(Error::Unavailable)?.born
            } else {
                now
            };
            let mut m = Meta::new(
                n,
                born,
                now,
                t.ttl[k.starts_with('m') as usize].as_secs(),
                c,
            );
            m.version = seq;
            if k == *sid {
                m.prefix_len = Some(prefix_len);
            } else {
                m.image = Some(is_image(&t.uploads[&k]));
            }
            if m.expiry <= now {
                return Err(Error::Unavailable);
            }
            meta.insert(k, m);
        }
        if let Some(d) = &mut self.disk {
            let writes = t
                .uploads
                .iter()
                .map(|(k, data)| {
                    let m = meta[k];
                    (k.clone(), data.clone(), m.born, m.expiry)
                })
                .collect();
            if let Err(e) = d.commit(writes, touches, victims.clone()) {
                if e.kind() == io::ErrorKind::StorageFull {
                    return Err(Error::Capacity);
                }
                self.bad = true;
                return Err(Error::Unavailable);
            }
        }
        self.seq = seq;
        self.stats.evictions += victims.len() as u64;
        for v in victims {
            self.erase(&v);
        }
        for (k, m) in meta {
            self.index.insert(k.clone(), m);
            let data = t.uploads.remove(&k).or_else(|| self.data.remove(&k));
            if let Some(data) = data {
                self.invalidate(&k);
                self.warm(
                    k.clone(),
                    data,
                    t.ttl[k.starts_with('m') as usize].as_secs(),
                    now,
                    false,
                );
            }
        }
        Ok(self.disk.is_some())
    }
}
type Job = Box<dyn FnOnce(&mut State) + Send>;
pub struct Cache {
    tx: mpsc::SyncSender<Job>,
    pins: Shared,
}
impl Cache {
    pub fn open(config: &Config) -> io::Result<Self> {
        let cfg = config.cache.clone();
        let (disk, home_lock) = store(&cfg)?;
        let mut index = Layer::default();
        let base = epoch();
        if let Some(d) = &disk {
            for (k, n, b, end) in d.entries() {
                let used = d.last_use(&k);
                if used > base || b > base {
                    return Err(io::Error::other("clock rollback"));
                }
                let ttl = if k.starts_with('m') {
                    config.media_ttl
                } else {
                    config.session_ttl
                };
                let mut m = Meta::new(n, b, used, ttl.as_secs(), &cfg.disk);
                m.expiry = m.expiry.min(end);
                index.insert(k, m);
            }
        }
        let pins = Shared::default();
        let mut s = State {
            _home_lock: home_lock,
            cfg,
            disk,
            index,
            ram: Layer::default(),
            data: HashMap::new(),
            pins: pins.clone(),
            bad: false,
            start: Instant::now(),
            base,
            stats: Stats::default(),
            seq: 0,
        };
        let (tx, rx) = mpsc::sync_channel::<Job>(16);
        std::thread::Builder::new()
            .name("cache".into())
            .spawn(move || {
                let interval = Duration::from_secs(s.cfg.sweep_secs);
                let mut last = Instant::now();
                loop {
                    match rx.recv_timeout(interval.saturating_sub(last.elapsed())) {
                        Ok(job) => job(&mut s),
                        Err(mpsc::RecvTimeoutError::Disconnected) => break,
                        Err(_) => {}
                    }
                    if last.elapsed() >= interval {
                        let _ = s.sweep();
                        last = Instant::now();
                    }
                }
            })?;
        Ok(Self { tx, pins })
    }
    async fn run<T: Send + 'static>(
        &self,
        f: impl FnOnce(&mut State) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let (tx, rx) = tokio::sync::oneshot::channel();
        self.tx
            .try_send(Box::new(move |s| {
                let _ = tx.send(f(s));
            }))
            .map_err(|_| Error::Unavailable)?;
        rx.await.map_err(|_| Error::Unavailable)?
    }
    pub async fn committed_len(&self, tenant: &str, id: &str) -> Result<usize> {
        let sid = key(tenant, "s", id);
        self.run(move |s| {
            if s.bad {
                return Err(Error::Unavailable);
            }
            let Some(meta) = s.index.entries.get(&sid) else {
                return Ok(0);
            };
            if let Some(n) = meta.prefix_len {
                return Ok(n);
            }
            // A cold replacement can have an unloaded prior revision.
            let Some(data) = s.read(&sid)? else {
                return Ok(0);
            };
            let session: Session = serde_json::from_slice(&data).map_err(|_| Error::Unavailable)?;
            Ok(session.messages.len())
        })
        .await
    }
    pub fn reserve(&self, sid: String, mut keys: Vec<String>) -> Result<Guard> {
        let mut p = self.pins.lock().unwrap();
        if p.contains_key(&sid) {
            return Err(Error::Busy);
        }
        keys.insert(0, sid);
        for k in &keys {
            *p.entry(k.clone()).or_default() += 1;
        }
        Ok(Guard {
            keys,
            pins: self.pins.clone(),
        })
    }
    pub async fn begin(
        &self,
        tenant: &str,
        id: &str,
        resume: bool,
        refs: HashSet<String>,
        uploads: Vec<(String, String)>,
        ttl: [Duration; 2],
    ) -> Result<Turn> {
        let refs: Vec<_> = refs
            .into_iter()
            .map(|h| {
                let k = key(tenant, "m", &h);
                (h, k)
            })
            .collect();
        let uploads: HashMap<_, _> = uploads
            .into_iter()
            .map(|(h, u)| (key(tenant, "m", &h), u.into_bytes()))
            .collect();
        let guard = self.reserve(
            key(tenant, "s", id),
            refs.iter()
                .map(|(_, k)| k.clone())
                .chain(uploads.keys().cloned())
                .collect(),
        )?;
        let t = Turn {
            guard,
            session: None,
            uploads,
            media: HashMap::new(),
            ttl,
            revision: 0,
            resume,
            touches: vec![],
        };
        self.run(move |s| {
            let result = s.load(t, refs);
            if result.is_err() {
                s.bad = true;
            }
            result
        })
        .await
    }
    pub async fn preflight(&self, t: &Turn, full: &[Value]) -> Result<()> {
        let mut sizes = vec![(
            t.guard.keys[0].clone(),
            serde_json::to_vec(full).map_err(|_| Error::Capacity)?.len() as u64,
        )];
        sizes.extend(t.uploads.iter().map(|(k, v)| (k.clone(), v.len() as u64)));
        self.run(move |s| {
            if s.bad {
                return Err(Error::Unavailable);
            }
            s.index
                .plan(s.limits(), &sizes, &s.pins.lock().unwrap())
                .map(|_| ())
        })
        .await
    }
    pub async fn commit(&self, t: Turn, messages: Vec<Value>, prefix_hash: String) -> Result<bool> {
        self.run(move |s| {
            let start = Instant::now();
            let snapshot = Session {
                prefix_len: messages.len(),
                messages,
                prefix_hash,
                canon: 1,
                revision: t.revision.checked_add(1).ok_or(Error::Unavailable)?,
            };
            let data = serde_json::to_vec(&snapshot).map_err(|_| Error::Capacity)?;
            let result = s.commit(t, data, snapshot.prefix_len);
            s.stats.micros = start.elapsed().as_micros();
            if result.is_ok() {
                s.stats.commits += 1;
            } else {
                s.stats.failures += 1;
            }
            result
        })
        .await
    }
    pub async fn ready(&self) -> bool {
        tokio::time::timeout(Duration::from_secs(1), self.run(|s| Ok(!s.bad)))
            .await
            .is_ok_and(|r| r.unwrap_or(false))
    }
    pub async fn report(&self) -> String {
        self.run(|s| {
            let now=s.now();
            let (mut sessions,mut images,mut files,mut unknown,mut media_bytes)=(0usize,0usize,0usize,0usize,0u64);
            for (key,m) in &s.index.entries {
                if m.expiry<=now {continue;}
                if key.starts_with('s'){sessions+=1;continue;}
                media_bytes+=m.size;
                match m.image {Some(true)=>images+=1,Some(false)=>files+=1,None=>unknown+=1}
            }
            let media=images+files+unknown;
            let limit=s.limits();
            let cap=limit.media_max_bytes.unwrap_or(limit.max_bytes);
            let a=&s.stats;
            let ram=if s.disk.is_some(){s.ram.bytes}else{s.index.bytes};
            Ok(format!("sessions={sessions} media={media} images={images} files={files} unknown={unknown} media_bytes={media_bytes} media_cap_bytes={cap} ram_media_cap_bytes={} layers={} ready={} durable={} bytes={} cap_bytes={} ram_bytes={ram} hits={} misses={} evictions={} expiries={} disk_reads={} promotions={} bypasses={} commits={} failures={} last_commit_us={}",s.cfg.ram.media_max_bytes.unwrap_or(s.cfg.ram.max_bytes),s.cfg.layers.join(","),!s.bad,s.disk.is_some(),s.index.bytes,limit.max_bytes,a.hits,a.misses,a.evictions,a.expiries,a.reads,a.promotions,a.bypasses,a.commits,a.failures,a.micros))
        }).await.unwrap_or_else(|_|"ready=false".into())
    }
}
#[cfg(test)]
impl Cache {
    pub fn active(&self, k: &str) -> bool {
        self.pins.lock().unwrap().contains_key(k)
    }
    pub async fn session(&self, k: String) -> Option<Session> {
        self.run(move |s| Ok(s.data.get(&k).map(|v| serde_json::from_slice(v).unwrap())))
            .await
            .unwrap()
    }
    pub async fn contains(&self, k: String) -> bool {
        self.run(move |s| Ok(s.index.entries.contains_key(&k)))
            .await
            .unwrap()
    }
    pub async fn empty(&self) -> bool {
        self.run(|s| Ok(s.index.entries.is_empty() && s.pins.lock().unwrap().is_empty()))
            .await
            .unwrap()
    }
    pub async fn advance(&self, n: u64) {
        self.run(move |s| {
            s.base += n;
            Ok(())
        })
        .await
        .unwrap()
    }
    pub async fn seed(&self, k: String, v: String) {
        self.run(move |s| {
            let now = s.now();
            let m = Meta::new(v.len() as u64, now, now, 86400, s.limits());
            s.index.insert(k.clone(), m);
            s.data.insert(k, v.into_bytes());
            Ok(())
        })
        .await
        .unwrap()
    }
}
