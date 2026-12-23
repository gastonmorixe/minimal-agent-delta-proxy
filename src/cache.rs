//! The cache coordinator. A turn commits to RAM under a short lock, and one
//! disk thread brings the files to the state that RAM wants. No fault here can
//! fail a turn. The rule IDs are in `docs/HYBRID-CACHE.md`.
use crate::{
    config::{CacheConfig, Config},
    log,
    store::{Entry as FileEntry, Fault, Key, Kind, Space, Store, Times, Written},
};
use base64::{engine::general_purpose::STANDARD, Engine};
use bytes::Bytes;
use http_body::{Frame, SizeHint};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    fs, io,
    panic::{catch_unwind, AssertUnwindSafe},
    path::Path,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering::SeqCst},
        Arc, Condvar, Mutex, MutexGuard,
    },
    task::{Context, Poll},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::watch;

const fn time(real_ms: u64, test_ms: u64) -> Duration {
    Duration::from_millis(if cfg!(test) { test_ms } else { real_ms })
}
/// All disk waits of one turn together (T3).
const DISK_WAIT: Duration = Duration::from_secs(3);
const BUSY_WAIT: Duration = time(10_000, 1000);
/// One disk call above this time makes the store `hung` (T4).
const HUNG: Duration = time(10_000, 4000);
const TICK: Duration = time(1000, 20);
const SWEEP: Duration = Duration::from_secs(60);
const RETRY_MIN: Duration = time(5000, 100);
const RETRY_MAX: Duration = Duration::from_secs(300);
const RETRY_RESET: Duration = Duration::from_secs(15 * 60);
const FULL_CHECK: Duration = time(30_000, 100);
/// `full` ends at `min_free_mib` plus this, and `min_free_mib` can evict this
/// much in one hour (T5, C1).
const FREE_STEP: u64 = 256 << 20;
const BATCH: usize = 64;
/// The estimated memory of one message or image besides its bytes.
const OVERHEAD: u64 = 128;
/// The version of a file after a failed write: old, new or absent.
const UNKNOWN: u64 = u64::MAX;

pub type Id = [u8; 32];

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}
pub fn parse_id(hash: &str) -> Option<Id> {
    hex::decode(hash).ok()?.try_into().ok()
}

// ---- Messages and images ----

/// The base64 text, a newline and the media type, in one buffer. It is also
/// the payload of the image file.
pub struct Image {
    pub id: Id,
    data: Bytes,
    end: usize,
}
impl Image {
    /// `None` unless `b64` is exactly what an encoder writes: the decoder
    /// refuses missing padding, spaces and unused bits (S2).
    pub fn new(mut b64: String, media_type: &str) -> Option<Arc<Self>> {
        let id = Sha256::digest(STANDARD.decode(&b64).ok()?).into();
        let end = b64.len();
        b64.reserve_exact(1 + media_type.len());
        b64.push('\n');
        b64.push_str(media_type);
        let data = b64.into();
        Some(Arc::new(Self { id, data, end }))
    }
    fn load(id: Id, data: Bytes) -> Option<Arc<Self>> {
        std::str::from_utf8(&data).ok()?;
        let end = data.iter().position(|b| *b == b'\n')?;
        Some(Arc::new(Self { id, data, end }))
    }
    pub fn media_type(&self) -> &str {
        std::str::from_utf8(&self.data[self.end + 1..]).unwrap_or_default()
    }
}

/// The images that an `image_ref` can name, each with its default type (P1).
pub type Media = HashMap<Id, (String, Arc<Image>)>;

/// One message: its JSON text with the base64 data cut out, and the place of
/// each image. The places are not in the text, because client content can look
/// like a reference (S2).
pub struct Msg {
    text: Bytes,
    images: Vec<(usize, Arc<Image>)>,
}
pub type History = Vec<Arc<Msg>>;

/// Write JSON as `serde_json` does, with sorted keys. `special` can write a
/// value itself.
pub fn write_object(
    out: &mut Vec<u8>,
    map: &Map<String, Value>,
    mut special: impl FnMut(&mut Vec<u8>, &str, &Value) -> bool,
) {
    out.push(b'{');
    for (i, (k, v)) in map.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        write_json(out, k);
        out.push(b':');
        if !special(out, k, v) {
            write_json(out, v);
        }
    }
    out.push(b'}');
}
fn write_json(out: &mut Vec<u8>, v: &(impl serde::Serialize + ?Sized)) {
    serde_json::to_writer(out, v).expect("a Vec takes all JSON");
}

/// Reduce the URL of an image part to its exact prefix, and return the image.
fn cut_image(part: &mut Value, media: &Media) -> Result<Option<Arc<Image>>, String> {
    let word = |k: &str| part.get(k).and_then(Value::as_str);
    if word("type") == Some("image_ref") {
        let hash = word("sha256")
            .filter(|h| !h.is_empty())
            .ok_or("image_ref without sha256")?;
        let (kind, image) = parse_id(hash)
            .and_then(|id| media.get(&id))
            .ok_or_else(|| format!("media_missing: {hash}"))?;
        let kind = word("media_type").unwrap_or(kind);
        let mut url = json!({"url": format!("data:{kind};base64,")});
        if let Some(detail) = word("detail") {
            url["detail"] = json!(detail);
        }
        *part = json!({"type": "image_url", "image_url": url});
        return Ok(Some(image.clone()));
    }
    if word("type") != Some("image_url") {
        return Ok(None);
    }
    const MARK: &str = ";base64,";
    let Some(Value::String(url)) = part.pointer_mut("/image_url/url") else {
        return Ok(None);
    };
    let Some(at) = url.find(MARK).filter(|at| at + MARK.len() < url.len()) else {
        return Ok(None);
    };
    let kind = url[..at].strip_prefix("data:").unwrap_or_default();
    let image = Image::new(url[at + MARK.len()..].into(), kind);
    if image.is_some() {
        url.truncate(at + MARK.len());
    }
    Ok(image)
}

impl Msg {
    /// `intern` returns the copy of an image that RAM already holds.
    pub fn new(
        mut msg: Value,
        media: &Media,
        intern: &dyn Fn(Arc<Image>) -> Arc<Image>,
    ) -> Result<Arc<Self>, String> {
        let mut found = vec![];
        if let Some(parts) = msg.get_mut("content").and_then(Value::as_array_mut) {
            for part in parts {
                found.push(cut_image(part, media)?.map(intern));
            }
        }
        let (mut text, mut images) = (vec![], vec![]);
        match msg.as_object() {
            Some(map) if found.iter().any(Option::is_some) => {
                write_object(&mut text, map, |out, k, v| {
                    let (true, Some(parts)) = (k == "content", v.as_array()) else {
                        return false;
                    };
                    for (i, (part, image)) in parts.iter().zip(&found).enumerate() {
                        out.push(if i == 0 { b'[' } else { b',' });
                        match (image, part.as_object()) {
                            (Some(image), Some(part)) => {
                                images.push((write_image(out, part), image.clone()))
                            }
                            _ => write_json(out, part),
                        }
                    }
                    out.push(b']');
                    true
                })
            }
            _ => write_json(&mut text, &msg),
        }
        text.shrink_to_fit();
        let text = text.into();
        Ok(Arc::new(Self { text, images }))
    }
    /// The text with `image` in each image place. No copy of a buffer.
    fn pieces(&self, image: impl Fn(&Image) -> Bytes, f: &mut dyn FnMut(Bytes)) {
        let mut from = 0;
        for (at, img) in &self.images {
            f(self.text.slice(from..*at));
            f(image(img));
            from = *at;
        }
        f(self.text.slice(from..));
    }
}
/// Write an image part and return the place of its base64 data.
fn write_image(out: &mut Vec<u8>, part: &Map<String, Value>) -> usize {
    let mut at = 0;
    write_object(out, part, |out, k, v| {
        let (true, Some(image)) = (k == "image_url", v.as_object()) else {
            return false;
        };
        write_object(out, image, |out, k, v| {
            if k == "url" {
                write_json(out, v);
                at = out.len() - 1; // Before the closing quote.
            }
            k == "url"
        });
        true
    });
    at
}

/// A provider body that shares the buffers of the history (O5). It knows its
/// exact length, so the provider gets a `content-length`.
#[derive(Default)]
pub struct Body {
    list: VecDeque<Bytes>,
    small: Vec<u8>,
    pub len: usize,
}
impl Body {
    /// `head` and `tail` are the JSON before and after the messages.
    pub fn new(head: &[u8], history: &History, tail: &[u8]) -> Self {
        let mut out = Self::default();
        out.small.extend_from_slice(head);
        out.small.push(b'[');
        for (i, m) in history.iter().enumerate() {
            if i > 0 {
                out.small.push(b',');
            }
            m.pieces(|i| i.data.slice(..i.end), &mut |b| out.add(b));
        }
        out.small.push(b']');
        out.small.extend_from_slice(tail);
        out.cut();
        out
    }
    fn add(&mut self, b: Bytes) {
        const SHARE: usize = 16 << 10;
        if b.len() < SHARE {
            self.small.extend_from_slice(&b);
        }
        if b.len().max(self.small.len()) >= SHARE {
            self.cut();
        }
        if b.len() >= SHARE {
            self.len += b.len();
            self.list.push_back(b);
        }
    }
    fn cut(&mut self) {
        let small = std::mem::take(&mut self.small);
        self.len += small.len();
        self.list.extend((!small.is_empty()).then(|| small.into()));
    }
}
impl http_body::Body for Body {
    type Data = Bytes;
    type Error = std::convert::Infallible;
    fn poll_frame(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        let next = self.list.pop_front();
        self.len -= next.as_ref().map_or(0, Bytes::len);
        Poll::Ready(next.map(|b| Ok(Frame::data(b))))
    }
    fn is_end_stream(&self) -> bool {
        self.list.is_empty()
    }
    fn size_hint(&self) -> SizeHint {
        SizeHint::with_exact(self.len as u64)
    }
}
/// The memory of the message texts.
pub fn text_size(history: &History) -> u64 {
    history.iter().map(|m| m.text.len() as u64 + OVERHEAD).sum()
}

/// SHA-256 of the canonical JSON array of the messages, where the SHA-256 of
/// each image replaces its base64 data (P1). It grows with the history, so one
/// run over the stored part is enough for a turn (O5).
#[derive(Clone, Default)]
pub struct PrefixHash(Sha256, bool);
impl PrefixHash {
    pub fn add(&mut self, m: &Msg) {
        self.0.update(if self.1 { "," } else { "[" });
        self.1 = true;
        let h = &mut self.0;
        m.pieces(|i| hex::encode(i.id).into(), &mut |b| h.update(b));
    }
    pub fn hex(&self) -> String {
        let end = if self.1 { "]" } else { "[]" };
        hex::encode(self.0.clone().chain_update(end).finalize())
    }
}

type Index = Vec<(usize, Vec<(usize, String)>)>;
/// The session payload: one JSON line with the length and the images of each
/// message, then the texts.
fn encode(history: &History) -> Vec<u8> {
    let refs = |m: &Arc<Msg>| {
        m.images
            .iter()
            .map(|(at, i)| (*at, hex::encode(i.id)))
            .collect()
    };
    let index: Index = history.iter().map(|m| (m.text.len(), refs(m))).collect();
    let mut out = serde_json::to_vec(&index).expect("a Vec takes all JSON");
    out.reserve_exact(1 + history.iter().map(|m| m.text.len()).sum::<usize>());
    out.push(b'\n');
    history.iter().for_each(|m| out.extend_from_slice(&m.text));
    out
}
type Stored = (Bytes, Vec<(usize, Id)>);
fn decode(data: Bytes) -> Option<Vec<Stored>> {
    let mut at = data.iter().position(|b| *b == b'\n')?;
    let index: Index = serde_json::from_slice(&data[..at]).ok()?;
    at += 1;
    let mut out = vec![];
    for (len, refs) in index {
        let end = at.checked_add(len).filter(|end| *end <= data.len())?;
        let refs: Option<Vec<_>> = refs
            .iter()
            .map(|(p, id)| Some((*p, parse_id(id)?)))
            .collect();
        let refs = refs?;
        if !refs.is_sorted_by_key(|r| r.0) || refs.last().is_some_and(|r| r.0 > len) {
            return None;
        }
        out.push((data.slice(at..end), refs));
        at = end;
    }
    (at == data.len()).then_some(out)
}

// ---- The index and the RAM layer ----

#[derive(Clone)]
enum Data {
    Session(History),
    Image(Arc<Image>),
}
struct File {
    version: u64,
    ttl: u64,
    allocated: u64,
}
struct Entry {
    /// The RAM copy.
    data: Option<Data>,
    size: u64,
    version: u64,
    times: Times,
    file: Option<File>,
    /// Deleted, but the file is not gone yet.
    dead: bool,
    /// Set after a failed disk job of this key: the next try and its delay.
    retry: Option<(Instant, Duration)>,
}
impl Entry {
    fn new(version: u64, times: Times) -> Self {
        Self {
            data: None,
            size: 0,
            version,
            times,
            file: None,
            dead: false,
            retry: None,
        }
    }
    fn saved(&self) -> bool {
        self.file
            .as_ref()
            .is_some_and(|f| f.version == self.version && f.ttl >= self.times.ttl)
    }
    fn unsaved(&self) -> bool {
        !self.dead && self.data.is_some() && !self.saved()
    }
    fn expired(&self, now: u64) -> bool {
        self.times.last_use.saturating_add(self.times.ttl) <= now
    }
    /// A session in RAM or an active turn holds the same buffer.
    fn shared(&self) -> bool {
        matches!(&self.data, Some(Data::Image(i)) if Arc::strong_count(i) > 1)
    }
}

#[derive(Default)]
struct Stats {
    hits: u64,
    misses: u64,
    expiries: u64,
    evictions: u64,
    reads: u64,
    writes: u64,
    written: u64,
    failures: u64,
    panics: u64,
}
struct State {
    entries: HashMap<Key, Entry>,
    ram: u64,
    version: u64,
    disk: bool,
    max_ram: u64,
    /// The configured lifetimes of a session and of an image.
    ttl: [u64; 2],
    /// Disk jobs. They are only hints: `refill` finds all wanted work.
    live: VecDeque<Key>,
    idle: VecDeque<Key>,
    refill: bool,
    reads: Vec<Key>,
    /// Scans to do. A restart in the middle of a scan needs two.
    scans: u8,
    mid_scan: bool,
    fault: Option<&'static str>,
    /// The start of the current disk call.
    call: Option<Instant>,
    space: Space,
    stats: Stats,
    /// Tests move the clock.
    skew: u64,
    #[cfg(test)]
    panic_on_commit: bool,
}
impl State {
    fn now(&self) -> u64 {
        let t = SystemTime::now().duration_since(UNIX_EPOCH);
        t.unwrap_or_default().as_secs() + self.skew
    }
    fn next_version(&mut self) -> u64 {
        self.version += 1;
        self.version
    }
    fn set_data(&mut self, key: &Key, data: Option<Data>) {
        let Some(e) = self.entries.get_mut(key) else {
            return;
        };
        self.ram -= e.size;
        e.size = match &data {
            None => 0,
            Some(Data::Session(h)) => text_size(h) + OVERHEAD,
            Some(Data::Image(i)) => i.data.len() as u64 + OVERHEAD,
        };
        self.ram += e.size;
        e.data = data;
    }
    /// The entry is not wanted in any layer. It stays until its file is gone.
    fn kill(&mut self, key: &Key) {
        self.set_data(key, None);
        let unscanned = self.disk && self.scans > 0;
        if let Some(e) = self.entries.get_mut(key) {
            if e.file.is_none() && !unscanned {
                self.entries.remove(key);
            } else if !e.dead {
                (e.dead, e.retry) = (true, None);
                self.idle.push_back(*key);
            }
        }
    }
    /// Start again after a panic: the index comes back from the scan (T6).
    fn clear(&mut self) {
        self.entries.clear();
        self.ram = 0;
        (self.live, self.idle, self.reads) = Default::default();
        self.rescan();
    }
    fn rescan(&mut self) {
        self.scans = 1 + self.mid_scan as u8;
    }
    /// Keep an image for `ttl` from `last_use`. The content is the key, so an
    /// existing file stays valid.
    fn hold(&mut self, tenant: Id, image: &Arc<Image>, last_use: u64, ttl: u64) -> Key {
        let key = Key {
            tenant,
            kind: Kind::Image,
            id: image.id,
        };
        if !self.entries.get(&key).is_some_and(|e| e.data.is_some()) {
            let times = Times {
                created: last_use,
                last_use,
                ttl,
            };
            let version = self.next_version();
            let e = self
                .entries
                .entry(key)
                .or_insert(Entry::new(version, times));
            e.dead = false;
            self.set_data(&key, Some(Data::Image(image.clone())));
        }
        let e = self.entries.get_mut(&key).expect("just added");
        e.times.last_use = e.times.last_use.max(last_use);
        e.times.ttl = e.times.ttl.max(ttl);
        self.refill |= !e.saved();
        key
    }
    fn commit(&mut self, key: Key, history: History, uploads: &[Arc<Image>], ttl: [u64; 2]) -> u64 {
        #[cfg(test)]
        assert!(!std::mem::take(&mut self.panic_on_commit), "test");
        let now = self.now();
        for image in uploads {
            self.hold(key.tenant, image, now, ttl[1]);
        }
        for (_, image) in history.iter().flat_map(|m| &m.images) {
            self.hold(key.tenant, image, now, ttl[0].max(ttl[1]));
        }
        let version = self.next_version();
        let times = Times {
            created: now,
            last_use: now,
            ttl: ttl[0],
        };
        let e = self.entries.entry(key).or_insert(Entry::new(0, times));
        e.times = Times {
            created: e.times.created,
            ..times
        };
        (e.version, e.dead, e.retry) = (version, false, None);
        self.set_data(&key, Some(Data::Session(history)));
        if self.disk && !self.live.contains(&key) {
            self.live.push_back(key);
        }
        self.refill = true;
        version
    }
    /// The result of the save of one version, when it is known.
    fn durable(&self, key: &Key, version: u64) -> Option<bool> {
        match self.entries.get(key) {
            Some(e) if e.version == version && !e.dead => {
                e.saved().then_some(true).or(e.retry.map(|_| false))
            }
            _ => Some(false),
        }
    }
    /// How long a turn can wait for the disk now (T3).
    fn patience(&self, read: bool) -> Duration {
        if !self.disk || self.fault.is_some_and(|f| f != "full" || !read) {
            return Duration::ZERO;
        }
        DISK_WAIT.saturating_sub(self.call.map_or(Duration::ZERO, |c| c.elapsed()))
    }
    /// Ask the disk thread for an entry that RAM does not hold.
    fn request(&mut self, key: &Key) {
        let e = self.entries.get(key);
        if e.is_some_and(|e| e.expired(self.now())) {
            self.stats.expiries += 1;
            return self.kill(key);
        }
        let known = e.map_or(self.scans > 0, |e| !e.dead && e.data.is_none());
        if known && !self.patience(true).is_zero() && !self.reads.contains(key) {
            self.reads.push(*key);
        }
    }
    fn get(&mut self, key: &Key) -> Option<Data> {
        let data = self.entries.get(key).and_then(|e| e.data.clone());
        match data {
            Some(_) => self.stats.hits += 1,
            None => self.stats.misses += 1,
        }
        data
    }
    /// A file from the scan or a direct read. RAM always wins over it.
    fn found(&mut self, f: &FileEntry) {
        let ttl = match f.key.kind {
            Kind::Session => self.ttl[0],
            Kind::Image => self.ttl[0].max(self.ttl[1]),
        };
        let mut times = f.times;
        times.ttl = times.ttl.min(ttl);
        let now = self.now();
        let e = self.entries.entry(f.key).or_insert(Entry::new(0, times));
        e.file.get_or_insert(File {
            // The content of an image is its key. A session can be older.
            version: match e.data {
                Some(Data::Session(_)) => UNKNOWN,
                _ => e.version,
            },
            ttl: f.times.ttl,
            allocated: f.allocated,
        });
        if e.data.is_none() && !e.dead && e.expired(now) {
            self.stats.expiries += 1;
            self.kill(&f.key);
        }
    }
    fn expire(&mut self, active: &HashSet<Key>) {
        let now = self.now();
        let old = |(k, e): (&Key, &Entry)| {
            (!e.dead && e.expired(now) && !active.contains(k)).then_some(*k)
        };
        let keys: Vec<_> = self.entries.iter().filter_map(old).collect();
        self.stats.expiries += keys.len() as u64;
        keys.iter().for_each(|k| self.kill(k));
    }
    /// Entries for eviction: expired first, then least recently used. With the
    /// same time a session comes before its images (C1).
    fn victims(&self, active: &HashSet<Key>, usable: impl Fn(&Entry) -> bool) -> Vec<Key> {
        let now = self.now();
        let mut keys: Vec<_> = self
            .entries
            .iter()
            .filter(|(k, e)| !e.dead && !active.contains(k) && usable(e))
            .map(|(k, e)| {
                let unsaved = e.data.is_some() && !e.saved();
                (
                    (
                        !e.expired(now),
                        unsaved,
                        e.times.last_use,
                        k.kind,
                        e.version,
                    ),
                    *k,
                )
            })
            .collect();
        keys.sort_unstable();
        keys.into_iter().map(|(_, k)| k).collect()
    }
    /// Evict from RAM down to its limit, saved entries first.
    fn trim(&mut self, active: &HashSet<Key>) {
        let mut before = u64::MAX;
        // Images become free only after their sessions, so repeat.
        while self.ram > self.max_ram && self.ram < before {
            before = self.ram;
            for key in self.victims(active, |e| e.data.is_some()) {
                let e = &self.entries[&key];
                if self.ram <= self.max_ram {
                    break;
                }
                if e.shared() {
                    continue;
                }
                self.stats.evictions += 1;
                match e.saved() {
                    true => self.set_data(&key, None),
                    false => self.kill(&key),
                }
            }
        }
    }
    /// Find all wanted disk work, live turns first (T5).
    fn refill(&mut self, active: &HashSet<Key>) {
        if !self.refill || !self.live.is_empty() || !self.idle.is_empty() {
            return;
        }
        self.refill = false;
        let now = Instant::now();
        for (key, e) in &self.entries {
            if e.dead || e.unsaved() {
                self.refill = true;
                let due = e.retry.is_none_or(|(at, _)| at <= now);
                if due && (e.dead || self.fault.is_none()) {
                    match active.contains(key) {
                        true => self.live.push_back(*key),
                        false => self.idle.push_back(*key),
                    }
                }
            }
        }
    }
    fn unsaved(&self) -> (usize, u64) {
        let list = self.entries.iter().filter(|(_, e)| e.unsaved());
        list.fold((0, 0), |(n, bytes), (k, e)| {
            (n + (k.kind == Kind::Session) as usize, bytes + e.size)
        })
    }
    /// The first line is for `restart_safe` (O4).
    fn report(&self, turns: usize) -> String {
        let (sessions, bytes) = self.unsaved();
        let hung = self.call.is_some_and(|c| c.elapsed() > HUNG);
        let state = if hung { Some("hung") } else { self.fault };
        let reason = match state {
            _ if !self.disk => "ram_only",
            Some(f) if f != "full" || bytes > 0 => f,
            _ if bytes > 0 => "saving",
            _ if turns > 0 => "active_turns",
            _ => "none",
        };
        let safe = if reason == "none" { "yes" } else { "no" };
        let count = |kind| {
            let live = self
                .entries
                .iter()
                .filter(|(k, e)| k.kind == kind && !e.dead);
            live.count()
        };
        let s = &self.stats;
        format!(
            "restart_safe={safe} reason={reason} unsaved_sessions={sessions} unsaved_bytes={bytes} active_turns={turns}\n\
             disk={} scan={} sessions={} images={} ram_bytes={} ram_max_bytes={} disk_bytes={} disk_free_bytes={}\n\
             hits={} misses={} evictions={} expiries={} reads={} writes={} written_bytes={} failures={} panics={}",
            if self.disk { state.unwrap_or("ok") } else { "off" },
            if self.disk && self.scans > 0 { "running" } else { "done" },
            count(Kind::Session), count(Kind::Image), self.ram, self.max_ram,
            self.space.used, self.space.free, s.hits, s.misses, s.evictions, s.expiries,
            s.reads, s.writes, s.written, s.failures, s.panics,
        )
    }
}

// ---- The interface for turns ----

struct Shared {
    state: Mutex<State>,
    /// Sessions with an active turn. Lock it after `state`. It survives a
    /// panic in `state`.
    active: Mutex<HashSet<Key>>,
    /// Wakes the disk thread.
    wake: Condvar,
    /// Changes after each disk job and each end of a turn.
    tick: watch::Sender<()>,
    closed: AtomicBool,
    report: Mutex<String>,
}
impl Shared {
    /// Run a short job on the state. After a panic the state starts again
    /// empty, and the result is `None` (T6).
    fn with<T>(&self, f: impl FnOnce(&mut State) -> T) -> Option<T> {
        let mut s = lock(&self.state);
        let out = catch_unwind(AssertUnwindSafe(|| f(&mut s)));
        if out.is_err() {
            s.stats.panics += 1;
            s.clear();
            log("cache panic: RAM cleared");
        }
        out.ok()
    }
    fn sweep(&self) {
        self.with(|s| {
            let active = lock(&self.active);
            s.expire(&active);
            s.trim(&active);
        });
        self.wake.notify_all();
    }
}

struct Guard(Arc<Shared>, Key);
impl Drop for Guard {
    fn drop(&mut self) {
        lock(&self.0.active).remove(&self.1);
        self.0.tick.send_replace(());
    }
}
/// What one turn owns. No cache fault can take it away.
pub struct Turn {
    /// `None`: another turn holds the session, so store nothing (P6).
    guard: Option<Guard>,
    pub history: Option<History>,
    pub media: Media,
    key: Key,
    ttl: [u64; 2],
    left: Duration,
}

/// Runs on the disk thread, so it can use the disk. `None`: RAM only.
pub type Open = Box<dyn FnOnce() -> Option<Box<dyn Store>> + Send>;

pub struct Cache(Arc<Shared>);
impl Drop for Cache {
    fn drop(&mut self) {
        self.0.closed.store(true, SeqCst);
        self.0.wake.notify_all();
    }
}
impl Cache {
    /// Start the threads and return at once. The disk thread opens the store
    /// and scans it (O1).
    pub fn start(cfg: &Config, open: Open) -> io::Result<Self> {
        let state = State {
            entries: HashMap::new(),
            ram: 0,
            version: 0,
            disk: cfg.cache.layers.iter().any(|l| l == "disk"),
            max_ram: cfg.cache.ram.max_bytes,
            ttl: [cfg.session_ttl.as_secs(), cfg.media_ttl.as_secs()],
            live: VecDeque::new(),
            idle: VecDeque::new(),
            refill: false,
            reads: vec![],
            scans: 1,
            mid_scan: false,
            fault: None,
            call: None,
            space: Space::default(),
            stats: Stats::default(),
            skew: 0,
            #[cfg(test)]
            panic_on_commit: false,
        };
        let shared = Arc::new(Shared {
            state: Mutex::new(state),
            active: Mutex::default(),
            wake: Condvar::new(),
            tick: watch::Sender::new(()),
            closed: AtomicBool::new(false),
            report: Mutex::default(),
        });
        let (shared2, cache) = (shared.clone(), cfg.cache.clone());
        let thread = std::thread::Builder::new().name("disk".into());
        thread.spawn(move || {
            shared2.with(|s| s.call = Some(Instant::now()));
            let store = catch_unwind(AssertUnwindSafe(open));
            shared2.with(|s| {
                s.call = None;
                s.fault = store.is_err().then_some("io_error");
            });
            if let Ok(Some(store)) = store {
                Disk::new(shared2, store, &cache).run();
            }
        })?;
        // Not on the disk thread: a hung disk must not keep expired plaintext.
        let weak = Arc::downgrade(&shared);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(SWEEP).await;
                let Some(shared) = weak.upgrade() else { break };
                shared.sweep();
            }
        });
        Ok(Self(shared))
    }

    /// Poll the state until it has an answer or the turn cannot wait longer.
    async fn wait<T>(
        &self,
        left: &mut Duration,
        read: bool,
        poll: impl Fn(&State) -> Option<T>,
    ) -> Option<T> {
        let start = Instant::now();
        let mut tick = self.0.tick.subscribe();
        self.0.wake.notify_all();
        let out = loop {
            tick.borrow_and_update();
            let Some((out, patience)) = self.0.with(|s| (poll(s), s.patience(read))) else {
                break None;
            };
            let time = patience.min(left.saturating_sub(start.elapsed()));
            if out.is_some() || time.is_zero() {
                break out;
            }
            let _ = tokio::time::timeout(time, tick.changed()).await;
        };
        *left = left.saturating_sub(start.elapsed());
        out
    }

    async fn reserve(&self, key: Key) -> Option<Guard> {
        let end = tokio::time::Instant::now() + BUSY_WAIT;
        let mut tick = self.0.tick.subscribe();
        loop {
            tick.borrow_and_update();
            if lock(&self.0.active).insert(key) {
                return Some(Guard(self.0.clone(), key));
            }
            if tokio::time::timeout_at(end, tick.changed()).await.is_err() {
                return None;
            }
        }
    }

    /// Reserve the session and load what the turn needs. What is absent or
    /// late is a miss.
    pub async fn begin(
        &self,
        tenant: &str,
        session: &str,
        resume: bool,
        refs: HashSet<Id>,
        ttl: [Duration; 2],
    ) -> Turn {
        let key = key(tenant, Kind::Session, session.as_bytes());
        let mut turn = Turn {
            guard: self.reserve(key).await,
            history: None,
            media: Media::new(),
            key,
            ttl: ttl.map(|t| t.as_secs()),
            left: DISK_WAIT,
        };
        let image = |id| Key {
            kind: Kind::Image,
            id,
            ..key
        };
        let keys: Vec<_> = refs
            .into_iter()
            .map(image)
            .chain(resume.then_some(key))
            .collect();
        self.0.with(|s| keys.iter().for_each(|k| s.request(k)));
        let loaded = |s: &State| (!keys.iter().any(|k| s.reads.contains(k))).then_some(());
        self.wait(&mut turn.left, true, loaded).await;
        self.0.with(|s| {
            for data in keys.iter().filter_map(|k| s.get(k)) {
                match data {
                    Data::Session(h) => turn.history = Some(h),
                    Data::Image(i) => {
                        turn.media.insert(i.id, (i.media_type().into(), i));
                    }
                }
            }
        });
        turn
    }

    /// The buffer that RAM already holds for this image, or `image` (S2).
    pub fn intern(&self, turn: &Turn, image: Arc<Image>) -> Arc<Image> {
        let key = Key {
            kind: Kind::Image,
            id: image.id,
            ..turn.key
        };
        let held = self.0.with(|s| match s.entries.get(&key)?.data.as_ref()? {
            Data::Image(i) => Some(i.clone()),
            Data::Session(_) => None,
        });
        held.flatten().unwrap_or(image)
    }

    /// Store a complete turn. The result is (stored, durable).
    pub async fn commit(
        &self,
        mut turn: Turn,
        history: History,
        uploads: Vec<Arc<Image>>,
    ) -> (bool, bool) {
        let Some(guard) = turn.guard.take() else {
            return (false, false);
        };
        let key = turn.key;
        let Some(version) = self.0.with(|s| s.commit(key, history, &uploads, turn.ttl)) else {
            return (false, false);
        };
        drop((uploads, turn.media, turn.history));
        let durable = self
            .wait(&mut turn.left, false, |s| s.durable(&key, version))
            .await
            .unwrap_or(false);
        // The own entry stays protected until its save, then the limit counts.
        drop(guard);
        let stored = self.0.with(|s| {
            s.trim(&lock(&self.0.active));
            // Another turn can already have replaced this version.
            s.entries
                .get(&key)
                .is_some_and(|e| e.version >= version && !e.dead)
        });
        let stored = stored.unwrap_or(false);
        (stored, stored && durable)
    }

    /// Never waits for the state: a busy lock gives the last snapshot (O4).
    pub fn report(&self, turns: usize) -> String {
        let mut last = lock(&self.0.report);
        if let Ok(s) = self.0.state.try_lock() {
            *last = s.report(turns);
        }
        last.clone()
    }

    /// Wait for the end of all turns and saves. Returns what is not on disk (O2).
    pub async fn flush(&self, limit: Duration) -> (usize, u64) {
        let end = Instant::now() + limit;
        self.0.with(|s| {
            s.entries.values_mut().for_each(|e| e.retry = None);
            s.refill = true;
        });
        loop {
            self.0.wake.notify_all();
            let (left, disk) = self.0.with(|s| (s.unsaved(), s.disk)).unwrap_or_default();
            let done = !disk || left.1 == 0 && lock(&self.0.active).is_empty();
            if done || Instant::now() >= end {
                return left;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}
/// Read the state in tests.
#[cfg(test)]
impl Cache {
    pub fn active(&self, k: &Key) -> bool {
        lock(&self.0.active).contains(k)
    }
    pub fn contains(&self, k: &Key) -> bool {
        lock(&self.0.state).entries.get(k).is_some_and(|e| !e.dead)
    }
    pub fn empty(&self) -> bool {
        lock(&self.0.state).entries.is_empty() && lock(&self.0.active).is_empty()
    }
    pub fn messages(&self, k: &Key) -> Option<Vec<Value>> {
        let s = lock(&self.0.state);
        let Some(Data::Session(h)) = &s.entries.get(k)?.data else {
            return None;
        };
        let parts: Vec<_> = Body::new(b"", h, b"").list.into();
        Some(serde_json::from_slice(&parts.concat()).unwrap())
    }
    /// Move the clock and sweep.
    pub fn advance(&self, secs: u64) {
        lock(&self.0.state).skew += secs;
        self.0.sweep();
    }
    /// All wanted disk work is done.
    pub fn settled(&self) -> bool {
        let s = lock(&self.0.state);
        s.call.is_none() && s.fault.is_none() && !s.entries.values().any(|e| e.dead || e.unsaved())
    }
    pub fn panic_on_commit(&self) {
        lock(&self.0.state).panic_on_commit = true;
    }
    /// Forget the RAM copy of all saved entries.
    pub fn forget(&self) {
        self.0.with(|s| {
            let keys: Vec<_> = s
                .entries
                .iter()
                .filter(|(_, e)| e.saved())
                .map(|(k, _)| *k)
                .collect();
            keys.iter().for_each(|k| s.set_data(k, None));
        });
    }
}

pub fn key(tenant: &str, kind: Kind, id: &[u8]) -> Key {
    Key {
        tenant: Sha256::digest(tenant).into(),
        kind,
        id: Sha256::digest(id).into(),
    }
}

/// Only one process can use a home. Wait for the old one to stop (O1).
pub fn lock_home(home: &Path, limit: Duration) -> io::Result<fs::File> {
    use std::os::unix::fs::OpenOptionsExt;
    // Lock the directory itself: a rename replaces the inode of a file in it.
    let dir = fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(home)?;
    let end = Instant::now() + limit;
    loop {
        match dir.try_lock() {
            Ok(()) => return Ok(dir),
            Err(fs::TryLockError::WouldBlock) if Instant::now() < end => {
                std::thread::sleep(Duration::from_millis(100))
            }
            Err(e) => return Err(e.into()),
        }
    }
}

// ---- The disk thread ----

struct Disk {
    shared: Arc<Shared>,
    store: Box<dyn Store>,
    max: u64,
    min_free: u64,
    /// Probe before the next job.
    check: bool,
    /// The keys of the current call and of the current job, for T6.
    current: Option<Key>,
    job: Option<Key>,
    next_probe: Instant,
    delay: Duration,
    ok_since: Instant,
    /// Bytes that `min_free_mib` evicted since this time.
    hour: (Instant, u64),
}
fn word(f: Fault) -> &'static str {
    match f {
        Fault::Full => "full",
        Fault::Io => "io_error",
        Fault::Missing => "missing",
        Fault::Locked => "locked",
        Fault::Foreign => "foreign",
    }
}
impl Disk {
    fn new(shared: Arc<Shared>, store: Box<dyn Store>, cfg: &CacheConfig) -> Self {
        Self {
            shared,
            store,
            max: cfg.disk.max_bytes,
            min_free: cfg.min_free_bytes,
            check: true,
            current: None,
            job: None,
            next_probe: Instant::now(),
            delay: RETRY_MIN,
            ok_since: Instant::now(),
            hour: (Instant::now(), 0),
        }
    }
    fn run(&mut self) {
        while !self.shared.closed.load(SeqCst) {
            if catch_unwind(AssertUnwindSafe(|| self.step())).is_err() {
                log("disk job panic: key dropped");
                let (key, job) = (self.current.take(), self.job.take());
                self.with(|s| {
                    s.stats.panics += 1;
                    s.call = None;
                    s.reads.clear();
                    key.iter().for_each(|k| s.kill(k));
                });
                job.into_iter().for_each(|k| self.back_off(&k));
                if key.is_none() {
                    self.degrade("io_error"); // The probe or the scan failed.
                }
                self.check = key.is_some();
                self.shared.tick.send_replace(());
            }
        }
    }
    fn with<T: Default>(&self, f: impl FnOnce(&mut State) -> T) -> T {
        self.shared.with(f).unwrap_or_default()
    }
    fn fault(&self) -> Option<&'static str> {
        self.with(|s| s.fault)
    }
    /// All engine calls go through here, so that a turn can see a slow one.
    fn call<T>(
        &mut self,
        key: Option<Key>,
        f: impl FnOnce(&mut dyn Store) -> Result<T, Fault>,
    ) -> Result<T, Fault> {
        let start = Instant::now();
        self.current = key;
        self.with(|s| s.call = Some(start));
        let out = f(&mut *self.store);
        self.with(|s| s.call = None);
        self.current = None;
        if start.elapsed() > HUNG {
            self.degrade("hung");
        }
        out
    }
    fn degrade(&mut self, reason: &'static str) {
        if self.fault().is_none() {
            log(&format!("cache disk degraded: {reason}"));
            if self.ok_since.elapsed() > RETRY_RESET {
                self.delay = RETRY_MIN;
            }
        }
        self.with(|s| {
            s.fault = Some(reason);
            s.live.clear();
            s.refill = true;
            if reason != "full" {
                s.reads.clear();
            }
        });
        let wait = if reason == "full" {
            FULL_CHECK
        } else {
            self.delay
        };
        self.next_probe = Instant::now() + wait;
        if reason != "full" {
            self.delay = (self.delay * 2).min(RETRY_MAX);
        }
        self.shared.tick.send_replace(());
    }
    /// Probe the store when it is time, and leave the degraded state (T5).
    fn recover(&mut self) {
        let old = self.fault();
        if !std::mem::take(&mut self.check) && (old.is_none() || Instant::now() < self.next_probe) {
            return;
        }
        let min = self.min_free.saturating_add(FREE_STEP);
        let ready = match old {
            Some("full") => self
                .call(None, |s| s.space())
                .and_then(|s| match s.free >= min {
                    true => Ok(()),
                    false => Err(Fault::Full),
                }),
            _ => Ok(()),
        };
        match ready.and_then(|()| self.call(None, |s| s.probe())) {
            Err(f) => self.degrade(word(f)),
            Ok(()) if old.is_none() => {}
            Ok(()) => {
                log("cache disk ok");
                self.ok_since = Instant::now();
                let other = matches!(old, Some("missing" | "locked" | "foreign"));
                self.with(|s| {
                    s.fault = None;
                    s.refill = true;
                    s.entries.values_mut().for_each(|e| e.retry = None);
                    if other {
                        // Possibly not the same files: RAM writes all again.
                        s.entries.retain(|_, e| e.dead || e.data.is_some());
                        for e in s.entries.values_mut().filter(|e| !e.dead) {
                            e.file = None;
                        }
                        s.rescan();
                    }
                });
            }
        }
    }
    fn back_off(&mut self, key: &Key) {
        self.with(|s| {
            s.refill = true;
            if let Some(e) = s.entries.get_mut(key) {
                let delay = e.retry.map_or(RETRY_MIN, |(_, d)| (d * 2).min(RETRY_MAX));
                e.retry = Some((Instant::now() + delay, delay));
            }
        });
    }
    /// If the probe passes, only this key has the fault (T4).
    fn failed(&mut self, key: &Key, f: Fault) {
        self.with(|s| s.stats.failures += 1);
        self.back_off(key);
        if self.fault().is_none() {
            let store = match f {
                Fault::Full | Fault::Io => self.call(None, |s| s.probe()),
                _ => Err(f),
            };
            if let Err(f) = store {
                self.degrade(word(f));
            }
        }
    }

    fn step(&mut self) {
        self.recover();
        self.serve_reads();
        let mut busy = self.scan();
        // One of each, so that no kind of work can stop the other.
        for live in [true, false] {
            let shared = self.shared.clone();
            let key = self.with(|s| {
                s.refill(&lock(&shared.active));
                if live { &mut s.live } else { &mut s.idle }.pop_front()
            });
            if let Some(key) = key {
                busy = true;
                self.job = Some(key);
                if let Err(f) = self.run_job(&key) {
                    self.failed(&key, f);
                }
                self.job = None;
                self.shared.tick.send_replace(());
            }
        }
        let s = lock(&self.shared.state);
        let idle = s.live.is_empty() && s.idle.is_empty() && s.reads.is_empty();
        if !busy && idle && !self.shared.closed.load(SeqCst) {
            drop(self.shared.wake.wait_timeout(s, TICK));
        }
    }
    fn run_job(&mut self, key: &Key) -> Result<(), Fault> {
        type Save = (Data, u64, Times);
        let (dead, save): (bool, Option<Save>) = self.with(|s| match s.entries.get(key) {
            Some(e) if e.dead => (true, None),
            Some(e) if e.unsaved() => (false, e.data.clone().map(|d| (d, e.version, e.times))),
            _ => (false, None),
        });
        if dead {
            self.delete(key)?;
        }
        match save {
            Some((data, version, times)) if self.fault().is_none() => {
                let payload = match data {
                    Data::Image(i) => i.data.clone(),
                    Data::Session(h) => {
                        self.save_images(key.tenant, &h, times)?;
                        encode(&h).into()
                    }
                };
                self.write(key, version, times, &payload).map(|_| ())
            }
            _ => Ok(()),
        }
    }
    fn delete(&mut self, key: &Key) -> Result<(), Fault> {
        self.call(Some(*key), |s| s.delete(key))?;
        self.with(|s| {
            s.refill = true;
            if let Some(e) = s.entries.get_mut(key) {
                e.file = None;
                if e.dead {
                    s.entries.remove(key);
                }
            }
        });
        Ok(())
    }
    /// A session is durable only with all its images, so they go first (S2).
    fn save_images(&mut self, tenant: Id, history: &History, t: Times) -> Result<(), Fault> {
        let mut seen = HashSet::new();
        for (_, image) in history.iter().flat_map(|m| &m.images) {
            if !seen.insert(image.id) {
                continue;
            }
            let held = self.shared.with(|s| {
                let key = s.hold(tenant, image, t.last_use, t.ttl);
                let e = &s.entries[&key];
                (key, e.version, e.times, e.saved())
            });
            let (key, version, times, saved) = held.ok_or(Fault::Io)?;
            let fresh = saved && self.call(Some(key), |s| s.touch(&key, times.last_use))?;
            if !fresh && !self.write(&key, version, times, &image.data)? {
                return Err(Fault::Io);
            }
            self.serve_reads();
        }
        Ok(())
    }
    /// False: a newer state replaced this version during the write (T2).
    fn write(&mut self, key: &Key, version: u64, t: Times, data: &[u8]) -> Result<bool, Fault> {
        self.make_room(data.len() as u64)?;
        let shared = self.shared.clone();
        let wanted = || {
            let same = |s: &mut State| {
                s.entries
                    .get(key)
                    .is_some_and(|e| !e.dead && e.version == version)
            };
            shared.with(same).unwrap_or(false)
        };
        let out = self.call(Some(*key), |s| s.write(key, t, data, &wanted));
        let (file, allocated) = match out {
            Ok(Written::Dropped) => return Ok(false),
            Ok(Written::Saved { allocated }) => (version, allocated),
            Err(_) => (UNKNOWN, data.len() as u64),
        };
        self.with(|s| {
            s.refill = true;
            if out.is_ok() {
                s.stats.writes += 1;
                s.stats.written += data.len() as u64;
            }
            // No entry: it expired or was evicted after the rename.
            let e = s.entries.entry(*key).or_insert(Entry {
                dead: true,
                ..Entry::new(version, t)
            });
            e.file = Some(File {
                version: file,
                ttl: t.ttl,
                allocated,
            });
            if e.version == version && out.is_ok() {
                e.retry = None;
            }
        });
        out.map(|_| true)
    }
    /// Evict for a file of `need` bytes. `Full`: it does not fit (C1).
    fn make_room(&mut self, need: u64) -> Result<(), Fault> {
        if need > self.max {
            return Err(Fault::Full);
        }
        let (mut last, mut stale) = (None, 0);
        loop {
            let space = self.call(None, |s| s.space())?;
            let scanned = self.with(|s| {
                s.space = space;
                s.scans == 0
            });
            let over = match scanned {
                true => (space.used + need).saturating_sub(self.max),
                false => 0,
            };
            let short = (self.min_free + need).saturating_sub(space.free);
            if over == 0 && short == 0 {
                return Ok(());
            }
            if short > 0 {
                if self.hour.0.elapsed() > Duration::from_secs(3600) {
                    self.hour = (Instant::now(), 0);
                }
                stale += last.is_some_and(|free| space.free <= free) as u32;
                last = Some(space.free);
                if stale == 2 || self.hour.1 >= FREE_STEP {
                    self.degrade("full");
                    return Err(Fault::Full);
                }
            }
            let (shared, job) = (self.shared.clone(), self.job);
            let keys = self.with(|s| {
                let mut keys =
                    s.victims(&lock(&shared.active), |e| e.file.is_some() && !e.shared());
                let mut size = 0;
                keys.retain(|k| {
                    let more = Some(*k) != job && size < over.max(short);
                    size += if more {
                        s.entries[k].file.as_ref().map_or(0, |f| f.allocated)
                    } else {
                        0
                    };
                    more
                });
                keys.truncate(BATCH);
                s.stats.evictions += keys.len() as u64;
                keys.iter().for_each(|k| s.kill(k));
                keys
            });
            if keys.is_empty() {
                if short > 0 {
                    self.degrade("full");
                }
                return Err(Fault::Full);
            }
            for key in &keys {
                self.delete(key)?;
            }
            if short > 0 {
                let now = self.call(None, |s| s.space())?;
                self.hour.1 += space.used.saturating_sub(now.used);
            }
        }
    }

    /// One batch of the scan. True: more work can follow.
    fn scan(&mut self) -> bool {
        let work = self.with(|s| {
            let on = s.scans > 0 && s.fault.is_none_or(|f| f == "full");
            s.mid_scan |= on;
            on.then(|| (s.now(), s.ttl[0].max(s.ttl[1])))
        });
        let Some((now, max_ttl)) = work else {
            return false;
        };
        match self.call(None, |s| s.scan(now, max_ttl)) {
            Ok((files, done)) => {
                let last = self.with(|s| {
                    s.refill = true;
                    files.iter().for_each(|f| s.found(f));
                    if done {
                        s.mid_scan = false;
                        s.scans -= 1;
                    }
                    s.scans == 0
                });
                if last {
                    let _ = self.make_room(0);
                }
            }
            Err(f) => {
                self.with(|s| s.rescan());
                self.degrade(word(f));
            }
        }
        true
    }

    fn serve_reads(&mut self) {
        while let Some(key) = self.with(|s| s.reads.first().copied()) {
            // An I/O fault is a miss that deletes nothing (S4).
            if let Err(f) = self.load(&key) {
                self.with(|s| s.stats.failures += 1);
                let store = match f {
                    Fault::Full | Fault::Io => self.call(None, |s| s.probe()),
                    _ => Err(f),
                };
                if let Err(f) = store {
                    self.degrade(word(f));
                }
            }
            self.with(|s| s.reads.retain(|k| *k != key));
            self.shared.tick.send_replace(());
        }
    }
    fn read(&mut self, key: &Key) -> Result<Option<Bytes>, Fault> {
        let file = self.call(Some(*key), |s| s.read(key))?;
        Ok(self.with(|s| {
            s.stats.reads += 1;
            let Some((entry, data)) = file else {
                // Absent or bad. A newer RAM copy writes it again.
                if let Some(e) = s.entries.get_mut(key) {
                    e.file = None;
                    s.refill = true;
                    if e.data.is_none() {
                        s.entries.remove(key);
                    }
                }
                return None;
            };
            s.found(&entry);
            let live = s.entries.get(key).is_some_and(|e| !e.dead);
            live.then(|| data.into())
        }))
    }
    fn load(&mut self, key: &Key) -> Result<(), Fault> {
        let Some(bytes) = self.read(key)? else {
            return Ok(());
        };
        let data = match key.kind {
            Kind::Image => Image::load(key.id, bytes).map(Data::Image),
            Kind::Session => self.load_session(key, bytes)?.map(Data::Session),
        };
        self.with(|s| match data {
            // Not readable, or an image is gone: the session is useless.
            None => s.kill(key),
            Some(_)
                if s.entries
                    .get(key)
                    .is_some_and(|e| !e.dead && e.data.is_none()) =>
            {
                s.set_data(key, data)
            }
            Some(_) => {}
        });
        Ok(())
    }
    fn load_image(&mut self, tenant: Id, id: Id) -> Result<Option<Arc<Image>>, Fault> {
        let key = Key {
            tenant,
            kind: Kind::Image,
            id,
        };
        let held = |s: &mut State| s.entries.get(&key).and_then(|e| e.data.clone());
        if self.with(held).is_none() {
            self.load(&key)?;
        }
        Ok(match self.with(held) {
            Some(Data::Image(image)) => Some(image),
            _ => None,
        })
    }
    fn load_session(&mut self, key: &Key, bytes: Bytes) -> Result<Option<History>, Fault> {
        let Some(list) = decode(bytes) else {
            return Ok(None);
        };
        let mut images: HashMap<Id, Arc<Image>> = HashMap::new();
        let mut out = vec![];
        for (text, refs) in list {
            let mut msg = Msg {
                text,
                images: vec![],
            };
            for (at, id) in refs {
                let image = match images.get(&id) {
                    Some(image) => image.clone(),
                    None => match self.load_image(key.tenant, id)? {
                        Some(image) => image,
                        None => return Ok(None),
                    },
                };
                images.insert(id, image.clone());
                msg.images.push((at, image));
            }
            out.push(Arc::new(msg));
        }
        Ok(Some(out))
    }
}

// ---- The connection to the disk engine ----

/// The only place that names a disk engine.
pub fn open_store(cfg: &CacheConfig) -> Open {
    let cfg = cfg.clone();
    Box::new(move || {
        let on = cfg.layers.iter().any(|l| l == "disk");
        on.then(|| Box::new(old::OldStore::new(&cfg)) as Box<dyn Store>)
    })
}

/// The v0.1.x engine behind the new contract, until `files.rs` replaces it.
mod old {
    use super::*;
    use crate::disk::Disk;

    pub struct OldStore {
        cfg: CacheConfig,
        disk: Option<Disk>,
    }
    fn name(key: &Key) -> String {
        let kind = if key.kind == Kind::Session { "s" } else { "m" };
        format!("{kind}:{}:{}", hex::encode(key.tenant), hex::encode(key.id))
    }
    fn fault(e: io::Error) -> Fault {
        match e.kind() {
            io::ErrorKind::StorageFull => Fault::Full,
            io::ErrorKind::WouldBlock => Fault::Locked,
            io::ErrorKind::NotFound => Fault::Missing,
            _ => Fault::Io,
        }
    }
    fn entry(
        (name, size, created, expiry): (String, u64, u64, u64),
        last_use: u64,
    ) -> Option<FileEntry> {
        let mut parts = name.split(':');
        let kind = match parts.next()? {
            "s" => Kind::Session,
            _ => Kind::Image,
        };
        let key = Key {
            kind,
            tenant: parse_id(parts.next()?)?,
            id: parse_id(parts.next()?)?,
        };
        let ttl = expiry.saturating_sub(last_use);
        let times = Times {
            created,
            last_use,
            ttl,
        };
        Some(FileEntry {
            key,
            times,
            payload_len: size,
            allocated: size,
        })
    }
    impl OldStore {
        pub fn new(cfg: &CacheConfig) -> Self {
            Self {
                cfg: cfg.clone(),
                disk: None,
            }
        }
        fn disk(&mut self) -> Result<&mut Disk, Fault> {
            self.disk.as_mut().ok_or(Fault::Missing)
        }
        fn list(&mut self) -> Result<Vec<FileEntry>, Fault> {
            let disk = self.disk()?;
            let list = disk.entries().into_iter();
            Ok(list
                .filter_map(|e| {
                    let used = disk.last_use(&e.0);
                    entry(e, used)
                })
                .collect())
        }
    }
    impl Store for OldStore {
        fn scan(&mut self, _: u64, _: u64) -> Result<(Vec<FileEntry>, bool), Fault> {
            Ok((self.list()?, true))
        }
        fn read(&mut self, key: &Key) -> Result<Option<(FileEntry, Vec<u8>)>, Fault> {
            let Some(entry) = self.list()?.into_iter().find(|e| e.key == *key) else {
                return Ok(None);
            };
            let data = self.disk()?.read(&name(key)).map_err(fault)?;
            Ok(Some((entry, data)))
        }
        fn write(
            &mut self,
            key: &Key,
            t: Times,
            data: &[u8],
            wanted: &dyn Fn() -> bool,
        ) -> Result<Written, Fault> {
            if !wanted() {
                return Ok(Written::Dropped);
            }
            let item = (name(key), data.to_vec(), t.created, t.last_use + t.ttl);
            self.disk()?
                .commit(vec![item], vec![], vec![])
                .map_err(fault)?;
            Ok(Written::Saved {
                allocated: data.len() as u64,
            })
        }
        fn touch(&mut self, key: &Key, last_use: u64) -> Result<bool, Fault> {
            let Some(e) = self.list()?.into_iter().find(|e| e.key == *key) else {
                return Ok(false);
            };
            let touch = (name(key), last_use + e.times.ttl);
            self.disk()?
                .commit(vec![], vec![touch], vec![])
                .map_err(fault)?;
            Ok(true)
        }
        fn delete(&mut self, key: &Key) -> Result<(), Fault> {
            self.disk()?
                .commit(vec![], vec![], vec![name(key)])
                .map_err(fault)
        }
        fn space(&mut self) -> Result<Space, Fault> {
            let used = self.list()?.iter().map(|e| e.allocated).sum();
            // The old engine checks the free space itself.
            Ok(Space {
                used,
                free: u64::MAX,
            })
        }
        fn probe(&mut self) -> Result<(), Fault> {
            self.disk = None; // Free its lock first.
            let head = fs::read(self.cfg.disk_path.join("HEAD")).ok();
            let head: Option<Value> = head.and_then(|h| serde_json::from_slice(&h).ok());
            let generation = head.and_then(|h| h[0]["generation"].as_u64());
            let c = &self.cfg;
            let disk = Disk::open_with_limits(
                &c.disk_path,
                1 << 60,
                c.min_free_bytes,
                c.checkpoint_bytes,
                generation,
            );
            self.disk = Some(disk.map_err(fault)?);
            Ok(())
        }
    }
}

/// An in-memory engine with faults. A clone controls the same store.
#[cfg(test)]
pub mod fake {
    use super::*;

    #[derive(Default)]
    pub struct Control {
        pub files: HashMap<Key, (Times, Vec<u8>)>,
        pub fault: Option<Fault>,
        /// Writes of these keys fail, but the probe passes.
        pub bad: HashSet<Key>,
        /// Each write waits here: before its check of `wanted`, or after it.
        pub hang: bool,
        pub hang_late: bool,
        pub waiting: usize,
        pub slow: Duration,
        pub panic: bool,
        pub free: Option<u64>,
        pub calls: Vec<&'static str>,
    }
    #[derive(Clone, Default)]
    pub struct Fake(pub Arc<Mutex<Control>>);

    impl Fake {
        pub fn set(&self, f: impl FnOnce(&mut Control)) {
            f(&mut lock(&self.0));
        }
        pub fn has(&self, key: &Key) -> bool {
            lock(&self.0).files.contains_key(key)
        }
        pub fn count(&self, kind: Kind) -> usize {
            lock(&self.0)
                .files
                .keys()
                .filter(|k| k.kind == kind)
                .count()
        }
        fn wait(&self, held: impl Fn(&Control) -> bool) {
            lock(&self.0).waiting += 1;
            while held(&lock(&self.0)) {
                std::thread::sleep(Duration::from_millis(5));
            }
            lock(&self.0).waiting -= 1;
        }
        fn enter(&self, name: &'static str) -> Result<MutexGuard<'_, Control>, Fault> {
            let slow = lock(&self.0).slow;
            std::thread::sleep(slow);
            let mut c = lock(&self.0);
            c.calls.push(name);
            match c.fault {
                Some(Fault::Full) if name != "write" && name != "probe" => Ok(c),
                Some(f) => Err(f),
                None => Ok(c),
            }
        }
    }
    fn entry(key: &Key, (times, data): &(Times, Vec<u8>)) -> FileEntry {
        FileEntry {
            key: *key,
            times: *times,
            payload_len: data.len() as u64,
            allocated: data.len() as u64,
        }
    }
    impl Store for Fake {
        fn scan(&mut self, _: u64, _: u64) -> Result<(Vec<FileEntry>, bool), Fault> {
            let c = self.enter("scan")?;
            Ok((c.files.iter().map(|(k, f)| entry(k, f)).collect(), true))
        }
        fn read(&mut self, key: &Key) -> Result<Option<(FileEntry, Vec<u8>)>, Fault> {
            let c = self.enter("read")?;
            Ok(c.files.get(key).map(|f| (entry(key, f), f.1.clone())))
        }
        fn write(
            &mut self,
            key: &Key,
            times: Times,
            payload: &[u8],
            wanted: &dyn Fn() -> bool,
        ) -> Result<Written, Fault> {
            self.wait(|c| c.hang);
            let on = {
                let c = self.enter("write")?;
                if c.bad.contains(key) {
                    return Err(Fault::Io);
                }
                c.panic
            };
            assert!(!on, "test");
            if !wanted() {
                return Ok(Written::Dropped);
            }
            self.wait(|c| c.hang_late);
            lock(&self.0).files.insert(*key, (times, payload.into()));
            let allocated = payload.len() as u64;
            Ok(Written::Saved { allocated })
        }
        fn touch(&mut self, key: &Key, last_use: u64) -> Result<bool, Fault> {
            let mut c = self.enter("touch")?;
            let file = c.files.get_mut(key);
            Ok(file.map(|f| f.0.last_use = last_use).is_some())
        }
        fn delete(&mut self, key: &Key) -> Result<(), Fault> {
            self.enter("delete")?.files.remove(key);
            Ok(())
        }
        fn space(&mut self) -> Result<Space, Fault> {
            let c = self.enter("space")?;
            Ok(Space {
                used: c.files.values().map(|f| f.1.len() as u64).sum(),
                free: c.free.unwrap_or(1 << 40),
            })
        }
        fn probe(&mut self) -> Result<(), Fault> {
            self.enter("probe").map(|_| ())
        }
    }
}
