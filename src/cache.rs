//! The cache coordinator. A turn commits to RAM under a short lock, and one
//! disk thread brings the files to the state that RAM wants. No fault here can
//! fail a turn. The rule IDs are in `docs/HYBRID-CACHE.md`.
use crate::{
    config::{CacheConfig, Config},
    files, log,
    store::{Entry as FileEntry, Fault, Key, Kind, Space, Store, Times, Written},
    stores,
};
use base64::{engine::general_purpose::STANDARD, Engine};
use bytes::Bytes;
use http_body::{Frame, SizeHint};
use serde_json::{json, Map, Value};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    fs,
    io::{self, Write as _},
    panic::{catch_unwind, AssertUnwindSafe},
    path::Path,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering::SeqCst},
        Arc, Condvar, Mutex, MutexGuard, OnceLock,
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
/// The part of it for the deletion of unused stores.
const DELETE_WAIT: Duration = Duration::from_millis(500);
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

/// The base64 text, and the media type for an `image_ref` that names none.
pub struct Image {
    pub id: Id,
    data: Bytes,
    kind: String,
}
impl Image {
    /// `None` unless `b64` is exactly what an encoder writes: the decoder
    /// refuses missing padding, spaces and unused bits (S2).
    pub fn new(b64: String, media_type: &str) -> Option<Arc<Self>> {
        let id = Sha256::digest(STANDARD.decode(&b64).ok()?).into();
        Some(Arc::new(Self {
            id,
            data: b64.into(),
            kind: media_type.into(),
        }))
    }
    /// The same bytes in the same buffer, with another type.
    fn with_type(&self, kind: &str) -> Arc<Self> {
        Arc::new(Self {
            id: self.id,
            data: self.data.clone(),
            kind: kind.into(),
        })
    }
    /// The file holds the base64 text, a newline and the media type.
    fn payload(&self) -> Bytes {
        [&self.data, &b"\n"[..], self.kind.as_bytes()]
            .concat()
            .into()
    }
    fn load(id: Id, data: Bytes) -> Option<Arc<Self>> {
        let text = std::str::from_utf8(&data).ok()?;
        let (b64, kind) = text.split_once('\n')?;
        let (end, kind) = (b64.len(), kind.into());
        let data = data.slice(..end);
        Some(Arc::new(Self { id, data, kind }))
    }
    pub fn media_type(&self) -> &str {
        &self.kind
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
    /// SHA-256 state after the texts of the history up to this message. The
    /// messages before a message never change, so the next save goes on here.
    sum: OnceLock<Box<Sha256>>,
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
        let kind = word("media_type").filter(|k| !k.is_empty()).unwrap_or(kind);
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
        let sum = OnceLock::new();
        Ok(Arc::new(Self { text, images, sum }))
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
            m.pieces(|i| i.data.clone(), &mut |b| out.add(b));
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
/// The session payload and its SHA-256. The payload is the texts, then a JSON
/// index with the length and the images of each message, then the length of the
/// index. The texts come first, so a save hashes only the new ones (O5).
fn encode(history: &History) -> (Vec<u8>, Id) {
    let refs = |m: &Arc<Msg>| {
        m.images
            .iter()
            .map(|(at, i)| (*at, hex::encode(i.id)))
            .collect()
    };
    let index: Index = history.iter().map(|m| (m.text.len(), refs(m))).collect();
    let index = serde_json::to_vec(&index).expect("a Vec takes all JSON");
    // Equal sizes let the allocator use a freed buffer again. Else the memory
    // of the process grows while the session grows.
    let len = history.iter().map(|m| m.text.len()).sum::<usize>() + index.len() + 8;
    let mut out = Vec::with_capacity(len.next_multiple_of(1 << 20));
    history.iter().for_each(|m| out.extend_from_slice(&m.text));
    let known = history.iter().rposition(|m| m.sum.get().is_some());
    let old = known.and_then(|i| history[i].sum.get());
    let mut sum = old.map_or_else(Sha256::new, |s| (**s).clone());
    let new = &history[known.map_or(0, |i| i + 1)..];
    new.iter().for_each(|m| sum.update(&m.text));
    if let Some(m) = new.last() {
        let _ = m.sum.set(Box::new(sum.clone()));
    }
    let end = [&index[..], &(index.len() as u64).to_le_bytes()].concat();
    out.extend_from_slice(&end);
    (out, sum.chain_update(end).finalize().into())
}
type Stored = (Bytes, Vec<(usize, Id)>);
fn decode(data: Bytes) -> Option<Vec<Stored>> {
    let (rest, len) = data.split_last_chunk::<8>()?;
    let texts = rest.len().checked_sub(u64::from_le_bytes(*len) as usize)?;
    let index: Index = serde_json::from_slice(&rest[texts..]).ok()?;
    let (mut at, mut out) = (0usize, vec![]);
    for (len, refs) in index {
        let end = at.checked_add(len).filter(|end| *end <= texts)?;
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
    (at == texts).then_some(out)
}

#[cfg(test)]
mod payload_tests {
    use super::*;

    /// Growth, a cut history with another end, a repeat and a reload.
    #[test]
    fn a_save_hashes_only_new_texts() {
        let msg = |t: &str| Msg::new(json!({"content": t}), &Media::new(), &|i| i).unwrap();
        let check = |h: &History| {
            let (data, sum) = encode(h);
            assert_eq!(sum, Id::from(Sha256::digest(&data)));
            let texts: Vec<_> = decode(data.into())
                .unwrap()
                .into_iter()
                .map(|s| s.0)
                .collect();
            assert!(texts.iter().eq(h.iter().map(|m| &m.text)));
            assert!(h.last().is_none_or(|m| m.sum.get().is_some()));
        };
        check(&vec![]);
        let mut a = vec![msg("one"), msg("two")];
        check(&a);
        let mut b = a[..1].to_vec();
        a.extend([msg("three"), msg("four")]);
        b.push(msg("other"));
        for h in [&a, &b, &a, &a[..3].to_vec()] {
            check(h);
        }
        // Poison an old state: the next save must start from it, not from zero.
        let c = vec![msg("one"), msg("two")];
        let _ = c[0].sum.set(Box::new(Sha256::new_with_prefix("bad")));
        let (data, sum) = encode(&c);
        assert_ne!(sum, Id::from(Sha256::digest(&data)));
        for bad in [&b""[..], &[255; 8], &[9, 0, 0, 0, 0, 0, 0, 0]] {
            assert!(decode(Bytes::copy_from_slice(bad)).is_none());
        }
    }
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
    /// False after a store fault, until the new scan finds the file (T5).
    seen: bool,
    /// Its time is wrong, because the clock was ahead (C2).
    touch: bool,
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
    /// The file holds this version, or did before a store fault.
    fn on_disk(&self) -> bool {
        self.file
            .as_ref()
            .is_some_and(|f| f.version == self.version)
    }
    fn saved(&self) -> bool {
        let good = |f: &File| f.seen && f.ttl >= self.times.ttl;
        self.on_disk() && self.file.as_ref().is_some_and(good)
    }
    fn unsaved(&self) -> bool {
        !self.dead && self.data.is_some() && !self.saved()
    }
    fn touch(&self) -> bool {
        self.file.as_ref().is_some_and(|f| f.touch)
    }
    fn expired(&self, now: u64) -> bool {
        self.times.last_use.saturating_add(self.times.ttl) <= now
    }
    fn back_off(&mut self) {
        let delay = self
            .retry
            .map_or(RETRY_MIN, |(_, d)| (d * 2).min(RETRY_MAX));
        self.retry = Some((Instant::now() + delay, delay));
    }
    /// A session in RAM or an active turn holds the same buffer.
    fn shared(&self) -> bool {
        matches!(&self.data, Some(Data::Image(i)) if Arc::strong_count(i) > 1 || !i.data.is_unique())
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
    /// The first probe passed.
    opened: bool,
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
    /// The last scan could not read all directories.
    partial: bool,
    fault: Option<&'static str>,
    /// The start of the current disk call.
    call: Option<Instant>,
    space: Space,
    stats: Stats,
    /// Tests move the clock.
    skew: u64,
    #[cfg(test)]
    panic_on_commit: bool,
    #[cfg(test)]
    slow_deletion: Duration,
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
            Some(Data::Image(i)) => (i.data.len() + i.kind.len()) as u64 + OVERHEAD,
        };
        self.ram += e.size;
        e.data = data;
    }
    /// The entry is not wanted in any layer. It stays until its file is gone.
    fn kill(&mut self, key: &Key) {
        self.set_data(key, None);
        let unscanned = self.disk && (self.scans > 0 || self.partial);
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
    /// existing file stays valid. Only an upload changes the type (P1).
    fn hold(
        &mut self,
        tenant: Id,
        image: &Arc<Image>,
        last_use: u64,
        ttl: u64,
        upload: bool,
    ) -> Key {
        let key = Key {
            tenant,
            kind: Kind::Image,
            id: image.id,
        };
        let new = match self.entries.get(&key).and_then(|e| e.data.as_ref()) {
            Some(Data::Image(held)) => {
                (upload && !image.kind.is_empty() && held.kind != image.kind)
                    .then(|| held.with_type(&image.kind))
            }
            _ => Some(image.clone()),
        };
        if let Some(new) = new {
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
            if upload {
                (e.version, e.retry) = (version, None); // The file can have another type.
            }
            self.set_data(&key, Some(Data::Image(new)));
        }
        let e = self.entries.get_mut(&key).expect("just added");
        e.times.last_use = e.times.last_use.max(last_use);
        e.times.ttl = e.times.ttl.max(ttl);
        self.refill |= !e.saved();
        key
    }
    fn commit(
        &mut self,
        key: Key,
        mut history: History,
        uploads: &[Arc<Image>],
        ttl: [u64; 2],
    ) -> u64 {
        #[cfg(test)]
        assert!(!std::mem::take(&mut self.panic_on_commit), "test");
        let now = self.now();
        for image in uploads {
            self.hold(key.tenant, image, now, ttl[1], true);
        }
        for m in &mut history {
            let mut images = m.images.clone();
            for (_, image) in &mut images {
                let key = self.hold(key.tenant, image, now, ttl[0].max(ttl[1]), false);
                // A parallel turn can have stored another buffer of it (S2).
                match &self.entries[&key].data {
                    Some(Data::Image(held)) if held.data.as_ptr() != image.data.as_ptr() => {
                        *image = held.clone()
                    }
                    _ => {}
                }
            }
            if images
                .iter()
                .zip(&m.images)
                .any(|(a, b)| !Arc::ptr_eq(&a.1, &b.1))
            {
                let text = m.text.clone();
                *m = Arc::new(Msg {
                    text,
                    images,
                    sum: OnceLock::new(),
                });
            }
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
        let known = e.map_or(self.scans > 0 || self.partial, |e| {
            !e.dead && e.data.is_none()
        });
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
        if !e.file.as_ref().is_some_and(|file| file.seen) {
            // An older session, or an image with an older type, is not the same.
            let same = match &e.file {
                Some(_) => {
                    let used = f.times.last_use == e.times.last_use;
                    e.on_disk() && (used || f.key.kind == Kind::Image)
                }
                None => e.data.is_none(),
            };
            e.file = Some(File {
                version: if same { e.version } else { UNKNOWN },
                ttl: f.times.ttl,
                allocated: f.allocated,
                seen: true,
                touch: false,
            });
        }
        if e.data.is_none() && !e.dead && e.expired(now) {
            self.stats.expiries += 1;
            self.kill(&f.key);
        }
    }
    /// Also during a turn: it owns its copy, and its commit stores all again.
    fn expire(&mut self) {
        let now = self.now();
        // The clock was ahead. The engine refuses the same files (C2).
        let ahead = |e: &&mut Entry| !e.dead && e.times.last_use > now + 300;
        for e in self.entries.values_mut().filter(ahead) {
            e.times.last_use = now;
            if let Some(f) = &mut e.file {
                f.touch = true;
                self.refill = true;
            }
        }
        let old = |(k, e): (&Key, &Entry)| (!e.dead && e.expired(now)).then_some(*k);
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
            if e.dead || e.unsaved() || e.touch() {
                self.refill = true;
                // The scan can still confirm this file, but not of a dead entry.
                let open = !e.dead && e.on_disk() && e.file.as_ref().is_some_and(|f| !f.seen);
                let due = !open && e.retry.is_none_or(|(at, _)| at <= now);
                if due && (e.dead || self.fault.is_none()) {
                    match active.contains(key) {
                        true => self.live.push_back(*key),
                        false => self.idle.push_back(*key),
                    }
                }
            }
        }
    }
    /// Forget each file that the complete scan did not find (T5).
    fn confirm(&mut self) {
        for e in self.entries.values_mut().filter(|e| !e.dead) {
            e.file.take_if(|f| !f.seen);
        }
        self.entries
            .retain(|_, e| e.dead || e.data.is_some() || e.file.is_some());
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
        let state = match self.fault {
            _ if hung => Some("hung"),
            None if !self.opened => Some("opening"),
            fault => fault,
        };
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
            match self.disk {
                true if self.scans > 0 => "running",
                true if self.partial => "partial",
                _ => "done",
            },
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
            s.expire();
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
            opened: false,
            max_ram: cfg.cache.ram.max_bytes,
            ttl: [cfg.session_ttl.as_secs(), cfg.media_ttl.as_secs()],
            live: VecDeque::new(),
            idle: VecDeque::new(),
            refill: false,
            reads: vec![],
            scans: 1,
            mid_scan: false,
            partial: false,
            fault: None,
            call: None,
            space: Space::default(),
            stats: Stats::default(),
            skew: 0,
            #[cfg(test)]
            panic_on_commit: false,
            #[cfg(test)]
            slow_deletion: Duration::ZERO,
        };
        // A busy lock at the first report must not give an empty one (O4).
        let report = Mutex::new(state.report(0));
        let shared = Arc::new(Shared {
            state: Mutex::new(state),
            active: Mutex::default(),
            wake: Condvar::new(),
            tick: watch::Sender::new(()),
            closed: AtomicBool::new(false),
            report,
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
            let mut unused = Unused::new(&cache);
            if let Ok(Some(store)) = store {
                return Disk::new(shared2, store, &cache, unused).run();
            }
            while !shared2.closed.load(SeqCst) && !unused.done {
                unused.delete();
                let s = lock(&shared2.state);
                drop(shared2.wake.wait_timeout(s, TICK));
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
            // After the turn has its data, so that this cannot remove it.
            s.trim(&lock(&self.0.active));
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
        match held.flatten() {
            Some(held) if held.kind == image.kind => held,
            Some(held) => held.with_type(&image.kind),
            None => image,
        }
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
            let done = left.1 == 0 && lock(&self.0.active).is_empty();
            if !disk {
                // Directly, because the process ends before the log thread writes.
                let (n, bytes) = left;
                let line = format!("RAM only: this stop drops sessions={n} bytes={bytes}");
                let _ = writeln!(io::stderr(), "delta-proxy: {line}");
                return (0, 0);
            }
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
        s.call.is_none()
            && s.fault.is_none()
            && !s
                .entries
                .values()
                .any(|e| e.dead || e.unsaved() || e.touch())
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

/// The deletion of the stores that the configuration does not use (C3). It
/// never touches the configured store. Only the disk thread runs it, because
/// the engine changes the same marker.
struct Unused {
    cfg: CacheConfig,
    done: bool,
    next: Instant,
    delay: Duration,
}
impl Unused {
    fn new(cfg: &CacheConfig) -> Self {
        Self {
            cfg: cfg.clone(),
            done: cfg.home.as_os_str().is_empty(),
            next: Instant::now(),
            delay: RETRY_MIN,
        }
    }
    fn due(&self) -> bool {
        !self.done && Instant::now() >= self.next
    }
    fn delete(&mut self) {
        if !self.due() {
            return;
        }
        let on = self.cfg.layers.iter().any(|l| l == "disk");
        let path = on.then_some(self.cfg.disk_path.as_path());
        let run = || stores::delete_unused(&self.cfg.home, path);
        self.done = catch_unwind(AssertUnwindSafe(run)).is_ok_and(|r| r.is_ok());
        if !self.done {
            log("cache deletion pending");
        }
        self.next = Instant::now() + self.delay;
        self.delay = (self.delay * 2).min(RETRY_MAX);
    }
}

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
    /// The version that the current call writes.
    writing: Option<u64>,
    /// The images of the current job.
    images: HashSet<Key>,
    /// Directories that this scan could not read, and the next try.
    skipped: u32,
    again: Option<(Instant, Duration)>,
    unused: Unused,
    /// A fault other than `full` came since the last recovery, so files are
    /// possibly lost.
    lost: bool,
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
    fn new(shared: Arc<Shared>, store: Box<dyn Store>, cfg: &CacheConfig, unused: Unused) -> Self {
        Self {
            shared,
            store,
            max: cfg.disk.max_bytes,
            min_free: cfg.min_free_bytes,
            check: true,
            current: None,
            job: None,
            writing: None,
            images: HashSet::new(),
            skipped: 0,
            again: None,
            unused,
            lost: false,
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
                self.images.clear();
                let writing = self.writing.take();
                self.with(|s| {
                    s.stats.panics += 1;
                    s.call = None;
                    s.reads.clear();
                    if let Some(k) = &key {
                        // Not a newer version in RAM.
                        let old = |e: &Entry| e.data.is_none() || Some(e.version) == writing;
                        if s.entries.get(k).is_some_and(old) {
                            s.kill(k);
                        }
                    }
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
        self.lost |= reason != "full";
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
            Ok(()) if old.is_none() => self.with(|s| s.opened = true),
            Ok(()) => {
                log("cache disk ok");
                self.ok_since = Instant::now();
                let lost = std::mem::take(&mut self.lost);
                self.with(|s| {
                    s.opened = true;
                    s.fault = None;
                    s.refill = true;
                    s.entries.values_mut().for_each(|e| e.retry = None);
                    if lost {
                        // Possibly not the same files.
                        let files = s.entries.values_mut().filter_map(|e| e.file.as_mut());
                        files.for_each(|f| f.seen = false);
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
                e.back_off();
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
                self.images.clear();
                self.shared.tick.send_replace(());
            }
        }
        let mut s = lock(&self.shared.state);
        let idle = s.live.is_empty() && s.idle.is_empty() && s.reads.is_empty();
        if !busy && idle && self.unused.due() {
            // It can take long, so a turn waits only a short time for it. Not
            // zero: usually nothing is to delete, and a read must not be lost.
            let now = Instant::now();
            s.call = Some(now.checked_sub(DISK_WAIT - DELETE_WAIT).unwrap_or(now));
            #[cfg(test)]
            let slow = s.slow_deletion;
            drop(s);
            #[cfg(test)]
            std::thread::sleep(slow);
            self.unused.delete();
            return self.with(|s| s.call = None);
        }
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
        } else if save.is_none() {
            self.correct_time(key)?;
        }
        match save {
            Some((data, version, times)) if self.fault().is_none() => {
                let (payload, sum) = match data {
                    Data::Image(i) => (i.payload(), None),
                    Data::Session(h) => {
                        self.save_images(key.tenant, &h, times)?;
                        let (payload, sum) = encode(&h);
                        (payload.into(), Some(sum))
                    }
                };
                self.write(key, version, times, &payload, sum).map(|_| ())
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
    fn correct_time(&mut self, key: &Key) -> Result<(), Fault> {
        let time = |s: &mut State| {
            s.entries
                .get(key)
                .filter(|e| e.touch())
                .map(|e| e.times.last_use)
        };
        let Some(last_use) = self.with(time) else {
            return Ok(());
        };
        let found = self.call(Some(*key), |s| s.touch(key, last_use))?;
        self.with(|s| {
            if let Some(e) = s.entries.get_mut(key) {
                match &mut e.file {
                    Some(f) if found => (f.touch, e.retry) = (false, None),
                    file => *file = None,
                }
                if e.file.is_none() && e.data.is_none() {
                    s.entries.remove(key);
                }
            }
        });
        Ok(())
    }
    /// A session is durable only with all its images, so they go first (S2).
    fn save_images(&mut self, tenant: Id, history: &History, t: Times) -> Result<(), Fault> {
        let image = |i: &Arc<Image>| Key {
            tenant,
            kind: Kind::Image,
            id: i.id,
        };
        let all = history.iter().flat_map(|m| &m.images);
        self.images = all.map(|(_, i)| image(i)).collect();
        let mut seen = HashSet::new();
        for (_, image) in history.iter().flat_map(|m| &m.images) {
            if !seen.insert(image.id) {
                continue;
            }
            let held = self.shared.with(|s| {
                let key = s.hold(tenant, image, t.last_use, t.ttl, false);
                let e = &s.entries[&key];
                // The entry can have a newer type than the session.
                let image = match &e.data {
                    Some(Data::Image(i)) => i.clone(),
                    _ => image.clone(),
                };
                (key, e.version, e.times, e.saved(), image)
            });
            let (key, version, times, saved, image) = held.ok_or(Fault::Io)?;
            // After an error the write shows if the fault is only in this file.
            let touch = |s: &mut dyn Store| s.touch(&key, times.last_use);
            let fresh = saved && self.call(Some(key), touch).unwrap_or(false);
            if !fresh && !self.write(&key, version, times, &image.payload(), None)? {
                return Err(Fault::Io);
            }
            self.serve_reads();
        }
        Ok(())
    }
    /// False: a newer state replaced this version during the write (T2).
    fn write(
        &mut self,
        key: &Key,
        version: u64,
        t: Times,
        data: &[u8],
        sum: Option<Id>,
    ) -> Result<bool, Fault> {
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
        self.writing = Some(version);
        let out = self.call(Some(*key), |s| match &sum {
            Some(sum) => s.write_sum(key, t, data, sum, &wanted),
            None => s.write(key, t, data, &wanted),
        });
        self.writing = None;
        let (file, allocated) = match out {
            Ok(Written::Dropped) => return Ok(false),
            Ok(Written::Saved { allocated }) => (version, allocated),
            Err(_) => (UNKNOWN, data.len() as u64),
        };
        let images = &self.images;
        let whole = self.with(|s| {
            s.refill = true;
            // An image can go during the save: then save the session again.
            let kept = |k: &Key| s.entries.get(k).is_some_and(|e| !e.dead && e.on_disk());
            let whole = key.kind == Kind::Image || images.iter().all(kept);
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
                version: if whole { file } else { UNKNOWN },
                ttl: t.ttl,
                allocated,
                seen: true,
                touch: t.last_use > e.times.last_use,
            });
            if e.version == version && out.is_ok() {
                e.retry = None;
            }
            whole
        });
        out.map(|_| whole)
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
            let (shared, job, images) = (self.shared.clone(), self.job, &self.images);
            let (keys, newer) = self.with(|s| {
                let active = lock(&shared.active);
                let mut keep = images.clone();
                keep.extend(job);
                for k in active.iter() {
                    if let Some(Data::Session(h)) = s.entries.get(k).and_then(|e| e.data.as_ref()) {
                        let all = h.iter().flat_map(|m| &m.images);
                        keep.extend(all.map(|(_, i)| Key {
                            kind: Kind::Image,
                            id: i.id,
                            ..*k
                        }));
                    }
                }
                // Only for a more recent entry. Else two entries that do not
                // fit together push each other out again and again.
                let age = |e: &Entry| (e.times.last_use, e.version);
                let limit = job.map(|k| s.entries.get(&k).map(age).unwrap_or_default());
                let (now, mut size, mut newer) = (s.now(), 0, false);
                let mut keys = s.victims(&active, |e| e.file.is_some());
                keys.retain(|k| {
                    let e = &s.entries[k];
                    if keep.contains(k) || size >= over.max(short) {
                        return false;
                    }
                    if !e.expired(now) && limit.is_some_and(|l| age(e) >= l) {
                        newer = true;
                        return false;
                    }
                    size += e.file.as_ref().map_or(0, |f| f.allocated);
                    true
                });
                keys.truncate(BATCH);
                s.stats.evictions += keys.len() as u64;
                for k in &keys {
                    match s.entries.get_mut(k) {
                        // Only the file goes. RAM still serves the entry.
                        Some(e) if e.data.is_some() => e.back_off(),
                        _ => s.kill(k),
                    }
                }
                (keys, newer)
            });
            if keys.is_empty() {
                if short > 0 && !newer {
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
        let again = self.again.is_some_and(|(at, _)| Instant::now() >= at);
        let work = self.with(|s| {
            if again && s.scans == 0 {
                s.scans = 1;
            }
            let on = s.scans > 0 && s.fault.is_none_or(|f| f == "full");
            s.mid_scan |= on;
            on.then(|| (s.now(), s.ttl[0].max(s.ttl[1])))
        });
        let Some((now, max_ttl)) = work else {
            return false;
        };
        match self.call(None, |s| s.scan(now, max_ttl)) {
            Ok((files, done)) => {
                let partial = done && std::mem::take(&mut self.skipped) > 0;
                let last = self.with(|s| {
                    s.refill = true;
                    files.iter().for_each(|f| s.found(f));
                    if done {
                        s.mid_scan = false;
                        s.scans -= 1;
                        s.partial = partial;
                    }
                    if s.scans == 0 {
                        s.confirm();
                    }
                    s.scans == 0
                });
                if last {
                    let delay = self
                        .again
                        .map_or(RETRY_MIN, |(_, d)| (d * 2).min(RETRY_MAX));
                    self.again = partial.then(|| (Instant::now() + delay, delay));
                    let _ = self.make_room(0);
                }
            }
            Err(f) => {
                // The engine continues without the directory that failed. The
                // limit is for a root that nobody can list.
                self.skipped += 1;
                let store = match f {
                    Fault::Io if self.skipped < 100 => self.call(None, |s| s.probe()),
                    _ => Err(f),
                };
                if let Err(f) = store {
                    self.skipped = 0;
                    self.with(|s| s.rescan());
                    self.degrade(word(f));
                }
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
            None => {
                // A turn can have stored a newer session during the read.
                if s.entries.get(key).is_some_and(|e| e.data.is_none()) {
                    s.kill(key)
                }
            }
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
                sum: OnceLock::new(),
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
        on.then(|| Box::new(files::Files::new(&cfg.home, &cfg.disk_path)) as Box<dyn Store>)
    })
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
        /// A touch of these keys fails until the next write.
        pub stuck: HashSet<Key>,
        /// The directory of this tenant is not readable. As the engine does,
        /// each scan reports it once and then continues without it.
        pub blind: Option<Id>,
        pub reported: bool,
        /// Each write waits here: before its check of `wanted`, or after it.
        pub hang: bool,
        pub hang_late: bool,
        pub waiting: usize,
        pub slow: Duration,
        /// Each call waits until the test sets this to false.
        pub closed: bool,
        /// The next write panics.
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
            while lock(&self.0).closed {
                std::thread::sleep(Duration::from_millis(5));
            }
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
            let mut c = self.enter("scan")?;
            c.reported = c.blind.is_some() && !c.reported;
            if c.reported {
                return Err(Fault::Io);
            }
            let seen = c.files.iter().filter(|(k, _)| c.blind != Some(k.tenant));
            Ok((seen.map(|(k, f)| entry(k, f)).collect(), true))
        }
        fn read(&mut self, key: &Key) -> Result<Option<(FileEntry, Vec<u8>)>, Fault> {
            let c = self.enter("read")?;
            Ok(c.files.get(key).map(|f| (entry(key, f), f.1.clone())))
        }
        fn write_sum(
            &mut self,
            key: &Key,
            times: Times,
            payload: &[u8],
            sum: &Id,
            wanted: &dyn Fn() -> bool,
        ) -> Result<Written, Fault> {
            assert_eq!(*sum, Id::from(Sha256::digest(payload)));
            self.wait(|c| c.hang);
            let on = {
                let mut c = self.enter("write")?;
                if c.bad.contains(key) {
                    return Err(Fault::Io);
                }
                std::mem::take(&mut c.panic)
            };
            assert!(!on, "test");
            if !wanted() {
                return Ok(Written::Dropped);
            }
            self.wait(|c| c.hang_late);
            lock(&self.0).files.insert(*key, (times, payload.into()));
            lock(&self.0).stuck.remove(key);
            let allocated = payload.len() as u64;
            Ok(Written::Saved { allocated })
        }
        fn touch(&mut self, key: &Key, last_use: u64) -> Result<bool, Fault> {
            let mut c = self.enter("touch")?;
            if c.stuck.contains(key) {
                return Err(Fault::Io);
            }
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

#[cfg(test)]
mod tests {
    use super::{fake::Fake, *};
    use crate::home::test_home;

    fn config(name: &str, layers: &str) -> Config {
        let layers = layers.to_string();
        let env = |k: &str| (k == "CACHE_LAYERS").then(|| layers.clone());
        crate::config::load_config(&test_home(name), &env)
            .unwrap()
            .0
    }
    /// A cache on a fake disk with a limit of `max` bytes.
    fn cache(fake: &Fake, max: u64) -> Cache {
        let mut cfg = config("none", "ram,disk");
        cfg.cache.home = Default::default();
        cfg.cache.disk.max_bytes = max;
        let fake = fake.clone();
        Cache::start(&cfg, Box::new(|| Some(Box::new(fake)))).unwrap()
    }
    fn image(n: u8, len: usize) -> Arc<Image> {
        Image::new(STANDARD.encode(vec![n; len]), "image/png").unwrap()
    }
    /// One message with these images, each in its own buffer.
    fn message(text: &str, images: &[&Arc<Image>]) -> Arc<Msg> {
        let part = |i: &&Arc<Image>| json!({"type": "image_ref", "sha256": hex::encode(i.id)});
        let media = images
            .iter()
            .map(|i| (i.id, ("image/png".into(), (*i).clone())));
        let parts: Vec<_> = images.iter().map(part).chain([json!(text)]).collect();
        Msg::new(json!({"content": parts}), &media.collect(), &|i| i).unwrap()
    }
    async fn begin(c: &Cache, tenant: &str, sid: &str) -> Turn {
        let ttl = [Duration::from_secs(86400); 2];
        c.begin(tenant, sid, true, HashSet::new(), ttl).await
    }
    /// Add a message to a session. The result is (stored, durable).
    async fn save(c: &Cache, sid: &str, m: Arc<Msg>) -> (bool, bool) {
        let mut turn = begin(c, "t", sid).await;
        let mut history = turn.history.take().unwrap_or_default();
        history.push(m);
        c.commit(turn, history, vec![]).await
    }
    async fn length(c: &Cache, tenant: &str, sid: &str) -> Option<usize> {
        begin(c, tenant, sid).await.history.map(|h| h.len())
    }
    fn sid(id: &str) -> Key {
        key("t", Kind::Session, id.as_bytes())
    }
    fn iid(i: &Image) -> Key {
        Key {
            kind: Kind::Image,
            id: i.id,
            ..sid("")
        }
    }
    async fn until(what: &str, f: impl Fn() -> bool) {
        for _ in 0..500 {
            if f() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("timeout: {what}");
    }
    async fn healthy(c: &Cache) {
        let ok =
            || c.report(0).starts_with("restart_safe=yes") && !c.report(0).contains("scan=running");
        until("healthy", ok).await;
    }

    /// C2: an active turn does not extend the life of the stored data.
    #[tokio::test(flavor = "multi_thread")]
    async fn c2_expiry_during_an_active_turn() {
        let fake = Fake::default();
        let c = cache(&fake, 1 << 30);
        let i = image(1, 9);
        assert_eq!(save(&c, "s", message("one", &[&i])).await, (true, true));
        let mut turn = begin(&c, "t", "s").await;
        c.advance(86401);
        until("deleted", || fake.0.lock().unwrap().files.is_empty()).await;
        assert!(c.0.state.lock().unwrap().entries.is_empty());
        // The turn owns its copy, so its commit stores all of it again.
        let mut history = turn.history.take().unwrap();
        history.push(message("two", &[]));
        assert_eq!(c.commit(turn, history, vec![]).await, (true, true));
        assert!(fake.has(&sid("s")) && fake.has(&iid(&i)));
        assert_eq!(length(&c, "t", "s").await, Some(2));
    }

    /// C3: the deletion of a store that is not in use continues in this run.
    #[tokio::test(flavor = "multi_thread")]
    async fn c3_unused_store_is_deleted_later() {
        for layers in ["ram", "ram,disk"] {
            let mut cfg = config(&format!("unused-{}", layers.len()), layers);
            let home = cfg.cache.home.clone();
            crate::home::init_home(&home).unwrap();
            let old = home.join("old");
            let times = Times {
                created: 1,
                last_use: SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_secs(),
                ttl: 86400,
            };
            let mut files = files::Files::new(&home, &old);
            files
                .write(&sid("s"), times, b"plaintext", &|| true)
                .unwrap();
            drop(files);
            let held = fs::File::open(old.join("LOCK")).unwrap();
            held.try_lock().unwrap();
            cfg.cache.disk.max_bytes = 1 << 30;
            cfg.cache.min_free_bytes = 1;
            let c = Cache::start(&cfg, open_store(&cfg.cache)).unwrap();
            let disk = layers != "ram";
            assert_eq!(save(&c, "new", message("x", &[])).await, (true, disk));
            tokio::time::sleep(Duration::from_millis(300)).await;
            assert!(old.exists());
            drop(held);
            until("deletion", || !old.exists()).await;
            assert_eq!(save(&c, "new", message("x", &[])).await, (true, disk));
            drop(c);
            fs::remove_dir_all(home).unwrap();
        }
    }

    /// T3: a resume during the deletion job waits a short time, not 3 s.
    #[tokio::test(flavor = "multi_thread")]
    async fn t3_resume_during_the_deletion_job() {
        for (slow, found) in [(200, true), (2500, false)] {
            let fake = Fake::default();
            let first = cache(&fake, 1 << 30);
            save(&first, "s", message("x", &[])).await;
            drop(first);
            let mut cfg = config(&format!("window-{slow}"), "ram,disk");
            let home = cfg.cache.home.clone();
            crate::home::init_home(&home).unwrap();
            cfg.cache.min_free_bytes = 1;
            fake.set(|f| {
                f.slow = Duration::from_millis(100);
                f.closed = true;
            });
            let store = fake.clone();
            let c = Cache::start(&cfg, Box::new(|| Some(Box::new(store)))).unwrap();
            lock(&c.0.state).slow_deletion = Duration::from_millis(slow);
            fake.set(|f| f.closed = false);
            until("scan", || c.report(0).contains("disk=ok scan=done")).await;
            fake.set(|f| f.slow = Duration::ZERO);
            let deleting = || {
                lock(&c.0.state)
                    .call
                    .is_some_and(|c| c.elapsed() > DISK_WAIT / 2)
            };
            until("deletion", deleting).await;
            let start = Instant::now();
            assert_eq!(length(&c, "t", "s").await.is_some(), found);
            assert!(start.elapsed() < Duration::from_secs(1));
            drop(c);
            fs::remove_dir_all(home).unwrap();
        }
    }

    /// S2: an image that cannot be touched is written again.
    #[tokio::test(flavor = "multi_thread")]
    async fn s2_touch_error_writes_the_image_again() {
        let fake = Fake::default();
        let c = cache(&fake, 1 << 30);
        let i = image(1, 9);
        save(&c, "s", message("one", &[&i])).await;
        fake.set(|c| c.stuck.extend([iid(&i)]));
        assert_eq!(save(&c, "s", message("two", &[])).await, (true, true));
        assert!(fake.0.lock().unwrap().stuck.is_empty());
    }

    /// S2: the save of a session does not evict its own images.
    #[tokio::test(flavor = "multi_thread")]
    async fn s2_eviction_keeps_the_images_of_the_job() {
        let fake = Fake::default();
        let c = cache(&fake, 1900);
        save(&c, "a", message("a", &[&image(1, 750)])).await;
        let turn = begin(&c, "t", "a").await;
        c.commit(turn, vec![message("a", &[])], vec![]).await;
        // The same image in another buffer, and one that does not fit.
        let two = image(2, 750);
        let b = message("b", &[&image(1, 750), &two]);
        assert_eq!(save(&c, "b", b).await, (true, false));
        assert!(!fake.has(&sid("b")));
        assert_eq!(length(&c, "t", "b").await, Some(1));
    }

    /// C1: the disk limit removes a file, not the RAM copy. The older entry
    /// does not push the newer one out again.
    #[tokio::test(flavor = "multi_thread")]
    async fn c1_disk_eviction_keeps_the_ram_copy() {
        let fake = Fake::default();
        let c = cache(&fake, 950);
        save(&c, "a", message("one", &[])).await;
        fake.set(|f| f.bad.extend([sid("a")]));
        assert_eq!(save(&c, "a", message("two", &[])).await, (true, false));
        c.advance(1);
        let big = message(&"b".repeat(900), &[]);
        assert_eq!(save(&c, "b", big).await, (true, true));
        assert!(!fake.has(&sid("a")));
        assert_eq!(length(&c, "t", "a").await, Some(2));
        fake.set(|f| f.bad.clear());
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(fake.has(&sid("b")) && !fake.has(&sid("a")));
        assert!(c.report(0).contains("disk=ok"));
        // With a new turn it is the newer one.
        assert_eq!(save(&c, "a", message("three", &[])).await, (true, true));
        assert_eq!(length(&c, "t", "b").await, Some(1));
    }

    /// C1: the images of an idle session in RAM do not block the disk.
    #[tokio::test(flavor = "multi_thread")]
    async fn c1_disk_eviction_of_images_in_ram() {
        let fake = Fake::default();
        let c = cache(&fake, 1900);
        let a = message("a", &[&image(1, 750)]);
        assert_eq!(save(&c, "a", a).await, (true, true));
        c.advance(1);
        assert_eq!(
            save(&c, "b", message("b", &[&image(2, 750)])).await,
            (true, true)
        );
        assert!(!fake.has(&sid("a")) && !fake.has(&iid(&image(1, 750))));
        assert_eq!(length(&c, "t", "a").await, Some(1));
    }

    /// T4: one tenant directory that is not readable stops nobody else.
    #[tokio::test(flavor = "multi_thread")]
    async fn t4_unreadable_tenant() {
        let fake = Fake::default();
        let c = cache(&fake, 1 << 30);
        save(&c, "s", message("x", &[])).await;
        let turn = begin(&c, "other", "s").await;
        c.commit(turn, vec![message("x", &[])], vec![]).await;
        drop(c);
        fake.set(|f| f.blind = Some(sid("").tenant));
        let c = cache(&fake, 1 << 30);
        healthy(&c).await;
        assert!(!c.contains(&sid("s")) && c.report(0).contains("scan=partial"));
        assert_eq!(length(&c, "other", "s").await, Some(1));
        assert_eq!(save(&c, "new", message("x", &[])).await, (true, true));
        fake.set(|f| f.blind = None);
        until("retry", || c.contains(&sid("s"))).await;
        until("complete", || c.report(0).contains("scan=done")).await;
    }

    /// T5: after a fault only the scan proves that a file exists.
    #[tokio::test(flavor = "multi_thread")]
    async fn t5_recovery_checks_the_files() {
        for lost in [true, false] {
            let fake = Fake::default();
            let c = cache(&fake, 1 << 30);
            save(&c, "a", message("a", &[&image(1, 9)])).await;
            healthy(&c).await;
            fake.set(|f| f.fault = Some(Fault::Io));
            assert_eq!(save(&c, "b", message("b", &[])).await, (true, false));
            until("fault", || c.report(0).contains("disk=io_error")).await;
            fake.set(|f| {
                f.fault = None;
                f.calls.clear();
                if lost {
                    f.files.clear();
                }
            });
            healthy(&c).await;
            assert_eq!((fake.count(Kind::Session), fake.count(Kind::Image)), (2, 1));
            // Files that are still there are not written again.
            let f = fake.0.lock().unwrap();
            let writes = f.calls.iter().filter(|n| **n == "write").count();
            assert_eq!(writes, if lost { 3 } else { 1 });
        }
    }

    /// T5: "full" after a different fault does not hide that fault.
    #[tokio::test(flavor = "multi_thread")]
    async fn t5_full_after_a_fault_checks_the_files() {
        let fake = Fake::default();
        let c = cache(&fake, 1 << 30);
        for id in ["a", "b", "c"] {
            save(&c, id, message(id, &[])).await;
        }
        healthy(&c).await;
        fake.set(|f| f.fault = Some(Fault::Missing));
        assert_eq!(save(&c, "d", message("d", &[])).await, (true, false));
        until("missing", || c.report(0).contains("disk=missing")).await;
        fake.set(|f| {
            f.files.clear();
            f.fault = Some(Fault::Full);
        });
        until("full", || c.report(0).contains("disk=full")).await;
        fake.set(|f| f.fault = None);
        healthy(&c).await;
        assert_eq!(fake.count(Kind::Session), 4);
    }

    /// C2: an entry that expires during a fault, and has no file after it,
    /// goes away.
    #[tokio::test(flavor = "multi_thread")]
    async fn c2_expiry_during_a_fault() {
        let fake = Fake::default();
        let c = cache(&fake, 1 << 30);
        save(&c, "a", message("a", &[])).await;
        healthy(&c).await;
        fake.set(|f| f.fault = Some(Fault::Io));
        c.advance(86401);
        // Only the recovery starts the next try of the failed deletion.
        let failed = || {
            let mut s = lock(&c.0.state);
            let e = s.entries.get_mut(&sid("a")).unwrap();
            let failed = e.dead && e.retry.is_some();
            if failed {
                e.retry = Some((Instant::now() + RETRY_MAX, RETRY_MAX));
            }
            failed
        };
        until("failed deletion", failed).await;
        until("fault", || c.report(0).contains("disk=io_error")).await;
        fake.set(|f| {
            f.files.clear();
            f.fault = None;
        });
        until("gone", || lock(&c.0.state).entries.is_empty()).await;
        healthy(&c).await;
    }

    /// S2: parallel uploads of one image end in one buffer.
    #[tokio::test(flavor = "multi_thread")]
    async fn s2_parallel_uploads_share_one_buffer() {
        let c = cache(&Fake::default(), 1 << 30);
        for id in ["a", "b"] {
            save(&c, id, message(id, &[&image(1, 9)])).await;
        }
        let (a, b) = (begin(&c, "t", "a").await, begin(&c, "t", "b").await);
        let image = |t: &Turn| t.history.as_ref().unwrap()[0].images[0].1.clone();
        assert!(Arc::ptr_eq(&image(&a), &image(&b)));
    }

    /// S4: a late read of an old file does not touch the newer RAM copy.
    #[tokio::test(flavor = "multi_thread")]
    async fn s4_late_bad_read_keeps_the_newer_session() {
        let fake = Fake::default();
        let c = cache(&fake, 1 << 30);
        let i = image(1, 9);
        save(&c, "s", message("one", &[&i])).await;
        c.forget();
        fake.set(|f| {
            f.files.remove(&iid(&i));
            f.slow = Duration::from_millis(3600);
        });
        let mut turn = begin(&c, "t", "s").await;
        assert!(turn.history.take().is_none());
        fake.set(|f| f.slow = Duration::ZERO);
        let new = vec![message("new", &[]), message("new", &[])];
        assert!(c.commit(turn, new, vec![]).await.0);
        healthy(&c).await;
        assert_eq!(length(&c, "t", "s").await, Some(2));
        c.forget();
        assert_eq!(length(&c, "t", "s").await, Some(2));
    }

    /// T6: a panic in the write of an old version keeps the newer one.
    #[tokio::test(flavor = "multi_thread")]
    async fn t6_panic_keeps_the_newer_version() {
        let fake = Fake::default();
        let c = cache(&fake, 1 << 30);
        healthy(&c).await;
        fake.set(|f| (f.hang, f.panic) = (true, true));
        for n in ["one", "two"] {
            assert_eq!(save(&c, "s", message(n, &[])).await, (true, false));
        }
        fake.set(|f| f.hang = false);
        until("panic", || !c.report(0).contains("panics=0")).await;
        healthy(&c).await;
        assert_eq!(length(&c, "t", "s").await, Some(2));
    }

    /// C2: a clock that was ahead does not extend the life of an entry.
    #[tokio::test(flavor = "multi_thread")]
    async fn c2_clock_was_ahead() {
        for forget in [false, true] {
            let fake = Fake::default();
            let c = cache(&fake, 1 << 30);
            lock(&c.0.state).skew = 400 * 86400;
            save(&c, "s", message("x", &[&image(1, 9)])).await;
            if forget {
                c.forget();
            }
            lock(&c.0.state).skew = 0;
            c.advance(0);
            let now = lock(&c.0.state).now();
            let good = || {
                fake.0
                    .lock()
                    .unwrap()
                    .files
                    .values()
                    .all(|f| f.0.last_use <= now + 1)
            };
            until("file time", good).await;
            assert_eq!(length(&c, "t", "s").await, Some(1));
            c.advance(86402);
            until("expired", || fake.0.lock().unwrap().files.is_empty()).await;
            assert!(lock(&c.0.state).entries.is_empty());
        }
    }

    /// C1: loads from disk obey the RAM limit, but a turn gets all it needs.
    #[tokio::test(flavor = "multi_thread")]
    async fn c1_loads_obey_the_ram_limit() {
        let fake = Fake::default();
        let c = cache(&fake, 1 << 30);
        for n in 0..6 {
            save(&c, &n.to_string(), message("x", &[&image(n, 3000)])).await;
        }
        c.forget();
        lock(&c.0.state).max_ram = 10_000;
        for n in 0..6 {
            assert_eq!(length(&c, "t", &n.to_string()).await, Some(1));
            assert!(lock(&c.0.state).ram <= 10_000);
        }
        c.forget();
        let refs = (0..6).map(|n| image(n, 3000).id).collect();
        let ttl = [Duration::from_secs(86400); 2];
        let turn = c.begin("t", "new", false, refs, ttl).await;
        assert_eq!(turn.media.len(), 6);
        drop(turn);
        c.0.sweep();
        assert!(lock(&c.0.state).ram <= 10_000);
    }

    /// O4: the disk is not ok before the first probe.
    #[tokio::test(flavor = "multi_thread")]
    async fn o4_report_before_the_store_is_open() {
        let fake = Fake::default();
        fake.set(|f| f.closed = true);
        let c = cache(&fake, 1 << 30);
        let (busy, live) = {
            let mut s = lock(&c.0.state);
            // Without this, a test thread that stops for 4 s gets `hung`.
            s.call = None;
            // The lock is busy here, so this is the first snapshot.
            (c.report(0), s.report(0))
        };
        for report in [busy, live] {
            assert!(report.contains("disk=opening"), "{report:?}");
            assert!(
                report.starts_with("restart_safe=no reason=opening"),
                "{report:?}"
            );
        }
        fake.set(|f| f.closed = false);
        until("open", || c.report(0).contains("disk=ok")).await;
        // With RAM only a stop loses the sessions, but no save failed.
        let c = Cache::start(&config("none", "ram"), Box::new(|| None)).unwrap();
        let busy = {
            let _s = lock(&c.0.state);
            c.report(0)
        };
        assert!(
            busy.starts_with("restart_safe=no reason=ram_only") && busy.contains("disk=off"),
            "{busy:?}"
        );
        save(&c, "s", message("x", &[])).await;
        assert!(c.report(0).contains("disk=off"));
        assert_eq!(c.flush(Duration::ZERO).await, (0, 0));
    }

    /// P1: the last upload gives the default type of an image.
    #[tokio::test(flavor = "multi_thread")]
    async fn p1_new_upload_replaces_the_type() {
        let fake = Fake::default();
        let c = cache(&fake, 1 << 30);
        let i = image(1, 9);
        let refs = || HashSet::from([i.id]);
        let ttl = [Duration::from_secs(86400); 2];
        save(&c, "old", message("x", &[&i])).await;
        for (kind, forget) in [("image/webp", false), ("image/gif", true)] {
            if forget {
                c.forget();
            }
            let turn = begin(&c, "t", "s").await;
            let new = Image::new(STANDARD.encode([1; 9]), kind).unwrap();
            let new = c.intern(&turn, new);
            let done = c.commit(turn, vec![message("x", &[&new])], vec![new]).await;
            assert_eq!(done, (true, true));
            // A session with the older buffer does not bring its type back.
            assert_eq!(save(&c, "old", message("y", &[])).await, (true, true));
            for c in [&c, &cache(&fake, 1 << 30)] {
                let turn = c.begin("t", "new", false, refs(), ttl).await;
                assert_eq!(turn.media[&i.id].0, kind);
            }
        }
    }

    /// P1: an empty type or an absent type is the same.
    #[test]
    fn p1_empty_media_type() {
        let i = image(1, 9);
        let part = json!({"type": "image_ref", "sha256": hex::encode(i.id), "media_type": ""});
        let media = Media::from([(i.id, ("image/png".into(), i))]);
        let m = Msg::new(json!({"content": [part]}), &media, &|i| i).unwrap();
        assert!(String::from_utf8_lossy(&m.text).contains("data:image/png;base64,"));
    }
}
