//! Single writer. HEAD is the only commit point. Payloads are never read during replay.
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
    os::unix::{
        fs::{DirBuilderExt, MetadataExt, OpenOptionsExt},
        io::AsRawFd,
    },
    path::{Component, Path, PathBuf},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

fn invalid() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid cache store")
}
fn full() -> io::Error {
    io::ErrorKind::StorageFull.into()
}
fn require(ok: bool) -> io::Result<()> {
    if ok {
        Ok(())
    } else {
        Err(invalid())
    }
}
fn digest(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}
fn now() -> io::Result<Duration> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(io::Error::other)
}
fn json(value: &impl Serialize) -> io::Result<Vec<u8>> {
    Ok(serde_json::to_vec(value)?)
}
fn hash(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}
fn parts(key: &str) -> io::Result<(&str, &str, &str)> {
    let (kind, rest) = key.split_once(':').ok_or_else(invalid)?;
    let (tenant, id) = rest.split_once(':').ok_or_else(invalid)?;
    require(matches!(kind, "s" | "m") && hash(tenant) && hash(id))?;
    Ok((kind, tenant, id))
}
fn private(meta: &fs::Metadata) -> io::Result<()> {
    let mode = if meta.is_dir() {
        0o700
    } else {
        require(meta.is_file() && meta.nlink() == 1)?;
        0o600
    };
    // SAFETY: geteuid has no preconditions.
    require(meta.uid() == unsafe { libc::geteuid() } && meta.mode() & 0o7777 == mode)
}
pub fn sync_dir(path: &Path) -> io::Result<()> {
    let dir = File::open(path)?;
    // SAFETY: dir holds a valid descriptor for this call.
    if unsafe { libc::fsync(dir.as_raw_fd()) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}
pub fn sync_file(file: &File) -> io::Result<()> {
    #[cfg(target_os = "macos")]
    // SAFETY: F_FULLFSYNC takes only the open descriptor and command.
    if unsafe { libc::fcntl(file.as_raw_fd(), libc::F_FULLFSYNC) } < 0 {
        return Err(io::Error::last_os_error());
    }
    #[cfg(not(target_os = "macos"))]
    file.sync_all()?;
    Ok(())
}
#[cfg(any(target_os = "linux", test))]
fn supported_linux_storage(kind: u32) -> bool {
    // ext, XFS, btrfs, ZFS and f2fs. Never infer durability from an overlay.
    matches!(
        kind,
        0xef53 | 0x58465342 | 0x9123683e | 0x2fc12fc1 | 0xf2f52010
    )
}
fn volume(file: &File) -> io::Result<(u64, u64)> {
    let mut info = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: fstatfs writes info on success. The descriptor remains open.
    let info = unsafe {
        if libc::fstatfs(file.as_raw_fd(), info.as_mut_ptr()) != 0 {
            return Err(io::Error::last_os_error());
        }
        info.assume_init()
    };
    #[cfg(target_os = "macos")]
    require(info.f_flags & libc::MNT_LOCAL as u32 != 0)?;
    #[cfg(target_os = "linux")]
    require(supported_linux_storage(info.f_type as u32))?;
    #[cfg(not(any(target_os = "linux", target_os = "macos")))]
    require(false)?;
    let block = info.f_bsize as u64;
    require(block.is_power_of_two())?;
    Ok((block, (info.f_bavail as u64).saturating_mul(block)))
}
fn directory(path: &Path, create: bool) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(m) => {
            require(m.is_dir())?;
            private(&m)
        }
        Err(e) if create && e.kind() == io::ErrorKind::NotFound => {
            fs::DirBuilder::new().mode(0o700).create(path)?;
            sync_dir(path)?;
            sync_dir(path.parent().ok_or_else(invalid)?)
        }
        Err(e) => Err(e),
    }
}
fn root_path(path: &Path, create: bool) -> io::Result<PathBuf> {
    require(
        !path.as_os_str().is_empty()
            && !path.components().any(|c| matches!(c, Component::ParentDir)),
    )?;
    let root: PathBuf = std::env::current_dir()?.join(path).components().collect();
    #[cfg(target_os = "macos")]
    let mut root = root;
    #[cfg(target_os = "macos")]
    for alias in ["/var", "/tmp"] {
        if let Ok(suffix) = root.strip_prefix(alias) {
            root = Path::new("/private").join(&alias[1..]).join(suffix);
            break;
        }
    }
    for ancestor in root
        .ancestors()
        .skip(1)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
    {
        let m = fs::symlink_metadata(ancestor)?;
        // Only trusted owners and sticky shared temporary directories are safe.
        require(
            m.is_dir()
                && (m.uid() == 0 || m.uid() == unsafe { libc::geteuid() })
                && (m.mode() & 0o022 == 0
                    || m.mode() & 0o1000 != 0
                    || m.uid() == 0 && m.mode() & 0o002 == 0),
        )?;
    }
    directory(&root, create)?;
    Ok(root)
}
fn load(path: &Path, limit: u64) -> io::Result<Vec<u8>> {
    let f = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let meta = f.metadata()?;
    private(&meta)?;
    require(meta.is_file() && meta.len() <= limit)?;
    let mut bytes = Vec::new();
    f.take(meta.len()).read_to_end(&mut bytes)?;
    require(bytes.len() as u64 == meta.len())?;
    Ok(bytes)
}
#[derive(Clone, Serialize, Deserialize)]
struct Head {
    format: u32,
    generation: u64,
    index: u64,
    checkpoint: u64,
    index_digest: String,
    sequence: u64,
    tail: String,
}
#[derive(Serialize, Deserialize)]
struct Manifest {
    generation: u64,
    sequence: u64,
    previous: String,
    writes: Vec<(String, Record)>,
    touches: Vec<(String, u64)>,
    removals: Vec<String>,
    time: u64,
}
#[derive(Serialize, Deserialize)]
struct Record {
    revision: u64,
    size: u64,
    checksum: String,
    born: u64,
    expiry: u64,
    used: u64,
}

pub struct Disk {
    root: PathBuf,
    lock: File,
    head: Head,
    records: HashMap<String, Record>,
    max: u64,
    min_free: u64,
    block: u64,
    used: u64,
    replay_limit: u64,
    replay_bytes: u64,
    // Retain superseded payloads until the next checkpoint covers their manifests.
    retired: Vec<PathBuf>,
    garbage: VecDeque<PathBuf>,
    uncertain: bool,
    #[cfg(test)]
    fail_after_head: bool,
}

impl Disk {
    #[cfg(test)]
    pub fn open(root: &Path, max_bytes: u64) -> io::Result<Self> {
        let expected = Self::load_head(root).ok().map(|h| h.generation);
        Self::open_with_limits(root, max_bytes, 0, 64 << 20, expected)
    }
    pub fn open_with_limits(
        root: &Path,
        max: u64,
        min_free: u64,
        replay_limit: u64,
        expected_generation: Option<u64>,
    ) -> io::Result<Self> {
        let mut disk = Self::open_checked(root, max, min_free, replay_limit, expected_generation)?;
        disk.cleanup()?;
        disk.reserve(0)?;
        Ok(disk)
    }
    pub fn open_offline(
        root: &Path,
        max: u64,
        min_free: u64,
        replay_limit: u64,
        expected_generation: u64,
    ) -> io::Result<Self> {
        Self::open_checked(root, max, min_free, replay_limit, Some(expected_generation))
    }
    pub fn drain_garbage(&mut self) -> io::Result<()> {
        self.check()?;
        while !self.garbage.is_empty() {
            self.cleanup()?;
        }
        Ok(())
    }
    fn open_checked(
        root: &Path,
        max: u64,
        min_free: u64,
        replay_limit: u64,
        expected_generation: Option<u64>,
    ) -> io::Result<Self> {
        let root = root_path(root, expected_generation.is_none())?;
        let (block, available) = volume(&File::open(&root)?)?;
        if max < block * 18 || replay_limit == 0 {
            return Err(full());
        }
        let fresh = fs::read_dir(&root)?.next().transpose()?.is_none();
        require(fresh == expected_generation.is_none())?;
        if fresh && available < min_free.checked_add(10 * block).ok_or_else(full)? {
            return Err(full());
        }
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(fresh)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
            .mode(0o600)
            .open(root.join("LOCK"))?;
        private(&lock.metadata()?)?;
        // SAFETY: lock owns the descriptor until Disk is dropped.
        if unsafe { libc::flock(lock.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) } != 0 {
            return Err(io::Error::last_os_error());
        }
        let head = if fresh {
            sync_file(&lock)?;
            sync_dir(&root)?;
            Head {
                format: 1,
                generation: now()?.as_nanos().try_into().map_err(|_| invalid())?,
                index: 0,
                checkpoint: 0,
                index_digest: String::new(),
                sequence: 0,
                tail: String::new(),
            }
        } else {
            let existing = Self::load_head(&root)?;
            require(Some(existing.generation) == expected_generation)?;
            existing
        };
        let mut disk = Self {
            root,
            lock,
            head,
            records: HashMap::new(),
            max,
            min_free,
            block,
            used: 0,
            replay_limit,
            replay_bytes: 0,
            retired: vec![],
            garbage: VecDeque::new(),
            uncertain: false,
            #[cfg(test)]
            fail_after_head: false,
        };
        if fresh {
            disk.used = 2 * block;
            disk.reserve(8 * block)?;
            disk.checkpoint()?
        } else {
            disk.recover()?
        }
        disk.inventory()?;
        Ok(disk)
    }
    fn load_head(root: &Path) -> io::Result<Head> {
        let bytes = load(&root.join("HEAD"), 4096)?;
        let (h, checksum): (Head, String) = serde_json::from_slice(&bytes)?;
        require(json(&(&h, &checksum))? == bytes)?;
        require(
            h.format == 1
                && h.generation != 0
                && h.index > 0
                && h.sequence
                    .checked_sub(h.checkpoint)
                    .is_some_and(|n| n <= 1024)
                && digest(&json(&h)?) == checksum,
        )?;
        Ok(h)
    }
    fn check(&self) -> io::Result<()> {
        require(!self.uncertain)?;
        directory(&self.root, false)?;
        let m = fs::symlink_metadata(self.root.join("LOCK"))?;
        private(&m)?;
        let lock = self.lock.metadata()?;
        require(m.dev() == lock.dev() && m.ino() == lock.ino())
    }
    pub fn generation(&self) -> u64 {
        self.head.generation
    }
    pub fn last_use(&self, key: &str) -> u64 {
        self.records.get(key).map_or(0, |r| r.used)
    }
    pub fn entries(&self) -> Vec<(String, u64, u64, u64)> {
        self.records
            .iter()
            .map(|(k, r)| (k.clone(), r.size, r.born, r.expiry))
            .collect()
    }
    fn base(&self) -> PathBuf {
        self.root.join(format!("g{:020}", self.generation()))
    }
    fn index_path(&self, index: u64) -> PathBuf {
        self.base().join(format!("index/{index:020}.jsonl"))
    }
    fn manifest_path(&self, seq: u64) -> PathBuf {
        self.base().join(format!("commits/{seq:020}.json"))
    }
    fn payload(&self, key: &str, rev: u64) -> io::Result<PathBuf> {
        let (kind, t, id) = parts(key)?;
        let (dir, ext) = if kind == "s" {
            ("sessions", "json")
        } else {
            ("media", "url")
        };
        Ok(self
            .base()
            .join(dir)
            .join(&t[..2])
            .join(t)
            .join(&id[..2])
            .join(id)
            .join(format!("{rev:020}.{ext}")))
    }
    fn parents(&mut self, path: &Path) -> io::Result<()> {
        let mut p = self.root.clone();
        for part in path
            .parent()
            .unwrap()
            .strip_prefix(&self.root)
            .map_err(|_| invalid())?
        {
            p.push(part);
            let missing = !p.try_exists()?;
            if missing {
                let parent = p.parent().ok_or_else(invalid)?;
                let before = self.charge(&fs::symlink_metadata(parent)?);
                directory(&p, true)?;
                self.adjust_directory(parent, before)?;
                self.used = self
                    .used
                    .checked_add(self.charge(&fs::symlink_metadata(&p)?))
                    .ok_or_else(full)?;
            } else {
                directory(&p, false)?;
            }
        }
        Ok(())
    }
    fn checked_load(&self, path: &Path, limit: u64, checksum: &str) -> io::Result<Vec<u8>> {
        for dir in path
            .ancestors()
            .skip(1)
            .take_while(|p| *p != self.root)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
        {
            directory(dir, false)?
        }
        let data = load(path, limit)?;
        require(digest(&data) == checksum)?;
        Ok(data)
    }
    pub fn read(&self, key: &str) -> io::Result<Vec<u8>> {
        self.check()?;
        let r = self.records.get(key).ok_or(io::ErrorKind::NotFound)?;
        let bytes = self
            .checked_load(&self.payload(key, r.revision)?, r.size, &r.checksum)
            .map_err(|e| {
                if e.kind() == io::ErrorKind::NotFound {
                    invalid()
                } else {
                    e
                }
            })?;
        require(bytes.len() as u64 == r.size)?;
        Ok(bytes)
    }
    fn recover(&mut self) -> io::Result<()> {
        let index = self.checked_load(
            &self.index_path(self.head.index),
            self.max,
            &self.head.index_digest,
        )?;
        let mut lines = index.split(|b| *b == b'\n');
        let (generation, seq, mut previous): (u64, u64, String) =
            serde_json::from_slice(lines.next().ok_or_else(invalid)?)?;
        require(
            generation == self.generation()
                && seq == self.head.checkpoint
                && if seq == 0 {
                    previous.is_empty()
                } else {
                    hash(&previous)
                },
        )?;
        let clock = now()?.as_secs();
        for line in lines.filter(|l| !l.is_empty()) {
            let (key, r): (String, Record) = serde_json::from_slice(line)?;
            parts(&key)?;
            require(
                r.revision > 0
                    && r.revision <= seq
                    && r.size <= self.max
                    && hash(&r.checksum)
                    && r.used <= clock
                    && r.born <= clock,
            )?;
            require(self.records.insert(key, r).is_none())?;
        }
        if self.head.sequence > 0 {
            directory(&self.base().join("commits"), false)?;
        }
        // Even a fully covered tail must exist and match the index header.
        if seq > 0 && seq == self.head.sequence {
            let bytes =
                self.checked_load(&self.manifest_path(seq), self.replay_limit, &previous)?;
            let tail: Manifest = serde_json::from_slice(&bytes)?;
            require(tail.generation == generation && tail.sequence == seq && tail.time <= clock)?;
            self.validate(&tail)?;
        }
        for n in seq..self.head.sequence {
            let path = self.manifest_path(n + 1);
            let data = load(&path, self.replay_limit - self.replay_bytes)?;
            self.replay_bytes += data.len() as u64;
            let m: Manifest = serde_json::from_slice(&data)?;
            require(
                m.generation == generation
                    && m.sequence == n + 1
                    && m.previous == previous
                    && m.time <= clock,
            )?;
            self.validate(&m)?;
            self.apply(m);
            previous = digest(&data);
        }
        require(previous == self.head.tail)
    }
    fn validate(&self, m: &Manifest) -> io::Result<()> {
        let mut keys = HashSet::new();
        for (key, r) in &m.writes {
            parts(key)?;
            require(
                keys.insert(key)
                    && r.revision == m.sequence
                    && hash(&r.checksum)
                    && r.born <= m.time
                    && r.used == m.time,
            )?;
        }
        for (key, _) in &m.touches {
            require(keys.insert(key) && self.records.contains_key(key))?;
        }
        for key in &m.removals {
            parts(key)?;
            require(keys.insert(key))?;
        }
        Ok(())
    }
    fn apply(&mut self, m: Manifest) {
        for key in m.removals.iter().chain(m.writes.iter().map(|w| &w.0)) {
            if let Some(old) = self.records.remove(key) {
                self.retired
                    .push(self.payload(key, old.revision).expect("validated key"))
            }
        }
        self.records.extend(m.writes);
        for (key, expiry) in m.touches {
            let r = self.records.get_mut(&key).expect("validated touch");
            r.expiry = expiry;
            r.used = m.time;
        }
    }
    fn round(&self, n: u64) -> u64 {
        n.max(1).div_ceil(self.block).saturating_mul(self.block)
    }
    fn charge(&self, m: &fs::Metadata) -> u64 {
        self.round(m.len()).max(m.blocks().saturating_mul(512))
    }
    fn reserve(&self, n: u64) -> io::Result<()> {
        if n > self.max.saturating_sub(self.used)
            || self.used > self.max
            || volume(&self.lock)?.1 < n.checked_add(self.min_free).ok_or_else(full)?
        {
            Err(full())
        } else {
            Ok(())
        }
    }
    // Count file allocations at open without reading payload contents. Only files
    // in the active generation with store-generated names can be garbage.
    fn inventory(&mut self) -> io::Result<()> {
        let mut live = HashSet::from([
            self.root.join("HEAD"),
            self.root.join("LOCK"),
            self.index_path(self.head.index),
        ]);
        for n in self.head.checkpoint..self.head.sequence {
            live.insert(self.manifest_path(n + 1));
        }
        if self.head.sequence > 0 {
            live.insert(self.manifest_path(self.head.sequence));
        }
        for (k, r) in &self.records {
            live.insert(self.payload(k, r.revision)?);
        }
        live.extend(self.retired.iter().cloned());
        let mut stack = vec![self.root.clone()];
        self.used = self.charge(&fs::symlink_metadata(&self.root)?);
        let device = self.lock.metadata()?.dev();
        while let Some(dir) = stack.pop() {
            for entry in fs::read_dir(&dir)? {
                let path = entry?.path();
                let m = fs::symlink_metadata(&path)?;
                private(&m)?;
                require(m.dev() == device)?;
                self.used = self.used.checked_add(self.charge(&m)).ok_or_else(full)?;
                let first = path
                    .strip_prefix(&self.root)
                    .map_err(|_| invalid())?
                    .iter()
                    .next()
                    .ok_or_else(invalid)?;
                let base = self.root.join(first);
                if m.is_dir() {
                    let generation = first
                        .to_str()
                        .and_then(|s| s.strip_prefix('g'))
                        .filter(|s| s.len() == 20 && s.bytes().all(|b| b.is_ascii_digit()))
                        .and_then(|s| s.parse::<u64>().ok())
                        .ok_or_else(invalid)?;
                    require(
                        generation > 0
                            && generation <= self.generation().saturating_add(1)
                            && path.strip_prefix(&base).unwrap().components().count() <= 5,
                    )?;
                    stack.push(path)
                } else if !live.contains(&path)
                    && (path == self.root.join(".pending") || orphan(&base, &path))
                {
                    self.garbage.push_back(path)
                }
            }
        }
        Ok(())
    }
    fn adjust_directory(&mut self, path: &Path, before: u64) -> io::Result<()> {
        let after = self.charge(&fs::symlink_metadata(path)?);
        self.used = self
            .used
            .checked_sub(before)
            .ok_or_else(invalid)?
            .checked_add(after)
            .ok_or_else(full)?;
        Ok(())
    }
    fn unlink(&mut self, path: &Path) -> io::Result<u64> {
        let parent = path.parent().ok_or_else(invalid)?;
        for dir in parent
            .ancestors()
            .take_while(|p| *p != self.root)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
        {
            directory(dir, false)?;
        }
        let m = match fs::symlink_metadata(path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(0),
            other => other?,
        };
        private(&m)?;
        require(m.is_file())?;
        let before = self.charge(&fs::symlink_metadata(parent)?);
        fs::remove_file(path)?;
        sync_dir(parent)?;
        let n = self.charge(&m);
        self.used = self.used.checked_sub(n).ok_or_else(invalid)?;
        self.adjust_directory(parent, before)?;
        Ok(n)
    }
    fn cleanup(&mut self) -> io::Result<()> {
        require(!self.uncertain)?;
        let start = Instant::now();
        let mut bytes = 0;
        for _ in 0..64 {
            let Some(path) = self.garbage.pop_front() else {
                break;
            };
            bytes += self.unlink(&path)?;
            if bytes >= 64 << 20 || start.elapsed() >= Duration::from_millis(20) {
                break;
            }
        }
        Ok(())
    }
    fn publish(&mut self, path: &Path, data: &[u8]) -> io::Result<()> {
        self.parents(path)?;
        let parent = path.parent().unwrap();
        let tmp = parent.join(".pending");
        let head = path == self.root.join("HEAD");
        for target in [&tmp as &Path, path] {
            if target.try_exists()? && !(head && target == path) {
                // A failed publication may leave a file at the next sequence.
                self.garbage.retain(|p| p != target);
                self.unlink(target)?;
            }
        }
        let before = self.charge(&fs::symlink_metadata(parent)?);
        let mut f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&tmp)?;
        let result = (|| -> io::Result<()> {
            private(&f.metadata()?)?;
            f.write_all(data)?;
            sync_file(&f)?;
            let charge = self.charge(&f.metadata()?);
            if self.used.checked_add(charge).ok_or_else(full)? > self.max
                || volume(&self.lock)?.1 < self.min_free
            {
                return Err(full());
            }
            let old = if head && path.try_exists()? {
                self.charge(&fs::symlink_metadata(path)?)
            } else {
                0
            };
            fs::rename(&tmp, path)?;
            self.used = self.used + charge - old;
            if head {
                self.uncertain = true;
                #[cfg(test)]
                if self.fail_after_head {
                    return Err(full());
                }
            }
            sync_dir(parent)?;
            self.adjust_directory(parent, before)?;
            self.reserve(0)?;
            self.uncertain = false;
            Ok(())
        })();
        if self.uncertain {
            // HEAD moved. The caller must stop serving cached state until recovery.
            return Err(io::Error::other("uncertain cache commit"));
        }
        if result.is_err() && tmp.try_exists()? {
            self.used += self.charge(&f.metadata()?);
            self.garbage.push_back(tmp)
        }
        result
    }
    fn switch(&mut self, next: Head) -> io::Result<()> {
        let data = json(&(&next, digest(&json(&next)?)))?;
        self.publish(&self.root.join("HEAD"), &data)?;
        self.head = next;
        Ok(())
    }
    pub fn reset(&mut self) -> io::Result<u64> {
        self.check()?;
        require(json(&Self::load_head(&self.root)?)? == json(&self.head)?)?;
        let generation = self.generation().checked_add(1).ok_or_else(invalid)?;
        let data = format!("[{generation},0,\"\"]\n");
        let next = Head {
            format: 1,
            generation,
            index: 1,
            checkpoint: 0,
            sequence: 0,
            tail: String::new(),
            index_digest: digest(data.as_bytes()),
        };
        self.reserve(5 * self.block)?;
        let index = self
            .root
            .join(format!("g{generation:020}/index/{:020}.jsonl", next.index));
        self.publish(&index, data.as_bytes())?;
        self.switch(next)?;
        self.records.clear();
        self.retired.clear();
        self.replay_bytes = 0;
        // Reopen inventories the old generation for bounded cleanup after marker update.
        Ok(generation)
    }
    pub fn checkpoint(&mut self) -> io::Result<()> {
        self.check()?;
        if self.head.index != 0 {
            require(json(&Self::load_head(&self.root)?)? == json(&self.head)?)?;
        }
        let mut next = self.head.clone();
        next.index = next.index.checked_add(1).ok_or_else(invalid)?;
        next.checkpoint = next.sequence;
        let mut data = json(&(next.generation, next.checkpoint, &next.tail))?;
        for row in &self.records {
            data.push(b'\n');
            serde_json::to_writer(&mut data, &row)?;
        }
        data.push(b'\n');
        next.index_digest = digest(&data);
        self.reserve(self.round(data.len() as u64) + 3 * self.block)?;
        self.publish(&self.index_path(next.index), &data)?;
        let old = self.head.clone();
        self.switch(next)?;
        self.replay_bytes = 0;
        if old.index > 0 {
            self.garbage.push_back(self.index_path(old.index));
        }
        // A checkpoint tail is retained until the next checkpoint.
        for seq in old.checkpoint.max(1)..old.sequence {
            self.garbage.push_back(self.manifest_path(seq))
        }
        self.garbage.extend(self.retired.drain(..));
        Ok(())
    }
    pub fn commit(
        &mut self,
        writes: Vec<(String, Vec<u8>, u64, u64)>,
        touches: Vec<(String, u64)>,
        removals: Vec<String>,
    ) -> io::Result<()> {
        self.check()?;
        require(json(&Self::load_head(&self.root)?)? == json(&self.head)?)?;
        self.cleanup()?;
        let sequence = self.head.sequence.checked_add(1).ok_or_else(invalid)?;
        let time = now()?.as_secs();
        let mut m = Manifest {
            generation: self.generation(),
            sequence,
            time,
            previous: self.head.tail.clone(),
            writes: Vec::new(),
            touches,
            removals,
        };
        let mut peak = 4 * self.block;
        for (key, data, born, expiry) in &writes {
            let size = data.len() as u64;
            peak = peak
                .checked_add(self.round(size) + 6 * self.block)
                .ok_or_else(full)?;
            if peak > self.max {
                return Err(full());
            }
            m.writes.push((
                key.clone(),
                Record {
                    revision: sequence,
                    size,
                    checksum: digest(data),
                    born: *born,
                    expiry: *expiry,
                    used: time,
                },
            ));
        }
        self.validate(&m)?;
        let data = json(&m)?;
        let len = data.len() as u64;
        if len > self.replay_limit {
            return Err(full());
        }
        // Always leave room for a replacement metadata snapshot plus HEAD.
        peak = peak
            .checked_add(
                self.round(len)
                    + self.round(256 + 512 * (self.records.len() + writes.len()) as u64),
            )
            .ok_or_else(full)?;
        if self.head.sequence - self.head.checkpoint >= 1024
            || self.replay_bytes > self.replay_limit - len
            || (self.replay_bytes != 0 && self.reserve(peak).is_err())
        {
            self.checkpoint()?;
            self.cleanup()?;
        }
        self.reserve(peak)?;
        let mut staged = Vec::new();
        let result = (|| -> io::Result<()> {
            for (key, bytes, _, _) in writes {
                let p = self.payload(&key, sequence)?;
                self.publish(&p, &bytes)?;
                staged.push(p);
            }
            let manifest = self.manifest_path(sequence);
            self.publish(&manifest, &data)?;
            staged.push(manifest);
            let mut next = self.head.clone();
            next.sequence = sequence;
            next.tail = digest(&data);
            self.switch(next)
        })();
        if let Err(e) = result {
            if !self.uncertain {
                self.garbage.extend(staged)
            }
            return Err(e);
        }
        self.apply(m);
        self.replay_bytes += len;
        Ok(())
    }
}
fn orphan(base: &Path, path: &Path) -> bool {
    let Ok(rel) = path.strip_prefix(base) else {
        return false;
    };
    let parts: Vec<_> = rel.iter().map(|p| p.to_str().unwrap_or("")).collect();
    let named = |name: &str, ext: &str| {
        name == ".pending"
            || name
                .strip_suffix(ext)
                .is_some_and(|n| n.len() == 20 && n.bytes().all(|b| b.is_ascii_digit()))
    };
    match parts.as_slice() {
        ["index", f] => named(f, ".jsonl"),
        ["commits", f] => named(f, ".json"),
        [kind, a, t, b, id, f] => {
            hash(t)
                && hash(id)
                && *a == &t[..2]
                && *b == &id[..2]
                && match *kind {
                    "sessions" => named(f, ".json"),
                    "media" => named(f, ".url"),
                    _ => false,
                }
        }
        _ => false,
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    const MAX: u64 = 8 << 20;
    struct Temp(PathBuf);
    impl Temp {
        fn new() -> Self {
            let path = std::env::temp_dir().canonicalize().unwrap().join(format!(
                "delta-test-{:?}-{}-{}",
                std::thread::current().id(),
                std::process::id(),
                SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .unwrap()
                    .as_nanos()
            ));
            fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
            Self(path)
        }
    }
    impl Drop for Temp {
        fn drop(&mut self) {
            fs::remove_dir_all(&self.0).unwrap()
        }
    }
    fn key(kind: char) -> String {
        format!("{kind}:{}:{}", "a".repeat(64), "b".repeat(64))
    }
    #[test]
    fn linux_storage_allowlist() {
        for kind in [0x01021994, 0x794c7630, 0x6969, 0, u32::MAX] {
            assert!(!supported_linux_storage(kind));
        }
        for kind in [0xef53, 0x58465342, 0x9123683e, 0x2fc12fc1, 0xf2f52010] {
            assert!(supported_linux_storage(kind));
        }
    }
    #[test]
    fn uncertain_head_blocks_operations_until_recovery() -> io::Result<()> {
        let Temp(ref root) = Temp::new();
        let mut disk = Disk::open(root, MAX)?;
        let generation = disk.generation();
        let s = key('s');
        disk.fail_after_head = true;
        let error = disk
            .commit(vec![(s.clone(), vec![42], 1, 20)], vec![], vec![])
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Other);
        assert!(disk.uncertain);
        assert!(disk.read(&s).is_err());
        assert!(disk.cleanup().is_err());
        assert!(disk.commit(vec![], vec![], vec![]).is_err());
        drop(disk);
        let recovered = Disk::open_with_limits(root, MAX, 0, MAX, Some(generation))?;
        assert_eq!(recovered.read(&s)?, [42]);
        Ok(())
    }
    #[test]
    fn identity_required_before_cleanup() -> io::Result<()> {
        let Temp(ref root) = Temp::new();
        let disk = Disk::open(root, MAX)?;
        let generation = disk.generation();
        let pending = root.join(".pending");
        fs::copy(root.join("HEAD"), &pending)?;
        drop(disk);
        for expected in [None, Some(generation + 1)] {
            assert!(Disk::open_with_limits(root, MAX, 0, MAX, expected).is_err());
            assert!(pending.exists());
        }
        let mut offline = Disk::open_offline(root, MAX, 0, MAX, generation)?;
        assert!(pending.exists());
        offline.drain_garbage()?;
        assert!(!pending.exists());
        Ok(())
    }
    #[test]
    fn reset_retains_lock_and_publishes_empty_generation() -> io::Result<()> {
        let Temp(ref root) = Temp::new();
        let mut disk = Disk::open(root, MAX)?;
        let old = disk.generation();
        let s = key('s');
        disk.commit(vec![(s.clone(), vec![1], 1, 20)], vec![], vec![])?;
        let payload = disk.payload(&s, 1)?;
        let next = disk.reset()?;
        assert_eq!(next, old + 1);
        assert!(disk.entries().is_empty());
        assert!(Disk::open_offline(root, MAX, 0, MAX, next).is_err());
        drop(disk);
        assert!(Disk::open_offline(root, MAX, 0, MAX, old).is_err());
        let mut reopened = Disk::open_offline(root, MAX, 0, MAX, next)?;
        assert_eq!(reopened.head.sequence, 0);
        assert_eq!(
            reopened.read(&s).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        reopened.drain_garbage()?;
        assert!(!payload.exists());
        reopened.commit(vec![(s.clone(), vec![2], 1, 20)], vec![], vec![])?;
        assert_eq!(reopened.read(&s)?, [2]);
        Ok(())
    }
    #[test]
    fn restart_rotation_and_integrity() -> io::Result<()> {
        let Temp(ref root) = Temp::new();
        let mut disk = Disk::open(root, MAX)?;
        assert!(Disk::open(root, MAX).is_err());
        let s = key('s');
        let m = key('m');
        disk.commit(
            vec![
                (s.clone(), b"old".to_vec(), 1, 20),
                (m.clone(), b"url".to_vec(), 1, 20),
            ],
            vec![],
            vec![],
        )?;
        disk.checkpoint()?;
        disk.commit(vec![], vec![(s.clone(), 35)], vec![m.clone()])?;
        drop(disk);
        let mut disk = Disk::open(root, MAX)?;
        assert_eq!(disk.entries(), vec![(s.clone(), 3, 1, 35)]);
        assert_eq!(disk.read(&s)?, b"old");
        assert!(disk.read(&m).is_err());
        assert_eq!(
            disk.commit(
                vec![(s.clone(), vec![0; MAX as usize], 1, 40)],
                vec![],
                vec![]
            )
            .unwrap_err()
            .kind(),
            io::ErrorKind::StorageFull
        );
        assert_eq!(disk.read(&s)?, b"old");
        fs::write(disk.payload(&s, 1)?, b"bad")?;
        disk.checkpoint()?;
        let tail = disk.manifest_path(2);
        drop(disk);
        let disk = Disk::open(root, MAX)?;
        assert!(disk.read(&s).is_err());
        drop(disk);
        fs::remove_file(tail)?;
        assert!(Disk::open(root, MAX).is_err());
        Ok(())
    }
    #[test]
    fn replay_gap_blocks_cleanup_and_reuse() -> io::Result<()> {
        let Temp(ref root) = Temp::new();
        let mut disk = Disk::open(root, MAX)?;
        let s = key('s');
        for value in 1..=2 {
            disk.commit(vec![(s.clone(), vec![value], 1, 20)], vec![], vec![])?;
        }
        let first = disk.manifest_path(1);
        let orphan = disk.manifest_path(3);
        let covered = disk.payload(&s, 1)?;
        fs::copy(&first, &orphan)?;
        let saved = root.join("saved");
        fs::rename(&first, &saved)?;
        drop(disk);
        assert!(Disk::open(root, MAX).is_err());
        assert!(orphan.exists());
        fs::rename(saved, first)?;
        let mut disk = Disk::open(root, MAX)?;
        assert!(!orphan.exists());
        assert!(covered.exists());
        assert_eq!(disk.read(&s)?, [2]);
        disk.checkpoint()?;
        while !disk.garbage.is_empty() {
            disk.cleanup()?;
        }
        assert!(!covered.exists());
        let used = disk.used;
        disk.inventory()?;
        assert_eq!(used, disk.used);
        Ok(())
    }
    #[test]
    fn lock_replacement_and_free_space() -> io::Result<()> {
        let Temp(ref root) = Temp::new();
        assert!(Disk::open_with_limits(root, MAX, u64::MAX, MAX, None).is_err());
        assert!(!root.join("LOCK").exists());
        let mut disk = Disk::open(root, MAX)?;
        fs::rename(root.join("LOCK"), root.join("old"))?;
        fs::copy(root.join("old"), root.join("LOCK"))?;
        assert!(disk.commit(vec![], vec![], vec![]).is_err());
        Ok(())
    }
    #[test]
    fn unsafe_path_and_damaged_head() -> io::Result<()> {
        let Temp(ref root) = Temp::new();
        std::os::unix::fs::symlink(root, root.join("link"))?;
        assert!(Disk::open(&root.join("link/cache"), MAX).is_err());
        assert!(!root.join("cache").exists());
        fs::remove_file(root.join("link"))?;
        let mut disk = Disk::open(root, MAX)?;
        assert!(disk
            .commit(vec![("s:../../bad".into(), vec![1], 1, 3)], vec![], vec![])
            .is_err());
        drop(disk);
        fs::write(root.join("HEAD"), b"broken")?;
        assert!(Disk::open(root, MAX).is_err());
        Ok(())
    }
}
