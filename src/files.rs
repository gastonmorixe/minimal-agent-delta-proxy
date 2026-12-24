//! The disk engine: one self-verifying file per session and per image (S1).
//!
//! Layout: `<store>/{LOCK,ID}` and `<store>/<tenant>/{s,i}<id>[.tmp]`. One
//! directory per tenant, so a purge needs no index and no header.
//!
//! Header, 256 bytes, little endian: magic 8, version 4, kind 4, tenant 32,
//! id 32, created 8, ttl 8, payload length 8, payload SHA-256 32, zeros up to
//! 224, then the SHA-256 of the first 224 bytes.

use crate::store::{Entry, Fault, Key, Kind, Space, Store, Times, Written};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::ffi::CString;
use std::fs::{self, DirBuilder, File, Metadata, OpenOptions, Permissions, TryLockError};
use std::io::{self, ErrorKind, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, FileExt, MetadataExt, OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const HEADER: usize = 256;
const SUM_AT: usize = 224;
const MAGIC: &[u8; 8] = b"DPXCACHE";
/// Format version. 2: a session payload is the texts, then the JSON index,
/// then the index length (todo 006). A version 1 file is a clean miss (S4).
const VERSION: u32 = 2;
const LOCK_TEXT: &[u8] = b"delta-proxy store 1\n";
const BATCH: usize = 256;
const FUTURE_SECS: u64 = 300;
pub const LOCK: &str = "LOCK";
pub const ID: &str = "ID";
pub const ID_TMP: &str = "ID.tmp";
pub const PROBE: &str = "PROBE.tmp";

// Fault points, debug builds only. Set DELTA_PROXY_FAULT to
// `<step>.<before|after>[#<n>]=<mode>`. `#<n>` selects only the n-th hit.
// Steps:
//   data.{mkdir,write,sync,rename,dirsync,unlink,rmdir}  session and image files
//   data.look                                            between S6 check and unlink
//   marker.{write,sync,rename,dirsync,unlink}            marker in the proxy home
//   id.{write,sync,rename,dirsync,unlink}                store ID file
//   lock.{create,write,unlink}                           LOCK file
//   root.{mkdir,rmdir,dirsync}                           store directory
//   probe.{write,sync,rename,unlink}                     test write
//   purge.{dirsync,fullsync}                             end of a purge or reset
// Modes: `error` (I/O error), `full` (no space), `abort` (SIGKILL, so macOS
// writes no crash report), `block:<path>` (makes `<path>.reached`, then waits
// until `<path>` exists). `*.unlink` is hit only when there is a file.
#[cfg(debug_assertions)]
fn point(name: &str, side: &str) -> io::Result<()> {
    use std::sync::atomic::{AtomicU32, Ordering};
    static HITS: AtomicU32 = AtomicU32::new(0);
    let Ok(spec) = std::env::var("DELTA_PROXY_FAULT") else {
        return Ok(());
    };
    let (at, mode) = spec.split_once('=').unwrap_or((&spec, "error"));
    let (at, nth) = at.split_once('#').unwrap_or((at, ""));
    if at.strip_prefix(name).and_then(|r| r.strip_prefix('.')) != Some(side) {
        return Ok(());
    }
    let hit = HITS.fetch_add(1, Ordering::SeqCst) + 1;
    if !nth.is_empty() && nth.parse() != Ok(hit) {
        return Ok(());
    }
    match mode {
        "abort" => {
            // SAFETY: a signal to this process has no memory preconditions.
            unsafe { libc::kill(libc::getpid(), libc::SIGKILL) };
            loop {
                std::thread::park()
            }
        }
        "full" => Err(ErrorKind::StorageFull.into()),
        _ => match mode.strip_prefix("block:") {
            Some(path) => {
                File::create(format!("{path}.reached"))?;
                while !Path::new(path).exists() {
                    std::thread::sleep(Duration::from_millis(5));
                }
                Ok(())
            }
            None => Err(io::Error::other("fault point")),
        },
    }
}
#[cfg(not(debug_assertions))]
#[inline(always)]
fn point(_: &str, _: &str) -> io::Result<()> {
    Ok(())
}

pub fn step<T>(name: &str, f: impl FnOnce() -> io::Result<T>) -> io::Result<T> {
    point(name, "before")?;
    let value = f()?;
    point(name, "after")?;
    Ok(value)
}

/// For the store level. The fault of a single file goes through `Files::fail`.
impl From<io::Error> for Fault {
    fn from(e: io::Error) -> Self {
        match e.kind() {
            ErrorKind::StorageFull | ErrorKind::QuotaExceeded => Fault::Full,
            ErrorKind::NotFound | ErrorKind::NotADirectory => Fault::Missing,
            ErrorKind::InvalidData => Fault::Foreign,
            _ => Fault::Io,
        }
    }
}

pub fn ensure(ok: bool, kind: ErrorKind) -> io::Result<()> {
    if ok {
        Ok(())
    } else {
        Err(kind.into())
    }
}
/// Longest file name: `i` or `s`, 64 hex digits, `.tmp`, and the NUL.
const FILE_NAME_MAX: usize = 1 + 64 + 4;
const HEX: &[u8; 16] = b"0123456789abcdef";

/// Write the NUL terminated file name of `key` into `buf` (no allocation).
/// `buf` must hold `FILE_NAME_MAX + 1` bytes.
fn file_name_c(key: &Key, tmp: bool, buf: &mut [u8; FILE_NAME_MAX + 1]) {
    let kind = match key.kind {
        Kind::Session => b's',
        Kind::Image => b'i',
    };
    buf[0] = kind;
    for (i, b) in key.id.iter().enumerate() {
        buf[1 + 2 * i] = HEX[(b >> 4) as usize];
        buf[2 + 2 * i] = HEX[(b & 0xf) as usize];
    }
    let mut n = 65;
    if tmp {
        buf[n..n + 4].copy_from_slice(b".tmp");
        n += 4;
    }
    buf[n] = 0;
}

/// The file name of a key inside its tenant directory.
fn file_name(key: &Key, tmp: bool) -> String {
    let kind = match key.kind {
        Kind::Session => 's',
        Kind::Image => 'i',
    };
    let end = if tmp { ".tmp" } else { "" };
    format!("{kind}{}{end}", hex::encode(key.id))
}
/// `fstat` of a descriptor. `stat` has the same fields and layout as
/// `Metadata` on macOS and Linux, so the two are read the same way.
fn fd_stat(fd: RawFd) -> io::Result<libc::stat> {
    let mut st = std::mem::MaybeUninit::<libc::stat>::uninit();
    // SAFETY: `fstat` fills `st` on success and `fd` is a valid descriptor.
    if unsafe { libc::fstat(fd, st.as_mut_ptr()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: `fstat` returned 0, so `st` is initialised.
    Ok(unsafe { st.assume_init() })
}
fn own(m: &Metadata) -> bool {
    // SAFETY: geteuid has no preconditions.
    m.uid() == unsafe { libc::geteuid() }
}
fn plain(m: &Metadata) -> bool {
    own(m) && m.is_file() && m.nlink() == 1
}
/// `None` when the path is absent. Never follows a symlink.
pub fn stat(path: &Path) -> io::Result<Option<Metadata>> {
    match fs::symlink_metadata(path) {
        Ok(m) => Ok(Some(m)),
        Err(e) if matches!(e.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory) => Ok(None),
        Err(e) => Err(e),
    }
}
pub fn private(m: &Metadata) -> bool {
    let mode = if m.is_dir() { 0o700 } else { 0o600 };
    m.mode() & 0o7777 == mode && (plain(m) || own(m) && m.is_dir())
}
/// Our own object. Sets the private mode again: a restore or a `chmod -R` can
/// change it. `PermissionDenied`: a symlink, a hard link or another owner.
pub fn ours(path: &Path, dir: bool) -> io::Result<Option<Metadata>> {
    let Some(m) = stat(path)? else {
        return Ok(None);
    };
    let (good, mode) = match dir {
        true => (own(&m) && m.is_dir(), 0o700),
        false => (plain(&m), 0o600),
    };
    ensure(good, ErrorKind::PermissionDenied)?;
    if !private(&m) {
        fs::set_permissions(path, Permissions::from_mode(mode))?;
    }
    Ok(Some(m))
}
fn inode(m: &Metadata) -> (u64, u64) {
    (m.dev(), m.ino())
}
fn blocks(m: &Metadata) -> u64 {
    m.blocks().saturating_mul(512)
}
fn mtime(m: &Metadata) -> u64 {
    m.mtime().max(0) as u64
}
fn time(secs: u64) -> io::Result<SystemTime> {
    UNIX_EPOCH
        .checked_add(Duration::from_secs(secs))
        .ok_or_else(|| ErrorKind::InvalidInput.into())
}
pub fn late(end: Instant) -> Result<(), Fault> {
    if Instant::now() < end {
        Ok(())
    } else {
        Err(Fault::Io)
    }
}

/// Successful sync calls of this process on files and on directories (O5).
#[cfg(debug_assertions)]
pub static SYNCS: [std::sync::atomic::AtomicU32; 2] =
    [const { std::sync::atomic::AtomicU32::new(0) }; 2];
fn count(_file: &File) -> io::Result<()> {
    #[cfg(debug_assertions)]
    SYNCS[usize::from(_file.metadata()?.is_dir())]
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    Ok(())
}
fn fsync(file: &File) -> io::Result<()> {
    // SAFETY: the descriptor is open for this call.
    if unsafe { libc::fsync(file.as_raw_fd()) } != 0 {
        return Err(io::Error::last_os_error());
    }
    count(file)
}
#[cfg(target_os = "macos")]
fn sync_with(file: &File, command: libc::c_int) -> io::Result<()> {
    // SAFETY: both sync commands take only an open descriptor.
    if unsafe { libc::fcntl(file.as_raw_fd(), command) } != -1 {
        return count(file);
    }
    let e = io::Error::last_os_error();
    match e.raw_os_error() {
        // The volume refuses the command. An I/O error must stay an error.
        Some(libc::ENOTSUP | libc::EINVAL | libc::ENOTTY) => fsync(file),
        _ => Err(e),
    }
}
fn sync_file(file: &File) -> io::Result<()> {
    #[cfg(target_os = "macos")]
    return sync_with(file, libc::F_BARRIERFSYNC);
    #[cfg(not(target_os = "macos"))]
    fsync(file)
}
pub fn sync_dir(tag: &str, dir: &Path) -> io::Result<()> {
    step(&format!("{tag}.dirsync"), || fsync(&File::open(dir)?))
}
pub fn sync_full(dir: &Path) -> io::Result<()> {
    step("purge.fullsync", || {
        let dir = File::open(dir)?;
        #[cfg(target_os = "macos")]
        return sync_with(&dir, libc::F_FULLFSYNC);
        #[cfg(not(target_os = "macos"))]
        fsync(&dir)
    })
}

/// Free bytes for this user. Refuses network and unknown filesystems.
pub fn free_space(file: &File) -> io::Result<u64> {
    let mut info = std::mem::MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: fstatfs fills `info` on success, and the descriptor is open.
    let info = unsafe {
        if libc::fstatfs(file.as_raw_fd(), info.as_mut_ptr()) != 0 {
            return Err(io::Error::last_os_error());
        }
        info.assume_init()
    };
    #[cfg(target_os = "macos")]
    let local = info.f_flags & libc::MNT_LOCAL as u32 != 0;
    // ext, XFS, btrfs, ZFS and f2fs. An overlay does not prove durability.
    #[cfg(not(target_os = "macos"))]
    let local = matches!(
        info.f_type as u32,
        0xef53 | 0x58465342 | 0x9123683e | 0x2fc12fc1 | 0xf2f52010
    );
    ensure(local, ErrorKind::InvalidData)?;
    Ok((info.f_bavail as u64).saturating_mul(info.f_bsize as u64))
}

pub fn make_dir(tag: &str, path: &Path) -> io::Result<()> {
    step(&format!("{tag}.mkdir"), || {
        DirBuilder::new().mode(0o700).create(path)
    })
}
/// Open our own private regular file.
pub fn open_private(path: &Path) -> io::Result<(File, Metadata)> {
    ours(path, false)?;
    let file = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)?;
    let meta = file.metadata()?;
    ensure(plain(&meta), ErrorKind::PermissionDenied)?;
    Ok((file, meta))
}
/// Remove one regular file of this user. Anything else is not ours: false.
pub fn unlink(tag: &str, path: &Path) -> io::Result<bool> {
    if !stat(path)?.is_some_and(|m| m.is_file() && own(&m)) {
        return Ok(false);
    }
    step(&format!("{tag}.unlink"), || fs::remove_file(path))?;
    Ok(true)
}
/// S3 without the directory sync. `None`: `wanted` was false.
pub fn publish(
    tag: &str,
    tmp: &Path,
    to: &Path,
    parts: &[&[u8]],
    last_use: Option<u64>,
    wanted: &dyn Fn() -> bool,
) -> io::Result<Option<u64>> {
    unlink(tag, tmp)?;
    let result = (|| {
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(tmp)?;
        step(&format!("{tag}.write"), || {
            for part in parts {
                file.write_all(part)?;
            }
            last_use.map_or(Ok(()), |t| file.set_modified(time(t)?))
        })?;
        step(&format!("{tag}.sync"), || sync_file(&file))?;
        let allocated = blocks(&file.metadata()?);
        let renamed = step(&format!("{tag}.rename"), || {
            Ok(wanted() && fs::rename(tmp, to).map(|()| true)?)
        })?;
        Ok(renamed.then_some(allocated))
    })();
    if !matches!(result, Ok(Some(_))) {
        let _ = unlink(tag, tmp); // `measure` finds a leftover and retries.
    }
    result
}

/// An absent directory is empty. `InvalidData`: not a real directory of this
/// user. It can lead to our files, so it must not look empty.
pub fn names(dir: &Path) -> io::Result<Vec<String>> {
    let Some(m) = stat(dir)? else {
        return Ok(vec![]);
    };
    ensure(m.is_dir() && own(&m), ErrorKind::InvalidData)?;
    let mut out = vec![];
    for entry in fs::read_dir(dir)? {
        // Lossy, so that a foreign name still counts as a name.
        out.push(entry?.file_name().to_string_lossy().into_owned());
    }
    Ok(out)
}
pub fn parse_hash(name: &str) -> Option<[u8; 32]> {
    let mut hash = [0; 32];
    hex::decode_to_slice(name, &mut hash).ok()?;
    (hex::encode(hash) == name).then_some(hash)
}
fn parse_file(tenant: [u8; 32], name: &str) -> Option<(Key, bool)> {
    let base = name.strip_suffix(".tmp").unwrap_or(name);
    let (kind, id) = match base.strip_prefix('s') {
        Some(id) => (Kind::Session, id),
        None => (Kind::Image, base.strip_prefix('i')?),
    };
    let id = parse_hash(id)?;
    Some((Key { tenant, kind, id }, base != name))
}

fn encode(key: &Key, times: &Times, payload: &[u8], sum: &[u8; 32]) -> [u8; HEADER] {
    let mut h = [0; HEADER];
    h[..8].copy_from_slice(MAGIC);
    h[8..12].copy_from_slice(&VERSION.to_le_bytes());
    h[12] = key.kind as u8;
    h[16..48].copy_from_slice(&key.tenant);
    h[48..80].copy_from_slice(&key.id);
    h[80..88].copy_from_slice(&times.created.to_le_bytes());
    h[88..96].copy_from_slice(&times.ttl.to_le_bytes());
    h[96..104].copy_from_slice(&(payload.len() as u64).to_le_bytes());
    h[104..136].copy_from_slice(sum);
    let sum = Sha256::digest(&h[..SUM_AT]);
    h[SUM_AT..].copy_from_slice(&sum);
    h
}
/// Check the header against the key and the file size. `InvalidData`: a bad file.
fn decode(file: &mut File, meta: &Metadata, key: &Key, now: u64) -> io::Result<(Entry, [u8; 32])> {
    let good = |ok| ensure(ok, ErrorKind::InvalidData);
    good(meta.len() >= HEADER as u64)?;
    let mut h = [0; HEADER];
    file.read_exact(&mut h).map_err(cut)?;
    let number = |at: usize| u64::from_le_bytes(h[at..at + 8].try_into().unwrap());
    let payload_len = number(96);
    good(
        Sha256::digest(&h[..SUM_AT])[..] == h[SUM_AT..]
            && h[..8] == MAGIC[..]
            && h[8..12] == VERSION.to_le_bytes()
            && h[12] == key.kind as u8
            && h[16..48] == key.tenant
            && h[48..80] == key.id
            && payload_len == meta.len() - HEADER as u64
            && mtime(meta) <= now.saturating_add(FUTURE_SECS),
    )?;
    let times = Times {
        created: number(80),
        last_use: mtime(meta),
        ttl: number(88),
    };
    let entry = Entry {
        key: *key,
        times,
        payload_len,
        allocated: blocks(meta),
    };
    Ok((entry, h[104..136].try_into().unwrap()))
}
fn cut(e: io::Error) -> io::Error {
    match e.kind() {
        ErrorKind::UnexpectedEof => ErrorKind::InvalidData.into(),
        _ => e,
    }
}
fn load(dir: &Dir, key: &Key) -> io::Result<(Entry, Vec<u8>)> {
    let (mut file, meta) = dir.open_file(key)?;
    let now = SystemTime::now().duration_since(UNIX_EPOCH);
    let now = now.map_err(io::Error::other)?.as_secs();
    let (entry, sum) = decode(&mut file, &meta, key, now)?;
    let mut payload = vec![0; entry.payload_len as usize];
    file.read_exact(&mut payload).map_err(cut)?;
    ensure(Sha256::digest(&payload)[..] == sum, ErrorKind::InvalidData)?;
    Ok((entry, payload))
}

/// `None`: no ID file. Damaged text is an ID that equals no other.
pub fn read_id(root: &Path) -> io::Result<Option<String>> {
    let file = match open_private(&root.join(ID)) {
        Err(e) if e.kind() == ErrorKind::NotFound => return Ok(None),
        other => other?.0,
    };
    let mut text = vec![];
    file.take(64).read_to_end(&mut text)?;
    Ok(Some(String::from_utf8(text).unwrap_or_default()))
}

/// A store that this process has locked.
pub struct Dir {
    pub root: PathBuf,
    pub id: String,
    lock: File,
    root_inode: (u64, u64),
}

impl Drop for Dir {
    fn drop(&mut self) {
        // Explicit: a child between fork and exec still holds a copy.
        let _ = self.lock.unlock();
    }
}

impl Dir {
    /// Take the flock. Also tells if the LOCK text is ours. Never replaces LOCK.
    pub fn lock(root: &Path, create: bool) -> Result<(Self, bool), Fault> {
        let path = root.join(LOCK);
        let mut lock = step("lock.create", || {
            OpenOptions::new()
                .read(true)
                .write(true)
                .create(create)
                .truncate(false)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
                .open(&path)
        })?;
        ensure(plain(&lock.metadata()?), ErrorKind::InvalidData)?;
        match lock.try_lock() {
            Ok(()) => {}
            Err(TryLockError::WouldBlock) => return Err(Fault::Locked),
            Err(TryLockError::Error(e)) => return Err(e.into()),
        }
        let mut text = vec![];
        (&mut lock).take(64).read_to_end(&mut text)?;
        let dir = Self {
            root: root.to_path_buf(),
            id: String::new(),
            root_inode: inode(&fs::symlink_metadata(root)?),
            lock,
        };
        dir.held()?; // Another process can delete LOCK before our flock.
        Ok((dir, text == LOCK_TEXT))
    }
    /// In place, because the flock belongs to this inode (S5).
    pub fn write_lock_text(&self) -> io::Result<()> {
        step("lock.write", || {
            self.lock.set_len(0)?;
            self.lock.write_all_at(LOCK_TEXT, 0)?;
            sync_file(&self.lock)
        })
    }
    pub fn write_id(&mut self, id: &str) -> io::Result<()> {
        let (tmp, to) = (self.root.join(ID_TMP), self.root.join(ID));
        publish("id", &tmp, &to, &[id.as_bytes()], None, &|| true)?;
        sync_dir("id", &self.root)?;
        self.id = id.into();
        Ok(())
    }
    /// The path still leads to the directory and the LOCK that we hold.
    pub fn held(&self) -> Result<(), Fault> {
        let root = fs::symlink_metadata(&self.root)?;
        let lock = fs::symlink_metadata(self.root.join(LOCK))?;
        if inode(&root) == self.root_inode && inode(&lock) == inode(&self.lock.metadata()?) {
            Ok(())
        } else {
            Err(Fault::Missing)
        }
    }
    /// S6. A path that is not this store any more is `Missing`.
    pub fn check(&self) -> Result<(), Fault> {
        self.held()?;
        if read_id(&self.root)?.as_ref() == Some(&self.id) {
            Ok(())
        } else {
            Err(Fault::Missing)
        }
    }
    fn tenant(&self, tenant: &[u8; 32]) -> PathBuf {
        self.root.join(hex::encode(tenant))
    }
    fn file(&self, key: &Key, tmp: bool) -> PathBuf {
        self.tenant(&key.tenant).join(file_name(key, tmp))
    }
    /// A tenant directory that is a symlink leads out of the store.
    fn open_file(&self, key: &Key) -> io::Result<(File, Metadata)> {
        ours(&self.tenant(&key.tenant), true)?;
        open_private(&self.file(key, false))
    }
    fn list(&self, tenant: &[u8; 32]) -> io::Result<Vec<String>> {
        let dir = self.tenant(tenant);
        let _ = ours(&dir, true); // `names` gives the error.
        names(&dir)
    }
    fn remove(&self, path: &Path) -> Result<bool, Fault> {
        self.check()?;
        let parent = path.parent().unwrap_or(path);
        let real = step("data.look", || ours(parent, true));
        let removed = real.and_then(|_| unlink("data", path));
        if !matches!(removed, Ok(true)) {
            self.check()?; // An unmount in between must not look like a delete.
        }
        removed.map_err(Fault::from)
    }
    /// Fails, with no effect, while the directory holds any file.
    fn remove_tenant_dir(&self, tenant: &[u8; 32]) -> io::Result<()> {
        step("data.rmdir", || fs::remove_dir(self.tenant(tenant)))
    }
    /// Delete the files of one tenant or of all, by path only, then sync (C3).
    /// One file that fails does not stop the others.
    pub fn clear(&self, tenant: Option<&[u8; 32]>, end: Instant) -> Result<u64, Fault> {
        let tenants = match tenant {
            Some(t) => vec![*t],
            None => names(&self.root)?
                .iter()
                .filter_map(|n| parse_hash(n))
                .collect(),
        };
        let (mut count, mut result) = (0, Ok(()));
        for t in tenants {
            let dir = self.tenant(&t);
            let list = self.list(&t).unwrap_or_else(|e| {
                result = result.and(Err(e.into()));
                vec![]
            });
            for name in list.iter().filter(|n| parse_file(t, n).is_some()) {
                late(end)?;
                match self.remove(&dir.join(name)) {
                    Ok(removed) => count += u64::from(removed),
                    Err(e) => result = result.and(Err(e)),
                }
            }
            match self.remove_tenant_dir(&t).map_err(|e| e.kind()) {
                // Absent, or it holds files that are not ours, or it is a symlink.
                Ok(())
                | Err(ErrorKind::NotFound)
                | Err(ErrorKind::DirectoryNotEmpty)
                | Err(ErrorKind::NotADirectory) => {}
                Err(_) => result = result.and(Err(Fault::Io)),
            }
            if stat(&dir)?.is_some_and(|m| m.is_dir()) {
                result = result.and(sync_dir("purge", &dir).map_err(|_| Fault::Io));
            }
        }
        sync_dir("purge", &self.root)?;
        sync_dir("purge", self.root.parent().ok_or(Fault::Foreign)?)?;
        self.check()?;
        late(end)?;
        result.map(|()| count)
    }
}

#[derive(Default)]
struct Scan {
    tenants: Vec<[u8; 32]>,
    files: Vec<(Key, bool)>,
}

/// The engine for the configured store. It starts closed: `probe`, or the
/// first other call, runs the open procedure.
pub struct Files {
    home: PathBuf,
    path: PathBuf,
    dir: Option<Dir>,
    id: String,
    scan: Option<Scan>,
    /// Allocated bytes of the file and of its temporary file.
    sizes: HashMap<Key, (u64, u64)>,
    used: u64,
    /// Temporary files that could not be deleted yet.
    stale: Vec<Key>,
    /// Tenants whose directory entry is synced. Kept here, because the next
    /// write must repeat a sync that failed after the mkdir.
    synced: HashSet<[u8; 32]>,
    /// Open tenant directories for `touch` (todo 013). `touch` sets the
    /// times of a file by name relative to the descriptor, so it does no
    /// path walk. The descriptor is used only after its path is checked to
    /// be the same real directory of this user (S6).
    tenants: Vec<TenantFd>,
}

/// One open tenant directory, cached for `touch` (todo 013).
struct TenantFd {
    hash: [u8; 32],
    fd: OwnedFd,
    /// The tenant directory path as a C string, for the S6 `lstat`.
    path: CString,
    dev: libc::dev_t,
    ino: libc::ino_t,
}

impl Files {
    pub fn new(home: &Path, path: &Path) -> Self {
        Self {
            home: home.into(),
            path: path.into(),
            dir: None,
            id: String::new(),
            scan: None,
            sizes: HashMap::new(),
            used: 0,
            stale: vec![],
            synced: HashSet::new(),
            tenants: Vec::new(),
        }
    }
    fn dir(&self) -> Result<&Dir, Fault> {
        self.dir.as_ref().ok_or(Fault::Missing)
    }
    fn connect(&mut self) -> Result<(), Fault> {
        self.dir = None; // Frees the flock before the open procedure takes it.
        let dir = crate::stores::connect(&self.home, &self.path)?;
        if dir.id != self.id {
            let id = dir.id.clone();
            *self = Self::new(&self.home, &self.path);
            self.id = id;
        }
        self.synced.clear();
        self.tenants.clear();
        self.dir = Some(dir);
        Ok(())
    }
    fn ready(&mut self) -> Result<(), Fault> {
        if self.dir.is_none() {
            self.connect()?;
        }
        self.dir()?.check()?;
        for key in std::mem::take(&mut self.stale) {
            let _ = self.dir()?.remove(&self.dir()?.file(&key, true));
            self.measure(&key);
        }
        Ok(())
    }
    /// A store fault wins over the fault of one file.
    fn fail(&self, e: io::Error) -> Fault {
        match Fault::from(e) {
            Fault::Full => Fault::Full,
            _ => self.dir().and_then(Dir::check).err().unwrap_or(Fault::Io),
        }
    }
    /// Count what is on the disk now, also after a step that failed.
    fn measure(&mut self, key: &Key) {
        let Some(dir) = &self.dir else { return };
        let real = stat(&dir.tenant(&key.tenant)).is_ok_and(|m| m.is_some_and(|m| m.is_dir()));
        let size = |tmp| stat(&dir.file(key, tmp)).ok().flatten().filter(|_| real);
        let (file, tmp) = (size(false), size(true));
        if tmp.is_some() && !self.stale.contains(key) {
            self.stale.push(*key);
        }
        let new = (
            file.as_ref().map_or(0, blocks),
            tmp.as_ref().map_or(0, blocks),
        );
        let old = self.sizes.remove(key).unwrap_or_default();
        self.used = self.used - old.0 - old.1 + new.0 + new.1;
        if file.is_some() || tmp.is_some() {
            self.sizes.insert(*key, new);
        }
    }
    fn put(
        &mut self,
        key: &Key,
        times: Times,
        payload: &[u8],
        sum: &[u8; 32],
        wanted: &dyn Fn() -> bool,
    ) -> io::Result<Written> {
        let dir = self.dir.as_ref().ok_or(ErrorKind::NotFound)?;
        let tenant = dir.tenant(&key.tenant);
        ours(&dir.root, true)?;
        if ours(&tenant, true)?.is_none() {
            make_dir("data", &tenant)?;
        }
        let (tmp, to) = (dir.file(key, true), dir.file(key, false));
        let free = stat(&to)?.is_none_or(|m| m.is_file());
        ensure(free, ErrorKind::PermissionDenied)?;
        let header = encode(key, &times, payload, sum);
        let parts: [&[u8]; 2] = [&header, payload];
        let Some(allocated) = publish("data", &tmp, &to, &parts, Some(times.last_use), wanted)?
        else {
            return Ok(Written::Dropped);
        };
        sync_dir("data", &tenant)?;
        if !self.synced.contains(&key.tenant) {
            sync_dir("data", &dir.root)?;
            self.synced.insert(key.tenant);
        }
        Ok(Written::Saved { allocated })
    }
    /// One scanned file. `None`: it is gone, or it was bad and is deleted.
    fn inspect(
        &mut self,
        key: Key,
        tmp: bool,
        now: u64,
        max_ttl: u64,
    ) -> io::Result<Option<Entry>> {
        let dir = self.dir.as_ref().ok_or(ErrorKind::NotFound)?;
        let path = dir.file(&key, tmp);
        let Some(meta) = stat(&path)?.filter(|m| m.is_file() && own(m)) else {
            return Ok(None);
        };
        let found = if tmp {
            Err(ErrorKind::InvalidData.into())
        } else {
            dir.open_file(&key)
                .and_then(|(mut f, m)| decode(&mut f, &m, &key, now))
        };
        let entry = match found {
            Ok((entry, _)) => Some(entry),
            Err(e) if e.kind() == ErrorKind::InvalidData && dir.remove(&path).is_ok() => None,
            Err(_) if tmp => None, // `measure` keeps it for a retry.
            // Not readable or not deletable: report it, so that it can expire.
            Err(_) => Some(Entry {
                key,
                times: Times {
                    created: mtime(&meta).min(now),
                    last_use: mtime(&meta).min(now),
                    ttl: max_ttl,
                },
                payload_len: meta.len().saturating_sub(HEADER as u64),
                allocated: blocks(&meta),
            }),
        };
        self.measure(&key);
        Ok(entry.map(|mut e| {
            e.times.ttl = e.times.ttl.min(max_ttl);
            e
        }))
    }

    /// S6 and todo 013. Set the last use of the file of `key` with
    /// `utimensat` on its tenant directory descriptor, by name, with no path
    /// walk and no allocation. The checks are the same as before: the tenant
    /// is a real directory of this user and the same one the descriptor
    /// holds; the file is a regular file of this user with one link (no
    /// symlink, no hard link); a wrong mode is repaired. `NotFound`: the file
    /// or the tenant directory is absent.
    fn touch_in(&mut self, key: &Key, secs: i64) -> io::Result<()> {
        let mut buf = [0u8; FILE_NAME_MAX + 1];
        file_name_c(key, false, &mut buf);
        let fd = self.tenant_fd(key.tenant)?;
        let name = buf.as_ptr() as *const libc::c_char;
        let mut st = std::mem::MaybeUninit::<libc::stat>::uninit();
        // SAFETY: `fd` is an open directory descriptor and `name` is a NUL
        // terminated name in `buf`. `fstatat` fills `st` on success.
        if unsafe { libc::fstatat(fd, name, st.as_mut_ptr(), libc::AT_SYMLINK_NOFOLLOW) } != 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `fstatat` returned 0, so `st` is initialised.
        let st = unsafe { st.assume_init() };
        // SAFETY: `geteuid` has no preconditions.
        let ours_file = st.st_mode & libc::S_IFMT == libc::S_IFREG
            && st.st_nlink == 1
            && st.st_uid == unsafe { libc::geteuid() };
        ensure(ours_file, ErrorKind::PermissionDenied)?;
        if st.st_mode & 0o7777 != 0o600 {
            // A wrong mode is repaired (S6), never refused. Rare: by path.
            let dir = self
                .dir
                .as_ref()
                .ok_or(io::Error::from(ErrorKind::NotFound))?;
            let tenant = dir.tenant(&key.tenant);
            fs::set_permissions(
                tenant.join(file_name(key, false)),
                Permissions::from_mode(0o600),
            )?;
        }
        let ts = [libc::timespec {
            tv_sec: secs,
            tv_nsec: 0,
        }; 2];
        // SAFETY: `fd` is an open directory descriptor, `name` is a NUL
        // terminated name, and `ts` holds two valid times.
        if unsafe { libc::utimensat(fd, name, ts.as_ptr(), libc::AT_SYMLINK_NOFOLLOW) } != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
    /// The tenant directory descriptor for `touch`. Opens it on first use
    /// with `O_DIRECTORY | O_NOFOLLOW`. A cached descriptor is used only
    /// while its path is still a real directory of this user with the same
    /// device and inode (S6); else the tenant is opened again. A wrong mode
    /// is repaired on the descriptor.
    fn tenant_fd(&mut self, hash: [u8; 32]) -> io::Result<RawFd> {
        if let Some(i) = self.tenants.iter().position(|t| t.hash == hash) {
            let t = &self.tenants[i];
            let mut st = std::mem::MaybeUninit::<libc::stat>::uninit();
            // SAFETY: `t.path` is a NUL terminated path.
            if unsafe { libc::lstat(t.path.as_ptr(), st.as_mut_ptr()) } == 0 {
                // SAFETY: `lstat` returned 0, so `st` is initialised.
                let st = unsafe { st.assume_init() };
                // SAFETY: `geteuid` has no preconditions.
                let same = st.st_mode & libc::S_IFMT == libc::S_IFDIR
                    && st.st_uid == unsafe { libc::geteuid() }
                    && st.st_dev == t.dev
                    && st.st_ino == t.ino;
                if same {
                    if st.st_mode & 0o7777 != 0o700 {
                        // SAFETY: `fd` is our checked open directory descriptor.
                        if unsafe { libc::fchmod(t.fd.as_raw_fd(), 0o700) } != 0 {
                            return Err(io::Error::last_os_error());
                        }
                    }
                    return Ok(t.fd.as_raw_fd());
                }
            }
            // The tenant directory was replaced or is not ours: open it again.
            self.tenants.remove(i);
        }
        let dir = self
            .dir
            .as_ref()
            .ok_or(io::Error::from(ErrorKind::NotFound))?;
        let tenant = dir.tenant(&hash);
        let c = CString::new(tenant.as_os_str().as_bytes())
            .map_err(|_| io::Error::from(ErrorKind::InvalidInput))?;
        // SAFETY: `c` is a C string; the flags do not allocate.
        let raw = unsafe {
            libc::open(
                c.as_ptr(),
                libc::O_RDONLY
                    | libc::O_DIRECTORY
                    | libc::O_NOFOLLOW
                    | libc::O_NONBLOCK
                    | libc::O_CLOEXEC,
            )
        };
        if raw < 0 {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: `open` returned a new descriptor that this value owns.
        let fd = unsafe { OwnedFd::from_raw_fd(raw) };
        let fmeta = fd_stat(fd.as_raw_fd())?;
        // SAFETY: `geteuid` has no preconditions.
        ensure(
            fmeta.st_mode & libc::S_IFMT == libc::S_IFDIR
                && fmeta.st_uid == unsafe { libc::geteuid() },
            ErrorKind::PermissionDenied,
        )?;
        if fmeta.st_mode & 0o7777 != 0o700 {
            // SAFETY: `fd` is our open directory descriptor.
            if unsafe { libc::fchmod(fd.as_raw_fd(), 0o700) } != 0 {
                return Err(io::Error::last_os_error());
            }
        }
        const MAX_TENANT_FDS: usize = 16;
        if self.tenants.len() >= MAX_TENANT_FDS {
            self.tenants.remove(0);
        }
        let raw = fd.as_raw_fd();
        self.tenants.push(TenantFd {
            hash,
            fd,
            path: c,
            dev: fmeta.st_dev as libc::dev_t,
            ino: fmeta.st_ino as libc::ino_t,
        });
        Ok(raw)
    }
}

impl Store for Files {
    fn scan(&mut self, now: u64, max_ttl: u64) -> Result<(Vec<Entry>, bool), Fault> {
        self.ready()?;
        let mut scan = match self.scan.take() {
            Some(scan) => scan,
            None => {
                let root = &self.dir()?.root;
                let list = names(root).map_err(|e| self.fail(e))?;
                let _ = unlink("probe", &root.join(PROBE));
                self.sizes.clear();
                self.used = 0;
                Scan {
                    tenants: list.iter().filter_map(|n| parse_hash(n)).collect(),
                    files: vec![],
                }
            }
        };
        let mut out = vec![];
        for _ in 0..BATCH {
            let (key, tmp) = loop {
                if let Some(file) = scan.files.pop() {
                    break file;
                }
                let Some(t) = scan.tenants.pop() else {
                    self.dir()?.check()?; // Else an unmount looks like an empty store.
                    return Ok((out, true));
                };
                match self.dir()?.list(&t) {
                    Ok(list) if list.is_empty() => {
                        let _ = self.dir()?.remove_tenant_dir(&t);
                        self.synced.remove(&t);
                    }
                    Ok(list) => scan.files = list.iter().filter_map(|n| parse_file(t, n)).collect(),
                    Err(e) if e.kind() == ErrorKind::InvalidData => {} // Not ours.
                    // Report the fault once, but do not lose this batch.
                    Err(_) if !out.is_empty() => {
                        scan.tenants.push(t);
                        self.scan = Some(scan);
                        return Ok((out, false));
                    }
                    Err(e) => {
                        self.scan = Some(scan);
                        return Err(self.fail(e));
                    }
                }
            };
            match self.inspect(key, tmp, now, max_ttl) {
                Ok(entry) => out.extend(entry),
                // Only a store fault stops the scan. Then it starts again.
                Err(_) => self.dir()?.check()?,
            }
        }
        self.scan = Some(scan);
        Ok((out, false))
    }

    fn read(&mut self, key: &Key) -> Result<Option<(Entry, Vec<u8>)>, Fault> {
        if self.dir.is_none() {
            self.connect()?;
        }
        let dir = self.dir()?;
        let path = dir.file(key, false);
        match load(dir, key) {
            Ok(found) => return Ok(Some(found)),
            Err(e) if e.kind() == ErrorKind::NotFound => dir.check()?,
            Err(e) if e.kind() == ErrorKind::InvalidData => {
                let removed = dir.remove(&path);
                self.measure(key);
                removed?;
            }
            Err(e) => return Err(self.fail(e)),
        }
        Ok(None)
    }

    fn write_sum(
        &mut self,
        key: &Key,
        times: Times,
        payload: &[u8],
        sum: &[u8; 32],
        wanted: &dyn Fn() -> bool,
    ) -> Result<Written, Fault> {
        self.ready()?;
        if !wanted() {
            return Ok(Written::Dropped);
        }
        let result = self.put(key, times, payload, sum, wanted);
        self.measure(key);
        if !matches!(result, Ok(Written::Saved { .. })) {
            // Works only on an empty directory, for example a new one.
            if self.dir()?.remove_tenant_dir(&key.tenant).is_ok() {
                self.synced.remove(&key.tenant);
            }
        }
        result.map_err(|e| self.fail(e))
    }

    fn touch(&mut self, key: &Key, last_use: u64) -> Result<bool, Fault> {
        if self.dir.is_none() {
            self.connect()?;
        }
        let Ok(secs) = time(last_use)
            .map(|t| t.duration_since(UNIX_EPOCH).unwrap_or_default().as_secs() as i64)
        else {
            return Err(Fault::Io);
        };
        let result = match self.touch_in(key, secs) {
            Ok(()) => Ok(true),
            Err(e) if e.kind() == ErrorKind::NotFound => self.dir()?.check().map(|()| false),
            Err(e) => Err(self.fail(e)),
        };
        if result.is_err() {
            // The next touch opens the tenant directory again and checks it.
            self.tenants.clear();
        }
        result
    }

    /// No directory sync: only a power failure can undo the unlink, and C3
    /// excludes that. Purge and reset do sync.
    fn delete(&mut self, key: &Key) -> Result<(), Fault> {
        self.ready()?;
        let dir = self.dir()?;
        let tmp = dir.remove(&dir.file(key, true));
        let file = dir.remove(&dir.file(key, false));
        if dir.remove_tenant_dir(&key.tenant).is_ok() {
            self.synced.remove(&key.tenant);
        }
        self.measure(key);
        file.and(tmp).map(|_| ())
    }

    fn space(&mut self) -> Result<Space, Fault> {
        self.ready()?;
        let dir = self.dir()?;
        let fixed = [LOCK, ID, ID_TMP, PROBE].map(|n| stat(&dir.root.join(n)).ok().flatten());
        let fixed: u64 = fixed.iter().flatten().map(blocks).sum();
        Ok(Space {
            used: self.used + fixed,
            free: free_space(&dir.lock).map_err(|e| self.fail(e))?,
        })
    }

    fn probe(&mut self) -> Result<(), Fault> {
        if self.dir().and_then(Dir::check).is_err() {
            self.connect()?;
        }
        self.ready()?;
        let root = &self.dir()?.root;
        ours(root, true)?;
        let tmp = root.join(PROBE);
        // `wanted` is false, so the file is written, synced and deleted.
        let test = publish("probe", &tmp, &tmp, &[b"probe"], None, &|| false);
        test.map_err(|e| self.fail(e))?;
        match stat(&tmp) {
            Ok(None) => Ok(()),
            _ => Err(Fault::Io),
        }
    }
}
