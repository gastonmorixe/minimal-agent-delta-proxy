//! Which stores this home owns (S5), and the deletions that must finish (C3).
//!
//! The marker `<home>/cache.stores` changes first, the store second. So each
//! crash leaves a state that the next `connect` can finish. The caller holds
//! the home lock, thus only one process changes the marker.

use crate::files::{
    ensure, free_space, late, make_dir, names, open_private, ours, parse_hash, publish, read_id,
    stat, step, sync_dir, sync_full, unlink, Dir, ID, ID_TMP, LOCK, PROBE,
};
use crate::store::Fault;
use serde::{Deserialize, Serialize};
use std::fs::{self, File};
use std::io::{self, ErrorKind, Read};
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};
use std::time::{Duration, Instant};

pub const MARKER: &str = "cache.stores";
/// A damaged marker that a reset replaced. See `unknown_stores`.
pub const BAD_MARKER: &str = "cache.stores.bad";
/// C3: a purge or a reset fails after this time and continues later.
pub const LIMIT: Duration = Duration::from_secs(60);

const ALL: &str = "*";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum State {
    Creating,
    Active,
    Delete,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Item {
    id: String,
    path: PathBuf,
    home_volume: bool,
    state: State,
    /// Tenants with an unfinished purge. `ALL`: an unfinished reset.
    #[serde(default)]
    purge: Vec<String>,
}

struct Marker {
    home: PathBuf,
    items: Vec<Item>,
    saved: Vec<u8>,
    end: Instant,
    /// A user asked for the deletion, so another store ID does not stop it.
    command: bool,
}

impl Marker {
    /// `repair`: put a damaged marker aside. Else it is an error, because it
    /// can hold deletions. Only an absent marker means that there is no store.
    fn load(home: &Path, end: Instant, repair: bool) -> Result<Self, Fault> {
        let (mut items, mut saved) = (vec![], vec![]);
        let path = home.join(MARKER);
        match open_private(&path) {
            Ok((mut file, _)) => {
                file.read_to_end(&mut saved)?;
                match serde_json::from_slice(&saved) {
                    Ok(list) => items = list,
                    // A former bad marker can name other stores: keep it.
                    Err(_) if repair && unknown_stores(home)?.is_none() => {
                        step("marker.rename", || {
                            ensure(Instant::now() < end, ErrorKind::TimedOut)?;
                            fs::rename(&path, home.join(BAD_MARKER))
                        })?;
                        sync_dir("marker", home)?;
                        saved.clear();
                    }
                    Err(_) => return Err(Fault::Io),
                }
            }
            Err(e) if e.kind() == ErrorKind::NotFound => {
                fs::symlink_metadata(home)?;
            }
            Err(e) => return Err(e.into()),
        }
        Ok(Self {
            home: home.into(),
            items,
            saved,
            end,
            command: false,
        })
    }
    fn save(&mut self) -> Result<(), Fault> {
        let bytes = serde_json::to_vec_pretty(&self.items).map_err(|_| Fault::Io)?;
        if bytes == self.saved || self.items.is_empty() && self.saved.is_empty() {
            return Ok(());
        }
        // A command that timed out must not replace a newer marker later.
        let end = self.end;
        late(end)?;
        let to = self.home.join(MARKER);
        let tmp = self.home.join(format!("{MARKER}.tmp"));
        let done = publish("marker", &tmp, &to, &[&bytes], None, &|| {
            Instant::now() < end
        })
        .and_then(|done| ensure(done.is_some(), ErrorKind::TimedOut))
        .and_then(|()| sync_dir("marker", &self.home));
        self.saved = match done {
            Ok(()) => bytes,
            Err(_) => fs::read(&to).unwrap_or_default(),
        };
        done.map_err(Fault::from)
    }
    /// Record a deletion before it starts. A full volume must not prevent it.
    fn note(&mut self) -> Result<(), Fault> {
        match self.save() {
            Err(Fault::Full) => Ok(()),
            other => other,
        }
    }
    fn find(&self, path: &Path) -> Option<usize> {
        self.items.iter().position(|i| i.path == path)
    }
    fn put(&mut self, item: Item) -> usize {
        match self.find(&item.path) {
            Some(i) => {
                self.items[i] = item;
                i
            }
            None => {
                self.items.push(item);
                self.items.len() - 1
            }
        }
    }
}

fn new_id() -> io::Result<String> {
    let mut bytes = [0; 16];
    File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(hex::encode(bytes))
}
/// The deepest ancestor that exists, or the path itself.
fn existing(path: &Path) -> io::Result<&Path> {
    for p in path.ancestors() {
        if stat(p)?.is_some() {
            return Ok(p);
        }
    }
    Err(ErrorKind::NotFound.into())
}
fn on_home_volume(home: &Path, path: &Path) -> io::Result<bool> {
    Ok(fs::metadata(home)?.dev() == fs::symlink_metadata(existing(path)?)?.dev())
}
/// The absolute path. `InvalidData` if another user can replace a part of it.
fn trusted(path: &Path) -> io::Result<PathBuf> {
    let up = path.components().any(|c| matches!(c, Component::ParentDir));
    let named = path.file_name().is_some() && path.to_str().is_some();
    ensure(named && !up, ErrorKind::InvalidData)?;
    let mut full: PathBuf = std::env::current_dir()?.join(path).components().collect();
    if cfg!(target_os = "macos") {
        for alias in ["var", "tmp"] {
            if let Ok(rest) = full.strip_prefix(Path::new("/").join(alias)) {
                full = Path::new("/private").join(alias).join(rest);
                break;
            }
        }
    }
    for dir in full.ancestors().skip(1) {
        let Some(m) = stat(dir)? else { continue };
        // SAFETY: geteuid has no preconditions.
        let owner = m.uid() == 0 || m.uid() == unsafe { libc::geteuid() };
        let closed = m.mode() & 0o022 == 0
            || m.mode() & 0o1000 != 0
            || m.uid() == 0 && m.mode() & 0o002 == 0;
        ensure(m.is_dir() && owner && closed, ErrorKind::InvalidData)?;
    }
    Ok(full)
}
fn is_ours(name: &str) -> bool {
    [LOCK, ID, ID_TMP, PROBE].contains(&name) || parse_hash(name).is_some()
}
fn make_root(path: &Path) -> io::Result<()> {
    let missing: Vec<_> = path
        .ancestors()
        .take_while(|p| matches!(stat(p), Ok(None)))
        .collect();
    for dir in missing.into_iter().rev() {
        make_dir("root", dir)?;
        sync_dir("root", dir.parent().unwrap_or(dir))?;
    }
    // Again for the last one: a former try can stop before its sync.
    sync_dir("root", path.parent().unwrap_or(path))
}

/// The complete open procedure for the configured store (S5).
pub fn connect(home: &Path, path: &Path) -> Result<Dir, Fault> {
    let mut marker = Marker::load(home, Instant::now() + LIMIT, false)?;
    open(&mut marker, &trusted(path)?).map(|(dir, _)| dir)
}

/// Also finishes a deletion of this store. Returns the number of purged files.
fn open(marker: &mut Marker, path: &Path) -> Result<(Dir, u64), Fault> {
    let mut old = marker.find(path).map(|i| marker.items[i].clone());
    if let Some(o) = old.as_mut().filter(|o| o.state == State::Delete) {
        // Delete everything first, then use the store again.
        o.state = State::Active;
        o.purge = vec![ALL.into()];
    }
    let root = stat(path)?;
    if old.is_some() {
        // Else we cannot look into it. The checks below give the errors.
        if root.as_ref().is_some_and(|m| m.mode() & 0o700 != 0o700) {
            let _ = ours(path, true);
        }
    }
    let list = names(path)?;
    if old.is_some() {
        let _ = ours(&path.join(LOCK), false);
    }
    let here = on_home_volume(&marker.home, path)?;
    let moved = old.as_ref().is_some_and(|o| o.home_volume != here);
    let creating = old.as_ref().is_some_and(|o| o.state == State::Creating);
    // An unmounted volume or a bare mount point. Only a store on the home
    // volume is made again.
    let bare = old.is_some() && list.is_empty() && (moved || !here);
    if creating && moved || !creating && bare {
        return Err(Fault::Missing);
    }
    free_space(&File::open(existing(path)?)?)?; // Refuses a network volume.

    let not_ours = if moved {
        Fault::Missing
    } else {
        Fault::Foreign
    };
    let repair = old.is_some() && !moved && list.iter().all(|n| is_ours(n));
    let mut held = None;
    if list.iter().any(|n| n == LOCK) {
        let (dir, valid) = Dir::lock(path, false)?;
        if !valid && !repair {
            return Err(not_ours);
        }
        held = Some((dir, valid));
    } else if !(repair || old.is_none() && list.is_empty()) {
        return Err(not_ours);
    }
    // It is ours from here on.
    ours(path, true)?;
    ours(&path.join(LOCK), false)?;
    let found = read_id(path)?;
    let same = matches!(&old, Some(o) if found.as_ref() == Some(&o.id));
    let intact = same && !creating && matches!(held, Some((_, true)));
    let pending = old.as_ref().is_some_and(|o| !o.purge.is_empty());
    let sure = intact || list.is_empty() || creating && (same || found.is_none());
    if pending && !sure && !marker.command {
        return Err(Fault::Missing); // C3: no automatic deletion with another ID.
    }
    let fresh = old.is_none() || creating && here;
    let (dir, i) = match (old, held) {
        (Some(o), Some((mut dir, _))) if intact => {
            dir.id = o.id.clone();
            (dir, marker.put(o))
        }
        (old, held) => {
            // Keep the ID to finish `creating` or to make a lost LOCK or ID
            // again. A lost directory or another ID means another store.
            let keep = creating || root.is_some() && !moved && (same || found.is_none());
            let mut item = match old {
                Some(o) if keep => o,
                old => Item {
                    id: new_id()?,
                    path: path.into(),
                    home_volume: here,
                    state: State::Creating,
                    purge: old.map(|o| o.purge).unwrap_or_default(),
                },
            };
            item.state = State::Creating;
            let id = item.id.clone();
            let i = marker.put(item);
            marker.save()?;
            let made = make_root(path);
            if made.is_err() && fresh && stat(path)?.is_none() {
                // The path can be on a volume that is not mounted yet. Then
                // the home-volume flag is wrong, so forget the store again.
                marker.items.remove(i);
                marker.save()?;
            }
            made?;
            let (mut dir, valid) = match held {
                Some(held) => held,
                None => Dir::lock(path, true)?,
            };
            if !valid {
                dir.write_lock_text()?;
            }
            dir.write_id(&id)?;
            marker.items[i].state = State::Active;
            marker.save()?;
            (dir, i)
        }
    };
    let mut count = 0;
    let mut result = Ok(()); // One purge that fails does not stop the others.
    let tenants = marker.items[i].purge.clone();
    for tenant in &tenants {
        let one = parse_hash(tenant);
        ensure(one.is_some() || tenant == ALL, ErrorKind::Other)?;
        match dir.clear(one.as_ref(), marker.end) {
            Ok(n) => count += n,
            Err(e) => result = result.and(Err(e)),
        }
    }
    result?;
    if !tenants.is_empty() {
        sync_full(path)?;
        late(marker.end)?;
        marker.items[i].purge.clear();
        marker.save()?;
    }
    Ok((dir, count))
}

/// Finish the state `delete`: a reset, then forget the store.
fn erase(marker: &mut Marker, path: &Path) -> Result<u64, Fault> {
    let i = marker.find(path).ok_or(Fault::Missing)?;
    trusted(path)?;
    let home = marker.items[i].home_volume && on_home_volume(&marker.home, path)?;
    let mut count = 0;
    if home && names(path).is_ok_and(|l| !l.iter().any(|n| is_ours(n))) {
        sync_full(existing(path)?)?; // Gone from the home volume: deleted.
        late(marker.end)?;
    } else {
        let opened = open(marker, path);
        if let Some(i) = marker.find(path) {
            marker.items[i].state = State::Delete;
        }
        if opened.is_err() {
            let _ = marker.save(); // `open` can leave another state there.
        }
        count = opened?.1;
    }
    let id = marker.find(path).map(|i| marker.items.remove(i).id);
    marker.save()?;
    // No plaintext is left. A crash here leaves only LOCK and ID.
    remove_root(path, &id.unwrap_or_default()).map(|()| count)
}

/// The store holds no plaintext now. LOCK goes last.
fn remove_root(path: &Path, id: &str) -> Result<(), Fault> {
    if !names(path)?.iter().any(|n| n == LOCK) {
        return Ok(());
    }
    let (dir, valid) = Dir::lock(path, false)?;
    if !valid || read_id(path)?.is_some_and(|found| found != id) {
        return Ok(()); // Another store has this path now.
    }
    for (tag, name) in [("id", ID_TMP), ("probe", PROBE), ("id", ID), ("lock", LOCK)] {
        dir.held()?;
        unlink(tag, &path.join(name))?;
    }
    sync_dir("root", path)?;
    // Fails while the directory holds files that are not ours.
    let _ = step("root.rmdir", || fs::remove_dir(path));
    Ok(sync_dir("root", path.parent().unwrap_or(path))?)
}

/// Set `delete` for each store that the configuration does not use.
fn retire(marker: &mut Marker, configured: Option<&Path>) -> Result<(), Fault> {
    let mut result = Ok(());
    for item in marker.items.clone() {
        if Some(item.path.as_path()) == configured || item.state == State::Delete {
            continue;
        }
        if item.state == State::Creating {
            // Finish it first. The purge stops it at another ID on the disk.
            if let Some(i) = marker.find(&item.path) {
                marker.items[i].purge = vec![ALL.into()];
            }
            let ours = names(&item.path).map_or(true, |l| l.iter().any(|n| is_ours(n)));
            match open(marker, &item.path) {
                Ok(_) => {}
                // We made nothing there, so there is nothing to delete.
                Err(Fault::Foreign) if !ours => {
                    marker.items.retain(|i| i.path != item.path);
                    continue;
                }
                Err(e) => {
                    result = result.and(Err(e));
                    continue;
                }
            }
        }
        if let Some(i) = marker.find(&item.path) {
            marker.items[i].state = State::Delete;
        }
    }
    marker.note()?;
    result
}
/// Finish all deletions except the one of the configured store: `connect`
/// does that one. One store that fails does not stop the others.
fn finish(marker: &mut Marker, configured: Option<&Path>) -> Result<u64, Fault> {
    let (mut count, mut result) = (0, Ok(()));
    for item in marker.items.clone() {
        if item.state == State::Delete && Some(item.path.as_path()) != configured {
            match erase(marker, &item.path) {
                Ok(n) => count += n,
                Err(e) => result = result.and(Err(e)),
            }
        }
    }
    result.map(|()| count)
}

fn resolve(configured: Option<&Path>) -> Result<Option<PathBuf>, Fault> {
    Ok(configured.map(trusted).transpose()?)
}

/// Continue the deletions of a former run. Call it at startup, on the disk
/// thread. An error means that at least one deletion is still pending.
#[allow(dead_code)] // Only the engine tests use it.
pub fn continue_deletions(home: &Path, configured: Option<&Path>) -> Result<u64, Fault> {
    let configured = resolve(configured)?;
    let mut marker = Marker::load(home, Instant::now() + LIMIT, false)?;
    finish(&mut marker, configured.as_deref())
}

/// Delete each store that the configuration does not use. `None`: disk is off.
pub fn delete_unused(home: &Path, configured: Option<&Path>) -> Result<u64, Fault> {
    let configured = resolve(configured)?;
    let mut marker = Marker::load(home, Instant::now() + LIMIT, false)?;
    let retired = retire(&mut marker, configured.as_deref());
    let count = finish(&mut marker, configured.as_deref())?;
    retired.map(|()| count)
}

/// The damaged marker that a reset put aside. It can name stores that this
/// home does not know any more. While it exists, `purge` and `reset` do their
/// work in the known stores, but return `Io`. The user must check the paths
/// in it, delete those stores by hand, and then remove this file.
pub fn unknown_stores(home: &Path) -> io::Result<Option<PathBuf>> {
    let path = home.join(BAD_MARKER);
    Ok(stat(&path)?.map(|_| path))
}

/// Delete all files of one tenant, in each store of this home. The store must
/// be closed. Returns the number of deleted files.
#[allow(dead_code)] // Only the engine tests use it.
pub fn purge(home: &Path, configured: Option<&Path>, tenant: &[u8; 32]) -> Result<u64, Fault> {
    command(home, configured, Some(*tenant), LIMIT)
}
/// Delete all files in each store of this home. The store must be closed. Also
/// repairs a damaged marker, but see `unknown_stores`.
#[allow(dead_code)] // Only the engine tests use it.
pub fn reset(home: &Path, configured: Option<&Path>) -> Result<u64, Fault> {
    command(home, configured, None, LIMIT)
}

/// `purge` and `reset` with another time limit. `None`: all tenants.
pub fn command(
    home: &Path,
    configured: Option<&Path>,
    tenant: Option<[u8; 32]>,
    limit: Duration,
) -> Result<u64, Fault> {
    let configured = resolve(configured)?;
    let home = home.to_path_buf();
    let (send, result) = std::sync::mpsc::channel();
    let end = Instant::now() + limit;
    // A thread, because a file call that hangs cannot be stopped.
    std::thread::Builder::new()
        .name("cache-delete".into())
        .spawn(move || send.send(delete_all(&home, configured.as_deref(), tenant, end)))?;
    result.recv_timeout(limit).unwrap_or(Err(Fault::Io))
}

fn delete_all(
    home: &Path,
    configured: Option<&Path>,
    tenant: Option<[u8; 32]>,
    end: Instant,
) -> Result<u64, Fault> {
    let mut marker = Marker::load(home, end, tenant.is_none())?;
    marker.command = true;
    let mut opened = Ok(());
    if let Some(path) = configured {
        if marker.find(path).is_none() {
            if stat(path)?.is_some() {
                // Our format with a lost marker entry, or `Foreign`.
                opened = open(&mut marker, path).map(|_| ());
            } else if !path.starts_with(trusted(home)?) {
                opened = Err(Fault::Missing); // Possibly an unmounted volume.
            } else {
                sync_full(existing(path)?)?;
            }
        }
    }
    // The marker holds the whole request before the first delete.
    if let Some(i) = configured.and_then(|p| marker.find(p)) {
        let item = &mut marker.items[i];
        let what = tenant.map_or(ALL.into(), hex::encode);
        if !item.purge.contains(&what) {
            item.purge.push(what);
        }
    }
    let retired = retire(&mut marker, configured);
    let others = finish(&mut marker, configured);
    let mut count = 0;
    if let Some(path) = configured.filter(|p| marker.find(p).is_some()) {
        count = open(&mut marker, path)?.1;
    }
    opened.and(retired)?;
    late(end)?;
    count += others?;
    ensure(unknown_stores(home)?.is_none(), ErrorKind::Other)?;
    Ok(count)
}
