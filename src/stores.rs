//! Which stores this home owns (S5), and the deletions that must finish (C3).
//!
//! The marker `<home>/cache.stores` changes first, the store second. So each
//! crash leaves a state that the next `connect` can finish. The caller holds
//! the home lock, thus only one process changes the marker.

use crate::files::{
    ensure, free_space, late, make_dir, names, open_private, parse_hash, private, publish, read_id,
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
    /// With `delete`: all plaintext is gone and synced. Without this step, a
    /// removed LOCK on another volume looks the same as an unmounted volume.
    #[serde(default)]
    cleared: bool,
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
    fn load(home: &Path, end: Instant) -> Result<Self, Fault> {
        let mut saved = vec![];
        match open_private(&home.join(MARKER)) {
            Ok((mut file, _)) => file.read_to_end(&mut saved).map(|_| ())?,
            Err(e) if e.kind() == ErrorKind::NotFound => {
                fs::symlink_metadata(home)?;
            }
            Err(e) => return Err(e.into()),
        }
        let items = match saved.is_empty() {
            true => vec![],
            // Never start again with an empty marker: it can hold deletions.
            false => serde_json::from_slice(&saved).map_err(|_| Fault::Io)?,
        };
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
        late(self.end)?; // A purge that timed out must not write later.
        let to = self.home.join(MARKER);
        let tmp = self.home.join(format!("{MARKER}.tmp"));
        let done = publish("marker", &tmp, &to, &[&bytes], None, &|| true)
            .and_then(|_| sync_dir("marker", &self.home));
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
    let mut marker = Marker::load(home, Instant::now() + LIMIT)?;
    open(&mut marker, &trusted(path)?).map(|(dir, _)| dir)
}

/// Also finishes a deletion of this store. Returns the number of purged files.
fn open(marker: &mut Marker, path: &Path) -> Result<(Dir, u64), Fault> {
    let mut count = 0;
    if let Some(i) = marker.find(path) {
        if marker.items[i].state == State::Delete {
            count += erase(marker, path, true)?;
        }
    }
    let old = marker.find(path).map(|i| marker.items[i].clone());
    let here = on_home_volume(&marker.home, path)?;
    let moved = old.as_ref().is_some_and(|o| o.home_volume != here);
    let creating = old.as_ref().is_some_and(|o| o.state == State::Creating);
    if moved && creating {
        return Err(Fault::Missing);
    }
    free_space(&File::open(existing(path)?)?)?; // Refuses a network volume.

    let root = stat(path)?;
    let bare = old.is_some() && !here && names(path)?.is_empty();
    let not_ours = match moved || bare {
        true => Fault::Missing,
        false => Fault::Foreign,
    };
    let mut held = None;
    match &root {
        // An unmounted volume. Only a store on the home volume is made again.
        None if old.is_some() && (moved || !here) => return Err(Fault::Missing),
        None => {}
        Some(m) if !(m.is_dir() && private(m)) => return Err(not_ours),
        Some(_) => {
            let list = names(path)?;
            // Off the home volume an empty directory can be a bare mount point.
            let known = creating || old.is_some() && (here || !list.is_empty());
            let repair = known && !moved && list.iter().all(|n| is_ours(n));
            if list.iter().any(|n| n == LOCK) {
                let (dir, valid) = Dir::lock(path, false)?;
                if !valid && !repair {
                    return Err(not_ours);
                }
                held = Some((dir, valid));
            } else if !(repair || old.is_none() && list.is_empty()) {
                return Err(not_ours);
            }
        }
    }
    let found = match held {
        Some(_) => read_id(path)?,
        None => None,
    };
    let intact = matches!(held, Some((_, true)))
        && matches!(&old, Some(o) if o.state == State::Active && found.as_ref() == Some(&o.id));
    let pending = old.as_ref().is_some_and(|o| !o.purge.is_empty());
    if pending && !(intact || creating || marker.command || names(path)?.is_empty()) {
        return Err(Fault::Missing); // C3: no automatic deletion with another ID.
    }
    let (dir, i) = match (old, held) {
        (Some(o), Some((mut dir, _))) if intact => {
            dir.id = o.id.clone();
            (dir, marker.put(o))
        }
        (old, held) => {
            // Keep the ID to finish `creating` or to make a lost LOCK or ID
            // again. A lost directory or another ID means another store.
            let keep = creating || root.is_some() && found.is_none() && !moved;
            let mut item = match old {
                Some(o) if keep => o,
                old => Item {
                    id: new_id()?,
                    path: path.into(),
                    home_volume: here,
                    state: State::Creating,
                    purge: old.map(|o| o.purge).unwrap_or_default(),
                    cleared: false,
                },
            };
            item.state = State::Creating;
            let id = item.id.clone();
            let i = marker.put(item);
            marker.save()?;
            make_root(path)?;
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
    let tenants = marker.items[i].purge.clone();
    for tenant in &tenants {
        let one = parse_hash(tenant);
        ensure(one.is_some() || tenant == ALL, ErrorKind::Other)?;
        count += dir.clear(one.as_ref(), marker.end)?;
    }
    if !tenants.is_empty() {
        sync_full(path)?;
        late(marker.end)?;
        marker.items[i].purge.clear();
        marker.save()?;
    }
    Ok((dir, count))
}

/// Finish the state `delete`. `keep`: the configuration uses the path again,
/// so go on with `creating`.
fn erase(marker: &mut Marker, path: &Path, keep: bool) -> Result<u64, Fault> {
    let i = marker.find(path).ok_or(Fault::Missing)?;
    let item = marker.items[i].clone();
    let mut count = 0;
    if !item.cleared {
        trusted(path)?;
        let home = item.home_volume && on_home_volume(&marker.home, path)?;
        let list = names(path)?;
        if list.iter().any(|n| n == LOCK) {
            let (mut dir, valid) = Dir::lock(path, false)?;
            if !valid {
                return Err(Fault::Foreign);
            }
            if read_id(path)?.as_ref() != Some(&item.id) {
                return Err(Fault::Missing);
            }
            dir.id = item.id.clone();
            count = dir.clear(None, marker.end)?;
            sync_full(path)?;
        } else if home && !list.iter().any(|n| is_ours(n)) {
            sync_full(existing(path)?)?; // Gone from the home volume: deleted.
        } else {
            return Err(Fault::Missing);
        }
        late(marker.end)?;
    }
    if keep {
        marker.items[i] = Item {
            id: new_id()?,
            state: State::Creating,
            purge: vec![],
            cleared: false,
            ..item
        };
        return marker.save().map(|()| count);
    }
    marker.items[i].cleared = true;
    marker.save()?;
    remove_root(path, &item.id)?;
    marker.items.remove(i);
    marker.save().map(|()| count)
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
            // The ID on the disk can be older than the marker. Finish it first.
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
            match erase(marker, &item.path, false) {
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
#[allow(dead_code)] // Used by tests until the engine fixes are merged.
pub fn continue_deletions(home: &Path, configured: Option<&Path>) -> Result<u64, Fault> {
    let configured = resolve(configured)?;
    let mut marker = Marker::load(home, Instant::now() + LIMIT)?;
    finish(&mut marker, configured.as_deref())
}

/// Delete each store that the configuration does not use. `None`: disk is off.
pub fn delete_unused(home: &Path, configured: Option<&Path>) -> Result<u64, Fault> {
    let configured = resolve(configured)?;
    let mut marker = Marker::load(home, Instant::now() + LIMIT)?;
    let retired = retire(&mut marker, configured.as_deref());
    let count = finish(&mut marker, configured.as_deref())?;
    retired.map(|()| count)
}

/// Delete all files of one tenant, in each store of this home. The store must
/// be closed. Returns the number of deleted files.
#[allow(dead_code)] // Used by tests until the engine fixes are merged.
pub fn purge(home: &Path, configured: Option<&Path>, tenant: &[u8; 32]) -> Result<u64, Fault> {
    command(home, configured, Some(*tenant), LIMIT)
}
/// Delete all files in each store of this home. The store must be closed.
#[allow(dead_code)] // Used by tests until the engine fixes are merged.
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
    let mut marker = Marker::load(home, end)?;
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
        // `delete` stops at a lost LOCK or ID. A reset by the user repairs it.
        if tenant.is_none() && item.state == State::Delete && !item.cleared {
            item.state = State::Active;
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
    Ok(count + others?)
}
