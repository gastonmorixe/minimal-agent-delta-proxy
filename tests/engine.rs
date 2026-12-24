//! The disk engine and the store level, also with faults in a child process.
//! The modules are compiled in here, because the package has no library for them.
#[allow(dead_code)] // Each test file uses only a part.
#[path = "../src/files.rs"]
mod files;
#[allow(dead_code)] // Each test file uses only a part.
#[path = "../src/store.rs"]
mod store;
#[allow(dead_code)] // Each test file uses only a part.
#[path = "../src/stores.rs"]
mod stores;

use files::Files;
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions, Permissions};
use std::os::unix::fs::{symlink, FileExt, MetadataExt, PermissionsExt};
use std::os::unix::process::ExitStatusExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use store::{Entry, Fault, Key, Kind, Store, Times, Written};

const DAY: u64 = 86400;
const OLD: &[u8] = b"plaintext-old";
const NEW: &[u8] = b"plaintext-new-and-longer";

fn now() -> u64 {
    let t = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    t.as_secs()
}
fn key(tenant: u8, kind: Kind, id: u8) -> Key {
    Key {
        tenant: [tenant; 32],
        kind,
        id: [id; 32],
    }
}
fn a() -> Key {
    key(1, Kind::Session, 7)
}
fn b() -> Key {
    key(2, Kind::Session, 7)
}
fn times() -> Times {
    Times {
        created: now() - 50,
        last_use: now() - 10,
        ttl: DAY,
    }
}

struct Temp {
    base: PathBuf,
    home: PathBuf,
    path: PathBuf,
}
impl Temp {
    fn new() -> Self {
        static N: AtomicU32 = AtomicU32::new(0);
        let n = N.fetch_add(1, Ordering::SeqCst);
        let base = std::env::temp_dir().canonicalize().unwrap();
        let base = base.join(format!("engine-{}-{n}", std::process::id()));
        let home = base.join("home");
        fs::create_dir_all(&home).unwrap();
        for dir in [&base, &home] {
            fs::set_permissions(dir, Permissions::from_mode(0o700)).unwrap();
        }
        let path = home.join("cache");
        Self { base, home, path }
    }
    fn open(&self) -> Files {
        let mut files = Files::new(&self.home, &self.path);
        files.probe().unwrap();
        files
    }
    /// A store with one session of tenant 1 and one of tenant 2.
    fn filled() -> Self {
        let t = Self::new();
        let mut files = t.open();
        save(&mut files, &a(), OLD);
        save(&mut files, &b(), OLD);
        t
    }
    fn file(&self, key: &Key) -> PathBuf {
        let kind = if key.kind == Kind::Session { 's' } else { 'i' };
        let name = format!("{kind}{}", hex::encode(key.id));
        self.path.join(hex::encode(key.tenant)).join(name)
    }
    fn marker(&self) -> serde_json::Value {
        match fs::read(self.home.join(stores::MARKER)) {
            Ok(bytes) => serde_json::from_slice(&bytes).unwrap(),
            Err(_) => serde_json::json!([]),
        }
    }
    fn set_marker(&self, field: &str, value: serde_json::Value) {
        let mut marker = self.marker();
        marker[0][field] = value;
        fs::write(self.home.join(stores::MARKER), marker.to_string()).unwrap();
    }
    fn child(&self, op: &str, fault: &str) -> Child {
        let _ = fs::remove_file(self.base.join("result"));
        let mut command = Command::new(std::env::current_exe().unwrap());
        command
            .args(["--exact", "child", "--ignored"])
            .env("ENGINE_OP", op)
            .env("ENGINE_BASE", &self.base)
            .stdout(Stdio::null())
            .stderr(Stdio::null());
        if !fault.is_empty() {
            command.env("DELTA_PROXY_FAULT", fault);
        }
        command.spawn().unwrap()
    }
    /// `None`: the fault point killed the child. Else the results as text.
    fn run(&self, op: &str, fault: &str) -> Option<String> {
        let status = self.child(op, fault).wait().unwrap();
        if status.signal() == Some(libc::SIGKILL) {
            return None;
        }
        assert!(status.success(), "{op} {fault}: {status}");
        Some(fs::read_to_string(self.base.join("result")).unwrap())
    }
    fn walk(&self) -> Vec<PathBuf> {
        let (mut stack, mut out) = (vec![self.base.clone()], vec![]);
        while let Some(dir) = stack.pop() {
            for entry in fs::read_dir(dir).unwrap() {
                let path = entry.unwrap().path();
                if fs::symlink_metadata(&path).unwrap().is_dir() {
                    stack.push(path);
                } else {
                    out.push(path);
                }
            }
        }
        out
    }
    fn no_temporary_files(&self, context: &str) {
        for path in self.walk() {
            let marker_tmp = path.starts_with(&self.home) && !path.starts_with(&self.path);
            let tmp = path.extension().is_some_and(|e| e == "tmp");
            assert!(!tmp || marker_tmp, "{context}: {path:?}");
        }
    }
    fn plaintext(&self) -> usize {
        let has = |p: &PathBuf| {
            let bytes = fs::read(p).unwrap_or_default(); // Not a symlink.
            bytes.windows(9).any(|w| w == b"plaintext")
        };
        self.walk().iter().filter(|p| has(p)).count()
    }
}
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.base);
    }
}

fn save(files: &mut Files, key: &Key, payload: &[u8]) {
    let written = files.write(key, times(), payload, &|| true).unwrap();
    assert!(matches!(written, Written::Saved { allocated } if allocated > 0));
}
fn payload(files: &mut Files, key: &Key) -> Option<Vec<u8>> {
    files.read(key).unwrap().map(|(_, bytes)| bytes)
}
fn scan(files: &mut Files) -> Vec<Entry> {
    let mut out = vec![];
    loop {
        let (batch, done) = files.scan(now(), DAY).unwrap();
        assert!(batch.len() <= 256);
        out.extend(batch);
        if done {
            return out;
        }
    }
}

/// Not a test: the process that the fault tests start.
#[test]
#[ignore]
fn child() {
    let Ok(op) = std::env::var("ENGINE_OP") else {
        return;
    };
    let base = PathBuf::from(std::env::var_os("ENGINE_BASE").unwrap());
    let (home, path) = (base.join("home"), base.join("home/cache"));
    let mut files = Files::new(&home, &path);
    let mut write = |k: &Key| files.write(k, times(), NEW, &|| true).map(|_| 0);
    let results = match op.as_str() {
        "write" => vec![write(&a())],
        "write-twice" => vec![write(&a()), write(&a())],
        "write-new-tenant" => vec![write(&key(3, Kind::Image, 1))],
        "open" => vec![files.probe().map(|()| 0)],
        "scan" => vec![files.scan(now(), DAY).map(|(v, _)| v.len() as u64)],
        "delete" => vec![files.delete(&a()).map(|()| 0)],
        "purge" => vec![stores::purge(&home, Some(&path), &[1; 32])],
        "reset" => vec![stores::reset(&home, Some(&path))],
        "unused" => vec![stores::delete_unused(&home, None)],
        // `data.unlink` fails, so the temporary file of the second write stays.
        "used-tmp" => {
            write(&a()).unwrap();
            let before = files.space().unwrap().used;
            let calls = AtomicU32::new(0);
            let wanted = || calls.fetch_add(1, Ordering::SeqCst) == 0;
            files.write(&a(), times(), NEW, &wanted).unwrap();
            vec![Ok(files.space().unwrap().used - before)]
        }
        #[cfg(debug_assertions)]
        "syncs" => {
            files.probe().unwrap();
            let mut out = vec![];
            let mut count = |run: &mut dyn FnMut()| {
                let now = || [0, 1].map(|i| files::SYNCS[i].load(Ordering::SeqCst));
                let old = now();
                run();
                let new = now();
                out.extend([0, 1].map(|i| Ok(u64::from(new[i] - old[i]))));
            };
            count(&mut || save(&mut files, &a(), OLD));
            count(&mut || save(&mut files, &a(), NEW));
            drop(files);
            count(&mut || assert_eq!(stores::purge(&home, Some(&path), &[1; 32]), Ok(1)));
            out
        }
        "late-marker" => {
            let limit = Duration::from_millis(300);
            let first = stores::command(&home, Some(&path), Some([1; 32]), limit);
            std::env::remove_var("DELTA_PROXY_FAULT");
            let second = stores::purge(&home, Some(&path), &[2; 32]);
            let marker = || fs::read_to_string(home.join(stores::MARKER)).unwrap();
            let before = marker();
            assert!(before.contains(&hex::encode([2; 32])));
            assert!(base.join("gate.reached").exists());
            File::create(base.join("gate")).unwrap();
            std::thread::sleep(Duration::from_millis(400));
            assert_eq!(before, marker());
            vec![first, second]
        }
        _ => panic!("{op}"),
    };
    fs::write(base.join("result"), format!("{results:?}")).unwrap();
}

/// Run `op` with a fault at each point and each hit, and give the points hit.
fn each_point(
    op: &str,
    mode: &str,
    make: &dyn Fn() -> Temp,
    check: &dyn Fn(&Temp, Option<String>, &str),
) -> BTreeSet<String> {
    let steps = "data.mkdir data.write data.sync data.rename data.dirsync data.unlink data.rmdir \
        marker.write marker.sync marker.rename marker.dirsync marker.unlink data.look \
        id.write id.sync id.rename id.dirsync id.unlink lock.create lock.write lock.unlink \
        root.mkdir root.rmdir root.dirsync probe.write probe.sync probe.unlink \
        purge.dirsync purge.fullsync";
    let mut hit = BTreeSet::new();
    for step in steps.split_whitespace() {
        for side in ["before", "after"] {
            for n in 1..20 {
                let at = format!("{step}.{side}#{n}");
                // `abort` tells if the point is reached at all.
                if mode != "abort" && make().run(op, &format!("{at}=abort")).is_some() {
                    break;
                }
                let t = make();
                let result = t.run(op, &format!("{at}={mode}"));
                if mode == "abort" && result.is_some() {
                    break;
                }
                hit.insert(format!("{step}.{side}"));
                check(&t, result, &format!("{op} {at}={mode}"));
            }
        }
    }
    hit
}
fn assert_hit(hit: &BTreeSet<String>, steps: &str) {
    for step in steps.split_whitespace() {
        for side in ["before", "after"] {
            let name = format!("{step}.{side}");
            assert!(hit.contains(&name), "{name} not reached");
        }
    }
}

#[test]
fn round_trip_and_reopen() {
    let t = Temp::new();
    let mut files = t.open();
    let image = key(1, Kind::Image, 7);
    let time = times();
    for (k, data) in [(a(), OLD), (image, &[][..])] {
        assert_eq!(files.read(&k).unwrap(), None);
        files.write(&k, time, data, &|| true).unwrap();
        let (entry, bytes) = files.read(&k).unwrap().unwrap();
        assert_eq!((entry.key, entry.times, &bytes[..]), (k, time, data));
        assert_eq!(entry.payload_len, data.len() as u64);
    }
    save(&mut files, &a(), NEW);
    assert_eq!(fs::metadata(t.file(&a())).unwrap().mode() & 0o7777, 0o600);
    drop(files);
    let mut files = t.open();
    assert_eq!(payload(&mut files, &a()).unwrap(), NEW);
    assert_eq!(scan(&mut files).len(), 2);
    files.delete(&a()).unwrap();
    files.delete(&a()).unwrap();
    files.delete(&image).unwrap();
    assert!(!t.file(&a()).parent().unwrap().exists());
    assert_eq!(files.read(&a()).unwrap(), None);
}

#[test]
fn bad_files_are_misses_and_are_deleted() {
    fn header(path: &Path, change: &dyn Fn(&mut [u8])) {
        let mut bytes = fs::read(path).unwrap();
        change(&mut bytes);
        let sum = Sha256::digest(&bytes[..224]);
        bytes[224..256].copy_from_slice(&sum);
        fs::write(path, bytes).unwrap();
    }
    fn flip(path: &Path, at: u64) {
        let f = OpenOptions::new().read(true).write(true).open(path);
        let (f, mut byte) = (f.unwrap(), [0]);
        f.read_exact_at(&mut byte, at).unwrap();
        f.write_all_at(&[byte[0] ^ 1], at).unwrap();
    }
    let cut = |p: &Path, n| {
        let f = OpenOptions::new().write(true).open(p).unwrap();
        f.set_len(n).unwrap();
    };
    // The second value: the header shows the fault, so the scan finds it.
    type Damage<'a> = (&'a str, bool, Box<dyn Fn(&Path) + 'a>);
    let cases: Vec<Damage> = vec![
        ("empty", true, Box::new(|p| cut(p, 0))),
        ("cut header", true, Box::new(|p| cut(p, 255))),
        ("cut payload", true, Box::new(|p| cut(p, 260))),
        ("longer", true, Box::new(|p| cut(p, 1000))),
        ("magic", true, Box::new(|p| flip(p, 0))),
        ("header bit", true, Box::new(|p| flip(p, 85))),
        ("unused header bit", true, Box::new(|p| flip(p, 200))),
        ("header checksum", true, Box::new(|p| flip(p, 230))),
        ("payload bit", false, Box::new(|p| flip(p, 260))),
        ("version", true, Box::new(|p| header(p, &|h| h[8] = 1))),
        ("kind", true, Box::new(|p| header(p, &|h| h[12] = 1))),
        ("tenant", true, Box::new(|p| header(p, &|h| h[16] = 9))),
        ("id", true, Box::new(|p| header(p, &|h| h[48] = 9))),
        (
            "future",
            true,
            Box::new(|p| {
                let time = SystemTime::now() + Duration::from_secs(310);
                let f = OpenOptions::new().write(true).open(p).unwrap();
                f.set_modified(time).unwrap();
            }),
        ),
    ];
    let t = Temp::new();
    let mut files = t.open();
    for (name, in_header, damage) in &cases {
        save(&mut files, &a(), OLD);
        damage(&t.file(&a()));
        assert_eq!(files.read(&a()).unwrap(), None, "{name}");
        assert!(!t.file(&a()).exists(), "{name}");
        save(&mut files, &a(), OLD);
        damage(&t.file(&a()));
        assert_eq!(scan(&mut files).len(), usize::from(!in_header), "{name}");
        assert_eq!(t.file(&a()).exists(), !in_header, "{name}");
    }
    // A valid file of another tenant, kind or id under this name.
    for from in [b(), key(1, Kind::Image, 7), key(1, Kind::Session, 8)] {
        save(&mut files, &a(), OLD);
        save(&mut files, &from, NEW);
        fs::rename(t.file(&from), t.file(&a())).unwrap();
        assert_eq!(files.read(&a()).unwrap(), None);
        assert!(!t.file(&a()).exists());
    }
}

#[test]
fn permission_error_deletes_nothing_but_expiry_works() {
    let t = Temp::filled();
    let mut files = t.open();
    // A second link is refused. The time is in the future.
    let other = t.base.join("link");
    fs::hard_link(t.file(&a()), &other).unwrap();
    let file = OpenOptions::new().write(true).open(&other).unwrap();
    let future = SystemTime::now() + Duration::from_secs(9000);
    file.set_modified(future).unwrap();
    assert_eq!(files.read(&a()), Err(Fault::Io));
    assert_eq!(files.touch(&a(), now()), Err(Fault::Io));
    let entries = scan(&mut files);
    assert_eq!(entries.len(), 2);
    assert!(entries.iter().all(|e| e.times.last_use <= now()));
    assert!(t.file(&a()).exists());
    files.delete(&a()).unwrap();
    assert!(!t.file(&a()).exists());
}

#[test]
fn write_is_dropped_when_not_wanted() {
    let t = Temp::filled();
    let mut files = t.open();
    let calls = AtomicU32::new(0);
    // Wanted at the start, not wanted just before the rename.
    let wanted = || calls.fetch_add(1, Ordering::SeqCst) == 0;
    let result = files.write(&a(), times(), NEW, &wanted);
    assert_eq!(result, Ok(Written::Dropped));
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(payload(&mut files, &a()).unwrap(), OLD);
    t.no_temporary_files("dropped");
}

#[test]
fn late_write_keeps_the_real_last_use() {
    let t = Temp::new();
    let mut files = t.open();
    let time = Times {
        created: now() - 9000,
        last_use: now() - 5000,
        ttl: 2 * DAY,
    };
    files.write(&a(), time, OLD, &|| true).unwrap();
    let mtime = |t: &Temp| fs::metadata(t.file(&a())).unwrap().mtime() as u64;
    assert_eq!(mtime(&t), time.last_use);
    let entry = scan(&mut files)[0];
    assert_eq!(entry.times.last_use, time.last_use);
    assert_eq!(entry.times.ttl, DAY); // At most the present TTL.
    assert_eq!(files.touch(&a(), now() - 3), Ok(true));
    assert!(mtime(&t) >= now() - 4);
    assert_eq!(files.touch(&b(), now()), Ok(false));
}

#[test]
fn scan_in_batches_deletes_temporary_files_and_counts_blocks() {
    let t = Temp::new();
    let mut files = t.open();
    let empty = files.space().unwrap().used;
    for n in 0..600u32 {
        let mut k = key((n % 3) as u8, Kind::Image, 0);
        k.id[..4].copy_from_slice(&n.to_le_bytes());
        save(&mut files, &k, OLD);
    }
    let used = files.space().unwrap().used;
    let tmp = t.file(&key(1, Kind::Image, 9)).with_extension("tmp");
    fs::write(&tmp, NEW).unwrap();
    drop(files);
    let mut files = t.open();
    let entries = scan(&mut files);
    let keys: BTreeSet<_> = entries.iter().map(|e| e.key).collect();
    assert_eq!((entries.len(), keys.len()), (600, 600));
    assert!(!tmp.exists());
    let sum: u64 = entries.iter().map(|e| e.allocated).sum();
    assert_eq!(files.space().unwrap().used, sum + empty);
    assert_eq!(used, sum + empty);
    assert!(files.space().unwrap().free > 0);
}

#[test]
#[cfg_attr(not(debug_assertions), ignore = "no fault points")]
fn abort_in_write_leaves_old_or_new() {
    let hit = each_point("write", "abort", &Temp::filled, &|t, _, at| {
        let mut files = t.open();
        assert_eq!(scan(&mut files).len(), 2, "{at}");
        let bytes = payload(&mut files, &a()).unwrap();
        assert!(bytes == OLD || bytes == NEW, "{at}");
        assert_eq!(payload(&mut files, &b()).unwrap(), OLD, "{at}");
        t.no_temporary_files(at);
    });
    assert_hit(&hit, "data.write data.sync data.rename data.dirsync");
}

#[test]
#[cfg_attr(not(debug_assertions), ignore = "no fault points")]
fn abort_in_open_and_first_write_leaves_new_or_miss() {
    let hit = each_point("write-new-tenant", "abort", &Temp::new, &|t, _, at| {
        let mut files = t.open();
        let k = key(3, Kind::Image, 1);
        let count = scan(&mut files).len();
        let bytes = payload(&mut files, &k);
        assert_eq!(count, usize::from(bytes.is_some()), "{at}");
        assert!(bytes.is_none_or(|b| b == NEW), "{at}");
        t.no_temporary_files(at);
        let id = fs::read_to_string(t.path.join("ID")).unwrap();
        let marker = t.marker();
        assert_eq!(
            (&marker[0]["id"], marker.as_array().unwrap().len()),
            (&id.into(), 1)
        );
        assert_eq!(marker[0]["state"], "active", "{at}");
    });
    assert_hit(
        &hit,
        "root.mkdir root.dirsync lock.create lock.write id.write id.sync id.rename id.dirsync \
         marker.write marker.sync marker.rename marker.dirsync data.mkdir data.rename",
    );
}

#[test]
#[cfg_attr(not(debug_assertions), ignore = "no fault points")]
fn abort_in_probe_scan_and_delete() {
    let hit = each_point("open", "abort", &Temp::filled, &|t, _, at| {
        assert_eq!(scan(&mut t.open()).len(), 2, "{at}");
        t.no_temporary_files(at);
    });
    assert_hit(&hit, "probe.write probe.sync probe.unlink");
    let with_tmp = || {
        let t = Temp::filled();
        fs::write(t.file(&a()).with_extension("tmp"), NEW).unwrap();
        t
    };
    for op in ["scan", "delete"] {
        let hit = each_point(op, "abort", &with_tmp, &|t, _, at| {
            assert!(!scan(&mut t.open()).is_empty(), "{at}");
            t.no_temporary_files(at);
        });
        assert_hit(&hit, "data.unlink");
    }
}

#[test]
#[cfg_attr(not(debug_assertions), ignore = "no fault points")]
fn error_at_each_point_and_a_second_write_in_the_same_process() {
    each_point("write-twice", "error", &Temp::filled, &|t, result, at| {
        let result = result.unwrap();
        // A fault in the first write must not stop the second one.
        let second = at.contains("#1=").then(|| result.ends_with("Ok(0)]"));
        assert!(second.unwrap_or(result.contains("Ok(0)")), "{at}: {result}");
        t.no_temporary_files(at);
        assert_eq!(payload(&mut t.open(), &a()).unwrap(), NEW, "{at}");
    });
    let t = Temp::filled();
    assert_eq!(
        t.run("write", "data.write.before=full").unwrap(),
        "[Err(Full)]"
    );
    assert_eq!(payload(&mut t.open(), &a()).unwrap(), OLD);
}

/// All of tenant 1 is gone, and tenant 2 is untouched.
fn purged(t: &Temp, at: &str) {
    assert!(!t.file(&a()).exists(), "{at}");
    assert_eq!(payload(&mut t.open(), &b()).unwrap(), OLD, "{at}");
    assert_eq!(t.marker()[0]["purge"], serde_json::json!([]), "{at}");
}

#[test]
#[cfg_attr(not(debug_assertions), ignore = "no fault points")]
fn purge_with_a_fault_at_each_point_continues() {
    for mode in ["abort", "error"] {
        let hit = each_point("purge", mode, &Temp::filled, &|t, result, at| {
            if result.is_some_and(|r| r.contains("Ok")) {
                assert!(!t.file(&a()).exists(), "{at}");
            }
            // A new start finishes a purge that is in the marker.
            let pending = t.marker()[0]["purge"] != serde_json::json!([]);
            drop(t.open());
            assert!(!pending || !t.file(&a()).exists(), "{at}");
            stores::purge(&t.home, Some(&t.path), &[1; 32]).unwrap();
            purged(t, at);
        });
        assert_hit(
            &hit,
            "marker.rename data.unlink purge.dirsync purge.fullsync",
        );
    }
}

#[test]
#[cfg_attr(not(debug_assertions), ignore = "no fault points")]
fn failed_directory_sync_in_purge_then_repeated() {
    let t = Temp::filled();
    let first = t.run("purge", "purge.dirsync.before=error").unwrap();
    assert!(first.contains("Err"), "{first}");
    assert!(!t.file(&a()).exists());
    assert_eq!(t.marker()[0]["purge"][0], hex::encode([1; 32]));
    // Zero matches now, but the syncs must still run and can still fail.
    let again = t.run("purge", "purge.fullsync.before=error").unwrap();
    assert!(again.contains("Err"), "{again}");
    assert_eq!(t.run("purge", "").unwrap(), "[Ok(0)]");
    purged(&t, "repeated");
}

#[test]
#[cfg_attr(not(debug_assertions), ignore = "no fault points")]
fn reset_with_a_fault_at_each_point_continues() {
    for mode in ["abort", "error"] {
        let hit = each_point("reset", mode, &Temp::filled, &|t, result, at| {
            if result.is_some_and(|r| r.contains("Ok")) {
                assert_eq!(t.plaintext(), 0, "{at}");
            }
            let pending = t.marker()[0]["purge"] != serde_json::json!([]);
            let left = scan(&mut t.open()).len();
            assert!(left == 0 || !pending && left == 2, "{at}: {left}");
            stores::reset(&t.home, Some(&t.path)).unwrap();
            assert_eq!((t.plaintext(), scan(&mut t.open()).len()), (0, 0), "{at}");
            assert_eq!(t.marker()[0]["state"], "active", "{at}");
            t.no_temporary_files(at);
        });
        assert_hit(
            &hit,
            "marker.rename marker.dirsync data.unlink data.rmdir purge.dirsync purge.fullsync",
        );
    }
}

#[test]
#[cfg_attr(not(debug_assertions), ignore = "no fault points")]
fn unused_store_is_deleted_after_a_fault_at_each_point() {
    // The flag is false for a store on another volume.
    for home_volume in [true, false] {
        let make = || {
            let t = Temp::filled();
            t.set_marker("home_volume", home_volume.into());
            t
        };
        for mode in ["abort", "error"] {
            let hit = each_point("unused", mode, &make, &|t, _, at| {
                let _ = stores::continue_deletions(&t.home, None);
                stores::delete_unused(&t.home, None).unwrap();
                // After a crash LOCK and ID can stay, but no plaintext.
                assert_eq!(t.plaintext(), 0, "{at}");
                let left = files::names(&t.path).unwrap();
                assert!(
                    left.iter().all(|n| n == "LOCK" || n == "ID"),
                    "{at}: {left:?}"
                );
                assert_eq!(t.marker(), serde_json::json!([]), "{at}");
            });
            assert_hit(
                &hit,
                "marker.rename data.unlink id.unlink lock.unlink root.rmdir",
            );
        }
    }
}

#[test]
fn unmounted_path_is_never_a_successful_delete() {
    let t = Temp::filled();
    let away = t.base.join("away");
    let mut files = t.open();
    t.set_marker("home_volume", false.into());
    fs::rename(&t.path, &away).unwrap();
    for empty_directory in [false, true] {
        if empty_directory {
            fs::create_dir(&t.path).unwrap();
            fs::set_permissions(&t.path, Permissions::from_mode(0o700)).unwrap();
        }
        assert_eq!(files.delete(&a()), Err(Fault::Missing));
        assert_eq!(files.read(&a()), Err(Fault::Missing));
        assert_eq!(files.touch(&a(), now()), Err(Fault::Missing));
        assert_eq!(files.probe(), Err(Fault::Missing));
        assert_eq!(files.scan(now(), DAY), Err(Fault::Missing));
        for tenant in [None, Some([1; 32])] {
            let result = stores::command(&t.home, Some(&t.path), tenant, stores::LIMIT);
            assert_eq!(result, Err(Fault::Missing));
        }
        assert_eq!(stores::delete_unused(&t.home, None), Err(Fault::Missing));
        assert_eq!(t.marker()[0]["state"], "delete");
        t.set_marker("state", "active".into());
    }
    t.set_marker("state", "delete".into());
    fs::remove_dir(&t.path).unwrap();
    fs::rename(&away, &t.path).unwrap();
    // Mounted again: the deletion that the marker holds is finished.
    assert_eq!(stores::continue_deletions(&t.home, None), Ok(2));
    assert!(!t.path.exists());
}

#[test]
fn missing_store_on_the_home_volume_is_made_again() {
    let t = Temp::filled();
    let mut files = t.open();
    fs::remove_dir_all(&t.path).unwrap();
    assert_eq!(files.delete(&a()), Err(Fault::Missing));
    files.probe().unwrap();
    files.delete(&a()).unwrap();
    assert_eq!(scan(&mut files).len(), 0);
    drop(files);
    fs::remove_dir_all(&t.path).unwrap();
    assert_eq!(stores::delete_unused(&t.home, None), Ok(0));
    assert_eq!(t.marker(), serde_json::json!([]));
}

#[test]
fn foreign_files_survive_every_deletion() {
    let t = Temp::filled();
    let outside = t.base.join("outside");
    fs::write(&outside, "keep").unwrap();
    let tenant = t.file(&a()).parent().unwrap().to_path_buf();
    let upper = format!("s{}", "A".repeat(64));
    let foreign = [
        t.path.join("notes.txt"),
        tenant.join("notes.txt"),
        tenant.join(upper),
        tenant.join(format!("s{}.bak", "a".repeat(64))),
    ];
    for path in &foreign {
        fs::write(path, "keep").unwrap();
    }
    let link = tenant.join(format!("s{}", "b".repeat(64)));
    symlink(&outside, &link).unwrap();
    let directory = tenant.join(format!("s{}", "c".repeat(64)));
    fs::create_dir(&directory).unwrap();
    scan(&mut t.open());
    stores::purge(&t.home, Some(&t.path), &[1; 32]).unwrap();
    stores::reset(&t.home, Some(&t.path)).unwrap();
    stores::delete_unused(&t.home, None).unwrap();
    assert_eq!(t.plaintext(), 0);
    for path in foreign.iter().chain([&outside]) {
        assert_eq!(fs::read_to_string(path).unwrap(), "keep", "{path:?}");
    }
    assert!(link.is_symlink() && directory.is_dir());
    // It has no LOCK now, so it is not ours any more.
    assert_eq!(t.marker(), serde_json::json!([]));
    let mut files = Files::new(&t.home, &t.path);
    assert_eq!(files.probe(), Err(Fault::Foreign));
}

#[test]
fn foreign_directories_are_refused_unchanged() {
    // The second one is a store of the unreleased engine.
    for names in [&["file"][..], &["LOCK", "HEAD"], &["ID"]] {
        let t = Temp::new();
        fs::create_dir(&t.path).unwrap();
        fs::set_permissions(&t.path, Permissions::from_mode(0o700)).unwrap();
        for name in names {
            fs::write(t.path.join(name), "").unwrap();
            fs::set_permissions(t.path.join(name), Permissions::from_mode(0o600)).unwrap();
        }
        let mut files = Files::new(&t.home, &t.path);
        assert_eq!(files.probe(), Err(Fault::Foreign));
        assert_eq!(
            files.write(&a(), times(), OLD, &|| true),
            Err(Fault::Foreign)
        );
        for tenant in [None, Some([1; 32])] {
            let result = stores::command(&t.home, Some(&t.path), tenant, stores::LIMIT);
            assert_eq!(result, Err(Fault::Foreign));
        }
        assert_eq!(stores::delete_unused(&t.home, None), Ok(0));
        assert_eq!(fs::read_dir(&t.path).unwrap().count(), names.len());
        assert_eq!(t.marker(), serde_json::json!([]));
    }
}

#[test]
fn unsafe_paths_are_refused() {
    let t = Temp::new();
    let real = t.base.join("real");
    fs::create_dir(&real).unwrap();
    symlink(&real, t.home.join("link")).unwrap();
    for path in [
        t.home.join("link/cache"),
        t.home.join("link"),
        t.home.join("../x"),
    ] {
        assert_eq!(Files::new(&t.home, &path).probe(), Err(Fault::Foreign));
    }
    fs::set_permissions(&real, Permissions::from_mode(0o777)).unwrap();
    let open = real.join("cache");
    assert_eq!(Files::new(&t.home, &open).probe(), Err(Fault::Foreign));
    assert_eq!(fs::read_dir(&real).unwrap().count(), 0);
}

#[test]
fn same_image_in_two_tenants_and_purge_of_one() {
    let t = Temp::new();
    let (one, two) = (key(1, Kind::Image, 5), key(2, Kind::Image, 5));
    let mut files = t.open();
    save(&mut files, &one, OLD);
    save(&mut files, &two, OLD);
    fs::write(t.file(&one).with_extension("tmp"), NEW).unwrap();
    // The store must be closed for a purge.
    let busy = stores::purge(&t.home, Some(&t.path), &[1; 32]);
    assert_eq!(busy, Err(Fault::Locked));
    drop(files);
    assert_eq!(stores::purge(&t.home, Some(&t.path), &[1; 32]), Ok(2));
    assert!(!t.file(&one).parent().unwrap().exists());
    assert_eq!(payload(&mut t.open(), &two).unwrap(), OLD);
}

#[test]
fn another_store_id_is_adopted_but_never_deleted_automatically() {
    let t = Temp::filled();
    let inode = |t: &Temp| fs::metadata(t.path.join("LOCK")).unwrap().ino();
    let lock = inode(&t);
    let mut files = t.open();
    fs::write(t.path.join("ID"), "f".repeat(32)).unwrap();
    assert_eq!(files.delete(&a()), Err(Fault::Missing));
    let write = files.write(&a(), times(), NEW, &|| true);
    assert_eq!(write, Err(Fault::Missing));
    drop(files);
    assert_eq!(stores::delete_unused(&t.home, None), Err(Fault::Missing));
    assert_eq!(t.plaintext(), 2);
    // Adoption: a new ID in both places, the same LOCK, the same files.
    t.set_marker("state", "active".into());
    assert_eq!(scan(&mut t.open()).len(), 2);
    let id = fs::read_to_string(t.path.join("ID")).unwrap();
    assert_ne!(id, "f".repeat(32));
    assert_eq!(t.marker()[0]["id"], id);
    // A lost marker is the same case.
    fs::remove_file(t.home.join(stores::MARKER)).unwrap();
    assert_eq!(stores::purge(&t.home, Some(&t.path), &[1; 32]), Ok(1));
    assert_eq!(scan(&mut t.open()).len(), 1);
    assert_eq!(inode(&t), lock);
}

#[test]
fn pending_purge_does_not_continue_in_a_store_with_another_id() {
    for what in ["*".to_string(), hex::encode([1; 32])] {
        let t = Temp::filled();
        t.set_marker("purge", serde_json::json!([what]));
        fs::write(t.path.join("ID"), "f".repeat(32)).unwrap();
        let mut files = Files::new(&t.home, &t.path);
        assert_eq!(files.probe(), Err(Fault::Missing));
        assert_eq!(t.plaintext(), 2);
        assert_eq!(t.marker()[0]["purge"][0], what);
        // The user repeats the command: now it is not automatic.
        assert_eq!(stores::reset(&t.home, Some(&t.path)), Ok(2));
        assert_eq!(scan(&mut t.open()).len(), 0);
    }
}

#[test]
fn symlinked_tenant_is_never_followed_or_reported_as_deleted() {
    let t = Temp::filled();
    let mut files = t.open();
    let (dir, out) = (
        t.file(&a()).parent().unwrap().to_path_buf(),
        t.base.join("out"),
    );
    fs::rename(&dir, &out).unwrap();
    symlink(&out, &dir).unwrap();
    let old = fs::metadata(t.file(&a())).unwrap().modified().unwrap();
    assert_eq!(files.delete(&a()), Err(Fault::Io));
    assert_eq!(files.read(&a()), Err(Fault::Io));
    assert_eq!(files.touch(&a(), now()), Err(Fault::Io));
    assert_eq!(files.write(&a(), times(), NEW, &|| true), Err(Fault::Io));
    assert_eq!(scan(&mut files).len(), 1);
    drop(files);
    let purge = stores::purge(&t.home, Some(&t.path), &[1; 32]);
    assert_eq!(purge, Err(Fault::Foreign));
    assert_eq!(stores::reset(&t.home, Some(&t.path)), Err(Fault::Foreign));
    assert!(!t.file(&b()).exists()); // It does not stop the others.
    let meta = fs::metadata(t.file(&a())).unwrap();
    assert_eq!((t.plaintext(), meta.modified().unwrap()), (1, old));
    fs::remove_file(&dir).unwrap();
    fs::rename(&out, &dir).unwrap();
    drop(t.open()); // Continues the reset.
    assert_eq!(t.plaintext(), 0);
}

#[test]
fn only_an_absent_path_counts_as_a_deleted_store() {
    for file in [false, true] {
        for configured in [false, true] {
            let t = Temp::filled();
            let moved = t.base.join("bigger-disk");
            fs::rename(&t.path, &moved).unwrap();
            if file {
                fs::write(&t.path, "").unwrap();
            } else {
                symlink(&moved, &t.path).unwrap();
            }
            let path = configured.then_some(&*t.path);
            for _ in 0..2 {
                assert_eq!(stores::reset(&t.home, path), Err(Fault::Foreign));
                assert_eq!(
                    (t.plaintext(), t.marker().as_array().unwrap().len()),
                    (2, 1)
                );
            }
            fs::remove_file(&t.path).unwrap();
            fs::rename(&moved, &t.path).unwrap();
            assert_eq!(stores::reset(&t.home, path), Ok(2));
            assert_eq!(t.plaintext(), 0);
        }
    }
}

#[test]
fn deletion_in_a_store_that_another_home_adopted() {
    for state in ["delete", "creating"] {
        for tenant in [None, Some([1; 32])] {
            for configured in [false, true] {
                let t = Temp::filled();
                t.set_marker("state", state.into());
                t.set_marker("cleared", true.into()); // From the first version.
                fs::write(t.path.join(files::ID), "ab".repeat(16)).unwrap();
                assert_eq!(stores::delete_unused(&t.home, None), Err(Fault::Missing));
                let again = stores::continue_deletions(&t.home, None);
                assert_eq!(again.is_err(), state == "delete");
                assert_eq!(
                    (t.plaintext(), t.marker().as_array().unwrap().len()),
                    (2, 1)
                );
                // Only the user can continue it.
                let path = configured.then_some(&*t.path);
                stores::command(&t.home, path, tenant, stores::LIMIT).unwrap();
                assert_eq!(t.plaintext(), 0);
            }
        }
    }
}

#[test]
fn retired_store_that_lost_its_lock_is_deleted_by_a_reset() {
    let t = Temp::filled();
    fs::remove_file(t.path.join("LOCK")).unwrap();
    assert_eq!(stores::delete_unused(&t.home, None), Err(Fault::Missing));
    assert_eq!(stores::reset(&t.home, None), Ok(2));
    assert!(!t.path.exists());
    assert_eq!(t.marker(), serde_json::json!([]));
}

#[test]
fn damaged_marker_is_repaired_by_a_reset_that_does_not_claim_success() {
    for text in ["", "{cut"] {
        let t = Temp::filled();
        let (marker, bad) = (t.home.join(stores::MARKER), t.home.join(stores::BAD_MARKER));
        fs::write(&marker, text).unwrap();
        assert_eq!(Files::new(&t.home, &t.path).probe(), Err(Fault::Io));
        assert_eq!(stores::delete_unused(&t.home, None), Err(Fault::Io));
        let purge = stores::purge(&t.home, Some(&t.path), &[1; 32]);
        assert_eq!(
            (purge, t.plaintext(), bad.exists()),
            (Err(Fault::Io), 2, false)
        );
        for _ in 0..2 {
            assert_eq!(stores::reset(&t.home, Some(&t.path)), Err(Fault::Io));
            assert_eq!(t.plaintext(), 0);
        }
        assert_eq!(stores::unknown_stores(&t.home).unwrap(), Some(bad.clone()));
        assert_eq!(fs::read_to_string(&bad).unwrap(), text);
        assert_eq!(fs::metadata(&bad).unwrap().mode() & 0o7777, 0o600);
        save(&mut t.open(), &a(), OLD); // The store works again.
        fs::remove_file(&bad).unwrap();
        assert_eq!(stores::reset(&t.home, Some(&t.path)), Ok(1));
    }
}

#[test]
fn second_damaged_marker_does_not_replace_the_first() {
    let t = Temp::filled();
    let marker = t.home.join(stores::MARKER);
    let bad = t.home.join(stores::BAD_MARKER);
    fs::write(&bad, "{first").unwrap();
    fs::write(&marker, "{second").unwrap();
    assert_eq!(stores::reset(&t.home, Some(&t.path)), Err(Fault::Io));
    // Each one can name other stores, so both must stay.
    assert_eq!(fs::read_to_string(&bad).unwrap(), "{first");
    assert_eq!(fs::read_to_string(&marker).unwrap(), "{second");
}

#[test]
fn wrong_modes_on_our_objects_are_repaired() {
    let t = Temp::filled();
    let (file, marker) = (t.file(&a()), t.home.join(stores::MARKER));
    let tenant = file.parent().unwrap().to_path_buf();
    let (lock, id) = (t.path.join("LOCK"), t.path.join("ID"));
    let all = [&t.path, &lock, &id, &marker, &tenant, &file];
    let set = |path: &Path, m| fs::set_permissions(path, Permissions::from_mode(m)).unwrap();
    let get = |path: &Path| fs::metadata(path).unwrap().mode() & 0o7777;
    let good = all.map(|p| get(p));
    for bad in [0o755, 0o000] {
        for (path, good) in all.iter().zip(good) {
            set(path, bad);
            let mut files = t.open();
            assert_eq!(payload(&mut files, &a()).unwrap(), OLD, "{path:?} {bad:o}");
            save(&mut files, &a(), OLD);
            assert_eq!(get(path), good, "{path:?} {bad:o}");
        }
    }
    // The whole tree, from the inside to the outside.
    all.iter().rev().for_each(|p| set(p, 0o755));
    assert_eq!(stores::reset(&t.home, Some(&t.path)), Ok(2));
    // Not ours alone: a hard link stays refused.
    fs::hard_link(&lock, t.base.join("link")).unwrap();
    assert_eq!(Files::new(&t.home, &t.path).probe(), Err(Fault::Foreign));
}

#[test]
fn first_start_before_the_volume_is_mounted_leaves_no_entry() {
    let t = Temp::new();
    let parent = t.base.join("Volumes");
    fs::create_dir(&parent).unwrap();
    fs::set_permissions(&parent, Permissions::from_mode(0o555)).unwrap();
    let path = parent.join("X/cache");
    assert_eq!(Files::new(&t.home, &path).probe(), Err(Fault::Io));
    assert_eq!(t.marker(), serde_json::json!([]));
    fs::set_permissions(&parent, Permissions::from_mode(0o755)).unwrap();
    Files::new(&t.home, &path).probe().unwrap();
}

#[test]
#[cfg_attr(not(debug_assertions), ignore = "no fault points")]
fn first_open_heals_after_a_fault_at_each_point() {
    for mode in ["error", "full"] {
        let hit = each_point("write-new-tenant", mode, &Temp::new, &|t, _, at| {
            let mut files = t.open();
            save(&mut files, &a(), NEW);
            assert_eq!(payload(&mut files, &a()).unwrap(), NEW, "{at}");
        });
        assert_hit(
            &hit,
            "root.mkdir lock.write id.rename marker.write data.mkdir",
        );
    }
}

#[test]
#[cfg_attr(not(debug_assertions), ignore = "no fault points")]
fn timed_out_command_never_replaces_a_newer_marker() {
    let t = Temp::filled();
    let _keep = t.open(); // Holds the store, so both purges stay pending.
    let gate = t.base.join("gate");
    for at in "unlink.before unlink.after write.before sync.before rename.before".split(' ') {
        let _ = fs::remove_file(&gate);
        let _ = fs::remove_file(t.base.join("gate.reached"));
        t.set_marker("purge", serde_json::json!([]));
        fs::write(t.home.join("cache.stores.tmp"), "old").unwrap();
        let fault = format!("marker.{at}#1=block:{}", gate.display());
        let result = t.run("late-marker", &fault).unwrap();
        assert_eq!(result, "[Err(Io), Err(Locked)]", "{at}");
    }
}

#[test]
#[cfg_attr(not(debug_assertions), ignore = "no counters")]
fn real_syncs_per_write_and_purge() {
    // Files, directories. New tenant: tenant and root. Rewrite: tenant.
    // Purge: marker twice, then root, its parent and the full sync.
    let counts = "[Ok(1), Ok(2), Ok(1), Ok(1), Ok(2), Ok(5)]";
    assert_eq!(Temp::new().run("syncs", "").unwrap(), counts);
}

/// Start `op`, wait for `point`, run `change`, and give the result.
fn change_at(t: &Temp, op: &str, point: &str, change: &dyn Fn()) -> String {
    let gate = t.base.join("gate");
    let mut child = t.child(op, &format!("{point}=block:{}", gate.display()));
    wait_for(&t.base.join("gate.reached"));
    change();
    File::create(&gate).unwrap();
    assert!(child.wait().unwrap().success());
    fs::read_to_string(t.base.join("result")).unwrap()
}

#[test]
#[cfg_attr(not(debug_assertions), ignore = "no fault points")]
fn store_that_changes_during_an_operation() {
    // Another ID after the first unlink: no unlink after that.
    let t = Temp::filled();
    let result = change_at(&t, "reset", "data.unlink.after#1", &|| {
        fs::write(t.path.join("ID"), "f".repeat(32)).unwrap();
    });
    assert_eq!((&*result, t.plaintext()), ("[Err(Missing)]", 1));
    // Unmounted between the check and the unlink, or during a scan.
    for op in ["delete", "scan"] {
        let t = Temp::filled();
        fs::write(t.file(&a()).with_extension("tmp"), NEW).unwrap();
        // For `delete`, the second hit is the file itself.
        let point = if op == "scan" {
            "data.look.before#1"
        } else {
            "data.look.before#2"
        };
        let result = change_at(&t, op, point, &|| {
            fs::rename(&t.path, t.base.join("away")).unwrap();
        });
        assert_eq!(result, "[Err(Missing)]", "{op}");
    }
}

#[test]
fn used_equals_the_blocks_on_the_disk() {
    let t = Temp::filled();
    let mut files = t.open();
    let check = |files: &mut Files| {
        let blocks = |p: PathBuf| fs::metadata(p).unwrap().blocks() * 512;
        let all = t.walk().into_iter().filter(|p| p.starts_with(&t.path));
        assert_eq!(files.space().unwrap().used, all.map(blocks).sum::<u64>());
    };
    for _ in 0..2 {
        scan(&mut files); // The second scan in one engine starts from zero.
        check(&mut files);
    }
    for size in [100_000, 10, 50_000] {
        save(&mut files, &a(), &vec![7; size]);
        check(&mut files);
    }
    files.delete(&a()).unwrap();
    check(&mut files);
}

#[test]
#[cfg_attr(not(debug_assertions), ignore = "no fault points")]
fn used_counts_a_temporary_file_that_stays() {
    let t = Temp::filled();
    let result = t.run("used-tmp", "data.unlink.before=error").unwrap();
    let tmp = fs::metadata(t.file(&a()).with_extension("tmp")).unwrap();
    assert!(tmp.blocks() > 0);
    assert_eq!(result, format!("[Ok({})]", tmp.blocks() * 512));
}

#[test]
fn stale_temporary_files_are_retried_and_deleted_with_the_key() {
    let t = Temp::filled();
    let mut files = t.open();
    let tmp = t.file(&a()).with_extension("tmp");
    // A directory blocks the write and cannot be unlinked, so it is stale.
    fs::create_dir(&tmp).unwrap();
    assert_eq!(files.write(&a(), times(), NEW, &|| true), Err(Fault::Io));
    fs::remove_dir(&tmp).unwrap();
    fs::write(&tmp, NEW).unwrap();
    files.space().unwrap(); // Any call retries it.
    assert!(!tmp.exists());
    // This one is not known as stale: only `delete` can remove it.
    fs::write(&tmp, NEW).unwrap();
    files.delete(&a()).unwrap();
    assert!(!tmp.exists());
}

#[test]
#[cfg_attr(not(debug_assertions), ignore = "no fault points")]
fn purge_with_no_store_still_syncs() {
    let t = Temp::new();
    let failed = t.run("purge", "purge.fullsync.before=error").unwrap();
    assert!(failed.contains("Err"), "{failed}");
    assert_eq!(t.run("purge", "").unwrap(), "[Ok(0)]");
}

#[test]
fn lost_lock_or_id_is_made_again() {
    for name in ["LOCK", "ID"] {
        let t = Temp::filled();
        let id = t.marker()[0]["id"].clone();
        fs::remove_file(t.path.join(name)).unwrap();
        assert_eq!(scan(&mut t.open()).len(), 2, "{name}");
        assert_eq!(t.marker()[0]["id"], id);
        // With a file that is not ours, a lost LOCK makes it foreign.
        fs::write(t.path.join("notes"), "").unwrap();
        fs::remove_file(t.path.join("LOCK")).unwrap();
        let mut files = Files::new(&t.home, &t.path);
        assert_eq!(files.probe(), Err(Fault::Foreign));
    }
}

#[test]
fn reset_works_after_a_lost_lock_or_id() {
    for name in ["LOCK", "ID"] {
        for state in ["active", "delete"] {
            let t = Temp::filled();
            t.set_marker("state", state.into());
            fs::remove_file(t.path.join(name)).unwrap();
            assert_eq!(stores::reset(&t.home, Some(&t.path)), Ok(2));
            assert_eq!(t.plaintext(), 0, "{name} {state}");
            t.open();
        }
    }
}

#[test]
fn replaced_lock_stops_writes_and_deletes() {
    let t = Temp::filled();
    let mut files = t.open();
    let lock = t.path.join("LOCK");
    fs::rename(&lock, t.base.join("LOCK")).unwrap();
    fs::copy(t.base.join("LOCK"), &lock).unwrap();
    assert_eq!(files.delete(&a()), Err(Fault::Missing));
    let write = files.write(&a(), times(), NEW, &|| true);
    assert_eq!(write, Err(Fault::Missing));
}

#[test]
fn changed_path_deletes_the_old_store() {
    let t = Temp::filled();
    let next = t.base.join("other/deep/cache");
    let mut files = Files::new(&t.home, &next);
    files.probe().unwrap();
    save(&mut files, &a(), NEW);
    assert_eq!(stores::delete_unused(&t.home, Some(&next)), Ok(2));
    assert!(!t.path.exists());
    assert_eq!(payload(&mut files, &a()).unwrap(), NEW);
    drop(files);
    // Back to the old path while its deletion is still pending.
    let t = Temp::filled();
    t.set_marker("state", "delete".into());
    assert_eq!(scan(&mut t.open()).len(), 0);
    assert_eq!(
        (t.plaintext(), &t.marker()[0]["state"]),
        (0, &"active".into())
    );
}

fn wait_for(path: &Path) {
    let end = Instant::now() + Duration::from_secs(20);
    while !path.exists() {
        assert!(Instant::now() < end, "{path:?}");
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
#[cfg_attr(not(debug_assertions), ignore = "no fault points")]
fn two_processes_and_a_blocked_write() {
    let t = Temp::filled();
    let gate = t.base.join("gate");
    let reached = t.base.join("gate.reached");
    let mut child = t.child(
        "write",
        &format!("data.rename.before=block:{}", gate.display()),
    );
    wait_for(&reached);
    let mut files = Files::new(&t.home, &t.path);
    assert_eq!(files.probe(), Err(Fault::Locked));
    let purge = stores::purge(&t.home, Some(&t.path), &[1; 32]);
    assert_eq!(purge, Err(Fault::Locked));
    File::create(&gate).unwrap();
    assert!(child.wait().unwrap().success());
    // The purge is in the marker, so the next open finishes it.
    files.probe().unwrap();
    assert_eq!(files.read(&a()).unwrap(), None);
    assert_eq!(payload(&mut files, &b()).unwrap(), OLD);
}

#[test]
fn deletion_that_is_too_late_fails_and_continues() {
    let t = Temp::filled();
    let result = stores::command(&t.home, Some(&t.path), None, Duration::ZERO);
    assert_eq!(result, Err(Fault::Io));
    // Let the thread end. It must not report or change more.
    std::thread::sleep(Duration::from_millis(200));
    assert_eq!(stores::reset(&t.home, Some(&t.path)), Ok(2));
    assert_eq!(t.plaintext(), 0);
}

/// A small real volume: no space, and an unmount.
#[cfg(target_os = "macos")]
#[test]
fn full_and_unmounted_volume() {
    let t = Temp::new();
    let (image, mount) = (t.base.join("v.dmg"), t.base.join("mount"));
    fs::create_dir(&mount).unwrap();
    let hdiutil = |args: &[&str]| {
        let out = Command::new("hdiutil").args(args).output().unwrap();
        out.status.success()
    };
    let (image, at) = (image.to_str().unwrap(), mount.to_str().unwrap());
    let create = [
        "create", "-size", "8m", "-fs", "HFS+", "-volname", "e", image,
    ];
    let attach = ["attach", "-nobrowse", "-mountpoint", at, image];
    if !hdiutil(&create) || !hdiutil(&attach) {
        eprintln!("skipped: hdiutil cannot make a volume here");
        return;
    }
    struct Detach<'a>(&'a str);
    impl Drop for Detach<'_> {
        fn drop(&mut self) {
            let _ = Command::new("hdiutil")
                .args(["detach", "-force", self.0])
                .output();
        }
    }
    let _detach = Detach(at);
    fs::set_permissions(&mount, Permissions::from_mode(0o700)).unwrap();
    let path = mount.join("cache");
    let mut files = Files::new(&t.home, &path);
    files.probe().unwrap();
    save(&mut files, &a(), OLD);
    let large = vec![7; 32 << 20];
    let result = files.write(&a(), times(), &large, &|| true);
    assert_eq!(result, Err(Fault::Full));
    assert_eq!(payload(&mut files, &a()).unwrap(), OLD);
    // Fill the volume to the last block. A delete must still work.
    // HFS+ frees the blocks of the failed write a little later.
    let fill = (0..100).find_map(|_| {
        std::thread::sleep(Duration::from_millis(20));
        File::create(mount.join("fill")).ok()
    });
    let fill = fill.unwrap();
    for size in [1 << 16, 4096, 512, 1] {
        let mut at = fill.metadata().unwrap().len();
        while fill.write_at(&vec![1; size], at).is_ok_and(|n| n > 0) {
            at = fill.metadata().unwrap().len();
        }
    }
    let result = files.write(&b(), times(), &large, &|| true);
    assert_eq!(result, Err(Fault::Full));
    files.delete(&a()).unwrap();
    save_small(&mut files);
    drop(files);
    stores::purge(&t.home, Some(&path), &[1; 32]).unwrap();

    assert_eq!(t.marker()[0]["home_volume"], false);
    drop(fill);
    assert!(hdiutil(&["detach", "-force", at]));
    let mut files = Files::new(&t.home, &path);
    assert_eq!(files.probe(), Err(Fault::Missing));
    assert_eq!(stores::reset(&t.home, Some(&path)), Err(Fault::Missing));
    assert_eq!(fs::read_dir(&mount).unwrap().count(), 0);
    assert!(hdiutil(&attach));
    files.probe().unwrap();
    assert_eq!(scan(&mut files).len(), 0);
    // An empty directory on a volume that is not the home volume can be a
    // mount point of a third volume.
    drop(files);
    fs::remove_dir_all(&path).unwrap();
    fs::create_dir(&path).unwrap();
    fs::set_permissions(&path, Permissions::from_mode(0o700)).unwrap();
    for tenant in [None, Some([1; 32])] {
        let result = stores::command(&t.home, Some(&path), tenant, stores::LIMIT);
        assert_eq!(result, Err(Fault::Missing));
    }
}
#[cfg(target_os = "macos")]
fn save_small(files: &mut Files) {
    // The space of the deleted file is free again, or the volume is still full.
    let result = files.write(&a(), times(), OLD, &|| true);
    assert!(matches!(
        result,
        Ok(Written::Saved { .. }) | Err(Fault::Full)
    ));
}

#[test]
fn touch_checks_every_safety_rule_with_the_cached_tenant_descriptor() {
    // todo 013: `touch` sets the time with `utimensat` on a cached tenant
    // directory descriptor. The S6 checks must still refuse or repair the
    // same things as before.
    let t = Temp::new();
    let mut files = t.open();
    let img = key(3, Kind::Image, 5);
    save(&mut files, &img, b"image");
    let path = t.file(&img);
    let mtime = |p: &Path| fs::symlink_metadata(p).unwrap().mtime() as u64;

    // 1. A file replaced by a symlink after the tenant was cached: refused,
    //    and the other file the link names is not touched.
    let other = t.base.join("other");
    fs::write(&other, b"x").unwrap();
    let other_before = mtime(&other);
    fs::remove_file(&path).unwrap();
    symlink(&other, &path).unwrap();
    assert_eq!(files.touch(&img, now()), Err(Fault::Io));
    assert_eq!(mtime(&other), other_before, "touch followed a symlink");

    // 2. A second hard link: refused (the store can still write it again).
    fs::remove_file(&path).unwrap();
    fs::write(&path, b"image").unwrap();
    fs::set_permissions(&path, Permissions::from_mode(0o600)).unwrap();
    assert_eq!(files.touch(&img, now()), Ok(true));
    fs::remove_file(&other).unwrap();
    fs::hard_link(&path, &other).unwrap();
    assert_eq!(files.touch(&img, now()), Err(Fault::Io));
    fs::remove_file(&other).unwrap();

    // 3. A wrong mode is repaired, not refused (S6).
    let time = now() - 100;
    fs::set_permissions(&path, Permissions::from_mode(0o644)).unwrap();
    fs::set_permissions(
        t.path.join(hex::encode([3u8; 32])),
        Permissions::from_mode(0o755),
    )
    .unwrap();
    assert_eq!(files.touch(&img, time), Ok(true));
    assert_eq!(fs::metadata(&path).unwrap().mode() & 0o7777, 0o600);
    assert_eq!(
        fs::metadata(t.path.join(hex::encode([3u8; 32])))
            .unwrap()
            .mode()
            & 0o7777,
        0o700
    );
    assert_eq!(mtime(&path), time);

    // 4. The tenant directory replaced by a new empty one: the cached
    //    descriptor is dropped, the old file is not touched, Ok(false).
    let dir = t.path.join(hex::encode([3u8; 32]));
    let moved = t.base.join("moved");
    let old = now() - 50;
    assert_eq!(files.touch(&img, old), Ok(true));
    fs::rename(&dir, &moved).unwrap();
    fs::create_dir(&dir).unwrap();
    fs::set_permissions(&dir, Permissions::from_mode(0o700)).unwrap();
    assert_eq!(files.touch(&img, now()), Ok(false));
    assert_eq!(mtime(&moved.join(format!("i{}", hex::encode(img.id)))), old);
}

#[test]
fn touch_with_a_replaced_tenant_and_a_symlink_tenant_is_refused() {
    let t = Temp::filled();
    let mut files = t.open();
    // Warm the cached descriptor.
    assert_eq!(files.touch(&a(), now()), Ok(true));
    let dir = t.file(&a()).parent().unwrap().to_path_buf();
    let out = t.base.join("out");
    fs::rename(&dir, &out).unwrap();
    symlink(&out, &dir).unwrap();
    assert_eq!(files.touch(&a(), now()), Err(Fault::Io));
    let old = fs::metadata(out.join(format!("s{}", hex::encode(a().id))))
        .unwrap()
        .mtime() as u64;
    assert!(now() - old < 5);
    fs::remove_file(&dir).unwrap();
    fs::rename(&out, &dir).unwrap();
    assert_eq!(files.touch(&a(), now()), Ok(true));
}
