//! `delta-proxy cache ...` as a real process with a temporary home.
#[path = "../deploy/deploy_test.rs"]
mod deploy;
#[allow(dead_code)] // Each test file uses only a part.
#[path = "../src/files.rs"]
mod files;
#[allow(dead_code)] // Each test file uses only a part.
#[path = "../src/store.rs"]
mod store;
#[allow(dead_code)] // Each test file uses only a part.
#[path = "../src/stores.rs"]
mod stores;

use sha2::{Digest, Sha256};
use std::{
    fs::{self, DirBuilder, File, OpenOptions},
    io::{BufRead, BufReader, Write},
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    time::{SystemTime, UNIX_EPOCH},
};
use store::{Key, Kind, Store, Times};

const DISK: &str = r#"{"cache":{"layers":["ram","disk"]}}"#;
const RAM: &str = r#"{"cache":{"layers":["ram"]}}"#;
const PURGE: [&str; 3] = ["purge", "--tenant-stdin", "--confirm"];
const RESET: [&str; 2] = ["reset", "--confirm"];

struct Temp(PathBuf);
impl Drop for Temp {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
fn make_dir(path: &Path) {
    let mut dir = DirBuilder::new();
    dir.recursive(true).mode(0o700).create(path).unwrap();
}
fn private_file(path: &Path, text: &str) {
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true).mode(0o600);
    let mut file = options.open(path).unwrap();
    file.write_all(text.as_bytes()).unwrap();
}
impl Temp {
    fn new(name: &str) -> Self {
        let base = std::env::temp_dir().canonicalize().unwrap();
        let temp = Self(base.join(format!("offline-{}-{name}", std::process::id())));
        make_dir(&temp.home());
        temp.config(DISK);
        temp
    }
    /// The default home below `$HOME`.
    fn home(&self) -> PathBuf {
        self.0.join(".minimal-agent/delta-proxy")
    }
    fn cache(&self) -> PathBuf {
        self.home().join("cache")
    }
    fn config(&self, text: &str) {
        private_file(&self.home().join("config.jsonc"), text);
    }
    /// Tenant `a` has a session and an image, tenant `b` has a session.
    fn filled(name: &str) -> Self {
        let temp = Self::new(name);
        temp.fill(&temp.cache());
        temp
    }
    fn fill(&self, path: &Path) {
        let mut files = files::Files::new(&self.home(), path);
        files.probe().unwrap();
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
        let times = Times {
            created: now.as_secs(),
            last_use: now.as_secs(),
            ttl: 3600,
        };
        for (id, kind) in [
            ("a", Kind::Session),
            ("a", Kind::Image),
            ("b", Kind::Session),
        ] {
            let key = Key {
                tenant: Sha256::digest(tenant(id)).into(),
                kind,
                id: [7; 32],
            };
            files.write(&key, times, b"fixture", &|| true).unwrap();
        }
    }
    fn command(&self) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_delta-proxy"));
        command.env_clear().env("HOME", &self.0);
        command
    }
    /// Exit code, and stdout plus stderr.
    fn run(&self, args: &[&str], input: &str, env: &[(&str, &str)]) -> (i32, String) {
        let mut child = self
            .command()
            .envs(env.iter().copied())
            .arg("cache")
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        // The child can exit before it reads.
        let _ = child.stdin.take().unwrap().write_all(input.as_bytes());
        let out = child.wait_with_output().unwrap();
        assert_eq!(out.stdout.is_empty(), !out.status.success());
        let text = [out.stdout, out.stderr].concat();
        let text = String::from_utf8(text).unwrap();
        let id = fs::read_to_string(self.cache().join("ID")).unwrap_or("fixture".into());
        for secret in [&tenant("a"), &hash("a"), &hash("b"), &id, "fixture"] {
            assert!(!text.contains(secret), "{text}");
        }
        (out.status.code().unwrap(), text)
    }
    fn expect(&self, args: &[&str], input: &str, code: i32, words: &[&str]) {
        let (got, text) = self.run(args, input, &[]);
        assert_eq!(got, code, "{args:?}: {text}");
        for word in words {
            assert!(text.contains(word), "{args:?}: no {word:?} in {text}");
        }
    }
    fn files(&self) -> usize {
        let count = |id| fs::read_dir(self.cache().join(hash(id))).map_or(0, |d| d.count());
        count("a") + count("b")
    }
}
fn tenant(id: &str) -> String {
    id.repeat(64)
}
fn hash(id: &str) -> String {
    hex::encode(Sha256::digest(tenant(id)))
}

#[test]
fn status_purge_reset() {
    let t = Temp::filled("basic");
    let full = "state=active check=ok format=1 sessions=2 images=1 temporary=0 bytes=";
    t.expect(&["status"], "", 0, &["disk=on", full, "pending=none"]);
    let line = format!("{}\n", tenant("a"));
    t.expect(&PURGE, &line, 0, &["Deleted files: 2", "backups"]);
    t.expect(&["status"], "", 0, &["sessions=1 images=0"]);
    t.expect(
        &PURGE,
        &tenant("a"),
        0,
        &["Deleted files: 0", "Check the tenant"],
    );
    t.expect(&RESET, "", 0, &["Deleted files: 1"]);
    t.expect(&RESET, "", 0, &["Deleted files: 0"]);
    t.expect(&["status"], "", 0, &["sessions=0 images=0"]);
}

#[test]
fn wrong_arguments_change_nothing() {
    let t = Temp::filled("args");
    for args in [&[][..], &["reset"], &["purge", "--confirm"], &["other"]] {
        t.expect(args, "", 2, &["Usage"]);
    }
    let long = tenant("a") + "aa";
    for input in ["", "Bearer key", &tenant("A"), &long] {
        t.expect(&PURGE, input, 2, &["64 lowercase hex"]);
    }
    assert_eq!(t.files(), 3);
}

struct Proxy(Child);
impl Drop for Proxy {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn running_proxy_refuses() {
    let t = Temp::filled("running");
    t.config(RAM);
    let mut child = t.command();
    // Port 0: the system gives the proxy a free port, so no other process can take it.
    let child = child.env("PORT", "0").stderr(Stdio::piped()).spawn();
    let mut proxy = Proxy(child.unwrap());
    let mut log = BufReader::new(proxy.0.stderr.take().unwrap()).lines();
    let mut said = String::new();
    let ready = log.any(|l| {
        said += &format!("{}\n", l.unwrap());
        said.contains("listening on")
    });
    assert!(ready, "the proxy did not start:\n{said}");
    // With disk off, the server deletes the store after its start (C3).
    let end = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while t.files() > 0 && std::time::Instant::now() < end {
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let before = t.files();
    assert_eq!(before, 0);
    for args in [&["status"][..], &RESET, &PURGE] {
        t.expect(args, &tenant("a"), 1, &["proxy is running", "Stop"]);
    }
    assert_eq!(t.files(), before);
    drop(proxy);
    t.expect(&RESET, "", 0, &["Done"]);
}

#[test]
fn disk_off() {
    let t = Temp::filled("off");
    t.config(RAM);
    t.expect(&["status"], "", 0, &["disk=off", "sessions=2"]);
    t.expect(&PURGE, &tenant("a"), 0, &["Deleted files: 3"]);
    assert!(!t.cache().exists());
    t.expect(&["status"], "", 0, &["No store on disk"]);
    t.expect(&RESET, "", 0, &["Deleted files: 0"]);
    assert!(!t.cache().exists());

    // Neither a lost marker nor a lost LOCK hides the plaintext.
    for lost in ["cache.stores", "cache/LOCK"] {
        t.fill(&t.cache());
        fs::remove_file(t.home().join(lost)).unwrap();
        t.expect(&RESET, "", 0, &["Deleted files: 3"]);
        assert!(!t.cache().exists(), "{lost}");
    }
}

#[test]
fn unused_store_goes_with_a_purge() {
    let t = Temp::filled("unused");
    t.config(r#"{"cache":{"layers":["ram","disk"],"disk":{"path":"other"}}}"#);
    t.expect(&["status"], "", 0, &["/cache state=active", "sessions=2"]);
    t.expect(&PURGE, &tenant("c"), 0, &["Deleted files: 3"]);
    assert!(!t.cache().exists());
}

#[test]
fn damaged_marker_and_store() {
    let t = Temp::filled("damaged");
    let marker = t.home().join("cache.stores");
    private_file(&marker, "{");
    for (args, input) in [(&["status"][..], ""), (&PURGE, &tenant("a"))] {
        t.expect(args, input, 1, &["cache.stores is damaged", "cache reset"]);
    }
    assert_eq!(t.files(), 3);
    // The reset works, but the old list can name stores that nobody knows now.
    let bad = t.home().join("cache.stores.bad");
    for _ in 0..2 {
        t.expect(&RESET, "", 1, &["FAILED", "cache.stores.bad", "plaintext"]);
        assert_eq!(t.files(), 0);
    }
    // Damaged again: the text must not send the operator in a circle.
    let good = fs::read(&marker).unwrap();
    private_file(&marker, "{");
    t.expect(
        &RESET,
        "",
        1,
        &["paths in both files", "remove the older file"],
    );
    fs::write(&marker, good).unwrap();
    fs::remove_file(&bad).unwrap();
    t.expect(&RESET, "", 0, &["Deleted files: 0"]);

    t.fill(&t.cache());
    private_file(&t.cache().join("LOCK"), "x");
    t.expect(&["status"], "", 0, &["check=foreign format=none"]);
    t.expect(&RESET, "", 0, &["Deleted files: 3"]);
    fs::remove_dir_all(t.cache()).unwrap();
    t.expect(&["status"], "", 0, &["check=missing"]);
    t.expect(&RESET, "", 0, &["Deleted files: 0"]);
}

#[test]
fn status_changes_no_mode() {
    use std::os::unix::fs::PermissionsExt;
    let t = Temp::filled("modes");
    let files = ["LOCK", "ID"].map(|n| t.cache().join(n));
    for f in &files {
        fs::set_permissions(f, fs::Permissions::from_mode(0o644)).unwrap();
    }
    t.expect(&["status"], "", 0, &["check=ok"]);
    for f in &files {
        assert_eq!(f.metadata().unwrap().permissions().mode() & 0o777, 0o644);
    }
}

#[test]
fn foreign_directories() {
    let t = Temp::new("foreign");
    make_dir(&t.cache());
    private_file(&t.cache().join("notes"), "mine");
    for config in [DISK, RAM] {
        t.config(config);
        t.expect(&RESET, "", 1, &["FAILED", "not a store", "check=no_lock"]);
    }
    // The files of the unreleased engine.
    fs::rename(t.cache().join("notes"), t.cache().join("HEAD")).unwrap();
    private_file(&t.cache().join("LOCK"), "");
    for config in [DISK, RAM] {
        t.config(config);
        let words = ["unreleased test build", "Remove the directory", "plaintext"];
        t.expect(&RESET, "", 1, &words);
    }
    assert!(t.cache().join("HEAD").exists());
}

#[test]
fn failures_stay_pending_and_continue() {
    let t = Temp::filled("pending");
    let block = format!("data.unlink.before=block:{}", t.0.join("go").display());
    let env = [
        ("DELTA_PROXY_FAULT", block.as_str()),
        // Long enough to record the deletion on a busy machine.
        ("DELTA_PROXY_CACHE_LIMIT_MS", "3000"),
    ];
    let (code, text) = t.run(&PURGE, &tenant("a"), &env);
    assert_eq!(code, 1);
    assert!(
        text.contains("time limit") && text.contains("pending=purge(1 tenants)"),
        "{text}"
    );
    let env = [("DELTA_PROXY_FAULT", "data.unlink.before=error")];
    let (code, text) = t.run(&RESET, "", &env);
    assert_eq!(code, 1);
    for word in ["FAILED", "I/O", "pending=reset", "next proxy start"] {
        assert!(text.contains(word), "{text}");
    }
    assert_eq!(t.files(), 3);
    t.expect(&["status"], "", 0, &["pending=reset"]);
    // Any later command finishes the reset.
    t.expect(&PURGE, &tenant("c"), 0, &["Deleted files: 3"]);
    t.expect(&["status"], "", 0, &["pending=none"]);
}

#[test]
fn home_and_store_locks() {
    let t = Temp::filled("locks");
    let lock = File::open(t.cache().join("LOCK")).unwrap();
    lock.try_lock().unwrap();
    t.expect(&RESET, "", 1, &["Another process", "pending=reset"]);
    drop(lock);
    let other = t.0.join("absent").display().to_string();
    let (code, text) = t.run(&["status"], "", &[("DELTA_PROXY_HOME", &other)]);
    assert!(code == 1 && text.contains("Cannot open the proxy home"));
    assert!(!Path::new(&other).exists());
}
