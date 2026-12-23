//! Black-box crash tests of the hybrid cache: a real child proxy, a temporary
//! home and a fake provider that records the exact request bodies. The rule IDs
//! are in `docs/HYBRID-CACHE.md`, the fault points in `src/files.rs`.
//!
//! Another binary: `DP_E2E_BIN=/path/to/delta-proxy cargo test --test e2e`. It
//! must be a debug build, because a release build has no fault points.
//! The slow tests: add `-- --include-ignored`.
use axum::{body::Body, extract::DefaultBodyLimit, routing::post, Router};
use base64::{engine::general_purpose::STANDARD, Engine};
use bytes::Bytes;
use futures_util::{future::join_all, stream, StreamExt};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    fs,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    path::{Path, PathBuf},
    process::Stdio,
    sync::{
        atomic::{AtomicU32, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, BufReader},
    net::{TcpListener, UnixStream},
    process::{Child, Command},
    sync::{mpsc, Semaphore},
    time::{sleep, timeout},
};

type Env = [(&'static str, &'static str)];
const RAM: &Env = &[("CACHE_LAYERS", "ram")];
const DISK: &Env = &[
    ("CACHE_LAYERS", "ram,disk"),
    ("CACHE_DISK_MIN_FREE_MIB", "1"),
];
const POLL: Duration = Duration::from_millis(20);

fn secs(n: u64) -> Duration {
    Duration::from_secs(n)
}
fn sha(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

// ---- The home ----

struct Home(PathBuf);
impl Home {
    fn new() -> Self {
        static N: AtomicU32 = AtomicU32::new(0);
        let n = N.fetch_add(1, Ordering::SeqCst);
        // Short, because the path of a Unix socket has a limit of 104 bytes.
        let path = std::env::temp_dir().join(format!("dpe{}-{n}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }
    fn cache(&self) -> PathBuf {
        self.0.join("cache")
    }
    /// All files and directories below the home. A file can go away meanwhile.
    fn walk(&self) -> Vec<PathBuf> {
        let (mut out, mut dirs) = (vec![], vec![self.0.clone()]);
        while let Some(dir) = dirs.pop() {
            for entry in fs::read_dir(dir).into_iter().flatten().flatten() {
                if entry.file_type().is_ok_and(|t| t.is_dir()) {
                    dirs.push(entry.path());
                }
                out.push(entry.path());
            }
        }
        out
    }
    /// The temporary files of the store.
    fn litter(&self) -> Vec<PathBuf> {
        let mut all = self.walk();
        all.retain(|p| p.starts_with(self.cache()) && p.extension().is_some_and(|e| e == "tmp"));
        all
    }
    fn holds(&self, text: &[u8]) -> bool {
        self.walk().iter().any(|p| {
            // Only regular files: a read of a socket or a FIFO can block.
            p.symlink_metadata().is_ok_and(|m| m.is_file())
                && fs::read(p).is_ok_and(|data| data.windows(text.len()).any(|w| w == text))
        })
    }
    /// The one store file with this name.
    fn file(&self, name: &str) -> PathBuf {
        let mut found = self.walk();
        found.retain(|p| p.file_name().is_some_and(|n| n == name));
        assert_eq!(found.len(), 1, "files with the name {name}: {found:?}");
        found.remove(0)
    }
}
impl Drop for Home {
    fn drop(&mut self) {
        // A child that gets its SIGKILL now can still make a file: try again.
        for _ in 0..50 {
            match fs::remove_dir_all(&self.0) {
                Err(e) if e.kind() != std::io::ErrorKind::NotFound => {
                    std::thread::sleep(Duration::from_millis(10))
                }
                _ => break,
            }
        }
    }
}

// ---- The fake provider ----

/// A tool call for the first turn, then text. The text shows the history length.
fn reply(messages: usize) -> Value {
    if messages > 1 {
        return json!({"role":"assistant","content":format!("reply after {messages}")});
    }
    json!({"role":"assistant","content":"","tool_calls":[{"id":"c1","type":"function",
        "function":{"name":"inspect","arguments":"{\"deep\":true}"}}]})
}

struct Upstream {
    addr: String,
    bodies: mpsc::UnboundedReceiver<Bytes>,
    /// A request with the text HOLD ends only after a permit.
    gate: Arc<Semaphore>,
}
impl Upstream {
    async fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let (tx, bodies) = mpsc::unbounded_channel();
        let gate = Arc::new(Semaphore::new(0));
        let hold = gate.clone();
        let handler = move |body: Bytes| async move {
            let request: Value = serde_json::from_slice(&body).unwrap();
            let messages = request["messages"].as_array().unwrap();
            let held = messages.last().unwrap().to_string().contains("HOLD");
            let mut delta = reply(messages.len());
            if let Some(call) = delta.pointer_mut("/tool_calls/0") {
                call["index"] = json!(0);
            }
            let start = json!({"choices":[{"index":0,"delta":delta}]});
            tx.send(body).unwrap();
            let end = async move {
                if held {
                    hold.acquire().await.unwrap().forget();
                }
                "data: [DONE]\n\n".to_string()
            };
            let parts = stream::iter([format!("data: {start}\n\n")]).chain(stream::once(end));
            let body = Body::from_stream(parts.map(Ok::<_, std::io::Error>));
            ([("content-type", "text/event-stream")], body)
        };
        let router = Router::new()
            .route("/v1/chat/completions", post(handler))
            .layer(DefaultBodyLimit::disable());
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        Self { addr, bodies, gate }
    }
    /// The bodies since the last call.
    fn take(&mut self) -> Vec<Bytes> {
        std::iter::from_fn(|| self.bodies.try_recv().ok()).collect()
    }
}

// ---- The client ----

/// One session as the client knows it. Turn 1 has images and gets a tool call,
/// turn 2 has only an `image_ref`, turn 3 has a new image, turn 4 has text.
struct Talk {
    tag: String,
    first: Vec<Vec<u8>>,
    turns: usize,
    messages: Vec<Value>,
    media: Vec<Value>,
    /// From the last `delta.done`: prefix length, prefix hash, sent media.
    prefix: (usize, String, usize),
    durable: bool,
}
impl Talk {
    fn new(tag: &str) -> Self {
        Self::with_images(tag, vec![format!("\0image one of {tag}\0").into_bytes()])
    }
    fn with_images(tag: &str, first: Vec<Vec<u8>>) -> Self {
        Self {
            tag: tag.into(),
            first,
            turns: 0,
            messages: vec![],
            media: vec![],
            prefix: (0, String::new(), 0),
            durable: false,
        }
    }
    /// Add the messages of the next turn.
    fn say(&mut self) {
        self.say_with("")
    }
    fn say_with(&mut self, extra: &str) {
        self.turns += 1;
        if self.turns == 2 {
            let result = json!({"role":"tool","tool_call_id":"c1","content":"ok 1.10"});
            self.messages.push(result);
        }
        let text = format!("prompt {} of {} {extra}", self.turns, self.tag);
        let mut content = vec![json!({"type":"text","text":text})];
        let new = match self.turns {
            1 => self.first.clone(),
            3 => vec![format!("\0image two of {}\0", self.tag).into_bytes()],
            _ => vec![],
        };
        let mut refs: Vec<_> = new.iter().map(|i| sha(i)).collect();
        if self.turns == 2 {
            refs.push(sha(&self.first[0]));
        }
        for sha in refs {
            content.push(
                json!({"type":"image_ref","sha256":sha,"media_type":"image/png",
                "detail":"high"}),
            );
        }
        for image in new {
            self.media
                .push(json!({"sha256":sha(&image),"media_type":"image/png",
                "data_b64":STANDARD.encode(&image)}));
        }
        self.messages.push(json!({"role":"user","content":content}));
    }
    /// The proxy answered the last message.
    fn synced(&self) -> bool {
        self.messages.last().is_none_or(|m| m["role"] != "user")
    }
    /// Send the full history next time.
    fn forget(&mut self) {
        self.prefix = (0, String::new(), 0);
    }
    fn request(&self) -> Value {
        let (len, hash, media) = &self.prefix;
        let mut body = json!({"canon":1,"session_id":self.tag,"model":"test",
            "turn_id":format!("turn-{}", self.turns),
            "messages":self.messages[*len..],"media":self.media[*media..]});
        if *len > 0 {
            body["prefix_len"] = json!(len);
            body["prefix_hash"] = json!(hash);
        }
        body
    }
}

#[derive(Debug)]
enum Outcome {
    /// `wait`: from the end of the provider reply to `delta.done`.
    Done {
        durable: bool,
        wait: Duration,
    },
    Refused(u16, String),
    /// No connection, or a stream without `delta.done`.
    Broken,
}
impl Outcome {
    #[track_caller]
    fn done(self) -> (bool, Duration) {
        match self {
            Outcome::Done { durable, wait } => (durable, wait),
            other => panic!("the turn failed: {other:?}"),
        }
    }
    /// 409 or 422 from the proxy: the client sends the full history then.
    #[track_caller]
    fn refused(self) {
        match self {
            Outcome::Refused(409, code)
                if ["session_unknown", "prefix_mismatch", "media_missing"]
                    .contains(&code.as_str()) => {}
            Outcome::Refused(422, code) if code == "media_missing" => {}
            other => panic!("not a clean 409 or 422: {other:?}"),
        }
    }
}

// ---- The proxy ----

struct Proxy {
    child: Child,
    url: String,
    socket: PathBuf,
}
impl Proxy {
    /// `None`: the process ended before it was ready.
    async fn try_start(home: &Home, up: &Upstream, env: &Env, fault: Option<&str>) -> Option<Self> {
        let bin = std::env::var("DP_E2E_BIN")
            .unwrap_or_else(|_| env!("CARGO_BIN_EXE_delta-proxy").into());
        let bin = fs::canonicalize(&bin).unwrap_or_else(|e| panic!("{bin}: {e}"));
        let free = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = free.local_addr().unwrap();
        drop(free);
        let mut child = Command::new(bin)
            .env_clear()
            .current_dir(&home.0)
            .env("HOME", &home.0)
            .env("DELTA_PROXY_HOME", &home.0)
            .env("DELTA_PROXY_KEY", "fixture-key")
            .env(
                "UPSTREAM_URL",
                format!("http://{}/v1/chat/completions", up.addr),
            )
            .env("UPSTREAM_ALLOW_PRIVATE_HOSTS", &up.addr)
            .env("UPSTREAM_KEY", "fixture-provider")
            .env("PORT", addr.port().to_string())
            .envs(env.iter().copied())
            .envs(fault.map(|f| ("DELTA_PROXY_FAULT", f)))
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        // Wait for the bind of this child, not for another process.
        let mut log = BufReader::new(child.stderr.take().unwrap()).lines();
        let ready = async {
            while let Ok(Some(line)) = log.next_line().await {
                eprintln!("{line}");
                if line.contains(&format!("listening on http://{addr}")) {
                    return true;
                }
            }
            false
        };
        if !timeout(secs(20), ready).await.expect("proxy start") {
            return None;
        }
        tokio::spawn(async move {
            while let Ok(Some(line)) = log.next_line().await {
                eprintln!("{line}");
            }
        });
        Some(Self {
            child,
            url: format!("http://{addr}/v1/delta/chat/completions"),
            socket: home.0.join("monitor.sock"),
        })
    }
    async fn start(home: &Home, up: &Upstream, env: &Env, fault: Option<&str>) -> Self {
        for _ in 0..3 {
            // Another process can take the free port before the child does.
            if let Some(proxy) = Self::try_start(home, up, env, fault).await {
                return proxy;
            }
        }
        panic!("the proxy does not start");
    }
    /// SIGKILL, then wait for the end of the process.
    async fn kill(mut self) {
        self.child.kill().await.unwrap();
    }
    fn alive(&mut self) -> bool {
        self.child.try_wait().unwrap().is_none()
    }

    /// Send what the proxy does not have yet, and learn from `delta.done`.
    async fn turn(&self, talk: &mut Talk) -> Outcome {
        let client = reqwest::Client::builder().no_proxy().timeout(secs(60));
        let request = client
            .build()
            .unwrap()
            .post(&self.url)
            .header("x-delta-proxy-key", "fixture-key")
            .json(&talk.request());
        let Ok(mut response) = request.send().await else {
            return Outcome::Broken;
        };
        let status = response.status().as_u16();
        if status != 200 {
            let error: Value = response.json().await.unwrap_or_default();
            let code = error["error"]["code"].as_str().unwrap_or_default();
            return Outcome::Refused(status, code.into());
        }
        let (mut data, mut end) = (vec![], None);
        while let Ok(Some(chunk)) = response.chunk().await {
            data.extend_from_slice(&chunk);
            while let Some(n) = data.iter().position(|b| *b == b'\n') {
                let line = String::from_utf8(data.drain(..=n).collect()).unwrap();
                let Some(event) = line.strip_prefix("data:").map(str::trim) else {
                    continue;
                };
                if event == "[DONE]" {
                    end = Some(Instant::now());
                }
                let event: Value = serde_json::from_str(event).unwrap_or_default();
                if event["type"] == "delta.done" {
                    let wait = end.expect("delta.done before [DONE]").elapsed();
                    return talk.finish(&event, wait);
                }
            }
        }
        Outcome::Broken
    }

    async fn report(&self) -> String {
        let mut text = String::new();
        if let Ok(mut socket) = UnixStream::connect(&self.socket).await {
            let _ = socket.read_to_string(&mut text).await;
        }
        text
    }
    /// Wait for a text in the monitor report (O4).
    async fn until(&self, text: &str, limit: Duration) {
        let end = Instant::now() + limit;
        loop {
            let report = self.report().await;
            if report.contains(text) {
                return;
            }
            assert!(Instant::now() < end, "no {text:?} in the report:\n{report}");
            sleep(POLL).await;
        }
    }
    /// Wait until all is saved and the scan has cleaned the store. False: the
    /// process ended.
    async fn settled(&mut self, home: &Home) -> bool {
        let end = Instant::now() + secs(20);
        loop {
            let report = self.report().await;
            let litter = home.litter();
            if !self.alive() {
                return false;
            }
            let scan = report.contains("scan=running");
            if report.contains("restart_safe=yes") && !scan && litter.is_empty() {
                // A fault point after the last step can still stop the process.
                sleep(Duration::from_millis(150)).await;
                return self.alive();
            }
            assert!(Instant::now() < end, "left: {litter:?}\n{report}");
            sleep(POLL).await;
        }
    }
}

impl Talk {
    fn finish(&mut self, event: &Value, wait: Duration) -> Outcome {
        self.messages.push(reply(self.messages.len()));
        self.durable = event["cache_durable"].as_bool().expect("cache_durable");
        let len = event["prefix_len"].as_u64().unwrap() as usize;
        let hash = event["prefix_hash"].as_str().unwrap().to_string();
        if len == 0 {
            // P4: nothing is stored.
            assert!(hash.is_empty() && !self.durable, "{event}");
            self.forget();
        } else {
            assert_eq!((len, hash.len()), (self.messages.len(), 64), "{event}");
            self.prefix = (len, hash, self.media.len());
        }
        Outcome::Done {
            durable: self.durable,
            wait,
        }
    }
}

// ---- Checks ----

#[track_caller]
fn same(got: &[u8], want: &[u8]) {
    let at = got.iter().zip(want).position(|(a, b)| a != b);
    let at = at.unwrap_or(got.len().min(want.len()));
    let part = |s: &[u8]| {
        let range = at.saturating_sub(80).min(s.len())..(at + 80).min(s.len());
        String::from_utf8_lossy(&s[range]).into_owned()
    };
    assert!(
        got == want,
        "wrong provider body at byte {at}\n got: {}\nwant: {}",
        part(got),
        part(want)
    );
}

/// The provider bodies of an uninterrupted run without a disk.
async fn control(mut talk: Talk, turns: usize) -> Vec<Bytes> {
    let (home, mut up) = (Home::new(), Upstream::start().await);
    let proxy = Proxy::start(&home, &up, RAM, None).await;
    for _ in 0..turns {
        talk.say();
        proxy.turn(&mut talk).await.done();
    }
    let bodies = up.take();
    assert_eq!(bodies.len(), turns);
    bodies
}

/// One turn that must work, with one provider call and the exact body.
async fn good(proxy: &Proxy, up: &mut Upstream, talk: &mut Talk, want: &[Bytes]) -> bool {
    let (durable, _) = proxy.turn(talk).await.done();
    let bodies = up.take();
    assert_eq!(bodies.len(), 1, "provider calls");
    same(&bodies[0], &want[talk.turns - 1]);
    durable
}

/// The proxy lost the session: a clean refusal without a provider call, then
/// the full history works.
async fn resend(proxy: &Proxy, up: &mut Upstream, talk: &mut Talk, want: &[Bytes]) -> bool {
    assert!(talk.prefix.0 > 0, "the client must try to resume");
    proxy.turn(talk).await.refused();
    assert!(up.take().is_empty(), "a refused turn called the provider");
    talk.forget();
    good(proxy, up, talk, want).await
}

// ---- 1. The release test ----

#[tokio::test]
async fn release_kill_at_done_then_resume() {
    let want = control(Talk::new("a"), 3).await;
    let (home, mut up) = (Home::new(), Upstream::start().await);
    let mut talk = Talk::new("a");
    let proxy = Proxy::start(&home, &up, DISK, None).await;
    talk.say();
    assert!(good(&proxy, &mut up, &mut talk, &want).await, "not durable");
    proxy.kill().await;

    let proxy = Proxy::start(&home, &up, DISK, None).await;
    talk.say();
    let request = talk.request();
    assert_eq!(request["prefix_len"], 2);
    assert_eq!(request["media"], json!([]), "no second upload");
    assert_eq!(request["messages"].as_array().unwrap().len(), 2);
    assert_eq!(request["messages"][1]["content"][1]["type"], "image_ref");
    assert!(good(&proxy, &mut up, &mut talk, &want).await, "not durable");
    talk.say();
    assert!(good(&proxy, &mut up, &mut talk, &want).await, "not durable");
}

// ---- 2. SIGKILL at each fault point ----

/// One run with one fault. False: the process did not reach the fault point.
async fn crash_once(spec: &str, litter: bool, want: &[Bytes]) -> bool {
    let (home, mut up) = (Home::new(), Upstream::start().await);
    let mut talk = Talk::new("a");
    if litter {
        // For the steps that only a delete reaches.
        let mut proxy = Proxy::start(&home, &up, DISK, None).await;
        talk.say();
        good(&proxy, &mut up, &mut talk, want).await;
        assert!(proxy.settled(&home).await);
        proxy.kill().await;
        let session = home.file(&format!("s{}", sha(b"a")));
        let tmp = session.with_file_name(format!("s{}.tmp", "ab".repeat(32)));
        let mut options = fs::OpenOptions::new();
        options.write(true).create_new(true).mode(0o600);
        options.open(tmp).unwrap();
        let empty = home.cache().join("cd".repeat(32));
        fs::DirBuilder::new().mode(0o700).create(empty).unwrap();
    }

    let mut crashed = true;
    if let Some(mut proxy) = Proxy::try_start(&home, &up, DISK, Some(spec)).await {
        while talk.turns < 3 {
            talk.say();
            match proxy.turn(&mut talk).await {
                Outcome::Broken => break,
                other => other.done(),
            };
        }
        crashed = !proxy.settled(&home).await;
        proxy.kill().await;
    }
    for body in up.take() {
        assert!(want.contains(&body), "{spec}: wrong body before the crash");
    }

    let mut proxy = Proxy::start(&home, &up, DISK, None).await;
    assert!(proxy.settled(&home).await, "{spec}");
    if talk.synced() {
        talk.say();
    }
    let durable = talk.durable;
    match proxy.turn(&mut talk).await {
        Outcome::Done { .. } => {
            let bodies = up.take();
            assert_eq!(bodies.len(), 1, "{spec}");
            same(&bodies[0], &want[talk.turns - 1]);
        }
        other => {
            other.refused();
            // S3: `cache_durable: true` promises that a crash loses nothing.
            assert!(!durable, "{spec}: a durable session is lost");
            assert!(up.take().is_empty(), "{spec}");
            talk.forget();
            good(&proxy, &mut up, &mut talk, want).await;
        }
    }
    while talk.turns < want.len() {
        talk.say();
        let durable = good(&proxy, &mut up, &mut talk, want).await;
        assert!(durable, "{spec}: not durable after the restart");
    }
    crashed
}

/// Stop at the first hit of the step, then at the second hit, and so on.
async fn crash(step: &str, litter: bool) {
    let want = control(Talk::new("a"), 4).await;
    for side in ["before", "after"] {
        let mut hit = 1;
        while crash_once(&format!("data.{step}.{side}#{hit}=abort"), litter, &want).await {
            hit += 1;
            assert!(hit < 30, "data.{step}.{side} has no last hit");
        }
        assert!(
            hit > 1,
            "data.{step}.{side} was not reached. Is it a debug build with src/files.rs?"
        );
        eprintln!("data.{step}.{side}: {} crash(es)", hit - 1);
    }
}

#[tokio::test]
async fn crash_at_mkdir() {
    crash("mkdir", false).await;
}
#[tokio::test]
async fn crash_at_write() {
    crash("write", false).await;
}
#[tokio::test]
async fn crash_at_sync() {
    crash("sync", false).await;
}
#[tokio::test]
async fn crash_at_rename() {
    crash("rename", false).await;
}
#[tokio::test]
async fn crash_at_dirsync() {
    crash("dirsync", false).await;
}
#[tokio::test]
async fn crash_at_unlink() {
    crash("unlink", true).await;
}
#[tokio::test]
async fn crash_at_rmdir() {
    crash("rmdir", true).await;
}

// ---- 3. A hung disk ----

#[tokio::test]
async fn hung_write_never_blocks_turns() {
    let tags = ["a", "b", "c", "d", "e", "f"];
    let wants = join_all(tags.map(|t| control(Talk::new(t), 3))).await;
    let (home, mut up) = (Home::new(), Upstream::start().await);
    let gate = home.0.join("release");
    let fault = format!("data.write.before=block:{}", gate.display());
    let mut proxy = Proxy::start(&home, &up, DISK, Some(&fault)).await;
    let mut talks = tags.map(Talk::new);
    // The first turns wait for the disk. The second turns find it hung.
    for (turn, limit) in [Duration::from_millis(3500), secs(1)].iter().enumerate() {
        let runs = talks.iter_mut().map(|talk| {
            talk.say();
            proxy.turn(talk)
        });
        for outcome in join_all(runs).await {
            let (durable, wait) = outcome.done();
            assert!(!durable, "cache_durable during a hung write");
            assert!(wait < *limit, "turn {}: delta.done took {wait:?}", turn + 1);
        }
        let bodies = up.take();
        assert_eq!(bodies.len(), tags.len());
        for want in &wants {
            assert!(bodies.contains(&want[turn]), "wrong or missing body");
        }
    }
    let reached = home.0.join("release.reached");
    assert!(
        reached.exists(),
        "no write was blocked. Is it a debug build?"
    );
    let report = proxy.report().await;
    assert!(report.contains("restart_safe=no"), "{report}");

    fs::write(&gate, "").unwrap();
    assert!(proxy.settled(&home).await);
    proxy.kill().await;
    let proxy = Proxy::start(&home, &up, DISK, None).await;
    for (talk, want) in talks.iter_mut().zip(&wants) {
        talk.say();
        assert!(good(&proxy, &mut up, talk, want).await, "not durable");
    }
}

// ---- 4. A disk error and a full disk ----

/// `reason`: the degraded state. `None`: the fault belongs to one key (T4).
async fn recovers(fault: &str, reason: Option<&str>, limit: Duration) {
    let want = control(Talk::new("a"), 4).await;
    let (home, mut up) = (Home::new(), Upstream::start().await);
    let mut talk = Talk::new("a");
    let mut proxy = Proxy::start(&home, &up, DISK, Some(fault)).await;
    for turn in 1..=2 {
        talk.say();
        let durable = good(&proxy, &mut up, &mut talk, &want).await;
        if turn == 1 || reason.is_some() {
            assert!(!durable, "turn {turn}: durable with a disk fault");
        }
    }
    if let Some(reason) = reason {
        let report = proxy.report().await;
        assert!(report.contains(&format!("reason={reason}")), "{report}");
    }
    proxy.until("restart_safe=yes", limit).await;
    assert!(proxy.settled(&home).await);
    talk.say();
    assert!(good(&proxy, &mut up, &mut talk, &want).await, "no recovery");
    proxy.kill().await;
    let proxy = Proxy::start(&home, &up, DISK, None).await;
    talk.say();
    assert!(good(&proxy, &mut up, &mut talk, &want).await, "not durable");
}

#[tokio::test]
async fn disk_error_degrades_then_recovers() {
    recovers("probe.write.before#1=error", Some("io_error"), secs(15)).await;
}
#[tokio::test]
#[ignore = "35 s: a full disk is checked each 30 s (T5)"]
async fn disk_full_degrades_then_recovers() {
    recovers("probe.write.before#1=full", Some("full"), secs(45)).await;
}
#[tokio::test]
async fn one_failed_write_is_retried() {
    for mode in ["error", "full"] {
        recovers(&format!("data.write.before#1={mode}"), None, secs(20)).await;
    }
}

// ---- 5. Lost and damaged files ----

/// Sessions "a" and "b" are durable. Damage the store while the proxy is
/// stopped. Then "a" sends its history again, and "b" only if `both`.
async fn damaged(both: bool, damage: impl Fn(&Home)) {
    let want_a = control(Talk::new("a"), 3).await;
    let want_b = control(Talk::new("b"), 3).await;
    let (home, mut up) = (Home::new(), Upstream::start().await);
    let (mut a, mut b) = (Talk::new("a"), Talk::new("b"));
    let mut proxy = Proxy::start(&home, &up, DISK, None).await;
    for (talk, want) in [(&mut a, &want_a), (&mut b, &want_b)] {
        talk.say();
        assert!(good(&proxy, &mut up, talk, want).await, "not durable");
        talk.say();
    }
    assert!(proxy.settled(&home).await);
    proxy.kill().await;
    damage(&home);
    let proxy = Proxy::start(&home, &up, DISK, None).await;
    assert!(
        resend(&proxy, &mut up, &mut a, &want_a).await,
        "not durable"
    );
    let durable = match both {
        true => resend(&proxy, &mut up, &mut b, &want_b).await,
        false => good(&proxy, &mut up, &mut b, &want_b).await,
    };
    assert!(durable, "not durable");
    for (talk, want) in [(&mut a, &want_a), (&mut b, &want_b)] {
        talk.say();
        assert!(good(&proxy, &mut up, talk, want).await, "not durable");
    }
}
/// Change one byte in the middle, or cut the file there.
fn spoil(path: &Path, cut: bool) {
    let mut data = fs::read(path).unwrap();
    let at = 256 + (data.len() - 256) / 2; // After the header (S1).
    data[at] ^= 1;
    data.truncate(if cut { at } else { data.len() });
    fs::write(path, data).unwrap();
}

#[tokio::test]
async fn deleted_cache_directory() {
    damaged(true, |home| fs::remove_dir_all(home.cache()).unwrap()).await;
}
#[tokio::test]
async fn damaged_session_file() {
    for cut in [false, true] {
        let name = format!("s{}", sha(b"a"));
        damaged(false, |home| spoil(&home.file(&name), cut)).await;
    }
}
#[tokio::test]
async fn damaged_image_file() {
    for cut in [false, true] {
        let name = format!("i{}", sha(&Talk::new("a").first[0]));
        damaged(false, |home| spoil(&home.file(&name), cut)).await;
    }
}

// ---- 6. RAM only ----

#[tokio::test]
async fn old_config_stays_ram_only() {
    let want = control(Talk::new("a"), 3).await;
    let (home, mut up) = (Home::new(), Upstream::start().await);
    fs::write(home.0.join("config.jsonc"), "{\"max_body_mb\": 90}\n").unwrap();
    let mut talk = Talk::new("a");
    let proxy = Proxy::start(&home, &up, &[], None).await;
    for _ in 0..2 {
        talk.say();
        assert!(!good(&proxy, &mut up, &mut talk, &want).await);
    }
    proxy.kill().await;
    let proxy = Proxy::start(&home, &up, &[], None).await;
    talk.say();
    assert!(!resend(&proxy, &mut up, &mut talk, &want).await);
    assert!(!home.cache().exists() && !home.0.join("cache.stores").exists());
    assert!(!home.holds(b"prompt 1 of a"), "plaintext on the disk");
}

// ---- 7. A large session ----

fn large(tag: &str) -> Talk {
    let image = |n: usize| {
        let mut x = 1 + n as u64 + ((tag.as_bytes()[0] as u64) << 8);
        let next = |_| {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x.to_le_bytes()
        };
        (0..6 << 17).flat_map(next).collect::<Vec<u8>>()
    };
    Talk::with_images(tag, (0..3).map(image).collect())
}

/// 18 MiB of images in each session (24 MiB as base64), and RAM for only one.
#[tokio::test]
async fn large_session_after_eviction_and_restart() {
    let env: &Env = &[("CACHE_LAYERS", "ram"), ("CACHE_RAM_MAX_MIB", "30")];
    let want = control(large("a"), 3).await;
    let (home, mut up) = (Home::new(), Upstream::start().await);
    let (mut a, mut b) = (large("a"), large("b"));
    let proxy = Proxy::start(&home, &up, env, None).await;
    a.say();
    good(&proxy, &mut up, &mut a, &want).await;
    b.say();
    proxy.turn(&mut b).await.done();
    up.take();
    a.say();
    resend(&proxy, &mut up, &mut a, &want).await;
    proxy.kill().await;
    let proxy = Proxy::start(&home, &up, env, None).await;
    a.say();
    resend(&proxy, &mut up, &mut a, &want).await;
}

// ---- 8. SIGTERM ----

#[tokio::test]
async fn sigterm_completes_the_active_stream() {
    let (home, mut up) = (Home::new(), Upstream::start().await);
    let mut talk = Talk::new("a");
    let mut proxy = Proxy::start(&home, &up, DISK, None).await;
    talk.say_with("HOLD");
    let first = {
        let turn = proxy.turn(&mut talk);
        let stop = async {
            let body = up.bodies.recv().await.unwrap();
            let pid = proxy.child.id().unwrap() as libc::pid_t;
            // SAFETY: a signal to our own child, which is not reaped yet.
            assert_eq!(unsafe { libc::kill(pid, libc::SIGTERM) }, 0);
            // New turns are refused, while the active turn is still open.
            let end = Instant::now() + secs(5);
            loop {
                let mut other = Talk::new("late");
                other.say();
                match proxy.turn(&mut other).await {
                    Outcome::Broken | Outcome::Refused(503, _) => break,
                    _ => assert!(Instant::now() < end, "new turns after SIGTERM"),
                }
            }
            sleep(Duration::from_millis(300)).await;
            up.gate.add_permits(1);
            body
        };
        let (outcome, body) = timeout(secs(20), async { tokio::join!(turn, stop) })
            .await
            .expect("the active stream did not end");
        assert!(outcome.done().0, "not durable");
        body
    };
    let status = timeout(secs(20), proxy.child.wait()).await;
    let status = status.expect("no exit after the last turn").unwrap();
    assert_eq!(status.code(), Some(0), "{status}");

    up.take();
    let proxy = Proxy::start(&home, &up, DISK, None).await;
    talk.say();
    proxy.turn(&mut talk).await.done();
    let body = up.take().remove(0);
    let messages = |b: &[u8]| serde_json::from_slice::<Value>(b).unwrap()["messages"].clone();
    assert_eq!(messages(&body)[0], messages(&first)[0]);
    assert_eq!(messages(&body).as_array().unwrap().len(), 4);
}

// ---- 9. Expired plaintext ----

async fn expires(restart: bool, limit: Duration) {
    let env: &Env = &[
        ("CACHE_LAYERS", "ram,disk"),
        ("CACHE_DISK_MIN_FREE_MIB", "1"),
        ("SESSION_TTL_SECS", "1"),
        ("MEDIA_TTL_SECS", "1"),
    ];
    let secret = "wombat-7319";
    let (home, up) = (Home::new(), Upstream::start().await);
    let mut talk = Talk::new(secret);
    let mut proxy = Proxy::start(&home, &up, env, None).await;
    talk.say();
    assert!(proxy.turn(&mut talk).await.done().0, "not durable");
    // The engine can keep the image as bytes or as base64.
    let image = &talk.first[0];
    let forms = [image.clone(), STANDARD.encode(image).into_bytes()];
    let text = format!("prompt 1 of {secret}");
    let stored = || {
        (
            home.holds(text.as_bytes()),
            forms.iter().any(|f| home.holds(f)),
        )
    };
    assert_eq!(stored(), (true, true), "text and image are not stored");
    if restart {
        proxy.kill().await;
        sleep(secs(2)).await;
        proxy = Proxy::start(&home, &up, env, None).await;
    }
    let end = Instant::now() + limit;
    while home.holds(secret.as_bytes()) || stored() != (false, false) {
        assert!(Instant::now() < end, "expired plaintext is still there");
        sleep(Duration::from_millis(200)).await;
    }
    talk.say();
    proxy.turn(&mut talk).await.refused();
    talk.forget();
    proxy.turn(&mut talk).await.done();
}

#[tokio::test]
async fn expired_plaintext_is_deleted_at_startup() {
    expires(true, secs(10)).await;
}
#[tokio::test]
#[ignore = "up to 125 s: two sweeps of 60 s (C3)"]
async fn expired_plaintext_is_deleted_by_the_sweep() {
    expires(false, secs(125)).await;
}
