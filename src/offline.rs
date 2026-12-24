//! `delta-proxy cache status|purge|reset` (C3, S5, S6). They need the home
//! lock, so they work only while the proxy is stopped. They never make a home.
//! Exit codes: 0 done, 1 failed or still pending, 2 wrong arguments.
use crate::{
    auth::sha256_raw,
    config, files, home,
    store::Fault,
    stores::{self, BAD_MARKER, MARKER},
};
use serde::Deserialize;
use std::{
    fs::{self, File, OpenOptions, TryLockError},
    io::{self, Read},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const USAGE: &str = "Usage:
  delta-proxy cache status
  delta-proxy cache purge --tenant-stdin --confirm
  delta-proxy cache reset --confirm
Purge reads the tenant id, 64 lowercase hex digits, from stdin.";

enum Action {
    Status,
    /// The SHA-256 of the tenant id. `None`: all tenants.
    Delete(Option<[u8; 32]>),
}

fn action(args: &[String]) -> Option<Action> {
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match args[..] {
        ["status"] => Some(Action::Status),
        ["reset", "--confirm"] => Some(Action::Delete(None)),
        ["purge", "--tenant-stdin", "--confirm"] => {
            let mut input = String::new();
            io::stdin().take(66).read_to_string(&mut input).ok()?;
            let id = input.strip_suffix('\n').unwrap_or(&input);
            files::parse_hash(id)?;
            Some(Action::Delete(Some(sha256_raw(id.as_bytes()))))
        }
        _ => None,
    }
}

pub fn run(args: &[String]) -> io::Result<()> {
    // Exit here: `main` has only one fixed text and one code for an error.
    let fail = |code, text: &str| -> ! {
        eprintln!("{text}");
        std::process::exit(code)
    };
    let Some(action) = action(args) else {
        fail(2, USAGE)
    };
    match execute(action) {
        Ok(text) => println!("{text}"),
        Err(text) => fail(1, &text),
    }
    Ok(())
}

fn execute(action: Action) -> Result<String, String> {
    let env = |k: &str| std::env::var(k).ok();
    let home = home::resolve_home(&env)?;
    let _lock = lock(&home)?;
    let (cfg, _, _) = config::load_config(&home, &env)?;
    let on = cfg.cache.layers.iter().any(|l| l == "disk");
    let path = cfg.cache.disk_path;
    match action {
        Action::Status => Ok(format!(
            "home={} disk={} path={}\n{}",
            home.display(),
            if on { "on" } else { "off" },
            path.display(),
            timed_report(&home, &path)?.0
        )),
        Action::Delete(tenant) => delete(&home, &path, on, tenant),
    }
}

/// The lock that the server holds for its whole life.
fn lock(home: &Path) -> Result<File, String> {
    let name = home.display();
    let hint = "Run the command as the service user, with the DELTA_PROXY_HOME of the service.";
    let dir = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(home)
        .map_err(|e| format!("Cannot open the proxy home {name}: {e}. {hint}"))?;
    if !dir.metadata().is_ok_and(|m| files::private(&m)) {
        return Err(format!(
            "The proxy home {name} must have mode 0700 and belong to this user. {hint}"
        ));
    }
    match dir.try_lock() {
        Ok(()) => Ok(dir),
        Err(TryLockError::WouldBlock) => Err(format!(
            "The proxy is running with the home {name}. Nothing changed. Stop the service, then run the command again."
        )),
        Err(TryLockError::Error(e)) => Err(format!("Cannot lock the proxy home {name}: {e}.")),
    }
}

fn limit() -> Duration {
    #[cfg(debug_assertions)] // For the timeout test.
    if let Some(ms) = std::env::var("DELTA_PROXY_CACHE_LIMIT_MS")
        .ok()
        .and_then(|v| v.parse().ok())
    {
        return Duration::from_millis(ms);
    }
    stores::LIMIT
}

/// Run a file operation that can hang. `None`: no result in time.
fn timed<T: Send + 'static>(limit: Duration, f: impl FnOnce() -> T + Send + 'static) -> Option<T> {
    let (send, result) = std::sync::mpsc::channel();
    std::thread::spawn(move || send.send(f()));
    result.recv_timeout(limit).ok()
}

/// Something is at the path. An empty directory does not count.
fn occupied(path: &Path) -> bool {
    match files::stat(path) {
        Ok(None) => false,
        Ok(Some(m)) if m.is_dir() => fs::read_dir(path).map_or(true, |mut d| d.next().is_some()),
        _ => true,
    }
}

fn delete(home: &Path, path: &Path, on: bool, tenant: Option<[u8; 32]>) -> Result<String, String> {
    let end = Instant::now() + limit();
    let left = || end.saturating_duration_since(Instant::now());
    // With disk off, the engine deletes only stores that are in the marker and
    // intact. So let it adopt or repair the store at this path first.
    let probe = path.to_path_buf();
    let first = on || timed(left(), move || occupied(&probe)).unwrap_or(true);
    let mut result = Ok(0);
    if first {
        result = stores::command(home, Some(path), tenant, left());
    }
    if !on {
        result = result.and_then(|n| Ok(n + stores::command(home, None, tenant, left())?));
    }
    match result {
        Ok(n) => Ok(format!(
            "Done. Deleted files: {n}.{}\nStores that the configuration does not use are deleted for all tenants. \
             Snapshots and backups are not included.",
            match (n, tenant) {
                (0, Some(_)) => " Check the tenant id if you expected files.",
                _ => "",
            }
        )),
        Err(fault) => {
            let late = left().is_zero();
            let unknown = stores::unknown_stores(home).ok().flatten();
            let (stores, pending) = timed_report(home, path)?;
            Err(format!(
                "FAILED: the deletion is not complete. {}\n{stores}\n{}",
                match unknown {
                    Some(bad) if fault == Fault::Io && !late => format!(
                        "{} is an old damaged list, and stores in it can still hold plaintext. Look at the \
                         paths in it, remove those stores yourself, then remove the file and run the \
                         command again. For the known stores, see pending= below.",
                        bad.display()
                    ),
                    _ => explain(fault, late, home, path),
                },
                match pending {
                    true => "The deletions in pending= are recorded. The next proxy start, purge or reset continues them.",
                    false => "No deletion is recorded as pending. Correct the fault, then run the command again.",
                }
            ))
        }
    }
}

/// What the operator can do about a store fault.
fn explain(fault: Fault, late: bool, home: &Path, path: &Path) -> String {
    match fault {
        _ if late => "The time limit ended before the disk finished.".into(),
        Fault::Full => "The volume is full. Free some space.".into(),
        Fault::Io => "The disk gave an I/O or permission error.".into(),
        Fault::Missing => "A store or its volume is absent, or another store is at its path. \
             Mount the volume, then run the command again."
            .into(),
        Fault::Locked => "Another process uses a store of this home. Stop it.".into(),
        // Only the unreleased test builds wrote HEAD.
        Fault::Foreign if files::stat(&path.join("HEAD")).is_ok_and(|m| m.is_some()) => format!(
            "{0} holds a cache of an unreleased test build, and this version does not read or \
             delete it. It contains plaintext. Remove the directory {0} and the file {1} yourself, \
             then run the command again.",
            path.display(),
            home.join("cache.identity").display()
        ),
        Fault::Foreign => format!(
            "A directory is not a store of this version, or it is not safe: another owner, \
             a symlink, a parent that other users can write, or a network volume. \
             Nothing was deleted there. See check= below, and look at {}. If you do not need the \
             content, remove it yourself. Else set cache.disk.path to a new directory.",
            path.display()
        ),
    }
}

#[derive(Deserialize)]
struct Item {
    id: String,
    path: PathBuf,
    state: String,
    #[serde(default)]
    purge: Vec<String>,
}

fn marker(home: &Path) -> Result<Vec<Item>, String> {
    let file = home.join(MARKER);
    let mut bytes = vec![];
    let read = files::open_private(&file).and_then(|(mut f, _)| f.read_to_end(&mut bytes));
    match read {
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(vec![]),
        Ok(_) => serde_json::from_slice(&bytes).ok(),
        Err(_) => None,
    }
    .ok_or_else(|| {
        let file = file.display();
        let bad = home.join(BAD_MARKER);
        let next = match files::stat(&bad) {
            Ok(None) => format!(
                "Run `delta-proxy cache reset --confirm`: it keeps the damaged file as {BAD_MARKER} \
                 and deletes the store at the configured path."
            ),
            _ => format!(
                "An older damaged list is at {}. Look at the paths in both files, remove those stores \
                 yourself, remove the older file, then run `delta-proxy cache reset --confirm`.",
                bad.display()
            ),
        };
        format!(
            "FAILED: {file} is damaged or not readable. It lists the stores and the pending deletions, \
             so nothing was deleted. {next}"
        )
    })
}

fn timed_report(home: &Path, path: &Path) -> Result<(String, bool), String> {
    let (home, path) = (home.to_path_buf(), path.to_path_buf());
    timed(Duration::from_secs(10), move || report(&home, &path)).unwrap_or(Err(
        "FAILED: the disk does not answer. Run `delta-proxy cache status` later to see what is pending.".into(),
    ))
}

/// One line for each store, with no hash and no id. True: a deletion is pending.
fn report(home: &Path, path: &Path) -> Result<(String, bool), String> {
    let mut lines = vec![];
    let mut any = false;
    let items = marker(home)?;
    for item in &items {
        let pending = match item.purge.len() {
            _ if item.state == "delete" => "delete".into(),
            0 => "none".into(),
            _ if item.purge.iter().any(|t| t == "*") => "reset".into(),
            n => format!("purge({n} tenants)"),
        };
        any |= pending != "none";
        lines.push(line(&item.path, &item.state, &pending, Some(&item.id)));
    }
    // The marker has the physical path, for example /private/tmp for /tmp.
    let real = fs::canonicalize(path).unwrap_or_else(|_| path.into());
    let listed = items.iter().any(|i| i.path == real || i.path == path);
    if !listed && occupied(path) {
        lines.push(line(path, "not_listed", "none", None));
    }
    if lines.is_empty() {
        lines.push("No store on disk.".into());
    }
    Ok((lines.join("\n"), any))
}

#[derive(Default)]
struct Count {
    sessions: u64,
    images: u64,
    temporary: u64,
    bytes: u64,
}

fn line(path: &Path, state: &str, pending: &str, id: Option<&str>) -> String {
    let mut n = Count::default();
    let (check, format) = inspect(path, id, &mut n).unwrap_or(("unreadable", None));
    format!(
        "store={} state={state} check={check} format={} sessions={} images={} temporary={} bytes={} pending={pending}",
        path.display(),
        format.unwrap_or("none".into()),
        n.sessions,
        n.images,
        n.temporary,
        n.bytes
    )
}

/// Opens a file without the mode repair of the engine: status changes nothing.
fn peek(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(path)
}

/// Reads only names and sizes, and changes nothing.
fn inspect(
    path: &Path,
    id: Option<&str>,
    n: &mut Count,
) -> io::Result<(&'static str, Option<String>)> {
    match files::stat(path)? {
        None => return Ok(("missing", None)),
        Some(m) if !m.is_dir() => return Ok(("unsafe", None)),
        Some(_) => {}
    }
    for tenant in files::names(path)? {
        if files::parse_hash(&tenant).is_none() {
            continue;
        }
        for name in files::names(&path.join(&tenant))? {
            let base = name.strip_suffix(".tmp").unwrap_or(&name);
            let kind = match base.get(..1) {
                Some("s" | "i") if base != name => &mut n.temporary,
                Some("s") => &mut n.sessions,
                Some("i") => &mut n.images,
                _ => continue,
            };
            if base.get(1..).and_then(files::parse_hash).is_some() {
                *kind += 1;
                let meta = files::stat(&path.join(&tenant).join(&name))?;
                n.bytes += meta.map_or(0, |m| m.blocks() * 512);
            }
        }
    }
    let mut text = vec![];
    match peek(&path.join(files::LOCK)) {
        Ok(file) => file.take(64).read_to_end(&mut text)?,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(("no_lock", None)),
        Err(e) => return Err(e),
    };
    let format = String::from_utf8_lossy(&text)
        .strip_prefix("delta-proxy store ")
        .and_then(|v| v.trim_end().parse::<u32>().ok())
        .map(|v| v.to_string());
    let found = match peek(&path.join(files::ID)) {
        Ok(file) => {
            let mut id = String::new();
            file.take(64).read_to_string(&mut id).ok().map(|_| id)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => None,
        Err(e) => return Err(e),
    };
    let check = match id {
        _ if format.is_none() => "foreign",
        Some(id) if found.as_deref() != Some(id) => "other_id",
        _ => "ok",
    };
    Ok((check, format))
}

#[cfg(test)]
mod tests {
    use crate::auth::KeyId;
    use crate::headers::HeaderDenyList;
    use crate::upstream::{normalize_upstream, resolve_target, tenant_id};
    use axum::http::{HeaderMap, HeaderValue};

    /// The README recipe gives the tenant id of the server.
    #[test]
    fn readme_tenant_recipe() {
        let readme = include_str!("../README.md");
        let line = "printf '%s\\n%s' \"$url\" \"$auth\" | shasum -a 256 | cut -c1-64";
        assert!(readme.contains(line));
        let url = normalize_upstream("https://API.openai.com/v1/").unwrap();
        for auth in ["Bearer k", ""] {
            let out = std::process::Command::new("bash")
                .args(["-c", line])
                .env("url", &url)
                .env("auth", auth)
                .output()
                .unwrap();
            let id = String::from_utf8(out.stdout).unwrap();
            assert_eq!(id.trim_end(), tenant_id(&url, auth.as_bytes()));
        }
    }

    /// The same for a client with no known credential: the README recipe with
    /// the proxy key gives the tenant that `resolve_target` selects.
    #[test]
    fn readme_tenant_recipe_with_proxy_key() {
        let readme = include_str!("../README.md");
        let id_line = "id=$(printf %s \"$key\" | shasum -a 256 | cut -c1-64)";
        let line = "printf '%s\\n%s\\nx-delta-proxy-key:%s' \"$url\" \"$auth\" \"$id\" | shasum -a 256 | cut -c1-64";
        assert!(readme.contains(id_line));
        assert!(readme.contains(line));
        let url = normalize_upstream("https://API.openai.com/v1/").unwrap();
        for auth in ["", "Bearer"] {
            let out = std::process::Command::new("bash")
                .args(["-c", &format!("{id_line}\n{line}")])
                .env("url", &url)
                .env("auth", auth)
                .env("key", "proxy-key-1")
                .output()
                .unwrap();
            let id = String::from_utf8(out.stdout).unwrap();
            let mut headers = HeaderMap::new();
            headers.insert("x-my-key", HeaderValue::from_static("client-a"));
            if !auth.is_empty() {
                headers.insert("authorization", HeaderValue::from_static(auth));
            }
            let deny = HeaderDenyList::default();
            let key = KeyId::of(b"proxy-key-1");
            let target = resolve_target(Some(&url), None, &headers, &deny, &[], &key);
            assert_eq!(id.trim_end(), target.ok().unwrap().tenant, "{auth:?}");
        }
    }
}
