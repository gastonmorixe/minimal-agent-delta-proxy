//! Offline commands never initialize a home, create a store or start the server.
use crate::{
    config,
    disk::{self, Disk},
    sha256_hex,
};
use std::{
    fs::{self, OpenOptions},
    io::{self, Read, Write},
    os::unix::fs::{MetadataExt, OpenOptionsExt},
    path::{Path, PathBuf},
};

enum Action {
    Status,
    Purge(String),
    Reset,
}

fn invalid() -> io::Error {
    io::Error::other("invalid cache operation")
}

fn action(args: &[String]) -> io::Result<Action> {
    match args {
        [a] if a == "status" => Ok(Action::Status),
        [a, b] if a == "reset" && b == "--confirm" => Ok(Action::Reset),
        [a, b, c] if a == "purge" && b == "--tenant-stdin" && c == "--confirm" => {
            let mut input = Vec::new();
            io::stdin().take(66).read_to_end(&mut input)?;
            let tenant = input.strip_suffix(b"\n").unwrap_or(&input);
            if tenant.len() != 64
                || !tenant
                    .iter()
                    .all(|c| c.is_ascii_digit() || matches!(c, b'a'..=b'f'))
            {
                return Err(invalid());
            }
            Ok(Action::Purge(sha256_hex(tenant)))
        }
        _ => Err(invalid()),
    }
}

fn publish(home: &Path, value: &str) -> io::Result<()> {
    let tmp = home.join(format!(".offline-{}", std::process::id()));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp)?;
    file.write_all(value.as_bytes())?;
    disk::sync_file(&file)?;
    fs::rename(tmp, home.join("cache.identity"))?;
    disk::sync_dir(home)
}

pub fn run(args: &[String]) -> io::Result<()> {
    let action = action(args)?;
    let home = PathBuf::from(std::env::var_os("DELTA_PROXY_HOME").ok_or_else(invalid)?);
    if !home.is_absolute() || home.canonicalize()? != home {
        return Err(invalid());
    }
    let lock = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(&home)?;
    lock.try_lock()?;
    let owner = lock.metadata()?;
    // SAFETY: geteuid has no preconditions.
    if owner.uid() != unsafe { libc::geteuid() } || owner.mode() & 0o7777 != 0o700 {
        return Err(invalid());
    }
    let marker = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(home.join("cache.identity"))?;
    let m = marker.metadata()?;
    if !m.is_file()
        || m.uid() != owner.uid()
        || m.nlink() != 1
        || m.mode() & 0o7777 != 0o600
        || m.len() > 256
    {
        return Err(invalid());
    }
    let mut text = String::new();
    marker.take(257).read_to_string(&mut text)?;
    let (state, id) = if let Some(id) = text.strip_prefix("retired:") {
        ("retired", id)
    } else if let Some(id) = text.strip_prefix("resetting:") {
        ("resetting", id)
    } else {
        ("active", text.as_str())
    };
    let (cfg, _, _) =
        config::load_config(&home, &|k| std::env::var(k).ok()).map_err(|_| invalid())?;
    let c = cfg.cache;
    let path = sha256_hex(c.disk_path.as_os_str().as_encoded_bytes());
    let generation: u64 = id
        .split_once(':')
        .ok_or_else(invalid)?
        .1
        .parse()
        .map_err(|_| invalid())?;
    if id != format!("{path}:{generation}")
        || generation == 0
        || !c.layers.iter().any(|s| s == "disk")
    {
        return Err(invalid());
    }
    let open = |g| {
        Disk::open_offline(
            &c.disk_path,
            c.disk.max_bytes,
            c.min_free_bytes,
            c.checkpoint_bytes,
            g,
        )
    };
    let mut store = match open(generation) {
        Ok(store) => store,
        Err(_) if state == "resetting" => {
            let new = open(generation.checked_add(1).ok_or_else(invalid)?)?;
            if !new.entries().is_empty() {
                return Err(invalid());
            }
            new
        }
        Err(e) => return Err(e),
    };
    match action {
        Action::Status => {
            let entries = store.entries();
            let sessions = entries.iter().filter(|e| e.0.starts_with("s:")).count();
            let bytes: u128 = entries.iter().map(|e| u128::from(e.1)).sum();
            println!("state={state} generation={} sessions={sessions} media={} payload_bytes={bytes} max_bytes={}",store.generation(),entries.len()-sessions,c.disk.max_bytes);
        }
        Action::Purge(scope) => {
            if state != "active" {
                return Err(invalid());
            }
            let keys: Vec<_> = store
                .entries()
                .into_iter()
                .map(|e| e.0)
                .filter(|k| k.split(':').nth(1) == Some(scope.as_str()))
                .collect();
            // Leave room for manifest metadata, even with a small replay limit.
            let batch = usize::try_from(c.checkpoint_bytes.saturating_sub(1024) / 160)
                .map_err(|_| invalid())?
                .max(1);
            for chunk in keys.chunks(batch) {
                store.commit(vec![], vec![], chunk.to_vec())?;
                store.checkpoint()?;
            }
            store.drain_garbage()?;
            println!("removed={}", keys.len());
        }
        Action::Reset => {
            let next = generation.checked_add(1).ok_or_else(invalid)?;
            if store.generation() == generation {
                publish(&home, &format!("resetting:{id}"))?;
                if store.reset()? != next {
                    return Err(invalid());
                }
            }
            // A retry can see the new HEAD after a failed directory sync.
            disk::sync_dir(&c.disk_path)?;
            publish(&home, &format!("{path}:{next}"))?;
            println!("generation={next}");
        }
    }
    Ok(())
}
