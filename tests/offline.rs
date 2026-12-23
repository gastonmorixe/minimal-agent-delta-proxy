use disk_backend::Disk;
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::Write,
    os::unix::fs::{DirBuilderExt, OpenOptionsExt},
    process::{Command, Stdio},
    time::{SystemTime, UNIX_EPOCH},
};

#[test]
fn offline_commands() -> std::io::Result<()> {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    let home = std::env::temp_dir().canonicalize()?.join(format!(
        "offline-{}-{}",
        std::process::id(),
        now.as_nanos()
    ));
    fs::DirBuilder::new().mode(0o700).create(&home)?;
    fs::create_dir(home.join("keys"))?;
    fs::write(
        home.join("config.jsonc"),
        r#"{"cache":{"layers":["disk"]}}"#,
    )?;
    let path = home.join("cache");
    let mut disk = Disk::open_with_limits(&path, 1 << 30, 0, 64 << 20, None)?;
    let g = disk.generation();
    let hash = hex::encode(Sha256::digest(path.as_os_str().as_encoded_bytes()));
    let marker = home.join("cache.identity");
    write!(
        fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .mode(0o600)
            .open(&marker)?,
        "{hash}:{g}"
    )?;
    let tenant = "a".repeat(64);
    let scope = hex::encode(Sha256::digest(tenant.as_bytes()));
    let mut writes = vec![];
    for (kind, id) in [
        ("s", scope.clone()),
        ("m", scope.clone()),
        ("s", "b".repeat(64)),
    ] {
        writes.push((
            format!("{kind}:{id}:{}", "c".repeat(64)),
            b"fixture".to_vec(),
            now.as_secs(),
            now.as_secs() + 3600,
        ));
    }
    disk.commit(writes, vec![], vec![])?;
    let run = |args: &[&str], input: &str, ok: bool| {
        let mut child = Command::new(env!("CARGO_BIN_EXE_delta-proxy"))
            .env_clear()
            .env("DELTA_PROXY_HOME", &home)
            .env("CACHE_LAYERS", "disk")
            .arg("cache")
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.as_bytes())
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert_eq!(output.status.success(), ok, "{args:?} {output:?}");
        let out = String::from_utf8(output.stdout).unwrap();
        assert!(!out.contains(&scope) && !out.contains(&tenant) && !out.contains("fixture"));
        out
    };
    let status = ["status"];
    let reset = ["reset", "--confirm"];
    run(&status, "", false);
    drop(disk);
    let lock = fs::File::open(&home)?;
    lock.try_lock().unwrap();
    run(&reset, "", false);
    drop(lock);
    run(&["reset"], "", false);
    run(&["purge", "--tenant-stdin"], "", false);
    assert!(run(&status, "", true).contains("sessions=2 media=1"));
    run(&["purge", "--tenant-stdin", "--confirm"], &tenant, true);
    assert!(run(&status, "", true).contains("sessions=1 media=0"));
    fs::write(&marker, format!("{hash}:{}", g + 1))?;
    run(&reset, "", false);
    fs::write(&marker, format!("retired:{hash}:{g}"))?;
    run(&reset, "", true);
    fs::write(&marker, format!("resetting:{hash}:{g}"))?;
    run(&reset, "", true);
    assert!(run(&status, "", true).contains(&format!("generation={} sessions=0 media=0", g + 1)));
    Ok(())
}
