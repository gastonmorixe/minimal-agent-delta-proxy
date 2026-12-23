//! `deploy.sh` with fake commands. It puts `$HOME/.cargo/bin` first in PATH, so
//! the fakes there also hide the real `launchctl`, `systemctl` and `curl`.
use std::{
    fs,
    os::unix::fs::PermissionsExt,
    path::{Path, PathBuf},
    process::Command,
};

const ROOT: &str = env!("CARGO_MANIFEST_DIR");

/// `$S` is the state directory. `job` exists while the service is loaded.
const FAKES: &[(&str, &str)] = &[
    ("ssh", r#"while [ "$1" != bash ]; do shift; done; exec "$@""#),
    ("sleep", "echo >> $S/sleeps"),
    ("uname", "cat $S/os"),
    ("ps", "exit 1"),
    ("stat", "echo 700"),
    ("loginctl", "echo yes"),
    ("systemd-analyze", "exit 0"),
    ("git", "case $1 in rev-parse) echo abc1234;; esac"),
    (
        "cargo",
        "[ ! -e $S/fail-build ] || { echo half > target/release/delta-proxy; exit 1; }
         echo new > target/release/delta-proxy.x; mv target/release/delta-proxy.x target/release/delta-proxy",
    ),
    (
        "curl",
        "[ -e $S/job ] && { [ ! -e $S/sick ] || grep -q old target/release/delta-proxy; }",
    ),
    (
        "launchctl",
        r#"echo "$1" >> $S/calls
        case $1 in
          print) [ -e $S/job ] || exit 113
            # A stop that takes some polls.
            if [ -s $S/stop ]; then sed -i.bak 1d $S/stop; [ -s $S/stop ] || rm $S/job; fi
            echo "	pid = 99999999";;
          bootout) if [ -e $S/slow ]; then cp $S/slow $S/stop; else rm -f $S/job; fi;;
          bootstrap) [ ! -e $S/job ] || exit 5
            if [ -s $S/refuse ]; then sed -i.bak 1d $S/refuse; exit 5; fi
            touch $S/job;;
        esac"#,
    ),
    (
        "systemctl",
        "shift; echo $1 >> $S/calls
        case $1 in
          show) echo 99999999;;
          restart) if [ -s $S/refuse ]; then sed -i.bak 1d $S/refuse; rm -f $S/job; exit 1; fi; touch $S/job;;
        esac",
    ),
];

struct Host(PathBuf);
impl Drop for Host {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}
impl Host {
    /// A host that runs the service `old`.
    fn new(os: &str, name: &str) -> Self {
        let base = std::env::temp_dir().canonicalize().unwrap();
        let host = Self(base.join(format!("deploy-{}-{os}-{name}", std::process::id())));
        let bin = host.0.join(".cargo/bin");
        for dir in [&bin, &host.repo().join("target/release"), &host.0.join("s")] {
            fs::create_dir_all(dir).unwrap();
        }
        fs::create_dir_all(host.repo().join(".git")).unwrap();
        for (name, body) in FAKES {
            fs::write(bin.join(name), format!("#!/bin/bash\n{body}\n")).unwrap();
            fs::set_permissions(bin.join(name), fs::Permissions::from_mode(0o755)).unwrap();
        }
        let copy = Command::new("cp")
            .args(["-R", "deploy", "Cargo.toml"])
            .arg(host.repo())
            .current_dir(ROOT)
            .status();
        assert!(copy.unwrap().success());
        host.state("os", os);
        host.state("job", "");
        fs::write(host.binary(), "old\n").unwrap();
        fs::create_dir_all(host.service().parent().unwrap()).unwrap();
        fs::write(host.service(), "old service").unwrap();
        host
    }
    fn repo(&self) -> PathBuf {
        self.0.join("Projects/delta-proxy")
    }
    fn binary(&self) -> PathBuf {
        self.repo().join("target/release/delta-proxy")
    }
    fn service(&self) -> PathBuf {
        let linux = self.read("s/os") == "Linux";
        self.0.join(match linux {
            true => ".config/systemd/user/delta-proxy.service",
            false => "Library/LaunchAgents/com.gaston.delta-proxy.plist",
        })
    }
    fn state(&self, name: &str, text: &str) {
        fs::write(self.0.join("s").join(name), text).unwrap();
    }
    fn read(&self, path: impl AsRef<Path>) -> String {
        fs::read_to_string(self.0.join(path)).unwrap_or_default()
    }
    fn deploy(&self) -> (bool, String) {
        let path = std::env::var("PATH").unwrap();
        let out = Command::new("bash")
            .args([&format!("{ROOT}/deploy/deploy.sh"), "host", "main"])
            .env_remove("DELTA_PROXY_DEPLOY_DIR")
            .env_remove("DELTA_PROXY_SCOPE")
            .env("HOME", &self.0)
            .env("S", self.0.join("s"))
            .env("PATH", format!("{}/.cargo/bin:{path}", self.0.display()))
            .output()
            .unwrap();
        let text = [out.stdout, out.stderr].concat();
        (out.status.success(), String::from_utf8(text).unwrap())
    }
    fn is_old(&self, text: &str) {
        assert_eq!(self.read(self.binary()), "old\n", "{text}");
        assert_eq!(self.read(self.service()), "old service", "{text}");
        assert!(self.0.join("s/job").exists(), "no service: {text}");
    }
}
/// The macOS part needs the real `plutil`.
fn systems() -> &'static [&'static str] {
    match cfg!(target_os = "macos") {
        true => &["Darwin", "Linux"],
        false => &["Linux"],
    }
}

#[test]
fn deploys() {
    for os in systems() {
        let host = Host::new(os, "ok");
        for _ in 0..2 {
            let (ok, text) = host.deploy();
            assert!(ok && text.contains("deployed: sha=abc1234"), "{os}: {text}");
            assert_eq!(host.read(host.binary()), "new\n");
        }
        let service = host.read(host.service());
        let binary = host.binary().display().to_string();
        assert_eq!(service.matches(&binary).count(), 1, "{service}");
        let stop = match *os {
            "Darwin" => "<key>ExitTimeOut</key>\n\t<integer>60</integer>",
            _ => "\nTimeoutStopSec=150\n",
        };
        assert!(service.contains(stop), "{service}");
        assert!(!service.contains("DELTA_PROXY_DIR/"), "{service}");
    }
}

#[test]
fn failures_roll_back() {
    for os in systems() {
        let host = Host::new(os, "build");
        host.state("fail-build", "");
        let (ok, text) = host.deploy();
        assert!(!ok);
        host.is_old(&text);
        assert!(!host.read("s/calls").contains("boot"), "{text}");

        let host = Host::new(os, "sick");
        host.state("sick", "");
        let (ok, text) = host.deploy();
        assert!(!ok && text.contains("rolled back"), "{os}: {text}");
        host.is_old(&text);

        let host = Host::new(os, "refuse");
        host.state("refuse", &"x\n".repeat(if *os == "Linux" { 1 } else { 20 }));
        let (ok, text) = host.deploy();
        assert!(!ok && text.contains("rolled back"), "{os}: {text}");
        host.is_old(&text);
    }
}

#[test]
#[cfg(target_os = "macos")]
fn waits_for_the_old_process() {
    let host = Host::new("Darwin", "slow");
    // An older service can have a limit of 150 s.
    host.state("slow", &"x\n".repeat(150));
    host.state("refuse", "x\nx\n");
    let (ok, text) = host.deploy();
    assert!(ok, "{text}");
    let calls = host.read("s/calls");
    let first = calls.find("bootstrap").unwrap();
    assert!(calls[..first].matches("print").count() >= 150, "{calls}");
}
