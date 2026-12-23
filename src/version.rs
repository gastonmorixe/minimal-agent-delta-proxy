//! `delta-proxy --version`, `-V` and `version`, with `--json`.
//!
//! `build.rs` sets the build info at compile time.

/// The build info of this binary.
pub struct BuildInfo {
    pub label: &'static str,
    pub semver: &'static str,
    pub channel: &'static str,
    pub git_sha: &'static str,
    pub build_date: &'static str,
    pub target: &'static str,
}

/// The build info that `build.rs` stamped into this binary.
pub const BUILD: BuildInfo = BuildInfo {
    label: env!("DP_VERSION_LABEL"),
    semver: env!("CARGO_PKG_VERSION"),
    channel: env!("DP_CHANNEL"),
    git_sha: env!("DP_GIT_SHA"),
    build_date: env!("DP_BUILD_DATE"),
    target: env!("DP_TARGET"),
};

impl BuildInfo {
    /// The first 7 characters of the commit, and the dirty mark.
    fn short_sha(&self) -> String {
        let (sha, mark) = match self.git_sha.strip_suffix("-dirty") {
            Some(sha) => (sha, "-dirty"),
            None => (self.git_sha, ""),
        };
        format!("{}{mark}", sha.chars().take(7).collect::<String>())
    }

    /// `<label> (<short sha>)`.
    pub fn short(&self) -> String {
        format!("{} ({})", self.label, self.short_sha())
    }

    /// `delta-proxy <label> (<short sha> <YYYY-MM-DD> <target> <channel>)`.
    pub fn line(&self) -> String {
        let sha = self.short_sha();
        let date: String = self.build_date.chars().take(10).collect();
        format!(
            "delta-proxy {} ({sha} {date} {} {})",
            self.label, self.target, self.channel
        )
    }

    /// One JSON object with the fields in a fixed order.
    pub fn json(&self) -> String {
        let q = |s: &str| serde_json::Value::from(s).to_string();
        format!(
            "{{\"version\":{},\"semver\":{},\"channel\":{},\"git_sha\":{},\"build_date\":{},\"target\":{}}}",
            q(self.label),
            q(self.semver),
            q(self.channel),
            q(self.git_sha),
            q(self.build_date),
            q(self.target)
        )
    }
}

/// The version output for these args (program name excluded), or `None`
/// when the args do not ask for the version.
pub fn output_for(args: &[String], info: &BuildInfo) -> Option<String> {
    let first = args.first()?;
    if !matches!(first.as_str(), "--version" | "-V" | "version") {
        return None;
    }
    if args[1..].iter().any(|a| a == "--json") {
        Some(info.json())
    } else {
        Some(info.line())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const INFO: BuildInfo = BuildInfo {
        label: "0.1.0-nightly.20261220T180000Z",
        semver: "0.1.0",
        channel: "nightly",
        git_sha: "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678",
        build_date: "2026-12-20T18:00:00Z",
        target: "linux-x64",
    };

    fn args(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn line_format() {
        assert_eq!(
            INFO.line(),
            "delta-proxy 0.1.0-nightly.20261220T180000Z (a1b2c3d 2026-12-20 linux-x64 nightly)"
        );
    }

    #[test]
    fn line_with_unknown_sha() {
        let info = BuildInfo {
            git_sha: "unknown",
            ..INFO
        };
        assert!(info.line().contains("(unknown 2026-12-20 "));
    }

    #[test]
    fn dirty_mark() {
        let info = BuildInfo {
            git_sha: "a1b2c3d4e5f60718293a4b5c6d7e8f9012345678-dirty",
            ..INFO
        };
        assert!(info.line().contains("(a1b2c3d-dirty 2026-12-20 "));
        assert!(info.short().ends_with(" (a1b2c3d-dirty)"));
        assert!(info.json().contains("5678-dirty\""));
    }

    #[test]
    fn json_format() {
        let out = INFO.json();
        assert!(out
            .starts_with("{\"version\":\"0.1.0-nightly.20261220T180000Z\",\"semver\":\"0.1.0\","));
        let v: serde_json::Value = serde_json::from_str(&out).unwrap();
        assert_eq!(v["channel"], "nightly");
        assert_eq!(v["git_sha"], INFO.git_sha);
        assert_eq!(v["build_date"], "2026-12-20T18:00:00Z");
        assert_eq!(v["target"], "linux-x64");
    }

    #[test]
    fn version_flags() {
        for flag in ["--version", "-V", "version"] {
            assert_eq!(output_for(&args(&[flag]), &INFO), Some(INFO.line()));
            assert_eq!(
                output_for(&args(&[flag, "--json"]), &INFO),
                Some(INFO.json())
            );
        }
    }

    #[test]
    fn other_args_serve() {
        assert_eq!(output_for(&[], &INFO), None);
        assert_eq!(output_for(&args(&["--json"]), &INFO), None);
        assert_eq!(output_for(&args(&["serve"]), &INFO), None);
    }

    #[test]
    fn stamped_build_is_complete() {
        assert!(!BUILD.label.is_empty());
        assert!(!BUILD.channel.is_empty());
        assert!(!BUILD.target.is_empty());
        assert_eq!(BUILD.build_date.len(), 20);
    }
}
