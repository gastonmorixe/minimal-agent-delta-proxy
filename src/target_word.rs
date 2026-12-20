//! Map a cargo target triple to the short release target word.
//!
//! `build.rs` includes this file with `#[path]`, so the crate and the build
//! script share one map. The crate itself uses it only in tests.

/// The release word for a cargo target triple, e.g. `linux-x64`.
/// An unknown triple maps to itself.
#[cfg_attr(not(test), allow(dead_code))]
pub fn target_word(triple: &str) -> String {
    let os = if triple.contains("-apple-darwin") {
        "darwin"
    } else if triple.contains("-linux-") {
        "linux"
    } else {
        return triple.to_string();
    };
    let arch = match triple.split('-').next() {
        Some("aarch64") => "arm64",
        Some("x86_64") => "x64",
        _ => return triple.to_string(),
    };
    format!("{os}-{arch}")
}

#[cfg(test)]
mod tests {
    use super::target_word;

    #[test]
    fn maps_release_triples() {
        assert_eq!(target_word("aarch64-apple-darwin"), "darwin-arm64");
        assert_eq!(target_word("x86_64-apple-darwin"), "darwin-x64");
        assert_eq!(target_word("x86_64-unknown-linux-musl"), "linux-x64");
        assert_eq!(target_word("x86_64-unknown-linux-gnu"), "linux-x64");
        assert_eq!(target_word("aarch64-unknown-linux-musl"), "linux-arm64");
        assert_eq!(target_word("aarch64-unknown-linux-gnu"), "linux-arm64");
    }

    #[test]
    fn keeps_unknown_triples() {
        assert_eq!(
            target_word("x86_64-pc-windows-msvc"),
            "x86_64-pc-windows-msvc"
        );
        assert_eq!(
            target_word("riscv64gc-unknown-linux-gnu"),
            "riscv64gc-unknown-linux-gnu"
        );
    }
}
