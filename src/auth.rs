//! Proxy key check. Keys are kept only as sha256 digests.

use sha2::{Digest, Sha256};

pub const PROXY_KEY_HEADER: &str = "x-delta-proxy-key";

/// The identity of the proxy key of a request: its sha256 in hex. Not the name,
/// because a name can change. It has no `Debug`, so that no log gets it.
#[derive(Clone)]
pub struct KeyId(String);

impl KeyId {
    pub fn of(key: &[u8]) -> Self {
        Self(hex::encode(sha256_raw(key)))
    }

    pub fn as_bytes(&self) -> &[u8] {
        self.0.as_bytes()
    }
}

/// One accepted proxy key. `name` is for logs only.
#[derive(Clone, Debug)]
pub struct ProxyKey {
    pub name: String,
    pub hash: [u8; 32],
}

impl ProxyKey {
    pub fn new(name: impl Into<String>, key: &str) -> Self {
        Self {
            name: name.into(),
            hash: sha256_raw(key.as_bytes()),
        }
    }
}

pub fn sha256_raw(bytes: &[u8]) -> [u8; 32] {
    let mut h = Sha256::new();
    h.update(bytes);
    h.finalize().into()
}

/// Constant-time equality of two 32-byte digests.
pub fn ct_eq(a: &[u8; 32], b: &[u8; 32]) -> bool {
    let mut diff = 0u8;
    for i in 0..32 {
        diff |= a[i] ^ b[i];
    }
    diff == 0
}

/// Return the name of the matching key, or None. Every key is checked with
/// no early exit, so the time does not depend on which key matches.
pub fn match_proxy_key<'a>(keys: &'a [ProxyKey], presented: &[u8]) -> Option<&'a str> {
    if presented.is_empty() {
        return None;
    }
    let h = sha256_raw(presented);
    let mut found: Option<&str> = None;
    for k in keys {
        if ct_eq(&k.hash, &h) && found.is_none() {
            found = Some(k.name.as_str());
        }
    }
    found
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_match_proxy_key() {
        let keys = vec![ProxyKey::new("a", "k1"), ProxyKey::new("b", "k2")];
        assert_eq!(match_proxy_key(&keys, b"k2"), Some("b"));
        assert_eq!(match_proxy_key(&keys, b"k1"), Some("a"));
        assert_eq!(match_proxy_key(&keys, b"k3"), None);
        assert_eq!(match_proxy_key(&keys, b""), None);
        assert_eq!(match_proxy_key(&[], b"k1"), None);
    }
}
