//! Per-request upstream resolution, upstream headers and tenant id.

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;

use axum::http::{HeaderMap, HeaderValue};
use futures_util::future::BoxFuture;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use sha2::{Digest, Sha256};

pub const UPSTREAM_HEADER: &str = "x-delta-upstream";

/// The generic text of a blocked upstream. It names no address.
pub const BLOCKED_UPSTREAM: &str = "upstream address is not allowed";

/// True when an upstream must not use `ip`: loopback, private (RFC 1918),
/// link-local (with 169.254.169.254), CGNAT 100.64/10, unspecified,
/// multicast, broadcast, reserved 240/4, unique-local fc00::/7, site-local
/// fec0::/10, and the IPv4 forms inside IPv6 (mapped, compatible, NAT64).
pub fn is_blocked_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_blocked_v4(v4),
        IpAddr::V6(v6) => is_blocked_v6(v6),
    }
}

fn is_blocked_v4(ip: Ipv4Addr) -> bool {
    let [a, b, ..] = ip.octets();
    a == 0 // 0.0.0.0/8, with the unspecified address
        || ip.is_loopback() // 127/8
        || ip.is_private() // 10/8, 172.16/12, 192.168/16
        || ip.is_link_local() // 169.254/16
        || (a == 100 && (b & 0xc0) == 64) // CGNAT 100.64/10
        || ip.is_multicast() // 224/4
        || a >= 240 // reserved 240/4 and broadcast
}

fn is_blocked_v6(ip: Ipv6Addr) -> bool {
    let seg = ip.segments();
    if let Some(v4) = embedded_v4(&ip) {
        return is_blocked_v4(v4);
    }
    ip.is_unspecified()
        || ip.is_loopback()
        || (seg[0] & 0xfe00) == 0xfc00 // unique-local fc00::/7
        || (seg[0] & 0xffc0) == 0xfe80 // link-local fe80::/10
        || (seg[0] & 0xffc0) == 0xfec0 // site-local fec0::/10
        || (seg[0] & 0xff00) == 0xff00 // multicast ff00::/8
}

/// The IPv4 address inside an IPv4-mapped (`::ffff:a.b.c.d`),
/// IPv4-compatible (`::a.b.c.d`) or NAT64 (`64:ff9b::a.b.c.d`) address.
fn embedded_v4(ip: &Ipv6Addr) -> Option<Ipv4Addr> {
    let seg = ip.segments();
    let tail = Ipv4Addr::new(
        (seg[6] >> 8) as u8,
        seg[6] as u8,
        (seg[7] >> 8) as u8,
        seg[7] as u8,
    );
    let mapped = seg[..5] == [0; 5] && seg[5] == 0xffff;
    let compatible = seg[..6] == [0; 6] && !ip.is_unspecified() && !ip.is_loopback();
    let nat64 = seg[..6] == [0x64, 0xff9b, 0, 0, 0, 0];
    (mapped || compatible || nat64).then_some(tail)
}

/// Check the host of a normalized upstream URL when it is an IP literal.
/// The DNS resolver is not called for an IP literal, so this is the only
/// check for it. Err: `BLOCKED_UPSTREAM`.
pub fn check_upstream_host(url: &str, allow_private: bool) -> Result<(), String> {
    if allow_private {
        return Ok(());
    }
    let u = reqwest::Url::parse(url).map_err(|_| BLOCKED_UPSTREAM.to_string())?;
    let host = u.host_str().unwrap_or("");
    let bare = host.trim_start_matches('[').trim_end_matches(']');
    match bare.parse::<IpAddr>() {
        Ok(ip) if is_blocked_ip(ip) => Err(BLOCKED_UPSTREAM.to_string()),
        _ => Ok(()),
    }
}

/// The error of a resolve that `GuardedResolver` refused.
#[derive(Debug)]
pub struct BlockedUpstream;

impl std::fmt::Display for BlockedUpstream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(BLOCKED_UPSTREAM)
    }
}

impl std::error::Error for BlockedUpstream {}

/// True when `e`, or an error in its source chain, is `BlockedUpstream`.
pub fn is_blocked_error(e: &(dyn std::error::Error + 'static)) -> bool {
    let mut cur: Option<&(dyn std::error::Error + 'static)> = Some(e);
    while let Some(err) = cur {
        if err.is::<BlockedUpstream>() {
            return true;
        }
        cur = err.source();
    }
    false
}

/// A host lookup: name to socket addresses (port 0 means the scheme port).
pub type Lookup =
    Arc<dyn Fn(String) -> BoxFuture<'static, io::Result<Vec<SocketAddr>>> + Send + Sync>;

/// The system lookup (getaddrinfo through tokio).
pub fn system_lookup() -> Lookup {
    Arc::new(|host: String| {
        Box::pin(async move { Ok(tokio::net::lookup_host((host.as_str(), 0)).await?.collect()) })
    })
}

/// A reqwest DNS resolver that refuses a name with a blocked address (S06).
/// reqwest connects only to the addresses that this resolver returns, so
/// the checked address is the address used: no DNS rebinding window.
pub struct GuardedResolver {
    lookup: Lookup,
    allow_private: bool,
}

impl GuardedResolver {
    pub fn new(lookup: Lookup, allow_private: bool) -> Self {
        Self {
            lookup,
            allow_private,
        }
    }
}

impl Resolve for GuardedResolver {
    fn resolve(&self, name: Name) -> Resolving {
        let lookup = self.lookup.clone();
        let allow_private = self.allow_private;
        let host = name.as_str().to_string();
        Box::pin(async move {
            let addrs = lookup(host).await?;
            // Refuse the name when any address is blocked. Dropping only
            // the bad ones would still let a mixed answer reach inside.
            if !allow_private && addrs.iter().any(|a| is_blocked_ip(a.ip())) {
                return Err(Box::new(BlockedUpstream) as Box<dyn std::error::Error + Send + Sync>);
            }
            Ok(Box::new(addrs.into_iter()) as Addrs)
        })
    }
}

/// Normalize an upstream URL. Only http and https. The path ends in
/// `/chat/completions`, appended when absent.
pub fn normalize_upstream(raw: &str) -> Result<String, String> {
    let mut u =
        reqwest::Url::parse(raw.trim()).map_err(|e| format!("invalid upstream URL: {e}"))?;
    if u.scheme() != "http" && u.scheme() != "https" {
        return Err("upstream scheme must be http or https".into());
    }
    if u.host_str().is_none_or(str::is_empty) {
        return Err("upstream URL has no host".into());
    }
    let path = u.path().trim_end_matches('/').to_string();
    if path.ends_with("/chat/completions") {
        u.set_path(&path);
    } else {
        u.set_path(&format!("{path}/chat/completions"));
    }
    Ok(u.to_string())
}

/// Tenant id: hex sha256(resolved upstream URL + "\n" + client Authorization).
pub fn tenant_id(upstream_url: &str, authorization: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(upstream_url.as_bytes());
    h.update(b"\n");
    h.update(authorization);
    hex::encode(h.finalize())
}

/// Key for the session map and the media cache, scoped by tenant.
pub fn scoped_key(tenant: &str, key: &str) -> String {
    format!("{tenant}:{key}")
}

/// Where and how to forward one request.
pub struct Target {
    pub url: String,
    pub tenant: String,
    pub headers: HeaderMap,
}

/// Resolve the upstream URL, the tenant and the upstream headers.
///
/// Only `authorization` and `content-type` go upstream, so `x-delta-*`
/// headers never do. `upstream_key` is used only when the client sends no
/// Authorization and no X-Delta-Upstream. Err is a message for 400 `bad_upstream`.
pub fn resolve_target(
    default_url: Option<&str>,
    upstream_key: Option<&str>,
    incoming: &HeaderMap,
) -> Result<Target, String> {
    let header_upstream = incoming.get(UPSTREAM_HEADER);
    let url = match header_upstream {
        Some(v) => {
            let raw = v
                .to_str()
                .map_err(|_| "X-Delta-Upstream is not valid text".to_string())?;
            normalize_upstream(raw)?
        }
        None => default_url
            .map(str::to_string)
            .ok_or_else(|| "no X-Delta-Upstream header and no default upstream".to_string())?,
    };
    let client_auth = incoming.get("authorization");
    let tenant = tenant_id(&url, client_auth.map(|v| v.as_bytes()).unwrap_or(b""));

    let mut headers = HeaderMap::new();
    if let Some(v) = client_auth {
        headers.insert("authorization", v.clone());
    } else if header_upstream.is_none() {
        if let Some(key) = upstream_key {
            if let Ok(v) = HeaderValue::from_str(&format!("Bearer {key}")) {
                headers.insert("authorization", v);
            }
        }
    }
    headers.insert("content-type", HeaderValue::from_static("application/json"));
    Ok(Target {
        url,
        tenant,
        headers,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ip(s: &str) -> IpAddr {
        s.parse().unwrap()
    }

    #[test]
    fn test_is_blocked_ip_classes() {
        let blocked = [
            "127.0.0.1",
            "127.255.0.9",
            "10.0.0.1",
            "172.16.0.1",
            "172.31.255.255",
            "192.168.1.10",
            "169.254.169.254",
            "100.64.0.1",
            "100.127.255.255",
            "0.0.0.0",
            "0.1.2.3",
            "224.0.0.1",
            "239.255.255.250",
            "255.255.255.255",
            "240.0.0.1",
            "::",
            "::1",
            "fc00::1",
            "fd12:3456::1",
            "fe80::1",
            "fec0::1",
            "ff02::1",
            "::ffff:127.0.0.1",
            "::ffff:10.1.2.3",
            "::ffff:169.254.169.254",
            "::127.0.0.1",
            "64:ff9b::a9fe:a9fe",
        ];
        for b in blocked {
            assert!(is_blocked_ip(ip(b)), "{b} must be blocked");
        }
        let allowed = [
            "1.1.1.1",
            "8.8.8.8",
            "93.184.216.34",
            "172.15.255.255",
            "172.32.0.1",
            "100.63.255.255",
            "100.128.0.1",
            "169.253.0.1",
            "2606:4700::1111",
            "2001:4860:4860::8888",
            "::ffff:8.8.8.8",
        ];
        for a in allowed {
            assert!(!is_blocked_ip(ip(a)), "{a} must be allowed");
        }
    }

    #[test]
    fn test_check_upstream_host_ip_literals() {
        let bad = [
            "http://127.0.0.1:8000/v1/chat/completions",
            "http://169.254.169.254/latest/chat/completions",
            "http://[::1]:8000/chat/completions",
            "http://[::ffff:127.0.0.1]/chat/completions",
            "http://[fd00::1]/chat/completions",
            "http://0.0.0.0/chat/completions",
        ];
        for u in bad {
            let url = normalize_upstream(u).unwrap();
            assert!(check_upstream_host(&url, false).is_err(), "{u}");
            assert!(check_upstream_host(&url, true).is_ok(), "opt-in: {u}");
        }
        // A decimal IPv4 host normalizes to the dotted form, then is checked.
        let url = normalize_upstream("http://2130706433/v1").unwrap();
        assert!(check_upstream_host(&url, false).is_err(), "{url}");
        for u in [
            "https://api.example.com/v1",
            "https://8.8.8.8/v1",
            "http://[2606:4700::1111]/v1",
        ] {
            let url = normalize_upstream(u).unwrap();
            assert!(check_upstream_host(&url, false).is_ok(), "{u}");
        }
        // The error text is generic: no address.
        let e = check_upstream_host("http://10.0.0.1/chat/completions", false).unwrap_err();
        assert!(!e.contains("10.0.0.1"), "{e}");
    }

    #[test]
    fn test_normalize_upstream() {
        let n = |s: &str| normalize_upstream(s);
        assert_eq!(
            n("https://api.openai.com/v1").unwrap(),
            "https://api.openai.com/v1/chat/completions"
        );
        assert_eq!(
            n("https://api.openai.com/v1/").unwrap(),
            "https://api.openai.com/v1/chat/completions"
        );
        assert_eq!(
            n("https://api.openai.com/v1/chat/completions").unwrap(),
            "https://api.openai.com/v1/chat/completions"
        );
        assert_eq!(
            n("http://127.0.0.1:9/v1/chat/completions/").unwrap(),
            "http://127.0.0.1:9/v1/chat/completions"
        );
        assert_eq!(
            n("https://h.example").unwrap(),
            "https://h.example/chat/completions"
        );
        assert!(n("ftp://h.example/v1").is_err());
        assert!(n("file:///etc/passwd").is_err());
        assert!(n("not a url").is_err());
    }

    #[test]
    fn test_resolve_target_auth_rules() {
        let mut h = HeaderMap::new();
        // Default upstream, no client auth: upstream_key is used.
        let t = resolve_target(Some("http://d/v1/chat/completions"), Some("uk"), &h).unwrap();
        assert_eq!(t.headers.get("authorization").unwrap(), "Bearer uk");
        // Client auth wins.
        h.insert("authorization", HeaderValue::from_static("Bearer c"));
        let t = resolve_target(Some("http://d/v1/chat/completions"), Some("uk"), &h).unwrap();
        assert_eq!(t.headers.get("authorization").unwrap(), "Bearer c");
        // X-Delta-Upstream with no client auth: no upstream_key.
        let mut h = HeaderMap::new();
        h.insert(
            UPSTREAM_HEADER,
            HeaderValue::from_static("https://other/v1"),
        );
        let t = resolve_target(None, Some("uk"), &h).unwrap();
        assert!(t.headers.get("authorization").is_none());
        assert_eq!(t.url, "https://other/v1/chat/completions");
        // Neither header nor default.
        assert!(resolve_target(None, None, &HeaderMap::new()).is_err());
        // Different auth: different tenant.
        let mut a = HeaderMap::new();
        a.insert("authorization", HeaderValue::from_static("Bearer a"));
        let mut b = HeaderMap::new();
        b.insert("authorization", HeaderValue::from_static("Bearer b"));
        let ta = resolve_target(Some("http://d/chat/completions"), None, &a).unwrap();
        let tb = resolve_target(Some("http://d/chat/completions"), None, &b).unwrap();
        assert_ne!(ta.tenant, tb.tenant);
    }
}
