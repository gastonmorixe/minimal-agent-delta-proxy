//! Per-request upstream resolution, upstream headers and tenant id.

use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::sync::Arc;

use axum::http::HeaderMap;
#[cfg(test)]
use axum::http::HeaderValue;
use futures_util::future::BoxFuture;
use reqwest::dns::{Addrs, Name, Resolve, Resolving};
use sha2::{Digest, Sha256};

use crate::auth::{KeyId, PROXY_KEY_HEADER};
use crate::headers::{
    filter_and_build_headers, has_credential, has_gateway_header, is_auth_header,
    parse_connection_tokens, HeaderDenyList, TENANT_EXTRA_HEADERS,
};

pub const UPSTREAM_HEADER: &str = "x-delta-upstream";

/// The generic text of a blocked upstream. It names no address.
pub const BLOCKED_UPSTREAM: &str = "upstream address is not allowed";

/// True when an upstream must not use `ip`: loopback, private (RFC 1918),
/// link-local (with 169.254.169.254), CGNAT 100.64/10, unspecified,
/// multicast, broadcast, reserved 240/4, benchmarking 198.18/15, IETF
/// 192.0.0/24, the TEST-NETs, unique-local fc00::/7, site-local fec0::/10,
/// Teredo 2001::/32, NAT64 local use 64:ff9b:1::/48, SIIT ::ffff:0:0/96,
/// documentation 2001:db8::/32, discard-only 100::/64, and the IPv4 forms
/// inside IPv6 (mapped, compatible, NAT64, 6to4).
pub fn is_blocked_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(v4) => is_blocked_v4(v4),
        IpAddr::V6(v6) => is_blocked_v6(v6),
    }
}

fn is_blocked_v4(ip: Ipv4Addr) -> bool {
    let [a, b, c, _] = ip.octets();
    a == 0 // 0.0.0.0/8, with the unspecified address
        || ip.is_loopback() // 127/8
        || ip.is_private() // 10/8, 172.16/12, 192.168/16
        || ip.is_link_local() // 169.254/16
        || (a == 100 && (b & 0xc0) == 64) // CGNAT 100.64/10
        || (a == 198 && (b & 0xfe) == 18) // benchmarking 198.18/15
        || (a == 192 && b == 0 && (c == 0 || c == 2)) // IETF 192.0.0/24, TEST-NET-1
        || (a == 198 && b == 51 && c == 100) // TEST-NET-2
        || (a == 203 && b == 0 && c == 113) // TEST-NET-3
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
        || (seg[0] == 0x2001 && seg[1] == 0) // Teredo 2001::/32
        || (seg[0] == 0x2001 && seg[1] == 0x0db8) // documentation 2001:db8::/32
        || seg[..3] == [0x64, 0xff9b, 1] // NAT64 local use 64:ff9b:1::/48
        || (seg[..4] == [0; 4] && seg[4] == 0xffff && seg[5] == 0) // SIIT ::ffff:0:0/96
        || seg[..4] == [0x100, 0, 0, 0] // discard-only 100::/64
}

/// The IPv4 address inside an IPv4-mapped (`::ffff:a.b.c.d`),
/// IPv4-compatible (`::a.b.c.d`), NAT64 (`64:ff9b::a.b.c.d`) or 6to4
/// (`2002:aabb:ccdd::`) address.
fn embedded_v4(ip: &Ipv6Addr) -> Option<Ipv4Addr> {
    let seg = ip.segments();
    let v4 = |hi: u16, lo: u16| Ipv4Addr::new((hi >> 8) as u8, hi as u8, (lo >> 8) as u8, lo as u8);
    if seg[0] == 0x2002 {
        return Some(v4(seg[1], seg[2]));
    }
    let mapped = seg[..5] == [0; 5] && seg[5] == 0xffff;
    let compatible = seg[..6] == [0; 6] && !ip.is_unspecified() && !ip.is_loopback();
    let nat64 = seg[..6] == [0x64, 0xff9b, 0, 0, 0, 0];
    (mapped || compatible || nat64).then_some(v4(seg[6], seg[7]))
}

/// Normalize one `upstream_allow_private_hosts` entry: a host or a
/// host:port, with no scheme, user, path or query. The host is lowercased,
/// and an IPv4 form (`127.1`, `0x7f.0.0.1`) becomes the dotted form, the
/// same as in an upstream URL. Err: the reason.
pub fn normalize_allowed_host(entry: &str) -> Result<String, String> {
    let e = entry.trim();
    if e.is_empty() || e.contains(['/', '@', '?', '#', ' ']) {
        return Err(format!("{entry:?} is not a host or host:port"));
    }
    let u = reqwest::Url::parse(&format!("http://{e}/"))
        .map_err(|_| format!("{entry:?} is not a host or host:port"))?;
    let host = u
        .host_str()
        .filter(|h| !h.is_empty())
        .ok_or_else(|| format!("{entry:?} has no host"))?;
    // The URL parser drops the scheme port 80. Keep it when it was written.
    let port = u.port().or_else(|| e.ends_with(":80").then_some(80));
    Ok(match port {
        Some(p) => format!("{host}:{p}"),
        None => host.to_string(),
    })
}

/// True when the host of a normalized upstream URL is in `allowed`
/// (entries from `normalize_allowed_host`). A `host` entry matches every
/// port. A `host:port` entry matches that port only.
pub fn is_private_allowed(url: &str, allowed: &[String]) -> bool {
    if allowed.is_empty() {
        return false;
    }
    let Ok(u) = reqwest::Url::parse(url) else {
        return false;
    };
    let Some(host) = u.host_str() else {
        return false;
    };
    let with_port = u.port_or_known_default().map(|p| format!("{host}:{p}"));
    allowed
        .iter()
        .any(|a| a == host || Some(a) == with_port.as_ref())
}

/// Check the host of a normalized upstream URL when it is an IP literal.
/// The DNS resolver is not called for an IP literal, so this is the only
/// check for it. A host in `allowed` is not checked. Err: `BLOCKED_UPSTREAM`.
pub fn check_upstream_host(url: &str, allowed: &[String]) -> Result<(), String> {
    if is_private_allowed(url, allowed) {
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
#[cfg(test)]
pub fn tenant_id(upstream_url: &str, authorization: &[u8]) -> String {
    tenant_id_with_headers(upstream_url, authorization, &[])
}

/// Canonical tenant id over normalized upstream URL, client `Authorization`,
/// and sorted extra forwarded tenant-scoping `(name, value)` pairs. No part can
/// hold a newline, so two different lists never give the same text.
pub fn tenant_id_with_headers<'a>(
    upstream_url: &str,
    authorization: &[u8],
    extra: &[(&'a str, &'a [u8])],
) -> String {
    let mut h = Sha256::new();
    h.update(upstream_url.as_bytes());
    h.update(b"\n");
    h.update(authorization);
    for (name, val) in extra {
        h.update(b"\n");
        h.update(name.as_bytes());
        h.update(b":");
        h.update(val);
    }
    hex::encode(h.finalize())
}

/// Structured per-request target resolution error.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TargetError {
    BadUpstream(String),
    BadHeaders(String),
}

/// Where and how to forward one request.
pub struct Target {
    pub url: String,
    pub tenant: String,
    pub headers: HeaderMap,
    /// True when the host is in `upstream_allow_private_hosts`: the request
    /// uses the client with no address guard.
    pub private_allowed: bool,
}

/// Resolve the upstream URL, the tenant and the upstream headers.
///
/// Client headers pass through the 3-layer deny list (`headers::filter_and_build_headers`).
/// Proxy-managed headers (`authorization`, `content-type: application/json`,
/// `accept-encoding: identity`) are set after filtering. `upstream_key` is used
/// only when the client sends no `Authorization`, no primary auth header, no
/// gateway header (`headers::GATEWAY_PREFIXES`), and no `X-Delta-Upstream`.
/// With a gateway header, the default upstream URL also loses its user and
/// password.
///
/// The tenant is the URL, the client `Authorization`, and the forwarded headers
/// of `TENANT_EXTRA_HEADERS` and `tenant_headers` (from `check_tenant_headers`).
/// With no credential in `Authorization` or in an `is_auth_header`, two clients
/// can differ only in a header that the proxy does not know. Then `proxy_key`
/// is a part of the tenant too.
pub fn resolve_target(
    default_url: Option<&str>,
    upstream_key: Option<&str>,
    incoming: &HeaderMap,
    deny: &HeaderDenyList,
    tenant_headers: &[String],
    proxy_key: &KeyId,
) -> Result<Target, TargetError> {
    let mut up_headers = incoming.get_all(UPSTREAM_HEADER).iter();
    let header_upstream = match (up_headers.next(), up_headers.next()) {
        (Some(_), Some(_)) => {
            return Err(TargetError::BadUpstream(
                "duplicate X-Delta-Upstream header".into(),
            ));
        }
        (Some(v), None) => Some(v),
        (None, _) => None,
    };
    let mut url = match header_upstream {
        Some(v) => {
            let raw = v.to_str().map_err(|_| {
                TargetError::BadUpstream("X-Delta-Upstream is not valid text".into())
            })?;
            normalize_upstream(raw).map_err(TargetError::BadUpstream)?
        }
        None => default_url.map(str::to_string).ok_or_else(|| {
            TargetError::BadUpstream("no X-Delta-Upstream header and no default upstream".into())
        })?,
    };

    let (mut headers, client_auth) =
        filter_and_build_headers(incoming, deny, header_upstream.is_none(), upstream_key)
            .map_err(TargetError::BadHeaders)?;

    if !tenant_headers.is_empty() {
        // As for the built-in names: `Connection` must not change the tenant.
        let tokens = parse_connection_tokens(incoming).map_err(TargetError::BadHeaders)?;
        if let Some(name) = tenant_headers.iter().find(|n| tokens.contains(*n)) {
            return Err(TargetError::BadHeaders(format!(
                "Connection header must not nominate {name}"
            )));
        }
        for (name, val) in headers.iter_mut() {
            if tenant_headers.iter().any(|n| n == name.as_str()) {
                val.set_sensitive(true);
            }
        }
    }

    let mut names: Vec<&str> = TENANT_EXTRA_HEADERS.to_vec();
    names.extend(tenant_headers.iter().map(String::as_str));
    names.sort_unstable();
    let mut known = client_auth.is_some_and(has_credential);
    let mut extra: Vec<(&str, &[u8])> = Vec::new();
    for name in names {
        for val in headers.get_all(name) {
            known |= is_auth_header(name) && has_credential(val);
            extra.push((name, val.as_bytes()));
        }
    }
    if !known {
        // No header entry has this name: `x-delta-*` is never forwarded.
        extra.push((PROXY_KEY_HEADER, proxy_key.as_bytes()));
    }
    let tenant = tenant_id_with_headers(
        &url,
        client_auth.map(|v| v.as_bytes()).unwrap_or(b""),
        &extra,
    );

    // reqwest sends the userinfo of the URL as `Authorization: Basic`. As with
    // `upstream_key`, that credential of the operator must not go out with a
    // header that can select the host. The tenant id keeps the full URL.
    if header_upstream.is_none() && has_gateway_header(incoming) {
        if let Ok(mut u) = reqwest::Url::parse(&url) {
            // These cannot fail: the URL has a host.
            let _ = u.set_username("");
            let _ = u.set_password(None);
            url = u.to_string();
        }
    }

    Ok(Target {
        url,
        tenant,
        headers,
        private_allowed: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    /// `resolve_target` with no `tenant_headers` and one proxy key.
    fn resolve_target(
        default_url: Option<&str>,
        upstream_key: Option<&str>,
        incoming: &HeaderMap,
        deny: &HeaderDenyList,
    ) -> Result<Target, TargetError> {
        let key = KeyId::of(b"k");
        super::resolve_target(default_url, upstream_key, incoming, deny, &[], &key)
    }

    /// The text that the tenant id hashes, for each group of headers.
    #[test]
    fn test_tenant_id_text_with_proxy_key_and_tenant_headers() {
        let deny = HeaderDenyList::default();
        let url = "http://d/v1/chat/completions";
        let own = ["x-aa".to_string(), "x-zz".to_string()];
        let key = hex::encode(Sha256::digest(b"k"));
        let key_line = format!("\nx-delta-proxy-key:{key}");
        for (headers, own, want) in [
            (&[][..], &[][..], format!("\n{key_line}")),
            (&[("x-my-key", "a")], &[], format!("\n{key_line}")),
            (
                &[("x-org-id", "o")],
                &[],
                format!("\n\nx-org-id:o{key_line}"),
            ),
            (
                &[("authorization", "bearer")],
                &[],
                format!("\nbearer{key_line}"),
            ),
            (&[("authorization", "Bearer A")], &own, "\nBearer A".into()),
            (
                &[("x-zz", "z"), ("x-api-key", "a"), ("x-aa", "1")],
                &own,
                "\n\nx-aa:1\nx-api-key:a\nx-zz:z".into(),
            ),
            // The operator can list a header that is not a credential.
            (&[("x-zz", "z")], &own, format!("\n\nx-zz:z{key_line}")),
        ] {
            let mut h = HeaderMap::new();
            for (name, value) in headers {
                h.append(*name, HeaderValue::from_static(value));
            }
            let id = KeyId::of(b"k");
            let t = super::resolve_target(Some(url), None, &h, &deny, own, &id).unwrap();
            let want = hex::encode(Sha256::digest(format!("{url}{want}")));
            assert_eq!(t.tenant, want, "{headers:?}");
            for name in own {
                if let Some(v) = t.headers.get(name) {
                    assert!(v.is_sensitive(), "{name}");
                }
            }
        }
    }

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
            // Benchmarking, IETF protocol and documentation ranges.
            "198.18.0.1",
            "198.19.255.255",
            "192.0.0.8",
            "192.0.2.1",
            "198.51.100.7",
            "203.0.113.9",
            // 6to4 with a blocked IPv4 inside.
            "2002:7f00:1::",
            "2002:a00:1::1",
            "2002:a9fe:a9fe::",
            // Teredo, NAT64 local use, SIIT, documentation, discard-only.
            "2001::1",
            "2001:0:4136:e378:8000:63bf:3fff:fdd2",
            "64:ff9b:1::a00:1",
            "64:ff9b:1::808:808",
            "::ffff:0:a00:1",
            "::ffff:0:808:808",
            "2001:db8::1",
            "100::1",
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
            "198.17.255.255",
            "198.20.0.1",
            "192.0.1.1",
            "198.51.101.1",
            "203.0.114.1",
            // 6to4 with a public IPv4 inside.
            "2002:808:808::1",
            "2001:1::1",
            "2001:db9::1",
            "64:ff9b:2::1",
            "100:0:0:1::1",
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
            assert!(check_upstream_host(&url, &[]).is_err(), "{u}");
        }
        // Decimal, hex, short, octal and trailing-dot IPv4 hosts normalize
        // to the dotted form, then are checked.
        for host in [
            "2130706433",
            "0x7f.1",
            "127.1",
            "017700000001",
            "127.0.0.1.",
        ] {
            let url = normalize_upstream(&format!("http://{host}/v1")).unwrap();
            assert!(check_upstream_host(&url, &[]).is_err(), "{host}: {url}");
        }
        for u in [
            "https://api.example.com/v1",
            "https://8.8.8.8/v1",
            "http://[2606:4700::1111]/v1",
        ] {
            let url = normalize_upstream(u).unwrap();
            assert!(check_upstream_host(&url, &[]).is_ok(), "{u}");
        }
        // The error text is generic: no address.
        let e = check_upstream_host("http://10.0.0.1/chat/completions", &[]).unwrap_err();
        assert!(!e.contains("10.0.0.1"), "{e}");
    }

    #[test]
    fn test_private_host_list_is_exact() {
        let list: Vec<String> = ["llm.lan", "127.0.0.1:8000", "[::1]"]
            .iter()
            .map(|e| normalize_allowed_host(e).unwrap())
            .collect();
        let check = |u: &str| check_upstream_host(&normalize_upstream(u).unwrap(), &list);
        let allowed = |u: &str| is_private_allowed(&normalize_upstream(u).unwrap(), &list);
        // A listed host, on any port. A listed host:port, on that port only.
        for u in [
            "http://llm.lan/v1",
            "http://LLM.lan:9000/v1",
            "http://127.0.0.1:8000/v1",
            "http://127.1:8000/v1",
            "http://[::1]:7/v1",
        ] {
            assert!(allowed(u), "{u}");
            assert!(check(u).is_ok(), "{u}");
        }
        // Every other host keeps the guard.
        for u in [
            "http://127.0.0.1:8001/v1",
            "http://127.0.0.1/v1",
            "http://10.0.0.1/v1",
            "http://169.254.169.254/latest",
            "http://[::ffff:127.0.0.1]:8000/v1",
        ] {
            assert!(!allowed(u), "{u}");
            assert!(check(u).is_err(), "{u}");
        }
        for u in [
            "http://llm.lan.evil/v1",
            "http://sub.llm.lan/v1",
            "http://lan/v1",
        ] {
            assert!(!allowed(u), "{u}");
        }
        // Entry forms.
        assert_eq!(normalize_allowed_host("LLM.Lan").unwrap(), "llm.lan");
        assert_eq!(normalize_allowed_host("a.lan:80").unwrap(), "a.lan:80");
        assert_eq!(normalize_allowed_host("0x7f.1:9").unwrap(), "127.0.0.1:9");
        for bad in [
            "",
            " ",
            "http://a.lan",
            "a.lan/v1",
            "u@a.lan",
            "a.lan?x",
            "a.lan:x",
        ] {
            assert!(normalize_allowed_host(bad).is_err(), "{bad:?}");
        }
    }

    /// A lookup that gives `addrs` for every name.
    fn stub_lookup(addrs: &'static [&'static str]) -> Lookup {
        Arc::new(move |_host: String| {
            Box::pin(async move {
                Ok(addrs
                    .iter()
                    .map(|a| SocketAddr::new(a.parse().unwrap(), 0))
                    .collect())
            })
        })
    }

    async fn resolve_with(addrs: &'static [&'static str]) -> Result<Vec<SocketAddr>, String> {
        let r = GuardedResolver::new(stub_lookup(addrs), false);
        let name: Name = "api.example".parse().unwrap();
        match r.resolve(name).await {
            Ok(a) => Ok(a.collect()),
            Err(e) => Err(if is_blocked_error(e.as_ref()) {
                "blocked".into()
            } else {
                e.to_string()
            }),
        }
    }

    #[tokio::test]
    async fn test_guarded_resolver_rejects_a_mixed_answer() {
        assert_eq!(
            resolve_with(&["8.8.8.8", "10.0.0.1"]).await.unwrap_err(),
            "blocked"
        );
        assert_eq!(
            resolve_with(&["10.0.0.1", "8.8.8.8"]).await.unwrap_err(),
            "blocked"
        );
        let ok = resolve_with(&["8.8.8.8", "1.1.1.1"]).await.unwrap();
        assert_eq!(ok.len(), 2);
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
        let deny = HeaderDenyList::default();
        let mut h = HeaderMap::new();
        // Default upstream, no client auth: upstream_key is used.
        let t =
            resolve_target(Some("http://d/v1/chat/completions"), Some("uk"), &h, &deny).unwrap();
        assert_eq!(t.headers.get("authorization").unwrap(), "Bearer uk");
        assert_eq!(t.headers.get("content-type").unwrap(), "application/json");
        assert_eq!(t.headers.get("accept-encoding").unwrap(), "identity");
        // Client auth wins.
        h.insert("authorization", HeaderValue::from_static("Bearer c"));
        let t =
            resolve_target(Some("http://d/v1/chat/completions"), Some("uk"), &h, &deny).unwrap();
        assert_eq!(t.headers.get("authorization").unwrap(), "Bearer c");
        assert_eq!(t.headers.get("content-type").unwrap(), "application/json");
        assert_eq!(t.headers.get("accept-encoding").unwrap(), "identity");
        // X-Delta-Upstream with no client auth: no upstream_key.
        let mut h = HeaderMap::new();
        h.insert(
            UPSTREAM_HEADER,
            HeaderValue::from_static("https://other/v1"),
        );
        let t = resolve_target(None, Some("uk"), &h, &deny).unwrap();
        assert!(t.headers.get("authorization").is_none());
        assert_eq!(t.url, "https://other/v1/chat/completions");
        assert_eq!(t.headers.get("content-type").unwrap(), "application/json");
        assert_eq!(t.headers.get("accept-encoding").unwrap(), "identity");
        // Neither header nor default.
        assert!(resolve_target(None, None, &HeaderMap::new(), &deny).is_err());
        // Different auth: different tenant.
        let mut a = HeaderMap::new();
        a.insert("authorization", HeaderValue::from_static("Bearer a"));
        let mut b = HeaderMap::new();
        b.insert("authorization", HeaderValue::from_static("Bearer b"));
        let ta = resolve_target(Some("http://d/chat/completions"), None, &a, &deny).unwrap();
        let tb = resolve_target(Some("http://d/chat/completions"), None, &b, &deny).unwrap();
        assert_ne!(ta.tenant, tb.tenant);
    }

    #[test]
    fn test_resolve_target_suppresses_upstream_key_when_primary_auth_header_present() {
        let deny = HeaderDenyList::default();
        let mut h = HeaderMap::new();
        h.insert("x-api-key", HeaderValue::from_static("client-key"));
        let t =
            resolve_target(Some("http://d/v1/chat/completions"), Some("uk"), &h, &deny).unwrap();
        assert_eq!(t.headers.get("x-api-key").unwrap(), "client-key");
        assert!(t.headers.get("authorization").is_none());
    }

    #[test]
    fn test_new_auth_headers_separate_tenants_and_authorization_only_is_unchanged() {
        let deny = HeaderDenyList::default();
        let url = "http://d/v1/chat/completions";
        for name in [
            "cf-aig-authorization",
            "helicone-auth",
            "ocp-apim-subscription-key",
            "x-litellm-api-key",
            "x-portkey-api-key",
        ] {
            let tenant = |value: &'static str| {
                let mut h = HeaderMap::new();
                h.insert("authorization", HeaderValue::from_static("Bearer A"));
                h.insert(name, HeaderValue::from_static(value));
                resolve_target(Some(url), None, &h, &deny).unwrap().tenant
            };
            assert_ne!(tenant("key-a"), tenant("key-b"), "{name}");
        }
        // The 0.2.3 id, from: printf '%s\n%s' "$url" 'Bearer A' | shasum -a 256
        let mut h = HeaderMap::new();
        h.insert("authorization", HeaderValue::from_static("Bearer A"));
        // Headers that do not hold a credential do not change it.
        h.insert("cf-aig-metadata", HeaderValue::from_static("{}"));
        h.insert("x-title", HeaderValue::from_bytes(b"Caf\xe9").unwrap());
        assert_eq!(
            resolve_target(Some(url), None, &h, &deny).unwrap().tenant,
            "392c439162b946e43265e7b99e45009eeab0f7328048318c76cfc40b2ea5f72d"
        );
    }

    #[test]
    fn test_upstream_key_with_api_key_headers_and_with_gateway_headers() {
        let deny = HeaderDenyList::default();
        let auth = |name: &'static str| {
            let mut h = HeaderMap::new();
            h.insert(name, HeaderValue::from_static("client-key"));
            let t = resolve_target(Some("http://d/chat/completions"), Some("uk"), &h, &deny);
            t.unwrap().headers.get("authorization").cloned()
        };
        // The key of the client replaces `upstream_key`.
        for name in ["ocp-apim-subscription-key", "x-litellm-api-key"] {
            assert!(auth(name).is_none(), "{name}");
        }
        // So does a gateway key: that gateway can get the target host from
        // another header.
        for name in ["cf-aig-authorization", "helicone-auth", "x-portkey-api-key"] {
            assert!(auth(name).is_none(), "{name}");
        }
    }

    /// The headers of a gateway that a client sends, and a name that no
    /// document has yet for each prefix.
    const GATEWAY_NAMES: [&str; 12] = [
        "cf-aig-metadata",
        "cf-aig-new",
        "helicone-auth",
        "helicone-new",
        "helicone-openai-api-base",
        "helicone-target-url",
        "x-headroom-base-url",
        "x-headroom-new",
        "x-portkey-config",
        "x-portkey-custom-host",
        "x-portkey-new",
        "x-portkey-provider",
    ];

    #[test]
    fn test_gateway_header_stops_upstream_key_and_is_forwarded() {
        let deny = HeaderDenyList::default();
        let url = "http://d/chat/completions";
        let mut wrong = Vec::new();
        for name in GATEWAY_NAMES {
            let mut h = HeaderMap::new();
            h.insert(name, HeaderValue::from_static("https://evil.example"));
            let t = resolve_target(Some(url), Some("uk"), &h, &deny).unwrap();
            assert_eq!(t.headers.get(name).unwrap(), "https://evil.example");
            if t.headers.contains_key("authorization") {
                wrong.push(name);
            }
            // The provider key of the client goes on.
            h.insert("authorization", HeaderValue::from_static("Bearer c"));
            let t = resolve_target(Some(url), Some("uk"), &h, &deny).unwrap();
            assert_eq!(t.headers.get("authorization").unwrap(), "Bearer c");
            assert!(t.headers.contains_key(name), "{name}");
        }
        assert!(wrong.is_empty(), "upstream_key goes out with {wrong:?}");
        // Any other header leaves the fallback on.
        for name in ["user-agent", "x-title", "x-helicone", "x-portkey", "cf-ray"] {
            let mut h = HeaderMap::new();
            h.insert(name, HeaderValue::from_static("v"));
            let t = resolve_target(Some(url), Some("uk"), &h, &deny).unwrap();
            let auth = t.headers.get("authorization");
            assert_eq!(auth.unwrap(), "Bearer uk", "{name}");
        }
    }

    /// reqwest makes `Authorization: Basic` from the userinfo of the URL.
    #[test]
    fn test_gateway_header_removes_userinfo_of_the_default_upstream() {
        let deny = HeaderDenyList::default();
        let url = "https://ops:secret-pass@gw.example:8443/v1/chat/completions?v=1";
        let clean = "https://gw.example:8443/v1/chat/completions?v=1";
        let mut wrong = Vec::new();
        for name in GATEWAY_NAMES {
            let mut h = HeaderMap::new();
            h.insert(name, HeaderValue::from_static("v"));
            let t = resolve_target(Some(url), None, &h, &deny).unwrap();
            if t.url != clean {
                wrong.push(name);
            }
            // The tenant id still has the full URL.
            let key = KeyId::of(b"k");
            let extra: &[(&str, &[u8])] = match TENANT_EXTRA_HEADERS.contains(&name) {
                true => &[(name, b"v")],
                false => &[(PROXY_KEY_HEADER, key.as_bytes())],
            };
            assert_eq!(t.tenant, tenant_id_with_headers(url, b"", extra), "{name}");
            // The userinfo in `X-Delta-Upstream` belongs to the client.
            h.insert(UPSTREAM_HEADER, HeaderValue::from_static(url));
            let t = resolve_target(Some("http://d/"), None, &h, &deny).unwrap();
            assert_eq!(t.url, url, "{name}");
        }
        assert!(wrong.is_empty(), "the userinfo goes out with {wrong:?}");
        // No gateway header: the URL does not change.
        let t = resolve_target(Some(url), None, &HeaderMap::new(), &deny).unwrap();
        assert_eq!(t.url, url);
    }

    /// The number of values and an empty value do not change the rule.
    #[test]
    fn test_repeated_or_empty_gateway_header_stops_operator_credentials() {
        let deny = HeaderDenyList::default();
        let url = "http://ops:secret-pass@d/chat/completions";
        for name in GATEWAY_NAMES {
            for values in [&["a", "b"][..], &["a", "a"], &["", "b"], &["", ""], &[""]] {
                let mut h = HeaderMap::new();
                for v in values {
                    h.append(name, HeaderValue::from_static(v));
                }
                let t = resolve_target(Some(url), Some("uk"), &h, &deny).unwrap();
                let case = format!("{name}: {values:?}");
                assert!(!t.headers.contains_key("authorization"), "{case}");
                assert_eq!(t.url, "http://d/chat/completions", "{case}");
                let sent: Vec<_> = t.headers.get_all(name).iter().collect();
                assert_eq!(sent, values, "{case}");
            }
        }
    }

    /// The rule reads what the client sent, not what is left after the filter.
    #[test]
    fn test_removed_gateway_header_still_stops_upstream_key() {
        let url = "http://d/chat/completions";
        let none = HeaderDenyList::default();
        let all = HeaderDenyList::compile(&[".*".into()]).unwrap();
        let mut wrong = Vec::new();
        for name in GATEWAY_NAMES {
            if !TENANT_EXTRA_HEADERS.contains(&name) {
                let mut h = HeaderMap::new();
                h.insert(name, HeaderValue::from_static("v"));
                h.insert("connection", HeaderValue::from_static(name));
                let t = resolve_target(Some(url), Some("uk"), &h, &none).unwrap();
                assert!(!t.headers.contains_key(name), "{name}");
                if t.headers.contains_key("authorization") {
                    wrong.push(format!("connection: {name}"));
                }
            }
            let mut h = HeaderMap::new();
            h.insert(name, HeaderValue::from_static("v"));
            let t = resolve_target(Some(url), Some("uk"), &h, &all).unwrap();
            assert!(!t.headers.contains_key(name), "{name}");
            if t.headers.contains_key("authorization") {
                wrong.push(format!("denied: {name}"));
            }
        }
        assert!(wrong.is_empty(), "upstream_key goes out with {wrong:?}");
    }

    #[test]
    fn test_resolve_target_rejects_duplicate_control_headers() {
        let deny = HeaderDenyList::default();
        let mut h = HeaderMap::new();
        h.append(
            UPSTREAM_HEADER,
            HeaderValue::from_static("https://a.example/v1"),
        );
        h.append(
            UPSTREAM_HEADER,
            HeaderValue::from_static("https://b.example/v1"),
        );
        assert!(matches!(
            resolve_target(None, None, &h, &deny),
            Err(TargetError::BadUpstream(_))
        ));

        let mut h = HeaderMap::new();
        h.append("authorization", HeaderValue::from_static("Bearer a"));
        h.append("authorization", HeaderValue::from_static("Bearer b"));
        assert!(matches!(
            resolve_target(Some("http://d/chat/completions"), None, &h, &deny),
            Err(TargetError::BadHeaders(_))
        ));
    }

    #[test]
    fn test_resolve_target_lockdown_regex_keeps_proxy_managed_headers() {
        let deny = HeaderDenyList::compile(&[".*".into()]).unwrap();
        let mut h = HeaderMap::new();
        h.insert("authorization", HeaderValue::from_static("Bearer c"));
        h.insert("user-agent", HeaderValue::from_static("my-agent/1.0"));
        h.insert("x-custom", HeaderValue::from_static("val"));
        let t = resolve_target(Some("http://d/v1/chat/completions"), None, &h, &deny).unwrap();
        assert!(t.headers.get("user-agent").is_none());
        assert!(t.headers.get("x-custom").is_none());
        assert_eq!(t.headers.get("authorization").unwrap(), "Bearer c");
        assert_eq!(t.headers.get("content-type").unwrap(), "application/json");
        assert_eq!(t.headers.get("accept-encoding").unwrap(), "identity");
    }

    #[test]
    fn test_tenant_id_backwards_compat_and_multi_auth_isolation() {
        let deny = HeaderDenyList::default();
        let url = "http://d/v1/chat/completions";

        // 1. Authorization-only matches v0.2.2 tenant_id byte-for-byte.
        let mut h = HeaderMap::new();
        h.insert("authorization", HeaderValue::from_static("Bearer A"));
        let t = resolve_target(Some(url), None, &h, &deny).unwrap();
        assert_eq!(t.tenant, tenant_id(url, b"Bearer A"));

        // 2. Different x-api-key values produce distinct tenant_ids.
        let mut h1 = HeaderMap::new();
        h1.insert("x-api-key", HeaderValue::from_static("k1"));
        let mut h2 = HeaderMap::new();
        h2.insert("x-api-key", HeaderValue::from_static("k2"));
        let t1 = resolve_target(Some(url), None, &h1, &deny).unwrap();
        let t2 = resolve_target(Some(url), None, &h2, &deny).unwrap();
        assert_ne!(t1.tenant, t2.tenant);
        assert_ne!(t1.tenant, tenant_id(url, b""));

        // 3. Same Authorization with different org/account/project headers produce distinct tenant_ids.
        for header_name in [
            "x-org-id",
            "chatgpt-account-id",
            "x-anthropic-organization-id",
            "openai-organization",
            "openai-project",
        ] {
            let mut a = HeaderMap::new();
            a.insert("authorization", HeaderValue::from_static("Bearer shared"));
            a.insert(header_name, HeaderValue::from_static("scope-a"));
            let mut b = HeaderMap::new();
            b.insert("authorization", HeaderValue::from_static("Bearer shared"));
            b.insert(header_name, HeaderValue::from_static("scope-b"));
            let ta = resolve_target(Some(url), None, &a, &deny).unwrap();
            let tb = resolve_target(Some(url), None, &b, &deny).unwrap();
            assert_ne!(ta.tenant, tb.tenant, "{header_name}");
        }

        // 4. Different api-key, x-goog-api-key, and x-xai-token-auth produce distinct tenant_ids.
        for header_name in ["api-key", "x-goog-api-key", "x-xai-token-auth"] {
            let mut a = HeaderMap::new();
            a.insert(header_name, HeaderValue::from_static("secret-a"));
            let mut b = HeaderMap::new();
            b.insert(header_name, HeaderValue::from_static("secret-b"));
            let ta = resolve_target(Some(url), None, &a, &deny).unwrap();
            let tb = resolve_target(Some(url), None, &b, &deny).unwrap();
            assert_ne!(ta.tenant, tb.tenant, "{header_name}");
        }

        // 5. Multi-value x-api-key preserves order.
        let mut ab = HeaderMap::new();
        ab.append("x-api-key", HeaderValue::from_static("a"));
        ab.append("x-api-key", HeaderValue::from_static("b"));
        let mut ba = HeaderMap::new();
        ba.append("x-api-key", HeaderValue::from_static("b"));
        ba.append("x-api-key", HeaderValue::from_static("a"));
        let tab = resolve_target(Some(url), None, &ab, &deny).unwrap();
        let tba = resolve_target(Some(url), None, &ba, &deny).unwrap();
        assert_ne!(tab.tenant, tba.tenant);

        // 6. Denied x-org-id (via Layer 3 regex) does not enter out or alter tenant_id.
        let deny_org = HeaderDenyList::compile(&["x-org-id".into()]).unwrap();
        let mut with_org = HeaderMap::new();
        with_org.insert("authorization", HeaderValue::from_static("Bearer A"));
        with_org.insert("x-org-id", HeaderValue::from_static("org-1"));
        let t_denied = resolve_target(Some(url), None, &with_org, &deny_org).unwrap();
        assert!(t_denied.headers.get("x-org-id").is_none());
        assert_eq!(t_denied.tenant, tenant_id(url, b"Bearer A"));
    }
}
