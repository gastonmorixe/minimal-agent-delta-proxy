//! Per-request upstream resolution, upstream headers and tenant id.

use axum::http::{HeaderMap, HeaderValue};
use sha2::{Digest, Sha256};

pub const UPSTREAM_HEADER: &str = "x-delta-upstream";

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
