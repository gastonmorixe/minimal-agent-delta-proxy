//! 3-layer header deny list and safe multi-value header forwarding.

use std::collections::HashSet;

use axum::http::header::{ACCEPT_ENCODING, AUTHORIZATION, CONNECTION, CONTENT_TYPE};
use axum::http::{HeaderMap, HeaderName, HeaderValue};
use regex::bytes::{RegexBuilder, RegexSet, RegexSetBuilder};

/// Max patterns allowed in `header_deny_patterns`.
pub const MAX_DENY_PATTERNS: usize = 128;
/// Max byte length of one pattern string.
pub const MAX_DENY_PATTERN_BYTES: usize = 256;
/// Max sum of byte lengths across all patterns.
pub const MAX_DENY_TOTAL_BYTES: usize = 8_192;
/// Compiled regex size limit (1 MiB).
pub const REGEX_SIZE_LIMIT: usize = 1 << 20;
/// Compiled regex DFA size limit (1 MiB).
pub const REGEX_DFA_SIZE_LIMIT: usize = 1 << 20;
/// Regex syntax nesting depth limit.
pub const REGEX_NEST_LIMIT: u32 = 32;
/// Max total non-empty tokens parsed across all `Connection` headers.
pub const MAX_CONNECTION_TOKENS: usize = 64;
/// Max forwarded client header entries copied in Phase 2.
pub const MAX_FORWARDED_HEADERS: usize = 64;
/// Max bytes in one forwarded header value that is not an auth header.
pub const MAX_FORWARDED_HEADER_VALUE_BYTES: usize = 8_192;
/// Max bytes in the value of `authorization` or of an `is_auth_header`. A JWT
/// with many group claims can be larger than 8 KiB.
pub const MAX_AUTH_HEADER_VALUE_BYTES: usize = 32_768;
/// Max sum of `name.as_str().len() + value.len()` across forwarded client
/// headers: one auth header at its cap, and 32 KiB for the others.
/// `authorization` is not in this sum.
///
/// The HTTP server must accept more than that, or it refuses the request first.
/// hyper reads a request head of up to 417,792 bytes
/// (`DEFAULT_MAX_BUFFER_SIZE`) with up to 100 headers
/// (`DEFAULT_MAX_HEADERS`), and `axum::serve` keeps these defaults.
pub const MAX_FORWARDED_HEADERS_TOTAL_BYTES: usize = 65_536;

/// Non-Authorization primary credential headers (marked sensitive, redacted on errors,
/// suppress `upstream_key` fallback, and included in `tenant_id`).
pub const PRIMARY_AUTH_HEADERS: &[&str] = &[
    "api-key",
    // Azure API Management:
    // https://learn.microsoft.com/en-us/azure/api-management/api-management-subscriptions
    "ocp-apim-subscription-key",
    "x-api-key",
    "x-goog-api-key",
    // LiteLLM: https://docs.litellm.ai/docs/auth_overview
    "x-litellm-api-key",
    "x-xai-token-auth",
];

/// The header prefixes of the gateways that can take the target host from the
/// client. A client header with one of them stops the `upstream_key` fallback:
/// that key would go to a host that the client selects. These are prefixes, not
/// names, because a gateway can add a header.
///
/// - Helicone, `Helicone-Target-URL`:
///   https://docs.helicone.ai/helicone-headers/header-directory
/// - Portkey, `x-portkey-custom-host` and `x-portkey-config`:
///   https://portkey.ai/docs/product/ai-gateway/custom-hosts
/// - Headroom, `x-headroom-base-url`:
///   https://docs.headroomlabs.ai/docs/configuration
/// - Cloudflare AI Gateway has no such header now. It is here as a precaution:
///   https://developers.cloudflare.com/ai-gateway/glossary/
pub const GATEWAY_PREFIXES: &[&str] = &["cf-aig-", "helicone-", "x-headroom-", "x-portkey-"];

/// Credential headers of a gateway in front of a provider. They get the same
/// care as `PRIMARY_AUTH_HEADERS`. The provider key goes in `authorization`,
/// next to them.
pub const GATEWAY_AUTH_HEADERS: &[&str] = &[
    // https://developers.cloudflare.com/ai-gateway/configuration/authentication/
    "cf-aig-authorization",
    // https://docs.helicone.ai/helicone-headers/header-directory
    "helicone-auth",
    // https://portkey.ai/docs/api-reference/inference-api/headers
    "x-portkey-api-key",
];

/// All non-Authorization forwarded headers that scope upstream tenant isolation.
/// MUST stay sorted in ascending ASCII lexicographical order.
pub const TENANT_EXTRA_HEADERS: &[&str] = &[
    "api-key",
    "cf-aig-authorization",
    "chatgpt-account-id",
    "helicone-auth",
    "ocp-apim-subscription-key",
    "openai-organization",
    "openai-project",
    "x-anthropic-organization-id",
    "x-api-key",
    "x-goog-api-key",
    "x-litellm-api-key",
    "x-org-id",
    "x-portkey-api-key",
    "x-xai-token-auth",
];

/// True when `name` (lowercase ASCII) holds a credential and is not
/// `authorization`.
pub fn is_auth_header(name: &str) -> bool {
    PRIMARY_AUTH_HEADERS.contains(&name) || GATEWAY_AUTH_HEADERS.contains(&name)
}

/// Parts of a header name that show a credential.
const CREDENTIAL_NAME_PARTS: &[&str] =
    &["auth", "credential", "key", "password", "secret", "token"];

/// True when `name` (lowercase ASCII) holds a credential, or looks like it does.
/// A client can select the name of its auth header, so the lists above cannot
/// have each name. Use this only to hide a value: a false match then costs a
/// `[redacted]` in an error message.
pub fn is_credential_name(name: &str) -> bool {
    is_auth_header(name) || CREDENTIAL_NAME_PARTS.iter().any(|p| name.contains(p))
}

/// True when the value of an auth header can identify a client. A client with an
/// empty key sends an empty value, or a scheme with nothing after it.
pub fn has_credential(value: &HeaderValue) -> bool {
    let value = value.as_bytes().trim_ascii();
    let schemes: [&[u8]; 3] = [b"", b"basic", b"bearer"];
    !schemes.iter().any(|s| value.eq_ignore_ascii_case(s))
}

/// True when `headers` contains at least one primary non-Authorization auth header.
pub fn has_primary_auth_header(headers: &HeaderMap) -> bool {
    PRIMARY_AUTH_HEADERS
        .iter()
        .any(|name| headers.contains_key(*name))
}

/// True when `headers` has a header of a gateway (`GATEWAY_PREFIXES`).
pub fn has_gateway_header(headers: &HeaderMap) -> bool {
    headers.keys().any(|name| {
        GATEWAY_PREFIXES
            .iter()
            .any(|p| name.as_str().starts_with(p))
    })
}

/// Layer 1: immutable built-in safety deny list (hop-by-hop, framing, routing,
/// compression, HTTP/2 pseudo-headers, and proxy-internal control headers).
pub fn is_builtin_safety_denied(name: &str) -> bool {
    if name.starts_with(':') || name.starts_with("x-delta-") || name.starts_with("x-proxy-") {
        return true;
    }
    matches!(
        name,
        "connection"
            | "keep-alive"
            | "proxy-connection"
            | "proxy-authenticate"
            | "proxy-authorization"
            | "proxy-authentication-info"
            | "te"
            | "trailer"
            | "transfer-encoding"
            | "upgrade"
            | "close"
            | "host"
            | "content-length"
            | "expect"
            | "content-encoding"
            | "accept-encoding"
            | "content-type"
    )
}

/// Layer 2: default privacy and topology deny list (always enabled).
///
/// The Cloudflare edge adds `cf-*` headers. But a client sends `cf-aig-*` to
/// Cloudflare AI Gateway, so these are forwarded:
/// https://developers.cloudflare.com/ai-gateway/glossary/
///
/// Tailscale Serve adds `tailscale-*`, for example the login name of the user:
/// https://tailscale.com/docs/features/tailscale-serve
pub fn is_builtin_privacy_denied(name: &str) -> bool {
    if name.starts_with("x-forwarded-")
        || (name.starts_with("cf-") && !name.starts_with("cf-aig-"))
        || name.starts_with("cdn-")
        || name.starts_with("tailscale-")
        || name.starts_with("x-envoy-")
        || name.starts_with("sec-fetch-")
        || name.starts_with("sec-ch-ua")
    {
        return true;
    }
    matches!(
        name,
        "forwarded"
            | "via"
            | "x-real-ip"
            | "x-client-ip"
            | "true-client-ip"
            | "fastly-client-ip"
            | "cookie"
            | "origin"
            | "referer"
    )
}

/// The reason of a regex error in one line, without the pattern text: the
/// full `Display` of a syntax error quotes the pattern.
fn regex_reason(e: &regex::Error) -> String {
    let text = e.to_string();
    text.rsplit("error: ").next().unwrap_or(&text).to_string()
}

/// Compile `pattern` alone, with the limits and flags of the deny list.
fn check_pattern(pattern: &str) -> Result<(), String> {
    RegexBuilder::new(pattern)
        .unicode(false)
        .case_insensitive(true)
        .multi_line(false)
        .dot_matches_new_line(false)
        .size_limit(REGEX_SIZE_LIMIT)
        .dfa_size_limit(REGEX_DFA_SIZE_LIMIT)
        .nest_limit(REGEX_NEST_LIMIT)
        .build()
        .map(|_| ())
        .map_err(|e| regex_reason(&e))
}

/// Anchor `raw` as a full-name match. `raw` must be valid alone first:
/// `a)|b|(?:c` is valid only inside the group, and it would lose the anchors.
fn anchor_pattern(raw: &str) -> Result<String, String> {
    check_pattern(raw)?;
    let anchored = format!(r"\A(?:{raw})\z");
    if check_pattern(&anchored).is_ok() {
        return Ok(anchored);
    }
    // An open `#` comment of an `(?x)` pattern hides the end of the group. A
    // newline ends the comment, and `(?x)` ignores the newline itself.
    let anchored = format!("\\A(?:{raw}\n)\\z");
    check_pattern(&anchored)?;
    Ok(anchored)
}

/// Layer 3: user-configured ASCII case-insensitive full-name regex deny list.
#[derive(Clone, Debug, Default)]
pub struct HeaderDenyList {
    custom: Option<RegexSet>,
    pattern_count: usize,
}

impl HeaderDenyList {
    /// Validate and compile `patterns` as anchored ASCII case-insensitive regexes.
    pub fn compile(patterns: &[String]) -> Result<Self, String> {
        if patterns.is_empty() {
            return Ok(Self::default());
        }
        if patterns.len() > MAX_DENY_PATTERNS {
            return Err(format!(
                "header_deny_patterns: at most {MAX_DENY_PATTERNS} patterns allowed"
            ));
        }
        let mut total_bytes = 0usize;
        let mut anchored_patterns = Vec::with_capacity(patterns.len());
        for (i, raw) in patterns.iter().enumerate() {
            if raw.trim().is_empty() {
                return Err(format!(
                    "header_deny_patterns[{i}]: pattern must not be empty"
                ));
            }
            if raw.len() > MAX_DENY_PATTERN_BYTES {
                return Err(format!(
                    "header_deny_patterns[{i}]: pattern exceeds {MAX_DENY_PATTERN_BYTES} bytes"
                ));
            }
            total_bytes += raw.len();
            if total_bytes > MAX_DENY_TOTAL_BYTES {
                return Err(format!(
                    "header_deny_patterns: total pattern length exceeds {MAX_DENY_TOTAL_BYTES} bytes"
                ));
            }
            anchored_patterns
                .push(anchor_pattern(raw).map_err(|e| format!("header_deny_patterns[{i}]: {e}"))?);
        }
        let set = RegexSetBuilder::new(&anchored_patterns)
            .unicode(false)
            .case_insensitive(true)
            .multi_line(false)
            .dot_matches_new_line(false)
            .size_limit(REGEX_SIZE_LIMIT)
            .dfa_size_limit(REGEX_DFA_SIZE_LIMIT)
            .nest_limit(REGEX_NEST_LIMIT)
            .build()
            .map_err(|e| format!("header_deny_patterns: {}", regex_reason(&e)))?;
        Ok(Self {
            custom: Some(set),
            pattern_count: patterns.len(),
        })
    }

    /// True when `name` matches any user-configured deny pattern.
    pub fn is_custom_denied(&self, name: &str) -> bool {
        self.custom
            .as_ref()
            .is_some_and(|set| set.is_match(name.as_bytes()))
    }

    pub fn len(&self) -> usize {
        self.pattern_count
    }

    pub fn is_empty(&self) -> bool {
        self.pattern_count == 0
    }
}

/// Check the `tenant_headers` setting. Returns the lowercase names, sorted,
/// without the names that already separate tenants. Err: a name is not a header
/// name, or the proxy does not forward that header, so it cannot separate.
pub fn check_tenant_headers(
    names: &[String],
    deny: &HeaderDenyList,
) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    for (i, raw) in names.iter().enumerate() {
        let name = HeaderName::from_bytes(raw.trim().as_bytes())
            .map_err(|_| format!("tenant_headers[{i}]: not a header name"))?;
        let lower = name.as_str();
        if lower == "authorization" || TENANT_EXTRA_HEADERS.contains(&lower) {
            continue;
        }
        if is_builtin_safety_denied(lower)
            || is_builtin_privacy_denied(lower)
            || deny.is_custom_denied(lower)
        {
            return Err(format!(
                "tenant_headers[{i}]: the proxy does not forward this header"
            ));
        }
        out.push(lower.to_string());
    }
    out.sort_unstable();
    out.dedup();
    Ok(out)
}

fn trim_http_ows(mut bytes: &[u8]) -> &[u8] {
    while let Some(&first) = bytes.first() {
        if first == b' ' || first == b'\t' {
            bytes = &bytes[1..];
        } else {
            break;
        }
    }
    while let Some(&last) = bytes.last() {
        if last == b' ' || last == b'\t' {
            bytes = &bytes[..bytes.len() - 1];
        } else {
            break;
        }
    }
    bytes
}

/// Parse all incoming `Connection` header lines (RFC 9110 §7.6.1).
/// Rejects tokens that are not RFC 9110 `tchar`, more than
/// `MAX_CONNECTION_TOKENS` tokens, or nominations of protected end-to-end,
/// auth, tenant, or proxy-control headers. A nominated auth or tenant header
/// would start the `upstream_key` fallback or change the tenant.
pub fn parse_connection_tokens(incoming: &HeaderMap) -> Result<HashSet<String>, String> {
    let mut tokens = HashSet::new();
    let mut total_tokens = 0usize;
    for val in incoming.get_all(CONNECTION) {
        for raw_part in val.as_bytes().split(|&b| b == b',') {
            let part = trim_http_ows(raw_part);
            if part.is_empty() {
                continue;
            }
            total_tokens += 1;
            if total_tokens > MAX_CONNECTION_TOKENS {
                return Err(format!(
                    "too many Connection header tokens (max {MAX_CONNECTION_TOKENS})"
                ));
            }
            // `HeaderName` accepts only `tchar` bytes and gives lowercase.
            let name = HeaderName::from_bytes(part)
                .map_err(|_| "Connection header contains invalid token".to_string())?;
            let lower = name.as_str();
            if lower == "authorization"
                || lower.starts_with("x-delta-")
                || lower.starts_with("x-proxy-")
                || TENANT_EXTRA_HEADERS.contains(&lower)
                || matches!(lower, "host" | "content-length" | "content-type")
            {
                return Err(format!("Connection header must not nominate {lower}"));
            }
            tokens.insert(lower.to_string());
        }
    }
    Ok(tokens)
}

/// Run the 4-phase header filtering and forwarding pipeline.
///
/// Returns `(forwarded_headers, client_authorization_value)` where `client_authorization_value`
/// is the validated client `Authorization` header (excluding `upstream_key` fallback) for
/// `tenant_id` hashing.
pub fn filter_and_build_headers<'a>(
    incoming: &'a HeaderMap,
    deny: &HeaderDenyList,
    allow_upstream_key_fallback: bool,
    upstream_key: Option<&str>,
) -> Result<(HeaderMap, Option<&'a HeaderValue>), String> {
    // Phase 1: Validate Authorization and Connection headers on raw incoming map.
    let mut auth_headers = incoming.get_all(AUTHORIZATION).iter();
    let client_auth = match (auth_headers.next(), auth_headers.next()) {
        (Some(_), Some(_)) => return Err("duplicate Authorization header".into()),
        (Some(v), None) => {
            if v.to_str().is_err() {
                return Err("Authorization header contains non-ASCII bytes".into());
            }
            if v.len() > MAX_AUTH_HEADER_VALUE_BYTES {
                return Err(format!(
                    "Authorization header exceeds {MAX_AUTH_HEADER_VALUE_BYTES} bytes"
                ));
            }
            Some(v)
        }
        (None, _) => None,
    };
    let connection_tokens = parse_connection_tokens(incoming)?;

    // Phase 2: Filter and copy allowed client headers in exact receive order.
    let mut out = HeaderMap::new();
    let mut forwarded_count = 0usize;
    let mut forwarded_bytes = 0usize;
    for (name, value) in incoming.iter() {
        let lower = name.as_str();
        if is_builtin_safety_denied(lower)
            || connection_tokens.contains(lower)
            || lower == "authorization"
            || is_builtin_privacy_denied(lower)
            || deny.is_custom_denied(lower)
        {
            continue;
        }
        let auth = is_auth_header(lower);
        // Redaction needs the text of a credential. Any other value goes on
        // byte for byte: a `HeaderValue` cannot hold CR, LF or NUL.
        if auth && value.to_str().is_err() {
            return Err(format!("forwarded header {lower} contains non-ASCII bytes"));
        }
        let max = if auth {
            MAX_AUTH_HEADER_VALUE_BYTES
        } else {
            MAX_FORWARDED_HEADER_VALUE_BYTES
        };
        if value.len() > max {
            return Err(format!("forwarded header {lower} exceeds {max} bytes"));
        }
        forwarded_count += 1;
        if forwarded_count > MAX_FORWARDED_HEADERS {
            return Err(format!(
                "too many forwarded headers (max {MAX_FORWARDED_HEADERS})"
            ));
        }
        forwarded_bytes += lower.len() + value.len();
        if forwarded_bytes > MAX_FORWARDED_HEADERS_TOTAL_BYTES {
            return Err(format!(
                "forwarded headers exceed {MAX_FORWARDED_HEADERS_TOTAL_BYTES} bytes"
            ));
        }
        let mut v = value.clone();
        if is_credential_name(lower) {
            v.set_sensitive(true);
        }
        out.append(name.clone(), v);
    }

    // Phase 3: Apply proxy-managed headers after filtering.
    if let Some(v) = client_auth {
        let mut v = v.clone();
        v.set_sensitive(true);
        out.insert(AUTHORIZATION, v);
    } else if allow_upstream_key_fallback
        && !has_primary_auth_header(&out)
        // Read `incoming`, not `out`: a header that `Connection` or a deny
        // pattern removed also shows that the client wants to route.
        && !has_gateway_header(incoming)
    {
        if let Some(key) = upstream_key {
            if let Ok(mut v) = HeaderValue::from_str(&format!("Bearer {key}")) {
                v.set_sensitive(true);
                out.insert(AUTHORIZATION, v);
            }
        }
    }
    out.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    out.insert(ACCEPT_ENCODING, HeaderValue::from_static("identity"));

    // Phase 4: Transport and framing headers (`host`, `content-length`, `transfer-encoding`)
    // are intentionally left unset for reqwest / hyper.
    Ok((out, client_auth))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_layer1_safety_deny_all_static_and_prefixes() {
        let denied = [
            "connection",
            "keep-alive",
            "proxy-connection",
            "proxy-authenticate",
            "proxy-authorization",
            "proxy-authentication-info",
            "te",
            "trailer",
            "transfer-encoding",
            "upgrade",
            "close",
            "host",
            "content-length",
            "expect",
            "content-encoding",
            "accept-encoding",
            "content-type",
            ":authority",
            ":method",
            ":path",
            ":scheme",
            ":protocol",
            "x-delta-proxy-key",
            "x-delta-upstream",
            "x-delta-session-ttl",
            "x-delta-media-ttl",
            "x-delta-custom",
            "x-proxy-internal",
            "x-proxy-id",
        ];
        for name in denied {
            assert!(is_builtin_safety_denied(name), "{name} must be denied");
        }
        for allowed in ["user-agent", "x-api-key", "x-opencode-session", "x-org-id"] {
            assert!(!is_builtin_safety_denied(allowed), "{allowed} allowed");
        }
    }

    #[test]
    fn test_layer2_privacy_deny_and_openrouter_exception() {
        let denied = [
            "forwarded",
            "via",
            "x-forwarded-for",
            "x-forwarded-host",
            "x-forwarded-proto",
            "x-real-ip",
            "x-client-ip",
            "true-client-ip",
            "fastly-client-ip",
            "cf-connecting-ip",
            "cf-ray",
            "cf-visitor",
            "cdn-loop",
            "cdn-other",
            "tailscale-user-login",
            "tailscale-user-name",
            "x-envoy-internal",
            "cookie",
            "origin",
            "referer",
            "sec-fetch-site",
            "sec-fetch-mode",
            "sec-ch-ua",
            "sec-ch-ua-platform",
        ];
        for name in denied {
            assert!(is_builtin_privacy_denied(name), "{name} must be denied");
        }
        let allowed = [
            "http-referer",
            "x-title",
            "user-agent",
            "x-opencode-session",
            "x-opencode-client",
            "x-opencode-project",
            "x-org-id",
            "anthropic-version",
            "anthropic-beta",
            "x-api-key",
        ];
        for name in allowed {
            assert!(
                !is_builtin_privacy_denied(name),
                "{name} must not be denied"
            );
        }
    }

    #[test]
    fn test_layer3_compile_and_anchoring_and_case_folding() {
        let exact = HeaderDenyList::compile(&["x-secret".into()]).unwrap();
        assert!(exact.is_custom_denied("x-secret"));
        assert!(!exact.is_custom_denied("my-x-secret"));
        assert!(!exact.is_custom_denied("x-secret-2"));

        let prefix = HeaderDenyList::compile(&["x-internal-.*".into()]).unwrap();
        assert!(prefix.is_custom_denied("x-internal-a"));
        assert!(!prefix.is_custom_denied("foo-x-internal-a"));

        let upper = HeaderDenyList::compile(&["X-Internal-.*".into()]).unwrap();
        assert!(upper.is_custom_denied("x-internal-foo"));

        let anchored = HeaderDenyList::compile(&["^x-foo-.*$".into()]).unwrap();
        assert!(anchored.is_custom_denied("x-foo-bar"));
        assert!(!anchored.is_custom_denied("other-x-foo-bar"));

        let quantifier = HeaderDenyList::compile(&["x-trace-[0-9]{1,3}".into()]).unwrap();
        assert!(quantifier.is_custom_denied("x-trace-42"));
        assert!(!quantifier.is_custom_denied("x-trace-1234"));

        let lockdown = HeaderDenyList::compile(&[".*".into()]).unwrap();
        assert!(lockdown.is_custom_denied("user-agent"));
        assert!(lockdown.is_custom_denied("x-anything"));
        assert_eq!(lockdown.len(), 1);
        assert!(!lockdown.is_empty());
    }

    #[test]
    fn test_layer3_compile_rejects_invalid_and_oversized_patterns() {
        for bad in ["", "   "] {
            let err = HeaderDenyList::compile(&["x-ok".into(), bad.into()]).unwrap_err();
            assert!(err.contains("header_deny_patterns[1]"), "{err}");
        }
        let err = HeaderDenyList::compile(&["[unclosed".into()]).unwrap_err();
        assert!(err.contains("header_deny_patterns[0]"), "{err}");

        let too_many: Vec<String> = (0..=MAX_DENY_PATTERNS)
            .map(|i| format!("x-h-{i}"))
            .collect();
        let err = HeaderDenyList::compile(&too_many).unwrap_err();
        assert!(err.contains(&MAX_DENY_PATTERNS.to_string()), "{err}");

        let too_long = "a".repeat(MAX_DENY_PATTERN_BYTES + 1);
        let err = HeaderDenyList::compile(&[too_long]).unwrap_err();
        assert!(err.contains("header_deny_patterns[0]"), "{err}");

        let many_long: Vec<String> = (0..40)
            .map(|_| "a".repeat(MAX_DENY_PATTERN_BYTES))
            .collect();
        let err = HeaderDenyList::compile(&many_long).unwrap_err();
        assert!(err.contains(&MAX_DENY_TOTAL_BYTES.to_string()), "{err}");

        let bomb = "a{100}{100}{100}".to_string();
        assert!(HeaderDenyList::compile(&[bomb]).is_err());

        let deep = format!("{}a{}", "(".repeat(40), ")".repeat(40));
        assert!(HeaderDenyList::compile(&[deep]).is_err());
    }

    #[test]
    fn test_layer3_pattern_cannot_break_out_of_the_anchors() {
        for bad in [
            "a)|b|(?:c",
            "a)|b|(c",
            "a)|(b",
            "a)|(?:b",
            ")(",
            "x-ok\\",
            "(?x)a)|b|(?:c # note",
        ] {
            let err = HeaderDenyList::compile(&["x-ok".into(), bad.into()])
                .err()
                .unwrap_or_else(|| panic!("{bad:?} must be rejected"));
            assert!(err.contains("header_deny_patterns[1]"), "{bad:?}: {err}");
        }
        // A balanced alternation stays anchored on both sides, in each branch.
        let alt = HeaderDenyList::compile(&["a|ab|x-(b|c)".into()]).unwrap();
        for hit in ["a", "ab", "x-b", "x-c"] {
            assert!(alt.is_custom_denied(hit), "{hit}");
        }
        for miss in ["accept", "api-key", "abc", "x-bc", "my-x-b"] {
            assert!(!alt.is_custom_denied(miss), "{miss}");
        }
    }

    #[test]
    fn test_layer3_verbose_comment_cannot_swallow_the_anchors() {
        for pattern in [
            "(?x) x-secret-[0-9]+ # internal ids",
            "(?x) x-secret-[0-9]+ # )|.*",
            "(?x) x-secret-[0-9]+ # )|(?:.*",
            "(?x) x-secret-[0-9]+ # note\n",
            "(?xm) ^x-secret-[0-9]+$ # note",
        ] {
            let deny = HeaderDenyList::compile(&[pattern.into()])
                .unwrap_or_else(|e| panic!("{pattern:?}: {e}"));
            assert!(deny.is_custom_denied("x-secret-12"), "{pattern:?}");
            for miss in ["my-x-secret-12", "x-secret-12-b", "user-agent"] {
                assert!(!deny.is_custom_denied(miss), "{pattern:?}: {miss}");
            }
        }
        // Without the `x` flag, `#` is a literal character.
        let literal = HeaderDenyList::compile(&["x-a#b".into()]).unwrap();
        assert!(literal.is_custom_denied("x-a#b"));
        assert!(!literal.is_custom_denied("x-a"));
    }

    #[test]
    fn test_layer3_error_has_index_and_reason_but_no_pattern_text() {
        for bad in ["sk-live-12345678(", "sk-live-12345678{900}{900}"] {
            let err = HeaderDenyList::compile(&["x-ok".into(), bad.into()]).unwrap_err();
            assert!(err.starts_with("header_deny_patterns[1]: "), "{err}");
            assert!(!err.contains("sk-live"), "{err}");
        }
        let err = HeaderDenyList::compile(&["x-a(".into()]).unwrap_err();
        assert_eq!(err, "header_deny_patterns[0]: unclosed group");
    }

    #[test]
    fn test_connection_must_not_nominate_auth_tenant_or_proxy_headers() {
        let names = TENANT_EXTRA_HEADERS
            .iter()
            .chain(PRIMARY_AUTH_HEADERS)
            .chain(&["authorization", "x-proxy-id", "x-proxy-"]);
        for name in names {
            for token in [name.to_string(), name.to_ascii_uppercase()] {
                let mut h = HeaderMap::new();
                h.append(CONNECTION, HeaderValue::from_static("keep-alive"));
                let list = format!("close, {token}");
                h.append(CONNECTION, HeaderValue::from_str(&list).unwrap());
                let err = parse_connection_tokens(&h)
                    .err()
                    .unwrap_or_else(|| panic!("{token} must be rejected"));
                assert_eq!(err, format!("Connection header must not nominate {name}"));
            }
        }
    }

    #[test]
    fn test_connection_tokens_are_rfc9110_tchar() {
        for bad in [
            "authorization;x",
            "\"authorization\"",
            "x(y)",
            "a/b",
            "a:b",
            "a=b",
            "a@b",
            "a?b",
            "[x]",
            "{x}",
            "<x>",
            "a\\b",
        ] {
            let mut h = HeaderMap::new();
            h.insert(CONNECTION, HeaderValue::from_str(bad).unwrap());
            let err = parse_connection_tokens(&h)
                .err()
                .unwrap_or_else(|| panic!("{bad:?} must be rejected"));
            assert_eq!(err, "Connection header contains invalid token");
        }
        // Each non-alphanumeric tchar of RFC 9110 section 5.6.2 is accepted.
        let all = "X9!#$%&'*+-.^_`|~";
        let mut h = HeaderMap::new();
        h.insert(CONNECTION, HeaderValue::from_static(all));
        let tokens = parse_connection_tokens(&h).unwrap();
        assert!(tokens.contains(&all.to_ascii_lowercase()));
    }

    #[test]
    fn test_connection_dynamic_parsing_and_abuse_rejection() {
        let mut h = HeaderMap::new();
        h.append(CONNECTION, HeaderValue::from_static("keep-alive, x-drop-1"));
        h.append(CONNECTION, HeaderValue::from_static(" , X-Drop-2 , "));
        h.insert("x-drop-1", HeaderValue::from_static("a"));
        h.insert("x-drop-2", HeaderValue::from_static("b"));
        h.insert("x-keep", HeaderValue::from_static("c"));
        let (out, _) =
            filter_and_build_headers(&h, &HeaderDenyList::default(), false, None).unwrap();
        assert!(out.get("x-drop-1").is_none());
        assert!(out.get("x-drop-2").is_none());
        assert_eq!(out.get("x-keep").unwrap(), "c");

        for forbidden in [
            "authorization",
            "AUTHORIZATION",
            "x-delta-proxy-key",
            "x-delta-upstream",
            "host",
            "content-length",
            "content-type",
        ] {
            let mut h = HeaderMap::new();
            h.insert(CONNECTION, HeaderValue::from_str(forbidden).unwrap());
            assert!(
                parse_connection_tokens(&h).is_err(),
                "{forbidden} must be rejected"
            );
        }

        let many = (0..=MAX_CONNECTION_TOKENS)
            .map(|i| format!("x-c-{i}"))
            .collect::<Vec<_>>()
            .join(", ");
        let mut h = HeaderMap::new();
        h.insert(CONNECTION, HeaderValue::from_str(&many).unwrap());
        assert!(parse_connection_tokens(&h).is_err());

        for bad_bytes in [&b"bad token"[..], &b"x-\xff"[..]] {
            let mut h = HeaderMap::new();
            h.insert(CONNECTION, HeaderValue::from_bytes(bad_bytes).unwrap());
            assert!(parse_connection_tokens(&h).is_err());
        }
    }

    #[test]
    fn test_forwarding_caps_multivalue_and_non_ascii() {
        let deny = HeaderDenyList::default();

        // Multi-value order preserved via append.
        let mut h = HeaderMap::new();
        h.append("x-custom", HeaderValue::from_static("first"));
        h.append("x-custom", HeaderValue::from_static("second"));
        let (out, _) = filter_and_build_headers(&h, &deny, false, None).unwrap();
        let vals: Vec<&str> = out
            .get_all("x-custom")
            .iter()
            .map(|v| v.to_str().unwrap())
            .collect();
        assert_eq!(vals, ["first", "second"]);

        // 64 allowed headers succeed; 65 fail; denied headers do not count toward cap.
        let mut h = HeaderMap::new();
        for i in 0..MAX_FORWARDED_HEADERS {
            let name = HeaderName::from_bytes(format!("x-ok-{i}").as_bytes()).unwrap();
            h.insert(name, HeaderValue::from_static("v"));
        }
        for i in 0..10 {
            let name = HeaderName::from_bytes(format!("cf-drop-{i}").as_bytes()).unwrap();
            h.insert(name, HeaderValue::from_static("v"));
        }
        h.insert("cookie", HeaderValue::from_static("sid=1"));
        assert!(filter_and_build_headers(&h, &deny, false, None).is_ok());

        h.insert("x-ok-overflow", HeaderValue::from_static("v"));
        assert!(filter_and_build_headers(&h, &deny, false, None).is_err());

        // Single value cap: 8192 ok, 8193 fails.
        let mut h = HeaderMap::new();
        let exact_val = "a".repeat(MAX_FORWARDED_HEADER_VALUE_BYTES);
        h.insert("x-big", HeaderValue::from_str(&exact_val).unwrap());
        assert!(filter_and_build_headers(&h, &deny, false, None).is_ok());
        let over_val = "a".repeat(MAX_FORWARDED_HEADER_VALUE_BYTES + 1);
        h.insert("x-big", HeaderValue::from_str(&over_val).unwrap());
        assert!(filter_and_build_headers(&h, &deny, false, None).is_err());

        // Total forwarded bytes cap: <= 65536 ok, > 65536 fails.
        let mut h = HeaderMap::new();
        let chunk = "b".repeat(8_000);
        for i in 0..8 {
            let name = HeaderName::from_bytes(format!("x-chunk-{i}").as_bytes()).unwrap();
            h.insert(name, HeaderValue::from_str(&chunk).unwrap());
        }
        assert!(filter_and_build_headers(&h, &deny, false, None).is_ok());
        h.insert("x-chunk-8", HeaderValue::from_str(&chunk).unwrap());
        assert!(filter_and_build_headers(&h, &deny, false, None).is_err());

        // Non-ASCII obs-text: forwarded in a general header, rejected in Authorization.
        let mut h = HeaderMap::new();
        h.insert("x-text", HeaderValue::from_bytes(b"abc\xff").unwrap());
        assert!(filter_and_build_headers(&h, &deny, false, None).is_ok());
        let mut h = HeaderMap::new();
        h.insert(
            AUTHORIZATION,
            HeaderValue::from_bytes(b"Bearer \xff").unwrap(),
        );
        assert!(filter_and_build_headers(&h, &deny, false, None).is_err());
        let mut h = HeaderMap::new();
        let over_auth = format!("Bearer {}", "x".repeat(MAX_AUTH_HEADER_VALUE_BYTES));
        h.insert(AUTHORIZATION, HeaderValue::from_str(&over_auth).unwrap());
        assert!(filter_and_build_headers(&h, &deny, false, None).is_err());

        // Primary auth headers and authorization are marked sensitive.
        let mut h = HeaderMap::new();
        h.insert(AUTHORIZATION, HeaderValue::from_static("Bearer a"));
        for name in PRIMARY_AUTH_HEADERS {
            h.insert(
                HeaderName::from_static(name),
                HeaderValue::from_static("secret"),
            );
        }
        let (out, _) = filter_and_build_headers(&h, &deny, false, None).unwrap();
        assert!(out.get(AUTHORIZATION).unwrap().is_sensitive());
        for name in PRIMARY_AUTH_HEADERS {
            assert!(
                out.get(*name).unwrap().is_sensitive(),
                "{name} must be sensitive"
            );
        }
    }

    /// Each header that holds a credential, except `authorization`.
    const AUTH_NAMES: [&str; 9] = [
        "api-key",
        "cf-aig-authorization",
        "helicone-auth",
        "ocp-apim-subscription-key",
        "x-api-key",
        "x-goog-api-key",
        "x-litellm-api-key",
        "x-portkey-api-key",
        "x-xai-token-auth",
    ];

    fn one_header(name: &'static str, value: &[u8]) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(name, HeaderValue::from_bytes(value).unwrap());
        h
    }

    #[test]
    fn test_auth_header_value_cap_is_32_kib() {
        let deny = HeaderDenyList::default();
        for name in AUTH_NAMES.into_iter().chain(["authorization"]) {
            let h = one_header(name, &[b'a'; 32 * 1024]);
            let (out, _) = filter_and_build_headers(&h, &deny, false, None)
                .unwrap_or_else(|e| panic!("{name}: {e}"));
            assert_eq!(out.get(name).unwrap().len(), 32 * 1024, "{name}");
            let h = one_header(name, &[b'a'; 32 * 1024 + 1]);
            let err = filter_and_build_headers(&h, &deny, false, None).unwrap_err();
            assert!(err.contains("32768"), "{name}: {err}");
        }
        // Any other header keeps the cap of 8 KiB.
        let h = one_header("x-org-id", &[b'a'; 8 * 1024 + 1]);
        assert!(filter_and_build_headers(&h, &deny, false, None).is_err());
    }

    #[test]
    fn test_non_ascii_value_is_forwarded_unchanged_but_not_in_auth_headers() {
        let deny = HeaderDenyList::default();
        for value in ["Caf\u{e9} \u{1f600}".as_bytes(), b"Caf\xe9", b"\x80\xff"] {
            for name in ["x-title", "x-org-id", "cf-aig-metadata"] {
                let h = one_header(name, value);
                let (out, _) = filter_and_build_headers(&h, &deny, false, None)
                    .unwrap_or_else(|e| panic!("{name}: {e}"));
                assert_eq!(out.get(name).unwrap().as_bytes(), value, "{name}");
            }
            for name in AUTH_NAMES.into_iter().chain(["authorization"]) {
                let h = one_header(name, value);
                let err = filter_and_build_headers(&h, &deny, false, None)
                    .err()
                    .unwrap_or_else(|| panic!("{name} must be rejected"));
                assert!(err.contains("non-ASCII"), "{name}: {err}");
            }
        }
        // The type of the value makes CR, LF and NUL impossible.
        for bad in [&b"a\rb"[..], b"a\nb", b"a\r\nx-evil: 1", b"a\0b"] {
            assert!(HeaderValue::from_bytes(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn test_layer2_forwards_cf_aig_and_denies_other_cf_headers() {
        let deny = HeaderDenyList::default();
        for name in [
            "cf-aig-authorization",
            "cf-aig-cache-key",
            "cf-aig-cache-ttl",
            "cf-aig-gateway-id",
            "cf-aig-metadata",
            "cf-aig-skip-cache",
        ] {
            let h = one_header(name, b"v");
            let (out, _) = filter_and_build_headers(&h, &deny, false, None).unwrap();
            assert_eq!(out.get(name).unwrap(), "v", "{name} must be forwarded");
        }
        for name in [
            "cf-aig",
            "cf-aigx",
            "cf-access-client-secret",
            "cf-access-jwt-assertion",
            "cf-cache-ttl",
            "cf-connecting-ip",
            "cf-ipcountry",
            "cf-ray",
            "cf-worker",
        ] {
            let h = one_header(name, b"v");
            let (out, _) = filter_and_build_headers(&h, &deny, false, None).unwrap();
            assert!(out.get(name).is_none(), "{name} must be denied");
        }
        // `header_deny_patterns` can still stop them.
        let deny = HeaderDenyList::compile(&["cf-aig-.*".into()]).unwrap();
        let h = one_header("cf-aig-metadata", b"v");
        let (out, _) = filter_and_build_headers(&h, &deny, false, None).unwrap();
        assert!(out.get("cf-aig-metadata").is_none());
    }

    #[test]
    fn test_all_auth_headers_are_sensitive_and_scope_the_tenant() {
        for name in AUTH_NAMES {
            let h = one_header(name, b"secret");
            let (out, _) =
                filter_and_build_headers(&h, &HeaderDenyList::default(), false, None).unwrap();
            assert!(out.get(name).unwrap().is_sensitive(), "{name}");
            assert!(TENANT_EXTRA_HEADERS.contains(&name), "{name}");
        }
    }

    #[test]
    fn test_only_names_that_look_like_a_credential_are_sensitive() {
        let sensitive = |name: &'static str| {
            let h = one_header(name, b"v");
            let (out, _) =
                filter_and_build_headers(&h, &HeaderDenyList::default(), false, None).unwrap();
            out.get(name).unwrap().is_sensitive()
        };
        for name in [
            "x-my-key",
            "x-access-token",
            "x-client-secret",
            "x-upstream-auth",
            "x-db-password",
            "x-credential-id",
        ] {
            assert!(sensitive(name), "{name}");
        }
        for name in [
            "accept",
            "anthropic-beta",
            "anthropic-version",
            "cf-aig-metadata",
            "chatgpt-account-id",
            "http-referer",
            "openai-organization",
            "user-agent",
            "x-opencode-client",
            "x-opencode-project",
            "x-opencode-session",
            "x-org-id",
            "x-stainless-lang",
            "x-title",
        ] {
            assert!(!sensitive(name), "{name}");
        }
    }

    #[test]
    fn test_tenant_extra_headers_invariants() {
        assert!(
            TENANT_EXTRA_HEADERS.windows(2).all(|w| w[0] < w[1]),
            "TENANT_EXTRA_HEADERS must be strictly sorted in ascending ASCII order"
        );
        for auth in PRIMARY_AUTH_HEADERS.iter().chain(GATEWAY_AUTH_HEADERS) {
            assert!(
                TENANT_EXTRA_HEADERS.contains(auth),
                "TENANT_EXTRA_HEADERS must include {auth}"
            );
        }
    }
}
