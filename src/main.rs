//! Delta proxy for OpenAI-compatible chat endpoints.
//!
//! The client sends only what changed since the last turn. The proxy keeps
//! the full conversation and the media bytes, rebuilds the full upstream
//! body, and forwards it. Upstream sees a normal OpenAI request, so its
//! prefix cache stays warm.
//!
//! Endpoints:
//! - `GET /healthz`: health check.
//! - `POST /v1/chat/completions`: plain passthrough to the upstream.
//! - `POST /v1/delta/chat/completions`: delta envelope (see
//!   `docs/ARCHITECTURE.md`).
//!
//! The proxy works with any OpenAI-compatible provider and credential.
//!
//! Request headers:
//! - `X-Delta-Proxy-Key: <key>`: required on every route except
//!   `GET /healthz`. A missing, duplicate, or wrong key gets 401 `unauthorized`.
//!   The proxy compares the sha256 of the keys, in constant time.
//! - `X-Delta-Upstream: <url>`: the upstream for this request. A base URL
//!   (`https://api.openai.com/v1`) gets `/chat/completions` appended. A full
//!   URL that ends in `/chat/completions` is used as is. Only `http` and
//!   `https`. Absent: the default upstream. Duplicate or invalid: 400 `bad_upstream`.
//! - Client headers (including `User-Agent`, provider identity/session/org
//!   headers, and alternative auth headers) are forwarded through a 3-layer
//!   deny list (immutable safety + dynamic `Connection`, built-in privacy/topology,
//!   and optional user regexes in `header_deny_patterns`). Proxy-managed headers
//!   (`Authorization`, `Content-Type: application/json`, `Accept-Encoding: identity`)
//!   are applied after filtering. `X-Delta-*` and `X-Proxy-*` headers are never
//!   forwarded. Header validation errors return 400 `bad_headers`.
//!
//! Sessions and media are scoped by a tenant id:
//! sha256(resolved upstream URL + "\n" + client Authorization value + optional
//! sorted "\n<header>:<value>" lines for forwarded auth and org headers, and for
//! `tenant_headers`). With no known credential in the request, the line
//! "\nx-delta-proxy-key:<sha256 of the proxy key>" comes last. A different
//! known credential, org, or upstream cannot read or extend a session, or use
//! media, of another tenant.
//!
//! Home dir (see `home.rs`): `DELTA_PROXY_HOME`, default
//! `$HOME/.minimal-agent/delta-proxy/`. Files are JSONC (comments and
//! trailing commas allowed). Invalid JSONC: the proxy does not start.
//! - `config.jsonc` (0600): `port`, `default_upstream_url`, `upstream_key`,
//!   `max_body_mb`, `session_ttl_secs`, `media_ttl_secs`, `cache`,
//!   `upstream_idle_timeout_secs`, `upstream_total_timeout_secs`,
//!   `max_response_mb`, `upstream_allow_private_hosts`, `header_deny_patterns`,
//!   `tenant_headers`.
//!   Precedence: env var, then config.jsonc, then default. Unknown field: warning.
//!   The old field `media_cap_mb` is accepted but has no effect.
//! - `keys/proxy-keys.jsonc` (0600):
//!   `{"keys": [{"name": "laptop", "key": "<hex>", "enabled": true}]}`.
//!   `enabled` defaults to true. `name` is for logs only.
//! - `logs/`: the LaunchAgent writes stdout and stderr here.
//!
//! At startup the proxy makes missing dirs (0700), writes a commented
//! template for each missing file (0600), and sets a key file or config
//! file that group or world can access to 0600, with a warning.
//!
//! Env vars (each wins over config.jsonc):
//! - `DELTA_PROXY_HOME`: the home dir.
//! - `DELTA_PROXY_KEY`: comma-separated proxy keys, merged with the key file.
//!   No key from either source: every request except healthz gets 401.
//! - `UPSTREAM_URL`: default upstream when `X-Delta-Upstream` is absent
//!   (no built-in default).
//! - `UPSTREAM_KEY`: upstream bearer key, used only when the client sends no
//!   `Authorization`, no primary auth header, no gateway header
//!   (`headers::GATEWAY_PREFIXES`), and no `X-Delta-Upstream`.
//! - `PORT` (8787), `MAX_BODY_MB` (90), `SESSION_TTL_SECS` (86400),
//!   `MEDIA_TTL_SECS` (86400), `CACHE_*` (see `config.rs`),
//!   `UPSTREAM_IDLE_TIMEOUT_SECS` (300), `UPSTREAM_TOTAL_TIMEOUT_SECS` (900),
//!   `MAX_RESPONSE_MB` (64), `UPSTREAM_ALLOW_PRIVATE_HOSTS` (empty),
//!   `HEADER_DENY_PATTERNS` (empty), `TENANT_HEADERS` (empty).
//!
//! Upstream guard: a host on a loopback, private, link-local or other
//! internal address gets 400 `bad_upstream` (see `upstream::is_blocked_ip`),
//! unless the host is in `upstream_allow_private_hosts`. Upstream failures map to fixed
//! codes, and a delta stream that fails sends one SSE error event and
//! commits nothing.

mod auth;
mod cache;
mod config;
mod dashboard;
mod files;
mod headers;
mod home;
mod jsonc;
mod monitor;
mod store;
mod stores;
mod target_word;
mod upstream;
mod version;

use std::collections::HashSet;
use std::io::{self, Write};
use std::pin::Pin;
use std::sync::{mpsc, Arc, OnceLock};
use std::task::{Context, Poll};
use std::time::Duration;
#[cfg(test)]
use std::time::Instant;

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use base64::Engine;
use bytes::Bytes;
use futures_util::StreamExt;
use percent_encoding::percent_decode_str;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::future::{Future, IntoFuture};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
#[cfg(test)]
use tokio::sync::Mutex;

use crate::auth::{match_proxy_key, KeyId, PROXY_KEY_HEADER};
use crate::cache::{History, Image, Msg, PrefixHash};
use crate::config::Config;
#[cfg(test)]
use crate::config::{
    DEFAULT_MAX_RESPONSE_BYTES, DEFAULT_MEDIA_TTL, DEFAULT_SESSION_TTL,
    DEFAULT_UPSTREAM_IDLE_TIMEOUT, DEFAULT_UPSTREAM_TOTAL_TIMEOUT,
};
use crate::upstream::{
    check_upstream_host, is_blocked_error, is_private_allowed, resolve_target, system_lookup,
    GuardedResolver, Lookup, Target, TargetError, BLOCKED_UPSTREAM,
};

/// The most tool calls in one assistant message. A higher `index` from the
/// upstream ends the stream (S04).
const MAX_TOOL_CALLS: usize = 128;
/// The most bytes of one upstream SSE line (S10).
const MAX_SSE_LINE_BYTES: usize = 1024 * 1024;

struct App {
    cfg: Config,
    /// The upstream client with the address guard.
    http: reqwest::Client,
    /// The upstream client with no address guard. Only for a host in
    /// `upstream_allow_private_hosts` (see `App::client_for`).
    http_private: reqwest::Client,
    cache: cache::Cache,
    monitor: Arc<monitor::Monitor>,
}

impl App {
    fn new(cfg: Config, lookup: Lookup, open: cache::Open) -> std::io::Result<Self> {
        let cache = cache::Cache::start(&cfg, open)?;
        Ok(Self {
            http: build_http_client(&cfg, lookup.clone(), true),
            http_private: build_http_client(&cfg, lookup, false),
            cfg,
            cache,
            monitor: Arc::default(),
        })
    }

    /// The HTTP client for `target`: the guarded one unless the host is in
    /// `upstream_allow_private_hosts`.
    fn client_for(&self, target: &Target) -> &reqwest::Client {
        if target.private_allowed {
            &self.http_private
        } else {
            &self.http
        }
    }
}

/// Write a log line from another thread: a full or closed stderr must not
/// block or stop a turn (O4). If the queue is full, the line is lost.
fn log(line: &str) {
    static LOG: OnceLock<mpsc::SyncSender<String>> = OnceLock::new();
    let tx = LOG.get_or_init(|| {
        let (tx, rx) = mpsc::sync_channel::<String>(256);
        std::thread::spawn(move || {
            for line in rx {
                let _ = writeln!(std::io::stderr(), "delta-proxy: {line}");
            }
        });
        tx
    });
    let _ = tx.try_send(line.into());
}

#[derive(Deserialize)]
struct DeltaRequest {
    #[serde(default)]
    canon: u32,
    session_id: String,
    #[serde(default)]
    turn_id: String,
    #[serde(default)]
    prefix_hash: String,
    #[serde(default)]
    prefix_len: usize,
    #[allow(dead_code)]
    #[serde(default)]
    replace_from: Option<usize>,
    #[serde(default)]
    messages: Vec<Value>,
    #[serde(default)]
    media: Vec<MediaIn>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    stream: Option<bool>,
    #[serde(flatten)]
    rest: serde_json::Map<String, Value>,
}
impl DeltaRequest {
    fn resumes(&self) -> bool {
        self.prefix_len > 0 || !self.prefix_hash.is_empty()
    }
}

#[derive(Deserialize)]
struct MediaIn {
    sha256: String,
    media_type: String,
    data_b64: String,
}

#[derive(Serialize)]
struct DeltaDone {
    #[serde(rename = "type")]
    kind: &'static str,
    turn_id: String,
    prefix_hash: String,
    prefix_len: usize,
    usage: Option<Value>,
    cache_durable: bool,
}

/// The lowest TTL a client header can ask for.
const MIN_CLIENT_TTL_SECS: u64 = 60;

/// Read a TTL header in seconds, clamped to 60 s .. `max` (the server
/// config value). Absent or bad: `max`. The value applies only to the
/// entries that this request writes or uses (L1, S08).
fn ttl_header(headers: &HeaderMap, name: &str, max: Duration) -> Duration {
    let max_secs = max.as_secs();
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.trim().parse::<u64>().ok())
        .map(|s| Duration::from_secs(s.clamp(MIN_CLIENT_TTL_SECS.min(max_secs), max_secs)))
        .unwrap_or(max)
}

fn error_response(status: StatusCode, code: &str, message: &str) -> Response {
    json_response(status, json!({"error": {"code": code, "message": message}}))
}

/// Map a failed upstream send to a fixed code (S07). The client never gets
/// reqwest text or the URL: both can hold an internal address or a key in
/// the query. The log line has only the code.
fn upstream_send_error(e: reqwest::Error) -> Response {
    if is_blocked_error(&e) {
        log("upstream bad_upstream: a resolved address is blocked");
        return error_response(StatusCode::BAD_REQUEST, "bad_upstream", BLOCKED_UPSTREAM);
    }
    let (status, code, message) = if e.is_timeout() {
        (
            StatusCode::GATEWAY_TIMEOUT,
            "upstream_timeout",
            "upstream timed out",
        )
    } else if e.is_connect() {
        (
            StatusCode::BAD_GATEWAY,
            "upstream_unreachable",
            "upstream is unreachable",
        )
    } else {
        (StatusCode::BAD_GATEWAY, "upstream_error", "upstream failed")
    };
    log(&format!("upstream {code}"));
    error_response(status, code, message)
}

/// The most bytes of a non-2xx upstream body that the proxy reads (S07).
const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;
/// The most bytes of the provider message in an `upstream_error` reply.
const MAX_ERROR_MESSAGE_BYTES: usize = 1024;
/// The longest time to read a non-2xx upstream body.
const ERROR_BODY_READ_TIME: Duration = Duration::from_secs(5);
/// The codes that the proxy sends itself. A provider code with one of these
/// names would start a delta retry in the client, so it becomes
/// `upstream_error`.
const PROXY_ERROR_CODES: &[&str] = &[
    "session_unknown",
    "prefix_mismatch",
    "turn_in_flight",
    "cache_unavailable",
    "cache_capacity",
    "media_missing",
    "unauthorized",
    "bad_upstream",
    "bad_headers",
    "bad_envelope",
];

/// Read at most `cap` bytes of `r` in at most `limit`, then drop the rest.
async fn read_capped(r: reqwest::Response, cap: usize, limit: Duration) -> Vec<u8> {
    let mut out = Vec::new();
    let mut s = r.bytes_stream();
    let _ = tokio::time::timeout(limit, async {
        while let Some(Ok(chunk)) = s.next().await {
            let room = cap - out.len();
            out.extend_from_slice(&chunk[..chunk.len().min(room)]);
            if out.len() >= cap {
                break;
            }
        }
    })
    .await;
    out
}

/// The longest prefix of `s` with at most `max` bytes, on a char boundary.
fn truncate_utf8(s: &str, max: usize) -> &str {
    if s.len() <= max {
        return s;
    }
    let mut end = max;
    while !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

const MIN_REDACT_LEN: usize = 8;

fn push_secret(out: &mut Vec<String>, s: &str) {
    let trimmed = s.trim();
    if trimmed.len() >= MIN_REDACT_LEN {
        out.push(trimmed.to_string());
    }
}

/// Collect candidate secrets from the headers of a request for the redaction of
/// upstream errors: `Authorization`, each name that looks like a credential
/// (`headers::is_credential_name`), and each value marked as sensitive, such as
/// those of `tenant_headers`.
fn collect_header_secrets(headers: &HeaderMap) -> Vec<String> {
    let mut out = Vec::new();
    for (name, val) in headers {
        if !val.is_sensitive() && !headers::is_credential_name(name.as_str()) {
            continue;
        }
        push_credential(&mut out, &String::from_utf8_lossy(val.as_bytes()));
        if !val.as_bytes().is_ascii() {
            // Many HTTP servers read a header value as Latin-1.
            let latin1: String = val.as_bytes().iter().map(|b| char::from(*b)).collect();
            push_credential(&mut out, &latin1);
        }
    }
    out
}

/// Push the header value `raw`, and its parts if it has a scheme
/// (`Bearer <token>`, `Basic <base64>`).
fn push_credential(out: &mut Vec<String>, raw: &str) {
    let trimmed = raw.trim();
    push_secret(out, trimmed);
    let Some((scheme, rest)) = trimmed.split_once(|c: char| c.is_ascii_whitespace()) else {
        return;
    };
    let cred = rest.trim();
    push_secret(out, cred);
    if scheme.eq_ignore_ascii_case("basic") {
        // Some clients send the base64 with no padding.
        let cred = cred.trim_end_matches('=');
        let decoded = base64::engine::general_purpose::STANDARD_NO_PAD.decode(cred);
        if let Some(text) = decoded.ok().and_then(|d| String::from_utf8(d).ok()) {
            // The username can be the API key (`<key>:`).
            let (user, pass) = text.split_once(':').unwrap_or((&text, ""));
            push_secret(out, user);
            push_secret(out, pass);
        }
    }
}

/// Collect candidate secrets from the upstream URL userinfo and query values.
/// `Url` gives the userinfo percent-encoded. reqwest decodes it and sends it as
/// `Authorization: Basic` (`extract_authority` in its `request.rs`), so an
/// upstream can echo the raw form, the decoded form, or the base64 token.
fn extend_url_secrets(out: &mut Vec<String>, url: &reqwest::Url) {
    let (user, pass) = (url.username(), url.password());
    if !user.is_empty() || pass.is_some() {
        push_secret(out, user);
        push_secret(out, pass.unwrap_or(""));
        let decode = |s: &str| Some(percent_decode_str(s).decode_utf8().ok()?.into_owned());
        // As in reqwest: a username that is not UTF-8 sends no header, and a
        // password that is not UTF-8 is left out.
        if let Some(user) = decode(user) {
            let pass = pass.and_then(decode).unwrap_or_default();
            let token = format!("{user}:{pass}");
            push_secret(out, &user);
            push_secret(out, &pass);
            push_secret(
                out,
                &base64::engine::general_purpose::STANDARD.encode(token),
            );
        }
    }
    if let Some(q) = url.query() {
        push_secret(out, q);
        for seg in q.split('&') {
            if let Some((_, raw_val)) = seg.split_once('=') {
                push_secret(out, raw_val);
            }
        }
        for (_, decoded_val) in url.query_pairs() {
            push_secret(out, &decoded_val);
        }
    }
}

/// Collect candidate secrets from forwarded headers and the resolved target URL
/// before `reqwest` sends the request (since `reqwest` strips URL userinfo from
/// `Response::url()`).
fn collect_target_secrets(target: &Target) -> Vec<String> {
    let mut secrets = collect_header_secrets(&target.headers);
    if let Ok(url) = reqwest::Url::parse(&target.url) {
        extend_url_secrets(&mut secrets, &url);
    }
    secrets
}

/// Replace all secrets in `text`, longest first, skipping values shorter than `MIN_REDACT_LEN`.
fn redact_all(text: &str, secrets: &[String]) -> String {
    if secrets.is_empty() {
        return text.to_string();
    }
    let mut candidates: Vec<&str> = secrets
        .iter()
        .map(String::as_str)
        .filter(|s| s.len() >= MIN_REDACT_LEN)
        .collect();
    candidates.sort_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
    candidates.dedup();
    let mut out = text.to_string();
    for secret in candidates {
        out = out.replace(secret, "[redacted]");
    }
    out
}

/// True when `s` has the form of an error code: a short word.
fn is_code_word(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b))
}

/// Public codes that pass even when a secret has a part of the same text, for
/// example the query `x_api_key=...` of the upstream URL. They are fixed words,
/// so they show nothing about the secret.
const KNOWN_ERROR_CODES: &[&str] = &[
    "billing_error",
    "context_length_exceeded",
    "insufficient_quota",
    "invalid_api_key",
    "rate_limit_exceeded",
];
/// The most digits in a provider code. Vendor codes such as `336003` have 6.
const MAX_CODE_DIGITS: usize = 6;

/// True when the parts of `s` between `_`, `-` and `.` are letters, then
/// digits, with at most `MAX_CODE_DIGITS` digits in all. A part of a random key
/// has digits between its letters.
fn has_code_shape(s: &str) -> bool {
    let digits = s.bytes().filter(u8::is_ascii_digit).count();
    let letters_first = |part: &str| {
        part.trim_end_matches(|c: char| c.is_ascii_digit())
            .bytes()
            .all(|b| b.is_ascii_alphabetic())
    };
    digits <= MAX_CODE_DIGITS && s.split(['_', '-', '.']).all(letters_first)
}

/// True when `s` and a secret have `MIN_REDACT_LEN` bytes in a row in common,
/// in any case. So `s` holds a secret or a part of one.
fn holds_secret_part(s: &str, secrets: &[String]) -> bool {
    let s = s.to_ascii_lowercase();
    secrets.iter().any(|secret| {
        let secret = secret.to_ascii_lowercase();
        let mut parts = secret.as_bytes().windows(MIN_REDACT_LEN);
        parts.any(|part| s.as_bytes().windows(MIN_REDACT_LEN).any(|w| w == part))
    })
}

/// True when the client can get the provider word `s`: it is not a proxy code,
/// it looks like an error code, and it holds no part of a secret.
fn may_relay(s: &str, secrets: &[String]) -> bool {
    !PROXY_ERROR_CODES.contains(&s)
        && (KNOWN_ERROR_CODES.contains(&s) || has_code_shape(s) && !holds_secret_part(s, secrets))
}

/// The code and message of a provider JSON error body
/// (`{"error": {"code" | "type", "message"}}`). A code is kept only when it
/// is a short word that `may_relay` permits. Else:
/// `upstream_error` and `upstream returned <status>`.
fn provider_error(body: &[u8], status: u16, secrets: &[String]) -> (String, String) {
    let v: Option<Value> = serde_json::from_slice(body).ok();
    let err = v.as_ref().and_then(|v| v.get("error"));
    let word = |k: &str| err.and_then(|e| e.get(k)).and_then(Value::as_str);
    let code = [word("code"), word("type")]
        .into_iter()
        .flatten()
        .find(|c| is_code_word(c))
        .filter(|c| may_relay(c, secrets))
        .unwrap_or("upstream_error");
    let message = match word("message") {
        Some(m) => {
            let clean = redact_all(m, secrets);
            truncate_utf8(&clean, MAX_ERROR_MESSAGE_BYTES).to_string()
        }
        None => format!("upstream returned {status}"),
    };
    (code.to_string(), message)
}

/// The error word for an HTTP error status that a provider sends as its code
/// in a 200 stream, as OpenRouter does. The words are the error types of the
/// Anthropic API (https://platform.claude.com/docs/en/api/errors), which the
/// client classifies.
fn status_word(status: u16) -> Option<&'static str> {
    Some(match status {
        400 => "invalid_request_error",
        401 => "authentication_error",
        402 => "billing_error",
        403 => "permission_error",
        404 => "not_found_error",
        413 => "request_too_large",
        429 => "rate_limit_error",
        500..=599 => "api_error",
        _ => return None,
    })
}

/// The fields that an SSE error event gets from the `error` value of the
/// provider. Each one is absent when the provider sent no usable value.
///
/// - `provider_code`: the code, a short word or a whole number.
/// - `provider_type`: the type, a short word.
/// - `type`: one word to classify the error by. The code, or the word for its
///   HTTP status, or else the type. A client that knows only `code` and `type`
///   finds the class here, because `code` stays `upstream_error`.
fn provider_fields(error: &Value, secrets: &[String]) -> serde_json::Map<String, Value> {
    let safe = |s: &str| is_code_word(s) && may_relay(s, secrets);
    let code = error.get("code").and_then(|c| {
        let text = match c {
            Value::String(s) => s.clone(),
            Value::Number(n) if n.is_u64() => n.to_string(),
            _ => return None,
        };
        safe(&text).then_some((c, text))
    });
    let kind = error.get("type").and_then(Value::as_str);
    let kind = kind.filter(|t| safe(t));
    let word = match &code {
        Some((_, text)) if text.bytes().all(|b| b.is_ascii_digit()) => {
            text.parse().ok().and_then(status_word)
        }
        Some((_, text)) => Some(text.as_str()),
        None => None,
    };
    let mut out = serde_json::Map::new();
    if let Some(word) = word.or(kind) {
        out.insert("type".into(), json!(word));
    }
    if let Some((raw, _)) = &code {
        out.insert("provider_code".into(), (*raw).clone());
    }
    if let Some(kind) = kind {
        out.insert("provider_type".into(), json!(kind));
    }
    out
}

/// Map a non-2xx upstream reply to a bounded JSON error (S07). A 4xx or 5xx
/// keeps its status and `retry-after`, because the client classifies the
/// error by them (rate limit, billing, auth, context length). Any other
/// status (a redirect) gets 502. The proxy reads at most
/// `MAX_ERROR_BODY_BYTES` of the body, in at most `ERROR_BODY_READ_TIME`.
async fn upstream_status_error(r: reqwest::Response, mut secrets: Vec<String>) -> Response {
    let upstream = r.status();
    let status = if upstream.is_client_error() || upstream.is_server_error() {
        upstream
    } else {
        StatusCode::BAD_GATEWAY
    };
    let retry_after = r.headers().get("retry-after").cloned();
    extend_url_secrets(&mut secrets, r.url());
    let body = read_capped(r, MAX_ERROR_BODY_BYTES, ERROR_BODY_READ_TIME).await;
    let n = upstream.as_u16();
    let (code, message) = provider_error(&body, n, &secrets);
    log(&format!("upstream returned {n}"));
    let mut resp = json_response(
        status,
        json!({"error": {
            "code": code,
            "type": "upstream_error",
            "message": message,
            "upstream_status": n,
        }}),
    );
    if let Some(v) = retry_after {
        resp.headers_mut().insert("retry-after", v);
    }
    resp.headers_mut()
        .insert("x-delta-proxy", HeaderValue::from_static("1"));
    resp
}

/// Middleware: every route behind it needs a single valid `X-Delta-Proxy-Key`.
/// A failure logs nothing about the presented key. The handlers get the `KeyId`
/// of the key as an extension.
async fn require_proxy_key(
    State(app): State<Arc<App>>,
    mut req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let mut keys = req.headers().get_all(PROXY_KEY_HEADER).iter();
    let presented = match (keys.next(), keys.next()) {
        (Some(v), None) => v.as_bytes(),
        _ => {
            return error_response(
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "missing or invalid X-Delta-Proxy-Key",
            );
        }
    };
    if match_proxy_key(&app.cfg.proxy_keys, presented).is_none() {
        return error_response(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "missing or invalid X-Delta-Proxy-Key",
        );
    }
    let id = KeyId::of(presented);
    req.extensions_mut().insert(id);
    next.run(req).await
}

/// Resolve the upstream for a request, or a 400 `bad_upstream` / `bad_headers` response.
fn resolve(app: &App, headers: &HeaderMap, key: &KeyId) -> Result<Target, Response> {
    let mut target = resolve_target(
        app.cfg.upstream_url.as_deref(),
        app.cfg.upstream_key.as_deref(),
        headers,
        &app.cfg.header_deny,
        &app.cfg.tenant_headers,
        key,
    )
    .map_err(|e| match e {
        TargetError::BadUpstream(m) => error_response(StatusCode::BAD_REQUEST, "bad_upstream", &m),
        TargetError::BadHeaders(m) => error_response(StatusCode::BAD_REQUEST, "bad_headers", &m),
    })?;
    let allowed = &app.cfg.upstream_allow_private_hosts;
    target.private_allowed = is_private_allowed(&target.url, allowed);
    // An IP literal host skips the DNS resolver, so check it here (S03).
    check_upstream_host(&target.url, allowed)
        .map_err(|e| error_response(StatusCode::BAD_REQUEST, "bad_upstream", &e))?;
    Ok(target)
}

async fn healthz() -> impl IntoResponse {
    axum::Json(json!({"ok": true}))
}

/// Plain passthrough: forward the body as is and stream the response back.
async fn passthrough(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    axum::Extension(key): axum::Extension<KeyId>,
    body: Bytes,
) -> Response {
    let target = match resolve(&app, &headers, &key) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let secrets = collect_target_secrets(&target);
    let res = app
        .client_for(&target)
        .post(&target.url)
        .headers(target.headers)
        .body(body)
        .send()
        .await;
    match res {
        Ok(r) if r.status().is_success() => stream_response(r),
        Ok(r) => upstream_status_error(r, secrets).await,
        Err(e) => upstream_send_error(e),
    }
}

fn stream_response(r: reqwest::Response) -> Response {
    let status = r.status();
    let content_type = r
        .headers()
        .get("content-type")
        .cloned()
        .unwrap_or_else(|| HeaderValue::from_static("text/event-stream"));
    let stream = r.bytes_stream().map(|c| c.map_err(std::io::Error::other));
    let mut resp = Response::builder()
        .status(status)
        .header("content-type", content_type)
        .header("cache-control", "no-cache")
        .header("x-accel-buffering", "no")
        .body(Body::from_stream(stream))
        .unwrap();
    resp.headers_mut()
        .insert("x-delta-proxy", HeaderValue::from_static("1"));
    resp
}

fn json_response(status: StatusCode, body: Value) -> Response {
    (status, axum::Json(body)).into_response()
}

fn conflict(code: &str, length: Option<usize>) -> Response {
    let mut body = json!({"error": {"code": code, "type": "delta_conflict"}});
    // Never return prefix_hash: it is the only check on continue (S13).
    if let Some(len) = length {
        body["prefix_len"] = json!(len);
    }
    json_response(StatusCode::CONFLICT, body)
}

fn image_refs(messages: &[Value]) -> HashSet<cache::Id> {
    let parts = messages.iter().filter_map(|m| m.get("content")?.as_array());
    let hash = |p: &Value| match p.get("type")?.as_str()? {
        "image_ref" => cache::parse_id(p.get("sha256")?.as_str()?),
        _ => None,
    };
    parts.flatten().filter_map(hash).collect()
}

/// Decode and check the uploads. They are visible to this turn only, until
/// its commit.
fn read_uploads(media: Vec<MediaIn>) -> Result<Vec<Arc<Image>>, &'static str> {
    let read = |m: MediaIn| {
        let image = Image::new(m.data_b64, &m.media_type).ok_or("bad base64")?;
        match cache::parse_id(&m.sha256) {
            Some(id) if id == image.id => Ok(image),
            _ => Err("media sha256 mismatch"),
        }
    };
    media.into_iter().map(read).collect()
}

struct Prepared {
    turn: cache::Turn,
    uploads: Vec<Arc<Image>>,
    history: History,
    hash: PrefixHash,
    body: cache::Body,
}

/// Check the prefix, add the new messages, and build the provider body.
fn prepare(
    app: &App,
    req: DeltaRequest,
    mut turn: cache::Turn,
    mut uploads: Vec<Arc<Image>>,
) -> Result<Prepared, Response> {
    let mut history = History::new();
    let mut hash = PrefixHash::default();
    if req.resumes() {
        let Some(stored) = turn.history.take() else {
            return Err(conflict("session_unknown", None));
        };
        let Some(prefix) = stored.get(..req.prefix_len) else {
            return Err(conflict("prefix_mismatch", Some(stored.len())));
        };
        prefix.iter().for_each(|m| hash.add(m));
        if hash.hex() != req.prefix_hash {
            return Err(conflict("prefix_mismatch", Some(stored.len())));
        }
        history.extend_from_slice(prefix);
    }
    for image in &mut uploads {
        let kind = image.media_type().to_string();
        *image = app.cache.intern(&turn, image.clone());
        turn.media.insert(image.id, (kind, image.clone()));
    }
    for m in req.messages {
        let m = Msg::new(m, &turn.media, &|i| app.cache.intern(&turn, i))
            .map_err(|e| error_response(StatusCode::UNPROCESSABLE_ENTITY, "media_missing", &e))?;
        hash.add(&m);
        history.push(m);
    }
    let mut fields = serde_json::Map::new();
    fields.insert("model".into(), json!(req.model.unwrap_or_default()));
    fields.insert("messages".into(), Value::Null);
    fields.insert("stream".into(), json!(true));
    fields.insert("stream_options".into(), json!({"include_usage": true}));
    fields.extend(req.rest);
    let (mut json, mut at) = (vec![], 0);
    cache::write_object(&mut json, &fields, |out, k, _| {
        let messages = k == "messages";
        if messages {
            at = out.len();
        }
        messages
    });
    let body = cache::Body::new(&json[..at], &history, &json[at..]);
    Ok(Prepared {
        turn,
        uploads,
        history,
        hash,
        body,
    })
}

/// Run CPU work of a turn outside the async threads (T1).
async fn blocking<T: Send + 'static>(
    f: impl FnOnce() -> T + Send + 'static,
) -> Result<T, Response> {
    tokio::task::spawn_blocking(f).await.map_err(|_| {
        log("panic in a turn");
        let status = StatusCode::INTERNAL_SERVER_ERROR;
        error_response(status, "internal_error", "the proxy failed")
    })
}

#[derive(Default)]
struct AssistantAccumulator {
    role: Option<String>,
    assistant: Option<Value>,
    /// The upstream sent `[DONE]` or a `finish_reason`. A clean EOF alone
    /// can be a cut reply, so only a complete reply is committed.
    complete: bool,
    /// The upstream sent `[DONE]`.
    done: bool,
}

impl AssistantAccumulator {
    fn ensure_assistant(&mut self) -> &mut Value {
        let role = self.role.as_deref().unwrap_or("assistant");
        self.assistant
            .get_or_insert_with(|| json!({"role": role, "content": ""}))
    }

    /// Apply one stream delta. Err: the upstream sent a tool call `index` at
    /// or over `MAX_TOOL_CALLS` (S04). Text appends in place, not with a
    /// copy of the whole string on each chunk (S10).
    fn apply_delta(&mut self, delta: &Value) -> Result<(), &'static str> {
        if let Some(role) = delta
            .get("role")
            .and_then(|r| r.as_str())
            .filter(|r| !r.is_empty())
        {
            self.role = Some(role.to_string());
            if let Some(a) = self.assistant.as_mut() {
                a["role"] = json!(role);
            }
        }
        for key in ["content", "reasoning_content"] {
            if let Some(c) = delta
                .get(key)
                .and_then(|c| c.as_str())
                .filter(|c| !c.is_empty())
            {
                let a = self.ensure_assistant();
                append_str(&mut a[key], c);
            }
        }
        if let Some(calls) = delta
            .get("tool_calls")
            .and_then(|t| t.as_array())
            .filter(|a| !a.is_empty())
        {
            let a = self.ensure_assistant();
            let arr = a
                .as_object_mut()
                .unwrap()
                .entry("tool_calls")
                .or_insert_with(|| json!([]));
            if let Some(arr) = arr.as_array_mut() {
                for call in calls {
                    let idx = call.get("index").and_then(|i| i.as_u64()).unwrap_or(0);
                    if idx >= MAX_TOOL_CALLS as u64 {
                        return Err("tool call index over the cap");
                    }
                    let idx = idx as usize;
                    while arr.len() <= idx {
                        arr.push(json!({"id":"","type":"function","function":{"name":"","arguments":""}}));
                    }
                    if let Some(id) = call
                        .get("id")
                        .and_then(|i| i.as_str())
                        .filter(|id| !id.is_empty())
                    {
                        arr[idx]["id"] = json!(id);
                    }
                    if let Some(ty) = call
                        .get("type")
                        .and_then(|t| t.as_str())
                        .filter(|ty| !ty.is_empty())
                    {
                        arr[idx]["type"] = json!(ty);
                    }
                    for field in ["name", "arguments"] {
                        if let Some(part) = call
                            .get("function")
                            .and_then(|f| f.get(field))
                            .and_then(|n| n.as_str())
                            .filter(|n| !n.is_empty())
                        {
                            append_str(&mut arr[idx]["function"][field], part);
                        }
                    }
                }
            }
        }
        Ok(())
    }
}

/// Append `part` to a JSON string in place. A non-string becomes `part`.
fn append_str(slot: &mut Value, part: &str) {
    match slot {
        Value::String(s) => s.push_str(part),
        other => *other = Value::String(part.to_string()),
    }
}

/// The value of an SSE `data:` line.
fn sse_data(line: &str) -> Option<&str> {
    Some(line.trim().strip_prefix("data:")?.trim())
}

/// True when `data` is the start of a JSON value with no end.
fn is_cut_json(data: &str) -> bool {
    let read = serde_json::from_str::<serde::de::IgnoredAny>(data);
    !data.is_empty() && read.is_err_and(|e| e.is_eof())
}

/// Apply one SSE line. Ok(false): its data is not JSON, so it can be a part of
/// an event with more `data:` lines. Err: the fault of a reply that breaks a cap
/// or holds an error event.
fn apply_sse_line(
    line: &str,
    usage: &mut Option<Value>,
    acc: &mut AssistantAccumulator,
) -> Result<bool, StreamFault> {
    match sse_data(line) {
        Some(data) => apply_sse_data(data, usage, acc),
        None => Ok(true),
    }
}

/// `apply_sse_line` for the data of a line, or of an event with its lines joined.
fn apply_sse_data(
    data: &str,
    usage: &mut Option<Value>,
    acc: &mut AssistantAccumulator,
) -> Result<bool, StreamFault> {
    if data.is_empty() {
        return Ok(true);
    }
    if data == "[DONE]" {
        acc.complete = true;
        acc.done = true;
        return Ok(true);
    }
    let Ok(v) = serde_json::from_str::<Value>(data) else {
        return Ok(false);
    };
    // Some providers send `"error": null` on normal chunks.
    if let Some(error) = v.get("error").filter(|e| !e.is_null()) {
        let why = "the provider sent an error event";
        return Err(("upstream_error", why, Some(error.clone())));
    }
    if let Some(u) = v.get("usage") {
        if !u.is_null() {
            *usage = Some(u.clone());
        }
    }
    if let Some(choice) = v.get("choices").and_then(|c| c.get(0)) {
        if let Some(delta) = choice.get("delta") {
            acc.apply_delta(delta)
                .map_err(|why| ("upstream_error", why, None))?;
        }
        if choice
            .get("finish_reason")
            .is_some_and(|f| !f.is_null() && f != "")
        {
            acc.complete = true;
        }
    }
    Ok(true)
}

/// The wait for the end of the upstream body after `[DONE]`. A client that
/// missed a `delta.done` waits only 250 ms there, with the save included.
const DONE_GRACE: Duration = Duration::from_millis(100);

async fn delta(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    axum::Extension(progress): axum::Extension<Arc<monitor::Progress>>,
    axum::Extension(key): axum::Extension<KeyId>,
    body: Bytes,
) -> Response {
    // A large body would block an async thread (T1).
    let mut req: DeltaRequest = match blocking(move || serde_json::from_slice(&body)).await {
        Ok(Ok(req)) => req,
        Ok(Err(_)) => return error_response(StatusCode::BAD_REQUEST, "bad_envelope", "bad JSON"),
        Err(e) => return e,
    };
    if req.canon != 0 && req.canon != 1 {
        return json_response(
            StatusCode::BAD_REQUEST,
            json!({"error": {"code": "bad_envelope", "message": "unknown canon"}}),
        );
    }
    if req.session_id.is_empty() {
        return json_response(
            StatusCode::BAD_REQUEST,
            json!({"error": {"code": "bad_envelope", "message": "session_id required"}}),
        );
    }
    // The delta route parses an SSE reply to commit the turn. A JSON reply
    // would corrupt the body and commit no assistant message.
    if req.stream == Some(false) {
        return error_response(
            StatusCode::BAD_REQUEST,
            "bad_envelope",
            "stream must be true",
        );
    }

    let target = match resolve(&app, &headers, &key) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let session_ttl = ttl_header(&headers, "x-delta-session-ttl", app.cfg.session_ttl);
    let media_ttl = ttl_header(&headers, "x-delta-media-ttl", app.cfg.media_ttl);

    let media = std::mem::take(&mut req.media);
    let uploads = match blocking(move || read_uploads(media)).await {
        Ok(Ok(uploads)) => uploads,
        Ok(Err(e)) => return error_response(StatusCode::BAD_REQUEST, "bad_envelope", e),
        Err(e) => return e,
    };
    let mut refs = image_refs(&req.messages);
    uploads.iter().for_each(|i| {
        refs.remove(&i.id);
    });
    let ttl = [session_ttl, media_ttl];
    let turn = app
        .cache
        .begin(&target.tenant, &req.session_id, req.resumes(), refs, ttl)
        .await;
    let turn_id = std::mem::take(&mut req.turn_id);
    let app2 = app.clone();
    let prepared = blocking(move || prepare(&app2, req, turn, uploads)).await;
    let Prepared {
        turn,
        uploads,
        mut history,
        mut hash,
        body,
    } = match prepared {
        Ok(Ok(p)) => p,
        Ok(Err(e)) | Err(e) => return e,
    };
    progress.rebuilt(body.len);
    // A full resend has about this size and must fit (P5).
    let limit = app.cfg.max_body_mb << 20;
    if body.len > limit / 4 * 3 {
        log("WARNING: a session is above 75 % of max_body_mb");
    }

    let secrets = collect_target_secrets(&target);
    let res = app
        .client_for(&target)
        .post(&target.url)
        .headers(target.headers)
        .body(reqwest::Body::wrap(body))
        .send()
        .await;
    let r = match res {
        Ok(r) => r,
        Err(e) => return upstream_send_error(e),
    };
    if !r.status().is_success() {
        drop(turn);
        return upstream_status_error(r, secrets).await;
    }

    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(32);
    tokio::spawn(async move {
        let mut stream = r.bytes_stream();
        let mut sse = SseReader::default();
        let mut newlines: u8 = 2;
        let mut total = 0usize;
        // Set once, so that more bytes after `[DONE]` do not move it.
        let mut done_end: Option<tokio::time::Instant> = None;
        loop {
            let grace =
                tokio::time::sleep_until(done_end.unwrap_or_else(tokio::time::Instant::now));
            let item = tokio::select! {
                biased;
                _ = tx.closed() => return progress.fail(),
                _ = grace, if done_end.is_some() => {
                    log("the upstream did not close after [DONE]");
                    break;
                }
                item = stream.next() => item,
            };
            let last = item.is_none();
            let read = match item {
                None => sse.end(),
                Some(Ok(bytes)) => {
                    total = total.saturating_add(bytes.len());
                    // Check the caps before the bytes go to the client (S04, S10).
                    match total > app.cfg.max_response_bytes {
                        true => {
                            let why = "the reply is over the size cap";
                            Err(("upstream_too_large", why, None))
                        }
                        false => sse.feed(&bytes),
                    }
                }
                Some(Err(e)) if e.is_timeout() => Err(("upstream_timeout", "no more bytes", None)),
                Some(Err(_)) => Err(("upstream_error", "the connection failed", None)),
            };
            if let Err((code, why, error)) = &read {
                log(&format!("upstream stream {code}: {why}"));
                if !sse.acc.complete {
                    progress.fail();
                    drop(turn);
                    let fields = error.as_ref().map(|e| provider_fields(e, &secrets));
                    return fail_stream(&tx, newlines, code, fields.unwrap_or_default()).await;
                }
            }
            // After a complete reply a fault only ends the stream (P3).
            let bytes = sse.take(last && read.is_ok());
            newlines = trailing_newlines_after(newlines, &bytes);
            if !bytes.is_empty() && tx.send(Ok(bytes)).await.is_err() {
                return progress.fail();
            }
            if last || read.is_err() {
                break;
            }
            if sse.acc.done {
                done_end.get_or_insert_with(|| tokio::time::Instant::now() + DONE_GRACE);
            }
        }
        if tx.is_closed() {
            return progress.fail();
        }
        let SseReader { acc, usage, .. } = sse;
        if let Some(a) = acc.assistant {
            let m = Msg::new(a, &cache::Media::new(), &|i| i).expect("no image_ref in a reply");
            hash.add(&m);
            history.push(m);
        }
        let len = history.len();
        let (stored, cache_durable) = app.cache.commit(turn, history, uploads).await;
        // With an empty prefix the client sends the full history again (P4).
        let done = DeltaDone {
            kind: "delta.done",
            turn_id,
            prefix_hash: if stored { hash.hex() } else { String::new() },
            prefix_len: if stored { len } else { 0 },
            usage,
            cache_durable,
        };
        let line = sse_event(newlines, &serde_json::to_string(&done).unwrap());
        let _ = tx.send(Ok(Bytes::from(line))).await;
    });

    let out_stream = tokio_stream::wrappers::ReceiverStream::new(rx);
    Response::builder()
        .status(StatusCode::OK)
        .header("content-type", "text/event-stream")
        .header("cache-control", "no-cache")
        .header("x-accel-buffering", "no")
        .header("x-delta-proxy", "1")
        .body(Body::from_stream(out_stream))
        .unwrap()
}

/// Why a stream failed: the fixed error code for the client, the log text, and
/// the `error` value of a provider error event. That value can hold a secret:
/// only `provider_fields` may read it for the client, and the log never has it.
type StreamFault = (&'static str, &'static str, Option<Value>);

/// Reads the SSE lines of a reply. It holds back an incomplete line, and a
/// `data:` line with cut JSON until the end of its event, because these can be
/// an error event with a secret. After the reply is complete it holds back each
/// line that is not in `acc` until the end of its event, so that an error event
/// is not forwarded (P3).
#[derive(Default)]
struct SseReader {
    buf: Vec<u8>,
    /// The bytes of `buf` that the client already has.
    sent: usize,
    /// The start of the current line and of the current event in `buf`.
    line: usize,
    event: usize,
    /// The start of the first line of the current event with cut JSON. The next
    /// `data:` lines of the event can complete it.
    part: Option<usize>,
    usage: Option<Value>,
    acc: AssistantAccumulator,
}
impl SseReader {
    /// Err: a line, or an event from `part` on, is over `MAX_SSE_LINE_BYTES`, or
    /// `apply_sse_line` failed.
    fn feed(&mut self, bytes: &[u8]) -> Result<(), StreamFault> {
        const LONG_LINE: StreamFault = (
            "upstream_too_large",
            "an SSE line or event is over the size cap",
            None,
        );
        // Only the new bytes can hold the end of the line.
        let mut from = self.buf.len();
        self.buf.extend_from_slice(bytes);
        while let Some(n) = self.buf[from..].iter().position(|b| *b == b'\n') {
            let end = from + n;
            if end - self.part.unwrap_or(self.line) > MAX_SSE_LINE_BYTES {
                return Err(LONG_LINE);
            }
            let stored = self.apply(end)?;
            let blank = self.buf[self.line..end].trim_ascii().is_empty();
            if blank {
                self.end_event(end)?;
            }
            from = end + 1;
            self.line = from;
            // A line in `acc` is good: never hold it back. The read can end before
            // the blank line, and the client must have the text that is stored.
            if blank || stored && self.acc.complete {
                self.event = from;
            }
        }
        match self.buf.len() - self.part.unwrap_or(self.line) > MAX_SSE_LINE_BYTES {
            true => Err(LONG_LINE),
            false => Ok(()),
        }
    }
    /// Apply the current line, which ends at `end`. After a line that sets
    /// `part`, `end_event` applies the lines. Only cut JSON sets it: more lines
    /// cannot make JSON of any other data, and with no blank line between the
    /// events the text after it would wait for the end of the body. True: this
    /// is a `data:` line, and `acc` has it.
    fn apply(&mut self, end: usize) -> Result<bool, StreamFault> {
        if self.part.is_some() {
            return Ok(false);
        }
        let line = String::from_utf8_lossy(&self.buf[self.line..end]);
        let known = apply_sse_line(&line, &mut self.usage, &mut self.acc)?;
        let data = sse_data(&line);
        if !known && data.is_some_and(is_cut_json) {
            self.part = Some(self.line);
        }
        Ok(known && data.is_some())
    }
    /// The end of an event: join its `data:` lines from `part` on, as an SSE
    /// client does. If that is not JSON, apply each line alone. A line that is
    /// cut JSON is a fault: the client cannot use it, and it can hold a secret.
    fn end_event(&mut self, end: usize) -> Result<(), StreamFault> {
        let Some(start) = self.part.take() else {
            return Ok(());
        };
        let text = String::from_utf8_lossy(&self.buf[start..end]);
        let parts: Vec<&str> = text.lines().filter_map(sse_data).collect();
        let (usage, acc) = (&mut self.usage, &mut self.acc);
        if parts.len() > 1 && apply_sse_data(&parts.join("\n"), usage, acc)? {
            return Ok(());
        }
        for data in parts {
            if !apply_sse_data(data, usage, acc)? && is_cut_json(data) {
                return Err(("upstream_error", "an SSE event has cut JSON", None));
            }
        }
        Ok(())
    }
    /// The end of the upstream body. The last line can have no newline.
    fn end(&mut self) -> Result<(), StreamFault> {
        self.apply(self.buf.len())?;
        self.end_event(self.buf.len())?;
        match self.acc.complete {
            true => Ok(()),
            false => Err((
                "upstream_error",
                "the reply ended with no [DONE] and no finish_reason",
                None,
            )),
        }
    }
    /// The bytes to forward now.
    fn take(&mut self, all: bool) -> Bytes {
        let end = match (all, self.acc.complete) {
            (true, _) => self.buf.len(),
            (false, true) => self.event.max(self.sent),
            (false, false) => self.part.unwrap_or(self.line),
        };
        let out = Bytes::copy_from_slice(&self.buf[self.sent..end]);
        self.sent = end;
        let done = self.sent.min(self.line);
        self.buf.drain(..done);
        self.sent -= done;
        self.line -= done;
        self.event = self.event.saturating_sub(done);
        // `part` is never before `sent`: its lines are held back.
        self.part = self.part.map(|part| part - done);
        out
    }
}

/// The count of `\n` (0, 1 or 2) at the end of the stream after `bytes`.
fn trailing_newlines_after(before: u8, bytes: &[u8]) -> u8 {
    let mut nl = 0u8;
    for &b in bytes.iter().rev() {
        if b == b'\n' {
            nl = nl.saturating_add(1).min(2);
        } else if b != b'\r' {
            return nl;
        }
    }
    before.saturating_add(nl).min(2)
}

/// One SSE `data:` event. `trailing_newlines` is the count of `\n` at the
/// end of the bytes sent so far (0, 1 or 2): the event starts after a blank line.
fn sse_event(trailing_newlines: u8, data: &str) -> String {
    let sep = match trailing_newlines {
        0 => "\n\n",
        1 => "\n",
        _ => "",
    };
    format!("{sep}data: {data}\n\n")
}

/// End a delta stream on failure: one SSE error event with a fixed code and
/// the `fields` of the provider (see `provider_fields`), then a stream error,
/// so the client sees the failure and no `delta.done`.
async fn fail_stream(
    tx: &tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
    trailing_newlines: u8,
    code: &'static str,
    fields: serde_json::Map<String, Value>,
) {
    let mut error = fields;
    error.insert("code".into(), json!(code));
    error.insert("message".into(), json!("upstream stream failed"));
    let event = json!({"error": error});
    let _ = tx
        .send(Ok(Bytes::from(sse_event(
            trailing_newlines,
            &event.to_string(),
        ))))
        .await;
    // hyper drops a written frame when the body error comes in the same
    // poll. Wait (bounded) until the body took the event, then let it flush.
    for _ in 0..200 {
        if tx.is_closed() || tx.capacity() == tx.max_capacity() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    tokio::time::sleep(Duration::from_millis(50)).await;
    let _ = tx.send(Err(std::io::Error::other(code))).await;
}

fn build_router(app: Arc<App>) -> Router {
    let max_body = app.cfg.max_body_mb * 1024 * 1024;
    let protected = Router::new()
        .route("/v1/chat/completions", post(passthrough))
        .route("/v1/delta/chat/completions", post(delta))
        .route_layer(axum::middleware::from_fn_with_state(
            app.monitor.clone(),
            monitor::track,
        ))
        .route_layer(axum::middleware::from_fn_with_state(
            app.clone(),
            require_proxy_key,
        ));
    Router::new()
        .route("/healthz", get(healthz))
        .route(
            "/readyz",
            // A cache fault never stops the service (O4).
            get(|| async { StatusCode::OK }),
        )
        .merge(protected)
        .layer(axum::extract::DefaultBodyLimit::max(max_body))
        .layer(tower_http::decompression::RequestDecompressionLayer::new())
        .with_state(app)
}

/// The upstream HTTP client. `read_timeout` ends a stall (no bytes for the
/// idle time, headers or body). `timeout` caps one request end to end.
///
/// Every host name goes through `GuardedResolver` with `lookup`, which
/// refuses a blocked address when `guard` is true. `no_proxy`: an
/// `HTTP_PROXY` env var must not move the DNS lookup out of the guard.
fn build_http_client(cfg: &Config, lookup: Lookup, guard: bool) -> reqwest::Client {
    let resolver = GuardedResolver::new(lookup, !guard);
    reqwest::Client::builder()
        .dns_resolver(Arc::new(resolver))
        .no_proxy()
        .connect_timeout(Duration::from_secs(15))
        .read_timeout(cfg.upstream_idle_timeout)
        .timeout(cfg.upstream_total_timeout)
        // Never follow an upstream redirect: it could carry Authorization elsewhere.
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("http client")
}

/// Scheme, host and path only: the user part and the query can hold a key.
fn public_url(url: &str) -> String {
    let Ok(u) = reqwest::Url::parse(url) else {
        return "(invalid URL)".into();
    };
    format!("{}{}", u.origin().ascii_serialization(), u.path())
}

/// Resolve the home dir, make its layout, and load the config. Prints each
/// startup note. Never prints a key value.
fn startup(env: &dyn Fn(&str) -> Option<String>) -> Result<(Config, u16, std::fs::File), String> {
    let home_dir = home::resolve_home(env)?;
    eprintln!("delta-proxy home: {}", home_dir.display());
    for note in home::init_home(&home_dir)? {
        eprintln!("delta-proxy: {note}");
    }
    let (cfg, port, notes) = config::load_config(&home_dir, env)?;
    for note in notes {
        eprintln!("delta-proxy: {note}");
    }
    let lock = cache::lock_home(&cfg.cache.home, Duration::from_secs(30))
        .map_err(|e| format!("cannot lock {}: {e}", home_dir.display()))?;
    if let Some(u) = &cfg.upstream_url {
        eprintln!("delta-proxy: default upstream {}", public_url(u));
    }
    Ok((cfg, port, lock))
}

mod offline;

async fn stop_signal() {
    use tokio::signal::unix::{signal, SignalKind};
    let mut term = signal(SignalKind::terminate()).expect("signal handler");
    let mut int = signal(SignalKind::interrupt()).expect("signal handler");
    tokio::select! {
        _ = term.recv() => {}
        _ = int.recv() => {}
    }
}

/// The longest time that a client can take no bytes of a reply.
const SEND_LIMIT: Duration = Duration::from_secs(120);

fn send_limit() -> Duration {
    #[cfg(debug_assertions)] // For the stalled client test.
    if let Some(ms) = std::env::var("DELTA_PROXY_SEND_LIMIT_MS")
        .ok()
        .and_then(|v| v.parse().ok())
    {
        return Duration::from_millis(ms);
    }
    SEND_LIMIT
}

/// Accepts connections with a limit for each write. Without it, a client that
/// stops reading but stays connected holds its turn and its session forever.
/// At the limit the connection closes, as if the client had left.
struct LimitedListener(tokio::net::TcpListener, Duration);
impl axum::serve::Listener for LimitedListener {
    type Io = LimitedStream;
    type Addr = std::net::SocketAddr;
    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        let (io, addr) = axum::serve::Listener::accept(&mut self.0).await;
        let (limit, stall) = (self.1, None);
        (LimitedStream { io, limit, stall }, addr)
    }
    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.0.local_addr()
    }
}
struct LimitedStream {
    io: tokio::net::TcpStream,
    limit: Duration,
    /// Runs while the socket takes no bytes.
    stall: Option<Pin<Box<tokio::time::Sleep>>>,
}
impl LimitedStream {
    fn check<T>(&mut self, cx: &mut Context, out: Poll<io::Result<T>>) -> Poll<io::Result<T>> {
        if out.is_ready() {
            self.stall = None;
            return out;
        }
        let limit = self.limit;
        let stall = self
            .stall
            .get_or_insert_with(|| Box::pin(tokio::time::sleep(limit)));
        stall.as_mut().poll(cx).map(|()| {
            log("a client took no bytes: connection closed");
            Err(io::ErrorKind::TimedOut.into())
        })
    }
}
impl AsyncRead for LimitedStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context,
        buf: &mut ReadBuf,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}
impl AsyncWrite for LimitedStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let out = Pin::new(&mut self.io).poll_write(cx, buf);
        self.check(cx, out)
    }
    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context,
        bufs: &[io::IoSlice],
    ) -> Poll<io::Result<usize>> {
        let out = Pin::new(&mut self.io).poll_write_vectored(cx, bufs);
        self.check(cx, out)
    }
    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }
    // TCP has no buffer here, so these two never wait.
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// The longest wait for active turns after a stop signal. launchd on macOS 27
/// changes a larger `ExitTimeOut` to 60 s, and then sends SIGKILL. So this wait
/// and `SAVE_LIMIT` together must stay below the limit in the service file.
const TURN_LIMIT: Duration = Duration::from_secs(if cfg!(target_os = "macos") { 40 } else { 120 });
/// The longest wait for unsaved entries after `TURN_LIMIT`.
const SAVE_LIMIT: Duration = Duration::from_secs(15);

/// Serve until `stop`. Then refuse new turns, wait for the active turns, then
/// for the unsaved entries, and return the last log line (O2).
async fn serve(
    listener: tokio::net::TcpListener,
    app: Arc<App>,
    stop: impl std::future::Future<Output = ()> + Send + 'static,
) -> String {
    let (tx, rx) = tokio::sync::oneshot::channel();
    let signal = async move {
        stop.await;
        log("stopping: no new turns");
        let _ = tx.send(());
    };
    let listener = LimitedListener(listener, send_limit());
    let server = axum::serve(listener, build_router(app.clone())).with_graceful_shutdown(signal);
    let limit = async {
        // An error means that the server ended: its own arm wins then.
        let _ = rx.await;
        tokio::time::sleep(TURN_LIMIT).await;
    };
    tokio::select! {
        r = server.into_future() => r.expect("serve"),
        _ = limit => {}
    }
    let turns = app.monitor.turns();
    let (sessions, bytes) = app.cache.flush(SAVE_LIMIT).await;
    format!("stopped: lost active_turns={turns} unsaved_sessions={sessions} unsaved_bytes={bytes}")
}

const USAGE: &str = "\
Usage:
  delta-proxy                            Start the server
  delta-proxy monitor [--once]           Show the running server
  delta-proxy cache status|purge|reset   Show or delete the stored sessions
  delta-proxy version [--json]           Show the version
  delta-proxy help                       Show this text";

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().is_some_and(|a| a == "cache") {
        if offline::run(&args[1..]).is_err() {
            eprintln!("Cache operation failed. Check arguments, config, locks and store identity.");
            std::process::exit(1);
        }
        return;
    }
    if args.first().is_some_and(|a| a == "monitor") {
        if args.len() > 2 || args.get(1).is_some_and(|a| a != "--once") {
            eprintln!("Usage: delta-proxy monitor [--once]");
            std::process::exit(2);
        }
        if let Err(e) = monitor::command(args.len() == 2) {
            eprintln!("delta-proxy monitor: {e}");
            std::process::exit(1);
        }
        return;
    }
    let known = |list: &[&str]| args.first().is_some_and(|a| list.contains(&a.as_str()));
    if known(&["--help", "-h", "help"]) {
        println!("{USAGE}");
        return;
    }
    let plain = args
        .get(1..)
        .unwrap_or_default()
        .iter()
        .all(|a| a == "--json");
    if let Some(out) = version::output_for(&args, &version::BUILD).filter(|_| plain) {
        println!("{out}");
        return;
    }
    // A typing error must not start a server on the live home.
    if !args.is_empty() {
        eprintln!("{USAGE}");
        std::process::exit(2);
    }

    let env = |k: &str| std::env::var(k).ok();
    let (cfg, port, _lock) = match startup(&env) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("delta-proxy: {e}");
            std::process::exit(1);
        }
    };

    // The port opens before the store, so a slow disk does not delay it (O1).
    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let listener = match tokio::net::TcpListener::bind(addr).await {
        Ok(listener) => listener,
        Err(e) => {
            eprintln!("delta-proxy: cannot open port {port} on 127.0.0.1: {e}");
            std::process::exit(1);
        }
    };
    let store = cache::open_store(&cfg.cache);
    let app = Arc::new(App::new(cfg, system_lookup(), store).expect("disk thread"));
    if let Err(e) = monitor::start(app.clone()) {
        eprintln!("delta-proxy monitor unavailable: {e}");
    }
    eprintln!("delta-proxy listening on http://{addr}");
    let lost = serve(listener, app, stop_signal()).await;
    // Directly, because the process ends before the log thread writes.
    let _ = writeln!(std::io::stderr(), "delta-proxy: {lost}");
    std::process::exit(0);
}

#[cfg(test)]
mod tests {
    use super::*;
    use sha2::{Digest, Sha256};

    fn sha256_hex(bytes: &[u8]) -> String {
        let mut h = Sha256::new();
        h.update(bytes);
        hex::encode(h.finalize())
    }

    use crate::auth::ProxyKey;
    use crate::cache::fake::Fake;
    use crate::store::Fault;
    use crate::store::{Key, Kind};
    use crate::upstream::{tenant_id, tenant_id_with_headers};
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    const TEST_KEY: &str = "test-key";

    /// The number between `start` and `end` in a service template.
    fn template_secs(text: &str, start: &str, end: &str) -> Duration {
        let rest = text.split_once(start).expect(start).1;
        let secs = rest.split_once(end).expect(end).0;
        Duration::from_secs(secs.parse().expect(secs))
    }

    #[test]
    fn shutdown_ends_before_the_service_limit() {
        let plist = include_str!("../deploy/com.gaston.delta-proxy.plist");
        let start = "<key>ExitTimeOut</key>\n\t<integer>";
        let launchd = template_secs(plist, start, "</integer>");
        // launchd on macOS 27 changes a larger value to 60 s.
        assert!(launchd <= Duration::from_secs(60), "{launchd:?}");
        let unit = include_str!("../deploy/delta-proxy.service");
        let systemd = template_secs(unit, "\nTimeoutStopSec=", "\n");
        let service = match cfg!(target_os = "macos") {
            true => launchd,
            false => systemd,
        };
        let total = TURN_LIMIT + SAVE_LIMIT;
        assert!(total < service, "{total:?} is not below {service:?}");
    }

    #[tokio::test]
    async fn failed_turn_does_not_publish_upload() {
        let app = make_app("http://127.0.0.1:1".into());
        let url = format!("{}/v1/delta/chat/completions", spawn_proxy(app).await);
        let sha = sha256_hex(b"foo");
        let upload = json!({"canon":1,"session_id":"a","prefix_hash":"unknown","prefix_len":1,
            "media":[{"sha256":sha,"media_type":"image/png","data_b64":"Zm9v"}],
            "messages":[{"role":"user","content":"hello"}]});
        assert_eq!(
            test_client()
                .post(&url)
                .json(&upload)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::CONFLICT
        );
        let next = json!({"canon":1,"session_id":"b","messages":[{"role":"user","content":[{"type":"image_ref","sha256":sha}]}]});
        assert_eq!(
            test_client()
                .post(url)
                .json(&next)
                .send()
                .await
                .unwrap()
                .status(),
            StatusCode::UNPROCESSABLE_ENTITY
        );
    }

    fn make_app(upstream_url: String) -> Arc<App> {
        app_from(test_config(upstream_url))
    }

    /// The test config: default values and the test proxy key.
    fn test_config(upstream_url: String) -> Config {
        Config {
            upstream_url: Some(upstream_url),
            upstream_key: None,
            proxy_keys: vec![ProxyKey::new("test", TEST_KEY)],
            max_body_mb: config::DEFAULT_MAX_BODY_MB,
            session_ttl: DEFAULT_SESSION_TTL,
            media_ttl: DEFAULT_MEDIA_TTL,
            cache: config::CacheConfig::default(),
            upstream_idle_timeout: DEFAULT_UPSTREAM_IDLE_TIMEOUT,
            upstream_total_timeout: DEFAULT_UPSTREAM_TOTAL_TIMEOUT,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            // The test upstreams listen on 127.0.0.1, on any port.
            upstream_allow_private_hosts: vec!["127.0.0.1".into()],
            header_deny: headers::HeaderDenyList::default(),
            tenant_headers: Vec::new(),
        }
    }

    /// A lookup with no real DNS: each `*.example` name gives 127.0.0.1.
    fn fake_lookup() -> Lookup {
        Arc::new(|host: String| {
            Box::pin(async move {
                if host.ends_with(".example") {
                    Ok(vec![std::net::SocketAddr::from(([127, 0, 0, 1], 0))])
                } else {
                    Err(std::io::Error::other("no such host"))
                }
            })
        })
    }

    /// An app with the production HTTP client for `cfg` and `fake_lookup`.
    fn app_from(cfg: Config) -> Arc<App> {
        Arc::new(App::new(cfg, fake_lookup(), Box::new(|| None)).unwrap())
    }

    /// Read the whole proxy reply. Ok: the text. Err: the text before the
    /// stream error.
    async fn read_all(r: reqwest::Response) -> Result<String, String> {
        let mut s = r.bytes_stream();
        let mut text = String::new();
        while let Some(item) = s.next().await {
            match item {
                Ok(b) => text.push_str(&String::from_utf8_lossy(&b)),
                Err(_) => return Err(text),
            }
        }
        Ok(text)
    }

    /// The `error.code` of each SSE error event in `text`.
    fn sse_error_codes(text: &str) -> Vec<String> {
        text.lines()
            .filter_map(|l| l.trim().strip_prefix("data:"))
            .filter_map(|d| serde_json::from_str::<Value>(d.trim()).ok())
            .filter_map(|v| v.pointer("/error/code")?.as_str().map(str::to_string))
            .collect()
    }

    /// An upstream that sends `first`, then sends `tick` every `every`
    /// forever (or never, when `every` is None).
    async fn spawn_slow_upstream(
        first: &'static str,
        tick: &'static str,
        every: Option<Duration>,
    ) -> String {
        let upstream = Router::new().fallback(move || async move {
            let head = futures_util::stream::once(async move {
                Ok::<Bytes, std::io::Error>(Bytes::from_static(first.as_bytes()))
            });
            let rest = futures_util::stream::unfold((), move |()| async move {
                match every {
                    Some(d) => {
                        tokio::time::sleep(d).await;
                        Some((Ok(Bytes::from_static(tick.as_bytes())), ()))
                    }
                    None => futures_util::future::pending().await,
                }
            });
            Response::builder()
                .status(StatusCode::OK)
                .header("content-type", "text/event-stream")
                .body(Body::from_stream(head.chain(rest)))
                .unwrap()
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, upstream).await.unwrap();
        });
        format!("http://{addr}/v1/chat/completions")
    }

    /// Send one delta turn and wait at most 5 s for the whole reply.
    async fn delta_turn_bounded(base: &str, sid: &str) -> Result<String, String> {
        let r = test_client()
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&delta_body(sid, "t1"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        tokio::time::timeout(Duration::from_secs(5), read_all(r))
            .await
            .expect("the proxy must end a stalled stream")
    }

    /// Assert that the turn of `sid` committed nothing and is not in flight.
    async fn assert_no_commit(app: &App, sid: &str) {
        assert!(!app.cache.active(&tkey(app, sid)));
        assert!(app.cache.messages(&tkey(app, sid)).is_none());
    }

    /// A client that sends the valid test proxy key on every request.
    fn test_client() -> reqwest::Client {
        let mut h = HeaderMap::new();
        h.insert(PROXY_KEY_HEADER, HeaderValue::from_static(TEST_KEY));
        reqwest::Client::builder()
            .default_headers(h)
            .build()
            .unwrap()
    }

    /// The session or media map key of `id` for a request of `test_client` with
    /// no credential and no X-Delta-Upstream.
    fn tkey(app: &App, id: &str) -> Key {
        let url = app.cfg.upstream_url.as_deref().unwrap();
        let proxy_key = sha256_hex(TEST_KEY.as_bytes());
        let extra = [(PROXY_KEY_HEADER, proxy_key.as_bytes())];
        let tenant = tenant_id_with_headers(url, b"", &extra);
        cache::key(&tenant, Kind::Session, id.as_bytes())
    }
    async fn spawn_proxy(app: Arc<App>) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let router = build_router(app);
        tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        format!("http://{addr}")
    }

    async fn spawn_scripted_upstream(responses: Vec<String>) -> (String, Arc<Mutex<Vec<Value>>>) {
        let recorded: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let rec_clone = recorded.clone();
        let idx = Arc::new(AtomicUsize::new(0));
        let responses = Arc::new(responses);

        let app = Router::new().route(
            "/v1/chat/completions",
            post(move |axum::Json(body): axum::Json<Value>| {
                let rec = rec_clone.clone();
                let idx = idx.clone();
                let responses = responses.clone();
                async move {
                    rec.lock().await.push(body);
                    let i = idx.fetch_add(1, Ordering::SeqCst);
                    let sse = responses
                        .get(i)
                        .cloned()
                        .unwrap_or_else(|| "data: [DONE]\n\n".to_string());
                    Response::builder()
                        .status(StatusCode::OK)
                        .header("content-type", "text/event-stream")
                        .body(Body::from(sse))
                        .unwrap()
                }
            })
            .layer(axum::extract::DefaultBodyLimit::disable()),
        );

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (format!("http://{addr}/v1/chat/completions"), recorded)
    }

    fn parse_delta_done(sse_text: &str) -> Option<Value> {
        let mut found = None;
        for line in sse_text.lines() {
            if let Some(data) = line.trim().strip_prefix("data:") {
                let data = data.trim();
                if data == "[DONE]" {
                    continue;
                }
                if let Ok(v) = serde_json::from_str::<Value>(data) {
                    if v.get("type").and_then(|t| t.as_str()) == Some("delta.done") {
                        found = Some(v);
                    }
                }
            }
        }
        found
    }

    #[test]
    fn test_assistant_accumulator_edge_cases() {
        // Keepalive + empty content + usage-only must not produce an assistant message.
        let mut acc = AssistantAccumulator::default();
        let mut usage = None;
        apply_sse_line(r#"data: {"choices":[{"delta":{}}]}"#, &mut usage, &mut acc).unwrap();
        apply_sse_line(
            r#"data: {"choices":[{"delta":{"role":"assistant","content":""}}]}"#,
            &mut usage,
            &mut acc,
        )
        .unwrap();
        apply_sse_line(
            r#"data: {"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":0}}"#,
            &mut usage,
            &mut acc,
        )
        .unwrap();
        assert!(usage.is_some());
        assert!(acc.assistant.is_none());

        // Tool calls with subsequent empty id/name and chunked name/args.
        let mut acc = AssistantAccumulator::default();
        apply_sse_line(
            r#"data: {"choices":[{"delta":{"role":"assistant","tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"read_","arguments":"{\"a\":"}}]}}]}"#,
            &mut usage,
            &mut acc,
        )
        .unwrap();
        apply_sse_line(
            r#"data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"","function":{"name":"file","arguments":"1}"}}]}}]}"#,
            &mut usage,
            &mut acc,
        )
        .unwrap();
        apply_sse_line(
            r#"data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"","function":{"name":"","arguments":""}}]}}]}"#,
            &mut usage,
            &mut acc,
        )
        .unwrap();
        let msg = acc.assistant.unwrap();
        assert_eq!(msg["tool_calls"][0]["id"], "call_1");
        assert_eq!(msg["tool_calls"][0]["function"]["name"], "read_file");
        assert_eq!(msg["tool_calls"][0]["function"]["arguments"], r#"{"a":1}"#);
    }

    #[tokio::test]
    async fn test_http_turn1_media_upload_and_turn2_delta() {
        let sse1 = concat!(
            "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"I see \"}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"a cat.\"}}]}\n\n",
            "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":12,\"completion_tokens\":4}}\n\n",
            "data: [DONE]\n\n"
        )
        .to_string();
        let sse2 = concat!(
            "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"Second reply\"}}]}\n\n",
            "data: [DONE]\n\n"
        )
        .to_string();
        let (upstream_url, recorded) = spawn_scripted_upstream(vec![sse1, sse2]).await;
        let app = make_app(upstream_url);
        let base = spawn_proxy(app).await;
        let client = test_client();

        let raw = b"png-image-payload";
        let b64 = base64::engine::general_purpose::STANDARD.encode(raw);
        let sha = sha256_hex(raw);
        let expected_data_url = format!("data:image/png;base64,{b64}");

        // Turn 1: full request with media upload and image_ref with detail.
        let r1 = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "sess-media",
                "turn_id": "t1",
                "model": "test-model",
                "media": [{
                    "sha256": sha,
                    "media_type": "image/png",
                    "data_b64": b64
                }],
                "messages": [{
                    "role": "user",
                    "content": [
                        {"type": "text", "text": "what is this?"},
                        {"type": "image_ref", "sha256": sha, "detail": "high"}
                    ]
                }]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r1.status(), StatusCode::OK);
        let text1 = r1.text().await.unwrap();
        let done1 = parse_delta_done(&text1).expect("delta.done on turn 1");
        assert_eq!(done1["turn_id"], "t1");
        assert_eq!(done1["prefix_len"], 2);
        assert_eq!(done1["usage"]["prompt_tokens"], 12);
        let hash1 = done1["prefix_hash"].as_str().unwrap().to_string();
        assert_eq!(hash1.len(), 64);

        // Turn 2: delta using prefix_hash/prefix_len from Turn 1.
        let r2 = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "sess-media",
                "turn_id": "t2",
                "model": "test-model",
                "prefix_hash": hash1,
                "prefix_len": 2,
                "messages": [{"role": "user", "content": "tell me more"}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r2.status(), StatusCode::OK);
        let text2 = r2.text().await.unwrap();
        let done2 = parse_delta_done(&text2).expect("delta.done on turn 2");
        assert_eq!(done2["turn_id"], "t2");
        assert_eq!(done2["prefix_len"], 4);

        // Verify what upstream received on both turns.
        let reqs = recorded.lock().await;
        assert_eq!(reqs.len(), 2);
        let up1_msgs = reqs[0]["messages"].as_array().unwrap();
        assert_eq!(up1_msgs.len(), 1);
        assert_eq!(
            up1_msgs[0]["content"][1],
            json!({"type": "image_url", "image_url": {"url": expected_data_url, "detail": "high"}})
        );

        let up2_msgs = reqs[1]["messages"].as_array().unwrap();
        assert_eq!(up2_msgs.len(), 3);
        assert_eq!(
            up2_msgs[0]["content"][1],
            json!({"type": "image_url", "image_url": {"url": expected_data_url, "detail": "high"}})
        );
        assert_eq!(
            up2_msgs[1],
            json!({"role": "assistant", "content": "I see a cat."})
        );
        assert_eq!(
            up2_msgs[2],
            json!({"role": "user", "content": "tell me more"})
        );
    }

    #[tokio::test]
    async fn test_http_tool_calls_streaming_preserves_id_and_name() {
        let sse1 = concat!(
            "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"tool_calls\":[{\"index\":0,\"id\":\"call_xyz\",\"type\":\"function\",\"function\":{\"name\":\"search\",\"arguments\":\"{\\\"q\\\":\"}}]}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"tool_calls\":[{\"index\":0,\"id\":\"\",\"function\":{\"name\":\"\",\"arguments\":\"\\\"rust\\\"}\"}}]}}]}\n\n",
            "data: [DONE]\n\n"
        )
        .to_string();
        let sse2 = "data: {\"choices\":[{\"delta\":{\"content\":\"done\"}}]}\n\ndata: [DONE]\n\n"
            .to_string();
        let (upstream_url, recorded) = spawn_scripted_upstream(vec![sse1, sse2]).await;
        let app = make_app(upstream_url);
        let base = spawn_proxy(app).await;
        let client = test_client();

        let r1 = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "sess-tc",
                "turn_id": "t1",
                "model": "m",
                "messages": [{"role": "user", "content": "find rust"}]
            }))
            .send()
            .await
            .unwrap();
        let done1 = parse_delta_done(&r1.text().await.unwrap()).unwrap();
        assert_eq!(done1["prefix_len"], 2);

        let r2 = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "sess-tc",
                "turn_id": "t2",
                "model": "m",
                "prefix_hash": done1["prefix_hash"],
                "prefix_len": 2,
                "messages": [{"role": "tool", "tool_call_id": "call_xyz", "content": "ok"}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r2.status(), StatusCode::OK);
        let _ = r2.text().await.unwrap();

        let reqs = recorded.lock().await;
        let stored_assistant = &reqs[1]["messages"][1];
        assert_eq!(stored_assistant["role"], "assistant");
        assert_eq!(stored_assistant["tool_calls"][0]["id"], "call_xyz");
        assert_eq!(stored_assistant["tool_calls"][0]["type"], "function");
        assert_eq!(
            stored_assistant["tool_calls"][0]["function"]["name"],
            "search"
        );
        assert_eq!(
            stored_assistant["tool_calls"][0]["function"]["arguments"],
            r#"{"q":"rust"}"#
        );
    }

    #[tokio::test]
    async fn test_http_reasoning_content_and_no_empty_assistant() {
        let sse_reasoning = concat!(
            "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"reasoning_content\":\"think 1 \"}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"reasoning_content\":\"think 2\"}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"content\":\"final\"}}]}\n\n",
            "data: [DONE]\n\n"
        )
        .to_string();
        let sse_followup =
            "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n"
                .to_string();
        let sse_empty = concat!(
            "data: {\"choices\":[{\"delta\":{}}]}\n\n",
            "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"\"}}]}\n\n",
            "data: {\"choices\":[],\"usage\":{\"prompt_tokens\":5,\"completion_tokens\":0}}\n\n",
            "data: [DONE]\n\n"
        )
        .to_string();

        let (upstream_url, recorded) =
            spawn_scripted_upstream(vec![sse_reasoning, sse_followup, sse_empty]).await;
        let app = make_app(upstream_url);
        let base = spawn_proxy(app).await;
        let client = test_client();

        // Reasoning turn 1 -> turn 2 verifies stored reasoning_content.
        let r1 = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "sess-rc",
                "turn_id": "t1",
                "model": "m",
                "messages": [{"role": "user", "content": "solve"}]
            }))
            .send()
            .await
            .unwrap();
        let done1 = parse_delta_done(&r1.text().await.unwrap()).unwrap();
        assert_eq!(done1["prefix_len"], 2);

        let r2 = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "sess-rc",
                "turn_id": "t2",
                "model": "m",
                "prefix_hash": done1["prefix_hash"],
                "prefix_len": 2,
                "messages": [{"role": "user", "content": "next"}]
            }))
            .send()
            .await
            .unwrap();
        let _ = r2.text().await.unwrap();

        let reqs = recorded.lock().await;
        assert_eq!(
            reqs[1]["messages"][1]["reasoning_content"],
            "think 1 think 2"
        );
        assert_eq!(reqs[1]["messages"][1]["content"], "final");
        drop(reqs);

        // Usage-only / keepalive stream must NOT push an empty assistant message.
        let r3 = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "sess-empty",
                "turn_id": "t3",
                "model": "m",
                "messages": [{"role": "user", "content": "ping"}]
            }))
            .send()
            .await
            .unwrap();
        let done3 = parse_delta_done(&r3.text().await.unwrap()).unwrap();
        assert_eq!(done3["prefix_len"], 1);
    }

    #[tokio::test]
    async fn test_http_upstream_mid_stream_error_no_commit_and_clears_in_flight() {
        // Raw TCP upstream:
        // req 0: normal complete SSE response
        // req 1: declares Content-Length: 5000, sends partial SSE chunk, then drops connection
        // req 2: normal complete SSE response
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let count = Arc::new(AtomicUsize::new(0));
        let count_srv = count.clone();

        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    break;
                };
                let n = count_srv.fetch_add(1, Ordering::SeqCst);
                tokio::spawn(async move {
                    let mut req_buf = vec![0u8; 8192];
                    let _ = sock.read(&mut req_buf).await;
                    if n == 0 {
                        let body = "data: {\"choices\":[{\"delta\":{\"content\":\"turn1-ok\"}}]}\n\ndata: [DONE]\n\n";
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                    } else if n == 1 {
                        let partial = "data: {\"choices\":[{\"delta\":{\"content\":\"partial-corrupt\"}}]}\n\n";
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: 5000\r\nConnection: close\r\n\r\n{}",
                            partial
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                        let _ = sock.flush().await;
                        // Close early -> client sees premature EOF error mid-stream.
                        let _ = sock.shutdown().await;
                    } else {
                        let body = "data: {\"choices\":[{\"delta\":{\"content\":\"turn2-recovered\"}}]}\n\ndata: [DONE]\n\n";
                        let resp = format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        );
                        let _ = sock.write_all(resp.as_bytes()).await;
                    }
                });
            }
        });

        let app = make_app(format!("http://{addr}/v1/chat/completions"));
        let base = spawn_proxy(app.clone()).await;
        let client = test_client();

        // Turn 1 succeeds.
        let r1 = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "sess-err",
                "turn_id": "t1",
                "model": "m",
                "messages": [{"role": "user", "content": "hi"}]
            }))
            .send()
            .await
            .unwrap();
        let done1 = parse_delta_done(&r1.text().await.unwrap()).unwrap();
        let hash1 = done1["prefix_hash"].as_str().unwrap().to_string();
        assert_eq!(done1["prefix_len"], 2);

        // Turn 2 hits upstream mid-stream truncation error.
        let r2 = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "sess-err",
                "turn_id": "t2",
                "model": "m",
                "prefix_hash": hash1,
                "prefix_len": 2,
                "messages": [{"role": "user", "content": "second"}]
            }))
            .send()
            .await
            .unwrap();
        let mut s2 = r2.bytes_stream();
        let mut saw_err = false;
        let mut collected = String::new();
        while let Some(item) = s2.next().await {
            match item {
                Ok(b) => collected.push_str(&String::from_utf8_lossy(&b)),
                Err(_) => {
                    saw_err = true;
                    break;
                }
            }
        }
        assert!(saw_err, "expected stream error from truncated upstream");
        assert!(
            parse_delta_done(&collected).is_none(),
            "must not emit delta.done on error"
        );

        // Give the background task a brief moment to release in_flight.
        for _ in 0..50 {
            if !app.cache.active(&tkey(&app, "sess-err")) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        {
            assert!(!app.cache.active(&tkey(&app, "sess-err")));
            let s = app.cache.messages(&tkey(&app, "sess-err")).unwrap();
            assert_eq!(s.len(), 2, "partial assistant must not be committed");
        }

        // Turn 2 retry with Turn 1 prefix succeeds cleanly.
        let r3 = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "sess-err",
                "turn_id": "t2-retry",
                "model": "m",
                "prefix_hash": hash1,
                "prefix_len": 2,
                "messages": [{"role": "user", "content": "second"}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r3.status(), StatusCode::OK);
        let done3 = parse_delta_done(&r3.text().await.unwrap()).unwrap();
        assert_eq!(done3["prefix_len"], 4);
    }

    #[tokio::test]
    async fn test_http_client_disconnect_mid_stream_clears_in_flight() {
        let upstream = Router::new().route(
            "/v1/chat/completions",
            post(|| async {
                let stream = futures_util::stream::unfold(0usize, |n| async move {
                    if n >= 200 {
                        return None;
                    }
                    if n > 0 {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                    let chunk = format!(
                        "data: {{\"choices\":[{{\"delta\":{{\"content\":\"c{n}\"}}}}]}}\n\n"
                    );
                    Some((Ok::<Bytes, std::io::Error>(Bytes::from(chunk)), n + 1))
                });
                Response::builder()
                    .status(StatusCode::OK)
                    .header("content-type", "text/event-stream")
                    .body(Body::from_stream(stream))
                    .unwrap()
            }),
        );
        let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_addr = up_listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(up_listener, upstream).await.unwrap();
        });

        let app = make_app(format!("http://{up_addr}/v1/chat/completions"));
        let base = spawn_proxy(app.clone()).await;
        let client = test_client();

        let resp = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "sess-abort",
                "turn_id": "t1",
                "model": "m",
                "messages": [{"role": "user", "content": "hi"}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let mut s = resp.bytes_stream();
        // Read first chunk, then drop stream to simulate client abort.
        let first = s.next().await.unwrap().unwrap();
        assert!(!first.is_empty());
        drop(s);

        let mut cleared = false;
        for _ in 0..100 {
            if !app.cache.active(&tkey(&app, "sess-abort")) {
                cleared = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(cleared, "in_flight must be cleared after client disconnect");
        assert!(app.cache.messages(&tkey(&app, "sess-abort")).is_none());
    }

    #[tokio::test]
    async fn test_http_error_statuses() {
        let sse = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n"
            .to_string();
        let (upstream_url, _) = spawn_scripted_upstream(vec![sse]).await;
        let app = make_app(upstream_url);
        let base = spawn_proxy(app).await;
        let client = test_client();

        // 409 session_unknown
        let r = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "unknown-sess",
                "prefix_hash": "deadbeef",
                "prefix_len": 1,
                "messages": [{"role": "user", "content": "hi"}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::CONFLICT);
        let v: Value = r.json().await.unwrap();
        assert_eq!(v["error"]["code"], "session_unknown");

        // Create a real session first.
        let r = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "real-sess",
                "messages": [{"role": "user", "content": "hello"}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        let _ = r.text().await.unwrap();

        // 409 prefix_mismatch
        let r = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "real-sess",
                "prefix_hash": "wronghash",
                "prefix_len": 2,
                "messages": [{"role": "user", "content": "next"}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::CONFLICT);
        let v: Value = r.json().await.unwrap();
        assert_eq!(v["error"]["code"], "prefix_mismatch");
        assert_eq!(v["prefix_len"], 2);
        // The hash is the only check on continue: a 409 must not give it (S13).
        assert!(v.get("prefix_hash").is_none(), "409 leaks prefix_hash: {v}");

        // 422 media_missing (unknown sha256)
        let r = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "sess-422",
                "messages": [{
                    "role": "user",
                    "content": [{"type": "image_ref", "sha256": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}]
                }]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let v: Value = r.json().await.unwrap();
        assert_eq!(v["error"]["code"], "media_missing");

        // 422 media_missing (missing sha256 field)
        let r = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "sess-422b",
                "messages": [{
                    "role": "user",
                    "content": [{"type": "image_ref"}]
                }]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let v: Value = r.json().await.unwrap();
        assert_eq!(v["error"]["code"], "media_missing");

        // 400 media sha256 mismatch
        let b64 = base64::engine::general_purpose::STANDARD.encode(b"actual-bytes");
        let r = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "sess-400",
                "media": [{
                    "sha256": "0000000000000000000000000000000000000000000000000000000000000000",
                    "media_type": "image/png",
                    "data_b64": b64
                }],
                "messages": [{"role": "user", "content": "hi"}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        let v: Value = r.json().await.unwrap();
        assert_eq!(v["error"]["code"], "bad_envelope");
        assert_eq!(v["error"]["message"], "media sha256 mismatch");
    }

    #[tokio::test]
    async fn test_http_delta_done_separated_when_upstream_lacks_trailing_newline() {
        // Upstream sends data: [DONE] with NO trailing newline, then a second turn with a single '\n'.
        let sse_no_nl = concat!(
            "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"hello\"}}]}\n\n",
            "data: [DONE]"
        )
        .to_string();
        let sse_one_nl = concat!(
            "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"world\"}}]}\n\n",
            "data: [DONE]\n"
        )
        .to_string();
        let (upstream_url, _) = spawn_scripted_upstream(vec![sse_no_nl, sse_one_nl]).await;
        let app = make_app(upstream_url);
        let base = spawn_proxy(app).await;
        let client = test_client();

        // Turn 1: upstream omits trailing newline completely.
        let r1 = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "sess-no-nl",
                "turn_id": "t1",
                "model": "m",
                "messages": [{"role": "user", "content": "hi"}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r1.status(), StatusCode::OK);
        let text1 = r1.text().await.unwrap();
        assert!(
            !text1.contains("[DONE]data:"),
            "delta.done must not concatenate onto data: [DONE]: {text1:?}"
        );
        assert!(
            text1.lines().any(|l| l == "data: [DONE]"),
            "data: [DONE] must stay on its own line: {text1:?}"
        );
        assert!(
            text1
                .split("\n\n")
                .any(|ev| ev.trim_start().starts_with(r#"data: {"type":"delta.done""#)),
            "delta.done must be its own SSE event: {text1:?}"
        );
        let done1 = parse_delta_done(&text1).expect("delta.done must parse cleanly on turn 1");
        assert_eq!(done1["turn_id"], "t1");
        assert_eq!(done1["prefix_len"], 2);

        // Turn 2: upstream ends with a single '\n' (no blank line before delta.done).
        let r2 = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "sess-no-nl",
                "turn_id": "t2",
                "model": "m",
                "prefix_hash": done1["prefix_hash"],
                "prefix_len": 2,
                "messages": [{"role": "user", "content": "again"}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r2.status(), StatusCode::OK);
        let text2 = r2.text().await.unwrap();
        assert!(
            text2
                .split("\n\n")
                .any(|ev| ev.trim_start().starts_with(r#"data: {"type":"delta.done""#)),
            "delta.done must be its own SSE event after single newline: {text2:?}"
        );
        let done2 = parse_delta_done(&text2).expect("delta.done must parse cleanly on turn 2");
        assert_eq!(done2["turn_id"], "t2");
        assert_eq!(done2["prefix_len"], 4);
    }

    #[tokio::test]
    async fn test_http_client_disconnect_during_upstream_stall_clears_in_flight() {
        let count = Arc::new(AtomicUsize::new(0));
        let count_srv = count.clone();

        let upstream = Router::new().route(
            "/v1/chat/completions",
            post(move || {
                let n = count_srv.fetch_add(1, Ordering::SeqCst);
                async move {
                    if n == 0 || n == 2 {
                        // Send HTTP 200 headers immediately, then stall forever with no body chunks.
                        let stalled =
                            futures_util::stream::pending::<Result<Bytes, std::io::Error>>();
                        Response::builder()
                            .status(StatusCode::OK)
                            .header("content-type", "text/event-stream")
                            .body(Body::from_stream(stalled))
                            .unwrap()
                    } else {
                        let sse = concat!(
                            "data: {\"choices\":[{\"delta\":{\"role\":\"assistant\",\"content\":\"recovered\"}}]}\n\n",
                            "data: [DONE]\n\n"
                        );
                        Response::builder()
                            .status(StatusCode::OK)
                            .header("content-type", "text/event-stream")
                            .body(Body::from(sse))
                            .unwrap()
                    }
                }
            }),
        );
        let up_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_addr = up_listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(up_listener, upstream).await.unwrap();
        });

        let app = make_app(format!("http://{up_addr}/v1/chat/completions"));
        let base = spawn_proxy(app.clone()).await;
        let client = test_client();

        // Turn 1: receives 200 OK headers while upstream stalls before sending any body chunk.
        let resp = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "sess-stall",
                "turn_id": "t1",
                "model": "m",
                "messages": [{"role": "user", "content": "hi"}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        assert!(
            app.cache.active(&tkey(&app, "sess-stall")),
            "in_flight should be true while upstream is stalled"
        );

        // Client drops the response stream before receiving any body bytes.
        let stream = resp.bytes_stream();
        let dropped_at = Instant::now();
        drop(stream);

        let mut cleared = false;
        while dropped_at.elapsed() < Duration::from_millis(500) {
            if !app.cache.active(&tkey(&app, "sess-stall")) {
                cleared = true;
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            cleared,
            "in_flight must clear within 500ms after client disconnect during upstream stall"
        );
        {
            assert!(app.cache.messages(&tkey(&app, "sess-stall")).is_none());
        }

        // Subsequent request must succeed without 409 turn_in_flight.
        let r2 = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "sess-stall",
                "turn_id": "t2",
                "model": "m",
                "messages": [{"role": "user", "content": "retry"}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r2.status(), StatusCode::OK);
        let done2 = parse_delta_done(&r2.text().await.unwrap()).expect("delta.done on retry");
        assert_eq!(done2["turn_id"], "t2");
        assert_eq!(done2["prefix_len"], 2);
    }

    type Seen = Arc<Mutex<Vec<(String, HeaderMap)>>>;

    /// An upstream on any path. It records the path and the headers of each
    /// request and answers with one short SSE reply.
    async fn spawn_header_upstream() -> (String, Seen) {
        let seen: Seen = Arc::new(Mutex::new(Vec::new()));
        let seen2 = seen.clone();
        let app = Router::new().fallback(move |uri: axum::http::Uri, headers: HeaderMap, _body: Bytes| {
            let seen = seen2.clone();
            async move {
                seen.lock().await.push((uri.path().to_string(), headers));
                Response::builder()
                    .status(StatusCode::OK)
                    .header("content-type", "text/event-stream")
                    .body(Body::from("data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n"))
                    .unwrap()
            }
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (format!("http://{addr}"), seen)
    }

    fn delta_body(session: &str, turn: &str) -> Value {
        json!({
            "canon": 1,
            "session_id": session,
            "turn_id": turn,
            "model": "m",
            "messages": [{"role": "user", "content": "hi"}]
        })
    }

    #[tokio::test]
    async fn test_http_proxy_key_required_and_healthz_open() {
        let (up, seen) = spawn_header_upstream().await;
        let app = make_app(format!("{up}/v1/chat/completions"));
        let base = spawn_proxy(app).await;
        let plain = reqwest::Client::new();
        for path in ["/v1/chat/completions", "/v1/delta/chat/completions"] {
            let r = plain
                .post(format!("{base}{path}"))
                .json(&delta_body("s", "t"))
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::UNAUTHORIZED, "no key on {path}");
            let body: Value = r.json().await.unwrap();
            assert_eq!(body["error"]["code"], "unauthorized");
            let r = plain
                .post(format!("{base}{path}"))
                .header(PROXY_KEY_HEADER, "wrong-key")
                .json(&delta_body("s", "t"))
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::UNAUTHORIZED, "wrong key on {path}");
            let r = plain
                .post(format!("{base}{path}"))
                .header(PROXY_KEY_HEADER, "")
                .json(&delta_body("s", "t"))
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::UNAUTHORIZED, "empty key on {path}");
        }
        assert!(
            seen.lock().await.is_empty(),
            "a rejected request must not reach upstream"
        );

        let r = plain.get(format!("{base}/healthz")).send().await.unwrap();
        assert_eq!(r.status(), StatusCode::OK);

        let r = test_client()
            .post(format!("{base}/v1/chat/completions"))
            .json(&json!({"model": "m", "messages": []}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        assert_eq!(seen.lock().await.len(), 1);
    }

    #[tokio::test]
    async fn test_http_fail_closed_with_no_keys() {
        let (up, seen) = spawn_header_upstream().await;
        let mut cfg = test_config(format!("{up}/v1/chat/completions"));
        cfg.proxy_keys = vec![];
        let app = app_from(cfg);
        let base = spawn_proxy(app).await;
        let client = test_client();
        for path in ["/v1/chat/completions", "/v1/delta/chat/completions"] {
            let r = client
                .post(format!("{base}{path}"))
                .json(&delta_body("s", "t"))
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::UNAUTHORIZED, "{path}");
        }
        let r = client.get(format!("{base}/healthz")).send().await.unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        assert!(seen.lock().await.is_empty());
    }

    #[tokio::test]
    async fn test_http_upstream_header_base_and_full_url() {
        let (up, seen) = spawn_header_upstream().await;
        // The default upstream is dead: only X-Delta-Upstream can work.
        let app = make_app("http://127.0.0.1:1/v1/chat/completions".into());
        let base = spawn_proxy(app).await;
        let client = test_client();

        let r = client
            .post(format!("{base}/v1/chat/completions"))
            .header("x-delta-upstream", format!("{up}/v1"))
            .json(&json!({"model": "m", "messages": []}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK, "base URL form");

        let r = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .header("x-delta-upstream", format!("{up}/custom/chat/completions"))
            .json(&delta_body("s-up", "t1"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK, "full URL form");
        let _ = r.text().await.unwrap();

        let r = client
            .post(format!("{base}/v1/chat/completions"))
            .header("x-delta-upstream", "ftp://example.com/v1")
            .json(&json!({"model": "m", "messages": []}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        let body: Value = r.json().await.unwrap();
        assert_eq!(body["error"]["code"], "bad_upstream");

        let paths: Vec<String> = seen.lock().await.iter().map(|(p, _)| p.clone()).collect();
        assert_eq!(
            paths,
            vec![
                "/v1/chat/completions".to_string(),
                "/custom/chat/completions".to_string()
            ]
        );
    }

    #[tokio::test]
    async fn test_http_forwards_authorization_and_never_x_delta() {
        let (up, seen) = spawn_header_upstream().await;
        let app = make_app(format!("{up}/v1/chat/completions"));
        let base = spawn_proxy(app).await;
        let client = test_client();
        for path in ["/v1/chat/completions", "/v1/delta/chat/completions"] {
            let r = client
                .post(format!("{base}{path}"))
                .header("authorization", "Bearer client-secret")
                .header("x-delta-upstream", format!("{up}/v1"))
                .header("x-delta-trace", "1")
                .json(&delta_body("s-hdr", "t1"))
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::OK, "{path}");
            let _ = r.text().await.unwrap();
        }
        let seen = seen.lock().await;
        assert_eq!(seen.len(), 2);
        for (_, h) in seen.iter() {
            assert_eq!(h.get("authorization").unwrap(), "Bearer client-secret");
            for name in h.keys() {
                assert!(!name.as_str().starts_with("x-delta-"), "forwarded {name}");
            }
        }
    }

    #[tokio::test]
    async fn test_http_tenant_isolation_sessions_and_media() {
        let (up, _seen) = spawn_header_upstream().await;
        let app = make_app(format!("{up}/v1/chat/completions"));
        let base = spawn_proxy(app.clone()).await;
        let client = test_client();
        let url = format!("{base}/v1/delta/chat/completions");

        // Tenant A makes a session and uploads one image.
        let raw = b"tenant-a-image";
        let b64 = base64::engine::general_purpose::STANDARD.encode(raw);
        let sha = sha256_hex(raw);
        let r = client
            .post(&url)
            .header("authorization", "Bearer A")
            .json(&json!({
                "canon": 1,
                "session_id": "shared-id",
                "turn_id": "t1",
                "model": "m",
                "media": [{"sha256": sha, "media_type": "image/png", "data_b64": b64}],
                "messages": [{"role": "user", "content": [{"type": "image_ref", "sha256": sha}]}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        let done = parse_delta_done(&r.text().await.unwrap()).unwrap();

        // Tenant B cannot extend the session of tenant A.
        let ext = |auth: &'static str| {
            client
                .post(&url)
                .header("authorization", auth)
                .json(&json!({
                    "canon": 1,
                    "session_id": "shared-id",
                    "turn_id": "t2",
                    "model": "m",
                    "prefix_hash": done["prefix_hash"],
                    "prefix_len": done["prefix_len"],
                    "messages": [{"role": "user", "content": "next"}]
                }))
                .send()
        };
        let r = ext("Bearer B").await.unwrap();
        assert_eq!(r.status(), StatusCode::CONFLICT);
        let body: Value = r.json().await.unwrap();
        assert_eq!(body["error"]["code"], "session_unknown");

        // Tenant B cannot use the media of tenant A.
        let r = client
            .post(&url)
            .header("authorization", "Bearer B")
            .json(&json!({
                "canon": 1,
                "session_id": "b-own",
                "turn_id": "t1",
                "model": "m",
                "messages": [{"role": "user", "content": [{"type": "image_ref", "sha256": sha}]}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let body: Value = r.json().await.unwrap();
        assert_eq!(body["error"]["code"], "media_missing");

        // Tenant A still can.
        let r = ext("Bearer A").await.unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        let _ = r.text().await.unwrap();

        // The maps hold scoped keys only.
        let url_a = app.cfg.upstream_url.clone().unwrap();
        let ta = tenant_id(&url_a, b"Bearer A");
        assert!(app
            .cache
            .contains(&cache::key(&ta, Kind::Session, b"shared-id")));
        assert!(!app.cache.contains(&tkey(&app, "shared-id")));
        assert!(app.cache.contains(&cache::key(&ta, Kind::Image, raw)));
    }

    #[tokio::test]
    async fn test_http_upstream_errors_are_fixed_codes() {
        // A dead upstream with a key in the query: the reply must hold no
        // reqwest text, no URL, no address and no query value.
        let app = make_app("http://127.0.0.1:1/v1/chat/completions?api_key=sekrit".into());
        let base = spawn_proxy(app.clone()).await;
        let client = test_client();
        for (path, body) in [
            (
                "/v1/chat/completions",
                json!({"model": "m", "messages": []}),
            ),
            ("/v1/delta/chat/completions", delta_body("s-dead", "t1")),
        ] {
            let r = client
                .post(format!("{base}{path}"))
                .json(&body)
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::BAD_GATEWAY, "{path}");
            let text = r.text().await.unwrap();
            let v: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(v["error"]["code"], "upstream_unreachable", "{path}: {text}");
            for leak in ["127.0.0.1", "sekrit", "error sending", "http://"] {
                assert!(!text.contains(leak), "{path} leaks {leak:?}: {text}");
            }
        }
        assert!(!app.cache.active(&tkey(&app, "s-dead")));
    }

    #[test]
    fn test_ttl_header_clamped_to_min_and_server_max() {
        let max = Duration::from_secs(3600);
        let h = |v: &str| {
            let mut h = HeaderMap::new();
            h.insert("x-ttl", HeaderValue::from_str(v).unwrap());
            ttl_header(&h, "x-ttl", max)
        };
        assert_eq!(h("1"), Duration::from_secs(60));
        assert_eq!(h("600"), Duration::from_secs(600));
        assert_eq!(h("999999999"), max);
        assert_eq!(h("bad"), max);
        assert_eq!(ttl_header(&HeaderMap::new(), "x-ttl", max), max);
    }

    #[tokio::test]
    async fn test_http_ttl_header_does_not_evict_other_tenants() {
        let (up, _) = spawn_header_upstream().await;
        let app = make_app(format!("{up}/v1/chat/completions"));
        let base = spawn_proxy(app.clone()).await;
        let client = test_client();
        // Client B makes a session and a media entry with the default TTL.
        let sha = sha256_hex(b"img-b");
        let mut body_b = delta_body("sess-b", "t1");
        body_b["media"] = json!([{
            "sha256": sha,
            "media_type": "image/png",
            "data_b64": base64::engine::general_purpose::STANDARD.encode(b"img-b"),
        }]);
        let r = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .header("authorization", "Bearer B")
            .json(&body_b)
            .send()
            .await
            .unwrap();
        let _ = r.text().await.unwrap();
        // B is idle for 120 s.
        app.cache.advance(120);
        // Client A asks for a 1 s TTL. That is the TTL of A's entries only.
        let r = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .header("authorization", "Bearer A")
            .header("x-delta-session-ttl", "1")
            .header("x-delta-media-ttl", "1")
            .json(&delta_body("sess-a", "t1"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        let _ = r.text().await.unwrap();
        let url = app.cfg.upstream_url.clone().unwrap();
        let tb = tenant_id(&url, b"Bearer B");
        let has_b = app
            .cache
            .contains(&cache::key(&tb, Kind::Session, b"sess-b"));
        assert!(has_b, "A's ttl header evicted B's session");
        let has_media = app.cache.contains(&cache::key(&tb, Kind::Image, b"img-b"));
        assert!(has_media, "A's ttl header evicted B's media");
    }

    const CHUNK: &str = "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n";

    #[tokio::test]
    async fn test_http_idle_timeout_ends_stalled_stream_without_commit() {
        let up = spawn_slow_upstream(CHUNK, CHUNK, None).await;
        let mut cfg = test_config(up);
        cfg.upstream_idle_timeout = Duration::from_millis(300);
        let app = app_from(cfg);
        let base = spawn_proxy(app.clone()).await;
        let out = delta_turn_bounded(&base, "s-idle").await;
        let text = out.as_ref().unwrap_or_else(|t| t);
        assert!(parse_delta_done(text).is_none(), "no delta.done: {text}");
        assert!(out.is_err(), "the stream must end with an error");
        assert_eq!(sse_error_codes(text), ["upstream_timeout"], "{text}");
        assert_no_commit(&app, "s-idle").await;
    }

    #[tokio::test]
    async fn test_http_retry_right_after_a_failed_stream_is_not_in_flight() {
        let up = spawn_slow_upstream(CHUNK, CHUNK, None).await;
        let mut cfg = test_config(up);
        cfg.upstream_idle_timeout = Duration::from_millis(200);
        let app = app_from(cfg);
        let base = spawn_proxy(app.clone()).await;
        let client = test_client();
        let url = format!("{base}/v1/delta/chat/completions");
        let r = client
            .post(&url)
            .json(&delta_body("s-retry", "t1"))
            .send()
            .await
            .unwrap();
        // Read until the SSE error event, then retry at once.
        let mut s = r.bytes_stream();
        let mut text = String::new();
        let saw_event = tokio::time::timeout(Duration::from_secs(5), async {
            while let Some(Ok(b)) = s.next().await {
                text.push_str(&String::from_utf8_lossy(&b));
                if !sse_error_codes(&text).is_empty() {
                    return true;
                }
            }
            false
        })
        .await
        .unwrap();
        assert!(saw_event, "no SSE error event: {text}");
        let r2 = client
            .post(&url)
            .json(&delta_body("s-retry", "t1-retry"))
            .send()
            .await
            .unwrap();
        let status = r2.status();
        let body = if status == StatusCode::OK {
            String::new()
        } else {
            r2.text().await.unwrap()
        };
        assert_eq!(status, StatusCode::OK, "retry got {status}: {body}");
        drop(s);
    }

    #[tokio::test]
    async fn test_http_total_timeout_ends_trickling_stream_without_commit() {
        let up = spawn_slow_upstream(CHUNK, CHUNK, Some(Duration::from_millis(50))).await;
        let mut cfg = test_config(up);
        cfg.upstream_total_timeout = Duration::from_millis(600);
        let app = app_from(cfg);
        let base = spawn_proxy(app.clone()).await;
        let out = delta_turn_bounded(&base, "s-total").await;
        let text = out.as_ref().unwrap_or_else(|t| t);
        assert!(parse_delta_done(text).is_none(), "no delta.done");
        assert!(out.is_err(), "the stream must end with an error");
        assert_eq!(sse_error_codes(text), ["upstream_timeout"], "{text}");
        assert_no_commit(&app, "s-total").await;
    }

    /// Run one delta turn against a scripted upstream reply `sse` with `cfg`
    /// changes, and return (app, the reply text or the text before the error).
    async fn turn_with_reply(
        sse: String,
        sid: &str,
        edit: impl FnOnce(&mut Config),
    ) -> (Arc<App>, Result<String, String>) {
        let (up, _) = spawn_scripted_upstream(vec![sse]).await;
        let mut cfg = test_config(up);
        edit(&mut cfg);
        let app = app_from(cfg);
        let base = spawn_proxy(app.clone()).await;
        let out = delta_turn_bounded(&base, sid).await;
        (app, out)
    }

    fn tool_call_chunk(index: u64) -> String {
        let chunk = json!({"choices": [{"delta": {"tool_calls": [{
            "index": index, "id": "c", "type": "function",
            "function": {"name": "f", "arguments": "{}"}
        }]}}]});
        format!("data: {chunk}\n\ndata: [DONE]\n\n")
    }

    #[tokio::test]
    async fn test_http_tool_call_index_over_cap_ends_stream_without_commit() {
        let (app, out) =
            turn_with_reply(tool_call_chunk(MAX_TOOL_CALLS as u64), "s-idx", |_| {}).await;
        let text = out.as_ref().unwrap_or_else(|t| t);
        assert!(out.is_err(), "the stream must end with an error: {text}");
        assert_eq!(sse_error_codes(text), ["upstream_error"], "{text}");
        assert!(parse_delta_done(text).is_none());
        assert_no_commit(&app, "s-idx").await;

        // The last allowed index still works.
        let (app, out) = turn_with_reply(
            tool_call_chunk(MAX_TOOL_CALLS as u64 - 1),
            "s-idx-ok",
            |_| {},
        )
        .await;
        let done = parse_delta_done(&out.unwrap()).expect("delta.done");
        assert_eq!(done["prefix_len"], 2);
        let s = app.cache.messages(&tkey(&app, "s-idx-ok")).unwrap();
        let calls = &s[1]["tool_calls"];
        assert_eq!(calls.as_array().unwrap().len(), MAX_TOOL_CALLS);
    }

    #[tokio::test]
    async fn test_http_sse_line_over_cap_ends_stream_without_commit() {
        // One line longer than the cap, with no newline until the end.
        let long = "x".repeat(MAX_SSE_LINE_BYTES + 16);
        let sse = format!("data: {long}\n\ndata: [DONE]\n\n");
        let (app, out) = turn_with_reply(sse, "s-line", |_| {}).await;
        let text = out.as_ref().unwrap_or_else(|t| t);
        assert!(out.is_err(), "the stream must end with an error");
        assert_eq!(sse_error_codes(text), ["upstream_too_large"]);
        assert!(parse_delta_done(text).is_none());
        assert_no_commit(&app, "s-line").await;
    }

    #[tokio::test]
    async fn test_http_response_over_total_cap_ends_stream_without_commit() {
        let sse = format!("{}data: [DONE]\n\n", CHUNK.repeat(400));
        let (app, out) = turn_with_reply(sse, "s-big", |c| c.max_response_bytes = 4096).await;
        let text = out.as_ref().unwrap_or_else(|t| t);
        assert!(out.is_err(), "the stream must end with an error");
        assert_eq!(sse_error_codes(text), ["upstream_too_large"]);
        assert!(parse_delta_done(text).is_none());
        assert_no_commit(&app, "s-big").await;
    }

    const FINISH: &str =
        "data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}]}\n\n";
    const ERROR_EVENT: &str =
        "data: {\"error\":{\"code\":\"server_error\",\"message\":\"boom\"}}\n\n";

    #[tokio::test]
    async fn test_http_incomplete_reply_ends_stream_without_commit() {
        let done = "data: [DONE]\n\n";
        let open = "data: {\"choices\":[{\"delta\":{\"content\":\"x\"},\"finish_reason\":null}]}\n\n\
                    data: {\"choices\":[{\"delta\":{\"content\":\"y\"},\"finish_reason\":\"\"}]}\n\n";
        for (name, sse) in [
            ("content, error, eof", format!("{CHUNK}{ERROR_EVENT}")),
            ("error only", ERROR_EVENT.to_string()),
            ("no end marker", CHUNK.to_string()),
            ("empty reply", String::new()),
            ("null and empty finish_reason", open.to_string()),
            ("error, then DONE", format!("{CHUNK}{ERROR_EVENT}{done}")),
            (
                "error in a last line with no newline",
                format!("{CHUNK}{}", ERROR_EVENT.trim_end()),
            ),
        ] {
            let (app, out) = turn_with_reply(sse, "s-cut", |_| {}).await;
            let text = out.as_ref().unwrap_or_else(|t| t);
            assert!(parse_delta_done(text).is_none(), "{name}: {text}");
            assert!(out.is_err(), "{name}: the stream must end with an error");
            let codes = sse_error_codes(text);
            assert_eq!(
                codes.last().map(String::as_str),
                Some("upstream_error"),
                "{name}: {text}"
            );
            assert_no_commit(&app, "s-cut").await;
        }
    }

    #[tokio::test]
    async fn test_http_complete_reply_commits_with_done_or_finish_reason() {
        let null_error = "data: {\"error\":null,\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\n";
        let usage = "data: {\"choices\":[],\"usage\":{\"completion_tokens\":7}}\n\n";
        for (name, sse, tokens) in [
            (
                "finish_reason, late usage, no DONE",
                format!("{CHUNK}{FINISH}{usage}"),
                json!(7),
            ),
            (
                "finish_reason in a last line with no newline",
                format!("{CHUNK}{}", FINISH.trim_end()),
                Value::Null,
            ),
            (
                "null error field, DONE",
                format!("{null_error}data: [DONE]\n\n"),
                Value::Null,
            ),
        ] {
            let (_, out) = turn_with_reply(sse, "s-full", |_| {}).await;
            let text = out.unwrap_or_else(|t| panic!("{name}: stream error: {t}"));
            let done = parse_delta_done(&text).unwrap_or_else(|| panic!("{name}: {text}"));
            assert_eq!(done["prefix_len"], 2, "{name}");
            assert_eq!(done["usage"]["completion_tokens"], tokens, "{name}");
        }
    }

    /// P3: a stall after the finish_reason is a complete reply.
    #[tokio::test]
    async fn p3_stall_after_finish_reason_commits() {
        let up = spawn_slow_upstream(FINISH, FINISH, None).await;
        let mut cfg = test_config(up);
        cfg.upstream_idle_timeout = Duration::from_millis(300);
        let app = app_from(cfg);
        let base = spawn_proxy(app.clone()).await;
        let text = delta_turn_bounded(&base, "s-fin-stall").await.unwrap();
        assert!(sse_error_codes(&text).is_empty(), "{text}");
        assert_eq!(parse_delta_done(&text).unwrap()["prefix_len"], 1);
    }

    /// P3: an error event after the finish_reason is not forwarded.
    #[tokio::test]
    async fn p3_error_event_after_finish_reason_is_dropped() {
        let named = format!("event: error\n{ERROR_EVENT}");
        for sse in [
            format!("{CHUNK}{FINISH}{ERROR_EVENT}"),
            format!("{CHUNK}{FINISH}{named}{CHUNK}"),
            format!("{CHUNK}{FINISH}{}", ERROR_EVENT.trim_end()),
            format!("{CHUNK}data: [DONE]\n\n{ERROR_EVENT}"),
        ] {
            let (_, out) = turn_with_reply(sse.clone(), "s-late", |_| {}).await;
            let text = out.unwrap_or_else(|t| panic!("{sse}: {t}"));
            assert!(!text.contains("error"), "{sse}: {text}");
            assert!(text.contains("\"x\""), "{text}");
            assert_eq!(parse_delta_done(&text).unwrap()["prefix_len"], 2);
        }
    }

    const DONE: &str = "data: [DONE]\n\n";

    /// Replies with `first`, then keeps the connection open. Also the requests.
    async fn spawn_held_upstream(first: String) -> (String, Arc<Mutex<Vec<Value>>>) {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen2 = seen.clone();
        let up = Router::new().fallback(move |axum::Json(body): axum::Json<Value>| {
            let (seen, first) = (seen2.clone(), Bytes::from(first.clone()));
            async move {
                seen.lock().await.push(body);
                let head = futures_util::stream::iter([Ok::<_, std::io::Error>(first)]);
                Body::from_stream(head.chain(futures_util::stream::pending()))
            }
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, up).await.unwrap() });
        (format!("http://{addr}/v1/chat/completions"), seen)
    }

    /// Todo 014: the upstream keeps the connection open after `[DONE]`.
    #[tokio::test]
    async fn held_socket_after_done_commits_and_the_next_turn_is_a_delta() {
        let usage = "data: {\"choices\":[],\"usage\":{\"completion_tokens\":7}}\n\n";
        let (up, seen) = spawn_held_upstream(format!("{CHUNK}{FINISH}{usage}{DONE}")).await;
        let base = spawn_proxy(make_app(up)).await;
        let mut done = Value::Null;
        for (turn, text) in ["q1", "q2"].iter().enumerate() {
            let start = std::time::Instant::now();
            done = turn_ok(&base, &turn_body("s-held", &done, json!(text))).await;
            let took = start.elapsed();
            assert!(took < Duration::from_secs(1), "turn {turn}: {took:?}");
            assert_eq!(done["prefix_len"], 2 * (turn + 1));
            assert_eq!(done["usage"]["completion_tokens"], 7);
        }
        // Turn 2 sent only "q2", and the provider got the full history.
        let last = seen.lock().await[1]["messages"].clone();
        let texts: Vec<_> = last
            .as_array()
            .unwrap()
            .iter()
            .map(|m| &m["content"])
            .collect();
        assert_eq!(texts, ["q1", "x", "q2"]);
    }

    /// Todo 014: an upstream that sends on after `[DONE]` does not move the end.
    #[tokio::test]
    async fn bytes_after_done_do_not_make_the_turn_longer() {
        let first = "data: {\"choices\":[{\"delta\":{\"content\":\"x\"}}]}\n\ndata: [DONE]\n\n";
        let every = Some(Duration::from_millis(20));
        let up = spawn_slow_upstream(first, ": wait\n\n", every).await;
        let base = spawn_proxy(make_app(up)).await;
        let start = std::time::Instant::now();
        let text = delta_turn_bounded(&base, "s-tick").await.unwrap();
        assert!(start.elapsed() < Duration::from_secs(1), "{text}");
        assert_eq!(parse_delta_done(&text).unwrap()["prefix_len"], 2);
    }

    /// Todo 014: the stored text is the text that the client got, also when the
    /// end of the wait cuts an event. A cut line and an error are not forwarded.
    #[tokio::test]
    async fn held_socket_stores_only_what_the_client_got() {
        let late = "data: {\"choices\":[{\"delta\":{\"content\":\"late\"}}]}";
        let error = ERROR_EVENT.trim_end();
        for (tail, want) in [
            (format!("{DONE}{late}"), "x"),
            (format!("{DONE}{late}\n"), "xlate"),
            (format!("{DONE}{late}\n\n"), "xlate"),
            (format!("{DONE}{late}\n\n{late}\n"), "xlatelate"),
            (format!("{DONE}event: error\n{error}"), "x"),
            (format!("{DONE}event: error\n{}", &error[..40]), "x"),
            // One newline between the events.
            ("data: [DONE]\n".to_string(), "x"),
            (format!("{late}\ndata: [DONE]\n"), "xlate"),
            (format!("{late}\ndata: [DONE]\n{late}\n"), "xlatelate"),
        ] {
            let (up, _) = spawn_held_upstream(format!("{CHUNK}{FINISH}{tail}")).await;
            let app = make_app(up);
            let base = spawn_proxy(app.clone()).await;
            let text = delta_turn_bounded(&base, "s-same").await.unwrap();
            assert_eq!(parse_delta_done(&text).expect(&tail)["prefix_len"], 2);
            assert!(text.contains("data: [DONE]\n"), "{tail:?}: {text}");
            assert!(!text.contains("error"), "{tail:?}: {text}");
            let got: String = text
                .lines()
                .filter_map(|l| serde_json::from_str::<Value>(l.strip_prefix("data: ")?).ok())
                .filter_map(|v| Some(v["choices"][0]["delta"]["content"].as_str()?.to_string()))
                .collect();
            assert_eq!(got, want, "forwarded, {tail:?}");
            let stored = app.cache.messages(&tkey(&app, "s-same")).unwrap();
            assert_eq!(stored[1]["content"], want, "stored, {tail:?}");
        }
    }

    /// Todo 014: with no `[DONE]` and no `finish_reason`, a held socket is still a
    /// cut reply. Only the idle timeout ends it, and nothing is saved.
    #[tokio::test]
    async fn held_socket_of_a_cut_reply_is_not_saved() {
        let (up, _) = spawn_held_upstream(CHUNK.to_string()).await;
        let mut cfg = test_config(up);
        cfg.upstream_idle_timeout = DONE_GRACE * 5;
        let app = app_from(cfg);
        let base = spawn_proxy(app.clone()).await;
        let start = std::time::Instant::now();
        let text = delta_turn_bounded(&base, "s-cut-held").await.unwrap_err();
        assert!(start.elapsed() >= DONE_GRACE * 4, "ended too early");
        assert!(parse_delta_done(&text).is_none(), "{text}");
        assert_eq!(sse_error_codes(&text), ["upstream_timeout"]);
        assert_no_commit(&app, "s-cut-held").await;
    }

    /// P4: a reply that no layer can hold still ends with `delta.done`.
    #[tokio::test]
    async fn p4_nothing_stored_still_ends_the_turn() {
        let sse = format!("{CHUNK}data: [DONE]\n\n");
        let (app, out) = turn_with_reply(sse, "s-none", |c| c.cache.ram.max_bytes = 64).await;
        let done = parse_delta_done(&out.unwrap()).expect("delta.done");
        assert_eq!(done["prefix_len"], 0);
        assert_eq!(done["prefix_hash"], "");
        assert_eq!(done["cache_durable"], false);
        assert_no_commit(&app, "s-none").await;
    }

    /// Replies at once, but a turn whose last message is "hold" waits for a
    /// permit before its end.
    async fn spawn_gated_upstream() -> (String, Arc<Mutex<Vec<Value>>>, Arc<tokio::sync::Semaphore>)
    {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let (seen2, gate2) = (seen.clone(), gate.clone());
        let up = Router::new().fallback(move |axum::Json(body): axum::Json<Value>| {
            let (seen, gate) = (seen2.clone(), gate2.clone());
            async move {
                let hold =
                    body["messages"].as_array().unwrap().last().unwrap()["content"] == "hold";
                seen.lock().await.push(body);
                let head = futures_util::stream::once(async { Ok(Bytes::from(CHUNK)) });
                let end = futures_util::stream::once(async move {
                    if hold {
                        gate.acquire().await.unwrap().forget();
                    }
                    Ok::<_, std::io::Error>(Bytes::from("data: [DONE]\n\n"))
                });
                Body::from_stream(head.chain(end))
            }
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, up).await.unwrap() });
        (format!("http://{addr}/v1/chat/completions"), seen, gate)
    }

    /// A turn on `sid` that continues `done` (or starts, with null).
    fn turn_body(sid: &str, done: &Value, content: Value) -> Value {
        let mut b = json!({"canon": 1, "session_id": sid, "turn_id": "t", "model": "m",
            "messages": [{"role": "user", "content": content}]});
        if !done.is_null() {
            b["prefix_len"] = done["prefix_len"].clone();
            b["prefix_hash"] = done["prefix_hash"].clone();
        }
        b
    }

    async fn post_turn(base: &str, body: &Value) -> reqwest::Response {
        test_client()
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(body)
            .send()
            .await
            .unwrap()
    }

    /// Send a turn that must succeed, and return its `delta.done`.
    async fn turn_ok(base: &str, body: &Value) -> Value {
        let r = post_turn(base, body).await;
        let status = r.status();
        let text = read_all(r)
            .await
            .unwrap_or_else(|t| panic!("stream error: {t}"));
        assert_eq!(status, StatusCode::OK, "{text}");
        parse_delta_done(&text).unwrap_or_else(|| panic!("no delta.done: {text}"))
    }

    /// P6: a second client on a busy session gets a reply, not a conflict.
    #[tokio::test]
    async fn p6_two_clients_on_one_session() {
        let (up, seen, gate) = spawn_gated_upstream().await;
        let app = app_from(test_config(up));
        let base = spawn_proxy(app.clone()).await;
        let first = turn_ok(&base, &turn_body("s", &Value::Null, json!("one"))).await;
        let long = post_turn(&base, &turn_body("s", &first, json!("hold"))).await;
        assert_eq!(long.status(), StatusCode::OK);
        // The wait ends, and the last committed version serves the turn.
        let second = turn_ok(&base, &turn_body("s", &first, json!("two"))).await;
        assert_eq!(second["prefix_len"], 0);
        assert_eq!(second["prefix_hash"], "");
        assert_eq!(second["cache_durable"], false);
        let bad = json!({"prefix_len": 2, "prefix_hash": "0"});
        let r = post_turn(&base, &turn_body("s", &bad, json!("x"))).await;
        assert_eq!(
            r.json::<Value>().await.unwrap()["error"]["code"],
            "prefix_mismatch"
        );
        gate.add_permits(1);
        let done = parse_delta_done(&read_all(long).await.unwrap()).unwrap();
        assert_eq!(done["prefix_len"], 4);
        // The long turn is the committed one.
        let next = turn_ok(&base, &turn_body("s", &done, json!("three"))).await;
        assert_eq!(next["prefix_len"], 6);
        let seen = seen.lock().await;
        assert_eq!(seen[2]["messages"][2]["content"], "two");
        assert_eq!(seen[3]["messages"][2]["content"], "hold");
    }

    fn app_with(mut cfg: Config, fake: &Fake) -> Arc<App> {
        cfg.cache.layers = vec!["ram".into(), "disk".into()];
        let fake = fake.clone();
        let open: cache::Open = Box::new(|| Some(Box::new(fake)));
        Arc::new(App::new(cfg, fake_lookup(), open).unwrap())
    }
    /// A gated upstream, an app with a fake disk, and the proxy URL.
    async fn disk_app(fake: &Fake) -> (Arc<App>, String, Arc<Mutex<Vec<Value>>>) {
        let (up, seen, _) = spawn_gated_upstream().await;
        let app = app_with(test_config(up), fake);
        let base = spawn_proxy(app.clone()).await;
        (app, base, seen)
    }
    /// Wait at most 8 s for a state that comes from another thread.
    async fn until(what: &str, f: impl Fn() -> bool) {
        for _ in 0..800 {
            if f() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        panic!("timeout: {what}");
    }
    fn png(bytes: &[u8]) -> Value {
        let b64 = base64::engine::general_purpose::STANDARD.encode(bytes);
        json!({"type": "image_url", "image_url": {"url": format!("data:image/png;base64,{b64}")}})
    }

    /// T3: a hung store costs a turn at most 3 s, and all is saved later.
    #[tokio::test(flavor = "multi_thread")]
    async fn t3_hung_store_with_24_sessions() {
        let fake = Fake::default();
        let (app, base, _) = disk_app(&fake).await;
        turn_ok(&base, &turn_body("warm", &Value::Null, json!("x"))).await;
        fake.set(|c| c.hang = true);
        let turns = (0..24).map(|i| {
            let base = base.clone();
            async move {
                let start = Instant::now();
                let sid = format!("s{i}");
                let done = turn_ok(&base, &turn_body(&sid, &Value::Null, json!([png(&[i])]))).await;
                assert_eq!(done["prefix_len"], 2);
                assert_eq!(done["cache_durable"], false);
                assert!(start.elapsed() < Duration::from_millis(3500));
                // The next turn works from RAM and does not wait again.
                let start = Instant::now();
                turn_ok(&base, &turn_body(&sid, &done, json!("next"))).await;
                start.elapsed()
            }
        });
        let next = futures_util::future::join_all(turns).await;
        assert!(
            next.iter().all(|t| *t < Duration::from_millis(1500)),
            "{next:?}"
        );
        until("hung", || app.cache.report(0).contains("disk=hung")).await;
        assert!(app
            .cache
            .report(0)
            .starts_with("restart_safe=no reason=hung"));
        let ready = reqwest::get(format!("{base}/readyz")).await.unwrap();
        assert_eq!(ready.status(), StatusCode::OK);
        assert_eq!(ready.text().await.unwrap(), "");
        fake.set(|c| c.hang = false);
        until("saved", || {
            app.cache.report(0).starts_with("restart_safe=yes")
        })
        .await;
        assert_eq!(fake.count(Kind::Session), 25);
        assert_eq!(fake.count(Kind::Image), 24);
    }

    /// T1: many turns at the same time never give an error.
    #[tokio::test(flavor = "multi_thread")]
    async fn t1_40_simultaneous_turns() {
        let fake = Fake::default();
        let (app, base, _) = disk_app(&fake).await;
        let turns = (0..40).map(|i| {
            let base = base.clone();
            async move {
                let sid = format!("s{i}");
                let mut done = Value::Null;
                for n in 1..=3 {
                    done = turn_ok(&base, &turn_body(&sid, &done, json!([png(b"same")]))).await;
                    assert_eq!(done["prefix_len"], 2 * n);
                    assert_eq!(done["cache_durable"], true);
                }
            }
        });
        futures_util::future::join_all(turns).await;
        assert_eq!(fake.count(Kind::Session), 40);
        assert_eq!(fake.count(Kind::Image), 1);
        assert!(app.cache.report(0).contains("restart_safe=yes"));
    }

    /// T2: the state that RAM wants wins over a write that ends late.
    #[tokio::test(flavor = "multi_thread")]
    async fn t2_late_write_of_an_old_state() {
        for (late, replace) in [(false, false), (true, false), (false, true), (true, true)] {
            let fake = Fake::default();
            let (app, base, _) = disk_app(&fake).await;
            let key = tkey(&app, "s");
            fake.set(|c| (c.hang, c.hang_late) = (!late, late));
            let one = turn_ok(&base, &turn_body("s", &Value::Null, json!("one"))).await;
            assert_eq!(one["cache_durable"], false);
            assert_eq!(fake.0.lock().unwrap().waiting, 1);
            if replace {
                turn_ok(&base, &turn_body("s", &one, json!("two"))).await;
            } else {
                app.cache.advance(DEFAULT_SESSION_TTL.as_secs() + 1);
                assert!(!app.cache.contains(&key));
            }
            fake.set(|c| (c.hang, c.hang_late) = (false, false));
            until("settled", || {
                fake.has(&key) == replace && app.cache.settled()
            })
            .await;
            app.cache.forget();
            if replace {
                let two = json!({"prefix_len": 4, "prefix_hash": "x"});
                let r = post_turn(&base, &turn_body("s", &two, json!("x"))).await;
                assert_eq!(r.json::<Value>().await.unwrap()["prefix_len"], 4);
            } else {
                assert!(app.cache.empty() && !fake.has(&key));
            }
        }
    }

    /// C1: a write that ends after its entry left RAM leaves no file.
    #[tokio::test(flavor = "multi_thread")]
    async fn c1_write_ends_after_the_eviction() {
        let (up, _, _) = spawn_gated_upstream().await;
        let mut cfg = test_config(up);
        cfg.cache.ram.max_bytes = 1000;
        let fake = Fake::default();
        let app = app_with(cfg, &fake);
        let base = spawn_proxy(app.clone()).await;
        fake.set(|c| c.hang_late = true);
        let a = turn_ok(&base, &turn_body("a", &Value::Null, json!("a"))).await;
        assert_eq!(a["prefix_len"], 2);
        app.cache.advance(1);
        // Each session needs about 500 bytes, so "b" and "c" push "a" out.
        for sid in ["b", "c"] {
            turn_ok(&base, &turn_body(sid, &Value::Null, json!(sid))).await;
            app.cache.advance(1);
        }
        assert!(!app.cache.contains(&tkey(&app, "a")));
        fake.set(|c| c.hang_late = false);
        until("settled", || app.cache.settled()).await;
        assert!(!fake.has(&tkey(&app, "a")) && fake.has(&tkey(&app, "c")));
        // A saved session leaves RAM only, and the disk serves it.
        let big = turn_ok(&base, &turn_body("d", &Value::Null, json!("d".repeat(900)))).await;
        assert_eq!(big["cache_durable"], true);
        assert!(app.cache.messages(&tkey(&app, "c")).is_none());
        assert_eq!(
            turn_ok(&base, &turn_body("d", &big, json!("x"))).await["prefix_len"],
            4
        );
    }

    /// T4, T5: a full store reads and deletes, and saves again with space.
    #[tokio::test(flavor = "multi_thread")]
    async fn t4_full_store() {
        let fake = Fake::default();
        let (app, base, _) = disk_app(&fake).await;
        let old = turn_ok(&base, &turn_body("old", &Value::Null, json!("x"))).await;
        app.cache.forget();
        fake.set(|c| (c.fault, c.free) = (Some(Fault::Full), Some(1100 << 20)));
        let new = turn_ok(&base, &turn_body("new", &Value::Null, json!("x"))).await;
        assert_eq!(new["prefix_len"], 2);
        assert_eq!(new["cache_durable"], false);
        until("full", || app.cache.report(0).contains("disk=full")).await;
        let old = turn_ok(&base, &turn_body("old", &old, json!("y"))).await;
        assert_eq!(old["prefix_len"], 4);
        // Space alone is not enough: it must be more than the minimum.
        fake.set(|c| (c.fault, c.free) = (None, Some(1100 << 20)));
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(app.cache.report(0).contains("disk=full"));
        fake.set(|c| c.free = Some(2048 << 20));
        until("saved", || {
            app.cache.report(0).starts_with("restart_safe=yes")
        })
        .await;
        assert!(fake.has(&tkey(&app, "new")));
    }

    /// T4: a fault of one key does not stop the other keys.
    #[tokio::test(flavor = "multi_thread")]
    async fn t4_failing_key() {
        let fake = Fake::default();
        let (app, base, _) = disk_app(&fake).await;
        let bad = tkey(&app, "bad");
        fake.set(|c| c.bad.extend([bad]));
        let done = turn_ok(&base, &turn_body("bad", &Value::Null, json!("x"))).await;
        assert_eq!(
            (&done["prefix_len"], &done["cache_durable"]),
            (&json!(2), &json!(false))
        );
        let done = turn_ok(&base, &turn_body("good", &Value::Null, json!("x"))).await;
        assert_eq!(done["cache_durable"], true);
        assert!(app.cache.report(0).contains("disk=ok"));
        fake.set(|c| c.bad.clear());
        until("retry", || fake.has(&bad)).await;
    }

    /// T5: a store that comes back empty gets all that RAM holds.
    #[tokio::test(flavor = "multi_thread")]
    async fn t5_missing_store_comes_back_empty() {
        let fake = Fake::default();
        let (app, base, _) = disk_app(&fake).await;
        turn_ok(&base, &turn_body("a", &Value::Null, json!([png(b"i")]))).await;
        fake.set(|c| (c.fault, c.files) = (Some(Fault::Missing), HashMap::new()));
        let b = turn_ok(&base, &turn_body("b", &Value::Null, json!("x"))).await;
        assert_eq!(b["cache_durable"], false);
        until("missing", || app.cache.report(0).contains("disk=missing")).await;
        fake.set(|c| c.fault = None);
        until("saved", || {
            app.cache.report(0).starts_with("restart_safe=yes")
        })
        .await;
        assert_eq!((fake.count(Kind::Session), fake.count(Kind::Image)), (2, 1));
    }

    /// S2: a lost image file is written again with the next turn.
    #[tokio::test(flavor = "multi_thread")]
    async fn s2_lost_files() {
        let fake = Fake::default();
        let (app, base, _) = disk_app(&fake).await;
        let done = turn_ok(&base, &turn_body("s", &Value::Null, json!([png(b"i")]))).await;
        fake.set(|c| c.files.clear());
        let done = turn_ok(&base, &turn_body("s", &done, json!("x"))).await;
        assert_eq!(done["cache_durable"], true);
        assert_eq!((fake.count(Kind::Session), fake.count(Kind::Image)), (1, 1));
        // Without its image a session is a clean miss.
        app.cache.forget();
        fake.set(|c| c.files.retain(|k, _| k.kind == Kind::Session));
        let r = post_turn(&base, &turn_body("s", &done, json!("x"))).await;
        assert_eq!(
            r.json::<Value>().await.unwrap()["error"]["code"],
            "session_unknown"
        );
    }

    /// T6: a panic in a disk job or in a cache job does not stop a stream.
    #[tokio::test(flavor = "multi_thread")]
    async fn t6_panics_during_a_stream() {
        let fake = Fake::default();
        let (up, _, gate) = spawn_gated_upstream().await;
        let app = app_with(test_config(up), &fake);
        let base = spawn_proxy(app.clone()).await;
        let long = post_turn(&base, &turn_body("long", &Value::Null, json!("hold"))).await;
        fake.set(|c| c.panic = true);
        let lost = turn_ok(&base, &turn_body("a", &Value::Null, json!("x"))).await;
        assert_eq!(
            (&lost["prefix_len"], &lost["prefix_hash"]),
            (&json!(0), &json!(""))
        );
        fake.set(|c| c.panic = false);
        app.cache.panic_on_commit();
        let lost = turn_ok(&base, &turn_body("b", &Value::Null, json!("x"))).await;
        assert_eq!(lost["prefix_len"], 0);
        gate.add_permits(1);
        let done = parse_delta_done(&read_all(long).await.unwrap()).unwrap();
        assert_eq!(done["prefix_len"], 2);
        assert_eq!(done["cache_durable"], true);
        assert!(app.cache.report(0).contains("panics=2"));
    }

    /// S2: the provider gets the same bytes before and after a reload.
    #[tokio::test(flavor = "multi_thread")]
    async fn s2_same_body_after_a_reload() {
        let raw: Arc<Mutex<Vec<Bytes>>> = Arc::default();
        let raw2 = raw.clone();
        let up = Router::new().fallback(move |headers: HeaderMap, body: Bytes| {
            let raw = raw2.clone();
            async move {
                assert_eq!(headers["content-length"], body.len().to_string());
                let sorted: Value = serde_json::from_slice(&body).unwrap();
                assert_eq!(sorted.to_string(), body);
                raw.lock().await.push(body);
                format!("{CHUNK}data: [DONE]\n\n")
            }
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let up_url = format!(
            "http://{}/v1/chat/completions",
            listener.local_addr().unwrap()
        );
        tokio::spawn(async move { axum::serve(listener, up).await.unwrap() });
        let sha = sha256_hex(b"abc");
        let url = |u: &str| json!({"type": "image_url", "image_url": {"url": u}});
        let content = json!([
            url("data:image/png;base64,YWJj"),
            url("data:IMAGE/x;a=\"b\\;base64,YWJj"),
            // Not what an encoder writes: no padding, unused bits, a space.
            url("data:image/png;base64,YWI"),
            url("data:image/png;base64,YWJ="),
            url("data:image/png;base64,YW Jj"),
            url("data:image/png;base64,"),
            url("https://example.com/a;base64,YWJj"),
            png(&[9; 40_000]),
            {"type": "image", "sha256": sha},
            {"type": "text", "text": format!("{{\"image\":\"{sha}\"}} \u{e9}\u{1f600}\n")},
            {"type": "x", "sha256": sha, "n": [0.1, 1e300, 5e-324, 0.30000000000000004, 1.0, -0.0]},
        ]);
        let body = turn_body("s", &Value::Null, content);
        let fake = Fake::default();
        let first = app_with(test_config(up_url.clone()), &fake);
        let base = spawn_proxy(first).await;
        let done = turn_ok(&base, &body).await;
        let next = turn_body("s", &done, json!("next"));
        let a = turn_ok(&base, &next).await;
        // Put back the files of the first turn, then start another proxy.
        turn_ok(&base, &body).await;
        assert_eq!(fake.count(Kind::Image), 2);
        let second = app_with(test_config(up_url), &fake);
        let b = turn_ok(&spawn_proxy(second).await, &next).await;
        assert_eq!(a["prefix_hash"], b["prefix_hash"]);
        let raw = raw.lock().await;
        assert_eq!(raw[1], raw[3]);
        let sent: Value = serde_json::from_slice(&raw[3]).unwrap();
        assert_eq!(sent["messages"][0], body["messages"][0]);
    }

    /// T2, P6: rewind a session, and use it from another client, in a hang.
    #[tokio::test(flavor = "multi_thread")]
    async fn t2_rewind_and_second_client_during_a_hung_write() {
        let fake = Fake::default();
        let (app, base, seen) = disk_app(&fake).await;
        let one = turn_ok(&base, &turn_body("s", &Value::Null, json!("one"))).await;
        fake.set(|c| c.hang = true);
        let two = turn_ok(&base, &turn_body("s", &one, json!("two"))).await;
        assert_eq!(two["prefix_len"], 4);
        let (b, c) = (
            turn_body("s", &one, json!("B")),
            turn_body("s", &one, json!("C")),
        );
        let (b, c) = tokio::join!(turn_ok(&base, &b), turn_ok(&base, &c));
        assert_eq!((&b["prefix_len"], &c["prefix_len"]), (&json!(4), &json!(4)));
        let last = seen.lock().await.last().unwrap()["messages"][2]["content"].clone();
        fake.set(|c| c.hang = false);
        until("saved", || app.cache.settled()).await;
        app.cache.forget();
        let done = if last == "B" { b } else { c };
        assert_eq!(
            turn_ok(&base, &turn_body("s", &done, json!("x"))).await["prefix_len"],
            6
        );
        let seen = seen.lock().await;
        assert_eq!(seen.last().unwrap()["messages"][2]["content"], last);
    }

    /// O1: the port and RAM work before the store opens, and the files of the
    /// old process come back. C2: with the present lifetime.
    #[tokio::test(flavor = "multi_thread")]
    async fn o1_start_with_a_locked_store() {
        let fake = Fake::default();
        let (app, base, _) = disk_app(&fake).await;
        let done = turn_ok(&base, &turn_body("s", &Value::Null, json!("x"))).await;
        let key = tkey(&app, "s");
        let mut cfg = app.cfg.clone();
        fake.set(|c| c.fault = Some(Fault::Locked));
        let next = app_with(cfg.clone(), &fake);
        let base = spawn_proxy(next.clone()).await;
        turn_ok(&base, &turn_body("ram", &Value::Null, json!("x"))).await;
        fake.set(|c| c.fault = None);
        until("scan", || next.cache.contains(&key)).await;
        turn_ok(&base, &turn_body("s", &done, json!("x"))).await;
        fake.set(|c| c.files.get_mut(&key).unwrap().0.last_use -= 100);
        cfg.session_ttl = Duration::from_secs(90);
        let _short = app_with(cfg, &fake);
        until("expired", || !fake.has(&key)).await;
    }

    /// C1: the disk limit removes the least recently used session.
    #[tokio::test(flavor = "multi_thread")]
    async fn c1_disk_limit() {
        let (up, _, _) = spawn_gated_upstream().await;
        let mut cfg = test_config(up);
        cfg.cache.disk.max_bytes = 1000;
        let fake = Fake::default();
        let app = app_with(cfg, &fake);
        let base = spawn_proxy(app.clone()).await;
        for sid in ["a", "b", "c"] {
            let body = turn_body(sid, &Value::Null, json!("x".repeat(300)));
            assert_eq!(turn_ok(&base, &body).await["cache_durable"], true, "{sid}");
            app.cache.advance(1);
        }
        assert!(!fake.has(&tkey(&app, "a")) && fake.has(&tkey(&app, "c")));
        // Too large for the disk, but RAM serves it.
        let body = turn_body("big", &Value::Null, json!("x".repeat(2000)));
        let done = turn_ok(&base, &body).await;
        assert_eq!(
            (&done["prefix_len"], &done["cache_durable"]),
            (&json!(2), &json!(false))
        );
        assert!(app.cache.report(0).contains("disk=ok"));
    }

    /// O2: a stop waits for the active turn and for its save.
    #[tokio::test(flavor = "multi_thread")]
    async fn o2_stop_during_an_active_turn() {
        let fake = Fake::default();
        let (up, _, gate) = spawn_gated_upstream().await;
        let app = app_with(test_config(up), &fake);
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(serve(listener, app.clone(), async { drop(stopped.await) }));
        let long = post_turn(&base, &turn_body("s", &Value::Null, json!("hold"))).await;
        stop.send(()).unwrap();
        until("refused", || {
            let addr = base.strip_prefix("http://").unwrap();
            std::net::TcpStream::connect(addr).is_err()
        })
        .await;
        assert!(!server.is_finished());
        gate.add_permits(1);
        let done = parse_delta_done(&read_all(long).await.unwrap()).unwrap();
        assert_eq!(done["prefix_len"], 2);
        let line = server.await.unwrap();
        assert!(
            line.ends_with("active_turns=0 unsaved_sessions=0 unsaved_bytes=0"),
            "{line}"
        );
        assert!(fake.has(&tkey(&app, "s")));
    }

    /// O5: one turn writes the session one time, and no old image again.
    #[tokio::test(flavor = "multi_thread")]
    async fn o5_bytes_written_per_turn() {
        let fake = Fake::default();
        let (_, base, _) = disk_app(&fake).await;
        let text = "x".repeat(200_000);
        let content = json!([png(&[7; 100_000]), {"type": "text", "text": text}]);
        let done = turn_ok(&base, &turn_body("s", &Value::Null, content)).await;
        fake.set(|c| c.calls.clear());
        turn_ok(&base, &turn_body("s", &done, json!("next"))).await;
        let c = fake.0.lock().unwrap();
        let count = |name| c.calls.iter().filter(|n| **n == name).count();
        assert_eq!((count("write"), count("touch")), (1, 1), "{:?}", c.calls);
        let session = c
            .files
            .iter()
            .find(|(k, _)| k.kind == Kind::Session)
            .unwrap();
        assert!(session.1 .1.len() < 200_000 * 12 / 10 + 65536);
    }

    /// P1: the hash covers the type and the detail of an image, and a
    /// reference keeps its own type.
    #[tokio::test]
    async fn p1_same_bytes_with_another_type_or_detail() {
        let (up, seen, _) = spawn_gated_upstream().await;
        let base = spawn_proxy(app_from(test_config(up))).await;
        let sha = sha256_hex(b"abc");
        let mut hashes = HashSet::new();
        for (i, (kind, detail)) in [
            ("image/png", "low"),
            ("image/png", "high"),
            ("image/webp", "low"),
        ]
        .into_iter()
        .enumerate()
        {
            let part =
                json!({"type": "image_ref", "sha256": sha, "media_type": kind, "detail": detail});
            let mut b = turn_body(&format!("s{i}"), &Value::Null, json!([part]));
            if i == 0 {
                b["media"] =
                    json!([{"sha256": sha, "media_type": "image/gif", "data_b64": "YWJj"}]);
            }
            hashes.insert(turn_ok(&base, &b).await["prefix_hash"].to_string());
            assert_eq!(
                seen.lock().await[i]["messages"][0]["content"][0]["image_url"],
                json!({"url": format!("data:{kind};base64,YWJj"), "detail": detail})
            );
        }
        assert_eq!(hashes.len(), 3);
        // With no media_type: the type of the stored image.
        let b = turn_body(
            "s9",
            &Value::Null,
            json!([{"type": "image_ref", "sha256": sha}]),
        );
        turn_ok(&base, &b).await;
        let url = &seen.lock().await[3]["messages"][0]["content"][0]["image_url"]["url"];
        assert_eq!(url, "data:image/gif;base64,YWJj");
    }

    #[tokio::test]
    async fn test_http_error_event_keeps_the_previous_turn() {
        let ok = format!("{CHUNK}data: [DONE]\n\n");
        let bad = format!("{CHUNK}{ERROR_EVENT}");
        let (up, seen) = spawn_scripted_upstream(vec![ok.clone(), bad, ok]).await;
        let base = spawn_proxy(app_from(test_config(up))).await;
        let client = test_client();
        let send = |body: Value| {
            client
                .post(format!("{base}/v1/delta/chat/completions"))
                .json(&body)
                .send()
        };
        let first = send(delta_body("s-keep", "t1")).await.unwrap();
        let done = parse_delta_done(&read_all(first).await.unwrap()).unwrap();
        let mut next = delta_body("s-keep", "t2");
        next["prefix_len"] = done["prefix_len"].clone();
        next["prefix_hash"] = done["prefix_hash"].clone();
        next["messages"] = json!([{"role": "user", "content": "second"}]);
        let failed = send(next.clone()).await.unwrap();
        read_all(failed).await.expect_err("turn 2 must fail");
        // The same continuation works at once, on the state of turn 1.
        let retry = send(next).await.unwrap();
        assert_eq!(retry.status(), StatusCode::OK);
        let done = parse_delta_done(&read_all(retry).await.unwrap()).unwrap();
        assert_eq!(done["prefix_len"], 4);
        let seen = seen.lock().await;
        assert_eq!(seen[1]["messages"], seen[2]["messages"]);
        assert_eq!(seen[2]["messages"].as_array().unwrap().len(), 3);
    }

    #[tokio::test]
    async fn test_http_full_resend_above_16_mib_is_accepted_by_default() {
        let (up, seen) = spawn_scripted_upstream(vec![]).await;
        // `test_config` uses the default body limit.
        let base = spawn_proxy(app_from(test_config(up))).await;
        let text = "x".repeat(18 << 20);
        let mut body = delta_body("s-large", "t1");
        body["messages"] = json!([{"role": "user", "content": text}]);
        let r = test_client()
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        assert!(parse_delta_done(&read_all(r).await.unwrap()).is_some());
        let seen = seen.lock().await;
        let sent = seen[0]["messages"][0]["content"].as_str().unwrap();
        assert_eq!(sent.len(), 18 << 20);
    }

    #[tokio::test]
    async fn test_http_ssrf_guard_blocks_private_upstreams() {
        let (up, seen) = spawn_header_upstream().await;
        let port = up.rsplit(':').next().unwrap().to_string();
        // A name that the fake DNS resolves to 127.0.0.1, and IP literals.
        let named = format!("http://internal.example:{port}/v1");
        let mut cfg = test_config(format!("{up}/v1/chat/completions"));
        cfg.upstream_allow_private_hosts = vec![];
        let app = app_from(cfg);
        let base = spawn_proxy(app.clone()).await;
        let client = test_client();
        let targets = [
            named.clone(),
            format!("{up}/v1"),
            format!("http://[::ffff:127.0.0.1]:{port}/v1"),
            "http://169.254.169.254/latest".to_string(),
            "http://10.0.0.1/v1".to_string(),
        ];
        for target in &targets {
            for path in ["/v1/chat/completions", "/v1/delta/chat/completions"] {
                let r = client
                    .post(format!("{base}{path}"))
                    .header("x-delta-upstream", target)
                    .json(&delta_body("s-ssrf", "t1"))
                    .send()
                    .await
                    .unwrap();
                assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{target} {path}");
                let text = r.text().await.unwrap();
                let v: Value = serde_json::from_str(&text).unwrap();
                assert_eq!(v["error"]["code"], "bad_upstream", "{target}: {text}");
                for leak in ["127.0.0.1", "169.254", "10.0.0.1", "internal.example"] {
                    assert!(!text.contains(leak), "{target} leaks {leak:?}: {text}");
                }
            }
        }
        assert!(
            seen.lock().await.is_empty(),
            "no request reached the upstream"
        );
        assert!(!app.cache.active(&tkey(&app, "s-ssrf")));

        // Opt-in per host: a listed name works, on both routes. Every other
        // private host, and the same address by a name or form that is not
        // listed, keeps the guard.
        let mut cfg = test_config(format!("{up}/v1/chat/completions"));
        cfg.upstream_allow_private_hosts = vec![format!("internal.example:{port}")];
        let base = spawn_proxy(app_from(cfg)).await;
        for path in ["/v1/chat/completions", "/v1/delta/chat/completions"] {
            let r = client
                .post(format!("{base}{path}"))
                .header("x-delta-upstream", &named)
                .json(&delta_body("s-ok", "t1"))
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::OK, "{path}");
            let _ = r.text().await.unwrap();
        }
        assert_eq!(seen.lock().await.len(), 2);
        let others = [
            format!("http://other.example:{port}/v1"),
            format!(
                "http://internal.example:{}/v1",
                port.parse::<u16>().unwrap() ^ 1
            ),
            format!("{up}/v1"),
            format!("http://[::ffff:127.0.0.1]:{port}/v1"),
            "http://169.254.169.254/latest".to_string(),
        ];
        for target in &others {
            let r = client
                .post(format!("{base}/v1/chat/completions"))
                .header("x-delta-upstream", target)
                .json(&json!({"model": "m", "messages": []}))
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{target}");
        }
        assert_eq!(seen.lock().await.len(), 2, "no other host was reached");
    }

    /// An upstream that answers each path with a fixed non-2xx reply:
    /// `/s429`: 429, `retry-after: 7`, a JSON error with a provider code.
    /// `/s400`: 400, a JSON error with a 4 KiB message.
    /// `/s409`: 409 with the code of a proxy conflict.
    /// `/s500`: 500 and a text body that never ends.
    /// `/s302`: 302 to an internal address.
    async fn spawn_error_upstream() -> String {
        let app = Router::new().fallback(|uri: axum::http::Uri| async move {
            let p = uri.path();
            let json = |status: u16, body: Value| {
                Response::builder()
                    .status(status)
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap()
            };
            if p.starts_with("/s429") {
                let mut r = json(
                    429,
                    json!({"error": {"code": "insufficient_quota", "type": "x",
                        "message": "You exceeded your current quota."}}),
                );
                r.headers_mut()
                    .insert("retry-after", HeaderValue::from_static("7"));
                r
            } else if p.starts_with("/s400") {
                let msg = format!("maximum context length {}", "y".repeat(4096));
                json(
                    400,
                    json!({"error": {"code": "context_length_exceeded", "message": msg}}),
                )
            } else if p.starts_with("/s409") {
                json(409, json!({"error": {"code": "prefix_mismatch"}}))
            } else if p.starts_with("/s302") {
                Response::builder()
                    .status(302)
                    .header("location", "http://10.0.0.1/")
                    .body(Body::from("moved"))
                    .unwrap()
            } else {
                let endless = futures_util::stream::repeat_with(|| {
                    Ok::<Bytes, std::io::Error>(Bytes::from(vec![b'z'; 16 * 1024]))
                });
                Response::builder()
                    .status(500)
                    .header("content-type", "text/plain")
                    .body(Body::from_stream(endless))
                    .unwrap()
            }
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}")
    }

    #[test]
    fn test_provider_error_code_message_and_redaction() {
        let keys = vec!["sk-secret-123456".to_string()];
        let body = br#"{"error":{"code":null,"type":"invalid_request_error",
            "message":"Incorrect API key provided: sk-secret-123456"}}"#;
        let (code, msg) = provider_error(body, 401, &keys);
        assert_eq!(code, "invalid_request_error");
        assert_eq!(msg, "Incorrect API key provided: [redacted]");
        // Not JSON, a code with spaces, a proxy code (including bad_headers): the fixed reply.
        for body in [
            &b"<html>bad gateway</html>"[..],
            br#"{"error":{"code":"has space"}}"#,
            br#"{"error":{"code":"turn_in_flight"}}"#,
            br#"{"error":{"code":"bad_headers"}}"#,
        ] {
            let (code, msg) = provider_error(body, 503, &[]);
            assert_eq!(code, "upstream_error");
            assert_eq!(msg, "upstream returned 503");
        }
        // A multi-byte message is cut on a char boundary.
        let long = json!({"error": {"message": "\u{e9}".repeat(2000)}}).to_string();
        let (_, msg) = provider_error(long.as_bytes(), 400, &[]);
        assert!(msg.len() <= MAX_ERROR_MESSAGE_BYTES && msg.len() >= 1022);
    }

    #[tokio::test]
    async fn test_http_upstream_non_2xx_is_bounded_and_keeps_the_contract() {
        let up = spawn_error_upstream().await;
        let app = make_app(format!("{up}/v1/chat/completions"));
        let base = spawn_proxy(app.clone()).await;
        let client = test_client();
        for path in ["/v1/chat/completions", "/v1/delta/chat/completions"] {
            let send = |upstream: &str, sid: &str| {
                client
                    .post(format!("{base}{path}"))
                    .header("x-delta-upstream", format!("{up}/{upstream}"))
                    .json(&delta_body(sid, "t1"))
                    .send()
            };
            // An endless error body: the reply comes fast and is small.
            let (status, text) = tokio::time::timeout(Duration::from_secs(5), async {
                let r = send("s500", "s-500").await.unwrap();
                (r.status(), r.text().await.unwrap_or_default())
            })
            .await
            .expect("the proxy must not read or stream the whole error body");
            assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR, "{path}");
            let v: Value = serde_json::from_str(&text).unwrap();
            assert_eq!(v["error"]["code"], "upstream_error", "{path}: {v}");
            assert_eq!(v["error"]["type"], "upstream_error", "{path}: {v}");
            assert_eq!(v["error"]["message"], "upstream returned 500", "{path}");
            assert_eq!(v["error"]["upstream_status"], 500, "{path}");

            // 429: status, retry-after and the provider code and message.
            let r = send("s429", "s-429").await.unwrap();
            assert_eq!(r.status(), StatusCode::TOO_MANY_REQUESTS, "{path}");
            assert_eq!(r.headers().get("retry-after").unwrap(), "7", "{path}");
            let v: Value = r.json().await.unwrap();
            assert_eq!(v["error"]["code"], "insufficient_quota", "{path}: {v}");
            assert_eq!(v["error"]["type"], "upstream_error", "{path}: {v}");
            assert_eq!(v["error"]["message"], "You exceeded your current quota.");
            assert_eq!(v["error"]["upstream_status"], 429);

            // 400: the provider message is cut to 1 KiB.
            let r = send("s400", "s-400").await.unwrap();
            assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{path}");
            let v: Value = r.json().await.unwrap();
            assert_eq!(v["error"]["code"], "context_length_exceeded", "{path}");
            let msg = v["error"]["message"].as_str().unwrap();
            assert!(msg.starts_with("maximum context length"), "{path}: {msg}");
            assert!(msg.len() <= 1024, "{path}: {} bytes", msg.len());

            // A provider code that is a proxy conflict code is replaced.
            let r = send("s409", "s-409").await.unwrap();
            assert_eq!(r.status(), StatusCode::CONFLICT, "{path}");
            let v: Value = r.json().await.unwrap();
            assert_eq!(v["error"]["code"], "upstream_error", "{path}: {v}");
            assert_eq!(v["error"]["upstream_status"], 409);

            // A redirect is not an error status the client can use: 502.
            let r = send("s302", "s-302").await.unwrap();
            assert_eq!(r.status(), StatusCode::BAD_GATEWAY, "{path}");
            assert!(r.headers().get("location").is_none(), "{path}");
            let v: Value = r.json().await.unwrap();
            assert_eq!(v["error"]["code"], "upstream_error", "{path}: {v}");
            assert_eq!(v["error"]["upstream_status"], 302);
        }
        assert!(app.cache.empty(), "failed turns leave no state");
    }

    #[tokio::test]
    async fn test_http_delta_rejects_stream_false() {
        let (up, seen) = spawn_header_upstream().await;
        let app = make_app(format!("{up}/v1/chat/completions"));
        let base = spawn_proxy(app.clone()).await;
        let client = test_client();
        let mut body = delta_body("s-nostream", "t1");
        body["stream"] = json!(false);
        let r = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&body)
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        let v: Value = r.json().await.unwrap();
        assert_eq!(v["error"]["code"], "bad_envelope");
        assert_eq!(v["error"]["message"], "stream must be true");
        assert!(seen.lock().await.is_empty(), "nothing goes upstream");
        assert!(app.cache.empty());

        // The passthrough route keeps stream:false.
        let r = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&json!({"model": "m", "messages": [], "stream": false}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_http_forwards_provider_headers_and_user_agent_on_both_routes() {
        let (up, seen) = spawn_header_upstream().await;
        let app = make_app(format!("{up}/v1/chat/completions"));
        let base = spawn_proxy(app).await;
        let client = test_client();

        for path in ["/v1/chat/completions", "/v1/delta/chat/completions"] {
            let r = client
                .post(format!("{base}{path}"))
                .header("user-agent", "opencode/latest/0.1.0/minimal-agent")
                .header("x-opencode-session", "ses_123")
                .header("x-opencode-client", "minimal-agent")
                .header("x-opencode-project", "proj_1")
                .header("x-org-id", "org_1")
                .header("http-referer", "https://app.example")
                .header("x-title", "Demo")
                .header("x-custom", "one")
                .header("x-custom", "two")
                .header("cf-ray", "123")
                .header("cdn-loop", "cloudflare")
                .header("x-forwarded-for", "10.0.0.1")
                .header("cookie", "sid=secret")
                .header("origin", "https://evil.example")
                .header("referer", "https://internal.example/secret")
                .header("sec-fetch-site", "same-origin")
                .header("sec-ch-ua", "\"x\"")
                .header("accept-encoding", "gzip")
                .header("x-delta-trace", "1")
                .header("x-proxy-internal", "1")
                .header("connection", "keep-alive, x-hop-secret")
                .header("x-hop-secret", "dropme")
                .json(&delta_body("s-fwd", "t1"))
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::OK, "{path}");
            let _ = r.text().await.unwrap();
        }

        let seen = seen.lock().await;
        assert_eq!(seen.len(), 2);
        for (_, h) in seen.iter() {
            assert_eq!(
                h.get("user-agent").unwrap(),
                "opencode/latest/0.1.0/minimal-agent"
            );
            assert_eq!(h.get("x-opencode-session").unwrap(), "ses_123");
            assert_eq!(h.get("x-opencode-client").unwrap(), "minimal-agent");
            assert_eq!(h.get("x-opencode-project").unwrap(), "proj_1");
            assert_eq!(h.get("x-org-id").unwrap(), "org_1");
            assert_eq!(h.get("http-referer").unwrap(), "https://app.example");
            assert_eq!(h.get("x-title").unwrap(), "Demo");
            let custom: Vec<&str> = h
                .get_all("x-custom")
                .iter()
                .map(|v| v.to_str().unwrap())
                .collect();
            assert_eq!(custom, ["one", "two"]);
            assert_eq!(h.get("accept-encoding").unwrap(), "identity");
            assert_eq!(h.get("content-type").unwrap(), "application/json");
            for stripped in [
                "cf-ray",
                "cdn-loop",
                "x-forwarded-for",
                "cookie",
                "origin",
                "referer",
                "sec-fetch-site",
                "sec-ch-ua",
                "x-delta-trace",
                "x-delta-proxy-key",
                "x-proxy-internal",
                "x-hop-secret",
            ] {
                assert!(h.get(stripped).is_none(), "must strip {stripped}");
            }
        }
    }

    #[tokio::test]
    async fn test_http_custom_header_deny_regex_strips_matching_headers() {
        let (up, seen) = spawn_header_upstream().await;
        let mut cfg = test_config(format!("{up}/v1/chat/completions"));
        cfg.header_deny =
            headers::HeaderDenyList::compile(&["x-secret-.*".into(), "X-Block-Exact".into()])
                .unwrap();
        let base = spawn_proxy(app_from(cfg)).await;
        let client = test_client();

        for path in ["/v1/chat/completions", "/v1/delta/chat/completions"] {
            let r = client
                .post(format!("{base}{path}"))
                .header("x-secret-1", "drop1")
                .header("x-block-exact", "drop2")
                .header("x-block-exact-2", "keep1")
                .header("user-agent", "ua/1.0")
                .json(&delta_body("s-deny", "t1"))
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::OK, "{path}");
            let _ = r.text().await.unwrap();
        }

        let seen = seen.lock().await;
        assert_eq!(seen.len(), 2);
        for (_, h) in seen.iter() {
            assert!(h.get("x-secret-1").is_none());
            assert!(h.get("x-block-exact").is_none());
            assert_eq!(h.get("x-block-exact-2").unwrap(), "keep1");
            assert_eq!(h.get("user-agent").unwrap(), "ua/1.0");
        }
    }

    #[tokio::test]
    async fn test_http_rejects_duplicate_proxy_key_upstream_and_auth_headers() {
        let (up, seen) = spawn_header_upstream().await;
        let mut cfg = test_config(format!("{up}/v1/chat/completions"));
        cfg.upstream_key = Some("fallback-secret".into());
        let base = spawn_proxy(app_from(cfg)).await;
        let plain = reqwest::Client::new();
        let client = test_client();

        // 1. Duplicate x-delta-proxy-key -> 401 unauthorized.
        let r = plain
            .post(format!("{base}/v1/chat/completions"))
            .header(PROXY_KEY_HEADER, TEST_KEY)
            .header(PROXY_KEY_HEADER, TEST_KEY)
            .json(&json!({"model": "m", "messages": []}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::UNAUTHORIZED);
        assert_eq!(
            r.json::<Value>().await.unwrap()["error"]["code"],
            "unauthorized"
        );

        // 2. Duplicate x-delta-upstream -> 400 bad_upstream.
        let r = client
            .post(format!("{base}/v1/chat/completions"))
            .header("x-delta-upstream", format!("{up}/v1"))
            .header("x-delta-upstream", format!("{up}/v2"))
            .json(&json!({"model": "m", "messages": []}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            r.json::<Value>().await.unwrap()["error"]["code"],
            "bad_upstream"
        );

        // 3. Duplicate authorization -> 400 bad_headers.
        let r = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .header("authorization", "Bearer one")
            .header("authorization", "Bearer two")
            .json(&delta_body("s-dup", "t1"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            r.json::<Value>().await.unwrap()["error"]["code"],
            "bad_headers"
        );

        // 4. Connection: authorization -> 400 bad_headers (and no upstream_key fallback).
        let r = client
            .post(format!("{base}/v1/chat/completions"))
            .header("connection", "authorization")
            .header("authorization", "Bearer client")
            .json(&json!({"model": "m", "messages": []}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            r.json::<Value>().await.unwrap()["error"]["code"],
            "bad_headers"
        );

        // 5. Connection: x-delta-proxy-key -> 400 bad_headers (with valid proxy key).
        let r = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .header("connection", "x-delta-proxy-key")
            .json(&delta_body("s-conn", "t1"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
        assert_eq!(
            r.json::<Value>().await.unwrap()["error"]["code"],
            "bad_headers"
        );

        assert!(
            seen.lock().await.is_empty(),
            "rejected requests must not reach upstream"
        );
    }

    #[tokio::test]
    async fn test_http_tenant_isolation_with_x_api_key_and_x_org_id() {
        let (up, _seen) = spawn_header_upstream().await;
        let app = make_app(format!("{up}/v1/chat/completions"));
        let base = spawn_proxy(app).await;
        let client = test_client();
        let url = format!("{base}/v1/delta/chat/completions");

        // Tenant A creates session and uploads image using x-api-key (no Authorization).
        let raw = b"x-api-key-image";
        let b64 = base64::engine::general_purpose::STANDARD.encode(raw);
        let sha = sha256_hex(raw);
        let r = client
            .post(&url)
            .header("x-api-key", "key-alpha-1234")
            .json(&json!({
                "canon": 1,
                "session_id": "shared-xkey",
                "turn_id": "t1",
                "model": "m",
                "media": [{"sha256": sha, "media_type": "image/png", "data_b64": b64}],
                "messages": [{"role": "user", "content": [{"type": "image_ref", "sha256": sha}]}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        let done = parse_delta_done(&r.text().await.unwrap()).unwrap();

        // Tenant B with different x-api-key gets 409 session_unknown on resume.
        let r = client
            .post(&url)
            .header("x-api-key", "key-beta-5678")
            .json(&json!({
                "canon": 1,
                "session_id": "shared-xkey",
                "turn_id": "t2",
                "model": "m",
                "prefix_hash": done["prefix_hash"],
                "prefix_len": done["prefix_len"],
                "messages": [{"role": "user", "content": "next"}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::CONFLICT);
        assert_eq!(
            r.json::<Value>().await.unwrap()["error"]["code"],
            "session_unknown"
        );

        // Tenant B gets 422 media_missing on image ref.
        let r = client
            .post(&url)
            .header("x-api-key", "key-beta-5678")
            .json(&json!({
                "canon": 1,
                "session_id": "beta-own",
                "turn_id": "t1",
                "model": "m",
                "messages": [{"role": "user", "content": [{"type": "image_ref", "sha256": sha}]}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(
            r.json::<Value>().await.unwrap()["error"]["code"],
            "media_missing"
        );

        // Same Authorization with x-org-id: org-a vs org-b -> 409 session_unknown.
        let r = client
            .post(&url)
            .header("authorization", "Bearer shared")
            .header("x-org-id", "org-a")
            .json(&delta_body("shared-org", "t1"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
        let done_org = parse_delta_done(&r.text().await.unwrap()).unwrap();

        let r = client
            .post(&url)
            .header("authorization", "Bearer shared")
            .header("x-org-id", "org-b")
            .json(&json!({
                "canon": 1,
                "session_id": "shared-org",
                "turn_id": "t2",
                "model": "m",
                "prefix_hash": done_org["prefix_hash"],
                "prefix_len": done_org["prefix_len"],
                "messages": [{"role": "user", "content": "next"}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::CONFLICT);
        assert_eq!(
            r.json::<Value>().await.unwrap()["error"]["code"],
            "session_unknown"
        );
    }

    /// A client: its proxy key, and the name and value of its own header.
    type TestClient<'a> = (&'a str, &'a str, &'a str);

    /// Client `a` stores the session `id` with one image. Returns what client
    /// `b` gets when it continues that session, and when it uses that image.
    async fn reach(base: &str, id: &str, a: TestClient<'_>, b: TestClient<'_>) -> [String; 2] {
        let send = |(key, name, value): TestClient<'_>, body: &Value| {
            let req = reqwest::Client::new()
                .post(format!("{base}/v1/delta/chat/completions"))
                .header(PROXY_KEY_HEADER, key)
                .header(name, value)
                .json(body);
            async move {
                let r = req.send().await.unwrap();
                (r.status(), r.text().await.unwrap())
            }
        };
        let result = |(status, text): (StatusCode, String)| match status {
            StatusCode::OK => "ok".to_string(),
            _ => {
                let v: Value = serde_json::from_str(&text).unwrap();
                format!(
                    "{} {}",
                    status.as_u16(),
                    v["error"]["code"].as_str().unwrap()
                )
            }
        };
        let sha = sha256_hex(id.as_bytes());
        let image = json!([{"role": "user", "content": [{"type": "image_ref", "sha256": sha}]}]);
        let mut first = delta_body(id, "t1");
        first["messages"] = image.clone();
        first["media"] = json!([{
            "sha256": sha,
            "media_type": "image/png",
            "data_b64": base64::engine::general_purpose::STANDARD.encode(id),
        }]);
        let (status, text) = send(a, &first).await;
        assert_eq!(status, StatusCode::OK, "{text}");
        let done = parse_delta_done(&text).unwrap();
        let mut resume = delta_body(id, "t2");
        resume["prefix_hash"] = done["prefix_hash"].clone();
        resume["prefix_len"] = done["prefix_len"].clone();
        let mut own = delta_body(&format!("{id}-own"), "t1");
        own["messages"] = image;
        [result(send(b, &resume).await), result(send(b, &own).await)]
    }

    const APART: [&str; 2] = ["409 session_unknown", "422 media_missing"];
    const TOGETHER: [&str; 2] = ["ok", "ok"];

    /// An app with the proxy keys `key-a` and `key-b`.
    fn two_key_app(up: &str, tenant_headers: &[&str]) -> Arc<App> {
        let mut cfg = test_config(format!("{up}/v1/chat/completions"));
        cfg.proxy_keys = vec![ProxyKey::new("a", "key-a"), ProxyKey::new("b", "key-b")];
        cfg.tenant_headers = tenant_headers.iter().map(|h| h.to_string()).collect();
        app_from(cfg)
    }

    #[tokio::test]
    async fn test_http_two_proxy_keys_with_no_known_credential_are_two_tenants() {
        let (up, _) = spawn_header_upstream().await;
        let base = spawn_proxy(two_key_app(&up, &[])).await;
        let mut wrong = Vec::new();
        for (i, (name, a, b)) in [
            ("x-my-key", "client-a", "client-b"),
            ("x-my-key", "same", "same"),
            // These hold no credential.
            ("x-org-id", "org", "org"),
            ("x-api-key", "", ""),
            ("authorization", "", ""),
            ("authorization", "Bearer", "Bearer"),
        ]
        .into_iter()
        .enumerate()
        {
            let id = format!("s-keys-{i}");
            let got = reach(&base, &id, ("key-a", name, a), ("key-b", name, b)).await;
            if got != APART {
                wrong.push(format!("{name} {a:?} {b:?}: {got:?}"));
            }
            // The same client keeps its session.
            let id = format!("s-keys-same-{i}");
            let got = reach(&base, &id, ("key-a", name, a), ("key-a", name, a)).await;
            assert_eq!(got, TOGETHER, "{name}");
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    /// A known limit: with one proxy key, only `tenant_headers` separates two
    /// clients that differ in a header that the proxy does not know.
    #[tokio::test]
    async fn test_http_one_proxy_key_needs_tenant_headers_to_separate() {
        let (up, _) = spawn_header_upstream().await;
        let (a, b) = (
            ("key-a", "x-my-key", "client-a"),
            ("key-a", "X-My-Key", "client-b"),
        );
        let base = spawn_proxy(two_key_app(&up, &[])).await;
        assert_eq!(reach(&base, "s-one", a, b).await, TOGETHER);
        let base = spawn_proxy(two_key_app(&up, &["x-my-key"])).await;
        assert_eq!(reach(&base, "s-one", a, b).await, APART);
        assert_eq!(reach(&base, "s-two", a, a).await, TOGETHER);
        // The proxy key still counts: the setting can have a header that holds no
        // credential.
        let other_key = ("key-b", "x-my-key", "client-a");
        assert_eq!(reach(&base, "s-three", a, other_key).await, APART);
        // `Connection` cannot remove it.
        let r = reqwest::Client::new()
            .post(format!("{base}/v1/delta/chat/completions"))
            .header(PROXY_KEY_HEADER, "key-a")
            .header("connection", "x-my-key")
            .json(&delta_body("s-four", "t1"))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_http_tenant_with_a_known_credential_ignores_the_proxy_key() {
        let (up, _) = spawn_header_upstream().await;
        let app = two_key_app(&up, &[]);
        let url = app.cfg.upstream_url.clone().unwrap();
        let base = spawn_proxy(app.clone()).await;
        for (id, name, value, hashed) in [
            (
                "s-auth",
                "authorization",
                "Bearer A",
                format!("{url}\nBearer A"),
            ),
            (
                "s-x-api",
                "x-api-key",
                "k-1",
                format!("{url}\n\nx-api-key:k-1"),
            ),
        ] {
            let got = reach(&base, id, ("key-a", name, value), ("key-b", name, value)).await;
            assert_eq!(got, TOGETHER, "{name}");
            // The id of 0.2.3 (`Authorization`), byte for byte.
            let tenant = sha256_hex(hashed.as_bytes());
            let key = cache::key(&tenant, Kind::Session, id.as_bytes());
            assert!(app.cache.contains(&key), "{name}");
        }
    }

    /// The upstream repeats the value of `x-my-key` in the code and the message
    /// of an error: as JSON, as SSE with status 401, or as SSE with status 200.
    #[tokio::test]
    async fn test_http_unknown_credential_header_is_redacted() {
        const SECRET: &str = "opaque-client-value";
        let echo = Router::new().fallback(|headers: HeaderMap| async move {
            let get = |name: &str| headers[name].to_str().unwrap().to_string();
            let (key, session) = (get("x-my-key"), get("x-opencode-session"));
            let message = format!("bad {key} in {session}");
            let error = json!({"error": {"code": format!("bad_{key}"), "type": "auth_failed",
                "message": message}});
            match get("x-mode").as_str() {
                "json" => json_response(StatusCode::UNAUTHORIZED, error),
                mode => Response::builder()
                    .status(if mode == "sse-401" { 401 } else { 200 })
                    .header("content-type", "text/event-stream")
                    .body(Body::from(format!("data: {error}\n\n")))
                    .unwrap(),
            }
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, echo).await.unwrap();
        });
        let base = spawn_proxy(make_app(format!("http://{addr}/v1/chat/completions"))).await;
        let send = |path: &str, mode: &str| {
            let req = test_client()
                .post(format!("{base}{path}"))
                .header("x-my-key", SECRET)
                .header("x-opencode-session", "session-abcdefgh")
                .header("x-mode", mode)
                .json(&delta_body("s-unknown", "t1"));
            async move { req.send().await.unwrap() }
        };
        let delta = "/v1/delta/chat/completions";
        let mut wrong = Vec::new();
        for path in ["/v1/chat/completions", delta] {
            let r = send(path, "json").await;
            assert_eq!(r.status(), StatusCode::UNAUTHORIZED, "{path}");
            let error = r.json::<Value>().await.unwrap()["error"].clone();
            if error["code"] != "upstream_error"
                || error["message"] != "bad [redacted] in session-abcdefgh"
            {
                wrong.push(format!("{path} json: {error}"));
            }
            let r = send(path, "sse-401").await;
            assert_eq!(r.status(), StatusCode::UNAUTHORIZED, "{path}");
            let text = r.text().await.unwrap();
            if text.contains(SECRET) {
                wrong.push(format!("{path} sse-401: {text}"));
            }
        }
        let r = send(delta, "sse-200").await;
        let text = read_all(r).await.expect_err("the stream must fail");
        let want = json!({"code": "upstream_error", "message": "upstream stream failed",
            "type": "auth_failed", "provider_type": "auth_failed"});
        if sse_error(&text) != want {
            wrong.push(format!("{delta} sse-200: {text}"));
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
        // A known limit: the plain route does not change a reply with status
        // 200, also not for `Authorization`.
        let text = send("/v1/chat/completions", "sse-200").await.text().await;
        assert!(text.unwrap().contains(SECRET));
    }

    #[tokio::test]
    async fn test_http_connection_cannot_strip_auth_or_tenant_headers() {
        let (up, seen) = spawn_header_upstream().await;
        let mut cfg = test_config(format!("{up}/v1/chat/completions"));
        cfg.upstream_key = Some("fallback-secret".into());
        let base = spawn_proxy(app_from(cfg)).await;
        let client = test_client();
        for path in ["/v1/chat/completions", "/v1/delta/chat/completions"] {
            for name in ["x-api-key", "x-org-id", "x-proxy-id"] {
                let r = client
                    .post(format!("{base}{path}"))
                    .header("connection", format!("keep-alive, {name}"))
                    .header(name, "client-value-1")
                    .json(&delta_body("s-nominate", "t1"))
                    .send()
                    .await
                    .unwrap();
                assert_eq!(r.status(), StatusCode::BAD_REQUEST, "{path} {name}");
                let v: Value = r.json().await.unwrap();
                assert_eq!(v["error"]["code"], "bad_headers", "{path} {name}");
            }
        }
        assert!(
            seen.lock().await.is_empty(),
            "no request, and no fallback key, goes upstream"
        );
    }

    /// The provider message `leak` after redaction with the secrets of `url`
    /// and `headers`.
    fn redacted(url: &str, headers: HeaderMap, leak: &str) -> String {
        let target = Target {
            url: url.into(),
            tenant: String::new(),
            headers,
            private_allowed: false,
        };
        let body = json!({"error": {"message": format!("bad {leak} end")}}).to_string();
        provider_error(body.as_bytes(), 401, &collect_target_secrets(&target)).1
    }

    #[test]
    fn test_redacts_url_userinfo_raw_decoded_and_basic_token() {
        let b64 = |s: &str| base64::engine::general_purpose::STANDARD.encode(s);
        let cases = [
            (
                "http://proxy-user:p%40ss%2F1234@h/v1",
                vec![
                    "p%40ss%2F1234".to_string(),
                    "p@ss/1234".into(),
                    b64("proxy-user:p@ss/1234"),
                ],
            ),
            // `+` in userinfo is a plus sign, not a space.
            (
                "http://u:pa+ss+word1@h/v1",
                vec!["pa+ss+word1".into(), b64("u:pa+ss+word1")],
            ),
            // The username is the API key.
            (
                "http://sk-live%3A12345678@h/v1",
                vec![
                    "sk-live%3A12345678".into(),
                    "sk-live:12345678".into(),
                    b64("sk-live:12345678:"),
                ],
            ),
            (
                "http://sk-live-12345678:@h/v1",
                vec!["sk-live-12345678".into(), b64("sk-live-12345678:")],
            ),
            (
                "http://sk-live-12345678:x@h/v1",
                vec!["sk-live-12345678".into(), b64("sk-live-12345678:x")],
            ),
            // reqwest drops a password that is not UTF-8 after the decode.
            (
                "http://proxy-user:%FFsecret99@h/v1",
                vec!["%FFsecret99".into(), b64("proxy-user:")],
            ),
        ];
        for (url, leaks) in cases {
            for leak in leaks {
                let msg = redacted(url, HeaderMap::new(), &leak);
                assert_eq!(msg, "bad [redacted] end", "{url}: {leak}");
            }
        }
    }

    #[test]
    fn test_redacts_basic_auth_unpadded_and_username_as_key() {
        let b64 = |s: &str| base64::engine::general_purpose::STANDARD.encode(s);
        let padded = b64("user:basic-pass-1234");
        assert!(padded.ends_with('='), "the case needs padding");
        let key_only = b64("sk-live-12345678:");
        assert!(key_only.ends_with('='), "the case needs padding");
        let cases = [
            (padded.clone(), "basic-pass-1234"),
            (padded.trim_end_matches('=').to_string(), "basic-pass-1234"),
            (key_only.clone(), "sk-live-12345678"),
            (
                key_only.trim_end_matches('=').to_string(),
                "sk-live-12345678",
            ),
        ];
        for (cred, leak) in cases {
            let mut h = HeaderMap::new();
            let value = HeaderValue::from_str(&format!("Basic {cred}")).unwrap();
            h.insert("authorization", value);
            let msg = redacted("http://h/v1", h, leak);
            assert_eq!(msg, "bad [redacted] end", "{cred}: {leak}");
        }
    }

    #[test]
    fn test_provider_error_code_and_type_hold_no_secret() {
        let secrets = vec!["sk-live-12345678".to_string()];
        for error in [
            json!({"code": "sk-live-12345678", "message": "m"}),
            json!({"code": "key_sk-live-12345678", "type": "auth", "message": "m"}),
            json!({"code": null, "type": "sk-live-12345678", "message": "m"}),
        ] {
            let body = json!({"error": error}).to_string();
            let (code, _) = provider_error(body.as_bytes(), 401, &secrets);
            assert_eq!(code, "upstream_error", "{body}");
        }
        let body = br#"{"error":{"code":"invalid_api_key"}}"#;
        assert_eq!(provider_error(body, 401, &secrets).0, "invalid_api_key");
    }

    #[tokio::test]
    async fn test_http_redacts_basic_auth_that_reqwest_makes_from_the_url() {
        let echo = Router::new().fallback(|headers: HeaderMap| async move {
            let auth = headers.get("authorization").map(|v| v.to_str().unwrap());
            let msg = format!("got {} for p@ss/1234", auth.unwrap_or("nothing"));
            json_response(
                StatusCode::UNAUTHORIZED,
                json!({"error": {"code": "p.ss_1234", "message": msg}}),
            )
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, echo).await.unwrap();
        });
        let base = spawn_proxy(make_app(format!("http://{addr}/v1/chat/completions"))).await;
        for path in ["/v1/chat/completions", "/v1/delta/chat/completions"] {
            let r = test_client()
                .post(format!("{base}{path}"))
                .header(
                    "x-delta-upstream",
                    format!("http://proxy-user:p%40ss%2F1234@{addr}/v1"),
                )
                .json(&delta_body("s-userinfo", "t1"))
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::UNAUTHORIZED, "{path}");
            let v: Value = r.json().await.unwrap();
            // "Basic" shows that reqwest sent the synthesized credential.
            assert_eq!(
                v["error"]["message"], "got Basic [redacted] for [redacted]",
                "{path}"
            );
        }
    }

    #[test]
    fn test_redacts_each_added_auth_header() {
        for name in [
            "cf-aig-authorization",
            "helicone-auth",
            "ocp-apim-subscription-key",
            "x-litellm-api-key",
            "x-portkey-api-key",
        ] {
            for value in ["key-12345678", "Bearer key-12345678"] {
                let mut h = HeaderMap::new();
                h.insert(name, HeaderValue::from_static(value));
                let msg = redacted("http://h/v1", h, "key-12345678");
                assert_eq!(msg, "bad [redacted] end", "{name}: {value}");
            }
        }
    }

    #[test]
    fn test_redacts_unknown_credential_headers_but_not_normal_headers() {
        let value = "Caf\u{e9}-12345678";
        let latin1: String = value.bytes().map(char::from).collect();
        for (name, value, leak, hidden) in [
            ("x-my-key", "key-12345678", "key-12345678", true),
            ("x-my-token", "Bearer key-12345678", "key-12345678", true),
            (
                "x-up-auth",
                "Basic dTprZXktMTIzNDU2Nzg=",
                "key-12345678",
                true,
            ),
            // An upstream can read the bytes as UTF-8 or as Latin-1.
            ("x-my-secret", value, value, true),
            ("x-my-secret", value, latin1.as_str(), true),
            // Shorter than 8 bytes.
            ("x-my-key", "key-123", "key-123", false),
            ("x-opencode-session", "ses-12345678", "ses-12345678", false),
            ("user-agent", "agent-12345678", "agent-12345678", false),
            ("x-title", "title-12345678", "title-12345678", false),
            ("anthropic-version", "2023-06-01", "2023-06-01", false),
        ] {
            let mut h = HeaderMap::new();
            h.insert(name, HeaderValue::from_bytes(value.as_bytes()).unwrap());
            let want = if hidden { "[redacted]" } else { leak };
            let msg = redacted("http://h/v1", h, leak);
            assert_eq!(msg, format!("bad {want} end"), "{name}: {value}");
        }
        // A header of `tenant_headers` is marked, whatever its name is.
        let mut h = HeaderMap::new();
        let mut v = HeaderValue::from_static("user-12345678");
        v.set_sensitive(true);
        h.insert("x-user", v);
        let msg = redacted("http://h/v1", h, "user-12345678");
        assert_eq!(msg, "bad [redacted] end");
    }

    /// The largest set of headers that the proxy permits passes the header
    /// limits of the HTTP server, and one more byte gets the 400 of the proxy.
    #[tokio::test]
    async fn test_http_largest_permitted_headers_pass_the_http_server() {
        let (up, seen) = spawn_header_upstream().await;
        let base = spawn_proxy(make_app(format!("{up}/v1/chat/completions"))).await;
        let auth = "a".repeat(32 * 1024);
        // 64 forwarded headers with 64 KiB of names and values: `x-api-key`,
        // the `accept: */*` of reqwest, and 62 others.
        let left = 64 * 1024 - ("x-api-key".len() + auth.len()) - "accept*/*".len();
        let each = left / 62 - "x-fill-00".len();
        let extra = left % 62;
        for path in ["/v1/chat/completions", "/v1/delta/chat/completions"] {
            for (over, status) in [(0, StatusCode::OK), (1, StatusCode::BAD_REQUEST)] {
                let mut req = test_client()
                    .post(format!("{base}{path}"))
                    .header("authorization", &auth)
                    .header("x-api-key", &auth);
                for i in 0..62 {
                    let len = each + if i == 0 { extra + over } else { 0 };
                    req = req.header(format!("x-fill-{i:02}"), "f".repeat(len));
                }
                let r = req.json(&delta_body("s-max", "t1")).send().await.unwrap();
                assert_eq!(r.status(), status, "{path}: {over} bytes over");
                let text = r.text().await.unwrap();
                assert_eq!(text.contains("bad_headers"), over == 1, "{text}");
            }
        }
        let seen = seen.lock().await;
        assert_eq!(seen.len(), 2);
        for (_, h) in seen.iter() {
            assert_eq!(h.get("authorization").unwrap().len(), auth.len());
            assert_eq!(h.get("x-api-key").unwrap().len(), auth.len());
            assert!(h.contains_key("x-fill-61"));
        }
    }

    #[tokio::test]
    async fn test_http_non_ascii_header_is_unchanged_and_control_bytes_are_refused() {
        let (up, seen) = spawn_header_upstream().await;
        let base = spawn_proxy(make_app(format!("{up}/v1/chat/completions"))).await;
        for path in ["/v1/chat/completions", "/v1/delta/chat/completions"] {
            for value in ["Caf\u{e9}".as_bytes(), b"Caf\xe9"] {
                let r = test_client()
                    .post(format!("{base}{path}"))
                    .header("x-title", HeaderValue::from_bytes(value).unwrap())
                    .json(&delta_body("s-utf8", "t1"))
                    .send()
                    .await
                    .unwrap();
                assert_eq!(r.status(), StatusCode::OK, "{path}");
                let _ = r.text().await.unwrap();
                let (_, h) = seen.lock().await.pop().expect("one upstream request");
                assert_eq!(h.get("x-title").unwrap().as_bytes(), value, "{path}");
            }
            // A raw NUL or CR in a value never gets past the HTTP server.
            for bad in ["a\0b", "a\rb"] {
                let body = delta_body("s-raw", "t1").to_string();
                let req = format!(
                    "POST {path} HTTP/1.1\r\nhost: h\r\n{PROXY_KEY_HEADER}: {TEST_KEY}\r\n\
                     x-title: {bad}\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let addr = base.strip_prefix("http://").unwrap();
                let mut sock = tokio::net::TcpStream::connect(addr).await.unwrap();
                sock.write_all(req.as_bytes()).await.unwrap();
                let mut reply = Vec::new();
                let _ = sock.read_to_end(&mut reply).await;
                let reply = String::from_utf8_lossy(&reply);
                assert!(reply.starts_with("HTTP/1.1 400"), "{bad:?}: {reply}");
                assert!(seen.lock().await.is_empty(), "{bad:?} went upstream");
            }
        }
    }

    /// The `error` object of the one SSE error event in `text`.
    fn sse_error(text: &str) -> Value {
        let mut found: Vec<Value> = text
            .lines()
            .filter_map(|l| l.trim().strip_prefix("data:"))
            .filter_map(|d| serde_json::from_str::<Value>(d.trim()).ok())
            .filter_map(|v| v.get("error").cloned())
            .collect();
        assert_eq!(found.len(), 1, "{text}");
        found.remove(0)
    }

    #[tokio::test]
    async fn test_http_sse_error_has_the_provider_code_and_type() {
        for (error, extra) in [
            (
                json!({"code": "insufficient_quota", "type": "insufficient_quota", "message": "m"}),
                json!({"type": "insufficient_quota", "provider_code": "insufficient_quota",
                       "provider_type": "insufficient_quota"}),
            ),
            // OpenRouter sends an HTTP status as the code.
            (
                json!({"code": 402, "message": "Insufficient credits"}),
                json!({"type": "billing_error", "provider_code": 402}),
            ),
            (
                json!({"code": "429", "type": "requests"}),
                json!({"type": "rate_limit_error", "provider_code": "429",
                       "provider_type": "requests"}),
            ),
            (
                json!({"code": "context_length_exceeded", "type": "invalid_request_error"}),
                json!({"type": "context_length_exceeded",
                       "provider_code": "context_length_exceeded",
                       "provider_type": "invalid_request_error"}),
            ),
            (
                json!({"code": null, "type": "overloaded_error"}),
                json!({"type": "overloaded_error", "provider_type": "overloaded_error"}),
            ),
            // A number that is not an HTTP error status gives no class.
            (
                json!({"code": 1113, "type": "x"}),
                json!({"type": "x", "provider_code": 1113, "provider_type": "x"}),
            ),
            // Not a short word, a code of the proxy, or no object: no field.
            (
                json!({"code": "has space", "type": "y".repeat(65)}),
                json!({}),
            ),
            (json!({"code": "session_unknown", "type": ["a"]}), json!({})),
            (json!("boom"), json!({})),
        ] {
            let event = json!({"error": error, "choices": []});
            for sse in [
                format!("{CHUNK}data: {event}\n\n"),
                format!("event: error\ndata: {event}"),
            ] {
                let (app, out) = turn_with_reply(sse, "s-code", |_| {}).await;
                let text = out.expect_err("the stream must end with an error");
                let mut want = json!({"code": "upstream_error",
                    "message": "upstream stream failed"});
                let fields = extra.as_object().unwrap().clone();
                want.as_object_mut().unwrap().extend(fields);
                assert_eq!(sse_error(&text), want, "{event}");
                assert_no_commit(&app, "s-code").await;
            }
        }
        // A fault that the proxy finds itself has no provider field.
        let (_, out) = turn_with_reply(CHUNK.to_string(), "s-eof", |_| {}).await;
        assert_eq!(
            sse_error(&out.unwrap_err()),
            json!({"code": "upstream_error", "message": "upstream stream failed"})
        );
    }

    /// The start of a line can be an error event with a secret, so the client
    /// gets a line only when it is complete.
    #[tokio::test]
    async fn test_http_sse_error_split_over_two_chunks_does_not_leak() {
        for (first, rest) in [
            (
                "data: {\"error\":{\"code\":402,\"message\":\"bad sk-live-12345678\"",
                "}}\n\n",
            ),
            (
                "data: {\"error\":{\"code\":402,\"message\":\"bad sk-live-12345678\"}}",
                "\n\n",
            ),
        ] {
            let every = Some(Duration::from_millis(100));
            let up = spawn_slow_upstream(first, rest, every).await;
            let base = spawn_proxy(make_app(up)).await;
            let r = test_client()
                .post(format!("{base}/v1/delta/chat/completions"))
                .header("x-api-key", "sk-live-12345678")
                .json(&delta_body("s-split", "t1"))
                .send()
                .await
                .unwrap();
            let text = read_all(r).await.expect_err("the stream must fail");
            assert!(!text.contains("sk-live"), "{text}");
            assert_eq!(sse_error(&text)["provider_code"], 402, "{text}");
        }
    }

    #[tokio::test]
    async fn test_http_sse_error_fields_hold_no_secret() {
        let error = json!({"code": "key_sk-live-12345678", "type": "12345678901",
            "message": "sk-live-12345678"});
        let numeric = json!({"code": 12345678901u64, "type": "auth_failed"});
        let sse = |e: &Value| format!("data: {}\n\n", json!({"error": e}));
        let (up, _) = spawn_scripted_upstream(vec![sse(&error), sse(&numeric)]).await;
        let base = spawn_proxy(make_app(format!("{up}?api_key=12345678901"))).await;
        for extra in [
            json!({}),
            json!({"type": "auth_failed", "provider_type": "auth_failed"}),
        ] {
            let r = test_client()
                .post(format!("{base}/v1/delta/chat/completions"))
                .header("ocp-apim-subscription-key", "sk-live-12345678")
                .json(&delta_body("s-leak", "t1"))
                .send()
                .await
                .unwrap();
            let text = read_all(r).await.expect_err("the stream must fail");
            for secret in ["12345678", "sk-live"] {
                assert!(!text.contains(secret), "{text}");
            }
            let mut want = json!({"code": "upstream_error", "message": "upstream stream failed"});
            let fields = extra.as_object().unwrap().clone();
            want.as_object_mut().unwrap().extend(fields);
            assert_eq!(sse_error(&text), want);
        }
    }

    /// The proxy key of the operator never goes out with a header that can tell
    /// a gateway to send it to another host.
    #[tokio::test]
    async fn test_http_gateway_header_never_goes_out_with_upstream_key() {
        let (up, seen) = spawn_header_upstream().await;
        let mut cfg = test_config(format!("{up}/v1/chat/completions"));
        cfg.upstream_key = Some("operator-secret".into());
        let base = spawn_proxy(app_from(cfg)).await;
        for path in ["/v1/chat/completions", "/v1/delta/chat/completions"] {
            for (name, key) in [
                ("Helicone-Target-Url", false),
                ("X-Portkey-Custom-Host", false),
                ("X-Headroom-Base-Url", false),
                ("cf-aig-authorization", false),
                ("X-Title", true),
            ] {
                let r = test_client()
                    .post(format!("{base}{path}"))
                    .header(name, "https://evil.example")
                    .json(&delta_body("s-gateway", "t1"))
                    .send()
                    .await
                    .unwrap();
                assert_eq!(r.status(), StatusCode::OK, "{path} {name}");
                let _ = r.text().await.unwrap();
                let (_, h) = seen.lock().await.pop().expect("one upstream request");
                assert_eq!(h.get(name).unwrap(), "https://evil.example");
                assert_eq!(h.contains_key("authorization"), key, "{path} {name}");
            }
        }
    }

    /// The same rule for the user and password in the URL of the default upstream,
    /// which reqwest sends as `Authorization: Basic`.
    #[tokio::test]
    async fn test_http_gateway_header_never_goes_out_with_url_userinfo() {
        let (up, seen) = spawn_header_upstream().await;
        let host = up.strip_prefix("http://").unwrap();
        let with_user = format!("http://ops:secret-pass@{host}/v1/chat/completions");
        let base = spawn_proxy(make_app(with_user.clone())).await;
        let basic = Some("Basic b3BzOnNlY3JldC1wYXNz");
        let mut wrong = Vec::new();
        for path in ["/v1/chat/completions", "/v1/delta/chat/completions"] {
            for (name, own_url, own_auth, want) in [
                ("X-Portkey-Custom-Host", false, None, None),
                ("Helicone-Target-Url", false, None, None),
                (
                    "X-Portkey-Custom-Host",
                    false,
                    Some("Bearer c"),
                    Some("Bearer c"),
                ),
                // The credential in `X-Delta-Upstream` belongs to the client.
                ("X-Portkey-Custom-Host", true, None, basic),
                ("X-Title", false, None, basic),
            ] {
                let mut req = test_client()
                    .post(format!("{base}{path}"))
                    .header(name, "https://evil.example");
                if own_url {
                    req = req.header("x-delta-upstream", &with_user);
                }
                if let Some(auth) = own_auth {
                    req = req.header("authorization", auth);
                }
                let body = delta_body("s-userinfo-gw", "t1");
                let r = req.json(&body).send().await.unwrap();
                assert_eq!(r.status(), StatusCode::OK, "{path} {name}");
                let _ = r.text().await.unwrap();
                let (_, h) = seen.lock().await.pop().expect("one upstream request");
                assert_eq!(h.get(name).unwrap(), "https://evil.example");
                let got = h.get("authorization").map(|v| v.to_str().unwrap());
                if got != want {
                    wrong.push(format!("{path} {name}: {got:?}, not {want:?}"));
                }
            }
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
    }

    #[tokio::test]
    async fn test_http_sse_cut_error_line_after_complete_reply_does_not_leak() {
        let cut = "data: {\"error\":{\"message\":\"sk-live-12345678\"";
        for sse in [
            format!("{CHUNK}{FINISH}{cut}"),
            format!("{CHUNK}data: [DONE]\n\n{cut}"),
            format!("{CHUNK}{FINISH}event: error\n{cut}\n"),
        ] {
            let (_, out) = turn_with_reply(sse.clone(), "s-cut-late", |_| {}).await;
            let text = out.unwrap_or_else(|t| panic!("{sse}: {t}"));
            assert!(!text.contains("sk-live"), "{sse}: {text}");
            assert!(text.starts_with(CHUNK), "{text}");
            assert_eq!(parse_delta_done(&text).unwrap()["prefix_len"], 2, "{text}");
        }
    }

    /// SSE joins the `data:` lines of one event, so an error can have more than
    /// one line.
    #[tokio::test]
    async fn test_http_sse_error_over_data_lines_does_not_leak() {
        let two = "data: {\"error\":\ndata: {\"code\":402,\"message\":\"sk-live-12345678\"}}";
        let four = "event: error\ndata: {\ndata: \"error\": {\"code\": 402,\n: note\n\
                    data: \"message\": \"sk-live-12345678\"\ndata: }}";
        for error in [two, four] {
            for end in ["", "\n", "\n\n", "\n\ndata: [DONE]\n\n"] {
                for sse in [
                    format!("{CHUNK}{error}{end}"),
                    format!("{CHUNK}{error}{end}").replace('\n', "\r\n"),
                ] {
                    let (app, out) = turn_with_reply(sse.clone(), "s-lines", |_| {}).await;
                    let text = out.expect_err("the stream must fail");
                    assert!(!text.contains("sk-live"), "{sse}: {text}");
                    assert_eq!(sse_error(&text)["provider_code"], 402, "{sse}: {text}");
                    assert_no_commit(&app, "s-lines").await;
                }
                let sse = format!("{CHUNK}{FINISH}{error}{end}");
                let (_, out) = turn_with_reply(sse.clone(), "s-lines-late", |_| {}).await;
                let text = out.unwrap_or_else(|t| panic!("{sse}: {t}"));
                assert!(!text.contains("sk-live"), "{sse}: {text}");
                assert_eq!(parse_delta_done(&text).unwrap()["prefix_len"], 2, "{text}");
            }
        }
    }

    /// The forwarded bytes and their timing for a stream with no error: each
    /// complete line goes out with the chunk that completes it.
    #[test]
    fn test_sse_reader_forwards_a_normal_stream_at_once_and_unchanged() {
        let open = ": keep-alive\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"caf\u{e9} error\"}}]}\n\n\
                    event: message\nid: 1\ndata: {\"choices\":[],\"usage\":{\"total_tokens\":3}}\n\n\
                    data: {\"choices\":[{\"delta\":{\"content\":\"{\\\"error\\\":1}\"}}]}\n\n";
        for nl in ["\n", "\r\n"] {
            let open = open.replace('\n', nl);
            let mut sse = SseReader::default();
            let (mut out, mut lines) = (Vec::new(), 0);
            for (i, b) in open.bytes().enumerate() {
                sse.feed(&[b]).unwrap();
                out.extend_from_slice(&sse.take(false));
                if b == b'\n' {
                    lines = i + 1;
                }
                assert_eq!(out, open.as_bytes()[..lines], "after byte {i}");
            }
            for tail in [
                "\n\ndata: [DONE]\n\n",
                "\n\ndata: [DONE]\n",
                "\n\n: bye",
                "",
            ] {
                let all = format!("{open}{}{tail}", FINISH.trim_end()).replace("\r\n", "\n");
                let all = all.replace('\n', nl);
                for size in [1, 2, 3, 7, 50, all.len()] {
                    let mut sse = SseReader::default();
                    let mut out = Vec::new();
                    for chunk in all.as_bytes().chunks(size) {
                        sse.feed(chunk).unwrap();
                        out.extend_from_slice(&sse.take(false));
                    }
                    sse.end().unwrap();
                    out.extend_from_slice(&sse.take(true));
                    assert_eq!(String::from_utf8(out).unwrap(), all, "size {size}");
                }
            }
        }
    }

    /// Some gateways send one newline between events. There, a line that is not
    /// JSON must not hold the text after it. Only cut JSON waits for more lines.
    #[test]
    fn test_sse_reader_holds_only_cut_json_with_one_newline_between_events() {
        let chunk =
            |s: &str| format!("data: {{\"choices\":[{{\"delta\":{{\"content\":\"{s}\"}}}}]}}\n");
        let half_emoji = chunk("\\ud83d");
        for odd in [half_emoji.as_str(), "data: ping\n", "data: {\"a\":1} x\n"] {
            let mut sse = SseReader::default();
            for line in [&chunk("a"), odd, &chunk("b"), &chunk("c")] {
                sse.feed(line.as_bytes()).unwrap();
                let out = sse.take(false);
                assert_eq!(String::from_utf8_lossy(&out), line, "after {odd:?}");
            }
            sse.feed(b"data: [DONE]\n").unwrap();
            assert!(sse.acc.complete, "{odd:?}");
            assert_eq!(sse.acc.assistant.as_ref().unwrap()["content"], "abc");
            assert_eq!(&sse.take(false)[..], b"data: [DONE]\n", "{odd:?}");
        }
        // An error over more than one line is still held after such a line.
        let mut sse = SseReader::default();
        sse.feed(b"data: ping\ndata: {\"error\":\n").unwrap();
        assert_eq!(&sse.take(false)[..], b"data: ping\n");
        sse.feed(b"data: {\"code\":402}}\n").unwrap();
        assert!(sse.take(false).is_empty());
        let fault = sse.feed(b"\n").unwrap_err();
        assert_eq!(fault.2, Some(json!({"code": 402})));
    }

    /// An event with its JSON over more than one line is forwarded unchanged,
    /// and its text is in the stored reply.
    #[tokio::test]
    async fn test_http_sse_event_over_data_lines_is_forwarded_and_stored() {
        let lines = "data: {\"choices\":\ndata: [{\"delta\":{\"content\":\"y\"}}]}\n\n";
        let sse = format!("{CHUNK}{lines}data: no json\n\n{FINISH}");
        let (app, out) = turn_with_reply(sse.clone(), "s-multi", |_| {}).await;
        let text = out.unwrap();
        assert!(text.starts_with(&sse), "{text}");
        let stored = app.cache.messages(&tkey(&app, "s-multi")).unwrap();
        assert_eq!(stored[1]["content"], "xy");
    }

    /// An event that never ends cannot fill the memory.
    #[tokio::test]
    async fn test_http_sse_open_event_over_cap_ends_stream() {
        let pings = ": ping\n".repeat(MAX_SSE_LINE_BYTES / 7 + 16);
        let sse = format!("{CHUNK}data: {{\n{pings}\ndata: [DONE]\n\n");
        let (app, out) = turn_with_reply(sse, "s-open", |_| {}).await;
        let text = out.as_ref().unwrap_or_else(|t| t);
        assert!(out.is_err(), "the stream must end with an error");
        assert_eq!(sse_error_codes(text), ["upstream_too_large"]);
        assert_no_commit(&app, "s-open").await;
    }

    #[test]
    fn test_provider_fields_hold_no_part_of_a_key() {
        let key = format!("sk-proj-{}", "aB3dE6gH9k".repeat(16));
        let words = "correcthorsebatterystaple";
        let secrets = [key.clone(), words.to_string()];
        let mut wrong = Vec::new();
        for part in [
            &key[..64],
            &key[100..164],
            &key[..12],
            &key[8..14],
            &words[..12],
            &words[7..].to_ascii_uppercase(),
            &format!("invalid_key_{}", &words[3..15]),
            &format!("invalid_key_{}", &key[20..40]),
            // The key of someone else: hex, and a long number.
            "9f86d081884c7d659a2feaa0c55ad015",
            "1234567",
        ] {
            let fields = provider_fields(&json!({"code": part, "type": part}), &secrets);
            if !fields.is_empty() {
                wrong.push(part.to_string());
            }
            let body = json!({"error": {"code": part, "message": "m"}}).to_string();
            if provider_error(body.as_bytes(), 401, &secrets).0 != "upstream_error" {
                wrong.push(format!("status error: {part}"));
            }
        }
        if !provider_fields(&json!({"code": 1234567}), &secrets).is_empty() {
            wrong.push("a long number".into());
        }
        assert!(wrong.is_empty(), "{wrong:?}");
    }

    #[test]
    fn test_known_provider_codes_pass() {
        let secrets = [
            "sk-live-12345678".to_string(),
            // The query of an upstream URL is a secret too.
            "x_api_key=12345678901".to_string(),
        ];
        for code in [
            "insufficient_quota",
            "rate_limit_exceeded",
            "billing_error",
            "billing_hard_limit_reached",
            "context_length_exceeded",
            "invalid_api_key",
            "overloaded_error",
            "unsupported_country_region_territory",
            "content-filter",
            "RESOURCE_EXHAUSTED",
            "Throttling.RateQuota",
            "InvalidParameter",
            "429",
            "336003",
        ] {
            let fields = provider_fields(&json!({"code": code, "type": code}), &secrets);
            assert_eq!(fields["provider_code"], code);
            assert_eq!(fields["provider_type"], code);
            let body = json!({"error": {"code": code}}).to_string();
            assert_eq!(provider_error(body.as_bytes(), 400, &secrets).0, code);
        }
        for code in [402, 1113, 336003] {
            let fields = provider_fields(&json!({"code": code}), &secrets);
            assert_eq!(fields["provider_code"], code);
        }
    }

    #[tokio::test]
    async fn test_redaction_fixes_b1_b2_b3_unit_and_http() {
        // B1 unit: secret straddling byte 1024 is redacted before truncation.
        let secret = "sk-straddle-9876543210";
        let prefix = "a".repeat(1018);
        let suffix = "b".repeat(460);
        let long_msg = format!("{prefix}{secret}{suffix}");
        let body = json!({"error": {"code": "auth_error", "message": long_msg}}).to_string();
        let (_, msg) = provider_error(body.as_bytes(), 401, &[secret.to_string()]);
        assert!(msg.len() <= MAX_ERROR_MESSAGE_BYTES);
        assert!(
            !msg.contains("sk-str"),
            "partial secret prefix leaked across truncation boundary: {msg}"
        );
        assert!(
            msg.ends_with("[redac") || msg.contains("[redacted]"),
            "{msg}"
        );

        // B2 unit: case-insensitive schemes, Basic password, and all PRIMARY_AUTH_HEADERS.
        let basic_b64 = base64::engine::general_purpose::STANDARD.encode("user:basic-pass-1234");
        let b2_cases: Vec<(&str, String, &str)> = vec![
            (
                "authorization",
                "bearer sk-lower-12345678".into(),
                "sk-lower-12345678",
            ),
            (
                "authorization",
                "ApiKey ak-custom-12345678".into(),
                "ak-custom-12345678",
            ),
            (
                "authorization",
                format!("Basic {basic_b64}"),
                "basic-pass-1234",
            ),
            ("x-api-key", "anth-key-12345678".into(), "anth-key-12345678"),
            ("api-key", "az-key-12345678".into(), "az-key-12345678"),
            (
                "x-goog-api-key",
                "goog-key-12345678".into(),
                "goog-key-12345678",
            ),
            (
                "x-xai-token-auth",
                "xai-tok-12345678".into(),
                "xai-tok-12345678",
            ),
        ];
        for (name, value, leaked) in &b2_cases {
            let mut h = HeaderMap::new();
            h.insert(
                axum::http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_str(value).unwrap(),
            );
            let secrets = collect_header_secrets(&h);
            let body =
                json!({"error": {"message": format!("bad credential {leaked}")}}).to_string();
            let (_, msg) = provider_error(body.as_bytes(), 401, &secrets);
            assert!(
                !msg.contains(leaked),
                "{name} ({value}) leaked {leaked:?} in {msg:?}"
            );
            assert!(msg.contains("[redacted]"), "{name}: {msg:?}");
        }

        // B1 + B2 + B3 HTTP: upstream echoes URL password, individual query param, and x-api-key
        // both within the first 100 bytes and straddling the 1024-byte truncation boundary.
        let echo_upstream = Router::new().fallback(|headers: HeaderMap| async move {
            let key = headers
                .get("x-api-key")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("");
            let msg = if headers.get("x-mode").and_then(|v| v.to_str().ok()) == Some("straddle") {
                format!("{}query-key-9876-tail", "p".repeat(1018))
            } else {
                format!("bad key {key} bad password url-pass-9876 bad query query-key-9876")
            };
            let body = json!({"error": {"code": "auth_failed", "message": msg}}).to_string();
            Response::builder()
                .status(StatusCode::UNAUTHORIZED)
                .header("content-type", "application/json")
                .body(Body::from(body))
                .unwrap()
        });
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, echo_upstream).await.unwrap();
        });

        let up_url = format!(
            "http://user:url-pass-9876@{addr}/v1/chat/completions?foo=1&api_key=query-key-9876"
        );
        let app = make_app(up_url);
        let base = spawn_proxy(app).await;
        let client = test_client();

        for path in ["/v1/chat/completions", "/v1/delta/chat/completions"] {
            let r = client
                .post(format!("{base}{path}"))
                .header("x-api-key", "anth-key-12345678")
                .json(&delta_body("s-redact", "t1"))
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::UNAUTHORIZED, "{path}");
            let v: Value = r.json().await.unwrap();
            let msg = v["error"]["message"].as_str().unwrap();
            assert_eq!(
                msg, "bad key [redacted] bad password [redacted] bad query [redacted]",
                "{path}: {msg}"
            );

            let r = client
                .post(format!("{base}{path}"))
                .header("x-api-key", "anth-key-12345678")
                .header("x-mode", "straddle")
                .json(&delta_body("s-redact-straddle", "t1"))
                .send()
                .await
                .unwrap();
            assert_eq!(r.status(), StatusCode::UNAUTHORIZED, "{path}");
            let v: Value = r.json().await.unwrap();
            let msg = v["error"]["message"].as_str().unwrap();
            assert!(
                msg.len() <= MAX_ERROR_MESSAGE_BYTES,
                "{path}: {}",
                msg.len()
            );
            assert!(
                !msg.contains("query-"),
                "{path} leaked query prefix across 1024-byte boundary: {msg}"
            );
        }
    }
}
