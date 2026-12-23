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
//! - `POST /v1/delta/chat/completions`: delta envelope (see RESEARCH.md).
//!
//! The proxy works with any OpenAI-compatible provider and credential.
//!
//! Request headers:
//! - `X-Delta-Proxy-Key: <key>`: required on every route except
//!   `GET /healthz`. A missing or wrong key gets 401 `unauthorized`. The
//!   proxy compares the sha256 of the keys, in constant time.
//! - `X-Delta-Upstream: <url>`: the upstream for this request. A base URL
//!   (`https://api.openai.com/v1`) gets `/chat/completions` appended. A full
//!   URL that ends in `/chat/completions` is used as is. Only `http` and
//!   `https`. Absent: the default upstream. No default: 400 `bad_upstream`.
//! - `Authorization`: forwarded upstream unchanged. `X-Delta-*` headers are
//!   never forwarded.
//!
//! Sessions and media are scoped by a tenant id:
//! sha256(resolved upstream URL + "\n" + client Authorization value). A
//! different credential or upstream cannot read or extend a session, or use
//! media, of another tenant.
//!
//! Home dir (see `home.rs`): `DELTA_PROXY_HOME`, default
//! `$HOME/.minimal-agent/delta-proxy/`. Files are JSONC (comments and
//! trailing commas allowed). Invalid JSONC: the proxy does not start.
//! - `config.jsonc` (0600): `port`, `default_upstream_url`, `upstream_key`,
//!   `max_body_mb`, `session_ttl_secs`, `media_ttl_secs`, `media_cap_mb`,
//!   `upstream_idle_timeout_secs`, `upstream_total_timeout_secs`,
//!   `max_response_mb`, `upstream_allow_private_hosts`.
//!   Precedence: env var, then config.jsonc, then default. Unknown field: warning.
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
//!   `Authorization` and no `X-Delta-Upstream`.
//! - `PORT` (8787), `MAX_BODY_MB` (90), `SESSION_TTL_SECS` (86400),
//!   `MEDIA_TTL_SECS` (86400), `MEDIA_CAP_MB` (256),
//!   `UPSTREAM_IDLE_TIMEOUT_SECS` (300), `UPSTREAM_TOTAL_TIMEOUT_SECS` (900),
//!   `MAX_RESPONSE_MB` (64), `UPSTREAM_ALLOW_PRIVATE_HOSTS` (empty).
//!
//! Upstream guard: a host on a loopback, private, link-local or other
//! internal address gets 400 `bad_upstream` (see `upstream::is_blocked_ip`),
//! unless the host is in `upstream_allow_private_hosts`. Upstream failures map to fixed
//! codes, and a delta stream that fails sends one SSE error event and
//! commits nothing.

mod auth;
mod config;
mod dashboard;
mod home;
mod jsonc;
mod monitor;
mod target_word;
mod upstream;
mod version;

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::Router;
use base64::Engine;
use bytes::Bytes;
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;

use crate::auth::match_proxy_key;
use crate::config::Config;
#[cfg(test)]
use crate::config::{
    DEFAULT_MAX_RESPONSE_BYTES, DEFAULT_MEDIA_CAP_BYTES, DEFAULT_MEDIA_TTL, DEFAULT_SESSION_TTL,
    DEFAULT_UPSTREAM_IDLE_TIMEOUT, DEFAULT_UPSTREAM_TOTAL_TIMEOUT,
};
use crate::upstream::{
    check_upstream_host, is_blocked_error, is_private_allowed, resolve_target, scoped_key,
    system_lookup, GuardedResolver, Lookup, Target, BLOCKED_UPSTREAM,
};

const PROXY_KEY_HEADER: &str = "x-delta-proxy-key";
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
    sessions: Mutex<HashMap<String, Session>>,
    media: Mutex<HashMap<String, MediaEntry>>,
    cache: CacheCounters,
    monitor: Arc<monitor::Monitor>,
}

impl App {
    fn new(cfg: Config, lookup: Lookup) -> Self {
        Self {
            http: build_http_client(&cfg, lookup.clone(), true),
            http_private: build_http_client(&cfg, lookup, false),
            cfg,
            sessions: Mutex::new(HashMap::new()),
            media: Mutex::new(HashMap::new()),
            cache: CacheCounters::default(),
            monitor: Arc::default(),
        }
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

use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

#[derive(Default)]
struct CacheCounters {
    session_hits: AtomicU64,
    session_misses: AtomicU64,
    session_expiries: AtomicU64,
    media_hits: AtomicU64,
    media_misses: AtomicU64,
    media_expiries: AtomicU64,
    media_evictions: AtomicU64,
}

// Skip stale entries between request sweeps. Never hold both locks at once.
async fn cache_report(app: &App) -> String {
    let sessions = app
        .sessions
        .lock()
        .await
        .values()
        .filter(|s| s.in_flight || !now_expired(s.last_used, s.ttl))
        .count();
    let (mut media, mut images, mut bytes) = (0, 0, 0usize);
    for entry in app.media.lock().await.values() {
        if !now_expired(entry.last_used, entry.ttl) {
            media += 1;
            bytes += entry.bytes;
            if entry
                .data_url
                .get(..11)
                .is_some_and(|s| s.eq_ignore_ascii_case("data:image/"))
            {
                images += 1;
            }
        }
    }
    let c = &app.cache;
    format!(
        "sessions={sessions} hits={} misses={} expiries={}\n\
         media={media} images={images} files={} bytes={bytes} cap_bytes={} hits={} misses={} evictions={} expiries={}",
        c.session_hits.load(Relaxed), c.session_misses.load(Relaxed), c.session_expiries.load(Relaxed),
        media - images, app.cfg.media_cap_bytes, c.media_hits.load(Relaxed), c.media_misses.load(Relaxed),
        c.media_evictions.load(Relaxed), c.media_expiries.load(Relaxed),
    )
}

#[derive(Clone)]
struct MediaEntry {
    data_url: String,
    bytes: usize,
    last_used: Instant,
    /// The TTL of this entry, from the request that wrote it.
    ttl: Duration,
}

struct Session {
    messages: Vec<Value>,
    prefix_hash: String,
    last_used: Instant,
    /// The TTL of this session, from the last request that used it.
    ttl: Duration,
    in_flight: bool,
}

/// RAII guard that ensures `Session.in_flight` is cleared if a handler or
/// spawned streaming task is cancelled or panics before normal completion.
struct InFlightGuard {
    app: Arc<App>,
    sid: String,
    active: bool,
}

impl InFlightGuard {
    fn new(app: Arc<App>, sid: String) -> Self {
        Self {
            app,
            sid,
            active: true,
        }
    }

    fn disarm(&mut self) {
        self.active = false;
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        if !self.active {
            return;
        }
        if let Ok(mut sessions) = self.app.sessions.try_lock() {
            if let Some(s) = sessions.get_mut(&self.sid) {
                s.in_flight = false;
            }
            return;
        }
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            let app = self.app.clone();
            let sid = self.sid.clone();
            handle.spawn(async move {
                release(&app, &sid).await;
            });
        }
    }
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
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    hex::encode(h.finalize())
}

/// Canonical JSON: sorted keys, no whitespace.
fn canonical(v: &Value) -> String {
    match v {
        Value::Object(map) => {
            let mut keys: Vec<&String> = map.keys().collect();
            keys.sort();
            let parts: Vec<String> = keys
                .iter()
                .map(|k| {
                    format!(
                        "{}:{}",
                        serde_json::to_string(k).unwrap(),
                        canonical(&map[*k])
                    )
                })
                .collect();
            format!("{{{}}}", parts.join(","))
        }
        Value::Array(a) => {
            let parts: Vec<String> = a.iter().map(canonical).collect();
            format!("[{}]", parts.join(","))
        }
        other => serde_json::to_string(other).unwrap(),
    }
}

/// Replace base64 image data with a hash so the prefix hash is stable and
/// independent of the wire form.
fn hashable_message(msg: &Value) -> Value {
    let mut m = msg.clone();
    if let Some(content) = m.get_mut("content").and_then(|c| c.as_array_mut()) {
        for part in content.iter_mut() {
            if part.get("type").and_then(|t| t.as_str()) == Some("image_url") {
                if let Some(url) = part
                    .get("image_url")
                    .and_then(|u| u.get("url"))
                    .and_then(|u| u.as_str())
                {
                    if let Some(b64) = url.split(";base64,").nth(1) {
                        if let Ok(raw) = base64::engine::general_purpose::STANDARD.decode(b64) {
                            *part = json!({"type": "image", "sha256": sha256_hex(&raw)});
                        }
                    }
                }
            }
        }
    }
    m
}

fn prefix_hash(messages: &[Value]) -> String {
    let hashed: Vec<Value> = messages.iter().map(hashable_message).collect();
    sha256_hex(canonical(&Value::Array(hashed)).as_bytes())
}

fn now_expired(t: Instant, ttl: Duration) -> bool {
    t.elapsed() > ttl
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
/// the query. The log line has the error with no URL, and no header.
fn upstream_send_error(e: reqwest::Error) -> Response {
    if is_blocked_error(&e) {
        eprintln!("delta-proxy: upstream bad_upstream: a resolved address is blocked");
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
    eprintln!("delta-proxy: upstream {code}: {:?}", e.without_url());
    error_response(status, code, message)
}

/// The most bytes of a non-2xx upstream body that the proxy reads (S07).
const MAX_ERROR_BODY_BYTES: usize = 64 * 1024;
/// The most bytes of the provider message in an `upstream_error` reply.
const MAX_ERROR_MESSAGE_BYTES: usize = 1024;
/// The most bytes of a non-2xx upstream body in the log line.
const MAX_ERROR_LOG_BYTES: usize = 1024;
/// The longest time to read a non-2xx upstream body.
const ERROR_BODY_READ_TIME: Duration = Duration::from_secs(5);
/// The codes that the proxy sends itself. A provider code with one of these
/// names would start a delta retry in the client, so it becomes
/// `upstream_error`.
const PROXY_ERROR_CODES: &[&str] = &[
    "session_unknown",
    "prefix_mismatch",
    "turn_in_flight",
    "media_missing",
    "unauthorized",
    "bad_upstream",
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

/// Replace each copy of `secret` in `text`. A short secret is not searched.
fn redact(text: &str, secret: Option<&str>) -> String {
    match secret {
        Some(k) if k.len() >= 8 => text.replace(k, "[redacted]"),
        _ => text.to_string(),
    }
}

/// The client credential of a target, for log redaction.
fn bearer_secret(headers: &HeaderMap) -> Option<String> {
    let v = headers.get("authorization")?.to_str().ok()?;
    let v = v.strip_prefix("Bearer ").unwrap_or(v).trim();
    Some(v.to_string())
}

/// The code and message of a provider JSON error body
/// (`{"error": {"code" | "type", "message"}}`). A code is kept only when it
/// is a short word that is not a proxy code. Else: `upstream_error` and
/// `upstream returned <status>`.
fn provider_error(body: &[u8], status: u16, secret: Option<&str>) -> (String, String) {
    let v: Option<Value> = serde_json::from_slice(body).ok();
    let err = v.as_ref().and_then(|v| v.get("error"));
    let word = |k: &str| err.and_then(|e| e.get(k)).and_then(Value::as_str);
    let code = [word("code"), word("type")]
        .into_iter()
        .flatten()
        .find(|c| {
            (1..=64).contains(&c.len())
                && c.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b"_-.".contains(&b))
        })
        .filter(|c| !PROXY_ERROR_CODES.contains(c))
        .unwrap_or("upstream_error");
    let message = match word("message") {
        Some(m) => redact(truncate_utf8(m, MAX_ERROR_MESSAGE_BYTES), secret),
        None => format!("upstream returned {status}"),
    };
    // A redaction can make the text longer than the cap.
    let message = truncate_utf8(&message, MAX_ERROR_MESSAGE_BYTES).to_string();
    (code.to_string(), message)
}

/// Map a non-2xx upstream reply to a bounded JSON error (S07). A 4xx or 5xx
/// keeps its status and `retry-after`, because the client classifies the
/// error by them (rate limit, billing, auth, context length). Any other
/// status (a redirect) gets 502. The proxy reads at most
/// `MAX_ERROR_BODY_BYTES` of the body, in at most `ERROR_BODY_READ_TIME`.
async fn upstream_status_error(r: reqwest::Response, secret: Option<&str>) -> Response {
    let upstream = r.status();
    let status = if upstream.is_client_error() || upstream.is_server_error() {
        upstream
    } else {
        StatusCode::BAD_GATEWAY
    };
    let retry_after = r.headers().get("retry-after").cloned();
    let body = read_capped(r, MAX_ERROR_BODY_BYTES, ERROR_BODY_READ_TIME).await;
    let n = upstream.as_u16();
    let (code, message) = provider_error(&body, n, secret);
    let snippet = String::from_utf8_lossy(&body[..body.len().min(MAX_ERROR_LOG_BYTES)]);
    eprintln!(
        "delta-proxy: upstream returned {n} ({} body bytes read): {:?}",
        body.len(),
        redact(&snippet, secret)
    );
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

/// Middleware: every route behind it needs a valid `X-Delta-Proxy-Key`.
/// A failure logs nothing about the presented key.
async fn require_proxy_key(
    State(app): State<Arc<App>>,
    req: axum::extract::Request,
    next: axum::middleware::Next,
) -> Response {
    let presented = req
        .headers()
        .get(PROXY_KEY_HEADER)
        .map(|v| v.as_bytes())
        .unwrap_or(b"");
    if match_proxy_key(&app.cfg.proxy_keys, presented).is_none() {
        return error_response(
            StatusCode::UNAUTHORIZED,
            "unauthorized",
            "missing or invalid X-Delta-Proxy-Key",
        );
    }
    next.run(req).await
}

/// Resolve the upstream for a request, or a 400 `bad_upstream` response.
fn resolve(app: &App, headers: &HeaderMap) -> Result<Target, Response> {
    let mut target = resolve_target(
        app.cfg.upstream_url.as_deref(),
        app.cfg.upstream_key.as_deref(),
        headers,
    )
    .map_err(|e| error_response(StatusCode::BAD_REQUEST, "bad_upstream", &e))?;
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
async fn passthrough(State(app): State<Arc<App>>, headers: HeaderMap, body: Bytes) -> Response {
    let target = match resolve(&app, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    let secret = bearer_secret(&target.headers);
    let res = app
        .client_for(&target)
        .post(&target.url)
        .headers(target.headers)
        .body(body)
        .send()
        .await;
    match res {
        Ok(r) if r.status().is_success() => stream_response(r),
        Ok(r) => upstream_status_error(r, secret.as_deref()).await,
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

fn conflict(code: &str, session: Option<&Session>) -> Response {
    let mut body = json!({"error": {"code": code, "type": "delta_conflict"}});
    // Never return prefix_hash: it is the only check on continue (S13).
    if let Some(s) = session {
        body["prefix_len"] = json!(s.messages.len());
    }
    (StatusCode::CONFLICT, axum::Json(body)).into_response()
}

fn collect_image_ref_hashes(messages: &[Value]) -> HashSet<String> {
    let mut hashes = HashSet::new();
    for m in messages {
        if let Some(content) = m.get("content").and_then(|c| c.as_array()) {
            for part in content {
                if part.get("type").and_then(|t| t.as_str()) == Some("image_ref") {
                    if let Some(hash) = part.get("sha256").and_then(|h| h.as_str()) {
                        if !hash.is_empty() {
                            hashes.insert(hash.to_ascii_lowercase());
                        }
                    }
                }
            }
        }
    }
    hashes
}

fn expand_refs(
    messages: &[Value],
    media: &HashMap<String, MediaEntry>,
) -> Result<Vec<Value>, String> {
    let mut out = Vec::with_capacity(messages.len());
    for m in messages {
        let mut m = m.clone();
        if let Some(content) = m.get_mut("content").and_then(|c| c.as_array_mut()) {
            for part in content.iter_mut() {
                if part.get("type").and_then(|t| t.as_str()) == Some("image_ref") {
                    let hash = part
                        .get("sha256")
                        .and_then(|h| h.as_str())
                        .filter(|h| !h.is_empty())
                        .ok_or("image_ref without sha256")?;
                    let entry = media
                        .get(hash)
                        .or_else(|| media.get(&hash.to_ascii_lowercase()))
                        .ok_or_else(|| format!("media_missing: {hash}"))?;
                    let mut img = serde_json::Map::new();
                    img.insert("url".into(), json!(entry.data_url));
                    if let Some(detail) = part.get("detail").and_then(|d| d.as_str()) {
                        img.insert("detail".into(), json!(detail));
                    }
                    *part = json!({"type": "image_url", "image_url": Value::Object(img)});
                }
            }
        }
        out.push(m);
    }
    Ok(out)
}

#[derive(Default)]
struct AssistantAccumulator {
    role: Option<String>,
    assistant: Option<Value>,
    /// The upstream sent `[DONE]` or a `finish_reason`. A clean EOF alone
    /// can be a cut reply, so only a complete reply is committed.
    complete: bool,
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

    fn into_message(self) -> Option<Value> {
        self.assistant
    }
}

/// Append `part` to a JSON string in place. A non-string becomes `part`.
fn append_str(slot: &mut Value, part: &str) {
    match slot {
        Value::String(s) => s.push_str(part),
        other => *other = Value::String(part.to_string()),
    }
}

/// Apply one SSE line. Err: the log text for a reply that breaks a cap or
/// holds an error event.
fn apply_sse_line(
    line: &str,
    usage: &mut Option<Value>,
    acc: &mut AssistantAccumulator,
) -> Result<(), &'static str> {
    if let Some(data) = line.trim().strip_prefix("data:") {
        let data = data.trim();
        if data == "[DONE]" {
            acc.complete = true;
            return Ok(());
        }
        if let Ok(v) = serde_json::from_str::<Value>(data) {
            // Some providers send `"error": null` on normal chunks.
            if v.get("error").is_some_and(|e| !e.is_null()) {
                return Err("the provider sent an error event");
            }
            if let Some(u) = v.get("usage") {
                if !u.is_null() {
                    *usage = Some(u.clone());
                }
            }
            if let Some(choice) = v.get("choices").and_then(|c| c.get(0)) {
                if let Some(delta) = choice.get("delta") {
                    acc.apply_delta(delta)?;
                }
                if choice
                    .get("finish_reason")
                    .is_some_and(|f| !f.is_null() && f != "")
                {
                    acc.complete = true;
                }
            }
        }
    }
    Ok(())
}

async fn delta(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    axum::Extension(progress): axum::Extension<Arc<monitor::Progress>>,
    axum::Json(req): axum::Json<DeltaRequest>,
) -> Response {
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

    let target = match resolve(&app, &headers) {
        Ok(t) => t,
        Err(r) => return r,
    };
    // The session map and media cache keys are scoped by tenant. The client
    // still sees its own session_id and media sha256.
    let sid = scoped_key(&target.tenant, &req.session_id);

    let session_ttl = ttl_header(&headers, "x-delta-session-ttl", app.cfg.session_ttl);
    let media_ttl = ttl_header(&headers, "x-delta-media-ttl", app.cfg.media_ttl);

    // 1. Validate new media outside the lock, then update the cache and look up
    //    only the hashes referenced by this request.
    let mut validated_media: Vec<(String, String)> = Vec::with_capacity(req.media.len());
    for m in &req.media {
        let raw = match base64::engine::general_purpose::STANDARD.decode(&m.data_b64) {
            Ok(r) => r,
            Err(_) => {
                return json_response(
                    StatusCode::BAD_REQUEST,
                    json!({"error": {"code": "bad_envelope", "message": "bad base64"}}),
                );
            }
        };
        let actual_sha = sha256_hex(&raw);
        if actual_sha != m.sha256.to_ascii_lowercase() {
            return json_response(
                StatusCode::BAD_REQUEST,
                json!({"error": {"code": "bad_envelope", "message": "media sha256 mismatch"}}),
            );
        }
        let data_url = format!("data:{};base64,{}", m.media_type, m.data_b64);
        validated_media.push((actual_sha, data_url));
    }

    let referenced_hashes = collect_image_ref_hashes(&req.messages);
    let mut referenced_media: HashMap<String, MediaEntry> =
        HashMap::with_capacity(referenced_hashes.len());
    {
        let mut media = app.media.lock().await;
        let now = Instant::now();
        for (sha, data_url) in validated_media {
            media.insert(
                scoped_key(&target.tenant, &sha),
                MediaEntry {
                    bytes: data_url.len(),
                    data_url,
                    last_used: now,
                    ttl: media_ttl,
                },
            );
        }
        // Evict expired first so expired entries are not resurrected on hit.
        // Each entry expires by its own TTL, never by this request's header.
        let before = media.len();
        media.retain(|_, e| !now_expired(e.last_used, e.ttl));
        app.cache
            .media_expiries
            .fetch_add((before - media.len()) as u64, Relaxed);
        // Refresh last_used (and the TTL, same tenant only) on referenced
        // hits before LRU cap eviction.
        for hash in &referenced_hashes {
            if let Some(entry) = media.get_mut(&scoped_key(&target.tenant, hash)) {
                entry.last_used = now;
                entry.ttl = media_ttl;
            }
        }
        // Evict LRU until under cap.
        let mut total: usize = media.values().map(|e| e.bytes).sum();
        while total > app.cfg.media_cap_bytes && !media.is_empty() {
            let oldest = media
                .iter()
                .min_by_key(|(_, e)| e.last_used)
                .map(|(k, _)| k.clone());
            if let Some(k) = oldest {
                if let Some(e) = media.remove(&k) {
                    total -= e.bytes;
                    app.cache.media_evictions.fetch_add(1, Relaxed);
                }
            }
        }
        // Copy only the entries referenced by this request.
        for hash in &referenced_hashes {
            if let Some(entry) = media.get_mut(&scoped_key(&target.tenant, hash)) {
                entry.last_used = Instant::now();
                referenced_media.insert(hash.clone(), entry.clone());
                app.cache.media_hits.fetch_add(1, Relaxed);
            } else {
                app.cache.media_misses.fetch_add(1, Relaxed);
            }
        }
    }

    // 2. Check the session and build the full message list.
    let full: Vec<Value>;
    let mut guard = {
        let mut session_guard = app.sessions.lock().await;
        // Each session expires by its own TTL, never by this request's header.
        let before = session_guard.len();
        session_guard.retain(|_, s| !now_expired(s.last_used, s.ttl) || s.in_flight);
        app.cache
            .session_expiries
            .fetch_add((before - session_guard.len()) as u64, Relaxed);

        let session = session_guard.get_mut(&sid);
        if session.is_some() {
            app.cache.session_hits.fetch_add(1, Relaxed);
        } else {
            app.cache.session_misses.fetch_add(1, Relaxed);
        }
        match session {
            Some(s) if !req.prefix_hash.is_empty() || req.prefix_len > 0 => {
                if s.in_flight {
                    return conflict("turn_in_flight", Some(s));
                }
                let stored_hash = prefix_hash(&s.messages[..req.prefix_len.min(s.messages.len())]);
                if req.prefix_len > s.messages.len() || stored_hash != req.prefix_hash {
                    return conflict("prefix_mismatch", Some(s));
                }
                let mut base = s.messages[..req.prefix_len].to_vec();
                let tail = match expand_refs(&req.messages, &referenced_media) {
                    Ok(t) => t,
                    Err(e) => {
                        return json_response(
                            StatusCode::UNPROCESSABLE_ENTITY,
                            json!({"error": {"code": "media_missing", "message": e}}),
                        )
                    }
                };
                base.extend(tail);
                full = base;
                s.ttl = session_ttl;
                s.in_flight = true;
            }
            Some(s) => {
                // No prefix given: replace the whole session.
                if s.in_flight {
                    return conflict("turn_in_flight", Some(s));
                }
                let tail = match expand_refs(&req.messages, &referenced_media) {
                    Ok(t) => t,
                    Err(e) => {
                        return json_response(
                            StatusCode::UNPROCESSABLE_ENTITY,
                            json!({"error": {"code": "media_missing", "message": e}}),
                        )
                    }
                };
                full = tail;
                s.ttl = session_ttl;
                s.in_flight = true;
            }
            None => {
                if req.prefix_len > 0 || !req.prefix_hash.is_empty() {
                    return conflict("session_unknown", None);
                }
                let tail = match expand_refs(&req.messages, &referenced_media) {
                    Ok(t) => t,
                    Err(e) => {
                        return json_response(
                            StatusCode::UNPROCESSABLE_ENTITY,
                            json!({"error": {"code": "media_missing", "message": e}}),
                        )
                    }
                };
                session_guard.insert(
                    sid.clone(),
                    Session {
                        messages: Vec::new(),
                        prefix_hash: String::new(),
                        last_used: Instant::now(),
                        ttl: session_ttl,
                        in_flight: true,
                    },
                );
                full = tail;
            }
        }
        InFlightGuard::new(app.clone(), sid.clone())
    };

    // 3. Build the upstream body.
    let mut body = serde_json::Map::new();
    body.insert("model".into(), json!(req.model.clone().unwrap_or_default()));
    body.insert("messages".into(), json!(full));
    body.insert("stream".into(), json!(true));
    body.insert("stream_options".into(), json!({"include_usage": true}));
    for (k, v) in &req.rest {
        body.insert(k.clone(), v.clone());
    }
    let body_str = serde_json::to_string(&Value::Object(body)).unwrap();

    // 4. Forward and stream, then commit.
    let secret = bearer_secret(&target.headers);
    let res = app
        .client_for(&target)
        .post(&target.url)
        .headers(target.headers)
        .body({
            progress.rebuilt(body_str.len());
            body_str
        })
        .send()
        .await;
    let r = match res {
        Ok(r) => r,
        Err(e) => {
            release(&app, &sid).await;
            guard.disarm();
            return upstream_send_error(e);
        }
    };
    if !r.status().is_success() {
        release(&app, &sid).await;
        guard.disarm();
        return upstream_status_error(r, secret.as_deref()).await;
    }

    let app2 = app.clone();
    let turn_id = req.turn_id.clone();
    let stream = r.bytes_stream();
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(32);

    tokio::spawn(async move {
        let mut guard = guard;
        let mut buf: Vec<u8> = Vec::new();
        let mut s = stream;
        let mut usage: Option<Value> = None;
        let mut acc = AssistantAccumulator::default();
        let mut stream_ok = true;
        // True when a failure already cleared `in_flight`. A failed stream
        // clears it before the error event, so a retry right after the event
        // does not get 409 turn_in_flight. After that, a new turn can own
        // the flag, so the end of this task must not clear it again.
        let mut released = false;
        let mut trailing_newlines: u8 = 2;
        let mut total_bytes: usize = 0;
        let max_response_bytes = app2.cfg.max_response_bytes;
        loop {
            let next_item = tokio::select! {
                biased;
                _ = tx.closed() => {
                    stream_ok = false;
                    break;
                }
                item = s.next() => item,
            };
            let Some(chunk) = next_item else {
                break;
            };
            let bytes = match chunk {
                Ok(bytes) => bytes,
                Err(e) => {
                    stream_ok = false;
                    let code = if e.is_timeout() {
                        "upstream_timeout"
                    } else {
                        "upstream_error"
                    };
                    eprintln!("delta-proxy: upstream stream {code}: {:?}", e.without_url());
                    release(&app2, &sid).await;
                    released = true;
                    guard.disarm();
                    fail_stream(&tx, trailing_newlines, code).await;
                    break;
                }
            };
            // Check the caps before the bytes go to the client (S04, S10).
            total_bytes = total_bytes.saturating_add(bytes.len());
            let mut bad: Option<StreamFault> = (total_bytes > max_response_bytes)
                .then_some(("upstream_too_large", "the reply is over the size cap"));
            if bad.is_none() {
                let scan_from = buf.len();
                buf.extend_from_slice(&bytes);
                bad = scan_sse_lines(&mut buf, scan_from, &mut usage, &mut acc).err();
            }
            if let Some((code, why)) = bad {
                stream_ok = false;
                eprintln!("delta-proxy: upstream stream {code}: {why}");
                release(&app2, &sid).await;
                released = true;
                guard.disarm();
                fail_stream(&tx, trailing_newlines, code).await;
                break;
            }
            let next_trailing = trailing_newlines_after(trailing_newlines, &bytes);
            if tx.send(Ok(bytes)).await.is_err() {
                stream_ok = false;
                break;
            }
            trailing_newlines = next_trailing;
        }
        if stream_ok {
            // The last line can have no newline.
            let line = String::from_utf8_lossy(&buf);
            let end = apply_sse_line(&line, &mut usage, &mut acc).and_then(|()| {
                acc.complete
                    .then_some(())
                    .ok_or("the reply ended with no [DONE] and no finish_reason")
            });
            if let Err(why) = end {
                stream_ok = false;
                eprintln!("delta-proxy: upstream stream upstream_error: {why}");
                release(&app2, &sid).await;
                released = true;
                guard.disarm();
                fail_stream(&tx, trailing_newlines, "upstream_error").await;
            }
        }

        let done_line = {
            let mut sessions = app2.sessions.lock().await;
            let result = if stream_ok {
                if let Some(s) = sessions.get_mut(&sid) {
                    s.messages = full;
                    if let Some(a) = acc.into_message() {
                        s.messages.push(a);
                    }
                    s.prefix_hash = prefix_hash(&s.messages);
                    s.last_used = Instant::now();
                    s.in_flight = false;
                    let done = DeltaDone {
                        kind: "delta.done",
                        turn_id,
                        prefix_hash: s.prefix_hash.clone(),
                        prefix_len: s.messages.len(),
                        usage,
                    };
                    Some(sse_event(
                        trailing_newlines,
                        &serde_json::to_string(&done).unwrap(),
                    ))
                } else {
                    None
                }
            } else {
                if !released {
                    if let Some(s) = sessions.get_mut(&sid) {
                        s.in_flight = false;
                    }
                }
                None
            };
            guard.disarm();
            result
        };

        if done_line.is_none() {
            progress.fail();
        }
        if let Some(line) = done_line {
            let _ = tx.send(Ok(Bytes::from(line))).await;
        }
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

/// Why a stream failed: the fixed error code for the client, and the log text.
type StreamFault = (&'static str, &'static str);

/// Apply each complete SSE line in `buf` and keep the rest. Only bytes from
/// `scan_from` are new, so a long line is not scanned again on each chunk.
/// Err: a line is over `MAX_SSE_LINE_BYTES`, or `apply_sse_line` failed.
fn scan_sse_lines(
    buf: &mut Vec<u8>,
    scan_from: usize,
    usage: &mut Option<Value>,
    acc: &mut AssistantAccumulator,
) -> Result<(), StreamFault> {
    const LONG_LINE: StreamFault = ("upstream_too_large", "an SSE line is over the size cap");
    let mut from = scan_from;
    while let Some(rel) = buf[from..].iter().position(|b| *b == b'\n') {
        let pos = from + rel;
        if pos > MAX_SSE_LINE_BYTES {
            return Err(LONG_LINE);
        }
        let line: Vec<u8> = buf.drain(..=pos).collect();
        let line = String::from_utf8_lossy(&line);
        apply_sse_line(&line, usage, acc).map_err(|why| ("upstream_error", why))?;
        from = 0;
    }
    if buf.len() > MAX_SSE_LINE_BYTES {
        return Err(LONG_LINE);
    }
    Ok(())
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

/// End a delta stream on failure: one SSE error event with a fixed code,
/// then a stream error, so the client sees the failure and no `delta.done`.
async fn fail_stream(
    tx: &tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
    trailing_newlines: u8,
    code: &'static str,
) {
    let event = json!({"error": {"code": code, "message": "upstream stream failed"}});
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

async fn release(app: &Arc<App>, sid: &str) {
    let mut sessions = app.sessions.lock().await;
    if let Some(s) = sessions.get_mut(sid) {
        s.in_flight = false;
    }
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

/// Resolve the home dir, make its layout, and load the config. Prints each
/// startup note. Never prints a key value.
fn startup(env: &dyn Fn(&str) -> Option<String>) -> Result<(Config, u16), String> {
    let home_dir = home::resolve_home(env)?;
    eprintln!("delta-proxy home: {}", home_dir.display());
    for note in home::init_home(&home_dir)? {
        eprintln!("delta-proxy: {note}");
    }
    let (cfg, port, notes) = config::load_config(&home_dir, env)?;
    for note in notes {
        eprintln!("delta-proxy: {note}");
    }
    if let Some(u) = &cfg.upstream_url {
        eprintln!("delta-proxy: default upstream {u}");
    }
    Ok((cfg, port))
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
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
    if let Some(out) = version::output_for(&args, &version::BUILD) {
        println!("{out}");
        return;
    }

    let env = |k: &str| std::env::var(k).ok();
    let (cfg, port) = match startup(&env) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("delta-proxy: {e}");
            std::process::exit(1);
        }
    };

    let app = Arc::new(App::new(cfg, system_lookup()));

    let router = build_router(app.clone());

    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let listener = tokio::net::TcpListener::bind(addr).await.expect("bind");
    if let Err(e) = monitor::start(app) {
        eprintln!("delta-proxy monitor unavailable: {e}");
    }
    eprintln!("delta-proxy listening on http://{addr}");
    axum::serve(listener, router).await.expect("serve");
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::ProxyKey;
    use crate::upstream::tenant_id;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    const TEST_KEY: &str = "test-key";

    fn make_app(upstream_url: String, media_cap_bytes: usize) -> Arc<App> {
        make_app_with_keys(
            upstream_url,
            media_cap_bytes,
            vec![ProxyKey::new("test", TEST_KEY)],
        )
    }

    fn make_app_with_keys(
        upstream_url: String,
        media_cap_bytes: usize,
        proxy_keys: Vec<ProxyKey>,
    ) -> Arc<App> {
        let mut cfg = test_config(upstream_url);
        cfg.media_cap_bytes = media_cap_bytes;
        cfg.proxy_keys = proxy_keys;
        app_from(cfg)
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
            media_cap_bytes: DEFAULT_MEDIA_CAP_BYTES,
            upstream_idle_timeout: DEFAULT_UPSTREAM_IDLE_TIMEOUT,
            upstream_total_timeout: DEFAULT_UPSTREAM_TOTAL_TIMEOUT,
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
            // The test upstreams listen on 127.0.0.1, on any port.
            upstream_allow_private_hosts: vec!["127.0.0.1".into()],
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
        Arc::new(App::new(cfg, fake_lookup()))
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
        let sessions = app.sessions.lock().await;
        let s = sessions.get(&tkey(app, sid)).unwrap();
        assert!(!s.in_flight, "in_flight must be cleared");
        assert!(s.messages.is_empty(), "nothing must be committed");
        assert!(s.prefix_hash.is_empty());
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

    /// The session or media map key of `id` for a request with no
    /// Authorization and no X-Delta-Upstream.
    fn tkey(app: &App, id: &str) -> String {
        let url = app.cfg.upstream_url.as_deref().unwrap();
        scoped_key(&tenant_id(url, b""), id)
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
    fn test_canonical_and_prefix_hash() {
        let a = json!({"b": 1, "a": {"d": true, "c": [3, 2, 1]}});
        let b = json!({"a": {"c": [3, 2, 1], "d": true}, "b": 1});
        assert_eq!(canonical(&a), r#"{"a":{"c":[3,2,1],"d":true},"b":1}"#);
        assert_eq!(canonical(&a), canonical(&b));

        let raw = b"fake-png-bytes";
        let b64 = base64::engine::general_purpose::STANDARD.encode(raw);
        let expected_sha = sha256_hex(raw);
        assert_eq!(expected_sha.len(), 64);
        assert!(expected_sha
            .chars()
            .all(|c| matches!(c, '0'..='9' | 'a'..='f')));

        let m_png = json!({
            "role": "user",
            "content": [
                {"type": "text", "text": "describe"},
                {"type": "image_url", "image_url": {"url": format!("data:image/png;base64,{b64}")}}
            ]
        });
        let m_jpg_detail = json!({
            "role": "user",
            "content": [
                {"type": "text", "text": "describe"},
                {"type": "image_url", "image_url": {"url": format!("data:image/jpeg;base64,{b64}"), "detail": "high"}}
            ]
        });
        let m_norm = json!({
            "role": "user",
            "content": [
                {"type": "text", "text": "describe"},
                {"type": "image", "sha256": expected_sha}
            ]
        });

        let h1 = prefix_hash(&[m_png]);
        let h2 = prefix_hash(&[m_jpg_detail]);
        let h3 = prefix_hash(&[m_norm]);
        assert_eq!(h1.len(), 64);
        assert!(h1.chars().all(|c| matches!(c, '0'..='9' | 'a'..='f')));
        assert_eq!(h1, h2);
        assert_eq!(h1, h3);
    }

    #[test]
    fn test_expand_refs() {
        let raw = b"img-bytes";
        let b64 = base64::engine::general_purpose::STANDARD.encode(raw);
        let sha = sha256_hex(raw);
        let data_url = format!("data:image/png;base64,{b64}");

        let mut media = HashMap::new();
        media.insert(
            sha.clone(),
            MediaEntry {
                bytes: data_url.len(),
                data_url: data_url.clone(),
                last_used: Instant::now(),
                ttl: DEFAULT_MEDIA_TTL,
            },
        );

        // Valid ref without detail and with detail.
        let msgs = vec![json!({
            "role": "user",
            "content": [
                {"type": "image_ref", "sha256": sha},
                {"type": "image_ref", "sha256": sha, "detail": "low"}
            ]
        })];
        let expanded = expand_refs(&msgs, &media).unwrap();
        let parts = expanded[0]["content"].as_array().unwrap();
        assert_eq!(
            parts[0],
            json!({"type": "image_url", "image_url": {"url": data_url}})
        );
        assert_eq!(
            parts[1],
            json!({"type": "image_url", "image_url": {"url": data_url, "detail": "low"}})
        );

        // Missing sha256 field.
        let missing_sha = vec![json!({
            "role": "user",
            "content": [{"type": "image_ref"}]
        })];
        let err = expand_refs(&missing_sha, &media).unwrap_err();
        assert!(
            err.contains("image_ref without sha256"),
            "unexpected err: {err}"
        );

        // Unknown sha256.
        let unknown_sha = vec![json!({
            "role": "user",
            "content": [{"type": "image_ref", "sha256": "0000000000000000000000000000000000000000000000000000000000000000"}]
        })];
        let err = expand_refs(&unknown_sha, &media).unwrap_err();
        assert!(err.contains("media_missing"), "unexpected err: {err}");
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
        assert!(acc.into_message().is_none());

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
        let msg = acc.into_message().unwrap();
        assert_eq!(msg["tool_calls"][0]["id"], "call_1");
        assert_eq!(msg["tool_calls"][0]["function"]["name"], "read_file");
        assert_eq!(msg["tool_calls"][0]["function"]["arguments"], r#"{"a":1}"#);
    }

    #[tokio::test]
    async fn test_in_flight_guard_clears_on_drop() {
        let app = make_app("http://127.0.0.1:1".into(), DEFAULT_MEDIA_CAP_BYTES);
        app.sessions.lock().await.insert(
            "s1".into(),
            Session {
                messages: vec![],
                prefix_hash: String::new(),
                last_used: Instant::now(),
                ttl: DEFAULT_SESSION_TTL,
                in_flight: true,
            },
        );
        {
            let _guard = InFlightGuard::new(app.clone(), "s1".into());
            // Dropped without disarm -> must clear in_flight.
        }
        assert!(!app.sessions.lock().await.get("s1").unwrap().in_flight);

        // Disarmed guard must leave in_flight untouched.
        app.sessions.lock().await.get_mut("s1").unwrap().in_flight = true;
        {
            let mut guard = InFlightGuard::new(app.clone(), "s1".into());
            guard.disarm();
        }
        assert!(app.sessions.lock().await.get("s1").unwrap().in_flight);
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
        let app = make_app(upstream_url, DEFAULT_MEDIA_CAP_BYTES);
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
        let app = make_app(upstream_url, DEFAULT_MEDIA_CAP_BYTES);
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
        let app = make_app(upstream_url, DEFAULT_MEDIA_CAP_BYTES);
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

        let app = make_app(
            format!("http://{addr}/v1/chat/completions"),
            DEFAULT_MEDIA_CAP_BYTES,
        );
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
            if !app
                .sessions
                .lock()
                .await
                .get(&tkey(&app, "sess-err"))
                .unwrap()
                .in_flight
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        {
            let sessions = app.sessions.lock().await;
            let s = sessions.get(&tkey(&app, "sess-err")).unwrap();
            assert!(!s.in_flight, "in_flight must be cleared after stream error");
            assert_eq!(
                s.messages.len(),
                2,
                "partial assistant must not be committed"
            );
            assert_eq!(s.prefix_hash, hash1, "prefix_hash must remain at Turn 1");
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

        let app = make_app(
            format!("http://{up_addr}/v1/chat/completions"),
            DEFAULT_MEDIA_CAP_BYTES,
        );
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
            if let Some(sess) = app.sessions.lock().await.get(&tkey(&app, "sess-abort")) {
                if !sess.in_flight {
                    cleared = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
        assert!(cleared, "in_flight must be cleared after client disconnect");
        let sessions = app.sessions.lock().await;
        let sess = sessions.get(&tkey(&app, "sess-abort")).unwrap();
        assert!(
            sess.messages.is_empty(),
            "aborted turn must not commit messages"
        );
        assert!(sess.prefix_hash.is_empty());
    }

    #[tokio::test]
    async fn test_http_error_statuses() {
        let sse = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n"
            .to_string();
        let (upstream_url, _) = spawn_scripted_upstream(vec![sse]).await;
        let app = make_app(upstream_url, DEFAULT_MEDIA_CAP_BYTES);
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
    async fn test_cache_report_expiry_and_miss() {
        let app = make_app("http://127.0.0.1:1".into(), 100);
        let old = Instant::now() - Duration::from_secs(10);
        app.media.lock().await.insert(
            "old".into(),
            MediaEntry {
                bytes: 4,
                data_url: "data".into(),
                last_used: old,
                ttl: Duration::from_secs(1),
            },
        );
        app.sessions.lock().await.insert(
            "old".into(),
            Session {
                messages: vec![],
                prefix_hash: String::new(),
                last_used: old,
                ttl: Duration::from_secs(1),
                in_flight: false,
            },
        );
        let before = cache_report(&app).await;
        assert!(before.contains("sessions=0 hits=0 misses=0 expiries=0"));
        assert!(before.contains("media=0 images=0 files=0 bytes=0 cap_bytes=100"));
        let base = spawn_proxy(app.clone()).await;
        let response = test_client()
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({"canon": 1, "session_id": "new", "messages": [{
                "role": "user", "content": [{"type": "image_ref", "sha256": sha256_hex(b"missing")}]
            }]}))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let after = cache_report(&app).await;
        assert!(after.contains("sessions=0 hits=0 misses=1 expiries=1"));
        assert!(after.contains("hits=0 misses=1 evictions=0 expiries=1"));
    }

    #[tokio::test]
    async fn test_http_media_last_used_refreshed_on_hit() {
        let sse = "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\ndata: [DONE]\n\n"
            .to_string();
        let (upstream_url, _) = spawn_scripted_upstream(vec![sse.clone(), sse]).await;

        let raw1 = b"image-one-payload";
        let b64_1 = base64::engine::general_purpose::STANDARD.encode(raw1);
        let sha1 = sha256_hex(raw1);
        let url1 = format!("data:image/png;base64,{b64_1}");

        let raw2 = b"image-two-payload";
        let b64_2 = base64::engine::general_purpose::STANDARD.encode(raw2);
        let sha2 = sha256_hex(raw2);
        let url2 = format!("data:image/png;base64,{b64_2}");

        let raw3 = b"image-thr-payload";
        let b64_3 = base64::engine::general_purpose::STANDARD.encode(raw3);
        let sha3 = sha256_hex(raw3);
        let url3 = format!("data:image/png;base64,{b64_3}");

        // Cap fits 2 entries, not 3.
        let cap = url1.len() + url2.len() + 10;
        assert!(url1.len() + url2.len() + url3.len() > cap);

        let app = make_app(upstream_url, cap);
        let old1 = Instant::now() - Duration::from_secs(120);
        let old2 = Instant::now() - Duration::from_secs(60);
        {
            let mut m = app.media.lock().await;
            m.insert(
                tkey(&app, &sha1),
                MediaEntry {
                    bytes: url1.len(),
                    data_url: url1,
                    last_used: old1,
                    ttl: DEFAULT_MEDIA_TTL,
                },
            );
            m.insert(
                tkey(&app, &sha2),
                MediaEntry {
                    bytes: url2.len(),
                    data_url: url2,
                    last_used: old2,
                    ttl: DEFAULT_MEDIA_TTL,
                },
            );
        }

        let base = spawn_proxy(app.clone()).await;
        let client = test_client();

        // Hit img1 -> its last_used must be refreshed to newer than img2.
        let r1 = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "sess-lru",
                "messages": [{
                    "role": "user",
                    "content": [{"type": "image_ref", "sha256": sha1}]
                }]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r1.status(), StatusCode::OK);
        let _ = r1.text().await.unwrap();

        {
            let m = app.media.lock().await;
            let t1 = m.get(&tkey(&app, &sha1)).unwrap().last_used;
            let t2 = m.get(&tkey(&app, &sha2)).unwrap().last_used;
            assert!(
                t1 > old1,
                "img1 last_used should have been refreshed on hit"
            );
            assert!(t1 > t2, "refreshed img1 should now be newer than img2");
        }

        // Upload img3 -> LRU must evict img2 (not the recently-hit img1).
        let r2 = client
            .post(format!("{base}/v1/delta/chat/completions"))
            .json(&json!({
                "canon": 1,
                "session_id": "sess-lru-2",
                "media": [{
                    "sha256": sha3,
                    "media_type": "image/png",
                    "data_b64": b64_3
                }],
                "messages": [{"role": "user", "content": "uploaded 3"}]
            }))
            .send()
            .await
            .unwrap();
        assert_eq!(r2.status(), StatusCode::OK);
        let _ = r2.text().await.unwrap();

        let report = cache_report(&app).await;
        assert!(report.contains(&format!(
            "media=2 images=2 files=0 bytes={} cap_bytes={cap}",
            cap - 10
        )));
        assert!(report.contains("hits=1 misses=0 evictions=1 expiries=0"));
        let m = app.media.lock().await;
        assert!(
            m.contains_key(&tkey(&app, &sha1)),
            "recently-hit img1 must survive LRU eviction"
        );
        assert!(
            !m.contains_key(&tkey(&app, &sha2)),
            "older untouched img2 must be evicted"
        );
        assert!(
            m.contains_key(&tkey(&app, &sha3)),
            "newly uploaded img3 must be cached"
        );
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
        let app = make_app(upstream_url, DEFAULT_MEDIA_CAP_BYTES);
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
                    if n == 0 {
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

        let app = make_app(
            format!("http://{up_addr}/v1/chat/completions"),
            DEFAULT_MEDIA_CAP_BYTES,
        );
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
            app.sessions
                .lock()
                .await
                .get(&tkey(&app, "sess-stall"))
                .unwrap()
                .in_flight,
            "in_flight should be true while upstream is stalled"
        );

        // Client drops the response stream before receiving any body bytes.
        let stream = resp.bytes_stream();
        let dropped_at = Instant::now();
        drop(stream);

        let mut cleared = false;
        while dropped_at.elapsed() < Duration::from_millis(500) {
            if let Some(sess) = app.sessions.lock().await.get(&tkey(&app, "sess-stall")) {
                if !sess.in_flight {
                    cleared = true;
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            cleared,
            "in_flight must clear within 500ms after client disconnect during upstream stall"
        );
        {
            let sessions = app.sessions.lock().await;
            let sess = sessions.get(&tkey(&app, "sess-stall")).unwrap();
            assert!(
                sess.messages.is_empty(),
                "stalled aborted turn must not commit messages"
            );
            assert!(sess.prefix_hash.is_empty());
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
        let app = make_app(format!("{up}/v1/chat/completions"), DEFAULT_MEDIA_CAP_BYTES);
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
        let app = make_app_with_keys(
            format!("{up}/v1/chat/completions"),
            DEFAULT_MEDIA_CAP_BYTES,
            vec![],
        );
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
        let app = make_app(
            "http://127.0.0.1:1/v1/chat/completions".into(),
            DEFAULT_MEDIA_CAP_BYTES,
        );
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
        let app = make_app(format!("{up}/v1/chat/completions"), DEFAULT_MEDIA_CAP_BYTES);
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
        let app = make_app(format!("{up}/v1/chat/completions"), DEFAULT_MEDIA_CAP_BYTES);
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
            .sessions
            .lock()
            .await
            .contains_key(&scoped_key(&ta, "shared-id")));
        assert!(!app.sessions.lock().await.contains_key("shared-id"));
        assert!(app.media.lock().await.contains_key(&scoped_key(&ta, &sha)));
    }

    #[tokio::test]
    async fn test_http_upstream_errors_are_fixed_codes() {
        // A dead upstream with a key in the query: the reply must hold no
        // reqwest text, no URL, no address and no query value.
        let app = make_app(
            "http://127.0.0.1:1/v1/chat/completions?api_key=sekrit".into(),
            DEFAULT_MEDIA_CAP_BYTES,
        );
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
        let s = app.sessions.lock().await;
        assert!(!s.get(&tkey(&app, "s-dead")).unwrap().in_flight);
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
        let app = make_app(format!("{up}/v1/chat/completions"), DEFAULT_MEDIA_CAP_BYTES);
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
        let back = Instant::now()
            .checked_sub(Duration::from_secs(120))
            .unwrap();
        for s in app.sessions.lock().await.values_mut() {
            s.last_used = back;
        }
        for e in app.media.lock().await.values_mut() {
            e.last_used = back;
        }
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
            .sessions
            .lock()
            .await
            .contains_key(&scoped_key(&tb, "sess-b"));
        assert!(has_b, "A's ttl header evicted B's session");
        let has_media = app.media.lock().await.contains_key(&scoped_key(&tb, &sha));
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
        let s = app.sessions.lock().await;
        let calls = &s.get(&tkey(&app, "s-idx-ok")).unwrap().messages[1]["tool_calls"];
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
                "finish_reason, then error",
                format!("{FINISH}{ERROR_EVENT}"),
            ),
            (
                "error in a last line with no newline",
                format!("{CHUNK}{FINISH}{}", ERROR_EVENT.trim_end()),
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

    #[tokio::test]
    async fn test_http_stall_after_finish_reason_still_fails() {
        let up = spawn_slow_upstream(FINISH, FINISH, None).await;
        let mut cfg = test_config(up);
        cfg.upstream_idle_timeout = Duration::from_millis(300);
        let app = app_from(cfg);
        let base = spawn_proxy(app.clone()).await;
        let out = delta_turn_bounded(&base, "s-fin-stall").await;
        let text = out.expect_err("the stream must end with an error");
        assert_eq!(sse_error_codes(&text), ["upstream_timeout"], "{text}");
        assert!(parse_delta_done(&text).is_none());
        assert_no_commit(&app, "s-fin-stall").await;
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
        if let Some(s) = app.sessions.lock().await.get(&tkey(&app, "s-ssrf")) {
            assert!(!s.in_flight, "in_flight must be cleared");
        }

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
        let key = Some("sk-secret-123456");
        let body = br#"{"error":{"code":null,"type":"invalid_request_error",
            "message":"Incorrect API key provided: sk-secret-123456"}}"#;
        let (code, msg) = provider_error(body, 401, key);
        assert_eq!(code, "invalid_request_error");
        assert_eq!(msg, "Incorrect API key provided: [redacted]");
        // Not JSON, a code with spaces, a proxy code: the fixed reply.
        for body in [
            &b"<html>bad gateway</html>"[..],
            br#"{"error":{"code":"has space"}}"#,
            br#"{"error":{"code":"turn_in_flight"}}"#,
        ] {
            let (code, msg) = provider_error(body, 503, None);
            assert_eq!(code, "upstream_error");
            assert_eq!(msg, "upstream returned 503");
        }
        // A multi-byte message is cut on a char boundary.
        let long = json!({"error": {"message": "\u{e9}".repeat(2000)}}).to_string();
        let (_, msg) = provider_error(long.as_bytes(), 400, None);
        assert!(msg.len() <= MAX_ERROR_MESSAGE_BYTES && msg.len() >= 1022);
    }

    #[tokio::test]
    async fn test_http_upstream_non_2xx_is_bounded_and_keeps_the_contract() {
        let up = spawn_error_upstream().await;
        let app = make_app(format!("{up}/v1/chat/completions"), DEFAULT_MEDIA_CAP_BYTES);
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
        let s = app.sessions.lock().await;
        assert_eq!(s.len(), 5, "one session per delta turn");
        assert!(s.values().all(|s| !s.in_flight && s.messages.is_empty()));
    }

    #[tokio::test]
    async fn test_http_delta_rejects_stream_false() {
        let (up, seen) = spawn_header_upstream().await;
        let app = make_app(format!("{up}/v1/chat/completions"), DEFAULT_MEDIA_CAP_BYTES);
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
        assert!(app.sessions.lock().await.is_empty(), "no session made");

        // The passthrough route keeps stream:false.
        let r = client
            .post(format!("{base}/v1/chat/completions"))
            .json(&json!({"model": "m", "messages": [], "stream": false}))
            .send()
            .await
            .unwrap();
        assert_eq!(r.status(), StatusCode::OK);
    }
}
