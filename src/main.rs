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

use std::collections::HashMap;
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

const DEFAULT_SESSION_TTL: Duration = Duration::from_secs(24 * 3600);
const DEFAULT_MEDIA_TTL: Duration = Duration::from_secs(24 * 3600);
const DEFAULT_MEDIA_CAP_BYTES: usize = 256 * 1024 * 1024;

#[derive(Clone)]
struct Config {
    upstream_url: String,
    upstream_key: Option<String>,
    max_body_mb: usize,
    session_ttl: Duration,
    media_ttl: Duration,
    media_cap_bytes: usize,
}

struct App {
    cfg: Config,
    http: reqwest::Client,
    sessions: Mutex<HashMap<String, Session>>,
    media: Mutex<HashMap<String, MediaEntry>>,
}

#[derive(Clone)]
struct MediaEntry {
    mime: String,
    data_url: String,
    bytes: usize,
    last_used: Instant,
}

struct Session {
    messages: Vec<Value>,
    prefix_hash: String,
    last_used: Instant,
    in_flight: bool,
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
                .map(|k| format!("{}:{}", serde_json::to_string(k).unwrap(), canonical(&map[*k])))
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

/// Read a TTL header in seconds, clamped to 1 s .. 30 days. Absent or bad: default.
fn ttl_header(headers: &HeaderMap, name: &str, default: Duration) -> Duration {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
        .map(|s| Duration::from_secs(s.clamp(1, 30 * 24 * 3600)))
        .unwrap_or(default)
}

fn auth_headers(cfg: &Config, incoming: &HeaderMap) -> HeaderMap {
    let mut out = HeaderMap::new();
    if let Some(key) = &cfg.upstream_key {
        if let Ok(v) = HeaderValue::from_str(&format!("Bearer {key}")) {
            out.insert("authorization", v);
        }
    } else if let Some(v) = incoming.get("authorization") {
        out.insert("authorization", v.clone());
    }
    out.insert("content-type", HeaderValue::from_static("application/json"));
    out
}

async fn healthz() -> impl IntoResponse {
    axum::Json(json!({"ok": true}))
}

/// Plain passthrough: forward the body as is and stream the response back.
async fn passthrough(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let out = auth_headers(&app.cfg, &headers);
    let res = app
        .http
        .post(&app.cfg.upstream_url)
        .headers(out)
        .body(body)
        .send()
        .await;
    match res {
        Ok(r) => stream_response(r),
        Err(e) => json_response(
            StatusCode::BAD_GATEWAY,
            json!({"error": {"message": format!("upstream: {e}"), "type": "upstream_error"}}),
        ),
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
    if let Some(s) = session {
        body["prefix_hash"] = json!(s.prefix_hash);
        body["prefix_len"] = json!(s.messages.len());
    }
    (StatusCode::CONFLICT, axum::Json(body)).into_response()
}

fn expand_refs(messages: &[Value], media: &HashMap<String, MediaEntry>) -> Result<Vec<Value>, String> {
    let mut out = Vec::with_capacity(messages.len());
    for m in messages {
        let mut m = m.clone();
        if let Some(content) = m.get_mut("content").and_then(|c| c.as_array_mut()) {
            for part in content.iter_mut() {
                if part.get("type").and_then(|t| t.as_str()) == Some("image_ref") {
                    let hash = part
                        .get("sha256")
                        .and_then(|h| h.as_str())
                        .ok_or("image_ref without sha256")?;
                    let entry = media
                        .get(hash)
                        .ok_or_else(|| format!("media_missing: {hash}"))?;
                    *part = json!({"type": "image_url", "image_url": {"url": entry.data_url}});
                }
            }
        }
        out.push(m);
    }
    Ok(out)
}

async fn delta(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    axum::Json(req): axum::Json<DeltaRequest>,
) -> Response {
    if req.canon != 0 && req.canon != 1 {
        return json_response(StatusCode::BAD_REQUEST, json!({"error": {"code": "bad_envelope", "message": "unknown canon"}}));
    }
    if req.session_id.is_empty() {
        return json_response(StatusCode::BAD_REQUEST, json!({"error": {"code": "bad_envelope", "message": "session_id required"}}));
    }

    let session_ttl = ttl_header(&headers, "x-delta-session-ttl", app.cfg.session_ttl);
    let media_ttl = ttl_header(&headers, "x-delta-media-ttl", app.cfg.media_ttl);

    // 1. Put new media into the cache.
    {
        let mut media = app.media.lock().await;
        for m in &req.media {
            let _raw = match base64::engine::general_purpose::STANDARD.decode(&m.data_b64) {
                Ok(r) => r,
                Err(_) => {
                    return json_response(StatusCode::BAD_REQUEST, json!({"error": {"code": "bad_envelope", "message": "bad base64"}}));
                }
            };
            let data_url = format!("data:{};base64,{}", m.media_type, m.data_b64);
            media.insert(
                m.sha256.clone(),
                MediaEntry {
                    mime: m.media_type.clone(),
                    bytes: data_url.len(),
                    data_url,
                    last_used: Instant::now(),
                },
            );
        }
        // Evict expired, then LRU, until under cap.
        media.retain(|_, e| !now_expired(e.last_used, media_ttl));
        let mut total: usize = media.values().map(|e| e.bytes).sum();
        while total > app.cfg.media_cap_bytes && !media.is_empty() {
            let oldest = media
                .iter()
                .min_by_key(|(_, e)| e.last_used)
                .map(|(k, _)| k.clone());
            if let Some(k) = oldest {
                if let Some(e) = media.remove(&k) {
                    total -= e.bytes;
                }
            }
        }
    }

    // 2. Check the session and build the full message list.
    let full: Vec<Value>;
    let mut session_guard = app.sessions.lock().await;
    session_guard.retain(|_, s| !now_expired(s.last_used, session_ttl) || s.in_flight);
    let media_snapshot: HashMap<String, MediaEntry> = app.media.lock().await.clone();

    match session_guard.get_mut(&req.session_id) {
        Some(s) if !req.prefix_hash.is_empty() || req.prefix_len > 0 => {
            if s.in_flight {
                return conflict("turn_in_flight", Some(s));
            }
            let stored_hash = prefix_hash(&s.messages[..req.prefix_len.min(s.messages.len())]);
            if req.prefix_len > s.messages.len() || stored_hash != req.prefix_hash {
                return conflict("prefix_mismatch", Some(s));
            }
            let mut base = s.messages[..req.prefix_len].to_vec();
            let tail = match expand_refs(&req.messages, &media_snapshot) {
                Ok(t) => t,
                Err(e) => return json_response(StatusCode::UNPROCESSABLE_ENTITY, json!({"error": {"code": "media_missing", "message": e}})),
            };
            base.extend(tail);
            full = base;
            s.in_flight = true;
        }
        Some(s) => {
            // No prefix given: replace the whole session.
            if s.in_flight {
                return conflict("turn_in_flight", Some(s));
            }
            let tail = match expand_refs(&req.messages, &media_snapshot) {
                Ok(t) => t,
                Err(e) => return json_response(StatusCode::UNPROCESSABLE_ENTITY, json!({"error": {"code": "media_missing", "message": e}})),
            };
            full = tail;
            s.in_flight = true;
        }
        None => {
            if req.prefix_len > 0 || !req.prefix_hash.is_empty() {
                return conflict("session_unknown", None);
            }
            let tail = match expand_refs(&req.messages, &media_snapshot) {
                Ok(t) => t,
                Err(e) => return json_response(StatusCode::UNPROCESSABLE_ENTITY, json!({"error": {"code": "media_missing", "message": e}})),
            };
            session_guard.insert(
                req.session_id.clone(),
                Session {
                    messages: Vec::new(),
                    prefix_hash: String::new(),
                    last_used: Instant::now(),
                    in_flight: true,
                },
            );
            full = tail;
        }
    }
    drop(session_guard);

    // 3. Build the upstream body.
    let mut body = serde_json::Map::new();
    body.insert("model".into(), json!(req.model.clone().unwrap_or_default()));
    body.insert("messages".into(), json!(full));
    body.insert("stream".into(), json!(req.stream.unwrap_or(true)));
    body.insert("stream_options".into(), json!({"include_usage": true}));
    for (k, v) in &req.rest {
        body.insert(k.clone(), v.clone());
    }
    let body_str = serde_json::to_string(&Value::Object(body)).unwrap();

    // 4. Forward and stream, then commit.
    let out = auth_headers(&app.cfg, &headers);
    let res = app
        .http
        .post(&app.cfg.upstream_url)
        .headers(out)
        .body(body_str)
        .send()
        .await;
    let r = match res {
        Ok(r) => r,
        Err(e) => {
            release(&app, &req.session_id).await;
            return json_response(StatusCode::BAD_GATEWAY, json!({"error": {"message": format!("upstream: {e}"), "type": "upstream_error"}}));
        }
    };
    if !r.status().is_success() {
        let status = r.status();
        let text = r.text().await.unwrap_or_default();
        release(&app, &req.session_id).await;
        return (status, text).into_response();
    }

    let app2 = app.clone();
    let sid = req.session_id.clone();
    let turn_id = req.turn_id.clone();
    let stream = r.bytes_stream();
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(32);

    tokio::spawn(async move {
        let mut buf: Vec<u8> = Vec::new();
        let mut s = stream;
        let mut usage: Option<Value> = None;
        let mut assistant: Option<Value> = None;
        while let Some(chunk) = s.next().await {
            match chunk {
                Ok(bytes) => {
                    buf.extend_from_slice(&bytes);
                    // Scan complete SSE lines for usage and the assistant message.
                    while let Some(pos) = buf.iter().position(|b| *b == b'\n') {
                        let line: Vec<u8> = buf.drain(..=pos).collect();
                        let line = String::from_utf8_lossy(&line);
                        if let Some(data) = line.trim().strip_prefix("data:") {
                            let data = data.trim();
                            if data == "[DONE]" {
                                continue;
                            }
                            if let Ok(v) = serde_json::from_str::<Value>(data) {
                                if let Some(u) = v.get("usage") {
                                    if !u.is_null() {
                                        usage = Some(u.clone());
                                    }
                                }
                                if let Some(choice) = v.get("choices").and_then(|c| c.get(0)) {
                                    if let Some(delta) = choice.get("delta") {
                                        let role = delta.get("role").and_then(|r| r.as_str());
                                        let content = delta.get("content").and_then(|c| c.as_str());
                                        let tc = delta.get("tool_calls");
                                        let a = assistant.get_or_insert_with(|| json!({"role": "assistant", "content": ""}));
                                        if let Some(role) = role {
                                            a["role"] = json!(role);
                                        }
                                        if let Some(c) = content {
                                            let cur = a["content"].as_str().unwrap_or("").to_string();
                                            a["content"] = json!(format!("{cur}{c}"));
                                        }
                                        if let Some(tc) = tc {
                                            let arr = a.as_object_mut().unwrap().entry("tool_calls").or_insert_with(|| json!([]));
                                            if let Some(arr) = arr.as_array_mut() {
                                                for call in tc.as_array().cloned().unwrap_or_default() {
                                                    let idx = call.get("index").and_then(|i| i.as_u64()).unwrap_or(0) as usize;
                                                    while arr.len() <= idx {
                                                        arr.push(json!({"id":"","type":"function","function":{"name":"","arguments":""}}));
                                                    }
                                                    if let Some(id) = call.get("id").and_then(|i| i.as_str()) {
                                                        arr[idx]["id"] = json!(id);
                                                    }
                                                    if let Some(name) = call.pointer("/function/name").and_then(|n| n.as_str()) {
                                                        arr[idx]["function"]["name"] = json!(name);
                                                    }
                                                    if let Some(args) = call.pointer("/function/arguments").and_then(|n| n.as_str()) {
                                                        let cur = arr[idx]["function"]["arguments"].as_str().unwrap_or("").to_string();
                                                        arr[idx]["function"]["arguments"] = json!(format!("{cur}{args}"));
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                    if tx.send(Ok(bytes)).await.is_err() {
                        break;
                    }
                }
                Err(e) => {
                    let _ = tx.send(Err(std::io::Error::other(e))).await;
                    break;
                }
            }
        }
        // Commit the session and send the delta.done event.
        let mut sessions = app2.sessions.lock().await;
        if let Some(s) = sessions.get_mut(&sid) {
            s.messages = full;
            if let Some(a) = assistant {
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
            let line = format!("data: {}\n\n", serde_json::to_string(&done).unwrap());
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

async fn release(app: &Arc<App>, sid: &str) {
    let mut sessions = app.sessions.lock().await;
    if let Some(s) = sessions.get_mut(sid) {
        s.in_flight = false;
    }
}

#[tokio::main]
async fn main() {
    let port: u16 = std::env::var("PORT").ok().and_then(|p| p.parse().ok()).unwrap_or(8787);
    let upstream_url = std::env::var("UPSTREAM_URL")
        .unwrap_or_else(|_| "https://inference.compute.cheap/v1/chat/completions".to_string());
    let upstream_key = std::env::var("UPSTREAM_KEY").ok().filter(|k| !k.is_empty());
    let max_body_mb: usize = std::env::var("MAX_BODY_MB").ok().and_then(|p| p.parse().ok()).unwrap_or(16);
    let session_ttl = std::env::var("SESSION_TTL_SECS").ok().and_then(|p| p.parse().ok()).map(Duration::from_secs).unwrap_or(DEFAULT_SESSION_TTL);
    let media_ttl = std::env::var("MEDIA_TTL_SECS").ok().and_then(|p| p.parse().ok()).map(Duration::from_secs).unwrap_or(DEFAULT_MEDIA_TTL);
    let media_cap_bytes = std::env::var("MEDIA_CAP_MB").ok().and_then(|p| p.parse::<usize>().ok()).map(|m| m * 1024 * 1024).unwrap_or(DEFAULT_MEDIA_CAP_BYTES);

    let http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(15))
        .build()
        .expect("http client");

    let app = Arc::new(App {
        cfg: Config { upstream_url, upstream_key, max_body_mb, session_ttl, media_ttl, media_cap_bytes },
        http,
        sessions: Mutex::new(HashMap::new()),
        media: Mutex::new(HashMap::new()),
    });

    let router = Router::new()
        .route("/healthz", get(healthz))
        .route("/v1/chat/completions", post(passthrough))
        .route("/v1/delta/chat/completions", post(delta))
        .layer(axum::extract::DefaultBodyLimit::max(app.cfg.max_body_mb * 1024 * 1024))
        .layer(tower_http::decompression::RequestDecompressionLayer::new())
        .with_state(app);

    let addr = std::net::SocketAddr::from(([127, 0, 0, 1], port));
    let listener = tokio::net::TcpListener::bind(addr).await.expect("bind");
    eprintln!("delta-proxy listening on http://{addr}");
    axum::serve(listener, router).await.expect("serve");
}
