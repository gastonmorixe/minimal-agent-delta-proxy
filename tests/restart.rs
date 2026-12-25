//! Release test: stop the proxy at delta.done, not at HTTP EOF.
use axum::{routing::post, Json, Router};
use reqwest::{Client, Response, StatusCode};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{fs, os::unix::fs::DirBuilderExt, path::PathBuf, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    net::TcpListener,
    process::{Child, Command},
    sync::mpsc,
    time::timeout,
};

struct Home(PathBuf);
impl Home {
    fn new(layers: &str) -> Self {
        let path = std::env::temp_dir().join(format!("dp-{}-{layers}", std::process::id()));
        fs::DirBuilder::new().mode(0o700).create(&path).unwrap();
        Self(path)
    }
}
impl Drop for Home {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Proxy {
    child: Child,
    url: String,
}
impl Proxy {
    async fn start(home: &Home, upstream: &str, layers: &str) -> Self {
        for _ in 0..3 {
            if let Some(proxy) = Self::try_start(home, upstream, layers).await {
                return proxy;
            }
        }
        panic!("each free port was taken before the proxy opened it");
    }
    /// `None`: another process took the free port before the proxy did.
    async fn try_start(home: &Home, upstream: &str, layers: &str) -> Option<Self> {
        let addr = TcpListener::bind("127.0.0.1:0")
            .await
            .unwrap()
            .local_addr()
            .unwrap();
        let mut child = Command::new(env!("CARGO_BIN_EXE_delta-proxy"))
            .env_clear()
            .current_dir(&home.0)
            .env("HOME", &home.0)
            .env("DELTA_PROXY_HOME", &home.0)
            .env("DELTA_PROXY_KEY", "fixture-key")
            .env(
                "UPSTREAM_URL",
                format!("http://{upstream}/v1/chat/completions"),
            )
            .env("UPSTREAM_ALLOW_PRIVATE_HOSTS", upstream)
            .env("UPSTREAM_KEY", "fixture-provider")
            .env("PORT", addr.port().to_string())
            .env("CACHE_LAYERS", layers)
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        // Wait for this child's bind, not a health response from another process.
        let mut stderr = BufReader::new(child.stderr.take().unwrap()).lines();
        let mut said = String::new();
        let ready = timeout(Duration::from_secs(10), async {
            while let Some(line) = stderr.next_line().await.unwrap() {
                if line.contains(&format!("listening on http://{addr}")) {
                    return true;
                }
                eprintln!("{line}");
                said += &format!("{line}\n");
            }
            false
        })
        .await
        .unwrap();
        if !ready {
            let taken = said.contains("cannot open port") && said.contains("in use");
            assert!(taken, "the proxy did not start:\n{said}");
            return None;
        }
        tokio::spawn(async move {
            while let Ok(Some(line)) = stderr.next_line().await {
                eprintln!("{line}");
            }
        });
        Some(Self {
            child,
            url: format!("http://{addr}/v1/delta/chat/completions"),
        })
    }
    async fn send(&self, body: Value) -> Response {
        Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(10))
            .build()
            .unwrap()
            .post(&self.url)
            .header("x-delta-proxy-key", "fixture-key")
            .json(&body)
            .send()
            .await
            .unwrap()
    }
}

async fn done(mut response: Response) -> Value {
    assert_eq!(response.status(), StatusCode::OK);
    let mut data = Vec::new();
    while let Some(chunk) = response.chunk().await.unwrap() {
        data.extend_from_slice(&chunk);
        while let Some(end) = data.iter().position(|b| *b == b'\n') {
            let line = String::from_utf8(data.drain(..=end).collect()).unwrap();
            if let Some(payload) = line.strip_prefix("data:") {
                if let Ok(event) = serde_json::from_str::<Value>(payload) {
                    if event["type"] == "delta.done" {
                        return event;
                    }
                }
            }
        }
    }
    panic!("missing delta.done");
}

async fn exercise(layers: &str) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let upstream = listener.local_addr().unwrap().to_string();
    let (tx, mut requests) = mpsc::unbounded_channel();
    let router = Router::new().route("/v1/chat/completions", post(move |Json(body): Json<Value>| async move {
        let delta = if body["messages"].as_array().unwrap().len() == 1 {
            json!({"role":"assistant","tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"inspect","arguments":"{}"}}]})
        } else { json!({"role":"assistant","content":"finished"}) };
        tx.send(body).unwrap();
        let event = json!({"choices":[{"index":0,"delta":delta}]});
        ([("content-type","text/event-stream")], format!("data: {event}\n\ndata: [DONE]\n\n"))
    }));
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });

    let sha = hex::encode(Sha256::digest(b"abc"));
    let image = json!({"type":"image_ref","sha256":sha,"detail":"high"});
    let first = |session| {
        json!({"canon":1,"session_id":session,"turn_id":"one","model":"test",
        "media":[{"sha256":sha,"media_type":"image/png","data_b64":"YWJj"}],
        "messages":[{"role":"user","content":[{"type":"text","text":"inspect"}, image]}]})
    };
    let next = |session: &str, trailer: &Value| {
        json!({"canon":1,"session_id":session,"turn_id":"two","model":"test",
        "prefix_len":trailer["prefix_len"],"prefix_hash":trailer["prefix_hash"],
        "messages":[{"role":"tool","tool_call_id":"c1","content":"ok"},
                    {"role":"user","content":[{"type":"text","text":"again"}, image]}]})
    };
    let home = Home::new(layers);
    let mut proxy = Proxy::start(&home, &upstream, layers).await;
    let control = done(proxy.send(first("control")).await).await;
    let expected = done(proxy.send(next("control", &control)).await).await;
    let original = requests.try_recv().unwrap();
    let rebuilt = requests.try_recv().unwrap();
    let history = &rebuilt["messages"];
    assert_eq!(
        history[0]["content"][1]["image_url"]["url"],
        "data:image/png;base64,YWJj"
    );
    assert_eq!(history[1]["tool_calls"][0]["function"]["name"], "inspect");
    assert_eq!(history[3]["content"][1], history[0]["content"][1]);
    assert_eq!(expected["prefix_len"], 5);
    assert_eq!(expected["prefix_hash"].as_str().unwrap().len(), 64);

    let saved = done(proxy.send(first("restart")).await).await;
    proxy.child.kill().await.unwrap();
    assert_eq!(requests.try_recv().unwrap(), original);
    assert_eq!(saved["prefix_len"], 2);
    assert_eq!(saved["prefix_hash"], control["prefix_hash"]);
    let mut restarted = Proxy::start(&home, &upstream, layers).await;
    let response = restarted.send(next("restart", &saved)).await;
    if layers == "ram" {
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert_eq!(
            response.json::<Value>().await.unwrap()["error"]["code"],
            "session_unknown"
        );
        assert!(!home.0.join("cache").exists());
    } else {
        let resumed = done(response).await;
        assert_eq!(requests.try_recv().unwrap(), rebuilt);
        assert_eq!(resumed["prefix_len"], expected["prefix_len"]);
        assert_eq!(resumed["prefix_hash"], expected["prefix_hash"]);
    }
    assert!(requests.is_empty());
    restarted.child.kill().await.unwrap();
}

#[tokio::test]
async fn disk_only() {
    exercise("disk").await;
}
#[tokio::test]
async fn ram_first() {
    exercise("ram,disk").await;
}
#[tokio::test]
async fn disk_first() {
    exercise("disk,ram").await;
}
#[tokio::test]
async fn ram_only_loses_history() {
    exercise("ram").await;
}
