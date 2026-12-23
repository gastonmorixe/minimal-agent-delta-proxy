//! Local, read-only snapshots. Never store client-controlled strings.
use axum::{
    body::Body,
    extract::{Request, State},
    middleware::Next,
    response::Response,
};
use http_body::{Body as HttpBody, Frame, SizeHint};
use std::{
    collections::{BTreeMap, VecDeque},
    io::{self, Read},
    os::unix::{
        fs::{FileTypeExt, PermissionsExt},
        net::UnixStream,
    },
    path::PathBuf,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
        Arc, Mutex,
    },
    task::{Context, Poll},
    time::{Duration, Instant},
};
use tokio::{io::AsyncWriteExt, net::UnixListener};

#[derive(Default)]
pub struct Progress {
    input: AtomicU64,
    full: AtomicU64,
    failed: AtomicBool,
}
impl Progress {
    pub fn rebuilt(&self, len: usize) {
        self.full.store(len as u64, Relaxed)
    }
    pub fn fail(&self) {
        self.failed.store(true, Relaxed)
    }
}
struct Row {
    id: u64,
    start: Instant,
    route: &'static str,
    progress: Arc<Progress>,
}
impl Row {
    fn line(&self, status: &str) -> String {
        let p = &self.progress;
        format!(
            "{:>7}  {:<6}  {:<6}  {:>9}  {:>11}  {:>11}",
            self.id,
            self.route,
            status,
            self.start.elapsed().as_millis(),
            p.input.load(Relaxed),
            p.full.load(Relaxed)
        )
    }
}
#[derive(Default)]
struct Data {
    count: u64,
    errors: u64,
    input: u64,
    full: u64,
    active: BTreeMap<u64, Row>,
    recent: VecDeque<String>,
}
pub struct Monitor {
    start: Instant,
    data: Mutex<Data>,
}
impl Default for Monitor {
    fn default() -> Self {
        Self {
            start: Instant::now(),
            data: Mutex::default(),
        }
    }
}
impl Monitor {
    fn begin(self: &Arc<Self>, route: &'static str) -> Ticket {
        let mut data = self.data.lock().unwrap();
        data.count += 1;
        let id = data.count;
        data.active.insert(
            id,
            Row {
                id,
                start: Instant::now(),
                route,
                progress: Arc::default(),
            },
        );
        Ticket {
            owner: self.clone(),
            id,
            status: 0,
            ended: false,
        }
    }
    pub fn turns(&self) -> usize {
        self.data.lock().unwrap().active.len()
    }
    fn report(&self, cache: &str) -> String {
        let d = self.data.lock().unwrap();
        let saved = if d.full == 0 {
            "n/a".to_string()
        } else {
            format!("{:.1}%", 100.0 * (1.0 - d.input as f64 / d.full as f64))
        };
        let (safe, cache) = cache.split_once('\n').unwrap_or((cache, ""));
        let build = crate::version::BUILD.short();
        let mut text=format!("delta-proxy {build}   {safe}\nUp {}s   Requests {}   In flight {}   Errors {}\nDelta {} B   Rebuilt {} B   Saved {}\n{}\nREQUESTS\n     ID  ROUTE   STATUS         MS     INPUT B       FULL B\n",self.start.elapsed().as_secs(),d.count,d.active.len(),d.errors,d.input,d.full,saved,cache.trim_end());
        for row in d.active.values().rev().take(64) {
            text.push_str(&row.line("LIVE"));
            text.push('\n')
        }
        for line in &d.recent {
            text.push_str(line);
            text.push('\n')
        }
        text
    }
}
struct Ticket {
    owner: Arc<Monitor>,
    id: u64,
    status: u16,
    ended: bool,
}
impl Drop for Ticket {
    fn drop(&mut self) {
        let mut d = self.owner.data.lock().unwrap();
        let row = d.active.remove(&self.id).unwrap();
        let p = &row.progress;
        let full = p.full.load(Relaxed);
        if full > 0 {
            d.input += p.input.load(Relaxed);
            d.full += full;
        }
        let status = if p.failed.load(Relaxed) {
            "ERR".into()
        } else if !self.ended {
            "CANCEL".into()
        } else {
            self.status.to_string()
        };
        if !self.ended || self.status >= 400 || p.failed.load(Relaxed) {
            d.errors += 1;
        }
        d.recent.push_front(row.line(&status));
        d.recent.truncate(64);
    }
}
// Preserve frame boundaries, trailers, length hints and backpressure. A dropped
// response without EOF is a cancellation, not a successful streaming request.
struct Observed {
    body: Body,
    progress: Arc<Progress>,
    ticket: Option<Ticket>,
}
impl HttpBody for Observed {
    type Data = bytes::Bytes;
    type Error = axum::Error;
    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }
    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let result = Pin::new(&mut self.body).poll_frame(cx);
        if let Poll::Ready(frame) = &result {
            if self.ticket.is_some() {
                if matches!(frame, Some(Err(_))) {
                    self.progress.fail()
                }
                if frame.is_none() || self.body.is_end_stream() {
                    self.ticket.as_mut().unwrap().ended = true;
                }
            } else if let Some(Ok(f)) = frame {
                if let Some(bytes) = f.data_ref() {
                    self.progress.input.fetch_add(bytes.len() as u64, Relaxed);
                }
            }
        }
        result
    }
}
pub async fn track(State(m): State<Arc<Monitor>>, mut req: Request, next: Next) -> Response {
    let mut ticket = m.begin(if req.uri().path().contains("/delta/") {
        "delta"
    } else {
        "plain"
    });
    let progress = m.data.lock().unwrap().active[&ticket.id].progress.clone();
    req.extensions_mut().insert(progress.clone());
    let req = req.map(|body| {
        Body::new(Observed {
            body,
            progress: progress.clone(),
            ticket: None,
        })
    });
    let resp = next.run(req).await;
    ticket.status = resp.status().as_u16();
    ticket.ended = resp.body().is_end_stream();
    resp.map(|body| {
        Body::new(Observed {
            body,
            progress,
            ticket: Some(ticket),
        })
    })
}
fn path() -> io::Result<PathBuf> {
    Ok(crate::home::resolve_home(&|k| std::env::var(k).ok())
        .map_err(io::Error::other)?
        .join("monitor.sock"))
}
pub fn start(app: Arc<crate::App>) -> io::Result<()> {
    let file = path()?;
    if file
        .symlink_metadata()
        .is_ok_and(|m| m.file_type().is_socket())
        && matches!(UnixStream::connect(&file),Err(e) if e.kind()==io::ErrorKind::ConnectionRefused)
    {
        std::fs::remove_file(&file)?;
    }
    let listener = UnixListener::bind(&file)?;
    std::fs::set_permissions(file, std::fs::Permissions::from_mode(0o600))?;
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let cache = app.cache.report(app.monitor.turns());
            let report = app.monitor.report(&cache);
            let _ =
                tokio::time::timeout(Duration::from_secs(1), socket.write_all(report.as_bytes()))
                    .await;
        }
    });
    Ok(())
}
/// Compare the build in a report with `own`, the build of this monitor.
fn check_build(report: &str, own: &str) -> String {
    let server = report
        .strip_prefix("delta-proxy ")
        .and_then(|r| r.split_once("   "));
    match server {
        None => format!("server version unknown\n{report}"),
        Some((build, _)) if build == own => report.into(),
        Some((build, rest)) => {
            format!("delta-proxy {build}   monitor {own}: reopen it   {rest}")
        }
    }
}
pub fn command(once: bool) -> io::Result<()> {
    let file = path()?;
    let fetch = || {
        let socket = UnixStream::connect(&file).map_err(|e| {
            io::Error::other(format!(
                "{}: {e}. Check that the updated proxy runs with the same DELTA_PROXY_HOME",
                file.display()
            ))
        })?;
        socket.set_read_timeout(Some(Duration::from_secs(2)))?;
        let mut text = String::new();
        socket.take(32768).read_to_string(&mut text)?;
        Ok(check_build(&text, &crate::version::BUILD.short()))
    };
    if once {
        print!("{}", fetch()?);
        Ok(())
    } else {
        crate::dashboard::run(fetch)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn o4_shows_the_build_of_the_server() {
        let own = crate::version::BUILD.short();
        let report = Arc::new(Monitor::default()).report("restart_safe=yes reason=none\ndisk=ok");
        assert!(report.starts_with(&format!("delta-proxy {own}   restart_safe=yes")));
        assert!(report.contains("In flight 0") && report.contains("\ndisk=ok\nREQUESTS"));
        assert_eq!(check_build(&report, &own), report);
        let other = check_build(&report, "0.1.2 (beaa1d8)");
        let line =
            format!("delta-proxy {own}   monitor 0.1.2 (beaa1d8): reopen it   restart_safe=");
        assert!(other.starts_with(&line), "{other}");
        let old = "Up 1s   Requests 0   In flight 0   Errors 0\n";
        assert_eq!(
            check_build(old, &own),
            format!("server version unknown\n{old}")
        );
    }
    #[test]
    fn tracks_cancellations_and_bounds_history() {
        let m = Arc::new(Monitor::default());
        let t = m.begin("delta");
        assert!(m.report("").contains("LIVE"));
        drop(t);
        assert!(m.report("").contains("CANCEL"));
        for _ in 0..80 {
            drop(m.begin("plain"));
        }
        assert_eq!(m.report("").matches("CANCEL").count(), 64);
        assert!(m.report("").contains("Errors 81"));
    }
}
