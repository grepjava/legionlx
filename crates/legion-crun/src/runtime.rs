//! Legion's Linux OCI container runtime over `crun` (and compatible OCI
//! runtimes such as `runc`).
//!
//! A pod's infra container (annotation `org.freebsd.jail.vnet=new`) is a named
//! Linux network namespace (`/run/netns/<id>`) with no process; the agent
//! moves the pod's veth interface into it and configures `lo` and the pod IP.
//! Every member container (`org.freebsd.parentJail=<pod-id>`) runs on a ZFS
//! clone (or copied rootfs) of its OCI image, joins `/run/netns/<pod-id>`,
//! runs under a cgroup v2 (`legion/<pod>/<id>`), and is supervised by
//! [`crate::shim`].
//!
//! A container with neither annotation is a standalone member on the host
//! network (used by `legion local`).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::ffi::OsString;
use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
use std::path::{Component, Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use legion_image::{Credentials, Reference, Store};
use legion_runtime::{
    Actor, Attached, Chunk, ContainerConfig, ContainerInspect, ContainerSpec, ContainerState,
    ContainerSummary, Error, Event, ExecOutput, Login, Output, Result,
};
use legion_sys::Sys;
use tokio::io::{AsyncReadExt, Interest};
use tokio::net::UnixListener;
use tokio::sync::{broadcast, mpsc, watch};

use crate::log;
use crate::oci::{self, BundleOpts};
use crate::state::{
    self, BUNDLE, EXIT, Exit, LOG, Limits, PID_FILE, RECORD, RUN, Record, Run, SHIM_LOG, STARTING,
};
use crate::{
    ANNOTATION_CPUSET, ANNOTATION_JAIL, ANNOTATION_MLOCK, ANNOTATION_PARENT, ANNOTATION_SYSV,
    ANNOTATION_VNET, cgroup_path,
};

mod local;
pub use local::{Step, StepMount, StepNetwork};

/// How often state is checked for exits.
const TICK: Duration = Duration::from_millis(200);
/// How long a removal waits for a stopped container's supervisor to finish
/// draining output and writing `exit.json`.
const SUPERVISOR_GONE: Duration = Duration::from_secs(6);
/// Image pruning cadence and unused threshold.
const PRUNE_EVERY: Duration = Duration::from_secs(600);
const UNUSED_FOR: Duration = Duration::from_secs(3600);
/// How long an ended exec's exit code stays cached for its caller.
const EXEC_KEPT: Duration = Duration::from_secs(60);
/// Max output captured per stream by `exec` / `exec_input`.
const EXEC_OUTPUT: usize = 1 << 20;
/// Grace period after hangup before killing a released exec session.
const EXEC_HANGUP_GRACE: Duration = Duration::from_secs(5);
/// Marker file indicating a container is paused.
const PAUSED: &str = "paused";

const SUPERVISOR_ANSWERS: Duration = if cfg!(test) {
    Duration::from_secs(5)
} else {
    Duration::from_secs(30)
};

const START_ENDS: Duration = if cfg!(test) {
    Duration::from_secs(5)
} else {
    Duration::from_secs(60)
};

const REMOVE_ENDS: Duration = if cfg!(test) {
    Duration::from_secs(5)
} else {
    Duration::from_secs(120)
};

pub struct Config {
    /// Where container records, logs, bundles, and runtime state live.
    pub state_dir: PathBuf,
    /// ZFS dataset under which container rootfs clones are created; `None`
    /// copies rootfs directories instead.
    pub dataset: Option<String>,
    /// Supervisor binary + leading arguments before `supervise`
    /// (for Legion: `[<legion-exe>, "crun-shim"]`).
    pub shim: Vec<OsString>,
    /// OCI runtime executable (`crun` by default; `runc` is also compatible).
    pub oci_runtime: PathBuf,
    /// Whether unused non-local images are pruned periodically.
    pub prune_images: bool,
}

pub struct CrunRuntime {
    sys: Arc<dyn Sys>,
    images: Arc<Store>,
    dir: PathBuf,
    crun_root: PathBuf,
    dataset: Option<String>,
    shim: Vec<OsString>,
    oci_runtime: PathBuf,
    boot: state::Boot,
    events: broadcast::Sender<Event>,
    execs: Execs,
    used: Used,
    /// Container names currently being created (not yet recorded on disk).
    creating: Arc<Mutex<BTreeSet<String>>>,
}

type Execs = Arc<Mutex<HashMap<String, Session>>>;
type Used = Arc<tokio::sync::Mutex<BTreeMap<String, tokio::time::Instant>>>;

struct Session {
    code: watch::Receiver<Option<i32>>,
    group: Option<u32>,
    signal: mpsc::UnboundedSender<libc::c_int>,
    master: Option<Arc<Pty>>,
}

/// Guard held while a container start is in progress so concurrent stops wait
/// for the start to settle rather than missing it.
#[must_use = "dropped, a stop no longer waits for the start"]
pub struct Starting(PathBuf);

impl Starting {
    fn mark(rt: &CrunRuntime, rec: &Record) -> Result<Self> {
        Self::mark_in(rt.container_dir(&rec.id), &rt.boot)
    }

    fn mark_in(dir: PathBuf, boot: &state::Boot) -> Result<Self> {
        let mark = state::Starting {
            pid: std::process::id(),
            boot: boot.time,
            boot_id: boot.id.clone(),
        };
        state::write(&dir, STARTING, &mark).map_err(internal)?;
        Ok(Self(dir))
    }
}

impl Drop for Starting {
    fn drop(&mut self) {
        let _ = state::remove(&self.0, STARTING);
    }
}

/// Reverts partial start state if `start()` fails or its future is dropped.
struct UndoStart<'a> {
    rt: &'a CrunRuntime,
    rec: &'a Record,
    netns_created: bool,
    supervisor: Option<tokio::process::Child>,
    armed: bool,
}

impl Drop for UndoStart<'_> {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        if let Some(child) = self.supervisor.take() {
            if let Some(pgid) = child.id().and_then(|p| libc::pid_t::try_from(p).ok()) {
                // SAFETY: signalling our own supervisor process group.
                unsafe { libc::killpg(pgid, libc::SIGKILL) };
            }
            drop(child);
        }
        if self.rec.is_pod() {
            if self.netns_created {
                let _ = self.rt.sys.netns_delete(&self.rec.id);
                let _ = state::remove(&self.rt.container_dir(&self.rec.id), RUN);
            }
        } else {
            oci_delete_sync(self.rec);
            let _ = state::remove(&self.rt.container_dir(&self.rec.id), RUN);
        }
    }
}

/// Kills a process group when dropped unless disarmed.
struct KillGroup(Option<u32>);

impl KillGroup {
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for KillGroup {
    fn drop(&mut self) {
        if let Some(pgid) = self.0.and_then(|p| libc::pid_t::try_from(p).ok()) {
            // SAFETY: signalling our own child process group.
            unsafe { libc::killpg(pgid, libc::SIGKILL) };
        }
    }
}

struct Pty(tokio::io::unix::AsyncFd<OwnedFd>);

impl Pty {
    fn new(fd: OwnedFd) -> std::io::Result<Arc<Self>> {
        // SAFETY: plain `fcntl` on an owned descriptor.
        unsafe {
            let flags = libc::fcntl(fd.as_raw_fd(), libc::F_GETFL);
            if flags < 0 || libc::fcntl(fd.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) < 0
            {
                return Err(std::io::Error::last_os_error());
            }
        }
        // SAFETY: `fd` is owned by `AsyncFd` for its entire lifetime.
        let fd = unsafe { tokio::io::unix::AsyncFd::register(fd)? };
        Ok(Arc::new(Pty(fd)))
    }

    fn raw(&self) -> std::os::fd::RawFd {
        self.0.as_raw_fd()
    }
}

struct PtyReader(Arc<Pty>);

impl tokio::io::AsyncRead for PtyReader {
    fn poll_read(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        loop {
            let mut guard = std::task::ready!(self.0.0.poll_read_ready(cx))?;
            let unfilled = buf.initialize_unfilled();
            let read = guard.try_io(|fd| {
                // SAFETY: reading into `unfilled` up to its length.
                let n = unsafe {
                    libc::read(fd.as_raw_fd(), unfilled.as_mut_ptr().cast(), unfilled.len())
                };
                if n < 0 {
                    Err(std::io::Error::last_os_error())
                } else {
                    Ok(n as usize)
                }
            });
            match read {
                Ok(Ok(n)) => {
                    buf.advance(n);
                    return std::task::Poll::Ready(Ok(()));
                }
                Ok(Err(e)) => return std::task::Poll::Ready(Err(e)),
                Err(_would_block) => continue,
            }
        }
    }
}

struct PtyWriter(Arc<Pty>);

impl tokio::io::AsyncWrite for PtyWriter {
    fn poll_write(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        data: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        loop {
            let mut guard = std::task::ready!(self.0.0.poll_write_ready(cx))?;
            let written = guard.try_io(|fd| {
                // SAFETY: writing from `data` up to its length.
                let n = unsafe { libc::write(fd.as_raw_fd(), data.as_ptr().cast(), data.len()) };
                if n < 0 {
                    Err(std::io::Error::last_os_error())
                } else {
                    Ok(n as usize)
                }
            });
            match written {
                Ok(r) => return std::task::Poll::Ready(r),
                Err(_would_block) => continue,
            }
        }
    }

    fn poll_flush(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn poll_shutdown(
        self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::task::Poll::Ready(Ok(()))
    }
}

fn api(status: u16, message: impl Into<String>) -> Error {
    let message = message.into();
    match status {
        404 => Error::NotFound(message),
        409 => Error::WrongState(message),
        _ => Error::Failed(message),
    }
}

fn internal(e: impl std::fmt::Display) -> Error {
    api(500, e.to_string())
}

fn image_error(e: legion_image::Error) -> Error {
    match e {
        legion_image::Error::NotFound(m) => api(404, m),
        e => api(500, e.to_string()),
    }
}

async fn blocking<T: Send + 'static>(f: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    tokio::task::spawn_blocking(f).await.map_err(internal)?
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Status {
    Created,
    Running(Run),
    Exited(Exit),
}

impl Status {
    fn name(&self) -> &'static str {
        match self {
            Status::Created => "created",
            Status::Running(_) => "running",
            Status::Exited(_) => "exited",
        }
    }
}

fn new_id() -> String {
    let mut b = [0u8; 32];
    getrandom::fill(&mut b).expect("random bytes");
    b.iter().map(|x| format!("{x:02x}")).collect()
}

fn alive(pid: u32) -> bool {
    // SAFETY: signal 0 checks process existence without sending a signal.
    pid != 0 && unsafe { libc::kill(pid as libc::pid_t, 0) } == 0
}

fn exit_code(status: std::process::ExitStatus) -> i32 {
    use std::os::unix::process::ExitStatusExt;
    status
        .code()
        .or_else(|| status.signal().map(|s| 128 + s))
        .unwrap_or(255)
}

fn oci_delete_sync(rec: &Record) {
    let _ = std::process::Command::new(&rec.oci_runtime)
        .arg("--root")
        .arg(&rec.crun_root)
        .args(["delete", "--force", &rec.id])
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .status();
}

/// Validates a Linux cpuset list (`0-3,6`).
fn cpu_list(cpus: &str) -> Result<String> {
    let number = |n: &str| !n.is_empty() && n.len() <= 4 && n.bytes().all(|b| b.is_ascii_digit());
    let ok = cpus.split(',').all(|part| match part.split_once('-') {
        Some((a, b)) => number(a) && number(b),
        None => number(part),
    });
    if !ok {
        return Err(api(
            400,
            format!("{ANNOTATION_CPUSET}={cpus:?}: expected a CPU list such as 0-3,6"),
        ));
    }
    Ok(cpus.to_owned())
}

/// Resolves `dest` inside `root`, creating missing path components (a file if
/// `file` is true) without traversing symlinks, preventing mount escapes.
fn target(root: &Path, dest: &str, file: bool) -> Result<PathBuf> {
    let mut path = root.to_path_buf();
    let parts: Vec<_> = Path::new(dest)
        .components()
        .filter_map(|c| match c {
            Component::RootDir | Component::CurDir => None,
            Component::Normal(name) => Some(Some(name)),
            _ => Some(None),
        })
        .collect::<Option<_>>()
        .ok_or_else(|| api(400, format!("mount target {dest}: no `..` allowed")))?;
    for (i, name) in parts.iter().enumerate() {
        path.push(name);
        let last = i + 1 == parts.len();
        match std::fs::symlink_metadata(&path) {
            Ok(m) if m.file_type().is_symlink() => {
                return Err(api(400, format!("mount target {dest} goes through a link")));
            }
            Ok(_) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                if last && file {
                    std::fs::File::create(&path).map_err(internal)?;
                } else {
                    legion_image::modes::make_dir(&path).map_err(internal)?;
                }
            }
            Err(e) => return Err(internal(e)),
        }
    }
    Ok(path)
}

async fn read_capped(
    from: &mut (impl tokio::io::AsyncRead + Unpin),
    cap: usize,
) -> std::io::Result<Vec<u8>> {
    let mut kept = Vec::new();
    let mut chunk = [0; 8192];
    loop {
        let n = from.read(&mut chunk).await?;
        if n == 0 {
            return Ok(kept);
        }
        let room = cap.saturating_sub(kept.len());
        kept.extend_from_slice(&chunk[..n.min(room)]);
    }
}

fn recv_fd_once(sock: std::os::fd::RawFd) -> std::io::Result<OwnedFd> {
    let mut byte = [0u8; 1];
    let mut iov = libc::iovec {
        iov_base: byte.as_mut_ptr().cast(),
        iov_len: byte.len(),
    };
    // SAFETY: `CMSG_SPACE` is a pure size calculation.
    let space = unsafe { libc::CMSG_SPACE(std::mem::size_of::<libc::c_int>() as _) } as usize;
    let mut cmsg_buf = vec![0usize; space.div_ceil(std::mem::size_of::<usize>())];
    // SAFETY: zeroed `msghdr` populated before `recvmsg`.
    let mut msg: libc::msghdr = unsafe { std::mem::zeroed() };
    msg.msg_iov = &mut iov;
    msg.msg_iovlen = 1;
    msg.msg_control = cmsg_buf.as_mut_ptr().cast();
    msg.msg_controllen = space as _;

    // SAFETY: `msg` references valid buffers; `MSG_CMSG_CLOEXEC` sets CLOEXEC.
    let n = unsafe { libc::recvmsg(sock, &mut msg, libc::MSG_CMSG_CLOEXEC) };
    if n < 0 {
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: walking kernel-populated control messages.
    unsafe {
        let mut cmsg = libc::CMSG_FIRSTHDR(&msg);
        while !cmsg.is_null() {
            if (*cmsg).cmsg_level == libc::SOL_SOCKET && (*cmsg).cmsg_type == libc::SCM_RIGHTS {
                let mut fd: libc::c_int = -1;
                std::ptr::copy_nonoverlapping(
                    libc::CMSG_DATA(cmsg),
                    (&mut fd as *mut libc::c_int).cast(),
                    std::mem::size_of::<libc::c_int>(),
                );
                if fd >= 0 {
                    return Ok(OwnedFd::from_raw_fd(fd));
                }
            }
            cmsg = libc::CMSG_NXTHDR(&msg, cmsg);
        }
    }
    Err(std::io::Error::other(
        "console socket did not deliver a terminal descriptor",
    ))
}

async fn accept_console_fd(listener: UnixListener) -> std::io::Result<OwnedFd> {
    let (stream, _) = listener.accept().await?;
    stream
        .async_io(Interest::READABLE, || recv_fd_once(stream.as_raw_fd()))
        .await
}

fn reap(
    mut child: tokio::process::Child,
    code: watch::Sender<Option<i32>>,
    mut signals: mpsc::UnboundedReceiver<libc::c_int>,
    execs: Execs,
    exec_id: String,
    hold: Option<tempfile::TempDir>,
) {
    tokio::spawn(async move {
        let status = loop {
            tokio::select! {
                s = child.wait() => break s,
                Some(sig) = signals.recv() => {
                    if let Some(pid) = child.id() {
                        // SAFETY: signalling our own unreaped child.
                        unsafe { libc::kill(pid as libc::pid_t, sig) };
                    }
                }
            }
        };
        drop(hold);
        let got = status.map(exit_code).unwrap_or(255);
        let _ = code.send(Some(got));
        tokio::time::sleep(EXEC_KEPT).await;
        execs.lock().expect("execs").remove(&exec_id);
    });
}

fn records(dir: &Path) -> Result<Vec<Record>> {
    let mut out = Vec::new();
    for e in std::fs::read_dir(dir).map_err(internal)? {
        let e = e.map_err(internal)?;
        if let Some(r) = state::read::<Record>(&e.path(), RECORD).map_err(internal)? {
            out.push(r);
        }
    }
    out.sort_by_key(|r| r.created);
    Ok(out)
}

fn load(dir: &Path, id: &str) -> Result<Option<Record>> {
    state::read(&dir.join(id), RECORD).map_err(internal)
}

fn netns_names(sys: &dyn Sys) -> Result<BTreeSet<String>> {
    Ok(sys.netns_list().map_err(internal)?.into_iter().collect())
}

struct Files {
    exit: Option<Exit>,
    run: Option<Run>,
}

impl Files {
    fn read(dir: &Path, rec: &Record) -> Result<Files> {
        let cdir = dir.join(&rec.id);
        Ok(Files {
            exit: state::read(&cdir, EXIT).map_err(internal)?,
            run: state::read(&cdir, RUN).map_err(internal)?,
        })
    }
}

fn container_env(image: &[String], spec: &BTreeMap<String, String>, hostname: &str) -> Vec<String> {
    let name = |e: &String| e.split('=').next().unwrap_or("").to_owned();
    let mut seen = BTreeSet::new();
    let mut env: Vec<String> = image
        .iter()
        .filter(|e| {
            let k = name(e);
            !spec.contains_key(&k) && k != "HOSTNAME" && seen.insert(k)
        })
        .cloned()
        .collect();
    env.extend(spec.iter().map(|(k, v)| format!("{k}={v}")));
    if !spec.contains_key("HOSTNAME") {
        env.push(format!("HOSTNAME={hostname}"));
    }
    env
}

fn status(
    dir: &Path,
    rec: &Record,
    files: Files,
    boot: &state::Boot,
    netns: &BTreeSet<String>,
) -> Result<Status> {
    if let Some(exit) = files.exit {
        return Ok(Status::Exited(exit));
    }
    let Some(run) = files.run else {
        return Ok(Status::Created);
    };
    let running = if rec.is_pod() {
        netns.contains(&rec.id)
    } else {
        boot.is(run.boot, &run.boot_id) && alive(run.shim)
    };
    if running {
        return Ok(Status::Running(run));
    }
    if let Some(exit) = state::read::<Exit>(&dir.join(&rec.id), EXIT).map_err(internal)? {
        return Ok(Status::Exited(exit));
    }
    Ok(Status::Exited(Exit {
        code: if rec.is_pod() { 0 } else { 255 },
        finished: run.started,
        oom_killed: false,
        error: None,
    }))
}

fn exited_since(before: &(Status, Option<Run>), now: &(Status, Option<Run>)) -> bool {
    matches!(now.0, Status::Exited(_))
        && (!matches!(before.0, Status::Exited(_)) || before.1 != now.1)
}

fn died(rec: &Record, code: i32) -> Event {
    let mut attributes = rec.labels.clone();
    attributes.insert("name".to_owned(), rec.name.clone());
    attributes.insert("containerExitCode".to_owned(), code.to_string());
    Event {
        kind: "container".to_owned(),
        action: "died".to_owned(),
        actor: Actor {
            id: rec.id.clone(),
            attributes,
        },
        time_nano: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_nanos() as i64),
    }
}

fn labelled(labels: &BTreeMap<String, String>, wanted: &[(String, String)]) -> bool {
    wanted.iter().all(|(k, v)| labels.get(k) == Some(v))
}

async fn watch_exits(
    sys: Arc<dyn Sys>,
    dir: PathBuf,
    boot: state::Boot,
    events: broadcast::Sender<Event>,
) {
    let mut seen: BTreeMap<String, (Status, Option<Run>)> = BTreeMap::new();
    let mut first = true;
    loop {
        let dir2 = dir.clone();
        let sys2 = sys.clone();
        let boot = boot.clone();
        let now =
            tokio::task::spawn_blocking(move || -> Result<Vec<(Record, Status, Option<Run>)>> {
                let mut read = Vec::new();
                for rec in records(&dir2)? {
                    let files = Files::read(&dir2, &rec)?;
                    read.push((rec, files));
                }
                let ns = netns_names(&*sys2)?;
                let mut out = Vec::new();
                for (rec, files) in read {
                    let run = files.run.clone();
                    let s = status(&dir2, &rec, files, &boot, &ns)?;
                    out.push((rec, s, run));
                }
                Ok(out)
            })
            .await;
        match now {
            Ok(Ok(now)) => {
                let mut next = BTreeMap::new();
                for (rec, s, run) in now {
                    let now = (s, run);
                    if let Status::Exited(exit) = &now.0
                        && !first
                        && seen
                            .get(&rec.id)
                            .is_none_or(|before| exited_since(before, &now))
                    {
                        let _ = events.send(died(&rec, exit.code));
                    }
                    next.insert(rec.id.clone(), now);
                }
                seen = next;
                first = false;
            }
            Ok(Err(e)) => tracing::warn!("crun runtime: looking at containers: {e}"),
            Err(e) => tracing::warn!("crun runtime: {e}"),
        }
        tokio::time::sleep(TICK).await;
    }
}

async fn prune_images(images: Arc<Store>, dir: PathBuf, used: Used) {
    loop {
        prune_pass(&images, &dir, &used, tokio::time::Instant::now()).await;
        tokio::time::sleep(PRUNE_EVERY).await;
    }
}

async fn prune_pass(images: &Store, dir: &Path, used: &Used, now: tokio::time::Instant) {
    let in_use: BTreeSet<String> = match records(dir) {
        Ok(r) => r
            .iter()
            .filter_map(|r| Reference::parse(&r.image).ok())
            .map(|r| r.to_string())
            .collect(),
        Err(e) => {
            tracing::warn!("crun runtime: listing containers for pruning: {e}");
            return;
        }
    };
    let mut last_used = used.lock().await;
    let known = images.images().unwrap_or_default();
    let mut removed = BTreeSet::new();
    for image in &known {
        for name in &image.references {
            if Reference::parse(name).is_ok_and(|r| r.is_local()) {
                continue;
            }
            let since = last_used.entry(name.clone()).or_insert(now);
            if in_use.contains(name) {
                *since = now;
            } else if now.duration_since(*since) >= UNUSED_FOR {
                match images.remove(name).await {
                    Ok(_) => {
                        tracing::info!(image = %name, "removed unused image");
                        removed.insert(name);
                    }
                    Err(e) => tracing::warn!(image = %name, "removing an unused image: {e}"),
                }
            }
        }
    }
    let names: BTreeSet<&String> = known
        .iter()
        .flat_map(|i| &i.references)
        .filter(|n| !removed.contains(n))
        .collect();
    last_used.retain(|n, _| names.contains(n));
    drop(last_used);
    if let Err(e) = images.prune().await {
        tracing::warn!("crun runtime: pruning image layers: {e}");
    }
}

fn mark_used(used: &mut BTreeMap<String, tokio::time::Instant>, reference: &str) {
    if let Ok(r) = Reference::parse(reference) {
        used.insert(r.to_string(), tokio::time::Instant::now());
    }
}

struct Creating {
    names: Arc<Mutex<BTreeSet<String>>>,
    name: String,
}

impl Creating {
    fn claim(names: &Arc<Mutex<BTreeSet<String>>>, name: &str) -> Result<Creating> {
        if !names.lock().unwrap().insert(name.to_owned()) {
            return Err(api(409, format!("the container name {name:?} is in use")));
        }
        Ok(Creating {
            names: names.clone(),
            name: name.to_owned(),
        })
    }
}

impl Drop for Creating {
    fn drop(&mut self) {
        self.names.lock().unwrap().remove(&self.name);
    }
}

impl CrunRuntime {
    /// Creates a new Linux OCI container runtime over `images`. Requires a
    /// Tokio runtime to run the exit watcher (and optional image pruner).
    pub fn new(sys: Arc<dyn Sys>, images: Arc<Store>, config: Config) -> std::io::Result<Self> {
        std::fs::create_dir_all(&config.state_dir)?;
        state::private(&config.state_dir)?;
        let crun_root = config.state_dir.join("crun");
        std::fs::create_dir_all(&crun_root)?;
        state::private(&crun_root)?;
        let (events, _) = broadcast::channel(256);
        let rt = CrunRuntime {
            sys,
            images,
            dir: config.state_dir,
            crun_root,
            dataset: config.dataset,
            shim: config.shim,
            oci_runtime: config.oci_runtime,
            boot: state::Boot::now(),
            events,
            execs: Arc::default(),
            used: Used::default(),
            creating: Arc::default(),
        };
        {
            let (sys, dir, boot, events) = (
                rt.sys.clone(),
                rt.dir.clone(),
                rt.boot.clone(),
                rt.events.clone(),
            );
            legion_runtime::supervise::supervised("watch-exits", None, move || {
                watch_exits(sys.clone(), dir.clone(), boot.clone(), events.clone())
            });
        }
        if config.prune_images {
            let (images, dir, used) = (rt.images.clone(), rt.dir.clone(), rt.used.clone());
            legion_runtime::supervise::supervised("prune-images", None, move || {
                prune_images(images.clone(), dir.clone(), used.clone())
            });
        }
        Ok(rt)
    }

    fn container_dir(&self, id: &str) -> PathBuf {
        self.dir.join(id)
    }

    fn record(&self, id: &str) -> Result<Record> {
        if id.is_empty() || id.contains(['/', '\\', '.']) {
            return Err(api(404, format!("no such container {id:?}")));
        }
        load(&self.dir, id)?.ok_or_else(|| api(404, format!("no such container {id}")))
    }

    fn status(&self, rec: &Record) -> Result<Status> {
        let files = Files::read(&self.dir, rec)?;
        let ns = netns_names(&*self.sys)?;
        status(&self.dir, rec, files, &self.boot, &ns)
    }

    fn running_member(&self, id: &str) -> Result<(Record, Run)> {
        let rec = self.record(id)?;
        match self.status(&rec)? {
            Status::Running(run) if !rec.is_pod() => Ok((rec, run)),
            Status::Running(_) => Err(api(409, format!("{id} is a pod: its containers run"))),
            _ => Err(api(
                409,
                format!("container {id} is not running: container state improper"),
            )),
        }
    }

    fn shim_command(&self, args: &[&std::ffi::OsStr]) -> tokio::process::Command {
        let mut cmd = tokio::process::Command::new(&self.shim[0]);
        cmd.args(&self.shim[1..]).args(args);
        cmd
    }

    fn oci_command(&self, rec: &Record) -> tokio::process::Command {
        let mut cmd = tokio::process::Command::new(&rec.oci_runtime);
        cmd.arg("--root").arg(&rec.crun_root);
        cmd
    }

    async fn oci_run_status(&self, rec: &Record, args: &[&str]) -> Result<()> {
        let out = self
            .oci_command(rec)
            .args(args)
            .stdin(std::process::Stdio::null())
            .output()
            .await
            .map_err(internal)?;
        if !out.status.success() {
            let err = String::from_utf8_lossy(&out.stderr);
            return Err(api(
                500,
                format!(
                    "{} {}: {}",
                    rec.oci_runtime.display(),
                    args.join(" "),
                    err.trim()
                ),
            ));
        }
        Ok(())
    }

    /// As [`legion_runtime::Runtime::create`], holding a [`Starting`] guard
    /// until the caller starts the container.
    pub async fn create_for_run(&self, spec: &ContainerSpec) -> Result<(String, Starting)> {
        let (id, starting) = self.make(spec, true).await?;
        Ok((id, starting.expect("marked as asked")))
    }

    /// Waits for any in-flight start of `id` to settle.
    pub async fn start_settled(&self, id: &str) -> Result<()> {
        self.start_over(&self.record(id)?).await
    }

    async fn make(&self, spec: &ContainerSpec, run: bool) -> Result<(String, Option<Starting>)> {
        let name = Creating::claim(&self.creating, &spec.name)?;
        let rec = self.make_record(spec)?;
        let dir = self.container_dir(&rec.id);
        let images = self.images.clone();
        let boot = self.boot.clone();
        blocking(move || {
            let _name = name;
            std::fs::create_dir_all(&dir).map_err(internal)?;
            let undo = |e| {
                if !rec.is_pod() {
                    let _ = images.cleanup_rootfs(&rec.root, rec.dataset.as_deref());
                }
                let _ = std::fs::remove_dir_all(&dir);
                e
            };
            let image = if rec.is_pod() {
                None
            } else {
                let image = images
                    .get(&rec.image)
                    .map_err(image_error)
                    .and_then(|i| {
                        i.ok_or_else(|| api(404, format!("{}: image not known", rec.image)))
                    })
                    .map_err(undo)?;
                Some(image)
            };
            let starting = run
                .then(|| Starting::mark_in(dir.clone(), &boot))
                .transpose()
                .map_err(undo)?;
            state::write(&dir, RECORD, &rec)
                .map_err(internal)
                .map_err(undo)?;
            if let Some(image) = image {
                images
                    .prepare_rootfs(&image, &rec.root, rec.dataset.as_deref())
                    .map_err(image_error)
                    .map_err(undo)?;
            }
            Ok((rec.id.clone(), starting))
        })
        .await
    }

    fn make_record(&self, spec: &ContainerSpec) -> Result<Record> {
        let records = records(&self.dir)?;
        if records.iter().any(|r| r.name == spec.name) {
            return Err(api(
                409,
                format!("the container name {:?} is in use", spec.name),
            ));
        }
        let id = new_id();
        let pod = spec.annotations.get(ANNOTATION_VNET).map(String::as_str) == Some("new");
        let parent = spec.annotations.get(ANNOTATION_PARENT).cloned();

        let mut params = Vec::new();
        if let Some(p) = spec.annotations.get(ANNOTATION_JAIL) {
            for kv in p.split_whitespace() {
                let (k, v) = kv.split_once('=').unwrap_or((kv, ""));
                params.push((k.to_owned(), v.to_owned()));
            }
        }
        if spec.annotations.get(ANNOTATION_MLOCK).map(String::as_str) == Some("true") {
            params.push(("allow.mlock".to_owned(), "true".to_owned()));
        }
        for (annotation, param) in ANNOTATION_SYSV {
            if let Some(v) = spec.annotations.get(annotation) {
                params.push((param.to_owned(), v.clone()));
            }
        }

        let hostname = spec.hostname.clone().unwrap_or_else(|| spec.name.clone());

        if pod {
            if spec.annotations.contains_key(ANNOTATION_CPUSET) {
                return Err(api(
                    400,
                    format!("{ANNOTATION_CPUSET}: a pod runs nothing to confine"),
                ));
            }
            return Ok(Record {
                id: id.clone(),
                name: spec.name.clone(),
                image: spec.image.clone(),
                created: state::now(),
                labels: spec.labels.clone(),
                annotations: spec.annotations.clone(),
                parent: None,
                standalone: false,
                netns: Some(id),
                cgroup: None,
                root: PathBuf::new(),
                dataset: None,
                argv: Vec::new(),
                env: Vec::new(),
                user: String::new(),
                work_dir: "/".to_owned(),
                hostname,
                mounts: Vec::new(),
                params,
                stop_signal: libc::SIGTERM,
                stop_timeout: spec.stop_timeout.unwrap_or(10),
                limits: Limits::default(),
                oci_runtime: self.oci_runtime.clone(),
                crun_root: self.crun_root.clone(),
            });
        }

        let image = self
            .images
            .get(&spec.image)
            .map_err(image_error)?
            .ok_or_else(|| api(404, format!("{}: image not known", spec.image)))?;
        let cfg = &image.config.config;
        let argv: Vec<String> = if !spec.entrypoint.is_empty() {
            spec.entrypoint
                .iter()
                .chain(&spec.command)
                .cloned()
                .collect()
        } else if !spec.command.is_empty() {
            cfg.entrypoint
                .iter()
                .chain(&spec.command)
                .cloned()
                .collect()
        } else {
            cfg.entrypoint.iter().chain(&cfg.cmd).cloned().collect()
        };
        if argv.is_empty() {
            return Err(api(400, format!("{}: no command to run", spec.name)));
        }

        let netns = match &parent {
            Some(p) => {
                let pod_rec = load(&self.dir, p)?
                    .filter(Record::is_pod)
                    .ok_or_else(|| api(404, format!("no pod {p} to run in")))?;
                pod_rec.netns.or(Some(pod_rec.id))
            }
            None => None,
        };

        let mut mounts = Vec::new();
        for m in &spec.mounts {
            if m.kind != "bind" && m.kind != "nullfs" {
                return Err(api(400, format!("{} mounts are not supported", m.kind)));
            }
            mounts.push(state::Mount {
                source: m.source.clone(),
                destination: m.destination.clone(),
                read_only: m.options.iter().any(|o| o == "ro"),
            });
        }

        let mut limits = Limits::from(&spec.limits);
        if let Some(c) = spec.annotations.get(ANNOTATION_CPUSET) {
            limits.cpuset_cpus = Some(cpu_list(c)?);
        } else if let Some(c) = &limits.cpuset_cpus {
            limits.cpuset_cpus = Some(cpu_list(c)?);
        }

        let env = container_env(&cfg.env, &spec.env, &hostname);
        let root = self.container_dir(&id).join("root");
        let dataset = self.dataset.as_ref().map(|d| format!("{d}/{id}"));
        let cg = cgroup_path(parent.as_deref(), &id);

        Ok(Record {
            id,
            name: spec.name.clone(),
            image: spec.image.clone(),
            created: state::now(),
            labels: spec.labels.clone(),
            annotations: spec.annotations.clone(),
            standalone: parent.is_none(),
            parent,
            netns,
            cgroup: Some(cg),
            root,
            dataset,
            argv,
            env,
            user: spec
                .user
                .clone()
                .filter(|u| !u.is_empty())
                .unwrap_or_else(|| cfg.user.clone()),
            work_dir: spec
                .work_dir
                .clone()
                .filter(|w| !w.is_empty())
                .or_else(|| Some(cfg.working_dir.clone()).filter(|w| !w.is_empty()))
                .unwrap_or_else(|| "/".to_owned()),
            hostname,
            mounts,
            params,
            stop_signal: state::signal(&cfg.stop_signal).unwrap_or(libc::SIGTERM),
            stop_timeout: spec.stop_timeout.unwrap_or(10),
            limits,
            oci_runtime: self.oci_runtime.clone(),
            crun_root: self.crun_root.clone(),
        })
    }

    /// Mounts the ZFS dataset (if any), safely ensures bind-mount target paths
    /// exist inside `rec.root`, and writes `bundle/config.json`.
    fn prepare_bundle(&self, rec: &Record, opts: &BundleOpts) -> Result<PathBuf> {
        if let Some(ds) = &rec.dataset {
            self.sys.zfs_mount(ds).map_err(internal)?;
        }
        for m in &rec.mounts {
            let file = std::fs::metadata(&m.source)
                .map_err(|e| internal(format!("{}: {e}", m.source)))?
                .is_file();
            target(&rec.root, &m.destination, file)?;
        }
        let spec = oci::build_spec(rec, opts).map_err(|e| api(400, e))?;
        let bundle_dir = self.container_dir(&rec.id).join(BUNDLE);
        oci::write_bundle(&bundle_dir, &spec).map_err(internal)?;
        Ok(bundle_dir)
    }

    async fn supervise(
        &self,
        rec: &Record,
        slot: &mut Option<tokio::process::Child>,
    ) -> Result<()> {
        use tokio::io::AsyncBufReadExt;
        let dir = self.container_dir(&rec.id);
        let shim_log = std::fs::File::create(dir.join(SHIM_LOG)).map_err(internal)?;
        let mut cmd = self.shim_command(&["supervise".as_ref(), dir.as_os_str()]);
        cmd.stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::piped())
            .stderr(shim_log);
        cmd.process_group(0);
        let child = slot.insert(
            cmd.spawn()
                .map_err(|e| internal(format!("starting the supervisor: {e}")))?,
        );
        let stdout = child.stdout.take().expect("piped");
        let mut line = String::new();
        let read = tokio::time::timeout(
            SUPERVISOR_ANSWERS,
            tokio::io::BufReader::new(stdout).read_line(&mut line),
        )
        .await;
        if read.is_err() {
            return Err(api(
                500,
                format!("starting {}: the supervisor did not answer", rec.name),
            ));
        }
        let mut child = slot.take().expect("put there");
        tokio::spawn(async move {
            let _ = child.wait().await;
        });
        let line = line.trim();
        if let Some(pid) = line.strip_prefix("ok ") {
            tracing::debug!(container = %rec.name, pid, "started");
            return Ok(());
        }
        let why = match line.strip_prefix("err ") {
            Some(why) => why.to_owned(),
            None => {
                let log = std::fs::read_to_string(dir.join(SHIM_LOG)).unwrap_or_default();
                format!("the supervisor ended: {}", log.trim())
            }
        };
        Err(api(500, format!("starting {}: {why}", rec.name)))
    }

    async fn remover(&self, rec: &Record) -> Result<Option<std::fs::File>> {
        let dir = self.container_dir(&rec.id);
        let deadline = tokio::time::Instant::now() + REMOVE_ENDS;
        loop {
            let held = match std::fs::File::open(&dir) {
                Ok(held) => held,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
                Err(e) => return Err(internal(e)),
            };
            match held.try_lock() {
                Ok(()) => return Ok(Some(held)),
                Err(std::fs::TryLockError::WouldBlock) => {}
                Err(std::fs::TryLockError::Error(e)) => return Err(internal(e)),
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(api(409, format!("container {} is being removed", rec.id)));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn begin_run(&self, rec: &Record) -> Result<Starting> {
        let starting = Starting::mark(self, rec)?;
        let dir = self.container_dir(&rec.id);
        state::remove(&dir, RUN).map_err(internal)?;
        state::remove(&dir, EXIT).map_err(internal)?;
        state::remove(&dir, PID_FILE).map_err(internal)?;
        if !rec.is_pod() {
            oci_delete_sync(rec);
        }
        Ok(starting)
    }

    async fn start_over(&self, rec: &Record) -> Result<()> {
        let dir = self.container_dir(&rec.id);
        let deadline = tokio::time::Instant::now() + START_ENDS;
        loop {
            let mark = state::read::<state::Starting>(&dir, STARTING).map_err(internal)?;
            if mark.is_none_or(|m| !self.boot.is(m.boot, &m.boot_id) || !alive(m.pid))
                || matches!(self.status(rec)?, Status::Running(_))
            {
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                return Err(api(409, format!("container {} is still starting", rec.id)));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn wait_over(&self, rec: &Record, within: Duration) -> Result<bool> {
        let deadline = tokio::time::Instant::now() + within;
        loop {
            if !matches!(self.status(rec)?, Status::Running(_)) {
                return Ok(true);
            }
            if tokio::time::Instant::now() >= deadline {
                return Ok(false);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn inspect_record(&self, rec: &Record) -> Result<ContainerInspect> {
        let s = self.status(rec)?;
        let (pid, exit_code, oom_killed, started, finished) = match &s {
            Status::Running(r) => (r.pid, 0, false, r.started, 0),
            Status::Exited(e) => (0, e.code, e.oom_killed, 0, e.finished),
            Status::Created => (0, 0, false, 0, 0),
        };
        Ok(ContainerInspect {
            id: rec.id.clone(),
            name: rec.name.clone(),
            state: ContainerState {
                status: s.name().to_owned(),
                running: matches!(s, Status::Running(_)),
                pid: pid.into(),
                jid: 0,
                exit_code,
                oom_killed,
                started_at: started.to_string(),
                finished_at: finished.to_string(),
                cgroup: rec.cgroup.clone(),
            },
            config: ContainerConfig {
                labels: rec.labels.clone(),
                annotations: rec.annotations.clone(),
            },
        })
    }

    fn write_exec_process(
        &self,
        rec: &Record,
        cmd: &[String],
        terminal: bool,
    ) -> Result<(tempfile::TempDir, PathBuf)> {
        let process = oci::build_exec_process(rec, cmd, terminal).map_err(|e| api(400, e))?;
        let tmp = tempfile::Builder::new()
            .prefix("legion-exec-")
            .tempdir()
            .map_err(internal)?;
        state::private(tmp.path()).map_err(internal)?;
        state::write(tmp.path(), "process.json", &process).map_err(internal)?;
        let path = tmp.path().join("process.json");
        Ok((tmp, path))
    }

    async fn exec_with(
        &self,
        id: &str,
        cmd: &[String],
        input: Option<&[u8]>,
    ) -> Result<ExecOutput> {
        let (rec, _) = self.running_member(id)?;
        let (_tmp, proc_path) = self.write_exec_process(&rec, cmd, false)?;
        let mut command = self.oci_command(&rec);
        command
            .arg("exec")
            .arg("--process")
            .arg(&proc_path)
            .arg(&rec.id)
            .stdin(if input.is_some() {
                std::process::Stdio::piped()
            } else {
                std::process::Stdio::null()
            })
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .process_group(0)
            .kill_on_drop(true);
        let mut child = command.spawn().map_err(internal)?;
        let group = KillGroup(child.id());
        let feed = match (input, child.stdin.take()) {
            (Some(bytes), Some(mut pipe)) => {
                let bytes = bytes.to_vec();
                Some(tokio::spawn(async move {
                    use tokio::io::AsyncWriteExt;
                    let _ = pipe.write_all(&bytes).await;
                }))
            }
            _ => None,
        };
        let (mut stdout, mut stderr) = (child.stdout.take(), child.stderr.take());
        let (out, err) = tokio::try_join!(
            async {
                match &mut stdout {
                    Some(s) => read_capped(s, EXEC_OUTPUT).await,
                    None => Ok(Vec::new()),
                }
            },
            async {
                match &mut stderr {
                    Some(s) => read_capped(s, EXEC_OUTPUT).await,
                    None => Ok(Vec::new()),
                }
            },
        )
        .map_err(internal)?;
        if let Some(f) = feed {
            f.abort();
        }
        let status = child.wait().await;
        group.disarm();
        Ok(ExecOutput {
            exit_code: exit_code(status.map_err(internal)?),
            stdout: out,
            stderr: err,
        })
    }
}

impl legion_runtime::Runtime for CrunRuntime {
    async fn image_usable(&self, reference: &str, user: &str) -> Result<bool> {
        let mut used = self.used.lock().await;
        let usable = self
            .images
            .usable(reference, user)
            .map_err(image_error)?
            .is_some();
        if usable {
            mark_used(&mut used, reference);
        }
        Ok(usable)
    }

    async fn image_digest(&self, reference: &str) -> Result<Option<String>> {
        Ok(self
            .images
            .get(reference)
            .map_err(image_error)?
            .map(|i| i.digest))
    }

    async fn image_os(&self, reference: &str) -> Result<Option<String>> {
        Ok(self
            .images
            .get(reference)
            .map_err(image_error)?
            .map(|i| i.config.os))
    }

    async fn pull(&self, reference: &str, user: &str, logins: &[Login]) -> Result<()> {
        let pull_error = |message: String| Error::Pull {
            image: reference.to_owned(),
            message,
        };
        let registry = Reference::parse(reference)
            .map_err(|e| pull_error(e.to_string()))?
            .registry;
        let creds = Credentials::for_registry(logins, &registry);
        mark_used(&mut *self.used.lock().await, reference);
        let pulled = self.images.pull(reference, creds.as_ref(), user).await;
        mark_used(&mut *self.used.lock().await, reference);
        pulled.map(drop).map_err(|e| match e {
            legion_image::Error::Platform(message) => Error::Platform {
                image: reference.to_owned(),
                message,
            },
            e => Error::Pull {
                image: reference.to_owned(),
                message: e.to_string(),
            },
        })
    }

    async fn create(&self, spec: &ContainerSpec) -> Result<String> {
        Ok(self.make(spec, false).await?.0)
    }

    async fn start(&self, id: &str) -> Result<()> {
        let rec = self.record(id)?;
        if matches!(self.status(&rec)?, Status::Running(_)) {
            return Ok(());
        }
        if let Some(parent) = &rec.parent {
            let pod = self.record(parent)?;
            if !matches!(self.status(&pod)?, Status::Running(_)) {
                return Err(api(409, format!("pod {parent} is not running")));
            }
        }
        let dir = self.container_dir(id);
        let _starting = self.begin_run(&rec)?;
        let mut undo = UndoStart {
            rt: self,
            rec: &rec,
            netns_created: false,
            supervisor: None,
            armed: true,
        };
        if rec.is_pod() {
            self.sys.netns_create(&rec.id).map_err(internal)?;
            undo.netns_created = true;
            let run = Run {
                shim: 0,
                pid: 0,
                started: state::now(),
                boot: self.boot.time,
                boot_id: self.boot.id.clone(),
            };
            state::write(&dir, RUN, &run).map_err(internal)?;
        } else {
            self.prepare_bundle(&rec, &BundleOpts::default())?;
            self.supervise(&rec, &mut undo.supervisor).await?;
        }
        undo.armed = false;
        Ok(())
    }

    async fn stop(&self, id: &str, timeout: Duration) -> Result<()> {
        let rec = self.record(id)?;
        self.start_over(&rec).await?;
        let Status::Running(run) = self.status(&rec)? else {
            let _ = std::fs::remove_file(self.container_dir(id).join(PAUSED));
            return Ok(());
        };
        if self.container_dir(id).join(PAUSED).exists() {
            if let Err(e) = self.oci_run_status(&rec, &["resume", &rec.id]).await {
                tracing::warn!("resuming {id} to stop it: {e}");
            }
            let _ = std::fs::remove_file(self.container_dir(id).join(PAUSED));
        }
        if rec.is_pod() {
            return match self.sys.netns_delete(&rec.id) {
                Ok(()) | Err(legion_sys::Error::NotFound(_)) => Ok(()),
                Err(e) => Err(internal(e)),
            };
        }
        if alive(run.shim) {
            if run.shim == run.pid {
                let _ = self
                    .oci_run_status(&rec, &["kill", &rec.id, &rec.stop_signal.to_string()])
                    .await;
            } else {
                // SAFETY: signalling our supervisor process.
                unsafe { libc::kill(run.shim as libc::pid_t, libc::SIGTERM) };
            }
        }
        if self.wait_over(&rec, timeout).await? {
            return Ok(());
        }
        let _ = self.oci_run_status(&rec, &["kill", &rec.id, "9"]).await;
        let _ = self
            .oci_run_status(&rec, &["delete", "--force", &rec.id])
            .await;
        self.wait_over(&rec, Duration::from_secs(10)).await?;
        if state::read::<Exit>(&self.container_dir(id), EXIT)
            .map_err(internal)?
            .is_none()
        {
            state::write_exit(
                &self.container_dir(id),
                &Exit {
                    code: 137,
                    finished: state::now(),
                    oom_killed: false,
                    error: None,
                },
            )
            .map_err(internal)?;
        }
        Ok(())
    }

    async fn pause(&self, id: &str) -> Result<()> {
        let (rec, _) = self.running_member(id)?;
        std::fs::write(self.container_dir(id).join(PAUSED), b"").map_err(internal)?;
        if let Err(e) = self.oci_run_status(&rec, &["pause", &rec.id]).await {
            let _ = std::fs::remove_file(self.container_dir(id).join(PAUSED));
            return Err(e);
        }
        Ok(())
    }

    async fn resume(&self, id: &str) -> Result<()> {
        if !self.container_dir(id).join(PAUSED).exists() {
            return Ok(());
        }
        let (rec, _) = self.running_member(id)?;
        self.oci_run_status(&rec, &["resume", &rec.id]).await?;
        let _ = std::fs::remove_file(self.container_dir(id).join(PAUSED));
        Ok(())
    }

    async fn remove(&self, id: &str) -> Result<()> {
        let rec = self.record(id)?;
        while self.creating.lock().unwrap().contains(&rec.name) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let Some(_remover) = self.remover(&rec).await? else {
            return Ok(());
        };
        self.stop(id, Duration::ZERO).await?;
        if rec.is_pod() {
            match self.sys.netns_delete(&rec.id) {
                Ok(()) | Err(legion_sys::Error::NotFound(_)) => {}
                Err(e) => return Err(internal(e)),
            }
        } else {
            if let Some(run) = Files::read(&self.dir, &rec)?.run
                && self.boot.is(run.boot, &run.boot_id)
            {
                let deadline = tokio::time::Instant::now() + SUPERVISOR_GONE;
                while alive(run.shim) && tokio::time::Instant::now() < deadline {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            oci_delete_sync(&rec);
            if let Some(cg) = &rec.cgroup {
                let _ = self.sys.cgroup_remove(cg);
            }
            if rec.dataset.is_some() {
                let _ = self.sys.unmount(&rec.root.to_string_lossy());
            }
            self.images
                .cleanup_rootfs(&rec.root, rec.dataset.as_deref())
                .map_err(|e| internal(format!("removing {}: {e}", rec.root.display())))?;
        }
        std::fs::remove_dir_all(self.container_dir(id)).map_err(internal)?;
        Ok(())
    }

    async fn inspect(&self, id: &str) -> Result<ContainerInspect> {
        let rec = self.record(id)?;
        self.inspect_record(&rec)
    }

    async fn wait(&self, id: &str) -> Result<i32> {
        loop {
            let rec = self.record(id)?;
            match self.status(&rec)? {
                Status::Exited(e) => return Ok(e.code),
                _ => tokio::time::sleep(Duration::from_millis(100)).await,
            }
        }
    }

    async fn exec(&self, id: &str, cmd: &[String]) -> Result<ExecOutput> {
        self.exec_with(id, cmd, None).await
    }

    async fn exec_input(&self, id: &str, cmd: &[String], input: &[u8]) -> Result<ExecOutput> {
        self.exec_with(id, cmd, Some(input)).await
    }

    async fn set_input(&self, id: &str, input: &[u8]) -> Result<()> {
        self.record(id)?;
        let path = self.container_dir(id).join(state::STDIN);
        let mut f = std::fs::OpenOptions::new();
        f.write(true).create(true).truncate(true);
        std::os::unix::fs::OpenOptionsExt::mode(&mut f, 0o600);
        std::io::Write::write_all(&mut f.open(&path).map_err(internal)?, input).map_err(internal)
    }

    async fn exec_attach(
        &self,
        id: &str,
        cmd: &[String],
        stdin: bool,
        tty: bool,
    ) -> Result<Attached> {
        let (rec, _) = self.running_member(id)?;
        let (tmp, proc_path) = self.write_exec_process(&rec, cmd, tty)?;
        let exec_id = new_id();
        let (code_tx, code_rx) = watch::channel(None);
        let (signal, signals) = mpsc::unbounded_channel();

        if tty {
            let sock_path = tmp.path().join("console.sock");
            let listener = UnixListener::bind(&sock_path).map_err(internal)?;
            let mut command = self.oci_command(&rec);
            command
                .arg("exec")
                .arg("--process")
                .arg(&proc_path)
                .arg("--console-socket")
                .arg(&sock_path)
                .arg(&rec.id)
                .stdin(std::process::Stdio::null())
                .stdout(std::process::Stdio::null())
                .stderr(std::process::Stdio::piped())
                .process_group(0);
            let mut child = command.spawn().map_err(internal)?;
            let master_fd = tokio::select! {
                res = tokio::time::timeout(Duration::from_secs(10), accept_console_fd(listener)) => {
                    match res {
                        Ok(Ok(fd)) => fd,
                        Ok(Err(e)) => {
                            let _ = child.kill().await;
                            return Err(internal(format!("receiving terminal from {}: {e}", rec.oci_runtime.display())));
                        }
                        Err(_) => {
                            let _ = child.kill().await;
                            return Err(api(500, "timed out waiting for container terminal"));
                        }
                    }
                }
                status = child.wait() => {
                    let mut err_buf = String::new();
                    if let Some(mut se) = child.stderr.take() {
                        let _ = se.read_to_string(&mut err_buf).await;
                    }
                    let msg = err_buf.trim();
                    return Err(api(
                        500,
                        if msg.is_empty() {
                            format!("exec exited before opening terminal ({:?})", status)
                        } else {
                            msg.to_owned()
                        },
                    ));
                }
            };
            let group = child.id();
            reap(
                child,
                code_tx,
                signals,
                self.execs.clone(),
                exec_id.clone(),
                Some(tmp),
            );
            let master = Pty::new(master_fd).map_err(internal)?;
            let reader = PtyReader(master.clone());
            let writer = PtyWriter(master.clone());
            self.execs.lock().expect("execs").insert(
                exec_id.clone(),
                Session {
                    code: code_rx,
                    group,
                    signal,
                    master: Some(master),
                },
            );
            let output = tokio_util_read(reader)
                .map(|r| {
                    r.map(|data| Chunk {
                        stream: Output::Stdout,
                        data,
                        at: None,
                    })
                    .map_err(Error::Io)
                })
                .boxed();
            return Ok(Attached {
                id: exec_id,
                output,
                stdin: stdin.then(|| {
                    Box::pin(writer) as std::pin::Pin<Box<dyn tokio::io::AsyncWrite + Send>>
                }),
            });
        }

        let mut command = self.oci_command(&rec);
        command
            .arg("exec")
            .arg("--process")
            .arg(&proc_path)
            .arg(&rec.id)
            .stdin(if stdin {
                std::process::Stdio::piped()
            } else {
                std::process::Stdio::null()
            })
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .process_group(0);
        let mut child = command.spawn().map_err(internal)?;
        let out = child.stdout.take().expect("piped");
        let err = child.stderr.take().expect("piped");
        let input = child.stdin.take();
        let group = child.id();
        reap(
            child,
            code_tx,
            signals,
            self.execs.clone(),
            exec_id.clone(),
            Some(tmp),
        );
        self.execs.lock().expect("execs").insert(
            exec_id.clone(),
            Session {
                code: code_rx,
                group,
                signal,
                master: None,
            },
        );
        let tag = |s: Output| {
            move |r: std::io::Result<Bytes>| {
                r.map(|data| Chunk {
                    stream: s,
                    data,
                    at: None,
                })
                .map_err(Error::Io)
            }
        };
        let output = futures::stream::select(
            tokio_util_read(out).map(tag(Output::Stdout)),
            tokio_util_read(err).map(tag(Output::Stderr)),
        )
        .boxed();
        Ok(Attached {
            id: exec_id,
            output,
            stdin: input
                .map(|i| Box::pin(i) as std::pin::Pin<Box<dyn tokio::io::AsyncWrite + Send>>),
        })
    }

    async fn exec_resize(&self, exec_id: &str, width: u16, height: u16) -> Result<()> {
        let master = self
            .execs
            .lock()
            .expect("execs")
            .get(exec_id)
            .ok_or_else(|| api(404, format!("no exec session {exec_id}")))?
            .master
            .clone();
        if let Some(m) = master {
            let ws = libc::winsize {
                ws_row: height,
                ws_col: width,
                ws_xpixel: 0,
                ws_ypixel: 0,
            };
            // SAFETY: setting window size on a PTY master fd we hold.
            unsafe { libc::ioctl(m.raw(), libc::TIOCSWINSZ, &ws) };
        }
        Ok(())
    }

    async fn exec_exit_code(&self, exec_id: &str) -> Result<i32> {
        let mut code = self
            .execs
            .lock()
            .expect("execs")
            .get(exec_id)
            .ok_or_else(|| api(404, format!("no exec session {exec_id}")))?
            .code
            .clone();
        let got = tokio::time::timeout(Duration::from_secs(30), code.wait_for(Option::is_some))
            .await
            .map_err(|_| api(500, "the exec session did not end"))?
            .map_err(internal)?
            .expect("some");
        Ok(got)
    }

    async fn exec_release(&self, exec_id: &str) {
        let Some(session) = self.execs.lock().expect("execs").remove(exec_id) else {
            return;
        };
        let (group, signal, mut code) =
            (session.group, session.signal.clone(), session.code.clone());
        drop(session);
        let _ = signal.send(libc::SIGHUP);
        if let Some(pgid) = group.and_then(|p| libc::pid_t::try_from(p).ok()) {
            // SAFETY: signalling our exec child's process group.
            unsafe { libc::killpg(pgid, libc::SIGHUP) };
        }
        if code.borrow().is_some() {
            return;
        }
        tokio::spawn(async move {
            let deadline = tokio::time::Instant::now() + EXEC_HANGUP_GRACE;
            while tokio::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(250)).await;
                if code.borrow_and_update().is_some() {
                    return;
                }
            }
            let _ = signal.send(libc::SIGKILL);
            if let Some(pgid) = group.and_then(|p| libc::pid_t::try_from(p).ok()) {
                // SAFETY: signalling our exec child's process group.
                unsafe { libc::killpg(pgid, libc::SIGKILL) };
            }
        });
    }

    async fn logs(
        &self,
        id: &str,
        follow: bool,
        tail: Option<usize>,
    ) -> Result<BoxStream<'static, Result<Chunk>>> {
        let rec = self.record(id)?;
        let path = self.container_dir(id).join(LOG);
        let (first, offset, inode) = loop {
            let inode = log::inode(&path);
            let (first, offset) = log::read_all_at(&path, tail).map_err(internal)?;
            if log::inode(&path) == inode {
                break (first, offset, inode);
            }
        };
        let initial = futures::stream::iter(first.into_iter().map(Ok));
        if !follow {
            return Ok(initial.boxed());
        }
        let sys = self.sys.clone();
        let dir = self.dir.clone();
        let boot = self.boot.clone();
        let start = (path, offset, inode, false);
        let more = futures::stream::unfold(start, move |(path, offset, inode, last)| {
            let (sys, dir, rec, boot) = (sys.clone(), dir.clone(), rec.clone(), boot.clone());
            async move {
                if last {
                    return None;
                }
                loop {
                    let (sys, dir, rec, boot) =
                        (sys.clone(), dir.clone(), rec.clone(), boot.clone());
                    let over = blocking(move || {
                        Files::read(&dir, &rec)
                            .and_then(|f| status(&dir, &rec, f, &boot, &netns_names(&*sys)?))
                    })
                    .await
                    .map_or(true, |s| matches!(s, Status::Exited(_)));
                    let (chunks, at, inode) = match log::read_since(&path, offset, inode) {
                        Ok(r) => r,
                        Err(e) => {
                            return Some((vec![Err(Error::Io(e))], (path, offset, inode, true)));
                        }
                    };
                    if !chunks.is_empty() || over {
                        let chunks = chunks.into_iter().map(Ok).collect();
                        return Some((chunks, (path, at, inode, over)));
                    }
                    tokio::time::sleep(TICK).await;
                }
            }
        })
        .flat_map(futures::stream::iter);
        Ok(initial.chain(more).boxed())
    }

    async fn list(&self, labels: &[(&str, &str)]) -> Result<Vec<ContainerSummary>> {
        let wanted: Vec<(String, String)> = labels
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        let mut read = Vec::new();
        for rec in records(&self.dir)? {
            if labelled(&rec.labels, &wanted) {
                let files = Files::read(&self.dir, &rec)?;
                read.push((rec, files));
            }
        }
        let ns = netns_names(&*self.sys)?;
        let mut out = Vec::new();
        for (rec, files) in read {
            let s = status(&self.dir, &rec, files, &self.boot, &ns)?;
            let (pid, exit_code) = match &s {
                Status::Running(r) => (r.pid, 0),
                Status::Exited(e) => (0, e.code),
                Status::Created => (0, 0),
            };
            out.push(ContainerSummary {
                id: rec.id.clone(),
                names: vec![rec.name.clone()],
                image: rec.image.clone(),
                labels: rec.labels.clone(),
                state: s.name().to_owned(),
                exit_code,
                exited: matches!(s, Status::Exited(_)),
                pid: pid.into(),
            });
        }
        Ok(out)
    }

    async fn events(&self, labels: &[(&str, &str)]) -> Result<BoxStream<'static, Result<Event>>> {
        let wanted: Vec<(String, String)> = labels
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        let rx = self.events.subscribe();
        let stream = futures::stream::unfold(rx, |mut rx| async move {
            loop {
                match rx.recv().await {
                    Ok(e) => return Some((Ok(e), rx)),
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        tracing::warn!("crun runtime: {n} events dropped");
                    }
                    Err(broadcast::error::RecvError::Closed) => return None,
                }
            }
        })
        .filter(move |e| {
            let keep = match e {
                Ok(e) => labelled(&e.actor.attributes, &wanted),
                Err(_) => true,
            };
            futures::future::ready(keep)
        });
        Ok(stream.boxed())
    }

    async fn cached_images(&self) -> Result<Vec<legion_runtime::CachedImage>> {
        let images = self.images.images().map_err(image_error)?;
        let mut out = Vec::new();
        for img in images {
            let refs = if img.references.is_empty() {
                vec!["<none>".to_owned()]
            } else {
                img.references
            };
            for r in refs {
                out.push(legion_runtime::CachedImage {
                    reference: r,
                    digest: img.digest.clone(),
                    os: img.config.os.clone(),
                    arch: img.config.architecture.clone(),
                    layers: img.layers.len() as u32,
                });
            }
        }
        Ok(out)
    }

    async fn remove_image(&self, reference: &str) -> Result<bool> {
        self.images.remove(reference).await.map_err(image_error)
    }

    async fn root(&self, id: &str) -> Result<Option<PathBuf>> {
        let rec = self.record(id)?;
        Ok((!rec.is_pod()).then_some(rec.root))
    }

    async fn image_packages(&self, query: &str) -> Result<Option<Vec<(String, String)>>> {
        let Some(img) = self.images.find(query).map_err(image_error)? else {
            return Ok(None);
        };
        if img.layers.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let images = self.images.clone();
        let pkgs = tokio::task::spawn_blocking(move || {
            images.with_files(&img, |root| {
                legion_image::packages::from_root(root).map_err(legion_image::Error::Io)
            })
        })
        .await
        .map_err(internal)?
        .map_err(image_error)?;
        Ok(Some(
            pkgs.unwrap_or_default()
                .into_iter()
                .map(|p| (p.name, p.version))
                .collect(),
        ))
    }

    async fn image_details(&self, query: &str) -> Result<Option<legion_runtime::ImageDetails>> {
        let Some(img) = self.images.find(query).map_err(image_error)? else {
            return Ok(None);
        };
        let config = serde_json::to_string(&img.config)
            .map_err(|e| Error::Failed(format!("{query}: its config: {e}")))?;
        Ok(Some(legion_runtime::ImageDetails {
            config,
            layer_sizes: img.layer_descriptors.iter().map(|d| d.size).collect(),
        }))
    }

    async fn prune_images(&self) -> Result<u64> {
        self.images
            .prune()
            .await
            .map(|gone| gone.len() as u64)
            .map_err(image_error)
    }

    async fn push_image(&self, query: &str, target: &str, logins: &[Login]) -> Result<String> {
        let dest = Reference::parse(target).map_err(image_error)?;
        let creds = Credentials::for_registry(logins, &dest.registry);
        self.images
            .push(query, &dest, creds.as_ref())
            .await
            .map_err(image_error)
    }

    async fn export_image(
        &self,
        query: &str,
        name: Option<&str>,
        out: &Path,
    ) -> Result<legion_runtime::CachedImage> {
        let img = self
            .images
            .export(query, out, name)
            .await
            .map_err(image_error)?;
        Ok(legion_runtime::CachedImage {
            reference: img
                .references
                .first()
                .cloned()
                .unwrap_or_else(|| query.to_owned()),
            digest: img.digest,
            os: img.config.os,
            arch: img.config.architecture,
            layers: img.layers.len() as u32,
        })
    }

    async fn load_image(
        &self,
        archive: &Path,
        reference: Option<&str>,
    ) -> Result<legion_runtime::CachedImage> {
        let img = self
            .images
            .load(archive, reference)
            .await
            .map_err(image_error)?;
        Ok(legion_runtime::CachedImage {
            reference: img.references.first().cloned().unwrap_or_default(),
            digest: img.digest,
            os: img.config.os,
            arch: img.config.architecture,
            layers: img.layers.len() as u32,
        })
    }
}

fn tokio_util_read<R>(reader: R) -> impl futures::Stream<Item = std::io::Result<Bytes>> + Send
where
    R: tokio::io::AsyncRead + Send + Unpin + 'static,
{
    futures::stream::unfold(Some(reader), |reader| async move {
        let mut reader = reader?;
        let mut buf = vec![0u8; 16 << 10];
        match reader.read(&mut buf).await {
            Ok(0) => None,
            Ok(n) => {
                buf.truncate(n);
                Some((Ok(Bytes::from(buf)), Some(reader)))
            }
            Err(e) if e.raw_os_error() == Some(libc::EIO) => None,
            Err(e) => Some((Err(e), None)),
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cpu_list_validates_ranges_and_rejects_junk() {
        assert_eq!(cpu_list("0-3,6").unwrap(), "0-3,6");
        assert_eq!(cpu_list("0").unwrap(), "0");
        assert!(cpu_list("").is_err());
        assert!(cpu_list("0-").is_err());
        assert!(cpu_list("a-b").is_err());
        assert!(cpu_list("0-1-2").is_err());
    }

    #[test]
    fn target_refuses_symlinks_and_parent_traversal() {
        let t = tempfile::tempdir().unwrap();
        let root = t.path();
        assert!(target(root, "/etc/../passwd", true).is_err());
        std::os::unix::fs::symlink("/etc", root.join("link")).unwrap();
        assert!(target(root, "/link/sub", false).is_err());
        let made = target(root, "/var/lib/app/data", false).unwrap();
        assert!(made.is_dir());
        let file = target(root, "/etc/app.conf", true).unwrap();
        assert!(file.is_file());
    }

    #[test]
    fn container_env_merges_spec_over_image_and_sets_hostname() {
        let image = vec!["A=1".into(), "B=2".into(), "HOSTNAME=old".into()];
        let spec = BTreeMap::from([("B".into(), "override".into()), ("C".into(), "3".into())]);
        let env = container_env(&image, &spec, "pod1");
        assert!(env.contains(&"A=1".to_owned()));
        assert!(env.contains(&"B=override".to_owned()));
        assert!(!env.contains(&"B=2".to_owned()));
        assert!(env.contains(&"C=3".to_owned()));
        assert!(env.contains(&"HOSTNAME=pod1".to_owned()));
        assert!(!env.contains(&"HOSTNAME=old".to_owned()));
    }
}
