//! The container supervisor (`legion crun-shim`), one per running container.
//!
//! `supervise <dir>` spawns `<oci_runtime> --root <crun_root> run --bundle
//! <dir>/bundle --pid-file <dir>/pid <id>`, answers the runtime on stdout with
//! `ok <pid>` or `err <why>`, and streams the container's stdout/stderr to the
//! rotating container log. When the container exits it checks cgroups v2 for
//! OOM kills, cleans up the OCI runtime state (`delete --force`), and writes
//! `exit.json`. `SIGTERM` asks it to send the container's stop signal via
//! `<oci_runtime> kill`.

use std::io::Write;
use std::os::fd::{AsRawFd, OwnedFd};
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Command, ExitStatus, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use legion_runtime::Output;

use crate::log::Writer;
use crate::state::{self, BUNDLE, Exit, LOG, PID_FILE, RECORD, RUN, Record, Run, STDIN};

/// Maximum size per rotating container log file (two files are kept: current + `.1`).
const LOG_MAX: u64 = 8 << 20;

static STOP: AtomicBool = AtomicBool::new(false);

extern "C" fn on_term(_: libc::c_int) {
    STOP.store(true, Ordering::Relaxed);
}

pub fn main(args: &[String]) -> i32 {
    match args {
        [cmd, dir] if cmd == "supervise" => supervise(Path::new(dir)),
        _ => usage(),
    }
}

fn usage() -> i32 {
    eprintln!("usage: crun-shim supervise <dir>");
    2
}

fn answer(line: &str) {
    let mut out = std::io::stdout();
    let _ = writeln!(out, "{line}");
    let _ = out.flush();
}

/// What a supervisor does about its container's lease
/// (`legion_runtime::fence`), polled periodically: when the lease expires,
/// sends the container's stop signal, then after `stop_timeout` kills it.
pub(crate) struct Fence {
    lease: std::path::PathBuf,
    stop_timeout: Duration,
    checked: Option<Instant>,
    stopped: Option<Instant>,
    killed: bool,
}

/// Action returned by [`Fence::step`].
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FenceStep {
    Nothing,
    /// Send the container's stop signal.
    Stop,
    /// Kill it: its stop timeout has passed.
    Kill,
}

impl Fence {
    /// Returns a fence for a container whose annotations name a lease; `None`
    /// for one that may continue running while partitioned.
    pub(crate) fn of(
        annotations: &std::collections::BTreeMap<String, String>,
        stop_timeout_secs: u64,
    ) -> Option<Fence> {
        let lease = annotations.get(legion_runtime::fence::ANNOTATION_FENCE)?;
        Some(Fence {
            lease: lease.into(),
            stop_timeout: Duration::from_secs(stop_timeout_secs.max(1)),
            checked: None,
            stopped: None,
            killed: false,
        })
    }

    pub(crate) fn step(&mut self, now: Instant, now_ms: u64) -> FenceStep {
        if self.killed {
            return FenceStep::Nothing;
        }
        if let Some(at) = self.stopped {
            if now.duration_since(at) >= self.stop_timeout {
                self.killed = true;
                return FenceStep::Kill;
            }
            return FenceStep::Nothing;
        }
        if self
            .checked
            .is_some_and(|at| now.duration_since(at) < Duration::from_secs(1))
        {
            return FenceStep::Nothing;
        }
        self.checked = Some(now);
        if legion_runtime::fence::expired(&self.lease, now_ms) {
            self.stopped = Some(now);
            return FenceStep::Stop;
        }
        FenceStep::Nothing
    }
}

/// Logged to a fenced container's stderr when stopped due to lease expiry.
const FENCED: &[u8] = b"legion: the managers have not answered this node for as long as they take to replace its pods; stopping, as this pod must not run twice (onPartition: stop)\n";

pub fn supervise(dir: &Path) -> i32 {
    let rec: Record = match state::read(dir, RECORD) {
        Ok(Some(r)) => r,
        Ok(None) => {
            answer("err no container record");
            return 1;
        }
        Err(e) => {
            answer(&format!("err reading the container record: {e}"));
            return 1;
        }
    };
    match run(dir, &rec) {
        Ok(()) => 0,
        Err(why) => {
            let _ = state::write_exit(
                dir,
                &Exit {
                    code: 127,
                    finished: state::now(),
                    oom_killed: false,
                    error: Some(why.clone()),
                },
            );
            answer(&format!("err {why}"));
            1
        }
    }
}

fn exit_code(status: ExitStatus) -> i32 {
    status
        .code()
        .or_else(|| status.signal().map(|s| 128 + s))
        .unwrap_or(255)
}

fn read_pid_file(path: &Path) -> Option<u32> {
    let s = std::fs::read_to_string(path).ok()?;
    let pid = s.trim().parse::<u32>().ok()?;
    (pid > 0).then_some(pid)
}

fn oci_kill(rec: &Record, signal: i32) {
    let _ = Command::new(&rec.oci_runtime)
        .arg("--root")
        .arg(&rec.crun_root)
        .args(["kill", &rec.id, &signal.to_string()])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

fn oci_delete(rec: &Record) {
    let _ = Command::new(&rec.oci_runtime)
        .arg("--root")
        .arg(&rec.crun_root)
        .args(["delete", "--force", &rec.id])
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}

fn check_oom_killed(rec: &Record) -> bool {
    let Some(cg) = rec.cgroup.as_deref() else {
        return false;
    };
    legion_sys::cgroup::read_usage(Path::new(legion_sys::cgroup::DEFAULT_ROOT), cg)
        .map(|u| u.oom_kill > 0)
        .unwrap_or(false)
}

fn poll_pipes(
    open: &mut [Option<OwnedFd>; 2],
    log: &mut Writer,
    buf: &mut [u8],
    timeout_ms: libc::c_int,
    mut err_capture: Option<&mut Vec<u8>>,
) {
    let mut fds: Vec<libc::pollfd> = open
        .iter()
        .flatten()
        .map(|fd| libc::pollfd {
            fd: fd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        })
        .collect();
    if fds.is_empty() {
        if timeout_ms > 0 {
            std::thread::sleep(Duration::from_millis(timeout_ms as u64));
        }
        return;
    }
    // SAFETY: `fds` is a valid contiguous slice of `pollfd`.
    let ready = unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as _, timeout_ms) };
    if ready <= 0 {
        return;
    }
    for p in &fds {
        if p.revents == 0 {
            continue;
        }
        let is_stdout = open[0].as_ref().is_some_and(|f| f.as_raw_fd() == p.fd);
        let stream = if is_stdout {
            Output::Stdout
        } else {
            Output::Stderr
        };
        // SAFETY: reading into `buf` up to its length.
        let n = unsafe { libc::read(p.fd, buf.as_mut_ptr().cast(), buf.len()) };
        if n > 0 {
            let chunk = &buf[..n as usize];
            let _ = log.write(stream, chunk);
            if stream == Output::Stderr
                && let Some(cap) = err_capture.as_deref_mut()
                && cap.len() < 4096
            {
                let room = 4096 - cap.len();
                cap.extend_from_slice(&chunk[..chunk.len().min(room)]);
            }
        } else if n == 0
            || std::io::Error::last_os_error().kind() != std::io::ErrorKind::Interrupted
        {
            let i = usize::from(stream == Output::Stderr);
            open[i] = None;
        }
    }
}

fn run(dir: &Path, rec: &Record) -> Result<(), String> {
    let mut log = Writer::open(&dir.join(LOG), LOG_MAX).map_err(|e| format!("the log: {e}"))?;
    STOP.store(false, Ordering::Relaxed);
    // SAFETY: installing signal handlers; `on_term` only stores to an atomic.
    unsafe {
        libc::signal(libc::SIGINT, libc::SIG_IGN);
        libc::signal(libc::SIGHUP, libc::SIG_IGN);
        libc::signal(libc::SIGPIPE, libc::SIG_IGN);
        libc::signal(libc::SIGTERM, on_term as *const () as libc::sighandler_t);
    }

    let pid_file = dir.join(PID_FILE);
    let _ = std::fs::remove_file(&pid_file);
    let bundle_dir = dir.join(BUNDLE);
    let stdin = match std::fs::File::open(dir.join(STDIN)) {
        Ok(f) => Stdio::from(f),
        Err(_) => Stdio::null(),
    };

    let mut child = Command::new(&rec.oci_runtime)
        .arg("--root")
        .arg(&rec.crun_root)
        .arg("run")
        .arg("--bundle")
        .arg(&bundle_dir)
        .arg("--pid-file")
        .arg(&pid_file)
        .arg(&rec.id)
        .stdin(stdin)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| format!("spawning {}: {e}", rec.oci_runtime.display()))?;

    let mut open: [Option<OwnedFd>; 2] = [
        child.stdout.take().map(OwnedFd::from),
        child.stderr.take().map(OwnedFd::from),
    ];
    let mut buf = vec![0u8; 64 << 10];
    let mut start_err = Vec::new();
    let mut ended: Option<(i32, Instant)> = None;

    // Wait for the OCI runtime to create the container and write `--pid-file`,
    // or exit early if startup failed. A very short-lived container may write
    // `--pid-file` and exit before our next poll; if both happen, treat it as
    // started-then-exited so its output and exit code are recorded cleanly.
    let container_pid = loop {
        poll_pipes(&mut open, &mut log, &mut buf, 20, Some(&mut start_err));
        if let Some(pid) = read_pid_file(&pid_file) {
            break pid;
        }
        match child.try_wait() {
            Ok(Some(status)) => {
                let drain_until = Instant::now() + Duration::from_millis(200);
                while open.iter().any(Option::is_some) && Instant::now() < drain_until {
                    poll_pipes(&mut open, &mut log, &mut buf, 20, Some(&mut start_err));
                }
                if let Some(pid) = read_pid_file(&pid_file) {
                    ended = Some((exit_code(status), Instant::now()));
                    break pid;
                }
                let msg = String::from_utf8_lossy(&start_err).trim().to_owned();
                let why = if msg.is_empty() {
                    format!(
                        "{} exited with status {}",
                        rec.oci_runtime.display(),
                        exit_code(status)
                    )
                } else {
                    msg
                };
                oci_delete(rec);
                return Err(why);
            }
            Ok(None) => {}
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                oci_delete(rec);
                return Err(format!("waiting for {}: {e}", rec.oci_runtime.display()));
            }
        }
    };

    let run = Run {
        shim: std::process::id(),
        pid: container_pid,
        started: state::now(),
        boot: state::boot_time(),
        boot_id: state::boot_id(),
    };
    if let Err(e) = state::write(dir, RUN, &run) {
        oci_kill(rec, libc::SIGKILL);
        let _ = child.kill();
        let _ = child.wait();
        oci_delete(rec);
        return Err(format!("writing run.json: {e}"));
    }
    answer(&format!("ok {container_pid}"));
    // Detach stdout so the caller's pipe sees EOF if it keeps reading.
    if let Ok(null) = std::fs::OpenOptions::new().write(true).open("/dev/null") {
        // SAFETY: redirecting stdout to `/dev/null`.
        unsafe { libc::dup2(null.as_raw_fd(), 1) };
    }

    let mut fence = Fence::of(&rec.annotations, rec.stop_timeout);
    loop {
        if STOP.swap(false, Ordering::Relaxed) && ended.is_none() {
            oci_kill(rec, rec.stop_signal);
        }
        if ended.is_none()
            && let Some(f) = fence.as_mut()
        {
            match f.step(Instant::now(), legion_runtime::fence::monotonic_ms()) {
                FenceStep::Stop => {
                    let _ = log.write(Output::Stderr, FENCED);
                    oci_kill(rec, rec.stop_signal);
                }
                FenceStep::Kill => oci_kill(rec, libc::SIGKILL),
                FenceStep::Nothing => {}
            }
        }
        poll_pipes(&mut open, &mut log, &mut buf, 200, None);
        if ended.is_none()
            && let Ok(Some(status)) = child.try_wait()
        {
            ended = Some((exit_code(status), Instant::now()));
        }
        if let Some((code, at)) = ended
            && (open.iter().all(Option::is_none) || at.elapsed() > Duration::from_secs(5))
        {
            let _ = log.flush();
            let oom_killed = check_oom_killed(rec);
            oci_delete(rec);
            let _ = std::fs::remove_file(&pid_file);
            state::write_exit(
                dir,
                &Exit {
                    code,
                    finished: state::now(),
                    oom_killed,
                    error: None,
                },
            )
            .map_err(|e| format!("writing exit.json: {e}"))?;
            return Ok(());
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn a_fenced_container_stops_once_its_lease_runs_out_then_is_killed() {
        let dir = tempfile::tempdir().unwrap();
        let lease = dir.path().join("lease");
        let annotations = BTreeMap::from([(
            legion_runtime::fence::ANNOTATION_FENCE.to_owned(),
            lease.display().to_string(),
        )]);
        assert!(Fence::of(&Default::default(), 10).is_none(), "not fenced");
        let mut f = Fence::of(&annotations, 3).unwrap();
        let t0 = Instant::now();
        // No lease yet: nothing.
        assert_eq!(f.step(t0, 50_000), FenceStep::Nothing);
        legion_runtime::fence::renew(&lease, 10_000).unwrap();
        // Checked at most once a second.
        assert_eq!(
            f.step(t0 + Duration::from_millis(500), 20_000),
            FenceStep::Nothing
        );
        assert_eq!(
            f.step(t0 + Duration::from_secs(1), 9_000),
            FenceStep::Nothing
        );
        // Expired: stop, then kill after stop_timeout, then nothing.
        assert_eq!(f.step(t0 + Duration::from_secs(2), 10_001), FenceStep::Stop);
        assert_eq!(
            f.step(t0 + Duration::from_secs(4), 10_001),
            FenceStep::Nothing
        );
        assert_eq!(f.step(t0 + Duration::from_secs(5), 10_001), FenceStep::Kill);
        assert_eq!(
            f.step(t0 + Duration::from_secs(9), 10_001),
            FenceStep::Nothing
        );
    }

    #[test]
    fn read_pid_file_parses_positive_pids_only() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("pid");
        assert_eq!(read_pid_file(&p), None);
        std::fs::write(&p, "0\n").unwrap();
        assert_eq!(read_pid_file(&p), None);
        std::fs::write(&p, "not-a-pid").unwrap();
        assert_eq!(read_pid_file(&p), None);
        std::fs::write(&p, " 12345 \n").unwrap();
        assert_eq!(read_pid_file(&p), Some(12345));
    }
}
