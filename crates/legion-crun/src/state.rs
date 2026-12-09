//! Persistent per-container state under the runtime's state directory:
//! `record.json` (created at `create`), `starting.json` (present during start),
//! `run.json` (written by `crun-shim` once the container starts), `exit.json`
//! (written when it exits, including `oom_killed`), `bundle/config.json` (OCI
//! runtime spec), and `log` (rotating framed stdout/stderr log).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct Limits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_quota_us: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu_period_us: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pids_max: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub openfiles: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpuset_cpus: Option<String>,
}

impl From<&legion_runtime::ResourceLimits> for Limits {
    fn from(l: &legion_runtime::ResourceLimits) -> Self {
        Limits {
            memory_bytes: l.memory_bytes,
            cpu_quota_us: l.cpu_quota_us,
            cpu_period_us: l.cpu_period_us,
            pids_max: l.pids_max,
            openfiles: l.openfiles,
            cpuset_cpus: l.cpuset_cpus.clone(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Record {
    pub id: String,
    pub name: String,
    pub image: String,
    /// Unix seconds.
    pub created: u64,
    pub labels: BTreeMap<String, String>,
    pub annotations: BTreeMap<String, String>,
    /// The pod (infra container id) a member runs in; `None` for a pod or a
    /// standalone member.
    pub parent: Option<String>,
    /// A member with no pod (runs on host network unless isolated).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub standalone: bool,
    /// Named Linux network namespace (`/run/netns/<netns>`) for a pod or a
    /// pod's member; `None` for host-network standalone containers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub netns: Option<String>,
    /// Relative cgroups v2 path for this container (e.g. `legion/<pod>/<id>`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cgroup: Option<String>,
    /// Container rootfs directory on the host.
    pub root: PathBuf,
    /// ZFS dataset cloned for this container's rootfs, if using ZFS.
    pub dataset: Option<String>,
    pub argv: Vec<String>,
    /// `NAME=value`.
    pub env: Vec<String>,
    /// `user[:group]`, resolved in `<root>/etc/passwd` and `/etc/group`.
    pub user: String,
    pub work_dir: String,
    pub hostname: String,
    pub mounts: Vec<Mount>,
    /// Security / runtime parameters (`allow.raw_sockets=true`, etc.).
    pub params: Vec<(String, String)>,
    pub stop_signal: i32,
    /// Seconds.
    pub stop_timeout: u64,
    /// Resource limits enforced via OCI `linux.resources` / cgroups v2.
    #[serde(default)]
    pub limits: Limits,
    /// OCI runtime executable (`crun` by default).
    #[serde(default = "default_oci_runtime")]
    pub oci_runtime: PathBuf,
    /// `--root` state directory passed to the OCI runtime.
    #[serde(default)]
    pub crun_root: PathBuf,
}

fn default_oci_runtime() -> PathBuf {
    PathBuf::from(crate::DEFAULT_OCI_RUNTIME)
}

impl Record {
    /// A pod sandbox (network namespace only, runs no process); every other
    /// record is a member container.
    pub fn is_pod(&self) -> bool {
        self.parent.is_none() && !self.standalone
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Mount {
    pub source: String,
    /// Destination path inside the container.
    pub destination: String,
    pub read_only: bool,
}

/// A running container.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Run {
    /// Supervisor PID (`crun-shim`), or `0` for a pod netns sandbox.
    pub shim: u32,
    /// Container init PID (from `crun --pid-file`), or `0` for a pod sandbox.
    pub pid: u32,
    /// Unix seconds.
    pub started: u64,
    /// Host boot time ([`boot_time`]).
    pub boot: u64,
    /// Host boot ID ([`boot_id`]).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub boot_id: String,
}

/// How a container ended.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Exit {
    pub code: i32,
    /// Unix seconds.
    pub finished: u64,
    /// True if cgroups v2 recorded an OOM kill (`memory.events` `oom_kill > 0`).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub oom_killed: bool,
    /// Why it could not start, if it did not.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Marker indicating a start is in progress.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Starting {
    pub pid: u32,
    pub boot: u64,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub boot_id: String,
}

pub const RECORD: &str = "record.json";
pub const STARTING: &str = "starting.json";
pub const RUN: &str = "run.json";
pub const EXIT: &str = "exit.json";
pub const LOG: &str = "log";
pub const STDIN: &str = "stdin";
pub const SHIM_LOG: &str = "shim.log";
pub const BUNDLE: &str = "bundle";
pub const PID_FILE: &str = "pid";

pub fn now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

pub fn read<T: for<'de> Deserialize<'de>>(dir: &Path, name: &str) -> std::io::Result<Option<T>> {
    match std::fs::read(dir.join(name)) {
        Ok(b) => serde_json::from_slice(&b)
            .map(Some)
            .map_err(std::io::Error::other),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e),
    }
}

/// Atomically writes `name` in `dir` with `0o600` permissions.
pub fn write<T: Serialize>(dir: &Path, name: &str, value: &T) -> std::io::Result<()> {
    static WRITES: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let n = WRITES.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let tmp = dir.join(format!(".{name}.{}-{n}.tmp", std::process::id()));
    let mut file = std::fs::OpenOptions::new();
    file.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut file, 0o600);
    std::io::Write::write_all(
        &mut file.open(&tmp)?,
        &serde_json::to_vec(value).map_err(std::io::Error::other)?,
    )?;
    std::fs::rename(tmp, dir.join(name))
}

/// Ensures `dir` is mode `0o700` (owner-only).
pub fn private(dir: &Path) -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if std::fs::metadata(dir)?.permissions().mode() & 0o077 != 0 {
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
        }
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

pub fn remove(dir: &Path, name: &str) -> std::io::Result<()> {
    match std::fs::remove_file(dir.join(name)) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(e),
        _ => Ok(()),
    }
}

/// Writes `exit.json`, ignoring `NotFound` if the container was removed meanwhile.
pub fn write_exit(dir: &Path, exit: &Exit) -> std::io::Result<()> {
    match write(dir, EXIT, exit) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        written => written,
    }
}

/// When the Linux host booted, in Unix seconds (`btime` from `/proc/stat`).
pub fn boot_time() -> u64 {
    let Ok(stat) = std::fs::read_to_string("/proc/stat") else {
        return 0;
    };
    stat.lines()
        .find_map(|l| l.strip_prefix("btime "))
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(0)
}

/// The Linux host's unique boot UUID from `/proc/sys/kernel/random/boot_id`.
pub fn boot_id() -> String {
    std::fs::read_to_string("/proc/sys/kernel/random/boot_id")
        .map(|s| s.trim().to_owned())
        .unwrap_or_default()
}

/// Identifies the current boot of the host so PIDs from before a reboot are
/// never mistaken for live processes.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Boot {
    pub time: u64,
    pub id: String,
}

impl Boot {
    pub fn now() -> Self {
        Boot {
            time: boot_time(),
            id: boot_id(),
        }
    }

    pub fn is(&self, time: u64, id: &str) -> bool {
        if self.id.is_empty() || id.is_empty() {
            self.time == time
        } else {
            self.id == id
        }
    }
}

/// Parses an OCI stop signal by name (`SIGTERM`, `TERM`, `SIGUSR1`) or number
/// into the host Linux signal number.
pub fn signal(s: &str) -> Option<i32> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    if let Ok(n) = s.parse::<i32>() {
        return (1..=64).contains(&n).then_some(n);
    }
    let name = s.strip_prefix("SIG").unwrap_or(s);
    Some(match name {
        "HUP" => libc::SIGHUP,
        "INT" => libc::SIGINT,
        "QUIT" => libc::SIGQUIT,
        "KILL" => libc::SIGKILL,
        "USR1" => libc::SIGUSR1,
        "USR2" => libc::SIGUSR2,
        "TERM" => libc::SIGTERM,
        "WINCH" => libc::SIGWINCH,
        "PWR" => libc::SIGPWR,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stop_signals() {
        assert_eq!(signal("SIGQUIT"), Some(libc::SIGQUIT));
        assert_eq!(signal("TERM"), Some(libc::SIGTERM));
        assert_eq!(signal("SIGUSR1"), Some(libc::SIGUSR1));
        assert_eq!(signal("SIGUSR2"), Some(libc::SIGUSR2));
        assert_eq!(signal("9"), Some(9));
        assert_eq!(signal("0"), None);
        assert_eq!(signal("-1"), None);
        assert_eq!(signal("99999"), None);
        assert_eq!(signal(""), None);
        assert_eq!(signal("SIGNOPE"), None);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn linux_boot_identity_is_present() {
        assert!(boot_time() > 0);
        assert!(!boot_id().is_empty());
        let b = Boot::now();
        assert!(b.is(b.time, &b.id));
        assert!(!b.is(b.time, "other-boot"));
    }

    #[test]
    fn files_whole_or_not_at_all() {
        let t = tempfile::tempdir().unwrap();
        assert_eq!(read::<Exit>(t.path(), EXIT).unwrap(), None);
        let e = Exit {
            code: 137,
            finished: 1,
            oom_killed: true,
            error: None,
        };
        write(t.path(), EXIT, &e).unwrap();
        assert_eq!(read::<Exit>(t.path(), EXIT).unwrap(), Some(e));
        remove(t.path(), EXIT).unwrap();
        assert_eq!(read::<Exit>(t.path(), EXIT).unwrap(), None);
    }
}
