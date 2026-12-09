//! Linux cgroups v2 (`cgroupfs`) limits and accounting.
//!
//! Reads `memory.current`, `cpu.stat`, `pids.current`, and `memory.events`,
//! and writes `memory.max`, `cpu.max`, `pids.max`, and `cpuset.cpus` under a
//! unified cgroup v2 mount (default `/sys/fs/cgroup`).

use std::path::{Path, PathBuf};

use crate::{Error, Result};

/// Default unified cgroup v2 mount point on Linux.
pub const DEFAULT_ROOT: &str = "/sys/fs/cgroup";

/// Default CPU quota period in microseconds (100 ms, standard OCI/Kubernetes).
pub const DEFAULT_CPU_PERIOD_US: u64 = 100_000;

/// Resource limits to apply to a cgroup v2 directory.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CgroupLimits {
    /// Hard memory limit in bytes (`memory.max`).
    pub memory_max: Option<u64>,
    /// CPU quota in microseconds per `cpu_period_us` (`cpu.max`).
    pub cpu_quota_us: Option<u64>,
    /// CPU period in microseconds (defaults to [`DEFAULT_CPU_PERIOD_US`]).
    pub cpu_period_us: Option<u64>,
    /// Maximum number of processes/threads (`pids.max`).
    pub pids_max: Option<u64>,
    /// Allowed CPUs list (`cpuset.cpus`, e.g. `"0-3,6"`).
    pub cpuset_cpus: Option<String>,
}

/// Resource usage read from a cgroup v2 directory.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct CgroupUsage {
    /// Current memory usage in bytes (`memory.current`).
    pub memory_current: u64,
    /// Total CPU time consumed in microseconds (`cpu.stat` -> `usage_usec`).
    pub cpu_usage_usec: u64,
    /// Current number of processes/threads (`pids.current`).
    pub pids_current: u64,
    /// Number of times the OOM killer killed a process in this cgroup
    /// (`memory.events` -> `oom_kill`).
    pub oom_kill: u64,
    /// Cumulative bytes read from block devices (`io.stat` -> sum of `rbytes=`).
    pub io_read_bytes: u64,
    /// Cumulative bytes written to block devices (`io.stat` -> sum of `wbytes=`).
    pub io_write_bytes: u64,
}

fn io_err(op: &str, path: &Path, e: std::io::Error) -> Error {
    if e.kind() == std::io::ErrorKind::NotFound {
        Error::NotFound(path.display().to_string())
    } else {
        Error::Failed {
            command: format!("{op} {}", path.display()),
            message: e.to_string(),
        }
    }
}

/// Resolves a relative cgroup path (with or without leading `/`) under `root`,
/// rejecting path traversal (`..`).
pub fn resolve(root: &Path, cgroup: &str) -> Result<PathBuf> {
    let rel = cgroup.trim_start_matches('/');
    if rel.is_empty() {
        return Ok(root.to_path_buf());
    }
    let mut out = root.to_path_buf();
    for comp in Path::new(rel).components() {
        match comp {
            std::path::Component::Normal(c) => out.push(c),
            _ => {
                return Err(Error::Failed {
                    command: format!("cgroup {cgroup:?}"),
                    message: "invalid cgroup path".to_owned(),
                });
            }
        }
    }
    Ok(out)
}

/// Controllers enabled at the unified cgroup v2 root (`cgroup.controllers`).
/// Returns an empty list if `root/cgroup.controllers` does not exist.
pub fn controllers(root: &Path) -> Result<Vec<String>> {
    let path = root.join("cgroup.controllers");
    match std::fs::read_to_string(&path) {
        Ok(text) => Ok(text.split_whitespace().map(str::to_owned).collect()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(io_err("read", &path, e)),
    }
}

/// Reads usage counters from `root/<cgroup>`.
pub fn read_usage(root: &Path, cgroup: &str) -> Result<CgroupUsage> {
    let dir = resolve(root, cgroup)?;
    if !dir.exists() {
        return Err(Error::NotFound(format!("cgroup {cgroup}")));
    }
    let read_opt = |name: &str| -> Result<Option<String>> {
        let p = dir.join(name);
        match std::fs::read_to_string(&p) {
            Ok(s) => Ok(Some(s)),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(io_err("read", &p, e)),
        }
    };
    let memory_current = read_opt("memory.current")?
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0);
    let cpu_usage_usec = read_opt("cpu.stat")?
        .and_then(|s| parse_key_u64(&s, "usage_usec"))
        .unwrap_or(0);
    let pids_current = read_opt("pids.current")?
        .and_then(|s| s.trim().parse::<u64>().ok())
        .unwrap_or(0);
    let oom_kill = read_opt("memory.events")?
        .and_then(|s| parse_key_u64(&s, "oom_kill"))
        .unwrap_or(0);
    let (io_read_bytes, io_write_bytes) = read_opt("io.stat")?
        .map(|s| parse_io_stat(&s))
        .unwrap_or((0, 0));
    Ok(CgroupUsage {
        memory_current,
        cpu_usage_usec,
        pids_current,
        oom_kill,
        io_read_bytes,
        io_write_bytes,
    })
}

/// Writes `limits` to `root/<cgroup>`, creating the cgroup directory if needed.
pub fn write_limits(root: &Path, cgroup: &str, limits: &CgroupLimits) -> Result<()> {
    let dir = resolve(root, cgroup)?;
    std::fs::create_dir_all(&dir).map_err(|e| io_err("mkdir", &dir, e))?;
    if let Some(mem) = limits.memory_max {
        let p = dir.join("memory.max");
        std::fs::write(&p, format!("{mem}\n")).map_err(|e| io_err("write", &p, e))?;
    }
    if let Some(quota) = limits.cpu_quota_us {
        let period = limits.cpu_period_us.unwrap_or(DEFAULT_CPU_PERIOD_US);
        let p = dir.join("cpu.max");
        std::fs::write(&p, format!("{quota} {period}\n")).map_err(|e| io_err("write", &p, e))?;
    }
    if let Some(pids) = limits.pids_max {
        let p = dir.join("pids.max");
        std::fs::write(&p, format!("{pids}\n")).map_err(|e| io_err("write", &p, e))?;
    }
    if let Some(cpus) = &limits.cpuset_cpus {
        let p = dir.join("cpuset.cpus");
        std::fs::write(&p, format!("{cpus}\n")).map_err(|e| io_err("write", &p, e))?;
    }
    Ok(())
}

/// Removes an empty cgroup directory (`rmdir`). Missing directories are fine.
pub fn remove(root: &Path, cgroup: &str) -> Result<()> {
    let dir = resolve(root, cgroup)?;
    match std::fs::remove_dir(&dir) {
        Ok(()) => Ok(()),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(io_err("rmdir", &dir, e)),
    }
}

/// Sums `rbytes=<N>` and `wbytes=<N>` across all devices in cgroups v2 `io.stat`.
pub fn parse_io_stat(text: &str) -> (u64, u64) {
    let mut read = 0u64;
    let mut write = 0u64;
    for line in text.lines() {
        for tok in line.split_whitespace().skip(1) {
            if let Some(v) = tok
                .strip_prefix("rbytes=")
                .and_then(|s| s.parse::<u64>().ok())
            {
                read = read.saturating_add(v);
            } else if let Some(v) = tok
                .strip_prefix("wbytes=")
                .and_then(|s| s.parse::<u64>().ok())
            {
                write = write.saturating_add(v);
            }
        }
    }
    (read, write)
}

/// Parses `<key> <value>` lines (as in `cpu.stat` and `memory.events`).
pub fn parse_key_u64(text: &str, key: &str) -> Option<u64> {
    text.lines().find_map(|line| {
        let mut parts = line.split_whitespace();
        if parts.next() == Some(key) {
            parts.next()?.parse().ok()
        } else {
            None
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn controllers_and_usage_round_trip() {
        let root = tempfile::tempdir().unwrap();
        assert!(controllers(root.path()).unwrap().is_empty());
        std::fs::write(
            root.path().join("cgroup.controllers"),
            "cpuset cpu io memory pids\n",
        )
        .unwrap();
        assert_eq!(
            controllers(root.path()).unwrap(),
            vec!["cpuset", "cpu", "io", "memory", "pids"]
        );

        let cg = "legion/pod1/app";
        write_limits(
            root.path(),
            cg,
            &CgroupLimits {
                memory_max: Some(256 << 20),
                cpu_quota_us: Some(50_000),
                cpu_period_us: None,
                pids_max: Some(128),
                cpuset_cpus: Some("0-1".into()),
            },
        )
        .unwrap();

        let dir = root.path().join(cg);
        assert_eq!(
            std::fs::read_to_string(dir.join("memory.max")).unwrap(),
            format!("{}\n", 256u64 << 20)
        );
        assert_eq!(
            std::fs::read_to_string(dir.join("cpu.max")).unwrap(),
            "50000 100000\n"
        );
        assert_eq!(
            std::fs::read_to_string(dir.join("pids.max")).unwrap(),
            "128\n"
        );
        assert_eq!(
            std::fs::read_to_string(dir.join("cpuset.cpus")).unwrap(),
            "0-1\n"
        );

        std::fs::write(dir.join("memory.current"), "4194304\n").unwrap();
        std::fs::write(
            dir.join("cpu.stat"),
            "usage_usec 123456\nuser_usec 100000\nsystem_usec 23456\n",
        )
        .unwrap();
        std::fs::write(dir.join("pids.current"), "7\n").unwrap();
        std::fs::write(
            dir.join("memory.events"),
            "low 0\nhigh 0\nmax 2\noom 1\noom_kill 1\n",
        )
        .unwrap();
        std::fs::write(
            dir.join("io.stat"),
            "259:0 rbytes=4096 wbytes=8192 rios=1 wios=2\n8:0 rbytes=1024 wbytes=2048\n",
        )
        .unwrap();

        let u = read_usage(root.path(), cg).unwrap();
        assert_eq!(
            u,
            CgroupUsage {
                memory_current: 4_194_304,
                cpu_usage_usec: 123_456,
                pids_current: 7,
                oom_kill: 1,
                io_read_bytes: 5_120,
                io_write_bytes: 10_240,
            }
        );

        // Path traversal is rejected.
        assert!(resolve(root.path(), "../escape").is_err());
    }
}
