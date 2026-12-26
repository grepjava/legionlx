//! Local-host container operations beyond [`legion_runtime::Runtime`]
//! (used by `legion local` and `legion build`): finding containers by name or
//! id prefix, running foreground attached containers, inherited-stdio exec,
//! and build `RUN` steps.

use std::collections::BTreeMap;
use std::path::{Component, Path, PathBuf};

use legion_runtime::{ResourceLimits, Result};

use super::{
    CrunRuntime, KillGroup, Status, api, cpu_list, exit_code, internal, new_id, oci_delete_sync,
    records, target,
};
use crate::oci::{self, BundleOpts, ExtraMount};
use crate::state::{self, BUNDLE, Exit, Limits, Mount, PID_FILE, RUN, Record, Run};

/// Kills a process and its descendants when dropped unless disarmed (used
/// when a command shares the caller's process group for terminal job control).
struct KillTree(Option<u32>);

impl KillTree {
    fn disarm(mut self) {
        self.0 = None;
    }
}

impl Drop for KillTree {
    fn drop(&mut self) {
        let Some(pid) = self.0 else { return };
        let shown = std::process::Command::new("ps")
            .args(["-eo", "pid=,ppid="])
            .output();
        let shown = shown.map(|o| o.stdout).unwrap_or_default();
        let tree = process_tree(pid, &String::from_utf8_lossy(&shown));
        for pid in tree
            .into_iter()
            .filter_map(|p| libc::pid_t::try_from(p).ok())
        {
            // SAFETY: plain signal to a descendant pid.
            unsafe { libc::kill(pid, libc::SIGKILL) };
        }
    }
}

/// `pid` and its descendants, parents first, from lines of `<pid> <ppid>`.
fn process_tree(pid: u32, shown: &str) -> Vec<u32> {
    let parents: Vec<(u32, u32)> = shown
        .lines()
        .filter_map(|l| {
            let mut words = l.split_whitespace();
            Some((words.next()?.parse().ok()?, words.next()?.parse().ok()?))
        })
        .collect();
    let mut tree = vec![pid];
    let mut at = 0;
    while let Some(&parent) = tree.get(at) {
        at += 1;
        for (child, _) in parents.iter().filter(|(_, p)| *p == parent) {
            if !tree.contains(child) {
                tree.push(*child);
            }
        }
    }
    tree
}

/// One `RUN` step of an image build: a command executed in an OCI container on
/// the build stage's rootfs directory.
pub struct Step<'a> {
    /// Transient container name (and hostname).
    pub name: &'a str,
    /// Build stage rootfs directory on the host.
    pub root: &'a Path,
    pub argv: &'a [String],
    /// `NAME=value`.
    pub env: &'a [String],
    /// `user[:group]`, resolved in `root/etc/passwd` and `root/etc/group`.
    pub user: &'a str,
    /// Working directory inside the container (created if missing; empty = `/`).
    pub work_dir: &'a str,
    pub mounts: &'a [StepMount],
    pub network: StepNetwork,
    /// Extra security parameters (`allow.raw_sockets=true`, etc.).
    pub params: &'a [(String, String)],
    /// Allowed CPU list (`cpuset.cpus`), if set.
    pub cpuset: Option<&'a str>,
    /// Resource limits enforced via cgroups v2 (`linux.resources`).
    pub limits: ResourceLimits,
}

/// A mount for a single build step; empty mount points created for it are
/// removed after the step so they do not pollute the resulting image layer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StepMount {
    /// Host file or directory bind-mounted into the step container.
    Bind {
        source: PathBuf,
        target: String,
        read_only: bool,
    },
    Tmpfs {
        target: String,
        size: Option<u64>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StepNetwork {
    /// Shares the host's network namespace (for package managers).
    Host,
    /// Isolated private network namespace (loopback only, no external access).
    None,
}

/// A mount point path and the first missing ancestor created for it.
type Made = (PathBuf, Option<PathBuf>);

impl CrunRuntime {
    /// Resolves a container id from an exact id, name, or unique id prefix.
    pub fn find(&self, id_or_name: &str) -> Result<String> {
        let all = records(&self.dir)?;
        if let Some(r) = all
            .iter()
            .find(|r| r.id == id_or_name || r.name == id_or_name)
        {
            return Ok(r.id.clone());
        }
        let mut like = all
            .iter()
            .filter(|r| !id_or_name.is_empty() && r.id.starts_with(id_or_name));
        match (like.next(), like.next()) {
            (Some(r), None) => Ok(r.id.clone()),
            (Some(_), Some(_)) => Err(api(409, format!("{id_or_name} names several containers"))),
            _ => Err(api(404, format!("no such container {id_or_name}"))),
        }
    }

    /// Runs a member container in the foreground attached to this process's
    /// stdio (and terminal if `tty`) until it exits. Records `run.json` and
    /// `exit.json` just like a supervised run.
    pub async fn run_attached(&self, id: &str, stdin: bool, tty: bool) -> Result<i32> {
        let rec = self.record(id)?;
        if rec.is_pod() {
            return Err(api(400, format!("{id} is a pod, which runs nothing")));
        }
        if matches!(self.status(&rec)?, Status::Running(_)) {
            return Err(api(409, format!("container {id} is running")));
        }
        if let Some(parent) = &rec.parent {
            let pod = self.record(parent)?;
            if !matches!(self.status(&pod)?, Status::Running(_)) {
                return Err(api(409, format!("pod {parent} is not running")));
            }
        }
        let dir = self.container_dir(id);
        let starting = self.begin_run(&rec)?;
        let bundle_dir = self.prepare_bundle(
            &rec,
            &BundleOpts {
                terminal: tty,
                ..Default::default()
            },
        )?;
        let pid_file = dir.join(PID_FILE);
        let mut undo = UndoAttached {
            rt: self,
            rec: &rec,
            done: false,
        };
        let mut cmd = self.oci_command(&rec);
        cmd.arg("run")
            .arg("--bundle")
            .arg(&bundle_dir)
            .arg("--pid-file")
            .arg(&pid_file)
            .arg(&rec.id)
            .stdin(if stdin || tty {
                std::process::Stdio::inherit()
            } else {
                std::process::Stdio::null()
            })
            .stdout(std::process::Stdio::inherit())
            .stderr(std::process::Stdio::inherit())
            .kill_on_drop(true);
        let status = match cmd.spawn() {
            Ok(mut child) => {
                let pid = child.id().unwrap_or_default();
                let run = Run {
                    shim: pid,
                    pid,
                    started: state::now(),
                    boot: self.boot.time,
                    boot_id: self.boot.id.clone(),
                };
                state::write(&dir, RUN, &run).map_err(internal)?;
                drop(starting);
                child.wait().await
            }
            Err(e) => Err(e),
        };
        let (code, error) = match &status {
            Ok(s) => (exit_code(*s), None),
            Err(e) => (127, Some(e.to_string())),
        };
        undo.finish(code, error)?;
        status.map_err(|e| internal(format!("running {}: {e}", rec.name)))?;
        Ok(code)
    }

    /// Runs `cmd` inside a running member container inheriting this process's
    /// stdio (and terminal if `tty`) until it exits.
    pub async fn exec_inherit(
        &self,
        id: &str,
        cmd: &[String],
        stdin: bool,
        tty: bool,
    ) -> Result<i32> {
        let (rec, _) = self.running_member(id)?;
        let (_tmp, proc_path) = self.write_exec_process(&rec, cmd, tty)?;
        let mut command = self.oci_command(&rec);
        command
            .arg("exec")
            .arg("--process")
            .arg(&proc_path)
            .arg(&rec.id)
            .stdin(if stdin || tty {
                std::process::Stdio::inherit()
            } else {
                std::process::Stdio::null()
            })
            .stdout(std::process::Stdio::inherit())
            .stderr(std::process::Stdio::inherit())
            .kill_on_drop(true);
        let own_group = !stdin && !tty;
        if own_group {
            command.process_group(0);
        }
        let mut child = command.spawn().map_err(internal)?;
        let group = KillGroup(own_group.then(|| child.id()).flatten());
        let tree = KillTree((!own_group).then(|| child.id()).flatten());
        let status = child.wait().await;
        group.disarm();
        tree.disarm();
        Ok(exit_code(status.map_err(internal)?))
    }

    /// Runs an image build `RUN` step in a transient OCI container on
    /// `step.root` and returns its exit code. Cleans up mounts, created mount
    /// points, lent `/etc/resolv.conf`, and OCI state on return or drop.
    pub async fn run_step(&self, step: &Step<'_>) -> Result<i32> {
        let id = new_id();
        let dir = self.dir.join(".steps").join(&id);
        std::fs::create_dir_all(&dir).map_err(internal)?;
        let mut undo = UndoStep {
            rt: self,
            name: step.name.to_owned(),
            cgroup: None,
            dir,
            made: Vec::new(),
            resolver: None,
        };
        self.step_in(step, &mut undo).await
    }

    async fn step_in(&self, step: &Step<'_>, undo: &mut UndoStep<'_>) -> Result<i32> {
        let work_dir = if step.work_dir.is_empty() {
            "/"
        } else {
            step.work_dir
        };
        work_dir_in(step.root, work_dir)?;
        undo.resolver = (step.network == StepNetwork::Host)
            .then(|| Resolver::lend(step.root))
            .transpose()?
            .flatten();

        let (rec, opts) = self.build_step_record(step, work_dir, &mut undo.made)?;
        undo.cgroup = rec.cgroup.clone();
        let spec = oci::build_spec(&rec, &opts).map_err(|e| api(400, e))?;
        let bundle_dir = undo.dir.join(BUNDLE);
        oci::write_bundle(&bundle_dir, &spec).map_err(internal)?;

        let mut cmd = self.oci_command(&rec);
        cmd.arg("run")
            .arg("--bundle")
            .arg(&bundle_dir)
            .arg(&rec.id)
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::inherit())
            .stderr(std::process::Stdio::inherit())
            .kill_on_drop(true);
        let status = cmd.status().await.map_err(internal)?;
        Ok(exit_code(status))
    }

    fn build_step_record(
        &self,
        step: &Step<'_>,
        work_dir: &str,
        made: &mut Vec<Made>,
    ) -> Result<(Record, BundleOpts)> {
        let mut limits = Limits::from(&step.limits);
        if let Some(c) = step.cpuset {
            limits.cpuset_cpus = Some(cpu_list(c)?);
        } else if let Some(c) = &limits.cpuset_cpus {
            limits.cpuset_cpus = Some(cpu_list(c)?);
        }
        let has_limits = limits.memory_bytes.is_some()
            || limits.cpu_quota_us.is_some()
            || limits.pids_max.is_some()
            || limits.cpuset_cpus.is_some();

        let mut mounts = Vec::new();
        let mut extra_mounts = Vec::new();
        for m in step.mounts {
            match m {
                StepMount::Bind {
                    source,
                    target: dest,
                    read_only,
                } => {
                    mount_point(step.root, dest, source.is_file(), made)?;
                    mounts.push(Mount {
                        source: source.to_string_lossy().into_owned(),
                        destination: dest.clone(),
                        read_only: *read_only,
                    });
                }
                StepMount::Tmpfs { target: dest, size } => {
                    mount_point(step.root, dest, false, made)?;
                    let mut options = vec![
                        "nosuid".to_owned(),
                        "nodev".to_owned(),
                        "mode=1777".to_owned(),
                    ];
                    if let Some(sz) = size {
                        options.push(format!("size={sz}"));
                    }
                    extra_mounts.push(ExtraMount {
                        destination: dest.clone(),
                        mount_type: "tmpfs".to_owned(),
                        source: "tmpfs".to_owned(),
                        options,
                    });
                }
            }
        }

        let rec = Record {
            id: step.name.to_owned(),
            name: step.name.to_owned(),
            image: String::new(),
            created: state::now(),
            labels: BTreeMap::new(),
            annotations: BTreeMap::new(),
            parent: None,
            standalone: true,
            netns: None,
            cgroup: has_limits.then(|| format!("legion/build/{}", step.name)),
            root: step.root.to_path_buf(),
            dataset: None,
            argv: step.argv.to_vec(),
            env: step.env.to_vec(),
            user: step.user.to_owned(),
            work_dir: work_dir.to_owned(),
            hostname: step.name.to_owned(),
            mounts,
            params: step.params.to_vec(),
            stop_signal: libc::SIGTERM,
            stop_timeout: 10,
            limits,
            oci_runtime: self.oci_runtime.clone(),
            crun_root: self.crun_root.clone(),
        };
        let opts = BundleOpts {
            terminal: false,
            private_netns: step.network == StepNetwork::None,
            extra_mounts,
            no_seccomp: false,
            no_cgroup: !has_limits,
        };
        Ok((rec, opts))
    }
}

struct UndoAttached<'a> {
    rt: &'a CrunRuntime,
    rec: &'a Record,
    done: bool,
}

impl UndoAttached<'_> {
    fn finish(&mut self, code: i32, error: Option<String>) -> Result<()> {
        self.done = true;
        let oom_killed = self
            .rec
            .cgroup
            .as_deref()
            .and_then(|cg| self.rt.sys.cgroup_usage(cg).ok())
            .is_some_and(|u| u.oom_kill > 0);
        oci_delete_sync(self.rec);
        let dir = self.rt.container_dir(&self.rec.id);
        let _ = state::remove(&dir, PID_FILE);
        let exit = Exit {
            code,
            finished: state::now(),
            oom_killed,
            error,
        };
        state::write_exit(&dir, &exit).map_err(internal)
    }
}

impl Drop for UndoAttached<'_> {
    fn drop(&mut self) {
        if !self.done {
            let _ = self.finish(255, Some("cancelled".into()));
        }
    }
}

struct UndoStep<'a> {
    rt: &'a CrunRuntime,
    name: String,
    cgroup: Option<String>,
    dir: PathBuf,
    made: Vec<Made>,
    resolver: Option<Resolver>,
}

impl Drop for UndoStep<'_> {
    fn drop(&mut self) {
        let _ = std::process::Command::new(&self.rt.oci_runtime)
            .arg("--root")
            .arg(&self.rt.crun_root)
            .args(["delete", "--force", &self.name])
            .stdin(std::process::Stdio::null())
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .status();
        if let Some(cg) = &self.cgroup {
            let _ = self.rt.sys.cgroup_remove(cg);
        }
        for (at, first) in self.made.iter().rev() {
            if let Some(first) = first {
                remove_made(at, first);
            }
        }
        drop(self.resolver.take());
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn mount_point(root: &Path, dest: &str, file: bool, made: &mut Vec<Made>) -> Result<PathBuf> {
    let first = first_missing(root, dest);
    let at = target(root, dest, file).inspect_err(|_| {
        if let Some(first) = &first {
            let _ = std::fs::remove_dir_all(first);
        }
    })?;
    made.push((at.clone(), first));
    Ok(at)
}

fn first_missing(root: &Path, dest: &str) -> Option<PathBuf> {
    let mut path = root.to_path_buf();
    for c in Path::new(dest).components() {
        if let Component::Normal(name) = c {
            path.push(name);
            if std::fs::symlink_metadata(&path).is_err() {
                return Some(path);
            }
        }
    }
    None
}

fn remove_made(at: &Path, first: &Path) {
    let mut cur = at.to_path_buf();
    loop {
        let removed = match std::fs::symlink_metadata(&cur) {
            Ok(m) if m.is_dir() => std::fs::remove_dir(&cur).is_ok(),
            Ok(m) if m.is_file() && m.len() == 0 => std::fs::remove_file(&cur).is_ok(),
            _ => false,
        };
        if !removed || cur == first {
            return;
        }
        match cur.parent() {
            Some(p) => cur = p.to_path_buf(),
            None => return,
        }
    }
}

/// Lends the host's `/etc/resolv.conf` to a build rootfs that lacks one (or
/// has an empty one) for the duration of a `StepNetwork::Host` build step.
struct Resolver {
    root: PathBuf,
    path: PathBuf,
    made: Option<PathBuf>,
    was_empty: bool,
    lent: Vec<u8>,
}

impl Resolver {
    fn lend(root: &Path) -> Result<Option<Resolver>> {
        const HOST: &str = "/etc/resolv.conf";
        let path = root.join("etc/resolv.conf");
        let was = std::fs::symlink_metadata(&path).ok();
        if was
            .as_ref()
            .is_some_and(|m| !m.file_type().is_file() || m.len() > 0)
        {
            return Ok(None);
        }
        if std::fs::symlink_metadata(root.join("etc")).is_ok_and(|m| m.file_type().is_symlink()) {
            return Ok(None);
        }
        let Ok(host) = std::fs::read(HOST) else {
            return Ok(None);
        };
        let made = first_missing(root, HOST);
        let path = target(root, HOST, true)?;
        std::fs::write(&path, &host).map_err(internal)?;
        Ok(Some(Resolver {
            root: root.to_path_buf(),
            path,
            made,
            was_empty: was.is_some(),
            lent: host,
        }))
    }
}

impl Drop for Resolver {
    fn drop(&mut self) {
        if !unlinked(&self.root, &self.path) {
            return;
        }
        if std::fs::read(&self.path).ok().as_ref() != Some(&self.lent) {
            return;
        }
        let _ = std::fs::remove_file(&self.path);
        if self.was_empty {
            let _ = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&self.path);
            return;
        }
        if let (Some(first), Some(parent)) = (&self.made, self.path.parent())
            && *first != self.path
        {
            remove_made(parent, first);
        }
    }
}

fn work_dir_in(root: &Path, dir: &str) -> Result<PathBuf> {
    crate::inroot::walk(root, dir, true, |path, found| match found {
        Some(m) if m.is_dir() => Ok(()),
        Some(_) => Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "not a directory",
        )),
        None => legion_image::modes::make_dir(path),
    })
    .map_err(|e| match e.kind() {
        std::io::ErrorKind::InvalidInput => api(400, format!("working directory {dir}: {e}")),
        _ => internal(e),
    })
}

fn unlinked(root: &Path, path: &Path) -> bool {
    let Ok(rest) = path.strip_prefix(root) else {
        return false;
    };
    let mut cur = root.to_path_buf();
    let mut parts = rest.components().peekable();
    while let Some(part) = parts.next() {
        cur.push(part);
        match std::fs::symlink_metadata(&cur) {
            Ok(m) if parts.peek().is_none() => return m.is_file(),
            Ok(m) if m.is_dir() => {}
            _ => return false,
        }
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_process_tree_is_what_descends_from_it() {
        let shown = "  1  0\n 10  1\n 11 10\n 12 11\n 13  1\n 14 12\n junk\n";
        assert_eq!(process_tree(10, shown), [10, 11, 12, 14]);
        assert_eq!(process_tree(99, shown), [99]);
        assert_eq!(process_tree(99, ""), [99]);
    }

    #[test]
    fn working_directories_follow_links_inside_the_root() {
        let t = tempfile::tempdir().unwrap();
        let root = t.path();
        std::fs::create_dir_all(root.join("usr/home")).unwrap();
        std::os::unix::fs::symlink("usr/home", root.join("home")).unwrap();
        std::os::unix::fs::symlink("/usr/home", root.join("abs")).unwrap();
        std::os::unix::fs::symlink("../../..", root.join("usr/home/up")).unwrap();
        std::os::unix::fs::symlink("loop", root.join("loop")).unwrap();

        let made = work_dir_in(root, "/home/app").unwrap();
        assert_eq!(made, root.join("usr/home/app"));
        assert!(made.is_dir());
        assert_eq!(work_dir_in(root, "/abs/app").unwrap(), made);
        assert_eq!(work_dir_in(root, "/../home/app").unwrap(), made);
        assert_eq!(work_dir_in(root, "/home/up/etc").unwrap(), root.join("etc"));
        assert!(work_dir_in(root, "/loop").is_err());
        std::fs::write(root.join("file"), "").unwrap();
        assert!(work_dir_in(root, "/file").is_err());
    }

    #[test]
    fn what_a_step_made_for_its_mounts_goes() {
        let t = tempfile::tempdir().unwrap();
        let root = t.path();
        std::fs::create_dir(root.join("etc")).unwrap();
        let mut made = Vec::new();
        let a = mount_point(root, "/run/secrets/key", true, &mut made).unwrap();
        let b = mount_point(root, "/etc/x", false, &mut made).unwrap();
        assert!(a.is_file() && b.is_dir());
        std::fs::write(root.join("run/kept"), b"x").unwrap();
        for (at, first) in made.iter().rev() {
            remove_made(at, first.as_ref().unwrap());
        }
        assert!(!root.join("run/secrets").exists());
        assert!(root.join("run/kept").exists());
        assert!(!root.join("etc/x").exists() && root.join("etc").is_dir());
    }

    #[test]
    fn a_refused_mount_point_leaves_nothing_made() {
        let t = tempfile::tempdir().unwrap();
        let root = t.path();
        let mut made = Vec::new();
        assert!(mount_point(root, "/a/b/../../../x", false, &mut made).is_err());
        assert!(made.is_empty());
        assert!(!root.join("a").exists());
        assert_eq!(std::fs::read_dir(root).unwrap().count(), 0);
    }

    #[test]
    fn the_resolver_is_lent_and_taken_back() {
        let Ok(host) = std::fs::read("/etc/resolv.conf") else {
            return;
        };
        let t = tempfile::tempdir().unwrap();
        let root = t.path();
        let r = Resolver::lend(root).unwrap().unwrap();
        assert_eq!(std::fs::read(root.join("etc/resolv.conf")).unwrap(), host);
        drop(r);
        assert!(!root.join("etc").exists());

        std::fs::create_dir(root.join("etc")).unwrap();
        std::fs::write(root.join("etc/resolv.conf"), b"").unwrap();
        drop(Resolver::lend(root).unwrap().unwrap());
        assert_eq!(std::fs::read(root.join("etc/resolv.conf")).unwrap(), b"");

        std::fs::write(root.join("etc/resolv.conf"), b"nameserver 10.0.0.1\n").unwrap();
        assert!(Resolver::lend(root).unwrap().is_none());
    }
}
