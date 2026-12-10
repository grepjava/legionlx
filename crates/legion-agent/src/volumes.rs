//! Pod volumes (DESIGN.md §6.4, §6.7): `Volume`s and memory-backed `tmpfs`
//! volumes, bind-mounted (nullfs) into the containers that mount them.
//!
//! A `Volume` comes from its driver:
//!
//! - **zfs**: the dataset `<zfs root>/volumes/<namespace>/<name>`; a
//!   stateful task's claim mounts its own Volume, named after the claim,
//!   the service and the task's ordinal. The first node to use it creates
//!   it, with the volume's quota, and records itself in the volume's
//!   status; the data stays on that node, so tasks elsewhere are rejected.
//!   The dataset outlives tasks: deleting the `Volume` object leaves it in
//!   place.
//! - **nfs**: the export, mounted for each task that uses it, in the
//!   task's directory, so it goes with the task's other mounts.
//! - **iscsi**: the node logs in to the target and mounts the LUN's Linux
//!   file system (`ext4`, `xfs`, or `btrfs`) once, for all its tasks using
//!   it; one node at a time, so the Volume is bound to the node, and the
//!   node lets go (unmounts, logs out, then tells the manager) once its
//!   last task using it is gone. A LUN without a recognized file system is
//!   refused, never formatted: what blkid(8) does not know may still be
//!   someone's data.
//! - **plugin**: the executable named in the node's plugin directory,
//!   run as `<plugin> mount <dir>` and `<plugin> unmount <dir>` for each
//!   task, with `{"namespace", "volume", "options"}` as JSON on its
//!   standard input; it must leave a file system mounted at `<dir>`. An
//!   unshared one is bound to the node as iSCSI's are.
//!
//! What a task attached that its teardown must undo (iSCSI and plugin
//! volumes) is written to its directory before attaching, so a teardown
//! after a failure or an agent restart still finds it. One lock keeps a
//! starting task's claim and attach apart from a stopping task's detach and
//! release.
//!
//! An update that snapshots (`update.snapshot`) has its tasks snapshot
//! their claimed Volumes before they run, unless done already, dropping
//! older updates' snapshots; a rollback's tasks return their Volumes to the
//! snapshot and drop it, so a rollback task that restarts keeps its data.
//!
//! A `tmpfs` volume lives as long as its pod, at
//! `<files dir>/<task uid>/volumes/<name>`, and is shared by the pod's
//! containers.

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use legion_api::service::{PodVolume, UPDATE_SNAPSHOT};
use legion_api::task::{TaskState, VolumeSnapshot};
use legion_api::volume::{Access, IscsiSource, NfsSource, VolumeDriver, VolumeSpec};
use legion_sys::Sys;
use serde::{Deserialize, Serialize};

use crate::control::{Assignment, Control, VolumeClaim};
use crate::files;
use crate::runtime::Mount;

/// How long an iSCSI session may take to connect and show its LUNs.
const ISCSI_WAIT: Duration = Duration::from_secs(30);
/// Lists what a task attached, in its directory.
const ATTACHED: &str = "attached.json";

/// Why the volumes could not be prepared.
pub(crate) enum Error {
    /// May work later (a missing volume, a failed command).
    Failed(String),
    /// Cannot work on this node.
    Rejected(String),
}

/// Where a pod volume lives on the host: a directory to mount into containers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Source {
    Dir(String),
}

/// Where each pod volume is on the host, by pod volume name.
pub(crate) type Sources = BTreeMap<String, Source>;

/// What the node's volumes need, from the agent's context.
pub(crate) struct Places<'a> {
    pub node: &'a str,
    pub zfs_root: Option<&'a str>,
    /// Persistent host directory for local volumes when running with `--no-zfs`.
    pub local_volumes_dir: Option<&'a Path>,
    /// Per-task directories (see [`files`]).
    pub files_dir: &'a Path,
    /// Holds what the node mounts once for all its tasks.
    pub volumes_dir: &'a Path,
    pub plugin_dir: &'a Path,
    pub lock: &'a tokio::sync::Mutex<()>,
}

/// Something a task attached that its teardown undoes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "driver", rename_all = "lowercase")]
enum Attached {
    /// Claimed for the node, one node at a time, before any of it is
    /// attached: let go of by the teardown, should the start fail before
    /// it records more, or the agent go.
    Claimed { namespace: String, volume: String },
    Iscsi {
        namespace: String,
        volume: String,
        target: String,
        /// Records written before it was kept have none.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        lun: Option<u32>,
    },
    Plugin {
        namespace: String,
        volume: String,
        plugin: String,
        dir: String,
        shared: bool,
        /// Handed to `unmount` as to `mount`; records written before
        /// they were kept have none.
        #[serde(default)]
        options: BTreeMap<String, String>,
    },
}

impl Attached {
    fn volume(&self) -> (&str, &str) {
        match self {
            Attached::Claimed { namespace, volume }
            | Attached::Iscsi {
                namespace, volume, ..
            }
            | Attached::Plugin {
                namespace, volume, ..
            } => (namespace, volume),
        }
    }
}

/// The dataset of a volume.
pub fn dataset(root: &str, namespace: &str, name: &str) -> String {
    format!("{root}/volumes/{namespace}/{name}")
}

/// The persistent host directory of a local volume in `--no-zfs` mode.
pub fn local_dir(root: &Path, namespace: &str, name: &str) -> PathBuf {
    root.join(namespace).join(name)
}

/// Where the node mounts an iSCSI volume for its tasks.
fn node_mount(volumes_dir: &Path, namespace: &str, name: &str) -> PathBuf {
    volumes_dir.join("iscsi").join(namespace).join(name)
}

/// Creates, finds or mounts the pod's volumes.
pub(crate) async fn prepare<C: Control>(
    control: &C,
    sys: &Arc<dyn Sys>,
    p: &Places<'_>,
    a: &Assignment,
) -> Result<Sources, Error> {
    let mut sources = Sources::new();
    for v in &a.spec.pod.volumes {
        let source = if let Some(name) = a.spec.volume_name(v) {
            volume(control, sys, p, a, v, &name).await?
        } else if v.claim.is_some() {
            return Err(Error::Rejected(format!(
                "volume {}: only a stateful service's tasks claim volumes",
                v.name
            )));
        } else {
            let size = v.tmpfs.as_ref().and_then(|t| t.size).map(|b| b.0);
            let dir = task_volume(p.files_dir, &a.uid, &v.name);
            let name = v.name.clone();
            let path = crate::task::blocking(sys, move |sys| tmpfs(sys, &dir, size))
                .await
                .map_err(|e| Error::Failed(format!("tmpfs volume {name}: {e}")))?;
            Source::Dir(path)
        };
        sources.insert(v.name.clone(), source);
    }
    Ok(sources)
}

fn task_volume(files_dir: &Path, uid: &str, name: &str) -> PathBuf {
    files::task_dir(files_dir, uid).join("volumes").join(name)
}

/// One `Volume`: claimed for the node, then made ready by its driver.
async fn volume<C: Control>(
    control: &C,
    sys: &Arc<dyn Sys>,
    p: &Places<'_>,
    a: &Assignment,
    v: &PodVolume,
    name: &str,
) -> Result<Source, Error> {
    let namespace = a.key.namespace.as_str();
    let failed = |e: String| Error::Failed(format!("volume {name}: {e}"));
    if p.zfs_root.is_none()
        && p.local_volumes_dir.is_some()
        && a.spec.snapshot.is_some()
        && v.claim.is_some()
    {
        return Err(Error::Rejected(format!(
            "volume {name}: update.snapshot requires ZFS, and this node runs with --no-zfs"
        )));
    }
    // With ZFS, name the dataset; in `--no-zfs` mode, name the persistent host
    // directory (`/...`) so the manager binds non-ZFS-only volumes to this
    // node; otherwise name nothing so ZFS volumes stay unbound.
    let dataset = match (p.zfs_root, p.local_volumes_dir) {
        (Some(root), _) => Some(dataset(root, namespace, name)),
        (None, Some(base)) => Some(path_str(&local_dir(base, namespace, name)).map_err(failed)?),
        (None, None) => None,
    };
    let guard = p.lock.lock().await;
    let spec = match control
        .claim_volume(namespace, name, p.node, dataset.as_deref().unwrap_or(""))
        .await
    {
        Ok(VolumeClaim::Claimed(spec)) => *spec,
        Ok(VolumeClaim::Missing) => {
            return Err(Error::Failed(format!("volume {name} not found")));
        }
        Ok(VolumeClaim::Elsewhere(other)) => {
            return Err(Error::Rejected(format!(
                "volume {name} is held by node {other}"
            )));
        }
        Err(e) => return Err(failed(e.to_string())),
    };
    // Recorded before anything can fail: the teardown, which lets go only
    // of what is recorded, then lets go of it, trying again until it can.
    if spec.access() == Access::Single {
        let claimed = Attached::Claimed {
            namespace: namespace.to_owned(),
            volume: name.to_owned(),
        };
        if let Err(e) = record(p.files_dir, &a.uid, claimed) {
            if let Err(r) = control.release_volume(namespace, name, p.node).await {
                tracing::warn!(uid = %a.uid, "letting go of volume {name}: {r}");
            }
            return Err(failed(e));
        }
    }
    ready(sys, p, a, v, name, dataset, spec, guard).await
}

/// Makes a claimed volume ready by its driver.
#[allow(clippy::too_many_arguments)]
async fn ready(
    sys: &Arc<dyn Sys>,
    p: &Places<'_>,
    a: &Assignment,
    v: &PodVolume,
    name: &str,
    dataset: Option<String>,
    spec: VolumeSpec,
    guard: tokio::sync::MutexGuard<'_, ()>,
) -> Result<Source, Error> {
    let namespace = a.key.namespace.as_str();
    let failed = |e: String| Error::Failed(format!("volume {name}: {e}"));
    if v.claim.is_some() && spec.driver != VolumeDriver::Zfs {
        return Err(Error::Rejected(format!(
            "volume {name}: a claim is for a ZFS volume, not {}",
            spec.driver.as_str()
        )));
    }
    if spec.volume_mode.is_block() {
        return Err(Error::Rejected(format!(
            "volume {name}: volumeMode: block is not supported for container pods"
        )));
    }
    let task_dir = task_volume(p.files_dir, &a.uid, &v.name);
    match spec.driver {
        // Under the lock: two tasks here starting on one Volume would race
        // to create and mount it, and to drop a move's snapshots.
        VolumeDriver::Zfs => {
            if let Some(root) = p.zfs_root {
                let dataset = dataset.unwrap_or_else(|| self::dataset(root, namespace, name));
                let step = a.spec.snapshot.clone().filter(|_| v.claim.is_some());
                let result = crate::task::blocking(sys, move |sys| {
                    let path = zfs(sys, &dataset, &spec)?;
                    if let Some(step) = &step {
                        snapshot(sys, &dataset, step)?;
                    }
                    Ok(path)
                })
                .await;
                drop(guard);
                result.map(Source::Dir).map_err(failed)
            } else if let Some(base) = p.local_volumes_dir {
                if let Some(feat) = spec.zfs_requirement() {
                    drop(guard);
                    return Err(Error::Rejected(format!(
                        "volume {name}: {feat} requires ZFS, and this node runs with --no-zfs"
                    )));
                }
                if a.spec.snapshot.is_some() && v.claim.is_some() {
                    drop(guard);
                    return Err(Error::Rejected(format!(
                        "volume {name}: update.snapshot requires ZFS, and this node runs with --no-zfs"
                    )));
                }
                let dir = local_dir(base, namespace, name);
                let vol_name = name.to_owned();
                let result =
                    crate::task::blocking(sys, move |_| local_volume(&dir, &vol_name, &spec)).await;
                drop(guard);
                result.map(Source::Dir).map_err(failed)
            } else {
                drop(guard);
                Err(Error::Rejected(format!(
                    "volume {name}: this node has no ZFS dataset for volumes"
                )))
            }
        }
        VolumeDriver::Nfs => {
            drop(guard);
            let nfs = spec.nfs.ok_or_else(|| failed("no nfs section".into()))?;
            crate::task::blocking(sys, move |sys| mount_nfs(sys, &nfs, &task_dir))
                .await
                .map(Source::Dir)
                .map_err(failed)
        }
        VolumeDriver::Iscsi => {
            let iscsi = spec
                .iscsi
                .ok_or_else(|| failed("no iscsi section".into()))?;
            // The node mounts it once for all its tasks: only from the
            // source they mounted it from. A mount none of them records is
            // a leftover, of whatever source, and goes.
            let recorded: Vec<Attached> = files::present(p.files_dir)
                .into_iter()
                .flat_map(|task| attached(&files::task_dir(p.files_dir, &task)).unwrap_or_default())
                .filter(|entry| entry.volume() == (namespace, name))
                // A claim alone mounts nothing.
                .filter(|entry| !matches!(entry, Attached::Claimed { .. }))
                .collect();
            for entry in &recorded {
                if let Attached::Iscsi { target, lun, .. } = entry
                    && (*target != iscsi.target || lun.is_some_and(|l| l != iscsi.lun))
                {
                    return Err(failed(format!(
                        "mounted on this node from {target}{} for other tasks; its new source is used once they have ended",
                        lun.map_or(String::new(), |l| format!(" LUN {l}"))
                    )));
                }
            }
            let fresh = recorded.is_empty();
            record(
                p.files_dir,
                &a.uid,
                Attached::Iscsi {
                    namespace: namespace.to_owned(),
                    volume: name.to_owned(),
                    target: iscsi.target.clone(),
                    lun: Some(iscsi.lun),
                },
            )
            .map_err(failed)?;
            let dir = node_mount(p.volumes_dir, namespace, name);
            let result =
                crate::task::blocking(sys, move |sys| mount_iscsi(sys, &iscsi, &dir, fresh)).await;
            drop(guard);
            result.map(Source::Dir).map_err(failed)
        }
        VolumeDriver::Plugin => {
            let plugin = spec
                .plugin
                .ok_or_else(|| failed("no plugin section".into()))?;
            // Joined with `/` on every platform: names are validated.
            let program = PathBuf::from(format!("{}/{}", p.plugin_dir.display(), plugin.name));
            let dir = path_str(&task_dir).map_err(failed)?;
            record(
                p.files_dir,
                &a.uid,
                Attached::Plugin {
                    namespace: namespace.to_owned(),
                    volume: name.to_owned(),
                    plugin: path_str(&program).map_err(failed)?,
                    dir: dir.clone(),
                    shared: plugin.shared,
                    options: plugin.options.clone(),
                },
            )
            .map_err(failed)?;
            if plugin.shared {
                drop(guard);
            }
            let input = serde_json::json!({
                "namespace": namespace,
                "volume": name,
                "options": plugin.options,
            })
            .to_string();
            crate::task::blocking(sys, move |sys| {
                mount_plugin(sys, &program, &task_dir, &dir, &input)
            })
            .await
            .map(Source::Dir)
            .map_err(failed)
        }
    }
}

fn path_str(path: &Path) -> Result<String, String> {
    path.to_str()
        .map(str::to_owned)
        .ok_or_else(|| format!("{} is not UTF-8", path.display()))
}

/// Adds to what the task attached.
fn record(files_dir: &Path, uid: &str, entry: Attached) -> Result<(), String> {
    let dir = files::task_dir(files_dir, uid);
    std::fs::create_dir_all(&dir).map_err(|e| format!("creating {}: {e}", dir.display()))?;
    let mut all = attached(&dir)?;
    if !all.contains(&entry) {
        all.push(entry);
    }
    write_attached(&dir, &all)
}

/// Writes the record whole or not at all: a half-written one, as an agent
/// stopped midway would leave, could not be read to undo any of it.
fn write_attached(dir: &Path, all: &[Attached]) -> Result<(), String> {
    let path = dir.join(ATTACHED);
    let next = dir.join(format!("{ATTACHED}.next"));
    let text = serde_json::to_vec(all).map_err(|e| e.to_string())?;
    std::fs::write(&next, text).map_err(|e| format!("writing {}: {e}", next.display()))?;
    std::fs::rename(&next, &path).map_err(|e| format!("writing {}: {e}", path.display()))
}

/// What the task with directory `dir` attached.
fn attached(dir: &Path) -> Result<Vec<Attached>, String> {
    let path = dir.join(ATTACHED);
    match std::fs::read(&path) {
        Ok(text) => {
            serde_json::from_slice(&text).map_err(|e| format!("reading {}: {e}", path.display()))
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(e) => Err(format!("reading {}: {e}", path.display())),
    }
}

fn mount_nfs(sys: &dyn Sys, nfs: &NfsSource, dir: &Path) -> Result<String, String> {
    let path = path_str(dir)?;
    std::fs::create_dir_all(dir).map_err(|e| format!("creating {path}: {e}"))?;
    if sys
        .mounts(&path)
        .map_err(|e| e.to_string())?
        .contains(&path)
    {
        return Ok(path);
    }
    let server = if nfs.server.contains(':') {
        format!("[{}]", nfs.server)
    } else {
        nfs.server.clone()
    };
    // Set-user-ID files on it are not honoured, as for every mount the
    // namespace supplies.
    let options = if nfs.options.is_empty() {
        "nfsv4,nosuid".to_owned()
    } else {
        format!("{},nosuid", nfs.options.join(","))
    };
    let source = format!("{server}:{}", nfs.path);
    sys.mount_fs("nfs", &source, &path, &options)
        .map_err(|e| e.to_string())?;
    Ok(path)
}

/// Mounts the LUN at `dir`, unless there already; a mount there is not
/// taken as the LUN's if `fresh` (no task here records it).
fn mount_iscsi(
    sys: &dyn Sys,
    iscsi: &IscsiSource,
    dir: &Path,
    fresh: bool,
) -> Result<String, String> {
    let e = |e: legion_sys::Error| e.to_string();
    let path = path_str(dir)?;
    if sys.mounts(&path).map_err(e)?.contains(&path) {
        if !fresh {
            return Ok(path);
        }
        tracing::info!(%path, "unmounting a volume mount no task records");
        sys.unmount(&path).map_err(e)?;
    }
    sys.kld_load("iscsi_tcp").map_err(e)?;
    let session = |sys: &dyn Sys| -> Result<_, String> {
        Ok(sys
            .iscsi_sessions()
            .map_err(e)?
            .into_iter()
            .find(|s| s.target == iscsi.target))
    };
    if session(sys)?.is_none() {
        tracing::info!(target = %iscsi.target, portal = %iscsi.portal, "logging in to the iSCSI target");
        sys.iscsi_attach(&iscsi.portal, &iscsi.target).map_err(e)?;
    }
    let deadline = std::time::Instant::now() + ISCSI_WAIT;
    let (device, fs) = loop {
        let s = session(sys)?.ok_or("the iSCSI session went away")?;
        if s.connected()
            && let Some(device) = s.device(iscsi.lun)
        {
            let device = format!("/dev/{device}");
            // The session names its disk a moment before devfs has it.
            match sys.fs_type(&device) {
                Ok(fs) => break (device, fs),
                Err(err)
                    if err.to_string().contains("No such file or directory")
                        && std::time::Instant::now() <= deadline => {}
                Err(err) => return Err(e(err)),
            }
        } else if std::time::Instant::now() > deadline {
            let why = if !s.connected() {
                format!(
                    "not connected after {}s ({}; is iscsid running?)",
                    ISCSI_WAIT.as_secs(),
                    if s.failure.is_empty() {
                        &s.state
                    } else {
                        &s.failure
                    }
                )
            } else {
                format!("the target has no LUN {}", iscsi.lun)
            };
            return Err(format!("{}: {why}", iscsi.target));
        }
        std::thread::sleep(Duration::from_millis(250));
    };
    let fstype = match fs.as_deref() {
        Some(fs @ ("ext4" | "xfs" | "btrfs")) => fs,
        Some(other) => {
            return Err(format!(
                "LUN {} of {} holds {other}; Legion mounts ext4, xfs, or btrfs",
                iscsi.lun, iscsi.target
            ));
        }
        None => {
            return Err(format!(
                "LUN {} of {} holds no file system; format it first (e.g. mkfs.ext4)",
                iscsi.lun, iscsi.target
            ));
        }
    };
    // A node that went down using it leaves it unclean, which mounts
    // read-only at best: checked first, as boot checks its own.
    sys.fsck_preen(&device).map_err(e)?;
    std::fs::create_dir_all(dir).map_err(|e| format!("creating {path}: {e}"))?;
    sys.mount_fs(fstype, &device, &path, "nosuid").map_err(e)?;
    Ok(path)
}

fn mount_plugin(
    sys: &dyn Sys,
    program: &Path,
    dir: &Path,
    path: &str,
    input: &str,
) -> Result<String, String> {
    std::fs::create_dir_all(dir).map_err(|e| format!("creating {path}: {e}"))?;
    if sys
        .mounts(path)
        .map_err(|e| e.to_string())?
        .iter()
        .any(|m| m == path)
    {
        return Ok(path.to_owned());
    }
    let program = path_str(program)?;
    sys.run_program(&program, &["mount", path], input)
        .map_err(|e| match e {
            legion_sys::Error::NotFound(_) => format!("no volume plugin {program} on this node"),
            e => e.to_string(),
        })?;
    if !sys
        .mounts(path)
        .map_err(|e| e.to_string())?
        .iter()
        .any(|m| m == path)
    {
        return Err(format!("{program} mounted nothing at {path}"));
    }
    Ok(path.to_owned())
}

/// Undoes what a task attached, before its directory goes: plugins
/// unmount, and a volume used one node at a time that no other task here
/// uses any more is unmounted, detached and let go. An iSCSI target is
/// logged out of once no volume here, of any of its LUNs, is on it. An
/// error leaves the record, for the next teardown to finish.
pub(crate) async fn release<C: Control>(
    control: &C,
    sys: &Arc<dyn Sys>,
    p: &Places<'_>,
    uid: &str,
) -> Result<(), String> {
    let dir = files::task_dir(p.files_dir, uid);
    let mine = attached(&dir)?;
    if mine.is_empty() {
        return Ok(());
    }
    let _guard = p.lock.lock().await;
    // What the node's other tasks still use.
    let others: Vec<Attached> = files::present(p.files_dir)
        .into_iter()
        .filter(|other| other != uid)
        .flat_map(|other| attached(&files::task_dir(p.files_dir, &other)).unwrap_or_default())
        .collect();
    for (i, entry) in mine.iter().enumerate() {
        if let Err(e) = release_one(control, sys, p, entry, &others, &mine[i + 1..]).await {
            // What is undone already stays undone, and goes from the
            // record: another task here would still count it in use.
            if i > 0 {
                write_attached(&dir, &mine[i..])?;
            }
            return Err(e);
        }
    }
    let path = dir.join(ATTACHED);
    std::fs::remove_file(&path).map_err(|e| format!("removing {}: {e}", path.display()))
}

/// Undoes one thing a task attached; `others` is what the node's other
/// tasks attached, `rest` what this one attached after it.
async fn release_one<C: Control>(
    control: &C,
    sys: &Arc<dyn Sys>,
    p: &Places<'_>,
    entry: &Attached,
    others: &[Attached],
    rest: &[Attached],
) -> Result<(), String> {
    // Held by another task here: one that only claimed it holds the claim,
    // not the node's mount.
    let in_use = |entry: &Attached| others.iter().any(|o| o.volume() == entry.volume());
    let mounted = |entry: &Attached| {
        others
            .iter()
            .any(|o| o.volume() == entry.volume() && !matches!(o, Attached::Claimed { .. }))
    };
    let (namespace, volume) = entry.volume();
    let single = match entry {
        Attached::Claimed { .. } => true,
        Attached::Plugin {
            plugin,
            dir,
            namespace,
            volume,
            shared,
            options,
        } => {
            let (plugin, dir) = (plugin.clone(), dir.clone());
            let input = serde_json::json!({
                "namespace": namespace,
                "volume": volume,
                "options": options,
            })
            .to_string();
            crate::task::blocking(sys, move |sys| unmount_plugin(sys, &plugin, &dir, &input))
                .await?;
            !shared
        }
        Attached::Iscsi { target, .. } => {
            if !mounted(entry) {
                let path = path_str(&node_mount(p.volumes_dir, namespace, volume))?;
                let on_target =
                    |a: &Attached| matches!(a, Attached::Iscsi { target: t, .. } if t == target);
                let last = !others.iter().chain(rest).any(on_target);
                let target = target.clone();
                crate::task::blocking(sys, move |sys| {
                    let e = |e: legion_sys::Error| e.to_string();
                    if sys.mounts(&path).map_err(e)?.contains(&path) {
                        sys.unmount(&path).map_err(e)?;
                    }
                    if last {
                        tracing::info!(%target, "logging out of the iSCSI target");
                        sys.iscsi_detach(&target).map_err(e)?;
                    }
                    Ok::<(), String>(())
                })
                .await?;
            }
            true
        }
    };
    // Not while this task mounts it again further on, as a pod naming the
    // same plugin volume twice does.
    let again = rest.iter().any(|a| a.volume() == entry.volume());
    if single && !in_use(entry) && !again {
        control
            .release_volume(namespace, volume, p.node)
            .await
            .map_err(|e| format!("letting go of volume {volume}: {e}"))?;
    }
    Ok(())
}

fn unmount_plugin(sys: &dyn Sys, program: &str, dir: &str, input: &str) -> Result<(), String> {
    let mounted = |sys: &dyn Sys| -> Result<bool, String> {
        Ok(sys
            .mounts(dir)
            .map_err(|e| e.to_string())?
            .iter()
            .any(|m| m == dir))
    };
    match sys.run_program(program, &["unmount", dir], input) {
        Ok(_) => {}
        // Gone from the node: unmount it ourselves.
        Err(legion_sys::Error::NotFound(_)) => {
            tracing::warn!(program, "volume plugin missing; unmounting {dir} directly");
        }
        // Nothing to unmount (its mount failed, or an unmount went
        // through before), which a plugin may well refuse: done.
        Err(e) if !mounted(sys)? => {
            tracing::warn!(program, "unmounting {dir}: {e}; nothing is mounted there");
        }
        Err(e) => return Err(e.to_string()),
    }
    if mounted(sys)? {
        sys.unmount(dir).map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// Sets `dataset`'s quota (or grows a zvol's `volsize`) to the spec's size.
fn keep_quota(sys: &dyn Sys, dataset: &str, spec: &VolumeSpec) -> Result<(), String> {
    let found = sys.zfs_list(dataset).map_err(|e| e.to_string())?;
    let Some(ds) = found.into_iter().find(|d| d.name == dataset) else {
        return Ok(());
    };
    if ds.is_volume || spec.volume_mode.is_block() {
        if !ds.is_volume {
            return Err(format!("{dataset} is a filesystem, not a ZFS volume"));
        }
        // A zvol may grow, never shrink.
        if let Some(want) = spec.size.map(|b| b.0)
            && ds.volsize.is_none_or(|cur| want > cur)
        {
            sys.zfs_set(dataset, "volsize", &want.to_string())
                .map_err(|e| e.to_string())?;
        }
        return Ok(());
    }
    if ds.quota != spec.size.map(|b| b.0) {
        let quota = spec.size.map_or("none".to_owned(), |b| b.0.to_string());
        sys.zfs_set(dataset, "quota", &quota)
            .map_err(|e| e.to_string())?;
    }
    Ok(())
}

/// Brings the ZFS Volumes of tasks running here to their current sizes. A
/// claim by the node holding a ZFS Volume only reads it. Volumes the task
/// claimed one node at a time are passed over: they have no quota, and a
/// claim could outlast their release.
pub(crate) async fn keep_quotas<C: Control>(
    control: &C,
    sys: &Arc<dyn Sys>,
    p: &Places<'_>,
    assignments: &legion_api::dispatch::Assignments,
) {
    let Some(root) = p.zfs_root else { return };
    let mut seen = BTreeSet::new();
    for (uid, a) in assignments {
        if a.status.state != TaskState::Running {
            continue;
        }
        let Ok(held) = attached(&files::task_dir(p.files_dir, uid)) else {
            continue;
        };
        let namespace = a.key.namespace.as_str();
        for name in a
            .spec
            .pod
            .volumes
            .iter()
            .filter_map(|v| a.spec.volume_name(v))
        {
            if held
                .iter()
                .any(|h| h.volume() == (namespace, name.as_str()))
                || !seen.insert((namespace.to_owned(), name.clone()))
            {
                continue;
            }
            let dataset = dataset(root, namespace, &name);
            let _guard = p.lock.lock().await;
            match control
                .claim_volume(namespace, &name, p.node, &dataset)
                .await
            {
                Ok(VolumeClaim::Claimed(spec)) if spec.access() == Access::Local => {
                    let kept =
                        crate::task::blocking(sys, move |sys| keep_quota(sys, &dataset, &spec))
                            .await;
                    if let Err(e) = kept {
                        tracing::warn!("volume {namespace}/{name}: setting its size: {e}");
                    }
                }
                Ok(_) => {}
                Err(e) => tracing::debug!("volume {namespace}/{name}: reading its size: {e}"),
            }
        }
    }
}

/// Mounts `dataset`. A root with no mountpoint of its own (`mountpoint=none`,
/// as one made only to hold others) leaves nothing to inherit, which can't
/// be mounted: it goes where ZFS would put a dataset by default. Every
/// mount of a Volume goes through here: one received from another node (a
/// move, a restore) inherits as one made here does, and failed alike
/// (seen 2026-11-29: a move's switch-over stuck on "no mountpoint set").
pub(crate) fn mount(sys: &dyn Sys, dataset: &str) -> Result<(), String> {
    let listed = sys.zfs_list(dataset).map_err(|e| e.to_string())?;
    if let Some(ds) = listed.iter().find(|d| d.name == dataset) {
        // ZFS block volumes (zvols) have no mountpoint; GEOM exposes `/dev/zvol/<ds>`.
        if ds.is_volume {
            return Ok(());
        }
        if ds.mountpoint.is_none() {
            sys.zfs_set(dataset, "mountpoint", &format!("/{dataset}"))
                .map_err(|e| e.to_string())?;
        }
    }
    sys.zfs_mount(dataset).map_err(|e| e.to_string())
}

/// Drops a finished move's two snapshots (`FULL` + `LAST`), leaving a lone
/// `FULL` snapshot in place while a move is still under way.
fn drop_move_snapshots(sys: &dyn Sys, dataset: &str) -> Result<(), String> {
    let snaps = sys.zfs_snapshots(dataset).map_err(|e| e.to_string())?;
    let moves = [crate::transfer::FULL, crate::transfer::LAST];
    if moves.iter().all(|m| snaps.iter().any(|s| s == m)) {
        for m in moves {
            sys.zfs_destroy(&format!("{dataset}@{m}"), false)
                .map_err(|e| e.to_string())?;
        }
    }
    Ok(())
}

/// Creates the dataset (filesystem or zvol) if needed, keeps its quota or
/// volsize in line with the spec, and returns its mountpoint or `/dev/zvol/...`.
pub(crate) fn zfs(sys: &dyn Sys, dataset: &str, spec: &VolumeSpec) -> Result<String, String> {
    let existing = sys
        .zfs_list(dataset)
        .map_err(|e| e.to_string())?
        .into_iter()
        .find(|d| d.name == dataset);
    if spec.volume_mode.is_block() {
        match existing {
            Some(ds) if !ds.is_volume => {
                return Err(format!("{dataset} is a filesystem, not a ZFS volume"));
            }
            Some(_) => {}
            None => {
                let size = spec
                    .size
                    .ok_or_else(|| format!("{dataset}: a block volume needs a size"))?
                    .0;
                sys.zfs_create_zvol(dataset, size, spec.sparse, spec.volblocksize.map(|b| b.0))
                    .map_err(|e| e.to_string())?;
            }
        }
        keep_quota(sys, dataset, spec)?;
        drop_move_snapshots(sys, dataset)?;
        let device = format!("/dev/zvol/{dataset}");
        // GEOM creates `/dev/zvol/<dataset>` asynchronously after `zfs create -V`.
        let mut tries = 0;
        loop {
            match sys.fs_type(&device) {
                Ok(_) => break,
                Err(e) if e.to_string().contains("No such file or directory") && tries < 50 => {
                    tries += 1;
                    std::thread::sleep(Duration::from_millis(100));
                }
                Err(e) => return Err(format!("{device}: {e}")),
            }
        }
        return Ok(device);
    }
    if existing.is_some_and(|ds| ds.is_volume) {
        return Err(format!("{dataset} is a ZFS volume, not a filesystem"));
    }
    let quota = spec.size.map_or("none".to_owned(), |b| b.0.to_string());
    let props: &[(&str, &str)] = match spec.size {
        Some(_) => &[("quota", &quota)],
        None => &[],
    };
    sys.zfs_create(dataset, props).map_err(|e| e.to_string())?;
    keep_quota(sys, dataset, spec)?;
    // One received from another node may not be mounted yet.
    mount(sys, dataset)?;
    drop_move_snapshots(sys, dataset)?;
    let ds = sys
        .zfs_list(dataset)
        .map_err(|e| e.to_string())?
        .into_iter()
        .find(|d| d.name == dataset)
        .ok_or_else(|| format!("{dataset} missing after mounting it"))?;
    ds.mountpoint
        .ok_or_else(|| format!("{dataset} is not mounted"))
}

/// Takes an update's snapshot of a dataset, or returns it to one.
fn snapshot(sys: &dyn Sys, dataset: &str, step: &VolumeSnapshot) -> Result<(), String> {
    let e = |e: legion_sys::Error| e.to_string();
    let names = sys.zfs_snapshots(dataset).map_err(e)?;
    let at = |name: &str| format!("{dataset}@{name}");
    let taken = names.contains(&step.name);
    if step.restore {
        // Not there if returned to already, or if the update never reached
        // this task's ordinal (or the Volume has moved since).
        if taken {
            tracing::info!(dataset, snapshot = %step.name, "returning the volume to its snapshot");
            sys.zfs_rollback(&at(&step.name)).map_err(e)?;
            sys.zfs_destroy(&at(&step.name), false).map_err(e)?;
        }
    } else if !taken {
        for old in names.iter().filter(|n| n.starts_with(UPDATE_SNAPSHOT)) {
            sys.zfs_destroy(&at(old), false).map_err(e)?;
        }
        sys.zfs_snapshot(&at(&step.name)).map_err(e)?;
    }
    Ok(())
}

/// Creates (if needed) the persistent host directory for a local volume when
/// the agent runs with `--no-zfs`. Directory quotas (`spec.size`) are not
/// enforced on plain host filesystems.
fn local_volume(dir: &Path, name: &str, spec: &VolumeSpec) -> Result<String, String> {
    let path = path_str(dir)?;
    if let Some(size) = spec.size
        && !dir.exists()
    {
        tracing::debug!(
            volume = %name,
            path = %path,
            size = %size,
            "creating host directory volume (--no-zfs); size quota is not enforced"
        );
    }
    std::fs::create_dir_all(dir).map_err(|e| format!("creating {path}: {e}"))?;
    Ok(path)
}

/// Mounts a tmpfs any container user may write to, unless already there.
fn tmpfs(sys: &dyn Sys, dir: &Path, size: Option<u64>) -> Result<String, String> {
    let path = path_str(dir)?;
    std::fs::create_dir_all(dir).map_err(|e| format!("creating {path}: {e}"))?;
    let mounted = sys.mounts(&path).map_err(|e| e.to_string())?;
    if !mounted.contains(&path) {
        sys.mount_tmpfs(&path, size, 0o1777)
            .map_err(|e| e.to_string())?;
    }
    Ok(path)
}

/// The mounts of a container's `volumeMounts`.
pub(crate) fn mounts(c: &legion_api::service::Container, sources: &Sources) -> Vec<Mount> {
    c.volume_mounts
        .iter()
        .filter_map(|m| {
            let Some(Source::Dir(source)) = sources.get(&m.name) else {
                return None;
            };
            Some(Mount::nullfs(source, &m.path, m.read_only))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_volume_under_a_root_with_no_mountpoint_still_mounts() {
        let sys = legion_sys::FakeSys::new();
        sys.zfs_create("tank/legion", &[("mountpoint", "none")])
            .unwrap();
        let dataset = dataset("tank/legion", "shop", "db");
        let spec = VolumeSpec::default();
        assert_eq!(
            zfs(&sys, &dataset, &spec).unwrap(),
            "/tank/legion/volumes/shop/db"
        );
        // Used again, as after a restart.
        assert_eq!(
            zfs(&sys, &dataset, &spec).unwrap(),
            "/tank/legion/volumes/shop/db"
        );
    }

    /// A dataset received from another node (a move's switch-over, a
    /// restore) under a root with no mountpoint: mounted where ZFS would
    /// put it, as one made here is.
    #[test]
    fn a_received_volume_under_a_root_with_no_mountpoint_mounts() {
        let sys = legion_sys::FakeSys::new();
        sys.zfs_create("tank/legion", &[("mountpoint", "none")])
            .unwrap();
        let dataset = dataset("tank/legion", "shop", "db");
        sys.zfs_create(&dataset, &[]).unwrap();
        mount(&sys, &dataset).unwrap();
        let listed = sys.zfs_list(&dataset).unwrap();
        let d = listed.iter().find(|d| d.name == dataset).unwrap();
        assert_eq!(
            d.mountpoint.as_deref(),
            Some("/tank/legion/volumes/shop/db")
        );
    }

    #[test]
    fn records_are_replaced_whole() {
        let dir = tempfile::tempdir().unwrap();
        let entry = |volume: &str| Attached::Iscsi {
            namespace: "shop".into(),
            volume: volume.into(),
            target: "iqn.2026-10.lan.legion:block".into(),
            lun: Some(0),
        };
        write_attached(dir.path(), &[entry("a"), entry("b")]).unwrap();
        write_attached(dir.path(), &[entry("b")]).unwrap();
        assert_eq!(attached(dir.path()).unwrap(), [entry("b")]);
        // Nothing but the record is left.
        let names: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(names, [ATTACHED]);
    }

    #[test]
    fn block_volume_creates_zvol_grows_never_shrinks_and_skips_mount() {
        use legion_api::quantity::Bytes;
        use legion_api::volume::VolumeMode;

        let sys = legion_sys::FakeSys::new();
        sys.zfs_create("tank/legion", &[("mountpoint", "none")])
            .unwrap();
        let ds = dataset("tank/legion", "shop", "vm-data");
        let mut spec = VolumeSpec {
            size: Some(Bytes(64 << 20)),
            volume_mode: VolumeMode::Block,
            sparse: true,
            volblocksize: Some(Bytes(8192)),
            ..Default::default()
        };
        assert_eq!(zfs(&sys, &ds, &spec).unwrap(), format!("/dev/zvol/{ds}"));

        // `mount()` is a no-op on zvols (used by restore, move, and replica promote).
        mount(&sys, &ds).unwrap();

        // Growing updates volsize.
        spec.size = Some(Bytes(128 << 20));
        keep_quota(&sys, &ds, &spec).unwrap();
        let info = sys
            .zfs_list(&ds)
            .unwrap()
            .into_iter()
            .find(|d| d.name == ds)
            .unwrap();
        assert!(info.is_volume);
        assert_eq!(info.volsize, Some(128 << 20));
        assert_eq!(info.mountpoint, None);

        // Shrinking is never applied.
        spec.size = Some(Bytes(32 << 20));
        keep_quota(&sys, &ds, &spec).unwrap();
        let info = sys
            .zfs_list(&ds)
            .unwrap()
            .into_iter()
            .find(|d| d.name == ds)
            .unwrap();
        assert_eq!(info.volsize, Some(128 << 20));

        // Filesystem spec against an existing zvol is rejected.
        let fs_spec = VolumeSpec::default();
        assert!(zfs(&sys, &ds, &fs_spec).is_err());

        // Block spec against an existing filesystem is rejected.
        let fs_ds = dataset("tank/legion", "shop", "fs-data");
        sys.zfs_create(&fs_ds, &[]).unwrap();
        assert!(zfs(&sys, &fs_ds, &spec).is_err());
    }

    #[test]
    fn block_volume_transfers_and_restores_without_mounting() {
        use legion_api::quantity::Bytes;
        use legion_api::volume::VolumeMode;

        let from = legion_sys::FakeSys::new();
        let to = legion_sys::FakeSys::new();
        from.zfs_create("tank/legion", &[]).unwrap();
        to.zfs_create("tank/legion/volumes/shop", &[]).unwrap();
        let ds = dataset("tank/legion", "shop", "vm-disk");
        let spec = VolumeSpec {
            size: Some(Bytes(64 << 20)),
            volume_mode: VolumeMode::Block,
            ..Default::default()
        };
        zfs(&from, &ds, &spec).unwrap();
        from.zfs_snapshot(&format!("{ds}@legion-backup-1")).unwrap();

        let mut stream = Vec::new();
        from.zfs_send(&format!("{ds}@legion-backup-1"), None, &mut stream)
            .unwrap();
        let lock = tokio::sync::Mutex::new(());
        crate::transfer::restore(&to, &lock, &ds, &mut stream.as_slice()).unwrap();

        let info = to
            .zfs_list(&ds)
            .unwrap()
            .into_iter()
            .find(|d| d.name == ds)
            .unwrap();
        assert!(info.is_volume);
        assert_eq!(info.volsize, Some(64 << 20));
        assert_eq!(zfs(&to, &ds, &spec).unwrap(), format!("/dev/zvol/{ds}"));
    }

    #[tokio::test]
    async fn no_zfs_local_volumes_create_persistent_dirs_and_reject_zfs_only_features() {
        use std::sync::Mutex;
        use std::time::Duration;

        use legion_api::quantity::Bytes;
        use legion_api::task::{TaskSpec, VolumeSnapshot};
        use legion_api::volume::{Replica, SnapshotSchedule};
        use legion_api::{Kind, ObjectKey};
        use tokio::sync::{mpsc, watch};

        struct FakeVolControl {
            spec: Mutex<VolumeSpec>,
            claimed: Mutex<Vec<(String, String, String, String)>>,
        }

        impl Control for FakeVolControl {
            async fn register(
                &self,
                _: &str,
                _: &legion_api::node::NodeStatus,
            ) -> Result<crate::control::Registration, crate::control::ControlError> {
                unreachable!()
            }
            fn assignments(&self, _: &str) -> watch::Receiver<crate::control::Assignments> {
                unreachable!()
            }
            fn endpoints(&self) -> watch::Receiver<crate::control::Endpoints> {
                unreachable!()
            }
            fn peers(&self) -> watch::Receiver<crate::control::Peers> {
                unreachable!()
            }
            fn policies(&self) -> watch::Receiver<Option<crate::control::Policies>> {
                unreachable!()
            }
            fn routes(&self) -> watch::Receiver<crate::control::Routes> {
                unreachable!()
            }
            async fn report(
                &self,
                _: &ObjectKey,
                _: &str,
                _: &legion_api::task::TaskStatus,
            ) -> Result<(), crate::control::ControlError> {
                unreachable!()
            }
            async fn claim_volume(
                &self,
                namespace: &str,
                name: &str,
                node: &str,
                dataset: &str,
            ) -> Result<VolumeClaim, crate::control::ControlError> {
                self.claimed.lock().unwrap().push((
                    namespace.to_owned(),
                    name.to_owned(),
                    node.to_owned(),
                    dataset.to_owned(),
                ));
                Ok(VolumeClaim::Claimed(Box::new(
                    self.spec.lock().unwrap().clone(),
                )))
            }
            async fn release_volume(
                &self,
                _: &str,
                _: &str,
                _: &str,
            ) -> Result<(), crate::control::ControlError> {
                Ok(())
            }
            async fn data(
                &self,
                _: &str,
                _: Kind,
                _: &str,
            ) -> Result<Option<Vec<u8>>, crate::control::ControlError> {
                unreachable!()
            }
            async fn heartbeat(
                &self,
                _: &str,
                _: Vec<(String, legion_api::dispatch::TaskUsage)>,
                _: Vec<(std::net::Ipv4Addr, String)>,
                _: Option<legion_api::dispatch::NodeTelemetry>,
                _: Option<Vec<legion_api::node::HostLack>>,
                _: Option<legion_api::node::HostReport>,
                _: Vec<legion_api::replication::MemberReport>,
                _: Option<Vec<legion_api::dispatch::ServiceIngressMetrics>>,
                _: Option<Vec<legion_api::logsink::LogSinkReport>>,
            ) -> Result<Duration, crate::control::ControlError> {
                unreachable!()
            }
            fn sessions(&self, _: &str) -> mpsc::Receiver<crate::control::Offer> {
                unreachable!()
            }
        }

        let tmp = tempfile::tempdir().unwrap();
        let files_dir = tmp.path().join("tasks");
        let volumes_dir = tmp.path().join("run-volumes");
        let local_vols = tmp.path().join("volumes");
        let plugin_dir = tmp.path().join("plugins");
        let lock = tokio::sync::Mutex::new(());
        let sys: Arc<dyn Sys> = Arc::new(legion_sys::FakeSys::new());

        let places = Places {
            node: "n1",
            zfs_root: None,
            local_volumes_dir: Some(&local_vols),
            files_dir: &files_dir,
            volumes_dir: &volumes_dir,
            plugin_dir: &plugin_dir,
            lock: &lock,
        };

        let assignment = |snapshot: Option<VolumeSnapshot>, claim: bool| {
            let vol = if claim {
                serde_json::json!({ "name": "data", "claim": {} })
            } else {
                serde_json::json!({ "name": "data", "volume": { "name": "pgdata" } })
            };
            let mut spec: TaskSpec = serde_json::from_value(serde_json::json!({
                "service": "db",
                "serviceUid": "svc-1",
                "serviceGeneration": 1,
                "slot": 0,
                "stateful": claim,
                "node": "n1",
                "pod": {
                    "volumes": [vol],
                    "containers": [{
                        "name": "db",
                        "image": "pg:16",
                        "volumeMounts": [{
                            "name": "data",
                            "path": "/var/lib/postgresql/data"
                        }]
                    }]
                }
            }))
            .unwrap();
            spec.snapshot = snapshot;
            Assignment {
                key: ObjectKey::new(Kind::Task, "shop", "db-0-1"),
                uid: "uid-1".into(),
                spec,
                status: Default::default(),
                labels: BTreeMap::new(),
            }
        };

        // Plain volume with size succeeds, claims with its host path, and creates a persistent dir.
        let control = FakeVolControl {
            spec: Mutex::new(VolumeSpec {
                size: Some(Bytes(10 << 30)),
                ..Default::default()
            }),
            claimed: Mutex::new(Vec::new()),
        };
        let sources = prepare(&control, &sys, &places, &assignment(None, false))
            .await
            .ok()
            .expect("plain local volume prepares");
        let expected_path = local_vols.join("shop").join("pgdata");
        assert!(expected_path.is_dir());
        assert_eq!(
            sources.get("data"),
            Some(&Source::Dir(expected_path.to_str().unwrap().to_owned()))
        );
        {
            let claimed = control.claimed.lock().unwrap();
            assert_eq!(claimed.len(), 1);
            assert_eq!(claimed[0].3, expected_path.to_str().unwrap());
        }

        // Data written to the directory persists across re-prepares.
        std::fs::write(expected_path.join("PG_VERSION"), "16").unwrap();
        prepare(&control, &sys, &places, &assignment(None, false))
            .await
            .ok()
            .expect("re-prepare preserves directory");
        assert_eq!(
            std::fs::read_to_string(expected_path.join("PG_VERSION")).unwrap(),
            "16"
        );

        // ZFS-only features are cleanly rejected on --no-zfs nodes.
        for (bad_spec, expected_msg) in [
            (
                VolumeSpec {
                    replica: Some(Replica::default()),
                    ..Default::default()
                },
                "replica requires ZFS",
            ),
            (
                VolumeSpec {
                    snapshots: vec![SnapshotSchedule {
                        every: legion_api::quantity::Duration::from_secs(3600),
                        keep: 6,
                    }],
                    ..Default::default()
                },
                "snapshots requires ZFS",
            ),
            (
                VolumeSpec {
                    backup: Some(legion_api::backup::BackupSchedule {
                        target: "offsite".into(),
                        every: legion_api::quantity::Duration::from_secs(3600),
                        keep: 7,
                    }),
                    ..Default::default()
                },
                "backup requires ZFS",
            ),
        ] {
            *control.spec.lock().unwrap() = bad_spec;
            let err = prepare(&control, &sys, &places, &assignment(None, false)).await;
            match err {
                Err(Error::Rejected(msg)) => assert!(msg.contains(expected_msg), "{msg}"),
                Err(Error::Failed(msg)) => panic!("expected Rejected, got Failed: {msg}"),
                Ok(_) => panic!("expected rejection for {expected_msg}"),
            }
        }

        // update.snapshot on a stateful claim is rejected before claiming.
        *control.spec.lock().unwrap() = VolumeSpec::default();
        let before = control.claimed.lock().unwrap().len();
        let snap = VolumeSnapshot {
            name: "legion-update-1".into(),
            restore: false,
        };
        match prepare(&control, &sys, &places, &assignment(Some(snap), true)).await {
            Err(Error::Rejected(msg)) => {
                assert!(msg.contains("update.snapshot requires ZFS"), "{msg}")
            }
            Err(Error::Failed(msg)) => panic!("expected Rejected, got Failed: {msg}"),
            Ok(_) => panic!("expected rejection for update.snapshot"),
        }
        assert_eq!(
            control.claimed.lock().unwrap().len(),
            before,
            "update.snapshot must reject before claiming"
        );

        // Without zfs_root OR local_volumes_dir, ZFS volumes are still rejected as before.
        let neither = Places {
            local_volumes_dir: None,
            ..places
        };
        match prepare(&control, &sys, &neither, &assignment(None, false)).await {
            Err(Error::Rejected(msg)) => {
                assert!(msg.contains("no ZFS dataset for volumes"), "{msg}")
            }
            Err(Error::Failed(msg)) => panic!("expected Rejected, got Failed: {msg}"),
            Ok(_) => {
                panic!("expected rejection when neither zfs_root nor local_volumes_dir is set")
            }
        }
    }
}
