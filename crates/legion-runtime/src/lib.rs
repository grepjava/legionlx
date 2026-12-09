//! The container runtime calls Legion's agent makes, and what they take
//! and give: `legion_jail::JailRuntime` in production,
//! `legion_agent::fake::FakeRuntime` in tests. A crate of its own, so that
//! a runtime (and what uses one, such as `legion local`) needs no agent.

use std::future::Future;
use std::time::Duration;

use std::collections::BTreeMap;

use bytes::Bytes;
use futures::stream::BoxStream;

pub mod fence;
pub mod supervise;

pub trait Runtime: Send + Sync + 'static {
    /// Whether the node has the image `reference` names and `user` (a
    /// namespace) may use it without asking its registry: it was pulled
    /// without credentials, loaded onto the node, or pulled for `user`.
    fn image_usable(
        &self,
        reference: &str,
        user: &str,
    ) -> impl Future<Output = Result<bool>> + Send;
    /// The digest of the manifest the node holds for `reference`, once
    /// pulled or loaded: for an image of several platforms, the one for this
    /// node's. `None` from a runtime that doesn't say.
    fn image_digest(&self, reference: &str) -> impl Future<Output = Result<Option<String>>> + Send {
        let _ = reference;
        async { Ok(None) }
    }
    /// The OS of the image the node holds for `reference` (`freebsd`,
    /// `linux`), once pulled or loaded. `None` from a runtime that doesn't
    /// say.
    fn image_os(&self, reference: &str) -> impl Future<Output = Result<Option<String>>> + Send {
        let _ = reference;
        async { Ok(None) }
    }
    /// Pulls `reference` for `user`, with the login in `logins` for its
    /// registry if there is one.
    fn pull(
        &self,
        reference: &str,
        user: &str,
        logins: &[Login],
    ) -> impl Future<Output = Result<()>> + Send;
    fn create(&self, spec: &ContainerSpec) -> impl Future<Output = Result<String>> + Send;
    fn start(&self, id: &str) -> impl Future<Output = Result<()>> + Send;
    /// Stops a container; one paused is resumed first, so that it gets
    /// its stop signal and the grace to act on it.
    fn stop(&self, id: &str, timeout: Duration) -> impl Future<Output = Result<()>> + Send;
    /// Freezes a running container where it is: every process of a jail
    /// stopped (`SIGSTOP`), a VM's virtual CPUs held. Pausing one paused is
    /// nothing; a runtime that cannot pause says so.
    fn pause(&self, id: &str) -> impl Future<Output = Result<()>> + Send {
        let _ = id;
        async { Err(Error::Failed("this runtime cannot pause containers".into())) }
    }
    /// Lets a paused container run on (`SIGCONT`); one not paused is fine.
    fn resume(&self, id: &str) -> impl Future<Output = Result<()>> + Send {
        let _ = id;
        async { Err(Error::Failed("this runtime cannot pause containers".into())) }
    }
    fn remove(&self, id: &str) -> impl Future<Output = Result<()>> + Send;
    fn inspect(&self, id: &str) -> impl Future<Output = Result<ContainerInspect>> + Send;
    fn wait(&self, id: &str) -> impl Future<Output = Result<i32>> + Send;
    /// Runs a command in a running container and collects its output.
    fn exec(&self, id: &str, cmd: &[String]) -> impl Future<Output = Result<ExecOutput>> + Send;
    /// As `exec`, with `input` as the command's standard input.
    fn exec_input(
        &self,
        id: &str,
        cmd: &[String],
        input: &[u8],
    ) -> impl Future<Output = Result<ExecOutput>> + Send {
        let _ = (id, cmd, input);
        async { Err(Error::Failed("this runtime gives an exec no input".into())) }
    }
    /// Gives a created container's command `input` as its standard input
    /// (otherwise empty), before it is started.
    fn set_input(&self, id: &str, input: &[u8]) -> impl Future<Output = Result<()>> + Send {
        let _ = (id, input);
        async {
            Err(Error::Failed(
                "this runtime gives a container no input".into(),
            ))
        }
    }
    /// Starts a command in a running container with its output streamed
    /// and, with `stdin`, its input from the caller.
    fn exec_attach(
        &self,
        id: &str,
        cmd: &[String],
        stdin: bool,
        tty: bool,
    ) -> impl Future<Output = Result<Attached>> + Send;
    fn exec_resize(
        &self,
        exec_id: &str,
        width: u16,
        height: u16,
    ) -> impl Future<Output = Result<()>> + Send;
    /// The exit code of an attached exec whose output has ended.
    fn exec_exit_code(&self, exec_id: &str) -> impl Future<Output = Result<i32>> + Send;
    /// Lets go of an attached exec, however its caller ended: its exit code
    /// is no longer wanted, and a terminal's last descriptor closes, which
    /// hangs the terminal up. One already gone is fine.
    fn exec_release(&self, exec_id: &str) -> impl Future<Output = ()> + Send;
    /// A container's output; with `follow`, until it stops.
    fn logs(
        &self,
        id: &str,
        follow: bool,
        tail: Option<usize>,
    ) -> impl Future<Output = Result<BoxStream<'static, Result<Chunk>>>> + Send;
    fn list(
        &self,
        labels: &[(&str, &str)],
    ) -> impl Future<Output = Result<Vec<ContainerSummary>>> + Send;
    /// Container events from now on, for containers carrying every label.
    fn events(
        &self,
        labels: &[(&str, &str)],
    ) -> impl Future<Output = Result<BoxStream<'static, Result<Event>>>> + Send;

    /// Images cached in this node's local image store.
    fn cached_images(&self) -> impl Future<Output = Result<Vec<CachedImage>>> + Send {
        async { Ok(Vec::new()) }
    }

    /// Removes `reference` from this node's local image store; returns true
    /// if the reference was present.
    fn remove_image(&self, reference: &str) -> impl Future<Output = Result<bool>> + Send {
        let _ = reference;
        async { Ok(false) }
    }

    /// Prunes unreferenced layers and blobs in this node's local image store;
    /// returns how many layers were removed.
    fn prune_images(&self) -> impl Future<Output = Result<u64>> + Send {
        async { Ok(0) }
    }

    /// Pushes local image `query` to `target` (`registry/repo:tag`), returning
    /// the pushed manifest's `sha256:...` digest.
    fn push_image(
        &self,
        query: &str,
        target: &str,
        logins: &[Login],
    ) -> impl Future<Output = Result<String>> + Send {
        let _ = (query, target, logins);
        async { Err(Error::Failed("pushing images is not supported".to_owned())) }
    }

    /// Exports local image `query` as an OCI/Docker `.tar` archive at `out`.
    fn export_image(
        &self,
        query: &str,
        name: Option<&str>,
        out: &std::path::Path,
    ) -> impl Future<Output = Result<CachedImage>> + Send {
        let _ = (query, name, out);
        async {
            Err(Error::Failed(
                "exporting images is not supported".to_owned(),
            ))
        }
    }

    /// The host's path to container `id`'s root file system, its Volumes'
    /// mounts in it; `None` where its files cannot be reached so.
    fn root(&self, id: &str) -> impl Future<Output = Result<Option<std::path::PathBuf>>> + Send {
        let _ = id;
        async { Ok(None) }
    }

    /// The FreeBSD packages local image `query` holds, as `name`, `version`
    /// (what `pkg query` says of its files); `None` when the store has no
    /// such image, empty when it has no package database.
    fn image_packages(
        &self,
        query: &str,
    ) -> impl Future<Output = Result<Option<Vec<(String, String)>>>> + Send {
        let _ = query;
        async { Ok(None) }
    }

    /// What local image `query` is: its config, as JSON, and its layers'
    /// compressed sizes where the store keeps them. `None` when the store
    /// has no such image.
    fn image_details(
        &self,
        query: &str,
    ) -> impl Future<Output = Result<Option<ImageDetails>>> + Send {
        let _ = query;
        async { Ok(None) }
    }

    /// Loads an OCI/Docker `.tar` archive at `archive` into the node's store.
    fn load_image(
        &self,
        archive: &std::path::Path,
        reference: Option<&str>,
    ) -> impl Future<Output = Result<CachedImage>> + Send {
        let _ = (archive, reference);
        async { Err(Error::Failed("loading images is not supported".to_owned())) }
    }
}

/// A local image's config and layer sizes, for showing how it was built.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ImageDetails {
    /// The image config, as JSON.
    pub config: String,
    /// The compressed layers' sizes, bottom first; empty where the store
    /// keeps no blobs.
    pub layer_sizes: Vec<u64>,
}

/// An image held in a node's local image store.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CachedImage {
    pub reference: String,
    pub digest: String,
    pub os: String,
    pub arch: String,
    pub layers: u32,
}

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// No such container, image or exec session.
    #[error("{0}")]
    NotFound(String),
    /// The container is in the wrong state for the call, e.g. exec in a
    /// stopped one.
    #[error("{0}")]
    WrongState(String),
    #[error("{0}")]
    Failed(String),
    #[error("pulling {image}: {message}")]
    Pull { image: String, message: String },
    /// The image offers nothing for this node's platform (OS and
    /// architecture); nodes of another may run it.
    #[error("pulling {image}: {message}")]
    Platform { image: String, message: String },
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

impl Error {
    pub fn is_not_found(&self) -> bool {
        matches!(self, Error::NotFound(_))
    }

    pub fn is_wrong_state(&self) -> bool {
        matches!(self, Error::WrongState(_))
    }
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// A registry account, from a pod's `imagePullSecrets`.
pub use legion_api::login::Login;

/// A container to create.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ContainerSpec {
    pub name: String,
    pub image: String,
    /// Replaces the image's entrypoint (and then its command).
    pub entrypoint: Vec<String>,
    /// Replaces the image's command.
    pub command: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub work_dir: Option<String>,
    pub user: Option<String>,
    pub hostname: Option<String>,
    pub labels: BTreeMap<String, String>,
    /// How to make its jail (see `legion_agent::pod`).
    pub annotations: BTreeMap<String, String>,
    pub mounts: Vec<Mount>,
    /// Seconds between the stop signal and killing it.
    pub stop_timeout: Option<u64>,
    /// Resource limits enforced via Linux cgroups v2 and RLIMIT_NOFILE.
    pub limits: ResourceLimits,
}

/// Container resource limits applied by the OCI runtime (cgroups v2 + rlimits).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ResourceLimits {
    /// Hard memory limit in bytes (`memory.max`).
    pub memory_bytes: Option<u64>,
    /// CPU quota in microseconds per `cpu_period_us` (`cpu.max`).
    pub cpu_quota_us: Option<u64>,
    /// CPU period in microseconds (defaults to 100_000 when quota is set).
    pub cpu_period_us: Option<u64>,
    /// Maximum number of processes/threads (`pids.max`).
    pub pids_max: Option<u64>,
    /// Open file descriptors limit (`RLIMIT_NOFILE`).
    pub openfiles: Option<u64>,
    /// Allowed CPUs list (`cpuset.cpus`, e.g. `"0-3,6"`).
    pub cpuset_cpus: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Mount {
    pub destination: String,
    /// `nullfs`.
    pub kind: String,
    pub source: String,
    /// `ro` for read-only.
    pub options: Vec<String>,
}

impl Mount {
    pub fn bind(source: &str, destination: &str, read_only: bool) -> Self {
        Mount {
            destination: destination.to_owned(),
            kind: "bind".to_owned(),
            source: source.to_owned(),
            options: if read_only {
                vec!["ro".to_owned()]
            } else {
                Vec::new()
            },
        }
    }

    pub fn nullfs(source: &str, destination: &str, read_only: bool) -> Self {
        Mount {
            destination: destination.to_owned(),
            kind: "nullfs".to_owned(),
            source: source.to_owned(),
            options: if read_only {
                vec!["ro".to_owned()]
            } else {
                Vec::new()
            },
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ContainerSummary {
    pub id: String,
    pub names: Vec<String>,
    pub image: String,
    pub labels: BTreeMap<String, String>,
    /// `created`, `running` or `exited`.
    pub state: String,
    pub exit_code: i32,
    pub exited: bool,
    pub pid: i64,
}

impl ContainerSummary {
    pub fn name(&self) -> &str {
        self.names.first().map_or("", String::as_str)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ContainerInspect {
    pub id: String,
    pub name: String,
    pub state: ContainerState,
    pub config: ContainerConfig,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ContainerState {
    pub status: String,
    pub running: bool,
    pub pid: i64,
    /// Its jail's id while it runs; 0 otherwise, or where there is none.
    pub jid: u32,
    pub exit_code: i32,
    pub oom_killed: bool,
    pub started_at: String,
    pub finished_at: String,
    /// Relative cgroup v2 path when running under cgroups v2.
    pub cgroup: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ContainerConfig {
    pub labels: BTreeMap<String, String>,
    pub annotations: BTreeMap<String, String>,
}

/// Something that happened to a container.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Event {
    /// `container`.
    pub kind: String,
    /// `died`, ...
    pub action: String,
    pub actor: Actor,
    pub time_nano: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Actor {
    pub id: String,
    /// The container's labels, its `name`, and on `died` its
    /// `containerExitCode`.
    pub attributes: BTreeMap<String, String>,
}

impl Event {
    pub fn exit_code(&self) -> Option<i32> {
        self.actor.attributes.get("containerExitCode")?.parse().ok()
    }
}

/// Output of a finished exec.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExecOutput {
    pub exit_code: i32,
    pub stdout: Vec<u8>,
    pub stderr: Vec<u8>,
}

/// Which stream a piece of output came from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Output {
    Stdout,
    Stderr,
}

/// A piece of container output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Chunk {
    pub stream: Output,
    pub data: Bytes,
    /// When it was written, where the runtime keeps that (a log read back);
    /// `None` for output as it comes (an exec, an attach).
    pub at: Option<std::time::SystemTime>,
}

/// A process started by [`Runtime::exec_attach`].
pub struct Attached {
    /// The exec session, for [`Runtime::exec_resize`] and
    /// [`Runtime::exec_exit_code`].
    pub id: String,
    /// What the process writes; ends when it exits.
    pub output: BoxStream<'static, Result<Chunk>>,
    /// Its stdin, when asked for; shutting it down closes stdin.
    pub stdin: Option<std::pin::Pin<Box<dyn tokio::io::AsyncWrite + Send>>>,
}

impl std::fmt::Debug for Attached {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Attached")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}
