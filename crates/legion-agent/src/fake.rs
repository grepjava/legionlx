//! An in-memory [`Runtime`] for tests. It behaves like the jail runtime
//! where the agent depends on it: starting a container creates its jail in
//! a [`FakeSys`] (with a VNET when the infra annotation asks for one, as a
//! child of the infra jail when `parentJail` is set), a stopped container's
//! jail goes away, stopping the infra jail kills the pod, and every death
//! is reported as a `died` event carrying the container's labels. To keep
//! the agent honest it is less kind than the jail runtime: the rctl rules
//! a container's jail has as it starts are recorded, for checking they
//! were there before it ran, and a
//! child jail gets loose parameters (raw sockets, chflags,
//! `enforce_statfs=1`), then those of the `legion.jail` annotation, unless
//! [`FakeRuntime::skip_jail_hook`]. As in the kernel, one that asks for more
//! than its parent has does not start. Exec runs nothing: each container answers with the exit code
//! set by [`FakeRuntime::set_exec`], 0 by default. An attached exec of
//! `cat` echoes its stdin; any other command prints itself and the
//! terminal size, if it has one. Logs are what [`FakeRuntime::log`] wrote.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use crate::runtime::{
    Actor, Attached, Chunk, ContainerConfig, ContainerInspect, ContainerSpec, ContainerState,
    ContainerSummary, Error, Event, ExecOutput, Output, Result,
};
use bytes::Bytes;
use futures::StreamExt;
use futures::stream::BoxStream;
use legion_sys::FakeSys;
use tokio::sync::broadcast;

use crate::pod::{
    ANNOTATION_JAIL, ANNOTATION_MLOCK, ANNOTATION_PARENT, ANNOTATION_VNET, LABEL_ROLE, child_jail,
};
use crate::runtime::{Login, Runtime};

/// What `child` asks for that `parent` does not have, which FreeBSD refuses.
fn beyond_parent(parent: &ContainerSpec, child: &ContainerSpec) -> Option<&'static str> {
    let params = |s: &ContainerSpec| -> BTreeMap<String, String> {
        let asked = s.annotations.get(ANNOTATION_JAIL);
        asked
            .map(String::as_str)
            .unwrap_or_default()
            .split_whitespace()
            .filter_map(|p| p.split_once('='))
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect()
    };
    let (theirs, ours) = (params(parent), params(child));
    let has = |p: &BTreeMap<String, String>, k: &str| p.get(k).is_some_and(|v| v == "true");
    let statfs = |p: &BTreeMap<String, String>| {
        let level = p.get("enforce_statfs").and_then(|v| v.parse::<u8>().ok());
        level.unwrap_or(legion_api::security::ENFORCE_STATFS)
    };
    let mlock = |s: &ContainerSpec| s.annotations.contains_key(ANNOTATION_MLOCK);
    ["allow.raw_sockets", "allow.chflags"]
        .into_iter()
        .find(|k| has(&ours, k) && !has(&theirs, k))
        .or((statfs(&ours) < statfs(&theirs)).then_some("enforce_statfs"))
        .or((mlock(child) && !mlock(parent)).then_some("allow.mlock"))
}

pub struct FakeRuntime {
    sys: Arc<FakeSys>,
    state: Arc<Mutex<State>>,
    events: broadcast::Sender<Event>,
}

#[derive(Default)]
struct State {
    images: BTreeSet<String>,
    /// Where each container's root is made: `<dir>/<id>`.
    roots: Option<std::path::PathBuf>,
    /// Pulls of these fail.
    unpullable: BTreeSet<String>,
    /// Containers, by name, that fail to start.
    unstartable: BTreeSet<String>,
    /// Removing containers fails.
    unremovable: bool,
    /// Listing containers fails.
    unlistable: bool,
    /// Images for another platform than this node's.
    foreign: BTreeSet<String>,
    /// Images that are Linux's.
    linux: BTreeSet<String>,
    /// Images pulled only with this account (username, password), and who
    /// pulled them.
    private: BTreeMap<String, ((String, String), BTreeSet<String>)>,
    next_id: u64,
    containers: BTreeMap<String, Container>,
    /// Ignore the VNET annotation, as a runtime without support would.
    ignore_vnet: bool,
    /// Ignore the `legion.jail` annotation, as a runtime that does not set
    /// a jail's parameters would.
    no_hook: bool,
    /// Exit code of init containers, which exit as soon as they start.
    init_exit_code: i32,
    /// Init containers run until stopped instead.
    hold_init: bool,
    created: usize,
    /// Exit code of exec in containers, by container name.
    exec: BTreeMap<String, i32>,
    execs: usize,
    /// Output so far, by container name.
    logs: BTreeMap<String, Vec<Chunk>>,
    /// Containers, by name, whose output is not found, as if removed just
    /// after being listed.
    logs_gone: BTreeSet<String>,
    /// Attached execs: their exit code once done, and terminal size.
    sessions: BTreeMap<String, Session>,
    /// One for each exec's stdin given out, gone once it is dropped.
    stdin: Vec<std::sync::Weak<()>>,
    /// Events held back, while holding them, as a slow event stream would.
    held: Option<Vec<Event>>,
    /// The network policy anchor's rules as each container (by name) last
    /// started.
    policy_at_start: BTreeMap<String, String>,
    /// The rctl rules of each container's (by name) jail as it last
    /// started.
    rules_at_start: BTreeMap<String, Vec<String>>,
    /// The code a stop leaves, by container name, as of a process that
    /// catches SIGTERM; 143 for the rest.
    stop_codes: BTreeMap<String, i32>,
    /// Containers, by name, whose stops fail, leaving them running.
    unstoppable: BTreeSet<String>,
    /// How long stops of containers, by name, take, as a grace period
    /// would.
    stop_delays: BTreeMap<String, Duration>,
    /// Containers, by name, whose removal fails.
    unremovable_names: BTreeSet<String>,
    /// Each container's standard input, by id (`set_input`).
    inputs: BTreeMap<String, Vec<u8>>,
    /// What answers a replication plugin's calls, run with input or as a
    /// container given input.
    plugin: Option<FakePlugin>,
    /// Plugin calls so far: the container's name, the operation and the
    /// request.
    plugin_calls: Vec<(String, String, Vec<u8>)>,
}

/// A scripted plugin's exit code for a call run as a container that has
/// written its output and runs on, until ended (`exit`).
pub const PLUGIN_RUNS_ON: i32 = i32::MIN;

/// A scripted plugin: the operation and request to the exit code, output
/// and error output.
pub type FakePlugin = Arc<dyn Fn(&str, &[u8]) -> (i32, String, String) + Send + Sync>;

/// An attached exec's view of its session.
struct SessionHandle {
    runtime: Arc<Mutex<State>>,
    exec_id: String,
}

impl SessionHandle {
    fn with<T>(&self, f: impl FnOnce(&mut Session) -> T) -> Option<T> {
        let mut s = self.runtime.lock().unwrap_or_else(|e| e.into_inner());
        s.sessions.get_mut(&self.exec_id).map(f)
    }

    fn size(&self) -> Option<(u16, u16)> {
        self.with(|s| s.size).flatten()
    }

    fn exited(&self, code: i32) {
        self.with(|s| s.exit_code = Some(code));
    }
}

#[derive(Debug, Default)]
struct Session {
    exit_code: Option<i32>,
    size: Option<(u16, u16)>,
}

#[derive(Debug, Clone)]
struct Container {
    spec: ContainerSpec,
    running: bool,
    /// Frozen by a pause, until resumed or stopped.
    paused: bool,
    exit_code: i32,
    starts: u32,
    /// When it last started, in seconds since the epoch, as a runtime
    /// records it.
    started_at: i64,
    jail: Option<String>,
}

/// An exec's stdin, whose token goes when it is dropped.
struct Stdin {
    input: tokio::io::DuplexStream,
    _token: Arc<()>,
}

impl tokio::io::AsyncWrite for Stdin {
    fn poll_write(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
        buf: &[u8],
    ) -> std::task::Poll<std::io::Result<usize>> {
        std::pin::Pin::new(&mut self.input).poll_write(cx, buf)
    }

    fn poll_flush(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.input).poll_flush(cx)
    }

    fn poll_shutdown(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<std::io::Result<()>> {
        std::pin::Pin::new(&mut self.input).poll_shutdown(cx)
    }
}

impl Container {
    fn state(&self) -> &'static str {
        match (self.running, self.starts) {
            (true, _) => "running",
            (false, 0) => "created",
            (false, _) => "exited",
        }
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

impl FakeRuntime {
    pub fn new(sys: Arc<FakeSys>) -> Self {
        FakeRuntime {
            sys,
            state: Default::default(),
            events: broadcast::channel(1024).0,
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn state_handle(&self) -> Arc<Mutex<State>> {
        self.state.clone()
    }

    /// Whether the running container named `name` is paused.
    pub fn paused(&self, name: &str) -> bool {
        self.state()
            .containers
            .values()
            .any(|c| c.spec.name == name && c.running && c.paused)
    }

    fn set_paused(&self, id: &str, paused: bool) -> Result<()> {
        let mut s = self.state();
        let Some(c) = s.containers.get_mut(id) else {
            return Err(api(404, "no such container"));
        };
        if !c.running {
            return Err(api(409, "container state improper"));
        }
        c.paused = paused;
        Ok(())
    }

    pub fn add_image(&self, reference: &str) {
        self.state().images.insert(reference.to_owned());
    }

    /// Gives each container a root of its own under `dir`, made when first
    /// asked for, as its files are browsed.
    pub fn roots_in(&self, dir: &std::path::Path) {
        self.state().roots = Some(dir.to_owned());
    }

    /// `reference` pulls only with this account.
    pub fn private_image(&self, reference: &str, username: &str, password: &str) {
        self.state().private.insert(
            reference.to_owned(),
            ((username.to_owned(), password.to_owned()), BTreeSet::new()),
        );
    }

    pub fn fail_pulls_of(&self, reference: &str) {
        self.state().unpullable.insert(reference.to_owned());
    }

    /// Starting the container `name` fails from now on.
    pub fn fail_starts_of(&self, name: &str) {
        self.state().unstartable.insert(name.to_owned());
    }

    /// Opening the output of the container `name` finds no container, as
    /// when it is removed between being listed and its output asked for.
    pub fn lose_logs_of(&self, name: &str) {
        self.state().logs_gone.insert(name.to_owned());
    }

    /// A stop of the container `name` leaves `code`, as a process that
    /// catches SIGTERM and exits with it.
    pub fn stop_with(&self, name: &str, code: i32) {
        self.state().stop_codes.insert(name.to_owned(), code);
    }

    /// Stopping the container `name` fails, or no longer does.
    pub fn fail_stops_of(&self, name: &str, fail: bool) {
        let mut s = self.state();
        if fail {
            s.unstoppable.insert(name.to_owned());
        } else {
            s.unstoppable.remove(name);
        }
    }

    /// Stopping the container `name` takes `delay` before it ends.
    pub fn stop_slowly(&self, name: &str, delay: Duration) {
        self.state().stop_delays.insert(name.to_owned(), delay);
    }

    /// Removing the container `name` fails, or no longer does.
    pub fn fail_removes_of(&self, name: &str, fail: bool) {
        let mut s = self.state();
        if fail {
            s.unremovable_names.insert(name.to_owned());
        } else {
            s.unremovable_names.remove(name);
        }
    }

    /// Removing containers fails, or no longer does.
    pub fn fail_removes(&self, fail: bool) {
        self.state().unremovable = fail;
    }

    /// Listing containers fails, or no longer does.
    pub fn fail_lists(&self, fail: bool) {
        self.state().unlistable = fail;
    }

    /// Pulls of `reference` find nothing for this node's platform.
    pub fn foreign_image(&self, reference: &str) {
        self.state().foreign.insert(reference.to_owned());
    }

    /// `reference` is a Linux image, which this node runs.
    pub fn linux_image(&self, reference: &str) {
        let mut s = self.state();
        s.images.insert(reference.to_owned());
        s.linux.insert(reference.to_owned());
    }

    pub fn ignore_vnet(&self) {
        self.state().ignore_vnet = true;
    }

    pub fn skip_jail_hook(&self) {
        self.state().no_hook = true;
    }

    pub fn set_init_exit_code(&self, code: i32) {
        self.state().init_exit_code = code;
    }

    /// Holds back events from now on, as a slow event stream would; they
    /// go out when `hold` is false again.
    pub fn hold_events(&self, hold: bool) {
        let held = {
            let mut s = self.state();
            if hold {
                s.held.get_or_insert_with(Vec::new);
                return;
            }
            s.held.take().unwrap_or_default()
        };
        for e in held {
            let _ = self.events.send(e);
        }
    }

    /// Init containers started from now on run until stopped.
    pub fn hold_init(&self, hold: bool) {
        self.state().hold_init = hold;
    }

    /// Calls of a replication plugin are answered by `plugin` from now on.
    pub fn set_plugin(&self, plugin: FakePlugin) {
        self.state().plugin = Some(plugin);
    }

    /// The plugin calls so far: container name, operation, request.
    pub fn plugin_calls(&self) -> Vec<(String, String, Vec<u8>)> {
        self.state().plugin_calls.clone()
    }

    /// Exec in the container `name` exits with `code` from now on.
    pub fn set_exec(&self, name: &str, code: i32) {
        self.state().exec.insert(name.to_owned(), code);
    }

    /// Execs run so far.
    pub fn execs(&self) -> usize {
        self.state().execs
    }

    /// The container `name` writes `data`.
    pub fn log(&self, name: &str, stream: Output, data: &str) {
        self.state()
            .logs
            .entry(name.to_owned())
            .or_default()
            .push(Chunk {
                stream,
                data: Bytes::from(data.to_owned()),
                at: Some(std::time::SystemTime::now()),
            });
    }

    /// Exec sessions the runtime still keeps, ended or not.
    pub fn exec_sessions(&self) -> usize {
        self.state().sessions.len()
    }

    /// Execs' stdins given out and not yet dropped.
    pub fn stdin_open(&self) -> usize {
        self.state()
            .stdin
            .iter()
            .filter(|s| s.strong_count() > 0)
            .count()
    }

    pub fn attached(&self) -> usize {
        self.state()
            .sessions
            .values()
            .filter(|s| s.exit_code.is_none())
            .count()
    }

    /// The `legion/policy` anchor's rules when the container `name` last
    /// started, for checking that a pod was guarded before it ran.
    pub fn policy_at_start(&self, name: &str) -> Option<String> {
        self.state().policy_at_start.get(name).cloned()
    }

    /// The rctl rules the jail of the container `name` had as it last
    /// started, for checking that its limits held from its first process.
    pub fn rules_at_start(&self, name: &str) -> Vec<String> {
        self.state()
            .rules_at_start
            .get(name)
            .cloned()
            .unwrap_or_default()
    }

    /// Containers created so far, removed ones included.
    pub fn created(&self) -> usize {
        self.state().created
    }

    /// `(name, running, starts)` of every container, by name.
    pub fn containers(&self) -> Vec<(String, bool, u32)> {
        let mut v: Vec<_> = self
            .state()
            .containers
            .values()
            .map(|c| (c.spec.name.clone(), c.running, c.starts))
            .collect();
        v.sort();
        v
    }

    /// The spec a container was created with.
    pub fn spec(&self, name: &str) -> Option<ContainerSpec> {
        self.state()
            .containers
            .values()
            .find(|c| c.spec.name == name)
            .map(|c| c.spec.clone())
    }

    pub fn id_of(&self, name: &str) -> Option<String> {
        self.state()
            .containers
            .iter()
            .find(|(_, c)| c.spec.name == name)
            .map(|(id, _)| id.clone())
    }

    /// The container's process exits with `code`, as if on its own.
    pub fn exit(&self, name: &str, code: i32) {
        let id = self.id_of(name).expect("container exists");
        let mut s = self.state();
        self.die(&mut s, &id, code);
    }

    /// Puts a container back as created and never started, as an agent
    /// going between creating and starting it leaves it.
    pub fn unstart(&self, name: &str) {
        let id = self.id_of(name).expect("container exists");
        let mut s = self.state();
        self.die(&mut s, &id, 0);
        s.containers.get_mut(&id).expect("exists").starts = 0;
    }

    fn die(&self, s: &mut State, id: &str, code: i32) {
        let Some(c) = s.containers.get_mut(id) else {
            return;
        };
        if !c.running {
            return;
        }
        c.running = false;
        c.exit_code = code;
        let jail = c.jail.take();
        let labels = c.spec.labels.clone();
        let name = c.spec.name.clone();
        // An infra jail takes its children with it.
        if c.spec.annotations.contains_key(ANNOTATION_VNET) {
            let children: Vec<String> = s
                .containers
                .iter()
                .filter(|(_, c)| {
                    c.running
                        && c.spec
                            .annotations
                            .get(ANNOTATION_PARENT)
                            .map(String::as_str)
                            == Some(id)
                })
                .map(|(id, _)| id.clone())
                .collect();
            for child in children {
                self.die(s, &child, 137);
            }
        }
        if let Some(j) = jail {
            self.sys.remove_jail(&j);
        }
        let mut attributes = labels;
        attributes.insert("name".into(), name);
        attributes.insert("containerExitCode".into(), code.to_string());
        let event = Event {
            kind: "container".into(),
            action: "died".into(),
            actor: Actor {
                id: id.to_owned(),
                attributes,
            },
            time_nano: 0,
        };
        match s.held.as_mut() {
            Some(held) => held.push(event),
            None => {
                let _ = self.events.send(event);
            }
        }
    }

    fn get(&self, id: &str) -> Result<Container> {
        self.state().containers.get(id).cloned().ok_or_else(|| {
            api(
                404,
                format!("no container with name or ID \"{id}\" found: no such container"),
            )
        })
    }
}

impl Runtime for FakeRuntime {
    async fn image_usable(&self, reference: &str, user: &str) -> Result<bool> {
        let s = self.state();
        Ok(s.images.contains(reference)
            && s.private
                .get(reference)
                .is_none_or(|(_, users)| users.contains(user)))
    }

    /// A made-up digest, which names the reference it stands for.
    async fn image_digest(&self, reference: &str) -> Result<Option<String>> {
        Ok(self
            .state()
            .images
            .contains(reference)
            .then(|| format!("sha256:manifest-of-{reference}")))
    }

    async fn image_os(&self, reference: &str) -> Result<Option<String>> {
        let s = self.state();
        Ok(s.images.contains(reference).then(|| {
            if s.linux.contains(reference) {
                "linux"
            } else {
                "freebsd"
            }
            .to_owned()
        }))
    }

    async fn pull(&self, reference: &str, user: &str, logins: &[Login]) -> Result<()> {
        let mut s = self.state();
        let denied = || Error::Pull {
            image: reference.to_owned(),
            message: "requested access to the resource is denied".into(),
        };
        if s.unpullable.contains(reference) {
            return Err(denied());
        }
        if s.foreign.contains(reference) {
            return Err(Error::Platform {
                image: reference.to_owned(),
                message: "no image for freebsd/arm64 (offered: freebsd/amd64)".into(),
            });
        }
        if let Some(((username, password), users)) = s.private.get_mut(reference) {
            if !logins
                .iter()
                .any(|l| l.username == *username && l.password == *password)
            {
                return Err(denied());
            }
            users.insert(user.to_owned());
        }
        s.images.insert(reference.to_owned());
        Ok(())
    }

    async fn cached_images(&self) -> Result<Vec<crate::runtime::CachedImage>> {
        let s = self.state();
        Ok(s.images
            .iter()
            .map(|r| crate::runtime::CachedImage {
                reference: r.clone(),
                digest: format!("sha256:manifest-of-{r}"),
                os: "freebsd".to_owned(),
                arch: "amd64".to_owned(),
                layers: 1,
            })
            .collect())
    }

    async fn remove_image(&self, reference: &str) -> Result<bool> {
        let mut s = self.state();
        s.private.remove(reference);
        Ok(s.images.remove(reference))
    }

    async fn prune_images(&self) -> Result<u64> {
        Ok(0)
    }

    async fn root(&self, id: &str) -> Result<Option<std::path::PathBuf>> {
        let Some(dir) = self.state().roots.clone() else {
            return Ok(None);
        };
        let root = dir.join(id);
        std::fs::create_dir_all(&root).map_err(|e| api(500, e.to_string()))?;
        Ok(Some(root))
    }

    async fn image_packages(&self, query: &str) -> Result<Option<Vec<(String, String)>>> {
        if !self.state().images.contains(query) {
            return Ok(None);
        }
        Ok(Some(vec![
            ("nginx".to_owned(), "1.27.0".to_owned()),
            ("pcre2".to_owned(), "10.45".to_owned()),
        ]))
    }

    async fn image_details(&self, query: &str) -> Result<Option<crate::runtime::ImageDetails>> {
        if !self.state().images.contains(query) {
            return Ok(None);
        }
        // Two steps, the first a layer, as a small build writes them.
        let config = serde_json::json!({
            "os": "freebsd",
            "architecture": "amd64",
            "created": "2026-11-15T00:00:00Z",
            "config": { "Entrypoint": ["/bin/sh", "-c"], "Cmd": ["serve"],
                        "User": "www", "ExposedPorts": { "80/tcp": {} },
                        "Labels": { "org.opencontainers.image.source": "fake" } },
            "rootfs": { "type": "layers", "diff_ids": ["sha256:base"] },
            "history": [
                { "created_by": "FROM freebsd-runtime" },
                { "created_by": "CMD [\"serve\"]", "empty_layer": true }
            ]
        });
        Ok(Some(crate::runtime::ImageDetails {
            config: config.to_string(),
            layer_sizes: vec![4096],
        }))
    }

    async fn push_image(&self, query: &str, target: &str, _logins: &[Login]) -> Result<String> {
        let mut s = self.state();
        if !s.images.contains(query) {
            return Err(api(404, format!("{query}: image not found")));
        }
        s.images.insert(target.to_owned());
        Ok(format!("sha256:pushed-{target}"))
    }

    async fn export_image(
        &self,
        query: &str,
        name: Option<&str>,
        out: &std::path::Path,
    ) -> Result<crate::runtime::CachedImage> {
        if !self.state().images.contains(query) {
            return Err(api(404, format!("{query}: image not found")));
        }
        let reference = name.unwrap_or(query).to_owned();
        let payload = serde_json::to_vec(&serde_json::json!({
            "format": "fake-oci-archive",
            "reference": reference,
        }))
        .map_err(|e| api(500, e.to_string()))?;
        std::fs::write(out, payload)?;
        Ok(crate::runtime::CachedImage {
            reference: reference.clone(),
            digest: format!("sha256:manifest-of-{reference}"),
            os: "freebsd".to_owned(),
            arch: "amd64".to_owned(),
            layers: 1,
        })
    }

    async fn load_image(
        &self,
        archive: &std::path::Path,
        reference: Option<&str>,
    ) -> Result<crate::runtime::CachedImage> {
        let raw = std::fs::read(archive)?;
        let parsed = serde_json::from_slice::<serde_json::Value>(&raw).ok();
        let embedded = parsed
            .as_ref()
            .and_then(|v| v.get("reference"))
            .and_then(|v| v.as_str());
        let name = reference
            .filter(|s| !s.is_empty())
            .or(embedded)
            .ok_or_else(|| api(400, "the archive names no image: give a reference"))?
            .to_owned();
        self.state().images.insert(name.clone());
        Ok(crate::runtime::CachedImage {
            reference: name.clone(),
            digest: format!("sha256:manifest-of-{name}"),
            os: "freebsd".to_owned(),
            arch: "amd64".to_owned(),
            layers: 1,
        })
    }

    async fn create(&self, spec: &ContainerSpec) -> Result<String> {
        let mut s = self.state();
        if !s.images.contains(&spec.image) {
            return Err(api(
                404,
                format!("no such image: {}: image not known", spec.image),
            ));
        }
        if s.containers.values().any(|c| c.spec.name == spec.name) {
            return Err(api(
                409,
                format!("the container name \"{}\" is already in use", spec.name),
            ));
        }
        s.next_id += 1;
        s.created += 1;
        let id = format!("{:064x}", s.next_id);
        s.containers.insert(
            id.clone(),
            Container {
                spec: spec.clone(),
                running: false,
                paused: false,
                exit_code: 0,
                starts: 0,
                started_at: 0,
                jail: None,
            },
        );
        Ok(id)
    }

    async fn start(&self, id: &str) -> Result<()> {
        let mut s = self.state();
        let ignore_vnet = s.ignore_vnet;
        let init_exit = (!s.hold_init).then_some(s.init_exit_code);
        let c = s
            .containers
            .get(id)
            .cloned()
            .ok_or_else(|| api(404, "no such container"))?;
        if c.running {
            return Ok(());
        }
        if s.unstartable.contains(&c.spec.name) {
            return Err(api(500, "failed to start"));
        }
        let jail = match c.spec.annotations.get(ANNOTATION_PARENT) {
            Some(parent) => {
                if !s.containers.get(parent).is_some_and(|p| p.running) {
                    return Err(api(500, format!("parent jail {parent} is not running")));
                }
                if let Some(param) = beyond_parent(&s.containers[parent].spec, &c.spec) {
                    let why = format!("creating jail: {param}: Operation not permitted");
                    return Err(api(500, why));
                }
                let name = child_jail(parent, id);
                self.sys.add_jail(&name, false);
                let mut params = vec![
                    ("allow.raw_sockets", "true"),
                    ("allow.chflags", "true"),
                    ("enforce_statfs", "1"),
                    ("securelevel", "-1"),
                ];
                if !s.no_hook
                    && let Some(hooked) = c.spec.annotations.get(ANNOTATION_JAIL)
                {
                    params.extend(hooked.split(' ').filter_map(|p| p.split_once('=')));
                }
                legion_sys::Sys::jail_set(self.sys.as_ref(), &name, &params)
                    .expect("the jail exists");
                name
            }
            None => {
                let vnet =
                    c.spec.annotations.get(ANNOTATION_VNET).map(String::as_str) == Some("new");
                self.sys.add_jail(id, vnet && !ignore_vnet);
                id.to_owned()
            }
        };
        let rules = self
            .sys
            .rctl_rules()
            .iter()
            .filter(|r| r.jail == jail)
            .map(ToString::to_string)
            .collect();
        s.rules_at_start.insert(c.spec.name.clone(), rules);
        let policy = self
            .sys
            .anchor(legion_net::policy::ANCHOR)
            .unwrap_or_default();
        s.policy_at_start.insert(c.spec.name.clone(), policy);
        let c = s.containers.get_mut(id).expect("exists");
        c.running = true;
        c.starts += 1;
        c.started_at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs() as i64);
        c.jail = Some(jail);
        let (name, argv) = (c.spec.name.clone(), c.spec.entrypoint.clone());
        let is_init = c.spec.labels.get(LABEL_ROLE).map(String::as_str) == Some("init");
        // A container given input runs as the plugin, and ends.
        if let Some(input) = s.inputs.get(id).cloned()
            && let Some(plugin) = s.plugin.clone()
        {
            let op = argv.last().cloned().unwrap_or_default();
            s.plugin_calls
                .push((name.clone(), op.clone(), input.clone()));
            drop(s);
            let (code, out, err) = plugin(&op, &input);
            self.log(&name, Output::Stdout, &out);
            self.log(&name, Output::Stderr, &err);
            if code != PLUGIN_RUNS_ON {
                let mut s = self.state();
                self.die(&mut s, id, code);
            }
            return Ok(());
        }
        if is_init && let Some(code) = init_exit {
            self.die(&mut s, id, code);
        }
        Ok(())
    }

    async fn stop(&self, id: &str, _timeout: Duration) -> Result<()> {
        let delay = {
            let s = self.state();
            let name = s.containers.get(id).map(|c| c.spec.name.clone());
            name.and_then(|n| s.stop_delays.get(&n).copied())
        };
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        let mut s = self.state();
        if !s.containers.contains_key(id) {
            return Err(api(404, "no such container"));
        }
        let name = s.containers[id].spec.name.clone();
        if s.unstoppable.contains(&name) {
            return Err(api(500, "it would not stop"));
        }
        let code = s.stop_codes.get(&name).copied().unwrap_or(143);
        // As the jail runtime does: a paused one is let go to stop.
        if let Some(c) = s.containers.get_mut(id) {
            c.paused = false;
        }
        self.die(&mut s, id, code);
        Ok(())
    }

    async fn pause(&self, id: &str) -> Result<()> {
        self.set_paused(id, true)
    }

    async fn resume(&self, id: &str) -> Result<()> {
        self.set_paused(id, false)
    }

    async fn remove(&self, id: &str) -> Result<()> {
        let mut s = self.state();
        if !s.containers.contains_key(id) {
            return Err(api(404, "no such container"));
        }
        if s.unremovable || s.unremovable_names.contains(&s.containers[id].spec.name) {
            return Err(api(500, "device busy"));
        }
        self.die(&mut s, id, 137);
        // Its output goes with it, as the jail runtime's with its
        // directory; a container made again under its name starts afresh.
        if let Some(c) = s.containers.remove(id) {
            s.logs.remove(&c.spec.name);
        }
        Ok(())
    }

    async fn inspect(&self, id: &str) -> Result<ContainerInspect> {
        let c = self.get(id)?;
        let jid = match (&c.jail, c.running) {
            (Some(name), true) => legion_sys::Sys::jails(self.sys.as_ref())
                .unwrap_or_default()
                .into_iter()
                .find(|j| &j.name == name)
                .map_or(0, |j| j.jid),
            _ => 0,
        };
        Ok(ContainerInspect {
            id: id.to_owned(),
            name: c.spec.name.clone(),
            state: ContainerState {
                status: c.state().into(),
                running: c.running,
                jid,
                exit_code: c.exit_code,
                started_at: c.started_at.to_string(),
                ..Default::default()
            },
            config: ContainerConfig {
                labels: c.spec.labels.clone(),
                annotations: c.spec.annotations.clone(),
            },
        })
    }

    async fn wait(&self, id: &str) -> Result<i32> {
        loop {
            let c = self.get(id)?;
            if !c.running {
                return Ok(c.exit_code);
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    async fn exec(&self, id: &str, _cmd: &[String]) -> Result<ExecOutput> {
        let mut s = self.state();
        let c = s
            .containers
            .get(id)
            .ok_or_else(|| api(404, "no such container"))?;
        if !c.running {
            return Err(api(500, "container state improper"));
        }
        let code = s.exec.get(&c.spec.name).copied().unwrap_or(0);
        s.execs += 1;
        Ok(ExecOutput {
            exit_code: code,
            stderr: if code == 0 {
                vec![]
            } else {
                b"unhealthy
"
                .to_vec()
            },
            ..Default::default()
        })
    }

    async fn exec_input(&self, id: &str, cmd: &[String], input: &[u8]) -> Result<ExecOutput> {
        let (name, plugin) = {
            let mut s = self.state();
            let c = s
                .containers
                .get(id)
                .ok_or_else(|| api(404, "no such container"))?;
            if !c.running {
                return Err(api(500, "container state improper"));
            }
            let name = c.spec.name.clone();
            let op = cmd.last().cloned().unwrap_or_default();
            s.plugin_calls.push((name.clone(), op, input.to_vec()));
            s.execs += 1;
            (name, s.plugin.clone())
        };
        let _ = name;
        let Some(plugin) = plugin else {
            return Err(api(500, "no plugin"));
        };
        let (code, out, err) = plugin(cmd.last().map_or("", String::as_str), input);
        Ok(ExecOutput {
            exit_code: code,
            stdout: out.into_bytes(),
            stderr: err.into_bytes(),
        })
    }

    async fn set_input(&self, id: &str, input: &[u8]) -> Result<()> {
        let mut s = self.state();
        if !s.containers.contains_key(id) {
            return Err(api(404, "no such container"));
        }
        s.inputs.insert(id.to_owned(), input.to_vec());
        Ok(())
    }

    async fn exec_attach(
        &self,
        id: &str,
        cmd: &[String],
        stdin: bool,
        _tty: bool,
    ) -> Result<Attached> {
        use tokio::io::AsyncReadExt;
        let (exec_id, code) = {
            let mut s = self.state();
            let c = s
                .containers
                .get(id)
                .ok_or_else(|| api(404, "no such container"))?;
            if !c.running {
                return Err(api(500, "container state improper"));
            }
            let code = s.exec.get(&c.spec.name).copied().unwrap_or(0);
            s.next_id += 1;
            let exec_id = format!("exec{}", s.next_id);
            s.sessions.insert(exec_id.clone(), Session::default());
            (exec_id, code)
        };
        let (tx, rx) = tokio::sync::mpsc::channel::<Result<Chunk>>(16);
        let (input, mut process_stdin) = tokio::io::duplex(1024);
        let chunk = |stream, data: Vec<u8>| Chunk {
            stream,
            data: Bytes::from(data),
            at: None,
        };
        let cat = cmd == ["cat"];
        let sleep = cmd == ["sleep"];
        let line = cmd.join(" ");
        let sessions = SessionHandle {
            runtime: self.state_handle(),
            exec_id: exec_id.clone(),
        };
        tokio::spawn(async move {
            let mut code = code;
            if cat {
                let mut buf = [0u8; 1024];
                loop {
                    match process_stdin.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => {
                            if tx
                                .send(Ok(chunk(Output::Stdout, buf[..n].to_vec())))
                                .await
                                .is_err()
                            {
                                code = 141;
                                break;
                            }
                        }
                    }
                }
            } else if sleep {
                // Runs on, reading nothing, as one the runtime is yet to
                // stop; it holds its stdin.
                tokio::time::sleep(Duration::from_secs(60)).await;
                drop(process_stdin);
            } else {
                // Gives the caller a moment to size the terminal.
                tokio::time::sleep(Duration::from_millis(50)).await;
                let mut out = format!("ran {line}\n");
                if let Some((w, h)) = sessions.size() {
                    out.push_str(&format!("{h} {w}\n"));
                }
                let _ = tx.send(Ok(chunk(Output::Stdout, out.into_bytes()))).await;
                if code != 0 {
                    let _ = tx
                        .send(Ok(chunk(Output::Stderr, b"failed\n".to_vec())))
                        .await;
                }
            }
            sessions.exited(code);
        });
        Ok(Attached {
            id: exec_id,
            output: futures::stream::unfold(rx, |mut rx| async move {
                rx.recv().await.map(|c| (c, rx))
            })
            .boxed(),
            stdin: stdin.then(|| {
                let token = Arc::new(());
                self.state().stdin.push(Arc::downgrade(&token));
                Box::pin(Stdin {
                    input,
                    _token: token,
                }) as std::pin::Pin<Box<dyn tokio::io::AsyncWrite + Send>>
            }),
        })
    }

    async fn exec_resize(&self, exec_id: &str, width: u16, height: u16) -> Result<()> {
        let mut s = self.state();
        let session = s
            .sessions
            .get_mut(exec_id)
            .ok_or_else(|| api(404, "no such exec session"))?;
        session.size = Some((width, height));
        Ok(())
    }

    async fn exec_exit_code(&self, exec_id: &str) -> Result<i32> {
        for _ in 0..200 {
            let done = {
                let mut s = self.state();
                match s.sessions.get(exec_id) {
                    None => Some(Err(api(404, "no such exec session"))),
                    Some(Session {
                        exit_code: Some(code),
                        ..
                    }) => {
                        let code = *code;
                        s.sessions.remove(exec_id);
                        Some(Ok(code))
                    }
                    Some(_) => None,
                }
            };
            if let Some(done) = done {
                return done;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Err(Error::Failed("exec still running".into()))
    }

    async fn exec_release(&self, exec_id: &str) {
        self.state().sessions.remove(exec_id);
    }

    async fn logs(
        &self,
        id: &str,
        follow: bool,
        tail: Option<usize>,
    ) -> Result<BoxStream<'static, Result<Chunk>>> {
        let name = self.get(id)?.spec.name;
        if self.state().logs_gone.contains(&name) {
            return Err(api(404, "no such container"));
        }
        // What was written and how much, at once: a line written between
        // would be neither.
        let mut written = self.state().logs.get(&name).cloned().unwrap_or_default();
        let from = written.len();
        if let Some(n) = tail {
            written = written.split_off(written.len().saturating_sub(n));
        }
        let past = futures::stream::iter(written.into_iter().map(Ok));
        if !follow {
            return Ok(past.boxed());
        }
        // Then what comes later, until the container stops.
        let state = self.state_handle();
        let id = id.to_owned();
        let later = futures::stream::unfold(from, move |at| {
            let state = state.clone();
            let id = id.clone();
            let name = name.clone();
            async move {
                loop {
                    {
                        let s = state.lock().unwrap_or_else(|e| e.into_inner());
                        if let Some(c) = s.logs.get(&name).and_then(|l| l.get(at)) {
                            return Some((Ok(c.clone()), at + 1));
                        }
                        if !s.containers.get(&id).is_some_and(|c| c.running) {
                            return None;
                        }
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            }
        });
        Ok(past.chain(later).boxed())
    }

    async fn list(&self, labels: &[(&str, &str)]) -> Result<Vec<ContainerSummary>> {
        let s = self.state();
        if s.unlistable {
            return Err(api(500, "failed to list"));
        }
        Ok(s.containers
            .iter()
            .filter(|(_, c)| {
                labels
                    .iter()
                    .all(|(k, v)| c.spec.labels.get(*k).map(String::as_str) == Some(*v))
            })
            .map(|(id, c)| ContainerSummary {
                id: id.clone(),
                names: vec![c.spec.name.clone()],
                image: c.spec.image.clone(),
                labels: c.spec.labels.clone(),
                state: c.state().into(),
                exit_code: c.exit_code,
                exited: c.state() == "exited",
                pid: 0,
            })
            .collect())
    }

    async fn events(&self, labels: &[(&str, &str)]) -> Result<BoxStream<'static, Result<Event>>> {
        let labels: Vec<(String, String)> = labels
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        let rx = self.events.subscribe();
        Ok(futures::stream::unfold(rx, |mut rx| async move {
            loop {
                match rx.recv().await {
                    Ok(e) => return Some((Ok(e), rx)),
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => return None,
                }
            }
        })
        .filter(move |e| {
            let keep = match e {
                Ok(e) => labels
                    .iter()
                    .all(|(k, v)| e.actor.attributes.get(k) == Some(v)),
                Err(_) => true,
            };
            async move { keep }
        })
        .boxed())
    }
}
