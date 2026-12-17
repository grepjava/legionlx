//! The Legion agent (DESIGN.md §3.4): registers its node and runs the tasks
//! assigned to it as pods of jails, through its runtime (`legion_jail`).
//!
//! The agent compares three views and converges them: the assignments from
//! the manager, its task workers, and the containers the runtime holds with
//! this node's label. It reconciles whenever the assignments change, on every
//! container event, and periodically in case an event was missed. Pods
//! outlive the agent: when it restarts, workers adopt the running pods.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use legion_api::node::NodeStatus;
use legion_api::task::{DesiredState, TaskState, TaskStatus};
use legion_sys::Sys;
use tokio::sync::{mpsc, watch};
use tokio::task::JoinSet;

mod archive;
mod backups;
mod browse;
mod build;
pub use build::Builder;
pub mod connections;
pub mod control;
pub mod doctor;
pub mod exports;
pub mod fake;
mod files;
pub mod host;
mod identity;
mod image_ops;
pub mod ingress;
mod ingress_controls;
mod ingress_metrics;
mod logins;
mod logsinks;
pub mod metrics;
mod output;
pub mod pod;
pub mod policing;
mod probe;
mod resolver;
mod s3;
pub use legion_runtime as runtime;
pub use resolver::ExternalResolver;
mod session;
mod task;
pub mod transfer;
mod volumes;

pub use control::{
    Assignment, Assignments, CaAdvice, Control, ControlError, EndpointPort, Endpoints, GrpcControl,
    IssuedWorkloadIdentity, Offer, Peer, Peers, Registration, ServiceEndpoints, VolumeClaim,
};
pub use runtime::Runtime;

use crate::pod::{LABEL_NODE, LABEL_TASK};
use crate::task::{Ctx, Msg};

/// Linux kernel modules the node needs: bridges and veth pairs for pod
/// networking, WireGuard between nodes, and nftables for services and policy.
pub const MODULES: [&str; 4] = ["bridge", "veth", "wireguard", "nf_tables"];

#[derive(Debug, Clone)]
pub struct AgentConfig {
    /// The node's name; tasks name it in `spec.node`.
    pub node: String,
    /// Image of the infra container: anything with `/bin/sleep`.
    pub infra_image: String,
    /// How often to check containers against assignments regardless of
    /// events.
    pub resync: Duration,
    /// Holds a tmpfs per task with its secrets and configs. The agent owns
    /// it: entries no task accounts for are removed.
    pub files_dir: PathBuf,
    /// Keeps the output of tasks whose pods are gone, until the tasks are
    /// deleted; without it, output goes with the pod. The agent owns it.
    pub logs_dir: Option<PathBuf>,
    /// The ZFS dataset under which volumes are created (`<pool>/legion`);
    /// without one (and without `local_volumes_dir`), tasks using ZFS volumes
    /// are rejected.
    pub zfs_root: Option<String>,
    /// Persistent host directory under which local volumes live when running
    /// without ZFS (`--no-zfs`), as `<dir>/<namespace>/<name>`. Ignored when
    /// `zfs_root` is set.
    pub local_volumes_dir: Option<PathBuf>,
    /// Where the node mounts volumes for all its tasks (iSCSI LUNs); beside
    /// `files_dir` by default.
    pub volumes_dir: PathBuf,
    /// Volume plugins, executables by name (DESIGN.md §6.7).
    pub plugin_dir: PathBuf,
    /// Replication plugins, executables by name, mounted read-only into
    /// the containers that run them (DESIGN.md §6.9).
    pub replication_dir: PathBuf,
    /// How this node exports the iSCSI LUNs of the Volumes it provides.
    pub iscsi: exports::IscsiConfig,
    /// The node's end of the WireGuard mesh to other nodes; without it, pods
    /// reach only this node.
    pub wireguard: Option<WireGuardConfig>,
    /// How long a ready task of a service told to stop keeps running, so
    /// the other nodes stop sending it connections first.
    pub drain: Duration,
    /// How often heartbeats carry what the node's tasks use, for the
    /// autoscaler.
    pub usage_period: Duration,
    /// Where the ingress proxy listens for HTTP, if anywhere.
    pub ingress: Option<std::net::SocketAddr>,
    /// Where it listens for HTTPS, for routes with `tls`, if anywhere.
    pub ingress_tls: Option<std::net::SocketAddr>,
    /// Where load balancer addresses are held (DESIGN.md §5.4); the
    /// default route's interface if unset.
    pub load_balancer_interface: Option<String>,
    /// The node resolver as a process of its own, which outlives the
    /// agent; without it, the agent serves DNS itself.
    pub resolver: Option<ExternalResolver>,
    /// How the node runs the Builds the managers give it, if they give it
    /// any (it is labelled a builder): `legion local`, on the host.
    pub builder: Builder,
    /// The lease the supervisors of pods that must not run twice follow
    /// (`legion_runtime::fence`): renewed as the managers answer; beside
    /// `files_dir` by default.
    pub lease: PathBuf,
}

/// Where volume plugins are by default.
pub const DEFAULT_PLUGIN_DIR: &str = "/usr/local/libexec/legion/volume";

#[derive(Debug, Clone)]
pub struct WireGuardConfig {
    /// The node's private key.
    pub key: WireGuardKey,
    /// The UDP port the node listens on.
    pub port: u16,
    /// Behind a NAT no other node gets through (`--mesh-nat`): its traffic
    /// to other such nodes goes through a relay.
    pub nat: bool,
    /// Relays between nodes behind NAT (`--mesh-relay`).
    pub relay: bool,
}

/// Where the agent finds the node's WireGuard private key.
#[derive(Clone)]
pub enum WireGuardKey {
    /// In this file, made there (readable by root only) on first start.
    File(PathBuf),
    /// Given: the caller keeps it (a manager's daemon, sealed under
    /// autolock).
    Given(String),
}

impl std::fmt::Debug for WireGuardKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            WireGuardKey::File(path) => f.debug_tuple("File").field(path).finish(),
            WireGuardKey::Given(_) => f.write_str("Given(..)"),
        }
    }
}

impl AgentConfig {
    pub fn new(node: &str, files_dir: impl Into<PathBuf>) -> Self {
        let files_dir: PathBuf = files_dir.into();
        let files_dir_for_builds = files_dir.with_file_name("builds");
        let lease = files_dir.with_file_name("lease");
        AgentConfig {
            node: node.to_owned(),
            infra_image: String::new(),
            resync: Duration::from_secs(30),
            volumes_dir: files_dir.with_file_name("volumes"),
            files_dir,
            logs_dir: None,
            zfs_root: None,
            local_volumes_dir: None,
            plugin_dir: PathBuf::from(DEFAULT_PLUGIN_DIR),
            replication_dir: PathBuf::from(legion_api::replication::PLUGIN_DIR),
            iscsi: exports::IscsiConfig {
                portal_group: exports::PORTAL_GROUP.to_owned(),
                ..Default::default()
            },
            wireguard: None,
            drain: Duration::from_secs(2),
            usage_period: Duration::from_secs(15),
            ingress: None,
            ingress_tls: None,
            load_balancer_interface: None,
            resolver: None,
            builder: Builder::new(files_dir_for_builds),
            lease,
        }
    }
}

pub struct Agent<R, C> {
    ctx: Ctx<R, C>,
    resync: Duration,
    usage_period: Duration,
    ingress: Option<std::net::SocketAddr>,
    ingress_tls: Option<std::net::SocketAddr>,
    wireguard: Option<WireGuardConfig>,
    load_balancer_interface: Option<String>,
    resolver: Option<ExternalResolver>,
    builder: Arc<Builder>,
    iscsi: exports::IscsiConfig,
}

/// A running task worker.
struct Worker {
    tx: mpsc::Sender<Msg>,
    stopping: bool,
    /// Whether the worker was last told to pause its task.
    paused: bool,
    /// The member's role and topology the worker was last told.
    replication: Option<legion_api::replication::TaskReplication>,
    /// Set with a stop, which a status report under way gives way to.
    halt: tokio::sync::watch::Sender<bool>,
}

impl<R: Runtime, C: Control> Agent<R, C> {
    pub fn new(config: AgentConfig, runtime: Arc<R>, sys: Arc<dyn Sys>, control: Arc<C>) -> Self {
        Agent {
            ctx: Ctx {
                runtime,
                sys,
                control,
                node: config.node,
                infra_image: config.infra_image,
                files_dir: config.files_dir,
                logs_dir: config.logs_dir,
                zfs_root: config.zfs_root,
                local_volumes_dir: config.local_volumes_dir,
                volumes_dir: config.volumes_dir,
                plugin_dir: config.plugin_dir,
                replication_dir: config.replication_dir,
                members: Arc::default(),
                volume_lock: Arc::default(),
                net: Arc::default(),
                ips: Arc::default(),
                guarding: Arc::new(policing::Guarding::new()),
                no_limits: false,
                platform: Default::default(),
                drain: config.drain,
                lease: config.lease,
            },
            resync: config.resync,
            usage_period: config.usage_period,
            ingress: config.ingress,
            ingress_tls: config.ingress_tls,
            wireguard: config.wireguard,
            load_balancer_interface: config.load_balancer_interface,
            resolver: config.resolver,
            builder: Arc::new(config.builder),
            iscsi: config.iscsi,
        }
    }

    /// Reads the node's metrics, also while the agent runs.
    pub fn metrics(&self) -> metrics::AgentMetrics<R> {
        metrics::AgentMetrics {
            runtime: self.ctx.runtime.clone(),
            sys: self.ctx.sys.clone(),
            node: self.ctx.node.clone(),
            zfs_root: self.ctx.zfs_root.clone(),
            build_root: self.builder.zfs_root(),
            prev_cpu: Default::default(),
        }
    }

    /// Runs until `shutdown` resolves. Pods keep running afterwards.
    pub async fn run(self, mut status: NodeStatus, shutdown: impl Future<Output = ()> + Send) {
        tokio::pin!(shutdown);
        let mut ctx = self.ctx;
        // Resource limits require unified cgroups v2 with cpu, memory, and
        // pids controllers enabled; without them, pods with limits go elsewhere.
        let cgroups = task::blocking(&ctx.sys, legion_sys::check::cgroups_v2).await;
        ctx.no_limits = cgroups.state != legion_sys::check::State::Met;
        if ctx.no_limits {
            tracing::warn!(
                "{}: containers' limits cannot hold here, so pods with limits run on other \
                 nodes ({})",
                cgroups.detail,
                cgroups.remedy.as_deref().unwrap_or("see legion doctor")
            );
        }
        status.platform.no_limits = ctx.no_limits;
        status.platform.no_zfs = ctx.zfs_root.is_none();
        ctx.platform = status.platform.clone();
        if status.protocol.is_unset() {
            status.protocol = legion_api::protocol::Protocol::current();
        }
        let modules = task::blocking(&ctx.sys, |sys| {
            MODULES
                .iter()
                .filter_map(|m| sys.kld_load(m).err().map(|e| format!("{m}: {e}")))
                .collect::<Vec<_>>()
        })
        .await;
        for e in modules {
            tracing::warn!("loading kernel module {e}");
        }
        // What the host lacks, with the modules loaded: the leader gives
        // the node no new tasks while a requirement is unmet.
        let root = ctx.zfs_root.clone();
        let found =
            task::blocking(&ctx.sys, move |sys| doctor::examine(sys, root.as_deref())).await;
        status.lacks = doctor::lacks(&found);
        for l in status
            .lacks
            .iter()
            .filter(|l| l.found() && l.need == "required")
        {
            tracing::error!(
                "the host lacks {}: {}; the node takes no new tasks until it is put right ({})",
                l.id,
                l.detail,
                l.remedy.as_deref().unwrap_or("see legion doctor")
            );
        }

        // Other nodes learn the key and where to send from the node's status.
        let mut private_key = None;
        if let Some(wg) = &self.wireguard {
            match wireguard_key(&ctx.sys, wg.key.clone()).await {
                Ok((private, public)) => {
                    let endpoint = match status.addr.as_str() {
                        "" => None,
                        host if host.contains(':') => Some(format!("[{host}]:{}", wg.port)),
                        host => Some(format!("{host}:{}", wg.port)),
                    };
                    if endpoint.is_none() {
                        tracing::warn!(
                            "the node has no address (--advertise) for other nodes to send \
                             WireGuard traffic to: they reach it only after it reaches them, \
                             and two such nodes never reach each other"
                        );
                    }
                    status.wireguard = Some(legion_api::node::WireGuard {
                        public_key: public,
                        endpoint,
                        nat: wg.nat,
                        relay: wg.relay,
                    });
                    private_key = Some(private);
                }
                Err(e) => {
                    tracing::error!("the node's WireGuard key: {e}; pods will reach this node only")
                }
            }
        }

        let registration = tokio::select! {
            r = register(&ctx, &status) => r,
            _ = &mut shutdown => return,
        };
        // When the last heartbeat the managers answered was sent, and how
        // long the leader lets a node be silent before it marks it down
        // (period times periods, as the answer said): registered, the node
        // was heard from just now. Until a heartbeat says, 8 s, shorter
        // than any the managers use by default: a pod that must not run
        // twice stops early rather than late.
        let heard = Arc::new(std::sync::Mutex::new((
            tokio::time::Instant::now(),
            Duration::from_secs(1) * legion_api::node::DOWN_AFTER_HEARTBEATS_BEFORE,
        )));
        // The load balancer addresses this node took up, and the CARP
        // state of each, which heartbeats report.
        let carp_held: CarpHeld = Arc::default();
        let carp_states: CarpStates = Arc::default();
        // Each loop supervised: one that panics is said, counted and
        // started again, not left ended while the agent runs on without it
        // (found by an audit).
        use legion_runtime::supervise::{supervised, watched};
        let carp_watch = {
            let (sys, held, states) = (ctx.sys.clone(), carp_held.clone(), carp_states.clone());
            supervised("carp-watch", None, move || {
                carp_watch(sys.clone(), held.clone(), states.clone())
            })
        };
        // What the host lacks, checked again now and then for heartbeats to
        // carry, so a host put right takes tasks without a restart.
        let lacks: Lacks = Arc::default();
        let host_checks = {
            let (sys, root, lacks) = (ctx.sys.clone(), ctx.zfs_root.clone(), lacks.clone());
            supervised("host-checks", None, move || {
                host_checks(sys.clone(), root.clone(), lacks.clone())
            })
        };
        // The host and its pools, read often for heartbeats to carry, so a
        // pool losing a device is seen within seconds.
        let hosted: Hosted = Arc::default();
        let host_reads = {
            let (sys, control, hosted) = (ctx.sys.clone(), ctx.control.clone(), hosted.clone());
            supervised("host-reads", None, move || {
                host_reads(sys.clone(), control.clone(), hosted.clone())
            })
        };
        let ingress_metrics = Arc::new(ingress::IngressMetrics::new());
        let logsink_stats = Arc::new(logsinks::LogSinkStats::new());
        let heartbeats = {
            let (heard, lease, control, node) = (
                heard.clone(),
                ctx.lease.clone(),
                ctx.control.clone(),
                ctx.node.clone(),
            );
            let (members, every) = (ctx.members.clone(), self.usage_period);
            let ingress_metrics = ingress_metrics.clone();
            let logsink_stats = logsink_stats.clone();
            let metrics = metrics::AgentMetrics {
                runtime: ctx.runtime.clone(),
                sys: ctx.sys.clone(),
                node: ctx.node.clone(),
                zfs_root: ctx.zfs_root.clone(),
                build_root: self.builder.zfs_root(),
                prev_cpu: Default::default(),
            };
            supervised("heartbeats", None, move || {
                heartbeats(
                    (heard.clone(), lease.clone()),
                    control.clone(),
                    node.clone(),
                    carp_states.clone(),
                    (lacks.clone(), hosted.clone(), members.clone()),
                    ingress_metrics.clone(),
                    logsink_stats.clone(),
                    metrics.clone(),
                    every,
                )
            })
        };
        let sessions = {
            let (runtime, node, kept, builder, control) = (
                ctx.runtime.clone(),
                ctx.node.clone(),
                ctx.logs_dir.clone(),
                self.builder.clone(),
                ctx.control.clone(),
            );
            // One for the agent's life, whatever restarts: the copies being
            // received are known across them.
            let volumes = Arc::new(transfer::Volumes {
                sys: ctx.sys.clone(),
                zfs_root: ctx.zfs_root.clone(),
                lock: ctx.volume_lock.clone(),
                iscsi: self.iscsi.clone(),
                receiving: Default::default(),
            });
            supervised("sessions", None, move || {
                session::serve(
                    runtime.clone(),
                    node.clone(),
                    kept.clone(),
                    volumes.clone(),
                    builder.clone(),
                    control.sessions(&node),
                )
            })
        };
        let net = legion_net::PodNetwork::new(registration.pod_cidr);
        tracing::info!(subnet = %net.subnet, "pod network");
        let bridge = net.clone();
        if let Err(e) = task::blocking(&ctx.sys, move |sys| bridge.ensure_bridge(sys)).await {
            tracing::error!("setting up the pod bridge: {e}; pods will fail to start");
        }
        let (gateway, subnet) = (net.gateway(), net.subnet);
        let _ = ctx.net.set(net);
        let mesh = match (&self.wireguard, private_key) {
            (Some(wg), Some(private_key)) => {
                let mesh = legion_net::mesh::Mesh {
                    subnet,
                    private_key,
                    port: wg.port,
                    nat: wg.nat,
                };
                let (sys, control) = (ctx.sys.clone(), ctx.control.clone());
                Some(supervised("mesh", None, move || {
                    mesh_peers(sys.clone(), control.peers(), mesh.clone())
                }))
            }
            _ => None,
        };
        let endpoints = ctx.control.endpoints();
        let mut ingress = Vec::new();
        if self.ingress.is_some() || self.ingress_tls.is_some() {
            let routes = ctx.control.routes();
            let wake_control = ctx.control.clone();
            let wake_node = ctx.node.clone();
            let wake = Arc::new(ingress::WakeCoordinator::new(Arc::new(move |ns, svc| {
                let control = wake_control.clone();
                let node = wake_node.clone();
                Box::pin(async move {
                    control
                        .wake_service(&node, &ns, &svc)
                        .await
                        .map_err(|e| e.to_string())
                })
            })));
            for (addr, https) in [(self.ingress, false), (self.ingress_tls, true)] {
                let Some(addr) = addr else { continue };
                let listener = match tokio::net::TcpListener::bind(addr).await {
                    Ok(l) => l,
                    Err(e) => {
                        tracing::error!(%addr, "ingress proxy: {e}; routes go unserved here");
                        continue;
                    }
                };
                tracing::info!(%addr, https, "ingress proxy listening");
                if !https {
                    ingress.push(watched(
                        "ingress",
                        ingress::serve_with(
                            listener,
                            routes.clone(),
                            endpoints.clone(),
                            ingress_metrics.clone(),
                            Some(wake.clone()),
                        ),
                    ));
                    continue;
                }
                let certificates: Arc<ingress::Certificates> = Arc::default();
                let control = ctx.control.clone();
                ingress.push(watched(
                    "ingress-certificates",
                    ingress::follow_certificates(
                        routes.clone(),
                        certificates.clone(),
                        move |namespace, name| {
                            let control = control.clone();
                            async move {
                                control
                                    .data(&namespace, legion_api::Kind::Secret, &name)
                                    .await
                                    .map_err(|e| e.to_string())
                            }
                        },
                    ),
                ));
                ingress.push(watched(
                    "ingress-tls",
                    ingress::serve_tls_with(
                        listener,
                        routes.clone(),
                        endpoints.clone(),
                        certificates,
                        ingress_metrics.clone(),
                        Some(wake.clone()),
                    ),
                ));
            }
        }
        let dns = match self.resolver.clone() {
            Some(r) => external_dns(endpoints.clone(), gateway, r).await,
            None => dns(endpoints.clone(), gateway).await,
        };
        let lb = {
            let (sys, endpoints, meshed, node, iface) = (
                ctx.sys.clone(),
                endpoints.clone(),
                mesh.is_some(),
                ctx.node.clone(),
                self.load_balancer_interface.clone(),
            );
            supervised("load-balancing", None, move || {
                load_balancing(
                    sys.clone(),
                    endpoints.clone(),
                    subnet,
                    meshed,
                    node.clone(),
                    iface.clone(),
                    carp_held.clone(),
                )
            })
        };

        let mut assignments = ctx.control.assignments(&ctx.node);
        // Nothing is reconciled before the first complete set of
        // assignments: against an empty one, every running pod would look
        // like an orphan.
        let loaded = tokio::select! {
            loaded = assignments.changed() => {
                if loaded.is_err() {
                    tracing::warn!("assignments ended");
                }
                loaded.is_ok()
            }
            _ = &mut shutdown => false,
        };
        if !loaded {
            heartbeats.abort();
            host_checks.abort();
            host_reads.abort();
            carp_watch.abort();
            sessions.abort();
            for i in &ingress {
                i.abort();
            }
            if let Some(dns) = dns {
                dns.abort();
            }
            lb.abort();
            if let Some(mesh) = mesh {
                mesh.abort();
            }
            return;
        }
        // Addresses held by tasks that may still run, so new pods do not
        // take them.
        {
            let mut ips = ctx.ips.lock().unwrap_or_else(|e| e.into_inner());
            let assignments = assignments.borrow();
            ips.extend(held_addresses(
                assignments.iter().map(|(uid, a)| (uid, &a.status)),
            ));
        }

        let policy = {
            let (sys, control, assigned, guarding) = (
                ctx.sys.clone(),
                ctx.control.clone(),
                assignments.clone(),
                ctx.guarding.clone(),
            );
            supervised("policing", None, move || {
                policing_loop(
                    sys.clone(),
                    endpoints.clone(),
                    control.policies(),
                    assigned.clone(),
                    guarding.clone(),
                    gateway,
                )
            })
        };

        let quotas = {
            let (ctx, assigned, every) = (ctx.clone(), assignments.clone(), self.resync);
            supervised("quotas", None, move || {
                quota_loop(ctx.clone(), assigned.clone(), every)
            })
        };

        let log_shipper = {
            let (runtime, node, buffer_root, control, assigned, stats) = (
                ctx.runtime.clone(),
                ctx.node.clone(),
                ctx.files_dir.with_file_name("log-buffers"),
                ctx.control.clone(),
                assignments.clone(),
                logsink_stats.clone(),
            );
            supervised("log-shipper", None, move || {
                logsinks::run(
                    runtime.clone(),
                    node.clone(),
                    buffer_root.clone(),
                    control.log_sinks(),
                    assigned.clone(),
                    stats.clone(),
                )
            })
        };

        let (events_tx, mut events) = mpsc::channel(256);
        let forwarder = {
            let ctx = ctx.clone();
            supervised("events", None, move || {
                forward_events(ctx.clone(), events_tx.clone())
            })
        };
        let mut workers: BTreeMap<String, Worker> = BTreeMap::new();
        let mut running: JoinSet<(String, task::Ended)> = JoinSet::new();
        // Each worker's uid by its task: a worker that panics says none.
        let mut uids: HashMap<tokio::task::Id, String> = HashMap::new();
        // Ends the manager did not take, reported again each resync.
        let mut unsent: BTreeMap<String, TaskStatus> = BTreeMap::new();
        // Tasks whose workers ended having reported an end: assignments may
        // still carry an older state for a while, and must not start them
        // again.
        let mut ended: BTreeSet<String> = BTreeSet::new();
        // Uids whose leftover containers are being removed.
        let mut cleaning: BTreeSet<String> = BTreeSet::new();
        // Each says whether all of it went.
        let mut cleanups: JoinSet<(String, bool)> = JoinSet::new();
        let mut tick = tokio::time::interval(self.resync);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut fence = tokio::time::interval(Duration::from_millis(500));
        fence.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

        loop {
            tokio::select! {
                _ = &mut shutdown => break,
                changed = assignments.changed() => {
                    if changed.is_err() {
                        tracing::warn!("assignments ended");
                        break;
                    }
                    let current = assignments.borrow_and_update().clone();
                    reconcile(&ctx, &current, &mut workers, &mut running, &mut uids, &mut ended, &mut cleaning, &mut cleanups).await;
                }
                Some(event) = events.recv() => match event {
                    Forwarded::Event { uid, msg } => {
                        if let Some(w) = workers.get(&uid) {
                            let _ = w.tx.send(msg).await;
                        }
                    }
                    Forwarded::Reconnected => {
                        for w in workers.values() {
                            let _ = w.tx.send(Msg::Resync).await;
                        }
                    }
                },
                _ = fence.tick() => {
                    // Cut off as long as the leader takes to mark this node
                    // down: its pods that must not run twice stop now, as
                    // they are about to be replaced (docs/PARTITIONS.md).
                    let (at, down_after) = *heard.lock().unwrap_or_else(|e| e.into_inner());
                    if at.elapsed() >= down_after {
                        let current = assignments.borrow();
                        for (uid, w) in workers.iter_mut() {
                            if !w.stopping
                                && current.get(uid).is_some_and(|a| {
                                    a.spec.pod.on_partition == legion_api::service::OnPartition::Stop
                                })
                            {
                                tracing::warn!(uid, "cut off from the managers: stopping a pod that must not run twice");
                                w.halt.send_replace(true);
                                w.stopping = w.tx.try_send(Msg::Stop).is_ok();
                            }
                        }
                    }
                }
                _ = tick.tick() => {
                    let current = assignments.borrow().clone();
                    reconcile(&ctx, &current, &mut workers, &mut running, &mut uids, &mut ended, &mut cleaning, &mut cleanups).await;
                    for w in workers.values() {
                        let _ = w.tx.try_send(Msg::Resync);
                    }
                    resend(&ctx, &current, &mut unsent).await;
                }
                Some(done) = running.join_next_with_id() => {
                    match done {
                        Ok((id, (uid, end))) => {
                            uids.remove(&id);
                            workers.remove(&uid);
                            if end.state.is_terminal() {
                                ended.insert(uid.clone());
                            }
                            if let Some(status) = end.unsent {
                                unsent.insert(uid, status);
                            }
                        }
                        // Gone from the workers, the next reconcile starts
                        // another, or removes what is left.
                        Err(e) => {
                            if e.is_panic() {
                                tracing::error!("task worker panicked: {e}");
                            }
                            if let Some(uid) = uids.remove(&e.id()) {
                                workers.remove(&uid);
                            }
                        }
                    }
                }
                Some(done) = cleanups.join_next() => {
                    if let Ok((uid, gone)) = done {
                        cleaning.remove(&uid);
                        // A task that waited for it starts now, not at the
                        // next resync.
                        if gone && assignments.borrow().contains_key(&uid) {
                            let current = assignments.borrow().clone();
                            reconcile(&ctx, &current, &mut workers, &mut running, &mut uids, &mut ended, &mut cleaning, &mut cleanups).await;
                        }
                    }
                }
            }
        }

        // Dropping the senders ends each worker without touching its pod.
        forwarder.abort();
        log_shipper.abort();
        heartbeats.abort();
        host_checks.abort();
        host_reads.abort();
        carp_watch.abort();
        sessions.abort();
        for i in ingress {
            i.abort();
        }
        if let Some(dns) = dns {
            dns.abort();
        }
        // Rules, tables and peers stay: the pods keep running and talking.
        lb.abort();
        policy.abort();
        quotas.abort();
        if let Some(mesh) = mesh {
            mesh.abort();
        }
        workers.clear();
        let deadline = tokio::time::sleep(Duration::from_secs(5));
        tokio::pin!(deadline);
        loop {
            tokio::select! {
                next = running.join_next() => if next.is_none() { break },
                _ = &mut deadline => {
                    running.abort_all();
                    break;
                }
            }
        }
        cleanups.abort_all();
        tracing::info!("agent stopped");
    }
}

/// Runs the node resolver on the pod gateway, answering from the service
/// endpoints and relaying the rest to the host's resolvers. Pods still
/// start without it, with names outside the cluster unresolvable.
async fn dns(
    mut endpoints: watch::Receiver<Endpoints>,
    gateway: Ipv4Addr,
) -> Option<tokio::task::JoinHandle<()>> {
    use legion_net::dns::{self, Zone};

    let addr = SocketAddr::from((gateway, 53));
    let (udp, tcp) = match (
        tokio::net::UdpSocket::bind(addr).await,
        tokio::net::TcpListener::bind(addr).await,
    ) {
        (Ok(u), Ok(t)) => (u, t),
        (Err(e), _) | (_, Err(e)) => {
            tracing::warn!(%addr, "starting the node resolver: {e}");
            return None;
        }
    };
    let upstream: Vec<SocketAddr> = std::fs::read_to_string("/etc/resolv.conf")
        .map(|t| dns::resolv_conf_servers(&t))
        .unwrap_or_default()
        .into_iter()
        .filter(|s| s.ip() != gateway)
        .collect();
    if upstream.is_empty() {
        tracing::warn!("no name servers in /etc/resolv.conf: only cluster names will resolve");
    }
    tracing::info!(%addr, ?upstream, "node resolver");
    let (tx, rx) = watch::channel(Arc::new(Zone::default()));
    Some(legion_runtime::supervise::watched("dns", async move {
        let follow = async move {
            while endpoints.changed().await.is_ok() {
                let zone = zone(&endpoints.borrow_and_update());
                tx.send_replace(Arc::new(zone));
            }
        };
        tokio::select! {
            () = dns::serve(udp, tcp, rx, upstream) => {}
            () = follow => {}
        }
    }))
}

/// The cluster's names: the Services'. Jobs' entries are for network
/// policy only, and would take a Service's name from it.
fn zone(endpoints: &Endpoints) -> legion_net::dns::Zone {
    legion_net::dns::Zone::new(services(endpoints))
}

fn services(endpoints: &Endpoints) -> Vec<legion_net::dns::ServiceAddrs> {
    endpoints
        .iter()
        .filter(|e| !e.job)
        .map(|e| legion_net::dns::ServiceAddrs {
            namespace: e.namespace.clone(),
            name: e.name.clone(),
            vip: e.vip,
            tasks: e.ready.clone(),
            ordinals: e.ordinals.iter().map(|(n, ip)| (*n, *ip)).collect(),
        })
        .collect()
}

/// Has the node resolver process serve the pod gateway, and keeps its zone
/// file current. Until the first endpoints, the file stays as the last
/// agent left it, which the resolver goes on answering from.
async fn external_dns(
    mut endpoints: watch::Receiver<Endpoints>,
    gateway: Ipv4Addr,
    r: ExternalResolver,
) -> Option<tokio::task::JoinHandle<()>> {
    let addr = SocketAddr::from((gateway, 53));
    let ensure = {
        let r = r.clone();
        tokio::task::spawn_blocking(move || resolver::ensure(&r, addr, env!("CARGO_PKG_VERSION")))
    };
    match ensure.await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => {
            tracing::warn!(%addr, "starting the node resolver: {e}");
            return None;
        }
        Err(e) => {
            tracing::warn!(%addr, "starting the node resolver: {e}");
            return None;
        }
    }
    let zone = r.zone_file();
    Some(legion_runtime::supervise::watched("dns", async move {
        while endpoints.changed().await.is_ok() {
            let services = services(&endpoints.borrow_and_update());
            if let Err(e) = legion_net::dns::write_zone_file(&zone, &services) {
                tracing::warn!(path = %zone.display(), "writing the zone file: {e}");
            }
        }
    }))
}

/// The node's WireGuard private and public keys: the private one given, or
/// from its file, made and saved there (readable by root only) if missing.
async fn wireguard_key(sys: &Arc<dyn Sys>, key: WireGuardKey) -> Result<(String, String), String> {
    task::blocking(sys, move |sys| {
        let key_file = match key {
            WireGuardKey::Given(private) => {
                let public = sys.wg_pubkey(&private).map_err(|e| e.to_string())?;
                return Ok((private, public));
            }
            WireGuardKey::File(path) => path,
        };
        let private = match std::fs::read_to_string(&key_file) {
            Ok(k) => k.trim().to_owned(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let key = sys.wg_genkey().map_err(|e| e.to_string())?;
                if let Some(dir) = key_file.parent() {
                    std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
                }
                write_private(&key_file, &format!("{key}\n")).map_err(|e| e.to_string())?;
                tracing::info!(file = %key_file.display(), "made the node's WireGuard key");
                key
            }
            Err(e) => return Err(e.to_string()),
        };
        let public = sys.wg_pubkey(&private).map_err(|e| e.to_string())?;
        Ok((private, public))
    })
    .await
}

/// Writes a file only its owner can read, replacing any.
fn write_private(path: &std::path::Path, contents: &str) -> std::io::Result<()> {
    use std::io::Write;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)?.write_all(contents.as_bytes())
}

/// Keeps the node in the WireGuard mesh (see [`legion_net::mesh`]): `wg0`
/// set up and its peers the nodes the managers list. Nothing is removed
/// before the first list arrives, so a restarting agent leaves traffic
/// alone. Failures are retried a few seconds later.
async fn mesh_peers(
    sys: Arc<dyn Sys>,
    mut peers: watch::Receiver<Peers>,
    mesh: legion_net::mesh::Mesh,
) {
    let m = mesh.clone();
    let mut retry = match task::blocking(&sys, move |sys| m.ensure(sys)).await {
        Ok(()) => false,
        Err(e) => {
            tracing::warn!("setting up the WireGuard mesh: {e}; retrying");
            true
        }
    };
    // Whether a list has arrived.
    let mut known = false;
    // The list applied last.
    let mut applied: Arc<Vec<legion_net::mesh::Peer>> = Arc::default();
    loop {
        let changed = if retry {
            tokio::select! {
                r = peers.changed() => Some(r),
                () = tokio::time::sleep(Duration::from_secs(5)) => None,
            }
        } else {
            Some(peers.changed().await)
        };
        match changed {
            Some(Ok(())) => known = true,
            Some(Err(_)) => return,
            None => {}
        }
        let list: Vec<legion_net::mesh::Peer> = peers
            .borrow_and_update()
            .iter()
            .filter_map(|p| {
                Some(legion_net::mesh::Peer {
                    public_key: p.public_key.clone(),
                    endpoint: p.endpoint.clone(),
                    subnet: p.pod_cidr.parse().ok()?,
                    nat: p.nat,
                    relay: p.relay,
                })
            })
            .collect();
        let m = mesh.clone();
        let list = Arc::new(list);
        let (now, before) = (list.clone(), applied.clone());
        let result = task::blocking(&sys, move |sys| {
            m.ensure(sys)?;
            if known {
                m.apply(sys, &now, &before)?;
            }
            Ok::<_, legion_net::Error>(())
        })
        .await;
        retry = match result {
            Ok(()) => {
                if known {
                    applied = list;
                }
                false
            }
            Err(e) => {
                tracing::warn!("updating the WireGuard mesh: {e}; retrying");
                true
            }
        };
    }
}

/// Programs pf from the service endpoints (see [`legion_net::lb`]): VIPs,
/// published ports, the hairpin NAT, NAT for pods going out and, with the
/// mesh, for traffic from outside going to other nodes' pods. Failures are
/// retried a few seconds later.
async fn load_balancing(
    sys: Arc<dyn Sys>,
    mut endpoints: watch::Receiver<Endpoints>,
    subnet: legion_sys::Ipv4Net,
    mesh: bool,
    node: String,
    lb_interface: Option<String>,
    held: CarpHeld,
) {
    use legion_net::lb::{self, Exits, LoadBalancer, Port, Proto, Service};

    task::blocking(&sys, |sys| {
        if let Err(e) = sys.sysctl_set("net.ipv4.ip_forward", "1") {
            tracing::warn!("enabling IPv4 forwarding: {e}; VIPs and NAT will not work");
        }
        if let Err(e) = sys.sysctl_set("net.ipv6.conf.all.forwarding", "1") {
            tracing::warn!("enabling IPv6 forwarding: {e}; pods' IPv6 will not leave the node");
        }
    })
    .await;

    // Nothing is loaded before the endpoints are known: against the empty
    // set a receiver starts with, the anchor would lose every VIP and
    // published port, and an agent restarting under running pods would
    // drop their connections until the manager answers. Rules an agent
    // before this one loaded stay until then.
    if endpoints.changed().await.is_err() {
        return;
    }
    let mut balancer = LoadBalancer::default();
    let mut retry = false;
    let mut first = true;
    loop {
        // Interfaces come and go too, so look again now and then.
        let wait = if retry { 5 } else { 30 };
        if !first {
            tokio::select! {
                r = endpoints.changed() => if r.is_err() { return },
                () = tokio::time::sleep(Duration::from_secs(wait)) => {}
            }
        }
        first = false;
        // Jobs too, unbalanced (no VIP, no ports): only so their tasks'
        // connections are left alone.
        let services: Vec<Service> = endpoints
            .borrow_and_update()
            .iter()
            .map(|e| Service {
                uid: e.uid.clone(),
                vip: e.vip.filter(|_| !e.job),
                ports: e
                    .ports
                    .iter()
                    .filter(|_| !e.job)
                    .map(|p| Port {
                        proto: match p.protocol {
                            legion_api::service::Protocol::Tcp => Proto::Tcp,
                            legion_api::service::Protocol::Udp => Proto::Udp,
                        },
                        port: p.port,
                        target: p.target,
                        published: p.published,
                    })
                    .collect(),
                ready: e.ready.clone(),
                alive: e.alive.clone(),
                address: e.load_balancer.as_ref().map(|l| l.address),
                lb_role: e
                    .load_balancer
                    .as_ref()
                    .and_then(|l| match *l.skews.get(&node)? {
                        0 => Some(lb::LbRole::Primary),
                        _ => Some(lb::LbRole::Backup),
                    }),
            })
            .collect();
        let lb_interface = lb_interface.clone();
        let (b, result) = task::blocking(&sys, move |sys| {
            let mut b = balancer;
            let egress = sys.default_interface().unwrap_or_else(|e| {
                tracing::warn!("finding the egress interface: {e}");
                None
            });
            let published: Vec<String> = sys
                .interfaces(None)
                .unwrap_or_else(|e| {
                    tracing::warn!("listing interfaces: {e}");
                    Vec::new()
                })
                .into_iter()
                .filter(|i| lb::publishes_on(i))
                .collect();
            let exits = Exits {
                egress: egress.as_deref(),
                mesh: mesh.then_some(legion_net::mesh::INTERFACE),
                published: &published,
                balancer: lb_interface.as_deref(),
            };
            let r = b.apply(sys, &services, subnet, exits);
            (b, r)
        })
        .await;
        balancer = b;
        *held.lock().unwrap_or_else(|e| e.into_inner()) = balancer.held();
        retry = match result {
            Ok(()) => false,
            Err(e) => {
                tracing::warn!("programming nftables for services: {e}; retrying");
                // Start over: the anchor's state is unknown.
                balancer.forget();
                true
            }
        };
    }
}

/// Keeps the `legion/policy` anchor in line with the namespaces' isolation,
/// the policies and the pods running here (DESIGN.md §5.6): those the
/// assignments carry and those the workers have just attached, whose
/// containers wait for this. Nothing is enforced before the policies are
/// first known.
async fn policing_loop(
    sys: Arc<dyn Sys>,
    mut endpoints: watch::Receiver<legion_api::dispatch::Endpoints>,
    mut policies: watch::Receiver<Option<legion_api::dispatch::Policies>>,
    mut assignments: watch::Receiver<legion_api::dispatch::Assignments>,
    guarding: Arc<policing::Guarding>,
    gateway: Ipv4Addr,
) {
    use legion_api::service::{SERVICE_NET, SERVICE_PREFIX};
    use legion_net::policy::Policy;

    // legion-net derives the VIPs' IPv6 twins from its own copy of the range.
    const _: () = assert!(
        SERVICE_NET.to_bits() == legion_net::SERVICE_CIDR.addr.to_bits()
            && SERVICE_PREFIX == legion_net::SERVICE_CIDR.prefix
    );

    let services = legion_sys::Ipv4Net::new(SERVICE_NET, SERVICE_PREFIX);
    let mut filtering = false;
    let mut attached = guarding.attached();
    let mut policy = Policy::default();
    let mut retry = false;
    // Guards name their pods' services by the endpoints' labels: none are
    // loaded before the endpoints are known, or a policy selecting a pod's
    // service would miss it, and leave its egress open. Rules an agent
    // before this one loaded stay until then.
    let mut endpoints_known = false;
    loop {
        let wait = Duration::from_secs(if retry { 5 } else { 60 });
        tokio::select! {
            r = endpoints.changed() => match r {
                Ok(()) => endpoints_known = true,
                Err(_) => return,
            },
            r = policies.changed() => if r.is_err() { return },
            r = assignments.changed() => if r.is_err() { return },
            r = attached.changed() => if r.is_err() { return },
            () = tokio::time::sleep(wait) => {}
        }
        // Marked seen only when counted as known: a snapshot arriving
        // between a check and a separate mark would be lost.
        if endpoints.has_changed().unwrap_or(false) {
            endpoints.mark_unchanged();
            endpoints_known = true;
        }
        let current = policies.borrow_and_update().clone();
        let Some(current) = current.filter(|_| endpoints_known) else {
            // Seen, or their changes would wake the loop at once again.
            assignments.mark_unchanged();
            attached.mark_unchanged();
            continue;
        };
        let assigned: BTreeMap<String, policing::LocalPod> = assignments
            .borrow_and_update()
            .iter()
            .filter(|(_, a)| !a.status.state.is_terminal())
            .filter_map(|(uid, a)| {
                let ip = a.status.ip.as_deref()?.parse().ok()?;
                Some((uid.clone(), policing::LocalPod::of(a, ip)))
            })
            .collect();
        let pods = policing::local_pods(assigned, &attached.borrow_and_update());
        // Rules that traffic bypasses guard nothing: no pod counts as
        // guarded, and none starts, until pf sees it.
        if !filtering {
            match task::blocking(&sys, filter_bridges).await {
                Ok(()) => filtering = true,
                Err(e) => {
                    tracing::warn!("{e}; network policy will not hold, retrying");
                    guarding.passed(policing::Pass {
                        guarded: BTreeMap::new(),
                        error: Some(e),
                    });
                    retry = true;
                    continue;
                }
            }
        }
        let guarded: BTreeMap<String, Ipv4Addr> =
            pods.iter().map(|(uid, p)| (uid.clone(), p.ip)).collect();
        let pods: Vec<policing::LocalPod> = pods.into_values().collect();
        let (guards, tables) = policing::guards(&pods, &endpoints.borrow_and_update(), &current);
        let (p, result) = task::blocking(&sys, move |sys| {
            let mut p = policy;
            let r = p.apply(sys, &guards, &tables, gateway, services);
            (p, r)
        })
        .await;
        policy = p;
        retry = match result {
            Ok(()) => {
                guarding.passed(policing::Pass {
                    guarded,
                    error: None,
                });
                false
            }
            Err(e) => {
                tracing::warn!("programming nftables for network policy: {e}; retrying");
                guarding.passed(policing::Pass {
                    guarded: BTreeMap::new(),
                    error: Some(e.to_string()),
                });
                policy = Policy::default();
                true
            }
        };
    }
}

/// Enables `br_netfilter` bridge netfilter sysctls so bridged pod frames
/// traverse netfilter hooks cleanly when network policies are enforced.
fn filter_bridges(sys: &dyn Sys) -> Result<(), String> {
    if matches!(
        sys.kld_state("br_netfilter"),
        Ok(legion_sys::KldState::Available)
    ) {
        let _ = sys.kld_load("br_netfilter");
    }
    for name in [
        "net.bridge.bridge-nf-call-iptables",
        "net.bridge.bridge-nf-call-ip6tables",
    ] {
        sys.sysctl_set(name, "1")
            .map_err(|e| format!("setting {name}: {e}"))?;
    }
    Ok(())
}

/// Keeps the datasets of the Volumes running tasks use at their Volumes'
/// sizes, which may change under them.
async fn quota_loop<R: Runtime, C: Control>(
    ctx: Ctx<R, C>,
    assignments: watch::Receiver<legion_api::dispatch::Assignments>,
    every: Duration,
) {
    let mut tick = tokio::time::interval(every);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tick.tick().await;
        let current = assignments.borrow().clone();
        volumes::keep_quotas(ctx.control.as_ref(), &ctx.sys, &ctx.places(), &current).await;
    }
}

/// Sends heartbeats for `node` as often as the managers ask, for as long
/// as the agent runs, with its tasks' use every `usage_period`.
/// Load balancer addresses this node took up as CARP virtual hosts: each
/// with its interface and vhid.
type CarpHeld = Arc<std::sync::Mutex<Vec<(std::net::Ipv4Addr, String, legion_net::lb::LbRole)>>>;
/// Their states as last read: `master`, `backup`, or `init`.
type CarpStates = Arc<std::sync::Mutex<Vec<(std::net::Ipv4Addr, String)>>>;

/// How often the states of this node's floating load balancer addresses are checked.
const CARP_WATCH: Duration = Duration::from_secs(5);

/// Reads the state of each load balancer address tracked on this node,
/// for its heartbeats to report which node holds each.
async fn carp_watch(sys: Arc<dyn Sys>, held: CarpHeld, states: CarpStates) {
    let mut warned = false;
    loop {
        let now = held.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let read = if now.is_empty() {
            Ok(Vec::new())
        } else {
            task::blocking(&sys, move |sys| {
                now.into_iter()
                    .map(|(addr, iface, role)| match role {
                        legion_net::lb::LbRole::Primary => match sys.vip_has(&iface, addr) {
                            Ok(true) => Ok((addr, "master".to_owned())),
                            Ok(false) => Ok((addr, "init".to_owned())),
                            Err(e) => Err(e),
                        },
                        legion_net::lb::LbRole::Backup => Ok((addr, "backup".to_owned())),
                    })
                    .collect::<legion_sys::Result<Vec<_>>>()
            })
            .await
        };
        match read {
            Ok(read) => {
                *states.lock().unwrap_or_else(|e| e.into_inner()) = read;
                warned = false;
            }
            Err(e) => {
                if !warned {
                    tracing::warn!("reading load balancer VIP states: {e}");
                    warned = true;
                }
            }
        }
        tokio::time::sleep(CARP_WATCH).await;
    }
}

/// What the host lacks, as last checked and not yet sent.
type Lacks = Arc<std::sync::Mutex<Option<Vec<legion_api::node::HostLack>>>>;
/// The host and its pools, as last read and not yet sent.
type Hosted = Arc<std::sync::Mutex<Option<legion_api::node::HostReport>>>;

/// How often the host and its pools are read: a pool losing a device is
/// at the managers within about this, and a heartbeat.
const HOST_READ: Duration = Duration::from_secs(10);
/// How long before a scrub that failed to start is tried again.
const SCRUB_RETRY: Duration = Duration::from_secs(3600);

/// Reads the host and its pools every [`HOST_READ`] for the next heartbeat
/// to carry (the leader writes only a change), and starts the scrubs the
/// Node schedules or requests on demand.
async fn host_reads<C: Control>(sys: Arc<dyn Sys>, control: Arc<C>, hosted: Hosted) {
    let mut tried: std::collections::HashMap<String, tokio::time::Instant> = Default::default();
    let mut handled: std::collections::HashMap<String, i64> = Default::default();
    loop {
        let report = task::blocking(&sys, |sys| host::read(sys)).await;
        let mut started: std::collections::HashSet<String> = Default::default();
        for (pool, req_ms) in host::requested(&report.pools, &control.scrub_requests()) {
            if handled.get(&pool).is_some_and(|&h| h >= req_ms) {
                continue;
            }
            if tried.get(&pool).is_some_and(|t| t.elapsed() < SCRUB_RETRY) {
                continue;
            }
            let p = pool.clone();
            match task::blocking(&sys, move |sys| {
                sys.run_program("zpool", &["scrub", &p], "")
            })
            .await
            {
                Ok(_) => {
                    tried.remove(&pool);
                    handled.insert(pool.clone(), req_ms);
                    started.insert(pool.clone());
                    tracing::info!(%pool, req_ms, "scrub started on demand");
                }
                Err(e) => {
                    tried.insert(pool.clone(), tokio::time::Instant::now());
                    tracing::warn!(%pool, "starting an on-demand scrub: {e}");
                }
            }
        }
        if let Some(days) = control.scrub_every_days() {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map_or(0, |d| d.as_millis() as i64);
            for pool in host::due(&report.pools, days, now) {
                if started.contains(&pool) {
                    continue;
                }
                if tried.get(&pool).is_some_and(|t| t.elapsed() < SCRUB_RETRY) {
                    continue;
                }
                tried.insert(pool.clone(), tokio::time::Instant::now());
                let p = pool.clone();
                match task::blocking(&sys, move |sys| {
                    sys.run_program("zpool", &["scrub", &p], "")
                })
                .await
                {
                    Ok(_) => {
                        tracing::info!(%pool, every = days, "scrub started, as the node schedules")
                    }
                    Err(e) => tracing::warn!(%pool, "starting a scrub: {e}"),
                }
            }
        }
        *hosted.lock().unwrap_or_else(|e| e.into_inner()) = Some(report);
        tokio::time::sleep(HOST_READ).await;
    }
}

/// How often the host is checked again (`legion doctor`).
const HOST_CHECK: Duration = Duration::from_secs(60);

/// Checks the host every [`HOST_CHECK`], for the next heartbeat to carry
/// what it lacks; carried each time, the leader writing only a change, so
/// one lost on the way is sent again.
async fn host_checks(sys: Arc<dyn Sys>, zfs_root: Option<String>, lacks: Lacks) {
    loop {
        tokio::time::sleep(HOST_CHECK).await;
        let root = zfs_root.clone();
        let found = task::blocking(&sys, move |sys| doctor::examine(sys, root.as_deref())).await;
        *lacks.lock().unwrap_or_else(|e| e.into_inner()) = Some(doctor::lacks(&found));
    }
}

#[allow(clippy::too_many_arguments)]
async fn heartbeats<R: Runtime, C: Control>(
    (heard, lease): (
        Arc<std::sync::Mutex<(tokio::time::Instant, Duration)>>,
        PathBuf,
    ),
    control: Arc<C>,
    node: String,
    carp: CarpStates,
    (lacks, hosted, members): (Lacks, Hosted, task::Members),
    ingress_metrics: Arc<ingress::IngressMetrics>,
    logsink_stats: Arc<logsinks::LogSinkStats>,
    metrics: metrics::AgentMetrics<R>,
    usage_period: Duration,
) {
    let mut period = Duration::from_secs(1);
    let mut failing = false;
    // Asking the managers where leadership stands, while none answers.
    let mut asked: Option<tokio::time::Instant> = None;
    let mut kept = false;
    let mut usage_due = tokio::time::Instant::now();
    let mut prev_net = None;
    let mut prev_io = None;
    let mut had_ingress = false;
    let mut had_logsinks = false;
    loop {
        let (usage, telemetry) = if tokio::time::Instant::now() >= usage_due {
            usage_due = tokio::time::Instant::now() + usage_period;
            (
                metrics.tasks().await,
                Some(metrics.node_telemetry(&mut prev_net, &mut prev_io).await),
            )
        } else {
            (Vec::new(), None)
        };
        let sent = tokio::time::Instant::now();
        let sent_ms = legion_runtime::fence::monotonic_ms();
        let held = carp.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let checked = lacks.lock().unwrap_or_else(|e| e.into_inner()).take();
        let sending = checked.clone();
        let read = hosted.lock().unwrap_or_else(|e| e.into_inner()).take();
        let reports: Vec<_> = members
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .cloned()
            .collect();
        let ingress_snap = ingress_metrics.snapshot();
        let ingress_payload = if !ingress_snap.is_empty() {
            had_ingress = true;
            Some(ingress_snap)
        } else if had_ingress {
            had_ingress = false;
            Some(Vec::new())
        } else {
            None
        };
        let logsinks_snap = logsink_stats.snapshot();
        let logsinks_payload = if !logsinks_snap.is_empty() {
            had_logsinks = true;
            Some(logsinks_snap)
        } else if had_logsinks {
            had_logsinks = false;
            Some(Vec::new())
        } else {
            None
        };
        match control
            .heartbeat(
                &node,
                usage,
                held,
                telemetry,
                sending,
                read.clone(),
                reports,
                ingress_payload,
                logsinks_payload,
            )
            .await
        {
            Ok(p) => {
                // As long as the leader lets a node be silent, as its answer
                // said (a manager from before: 8 periods).
                let down_after = p * control.down_after_heartbeats();
                *heard.lock().unwrap_or_else(|e| e.into_inner()) = (sent, down_after);
                // Until the managers would mark this node down, counted
                // from when they were asked, as `heard` is: the moment
                // this node's pods that must not run twice stop, by their
                // supervisors when no agent is here to.
                let until = sent_ms + down_after.as_millis() as u64;
                if let Err(e) = legion_runtime::fence::renew(&lease, until) {
                    tracing::error!(
                        lease = %lease.display(),
                        "renewing the lease: {e}; this node's pods that must not run twice stop once it runs out"
                    );
                }
                if failing {
                    tracing::info!("heartbeats reach the managers again");
                    failing = false;
                }
                (asked, kept) = (None, false);
                period = p;
            }
            Err(e) => {
                // Kept for the next, unless a newer check took its place.
                if let Some(c) = checked {
                    lacks
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .get_or_insert(c);
                }
                if let Some(r) = read {
                    hosted
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .get_or_insert(r);
                }
                if !failing {
                    tracing::warn!("heartbeat: {e}");
                    failing = true;
                }
                // No leader answers: while a majority of the managers says
                // none has been heard from, none counts this node's
                // silence, and its pods that must not run twice keep
                // running (control::counted_from).
                let now = tokio::time::Instant::now();
                let (at, down_after) = *heard.lock().unwrap_or_else(|e| e.into_inner());
                if now.duration_since(at) >= STANDING_AFTER
                    && asked.is_none_or(|a| now.duration_since(a) >= STANDING_EVERY)
                {
                    asked = Some(now);
                    if let Some(from) = control::counted_from(&control.standing().await) {
                        let mut h = heard.lock().unwrap_or_else(|e| e.into_inner());
                        if from > h.0 {
                            h.0 = from;
                            let now = tokio::time::Instant::now();
                            let until = (legion_runtime::fence::monotonic_ms()
                                + down_after.as_millis() as u64)
                                .saturating_sub(now.duration_since(from).as_millis() as u64);
                            if let Err(e) = legion_runtime::fence::renew(&lease, until) {
                                tracing::error!(lease = %lease.display(), "renewing the lease: {e}");
                            }
                            if !kept {
                                tracing::warn!(
                                    since = ?now.duration_since(from),
                                    "no leader answers, but a majority of the managers has heard from none lately: this node's pods that must not run twice keep running"
                                );
                                kept = true;
                            }
                        }
                    }
                }
                // Another manager may answer sooner.
                tokio::time::sleep(period.min(Duration::from_secs(1))).await;
                continue;
            }
        }
        tokio::time::sleep(period).await;
    }
}

/// How long without an answered heartbeat before the agent asks the
/// managers where leadership stands, and how often then.
const STANDING_AFTER: Duration = Duration::from_secs(10);
const STANDING_EVERY: Duration = Duration::from_secs(2);

/// Registers the node, retrying until the manager takes it.
async fn register<R, C: Control>(ctx: &Ctx<R, C>, status: &NodeStatus) -> control::Registration {
    let mut warned = false;
    // Said again only when it changes.
    let mut refused = String::new();
    loop {
        let r = ctx.control.register(&ctx.node, status).await;
        // The manager may take the node and still be one it cannot work
        // with: the node goes on asking until it is upgraded.
        let r = r.and_then(|r| {
            status
                .protocol
                .works_with(r.manager, "the manager")
                .map(|()| r)
                .map_err(ControlError::Incompatible)
        });
        match r {
            Ok(r) => {
                tracing::info!(node = %ctx.node, "node registered");
                return r;
            }
            Err(e @ ControlError::Incompatible(_)) => {
                if e.to_string() != refused {
                    tracing::error!(node = %ctx.node, "the node cannot join: {e}");
                    refused = e.to_string();
                }
                tokio::time::sleep(Duration::from_secs(5)).await;
            }
            Err(e) => {
                if !warned {
                    tracing::info!(
                        "waiting for the manager to register the node ({e}); run `legion init` on a new cluster"
                    );
                    warned = true;
                }
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
}

/// Starts workers for new tasks (not those whose workers ended), stops
/// workers for tasks that went away or should stop, and removes containers
/// no task accounts for.
#[allow(clippy::too_many_arguments)]
async fn reconcile<R: Runtime, C: Control>(
    ctx: &Ctx<R, C>,
    assignments: &control::Assignments,
    workers: &mut BTreeMap<String, Worker>,
    running: &mut JoinSet<(String, task::Ended)>,
    uids: &mut HashMap<tokio::task::Id, String>,
    ended: &mut BTreeSet<String>,
    cleaning: &mut BTreeSet<String>,
    cleanups: &mut JoinSet<(String, bool)>,
) {
    ended.retain(|uid| assignments.contains_key(uid));
    for (uid, a) in assignments {
        let terminal = a.status.state.is_terminal() || ended.contains(uid);
        let wanted = a.spec.desired_state == DesiredState::Running && !terminal;
        match workers.get_mut(uid) {
            Some(w) => {
                if !wanted && !w.stopping && a.spec.desired_state == DesiredState::Shutdown {
                    w.halt.send_replace(true);
                    w.stopping = w.tx.send(Msg::Stop).await.is_ok();
                } else if wanted && !w.stopping {
                    // Told again on the next reconcile if the worker's
                    // queue is full.
                    if w.paused != a.spec.paused && w.tx.try_send(Msg::Pause(a.spec.paused)).is_ok()
                    {
                        w.paused = a.spec.paused;
                    }
                    if w.replication != a.spec.replication
                        && w.tx
                            .try_send(Msg::Replication(a.spec.replication.clone().map(Box::new)))
                            .is_ok()
                    {
                        w.replication = a.spec.replication.clone();
                    }
                }
            }
            // A task to shut down that never reached an end state still
            // needs its pod removed and its state reported. Not while what
            // is left of it is being removed: the next reconcile, then.
            None if (wanted || (a.spec.desired_state == DesiredState::Shutdown && !terminal))
                && !cleaning.contains(uid) =>
            {
                let (tx, rx) = mpsc::channel(64);
                let (halt, halted) = tokio::sync::watch::channel(false);
                let paused = a.spec.paused;
                let replication = a.spec.replication.clone();
                let (worker_ctx, a, key) = (ctx.clone(), a.clone(), uid.clone());
                let handle = running.spawn(async move {
                    let end = task::run(worker_ctx, a, rx, halted).await;
                    (key, end)
                });
                uids.insert(handle.id(), uid.clone());
                workers.insert(
                    uid.clone(),
                    Worker {
                        tx,
                        stopping: false,
                        // The worker reads it from its assignment.
                        paused,
                        replication,
                        halt,
                    },
                );
            }
            None => {}
        }
    }
    for (uid, w) in workers.iter_mut() {
        if !assignments.contains_key(uid) && !w.stopping {
            w.halt.send_replace(true);
            w.stopping = w.tx.send(Msg::Stop).await.is_ok();
        }
    }

    let found = match ctx.runtime.list(&[(LABEL_NODE, &ctx.node)]).await {
        Ok(f) => f,
        Err(e) => {
            tracing::warn!("listing containers: {e}");
            return;
        }
    };
    let root = ctx.files_dir.clone();
    let with_files = tokio::task::spawn_blocking(move || files::present(&root))
        .await
        .unwrap_or_default();
    // An address still held: the pod's network was not removed with the
    // rest of it.
    let addressed: Vec<String> = ctx
        .ips
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .keys()
        .cloned()
        .collect();
    let orphans: BTreeSet<String> = found
        .iter()
        .filter_map(|c| c.labels.get(LABEL_TASK).cloned())
        .chain(with_files)
        .chain(addressed)
        .filter(|uid| !workers.contains_key(uid) && !cleaning.contains(uid))
        .collect();
    for uid in orphans {
        let grace = assignments.get(&uid).map_or(Duration::from_secs(10), |a| {
            a.spec.pod.stop_grace_period.as_std()
        });
        tracing::info!(uid, "removing what is left of a task not assigned here");
        cleaning.insert(uid.clone());
        let ctx = ctx.clone();
        let keep = assignments.contains_key(&uid);
        cleanups.spawn(async move {
            use futures::FutureExt;
            // Found again by a reconcile while anything is left. A teardown
            // that panicked comes back as not gone: its uid would otherwise
            // stay among those being cleaned until the agent restarts, and
            // nothing would start, remove or report it (found by an audit).
            let gone = std::panic::AssertUnwindSafe(task::teardown(&ctx, &uid, grace, keep))
                .catch_unwind()
                .await
                .unwrap_or_else(|_| Err("removing what is left panicked".into()));
            if let Err(e) = &gone {
                tracing::warn!(uid, "removing what is left: {e}");
            }
            (uid, gone.is_ok())
        });
    }

    // A task the managers orphaned while this node was cut off, with no
    // worker and nothing of it left here: say it stopped, as it has, so a
    // volume it used goes on to the next (docs/PARTITIONS.md). One with
    // something left says so once that is removed, at the next reconcile.
    for (uid, a) in assignments {
        if a.status.state == TaskState::Orphaned
            && !workers.contains_key(uid)
            && !cleaning.contains(uid)
        {
            let (ctx, a) = (ctx.clone(), a.clone());
            tokio::spawn(async move {
                let status = TaskStatus {
                    state: TaskState::Shutdown,
                    message: "not running on its node once back".into(),
                    ..TaskStatus::default()
                };
                task::report(&ctx, &a, &status).await;
            });
        }
    }

    // Kept output goes with its task.
    if let Some(root) = ctx.logs_dir.clone() {
        let known: BTreeSet<String> = assignments
            .keys()
            .chain(workers.keys())
            .chain(cleaning.iter())
            .cloned()
            .collect();
        let removed = tokio::task::spawn_blocking(move || {
            for uid in output::present(&root) {
                if !known.contains(&uid)
                    && let Err(e) = output::remove(&root, &uid)
                {
                    tracing::warn!(uid, "removing kept output: {e}");
                }
            }
        });
        let _ = removed.await;
    }
}

/// Reports again the ends the manager did not take, once each, for tasks
/// still assigned.
async fn resend<R: Runtime, C: Control>(
    ctx: &Ctx<R, C>,
    assignments: &control::Assignments,
    unsent: &mut BTreeMap<String, TaskStatus>,
) {
    unsent.retain(|uid, _| assignments.contains_key(uid));
    let mut taken = Vec::new();
    for (uid, status) in unsent.iter() {
        let a = &assignments[uid];
        match ctx.control.report(&a.key, &a.uid, status).await {
            Ok(()) => taken.push(uid.clone()),
            Err(e) => tracing::debug!(task = %a.key, "reporting its end again: {e}"),
        }
    }
    for uid in taken {
        unsent.remove(&uid);
    }
}

enum Forwarded {
    Event {
        uid: String,
        msg: Msg,
    },
    /// The event stream was re-established; events may have been missed.
    Reconnected,
}

/// Follows the runtime's events for this node's containers, reconnecting when
/// the stream ends.
async fn forward_events<R: Runtime, C>(ctx: Ctx<R, C>, tx: mpsc::Sender<Forwarded>) {
    let mut first = true;
    loop {
        match ctx.runtime.events(&[(LABEL_NODE, &ctx.node)]).await {
            Ok(mut stream) => {
                if !first && tx.send(Forwarded::Reconnected).await.is_err() {
                    return;
                }
                while let Some(event) = stream.next().await {
                    let event = match event {
                        Ok(e) => e,
                        Err(e) => {
                            tracing::debug!("runtime events: {e}");
                            break;
                        }
                    };
                    if event.action != "died" {
                        continue;
                    }
                    let Some(uid) = event.actor.attributes.get(LABEL_TASK).cloned() else {
                        continue;
                    };
                    let msg = Msg::Died {
                        id: event.actor.id.clone(),
                        code: event.exit_code(),
                    };
                    if tx.send(Forwarded::Event { uid, msg }).await.is_err() {
                        return;
                    }
                }
            }
            Err(e) => tracing::debug!("runtime events: {e}"),
        }
        first = false;
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

/// The addresses of tasks that may still run, as the agent starts. Of tasks
/// naming one address, only those furthest along hold it: a status left by
/// a start that went with the last agent must not take the address of a pod
/// that is running, which adopting it would then remove.
fn held_addresses<'a>(
    tasks: impl Iterator<Item = (&'a String, &'a TaskStatus)>,
) -> Vec<(String, Ipv4Addr)> {
    let along = |s: &TaskStatus| match s.state {
        TaskState::Running => 2u8,
        TaskState::Starting => 1,
        _ => 0,
    };
    let claims: Vec<(&String, Ipv4Addr, u8)> = tasks
        .filter(|(_, s)| !s.state.is_terminal())
        .filter_map(|(uid, s)| Some((uid, s.ip.as_deref()?.parse().ok()?, along(s))))
        .collect();
    let mut furthest: BTreeMap<Ipv4Addr, u8> = BTreeMap::new();
    for (_, ip, along) in &claims {
        let f = furthest.entry(*ip).or_default();
        *f = (*f).max(*along);
    }
    claims
        .into_iter()
        .filter(|(_, ip, along)| furthest[ip] == *along)
        .map(|(uid, ip, _)| (uid.clone(), ip))
        .collect()
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_running_pod_keeps_its_address_from_a_stale_status() {
        use legion_api::task::{TaskState, TaskStatus};
        let status = |state, ip: &str| TaskStatus {
            state,
            ip: Some(ip.to_owned()),
            ..Default::default()
        };
        let tasks = [
            (
                "stale".to_owned(),
                status(TaskState::Preparing, "10.200.0.2"),
            ),
            (
                "running".to_owned(),
                status(TaskState::Running, "10.200.0.2"),
            ),
            (
                "other".to_owned(),
                status(TaskState::Preparing, "10.200.0.3"),
            ),
            ("gone".to_owned(), status(TaskState::Failed, "10.200.0.4")),
        ];
        let mut held = super::held_addresses(tasks.iter().map(|(u, s)| (u, s)));
        held.sort();
        assert_eq!(
            held,
            [
                ("other".to_owned(), "10.200.0.3".parse().unwrap()),
                ("running".to_owned(), "10.200.0.2".parse().unwrap()),
            ]
        );
    }

    use std::collections::BTreeMap;

    use super::*;

    /// A Job named as a Service takes no name from it.
    #[test]
    fn jobs_have_no_names() {
        let ip = |s: &str| s.parse::<Ipv4Addr>().unwrap();
        let entry = |job: bool, vip: Option<Ipv4Addr>, addrs: &[&str]| ServiceEndpoints {
            namespace: "shop".into(),
            name: "web".into(),
            uid: format!("{job}"),
            labels: BTreeMap::new(),
            vip,
            ports: Vec::new(),
            ready: if job {
                Vec::new()
            } else {
                addrs.iter().map(|a| ip(a)).collect()
            },
            alive: addrs.iter().map(|a| ip(a)).collect(),
            ordinals: BTreeMap::new(),
            job,
            load_balancer: None,
            scale_to_zero: None,
        };
        let zone = zone(&vec![
            entry(false, Some(ip("10.201.0.1")), &["10.200.0.2"]),
            entry(true, None, &["10.200.0.9"]),
        ]);
        let found = |name: &str| match zone.lookup(name) {
            legion_net::dns::Lookup::Found(a) => a.to_vec(),
            _ => panic!("{name} not found"),
        };
        assert_eq!(found("web.shop.legion"), [ip("10.201.0.1")]);
        assert_eq!(found("tasks.web.shop.legion"), [ip("10.200.0.2")]);
    }
}
