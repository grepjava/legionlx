//! The Service controller and the scheduler as one pure function: from the
//! current Services, Tasks and Nodes, the writes that move the cluster
//! toward what the Services ask for (DESIGN.md §3.3, §3.5).
//!
//! Every call looks at the whole state, so a lost write or a missed event
//! only delays convergence until the next call.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::net::Ipv4Addr;
use std::time::Duration;

use legion_api::image::ImageStatus;
use legion_api::node::{Availability, NodeSpec, NodeState, NodeStatus};
use legion_api::quota::{Quota, Usage};
use legion_api::replication::{RestorePhase, RestoreStatus, SeedPhase, SeedStatus};
use legion_api::security::NamespaceSecurity;
use legion_api::service::FailureAction;
use legion_api::service::{
    Constraint, EndpointMode, NodeAttribute, PUBLISHED_PORTS, PodSpec, Publish, PublishedPort,
    RestartCondition, SERVICE_NET, SERVICE_PREFIX, ServiceMode, ServiceSpec, ServiceStatus,
    TaintEffect, UpdateOrder, UpdateState, UpdateStatus, claim_volume, update_snapshot,
};
use legion_api::task::{DesiredState, TaskSpec, TaskState, TaskStatus, VolumeSnapshot};
use legion_api::volume::{Access, VolumeDriver, VolumeSpec, VolumeStatus};
use legion_api::{Kind, Object, ObjectKey};
use tokio::time::Instant;

mod autoscale;
mod drain;
pub mod dryrun;
mod jobs;
mod migrate;
mod replication;
pub use jobs::{CronJob, Job, Jobs};

/// Terminal tasks kept per slot, as Swarm's task history limit.
pub const HISTORY: usize = 5;
/// Longest wait before replacing a failed task.
const MAX_BACKOFF: Duration = Duration::from_secs(60);
/// Label tying a task to its service, for `legion list tasks -l`.
pub const LABEL_SERVICE: &str = "legion.service";

#[derive(Debug, Clone, PartialEq)]
pub enum Action {
    Create(Object),
    /// Replace an object last written at `version`.
    Update(Object, u64),
    Delete(ObjectKey, u64),
}

impl Action {
    fn key(&self) -> ObjectKey {
        match self {
            Action::Create(o) | Action::Update(o, _) => o.key(),
            Action::Delete(k, _) => k.clone(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct Service {
    pub object: Object,
    pub spec: ServiceSpec,
    /// Platforms (`Platform::runs`) its tasks of its images were rejected
    /// on, as the images offer nothing for them: kept off nodes of them.
    /// Set by [`plan`].
    pub refused: BTreeSet<(String, String, bool)>,
    /// An `ImagePolicy` covers one of its images: no task is made until the
    /// resolver has checked them, though it has nothing to resolve.
    pub covered: bool,
    /// Content digest of referenced `Config` and `Secret` objects when
    /// `spec.update.roll_on_data_change` is `true` (DESIGN.md §6.12); empty otherwise.
    pub data_digest: String,
}

/// Deterministic 32-hex-char SHA-256 digest of all `Config` and `Secret`
/// objects referenced by `pod.container_data_refs()`. Empty when the pod
/// references no runtime data objects.
pub fn compute_data_digest(
    namespace: &str,
    pod: &PodSpec,
    data: &BTreeMap<(Kind, String, String), Option<Vec<u8>>>,
) -> String {
    use sha2::{Digest, Sha256};
    let refs = pod.container_data_refs();
    if refs.is_empty() {
        return String::new();
    }
    let mut h = Sha256::new();
    for (kind, name) in refs {
        h.update(kind.as_str().as_bytes());
        h.update(b"\0");
        h.update(name.as_bytes());
        h.update(b"\0");
        match data.get(&(kind, namespace.to_owned(), name)) {
            Some(Some(bytes)) => {
                h.update(b"present\0");
                h.update((bytes.len() as u64).to_le_bytes());
                h.update(bytes);
            }
            Some(None) => {
                h.update(b"unsynced\0");
            }
            None => {
                h.update(b"missing\0");
            }
        }
    }
    let digest = h.finalize();
    let mut out = String::with_capacity(32);
    for b in &digest[..16] {
        use std::fmt::Write;
        let _ = write!(&mut out, "{b:02x}");
    }
    out
}

/// True when `t` runs `s`'s current pod and (when `rollOnDataChange` is on)
/// matches `s.data_digest`.
fn task_current(t: &Task, s: &Service) -> bool {
    t.spec.pod == s.spec.pod
        && (!s.spec.update.roll_on_data_change
            || t.object
                .metadata
                .labels
                .get(legion_api::data::LABEL_DATA_DIGEST)
                .map(String::as_str)
                .unwrap_or("")
                == s.data_digest.as_str())
}

#[derive(Debug, Clone)]
pub struct Task {
    pub object: Object,
    pub spec: TaskSpec,
    pub status: TaskStatus,
}

#[derive(Debug, Clone)]
pub struct Node {
    pub object: Object,
    pub spec: NodeSpec,
    pub status: NodeStatus,
}

#[derive(Debug, Clone)]
pub struct Volume {
    pub object: Object,
    pub spec: VolumeSpec,
    pub status: VolumeStatus,
}

/// Every Volume, by namespace and name.
pub type Volumes = BTreeMap<(String, String), Volume>;

/// The node holding a Volume's data, once a task has used it, or using a
/// volume only one node may use at a time; none for a shared one.
fn home<'a>(volumes: &'a Volumes, namespace: &str, name: &str) -> Option<&'a str> {
    let v = volumes.get(&(namespace.to_owned(), name.to_owned()))?;
    match (v.spec.access(), v.status.node.as_str()) {
        (Access::Shared, _) | (Access::Single, "") => None,
        (Access::Local, "") => v.spec.node.as_deref(),
        (_, node) => Some(node),
    }
}

/// Namespace quotas, by namespace.
pub type Quotas = BTreeMap<String, Quota>;

/// What namespaces set for what runs in them, as they are now: what was
/// admitted under an older setting is held to the current one before it
/// starts anything new.
#[derive(Debug, Clone, Default)]
pub struct Namespaces {
    pub quotas: Quotas,
    /// What each namespace lets its containers loosen in their jails; none
    /// for a namespace not listed.
    pub security: BTreeMap<String, NamespaceSecurity>,
}

impl Namespaces {
    /// Why `namespace` refuses to start `pod` now: the loosenings it no
    /// longer allows.
    pub(super) fn refuses(&self, namespace: &str, pod: &PodSpec) -> Option<String> {
        let none = NamespaceSecurity::default();
        self.security
            .get(namespace)
            .unwrap_or(&none)
            .refusal(namespace, pod)
    }
}

impl Node {
    fn name(&self) -> &str {
        &self.object.metadata.name
    }

    /// Whether the node has a taint of `effect` that `s` does not tolerate.
    fn repels(&self, s: &Service, effect: TaintEffect) -> bool {
        self.spec
            .taints
            .iter()
            .any(|t| t.effect == effect && !t.tolerated_by(&s.spec.placement.tolerations))
    }
}

impl Task {
    /// On a node, as far as resources and quotas go: placed and not ended.
    fn placed(&self) -> bool {
        self.status.state != TaskState::Pending && !self.status.state.is_terminal()
    }

    fn active(&self) -> bool {
        self.spec.desired_state == DesiredState::Running && !self.status.state.is_terminal()
    }

    fn stopping(&self) -> bool {
        self.spec.desired_state == DesiredState::Shutdown && !self.status.state.is_terminal()
    }

    fn failed(&self) -> bool {
        matches!(self.status.state, TaskState::Failed | TaskState::Rejected)
    }

    fn uid(&self) -> &str {
        &self.object.metadata.uid
    }

    fn owner(&self) -> (&str, &str) {
        (&self.object.metadata.namespace, &self.spec.service)
    }
}

impl Service {
    fn key(&self) -> (&str, &str) {
        (&self.object.metadata.namespace, &self.object.metadata.name)
    }

    fn owns(&self, t: &Task) -> bool {
        t.owner() == self.key() && t.spec.service_uid == self.object.metadata.uid
    }
}

/// What the controller remembers between calls: when it first saw each
/// task fail, for backoff, and run, for rolling updates' delay and monitor
/// window. A new leader starts afresh, which only makes it wait longer.
#[derive(Debug, Default)]
pub struct Memory {
    pub failed_at: BTreeMap<String, Instant>,
    /// When this leader first saw each orphaned task: one that must not run
    /// twice is replaced only once its node has surely stopped it. A new
    /// leader starts counting anew, which only waits longer.
    pub orphaned_at: BTreeMap<String, Instant>,
    pub running_at: BTreeMap<String, Instant>,
    /// What tasks use, by `namespace/task`, with the node that reported
    /// it; the controller sets it before each pass.
    pub usage: BTreeMap<String, (String, legion_api::dispatch::TaskUsage)>,
    /// The autoscaler's recent recommendations, by service uid.
    pub recommended: BTreeMap<String, Vec<(Instant, u32)>>,
    /// Aggregated cluster-wide HTTP ingress metrics by `(namespace, service)`;
    /// set before each controller pass (DESIGN.md §6.13).
    pub ingress: BTreeMap<(String, String), crate::usage::AggregatedIngress>,
    /// Recent `Dispatcher.WakeService` timestamps by `(namespace, service)`;
    /// set before each controller pass (DESIGN.md §6.13).
    pub wakes: BTreeMap<(String, String), Instant>,
    /// Last moment this leader saw HTTP traffic, a wake request, or a running
    /// replica for each autoscaled Service (by uid), for `idleTimeout`.
    pub last_traffic: BTreeMap<String, Instant>,
    /// Moment each scale-to-zero Service (by uid) transitioned to 0 replicas,
    /// so stale wake timestamps from before scale-down never re-wake it.
    pub scaled_to_zero_at: BTreeMap<String, Instant>,
    /// This leader's first pass: tasks failed by then were judged by the
    /// leader before, which knew how long they ran.
    pub began: Option<Instant>,
    /// What members of replicated databases last said, by `namespace/task`,
    /// with their node and the report's age; set before each pass.
    pub members: BTreeMap<String, (String, Duration, legion_api::replication::MemberReport)>,
    /// Since when each replicated Service's primary (by Service uid) has
    /// not been healthy. A new leader counts anew, which only waits longer.
    pub unhealthy_since: BTreeMap<String, Instant>,
    /// When each replicated Service's status (by uid) was last written.
    pub replication_written: BTreeMap<String, Instant>,
    /// Since when each replicated Service's preferred primary (by uid,
    /// `legion.primary`) has been a healthy replica caught up with the
    /// primary it does not replace yet.
    pub preferred_ready_since: BTreeMap<String, Instant>,
}

#[derive(Debug, Default)]
pub struct Plan {
    pub actions: Vec<Action>,
    /// Call again by then, even if nothing changes.
    pub wake: Option<Instant>,
    /// Why a task off a draining node runs on, by uid: `data` (copied
    /// first), `budget` (the disruption budget), or `replacement` (started
    /// first). For the drain's status.
    pub waits: BTreeMap<String, &'static str>,
}

impl Plan {
    fn wake_at(&mut self, t: Instant) {
        self.wake = Some(self.wake.map_or(t, |w| w.min(t)));
    }
}

/// Where a task belongs in its service.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Slot {
    Replica(u32),
    Node(String),
}

impl Slot {
    /// How the slot appears in task names and in the service's status.
    fn key(&self) -> String {
        match self {
            Slot::Replica(r) => r.to_string(),
            Slot::Node(node) => node.clone(),
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub fn plan(
    services: &[Service],
    jobs: &Jobs,
    tasks: &[Task],
    nodes: &[Node],
    volumes: &Volumes,
    namespaces: &Namespaces,
    memory: &mut Memory,
    now: Instant,
) -> Plan {
    let mut plan = Plan::default();
    memory.began.get_or_insert(now);
    let (tasks, orphaned) = orphan(tasks, nodes, &mut plan);
    let tasks = tasks.as_slice();
    let by_owner = by_owner(tasks);
    let services: &[Service] = &refused(services, &by_owner);
    let first = plan.actions.len();
    let live: BTreeSet<&str> = tasks.iter().map(Task::uid).collect();
    memory
        .failed_at
        .retain(|uid, _| live.contains(uid.as_str()));
    for t in tasks.iter().filter(|t| t.failed()) {
        memory.failed_at.entry(t.uid().to_owned()).or_insert(now);
    }
    memory
        .orphaned_at
        .retain(|uid, _| live.contains(uid.as_str()));
    for t in tasks
        .iter()
        .filter(|t| t.status.state == TaskState::Orphaned)
    {
        memory.orphaned_at.entry(t.uid().to_owned()).or_insert(now);
    }
    memory
        .running_at
        .retain(|uid, _| live.contains(uid.as_str()));
    for t in tasks
        .iter()
        .filter(|t| t.status.state == TaskState::Running)
    {
        memory.running_at.entry(t.uid().to_owned()).or_insert(now);
    }

    // A service gone takes its autoscaling history with it.
    let service_uids: BTreeSet<&str> = services
        .iter()
        .map(|s| s.object.metadata.uid.as_str())
        .collect();
    memory
        .recommended
        .retain(|uid, _| service_uids.contains(uid.as_str()));

    let promoted = migrate::failover(tasks, nodes, volumes, memory, now, &mut plan);
    migrate::migrations(services, tasks, nodes, volumes, &promoted, &mut plan);
    let mut addresses = addresses(services);
    let mut created: Vec<Task> = Vec::new();
    for s in services {
        let (mine, before) = owned(s, &by_owner);
        let addrs = addresses
            .remove(s.object.metadata.uid.as_str())
            .unwrap_or_default();
        service(
            s,
            &mine,
            &before,
            nodes,
            volumes,
            memory,
            now,
            addrs,
            &mut plan,
            &mut created,
        );
    }

    // Jobs own tasks as services do; the scheduler sees them alike.
    let job_owners: Vec<Service> = jobs.jobs.iter().map(Job::owner).collect();
    let job_owners = refused(&job_owners, &by_owner);
    let mut jobs_after = jobs.jobs.clone();
    for ((j, owner), after) in jobs.jobs.iter().zip(&job_owners).zip(&mut jobs_after) {
        let (mine, before) = owned(owner, &by_owner);
        after.status = jobs::job(
            j,
            owner,
            &mine,
            &before,
            nodes,
            volumes,
            memory,
            now,
            jobs.wall,
            &mut plan,
            &mut created,
        );
    }
    for c in &jobs.cron_jobs {
        jobs::cron_job(c, &jobs_after, namespaces, now, jobs.wall, &mut plan);
    }
    jobs::abandoned(jobs, &mut plan);
    let owners: Vec<&Service> = services.iter().chain(&job_owners).collect();
    // Whether a task's owner is here, by its uid: one look, not one for
    // each owner.
    let by_uid: HashMap<&str, (&str, &str)> = owners
        .iter()
        .map(|s| (s.object.metadata.uid.as_str(), s.key()))
        .collect();
    let owned_here = |t: &Task| by_uid.get(t.spec.service_uid.as_str()) == Some(&t.owner());

    // Tasks whose owner is gone: stop, then delete once stopped.
    for t in tasks.iter().filter(|t| !owned_here(t)) {
        if t.active() {
            plan.actions.push(stop(t));
        } else if t.status.state.is_terminal() {
            plan.actions.push(delete(t));
        }
    }

    // Placed while its namespace allowed how its jails are loosened, and no
    // process of it started yet (an agent reports Starting once it runs
    // init containers): it does not start, and its replacement waits in the
    // scheduler like any new task. What runs is left.
    let touched: BTreeSet<ObjectKey> = plan.actions.iter().map(Action::key).collect();
    for t in tasks.iter().filter(|t| {
        t.active()
            && matches!(
                t.status.state,
                TaskState::Assigned | TaskState::Accepted | TaskState::Preparing
            )
            && !touched.contains(&t.object.key())
            && owned_here(t)
            && namespaces
                .refuses(&t.object.metadata.namespace, &t.spec.pod)
                .is_some()
    }) {
        plan.actions.push(stop(t));
    }

    schedule(
        &owners, tasks, created, nodes, volumes, namespaces, &mut plan,
    );

    // An orphaned task is written once per pass; what else was planned for
    // it waits for the next one.
    let later = plan.actions.split_off(first);
    plan.actions
        .extend(later.into_iter().filter(|a| !orphaned.contains(&a.key())));
    // An object deleted is not also written: that would only have the
    // delete, of the version read, conflict.
    let deleted: BTreeSet<ObjectKey> = plan
        .actions
        .iter()
        .filter(|a| matches!(a, Action::Delete(..)))
        .map(Action::key)
        .collect();
    plan.actions
        .retain(|a| !matches!(a, Action::Update(o, _) if deleted.contains(&o.key())));
    // Where drains stand, from the tasks as read: the next pass sees what
    // this one did.
    drain::drains(services, tasks, nodes, volumes, &mut plan);
    plan
}

/// `services` with the platforms each one's images were found not to run
/// on: tasks of its current images rejected so, on nodes of them as they
/// were then (a node may run more since).
fn refused(services: &[Service], by_owner: &Owners) -> Vec<Service> {
    services
        .iter()
        .map(|s| {
            let images = s.spec.pod.images();
            let refused = owned(s, by_owner)
                .0
                .into_iter()
                .filter(|t| t.spec.pod.images() == images)
                .filter_map(|t| t.status.wrong_platform.as_ref())
                .map(|p| {
                    let (os, arch, linux) = p.runs();
                    (os.to_owned(), arch.to_owned(), linux)
                })
                .collect();
            Service {
                refused,
                ..s.clone()
            }
        })
        .collect()
}

/// Tasks on a node that is down, or removed, are lost: they are marked
/// orphaned and told to stop, so they leave the endpoints, their slots get
/// new tasks elsewhere, and a node that comes back removes their pods.
/// Returns the tasks as they are after these writes, and the orphaned ones'
/// keys.
fn orphan(tasks: &[Task], nodes: &[Node], plan: &mut Plan) -> (Vec<Task>, BTreeSet<ObjectKey>) {
    let state: BTreeMap<&str, NodeState> =
        nodes.iter().map(|n| (n.name(), n.status.state)).collect();
    let mut keys = BTreeSet::new();
    let tasks = tasks
        .iter()
        .map(|t| {
            if t.status.state.is_terminal() || t.spec.node.is_empty() {
                return t.clone();
            }
            let why = match state.get(t.spec.node.as_str()) {
                Some(NodeState::Down) => "is down",
                // Its certificate is refused: nothing will hear from it.
                None => "was removed",
                Some(_) => return t.clone(),
            };
            let mut t = t.clone();
            t.spec.desired_state = DesiredState::Shutdown;
            t.status = TaskStatus {
                state: TaskState::Orphaned,
                message: format!("node {} {why}", t.spec.node),
                ..Default::default()
            };
            t.object.spec = serde_json::to_value(&t.spec).expect("serialises");
            t.object.status = serde_json::to_value(&t.status).expect("serialises");
            plan.actions
                .push(Action::Update(t.object.clone(), t.object.metadata.version));
            keys.insert(t.object.key());
            t
        })
        .collect();
    (tasks, keys)
}

/// A service's VIP and published ports.
#[derive(Debug, Default)]
struct Addresses {
    vip: Option<Ipv4Addr>,
    /// The `<service>-read` VIP, for a replicated database's replicas.
    read_vip: Option<Ipv4Addr>,
    published: Vec<PublishedPort>,
    /// Ports the service names that an older service holds.
    conflicts: Vec<String>,
}

/// VIPs and published ports for every service, by uid. What a service
/// already has it keeps; what it newly needs it gets, lowest free first;
/// what it no longer needs is released.
fn addresses(services: &[Service]) -> BTreeMap<&str, Addresses> {
    let previous = |s: &Service| -> ServiceStatus {
        serde_json::from_value(s.object.status.clone()).unwrap_or_default()
    };
    let wants_vip = |s: &Service| {
        s.spec
            .endpoint
            .as_ref()
            .is_some_and(|e| e.mode == EndpointMode::Vip && !e.ports.is_empty())
    };
    let wants_read_vip =
        |s: &Service| wants_vip(s) && s.spec.replication.as_ref().is_some_and(|r| r.read);
    let in_range = |ip: Ipv4Addr| {
        let host_bits = 32 - u32::from(SERVICE_PREFIX);
        u32::from(ip) >> host_bits == u32::from(SERVICE_NET) >> host_bits
    };

    // Kept first, in creation order, so a clash cannot move an old one.
    let mut by_uid: Vec<&Service> = services.iter().collect();
    by_uid.sort_by(|a, b| a.object.metadata.uid.cmp(&b.object.metadata.uid));
    let mut out: BTreeMap<&str, Addresses> = BTreeMap::new();
    let mut vips: BTreeSet<Ipv4Addr> = BTreeSet::new();
    let mut ports: BTreeSet<(u16, legion_api::service::Protocol)> = BTreeSet::new();
    // Explicitly published ports are the service's own, the oldest
    // service's when two name the same one; picked ones yield.
    let mut owners: BTreeMap<(u16, legion_api::service::Protocol), &str> = BTreeMap::new();
    for s in &by_uid {
        for p in s.spec.endpoint.iter().flat_map(|e| &e.ports) {
            if let Some(n) = p.published_port {
                owners
                    .entry((n, p.protocol))
                    .or_insert(&s.object.metadata.uid);
                ports.insert((n, p.protocol));
            }
        }
    }
    for s in &by_uid {
        let old = previous(s);
        let mut a = Addresses::default();
        let uid = s.object.metadata.uid.as_str();
        if wants_vip(s)
            && let Some(ip) = old.virtual_ip.as_deref().and_then(|v| v.parse().ok())
            && in_range(ip)
            && vips.insert(ip)
        {
            a.vip = Some(ip);
        }
        if wants_read_vip(s)
            && let Some(ip) = old.read_virtual_ip.as_deref().and_then(|v| v.parse().ok())
            && in_range(ip)
            && vips.insert(ip)
        {
            a.read_vip = Some(ip);
        }
        for p in s.spec.endpoint.iter().flat_map(|e| &e.ports) {
            if p.publish == Publish::None {
                continue;
            }
            let kept = old
                .published_ports
                .iter()
                .find(|o| o.port == p.port && o.protocol == p.protocol)
                .map(|o| o.published_port);
            let n = match (p.published_port, kept) {
                (Some(n), _) if owners[&(n, p.protocol)] == uid => Some(n),
                (Some(n), _) => {
                    let owner = by_uid
                        .iter()
                        .find(|o| o.object.metadata.uid == owners[&(n, p.protocol)])
                        .expect("an owner is a service");
                    a.conflicts.push(format!(
                        "published port {n}/{} is taken by {}/{}",
                        p.protocol, owner.object.metadata.namespace, owner.object.metadata.name
                    ));
                    None
                }
                (None, Some(n)) if !ports.contains(&(n, p.protocol)) => {
                    ports.insert((n, p.protocol));
                    Some(n)
                }
                _ => None,
            };
            if let Some(n) = n {
                a.published.push(PublishedPort {
                    port: p.port,
                    protocol: p.protocol,
                    published_port: n,
                });
            }
        }
        out.insert(s.object.metadata.uid.as_str(), a);
    }
    // New needs, lowest free first.
    let size = 1u32 << (32 - u32::from(SERVICE_PREFIX));
    let base = u32::from(SERVICE_NET);
    let mut next_vip = (1..size - 1).map(|n| Ipv4Addr::from(base + n));
    for s in &by_uid {
        let a = out.get_mut(s.object.metadata.uid.as_str()).expect("added");
        if wants_vip(s) && a.vip.is_none() {
            a.vip = next_vip.by_ref().find(|ip| !vips.contains(ip));
            if let Some(ip) = a.vip {
                vips.insert(ip);
            }
        }
        if wants_read_vip(s) && a.read_vip.is_none() {
            a.read_vip = next_vip.by_ref().find(|ip| !vips.contains(ip));
            if let Some(ip) = a.read_vip {
                vips.insert(ip);
            }
        }
        for p in s.spec.endpoint.iter().flat_map(|e| &e.ports) {
            // A port named but taken is not swapped for another.
            if p.publish == Publish::None
                || p.published_port.is_some()
                || a.published
                    .iter()
                    .any(|o| o.port == p.port && o.protocol == p.protocol)
            {
                continue;
            }
            if let Some(n) = PUBLISHED_PORTS
                .clone()
                .find(|n| !ports.contains(&(*n, p.protocol)))
            {
                ports.insert((n, p.protocol));
                a.published.push(PublishedPort {
                    port: p.port,
                    protocol: p.protocol,
                    published_port: n,
                });
            }
        }
        // In the order of the spec's ports.
        let order: Vec<(u16, legion_api::service::Protocol)> = s
            .spec
            .endpoint
            .iter()
            .flat_map(|e| &e.ports)
            .map(|p| (p.port, p.protocol))
            .collect();
        a.published
            .sort_by_key(|o| order.iter().position(|k| *k == (o.port, o.protocol)));
    }
    out
}

/// Tasks by the name of their owner, in their order: what each owner's
/// pass reads, gathered once rather than by every owner from all tasks
/// (PLAN.md phase 9: that was most of a pass, growing as services times
/// tasks).
type Owners<'a> = HashMap<(&'a str, &'a str), Vec<&'a Task>>;

fn by_owner(tasks: &[Task]) -> Owners<'_> {
    let mut owners: Owners = HashMap::new();
    for t in tasks {
        owners.entry(t.owner()).or_default().push(t);
    }
    owners
}

/// The tasks `s` owns, and its predecessors': tasks of another owner of
/// `s`'s name (the one `s` replaced, deleted and created again, or a Job or
/// Service sharing the name) still there. Their names stay taken, and
/// those of `s`'s kind that have not ended hold their slot: what they
/// mount is still theirs.
fn owned<'a>(s: &Service, owners: &Owners<'a>) -> (Vec<&'a Task>, Vec<&'a Task>) {
    owners
        .get(&s.key())
        .map(|all| all.iter().partition(|t| s.owns(t)))
        .unwrap_or_default()
}

/// Whether a predecessor's task (see [`owned`]) of the owner's kind
/// still runs in `slot`, or has yet to stop.
fn held(before: &[&Task], job: bool, slot: &Slot) -> bool {
    before
        .iter()
        .any(|t| t.spec.job == job && !t.status.state.is_terminal() && slot_of(t) == *slot)
}

#[allow(clippy::too_many_arguments)]
fn service(
    s: &Service,
    tasks: &[&Task],
    before: &[&Task],
    nodes: &[Node],
    volumes: &Volumes,
    memory: &mut Memory,
    now: Instant,
    addrs: Addresses,
    plan: &mut Plan,
    created: &mut Vec<Task>,
) {
    let generation = s.object.metadata.generation;
    let previous: ServiceStatus =
        serde_json::from_value(s.object.status.clone()).unwrap_or_default();
    // Nothing is planned until the pod's images are resolved: an update
    // would otherwise stop old tasks it can't yet replace. Read alone, as
    // the resolver may write them before this pass has written the rest.
    let images: Option<ImageStatus> = s
        .object
        .status
        .get("images")
        .and_then(|v| serde_json::from_value(v.clone()).ok());
    let Some(pins) = pins(&s.spec.pod, images.as_ref(), nodes, s.covered) else {
        return;
    };
    // A restore to a point in time (DESIGN.md 6.9) puts the first member's
    // data in place before anything runs: the leader's restorer says when
    // (`status.restore`).
    let restore = restore_of(s);
    if s.spec
        .replication
        .as_ref()
        .is_some_and(|r| r.restore.is_some())
        && !restore.as_ref().is_some_and(|r| r.phase.lets_run())
    {
        return;
    }
    let mut update = match track_update(s, tasks, &previous, memory, plan) {
        Some(update) => update,
        None => return,
    };
    let mut last_tasks = BTreeMap::new();
    let mut by_slot: BTreeMap<Slot, Vec<&Task>> = BTreeMap::new();
    for t in tasks {
        by_slot.entry(slot_of(t)).or_default().push(t);
    }
    for list in by_slot.values_mut() {
        // Uids are Raft indexes in hex: creation order.
        list.sort_by(|a, b| a.uid().cmp(b.uid()));
    }

    let (replicas, autoscale) = autoscale::replicas(s, tasks, &previous, memory, now, plan);
    let wanted: Vec<Slot> = match s.spec.mode {
        // Stopped: every slot goes, as for a scale to 0.
        _ if s.spec.stopped => Vec::new(),
        ServiceMode::Global => nodes
            .iter()
            .filter(|n| eligible(n, s, volumes, &shared_volumes(s)).is_ok())
            .map(|n| Slot::Node(n.object.metadata.name.clone()))
            .collect(),
        ServiceMode::Replicated => (1..=replicas).map(Slot::Replica).collect(),
        ServiceMode::Stateful => (0..s.spec.replicas.unwrap_or(1))
            .map(Slot::Replica)
            .collect(),
    };
    let wanted_set: BTreeSet<&Slot> = wanted.iter().collect();
    let stateful = s.spec.mode == ServiceMode::Stateful;
    let seeding = seeding_of(s);
    let seeding_slots: BTreeSet<Slot> = if stateful {
        wanted
            .iter()
            .filter(|slot| {
                holds_for_seed(
                    s,
                    slot,
                    volumes,
                    &by_slot,
                    previous.replication.as_ref(),
                    &seeding,
                )
            })
            .cloned()
            .collect()
    } else {
        BTreeSet::new()
    };
    if stateful {
        claims(s, &wanted, &seeding_slots, volumes, plan);
    }
    // A replicated database's primary, which a drain, a rolling update or
    // a scale-down hands over to a replica before stopping (DESIGN.md
    // 6.9), and why it is to.
    let holding = replication::hands_over(s, tasks, memory);
    let primary = holding.map(|(t, _)| t.uid().to_owned());
    let primary = primary.as_deref();
    let mut handover: Option<&'static str> = None;

    // Slots no longer wanted: stop what runs there and drop the history. A
    // node that only takes no new tasks (paused, suspect, or tainted
    // `NoSchedule`) keeps its global task and history (see
    // [`kept_global`]), and once a task of the current pod there is ready
    // the outdated ones go, as in a wanted slot. A stateful service stops
    // its highest ordinal first, one at a time.
    let mut unwanted: Vec<(&Slot, &Vec<&Task>)> = by_slot
        .iter()
        .filter(|(slot, _)| !wanted_set.contains(slot))
        .collect();
    if stateful {
        unwanted.reverse();
    }
    let mut one_stopping = unwanted
        .iter()
        .any(|(_, list)| list.iter().any(|t| t.stopping()));
    for (slot, list) in unwanted {
        // Kept, with its history; one waiting to be placed never is there,
        // and goes.
        if kept_global(slot, list, nodes, s, volumes) {
            for t in list.iter().filter(|t| t.active() && !t.placed()) {
                plan.actions.push(stop(t));
            }
            let current = |t: &Task| t.active() && t.placed() && task_current(t, s);
            if list
                .iter()
                .any(|t| current(t) && t.status.state == TaskState::Running && t.status.ready)
            {
                for t in list
                    .iter()
                    .filter(|t| t.active() && t.placed() && !current(t))
                {
                    plan.actions.push(stop(t));
                }
            }
            continue;
        }
        for t in list {
            if t.active() {
                if primary == Some(t.uid()) {
                    hand_over(t, SCALED_DOWN, &mut handover, plan);
                    continue;
                }
                if stateful {
                    if one_stopping {
                        continue;
                    }
                    one_stopping = true;
                }
                plan.actions.push(stop(t));
            } else if t.status.state.is_terminal() {
                plan.actions.push(delete(t));
            }
        }
    }

    // Replicated tasks on a node whose taints evict them stop now; those on
    // a draining node move under the disruption budget, below.
    let on_node = |t: &Task, f: &dyn Fn(&Node) -> bool| {
        t.active() && t.spec.slot.is_some() && nodes.iter().any(|n| n.name() == t.spec.node && f(n))
    };
    let evicted = |t: &Task| on_node(t, &|n| n.repels(s, TaintEffect::NoExecute));
    // Off a draining node, or with its data moving off its node.
    let draining = |t: &Task| {
        !evicted(t)
            && (on_node(t, &|n| n.spec.availability == Availability::Drain)
                || (on_node(t, &|_| true) && migrate::leaving(t, volumes)))
    };
    // Mounting a Volume whose data stays on its node, or that its node
    // holds, which no other node has until the task lets go.
    let pinned = |t: &Task| {
        t.spec
            .volumes()
            .iter()
            .any(|v| home(volumes, &t.object.metadata.namespace, v) == Some(t.spec.node.as_str()))
    };
    for t in tasks.iter().filter(|t| evicted(t)) {
        plan.actions.push(stop(t));
    }

    // Disruption budget: updates and drains take a ready task away only
    // while fewer than `maxUnavailable` slots lack one; past that, the
    // replacement starts first.
    let up = |t: &Task| {
        t.active() && t.status.state == TaskState::Running && t.status.ready && !evicted(t)
    };
    let unavailable = wanted
        .iter()
        .filter(|slot| !by_slot.get(slot).is_some_and(|l| l.iter().any(|t| up(t))))
        .count();
    let mut disruptions = s
        .spec
        .max_unavailable
        .map_or(usize::MAX, |n| (n as usize).saturating_sub(unavailable));

    // A task is current if it runs the service's pod as it is now. Other
    // spec changes (replicas, placement, update settings) bump the
    // generation too, but replace nothing.
    let current_pod = |t: &Task| task_current(t, s);

    // Rolling update budget: slots mid-update count against parallelism,
    // until their new task is ready and has run for the update's delay.
    let delay = s.spec.update.delay.as_std();
    let settling = |t: &Task| {
        if t.status.state != TaskState::Running || !t.status.ready {
            return true;
        }
        let since = memory.running_at.get(t.uid()).copied().unwrap_or(now);
        since + delay > now
    };
    // A stateful service starts a task only once every lower ordinal has a
    // ready one, and updates from its highest ordinal down.
    // A replicated database's members start once its primary has: the
    // primary first, whatever its ordinal, and the others while it is
    // being replaced (they wait for one at their plugin's `prepare`).
    let primary_slot: Option<Option<Slot>> = s.spec.replication.as_ref().map(|_| {
        // Before any is named, ordinal 0 will be.
        let Some(st) = previous.replication.as_ref() else {
            return Some(Slot::Replica(0));
        };
        if st.change.as_ref().is_some_and(|c| c.to.is_none()) {
            return None;
        }
        let p = st.primary.as_deref()?;
        let n: u32 = p
            .strip_prefix(s.object.metadata.name.as_str())?
            .strip_prefix('-')?
            .parse()
            .ok()?;
        Some(Slot::Replica(n))
    });
    let ready_below = |slot: &Slot| {
        if let Some(primary) = &primary_slot {
            return match primary {
                Some(p) => p == slot || by_slot.get(p).is_some_and(|l| l.iter().any(|t| up(t))),
                None => true,
            };
        }
        !stateful
            || wanted
                .iter()
                .take_while(|w| *w != slot)
                .all(|w| by_slot.get(w).is_some_and(|l| l.iter().any(|t| up(t))))
    };

    // Whether a slot with nothing running gets a task: not once its last
    // ended for good under the restart policy. One that ran another pod
    // (an update since, or a rollback) is replaced whatever the policy.
    let policy = &s.spec.pod.restart_policy;
    let replaces = |list: &[&Task]| match list.last() {
        None => true,
        Some(last) => match last.status.state {
            TaskState::Complete => policy.condition == RestartCondition::Any || !current_pod(last),
            TaskState::Shutdown | TaskState::Orphaned => true,
            _ => {
                last.failed() && (policy.condition != RestartCondition::None || !current_pod(last))
            }
        },
    };

    let parallelism = match s.spec.update.parallelism {
        0 => usize::MAX,
        n => n as usize,
    };
    let mut in_flight = 0;
    for slot in &wanted {
        let Some(list) = by_slot.get(slot) else {
            continue;
        };
        // Between an old task stopping and its replacement starting, or a
        // new one failing and its retry, nothing runs in the slot. A
        // stateful slot that waits for a lower ordinal is not under way:
        // the lower one gets the budget, and one whose last task ended for
        // good is not under way either.
        let gap = !list.iter().any(|t| t.active())
            && list.last().is_some_and(|t| !current_pod(t) || t.failed())
            && replaces(list)
            && ready_below(slot);
        if gap || list.iter().any(|t| t.stopping()) {
            in_flight += 1;
        } else if let Some(t) = list
            .iter()
            .find(|t| current_pod(t) && t.active() && settling(t))
        {
            in_flight += 1;
            if let Some(since) = memory.running_at.get(t.uid())
                && t.status.state == TaskState::Running
                && t.status.ready
            {
                plan.wake_at(*since + delay);
            }
        }
    }
    let paused = update.as_ref().is_some_and(|u| u.state.paused());
    let mut budget = if paused {
        0
    } else {
        parallelism.saturating_sub(in_flight)
    };

    let mut order: Vec<&Slot> = wanted.iter().collect();
    if stateful {
        order.reverse();
    }
    // A replicated database's primary is updated last, once its replicas
    // are, so that it hands over to an updated one.
    if let Some(Some(p)) = &primary_slot
        && let Some(i) = order.iter().position(|o| *o == p)
    {
        let p = order.remove(i);
        order.push(p);
    }

    // An update that snapshots has its tasks take the snapshot before they
    // run, and its rollback's tasks return to it.
    let step = update.as_ref().filter(|_| stateful).and_then(|u| {
        let name = u.snapshot.clone()?;
        let restore = match u.state {
            UpdateState::Updating | UpdateState::Paused => false,
            UpdateState::RollingBack | UpdateState::RollbackPaused => true,
            UpdateState::Completed | UpdateState::RolledBack => return None,
        };
        Some(VolumeSnapshot { name, restore })
    });
    let new_task = |slot: &Slot, list: &[&Task]| {
        let mut history = list.to_vec();
        history.extend(before.iter().filter(|t| slot_of(t) == *slot));
        let mut t = new_task(s, slot, &history, &previous.last_tasks, &pins);
        if step.is_some() {
            t.spec.snapshot = step.clone();
            t.object.spec = serde_json::to_value(&t.spec).expect("spec serialises");
        }
        t
    };

    for slot in order {
        if seeding_slots.contains(slot) {
            continue;
        }
        let list: &[&Task] = by_slot.get(slot).map_or(&[], Vec::as_slice);
        let (moving, staying): (Vec<&Task>, Vec<&Task>) = list
            .iter()
            .copied()
            .filter(|t| t.active() && !evicted(t))
            .partition(|t| draining(t));
        let (current, outdated): (Vec<&Task>, Vec<&Task>) =
            staying.into_iter().partition(|t| current_pod(t));
        // Whether stopping these takes the slot's ready task away, and the
        // budget lets it.
        let mut may_stop = |old: &[&Task]| {
            if !old.iter().any(|t| up(t)) {
                return true;
            }
            let ok = disruptions > 0;
            if ok {
                disruptions -= 1;
            }
            ok
        };
        let start_first = s.spec.update.order == UpdateOrder::StartFirst;
        // A stateful task's replacement needs its volumes, and so does one
        // whose data is moving: it can only start once they have, so the
        // task waits for them to be copied, then stops first.
        // So is one whose data stays on its node or is held there: a
        // replacement elsewhere cannot have it until the task lets go.
        let bound = stateful
            || moving
                .iter()
                .any(|t| migrate::leaving(t, volumes) || pinned(t));
        let copied = !bound || moving.iter().all(|t| migrate::copied(t, volumes));

        // Never more than one current task per slot.
        for extra in current.iter().skip(1) {
            plan.actions.push(stop(extra));
        }
        if let Some(new) = current.first() {
            // Started first: the old task goes once the new one is ready.
            // One that cannot be placed before the data has moved has the
            // old task stop once it is copied.
            if new.status.state == TaskState::Running && new.status.ready {
                for old in &outdated {
                    stop_or_hand_over(old, primary, UPDATED, &mut handover, plan);
                }
                for old in &moving {
                    stop_or_hand_over(old, primary, MOVED, &mut handover, plan);
                }
            } else {
                if outdated.iter().any(|t| up(t)) {
                    // One of an update overtaken by another and not ready
                    // only holds room the new one may need: the ready one
                    // stays.
                    for old in outdated.iter().filter(|t| !up(t)) {
                        stop_or_hand_over(old, primary, UPDATED, &mut handover, plan);
                    }
                }
                if bound && !moving.is_empty() && !new.placed() && copied && may_stop(&moving) {
                    for old in &moving {
                        stop_or_hand_over(old, primary, MOVED, &mut handover, plan);
                    }
                } else if !bound {
                    // Off a draining node and not ready: nothing to wait
                    // for.
                    for old in moving.iter().filter(|t| !up(t)) {
                        stop_or_hand_over(old, primary, MOVED, &mut handover, plan);
                    }
                    for old in moving.iter().filter(|t| up(t)) {
                        plan.waits.insert(old.uid().to_owned(), "replacement");
                    }
                } else {
                    let why = if !copied {
                        "data"
                    } else if new.placed() {
                        "replacement"
                    } else {
                        "budget"
                    };
                    for old in &moving {
                        plan.waits.insert(old.uid().to_owned(), why);
                    }
                }
            }
        } else if !moving.is_empty() {
            // Off a draining node: stopped first if the budget allows,
            // else replaced first, as a failed replacement is, after its
            // backoff. One bound to its data waits for the budget, and for
            // the data to be copied to where it goes. Started first only
            // to keep a ready task: one not ready (an update's new task,
            // say, beside a ready old one) stops first all the same.
            let ready = moving.iter().any(|t| up(t));
            let stopping = copied && (bound || !start_first || !ready) && may_stop(&moving);
            if stopping {
                for old in &moving {
                    stop_or_hand_over(old, primary, MOVED, &mut handover, plan);
                }
            } else {
                // Not bound, it is replaced first; bound, it waits.
                let why = if !bound {
                    "replacement"
                } else if !copied {
                    "data"
                } else {
                    "budget"
                };
                for old in &moving {
                    plan.waits.insert(old.uid().to_owned(), why);
                }
            }
            if !stopping && !bound {
                let failures = list.iter().rev().take_while(|t| t.failed()).count();
                let due = list.last().map_or(now, |last| {
                    backoff(last, failures, policy.delay.as_std(), memory, now)
                });
                if due <= now {
                    created.push(new_task(slot, list));
                } else {
                    plan.wake_at(due);
                }
            }
        } else if !outdated.is_empty() {
            // The budget goes to what moves: a stateful slot the
            // disruption budget holds back, or whose new task could not
            // start before a lower ordinal is ready, leaves it to one
            // below.
            if budget > 0 && ready_below(slot) {
                if !start_first && may_stop(&outdated) {
                    budget -= 1;
                    for old in &outdated {
                        stop_or_hand_over(old, primary, UPDATED, &mut handover, plan);
                    }
                } else if !stateful {
                    budget -= 1;
                    created.push(new_task(slot, list));
                }
            }
        } else if list.iter().any(|t| t.stopping()) || held(before, false, slot) {
            // Wait for the stopping task (stop-first update, drain, or one
            // of the service this one replaced) to end.
        } else {
            // Nothing runs in the slot: start a task, unless the last one
            // ended for good or the next try is not due yet.
            if replaces(list) && ready_below(slot) {
                let failures = list.iter().rev().take_while(|t| t.failed()).count();
                let due = list.last().map_or(now, |last| {
                    backoff(last, failures, policy.delay.as_std(), memory, now)
                });
                if due <= now {
                    created.push(new_task(slot, list));
                } else {
                    plan.wake_at(due);
                }
            }
        }

        // The slot's newest number, counting the task just created.
        let newest = created
            .iter()
            .filter(|t| t.spec.service_uid == s.object.metadata.uid && slot_of(t) == *slot)
            .chain(list.iter().copied())
            .filter_map(|t| task_number(&t.object.metadata.name))
            .chain(previous.last_tasks.get(&slot.key()).copied())
            .max();
        if let Some(n) = newest {
            last_tasks.insert(slot.key(), n);
        }

        // History: keep the newest terminal tasks of the slot.
        let terminal: Vec<&&Task> = list
            .iter()
            .filter(|t| t.status.state.is_terminal())
            .collect();
        for old in terminal.iter().rev().skip(HISTORY) {
            plan.actions.push(delete(old));
        }
    }

    // A slot keeps its number though no longer wanted, so its next task's
    // name is one no task of it had: a replica's for good, a node's while
    // the node exists (its old pod may still be there when it is again).
    for (key, n) in &previous.last_tasks {
        if s.spec.mode != ServiceMode::Global || nodes.iter().any(|node| node.name() == key) {
            last_tasks.entry(key.clone()).or_insert(*n);
        }
    }

    // The update is done once every slot runs a new task only, ready and
    // past the monitor window.
    if let Some(u) = update.as_mut().filter(|u| u.state.in_progress()) {
        let monitor = s.spec.update.monitor.as_std();
        let mut done = true;
        for slot in &wanted {
            let list: &[&Task] = by_slot.get(slot).map_or(&[], Vec::as_slice);
            if list.iter().any(|t| t.active() && !current_pod(t)) {
                done = false;
                continue;
            }
            let new = list.iter().find(|t| t.active() && current_pod(t));
            match new.and_then(|t| {
                (t.status.state == TaskState::Running && t.status.ready)
                    .then(|| memory.running_at.get(t.uid()).copied())
                    .flatten()
            }) {
                Some(since) if since + monitor <= now => {}
                Some(since) => {
                    done = false;
                    plan.wake_at(since + monitor);
                }
                None => done = false,
            }
        }
        if done {
            u.state = match u.state {
                UpdateState::RollingBack => UpdateState::RolledBack,
                _ => UpdateState::Completed,
            };
        }
    }

    pause(s, tasks, nodes, plan);
    // The switchover starts once a replica can take over; until then the
    // primary waits, still serving.
    let handover = handover.filter(|_| holding.is_some_and(|(_, ready)| ready));
    let replication = replication::pass(s, tasks, nodes, memory, now, handover, &seeding, plan);
    let seeding_status = prune_seeding(s, &seeding, replication.as_ref());

    // Status, from the tasks as they are now.
    let running: Vec<&&Task> = tasks
        .iter()
        .filter(|t| t.active() && t.status.state == TaskState::Running)
        .collect();
    let status = ServiceStatus {
        observed_generation: generation,
        desired: wanted.len() as u32,
        running: running.len() as u32,
        ready: running.iter().filter(|t| t.status.ready).count() as u32,
        paused: running.iter().filter(|t| t.status.paused).count() as u32,
        virtual_ip: addrs.vip.map(|ip| ip.to_string()),
        published_ports: addrs.published,
        conflicts: addrs.conflicts,
        last_tasks,
        spec: Some(s.spec.clone()),
        update,
        autoscale,
        data_digest: if s.spec.update.roll_on_data_change {
            s.data_digest.clone()
        } else {
            String::new()
        },
        // Written by the resolver, not by this pass.
        images,
        linux_images: running
            .iter()
            .flat_map(|t| &t.status.linux_images)
            .map(|i| {
                let recipe = legion_api::image::native_recipe(i).unwrap_or_default();
                (i.clone(), recipe.to_owned())
            })
            .collect(),
        replication,
        read_virtual_ip: addrs.read_vip.map(|ip| ip.to_string()),
        // Written by the archiver, not by this pass; gone with the
        // archiving.
        archive: s
            .spec
            .replication
            .as_ref()
            .and_then(|r| r.archive.as_ref())
            .and_then(|_| s.object.status.get("archive"))
            .and_then(|v| serde_json::from_value(v.clone()).ok()),
        restore: restore.map(|mut r| {
            // Done once the restored member has served as the primary.
            if r.phase == RestorePhase::Replaying && replication_served(s, tasks) {
                r.phase = RestorePhase::Done;
            }
            r
        }),
        seeding: seeding_status,
    };
    let status = serde_json::to_value(&status).expect("status serialises");
    if s.object.status != status {
        let mut o = s.object.clone();
        o.status = status;
        plan.actions
            .push(Action::Update(o, s.object.metadata.version));
    }
}

/// What the leader's restorer last wrote of a restore, while the Service
/// asks for one.
fn restore_of(s: &Service) -> Option<RestoreStatus> {
    s.spec.replication.as_ref()?.restore.as_ref()?;
    s.object
        .status
        .get("restore")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
}

/// The restored member serves as the primary: the replication pass saw it
/// healthy as one (it records where it got to), and it runs.
fn replication_served(s: &Service, tasks: &[&Task]) -> bool {
    let st: Option<legion_api::replication::ReplicationStatus> = s
        .object
        .status
        .get("replication")
        .and_then(|v| serde_json::from_value(v.clone()).ok());
    st.is_some_and(|st| st.primary_position.is_some()) && tasks.iter().any(|t| t.active())
}

/// The Volumes a stateful service's claims ask for, one per claim and
/// wanted ordinal: made when missing, and resized with the claim. They stay
/// when the service shrinks or goes, as the data in them may be wanted
/// again.
/// What the leader's seeder last wrote of snapshot seeding (`status.seeding`).
fn seeding_of(s: &Service) -> BTreeMap<String, SeedStatus> {
    if s.spec.replication.is_none() {
        return BTreeMap::new();
    }
    s.object
        .status
        .get("seeding")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
        .unwrap_or_default()
}

/// Whether `slot` should be held back from creating empty claim Volumes and a
/// Task so `crate::seed` can populate its ZFS Volume(s) from a healthy member.
fn holds_for_seed(
    s: &Service,
    slot: &Slot,
    volumes: &Volumes,
    by_slot: &BTreeMap<Slot, Vec<&Task>>,
    rep: Option<&legion_api::replication::ReplicationStatus>,
    seeding: &BTreeMap<String, SeedStatus>,
) -> bool {
    let Slot::Replica(ord) = *slot else {
        return false;
    };
    if !crate::seed::wants_snapshot_seed(&s.spec, rep) {
        return false;
    }
    let (ns, svc) = s.key();
    let member = format!("{svc}-{ord}");
    let primary_name = rep.and_then(|st| st.primary.as_deref()).unwrap_or("");
    if member == primary_name || (primary_name.is_empty() && ord == 0) {
        return false;
    }
    if seeding
        .get(&member)
        .is_some_and(|st| st.phase == SeedPhase::Fallback)
    {
        return false;
    }
    // If a task is already active in this slot, never hold it back.
    if by_slot
        .get(slot)
        .is_some_and(|list| list.iter().any(|t| t.active()))
    {
        return false;
    }
    // Hold while at least one claim Volume for this slot does not exist yet.
    s.spec.pod.claims().any(|(claim, _)| {
        let vname = claim_volume(claim, svc, ord);
        !volumes.contains_key(&(ns.to_owned(), vname))
    })
}

/// Carries over `status.seeding` from the Service while dropping entries for
/// scaled-down ordinals or members that have finished joining and report healthy.
fn prune_seeding(
    s: &Service,
    seeding: &BTreeMap<String, SeedStatus>,
    rep: Option<&legion_api::replication::ReplicationStatus>,
) -> BTreeMap<String, SeedStatus> {
    if s.spec.replication.is_none() || s.spec.stopped || seeding.is_empty() {
        return BTreeMap::new();
    }
    let svc = &s.object.metadata.name;
    let n = s.spec.replicas.unwrap_or(1);
    seeding
        .iter()
        .filter(|(member, st)| {
            let ord = member
                .strip_prefix(svc.as_str())
                .and_then(|r| r.strip_prefix('-'))
                .and_then(|r| r.parse::<u32>().ok());
            if !ord.is_some_and(|i| i < n) {
                return false;
            }
            let healthy = rep
                .and_then(|r| r.members.get(*member))
                .is_some_and(|m| m.status.healthy);
            !(healthy && matches!(st.phase, SeedPhase::Seeded | SeedPhase::Fallback))
        })
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

fn claims(
    s: &Service,
    wanted: &[Slot],
    seeding_slots: &BTreeSet<Slot>,
    volumes: &Volumes,
    plan: &mut Plan,
) {
    let (namespace, svc) = s.key();
    for slot in wanted {
        if seeding_slots.contains(slot) {
            continue;
        }
        let Slot::Replica(n) = slot else { continue };
        for (claim, src) in s.spec.pod.claims() {
            let name = claim_volume(claim, svc, *n);
            match volumes.get(&(namespace.to_owned(), name.clone())) {
                None => {
                    let spec = VolumeSpec {
                        size: src.size,
                        volume_mode: src.volume_mode,
                        sparse: src.sparse,
                        volblocksize: src.volblocksize,
                        replica: src.replica.clone(),
                        snapshots: src.snapshots.clone(),
                        backup: src.backup.clone(),
                        ..Default::default()
                    };
                    let mut o = Object::new(
                        Kind::Volume,
                        namespace,
                        &name,
                        serde_json::to_value(&spec).expect("serialises"),
                    );
                    o.metadata
                        .labels
                        .insert(LABEL_SERVICE.to_owned(), svc.to_owned());
                    plan.actions.push(Action::Create(o));
                }
                Some(v)
                    if v.spec.driver == VolumeDriver::Zfs
                        && v.object
                            .metadata
                            .labels
                            .get(LABEL_SERVICE)
                            .map(String::as_str)
                            == Some(svc) =>
                {
                    // Block volumes (zvols) may grow, never shrink, and their
                    // immutable storage settings (`volumeMode`, `sparse`,
                    // `volblocksize`) stay as created.
                    let next_size = if v.spec.volume_mode.is_block() {
                        match (v.spec.size, src.size) {
                            (Some(cur), Some(want)) if want < cur => Some(cur),
                            (_, want) => want,
                        }
                    } else {
                        src.size
                    };
                    if v.spec.size != next_size
                        || v.spec.replica != src.replica
                        || v.spec.snapshots != src.snapshots
                        || v.spec.backup != src.backup
                    {
                        let mut o = v.object.clone();
                        o.spec = serde_json::to_value(VolumeSpec {
                            size: next_size,
                            replica: src.replica.clone(),
                            snapshots: src.snapshots.clone(),
                            backup: src.backup.clone(),
                            ..v.spec.clone()
                        })
                        .expect("serialises");
                        plan.actions
                            .push(Action::Update(o, v.object.metadata.version));
                    }
                }
                Some(_) => {}
            }
        }
    }
}

/// The service's rolling update after this pass: started when the pod in
/// the spec changed since the last pass (a rollback when it went back to
/// the spec the update came from), and stopped by a new task failing
/// before it outlived the monitor window, as `failureAction` says. `None`
/// when the service's spec was just written back for a rollback, which the
/// next pass picks up.
fn track_update(
    s: &Service,
    tasks: &[&Task],
    previous: &ServiceStatus,
    memory: &Memory,
    plan: &mut Plan,
) -> Option<Option<UpdateStatus>> {
    let mut update = previous.update.clone();
    if let Some(old) = previous.spec.as_ref()
        && (old.pod != s.spec.pod
            || (s.spec.update.roll_on_data_change && previous.data_digest != s.data_digest))
    {
        let pod_changed = old.pod != s.spec.pod;
        // Back to the spec before a forward update. Going to the spec a
        // rollback undoes, under way or done, is a new update: the
        // rollback's tasks have returned to its snapshot, or drop it.
        let back = pod_changed
            && update.as_ref().is_some_and(|u| {
                u.previous == s.spec
                    && matches!(
                        u.state,
                        UpdateState::Updating | UpdateState::Paused | UpdateState::Completed
                    )
            });
        // A rollback returns to the snapshot of the update it undoes.
        let snapshot = match &update {
            Some(u) if back => u.snapshot.clone(),
            _ => (s.spec.mode == ServiceMode::Stateful && s.spec.update.snapshot)
                .then(|| update_snapshot(s.object.metadata.generation)),
        };
        update = Some(UpdateStatus {
            state: if back {
                UpdateState::RollingBack
            } else {
                UpdateState::Updating
            },
            message: if pod_changed {
                String::new()
            } else {
                "data changed".to_owned()
            },
            generation: s.object.metadata.generation,
            previous: old.clone(),
            // From the tasks that ran it: the status has the new pod's
            // images by now, as they were resolved before this pass.
            previous_images: tasks
                .iter()
                .find(|t| t.spec.pod == old.pod)
                .map(|t| t.spec.images.clone())
                .unwrap_or_default(),
            snapshot,
        });
    }
    let Some(u) = update.as_mut().filter(|u| u.state.in_progress()) else {
        return Some(update);
    };
    let monitor = s.spec.update.monitor.as_std();
    let failed = tasks.iter().find(|t| {
        t.spec.service_generation >= u.generation
            && task_current(t, s)
            && t.failed()
            && match (
                memory.running_at.get(t.uid()),
                memory.failed_at.get(t.uid()),
            ) {
                (Some(ran), Some(failed)) => *failed < *ran + monitor,
                // Failed before this leader's time: not news.
                (None, Some(failed)) => memory.began.is_none_or(|b| *failed > b),
                _ => true,
            }
    });
    let Some(t) = failed else {
        return Some(update);
    };
    let why = match t.status.message.as_str() {
        "" => format!("task {} failed", t.object.metadata.name),
        m => format!("task {} failed: {m}", t.object.metadata.name),
    };
    match (u.state, s.spec.update.failure_action) {
        (UpdateState::RollingBack, _) => {
            u.state = UpdateState::RollbackPaused;
            u.message = format!("rollback paused: {why}");
        }
        (_, FailureAction::Continue) => {}
        (_, FailureAction::Pause) => {
            u.state = UpdateState::Paused;
            u.message = format!("update paused: {why}");
        }
        (_, FailureAction::Rollback) if u.previous.pod == s.spec.pod => {
            // A data-only rollout cannot roll back the Config/Secret object itself.
            u.state = UpdateState::Paused;
            u.message = format!("update paused (data change cannot roll back): {why}");
        }
        (_, FailureAction::Rollback) => {
            // The spec goes back as it was, and the status with it: the
            // rollback is under way, from the spec it undoes, and the next
            // pass sees no change to track.
            u.state = UpdateState::RollingBack;
            u.message = format!("rolled back: {why}");
            let back = std::mem::replace(&mut u.previous, s.spec.clone());
            let mut o = s.object.clone();
            o.spec = serde_json::to_value(&back).expect("serialises");
            let mut status = previous.clone();
            status.spec = Some(back);
            status.update = update;
            o.status = serde_json::to_value(&status).expect("serialises");
            plan.actions
                .push(Action::Update(o, s.object.metadata.version));
            return None;
        }
    }
    Some(update)
}

/// When a slot whose last task failed gets a new one: the restart delay
/// (at least a second), doubled for each failure in a row, counted from
/// when the failure was first seen.
fn backoff(
    last: &Task,
    failures: usize,
    delay: Duration,
    memory: &Memory,
    now: Instant,
) -> Instant {
    let fenced = fenced_until(last, memory, now);
    if failures == 0 {
        return fenced.unwrap_or(now);
    }
    let base = delay.max(Duration::from_secs(1));
    let wait = base
        .saturating_mul(1 << (failures - 1).min(16))
        .min(MAX_BACKOFF);
    let due = memory.failed_at.get(last.uid()).copied().unwrap_or(now) + wait;
    fenced.map_or(due, |f| f.max(due))
}

/// Beyond a pod's stop grace period, what its replacement waits for the
/// agent of a node cut off to have stopped it: the agent's check comes
/// every half second, and the leader marks a node down up to a second late.
const FENCE_MARGIN: Duration = Duration::from_secs(5);

/// Until when an orphaned task that must not run twice (`onPartition:
/// stop`) holds its slot: its node's agent, cut off as long as the leader
/// took to mark the node down, stops it, within its stop grace period.
fn fenced_until(last: &Task, memory: &Memory, now: Instant) -> Option<Instant> {
    (last.status.state == TaskState::Orphaned
        && last.spec.pod.on_partition == legion_api::service::OnPartition::Stop)
        .then(|| {
            memory.orphaned_at.get(last.uid()).copied().unwrap_or(now)
                + last.spec.pod.stop_grace_period.as_std()
                + FENCE_MARGIN
        })
}

/// The `n` of a task named `<service>-<slot>-<n>`.
fn task_number(name: &str) -> Option<u64> {
    name.rsplit('-').next()?.parse().ok()
}

/// The message of a task stopped before it was placed: one a global
/// service or job names its node for from the start, though it never ran
/// there.
pub const NEVER_PLACED: &str = "stopped before it was scheduled";

fn slot_of(t: &Task) -> Slot {
    match t.spec.slot {
        Some(n) => Slot::Replica(n),
        None => Slot::Node(t.spec.node.clone()),
    }
}

/// A new task for `slot`, named `<service>-<slot>-<n>` with `n` counting up
/// within the slot, past every task it has had (`last`, from the service's
/// status, remembers deleted ones).
/// `<service>-<slot>-<n>`. Past the 63 bytes a name may have, the front
/// is cut and a hash of what was cut off keeps it apart from other
/// services' and slots' (long names once took each other's).
fn task_name(svc: &str, slot: &str, n: u64) -> String {
    let base = format!("{svc}-{slot}");
    let suffix = format!("-{n}");
    if base.len() + suffix.len() <= 63 {
        return format!("{base}{suffix}");
    }
    use sha2::Digest;
    let digest = sha2::Sha256::digest(base.as_bytes());
    let hash: String = digest[..4].iter().map(|b| format!("{b:02x}")).collect();
    let keep = 63 - suffix.len() - hash.len() - 1;
    format!("{}-{hash}{suffix}", base[..keep].trim_end_matches('-'))
}

/// What a pod's tasks run each image as, by digest; `None` while its images
/// are being resolved, when no task may be made for it. A pod with nothing to
/// resolve, or a cluster with a node that can't run pins, runs them as named;
/// but one an `ImagePolicy` covers (`covered`) waits for the resolver's check
/// whatever it names, until then, so its signature is never skipped.
pub(super) fn pins(
    pod: &PodSpec,
    images: Option<&ImageStatus>,
    nodes: &[Node],
    covered: bool,
) -> Option<BTreeMap<String, String>> {
    if covered {
        let images = images?;
        return images
            .ready_for(&crate::images::pod_hash(pod))
            .then(|| images.resolved.clone());
    }
    // One that doesn't parse can't be pulled either: the node says so.
    let wanted = crate::images::to_resolve(pod).unwrap_or_default();
    // As the resolver asks: with no node, or one that can't run pins.
    if wanted.is_empty() || nodes.is_empty() || !nodes.iter().all(|n| n.status.image_pins) {
        return Some(BTreeMap::new());
    }
    let images = images?;
    images
        .ready_for(&crate::images::pod_hash(pod))
        .then(|| images.resolved.clone())
}

fn new_task(
    s: &Service,
    slot: &Slot,
    history: &[&Task],
    last: &BTreeMap<String, u64>,
    pins: &BTreeMap<String, String>,
) -> Task {
    let svc = &s.object.metadata.name;
    let n = history
        .iter()
        .filter_map(|t| task_number(&t.object.metadata.name))
        .chain(last.get(&slot.key()).copied())
        .max()
        .unwrap_or(0)
        + 1;
    let (slot_part, replica, node) = match slot {
        Slot::Replica(r) => (r.to_string(), Some(*r), String::new()),
        Slot::Node(node) => (node.clone(), None, node.clone()),
    };
    let name = task_name(svc, &slot_part, n);
    let spec = TaskSpec {
        service: svc.clone(),
        service_uid: s.object.metadata.uid.clone(),
        service_generation: s.object.metadata.generation,
        job: false,
        slot: replica,
        stateful: s.spec.mode == ServiceMode::Stateful,
        node,
        desired_state: DesiredState::Running,
        // Paused, if the service is, once on a node that can pause it:
        // see [`paused`].
        paused: false,
        pod: s.spec.pod.clone(),
        images: pins.clone(),
        snapshot: None,
        // A database's member knows its role from the start, as its agent
        // may start it before the next pass: the topology follows.
        replication: replication::initial(s, replica),
    };
    let mut object = Object::new(
        Kind::Task,
        &s.object.metadata.namespace,
        &name,
        serde_json::to_value(&spec).expect("spec serialises"),
    );
    object
        .metadata
        .labels
        .insert(LABEL_SERVICE.to_owned(), svc.clone());
    if s.spec.update.roll_on_data_change && !s.data_digest.is_empty() {
        object.metadata.labels.insert(
            legion_api::data::LABEL_DATA_DIGEST.to_owned(),
            s.data_digest.clone(),
        );
    }
    Task {
        object,
        spec,
        status: TaskStatus::default(),
    }
}

/// The protocol from which an agent pauses a task ([`TaskSpec::paused`]).
const PAUSES: u32 = 3;

/// The oldest agent protocol that supports `local://` built-in cluster registry images.
const CLUSTER_REGISTRY: u32 = 7;
/// The oldest agent protocol that supports workload identities (`pod.identity`, DESIGN.md §6.11).
const WORKLOAD_IDENTITY: u32 = 8;

/// A paused service's tasks told to pause, a resumed one's to resume, in
/// their spec, for their agents. Only on nodes whose agent reads it: a task
/// on an older node, or not yet placed, runs on (and is paused once it is
/// on a node that can). A task with another action planned waits for the
/// next pass, as both would write it.
fn pause(s: &Service, tasks: &[&Task], nodes: &[Node], plan: &mut Plan) {
    let want = s.spec.paused && !s.spec.stopped;
    for t in tasks {
        if t.spec.paused == want
            || t.spec.desired_state != DesiredState::Running
            || t.status.state.is_terminal()
        {
            continue;
        }
        if want {
            let pauses = nodes
                .iter()
                .find(|n| n.name() == t.spec.node)
                .is_some_and(|n| {
                    legion_api::protocol::Protocol::said(
                        n.status.protocol.speaks,
                        n.status.protocol.oldest,
                    )
                    .speaks
                        >= PAUSES
                });
            if !pauses {
                continue;
            }
        }
        let key = t.object.key();
        if plan.actions.iter().any(|a| a.key() == key) {
            continue;
        }
        let mut o = t.object.clone();
        if want {
            o.spec["paused"] = true.into();
        } else if let Some(spec) = o.spec.as_object_mut() {
            spec.remove("paused");
        }
        plan.actions
            .push(Action::Update(o, t.object.metadata.version));
    }
}

/// Why a replicated database's primary hands over: what would stop it.
const MOVED: &str = "the primary is moving off its node";
const UPDATED: &str = "a rolling update replaces the primary";
const SCALED_DOWN: &str = "scaling down removes the primary";

/// Stops `t`, unless it is a replicated database's `primary` that hands
/// over to a replica first: it then runs on (`switchover`) and the
/// replication pass starts the switchover, after which it is a replica
/// and stops as any.
fn stop_or_hand_over(
    t: &Task,
    primary: Option<&str>,
    why: &'static str,
    handover: &mut Option<&'static str>,
    plan: &mut Plan,
) {
    if primary == Some(t.uid()) {
        hand_over(t, why, handover, plan);
    } else {
        plan.actions.push(stop(t));
    }
}

fn hand_over(t: &Task, why: &'static str, handover: &mut Option<&'static str>, plan: &mut Plan) {
    handover.get_or_insert(why);
    plan.waits.insert(t.uid().to_owned(), "switchover");
}

fn stop(t: &Task) -> Action {
    let mut o = t.object.clone();
    o.spec["desiredState"] = serde_json::to_value(DesiredState::Shutdown).expect("serialises");
    Action::Update(o, t.object.metadata.version)
}

fn delete(t: &Task) -> Action {
    Action::Delete(t.object.key(), t.object.metadata.version)
}

/// The Volume objects a pod mounts that are not a stateful task's own.
pub(super) fn shared_volumes(s: &Service) -> Vec<String> {
    s.spec
        .pod
        .volumes
        .iter()
        .filter_map(|v| Some(v.volume.as_ref()?.name.clone()))
        .collect()
}

/// Whether the global tasks of `s` in `slot` (`list`) stay, though their
/// node takes no new one: it is paused, suspect or tainted `NoSchedule`,
/// which keep new tasks off and no more. They go from a node drained, down
/// or vanished, one whose taints evict them or that the service may no
/// longer run on, one the data they mount is no longer on, or once that
/// data, moving off it, has been copied.
fn kept_global(
    slot: &Slot,
    list: &[&Task],
    nodes: &[Node],
    s: &Service,
    volumes: &Volumes,
) -> bool {
    let Slot::Node(name) = slot else {
        return false;
    };
    if s.spec.stopped {
        return false;
    }
    let Some(n) = nodes.iter().find(|n| n.name() == name) else {
        return false;
    };
    let namespace = &s.object.metadata.namespace;
    let (os, arch, linux) = n.status.platform.runs();
    matches!(n.status.state, NodeState::Ready | NodeState::Suspect)
        && !s.refused.contains(&(os.to_owned(), arch.to_owned(), linux))
        && n.spec.availability != Availability::Drain
        && !n.repels(s, TaintEffect::NoExecute)
        && !(n.status.platform.no_limits && s.spec.pod.limited())
        && !(n.status.platform.no_zfs && needs_zfs(s, volumes, &shared_volumes(s)))
        && constraints_hold(s, n)
        && shared_volumes(s)
            .iter()
            .filter_map(|v| home(volumes, namespace, v))
            .all(|home| home == name)
        && !list
            .iter()
            .any(|t| t.active() && migrate::leaving(t, volumes) && migrate::copied(t, volumes))
}

/// Whether `s` (mounting `mounts`) needs ZFS-only features (`update.snapshot`,
/// `volumeMode: block`, `replica`, `snapshots`, or `backup`) and therefore
/// cannot be placed on a `--no-zfs` node.
fn needs_zfs(s: &Service, volumes: &Volumes, mounts: &[String]) -> bool {
    if s.spec.mode == ServiceMode::Stateful && s.spec.update.snapshot {
        return true;
    }
    if s.spec.pod.claims().any(|(_, c)| {
        c.volume_mode.is_block()
            || c.replica.is_some()
            || !c.snapshots.is_empty()
            || c.backup.is_some()
    }) {
        return true;
    }
    let namespace = &s.object.metadata.namespace;
    mounts.iter().any(|v| {
        volumes
            .get(&(namespace.clone(), v.clone()))
            .is_some_and(|v| v.spec.requires_zfs())
    })
}

fn constraints_hold(s: &Service, n: &Node) -> bool {
    s.spec
        .placement
        .constraints
        .iter()
        .all(|c| c.parse::<Constraint>().is_ok_and(|c| matches(&c, n)))
}

/// Whether `n` may run tasks of `s` that mount the Volumes `mounts` at
/// all; requests are checked when placing.
fn eligible(
    n: &Node,
    s: &Service,
    volumes: &Volumes,
    mounts: &[String],
) -> Result<(), &'static str> {
    if n.status.state != NodeState::Ready {
        return Err("not ready");
    }
    if n.spec.availability != Availability::Active {
        return Err("not active");
    }
    // What runs there stays (`stays`): only new work keeps off.
    if n.status.host_blocked(&n.spec).is_some() {
        return Err("the host lacks what it requires (legion doctor)");
    }
    if n.repels(s, TaintEffect::NoSchedule) || n.repels(s, TaintEffect::NoExecute) {
        return Err("taints");
    }
    if n.status.platform.no_limits && s.spec.pod.limited() {
        return Err("no limits (cgroups v2)");
    }
    if n.status.platform.no_zfs && needs_zfs(s, volumes, mounts) {
        return Err("requires ZFS (node runs with --no-zfs)");
    }
    if s.spec.replication.is_some() && !replication::reads(n) {
        return Err("its agent is too old to replicate a database (protocol 4)");
    }
    if s.spec.pod.uses_cluster_registry()
        && legion_api::protocol::Protocol::said(n.status.protocol.speaks, n.status.protocol.oldest)
            .speaks
            < CLUSTER_REGISTRY
    {
        return Err("its agent is too old for local:// cluster registry images (protocol 7)");
    }
    if s.spec.pod.uses_workload_identity()
        && legion_api::protocol::Protocol::said(n.status.protocol.speaks, n.status.protocol.oldest)
            .speaks
            < WORKLOAD_IDENTITY
    {
        return Err("its agent is too old for workload identities (protocol 8)");
    }
    let (os, arch, linux) = n.status.platform.runs();
    if s.refused.contains(&(os.to_owned(), arch.to_owned(), linux)) {
        return Err("no image for its platform");
    }
    let namespace = &s.object.metadata.namespace;
    // Its data went with a removed node: no node holds it, and one would
    // start it empty.
    let lost = mounts.iter().any(|v| {
        volumes
            .get(&(namespace.clone(), v.clone()))
            .is_some_and(|v| !v.status.lost.is_empty())
    });
    if lost {
        return Err(
            "volume lost with its node (`legion volume restore --replace`, or delete it to start empty)",
        );
    }
    // A task starting now would hold the data where it no longer stays.
    let moving = mounts.iter().any(|v| {
        volumes
            .get(&(namespace.clone(), v.clone()))
            .is_some_and(|v| v.status.migration.is_some())
    });
    if moving {
        return Err("volume moving");
    }
    let elsewhere = mounts
        .iter()
        .filter_map(|v| home(volumes, namespace, v))
        .any(|home| home != n.name());
    if elsewhere {
        return Err("volume on another node");
    }
    if !constraints_hold(s, n) {
        return Err("constraints");
    }
    Ok(())
}

fn matches(c: &Constraint, n: &Node) -> bool {
    let actual = match &c.attribute {
        NodeAttribute::Name => Some(n.object.metadata.name.as_str()),
        NodeAttribute::Hostname => Some(n.status.hostname.as_str()),
        NodeAttribute::Role => Some(n.spec.role.as_str()),
        NodeAttribute::Os => Some(n.status.platform.os.as_str()),
        NodeAttribute::Arch => Some(n.status.platform.arch.as_str()),
        NodeAttribute::Linux => Some(if n.status.platform.linux {
            "true"
        } else {
            "false"
        }),
        NodeAttribute::Label(k) => n.object.metadata.labels.get(k).map(String::as_str),
    };
    (actual == Some(c.value.as_str())) == c.equal
}

/// The values of the labels `keys` on `n`, for a spread preference.
fn group<'a>(n: &'a Node, keys: &[&str]) -> Vec<Option<&'a String>> {
    keys.iter()
        .map(|k| n.object.metadata.labels.get(*k))
        .collect()
}

/// Requests placed on a node, and its tasks per owner (Service or Job, by
/// uid: one of each may share a name).
#[derive(Debug, Default, Clone)]
struct Load {
    cpu: u64,
    memory: u64,
    per_service: BTreeMap<String, u32>,
}

impl Load {
    fn add(&mut self, t: &Task) {
        let r = t.spec.pod.requests();
        self.cpu = self.cpu.saturating_add(r.cpu.0);
        self.memory = self.memory.saturating_add(r.memory.0);
        *self
            .per_service
            .entry(t.spec.service_uid.clone())
            .or_default() += 1;
    }
}

/// Lower is better: an untolerated `PreferNoSchedule` taint, tasks of
/// services preferred away less those of services preferred near, tasks of
/// the same service in the node's group for each spread preference, on the
/// node, then requested CPU and memory in thousandths.
type Score = (bool, i64, Vec<u32>, u32, u64, u64);

/// A sum past u64 fits nowhere; an allocatable of 0 is not known, and
/// limits nothing.
fn exceeds(load: u64, request: u64, alloc: u64) -> bool {
    alloc > 0 && load.checked_add(request).is_none_or(|sum| sum > alloc)
}

/// Making room on `node` for a task of `priority` requesting `requests`:
/// the tasks of lower priority to stop there, fewest and lowest first, once
/// those stopping already (or chosen this pass) are counted gone; empty if
/// those suffice. `None` if even all of them would not make room. Global
/// services' tasks and Jobs' are never stopped: they would come back.
#[allow(clippy::too_many_arguments)]
fn preemption<'a>(
    node: &str,
    load: &Load,
    alloc: legion_api::node::Capacity,
    requests: legion_api::service::PodRequests,
    priority: i32,
    tasks: &'a [Task],
    priority_of: &dyn Fn(&Task) -> Option<i32>,
    chosen: &BTreeSet<ObjectKey>,
) -> Option<Vec<&'a Task>> {
    let (mut cpu, mut memory) = (load.cpu, load.memory);
    let fits = |cpu: u64, memory: u64| {
        !exceeds(cpu, requests.cpu.0, alloc.cpu.0)
            && !exceeds(memory, requests.memory.0, alloc.memory.0)
    };
    let on: Vec<&Task> = tasks
        .iter()
        .filter(|t| t.placed() && t.spec.node == node)
        .collect();
    let mut lower = Vec::new();
    for t in on {
        let r = t.spec.pod.requests();
        if t.stopping() || chosen.contains(&t.object.key()) {
            cpu = cpu.saturating_sub(r.cpu.0);
            memory = memory.saturating_sub(r.memory.0);
        } else if let Some(p) = priority_of(t)
            && p < priority
            && !t.spec.job
        {
            lower.push((p, t));
        }
    }
    if fits(cpu, memory) {
        return Some(Vec::new());
    }
    // The lowest first, and of those the largest, so fewest go.
    lower.sort_by_key(|(p, t)| {
        let r = t.spec.pod.requests();
        (*p, std::cmp::Reverse(r.cpu.0.saturating_add(r.memory.0)))
    });
    let mut victims = Vec::new();
    for (_, t) in lower {
        let r = t.spec.pod.requests();
        cpu = cpu.saturating_sub(r.cpu.0);
        memory = memory.saturating_sub(r.memory.0);
        victims.push(t);
        if fits(cpu, memory) {
            return Some(victims);
        }
    }
    None
}

/// A container of `pod` that requests nothing of what `quota` limits, CPU
/// or memory, and which.
fn unrequested<'a>(quota: &Quota, pod: &'a PodSpec) -> Option<(&'a str, &'static str)> {
    pod.containers().find_map(|c| {
        let r = &c.resources.requests;
        if quota.cpu.is_some() && r.cpu.is_none_or(|n| n.0 == 0) {
            Some((c.name.as_str(), "cpu"))
        } else if quota.memory.is_some() && r.memory.is_none_or(|n| n.0 == 0) {
            Some((c.name.as_str(), "memory"))
        } else {
            None
        }
    })
}

/// Volumes used one node at a time that a task orphaned on a node still in
/// the cluster used: its pod may still run there, cut off, until the node
/// is back and says it stopped, or is removed (docs/PARTITIONS.md). Until
/// then no other task takes them, and no move of theirs finishes.
pub(super) fn held_by_orphans(
    tasks: &[Task],
    nodes: &[Node],
    volumes: &Volumes,
) -> BTreeSet<(String, String)> {
    tasks
        .iter()
        .filter(|t| {
            t.status.state == TaskState::Orphaned && nodes.iter().any(|n| n.name() == t.spec.node)
        })
        .flat_map(|t| {
            t.spec
                .volumes()
                .into_iter()
                .map(move |v| (t, (t.object.metadata.namespace.clone(), v)))
        })
        .filter(|(t, k)| {
            volumes.get(k).is_some_and(|v| match v.spec.access() {
                Access::Shared => false,
                // Data handed to another node (a replica taken over) is no
                // longer what the orphan's pod could write to.
                Access::Local => v.status.node.is_empty() || v.status.node == t.spec.node,
                Access::Single => true,
            })
        })
        .map(|(_, k)| k)
        .collect()
}

/// Places pending tasks: hold those their namespace's quota has no room
/// for, filter nodes (eligible, requests fit), then prefer a node without
/// an untolerated `PreferNoSchedule` taint, then one whose group under
/// each spread preference in turn (nodes with the same values of its
/// label and the ones before it) has the fewest tasks of the same
/// service, then the node with the fewest, then the least requested. New
/// tasks are created already placed; existing pending ones are updated. A
/// global task names its node from the start, but is pending, and not
/// sent to the agent, until placed there.
#[allow(clippy::too_many_arguments)]
fn schedule(
    services: &[&Service],
    tasks: &[Task],
    created: Vec<Task>,
    nodes: &[Node],
    volumes: &Volumes,
    namespaces: &Namespaces,
    plan: &mut Plan,
) {
    let quotas = &namespaces.quotas;
    let mut load: BTreeMap<String, Load> = BTreeMap::new();
    let mut used: BTreeMap<String, Usage> = BTreeMap::new();
    for t in tasks.iter().filter(|t| t.placed()) {
        load.entry(t.spec.node.clone()).or_default().add(t);
        used.entry(t.object.metadata.namespace.clone())
            .or_default()
            .add_tasks(t.spec.pod.requests(), 1);
    }

    // Never-placed tasks told to stop have no agent to report for them.
    for t in tasks
        .iter()
        .filter(|t| t.status.state == TaskState::Pending && t.stopping())
    {
        let mut o = t.object.clone();
        o.status = serde_json::to_value(TaskStatus {
            state: TaskState::Shutdown,
            message: NEVER_PLACED.into(),
            ..Default::default()
        })
        .expect("serialises");
        plan.actions
            .push(Action::Update(o, t.object.metadata.version));
    }

    let touched: BTreeSet<ObjectKey> = plan.actions.iter().map(Action::key).collect();
    let existing = tasks.iter().filter(|t| {
        t.active() && t.status.state == TaskState::Pending && !touched.contains(&t.object.key())
    });
    let pending: Vec<(Task, Option<&Task>)> = existing
        .map(|t| (t.clone(), Some(t)))
        .chain(created.into_iter().map(|t| (t, None)))
        .collect();

    let priority = |t: &Task| {
        services
            .iter()
            .find(|s| s.owns(t))
            .map_or(0, |s| s.spec.priority)
    };
    // Higher priority placed first; otherwise in the order they came.
    let mut pending = pending;
    pending.sort_by_key(|(t, _)| std::cmp::Reverse(priority(t)));
    // Each service's uid by namespace and name, for affinity.
    let uids: BTreeMap<(&str, &str), &str> = services
        .iter()
        .map(|s| {
            (
                (
                    s.object.metadata.namespace.as_str(),
                    s.object.metadata.name.as_str(),
                ),
                s.object.metadata.uid.as_str(),
            )
        })
        .collect();
    // What a preemption may stop: tasks of replicated services, at their
    // priority.
    let victim_priority = |t: &Task| {
        services
            .iter()
            .find(|s| s.owns(t))
            .filter(|s| s.spec.mode != legion_api::service::ServiceMode::Global)
            .map(|s| s.spec.priority)
    };
    let mut preempted: BTreeSet<ObjectKey> = BTreeSet::new();
    let orphaned = held_by_orphans(tasks, nodes, volumes);
    // Volumes one node at a time may have, not yet on one, that a placed
    // task took, in this pass or before its node claimed them: other
    // tasks of theirs go to the same node.
    let mut taken: BTreeMap<(String, String), String> = BTreeMap::new();
    let take = |taken: &mut BTreeMap<_, _>, t: &Task| {
        for v in t.spec.volumes() {
            let key = (t.object.metadata.namespace.clone(), v);
            if volumes
                .get(&key)
                .is_some_and(|v| v.spec.access() != Access::Shared)
                && home(volumes, &key.0, &key.1).is_none()
            {
                taken.insert(key, t.spec.node.clone());
            }
        }
    };
    for t in tasks.iter().filter(|t| t.placed()) {
        take(&mut taken, t);
    }
    for (mut t, original) in pending {
        let Some(s) = services.iter().find(|s| s.owns(&t)) else {
            continue;
        };
        let requests = t.spec.pod.requests();
        let namespace = t.object.metadata.namespace.clone();
        let before = used.get(&namespace).copied().unwrap_or_default();
        let mut after = before;
        after.add_tasks(requests, 1);
        let over = quotas
            .get(&namespace)
            .map(|q| q.exceeded(&before, &after))
            .unwrap_or_default();
        // One asking for nothing a quota limits would run outside it: from
        // before the quota, or past admission while it was set.
        let unasked = quotas
            .get(&namespace)
            .and_then(|q| unrequested(q, &t.spec.pod));
        // Admitted under the namespace's security as it was: one that no
        // longer allows how its jails are loosened starts none of them.
        let denied = namespaces.refuses(&namespace, &t.spec.pod);
        let owner = &s.object.metadata.uid;
        let on = |node: &str| {
            load.get(node)
                .and_then(|l| l.per_service.get(owner))
                .copied()
                .unwrap_or(0)
        };
        let spread: Vec<&str> = s
            .spec
            .placement
            .preferences
            .iter()
            .map(|p| p.label())
            .collect();
        let mut reasons: BTreeMap<&str, usize> = BTreeMap::new();
        let mut best: Option<(&str, Score)> = None;
        // Tasks of the service named in this namespace on a node.
        let of = |node: &str, service: &str| {
            uids.get(&(namespace.as_str(), service))
                .and_then(|uid| load.get(node).and_then(|l| l.per_service.get(*uid)))
                .copied()
                .unwrap_or(0)
        };
        let placement = &s.spec.placement;
        // Where a preemption could make room: the node, and what it stops.
        let mut room: Vec<(&str, Vec<&Task>)> = Vec::new();
        for n in nodes
            .iter()
            .filter(|_| over.is_empty() && unasked.is_none() && denied.is_none())
        {
            let name = n.object.metadata.name.as_str();
            if !t.spec.node.is_empty() && t.spec.node != name {
                continue;
            }
            if let Err(why) = eligible(n, s, volumes, &t.spec.volumes()) {
                *reasons.entry(why).or_default() += 1;
                continue;
            }
            if t.spec.volumes().into_iter().any(|v| {
                taken
                    .get(&(namespace.clone(), v))
                    .is_some_and(|node| node != name)
            }) {
                *reasons.entry("volume on another node").or_default() += 1;
                continue;
            }
            if t.spec
                .volumes()
                .into_iter()
                .any(|v| orphaned.contains(&(namespace.clone(), v)))
            {
                *reasons
                    .entry("volume held by an orphaned task")
                    .or_default() += 1;
                continue;
            }
            if placement
                .affinity
                .iter()
                .any(|a| a.required && of(name, &a.service) == 0)
            {
                *reasons.entry("affinity").or_default() += 1;
                continue;
            }
            if placement
                .anti_affinity
                .iter()
                .any(|a| a.required && of(name, &a.service) > 0)
            {
                *reasons.entry("anti-affinity").or_default() += 1;
                continue;
            }
            if let Some(cap) = placement.max_replicas_per_node
                && on(name) >= cap
            {
                *reasons.entry("maxReplicasPerNode").or_default() += 1;
                continue;
            }
            let l = load.get(name).cloned().unwrap_or_default();
            let alloc = n.status.allocatable;
            if exceeds(l.cpu, requests.cpu.0, alloc.cpu.0)
                || exceeds(l.memory, requests.memory.0, alloc.memory.0)
            {
                *reasons.entry("insufficient resources").or_default() += 1;
                if let Some(victims) = preemption(
                    name,
                    &l,
                    alloc,
                    requests,
                    s.spec.priority,
                    tasks,
                    &victim_priority,
                    &preempted,
                ) {
                    room.push((name, victims));
                }
                continue;
            }
            let near = placement
                .anti_affinity
                .iter()
                .filter(|a| !a.required)
                .map(|a| i64::from(of(name, &a.service)))
                .sum::<i64>()
                - placement
                    .affinity
                    .iter()
                    .filter(|a| !a.required)
                    .map(|a| i64::from(of(name, &a.service)))
                    .sum::<i64>();
            let groups = (1..=spread.len())
                .map(|depth| {
                    let mine = group(n, &spread[..depth]);
                    nodes
                        .iter()
                        .filter(|m| group(m, &spread[..depth]) == mine)
                        .map(|m| on(m.name()))
                        .sum()
                })
                .collect();
            let score = (
                n.repels(s, TaintEffect::PreferNoSchedule),
                near,
                groups,
                on(name),
                l.cpu.saturating_mul(1000) / alloc.cpu.0.max(1),
                l.memory.saturating_mul(1000) / alloc.memory.0.max(1),
            );
            if best.as_ref().is_none_or(|(_, b)| score < *b) {
                best = Some((name, score));
            }
        }
        t.status = match best {
            Some((name, _)) => {
                t.spec.node = name.to_owned();
                load.entry(name.to_owned()).or_default().add(&t);
                take(&mut taken, &t);
                used.insert(namespace, after);
                TaskStatus {
                    state: TaskState::Assigned,
                    ..Default::default()
                }
            }
            None if let Some(why) = denied => TaskStatus {
                state: TaskState::Pending,
                message: why,
                ..Default::default()
            },
            None if let Some((container, what)) = unasked => TaskStatus {
                state: TaskState::Pending,
                message: format!(
                    "namespace {namespace} has a {what} quota: container {container} must \
                     request {what}"
                ),
                ..Default::default()
            },
            None if !over.is_empty() => TaskStatus {
                state: TaskState::Pending,
                message: format!(
                    "over the quota of namespace {namespace}: {}",
                    legion_api::quota::describe(&over)
                ),
                ..Default::default()
            },
            // Room made on the node where it stops least, lowest first: the
            // task waits there for it, placed once they are gone.
            None if let Some((node, victims)) = room.into_iter().min_by_key(|(_, v)| {
                (v.iter().filter_map(|t| victim_priority(t)).max(), v.len())
            }) =>
            {
                for v in &victims {
                    if !touched.contains(&v.object.key()) && preempted.insert(v.object.key()) {
                        plan.actions.push(stop(v));
                    }
                }
                let message = if victims.is_empty() {
                    format!("waiting for room on {node}: tasks of lower priority are stopping")
                } else {
                    format!(
                        "waiting for room on {node}: stopping {} task(s) of lower priority",
                        victims.len()
                    )
                };
                TaskStatus {
                    state: TaskState::Pending,
                    message,
                    ..Default::default()
                }
            }
            None => {
                let why = if reasons.is_empty() {
                    "no nodes".to_owned()
                } else {
                    let r: Vec<String> = reasons.iter().map(|(r, n)| format!("{n} {r}")).collect();
                    r.join(", ")
                };
                TaskStatus {
                    state: TaskState::Pending,
                    message: format!("no node can run it: {why}"),
                    ..Default::default()
                }
            }
        };
        let mut o = t.object.clone();
        o.spec = serde_json::to_value(&t.spec).expect("serialises");
        o.status = serde_json::to_value(&t.status).expect("serialises");
        match original {
            None => plan.actions.push(Action::Create(o)),
            Some(orig) if orig.object != o => {
                plan.actions
                    .push(Action::Update(o, orig.object.metadata.version));
            }
            Some(_) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_task_names_stay_apart() {
        assert_eq!(task_name("web", "2", 7), "web-2-7");
        let long = |end: &str| format!("{}{end}", "s".repeat(58));
        let (a, b) = (task_name(&long("a"), "1", 1), task_name(&long("b"), "1", 1));
        assert_ne!(a, b);
        // A node's name as the slot, as global services have.
        let node = "n".repeat(63);
        let c = task_name("web", &node, 12);
        for name in [&a, &b, &c] {
            legion_api::validate_name(name).unwrap();
            assert_eq!(task_number(name), Some(if *name == c { 12 } else { 1 }));
        }
    }

    #[test]
    fn cluster_registry_image_requires_protocol_7() {
        let make_node = |name: &str, speaks: u32| Node {
            object: Object::new(Kind::Node, "", name, serde_json::json!({})),
            spec: NodeSpec::default(),
            status: NodeStatus {
                state: NodeState::Ready,
                protocol: legion_api::protocol::Protocol { speaks, oldest: 1 },
                ..Default::default()
            },
        };
        let make_svc = |image: &str| {
            let spec_val = serde_json::json!({
                "replicas": 1,
                "pod": { "containers": [{ "name": "app", "image": image }] }
            });
            let spec: ServiceSpec = serde_json::from_value(spec_val.clone()).unwrap();
            Service {
                object: Object::new(Kind::Service, "default", "web", spec_val),
                spec,
                refused: BTreeSet::new(),
                covered: false,
                data_digest: String::new(),
            }
        };
        let n_old = make_node("n-old", 6);
        let n_new = make_node("n-new", 7);
        let local_svc = make_svc("local://default/app:v1");
        let ext_svc = make_svc("docker.io/freebsd/freebsd-notoolchain:15.1");
        let volumes = Volumes::new();

        let err = eligible(&n_old, &local_svc, &volumes, &[]).unwrap_err();
        assert!(err.contains("protocol 7"), "unexpected reason: {err}");
        assert!(eligible(&n_new, &local_svc, &volumes, &[]).is_ok());
        assert!(eligible(&n_old, &ext_svc, &volumes, &[]).is_ok());
        assert!(eligible(&n_new, &ext_svc, &volumes, &[]).is_ok());
    }

    #[test]
    fn workload_identity_requires_protocol_8() {
        let make_node = |name: &str, speaks: u32| Node {
            object: Object::new(Kind::Node, "", name, serde_json::json!({})),
            spec: NodeSpec::default(),
            status: NodeStatus {
                state: NodeState::Ready,
                protocol: legion_api::protocol::Protocol { speaks, oldest: 1 },
                ..Default::default()
            },
        };
        let spec_val = serde_json::json!({
            "replicas": 1,
            "pod": {
                "containers": [{ "name": "app", "image": "nginx:1" }],
                "identity": { "enabled": true }
            }
        });
        let spec: ServiceSpec = serde_json::from_value(spec_val.clone()).unwrap();
        let svc = Service {
            object: Object::new(Kind::Service, "shop", "api", spec_val),
            spec,
            refused: BTreeSet::new(),
            covered: false,
            data_digest: String::new(),
        };
        let volumes = Volumes::new();
        let err = eligible(&make_node("n7", 7), &svc, &volumes, &[]).unwrap_err();
        assert!(err.contains("protocol 8"), "unexpected reason: {err}");
        assert!(eligible(&make_node("n8", 8), &svc, &volumes, &[]).is_ok());
    }
}
