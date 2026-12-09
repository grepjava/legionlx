//! `Service` and the pod it runs (DESIGN.md §7).

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::str::FromStr;

use serde::de::{self, Visitor};
use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::admit::{Invalid, Spec, check_absolute, check_name, field, index};
use crate::quantity::{Bytes, Cpu, Duration};
use crate::security::Security;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ServiceSpec {
    #[serde(default)]
    pub mode: ServiceMode,
    /// Replicated services only; defaults to 1.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replicas: Option<u32>,
    pub pod: PodSpec,
    #[serde(default, skip_serializing_if = "Placement::is_empty")]
    pub placement: Placement,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<Endpoint>,
    #[serde(default)]
    pub update: UpdateConfig,
    /// Most slots that may lack a ready task before an update or a drain
    /// takes another one's away; past it, replacements start first. Unset,
    /// there is no limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_unavailable: Option<u32>,
    /// Replicated services only: the controller sets the replica count
    /// between `min` and `max` from what the tasks use.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub autoscale: Option<Autoscale>,
    /// Higher first: pending tasks are placed in its order, and one with
    /// nowhere to run for want of room stops tasks of lower priority on a
    /// node to make it (DESIGN.md §3.5, Priorities). Default 0.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub priority: i32,
    /// Stopped: no tasks run, whatever the mode, and the rest of the spec
    /// (the replica count included) is kept for when it starts again.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub stopped: bool,
    /// Paused: its tasks stay, frozen where they are (a jail's processes
    /// stopped, a VM's virtual CPUs held), out of the endpoints and their
    /// probes held, until it is resumed. A task on a node whose agent is too
    /// old to pause runs on (`legion_api::protocol`, 3).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub paused: bool,
    /// Stateful services only: the members replicate a database among
    /// themselves, Legion naming the primary (DESIGN.md §6.9).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replication: Option<crate::replication::Replication>,
}

fn is_zero(n: &i32) -> bool {
    *n == 0
}

/// Autoscaling (DESIGN.md §3.3, Autoscaler): the replica count that brings
/// the tasks' average use to the targets, which are percentages of what
/// the pod's containers request.
/// Default time an ingress proxy holds a request while waking a scaled-to-zero Service.
pub const DEFAULT_WAKE_TIMEOUT_SECS: u64 = 30;
/// Bounds for `autoscale.wakeTimeout`.
pub const MIN_WAKE_TIMEOUT_SECS: u64 = 1;
pub const MAX_WAKE_TIMEOUT_SECS: u64 = 120;
/// Default and maximum concurrent HTTP requests queued per node while waking a Service.
pub const DEFAULT_MAX_WAKE_QUEUE: u32 = 256;
pub const MAX_WAKE_QUEUE: u32 = 4096;
/// Bounds for `autoscale.p95Latency` (in milliseconds).
pub const MIN_P95_LATENCY_MS: u64 = 1;
pub const MAX_P95_LATENCY_MS: u64 = 60_000;

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Autoscale {
    pub min: u32,
    pub max: u32,
    /// Average CPU use, in percent of `requests.cpu`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<u32>,
    /// Average memory use, in percent of `requests.memory`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<u32>,
    /// Target HTTP requests per second per ready replica (from `Route` ingress
    /// proxies, DESIGN.md §6.13).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rps: Option<u32>,
    /// Target concurrent in-flight HTTP requests per ready replica (DESIGN.md §6.13).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency: Option<u32>,
    /// Target cluster-wide p95 HTTP response latency (1ms..=60s, DESIGN.md §6.13).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p95_latency: Option<Duration>,
    /// How long use must stay low before the service shrinks; it grows
    /// at once.
    #[serde(default = "default_down_delay")]
    pub down_delay: Duration,
    /// When `min == 0`, how long zero HTTP traffic must persist before scaling
    /// down to zero replicas. Defaults to `downDelay` when unset.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub idle_timeout: Option<Duration>,
    /// When `min == 0`, how long an ingress proxy holds an incoming HTTP request
    /// while waking a cold-started replica (1s..=120s, default 30s).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wake_timeout: Option<Duration>,
    /// When `min == 0`, maximum concurrent HTTP requests held per node while
    /// waking this service (1..=4096, default 256).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_wake_queue: Option<u32>,
}

fn default_down_delay() -> Duration {
    Duration::from_secs(300)
}

impl Autoscale {
    /// True if any HTTP ingress traffic target (`rps`, `concurrency`, or
    /// `p95Latency`) is configured.
    pub fn has_traffic_target(&self) -> bool {
        self.rps.is_some() || self.concurrency.is_some() || self.p95_latency.is_some()
    }

    /// Idle period before scaling from 1 to 0 when `min == 0`.
    pub fn effective_idle_timeout(&self) -> std::time::Duration {
        self.idle_timeout.unwrap_or(self.down_delay).as_std()
    }

    /// How long ingress proxies hold a request while waking a scaled-to-zero service.
    pub fn effective_wake_timeout(&self) -> std::time::Duration {
        self.wake_timeout.map_or(
            std::time::Duration::from_secs(DEFAULT_WAKE_TIMEOUT_SECS),
            |d| d.as_std(),
        )
    }

    /// Per-node wake request queue cap when `min == 0`.
    pub fn effective_max_wake_queue(&self) -> u32 {
        self.max_wake_queue.unwrap_or(DEFAULT_MAX_WAKE_QUEUE)
    }

    fn admit(&self, path: &str, pod: &PodSpec) -> Result<(), Invalid> {
        if self.max == 0 || self.min > self.max {
            return Err(Invalid::new(
                path,
                format!(
                    "min {} and max {}: max at least 1, and min at most max",
                    self.min, self.max
                ),
            ));
        }
        check_count(&field(path, "max"), self.max)?;
        if self.cpu.is_none() && self.memory.is_none() && !self.has_traffic_target() {
            return Err(Invalid::new(
                path,
                "set at least one target (cpu, memory, rps, concurrency, or p95Latency)",
            ));
        }
        if self.min == 0 && !self.has_traffic_target() {
            return Err(Invalid::new(
                field(path, "min"),
                "min: 0 (scale-to-zero) requires at least one HTTP traffic target (rps, concurrency, or p95Latency)",
            ));
        }
        for (target, name) in [(self.cpu, "cpu"), (self.memory, "memory")] {
            let Some(target) = target else { continue };
            if target == 0 {
                return Err(Invalid::new(field(path, name), "a target above 0"));
            }
            for c in &pod.containers {
                let requests = &c.resources.requests;
                let set = match name {
                    "cpu" => requests.cpu.is_some_and(|c| c.0 > 0),
                    _ => requests.memory.is_some_and(|m| m.0 > 0),
                };
                if !set {
                    return Err(Invalid::new(
                        field(path, name),
                        format!(
                            "container {:?} requests no {name} above zero; the target is a share of the request",
                            c.name
                        ),
                    ));
                }
            }
        }
        if let Some(rps) = self.rps
            && rps == 0
        {
            return Err(Invalid::new(field(path, "rps"), "a target above 0"));
        }
        if let Some(conc) = self.concurrency
            && conc == 0
        {
            return Err(Invalid::new(field(path, "concurrency"), "a target above 0"));
        }
        if let Some(lat) = self.p95_latency {
            let ms = lat.as_std().as_millis();
            if !(u128::from(MIN_P95_LATENCY_MS)..=u128::from(MAX_P95_LATENCY_MS)).contains(&ms) {
                return Err(Invalid::new(
                    field(path, "p95Latency"),
                    "must be between 1ms and 60s",
                ));
            }
        }
        if let Some(idle) = self.idle_timeout {
            if self.min != 0 {
                return Err(Invalid::new(
                    field(path, "idleTimeout"),
                    "only applies when min is 0",
                ));
            }
            if idle.as_std().as_secs() < 1 {
                return Err(Invalid::new(
                    field(path, "idleTimeout"),
                    "must be at least 1s",
                ));
            }
        }
        if let Some(wake) = self.wake_timeout {
            if self.min != 0 {
                return Err(Invalid::new(
                    field(path, "wakeTimeout"),
                    "only applies when min is 0",
                ));
            }
            let secs = wake.as_std().as_secs();
            if !(MIN_WAKE_TIMEOUT_SECS..=MAX_WAKE_TIMEOUT_SECS).contains(&secs) {
                return Err(Invalid::new(
                    field(path, "wakeTimeout"),
                    "must be between 1s and 120s",
                ));
            }
        }
        if let Some(q) = self.max_wake_queue {
            if self.min != 0 {
                return Err(Invalid::new(
                    field(path, "maxWakeQueue"),
                    "only applies when min is 0",
                ));
            }
            if !(1..=MAX_WAKE_QUEUE).contains(&q) {
                return Err(Invalid::new(
                    field(path, "maxWakeQueue"),
                    format!("must be between 1 and {MAX_WAKE_QUEUE}"),
                ));
            }
        }
        Ok(())
    }
}

/// The most tasks a count may ask for (`replicas`, `autoscale.max`, a Job's
/// `completions` and `parallelism`): 256 nodes of at most 256 pod addresses
/// each never run more at once.
pub const MAX_REPLICAS: u32 = 1 << 16;

/// Refuses a count above [`MAX_REPLICAS`].
pub(crate) fn check_count(path: &str, n: u32) -> Result<(), Invalid> {
    if n > MAX_REPLICAS {
        return Err(Invalid::new(
            path,
            format!("{n} is above the limit of {MAX_REPLICAS}"),
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ServiceMode {
    #[default]
    Replicated,
    Global,
    Stateful,
}

impl ServiceSpec {
    /// A stateful service's names made from its own, its tasks' hostnames
    /// (`<service>-<ordinal>`) and Volumes, must be valid names too.
    pub(crate) fn check_names(&self, service: &str) -> Result<(), Invalid> {
        if self.mode != ServiceMode::Stateful {
            return Ok(());
        }
        let last = self.replicas.unwrap_or(1).saturating_sub(1);
        check_name("replicas", &format!("{service}-{last}")).map_err(|_| {
            Invalid::new(
                "replicas",
                format!("the name of task {service}-{last} would be over 63 characters"),
            )
        })?;
        for (i, v) in self.pod.volumes.iter().enumerate() {
            let name = claim_volume(&v.name, service, last);
            if v.claim.is_some() && crate::validate_name(&name).is_err() {
                return Err(Invalid::new(
                    field(&index("pod", "volumes", i), "name"),
                    format!("the name of Volume {name} would be over 63 characters"),
                ));
            }
        }
        Ok(())
    }
}

impl ServiceSpec {
    fn admit_replication(&self, r: &crate::replication::Replication) -> Result<(), Invalid> {
        if self.mode != ServiceMode::Stateful {
            return Err(Invalid::new(
                "replication",
                "only a stateful service's members replicate a database: each has its own Volumes",
            ));
        }
        let containers: Vec<&str> = self
            .pod
            .containers
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        let claims: Vec<&str> = self.pod.claims().map(|(name, _)| name).collect();
        r.admit(
            "replication",
            self.replicas.unwrap_or(1),
            &containers,
            &claims,
        )?;
        // One mechanism per Volume: the database copies itself.
        if let Some((name, _)) = self.pod.claims().find(|(_, c)| c.replica.is_some()) {
            return Err(Invalid::new(
                format!("pod.volumes[{name}].claim.replica"),
                "the members replicate the database themselves (`replication`); \
                 a ZFS replica of their Volumes would be a second copy that never takes over",
            ));
        }
        if r.failover == crate::volume::Failover::Automatic
            && self.pod.on_partition != OnPartition::Stop
        {
            return Err(Invalid::new(
                "pod.onPartition",
                "`replication.failover: automatic` needs `onPartition: stop`, so a primary \
                 cut off stops writing before a replica is promoted (or set `failover: manual`)",
            ));
        }
        Ok(())
    }
}

impl Spec for ServiceSpec {
    fn admit(&mut self) -> Result<(), Invalid> {
        match self.mode {
            ServiceMode::Replicated | ServiceMode::Global if self.update.snapshot => {
                return Err(Invalid::new(
                    "update.snapshot",
                    "only a stateful service's tasks have volumes of their own to snapshot",
                ));
            }
            ServiceMode::Replicated => {
                let start = self.autoscale.as_ref().map_or(1, |a| a.min);
                self.replicas.get_or_insert(start);
            }
            ServiceMode::Global => {
                if self.replicas.is_some() {
                    return Err(Invalid::new(
                        "replicas",
                        "a global service runs one task per node and takes no replica count",
                    ));
                }
            }
            ServiceMode::Stateful => {
                self.replicas.get_or_insert(1);
                if self.update.order == UpdateOrder::StartFirst {
                    return Err(Invalid::new(
                        "update.order",
                        "a stateful task's volumes are its own: its replacement starts after it stops",
                    ));
                }
            }
        }
        if let Some(n) = self.replicas {
            check_count("replicas", n)?;
        }
        self.pod.admit("pod")?;
        if self.mode != ServiceMode::Stateful
            && let Some((name, _)) = self.pod.claims().next()
        {
            return Err(Invalid::new(
                "pod.volumes",
                format!("volume {name:?}: only a stateful service's tasks claim volumes"),
            ));
        }
        // A replica the leader hands the data to on its own: only safe when
        // the old node's agent has surely stopped the tasks writing to it.
        if self.pod.on_partition != OnPartition::Stop
            && let Some((name, _)) = self.pod.claims().find(|(_, c)| {
                c.replica
                    .as_ref()
                    .is_some_and(|r| r.failover == crate::volume::Failover::Automatic)
            })
        {
            return Err(Invalid::new(
                "pod.onPartition",
                format!(
                    "volume {name:?}: a replica with `failover: automatic` needs \
                     `onPartition: stop`, so a node cut off stops writing before its \
                     replica takes over"
                ),
            ));
        }
        if let Some(r) = &self.replication {
            self.admit_replication(r)?;
        }
        for (name, c) in self.pod.claims() {
            crate::volume::check_schedules(
                &c.snapshots,
                &format!("pod.volumes[{name}].claim.snapshots"),
            )?;
            if let Some(b) = &c.backup {
                b.check(&format!("pod.volumes[{name}].claim.backup"))?;
            }
        }
        self.placement.admit("placement")?;
        if let Some(a) = &self.autoscale {
            if self.mode != ServiceMode::Replicated {
                return Err(Invalid::new(
                    "autoscale",
                    "only a replicated service scales",
                ));
            }
            a.admit("autoscale", &self.pod)?;
            if let Some(n) = self.replicas
                && !(a.min..=a.max).contains(&n)
            {
                return Err(Invalid::new(
                    "replicas",
                    format!(
                        "{n}: where an autoscaled service starts, between min {} and max {}",
                        a.min, a.max
                    ),
                ));
            }
        }
        if let Some(endpoint) = &mut self.endpoint {
            endpoint.admit("endpoint", &self.pod)?;
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PodSpec {
    /// Run to completion, in order, before `containers` start.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub init_containers: Vec<Container>,
    pub containers: Vec<Container>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub volumes: Vec<PodVolume>,
    /// Secrets in the task's namespace holding registry logins for the
    /// pod's images, each a Docker config (`{"auths": {"<registry>":
    /// {"auth": "<base64 of user:password>"}}}`, as `docker login` writes).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub image_pull_secrets: Vec<String>,
    #[serde(default)]
    pub restart_policy: RestartPolicy,
    /// Time between the stop signal and SIGKILL.
    #[serde(default = "default_stop_grace")]
    pub stop_grace_period: Duration,
    /// What the pod does when its node is cut off from the managers
    /// (docs/PARTITIONS.md).
    #[serde(default, skip_serializing_if = "OnPartition::is_default")]
    pub on_partition: OnPartition,
    /// When the pod was last asked to restart (`legion restart`), RFC
    /// 3339: a new time is a new pod, so its tasks are replaced as by any
    /// update, under the service's update config, and rolled back alike.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restarted_at: Option<String>,
    /// Short-lived SPIFFE X.509 certificate and optional OIDC JWT token mounted
    /// into the pod's private tmpfs and auto-rotated by the agent (DESIGN.md §6.11).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub identity: Option<WorkloadIdentity>,
}

/// Default mount directory for workload identity files inside containers.
pub const DEFAULT_IDENTITY_MOUNT_PATH: &str = "/var/run/legion/identity";
/// Default workload certificate and token lifetime (24 hours).
pub const DEFAULT_IDENTITY_TTL_SECS: u64 = 24 * 3600;
/// Minimum allowed workload certificate lifetime (1 minute).
pub const MIN_IDENTITY_TTL_SECS: u64 = 60;
/// Maximum allowed workload certificate lifetime (7 days).
pub const MAX_IDENTITY_TTL_SECS: u64 = 7 * 24 * 3600;

/// Opt-in workload identity configuration on a pod (DESIGN.md §6.11).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkloadIdentity {
    /// Whether workload identity is enabled for this pod (default `true` when
    /// the `identity:` block is present).
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Directory inside each container where the identity files are nullfs-mounted
    /// read-only. Defaults to `/var/run/legion/identity`.
    #[serde(default = "default_identity_mount_path")]
    pub mount_path: String,
    /// Lifetime of each issued X.509 certificate (and JWT token, if enabled).
    /// Defaults to `24h`; allowed range is `1m` to `168h` (7d).
    #[serde(default = "default_identity_ttl")]
    pub ttl: Duration,
    /// Also issue an ES256-signed OIDC JWT at `<mountPath>/token`.
    /// Implied automatically when `audiences` is non-empty.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub token: bool,
    /// Optional JWT `aud` claim values (default `["legion"]` when `token: true`
    /// and `audiences` is empty).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub audiences: Vec<String>,
}

impl Default for WorkloadIdentity {
    fn default() -> Self {
        Self {
            enabled: true,
            mount_path: default_identity_mount_path(),
            ttl: default_identity_ttl(),
            token: false,
            audiences: Vec::new(),
        }
    }
}

fn default_true() -> bool {
    true
}

fn default_identity_mount_path() -> String {
    DEFAULT_IDENTITY_MOUNT_PATH.to_owned()
}

fn default_identity_ttl() -> Duration {
    Duration::from_secs(DEFAULT_IDENTITY_TTL_SECS)
}

/// What a pod does when its node is cut off from the managers, who then
/// replace it elsewhere.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum OnPartition {
    /// It runs on, as workloads survive a control-plane outage: until the
    /// node is back, it may run beside its replacement.
    #[default]
    Run,
    /// Its node's agent stops it once cut off for as long as the managers
    /// take to mark the node down, and the managers replace it only after
    /// that and its stop grace period, so it never runs beside its
    /// replacement. Cut off, it doesn't run at all.
    Stop,
}

impl OnPartition {
    pub fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

fn default_stop_grace() -> Duration {
    Duration::from_secs(10)
}

impl PodSpec {
    /// The images its containers run, init containers first.
    pub fn images(&self) -> Vec<&str> {
        self.init_containers
            .iter()
            .chain(&self.containers)
            .map(|c| c.image.as_str())
            .collect()
    }

    /// Whether any container image uses the built-in cluster OCI registry
    /// (`local://<namespace>/<name>[:<tag>]`, protocol 7).
    pub fn uses_cluster_registry(&self) -> bool {
        self.containers()
            .any(|c| crate::registry::is_local_ref(&c.image))
    }

    /// Namespaces referenced by `local://<namespace>/...` container images in
    /// this pod.
    pub fn cluster_registry_namespaces(&self) -> BTreeSet<String> {
        self.containers()
            .filter_map(|c| crate::registry::parse_local_ref(&c.image).ok())
            .map(|r| r.namespace.to_owned())
            .collect()
    }

    /// Whether this pod requests an auto-rotated workload identity (protocol 8).
    pub fn uses_workload_identity(&self) -> bool {
        self.identity.as_ref().is_some_and(|id| id.enabled)
    }

    /// Returns the enabled [`WorkloadIdentity`] configuration, if any.
    pub fn workload_identity(&self) -> Option<&WorkloadIdentity> {
        self.identity.as_ref().filter(|id| id.enabled)
    }

    pub fn admit(&mut self, path: &str) -> Result<(), Invalid> {
        if self.containers.is_empty() {
            return Err(Invalid::new(
                field(path, "containers"),
                "a pod needs at least one container",
            ));
        }
        for (i, name) in self.image_pull_secrets.iter().enumerate() {
            check_name(&index(path, "imagePullSecrets", i), name)?;
        }
        let mut volumes = BTreeSet::new();
        for (i, v) in self.volumes.iter().enumerate() {
            let p = index(path, "volumes", i);
            v.admit(&p)?;
            if !volumes.insert(v.name.as_str()) {
                return Err(Invalid::new(
                    field(&p, "name"),
                    format!("duplicate volume {:?}", v.name),
                ));
            }
        }
        for (i, v) in self.volumes.iter().enumerate() {
            if v.claim.as_ref().is_some_and(|c| c.volume_mode.is_block()) {
                return Err(Invalid::new(
                    field(&index(path, "volumes", i), "claim.volumeMode"),
                    "`volumeMode: block` is not supported; use `volumeMode: filesystem`",
                ));
            }
        }

        // Containers share one network stack, so port names and numbers are
        // unique across the pod.
        let mut names = BTreeSet::new();
        let mut port_names = BTreeSet::new();
        let mut port_numbers = BTreeSet::new();
        let all = self
            .init_containers
            .iter_mut()
            .enumerate()
            .map(|(i, c)| (index(path, "initContainers", i), c, true))
            .chain(
                self.containers
                    .iter_mut()
                    .enumerate()
                    .map(|(i, c)| (index(path, "containers", i), c, false)),
            );
        for (p, c, init) in all {
            c.admit(&p, init, &volumes)?;
            if !names.insert(c.name.clone()) {
                return Err(Invalid::new(
                    field(&p, "name"),
                    format!("duplicate container {:?}", c.name),
                ));
            }
            for (j, port) in c.ports.iter().enumerate() {
                let pp = index(&p, "ports", j);
                if let Some(name) = &port.name
                    && !port_names.insert(name.clone())
                {
                    return Err(Invalid::new(
                        field(&pp, "name"),
                        format!("duplicate port name {name:?} in the pod"),
                    ));
                }
                if !port_numbers.insert((port.container_port, port.protocol)) {
                    return Err(Invalid::new(
                        field(&pp, "containerPort"),
                        format!(
                            "port {}/{} is already used in the pod",
                            port.container_port, port.protocol
                        ),
                    ));
                }
            }
        }

        // Probes may name any app container's tcp port in the pod.
        for (i, c) in self.containers.iter().enumerate() {
            let p = field(&index(path, "containers", i), "probes");
            for (name, probe) in c.probes.iter() {
                probe.check_ports(&field(&p, name), self)?;
            }
        }
        self.admit_identity(path)?;
        Ok(())
    }

    fn admit_identity(&mut self, path: &str) -> Result<(), Invalid> {
        let Some(mut id) = self.identity.clone() else {
            return Ok(());
        };
        let ip = field(path, "identity");
        // Normalize trailing slashes on mountPath (except "/").
        while id.mount_path.len() > 1 && id.mount_path.ends_with('/') {
            id.mount_path.pop();
        }
        check_absolute(&field(&ip, "mountPath"), &id.mount_path)?;
        if id.mount_path == "/" {
            return Err(Invalid::new(
                field(&ip, "mountPath"),
                "must not be the root directory `/`",
            ));
        }
        let ttl_secs = id.ttl.as_std().as_secs();
        if !(MIN_IDENTITY_TTL_SECS..=MAX_IDENTITY_TTL_SECS).contains(&ttl_secs) {
            return Err(Invalid::new(
                field(&ip, "ttl"),
                "must be between 1m and 168h (7d)",
            ));
        }
        if id.audiences.len() > 16 {
            return Err(Invalid::new(
                field(&ip, "audiences"),
                "at most 16 audiences may be configured",
            ));
        }
        for (i, aud) in id.audiences.iter().enumerate() {
            if aud.is_empty() || aud.len() > 256 || !aud.bytes().all(|b| (0x21..=0x7e).contains(&b))
            {
                return Err(Invalid::new(
                    index(&ip, "audiences", i),
                    "must be 1 to 256 printable ASCII characters without whitespace",
                ));
            }
        }
        if !id.audiences.is_empty() {
            id.token = true;
        }
        if id.enabled {
            if id.mount_path == "/etc/resolv.conf" || id.mount_path == "/etc/hosts" {
                return Err(Invalid::new(
                    field(&ip, "mountPath"),
                    format!("{:?} is reserved for pod networking", id.mount_path),
                ));
            }
            for c in self.containers() {
                for m in &c.volume_mounts {
                    if m.path.trim_end_matches('/') == id.mount_path {
                        return Err(Invalid::new(
                            field(&ip, "mountPath"),
                            format!(
                                "{:?} collides with volumeMount {:?} in container {:?}",
                                id.mount_path, m.name, c.name
                            ),
                        ));
                    }
                }
                for f in c.secrets.iter().chain(&c.configs) {
                    if let Some(t) = &f.target
                        && t.trim_end_matches('/') == id.mount_path
                    {
                        return Err(Invalid::new(
                            field(&ip, "mountPath"),
                            format!(
                                "{:?} collides with file mount {:?} in container {:?}",
                                id.mount_path, f.name, c.name
                            ),
                        ));
                    }
                }
            }
        }
        self.identity = Some(id);
        Ok(())
    }

    pub fn containers(&self) -> impl Iterator<Item = &Container> {
        self.init_containers.iter().chain(&self.containers)
    }

    /// Whether any container has limits, which need rctl on the node.
    pub fn limited(&self) -> bool {
        self.containers().any(|c| !c.resources.limits.is_empty())
    }

    /// Every secret and config the pod uses: its containers' and its
    /// registry logins. The node may read these.
    pub fn data_refs(&self) -> std::collections::BTreeSet<(crate::Kind, String)> {
        let mut refs = self.container_data_refs();
        refs.extend(
            self.image_pull_secrets
                .iter()
                .map(|n| (crate::Kind::Secret, n.clone())),
        );
        refs
    }

    /// Every secret and config the pod's containers use.
    pub fn container_data_refs(&self) -> std::collections::BTreeSet<(crate::Kind, String)> {
        use crate::Kind;
        let mut refs = std::collections::BTreeSet::new();
        for c in self.containers() {
            refs.extend(c.secrets.iter().map(|f| (Kind::Secret, f.name.clone())));
            refs.extend(c.configs.iter().map(|f| (Kind::Config, f.name.clone())));
            for e in &c.env {
                if let Some(n) = &e.secret {
                    refs.insert((Kind::Secret, n.clone()));
                }
                if let Some(n) = &e.config {
                    refs.insert((Kind::Config, n.clone()));
                }
            }
        }
        refs
    }

    /// The pod's claims on Volumes of each stateful task's own.
    pub fn claims(&self) -> impl Iterator<Item = (&str, &ClaimSource)> {
        self.volumes
            .iter()
            .filter_map(|v| Some((v.name.as_str(), v.claim.as_ref()?)))
    }

    /// Resolves a port reference against the pod's container ports. A
    /// number needs no declared port, as in Swarm; a name is one of the
    /// app containers', as init containers have ended before any traffic.
    pub fn resolve_port(&self, port: &PortRef) -> Option<u16> {
        self.resolve_port_as(port, None)
    }

    /// [`Self::resolve_port`], a name only of a port of `protocol` if given.
    pub fn resolve_port_as(&self, port: &PortRef, protocol: Option<Protocol>) -> Option<u16> {
        match port {
            PortRef::Number(n) => Some(*n),
            PortRef::Name(name) => self
                .containers
                .iter()
                .flat_map(|c| &c.ports)
                .find(|p| {
                    p.name.as_deref() == Some(name.as_str())
                        && protocol.is_none_or(|want| p.protocol == want)
                })
                .map(|p| p.container_port),
        }
    }

    /// Sum of the containers' requests; init containers run before the
    /// others, so they count only when they ask for more.
    pub fn requests(&self) -> PodRequests {
        let cpu_of = |c: &Container| c.resources.requests.cpu.unwrap_or_default();
        let memory_of = |c: &Container| c.resources.requests.memory.unwrap_or_default();
        let sum = |cs: &[Container]| {
            cs.iter()
                .fold(PodRequests::default(), |acc, c| PodRequests {
                    cpu: Cpu(acc.cpu.0.saturating_add(cpu_of(c).0)),
                    memory: Bytes(acc.memory.0.saturating_add(memory_of(c).0)),
                })
        };
        let main = sum(&self.containers);
        let init = self
            .init_containers
            .iter()
            .fold(PodRequests::default(), |acc, c| PodRequests {
                cpu: acc.cpu.max(c.resources.requests.cpu.unwrap_or_default()),
                memory: acc
                    .memory
                    .max(c.resources.requests.memory.unwrap_or_default()),
            });
        PodRequests {
            cpu: main.cpu.max(init.cpu),
            memory: main.memory.max(init.memory),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Container {
    pub name: String,
    pub image: String,
    /// Replaces the image's entrypoint.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub command: Vec<String>,
    /// Replaces the image's command.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub args: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_dir: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub user: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub env: Vec<EnvVar>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ports: Vec<ContainerPort>,
    #[serde(default, skip_serializing_if = "Resources::is_empty")]
    pub resources: Resources,
    #[serde(default, skip_serializing_if = "Probes::is_empty")]
    pub probes: Probes,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub volume_mounts: Vec<VolumeMount>,
    /// Mounted read-only at `target`, by default `/run/secrets/<name>`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub secrets: Vec<FileRef>,
    /// Mounted read-only at `target`, by default `/run/configs/<name>`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub configs: Vec<FileRef>,
    /// How its jail is loosened from Legion's defaults.
    #[serde(default, skip_serializing_if = "Security::is_default")]
    pub security: Security,
    #[serde(default, skip_serializing_if = "crate::image::PullPolicy::is_default")]
    pub pull_policy: crate::image::PullPolicy,
}

impl Container {
    fn admit(&mut self, path: &str, init: bool, volumes: &BTreeSet<&str>) -> Result<(), Invalid> {
        check_name(&field(path, "name"), &self.name)?;
        if self.image.is_empty() || self.image.contains(char::is_whitespace) {
            return Err(Invalid::new(
                field(path, "image"),
                "must be a non-empty image reference",
            ));
        }
        if crate::registry::is_local_ref(&self.image) {
            crate::registry::parse_local_ref(&self.image)
                .map_err(|e| Invalid::new(field(path, "image"), e))?;
        }
        if let Some(dir) = &self.working_dir {
            check_absolute(&field(path, "workingDir"), dir)?;
        }

        let mut env = BTreeSet::new();
        for (i, e) in self.env.iter().enumerate() {
            let p = index(path, "env", i);
            e.admit(&p)?;
            if !env.insert(e.name.as_str()) {
                return Err(Invalid::new(
                    field(&p, "name"),
                    format!("duplicate variable {:?}", e.name),
                ));
            }
        }
        for (i, port) in self.ports.iter().enumerate() {
            let p = index(path, "ports", i);
            if let Some(name) = &port.name {
                check_name(&field(&p, "name"), name)?;
                // A reference to it would read as a port number.
                if name.bytes().all(|b| b.is_ascii_digit()) {
                    return Err(Invalid::new(
                        field(&p, "name"),
                        "must not be all digits, as a number names a port by its number",
                    ));
                }
            }
            if port.container_port == 0 {
                return Err(Invalid::new(field(&p, "containerPort"), "must be 1-65535"));
            }
        }
        self.resources.admit(&field(path, "resources"))?;
        self.security.admit(&field(path, "security"))?;
        if init && !self.probes.is_empty() {
            return Err(Invalid::new(
                field(path, "probes"),
                "init containers run to completion and take no probes",
            ));
        }
        for (name, probe) in self.probes.iter_mut() {
            probe.admit(&field(&field(path, "probes"), name))?;
        }

        // Every mount target in the container must be distinct.
        let mut targets = BTreeSet::new();
        for (i, m) in self.volume_mounts.iter().enumerate() {
            let p = index(path, "volumeMounts", i);
            if !volumes.contains(m.name.as_str()) {
                return Err(Invalid::new(
                    field(&p, "name"),
                    format!("no pod volume named {:?}", m.name),
                ));
            }
            check_absolute(&field(&p, "path"), &m.path)?;
            if !targets.insert(m.path.clone()) {
                return Err(Invalid::new(
                    field(&p, "path"),
                    format!("{:?} is mounted twice", m.path),
                ));
            }
        }
        for (list, dir, files) in [
            ("secrets", "/run/secrets", &mut self.secrets),
            ("configs", "/run/configs", &mut self.configs),
        ] {
            for (i, f) in files.iter_mut().enumerate() {
                let p = index(path, list, i);
                check_name(&field(&p, "name"), &f.name)?;
                let target = f.target.get_or_insert_with(|| format!("{dir}/{}", f.name));
                check_absolute(&field(&p, "target"), target)?;
                if !targets.insert(target.clone()) {
                    return Err(Invalid::new(
                        field(&p, "target"),
                        format!("{target:?} is mounted twice"),
                    ));
                }
            }
        }
        Ok(())
    }
}

/// An environment variable: a literal `value`, or the contents of a `secret`
/// or `config` in the same namespace.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EnvVar {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub secret: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub config: Option<String>,
}

impl EnvVar {
    fn admit(&self, path: &str) -> Result<(), Invalid> {
        if self.name.is_empty() || self.name.contains(['=', '\0']) {
            return Err(Invalid::new(
                field(path, "name"),
                "must be non-empty and contain no `=`",
            ));
        }
        match (&self.value, &self.secret, &self.config) {
            (Some(_), None, None) => Ok(()),
            (None, Some(name), None) => check_name(&field(path, "secret"), name),
            (None, None, Some(name)) => check_name(&field(path, "config"), name),
            _ => Err(Invalid::new(
                path,
                "set exactly one of `value`, `secret` and `config`",
            )),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ContainerPort {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub container_port: u16,
    #[serde(default)]
    pub protocol: Protocol,
}

#[derive(
    Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default, Serialize, Deserialize,
)]
#[serde(rename_all = "lowercase")]
pub enum Protocol {
    #[default]
    Tcp,
    Udp,
}

impl fmt::Display for Protocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Protocol::Tcp => "tcp",
            Protocol::Udp => "udp",
        })
    }
}

/// A port by number, or by the name of a container port in the pod.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PortRef {
    Number(u16),
    Name(String),
}

impl Serialize for PortRef {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            PortRef::Number(n) => s.serialize_u16(*n),
            PortRef::Name(name) => s.serialize_str(name),
        }
    }
}

impl<'de> Deserialize<'de> for PortRef {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct V;
        impl Visitor<'_> for V {
            type Value = PortRef;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("a port number or a port name")
            }
            fn visit_u64<E: de::Error>(self, n: u64) -> Result<PortRef, E> {
                u16::try_from(n)
                    .ok()
                    .filter(|&n| n > 0)
                    .map(PortRef::Number)
                    .ok_or_else(|| E::custom(format!("port {n} is not in 1-65535")))
            }
            fn visit_i64<E: de::Error>(self, n: i64) -> Result<PortRef, E> {
                match u64::try_from(n) {
                    Ok(n) => self.visit_u64(n),
                    Err(_) => Err(E::custom(format!("port {n} is not in 1-65535"))),
                }
            }
            fn visit_str<E: de::Error>(self, s: &str) -> Result<PortRef, E> {
                match s.parse() {
                    Ok(n) => self.visit_u64(n),
                    Err(_) => Ok(PortRef::Name(s.to_owned())),
                }
            }
        }
        d.deserialize_any(V)
    }
}

impl fmt::Display for PortRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            PortRef::Number(n) => write!(f, "{n}"),
            PortRef::Name(name) => f.write_str(name),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Resources {
    /// What the scheduler reserves on the node.
    #[serde(default, skip_serializing_if = "ResourceRequests::is_empty")]
    pub requests: ResourceRequests,
    /// What rctl enforces on the container's jail (DESIGN.md §6.3).
    #[serde(default, skip_serializing_if = "Limits::is_empty")]
    pub limits: Limits,
}

impl Resources {
    pub fn is_empty(&self) -> bool {
        self.requests.is_empty() && self.limits.is_empty()
    }

    fn admit(&self, path: &str) -> Result<(), Invalid> {
        if let (Some(r), Some(l)) = (self.requests.cpu, self.limits.cpu)
            && r > l
        {
            return Err(Invalid::new(
                field(path, "requests.cpu"),
                format!("request {r} is above the limit {l}"),
            ));
        }
        if let (Some(r), Some(l)) = (self.requests.memory, self.limits.memory)
            && r > l
        {
            return Err(Invalid::new(
                field(path, "requests.memory"),
                format!("request {r} is above the limit {l}"),
            ));
        }
        for (name, zero) in [
            ("cpu", self.limits.cpu == Some(Cpu(0))),
            ("memory", self.limits.memory == Some(Bytes(0))),
        ] {
            if zero {
                return Err(Invalid::new(
                    field(path, &format!("limits.{name}")),
                    "must be above zero",
                ));
            }
        }
        for (name, v) in [
            ("maxproc", self.limits.maxproc),
            ("openfiles", self.limits.openfiles),
        ] {
            if v == Some(0) {
                return Err(Invalid::new(
                    field(path, &format!("limits.{name}")),
                    "must be at least 1",
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResourceRequests {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<Cpu>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<Bytes>,
}

impl ResourceRequests {
    pub fn is_empty(&self) -> bool {
        self.cpu.is_none() && self.memory.is_none()
    }
}

/// Total requests of a pod.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PodRequests {
    pub cpu: Cpu,
    pub memory: Bytes,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Limits {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<Cpu>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<Bytes>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub maxproc: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub openfiles: Option<u32>,
}

impl Limits {
    pub fn is_empty(&self) -> bool {
        *self == Limits::default()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Probes {
    /// Holds off the other probes until it first succeeds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub startup: Option<Probe>,
    /// Failing restarts the container.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub liveness: Option<Probe>,
    /// Failing takes the task out of its service's endpoints.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub readiness: Option<Probe>,
}

impl Probes {
    pub fn is_empty(&self) -> bool {
        self.startup.is_none() && self.liveness.is_none() && self.readiness.is_none()
    }

    fn iter(&self) -> impl Iterator<Item = (&'static str, &Probe)> {
        [
            ("startup", &self.startup),
            ("liveness", &self.liveness),
            ("readiness", &self.readiness),
        ]
        .into_iter()
        .filter_map(|(n, p)| p.as_ref().map(|p| (n, p)))
    }

    fn iter_mut(&mut self) -> impl Iterator<Item = (&'static str, &mut Probe)> {
        [
            ("startup", &mut self.startup),
            ("liveness", &mut self.liveness),
            ("readiness", &mut self.readiness),
        ]
        .into_iter()
        .filter_map(|(n, p)| p.as_mut().map(|p| (n, p)))
    }
}

/// One check: exactly one of `http`, `tcp`, `grpc` and `exec`. Network
/// checks run from the host against the pod's address; `exec` runs in the
/// container.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Probe {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<HttpCheck>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tcp: Option<TcpCheck>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grpc: Option<GrpcCheck>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exec: Option<ExecCheck>,
    #[serde(default)]
    pub initial_delay: Duration,
    #[serde(default = "default_period")]
    pub period: Duration,
    #[serde(default = "default_timeout")]
    pub timeout: Duration,
    #[serde(default = "default_failures")]
    pub failure_threshold: u32,
    #[serde(default = "one")]
    pub success_threshold: u32,
}

fn default_period() -> Duration {
    Duration::from_secs(10)
}
fn default_timeout() -> Duration {
    Duration::from_secs(1)
}
fn default_failures() -> u32 {
    3
}
fn one() -> u32 {
    1
}

impl Probe {
    fn admit(&mut self, path: &str) -> Result<(), Invalid> {
        let handlers = [
            self.http.is_some(),
            self.tcp.is_some(),
            self.grpc.is_some(),
            self.exec.is_some(),
        ];
        if handlers.iter().filter(|&&h| h).count() != 1 {
            return Err(Invalid::new(
                path,
                "set exactly one of `http`, `tcp`, `grpc` and `exec`",
            ));
        }
        // Sent as the request's target, which a query may follow but
        // nothing unprintable, nor a fragment.
        if let Some(http) = &self.http
            && (!http.path.starts_with('/')
                || http.path.contains('#')
                || !http.path.bytes().all(|b| b.is_ascii_graphic()))
        {
            return Err(Invalid::new(
                field(path, "http.path"),
                "must start with `/`, of printable ASCII without spaces or #",
            ));
        }
        if let Some(exec) = &self.exec
            && exec.command.is_empty()
        {
            return Err(Invalid::new(
                field(path, "exec.command"),
                "must not be empty",
            ));
        }
        for (name, d) in [("period", self.period), ("timeout", self.timeout)] {
            if d.millis() == 0 {
                return Err(Invalid::new(field(path, name), "must be above zero"));
            }
        }
        for (name, n) in [
            ("failureThreshold", self.failure_threshold),
            ("successThreshold", self.success_threshold),
        ] {
            if n == 0 {
                return Err(Invalid::new(field(path, name), "must be at least 1"));
            }
        }
        Ok(())
    }

    fn check_ports(&self, path: &str, pod: &PodSpec) -> Result<(), Invalid> {
        let port = [
            self.http.as_ref().map(|h| ("http.port", &h.port)),
            self.tcp.as_ref().map(|t| ("tcp.port", &t.port)),
            self.grpc.as_ref().map(|g| ("grpc.port", &g.port)),
        ];
        for (name, port) in port.into_iter().flatten() {
            if pod.resolve_port_as(port, Some(Protocol::Tcp)).is_none() {
                return Err(Invalid::new(
                    field(path, name),
                    format!("no container port named `{port}` for tcp in the pod"),
                ));
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpCheck {
    #[serde(default = "root")]
    pub path: String,
    pub port: PortRef,
    #[serde(default)]
    pub scheme: HttpScheme,
}

fn root() -> String {
    "/".to_owned()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HttpScheme {
    #[default]
    Http,
    Https,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TcpCheck {
    pub port: PortRef,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct GrpcCheck {
    pub port: PortRef,
    /// Service name sent in the health check request; empty checks the server.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub service: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ExecCheck {
    pub command: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct VolumeMount {
    pub name: String,
    pub path: String,
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub read_only: bool,
}

/// A secret or config mounted as a file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FileRef {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
}

/// A volume the pod's containers can mount: exactly one of a `Volume` object
/// (`volume`), a memory-backed `tmpfs`, or, in a stateful service, a
/// `claim` on a Volume of the task's own (DESIGN.md §4.2).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PodVolume {
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume: Option<VolumeSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tmpfs: Option<TmpfsSource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub claim: Option<ClaimSource>,
}

impl PodVolume {
    fn admit(&self, path: &str) -> Result<(), Invalid> {
        check_name(&field(path, "name"), &self.name)?;
        match (&self.volume, &self.tmpfs, &self.claim) {
            (Some(v), None, None) => check_name(&field(path, "volume.name"), &v.name),
            (None, Some(t), None) if t.size == Some(Bytes(0)) => Err(Invalid::new(
                field(path, "tmpfs.size"),
                "must be above zero",
            )),
            (None, Some(_), None) => Ok(()),
            (None, None, Some(c)) => {
                // Checked as the Volumes it makes are.
                let mut v = crate::volume::VolumeSpec {
                    size: c.size,
                    volume_mode: c.volume_mode,
                    sparse: c.sparse,
                    volblocksize: c.volblocksize,
                    replica: c.replica.clone(),
                    ..Default::default()
                };
                crate::admit::Spec::admit(&mut v)
                    .map_err(|e| Invalid::new(field(path, &format!("claim.{}", e.path)), e.message))
            }
            _ => Err(Invalid::new(
                path,
                "set exactly one of `volume`, `tmpfs` and `claim`",
            )),
        }
    }
}

/// The Volume a stateful task's claim `claim` mounts: one per claim and
/// ordinal, `<claim>-<service>-<ordinal>`, made by the Service controller
/// and kept when the service shrinks or goes.
pub fn claim_volume(claim: &str, service: &str, ordinal: u32) -> String {
    format!("{claim}-{service}-{ordinal}")
}

/// A Volume per stateful task, made from this template.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ClaimSource {
    /// ZFS quota (or zvol size for `volumeMode: block`) of each task's Volume;
    /// none by default for `filesystem`, required for `block`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<Bytes>,
    /// `filesystem` (default, for jails) or `block` (ZFS zvol, for VMs).
    #[serde(
        default,
        skip_serializing_if = "crate::volume::VolumeMode::is_filesystem"
    )]
    pub volume_mode: crate::volume::VolumeMode,
    /// Thin provisioning (`zfs create -s`). `volumeMode: block` only.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub sparse: bool,
    /// ZFS zvol `volblocksize` (512B..=128Ki, power of two). `volumeMode: block` only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volblocksize: Option<Bytes>,
    /// A replica of each task's Volume on another node, as a Volume's
    /// `replica`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replica: Option<crate::volume::Replica>,
    /// Snapshot schedules of each task's Volume, as a Volume's `snapshots`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub snapshots: Vec<crate::volume::SnapshotSchedule>,
    /// Backups of each task's Volume, as a Volume's `backup`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub backup: Option<crate::backup::BackupSchedule>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct VolumeSource {
    /// A `Volume` in the same namespace.
    pub name: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TmpfsSource {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size: Option<Bytes>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RestartPolicy {
    #[serde(default)]
    pub condition: RestartCondition,
    /// 0 means no limit.
    #[serde(default)]
    pub max_attempts: u32,
    #[serde(default = "default_restart_delay")]
    pub delay: Duration,
}

impl Default for RestartPolicy {
    fn default() -> Self {
        RestartPolicy {
            condition: RestartCondition::default(),
            max_attempts: 0,
            delay: default_restart_delay(),
        }
    }
}

fn default_restart_delay() -> Duration {
    Duration::from_secs(5)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RestartCondition {
    #[default]
    Any,
    OnFailure,
    None,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Placement {
    /// Each must hold for a node to be eligible, e.g.
    /// `node.labels.disk == ssd`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub constraints: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub preferences: Vec<Preference>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tolerations: Vec<Toleration>,
    /// Near other services' tasks: on nodes running one of each `required`
    /// service (or, not required, preferring nodes running more of them).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub affinity: Vec<Affinity>,
    /// Away from other services' tasks, or the service's own (at most one
    /// task per node): never on nodes running one of each `required`
    /// service (or, not required, preferring nodes running fewer).
    #[serde(
        default,
        rename = "antiAffinity",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub anti_affinity: Vec<Affinity>,
    /// Maximum number of placed tasks of this Service (or Job) allowed on any
    /// single node (`>= 1`).
    #[serde(
        default,
        rename = "maxReplicasPerNode",
        skip_serializing_if = "Option::is_none"
    )]
    pub max_replicas_per_node: Option<u32>,
}

/// A service, in the same namespace, a placement keeps near or away from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Affinity {
    pub service: String,
    /// A rule nodes must meet, not only a preference.
    #[serde(default)]
    pub required: bool,
}

impl Placement {
    pub fn is_empty(&self) -> bool {
        *self == Placement::default()
    }

    pub(crate) fn admit(&self, path: &str) -> Result<(), Invalid> {
        for (i, c) in self.constraints.iter().enumerate() {
            c.parse::<Constraint>()
                .map_err(|e| Invalid::new(index(path, "constraints", i), e))?;
        }
        for (i, p) in self.preferences.iter().enumerate() {
            if !p.spread.starts_with("node.labels.") || p.spread.len() == "node.labels.".len() {
                return Err(Invalid::new(
                    field(&index(path, "preferences", i), "spread"),
                    "must be `node.labels.<key>`",
                ));
            }
        }
        for (i, t) in self.tolerations.iter().enumerate() {
            if t.key.is_empty() {
                return Err(Invalid::new(
                    field(&index(path, "tolerations", i), "key"),
                    "must not be empty",
                ));
            }
        }
        for (list, name) in [
            (&self.affinity, "affinity"),
            (&self.anti_affinity, "antiAffinity"),
        ] {
            for (i, a) in list.iter().enumerate() {
                crate::validate_name(&a.service).map_err(|e| {
                    Invalid::new(field(&index(path, name, i), "service"), e.to_string())
                })?;
            }
        }
        if self.max_replicas_per_node == Some(0) {
            return Err(Invalid::new(
                field(path, "maxReplicasPerNode"),
                "must be at least 1",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Preference {
    /// `node.labels.<key>`: tasks are spread evenly over the key's values,
    /// nodes without it counting as one more value.
    pub spread: String,
}

impl Preference {
    /// The label key spread over.
    pub fn label(&self) -> &str {
        self.spread
            .strip_prefix("node.labels.")
            .unwrap_or(&self.spread)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Toleration {
    pub key: String,
    /// Empty tolerates any value of the key.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub value: String,
    /// Empty tolerates every effect.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effect: Option<TaintEffect>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TaintEffect {
    NoSchedule,
    PreferNoSchedule,
    NoExecute,
}

/// A parsed placement constraint: `<attribute> == <value>` or `!=`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Constraint {
    pub attribute: NodeAttribute,
    pub equal: bool,
    pub value: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum NodeAttribute {
    Name,
    Hostname,
    Role,
    Os,
    Arch,
    /// `true` or `false`.
    Linux,
    Label(String),
}

impl FromStr for Constraint {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        let (lhs, equal, rhs) = if let Some((l, r)) = s.split_once("==") {
            (l, true, r)
        } else if let Some((l, r)) = s.split_once("!=") {
            (l, false, r)
        } else {
            return Err(format!("{s:?}: expected `<attribute> == <value>` or `!=`"));
        };
        let (lhs, value) = (lhs.trim(), rhs.trim());
        let attribute = match lhs {
            "node.name" => NodeAttribute::Name,
            "node.hostname" => NodeAttribute::Hostname,
            "node.role" => NodeAttribute::Role,
            "node.platform.os" => NodeAttribute::Os,
            "node.platform.arch" => NodeAttribute::Arch,
            "node.platform.linux" => NodeAttribute::Linux,
            _ => match lhs.strip_prefix("node.labels.") {
                Some(key) if !key.is_empty() => NodeAttribute::Label(key.to_owned()),
                _ => {
                    return Err(format!(
                        "{lhs:?}: expected node.name, node.hostname, node.role, \
                         node.platform.os, node.platform.arch, node.platform.linux \
                         or node.labels.<key>"
                    ));
                }
            },
        };
        if value.is_empty() || value.contains(char::is_whitespace) {
            return Err(format!("{s:?}: the value must be one non-empty word"));
        }
        Ok(Constraint {
            attribute,
            equal,
            value: value.to_owned(),
        })
    }
}

/// How clients reach the service's tasks.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Endpoint {
    #[serde(default)]
    pub mode: EndpointMode,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ports: Vec<ServicePort>,
    /// An address on the nodes' own network the service's ports answer on,
    /// held by one node at a time with CARP and moved to another when it
    /// fails (DESIGN.md §5.4, Load balancer addresses).
    #[serde(
        default,
        rename = "loadBalancer",
        skip_serializing_if = "Option::is_none"
    )]
    pub load_balancer: Option<LoadBalancerAddress>,
}

/// A service's address on the nodes' network, as a CARP virtual host.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LoadBalancerAddress {
    pub address: std::net::Ipv4Addr,
    /// The CARP virtual host id, 1 to 255, unique on the network: not the
    /// managers' `--vip-vhid`, nor another service's.
    pub vhid: u8,
}

impl Endpoint {
    fn admit(&mut self, path: &str, pod: &PodSpec) -> Result<(), Invalid> {
        let mut names = BTreeSet::new();
        let mut ports = BTreeSet::new();
        let mut published = BTreeMap::new();
        for (i, port) in self.ports.iter_mut().enumerate() {
            let p = index(path, "ports", i);
            if let Some(name) = &port.name {
                check_name(&field(&p, "name"), name)?;
                if !names.insert(name.clone()) {
                    return Err(Invalid::new(
                        field(&p, "name"),
                        format!("duplicate port name {name:?}"),
                    ));
                }
            }
            if port.port == 0 {
                return Err(Invalid::new(field(&p, "port"), "must be 1-65535"));
            }
            if !ports.insert((port.port, port.protocol)) {
                return Err(Invalid::new(
                    field(&p, "port"),
                    format!("port {}/{} is listed twice", port.port, port.protocol),
                ));
            }
            let target = port
                .target_port
                .get_or_insert(PortRef::Number(port.port))
                .clone();
            if pod.resolve_port_as(&target, Some(port.protocol)).is_none() {
                return Err(Invalid::new(
                    field(&p, "targetPort"),
                    format!(
                        "no container port named `{target}` for {} in the pod",
                        port.protocol
                    ),
                ));
            }
            match (port.publish, port.published_port) {
                (Publish::None, Some(_)) => {
                    return Err(Invalid::new(
                        field(&p, "publishedPort"),
                        "set `publish: ingress` or `publish: host` to publish a port",
                    ));
                }
                (Publish::Host, None) => {
                    return Err(Invalid::new(
                        field(&p, "publishedPort"),
                        "`publish: host` needs a published port",
                    ));
                }
                (_, Some(0)) => {
                    return Err(Invalid::new(field(&p, "publishedPort"), "must be 1-65535"));
                }
                (_, Some(n)) => {
                    if let Some(prev) = published.insert((n, port.protocol), i) {
                        return Err(Invalid::new(
                            field(&p, "publishedPort"),
                            format!("{n} is already published by ports[{prev}]"),
                        ));
                    }
                }
                _ => {}
            }
        }
        if let Some(lb) = &self.load_balancer {
            let a = lb.address;
            if a.is_unspecified() || a.is_loopback() || a.is_multicast() || a.is_broadcast() {
                return Err(Invalid::new(
                    field(&field(path, "loadBalancer"), "address"),
                    "must be an address of the nodes' network",
                ));
            }
            if lb.vhid == 0 {
                return Err(Invalid::new(
                    field(&field(path, "loadBalancer"), "vhid"),
                    "must be 1-255",
                ));
            }
            if self.ports.is_empty() {
                return Err(Invalid::new(
                    field(path, "loadBalancer"),
                    "a load balancer address needs ports",
                ));
            }
        }
        if self.mode == EndpointMode::Dnsrr
            && self.ports.iter().any(|p| p.publish == Publish::Ingress)
        {
            return Err(Invalid::new(
                field(path, "mode"),
                "`dnsrr` has no virtual IP for the routing mesh; publish with `host` instead",
            ));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum EndpointMode {
    /// One virtual IP, load-balanced by pf.
    #[default]
    Vip,
    /// DNS returns every ready task's address.
    Dnsrr,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ServicePort {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// The port on the service address.
    pub port: u16,
    /// The container port; defaults to `port`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_port: Option<PortRef>,
    #[serde(default)]
    pub protocol: Protocol,
    #[serde(default)]
    pub publish: Publish,
    /// For `ingress`, chosen by Legion when omitted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub published_port: Option<u16>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Publish {
    /// Reachable inside the cluster only.
    #[default]
    None,
    /// On every node, through the routing mesh.
    Ingress,
    /// On the nodes running a task, directly.
    Host,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UpdateConfig {
    /// Tasks replaced at a time; 0 replaces all at once.
    #[serde(default = "one")]
    pub parallelism: u32,
    #[serde(default)]
    pub delay: Duration,
    #[serde(default)]
    pub order: UpdateOrder,
    #[serde(default)]
    pub failure_action: FailureAction,
    /// How long a new task must stay running before it counts as updated.
    #[serde(default = "default_monitor")]
    pub monitor: Duration,
    /// A stateful service's update snapshots each task's claimed Volumes
    /// before its new task runs, and a rollback of the update returns them
    /// to that snapshot.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub snapshot: bool,
    /// When `true`, changing any `Config` or `Secret` referenced by the pod's
    /// containers triggers a normal rolling update automatically (DESIGN.md §6.12).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub roll_on_data_change: bool,
}

impl Default for UpdateConfig {
    fn default() -> Self {
        UpdateConfig {
            parallelism: 1,
            delay: Duration::default(),
            order: UpdateOrder::default(),
            failure_action: FailureAction::default(),
            monitor: default_monitor(),
            snapshot: false,
            roll_on_data_change: false,
        }
    }
}

fn default_monitor() -> Duration {
    Duration::from_secs(5)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum UpdateOrder {
    #[default]
    StopFirst,
    StartFirst,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum FailureAction {
    #[default]
    Pause,
    Continue,
    Rollback,
}

/// Where service VIPs come from (DESIGN.md §5.2): `10.201.0.0/16`.
pub const SERVICE_NET: std::net::Ipv4Addr = std::net::Ipv4Addr::new(10, 201, 0, 0);
pub const SERVICE_PREFIX: u8 = 16;
/// Ports Legion picks from for `publish: ingress` without `publishedPort`.
pub const PUBLISHED_PORTS: std::ops::RangeInclusive<u16> = 30000..=32767;

/// A port the service publishes outside the cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PublishedPort {
    /// The service port it leads to.
    pub port: u16,
    pub protocol: Protocol,
    pub published_port: u16,
}

fn is_zero_u32(n: &u32) -> bool {
    *n == 0
}

/// Observed state, written by the Service controller.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ServiceStatus {
    /// The spec generation the counts below reflect.
    pub observed_generation: u64,
    pub desired: u32,
    pub running: u32,
    pub ready: u32,
    /// Of those running, how many are paused. Below `running` while the
    /// service is paused, the rest are still being paused, or are on nodes
    /// too old to pause them.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub paused: u32,
    /// Assigned by the allocator when `endpoint.mode` is `vip` and the
    /// service has ports.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub virtual_ip: Option<String>,
    /// Every published port, those Legion picked included.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub published_ports: Vec<PublishedPort>,
    /// What the service asks for that another service holds, such as a
    /// published port; it goes without until that is released.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub conflicts: Vec<String>,
    /// The number of the newest task of each slot (replica number or
    /// node), so a deleted task's name is never given to another.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub last_tasks: BTreeMap<String, u64>,
    /// The spec as the controller last saw it. When the Service's spec
    /// differs in its pod, an update starts from this one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub spec: Option<ServiceSpec>,
    /// The latest rolling update, once there has been one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update: Option<UpdateStatus>,
    /// What the autoscaler decided, for a service with `autoscale`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub autoscale: Option<AutoscaleStatus>,
    /// Content digest of referenced `Config` and `Secret` objects when
    /// `update.rollOnDataChange` is `true` (DESIGN.md §6.12).
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub data_digest: String,
    /// The pod's images for the generation being run, as resolved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub images: Option<crate::image::ImageStatus>,
    /// The Linux images its running tasks run, through FreeBSD's Linux
    /// ABI, each with the native recipe in `examples/` that does what it
    /// does from FreeBSD's packages (empty when there is none).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub linux_images: BTreeMap<String, String>,
    /// A replicated database's members, as the leader records them
    /// (DESIGN.md §6.9).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub replication: Option<crate::replication::ReplicationStatus>,
    /// The `<service>-read` address, with `replication.read`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_virtual_ip: Option<String>,
    /// Where `replication.archive` stands, as the leader's archiver
    /// writes it; carried over by the controller's pass.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub archive: Option<crate::replication::ArchiveStatus>,
    /// Where `replication.restore` stands, as the leader's restorer
    /// writes it; carried over by the controller's pass, which says when
    /// it is done.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restore: Option<crate::replication::RestoreStatus>,
    /// Where ZFS-native snapshot seeding (`seedFromSnapshot`) stands per
    /// member, as the leader's seeder writes it; carried over and cleaned up
    /// by the controller once the member is healthy.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub seeding: BTreeMap<String, crate::replication::SeedStatus>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AutoscaleStatus {
    /// The replica count the service runs.
    pub replicas: u32,
    /// The tasks' average use, in percent of their requests, as last
    /// measured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cpu: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<u32>,
    /// Cluster-wide HTTP requests per second routed to this service (rounded to tenths).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rps: Option<f64>,
    /// Cluster-wide concurrent in-flight HTTP requests to this service.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_flight: Option<u32>,
    /// Cluster-wide approximate p95 HTTP response latency in milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub p95_latency_ms: Option<u32>,
    /// True while a scale-to-zero service (`min: 0`) is resting at 0 replicas.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub scaled_to_zero: bool,
    /// Why it does not scale, when it cannot tell.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message: String,
}

/// How a rolling update went (DESIGN.md §3.3, Update).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateStatus {
    pub state: UpdateState,
    /// Why it paused or rolled back.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub message: String,
    /// The Service's generation when the update started: tasks of this or
    /// a later one are the update's.
    pub generation: u64,
    /// The spec updated from, which a rollback restores.
    pub previous: ServiceSpec,
    /// Its images as they were resolved, which a rollback runs again.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub previous_images: BTreeMap<String, String>,
    /// The snapshot of the claimed Volumes the update's tasks take before
    /// they run (`update.snapshot`), and a rollback of it returns to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub snapshot: Option<String>,
}

/// How the snapshots updates take begin.
pub const UPDATE_SNAPSHOT: &str = "legion-update-";

/// The snapshot taken by an update that started at `generation`.
pub fn update_snapshot(generation: u64) -> String {
    format!("{UPDATE_SNAPSHOT}{generation}")
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum UpdateState {
    Updating,
    /// A new task failed and `failureAction` is `pause`: no more tasks are
    /// replaced until the spec changes again.
    Paused,
    Completed,
    /// Going back to the previous spec, after a failure or by request.
    RollingBack,
    /// A task failed while rolling back.
    RollbackPaused,
    RolledBack,
}

impl UpdateState {
    pub fn as_str(self) -> &'static str {
        match self {
            UpdateState::Updating => "updating",
            UpdateState::Paused => "paused",
            UpdateState::Completed => "completed",
            UpdateState::RollingBack => "rolling-back",
            UpdateState::RollbackPaused => "rollback-paused",
            UpdateState::RolledBack => "rolled-back",
        }
    }

    /// Whether tasks are being replaced.
    pub fn in_progress(self) -> bool {
        matches!(self, UpdateState::Updating | UpdateState::RollingBack)
    }

    pub fn paused(self) -> bool {
        matches!(self, UpdateState::Paused | UpdateState::RollbackPaused)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn workload_identity_defaults_and_validation() {
        let mut svc: ServiceSpec = serde_json::from_value(serde_json::json!({
            "pod": {
                "containers": [{ "name": "app", "image": "app:1" }],
                "identity": {}
            }
        }))
        .unwrap();
        svc.admit().unwrap();
        let id = svc.pod.workload_identity().unwrap();
        assert!(id.enabled);
        assert_eq!(id.mount_path, DEFAULT_IDENTITY_MOUNT_PATH);
        assert_eq!(id.ttl, Duration::from_secs(DEFAULT_IDENTITY_TTL_SECS));
        assert!(!id.token);
        assert!(id.audiences.is_empty());

        // Setting audiences implies token: true and strips trailing slash on mountPath.
        let mut with_aud: ServiceSpec = serde_json::from_value(serde_json::json!({
            "pod": {
                "containers": [{ "name": "app", "image": "app:1" }],
                "identity": {
                    "mountPath": "/run/id/",
                    "ttl": "2m",
                    "audiences": ["sts.amazonaws.com"]
                }
            }
        }))
        .unwrap();
        with_aud.admit().unwrap();
        let id = with_aud.pod.workload_identity().unwrap();
        assert_eq!(id.mount_path, "/run/id");
        assert!(id.token);

        // TTL out of range is rejected.
        let mut short: ServiceSpec = serde_json::from_value(serde_json::json!({
            "pod": {
                "containers": [{ "name": "app", "image": "app:1" }],
                "identity": { "ttl": "30s" }
            }
        }))
        .unwrap();
        assert_eq!(short.admit().unwrap_err().path, "pod.identity.ttl");

        // Disabled identity does not require protocol 8.
        let mut off: ServiceSpec = serde_json::from_value(serde_json::json!({
            "pod": {
                "containers": [{ "name": "app", "image": "app:1" }],
                "identity": { "enabled": false }
            }
        }))
        .unwrap();
        off.admit().unwrap();
        assert!(!off.pod.uses_workload_identity());

        // Mount path collision with secret target is rejected.
        let mut clash: ServiceSpec = serde_json::from_value(serde_json::json!({
            "pod": {
                "containers": [{
                    "name": "app",
                    "image": "app:1",
                    "secrets": [{ "name": "s", "target": "/var/run/legion/identity" }]
                }],
                "identity": { "enabled": true }
            }
        }))
        .unwrap();
        assert_eq!(clash.admit().unwrap_err().path, "pod.identity.mountPath");
    }

    #[test]
    fn traffic_autoscale_and_scale_to_zero_admission() {
        // Pure RPS scaling without CPU/memory requests is valid and supports min: 0.
        let mut s: ServiceSpec = serde_json::from_value(serde_json::json!({
            "autoscale": {
                "min": 0,
                "max": 5,
                "rps": 20,
                "concurrency": 10,
                "p95Latency": "150ms",
                "idleTimeout": "30s",
                "wakeTimeout": "15s",
                "maxWakeQueue": 64
            },
            "pod": { "containers": [{ "name": "app", "image": "app:1" }] }
        }))
        .unwrap();
        s.admit().unwrap();
        assert_eq!(s.replicas, Some(0));
        let a = s.autoscale.as_ref().unwrap();
        assert!(a.has_traffic_target());
        assert_eq!(
            a.effective_idle_timeout(),
            std::time::Duration::from_secs(30)
        );
        assert_eq!(
            a.effective_wake_timeout(),
            std::time::Duration::from_secs(15)
        );
        assert_eq!(a.effective_max_wake_queue(), 64);

        // min: 0 with only cpu target is rejected (needs an HTTP traffic target).
        let mut cpu_only: ServiceSpec = serde_json::from_value(serde_json::json!({
            "autoscale": { "min": 0, "max": 3, "cpu": 50 },
            "pod": {
                "containers": [{
                    "name": "app",
                    "image": "app:1",
                    "resources": { "requests": { "cpu": "100m" } }
                }]
            }
        }))
        .unwrap();
        assert_eq!(cpu_only.admit().unwrap_err().path, "autoscale.min");

        // idleTimeout / wakeTimeout / maxWakeQueue rejected when min > 0.
        let mut idle_bad: ServiceSpec = serde_json::from_value(serde_json::json!({
            "autoscale": { "min": 1, "max": 3, "rps": 10, "idleTimeout": "30s" },
            "pod": { "containers": [{ "name": "app", "image": "app:1" }] }
        }))
        .unwrap();
        assert_eq!(idle_bad.admit().unwrap_err().path, "autoscale.idleTimeout");

        // Stateful services cannot scale-to-zero.
        let mut stateful: ServiceSpec = serde_json::from_value(serde_json::json!({
            "mode": "stateful",
            "autoscale": { "min": 0, "max": 3, "rps": 10 },
            "pod": { "containers": [{ "name": "app", "image": "app:1" }] }
        }))
        .unwrap();
        assert_eq!(stateful.admit().unwrap_err().path, "autoscale");

        // p95Latency out of bounds is rejected.
        let mut bad_lat: ServiceSpec = serde_json::from_value(serde_json::json!({
            "autoscale": { "min": 1, "max": 3, "p95Latency": "120s" },
            "pod": { "containers": [{ "name": "app", "image": "app:1" }] }
        }))
        .unwrap();
        assert_eq!(bad_lat.admit().unwrap_err().path, "autoscale.p95Latency");
    }

    #[test]
    fn placement_max_replicas_per_node_admission() {
        let mut ok: ServiceSpec = serde_json::from_value(serde_json::json!({
            "replicas": 3,
            "placement": { "maxReplicasPerNode": 2 },
            "pod": { "containers": [{ "name": "app", "image": "app:1" }] }
        }))
        .unwrap();
        ok.admit().unwrap();
        assert_eq!(ok.placement.max_replicas_per_node, Some(2));
        let v = serde_json::to_value(&ok).unwrap();
        assert_eq!(v["placement"]["maxReplicasPerNode"], 2);

        let mut zero: ServiceSpec = serde_json::from_value(serde_json::json!({
            "replicas": 3,
            "placement": { "maxReplicasPerNode": 0 },
            "pod": { "containers": [{ "name": "app", "image": "app:1" }] }
        }))
        .unwrap();
        let err = zero.admit().unwrap_err();
        assert_eq!(err.path, "placement.maxReplicasPerNode");
    }
}
