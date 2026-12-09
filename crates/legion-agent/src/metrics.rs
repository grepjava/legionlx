//! The agent's metrics, for Prometheus and the autoscaler: what each running
//! container uses, read from Linux cgroups v2 (`memory.current`, `cpu.stat`,
//! `pids.current`, `memory.events`).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use legion_api::dispatch::{NodeTelemetry, TaskUsage, VolumeTelemetry};
use legion_api::metrics::Metrics;
use legion_sys::{CgroupUsage, PoolIo, Sys};

use crate::pod::{
    self, LABEL_CONTAINER, LABEL_NODE, LABEL_ROLE, LABEL_TASK, LABEL_TASK_NAME, Role,
};
use crate::runtime::Runtime;

/// Reads an agent's metrics; cheap to clone.
pub(crate) type PrevCpuSamples =
    Arc<Mutex<BTreeMap<String, (tokio::time::Instant, u64, u64, u64)>>>;

pub struct AgentMetrics<R> {
    pub(crate) runtime: Arc<R>,
    pub(crate) sys: Arc<dyn Sys>,
    pub(crate) node: String,
    pub(crate) zfs_root: Option<String>,
    /// The builder's, where a builder keeps build images and cache.
    pub(crate) build_root: Option<String>,
    /// Previous `(timestamp, cpu_usage_usec, io_read_bytes, io_write_bytes)` sample per cgroup.
    pub(crate) prev_cpu: PrevCpuSamples,
}

impl<R> Clone for AgentMetrics<R> {
    fn clone(&self) -> Self {
        AgentMetrics {
            runtime: self.runtime.clone(),
            sys: self.sys.clone(),
            node: self.node.clone(),
            zfs_root: self.zfs_root.clone(),
            build_root: self.build_root.clone(),
            prev_cpu: self.prev_cpu.clone(),
        }
    }
}

/// A running container of a pod.
struct Running {
    /// An app container, not an init container.
    app: bool,
    namespace: String,
    task: String,
    container: String,
    cgroup: String,
}

/// Sampled cgroup v2 usage plus derived CPU utilization and disk I/O rates.
struct Sample {
    usage: CgroupUsage,
    cpu_percent: Option<f64>,
    read_bps: Option<f64>,
    write_bps: Option<f64>,
}

type Reading = Result<Sample, String>;

/// Running containers with what cgroups v2 gave of each, and the pods.
struct Read {
    pods: usize,
    containers: Vec<(Running, Reading)>,
}

impl<R: Runtime> AgentMetrics<R> {
    pub async fn collect(&self) -> Metrics {
        let mut m = Metrics::default();
        let read = match self.read().await {
            Ok(r) => r,
            Err(e) => {
                tracing::warn!("listing containers for metrics: {e}");
                m.gauge(
                    "legion_agent_runtime_up",
                    "1 if the agent reached its container runtime, else 0.",
                )
                .sample(&[], 0.0);
                return m;
            }
        };
        m.gauge(
            "legion_agent_runtime_up",
            "1 if the agent reached its container runtime, else 0.",
        )
        .sample(&[], 1.0);
        m.gauge("legion_agent_pods", "Pods running on the node.")
            .sample(&[], read.pods as f64);
        m.gauge(
            "legion_agent_containers",
            "Containers of pods running on the node, the infra pods aside.",
        )
        .sample(&[], read.containers.len() as f64);
        let mut unread = 0;
        let mut usage = Vec::new();
        for (r, u) in &read.containers {
            match u {
                Ok(u) => usage.push((r, u)),
                Err(e) => {
                    tracing::debug!(task = %r.task, container = %r.container, "reading cgroup usage: {e}");
                    unread += 1;
                }
            }
        }
        m.gauge(
            "legion_agent_usage_unread",
            "Running containers whose cgroup v2 usage could not be read.",
        )
        .sample(&[], f64::from(unread));

        let mut cpu_sec = m.counter(
            "legion_container_cpu_seconds_total",
            "CPU time the container's processes have used.",
        );
        for (r, s) in &usage {
            cpu_sec.sample(
                &[
                    ("namespace", &r.namespace),
                    ("task", &r.task),
                    ("container", &r.container),
                ],
                s.usage.cpu_usage_usec as f64 / 1_000_000.0,
            );
        }

        let mut cpu_pct = m.gauge(
            "legion_container_cpu_percent",
            "The container's CPU use, in percent of one CPU.",
        );
        for (r, s) in &usage {
            if let Some(pct) = s.cpu_percent {
                cpu_pct.sample(
                    &[
                        ("namespace", &r.namespace),
                        ("task", &r.task),
                        ("container", &r.container),
                    ],
                    pct,
                );
            }
        }

        let mut mem = m.gauge(
            "legion_container_memory_bytes",
            "Current memory usage of the container's cgroup in bytes.",
        );
        for (r, s) in &usage {
            mem.sample(
                &[
                    ("namespace", &r.namespace),
                    ("task", &r.task),
                    ("container", &r.container),
                ],
                s.usage.memory_current as f64,
            );
        }

        let mut procs = m.gauge(
            "legion_container_processes",
            "Processes and threads in the container.",
        );
        for (r, s) in &usage {
            procs.sample(
                &[
                    ("namespace", &r.namespace),
                    ("task", &r.task),
                    ("container", &r.container),
                ],
                s.usage.pids_current as f64,
            );
        }

        let mut ooms = m.counter(
            "legion_container_oom_kills_total",
            "Number of OOM kills recorded in the container's cgroup.",
        );
        for (r, s) in &usage {
            ooms.sample(
                &[
                    ("namespace", &r.namespace),
                    ("task", &r.task),
                    ("container", &r.container),
                ],
                s.usage.oom_kill as f64,
            );
        }

        let mut read_bps = m.gauge(
            "legion_container_read_bytes_per_second",
            "Container block device bytes read per second.",
        );
        for (r, s) in &usage {
            if let Some(bps) = s.read_bps {
                read_bps.sample(
                    &[
                        ("namespace", &r.namespace),
                        ("task", &r.task),
                        ("container", &r.container),
                    ],
                    bps,
                );
            }
        }

        let mut write_bps = m.gauge(
            "legion_container_write_bytes_per_second",
            "Container block device bytes written per second.",
        );
        for (r, s) in &usage {
            if let Some(bps) = s.write_bps {
                write_bps.sample(
                    &[
                        ("namespace", &r.namespace),
                        ("task", &r.task),
                        ("container", &r.container),
                    ],
                    bps,
                );
            }
        }

        m
    }

    /// What each running task's app containers use together, by
    /// `namespace/task`, for the autoscaler. A task with a container whose
    /// cgroup could not be read is left out.
    pub async fn tasks(&self) -> Vec<(String, TaskUsage)> {
        let Ok(read) = self.read().await else {
            return Vec::new();
        };
        let mut tasks: BTreeMap<String, Option<TaskUsage>> = BTreeMap::new();
        for (r, u) in &read.containers {
            if !r.app {
                continue;
            }
            let entry = tasks
                .entry(format!("{}/{}", r.namespace, r.task))
                .or_insert(Some(TaskUsage::default()));
            match (entry.as_mut(), u) {
                (Some(t), Ok(s)) => {
                    t.cpu += s.cpu_percent.unwrap_or(0.0);
                    t.memory += s.usage.memory_current;
                }
                _ => *entry = None,
            }
        }
        tasks
            .into_iter()
            .filter_map(|(task, u)| Some((task, u?)))
            .collect()
    }

    /// Host ZFS space (root dataset + claimed volume datasets), network
    /// receive/transmit rates over the elapsed interval since `prev_net`,
    /// and the ZFS root's pool's read/write rates since `prev_io`.
    pub async fn node_telemetry(
        &self,
        prev_net: &mut Option<(tokio::time::Instant, u64, u64)>,
        prev_io: &mut Option<(tokio::time::Instant, PoolIo)>,
    ) -> NodeTelemetry {
        let zfs_root = self.zfs_root.clone();
        let build_root = self.build_root.clone();
        let (spaces, build, net) = crate::task::blocking(&self.sys, move |sys| {
            let spaces = zfs_root
                .as_deref()
                .and_then(|r| sys.zfs_space(r).ok())
                .unwrap_or_default();
            let build = build_root.as_deref().and_then(|r| {
                let spaces = sys.zfs_space(r).ok()?;
                spaces.into_iter().find(|d| d.name == r).map(|d| d.used)
            });
            let net = sys.net_bytes().ok();
            // The pool is the ZFS root's first component (`zroot` of
            // `zroot/legion`).
            let io = zfs_root
                .as_deref()
                .and_then(|r| r.split('/').next())
                .and_then(|pool| sys.zfs_pool_io(pool).ok());
            let load = std::fs::read_to_string("/proc/loadavg")
                .ok()
                .and_then(|l| legion_api::dispatch::parse_loadavg(&l))
                .or_else(|| {
                    sys.sysctl_get("vm.loadavg")
                        .ok()
                        .and_then(|l| legion_api::dispatch::parse_loadavg(&l))
                })
                .unwrap_or_default();
            (spaces, build, (net, io, load))
        })
        .await;
        let (net, io, load) = net;
        let now = tokio::time::Instant::now();
        let (net_rx_bps, net_tx_bps) = match net {
            Some((rx, tx)) => {
                let rates = prev_net
                    .map(|(at, prx, ptx)| {
                        let secs = now.duration_since(at).as_secs_f64();
                        if secs >= 0.05 {
                            (
                                (rx.saturating_sub(prx) as f64 / secs) as u64,
                                (tx.saturating_sub(ptx) as f64 / secs) as u64,
                            )
                        } else {
                            (0, 0)
                        }
                    })
                    .unwrap_or((0, 0));
                *prev_net = Some((now, rx, tx));
                rates
            }
            None => (0, 0),
        };
        let [zfs_read_bps, zfs_write_bps, zfs_read_iops, zfs_write_iops] = match io {
            Some(io) => {
                let rates = pool_io_rates(*prev_io, now, io);
                *prev_io = Some((now, io));
                rates
            }
            None => [0; 4],
        };
        let mut zfs_used_bytes = 0u64;
        let mut zfs_avail_bytes = 0u64;
        let (mut images_bytes, mut jails_bytes) = (0u64, 0u64);
        let mut volumes = Vec::new();
        if let Some(root) = self.zfs_root.as_deref() {
            let root = root.trim_end_matches('/');
            let vol_prefix = format!("{root}/volumes/");
            let images = format!("{root}/images");
            let containers = format!("{root}/containers");
            let jails = format!("{root}/jails");
            for ds in spaces {
                if ds.name == root {
                    zfs_used_bytes = ds.used;
                    zfs_avail_bytes = ds.avail;
                } else if ds.name == images {
                    images_bytes = ds.used;
                } else if ds.name == containers || ds.name == jails {
                    jails_bytes = jails_bytes.saturating_add(ds.used);
                } else if let Some(rest) = ds.name.strip_prefix(&vol_prefix)
                    && let Some((ns, vol)) = rest.split_once('/')
                    && !vol.contains('/')
                {
                    volumes.push(VolumeTelemetry {
                        namespace: ns.to_owned(),
                        volume: vol.to_owned(),
                        used_bytes: ds.used,
                        avail_bytes: ds.avail,
                    });
                }
            }
        }
        NodeTelemetry {
            zfs_used_bytes,
            zfs_avail_bytes,
            net_rx_bps,
            net_tx_bps,
            zfs_read_bps,
            zfs_write_bps,
            zfs_read_iops,
            zfs_write_iops,
            volumes,
            images_bytes,
            jails_bytes,
            build_bytes: build.unwrap_or(0),
            load,
        }
    }

    async fn read(&self) -> Result<Read, String> {
        let found = self
            .runtime
            .list(&[(LABEL_NODE, &self.node)])
            .await
            .map_err(|e| e.to_string())?;
        let role = |c: &crate::runtime::ContainerSummary| {
            c.labels.get(LABEL_ROLE).and_then(|r| Role::parse(r))
        };
        let infra: BTreeMap<&str, &str> = found
            .iter()
            .filter(|c| role(c) == Some(Role::Infra) && c.state == "running")
            .filter_map(|c| Some((c.labels.get(LABEL_TASK)?.as_str(), c.id.as_str())))
            .collect();
        let running: Vec<Running> = found
            .iter()
            .filter(|c| matches!(role(c), Some(Role::Init | Role::App)) && c.state == "running")
            .filter_map(|c| {
                let infra = infra.get(c.labels.get(LABEL_TASK)?.as_str())?;
                let (namespace, task) = c.labels.get(LABEL_TASK_NAME)?.split_once('/')?;
                Some(Running {
                    app: role(c) == Some(Role::App),
                    namespace: namespace.to_owned(),
                    task: task.to_owned(),
                    container: c.labels.get(LABEL_CONTAINER)?.clone(),
                    cgroup: pod::cgroup_path(infra, &c.id),
                })
            })
            .collect();
        let cgroups: Vec<String> = running.iter().map(|r| r.cgroup.clone()).collect();
        let raw = crate::task::blocking(&self.sys, move |sys| {
            cgroups
                .iter()
                .map(|cg| sys.cgroup_usage(cg).map_err(|e| e.to_string()))
                .collect::<Vec<_>>()
        })
        .await;

        let now = tokio::time::Instant::now();
        let mut prev = self.prev_cpu.lock().unwrap_or_else(|e| e.into_inner());
        let mut active = std::collections::BTreeSet::new();
        let containers = running
            .into_iter()
            .zip(raw)
            .map(|(r, res)| {
                active.insert(r.cgroup.clone());
                let sample = res.map(|usage| {
                    let (cpu_percent, read_bps, write_bps) =
                        if let Some(&(at, prev_us, prev_r, prev_w)) = prev.get(&r.cgroup) {
                            let secs = now.duration_since(at).as_secs_f64();
                            if secs >= 0.02 {
                                let cpu = (usage.cpu_usage_usec >= prev_us).then(|| {
                                    ((usage.cpu_usage_usec - prev_us) as f64 / (secs * 1_000_000.0))
                                        * 100.0
                                });
                                let rb = (usage.io_read_bytes >= prev_r)
                                    .then(|| (usage.io_read_bytes - prev_r) as f64 / secs);
                                let wb = (usage.io_write_bytes >= prev_w)
                                    .then(|| (usage.io_write_bytes - prev_w) as f64 / secs);
                                (cpu, rb, wb)
                            } else {
                                (None, None, None)
                            }
                        } else {
                            (None, None, None)
                        };
                    prev.insert(
                        r.cgroup.clone(),
                        (
                            now,
                            usage.cpu_usage_usec,
                            usage.io_read_bytes,
                            usage.io_write_bytes,
                        ),
                    );
                    Sample {
                        usage,
                        cpu_percent,
                        read_bps,
                        write_bps,
                    }
                });
                (r, sample)
            })
            .collect();
        prev.retain(|cg, _| active.contains(cg));
        drop(prev);

        Ok(Read {
            pods: infra.len(),
            containers,
        })
    }
}

/// The pool's bytes read and written and its read and write operations,
/// each a second, from the reading before (`prev`) to `io` at `now`: 0 with
/// no reading before or over less than 0.05 s, and 0 for a counter that
/// went back (a pool imported again) rather than a wrapped number.
fn pool_io_rates(
    prev: Option<(tokio::time::Instant, PoolIo)>,
    now: tokio::time::Instant,
    io: PoolIo,
) -> [u64; 4] {
    let Some((at, p)) = prev else {
        return [0; 4];
    };
    let secs = now.duration_since(at).as_secs_f64();
    if secs < 0.05 {
        return [0; 4];
    }
    let rate = |cur: u64, prev: u64| (cur.saturating_sub(prev) as f64 / secs) as u64;
    [
        rate(io.read_bytes, p.read_bytes),
        rate(io.written_bytes, p.written_bytes),
        rate(io.reads, p.reads),
        rate(io.writes, p.writes),
    ]
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use legion_sys::{FakeSys, PoolIo};

    use super::{AgentMetrics, pool_io_rates};
    use crate::fake::FakeRuntime;

    #[tokio::test]
    async fn the_space_is_told_by_what_holds_it() {
        let sys = Arc::new(FakeSys::new());
        sys.set_dataset_space("tank/legion", 70, 30);
        sys.set_dataset_space("tank/legion/images", 40, 30);
        sys.set_dataset_space("tank/legion/containers", 10, 30);
        sys.set_dataset_space("tank/legion/volumes/shop/data", 20, 5);
        sys.set_dataset_space("tank/legion-local", 15, 30);
        sys.set_dataset_space("tank/legion-local/layers", 15, 30);
        let metrics = AgentMetrics {
            runtime: Arc::new(FakeRuntime::new(sys.clone())),
            sys,
            node: "n1".to_owned(),
            zfs_root: Some("tank/legion".to_owned()),
            build_root: Some("tank/legion-local".to_owned()),
            prev_cpu: Default::default(),
        };
        let t = metrics.node_telemetry(&mut None, &mut None).await;
        assert_eq!((t.zfs_used_bytes, t.zfs_avail_bytes), (70, 30));
        assert_eq!((t.images_bytes, t.jails_bytes, t.build_bytes), (40, 10, 15));
        assert_eq!(t.volumes.len(), 1, "{:?}", t.volumes);
        assert_eq!(t.volumes[0].used_bytes, 20);

        // A node with no build store says 0 of it.
        let none = AgentMetrics {
            build_root: Some("tank/nothere".to_owned()),
            ..metrics.clone()
        };
        assert_eq!(
            none.node_telemetry(&mut None, &mut None).await.build_bytes,
            0
        );
    }

    #[test]
    fn pool_io_is_a_rate_over_the_interval() {
        let io = |read_bytes, written_bytes, reads, writes| PoolIo {
            read_bytes,
            written_bytes,
            reads,
            writes,
        };
        let at = tokio::time::Instant::now();
        let before = io(1000, 2000, 10, 20);
        assert_eq!(pool_io_rates(None, at, before), [0; 4]);
        let later = at + Duration::from_secs(2);
        assert_eq!(
            pool_io_rates(Some((at, before)), later, io(5000, 8000, 30, 60)),
            [2000, 3000, 10, 20]
        );
        let soon = at + Duration::from_millis(10);
        assert_eq!(
            pool_io_rates(Some((at, before)), soon, io(5000, 8000, 30, 60)),
            [0; 4]
        );
        assert_eq!(
            pool_io_rates(Some((at, before)), later, io(10, 10, 1, 1)),
            [0; 4]
        );
    }

    #[tokio::test]
    async fn pool_io_is_read_from_the_zfs_roots_pool() {
        let sys = Arc::new(FakeSys::new());
        sys.set_pool_io(
            "tank",
            PoolIo {
                read_bytes: 1000,
                ..Default::default()
            },
        );
        let metrics = AgentMetrics {
            runtime: Arc::new(FakeRuntime::new(sys.clone())),
            sys,
            node: "n1".to_owned(),
            zfs_root: Some("tank/legion".to_owned()),
            build_root: None,
            prev_cpu: Default::default(),
        };
        let mut prev_io = None;
        let t = metrics.node_telemetry(&mut None, &mut prev_io).await;
        assert_eq!(t.zfs_read_bps, 0, "no rate from one reading");
        assert_eq!(prev_io.map(|(_, io)| io.read_bytes), Some(1000));

        let other = AgentMetrics {
            zfs_root: Some("gone/legion".to_owned()),
            ..metrics.clone()
        };
        let mut prev_io = None;
        let t = other.node_telemetry(&mut None, &mut prev_io).await;
        assert_eq!(t.zfs_read_bps, 0);
        assert!(prev_io.is_none());
    }
}
