//! Local container runtime over `legion_crun::CrunRuntime`: standalone
//! containers on the host network, or `--vnet` / `--network bridge` pods in
//! a Linux network namespace attached to the local bridge ([`crate::net`]).

use std::collections::BTreeMap;
use std::net::Ipv4Addr;
use std::time::Duration;

pub use legion_crun::{
    ANNOTATION_CPUSET, ANNOTATION_JAIL, ANNOTATION_MLOCK, ANNOTATION_PARENT, ANNOTATION_SYSV,
    ANNOTATION_VNET, Config, CrunRuntime, DEFAULT_OCI_RUNTIME, Starting, Step, StepMount,
    StepNetwork,
};
pub use legion_runtime::{ContainerSpec, Mount, ResourceLimits, Runtime};
use legion_sys::{IfConfig, Ipv4Net, Sys};

use crate::Error;
use crate::net::{self, Leases};

/// On a member the local mode made a pod for: the pod's id.
pub const LABEL_POD: &str = "legion.local.pod";
/// `pod` on a pod the local mode made; `legion local ps` leaves them out.
pub const LABEL_ROLE: &str = "legion.local.role";
/// On a pod on the bridge: its address.
pub const LABEL_IP: &str = "legion.local.ip";
/// On a pod on the bridge: the ports it publishes, comma-separated.
pub const LABEL_PORTS: &str = "legion.local.ports";

/// The network a container is on.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Network {
    /// The host's network namespace.
    #[default]
    Host,
    /// A pod's Linux network namespace attached to the local bridge.
    Bridge,
    /// A pod's Linux network namespace with only loopback (`lo`).
    None,
}

/// What `legion local run` asks for.
#[derive(Debug, Clone, Default)]
pub struct RunSpec {
    pub name: String,
    /// As the store names it.
    pub image: String,
    pub entrypoint: Vec<String>,
    pub command: Vec<String>,
    pub env: BTreeMap<String, String>,
    pub user: Option<String>,
    pub work_dir: Option<String>,
    pub hostname: Option<String>,
    pub mounts: Vec<Mount>,
    /// Security / runtime parameters, over Legion's security defaults.
    pub params: Vec<(String, String)>,
    pub network: Network,
    /// Published, with [`Network::Bridge`].
    pub ports: Vec<crate::net::Port>,
    pub allow_mlock: bool,
    /// `msg`, `sem`, `shm`.
    pub sysv: Vec<String>,
    pub limits: Limits,
    /// The CPUs it may run on (`cpuset.cpus`, e.g. `0-3,6`).
    pub cpuset: Option<String>,
}

/// Resource limits for a container or a build's `RUN` steps, enforced via
/// Linux cgroups v2 (`memory.max`, `cpu.max`, `pids.max`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Limits {
    /// Hard memory limit in bytes (`memory.max`).
    pub memory: Option<u64>,
    /// CPU limit as a percentage of one CPU (e.g. `150` = 1.5 CPUs).
    pub pcpu: Option<u64>,
    /// Maximum number of processes/threads (`pids.max`).
    pub pids: Option<u64>,
}

impl Limits {
    /// `--memory` (a size, e.g. `512m`), `--cpus` (e.g. `1.5`) and
    /// `--pids-limit`.
    pub fn parse(
        memory: Option<&str>,
        cpus: Option<&str>,
        pids: Option<u64>,
    ) -> Result<Self, Error> {
        let memory = memory
            .map(|m| {
                crate::parse_size(m).filter(|&n| n > 0).ok_or_else(|| {
                    Error::Runtime(format!("--memory {m:?}: give a size such as 512m"))
                })
            })
            .transpose()?;
        let pcpu = cpus
            .map(|c| match c.parse::<f64>() {
                Ok(n) if n > 0.0 && n.is_finite() => Ok(((n * 100.0).round() as u64).max(1)),
                _ => Err(Error::Runtime(format!(
                    "--cpus {c:?}: give a number of CPUs, such as 1.5"
                ))),
            })
            .transpose()?;
        if pids == Some(0) {
            return Err(Error::Runtime("--pids-limit must be at least 1".to_owned()));
        }
        Ok(Limits { memory, pcpu, pids })
    }

    pub fn is_empty(&self) -> bool {
        *self == Limits::default()
    }

    /// Converts these local CLI limits into OCI/cgroups v2 [`ResourceLimits`].
    pub fn to_resource_limits(&self, cpuset_cpus: Option<String>) -> ResourceLimits {
        let period = legion_sys::cgroup::DEFAULT_CPU_PERIOD_US;
        let cpu_quota_us = self
            .pcpu
            .map(|pct| pct.saturating_mul(period).div_ceil(100).max(1));
        ResourceLimits {
            memory_bytes: self.memory,
            cpu_quota_us,
            cpu_period_us: cpu_quota_us.map(|_| period),
            pids_max: self.pids,
            openfiles: None,
            cpuset_cpus,
        }
    }
}

/// The member `spec` asks for, its pod not yet named.
pub fn member_spec(spec: &RunSpec) -> Result<ContainerSpec, Error> {
    let mut jail = legion_api::security::Security::default().jail_annotation();
    for (k, v) in &spec.params {
        if k.is_empty() || k.contains(char::is_whitespace) || v.contains(char::is_whitespace) {
            return Err(Error::Runtime(format!(
                "--param {k}={v}: names and values may not hold spaces"
            )));
        }
        jail.push(' ');
        jail.push_str(k);
        if !v.is_empty() {
            jail.push('=');
            jail.push_str(v);
        }
    }
    let mut annotations = BTreeMap::from([(ANNOTATION_JAIL.to_owned(), jail)]);
    if spec.allow_mlock {
        annotations.insert(ANNOTATION_MLOCK.to_owned(), "true".to_owned());
    }
    if let Some(cpus) = &spec.cpuset {
        annotations.insert(ANNOTATION_CPUSET.to_owned(), cpus.clone());
    }
    for s in &spec.sysv {
        let wanted = sysv_param(s)?;
        let (annotation, _) = ANNOTATION_SYSV
            .iter()
            .find(|(_, param)| *param == wanted)
            .expect("a SysV parameter");
        annotations.insert((*annotation).to_owned(), "inherit".to_owned());
    }
    Ok(ContainerSpec {
        name: spec.name.clone(),
        image: spec.image.clone(),
        entrypoint: spec.entrypoint.clone(),
        command: spec.command.clone(),
        env: spec.env.clone(),
        work_dir: spec.work_dir.clone(),
        user: spec.user.clone(),
        hostname: spec.hostname.clone(),
        annotations,
        mounts: spec.mounts.clone(),
        limits: spec.limits.to_resource_limits(spec.cpuset.clone()),
        ..Default::default()
    })
}

/// The security parameter `--sysv` names: `sysvmsg` for `msg`.
pub fn sysv_param(kind: &str) -> Result<&'static str, Error> {
    match kind.trim() {
        "msg" | "sysvmsg" => Ok("sysvmsg"),
        "sem" | "sysvsem" => Ok("sysvsem"),
        "shm" | "sysvshm" => Ok("sysvshm"),
        other => Err(Error::Runtime(format!(
            "unknown --sysv option {other:?} (expected msg, sem, or shm)"
        ))),
    }
}

/// `build --param` (`KEY=VALUE`) and `--sysv`: security parameters for `RUN`
/// steps.
pub fn step_params(params: &[String], sysv: &[String]) -> Result<Vec<(String, String)>, Error> {
    let mut out = Vec::new();
    for s in sysv {
        out.push((sysv_param(s)?.to_owned(), "new".to_owned()));
    }
    for kv in params {
        let (k, v) = kv.split_once('=').unwrap_or((kv.as_str(), ""));
        out.push((k.to_owned(), v.to_owned()));
    }
    Ok(out)
}

/// The pod a `--vnet` member runs in: a Linux network namespace running nothing.
pub fn pod_spec(spec: &RunSpec) -> ContainerSpec {
    ContainerSpec {
        name: format!("{}-pod", spec.name),
        image: spec.image.clone(),
        hostname: Some(spec.hostname.clone().unwrap_or_else(|| spec.name.clone())),
        labels: BTreeMap::from([(LABEL_ROLE.to_owned(), "pod".to_owned())]),
        annotations: BTreeMap::from([(ANNOTATION_VNET.to_owned(), "new".to_owned())]),
        ..Default::default()
    }
}

/// Creates the container `spec` asks for (and with `--vnet` starts its pod
/// network namespace on the bridge) and returns its id.
pub async fn create(
    rt: &CrunRuntime,
    sys: &dyn Sys,
    leases: &Leases,
    spec: &RunSpec,
) -> Result<(String, Starting), Error> {
    let mut member = member_spec(spec)?;
    let mut pod = None;
    if spec.network != Network::Host {
        let mut pod_spec = pod_spec(spec);
        let mut lease = None;
        if spec.network == Network::Bridge {
            let held = leases.lock()?;
            held.same_network(sys)?;
            net::ensure(sys)?;
            let ip = held.allocate(sys, &spec.ports)?;
            pod_spec.labels.insert(LABEL_IP.to_owned(), ip.to_string());
            if !spec.ports.is_empty() {
                let ports: Vec<String> = spec.ports.iter().map(ToString::to_string).collect();
                pod_spec
                    .labels
                    .insert(LABEL_PORTS.to_owned(), ports.join(","));
            }
            lease = Some((held, ip));
        }
        let id = rt.create(&pod_spec).await?;
        pod = Some(id.clone());
        let started = async {
            rt.start(&id).await?;
            sys.interface_configure(
                Some(&id),
                "lo",
                &IfConfig {
                    addr: Some(Ipv4Net::new(Ipv4Addr::LOCALHOST, 8)),
                    up: true,
                    ..Default::default()
                },
            )?;
            if let Some((held, ip)) = &lease {
                held.record(*ip, &id, &spec.ports)?;
                net::attach(sys, &id, *ip, &spec.ports)?;
            }
            Ok::<_, Error>(())
        };
        if let Err(e) = started.await {
            if let Some((held, ip)) = lease {
                let torn = net::detach(sys, &id);
                drop(held);
                if torn.is_ok() {
                    let _ = leases.release(ip, &id);
                }
            }
            let _ = rt.remove(&id).await;
            return Err(e);
        }
        drop(lease);
        member
            .annotations
            .insert(ANNOTATION_PARENT.to_owned(), id.clone());
        member.labels.insert(LABEL_POD.to_owned(), id);
    }
    match rt.create_for_run(&member).await {
        Ok(made) => {
            // Without it a container still runs, but finds no name.
            match crate::dns::resolv_conf(spec.network) {
                Some(text) => {
                    if let Some(root) = rt.root(&made.0).await.ok().flatten()
                        && let Err(e) = crate::dns::write(&root, &text)
                    {
                        tracing::warn!("{}: writing /etc/resolv.conf: {e}", spec.name);
                    }
                }
                None if spec.network != Network::None => {
                    tracing::warn!("{}: the host has no name server it can use", spec.name);
                }
                None => {}
            }
            Ok(made)
        }
        Err(e) => {
            if let Some(p) = pod {
                let _ = unplug(rt, sys, leases, &p).await;
                let _ = rt.remove(&p).await;
            }
            Err(e.into())
        }
    }
}

/// The pod `id` runs in, if the local mode made one for it.
async fn pod_of(rt: &CrunRuntime, id: &str) -> Result<Option<String>, Error> {
    Ok(rt.inspect(id).await?.config.labels.get(LABEL_POD).cloned())
}

async fn unplug(rt: &CrunRuntime, sys: &dyn Sys, leases: &Leases, pod: &str) -> Result<(), Error> {
    let Ok(status) = rt.inspect(pod).await else {
        return Ok(());
    };
    if let Some(ip) = status.config.labels.get(LABEL_IP) {
        net::detach(sys, pod)?;
        if let Ok(ip) = ip.parse() {
            leases.release(ip, pod)?;
        }
    }
    Ok(())
}

/// Stops a container, then its pod.
pub async fn stop(
    rt: &CrunRuntime,
    sys: &dyn Sys,
    leases: &Leases,
    id: &str,
    timeout: Duration,
) -> Result<(), Error> {
    rt.stop(id, timeout).await?;
    stop_pod(rt, sys, leases, id).await
}

/// Stops the pod of a container that has stopped, freeing its address and ports.
pub async fn stop_pod(
    rt: &CrunRuntime,
    sys: &dyn Sys,
    leases: &Leases,
    id: &str,
) -> Result<(), Error> {
    if let Some(p) = pod_of(rt, id).await? {
        match rt.stop(&p, Duration::ZERO).await {
            Err(e) if !e.is_not_found() => return Err(e.into()),
            _ => {}
        }
        unplug(rt, sys, leases, &p).await?;
    }
    Ok(())
}

/// Removes a container, then its pod.
pub async fn remove(
    rt: &CrunRuntime,
    sys: &dyn Sys,
    leases: &Leases,
    id: &str,
) -> Result<(), Error> {
    let pod = pod_of(rt, id).await?;
    rt.remove(id).await?;
    if let Some(p) = pod {
        let unplugged = unplug(rt, sys, leases, &p).await;
        match rt.remove(&p).await {
            Err(e) if !e.is_not_found() => return Err(e.into()),
            _ => {}
        }
        unplugged?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn members_get_legions_defaults_with_params_over_them() {
        let spec = RunSpec {
            name: "web".to_owned(),
            image: "localhost/web:1".to_owned(),
            params: vec![
                ("securelevel".to_owned(), "0".to_owned()),
                ("allow.raw_sockets".to_owned(), String::new()),
            ],
            allow_mlock: true,
            sysv: vec!["shm".to_owned()],
            limits: Limits::parse(Some("256m"), Some("1.5"), Some(64)).unwrap(),
            cpuset: Some("0-1".to_owned()),
            ..Default::default()
        };
        let m = member_spec(&spec).unwrap();
        let jail = &m.annotations[ANNOTATION_JAIL];
        assert!(jail.starts_with(&legion_api::security::Security::default().jail_annotation()));
        assert!(jail.ends_with(" securelevel=0 allow.raw_sockets"), "{jail}");
        assert_eq!(m.annotations[ANNOTATION_MLOCK], "true");
        assert_eq!(m.annotations["org.freebsd.jail.sysvshm"], "inherit");
        assert_eq!(m.limits.memory_bytes, Some(256 << 20));
        assert_eq!(m.limits.cpu_quota_us, Some(150_000));
        assert_eq!(m.limits.cpu_period_us, Some(100_000));
        assert_eq!(m.limits.pids_max, Some(64));
        assert_eq!(m.limits.cpuset_cpus.as_deref(), Some("0-1"));
        assert!(!m.annotations.contains_key(ANNOTATION_VNET));
        assert!(!m.annotations.contains_key(ANNOTATION_PARENT));

        let pod = pod_spec(&spec);
        assert_eq!(pod.name, "web-pod");
        assert_eq!(pod.annotations[ANNOTATION_VNET], "new");
        assert_eq!(pod.labels[LABEL_ROLE], "pod");

        let bad = RunSpec {
            sysv: vec!["pipe".to_owned()],
            ..spec.clone()
        };
        assert!(member_spec(&bad).is_err());
        let spaced = RunSpec {
            params: vec![("host.hostname".to_owned(), "a b".to_owned())],
            ..spec
        };
        assert!(member_spec(&spaced).is_err());
    }

    #[test]
    fn limits_convert_to_cgroups_v2_resource_limits() {
        let l = Limits::parse(Some("512m"), Some("1.5"), Some(64)).unwrap();
        let rl = l.to_resource_limits(Some("0-3".into()));
        assert_eq!(rl.memory_bytes, Some(512 << 20));
        assert_eq!(rl.cpu_quota_us, Some(150_000));
        assert_eq!(rl.cpu_period_us, Some(100_000));
        assert_eq!(rl.pids_max, Some(64));
        assert_eq!(rl.cpuset_cpus.as_deref(), Some("0-3"));

        assert!(Limits::parse(None, None, None).unwrap().is_empty());
        assert_eq!(
            Limits::parse(None, Some("0.001"), None).unwrap().pcpu,
            Some(1)
        );
        for (m, c, p) in [
            (Some("lots"), None, None),
            (None, Some("0"), None),
            (None, Some("nan"), None),
            (None, None, Some(0)),
        ] {
            assert!(Limits::parse(m, c, p).is_err());
        }
    }

    #[test]
    fn steps_get_sysv_of_their_own_and_params() {
        let got = step_params(
            &["securelevel=1".to_owned(), "allow.raw_sockets".to_owned()],
            &["shm".to_owned(), "sysvmsg".to_owned()],
        )
        .unwrap();
        let want = [
            ("sysvshm", "new"),
            ("sysvmsg", "new"),
            ("securelevel", "1"),
            ("allow.raw_sockets", ""),
        ];
        assert_eq!(got, want.map(|(k, v)| (k.to_owned(), v.to_owned())));
        assert!(step_params(&[], &["pipe".to_owned()]).is_err());
    }
}
