//! Legion's Linux OCI container runtime over `crun` (with ZFS clones of OCI
//! image layers, Linux network namespaces for pods, cgroups v2 for resource
//! limits & metrics, and a lightweight supervisor per container).

pub mod inroot;
pub mod log;
pub mod oci;
mod runtime;
pub mod shim;
pub mod state;
pub mod users;

pub use runtime::{Config, CrunRuntime, Starting, Step, StepMount, StepNetwork};

/// Default OCI runtime binary (`--oci-runtime` overrides this, e.g. `runc`).
pub const DEFAULT_OCI_RUNTIME: &str = "crun";

/// A container that is a pod's network sandbox (a named Linux network
/// namespace under `/run/netns/<id>`, running no process).
pub const ANNOTATION_VNET: &str = "org.freebsd.jail.vnet";
/// The pod (its container id) a member runs in.
pub const ANNOTATION_PARENT: &str = "org.freebsd.parentJail";
/// Space-separated security parameters (`allow.raw_sockets=true`, etc.) from
/// `legion_api::security::Security::jail_annotation`.
pub const ANNOTATION_JAIL: &str = "legion.jail";
/// `true` adds `CAP_IPC_LOCK` (`mlock(2)`).
pub const ANNOTATION_MLOCK: &str = "org.freebsd.jail.allow.mlock";
/// SysV IPC annotations (`msg`, `sem`, `shm`).
pub const ANNOTATION_SYSV: [(&str, &str); 3] = [
    ("org.freebsd.jail.sysvmsg", "sysvmsg"),
    ("org.freebsd.jail.sysvsem", "sysvsem"),
    ("org.freebsd.jail.sysvshm", "sysvshm"),
];
/// Allowed CPU list (`cpuset.cpus`, e.g. `0-3,6`).
pub const ANNOTATION_CPUSET: &str = "org.freebsd.jail.cpuset";

/// Deterministic relative cgroup v2 path for a container.
pub fn cgroup_path(parent: Option<&str>, id: &str) -> String {
    match parent {
        Some(pod) => format!("legion/{pod}/{id}"),
        None => format!("legion/local/{id}"),
    }
}
