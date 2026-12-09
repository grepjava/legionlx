//! Read-only checks of what a host offers, shared by `legion doctor` and
//! `legion local doctor`. Each stands alone, changes nothing and needs no
//! daemon. It says what it found; what that blocks is the caller's to decide.
//! Ids are published in JSON output, so they stay stable, and remedies name
//! no tool's own paths.

use serde::{Deserialize, Serialize};

use crate::{Error, KldState, Sys};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum State {
    /// What was asked about holds.
    Met,
    /// It doesn't; the remedy says how to change that.
    Unmet,
    /// It couldn't be read, which says nothing about the host: an ordinary
    /// user may lack permission and mustn't be told the host is misconfigured.
    Unknown,
    /// This host can't do it as it stands.
    Unsupported,
}

/// How `legion doctor` and `legion local doctor` label a finding: `FAIL`
/// for one unmet that what was asked needs, `warn` or `unsupported` for
/// one it can do without.
pub fn label(state: State, needed: bool) -> &'static str {
    match (state, needed) {
        (State::Met, _) => "ok",
        (State::Unknown, _) => "unknown",
        (_, true) => "FAIL",
        (State::Unsupported, false) => "unsupported",
        (State::Unmet, false) => "warn",
    }
}

/// A finding as both doctors print it: its label, id and detail, and its
/// remedy below them.
pub fn line(label: &str, id: &str, detail: &str, remedy: &str) -> String {
    let mut out = format!("{label:<12}{id:<20}{detail}\n");
    if !remedy.is_empty() {
        out += &format!("{:<32}fix: {remedy}\n", "");
    }
    out
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Finding {
    /// Stable: `cgroups.v2`, `oci.runtime`, `nftables`, `forwarding`, `module.zfs`, etc.
    pub id: String,
    pub state: State,
    /// What was found.
    pub detail: String,
    #[serde(skip_serializing_if = "Option::is_none", default)]
    pub remedy: Option<String>,
}

impl Finding {
    fn new(id: &str, state: State, detail: impl Into<String>, remedy: Option<String>) -> Self {
        Finding {
            id: id.to_owned(),
            state,
            detail: detail.into(),
            remedy,
        }
    }

    fn met(id: &str, detail: impl Into<String>) -> Self {
        Finding::new(id, State::Met, detail, None)
    }

    fn unmet(id: &str, detail: impl Into<String>, remedy: impl Into<String>) -> Self {
        Finding::new(id, State::Unmet, detail, Some(remedy.into()))
    }

    /// What couldn't be read, naming root if that is what it took.
    fn unknown(id: &str, what: &str, e: &Error) -> Self {
        let text = e.to_string();
        let detail = if denied(&text) {
            format!("reading {what} needs root: {text}")
        } else {
            format!("reading {what}: {text}")
        };
        Finding::new(id, State::Unknown, detail, None)
    }
}

fn denied(text: &str) -> bool {
    text.contains("Permission denied") || text.contains("Operation not permitted")
}

fn unknown_oid(e: &Error) -> bool {
    e.to_string().contains("unknown oid")
}

/// Whether a kernel module is there to use: loaded, compiled in, or able to
/// be loaded via `modprobe`.
pub fn module(sys: &dyn Sys, name: &str) -> Finding {
    let id = format!("module.{name}");
    match sys.kld_state(name) {
        Ok(KldState::Loaded) => Finding::met(&id, format!("{name} is loaded")),
        Ok(KldState::Available) => Finding::met(&id, format!("{name} is not loaded, and can be")),
        Ok(KldState::Missing) => Finding::new(
            &id,
            State::Unsupported,
            format!("{name} is neither loaded nor available via modprobe"),
            Some(format!(
                "install a kernel or module package providing {name}"
            )),
        ),
        Err(e) => Finding::unknown(&id, &format!("{name}'s state"), &e),
    }
}

/// Whether `dataset` is there for a tool to work under.
pub fn zfs_root(sys: &dyn Sys, dataset: &str) -> Finding {
    const ID: &str = "zfs.root";
    match sys.zfs_list(dataset) {
        Ok(found) if found.iter().any(|d| d.name == dataset) => {
            Finding::met(ID, format!("{dataset} is there"))
        }
        Ok(_) => missing_dataset(dataset),
        Err(e) if e.to_string().contains("does not exist") => missing_dataset(dataset),
        Err(e) => Finding::unknown(ID, dataset, &e),
    }
}

fn missing_dataset(dataset: &str) -> Finding {
    Finding::unmet(
        "zfs.root",
        format!("{dataset} does not exist"),
        format!("zfs create -p {dataset}"),
    )
}

/// Whether unified cgroups v2 is mounted with the controllers Legion uses
/// (`cpu`, `memory`, `pids`).
pub fn cgroups_v2(sys: &dyn Sys) -> Finding {
    const ID: &str = "cgroups.v2";
    const REQUIRED: [&str; 3] = ["cpu", "memory", "pids"];
    match sys.cgroup_controllers() {
        Ok(ctrls) if ctrls.is_empty() => Finding::new(
            ID,
            State::Unsupported,
            "unified cgroups v2 is not mounted at /sys/fs/cgroup",
            Some("boot with unified cgroups v2 (systemd.unified_cgroup_hierarchy=1)".to_owned()),
        ),
        Ok(ctrls) => {
            let missing: Vec<&str> = REQUIRED
                .into_iter()
                .filter(|c| !ctrls.iter().any(|got| got == c))
                .collect();
            if missing.is_empty() {
                Finding::met(ID, format!("cgroups v2 controllers: {}", ctrls.join(" ")))
            } else {
                Finding::unmet(
                    ID,
                    format!("cgroups v2 lacks controllers: {}", missing.join(", ")),
                    "enable cpu, memory, and pids controllers in /sys/fs/cgroup/cgroup.subtree_control",
                )
            }
        }
        Err(e) => Finding::unknown(ID, "/sys/fs/cgroup/cgroup.controllers", &e),
    }
}

/// Whether the OCI container runtime (`crun` by default, or `--oci-runtime`)
/// is installed and runnable.
pub fn oci_runtime(sys: &dyn Sys, binary: &str) -> Finding {
    const ID: &str = "oci.runtime";
    match sys.run_program(binary, &["--version"], "") {
        Ok(out) => {
            let first = out.lines().next().unwrap_or(binary).trim();
            Finding::met(ID, first.to_owned())
        }
        Err(Error::NotFound(_)) => Finding::unmet(
            ID,
            format!("{binary} is not installed or not in PATH"),
            format!("install {binary} (or pass --oci-runtime <path>)"),
        ),
        Err(e) => Finding::unknown(ID, binary, &e),
    }
}

/// Whether `nft` (nftables) is installed and runnable.
pub fn nftables(sys: &dyn Sys) -> Finding {
    const ID: &str = "nftables";
    match sys.run_program("nft", &["--version"], "") {
        Ok(out) => {
            let first = out.lines().next().unwrap_or("nft").trim();
            Finding::met(ID, first.to_owned())
        }
        Err(Error::NotFound(_)) => Finding::unmet(
            ID,
            "nft is not installed or not in PATH",
            "install nftables (e.g. apt install nftables / dnf install nftables)",
        ),
        Err(e) => Finding::unknown(ID, "nft", &e),
    }
}

/// Whether the Linux host forwards IPv4 (`net.ipv4.ip_forward = 1`).
pub fn ip_forwarding(sys: &dyn Sys) -> Finding {
    const ID: &str = "forwarding";
    match sys.sysctl_get("net.ipv4.ip_forward") {
        Ok(v) if v == "1" => Finding::met(ID, "net.ipv4.ip_forward is 1"),
        Ok(v) => Finding::unmet(
            ID,
            format!("net.ipv4.ip_forward is {v}"),
            "run: sysctl -w net.ipv4.ip_forward=1 (and persist in /etc/sysctl.d/99-legion.conf)",
        ),
        Err(e) => Finding::unknown(ID, "net.ipv4.ip_forward", &e),
    }
}

/// Whether Linux `br_netfilter` is loaded and active for bridged pod traffic.
pub fn br_netfilter(sys: &dyn Sys) -> Finding {
    const ID: &str = "bridge.netfilter";
    match sys.sysctl_get("net.bridge.bridge-nf-call-iptables") {
        Ok(v) if v == "1" => Finding::met(ID, "net.bridge.bridge-nf-call-iptables is 1"),
        Ok(v) => Finding::unmet(
            ID,
            format!("net.bridge.bridge-nf-call-iptables is {v}"),
            "run: sysctl -w net.bridge.bridge-nf-call-iptables=1",
        ),
        Err(e)
            if e.to_string().contains("No such file")
                || e.to_string().contains("cannot stat")
                || unknown_oid(&e) =>
        {
            Finding::unmet(
                ID,
                "br_netfilter sysctls are absent",
                "run: modprobe br_netfilter (and add br_netfilter to /etc/modules-load.d/legion.conf)",
            )
        }
        Err(e) => Finding::unknown(ID, "net.bridge.bridge-nf-call-iptables", &e),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::FakeSys;

    #[test]
    fn a_module_that_can_be_loaded_is_usable_and_one_not_there_is_not() {
        let sys = FakeSys::new();
        assert_eq!(module(&sys, "br_netfilter").state, State::Met);
        assert_eq!(sys.kld_state("br_netfilter").unwrap(), KldState::Available);
        sys.kld_load("br_netfilter").unwrap();
        assert_eq!(sys.kld_state("br_netfilter").unwrap(), KldState::Loaded);
        sys.remove_module("nope");
        let f = module(&sys, "nope");
        assert_eq!(
            (f.id.as_str(), f.state),
            ("module.nope", State::Unsupported)
        );
    }

    #[test]
    fn a_root_dataset_is_there_or_not() {
        let sys = FakeSys::new();
        let f = zfs_root(&sys, "tank/t");
        assert_eq!(f.state, State::Unmet);
        assert_eq!(f.remedy.as_deref(), Some("zfs create -p tank/t"));
        sys.zfs_create("tank/t", &[]).unwrap();
        assert_eq!(zfs_root(&sys, "tank/t").state, State::Met);
    }

    #[test]
    fn findings_publish_as_plain_data() {
        let f = Finding::unmet("forwarding", "net.ipv4.ip_forward is 0", "set it");
        assert_eq!(
            serde_json::to_string(&f).unwrap(),
            r#"{"id":"forwarding","state":"unmet","detail":"net.ipv4.ip_forward is 0","remedy":"set it"}"#
        );
        let met = serde_json::to_string(&Finding::met("x", "y")).unwrap();
        assert_eq!(met, r#"{"id":"x","state":"met","detail":"y"}"#);
    }

    #[test]
    fn linux_host_checks() {
        let sys = FakeSys::new();
        assert_eq!(cgroups_v2(&sys).state, State::Met);
        sys.set_cgroup_controllers(&["cpu", "pids"]);
        let cg = cgroups_v2(&sys);
        assert_eq!(cg.state, State::Unmet);
        assert!(cg.detail.contains("memory"));
        sys.set_cgroup_controllers(&[]);
        assert_eq!(cgroups_v2(&sys).state, State::Unsupported);

        assert_eq!(oci_runtime(&sys, "crun").state, State::Met);
        assert_eq!(oci_runtime(&sys, "missing-rt").state, State::Unmet);
        assert_eq!(nftables(&sys).state, State::Met);

        assert_eq!(ip_forwarding(&sys).state, State::Met);
        sys.sysctl_set("net.ipv4.ip_forward", "0").unwrap();
        assert_eq!(ip_forwarding(&sys).state, State::Unmet);

        assert_eq!(br_netfilter(&sys).state, State::Met);
        sys.sysctl_set("net.bridge.bridge-nf-call-iptables", "0")
            .unwrap();
        assert_eq!(br_netfilter(&sys).state, State::Unmet);
        sys.remove_sysctl("net.bridge.bridge-nf-call-iptables");
        assert_eq!(br_netfilter(&sys).state, State::Unmet);
    }
}
