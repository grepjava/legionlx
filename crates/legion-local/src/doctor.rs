//! `legion local doctor`: checks Linux host prerequisites for local builds,
//! containers, bridge networking, and cgroups v2 resource limits.

use legion_sys::Sys;
use legion_sys::check::{self, Finding, State};
use serde::Serialize;

/// What a host may or may not be fit for.
#[derive(clap::ValueEnum, Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Operation {
    /// Builds with `RUN` steps
    Build,
    /// `legion local run` on the host's network
    Run,
    /// `--vnet`, `--network bridge` and published ports
    Vnet,
    /// `-m`, `--cpus` and `--pids-limit`
    Limits,
    /// `-v` and `RUN --mount`
    Mounts,
}

impl Operation {
    pub const ALL: [Operation; 5] = [
        Operation::Build,
        Operation::Run,
        Operation::Vnet,
        Operation::Limits,
        Operation::Mounts,
    ];
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum Status {
    Ready,
    /// A check it needs could not be read: not known to work.
    Unknown,
    Blocked,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Entry {
    #[serde(flatten)]
    pub finding: Finding,
    /// What cannot work unless this is met. Empty for optional/auto-enabled settings.
    pub required_for: Vec<Operation>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OperationStatus {
    pub name: Operation,
    pub status: Status,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Report {
    pub operations: Vec<OperationStatus>,
    pub checks: Vec<Entry>,
}

impl Report {
    /// Whether all requested operations are ready.
    pub fn passed(&self) -> bool {
        self.operations.iter().all(|o| o.status == Status::Ready)
    }
}

/// Host parameters beyond `Sys`.
pub struct Host<'a> {
    pub root: bool,
    /// The ZFS root in use, or `None` for directory storage.
    pub zfs_root: Option<&'a str>,
    /// OCI runtime binary name/path (default `"crun"`).
    pub oci_runtime: &'a str,
    /// Whether the pod subnet is available.
    pub subnet: Result<(), String>,
}

fn finding(id: &str, state: State, detail: String, remedy: Option<String>) -> Finding {
    Finding {
        id: id.to_owned(),
        state,
        detail,
        remedy,
    }
}

fn root(yes: bool) -> Finding {
    if yes {
        finding("root", State::Met, "running as root".to_owned(), None)
    } else {
        finding(
            "root",
            State::Unmet,
            "not running as root".to_owned(),
            Some("run it with sudo".to_owned()),
        )
    }
}

fn subnet(result: &Result<(), String>) -> Finding {
    match result {
        Ok(()) => finding(
            "subnet",
            State::Met,
            "no other network has the pod addresses".to_owned(),
            None,
        ),
        Err(e) => finding(
            "subnet",
            State::Unmet,
            e.clone(),
            Some(
                "remove that network, choose another with --pod-subnet, or use --network none"
                    .to_owned(),
            ),
        ),
    }
}

/// Runs the Linux checks `operations` need.
pub fn examine(sys: &dyn Sys, host: &Host, operations: &[Operation]) -> Report {
    use Operation::*;
    let mut checks: Vec<Entry> = Vec::new();
    let mut add = |needed_by: &[Operation], run: &mut dyn FnMut() -> Finding| {
        let required_for: Vec<_> = needed_by
            .iter()
            .copied()
            .filter(|o| operations.contains(o))
            .collect();
        if !required_for.is_empty() {
            checks.push(Entry {
                finding: run(),
                required_for,
            });
        }
    };

    add(&Operation::ALL, &mut || root(host.root));
    add(&[Build, Run], &mut || {
        check::oci_runtime(sys, host.oci_runtime)
    });
    if let Some(dataset) = host.zfs_root {
        let pool = dataset.split('/').next().unwrap_or(dataset);
        add(&Operation::ALL, &mut || check::zfs_root(sys, pool));
    }
    add(&[Limits], &mut || check::cgroups_v2(sys));
    for name in ["bridge", "veth"] {
        add(&[Vnet], &mut || check::module(sys, name));
    }
    add(&[Vnet], &mut || check::nftables(sys));
    add(&[Vnet], &mut || subnet(&host.subnet));

    if operations.contains(&Vnet) {
        checks.push(Entry {
            finding: check::ip_forwarding(sys),
            required_for: Vec::new(),
        });
    }

    let status = |operation: Operation| {
        let states = || {
            checks
                .iter()
                .filter(|c| c.required_for.contains(&operation))
                .map(|c| c.finding.state)
        };
        if states().any(|s| matches!(s, State::Unmet | State::Unsupported)) {
            Status::Blocked
        } else if states().any(|s| s == State::Unknown) {
            Status::Unknown
        } else {
            Status::Ready
        }
    };
    let operations = operations
        .iter()
        .map(|&name| OperationStatus {
            name,
            status: status(name),
        })
        .collect();
    Report { operations, checks }
}

fn operation_name(operation: Operation) -> &'static str {
    match operation {
        Operation::Build => "build",
        Operation::Run => "run",
        Operation::Vnet => "vnet",
        Operation::Limits => "limits",
        Operation::Mounts => "mounts",
    }
}

/// The report as `legion local doctor` prints it.
pub fn text(report: &Report) -> String {
    let mut out = String::new();
    for o in &report.operations {
        let status = match o.status {
            Status::Ready => "ready",
            Status::Unknown => "unknown",
            Status::Blocked => "blocked",
        };
        out.push_str(&format!("{:<8}{status}\n", operation_name(o.name)));
    }
    out.push('\n');
    for c in &report.checks {
        let f = &c.finding;
        let label = check::label(f.state, !c.required_for.is_empty());
        let remedy = match f.state {
            State::Met => "",
            _ => f.remedy.as_deref().unwrap_or(""),
        };
        out.push_str(&check::line(label, &f.id, &f.detail, remedy));
        if f.state != State::Met {
            let needed: Vec<_> = c.required_for.iter().map(|&o| operation_name(o)).collect();
            out.push_str(&format!(
                "{:32}{}\n",
                "",
                if needed.is_empty() {
                    "optional: Legion sees to it when it can".to_owned()
                } else {
                    format!("needed for: {}", needed.join(", "))
                }
            ));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use Operation::*;
    use legion_sys::FakeSys;

    fn host() -> Host<'static> {
        Host {
            root: true,
            zfs_root: None,
            oci_runtime: "crun",
            subnet: Ok(()),
        }
    }

    fn fit() -> FakeSys {
        FakeSys::new()
    }

    fn status(report: &Report, operation: Operation) -> Status {
        report
            .operations
            .iter()
            .find(|o| o.name == operation)
            .unwrap()
            .status
    }

    fn ids(report: &Report) -> Vec<&str> {
        report
            .checks
            .iter()
            .map(|c| c.finding.id.as_str())
            .collect()
    }

    #[test]
    fn each_check_comes_once() {
        let report = examine(&fit(), &host(), &Operation::ALL);
        let mut seen = ids(&report);
        let all = seen.len();
        seen.sort();
        seen.dedup();
        assert_eq!(seen.len(), all, "{seen:?}");
    }

    #[test]
    fn missing_oci_runtime_blocks_build_and_run_only() {
        let h = Host {
            oci_runtime: "definitely-nonexistent-oci-runtime-binary",
            ..host()
        };
        let report = examine(&fit(), &h, &[Build, Run, Vnet]);
        assert_eq!(status(&report, Build), Status::Blocked);
        assert_eq!(status(&report, Run), Status::Blocked);
        assert_eq!(status(&report, Vnet), Status::Ready);
    }

    #[test]
    fn forwarding_off_blocks_nothing_as_run_enables_it() {
        let sys = fit();
        sys.sysctl_set("net.ipv4.ip_forward", "0").unwrap();
        let report = examine(&sys, &host(), &[Vnet]);
        assert_eq!(status(&report, Vnet), Status::Ready);
        assert!(text(&report).contains("optional"));
    }

    #[test]
    fn zfs_pool_check_only_runs_when_zfs_root_is_set() {
        let sys = fit();
        sys.zfs_create("tank", &[]).unwrap();
        let on = |zfs_root| Host { zfs_root, ..host() };
        let report = examine(&sys, &on(Some("tank/legion-local")), &[Mounts]);
        assert_eq!(status(&report, Mounts), Status::Ready, "{}", text(&report));
        let report = examine(&sys, &on(Some("gone/legion-local")), &[Mounts]);
        assert_eq!(status(&report, Mounts), Status::Blocked);
        assert!(!ids(&examine(&sys, &host(), &[Mounts])).contains(&"zfs.root"));
    }

    #[test]
    fn missing_module_blocks_vnet_only() {
        let sys = fit();
        sys.remove_module("veth");
        let report = examine(&sys, &host(), &[Vnet, Mounts]);
        assert_eq!(status(&report, Vnet), Status::Blocked);
        assert_eq!(status(&report, Mounts), Status::Ready);
    }

    #[test]
    fn subnet_conflict_blocks_vnet_only() {
        let h = Host {
            subnet: Err("routed to eth0".to_owned()),
            ..host()
        };
        let report = examine(&fit(), &h, &[Vnet, Mounts]);
        assert_eq!(status(&report, Vnet), Status::Blocked);
        assert_eq!(status(&report, Mounts), Status::Ready);
    }
}
