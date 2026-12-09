//! `legion doctor`: whether this Linux host can run Legion, and how to fix it.
//! What it checks is shared with `legion local` in [`legion_sys::check`]; what those
//! findings mean for a node is in [`legion_agent::doctor`]; how they are
//! said is here. It changes nothing on the host.

use anyhow::Result;
#[cfg(test)]
use legion_agent::doctor::ready;
use legion_agent::doctor::{Entry, Need, examine_with, verdict};
use legion_sys::Sys;
use legion_sys::check::{self, State, line};

fn text(found: &[Entry]) -> String {
    let mut out = String::new();
    for e in found {
        let f = &e.finding;
        out += &line(
            label(f.state, e.need),
            &f.id,
            &f.detail,
            f.remedy.as_deref().unwrap_or(""),
        );
    }
    out
}

fn label(state: State, need: Need) -> &'static str {
    check::label(state, need == Need::Required)
}

/// `legion diagnose`: each node's findings, as `legion doctor` says them
/// on the node itself.
pub fn diagnosis(nodes: &[legion_proto::v1::NodeDiagnosis]) -> String {
    let mut out = String::new();
    for n in nodes {
        let verdict = if !n.error.is_empty() {
            n.error.as_str()
        } else if n.ready {
            "ready"
        } else {
            "NOT READY"
        };
        out += &format!("{}: {verdict}\n", n.node);
        for f in &n.findings {
            // Labelled as `text` labels them, from the words the agent sent.
            let word = |w: &str| serde_json::Value::String(w.to_owned());
            let state = serde_json::from_value(word(&f.state));
            let need = serde_json::from_value(word(&f.need));
            let label = match (state, need) {
                (Ok(state), Ok(need)) => label(state, need),
                _ => "?",
            };
            out += "  ";
            out += &line(label, &f.id, &f.detail, &f.remedy).replace('\n', "\n  ");
            out.truncate(out.trim_end_matches(' ').len());
        }
    }
    out
}

pub fn run(sys: &dyn Sys, zfs_root: Option<&str>, oci_runtime: &str, json: bool) -> Result<()> {
    let found = examine_with(sys, zfs_root, oci_runtime);
    if json {
        println!("{}", serde_json::to_string_pretty(&found)?);
    } else {
        print!("{}", text(&found));
    }
    match verdict(&found) {
        Some(why) => anyhow::bail!(why),
        None => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use legion_agent::doctor::examine;
    use legion_sys::FakeSys;

    use super::*;

    /// A Linux host with everything Legion wants.
    fn good() -> FakeSys {
        let sys = FakeSys::new();
        for (name, value) in [
            ("net.ipv4.ip_forward", "1"),
            ("net.bridge.bridge-nf-call-iptables", "1"),
        ] {
            sys.sysctl_set(name, value).unwrap();
        }
        sys.zfs_create("tank/legion", &[]).unwrap();
        sys
    }

    fn state(found: &[Entry], id: &str) -> State {
        found
            .iter()
            .find(|e| e.finding.id == id)
            .unwrap()
            .finding
            .state
    }

    #[test]
    fn each_nodes_findings_are_said_as_on_the_node() {
        use legion_proto::v1::{DoctorFinding, NodeDiagnosis};
        let f = |id: &str, state: &str, need: &str, remedy: &str| DoctorFinding {
            id: id.into(),
            state: state.into(),
            need: need.into(),
            detail: format!("{id} detail"),
            remedy: remedy.into(),
        };
        let nodes = [
            NodeDiagnosis {
                node: "n1".into(),
                ready: false,
                findings: vec![
                    f(
                        "module.nf_tables",
                        "unmet",
                        "required",
                        "modprobe nf_tables",
                    ),
                    f("cgroups.v2", "unmet", "advised", ""),
                    f("zfs.root", "met", "required", ""),
                ],
                ..Default::default()
            },
            NodeDiagnosis {
                node: "n2".into(),
                error: "not asked: the node is down".into(),
                ..Default::default()
            },
        ];
        let text = diagnosis(&nodes);
        assert!(text.starts_with("n1: NOT READY\n"), "{text}");
        assert!(text.contains("  FAIL        module.nf_tables"), "{text}");
        assert!(text.contains("fix: modprobe nf_tables"), "{text}");
        assert!(text.contains("  warn        cgroups.v2"), "{text}");
        assert!(text.contains("  ok          zfs.root"), "{text}");
        assert!(text.contains("n2: not asked: the node is down"), "{text}");
        assert!(!text.contains("  \n"), "no blank indented lines: {text:?}");
    }

    #[test]
    fn a_good_host_is_ready() {
        let found = examine(&good(), Some("tank/legion"));
        assert!(ready(&found), "{}", text(&found));
        assert_eq!(verdict(&found), None);
        assert!(found.iter().all(|e| e.finding.state == State::Met));
    }

    #[test]
    fn each_requirement_fails_alone() {
        type Break = fn(&FakeSys);
        let cases: [(&str, Break); 7] = [
            ("module.bridge", |s| s.remove_module("bridge")),
            ("module.veth", |s| s.remove_module("veth")),
            ("module.wireguard", |s| s.remove_module("wireguard")),
            ("module.nf_tables", |s| s.remove_module("nf_tables")),
            ("oci.runtime", |s| s.set_program_output("crun", None)),
            ("nftables", |s| s.set_program_output("nft", None)),
            ("zfs.root", |s| s.zfs_destroy("tank/legion", true).unwrap()),
        ];
        for (id, break_it) in cases {
            let sys = good();
            break_it(&sys);
            let found = examine(&sys, Some("tank/legion"));
            assert!(!ready(&found), "{id}: {}", text(&found));
            assert_ne!(state(&found, id), State::Met, "{id}");
            let bad = found
                .iter()
                .filter(|e| e.need == Need::Required && e.finding.state != State::Met)
                .count();
            assert_eq!(bad, 1, "{id}: {}", text(&found));
            assert!(text(&found).contains("FAIL"), "{id}");
            assert_eq!(
                verdict(&found),
                Some("this host lacks what Legion requires")
            );
        }
    }

    #[test]
    fn what_legion_copes_with_only_warns() {
        let sys = good();
        sys.set_cgroup_controllers(&["cpu"]);
        sys.sysctl_set("net.ipv4.ip_forward", "0").unwrap();
        sys.sysctl_set("net.bridge.bridge-nf-call-iptables", "0")
            .unwrap();
        let found = examine(&sys, Some("tank/legion"));
        assert!(ready(&found), "{}", text(&found));
        let out = text(&found);
        assert_eq!(out.matches("warn").count(), 3, "{out}");
        assert!(out.contains("cgroups.v2"), "{out}");
    }

    #[test]
    fn no_zfs_root_is_not_checked() {
        let found = examine(&good(), None);
        assert!(found.iter().all(|e| e.finding.id != "zfs.root"));
    }

    #[test]
    fn it_changes_nothing() {
        let sys = good();
        sys.sysctl_set("net.ipv4.ip_forward", "0").unwrap();
        let _ = examine(&sys, Some("tank/legion"));
        assert_eq!(sys.sysctl_get("net.ipv4.ip_forward").unwrap(), "0");
        assert!(sys.modules().is_empty());
    }

    #[test]
    fn json_carries_the_stable_fields() {
        let found = examine(&good(), None);
        let v = serde_json::to_value(&found).unwrap();
        assert_eq!(v[0]["id"], "module.bridge");
        assert_eq!(v[0]["need"], "required");
        assert_eq!(v[0]["state"], "met");
    }
}
