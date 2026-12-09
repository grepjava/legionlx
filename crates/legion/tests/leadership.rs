//! Leadership lost and handed on, through real daemons on three machines,
//! so ignored by default: this host is the manager n1 and the two VMs the
//! managers n2 and n3 (see `tests/cluster.rs` for the environment).
//!
//! The leader's daemon killed, nothing handed on: the others have no
//! leader for 20 to 40 s, as long as an agent answered by no leader waited
//! before it stopped its pods that must not run twice (`onPartition:
//! stop`). Its agent now asks the managers where leadership stands
//! (`Dispatcher.Standing`), and while a majority of them has heard from no
//! leader, none counts its node's silence, so the pod runs on (seen
//! 2026-12-03: a database's replica stopped on a node that never lost the
//! cluster, 2 s before a leader was elected).

mod common;

use std::time::{Duration, Instant};

use common::{Lab, PORT, Role, text, wait};

const IMAGE: &str = "docker.io/freebsd/freebsd-notoolchain:15.1";

/// A pod that must not run twice, on n2.
const GUARD: &str = r#"
apiVersion: legion/v1
kind: Service
metadata: { name: guard, namespace: default }
spec:
  replicas: 1
  placement: { constraints: ["node.name == n2"] }
  pod:
    onPartition: stop
    stopGracePeriod: 2s
    containers:
      - name: c
        image: IMAGE
        command: [/bin/sleep, "86400"]
"#;

/// The leader as the manager at `server` sees it, by node name.
fn leader(lab: &Lab, server: &str) -> Option<String> {
    let out = lab.legion_at(server, &lab.admin(), &["status"]);
    let said = text(&out.stdout);
    let id = said
        .lines()
        .find_map(|l| l.strip_prefix("leader:"))?
        .trim()
        .to_owned();
    let addr = said.lines().find_map(|l| {
        let mut w = l.split_whitespace();
        (w.next() == Some(id.as_str())).then(|| w.next().unwrap_or_default().to_owned())
    })?;
    let host = addr.rsplit_once(':').map_or(addr.as_str(), |(h, _)| h);
    if host == lab.host {
        return Some("n1".into());
    }
    let i = lab.vms.iter().position(|v| v.addr == host)?;
    Some(format!("n{}", i + 2))
}

/// The guard's running task as the manager at `server` lists it: its
/// name and jail.
fn guard(lab: &Lab, server: &str) -> Option<(String, u64)> {
    let out = lab.legion_at(
        server,
        &lab.admin(),
        &["list", "tasks", "-n", "default", "-o", "json"],
    );
    let tasks: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).ok()?;
    tasks
        .iter()
        .find(|t| t["spec"]["service"] == "guard" && t["status"]["state"] == "running")
        .map(|t| {
            (
                t["metadata"]["name"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                t["status"]["jid"].as_u64().unwrap_or_default(),
            )
        })
}

#[test]
#[ignore = "needs root, ZFS and two more FreeBSD machines; see tests/cluster.rs"]
fn a_pod_that_must_not_run_twice_outlives_its_leader_lost() {
    let mut lab = Lab::from_env();
    let step = |what: &str| eprintln!("--- {what}");
    let n2 = format!("{}:{PORT}", lab.vms[0].addr);
    let n3 = format!("{}:{PORT}", lab.vms[1].addr);

    step("three managers, n1 leading");
    lab.start_host(&[]);
    lab.ok(&["init"]);
    let token = lab.ok(&["join-token", "manager"]).trim().to_owned();
    for i in 0..2 {
        lab.join(i, &token, Role::Manager);
    }
    wait("three ready nodes", 120, || {
        ["n1", "n2", "n3"]
            .iter()
            .all(|n| lab.node_state(n) == "ready")
    });
    assert_eq!(leader(&lab, &lab.server()).as_deref(), Some("n1"));

    step("a pod that must not run twice, on n2");
    let file = lab.dir.join("guard.yaml");
    std::fs::write(&file, GUARD.replace("IMAGE", IMAGE)).unwrap();
    lab.ok(&["apply", "-f", file.to_str().unwrap()]);
    let deadline = Instant::now() + Duration::from_secs(600);
    while guard(&lab, &lab.server()).is_none() {
        if Instant::now() > deadline {
            for args in [
                &["list", "tasks", "-A"][..],
                &["list", "nodes"][..],
                &["get", "service", "guard", "-n", "default", "-o", "yaml"][..],
            ] {
                let out = lab.legion_at(&lab.server(), &lab.admin(), args);
                eprintln!(
                    "--- legion {args:?}\n{}{}",
                    text(&out.stdout),
                    text(&out.stderr)
                );
            }
            panic!("timed out waiting for the guard running");
        }
        std::thread::sleep(Duration::from_secs(2));
    }
    let (task, jid) = guard(&lab, &lab.server()).unwrap();
    let jailed = |lab: &Lab| {
        let out = lab.ssh(
            &lab.vms[0],
            &format!("crun --root /var/db/legion-lab/containers/crun state {jid} 2>/dev/null"),
        );
        out.status.success() && text(&out.stdout).contains("\"running\"")
    };
    assert!(jailed(&lab), "the guard's jail {jid} on n2");

    step("n1's daemon killed: no leader until n2 or n3 is elected");
    let killed = Instant::now();
    let mut child = lab.daemon.take().expect("the host's daemon");
    child.kill().unwrap();
    let _ = child.wait();
    let mut elected = None;
    // Past the 40 s an agent answered by no leader waited from its last
    // answer, and the 40 s a new leader waits from its election: the
    // guard runs on throughout, the same pod.
    while killed.elapsed() < Duration::from_secs(90) {
        assert!(
            jailed(&lab),
            "the guard stopped {} s after the leader was lost",
            killed.elapsed().as_secs()
        );
        if elected.is_none()
            && let Some(l) = leader(&lab, &n2).filter(|l| l != "n1")
        {
            elected = Some((l, killed.elapsed()));
        }
        std::thread::sleep(Duration::from_secs(1));
    }
    let (new, after) = elected.expect("n2 or n3 elected");
    eprintln!(
        "{new} elected {} ms after n1's daemon was killed",
        after.as_millis()
    );
    assert_eq!(
        guard(&lab, &n3),
        Some((task.clone(), jid)),
        "the same task runs, never replaced"
    );
    let said = text(
        &lab.ssh(
            &lab.vms[0],
            "grep -c 'stopping a pod that must not run twice' /var/log/legion-lab.log || true",
        )
        .stdout,
    );
    assert_eq!(said.trim(), "0", "n2's agent stopped nothing");
    let kept = text(
        &lab.ssh(&lab.vms[0], "grep -c 'a majority of the managers has heard from none' /var/log/legion-lab.log || true")
            .stdout,
    );
    eprintln!(
        "n2's agent kept its pod on the managers' word {} time(s)",
        kept.trim()
    );
    if after > Duration::from_secs(35) {
        assert_ne!(
            kept.trim(),
            "0",
            "no leader for {after:?}: n2's agent kept its pod on the managers' word"
        );
    }

    step("n1 back, a follower; nothing marked down");
    lab.restart_host(&[]);
    wait("n1 ready again", 180, || {
        let out = lab.legion_at(&n2, &lab.admin(), &["list", "nodes", "-o", "json"]);
        let nodes: Vec<serde_json::Value> = serde_json::from_slice(&out.stdout).unwrap_or_default();
        nodes
            .iter()
            .any(|n| n["metadata"]["name"] == "n1" && n["status"]["state"] == "ready")
    });
    assert_eq!(guard(&lab, &n2), Some((task, jid)), "the guard as it was");
}

/// A leader stopped as a service is (SIGTERM) hands leadership on first:
/// another leads before it is gone, and no agent waits on an election.
/// Restarted (`service legion restart`, which leaves a file saying so in
/// its data directory), it keeps leadership instead, back within its
/// lease.
#[test]
#[ignore = "needs root, ZFS and two more FreeBSD machines; see tests/cluster.rs"]
fn a_leader_stopping_hands_leadership_on_and_one_restarting_keeps_it() {
    let mut lab = Lab::from_env();
    let step = |what: &str| eprintln!("--- {what}");
    let n2 = format!("{}:{PORT}", lab.vms[0].addr);

    step("three managers, n1 leading");
    lab.start_host(&[]);
    lab.ok(&["init"]);
    let token = lab.ok(&["join-token", "manager"]).trim().to_owned();
    for i in 0..2 {
        lab.join(i, &token, Role::Manager);
    }
    wait("three ready nodes", 120, || {
        ["n1", "n2", "n3"]
            .iter()
            .all(|n| lab.node_state(n) == "ready")
    });
    assert_eq!(leader(&lab, &lab.server()).as_deref(), Some("n1"));

    step("n1 restarted: it keeps leadership");
    std::fs::write(lab.dir.join("data/restarting"), "").unwrap();
    let from = Instant::now();
    lab.restart_host(&[]);
    wait("a leader", 60, || leader(&lab, &n2).is_some());
    assert_eq!(
        leader(&lab, &n2).as_deref(),
        Some("n1"),
        "n1 still leads, {} ms after its restart began",
        from.elapsed().as_millis()
    );
    assert!(
        !lab.dir.join("data/restarting").exists(),
        "the restart's file taken"
    );

    step("n1 stopped: n2 or n3 leads before it is gone");
    let mut child = lab.daemon.take().expect("the host's daemon");
    let from = Instant::now();
    let _ = std::process::Command::new("kill")
        .args(["-TERM", &child.id().to_string()])
        .status();
    let deadline = Instant::now() + Duration::from_secs(90);
    while child.try_wait().unwrap().is_none() {
        assert!(Instant::now() < deadline, "n1's daemon stops");
        std::thread::sleep(Duration::from_millis(200));
    }
    let stopped = from.elapsed();
    let now = leader(&lab, &n2);
    eprintln!("n1 stopped in {} ms; {now:?} leads", stopped.as_millis());
    assert!(
        now.as_deref().is_some_and(|l| l != "n1"),
        "another manager leads as soon as n1 is gone: {now:?}"
    );
    let log = std::fs::read_to_string(lab.dir.join("daemon.log")).unwrap();
    assert!(
        log.contains("handed leadership on; stopping"),
        "n1 said it handed leadership on"
    );

    step("n1 back");
    lab.restart_host(&[]);
    wait("n1 ready again", 180, || lab.node_state("n1") == "ready");
}
