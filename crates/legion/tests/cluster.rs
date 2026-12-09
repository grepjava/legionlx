//! The phase 2 exit test (PHASE.md): a compose app deploys on three nodes,
//! updates with zero downtime, and survives losing any one node. It drives
//! real daemons, so it is ignored by default and run by hand on a FreeBSD
//! host as root: this host is node n1, and two machines reachable over ssh
//! are n2 and n3 (each gets a throwaway ZFS pool). The test copies its own
//! `legion` to them. All three are managers.
//!
//! ```sh
//! sudo LEGION_CLUSTER_LAB=/var/tmp/lcluster \
//!     LEGION_CLUSTER_HOST=192.168.253.254 \
//!     LEGION_CLUSTER_VMS="lvm2=192.168.253.2 lvm3=192.168.253.3" \
//!     LEGION_CLUSTER_KEY=/var/tmp/lvm/id_lab \
//!     target/debug/deps/cluster-<hash> --ignored --nocapture
//! ```
//!
//! Each of `LEGION_CLUSTER_VMS` is `name=[user@]addr`, logging in as root
//! unless a user is given, who must have sudo. Losing a node stops the
//! second at once: with `LEGION_CLUSTER_LOSE=reboot` it restarts without
//! syncing, and comes back with no daemon for the tests after this one;
//! otherwise it must be a bhyve guest of this host called `name`, which
//! `bhyvectl --destroy` powers off and leaves off.
//!
//! The app is `tests/cluster/compose.yaml`: web (three replicas, published
//! on port 30080) asks api (three replicas) for its name through api's
//! VIP. The lab directory is wiped first; remove it afterwards with
//! `rm -rf`.

mod common;

use std::collections::BTreeSet;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::{Lab, Role, Vm, text, wait};

const PUBLISHED: u16 = 30080;

impl Lab {
    /// [`get`] of `addr`, sent from a VM.
    fn get_from(&self, vm: &Vm, addr: &str) -> Result<String, String> {
        self.http_get_from(vm, addr, PUBLISHED)
    }

    fn deploy(&self, version: &str) {
        let compose = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/cluster/compose.yaml");
        let out = self.legion(
            &["stack", "deploy", "shop", "-c", compose.to_str().unwrap()],
            &[("WEB_VERSION", version)],
        );
        assert!(out.status.success(), "deploy: {}", text(&out.stderr));
    }

    /// Both services have all their tasks ready and none mid-update.
    fn app_ready(&self) -> bool {
        let services = self.list("services", "shop");
        services.len() == 2
            && services.iter().all(|s| {
                let st = &s["status"];
                st["desired"] == 3
                    && st["ready"] == 3
                    && st["running"] == 3
                    && st["observedGeneration"] == s["metadata"]["generation"]
                    && st["update"]["state"]
                        .as_str()
                        .is_none_or(|u| u == "completed")
            })
    }
}

/// One HTTP/1.0 GET of `/` on a node's published port: the body of a 200.
fn get(addr: &str) -> Result<String, String> {
    common::http_get(addr, PUBLISHED)
}

/// When each request was answered, the node asked, and the body or error.
type Results = Vec<(Instant, String, Result<String, String>)>;

/// Requests sent round-robin to some nodes' published port until stopped.
struct Load {
    stop: Arc<AtomicBool>,
    results: Arc<Mutex<Results>>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Load {
    fn start(addrs: Vec<String>) -> Load {
        let stop = Arc::new(AtomicBool::new(false));
        let results = Arc::new(Mutex::new(Vec::new()));
        let thread = {
            let (stop, results) = (stop.clone(), results.clone());
            std::thread::spawn(move || {
                for addr in addrs.iter().cycle() {
                    if stop.load(Ordering::Relaxed) {
                        return;
                    }
                    let r = get(addr);
                    results
                        .lock()
                        .unwrap()
                        .push((Instant::now(), addr.clone(), r));
                    std::thread::sleep(Duration::from_millis(50));
                }
            })
        };
        Load {
            stop,
            results,
            thread: Some(thread),
        }
    }

    fn finish(mut self) -> Results {
        self.stop.store(true, Ordering::Relaxed);
        self.thread.take().unwrap().join().unwrap();
        std::mem::take(&mut *self.results.lock().unwrap())
    }
}

#[test]
#[ignore = "needs root, bhyve guests and ZFS on Linux; see the module docs"]
fn app_updates_and_survives_losing_a_node() {
    let mut lab = Lab::from_env();
    let step = |what: &str| eprintln!("--- {what}");

    step("three managers");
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

    step("deploy");
    lab.deploy("1");
    wait("the app", 600, || lab.app_ready());
    assert_eq!(
        lab.placed("shop", "web"),
        ["n1", "n2", "n3"],
        "spread over the nodes"
    );
    assert_eq!(
        lab.placed("shop", "api"),
        ["n1", "n2", "n3"],
        "spread over the nodes"
    );
    // Every node answers on the published port, whichever task serves it,
    // and web reaches api across the mesh. This host cannot reach its own
    // published ports (DESIGN.md §5.4), so a VM asks it; the load goes to
    // the VMs.
    let addrs: Vec<String> = lab.vms.iter().map(|v| v.addr.clone()).collect();
    let mut webs = BTreeSet::new();
    let mut apis = BTreeSet::new();
    let mut sent = 0u64;
    for _ in 0..10 {
        let host = lab.get_from(&lab.vms[1], &lab.host);
        let bodies = addrs.iter().map(|a| (a, get(a)));
        for (a, body) in std::iter::once((&lab.host, host)).chain(bodies) {
            let body = body.unwrap_or_else(|e| panic!("{a}: {e}"));
            let words: Vec<&str> = body.split_whitespace().collect();
            assert_eq!(&words[..2], ["web", "1"], "{body}");
            webs.insert(words[2].to_owned());
            apis.insert(words[4].to_owned());
            sent += 1;
        }
    }
    eprintln!("web tasks answering: {webs:?}; api tasks: {apis:?}");
    assert_eq!(webs.len(), 3, "every web task serves: {webs:?}");
    assert_eq!(apis.len(), 3, "every api task serves: {apis:?}");

    step("the connections the nodes saw");
    // The requests just sent: each came in on a published port, some
    // answered on another node than the one asked (NATed onto the mesh, so
    // seen by two nodes), and each had web ask api through api's VIP, most
    // of them across the mesh (seen by both nodes too). Each counts once.
    // pf keeps a closed connection's state about 90 s, so a few may have
    // gone by now; more than were sent would be one counted twice.
    let table = lab.ok(&["connections", "-n", "shop"]);
    eprintln!("{table}");
    let rows: Vec<Vec<&str>> = table
        .lines()
        .skip(1)
        .map(|l| l.split_whitespace().collect())
        .collect();
    let counted = |to: &str, port: &str, via: &str, from: Option<&str>| -> u64 {
        rows.iter()
            .filter(|r| r.len() == 6 && r[1] == to && r[2] == port && r[3] == via)
            .filter(|r| from.is_none_or(|f| r[0] == f))
            .map(|r| r[4].parse::<u64>().unwrap())
            .sum()
    };
    let published = counted("web", "8080/tcp", "published", None);
    let asked = counted("api", "7000/tcp", "service", Some("web"));
    let expected = sent.saturating_sub(5)..=sent;
    assert!(
        expected.contains(&published),
        "web through its published port: {published} of {sent}"
    );
    assert!(
        expected.contains(&asked),
        "web to api through its VIP: {asked} of {sent}"
    );

    step("update with zero downtime");
    let load = Load::start(addrs.clone());
    std::thread::sleep(Duration::from_secs(2));
    lab.deploy("2");
    wait("the update", 300, || {
        lab.list("services", "shop").iter().any(|s| {
            s["metadata"]["name"] == "web" && s["status"]["update"]["state"] == "completed"
        }) && lab.app_ready()
    });
    std::thread::sleep(Duration::from_secs(2));
    let results = load.finish();
    let failures: Vec<_> = results.iter().filter(|r| r.2.is_err()).collect();
    let versions: BTreeSet<&str> = results
        .iter()
        .filter_map(|r| r.2.as_ref().ok())
        .filter_map(|b| b.split_whitespace().nth(1))
        .collect();
    eprintln!(
        "{} requests during the update, {} failed: {:?}",
        results.len(),
        failures.len(),
        failures.iter().take(5).collect::<Vec<_>>()
    );
    if !failures.is_empty() {
        lab.daemon_logs(&["WARN", "ERROR", "shop/web", "shop/api", "endpoint"], 60);
    }
    assert!(failures.is_empty(), "requests failed during the update");
    assert_eq!(versions, BTreeSet::from(["1", "2"]));
    for a in &addrs {
        assert!(get(a).unwrap().starts_with("web 2 "));
    }
    let host = lab.get_from(&lab.vms[1], &lab.host);
    assert!(host.unwrap().starts_with("web 2 "));

    step("lose a node");
    let lost = &lab.vms[1];
    let survivors: Vec<String> = addrs.iter().filter(|a| **a != lost.addr).cloned().collect();
    let load = Load::start(survivors.clone());
    std::thread::sleep(Duration::from_secs(2));
    let gone = Instant::now();
    if std::env::var("LEGION_CLUSTER_LOSE").as_deref() == Ok("reboot") {
        // The connection goes with the machine, so its status says nothing.
        lab.ssh(lost, "reboot -q");
    } else {
        let out = Command::new("bhyvectl")
            .args(["--destroy", &format!("--vm={}", lost.name)])
            .output()
            .unwrap();
        assert!(out.status.success(), "{}", text(&out.stderr));
    }
    wait("n3 down", 120, || lab.node_state("n3") == "down");
    let back = || {
        lab.app_ready()
            && !lab.placed("shop", "web").contains(&"n3".to_owned())
            && !lab.placed("shop", "api").contains(&"n3".to_owned())
    };
    let deadline = Instant::now() + Duration::from_secs(300);
    while !back() {
        if Instant::now() >= deadline {
            // What the cluster says, to tell why: the nodes, the services'
            // counts, the tasks and Raft, and what the daemons logged.
            for args in [
                &["list", "nodes"][..],
                &["list", "services", "-n", "shop"],
                &["list", "tasks", "-n", "shop"],
                &["status"],
                &["alerts"],
            ] {
                let out = lab.legion(args, &[]);
                eprintln!(
                    "=== legion {}\n{}{}",
                    args.join(" "),
                    text(&out.stdout),
                    text(&out.stderr)
                );
            }
            lab.daemon_logs(
                &[
                    "WARN",
                    "ERROR",
                    "readiness",
                    "pf",
                    "probe",
                    "majority",
                    "down",
                ],
                80,
            );
            for t in lab.list("tasks", "shop") {
                if t["spec"]["service"] == "api" {
                    eprintln!(
                        "=== {} on {}: {}",
                        t["metadata"]["name"], t["spec"]["node"], t["status"]
                    );
                }
            }
            panic!("timed out waiting for the app back on n1 and n2");
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    let recovered = Instant::now();
    std::thread::sleep(Duration::from_secs(10));
    let results = load.finish();
    let failed: Vec<_> = results.iter().filter(|r| r.2.is_err()).collect();
    let last_failure = failed.last().map(|r| r.0.duration_since(gone));
    eprintln!(
        "{} requests while losing n3, {} failed, the last {:?} after it went; back after {:?}",
        results.len(),
        failed.len(),
        last_failure,
        recovered.duration_since(gone),
    );
    assert!(
        results
            .iter()
            .filter(|r| r.0 > recovered)
            .all(|r| r.2.is_ok()),
        "requests fail after recovery"
    );
    // The two managers left still write.
    lab.deploy("3");
    wait("an update on two nodes", 300, || {
        lab.app_ready()
            && survivors
                .iter()
                .all(|a| get(a).is_ok_and(|b| b.starts_with("web 3 ")))
    });
    step("done");
}

/// The protocol `node`'s agent says it speaks: 1 from a build before the
/// handshake. It tells the previous release from this build where their
/// versions are the same, as they are until the next release is cut.
fn speaks(lab: &Lab, node: &str) -> u64 {
    lab.list("nodes", "")
        .iter()
        .find(|n| n["metadata"]["name"] == node)
        .and_then(|n| n["status"]["protocol"]["speaks"].as_u64())
        .unwrap_or(1)
}

/// The managers' protocol floor, as the manager at `server` reads it: 1
/// from a build before the handshake.
fn floor_at(lab: &Lab, server: &str) -> u64 {
    let out = Command::new(common::LEGION)
        .args(["--server", server, "--identity"])
        .arg(lab.admin())
        .arg("status")
        .output()
        .unwrap();
    text(&out.stdout)
        .lines()
        .find_map(|l| l.split_once("the managers' floor: "))
        .and_then(|(_, f)| f.trim_end_matches(')').parse().ok())
        .unwrap_or(1)
}

/// The app's running pods on `node`: each task's name, jail and address.
/// A restarted daemon adopts them, and they stay the same; replaced, they
/// don't, though the app may well answer throughout.
fn pods_on(lab: &Lab, node: &str) -> BTreeSet<(String, u64, String)> {
    lab.list("tasks", "shop")
        .iter()
        .filter(|t| {
            t["spec"]["node"] == node
                && t["spec"]["desiredState"] == "running"
                && t["status"]["state"] == "running"
        })
        .map(|t| {
            (
                t["metadata"]["name"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                t["status"]["jid"].as_u64().unwrap_or_default(),
                t["status"]["ip"].as_str().unwrap_or_default().to_owned(),
            )
        })
        .collect()
}

/// The pods `name` ran before its restart, as [`pods_on`] gave them, are
/// the ones it runs now.
fn kept(lab: &Lab, name: &str, before: &BTreeSet<(String, u64, String)>) {
    assert!(!before.is_empty(), "{name} runs some of the app");
    assert_eq!(
        &pods_on(lab, name),
        before,
        "{name}'s pods adopted, not replaced"
    );
}

/// The upgrade drill (PLAN.md, phase 6): three managers on the previous
/// release (`LEGION_PREVIOUS`, its `legion`) run the app, and each node in
/// turn is restarted on this build, as an operator upgrades. Each node's
/// pods are adopted by the new daemon, not replaced. The managers' floor
/// stays where the previous release left it until the last manager is
/// upgraded, then rises. A node's pods may fail to look names up while
/// that node restarts, and only then, if the previous release's node
/// resolver lives in its daemon; restarted again on this build, whose
/// resolver outlives the daemon, the app answers throughout, and the pods
/// are adopted again. Then the upgraded cluster updates the app.
#[test]
#[ignore = "needs root, the lab's VMs and ZFS on Linux; see the module docs"]
fn the_cluster_upgrades_one_node_at_a_time() {
    let previous = std::env::var("LEGION_PREVIOUS").expect("set LEGION_PREVIOUS");
    assert!(Path::new(&previous).is_file(), "{previous} is no file");
    let mut lab = Lab::from_env();
    lab.binary = previous;
    let step = |what: &str| eprintln!("--- {what}");

    step("three managers on the previous release");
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
    let this = legion_api::protocol::SPEAKS as u64;
    for n in ["n1", "n2", "n3"] {
        assert!(speaks(&lab, n) < this, "{n} runs the previous release");
    }
    lab.deploy("1");
    wait("the app", 600, || lab.app_ready());
    let old = floor_at(&lab, &lab.server());
    assert!(
        old < this,
        "the previous release's floor {old}, this build's {this}"
    );

    step("upgrade n3, then n2, then n1");
    let addrs: Vec<String> = lab.vms.iter().map(|v| v.addr.clone()).collect();
    let load = Load::start(addrs.clone());
    std::thread::sleep(Duration::from_secs(2));
    lab.binary = common::LEGION.to_owned();
    // Each node's restart, from its daemon's stop to its being ready.
    let mut restarts = Vec::new();
    for i in [1, 0] {
        let name = format!("n{}", i + 2);
        let before = pods_on(&lab, &name);
        let from = Instant::now();
        lab.restart_vm(i, Role::Manager);
        wait(&format!("{name} on this build"), 120, || {
            lab.node_state(&name) == "ready" && speaks(&lab, &name) == this
        });
        restarts.push((from, Instant::now()));
        wait("the app", 300, || lab.app_ready());
        kept(&lab, &name, &before);
        let at = format!("{}:{}", lab.vms[i].addr, common::PORT);
        std::thread::sleep(Duration::from_secs(5));
        assert_eq!(floor_at(&lab, &at), old, "the floor with n1 not upgraded");
    }
    let before = pods_on(&lab, "n1");
    let from = Instant::now();
    lab.restart_host(&[]);
    wait("n1 on this build", 120, || {
        lab.node_state("n1") == "ready" && speaks(&lab, "n1") == this
    });
    restarts.push((from, Instant::now()));
    wait("the floor raised", 60, || {
        floor_at(&lab, &lab.server()) == this
    });
    wait("the app", 300, || lab.app_ready());
    kept(&lab, "n1", &before);
    std::thread::sleep(Duration::from_secs(2));
    let results = load.finish();
    let failures: Vec<_> = results.iter().filter(|r| r.2.is_err()).collect();
    eprintln!(
        "{} requests during the upgrade, {} failed: {:?}",
        results.len(),
        failures.len(),
        failures.iter().take(5).collect::<Vec<_>>()
    );
    // A request is sent up to 11 s before its answer is recorded.
    let slack = Duration::from_secs(15);
    let outside: Vec<_> = failures
        .iter()
        .filter(|r| {
            !restarts
                .iter()
                .any(|(from, to)| r.0 >= *from && r.0 <= *to + slack)
        })
        .collect();
    assert!(
        outside.is_empty(),
        "requests failed outside a node's restart: {:?}",
        outside.iter().take(5).collect::<Vec<_>>()
    );

    step("restart every node again on this build: no request fails");
    let load = Load::start(addrs.clone());
    std::thread::sleep(Duration::from_secs(2));
    for i in [1, 0] {
        let name = format!("n{}", i + 2);
        let before = pods_on(&lab, &name);
        lab.restart_vm(i, Role::Manager);
        wait(&format!("{name} back"), 120, || {
            lab.node_state(&name) == "ready"
        });
        wait("the app", 300, || lab.app_ready());
        kept(&lab, &name, &before);
    }
    let before = pods_on(&lab, "n1");
    lab.restart_host(&[]);
    wait("n1 back", 120, || lab.node_state("n1") == "ready");
    wait("the app", 300, || lab.app_ready());
    kept(&lab, "n1", &before);
    std::thread::sleep(Duration::from_secs(2));
    let results = load.finish();
    let failures: Vec<_> = results.iter().filter(|r| r.2.is_err()).collect();
    eprintln!(
        "{} requests through the restarts, {} failed: {:?}",
        results.len(),
        failures.len(),
        failures.iter().take(5).collect::<Vec<_>>()
    );
    assert!(failures.is_empty(), "requests failed through the restarts");

    step("the upgraded cluster updates the app");
    lab.deploy("2");
    wait("the update", 300, || {
        lab.list("services", "shop").iter().any(|s| {
            s["metadata"]["name"] == "web" && s["status"]["update"]["state"] == "completed"
        }) && lab.app_ready()
    });
    for a in &addrs {
        assert!(get(a).unwrap().starts_with("web 2 "));
    }
    step("done");
}

/// A connection held to `addr`: a line sent every second and its echo read
/// back, until stopped. What it records: each echo's time, and the error
/// that ended it, if one did.
struct Held {
    addr: String,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<(Vec<Instant>, Option<String>)>>,
}

impl Held {
    fn open(addr: String) -> Held {
        use std::io::{BufRead, BufReader, Write};
        let stop = Arc::new(AtomicBool::new(false));
        let thread = {
            let (stop, addr) = (stop.clone(), addr.clone());
            std::thread::spawn(move || {
                let mut echoes = Vec::new();
                let stream = match std::net::TcpStream::connect_timeout(
                    &addr.parse().unwrap(),
                    Duration::from_secs(5),
                ) {
                    Ok(s) => s,
                    Err(e) => return (echoes, Some(format!("connect: {e}"))),
                };
                stream
                    .set_read_timeout(Some(Duration::from_secs(1)))
                    .unwrap();
                let mut out = stream.try_clone().unwrap();
                let mut lines = BufReader::new(stream);
                let mut n = 0u64;
                let mut line = String::new();
                while !stop.load(Ordering::Relaxed) {
                    n += 1;
                    if let Err(e) = writeln!(out, "{n}") {
                        return (echoes, Some(format!("send {n}: {e}")));
                    }
                    // Every echo owed, the newest last; a timeout leaves
                    // the rest for the next round.
                    loop {
                        match lines.read_line(&mut line) {
                            Ok(0) => return (echoes, Some(format!("closed after {n}"))),
                            Ok(_) if line.ends_with('\n') => {
                                let got = line.trim().parse::<u64>().ok();
                                line.clear();
                                echoes.push(Instant::now());
                                if got == Some(n) {
                                    break;
                                }
                            }
                            Ok(_) => {}
                            Err(e)
                                if matches!(
                                    e.kind(),
                                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::TimedOut
                                ) =>
                            {
                                break;
                            }
                            Err(e) => return (echoes, Some(format!("receive: {e}"))),
                        }
                    }
                    std::thread::sleep(Duration::from_secs(1));
                }
                (echoes, None)
            })
        };
        Held {
            addr,
            stop,
            thread: Some(thread),
        }
    }

    /// Stops it: the longest it went without an echo, and what ended it.
    fn finish(mut self, from: Instant) -> (Duration, Option<String>) {
        self.stop.store(true, Ordering::Relaxed);
        let (echoes, err) = self.thread.take().unwrap().join().unwrap();
        let mut last = from;
        let mut gap = Duration::ZERO;
        for e in echoes.iter().chain([&Instant::now()]) {
            gap = gap.max(e.saturating_duration_since(last));
            last = *e;
        }
        (gap, err)
    }
}

/// pf's own account of the states it dropped packets on, on every node:
/// with `on`, its debug level set to misc and the kernel's buffer cleared;
/// without, the level set back to urgent and what it logged counted, for a
/// SYN on a port whose old state lingered (`state reuse`) and for packets
/// out of a state's window (`BAD state`), with a few of each.
fn pf_debug(lab: &Lab, on: bool) {
    if on {
        return;
    }
    let script = "conntrack -S 2>/dev/null || true";
    let here = Command::new("/bin/sh")
        .args(["-c", script])
        .output()
        .unwrap();
    eprintln!("conntrack on n1: {}", text(&here.stdout).trim_end());
    for (i, vm) in lab.vms.iter().enumerate() {
        let out = lab.ssh(vm, script);
        eprintln!("conntrack on n{}: {}", i + 2, text(&out.stdout).trim_end());
    }
}

/// The running tasks of `service` in namespace conn: each one's name, node
/// and address.
fn running(lab: &Lab, service: &str) -> Vec<(String, String, String)> {
    lab.list("tasks", "conn")
        .iter()
        .filter(|t| {
            t["spec"]["service"] == service
                && t["spec"]["desiredState"] == "running"
                && t["status"]["state"] == "running"
        })
        .map(|t| {
            let s = |v: &serde_json::Value| v.as_str().unwrap_or_default().to_owned();
            (
                s(&t["metadata"]["name"]),
                s(&t["spec"]["node"]),
                s(&t["status"]["ip"]),
            )
        })
        .collect()
}

/// Each failed or slow connection: its unix second and what happened,
/// `slow` first for one that was answered.
type Failures = Vec<(u64, String)>;

/// New connections to `addr`, one every 200 ms until stopped, each sending
/// a line and waiting up to 10 s for its echo: the unix second and error of
/// each that failed or took a second or more, and how many were made.
struct Dialer {
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<(u64, Failures)>>,
}

impl Dialer {
    fn start(addr: String) -> Dialer {
        use std::io::{Read, Write};
        let stop = Arc::new(AtomicBool::new(false));
        let thread = {
            let stop = stop.clone();
            std::thread::spawn(move || {
                let (mut n, mut failed) = (0, Vec::new());
                let sock: std::net::SocketAddr = addr.parse().unwrap();
                while !stop.load(Ordering::Relaxed) {
                    n += 1;
                    let began = Instant::now();
                    let r = (|| -> std::io::Result<()> {
                        let mut c =
                            std::net::TcpStream::connect_timeout(&sock, Duration::from_secs(10))?;
                        c.set_read_timeout(Some(Duration::from_secs(10)))?;
                        c.write_all(b"hi\n")?;
                        let mut buf = [0u8; 3];
                        c.read_exact(&mut buf)?;
                        if &buf != b"hi\n" {
                            return Err(std::io::Error::other("wrong echo"));
                        }
                        Ok(())
                    })();
                    let took = began.elapsed();
                    match r {
                        Err(e) => failed.push((unix_now(), format!("after {took:?}: {e}"))),
                        Ok(()) if took >= Duration::from_secs(1) => {
                            failed.push((unix_now(), format!("slow: {took:?}")));
                        }
                        Ok(()) => {}
                    }
                    std::thread::sleep(Duration::from_millis(200));
                }
                (n, failed)
            })
        };
        Dialer {
            stop,
            thread: Some(thread),
        }
    }

    fn finish(mut self) -> (u64, Failures) {
        self.stop.store(true, Ordering::Relaxed);
        self.thread.take().unwrap().join().unwrap()
    }
}

fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs()
}

/// What a dialer task logged: how many it dialed (to the last 50), and its
/// lines for those that failed and those that were slow.
fn dialed(lab: &Lab, task: &str) -> (u64, Vec<String>, Vec<String>) {
    let out = lab.legion(&["logs", task, "-n", "conn"], &[]);
    let log = text(&out.stdout);
    let n = log
        .lines()
        .filter_map(|l| l.strip_prefix("dialed ")?.trim().parse().ok())
        .max()
        .unwrap_or(0);
    let with = |prefix: &str| {
        log.lines()
            .filter_map(|l| l.strip_prefix(prefix))
            .map(str::to_owned)
            .collect()
    };
    (n, with("FAIL "), with("SLOW "))
}

/// The echoed seconds a client task logged, and whether its connection
/// was lost.
fn client_echoes(lab: &Lab, task: &str) -> (Vec<u64>, bool) {
    logged_echoes(lab, task, "echo ")
}

/// The seconds a task logged after `prefix`, and whether it logged `LOST`.
fn logged_echoes(lab: &Lab, task: &str, prefix: &str) -> (Vec<u64>, bool) {
    let out = lab.legion(&["logs", task, "-n", "conn"], &[]);
    let log = text(&out.stdout);
    let echoes = log
        .lines()
        .filter_map(|l| l.strip_prefix(prefix)?.trim().parse().ok())
        .collect();
    (echoes, log.lines().any(|l| l.trim() == "LOST"))
}

/// pf's states to and from port 7000 on this host and the VMs: what a
/// failure leaves to compare.
fn conn_states(lab: &Lab, when: &str) {
    let here = Command::new("/bin/sh")
        .args([
            "-c",
            "conntrack -L -p tcp 2>/dev/null | grep 'port=7000' || true",
        ])
        .output()
        .unwrap();
    let mine: Vec<String> = text(&here.stdout).lines().map(str::to_owned).collect();
    eprintln!(
        "conntrack states on n1 {when}: {}\n{}",
        mine.len(),
        mine.join("\n")
    );
    for (i, vm) in lab.vms.iter().enumerate() {
        let out = lab.ssh(
            vm,
            "conntrack -L -p tcp 2>/dev/null | grep 'port=7000' || true",
        );
        let s = text(&out.stdout);
        eprintln!(
            "conntrack states on n{} {when}: {}\n{}",
            i + 2,
            s.lines().count(),
            s.trim_end()
        );
    }
}

/// A daemon restarted, as a service restart or an upgrade does, leaves the
/// connections its pods hold as they were: from this host to each pod's
/// address, here and on the other nodes, and from pods to a Service's VIP
/// on each node, busy (a line a second) or idle (45 s between lines); and
/// new connections made throughout, from this host to each pod and from
/// pods to the VIP as the upgrade drill's web asks api, all answer. Each
/// node is restarted in turn, this one last.
#[test]
#[ignore = "needs root, the lab's VMs and ZFS on Linux; see the module docs"]
fn connections_outlive_daemon_restarts() {
    let mut lab = Lab::from_env();
    let step = |what: &str| eprintln!("--- {what}");

    step("three managers, echo and its clients");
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
    let compose = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/cluster/echo.yaml");
    lab.ok(&["stack", "deploy", "conn", "-c", compose.to_str().unwrap()]);
    wait("three echoes and three clients", 600, || {
        running(&lab, "echo").len() == 3
            && running(&lab, "client").len() == 3
            && running(&lab, "dialer").len() == 3
            && running(&lab, "idler").len() == 3
    });
    let echoes = running(&lab, "echo");
    let clients = running(&lab, "client");
    let idlers = running(&lab, "idler");
    wait("every client connected and echoed", 120, || {
        clients
            .iter()
            .all(|(task, _, _)| client_echoes(&lab, task).0.len() >= 3)
    });
    let held: Vec<(String, Held)> = echoes
        .iter()
        .map(|(task, node, ip)| {
            (
                format!("n1 -> {task} on {node}"),
                Held::open(format!("{ip}:7000")),
            )
        })
        .collect();
    let dialers: Vec<(String, Dialer)> = echoes
        .iter()
        .map(|(task, node, ip)| {
            (
                format!("n1 => {task} on {node}"),
                Dialer::start(format!("{ip}:7000")),
            )
        })
        .collect();
    let pod_dialers = running(&lab, "dialer");
    // Each node's own stalls: a 200 ms sleep that took 2 s or more, as the
    // lab's VMs do now and then, which would hold an echo up with nothing
    // wrong in the network.
    pf_debug(&lab, true);
    let watch = "p=$(date +%s); while :; do sleep 0.2; n=$(date +%s); \
                 [ $((n - p)) -ge 2 ] && echo \"$p $n\"; p=$n; done";
    let _ = std::fs::remove_file("/tmp/legion-stalls");
    let mut stalls_here = Command::new("/bin/sh")
        .args(["-c", &format!("{watch} > /tmp/legion-stalls")])
        .spawn()
        .unwrap();
    for vm in &lab.vms {
        lab.ssh(
            vm,
            &format!("daemon -f -p /tmp/legion-stalls.pid sh -c '{watch} > /tmp/legion-stalls'"),
        );
    }
    let from = Instant::now();
    std::thread::sleep(Duration::from_secs(5));
    conn_states(&lab, "before");
    // Each restart's unix seconds, from the daemon's stop to its node ready.
    let mut restarts: Vec<(String, u64, u64)> = Vec::new();

    step("restart n3, then n2, then n1");
    for i in [1, 0] {
        let name = format!("n{}", i + 2);
        let at = unix_now();
        lab.restart_vm(i, Role::Manager);
        wait(&format!("{name} back"), 120, || {
            lab.node_state(&name) == "ready"
        });
        restarts.push((name.clone(), at, unix_now()));
        std::thread::sleep(Duration::from_secs(15));
        conn_states(&lab, &format!("after {name}'s restart"));
    }
    let at = unix_now();
    lab.restart_host(&[]);
    wait("n1 back", 120, || lab.node_state("n1") == "ready");
    restarts.push(("n1".into(), at, unix_now()));
    std::thread::sleep(Duration::from_secs(15));
    conn_states(&lab, "after n1's restart");

    // An idler's line every 45 s: four echoed, three of them after an idle
    // spell longer than a one-sided state lasts, the last after n1's restart.
    wait("four lines echoed to each idler", 240, || {
        idlers.iter().all(|(task, _, _)| {
            let (seen, lost) = logged_echoes(&lab, task, "idle ");
            seen.len() >= 4 || lost
        })
    });

    step("every connection still echoes");
    let mut broken = Vec::new();
    for (what, h) in held {
        let addr = h.addr.clone();
        let (gap, err) = h.finish(from);
        eprintln!("{what} ({addr}): longest without an echo {gap:?}, ended by {err:?}");
        if gap > Duration::from_secs(10) || err.is_some() {
            broken.push(what);
        }
    }
    let after = running(&lab, "client");
    for (task, node, _) in &clients {
        let (seen, lost) = client_echoes(&lab, task);
        let gap = seen.windows(2).map(|w| w[1].saturating_sub(w[0])).max();
        eprintln!(
            "{task} on {node} -> echo's VIP: {} echoes, longest gap {gap:?} s, lost {lost}",
            seen.len()
        );
        let still = after.iter().any(|(t, _, _)| t == task);
        if lost || !still || gap.is_none_or(|g| g > 10) {
            broken.push(format!("{task} on {node} -> VIP"));
        }
    }
    for (task, node, _) in &idlers {
        let (seen, lost) = logged_echoes(&lab, task, "idle ");
        eprintln!(
            "{task} on {node} -> echo's VIP, idle 45 s between lines: {} echoes {seen:?}, lost {lost}",
            seen.len()
        );
        if lost || seen.len() < 4 {
            broken.push(format!("{task} on {node} -> VIP, idle"));
        }
    }
    eprintln!("restarts (unix seconds, stop to ready): {restarts:?}");
    let _ = stalls_here.kill();
    let _ = stalls_here.wait();
    eprintln!(
        "n1 stalled (unix seconds, from to): {:?}",
        std::fs::read_to_string("/tmp/legion-stalls")
            .unwrap_or_default()
            .lines()
            .collect::<Vec<_>>()
    );
    pf_debug(&lab, false);
    for (i, vm) in lab.vms.iter().enumerate() {
        let out = lab.ssh(
            vm,
            "pkill -F /tmp/legion-stalls.pid; cat /tmp/legion-stalls",
        );
        eprintln!(
            "n{} stalled (unix seconds, from to): {:?}",
            i + 2,
            text(&out.stdout).lines().collect::<Vec<_>>()
        );
    }
    // The VMs' clocks against this host's, to place what their pods log.
    for (i, vm) in lab.vms.iter().enumerate() {
        let here = unix_now() as i64;
        let there: i64 = text(&lab.ssh(vm, "date +%s").stdout)
            .trim()
            .parse()
            .unwrap_or(0);
        eprintln!("n{}'s clock is {} s ahead of n1's", i + 2, there - here);
    }
    for (what, d) in dialers {
        let (n, odd) = d.finish();
        let failed = odd.iter().filter(|(_, e)| !e.starts_with("slow")).count();
        eprintln!(
            "{what}: {n} new connections, {failed} failed, {} slow: {odd:?}",
            odd.len() - failed
        );
        if failed > 0 {
            broken.push(what);
        }
    }
    for (task, node, _) in &pod_dialers {
        let (n, failed, slow) = dialed(&lab, task);
        eprintln!(
            "{task} on {node} => echo's VIP: {n}+ new connections, {} failed: {failed:?}, {} slow: {slow:?}",
            failed.len(),
            slow.len()
        );
        if !failed.is_empty() || n == 0 {
            broken.push(format!("{task} on {node} => VIP"));
        }
    }
    if !broken.is_empty() {
        // What inetd said as it took connections, when one failed.
        for (task, node, _) in &echoes {
            let out = lab.legion(&["logs", task, "-n", "conn"], &[]);
            let log = text(&out.stdout);
            let odd: Vec<&str> = log
                .lines()
                .filter(|l| !l.contains("accept") && !l.contains("connection from"))
                .collect();
            eprintln!(
                "{task} on {node}: {} log lines, {} other than accepting: {:?}",
                log.lines().count(),
                odd.len(),
                odd.iter().rev().take(20).collect::<Vec<_>>()
            );
        }
        lab.daemon_logs(&["pf", "state", "anchor", "bridge", "route"], 40);
    }
    assert!(
        broken.is_empty(),
        "connections broken by the restarts: {broken:?}"
    );
    step("done");
}
