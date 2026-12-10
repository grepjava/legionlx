//! The daemon dies under running pods, on the real kernel, and the next one
//! takes them over: the same containers, processes and addresses, nothing lost
//! from their output, and nothing left behind. The agent's own tests cover
//! the decisions, with fakes; this covers what fakes can't: that a
//! supervisor outlives SIGKILL, and what the containers, mounts, interfaces
//! and nftables rules are afterwards.
//!
//! Ignored by default. Safe on a shared host: the daemon runs in a dedicated
//! Linux network namespace `ladopt`, with its own bridge and `nftables` table,
//! so nothing reaches the host's interfaces or rules, and nothing is
//! published. It has no route out, so the image is pulled from the host first,
//! and the pod takes it with `pullPolicy: never`.
//!
//! ```sh
//! modprobe zfs nf_tables veth bridge
//! sudo LEGION_ADOPT_LAB=/var/tmp/ladopt LEGION_ADOPT_ZFS_ROOT=pool/ladopt \
//!     target/debug/deps/adopt-<hash> --ignored --nocapture
//! ```
//!
//! The lab, the dataset and the network namespace are removed at the end.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::process::{Child, Command, Output, Stdio};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::Value;

const LEGION: &str = env!("CARGO_BIN_EXE_legion");
const NETNS: &str = "ladopt";
const SERVER: &str = "127.0.0.1:7471";
const IMAGE: &str = "docker.io/library/alpine:3.21";

/// Counts on stdout, so a gap in its output shows; ready unless `/tmp/down`
/// exists.
fn service(replicas: u32) -> String {
    format!(
        r#"apiVersion: legion/v1
kind: Service
metadata: {{ name: beat, namespace: shop }}
spec:
  replicas: {replicas}
  pod:
    restartPolicy: {{ condition: any, delay: 0s }}
    containers:
      - name: beat
        image: {IMAGE}
        pullPolicy: never
        command: [/bin/sh, -c, 'n=0; while :; do n=$((n+1)); echo "beat $n"; sleep 1; done']
        probes:
          readiness:
            exec: {{ command: [/bin/sh, -c, 'test ! -e /tmp/down'] }}
            period: 1s
            failureThreshold: 1
"#
    )
}

fn text(b: &[u8]) -> String {
    String::from_utf8_lossy(b).into_owned()
}

fn sh(cmd: &str) -> Output {
    Command::new("/bin/sh").args(["-c", cmd]).output().unwrap()
}

fn ok(cmd: &str) -> String {
    let out = sh(cmd);
    assert!(out.status.success(), "{cmd}: {}", text(&out.stderr));
    text(&out.stdout)
}

/// In the lab's isolated network namespace.
fn inside(cmd: &str) -> String {
    ok(&format!("ip netns exec {NETNS} /bin/sh -c '{cmd}'"))
}

fn wait(what: &str, secs: u64, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while !f() {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        std::thread::sleep(Duration::from_millis(250));
    }
}

/// What must stay the same for a pod to have been adopted, not replaced.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct Pod {
    task: String,
    ip: String,
    pod_id: String,
    container: String,
    /// The container's first process.
    pid: String,
}

struct Lab {
    dir: PathBuf,
    zfs_root: String,
    daemon: Option<Child>,
    /// Where the running daemon's part of the log starts.
    log_from: usize,
}

impl Lab {
    fn new(dir: PathBuf, zfs_root: String) -> Lab {
        assert!(
            !sh(&format!("ip netns list | grep -qw {NETNS}"))
                .status
                .success(),
            "the netns {NETNS} is there already: remove what an earlier run left"
        );
        // From here on, dropping it removes what it finds.
        let lab = Lab {
            dir,
            zfs_root,
            daemon: None,
            log_from: 0,
        };
        std::fs::create_dir_all(lab.dir.join("data")).unwrap();
        ok(&format!(
            "zfs create -p -o mountpoint=none {}",
            lab.zfs_root
        ));
        lab.pull();
        ok(&format!("ip netns add {NETNS}"));
        inside("ip link set lo up");
        lab
    }

    fn crun_root(&self) -> PathBuf {
        self.dir.join("data/containers/crun")
    }

    /// Into the store the daemon opens, while the host has the network.
    fn pull(&self) {
        let sys = Arc::new(legion_sys::Shell::new());
        let store = legion_image::Store::open(
            sys,
            &format!("{}/images", self.zfs_root),
            &self.dir.join("data/images"),
            legion_image::Client::new().unwrap(),
        )
        .unwrap();
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
            .block_on(store.pull(IMAGE, None, "shop"))
            .unwrap();
    }

    fn start(&mut self) {
        self.log_from = self.log().len();
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.dir.join("daemon.log"))
            .unwrap();
        let child = Command::new("nsenter")
            .args([&format!("--net=/var/run/netns/{NETNS}"), LEGION])
            .args(["daemon", "--listen", SERVER, "--node-name", "adopt"])
            .args(["--advertise", SERVER, "--zfs-root", &self.zfs_root])
            .arg("--data-dir")
            .arg(self.dir.join("data"))
            .arg("--run-dir")
            .arg(self.dir.join("run"))
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        self.daemon = Some(child);
        wait("the daemon", 60, || {
            self.legion(&["status"]).status.success()
        });
    }

    fn log(&self) -> String {
        std::fs::read_to_string(self.dir.join("daemon.log")).unwrap_or_default()
    }

    /// Lines of the running daemon's log with `what` in them. A task's
    /// status can't say what this daemon has done: until its agent reports,
    /// the store holds what the one before reported.
    fn logged(&self, what: &str) -> usize {
        self.log()[self.log_from..]
            .lines()
            .filter(|l| l.contains(what))
            .count()
    }

    /// This daemon has taken over `n` pods, and they are ready.
    fn adopted(&self, n: usize) -> bool {
        self.logged("adopted running pod") == n && self.ready(n as u64)
    }

    /// The pod infra record id (network namespace identity) for `task`.
    fn pod_id(&self, task: &str) -> Option<String> {
        self.records()
            .get(&format!("shop_{task}"))
            .map(|(id, _)| id.clone())
    }

    /// As a crash would: no chance to clean up.
    fn kill(&mut self) {
        let mut child = self.daemon.take().unwrap();
        child.kill().unwrap();
        child.wait().unwrap();
    }

    /// As the service would on a restart.
    fn stop(&mut self) {
        let mut child = self.daemon.take().unwrap();
        ok(&format!("kill -TERM {}", child.id()));
        let deadline = Instant::now() + Duration::from_secs(60);
        while child.try_wait().unwrap().is_none() {
            assert!(Instant::now() < deadline, "the daemon did not stop");
            std::thread::sleep(Duration::from_millis(100));
        }
    }

    fn legion(&self, args: &[&str]) -> Output {
        Command::new("ip")
            .args(["netns", "exec", NETNS, LEGION])
            .args(["--server", SERVER, "--identity"])
            .arg(self.dir.join("data/admin.pem"))
            .args(args)
            .stdin(Stdio::null())
            .output()
            .unwrap()
    }

    fn cli(&self, args: &[&str]) -> String {
        let out = self.legion(args);
        assert!(
            out.status.success(),
            "legion {args:?}: {}",
            text(&out.stderr)
        );
        text(&out.stdout)
    }

    fn apply(&self, replicas: u32) {
        let file = self.dir.join("beat.yaml");
        std::fs::write(&file, service(replicas)).unwrap();
        self.cli(&["apply", "-f", file.to_str().unwrap()]);
    }

    fn list(&self, kind: &str) -> Vec<Value> {
        let out = self.legion(&["list", kind, "-n", "shop", "-o", "json"]);
        if !out.status.success() {
            return Vec::new();
        }
        match serde_json::from_slice(&out.stdout) {
            Ok(Value::Array(v)) => v,
            Ok(one @ Value::Object(_)) => vec![one],
            _ => Vec::new(),
        }
    }

    /// All `n` tasks of the service ready, as the agent now reports them.
    fn ready(&self, n: u64) -> bool {
        let services = self.list("services");
        services.len() == 1
            && services[0]["status"]["desired"] == n
            && services[0]["status"]["ready"] == n
            && services[0]["status"]["observedGeneration"] == services[0]["metadata"]["generation"]
    }

    /// The containers' records: name to (id, cgroup).
    fn records(&self) -> BTreeMap<String, (String, String)> {
        let Ok(dirs) = std::fs::read_dir(self.dir.join("data/containers")) else {
            return BTreeMap::new();
        };
        dirs.filter_map(|d| {
            let path = d.ok()?.path().join("record.json");
            let r: Value = serde_json::from_slice(&std::fs::read(path).ok()?).ok()?;
            let s = |k: &str| r[k].as_str().unwrap_or_default().to_owned();
            Some((s("name"), (s("id"), s("cgroup"))))
        })
        .collect()
    }

    fn tasks(&self) -> Vec<Value> {
        self.list("tasks")
            .into_iter()
            .filter(|t| t["spec"]["desiredState"] == "running")
            .collect()
    }

    fn restarts(&self, task: &str) -> Option<u64> {
        self.tasks()
            .iter()
            .find(|t| t["metadata"]["name"] == task)?["status"]["restarts"]
            .as_u64()
    }

    fn container_pid(&self, id: &str) -> String {
        let out = ok(&format!(
            "crun --root {} state {id}",
            self.crun_root().display()
        ));
        let state: Value = serde_json::from_str(&out).unwrap();
        state["pid"].as_u64().unwrap().to_string()
    }

    fn container_running(&self, id: &str) -> bool {
        let out = sh(&format!(
            "crun --root {} state {id} 2>/dev/null",
            self.crun_root().display()
        ));
        out.status.success() && text(&out.stdout).contains("\"running\"")
    }

    fn crun_list(&self) -> Vec<String> {
        let out = sh(&format!(
            "crun --root {} list -q 2>/dev/null",
            self.crun_root().display()
        ));
        text(&out.stdout)
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .map(str::to_owned)
            .collect()
    }

    fn pods(&self) -> Vec<Pod> {
        let records = self.records();
        let mut pods: Vec<Pod> = self
            .tasks()
            .iter()
            .map(|t| {
                let task = t["metadata"]["name"].as_str().unwrap().to_owned();
                let (pod_id, _) = records[&format!("shop_{task}")].clone();
                let (container, _) = records[&format!("shop_{task}_beat")].clone();
                let pid = self.container_pid(&container);
                Pod {
                    ip: t["status"]["ip"].as_str().unwrap().to_owned(),
                    pod_id,
                    task,
                    container,
                    pid,
                }
            })
            .collect();
        pods.sort();
        pods
    }

    /// The numbers a task's container has printed, in order.
    fn beats(&self, task: &str) -> Vec<u64> {
        self.cli(&["logs", task, "-n", "shop"])
            .lines()
            .filter_map(|l| l.rsplit_once("beat ")?.1.trim().parse().ok())
            .collect()
    }

    /// The nftables rules of a pod's network, as the agent loaded them.
    fn rules(&self) -> String {
        inside("nft list table inet legion 2>/dev/null || true")
    }

    fn reachable(&self, ip: &str) -> bool {
        sh(&format!("ip netns exec {NETNS} ping -c 1 -W 2 {ip}"))
            .status
            .success()
    }
}

impl Drop for Lab {
    fn drop(&mut self) {
        if std::thread::panicking() {
            let log = self.log();
            let tail: Vec<&str> = log.lines().rev().take(40).collect();
            let tail: Vec<&str> = tail.into_iter().rev().collect();
            eprintln!("--- daemon.log\n{}", tail.join("\n"));
        }
        if let Some(mut child) = self.daemon.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        let dir = self.dir.display();
        let _ = sh(&format!(
            "pkill -f 'crun-shim [s]upervise {dir}/' 2>/dev/null || true"
        ));
        for id in self.crun_list() {
            let _ = sh(&format!(
                "crun --root {} delete --force {id} 2>/dev/null || true",
                self.crun_root().display()
            ));
            let _ = sh(&format!("ip netns del {id} 2>/dev/null || true"));
        }
        let _ = sh(&format!("ip netns del {NETNS} 2>/dev/null || true"));
        let _ = sh(&format!(
            "findmnt -rn -o TARGET 2>/dev/null | grep '^{dir}/' | sort -r | while read -r m; do umount -lf \"$m\" 2>/dev/null || true; done"
        ));
        let _ = sh(&format!("zfs destroy -rf {}", self.zfs_root));
        let _ = sh(&format!("rm -rf {dir}"));
    }
}

#[test]
#[ignore = "needs root and ZFS on Linux; set LEGION_ADOPT_LAB and LEGION_ADOPT_ZFS_ROOT"]
fn pods_outlive_the_daemon() {
    let (Some(dir), Some(zfs_root)) = (
        std::env::var_os("LEGION_ADOPT_LAB"),
        std::env::var("LEGION_ADOPT_ZFS_ROOT").ok(),
    ) else {
        legion_sys::live::skip("LEGION_ADOPT_LAB or LEGION_ADOPT_ZFS_ROOT not set");
        return;
    };
    let mut lab = Lab::new(dir.into(), zfs_root);
    lab.start();
    lab.cli(&["init"]);
    lab.apply(2);
    wait("the pods", 180, || lab.ready(2));
    let pods = lab.pods();
    assert_eq!(pods.len(), 2);
    assert_ne!(pods[0].ip, pods[1].ip);
    wait("the first output", 30, || {
        !lab.beats(&pods[0].task).is_empty()
    });
    let rules = lab.rules();

    eprintln!("adopt: killed under running pods");
    // Killed: the pods go on without it, and their output is kept.
    let before = lab.beats(&pods[0].task).last().copied().unwrap();
    lab.kill();
    assert!(
        lab.reachable(&pods[0].ip),
        "a pod's network outlives the daemon"
    );
    std::thread::sleep(Duration::from_secs(6));
    assert_eq!(lab.rules(), rules, "nftables rules outlive the daemon");
    lab.start();
    wait("the pods adopted", 120, || lab.adopted(2));
    assert_eq!(
        lab.pods(),
        pods,
        "the same containers, processes and addresses"
    );
    assert_eq!(lab.restarts(&pods[0].task), Some(0));
    let beats = lab.beats(&pods[0].task);
    let expected: Vec<u64> = (1..=beats.len() as u64).collect();
    assert_eq!(beats, expected, "output with no gap");
    assert!(
        *beats.last().unwrap() >= before + 5,
        "counted on while the daemon was down: {before}, then {beats:?}"
    );
    for pod in &pods {
        assert!(lab.reachable(&pod.ip), "{} after adoption", pod.task);
    }
    wait("the same nftables rules", 30, || lab.rules() == rules);

    eprintln!("adopt: exec and probes after adoption");
    // Adopted pods are watched and reached as if never left: exec goes
    // through the supervisor, and probes run again.
    let task = &pods[0].task;
    let exec = |cmd: &str| lab.cli(&["exec", task, "-n", "shop", "--", "/bin/sh", "-c", cmd]);
    exec(": > /tmp/down");
    wait("the probe to fail", 30, || !lab.ready(2));
    exec("rm /tmp/down");
    wait("the probe to pass", 30, || lab.ready(2));
    assert_eq!(
        lab.pods(),
        pods,
        "a failing readiness probe restarts nothing"
    );

    eprintln!("adopt: stopped as for an upgrade");
    // Stopped as for an upgrade, it is no different.
    lab.stop();
    lab.start();
    wait("the pods adopted after a stop", 120, || lab.adopted(2));
    assert_eq!(lab.pods(), pods);

    eprintln!("adopt: a container dies while it is down");
    // A container dies with no daemon to see it: it is restarted in its pod,
    // the other pod untouched.
    lab.kill();
    ok(&format!(
        "crun --root {} kill --all {} KILL",
        lab.crun_root().display(),
        pods[0].container
    ));
    lab.start();
    wait("the missed exit restarted", 120, || {
        lab.adopted(2) && lab.restarts(&pods[0].task) == Some(1)
    });
    let now = lab.pods();
    assert_eq!(now[1], pods[1], "the other pod untouched");
    assert_eq!(
        (&now[0].task, &now[0].ip, &now[0].pod_id),
        (&pods[0].task, &pods[0].ip, &pods[0].pod_id),
        "restarted in its pod"
    );
    assert_ne!(now[0].pid, pods[0].pid, "a new process");
    let pods = now;

    eprintln!("adopt: a pod goes while it is down");
    // A whole pod goes with no daemon to see it: replaced, and what it left
    // removed.
    lab.kill();
    let records = lab.records();
    let name = format!("shop_{}_beat", pods[1].task);
    ok(&format!(
        "crun --root {} delete --force {}",
        lab.crun_root().display(),
        records[&name].0
    ));
    let infra = format!("shop_{}", pods[1].task);
    let _ = sh(&format!(
        "crun --root {} delete --force {} 2>/dev/null || true",
        lab.crun_root().display(),
        records[&infra].0
    ));
    let _ = sh(&format!(
        "ip netns del {} 2>/dev/null || true",
        records[&infra].0
    ));
    lab.start();
    wait("the lost pod replaced", 120, || {
        lab.logged("removing an incomplete pod") == 1
            && lab.pod_id(&pods[1].task).is_some_and(|id| id != pods[1].pod_id)
            && lab.ready(2)
            && lab.records().len() == 4
            // The other pod taken over: the stored readiness may still be
            // the last daemon's, so this daemon's log says it.
            && lab.logged("adopted running pod") == 1
    });
    let now = lab.pods();
    assert!(now.contains(&pods[0]), "the other pod untouched: {now:?}");
    assert!(!now.contains(&pods[1]), "a new pod: {now:?}");
    let mut pods = now;

    // Killed while pods start, at different points: the ones running stay,
    // and each that was on its way ends up one whole pod.
    for delay in [0, 300, 1000] {
        eprintln!("adopt: killed {delay} ms into a start");
        let known = lab.records().len();
        lab.apply(4);
        wait("a pod to start", 60, || lab.records().len() > known);
        std::thread::sleep(Duration::from_millis(delay));
        lab.kill();
        lab.start();
        wait("the pods after a start cut short", 180, || lab.ready(4));
        let now = lab.pods();
        assert_eq!(now.len(), 4);
        for pod in &pods {
            assert!(now.contains(pod), "{pod:?} went: {now:?}");
        }
        wait("only what the pods use", 60, || lab.records().len() == 8);
        let containers = lab.crun_list();
        assert_eq!(containers.len(), 4, "{containers:?}");
        lab.apply(2);
        wait("two pods again", 120, || {
            lab.ready(2) && lab.records().len() == 4
        });
        pods = lab.pods();
    }

    eprintln!("adopt: deleted");
    // Deleted after all that, nothing of them stays.
    lab.cli(&["delete", "service", "beat", "-n", "shop"]);
    wait("the pods removed", 120, || {
        lab.records().is_empty() && lab.tasks().is_empty()
    });
    assert!(lab.crun_list().is_empty(), "no containers left");
    let interfaces = inside("ip -o link show");
    assert!(!interfaces.contains("lp"), "{interfaces}");
    let mounts = ok(&format!(
        "findmnt -rn -o TARGET 2>/dev/null | grep '^{}/data/containers' || true",
        lab.dir.display()
    ));
    assert_eq!(mounts.trim(), "", "no mounts left");
    let clones = ok(&format!(
        "zfs list -H -o name -r {}/containers",
        lab.zfs_root
    ));
    assert_eq!(clones.lines().count(), 1, "no clones left: {clones}");
    lab.stop();
    eprintln!("adopt: all done");
}

/// `/proc/stat`'s `btime` seconds.
fn boot_time() -> u64 {
    let stat = std::fs::read_to_string("/proc/stat").unwrap();
    stat.lines()
        .find_map(|l| l.strip_prefix("btime ")?.trim().parse().ok())
        .unwrap_or_else(|| panic!("no btime in /proc/stat"))
}

/// The host's clock set `secs` ahead, as chrony/ntpd may soon after boot,
/// and set back when dropped.
struct ClockAhead(u64);

impl ClockAhead {
    fn set(secs: u64) -> ClockAhead {
        let now = ok("date +%s").trim().parse::<u64>().unwrap();
        ok(&format!("date -s @{}", now + secs));
        ClockAhead(secs)
    }
}

impl Drop for ClockAhead {
    fn drop(&mut self) {
        let now = ok("date +%s").trim().parse::<u64>().unwrap();
        let _ = sh(&format!("date -s @{}", now - self.0));
    }
}

/// The clock set after the daemon started moves the boot time `/proc/stat`
/// tells, not the boot: a daemon started after that adopts the pods of the
/// one before. Sets this host's clock, so it runs only where nothing else
/// does (the lab's own VM).
#[test]
#[ignore = "needs root and ZFS on Linux, and sets the clock; set LEGION_ADOPT_LAB and LEGION_ADOPT_ZFS_ROOT"]
fn pods_outlive_a_clock_set_after_boot() {
    let (Some(dir), Some(zfs_root)) = (
        std::env::var_os("LEGION_ADOPT_LAB"),
        std::env::var("LEGION_ADOPT_ZFS_ROOT").ok(),
    ) else {
        legion_sys::live::skip("LEGION_ADOPT_LAB or LEGION_ADOPT_ZFS_ROOT not set");
        return;
    };
    let mut lab = Lab::new(dir.into(), zfs_root);
    lab.start();
    lab.cli(&["init"]);
    lab.apply(2);
    wait("the pods", 180, || lab.ready(2));
    let pods = lab.pods();
    assert_eq!(pods.len(), 2);

    eprintln!("adopt: the clock set 90 s ahead while the daemon is stopped");
    lab.stop();
    let booted = boot_time();
    let clock = ClockAhead::set(90);
    let moved = boot_time();
    assert!(
        moved >= booted + 89,
        "setting the clock moves /proc/stat btime: {booted}, then {moved}"
    );
    lab.start();
    wait("the pods adopted", 120, || lab.adopted(2));
    assert_eq!(
        lab.pods(),
        pods,
        "the same containers, processes and addresses"
    );
    assert_eq!(lab.logged("removing an incomplete pod"), 0);

    eprintln!("adopt: and set back");
    lab.stop();
    drop(clock);
    assert!(boot_time() <= booted + 1, "btime back");
    lab.start();
    wait("the pods adopted again", 120, || lab.adopted(2));
    assert_eq!(lab.pods(), pods);

    lab.cli(&["delete", "service", "beat", "-n", "shop"]);
    wait("the pods removed", 120, || {
        lab.records().is_empty() && lab.tasks().is_empty()
    });
    lab.stop();
    eprintln!("adopt: clock done");
}

/// A pod that must not run twice, as `guard`: stopped by its supervisor
/// once the managers would have marked its node down (`onPartition: stop`).
fn guard() -> String {
    format!(
        r#"apiVersion: legion/v1
kind: Service
metadata: {{ name: guard, namespace: shop }}
spec:
  replicas: 1
  pod:
    onPartition: stop
    stopGracePeriod: 2s
    restartPolicy: {{ condition: any, delay: 0s }}
    containers:
      - name: guard
        image: {IMAGE}
        pullPolicy: never
        command: [/bin/sh, -c, 'while :; do sleep 1; done']
"#
    )
}

/// Self-fencing (`legion_runtime::fence`): the daemon killed, nothing is
/// left to stop a pod that must not run twice, so its supervisor does, once
/// the lease the agent renewed runs out: no sooner, and well before a
/// replacement could start elsewhere. A pod that may run on cut off is
/// left alone, and the next daemon takes it over.
#[test]
#[ignore = "needs root and ZFS on Linux; set LEGION_ADOPT_LAB and LEGION_ADOPT_ZFS_ROOT"]
fn a_pod_that_must_not_run_twice_stops_when_the_daemon_dies() {
    let (Some(dir), Some(zfs_root)) = (
        std::env::var_os("LEGION_ADOPT_LAB"),
        std::env::var("LEGION_ADOPT_ZFS_ROOT").ok(),
    ) else {
        legion_sys::live::skip("LEGION_ADOPT_LAB or LEGION_ADOPT_ZFS_ROOT not set");
        return;
    };
    let mut lab = Lab::new(dir.into(), zfs_root);
    lab.start();
    lab.cli(&["init"]);
    lab.apply(1);
    let file = lab.dir.join("guard.yaml");
    std::fs::write(&file, guard()).unwrap();
    lab.cli(&["apply", "-f", file.to_str().unwrap()]);
    let both_ready = |lab: &Lab| {
        let services = lab.list("services");
        services.len() == 2
            && services
                .iter()
                .all(|s| s["status"]["ready"] == 1 && s["status"]["desired"] == 1)
    };
    wait("both pods", 180, || both_ready(&lab));
    let task_of = |lab: &Lab, service: &str| -> String {
        lab.tasks()
            .iter()
            .find(|t| t["spec"]["service"] == service)
            .and_then(|t| t["metadata"]["name"].as_str())
            .unwrap()
            .to_owned()
    };
    let (beat, guarded) = (task_of(&lab, "beat"), task_of(&lab, "guard"));
    let (guard_id, _) = lab.records()[&format!("shop_{guarded}_guard")].clone();
    let (beat_id, _) = lab.records()[&format!("shop_{beat}_beat")].clone();
    let lease = lab.dir.join("run/lease");
    assert!(
        legion_runtime::fence::until(&lease).is_some(),
        "the agent keeps a lease at {}",
        lease.display()
    );
    let pid = lab.container_pid(&beat_id);

    eprintln!("adopt: killed under a pod that must not run twice");
    lab.kill();
    let killed = Instant::now();
    // Not before the managers would have marked the node down: the lease
    // was renewed as the last heartbeat was answered, 40 s ahead (20
    // periods of 2 s, as the leader says).
    std::thread::sleep(Duration::from_secs(20));
    assert!(
        lab.container_running(&guard_id),
        "stopped before its lease ran out"
    );
    wait("the guard stopped by its supervisor", 75, || {
        !lab.container_running(&guard_id)
    });
    let after = killed.elapsed();
    assert!(
        after >= Duration::from_secs(30),
        "stopped {after:?} after the kill: before the lease ran out"
    );
    let said = sh(&format!(
        "grep -l 'must not run twice' {}/data/containers/*/log",
        lab.dir.display()
    ));
    assert!(said.status.success(), "the guard's log says why it stopped");
    // The other pod runs on, the same process.
    std::thread::sleep(Duration::from_secs(3));
    assert_eq!(
        lab.container_pid(&beat_id),
        pid,
        "a pod that may run on cut off is left alone"
    );

    eprintln!("adopt: the next daemon");
    lab.start();
    // The services' readiness is what the last daemon reported until this
    // one's agent reports, so its log says beat was taken over.
    wait("both running again, beat adopted", 180, || {
        lab.logged("adopted running pod") >= 1 && both_ready(&lab)
    });
    assert_eq!(
        lab.container_pid(&beat_id),
        pid,
        "beat adopted, not replaced"
    );
}
