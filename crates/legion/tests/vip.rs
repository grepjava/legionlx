//! The managers' floating address (DESIGN.md §3.8) on Linux: three managers,
//! each in a Linux network namespace of its own on a throwaway bridge, share
//! one `/32` VIP. The leader holds it and announces it (gratuitous ARP), the
//! API answers on it, and it moves to the next leader when the leader stops,
//! cleanly or killed.
//!
//! Ignored by default; run unprivileged on Linux via:
//! ```sh
//! unshare -U -r -m -n sh -c 'mount -t tmpfs tmpfs /run && \
//!   cargo test -p legion --test vip -- --ignored --nocapture'
//! ```

use std::process::{Child, Command, Output};
use std::time::{Duration, Instant};

const LEGION: &str = env!("CARGO_BIN_EXE_legion");
const DIR: &str = "/var/tmp/lvip";
const VIP: &str = "10.78.0.100";

fn sh(cmd: &str) -> Output {
    Command::new("/bin/sh").args(["-c", cmd]).output().unwrap()
}

fn ok(cmd: &str) -> String {
    let out = sh(cmd);
    assert!(
        out.status.success(),
        "{cmd}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn wait(what: &str, secs: u64, mut f: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(secs);
    while !f() {
        if Instant::now() >= deadline {
            // The daemons' logs go with the lab; show them first.
            for n in 1..=3 {
                let log = std::fs::read_to_string(format!("{DIR}/n{n}.log")).unwrap_or_default();
                let tail: Vec<&str> = log.lines().rev().take(15).collect();
                eprintln!(
                    "--- n{n}.log\n{}",
                    tail.into_iter().rev().collect::<Vec<_>>().join("\n")
                );
            }
            panic!("timed out waiting for {what}");
        }
        std::thread::sleep(Duration::from_millis(250));
    }
}

struct Lab {
    /// The veth end inside each netns, and its daemon.
    nodes: Vec<(String, Option<Child>)>,
}

impl Lab {
    fn new() -> Lab {
        let _ = std::fs::remove_dir_all(DIR);
        std::fs::create_dir_all(DIR).unwrap();
        std::fs::write(format!("{DIR}/vip-pass"), "lab-secret\n").unwrap();
        let _ = sh("ip link del lvipbr0 2>/dev/null || true");
        ok("ip link add name lvipbr0 type bridge && ip link set lvipbr0 up");
        let mut lab = Lab { nodes: Vec::new() };
        for n in 1..=3 {
            let (ha, jb) = (format!("lvip{n}a"), format!("lvip{n}b"));
            let _ = sh(&format!("ip netns del lvip{n} 2>/dev/null || true"));
            let _ = sh(&format!("ip link del {ha} 2>/dev/null || true"));
            ok(&format!("ip netns add lvip{n}"));
            ok(&format!("ip link add {ha} type veth peer name {jb}"));
            ok(&format!("ip link set {ha} master lvipbr0 up"));
            ok(&format!("ip link set {jb} netns lvip{n}"));
            ok(&format!(
                "ip netns exec lvip{n} ip link set lo up \
                 && ip netns exec lvip{n} ip addr add 10.78.0.{n}/24 dev {jb} \
                 && ip netns exec lvip{n} ip link set {jb} up"
            ));
            lab.nodes.push((jb, None));
        }
        lab
    }

    fn data(n: usize) -> String {
        format!("{DIR}/n{n}")
    }

    fn start(&mut self, n: usize) {
        let iface = self.nodes[n - 1].0.clone();
        let log = std::fs::File::create(format!("{DIR}/n{n}.log")).unwrap();
        let child = Command::new("ip")
            .args(["netns", "exec", &format!("lvip{n}"), LEGION])
            .args(["daemon", "--no-agent", "--listen", "0.0.0.0:7470"])
            .args(["--advertise", &format!("10.78.0.{n}:7470")])
            .args(["--data-dir", &Lab::data(n)])
            .args(["--node-name", &format!("m{n}")])
            .args(["--vip", VIP, "--vip-interface", &iface])
            .args(["--vip-vhid", "42"])
            .args(["--vip-password-file", &format!("{DIR}/vip-pass")])
            .stdout(log.try_clone().unwrap())
            .stderr(log)
            .spawn()
            .unwrap();
        self.nodes[n - 1].1 = Some(child);
    }

    /// `legion` inside netns `n`, against `server`, with n's credentials.
    fn legion(&self, n: usize, server: &str, args: &[&str]) -> Output {
        Command::new("ip")
            .args(["netns", "exec", &format!("lvip{n}"), LEGION])
            .args(["--server", server, "--identity"])
            .arg(format!("{}/admin.pem", Lab::data(n)))
            .args(args)
            .output()
            .unwrap()
    }

    fn up(&self, n: usize) -> bool {
        self.legion(n, "127.0.0.1:7470", &["status"])
            .status
            .success()
    }

    /// Which namespaces currently hold the VIP on their interface.
    fn holders(&self) -> Vec<usize> {
        (1..=3)
            .filter(|n| {
                let shown = sh(&format!(
                    "ip netns exec lvip{n} ip -o -4 addr show dev {}",
                    self.nodes[n - 1].0
                ));
                String::from_utf8_lossy(&shown.stdout).contains(&format!(" {VIP}/"))
            })
            .collect()
    }

    /// The leader's node id, as the API on the VIP reports it.
    fn status_via_vip(&self, from: usize) -> Option<String> {
        let out = self.legion(from, &format!("{VIP}:7470"), &["status"]);
        out.status
            .success()
            .then(|| String::from_utf8_lossy(&out.stdout).into_owned())
    }

    fn node_id(n: usize) -> String {
        std::fs::read_to_string(format!("{}/node-id", Lab::data(n)))
            .unwrap()
            .trim()
            .to_owned()
    }

    /// The namespace whose manager leads, by its own account.
    fn leader(&self) -> Option<usize> {
        (1..=3).find(|&n| {
            self.nodes[n - 1].1.is_some() && {
                let out = self.legion(n, "127.0.0.1:7470", &["status"]);
                let text = String::from_utf8_lossy(&out.stdout).into_owned();
                text.lines()
                    .any(|l| l.contains(&Lab::node_id(n)) && l.contains("leader"))
            }
        })
    }

    fn stop(&mut self, n: usize, signal: &str) {
        if let Some(mut child) = self.nodes[n - 1].1.take() {
            let _ = sh(&format!("kill -{signal} {}", child.id()));
            let _ = child.wait();
        }
    }
}

impl Drop for Lab {
    fn drop(&mut self) {
        for n in 1..=3 {
            self.stop(n, "KILL");
        }
        for n in 1..=3 {
            let _ = sh(&format!("ip netns del lvip{n} 2>/dev/null || true"));
            let _ = sh(&format!("ip link del lvip{n}a 2>/dev/null || true"));
        }
        let _ = sh("ip link del lvipbr0 2>/dev/null || true");
        let _ = std::fs::remove_dir_all(DIR);
    }
}

#[test]
#[ignore = "needs Linux netns/bridge privileges (or unshare -U -r -m -n)"]
fn the_floating_address_follows_the_leader() {
    let mut lab = Lab::new();
    let step = |what: &str| eprintln!("--- {what}");

    step("three managers sharing one address");
    lab.start(1);
    wait("the first manager", 30, || lab.up(1));
    let init = lab.legion(1, "127.0.0.1:7470", &["init"]);
    assert!(
        init.status.success(),
        "{}",
        String::from_utf8_lossy(&init.stderr)
    );
    let token = lab.legion(1, "127.0.0.1:7470", &["join-token", "manager"]);
    let token = String::from_utf8_lossy(&token.stdout).trim().to_owned();
    for n in [2, 3] {
        let out = Command::new("ip")
            .args(["netns", "exec", &format!("lvip{n}"), LEGION])
            .args(["join", &token, "--manager", "10.78.0.1:7470"])
            .args(["--advertise", &format!("10.78.0.{n}:7470")])
            .args(["--node-name", &format!("m{n}"), "--data-dir", &Lab::data(n)])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        lab.start(n);
        wait(&format!("manager {n}"), 30, || lab.up(n));
    }
    wait("three voters", 60, || {
        lab.status_via_vip(3)
            .is_some_and(|s| s.matches("voter").count() == 3 && !s.contains("learner"))
    });
    wait("the leader holding the address alone", 30, || {
        lab.leader().is_some_and(|l| lab.holders() == [l])
    });
    let first = lab.leader().unwrap();
    eprintln!("leader and holder: lvip{first}");

    step("stopped cleanly, the leader hands the address on");
    lab.stop(first, "TERM");
    wait("a new leader holding the address", 120, || {
        lab.leader()
            .is_some_and(|l| l != first && lab.holders() == [l])
    });
    let second = lab.leader().unwrap();
    let other = (1..=3).find(|n| *n != first && *n != second).unwrap();
    assert!(lab.status_via_vip(other).is_some(), "the API answers on it");
    eprintln!("now lvip{second}");

    step("killed, the next leader takes over the address and old leader drops it on restart");
    lab.start(first);
    wait("the first manager back", 30, || lab.up(first));
    lab.stop(second, "KILL");
    wait("another leader holding the address", 120, || {
        lab.leader()
            .is_some_and(|l| l != second && lab.holders().contains(&l))
    });
    let third = lab.leader().unwrap();
    let observer = (1..=3).find(|n| *n != second && *n != third).unwrap();
    // Restart the killed node as a follower so it reconciles and removes its stale /32 VIP.
    lab.start(second);
    wait("killed node restarted and stale VIP dropped", 60, || {
        lab.up(second) && lab.holders() == [third]
    });
    wait("the API answers on the VIP from a peer", 30, || {
        lab.status_via_vip(observer).is_some()
    });
    eprintln!("now lvip{third}");
    step("done");
}
