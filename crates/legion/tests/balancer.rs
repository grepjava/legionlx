//! A service's load balancer address on three nodes (DESIGN.md §5.4): its
//! ports answer at one address of the nodes' network, held by one node as a
//! Linux `/32` VIP, and another takes it over once that node is drained.
//!
//! It drives real daemons, so it is ignored by default and run on the lab
//! of `tests/common` (see there), as root: this host is the manager n1, the
//! first VM the worker n2, the second the manager n3. The address is the
//! .250 of the nodes' network, on the interface holding this host's
//! address (`LEGION_CLUSTER_HOST`), which the VMs share.

mod common;

use common::{Lab, text, wait};

const IMAGE: &str = "docker.io/library/alpine:3.21";
const VHID: u8 = 77;

/// `web`, answering on 8080 with its task's name, at `address` port 80.
fn app(address: &str) -> String {
    format!(
        r#"
apiVersion: legion/v1
kind: Service
metadata: {{ name: web, namespace: default }}
spec:
  replicas: 3
  pod:
    containers:
      - name: web
        image: {IMAGE}
        command: [/bin/busybox, nc, -lk, -p, "8080", -e, /bin/hostname]
        ports: [{{ containerPort: 8080 }}]
        probes:
          readiness: {{ tcp: {{ port: 8080 }}, period: 2s }}
  endpoint:
    ports: [{{ port: 80, targetPort: 8080 }}]
    loadBalancer: {{ address: {address}, vhid: {VHID} }}
"#
    )
}

/// The interface of this host with `addr`, and the network's .250.
fn interface_and_address(addr: &str) -> (String, String) {
    let out = std::process::Command::new("ip")
        .args(["-o", "-4", "addr", "show"])
        .output()
        .unwrap();
    let needle = format!("inet {addr}/");
    for line in text(&out.stdout).lines() {
        if line.contains(&needle) {
            if let Some(iface) = line.split_whitespace().nth(1) {
                let (net, _) = addr.rsplit_once('.').unwrap();
                return (iface.to_owned(), format!("{net}.250"));
            }
        }
    }
    panic!("no interface of this host has {addr}");
}

/// The node whose interface holds the VIP address, if one does.
fn master(lab: &Lab, iface: &str, address: &str) -> Option<String> {
    let needle = format!("inet {address}/");
    let mut found = None;
    for node in ["n1", "n2", "n3"] {
        let out = if node == "n1" {
            std::process::Command::new("ip")
                .args(["-o", "-4", "addr", "show", "dev", iface])
                .output()
                .unwrap()
        } else {
            lab.on(node, &format!("ip -o -4 addr show dev {iface}"))
        };
        if text(&out.stdout).contains(&needle) {
            assert!(found.is_none(), "two masters");
            found = Some(node.to_owned());
        }
    }
    found
}

/// The node `legion lb` says holds web's address, from the nodes' own
/// reports; `-` when none does.
fn held_by(lab: &Lab) -> String {
    lab.ok(&["lb", "-n", "default"])
        .lines()
        .find(|l| l.starts_with("web "))
        .and_then(|l| l.split_whitespace().nth(3))
        .unwrap_or_default()
        .to_owned()
}

#[test]
#[ignore = "needs root, ZFS on Linux and two more nodes; see the module docs"]
fn a_load_balancer_address_answers_and_moves() {
    let mut lab = Lab::from_env();
    let step = |what: &str| eprintln!("--- {what}");
    let (iface, address) = interface_and_address(&lab.host);
    // Every node's daemon is given it, this host's too, through `flags`.
    lab.flags = format!("{} --load-balancer-interface {iface}", lab.flags);

    step("three nodes, and web at a load balancer address");
    lab.three_nodes(&[]);
    let file = lab.dir.join("web.yaml");
    std::fs::write(&file, app(&address)).unwrap();
    lab.ok(&["apply", "-f", file.to_str().unwrap()]);
    let answer = |lab: &Lab| {
        let from = match master(lab, &iface, &address).as_deref() {
            Some("n2") => "n3",
            _ => "n2",
        };
        let out = lab.on(from, &format!("nc -w 5 {address} 80 </dev/null"));
        text(&out.stdout).trim().to_owned()
    };
    wait("web answering at the address", 600, || {
        !answer(&lab).is_empty()
    });

    step("one node holds it");
    let first = master(&lab, &iface, &address).expect("a master");
    eprintln!("held by {first}");
    wait("legion lb saying so", 60, || held_by(&lab) == first);

    step("that node drained: another takes the address over, and web answers on");
    lab.ok(&["node", "drain", &first]);
    wait("another master", 120, || {
        master(&lab, &iface, &address).is_some_and(|m| m != first)
    });
    wait("web answering again", 120, || !answer(&lab).is_empty());
    let second = master(&lab, &iface, &address).expect("a master");
    wait("legion lb saying which", 60, || held_by(&lab) == second);
    lab.ok(&["node", "activate", &first]);

    step("removed, the address is given up everywhere");
    lab.ok(&["delete", "service", "web", "-n", "default"]);
    wait("no master", 120, || {
        master(&lab, &iface, &address).is_none()
    });
}
