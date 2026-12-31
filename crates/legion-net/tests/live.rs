//! Live Linux networking tests (`ip`, `netns`, `veth`, `bridge`, `nftables`).
//!
//! Run inside a throwaway network namespace with `CAP_NET_ADMIN`:
//!
//! ```sh
//! unshare -U -r -n --mount cargo test -p legion-net --test live -- --ignored --test-threads=1
//! ```

use std::collections::BTreeMap;
use std::net::Ipv4Addr;

use legion_net::lb::{Exits, LoadBalancer, Port, Proto, Service};
use legion_net::policy::{Allow, Egress, Guard, Policy, Target};
use legion_net::{BRIDGE, PodNetwork};
use legion_sys::{Shell, Sys};

#[test]
#[ignore = "needs root or an isolated network namespace with CAP_NET_ADMIN"]
fn linux_bridge_veth_lb_and_policy_apply_cleanly() {
    let sys = Shell::new();
    let subnet = "10.200.7.0/24".parse().unwrap();
    let net = PodNetwork::new(subnet);
    net.ensure_bridge(&sys).unwrap();
    net.ensure_bridge(&sys).unwrap();

    let pid = std::process::id();
    let ns_a = format!("lnetpod{pid}a");
    let ns_b = format!("lnetpod{pid}b");
    sys.netns_create(&ns_a).unwrap();
    sys.netns_create(&ns_b).unwrap();

    let ip_a = Ipv4Addr::new(10, 200, 7, 2);
    let ip_b = Ipv4Addr::new(10, 200, 7, 3);
    net.attach(&sys, "00000000000000a1", &ns_a, ip_a).unwrap();
    net.attach(&sys, "00000000000000b2", &ns_b, ip_b).unwrap();

    let mut lb = LoadBalancer::default();
    let svc = Service {
        uid: "00000000000000aa".into(),
        vip: Some(Ipv4Addr::new(10, 201, 0, 1)),
        ports: vec![Port {
            proto: Proto::Tcp,
            port: 80,
            target: 8080,
            published: None,
        }],
        ready: vec![ip_a, ip_b],
        alive: vec![ip_a, ip_b],
        address: None,
        lb_role: None,
    };
    lb.apply(
        &sys,
        &[svc],
        subnet,
        Exits {
            egress: None,
            mesh: None,
            published: &[],
            balancer: None,
        },
    )
    .unwrap();
    assert!(
        !sys.nft_list_table("inet", legion_net::lb::TABLE)
            .unwrap()
            .is_empty()
    );

    let mut pol = Policy::default();
    let mut tables = BTreeMap::new();
    tables.insert("ns1".into(), vec![ip_a, ip_b]);
    let g = Guard {
        interface: net.host_interface("00000000000000a1"),
        ip: ip_a,
        open: false,
        allowed: vec![Allow {
            table: "ns1".into(),
            ports: vec![(Proto::Tcp, 8080)],
        }],
        vips: vec![(Ipv4Addr::new(10, 201, 0, 1), Proto::Tcp, 80)],
        egress: Some(vec![Egress {
            to: Target::Table("ns1".into()),
            ports: vec![],
        }]),
    };
    pol.apply(&sys, &[g], &tables, net.gateway(), legion_net::SERVICE_CIDR)
        .unwrap();
    assert!(
        !sys.nft_list_table("inet", legion_net::policy::TABLE)
            .unwrap()
            .is_empty()
    );

    // Cleanup.
    let _ = sys.nft_delete_table("inet", legion_net::lb::TABLE);
    let _ = sys.nft_delete_table("inet", legion_net::policy::TABLE);
    let _ = sys.nft_delete_table("bridge", legion_net::policy::ANTISPOOF_TABLE);
    let _ = net.detach(&sys, "00000000000000a1");
    let _ = net.detach(&sys, "00000000000000b2");
    let _ = sys.netns_delete(&ns_a);
    let _ = sys.netns_delete(&ns_b);
    let _ = sys.interface_destroy(BRIDGE);
}

/// Whether `ip` answers one ping, from the host or from inside `netns`.
fn answers(netns: Option<&str>, ip: Ipv4Addr) -> bool {
    let ip = ip.to_string();
    let mut args = netns.map_or(vec![], |n| vec!["ip", "netns", "exec", n]);
    args.extend(["ping", "-c1", "-W1", &ip]);
    std::process::Command::new(args[0])
        .args(&args[1..])
        .output()
        .unwrap()
        .status
        .success()
}

/// A pod given the address of one just gone is reached at once, by the host
/// and by another pod that both spoke to the old one.
#[test]
#[ignore = "needs root or an isolated network namespace with CAP_NET_ADMIN"]
fn a_reused_address_answers_at_once() {
    let sys = Shell::new();
    let net = PodNetwork::new("10.88.9.0/24".parse().unwrap())
        .named("lnetreuse0", "lr")
        .unwrap();
    net.ensure_bridge(&sys).unwrap();
    // A bridge takes its lowest member's Ethernet address unless given one,
    // and the host forgets its neighbors when that changes: hold it still.
    sys.interface_set_ether("lnetreuse0", "02:00:00:00:00:01")
        .unwrap();

    let pid = std::process::id();
    let [peer, old, new] = ["p", "o", "n"].map(|n| format!("lnetreuse{pid}{n}"));
    for ns in [&peer, &old, &new] {
        sys.netns_create(ns).unwrap();
    }
    let ip = Ipv4Addr::new(10, 88, 9, 3);
    net.attach(&sys, "00000000000000c1", &peer, Ipv4Addr::new(10, 88, 9, 2))
        .unwrap();
    net.attach(&sys, "00000000000000c2", &old, ip).unwrap();
    let before = (0..5).any(|_| answers(None, ip)) && (0..5).any(|_| answers(Some(&peer), ip));

    net.detach(&sys, "00000000000000c2").unwrap();
    sys.netns_delete(&old).unwrap();
    net.attach(&sys, "00000000000000c3", &new, ip).unwrap();
    // Two tries, for the new link to come up; a stale entry outlasts many.
    let host = (0..2).any(|_| answers(None, ip));
    let pod = (0..2).any(|_| answers(Some(&peer), ip));

    for id in ["00000000000000c1", "00000000000000c3"] {
        net.detach(&sys, id).unwrap();
    }
    for ns in [&peer, &new] {
        sys.netns_delete(ns).unwrap();
    }
    sys.interface_destroy("lnetreuse0").unwrap();
    assert!(before, "the first pod answers");
    assert!(host, "the host reaches the next pod");
    assert!(pod, "another pod reaches the next pod");
}
