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
