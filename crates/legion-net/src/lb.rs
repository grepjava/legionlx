//! Service load balancing with Linux nftables (DESIGN.md §5.4), in the
//! dedicated table `inet legion_svc`.
//!
//! Each balanced service gets per-`(proto, target)` DNAT chains with round-robin
//! distribution (`numgen inc mod N map { ... }`) across its ready tasks,
//! referenced from `prerouting` (for pod VIP traffic, load balancer addresses,
//! and published host ports) and `output` (for host-originated VIP and load
//! balancer traffic).
//!
//! Traffic translated by a service rule is marked with [`SVC_MARK_BIT`].
//! In `postrouting`:
//! - Hairpin NAT rewrites pod-to-pod service traffic on the same node to the
//!   bridge gateway so replies return through conntrack.
//! - Outbound NAT masquerades pod traffic leaving the egress interface for
//!   destinations outside the cluster pod network.
//! - Mesh SNAT rewrites non-pod traffic (e.g. external published ports) routed
//!   to remote nodes' pods over `wg0` so replies return through this node.
//!
//! Readiness changes update the table atomically via `nft -f -`, leaving
//! established connections to draining tasks alive (soft drain). When a task
//! stops running altogether, its conntrack entries are deleted so clients fail
//! fast instead of waiting on a dead backend.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

use legion_sys::{Ipv4Net, Sys};

use crate::{BRIDGE, CLUSTER_POD_CIDR, CLUSTER_POD_CIDR6, PodNetwork, mesh, v6};

pub const FAMILY: &str = "inet";
pub const TABLE: &str = "legion_svc";
/// Bit in `meta mark` marking packets DNAT'd by a service/published-port rule
/// (used by hairpin NAT and network policy ingress).
pub(crate) const SVC_MARK_BIT: &str = "0x2";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Proto {
    Tcp,
    Udp,
}

impl Proto {
    pub fn as_str(self) -> &'static str {
        match self {
            Proto::Tcp => "tcp",
            Proto::Udp => "udp",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Port {
    pub proto: Proto,
    /// On the VIP.
    pub port: u16,
    /// On the tasks.
    pub target: u16,
    /// On every address of the node, if published.
    pub published: Option<u16>,
}

/// This node's role for a service's floating load balancer address.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LbRole {
    /// Primary holder: assigns `<address>/32` on the balancer/egress interface
    /// and announces it via gratuitous ARP.
    Primary,
    /// Eligible standby node: does not assign the address while another node
    /// is primary, and reports `backup` in heartbeats.
    Backup,
}

impl LbRole {
    pub fn as_str(self) -> &'static str {
        match self {
            LbRole::Primary => "master",
            LbRole::Backup => "backup",
        }
    }
}

/// A service as load balancing sees it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Service {
    /// Stable and unique: names the service's nftables chains.
    pub uid: String,
    pub vip: Option<Ipv4Addr>,
    pub ports: Vec<Port>,
    /// Tasks that take new connections.
    pub ready: Vec<Ipv4Addr>,
    /// Tasks that run, ready or not: their connections are left alone.
    pub alive: Vec<Ipv4Addr>,
    /// Its floating address on the nodes' network, if it has one: its ports
    /// answer there on the node holding it.
    pub address: Option<Ipv4Addr>,
    /// Whether this node is the primary holder or a standby for `address`.
    pub lb_role: Option<LbRole>,
}

impl Service {
    fn chain_name(&self, proto: Proto, target: u16, v6: bool) -> String {
        let fam = if v6 { "v6" } else { "v4" };
        format!("s{}_{}_{}_{fam}", self.uid, proto.as_str(), target)
    }

    fn balanced(&self) -> bool {
        !self.ports.is_empty()
            && (self.vip.is_some()
                || self.address.is_some()
                || self.ports.iter().any(|p| p.published.is_some()))
    }
}

/// Addresses and their IPv6 twins, sorted.
pub(crate) fn dual(addrs: &[Ipv4Addr]) -> Vec<IpAddr> {
    let mut all: Vec<IpAddr> = addrs
        .iter()
        .flat_map(|&ip| [Some(IpAddr::V4(ip)), v6(ip).map(IpAddr::V6)])
        .flatten()
        .collect();
    all.sort();
    all.dedup();
    all
}

/// Where this node's traffic leaves it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Exits<'a> {
    /// The interface of the default route.
    pub egress: Option<&'a str>,
    /// The mesh interface to other nodes.
    pub mesh: Option<&'a str>,
    /// Where published ports are reached: the node's own interfaces.
    pub published: &'a [String],
    /// Where load balancer addresses are held; the egress interface if unset.
    pub balancer: Option<&'a str>,
}

/// Whether published ports should be reached through `interface`: every host
/// interface except loopback, the pod bridge(s), pods' host veths, and the mesh.
pub fn publishes_on(interface: &str) -> bool {
    !(interface.starts_with("lo")
        || interface == BRIDGE
        || interface.starts_with("lp")
        || interface == "legionlocal0"
        || interface.starts_with("ll")
        || interface == crate::mesh::INTERFACE)
}

fn sorted_v4(addrs: &[Ipv4Addr]) -> Vec<Ipv4Addr> {
    let mut v = addrs.to_vec();
    v.sort();
    v.dedup();
    v
}

fn sorted_v6(addrs: &[Ipv4Addr]) -> Vec<Ipv6Addr> {
    let mut v: Vec<Ipv6Addr> = addrs.iter().filter_map(|&ip| v6(ip)).collect();
    v.sort();
    v.dedup();
    v
}

fn write_dnat_v4(r: &mut String, proto: Proto, target: u16, ready: &[Ipv4Addr]) {
    let p = proto.as_str();
    match ready {
        [] => {}
        [only] => {
            let _ = writeln!(
                r,
                "        meta l4proto {p} meta mark set meta mark | {SVC_MARK_BIT} dnat ip to {only}:{target}"
            );
        }
        many => {
            let elems: Vec<String> = many
                .iter()
                .enumerate()
                .map(|(i, ip)| format!("{i} : {ip}"))
                .collect();
            let _ = writeln!(
                r,
                "        meta l4proto {p} meta mark set meta mark | {SVC_MARK_BIT} dnat ip to numgen inc mod {} map {{ {} }} : {target}",
                many.len(),
                elems.join(", ")
            );
        }
    }
}

fn write_dnat_v6(r: &mut String, proto: Proto, target: u16, ready: &[Ipv6Addr]) {
    let p = proto.as_str();
    match ready {
        [] => {}
        [only] => {
            let _ = writeln!(
                r,
                "        meta l4proto {p} meta mark set meta mark | {SVC_MARK_BIT} dnat ip6 to [{only}]:{target}"
            );
        }
        many => {
            let elems: Vec<String> = many
                .iter()
                .enumerate()
                .map(|(i, ip)| format!("{i} : {ip}"))
                .collect();
            let _ = writeln!(
                r,
                "        meta l4proto {p} meta mark set meta mark | {SVC_MARK_BIT} dnat ip6 to numgen inc mod {} map {{ {} }} : {target}",
                many.len(),
                elems.join(", ")
            );
        }
    }
}

/// The complete atomic nftables script for `table inet legion_svc`.
pub fn rules(services: &[Service], subnet: Ipv4Net, exits: Exits) -> String {
    let egress = exits.egress;
    let net = PodNetwork::new(subnet);
    let local = format!("{}/{}", subnet.network(), subnet.prefix);
    let cluster = format!("{}/{}", CLUSTER_POD_CIDR.network(), CLUSTER_POD_CIDR.prefix);
    let (local6, cluster6) = (net.subnet6(), CLUSTER_POD_CIDR6);

    let mut r = String::new();
    let _ = writeln!(r, "add table {FAMILY} {TABLE}");
    let _ = writeln!(r, "flush table {FAMILY} {TABLE}");
    let _ = writeln!(r, "table {FAMILY} {TABLE} {{");

    // 1. Per-service backend DNAT chains (deduplicated per (uid, proto, target)).
    let mut emitted_chains = BTreeSet::new();
    for s in services.iter().filter(|s| s.balanced()) {
        let ready4 = sorted_v4(&s.ready);
        let ready6 = sorted_v6(&s.ready);
        for p in &s.ports {
            let c4 = s.chain_name(p.proto, p.target, false);
            if emitted_chains.insert(c4.clone()) {
                let _ = writeln!(r, "    chain {c4} {{");
                write_dnat_v4(&mut r, p.proto, p.target, &ready4);
                let _ = writeln!(r, "    }}");
            }
            let needs_v6 = s.vip.and_then(v6).is_some()
                || (p.published.is_some() && !exits.published.is_empty());
            if needs_v6 {
                let c6 = s.chain_name(p.proto, p.target, true);
                if emitted_chains.insert(c6.clone()) {
                    let _ = writeln!(r, "    chain {c6} {{");
                    write_dnat_v6(&mut r, p.proto, p.target, &ready6);
                    let _ = writeln!(r, "    }}");
                }
            }
        }
    }

    // 2. prerouting: VIPs, LB addresses, and published ports.
    let _ = writeln!(r, "    chain prerouting {{");
    let _ = writeln!(
        r,
        "        type nat hook prerouting priority dstnat; policy accept;"
    );
    let pub_ifaces = if exits.published.is_empty() {
        None
    } else if exits.published.len() == 1 {
        Some(format!("\"{}\"", exits.published[0]))
    } else {
        let quoted: Vec<String> = exits.published.iter().map(|i| format!("\"{i}\"")).collect();
        Some(format!("{{ {} }}", quoted.join(", ")))
    };
    for s in services.iter().filter(|s| s.balanced()) {
        for p in &s.ports {
            let proto = p.proto.as_str();
            let c4 = s.chain_name(p.proto, p.target, false);
            let c6 = s.chain_name(p.proto, p.target, true);
            if let Some(vip) = s.vip {
                let _ = writeln!(
                    r,
                    "        ip daddr {vip} {proto} dport {} jump {c4}",
                    p.port
                );
                if let Some(vip6) = v6(vip) {
                    let _ = writeln!(
                        r,
                        "        ip6 daddr {vip6} {proto} dport {} jump {c6}",
                        p.port
                    );
                }
            }
            if let (Some(addr), Some(ext)) = (s.address, exits.balancer.or(egress)) {
                let _ = writeln!(
                    r,
                    "        iifname \"{ext}\" ip daddr {addr} {proto} dport {} jump {c4}",
                    p.port
                );
            }
            if let (Some(published), Some(ifaces)) = (p.published, &pub_ifaces) {
                let _ = writeln!(
                    r,
                    "        iifname {ifaces} meta nfproto ipv4 fib daddr type local {proto} dport {published} jump {c4}"
                );
                let _ = writeln!(
                    r,
                    "        iifname {ifaces} meta nfproto ipv6 fib daddr type local {proto} dport {published} jump {c6}"
                );
            }
        }
    }
    let _ = writeln!(r, "    }}");

    // 3. output: host-originated connections to service VIPs and LB addresses.
    let _ = writeln!(r, "    chain output {{");
    let _ = writeln!(
        r,
        "        type nat hook output priority -100; policy accept;"
    );
    for s in services.iter().filter(|s| s.balanced()) {
        for p in &s.ports {
            let proto = p.proto.as_str();
            let c4 = s.chain_name(p.proto, p.target, false);
            let c6 = s.chain_name(p.proto, p.target, true);
            if let Some(vip) = s.vip {
                let _ = writeln!(
                    r,
                    "        ip daddr {vip} {proto} dport {} jump {c4}",
                    p.port
                );
                if let Some(vip6) = v6(vip) {
                    let _ = writeln!(
                        r,
                        "        ip6 daddr {vip6} {proto} dport {} jump {c6}",
                        p.port
                    );
                }
            }
            if let Some(addr) = s.address {
                let _ = writeln!(
                    r,
                    "        ip daddr {addr} {proto} dport {} jump {c4}",
                    p.port
                );
            }
        }
    }
    let _ = writeln!(r, "    }}");

    // 4. postrouting: hairpin NAT, outbound pod masquerade, and mesh SNAT.
    let _ = writeln!(r, "    chain postrouting {{");
    let _ = writeln!(
        r,
        "        type nat hook postrouting priority srcnat; policy accept;"
    );
    let _ = writeln!(
        r,
        "        oifname \"{BRIDGE}\" ip saddr {local} ip daddr {local} meta mark & {SVC_MARK_BIT} == {SVC_MARK_BIT} snat ip to {}",
        net.gateway()
    );
    let _ = writeln!(
        r,
        "        oifname \"{BRIDGE}\" ip6 saddr {local6} ip6 daddr {local6} meta mark & {SVC_MARK_BIT} == {SVC_MARK_BIT} snat ip6 to {}",
        net.gateway6()
    );
    if let Some(ext) = egress {
        let _ = writeln!(
            r,
            "        oifname \"{ext}\" ip saddr {local} ip daddr != {cluster} masquerade"
        );
    }
    if let Some(wg) = exits.mesh {
        let _ = writeln!(
            r,
            "        oifname \"{wg}\" ip saddr != {cluster} ip daddr {cluster} masquerade"
        );
        if let Some(own) = mesh::underlay_addr6(subnet) {
            let _ = writeln!(
                r,
                "        oifname \"{wg}\" ip6 saddr != {cluster6} ip6 daddr {cluster6} snat ip6 to {own}"
            );
        }
    }
    let _ = writeln!(r, "    }}");
    let _ = writeln!(r, "}}");
    r
}

/// Extracts all ready backend IP addresses (IPv4 and IPv6) programmed for
/// service `uid` in an `inet legion_svc` table script. Useful for inspection
/// and tests.
pub fn backends_in_table(table: &str, uid: &str) -> Vec<IpAddr> {
    let prefix = format!("chain s{uid}_");
    let mut in_chain = false;
    let mut found = Vec::new();
    for line in table.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with(&prefix) && trimmed.ends_with('{') {
            in_chain = true;
            continue;
        }
        if in_chain {
            if trimmed == "}" {
                in_chain = false;
                continue;
            }
            if let Some((_, rest)) = trimmed.split_once("map {")
                && let Some((inside, _)) = rest.split_once('}')
            {
                for entry in inside.split(',') {
                    if let Some((_, addr)) = entry.split_once(':')
                        && let Ok(ip) = addr.trim().parse::<IpAddr>()
                    {
                        found.push(ip);
                    }
                }
            } else if let Some((_, rest)) = trimmed.split_once("dnat ip to ") {
                if let Some((addr, _)) = rest.rsplit_once(':')
                    && let Ok(ip) = addr.trim().parse::<Ipv4Addr>()
                {
                    found.push(IpAddr::V4(ip));
                }
            } else if let Some((_, rest)) = trimmed.split_once("dnat ip6 to [")
                && let Some((addr, _)) = rest.split_once(']')
                && let Ok(ip) = addr.trim().parse::<Ipv6Addr>()
            {
                found.push(IpAddr::V6(ip));
            }
        }
    }
    found.sort();
    found.dedup();
    found
}

/// Keeps `table inet legion_svc`, floating load balancer addresses, and
/// conntrack state in line with services, doing only what changed.
#[derive(Debug, Default)]
pub struct LoadBalancer {
    loaded: Option<String>,
    /// Tasks of balanced services last time, ready or draining, with their
    /// IPv6 twins: when one goes away, its conntrack entries are deleted.
    backends: BTreeSet<IpAddr>,
    /// Floating load balancer addresses tracked on this node: `addr -> (iface, role)`.
    vips: BTreeMap<Ipv4Addr, (String, LbRole)>,
}

impl LoadBalancer {
    pub fn apply(
        &mut self,
        sys: &dyn Sys,
        services: &[Service],
        subnet: Ipv4Net,
        exits: Exits,
    ) -> legion_sys::Result<()> {
        let script = rules(services, subnet, exits);
        if self.loaded.as_ref() != Some(&script) {
            self.loaded = None;
            sys.nft_apply(&script)?;
            self.loaded = Some(script);
        }

        // Load balancer addresses: assign `/32` + gratuitous ARP when this
        // node is Primary, remove when stepping down or moving interfaces.
        let wanted: BTreeMap<Ipv4Addr, (String, LbRole)> = match exits.balancer.or(exits.egress) {
            Some(ext) => services
                .iter()
                .filter_map(|s| Some((s.address?, (ext.to_owned(), s.lb_role?))))
                .collect(),
            None => BTreeMap::new(),
        };
        for (addr, (iface, role)) in &self.vips.clone() {
            let keep_assigned = wanted
                .get(addr)
                .is_some_and(|(i, r)| i == iface && *r == LbRole::Primary);
            if *role == LbRole::Primary && !keep_assigned {
                sys.vip_remove(iface, *addr)?;
            }
            if !wanted.contains_key(addr) || wanted.get(addr).is_some_and(|(i, _)| i != iface) {
                self.vips.remove(addr);
            }
        }
        for (addr, (iface, role)) in wanted {
            let prev = self.vips.get(&addr).cloned();
            if prev != Some((iface.clone(), role)) {
                match role {
                    LbRole::Primary => sys.vip_add(&iface, addr)?,
                    LbRole::Backup => {
                        if prev.as_ref().is_some_and(|(_, r)| *r == LbRole::Primary) {
                            sys.vip_remove(&iface, addr)?;
                        }
                    }
                }
                self.vips.insert(addr, (iface, role));
            }
        }

        // Backends that no longer run anywhere. A task of any service,
        // balanced or not, keeps its connections while alive; once gone,
        // its conntrack entries are removed so clients fail fast.
        let live: BTreeSet<IpAddr> = services
            .iter()
            .flat_map(|s| dual(&s.alive).into_iter().chain(dual(&s.ready)))
            .collect();
        let backends: BTreeSet<IpAddr> = services
            .iter()
            .filter(|s| s.balanced())
            .flat_map(|s| dual(&s.alive).into_iter().chain(dual(&s.ready)))
            .chain(self.backends.intersection(&live).copied())
            .collect();
        let gone: BTreeSet<IpAddr> = self.backends.difference(&backends).copied().collect();
        for addr in gone {
            sys.conntrack_delete_ip(addr)?;
        }
        // Only now: if conntrack deletion failed, the next pass finds them gone again.
        self.backends = backends;
        Ok(())
    }

    /// Floating load balancer addresses tracked on this node, with their
    /// interface and role (`Primary` or `Backup`), for heartbeats to report.
    pub fn held(&self) -> Vec<(Ipv4Addr, String, LbRole)> {
        self.vips
            .iter()
            .map(|(addr, (iface, role))| (*addr, iface.clone(), *role))
            .collect()
    }

    /// Forgets what nftables holds, after a pass failed, so the next applies
    /// everything again; tracked backends stay so dead flows are still cleaned.
    pub fn forget(&mut self) {
        self.loaded = None;
    }
}

#[cfg(test)]
mod tests {
    use legion_sys::FakeSys;

    use super::*;

    fn ip(s: &str) -> Ipv4Addr {
        s.parse().unwrap()
    }

    fn web(ready: &[&str], alive: &[&str]) -> Service {
        Service {
            uid: "0000000000000007".into(),
            vip: Some(ip("10.201.0.1")),
            ports: vec![
                Port {
                    proto: Proto::Tcp,
                    port: 80,
                    target: 8080,
                    published: Some(30080),
                },
                Port {
                    proto: Proto::Udp,
                    port: 53,
                    target: 5353,
                    published: None,
                },
            ],
            ready: ready.iter().map(|s| ip(s)).collect(),
            alive: alive.iter().map(|s| ip(s)).collect(),
            address: None,
            lb_role: None,
        }
    }

    #[test]
    fn rules_cover_vips_published_hairpin_egress_and_mesh() {
        let subnet = "10.200.3.0/24".parse().unwrap();
        let pub_ifs = vec!["eth0".to_owned(), "eth1".to_owned()];
        let exits = Exits {
            egress: Some("eth0"),
            mesh: Some("wg0"),
            published: &pub_ifs,
            balancer: None,
        };
        let mut svc = web(&["10.200.3.2", "10.200.3.3"], &["10.200.3.2", "10.200.3.3"]);
        svc.address = Some(ip("192.0.2.50"));
        svc.lb_role = Some(LbRole::Primary);

        let text = rules(&[svc], subnet, exits);
        assert!(text.contains("add table inet legion_svc"), "{text}");
        assert!(text.contains("flush table inet legion_svc"), "{text}");
        assert!(
            text.contains("numgen inc mod 2 map { 0 : 10.200.3.2, 1 : 10.200.3.3 } : 8080"),
            "{text}"
        );
        assert!(
            text.contains(
                "numgen inc mod 2 map { 0 : fd00:10:200:3::2, 1 : fd00:10:200:3::3 } : 8080"
            ),
            "{text}"
        );
        assert!(
            text.contains("ip daddr 10.201.0.1 tcp dport 80 jump s0000000000000007_tcp_8080_v4"),
            "{text}"
        );
        assert!(
            text.contains(
                "ip6 daddr fd00:10:201::1 tcp dport 80 jump s0000000000000007_tcp_8080_v6"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "iifname \"eth0\" ip daddr 192.0.2.50 tcp dport 80 jump s0000000000000007_tcp_8080_v4"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "iifname { \"eth0\", \"eth1\" } meta nfproto ipv4 fib daddr type local tcp dport 30080 jump s0000000000000007_tcp_8080_v4"
            ),
            "{text}"
        );
        assert!(
            text.contains(
                "oifname \"eth0\" ip saddr 10.200.3.0/24 ip daddr != 10.200.0.0/16 masquerade"
            ),
            "{text}"
        );
        assert!(
            text.contains("oifname \"legion0\" ip saddr 10.200.3.0/24 ip daddr 10.200.3.0/24 meta mark & 0x2 == 0x2 snat ip to 10.200.3.1"),
            "{text}"
        );
        assert!(
            text.contains(
                "oifname \"wg0\" ip saddr != 10.200.0.0/16 ip daddr 10.200.0.0/16 masquerade"
            ),
            "{text}"
        );
        assert!(
            text.contains("oifname \"wg0\" ip6 saddr != fd00:10:200::/48 ip6 daddr fd00:10:200::/48 snat ip6 to fd00:100:64::3:1"),
            "{text}"
        );
        assert_eq!(
            backends_in_table(&text, "0000000000000007"),
            dual(&[ip("10.200.3.2"), ip("10.200.3.3")])
        );
    }

    #[test]
    fn apply_is_idempotent_drains_softly_and_kills_dead_conntrack() {
        let sys = FakeSys::new();
        let subnet = "10.200.3.0/24".parse().unwrap();
        let pub_ifs = vec!["eth0".to_owned()];
        let exits = Exits {
            egress: Some("eth0"),
            mesh: None,
            published: &pub_ifs,
            balancer: None,
        };
        let mut lb = LoadBalancer::default();

        let s1 = web(&["10.200.3.2", "10.200.3.3"], &["10.200.3.2", "10.200.3.3"]);
        lb.apply(&sys, std::slice::from_ref(&s1), subnet, exits)
            .unwrap();
        assert_eq!(sys.nft_scripts().len(), 1);
        // Unchanged: no nft reload.
        lb.apply(&sys, &[s1], subnet, exits).unwrap();
        assert_eq!(sys.nft_scripts().len(), 1);

        // 10.200.3.3 stops being ready, still alive (soft drain): table updates,
        // conntrack untouched.
        let draining = web(&["10.200.3.2"], &["10.200.3.2", "10.200.3.3"]);
        lb.apply(&sys, &[draining], subnet, exits).unwrap();
        assert_eq!(sys.nft_scripts().len(), 2);
        assert!(sys.conntrack_killed().is_empty());

        // 10.200.3.3 exits: both its IPv4 and IPv6 conntrack flows are killed.
        let gone = web(&["10.200.3.2"], &["10.200.3.2"]);
        lb.apply(&sys, &[gone], subnet, exits).unwrap();
        let killed = sys.conntrack_killed();
        assert!(killed.contains(&IpAddr::V4(ip("10.200.3.3"))));
        assert!(killed.contains(&IpAddr::V6(v6(ip("10.200.3.3")).unwrap())));
    }

    #[test]
    fn load_balancer_vip_assigns_on_primary_and_releases_on_backup() {
        let sys = FakeSys::new();
        let subnet = "10.200.3.0/24".parse().unwrap();
        let exits = Exits {
            egress: Some("eth0"),
            mesh: None,
            published: &[],
            balancer: Some("eth1"),
        };
        let mut lb = LoadBalancer::default();
        let addr = ip("192.0.2.50");

        let mut svc = web(&["10.200.3.2"], &["10.200.3.2"]);
        svc.address = Some(addr);
        svc.lb_role = Some(LbRole::Primary);

        lb.apply(&sys, &[svc.clone()], subnet, exits).unwrap();
        assert!(sys.vip_has("eth1", addr).unwrap());
        assert_eq!(lb.held(), vec![(addr, "eth1".into(), LbRole::Primary)]);

        // Step down to Backup: address removed, role tracked as Backup.
        svc.lb_role = Some(LbRole::Backup);
        lb.apply(&sys, &[svc.clone()], subnet, exits).unwrap();
        assert!(!sys.vip_has("eth1", addr).unwrap());
        assert_eq!(lb.held(), vec![(addr, "eth1".into(), LbRole::Backup)]);

        // Service removed: no longer tracked.
        lb.apply(&sys, &[], subnet, exits).unwrap();
        assert!(lb.held().is_empty());
    }

    #[test]
    fn publishes_on_filters_internal_interfaces() {
        assert!(publishes_on("eth0"));
        assert!(publishes_on("enp1s0"));
        assert!(!publishes_on("lo"));
        assert!(!publishes_on("legion0"));
        assert!(!publishes_on("lp000000000001"));
        assert!(!publishes_on("legionlocal0"));
        assert!(!publishes_on("ll000000000001"));
        assert!(!publishes_on("wg0"));
    }

    #[test]
    fn generated_ruleset_passes_kernel_nft_check() {
        let subnet = "10.200.3.0/24".parse().unwrap();
        let pub_ifs = vec!["eth0".to_owned(), "eth1".to_owned()];
        let exits = Exits {
            egress: Some("eth0"),
            mesh: Some("wg0"),
            published: &pub_ifs,
            balancer: Some("eth0"),
        };
        let mut s1 = web(&["10.200.3.2", "10.200.3.3"], &["10.200.3.2", "10.200.3.3"]);
        s1.address = Some(ip("192.0.2.50"));
        s1.lb_role = Some(LbRole::Primary);
        let s2 = Service {
            uid: "0000000000000008".into(),
            vip: Some(ip("10.201.0.2")),
            ports: vec![Port {
                proto: Proto::Tcp,
                port: 443,
                target: 8443,
                published: None,
            }],
            ready: vec![],
            alive: vec![],
            address: None,
            lb_role: None,
        };
        let script = rules(&[s1, s2], subnet, exits);
        let Ok(mut child) = std::process::Command::new("unshare")
            .args(["-U", "-r", "-n", "nft", "-f", "-"])
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .stderr(std::process::Stdio::piped())
            .spawn()
        else {
            return;
        };
        use std::io::Write as _;
        child
            .stdin
            .take()
            .unwrap()
            .write_all(script.as_bytes())
            .unwrap();
        let out = child.wait_with_output().unwrap();
        if !out.status.success() {
            let stderr = String::from_utf8_lossy(&out.stderr);
            if stderr.contains("Operation not permitted")
                || stderr.contains("unshare failed")
                || stderr.contains("No such file")
            {
                return;
            }
            panic!("nft rejected legion_svc ruleset:\n{stderr}\n--- script ---\n{script}");
        }
    }
}
