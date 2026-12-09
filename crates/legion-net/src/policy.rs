//! Network policy with Linux nftables (DESIGN.md §5.6), in dedicated tables
//! `inet legion_policy` and `bridge legion_antispoof`.
//!
//! - **Anti-spoofing (`table bridge legion_antispoof`)** runs at L2 on each
//!   pod's host `veth` port (`lp…`), dropping any IPv4/IPv6 packet whose source
//!   address is not the pod's own (while allowing ICMPv6 neighbor discovery).
//! - **VIP access control (`table inet legion_policy`, `prerouting` at
//!   priority `-150`, before `dstnat`)** checks VIP destinations before DNAT
//!   rewrites them: allowed `(pod, vip, proto, port)` tuples are marked with
//!   [`VIP_MARK_BIT`] (`0x1`) and accepted; all other VIP destinations from
//!   that pod are dropped.
//! - **Egress and Ingress (`forward` and `input` hooks)** dispatch per-pod via
//!   O(1) `vmap` lookups into separate egress (`eg4_*`/`eg6_*`) and ingress
//!   (`in4_*`/`in6_*`) sub-chains using `return` on allow and `drop` at the
//!   end, so a local pod-to-pod flow must pass both the sender's egress guard
//!   and the receiver's ingress guard. `ct state established,related accept`
//!   handles all return traffic cleanly across bridge and WireGuard mesh hops.
//! - **Source/destination tables** live in named IPv4/IPv6 nftables sets
//!   (`<name>_v4` and `<name>_v6`), updated in place with `nft_replace_set`
//!   when only set membership changes.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::net::{Ipv4Addr, Ipv6Addr};

use legion_sys::{Ipv4Net, Sys};

use crate::lb::{Proto, SVC_MARK_BIT};
use crate::mesh::{UNDERLAY, UNDERLAY6};
use crate::{SERVICE_CIDR6, v6};

pub const FAMILY: &str = "inet";
pub const TABLE: &str = "legion_policy";
pub const ANTISPOOF_FAMILY: &str = "bridge";
pub const ANTISPOOF_TABLE: &str = "legion_antispoof";

/// Bit in `meta mark` marking packets from a pod to one of its allowed VIPs
/// before DNAT rewrites the destination to a backend pod address.
const VIP_MARK_BIT: &str = "0x1";

/// Sources that may reach a pod: a table, on some ports (all if empty).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Allow {
    pub table: String,
    pub ports: Vec<(Proto, u16)>,
}

/// Where a pod may send, on some ports (all if empty).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Egress {
    pub to: Target,
    pub ports: Vec<(Proto, u16)>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Target {
    Any,
    /// A table of tasks, as [`Allow::table`].
    Table(String),
    /// IPv4 addresses (pods reach the outside over IPv4 only).
    Net(Ipv4Net),
}

/// A pod on this node, with what may reach it and what it may reach.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Guard {
    /// Its host end (`lp…`).
    pub interface: String,
    pub ip: Ipv4Addr,
    /// Any task may reach it (its namespace is open).
    pub open: bool,
    /// Who else may, beyond the nodes and translated traffic.
    pub allowed: Vec<Allow>,
    /// The VIP ports it may use; other VIPs are refused at the pod.
    pub vips: Vec<(Ipv4Addr, Proto, u16)>,
    /// Where else it may send, if that is limited; besides these, only
    /// DNS to its gateway.
    pub egress: Option<Vec<Egress>>,
}

fn set_v4_name(table: &str) -> String {
    format!("{table}_v4")
}

fn set_v6_name(table: &str) -> String {
    format!("{table}_v6")
}

fn all_table_names(guards: &[Guard], tables: &BTreeMap<String, Vec<Ipv4Addr>>) -> BTreeSet<String> {
    let mut names: BTreeSet<String> = tables.keys().cloned().collect();
    for g in guards {
        for a in &g.allowed {
            names.insert(a.table.clone());
        }
        if let Some(egress) = &g.egress {
            for e in egress {
                if let Target::Table(t) = &e.to {
                    names.insert(t.clone());
                }
            }
        }
    }
    names
}

fn set_elements(addrs: &[Ipv4Addr]) -> (Vec<String>, Vec<String>) {
    let mut v4s: Vec<Ipv4Addr> = addrs.to_vec();
    v4s.sort();
    v4s.dedup();
    let mut v6s: Vec<Ipv6Addr> = v4s.iter().filter_map(|&ip| v6(ip)).collect();
    v6s.sort();
    v6s.dedup();
    (
        v4s.into_iter().map(|ip| ip.to_string()).collect(),
        v6s.into_iter().map(|ip| ip.to_string()).collect(),
    )
}

/// Renders the complete nftables script (both `inet legion_policy` and
/// `bridge legion_antispoof`) with the current set elements populated.
pub fn rules_with_tables(
    guards: &[Guard],
    tables: &BTreeMap<String, Vec<Ipv4Addr>>,
    gateway: Ipv4Addr,
    services: Ipv4Net,
) -> String {
    render(guards, Some(tables), gateway, services)
}

/// Renders the structural ruleset (without set element contents), used for
/// diffing rule changes separately from set membership updates and for tests.
pub fn rules(guards: &[Guard], gateway: Ipv4Addr, services: Ipv4Net) -> String {
    render(guards, None, gateway, services)
}

fn render(
    guards: &[Guard],
    tables: Option<&BTreeMap<String, Vec<Ipv4Addr>>>,
    gateway: Ipv4Addr,
    services: Ipv4Net,
) -> String {
    let empty_tables = BTreeMap::new();
    let table_map = tables.unwrap_or(&empty_tables);
    let table_names = all_table_names(guards, table_map);
    let gateway6 = v6(gateway);
    let services_net = format!("{}/{}", services.network(), services.prefix);
    let underlay_v4 = format!("{}/{}", UNDERLAY.network(), UNDERLAY.prefix);

    let mut r = String::new();
    let _ = writeln!(r, "add table {FAMILY} {TABLE}");
    let _ = writeln!(r, "flush table {FAMILY} {TABLE}");
    let _ = writeln!(r, "table {FAMILY} {TABLE} {{");

    // 1. Named sets (IPv4 + IPv6 per policy table).
    for name in &table_names {
        let (e4, e6) = tables
            .and_then(|t| t.get(name))
            .map(|addrs| set_elements(addrs))
            .unwrap_or_default();
        let s4 = set_v4_name(name);
        let _ = writeln!(r, "    set {s4} {{");
        let _ = writeln!(r, "        type ipv4_addr");
        let _ = writeln!(r, "        flags interval");
        if !e4.is_empty() {
            let _ = writeln!(r, "        elements = {{ {} }}", e4.join(", "));
        }
        let _ = writeln!(r, "    }}");

        let s6 = set_v6_name(name);
        let _ = writeln!(r, "    set {s6} {{");
        let _ = writeln!(r, "        type ipv6_addr");
        let _ = writeln!(r, "        flags interval");
        if !e6.is_empty() {
            let _ = writeln!(r, "        elements = {{ {} }}", e6.join(", "));
        }
        let _ = writeln!(r, "    }}");
    }

    // 2. Pre-DNAT VIP access control.
    let _ = writeln!(r, "    chain prerouting {{");
    let _ = writeln!(
        r,
        "        type filter hook prerouting priority -150; policy accept;"
    );
    let _ = writeln!(r, "        ct state established,related accept");
    for g in guards {
        let ip = g.ip;
        for &(vip, proto, port) in &g.vips {
            let _ = writeln!(
                r,
                "        ip saddr {ip} ip daddr {vip} {} dport {port} meta mark set meta mark | {VIP_MARK_BIT} accept",
                proto.as_str()
            );
        }
        let _ = writeln!(r, "        ip saddr {ip} ip daddr {services_net} drop");
        if let Some(ip6) = v6(ip) {
            for &(vip, proto, port) in &g.vips {
                if let Some(vip6) = v6(vip) {
                    let _ = writeln!(
                        r,
                        "        ip6 saddr {ip6} ip6 daddr {vip6} {} dport {port} meta mark set meta mark | {VIP_MARK_BIT} accept",
                        proto.as_str()
                    );
                }
            }
            let _ = writeln!(r, "        ip6 saddr {ip6} ip6 daddr {SERVICE_CIDR6} drop");
        }
    }
    let _ = writeln!(r, "    }}");

    // 3. Per-pod egress and ingress sub-chains, plus vmap dispatch chains.
    let mut eg4_map: Vec<(Ipv4Addr, String)> = Vec::new();
    let mut eg6_map: Vec<(Ipv6Addr, String)> = Vec::new();
    let mut in4_map: Vec<(Ipv4Addr, String)> = Vec::new();
    let mut in6_map: Vec<(Ipv6Addr, String)> = Vec::new();

    for (idx, g) in guards.iter().enumerate() {
        let ip6 = v6(g.ip).filter(|_| gateway6.is_some());
        if let Some(egress) = &g.egress {
            let c4 = format!("eg4_{idx}");
            let _ = writeln!(r, "    chain {c4} {{");
            let _ = writeln!(
                r,
                "        meta mark & {VIP_MARK_BIT} == {VIP_MARK_BIT} return"
            );
            let _ = writeln!(
                r,
                "        ip daddr {gateway} meta l4proto {{ tcp, udp }} th dport 53 return"
            );
            for e in egress {
                write_egress_v4(&mut r, e);
            }
            let _ = writeln!(r, "        drop");
            let _ = writeln!(r, "    }}");
            eg4_map.push((g.ip, c4));

            if let (Some(ip6), Some(gw6)) = (ip6, gateway6) {
                let c6 = format!("eg6_{idx}");
                let _ = writeln!(r, "    chain {c6} {{");
                let _ = writeln!(
                    r,
                    "        meta mark & {VIP_MARK_BIT} == {VIP_MARK_BIT} return"
                );
                let _ = writeln!(
                    r,
                    "        ip6 daddr {gw6} meta l4proto {{ tcp, udp }} th dport 53 return"
                );
                for e in egress {
                    write_egress_v6(&mut r, e);
                }
                let _ = writeln!(r, "        drop");
                let _ = writeln!(r, "    }}");
                eg6_map.push((ip6, c6));
            }
        }

        if !g.open {
            let c4 = format!("in4_{idx}");
            let _ = writeln!(r, "    chain {c4} {{");
            let _ = writeln!(
                r,
                "        meta mark & {SVC_MARK_BIT} == {SVC_MARK_BIT} return"
            );
            let _ = writeln!(r, "        ip saddr {{ {gateway}, {underlay_v4} }} return");
            for a in &g.allowed {
                write_ingress_v4(&mut r, a);
            }
            let _ = writeln!(r, "        drop");
            let _ = writeln!(r, "    }}");
            in4_map.push((g.ip, c4));

            if let (Some(ip6), Some(gw6)) = (ip6, gateway6) {
                let c6 = format!("in6_{idx}");
                let _ = writeln!(r, "    chain {c6} {{");
                let _ = writeln!(
                    r,
                    "        meta mark & {SVC_MARK_BIT} == {SVC_MARK_BIT} return"
                );
                let _ = writeln!(r, "        ip6 saddr {{ {gw6}, {UNDERLAY6} }} return");
                for a in &g.allowed {
                    write_ingress_v6(&mut r, a);
                }
                let _ = writeln!(r, "        drop");
                let _ = writeln!(r, "    }}");
                in6_map.push((ip6, c6));
            }
        }
    }

    if !eg4_map.is_empty() {
        let entries: Vec<String> = eg4_map
            .iter()
            .map(|(ip, c)| format!("{ip} : jump {c}"))
            .collect();
        let _ = writeln!(r, "    chain egress_v4 {{");
        let _ = writeln!(r, "        ip saddr vmap {{ {} }}", entries.join(", "));
        let _ = writeln!(r, "    }}");
    }
    if !eg6_map.is_empty() {
        let entries: Vec<String> = eg6_map
            .iter()
            .map(|(ip, c)| format!("{ip} : jump {c}"))
            .collect();
        let _ = writeln!(r, "    chain egress_v6 {{");
        let _ = writeln!(r, "        ip6 saddr vmap {{ {} }}", entries.join(", "));
        let _ = writeln!(r, "    }}");
    }
    if !in4_map.is_empty() {
        let entries: Vec<String> = in4_map
            .iter()
            .map(|(ip, c)| format!("{ip} : jump {c}"))
            .collect();
        let _ = writeln!(r, "    chain ingress_v4 {{");
        let _ = writeln!(r, "        ip daddr vmap {{ {} }}", entries.join(", "));
        let _ = writeln!(r, "    }}");
    }
    if !in6_map.is_empty() {
        let entries: Vec<String> = in6_map
            .iter()
            .map(|(ip, c)| format!("{ip} : jump {c}"))
            .collect();
        let _ = writeln!(r, "    chain ingress_v6 {{");
        let _ = writeln!(r, "        ip6 daddr vmap {{ {} }}", entries.join(", "));
        let _ = writeln!(r, "    }}");
    }

    // 4. input hook (pod -> host traffic, such as DNS to gateway).
    let _ = writeln!(r, "    chain input {{");
    let _ = writeln!(
        r,
        "        type filter hook input priority filter; policy accept;"
    );
    let _ = writeln!(r, "        ct state established,related accept");
    let _ = writeln!(
        r,
        "        icmpv6 type {{ nd-neighbor-solicit, nd-neighbor-advert, nd-router-solicit, nd-router-advert }} accept"
    );
    if !eg4_map.is_empty() {
        let _ = writeln!(r, "        jump egress_v4");
    }
    if !eg6_map.is_empty() {
        let _ = writeln!(r, "        jump egress_v6");
    }
    let _ = writeln!(r, "    }}");

    // 5. forward hook (pod -> pod, pod -> external, mesh -> pod).
    let _ = writeln!(r, "    chain forward {{");
    let _ = writeln!(
        r,
        "        type filter hook forward priority filter; policy accept;"
    );
    let _ = writeln!(r, "        ct state established,related accept");
    let _ = writeln!(
        r,
        "        icmpv6 type {{ nd-neighbor-solicit, nd-neighbor-advert, nd-router-solicit, nd-router-advert }} accept"
    );
    if !eg4_map.is_empty() {
        let _ = writeln!(r, "        jump egress_v4");
    }
    if !eg6_map.is_empty() {
        let _ = writeln!(r, "        jump egress_v6");
    }
    if !in4_map.is_empty() {
        let _ = writeln!(r, "        jump ingress_v4");
    }
    if !in6_map.is_empty() {
        let _ = writeln!(r, "        jump ingress_v6");
    }
    let _ = writeln!(r, "    }}");
    let _ = writeln!(r, "}}");

    // 6. Bridge-level anti-spoofing on each pod's host veth port.
    let _ = writeln!(r, "add table {ANTISPOOF_FAMILY} {ANTISPOOF_TABLE}");
    let _ = writeln!(r, "flush table {ANTISPOOF_FAMILY} {ANTISPOOF_TABLE}");
    let _ = writeln!(r, "table {ANTISPOOF_FAMILY} {ANTISPOOF_TABLE} {{");
    let _ = writeln!(r, "    chain prerouting {{");
    let _ = writeln!(
        r,
        "        type filter hook prerouting priority -300; policy accept;"
    );
    for g in guards {
        let lp = &g.interface;
        let ip = g.ip;
        let _ = writeln!(r, "        iifname \"{lp}\" ip saddr != {ip} drop");
        match v6(ip).filter(|_| gateway6.is_some()) {
            Some(ip6) => {
                let _ = writeln!(
                    r,
                    "        iifname \"{lp}\" icmpv6 type {{ nd-neighbor-solicit, nd-neighbor-advert }} accept"
                );
                let _ = writeln!(r, "        iifname \"{lp}\" ip6 saddr != {ip6} drop");
            }
            None => {
                let _ = writeln!(r, "        iifname \"{lp}\" meta protocol ip6 drop");
            }
        }
    }
    let _ = writeln!(r, "    }}");
    let _ = writeln!(r, "}}");
    r
}

fn write_egress_v4(r: &mut String, e: &Egress) {
    let dest = match &e.to {
        Target::Any => None,
        Target::Table(t) => Some(format!("ip daddr @{}", set_v4_name(t))),
        Target::Net(n) => Some(format!("ip daddr {}/{}", n.network(), n.prefix)),
    };
    if e.ports.is_empty() {
        match dest {
            None => {
                let _ = writeln!(r, "        return");
            }
            Some(d) => {
                let _ = writeln!(r, "        {d} return");
            }
        }
        return;
    }
    for &(proto, port) in &e.ports {
        let p = proto.as_str();
        match &dest {
            None => {
                let _ = writeln!(r, "        {p} dport {port} return");
            }
            Some(d) => {
                let _ = writeln!(r, "        {d} {p} dport {port} return");
            }
        }
    }
}

fn write_egress_v6(r: &mut String, e: &Egress) {
    let dest = match &e.to {
        Target::Any => None,
        Target::Table(t) => Some(format!("ip6 daddr @{}", set_v6_name(t))),
        Target::Net(_) => return,
    };
    if e.ports.is_empty() {
        match dest {
            None => {
                let _ = writeln!(r, "        return");
            }
            Some(d) => {
                let _ = writeln!(r, "        {d} return");
            }
        }
        return;
    }
    for &(proto, port) in &e.ports {
        let p = proto.as_str();
        match &dest {
            None => {
                let _ = writeln!(r, "        {p} dport {port} return");
            }
            Some(d) => {
                let _ = writeln!(r, "        {d} {p} dport {port} return");
            }
        }
    }
}

fn write_ingress_v4(r: &mut String, a: &Allow) {
    let set = set_v4_name(&a.table);
    if a.ports.is_empty() {
        let _ = writeln!(r, "        ip saddr @{set} return");
        return;
    }
    for &(proto, port) in &a.ports {
        let _ = writeln!(
            r,
            "        ip saddr @{set} {} dport {port} return",
            proto.as_str()
        );
    }
}

fn write_ingress_v6(r: &mut String, a: &Allow) {
    let set = set_v6_name(&a.table);
    if a.ports.is_empty() {
        let _ = writeln!(r, "        ip6 saddr @{set} return");
        return;
    }
    for &(proto, port) in &a.ports {
        let _ = writeln!(
            r,
            "        ip6 saddr @{set} {} dport {port} return",
            proto.as_str()
        );
    }
}

/// Keeps `table inet legion_policy` and `table bridge legion_antispoof` in
/// line with guards and tables, updating only sets when rules are unchanged.
#[derive(Debug, Default)]
pub struct Policy {
    loaded: Option<String>,
    sets: BTreeMap<String, (Vec<String>, Vec<String>)>,
}

impl Policy {
    /// Loads `guards`' rules and sets `tables`, the source/destination sets
    /// they name (with their IPv6 twins).
    pub fn apply(
        &mut self,
        sys: &dyn Sys,
        guards: &[Guard],
        tables: &BTreeMap<String, Vec<Ipv4Addr>>,
        gateway: Ipv4Addr,
        services: Ipv4Net,
    ) -> legion_sys::Result<()> {
        let skeleton = rules(guards, gateway, services);
        let names = all_table_names(guards, tables);
        let wanted: BTreeMap<String, (Vec<String>, Vec<String>)> = names
            .iter()
            .map(|name| {
                let elems = tables
                    .get(name)
                    .map(|addrs| set_elements(addrs))
                    .unwrap_or_default();
                (name.clone(), elems)
            })
            .collect();

        if self.loaded.as_ref() != Some(&skeleton) {
            self.loaded = None;
            self.sets.clear();
            let full = rules_with_tables(guards, tables, gateway, services);
            sys.nft_apply(&full)?;
            self.loaded = Some(skeleton);
            self.sets = wanted;
            return Ok(());
        }

        // Only set contents changed: update modified sets in place.
        for (name, (e4, e6)) in &wanted {
            match self.sets.get(name) {
                Some((p4, p6)) if p4 == e4 && p6 == e6 => continue,
                Some((p4, p6)) => {
                    if p4 != e4 {
                        sys.nft_replace_set(FAMILY, TABLE, &set_v4_name(name), e4)?;
                    }
                    if p6 != e6 {
                        sys.nft_replace_set(FAMILY, TABLE, &set_v6_name(name), e6)?;
                    }
                }
                None => {
                    sys.nft_replace_set(FAMILY, TABLE, &set_v4_name(name), e4)?;
                    sys.nft_replace_set(FAMILY, TABLE, &set_v6_name(name), e6)?;
                }
            }
            self.sets.insert(name.clone(), (e4.clone(), e6.clone()));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use legion_sys::FakeSys;

    use super::*;

    fn ip(s: &str) -> Ipv4Addr {
        s.parse().unwrap()
    }

    fn services() -> Ipv4Net {
        "10.201.0.0/16".parse().unwrap()
    }

    fn guard() -> Guard {
        Guard {
            interface: "lp000000000001".into(),
            ip: ip("10.200.1.5"),
            open: false,
            allowed: vec![Allow {
                table: "n0000000000000001".into(),
                ports: vec![(Proto::Tcp, 8080)],
            }],
            vips: vec![(ip("10.201.0.3"), Proto::Tcp, 80)],
            egress: Some(vec![
                Egress {
                    to: Target::Table("n0000000000000002".into()),
                    ports: vec![(Proto::Tcp, 5432)],
                },
                Egress {
                    to: Target::Net("198.51.100.0/24".parse().unwrap()),
                    ports: vec![(Proto::Tcp, 443)],
                },
            ]),
        }
    }

    #[test]
    fn rules_enforce_antispoof_vip_ingress_and_egress() {
        let g = guard();
        let mut tables = BTreeMap::new();
        tables.insert("n0000000000000001".into(), vec![ip("10.200.1.2")]);
        tables.insert("n0000000000000002".into(), vec![ip("10.200.2.9")]);

        let text = rules_with_tables(&[g], &tables, ip("10.200.1.1"), services());
        // Pre-DNAT VIP checks
        assert!(
            text.contains(
                "ip saddr 10.200.1.5 ip daddr 10.201.0.3 tcp dport 80 meta mark set meta mark | 0x1 accept"
            ),
            "{text}"
        );
        assert!(
            text.contains("ip saddr 10.200.1.5 ip daddr 10.201.0.0/16 drop"),
            "{text}"
        );
        // Egress chain
        assert!(text.contains("meta mark & 0x1 == 0x1 return"), "{text}");
        assert!(
            text.contains("ip daddr 10.200.1.1 meta l4proto { tcp, udp } th dport 53 return"),
            "{text}"
        );
        assert!(
            text.contains("ip daddr @n0000000000000002_v4 tcp dport 5432 return"),
            "{text}"
        );
        assert!(
            text.contains("ip daddr 198.51.100.0/24 tcp dport 443 return"),
            "{text}"
        );
        // Ingress chain
        assert!(text.contains("meta mark & 0x2 == 0x2 return"), "{text}");
        assert!(
            text.contains("ip saddr { 10.200.1.1, 100.64.0.0/16 } return"),
            "{text}"
        );
        assert!(
            text.contains("ip saddr @n0000000000000001_v4 tcp dport 8080 return"),
            "{text}"
        );
        // Bridge anti-spoofing
        assert!(
            text.contains("iifname \"lp000000000001\" ip saddr != 10.200.1.5 drop"),
            "{text}"
        );
        assert!(
            text.contains("iifname \"lp000000000001\" ip6 saddr != fd00:10:200:1::5 drop"),
            "{text}"
        );
    }

    #[test]
    fn apply_updates_sets_in_place_without_reloading_table() {
        let sys = FakeSys::new();
        let mut pol = Policy::default();
        let g = guard();
        let mut tables = BTreeMap::new();
        tables.insert("n0000000000000001".into(), vec![ip("10.200.1.2")]);
        tables.insert("n0000000000000002".into(), vec![ip("10.200.2.9")]);

        pol.apply(
            &sys,
            std::slice::from_ref(&g),
            &tables,
            ip("10.200.1.1"),
            services(),
        )
        .unwrap();
        assert_eq!(sys.nft_scripts().len(), 1);
        assert_eq!(
            sys.nft_set(FAMILY, TABLE, "n0000000000000001_v4").unwrap(),
            vec!["10.200.1.2"]
        );

        // Changing only table membership uses nft_replace_set without reloading rules.
        tables.insert(
            "n0000000000000001".into(),
            vec![ip("10.200.1.2"), ip("10.200.1.3")],
        );
        pol.apply(&sys, &[g], &tables, ip("10.200.1.1"), services())
            .unwrap();
        assert_eq!(sys.nft_scripts().len(), 1);
        assert_eq!(
            sys.nft_set(FAMILY, TABLE, "n0000000000000001_v4").unwrap(),
            vec!["10.200.1.2", "10.200.1.3"]
        );
        assert_eq!(
            sys.nft_set(FAMILY, TABLE, "n0000000000000001_v6").unwrap(),
            vec!["fd00:10:200:1::2", "fd00:10:200:1::3"]
        );
    }

    #[test]
    fn generated_policy_ruleset_passes_kernel_nft_check() {
        let mut tables = BTreeMap::new();
        tables.insert("n0000000000000001".into(), vec![ip("10.200.1.2")]);
        tables.insert("n0000000000000002".into(), vec![]);
        let g1 = guard();
        let g2 = Guard {
            interface: "lp000000000002".into(),
            ip: ip("10.200.1.6"),
            open: true,
            allowed: vec![],
            vips: vec![],
            egress: None,
        };
        let script = rules_with_tables(&[g1, g2], &tables, ip("10.200.1.1"), services());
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
            panic!("nft rejected legion_policy ruleset:\n{stderr}\n--- script ---\n{script}");
        }
    }
}
