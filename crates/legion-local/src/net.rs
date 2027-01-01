//! Networking for `legion local run --vnet`, as a Legion node gives a pod, with
//! Legion's own `PodNetwork`: a `veth` pair whose host end joins `legionlocal0`
//! and whose peer moves into the pod's Linux network namespace as `eth0`, with
//! the bridge as its default route. The bridge is the local mode's own,
//! `legionlocal0` on 10.77.0.0/16 or what `--pod-subnet` gives (not
//! 10.88.0.0/16, Podman's default network), IPv4 only and with Ethernet's MTU,
//! so a host that is also a Legion node keeps `legion0` to itself. Outbound
//! NAT (`table inet legion_local_nat`) and per-pod published ports
//! (`table inet ll_<id>`) are managed atomically via Linux nftables.
//!
//! A published port answers on the host's loopback too, as Docker's does. The
//! kernel routes nothing between 127.0.0.0/8 and another interface unless
//! `route_localnet` is on, so [`attach`] turns it on for the bridge alone, and
//! the NAT table gives such connections the bridge's address and drops
//! whatever pods themselves send to or from 127.0.0.0/8.
//!
//! Addresses are the host's, whatever state directory a container's is in:
//! each one taken is a file in [`LEASES`] naming the pod's network namespace,
//! and an address whose netns is gone is free again.

use std::collections::BTreeSet;
use std::fmt;
use std::fmt::Write as _;
use std::fs::File;
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::str::FromStr;
use std::sync::OnceLock;

use legion_net::PodNetwork;
pub use legion_net::lb::Proto;
use legion_sys::{Ipv4Net, Sys};

use crate::Error;

pub const BRIDGE: &str = "legionlocal0";
pub const DEFAULT_SUBNET: Ipv4Net = Ipv4Net {
    addr: Ipv4Addr::new(10, 77, 0, 0),
    prefix: 16,
};
static CHOSEN_SUBNET: OnceLock<Ipv4Net> = OnceLock::new();

/// Pods' network for this process, set once from `--pod-subnet`.
pub fn choose_subnet(subnet: Ipv4Net) {
    let _ = CHOSEN_SUBNET.set(subnet);
}

/// Pods' network: `--pod-subnet`'s, or the local mode's own.
pub fn subnet() -> Ipv4Net {
    CHOSEN_SUBNET.get().copied().unwrap_or(DEFAULT_SUBNET)
}

/// `--pod-subnet`'s value: a network with room for a bridge and pods.
pub fn parse_subnet(text: &str) -> Result<Ipv4Net, String> {
    let net: Ipv4Net = text
        .parse()
        .map_err(|_| format!("{text}: not an IPv4 network, as 10.77.0.0/16"))?;
    if !(8..=30).contains(&net.prefix) {
        return Err(format!("{text}: the prefix must be from 8 to 30"));
    }
    if net.addr != net.network() {
        return Err(format!("{text}: that is not the network's first address"));
    }
    Ok(net)
}

/// Where addresses taken are kept; gone at boot, as network namespaces are.
pub const LEASES: &str = "/var/run/legion-local/net";
pub const NFT_FAMILY: &str = "inet";
pub const NAT_TABLE: &str = "legion_local_nat";

/// The local mode's bridge, as Legion's pod network code makes it.
pub fn network() -> PodNetwork {
    PodNetwork::new(subnet())
        .named(BRIDGE, "ll")
        .expect("valid interface names")
        .without_v6()
        .with_mtu(1500)
}

/// The bridge's address, every pod's default route.
pub fn gateway() -> Ipv4Addr {
    network().gateway()
}

/// A published port: `-p [IP:]HOST:CONTAINER[/tcp|udp]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Port {
    /// The host address it is published on; none for all of them.
    pub host_ip: Option<Ipv4Addr>,
    pub host: u16,
    pub container: u16,
    pub proto: Proto,
}

impl FromStr for Port {
    type Err = Error;

    fn from_str(s: &str) -> Result<Self, Error> {
        let bad = || {
            Error::Runtime(format!(
                "-p {s:?}: give [IP:]HOST:CONTAINER[/tcp|udp], e.g. 8080:80"
            ))
        };
        let (ports, proto) = match s.rsplit_once('/') {
            Some((p, "tcp")) => (p, Proto::Tcp),
            Some((p, "udp")) => (p, Proto::Udp),
            Some(_) => return Err(bad()),
            None => (s, Proto::Tcp),
        };
        let parts: Vec<&str> = ports.split(':').collect();
        let (host_ip, host, container) = match parts[..] {
            [h, c] => (None, h, c),
            // `0.0.0.0` is every address, as no address given is.
            [ip, h, c] => (
                Some(ip.parse::<Ipv4Addr>().map_err(|_| bad())?).filter(|a| !a.is_unspecified()),
                h,
                c,
            ),
            _ => return Err(bad()),
        };
        let port = |p: &str| p.parse::<u16>().ok().filter(|&n| n > 0).ok_or_else(bad);
        Ok(Port {
            host_ip,
            host: port(host)?,
            container: port(container)?,
            proto,
        })
    }
}

impl fmt::Display for Port {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if let Some(ip) = self.host_ip {
            write!(f, "{ip}:")?;
        }
        write!(
            f,
            "{}:{}/{}",
            self.host,
            self.container,
            self.proto.as_str()
        )
    }
}

impl Port {
    /// Whether it is published on the host's loopback, alone or with the rest.
    fn on_loopback(&self) -> bool {
        self.host_ip.is_none_or(|ip| ip.is_loopback())
    }

    /// Whether both take the same host port.
    fn clashes(&self, other: &Port) -> bool {
        self.host == other.host
            && self.proto == other.proto
            && (self.host_ip.is_none() || other.host_ip.is_none() || self.host_ip == other.host_ip)
    }
}

/// The interface that Linux `ip -4 route get <probe>` says a specific (non-default)
/// route covers for the local mode's subnet.
pub fn subnet_route(route_get: &str) -> Option<&str> {
    let first = route_get.lines().next()?;
    let tokens: Vec<&str> = first.split_whitespace().collect();
    // A route via a gateway (`... via <gw> dev <if>`) is the default route;
    // a direct/on-link route without `via` (or explicit non-default route on
    // another interface like a VPN tunnel) has `dev <iface>`.
    if tokens.contains(&"via") {
        return None;
    }
    tokens.windows(2).find(|w| w[0] == "dev").map(|w| w[1])
}

/// Fails if another interface, a VPN's or a network another tool made,
/// already routes the local mode's subnet: the pods' traffic would go there
/// instead.
pub fn check_subnet() -> Result<(), Error> {
    #[cfg(target_os = "linux")]
    {
        let subnet = subnet();
        let probe = Ipv4Addr::from(u32::from(subnet.addr) + 2).to_string();
        if let Ok(out) = std::process::Command::new("ip")
            .args(["-4", "route", "get", &probe])
            .output()
            && out.status.success()
            && let Some(other) = subnet_route(&String::from_utf8_lossy(&out.stdout))
            && other != BRIDGE
        {
            return Err(Error::Runtime(format!(
                "the local pod network {}/{} is routed to {other}, not {BRIDGE}: another network has the same addresses; remove it, choose another with --pod-subnet, or use --network none",
                subnet.addr, subnet.prefix
            )));
        }
    }
    Ok(())
}

/// Makes the bridge, turns on IPv4 forwarding, and loads the bridge's
/// nftables table (`table inet legion_local_nat`).
pub fn ensure(sys: &dyn Sys) -> Result<(), Error> {
    network().ensure_bridge(sys)?;
    if sys.sysctl_get("net.ipv4.ip_forward").ok().as_deref() != Some("1") {
        sys.sysctl_set("net.ipv4.ip_forward", "1")?;
    }
    sys.nft_apply(&nat_rules(sys.default_interface()?.as_deref()))?;
    Ok(())
}

/// The bridge's rules. With no `egress` there is no way out to translate for;
/// pods still reach the host, and it them.
pub fn nat_rules(egress: Option<&str>) -> String {
    let subnet = subnet();
    let outbound = egress.map_or(String::new(), |egress| {
        format!("oifname \"{egress}\" ip saddr {subnet} ip daddr != {subnet} masquerade\n")
    });
    format!(
        "add table {NFT_FAMILY} {NAT_TABLE}\n\
         flush table {NFT_FAMILY} {NAT_TABLE}\n\
         table {NFT_FAMILY} {NAT_TABLE} {{\n\
             chain loopback {{\n\
                 type filter hook prerouting priority raw; policy accept;\n\
                 iifname \"{BRIDGE}\" ip daddr 127.0.0.0/8 drop\n\
                 iifname \"{BRIDGE}\" ip saddr 127.0.0.0/8 drop\n\
             }}\n\
             chain postrouting {{\n\
                 type nat hook postrouting priority srcnat; policy accept;\n\
                 oifname \"{BRIDGE}\" ip saddr 127.0.0.0/8 masquerade\n\
                 {outbound}\
             }}\n\
         }}\n"
    )
}

/// Per-pod nftables table name for published ports (`ll_<tail>`).
pub fn pod_table(pod: &str) -> String {
    let tail = &pod[pod.len().saturating_sub(12)..];
    let clean: String = tail
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    format!("ll_{clean}")
}

/// The nftables rules publishing `ports` of the pod at `ip` into its own
/// dedicated table (`table inet ll_<tail>`).
pub fn rdr_rules(pod: &str, ip: Ipv4Addr, ports: &[Port]) -> String {
    let table = pod_table(pod);
    let mut r = String::new();
    let _ = writeln!(r, "add table {NFT_FAMILY} {table}");
    let _ = writeln!(r, "flush table {NFT_FAMILY} {table}");
    let _ = writeln!(r, "table {NFT_FAMILY} {table} {{");
    let _ = writeln!(r, "    chain prerouting {{");
    let _ = writeln!(
        r,
        "        type nat hook prerouting priority dstnat; policy accept;"
    );
    for p in ports {
        let proto = p.proto.as_str();
        match p.host_ip {
            Some(addr) => {
                let _ = writeln!(
                    r,
                    "        iifname != \"{BRIDGE}\" ip daddr {addr} {proto} dport {} dnat ip to {ip}:{}",
                    p.host, p.container
                );
            }
            None => {
                let _ = writeln!(
                    r,
                    "        iifname != \"{BRIDGE}\" meta nfproto ipv4 fib daddr type local {proto} dport {} dnat ip to {ip}:{}",
                    p.host, p.container
                );
            }
        }
    }
    let _ = writeln!(r, "    }}");
    let _ = writeln!(r, "    chain output {{");
    let _ = writeln!(
        r,
        "        type nat hook output priority -100; policy accept;"
    );
    for p in ports {
        let proto = p.proto.as_str();
        match p.host_ip {
            Some(addr) => {
                let _ = writeln!(
                    r,
                    "        ip daddr {addr} {proto} dport {} dnat ip to {ip}:{}",
                    p.host, p.container
                );
            }
            None => {
                let _ = writeln!(
                    r,
                    "        meta nfproto ipv4 fib daddr type local {proto} dport {} dnat ip to {ip}:{}",
                    p.host, p.container
                );
            }
        }
    }
    let _ = writeln!(r, "    }}");
    let _ = writeln!(r, "}}");
    r
}

/// The host end of a pod's `veth`: `ll` and the last 12 characters of its id.
pub fn host_interface(pod: &str) -> String {
    network().host_interface(pod)
}

/// Gives the pod (its netns named `pod`) the address `ip` on the bridge, and
/// publishes `ports` to it.
pub fn attach(sys: &dyn Sys, pod: &str, ip: Ipv4Addr, ports: &[Port]) -> Result<(), Error> {
    let net = network();
    net.attach(sys, pod, pod, ip)?;
    let publish = || {
        if ports.iter().any(Port::on_loopback) {
            // `ensure` has loaded the rules that keep pods off the loopback.
            let localnet = format!("net.ipv4.conf.{BRIDGE}.route_localnet");
            if sys.sysctl_get(&localnet).ok().as_deref() != Some("1") {
                sys.sysctl_set(&localnet, "1")?;
            }
        }
        sys.nft_apply(&rdr_rules(pod, ip, ports))
    };
    if !ports.is_empty()
        && let Err(e) = publish()
    {
        let _ = net.detach(sys, pod);
        return Err(e.into());
    }
    Ok(())
}

/// Takes the pod's ports and `veth` away, wherever its peer end is. Both are
/// tried; failing, the pod's address must stay taken, as its redirects may
/// still be there for whoever gets it next.
pub fn detach(sys: &dyn Sys, pod: &str) -> Result<(), Error> {
    let ports = sys
        .nft_delete_table(NFT_FAMILY, &pod_table(pod))
        .map_err(|e| Error::Runtime(format!("removing the ports of pod {pod}: {e}")));
    let veth = network()
        .detach(sys, pod)
        .map_err(|e| Error::Runtime(format!("removing the veth of pod {pod}: {e}")));
    ports.and(veth)
}

/// The addresses taken on the bridge, one file each, naming the pod's netns
/// and its published ports.
pub struct Leases {
    dir: PathBuf,
}

/// [`Leases`] locked against other `legion local` processes until dropped.
pub struct Locked<'a> {
    leases: &'a Leases,
    _lock: File,
}

struct Lease {
    netns: String,
    ports: Vec<Port>,
}

impl Leases {
    pub fn new(dir: impl Into<PathBuf>) -> Self {
        Leases { dir: dir.into() }
    }

    pub fn lock(&self) -> Result<Locked<'_>, Error> {
        std::fs::create_dir_all(&self.dir)?;
        let lock = File::create(self.dir.join(".lock"))?;
        lock.lock()?;
        Ok(Locked {
            leases: self,
            _lock: lock,
        })
    }

    fn path(&self, ip: Ipv4Addr) -> PathBuf {
        self.dir.join(ip.to_string())
    }

    /// Gives `ip` back, if the pod in `netns` still holds it.
    pub fn release(&self, ip: Ipv4Addr, netns: &str) -> Result<(), Error> {
        let _held = self.lock()?;
        if read(&self.path(ip)).is_some_and(|l| l.netns == netns) {
            std::fs::remove_file(self.path(ip))?;
        }
        Ok(())
    }
}

impl Locked<'_> {
    /// The leases whose network namespaces are still there. One whose netns is
    /// gone (removed outside local mode) is dropped with its nftables table and
    /// `veth`, which would otherwise still occupy its ports.
    fn live(&self, sys: &dyn Sys) -> Result<Vec<(Ipv4Addr, Lease)>, Error> {
        self.live_with(sys, |ns| detach(sys, ns))
    }

    /// [`Self::live`], taking a gone pod's nftables table and `veth` away with
    /// `teardown`. One that fails keeps the lease, and the address with it, to
    /// try again next time.
    fn live_with(
        &self,
        sys: &dyn Sys,
        teardown: impl Fn(&str) -> Result<(), Error>,
    ) -> Result<Vec<(Ipv4Addr, Lease)>, Error> {
        let active: BTreeSet<String> = sys.netns_list()?.into_iter().collect();
        let mut out = Vec::new();
        for entry in std::fs::read_dir(&self.leases.dir)? {
            let entry = entry?;
            let Ok(ip) = entry.file_name().to_string_lossy().parse::<Ipv4Addr>() else {
                continue;
            };
            let Some(lease) = read(&entry.path()) else {
                continue;
            };
            // Only a netns known to be gone frees its address.
            if !active.contains(&lease.netns) && teardown(&lease.netns).is_ok() {
                let _ = std::fs::remove_file(entry.path());
            } else {
                out.push((ip, lease));
            }
        }
        Ok(out)
    }

    /// Refused while a pod runs on another network than this process's:
    /// the bridge has one address, and taking it would cut that pod off.
    pub fn same_network(&self, sys: &dyn Sys) -> Result<(), Error> {
        let net = network();
        match self.live(sys)?.iter().find(|(ip, _)| !net.contains(*ip)) {
            Some((ip, lease)) => Err(Error::Runtime(format!(
                "pod {} has {ip}, outside the pod network {}: stop it first, or give the --pod-subnet it runs on",
                lease.netns,
                subnet()
            ))),
            None => Ok(()),
        }
    }

    /// The lowest free address, refused if another pod publishes one of
    /// `ports` already.
    pub fn allocate(&self, sys: &dyn Sys, ports: &[Port]) -> Result<Ipv4Addr, Error> {
        for (i, p) in ports.iter().enumerate() {
            if ports[..i].iter().any(|q| p.clashes(q)) {
                return Err(Error::Runtime(format!(
                    "port {}/{} is given twice",
                    p.host,
                    p.proto.as_str()
                )));
            }
        }
        let live = self.live(sys)?;
        for (_, lease) in &live {
            if let Some(p) = ports
                .iter()
                .find(|p| lease.ports.iter().any(|q| p.clashes(q)))
            {
                return Err(Error::Runtime(format!(
                    "port {}/{} is published already, by pod {}",
                    p.host,
                    p.proto.as_str(),
                    lease.netns
                )));
            }
        }
        let used: BTreeSet<Ipv4Addr> = live.iter().map(|(ip, _)| *ip).collect();
        let first = u32::from(gateway()) + 1;
        let subnet = subnet();
        let last = u32::from(subnet.addr) + (1u32 << (32 - u32::from(subnet.prefix))) - 2;
        (first..=last)
            .map(Ipv4Addr::from)
            .find(|ip| !used.contains(ip))
            .ok_or_else(|| Error::Runtime(format!("no address left in {subnet}")))
    }

    /// Records `ip` as the pod's in `netns`.
    pub fn record(&self, ip: Ipv4Addr, netns: &str, ports: &[Port]) -> Result<(), Error> {
        let mut text = format!("{netns}\n");
        for p in ports {
            text.push_str(&format!("{p}\n"));
        }
        std::fs::write(self.leases.path(ip), text)?;
        Ok(())
    }
}

fn read(path: &Path) -> Option<Lease> {
    let text = std::fs::read_to_string(path).ok()?;
    let mut lines = text.lines();
    let netns = lines.next()?.to_owned();
    let ports = lines.filter_map(|l| l.parse().ok()).collect();
    Some(Lease { netns, ports })
}

#[cfg(test)]
mod tests {
    use legion_sys::FakeSys;

    use super::*;

    #[test]
    fn another_interface_routing_the_subnet_is_found() {
        assert_eq!(
            subnet_route("10.77.0.2 dev legionlocal0 src 10.77.0.1 uid 0"),
            Some("legionlocal0")
        );
        assert_eq!(
            subnet_route("10.77.0.2 dev tun0 src 10.77.0.5 uid 0"),
            Some("tun0")
        );
        assert_eq!(
            subnet_route("10.77.0.2 via 192.168.1.1 dev eth0 src 192.168.1.50 uid 0"),
            None
        );
        assert_eq!(subnet_route(""), None);
    }

    #[test]
    fn ports_read_as_docker_writes_them() {
        let p: Port = "8080:80".parse().unwrap();
        assert_eq!(
            (p.host_ip, p.host, p.container, p.proto),
            (None, 8080, 80, Proto::Tcp)
        );
        let p: Port = "127.0.0.1:53:5353/udp".parse().unwrap();
        assert_eq!(p.to_string(), "127.0.0.1:53:5353/udp");
        let p: Port = "0.0.0.0:8080:80".parse().unwrap();
        assert_eq!(p.host_ip, None);
        assert!(
            rdr_rules("pod1", Ipv4Addr::new(10, 77, 0, 2), &[p])
                .contains("fib daddr type local tcp dport 8080 dnat ip to 10.77.0.2:80")
        );
        for bad in ["80", "a:80", "0:80", "1:2:3:4", "8080:80/sctp", "x:1:2"] {
            assert!(bad.parse::<Port>().is_err(), "{bad}");
        }
    }

    #[test]
    fn a_pod_subnet_must_be_a_network_with_room() {
        let net = parse_subnet("192.168.50.0/24").unwrap();
        assert_eq!(net.to_string(), "192.168.50.0/24");
        assert!(
            parse_subnet("10.77.0.1/16")
                .unwrap_err()
                .contains("first address")
        );
        assert!(parse_subnet("10.0.0.0/31").unwrap_err().contains("prefix"));
        assert!(parse_subnet("10.0.0.0/7").unwrap_err().contains("prefix"));
        assert!(
            parse_subnet("fd00::/64")
                .unwrap_err()
                .contains("not an IPv4")
        );
        assert!(parse_subnet("pods").unwrap_err().contains("not an IPv4"));
    }

    #[test]
    fn a_pod_on_another_network_keeps_the_bridge_until_it_is_gone() {
        let t = tempfile::tempdir().unwrap();
        let sys = FakeSys::new();
        sys.netns_create("old").unwrap();
        let leases = Leases::new(t.path());
        let held = leases.lock().unwrap();
        held.record(Ipv4Addr::new(10, 79, 0, 2), "old", &[])
            .unwrap();
        let err = held.same_network(&sys).unwrap_err().to_string();
        assert!(
            err.contains("10.79.0.2") && err.contains("--pod-subnet"),
            "{err}"
        );
        // Gone, it is no reason to refuse.
        sys.netns_delete("old").unwrap();
        held.same_network(&sys).unwrap();
        // And one on this network never was.
        sys.netns_create("new").unwrap();
        held.record(Ipv4Addr::new(10, 77, 0, 2), "new", &[])
            .unwrap();
        held.same_network(&sys).unwrap();
    }

    #[test]
    fn a_port_on_the_loopback_is_reached_and_pods_stay_off_it() {
        const LOCALNET: &str = "net.ipv4.conf.legionlocal0.route_localnet";
        let sys = FakeSys::new();
        // Without a default route too.
        ensure(&sys).unwrap();
        let nat = sys.nft_table(NFT_FAMILY, NAT_TABLE).unwrap();
        for rule in [
            "iifname \"legionlocal0\" ip daddr 127.0.0.0/8 drop",
            "iifname \"legionlocal0\" ip saddr 127.0.0.0/8 drop",
            "oifname \"legionlocal0\" ip saddr 127.0.0.0/8 masquerade",
        ] {
            assert!(nat.contains(rule), "{rule}: {nat}");
        }

        // Only a port that is on the loopback needs it routed.
        let ip = Ipv4Addr::new(10, 77, 0, 2);
        sys.netns_create("lan").unwrap();
        let lan = ["192.0.2.1:8080:80".parse().unwrap()];
        attach(&sys, "lan", ip, &lan).unwrap();
        assert_ne!(sys.sysctl(LOCALNET).as_deref(), Some("1"));
        for (pod, port) in [("one", "127.0.0.1:8080:80"), ("all", "8080:80")] {
            sys.sysctl_set(LOCALNET, "0").unwrap();
            sys.netns_create(pod).unwrap();
            attach(&sys, pod, ip, &[port.parse().unwrap()]).unwrap();
            assert_eq!(sys.sysctl(LOCALNET).as_deref(), Some("1"), "{port}");
        }
    }

    #[test]
    fn pods_get_an_address_a_route_and_their_ports() {
        let sys = FakeSys::new();
        sys.set_default_interface("eth0");
        ensure(&sys).unwrap();
        assert_eq!(sys.sysctl("net.ipv4.ip_forward").as_deref(), Some("1"));
        let nat = sys.nft_table(NFT_FAMILY, NAT_TABLE).unwrap();
        assert!(
            nat.contains(
                "oifname \"eth0\" ip saddr 10.77.0.0/16 ip daddr != 10.77.0.0/16 masquerade"
            ),
            "{nat}"
        );

        let tmp = tempfile::tempdir().unwrap();
        let leases = Leases::new(tmp.path());
        let pod = "0123456789abcdef0123";
        sys.netns_create(pod).unwrap();
        let ports = ["8080:80".parse().unwrap()];
        let held = leases.lock().unwrap();
        let ip = held.allocate(&sys, &ports).unwrap();
        assert_eq!(ip, Ipv4Addr::new(10, 77, 0, 2));
        held.record(ip, pod, &ports).unwrap();
        attach(&sys, pod, ip, &ports).unwrap();
        assert_eq!(
            sys.routes(Some(pod)).get(&legion_sys::Destination::Default),
            Some(&gateway().into())
        );
        assert!(
            !sys.routes(Some(pod))
                .contains_key(&legion_sys::Destination::Default6),
            "no IPv6 route"
        );
        let tbl = pod_table(pod);
        let rdr = sys.nft_table(NFT_FAMILY, &tbl).unwrap();
        assert!(
            rdr.contains(
                "iifname != \"legionlocal0\" meta nfproto ipv4 fib daddr type local tcp dport 8080 dnat ip to 10.77.0.2:80"
            ),
            "{rdr}"
        );

        // The next pod gets the next address, and not the same port.
        let next = held.allocate(&sys, &[]).unwrap();
        assert_eq!(next, Ipv4Addr::new(10, 77, 0, 3));
        let clash = held
            .allocate(&sys, &["10.0.0.1:8080:81".parse().unwrap()])
            .unwrap_err();
        assert!(clash.to_string().contains("8080/tcp"), "{clash}");
        let twice = held
            .allocate(
                &sys,
                &["9090:80".parse().unwrap(), "9090:81".parse().unwrap()],
            )
            .unwrap_err();
        assert!(twice.to_string().contains("given twice"), "{twice}");
        drop(held);

        // Releasing a lease as another pod changes nothing.
        leases.release(ip, "someone-else").unwrap();
        assert!(tmp.path().join("10.77.0.2").exists());

        // A lease whose netns is gone, but whose nftables table or veth cannot
        // be taken away, keeps its address and ports.
        sys.netns_delete(pod).unwrap();
        {
            let held = leases.lock().unwrap();
            let live = held
                .live_with(&sys, |_| Err(Error::Runtime("nft: busy".to_owned())))
                .unwrap();
            assert!(live.iter().any(|(i, l)| *i == ip && l.netns == pod));
            assert!(tmp.path().join("10.77.0.2").exists());
            assert!(sys.nft_table(NFT_FAMILY, &tbl).is_some());
        }

        // Once they go, it is free again, its ports and veth with it.
        assert_eq!(leases.lock().unwrap().allocate(&sys, &[]).unwrap(), ip);
        assert!(!tmp.path().join("10.77.0.2").exists());
        assert!(sys.interface(&host_interface(pod)).is_none());
        assert!(sys.nft_table(NFT_FAMILY, &tbl).is_none());
        leases.release(ip, pod).unwrap();
    }
}
