//! [`Sys`] by running Linux system tools (`ip`, `wg`, `nft`, `modprobe`,
//! `modinfo`, `sysctl`, `zfs`, `mount`, `umount`, `blkid`, `fsck`, `iscsiadm`)
//! and reading/writing Linux kernel interfaces (`cgroupfs`, `/proc/self/mounts`,
//! `/proc/net/dev`, `/proc/spl/kstat/zfs`).

use crate::{
    CgroupLimits, CgroupUsage, Conn, Dataset, DatasetSpace, Destination, Error, IfConfig, IpNet,
    Ipv6Net, IscsiSession, KldState, PoolIo, Result, Sys, WgPeer,
};
use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::process::{Command, Stdio};

/// Runs one program to completion.
pub trait Runner: Send + Sync {
    fn run(
        &self,
        program: &str,
        args: &[String],
        stdin: Option<&str>,
    ) -> std::io::Result<CommandOutput>;

    /// Whether a device node or file path exists on the host.
    fn path_exists(&self, path: &str) -> bool {
        std::path::Path::new(path).exists()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CommandOutput {
    pub success: bool,
    pub code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
}

/// Runs programs on this host.
#[derive(Debug, Clone, Copy, Default)]
pub struct Host;

impl Runner for Host {
    fn run(
        &self,
        program: &str,
        args: &[String],
        stdin: Option<&str>,
    ) -> std::io::Result<CommandOutput> {
        use std::io::Write;
        let mut child = Command::new(program)
            .args(args)
            .stdin(if stdin.is_some() {
                Stdio::piped()
            } else {
                Stdio::null()
            })
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let input = stdin.map(|i| (child.stdin.take().expect("piped stdin"), i));
        let (out, written) = std::thread::scope(|scope| {
            let writer =
                input.map(|(mut pipe, i)| scope.spawn(move || pipe.write_all(i.as_bytes())));
            let out = child.wait_with_output();
            let written = writer.map_or(Ok(()), |w| w.join().expect("stdin writer"));
            (out, written)
        });
        let out = out?;
        match written {
            Err(e) if e.kind() != std::io::ErrorKind::BrokenPipe || out.status.success() => {
                return Err(e);
            }
            _ => {}
        }
        Ok(CommandOutput {
            success: out.status.success(),
            code: out.status.code(),
            stdout: String::from_utf8_lossy(&out.stdout).into_owned(),
            stderr: String::from_utf8_lossy(&out.stderr).into_owned(),
        })
    }
}

/// [`Sys`] over Linux command-line tools and kernel virtual filesystems.
#[derive(Debug, Clone)]
pub struct Shell<R = Host> {
    runner: R,
    cgroup_root: PathBuf,
}

impl Default for Shell<Host> {
    fn default() -> Self {
        Self::new()
    }
}

impl Shell<Host> {
    pub fn new() -> Self {
        Self::with_runner(Host)
    }
}

impl<R: Runner> Shell<R> {
    pub fn with_runner(runner: R) -> Self {
        Shell {
            runner,
            cgroup_root: PathBuf::from(crate::cgroup::DEFAULT_ROOT),
        }
    }

    pub fn with_cgroup_root(mut self, root: impl Into<PathBuf>) -> Self {
        self.cgroup_root = root.into();
        self
    }

    fn output(&self, program: &str, args: &[String], stdin: Option<&str>) -> Result<CommandOutput> {
        let command = describe(program, args);
        tracing::debug!(%command, "run");
        self.runner
            .run(program, args, stdin)
            .map_err(|source| Error::Spawn { command, source })
    }

    /// Runs a command that must succeed; returns its stdout.
    fn run(&self, program: &str, args: &[String]) -> Result<String> {
        self.run_input(program, args, None)
    }

    fn run_input(&self, program: &str, args: &[String], stdin: Option<&str>) -> Result<String> {
        let out = self.output(program, args, stdin)?;
        if out.success {
            Ok(out.stdout)
        } else {
            Err(failed(program, args, &out))
        }
    }
}

/// Which end of a [`stream`]ed command is the stream; the other is null.
#[derive(Clone, Copy, PartialEq)]
enum Streamed {
    Input,
    Output,
}

/// Runs a command whose input or output is a stream: `pump` moves it
/// while the command runs, then the command must succeed. A pump that
/// fails stops the command.
fn stream(
    program: &str,
    args: &[String],
    streamed: Streamed,
    pump: impl FnOnce(&mut std::process::Child) -> std::io::Result<()>,
) -> Result<()> {
    use std::io::Read;
    let command = describe(program, args);
    tracing::debug!(%command, "run");
    let mut child = Command::new(program)
        .args(args)
        .stdin(if streamed == Streamed::Input {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(if streamed == Streamed::Output {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|source| Error::Spawn {
            command: command.clone(),
            source,
        })?;
    let mut stderr = child.stderr.take().expect("piped stderr");
    let errors = std::thread::spawn(move || {
        let mut text = String::new();
        let _ = stderr.read_to_string(&mut text);
        text
    });
    let pumped = pump(&mut child);
    if pumped.is_err() {
        let _ = child.kill();
    }
    drop(child.stdin.take());
    let status = child.wait().map_err(|source| Error::Spawn {
        command: command.clone(),
        source,
    })?;
    let stderr = errors.join().unwrap_or_default();
    if !status.success() {
        let message = stderr.trim();
        return Err(Error::Failed {
            command,
            message: if message.is_empty() {
                format!("failed ({status})")
            } else {
                message.to_owned()
            },
        });
    }
    pumped.map_err(|e| Error::Failed {
        command,
        message: format!("streaming: {e}"),
    })
}

fn describe(program: &str, args: &[String]) -> String {
    std::iter::once(program)
        .chain(args.iter().map(String::as_str))
        .collect::<Vec<_>>()
        .join(" ")
}

fn failed(program: &str, args: &[String], out: &CommandOutput) -> Error {
    let message = out.stderr.trim();
    Error::Failed {
        command: describe(program, args),
        message: if message.is_empty() {
            "failed with no message".to_owned()
        } else {
            message.to_owned()
        },
    }
}

fn args<const N: usize>(a: [&str; N]) -> Vec<String> {
    a.iter().map(|s| (*s).to_owned()).collect()
}

/// `ip -n <netns>` prefix when targeting a named network namespace.
fn in_netns(ns: Option<&str>) -> Vec<String> {
    match ns {
        Some(n) => args(["-n", n]),
        None => Vec::new(),
    }
}

/// Destination argument for `ip route`.
fn ip_route_dest(dest: Destination) -> String {
    match dest {
        Destination::Default | Destination::Default6 => "default".to_owned(),
        Destination::Net(n) => format!("{}/{}", n.network(), n.prefix),
        Destination::Net6(n) => format!("{}/{}", n.network(), n.prefix),
    }
}

/// Interface names from `ip -o link show`, stripping `:` and `@peer` suffixes.
fn parse_ip_links(out: &str) -> Vec<String> {
    out.lines()
        .filter_map(|line| {
            let name = line.split_whitespace().nth(1)?;
            let name = name.trim_end_matches(':');
            let name = name.split_once('@').map_or(name, |(n, _)| n);
            (!name.is_empty()).then(|| name.to_owned())
        })
        .collect()
}

/// Ethernet MAC address from `ip -o link show dev <name>`.
fn parse_ip_ether(out: &str) -> Option<String> {
    let mut words = out.split_whitespace();
    while let Some(w) = words.next() {
        if w == "link/ether" {
            return words.next().map(str::to_owned);
        }
    }
    None
}

/// Global IPv6 CIDR addresses from `ip -o -6 addr show dev <name> scope global`
/// other than `keep`.
fn stale_ip6(shown: &str, keep: Ipv6Net) -> Vec<Ipv6Net> {
    shown
        .lines()
        .filter_map(|line| {
            let mut words = line.split_whitespace();
            while let Some(w) = words.next() {
                if w == "inet6" {
                    return words.next()?.parse::<Ipv6Net>().ok();
                }
            }
            None
        })
        .filter(|a| *a != keep && !a.addr.is_unicast_link_local() && !a.addr.is_loopback())
        .collect()
}

/// Interface name from `ip -4 route show default`.
fn parse_default_interface(out: &str) -> Option<String> {
    for line in out.lines() {
        let mut words = line.split_whitespace();
        while let Some(w) = words.next() {
            if w == "dev" {
                return words.next().map(str::to_owned);
            }
        }
    }
    None
}

/// External and mesh interface byte counters from `/proc/net/dev`.
fn parse_proc_net_dev(out: &str) -> (u64, u64) {
    let mut rx = 0u64;
    let mut tx = 0u64;
    for line in out.lines().skip(2) {
        let Some((iface, rest)) = line.split_once(':') else {
            continue;
        };
        let name = iface.trim();
        if name.starts_with("lo")
            || name == "legion0"
            || name.starts_with("legionlocal")
            || name.starts_with("lp")
            || name.starts_with("veth")
            || name.starts_with("docker")
        {
            continue;
        }
        let cols: Vec<&str> = rest.split_whitespace().collect();
        if cols.len() >= 9 {
            rx = rx.saturating_add(cols[0].parse::<u64>().unwrap_or(0));
            tx = tx.saturating_add(cols[8].parse::<u64>().unwrap_or(0));
        }
    }
    (rx, tx)
}

/// Linux OpenZFS pool I/O counters from `/proc/spl/kstat/zfs/<pool>/io`.
/// Line 0 is the kstat header, line 1 column names (`nread nwritten reads writes ...`),
/// line 2 the corresponding values.
fn parse_linux_pool_io(out: &str) -> PoolIo {
    let Some(values) = out.lines().nth(2) else {
        return PoolIo::default();
    };
    let cols: Vec<u64> = values
        .split_whitespace()
        .take(4)
        .filter_map(|c| c.parse().ok())
        .collect();
    if cols.len() < 4 {
        return PoolIo::default();
    }
    PoolIo {
        read_bytes: cols[0],
        written_bytes: cols[1],
        reads: cols[2],
        writes: cols[3],
    }
}

/// How long a detached iSCSI session may take to go: 10 s.
const DETACH_CHECKS: u32 = 100;
const DETACH_PAUSE: std::time::Duration = std::time::Duration::from_millis(100);

/// The snapshot `zfs send -nv -t TOKEN` says the token sends: its
/// `toname = <dataset>@<name>` line.
fn resume_target(out: &str) -> Option<String> {
    out.lines()
        .find_map(|l| l.trim().strip_prefix("toname = "))
        .map(|t| t.trim().to_owned())
        .filter(|t| t.contains('@'))
}

/// The estimated stream size in bytes from `zfs send -nP`: its `size\t<bytes>` line.
fn send_size(out: &str) -> Option<u64> {
    out.lines().rev().find_map(|l| {
        let rest = l.trim().strip_prefix("size")?;
        let rest = rest.strip_prefix(|c: char| c.is_ascii_whitespace())?;
        rest.trim().parse::<u64>().ok()
    })
}

impl<R: Runner> Sys for Shell<R> {
    fn kld_load(&self, module: &str) -> Result<()> {
        self.run("modprobe", &args([module])).map(drop)
    }

    fn kld_state(&self, module: &str) -> Result<KldState> {
        // Linux normalizes hyphens to underscores in /sys/module/<name>.
        let norm = module.replace('-', "_");
        let sysfs = format!("/sys/module/{norm}");
        if self.output("test", &args(["-d", &sysfs]), None)?.success {
            return Ok(KldState::Loaded);
        }
        let out = self.output("modinfo", &args(["-F", "filename", module]), None)?;
        if !out.success {
            return Ok(KldState::Missing);
        }
        let file = out.stdout.trim();
        if file == "(builtin)" {
            Ok(KldState::Loaded)
        } else if !file.is_empty() {
            Ok(KldState::Available)
        } else {
            Ok(KldState::Missing)
        }
    }

    // Interfaces and routes (Linux iproute2).

    fn interfaces(&self, ns: Option<&str>) -> Result<Vec<String>> {
        let mut a = in_netns(ns);
        a.extend(args(["-o", "link", "show"]));
        Ok(parse_ip_links(&self.run("ip", &a)?))
    }

    fn bridge_create(&self, name: &str) -> Result<()> {
        self.run("ip", &args(["link", "add", "name", name, "type", "bridge"]))
            .map(drop)
    }

    fn interface_destroy(&self, name: &str) -> Result<()> {
        self.run("ip", &args(["link", "delete", name])).map(drop)
    }

    fn interface_rename(&self, name: &str, new_name: &str) -> Result<()> {
        self.run("ip", &args(["link", "set", "dev", name, "name", new_name]))
            .map(drop)
    }

    fn bridge_add_member(&self, bridge: &str, member: &str) -> Result<()> {
        self.run(
            "ip",
            &args(["link", "set", "dev", member, "master", bridge]),
        )?;
        // Allow hairpin forwarding so a pod connecting to its own service VIP
        // receives packets bounced back out the same veth port.
        let _ = self.output(
            "ip",
            &args([
                "link",
                "set",
                "dev",
                member,
                "type",
                "bridge_slave",
                "hairpin",
                "on",
            ]),
            None,
        );
        Ok(())
    }

    fn interface_ether(&self, name: &str) -> Result<String> {
        let a = args(["-o", "link", "show", "dev", name]);
        let out = self.run("ip", &a)?;
        parse_ip_ether(&out).ok_or_else(|| Error::Parse {
            command: describe("ip", &a),
            message: format!("{name} has no Ethernet address"),
        })
    }

    fn interface_set_ether(&self, name: &str, ether: &str) -> Result<()> {
        self.run("ip", &args(["link", "set", "dev", name, "address", ether]))
            .map(drop)
    }

    fn interface_move(&self, name: &str, ns: &str) -> Result<()> {
        self.run("ip", &args(["link", "set", "dev", name, "netns", ns]))
            .map(drop)
    }

    fn interface_configure(&self, ns: Option<&str>, name: &str, config: &IfConfig) -> Result<()> {
        if let Some(addr) = config.addr {
            let mut a = in_netns(ns);
            a.extend(args(["addr", "replace", &addr.to_string(), "dev", name]));
            self.run("ip", &a)?;
        }
        if config.mtu.is_some() || config.up {
            let mut a = in_netns(ns);
            a.extend(args(["link", "set", "dev", name]));
            if let Some(mtu) = config.mtu {
                a.extend(["mtu".to_owned(), mtu.to_string()]);
            }
            if config.up {
                a.push("up".to_owned());
            }
            self.run("ip", &a)?;
        }
        if let Some(addr6) = config.addr6 {
            let mut a = in_netns(ns);
            a.extend(args([
                "-6",
                "addr",
                "replace",
                &addr6.to_string(),
                "dev",
                name,
                "nodad",
            ]));
            self.run("ip", &a)?;
            let mut show = in_netns(ns);
            show.extend(args([
                "-o", "-6", "addr", "show", "dev", name, "scope", "global",
            ]));
            let shown = self.run("ip", &show)?;
            for old in stale_ip6(&shown, addr6) {
                let mut del = in_netns(ns);
                del.extend(args(["-6", "addr", "del", &old.to_string(), "dev", name]));
                self.run("ip", &del)?;
            }
        }
        Ok(())
    }

    fn route_add(&self, ns: Option<&str>, dest: Destination, gateway: IpAddr) -> Result<()> {
        let mut a = in_netns(ns);
        if matches!(dest, Destination::Default6 | Destination::Net6(_)) {
            a.push("-6".to_owned());
        }
        a.extend([
            "route".to_owned(),
            "replace".to_owned(),
            ip_route_dest(dest),
            "via".to_owned(),
            gateway.to_string(),
        ]);
        self.run("ip", &a).map(drop)
    }

    fn route_delete(&self, ns: Option<&str>, dest: Destination) -> Result<()> {
        let mut a = in_netns(ns);
        if matches!(dest, Destination::Default6 | Destination::Net6(_)) {
            a.push("-6".to_owned());
        }
        a.extend(["route".to_owned(), "del".to_owned(), ip_route_dest(dest)]);
        self.run("ip", &a).map(drop)
    }

    fn route_to_interface(
        &self,
        ns: Option<&str>,
        dest: Destination,
        interface: &str,
    ) -> Result<()> {
        let mut a = in_netns(ns);
        if matches!(dest, Destination::Default6 | Destination::Net6(_)) {
            a.push("-6".to_owned());
        }
        a.extend([
            "route".to_owned(),
            "replace".to_owned(),
            ip_route_dest(dest),
            "dev".to_owned(),
            interface.to_owned(),
        ]);
        self.run("ip", &a).map(drop)
    }

    // WireGuard.

    fn wg_genkey(&self) -> Result<String> {
        Ok(self.run("wg", &args(["genkey"]))?.trim().to_owned())
    }

    fn wg_pubkey(&self, private_key: &str) -> Result<String> {
        let out = self.run_input("wg", &args(["pubkey"]), Some(&format!("{private_key}\n")))?;
        Ok(out.trim().to_owned())
    }

    fn wg_create(&self, name: &str) -> Result<()> {
        self.run(
            "ip",
            &args(["link", "add", "dev", name, "type", "wireguard"]),
        )
        .map(drop)
    }

    fn wg_configure(&self, name: &str, private_key: &str, port: u16) -> Result<()> {
        let port = port.to_string();
        let a = args([
            "set",
            name,
            "private-key",
            "/dev/stdin",
            "listen-port",
            &port,
        ]);
        self.run_input("wg", &a, Some(&format!("{private_key}\n")))
            .map(drop)
    }

    fn wg_peers(&self, name: &str) -> Result<Vec<WgPeer>> {
        let a = args(["show", name, "dump"]);
        let out = self.run("wg", &a)?;
        parse_wg_dump(&out).map_err(|message| Error::Parse {
            command: describe("wg", &a),
            message,
        })
    }

    fn wg_set_peer(&self, name: &str, peer: &WgPeer) -> Result<()> {
        let mut a = args(["set", name, "peer", &peer.public_key]);
        if let Some(endpoint) = &peer.endpoint {
            a.extend(["endpoint".to_owned(), endpoint.clone()]);
        }
        let allowed: Vec<String> = peer.allowed_ips.iter().map(|n| n.to_string()).collect();
        a.extend(["allowed-ips".to_owned(), allowed.join(",")]);
        a.extend([
            "persistent-keepalive".to_owned(),
            peer.keepalive.map_or("off".to_owned(), |k| k.to_string()),
        ]);
        self.run("wg", &a).map(drop)
    }

    fn wg_remove_peer(&self, name: &str, public_key: &str) -> Result<()> {
        self.run("wg", &args(["set", name, "peer", public_key, "remove"]))
            .map(drop)
    }

    fn kill(&self, pid: u32) -> Result<()> {
        let a = vec!["-KILL".to_owned(), pid.to_string()];
        let out = self.output("kill", &a, None)?;
        if out.success || out.stderr.contains("No such process") {
            Ok(())
        } else {
            Err(failed("kill", &a, &out))
        }
    }

    fn default_interface(&self) -> Result<Option<String>> {
        let out = self.run("ip", &args(["-4", "route", "show", "default"]))?;
        Ok(parse_default_interface(&out))
    }

    fn net_bytes(&self) -> Result<(u64, u64)> {
        let out = self.run("cat", &args(["/proc/net/dev"]))?;
        Ok(parse_proc_net_dev(&out))
    }

    fn zfs_pool_io(&self, pool: &str) -> Result<PoolIo> {
        let path = format!("/proc/spl/kstat/zfs/{pool}/io");
        let a = args([&path]);
        let out = self.output("cat", &a, None)?;
        if !out.success {
            if out.stderr.contains("No such file") {
                return Ok(PoolIo::default());
            }
            return Err(failed("cat", &a, &out));
        }
        Ok(parse_linux_pool_io(&out.stdout))
    }

    fn sysctl_set(&self, name: &str, value: &str) -> Result<()> {
        self.run("sysctl", &["-w".to_owned(), format!("{name}={value}")])
            .map(drop)
    }

    fn sysctl_get(&self, name: &str) -> Result<String> {
        self.run("sysctl", &["-n".to_owned(), name.to_owned()])
            .map(|v| v.trim().to_owned())
    }

    // ZFS (OpenZFS on Linux uses the exact same CLI and output format).

    fn zfs_list(&self, root: &str) -> Result<Vec<Dataset>> {
        let a = args([
            "list",
            "-H",
            "-p",
            "-r",
            "-t",
            "filesystem,volume",
            "-o",
            "name,mountpoint,quota,type,volsize",
            root,
        ]);
        let out = self.output("zfs", &a, None)?;
        if !out.success {
            if out.stderr.contains("dataset does not exist") {
                return Ok(Vec::new());
            }
            return Err(failed("zfs", &a, &out));
        }
        out.stdout
            .lines()
            .filter(|l| !l.is_empty())
            .map(|line| {
                parse_dataset(line).ok_or_else(|| Error::Parse {
                    command: describe("zfs", &a),
                    message: format!("bad line {line:?}"),
                })
            })
            .collect()
    }

    fn zfs_space(&self, root: &str) -> Result<Vec<DatasetSpace>> {
        let a = args([
            "list",
            "-H",
            "-p",
            "-r",
            "-t",
            "filesystem,volume",
            "-o",
            "name,used,avail",
            root,
        ]);
        let out = self.output("zfs", &a, None)?;
        if !out.success {
            if out.stderr.contains("dataset does not exist") {
                return Ok(Vec::new());
            }
            return Err(failed("zfs", &a, &out));
        }
        out.stdout
            .lines()
            .filter(|l| !l.is_empty())
            .map(|line| {
                parse_dataset_space(line).ok_or_else(|| Error::Parse {
                    command: describe("zfs", &a),
                    message: format!("bad line {line:?}"),
                })
            })
            .collect()
    }

    fn zfs_create(&self, name: &str, props: &[(&str, &str)]) -> Result<()> {
        let mut a = args(["create", "-p"]);
        for (k, v) in props {
            a.extend(["-o".to_owned(), format!("{k}={v}")]);
        }
        a.push(name.to_owned());
        let out = self.output("zfs", &a, None)?;
        if out.success || out.stderr.contains("dataset already exists") {
            return Ok(());
        }
        Err(failed("zfs", &a, &out))
    }

    fn zfs_create_zvol(
        &self,
        name: &str,
        size: u64,
        sparse: bool,
        volblocksize: Option<u64>,
    ) -> Result<()> {
        let mut a = args(["create", "-p"]);
        if sparse {
            a.push("-s".to_owned());
        }
        if let Some(bs) = volblocksize {
            a.extend(["-b".to_owned(), bs.to_string()]);
        }
        a.extend(["-V".to_owned(), size.to_string(), name.to_owned()]);
        let out = self.output("zfs", &a, None)?;
        if out.success || out.stderr.contains("dataset already exists") {
            return Ok(());
        }
        Err(failed("zfs", &a, &out))
    }

    fn zfs_get(&self, name: &str, prop: &str) -> Result<Option<String>> {
        let a = args(["get", "-H", "-p", "-o", "value", prop, name]);
        let out = self.output("zfs", &a, None)?;
        if out.success {
            return Ok(Some(out.stdout.trim().to_owned()));
        }
        if out.stderr.contains("dataset does not exist") {
            return Ok(None);
        }
        Err(failed("zfs", &a, &out))
    }

    fn zfs_set(&self, name: &str, prop: &str, value: &str) -> Result<()> {
        self.run(
            "zfs",
            &["set".to_owned(), format!("{prop}={value}"), name.to_owned()],
        )
        .map(drop)
    }

    fn zfs_snapshot(&self, snapshot: &str) -> Result<()> {
        self.run("zfs", &args(["snapshot", snapshot])).map(drop)
    }

    fn zfs_snapshots(&self, dataset: &str) -> Result<Vec<String>> {
        let a = args([
            "list",
            "-H",
            "-t",
            "snapshot",
            "-o",
            "name",
            "-s",
            "createtxg",
            "-d",
            "1",
            dataset,
        ]);
        let out = self.output("zfs", &a, None)?;
        if !out.success {
            if out.stderr.contains("dataset does not exist") {
                return Ok(Vec::new());
            }
            return Err(failed("zfs", &a, &out));
        }
        Ok(out
            .stdout
            .lines()
            .filter_map(|l| l.split_once('@'))
            .map(|(_, name)| name.to_owned())
            .collect())
    }

    fn zfs_rollback(&self, snapshot: &str) -> Result<()> {
        self.run("zfs", &args(["rollback", "-r", snapshot]))
            .map(drop)
    }

    fn zfs_clone(&self, snapshot: &str, dataset: &str, props: &[(&str, &str)]) -> Result<()> {
        let mut a = args(["clone"]);
        for (k, v) in props {
            a.extend(["-o".to_owned(), format!("{k}={v}")]);
        }
        a.extend([snapshot.to_owned(), dataset.to_owned()]);
        self.run("zfs", &a).map(drop)
    }

    fn zfs_destroy(&self, name: &str, recursive: bool) -> Result<()> {
        let a = if recursive {
            args(["destroy", "-r", name])
        } else {
            args(["destroy", name])
        };
        self.run("zfs", &a).map(drop)
    }

    fn zfs_rename(&self, from: &str, to: &str) -> Result<()> {
        self.run("zfs", &args(["rename", from, to])).map(drop)
    }

    fn zfs_send(
        &self,
        snapshot: &str,
        since: Option<&str>,
        out: &mut dyn std::io::Write,
    ) -> Result<()> {
        let mut a = args(["send", "-L", "-c", "-e"]);
        if let Some(since) = since {
            a.extend(["-i".to_owned(), format!("@{since}")]);
        }
        a.push(snapshot.to_owned());
        stream("zfs", &a, Streamed::Output, |child| {
            let mut from = child.stdout.take().expect("piped stdout");
            std::io::copy(&mut from, out).map(drop)
        })
    }

    fn zfs_send_size(&self, snapshot: &str, since: Option<&str>) -> Result<Option<u64>> {
        let mut a = args(["send", "-nP", "-L", "-c", "-e"]);
        if let Some(since) = since {
            a.extend(["-i".to_owned(), format!("@{since}")]);
        }
        a.push(snapshot.to_owned());
        let out = self.run("zfs", &a)?;
        Ok(send_size(&out))
    }

    fn zfs_receive(&self, dataset: &str, input: &mut dyn std::io::Read) -> Result<()> {
        stream(
            "zfs",
            &args(["receive", "-F", "-u", dataset]),
            Streamed::Input,
            |child| {
                let mut to = child.stdin.take().expect("piped stdin");
                std::io::copy(input, &mut to).map(drop)
            },
        )
    }

    fn zfs_receive_resumable(&self, dataset: &str, input: &mut dyn std::io::Read) -> Result<()> {
        stream(
            "zfs",
            &args(["receive", "-s", "-F", "-u", dataset]),
            Streamed::Input,
            |child| {
                let mut to = child.stdin.take().expect("piped stdin");
                std::io::copy(input, &mut to).map(drop)
            },
        )
    }

    fn zfs_resume_token(&self, dataset: &str) -> Result<Option<String>> {
        let out = self.run(
            "zfs",
            &args(["get", "-H", "-o", "value", "receive_resume_token", dataset]),
        )?;
        let token = out.trim();
        Ok((!token.is_empty() && token != "-").then(|| token.to_owned()))
    }

    fn zfs_guid(&self, snapshot: &str) -> Result<Option<String>> {
        let a = args(["get", "-H", "-o", "value", "guid", snapshot]);
        let out = self.output("zfs", &a, None)?;
        if !out.success {
            if out.stderr.contains("does not exist") {
                return Ok(None);
            }
            return Err(failed("zfs", &a, &out));
        }
        let guid = out.stdout.trim();
        Ok((!guid.is_empty() && guid != "-").then(|| guid.to_owned()))
    }

    fn zfs_receive_abort(&self, dataset: &str) -> Result<()> {
        self.run("zfs", &args(["receive", "-A", dataset])).map(drop)
    }

    fn zfs_resume_target(&self, token: &str) -> Result<String> {
        let out = self.run("zfs", &args(["send", "-nv", "-t", token]))?;
        resume_target(&out).ok_or_else(|| Error::Failed {
            command: "zfs send -nv -t".to_owned(),
            message: "the resume token names no snapshot".to_owned(),
        })
    }

    fn zfs_send_resume(&self, token: &str, out: &mut dyn std::io::Write) -> Result<()> {
        stream(
            "zfs",
            &args(["send", "-t", token]),
            Streamed::Output,
            |child| {
                let mut from = child.stdout.take().expect("piped stdout");
                std::io::copy(&mut from, out).map(drop)
            },
        )
    }

    fn zfs_send_resume_size(&self, token: &str) -> Result<Option<u64>> {
        let out = self.run("zfs", &args(["send", "-nP", "-t", token]))?;
        Ok(send_size(&out))
    }

    fn zfs_mount(&self, dataset: &str) -> Result<()> {
        let mounted = self.run(
            "zfs",
            &args(["get", "-H", "-o", "value", "mounted", dataset]),
        )?;
        if mounted.trim() == "yes" {
            return Ok(());
        }
        self.run("zfs", &args(["mount", dataset])).map(drop)
    }

    // Mounts.

    fn mount_tmpfs(&self, path: &str, size: Option<u64>, mode: u32) -> Result<()> {
        let mut opts = format!("mode={mode:04o}");
        if let Some(size) = size {
            opts += &format!(",size={size}");
        }
        self.run("mount", &args(["-t", "tmpfs", "-o", &opts, "tmpfs", path]))
            .map(drop)
    }

    fn mount_fs(&self, fstype: &str, source: &str, target: &str, options: &str) -> Result<()> {
        if source.starts_with('-') || source.chars().any(|c| c.is_control()) {
            return Err(Error::Failed {
                command: describe("mount", &args(["-t", fstype, source, target])),
                message: "the source starts with `-` or holds a control character".into(),
            });
        }
        let mut a = args(["-t", fstype]);
        if !options.is_empty() {
            a.extend(args(["-o", options]));
        }
        a.extend(args([source, target]));
        self.run("mount", &a).map(drop)
    }

    fn fs_type(&self, device: &str) -> Result<Option<String>> {
        let a = args(["-p", "-o", "value", "-s", "TYPE", device]);
        if !self.runner.path_exists(device) {
            return Err(Error::Failed {
                command: describe("blkid", &a),
                message: format!("{device}: No such file or directory"),
            });
        }
        let out = self.output("blkid", &a, None)?;
        if out.success {
            let t = out.stdout.trim();
            return Ok((!t.is_empty()).then(|| t.to_owned()));
        }
        if out.stderr.trim().is_empty() {
            return Ok(None);
        }
        Err(failed("blkid", &a, &out))
    }

    fn fsck_preen(&self, device: &str) -> Result<()> {
        let a = args(["-p", device]);
        let out = self.output("fsck", &a, None)?;
        // Linux fsck(8) / e2fsck(8): exit 0 = clean, exit 1 = errors corrected cleanly.
        if out.success || out.code == Some(1) {
            return Ok(());
        }
        Err(failed("fsck", &a, &out))
    }

    // Linux open-iscsi (`iscsiadm`).

    fn iscsi_sessions(&self) -> Result<Vec<IscsiSession>> {
        let a = args(["-m", "session", "-P", "3"]);
        let out = self.output("iscsiadm", &a, None)?;
        if !out.success {
            if out.stderr.contains("No active sessions") {
                return Ok(Vec::new());
            }
            return Err(failed("iscsiadm", &a, &out));
        }
        Ok(parse_iscsiadm(&out.stdout))
    }

    fn iscsi_attach(&self, portal: &str, target: &str) -> Result<()> {
        self.run(
            "iscsiadm",
            &args(["-m", "node", "-T", target, "-p", portal, "-o", "new"]),
        )?;
        self.run(
            "iscsiadm",
            &args(["-m", "node", "-T", target, "-p", portal, "--login"]),
        )
        .map(drop)
    }

    fn iscsi_detach(&self, target: &str) -> Result<()> {
        let listed =
            || -> Result<bool> { Ok(self.iscsi_sessions()?.iter().any(|s| s.target == target)) };
        if !listed()? {
            return Ok(());
        }
        match self.run("iscsiadm", &args(["-m", "node", "-T", target, "--logout"])) {
            Err(Error::Failed { message, .. })
                if message.contains("No matching sessions")
                    || message.contains("No records found") => {}
            other => drop(other?),
        }
        for _ in 0..DETACH_CHECKS {
            if !listed()? {
                return Ok(());
            }
            std::thread::sleep(DETACH_PAUSE);
        }
        Err(Error::Failed {
            command: describe("iscsiadm", &args(["-m", "node", "-T", target, "--logout"])),
            message: "the session is still there".to_owned(),
        })
    }

    fn run_program(&self, program: &str, args: &[&str], input: &str) -> Result<String> {
        let a: Vec<String> = args.iter().map(|s| (*s).to_owned()).collect();
        match self.output(program, &a, Some(input)) {
            Err(Error::Spawn { source, .. }) if source.kind() == std::io::ErrorKind::NotFound => {
                Err(Error::NotFound(program.to_owned()))
            }
            Err(e) => Err(e),
            Ok(out) if out.success => Ok(out.stdout),
            Ok(out) => Err(failed(program, &a, &out)),
        }
    }

    fn unmount(&self, path: &str) -> Result<()> {
        let a = args([path]);
        let out = self.output("umount", &a, None)?;
        if out.success {
            return Ok(());
        }
        if out.stderr.contains("busy") {
            return self.run("umount", &args(["-l", path])).map(drop);
        }
        Err(failed("umount", &a, &out))
    }

    fn mounts(&self, prefix: &str) -> Result<Vec<String>> {
        let out = self.run("cat", &args(["/proc/self/mounts"]))?;
        Ok(parse_mounts(&out, prefix))
    }

    // Linux host primitives: network namespaces, veth, cgroups v2, nftables, bind mounts.

    fn netns_create(&self, name: &str) -> Result<()> {
        let a = args(["netns", "add", name]);
        let out = self.output("ip", &a, None)?;
        if out.success || out.stderr.contains("File exists") {
            Ok(())
        } else {
            Err(failed("ip", &a, &out))
        }
    }

    fn netns_delete(&self, name: &str) -> Result<()> {
        let a = args(["netns", "delete", name]);
        let out = self.output("ip", &a, None)?;
        if out.success {
            return Ok(());
        }
        if out.stderr.contains("No such file")
            || out.stderr.contains("Cannot remove")
            || out.stderr.contains("does not exist")
        {
            return Err(Error::NotFound(format!("netns {name}")));
        }
        Err(failed("ip", &a, &out))
    }

    fn netns_list(&self) -> Result<Vec<String>> {
        let a = args(["netns", "list"]);
        let out = self.output("ip", &a, None)?;
        if !out.success {
            if out.stderr.contains("No such file") {
                return Ok(Vec::new());
            }
            return Err(failed("ip", &a, &out));
        }
        Ok(out
            .stdout
            .lines()
            .filter_map(|line| line.split_whitespace().next())
            .map(str::to_owned)
            .collect())
    }

    fn veth_create(&self, host: &str, peer: &str) -> Result<()> {
        self.run(
            "ip",
            &args(["link", "add", host, "type", "veth", "peer", "name", peer]),
        )
        .map(drop)
    }

    fn cgroup_controllers(&self) -> Result<Vec<String>> {
        crate::cgroup::controllers(&self.cgroup_root)
    }

    fn cgroup_usage(&self, cgroup: &str) -> Result<CgroupUsage> {
        crate::cgroup::read_usage(&self.cgroup_root, cgroup)
    }

    fn cgroup_set_limits(&self, cgroup: &str, limits: &CgroupLimits) -> Result<()> {
        crate::cgroup::write_limits(&self.cgroup_root, cgroup, limits)
    }

    fn cgroup_remove(&self, cgroup: &str) -> Result<()> {
        crate::cgroup::remove(&self.cgroup_root, cgroup)
    }

    fn nft_apply(&self, script: &str) -> Result<()> {
        self.run_input("nft", &args(["-f", "-"]), Some(script))
            .map(drop)
    }

    fn nft_list_table(&self, family: &str, table: &str) -> Result<String> {
        let a = args(["list", "table", family, table]);
        let out = self.output("nft", &a, None)?;
        if out.success {
            return Ok(out.stdout);
        }
        if out.stderr.contains("No such file or directory") {
            return Ok(String::new());
        }
        Err(failed("nft", &a, &out))
    }

    fn nft_delete_table(&self, family: &str, table: &str) -> Result<()> {
        let a = args(["delete", "table", family, table]);
        let out = self.output("nft", &a, None)?;
        if out.success || out.stderr.contains("No such file or directory") {
            Ok(())
        } else {
            Err(failed("nft", &a, &out))
        }
    }

    fn nft_replace_set(
        &self,
        family: &str,
        table: &str,
        set: &str,
        elements: &[String],
    ) -> Result<()> {
        let mut script = format!("flush set {family} {table} {set}\n");
        if !elements.is_empty() {
            script.push_str(&format!(
                "add element {family} {table} {set} {{ {} }}\n",
                elements.join(", ")
            ));
        }
        self.nft_apply(&script)
    }

    fn interface_rename_in(&self, netns: Option<&str>, name: &str, new_name: &str) -> Result<()> {
        let mut a = in_netns(netns);
        a.extend(args(["link", "set", "dev", name, "name", new_name]));
        self.run("ip", &a).map(drop)
    }

    fn conntrack_list(&self) -> Result<Vec<Conn>> {
        let a = args(["-L", "-o", "extended"]);
        match self.output("conntrack", &a, None) {
            Ok(out) if out.success => Ok(parse_conntrack(&out.stdout)),
            Ok(out) if out.stderr.contains("0 flow entries") => Ok(Vec::new()),
            Err(Error::Spawn { source, .. }) if source.kind() == std::io::ErrorKind::NotFound => {
                // Fall back to /proc/net/nf_conntrack if conntrack-tools is absent.
                match self.output("cat", &args(["/proc/net/nf_conntrack"]), None) {
                    Ok(out) if out.success => Ok(parse_conntrack(&out.stdout)),
                    _ => Ok(Vec::new()),
                }
            }
            Ok(out) => Err(failed("conntrack", &a, &out)),
            Err(e) => Err(e),
        }
    }

    fn conntrack_delete_ip(&self, ip: IpAddr) -> Result<()> {
        let ip_str = ip.to_string();
        for flag in ["-s", "-d", "-r"] {
            let a = args(["-D", flag, &ip_str]);
            match self.output("conntrack", &a, None) {
                Ok(out) if out.success => {}
                Ok(out)
                    if out.stderr.contains("0 flow entries")
                        || out.stderr.contains("No such file") => {}
                Err(Error::Spawn { source, .. })
                    if source.kind() == std::io::ErrorKind::NotFound =>
                {
                    return Ok(());
                }
                Ok(out) => return Err(failed("conntrack", &a, &out)),
                Err(e) => return Err(e),
            }
        }
        Ok(())
    }

    fn vip_add(&self, interface: &str, addr: Ipv4Addr) -> Result<()> {
        let cidr = format!("{addr}/32");
        self.run("ip", &args(["addr", "replace", &cidr, "dev", interface]))?;
        // Best-effort gratuitous ARP to update neighboring L2 caches promptly.
        let addr_s = addr.to_string();
        let _ = self.output(
            "arping",
            &args(["-U", "-c", "1", "-I", interface, &addr_s]),
            None,
        );
        Ok(())
    }

    fn vip_remove(&self, interface: &str, addr: Ipv4Addr) -> Result<()> {
        let cidr = format!("{addr}/32");
        let a = args(["addr", "del", &cidr, "dev", interface]);
        let out = self.output("ip", &a, None)?;
        if out.success
            || out.stderr.contains("Cannot assign requested address")
            || out.stderr.contains("Address not found")
            || out.stderr.contains("Cannot find device")
        {
            Ok(())
        } else {
            Err(failed("ip", &a, &out))
        }
    }

    fn vip_has(&self, interface: &str, addr: Ipv4Addr) -> Result<bool> {
        let a = args(["-o", "-4", "addr", "show", "dev", interface]);
        let out = self.output("ip", &a, None)?;
        if !out.success {
            if out.stderr.contains("does not exist") || out.stderr.contains("Cannot find device") {
                return Ok(false);
            }
            return Err(failed("ip", &a, &out));
        }
        let needle = format!(" {addr}/");
        Ok(out.stdout.lines().any(|l| l.contains(&needle)))
    }

    fn mount_bind(&self, source: &str, target: &str, read_only: bool) -> Result<()> {
        self.run("mount", &args(["--bind", source, target]))?;
        if read_only {
            self.run("mount", &args(["-o", "remount,bind,ro", target]))?;
        }
        Ok(())
    }
}

/// Parses Linux `conntrack -L -o extended` or `/proc/net/nf_conntrack` output
/// into [`Conn`] records (TCP and UDP only).
fn parse_conntrack(out: &str) -> Vec<Conn> {
    let mut conns = Vec::new();
    for line in out.lines() {
        let tokens: Vec<&str> = line.split_whitespace().collect();
        let proto = match tokens.iter().find(|&&t| t == "tcp" || t == "udp") {
            Some(&p) => p,
            None => continue,
        };
        let mut src = Vec::new();
        let mut dst = Vec::new();
        let mut sport = Vec::new();
        let mut dport = Vec::new();
        let mut state = String::new();
        for &tok in &tokens {
            if let Some(v) = tok.strip_prefix("src=") {
                if let Ok(ip) = v.parse::<IpAddr>() {
                    src.push(ip);
                }
            } else if let Some(v) = tok.strip_prefix("dst=") {
                if let Ok(ip) = v.parse::<IpAddr>() {
                    dst.push(ip);
                }
            } else if let Some(v) = tok.strip_prefix("sport=") {
                if let Ok(p) = v.parse::<u16>() {
                    sport.push(p);
                }
            } else if let Some(v) = tok.strip_prefix("dport=") {
                if let Ok(p) = v.parse::<u16>() {
                    dport.push(p);
                }
            } else if state.is_empty()
                && !tok.starts_with('[')
                && !tok.contains('=')
                && tok.chars().all(|c| c.is_ascii_uppercase() || c == '_')
                && tok.len() >= 3
            {
                state = tok.to_owned();
            }
        }
        if src.len() < 2 || dst.len() < 2 || sport.len() < 2 || dport.len() < 2 {
            continue;
        }
        let orig_src = SocketAddr::new(src[0], sport[0]);
        let orig_dst = SocketAddr::new(dst[0], dport[0]);
        let rep_src = SocketAddr::new(src[1], sport[1]);
        let rep_dst = SocketAddr::new(dst[1], dport[1]);
        let addressed = (orig_dst != rep_src).then_some(orig_dst);
        let translated = (rep_dst != orig_src).then_some(rep_dst);
        conns.push(Conn {
            proto: proto.to_owned(),
            client: orig_src,
            translated,
            server: rep_src,
            addressed,
            state,
        });
    }
    conns
}

/// Mount points from `/proc/self/mounts` (fstab lines: source, mount point,
/// type, options, dump, pass) at or below `prefix`. Spaces in paths are
/// escaped as `\040`.
fn parse_mounts(out: &str, prefix: &str) -> Vec<String> {
    let prefix = prefix.trim_end_matches('/');
    out.lines()
        .filter_map(|l| l.split_whitespace().nth(1))
        .map(|p| p.replace("\\040", " "))
        .filter(|p| {
            p == prefix
                || p.strip_prefix(prefix)
                    .is_some_and(|rest| rest.starts_with('/'))
        })
        .collect()
}

/// Peers from `wg show <name> dump`: a line for the interface (private key,
/// public key, port, fwmark), then one per peer, tab-separated: public key,
/// preshared key, endpoint, allowed IPs, latest handshake, bytes received
/// and sent, keepalive.
fn parse_wg_dump(out: &str) -> Result<Vec<WgPeer>, String> {
    out.lines()
        .skip(1)
        .filter(|l| !l.trim().is_empty())
        .map(|line| {
            let cols: Vec<&str> = line.split('\t').collect();
            if cols.len() < 8 {
                return Err(format!("bad peer line {line:?}"));
            }
            let mut allowed_ips: Vec<IpNet> =
                cols[3].split(',').filter_map(|n| n.parse().ok()).collect();
            allowed_ips.sort();
            Ok(WgPeer {
                public_key: cols[0].to_owned(),
                endpoint: (cols[2] != "(none)").then(|| cols[2].to_owned()),
                allowed_ips,
                keepalive: cols[7].parse().ok(),
            })
        })
        .collect()
}

/// Sessions from Linux `iscsiadm -m session -P 3`.
fn parse_iscsiadm(out: &str) -> Vec<IscsiSession> {
    let mut sessions = Vec::new();
    let mut current: Option<IscsiSession> = None;
    let mut current_lun: Option<u32> = None;
    for raw in out.lines() {
        let line = raw.trim();
        if let Some(rest) = line.strip_prefix("Target:") {
            if let Some(s) = current.take() {
                sessions.push(s);
            }
            let target = rest.split_whitespace().next().unwrap_or("").to_owned();
            current = Some(IscsiSession {
                target,
                portal: String::new(),
                state: String::new(),
                failure: String::new(),
                luns: BTreeMap::new(),
            });
            current_lun = None;
            continue;
        }
        let Some(s) = current.as_mut() else {
            continue;
        };
        if let Some(rest) = line.strip_prefix("Current Portal:") {
            let portal = rest.trim().split(',').next().unwrap_or("").to_owned();
            s.portal = portal;
        } else if let Some(rest) = line.strip_prefix("iSCSI Session State:") {
            let st = rest.trim();
            s.state = if st == "LOGGED_IN" {
                "Connected".to_owned()
            } else {
                st.to_owned()
            };
        } else if let Some(idx) = line.find("Lun:") {
            let lun_str = line[idx + 4..].split_whitespace().next().unwrap_or("");
            current_lun = lun_str.parse().ok();
        } else if let Some(rest) = line.strip_prefix("Attached scsi disk ")
            && let (Some(lun), Some(dev)) = (current_lun.take(), rest.split_whitespace().next())
        {
            s.luns.insert(lun, dev.to_owned());
        }
    }
    if let Some(s) = current {
        sessions.push(s);
    }
    sessions
}

fn parse_dataset(line: &str) -> Option<Dataset> {
    let mut cols = line.split('\t');
    let name = cols.next()?.to_owned();
    let mountpoint = match cols.next()? {
        "-" | "none" | "legacy" => None,
        m => Some(m.to_owned()),
    };
    let quota = match cols.next()? {
        "0" | "-" | "none" => None,
        q => Some(q.parse().ok()?),
    };
    let is_volume = match cols.next()? {
        "volume" => true,
        "filesystem" => false,
        _ => return None,
    };
    let volsize = match cols.next()? {
        "-" | "none" | "0" => None,
        v => Some(v.parse().ok()?),
    };
    Some(Dataset {
        name,
        mountpoint,
        quota,
        is_volume,
        volsize,
    })
}

fn parse_dataset_space(line: &str) -> Option<DatasetSpace> {
    let mut cols = line.split('\t');
    let name = cols.next()?.to_owned();
    let used = cols.next()?.parse().ok()?;
    let avail = cols.next()?.parse().ok()?;
    Some(DatasetSpace { name, used, avail })
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;
    use crate::{Ipv4Net, Ipv6Net};

    /// Replies to each expected command line in order.
    struct Script {
        steps: Mutex<Vec<(String, Option<String>, CommandOutput)>>,
    }

    fn ok(stdout: &str) -> CommandOutput {
        CommandOutput {
            success: true,
            code: Some(0),
            stdout: stdout.into(),
            stderr: String::new(),
        }
    }

    fn err(stderr: &str) -> CommandOutput {
        CommandOutput {
            success: false,
            code: Some(1),
            stdout: String::new(),
            stderr: stderr.into(),
        }
    }

    fn err_code(code: i32, stderr: &str) -> CommandOutput {
        CommandOutput {
            success: false,
            code: Some(code),
            stdout: String::new(),
            stderr: stderr.into(),
        }
    }

    impl Script {
        fn shell(steps: Vec<(&str, CommandOutput)>) -> Shell<Script> {
            Shell::with_runner(Script {
                steps: Mutex::new(
                    steps
                        .into_iter()
                        .rev()
                        .map(|(cmd, out)| (cmd.to_owned(), None, out))
                        .collect(),
                ),
            })
        }

        fn shell_with_stdin(steps: Vec<(&str, Option<&str>, CommandOutput)>) -> Shell<Script> {
            Shell::with_runner(Script {
                steps: Mutex::new(
                    steps
                        .into_iter()
                        .rev()
                        .map(|(cmd, input, out)| (cmd.to_owned(), input.map(str::to_owned), out))
                        .collect(),
                ),
            })
        }
    }

    impl Runner for Script {
        fn path_exists(&self, _path: &str) -> bool {
            true
        }

        fn run(
            &self,
            program: &str,
            args: &[String],
            stdin: Option<&str>,
        ) -> std::io::Result<CommandOutput> {
            let got = describe(program, args);
            let (want, want_stdin, out) = self
                .steps
                .lock()
                .unwrap()
                .pop()
                .unwrap_or_else(|| panic!("unexpected command {got:?}"));
            assert_eq!(got, want);
            if let Some(expected_in) = want_stdin {
                assert_eq!(stdin, Some(expected_in.as_str()));
            }
            if program == "nft" && args.contains(&"-f".to_owned()) {
                assert!(stdin.is_some(), "nft scripts go on stdin");
            }
            Ok(out)
        }
    }

    impl Drop for Script {
        fn drop(&mut self) {
            let left = self.steps.lock().unwrap();
            if !std::thread::panicking() {
                assert!(left.is_empty(), "commands not run: {left:?}");
            }
        }
    }

    #[cfg(unix)]
    #[test]
    fn host_runs_with_input() {
        let out = Host.run("wc", &args(["-c"]), Some("hello")).unwrap();
        assert_eq!((out.success, out.stdout.trim()), (true, "5"));
        let big = "x".repeat(1 << 20);
        let out = Host.run("cat", &[], Some(&big)).unwrap();
        assert_eq!(out.stdout.len(), big.len());
        let script = args(["-c", "echo refused >&2; exit 3"]);
        let out = Host.run("sh", &script, Some(&big)).unwrap();
        assert!(!out.success);
        assert_eq!(out.stderr.trim(), "refused");
    }

    #[test]
    fn mount_sources_are_not_options() {
        let sh = Script::shell(vec![]);
        for source in ["-a:/export", "files:/ex\tport", "files:/ex\nport"] {
            assert!(
                matches!(
                    sh.mount_fs("nfs", source, "/var/run/legion/v", ""),
                    Err(Error::Failed { .. })
                ),
                "{source:?}"
            );
        }
    }

    #[test]
    fn modules_linux() {
        let sh = Script::shell(vec![
            ("test -d /sys/module/br_netfilter", ok("")),
            ("test -d /sys/module/overlay", err("")),
            ("modinfo -F filename overlay", ok("(builtin)\n")),
            ("test -d /sys/module/wireguard", err("")),
            (
                "modinfo -F filename wireguard",
                ok("/lib/modules/7.3/kernel/drivers/net/wireguard/wireguard.ko.zst\n"),
            ),
            ("test -d /sys/module/nope", err("")),
            (
                "modinfo -F filename nope",
                err("modinfo: ERROR: Module nope not found.\n"),
            ),
            ("modprobe wireguard", ok("")),
        ]);
        assert_eq!(sh.kld_state("br-netfilter").unwrap(), KldState::Loaded);
        assert_eq!(sh.kld_state("overlay").unwrap(), KldState::Loaded);
        assert_eq!(sh.kld_state("wireguard").unwrap(), KldState::Available);
        assert_eq!(sh.kld_state("nope").unwrap(), KldState::Missing);
        sh.kld_load("wireguard").unwrap();
    }

    #[test]
    fn netns_and_pod_network() {
        let sh = Script::shell(vec![
            ("ip netns add legion-pod1", ok("")),
            (
                "ip netns add legion-pod1",
                err("Cannot create namespace file: File exists"),
            ),
            ("ip netns list", ok("legion-pod1 (id: 0)\nlegion-pod2\n")),
            ("ip link add name legion0 type bridge", ok("")),
            ("ip addr replace 10.200.3.1/24 dev legion0", ok("")),
            ("ip link set dev legion0 mtu 1420 up", ok("")),
            ("ip link add veth0a type veth peer name veth0b", ok("")),
            ("ip link set dev veth0a master legion0", ok("")),
            (
                "ip link set dev veth0a type bridge_slave hairpin on",
                ok(""),
            ),
            ("ip link set dev veth0b netns legion-pod1", ok("")),
            (
                "ip -n legion-pod1 addr replace 10.200.3.17/24 dev veth0b",
                ok(""),
            ),
            ("ip -n legion-pod1 link set dev veth0b mtu 1420 up", ok("")),
            (
                "ip -n legion-pod1 -6 addr replace fd00:10:200:3::11/64 dev veth0b nodad",
                ok(""),
            ),
            (
                "ip -n legion-pod1 -o -6 addr show dev veth0b scope global",
                ok(
                    "5: veth0b    inet6 fd00:10:200:3::11/64 scope global nodad \\ valid_lft forever\n\
                    5: veth0b    inet6 fd00:10:200::11/64 scope global \\ valid_lft forever\n",
                ),
            ),
            (
                "ip -n legion-pod1 -6 addr del fd00:10:200::11/64 dev veth0b",
                ok(""),
            ),
            (
                "ip -n legion-pod1 route replace default via 10.200.3.1",
                ok(""),
            ),
            (
                "ip -n legion-pod1 -6 route replace default via fd00:10:200:3::1",
                ok(""),
            ),
            ("ip route replace 10.200.2.0/24 via 100.64.0.2", ok("")),
            (
                "ip -n legion-pod1 -o link show",
                ok(
                    "1: lo: <LOOPBACK,UP,LOWER_UP> mtu 65536\n5: veth0b@if4: <BROADCAST,MULTICAST,UP,LOWER_UP> mtu 1420\n",
                ),
            ),
            ("ip netns delete legion-pod1", ok("")),
            (
                "ip netns delete gone",
                err("Cannot remove namespace file \"/run/netns/gone\": No such file or directory"),
            ),
        ]);
        sh.netns_create("legion-pod1").unwrap();
        sh.netns_create("legion-pod1").unwrap();
        assert_eq!(sh.netns_list().unwrap(), ["legion-pod1", "legion-pod2"]);
        sh.bridge_create("legion0").unwrap();
        sh.interface_configure(
            None,
            "legion0",
            &IfConfig {
                addr: Some("10.200.3.1/24".parse().unwrap()),
                mtu: Some(1420),
                up: true,
                ..Default::default()
            },
        )
        .unwrap();
        sh.veth_create("veth0a", "veth0b").unwrap();
        sh.bridge_add_member("legion0", "veth0a").unwrap();
        sh.interface_move("veth0b", "legion-pod1").unwrap();
        sh.interface_configure(
            Some("legion-pod1"),
            "veth0b",
            &IfConfig {
                addr: Some("10.200.3.17/24".parse().unwrap()),
                addr6: Some("fd00:10:200:3::11/64".parse::<Ipv6Net>().unwrap()),
                mtu: Some(1420),
                up: true,
            },
        )
        .unwrap();
        sh.route_add(
            Some("legion-pod1"),
            Destination::Default,
            Ipv4Addr::new(10, 200, 3, 1).into(),
        )
        .unwrap();
        sh.route_add(
            Some("legion-pod1"),
            Destination::Default6,
            "fd00:10:200:3::1".parse().unwrap(),
        )
        .unwrap();
        sh.route_add(
            None,
            Destination::Net("10.200.2.9/24".parse::<Ipv4Net>().unwrap()),
            Ipv4Addr::new(100, 64, 0, 2).into(),
        )
        .unwrap();
        assert_eq!(
            sh.interfaces(Some("legion-pod1")).unwrap(),
            ["lo", "veth0b"]
        );
        sh.netns_delete("legion-pod1").unwrap();
        assert!(matches!(sh.netns_delete("gone"), Err(Error::NotFound(_))));
    }

    #[test]
    fn ether_and_routes_and_sysctls() {
        let sh = Script::shell(vec![
            (
                "ip -o link show dev veth0a",
                ok(
                    "4: veth0a@if5: <BROADCAST,MULTICAST,UP> mtu 1500 qdisc noqueue state UP \\ link/ether c2:c4:69:1c:c3:ed brd ff:ff:ff:ff:ff:ff\n",
                ),
            ),
            (
                "ip -o link show dev lo",
                ok(
                    "1: lo: <LOOPBACK,UP> mtu 65536 \\ link/loopback 00:00:00:00:00:00 brd 00:00:00:00:00:00\n",
                ),
            ),
            ("ip link set dev lp0123 address c2:c4:69:1c:c3:ed", ok("")),
            (
                "ip -4 route show default",
                ok("default via 192.168.100.1 dev ens3 proto dhcp metric 100\n"),
            ),
            ("ip -4 route show default", ok("")),
            (
                "sysctl -w net.ipv4.ip_forward=1",
                ok("net.ipv4.ip_forward = 1\n"),
            ),
            ("sysctl -n net.ipv4.ip_forward", ok("1\n")),
        ]);
        assert_eq!(sh.interface_ether("veth0a").unwrap(), "c2:c4:69:1c:c3:ed");
        assert!(matches!(sh.interface_ether("lo"), Err(Error::Parse { .. })));
        sh.interface_set_ether("lp0123", "c2:c4:69:1c:c3:ed")
            .unwrap();
        assert_eq!(sh.default_interface().unwrap().as_deref(), Some("ens3"));
        assert_eq!(sh.default_interface().unwrap(), None);
        sh.sysctl_set("net.ipv4.ip_forward", "1").unwrap();
        assert_eq!(sh.sysctl_get("net.ipv4.ip_forward").unwrap(), "1");
    }

    #[test]
    fn wireguard() {
        let key = "IKZKpQMHH2P54bdfaIAH2z5gZ5z/zMKXR3aVlYeff1U=";
        let public = "bHl/X2scPeKxboeUJP6EVXRQT6n3N0uWVAj/pVg5rj0=";
        let peer = "5nbajeT02rOuwRCUy6ojUtx5QYfcxNWsyvKG+zkJDlY=";
        let dump = format!(
            "{key}\t{public}\t51820\toff\n\
             {peer}\t(none)\t192.168.251.2:51820\t10.200.2.0/24,100.64.2.1/32,fd00:10:200:2::/64\t1793078934\t644\t784\t25\n\
             x6TAvtkCJ4t2nKnVPZvb4CFNTsbtUH0cDNzEhsEyd0A=\t(none)\t(none)\t(none)\t0\t0\t0\toff\n"
        );
        let set = format!(
            "wg set wg0 peer {peer} endpoint 192.168.251.2:51820 \
             allowed-ips 100.64.2.1/32,10.200.2.0/24,fd00:10:200:2::/64 persistent-keepalive 25"
        );
        let remove = format!("wg set wg0 peer {peer} remove");
        let sh = Script::shell(vec![
            ("wg genkey", ok(&format!("{key}\n"))),
            ("wg pubkey", ok(&format!("{public}\n"))),
            ("ip link add dev wg0 type wireguard", ok("")),
            (
                "wg set wg0 private-key /dev/stdin listen-port 51820",
                ok(""),
            ),
            ("wg show wg0 dump", ok(&dump)),
            (&set, ok("")),
            (&remove, ok("")),
            ("ip route replace 10.200.0.0/16 dev wg0", ok("")),
            ("ip -6 route replace fd00:10:200::/48 dev wg0", ok("")),
        ]);
        assert_eq!(sh.wg_genkey().unwrap(), key);
        assert_eq!(sh.wg_pubkey(key).unwrap(), public);
        sh.wg_create("wg0").unwrap();
        sh.wg_configure("wg0", key, 51820).unwrap();
        let net = |s: &str| s.parse::<IpNet>().unwrap();
        let peers = sh.wg_peers("wg0").unwrap();
        assert_eq!(
            peers[0],
            WgPeer {
                public_key: peer.into(),
                endpoint: Some("192.168.251.2:51820".into()),
                allowed_ips: vec![
                    net("10.200.2.0/24"),
                    net("100.64.2.1/32"),
                    net("fd00:10:200:2::/64")
                ],
                keepalive: Some(25),
            }
        );
        assert_eq!((&peers[1].endpoint, peers[1].keepalive), (&None, None));
        assert!(peers[1].allowed_ips.is_empty());
        sh.wg_set_peer(
            "wg0",
            &WgPeer {
                allowed_ips: vec![
                    net("100.64.2.1/32"),
                    net("10.200.2.0/24"),
                    net("fd00:10:200:2::/64"),
                ],
                ..peers[0].clone()
            },
        )
        .unwrap();
        sh.wg_remove_peer("wg0", peer).unwrap();
        let v4 = "10.200.0.0/16".parse().unwrap();
        sh.route_to_interface(None, Destination::Net(v4), "wg0")
            .unwrap();
        let v6 = "fd00:10:200::/48".parse().unwrap();
        sh.route_to_interface(None, Destination::Net6(v6), "wg0")
            .unwrap();
    }

    #[test]
    fn nftables() {
        let sh = Script::shell_with_stdin(vec![
            ("nft -f -", Some("table inet legion {}\n"), ok("")),
            (
                "nft list table inet legion",
                None,
                ok("table inet legion {\n}\n"),
            ),
            (
                "nft list table inet missing",
                None,
                err("Error: No such file or directory\n"),
            ),
            (
                "nft -f -",
                Some(
                    "flush set inet legion svc_web\nadd element inet legion svc_web { 10.200.3.17, 10.200.3.18 }\n",
                ),
                ok(""),
            ),
            ("nft -f -", Some("flush set inet legion svc_web\n"), ok("")),
            ("nft delete table inet legion", None, ok("")),
            (
                "nft delete table inet gone",
                None,
                err("Error: No such file or directory\n"),
            ),
        ]);
        sh.nft_apply("table inet legion {}\n").unwrap();
        assert!(
            sh.nft_list_table("inet", "legion")
                .unwrap()
                .contains("legion")
        );
        assert!(sh.nft_list_table("inet", "missing").unwrap().is_empty());
        sh.nft_replace_set(
            "inet",
            "legion",
            "svc_web",
            &["10.200.3.17".into(), "10.200.3.18".into()],
        )
        .unwrap();
        sh.nft_replace_set("inet", "legion", "svc_web", &[])
            .unwrap();
        sh.nft_delete_table("inet", "legion").unwrap();
        sh.nft_delete_table("inet", "gone").unwrap();
    }

    #[test]
    fn cgroups_via_shell() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("cgroup.controllers"), "cpu memory pids\n").unwrap();
        let sh = Script::shell(vec![]).with_cgroup_root(root.path());
        assert_eq!(sh.cgroup_controllers().unwrap(), ["cpu", "memory", "pids"]);
        sh.cgroup_set_limits(
            "legion/p1/app",
            &CgroupLimits {
                memory_max: Some(64 << 20),
                cpu_quota_us: Some(50_000),
                cpu_period_us: None,
                pids_max: Some(64),
                cpuset_cpus: None,
            },
        )
        .unwrap();
        let dir = root.path().join("legion/p1/app");
        std::fs::write(dir.join("memory.current"), "1048576\n").unwrap();
        std::fs::write(dir.join("cpu.stat"), "usage_usec 42000\n").unwrap();
        std::fs::write(dir.join("pids.current"), "3\n").unwrap();
        let usage = sh.cgroup_usage("legion/p1/app").unwrap();
        assert_eq!(usage.memory_current, 1_048_576);
        assert_eq!(usage.cpu_usage_usec, 42_000);
        assert_eq!(usage.pids_current, 3);
    }

    #[test]
    fn mounts_and_bind() {
        let sh = Script::shell(vec![
            (
                "mount -t tmpfs -o mode=0700,size=1048576 tmpfs /var/run/legion/tasks/t1",
                ok(""),
            ),
            ("mount --bind /src /dst", ok("")),
            ("mount -o remount,bind,ro /dst", ok("")),
            (
                "cat /proc/self/mounts",
                ok("/dev/sda2 / ext4 rw,relatime 0 0\n\
                    tmpfs /var/run/legion/tasks/t1 tmpfs rw,size=1048576,mode=0700 0 0\n\
                    tmpfs /var/run/legion/tasks-other tmpfs rw 0 0\n\
                    /src /var/run/legion/tasks/t1/web/x\\040y ext4 ro 0 0\n"),
            ),
            (
                "umount /var/run/legion/tasks/t1",
                err("umount: target is busy"),
            ),
            ("umount -l /var/run/legion/tasks/t1", ok("")),
        ]);
        sh.mount_tmpfs("/var/run/legion/tasks/t1", Some(1 << 20), 0o700)
            .unwrap();
        sh.mount_bind("/src", "/dst", true).unwrap();
        assert_eq!(
            sh.mounts("/var/run/legion/tasks/").unwrap(),
            [
                "/var/run/legion/tasks/t1",
                "/var/run/legion/tasks/t1/web/x y"
            ]
        );
        sh.unmount("/var/run/legion/tasks/t1").unwrap();
    }

    #[test]
    fn storage_linux() {
        let sessions = "\
iSCSI Transport Class version 2.0-870
Target: iqn.2026-10.lan.legion:spike (non-flash)
\tCurrent Portal: 127.0.0.1:3260,1
\t\tiSCSI Session State: LOGGED_IN
\t\tChannel 00 Id 0 Lun: 0
\t\t\tAttached scsi disk sdb\t\tState: running
\t\tChannel 00 Id 0 Lun: 1
\t\t\tAttached scsi disk sdc\t\tState: running
";
        let spike = "iqn.2026-10.lan.legion:spike";
        let sh = Script::shell(vec![
            ("iscsiadm -m session -P 3", ok(sessions)),
            (
                &format!("iscsiadm -m node -T {spike} -p 127.0.0.1:3260 -o new"),
                ok(""),
            ),
            (
                &format!("iscsiadm -m node -T {spike} -p 127.0.0.1:3260 --login"),
                ok(""),
            ),
            ("iscsiadm -m session -P 3", ok(sessions)),
            (&format!("iscsiadm -m node -T {spike} --logout"), ok("")),
            (
                "iscsiadm -m session -P 3",
                err("iscsiadm: No active sessions.\n"),
            ),
            ("blkid -p -o value -s TYPE /dev/sdb", ok("ext4\n")),
            ("fsck -p /dev/sdb", err_code(1, "recovered journal\n")),
            (
                "fsck -p /dev/sdd",
                err_code(4, "UNEXPECTED INCONSISTENCY\n"),
            ),
            ("blkid -p -o value -s TYPE /dev/sdc", err_code(2, "")),
        ]);
        let s = sh.iscsi_sessions().unwrap();
        assert_eq!(s.len(), 1);
        assert!(s[0].connected());
        assert_eq!(s[0].target, spike);
        assert_eq!(s[0].portal, "127.0.0.1:3260");
        assert_eq!(
            s[0].luns,
            BTreeMap::from([(0, "sdb".into()), (1, "sdc".into())])
        );
        sh.iscsi_attach("127.0.0.1:3260", spike).unwrap();
        sh.iscsi_detach(spike).unwrap();
        assert_eq!(sh.fs_type("/dev/sdb").unwrap().as_deref(), Some("ext4"));
        sh.fsck_preen("/dev/sdb").unwrap();
        assert!(sh.fsck_preen("/dev/sdd").is_err());
        assert_eq!(sh.fs_type("/dev/sdc").unwrap(), None);
    }

    #[test]
    fn zfs() {
        let sh = Script::shell(vec![
            (
                "zfs create -p -o quota=10737418240 tank/legion/volumes/shop/data",
                ok(""),
            ),
            (
                "zfs list -H -p -r -t filesystem,volume -o name,mountpoint,quota,type,volsize tank/legion",
                ok(
                    "tank/legion\t/var/db/legion/zfs\t0\tfilesystem\t-\ntank/legion/volumes/shop/data\t/var/db/legion/zfs/volumes/shop/data\t10737418240\tfilesystem\t-\ntank/legion/podman\tnone\t0\tfilesystem\t-\ntank/legion/volumes/shop/disk\t-\t-\tvolume\t21474836480\n",
                ),
            ),
            (
                "zfs list -H -p -r -t filesystem,volume -o name,mountpoint,quota,type,volsize tank/nothing",
                err("cannot open 'tank/nothing': dataset does not exist"),
            ),
            ("zfs snapshot tank/legion/volumes/shop/data@t1", ok("")),
            (
                "zfs clone -o mountpoint=/c tank/legion/volumes/shop/data@t1 tank/c",
                ok(""),
            ),
            ("zfs destroy -r tank/legion/volumes/shop/data", ok("")),
        ]);
        sh.zfs_create("tank/legion/volumes/shop/data", &[("quota", "10737418240")])
            .unwrap();
        let ds = sh.zfs_list("tank/legion").unwrap();
        assert_eq!(ds.len(), 4);
        assert_eq!(ds[0].quota, None);
        assert!(!ds[0].is_volume);
        assert_eq!(ds[1].quota, Some(10 << 30));
        assert_eq!(ds[2].mountpoint, None);
        assert!(ds[3].is_volume);
        assert_eq!(ds[3].volsize, Some(20 << 30));
        assert_eq!(ds[3].mountpoint, None);
        assert!(sh.zfs_list("tank/nothing").unwrap().is_empty());
        sh.zfs_snapshot("tank/legion/volumes/shop/data@t1").unwrap();
        sh.zfs_clone(
            "tank/legion/volumes/shop/data@t1",
            "tank/c",
            &[("mountpoint", "/c")],
        )
        .unwrap();
        sh.zfs_destroy("tank/legion/volumes/shop/data", true)
            .unwrap();
    }

    #[test]
    fn a_dataset_made_meanwhile_is_made() {
        let sh = Script::shell(vec![
            (
                "zfs create -p -o mountpoint=none p/containers",
                err("cannot create 'p/containers': dataset already exists"),
            ),
            (
                "zfs create -p p/full",
                err("cannot create 'p/full': out of space"),
            ),
        ]);
        sh.zfs_create("p/containers", &[("mountpoint", "none")])
            .unwrap();
        assert!(sh.zfs_create("p/full", &[]).is_err());
    }

    #[test]
    fn zfs_space_and_net_bytes() {
        let proc_net_dev = "\
Inter-|   Receive                                                |  Transmit
 face |bytes    packets errs drop fifo frame compressed multicast|bytes    packets errs drop fifo colls carrier compressed
    lo: 50000 100 0 0 0 0 0 0 50000 100 0 0 0 0 0 0
  ens3: 12000 10 0 0 0 0 0 0 8000 10 0 0 0 0 0 0
legion0: 3000 5 0 0 0 0 0 0 3000 5 0 0 0 0 0 0
veth0a: 4000 5 0 0 0 0 0 0 4000 5 0 0 0 0 0 0
   wg0: 3000 5 0 0 0 0 0 0 2000 5 0 0 0 0 0 0
";
        let sh = Script::shell(vec![
            (
                "zfs list -H -p -r -t filesystem,volume -o name,used,avail tank/legion",
                ok(
                    "tank/legion\t536870912\t10737418240\ntank/legion/volumes/shop/db\t268435456\t2147483648\n",
                ),
            ),
            (
                "zfs list -H -p -r -t filesystem,volume -o name,used,avail tank/missing",
                err("cannot open 'tank/missing': dataset does not exist"),
            ),
            ("cat /proc/net/dev", ok(proc_net_dev)),
        ]);
        let ds = sh.zfs_space("tank/legion").unwrap();
        assert_eq!(ds.len(), 2);
        assert_eq!(ds[0].used, 536_870_912);
        assert_eq!(ds[0].avail, 10_737_418_240);
        assert!(sh.zfs_space("tank/missing").unwrap().is_empty());
        assert_eq!(sh.net_bytes().unwrap(), (15_000, 10_000));
    }

    #[test]
    fn zfs_pool_io_reads_linux_kstat() {
        let kstat = "\
23 1 0x01 -1 144 37841928371 91827364512
nread    nwritten reads    writes   wtime    wlentime wupdate  rtime    rlentime rupdate  wcnt     rcnt
124000   4104192  105      42       0        0        0        0        0        0        0        0
";
        let sh = Script::shell(vec![
            ("cat /proc/spl/kstat/zfs/zroot/io", ok(kstat)),
            (
                "cat /proc/spl/kstat/zfs/missing/io",
                err("cat: /proc/spl/kstat/zfs/missing/io: No such file or directory"),
            ),
        ]);
        assert_eq!(
            sh.zfs_pool_io("zroot").unwrap(),
            PoolIo {
                read_bytes: 124_000,
                written_bytes: 4_104_192,
                reads: 105,
                writes: 42,
            }
        );
        assert_eq!(sh.zfs_pool_io("missing").unwrap(), PoolIo::default());
    }

    #[test]
    fn zfs_send_size_parses_dry_run_output() {
        let full = "full\ttank/vol@snap1\t1048576\nsize\t1048576\n";
        let inc = "incremental\ttank/vol@snap1\ttank/vol@snap2\t4096\nsize\t4096\n";
        let resume =
            "resume token contents:\ntoguid = 123\ntoname = tank/vol@snap1\nsize\t524288\n";
        assert_eq!(send_size(full), Some(1_048_576));
        assert_eq!(send_size(inc), Some(4_096));
        assert_eq!(send_size(resume), Some(524_288));
        assert_eq!(send_size("no size line\n"), None);

        let sh = Script::shell(vec![
            ("zfs send -nP -L -c -e tank/vol@snap1", ok(full)),
            ("zfs send -nP -L -c -e -i @snap1 tank/vol@snap2", ok(inc)),
            ("zfs send -nP -t tok-1", ok(resume)),
        ]);
        assert_eq!(
            sh.zfs_send_size("tank/vol@snap1", None).unwrap(),
            Some(1_048_576)
        );
        assert_eq!(
            sh.zfs_send_size("tank/vol@snap2", Some("snap1")).unwrap(),
            Some(4_096)
        );
        assert_eq!(sh.zfs_send_resume_size("tok-1").unwrap(), Some(524_288));
    }

    #[test]
    fn conntrack_parses_nat_and_deletes_ip() {
        let sample = "\
ipv4     2 tcp      6 431999 ESTABLISHED src=10.200.0.3 dst=10.201.0.3 sport=30236 dport=3000 src=10.200.0.5 dst=10.200.0.1 sport=3000 dport=56952 [ASSURED] mark=2 use=1
ipv6    10 udp     17 29 src=fd00:10:200:0::3 dst=fd00:10:201::3 sport=41000 dport=53 src=fd00:10:200:0::5 dst=fd00:10:200:0::3 sport=5353 dport=41000 mark=0 use=1
ipv4     2 icmp     1 29 src=10.200.0.3 dst=8.8.8.8 type=8 code=0 id=1 src=8.8.8.8 dst=192.168.1.5 type=0 code=0 id=1
";
        let sh = Script::shell(vec![
            ("conntrack -L -o extended", ok(sample)),
            (
                "conntrack -D -s 10.200.0.5",
                ok("1 flow entries have been deleted.\n"),
            ),
            (
                "conntrack -D -d 10.200.0.5",
                err("conntrack v1.4.8: 0 flow entries have been deleted.\n"),
            ),
            (
                "conntrack -D -r 10.200.0.5",
                ok("1 flow entries have been deleted.\n"),
            ),
        ]);
        let conns = sh.conntrack_list().unwrap();
        assert_eq!(conns.len(), 2);
        assert_eq!(conns[0].proto, "tcp");
        assert_eq!(conns[0].client, "10.200.0.3:30236".parse().unwrap());
        assert_eq!(conns[0].server, "10.200.0.5:3000".parse().unwrap());
        assert_eq!(conns[0].addressed, Some("10.201.0.3:3000".parse().unwrap()));
        assert_eq!(
            conns[0].translated,
            Some("10.200.0.1:56952".parse().unwrap())
        );
        assert_eq!(conns[0].state, "ESTABLISHED");
        assert_eq!(conns[1].proto, "udp");
        assert_eq!(
            conns[1].addressed,
            Some("[fd00:10:201::3]:53".parse().unwrap())
        );
        assert_eq!(conns[1].translated, None);
        sh.conntrack_delete_ip(Ipv4Addr::new(10, 200, 0, 5).into())
            .unwrap();
    }

    #[test]
    fn vip_add_check_remove_and_netns_rename() {
        let sh = Script::shell(vec![
            ("ip addr replace 192.0.2.100/32 dev eth0", ok("")),
            ("arping -U -c 1 -I eth0 192.0.2.100", ok("")),
            (
                "ip -o -4 addr show dev eth0",
                ok(
                    "2: eth0    inet 192.0.2.10/24 brd 192.0.2.255 scope global eth0\n2: eth0    inet 192.0.2.100/32 scope global eth0\n",
                ),
            ),
            ("ip addr del 192.0.2.100/32 dev eth0", ok("")),
            (
                "ip addr del 192.0.2.100/32 dev eth0",
                err("RTNETLINK answers: Cannot assign requested address\n"),
            ),
            (
                "ip -o -4 addr show dev eth0",
                ok("2: eth0    inet 192.0.2.10/24 brd 192.0.2.255 scope global eth0\n"),
            ),
            ("ip -n pod1 link set dev vp1 name eth0", ok("")),
        ]);
        let vip = Ipv4Addr::new(192, 0, 2, 100);
        sh.vip_add("eth0", vip).unwrap();
        assert!(sh.vip_has("eth0", vip).unwrap());
        sh.vip_remove("eth0", vip).unwrap();
        sh.vip_remove("eth0", vip).unwrap();
        assert!(!sh.vip_has("eth0", vip).unwrap());
        sh.interface_rename_in(Some("pod1"), "vp1", "eth0").unwrap();
    }

    #[test]
    fn errors_carry_command_and_message() {
        let sh = Script::shell(vec![(
            "ip link delete veth9a",
            err("Cannot find device \"veth9a\"\n"),
        )]);
        let e = sh.interface_destroy("veth9a").unwrap_err();
        assert_eq!(
            e.to_string(),
            "ip link delete veth9a: Cannot find device \"veth9a\""
        );
    }
}
