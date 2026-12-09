//! Linux system operations the agent needs: network namespaces, veth pairs,
//! bridges, routes, WireGuard, floating VIPs, cgroups v2, nftables, conntrack,
//! OpenZFS datasets/zvols, mounts, and open-iscsi.
//!
//! [`Sys`] is the interface. [`Shell`] implements it by running `ip`, `wg`,
//! `nft`, `conntrack`, `modprobe`, `modinfo`, `sysctl`, `zfs`, `mount`,
//! `umount`, `blkid`, `fsck`, and `iscsiadm`, and reading/writing Linux kernel
//! interfaces (`cgroupfs`, `/proc/self/mounts`, `/proc/net/dev`,
//! `/proc/spl/kstat/zfs`). [`FakeSys`] keeps the same state in memory for tests
//! of the layers above.
//!
//! Methods block; async callers run them on the blocking pool.

use std::collections::BTreeMap;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::str::FromStr;

pub mod cgroup;
pub mod check;
mod fake;
pub mod live;
mod shell;

pub use cgroup::{CgroupLimits, CgroupUsage};
pub use fake::{FakeSys, FakeWireGuard};
pub use shell::{CommandOutput, Host, Runner, Shell};

#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("{command}: {message}")]
    Failed { command: String, message: String },
    #[error("running {command}: {source}")]
    Spawn {
        command: String,
        source: std::io::Error,
    },
    #[error("{command}: unexpected output: {message}")]
    Parse { command: String, message: String },
    #[error("{0} not found")]
    NotFound(String),
}

pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Where a kernel module stands.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KldState {
    /// In the kernel, loaded or compiled in.
    Loaded,
    /// Not in the kernel, with a module file available to `modprobe`.
    Available,
    Missing,
}

/// The system operations, grouped by subsystem. Interface and route methods
/// take an optional network namespace: `None` is the host network stack,
/// `Some(ns)` a named Linux network namespace (`/run/netns/<ns>`), reached
/// with `ip -n <ns>`.
pub trait Sys: Send + Sync {
    /// Loads a kernel module unless it is loaded already (`modprobe`).
    fn kld_load(&self, module: &str) -> Result<()>;
    /// Whether a module is in the kernel (loaded or built-in) or available via
    /// `modprobe`. Loads nothing.
    fn kld_state(&self, module: &str) -> Result<KldState>;

    // Network namespaces and interfaces (iproute2).

    /// Creates a named Linux network namespace (`/run/netns/<name>`).
    /// Idempotent if it already exists.
    fn netns_create(&self, name: &str) -> Result<()>;
    /// Deletes a named Linux network namespace. Missing is [`Error::NotFound`].
    fn netns_delete(&self, name: &str) -> Result<()>;
    /// Lists named Linux network namespaces.
    fn netns_list(&self) -> Result<Vec<String>>;
    /// Creates a Linux `veth` pair (`host` and `peer`) in the host network
    /// namespace.
    fn veth_create(&self, host: &str, peer: &str) -> Result<()>;

    fn interfaces(&self, netns: Option<&str>) -> Result<Vec<String>>;
    /// Creates a bridge named `name` in the host stack.
    fn bridge_create(&self, name: &str) -> Result<()>;
    fn interface_destroy(&self, name: &str) -> Result<()>;
    /// Renames a host interface (at most 15 characters).
    fn interface_rename(&self, name: &str, new_name: &str) -> Result<()>;
    /// Renames an interface in the host stack (`None`) or inside `netns` (`Some(ns)`).
    fn interface_rename_in(&self, netns: Option<&str>, name: &str, new_name: &str) -> Result<()>;
    fn bridge_add_member(&self, bridge: &str, member: &str) -> Result<()>;
    /// A host interface's Ethernet address (`link/ether`).
    fn interface_ether(&self, name: &str) -> Result<String>;
    /// Gives a host interface another Ethernet address.
    fn interface_set_ether(&self, name: &str, ether: &str) -> Result<()>;
    /// Moves a host interface into a named network namespace.
    fn interface_move(&self, name: &str, netns: &str) -> Result<()>;
    fn interface_configure(&self, netns: Option<&str>, name: &str, config: &IfConfig)
    -> Result<()>;
    /// Routes `dest` through `gateway`, which is of the same family.
    fn route_add(&self, netns: Option<&str>, dest: Destination, gateway: IpAddr) -> Result<()>;
    fn route_delete(&self, netns: Option<&str>, dest: Destination) -> Result<()>;
    /// Routes `dest` out of `interface` with no gateway, replacing any
    /// route to `dest` already there.
    fn route_to_interface(
        &self,
        netns: Option<&str>,
        dest: Destination,
        interface: &str,
    ) -> Result<()>;

    // Floating VIPs (host only).

    /// Assigns a floating `/32` VIP on `interface` and announces it via gratuitous ARP.
    fn vip_add(&self, interface: &str, addr: Ipv4Addr) -> Result<()>;
    /// Removes a floating `/32` VIP from `interface`; missing is fine.
    fn vip_remove(&self, interface: &str, addr: Ipv4Addr) -> Result<()>;
    /// Whether `addr` is currently assigned on `interface`.
    fn vip_has(&self, interface: &str, addr: Ipv4Addr) -> Result<bool>;

    // WireGuard (host only). Keys are base64, as `wg` prints them.

    /// A new private key.
    fn wg_genkey(&self) -> Result<String>;
    /// The public key of a private one.
    fn wg_pubkey(&self, private_key: &str) -> Result<String>;
    /// Creates the WireGuard interface `name`.
    fn wg_create(&self, name: &str) -> Result<()>;
    /// Sets the interface's private key and the UDP port it listens on.
    fn wg_configure(&self, name: &str, private_key: &str, port: u16) -> Result<()>;
    fn wg_peers(&self, name: &str) -> Result<Vec<WgPeer>>;
    /// Adds a peer or updates it: its allowed IPs and keepalive are
    /// replaced, its endpoint only when one is given (otherwise WireGuard
    /// keeps the one it learned).
    fn wg_set_peer(&self, name: &str, peer: &WgPeer) -> Result<()>;
    /// Removes a peer; one not there is fine.
    fn wg_remove_peer(&self, name: &str, public_key: &str) -> Result<()>;

    // Processes, host metrics, and sysctls.

    /// Kills a process (`SIGKILL`); one already gone is fine.
    fn kill(&self, pid: u32) -> Result<()>;
    /// The interface of the default route, if there is one.
    fn default_interface(&self) -> Result<Option<String>>;
    /// Bytes received and sent on the host's external and mesh interfaces.
    fn net_bytes(&self) -> Result<(u64, u64)> {
        Ok((0, 0))
    }
    /// What ZFS pool `pool` has read and written since boot
    /// (`/proc/spl/kstat/zfs/<pool>/io`).
    fn zfs_pool_io(&self, pool: &str) -> Result<PoolIo> {
        let _ = pool;
        Ok(PoolIo::default())
    }
    /// Sets a kernel variable (`sysctl -w name=value`).
    fn sysctl_set(&self, name: &str, value: &str) -> Result<()>;
    /// A kernel variable's value (`sysctl -n name`).
    fn sysctl_get(&self, name: &str) -> Result<String>;

    // cgroups v2.

    /// Unified cgroups v2 controllers enabled at the cgroup root; empty if
    /// cgroups v2 is not mounted.
    fn cgroup_controllers(&self) -> Result<Vec<String>>;
    /// Reads current memory, CPU, PID, and OOM counters for a cgroup v2 path.
    fn cgroup_usage(&self, cgroup: &str) -> Result<CgroupUsage>;
    /// Applies limits (`memory.max`, `cpu.max`, `pids.max`, `cpuset.cpus`) to
    /// a cgroup v2 directory, creating it if needed.
    fn cgroup_set_limits(&self, cgroup: &str, limits: &CgroupLimits) -> Result<()>;
    /// Removes an empty cgroup v2 directory; missing is fine.
    fn cgroup_remove(&self, cgroup: &str) -> Result<()>;

    // nftables and conntrack.

    /// Atomically applies an nftables script (`nft -f -`).
    fn nft_apply(&self, script: &str) -> Result<()>;
    /// Lists an nftables table (`nft list table <family> <table>`); returns an
    /// empty string if the table does not exist.
    fn nft_list_table(&self, family: &str, table: &str) -> Result<String>;
    /// Deletes an nftables table (`nft delete table <family> <table>`);
    /// missing is fine.
    fn nft_delete_table(&self, family: &str, table: &str) -> Result<()>;
    /// Atomically replaces the contents of an nftables set.
    fn nft_replace_set(
        &self,
        family: &str,
        table: &str,
        set: &str,
        elements: &[String],
    ) -> Result<()>;
    /// Lists active TCP/UDP conntrack flows (Linux netfilter conntrack).
    fn conntrack_list(&self) -> Result<Vec<Conn>>;
    /// Deletes conntrack flows involving `ip` (original source/dest or reply source).
    fn conntrack_delete_ip(&self, ip: IpAddr) -> Result<()>;

    // ZFS.

    /// `root` and its descendants; empty if `root` does not exist.
    fn zfs_list(&self, root: &str) -> Result<Vec<Dataset>>;
    /// Bytes used and available for `root` and its descendants; empty if
    /// `root` does not exist.
    fn zfs_space(&self, root: &str) -> Result<Vec<DatasetSpace>> {
        let _ = root;
        Ok(Vec::new())
    }
    /// Creates a dataset and any missing parents. An existing dataset is
    /// left as it is (`props` are not applied to it).
    fn zfs_create(&self, name: &str, props: &[(&str, &str)]) -> Result<()>;
    fn zfs_set(&self, name: &str, prop: &str, value: &str) -> Result<()>;
    /// Creates a ZFS volume (a block device, `/dev/zvol/<name>`) of `size`
    /// bytes and any missing parents; an existing one is left as it is.
    fn zfs_create_volume(&self, name: &str, size: u64) -> Result<()> {
        self.zfs_create_zvol(name, size, false, None)
    }
    /// Creates a ZFS volume (zvol, `/dev/zvol/<name>`) with optional thin
    /// provisioning (`-s`) and `volblocksize` (`-b <bytes>`), plus any
    /// missing parents; an existing one is left as it is.
    fn zfs_create_zvol(
        &self,
        name: &str,
        size: u64,
        sparse: bool,
        volblocksize: Option<u64>,
    ) -> Result<()> {
        let _ = (size, sparse, volblocksize);
        Err(Error::Failed {
            command: format!("zfs create -V {name}"),
            message: "not supported here".to_owned(),
        })
    }
    /// A dataset's property, as `zfs get` says it; `None` if the dataset
    /// does not exist.
    fn zfs_get(&self, name: &str, prop: &str) -> Result<Option<String>> {
        let _ = (name, prop);
        Ok(None)
    }
    fn zfs_snapshot(&self, snapshot: &str) -> Result<()>;
    /// The names (after the `@`) of a dataset's snapshots, oldest first;
    /// empty if the dataset does not exist.
    fn zfs_snapshots(&self, dataset: &str) -> Result<Vec<String>>;
    /// Rolls a dataset back to `snapshot` (`<dataset>@<name>`), destroying
    /// the snapshots taken after it (`zfs rollback -r`).
    fn zfs_rollback(&self, snapshot: &str) -> Result<()>;
    /// Makes `dataset` a writable clone of `snapshot` (`<dataset>@<name>`),
    /// with `props` set on it.
    fn zfs_clone(&self, snapshot: &str, dataset: &str, props: &[(&str, &str)]) -> Result<()>;
    /// Destroys a dataset or, if `name` has an `@`, a snapshot. A snapshot
    /// that clones were made from cannot be destroyed, nor its dataset.
    fn zfs_destroy(&self, name: &str, recursive: bool) -> Result<()>;
    /// Renames a dataset, with its descendants and snapshots, to `to`, a
    /// name not taken in the same pool (`zfs rename`).
    fn zfs_rename(&self, from: &str, to: &str) -> Result<()> {
        let _ = to;
        Err(Error::Failed {
            command: format!("zfs rename {from}"),
            message: "not supported here".to_owned(),
        })
    }
    /// Writes a `zfs send` stream of `snapshot` (`<dataset>@<name>`) to
    /// `out`: everything, or only what changed since the dataset's snapshot
    /// `since` (the name after the `@`). Blocks go as the pool stores them
    /// (`-L -c -e`): compressed, so a stream is the size the data takes on
    /// disk rather than all it would take uncompressed.
    fn zfs_send(
        &self,
        snapshot: &str,
        since: Option<&str>,
        out: &mut dyn std::io::Write,
    ) -> Result<()>;
    /// Estimated stream size in bytes for [`Sys::zfs_send`] (`zfs send -nP`).
    fn zfs_send_size(&self, snapshot: &str, since: Option<&str>) -> Result<Option<u64>> {
        let _ = (snapshot, since);
        Ok(None)
    }
    /// Receives a `zfs send` stream from `input` into `dataset`, whose
    /// parent must exist, and leaves it unmounted (`zfs receive -F -u`): an
    /// incremental stream rolls the dataset back to the stream's starting
    /// snapshot first; a full one replaces it only if it has no snapshots.
    fn zfs_receive(&self, dataset: &str, input: &mut dyn std::io::Read) -> Result<()>;
    /// [`Sys::zfs_receive`], keeping what came of a stream cut short
    /// (`zfs receive -s`): `dataset` then holds a resume token
    /// ([`Sys::zfs_resume_token`]) from which the sender goes on
    /// ([`Sys::zfs_send_resume`]); until then, or until it is given up
    /// ([`Sys::zfs_receive_abort`]), no other stream goes into it.
    fn zfs_receive_resumable(&self, dataset: &str, input: &mut dyn std::io::Read) -> Result<()> {
        let _ = (dataset, input);
        Err(Error::Failed {
            command: "zfs receive -s".to_owned(),
            message: "not supported here".to_owned(),
        })
    }
    /// The resume token of a stream `dataset` took part of, if it did.
    fn zfs_resume_token(&self, dataset: &str) -> Result<Option<String>> {
        let _ = dataset;
        Ok(None)
    }
    /// The GUID of `snapshot` (`<dataset>@<name>`), if it is there: the
    /// same on a node that received it as on the one that sent it, and
    /// another for a snapshot taken again under the same name.
    fn zfs_guid(&self, snapshot: &str) -> Result<Option<String>> {
        let _ = snapshot;
        Ok(None)
    }
    /// Gives up what `dataset` took of a stream cut short (`zfs receive
    /// -A`).
    fn zfs_receive_abort(&self, dataset: &str) -> Result<()> {
        let _ = dataset;
        Ok(())
    }
    /// The snapshot (`<dataset>@<name>`) a resume token sends, on the
    /// sending node: an error if it is not there.
    fn zfs_resume_target(&self, token: &str) -> Result<String> {
        let _ = token;
        Err(Error::Failed {
            command: "zfs send -nv -t".to_owned(),
            message: "not supported here".to_owned(),
        })
    }
    /// Writes the rest of a stream cut short, from its resume token (`zfs
    /// send -t`).
    fn zfs_send_resume(&self, token: &str, out: &mut dyn std::io::Write) -> Result<()> {
        let _ = (token, out);
        Err(Error::Failed {
            command: "zfs send -t".to_owned(),
            message: "not supported here".to_owned(),
        })
    }
    /// Estimated remaining stream size in bytes for [`Sys::zfs_send_resume`]
    /// (`zfs send -nP -t`).
    fn zfs_send_resume_size(&self, token: &str) -> Result<Option<u64>> {
        let _ = token;
        Ok(None)
    }
    /// Mounts a dataset at its mountpoint unless it is mounted.
    fn zfs_mount(&self, dataset: &str) -> Result<()>;

    // Mounts and filesystems.

    /// Mounts a memory-backed file system on the existing directory `path`,
    /// of at most `size` bytes (by default, as much as memory and swap
    /// allow), with `mode` as its root's permissions.
    fn mount_tmpfs(&self, path: &str, size: Option<u64>, mode: u32) -> Result<()>;
    /// Bind-mounts `source` (file or directory) at `target`.
    fn mount_bind(&self, source: &str, target: &str, read_only: bool) -> Result<()>;
    /// Mounts `source` (`server:/path` for `nfs`, a block device for `ext4`/`xfs`)
    /// at the existing directory `target`, with `options` (comma-separated)
    /// if not empty.
    fn mount_fs(&self, fstype: &str, source: &str, target: &str, options: &str) -> Result<()>;
    /// The file system on a device (`ext4`, `xfs`, `zfs_member`, ...), as
    /// `blkid` knows it; `None` if it finds none.
    fn fs_type(&self, device: &str) -> Result<Option<String>>;
    /// Checks a block device's file system before mounting (`fsck -p`):
    /// a clean one at once, an unclean one repaired where safe; an error if
    /// it needs manual intervention.
    fn fsck_preen(&self, device: &str) -> Result<()>;
    /// Unmounts `path` (falling back to lazy unmount if busy).
    fn unmount(&self, path: &str) -> Result<()>;
    /// Mount points at or below `prefix`.
    fn mounts(&self, prefix: &str) -> Result<Vec<String>>;

    // iSCSI initiator (host only; open-iscsi `iscsid` must run).

    /// The node's iSCSI sessions.
    fn iscsi_sessions(&self) -> Result<Vec<IscsiSession>>;
    /// Logs in to `target` at `portal` (`host[:port]`).
    fn iscsi_attach(&self, portal: &str, target: &str) -> Result<()>;
    /// Logs out of `target`, removing its devices; no session is fine.
    fn iscsi_detach(&self, target: &str) -> Result<()>;

    // Programs.

    /// Runs `program` with `args` and `input` on its standard input, as
    /// volume plugins are; its standard output if it succeeds.
    /// [`Error::NotFound`] if there is no such program.
    fn run_program(&self, program: &str, args: &[&str], input: &str) -> Result<String>;
}

/// A tracked TCP/UDP connection (from Linux conntrack): who opened it, who
/// answered, and any NAT/DNAT translations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Conn {
    /// `tcp` or `udp`.
    pub proto: String,
    /// The end that opened it, as it sent it: before any NAT.
    pub client: SocketAddr,
    /// The client as it went on, when NAT changed it: what a state of the
    /// same connection on the next host has as its client.
    pub translated: Option<SocketAddr>,
    /// The end that answered: after any redirect.
    pub server: SocketAddr,
    /// Where the client sent it, when a redirect sent it to `server`
    /// instead: a service's address, or a published port.
    pub addressed: Option<SocketAddr>,
    /// Connection state (e.g. `ESTABLISHED`, `TIME_WAIT`).
    pub state: String,
}

/// An iSCSI session of this node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IscsiSession {
    pub target: String,
    pub portal: String,
    /// `Connected`, `Disconnected`, ...
    pub state: String,
    /// Why it is not connected, if it says.
    pub failure: String,
    /// Its LUNs' block devices (`sdb`, `sdc`, ...), by LUN.
    pub luns: BTreeMap<u32, String>,
}

impl IscsiSession {
    pub fn connected(&self) -> bool {
        self.state == "Connected"
    }

    /// The device name of a LUN, once SCSI probing has attached a disk.
    pub fn device(&self, lun: u32) -> Option<&str> {
        self.luns
            .get(&lun)
            .map(String::as_str)
            .filter(|d| !d.starts_with("probe"))
    }
}

/// A WireGuard peer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WgPeer {
    pub public_key: String,
    /// `host:port`.
    pub endpoint: Option<String>,
    /// The addresses it may send from and is sent to, in order.
    pub allowed_ips: Vec<IpNet>,
    /// Seconds between keepalives.
    pub keepalive: Option<u16>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct IfConfig {
    pub addr: Option<Ipv4Net>,
    /// Added beside the interface's other IPv6 addresses (its link-local
    /// one), usable at once (`nodad`).
    pub addr6: Option<Ipv6Net>,
    pub mtu: Option<u32>,
    pub up: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Destination {
    Default,
    Net(Ipv4Net),
    /// The IPv6 default route.
    Default6,
    Net6(Ipv6Net),
}

impl fmt::Display for Destination {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Destination::Default => f.write_str("default"),
            Destination::Net(n) => n.fmt(f),
            Destination::Default6 => f.write_str("default (IPv6)"),
            Destination::Net6(n) => n.fmt(f),
        }
    }
}

/// An IPv4 address with a prefix length: `10.200.3.17/24`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Ipv4Net {
    pub addr: Ipv4Addr,
    pub prefix: u8,
}

impl Ipv4Net {
    pub fn new(addr: Ipv4Addr, prefix: u8) -> Self {
        assert!(prefix <= 32, "prefix {prefix} is longer than 32");
        Ipv4Net { addr, prefix }
    }

    /// The network address (host bits cleared).
    pub fn network(&self) -> Ipv4Addr {
        let mask = u32::MAX
            .checked_shl(32 - u32::from(self.prefix))
            .unwrap_or(0);
        Ipv4Addr::from(u32::from(self.addr) & mask)
    }

    pub fn contains(&self, ip: Ipv4Addr) -> bool {
        Ipv4Net::new(ip, self.prefix).network() == self.network()
    }
}

impl fmt::Display for Ipv4Net {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.addr, self.prefix)
    }
}

impl FromStr for Ipv4Net {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        let bad = || format!("invalid IPv4 network {s:?}: expected a.b.c.d/len");
        let (addr, prefix) = s.split_once('/').ok_or_else(bad)?;
        let addr = addr.parse().map_err(|_| bad())?;
        let prefix = prefix.parse().ok().filter(|&p| p <= 32).ok_or_else(bad)?;
        Ok(Ipv4Net { addr, prefix })
    }
}

/// An IPv6 address with a prefix length: `fd00:10:200:3::11/64`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Ipv6Net {
    pub addr: Ipv6Addr,
    pub prefix: u8,
}

impl Ipv6Net {
    pub fn new(addr: Ipv6Addr, prefix: u8) -> Self {
        assert!(prefix <= 128, "prefix {prefix} is longer than 128");
        Ipv6Net { addr, prefix }
    }

    /// The network address (host bits cleared).
    pub fn network(&self) -> Ipv6Addr {
        let mask = u128::MAX
            .checked_shl(128 - u32::from(self.prefix))
            .unwrap_or(0);
        Ipv6Addr::from(u128::from(self.addr) & mask)
    }

    pub fn contains(&self, ip: Ipv6Addr) -> bool {
        Ipv6Net::new(ip, self.prefix).network() == self.network()
    }
}

impl fmt::Display for Ipv6Net {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}/{}", self.addr, self.prefix)
    }
}

impl FromStr for Ipv6Net {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        let bad = || format!("invalid IPv6 network {s:?}: expected addr/len");
        let (addr, prefix) = s.split_once('/').ok_or_else(bad)?;
        let addr = addr.parse().map_err(|_| bad())?;
        let prefix = prefix.parse().ok().filter(|&p| p <= 128).ok_or_else(bad)?;
        Ok(Ipv6Net { addr, prefix })
    }
}

/// A network of either family, where both may appear.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum IpNet {
    V4(Ipv4Net),
    V6(Ipv6Net),
}

impl From<Ipv4Net> for IpNet {
    fn from(n: Ipv4Net) -> Self {
        IpNet::V4(n)
    }
}

impl From<Ipv6Net> for IpNet {
    fn from(n: Ipv6Net) -> Self {
        IpNet::V6(n)
    }
}

impl fmt::Display for IpNet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            IpNet::V4(n) => n.fmt(f),
            IpNet::V6(n) => n.fmt(f),
        }
    }
}

impl FromStr for IpNet {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, String> {
        if s.contains(':') {
            s.parse().map(IpNet::V6)
        } else {
            s.parse().map(IpNet::V4)
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Dataset {
    pub name: String,
    /// `None` when not mounted (`-` or `none`).
    pub mountpoint: Option<String>,
    /// Bytes; `None` without a quota.
    pub quota: Option<u64>,
    /// True for a ZFS block volume (zvol), false for a filesystem.
    pub is_volume: bool,
    /// ZFS zvol `volsize` in bytes; `None` for filesystems.
    pub volsize: Option<u64>,
}

/// Space used and available in a ZFS dataset (`zfs list -Hp -o name,used,avail`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatasetSpace {
    pub name: String,
    pub used: u64,
    pub avail: u64,
}

/// A ZFS pool's I/O since boot, from `/proc/spl/kstat/zfs/<pool>/io`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PoolIo {
    /// Bytes read (`nread`).
    pub read_bytes: u64,
    /// Bytes written (`nwritten`).
    pub written_bytes: u64,
    /// Read operations (`reads`).
    pub reads: u64,
    /// Write operations (`writes`).
    pub writes: u64,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ipv4_net() {
        let n: Ipv4Net = "10.200.3.17/24".parse().unwrap();
        assert_eq!(n.network(), Ipv4Addr::new(10, 200, 3, 0));
        assert!(n.contains(Ipv4Addr::new(10, 200, 3, 1)));
        assert!(!n.contains(Ipv4Addr::new(10, 200, 4, 1)));
        assert_eq!(n.to_string(), "10.200.3.17/24");
        assert_eq!(
            "0.0.0.0/0".parse::<Ipv4Net>().unwrap().network(),
            Ipv4Addr::UNSPECIFIED
        );
        assert!("10.0.0.1/33".parse::<Ipv4Net>().is_err());
        assert!("10.0.0.1".parse::<Ipv4Net>().is_err());
    }

    #[test]
    fn ipv6_net() {
        let n: Ipv6Net = "fd00:10:200:3::11/64".parse().unwrap();
        assert_eq!(n.network(), "fd00:10:200:3::".parse::<Ipv6Addr>().unwrap());
        assert!(n.contains("fd00:10:200:3::1".parse().unwrap()));
        assert!(!n.contains("fd00:10:200:4::1".parse().unwrap()));
        assert_eq!(n.to_string(), "fd00:10:200:3::11/64");
        assert_eq!(
            "::/0".parse::<Ipv6Net>().unwrap().network(),
            Ipv6Addr::UNSPECIFIED
        );
        assert!("fd00::1/129".parse::<Ipv6Net>().is_err());
        let both: Vec<IpNet> = ["10.200.2.0/24", "fd00:10:200:2::/64"]
            .iter()
            .map(|s| s.parse().unwrap())
            .collect();
        assert!(matches!(both[..], [IpNet::V4(_), IpNet::V6(_)]));
        assert_eq!(both[1].to_string(), "fd00:10:200:2::/64");
    }
}
