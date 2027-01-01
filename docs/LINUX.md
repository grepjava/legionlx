# Legion on Linux

Legion (`legionlx`) runs natively on Linux using **crun** (or **runc**),
**cgroups v2**, **nftables** (`table inet legion`), **WireGuard**, and
either **OpenZFS** (`--zfs-root`) or plain host directories (`--no-zfs`).

## Host requirements

- **Kernel**: Linux 5.15+ with unified **cgroups v2** (`/sys/fs/cgroup/cgroup.controllers`)
- **OCI runtime**: `crun` (default) or `runc` (`--oci-runtime runc`)
- **Networking**: `nftables` (`nft`), `iproute2` (`ip`), `wireguard-tools` (`wg`), `conntrack`
- **Storage**: OpenZFS (`zfs`, `zpool`) for instant copy-on-write image layers, container rootfs clones, Volumes, snapshots, replicas, and live volume moves — or `--no-zfs` (`LEGION_NO_ZFS=1`) to store images, container rootfs, and persistent Volumes in plain host directories under `--data-dir` (XFS, ext4, etc.)
- **Optional storage exports**: `nfs-kernel-server` / `nfs-utils` (NFS), `open-iscsi` / `iscsi-initiator-utils` (iSCSI client), `targetcli` / `rtslib-fb` (LIO iSCSI target)

### Install prerequisites

**Fedora / RHEL / Rocky / AlmaLinux**:

```sh
sudo dnf install -y crun nftables iproute wireguard-tools conntrack-tools
# Optional storage & exports:
sudo dnf install -y zfs nfs-utils iscsi-initiator-utils targetcli
```

**Debian / Ubuntu**:

```sh
sudo apt-get update
sudo apt-get install -y crun nftables iproute2 wireguard-tools conntrack
# Optional storage & exports:
sudo apt-get install -y zfsutils-linux nfs-kernel-server open-iscsi targetcli-fb
```

## Host setup

1. **Load kernel modules and sysctls** from `packaging/linux/`:

   ```sh
   sudo install -m 0644 packaging/linux/legion-modules.conf /etc/modules-load.d/legion.conf
   sudo install -m 0644 packaging/linux/99-legion.conf /etc/sysctl.d/99-legion.conf
   sudo systemd-modules-load
   sudo sysctl --system
   ```

   This enables IPv4/IPv6 forwarding (`net.ipv4.ip_forward = 1`,
   `net.ipv6.conf.all.forwarding = 1`) and bridged netfilter hooks
   (`net.bridge.bridge-nf-call-iptables = 1`,
   `net.bridge.bridge-nf-call-ip6tables = 1`) so pod NetworkPolicy rules apply
   cleanly across `legion0`.

2. **Choose storage mode**:

   - **With OpenZFS (recommended for full storage features)** — create an OpenZFS dataset for Legion images, clones, and volumes:

     ```sh
     sudo zfs create -o mountpoint=none tank/legion
     ```

   - **Without OpenZFS (`--no-zfs`)** — skip creating a ZFS dataset; Legion will store images, container rootfs, and persistent Volumes in plain directories under `--data-dir` (`/var/lib/legion`).

3. **Verify the host with `legion doctor`**:

   ```sh
   # With OpenZFS:
   sudo legion doctor --zfs-root tank/legion

   # Without OpenZFS:
   sudo legion doctor --no-zfs
   ```

   Pass `--oci-runtime runc` if using `runc` instead of `crun`.

## Installing and running the systemd service

```sh
sudo install -m 0755 target/release/legion /usr/local/bin/legion
sudo install -m 0644 packaging/linux/legion.service /etc/systemd/system/legion.service

# Debian/Ubuntu:
sudo install -m 0644 packaging/linux/legion.env.example /etc/default/legion
# Fedora/RHEL:
# sudo install -m 0644 packaging/linux/legion.env.example /etc/sysconfig/legion

sudo systemctl daemon-reload
sudo systemctl enable --now legion.service
```

Edit `/etc/default/legion` (or `/etc/sysconfig/legion`) to set `LEGION_OPTS`,
including `--zfs-root tank/legion` (or `--no-zfs`), `--advertise <node-ip>`,
and optional flags such as `--console-listen`, `--ingress-listen`, `--vip`,
or `--oci-runtime`.

`legion.service` sets `KillMode=process` and `Delegate=yes` so running
container supervisors (`legion crun-shim`) survive daemon restarts and are
adopted cleanly when the daemon comes back up.

## Running without OpenZFS (`--no-zfs`)

On hosts without OpenZFS (for example stock RHEL/Rocky/AlmaLinux or Ubuntu
systems using XFS or ext4), start the daemon with `--no-zfs` (or set
`LEGION_NO_ZFS=1`; mutually exclusive with `--zfs-root`):

```sh
sudo legion daemon --data-dir /var/lib/legion --run-dir /run/legion --no-zfs
```

When `--no-zfs` is active, the node stores state in plain host directories
under `--data-dir`:

- `<data-dir>/images/` — OCI image store (`legion image load <FILE> --no-zfs` loads offline archives directly here)
- `<data-dir>/containers/` — container rootfs copies
- `<data-dir>/volumes/<namespace>/<name>/` — persistent local `Volume` data

**Supported on `--no-zfs` nodes:**
- Full OCI container orchestration (`Service`, `Job`, `CronJob`, `Build`, `Route`, `Ingress`, `NetworkPolicy`, WireGuard mesh, VIPs, web console, built-in registry)
- Persistent `Volume` objects and stateful `volumeClaims` bound to the node's local filesystem
- External/remote NFS and iSCSI volume mounts, plus volume plugins (`hostpath`, `sshfs`, `rclone`)

**Requires OpenZFS (avoided by the scheduler on `--no-zfs` nodes and rejected if forced):**
- ZFS volume snapshots, rollback, clone, and `update.snapshot`
- ZFS-replicated volumes (`replica`), live `legion volume move` between nodes, and ZFS `backup` / `restore`
- `volumeMode: block` (ZFS zvols) and node-provisioned ZFS NFS/iSCSI exports

In mixed clusters containing both OpenZFS and `--no-zfs` nodes, the scheduler
automatically places ZFS-only workloads and replicas onto OpenZFS nodes while
allowing stateless services and plain persistent volumes to run on `--no-zfs`
nodes.

## Bootstrapping a cluster

On the first manager:

```sh
sudo legion init
sudo legion join-token manager
sudo legion join-token worker
```

To use the `legion` CLI as a non-root user (including `legion console login`),
copy `/var/lib/legion/admin.pem` to `~/.config/legion/admin.pem` (mode `0600`)
and register a local context:

```sh
mkdir -p ~/.config/legion
sudo install -m 0600 -o "$USER" -g "$USER" /var/lib/legion/admin.pem ~/.config/legion/admin.pem
legion context add local --server 127.0.0.1:7470 --identity ~/.config/legion/admin.pem --use
```

On additional nodes (before starting `legion.service` on the joining node):

```sh
sudo legion join <token> --manager <manager-ip>:7470
sudo systemctl enable --now legion.service
```

Manager-only nodes that do not run workloads can start with `--no-agent` (no
OpenZFS dataset required).

## Networking and firewall coexistence

Legion manages nftables tables of its own: `inet legion_svc` for pod outbound
NAT and Service VIP / published port DNAT, `inet legion_policy` for per-pod
NetworkPolicy, and `bridge legion_antispoof`. `legion local` adds
`inet legion_local_nat` and one `inet ll_<id>` for each container that
publishes ports ([IMAGES.md](IMAGES.md#publishing-ports-from-legion-local-run)).
Existing host tables (firewalld, ufw, custom nftables rules) are left
untouched.

For `--vip`, the Raft leader adds the floating `/32` (or `/128`) address on
`--vip-interface` and announces it via gratuitous ARP / unsolicited Neighbor
Advertisement on failover.

## Storage exports (NFS and iSCSI)

- **NFS**: Managed via OpenZFS `sharenfs` using Linux export options
  (`rw=<hosts>,no_root_squash,no_subtree_check`).
- **iSCSI**: Targets are written as Linux LIO `saveconfig.json` (default
  `/etc/rtslib-fb-target/saveconfig.json`, override with `--iscsi-targets`) and
  reloaded via `targetctl restore`. Initiators load `iscsi_tcp` and format/mount
  `ext4` (default), `xfs`, or `btrfs` volumes.
- **Volume plugins**: Example Linux plugins (`hostpath`, `sshfs`, `rclone`) live
  in `packaging/volume-plugins/` and are installed under
  `/usr/share/legion/volume-plugins/` by distro packages.

## Packaging (tarball, RPM, `.deb`, Arch)

Build a release tarball (`dist/legion-<version>-linux-<arch>.tar.xz`):

```sh
packaging/linux/release.sh
```

Build an RPM package on Fedora/RHEL/Rocky from the release tarball:

```sh
rpmbuild -bb packaging/linux/legion.spec --define "_sourcedir $(pwd)/dist"
```

Build a `.deb` package on Debian/Ubuntu:

```sh
packaging/linux/deb.sh
```

On Arch Linux, install the package of a release:

```sh
sudo pacman -U legion-<version>-1-x86_64.pkg.tar.zst
```

or build it from the release's tarball, which `makepkg` downloads:

```sh
cd packaging/linux/arch && makepkg -si
```

Its settings are in `/etc/default/legion`. OpenZFS is not in Arch's official
repositories; without it, run with `--no-zfs`.
