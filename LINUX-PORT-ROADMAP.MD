# Linux port roadmap

**Status: core Linux port implemented in `legionlx`** (forked from `grepjava/legion` at `2c08345a`).

> **Current progress**:
> - **Completed**: Phase 0 (bhyve & Linuxulator removal), Phase 1 (`legion-sys` Linux host layer, `legion-crun` OCI runtime + supervisor shim + cgroups v2, Linux `legion doctor`), Phase 2/3 networking (`legion0` bridge, `veth`, `nftables` `table inet legion`, WireGuard via `ip`/`wg`, `conntrack`, leader-announced `/32` VIPs), storage/exports (OpenZFS Linux `sharenfs`, `ext4`/`xfs`/`btrfs` iSCSI, LIO `saveconfig.json` + `targetctl restore`, Linux volume plugins), Linux package DB inventory (`dpkg`/`apk`/`rpm`) for image scans & SPDX SBOMs, `legion-build` / `legion-local` Linux defaults & reproducible tar layers, all 9 `examples/` & console Templates ported to Linux, Linux database replication plugin packaging (`postgres`, `mysql`, `mariadb`, `redis`), all integration & lab tests ported to Linux, GitHub Actions Linux CI (`.github/workflows/ci.yml`), rebuilt web console (`crates/legion-console/dist/`) with Linux-only UI labels, starter Containerfiles, and Legion branding (`svelte-check`, `messages --check`, `vitest` 85/85), and full Linux packaging (`systemd`, `sysctl.d`, `modules-load.d`, `release.sh`, `legion.spec` RPM, `deb.sh`, `docs/LINUX.md`).
> - **Verified on Linux + OpenZFS host** (`Linux 7.3`, OpenZFS `2.4.4`, `crun 1.21`, `runc 1.5.1`, `nftables 1.1.6`, WireGuard): `cargo fmt --all --check`, `cargo clippy --workspace --all-targets -- -D warnings`, and full `cargo test --workspace` pass across all 19 crates; live host qualification passes `legion doctor` (`crun` & `runc`), `legion-sys` (`network_and_nft`, `cgroups_v2_limits_and_usage`, `zfs_datasets`), `legion-net` (`live` bridge/LB/policy, WireGuard `mesh`), `legion-crun` (`lifecycle`), `legion` (`local_crun`, `vip` 3-node Raft + VIP failover, `exit` full multi-service OpenZFS daemon + DNS + VIP + HTTP/HTTPS ingress + `exec`/`-i`/`-t`/`logs`/`port-forward` + crash adoption, `pools` OpenZFS mirror degradation alert/recovery/scrub, `limits` cgroups v2 `cpu: 500m` & `maxproc: 20`, `adopt` `SIGKILL` pod adoption & singleton fencing), `runc` `doctor`/`local` parity, and real `.deb`/`.rpm`/`.tar.xz` packaging.
> - **Remaining**: Multi-node 3-host Linux lab qualification (cross-host WireGuard mesh + OpenZFS failover).
This repository is a **Linux-only** port of **Legion**: FreeBSD-specific layers
(jails, `pf`, `rctl`, `CARP`, `bhyve`, and the FreeBSD Linuxulator) are
**replaced in-place** with Linux equivalents rather than maintained alongside
them. The product name, binary (`legion`), API, CLI, and web console remain
**Legion**.

## Goal

A native Linux **Legion** orchestrator: the same daemon, API, CLI, web console,
and object model (`Service`, `Job`, `CronJob`, `Volume`, `Route`,
`NetworkPolicy`, `Namespace`, RBAC), targeting **Linux-only clusters first**
while keeping the wire protocol, gRPC API, Raft store, WireGuard mesh format,
and `Platform.os` matching compatible with upstream FreeBSD Legion nodes.

- **Runtime**: Replace FreeBSD jails (`legion-jail`) with **crun** (`legion-crun`),
  the OCI runtime; isolation is Linux namespaces under Legion's own supervisor.
- **Limits & accounting**: Replace `rctl` and `kern.proc.vmmap` with **cgroups v2**.
- **Networking**: Replace `epair`, `ifconfig`, `pf`, and `CARP` with a Linux
  bridge (`legion0`), `veth` pairs, **nftables** (`table inet legion`),
  WireGuard via netlink/`wg`, and gratuitous ARP / unsolicited NA for `--vip`.
- **Storage**: Keep **OpenZFS** required (`--zfs-root`) for image layers,
  clones, Volumes, snapshots, and `zfs send`/`receive`.
- **Removals**: Remove **bhyve** VM pods (and VM disk `zvol` / cloud-init /
  bhyve builder support) and FreeBSD's Linuxulator (`--linux` / `linux_abi`)
  completely. FreeBSD continues to live in upstream `grepjava/legion`; `legionlx`
  does not carry a dual-OS abstraction seam.

## Why crun

`crun` and `runc` implement the same OCI runtime spec and command line
(`create`, `start`, `state`, `kill`, `delete`, `exec`), so Legion writes to
that interface and either works. `crun` is the default:

- Small and fast to start, written in C, with no runtime of its own to carry:
  it suits a single-binary orchestrator.
- cgroups v2 first, which is what Legion's limits use.
- Also available as a library (`libcrun`), should Legion later call it
  in-process rather than spawning per operation.
- Default runtime of Podman on Fedora and RHEL: well proven.

`--oci-runtime <PATH>` selects another OCI runtime; the Linux qualification lab
runs the suite under `runc` as well so neither becomes an accidental
dependency. `youki` (Rust) remains worth watching as an embeddable library once
mature.

## What gets replaced or removed

Most of Legion is already OS-independent: the manager, Raft store (`openraft` +
`redb`), gRPC API, CLI, TUI (`legion top`), web console, scheduler,
`legion-image` registry/OCI handling, and `legion-net` DNS server and address
plans. The FreeBSD-specific parts (~16k lines) are replaced or deleted in-place:

| Upstream (FreeBSD) | Crate / location | In `legionlx` (Linux) |
|---|---|---|
| Jails + `legion-jail-shim` | `legion-jail` | **Replaced** by `legion-crun` (`crun` + Legion's supervisor) |
| bhyve VM pods, `zvol` VM disks, cloud-init seed ISOs | `legion-jail/src/vm.rs`, `legion-api`, `legion-agent`, `legion-console`, `legion-net/tests/bhyve*`, `legion/tests/vm.rs` | **Removed** |
| bhyve VM builder | `legion-build/src/vm.rs` | **Removed** |
| FreeBSD Linuxulator (`--linux`, `linux_abi`) | `legion-jail`, `legion-agent`, `legion-api`, `legion-console`, `legion` | **Removed** (Linux images run natively) |
| `Sys` host calls (`jail`, `epair`, `ifconfig`, `CARP`, `rctl`, `pf`, `pffix`, `zfs`, `mount`) | `legion-sys` | **Replaced** in-place with Linux calls (netlink/`ip`, `cgroupfs` v2, `nft`, `zfs`, `mount`) |
| `kern.proc.vmmap` memory killer | `legion-sys/src/memory.rs`, `legion-agent/src/memory.rs` | **Replaced** by cgroups v2 `memory.max` + `memory.current` / `cpu.stat` |
| Bridge, `epair` per pod, `pf` anchors (VIPs, policy, NAT), WireGuard via `ifconfig` | `legion-net` | **Replaced** with bridge `legion0`, `veth` per pod, `nftables` (`table inet legion`), WireGuard via netlink/`wg` |
| CARP for `--vip` | `legion-manager` (`vip`) | **Replaced** by leader-announced VIP (gratuitous ARP / unsolicited NA) |
| `legion build` (`RUN` steps in jails, ZFS diff layers) | `legion-build` | **Replaced** with short-lived `crun` containers on ZFS clones (phase 5) |
| `legion local` (single-host jails) | `legion-local` | **Replaced** with `legion-crun` + Linux pod network (phase 5) |
| FreeBSD rc.d scripts, port, `pkg` release tarball | `packaging/freebsd` | **Replaced** with systemd unit, `.deb`, `.rpm`, Linux tarball (phase 4) |

`legion_runtime::Runtime` (`pull`, `create`, `start`, `stop`, `pause`, `resume`,
`remove`, `inspect`, `wait`, `exec`…, `logs`, `list`, `events`) already defines
the container runtime boundary; `legion-crun` implements it directly in place
of `legion-jail`.

## Phases

Each phase ends with a **Done when** verified in the Linux lab.

### Phase 0: Linux baseline and bhyve / FreeBSD removal (1 to 2 weeks)

- Build the workspace for `x86_64-unknown-linux-gnu` and audit every
  `cfg(target_os)` and `cfg(unix)` site (~20 files).
- Remove **bhyve** across the workspace: `legion-jail/src/vm.rs`,
  `legion-build/src/vm.rs`, VM/bhyve specs and fields in `legion-api` /
  `legion-agent` / `legion-console` / CLI, and bhyve tests
  (`crates/legion-net/tests/bhyve*`, `crates/legion/tests/vm.rs`).
- Remove FreeBSD Linuxulator (`--linux` / `linux_abi`) plumbing and FreeBSD
  `jail` security/VuXML-only assumptions where they block Linux builds.
- Run the daemon manager-only (`--no-agent`) on Linux and verify Raft leader
  election, API, CLI, and web console.

**Done when** `bhyve` and Linuxulator code are removed, `cargo build --workspace`
and non-host unit tests pass on Linux, and a Linux manager (`--no-agent`)
initializes a cluster, serves the console, and survives leader failover.

### Phase 1: Linux host layer and `legion-crun` runtime (3 to 4 weeks)

- **Host layer (`legion-sys`)**: Replace FreeBSD tool calls (`jail`, `epair`,
  `ifconfig`, `pf`, `pffix`, `rctl`, `CARP`, `vmmap`) with Linux operations:
  netlink/`ip`, `cgroupfs` v2, `nft`, `zfs`, `mount`, and Linux host facts/CPU/
  memory collection. Update `FakeSys` so unit tests remain fast and hermetic.
- **Runtime (`legion-crun`, replacing `legion-jail`)**: Implement
  `legion_runtime::Runtime` on top of `crun` (and configurable via
  `--oci-runtime`):
  - A pod owns a network namespace held by a bind mount
    (`/run/netns/legion-<uid>`), so no pause process is needed.
  - Each container is an OCI container joined to the pod's network and IPC
    namespaces, with its own mount, PID, and UTS namespaces.
  - Rootfs is an OpenZFS clone of the image's top layer; Secrets and Configs
    are bind-mounted from the task's tmpfs.
  - Security defaults drop Linux capabilities, apply seccomp/masked paths, and
    map Legion's `security` policy cleanly to Linux capabilities / options.
- **Supervision**: Replace `legion-jail-shim` with Legion's container
  supervisor as the container parent: captures stdout/stderr, preserves the
  last 1 MiB at teardown, records exit codes, and survives daemon restarts so
  the agent adopts running pods on startup. `exec` and interactive terminals go
  through `crun exec` with a console socket.
- **Limits & metrics**: Set `memory.max`, `cpu.max`, and `pids.max` in the OCI
  spec's `linux.resources`; read usage for `legion usage`, autoscaling, and
  Prometheus metrics from `memory.current` and `cpu.stat` in the pod's cgroup.
  Remove Legion's userspace memory killer (`memory.rs`).
- **Host checks**: Update `legion doctor` for Linux: unified cgroups v2, `crun`
  present and supported version, `nft`, `wireguard` and `zfs` kernel modules,
  IP forwarding, and `br_netfilter` settings.

**Done when** `legion-jail` is replaced by `legion-crun`, `legion-sys` targets
Linux natively, unit tests pass with `FakeSys`, and `legion doctor` accurately
verifies a Linux host.

### Phase 2: Single Linux node runs Services (2 to 3 weeks)

- **Pod network (`legion-net`)**: Replace `epair`/`pf` setup with bridge
  `legion0`, a `veth` pair per pod (host end `lp<uid12>`), addresses from the
  node's IPv4 `/24` and IPv6 prefix, and Legion's DNS resolver on the bridge
  gateway. Configure outbound NAT in a dedicated nftables table
  (`table inet legion`) without touching other host tables.
- **Storage**: Wire OpenZFS (`--zfs-root`) on Linux for image layers, clones,
  Volumes, and snapshots.
- **Scheduling**: Node reports `Platform.os = linux`; Linux OCI images schedule
  and run natively without translation.

**Done when** a single Linux node deploys, probes, scales, updates, and rolls
back real Linux Services (e.g. Postgres 17, Node 22, nginx with default
configs), supports `logs`, `exec`, and `port-forward`, enforces cgroups v2
memory/CPU limits, and adopts running tasks across a daemon restart.

### Phase 3: Multi-node Linux clusters (3 to 4 weeks)

- **Mesh**: WireGuard via netlink and `wg`, keeping the same keys, addressing,
  and NAT relay rules as `legion-net::mesh` (preserving wire interoperability
  with upstream FreeBSD Legion nodes).
- **Services**: Service VIPs and published ports as nftables DNAT distributed
  across ready endpoints (`numgen random` or hash maps), updated in place as
  endpoints change.
- **Network policy**: Per-pod nftables sets and rules in `table inet legion`:
  ingress allowed by namespace/label, egress limits, DNS always allowed, and
  the pod guarded before container start.
- **Ingress**: Enable the Rust Route proxy on Linux nodes (`legion.ingress`).
- **Volumes across nodes**: Live moves, migration on drain, backups, and
  restores via `zfs send`/`receive` over agent sessions.

**Done when** the multi-node qualification suite passes on a 3-node Linux cluster
(cross-node pod networking over WireGuard, Service VIPs, network policy
enforcement, and stateful Postgres migration on node drain), and wire
compatibility is verified against an upstream FreeBSD Legion node.

### Phase 4: Operations, feature parity, and packaging (3 to 4 weeks)

- NFS and iSCSI Volumes (`mount.nfs`, `open-iscsi`) and database replication
  plugins (PostgreSQL, MySQL, MariaDB, Redis/Valkey).
- `--vip`: leader takes the address and announces it via gratuitous ARP /
  unsolicited NA; a new leader takes it over during election.
- Stateful update snapshots, init containers, Jobs and CronJobs, image pinning
  and pruning, and console updates (Linux `doctor`/host views, removing
  FreeBSD/bhyve/jail terminology where replaced).
- Packaging: systemd unit (`legion.service`), `.deb` and `.rpm` packages
  depending on `crun`, `nftables`, `wireguard-tools`, and OpenZFS; Linux
  release tarballs (`amd64`, then `arm64`).
- Docs: Linux install guide and updated `README.md`, `docs/DESIGN.md`, and
  `docs/COMPARISON.md`.

**Done when** the qualification suite passes cleanly on a 3-node Linux lab
under `crun` and again under `runc`, leaving no orphaned namespaces, cgroups,
veth interfaces, or nftables rules.

### Phase 5: `legion build` and `legion local` on Linux (3 to 5 weeks)

Both reuse `legion-crun`, the Linux pod network, and OpenZFS layers built in
phases 1–3:

- **`legion build`**: Replace jail execution in `legion-build` with short-lived
  `crun` containers on each step's ZFS clone rootfs, using cgroups v2 limits
  and Linux pod networking, capturing each layer as a ZFS diff. Containerfile
  parsing, caching, build records, signing, and attestation stay intact.
- **`legion local`**: Replace the jail runtime and FreeBSD networking in
  `legion-local` with `legion-crun`, the Linux pod network, and phase 1's
  `doctor` checks.

**Done when** multi-step Containerfile build tests (cache hits, signing,
attestation) and `legion local` tests pass on Linux, including deploying a
locally run container to a Linux cluster as a Service.

## Out of scope

- **VM pods** (`bhyve`, KVM, Firecracker): removed rather than ported; only
  reconsidered if a concrete workload demands VMs later.
- **FreeBSD host support in `legionlx`**: maintained in upstream
  `grepjava/legion`, not duplicated here.
- **Kubernetes API or CRI**: not Legion's direction.
- **Non-ZFS storage backends** (overlayfs, LVM, btrfs, plain directories):
  OpenZFS is required first; alternate backends are a separate future project.

## Effort

Roughly 3 to 4 months to the end of phase 4 (dropping the FreeBSD dual-OS seam
saves several weeks early on), and another 3 to 5 weeks for phase 5 (`legion
build` and `legion local`).

## Decisions to confirm before phase 1

1. **Initial target distributions**: Debian 13 and Ubuntu 24.04 LTS first;
   Fedora / RHEL 10 next.
2. **Minimum `crun` version**: oldest version supported, and whether packages
   rely on the distro's `crun` package or bundle a build.
3. **API compatibility for removed bhyve fields**: hard-remove VM/bhyve fields
   from `legion-api` / proto, or keep proto field numbers reserved so wire
   decoding with upstream FreeBSD Legion remains lossless.
