# Legion (`legionlx`)

> **Linux port (`legionlx`)**: This repository is the **Linux-only** port of **Legion** (forked from [`grepjava/legion`](https://github.com/grepjava/legion) at `2c08345a`), replacing FreeBSD jails, `pf`, `rctl`, `CARP`, `bhyve`, and Linuxulator with **crun**, **nftables**, **cgroups v2**, and **OpenZFS** on Linux. The product name, binary (`legion`), gRPC/protobuf API, CLI, TUI, and web console remain **Legion**; see [LINUX-PORT-ROADMAP.MD](LINUX-PORT-ROADMAP.MD) for the porting plan and status.

A container orchestrator for Linux: Docker Swarm's operating model plus selected Kubernetes features, running workloads as OCI containers via `crun` (or any OCI-compatible runtime such as `runc`), pulling OCI images directly into OpenZFS layers and clones. The design rationale is in [docs/DESIGN.md](docs/DESIGN.md); HA failure modes are in [docs/HA.md](docs/HA.md), and build/publishing workflows are in [docs/IMAGES.md](docs/IMAGES.md).

Images can be built natively with `legion build` from `Containerfile`s using short-lived `crun` containers on ZFS clones, and tested locally with `legion local` (using the same runtime and image store). Legion also runs standard Linux OCI images built by Podman, Docker, or Buildah.

## Host Requirements (Linux)

- Linux kernel with **unified cgroups v2** (`/sys/fs/cgroup`), `bridge`, `veth`, `br_netfilter`, `nf_tables`, and `wireguard`
- **`crun`** (default OCI runtime; `--oci-runtime runc` is also supported)
- **`nftables`** (`nft`), **`iproute2`** (`ip`), **`wireguard-tools`** (`wg`), **`conntrack`**
- **OpenZFS** (`zfs`, `zpool`) for agent nodes (`--zfs-root <pool>/legion`)
- Optional for network storage: `nfs-common`/`nfs-utils` (`mount.nfs`), `open-iscsi` (`iscsiadm`), and `targetcli`/`rtslib-fb` (`targetctl`) for exported iSCSI LUNs

## Build

Rust 1.90 or newer. No `protoc` is needed.

```sh
cargo build --release
cargo test --workspace
```

## Install (systemd, RPM, `.deb`, Arch, tarball)

Full Linux installation, OpenZFS, firewall, and packaging instructions live in [docs/LINUX.md](docs/LINUX.md). Host configuration templates and package scripts live in [packaging/linux/](packaging/linux/):

```sh
sudo install -m 0755 target/release/legion /usr/local/bin/legion
sudo install -m 0644 packaging/linux/legion-modules.conf /etc/modules-load.d/legion.conf
sudo install -m 0644 packaging/linux/99-legion.conf /etc/sysctl.d/99-legion.conf
sudo install -m 0644 packaging/linux/legion.service /etc/systemd/system/legion.service
sudo install -m 0644 packaging/linux/legion.env.example /etc/default/legion   # or /etc/sysconfig/legion

sudo sysctl --system
sudo zfs create -o mountpoint=/var/lib/legion/zfs tank/legion
sudo legion doctor
sudo systemctl daemon-reload
sudo systemctl enable --now legion
sudo legion init          # on the first manager; other nodes join below
```

`legion.service` sets `Delegate=yes` (cgroups v2 delegation) and `KillMode=process` so stopping or upgrading the daemon leaves running pod supervisors and `legion node-resolver` intact, and the next daemon start adopts them.

## Try it (manager-only)

```sh
legion daemon --data-dir /tmp/legion --run-dir /tmp/legion/run --no-agent &
export LEGION_IDENTITY=/tmp/legion/admin.pem   # written by the daemon
legion init
cat <<'EOF' | legion apply -f -
apiVersion: legion/v1
kind: Service
metadata: { name: web, namespace: shop, labels: { app: web } }
spec:
  replicas: 3
  pod:
    containers: [{ name: web, image: nginx:alpine }]
EOF
legion list svc -A
legion get svc web -n shop
legion watch Service
legion top
```

`legion top` shows the cluster live in the terminal (`legion top --once` prints a single snapshot). For dashboards, Prometheus scrapes `--metrics-listen`; [packaging/grafana](packaging/grafana) provides a Grafana dashboard.

## Architecture & Operations

The daemon serves the gRPC API on port `7470` with mutual TLS (`admin.pem`). Point the CLI at another manager with `--server` or `LEGION_SERVER`.

Without `--no-agent`, as root on a Linux host with `--zfs-root <pool>/legion`, the daemon also runs the node agent:

- **Containers**: Each pod owns a named Linux network namespace (`/run/netns/<pod-id>`) and each container runs via `crun` under `legion-crun-shim` on an OpenZFS clone of its image layer, with cgroups v2 limits (`memory.max`, `cpu.max`, `pids.max`, `cpuset.cpus`).
- **Networking**: Pods attach via `veth` pairs (`lp<uid12>`) to bridge `legion0` with IPv4 and IPv6 addresses, discover services (`web`, `web.shop`, `web.shop.legion`) through the node's DNS resolver on the bridge gateway, and use Legion's own nftables tables (`inet legion_svc`, `inet legion_policy`) for outbound NAT, Service VIP DNAT, published ports, and per-pod `NetworkPolicy` enforcement without disturbing other host tables.
- **Host checks**: `legion doctor` verifies kernel modules (`bridge`, `veth`, `wireguard`, `nf_tables`), `crun`, `nft`, unified cgroups v2, IP forwarding, `br_netfilter`, and `--zfs-root`. Each node's agent runs the same checks continuously and pauses new scheduling while a required check is unmet.
- **Mesh & HA**: Nodes join via `legion join-token` / `legion join` and connect pod subnets across nodes over a WireGuard mesh (`wg0`, UDP `51820`). Managers use Raft (`openraft` + `redb`); `--vip <addr> --vip-interface <if>` assigns the floating API address as a `/32` on the leader and announces it via gratuitous ARP.
- **Storage**: OpenZFS datasets for node-local and replicated stateful Volumes (with `zfs send`/`receive` migration, snapshots, and backups), NFS (`mount.nfs` and OpenZFS `sharenfs`), iSCSI (`open-iscsi` mounting `ext4`/`xfs`/`btrfs`, and LIO `saveconfig.json` exports via `targetctl restore`), and executable volume plugins.

### Joining Nodes

```sh
legion join-token manager                       # or worker; on a member
legion join <token> --manager 10.0.0.1:7470     # on the new node
sudo systemctl enable --now legion
```

### Stacks (Compose), Inspection, and Policies

```sh
legion stack deploy shop -c compose.yaml
legion stack convert shop -c compose.yaml
legion rollback web -n shop
legion restart web -n shop
legion pause web -n shop && legion resume web -n shop
legion logs web -n shop -f --tail 20
legion exec -it web -n shop -- /bin/sh
legion port-forward web -n shop 8080:80
legion files web -n shop /etc/nginx
legion cp web:/etc/nginx/nginx.conf . -n shop
legion diagnose
legion support-bundle
```

Containers run with `noNewPrivileges`, masked `/proc` & `/sys` paths, a default seccomp filter, and a reduced Linux capability set (`CAP_NET_RAW`, `CAP_IPC_LOCK`, and `CAP_LINUX_IMMUTABLE` are dropped by default and granted only when both the namespace's `security.allow` policy and container `security` request them).

`--ingress-listen 0.0.0.0:80` and `--ingress-tls-listen 0.0.0.0:443` enable the built-in Rust HTTP/HTTPS ingress proxy for `Route` objects (with ACME TLS certificates). `--metrics-listen 0.0.0.0:7472` exports Prometheus metrics including per-container cgroups v2 CPU, memory, and block I/O accounting.

## Layout

| Crate | Role |
|-------|------|
| `legion-api` | Object model: envelope, typed specs, admission |
| `legion-store` | `openraft` state machine on `redb`, watches |
| `legion-proto` | gRPC definitions (compiled with `protox`) |
| `legion-manager` | API server, scheduler, Raft transport, web console gateway |
| `legion-image` | OCI images: registry client, OpenZFS layer store |
| `legion-crun` | OCI container runtime (`crun`/`runc`), supervisor shim, Linux netns & cgroups v2 |
| `legion-sys` | Linux host operations: `ip`, `wg`, `nft`, `modprobe`, `sysctl`, `cgroupfs`, `zfs`, `mount`, `iscsiadm` |
| `legion-agent` | Registers the node; reconciles pods, volumes, exports, and networking |
| `legion-net` | Pod bridge/`veth`, WireGuard mesh, node DNS resolver, `nftables` LB & policy |
| `legion-build` | Native `Containerfile` builder, `init` templates, linter, signing & attestation |
| `legion-local` | Single-host `legion local` container workflow |
| `legion-pki` | Cluster CA, node and user certificates, SPIFFE workload identities |
| `legion-console` | Embedded web console assets |
| `legion` | Single binary: daemon, CLI, TUI (`legion top`), `legion local`, `legion build` |

## Licence

BSD-2-Clause; see [LICENSE](LICENSE).
