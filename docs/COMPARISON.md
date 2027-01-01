# Legion compared with Docker Swarm and Kubernetes

How the features of Legion for Linux (`legionlx`) compare with Docker's
cluster mode (Swarm) and Kubernetes. Legion takes Swarm's way of running a
cluster (one binary, built-in Raft and PKI, `init` and `join`, compose files)
and adds the parts of Kubernetes that teams sharing a cluster need
(namespaces, RBAC, network policy, quotas, jobs, stateful services,
autoscaling). [DESIGN.md](DESIGN.md) has the design, written for the FreeBSD
original, and [LINUX-PORT-ROADMAP.MD](../LINUX-PORT-ROADMAP.MD) what differs
here. For FreeBSD, with CBSD, BastilleBSD and Sylve, see
[Legion for FreeBSD's comparison](https://github.com/grepjava/legion/blob/main/docs/COMPARISON.md).

In the tables, **Add-on** means Kubernetes defines the feature but a
cluster needs a separate component to provide it (a CNI plugin, an
ingress controller, metrics-server and so on). Legion's column describes
what is built today, not what is planned.

## In short

| | Legion | Docker Swarm | Kubernetes |
|---|---|---|---|
| Hosts | Linux with cgroups v2 (amd64; the packaging scripts take arm64, which has no release yet) | Linux, Windows | Linux (Windows workers) |
| Workloads | OCI containers, run by `crun` (or `runc`) without Docker, containerd or Podman; images come from any registry, into OpenZFS or plain directories (`--no-zfs`) | Linux and Windows containers | Linux and Windows containers |
| What you install | One binary on every node, with `crun`, nftables and WireGuard tools from the distribution, and OpenZFS unless `--no-zfs` | Docker Engine on every node | Control plane (API server, etcd, scheduler, controllers), kubelet, a container runtime, a CNI plugin, then add-ons |
| Configuration | YAML objects, or compose files as stacks | Compose files, `docker service` flags | YAML objects, Helm charts, operators |
| Extensible API | No (fixed kinds) | No | Yes (CRDs, operators, webhooks) |
| Scale it is built for | Up to 256 nodes (one /24 of the pod network each) and about 20,000 tasks | Hundreds of nodes | Thousands of nodes |
| Maturity | New (v0.4.4), in use on a few small production servers | Mature, in maintenance | Mature, very widely used |

Choose Legion to run services on a few Linux hosts, with volumes that
snapshot, replicate and move between nodes on ZFS, without assembling a stack
of components. Choose Swarm or Kubernetes for an ecosystem of tools and
charts, a large community, or long proven production use.

## Cluster and control plane

| Feature | Legion | Docker Swarm | Kubernetes |
|---|---|---|---|
| Set-up | `legion init`; `legion join <token>` | `docker swarm init`; `docker swarm join` | kubeadm, a distribution, or a managed service |
| Cluster store | Raft (openraft) built into the daemon, on redb | Raft built into the engine | etcd, a separate process |
| Join tokens | Separate worker and manager tokens; the token holds the CA's digest | Same | Bootstrap tokens (kubeadm) |
| Cluster CA and node certificates | Built in; renewed automatically; the CA rotated in place with `legion ca rotate` | Built in; rotated automatically | kubeadm creates them; kubelet client certificates rotate |
| Revoking a node's certificate | Removing the node refuses its certificates, a manager's too; not one certificate by itself | No | No (certificates expire; remove RBAC rights) |
| Store encrypted at rest | Always | Always (Raft log) | Optional (`EncryptionConfiguration`, per resource type) |
| Locking the managers' keys | `legion autolock`; `legion unlock` after a restart | `docker swarm --autolock`; `unlock` | No |
| Backup and restore | `legion backup`; offline `legion restore` | Copy `/var/lib/docker/swarm` offline | etcd snapshot and restore |
| Floating API address | Built in (`--vip`: the leader holds it and announces it by ARP and neighbor advertisement) | No (external load balancer) | No (external load balancer or keepalived) |
| Promoting and demoting managers | `legion node promote`, `demote` | `docker node promote`, `demote` | Not applicable (control-plane nodes are set up as such) |
| Node health | Heartbeats every 2 s; `suspect` after 10 s takes its tasks out of load balancing; `down` after 40 s replaces them | Heartbeats; down after missed heartbeats | Node leases; tasks evicted after a timeout (5 min by default) |
| Drain and pause | `legion node drain`, `pause`, `activate` | `docker node update --availability` | `kubectl drain`, `cordon`, `uncordon` |

## Workloads

| Feature | Legion | Docker Swarm | Kubernetes |
|---|---|---|---|
| Unit of scheduling | Pod: containers sharing a network namespace | Task: one container | Pod |
| Sidecars | Yes (more containers in the pod) | No | Yes |
| Init containers | Yes | No | Yes |
| Replicated services | Yes | Yes | Deployment |
| One task per node | `mode: global` | `--mode global` | DaemonSet |
| Stateful services | `mode: stateful`: names `<svc>-<n>`, a volume per ordinal, ordered start and updates | No | StatefulSet |
| Jobs | Replicated and global, with completions, parallelism, backoff and deadline | `replicated-job`, `global-job` | Job (no global form) |
| Scheduled jobs | CronJob (UTC), with concurrency policy | No | CronJob |
| Rolling updates | Parallelism, delay, `start-first` or `stop-first`, failure action, monitor window | Same | maxSurge, maxUnavailable |
| Rollback | Automatic on failure, or `legion rollback` | Automatic, or `docker service rollback` | `kubectl rollout undo` |
| Disruption budgets | `maxUnavailable` on the service, honoured by drains and updates | No | PodDisruptionBudget |
| Autoscaling | Built in: cgroup CPU/memory plus HTTP RPS, in-flight concurrency and p95 latency from the `Route` proxy, and scale-to-zero (`min: 0`) with request-holding wake-up; no metrics server | No | HorizontalPodAutoscaler (needs metrics-server add-on); request-based scaling and scale-to-zero via KEDA or Knative (add-ons) |
| Probes | Startup, liveness and readiness: exec, TCP, HTTP, gRPC | One healthcheck (exec) | Startup, liveness and readiness: exec, TCP, HTTP, gRPC |
| Restart policy | `any`, `on-failure`, `none`, with delay and attempts | Same | Always, OnFailure, Never |
| Private registries | `imagePullSecrets` (external); automatic cluster CA mTLS for `local://` (built-in) | `--with-registry-auth` | `imagePullSecrets` |
| Built-in OCI registry | Optional built-in HTTPS OCI v2 registry in the manager (`--registry-listen`, local/ZFS or S3 `BackupTarget` backend, cluster CA + RBAC, `local://<ns>/<name>:<tag>`, GC) | No (deploy `registry:2` separately) | No (external registry or add-on; OpenShift ships one) |
| Building images | `Build` objects, run with `legion local` on nodes labelled `legion.builder=true`; or `legion build`, buildah or Podman by hand ([IMAGES.md](IMAGES.md)); a base image and recipes for common stacks in `examples/` | `docker build` | No (external tools) |

## Scheduling

| Feature | Legion | Docker Swarm | Kubernetes |
|---|---|---|---|
| Requests (for placement) and limits (enforced) | Yes; limits through cgroups v2 | Reservations and limits | Requests and limits |
| Constraints on node labels and attributes | Yes | Yes | nodeSelector, node affinity |
| Spreading over a label (such as zone) | `spread` preferences, nested | `--placement-pref spread` | topologySpreadConstraints |
| Affinity and anti-affinity between pods | Between services: `placement.affinity` and `antiAffinity`, required or preferred | No | Yes |
| Taints and tolerations | `NoSchedule`, `PreferNoSchedule`, `NoExecute` | No | Yes |
| Most replicas per node | Yes (`placement.maxReplicasPerNode`; Compose `deploy.placement.max_replicas_per_node`) | `--replicas-max-per-node` | Through spread constraints or anti-affinity |
| Priority and preemption | A service's `priority`; a task that fits nowhere stops lower ones | No | PriorityClass |

## Networking

| Feature | Legion | Docker Swarm | Kubernetes |
|---|---|---|---|
| Pod network | Routed: one subnet per node, a WireGuard mesh between nodes | VXLAN overlay networks | Add-on (a CNI plugin: routed, overlay or eBPF) |
| Encryption between nodes | Always (WireGuard) | Optional per network (IPsec) | Depends on the CNI plugin |
| IPv6 | Dual-stack: every address has an IPv6 twin | Optional per network | Dual-stack |
| Service virtual IPs | Yes, balanced by nftables | Yes, by IPVS | Yes, by kube-proxy or the CNI plugin |
| DNS round robin instead of a VIP | `endpoint: { mode: dnsrr }` | `--endpoint-mode dnsrr` | Headless Services |
| Service DNS | `<svc>`, `<svc>.<ns>`, `<svc>.<ns>.legion`, AAAA too | Service names on shared networks | `<svc>.<ns>.svc.cluster.local` |
| Publishing a port on every node | `publish: ingress` (routing mesh) | Ingress routing mesh | NodePort |
| Publishing on the node running the task | `publish: host` | `mode=host` | hostPort |
| External load balancer integration | An address on the nodes' network held by one ready node at a time (`endpoint.loadBalancer`), as MetalLB's layer 2 mode | No | LoadBalancer Services (cloud or MetalLB) |
| HTTP routing by host and path | `Route` objects, served by a proxy in the agent: weighted/canary backends, header/cookie matches, `stripPrefix`/`rewritePath`, response headers, CORS, token-bucket rate limiting (`429`), and HTTPS by SNI from Secrets | No | Ingress or Gateway API, with a controller (add-on) |
| HTTP/2 to backends | Yes (`protocol: h2c` / `grpc`), plus RFC 8441 WebSocket over HTTP/2 and backend retries | Not applicable | Depends on the controller |
| Automatic certificates (ACME) | Yes, for `Route` objects (HTTP-01 and DNS-01 for wildcards via Cloudflare, RFC 2136 or webhook) | Not applicable | Depends on the controller |
| Namespace isolation by default | Yes (a namespace's tasks reach only each other, unless `open`) | Through separate networks | No (everything reaches everything) |
| Network policy | Ingress and egress by namespace, labels, ports and CIDR; enforced by nftables | No | NetworkPolicy, enforced by the CNI plugin |
| Nodes behind NAT | Workers, reached through their keepalives; two behind NATs through a relay node (`--mesh-nat`, `--mesh-relay`); managers need a reachable address | Needs reachable addresses | Depends on the CNI plugin |

## Storage

| Feature | Legion | Docker Swarm | Kubernetes |
|---|---|---|---|
| Local volumes | ZFS datasets, a size as quota; plain directories with `--no-zfs` | Local driver | hostPath, local PersistentVolumes |
| Network volumes | NFS, iSCSI (ext4, XFS or Btrfs on the LUN), plugins as executables (`hostpath`, `sshfs` and `rclone` shipped); or NFS and iSCSI a node of the cluster provides from its ZFS | Volume plugins | CSI drivers (add-on) |
| Per-replica volumes | From claims in stateful services | No | volumeClaimTemplates |
| Moving a volume between nodes | `zfs send` when a node drains, or `legion volume move` | No | Only with network storage |
| Replicated local volumes | A ZFS Volume's `replica`: incremental `zfs send` to another node every so often; the Volume carries on there when its node is removed, or is down (automatically, or by hand with `legion volume promote`) | No | With a replicating CSI driver |
| Snapshots | Before each update of a stateful service; rolled back with it | No | VolumeSnapshot, with a CSI driver |
| Scratch space in memory | `tmpfs` volumes | `--mount type=tmpfs` | `emptyDir: { medium: Memory }` |

## Configuration and secrets

| Feature | Legion | Docker Swarm | Kubernetes |
|---|---|---|---|
| Secrets | Files on a tmpfs per task, or environment variables; optional leader-side external sync (`vault`, `aws`, `s3`) and `age` decryption (`Secret.spec.external`, `legion secret age-keygen|encrypt|sync`) | Files on a tmpfs (static) | Files or environment variables (external/encrypted secrets via add-ons: External Secrets Operator, Sealed Secrets, SOPS) |
| Configs | Yes | Yes | ConfigMaps |
| Auto-rollout on Config/Secret change | Opt-in per Service (`update.rollOnDataChange: true`), rolling through the normal update strategy | Immutable configs/secrets (rotate by creating a new name) | No built-in rollout on edit (hash annotations, Reloader add-on, or immutable ConfigMaps/Secrets) |
| Compose files | `legion stack deploy`; `stack convert` writes native YAML | `docker stack deploy` | No (Kompose converts) |
| Server-side diff | `legion diff` | No | `kubectl diff` |

## Multi-tenancy and security

| Feature | Legion | Docker Swarm | Kubernetes |
|---|---|---|---|
| Namespaces | Yes; scope names, DNS, quotas, RBAC and isolation | No | Yes |
| Users and roles | Certificates per user; `view`, `edit`, `admin` per namespace | No (one admin) | RBAC with custom roles; many authentication methods |
| Workload identities | Opt-in auto-rotated SPIFFE X.509 certs (`spiffe://<trust-domain>/ns/<ns>/...`) and ES256 OIDC JWTs (`/.well-known/jwks.json`) on private pod `tmpfs` via atomic `..data` swap; live namespace `RoleBinding`s for API & cluster registry | No | Projected ServiceAccount JWTs (X.509 mTLS via SPIRE / cert-manager / service mesh add-ons) |
| Custom roles | No | No | Yes |
| Quotas | CPU, memory, tasks, volumes and storage per namespace | No | ResourceQuota, LimitRange |
| Workload isolation | Linux namespaces and cgroups, each pod with its own network stack | Linux namespaces and cgroups | Linux namespaces and cgroups |
| Hardened by default | `noNewPrivileges`, a seccomp filter, masked `/proc` and `/sys` paths, and a reduced capability set without raw sockets | Default capabilities, seccomp profile | Depends on Pod Security Admission |
| Loosening per workload | `security.allow`, only as far as the namespace permits | `--cap-add` and similar | securityContext, limited by Pod Security levels |
| Admission webhooks | No | No | Yes |
| Image signatures and attestations | `ImagePolicy`: cosign key-pair signatures, and signed SLSA provenance and SBOM attestations, enforced or warned per repository pattern; Builds sign and attest with `legion local` | Docker Content Trust, checked by the client | With a policy add-on (Sigstore policy-controller, Kyverno) |

## Operations

| Feature | Legion | Docker Swarm | Kubernetes |
|---|---|---|---|
| Logs | `legion logs` through any manager, including multiplexed `service/<name>` / `-l` follow across rolling updates and built-in `LogSink` shipping (Loki, OTLP/HTTP, S3, syslog); a finished task's output is kept | `docker service logs` | `kubectl logs` |
| Host readiness | Each agent runs `legion doctor`'s checks every minute; a node lacking a requirement (`crun`, nftables, ZFS root, kernel modules, or what its spec requires) takes no new tasks | No | Node conditions and their taints |
| Starting a workload from the command line | `legion run` (Service + optional Volume and HTTPS Route) and `legion expose` (Route), plus `--dry-run -o yaml` to graduate straight to `legion apply` / GitOps | `docker service create`, and `docker run` on one node | `kubectl run`, `kubectl create deployment`, `kubectl expose` |
| Exec into a task | `legion exec`, through any manager | Only on the node (`docker exec`) | `kubectl exec` |
| Port forwarding | `legion port-forward` | No | `kubectl port-forward` |
| Watching objects | `legion watch` | `docker events` | `kubectl get --watch` |
| Multi-cluster CLI contexts | `legion context add|use|list|current|rm|unset` and `--context` / `LEGION_CONTEXT` (`0600` `~/.config/legion/contexts.yaml`) | `docker context` | `kubectl config use-context` (`kubeconfig`) |
| Live view in the terminal | `legion top`: every kind of object, CPU and memory with graphs, details and YAML, a log of changes, and keys to drain, scale, roll back, move, delete, follow logs and open shells | `docker stats` (one node), `docker service ps` | `kubectl top`; k9s and others, separately |
| Web UI | Built in (`--console-listen`): every kind of object, deploying, logs, shells, files, image details and scans, alerts, usage over 30 days, topology, replication, pools, long operations, checks before a drain or deletion, as the signed-in user; a Grafana dashboard for its metrics | No; Portainer and others, separately | The Kubernetes Dashboard, an add-on |
| Metrics | Prometheus endpoint: cluster state (each task's state, node, image and start), ZFS space per node and Volume, and each container's CPU, memory and I/O; a Grafana dashboard | Engine metrics endpoint | metrics-server, kube-state-metrics, cAdvisor in kubelet |
| Alerts sent | Built in: node down, pool degraded, replica stale and others, sent by `AlertReceiver`s by webhook, ntfy or SMTP | No | Prometheus Alertmanager (add-on) |
| Packaging | `.deb`, `.rpm`, Arch package and tarball for amd64 on GitHub, with a systemd unit | Distribution packages | Distribution packages, many installers |
| Running containers by hand beside the cluster | Yes; Legion touches only its own containers, bridges and nftables tables | Yes | Not recommended |

## Not in Legion

Things Swarm or Kubernetes have that Legion does not, and is not
planning soon:

- Windows hosts, and virtual machines as workloads. FreeBSD hosts run
  [Legion for FreeBSD](https://github.com/grepjava/legion).
- Custom resources, operators, admission webhooks, Helm or the Kubernetes
  API (non-goals; see [DESIGN.md](DESIGN.md) §2).
- Custom roles.
- Integration with cloud load balancers (a `loadBalancer` address is held
  on the nodes' own network).
- Revoking one certificate by itself: a node's certificates stop working
  when it is removed, a user's access goes with their RoleBindings, and
  `legion ca rotate` replaces every certificate at once.
- Managers behind NAT, and IPv6 NAT to the outside.
