# Legion — Design Plan

Legion is a container orchestrator for FreeBSD. It takes the operating model of
Docker Swarm (one binary, `init`/`join`, embedded Raft, automatic mTLS, compose
stacks) and adds the Kubernetes capabilities that matter most in practice:
pods, real probes, namespaces, stateful workloads, network policy. Workloads run
as jails, from OCI images, which Legion pulls into ZFS and runs itself.

Status: phases 1 to 5 are built (section 11), and Legion is released and being
hardened. The phase-0 spikes' results are in section 10.
Sections marked "built" describe the code as it is; the rest is the plan it
was built from, kept where it still explains a choice.

---

## 1. Decisions

| # | Decision | Choice |
|---|----------|--------|
| D1 | Implementation | Fresh implementation in Rust. SwarmKit is a reference, not a dependency. |
| D2 | API surface | Own gRPC API and `legion` CLI. Compose files accepted via `legion stack deploy`. No Docker Engine/Swarm API compatibility. |
| D3 | Networking | Legion owns jail networking (VNET, epair, bridge, routing, pf). The runtime (images, jails, processes) is Legion's too since phase 5 (section 6). |
| D4 | Linux images | Nice-to-have, late phase, behind a node capability flag. |
| D5 | Target OS | FreeBSD 15.x only. amd64 first; arm64 builds, and is supported once it is qualified. |
| D6 | Kubernetes scope | Selected features, phased (section 4). No Kubernetes API compatibility. |
| D7 | Storage | A ZFS pool is required on every node. `legion join` refuses a node without one. |

**Why not Docker API compatibility (D2).** The Swarm API's object model is
exactly what Legion extends: multi-container pods, separate probes, namespaces
and stateful services do not fit into it. A compatibility shim would either hide
those features or fake them. Compose is the part of the Docker ecosystem people
actually depend on, so Legion accepts compose files directly and offers an
`x-legion` extension for the extra features.

**Why own the network (D3).** Container runtimes' FreeBSD networking is built
for single hosts. Cluster-wide addressing, service VIPs, routing mesh and policy
all need one owner that knows the whole cluster. Spike S1 also showed that
Podman's own pod and shared-network modes did not give a private network stack
in the way Legion needs (section 6).

---

## 2. Goals and non-goals

### Goals

- A 3-node cluster running in under 10 minutes with no external dependencies
  (no etcd, no separate CA, no external load balancer).
- Every task is a jail with its own VNET stack, resource limits and ZFS-backed
  storage.
- Declarative: users `apply` desired state, controllers reconcile it forever.
- Existing compose v3 files deploy with few or no changes.
- Use FreeBSD primitives directly: ZFS, VNET, pf, rctl, WireGuard, CARP.
- Coexist with containers the operator runs by hand on the same node.

### Non-goals

- Kubernetes API, CRI, kubelet or Helm compatibility.
- Custom resource definitions, operators, admission webhooks.
- Running on Linux or older FreeBSD releases.
- Layer-2 features between containers (multicast, broadcast) across nodes.
- Clusters beyond 256 nodes (one /24 of the /16 pod network each, which
  the IPv6 twins and underlay addresses also number by) or about 20,000
  tasks in the first versions.

---

## 3. Architecture

### 3.1 Process model

One binary, `legion`, with two roles:

- `legion daemon` runs on every node as an rc.d service (`legion_enable="YES"`).
  It always runs the **agent**. On manager nodes it also runs the **manager**.
  The agent follows its work through the dispatcher in either case, on a
  manager node through its own manager first.
- `legion <command>` is the CLI. It talks gRPC over mTLS to any manager:
  `--server` or `LEGION_SERVER`, by default `127.0.0.1:7470`. A worker serves
  no API, so on a worker the CLI must name a manager, or it is refused
  (`Connection refused`).

```
                 ┌──────────────── manager nodes (3 or 5) ────────────────┐
  legion CLI ──► │  API server ─ store (Raft) ─ controllers ─ dispatcher  │
                 └─────────────────────────────┬──────────────────────────┘
                                               │ gRPC/mTLS stream
                       ┌───────────────────────┼───────────────────────┐
                       ▼                       ▼                       ▼
                 ┌──────────┐            ┌──────────┐            ┌──────────┐
                 │  agent   │            │  agent   │            │  agent   │
                 │ executor │            │   ...    │            │   ...    │
                 │ jails    │            │          │            │          │
                 │ images   │            │          │            │          │
                 │ net/dns  │            │          │            │          │
                 │ probes   │            │          │            │          │
                 └──────────┘            └──────────┘            └──────────┘
                       ▲───────── WireGuard mesh (wg0) between all nodes ──────▲
```

### 3.2 Manager components

| Component | Responsibility |
|-----------|----------------|
| **Store** | Replicated state machine on `openraft`, with `redb` for the log, the objects and snapshots, in one file per manager. All objects live here. Every write gets a Raft index, which doubles as the resource version. See 3.7. |
| **API server** | gRPC (`tonic`). CRUD plus `Watch(kind, fromVersion)` streams. Authenticates by client certificate, authorises by RBAC. Runs on every manager; writes are forwarded to the leader. |
| **Controllers** | Run on the leader only. Each watches the store and writes desired changes back. See 3.3. |
| **Scheduler** | Assigns pending tasks to nodes: filter, then score. See 3.5. |
| **Allocator** | Assigns task IPs, service VIPs, published ports, node pod subnets. |
| **Dispatcher** | On every manager. Streams each agent its node's assignments and every service's endpoints from the local replica, and serves the secrets, configs and volume claims of the node's own tasks; status reports, registration and heartbeats are forwarded to the leader, which alone tracks liveness. Agents fail over between managers and learn the manager list from heartbeat replies. It also carries sessions (`logs`, `exec`, `port-forward`): see 3.8. |
| **CA** | Issues and rotates node and user certificates. Root key stored in Raft, optionally sealed with an autolock key. |

### 3.3 Controllers

| Controller | Watches | Produces |
|------------|---------|----------|
| Service | Service, Task, Node | Creates and removes Tasks to match replicas / one per eligible node (global). |
| Stateful | Service (`mode: stateful`) | Tasks with ordinals from 0, each `<svc>-<n>` to its pod (hostname) and DNS. A pod volume with `claim: { size }` mounts a Volume of the task's own, `<claim>-<svc>-<n>`, which the controller makes for every wanted ordinal (resized with the claim) and keeps when the service shrinks or goes. Ordinal `n` starts only once every lower one has a ready task; the service shrinks from its highest ordinal, one task at a time, and updates from the highest down, always stopping a task before its replacement starts (`start-first` is refused). Quotas count the Volumes claims will make. |
| Update | Service spec generation | Rolling replacement honouring parallelism, delay, failure action, `maxUnavailable`; automatic rollback. |
| Job / CronJob | Job, CronJob | Run-to-completion tasks; CronJob creates Jobs on schedule with concurrency policy and history limit. |
| Node health | Heartbeats | Heartbeats come every 2 s. A node five missed heartbeats silent (10 s) is `suspect`: its tasks leave the services' endpoints, so other nodes stop sending them new connections, and it gets no new tasks, but nothing is replaced. Twenty missed (40 s), it is `down` and its tasks are orphaned so the Service controller replaces them. Heard from again, it is `ready`. A new leader marks nothing suspect before it has heard from the node, as nodes take a moment to find it, and nothing down within twenty periods of taking over; a leader that did not run for a while (a paused VM) counts silence from when it ran again. |
| Endpoints | Task readiness | Per-service list of ready task IPs, pushed to every agent for load balancing and DNS. |
| Autoscaler | Task use from heartbeats | A replicated service's `autoscale: {min, max, cpu, memory, downDelay}` sets its replica count (`status.autoscale.replicas`; `spec.replicas` is only where it starts) so its ready tasks' average use comes to the targets, percentages of the containers' requests. Part of the Service controller's pass. |
| Cert rotation | Node certs | Renews certificates before expiry; rotates root CA on demand. |
| GitOps | GitRepo | Leader-only reconciler (`gitops.rs`): polls or handles webhooks/manual triggers, fetches Git manifests, applies in dependency order within the repo's namespace, heals out-of-band drift, and optionally prunes removed objects. |

The Service controller and the scheduler are built (`legion-manager`,
`controller/plan.rs`) as one pure function from Services, Tasks, Nodes and
the nodes holding Volumes to the writes that converge them; a loop on the leader runs it on every store
change, on planned wake-ups and every 5 seconds, and writes with version
preconditions. Rules:

- **Slots.** A replicated service has slots `1..replicas`; a global service
  one per eligible node. Each slot runs at most one current task, named
  `<service>-<slot>-<n>`. Tasks carry the label `legion.service`.
- **Current** means the task runs the service's pod spec as it is now. Other
  spec changes (replicas, placement, update settings) bump the generation
  but replace nothing.
- **Replacement.** A slot whose task is gone gets a new one: after
  `shutdown` or `orphaned` at once, whatever the restart condition; after a failure (unless the restart condition is
  `none`) with backoff, the restart delay (at least 1 s) doubled per failure
  in a row, at most 60 s; after `complete` only with condition `any`.
  Container restarts within a task are the agent's job; a task fails when
  its restart policy is exhausted.
- **History.** The last 5 terminal tasks of a slot are kept; slots no longer
  wanted keep none. Tasks of deleted services are stopped, then deleted.
- **Updates** replace outdated tasks `parallelism` slots at a time, in
  `stop-first` or `start-first` order (the old task stops once the new one
  is ready). A slot counts against `parallelism` until its new task is
  ready and has run for `delay`. An update starts when the pod in the spec
  changes; the status keeps the spec seen last (`status.spec`) and the
  update (`status.update`: state, message, the spec it came from). A new
  task failing before it has run for `monitor` (5 s) triggers
  `failureAction`: `pause` stops replacing tasks until the spec changes
  again, `continue` ignores it, `rollback` writes the previous spec back.
  The update completes once every slot runs a new task only, ready and
  past `monitor`. Changing the spec back to the one the update came from
  is a rollback (`legion rollback <service>` does that), with states
  `rolling-back`, `rolled-back`, and `rollback-paused` when a task fails
  during it. A slot whose last task failed running the pod the rollback
  left is refilled whatever the restart policy. Swarm's `maxFailureRatio`
  and a separate rollback config are not built: any failure counts, and a
  rollback uses the restored spec's own update settings. A stateful
  service may snapshot its Volumes for an update (4.3).
- **Nodes.** A drained node's tasks stop and move elsewhere; a paused node
  keeps its tasks but gets no new ones (`legion node drain|pause|activate
  <node>` sets it). While a node drains, the leader writes where the drain
  stands to its `status.drain`: `draining`, `blocked` or `completed`, and
  what is left, each task and moving Volume with a reason. Unknown never
  counts as released: a node not heard from (`unreachable`), or a task
  orphaned there and not yet seen to stop (`unconfirmed`), blocks it. A
  Volume whose move is tried again says why the last attempt failed (a
  transfer cut short, a part lost on its way in). A source cut off
  mid-copy blocks the drain; its data stays its Volume, nothing takes its
  place, and once back it sends again.
  `legion node drain <node> --wait [--timeout S] [-o json]` follows it,
  exiting 0 once completed, 2 on the timeout and 1 if the drain is
  cancelled. It asks again through an election, so a waiter on a manager
  that stays up rides out the leader's loss; point it at the managers'
  floating address to ride out its own manager's. The tasks of a node that is `down`
  are marked `orphaned` and told to stop, in one write: they leave the
  endpoints, their slots run elsewhere at once (a global service's slot
  goes with the node, and keeps its task number for when the node is
  back), and a node that comes back removes their pods. Tasks do not move
  back by themselves.
- **Disruption budget** (phase 3). `maxUnavailable` on a Service bounds
  the voluntary disruptions, updates and drains: they take a slot's ready
  task away only while fewer than `maxUnavailable` of the service's slots
  lack one, failures included. Past that, the replacement starts first,
  and the old task stops once the new one is ready, so `maxUnavailable: 0`
  surges instead of stalling. A start-first service drains that way too.
  Unset, there is no bound beyond the update's `parallelism`. A
  `NoExecute` taint evicts at once, and a global service's task goes
  with its drained node.
- **Taints** on a node (`spec.taints: [{key, value, effect}]`) apply unless
  the service tolerates them (`placement.tolerations`, matching the key,
  and the value and effect when given): `NoSchedule` keeps new tasks off,
  `NoExecute` also moves running ones away, `PreferNoSchedule` makes the
  node a last choice.
- **Scheduling** filters nodes (ready, active, taints, constraints, the node
  holding any claimed Volume the pod mounts, requests within allocatable)
  and prefers nodes without an untolerated `PreferNoSchedule` taint, then
  the fewest tasks of the same service, then the least requested CPU and
  memory. An unplaceable task stays `pending` with
  the reasons in its message, e.g. `no node can run it: 1 constraints`.
  A global task names its node from the start but is not sent there
  until placed.
- **Namespace quotas** (`Namespace.spec.quota: {cpu, memory, tasks,
  volumes, storage}`, set by the cluster admin only, as Namespaces are
  cluster-scoped): the scheduler places a task only if its namespace's
  placed tasks, with it, stay within the CPU and memory requests and the
  task count; otherwise it stays `pending` with, e.g., `over the quota of
  namespace shop: cpu 1200m of 1`. Admission refuses a Service or Volume
  whose namespace would then want more than the quota in all (replicas
  times requests; a global service counts one task per node), and, under
  a CPU, memory or storage quota, one that does not say what it needs.
  Only growth is refused: under a lowered quota, nothing is stopped and
  shrinking still goes through. Volumes are held to the quota at
  admission only, so the leader admits and writes Services and Volumes one
  at a time. A start-first update needs room for one more task.
- **Jobs** (phase 3, `controller/plan/jobs.rs`, part of the same pure
  function) own tasks as Services do, so scheduling, quotas, draining and
  lost nodes treat them alike; their tasks carry `job: true` and the label
  `legion.job`, and are no Service's endpoints. A replicated Job has
  completion slots `1..completions`, `parallelism` (1) running at once
  (each at most 65536, as are `replicas` and `autoscale.max`); a
  global one a slot per eligible node, plus those it completed on. A slot
  is done when a task in it completes. A failed task is retried in its
  slot as a new task, after 10 s doubling per failure in a row (at most
  60 s); the Job fails once more than `backoffLimit` (6) tasks failed,
  with the last failure in its message, or when it runs past
  `activeDeadline`, and its running tasks are stopped. Tasks stopped by a
  drain or lost with their node are retried without counting. The pod's
  restart condition defaults to `none` for Jobs and may not be `any`. A
  finished Job keeps its tasks until it is deleted, which removes them.
  Status: `state` (running, complete, failed), `started`, `finished`,
  `active`, `succeeded`, `failed`, `message`. Admission does not check
  Jobs against quotas: tasks beyond the quota wait `pending`.
- **CronJobs** make a Job, `<cronjob>-<minutes since the epoch>` labelled
  `legion.cronjob`, for the latest run due since `status.lastSchedule`
  (five-field cron, UTC; set to the time the controller first sees the
  CronJob, so earlier runs are not owed, and a controller that was away
  owes the latest run only). A run is skipped, with the reason in the
  status message, while `suspend` is set, when it is more than
  `startingDeadline` late, or under `concurrencyPolicy: forbid` while an
  earlier Job runs; `replace` deletes the running Jobs first, `allow` (the
  default) runs alongside. The newest finished Jobs are kept per outcome
  (`successfulJobsHistoryLimit` 3, `failedJobsHistoryLimit` 1), the rest
  deleted; deleting a CronJob deletes the Jobs labelled with it. A
  CronJob's name is at most 52 characters, leaving room for the suffix.
- **GitOps (`GitRepo`, `gitops.rs`)** is a namespaced declarative reconciler running on the leader only. A `GitRepo` names `url` (`https://`, `http://`, `ssh://`, `git://`, or SCP `user@host:path`; `file://` and leading `-` are refused), optional `ref` (branch, tag, or commit SHA), optional `path` (confined within the repository root via canonical path check), `intervalSeconds` (`10..=86400`, default 60), optional `authSecret` (namespace `Secret`: HTTP token or `user:pass` via `GIT_ASKPASS`, or SSH private key `0600` paired with a required pinned `hostKey` in `known_hosts`), optional `webhookSecret` (verified in constant time at `POST /api/gitops/webhook/{namespace}/{name}` for GitHub `X-Hub-Signature-256`, Gitea `X-Gitea-Signature`, and GitLab `X-Gitlab-Token`), `prune: bool`, `suspend: bool`, and `syncRequestedAt` (preserved across manifest applies by `keep_markers` and bumped by `legion gitrepo sync` / `POST /api/gitrepo-sync`). Security boundary: a `GitRepo` may only manage `Config`, `Secret`, `Volume`, `NetworkPolicy`, `Build`, `Service`, `Job`, `CronJob`, and `Route` inside its own namespace; cluster-scoped kinds, cross-namespace manifests, `RoleBinding`, `Task`, and nested `GitRepo` objects are refused before anything is written. Every managed object is stamped with `legion.gitops = <repo>`; conflicts with objects owned by another `GitRepo` are refused. An `ls-remote` fast path avoids cloning unchanged commits while an in-memory desired cache detects and self-heals out-of-band drift on every tick or manual sync. Pruning runs only after a clean fetch, parse, and apply (reverse dependency order, `Volume` last) and only removes objects still carrying the repo's label. `Secret` payloads are redacted from `status.diff`, every apply/delete is recorded in the audit trail as actor `gitops:<ns>/<name>`, and failed syncs raise `AlertKind::GitRepoSyncFailed`.

### 3.4 Agent components

| Component | Responsibility |
|-----------|----------------|
| **Session** | Follows its assignments and the cluster's endpoints through any manager's dispatcher, failing over between managers, and reports task state. Nothing is persisted: running pods keep running through a manager outage on the last assignments received, and after an agent restart the runtime's pods are adopted again from their labels. |
| **Executor** | Runs each task through the jail runtime (section 6): pulls images into ZFS, builds an infra jail plus child container jails on clones of their images, runs init containers in order, starts containers under their supervisors, reads their output and events. Every container carries `legion.task.id` and `legion.node.id` labels, so the agent can always reconcile the runtime's view against assignments. |
| **Network** | Creates epairs, attaches them to the node bridge, moves the jail end into the pod's VNET, programs routes, WireGuard peers and pf anchors. See section 5. |
| **Volumes** | Creates, mounts and snapshots ZFS datasets; mounts them into containers (nullfs). A ZFS `Volume` is `<pool>/legion/volumes/<ns>/<name>`, created on first use with its size as quota and bound to that node in its status. NFS, iSCSI and plugin volumes are mounted from elsewhere, and iSCSI and unshared plugin ones bound to a node only while it uses them (6.7). Pod `tmpfs` volumes live and die with the pod. |
| **Secrets** | Writes secrets and configs to a per-task tmpfs (`<run dir>/tasks/<task uid>`) and bind-mounts each file read-only into the container that names it. Files never touch disk. Values used as environment variables are passed to the runtime, which keeps them in the container's record under the data directory; files are the safer form. Values are read when the pod starts. |
| **Resources** | Applies rctl rules to **each container's own jail** (memory, CPU percentage, process and open-file limits). Pinning to CPUs (`cpuset`) is not offered for pods yet. Removes the rules when the task ends; rctl keys rules by jail name and keeps them after the jail is gone. Reads usage with `rctl -u` for metrics and autoscaling. See 6.3. |
| **Sessions** | Runs the `logs`, `exec` and `port-forward` sessions managers offer it: the container's log, an exec in its jail (stdin, a terminal and its size), or a TCP connection to the pod's address. See 3.8. |
| **Probes** | Startup, liveness and readiness probes. TCP, HTTP and gRPC probes run from the host, which can reach every local pod IP on `legion0`; exec probes run in the container. One prober per running container reports only transitions to the task's worker: a failed startup or liveness probe stops the container and the restart policy decides what follows; readiness sets the Task's `ready`. HTTP passes on 2xx and 3xx; gRPC uses `grpc.health.v1.Health/Check`. |
| **DNS** | Resolver on each node's bridge gateway address (`hickory-dns`). Answers cluster names, forwards everything else to the host's resolvers. |

### 3.5 Scheduling

Filter, then score, per task:

1. **Filters**: node is `ready` and `active` (not drained or paused); platform
   constraints hold (`node.platform.arch`, `node.platform.linux == true` for
   Linux images: the manager does not read images, 6.6). For the same
   reason it learns an image's architectures from the nodes: a task whose
   image offers nothing for its node's platform (OS, architecture, Linux
   ABI) is rejected with that platform, as it was then, in
   `wrongPlatform`, and the owner's tasks of the same images stay off
   nodes of it (`no image for its platform`) while such a task is in its
   history; a node that runs more since (`--linux`) may try again. In a cluster of amd64
   and arm64 nodes a service published for one learns this from one
   rejected task; `node.platform.arch == amd64` (or `arm64`) avoids even
   that one;
   resource **requests** fit in allocatable capacity; constraints match node
   labels; the task tolerates every taint on the node; required affinity
   and anti-affinity hold (`placement.affinity` and `antiAffinity`, each a
   service of the same namespace: on a node running one of each `affinity`
   service, on none running an `antiAffinity` one; the service's own name
   there keeps it to one task per node); host-mode published ports are
   free; stateful tasks go to the node holding their volume unless
   migration is allowed.
2. **Scores**, in order: no untolerated `PreferNoSchedule` taint;
   preferred (not `required`) affinity, the tasks of services preferred
   away less those of services preferred near; placement preferences, each `spread: node.labels.<key>` balancing the service's
   tasks evenly over the key's values (nodes without the key are one more
   value), and each after the first within the values of those before it,
   as in Swarm; fewest tasks of the same service on the node; least
   requested resources. Preferences place new tasks only: nothing already
   running moves when labels change.

**Priorities.** A service's `priority` (default 0) orders the pending
tasks placed, higher first. A task that fits nowhere only for want of
room stops tasks of strictly lower priority on the one node where that
stops the lowest and fewest (counting tasks already stopping there as
gone), and waits there for them, saying so; their services replace them
where there is room. Global services' tasks and Jobs' are never stopped
(they would come back), and disruption budgets are not consulted: a
priority is the operator's word that one matters more. A stateful task
stopped so waits for room on its Volume's node. Tested on the fake hosts
(`affinity_keeps_tasks_near_or_away`,
`priority_places_first_and_preempts_lower`).

The scheduler places by **requests**; rctl enforces **limits**. A task with no
requests is scheduled as zero-cost but is the first to be evicted when a node is
under memory pressure (a simple form of Kubernetes QoS classes).

### 3.6 Rust workspace

```
crates/
  legion-proto      protobuf definitions, generated tonic/prost code
  legion-api        object model, validation, defaults, YAML/compose conversion
  legion-store      openraft state machine, redb storage, watch streams
  legion-manager    API server, controllers, scheduler, allocator, dispatcher, CA
  legion-agent      session, executor, probes, volumes, secrets, resources
  legion-net        FreeBSD networking: interfaces, routes, WireGuard, pf, DNS
  legion-image      OCI images: registry client, ZFS layer store
  legion-jail       the jail runtime: containers as jails, their supervisor
  legion-sys        thin FreeBSD bindings (ioctl, rctl, jail, ZFS via libzfs_core or zfs(8))
  legion            the binary: daemon and CLI (clap)
```

Main dependencies: `tokio`, `tonic`/`prost`, `openraft`, `redb`, `rustls`,
`rcgen`, `hyper`, `hickory-dns`, `clap`, `serde`, `tracing`, `nix`.

Pinned choices so far: `openraft` 0.9.25 (the stable line; 0.10 is still alpha)
with its v2 storage API, `redb` 4.4, `tonic`/`prost` 0.14 with `protox` (a
Rust protobuf compiler, so building needs no `protoc`), `serde_yaml_ng` for
manifests, Rust edition 2024.

System calls start as a trait with two implementations: one that shells out to
`ifconfig`, `route`, `pfctl`, `wg`, `rctl`, `jail` and `zfs` (fast to build,
easy to debug), and native ioctl / netlink / `libpfctl` versions that replace it
per operation once each path is stable. Tests use a fake implementation. Every
command used in the shell implementation has been exercised in the phase-0 lab.

`legion-sys` implements this as the `Sys` trait (synchronous, so the agent can
hold it as `Arc<dyn Sys>` and call it on the blocking pool), with `Shell` and
`FakeSys`. Its live tests run on FreeBSD 15.1: network and pf inside a
throwaway VNET jail, rctl on the host against lab jails, ZFS on a file-backed
pool. Details they pinned down:

- A pod's interface is configured from the host with `ifconfig -j <jail>` and
  `route -j <jail>`; nothing needs to exist inside the image.
- `jls --libxo=json` gives every value as a string; a child jail is named
  `<parent>.<child>`.
- `rctl -r jail:<name>` fails with "No such process" when the jail has no
  rules (treated as success); `rctl -u` for an unknown jail reports zeros.
  Memory amounts come back in bytes.
- `pfctl -T replace` with no addresses empties a table; `-T show` on a missing
  table fails with "Table does not exist" (treated as empty).
- `zfs create -p` succeeds on an existing dataset, so creation is idempotent.
- **Kernel modules**: after a reboot `if_bridge` and `if_epair` are not loaded,
  and a jail cannot load them on demand (`SIOCIFCREATE2: Invalid argument`).
  The agent loads `if_bridge`, `if_epair` and `pf` at startup.

### 3.7 Store internals

Built and tested in spike S4 (`crates/legion-store`).

- **One redb file** (`store.redb`) holds the Raft log, vote, committed id, the
  objects and the current snapshot. Every log append and every apply batch is
  one fsynced transaction.
- **Persistent state machine.** An apply batch writes its objects and the last
  applied log id in the same transaction, so a restart needs no log replay and
  reads are served as soon as the store opens.
- **Commands carry no replica-specific data.** `Put` and `Delete` take an
  optional precondition (`MustNotExist`, or `Version(n)` for optimistic
  concurrency). The state machine sets `version` to the log index, derives
  `uid` from the creating index, and bumps `generation` only when the spec
  changes, so every replica computes identical objects.
- **Keys** are `Kind/namespace/name`, so listing a kind, or a kind within a
  namespace, is a range scan.
- **Watches.** The last 4,096 applied events stay in memory. `list` returns
  objects together with the version they were read at; `watch(version)` then
  replays the held backlog and continues live, with no gap and no duplicates.
  A version older than the held history fails with `Compacted`, and a snapshot
  install ends watches with `Reset`; in both cases the client lists again
  (the Kubernetes list-then-watch pattern). History starts empty after a
  restart.
- **Snapshots** are the full object set as JSON; meta (last log id,
  membership) travels beside it. Encoding is JSON throughout for now, which
  keeps the file inspectable; a binary encoding is a later optimisation.
- **Shutdown.** `Raft::shutdown` returns before openraft's state machine worker,
  snapshot builder and replication tasks drop their database handles, so
  `Store::shutdown` waits for the file to close before returning. Without this,
  reopening the same directory in-process fails intermittently with
  `DatabaseAlreadyOpen`.
- **Blocking work.** Transactions that commit (and so fsync) run on tokio's
  blocking pool, so the API server's async workers never wait on the disk.
  Reads run inline. The committed log id is not persisted (openraft's
  default): the state machine already records what it applied, and saving it
  cost one more fsync per write on every node.
- **Timing.** Heartbeats every second, elections after 10 to 20 s of
  silence (5 to 10 s until 2026-11-29: a home LAN stalling for seconds
  changed leaders). A manager that cannot reach a majority of the voters
  (a TCP connection to each, every 2 s) does not stand at all: openraft
  0.9 has no pre-vote, and one cut off for hours stood every few seconds,
  then made the leader step down when back (term 37 to 3094, 2026-11-28). openraft also uses the
  heartbeat interval as the timeout of each replication call, so it must
  exceed the slowest round trip between managers: at 250 ms, managers 225
  ms apart never kept a leader (the phase 2 exit test). Writes and
  linearizable reads give up after 30 s without a quorum, with an error
  saying the write may still apply, rather than hang.
- **Losing managers.** A cluster keeps working while a majority of its
  managers is up: one of 1, two of 3, three of 5. Losing the leader with a
  majority left elects another in 10 to 20 s, and agents fail over to the
  managers they learned from heartbeat replies. Two managers tolerate no
  loss, as both are a majority, so they are less available than one. Below
  a majority, or with the only manager down, the cluster is frozen: no API
  (the CLI fails), no scheduling, no replacing tasks on down nodes, no
  autoscaling and no certificate renewals. Agents keep running their
  pods on the last assignments and endpoints they received, with their pf
  rules and WireGuard peers in place, and retry a manager every 500 ms.
  When the manager returns it reads its state from disk and the agents
  reconcile with it. A manager whose disk is lost is rebuilt from a backup
  (below).
- **Roles, changed in place** (`legion node promote|demote NODE`, the
  cluster admin's): the leader records the change asked for
  (`legion-system/role-changes`). A worker learns it from its heartbeats
  and asks to be promoted (`Dispatcher.Promote`, with a new key's request,
  a Raft id and its advertised address): the leader certifies it as a
  manager, gives it the CAs and the CA key, and adds it to Raft as a
  learner, promoted to a voter once caught up, as a joining manager. A
  manager reads the change from its store and asks the leader to demote
  it (`Cluster.Demote`, the leader alone answering, so none forwards it
  under its own name): the leader certifies it as a worker and takes it
  out of the membership; never the last voter. Either way every
  certificate the node held before is refused from then, and its daemon
  writes its new role's credentials and starts again in place (it execs
  itself, with the same arguments), its pods running on and adopted. A
  demoted manager gives up the CA key, its store's key and its store (set
  aside), its Raft id and the admin bundle, and keeps its WireGuard key.
  Its lab test: `a_worker_and_a_manager_change_roles_in_place`.
- **Backup and restore** (phase 4). `legion backup -o FILE` (cluster
  admin) has the leader read every object at one linearizable version,
  with the managers' ids and addresses, and streams it as JSON (file mode
  0600: it holds Secrets and join tokens). The managers' keys are not in
  it; `<data-dir>/pki` is backed up beside it. `legion restore [FILE]`
  runs offline on a stopped manager's data directory, its `pki` and
  `node-id` in place: it sets the old store aside (`store.redb.<time>`,
  refused while a daemon holds it) and writes a new one in which the
  backup's objects are applied at the backup's version, the log is purged
  up to it, a snapshot of them is kept for joiners, and this manager is
  the only voter, at the address the backup records for it or
  `--advertise`. Without FILE it reads the manager's own store: a cluster
  that lost its quorum restarts from a survivor. The daemon then leads a
  cluster of one; versions and uids carry on above the backup's, and
  managers join again from empty data directories, with the backed-up
  tokens. Agents keep their certificates (the CA is the same) and
  reconcile: tasks created after the backup are stopped, and the
  controllers replace what is missing. Raft calls from managers outside
  the current membership are refused (unless the manager knows no
  members yet, as when joining), so the old cluster's managers cannot
  take the restored one back: openraft would otherwise accept their log
  over its own (in debug builds it panics). The other managers should
  still be stopped before restoring, as their agents would keep following
  them.
- **What to back up, three things apart** (phase 6). The control state
  (`legion backup`): every object, Secrets and join tokens among them,
  and the unlock key; **no volume's data**. The keys: each manager's
  `<data-dir>/pki` (the CA, its node's, its store's and its WireGuard
  key) and `<data-dir>/node-id`, and the admins' `admin.pem`; a restore needs the CA's key to keep
  the agents' certificates, and without autolock they are in the clear,
  so they are kept as safe as the CA. The volumes' data: `legion volume
  backup VOLUME -o FILE` per Volume (4.3), each a crash-consistent
  snapshot. A cluster rebuilt on new hosts takes all three: a manager
  restored from the control state with its `pki` and `node-id` in place
  on an empty data directory (`a_manager_is_rebuilt_on_a_new_disk_from_its_backup_and_keys`), then each
  Volume restored onto a node with `legion volume restore`, which makes
  the Volume as it was, on that node. Removing a node marks the Volumes
  whose data was on it **lost** (`status.lost`, the node's name; a full
  copy a move had already made elsewhere carries on instead, as does a
  replica, below): no task
  uses one again, pending with why, so nothing starts on empty data, also
  on a new node joining under the old one's name (a join marks any still
  bound to its name first). `legion volume restore --replace` restores
  into a lost Volume, keeping it and what uses it; deleting it starts its
  user empty. The order, drilled with Postgres
  (`postgres_is_restored_onto_replacement_hosts`): the manager, from its
  backup and keys; the lost Nodes deleted, their Volumes lost with them;
  the new hosts join with the restored join token and are given the
  images; each backed-up Volume restored into its lost one, and those
  without a backup deleted (a replica's, which fills from its primary).
  The Services stay as the restored state has them: each ordinal starts
  once its Volume is there.

---

### 3.8 API server and daemon

Built in phase 1 (`crates/legion-manager`, `crates/legion`).

- **One gRPC port per manager** (default `7470`) serves three services:
  `Objects` (Apply, Get, List, Delete, Watch), `Cluster` (Init, Status) and
  `Raft` (the transport between managers). It listens on every address
  (`0.0.0.0:7470`) by default, `--listen` choosing another. Since phase 2 every connection is mutual TLS with certificates
  from the cluster CA (§9); the API takes admins and managers, Raft only
  managers.
- **Wire format.** The object envelope is a protobuf message; spec and status
  travel as JSON bytes until each kind gets a typed message. Raft messages are
  openraft's own types as JSON inside one bytes field, so the proto file does
  not have to track openraft's structures. Snapshot chunks are 1 MiB and the
  message limit is 64 MiB, which leaves room for JSON's expansion of binary
  data.
- **Server-side apply.** Apply creates the object or replaces its labels and
  spec, keeps its status, and reports `created`, `updated` or `unchanged`
  (an unchanged apply writes nothing). Last applier wins: a lost race is
  retried on top of the newer write, unless the caller passed
  `expected_version`, which turns the race into `ABORTED`. `Task` objects are
  rejected. A namespaced object with no namespace goes to `default`.
- **Any manager answers.** Writes and Get/List go to the leader; a follower
  forwards the request once, marked so it is never forwarded twice. Get and
  List call `ensure_linearizable` first. Watches are served from the local
  replica. During an election the API returns `UNAVAILABLE` and clients retry:
  the CLI asks again for up to 30 s (single calls only, not streams).
- **Shutdown.** SIGTERM (rc.d) or Ctrl-C stops accepting requests, ends open
  watch streams with `UNAVAILABLE` (otherwise graceful shutdown would wait on
  them forever), then closes the store.
- **Identity.** A manager generates a random 64-bit node id on first start and
  keeps it in `<data-dir>/node-id`. A new daemon belongs to no cluster;
  `legion init` makes it the first member.
- **Sessions** (phase 3). `logs`, `exec` and `port-forward` go through the
  `Pods` service of any manager, which checks RBAC (logs take `view` in the
  task's namespace, exec and port-forward `edit`), resolves the task (or a
  running task of the service named) and its container, and offers the
  session to the agent of the task's node. Every agent keeps a `Sessions`
  stream open with every manager, so any manager reaches any node without
  forwarding between managers and without a port on the node: nodes behind
  NAT work too. The agent answers an offer with `Attach` to that manager,
  which then relays frames both ways: input, input closed and terminal
  size from the user; stdout, stderr and the exit code back, or an error
  that ends the session. A user who goes away ends the agent's side, which
  drops the process's streams; the process itself may run on, as with
  Docker. Port-forward is one session per TCP connection, from the agent
  to the pod's address. A worker may attach only to its own node's
  sessions.
- **Output of finished tasks** (phase 3). Before it removes a pod, the
  agent saves each container's output, the last 1 MiB, under
  `<data-dir>/logs/<task uid>`, and keeps it until the task is no longer
  assigned to the node, which is when the task is deleted. `logs` on a
  task whose pod is gone reads the saved copy (following it ends at its
  end); on a Service or Job with no running task it picks the task that
  last ended on a node. A restarted container's earlier runs are not
  kept.
- **Metrics** (phase 3). With `--metrics-listen <addr>` the daemon serves
  Prometheus's text format at `/metrics` over plain HTTP, without
  authentication: the endpoint names every namespace's services and
  tasks, so it belongs on an admin network. Every manager reports the
  gRPC calls it answered, by service, method and the code they ended
  with, and a histogram of how long each method took to answer (until
  the answer starts: a stream's first message); a stream the client drops
  ends `Cancelled`, and calls to methods it does not serve count under
  `unknown`. Every manager reports its
  Raft state (leader, term, log and applied indexes, voters, and on the
  leader each follower's lag). Every manager in a cluster with a leader
  reports the cluster, from its own replica, so a scraper of any one
  manager sees it all whichever leads:
  objects by kind and namespace, tasks by state, restarts of tasks not
  ended, each such task's containers with its state, node and image as
  labels (`legion_task_info`, 1) and when its pod started
  (`legion_task_start_time_seconds`, as its node's runtime recorded it,
  kept across a daemon restart), services' replicas and ready tasks, nodes,
  each node's ZFS space used and available and each ZFS Volume's used and
  available bytes as its agent last reported them (the agents report to
  the leader; a follower follows the leader's usage and has what it last
  sent, a witness none) (`legion_node_zfs_*`,
  `legion_volume_{used,available}_bytes`), each sized Volume's size
  (`legion_volume_size_bytes`), and each quota's
  limits beside what the namespace uses of them. Each series of the
  cluster's then comes once per manager scraped: take it once (`max
  without (instance)`) before summing, as packaging/grafana's dashboard
  does. The agent reports each running
  container's usage from rctl on the container's own jail: CPU time and
  percent, resident and virtual memory, swap, processes, threads, open
  files and storage I/O (the infra jail, which counts its containers
  again, is left out). The kernel refreshes memory once a second, so a
  container started within the last second may show none. Without
  racct the usage is missing and `legion_agent_usage_unread` counts the
  containers concerned. The manager's metrics read the store through a
  slot emptied before the store shuts down, so a scraper holding a
  connection open never keeps the store open. An address not on the
  host when the daemon starts (`--metrics-listen 10.200.0.1:7472`, the
  pod network's gateway, before the bridge is up after a reboot) is
  bound once it is, every 5 s, rather than stopping the daemon: served
  there, only the node's pods and the host reach it.
- **CLI.** `legion init | status | apply -f | get | list | delete | watch`,
  with kubectl-style kind names (`service`, `services`, `svc`), `-n`, `-A`,
  `-l key=value` and `-o table|yaml|json`. `apply` reads multi-document YAML
  or JSON, or stdin with `-f -`.
- **`legion top`.** The cluster live in the terminal (ratatui), level
  with the console for what an operator does over SSH: `:` runs any
  `legion` command into the pane, and keys stand for the console's pages
  (CONSOLE.md, "`legion top` level with the console"). A header
  shows nodes and tasks by state, the managers, and for CPU and memory
  what all tasks use: a bar and a share of what the nodes hold, the
  amounts, and the last 20 minutes as a graph, with the peak: CPU, which
  moves, scaled to its peak (not below 2 % of the nodes', so idle noise
  stays flat); memory, which is held, against all the nodes hold, so a
  steady 11 % is a low band, not a full box (ZFS space on the graphs
  panel likewise; network to the busiest seen but not below 1 MiB/s, so
  a trickle stays a trickle, and with no share, its links' speeds being
  unknown). The
  graphs start with the hour the managers kept before the first poll;
  `w` shows 1 hour to 30 days of it instead, each point the highest of
  the samples it stands for.
  It shows one panel at a time, as ISPF does: it opens on a menu of the
  lists (with CPU, memory, ZFS and network graphed when the terminal is
  tall enough); Enter opens a list, a row's details, then a node's or
  workload's tasks, each over the one before, and F3 (or Esc) goes back
  to it, so a panel never moves or changes what it holds. A number goes
  to a list from any panel, 0 to the graphs (CPU, memory, ZFS and
  network as large as the screen). The first line is the action bar
  (F10 pulls down its menus, the Actions being the selected row's
  letters) and the panels opened; the second the command line (`:` or
  `=`: `=N`, `find`, `sort`, `range` and others of top's, else a `legion`
  command); the last the function keys of the panel shown. Space marks
  rows: a letter then acts on all of them, asked once. Colours are a
  24-bit theme, brought to 256 or 16 where the terminal says it shows no
  more (`COLORTERM`, `TERM`; `colors` on the command line sets it).
  Eight lists: nodes (state,
  availability, tasks, CPU and memory bars against capacity), workloads
  (services, Jobs, cron jobs), tasks (with the pod jail's id, which
  the agent reports while the pod runs, for `jls` and `jexec` on its
  node), storage (volumes, the tasks using
  them, migrations), network (routes, network policies), config
  (namespaces with their quotas, Secrets, Configs, role bindings) and
  the log of changes, and the long operations. An object's details show
  it field by field; `y` shows its YAML. A Secret's
  value is dropped as it arrives: only its size is kept. `/` filters the
  rows as typed. Keys act on the selected row, or the object whose
  details show, through the same calls as the CLI: drain (asked
  first), pause, activate or label a node; scale or roll back (asked) a
  service; suspend or resume a cron job; move a volume; delete anything
  (by typing its name; a task after a yes, as its owner starts another);
  follow logs on a panel of their own (PgUp and PgDn scroll it, F3
  closes it; colour codes and other control characters are dropped), or
  open a shell there: a terminal emulated in `top` (vt100) shows it,
  sized to the panel, and has every
  key, Ctrl-C too, until Ctrl-] gives them back (and again to return);
  logs and shells ask which container when a pod has several. It lists every kind, then follows one watch
  from the oldest listing's version, ignoring what is older than what it
  holds; a broken watch lists again. Usage comes from `Cluster.Usage`,
  which the leader answers from the heartbeats' reports (a follower
  forwards it), keeping the tasks of namespaces the caller may read. A
  user sees and may do what their role bindings let them; kinds they
  may not list say so. From jmon: the bars' colours, a full repaint
  every 5 s, a blank screen on leaving (the console has no alternate
  screen), `NO_COLOR`, and stopping once the terminal hangs up, which
  crossterm would otherwise read forever. `--once` prints the views as
  text and exits.
- **Versions.** A build speaks one protocol, the meaning of what managers
  and agents say to each other and of the commands in the managers' log,
  and works with peers back to an oldest one (`legion_api::protocol`).
  Two builds mix when each speaks at least the other's oldest, so an
  upgrade goes one protocol at a time, every node through it before the
  next; a peer that says nothing is from before the handshake (v0.1.15
  and earlier) and speaks protocol 1. It is checked where builds meet: a
  node's registration (in its status, recorded in its Node), a join
  (refused before anything is signed), and every Raft call and answer
  (the `legion-protocol` header). Refused, a caller is told which side
  to upgrade first; an agent goes on asking, and a manager upgraded too
  far takes no part, neither catching up nor voting, while the others
  go on. Once every manager has lately answered on a protocol, the
  leader records it as the floor (`legion-system`'s Config `protocol`),
  and only then may the log hold that protocol's commands (protocol 2:
  guarded writes). Protocol 3 is the agents': a task's spec may say it is
  paused, which an agent before would refuse to read, so the controller
  says so only to tasks on nodes whose agent speaks 3. The floor only rises: below it, a manager is refused
  its join, its Raft calls and its start. So an upgrade can't be undone
  once every manager has run the new build together.

### 3.9 Web console

Planned (CONSOLE.md, phase 0). A manager serves it with
`--console-listen <addr>`; nothing listens without the flag. It is a
client of the API like the CLI, and is in the manager only so that one
binary serves it.

- **Frontend.** A Svelte app, on Svelte's latest release, built with
  SvelteKit's static adapter as a single-page app in TypeScript. Its
  output is embedded in the binary at build time (`crates/legion-console`,
  `include_bytes!`), so Node is needed to build it, never to run it, and
  the port packages nothing new. A build without the assets (Node
  absent) serves a page saying so, and everything else is unchanged.
- **Gateway.** HTTPS on `--console-listen`, with the manager's own
  certificate unless `--console-cert`/`--console-key` name another (a
  browser trusts neither the cluster CA nor its server name). axum, on
  the hyper stack the manager already runs. JSON over HTTP for unary
  calls; server-sent events for the streams the console follows
  (`Watch`, alerts, events, operations, logs, and the `Cluster.Watch*`
  calls: usage, usage history, status, load balancers, connections and
  the CA, each sent again when it changes, woken by what changes it:
  Raft's view, a node's heartbeat, the store, and for connections, which
  pf does not announce, the nodes asked again every 10 s): each on an
  address of its own (status, history, load balancers, connections and
  the CA only on the tab's), and all of a tab's
  on its one stream (`GET /api/stream`, what it follows added and dropped
  by `POST /api/stream/ID`, its messages tagged), so a browser speaking
  HTTP/1.1, six connections to a site, is not held up. The manager
  closing ends every stream and connection, so no tab keeps it alive. A
  WebSocket for `Pods.Session` (exec), which takes input.
  The gateway translates; it decides nothing itself.
- **The user's own identity, on every call.** For each signed-in
  session the gateway holds a short-lived client certificate it issued
  for the user's identity (a new key, in memory only, never in the store
  or on disk; 1 h, renewed while the session lives), and calls the local
  manager's gRPC port over mutual TLS with it. So the API checks the
  console's calls exactly as the CLI's: RBAC, the RoleBinding revocation
  that ends sessions and watches within 5 s, forwarding to the leader,
  audit under the user's name. There is no in-process path that skips
  the TLS identity.
- **Sign-in.** `legion console login` (the user's CLI, with their
  certificate) asks the manager for a one-time code bound to their
  identity (`Cluster.ConsoleCode`: 60 s, one use) and prints the
  console's URL with it, as the manager reached says a browser reaches
  its console: single sign-on's `consoleUrl` when set, else the name on
  `--console-cert`, else the address `--console-listen` gives (the
  manager's advertised host when that is every address); `--url` or
  `LEGION_CONSOLE_URL` say otherwise. The code rides in the fragment, so
  the host named changes nothing about who may use it. The browser
  exchanges the code for a session.
  No private key ever leaves the user's machine, and the browser never
  holds one. Single sign-on (OIDC) comes later (CONSOLE.md phase 6),
  mapped onto the same identities.
- **Sessions.** Kept in the replicated store (`legion-system`, a kind no
  caller lists), so any manager's console takes the session; the
  browser holds only its id, in an `HttpOnly`, `Secure`,
  `SameSite=Strict` cookie. A session ends on sign-out, after 12 h idle,
  when the user's certificate would have expired, or when the user is
  revoked (their last RoleBinding gone). A session's certificate is
  never renewed past that.
- **Writes.** Each carries the session's CSRF token in a header; the
  gateway refuses requests from another origin. Destructive actions
  confirm in the page; the API decides and audits as for the CLI.
- **Out of the gateway.** Anything the API does not offer. A console page
  is a view of the API, so a feature reaches the API, then the CLI, then
  the console.

## 4. Feature set

### 4.1 From Swarm (kept)

- `legion init`, `legion join <token>`, join tokens that embed the CA digest.
- Automatic PKI: node certificates, rotation, optional manager autolock
  (built: §9).
- Raft managers embedded in the daemon; promote and demote nodes.
- Replicated and global services; replicated and global jobs.
- Rolling updates and rollback with Swarm's knobs (parallelism, delay, order
  `start-first`/`stop-first`, failure action, monitor window).
- Placement constraints and preferences; node labels; drain and pause.
- Secrets and configs.
- Service VIPs, DNS round-robin mode, routing mesh with ingress and host
  publishing modes.
- Compose v3 `stack deploy`.

### 4.2 From Kubernetes (adopted)

| Feature | Legion form | Phase |
|---------|-------------|-------|
| Pods | A task is a pod: one infra jail owning the VNET, one child jail per container. Sidecars are just more containers. | 1 |
| Init containers | Run in order to completion before main containers start. | 3 |
| Probes | Separate `startup`, `liveness`, `readiness`. Readiness controls load-balancer and DNS membership. Liveness failure restarts the container. | 1 (liveness, readiness), 3 (startup) |
| Requests and limits | Requests for scheduling, rctl limits for enforcement. | 2 |
| Taints and tolerations | `NoSchedule` and `NoExecute` effects. | 2 |
| Namespaces | Scope names, DNS, quotas, RBAC and default network isolation. | 3 |
| RBAC | Built-in roles `admin`, `edit`, `view`, bound per namespace to certificate identities. No custom roles at first. | 3 |
| Labels and selectors | On every object; used by constraints, policy and the CLI. | 1 |
| CronJobs | Cron schedule, concurrency policy, history limits. | 3 |
| Network policy | Ingress and egress rules by namespace, label and port; compiled to pf. | 3 |
| Disruption budgets | `maxUnavailable` on the service, honoured by drain and updates. | 3 |
| Stateful services | `mode: stateful`: stable names `<svc>-<n>`, per-ordinal ZFS volumes from claims, ordered rollout (3.3). Data moves between nodes with `zfs send/recv`, every send of blocks as the pool stores them (`zfs send -L -c -e`): compressed data goes compressed, so a stream is what the data takes on disk, not what it would take uncompressed (half, for a database at lz4's 2x). | 4 |
| Ingress | `Route` objects (host, path prefix, service, port) served by an HTTP proxy in every agent that enables it (5.8). | 4 |
| Autoscaling | CPU and memory targets read from rctl; no separate metrics server. Every 15 s an agent's heartbeat carries what each running task's app containers use together (rctl `pcpu` and `memoryuse`); the leader keeps the reports in memory for a minute, believing each only from the task's own node. Each pass, a service with `autoscale` wants `ceil(measured × use / target)` replicas over its ready tasks with a report, for the target asking most, between `min` and `max`, and keeps its count while use is within a tenth of every target; ready tasks without a report count as idle for growing and on target for shrinking. Passes are far more frequent than reports, so the count follows from the reports alone. It grows at once and shrinks only to the most recommended over the last `downDelay` (5 min); a new leader waits that long before shrinking. Admission needs a target, `1 ≤ min ≤ max ≤ 65536`, `replicas` (if set) between them, and every container requesting what a target measures; quotas count `max` tasks, so the service fits whatever it scales to. | 4 |
| `apply` / `diff` | Server-side apply with field ownership kept simple: last applier wins per object. | 1 |
| `logs`, `exec`, `port-forward` | Streamed through the manager to the agent, under RBAC (3.8). | 3 |

### 4.3 FreeBSD-specific

| Feature | Notes | Phase |
|---------|-------|-------|
| ZFS image and volume storage | Legion's image store (one dataset per layer, containers as clones, 6.1); one dataset per volume under `<pool>/legion/volumes/<ns>/<name>`. | 1, 5 |
| Snapshots before updates | A stateful service's `update.snapshot: true`: each task an update starts snapshots its claimed Volumes (`@legion-update-<generation>`, named in `status.update.snapshot`) before it runs, unless taken already, dropping older updates' snapshots; its old task has stopped by then, as stateful updates are stop-first. Each task the update's rollback starts, automatic or by `legion rollback` (even after the update completed, which discards what was written since), rolls its Volumes back to the snapshot and drops it, so a restart keeps its data. An ordinal the update never reached has no snapshot and keeps its data; so does a Volume migrated since, as migration sends no other snapshots. | 4 |
| Volume replicas | A ZFS Volume's `replica` (`{ node, everySeconds }`, also a stateful claim's) has the leader keep a copy on another node: the spec's, or the first ready, active node whose host has what Legion requires, never the node holding the data nor one still dropping an old copy. The holder snapshots the dataset (`@legion-replica-<ms>`) and sends all of it the first time, then every `everySeconds` (300 by default, 10 at least) what changed since the replica's last snapshot; the replica's node receives it unmounted (`zfs receive -s -F -u`) and keeps only the last snapshot, the holder the last sent, through sessions the migrator's transfers use (the replicator runs beside it on the leader). A base gone (a rollback took it) or data that moved since makes the next copy whole; a failed copy is retried with the migrator's backoff, saying why in `status.replica`. A copy cut short (the link dropped, a daemon restarted, the leader changed) is kept for what it took: `status.replica.partial` says which (written as each copy starts, so a leader that stops meanwhile leaves the next one to go on with it, not destroy it), and the next attempt, due or not, asks the replica's node for its resume token and has the holder send only the rest (`zfs send -t`), checking first that the token sends that Volume's snapshot; a new incremental gives up such a part (`zfs receive -A`), a whole copy destroys it. Nothing kept: the leader first asks both nodes for the snapshot's GUID (`SnapshotGuid`), and the same on both means the copy went in before the leader that sent it could write so down (the replica's node keeps only the newest snapshot, so sending it again from its base would find the base gone and destroy the replica for a whole copy), so it is recorded as done; otherwise (an agent from before) it starts again under the same snapshot, taken anew; a token the holder can no longer send, or three attempts in a row failing having moved under 16 MiB each (one refused because the receive the attempt before fed still holds the dataset, which it does for seconds after its sender is gone, does not count) (an old holder sends a new stream instead) start the copy again. Without this a copy longer than the time between restarts never finished (seen: 37 GB over a 1.6 MB/s link). A replica's node changing leaves its old copy among the leftovers, which the migrator drops. Removing the node holding the data (the operator's word that it stopped, as for lost Volumes) makes the Volume carry on from the replica's last copy on that node, its tasks with it, writes since that copy lost (`status.promoted` says from what and when), and a new replica is made; a node only down is waited for, as ever: nothing is handed over while it may still write, unless the replica has `failover: automatic`. Then the leader hands the Volume over on its own once the node is down and every task there using it is one that must not run twice (`onPartition: stop`, which admission requires of a claim asking for it), orphaned for its stop grace period and 5 s more, the wait after which its replacement may start: its agent, cut off, has stopped it by then. `status.promoted` says it was automatic; the old copy is among the leftovers, dropped once the node is back, which starts nothing again. A task that runs on when cut off, or one not yet orphaned, holds the Volume where it is; so does a replica of data that has moved since, or one on a node not ready and active. Not covered: a node whose daemon died with its pods running (pods outlive the daemon) looks the same as one cut off, and nothing stops those pods; the replica takes over and what they write after is dropped with the old copy (docs/PARTITIONS.md). Removing the replica's node drops it for another. Deleting the Volume leaves the replica's dataset, as it does the data. | 6 |
| Volume snapshot schedules | A ZFS Volume's `snapshots` (also a stateful claim's) is a list of `{ every, keep }`, at most 8, `every` at least `1m` and unique, `keep` 1 to 1000: hourly kept for a day and daily for a month is `[{every: 1h, keep: 24}, {every: 1d, keep: 30}]`. The leader's snapshotter (beside the replicator) has the node holding the data take `@legion-auto-<every>-<YYYYMMDDTHHMMSSZ>` once `every` has passed since the schedule's last (`status.snapshots`, so a new leader carries on where the old one was, rather than taking one at once), and prune that schedule's beyond `keep`, oldest first; nothing is taken while the data moves or the node is not ready, and a failure is said in the schedule's status and retried with the migrator's backoff. **Names.** `legion-` is Legion's: a user's snapshot may not start with it, and of Legion's own only the `legion-auto-` ones are listed, rolled back to or deleted by hand; a schedule prunes only its own prefix, so never a replica's or a backup's base, which keep theirs (`legion-replica-`, `legion-bk-`). **Rollback** (`zfs rollback -r`) destroys every later snapshot, scheduled ones and a replica's or backup's base among them: the CLI says so before it does, and the next replica copy or backup is whole. A snapshot can instead be **cloned** to a new Volume (`legion volume clone VOLUME@SNAPSHOT NAME`), on the same node, which rolls nothing back. **Space.** Snapshots hold what changed since, in the pool, inside the Volume's dataset, so they count against its `size` (ZFS's `quota` covers them) and the namespace's storage quota through it; `legion volume snapshots` shows what each holds. A schedule late by twice its `every` raises the `snapshot-late` alert. | 7 |
| Ready-to-deploy apps | The daemonless catalog (`catalog.daemonless.io/v1/daemonless`: FreeBSD OCI images on `ghcr.io/daemonless`, BSD-2-Clause) is read when asked, by the CLI (`legion app`) and the gateway (`/api/apps`, for the console's Apps page), never bundled. An app's manifest is a compose file with an `x-fjord` part typing its variables; `legion_api::app::render` fills them in (a storage variable's value a Volume of the stack, declared so, named after the variable when it has no default; a secret not given made up; an empty default left empty, the app's own; the variant the main image's tag) and the stack is deployed as `legion stack deploy` deploys one. Podman's FreeBSD jail annotations (`org.freebsd.jail.allow.raw_sockets`, `.sysvipc`, `.mlock`, `.chflags`) become `security.allow`, and a namespace a stack makes allows what its containers ask for (`Stack::namespace_spec`, for `stack deploy`, `app deploy` and the console's import alike). `network_mode: host` is not honoured: a pod has its own address. | 7 |
| Volume backups | A cluster-scoped `BackupTarget` says where backups go: `ssh: { host, port, user, dataset, keySecret: {namespace, name}, hostKey }`, a ZFS host reached over SSH with the key from a Secret (its `key`) and the host key pinned, `directory: { node, path }`, a directory on a node, as files in the format `legion volume backup` writes, or `s3: { endpoint, region, bucket, prefix, accessKeyId, secretKeySecret: {namespace, name}, virtualHosted }`, an S3-compatible bucket (AWS, MinIO, Garage, Ceph's RGW, R2, B2…), objects in that format, the secret access key from a Secret. A Volume's `backup: { target, every, keep }` has the leader's backup runner, beside the snapshotter, snapshot it (`@legion-bk-<target>-<stamp>`) and send what changed since the last snapshot the target holds (`zfs send -i`), whole the first time or once that base is gone, then prune the target to `keep`; the holder keeps only the newest `legion-bk-` snapshot, the next run's base. Over SSH the holder runs `zfs send | ssh … zfs receive -s -u <dataset>/<namespace>.<volume>`: a backup cut short is kept there for what came, its snapshot kept on the holder, and the next run first sends the rest from the target's resume token (`zfs send -t`, checked to be one of this target's snapshots of the Volume, still on the holder), then takes its own from it; one that cannot go on is given up there (`zfs receive -A`). To a directory, the stream is written as a file (an increment needs its chain, kept whole). To a bucket, the holder's agent writes it as `<prefix>/<namespace>.<volume>/<snapshot>.zfs`, whole for the same reason, itself (no tool on the host), signing each request with Signature Version 4: path-style (`endpoint/bucket/key`) unless `virtualHosted`, `region` `us-east-1` unless given. It goes up as a multipart upload, 16 MiB parts (64 MiB past the thousandth, 256 MiB past the four thousandth: about 1.7 TB under S3's 10,000), one held in memory at a time, so the object appears only once complete; a request that may be repeated is tried three times on a 5xx, a 429 or a dropped connection, a failed upload is aborted, and one left by an agent that stopped (this Volume's, under its prefix) is aborted at the next run. Not resumable: the stream starts again, as to a directory. Each run is an Activity (bytes, time, outcome), its last ones kept in `status.backup`; a run failing, or the newest backup older than twice `every`, raises `backup-late`. `legion volume backups VOLUME` lists what the target holds; `legion volume restore --from TARGET VOLUME@TIME --node NODE [--as NAME]` restores one to a node, through the checks a restore from a file has. | 7 |
| Volume backups | `legion volume backup VOLUME -o FILE` (edit on Volumes: the data is as much as exec gives) has the leader offer the Volume's node a session in which its agent snapshots the dataset under a name of its own (`@legion-backup-<time>`, so two at once and a migration's snapshots are left alone), sends all of it and destroys the snapshot, sent or not. The snapshot is the dataset at one instant while its tasks run: **crash-consistent**, as after a power cut, which the file's header says (`consistency`) and the CLI prints; an application whose files must agree recovers as from a crash (a database replays its log), and one that needs more quiesces itself first. The file is a header line (format, namespace, name, labels, spec, node, time) then the `zfs send` stream, mode 0600, written aside and renamed once whole. `legion volume restore FILE --node NODE [--name] [-n] [--replace]` streams it to the node, which refuses it if it has data of that name; once all of it is there and mounted the leader makes the Volume, with the backup's labels (a stateful service's ordinal finds its Volume by them) and the data on that node, so no task used it before. A Volume of that name is never overwritten: the restore is refused, or, made meanwhile, fails and leaves the data restored under its name; with `--replace`, one lost with its node (3.7) is restored into and kept, its tasks then starting on NODE. ZFS only: the other drivers' data is backed up where it is kept. A follower forwards both to the leader with the caller's name. | 6 |
| Stateful migration | Draining a node moves each wanted stateful ordinal's Volumes to a node its service may run on, the one with fewest of its tasks: the Service controller records a migration in the Volume's status (`copying`); the leader's migrator has the old node's agent snapshot and `zfs send` a full copy while the task runs, and the new node's `zfs receive -u` it, joining the two agents' sessions (3.8), so nodes need no port. Once `copied`, the drain stops the task; with nothing on a node using the Volume it is `finishing`: a second snapshot's increment goes, the Volume becomes the new node's (mounted) and the old node drops its copy. The new node keeps the migration's two snapshots, so a last part sent again (the manager failed to take the first in) rolls back to the full copy and is taken on; the Volume's first use there drops them. A node holding only the full copy's snapshot keeps it: that move is under way. The slot's next task waits (`volume moving`) and then runs there. A migration whose new node goes away (down, removed, no longer active, or no place for the service; a node only suspect, a few heartbeats late, keeps it, as dropping it would send the full copy again elsewhere: the lab found a short stall do just that), or whose old node stops draining before the last part, is dropped and started again if still needed, the drain waiting for the Volume meanwhile (`waiting`), so it never completes with data left on the node (found as a target node went silent under load as the last part was due); a failed attempt is noted in it (with the attempt's number and when the next starts) and retried after 5 s, then twice as long after each failure in a row up to 5 minutes, so a node out of space isn't sent the full copy every few seconds; the wait starts over once an attempt succeeds or the migration changes. A stale copy on the receiving node is replaced. Cut short at any stage, a move loses nothing (Phase 6, item 3): the full copy cut short is kept on the new node for what came (`zfs receive -s`), and the next attempt asks that node for its resume token and has the old node send only the rest (`zfs send -t`) of the move's full snapshot, which it keeps; with no token, a full snapshot the same on both nodes (its GUID) is a full copy that went in before the leader could write so down, not sent again; a token it cannot send (that snapshot taken again since) starts the full copy again at once, the part destroyed, as do three attempts in a row that went on and moved under 16 MiB each (one refused while the receive before it still holds the dataset not counting) (an old node from before resuming sends a new stream, which is refused); a part kept on a node the move no longer goes to is among the leftovers, dropped; the data stays whole on the old node, its task running on until the full copy is in; a last part cut short is sent again onto the full copy; an old node cut off once its task stopped holds the only copy of the latest data, so the move waits for it and the task starts nowhere else, not even where the full copy is; a new node gone silent is dropped and the Volume goes elsewhere, sent again in full from the old node. A full disk for the full copy costs nothing but time, the task running on; for the last part the task has stopped and waits, down, until there is room or the full node is drained, which sends the Volume elsewhere: the drain status says why (`out of space`, or `space quota exceeded` for a quota). A Volume's `spec.node` (`legion volume move VOLUME NODE`) asks for its data on a node: unset, the first task to use the Volume chooses; set before then, that task goes there; set to another node than the data's, a migration to it starts once the node is ready and active, and the tasks using the Volume on the old node stop once it is copied, as off a draining node, their next ones waiting until it has moved (`volume moving` holds new placements throughout a migration). A drain still moves a Volume asked to be on the draining node; the data returns once the node is active again. A migration lasts while a drain or the Volume's `node` calls for it. | 4 |
| CARP manager VIP | Optional floating address for the API: `legion daemon --vip ADDR --vip-interface IF --vip-password-file F [--vip-vhid N]` on managers sharing a link puts ADDR on IF as a CARP virtual host (`/32`, loading `carp`). Any manager answers the API, so the address need only be on a running one: the leader advertises skew 0 and forces itself master when it is not, followers advertise 100 and keep the address only until a better advertiser takes it, so it never goes without a holder (a follower holds it while a manager without `--vip` leads). Set again every 5 s and on every leadership change; released on shutdown, so a clean stop hands it on at once and a crash after CARP's timeout (3 s). The API listens on `0.0.0.0` to answer on it; certificates name the fixed server name, so no change is needed for clients using it. | 4 |
| Security profiles | Per-service jail parameters (e.g. `allow.raw_sockets`, securelevel, enforce_statfs), with optional MAC policy. | 3 |
| Linux images | Via `linux64` on nodes started with `--linux`, which placement selects with `node.platform.linux == true` (6.6). | 5 |
| IPv6 dual-stack | Every pod, VIP and node address has an IPv6 twin in a ULA range, with routes, WireGuard peers, pf rules and tables, DNS AAAA and policy for both families (5.7). | 5 |
| Volume drivers | `driver: nfs`, `iscsi` (UFS on a LUN, one node at a time) or `plugin` (an executable on the node), beside ZFS (6.7). | 5 |
| bhyve tasks | A container with `vm: { cpus, memory, boot }` is a bhyve virtual machine, its pod's only container, on the pod's network through a tap (6.8). | 5 (spike), P3 |

---

## 5. Networking

### 5.1 Model: routed, not overlaid

Legion uses a **flat routed pod network**, not a VXLAN layer-2 overlay. Every
task gets one IP from the cluster pod CIDR. Every node owns a slice of it. Nodes
route to each other over WireGuard. Network separation (compose networks,
namespaces, policy) is enforced by pf, not by separate layer-2 segments.

Reasons:

- FreeBSD's `if_vxlan` is built around one remote or a multicast group. A
  full unicast mesh would need one VXLAN interface per peer per network, plus
  split-horizon handling in the bridge. That is fragile and grows as nodes × networks.
- WireGuard is in the kernel, encrypts everything, and its per-peer allowed IPs
  give us routing for free.
- One IP per task makes DNS, load balancing, policy and debugging much simpler.

Trade-off: no multicast or broadcast between containers across nodes, and
networks cannot have overlapping CIDRs. Both are acceptable for the target
workloads.

### 5.2 Addressing

| Range | Default | IPv6 (5.7) | Purpose |
|-------|---------|------------|---------|
| Underlay | `100.64.0.0/16` | `fd00:100:64::/96` | One `wg0` address per node |
| Pod CIDR | `10.200.0.0/16` | `fd00:10:200::/48` | One `/24` (`/64`) per node, one IP per task |
| Service CIDR | `10.201.0.0/16` | `fd00:10:201::/96` | One VIP per service |

All three are set at `legion init` and are fixed for the life of the cluster.
`init` checks that they do not overlap networks already on the hosts (Podman's
default `10.88.0.0/16`, on a host that also runs Podman, for example).

### 5.3 Per-node layout

```
            pod infra jail                   host
      ┌──────────────────┐     ┌───────────────────────────────────────────┐
      │ epairNb          │     │ epairNa ─┐                                │
      │ 10.200.3.17/24   │◄───►│          ├── legion0 bridge 10.200.3.1/24 │
      │ mtu 1420         │     │ epairMa ─┘    (DNS on :53)                │
      │ gw 10.200.3.1    │     │                                           │
      │  └ container jails     │ wg0 100.64.0.3  mtu 1420                  │
      │    (children, share    │   peer node2: allowed 100.64.0.2/32,      │
      │     this VNET)   │     │               10.200.2.0/24               │
      └──────────────────┘     │ route 10.200.2.0/24 -> wg0, ...           │
                               │ pf: legion/svc, legion/ingress,           │
                               │     legion/policy anchors                 │
                               └───────────────────────────────────────────┘
```

- The agent creates `legion0` and assigns the node's gateway address.
- Per task: create an epair, add the `a` end to `legion0`, move the `b` end into
  the pod's infra jail (`ifconfig epairNb vnet <infra>`), set address, MTU,
  default route and `resolv.conf`. When the infra jail is destroyed, the `b` end
  returns to the host and the agent destroys the pair.
- **MTU**: pod interfaces get the `wg0` MTU (1420). Path-MTU discovery does
  work over WireGuard (S3), but Legion should not rely on it; pf also clamps
  MSS (`scrub ... max-mss`) for traffic that leaves via `wg0`.
- The dispatcher sends each agent the full peer list (public key, endpoint,
  pod subnet). The agent converges `wg0` peers to it incrementally with
  `wg set`; S6 showed 100 peers added and removed in under a second with no
  loss on existing peers.
- **Built** (`legion-net`, phase 1): a node is given the lowest free /24 of
  the pod CIDR when it first registers, kept in `Node.status.podCidr` and
  reserved under its name (`Config/legion-system/node-subnets`). A deleted
  node keeps its reservation, so it has the same /24 back if it rejoins,
  until the 256 are all taken: then a new node takes the lowest one whose
  Node is gone. A new Node is written before its reservation, so a
  reservation without a Node is never one being made. The
  agent allocates pod addresses from it (the lowest free one, recorded in
  `Task.status.ip`, kept across agent restarts), and renames each pod's host
  end `lp<last 12 hex digits of the task uid>`, which finds it again after a
  restart. Teardown destroys the host end first, which removes the pair
  even while the other end is still in the jail.
- **Host ends carry the bridge's Ethernet address** (found by the bhyve
  spike, 6.8). The bridge hands a broadcast up twice, on itself and on
  the member it came in on, and ARP answers each with the address of the
  interface it heard on; whichever answer came last was the pod's entry
  for its gateway. With the member's, the pod's frames for the host were
  taken in on the member, where the VIPs' `rdr` rules, which are on
  `legion0`, never matched, and the pod's VIPs failed until the host's
  next ARP request to it put the bridge's address back. With one address
  for both, the bridge claims the frames as its own. Neighbor discovery
  answers on the bridge only, so IPv6 never had this.
- **Built** (phase 2): the mesh. Each node makes a WireGuard key on first
  start (a worker's in `<data-dir>/wireguard.key`, a manager's in
  `<data-dir>/pki` with its other private keys, so that autolock seals
  it; both mode 0600) and registers its public
  key and endpoint (its advertised address, port 51820) in
  `Node.status.wireguard`. Its `wg0` address is derived from its pod
  subnet (`10.200.<n>.0/24` has `100.64.<n>.1/16`), so nothing more is
  allocated. One static route sends the whole pod CIDR into `wg0`; the
  node's own /24 on `legion0` is a longer match, and WireGuard picks the
  peer by allowed IPs (the peer's /24 and underlay /32), so routes never
  change as nodes come and go. Peers have a 25-second keepalive; a node
  without an endpoint is reached once it has reached the other side. The
  agent applies the peer list only once it has one, so a restarting agent
  does not cut traffic. Down nodes stay peers until their Node is removed.
- **Reachability**: managers must reach each other's advertised addresses
  (Raft, both ways), every agent must reach a manager, and nodes must reach
  each other's WireGuard endpoints, except that a worker behind NAT may
  be reached through its own keepalives. The endpoint it advertises (an
  address of its own network) is set on a peer only when the peer is new
  or advertises another; otherwise the endpoint WireGuard learned from
  its packets, its NAT's, stands, also across agent restarts. So nodes
  with public addresses reach it within one keepalive of its joining.
  Two nodes behind NATs that let no handshake in (a NAT mapping each
  destination apart) never reach each other directly: started with
  `--mesh-nat`, they reach each other through a relay, a node started
  with `--mesh-relay` that every node reaches (a manager with a public
  address, say). Each puts the other's addresses on its peer for the
  relay, the relay with the lowest subnet when there are several, so all
  pick the same; the relay forwards between its peers, as WireGuard picks
  the peer for each packet by its addresses (`nodes_behind_nat_reach_each_other_through_a_relay`
  shows two such nodes meet only through it). A manager behind NAT still
  does not serve Raft; it joins through a site tunnel or VPN and
  advertises its address there, as the phase 2 exit test does for a
  remote server. A FreeBSD virtual machine on a desktop
  (QEMU, UTM or VirtualBox on macOS, say) is such a worker: on a bridged
  network it sits on the LAN beside the other local nodes and reaches them
  directly; on the hypervisor's default user-mode NAT it sits behind a
  second NAT and reaches the LAN's nodes only through it. It is not a
  manager, being behind NAT and away whenever the host sleeps.
- **Bridge sysctls**: `net.link.bridge.pfil_*` are per-VNET, and Legion runs
  in the host VNET, so they apply to every bridge on the host, other
  container runtimes' included. Load balancing needs none of them (the hairpin NAT rule in 5.4
  works either way), but network policy (5.6) does: FreeBSD 15 defaults
  `pfil_member` to 0, so pf never sees traffic bridged between pods, and
  without `pfil_local_phys` a pod's frames for the host are filtered only
  on the bridge, after a VIP's `rdr pass` has translated them. The agent
  sets both to 1 at start (decided with the user, phase 3). Other bridges'
  members are then filtered too, which a pass-by-default main ruleset does
  not notice; Legion nodes are expected to be dedicated.

### 5.4 Services and load balancing

pf does the load balancing, programmed by the agent on **every** node. All of
this was verified in a 3-node lab (S3).

- **Legion's anchors, not the main ruleset.** The host's pf.conf belongs to
  the operator (and to Podman's CNI, on a host that runs other containers);
  Legion loads only the anchors under `legion/` that pf.conf calls with
  `nat-anchor`, `rdr-anchor` and `anchor "legion/*"`. Translation rules use
  `pass`, so they create states whatever the host's filter policy, and
  killing a dead backend's states makes the client's next packet fail fast.
  (A default-block policy for pod traffic belongs with network policy,
  §5.6.) The filter anchor only refuses and lets through what policy
  names; the host's ruleset must pass the rest keeping floating state (a
  final `pass all`): open pods' traffic from other nodes, and the replies
  of egress-limited pods to it, pass on those states. A default-block or
  `if-bound` host ruleset is not supported (checked by the mesh live test
  with egress limits, 2026-11-03).
- **Putting pf.conf right** (`legion doctor --fix pf`, 2026-11-22): the file
  stays the operator's, so only the hook lines are added, never a policy:
  translation hooks just before the first filter rule (pf wants
  translation first), the filter hook at the end, each block marked with a
  comment; an empty file gets a dedicated node's ruleset (hooks, loopback
  without state, `pass all`). pf checks the new file (`pfctl -nf -`)
  before it is written, the old one is kept as `pf.conf.legion-<time>`,
  then pf is loaded, `pf_enable=YES` set and the rules loaded. A file
  another tool writes (Sylve's says so at its top) is refused with the
  lines to add in that tool's place; a default-block ruleset is changed
  with a warning that it is unsupported, not opened up. It asks first,
  shows the way back, and changes nothing when run again. Each agent sends
  the same plan with its diagnosis, so the console shows it for review
  (Diagnostics) before anyone runs it on the node; the console never makes
  the change itself, which stays a root action on the host
  (`legion_sys::pffix`).
- One pf table per service holding its **ready** endpoints, cluster-wide.
- East-west traffic (task to VIP):
  `rdr on legion0 proto tcp to <VIP> port 80 tag LSVC -> <svc_web> port 8080 round-robin`.
  Replies come back through the same node, so pf's floating states translate
  them back. Round-robin distributes evenly across local and remote backends.
- **Same-node hairpin**: when the chosen backend is on the same bridge as the
  client, the reply bypasses the host's IP layer. Legion always installs
  `nat on legion0 from <podnet_local> to <podnet_local> tagged LSVC -> (legion0)`.
  (Without it, the hairpin case times out unless `pfil_bridge=1`.)
- **Routing mesh** (`publish: ingress`): `rdr on $ext_if` from the published
  port to the service table, plus `nat on wg0 from ! <podcidr> to <podcidr> -> (wg0)`
  so replies from remote backends return through the ingress node (built:
  one rule for every service, since pod traffic is never matched). Without
  that NAT rule, every remote backend times out. As in Swarm, the backend sees
  the ingress node's `wg0` address, not the client's. `publish: host` keeps the
  client address and forwards only to local tasks.
- **Readiness changes only update the table.** Existing connections keep their
  state and finish (soft drain, verified: a live stream completed after its
  backend was removed from the table).
- **Draining a stopping task.** A task told to stop leaves the endpoints at
  once, but every other node learns it through its own stream and then
  reloads its table, a few hundred milliseconds later across a WAN; until
  then it still sends the task new connections. The task's agent therefore
  keeps a ready Service task running for a drain (2 s) before stopping it,
  as Kubernetes users do with a preStop sleep. Found as the odd request
  timing out during the phase 2 exit test's rolling update. Job tasks and
  tasks never ready stop at once.
- **An agent restarting** leaves the anchor as the agent before it loaded
  it until the manager has sent the endpoints: loaded against none, it
  would drop every VIP and published port while the pods behind them run
  on. Found by the upgrade drill: a request to a published port arriving
  as its node's daemon came back timed out. Likewise the bridge's and
  `wg0`'s addresses are not set again when already there: `ifconfig … inet`
  replaces an address even with itself, and the routes through the
  interface (the mesh's to other nodes' pods) go with it for that moment.
  A connection whose first packet fell in it kept the path pf chose then,
  out the default route without the mesh's NAT, and timed out.
- **Dead backends**: the agent lists states and kills those whose translation
  targets the dead backend, by state key or ID (`pfctl -k key -k '<key>'`, or
  `pfctl_kill_states` via `libpfctl`). Killing by address does not work for
  this: `pfctl -k 0/0 -k <backend>` matches nothing because the inbound state
  is keyed by the VIP.
- **Load balancer addresses** (`endpoint.loadBalancer: { address, vhid }`,
  for an outside load balancer or clients to reach a service at one
  address on the nodes' own network, as MetalLB's layer 2 mode does): the
  dispatcher ranks the ready, active nodes for each such service by a hash
  of the service and the node (rendezvous hashing, so a node coming or
  going moves only the addresses it held), and every agent puts the
  address on its egress interface as CARP virtual host `vhid`, its skew
  from its rank, so the first is master and the others take over within
  seconds of its going (the kernel's CARP, as the managers' `--vip`). The
  password is the service's own. Every node has the address's ports in
  its rules (`rdr` to the service's table, as a published port), so only
  where it is held does traffic arrive. A node drained, paused, suspect or
  down drops out of the ranking and gives the address up. The `vhid` must
  be unique on the network: not the managers', nor another service's.
  Which node holds it is CARP's to say, so each agent reads the CARP state
  of the addresses it took up every 5 s and its heartbeats carry them;
  the leader keeps the latest, and `Cluster.LoadBalancers` (`legion lb`,
  the console's Network page) gives each address's nodes by skew with the
  state each reported, a report older than 30 s counting as none.
- `endpoint: dnsrr` skips the VIP: DNS returns task IPs directly.
- Host processes cannot reach VIPs or published ports via the host's own address,
  nor a load balancer address on the node holding it (pf `rdr` does not
  apply to locally generated traffic). They use DNS round-robin names
  instead.

### 5.5 DNS

The node resolver answers:

| Name | Answer |
|------|--------|
| `<svc>` (same namespace) / `<svc>.<ns>` | VIP, or ready task IPs for dnsrr |
| `<svc>-<n>.<svc>.<ns>` | Stateful replica `n` |
| `tasks.<svc>.<ns>` | All ready task IPs |
| anything else | Forwarded to the host's resolvers |

Data comes from the endpoints stream, so answers are local and fast.

Built (phase 1): names live under `legion.` (`web.shop.legion`); pods get
`search <ns>.legion legion` and `ndots:2`, so `web` and `web.shop` work as
well. Cluster answers carry a 5-second TTL and the authoritative flag;
unknown names under `legion.` are NXDOMAIN and never leave the node.
AAAA queries get the IPv6 twins of the same addresses (5.7).
Answers too large for UDP set the truncation flag and the client retries
over TCP.

The resolver is a process of its own (`legion node-resolver`), as pods
outlive the daemon through their shims: it answers from a zone file in the
run directory (`resolver/zone.json`) that the agent rewrites as endpoints
change, so pods' lookups go on while the daemon restarts or is upgraded,
from the last zone written. The agent starts one if none of its build
serves the gateway; one of another build is replaced: the new one binds
the address beside it (`SO_REUSEPORT_LB`), says so in the pid file, and
the agent stops the old one. A resolver stops by itself once its zone file
is gone or its address is on no interface, so removing the node's files or
its bridge takes it along. Through v0.1.14 the resolver ran in the daemon:
upgrading a node from it loses that node's pods' lookups until the new
daemon has registered, about five seconds (measured on the lab).

### 5.6 Network policy

- Compose networks and namespaces become pf tables of member IPs.
- Default: a task can reach tasks in the same namespace and the node DNS; the
  namespace can be marked open or locked down.
- `NetworkPolicy` objects add allow rules by namespace, labels and ports, for
  ingress and egress.
- Rules are enforced on the **destination** node. With `pfil_member=1`
  (5.3), pf sees traffic between tasks on one node on the task's own
  epair (`out on lpX`, toward the jail). It does not see there what the
  host itself sends onto the bridge, which includes everything routed in
  from other nodes, so traffic from other nodes' tasks is checked where it
  arrives, `in on wg0`, against the same tables. A misbehaving node cannot
  bypass rules enforced on another.
- Each policy compiles to rules in the `legion/policy` anchor that reference
  tables. Membership changes update tables only; rules are reloaded only when
  policies change.
- **Built** (phase 3; `legion_api::policy`, `legion-agent::policing`,
  `legion-net::policy`): `Namespace.spec.isolation` is `namespace` (the
  default), `open` or `locked` (not even the namespace's own tasks).
  `NetworkPolicy` selects services of its namespace by labels
  (`services`) and lists `ingress` rules: `from` peers (namespace,
  default its own; service labels, default all; none listed: every task)
  and `ports` (the tasks' ports, default all). The dispatcher streams the
  non-default isolations and every policy to the agents (`Policies`), and
  the endpoints now carry each service's labels, and each Job's running
  tasks (no VIP, ports or labels: its namespace's tasks, for isolation and
  peers naming no labels; no names, balanced to by nothing). On each pod's host end
  the agent allows in: the nodes (this gateway and the mesh range: probes,
  other hosts, published ports reached through another node), traffic a
  published port's or VIP's `rdr` translated here (`tagged LSVC`), and a
  table per allowed peer set, on its ports; and drops the rest. A pod may
  send only from its own addresses (5.7); what it starts is kept as
  `if-bound` state, so replies pass its own guard (a floating state would
  match the same packet again on the bridge before the VIP's translation).
  On the mesh, connections from other nodes' tasks are let in from the
  same tables and the rest from the pod range dropped; what a pod starts
  toward other nodes is kept as (floating) state on `wg0` too, so the
  replies are not taken for new connections. Found by the phase 3 exit
  test: the guards on the host ends had never been evaluated for traffic
  from other nodes, so a task reached any other namespace's tasks there.
  VIP traffic to a task on the same node is NATed to the gateway by the
  hairpin rule, losing its source, so VIPs are checked at the client pod
  instead (`in on lpX`, still to the VIP; this is what needs
  `pfil_local_phys`): each pod may reach the VIP ports whose tasks would
  let it in.
- **Built** (hardening): egress. A policy's `egress`, when given, limits
  what the tasks it selects send to what one of the egress rules of the
  policies selecting them allows (`to`: tasks by namespace and service
  labels, or an IPv4 `cidr`; empty, anywhere; `ports`: the destination's,
  a task's rather than a VIP's), and DNS to the node's resolver; `egress:
  []` allows nothing more. A policy without it limits nothing. Pods may
  use a VIP's port only if their egress allows its service too. The
  guard's catch-all pass for what the pod sends becomes DNS, the allowed
  tables and networks (networks for IPv4 only, as pods reach the outside
  over IPv4), and a block. What the host sends such a pod (probes,
  hairpin-NATed VIP traffic, published ports) passes its host end unseen
  and so leaves no state there for the pod's replies, which the catch-all
  used to pass: it is now passed out on `legion0` keeping a floating
  state. Agents from before egress cannot read a policy that has it
  (unknown field).
- **Built** (hardening): a new pod is guarded before anything in it runs.
  Its worker hands the pod (host end, address, namespace, service) to the
  policy pass as soon as its network is up, since the assignments learn
  the address only after the agent reports it, and holds the init and app
  containers back until a pass has loaded the guard at that address
  (`starting`, "loading the pod's network policy"). A pod not guarded
  within a minute fails (pf refusing the rules, or the policies never
  arriving), so a node whose pf cannot take the policy runs no new pods
  rather than unguarded ones. Pods adopted after an agent restart are
  handed over too but not held: their guards are still loaded.
- **Built** (seeing it): the connections policy let through
  (`Cluster.Connections`, `legion connections`, the console's Topology).
  pf keeps a state for each connection it passes, on each interface it
  crosses (bridge members are filtered: `pfil_member`), so the host's
  states hold every connection of its pods, theirs among themselves too.
  Asked, each ready node's agent reads them (`pfctl -ss`) and keeps those
  with a pod's address at an end, IPv6 twins written as their IPv4
  addresses: per connection, its client before NAT, its client after NAT
  where the host changed it, its server after any redirect, and where the
  client sent it before that. The leader joins what the nodes said: a
  connection NATed onto the mesh by one node (a published port answered on
  another) is seen by the next with the first node's underlay address as
  its client, which the first node's client after NAT matches, so it
  counts once, as from its first client. Ends are named from the tasks'
  and nodes' addresses; an address of Legion's that no task or node has is
  not counted. States last as long as pf keeps them, so a connection
  counts while open and about 90 s after (TCP's TIME_WAIT); one opened and
  closed between two asks is still seen. Nothing is sampled continuously:
  each ask costs each node one `pfctl -ss`.

### 5.7 IPv6

**Built** (phase 5): the pod network is dual-stack, with nothing
allocated for IPv6. Every address Legion gives out is IPv4, and each has
an IPv6 twin in a ULA range (`legion_net::v6`): the last two octets
become the low groups, written as hex digits the way the ranges' first
two read.

| IPv4 | IPv6 |
|------|------|
| pod `10.200.n.h` | `fd00:10:200:n::h` (the node's `/64`) |
| VIP `10.201.a.b` | `fd00:10:201::a:b` |
| node `100.64.n.1` | `fd00:100:64::n:1` |

So pod `10.200.3.17` is also `fd00:10:200:3::11`. Nodes, the API, Task
status and the endpoints stream stay IPv4; each node derives the rest.

- **Node**: `legion0` also has the node's `fd00:10:200:n::1/64`, `wg0`
  its underlay twin, and one more static route sends `fd00:10:200::/48`
  into `wg0`. Each peer's allowed IPs add its `/64` and underlay `/128`.
  The agent enables `net.inet6.ip6.forwarding`.
- **Pod**: the twin on its epair and an IPv6 default route to the
  gateway. Duplicate address detection is off (`no_dad`), so the address
  is usable at once (a container that binds it at start would fail on
  a tentative one), and `-ifdisabled` undoes what rc.conf's default
  `ipv6_activate_all_interfaces=NO` may have done. Containers share the
  pod's stack, as for IPv4.
- **Services** (5.4): every rule has an `inet6` twin, the VIP's and the
  published ports'. A service's table holds the tasks' addresses of both
  families, and pf's round-robin takes those of the packet's. The
  hairpin and mesh NAT translate to explicit addresses (the gateway's and
  the node's underlay twin), as `(interface)` would include link-local
  ones. A published port is reached over IPv6 where the node has an IPv6
  address. Gone backends' states are killed for both families.
- **DNS** (5.5): AAAA answers carry the twins of the A answers.
- **Policy** (5.6): each guard's rules are repeated for `inet6` with the
  twins, and the tables hold both families. Neighbor solicitations and
  advertisements pass on the host ends: IPv6 does over ICMPv6 what ARP
  does below pf.
- **Not yet**: pods reach the outside over IPv4 only (no NAT66 to the
  egress interface). Applications pick IPv4 for outside names anyway,
  as a ULA source ranks below IPv4 (RFC 6724), given the address
  selection policies: a new VNET has none, so each pod gets the host's
  IPv4-preferring table (`ip6addrctl -j`) with its address. Without it
  a pod tried an outside name's IPv6 address first and waited for it to
  time out. An IPv6-only cluster and configurable ranges are not
  planned.

Tested on FreeBSD 15.1, in jails: the system layer's IPv6 addresses,
routes, tables and states; pods on one bridge over IPv6, through a VIP
twin with the hairpin NAT; policy over IPv6 (refused, allowed, a VIP
twin, a spoofed source); and three nodes over WireGuard (pod to pod,
node to node, a VIP twin with tasks on two nodes, a published port
reached from outside over IPv6 through a node with no task).

### 5.8 Ingress

HTTP routing by host and path. Earlier drafts planned a system global
service running haproxy from rendered routes; the agent proxies itself
instead, with the hyper it already has, so no image has to reach every
node and routes change without reloads.

- **`Route`** (namespaced): `host` (lower case; `*.example.org` takes any
  one label in front), `path` (a prefix of whole segments, `/` by
  default; `/shop` takes `/shop/cart`, not `/shopping`), and either a
  single backend (`service` of the route's namespace, with optional `port`
  when it has more than one TCP port) or weighted `backends: [{ service,
  port, weight }]` (up to 16 distinct `(service, port)` entries, weights
  `0..=10000`, default `1`, sum `> 0`; `0` keeps a standby/canary backend
  out of weighted traffic), plus optional `matches: [{ headers, cookies,
  service, port }]` (up to 32 targeted canary rules evaluated in order
  before weighted backends, AND across each rule's headers and cookies),
  `protocol` (`http1` by default, or `h2c` with alias `grpc` for HTTP/2
  in the clear to backends; omitted from JSON when default so older
  agents still decode it), `retries` (0 to 5), path rewriting
  (`stripPrefix: bool` or `rewritePath`, mutually exclusive), response
  header edits (`headers: { responseSet, responseRemove }`, rejecting
  framing/hop-by-hop headers), `cors: { allowOrigins, allowMethods,
  allowHeaders, exposeHeaders, allowCredentials, maxAgeSeconds }` (no
  `allowCredentials: true` with `*`), and per-node token-bucket
  `rateLimit: { requestsPerSecond, burst, by: clientIp | route }`.
  Weighted split state lives solely on `Route` (decoupled from `Service`
  rolling updates so canary/blue-green workflows shift traffic across
  Services declaratively and GitOps-cleanly).
- **Protocol 6 gating**: all traffic-control fields (`backends`,
  `matches`, `stripPrefix`, `rewritePath`, `headers`, `cors`,
  `rateLimit`) are omitted from JSON when unset, keeping single-service
  routes wire-compatible with older agents. In `Dispatcher::routes`,
  routes using protocol-6 fields are omitted from the stream to any node
  speaking protocol `< 6`, so older agents with `deny_unknown_fields`
  keep serving existing routes cleanly during a rolling upgrade.
- **Traffic controls in the proxy**: after ACME HTTP-01 challenge
  lookup and route matching, the proxy enforces `rateLimit` (token bucket
  keyed by direct peer IP or whole route, bounded in memory with stale
  eviction; exceeded requests get `429 Too Many Requests` with
  `Retry-After`), handles allowed CORS preflights (`OPTIONS` with
  `Origin` and `Access-Control-Request-Method` → `204 No Content`),
  selects the backend by first matching `matches` rule or GCD-reduced
  smooth weighted round-robin across positive-weight `backends`, rewrites
  the request path (`stripPrefix` or `rewritePath`, preserving query
  strings across HTTP/1.1, `h2c`, and WebSocket upgrades), and applies
  `headers.responseRemove`, `headers.responseSet`, and CORS response
  headers before returning the response.
- **Every node that enables it** (`legion daemon --ingress-listen
  0.0.0.0:80`) runs the proxy. The dispatcher streams every route to the
  agents (`Routes`), beside the endpoints they already follow. A request
  goes to the route matching its `Host` (port dropped, case ignored) with
  the longest path, an exact host before a wildcard; then to the next of
  the service's ready tasks in turn, at the task's address and target
  port, which the node reaches directly (nodes may reach every pod, 5.6).
  So, unlike the routing mesh, there is no NAT: the backend sees the
  node, and the client in `X-Forwarded-For` (with `X-Forwarded-Host` and
  `-Proto`). Clients speak HTTP/1.1 or HTTP/2 (over TLS by ALPN, in the
  clear by its preface). Backends get HTTP/1.1 by default or HTTP/2 in
  the clear (`protocol: h2c` / `grpc`, preserving `TE: trailers` and
  HTTP/2 trailers such as `grpc-status` and `grpc-message`), over pooled
  connections (idle for up to a minute). HTTP/1.1 upgrades such as
  WebSocket pass through, and the server advertises RFC 8441 Extended
  CONNECT (`SETTINGS_ENABLE_CONNECT_PROTOCOL`) for WebSocket over HTTP/2:
  against an `http1` backend the proxy translates `:protocol = websocket`
  to an HTTP/1.1 `Upgrade: websocket` handshake (`101` -> HTTP/2 `200`),
  and against an `h2c` backend it forwards Extended CONNECT directly. On a
  pre-header connect or reset failure, the proxy retries another ready
  task: when `retries` is unset, safe empty-body `GET`/`HEAD`/`OPTIONS`
  requests get one retry; `retries: 0` disables retries; `1..=5` also
  retries `PUT`/`DELETE` with bodies up to 64 KiB; `POST`, upgrades and
  received HTTP responses are never retried. No route: 404; no ready
  task: 503; a task that does not answer: 502 (504 after 5 s).
- **HTTPS** (`--ingress-tls-listen 0.0.0.0:443`): a route with `tls: {
  secret }` names a Secret of its namespace holding the certificate chain
  and its private key in PEM. Nodes read such a Secret through the
  dispatcher, which allows a Secret that a route names as well as those
  a node's tasks use, but a route's only if it holds a certificate and a
  key, so a route cannot hand nodes another Secret. While no node is
  labelled `legion.ingress=true`, every node may read them, as any may
  serve the route; once one is, only labelled nodes may, so a worker
  that serves no HTTPS cannot read the keys (`legion node label NODE
  legion.ingress=true` on each node serving HTTPS). The proxy chooses the
  certificate by SNI, an exact host before a `*.` one, and reads the
  Secrets again when routes change and every minute, so a renewed
  certificate takes over; one that cannot be read or parsed keeps the
  last good one. A host without a certificate fails the handshake. The
  backend gets `X-Forwarded-Proto: https`. Plain HTTP still serves the
  route; redirecting it is left to the backend.
- **Certificates from ACME** (`tls: { secret, acme: { email, directory }
  }`, Let's Encrypt's directory unless given; applying such a route
  accepts the authority's terms). The leader keeps the Secret holding a
  certificate for the route's host, and for the hosts of every route
  naming the same Secret, which share one: it orders one when the Secret
  has none for every host, or one past two thirds of its life (60 days of
  Let's Encrypt's 90), so a certificate given by hand is kept while it
  lasts. Validation is HTTP-01, on port 80 of whichever node the host's
  name leads to: the leader writes each challenge's token and key
  authorization into the routes' status, the dispatcher hands them to the
  proxies with the routes, and every proxy answers
  `/.well-known/acme-challenge/<token>` for that host; other paths, and
  other tokens, go to the backend. Then it writes the chain and a new
  P-256 key into the Secret (creating it; one holding no certificate is
  left alone, as the status says, so a mistyped name cannot wipe
  another Secret), and the proxies take it as any renewed Secret. The
  write holds only while the routes calling for the certificate are as
  they were when last checked (a guarded write, once the managers'
  floor is protocol 2), so a host another namespace has taken meanwhile
  gets none. The status says when the certificate expires, or
  why the last order failed and when the next is: after 10 minutes, then
  twice as long each time up to a day, which stays within Let's Encrypt's
  limits on failed validations. Each directory and email has an account,
  made on first use and kept in a Secret of `legion-system`. For wildcard hosts (`*.example.org`) or private routes
  not reachable on port 80, `tls.acme.dns` switches validation to DNS-01
  using one of three built-in providers whose credentials live in Secrets
  of the route's namespace: Cloudflare API v4 (`cloudflare`, with
  automatic parent-label zone discovery), RFC 2136 Dynamic DNS UPDATE
  over TCP with RFC 8945 TSIG HMAC-SHA256/384/512 (`rfc2136`), or a
  generic HTTPS JSON webhook (`webhook`). The leader presents
  `_acme-challenge.<domain>` TXT records, polls DNS over UDP until
  propagation is seen (`propagationTimeoutSeconds`, default 60 s, `0` to
  skip, optional `propagationNameserver`), notifies the authority, and
  always cleans up the TXT records on both success and failure. The
  authority's directory and DNS-01 endpoints must be HTTPS and resolve to
  public addresses (plain HTTP on loopback only in tests; managers
  started with `--acme-allow-private-dns` may reach private RFC 1918/ULA
  DNS servers and webhooks). Proxies get routes without the `acme`
  settings, which proxies of 0.1.6 would refuse.

---

## 6. Runtime: jails

The agent runs containers as jails itself (crates `legion-image` and
`legion-jail`), with OCI as the image format and no Podman or OCI runtime
in between. Phases 0 to 4 used a Legion-owned Podman with ocijail; §6.5
says why that went and what was kept of it.

### 6.1 Images

- **Pulls**: a registry client speaking the OCI distribution API, anonymous
  or with a bearer token from the registry's auth service (basic
  credentials answer a challenge), following redirects to CDNs and the
  host's proxy settings. From an index it picks the entry for
  `freebsd/<arch>`, then on a node that runs them `linux/<arch>` (6.6);
  images for another OS are refused. Every blob is
  checked against its digest, and a manifest asked for by digest too.
- **Logins**: a pod's `imagePullSecrets` name Secrets of its namespace
  holding Docker configs (`{"auths": {"ghcr.io": {"auth": ...}}}`, as
  `docker login` writes them; `username` and `password` work too, credential
  helpers do not). The agent reads them only when an image needs pulling,
  and the runtime uses the login for the image's registry. Tokens are kept
  per account, and an image pulled with a login is private to the
  namespaces that pulled it: another namespace's task pulls it again, so
  the registry decides (only the manifest and config are fetched, the
  layers are shared). Images pulled without a login, or loaded, are
  anyone's. The logins never reach the task's files.
- **Identity**: the leading manager resolves each tag of a Service's or
  Job's pod once per pod deployed, with the pod's pull secrets, to the
  digest the tag names (the index for an image of several platforms, never
  the config), and records it on the owner's status keyed by a hash of the
  pod, so scaling keeps it. Tasks carry the digests (`TaskSpec.images`), the
  pod staying as written, and none is made before they are resolved, so an
  update waits with its old tasks running. A rollback runs the digests
  recorded before its update (`UpdateStatus.previousImages`). Nodes say
  they run pins (`NodeStatus.imagePins`), and until all do nothing is
  resolved or pinned. Each task reports the manifest its node ran. A
  container's `pullPolicy: never` asks no registry, and nor does a
  reference by digest or a `localhost/` name.
- **Signatures** (phase 7): an `ImagePolicy` (cluster-scoped, the admin's
  only) names repository patterns, P-256 public keys and a mode,
  `enforce` (the default) or `warn`. A pattern is `registry[:port]/path`,
  matched against the repository as a reference normalises it (Hub as
  `docker.io/library/x`): `*` within one segment, `**` across any number
  of whole segments, none included; the registry is matched whole, so a
  pattern names it, and a pattern holds no tag or digest. Apply refuses
  a pattern without a registry and a key that does not read. As the
  leader resolves a pod, each image a policy covers is checked, as it is
  to run (the digest resolved, or written), against every policy covering
  it: the signature must be one cosign makes with a key pair (a "simple
  signing" payload, ECDSA P-256, kept as a layer of `<repo>:sha256-<hex>.sig`,
  the base64 DER signature in its annotation), by one of the policy's
  keys, over the exact payload bytes, of type `cosign container image
  signature`, naming that digest (the index for an image of several
  platforms, as signed) and that repository (`index.docker.io` read as
  `docker.io`). So a signed image copied to another repository, a mirror,
  fails. The good signature is recorded with the resolved digests
  (`status.images.verified[image]`: the digest and the key's fingerprint,
  `sha256:` of its DER SubjectPublicKeyInfo), and scaling, restarts and a
  lost node's replacement reuse it. A pod a policy covers gets no task
  until the resolver has checked it, though it names nothing to resolve
  (an image by digest, a local one) and though a node can't run pins,
  when the resolver waits too: its signature is never skipped (the lab
  found a local image run before the check said no). Under `enforce`, an image unsigned,
  badly signed, or whose signatures cannot be read (the registry down),
  holds the pod with no tasks, saying which (`status.images.message`), so
  an update waits with its old tasks running; it is tried again every
  30 s, and a signature added later is found. A local image, and one
  pulled `never` by tag (which runs whatever each node holds), are held:
  no signature binds them. Under `warn` the pod runs and
  `status.images.warning` says what was found. A changed policy applies
  from the next resolution (an update, a new pod, a rollback) and stops
  nothing running. Images no policy covers run as before. The code
  making and checking signatures is `legion_image::cosign`, which `legion
  local` signs with. Not covered: cosign v3 bundles (OCI 1.1 referrers), the
  transparency log, keyless signing and cosign's encrypted private keys.
- **Attestations** (SBOM and provenance): a policy's `attestations` name
  predicate types an image must also carry, by cosign's names
  (`slsaprovenance1`, `slsaprovenance`, `spdxjson`, `cyclonedx`, `vuln`)
  or a URI, kept as URIs. Once its signature is good, each is looked for
  as cosign and Legion keep them (`cosign attest`, `legion local attest`): a
  DSSE envelope of an in-toto statement (v1, or v0.1), a layer of
  `<repo>:sha256-<hex>.att`, signed with ECDSA P-256 over DSSE's
  pre-authentication encoding by one of the policy's keys, its subject
  naming the digest that runs. One type with none good holds the pod as
  a bad signature does, saying which type and why (`none is kept`, `made
  by none of the keys given`, unreadable); under `warn` it runs, saying
  so. The types found are recorded with the signature
  (`status.images.verified[image].attestations`). `legion image inspect`
  lists an image's attestations, each with the covering policies' key
  that signed it or why none did, and `legion image sbom` an SBOM's
  packages (SPDX's or CycloneDX's), as the console's image details do.
  Making them is `legion local`'s: a Build with `signingKeySecret` (a Secret
  holding the private key, as `legion local key generate` writes it) runs
  `legion local push --sign-key` and `legion local attest` for SLSA provenance v1, of
  its release record, and an SPDX SBOM of the image's packages; its
  status says `attested`. Reading and checking them is
  `legion_image::attest`. An SBOM is not checked against the image's
  contents: it says what its signer says.
- **Layers**: each layer is decompressed (gzip, zstd or plain) and checked
  against its `diff_id` **before** anything is extracted: images share
  layers by chain id, so a layer claiming another's id would otherwise
  reach every image built on it. Whiteouts are applied first, without
  following links and clearing file flags (`schg`) that would refuse the
  removal; then bsdtar extracts the rest (`--fflags --xattrs
  --numeric-owner`, `--clear-nochange-fflags` for files a layer replaces;
  it refuses `..` and paths through links).
- **Storage**: a layer is a ZFS dataset `<zfs-root>/images/<chain id>`,
  cloned from the layer below and snapshotted `@layer`, so images share
  their common layers and a container's root is a clone of its image's
  top layer (1 KB until it writes). What images there are, by canonical
  reference (`docker.io/library/nginx:latest`), with their configs, is in
  `<data-dir>/images/index.json`. Configs with lower-case keys (FreeBSD's
  own images write `cmd`) are read too.
- **Local images**: `localhost/...` names images no registry serves;
  `legion image load` adds one from an OCI archive (`podman save --format
  oci-archive`, or any tool's OCI layout in a tar) on the node. The store
  takes a file lock while it changes, so this runs beside a pulling daemon.
- **Removal**: images no container has used, and no task has found or
  pulled, for an hour go (checked every ten minutes), then the layers
  nothing uses. A task that has just found an image therefore keeps it
  while it makes its containers. A layer a container was
  cloned from cannot be destroyed, so it stays until that container goes.
- **Building hosts**: `legion local`, which builds, tries and publishes images,
  uses the same crate (`legion-image`), so what it pulls, stores and
  checks is what a node does. A build host's store may also keep its
  layers as directories (`<dir>/layers/<chain id>`, a full copy each) where
  there is no ZFS; keep the compressed blobs it pulls, and their
  descriptors, so an image goes out as it came; take layers built on the
  host and record built images (config and manifest blobs written there);
  pin what unfinished work uses (a locked file under `<dir>/pins` naming
  layers and blobs, so a removal or prune beside it leaves them; a pin
  whose work died is dropped), keep what a caller names besides (a
  build cache's layers); push images and per-platform indexes; and export
  an image as an OCI archive that also holds Docker's `manifest.json`. An
  image without kept blobs is pushed or exported packed again as one
  layer. Configs keep the keys the crate does not name, so a config read
  and written again loses nothing. None of it is on in a node's store,
  which behaves as above.

### 6.2 Pod construction

The agent's container specs carry the pod's shape in annotations, as they
did for ocijail:

1. **Infra container** (`org.freebsd.jail.vnet=new`): a `persist` VNET jail
   on `/var/empty`, named by the container's id, with no process. A child
   jail's root need not lie inside its parent's, so the pod jail never sees
   the host's file system. The agent checks it has its own VNET (a jail
   with `vnet=inherit` would use the **host's** network stack), sets
   `children.max` and attaches the epair (§5.3), configured from the host
   (`ifconfig -j`), so the pod jail needs no binaries.
2. **Each container** (`org.freebsd.parentJail=<infra id>`): a child jail
   `<infra id>.<id>` on a ZFS clone of its image, with `ip4`/`ip6`
   inherited (it shares the pod's VNET, sees `lo0` and the pod's epair),
   devfs with ruleset 4, nullfs mounts for volumes, secrets and configs
   (targets made inside the clone without following the image's links),
   and the security profile's parameters (`legion.jail`, mlock and SysV
   IPC annotations) set at creation (§9).

Containers in a pod share the network and `127.0.0.1`; a container's
restart keeps the pod's network; removing the pod jail removes its
containers with it.

### 6.3 Resource limits

- rctl rules on the infra jail **account** for all child processes but are
  **not enforced** on them. Limits are therefore set on each container's own
  jail (`jail:<infra>.<ctr>:...`), where they are enforced: `maxproc` refuses
  forks, `pcpu` throttles by pausing the process (usage is bursty rather
  than smooth), and a process that takes the container's resident memory
  past its memory limit is killed, as Linux's OOM killer does in a
  container, which is what a compose `memory:` means (see below for how).
  Legion denied on `vmemoryuse` at first, but that sums the address space
  of every process in the container: a small shell-and-inetd app with
  `memory: 128M` failed to fork under light load while using a few MB.
  `memoryuse:deny` is no better: it pages the jail out rather than
  refusing, and rctl(8) warns it can thrash the machine.
- Memory is counted once per page. rctl's `memoryuse` for a jail sums its
  processes' resident pages, so memory they share counts once for each:
  Postgres with 128 MiB of buffers and sixteen sessions reading them was
  1.2 GiB to rctl, and a 256 MiB limit there killed its WAL sender in the
  phase 4 exit test. So the agent counts a container's memory itself
  (`legion_sys::JailMemory`), from each process's map
  (`kern.proc.vmmap`) and the anonymous objects (`vm.swap_objects`):
  anonymous memory by object, following the chain behind each mapping,
  as a forked process's copy-on-write pages sit in an object it shares
  with its parent behind one of its own; files by mapped range; SysV and
  POSIX segments, which the map names no object for, by name (anonymous
  POSIX segments, all of one name, by address too, which forks inherit).
  Every second it measures the containers with a limit and kills the
  process with the most memory of its own in one over it. The rctl rule
  stays as a backstop for each process alone
  (`memoryuse:sigkill=<limit>/process`): no process uses more than its
  container, so it never kills one the count would spare, and it holds
  if the count cannot be read. rctl reads resident memory about once a
  second too, so either may act first. Metrics and the autoscaler use
  the same count. A database losing a backend restarts its others, as it
  would under Linux's OOM killer.
- Measured on the lab (`tests/limits.rs`, FreeBSD 15.1 in KVM): `cpu: 500m`
  gave a busy loop 0.47 of a CPU over 30 s, where one unlimited beside it
  had 0.97; `maxproc: 20` let 19 processes run, refusing the next forks
  (`Cannot fork`) while the container's main process ran on. `openfiles`
  is rctl's, which counts each process's descriptor table rather than the
  files it has open, so every fork takes a table's worth at once: with 256
  and 40 open, `tail` could not start its casper helper. Set it well above
  what the container's processes open together.
- rctl needs the loader tunable `kern.racct.enable=1`. A node without it
  says so in its status (`platform.noLimits`), and the scheduler places
  no pod with limits there (a task with nowhere else to go waits as
  `pending`, "no limits (kern.racct.enable)"); a pod with limits assigned
  there anyway is rejected rather than run without them. Pods without
  limits run there as anywhere. The field is the negative so that nodes
  reporting nothing, as older agents do, still take pods with limits.
- Pod-level totals are read from the infra jail's accounting and used for
  scheduling feedback, metrics and eviction decisions.
- The agent sets the rules after each container start and restart
  (re-adding a rule replaces it, and an adopted container gets its rules
  again), and removes them when the task ends.

### 6.4 Other runtime details

- Mounts: volumes, secrets and configs are bind (nullfs) mounts into
  containers; tmpfs volumes and the per-task files are tmpfs on the host.
- Restart: the agent restarts containers itself according to the task's
  restart policy; a task whose worker has reported an end is not started
  again, even while the assignments still carry an older state.
- Metrics: usage comes from `rctl -u` on each container's jail.
- Events: the runtime reports a container's end as a `died` event with its
  exit code; the agent also reconciles periodically in case one is missed.
- FreeBSD base images contain files with the `schg` flag, so removing their
  datasets' contents by hand needs `chflags -R 0` first.
- Base images: the official FreeBSD OCI images (`freebsd-runtime` and
  related). These are minimal (no `grep`, `tail`, `true`, `tty`), which is
  why network probes run from the host rather than in the container.

### 6.5 Supervision, and the native runtime replacing Podman (phase 5)

Each container's process runs under a supervisor, `legion jail-shim` (the
same binary, dispatched before anything else starts, as it forks and must
be single-threaded), started detached from the agent in its own process
group. It enters the jail (`jail_attach`), becomes the container's user as
the image's own databases name it (`user[:group]`, by name or number, with
its supplementary groups), changes to its working directory and execs the
command with the image's environment and the spec's over it; a command
that cannot be run fails the start with the reason. It writes the output
to the container's log as records (`<time> <stdout|stderr> <F|P> <text>`,
rotated at 8 MiB, one old file kept), and when the main process ends it
removes the jail, so nothing the process left behind keeps running, then
writes its exit status. Everything is kept in `<data-dir>/jails/<id>`
(record, run, exit, log), so the agent may restart while containers run
and finds them again; a run from before a reboot counts as over. A run
whose jail is there is of this boot; without one, a supervisor's pid is
believed only if the run is of this boot, told by `kern.boot_id` (the
boot's time moves when the clock is set, as ntpd does soon after boot;
runs recorded without an id are told by that time). Stop asks
the supervisor to send the image's stop signal, waits the grace period,
then removes the jail. Exec enters the jail the same way, with a
pseudo-terminal when asked.

Podman gave Legion three things: pulling images, a root file system per
container, and supervising processes. Everything FreeBSD-specific (VNET,
epairs, pf, rctl on each container's jail, ZFS volumes) Legion did itself,
and most of the runtime's trouble came from the layer in between: Podman
pods and `--network none` share the **host's** stack on FreeBSD (S1), so
pods needed ocijail's annotations; `--memory` and `--cpus` were silently
ignored; libpod's stats were zeros; Podman's temp directory had to be
kept apart from the system Podman's, whose containers it otherwise marked
exited; conmons outlived exec sessions for `exit_command_delay`; a
`podman system service` per node leaked when killed; ocijail gave every
jail raw sockets, chflags and `enforce_statfs=1`, so a `createRuntime`
hook had to tighten each jail; and vfs copied whole images per container.

The replacement started with a spike (S7 in §10): a container starts in
about 55 ms against Podman's 900, and costs 1 KB of disk against a full
copy of its image. Built as a second implementation of the agent's
`Runtime` trait, it passed every phase's exit test on one node and across
the lab cluster on 2026-10-29, became the default, and the Podman runtime
(`legion-podman`, the hook) was removed the same day.

**Shared with jailer** (2026-10-31). jailer, which builds and tries images
for Legion, uses this runtime and the image store instead of copies of
them, so `jailer run` sets a jail up as a node does. For that the
`Runtime` trait and its types are a crate of their own
(`legion-runtime`, re-exported as `legion_agent::runtime`), so
`legion-jail` needs no agent; the runtime's image pruning is a `Config`
option, off for a store that is not only the runtime's; members' roots
come from the store's `prepare_rootfs` (a ZFS clone, or a copy when the
runtime has no dataset, as on a host without ZFS); and the jail
annotations and devfs ruleset are `legion_jail`'s public constants. A
container with neither a pod nor the VNET annotation is a *standalone
member*: its own jail on the host's addresses, otherwise as a pod's
member (devfs ruleset 4, its security parameters from `legion.jail`,
which jailer takes from `Security::default().jail_params()` in
`legion-api`, as the agent does). Beyond the trait the runtime offers a
local tool `find` (by id, name or id prefix), `run_attached` and
`exec_inherit` (a member's process, or an exec, on the caller's
terminal), and `run_step`, a build's `RUN` step: a jail on a plain
directory that may change file flags and has no securelevel, on the
host's network or a VNET of its own, with nullfs and tmpfs mounts and
the host's resolver lent when the image has none; what it made for
those goes afterwards, so it stays out of the layer. On 2026-11-16 jailer
was merged into Legion as `legion local` (and `legion build`), so this
sharing is now within one program.

### 6.6 Linux images (phase 5)

A node started with `legion daemon --linux` also runs images that offer
no FreeBSD build, through FreeBSD's Linux ABI (linux(4)):

- The daemon loads `linux64`, `linprocfs`, `linsysfs`, `fdescfs` and
  `tmpfs`, and does not start if it cannot. The node's status says
  `platform.linux: true`; the manager does not read images, so in a cluster
  with other nodes a service with a Linux image asks for such nodes with
  the constraint `node.platform.linux == true`.
- Pulls take `freebsd/<arch>` from an index first, then `linux/<arch>`.
  A node without `--linux` refuses Linux images at the pull, and one
  already in its store at the start.
- A Linux container is a child jail like any other, of a FreeBSD pod jail.
  Beside its devfs it gets what Linux programs expect, as the Handbook's
  Linux jails have it: linprocfs at `/proc`, linsysfs at `/sys`, fdescfs
  (`linrdlnk`) at `/dev/fd`, and `/dev/shm`. devfs makes directories, but
  nothing mounts on them (`EOPNOTSUPP`), so `/dev/shm` is a link in the
  container's devfs, unhidden for that mount alone (`devfs rule apply`),
  to a tmpfs (mode 1777) at `/.legion-shm` in its root.
- musl and glibc programs both run without `kern.elf64.fallback_brand`:
  tested with `alpine:3.20` and `debian:bookworm-slim` from Docker Hub,
  as `nobody`, on FreeBSD 15.1. Static Linux programs do not: they name
  no interpreter, so nothing says they are Linux's, and the kernel
  refuses them ("Exec format error"), as the lab found of `gosu`, a Go
  program the official Postgres image starts through. So `--linux`
  also sets `kern.elf64.fallback_brand=3` (Linux) where the host left it
  unset (-1), as the Handbook advises for such programs; FreeBSD's own
  programs always say FreeBSD, so it reaches only unbranded ones. A host
  that chose another value keeps it, the daemon warns that static Linux
  programs won't run, and `legion doctor` says so (`linux.static`). The
  step is `legion_jail::enable_linux`, which `legion local run --linux`
  also calls.
- The supervisor reads the container's user from the image's
  `/etc/passwd` and `/etc/group` as text, for every image: Linux images
  have no `pwd.db`, and FreeBSD images keep the text files beside it.
- The ABI is not Linux: no namespaces, cgroups, seccomp or io_uring, so
  images that run their own containers or sandboxes do not work, and
  programs reading Linux-only `/proc` or `/sys` files may not either.

### 6.7 Volume drivers and plugins (phase 5)

A `Volume`'s `driver` says where its data is, and with it how tasks may
share it:

| Driver | Data | Shared | Bound to a node |
|--------|------|--------|-----------------|
| `zfs` (default) | A dataset on one node (6.4, 4.3) | By that node's tasks | For good, unless moved |
| `nfs` | `nfs: { server, path, options }`, or `nfs: { node }` and `size` | By any tasks, anywhere | Never |
| `iscsi` | `iscsi: { portal, target, lun }`, UFS, or `iscsi: { node }` and `size` | By one node's tasks at a time | While its tasks use it |
| `plugin` | `plugin: { name, options, shared }` | `shared: true`: anywhere; otherwise as iSCSI | Unless shared |

`size` and `node` are for ZFS only; claims (stateful services) always
make ZFS volumes. Built in `legion_api::volume`, `legion-agent::volumes`,
`legion-sys`, the dispatcher's claim and the planner's placement.

- **Binding**: an agent claims each Volume before using it, as before. A
  shared one is never bound; one used a node at a time is bound to the
  first node, and others' tasks are refused (`held by node …`) and not
  placed there (`volume on another node`) until it lets go. The agent
  lets go once no task of its own uses the volume: it unmounts, detaches,
  and only then tells the dispatcher (`ClaimVolume` with `release`). The
  release comes from the agent because only the agent knows the device is
  free; a node that is down keeps its volumes until it returns or is
  removed, and removing it lets go of them, as removing a node is the
  word that it no longer runs anything. Draining stops such tasks without
  a copy; their next tasks wait for the release. Migration (4.3) is for
  ZFS only.
- **NFS**: each task mounts the export in its own directory
  (`<run>/tasks/<uid>/volumes/<name>`), with `nfsv4` unless `options`
  says otherwise; the task's teardown unmounts it with its other files.
- **iSCSI**: the node logs in (`iscsictl -A`, loading `iscsi`; iscsid
  must run), waits for the LUN's device (iscsictl names a LUN `probe…`
  while CAM probes it, found by the live test), checks it holds UFS
  (fstyp), checks it as boot checks its own file systems (`fsck -p`: a
  node that went down using it leaves it unclean, and FreeBSD refuses an
  unclean one read-write; found by the end-to-end test) and mounts it
  once at `<run>/volumes/iscsi/<ns>/<name>` for all its tasks. A LUN without UFS is refused, never formatted: a disk whose
  partition table fstyp does not know would look blank, and formatting it
  would destroy it. Make the file system once by hand (`newfs`).
- **Provided by a node**: `nfs: { node }` and `iscsi: { node }` have a
  node of the cluster make the storage itself. The leader sends each node
  the whole list of what it provides every 30 s (`ExportSync`, also when
  the list or the cluster's nodes change), and the node's agent makes its
  exports exactly that: an NFS Volume is the ZFS dataset
  `<root>/exports/<ns>/<name>`, its `size` the quota, shared with the
  cluster's nodes' addresses (`sharenfs=-maproot=root <addresses>`, so
  `nfsd` and `mountd` must run there); an iSCSI one is the ZFS volume of
  that path and `size`, formatted UFS once when first made (one holding
  anything else is left alone), a target `iqn.2026-11.invalid.legion:<ns>.<name>`
  written to the UCL file of targets the agent is given
  (`--iscsi-targets FILE`, on the portal group `--iscsi-portal-group`,
  `legion` by default), which ctld's own configuration includes
  (`.include "FILE"`, ctld run with `-u`), ctld reloaded when it changes:
  the operator's ctld configuration is never written. What the node says
  is recorded (`status.export`: the node, its address and the path, or
  the target and portal, `--iscsi-portal` or the node's address on 3260,
  or why it failed), and a node mounting the Volume gets its spec with
  that filled in, mounting it as any NFS or iSCSI Volume; until then its
  tasks wait, saying so. What is under `exports` and no longer listed (a
  Volume deleted) stops being shared or a target; its data stays, as a
  deleted ZFS Volume's does. Its own LUN is no other Volume's, so no
  alias check applies.
- **Plugins** are the interface for anything else: an executable
  `<plugin dir>/<name>` (`legion daemon --volume-plugins DIR`, by default
  `/usr/local/libexec/legion/volume`), run per task as `<plugin> mount
  <dir>` and `<plugin> unmount <dir>`, with `{"namespace", "volume",
  "options"}` as JSON on its standard input. Exit 0 is success, standard
  error the reason otherwise; `mount` must leave a file system mounted at
  `<dir>`. A plugin missing from the node fails the task (it may be
  elsewhere); one missing at teardown has its mount unmounted directly.
  Three ship with Legion as examples (`packaging/volume-plugins`, the
  port's `share/examples/legion/volume-plugins`), `flua` scripts of the
  base system: `hostpath` (a directory of the node, by nullfs), `sshfs` and
  `rclone` (S3 and the rest, both through FUSE).
- **Records**: a task writes what its teardown must undo (iSCSI targets,
  plugin mounts) to `attached.json` in its directory before attaching, so
  a teardown after a failed start or an agent restart still finds it;
  until the undoing succeeds the directory stays, and the agent's sweep
  of leftover task directories tries again. One lock keeps a starting
  task's claim and attach apart from a stopping task's detach and
  release.
- Containers get the volumes as before, by nullfs, read-only per mount.
- Tested: admission of each driver; placement (shared anywhere, a held
  volume pins its tasks, a drain waits for the release, a removed node's
  volumes freed); the agent with NFS, iSCSI and a plugin (two tasks
  sharing a LUN, the release only after the last, a blank LUN refused and
  logged out of, a volume held elsewhere, a missing plugin); on FreeBSD
  15.1, an NFSv3 export and a ctld iSCSI target on 127.0.0.1 (the LUN a
  UFS image built by makefs): mount, write, read back, log out; and end
  to end (`crates/legion/tests/storage.rs`), a service on both through
  the daemon, scaled to nothing (the node logs out and lets go) and back
  (its data still there), with a clean daemon stop.
- **Not yet**: CHAP for iSCSI, multipath, other file systems on LUNs,
  Compose `driver_opts`, timeouts for plugins that hang.

### 6.8 bhyve tasks

A VM pod runs only in a namespace whose `spec.security.allow` lists `vm`
(9), which only the cluster admin sets: bhyve, unlike a jail, runs on the
host. Legion is a jail orchestrator; VM pods are an opt-in for a workload
that needs another kernel, not a VM manager (Sylve, CBSD and vm-bhyve are).

Can a virtual machine be a pod? The spike (`legion-net/tests/bhyve.rs`)
boots a small FreeBSD guest (`tests/bhyve-guest.sh`: this host's kernel,
`/rescue`, `nc` and an rc, built by makefs) from a zvol with `bhyveload`
and `bhyve`, inside a VNET jail with `allow.vmm`, beside a jail pod, and
checks it against Legion's own rules. On FreeBSD 15.1:

- It is up (addresses set, serving) 2.9 s after `bhyveload` starts.
- Its configuration needs nothing in the image: `bhyveload -e
  legion.ip=…` sets loader variables, which the guest reads with `kenv`.
  That is for FreeBSD guests only; others boot with UEFI firmware
  (`edk2-bhyve`, a package) and would read a cloud-init NoCloud seed.
- Its tap is a pod's host end like any other (`PodNetwork::join`): the
  host and the pod reach it directly and through its VIP, it reaches the
  pod through the pod's VIP, over IPv4 and IPv6, and policy refuses and
  allows it with the tap as the guard's interface. No rule changed.
- It found the ARP fault in 5.3, which every pod had.

Built (P3, after the spike): a container with `vm: { cpus, memory, boot }`
is a virtual machine. Its image is an OCI image whose one file is the
guest's disk, `/disk.img`: it travels, loads and is pinned as any image,
and each task's root is a clone of it, so the guest writes its own copy.
A VM is its pod's only container, with no jail mounts (`volumeMounts`,
`tmpfs`, `secrets`, `configs`) and probes over the network only. Its pod's
network is a tap the agent makes, renamed as any pod's host end (its
device keeps its `tapN`, which bhyve opens) and put on the bridge, so
policy, endpoints and detaching treat it as any pod; the guest takes the
pod's address itself. Its supervisor runs on the host what the jail
runtime gives it (`legion_jail::vm`): `bhyveload` with the address in
`legion.*` loader variables (`boot: freebsd`), or UEFI firmware
(`edk2-bhyve`) with a cloud-init NoCloud seed (`boot: uefi`), then
`bhyve` with `-c` and `-m` from the spec, the console as the container's
output and so its log. A reboot boots it again; a power-off ends the
container with 0; the stop signal is the ACPI power button, and removing
the container destroys the VM whatever its script did. Its lab test,
`a_vm_pod_boots_and_serves`, boots the spike's guest as a Service's task
and reaches it at its address. Its memory and CPUs count as its
requests at the least, as they are set aside whole. Persistent ZFS block volumes & cloud-init (built 2026-12-05, protocol 5):
- **ZFS zvol Volumes (`volumeMode: block`)**: a ZFS `Volume` or stateful
  claim with `volumeMode: block` (required `size`, optional `sparse: true`
  for thin provisioning and `volblocksize` power of two in `512B..=128Ki`,
  ZFS default `16Ki`) is provisioned as a ZFS `zvol` (`zfs create -p [-s]
  [-b <bs>] -V <size>`) and exposed at `/dev/zvol/<dataset>`. Block volumes
  may grow (`zfs set volsize=...`), never shrink; storage mode/thin/block
  size are immutable while in use; admission rejects attaching a block
  Volume to a jail pod or a filesystem/non-ZFS Volume to a VM pod.
- **VM disks (`vm.disks`)**: up to 26 persistent disks attached at bhyve
  PCI slots `5..=30` as `virtio-blk` (default) or `nvme`, with optional
  `readOnly: true` and `serial` (`<= 20` safe ASCII chars).
- **Snapshots, backups, replicas and staged migration**: `zfs list` and
  `zfs_space` cover `-t filesystem,volume`; `volumes::mount` skips zvols;
  scheduled snapshots, `BackupTarget` backups/restores (preserving
  `volumeMode`, `size` and `volblocksize` even when restoring a deleted
  Volume), clones, Volume replicas, and staged migration (`legion volume
  move` / `legion node drain`) work on zvols out of the box. On stop
  grace expiry or partition fencing (`onPartition: stop`), the supervisor
  kills the VM's process group (`-pid`) and destroys the bhyve VM so
  `/dev/zvol/<dataset>` is guaranteed closed before final incremental
  `zfs send` or replica failover.
- **Cloud-init / seed ISO (`vm.cloudInit`)**: optional inline `userData`,
  `userDataSecret` (`Secret`), or `userDataConfig` (`Config`), plus
  `sshAuthorizedKeys` and optional extra `metaData` alongside Legion's pod
  `network-config`. Built via `makefs -t cd9660 -o rockridge -o label=cidata`
  inside a private `0700` tmpfs at `<files dir>/<task uid>/vm-seed` (so
  Secret bytes never touch ZFS disk) and attached read-only at
  `-s 4,ahci-cd,<seed.iso>` for both `boot: uefi` and `boot: freebsd`
  (when `cloudInit` is configured).

### 6.9 Database replication

A Volume `replica` copies a database's data with ZFS every
`everySeconds`. That is crash-consistent, loses what was written since
the last copy, and leaves the copy unusable until it takes over. A
replicated stateful Service has its members replicate the database
themselves: one primary, the others replicas streaming its log. Losing
the primary then loses seconds (asynchronous) or nothing (synchronous),
and replicas serve reads. Legion decides which member is primary. A
**replication plugin**, an executable anyone can write to a published
contract (docs/REPLICATION.md, SPI v1), does the database's part.
Legion's own PostgreSQL plugin uses the same contract.

**Built** (2026-11-24): steps 1 to 6 of the plan below, with the console
and the conformance check still to come; tested by the API, plugin, agent
and planner tests and a lab test (`crates/legion/tests/replication.rs`)
not yet run. The choices, agreed with the user:

1. **The contract is an executable with JSON**, run in the task's jail,
   like CNI and the volume plugins (6.7). A gRPC sidecar would put a
   server and a port in every pod. A Rust trait would only let people who
   build Legion write one.
   - The plugin runs **in the database container's own jail**, a
     process per call, not in a jail of its own.
   - Its tools are the image's: `pg_rewind` must match the server's
     version.
   - It sees the data directory and the socket at their own paths, and
     acts as the user owning the data.
   - A sidecar jail would need its own matching tools and shared
     ownership and sockets. If someone needs that isolation, it can
     come later as a `describe` capability.
2. **PostgreSQL v1 is asynchronous and synchronous.** Synchronous is a
   setting for PostgreSQL. What it takes from Legion is the promotion
   rule below.
3. **Failover is automatic by default,** under the fencing rules
   `failover: automatic` already uses. Operators also get a planned
   switchover and a manual failover.

How it was built, where it differs from the outline below:

- **Role and topology travel in the task's spec** (`spec.replication`:
  the Service's settings, the epoch, the role, the topology), protocol 4,
  as `paused` does. The agent acts on it level-triggered: `prepare` before
  the container starts, then every 5 s `status`, `promote` when named
  primary while a replica, `configure` when the epoch or topology changed.
  Every call can be repeated, so a new leader or a restarted agent simply
  carries on.
- **The request is on the plugin's standard input** in both places: a
  running container's exec is given it (`Runtime::exec_input`), and
  `prepare` runs in a container made as the database's (its image, user,
  environment, secrets and mounts) whose command reads it from a file its
  supervisor opens before entering the jail (`Runtime::set_input`).
- **What members say goes with the heartbeats** (`members_json`), kept in
  the leader's memory beside the tasks' use, never written per report. The
  Service's `status.replication` records the leader's decisions (epoch,
  primary, change under way, synchronous set) at once, and the members'
  positions and lag at most every 30 s.
- **A change of primary is recorded before anything is asked of a
  member**: the old primary's tasks (`change.fence`) must have stopped, or
  be cut off past their stop grace period and 5 s, before another member is
  named; meanwhile no member is told there is a primary, so a replacement
  task of the old primary waits at `prepare`.
- **Synchronous replicas, as Patroni's non-strict mode**: the primary waits
  for those of its replicas healthy and streaming as last seen
  (`status.replication.synchronous`, `ANY k (...)`), none if none are,
  rather than stop taking writes. A failover promotes only one of that set,
  once at least `|set| - k + 1` of it have reported.
- **Re-cloning is the plugin's**: after `diverged` with `reclone: allow`,
  the agent calls `prepare` once more with `"reclone": true`.
- **Requests**: `legion replication switchover|failover` write
  `spec.replication.request` (kind, target, force, a time), which the
  leader acts on once (`status.replication.handled`, `refused`).
- **Draining, updates and scale-downs hand over** (below): the planner
  holds back the stop of a healthy primary while another member staying on
  runs a task, reports it as `switchover`, and once one of them is a
  healthy replica streaming from it the replication pass starts a
  switchover with the reason; once a replica is promoted the old primary
  is a replica and stops like one. A replica still catching up (one the
  update just replaced) is waited for, not passed over. With no other
  member running, the primary is stopped as before. A rolling update takes the primary's slot last.
  Eviction by a `NoExecute` taint stays immediate.
- **A preferred primary** (2026-11-29): a replicated Service labelled
  `legion.primary: "<ordinal>"` gets that member back as primary. Once it
  has been a healthy replica, streaming and within `PREFERRED_BEHIND`
  (16 MiB) of the healthy primary for `PREFERRED_SETTLE` (60 s,
  `Memory.preferred_ready_since`; a new leader counts anew), the
  replication pass starts a planned switchover to it, as `legion
  replication switchover --to` would, which fences the primary and waits
  for it to hold all the primary wrote; never while it is further behind.
  Asking it to be exactly as far as the primary never settled while the
  primary wrote: members report seconds apart (2026-12-04). A label, not a field: managers from before ignore it. The
  managers' own counterpart is the node label `legion.lead` (HA.md).
- **The console** has the Replication tab, alerts and metrics described
  below; the stalled alert is a change of primary under way over 3
  minutes, as a failed failover keeps waiting rather than giving up.
- **`legion replication check`** drives a plugin through the contract on a
  cluster, by Legion itself, from a Service file (docs/REPLICATION.md,
  Conformance), not a harness of its own: it calls each member's plugin
  in its container as the agent does (the exec session with the request
  on standard input), and sees data travel through an optional `probe`
  operation (capability `probe`), so it needs nothing of the database.
- **Log archiving** (`replication.archive: { target, keep }`, an `s3`
  BackupTarget): the plugin spools each finished piece of the log (every
  PostgreSQL member, `archive_mode = always`; before a rewind or a new
  copy, which would take the spool with the data directory, it archives
  what PostgreSQL left unarchived and waits until the spool is shipped)
  and says where in `status`;
  the leader's archiver maps the spool to the member's claimed Volume
  through the pod's mounts and, every 15 s, offers the node holding it an
  `ArchiveRun` with the target and its key. The agent ships what is
  there, once per name, removes it, and hourly prunes the target to
  `keep`. Credentials never enter the jail. `status.archive` is the
  archiver's alone, carried over by the controller; three failed runs in
  a row raise `archive-late`.
- **A restore to a point in time** (`replication.restore`, `legion
  replication restore NEW --from SVC --to TIME`): a new Service, whose
  tasks the controller holds back until the leader's restorer has the
  first member's data in place: the newest backup of `from`'s members'
  Volumes taken before `to` restored as `<claim>-<new>-0` on an active
  node (`BackupRestore`), and `from`'s archived log fetched into it
  (`ArchiveFetch`, into `legion_restore`). The first member's `prepare` is
  then told to `restore` (SPI capability `restore`); the others are told
  no primary until it serves, which makes the restore `done`, and the
  fetched log is removed. `status.restore` is the restorer's but for
  `done`, which the controller says. A first member's Volume there
  already is never restored over (`skipped`).
- **ZFS-native snapshot seeding** (`replication.seedFromSnapshot`, SPI
  capability `seedFromSnapshot`, 2026-12-05): when the plugin advertises
  `seedFromSnapshot: true` (`postgres`, `mysql`, `mariadb`) and the data
  claim uses ZFS Volumes (and `seedFromSnapshot` is not `false`), the
  planner holds back creating an empty claim Volume and Task for a newly
  added replica slot while a healthy donor exists (or from initial deploy
  when `seedFromSnapshot: true` is set explicitly). The leader's seeder
  (`crates/legion-manager/src/seed.rs`) picks a healthy streaming replica
  as donor when available (falling back to the primary), picks an eligible
  target node, takes a temporary `@legion-seed-<vol>` ZFS snapshot,
  streams it via resumable `zfs send | recv` (`SeedSend` / `SeedReceive`),
  cleans up temporary snapshots on both nodes, registers the target
  Volume, and records `SeedPhase::Seeded` in `status.seeding`. The planner
  then creates the Task with `spec.replication.seeded: true` so the
  plugin's `prepare` skips full database cloning, clears donor identity
  and crash-recovers if needed, and catches up over WAL/binlog streaming.
  Once the replica reports healthy and streaming, `status.seeding` is
  pruned. If ZFS is unavailable or transfer fails three times, the member
  falls back automatically (`SeedPhase::Fallback`) to normal database
  cloning.

**The spec.** The fields go on a stateful Service:

```yaml
mode: stateful
replicas: 3
replication:
  plugin: postgres          # or command: [...] from the image
  container: postgres       # default: the pod's only container
  options: { replicationPasswordFile: /run/secrets/pg-replication }
  failover: automatic       # automatic | manual
  failoverAfter: 30s        # a primary not ready this long, its node up
  maximumLag: 64Mi          # automatic failover passes over a replica further behind
  synchronous: 0            # replicas that must confirm each commit
  read: true                # a <svc>-read endpoint over the replicas
  reclone: deny             # allow: a diverged member is emptied and copied anew
  seedFromSnapshot: true    # optional: unset = auto when plugin supports it; false = disable
```

Admission refuses the following:

- `replication` outside `mode: stateful`.
- A claim with a ZFS `replica`: one mechanism per Volume.
- `failover: automatic` without `onPartition: stop` on the replicated
  container.
- `synchronous` of `replicas` or more.
- Settings the plugin's `describe` lacks capabilities for. This is
  checked by the agent, and the Service says why.

Snapshots, schedules, backups and migration of the members' Volumes are
unchanged.

**Status.** It is recorded in the store, so a new leader carries on
mid-failover:

- `status.replication`: `epoch`, `primary` (the member), and per member
  the last `status` (role, position, lag, healthy, when).
- `phase`: `forming`, `healthy`, `degraded` (a replica missing or
  behind), `failing-over` or `split`.
- `lastFailover`: from and to, why, positions, and time.

The epoch and the new primary are written **before** `promote` is
called. A leader that stops halfway leaves the next one the record, and
`promote` and `configure` may be repeated.

**Starting.** Members start in order, as now, with ordinal 0 primary
the first time. After that, the start order follows the recorded
primary: it starts first, then the replicas. Before each task's main
container starts, the agent runs the plugin's `prepare` with the role
the store gives it, as an init step in that container's image, mounts
and secrets. Then the agent calls `status` every 5 s and sends the
results with the task's status. The Service controller calls
`configure` on every member when the topology changes.

**Routing.**

- **Writes:** the Service's address and DNS name (`<svc>.<ns>`) go to
  the primary only. Its endpoint is the member Legion names primary,
  provided it is ready and its last `status` says `primary` and healthy.
  Clients written for one PostgreSQL keep working.
- **Reads:** with `read: true`, a second address and name
  (`<svc>-read.<ns>`) go to the ready replicas, or to the primary while
  none is ready.
- **Members:** `<svc>-<n>.<svc>.<ns>` stays for each member.

During a failover the write endpoint is empty, so connections fail fast
rather than reaching an old primary.

**Failover.** The leader's replication controller, a pass of the
Service controller, handles it:

1. **The primary is lost.**
   - Its node is down, and the task is orphaned.
   - Or its node is up, but the task has not been ready, or its
     `status` has not been healthy, for `failoverAfter`.
2. **Fence it.**
   - If its node is up, the task is stopped, and the stop is confirmed
     by the agent.
   - If its node is down, every task of the Service there must have
     `onPartition: stop` and have been orphaned for its stop grace
     period plus 5 s. This is the rule Volume replicas already follow
     (docs/PARTITIONS.md).
   - Otherwise Legion waits and says why.
3. **Pick a candidate:** the replica with the highest position.
   - It must have a fresh `status` (under 15 s old, from a ready node)
     and be within `maximumLag` of the last primary position seen.
   - Ties go to the lowest ordinal.
   - With `synchronous: k` over `n` replicas, a commit was confirmed by
     `k` of them. The furthest-ahead replica is then certain to hold
     every confirmed commit only if at least `n - k + 1` replicas
     report. With fewer, automatic failover waits; it never guesses.
4. **Record, then act.** Record `epoch + 1` and the new primary, call
   `promote` on it, then `configure` on the others. The old primary's
   task starts again as a replica, and its `prepare` rewinds it or (with
   `reclone: allow`) copies it anew.

With `failover: manual`, Legion stops after step 2 and reports. The
commands are:

- `legion replication status SVC`.
- `legion replication switchover SVC [--to MEMBER]` (planned):
  1. Wait until the target has caught up.
  2. Stop the primary cleanly.
  3. Wait until the target has received the primary's final position.
  4. Promote it.
- `legion replication failover SVC --to MEMBER [--force]`: steps 2 to 4
  with the operator's choice. `--force` passes over the lag and
  synchronous checks.

**Draining, updates and scaling.** These use switchover so the primary
is never simply stopped:

- **Drain:** draining the primary's node switches over first.
- **Update:** a rolling update replaces the replicas first, then
  switches over, then replaces the old primary.
- **Scale-down:** if the highest ordinal is the primary, it switches
  over first.

**Console.** The Service gets a Replication tab: the members, roles,
positions, lag and phase, with switchover and failover behind the usual
review. Alerts fire on `degraded` (`database-degraded`), `split`
(`database-split`) and failed failovers (`database-stalled`), and
`legion_replication_lag_bytes` and `legion_replication_phase` are
exported.

**Risks and limits.**

- A node whose daemon died with its pods running looks the same as a
  node cut off. The watchdog for it is self-fencing (docs/PARTITIONS.md),
  which automatic failover already requires (`onPartition: stop`): the
  agent renews a lease as the managers answer its heartbeats, and the
  database container's supervisor, which outlives the daemon, stops it
  once the lease runs out, when the managers would mark the node down.
  It has stopped, killed after its stop grace period at the latest,
  before the fence's wait (orphaned, plus that grace period and 5 s)
  ends, so no write is taken on the old primary once another is named.
  A plugin `status` used as a lease would add nothing to it: a database
  that hangs but runs is stopped through its agent like any unhealthy
  primary. The lab test kills the primary's daemon and checks the order.

**Plan.**

1. The SPI document, and this section.
2. The API, admission and status.
3. The agent: `prepare`, `status` and calls.
4. The controller: forming, routing and `configure`.
5. Failover, switchover and the CLI.
6. The PostgreSQL plugin and `legion replication check`.
7. A lab test that kills the primary at each step (before fencing,
   mid-promote, and with the leader killed mid-failover) and checks
   that no confirmed write is lost with `synchronous: 1`.
8. The console.
9. Next, WAL archiving to the S3 targets for point-in-time recovery.

### 6.10 Built-in cluster registry

Legion includes an optional OCI Distribution v2 registry served directly by
`legion-manager`, so a cluster can build, sign, store, and deploy images with
zero external registry dependency.

- **Enabling and discovery**: off by default; enabled per manager with
  `--registry-listen <addr>` (and optional `--registry-advertise <host:port>`,
  defaulting to the listen address with unspecified hosts replaced by the
  manager's `--advertise` host). Each manager serving the registry records its
  endpoint (`address`, `backend`, `node_id`, `name`) in `legion-system`
  (`registry-endpoints`). The cluster's canonical registry address prefers the
  current Raft leader when it serves the registry (or any healthy S3-backed
  manager), falling back to the first healthy manager serving it. Managers
  advertise the canonical address to agents in `Dispatcher.Register` and
  `Dispatcher.Heartbeat` responses, and to CLI/console callers via
  `Cluster.RegistryStatus`, so agents follow failovers without restarting.
- **Storage layout and HA**:
  - *Local / ZFS directory* (`--registry-dir <dir>`, default
    `<data-dir>/registry`): content-addressed layout on disk
    (`blobs/sha256/<ab>/<hex>`, `uploads/<uuid>`,
    `repositories/<repo>/tags/<tag>.json`,
    `repositories/<repo>/manifests/sha256/<hex>.json`), written through temp
    files with SHA-256 verification and atomic rename. Requires no external
    services on a single-manager cluster, or on a ZFS dataset or shared NFS
    mount. On a multi-manager cluster with unshared local directories, losing
    the manager that holds the directory loses access to its blobs;
    `legion availability` flags this as a single point of failure and
    recommends an S3 `BackupTarget` for HA.
  - *S3 `BackupTarget`* (`--registry-s3-target <name>`, optional
    `--registry-s3-prefix <prefix>`, default `registry`): stateless
    multi-manager HA. Every manager configured with `--registry-listen` and the
    same S3 `BackupTarget` reads and writes blobs and manifests directly to the
    S3 bucket (signed with AWS Signature Version 4, staging in-flight uploads
    under `<data-dir>/registry/uploads/` before verifying the digest and
    uploading to S3). Any manager serves pulls and pushes concurrently, and
    leader failover or manager loss preserves every image.
- **TLS and cluster CA trust**: served over HTTPS (`axum` + `tokio-rustls`).
  An operator may supply `--registry-cert` and `--registry-key` for external
  CAs; otherwise each manager mints and renews an in-memory server certificate
  signed by the cluster CA (`ca::Authority`) with SANs for `legion`,
  `localhost`, `127.0.0.1`, `::1`, the listen IP, the advertised host/IP, and
  the cluster VIP if configured, refreshing automatically on CA rotation.
  - *Internal nodes*: managers (`images.rs`, `image_ops.rs`) and agents
    (`daemon.rs` / `legion-jail`) give `legion_image::Client` a dedicated
    cluster-registry HTTPS client trusting the cluster CA and presenting the
    node's mTLS certificate (`Credentials`), refreshed automatically on cert
    renewal and CA rotation. External registries continue using the system-CA
    client and never receive the cluster's mTLS certificate.
  - *In-cluster builds*: `legion-manager` passes the cluster CA PEM, the
    canonical registry address, and a short-lived namespace-scoped push token
    to the builder node in `BuildOptions`; `legion-agent` writes the CA PEM
    privately and passes `--ca-cert` and `--cluster-registry` to
    `legion local push` and `legion local attest`.
  - *External clients*: `legion local` accepts `--ca-cert` and
    `--cluster-registry` and automatically loads the cluster CA and client
    identity from the user's Legion client bundle (`client.pem`) when targeting
    `local://`. Standard OCI tools (`podman`, `skopeo`, `curl`) verify the
    registry natively with the cluster CA (because the server cert carries real
    IP/DNS SANs) and authenticate via `legion registry login` or
    `legion registry token`.
- **Reference shorthand (`local://<ns>/<name>:<tag>`)**: distinct from
  node-local `localhost/...` images (which no registry serves),
  `local://<namespace>/<name>[:<tag>][@<digest>]` addresses the cluster
  registry while staying independent of any manager's IP address. `Build`
  accepts `local://<ns>/<name>:<tag>` without `pushSecret` and records
  `local://<ns>/<name>@sha256:<digest>` on `status.pinned` and `rollout`.
  `Service`, `Job`, and `CronJob` pull `local://` images without
  `imagePullSecrets`, and `ImagePolicy` patterns (`local/<ns>/**` or
  `local://<ns>/**`) and cosign signatures/attestations work seamlessly.
  Protocol version `7` gates scheduling `local://` pods and builds onto agents
  that understand the cluster registry.
- **Authentication and namespace RBAC**: every repository lives under a
  namespace prefix (`<namespace>/<name>[/...]`).
  - *mTLS*: `admin` and `manager` certificates have full pull/push/delete
    rights across all namespaces; `worker` certificates are pull-only (and
    `Objects.Apply` verifies that a user referencing `local://<other-ns>/...`
    from a workload holds at least `view` in `<other-ns>`, and for a `Build`
    holds `edit` in `<ns>`, preventing cross-namespace exfiltration); `user`
    certificates are checked against live `RoleBinding`s (`view` for pull and
    catalog filtering, `edit`/`admin` for push and delete).
  - *Bearer / Basic tokens*: stateless HMAC-SHA256 tokens signed with a
    cluster-wide key in `legion-system` (`registry-token-key`) so every manager
    verifies them without Raft writes. Supports OCI Distribution v2 token
    challenges (`/v2/token`) and direct `Bearer`/`Basic` auth. `Build`
    receives a 2-hour token scoped strictly to `<ns>/*:pull,push`; users obtain
    scoped tokens via `Cluster.RegistryToken` (`legion registry token` /
    `legion registry login`), still checked against live `RoleBinding`s.
- **OCI Distribution v2 endpoints**: `GET /v2/`, `GET /v2/token`,
  `HEAD`/`GET /v2/<name>/blobs/<digest>` (with `Range`),
  `POST`/`PATCH`/`PUT`/`GET`/`DELETE /v2/<name>/blobs/uploads/...` (monolithic,
  chunked, and cross-repo `?mount=...&from=...` with RBAC check on source),
  `HEAD`/`GET`/`PUT`/`DELETE /v2/<name>/manifests/<ref>` (tag or digest,
  digest-verified), `GET /v2/<name>/tags/list`, `GET /v2/_catalog` (RBAC
  filtered), and `GET /v2/<name>/referrers/<digest>` (OCI 1.1 referrers +
  `artifactType` filter).
- **Garbage collection**: periodic mark-and-sweep on the leader
  (`--registry-gc-interval`, default `1h`) and on-demand via
  `Cluster.RegistryGc` (`legion registry gc` / console). Marks every manifest
  referenced by a live tag, every `local://` digest referenced by any
  `Service`, `Job`, `CronJob`, `Task` (including `status.images.resolved` and
  `update.previousImages` for rollback safety), and their transitive closure
  (index children, config and layer blobs, OCI 1.1 referrers, and cosign
  `.sig`/`.att` tag manifests). Sweeps unmarked manifests and blobs older than
  the grace window (default 15 minutes) plus abandoned uploads older than
  2 hours, avoiding races with in-flight pushes.

### 6.11 Workload identities

Workloads (`Service`, `Job`, `CronJob`) can opt in to short-lived, auto-rotated
cryptographic identities signed by the cluster CA, enabling service-to-service
mTLS, least-privilege Legion API and built-in cluster registry access without
static user certificates, and optional OIDC JWT federation.

- **Spec (`PodSpec.identity`)**: opt-in per pod so existing workloads are
  unchanged:
  ```yaml
  pod:
    identity:
      enabled: true                         # default true when block is present
      mountPath: /var/run/legion/identity   # default; read-only nullfs dir
      ttl: 24h                              # default 24h (min 1m, max 168h / 7d)
      token: true                           # optional ES256 OIDC JWT at <mountPath>/token
      audiences: ["sts.amazonaws.com"]      # optional; implies token: true
  ```
  Admission validates `mountPath` (clean absolute path, no collision with
  `volumeMounts`, `secrets`, `configs`, `/etc/resolv.conf`, or `/etc/hosts`),
  `ttl` bounds (`1m..=168h`), and `audiences` (up to 16 printable ASCII strings
  without whitespace), and refuses `identity` on bhyve VM pods (which do not
  mount jail `nullfs` directories).
- **Protocol 8 gating**: `identity` is omitted from JSON when unset. Protocol
  version `8` (`WORKLOAD_IDENTITY_PROTOCOL`) gates pods with
  `identity.enabled: true` onto agents speaking protocol `>= 8`, preserving
  rolling-upgrade safety.
- **SPIFFE X.509 SVID and SANs**: each workload certificate uses
  `legion_pki::Role::Workload` (`O = workload`), carries `DigitalSignature` +
  `KeyEncipherment` and both `ClientAuth` and `ServerAuth` extended key usages
  (so a single certificate serves both peer mTLS and API client auth), and
  embeds:
  - **SPIFFE URI SAN**: `spiffe://<trust-domain>/ns/<ns>/svc/<service>` for
    Services (`job/<job>` for standalone Jobs, `cronjob/<cronjob>` for Jobs
    owned by a `CronJob`). `<trust-domain>` defaults to `legion.local` and may
    be overridden per cluster with `--trust-domain`.
  - **DNS SANs** (for Services): `<svc>`, `<svc>.<ns>`, `<svc>.<ns>.legion`
    (plus `<svc>-<n>.<svc>.<ns>` and `<svc>-<n>.<svc>.<ns>.legion` for
    stateful replicas).
  - **Subject CN**: `service:<ns>/<svc>` (or `job:<ns>/<job>`,
    `cronjob:<ns>/<cj>`).
- **Key custody and verified issuance (`Dispatcher.IssueWorkloadIdentity`)**:
  private keys are generated by the agent in memory and written only to the
  pod's private `0700` `tmpfs` (never touching ZFS disk or crossing the
  network). The agent sends a PKCS#10 CSR plus `(namespace, task, uid)` to
  `Dispatcher.IssueWorkloadIdentity`, which forwards to the Raft leader on a
  consistent read (`consistent()`). The leader verifies the calling worker
  certificate, confirms the task exists, matches `uid`, is assigned to that
  exact node, is active (`!is_terminal()` and `desiredState == running`), and
  has `identity.enabled == true`. All subject names, SPIFFE URI, DNS SANs,
  TTL, and JWT audiences are derived strictly from the stored `TaskSpec` (any
  CSR subject/SANs are ignored).
- **FreeBSD `tmpfs` directory mount and atomic symlink swap**: on FreeBSD,
  nullfs-mounting a single file pins its vnode and hides host-side atomic
  renames. Instead, the agent creates `<files-dir>/<task-uid>/identity/` inside
  the task's private `0700` `tmpfs` and nullfs-mounts that *directory*
  read-only into every init and app container at `mountPath`. Files are
  materialized into a versioned subdirectory (`..data_<gen>/`) and swapped
  atomically via `rename(..data_tmp, ..data)` behind static symlinks:
  - `cert.pem` -> `..data/cert.pem` (X.509 workload certificate)
  - `key.pem` -> `..data/key.pem` (ECDSA P-256 private key)
  - `ca.pem` -> `..data/ca.pem` (cluster CA trust bundle, including cross/previous CAs during CA rotation)
  - `bundle.pem` -> `..data/bundle.pem` (`legion_pki::Bundle` PEM combining CA, cert, and key — directly usable with `legion --identity` / `LEGION_IDENTITY`)
  - `spiffe-id` -> `..data/spiffe-id` (plain-text SPIFFE URI)
  - `token` -> `..data/token` (ES256 JWT, present when `token: true` or `audiences` is non-empty)
  Files are mode `0444` inside the `0700` host-root-owned `tmpfs` (matching
  `Secret` staging in `files.rs`) so non-root container UIDs can read their own
  credentials while host users and other pods cannot traverse the directory.
  The agent also injects `LEGION_IDENTITY_DIR`, `LEGION_IDENTITY` (pointing to
  `bundle.pem`), `LEGION_SPIFFE_ID`, and `LEGION_SERVER` (when a reachable
  manager address is known) unless overridden by container `env`.
- **Automatic rotation and adoption**: each task worker schedules renewal at
  two-thirds of `ttl` (leaving a one-third safety window) and also triggers an
  immediate rotation whenever the cluster CA rotates (detected via heartbeat
  `CaAdvice.issuer`). On rotation, the agent generates a fresh keypair and CSR,
  fetches a new certificate (and JWT if enabled), writes a new `..data_<gen>/`
  directory, atomically swaps `..data`, and removes the previous generation.
  Transient manager errors retry with backoff (5 s to 30 s) while keeping the
  current valid credentials intact. When an agent restarts and adopts a running
  pod, it reads the existing certificate's expiry from `tmpfs` and resumes
  rotation without restarting the pod.
- **RBAC and cluster registry integration**: `RoleBinding.spec.user` accepts
  `service:<ns>/<svc>`, `job:<ns>/<job>`, and `cronjob:<ns>/<cj>` (each
  validated as DNS labels). By default a workload certificate has *zero* API or
  registry permissions until an explicit `RoleBinding` grants `view`, `edit`,
  or `admin` in one or more namespaces. Workloads can never access
  cluster-scoped resources (`Node`, `Namespace`, `ImagePolicy`, etc.),
  `Dispatcher`, `Raft`, or `ConsoleCode` login minting. Rights are evaluated
  live on every request and re-checked every 5 s on open watches, so deleting
  or downgrading a `RoleBinding` revokes access immediately. Workload
  certificates presenting mTLS to the built-in cluster registry (§6.10) are
  authorized through the same live `RoleBinding`s (`view` = pull, `edit`/`admin`
  = push and delete).
- **Optional OIDC discovery and ES256 JWTs**: when `token: true` or `audiences`
  is set, the leader mints an RFC 7519 ES256 JWT signed by a cluster-wide
  P-256 keypair stored in `legion-system` (`workload-oidc-key`, generated
  lazily on first use). Claims include `iss` (the console HTTPS URL if
  configured, else `https://<trust-domain>`), `sub` (SPIFFE URI), `aud`, `iat`,
  `nbf`, `exp`, `jti`, and a `legion` object (`namespace`, `service`, `kind`,
  `task`, `uid`). Managers serving the HTTPS console expose standard
  unauthenticated read-only discovery endpoints at
  `GET /.well-known/openid-configuration` and `GET /.well-known/jwks.json` so
  external verifiers and cloud IAM providers can validate workload JWTs.

### 6.12 Auto-rollout on data change and external secrets

Two complementary capabilities close the loop between configuration/secret
updates and running workloads without introducing external operators:

#### Automatic rollout on `Config`/`Secret` change

- **Opt-in `Service.spec.update.rollOnDataChange`** (boolean, default `false`):
  when `true`, the leader's Service controller includes `Kind::Config` and
  `Kind::Secret` in its atomic store snapshot and hashes every runtime data
  object referenced by the pod (`PodSpec::container_data_refs()`: container
  file mounts `secrets`/`configs`, `env[].secret`/`env[].config`, and VM
  `cloudInit.userDataSecret`/`userDataConfig`; `imagePullSecrets` are excluded
  so rotating registry credentials does not restart running containers).
- **Digest format and wire compatibility**:
  - The controller computes a deterministic SHA-256 over sorted `(kind, name,
    state, len, bytes)` entries and truncates to 32 lowercase hex characters
    (128 bits). If the pod references no Configs or Secrets, or if
    `rollOnDataChange` is `false`, the digest is empty.
  - Each newly created `Task` carries the digest in its metadata label
    `legion.data-digest`, and `Service.status.dataDigest` records the last
    observed digest. Because labels and optional status fields are ignored by
    older agents, no agent protocol bump is required and existing Services
    never spuriously roll on cluster upgrade.
- **Rolling-update integration**:
  - A task is considered current only when `task.spec.pod == service.spec.pod`
    and (when `rollOnDataChange` is `true`) its `legion.data-digest` label
    equals the current digest.
  - When a referenced `Config` or `Secret` changes (by manual apply, GitOps,
    or external-secret sync), the controller starts a normal rolling update
    respecting `parallelism`, `delay`, `order` (`stop-first` / `start-first`),
    `monitor`, `failureAction`, and `snapshot`.
  - If a data-only rollout fails under `failureAction: rollback`, the update
    pauses instead of looping (since reverting `Service.spec` cannot revert
    the `Config` or `Secret` object).

#### External and `age`-encrypted `Secret`s

`Secret.spec` accepts an optional `external` block (mutually exclusive with
user-supplied `data`/`text` on `Objects.Apply`, and forbidden on `Kind::Config`):

```yaml
apiVersion: legion/v1
kind: Secret
metadata:
  name: db-password
  namespace: shop
spec:
  external:
    refreshInterval: 5m         # default 5m for remote providers; 10s..=24h
    # Exactly one provider:
    vault:
      addr: https://vault.internal:8200
      path: secret/data/shop/db # KV v2 (`data.data.<key>`) or KV v1 (`data.<key>`)
      key: password             # optional JSON field; omit for raw JSON
      namespace: ""             # optional X-Vault-Namespace
      authSecret: vault-token   # Secret in same namespace with Vault token
      caSecret: vault-ca        # optional PEM CA bundle Secret in same namespace
    aws:
      region: us-east-1
      secretId: prod/shop/db
      versionStage: AWSCURRENT  # optional
      key: password             # optional JSON field from SecretString
      endpoint: ""              # optional custom endpoint (VPC / LocalStack)
      authSecret: aws-creds     # Secret in same namespace (JSON or KEY\nSECRET)
      caSecret: aws-ca          # optional PEM CA bundle Secret
    s3:
      target: prod-backups      # existing cluster BackupTarget (admin-only on Apply)
      # OR inline namespace-scoped S3 settings:
      endpoint: https://s3.internal:9000
      region: us-east-1
      bucket: shop-secrets
      authSecret: s3-creds      # Secret in same namespace
      caSecret: s3-ca           # optional PEM CA bundle Secret
      key: shop/db-password
      jsonKey: password         # optional JSON field extraction
    age:
      ciphertext: |             # ASCII-armored or base64 binary age v1 ciphertext
        -----BEGIN AGE ENCRYPTED FILE-----
        ...
        -----END AGE ENCRYPTED FILE-----
      keySecret: gitops-age-key # Secret in same namespace holding AGE-SECRET-KEY-1...
```

- **Leader-side reconciler (`external_secrets.rs`)**: runs only on the Raft
  leader (`while_leading`), watches store changes (waking immediately when an
  external `Secret`, its `authSecret`/`keySecret`/`caSecret`, or
  `syncRequestedAt` changes), and refreshes remote providers on
  `refreshInterval` (with exponential backoff `10s`..=`5m` on consecutive
  errors). `age` secrets decrypt on demand without periodic network polling.
- **Materialization & failure retention**:
  - On successful fetch/decryption (enforcing the existing 500 KiB `MAX_DATA`
    cap), the leader writes the base64 plaintext into `Secret.spec.data` (only
    when bytes actually changed, avoiding unnecessary Raft writes and
    rollouts) and updates `Secret.status` (`state`, `provider`, `lastSync`,
    `lastAttempt`, `digest` `sha256:<16-hex>`, `message`, `consecutiveFailures`).
  - On failure, the previous `Secret.spec.data` is retained untouched so
    running and newly scheduled pods keep working with the last known good
    value, `Secret.status.state` transitions to `error`, and
    `AlertKind::ExternalSecretSyncFailed` fires until the next successful sync.
  - While an external `Secret` has never succeeded yet (`spec.data` absent),
    `Dispatcher::data` returns `None` so agents wait cleanly in `preparing`.
- **Idempotency, multi-tenancy & redaction**:
  - On `Objects.Apply`, `keep_markers` preserves the leader-populated
    `Secret.spec.data` and `syncRequestedAt` whenever `spec.external` matches
    the stored source, so `legion apply` and GitOps re-syncs are no-ops.
  - All `authSecret`, `keySecret`, and `caSecret` references are strictly
    same-namespace; referencing a cluster `BackupTarget` via `s3.target`
    requires `Verb::Read` on `Kind::BackupTarget` at `Objects.Apply` time.
  - `Secret.status`, `GitRepo.status.diff`, and `audit` events never include
    plaintext values, auth tokens, AWS keys, or `age` private keys; error
    messages are truncated and scrubbed.

### 6.13 Request-based autoscaling and scale-to-zero

Extends the built-in autoscaler (§3.3) with HTTP traffic metrics from the
agents' built-in `Route` ingress proxy (§5.8) and optional scale-to-zero
(`min: 0`) for stateless `replicated` Services, with zero external metrics
servers or serverless operators (protocol 9).

- **API (`Service.spec.autoscale`, `AutoscaleStatus`)**:
  - New optional traffic targets on `Autoscale`:
    - `rps: Option<u32>` — target HTTP requests per second per ready replica
      (cluster-wide RPS across all ingress proxies divided by replica count;
      `>= 1`).
    - `concurrency: Option<u32>` — target concurrent in-flight HTTP requests
      per ready replica (`>= 1`).
    - `p95Latency: Option<Duration>` — target cluster-wide p95 HTTP response
      latency (`1ms..=60s`).
  - Scale-to-zero fields (stateless `ServiceMode::Replicated` only):
    - `min: 0` is permitted when at least one HTTP traffic target (`rps`,
      `concurrency`, or `p95Latency`) is set. `ServiceMode::Stateful` and
      `ServiceMode::Global` remain rejected by `autoscale` admission.
    - `idleTimeout: Option<Duration>` — how long zero HTTP traffic must
      persist before scaling from `1` down to `0` (`>= 1s`; only valid when
      `min == 0`; defaults to `downDelay`).
    - `wakeTimeout: Option<Duration>` — how long an ingress proxy holds an
      incoming HTTP request while waiting for a scaled-to-zero replica to
      become ready (`1s..=120s`, default `30s`; only valid when `min == 0`).
    - `maxWakeQueue: Option<u32>` — maximum concurrent HTTP requests held
      per node while waking a Service (`1..=4096`, default `256`; only valid
      when `min == 0`). Requests beyond the cap fail fast with `503 Service
      Unavailable` and `Retry-After: 1`.
  - CPU/memory container `requests` remain required only when `cpu` or
    `memory` targets are configured; pure traffic-scaled Services need no
    CPU/memory requests. Omitting `spec.replicas` starts at `autoscale.min`
    (so `min: 0` starts scaled to zero unless `replicas >= 1` is explicit).
  - `AutoscaleStatus` records observed cluster-wide `rps` (rounded to
    tenths), `inFlight`, `p95LatencyMs`, and `scaledToZero: bool` alongside
    `replicas`, `cpu`, `memory`, and `message`.
- **Per-Service ingress metrics & leader aggregation**:
  - Each agent's HTTP and HTTPS ingress listeners share a single
    `IngressMetrics` collector keyed by `(namespace, service)`.
  - Per service, the agent maintains an atomic `in_flight` gauge (released
    via RAII guard on drop) and a 5-second sliding ring buffer of 1-second
    buckets holding request counts and a 17-bucket millisecond latency
    histogram (`[1, 2, 5, 10, 25, 50, 100, 200, 350, 500, 750, 1000, 2000,
    5000, 10000, 30000, +Inf]`).
  - On every `Dispatcher.Heartbeat` (~2 s), agents include a compact JSON
    snapshot (`HeartbeatRequest.ingress_json`, field 8) of active/recently
    active services (evicting entries idle for >10 s). The leader replaces
    each node's entry in `Usage` (expiring silent nodes after `FRESH` = 60 s)
    and aggregates across all reporting nodes: summing `rps`, summing
    `in_flight`, and summing histogram buckets element-wise to derive a true
    cluster-wide approximate p95 latency.
  - Manager Prometheus metrics (`/metrics`) expose
    `legion_ingress_requests_per_second`, `legion_ingress_in_flight`,
    `legion_ingress_p95_latency_ms`, and `legion_service_scaled_to_zero`.
- **Autoscaler math & stabilization**:
  - For `current >= 1`, each configured target (`cpu`, `memory`, `rps`,
    `concurrency`, `p95Latency`) proposes a replica count with ±10% deadband
    (`TOLERANCE = 0.1`), and the highest recommendation wins:
    - `rps`: `ceil(total_rps / target_rps)`
    - `concurrency`: `ceil(total_in_flight / target_concurrency)`
    - `p95Latency`: `ceil(current * p95_ms / target_ms)` (when samples exist;
      `0` when traffic is completely idle)
  - Scale-up is immediate. Scale-down above `0` respects `downDelay`
    (stabilization window). Scaling from `>= 1` to `0` (`min == 0`) requires
    `recommended == 0` and at least `idleTimeout` since the leader last saw
    traffic, a wake RPC, or first observed the Service running (so a newly
    elected leader or freshly woken replica never scales to zero prematurely).
  - `maxUnavailable` applies only to voluntary disruptions (updates and
    drains) across wanted slots and never blocks scaling down to zero.
- **Scale-to-zero fast-path wake-up (`Dispatcher.WakeService`) & proxy queue**:
  - `ServiceEndpoints` carries an optional `scale_to_zero: Option<ScaleToZeroEndpoint>`
    (`wakeTimeoutMs`, `maxWakeQueue`) populated only when a Service has
    `autoscale.min == 0` and is neither `stopped` nor `paused` (omitted via
    `skip_serializing_if` otherwise; ignored cleanly by protocol `< 9` agents).
  - When a protocol-9 ingress proxy matches a `Route` to a Service with
    `ready.is_empty()` and `scale_to_zero: Some(cfg)`:
    1. Acquires a per-service wake queue slot (bounded by `cfg.max_wake_queue`;
       overflow returns `503 Service Unavailable` + `Retry-After: 1`).
    2. Coalesces concurrent wake requests per service (at most one
       `Dispatcher.WakeService` RPC per second per node while waking).
       Follower managers forward `WakeService` to the Raft leader.
    3. On the leader, `WakeService` validates the Service is eligible
       (`Replicated`, `autoscale.min == 0`, not stopped/paused), records the
       wake timestamp in `Usage`, and immediately notifies the controller
       loop (`<1 ms` wake latency vs the 5 s periodic pass) to schedule at
       least 1 replica (or more if queued demand already warrants it).
    4. If `WakeService` returns `accepted: false`, the proxy fails fast with
       `503`. Otherwise, queued requests wait on the `endpoints` watch channel
       until `ready` becomes non-empty (respecting readiness probes) or
       `wake_timeout` expires (`504 Gateway Timeout`).
    5. On the first connect after a cold-start wake, brief `ConnectionRefused`
       errors (for containers without explicit readiness probes still binding
       their socket) are retried with 50 ms backoff until the wake deadline so
       the waking request succeeds transparently.
- **Rolling-upgrade compatibility (protocol 9)**:
  - `protocol::SPEAKS` bumps to `9` (`OLDEST` remains `1`). Protocol-8 agents
    omit `ingress_json` and ignore `ServiceEndpoints.scale_to_zero`;
    protocol-9 agents handle `Unimplemented` from older managers gracefully.

### 6.14 Imperative one-liner CLI (`legion run` and `legion expose`)

Two client-side imperative commands lower day-0 friction to match Docker Swarm
and Kubernetes without adding a separate server-side API or agent protocol bump.
Both construct standard declarative `legion/v1` objects (`Volume`, `Service`,
`Route`), validate them locally through `legion_api::admit::admit`, and either
apply them via `Objects.Apply` or emit clean YAML/JSON (`--dry-run`) so quick
experiments graduate straight into GitOps repositories.

- **Flag discipline**: flags stay intentionally compact and aligned with the Web
  Console's Guided Deploy and Guided Route forms rather than mirroring every
  nested YAML field. Anything beyond the common path uses `--dry-run -o yaml`
  and `legion apply -f`.
- **`legion run <name> --image <img[:tag]> [flags] [-- <command>...]`**:
  - Core flags: `-n/--namespace` (default `default`), `--replicas` (default `1`),
    `-p/--port` (repeatable: `<container>[/tcp|/udp]` for cluster-internal VIP
    ports, or `<published>:<container>[/tcp|/udp]` for ingress mesh publishing),
    `-e/--env KEY=VALUE` (repeatable, literal values),
    `-v/--volume` (repeatable: `<name>:<path>[:<size>][:ro]` mounting an
    existing `Volume` or also declaring a new `Volume` when `<size>` is given,
    plus `tmpfs:<path>[:<size>]` for in-memory scratch space), `--memory`
    (sets `requests.memory` and `limits.memory`), `--cpu` (`requests.cpu`),
    `--probe-http <path>` (readiness HTTP probe on the first TCP port),
    `-l/--label KEY=VALUE` (repeatable), and optional trailing `-- <command>...`.
  - Inline Route flags: `--route <host>` (creates a companion `Route` named
    `<name>` targeting the first TCP `--port`), `--route-path <path>` (default
    `/`), `--acme` (enables Let's Encrypt HTTP-01 with `tls.secret` defaulting
    to `<name>-tls`, truncated safely within 63 DNS-label chars),
    `--acme-email <email>`, and `--tls-secret <secret>` (existing TLS Secret, or
    custom Secret name when combined with `--acme`).
  - Execution: `--dry-run` (`-o yaml` default, or `-o json`) runs completely
    offline with no cluster connection and prints minimal, canonical manifests
    that round-trip cleanly through `legion apply -f -`. Live execution ensures
    a non-`default` namespace exists when missing (ignoring `PermissionDenied`
    for namespace-scoped users) and applies objects in dependency order
    (`Volume` -> `Service` -> `Route`).
- **`legion expose <service> --host <host> [flags]`**:
  - Creates or updates a `Route` targeting `<service>` in `-n/--namespace`
    (default `default`), named `--name <route>` (default `<service>`).
  - Flags: `--path <path>` (default `/`), `--port <u16>` (optional backend TCP
    port), `--protocol <http1|h2c|grpc>` (`grpc` aliases `h2c`),
    `--strip-prefix` / `--rewrite-path <path>` (mutually exclusive),
    `--retries <0..=5>`, `--acme`, `--acme-email <email>`,
    `--tls-secret <secret>`, `-l/--label KEY=VALUE`, and `--dry-run`
    (`-o yaml|json`, offline).

### 6.15 Multiplexed Service logs and log shipping (`LogSink`)

Two complementary observability primitives cover interactive multi-replica debugging and durable off-node log retention:

- **Multiplexed Service and label-selector log tailing (`legion logs`)**:
  - Bare `legion logs <task-or-service>` keeps its existing single-task stream behavior for backward compatibility.
  - `legion logs [-f] service/<name>` (alias `svc/<name>`), `legion logs [-f] job/<name>`, and `legion logs [-f] -l key=val` (repeatable label selector in `-n/--namespace`, matching owning Services/Jobs and Tasks) stream all matching replicas and their app containers concurrently (filtered to `--container <name>` when given).
  - Each line is line-buffered per `(task, container)` stream so concurrent replicas never interleave mid-line, and printed with a deterministic ANSI-colored `[task/container]` prefix (plain prefix when stdout is not a TTY, `NO_COLOR` is set, or `--no-color` is passed; optional `--timestamps` prepends RFC 3339 timestamps).
  - With `-f/--follow`, the CLI watches `Kind::Task` (and `Kind::Service`/`Kind::Job` for `-l` selectors) via `Objects.Watch` from the initial list version: newly spawned tasks during rolling updates or scale-ups are attached automatically (with `tail: None` so startup lines of new replicas are never dropped, retrying transient `NotFound` while containers start), and completed or deleted task streams close cleanly without ending the session. No new server RPC is required; standard RBAC applies.
- **Off-node log shipping (`Kind::LogSink`, agent protocol 10)**:
  - **Scope & credentials**: `Kind::LogSink` is namespaced (`namespace` defaults to `default`). By default a sink ships logs only from tasks in its own namespace (optionally narrowed by `spec.service` and/or `spec.selector` matching the owning Service/Job or Task labels). Setting `spec.allNamespaces: true` ships across every namespace and is restricted to the cluster admin on `Objects.Apply`. All inline credential secrets (`loki.authSecret`, `loki.caSecret`, `otlp.headersSecret`, `otlp.caSecret`, `s3.authSecret`, `s3.caSecret`, `syslog.caSecret`) reference `Secret` objects in the sink's own namespace. `s3.target` may reference a cluster-scoped `BackupTarget` (requiring `Verb::Read` on `Kind::BackupTarget` on `Objects.Apply`, matching external S3 secrets).
  - **Structured JSON record format**: every captured container line is formatted as JSON containing `ts` (RFC 3339 UTC with nanosecond precision), `ts_ns`, `namespace`, `service`, `task`, `container`, `node`, `stream` (`"stdout"` or `"stderr"`), and `line`.
  - **Destinations** (exactly one of four):
    - `loki`: pushes batched streams to Loki `/loki/api/v1/push` with labels `{namespace, service, task, container, node, stream}` plus optional static `labels`, `tenantId` (`X-Scope-OrgID`), `authSecret` (`user:pass` Basic or Bearer token), and `caSecret`.
    - `otlp`: pushes OpenTelemetry OTLP/HTTP JSON (`ExportLogsServiceRequest`) to `endpoint` with resource/log attributes, optional `headersSecret` (`Key: Value` lines or JSON object), and `caSecret`.
    - `s3`: uploads batched NDJSON (or gzip-compressed `.ndjson.gz` when `compress: true`, the default) via AWS SigV4 `PUT` under `<prefix>/<namespace>/<service>/<YYYY>/<MM>/<DD>/<node>-<ts_ms>-<seq>.ndjson[.gz]`, using either a `BackupTarget` (`target`) or inline `endpoint`/`region`/`bucket`/`accessKeyId`/`authSecret`/`virtualHosted`/`caSecret`.
    - `syslog`: delivers RFC 5424 structured messages (`<PRI>1 <ts> <node> <appName> - - - <json>`) over `udp`, `tcp`, or `tls` (with optional `caSecret`, `facility` default `local0`, and `appName`).
  - **Agent backpressure & bounded buffering**:
    - Agents tail active containers asynchronously via `Runtime::logs` (reading the container's on-disk log file without ever interposing on jail stdout/stderr pipes, so an unreachable sink never stalls a jail or `legion logs`).
    - Each `LogSink` owns a two-tier bounded queue with configurable `spec.buffer`:
      1. In-memory FIFO bounded strictly by `maxMemoryBytes` (default `4Mi`, range `64Ki..=64Mi`).
      2. Optional on-disk spill ring under `<data-dir>/log-buffers/<namespace>--<name>/` bounded strictly by `maxDiskBytes` (default `16Mi`, range `0..=512Mi`; `0` disables disk spill) stored as fixed-cap segment files.
    - Enqueueing is O(1) and non-blocking: when memory fills, the shipper spills oldest batches to disk up to `maxDiskBytes`; when both tiers are full, oldest records are dropped and counted in `dropped`. Delivery batches up to `batchLines` (default `200`, max `5000`) or `flushInterval` (default `2s`, range `200ms..=60s`), retries failures with capped exponential backoff (`1s..=30s`), and cleans up its spill directory when the `LogSink` is deleted.
  - **Control plane & protocol 10**:
    - `protocol::SPEAKS` bumps to `10` (`OLDEST` remains `1`).
    - New `Dispatcher.LogSinks` server-streaming RPC delivers resolved `LogSink` configs (with credentials resolved on the manager) scoped strictly to sinks that match namespaces with tasks assigned to that node or `allNamespaces: true`, preserving worker secret isolation.
    - Agents report per-sink counters (`sent`, `dropped`, `errors`, `bufferedBytes`, `lastSentMs`, `lastError`, `lastErrorMs`) via `HeartbeatRequest.logsinks_json` (throttled and on error transitions); the leader aggregates per-node status onto `LogSink.status.nodes` and exposes `legion_logsink_lines_sent_total`, `legion_logsink_lines_dropped_total`, `legion_logsink_errors_total`, and `legion_logsink_buffered_bytes` on `/metrics`.
    - Protocol < 10 agents ignore `LogSink` shipping cleanly; protocol-10 agents tolerate `Unimplemented` from protocol < 10 managers without disrupting workloads.

### 6.16 Multi-cluster CLI contexts, `placement.maxReplicasPerNode`, and FreeBSD distribution

Three operational improvements round out multi-cluster workflows, replica density control, and FreeBSD packaging with zero agent protocol changes:

- **Multi-cluster CLI contexts (`legion context`, alias `ctx`)**:
  - **File location**: `$LEGION_CONTEXTS_FILE` when set and non-empty; else `$XDG_CONFIG_HOME/legion/contexts.yaml`; else `$HOME/.config/legion/contexts.yaml` (`%USERPROFILE%\.config\legion\contexts.yaml` on Windows).
  - **Schema** (YAML, `deny_unknown_fields`):
    ```yaml
    current: prod
    contexts:
      prod:
        server: 10.78.0.10:7470
        identity: /home/ops/.config/legion/prod-admin.pem
        namespace: shop       # optional default namespace for namespaced commands
    ```
  - **Security & permissions**: `contexts.yaml` stores connection references only (`server`, `identity` file path, optional `namespace`) — never inline private keys. Parent directories are created with mode `0700` and writes are atomic (temp file + rename) with mode `0600` on Unix. Loading an existing file whose permissions expose group/other bits (`mode & 0o077 != 0`) emits a warning to stderr.
  - **Subcommands** (all offline, requiring no cluster connection):
    - `legion context add <name> --server <addr> --identity <path> [--namespace <ns>] [--use]`
    - `legion context use <name>`
    - `legion context current`
    - `legion context unset`
    - `legion context list [-o table|yaml|json]`
    - `legion context rm <name>`
  - **Precedence** (highest to lowest):
    1. Explicit CLI flags (`--server`, `--identity`, subcommand `-n/--namespace`).
    2. Environment variables (`LEGION_SERVER`, `LEGION_IDENTITY`, `LEGION_NAMESPACE`).
    3. Selected context (`--context <name>` > `LEGION_CONTEXT` > `current` in `contexts.yaml`). An explicit `--context`/`LEGION_CONTEXT` or `current` pointing to an unknown context fails loudly rather than silently targeting localhost.
    4. Built-in defaults (`127.0.0.1:7470`, `/var/lib/legion/admin.pem`, `default`).
  - **Default namespace scoping**: a context `namespace` (or `LEGION_NAMESPACE`) replaces the `"default"` fallback on namespaced commands (`get`/`list`/`delete` on namespaced kinds, `run`, `expose`, `logs`, `exec`, `port-forward`, `scale`, `update`, `rollback`, `restart`, `stop`, `start`, `pause`, `resume`, `events`, `volume`, `replication`, `job`, `autoscale`, `secret`, `build`, `app deploy`). Commands whose omitted `-n` intentionally means all namespaces (`audit`, `watch`, `top`, `quota`, `availability`, `alert`, `stack list`), the stack name (`stack deploy|convert|rm`), or the manifest's own namespace (`apply`, `diff`, `volume restore`) keep their existing semantics.
- **Per-node replica cap (`placement.maxReplicasPerNode`)**:
  - Optional integer (`u32`, `>= 1`) on `Placement` (`Service.spec.placement` and `Job.spec.placement`), serialized as `maxReplicasPerNode` and omitted when unset. Admission rejects `0`. Docker Compose `deploy.placement.max_replicas_per_node` maps directly to `placement.maxReplicasPerNode`.
  - Enforced directly in `controller::plan::schedule`: any candidate node already running or assigned at least `maxReplicasPerNode` placed tasks of the same owner (`load[node].per_service[owner] >= cap`) is skipped with rejection reason `maxReplicasPerNode`.
  - Because `dryrun` and `legion node drain --dry-run` run the same planner simulation (`Sim`), draining or removing a node that leaves too few nodes to satisfy `maxReplicasPerNode` automatically surfaces the unschedulable replicas. As with required self `antiAffinity`, `update.order: start-first` requires spare capacity under the cap (or `stop-first` when `replicas == eligible_nodes * maxReplicasPerNode`).
- **FreeBSD `amd64`/`aarch64` distribution and port (`sysutils/legion`)**:
  - `packaging/freebsd/port/` mirrors the upstream FreeBSD port `sysutils/legion` (`ONLY_FOR_ARCHS= aarch64 amd64`, committed in ports via FreeBSD bug 300441). `Makefile.crates` is kept in sync with `Cargo.lock` in `Uses/cargo.mk` format, `packaging/freebsd/release.sh` produces native release tarballs for the host architecture (`amd64` or `aarch64`), and `.github/workflows/ci.yml` runs `cargo test --workspace` on FreeBSD 15.1 for both `x86_64` and `aarch64`.

## 7. Object model

Every object has the same envelope:

```yaml
apiVersion: legion/v1
kind: Service
metadata:
  name: web
  namespace: shop
  labels: { app: web, tier: front }
  # set by the server:
  uid: 01J...
  version: 18342       # Raft index of last write
  generation: 7        # bumps on spec changes only
spec: { ... }
status: { ... }        # written by controllers and agents only
```

Kinds: `Namespace`, `Node`, `Service`, `Job`, `CronJob`, `Task` (internal, read
only), `Secret`, `Config`, `Volume`, `NetworkPolicy`, `Route` (ingress),
`RoleBinding`.

### Example service

```yaml
apiVersion: legion/v1
kind: Service
metadata: { name: web, namespace: shop }
spec:
  mode: replicated            # replicated | global | stateful
  replicas: 3
  pod:
    initContainers:
      - name: migrate
        image: registry.example/shop/web:1.4
        command: ["/app/migrate"]
    containers:
      - name: web
        image: registry.example/shop/web:1.4
        ports: [{ name: http, containerPort: 8080 }]
        env: [{ name: DB_URL, secret: db-url }]
        resources:
          requests: { cpu: 500m, memory: 256Mi }
          limits:   { cpu: 1, memory: 512Mi, maxproc: 256 }
        probes:
          readiness: { http: { path: /ready, port: http }, period: 5s }
          liveness:  { http: { path: /live,  port: http }, failureThreshold: 3 }
        volumeMounts: [{ name: uploads, path: /var/uploads }]
      - name: log-shipper
        image: registry.example/tools/shipper:2
    volumes:
      - name: uploads
        volume: { name: uploads }
    imagePullSecrets: [registry-login]   # Docker configs, §6.1
    restartPolicy: { condition: on-failure, maxAttempts: 5, delay: 5s }
  placement:
    constraints: ["node.labels.disk == ssd"]
    preferences: [{ spread: node.labels.zone }]
    tolerations: [{ key: dedicated, value: shop, effect: NoSchedule }]
  endpoint:
    mode: vip
    ports: [{ name: http, port: 80, targetPort: http, publish: ingress, publishedPort: 8080 }]
  update:
    parallelism: 1
    delay: 10s
    order: start-first
    failureAction: rollback
  maxUnavailable: 1
```

### Task states

```
pending → assigned → accepted → preparing → starting → running → complete
                                    │            │          │
                                    └────────────┴──────────┴──► failed / rejected
                       (any state) → shutdown          node lost → orphaned
```

`ready` is a separate condition on a running task, set by its readiness probe.

### Admission

Every apply runs the object through admission (`legion_api::admit`) before it
is stored:

- The spec is parsed into the kind's Rust type. Unknown fields are errors, and
  errors name the field (`spec.pod.containers[0].image: missing field`).
- Cross-field checks: probe and service ports resolve to a container port;
  port names and numbers are unique across the pod, since its containers share
  one network stack; mounts name a pod volume and no target is mounted twice;
  requests do not exceed limits; placement constraints parse
  (`node.labels.<key>`, `node.name`, `node.hostname`, `node.role`,
  `node.platform.os`, `node.platform.arch`, with `==` or `!=`).
- The spec is stored **normalised**: every default written out and quantities
  in canonical form (`0.5` → `500m`, `1073741824` → `1Gi`). Controllers read
  specs without applying defaults, and two manifests that mean the same thing
  store the same spec, so re-applying either is a no-op.
- `Task` objects are written only by Legion. Kinds whose controllers do not
  exist yet are rejected rather than stored unchecked.

A `Secret` or `Config` holds one value, as in Swarm, given as `data` (base64)
or `text` and stored as `data`; at most 500 KiB. Containers get it as a file
(by default `/run/secrets/<name>` or `/run/configs/<name>`) or as an
environment variable.

`legion diff -f` sends a dry-run apply and prints a unified diff of each
object's labels and normalised spec against the stored one.

---

## 8. Compose support

`legion stack deploy -c compose.yaml <stack> [-n namespace]`:

- Each compose service becomes a Legion `Service` labelled `legion.stack=<stack>`.
- `deploy:` keys map one-to-one to Legion's (replicas, mode, placement,
  resources, update_config, rollback_config, restart_policy).
- `healthcheck:` becomes a liveness probe and, unless overridden, the readiness probe.
- Compose networks become policy segments (section 5.6); top-level volumes,
  secrets and configs map directly.
- Unsupported keys (`privileged`, `cap_add`, `devices`, `network_mode: host`, ...)
  produce warnings, or errors with `--strict`.
- An `x-legion:` extension on a service exposes features compose cannot express:
  probes, init containers, sidecars, stateful mode, tolerations, security profile,
  registry logins (`x-legion: { pod: { imagePullSecrets: [...] } }`).

`legion stack convert` writes the native YAML, for teams that want to leave
compose behind.

Built (phase 2, `legion_api::compose`, `legion stack deploy|convert|rm`):

- The namespace defaults to the stack's name and services keep their
  compose names, so `db` resolves as it would on a compose network. Names
  become DNS labels (`db_data` is `db-data`, with a warning).
- `${VAR}`, `${VAR:-default}`, `${VAR-default}`, `${VAR:?error}`, `$VAR`
  and `$$` are interpolated from the CLI's environment, as `docker stack
  deploy` does (no `.env` file); YAML merge keys work.
- Mapped: `image`, `command` (args) and `entrypoint` (command), `environment`
  and `env_file`, `working_dir`, `user`, `ports` (VIP port = target; short
  and long forms, `mode: host`), `expose` (container ports only),
  `volumes` (named volumes and `tmpfs`), `tmpfs`, `secrets` and `configs`
  (Swarm's default targets `/run/secrets/<source>` and `/<source>`),
  `healthcheck` (an exec probe used for both liveness and readiness, with
  Docker's 30 s defaults), `stop_grace_period`, and under `deploy`: `mode`,
  `replicas`, `endpoint_mode`, `labels` (on the Service), `placement`
  (`constraints`, `preferences`), `resources` (Docker sizes are binary),
  `restart_policy`, `update_config`.
- Top-level `volumes` become Volumes (`x-legion: { size }` sets a quota),
  `secrets` and `configs` with `file`, `environment` or `content` become
  Secrets and Configs; `external` ones are referred to, not created.
- Warned and ignored: bind mounts and anonymous volumes, `depends_on` and
  `restart` (as `docker stack deploy` does), `rollback_config` (a rollback
  uses the restored spec's update settings), networks (not separated
  until §5.6), and every key Legion does not map. `--strict` refuses them.
- `x-legion` on a service is merged into the generated spec (mappings key by
  key; lists of named entries, such as containers and volumes, entry by
  entry by name; other lists replaced): probes, init containers,
  tolerations and so on. A top-level volume's `x-legion` is merged the same
  way into its Volume spec.
- `deploy --prune` deletes the stack's Services the file no longer has;
  `stack rm` deletes its Services, Secrets and Configs and keeps Volumes.

---

## 9. Security

- **Cluster PKI**: a root CA is generated at `init` (or an external one is
  imported). Node certificates carry the node ID and role; default lifetime 90
  days, renewed automatically at two-thirds of their life. Built: a
  running manager checks hourly and issues itself a new certificate
  (written sealed if autolock is on, the admin bundle renewed with it); a
  worker makes a new key and asks any manager for a certificate
  (`Dispatcher.Renew`), which names whoever the calling certificate names,
  so it cannot change a node's name or role, and writes the pair beside
  the old one before renaming it in place, so a crash leaves one whole
  pair. Neither restarts: Legion ends TLS itself
  (`legion_proto::tls::Credentials`, rustls with a certificate resolver on
  both sides) rather than through tonic's fixed configuration, so each
  handshake after a renewal presents the new certificate and open
  connections carry on. Removing a worker revokes it: deleting its Node
  records when (`Config legion-system/removed-nodes`), and every
  dispatcher call, renewals included, refuses a worker certificate of
  that node issued before then. Joining again with a token gives a new
  certificate, issued after, which is let in. Streams the worker opened
  before its removal check every 5 s and end with the refusal; a
  follower serves a worker's streams from its replica, so it first
  catches up with the leader (one cut off opens none, and the agent goes
  to another manager). **Revocation** (phase 7), the same for every
  principal: a manager is removed by deleting its Node too. The leader
  knows each manager by the name it gives (`Cluster.Status`, recorded in
  `Config legion-system/managers` with its Raft id), so the manager
  leaves the Raft membership first (never the last voter): it votes no
  more and its Raft calls are refused, and its certificate, issued before
  the removal, is refused by the API and the dispatcher, what it forwards
  included. A removed manager held the CA key, so it could still certify
  itself anew: rotating the CA (below) makes that sure. A
  user is revoked by their RoleBindings: a request after a binding goes
  is refused (a follower forwards it with the user's name and the leader
  decides), and a session (exec, logs, port-forward) or watch open before
  it ends within 5 s, saying why. A watch ends once a role it ran with is
  lowered or taken, rather than go quiet on what the user may no longer
  see. Users renew nothing: the dispatcher refuses their certificates.
- **CA rotation** (`legion ca rotate`, the cluster admin's): the leader
  makes a successor CA and its certificate cross-signed by the old one,
  and records them with the old CA's certificate in the store
  (`legion-system/cluster-ca`, a Secret no caller sees). Each manager
  reads the record every 5 s and takes it up: the new CA written beside
  the old in `pki` and put in place whole (key sealed under autolock),
  `ca.crt` holding the new CA first, then the cross-signed certificate
  and the old CA; it signs joins, renewals and users with the new CA from
  then, issues itself and `admin.pem` new certificates, and trusts both
  CAs. Until it has, it issues nothing and advises no node, so nothing of
  the old CA is issued once the rotation began. Workers learn the CAs from
  their heartbeats: they trust both, write them before renewing, and
  renew at once. Throughout, a peer that trusts only the old CA (a node
  not moved yet, an old `admin.pem`, a user's bundle) verifies the new
  CA's certificates through the cross-signed one presented with them.
  The leader ends the rotation once every Raft member (asked through
  `Cluster.Status`) and every node (by its last heartbeat's certificate)
  holds a certificate of the new CA: the old CA and the cross-signed
  certificate leave the record, every node trusts the new CA alone, and
  certificates of the old one are refused, users' and copies of
  `admin.pem` included: they are issued again. A node down holds the end
  back, `legion ca status` naming it: bring it back or remove it. Join
  tokens name the new CA from the start; one shown before is refused,
  saying why. A backup taken before restores the old CA with the rest.
  Its lab test (`the_ca_rotates_with_every_node_on_it`): three nodes
  with a task each move, the tasks untouched.
- **Audit** (phase 7): every change (apply, delete, init, join tokens,
  issuing users, autolock, joins, volume backups and restores), every
  session opened (exec, logs, port-forward), and every request refused
  for rights becomes an event (`legion_api::audit`): when, who (as their
  certificate names them; a joining node as it asks to be named), what,
  to which object (kind, namespace, name), how it ended (`ok`, `denied`,
  `error`, with the refusal's message) and which manager decided. Events
  name objects and never hold their specs, so no Secret's or Config's
  value. Reads and watches are not audited. An event is recorded where
  the request first arrives, which knows the caller, with the answer the
  leader gave if it went there; a forwarded request is not recorded
  again. Once a second the leader writes what it and the followers
  recorded as one Config in the system namespace (`audit-<ms>-…`, its
  count in a label), a follower handing its own to the leader
  (`Cluster.RecordAudit`, managers only); what can't be handed on yet is
  held, up to 10 000 events, the oldest then dropped and counted in the
  log. The leader drops batches older than the retention
  (`--audit-retention-days`, 30) and the oldest while there are more
  events than `--audit-max-events` (100 000). `legion audit` (the admin's
  only, `Cluster.Audit`) lists them oldest first, narrowed by `--since`,
  `--actor`, `--action`, `--namespace`, `--kind` or `--denied`.
- **Join tokens**: `LGN-1-<ca-digest>-<secret>`, with separate tokens for workers and
  managers, and rotation on demand. The digest lets a joining node verify the
  cluster it reaches before sending anything. Built: the joining node reads
  the CA from the manager's TLS chain and checks it against the digest,
  then sends a certificate request for its own key; managers also receive
  the CA key (every manager can certify nodes) and join Raft as learners,
  promoted to voters once caught up. Token secrets live in the store under
  the reserved namespace `legion-system`, which the API never exposes.
- **Users**: `legion user create alice --role edit -n shop` issues a client
  certificate bundle. RBAC binds the certificate identity to roles per namespace.
  Built (phase 3): user certificates carry the role `user`; the CLI makes
  the key and sends the manager only a certificate request (`IssueUser`,
  cluster admin only, any manager signs). A `RoleBinding` (`spec: {user,
  role}`) gives `view` (read all but Secrets), `edit` (also Secrets, and
  apply and delete) or `admin` (also the namespace's RoleBindings). Users
  never act on cluster-scoped objects, `init` or join tokens; lists and
  watches across namespaces show only what they may read. The manager a
  request reaches first decides, from its own replica, before forwarding,
  so a binding deleted takes effect there as soon as it replicates. The
  cluster admin (`admin.pem`) and managers keep every right.
- **Encryption at rest**: Raft log and snapshots are encrypted with a data key.
  With autolock, the data key is wrapped by a key held by the operator and
  managers need `legion unlock` after restart.
  Built (phase 4): every value a manager's store writes (objects, Raft
  log entries, the vote, the state machine's meta, snapshots) is sealed
  with ChaCha20-Poly1305 under the manager's own 256-bit data key,
  `<data-dir>/pki/store.key` (mode 0600, made on first start), with a
  random nonce and the table and key it is stored under as associated
  data, so a value cannot be moved to another place. Keys of the tables
  (object kinds, namespaces and names, log indexes) stay readable.
  Snapshots go between managers in the clear, over mTLS, and each seals
  them with its own key. A store written before is read as it is, and
  each value is sealed when next written. Backups are plain JSON (they
  are for restoring anywhere), so their file is kept as safe as the
  key.
- **Autolock** (built, phase 4): `legion autolock enable` makes a 256-bit
  unlock key (`LGN-UNLOCK-...`, printed once; `show` prints it again,
  `rotate` replaces it, `disable` drops it) and keeps it in the store, in
  the reserved namespace, where every manager reads it (sealed there by
  each one's data key). Each manager then seals its private keys, the
  CA's, its node's, its store's and its WireGuard key (`<name>.sealed`,
  ChaCha20-Poly1305,
  bound to the file's name), and removes them in the clear; it rechecks
  every 5 s, so a rotation reseals and `disable` writes them in the clear
  again. A reseal writes every key's new form aside (`<file>.reseal`) first,
  failing with nothing changed (and tried again); then a marker
  (`pki/reseal`, naming the form) and the renames and removals, which a
  restart, or the next check, carries through: the keys are never sealed
  under two unlock keys, nor left in the clear beside their sealed form. A manager that starts with sealed keys serves only `Unlock`, in
  the clear and to its own host (loopback) only, as it has no
  credentials yet; `legion unlock` (the key on stdin or `--key-file`)
  gives it the key, which must open its sealed keys, and it starts as
  usual with them held in memory. A manager down during a rotation needs
  the key it last sealed with, then reseals. `legion restore` on a locked
  manager takes `--unlock-key-file`. Not sealed: `admin.pem` (the CLI's
  credentials) and workers' keys, as in Swarm only managers lock. A
  manager's WireGuard key moves from `<data-dir>/wireguard.key`, where
  versions before 0.1.7 kept it, into `pki/` at its next start. Backups hold the unlock key with the rest.
- **Secrets in transit and on nodes**: delivered only to nodes running tasks
  that use them; held in tmpfs; removed when the last task using them stops.
- **Data plane**: all node-to-node traffic goes over WireGuard. WireGuard keys
  are generated on the node; only public keys go through the managers.
- **Jail defaults**: no raw sockets, no mounting, `enforce_statfs=2`,
  `securelevel=2` where possible; profiles loosen these explicitly.
  Built (phase 3): every container's jail has no raw sockets, no
  `chflags`, no mlock, no SysV IPC and no mounting, with
  `enforce_statfs=2` and `securelevel=2`. A container's `security`
  (`allow: [rawSockets, chflags, mlock, sysvipc]`, `securelevel` -1 to 3,
  `enforceStatfs` 1 or 2) loosens that, and admission refuses a Service,
  Job or CronJob that loosens more than its Namespace's
  `spec.security.allow` lists (the same names, plus `securelevel` for a
  level below 2, `enforceStatfs` for 1, and `vm` for a container that is
  a bhyve VM, 6.8: its hypervisor runs on the host, as root and outside
  any jail, so since 2026-11-23 no namespace runs one unless allowed).
  A Volume the host mounts takes its namespace's leave the same way:
  `nfsVolumes`, `iscsiVolumes` and `pluginVolumes` for those drivers
  (the host would mount a server, or read a filesystem, the namespace
  chose), mounted `nosuid` and never `-o suid`; a stack's namespace
  allows the drivers its Volumes declare.
  Namespaces are cluster-scoped, so only the cluster admin decides. A Namespace tightened later holds for
  everything made from then on, from specs admitted earlier too: such a
  task waits Pending with the reason, one not yet started is stopped, and a
  CronJob's run is skipped. Tasks already running keep what they started
  with, as tightening a Namespace should not end its workloads; what
  replaces them waits like any other. Compose's `cap_add: [NET_RAW]` asks
  for raw sockets. How it is applied: the runtime creates each container's
  jail with the parameters of its `legion.jail` annotation (6.2). A child
  may have only what its parent has, so what any container asks for (raw
  sockets, `chflags`, mlock, SysV IPC, the lowest `enforce_statfs`) is
  asked for on the infra jail too, each container keeping its own profile;
  `securelevel` needs nothing, as the infra jail's stays the default, under
  which a child may have any. A pod's containers that allow SysV IPC
  share the infra jail's namespace. After each start the agent reads the
  jail's parameters back and refuses the pod if they differ; an adopted
  pod's running jails are tightened in place instead, which the host may
  do. The infra jail runs no process, on `/var/empty`, and no session
  reaches it. (With Podman, until phase 5, ocijail gave every jail raw
  sockets, `chflags` and `enforce_statfs=1`, so a `createRuntime` hook
  tightened each jail before its process entered it.)
- **No host networking by accident**: the executor verifies every task's infra
  jail has `vnet=new` before starting containers (see 6.2).

---

## 10. Phase-0 spike results

Run on 2026-10-26 on FreeBSD 15.1-RELEASE amd64, Podman 5.8.9, ocijail 0.6.x.
The multi-node lab used three VNET jails as nodes, each with its own pf,
WireGuard and bridge, with tasks as VNET jails attached to the node bridges.

| ID | Question | Result |
|----|----------|--------|
| S1 | How does Legion provide networking to a Podman/ocijail pod? | **Solved.** Podman pods and `--network none` / `container:` share the host VNET. Working pattern: infra container with `org.freebsd.jail.vnet=new`, containers as child jails via `org.freebsd.parentJail`, epair moved into the infra jail. Shared network, survives container restart, pod-wide teardown (6.2). |
| S2 | Do rctl rules on the pod jail apply to all containers? | **No, design changed.** Parent-jail rules account for children but do not enforce. Per-container-jail rules enforce `maxproc`, `vmemoryuse`, `pcpu`. Podman's `--memory`/`--cpus` are ignored (6.3). |
| S3 | pf as the service load balancer. | **Works, with required rules.** Round-robin VIPs local and cross-node, routing mesh, soft drain on table update. Needs default-block ruleset, hairpin NAT, ingress NAT on `wg0`, and kill-by-state-key for dead backends. MTU 1420 for pods (5.3, 5.4). |
| S4 | openraft + redb under failure. | **Passes.** openraft's storage conformance suite passes against the redb log and state machine. In-process 3-node tests pass 30 of 30 runs on FreeBSD: leader crash, re-election and rejoin from disk; an isolated leader cannot commit and its uncommitted entry is discarded after healing; full-cluster restart keeps state and versions keep increasing; a lagging node and a new fourth voter catch up by snapshot once the leader has purged its log. Throughput, 3 replicas on one UFS disk with fsync: about 500 sequential and 1,750 concurrent writes/s (3.7). |
| S5 | libpod REST API coverage. | **Sufficient.** create (with annotations and labels), start, stop, exec, logs, events, label filters, pull, delete all work. `stats` returns zeros; use rctl. |
| S6 | WireGuard mesh churn. | **Passes.** 100 peers added and removed in under a second each; 0 of 3,000 pings lost on an existing peer. |
| — | ZFS storage and volumes. | **Works.** Podman ZFS driver, nullfs volume mounts, snapshot, full + incremental send/recv, rollback. |
| S7 | A native jail runtime (6.5), run 2026-10-29. | **Holds.** Images pulled from Docker Hub with curl into ZFS, one snapshot per layer by chain id (`freebsd-runtime` 16 s, `freebsd-notoolchain` 46 s); whiteouts applied from a two-layer image exported by Podman, whose base layer was shared with the pulled one (77 KB for the new layer); `schg` and setuid bits kept; compression 2.87x. A pod is a `persist` VNET jail with no process, containers child jails on clones with `ip4=inherit`: two containers talk over the pod's `127.0.0.1`, rctl applies per child jail. Clone, start, run and remove take about 55 ms against 900 ms for `podman run --rm` (vfs, ocijail); a container's clone costs 1 KB against Podman's 158 MB copy. Found: `jail(8)` does not pass on the command's exit status, and devfs is not always unmounted on removal, so the runtime starts processes and mounts devfs itself. |

---

## 11. Roadmap

| Phase | Theme | Contents | Exit criteria |
|-------|-------|----------|---------------|
| 0 | Spikes | ~~S1–S6, workspace, CI on FreeBSD 15 amd64 and arm64~~ done | ~~S4 answered~~ met |
| 1 | Single node | Store (one member), API, CLI, `apply`/`diff`, replicated and global services, pods, executor, node-local networking, DNS, VIPs, liveness and readiness probes, restart policy, secrets, configs, ZFS volumes, labels | ~~A multi-service app with probes and volumes runs and self-heals on one node~~ met |
| 2 | Cluster (**MVP**) | `init`/`join`, PKI, 3–5 managers, dispatcher, WireGuard mesh, routed pod network, scheduler (constraints, requests, taints), node failure handling, routing mesh, rolling updates and rollback, drain, rctl limits, compose `stack deploy` | ~~A compose app deploys on 3 nodes, survives losing any one node, and updates with zero downtime~~ met |
| 3 | K8s-lite | Namespaces, RBAC, init containers, startup probes, jobs and cronjobs, network policy, disruption budgets, `logs`/`exec`/`port-forward`, security profiles, Prometheus metrics endpoint | Two teams share a cluster with isolation enforced |
| 4 | Stateful and operations | Stateful services, ZFS snapshot and migration, ingress routes, autoscaling, CARP VIP, autolock, backup and restore of the store | Postgres with replicas runs as a stateful service and migrates between nodes |
| 5 | Extensions | Native jail runtime (6.5), Linux images, IPv6 dual-stack, volume plugin interface (NFS, iSCSI), bhyve tasks (exploratory) | Per feature |

---

## 12. Risks

| Risk | Impact | Mitigation |
|------|--------|------------|
| Legion's own runtime and registry client have less mileage than Podman's | Images or containers that misbehave in ways the tests miss | OCI conformance where it matters (whiteouts, digests, platforms), tested against Docker Hub and Podman-built images; exit tests of every phase on real jails |
| A jail that does not get its profile | Silent security gaps | The agent reads every container jail's parameters back after start and refuses the pod (§9) |
| pf is not a full load balancer (no weights, no health checks) | Uneven load, rough failover | Table-only updates for soft drain; source-hash option; kill-by-key for dead backends; userspace proxy fallback per service if needed |
| `pcpu` throttling is bursty | Latency spikes for CPU-limited tasks | Document; offer `cpuset` pinning for latency-sensitive services |
| Small FreeBSD OCI image ecosystem | Adoption | Good base images and build docs (`examples/base` and native recipes for PostgreSQL, Redis, nginx, Node.js and Python); Linux images in phase 5 |
| Rust rewrite effort | Schedule | Phase 1 is deliberately single-node; reuse SwarmKit's designs and tests as references |
| Double-NAT on routing mesh hides client IP | Logging and access control | `publish: host` and PROXY protocol support in ingress |
| Cluster-wide pf tables at scale | Update cost at thousands of endpoints | Incremental table updates; per-node tables limited to services that local tasks use (phase 4 optimisation) |

---

## 13. Open questions

1. Do we want a built-in image registry (a system service backed by ZFS) for air-gapped clusters?
2. ~~Package distribution~~ Decided: both. Release tarballs for amd64
   (`packaging/freebsd/release.sh`, with an rc.d script) are on GitHub,
   and the port `sysutils/legion` (`packaging/freebsd/port`, amd64 and
   aarch64) last passed `poudriere testport` on 15.1 amd64 at v0.3.0, and
   v0.2.0 built and passed its unit tests on 15.1 arm64. It is in the ports
   tree since v0.2.0 (FreeBSD bug 300441), the update to v0.3.0 filed as
   bug 301441, its `distinfo` made for v0.3.0.
3. ~~Licence~~ Decided: BSD-2-Clause, which fits the FreeBSD ecosystem.
4. ~~Manage the system Podman's containers~~ Decided: no; Legion runs its own jails and leaves other runtimes alone.
