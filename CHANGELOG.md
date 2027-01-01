# Changelog

What changed in each version of Legion, newest first. Each release's notes on
GitHub ([releases](https://github.com/grepjava/legionlx/releases)) also say how it
was qualified and how to install it. Versions tagged without a GitHub release
are listed, with the release whose notes cover them.

New work goes under **Unreleased** as it lands on `main`.

## Unreleased

- **An Arch Linux package.** `packaging/linux/arch` has its `PKGBUILD`, and v0.4.4's release has the package built from it, `legion-0.4.4-1-x86_64.pkg.tar.zst`.

## 0.4.4 (2027-01-01)

Aligned with Legion 0.4.4 (same protocol 11; drop-in upgrade in any order).

- **A build survives other `legion local` commands.** `legion build` worked in the image store's `tmp`, where the next process to open the store, any `legion local ps` or `run` among them, took its files for leftovers and removed them. The build then ended at its next step with `No such file or directory`. Builds, `legion local check` of an image and its SBOM now work in the open store's own area, which others leave alone.
- **Ports published by `legion local run -p` answer on 127.0.0.1.** Before, the host reached them only by its other addresses, and `-p 127.0.0.1:HOST:CONTAINER` could not be reached at all: the kernel does not route 127.0.0.0/8 to another interface. Legion now turns `route_localnet` on for `legionlocal0` alone, once a port is published on the loopback, gives those connections the bridge's address, and drops what containers send to or from 127.0.0.0/8, so the host's loopback services stay out of their reach.
- **Guides for Linux.** `docs/IMAGES.md` and `docs/COMPARISON.md` are rewritten; both still described FreeBSD.
- **A replaced task is reachable at once.** A pod's Ethernet address is now derived from its IP address. It was random, so when a new task took the address of the one it replaced, as a restart or a `stop-first` update usually does, the host and other pods went on sending to the old one until their neighbor entries expired: some 40 seconds in which the ingress answered 503 for a task that was running. Tasks already running keep their Ethernet address until they are next replaced, and that one replacement can still see the delay. FreeBSD announces an address as it assigns it, so its nodes do not need this.

## 0.4.3 (2026-12-27)

Aligned with Legion 0.4.3 (same protocol 11; drop-in upgrade in any order).

- **`legion local run` containers can resolve names.** A container whose image has no `/etc/resolv.conf` (or an empty one, or a link) now gets one: the host's on the host's network, and on the bridge the host's without loopback name servers, or systemd-resolved's upstream servers when the host has only its stub. Before, only build steps were lent the host's, and such a container found no names. An image's own file is kept, and `--network none` gets none.
- **Images no longer depend on the builder's umask.** Directories that `legion build` makes itself (for `WORKDIR` and `COPY`/`ADD` destinations, and those an archive or a layer only implies) are 0755 under any umask, as BuildKit's are; under 002 they were 0775, and under 077 only their owner could enter them. Containers and `RUN` steps are given umask 022 explicitly, so `--oci-runtime runc` does not pass on the caller's. A build step already cached keeps the modes it was made with: rebuild with `--no-cache` to correct it.
- **A paused task is no longer reported ready while its agent restarts.** The new agent said it was ready, for some tens of milliseconds, before it paused it again, so it could be sent traffic its frozen containers would not answer. A task made paused is likewise not reported ready first.
- **`age` 0.12**, which no longer brings in `proc-macro-error2`, code a future Rust will refuse to build. Files encrypted before still decrypt: the format is the same.

## 0.4.2 (2026-12-18)

Aligned with Legion 0.4.2 (same protocol 11; drop-in upgrade in any order; 0.4.1 on upstream FreeBSD Legion was a `pf`-only fix).

- **On-demand ZFS pool scrubs ("Scrub now") across CLI, TUI, and Web Console.** Added `Node.spec.scrubRequests` (carried over `HeartbeatResponse.scrub_requests`) so operators can trigger immediate scrubs without changing the recurring schedule: `legion node scrub <node> --now [--pool <pool>]`, key **`n`** (*Scrub now*) on a Node in `legion top`, and per-pool **Scrub now** + **Scrub all now** buttons on a node's **Host** tab in the Web Console. Agents run `zpool scrub` on healthy idle pools whose last scrub started before the request timestamp.
- **`--no-zfs` mode for running Legion on Linux without OpenZFS.** Added `--no-zfs` (`LEGION_NO_ZFS`, mutually exclusive with `--zfs-root`) to `legion daemon`, `legion doctor`, and `legion image load` (and automatically forwarded to default `legion local` builders). Under `--no-zfs`, nodes store OCI images (`<data-dir>/images`), container rootfs (`<data-dir>/containers`), and persistent local `Volume` data (`<data-dir>/volumes/<namespace>/<name>`) in plain host directories, advertise `Platform.noZfs`, and let the scheduler, replicator, and migrator cleanly keep ZFS-only workloads (`volumeMode: block`, `replica`, `snapshots`, `backup`, `update.snapshot`) and live ZFS send/receive moves off `--no-zfs` nodes.
- **Linux-only CLI reference and install guide updates.** Updated `CLI.md`, `docs/LINUX.md`, `packaging/linux/legion.env.example`, and CLI help text for Linux-only workflows and `--no-zfs` operation.

## 0.4.0 (2026-12-10)

- **Native Linux port (`legionlx`).** Replaced FreeBSD jails, `pf`, `rctl`, `CARP`, `bhyve`, and Linuxulator with native Linux `crun`/`runc` (`legion-crun`) with container supervision and crash adoption, cgroups v2 resource limits and accounting, `legion0` bridge + `veth` + `nftables` (`table inet legion`) + `conntrack` + WireGuard mesh + leader-announced `/32` VIPs, OpenZFS storage and Linux NFS/iSCSI exports, Linux `dpkg`/`apk`/`rpm` image package inventory, rebuilt Linux-branded web console (`crates/legion-console/dist/`), Linux `/var/lib/legion` and `/run/legion` default state paths, systemd unit, and `.deb`/`.rpm`/`.tar.xz` packaging (qualified on Linux 7.3 + OpenZFS 2.4.4 with `crun` and `runc`).

- **Multi-cluster CLI contexts (`legion context`), `placement.maxReplicasPerNode`, and FreeBSD port crate sync.** Added `legion context` (alias `ctx`) `list|current|use|add|rm|unset` and global `--context` / `LEGION_CONTEXT`, storing named cluster targets (`server`, `identity`, optional default `namespace`) in `~/.config/legion/contexts.yaml` (`$LEGION_CONTEXTS_FILE` / `$XDG_CONFIG_HOME/legion/contexts.yaml`) with atomic mode-`0600` writes and strict precedence with CLI flags and `LEGION_*` environment variables. Added optional `placement.maxReplicasPerNode` (`>= 1`) on `Service` and `Job` (also mapped from Compose `deploy.placement.max_replicas_per_node`), enforced in the scheduler (`maxReplicasPerNode` rejection reason), stateful Volume migration, and drain `dry_run` checks, with Guided Deploy UI and docs in the Web Console. Synced `packaging/freebsd/port/Makefile.crates` against `Cargo.lock` (518 crates) and added `packaging/freebsd/update-crates.sh --check` to CI so the FreeBSD port never drifts.

- **Multiplexed Service logs and off-node log shipping (`LogSink`, protocol 10).** `legion logs` now supports `service/<name>` (`svc/<name>`), `job/<name>`, and repeatable `-l/--selector key=val` to stream all matching tasks and containers concurrently with deterministic ANSI-colored `[task/container]` prefixes (`--no-color`, `NO_COLOR`, `--timestamps`, `--container`, `--tail`), automatically following replacement replicas across live rolling updates via `Objects.Watch` without dropping startup lines. Added namespaced `Kind::LogSink` (with cluster-admin-only `allNamespaces: true` and `BackupTarget` RBAC) delivered to agents over `Dispatcher.LogSinks` (protocol 10). Agents tail container logs asynchronously into strictly bounded memory + optional disk-spill FIFO buffers (`maxMemoryBytes`, `maxDiskBytes`, `batchLines`, `flushInterval`) so an unreachable destination never stalls jail stdout/stderr or `legion logs`, shipping structured JSON logs to Grafana Loki (`/loki/api/v1/push`), OpenTelemetry OTLP/HTTP (`/v1/logs`), S3 (`BackupTarget` or inline, gzipped NDJSON with SigV4), or RFC 5424 syslog (`udp`/`tcp`/`tls`). Delivery metrics report on `HeartbeatRequest.logsinks_json` into `LogSink.status.nodes`, Prometheus `/metrics` (`legion_logsink_*`), `legion list logsink`, `legion top`, and the Web Console (**Observe → LogSinks** and built-in docs).

- **Imperative one-liner CLI (`legion run` and `legion expose`).** Added `legion run <name> --image <img[:tag]>` (with `-n/--namespace`, `--replicas`, `-p/--port`, `-e/--env`, `-v/--volume` supporting existing `Volume`s, inline `<name>:<path>:<size>` creation, and `tmpfs`, `--memory`, `--cpu`, `--probe-http`, `--route` / `--route-path` / `--acme` / `--acme-email` / `--tls-secret`, `-l/--label`, and `-- <command>...`) and `legion expose <service> --host <host>` (with `--name`, `--path`, `--port`, `--protocol http1|h2c|grpc`, `--strip-prefix` / `--rewrite-path`, `--retries`, `--acme`, `--tls-secret`, and `-l/--label`). Both validate manifests locally via `legion_api::admit::admit` and support offline `--dry-run -o yaml|json` so quick experiments graduate straight to `legion apply -f` and GitOps repositories without touching a cluster.

- **Request-based autoscaling and scale-to-zero (protocol 9).** `Service.spec.scale` now supports HTTP traffic targets—`rps`, `concurrency` (in-flight requests), and `p95Latency`—alongside `rctl` CPU and memory, fed from per-agent 5 s sliding-window metrics and merged 17-bucket latency histograms carried on `HeartbeatRequest.ingress_json` (and exposed as `legion_service_http_rps`, `legion_service_http_in_flight`, `legion_service_http_p95_latency_ms`, and `legion_service_scaled_to_zero` on `/metrics`). Stateless replicated Services can set `min: 0` with `idleTimeout` (default `300s`), `wakeTimeout` (default `30s`), and `maxWakeQueue` (default `64`) to scale to zero when idle; the built-in `Route` proxy holds incoming requests up to `maxWakeQueue` (`503` + `Retry-After: 1` when full, `504` on timeout), issues coalesced `Dispatcher.WakeService` RPCs to wake `0 -> 1`, resets latency measurement post-wake, and forwards transparently once a replica is ready (with boot protection so slow image pulls are never aborted mid-start). `legion list service` shows `0/0 (idle)`, and the Web Console adds `idle` state, `Autoscale`/`Traffic` detail fields, HTTP traffic autoscaling inputs in Guided Deploy, and updated `apps/services.md` docs.

- **Auto-rollout on `Config`/`Secret` change and external / `age`-encrypted `Secret`s.** Services can opt in to `spec.update.rollOnDataChange: true` (default `false`) to automatically roll through their normal update strategy whenever any referenced runtime `Config` or `Secret` changes (file mounts, env refs, or VM `cloudInit`, tracked via `legion.data-digest` and `status.dataDigest` with no agent protocol bump; data-only updates safely pause on `failureAction: rollback`). `Secret.spec.external` adds leader-side sync from HashiCorp Vault / OpenBao (KV v2/v1), AWS Secrets Manager (SigV4), S3-compatible buckets (cluster `BackupTarget` with RBAC enforcement or inline config), and `age` v1 ciphertexts decrypted via a same-namespace `keySecret` for GitOps-safe secrets without plaintext in Git. External sync retains the last known good value during provider outages with exponential backoff, preserves synced plaintext across declarative re-applies, and raises `AlertKind::ExternalSecretSyncFailed` (`external-secret-sync-failed`). Added `legion secret sync|age-keygen|encrypt`, `SOURCE`/`STATE`/`LAST SYNC` columns on `legion list secret`, and Web Console Guided Deploy toggles, Service/Secret detail fields, `Sync now` action, and built-in docs.

- **Workload identities (auto-rotated SPIFFE pod certificates, RBAC, and OIDC JWTs, protocol 8).** Services, Jobs, and CronJobs can opt in to `pod.identity` (`enabled`, `mountPath`, `ttl` `1m`..=`24h`, `token`, `audiences`) to receive short-lived X.509 certificates signed by the cluster CA (`spiffe://<trust-domain>/ns/<ns>/<svc|job|cronjob>/<name>` URI SAN + service DNS SANs, never `legion`, trust domain configurable via `--trust-domain`) and optional ES256 OIDC JWTs. Private keys are generated on the node inside the pod's private `0700` `tmpfs` (never touching ZFS disk), nullfs-mounted read-only into every init/app container with atomic `..data` symlink swaps (`cert.pem`, `key.pem`, `ca.pem`, `bundle.pem`, `spiffe-id`, optional `token`) plus default `LEGION_IDENTITY_DIR`/`LEGION_IDENTITY`/`LEGION_SPIFFE_ID`/`LEGION_SERVER` env vars, and auto-rotated at 2/3 TTL and on CA rotation with zero container restarts. `RoleBinding.spec.user` now accepts `service:<ns>/<svc>`, `job:<ns>/<job>`, and `cronjob:<ns>/<cj>` (zero Legion API and cluster registry access by default; live grant and immediate revocation; cluster-scoped/Dispatcher/Raft RPCs always denied). The HTTPS console gateway publishes unauthenticated `GET /.well-known/openid-configuration` and `GET /.well-known/jwks.json` for external OIDC verifiers, protocol 8 gates `pod.identity` pods during rolling upgrades, and the Web Console adds Guided Deploy toggles, workload detail cards, and built-in docs.

- **Built-in cluster OCI Distribution v2 registry (`local://`, protocol 7).** Managers can optionally serve an internal HTTPS OCI Distribution v2 registry (`--registry-listen`, backed by local/ZFS `--registry-dir` or a cluster S3 `BackupTarget` via `--registry-s3-target` for stateless multi-manager HA) with automatic cluster CA TLS, mTLS + stateless HMAC-SHA256 Bearer/Basic token authentication, namespace RBAC, OCI 1.1 referrers, cross-repo blob mounts, Prometheus metrics, and mark-and-sweep garbage collection. Agents discover the registry via heartbeat so `Build` pushes to `local://<ns>/<name>:<tag>` without `pushSecret` and `Service`/`Job`/`CronJob` pull across nodes without `imagePullSecrets`, while protocol 7 gates `local://` pods and builds during rolling upgrades. Added `legion registry status|list|delete|gc|token|login`, `legion local --ca-cert`/`--cluster-registry`, `legion top` registry summary, and the Web Console **Images → Cluster Registry** tab and Build Image `local://` shortcut.

- **Weighted/canary `Route`s, path rewrites, custom headers, CORS, and rate limiting (protocol 6).** `RouteSpec` now supports weighted multi-service pools (`backends: [{ service, port, weight }]`) via GCD-reduced smooth weighted round-robin alongside the existing single `service` shorthand, ordered header/cookie match overrides (`matches`), `stripPrefix` / `rewritePath` path rewriting with query-string preservation (including HTTP/2 `h2c` and WebSockets), custom response headers (`headers.responseSet` / `responseRemove`), built-in CORS with direct `204` `OPTIONS` preflight responses (`cors`), and per-client-IP or per-route token-bucket rate limiting (`rateLimit`, returning `429 Too Many Requests` with `Retry-After` while exempting ACME HTTP-01 challenges). Older agents (`protocol < 6`) safely omit v6 routes during rolling upgrades. Added `legion list route` `BACKENDS`/`CONTROLS` columns, multi-backend `legion topology` and `legion top` views, Guided Route form traffic controls, and live weight sliders with one-click promote/abort on the Web Console Route detail page.

- **Built-in GitOps reconciliation (`GitRepo`).** Added namespaced `Kind::GitRepo` with a leader-side reconciler (`gitops.rs`) supporting HTTP(S) (`GIT_ASKPASS`) and SSH (pinned `hostKey`) repositories, `ls-remote` fast path with out-of-band drift detection and self-healing, strict namespace/kind containment, safe `legion.gitops`-owned pruning, `Secret` redaction in `status.diff`, `AlertKind::GitRepoSyncFailed`, push webhooks (`POST /api/gitops/webhook/{namespace}/{name}` for GitHub, Gitea, and GitLab), CLI commands (`legion gitrepo sync|suspend|resume|status`), `legion top` actions, and Web Console inventory/diff/history views.

- **Persistent ZFS block Volumes (`zvols`) and cloud-init seed ISOs for bhyve VM pods (protocol 5).** `Volume` and stateful claims now accept `volumeMode: block`, `sparse: true`, and `volblocksize` (`512B`..=`128Ki`) on ZFS, attached to VM containers via `vm.disks` (`virtio-blk` or `nvme`) and wired through scheduled snapshots, backups, Volume replicas, and staged migration/drain. `vm.cloudInit` (`userData` / `userDataSecret` / `userDataConfig`, `sshAuthorizedKeys`, `metaData`) stages a NoCloud `cidata` ISO in a private `0700` tmpfs so Secrets never touch ZFS disk. `legion list volume` and the console show a `MODE` column (`filesystem`, `block`, `block (thin)`).

- **ZFS-native database replica seeding (`seedFromSnapshot`) and PITR fixes.** Replication plugins advertising `seedFromSnapshot: true` (`postgres`, `mysql`, `mariadb`) now seed new or replaced ZFS replicas via resumable `zfs send | recv` from a healthy streaming replica (falling back to the primary or native cloning after 3 failures), avoiding primary-side full dumps on large datasets. Fixed MariaDB PITR replay under `gtid_strict_mode = ON` with UTC normalization and O(1)-memory GTID filtering, and hardened MySQL restore cleanup.

- **MySQL, MariaDB, and Redis/Valkey native replication plugins (SPI v1).** Added `legion-mysql` (MySQL 8.0/8.4 with `CLONE INSTANCE`, AFTER_SYNC semi-sync, binlog archiving and PITR), `legion-mariadb` (MariaDB 10.11/11.4+ with GTID streaming, semi-sync, archiving and PITR), and `legion-redis` (Redis/Valkey PSYNC2 replication and failover).

- **Ingress upgrades: ACME DNS-01, HTTP/2 & gRPC backends, WebSocket over HTTP/2, and backend retries.** `RouteSpec.protocol` adds `h2c` (alias `grpc`) preserving HTTP/2 trailers; ingress advertises RFC 8441 Extended CONNECT for WebSocket over HTTP/2; `RouteSpec.retries` (`0..=5`) retries safe/idempotent pre-header connect/reset failures on another ready task; and `tls.acme.dns` unlocks `*.` wildcard and private routes via Cloudflare API v4, RFC 2136 TSIG, or HTTPS JSON webhook with pure-Rust DNS TXT propagation checks and guaranteed cleanup (`--acme-allow-private-dns` for private resolvers/webhooks).

- **`legion top` TUI and web console polish.** `legion top` now surfaces Volume `MODE`, Route `h2c`/retries/ACME `DNS-01` & failing state, `(vm)` tags and ZFS `seeding (N)` progress, active sort column indicators (`▲`/`▼`), narrow-terminal column width capping, and non-F-key navigation (`Tab` for the action bar, `Backspace` to step back). The web console adds a Guided Route form on `/k/Route` (HTTP/1.1, `h2c`/gRPC, retries, TLS/ACME HTTP-01 & DNS-01), bhyve VM + Cloud-init + ZFS block disk support in Guided Deploy, Route `Protocol`/`Retries`/`ACME challenge` fields, a calmer default sidebar, a compact Overview Raft managers strip, and unified border-radius tokens.

- **Applying a manifest no longer restarts a Service that `legion restart`
  restarted.** `apply` replaced the whole spec, dropping the
  `pod.restartedAt` the restart had written (a manifest never holds it), so
  the pod counted as new and every task was replaced again. It now keeps
  that, and a replicated Service's last `replication.request`, unless the
  manifest says otherwise.

- **`legion list … -o json` is always a JSON array.** A list holding one
  object printed that object alone, so a script reading the list broke as
  soon as it held exactly one. `legion get … -o json` still prints the
  object.

- **A preferred primary (`legion.primary`) is handed back while the
  primary is writing.** The member had to be exactly as far as the primary
  for a minute, but members report seconds apart, so with any writes it
  was nearly always a little behind and was never handed the primary back.
  It now needs to be within 16 MiB; the switchover still waits for it to
  hold everything the primary wrote.

- **A replica being copied or rewound says how far it has come.** A
  `pg_rewind` ran for over an hour showing only "preparing as replica".
  A replication plugin's `prepare` may now write `progress: ` lines to
  standard error, and the task's status shows the last one every 10 s.
  The PostgreSQL plugin runs `pg_rewind` and `pg_basebackup` with
  `--progress` and passes their lines on, e.g. `replication: preparing as
  replica: pg_rewind: 1024000/3400000 kB (30%) copied`.

- **`legion replication status` no longer shows a member as it last was.**
  A member's row kept its last report: members whose tasks had ended
  showed `healthy yes`, and one waiting for its new task showed the old
  task's error. A member not heard from lately is now not healthy, and one
  whose task was replaced shows the new task, not heard from yet, with what
  that task is doing.

- **A replica that can't be rewound for a file it may not write says so.**
  The PostgreSQL plugin names the files in the data directory its user may
  not write before it runs `pg_rewind`, which stopped halfway on one (a
  marker an image's entrypoint made as root) and was reported as diverged,
  with advice to copy it anew.

- **Losing the leader no longer stops pods that must not run twice.** With
  the leader crashed or powered off, the cluster had no leader for 20 to
  40 s, as long as agents waited before they stopped their `onPartition:
  stop` pods. A leader now counts a node's silence only while a majority
  confirms it, every manager notes when it last heard from a leader, and an
  agent answered by none asks them (`Dispatcher.Standing`): while a
  majority has heard from no leader, its pods run on.
- **`service legion restart` keeps a leader leading.** Only a stop hands
  leadership on; the rc script tells a restart from it. To upgrade the
  leader that way, unpack the new release, then restart.

- **A member told its role or primary while its pod was being made no
  longer misses it.** The agent tells a task each change once, and the
  worker dropped it while pulling images or waiting to remove a pod left
  by a previous run. The member then prepared with the topology before
  until it was restarted: "no primary named yet", with a primary named.

- **A failover no longer waits for good when every member restarts during
  it.** Told no primary, the members waited to start, while the failover
  waited for a running replica to promote. Members waiting to start now
  say how far their data goes (the PostgreSQL plugin reads it with
  `pg_controldata`), and the failover chooses among them. When the old
  primary is back first and at least as far ahead, it is named primary
  again, losing nothing. A replica named while it waited is promoted onto
  a timeline of its own. The SPI's `retry` from `prepare` may carry
  `position`.
- **A leading manager that stops hands leadership on first.** Stopped
  without it, the cluster had no leader for 20 to 40 s. Agents reaching it
  through no other manager then stopped their `onPartition: stop` pods: a
  database's replica on a healthy node, on 2026-12-03. Stopping the leader
  now takes about 21 s longer.

## 0.3.0 (2026-12-03)

Since 0.2.0. Agents and managers speak protocol 4 (a task's spec may make
it a member of a replicated database); the usual upgrade order holds
(managers first, one at a time, then workers), and a replicated Service's
members are told their role only on nodes that read it.

### Replicated databases

- **A pluggable replication interface (SPI v1, docs/REPLICATION.md).** A
  stateful Service's `replication` has its members replicate a database
  among themselves: Legion names the primary (Raft), a plugin anyone can
  write (an executable, JSON on standard input and output, run in the
  database's own jail) does the database's part: `describe`, `prepare`,
  `status`, `promote`, `configure`.
- **PostgreSQL, built in** (`libexec/legion/replication/postgres`): the
  primary made with checksums and a replication role, replicas copied with
  `pg_basebackup`, an old primary brought back with `pg_rewind`, a slot per
  member, synchronous replicas with `synchronous: N`.
- **Failover**: automatic by default (`failoverAfter`, `maximumLag`), the
  old primary fenced first (stopped, or cut off with `onPartition: stop`
  past its grace period), the replica furthest ahead promoted, the others
  pointed at it; `failover: manual` reports and waits.
- **Routing**: the Service's address goes to the healthy primary alone (to
  none during a change), and with `read: true`, `<service>-read` to the
  healthy replicas.
- **`legion replication status|switchover|failover`.**
- **Log archiving** (`replication.archive: { target, keep }`): each
  member's finished WAL files shipped to an S3 BackupTarget as they are
  written (at least every minute), from every member so a failover leaves
  no gap, pruned to `keep` (7 days by default); `status.archive`,
  `legion replication status` and the console say how far it got, and
  `archive-late` fires after three failed runs.
- **A restore to a point in time** (`legion replication restore NEW --from
  SVC --to TIME`, or `replication.restore` on a Service): a new Service
  with SVC's database as it was at TIME, from the newest backup of its
  members' Volumes taken before and the log it archived, replayed by the
  plugin (a new SPI capability, `restore`; the PostgreSQL plugin has it).
  SVC goes on as it is; `legion replication status` and the console's
  Replication tab say how far the restore got.
- **`legion replication check -f FILE`**: the conformance check, run on
  the cluster. It drives a plugin through every step of the contract,
  including a primary stopped dead and brought back, with markers written
  and read through a new optional `probe` operation (the PostgreSQL plugin
  has it).
- **The console's Replication tab** on a replicated Service: the named
  primary and epoch, the phase and why, each member's role, position, lag
  and when it was last heard from, a change under way and the last one,
  and a switchover or failover asked for through the usual review.
- **Alerts and metrics**: `database-degraded` (warning), `database-split`
  and `database-stalled` (critical: a change of primary under way for over
  3 minutes); `legion_replication_lag_bytes` per replica and
  `legion_replication_phase`.
- **A primary is handed over, not stopped**: a drain of its node (or its
  data moving), a rolling update (which now replaces the replicas first and
  the primary last) and a scale-down past it switch over to a healthy
  replica first, waiting for one still catching up; the drain shows it as
  `switchover` meanwhile. With no other member running, it stops as
  before.
- **A replica can start from a copy of the primary's data** taken as it ran
  (a ZFS seed, a restored backup): the PostgreSQL plugin recovers it as a
  standby on the primary's log. It recovered it on its own before, writing
  a record the primary never had, and the replica could never follow.

### Networking

- **Init containers reach their namespace's services under isolation.** A
  task still starting, its pod's address known, now counts as a source of
  its namespace for network policy and namespace isolation, so an init
  container (a migration, a database member's `prepare`) is no longer
  dropped on its way to a service of its own namespace. It is still no
  endpoint until it runs and is ready.

### Volumes

- **Replica failover.** A Volume's replica (a copy kept on another node,
  every 10 s to an hour) takes over when its node is lost: by hand with
  `legion volume promote` (the name typed, or `--yes`), or on its own with
  `failover: automatic`, which needs `onPartition: stop` so the old tasks
  have stopped before the copy carries on. A replica says its state
  (pending, ready, stale, failed), the copy under way, its last ten copies
  and why it would not fail over now; a stale one raises `replica-stale`.
- **Copies go on where they stopped: replicas, moves and backups over
  SSH.** A copy cut short (the link dropped, a daemon restarted, leadership
  moved) is kept by the node or host receiving it (`zfs receive -s`), and
  the next attempt sends only the rest (`zfs send -t`), so a large Volume
  over a slow link gets there however often daemons restart.
  `status.replica.partial` says which replica copy is under way. Backups to
  a directory are files, and are written again.
- **Backups to S3-compatible storage.** A `BackupTarget` can be a bucket
  (`s3: {endpoint, region, bucket, prefix, accessKeyId, secretKeySecret}`,
  `virtualHosted` for services that take no path-style requests): AWS S3,
  MinIO, Garage, Ceph's RGW, R2, B2 and the like. Each backup is an object,
  whole, at `<prefix>/<namespace>.<volume>/<snapshot>.zfs`, pruned to
  `keep`, listed and restored as the other targets' are. It goes up a part
  at a time, so the object appears only once complete; a part failing on
  the way is sent again, and an upload left unfinished is aborted at the
  next run. The console's Backup targets page adds and changes them.
- **Images built or loaded on a node (`localhost/`) are never pruned.**
  An image unused for an hour was removed, which a registry image survives
  (it is pulled again) but a local one does not: a database's replica
  placed on a node later found its image gone and could not start.
- **A Volume received from another node mounts under a root with no
  mountpoint** (`--zfs-root` on a dataset with `mountpoint=none`): a move's
  switch-over, a restore and a rollback failed with "no mountpoint set",
  as only a Volume made on the node got the default mountpoint.
- **Sends are compressed.** Every `zfs send` (replicas, moves, backups)
  sends blocks as the pool stores them (`-L -c -e`): a lz4 database at
  2x sends half what it did.
- **Snapshots on a schedule.** `snapshots: [{every, keep}]` has the leader
  take and prune them; one late raises `snapshot-late`. `legion volume
  clone VOLUME@SNAPSHOT NAME` copies one into a new Volume; a rollback says
  what it destroys first. Names starting `legion-` are Legion's.
- **Backups to a target.** A `BackupTarget` (a ZFS host over SSH, its key in
  a Secret and its host key pinned, or a directory on a node) and a
  Volume's `backup: {target, every, keep}` send incremental backups on a
  schedule; `backup-late` says when one fails or is overdue. `legion volume
  backups` lists them and `legion volume restore --from TARGET` restores one.

### High availability

- **Topology shows replication**: a replicated database's log as an arrow
  from its primary's pod to each replica's (solid while streaming, with its
  lag; dashed while not), and each ZFS Volume's copy on another node as an
  arrow to that node (grouped by node) and on its card (`copy on NODE`);
  `legion topology` says both. Each member's pod is tagged `primary` or
  `replica`, since its name gives its ordinal, not its role.
- **Making a running stateful Service replicated replaces its task from
  before**, whose container had no plugin mounted: told its role in place,
  it never answered, and the database stayed `forming` until stopped and
  started by hand.
- **A preferred leader and a preferred primary.** Label a manager's node
  `legion.lead=true` and the leader hands leadership to it once it has been
  ready and caught up for a minute: after a restart of the machine meant to
  lead, it leads again. Label a replicated Service `legion.primary: "0"`
  and, once that member has been a healthy replica as far as the primary
  for a minute, a planned switchover makes it primary again after a
  failover. Labels, so managers from before ignore them.
- **Tolerant of a stalling network.** A node is `down` after 40 s of
  silence (20 heartbeats; 16 s before) and `suspect` after 10 s (6 s), and
  its agent stops its pods that must not run twice by the leader's count,
  which each heartbeat's answer now says (a manager from before: 8).
  Elections come after 10 to 20 s without a leader (5 to 10 s), and a
  manager that cannot reach a majority of the voters does not stand at
  all: openraft 0.9 has no pre-vote, so one cut off for hours stood every
  few seconds and, back, made the leader step down (term 37 to 3094). Wi-Fi
  stalls of 20 s stopped a database and failed it over twice in an
  afternoon before.
- **An agent goes back to its own manager.** After a failover (its manager
  restarting) an agent stayed on the other manager for good, so a manager
  node's own agent reached the cluster through another host: when that
  host's link stalled, the node, the leader itself, was judged down and its
  pods that must not run twice stopped. Away from it, every heartbeat 30 s
  apart tries it first (3 s at most) and stays once it answers.

- **`legion ha`** ([docs/HA.md](docs/HA.md)) lists the cluster's single
  points of failure, each with how to put it right: too few managers or
  only one that may lead, one node running every task, a service with one
  replica or all on one node, published ports without a load balancer
  address, a Volume's data on one node or failing over only by hand. Exits
  nonzero on a risk. The console has an Availability page and an Overview
  tile for it.
- **Witness managers.** `legion join --witness` adds a manager that votes
  but runs no tasks and never leads, so a small machine makes two managers
  three. `legion status` and the console mark witnesses.
  A witness may sit where it reaches no manager (managers connect to it),
  but then can't serve clients. A failover takes about 16 s to elect a new
  leader, and about 32 s before the lost leader's node's tasks move;
  measured in the lab and on a real cluster ([docs/HA.md](docs/HA.md)).
- **Forms instead of YAML for it.** A Volume's Protection tab sets its
  replica (every 10 s to an hour, failover by hand or on its own, the node
  to keep it on), snapshot schedules, backups and size; Backup targets have
  a page of their own with a form; each finding on the Availability page
  has a Fix: a Service's replicas, keeping its tasks on different nodes, a
  load balancer address, a Volume's protection, or the commands for a
  witness. Every change is shown as a diff and saved only over what was
  read.
- **Leadership handed on** with nothing brought down: `legion node lead
  NODE`, or Lead on a manager's page. About 20 s with nothing written; no
  node marked down, running tasks carry on.
- **Demoting or removing a manager is checked first**, in the console and
  the CLI (`legion node demote --dry-run`): an election if it leads, fewer
  than three voters, one manager left that may lead; demoting the last
  manager that may lead is refused.
- **A manager's shutdown is bounded**: its connections get 10 s to end,
  then are closed, and each task after them 10 s; a stream passed on from
  the leader ends with its manager. A witness across a NAT had hung on a
  half-open connection.
- **Self-fencing.** A pod with `onPartition: stop` now stops on its node
  even when the daemon is dead: the agent renews a lease as heartbeats are
  answered, and each container's supervisor stops it once the lease runs
  out. A Volume's automatic failover is then safe in that case too.
- **Managers far apart keep up**: a leader sends a manager what of the
  log fits the time a call has (the heartbeat interval), sized from the
  link as measured (its round trip and rate), and openraft goes on from
  there at once. Managers' connections to each other use FreeBSD's RACK
  TCP stack where `tcp_rack` is loaded, which resends a lost last segment
  within a fraction of a round trip. A witness across the internet caught
  up after a leader restart in a flood of `payload too large` errors (each
  batch halved down to one entry, then grown back and halved again); now
  none with RACK loaded on the full managers, and a few without it on a
  lossy uplink (docs/HA.md, A witness far off).

### Upgrading

- Queries summing a cluster metric (`legion_tasks`, `legion_nodes`,
  `legion_service_*`, `legion_volume_*`...) across several managers count
  it once per manager now that every manager reports it: take it once
  first with `max without (instance)`.
- **VM pods now need their namespace to allow them**: `spec.security.allow:
  [vm]` on the Namespace, which only the cluster admin sets. A bhyve VM's
  hypervisor runs on the host outside any jail, so no namespace runs one
  unless allowed. Running VM tasks carry on; a Service with a VM container
  is refused (saying so) until its namespace allows `vm`.

### Nodes and hosts

- A Node's status holds its host (FreeBSD release, kernel, boot method, up
  since) and its ZFS pools (state, space, errors, last scrub). Alerts
  `pool-degraded`, `pool-errors` and `pool-nearly-full` (80 %). `legion node
  pools`, `legion node errors-seen` and `legion node scrub` (a scrub
  schedule the agent runs).
- Agents report the host's load averages and the pools' I/O.
- Nodes say which build they run (a digest of the daemon), so
  `version-skew` tells builds of one version apart.
- `legion doctor --fix pf` (and `legion local doctor --fix pf`) adds the
  lines that call Legion's anchors to `/etc/pf.conf`, after showing them
  and asking.

### Operations

- **Alerts sent.** The `AlertReceiver` kind sends chosen alerts by webhook,
  ntfy or mail (SMTP), once as each is raised and once as it clears, from
  whichever manager leads. `legion alerts test RECEIVER`.
- **Long operations.** Drains, Volume moves, restores and replica copies,
  with their stage, bytes sent, who asked and how they ended: `legion
  activity` (`-w` to follow), a tab in `legion top`, the console's bottom
  bar.
- **Checks before disruption.** `legion node drain`, `volume move` and
  deleting a node or a Service ask the leader what they would do first and
  refuse what would not complete, saying why, unless `--force`;
  `--dry-run` prints it.
- **Usage kept 30 days** on every manager (a sample a minute for a day,
  every 15 minutes beyond), so a new leader has it: `legion usage --range`
  (e.g. `24h`, `7d`, `30d`).
- **Moved tags.** A Service's status says which of its tags name another
  image now than its tasks run; `legion list services` marks them.
- **Linux images pointed to native recipes.** A Service running a Linux
  image says so, with the FreeBSD-native recipe in `examples/` that runs the
  same.
- **Ready-to-deploy apps** from the daemonless catalog (`legion app`, the
  console's Apps page), read when asked, never bundled.
- Pods get an `/etc/hosts` naming their containers at the pod's address, as
  Docker and Kubernetes give them.

### Examples

- Legion's native base (FreeBSD's runtime image with pkg) and recipes on it
  for PostgreSQL 17, Redis, Node.js 24 and Python 3, each a console
  template; the static site's nginx is built on the base.

### Metrics

- Every manager reports the cluster's metrics, not only the leader: its
  objects, tasks, nodes and quotas from its own replica, and the agents'
  pool and Volume space as the leader last sent them. A scraper of one
  manager no longer goes blank while another leads. Upgrading: a query
  summing a cluster metric across several managers now counts it once
  per manager; take it once first (`max without (instance)`), as the
  Grafana dashboard now does.
- `legion_task_info` and `legion_task_start_time_seconds`; each node's ZFS
  space and each Volume's used, available and size. The Grafana dashboard
  has a Tasks and storage row.
- `--metrics-listen` on an address not up yet (a pod gateway before its
  bridge) is bound once it is, rather than stopping the daemon.

### `legion top`

- ISPF-style panels over a menu of lists, a `Command ===>` line that runs
  any `legion` command, row marks acting on many at once, and btop-style
  coloured graphs (memory and ZFS against their whole, CPU and network
  against their peak).
- Each node's load and pools; scrubs, errors seen and Volume promotion from
  their keys.

### Namespaces

- **A Namespace is deleted only when empty**, or with everything in it when
  asked: `legion delete namespace NS --with-contents` or the console's
  **Delete with everything in it**. Its workloads go first, its Volumes
  (their data) last, once nothing holds them; replicas and backups at a
  target stay. Deleted alone before, its Services ran on without its quota,
  isolation and allowances.

### CLI

- **A command piped into another that stops reading** (`legion reach |
  head`) ends quietly, as Unix tools do; it panicked with "failed printing
  to stdout: Broken pipe".
- **`legion node drain --wait` outlasts a slow election**: it keeps asking
  while the managers are unavailable, until its `--timeout` if one is
  given (exit 2, saying the managers were unavailable). It gave up after
  30 s, so an election slow under load ended the wait with an error.

### Web console

- **A dropped request is asked again**: what a page reads (any GET) is
  sent again after half a second and a second when the connection drops or
  the network changes, so a blip no longer leaves a page saying "Failed to
  fetch". Changes are still sent once, as one may have gone through.
- **A tab left open across an upgrade loads afresh**: a file of the console's
  build the running one lacks (`/_app/...`) is now a 404, so the app loads
  itself again; before, it got the console's page in place of the script,
  and broke with "Unexpected token '<'".
- **Documentation, built in**: a Help section (side bar, the top bar's book,
  F1 or `g h`) with a topic for every page, kind and concept: contents down
  the left, what is on the page to the right, related and next topics, and
  a search across all of them. F1 opens the topic for the page you are on.
- **Prune the build cache works**: the gateway refused `prune-builds`, so
  the Disk usage page's button always failed.
- **The console asks for the role the API does**: `admin` to change
  RoleBindings, `edit` to read Secrets (the list says which namespaces it
  leaves out), and Operations' buttons are disabled for anyone but the
  cluster admin; they were enabled, and refused.
- **Scale** is not offered for a global Service (a task per node) or an
  autoscaled one (its autoscaler sets the count); Topology moves no Service
  to the node it is on.
- **A stateful Service's Volumes are in use**: the Volumes page counted
  them detached and let them be deleted.
- **The Overview says when a list cannot be read**, rather than look empty.
- **Removing, stopping or starting a stack tries every object** and names
  those that failed, in the console and `legion stack`; it stopped at the
  first.
- **Deleting a Namespace says what it does**: its settings go, what is in
  it stays. **Import** deploys into the user's own namespace when none is
  typed.
- **The Codex**: the documentation in the side bar's Codex tab, beside
  Pages, Namespaces and Nodes; one help button in the top bar (this page's
  topic, F1; the keyboard's shortcuts; the Codex), which opens the page's
  topic (it opened the Codex's home).
- **The command palette lists every page**, each with what it is for and
  its `g` chord.
- **Reach is followed**: the Network page's matrix and Topology's rules
  are read again as Services, Jobs, NetworkPolicies and Namespaces change.
  A Job is a source of its own (`legion reach` writes it `job/NAME`).
- **A CronJob's page lists its runs and has Events** (Ran, Skipped).
- **A witness can be removed from the console**, on the Overview's
  Managers card.
- **A Volume's move shows on its page**, and snapshots, backups and moves
  are offered only for Volumes the managers take them for. A Route's
  details give its path, port, TLS and certificate.
- **Bulk delete of Volumes, Namespaces and Nodes asks for their names**,
  not their count.
- With **All I can see**, Topology and Network show a namespace that has
  Services (the cluster admin always got `default`); a click on a Service
  in Topology shows it in the side panel.
- **`legion console login`'s link names the console as a browser reaches
  it,** said by the manager asked: single sign-on's `consoleUrl` when set,
  else the name on `--console-cert`, else the address it listens on, its
  advertised host when that is every address. It named the `--server`
  host, 127.0.0.1 run on a manager, a link no other machine could open.
  `LEGION_CONSOLE_URL` sets `--url`; a link only this host opens says so.
- **Phases 7 to 12** ([CONSOLE.md](CONSOLE.md)): replicas in view and
  promoted from a Volume's page, nodes' hosts and pools, alert receivers,
  long operations in the bottom bar, what a drain, move or delete would do
  before it is confirmed, usage charts over up to 30 days with PNG and CSV,
  and notes on any object.
- **Its own look.** Icons, its own confirmation dialog (the name typed for
  what can't come back), a toast answering every click, a health overview,
  a side-bar tree by namespace or node, one table kit (sorted, searched and
  paged alike), the namespace and filters kept in the address. A second
  round made it calmer and more modern: softer indigo, the Inter font, the
  namespace picker in the top bar, state pills.
- **Streams.** Everything that changes reaches the page as server-sent
  events on one stream per tab (`GET /api/stream`, what it follows changed
  with `POST /api/stream/ID`), so a browser on HTTP/1.1 is not held up by
  six connections. Nothing is asked again on a timer: watches, alerts,
  events, operations, logs, usage and its history, the cluster's status,
  load balancers, connections and the CA are sent again when they change
  (`Cluster.WatchUsage`, `WatchUsageHistory`, `WatchStatus`,
  `WatchLoadBalancers`, `WatchConnections`, `WatchCa`). Exec stays a
  WebSocket. Streams end when the manager closes.
- **Topology right-click** (or the menu key, Shift+F10) on a Service,
  task, node or Volume: start, stop, pause, restart, scale, move to another
  node with its data (and every Service sharing it, checked first as one
  change), duplicate onto a node with a copy of its data, protect its
  data, roll back, logs, console, events, edit, delete; a node paused,
  drained or made the leader. **Drag** a Service or Volume onto a node to
  move it there. A Service whose data is a Volume is never offered a
  second replica: two Postgres over one data directory, each in its own
  jail, don't see each other's lock.
- Topology's published ports and Routes have a right-click menu too: a
  port opened in the browser or its address copied, its Service, its ports
  edited, or no longer published (asked first); a Route opened, copied,
  edited or deleted.
- Topology's links are named for what they show (WCAG 2.5.3); a sign-in
  link pasted into the sign-in tab is read.
- Unit tests of its helpers (`npm test`, Vitest), run by CI with the type
  check.

### Fixed

- **The controller plans from one reading of the cluster.** It read
  Services, Tasks, Nodes, Volumes and the rest one after another, so a
  change between two reads could tear them: a Service read just before its
  deletion and its Tasks just after made it start a Task for a Service that
  was gone. They are now read in one transaction, at one version.
- **A container whose start cannot be recorded leaves nothing running.**
  When its supervisor started the process but could not write `run.json`
  (a full disk, say), it gave up and left the process running in its jail,
  with nothing to stop it. Now it kills the process and removes the jail
  first.
- **A manager far off can join a cluster that has run a while.** A new
  manager (or one back after long away) is sent a snapshot of the store,
  each chunk within openraft's default 200 ms: under the round trip to a
  witness across the internet, so it never arrived, and the leader sent the
  first chunk again every 200 ms without end. Each chunk (now 256 KiB) has
  30 s.
- **A manager that stops answering raises an alert** (`manager-silent`):
  the leader records each manager it has not heard from for 30 s, so every
  manager says the same; critical when the cluster can then lose no other.
  A voter gone silent used to raise nothing while the others still made a
  majority, so a cluster left with nothing to spare said so nowhere.
- **Agents no longer turn to a witness.** They were told of every manager,
  witnesses too, and one whose manager failed could turn to a witness,
  which serves no clients: a task's start failed on a timeout to a
  destroyed witness's address.
- **A witness gone for good can be removed** (`legion delete node NAME`,
  checked first as a node's removal is), as can a manager started without
  an agent: neither has a Node, so the removal answered "not found" and the
  lost manager kept counting toward the quorum.
- **Console: the Images page's search no longer repeats endlessly.** On
  opening the search tab, a search that found nothing, or failed (a
  registry unreachable), was sent again as soon as it answered, without
  end. It is now sent once each time the tab opens.
- **Console: the keyboard shortcuts dialog closes on a click outside it**
  in browsers without `<dialog closedby>` (Safari), as the other dialogs
  already did.
- **Security: restoring from a backup target.** `Volumes.RestoreFrom`
  took a backup's full name as given: on an SSH target it reached the
  remote shell unquoted (`zfs send <name>`), so anyone who may write
  Volumes in a namespace could run commands as the target's account; on a
  directory target a path through `..` restored another namespace's
  backup, and `Volumes.Backups` listed another Volume's for a name with
  `/` in it (found by an audit). A restore now takes only a backup the
  target lists for that Volume (by its snapshot, or exactly as listed),
  both calls check the Volume's name, and agents take only names of the
  Volume's own chains (in ZFS's characters, every word quoted for the
  remote shell), files right in its own directory, and a Volume of the
  session's namespace.
- **Security: a Build's repository could reach the builder node's files.**
  `source.git.path` was checked for `..` only, so a symbolic link in the
  repository (`path` -> `/`) made the node's root the build context, and
  a `Containerfile` or `.dockerignore` linked out was read from the host
  (found by an audit): anyone who may create Builds could copy node files
  into an image and push it. The context, and the files a build reads
  straight from it, must now resolve inside the clone; links within the
  repository still work.
- Demoting the manager that leads stranded it: out of the membership it
  stepped down before it could write the change down, its manager
  certificate already revoked and its worker certificate never handed
  back, so it could only join again by hand. It now hands leadership to
  another manager first, and no manager demotes itself. Deleting the
  leader's Node is refused with the same advice (`legion node lead`),
  and the last manager that may lead can no longer be deleted while only
  witnesses would remain (they never stand: the cluster would have no
  leader for good); removals go one at a time, so two cannot each leave
  the other's the last (found by an audit).
- `legion exec -t` (and the console's shell) could leave its shim stuck
  for good when the client went away after output: the 5 s limit on
  waiting for the terminal's output to be read never fired, as FreeBSD's
  `signal(3)` restarts the wait the alarm breaks off; the session and its
  terminal stayed with it. Terminals opened at once for several sessions
  no longer share one buffer for their names (`ptsname`). Both found by
  an audit.
- **Security:** inspecting a registry's image (`legion image inspect`,
  the console's Images page) needed no rights: anyone with a certificate
  had the manager reach any registry named and learned what a namespace's
  ImagePolicy makes of the image. It now takes reading the namespace's
  Services (`default` unless `-n`). Found by an audit.
- **Security, and an upgrade step:** a Volume the host mounts (`driver:
  nfs`, `iscsi` or `plugin`) now takes its namespace's leave, as a VM
  does: `spec.security.allow` on the Namespace lists `nfsVolumes`,
  `iscsiVolumes` or `pluginVolumes`. Before, anyone who may edit a
  namespace could have the host mount an NFS server, or read a UFS
  filesystem from a LUN, of their choosing (found by an audit). NFS and
  iSCSI Volumes are mounted `nosuid`, and `suid` is refused as an option.
  Volumes made before keep working; to change one, or make another, the
  cluster admin allows the driver first. A stack's namespace allows the
  drivers its Volumes declare.
- **Security:** the Raft service did not refuse a removed or demoted
  manager's certificate, as the API does, nor check that a call's
  certificate is the manager whose id it speaks for; `Cluster.Campaign`
  took any manager's. Now a removed certificate is refused there too, a
  certificate speaks only for its own manager, and only the leader a
  manager follows may ask it to stand (found by an audit). Every manager
  still holds the cluster CA's key, so a removed manager that kept it is
  stopped for good only by rotating the CA (`legion ca rotate`).
- **Security:** event, build log, connection and load balancer streams
  went on after the user's rights to them were taken; they now end within
  a few seconds, saying why, as watches and sessions do. A follower no
  longer checks a build log's rights on its own replica before passing
  the call on as itself: the leader checks them, for the caller (found
  by an audit).
- The pods' resolver gave every DNS query a task and a socket, with no
  bound, so a pod flooding it could exhaust the node's agent; it answers
  256 UDP queries and serves 64 TCP connections at once at most, dropping
  queries past that (their clients ask again). Found by an audit.
- A scheduled snapshot, or a replica's failed copy, that ended after its
  Volume had moved was written into the Volume's status as if of where it
  is now; it is left out (found by an audit). A move onto the node
  receiving a replica's copy waits for that copy to end (the agent refuses
  a second receive into the dataset) rather than destroy what it took.
- The daemon's background loops (a manager's controllers, migrator,
  alerting and the rest; an agent's heartbeats, sessions, load balancing,
  policing; the jail runtime's reaper) are supervised: one that panics is
  logged with what it said, counted in `legion_task_panics_total{task}`,
  and started again after a pause growing to a minute, where before it
  ended without a word and the daemon ran on without it. Those that own
  what they serve (the audit writer, ingress listeners, the pods'
  resolver) are not started again, but logged and counted. Found by an
  audit.
- From the same audit, smaller fixes: a support bundle masks a Config's
  data and text (strings, so they went out whole, the audit trail's
  included) and any field whose name says key; with `usernameClaim:
  email`, a sign-in needs the provider to say it verified the email
  (`email_verified: true`), as one saying nothing of it could name
  another's account; a Raft call that failed at once no longer counts as
  a round trip of a millisecond for the link's budget; leadership is
  handed over one request at a time; an agent's cleanup that panicked no
  longer leaves its task uncleanable until the agent restarts; uploads
  through `legion cp` and the console no longer hold one of the agent's
  threads while the disk is slow; a listing's directory descriptor is
  close-on-exec; a PostgreSQL replica whose copy was cut short is copied
  again under `reclone: allow` rather than failing for good; a primary
  takes changed settings (allowed clients, WAL kept, archiving) at once
  on reload.
- A replicated database's member not running (an old primary being
  rewound to rejoin) had its spool shipped only once it ran again, while
  the PostgreSQL plugin now waits for it to be shipped first: Legion
  ships it from the spool the other members report.
- Usage charts dipped when nodes were sampled in different steps: each
  series now counts once per step, its latest sample held.
- A replica whose attempts kept failing turned back from stale to failed;
  it stays stale while its last copy is too old.
- A note's text was read from a Config's text, which only a Config not yet
  admitted has; it is read from its data.
- An app's default given as an `.env` value kept its quotes.
- A leader that stopped just after a replica's copy went in, before it
  wrote that down, made the next leader drop the replica and copy the
  Volume whole (seen on a 36 GB Volume, hours over Wi-Fi, with no usable
  replica meanwhile): the next leader now asks both nodes for the
  snapshot's GUID first and, the same, takes the copy as done. A move's
  full copy is checked the same way. Agents from before answer nothing,
  and the copy goes on as before.
- A restore to a point in time could stop short after failovers: an old
  primary rewound to rejoin lost the WAL it had archived but Legion had
  not shipped yet, as `pg_rewind` removes what the new primary lacks (seen
  in the lab with PostgreSQL 18). Before a rewind or a new copy, the
  PostgreSQL plugin now archives what PostgreSQL finished but had not
  archived, and waits until Legion has shipped the spool; only that
  replica waits, the primary taking writes meanwhile.
- A copy cut short by a leader restart could still lose what it had kept
  when the new leader asked for the resume token while the receive the
  old one fed still ran: no token was written yet, the copy was sent
  whole again, and the receiving node destroyed the part kept (seen on
  jax-pg: 21 GB). The agent now says a receive is under way instead,
  which the manager waits out, and refuses a second receive into the same
  dataset meanwhile.
- A copy cut short by a leader restart could lose what it had kept: the
  receive the old leader fed held the dataset for over 20 s after its
  sender was gone, the new leader's attempts to go on were refused as busy
  meanwhile, and three of them in a row gave the part up (19 GB of a
  36 GB replica, copied again from nothing). A refusal while the attempt
  before is still being taken in no longer counts, for a replica's copy or
  a move's full copy.
- A failed copy, move, scheduled snapshot or backup said when the next
  attempt starts as "the next in 5s", wrong as soon as it was read later
  and all through a long attempt after it; it gives the time instead
  ("the next after 2026-11-25T12:05:54Z").

## 0.2.0 (2026-11-18)

A web console that runs the cluster, image builds on the cluster, jailer
merged in, the connections the nodes see, and `legion top` level with the
console. [Release notes](https://github.com/grepjava/legion/releases/tag/v0.2.0).

- **Web console** ([CONSOLE.md](CONSOLE.md), phases 2 to 7). Edit and deploy
  from YAML with the change shown first, forms for a service, Compose import
  and templates; alerts, usage history with charts, quotas, and log search;
  a Topology page that draws each namespace's services, tasks, routes and
  volumes, grouped by node; console settings and a banner; single sign-on
  with OIDC (users and groups in RoleBindings); several clusters in one
  console; plugins (pages from a Config, sandboxed); translations;
  accessibility checked with axe and the accessibility tree.
- **Builds.** Nodes labelled `legion.builder=true` build images from a Git
  repository (`Build`, `legion build-logs`, the console's Build form), push
  them, and remove them afterwards.
- **jailer merged in.** Building, running, testing and pushing OCI images of
  FreeBSD jails is now `legion build` and `legion local`, on any FreeBSD host
  with or without a cluster, with signing, an SPDX SBOM and provenance.
  State moves from jailer's directory on first use. jailer's repository is
  archived.
- **Day-to-day operations.** `legion restart`, `legion cronjob run`, stop and
  start (`stopped`), pause and resume (`paused`), events per object (`legion
  events`), the load balancer's holder (`legion lb`), image details, scans
  (`pkg audit`) and what uses them, disk usage and pruning, `legion
  diagnose` and support bundles (no Secrets), files and `legion cp`, and
  stacks.
- **Connections seen.** `legion connections` lists the connections the
  nodes' pf states hold between a namespace's services and from outside,
  each counted once across nodes; the console's Topology draws them as arcs,
  and `legion top` lists them for a service.
- **`legion top`** does what the console does: `:` runs any `legion` command
  below the table, `E` edits an object in `$EDITOR` and applies it over the
  version read, and keys open diagnose, reach, connections, topology, audit,
  usage, images, snapshots, backup, files and build logs. `legion topology`
  prints a namespace as the console's Topology draws it.
- **Upgrading:** agents speak protocol 3 (pause); upgrade managers first, one
  at a time, then workers. The upgrade from 0.1.19 is tested.

## 0.1.19 (2026-11-13)

Measured performance, a CA that rotates in place, nodes that change roles,
load-balancer addresses, VM pods, and a web console.
[Release notes](https://github.com/grepjava/legion/releases/tag/v0.1.19).

- **Measured.** Reconciliation, watches, endpoint propagation, pf as services
  grow, image pulls and loads, and the mesh as nodes join are each measured
  by a test that prints its table ([docs/MEASURE.md](docs/MEASURE.md)). The
  planner handles 5,000 tasks in 78 ms (from 383), and adding a service at
  1,000 services takes 0.9 s (from 4.2).
- **CA rotation.** `legion ca rotate` makes a new cluster CA, cross-signed by
  the old one; every manager and node moves to it by itself. `legion ca
  status` shows each holder.
- **Roles in place.** `legion node promote|demote`.
- **Placement.** Affinity and anti-affinity between services, and priorities
  with preemption.
- **Networking.** Mesh relays for nodes behind NAT (`--mesh-nat`,
  `--mesh-relay`). A service's load-balancer address
  (`endpoint.loadBalancer`), held with CARP by one ready node and moved when
  it fails.
- **Storage.** Local volumes lost with their node are marked lost, and
  `legion volume restore --replace` refills them from a backup on another
  node.
- **VM pods.** A container with `vm` boots with bhyve on the pod's network.
- **Multi-arch images.** Each node runs its own platform's image from a
  multi-arch index.
- **Web console** (phases 1 to 3): `--console-listen`, `legion console
  login`; works as the signed-in user with the API's role checks and audit.
- **`legion reach`.** What may reach what among a namespace's services.
- **Fixed:** `Cluster.Me` could answer from a replica that had not yet seen
  a role just given; an agent kept a connection made with its old
  certificate after a CA rotation; a bare `--advertise` had no port; a lost
  Volume could not be deleted while an unplaced task named it; a VM's
  disk-only image needed a command it doesn't have.

## 0.1.18 (2026-11-11)

Revocation, an audit trail, and jailer's images from build to recovery.
[Release notes](https://github.com/grepjava/legion/releases/tag/v0.1.18).

- **Revocation.** Deleting a user's RoleBinding ends their sessions and
  watches within 5 s. A manager removed with `legion delete node` leaves the
  Raft membership, and its certificate is refused.
- **Audit.** Changes, sessions and refusals are recorded in the replicated
  store, names only, never values: `legion audit`. Kept 30 days and at most
  100 000 events by default.
- **jailer to Legion, end to end**, tested in one run.
- **Compose and Linux images** documented as tested
  ([docs/COMPOSE.md](docs/COMPOSE.md), [docs/LINUX.md](docs/LINUX.md)).
- **Examples:** [examples/](examples), run as their READMEs say on every
  release.
- **Fixed:** static Linux programs ran nowhere (`--linux` now sets
  `kern.elf64.fallback_brand` when unset); a Volume moving to a node only
  briefly unresponsive started its copy again elsewhere.

## 0.1.17 (2026-11-10)

Image signatures.
[Release notes](https://github.com/grepjava/legion/releases/tag/v0.1.17).

- **Image policies.** An `ImagePolicy` lets a namespace run the images it
  covers only with a good cosign key-pair signature by one of its keys,
  enforced or only warning, checked on the digest the deployment runs.
- **Shared with jailer:** one signing module, `legion_image::cosign`.
- **Fixed:** an image covered by a policy and named by digest, or loaded
  onto the node, could start before its check.

## 0.1.16 (2026-11-10)

Recovery: data that moves between nodes survives interruption, and a whole
cluster can be rebuilt from backups.
[Release notes](https://github.com/grepjava/legion/releases/tag/v0.1.16).

- **Volume moves cut short lose nothing**, at any stage, by a daemon killed
  on either side or a full disk on the receiving node.
- **A cluster rebuilt from its backups:** the control state (`legion
  backup`), the manager's keys, and a Volume (`legion volume backup`).

### 0.1.15 (2026-11-09), 0.1.14 (2026-11-08), 0.1.13 (2026-11-07)

Tagged, not released; in 0.1.16's notes.

- `legion doctor` checks whether a host can run Legion (0.1.13).
- A deployment runs the digests its tags named when it was made, on every
  node, and a rollback runs the old ones (0.1.14).
- Partitions: `onPartition: stop`, a leader cut off from the majority stops
  answering heartbeats, and Volumes stay with tasks cut off until their node
  says they stopped ([docs/PARTITIONS.md](docs/PARTITIONS.md)); `legion node
  drain --wait`; builds that can't work together refuse each other; `legion
  volume backup` and `restore` (0.1.15).

## 0.1.12 (2026-11-06)

A security fix and an ingress fix.
[Release notes](https://github.com/grepjava/legion/releases/tag/v0.1.12).

- **Security:** an environment value that couldn't be passed on (a Secret
  with a NUL byte) was printed in the start error, which namespace viewers
  can read; errors now name the variable, never its value.
- **Certificates after a namespace move:** a host moved to another namespace
  kept serving the old namespace's certificate.
- New crate functions for tools built on Legion (registry login checks,
  path resolution inside a root, layer compression).

## 0.1.11 (2026-11-06)

Fixes from several rounds of code review since 0.1.7, many for security.
0.1.8 (2026-11-01), 0.1.9 (2026-11-01) and 0.1.10 (2026-11-05) were tagged,
not released; their fixes are here.
[Release notes](https://github.com/grepjava/legion/releases/tag/v0.1.11),
which list every fix.

- **Before upgrading:** the data directory is `0700` and container records
  `0600`; pods wait until bridge filtering is set; a Namespace's current
  `security` applies to what is made from specs admitted earlier; a second
  Volume naming storage one node at a time may use is refused; an exec keeps
  the first 1 MiB of each output.
- **Security:** Secrets readable on disk under a `022` umask; network policy
  bypassed when bridge filtering failed; users' rights checked on a lagging
  follower; removed workers registering again; links and special files
  followed by builds and loads; registry and ACME clients hardened; key
  files written world-readable; limits on objects, handshakes and usage
  reports; autolock reseals made atomic.
- **Fixes** to containers with loosened profiles, Volume sizes, agent
  restarts, rollouts, Volume moves and drains, CronJobs, ACME, CARP, exec,
  `legion join`, images, Compose, mixed amd64/arm64 clusters, Jobs under
  network policy, `logs -f` across rotation, IPv6 addresses and long service
  names.

## 0.1.7 (2026-11-01)

HTTPS certificates from Let's Encrypt for ingress routes, HTTP/2 from
clients, API metrics, the WireGuard key under autolock, and an image store
fix. [Release notes](https://github.com/grepjava/legion/releases/tag/v0.1.7).

- **Certificates from ACME** for routes (HTTP-01 on port 80, renewed after
  two thirds of their life).
- **Ingress HTTP/2** from clients; connections to backends kept open.
- **API metrics:** `legion_api_requests_total`,
  `legion_api_request_duration_seconds`.
- **Autolock** seals the WireGuard key too.
- **Fixed:** two builds of one Containerfile with other layer compression
  were taken for one image; a node that joined another cluster kept its old
  IPv6 bridge address (from 0.1.6).

### 0.1.6 (2026-10-31)

Tagged with the port, not released; in 0.1.7's notes.

## 0.1.5 (2026-10-31)

Fixes since 0.1.0, and the jail runtime and image store shared with jailer.
0.1.1 to 0.1.4 (2026-10-31) were tagged, not released.
[Release notes](https://github.com/grepjava/legion/releases/tag/v0.1.5).

- **Fixed:** managers recorded as workers; removing a container right after
  it served a connection; mounts left by a failed start; a pod's first IPv6
  connection waiting 30 s; mount targets with `..`; image store temporary
  files and concurrent removal.
- Crates for tools built on Legion (jailer): `legion-runtime`, `legion-jail`,
  `legion-image`, `legion-net`.

## 0.1.0 (2026-10-31)

The first release: a container orchestrator for FreeBSD built on jails,
ZFS, pf and WireGuard, in one binary that runs as a manager, a worker or
both. [Release notes](https://github.com/grepjava/legion/releases/tag/v0.1.0).

- **Clusters:** managers with a replicated store; workers that join with a
  token; a WireGuard mesh between pods' nodes.
- **Workloads:** services with rolling updates and rollback, Jobs, cron
  jobs, compose files as stacks; FreeBSD and Linux images from OCI
  registries, run by Legion's own jail runtime.
- **Networking:** a virtual IP and DNS name per service, published ports,
  IPv6, network policy, in pf anchors of Legion's own.
- **Storage and state:** ZFS volumes that follow their pods, network volumes
  through plugins, secrets and configs.
- **Operations:** namespaces, RBAC, quotas, security profiles, Prometheus
  metrics with a Grafana dashboard, `legion top`, node drain and pause.
