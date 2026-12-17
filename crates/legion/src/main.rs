//! `legion`: the daemon (`legion daemon`) and the CLI that talks to it.

mod activity;
mod app;
mod autolock;
mod ca;
mod cli;
mod context;
mod daemon;
mod doctor;
mod imperative;
mod local;
mod logs;
mod metrics;
mod pki;
mod registry;
mod resolver;
mod session;
mod top;
mod topology;
mod volume_backup;

use std::net::SocketAddr;
use std::path::PathBuf;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "legion", version, about = "Container orchestration for Linux")]
struct Args {
    /// Named cluster context from `~/.config/legion/contexts.yaml`.
    #[arg(
        id = "cluster_context",
        long = "context",
        global = true,
        env = "LEGION_CONTEXT"
    )]
    context: Option<String>,
    /// Manager to talk to (overrides context; default `127.0.0.1:7470`).
    #[arg(long, global = true, env = "LEGION_SERVER")]
    server: Option<String>,
    /// Credentials: a PEM file with a client certificate, its key and the
    /// cluster CA (overrides context; default `/var/lib/legion/admin.pem`).
    #[arg(long, global = true, env = "LEGION_IDENTITY")]
    identity: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
// Parsed once per run: the daemon's many flags cost nothing to keep inline.
#[allow(clippy::large_enum_variant)]
enum Command {
    /// The node resolver, run by the agent (see `resolver.rs`).
    #[command(hide = true)]
    NodeResolver {
        #[arg(long)]
        listen: std::net::SocketAddr,
        #[arg(long)]
        zone: PathBuf,
        #[arg(long)]
        pid: PathBuf,
    },
    /// Run the node daemon: the manager, and on Linux the agent.
    Daemon {
        #[arg(long, default_value = "/var/lib/legion")]
        data_dir: PathBuf,
        /// Runtime files: tasks' secrets and configs.
        #[arg(long, default_value = "/run/legion")]
        run_dir: PathBuf,
        /// Where a manager serves the API. Every call but `Join` (which
        /// takes a token) needs a cluster certificate.
        #[arg(long, default_value = "0.0.0.0:7470")]
        listen: SocketAddr,
        /// Managers: the address other nodes reach this one at; defaults to
        /// --listen, or with --listen on every address to this host's
        /// address on its default route. Workers: where other nodes'
        /// WireGuard reaches this one; defaults to the address it reaches
        /// its managers from.
        #[arg(long)]
        advertise: Option<String>,
        /// Run the manager only; no tasks run on this node.
        #[arg(long)]
        no_agent: bool,
        /// A witness (docs/HA.md): a manager that votes, so a quorum may
        /// count it, but runs no tasks and never leads. Implied when the
        /// node joined with `legion join --witness`.
        #[arg(long)]
        witness: bool,
        /// Name of this node (default: the hostname's first label).
        #[arg(long)]
        node_name: Option<String>,
        /// Image for pod infra containers.
        #[arg(long)]
        infra_image: Option<String>,
        /// ZFS dataset for images, containers and volumes, e.g. `zroot/legion`.
        #[arg(long)]
        zfs_root: Option<String>,
        /// Use plain host directories under `--data-dir` instead of ZFS
        /// (`LEGION_NO_ZFS=1`, `yes` or `true`). ZFS-only features (snapshots,
        /// replicas, live volume moves, ZFS backups, block zvols) are disabled
        /// on this node.
        #[arg(
            long,
            env = "LEGION_NO_ZFS",
            value_parser = clap::builder::FalseyValueParser::new()
        )]
        no_zfs: bool,
        /// OCI container runtime executable (`crun` by default; `runc` is also compatible).
        #[arg(long, default_value = "crun", env = "LEGION_OCI_RUNTIME")]
        oci_runtime: PathBuf,
        /// A registry, `host[:port]`, reached over plain HTTP rather than
        /// HTTPS (repeatable): by managers resolving tags, and by this node
        /// pulling. For internal registries without TLS: anyone on the
        /// path can read and change what is pulled. Set it on every node.
        #[arg(long = "insecure-registry", value_parser = registry_host)]
        insecure_registries: Vec<String>,
        /// Managers: allow ACME DNS-01 solvers (RFC 2136, webhooks) to reach
        /// private (RFC 1918 / ULA) addresses such as an internal BIND server.
        #[arg(long)]
        acme_allow_private_dns: bool,
        /// Managers: how many days audit events are kept.
        #[arg(long, default_value_t = 30)]
        audit_retention_days: u64,
        /// Managers: the most audit events kept; the oldest go first.
        #[arg(long, default_value_t = 100_000)]
        audit_max_events: u64,
        /// Workers: a manager to call, `host:port` (repeatable). Defaults to
        /// the managers recorded at join and learned since.
        #[arg(long = "manager")]
        managers: Vec<String>,
        /// Serve Prometheus metrics at `http://<addr>/metrics`, without TLS
        /// or authentication: the names of every namespace's services and
        /// tasks show there.
        #[arg(long)]
        metrics_listen: Option<SocketAddr>,
        /// Managers: serve the web console here over HTTPS, e.g.
        /// `0.0.0.0:7480` (DESIGN.md §3.9). Users sign in with `legion
        /// console login`.
        #[arg(long)]
        console_listen: Option<SocketAddr>,
        /// The console's certificate (PEM, its chain included) for browsers
        /// to trust; the manager's own, of the cluster CA, without it.
        #[arg(long, requires = "console_key")]
        console_cert: Option<PathBuf>,
        /// The key of --console-cert (PEM).
        #[arg(long, requires = "console_cert")]
        console_key: Option<PathBuf>,
        /// Managers: serve the built-in cluster OCI registry here over HTTPS,
        /// e.g. `0.0.0.0:5000` (DESIGN.md §6.10).
        /// Managers: SPIFFE trust domain for workload identities
        /// (`spiffe://<trust-domain>/...`, DESIGN.md §6.11).
        #[arg(long, default_value = legion_pki::DEFAULT_TRUST_DOMAIN)]
        trust_domain: String,
        #[arg(long)]
        registry_listen: Option<SocketAddr>,
        /// Managers: `host:port` advertised to nodes and clients for the
        /// built-in cluster registry (defaults to --registry-listen or manager
        /// advertise host).
        #[arg(long)]
        registry_advertise: Option<String>,
        /// Managers: local/ZFS directory root for built-in registry blobs and
        /// manifests (default: `<data-dir>/registry`).
        #[arg(long)]
        registry_dir: Option<PathBuf>,
        /// Managers: cluster `BackupTarget` name for stateless S3 HA storage of
        /// the built-in registry instead of local disk.
        #[arg(long)]
        registry_s3_target: Option<String>,
        /// Managers: S3 key prefix inside the `BackupTarget` bucket.
        #[arg(long, default_value = "registry/")]
        registry_s3_prefix: String,
        /// Optional server TLS certificate (PEM) for the built-in registry;
        /// minted and refreshed from the cluster CA when omitted.
        #[arg(long, requires = "registry_key")]
        registry_cert: Option<PathBuf>,
        /// The key of --registry-cert (PEM).
        #[arg(long, requires = "registry_cert")]
        registry_key: Option<PathBuf>,
        /// Managers: periodic garbage collection interval for the built-in
        /// registry (e.g. `24h`; `0s` disables automatic GC).
        #[arg(long, default_value = "24h")]
        registry_gc_interval: legion_api::quantity::Duration,
        /// Managers: a floating address for the API, held by the Raft leader
        /// on --vip-interface (assigned as /32 with gratuitous ARP). Listen on
        /// 0.0.0.0 so the API answers on it.
        #[arg(long, requires = "vip_interface")]
        vip: Option<std::net::Ipv4Addr>,
        #[arg(long)]
        vip_interface: Option<String>,
        /// The CARP virtual host id, 1 to 255.
        #[arg(long, default_value_t = 1, value_parser = clap::value_parser!(u8).range(1..))]
        vip_vhid: u8,
        /// A file holding the CARP password.
        #[arg(long)]
        vip_password_file: Option<PathBuf>,
        /// Serve HTTP routes (`Route` objects) here, e.g. `0.0.0.0:80`.
        #[arg(long)]
        ingress_listen: Option<SocketAddr>,
        /// Serve HTTPS for routes with `tls` here, e.g. `0.0.0.0:443`.
        #[arg(long)]
        ingress_tls_listen: Option<SocketAddr>,
        /// This node is behind a NAT that no other node gets through (one
        /// that maps each destination apart, say): it reaches other nodes,
        /// but they reach it only once it has, and two such nodes never
        /// reach each other directly. Their traffic goes through a relay
        /// (`--mesh-relay`) instead.
        #[arg(long)]
        mesh_nat: bool,
        /// This node relays WireGuard traffic between nodes behind NAT
        /// (`--mesh-nat`). Give it to a node every node reaches: a manager
        /// with a public address, say.
        #[arg(long)]
        mesh_relay: bool,
        /// The interface load balancer addresses are held on (services'
        /// `endpoint.loadBalancer`): the one on the network they are
        /// addresses of. The default route's if not given.
        #[arg(long)]
        load_balancer_interface: Option<String>,
        /// Where the node's volume plugins are: executables, by the name
        /// a Volume's `plugin.name` gives [default:
        /// /usr/local/libexec/legion/volume].
        #[arg(long)]
        volume_plugins: Option<PathBuf>,
        /// Where the node's replication plugins are: executables, by the
        /// name a Service's `replication.plugin` gives, mounted read-only
        /// into the containers that run them [default:
        /// /usr/local/libexec/legion/replication].
        #[arg(long)]
        replication_plugins: Option<PathBuf>,
        /// The LIO saveconfig JSON file this node writes for the iSCSI LUNs
        /// it provides (`iscsi: { node }`), applied via `targetctl restore`
        /// when it changes; without it the node provides none.
        #[arg(long)]
        iscsi_targets: Option<PathBuf>,
        /// Target portal group identifier (numeric LIO TPG tag, default 1).
        #[arg(long, default_value = "legion")]
        iscsi_portal_group: String,
        /// `host[:port]` the nodes reach that portal group at [default:
        /// the node's address, port 3260].
        #[arg(long)]
        iscsi_portal: Option<String>,
        /// The program a builder node (labelled `legion.builder=true`) builds
        /// images with, for Builds [default: this legion, as `legion local`].
        #[arg(long)]
        builder: Option<String>,
        /// An argument put before each of the builder's commands, such as
        /// `--state-dir=/var/lib/legion-builds`; may be given again.
        #[arg(long = "builder-arg", allow_hyphen_values = true)]
        builder_args: Vec<String>,
    },
    /// Start a new cluster with the reached manager as its first member.
    Init,
    /// Print the token that lets a node join as a manager or a worker.
    JoinToken {
        #[arg(value_parser = ["manager", "worker"])]
        role: String,
        /// Replace the token; the old one stops working.
        #[arg(long)]
        rotate: bool,
    },
    /// Join a cluster. Run on the new node before its daemon starts, with
    /// the daemon's --data-dir; the daemon then starts as a member.
    Join {
        token: String,
        /// Any manager of the cluster, `host:port`.
        #[arg(long)]
        manager: String,
        #[arg(long, default_value = "/var/lib/legion")]
        data_dir: PathBuf,
        /// Managers only: the address other managers reach this one at
        /// [default: the address this host reaches --manager from, port
        /// 7470].
        #[arg(long)]
        advertise: Option<String>,
        /// Name of this node (default: the hostname's first label).
        #[arg(long)]
        node_name: Option<String>,
        /// Join as a witness (docs/HA.md), with a manager token: it votes
        /// in the managers' quorum but runs no tasks and never leads, so a
        /// small machine (no ZFS, no nftables) makes two managers three.
        #[arg(long)]
        witness: bool,
    },
    /// Manage named cluster contexts (`~/.config/legion/contexts.yaml`).
    #[command(alias = "ctx")]
    Context {
        #[command(subcommand)]
        command: context::ContextCommand,
    },
    /// Show the reached manager's view of the cluster.
    Status,
    /// Autolock: managers seal their private keys with an unlock key and,
    /// after a restart, wait for `legion unlock` before they start.
    /// `enable` prints the key (keep it safe: without it a restarted
    /// manager does not start), `rotate` replaces it, `disable` drops it,
    /// `show` prints it.
    Autolock {
        #[arg(value_parser = ["enable", "disable", "rotate", "show"])]
        action: String,
    },
    /// The cluster CA. `rotate` makes a new one: every manager signs with
    /// it at once and every node gets a certificate of it, the old CA
    /// trusted until all have, then no more. `status` says where the
    /// cluster is: the CA that issues, and the CA of each manager's and
    /// node's certificate. Users' certificates and copies of admin.pem
    /// issued before are refused once the rotation ends: issue them again.
    Ca {
        #[arg(value_parser = ["rotate", "status"])]
        action: String,
    },
    /// The web console (DESIGN.md §3.9). `login` prints a link that signs
    /// you in as this CLI's identity: good once, for 60 s. `settings`
    /// prints the console's settings as YAML; `configure -f FILE` sets them
    /// (the cluster admin only): a banner every page shows, side-bar links,
    /// the namespace users start in and how long a session lasts, e.g.
    ///
    ///   banner: { text: Production, level: danger }   # info, warning
    ///   links: [{ label: Runbook, url: "https://wiki.example/run" }]
    ///   defaultNamespace: shop
    ///   session: 8h                                  # 5m to 168h
    ///
    /// `oidc` shows single sign-on's provider; `oidc -f FILE` sets it, the
    /// client secret read from the file and never shown again (left out,
    /// the one set stays); `oidc --remove` turns it off:
    ///
    ///   issuer: https://idp.example
    ///   clientId: legion
    ///   clientSecret: ...
    ///   consoleUrl: https://console.example:7480   # allow <it>/api/oidc/callback
    ///   usernameClaim: email      # the user is oidc:<it>; groupsClaim: groups
    /// Inspect, manage, garbage-collect, and authenticate to the built-in cluster OCI registry.
    Registry {
        #[command(subcommand)]
        command: registry::RegistryCommand,
    },
    Console {
        #[arg(value_parser = ["login", "settings", "configure", "oidc"])]
        action: String,
        /// For `login`: the console's address, as a browser reaches it
        /// [default: single sign-on's consoleUrl when set, else the
        /// console of the manager reached, as it listens: its advertised
        /// host when it listens on every address].
        #[arg(long, env = "LEGION_CONSOLE_URL")]
        url: Option<String>,
        /// For `configure` and `oidc`: the settings, as YAML; `-` for stdin.
        #[arg(short, long)]
        file: Option<PathBuf>,
        /// For `oidc`: turn single sign-on off.
        #[arg(long)]
        remove: bool,
    },
    /// Give a locked manager on this host its unlock key, read from
    /// --key-file or else from stdin.
    Unlock {
        #[arg(long)]
        key_file: Option<PathBuf>,
    },
    /// Check whether this host can run Legion, and say how to fix what it
    /// can't. Needs no daemon and changes nothing; exits nonzero if a
    /// requirement is missing or could not be read.
    Doctor {
        /// The dataset the daemon would use.
        #[arg(long)]
        zfs_root: Option<String>,
        /// Skip the ZFS check (for nodes running `legion daemon --no-zfs`).
        #[arg(long, conflicts_with = "zfs_root")]
        no_zfs: bool,
        /// OCI container runtime executable to check (`crun` by default).
        #[arg(long, default_value = "crun", env = "LEGION_OCI_RUNTIME")]
        oci_runtime: String,
        #[arg(long)]
        json: bool,
    },
    /// The cluster's single points of failure (docs/HA.md): too few
    /// managers, one node running every task, services with one replica or
    /// all on one node, Volumes whose data is on one node, each with how to
    /// put it right. Exits nonzero if any is a risk (losing one machine
    /// stops something, or loses data).
    Ha {
        /// Only this namespace's (the cluster's own findings too).
        #[arg(short, long)]
        namespace: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// What `legion doctor` finds on every node of the cluster, or on
    /// `--node`, asked of their agents (the cluster admin's). Exits nonzero
    /// unless every node asked is ready.
    Diagnose {
        #[arg(long)]
        node: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// A file to send with a report of trouble (the cluster admin's): the
    /// cluster's objects without its Secrets, and with environment values
    /// and what else could be secret masked; its alerts, the last hour's
    /// events and each node's diagnosis. Read it before sending it.
    SupportBundle {
        /// Where to write it; `legion-support-<time>.json` here by default.
        #[arg(short, long)]
        output: Option<PathBuf>,
    },
    /// Save every object of the cluster, read at one version, to a file.
    /// It holds Secrets and join tokens: keep it as safe as the managers'
    /// disks. The managers' keys are not in it; keep `<data-dir>/pki` too.
    /// Nor is any volume's data: back each up with `legion volume backup`.
    Backup {
        #[arg(short, long)]
        output: PathBuf,
    },
    /// Restore a stopped manager's store, from a backup or, without FILE,
    /// from its own store when the other managers are lost. The manager
    /// becomes the only member of the cluster; start its daemon after, and
    /// have other managers join it again from empty data directories. The
    /// old store is kept beside the new one.
    Restore {
        file: Option<PathBuf>,
        #[arg(long, default_value = "/var/lib/legion")]
        data_dir: PathBuf,
        /// The address other managers reach this one at. Defaults to the
        /// one the backup records for this manager.
        #[arg(long)]
        advertise: Option<String>,
        /// With autolock on, a file holding the unlock key.
        #[arg(long)]
        unlock_key_file: Option<PathBuf>,
    },
    /// Images on this node.
    Image {
        #[command(subcommand)]
        command: ImageCommand,
    },
    /// Create or update objects from YAML or JSON files ("-" reads stdin).
    Apply {
        #[arg(short, long = "filename", required = true)]
        files: Vec<PathBuf>,
    },
    /// Show what `apply` would change, as a diff of each object's labels and
    /// spec. Exits with status 1 when there are differences.
    Diff {
        #[arg(short, long = "filename", required = true)]
        files: Vec<PathBuf>,
    },
    /// Show one object.
    Get {
        kind: String,
        name: String,
        #[arg(short, long)]
        namespace: Option<String>,
        #[arg(short, long, value_enum, default_value_t = cli::Format::Yaml)]
        output: cli::Format,
    },
    /// List objects of a kind.
    List {
        kind: String,
        #[arg(short, long, conflicts_with = "all_namespaces")]
        namespace: Option<String>,
        #[arg(short = 'A', long)]
        all_namespaces: bool,
        /// Label selector, `key=value` (repeatable; all must match).
        #[arg(short = 'l', long = "selector")]
        selector: Vec<String>,
        #[arg(short, long, value_enum, default_value_t = cli::Format::Table)]
        output: cli::Format,
    },
    /// Delete one object. A node's removal and a Service's deletion are
    /// checked first (as --dry-run says): refused if the check finds it
    /// would leave work no node takes or lose data on a node still up.
    Delete {
        kind: String,
        name: String,
        #[arg(short, long)]
        namespace: Option<String>,
        /// For a node or a Service: say what removing it would do (the
        /// data that goes with a node, the Volumes a Service leaves, what
        /// no node would take) and change nothing: exits 1 if anything
        /// would block it.
        #[arg(long)]
        dry_run: bool,
        /// Go ahead even though the check made first finds it would not
        /// complete.
        #[arg(long, conflicts_with = "dry_run")]
        force: bool,
        /// A namespace: with everything in it, its workloads first and its
        /// Volumes, with their data, last (refused otherwise while it holds
        /// anything). Says what goes and asks for the namespace's name
        /// typed, or `--yes`. Volume replicas and backups at a target stay.
        #[arg(long)]
        with_contents: bool,
        /// With `--with-contents`: go ahead without asking.
        #[arg(long, requires = "with_contents")]
        yes: bool,
    },
    /// Create or update a Service (and optional Volume/Route) from flags,
    /// or emit declarative YAML with `--dry-run -o yaml`.
    Run(imperative::RunArgs),
    /// Create or update a Route exposing a Service by host and path,
    /// or emit declarative YAML with `--dry-run -o yaml`.
    Expose(imperative::ExposeArgs),
    /// Deploy, convert or remove compose stacks.
    Stack {
        #[command(subcommand)]
        command: StackCommand,
    },
    /// Ready-to-deploy applications from a Legion app catalog (read from
    /// the catalog when asked, nothing of it kept):
    /// listed, shown with what they ask for, deployed as a stack.
    App {
        #[command(subcommand)]
        command: AppCommand,
    },
    /// Images, builds and containers on this host alone, without a cluster.
    #[command(name = "local")]
    Local(local::Cli),
    /// Build a Linux OCI image from a Containerfile.
    Build(local::BuildCli),
    /// People's access: user certificates and their roles.
    User {
        #[command(subcommand)]
        command: UserCommand,
    },
    /// Nodes: their availability and labels.
    Node {
        #[command(subcommand)]
        command: NodeCommand,
    },
    /// Volumes: where their data is.
    Volume {
        #[command(subcommand)]
        command: VolumeCommand,
    },
    /// Roll a service back to the spec its latest update came from.
    Rollback {
        service: String,
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// Replace a service's tasks with new ones on the same spec, as an
    /// update replaces them, under its update config: its pod's
    /// `restartedAt` set to now.
    Restart {
        service: String,
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// Stop a service: its tasks go, and its spec (the replica count
    /// included) stays for `legion start`.
    Stop {
        service: String,
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// Start a stopped service again.
    Start {
        service: String,
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// Pause a service: its tasks stay where they are, frozen via cgroups v2
    /// (`crun pause`), out of its endpoints
    /// and their probes held, until `legion resume`.
    Pause {
        service: String,
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// Resume a paused service: its tasks go on where they were.
    Resume {
        service: String,
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// CronJobs: a run now.
    Cronjob {
        #[command(subcommand)]
        command: CronJobCommand,
    },
    /// GitOps repositories: sync now, suspend, resume, or inspect status.
    #[command(alias = "git-repo")]
    Gitrepo {
        #[command(subcommand)]
        command: GitRepoCommand,
    },
    /// External and `age`-encrypted Secrets: generate keys, encrypt, or sync now.
    Secret {
        #[command(subcommand)]
        command: SecretCommand,
    },
    /// A replicated database's members (DESIGN.md §6.9): where each stands,
    /// and a new primary by switchover or failover.
    Replication {
        #[command(subcommand)]
        command: ReplicationCommand,
    },
    /// The audit trail, oldest first: who changed what, opened which
    /// sessions, and what was refused (the cluster admin's only). Events
    /// name objects, never what they hold.
    Audit {
        /// Only events this recent, e.g. `30m`, `24h`.
        #[arg(long)]
        since: Option<legion_api::quantity::Duration>,
        /// Only this caller's, by the name in their certificate.
        #[arg(long)]
        actor: Option<String>,
        /// Only this action: apply, delete, exec, logs, port-forward,
        /// init, join, join-token, issue-user, volume-backup,
        /// volume-restore, autolock.
        #[arg(long)]
        action: Option<String>,
        /// Only objects in this namespace.
        #[arg(short, long)]
        namespace: Option<String>,
        /// Only objects of this kind.
        #[arg(long)]
        kind: Option<String>,
        /// Only refusals.
        #[arg(long)]
        denied: bool,
        /// At most this many events.
        #[arg(long, default_value_t = 1000)]
        limit: u32,
        #[arg(short, long, value_enum, default_value_t = cli::Format::Table)]
        output: cli::Format,
    },
    /// Each namespace's quota and what it uses of it now: its placed
    /// tasks' requests and its Volumes.
    Quota {
        #[arg(short, long)]
        namespace: Option<String>,
        #[arg(short, long, value_enum, default_value_t = cli::Format::Table)]
        output: cli::Format,
    },
    /// What tasks used over the last hour, as the leader sampled it every
    /// 15 s, or further back with --range: now, on average and at most,
    /// per task; every sample with -o json or yaml.
    Usage {
        /// Only this task (in --namespace).
        task: Option<String>,
        #[arg(short, long)]
        namespace: Option<String>,
        /// How far back, up to `30d`: past an hour, from what the managers
        /// keep, a sample a minute within a day and every 15 minutes
        /// beyond, e.g. `24h`, `7d`.
        #[arg(long)]
        range: Option<legion_api::quantity::Duration>,
        #[arg(short, long, value_enum, default_value_t = cli::Format::Table)]
        output: cli::Format,
    },
    /// The cluster live in the terminal: nodes, services and Jobs, tasks,
    /// what they use, and what changes.
    Top {
        /// Only this namespace (default: every one you may read).
        #[arg(short, long)]
        namespace: Option<String>,
        /// Print nodes, services and Jobs, and tasks once, as text, and
        /// exit.
        #[arg(long)]
        once: bool,
    },
    /// What may reach what among a namespace's services, as the nodes
    /// enforce it: its isolation and NetworkPolicies, ingress and egress.
    /// `(other namespaces)` stands for the tasks of every other namespace.
    Reach {
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// The connections a namespace's tasks open or answer, as the nodes'
    /// conntrack tables track them: those open, or closed in about the last minute and a
    /// half, by what opened them, what answered, the port and how it was
    /// sent (`service`: to the service's address; `published`: to a port a
    /// node publishes). `(other namespaces)` stands for the tasks of every
    /// other namespace; `node/NAME` for a node itself (its probes, or a
    /// connection it forwards).
    Connections {
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// A namespace as the console's Topology page draws it, in text: each
    /// service with its ports, Routes, tasks and Volumes, what may reach it
    /// and the connections the nodes saw.
    Topology {
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// What happened to objects lately, oldest first, as the manager asked
    /// saw it (kept in its memory for an hour): a namespace's, or one
    /// object's (`service/web` with its tasks'; `node/n1`). `-w` follows.
    Events {
        /// `kind/name`, or a kind (`tasks`, `node`) for all of it.
        object: Option<String>,
        #[arg(short, long)]
        namespace: Option<String>,
        #[arg(short, long)]
        watch: bool,
    },
    /// Long operations, as the leader follows them: drains, Volume moves,
    /// restores and replicas' whole copies, those under way and those
    /// ended in the last hour, each with its stage (a move: preparing,
    /// full-copy, stopping, switch-over, cleanup), what it has sent, how
    /// long it has run, who asked (for the cluster admin) and why it waits
    /// or how it ended. `-w` follows, a line per change. With an ID (or
    /// the start of one, or the name of what it is done to), that one's
    /// stages and all it said.
    Activity {
        id: Option<String>,
        #[arg(short, long)]
        watch: bool,
        #[arg(short, long, value_enum, default_value_t = cli::Format::Table)]
        output: cli::Format,
    },
    /// A namespace's load balancer addresses and which node holds each:
    /// the candidate nodes by failover priority (lowest priority wins),
    /// each with the floating VIP state it last reported.
    #[command(name = "load-balancers", alias = "lb")]
    LoadBalancers {
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// What to act on now: crash-looping tasks, nodes down or suspect,
    /// lost Volumes, the CA near expiry, Raft without a leader or quorum.
    /// Any manager answers, from what it holds, one cut off from the
    /// leader too. With --watch, the list again each time it changes.
    /// The leader sends them to the AlertReceivers that choose them.
    Alerts {
        #[command(subcommand)]
        command: Option<AlertsCommand>,
        /// Only this namespace's.
        #[arg(short, long)]
        namespace: Option<String>,
        #[arg(short, long)]
        watch: bool,
        #[arg(short, long, value_enum, default_value_t = cli::Format::Table)]
        output: cli::Format,
    },
    /// Stream changes, optionally of one kind.
    Watch {
        kind: Option<String>,
        /// Start after this version (default: changes from now on).
        #[arg(long)]
        from: Option<u64>,
    },
    /// Print a container's output, or stream all matching tasks concurrently.
    ///
    /// Pass a task name (or a bare service name to pick one running task),
    /// `service/<name>` (`svc/<name>`) to multiplex all replicas across rolling
    /// updates, `job/<name>` for all tasks of a Job, or `-l key=val` to stream
    /// every matching task in the namespace.
    Logs {
        /// Task name, `service/<name>` (`svc/<name>`), or `job/<name>`.
        target: Option<String>,
        #[arg(short, long)]
        namespace: Option<String>,
        /// The container, when the pod has more than one (or filter in multiplexed mode).
        #[arg(short, long)]
        container: Option<String>,
        /// Label selector, `key=value` (repeatable; all must match).
        #[arg(short = 'l', long = "selector")]
        selector: Vec<String>,
        /// Keep printing until the container(s) stop (follows new tasks during rolling updates).
        #[arg(short, long)]
        follow: bool,
        /// Only the last lines per container.
        #[arg(long)]
        tail: Option<u32>,
        /// Prepend each line's RFC3339 timestamp.
        #[arg(long)]
        timestamps: bool,
        /// Disable ANSI colors on `[task/container]` prefixes.
        #[arg(long)]
        no_color: bool,
    },
    /// Print a Build's log: as it is written with --follow while the
    /// build runs, else what is kept of it.
    BuildLogs {
        build: String,
        #[arg(short, long)]
        namespace: Option<String>,
        /// Keep printing until the build ends.
        #[arg(short, long)]
        follow: bool,
    },
    /// Search a Service's or Job's logs across its tasks: the lines from
    /// --since (and before --until), holding TEXT if given, oldest first,
    /// each with its time and task.
    LogsSearch {
        service: String,
        /// Lines holding this, without regard to case.
        text: Option<String>,
        #[arg(short, long)]
        namespace: Option<String>,
        /// How far back, e.g. `30m`, `24h`.
        #[arg(long, default_value = "1h")]
        since: legion_api::quantity::Duration,
        /// Only lines older than this, e.g. `5m`.
        #[arg(long)]
        until: Option<legion_api::quantity::Duration>,
        /// At most this many lines, the newest.
        #[arg(long, default_value_t = 1000)]
        limit: usize,
    },
    /// Run a command in a task's container; exits with its exit code. A
    /// service name picks one of its running tasks.
    /// List a directory in a task's container (its Volumes' mounts
    /// included). Symbolic links are shown, never followed. Takes the
    /// rights a shell in it would.
    Files {
        task: String,
        /// Below the container's root.
        #[arg(default_value = "/")]
        path: String,
        #[arg(short, long)]
        namespace: Option<String>,
        #[arg(short, long)]
        container: Option<String>,
    },
    /// Copy a file out of a task's container or into it: `TASK:PATH LOCAL`
    /// or `LOCAL TASK:PATH`; `-` for standard output or input. One written
    /// into a container replaces what was at its path whole, or nothing.
    Cp {
        from: String,
        to: String,
        #[arg(short, long)]
        namespace: Option<String>,
        #[arg(short, long)]
        container: Option<String>,
    },
    Exec {
        task: String,
        #[arg(short, long)]
        namespace: Option<String>,
        #[arg(short, long)]
        container: Option<String>,
        /// Pass stdin to the command.
        #[arg(short, long)]
        interactive: bool,
        /// Give the command a terminal.
        #[arg(short, long)]
        tty: bool,
        #[arg(last = true, required = true)]
        command: Vec<String>,
    },
    /// Forward local ports to a task's pod: `LOCAL:REMOTE`, or `PORT` for
    /// both. Each connection may reach another running task when TASK names
    /// a service.
    PortForward {
        task: String,
        #[arg(required = true)]
        ports: Vec<String>,
        #[arg(short, long)]
        namespace: Option<String>,
        /// Where to listen.
        #[arg(long, default_value = "127.0.0.1")]
        address: String,
    },
}

#[derive(Subcommand)]
pub enum ImageCommand {
    /// Load an image from an OCI archive (`podman save --format
    /// oci-archive`) into this node's image store, beside a running daemon
    /// or not (`--zfs-root` or `--no-zfs`), or stream it to a cluster node
    /// (`--node`).
    Load {
        file: PathBuf,
        /// Its name; by default the one the archive gives.
        #[arg(long)]
        name: Option<String>,
        #[arg(long, default_value = "/var/lib/legion")]
        data_dir: PathBuf,
        /// The daemon's `--zfs-root` (when loading directly on this host).
        #[arg(long, required_unless_present_any = ["node", "no_zfs"])]
        zfs_root: Option<String>,
        /// Load into plain host directory storage under `--data-dir` instead of ZFS.
        #[arg(long, conflicts_with_all = ["zfs_root", "node"])]
        no_zfs: bool,
        /// Stream the archive over the cluster API onto NODE instead.
        #[arg(long)]
        node: Option<String>,
    },
    /// List cached images on ready nodes (or on `--node`).
    Ls {
        #[arg(long)]
        node: Option<String>,
        #[arg(short, long, value_enum, default_value_t = cli::Format::Table)]
        output: cli::Format,
    },
    /// Pre-pull an image onto `--node` (or every ready node when omitted).
    Pull {
        image: String,
        #[arg(long)]
        node: Option<String>,
        #[arg(short, long)]
        namespace: Option<String>,
        /// Optional Secret holding `.dockerconfigjson` registry auth.
        #[arg(long)]
        secret: Option<String>,
    },
    /// Push a cached image from `--node` to a target registry (`ghcr.io/owner/repo:tag`).
    Push {
        image: String,
        target: String,
        #[arg(long)]
        node: String,
        #[arg(short, long)]
        namespace: Option<String>,
        /// Optional Secret holding `.dockerconfigjson` registry auth.
        #[arg(long)]
        secret: Option<String>,
    },
    /// Remove a cached image reference from `--node` (or every ready node).
    Rm {
        image: String,
        #[arg(long)]
        node: Option<String>,
    },
    /// Prune unused image layers and blobs on `--node` (or every ready node).
    Prune {
        #[arg(long)]
        node: Option<String>,
        /// Prune the build store on builders instead: the layers and cache
        /// no image there uses (`legion local prune`).
        #[arg(long)]
        builds: bool,
    },
    /// Audit a cached image on `--node`: its FreeBSD packages checked
    /// against FreeBSD's VuXML database (`pkg audit`), and what uses it.
    /// Exits nonzero when a package has a known vulnerability.
    Scan {
        image: String,
        #[arg(long)]
        node: String,
        /// Every package too, as JSON (an SBOM, with what is known of it).
        #[arg(long)]
        json: bool,
    },
    /// Export a cached image from `--node` to a local OCI/Docker `.tar` archive.
    Export {
        image: String,
        #[arg(long)]
        node: String,
        #[arg(short, long)]
        output: PathBuf,
        #[arg(long)]
        tag: Option<String>,
    },
    /// Search the Linux container image catalog and Docker Hub.
    Search {
        query: Option<String>,
        #[arg(long, default_value_t = 20)]
        limit: u32,
        /// Namespace holding `--secret` (for ghcr.io search).
        #[arg(short, long)]
        namespace: Option<String>,
        /// Docker-config Secret holding a GitHub PAT (`read:packages`) for ghcr.io.
        #[arg(long)]
        secret: Option<String>,
    },
    /// Show the SBOM attested for a registry image (`cosign attest
    /// --type spdxjson` or `cyclonedx`): its packages, and whether a key of
    /// an ImagePolicy covering the image signed it. Exits nonzero when it
    /// has none.
    Sbom {
        image: String,
        #[arg(short, long)]
        namespace: Option<String>,
        /// A Secret of the namespace holding the registry's login.
        #[arg(long)]
        secret: Option<String>,
        /// The packages as JSON.
        #[arg(long)]
        json: bool,
    },
    /// Inspect a remote registry image (tags, platforms, digest, cosign
    /// signature and attestations).
    Inspect {
        image: String,
        #[arg(short, long)]
        namespace: Option<String>,
        #[arg(long)]
        secret: Option<String>,
        /// Read NODE's cached copy instead of the registry (an image built
        /// or loaded there).
        #[arg(long)]
        node: Option<String>,
    },
}

#[derive(Subcommand)]
pub enum AlertsCommand {
    /// Send a test through the AlertReceiver RECEIVER now, as it sends
    /// alerts: exits nonzero, saying why, if it was not taken.
    Test { receiver: String },
}

#[derive(Subcommand)]
pub enum NodeCommand {
    /// Move the node's tasks elsewhere (and stateful tasks' Volumes with
    /// them), and place no new ones there. Checked first (as --dry-run
    /// says): refused if it would not complete.
    Drain {
        node: String,
        /// Wait until nothing runs on the node and none of its data is
        /// moving, printing what is left as it changes. Exits 0 once the
        /// drain completes, 2 if --timeout passes first, and 1 if the drain
        /// is cancelled meanwhile (`legion node activate`).
        #[arg(long)]
        wait: bool,
        /// With --wait: give up after this many seconds.
        #[arg(long, requires = "wait")]
        timeout: Option<u64>,
        /// With --wait: `json` prints only the drain's last status, as the
        /// node's `status.drain` has it, with the node's name.
        #[arg(short, long, value_enum, default_value_t = cli::Format::Table, requires = "wait")]
        output: cli::Format,
        /// Say what it would do (what moves, and its size; what no node
        /// would take; what a disruption budget holds back) and change
        /// nothing: exits 1 if anything would block it.
        #[arg(long, conflicts_with = "wait")]
        dry_run: bool,
        /// Go ahead even though the check made first finds it would not
        /// complete.
        #[arg(long, conflicts_with = "dry_run")]
        force: bool,
    },
    /// Keep the node's tasks but place no new ones there.
    Pause { node: String },
    /// Undo a drain or a pause.
    Activate { node: String },
    /// Make a worker a manager, in place: its daemon takes it up within a
    /// heartbeat or two and starts again as a manager, its tasks running
    /// on. It joins Raft as a learner and votes once caught up.
    Promote { node: String },
    /// Rename a ready node in place without stopping its running pods or
    /// volumes. Rewrites cluster objects referencing NODE to NEW_NAME,
    /// certifies the node under NEW_NAME, revokes the old certificate, and
    /// restarts its daemon cleanly.
    Rename {
        /// Current node name.
        node: String,
        /// New node name (must be a valid object name not already in use).
        new_name: String,
    },
    /// Hand leadership to the manager NODE (not a witness), with nothing
    /// brought down: the leader goes quiet until the others' leases on it
    /// run out (about 20 s, when nothing is placed or changed; running
    /// tasks carry on), then NODE stands and is elected. Before upgrading
    /// or rebooting the leader's machine, say.
    Lead { node: String },
    /// Make a manager a worker, in place: it leaves the Raft membership
    /// (never the last voter, nor the last that may lead), gives up the CA
    /// key and its store, and its daemon starts again as a worker, its
    /// tasks running on. Asks the leader first what it leaves the managers
    /// with (an election if it leads, fewer than three voters).
    Demote {
        node: String,
        /// Print what it would do and change nothing; exits 1 if it blocks.
        #[arg(long)]
        dry_run: bool,
        /// Demote even if the check finds it would block.
        #[arg(long)]
        force: bool,
    },
    /// Set labels (`key=value`) or remove them (`key-`), for placement
    /// constraints and preferences; `legion.ingress=true` marks a node
    /// that serves HTTPS routes (see the README).
    Label {
        node: String,
        #[arg(required = true)]
        labels: Vec<String>,
    },
    /// Set which of `legion doctor`'s advised checks (`forwarding`,
    /// `cgroup.v2`, `br_netfilter`…) the node needs met to take new tasks,
    /// as it needs its required ones; none given, none. A node whose host
    /// lacks what it needs keeps what runs there (drain it to move that).
    Require { node: String, checks: Vec<String> },
    /// List the ZFS pools of NODE, or of every node: health, how full,
    /// errors, the last scrub (as each node's agent last read them).
    Pools { node: Option<String> },
    /// Take NODE's pools' errors as they stand as seen: `pool-errors` is
    /// raised again only for more. Clear them on the host with `zpool
    /// clear` once dealt with, and this starts over from none.
    ErrorsSeen { node: String },
    /// Schedule scrubs of NODE's pools (`--every DAYS` / `--never`), or start
    /// a scrub now (`--now`, optionally for one `--pool`).
    Scrub {
        node: String,
        #[arg(
            long,
            value_name = "DAYS",
            conflicts_with_all = ["never", "now"],
            required_unless_present_any = ["never", "now"],
            value_parser = clap::value_parser!(u32).range(1..)
        )]
        every: Option<u32>,
        #[arg(long, conflicts_with_all = ["every", "now"])]
        never: bool,
        /// Start a scrub on NODE's healthy pools now (or just --pool).
        #[arg(long, conflicts_with_all = ["every", "never"])]
        now: bool,
        /// Limit --now to a single ZFS pool name.
        #[arg(long, value_name = "POOL", requires = "now")]
        pool: Option<String>,
    },
}

#[derive(Subcommand)]
pub enum CronJobCommand {
    /// Run CRONJOB now, outside its schedule: the Job its schedule would
    /// make this minute, kept in its history. Its suspension and
    /// concurrency policy are for its schedule; a second run within the
    /// minute is refused.
    Run {
        cronjob: String,
        #[arg(short, long)]
        namespace: Option<String>,
    },
}

#[derive(Subcommand)]
pub enum GitRepoCommand {
    /// Trigger an immediate reconciliation of REPO, even if its remote commit
    /// has not changed (checks and heals out-of-band drift immediately).
    Sync {
        repo: String,
        #[arg(short, long)]
        namespace: Option<String>,
        /// Wait for reconciliation to finish and print the resulting status.
        #[arg(long)]
        wait: bool,
        /// How long to wait with --wait (default 120s).
        #[arg(long, default_value = "120s")]
        timeout: legion_api::quantity::Duration,
    },
    /// Pause automatic reconciliation of REPO (`spec.suspend: true`).
    Suspend {
        repo: String,
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// Resume automatic reconciliation of REPO (`spec.suspend: false`).
    Resume {
        repo: String,
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// Show REPO's URL, ref, commit, managed objects, recent history, and diff.
    Status {
        repo: String,
        #[arg(short, long)]
        namespace: Option<String>,
        /// Print the unified diff recorded by the last reconciliation.
        #[arg(long)]
        diff: bool,
    },
}

#[derive(Subcommand)]
pub enum SecretCommand {
    /// Trigger an immediate refresh of an external or `age`-encrypted Secret.
    Sync {
        name: String,
        #[arg(short, long)]
        namespace: Option<String>,
        /// Wait for the leader to record a new sync attempt and print the result.
        #[arg(long)]
        wait: bool,
        /// How long to wait with --wait (default 30s).
        #[arg(long, default_value = "30s")]
        timeout: legion_api::quantity::Duration,
    },
    /// Generate an `age` X25519 keypair locally (offline; no cluster required).
    /// Store the private key in a namespace Secret referenced by `spec.external.age.keySecret`.
    AgeKeygen {
        /// Write the private key to FILE (mode 0600 on Unix) instead of stdout;
        /// the public key is printed to stderr.
        #[arg(short, long)]
        out: Option<PathBuf>,
    },
    /// Encrypt a secret value to an `age1...` recipient locally (offline).
    /// With `--name` and `--key-secret`, outputs a ready-to-apply Secret YAML manifest.
    Encrypt {
        /// `age1...` X25519 public key (from `legion secret age-keygen`).
        #[arg(short, long)]
        recipient: String,
        /// Plaintext value to encrypt (otherwise reads `--file` or stdin).
        #[arg(long, conflicts_with = "file")]
        text: Option<String>,
        /// File whose bytes to encrypt.
        #[arg(short = 'f', long)]
        file: Option<PathBuf>,
        /// Emit a full `kind: Secret` YAML manifest with this name (requires `--key-secret`).
        #[arg(long)]
        name: Option<String>,
        /// Namespace for the emitted Secret YAML manifest (default: `default`).
        #[arg(short, long, default_value = "default")]
        namespace: String,
        /// Same-namespace Secret holding the `age` private key (for YAML output).
        #[arg(long)]
        key_secret: Option<String>,
    },
}

#[derive(Subcommand)]
pub enum ReplicationCommand {
    /// The members of SERVICE: each one's role, position and lag, the
    /// primary Legion names, and any change of primary under way.
    Status {
        service: String,
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// Planned: the primary stops cleanly, and once the replica TO (or the
    /// one furthest ahead) holds all it wrote, that one is promoted.
    Switchover {
        service: String,
        #[arg(long)]
        to: Option<String>,
        /// Promote without waiting for it to catch up.
        #[arg(long)]
        force: bool,
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// Runs a replication plugin through its contract on this cluster
    /// (docs/REPLICATION.md, Conformance): the replicated Service in FILE
    /// (replicas: 3, failing over on its own) and what comes with it are
    /// applied; once formed, each member's plugin is called as its agent
    /// calls it, every operation twice, data seen to travel (with the
    /// plugin's probe); the primary is stopped dead, a replica must be
    /// promoted and the other follow it, and the old primary come back as
    /// a replica. Removed after, unless --keep or a step failed.
    Check {
        #[arg(short, long)]
        file: PathBuf,
        /// Into this namespace, whatever FILE says.
        #[arg(short, long)]
        namespace: Option<String>,
        /// Leave it running after.
        #[arg(long)]
        keep: bool,
    },
    /// A new Service, SERVICE, with FROM's database as it was at TO
    /// (`replication.restore`): FROM's spec, as many members as --replicas
    /// says, its first member's Volume restored from the newest backup of
    /// FROM's members taken before TO, and the log FROM archived replayed
    /// up to TO. FROM goes on as it is. `legion replication status
    /// SERVICE` says how far it got.
    Restore {
        service: String,
        #[arg(long)]
        from: String,
        /// RFC 3339 in UTC (2026-11-25T10:00:00Z); without it, all the log
        /// there is.
        #[arg(long)]
        to: Option<String>,
        /// Start from this backup, VOLUME@NAME as `legion volume backups`
        /// lists them.
        #[arg(long)]
        backup: Option<String>,
        /// The BackupTarget holding FROM's log, if not its `archive.target`.
        #[arg(long)]
        target: Option<String>,
        /// Restore onto this node.
        #[arg(long)]
        node: Option<String>,
        #[arg(long, default_value_t = 1)]
        replicas: u32,
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// The primary is lost (`failover: manual`): promote TO once the old
    /// primary is fenced.
    Failover {
        service: String,
        #[arg(long)]
        to: String,
        /// Pass over the lag and synchronous checks: writes the others
        /// confirmed may be lost.
        #[arg(long)]
        force: bool,
        #[arg(short, long)]
        namespace: Option<String>,
    },
}

#[derive(Subcommand)]
pub enum VolumeCommand {
    /// Move a Volume's data to NODE (its `spec.node`): copied while its
    /// tasks run, which then stop and start again there once the rest has
    /// gone. It stays there, and returns there after a drain. Checked
    /// first (as --dry-run says): refused if it would stay where it is.
    Move {
        volume: String,
        node: String,
        #[arg(short, long)]
        namespace: Option<String>,
        /// Say what it would do (what moves, and its size; what no node
        /// would take; what a disruption budget holds back) and change
        /// nothing: exits 1 if anything would block it.
        #[arg(long)]
        dry_run: bool,
        /// Go ahead even though the check made first finds it would not
        /// complete.
        #[arg(long, conflicts_with = "dry_run")]
        force: bool,
    },
    /// Hand a Volume whose node is down to its replica: it carries on from
    /// the replica's last copy of that node's data, on the replica's node,
    /// what was written there since being lost. Do it only once you know
    /// nothing runs on the node any more (or that it is gone): what still
    /// runs there writes to a copy no longer the Volume's, dropped once the
    /// node is back. `failover: automatic` does this on its own for tasks
    /// that stop where they are cut off (`onPartition: stop`).
    Promote {
        volume: String,
        #[arg(short, long)]
        namespace: Option<String>,
        /// Go ahead without asking.
        #[arg(long)]
        yes: bool,
    },
    /// Back up a Volume's data to a file: a snapshot taken as its tasks
    /// run, so crash-consistent, as after a power cut. The cluster's
    /// backup (`legion backup`) holds no volume's data.
    Backup {
        volume: String,
        #[arg(short, long)]
        output: PathBuf,
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// Restore a Volume from a backup onto NODE, which must not have its
    /// data. The Volume is made once all of it is there, and must not
    /// exist: delete it first, or give another --name. With --replace, it
    /// restores into the Volume of that name lost with its node (removed
    /// with the data on it): the Volume and what uses it are kept, and its
    /// tasks start on NODE. With --from TARGET, FILE is VOLUME@BACKUP, one
    /// of those `legion volume backups VOLUME` lists, restored from the
    /// BackupTarget TARGET.
    Restore {
        file: PathBuf,
        #[arg(long)]
        node: String,
        /// The BackupTarget the backup is on; FILE is then VOLUME@BACKUP.
        #[arg(long, conflicts_with = "replace")]
        from: Option<String>,
        /// The namespace to restore into (default: the backup's).
        #[arg(short, long)]
        namespace: Option<String>,
        /// The Volume's name (default: the backup's).
        #[arg(long)]
        name: Option<String>,
        #[arg(long)]
        replace: bool,
    },
    /// List the backups of a Volume its BackupTarget holds (its
    /// `backup.target`, or --from), oldest first.
    Backups {
        volume: String,
        #[arg(long)]
        from: Option<String>,
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// List ZFS snapshots of a Volume on the node holding its data.
    Snapshots {
        volume: String,
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// Take a ZFS snapshot of a Volume.
    Snapshot {
        volume: String,
        snapshot: String,
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// Roll a Volume's ZFS dataset back to a snapshot (only while no task
    /// uses it). Every later snapshot is destroyed with it, scheduled ones
    /// too, and the next replica copy or backup is whole: it says which
    /// and asks first.
    Rollback {
        volume: String,
        snapshot: String,
        #[arg(short, long)]
        namespace: Option<String>,
        /// Go ahead without asking.
        #[arg(long, short)]
        yes: bool,
    },
    /// Copy a snapshot's data into a new Volume NAME on the same node,
    /// leaving the Volume as it is: `legion volume clone db@legion-auto-1h-20261122T140000Z db-noon`.
    /// A copy, so the snapshot can go after.
    Clone {
        /// VOLUME@SNAPSHOT.
        source: String,
        name: String,
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// Delete a ZFS snapshot of a Volume.
    RmSnapshot {
        volume: String,
        snapshot: String,
        #[arg(short, long)]
        namespace: Option<String>,
    },
}

#[derive(Subcommand)]
pub enum UserCommand {
    /// Certify a person as user NAME and write their credentials to a file
    /// to hand them; with --role, also give them that role in a namespace
    /// (a RoleBinding named after them). The key is made here and never
    /// sent anywhere.
    Create {
        name: String,
        #[arg(long, value_parser = ["view", "edit", "admin"], requires = "namespace")]
        role: Option<String>,
        #[arg(short, long)]
        namespace: Option<String>,
        /// Where to write the credentials (default: NAME.pem).
        #[arg(short, long)]
        output: Option<PathBuf>,
        /// How long the certificate is valid.
        #[arg(long, default_value_t = 90)]
        days: u32,
    },
}

#[derive(Subcommand)]
pub enum AppCommand {
    /// The apps in the catalog.
    List {
        /// Only those of this category (Media, Utilities, …).
        #[arg(long)]
        category: Option<String>,
        /// The catalog to read.
        #[arg(long, default_value = legion_api::app::CATALOG)]
        catalog: String,
    },
    /// What an app is, and the variables it asks for.
    Show {
        app: String,
        #[arg(long, default_value = legion_api::app::CATALOG)]
        catalog: String,
    },
    /// Deploy an app as the stack NAME (default: the app's id) in
    /// namespace NAME, made if missing with what its containers ask to be
    /// allowed. Variables take their defaults unless set; a secret not set
    /// is made up; each storage variable names a Volume.
    Deploy {
        app: String,
        /// The stack's name.
        #[arg(long)]
        name: Option<String>,
        /// The namespace (default: the stack's name).
        #[arg(short, long)]
        namespace: Option<String>,
        /// A variable's value: --set WEB_PORT=8080; may be given again.
        #[arg(long = "set", value_name = "NAME=VALUE")]
        set: Vec<String>,
        /// The image's variant (its tag), as `legion app show` lists them.
        #[arg(long)]
        variant: Option<String>,
        /// Print the objects it would make, and make none.
        #[arg(long)]
        dry_run: bool,
        #[arg(long, default_value = legion_api::app::CATALOG)]
        catalog: String,
    },
}

#[derive(Subcommand)]
pub enum StackCommand {
    /// Create or update a stack's services, volumes, secrets and configs
    /// from a compose file.
    Deploy {
        stack: String,
        #[arg(short = 'c', long = "compose-file", required = true)]
        file: PathBuf,
        /// Namespace of the stack's objects (default: the stack's name).
        #[arg(short, long)]
        namespace: Option<String>,
        /// Remove the stack's services the file no longer has.
        #[arg(long)]
        prune: bool,
        /// Fail on anything Legion cannot honour instead of warning.
        #[arg(long)]
        strict: bool,
    },
    /// Print the objects a compose file becomes, as Legion YAML.
    Convert {
        stack: String,
        #[arg(short = 'c', long = "compose-file", required = true)]
        file: PathBuf,
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// Remove a stack's services, secrets and configs; its volumes and
    /// their data stay.
    Rm {
        stack: String,
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// The stacks: each with its services, how many are ready, and whether
    /// they are stopped.
    Ls {
        /// One namespace's; every namespace you may read by default.
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// Stop every service of a stack (`legion stop` on each).
    Stop {
        stack: String,
        #[arg(short, long)]
        namespace: Option<String>,
    },
    /// Start every service of a stack again.
    Start {
        stack: String,
        #[arg(short, long)]
        namespace: Option<String>,
    },
}

/// The OCI container runtime's supervisor (`legion crun-shim ...`, see
/// `legion_crun::shim`): run before anything else starts, as it forks and
/// must be single-threaded.
pub const CRUN_SHIM: &str = "crun-shim";

/// The program, and the arguments before each of its commands, a builder
/// node builds images with: `program` if given, else this legion's `local`.
fn builder_command(program: Option<String>, args: Vec<String>, no_zfs: bool) -> Vec<String> {
    let default_local = program.is_none();
    let mut cmd = program.map(|p| vec![p]).unwrap_or_else(|| {
        let exe = std::env::current_exe()
            .ok()
            .and_then(|p| p.into_os_string().into_string().ok())
            .unwrap_or_else(|| "legion".to_owned());
        vec![exe, "local".to_owned()]
    });
    let sets_storage = args
        .iter()
        .any(|a| a == "--no-zfs" || a == "--zfs-root" || a.starts_with("--zfs-root="));
    if default_local && no_zfs && !sets_storage {
        cmd.push("--no-zfs".to_owned());
    }
    cmd.extend(args);
    cmd
}

fn main() -> anyhow::Result<()> {
    let argv: Vec<String> = std::env::args().collect();
    if argv.get(1).map(String::as_str) == Some(CRUN_SHIM) {
        std::process::exit(legion_crun::shim::main(&argv[2..]));
    }
    std::thread::Builder::new()
        .name("legion-main".into())
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            let args = Args::parse();
            // A command read by another (`legion reach | head`) stops
            // quietly once that one stops reading, as Unix tools do: Rust
            // ignores SIGPIPE, so each print after panicked ("failed
            // printing to stdout: Broken pipe"). Not the long-running
            // ones, which write to sockets a peer may close at any time.
            if !matches!(
                args.command,
                Command::Daemon { .. } | Command::Join { .. } | Command::NodeResolver { .. }
            ) {
                // SAFETY: setting a signal's disposition to its default,
                // before any other thread is started.
                #[cfg(unix)]
                unsafe {
                    libc::signal(libc::SIGPIPE, libc::SIG_DFL);
                }
            }
            tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()?
                .block_on(Box::pin(run(args)))
        })?
        .join()
        .unwrap_or_else(|p| std::panic::resume_unwind(p))
}

/// A registry as `--insecure-registry` takes it: `host[:port]`, no scheme
/// or path, as image references name registries.
fn registry_host(s: &str) -> Result<String, String> {
    let s = s.trim().to_ascii_lowercase();
    if s.is_empty() || s.contains("://") || s.contains('/') {
        return Err(format!(
            "{s:?}: a registry is host[:port], as in an image reference"
        ));
    }
    Ok(s)
}

async fn run(args: Args) -> anyhow::Result<()> {
    match args.command {
        Command::NodeResolver { listen, zone, pid } => {
            tracing_subscriber::fmt()
                .with_env_filter(
                    tracing_subscriber::EnvFilter::try_from_default_env()
                        .unwrap_or_else(|_| "info".into()),
                )
                .init();
            resolver::run(listen, zone, &pid).await
        }
        Command::Daemon {
            data_dir,
            run_dir,
            listen,
            advertise,
            no_agent,
            witness,
            node_name,
            infra_image,
            zfs_root,
            no_zfs,
            oci_runtime,
            managers,
            metrics_listen,
            console_listen,
            console_cert,
            console_key,
            trust_domain,
            registry_listen,
            registry_advertise,
            registry_dir,
            registry_s3_target,
            registry_s3_prefix,
            registry_cert,
            registry_key,
            registry_gc_interval,
            vip,
            vip_interface,
            vip_vhid,
            vip_password_file,
            ingress_listen,
            ingress_tls_listen,
            mesh_nat,
            mesh_relay,
            load_balancer_interface,
            volume_plugins,
            replication_plugins,
            iscsi_targets,
            iscsi_portal_group,
            iscsi_portal,
            builder,
            builder_args,
            insecure_registries,
            acme_allow_private_dns,
            audit_retention_days,
            audit_max_events,
        } => {
            let vip = match (vip, vip_interface) {
                (Some(addr), Some(interface)) => {
                    let password = match vip_password_file {
                        Some(file) => std::fs::read_to_string(&file)
                            .map_err(|e| anyhow::anyhow!("reading {}: {e}", file.display()))?
                            .trim()
                            .to_owned(),
                        None => String::new(),
                    };
                    Some(legion_manager::vip::VipConfig {
                        interface,
                        vhid: vip_vhid,
                        addr,
                        password,
                    })
                }
                _ => None,
            };
            let read = |p: &PathBuf| {
                std::fs::read_to_string(p)
                    .map_err(|e| anyhow::anyhow!("reading {}: {e}", p.display()))
            };
            let console = match console_listen {
                Some(listen) => Some(legion_manager::Console {
                    listen,
                    cert_pem: console_cert.as_ref().map(read).transpose()?,
                    key_pem: console_key.as_ref().map(read).transpose()?,
                }),
                None => None,
            };
            let registry = match registry_listen {
                Some(listen) => Some(legion_manager::Registry {
                    listen,
                    advertise: registry_advertise,
                    dir: registry_dir,
                    s3_target: registry_s3_target,
                    s3_prefix: registry_s3_prefix,
                    cert_pem: registry_cert.as_ref().map(read).transpose()?,
                    key_pem: registry_key.as_ref().map(read).transpose()?,
                    gc_interval: registry_gc_interval.as_std(),
                }),
                None => None,
            };
            let trust_domain = legion_manager::normalize_trust_domain(&trust_domain)
                .map_err(|e| anyhow::anyhow!("--trust-domain: {e}"))?;
            Box::pin(daemon::run(daemon::Options {
                trust_domain,
                console,
                registry,
                data_dir,
                run_dir,
                listen,
                advertise,
                agent: !no_agent,
                witness,
                node_name,
                infra_image,
                zfs_root,
                no_zfs,
                oci_runtime,
                managers,
                metrics_listen,
                vip,
                ingress_listen,
                ingress_tls_listen,
                mesh_nat,
                mesh_relay,
                load_balancer_interface,
                volume_plugins,
                replication_plugins,
                iscsi_targets,
                iscsi_portal_group,
                iscsi_portal,
                builder: builder_command(builder, builder_args, no_zfs),
                insecure_registries,
                acme_allow_private_dns,
                audit: legion_manager::AuditRetention {
                    age: std::time::Duration::from_secs(audit_retention_days * 24 * 3600),
                    events: audit_max_events,
                    ..Default::default()
                },
            }))
            .await
        }
        Command::Join {
            token,
            manager,
            data_dir,
            advertise,
            node_name,
            witness,
        } => {
            daemon::join(
                &token,
                &manager,
                &data_dir,
                advertise.as_deref(),
                node_name,
                witness,
            )
            .await?;
            Ok(())
        }
        Command::Restore {
            file,
            data_dir,
            advertise,
            unlock_key_file,
        } => daemon::restore(
            file.as_deref(),
            &data_dir,
            advertise,
            unlock_key_file.as_deref(),
        ),
        Command::Image {
            command:
                ImageCommand::Load {
                    file,
                    name,
                    data_dir,
                    zfs_root,
                    no_zfs,
                    node: None,
                },
        } => {
            let root = (!no_zfs).then_some(zfs_root).flatten();
            daemon::load_image(&file, name.as_deref(), &data_dir, root.as_deref()).await
        }
        Command::App {
            command: AppCommand::List { category, catalog },
        } => app::list(&catalog, category.as_deref()).await,
        Command::Secret {
            command: SecretCommand::AgeKeygen { out },
        } => secret_age_keygen(out.as_deref()),
        Command::Secret {
            command:
                SecretCommand::Encrypt {
                    recipient,
                    text,
                    file,
                    name,
                    namespace,
                    key_secret,
                },
        } => secret_encrypt(
            &recipient,
            text.as_deref(),
            file.as_deref(),
            name.as_deref(),
            &namespace,
            key_secret.as_deref(),
        ),
        Command::App {
            command: AppCommand::Show { app, catalog },
        } => app::show(&catalog, &app).await,
        Command::App {
            command:
                AppCommand::Deploy {
                    app,
                    name,
                    namespace,
                    set,
                    variant,
                    dry_run: true,
                    catalog,
                },
        } => app::dry_run(&catalog, &app, &set, variant.as_deref(), name, namespace).await,
        Command::Doctor {
            zfs_root,
            no_zfs,
            oci_runtime,
            json,
        } => doctor::run(
            &legion_sys::Shell::new(),
            (!no_zfs).then_some(zfs_root).flatten().as_deref(),
            &oci_runtime,
            json,
        ),
        Command::Local(cli) => {
            tracing_subscriber::fmt()
                .with_env_filter(
                    tracing_subscriber::EnvFilter::try_from_default_env()
                        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
                )
                .with_writer(std::io::stderr)
                .with_target(false)
                .init();
            Box::pin(local::run_cli(&cli)).await
        }
        Command::Build(args) => {
            tracing_subscriber::fmt()
                .with_env_filter(
                    tracing_subscriber::EnvFilter::try_from_default_env()
                        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
                )
                .with_writer(std::io::stderr)
                .with_target(false)
                .init();
            Box::pin(local::run_build(args)).await
        }
        Command::Context { command } => {
            context::run(command, args.server, args.identity, args.context)
        }
        Command::Run(mut run_args) if run_args.dry_run => {
            if run_args.namespace.is_none()
                && let Ok(target) = context::resolve(args.server, args.identity, args.context)
            {
                run_args.namespace = Some(target.namespace);
            }
            imperative::dry_run_run(&run_args)
        }
        Command::Expose(mut expose_args) if expose_args.dry_run => {
            if expose_args.namespace.is_none()
                && let Ok(target) = context::resolve(args.server, args.identity, args.context)
            {
                expose_args.namespace = Some(target.namespace);
            }
            imperative::dry_run_expose(&expose_args)
        }
        Command::Unlock { key_file } => {
            let target = context::resolve(args.server, args.identity, args.context)?;
            cli::unlock(&target.server, key_file.as_deref()).await
        }
        mut command => {
            let target = context::resolve(args.server, args.identity, args.context)?;
            apply_default_namespace(&mut command, &target.namespace);
            Box::pin(cli::run(&target.server, &target.identity, command)).await
        }
    }
}

/// SIGTERM (rc.d stop) or Ctrl-C.
fn secret_age_keygen(out: Option<&std::path::Path>) -> anyhow::Result<()> {
    use age::secrecy::ExposeSecret;
    let id = age::x25519::Identity::generate();
    let pubkey = id.to_public().to_string();
    let privkey = id.to_string();
    let content = format!("# public key: {pubkey}\n{}\n", privkey.expose_secret());
    if let Some(path) = out {
        #[cfg(unix)]
        {
            use std::io::Write;
            use std::os::unix::fs::OpenOptionsExt;
            let mut f = std::fs::OpenOptions::new()
                .create(true)
                .truncate(true)
                .write(true)
                .mode(0o600)
                .open(path)?;
            f.write_all(content.as_bytes())?;
        }
        #[cfg(not(unix))]
        {
            std::fs::write(path, content.as_bytes())?;
        }
        eprintln!("Public key: {pubkey}");
        eprintln!("Wrote private key to {}", path.display());
    } else {
        print!("{content}");
    }
    Ok(())
}

fn secret_encrypt(
    recipient_str: &str,
    text: Option<&str>,
    file: Option<&std::path::Path>,
    name: Option<&str>,
    namespace: &str,
    key_secret: Option<&str>,
) -> anyhow::Result<()> {
    use std::io::{Read, Write};
    let recipient: age::x25519::Recipient = recipient_str
        .trim()
        .parse()
        .map_err(|e| anyhow::anyhow!("invalid age recipient: {e}"))?;
    let plaintext: Vec<u8> = if let Some(t) = text {
        t.as_bytes().to_vec()
    } else if let Some(p) = file {
        std::fs::read(p)?
    } else {
        let mut buf = Vec::new();
        std::io::stdin().read_to_end(&mut buf)?;
        buf
    };
    let encryptor =
        age::Encryptor::with_recipients(std::iter::once(&recipient as &dyn age::Recipient))
            .map_err(|e| anyhow::anyhow!("age encryptor: {e}"))?;
    let mut armored = Vec::new();
    let armor =
        age::armor::ArmoredWriter::wrap_output(&mut armored, age::armor::Format::AsciiArmor)?;
    let mut writer = encryptor.wrap_output(armor)?;
    writer.write_all(&plaintext)?;
    writer.finish()?.finish()?;
    let ciphertext = String::from_utf8(armored)?;

    if let Some(secret_name) = name {
        let ks = key_secret.ok_or_else(|| {
            anyhow::anyhow!(
                "--key-secret is required when emitting a Secret YAML manifest (--name)"
            )
        })?;
        let mut out = String::new();
        out.push_str("apiVersion: legion/v1\n");
        out.push_str("kind: Secret\n");
        out.push_str("metadata:\n");
        out.push_str(&format!("  name: {secret_name}\n"));
        out.push_str(&format!("  namespace: {namespace}\n"));
        out.push_str("spec:\n");
        out.push_str("  external:\n");
        out.push_str("    age:\n");
        out.push_str(&format!("      keySecret: {ks}\n"));
        out.push_str("      ciphertext: |\n");
        for line in ciphertext.lines() {
            out.push_str("        ");
            out.push_str(line);
            out.push('\n');
        }
        print!("{out}");
    } else {
        print!("{ciphertext}");
    }
    Ok(())
}

pub(crate) async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("installing SIGTERM handler");
        tokio::select! {
            _ = term.recv() => {}
            _ = tokio::signal::ctrl_c() => {}
        }
    }
    #[cfg(not(unix))]
    let _ = tokio::signal::ctrl_c().await;
    tracing::info!("shutting down");
}

/// Applies a context's default namespace (or `LEGION_NAMESPACE`) to commands
/// whose omitted `-n/--namespace` would otherwise fall back to `"default"`.
/// Commands where omitting `-n` means all namespaces (`audit`, `top`, `alerts`,
/// `quota`, `availability`, `stack ls`), the stack/app name, or the YAML
/// manifest's own namespace (`apply`, `diff`, `volume restore`) are left
/// untouched.
fn apply_default_namespace(command: &mut Command, default_ns: &str) {
    if default_ns.is_empty() || default_ns == context::DEFAULT_NAMESPACE {
        return;
    }
    let fill = |ns: &mut Option<String>| {
        if ns.is_none() {
            *ns = Some(default_ns.to_owned());
        }
    };
    match command {
        Command::Get {
            kind, namespace, ..
        }
        | Command::Delete {
            kind, namespace, ..
        } => {
            if !cli::parse_kind(kind).is_ok_and(legion_api::Kind::is_cluster_scoped) {
                fill(namespace);
            }
        }
        Command::List {
            kind,
            namespace,
            all_namespaces,
            ..
        } => {
            if !*all_namespaces
                && !cli::parse_kind(kind).is_ok_and(legion_api::Kind::is_cluster_scoped)
            {
                fill(namespace);
            }
        }
        Command::Run(a) => fill(&mut a.namespace),
        Command::Expose(a) => fill(&mut a.namespace),
        Command::Rollback { namespace, .. }
        | Command::Restart { namespace, .. }
        | Command::Stop { namespace, .. }
        | Command::Start { namespace, .. }
        | Command::Pause { namespace, .. }
        | Command::Resume { namespace, .. }
        | Command::Logs { namespace, .. }
        | Command::BuildLogs { namespace, .. }
        | Command::LogsSearch { namespace, .. }
        | Command::Files { namespace, .. }
        | Command::Cp { namespace, .. }
        | Command::Exec { namespace, .. }
        | Command::PortForward { namespace, .. }
        | Command::Events { namespace, .. }
        | Command::Reach { namespace }
        | Command::Connections { namespace }
        | Command::Topology { namespace }
        | Command::LoadBalancers { namespace } => fill(namespace),
        Command::Cronjob {
            command: CronJobCommand::Run { namespace, .. },
        } => fill(namespace),
        Command::Gitrepo { command } => match command {
            GitRepoCommand::Sync { namespace, .. }
            | GitRepoCommand::Suspend { namespace, .. }
            | GitRepoCommand::Resume { namespace, .. }
            | GitRepoCommand::Status { namespace, .. } => fill(namespace),
        },
        Command::Secret {
            command: SecretCommand::Sync { namespace, .. },
        } => fill(namespace),
        Command::Replication { command } => match command {
            ReplicationCommand::Status { namespace, .. }
            | ReplicationCommand::Switchover { namespace, .. }
            | ReplicationCommand::Restore { namespace, .. }
            | ReplicationCommand::Failover { namespace, .. } => fill(namespace),
            ReplicationCommand::Check { .. } => {}
        },
        Command::Volume { command } => match command {
            VolumeCommand::Move { namespace, .. }
            | VolumeCommand::Promote { namespace, .. }
            | VolumeCommand::Backup { namespace, .. }
            | VolumeCommand::Backups { namespace, .. }
            | VolumeCommand::Snapshots { namespace, .. }
            | VolumeCommand::Snapshot { namespace, .. }
            | VolumeCommand::Rollback { namespace, .. }
            | VolumeCommand::Clone { namespace, .. }
            | VolumeCommand::RmSnapshot { namespace, .. } => fill(namespace),
            VolumeCommand::Restore { .. } => {}
        },
        Command::Image { command } => match command {
            ImageCommand::Pull {
                namespace, secret, ..
            }
            | ImageCommand::Push {
                namespace, secret, ..
            }
            | ImageCommand::Search {
                namespace, secret, ..
            }
            | ImageCommand::Sbom {
                namespace, secret, ..
            }
            | ImageCommand::Inspect {
                namespace, secret, ..
            } if secret.is_some() => fill(namespace),
            _ => {}
        },
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use super::{Args, Command, apply_default_namespace, registry_host};
    use clap::{CommandFactory, Parser};

    fn with_large_stack<F: FnOnce() + Send + 'static>(f: F) {
        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(f)
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn clap_cli_definition_is_valid() {
        with_large_stack(|| {
            Args::command().debug_assert();
            let parsed = Args::try_parse_from([
                "legion",
                "context",
                "add",
                "prod",
                "--server",
                "10.78.0.10:7470",
                "--identity",
                "/tmp/prod.pem",
                "-n",
                "shop",
                "--use",
            ])
            .unwrap();
            assert_eq!(parsed.server.as_deref(), Some("10.78.0.10:7470"));
            assert_eq!(
                parsed.identity.as_deref(),
                Some(std::path::Path::new("/tmp/prod.pem"))
            );
            // Regression: global `--context` must not collide with `legion local`'s
            // positional `context: PathBuf` argument.
            let local_parsed =
                Args::try_parse_from(["legion", "local", "check", "/tmp/build-ctx"]).unwrap();
            assert_eq!(local_parsed.context, None);
        });
    }

    #[test]
    fn default_namespace_applies_to_namespaced_commands_only() {
        with_large_stack(|| {
            let mut list_svc = Args::try_parse_from(["legion", "list", "service"])
                .unwrap()
                .command;
            apply_default_namespace(&mut list_svc, "shop");
            match list_svc {
                Command::List { namespace, .. } => assert_eq!(namespace.as_deref(), Some("shop")),
                _ => panic!("expected List"),
            }

            let mut list_all = Args::try_parse_from(["legion", "list", "service", "-A"])
                .unwrap()
                .command;
            apply_default_namespace(&mut list_all, "shop");
            match list_all {
                Command::List { namespace, .. } => assert_eq!(namespace, None),
                _ => panic!("expected List"),
            }

            let mut list_nodes = Args::try_parse_from(["legion", "list", "node"])
                .unwrap()
                .command;
            apply_default_namespace(&mut list_nodes, "shop");
            match list_nodes {
                Command::List { namespace, .. } => assert_eq!(namespace, None),
                _ => panic!("expected List"),
            }

            let mut explicit =
                Args::try_parse_from(["legion", "get", "service", "web", "-n", "other"])
                    .unwrap()
                    .command;
            apply_default_namespace(&mut explicit, "shop");
            match explicit {
                Command::Get { namespace, .. } => assert_eq!(namespace.as_deref(), Some("other")),
                _ => panic!("expected Get"),
            }
        });
    }

    #[test]
    fn an_insecure_registry_is_a_host_and_port() {
        assert_eq!(
            registry_host("Registry.lan:5000").as_deref(),
            Ok("registry.lan:5000")
        );
        assert_eq!(registry_host("10.78.0.1").as_deref(), Ok("10.78.0.1"));
        for bad in ["", "http://r.lan:5000", "r.lan:5000/v2", " "] {
            assert!(registry_host(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn no_zfs_cli_flags_and_builder_command() {
        with_large_stack(|| {
            // legion daemon --no-zfs
            let parsed = Args::try_parse_from(["legion", "daemon", "--no-zfs"]).unwrap();
            match parsed.command {
                Command::Daemon {
                    no_zfs, zfs_root, ..
                } => {
                    assert!(no_zfs);
                    assert_eq!(zfs_root, None);
                }
                _ => panic!("expected Daemon"),
            }

            // legion doctor --no-zfs (and conflicts with --zfs-root)
            let parsed = Args::try_parse_from(["legion", "doctor", "--no-zfs"]).unwrap();
            match parsed.command {
                Command::Doctor {
                    no_zfs, zfs_root, ..
                } => {
                    assert!(no_zfs);
                    assert_eq!(zfs_root, None);
                }
                _ => panic!("expected Doctor"),
            }
            assert!(
                Args::try_parse_from(["legion", "doctor", "--no-zfs", "--zfs-root", "tank/legion"])
                    .is_err()
            );

            // legion image load --no-zfs (and conflicts with --zfs-root / --node)
            let parsed =
                Args::try_parse_from(["legion", "image", "load", "app.tar", "--no-zfs"]).unwrap();
            match parsed.command {
                Command::Image {
                    command:
                        super::ImageCommand::Load {
                            no_zfs,
                            zfs_root,
                            node,
                            ..
                        },
                } => {
                    assert!(no_zfs);
                    assert_eq!(zfs_root, None);
                    assert_eq!(node, None);
                }
                _ => panic!("expected Image Load"),
            }
            assert!(Args::try_parse_from(["legion", "image", "load", "app.tar"]).is_err());
            assert!(
                Args::try_parse_from([
                    "legion",
                    "image",
                    "load",
                    "app.tar",
                    "--no-zfs",
                    "--zfs-root",
                    "tank/legion",
                ])
                .is_err()
            );
            assert!(
                Args::try_parse_from([
                    "legion", "image", "load", "app.tar", "--no-zfs", "--node", "n1",
                ])
                .is_err()
            );

            // Default builder inherits --no-zfs unless overridden.
            let cmd = super::builder_command(None, vec![], true);
            assert!(cmd.iter().any(|a| a == "--no-zfs"), "{cmd:?}");

            let explicit_zfs =
                super::builder_command(None, vec!["--zfs-root".into(), "tank/b".into()], true);
            assert!(
                !explicit_zfs.iter().any(|a| a == "--no-zfs"),
                "{explicit_zfs:?}"
            );

            let custom = super::builder_command(Some("/usr/local/bin/custom".into()), vec![], true);
            assert_eq!(custom, vec!["/usr/local/bin/custom"]);
        });
    }
}
