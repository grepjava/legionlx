//! `legion daemon`: on a manager node the manager, and on Linux the agent
//! running tasks as OCI containers; on a worker node only the agent. The agent follows its work through the
//! managers' dispatcher either way, its own manager first.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, bail};
use legion_agent::{Agent, AgentConfig, GrpcControl, WireGuardConfig, WireGuardKey};
use legion_api::node::{Capacity, NodeState, NodeStatus, Platform};
use legion_api::quantity::{Bytes, Cpu};

pub struct Options {
    pub data_dir: PathBuf,
    pub run_dir: PathBuf,
    pub listen: SocketAddr,
    pub advertise: Option<String>,
    pub agent: bool,
    /// A witness: votes, runs no tasks, never leads (also when the data
    /// directory says so, [`WITNESS`]).
    pub witness: bool,
    pub node_name: Option<String>,
    pub infra_image: Option<String>,
    pub zfs_root: Option<String>,
    /// Use plain host directory storage under `data_dir` instead of ZFS.
    pub no_zfs: bool,
    pub oci_runtime: PathBuf,
    /// Workers: managers to call instead of those recorded at join.
    pub managers: Vec<String>,
    /// Where to serve Prometheus metrics, if anywhere.
    pub metrics_listen: Option<SocketAddr>,
    pub console: Option<legion_manager::Console>,
    pub registry: Option<legion_manager::Registry>,
    /// SPIFFE trust domain for workload identities (DESIGN.md §6.11).
    pub trust_domain: String,
    /// Managers: the floating address.
    pub vip: Option<legion_manager::vip::VipConfig>,
    /// Where the ingress proxy listens, if anywhere: HTTP and HTTPS.
    pub ingress_listen: Option<SocketAddr>,
    pub ingress_tls_listen: Option<SocketAddr>,
    /// Where load balancer addresses are held; the default route's
    /// interface if unset.
    pub load_balancer_interface: Option<String>,
    /// Behind a NAT no other node gets through: traffic to other such
    /// nodes goes through a relay.
    pub mesh_nat: bool,
    /// Relays between nodes behind NAT.
    pub mesh_relay: bool,
    /// Where the volume plugins are, if not in the default place.
    pub volume_plugins: Option<PathBuf>,
    /// Where the replication plugins are, if not in the default place.
    pub replication_plugins: Option<PathBuf>,
    pub iscsi_targets: Option<PathBuf>,
    pub iscsi_portal_group: String,
    pub iscsi_portal: Option<String>,
    /// The builder program and the arguments before each of its commands,
    /// for Builds (`legion local`).
    pub builder: Vec<String>,
    /// Registries (`host[:port]`) reached over plain HTTP: by the managers
    /// resolving tags, and by the node pulling.
    pub insecure_registries: Vec<String>,
    /// Allow ACME DNS-01 solvers to reach private (RFC 1918 / ULA) addresses.
    pub acme_allow_private_dns: bool,
    /// How long the manager keeps audit events, and how many.
    pub audit: legion_manager::AuditRetention,
}

pub async fn run(opts: Options) -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,openraft=warn".into()),
        )
        // Colours only on a terminal, not in log files.
        .with_ansi(std::io::IsTerminal::is_terminal(&std::io::stdout()))
        .init();
    if opts.no_zfs && opts.zfs_root.is_some() {
        bail!("--no-zfs and --zfs-root cannot be used together");
    }
    let hostname = hostname()?;
    private_dir(&opts.data_dir)?;
    let mut pki = crate::pki::Pki::new(&opts.data_dir);
    if pki.role()? == legion_pki::Role::Worker {
        return run_worker(&opts, &pki, hostname).await;
    }
    if pki.locked() {
        let key = crate::autolock::wait(opts.listen, &opts.data_dir).await?;
        pki = pki.unlock(key)?;
    }
    let node = manager_node(&opts.data_dir, opts.node_name.as_deref(), &pki, &hostname)?;
    legion_api::validate_name(&node).context("node name")?;
    let witness = opts.witness || opts.data_dir.join(WITNESS).exists();
    if witness {
        tracing::info!(
            "a witness: it votes in the managers' quorum, runs no tasks and never leads"
        );
    }
    let tls = pki
        .ensure(&node, &opts.data_dir)
        .context("setting up certificates")?;
    let advertise = manager_address(opts.advertise.as_deref(), opts.listen);
    let vip = match &opts.vip {
        Some(_) if !cfg!(target_os = "linux") => bail!("--vip requires Linux"),
        Some(v) => {
            let sys: Arc<dyn legion_sys::Sys> = Arc::new(legion_sys::Shell::new());
            Some((sys, v.clone()))
        }
        None => None,
    };
    let store_key = pki.store_key().context("the store's key")?;
    // Before the store opens: failing these leaves nothing to close.
    let listener = tokio::net::TcpListener::bind(opts.listen)
        .await
        .with_context(|| format!("listening on {}", opts.listen))?;
    let metrics_listener = bind_metrics(&opts).await?;
    let manager = legion_manager::Manager::open(legion_manager::ManagerConfig {
        tls: Some(tls),
        vip,
        store_key: Some(store_key),
        insecure_registries: opts.insecure_registries.clone(),
        acme_allow_private_dns: opts.acme_allow_private_dns,
        audit: opts.audit,
        console: opts.console.clone(),
        registry: opts.registry.clone(),
        trust_domain: opts.trust_domain.clone(),
        witness,
        ..legion_manager::ManagerConfig::new(&opts.data_dir, &advertise)
    })
    .await
    .map_err(|e| anyhow::anyhow!(e))
    .context("opening the store")?;
    let credentials = manager.credentials().expect("a manager serves with TLS");
    // The agent calls this manager as the node, with the same credentials.
    let control = GrpcControl::new(&node, vec![advertise.clone()], Some(credentials.clone()))
        .map_err(|e| anyhow::anyhow!(e))?;
    let run_agent = opts.agent && !witness && cfg!(target_os = "linux");
    // Kept with the other private keys, so that autolock seals it too.
    let wireguard = run_agent.then(|| {
        let sys = legion_sys::Shell::new();
        let genkey = || Ok(legion_sys::Sys::wg_genkey(&sys)?);
        match pki.wireguard_key(&opts.data_dir, genkey) {
            Ok(key) => WireGuardKey::Given(key),
            Err(e) => {
                tracing::warn!("{e:#}; the agent tries for one itself");
                WireGuardKey::File(opts.data_dir.join("wireguard.key"))
            }
        }
    });
    let pki = Arc::new(std::sync::Mutex::new(pki));
    let autolock = tokio::spawn(crate::autolock::follow(
        manager.store().clone(),
        pki.clone(),
    ));
    let demoted = manager.demoted();
    let rename_ready = manager.rename_ready();
    let rename_ack = manager.rename_ack();
    let renamed = manager.renamed();
    let pki_after = pki.clone();
    let rotation = manager.authority().map(|authority| {
        tokio::spawn(crate::ca::follow(
            manager.store().clone(),
            pki.clone(),
            node.clone(),
            opts.data_dir.clone(),
            credentials.clone(),
            authority,
        ))
    });
    let renewal = tokio::spawn(crate::pki::renew_manager(
        pki,
        node.clone(),
        opts.data_dir.clone(),
        credentials.clone(),
    ));
    tracing::info!(listen = %opts.listen, node_id = manager.id(), "serving");

    let (stop, stopped) = tokio::sync::watch::channel(false);
    let agent = if let Some(wireguard) = wireguard {
        let started = start_agent(
            &opts,
            &node,
            status(hostname, &advertise),
            control,
            credentials,
            wireguard,
            stopped,
        )
        .await;
        match started {
            Ok(agent) => Some(agent),
            Err(e) => {
                // Close the store as a stop does, its handles first.
                let closed = async move {
                    autolock.abort();
                    let _ = autolock.await;
                    if let Some(r) = rotation {
                        r.abort();
                        let _ = r.await;
                    }
                    renewal.abort();
                };
                if let Err(close) = manager.serve(listener, closed).await {
                    tracing::warn!("closing the store: {close}");
                }
                return Err(e);
            }
        }
    } else {
        tracing::info!("agent disabled; this daemon runs the manager only");
        None
    };

    // The agent holds store handles, so it stops before the store does.
    let (agent_task, agent_metrics) = match agent {
        Some(a) => (Some(a.task), Some(a.metrics)),
        None => (None, None),
    };
    let metrics = metrics_listener.map(|l| {
        tokio::spawn(crate::metrics::serve(
            l,
            crate::metrics::collect(Some(manager.metrics()), agent_metrics),
        ))
    });
    let demoting = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let renaming = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let restart_for_rename = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let shutdown = {
        let demoting = demoting.clone();
        let renaming = renaming.clone();
        let restart_for_rename = restart_for_rename.clone();
        let mut demoted = demoted.clone();
        let mut rename_ready = rename_ready.clone();
        let mut renamed = renamed.clone();
        let mut agent_task = agent_task;
        async move {
            enum ManagerStop {
                Shutdown,
                Demote,
                Rename,
            }
            let why = tokio::select! {
                _ = crate::shutdown_signal() => ManagerStop::Shutdown,
                // Demoted: stopped to start again as a worker.
                _ = async { let _ = demoted.wait_for(Option::is_some).await; } => ManagerStop::Demote,
                // Rename requested: stop the local agent BEFORE Task.spec.node moves,
                // ack the rename follower, then wait for completion.
                _ = async { let _ = rename_ready.wait_for(Option::is_some).await; } => ManagerStop::Rename,
            };
            match why {
                ManagerStop::Shutdown => {}
                ManagerStop::Demote => {
                    demoting.store(true, std::sync::atomic::Ordering::SeqCst);
                }
                ManagerStop::Rename => {
                    let _ = stop.send(true);
                    if let Some(task) = agent_task.take() {
                        let _ = task.await;
                    }
                    rename_ack.agent_stopped();
                    tokio::select! {
                        _ = crate::shutdown_signal() => {}
                        _ = async { let _ = renamed.wait_for(Option::is_some).await; } => {
                            renaming.store(true, std::sync::atomic::Ordering::SeqCst);
                        }
                        _ = async { let _ = rename_ready.wait_for(Option::is_none).await; } => {
                            restart_for_rename.store(true, std::sync::atomic::Ordering::SeqCst);
                        }
                    }
                }
            }
            let _ = stop.send(true);
            if let Some(task) = agent_task.take() {
                let _ = task.await;
            }
            // It holds a store handle as well, and the store closes only once
            // every handle is gone: it must end before serving does.
            autolock.abort();
            let _ = autolock.await;
            if let Some(r) = rotation {
                r.abort();
                let _ = r.await;
            }
            renewal.abort();
        }
    };
    let served = manager
        .serve(listener, shutdown)
        .await
        .map_err(|e| anyhow::anyhow!(e));
    if let Some(metrics) = metrics {
        metrics.abort();
    }
    served?;
    if renaming.load(std::sync::atomic::Ordering::SeqCst)
        && let Some(r) = renamed.borrow().clone()
    {
        let relabeled = relabel_jails(&opts.data_dir, &r.old_name, &r.new_name)
            .context("relabeling jail records for renamed node")?;
        pki_after
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .write_renamed(&r.cert_pem, &r.key_pem, &r.ca_pem)
            .context("writing the renamed manager's credentials")?;
        write_persisted_node_name(&opts.data_dir, &r.new_name)
            .context("persisting renamed node name")?;
        tracing::info!(
            from = %r.old_name,
            to = %r.new_name,
            relabeled_jails = relabeled,
            "renamed: starting again under new node name"
        );
        return Err(start_again());
    }
    if restart_for_rename.load(std::sync::atomic::Ordering::SeqCst) {
        tracing::warn!("rename did not complete; starting again under current node name");
        return Err(start_again());
    }
    if demoting.load(std::sync::atomic::Ordering::SeqCst)
        && let Some(d) = demoted.borrow().clone()
    {
        pki_after
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .write_demoted(&opts.data_dir, &d)
            .context("writing the worker's credentials")?;
        tracing::info!("demoted: starting again as a worker");
        return Err(start_again());
    }
    Ok(())
}

/// Starts this daemon again, in the role its data directory now says, with
/// the arguments it was started with; returns only if that fails. Its pods
/// run on and are adopted.
fn start_again() -> anyhow::Error {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        let exe = match std::env::current_exe() {
            Ok(e) => e,
            Err(e) => return anyhow::anyhow!("starting again in the new role: {e}"),
        };
        let e = std::process::Command::new(exe)
            .args(std::env::args_os().skip(1))
            .exec();
        anyhow::anyhow!("starting again in the new role: {e}")
    }
    #[cfg(not(unix))]
    anyhow::anyhow!("starting again in the new role: Unix only")
}

/// A worker's half of a promotion: once its heartbeats ask it to become a
/// manager, it asks to be certified as one and writes what it got. Retries
/// until it has; returns once written.
async fn promote_when_asked(data_dir: std::path::PathBuf, advertise: String, control: GrpcControl) {
    let mut wanted = control.wanted_role();
    loop {
        if wanted.wait_for(|r| r == "manager").await.is_err() {
            return std::future::pending().await;
        }
        match promote_once(&data_dir, &advertise, &control).await {
            Ok(()) => return,
            Err(e) => tracing::warn!("asking to be promoted: {e:#}"),
        }
        tokio::time::sleep(std::time::Duration::from_secs(10)).await;
    }
}

async fn promote_once(
    data_dir: &Path,
    advertise: &str,
    control: &GrpcControl,
) -> anyhow::Result<()> {
    let node_id = legion_manager::node_id(data_dir).map_err(|e| anyhow::anyhow!(e))?;
    let (key_pem, csr_pem) = legion_pki::request()?;
    let protocol = legion_api::protocol::Protocol::current();
    let r = control
        .promote(legion_proto::v1::PromoteRequest {
            csr_pem,
            node_id,
            advertise: advertise.to_owned(),
            protocol: protocol.speaks,
            oldest_protocol: protocol.oldest,
        })
        .await
        .map_err(|e| anyhow::anyhow!("{e}"))?;
    crate::pki::Pki::new(data_dir).write_promoted(
        &r.cert_pem,
        &key_pem,
        &r.ca_pem,
        &r.ca_key_pem,
    )?;
    tracing::info!(node_id, %advertise, "promoted: starting again as a manager");
    Ok(())
}

/// A worker node: the agent alone, calling the cluster's managers.
async fn run_worker(opts: &Options, pki: &crate::pki::Pki, hostname: String) -> anyhow::Result<()> {
    let (node, bundle) = pki.worker()?;
    let credentials =
        legion_manager::Credentials::new(&bundle.ca_pem, &bundle.cert_pem, &bundle.key_pem)
            .map_err(|e| anyhow::anyhow!(e))
            .context("loading the worker's certificate")?;
    if let Some(name) = &opts.node_name
        && *name != node
    {
        if read_persisted_node_name(&opts.data_dir)?.as_deref() == Some(node.as_str()) {
            tracing::warn!(
                given = %name,
                persisted = %node,
                "using renamed node name from data directory instead of --node-name; update your startup flags"
            );
        } else {
            bail!(
                "this worker joined as {node}; its certificate does not cover --node-name {name}"
            );
        }
    }
    if !(opts.agent && cfg!(target_os = "linux")) {
        bail!("a worker runs tasks only: it needs the agent, on Linux");
    }
    if opts.vip.is_some() {
        bail!("--vip is the managers' address; this node is a worker");
    }
    let managers = if opts.managers.is_empty() {
        crate::pki::read_managers(&opts.data_dir)?
    } else {
        opts.managers.clone()
    };
    if managers.is_empty() {
        bail!("no manager to call: pass --manager or join again");
    }
    let control = GrpcControl::new(&node, managers.clone(), Some(credentials.clone()))
        .map_err(|e| anyhow::anyhow!(e))?;
    let renewal = tokio::spawn(crate::pki::renew_worker(
        crate::pki::Pki::new(&opts.data_dir),
        credentials.clone(),
        control.clone(),
    ));
    let metrics_listener = bind_metrics(opts).await?;
    let (stop, stopped) = tokio::sync::watch::channel(false);
    let advertise = match &opts.advertise {
        Some(a) => a.clone(),
        None => worker_address(&managers),
    };
    let agent = start_agent(
        opts,
        &node,
        status(hostname, &advertise),
        control.clone(),
        credentials,
        WireGuardKey::File(opts.data_dir.join("wireguard.key")),
        stopped,
    )
    .await?;
    let metrics = metrics_listener.map(|l| {
        tokio::spawn(crate::metrics::serve(
            l,
            crate::metrics::collect(None, Some(agent.metrics)),
        ))
    });
    tracing::info!(%node, "worker running");
    // As a manager, it is reached where its API listens.
    let manager_advertise = manager_address(opts.advertise.as_deref(), opts.listen);
    enum WorkerAction {
        Stop,
        Promote,
        Rename(String),
    }
    let mut wanted_rename = control.wanted_rename();
    let action = tokio::select! {
        _ = crate::shutdown_signal() => WorkerAction::Stop,
        _ = promote_when_asked(opts.data_dir.clone(), manager_advertise, control.clone()) => WorkerAction::Promote,
        Ok(to) = async {
            wanted_rename
                .wait_for(|n| !n.is_empty())
                .await
                .map(|v| v.clone())
        } => WorkerAction::Rename(to),
    };
    renewal.abort();
    let _ = stop.send(true);
    let _ = agent.task.await;
    if let Some(metrics) = metrics {
        metrics.abort();
    }
    // The managers the agent learned of, for the next start.
    crate::pki::write_managers(&opts.data_dir, &control.managers())?;
    match action {
        WorkerAction::Stop => Ok(()),
        WorkerAction::Promote => Err(start_again()),
        WorkerAction::Rename(target) => {
            tracing::info!(from = %node, to = %target, "completing worker rename");
            if let Err(e) = complete_worker_rename(&opts.data_dir, &node, &control).await {
                tracing::error!(
                    from = %node,
                    to = %target,
                    "worker rename failed: {e:#}; restarting under old name"
                );
            }
            Err(start_again())
        }
    }
}

/// `legion join`: certifies this node with the cluster and stores its
/// credentials in `data_dir`, before the daemon first starts there.
/// In a data directory, what makes its manager a witness (`legion join
/// --witness`): it votes, runs no tasks and never leads.
pub const WITNESS: &str = "witness";

pub async fn join(
    token: &str,
    manager: &str,
    data_dir: &Path,
    advertise: Option<&str>,
    name: Option<String>,
    witness: bool,
) -> anyhow::Result<()> {
    let pki = crate::pki::Pki::new(data_dir);
    if pki.exists() || data_dir.join("store.redb").exists() {
        bail!(
            "{} already holds a node (its own CA or a store); join from an empty data directory",
            data_dir.display()
        );
    }
    let node = match name {
        Some(n) => n,
        None => node_name(&hostname()?)?,
    };
    legion_api::validate_name(&node).context("node name")?;
    private_dir(data_dir)?;
    let id = legion_manager::node_id(data_dir).map_err(|e| anyhow::anyhow!(e))?;
    // A manager needs one; a worker's is ignored.
    let advertise = match advertise {
        Some(a) => with_port(a, DEFAULT_PORT),
        None => reaching(manager)
            .map(|ip| SocketAddr::new(ip, DEFAULT_PORT).to_string())
            .unwrap_or_default(),
    };
    let joined = legion_manager::join(manager, token, &node, id, &advertise)
        .await
        .map_err(|e| anyhow::anyhow!("joining through {manager}: {e}"))?;
    if witness && joined.role != legion_pki::Role::Manager {
        bail!(
            "a witness joins with a manager's token (legion join-token manager); this one is a {}'s",
            joined.role
        );
    }
    pki.write_joined(&joined)?;
    if joined.role == legion_pki::Role::Worker {
        crate::pki::write_managers(data_dir, &[manager.to_owned()])?;
    }
    if witness {
        std::fs::write(data_dir.join(WITNESS), "")
            .with_context(|| format!("marking {} a witness's", data_dir.display()))?;
        println!(
            "joined as witness {node}: it votes, runs no tasks and never leads; start the daemon with --data-dir {}",
            data_dir.display()
        );
        return Ok(());
    }
    println!(
        "joined as {} {node}; start the daemon with --data-dir {}",
        joined.role,
        data_dir.display()
    );
    Ok(())
}

/// The API's port unless --listen says otherwise.
const DEFAULT_PORT: u16 = 7470;

/// The address this host sends from toward `to`: its address on the route
/// there. Connecting a UDP socket picks it and sends nothing.
fn source_address(to: SocketAddr) -> Option<IpAddr> {
    let any: SocketAddr = if to.is_ipv4() {
        (Ipv4Addr::UNSPECIFIED, 0).into()
    } else {
        (std::net::Ipv6Addr::UNSPECIFIED, 0).into()
    };
    let socket = std::net::UdpSocket::bind(any).ok()?;
    socket.connect(to).ok()?;
    let ip = socket.local_addr().ok()?.ip();
    (!ip.is_unspecified()).then_some(ip)
}

/// The address this host reaches `manager` (`host:port`) from.
fn reaching(manager: &str) -> Option<IpAddr> {
    use std::net::ToSocketAddrs;
    let to = manager.to_socket_addrs().ok()?.next()?;
    source_address(to)
}

/// Where other managers reach this one: `--advertise`, or `--listen` when
/// it names an address, or this host's address on its default route.
fn manager_address(advertise: Option<&str>, listen: SocketAddr) -> String {
    if let Some(a) = advertise {
        return with_port(a, listen.port());
    }
    if !listen.ip().is_unspecified() {
        return listen.to_string();
    }
    // Any address outside this host's networks takes the default route.
    let outside = SocketAddr::from((Ipv4Addr::new(192, 0, 2, 1), 9));
    match source_address(outside) {
        Some(ip) => {
            let addr = SocketAddr::new(ip, listen.port()).to_string();
            tracing::info!(%addr, "advertising the default route's address; --advertise chooses another");
            addr
        }
        None => {
            tracing::warn!(
                "no default route: advertising 127.0.0.1, which no other node reaches; pass --advertise"
            );
            SocketAddr::new(Ipv4Addr::LOCALHOST.into(), listen.port()).to_string()
        }
    }
}

/// Where other nodes' WireGuard reaches a worker: the address it reaches
/// its first manager from. Empty, with a warning, if there is none: the
/// node then has no WireGuard endpoint.
fn worker_address(managers: &[String]) -> String {
    match managers.iter().find_map(|m| reaching(m)) {
        Some(ip) => {
            tracing::info!(%ip, "advertising the address the managers are reached from; --advertise chooses another");
            ip.to_string()
        }
        None => {
            tracing::warn!(
                "no route to a manager: no WireGuard endpoint to advertise; pass --advertise"
            );
            String::new()
        }
    }
}

/// Binds the metrics endpoint's listener, if asked for one.
/// The metrics socket, bound before the daemon goes on; an address not on
/// this host yet (the pod network's gateway, before Legion's bridge is up
/// after a reboot) is bound once it is, rather than stopping the daemon.
async fn bind_metrics(opts: &Options) -> anyhow::Result<Option<crate::metrics::Listen>> {
    let Some(addr) = opts.metrics_listen else {
        return Ok(None);
    };
    match tokio::net::TcpListener::bind(addr).await {
        Ok(listener) => {
            tracing::info!(%addr, "serving metrics at /metrics");
            Ok(Some(crate::metrics::Listen::Now(listener)))
        }
        Err(e) if e.kind() == std::io::ErrorKind::AddrNotAvailable => {
            tracing::warn!(%addr, "metrics: the address is not on this host yet; serving there once it is");
            Ok(Some(crate::metrics::Listen::Later(addr)))
        }
        Err(e) => Err(e).with_context(|| format!("listening for metrics on {addr}")),
    }
}

/// A running agent and what it needs.
struct Running {
    task: tokio::task::JoinHandle<()>,
    metrics: crate::metrics::Collect,
}

async fn start_agent(
    opts: &Options,
    node: &str,
    status: NodeStatus,
    control: GrpcControl,
    credentials: Arc<legion_manager::Credentials>,
    wireguard: WireGuardKey,
    stopped: tokio::sync::watch::Receiver<bool>,
) -> anyhow::Result<Running> {
    let mut config = AgentConfig::new(node, opts.run_dir.join("tasks"));
    config.logs_dir = Some(opts.data_dir.join("logs"));
    if let Some(image) = &opts.infra_image {
        config.infra_image = image.clone();
    }
    config.zfs_root = opts.zfs_root.clone();
    if opts.no_zfs {
        config.local_volumes_dir = Some(opts.data_dir.join("volumes"));
        tracing::info!(
            data_dir = %opts.data_dir.display(),
            "running without ZFS (--no-zfs): images, containers, and local volumes use host directories"
        );
    }
    if let Some(dir) = &opts.volume_plugins {
        config.plugin_dir = dir.clone();
    }
    if let Some(dir) = &opts.replication_plugins {
        config.replication_dir = dir.clone();
    }
    if let Some(file) = &opts.iscsi_targets {
        legion_agent::exports::ensure_targets(file, &opts.iscsi_portal_group)
            .with_context(|| format!("making {}", file.display()))?;
    }
    config.iscsi = legion_agent::exports::IscsiConfig {
        targets: opts.iscsi_targets.clone(),
        portal_group: opts.iscsi_portal_group.clone(),
        portal: opts.iscsi_portal.clone(),
    };
    config.ingress = opts.ingress_listen;
    config.ingress_tls = opts.ingress_tls_listen;
    config.load_balancer_interface = opts.load_balancer_interface.clone();
    config.builder.command = opts.builder.clone();
    // Its own process, which pods' lookups need through a restart.
    config.resolver = Some(legion_agent::ExternalResolver {
        command: vec![
            std::env::current_exe()
                .context("finding this binary, for the node resolver")?
                .into(),
            "node-resolver".into(),
        ],
        dir: opts.run_dir.join("resolver"),
    });
    config.wireguard = Some(WireGuardConfig {
        key: wireguard,
        port: legion_net::mesh::PORT,
        nat: opts.mesh_nat,
        relay: opts.mesh_relay,
    });
    let cluster_registry = legion_image::ClusterRegistryHandle::default();
    {
        let (cert_pem, key_pem) = credentials.cert_and_key();
        cluster_registry.set_tls(&credentials.ca_pem(), Some(&cert_pem), Some(&key_pem));
        let mut reg_rx = control.cluster_registry();
        let initial = reg_rx.borrow().clone();
        if !initial.is_empty() {
            cluster_registry.set_endpoint(&initial);
        }
        let handle = cluster_registry.clone();
        let creds = credentials.clone();
        let mut stop_rx = stopped.clone();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    changed = reg_rx.changed() => {
                        if changed.is_err() {
                            return;
                        }
                        let addr = reg_rx.borrow_and_update().clone();
                        handle.set_endpoint(&addr);
                        let (cert, key) = creds.cert_and_key();
                        handle.set_tls(&creds.ca_pem(), Some(&cert), Some(&key));
                    }
                    _ = tokio::time::sleep(std::time::Duration::from_secs(30)) => {
                        let (cert, key) = creds.cert_and_key();
                        handle.set_tls(&creds.ca_pem(), Some(&cert), Some(&key));
                    }
                    _ = stop_rx.wait_for(|s| *s) => return,
                }
            }
        });
    }
    let sys: Arc<dyn legion_sys::Sys> = Arc::new(legion_sys::Shell::new());
    let runtime = Arc::new(crun_runtime(opts, &sys, Some(cluster_registry))?);
    let (task, metrics) = spawn_agent(config, runtime, sys, control, node, status, stopped);
    Ok(Running { task, metrics })
}

fn image_store(
    sys: Arc<dyn legion_sys::Sys>,
    data_dir: &Path,
    zfs_root: Option<&str>,
    insecure_registries: &[String],
    cluster_registry: Option<legion_image::ClusterRegistryHandle>,
) -> anyhow::Result<legion_image::Store> {
    let mut client = insecure_registries.iter().fold(
        legion_image::Client::new().map_err(|e| anyhow::anyhow!(e))?,
        |c, r| c.plain_http(r),
    );
    if let Some(handle) = cluster_registry {
        client = client.with_cluster_registry(handle);
    }
    match zfs_root {
        Some(zfs_root) => legion_image::Store::open(
            sys,
            &format!("{zfs_root}/images"),
            &data_dir.join("images"),
            client,
        ),
        None => legion_image::Store::open_directory(sys, &data_dir.join("images"), client),
    }
    .map_err(|e| anyhow::anyhow!("opening the image store: {e}"))
}

/// `legion image load`: an OCI archive into this node's image store.
pub async fn load_image(
    file: &Path,
    name: Option<&str>,
    data_dir: &Path,
    zfs_root: Option<&str>,
) -> anyhow::Result<()> {
    // Loading reaches no registry.
    let store = image_store(
        Arc::new(legion_sys::Shell::new()),
        data_dir,
        zfs_root,
        &[],
        None,
    )?;
    let image = store
        .load(file, name)
        .await
        .map_err(|e| anyhow::anyhow!("loading {}: {e}", file.display()))?;
    println!("loaded {} ({})", image.references.join(", "), image.id);
    Ok(())
}

#[cfg(unix)]
fn crun_runtime(
    opts: &Options,
    sys: &Arc<dyn legion_sys::Sys>,
    cluster_registry: Option<legion_image::ClusterRegistryHandle>,
) -> anyhow::Result<legion_crun::CrunRuntime> {
    if opts.no_zfs && opts.zfs_root.is_some() {
        bail!("--no-zfs and --zfs-root cannot be used together");
    }
    if !opts.no_zfs && opts.zfs_root.is_none() {
        bail!(
            "the agent keeps images and containers in ZFS: pass --zfs-root <DATASET>, or pass --no-zfs to use plain host directories"
        );
    }
    let zfs = opts.zfs_root.as_deref();
    let images = image_store(
        sys.clone(),
        &opts.data_dir,
        zfs,
        &opts.insecure_registries,
        cluster_registry,
    )?;
    let exe = std::env::current_exe().context("finding this binary, for the supervisor")?;
    legion_crun::CrunRuntime::new(
        sys.clone(),
        Arc::new(images),
        legion_crun::Config {
            state_dir: opts.data_dir.join("containers"),
            dataset: zfs.map(|zfs| format!("{zfs}/containers")),
            shim: vec![exe.into(), crate::CRUN_SHIM.into()],
            oci_runtime: opts.oci_runtime.clone(),
            prune_images: true,
        },
    )
    .context("starting the container runtime")
}

/// Elsewhere the agent does not run; this only keeps the code building.
#[cfg(not(unix))]
fn crun_runtime(
    _: &Options,
    _: &Arc<dyn legion_sys::Sys>,
    _: Option<legion_image::ClusterRegistryHandle>,
) -> anyhow::Result<legion_agent::fake::FakeRuntime> {
    bail!("the agent runs tasks as containers, on Linux")
}

fn spawn_agent<R: legion_agent::Runtime>(
    config: AgentConfig,
    runtime: Arc<R>,
    sys: Arc<dyn legion_sys::Sys>,
    control: GrpcControl,
    node: &str,
    status: NodeStatus,
    mut stopped: tokio::sync::watch::Receiver<bool>,
) -> (tokio::task::JoinHandle<()>, crate::metrics::Collect) {
    let agent = Agent::new(config, runtime, sys, Arc::new(control));
    let metrics = crate::metrics::agent(agent.metrics());
    tracing::info!(%node, "starting the agent");
    let task = tokio::spawn(agent.run(status, async move {
        let _ = stopped.wait_for(|s| *s).await;
    }));
    (task, metrics)
}

/// `advertise` as `host:port`: as given if it has a port, else with
/// `port` (a worker's `--advertise` is often a bare address, and a manager
/// it becomes is reached at one with a port).
fn with_port(advertise: &str, port: u16) -> String {
    if advertise.parse::<SocketAddr>().is_ok() {
        return advertise.to_owned();
    }
    if let Ok(ip) = advertise.parse::<std::net::IpAddr>() {
        return SocketAddr::new(ip, port).to_string();
    }
    let bare = advertise.trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = bare.parse::<std::net::Ipv6Addr>() {
        return SocketAddr::new(ip.into(), port).to_string();
    }
    match advertise.rsplit_once(':') {
        Some((_, p)) if p.parse::<u16>().is_ok() => advertise.to_owned(),
        _ => format!("{advertise}:{port}"),
    }
}

/// The host of `advertise`: `host:port`, `[v6]:port` or a bare address
/// (a v6 one has colons of its own).
fn host_of(advertise: &str) -> String {
    if let Ok(addr) = advertise.parse::<std::net::SocketAddr>() {
        return addr.ip().to_string();
    }
    if advertise.parse::<std::net::IpAddr>().is_ok() {
        return advertise.to_owned();
    }
    advertise
        .rsplit_once(':')
        .map_or(advertise, |(h, _)| h)
        .to_owned()
}

/// What the node registers with: `advertise` is `host:port` or a host.
fn status(hostname: String, advertise: &str) -> NodeStatus {
    NodeStatus {
        state: NodeState::Ready,
        hostname,
        addr: host_of(advertise),
        platform: Platform {
            os: std::env::consts::OS.to_owned(),
            arch: legion_image::oci::arch().to_owned(),
            // Legacy FreeBSD Linuxulator compatibility flag; always false on Linux.
            linux: false,
            no_limits: false,
            no_zfs: false,
        },
        allocatable: Capacity {
            cpu: Cpu(std::thread::available_parallelism().map_or(1, |n| n.get()) as u64 * 1000),
            memory: Bytes(physical_memory().unwrap_or(0)),
        },
        version: env!("CARGO_PKG_VERSION").to_owned(),
        build: build_digest().unwrap_or_default(),
        protocol: legion_api::protocol::Protocol::current(),
        image_pins: true,
        // Assigned by the manager on registration.
        pod_cidr: None,
        // Filled in by the agent.
        wireguard: None,
        // The leader's, kept by registration.
        drain: None,
        // Filled in by the agent, from legion doctor's checks.
        lacks: Vec::new(),
        // Filled in by the agent's reads; registration keeps the last.
        host: None,
        pools: Vec::new(),
    }
}

/// The first 12 hex digits of the SHA-256 of this executable: which build
/// runs, as builds of one version are not told apart by it.
fn build_digest() -> Option<String> {
    use sha2::{Digest, Sha256};
    let bytes = std::fs::read(std::env::current_exe().ok()?).ok()?;
    let hex: String = Sha256::digest(&bytes)
        .iter()
        .take(6)
        .map(|b| format!("{b:02x}"))
        .collect();
    Some(hex)
}

fn hostname() -> anyhow::Result<String> {
    let out = std::process::Command::new("hostname")
        .output()
        .context("running hostname")?;
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_owned())
}

/// Persisted node name written by an in-place rename (`legion node rename`),
/// so re-execs and reboots keep the new name even if `rc.conf` still passes
/// `--node-name <old>`.
const NODE_NAME_FILE: &str = "node-name";

fn read_persisted_node_name(data_dir: &Path) -> anyhow::Result<Option<String>> {
    let path = data_dir.join(NODE_NAME_FILE);
    match std::fs::read_to_string(&path) {
        Ok(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                Ok(None)
            } else {
                Ok(Some(trimmed.to_owned()))
            }
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).with_context(|| format!("reading {}", path.display())),
    }
}

fn write_persisted_node_name(data_dir: &Path, name: &str) -> anyhow::Result<()> {
    let path = data_dir.join(NODE_NAME_FILE);
    let tmp = data_dir.join(format!("{NODE_NAME_FILE}.tmp"));
    {
        use std::io::Write;
        let mut f =
            std::fs::File::create(&tmp).with_context(|| format!("creating {}", tmp.display()))?;
        writeln!(f, "{name}")?;
        f.sync_all()?;
    }
    std::fs::rename(&tmp, &path).with_context(|| format!("writing {}", path.display()))
}

/// Updates `legion.node.id` in every `<data_dir>/containers/*/record.json` from
/// `old` to `new` so the agent adopts its running pods after restarting under
/// the new node name.
fn relabel_jails(data_dir: &Path, old: &str, new: &str) -> anyhow::Result<usize> {
    const LABEL_NODE: &str = "legion.node.id";
    let containers_dir = data_dir.join("containers");
    let entries = match std::fs::read_dir(&containers_dir) {
        Ok(e) => e,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(0),
        Err(e) => return Err(e).with_context(|| format!("reading {}", containers_dir.display())),
    };
    let mut updated = 0usize;
    for entry in entries {
        let entry = entry?;
        let dir = entry.path();
        if !dir.is_dir() {
            continue;
        }
        let Some(mut rec) = legion_crun::state::read::<legion_crun::state::Record>(
            &dir,
            legion_crun::state::RECORD,
        )
        .with_context(|| format!("reading container record in {}", dir.display()))?
        else {
            continue;
        };
        if rec.labels.get(LABEL_NODE).map(String::as_str) == Some(old) {
            rec.labels.insert(LABEL_NODE.to_owned(), new.to_owned());
            legion_crun::state::write(&dir, legion_crun::state::RECORD, &rec)
                .with_context(|| format!("writing container record in {}", dir.display()))?;
            updated += 1;
        }
    }
    Ok(updated)
}

async fn complete_worker_rename(
    data_dir: &Path,
    old_name: &str,
    control: &GrpcControl,
) -> anyhow::Result<()> {
    let mut last_err = None;
    for attempt in 1..=5 {
        let (key_pem, csr_pem) = legion_pki::request()?;
        match control
            .rename_worker(legion_proto::v1::RenameWorkerRequest { csr_pem })
            .await
        {
            Ok(r) => {
                let relabeled = relabel_jails(data_dir, old_name, &r.new_name)
                    .context("relabeling jail records for renamed worker")?;
                crate::pki::Pki::new(data_dir)
                    .write_worker_renamed(&r.cert_pem, &key_pem, &r.ca_pem)
                    .context("writing renamed worker credentials")?;
                write_persisted_node_name(data_dir, &r.new_name)
                    .context("persisting renamed node name")?;
                tracing::info!(
                    from = %old_name,
                    to = %r.new_name,
                    relabeled_jails = relabeled,
                    "worker renamed: starting again under new node name"
                );
                return Ok(());
            }
            Err(e) => {
                tracing::warn!(attempt, "completing worker rename: {e}");
                last_err = Some(anyhow::anyhow!("{e}"));
                if attempt < 5 {
                    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
                }
            }
        }
    }
    Err(last_err.unwrap_or_else(|| anyhow::anyhow!("worker rename failed")))
}

/// A manager's node name: persisted rename takes precedence (even over stale
/// `--node-name` flags in `rc.conf`), else the given `--node-name`, else the
/// certificate's name, else the hostname's first label.
fn manager_node(
    data_dir: &Path,
    given: Option<&str>,
    pki: &crate::pki::Pki,
    hostname: &str,
) -> anyhow::Result<String> {
    if let Some(persisted) = read_persisted_node_name(data_dir)? {
        if let Some(g) = given
            && g != persisted
        {
            tracing::warn!(
                given = g,
                persisted = %persisted,
                "using renamed node name from data directory instead of --node-name; update your startup flags"
            );
        }
        return Ok(persisted);
    }
    match given {
        Some(n) => Ok(n.to_owned()),
        None => match pki.manager_name()? {
            Some(n) => Ok(n),
            None => node_name(hostname),
        },
    }
}

/// The first label of the hostname, as a valid object name.
fn node_name(hostname: &str) -> anyhow::Result<String> {
    let label = hostname
        .split('.')
        .next()
        .unwrap_or_default()
        .to_ascii_lowercase();
    if legion_api::validate_name(&label).is_err() {
        bail!("hostname {hostname:?} does not make a valid node name; pass --node-name");
    }
    Ok(label)
}

fn physical_memory() -> Option<u64> {
    if let Ok(text) = std::fs::read_to_string("/proc/meminfo") {
        for line in text.lines() {
            if let Some(rest) = line.strip_prefix("MemTotal:") {
                let kib: u64 = rest.split_whitespace().next()?.parse().ok()?;
                return Some(kib.saturating_mul(1024));
            }
        }
    }
    None
}

/// `legion restore`: replaces a stopped manager's store with one holding
/// `file`'s backup, or what its own store holds, in which this manager is
/// the only member (DESIGN.md §3.7).
pub fn restore(
    file: Option<&Path>,
    data_dir: &Path,
    advertise: Option<String>,
    unlock_key_file: Option<&Path>,
) -> anyhow::Result<()> {
    let mut pki = crate::pki::Pki::new(data_dir);
    if pki.locked() {
        let Some(f) = unlock_key_file else {
            bail!("this manager is locked: pass --unlock-key-file");
        };
        let text =
            std::fs::read_to_string(f).with_context(|| format!("reading {}", f.display()))?;
        let key = legion_manager::autolock::parse(&text).map_err(|e| anyhow::anyhow!(e))?;
        pki = pki.unlock(key)?;
    }
    if !pki.exists() || pki.role()? != legion_pki::Role::Manager {
        bail!(
            "{} holds no manager of a cluster: restore where a manager ran, with its pki",
            data_dir.display()
        );
    }
    let id_file = data_dir.join("node-id");
    if !id_file.exists() {
        bail!("{} is missing", id_file.display());
    }
    let id = legion_manager::node_id(data_dir).map_err(|e| anyhow::anyhow!(e))?;
    let key = pki.store_key()?;
    let backup = match file {
        Some(file) => {
            let json =
                std::fs::read(file).with_context(|| format!("reading {}", file.display()))?;
            serde_json::from_slice(&json)
                .with_context(|| format!("{} is not a Legion backup", file.display()))?
        }
        None => legion_store::Backup::of_store(data_dir, Some(&key))?,
    };
    backup.check()?;
    let Some(addr) = advertise.or_else(|| backup.managers.get(&id).cloned()) else {
        bail!("the backup does not record this manager's address: pass --advertise");
    };
    let suffix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_secs()
        .to_string();
    let aside = legion_store::set_aside(data_dir, &suffix)?;
    legion_store::restore(data_dir, id, &addr, &backup, Some(&key))?;
    println!(
        "restored {} objects at version {}; this manager ({addr}) is the cluster's only member",
        backup.objects.len(),
        backup.version
    );
    // The private keys sealed as the restored store says, so that the next
    // start takes its unlock key (or none), not the one before.
    let wanted = backup
        .objects
        .iter()
        .find(|o| {
            o.kind == legion_api::Kind::Secret
                && o.metadata.namespace == legion_manager::SYSTEM_NAMESPACE
                && o.metadata.name == "autolock"
        })
        .map(|o| {
            let text = o
                .spec
                .get("key")
                .and_then(|k| k.as_str())
                .unwrap_or_default();
            legion_manager::autolock::parse(text).map_err(|e| anyhow::anyhow!(e))
        })
        .transpose()?;
    if wanted.as_ref() != pki.lock() {
        let sealing = wanted.is_some();
        pki.reseal(wanted)
            .context("sealing the private keys as the backup says")?;
        if sealing {
            println!("the private keys are sealed with the backup's unlock key");
        } else {
            println!("autolock is off in the backup: the private keys are in the clear");
        }
    }
    if let Some(aside) = aside {
        println!("the old store is at {}", aside.display());
    }
    println!("start the daemon; other managers join again from empty data directories");
    Ok(())
}

/// Makes the node's data directory, its owner's alone whatever the umask
/// or however it was started: it holds keys and containers' secrets.
fn private_dir(dir: &Path) -> anyhow::Result<()> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
            .with_context(|| format!("making {} private", dir.display()))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn advertised_addresses_get_a_port() {
        for (advertise, want) in [
            ("10.0.0.5", "10.0.0.5:7470"),
            ("10.0.0.5:7000", "10.0.0.5:7000"),
            ("fd00::5", "[fd00::5]:7470"),
            ("[fd00::5]", "[fd00::5]:7470"),
            ("[fd00::5]:7000", "[fd00::5]:7000"),
            ("m1.example", "m1.example:7470"),
            ("m1.example:7000", "m1.example:7000"),
        ] {
            assert_eq!(with_port(advertise, 7470), want, "{advertise}");
        }
    }

    #[test]
    fn advertised_hosts() {
        for (advertise, host) in [
            ("10.0.0.1:7470", "10.0.0.1"),
            ("10.0.0.1", "10.0.0.1"),
            ("[fd00::1]:7470", "fd00::1"),
            ("fd00::1", "fd00::1"),
            ("node.example:7470", "node.example"),
        ] {
            assert_eq!(host_of(advertise), host, "{advertise}");
        }
    }

    #[test]
    fn advertised_addresses() {
        let any: SocketAddr = "0.0.0.0:7470".parse().unwrap();
        assert_eq!(manager_address(Some("10.0.0.5:7470"), any), "10.0.0.5:7470");
        let one: SocketAddr = "10.0.0.6:7471".parse().unwrap();
        assert_eq!(manager_address(None, one), "10.0.0.6:7471");
        // Every address: one this host has, on the listening port.
        let picked: SocketAddr = manager_address(None, any).parse().unwrap();
        assert_eq!(picked.port(), 7470);
        assert!(!picked.ip().is_unspecified());
        // A manager on this host is reached from loopback.
        assert_eq!(
            reaching("127.0.0.1:7470"),
            Some(IpAddr::from(Ipv4Addr::LOCALHOST))
        );
        assert_eq!(worker_address(&["127.0.0.1:7470".into()]), "127.0.0.1");
        assert_eq!(worker_address(&[]), "");
    }

    #[test]
    fn node_names() {
        assert_eq!(node_name("Web01.example.org").unwrap(), "web01");
        assert!(node_name("under_score").is_err());
    }

    #[test]
    fn a_manager_keeps_the_name_it_joined_as() {
        let dir = tempfile::tempdir().unwrap();
        let pki = crate::pki::Pki::new(dir.path());
        assert_eq!(
            manager_node(dir.path(), None, &pki, "host.example").unwrap(),
            "host"
        );
        pki.ensure("custom", dir.path()).unwrap();
        assert_eq!(
            manager_node(dir.path(), None, &pki, "host.example").unwrap(),
            "custom"
        );
        assert_eq!(
            manager_node(dir.path(), Some("other"), &pki, "host").unwrap(),
            "other"
        );
        // Once renamed, the persisted node-name takes precedence over stale --node-name.
        write_persisted_node_name(dir.path(), "ryzenbsd").unwrap();
        assert_eq!(
            manager_node(dir.path(), Some("other"), &pki, "host").unwrap(),
            "ryzenbsd"
        );
    }

    #[test]
    fn relabel_jails_updates_node_label_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let j1 = dir.path().join("containers").join("pod-1");
        let j2 = dir.path().join("containers").join("pod-2");
        std::fs::create_dir_all(&j1).unwrap();
        std::fs::create_dir_all(&j2).unwrap();
        let make = |id: &str, node: &str| legion_crun::state::Record {
            id: id.into(),
            name: id.into(),
            image: "img".into(),
            created: 0,
            labels: std::collections::BTreeMap::from([
                ("legion.node.id".into(), node.into()),
                ("legion.task.uid".into(), "u1".into()),
            ]),
            annotations: Default::default(),
            parent: None,
            standalone: false,
            netns: Some(id.into()),
            cgroup: None,
            root: std::path::PathBuf::from("/"),
            dataset: None,
            argv: vec![],
            env: vec![],
            user: String::new(),
            work_dir: String::new(),
            hostname: String::new(),
            mounts: vec![],
            params: vec![],
            stop_signal: 15,
            stop_timeout: 10,
            limits: Default::default(),
            oci_runtime: std::path::PathBuf::from("crun"),
            crun_root: std::path::PathBuf::new(),
        };
        legion_crun::state::write(&j1, legion_crun::state::RECORD, &make("p1", "node-a")).unwrap();
        legion_crun::state::write(&j2, legion_crun::state::RECORD, &make("p2", "other")).unwrap();

        let n = relabel_jails(dir.path(), "node-a", "node-b").unwrap();
        assert_eq!(n, 1);
        let r1: legion_crun::state::Record =
            legion_crun::state::read(&j1, legion_crun::state::RECORD)
                .unwrap()
                .unwrap();
        let r2: legion_crun::state::Record =
            legion_crun::state::read(&j2, legion_crun::state::RECORD)
                .unwrap()
                .unwrap();
        assert_eq!(r1.labels["legion.node.id"], "node-b");
        assert_eq!(r1.labels["legion.task.uid"], "u1");
        assert_eq!(r2.labels["legion.node.id"], "other");
    }
}
