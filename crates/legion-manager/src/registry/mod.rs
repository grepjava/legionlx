//! Built-in cluster OCI Distribution v2 registry (DESIGN.md §6.10).
//!
//! Optional per-manager HTTPS OCI v2 server (`--registry-listen`) backed by
//! either a local/ZFS directory (`--registry-dir`) or a shared S3
//! `BackupTarget` (`--registry-s3-target`), authenticated via cluster CA mTLS
//! or stateless HMAC-SHA256 Bearer/Basic tokens, with namespace RBAC and
//! mark-and-sweep garbage collection.

pub(crate) mod auth;
pub(crate) mod gc;
mod handlers;
pub(crate) mod rpc;
pub(crate) mod storage;

use std::collections::BTreeMap;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant};

use axum::Extension;
use legion_api::data::DataSpec;
use legion_api::registry::{RegistryEndpoint, RegistryGcReport, RegistryStatus};
use legion_api::{Kind, Object, ObjectKey};
use legion_pki::{Identity, Role};
use legion_store::{Command, Outcome, Precondition, Store};
use tokio::net::TcpListener;
use tokio_rustls::TlsAcceptor;
use tokio_rustls::rustls::ServerConfig;
use tokio_rustls::rustls::crypto::CryptoProvider;
use tokio_rustls::rustls::pki_types::pem::PemObject;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::server::{ClientHello, ResolvesServerCert};
use tokio_rustls::rustls::sign::CertifiedKey;

use crate::Credentials;
use crate::api::ApiService;
use crate::ca;
use crate::join::SYSTEM_NAMESPACE;
use storage::Storage;

/// Config object in `legion-system` recording each registry-enabled manager's
/// advertised endpoint (`BTreeMap<manager_name, RegistryEndpoint>`).
const ENDPOINTS_NAME: &str = "registry-endpoints";

/// Default periodic garbage collection interval (24 hours).
pub const DEFAULT_GC_INTERVAL: Duration = Duration::from_secs(24 * 3600);

/// Default S3 object key prefix inside the `BackupTarget` bucket.
pub const DEFAULT_S3_PREFIX: &str = "registry/";

/// Lifetime of dynamically minted registry server certificates (7 days).
const SERVER_CERT_LIFETIME: Duration = Duration::from_secs(7 * 24 * 3600);
/// Refresh dynamically minted server certificates after 24 hours (or sooner on
/// CA rotation).
const SERVER_CERT_REFRESH: Duration = Duration::from_secs(24 * 3600);
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(15);
const PUBLISH_PERIOD: Duration = Duration::from_secs(30);

/// Configuration for a manager's built-in OCI registry (`--registry-listen`).
#[derive(Debug, Clone)]
pub struct Registry {
    pub listen: SocketAddr,
    /// Optional `host:port` override advertised to nodes, builders, and clients.
    pub advertise: Option<String>,
    /// Local or ZFS directory root; defaults to `<data_dir>/registry` when
    /// `s3_target` is unset.
    pub dir: Option<PathBuf>,
    /// Optional cluster `BackupTarget` name for stateless S3 HA storage.
    pub s3_target: Option<String>,
    /// Key prefix inside the S3 bucket (default `registry/`).
    pub s3_prefix: String,
    /// Optional operator-supplied server TLS certificate PEM; when omitted,
    /// the manager mints and refreshes a certificate from the cluster CA with
    /// IP and DNS SANs.
    pub cert_pem: Option<String>,
    pub key_pem: Option<String>,
    /// Periodic leader garbage collection interval (`Duration::ZERO` disables
    /// automatic GC; manual `legion registry gc` still works).
    pub gc_interval: Duration,
}

impl Registry {
    pub fn new(listen: SocketAddr) -> Self {
        Self {
            listen,
            advertise: None,
            dir: None,
            s3_target: None,
            s3_prefix: DEFAULT_S3_PREFIX.to_owned(),
            cert_pem: None,
            key_pem: None,
            gc_interval: DEFAULT_GC_INTERVAL,
        }
    }
}

/// Shared runtime state of the built-in registry, accessed by both the HTTPS
/// OCI v2 server and the `Cluster.Registry*` gRPC / console API handlers.
pub(crate) struct State {
    pub(crate) store: Store,
    pub(crate) storage: Storage,
    pub(crate) config: Registry,
    pub(crate) address: String,
    pub(crate) manager_name: String,
    pub(crate) last_gc: Mutex<Option<RegistryGcReport>>,
    pub(crate) cached_stats: Mutex<storage::StorageStats>,
    gc_lock: tokio::sync::Mutex<()>,
}

impl State {
    pub(crate) fn new(
        store: Store,
        storage: Storage,
        config: Registry,
        address: String,
        manager_name: String,
    ) -> Self {
        Self {
            store,
            storage,
            config,
            address,
            manager_name,
            last_gc: Mutex::new(None),
            cached_stats: Mutex::new(storage::StorageStats::default()),
            gc_lock: tokio::sync::Mutex::new(()),
        }
    }

    pub(crate) fn backend_label(&self) -> String {
        self.storage.backend_label()
    }

    pub(crate) async fn refresh_stats(&self) -> Result<storage::StorageStats, String> {
        let stats = self.storage.stats().await?;
        *self.cached_stats.lock().unwrap_or_else(|e| e.into_inner()) = stats.clone();
        Ok(stats)
    }

    pub(crate) fn metrics_snapshot(&self) -> (storage::StorageStats, Option<RegistryGcReport>) {
        let stats = self
            .cached_stats
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let last_gc = self
            .last_gc
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        (stats, last_gc)
    }

    pub(crate) async fn status(&self) -> Result<RegistryStatus, String> {
        let stats = self.refresh_stats().await?;
        let endpoints: Vec<RegistryEndpoint> = read_endpoints(&self.store)?.into_values().collect();
        let canonical = canonical_address(&self.store).unwrap_or_else(|| self.address.clone());
        let last_gc = self
            .last_gc
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        Ok(RegistryStatus {
            enabled: true,
            address: canonical,
            backend: self.backend_label(),
            repositories: stats.repositories,
            tags: stats.tags,
            manifests: stats.manifests,
            blobs: stats.blobs,
            bytes: stats.bytes,
            endpoints,
            last_gc,
        })
    }

    pub(crate) async fn run_gc(
        &self,
        dry_run: bool,
        grace: Duration,
    ) -> Result<RegistryGcReport, String> {
        let _guard = self.gc_lock.lock().await;
        let report = gc::run_gc(&self.storage, &self.store, dry_run, grace).await?;
        if !dry_run {
            *self.last_gc.lock().unwrap_or_else(|e| e.into_inner()) = Some(report.clone());
            let _ = self.refresh_stats().await;
        }
        Ok(report)
    }
}

/// Binds `config.listen` for the built-in OCI registry.
pub(crate) async fn bind(config: &Registry) -> Result<TcpListener, crate::Error> {
    TcpListener::bind(config.listen)
        .await
        .map_err(|e| format!("the registry's address {}: {e}", config.listen).into())
}

/// Opens the configured storage backend (local/ZFS directory or S3
/// `BackupTarget`).
pub(crate) fn open_storage(
    config: &Registry,
    data_dir: &Path,
    store: Store,
) -> Result<Storage, crate::Error> {
    if let Some(target) = &config.s3_target {
        let uploads_dir = config
            .dir
            .clone()
            .unwrap_or_else(|| data_dir.join("registry-uploads"));
        Storage::s3(target.clone(), config.s3_prefix.clone(), uploads_dir, store)
            .map_err(Into::into)
    } else {
        let root = config
            .dir
            .clone()
            .unwrap_or_else(|| data_dir.join("registry"));
        Storage::fs(root).map_err(Into::into)
    }
}

/// Computes the `host:port` advertised to nodes, builders, and clients for
/// this manager's registry.
pub(crate) fn advertise_address(
    config: &Registry,
    bound: SocketAddr,
    manager_advertise: &str,
) -> String {
    if let Some(adv) = &config.advertise {
        let trimmed = adv
            .trim()
            .trim_start_matches("https://")
            .trim_start_matches("http://")
            .trim_end_matches('/');
        if !trimmed.is_empty() {
            return trimmed.to_owned();
        }
    }
    let host = if bound.ip().is_unspecified() {
        let raw = strip_port(manager_advertise);
        match raw.parse::<IpAddr>() {
            Ok(ip) if ip.is_unspecified() => "127.0.0.1".to_owned(),
            Ok(IpAddr::V6(ip)) => format!("[{ip}]"),
            _ if raw.is_empty() => "127.0.0.1".to_owned(),
            _ => raw.to_owned(),
        }
    } else {
        match bound.ip() {
            IpAddr::V6(ip) => format!("[{ip}]"),
            ip => ip.to_string(),
        }
    };
    format!("{host}:{}", bound.port())
}

fn strip_port(addr: &str) -> &str {
    let addr = addr.trim();
    if let Some(rest) = addr.strip_prefix('[') {
        return rest.split(']').next().unwrap_or(rest);
    }
    match addr.rsplit_once(':') {
        Some((h, port)) if port.chars().all(|c| c.is_ascii_digit()) => h,
        _ => addr,
    }
}

// ---------------------------------------------------------------------------
// Cluster endpoint discovery (`legion-system` Config `registry-endpoints`)
// ---------------------------------------------------------------------------

fn endpoints_key() -> ObjectKey {
    ObjectKey::new(Kind::Config, SYSTEM_NAMESPACE, ENDPOINTS_NAME)
}

pub(crate) fn read_endpoints(store: &Store) -> Result<BTreeMap<String, RegistryEndpoint>, String> {
    let Some(obj) = store.get(&endpoints_key()).map_err(|e| e.to_string())? else {
        return Ok(BTreeMap::new());
    };
    let spec: DataSpec = serde_json::from_value(obj.spec).map_err(|e| e.to_string())?;
    let map = serde_json::from_str(spec.text.as_deref().unwrap_or("{}"))
        .map_err(|e| format!("{ENDPOINTS_NAME}: {e}"))?;
    Ok(map)
}

/// Returns the canonical cluster registry endpoint, preferring the current
/// Raft leader if it serves the registry, else an S3-backed manager, else the
/// first registered endpoint.
pub(crate) fn canonical_endpoint(
    store: &Store,
    leader_name: Option<&str>,
) -> Option<RegistryEndpoint> {
    let map = read_endpoints(store).ok()?;
    if let Some(name) = leader_name
        && let Some(ep) = map.get(name)
    {
        return Some(ep.clone());
    }
    if let Some(ep) = map.values().find(|e| e.backend.starts_with("s3:")) {
        return Some(ep.clone());
    }
    map.into_values().next()
}

/// Returns the canonical cluster registry `host:port`, if any manager in the
/// cluster has advertised one.
pub(crate) fn canonical_address(store: &Store) -> Option<String> {
    let leader_id = store.raft.metrics().borrow().current_leader;
    let leader_name = leader_id.and_then(|id| {
        crate::managers::names(store)
            .ok()
            .and_then(|names| names.get(&id).cloned())
    });
    canonical_endpoint(store, leader_name.as_deref()).map(|e| e.address)
}

async fn publish_endpoint(api: &ApiService, endpoint: &RegistryEndpoint) -> Result<(), String> {
    for _ in 0..4 {
        let existing = api.store.get(&endpoints_key()).map_err(|e| e.to_string())?;
        let (mut map, version): (BTreeMap<String, RegistryEndpoint>, Option<u64>) = match existing {
            Some(obj) => {
                let spec: DataSpec = serde_json::from_value(obj.spec).map_err(|e| e.to_string())?;
                let map = serde_json::from_str(spec.text.as_deref().unwrap_or("{}"))
                    .map_err(|e| format!("{ENDPOINTS_NAME}: {e}"))?;
                (map, Some(obj.metadata.version))
            }
            None => (BTreeMap::new(), None),
        };
        if map
            .get(&endpoint.node_name)
            .is_some_and(|e| e.address == endpoint.address && e.backend == endpoint.backend)
        {
            return Ok(());
        }
        map.insert(endpoint.node_name.clone(), endpoint.clone());
        let spec = DataSpec {
            data: None,
            text: Some(serde_json::to_string(&map).expect("serializes")),
            external: None,
        };
        let obj = Object::new(
            Kind::Config,
            SYSTEM_NAMESPACE,
            ENDPOINTS_NAME,
            serde_json::to_value(spec).expect("serializes"),
        );
        let precondition = version.map_or(Precondition::MustNotExist, Precondition::Version);
        match api
            .write(Command::Put {
                object: obj,
                precondition,
            })
            .await
            .map_err(|s| s.message().to_owned())?
        {
            Outcome::Written(_) => return Ok(()),
            Outcome::Conflict { .. } => continue,
            other => return Err(format!("unexpected outcome publishing endpoint: {other:?}")),
        }
    }
    Ok(())
}

/// Renames `old` to `new` in `Config/legion-system/registry-endpoints` if present.
pub(crate) async fn rename_endpoint(
    api: &ApiService,
    old: &str,
    new: &str,
) -> Result<(), tonic::Status> {
    for _ in 0..5 {
        let existing = api
            .store
            .get(&endpoints_key())
            .map_err(|e| tonic::Status::internal(e.to_string()))?;
        let Some(obj) = existing else {
            return Ok(());
        };
        let spec: DataSpec =
            serde_json::from_value(obj.spec).map_err(|e| tonic::Status::internal(e.to_string()))?;
        let mut map: BTreeMap<String, RegistryEndpoint> =
            serde_json::from_str(spec.text.as_deref().unwrap_or("{}"))
                .map_err(|e| tonic::Status::internal(format!("{ENDPOINTS_NAME}: {e}")))?;
        let Some(mut ep) = map.remove(old) else {
            return Ok(());
        };
        ep.node_name = new.to_owned();
        map.insert(new.to_owned(), ep);
        let spec = DataSpec {
            data: None,
            text: Some(serde_json::to_string(&map).expect("serializes")),
            external: None,
        };
        let next = Object::new(
            Kind::Config,
            SYSTEM_NAMESPACE,
            ENDPOINTS_NAME,
            serde_json::to_value(spec).expect("serializes"),
        );
        match api
            .write(Command::Put {
                object: next,
                precondition: Precondition::Version(obj.metadata.version),
            })
            .await?
        {
            Outcome::Written(_) => return Ok(()),
            Outcome::Conflict { .. } => continue,
            other => {
                return Err(tonic::Status::internal(format!(
                    "unexpected outcome renaming registry endpoint: {other:?}"
                )));
            }
        }
    }
    Err(tonic::Status::aborted(
        "registry endpoints keep changing; retry",
    ))
}

// ---------------------------------------------------------------------------
// Dynamic TLS server certificate resolver
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct StaticCertResolver(Arc<CertifiedKey>);

impl ResolvesServerCert for StaticCertResolver {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        Some(self.0.clone())
    }
}

struct CachedServerCert {
    ca_digest: String,
    renew_at: Instant,
    certified: Arc<CertifiedKey>,
}

struct DynamicServerCertResolver {
    authority: ca::Authority,
    peer: Arc<Credentials>,
    provider: Arc<CryptoProvider>,
    manager_name: String,
    dns_names: Vec<String>,
    ips: Vec<IpAddr>,
    cached: RwLock<Option<CachedServerCert>>,
}

impl std::fmt::Debug for DynamicServerCertResolver {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DynamicServerCertResolver")
            .field("manager_name", &self.manager_name)
            .field("dns_names", &self.dns_names)
            .field("ips", &self.ips)
            .finish()
    }
}

impl DynamicServerCertResolver {
    fn new(
        authority: ca::Authority,
        peer: Arc<Credentials>,
        provider: Arc<CryptoProvider>,
        manager_name: String,
        dns_names: Vec<String>,
        ips: Vec<IpAddr>,
    ) -> Result<Self, String> {
        let resolver = Self {
            authority,
            peer,
            provider,
            manager_name,
            dns_names,
            ips,
            cached: RwLock::new(None),
        };
        // Mint initial certificate eagerly so startup catches any error.
        let _ = resolver.current_or_mint()?;
        Ok(resolver)
    }

    fn current_or_mint(&self) -> Result<Arc<CertifiedKey>, String> {
        let ca = self.authority.ca();
        let digest = ca.digest();
        let now = Instant::now();
        {
            let guard = self.cached.read().unwrap_or_else(|e| e.into_inner());
            if let Some(c) = guard.as_ref()
                && c.ca_digest == digest
                && now < c.renew_at
            {
                return Ok(c.certified.clone());
            }
        }
        let name = if self.manager_name.is_empty() {
            "registry"
        } else {
            &self.manager_name
        };
        let id = Identity::new(name, Role::Manager);
        let issued = ca
            .issue_server(&id, &self.dns_names, &self.ips, SERVER_CERT_LIFETIME)
            .map_err(|e| format!("issuing registry server certificate: {e}"))?;
        let ca_pem = self.peer.ca_pem();
        let certified = Arc::new(build_certified_key(
            &self.provider,
            &issued.cert_pem,
            &issued.key_pem,
            Some(&ca_pem),
        )?);
        *self.cached.write().unwrap_or_else(|e| e.into_inner()) = Some(CachedServerCert {
            ca_digest: digest,
            renew_at: now + SERVER_CERT_REFRESH,
            certified: certified.clone(),
        });
        Ok(certified)
    }
}

impl ResolvesServerCert for DynamicServerCertResolver {
    fn resolve(&self, _: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        match self.current_or_mint() {
            Ok(k) => Some(k),
            Err(e) => {
                tracing::warn!("registry TLS certificate refresh failed: {e}");
                self.cached
                    .read()
                    .unwrap_or_else(|e| e.into_inner())
                    .as_ref()
                    .map(|c| c.certified.clone())
            }
        }
    }
}

fn build_certified_key(
    provider: &Arc<CryptoProvider>,
    cert_pem: &str,
    key_pem: &str,
    extra_ca_pem: Option<&str>,
) -> Result<CertifiedKey, String> {
    let mut certs: Vec<CertificateDer<'static>> =
        CertificateDer::pem_slice_iter(cert_pem.as_bytes())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| format!("parsing server certificate PEM: {e}"))?;
    if certs.is_empty() {
        return Err("server certificate PEM is empty".to_owned());
    }
    if let Some(ca_pem) = extra_ca_pem {
        for c in CertificateDer::pem_slice_iter(ca_pem.as_bytes()) {
            certs.push(c.map_err(|e| format!("parsing CA PEM: {e}"))?);
        }
    }
    let key = PrivateKeyDer::from_pem_slice(key_pem.as_bytes())
        .map_err(|e| format!("parsing server key PEM: {e}"))?;
    let signing_key = provider
        .key_provider
        .load_private_key(key)
        .map_err(|e| format!("loading server private key: {e}"))?;
    let ck = CertifiedKey::new(certs, signing_key);
    ck.keys_match()
        .map_err(|e| format!("server certificate and key do not match: {e}"))?;
    Ok(ck)
}

fn collect_sans(
    bound: SocketAddr,
    address: &str,
    manager_advertise: &str,
    vip_ip: Option<IpAddr>,
) -> (Vec<String>, Vec<IpAddr>) {
    let mut dns = vec![legion_pki::SERVER_NAME.to_owned(), "localhost".to_owned()];
    let mut ips = vec![
        IpAddr::V4(Ipv4Addr::LOCALHOST),
        IpAddr::V6(Ipv6Addr::LOCALHOST),
    ];
    if !bound.ip().is_unspecified() {
        ips.push(bound.ip());
    }
    for raw in [strip_port(address), strip_port(manager_advertise)] {
        if raw.is_empty() {
            continue;
        }
        if let Ok(ip) = raw.parse::<IpAddr>() {
            if !ip.is_unspecified() {
                ips.push(ip);
            }
        } else {
            dns.push(raw.to_owned());
        }
    }
    if let Some(vip) = vip_ip
        && !vip.is_unspecified()
    {
        ips.push(vip);
    }
    (dns, ips)
}

#[allow(clippy::too_many_arguments)]
fn build_tls_acceptor(
    config: &Registry,
    bound: SocketAddr,
    address: &str,
    manager_name: &str,
    manager_advertise: &str,
    peer: &Arc<Credentials>,
    authority: Option<ca::Authority>,
    vip_ip: Option<IpAddr>,
) -> Result<TlsAcceptor, String> {
    let provider = Arc::new(tokio_rustls::rustls::crypto::ring::default_provider());
    let resolver: Arc<dyn ResolvesServerCert> = match (&config.cert_pem, &config.key_pem) {
        (Some(cert), Some(key)) => {
            let ck = Arc::new(build_certified_key(&provider, cert, key, None)?);
            Arc::new(StaticCertResolver(ck))
        }
        (Some(_), None) | (None, Some(_)) => {
            return Err("both --registry-cert and --registry-key must be set together".to_owned());
        }
        (None, None) => {
            let authority = authority.ok_or_else(|| {
                "registry requires either the cluster CA key or --registry-cert/--registry-key"
                    .to_owned()
            })?;
            let (dns, ips) = collect_sans(bound, address, manager_advertise, vip_ip);
            Arc::new(DynamicServerCertResolver::new(
                authority,
                peer.clone(),
                provider.clone(),
                manager_name.to_owned(),
                dns,
                ips,
            )?)
        }
    };

    let mut server = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| e.to_string())?
        .with_client_cert_verifier(peer.client_cert_verifier())
        .with_cert_resolver(resolver);
    server.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    Ok(TlsAcceptor::from(Arc::new(server)))
}

/// Runs the built-in OCI v2 HTTPS registry, endpoint publisher, and periodic
/// leader garbage collector until the manager closes.
pub(crate) async fn run(
    listener: Arc<TcpListener>,
    state: Arc<State>,
    api: ApiService,
    peer: Arc<Credentials>,
    authority: Option<ca::Authority>,
    manager_advertise: String,
    vip_ip: Option<IpAddr>,
) {
    let bound = match listener.local_addr() {
        Ok(a) => a,
        Err(e) => {
            tracing::warn!("registry local_addr failed: {e}; not serving registry");
            return;
        }
    };
    let acceptor = match build_tls_acceptor(
        &state.config,
        bound,
        &state.address,
        &state.manager_name,
        &manager_advertise,
        &peer,
        authority,
        vip_ip,
    ) {
        Ok(a) => a,
        Err(e) => {
            tracing::warn!("registry TLS setup failed: {e}; not serving registry");
            return;
        }
    };

    // Background task: advertise this manager's registry endpoint in
    // `legion-system`, initialize the cluster HMAC token signing key, and
    // refresh cached storage stats for Prometheus metrics.
    let pub_state = state.clone();
    let pub_api = api.clone();
    let mut pub_closing = api.closing.clone();
    tokio::spawn(async move {
        let ep = RegistryEndpoint {
            node_id: pub_api.id,
            node_name: if pub_state.manager_name.is_empty() {
                format!("manager-{}", pub_api.id)
            } else {
                pub_state.manager_name.clone()
            },
            address: pub_state.address.clone(),
            backend: pub_state.backend_label(),
            updated_ms: storage::now_ms(),
        };
        loop {
            let _ = pub_state.refresh_stats().await;
            if pub_api
                .store
                .raft
                .metrics()
                .borrow()
                .current_leader
                .is_some()
            {
                if let Err(e) = auth::ensure_token_key(&pub_api).await {
                    tracing::debug!("registry token key init: {e}");
                }
                let mut current_ep = ep.clone();
                current_ep.updated_ms = storage::now_ms();
                if let Err(e) = publish_endpoint(&pub_api, &current_ep).await {
                    tracing::debug!("registry endpoint publish: {e}");
                }
            }
            tokio::select! {
                _ = tokio::time::sleep(PUBLISH_PERIOD) => {}
                _ = pub_closing.wait_for(|c| *c) => return,
            }
        }
    });

    // Background task: periodic garbage collection while leading.
    if !state.config.gc_interval.is_zero() {
        let gc_state = state.clone();
        let gc_closing = api.closing.clone();
        let id = api.id;
        let interval = state.config.gc_interval;
        tokio::spawn(async move {
            let store = gc_state.store.clone();
            crate::controller::while_leading(&store, id, gc_closing, "registry gc", || {
                let st = gc_state.clone();
                async move {
                    loop {
                        tokio::time::sleep(interval).await;
                        match st.run_gc(false, gc::DEFAULT_GRACE).await {
                            Ok(r) => tracing::info!(
                                manifests_removed = r.manifests_removed,
                                blobs_removed = r.blobs_removed,
                                uploads_removed = r.uploads_removed,
                                bytes_reclaimed = r.bytes_reclaimed,
                                "registry GC pass finished"
                            ),
                            Err(e) => tracing::warn!("registry GC pass failed: {e}"),
                        }
                    }
                }
            })
            .await;
        });
    }

    let base_router = handlers::router(state.clone(), api.clone());
    let mut closing = api.closing.clone();
    tracing::info!(
        listen = %bound,
        advertise = %state.address,
        backend = %state.backend_label(),
        "serving built-in OCI registry"
    );

    loop {
        let accepted = tokio::select! {
            a = listener.accept() => a,
            _ = closing.wait_for(|c| *c) => return,
        };
        let (stream, client) = match accepted {
            Ok(a) => a,
            Err(e) => {
                tracing::warn!("registry: accepting: {e}");
                tokio::time::sleep(Duration::from_millis(100)).await;
                continue;
            }
        };
        let acceptor = acceptor.clone();
        let router = base_router.clone();
        let mut closing = closing.clone();
        tokio::spawn(async move {
            let tls_stream =
                match tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(stream)).await {
                    Ok(Ok(s)) => s,
                    Ok(Err(e)) => {
                        return tracing::debug!(%client, "registry TLS handshake: {e}");
                    }
                    Err(_) => {
                        return tracing::debug!(%client, "registry TLS handshake timed out");
                    }
                };
            let peer_cert = tls_stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|certs| certs.first())
                .map(|c| c.as_ref().to_vec());
            let router = router.layer(Extension(handlers::PeerCert(peer_cert)));
            let service = hyper_util::service::TowerToHyperService::new(router);
            let builder =
                hyper_util::server::conn::auto::Builder::new(hyper_util::rt::TokioExecutor::new());
            let conn = builder.serve_connection(hyper_util::rt::TokioIo::new(tls_stream), service);
            tokio::pin!(conn);
            tokio::select! {
                res = &mut conn => {
                    if let Err(e) = res {
                        tracing::debug!(%client, "registry connection: {e}");
                    }
                }
                _ = async { let _ = closing.wait_for(|c| *c).await; } => {
                    conn.as_mut().graceful_shutdown();
                    let _ = tokio::time::timeout(Duration::from_secs(5), conn).await;
                }
            }
        });
    }
}

/// Syncs a [`legion_image::ClusterRegistryHandle`] with the current canonical
/// registry endpoint and manager mTLS credentials. Cheap when unchanged.
pub(crate) fn refresh_handle(
    handle: &legion_image::ClusterRegistryHandle,
    store: &Store,
    creds: Option<&Credentials>,
    local_address: Option<&str>,
) {
    let Some(address) = canonical_address(store).or_else(|| local_address.map(ToOwned::to_owned))
    else {
        handle.set_endpoint("");
        return;
    };
    handle.set_endpoint(&address);
    if let Some(creds) = creds {
        let (cert_pem, key_pem) = creds.cert_and_key();
        handle.set_tls(&creds.ca_pem(), Some(&cert_pem), Some(&key_pem));
    }
}
