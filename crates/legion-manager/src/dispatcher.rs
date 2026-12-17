//! The dispatcher (DESIGN.md §3.4): agents follow the tasks assigned to
//! their node, the cluster's endpoints and the nodes of the WireGuard mesh,
//! and report back, through any manager.
//!
//! Streams and reads are served from the local replica. Writes go to the
//! leader, which a follower forwards them to, naming the node it acts for.
//! Heartbeats go to the leader too: it alone tracks when each node was last
//! heard from, and marks a node suspect after three silent periods and
//! down after eight. A new leader gives every node eight periods from the
//! moment it took over.
//!
//! A node sees only its own work: it reports on its own tasks, and reads the
//! secrets and configs and claims the volumes its tasks use.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::future::Future;
use std::net::Ipv4Addr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use legion_api::data::DataSpec;
use legion_api::dispatch::{
    Assignment, Assignments, EndpointPort, Endpoints, NamespacedPolicy, NamespacedRoute, Peer,
    Peers, Policies, Routes, ScaleToZeroEndpoint, ServiceEndpoints, VolumeClaim,
};
use legion_api::node::{NodeSpec, NodeState, NodeStatus, Role as NodeRole};
use legion_api::protocol::Protocol;
use legion_api::service::{PortRef, ServiceSpec, ServiceStatus};
use legion_api::task::{DesiredState, TaskSpec, TaskState, TaskStatus};
use legion_api::volume::{Access, MigrationPhase, VolumeSpec, VolumeStatus};
use legion_api::{Kind, Object, ObjectKey};
use legion_pki::{Identity, Role};
use legion_proto::v1::dispatcher_client::DispatcherClient;
use legion_proto::v1::dispatcher_server::Dispatcher;
use legion_proto::v1::{
    AssignmentsRequest, AssignmentsUpdate, ClaimVolumeRequest, ClaimVolumeResponse, DataRequest,
    DataResponse, EndpointsRequest, EndpointsUpdate, HeartbeatRequest, HeartbeatResponse,
    LogSinksRequest, LogSinksUpdate, PeersRequest, PeersUpdate, PoliciesRequest, PoliciesUpdate,
    RegisterRequest, RegisterResponse, RenewRequest, RenewResponse, ReportRequest, ReportResponse,
    RoutesRequest, RoutesUpdate, SessionFrame, SessionOffer, SessionsRequest, WakeServiceRequest,
    WakeServiceResponse,
};
use legion_store::{Command, Event, Outcome, Precondition, Store, WatchError};
use tokio::sync::watch;
use tokio::time::Instant;
use tokio_stream::wrappers::ReceiverStream;
use tonic::transport::Channel;
use tonic::{Request, Response, Status, Streaming};

use crate::api::{ApiService, forwarded};
use crate::raft_net::{MAX_MESSAGE, connect_lazy};

/// How often agents send heartbeats unless configured otherwise.
pub const HEARTBEAT_PERIOD: Duration = Duration::from_secs(2);

/// The worker a manager forwards a request for, and when the worker's
/// certificate was issued (seconds since the epoch): the leader checks it
/// against removals its replica may have and the forwarding manager's not
/// yet.
const FORWARDED_WORKER: &str = "legion-forwarded-worker";
const FORWARDED_ISSUED: &str = "legion-forwarded-issued";
/// With a forwarded heartbeat: the digest of the CA the node's certificate
/// is of, as the manager it reached found it.
const FORWARDED_CA: &str = "legion-forwarded-ca";
/// Heartbeats missed before a node is suspect: its tasks leave the
/// services' endpoints, so other nodes stop sending them connections,
/// long before it is down and they are replaced: 10 s at the 2 s period,
/// past the stalls of a Wi-Fi link.
const SUSPECT_HEARTBEATS: u32 = 5;

/// Attempts at a read-modify-write that keeps losing to other writers.
const ATTEMPTS: usize = 5;

#[derive(Clone)]
pub(crate) struct DispatcherService {
    api: ApiService,
    /// Whether callers present certificates; without TLS (tests) every
    /// caller names its node.
    tls: bool,
    period: Duration,
    /// When the leader last heard from each node.
    seen: Arc<Mutex<HashMap<String, Instant>>>,
    /// Leading, when a majority of managers last confirmed it: the start of
    /// the last check they answered. Heartbeats are answered only while it
    /// is recent (see [`Self::heartbeat`]).
    confirmed: Arc<Mutex<Option<Instant>>>,
    /// Every service's endpoints, once first listed.
    endpoints: watch::Receiver<Option<Endpoints>>,
    /// Every node of the mesh, once first listed.
    peers: watch::Receiver<Option<Peers>>,
    /// Isolation and network policies, once first listed.
    policies: watch::Receiver<Option<Policies>>,
    /// Every route, once first listed.
    routes: watch::Receiver<Option<Routes>>,
    /// Throttle for writing per-node LogSink status to Raft:
    /// `(namespace, sink, node) -> (last_write, last_error)`.
    logsink_written: LogSinkWriteThrottle,
}

type LogSinkWriteThrottle = Arc<Mutex<HashMap<(String, String, String), (Instant, String)>>>;

impl DispatcherService {
    /// Starts following the cluster's endpoints and peers and, while this
    /// manager leads, the nodes' heartbeats. Both stop on `api.closing`.
    pub(crate) fn start(
        api: ApiService,
        tls: bool,
        period: Duration,
    ) -> (DispatcherService, tokio::task::JoinHandle<()>) {
        let (endpoints_tx, endpoints) = watch::channel(None);
        let (peers_tx, peers) = watch::channel(None);
        let (policies_tx, policies) = watch::channel(None);
        let (routes_tx, routes) = watch::channel(None);
        let service = DispatcherService {
            tls,
            period,
            seen: api.seen.clone(),
            confirmed: Arc::default(),
            endpoints,
            peers,
            policies,
            routes,
            logsink_written: Arc::default(),
            api,
        };
        let follow = tokio::spawn(follow_cluster(
            service.api.store.clone(),
            Followed {
                endpoints: endpoints_tx,
                peers: peers_tx,
                policies: policies_tx,
                routes: routes_tx,
            },
            service.api.closing.clone(),
        ));
        let monitor = tokio::spawn(service.clone().monitor());
        let confirm = tokio::spawn(service.clone().confirm());
        let tasks = tokio::spawn(async move {
            let _ = follow.await;
            let _ = monitor.await;
            let _ = confirm.await;
        });
        (service, tasks)
    }

    fn store(&self) -> &Store {
        &self.api.store
    }

    /// The node a request acts for. Workers act for themselves; managers
    /// for the node they name, or themselves.
    /// The caller, refused if it is a worker or manager whose node was removed after
    /// its certificate was issued.
    fn caller<T>(&self, req: &Request<T>) -> Result<Option<Identity>, Status> {
        let caller = crate::tls::caller(req, self.tls)?;
        if let Some(id) = caller
            .as_ref()
            .filter(|id| matches!(id.role, Role::Worker | Role::Manager))
            && let Some(issued) = crate::tls::caller_issued(req, self.tls)?
        {
            crate::removed::check(self.store(), &id.name, issued)?;
        }
        Ok(caller)
    }

    /// For a stream the calling node opens: the node, checked as for any
    /// call, and its removal (see [`Self::removal`]). A follower serves
    /// streams from its own replica, so it first catches up with the leader:
    /// a node removed there, whose removal this replica has yet to apply,
    /// opens nothing here, and a follower cut off from the leader opens
    /// nothing, the agent going to another manager.
    async fn streaming<T>(
        &self,
        req: &Request<T>,
        named: &str,
    ) -> Result<(String, Removal), Status> {
        self.api.consistent().await?;
        Ok((self.node(req, named)?, self.removal(req)?))
    }

    /// Resolves once the calling worker's node is removed, for its streams
    /// to end: never for other callers.
    fn removal<T>(&self, req: &Request<T>) -> Result<Removal, Status> {
        let worker = crate::tls::caller(req, self.tls)?
            .filter(|id| id.role == Role::Worker)
            .map(|id| id.name);
        let issued = crate::tls::caller_issued(req, self.tls)?;
        let store = self.store().clone();
        Ok(Box::pin(async move {
            let (Some(node), Some(issued)) = (worker, issued) else {
                return std::future::pending().await;
            };
            loop {
                tokio::time::sleep(crate::authz::REVOCATION_CHECK).await;
                if let Err(e) = crate::removed::check(&store, &node, issued) {
                    return e;
                }
            }
        }))
    }

    /// The calling worker and when its certificate was issued, for
    /// [`to_leader`].
    fn worker<T>(&self, req: &Request<T>) -> Result<Worker, Status> {
        let id = crate::tls::caller(req, self.tls)?.filter(|id| id.role == Role::Worker);
        Ok(match (id, crate::tls::caller_issued(req, self.tls)?) {
            (Some(id), Some(issued)) => Some((id.name, issued)),
            _ => None,
        })
    }

    /// The digest of the CA the calling node's certificate is of: from a
    /// manager forwarding a node's request, as it says; otherwise of the
    /// caller's own certificate. `None` without TLS.
    fn caller_ca<T>(&self, req: &Request<T>) -> Option<String> {
        let trust = self.api.peer_tls.as_ref()?.ca_pem();
        let from_manager = crate::tls::caller(req, self.tls)
            .ok()
            .flatten()
            .is_some_and(|id| id.role == Role::Manager);
        if from_manager
            && let Some(said) = req
                .metadata()
                .get(FORWARDED_CA)
                .and_then(|v| v.to_str().ok())
        {
            return Some(said.to_owned());
        }
        let certs = req.peer_certs()?;
        let cert = certs.first()?;
        Some(crate::ca::issuer_of(&legion_pki::cert_pem(cert), &trust))
    }

    /// The worker a manager forwarded the request for, as [`to_leader`]
    /// names it: only a manager is taken at its word.
    fn forwarded_worker<T>(&self, req: &Request<T>) -> Result<Worker, Status> {
        let header = |name| req.metadata().get(name).and_then(|v| v.to_str().ok());
        let (Some(name), Some(issued)) = (header(FORWARDED_WORKER), header(FORWARDED_ISSUED))
        else {
            return Ok(None);
        };
        if !crate::tls::caller(req, self.tls)?.is_some_and(|id| id.role == Role::Manager) {
            return Ok(None);
        }
        let secs: u64 = issued
            .parse()
            .map_err(|_| Status::invalid_argument("unreadable forwarded issue time"))?;
        Ok(Some((
            name.to_owned(),
            UNIX_EPOCH + Duration::from_secs(secs),
        )))
    }

    fn node<T>(&self, req: &Request<T>, named: &str) -> Result<String, Status> {
        let caller = self.caller(req)?;
        let node = match caller {
            None if named.is_empty() => {
                return Err(Status::invalid_argument("node is required"));
            }
            None => named.to_owned(),
            Some(id) => match id.role {
                Role::Worker if named.is_empty() || named == id.name => id.name,
                Role::Worker => {
                    return Err(Status::permission_denied(format!(
                        "{id} may not act for node {named}"
                    )));
                }
                Role::Manager if named.is_empty() => id.name,
                Role::Manager => named.to_owned(),
                Role::Admin | Role::User | Role::Workload => {
                    return Err(Status::permission_denied(format!(
                        "{id} may not call the dispatcher"
                    )));
                }
            },
        };
        legion_api::validate_name(&node).map_err(|e| Status::invalid_argument(e.to_string()))?;
        if let Some((worker, issued)) = self.forwarded_worker(req)? {
            if worker != node {
                return Err(Status::permission_denied(format!(
                    "forwarded for {worker}, acting for {node}"
                )));
            }
            crate::removed::check(self.store(), &worker, issued)?;
        }
        Ok(node)
    }

    /// The leader's dispatcher, or `None` if this manager leads.
    fn leader<T>(&self, req: &Request<T>) -> Result<Option<DispatcherClient<Channel>>, Status> {
        Ok(self.api.leader_addr(req)?.map(|addr| {
            DispatcherClient::new(connect_lazy(&addr, self.api.peer_tls.as_ref()))
                .max_decoding_message_size(MAX_MESSAGE)
                .max_encoding_message_size(MAX_MESSAGE)
        }))
    }

    async fn write(&self, object: Object, precondition: Precondition) -> Result<Outcome, Status> {
        self.api
            .write(Command::Put {
                object,
                precondition,
            })
            .await
    }

    fn get(&self, key: &ObjectKey) -> Result<Option<Object>, Status> {
        self.store().get(key).map_err(internal)
    }

    /// The node's tasks in `namespace` that have not ended: those kept for
    /// the record give it no claim on their data or volumes.
    fn tasks_of(&self, node: &str, namespace: &str) -> Result<Vec<Assignment>, Status> {
        Ok(self
            .store()
            .list(Kind::Task, Some(namespace))
            .map_err(internal)?
            .objects
            .iter()
            .filter_map(|o| assignment(self.store(), o, node))
            .filter(|a| !a.status.state.is_terminal())
            .collect())
    }

    /// Whether a route of `namespace` serves HTTPS with Secret `name`: any
    /// node's ingress proxy may need it.
    fn route_certificate(&self, namespace: &str, name: &str) -> Result<bool, Status> {
        Ok(self
            .store()
            .list(Kind::Route, Some(namespace))
            .map_err(internal)?
            .objects
            .iter()
            .filter_map(|o| legion_api::parse::<legion_api::route::RouteSpec>(&o.spec).ok())
            .any(|r| r.tls.is_some_and(|t| t.secret == name)))
    }

    /// Whether `node` may read routes' certificates: it is marked as
    /// serving HTTPS routes, or no node is.
    fn serves_routes(&self, node: &str) -> Result<bool, Status> {
        let nodes = self.store().list(Kind::Node, None).map_err(internal)?;
        let marked = |o: &Object| {
            o.metadata
                .labels
                .get(legion_api::node::LABEL_INGRESS)
                .is_some_and(|v| v == "true")
        };
        Ok(!nodes.objects.iter().any(marked)
            || nodes
                .objects
                .iter()
                .any(|o| o.metadata.name == node && marked(o)))
    }

    /// The managers an agent may turn to: not witnesses, which serve no
    /// clients (they pass a call on to the leader, which one far off may
    /// not reach) and whose machine may be gone: an agent that turned to a
    /// destroyed witness's address failed its task's start on a timeout
    /// (seen 2026-11-27).
    fn managers(&self) -> Vec<String> {
        let witnesses = crate::managers::witnesses(self.store()).unwrap_or_default();
        let m = self.store().raft.metrics().borrow().clone();
        m.membership_config
            .membership()
            .nodes()
            .filter(|(id, _)| !witnesses.contains(id))
            .map(|(_, n)| n.addr.clone())
            .collect()
    }

    async fn register_local(
        &self,
        name: &str,
        role: NodeRole,
        status: NodeStatus,
        issued: Option<SystemTime>,
    ) -> Result<RegisterResponse, Status> {
        let key = ObjectKey::new(Kind::Node, "", name);
        // A node that registers is alive.
        let alive = || {
            self.seen
                .lock()
                .unwrap()
                .insert(name.to_owned(), Instant::now());
        };
        for _ in 0..ATTEMPTS {
            let existing = self.get(&key)?;
            // Its Node deleted since its certificate was checked: the
            // removal, recorded first, is in this replica's store now. Asked
            // on every pass, as a Node may be back by then: made by another
            // registration of the node, checked before the removal and
            // written after it. Still unknown, nothing else has taken it
            // over, and it goes again.
            if let Some(issued) = issued
                && let Err(refused) = crate::removed::check(self.store(), name, issued)
            {
                if let Some(node) = &existing
                    && serde_json::from_value::<NodeStatus>(node.status.clone())
                        .is_ok_and(|s| s.state == NodeState::Unknown)
                {
                    let _ = self
                        .api
                        .write(Command::Delete {
                            key: key.clone(),
                            precondition: Precondition::Version(node.metadata.version),
                        })
                        .await;
                }
                return Err(refused);
            }
            if existing.is_none() {
                // The Node comes before its subnet's reservation, so a
                // reservation without a Node is never one being made and
                // may be reused. Its state is unknown, and it takes no
                // tasks, until the status below.
                let spec = NodeSpec {
                    role,
                    ..NodeSpec::default()
                };
                let spec = serde_json::to_value(spec).map_err(internal)?;
                let mut node = Object::new(Kind::Node, "", name, spec);
                node.status = serde_json::to_value(NodeStatus::default()).map_err(internal)?;
                #[cfg(feature = "test-hooks")]
                crate::hooks::pause("register-create", name).await;
                match self.write(node, Precondition::MustNotExist).await? {
                    Outcome::Written(_) | Outcome::Conflict { .. } => continue,
                    other => return Err(unexpected(other)),
                }
            }
            let Some(mut node) = existing else {
                continue;
            };
            let mut status = status.clone();
            let before = serde_json::from_value::<NodeStatus>(node.status.clone()).ok();
            // The leader's word on a drain is not the agent's to change.
            status.drain = before.as_ref().and_then(|s| s.drain.clone());
            // The host and its pools as last read, until the agent's next
            // read: a restart says nothing new of them.
            if let Some(b) = &before {
                status.host.clone_from(&b.host);
                status.pools.clone_from(&b.pools);
            }
            status.pod_cidr = match before.and_then(|s| s.pod_cidr) {
                Some(cidr) => Some(cidr),
                None => Some(self.reserve_subnet(name).await?.to_string()),
            };
            let registry_address = crate::registry::canonical_address(self.store())
                .or_else(|| self.api.registry.as_ref().map(|r| r.address.clone()))
                .unwrap_or_default();
            let response = RegisterResponse {
                pod_cidr: status.pod_cidr.clone().unwrap_or_default(),
                registry_address,
                ..Default::default()
            };
            let status = serde_json::to_value(&status).map_err(internal)?;
            // The role is the certificate's: a Node made before the role was
            // recorded, or edited since, gets it back.
            let mut spec: NodeSpec = legion_api::parse(&node.spec).map_err(internal)?;
            let spec = if spec.role == role {
                node.spec.clone()
            } else {
                spec.role = role;
                serde_json::to_value(spec).map_err(internal)?
            };
            if node.status == status && node.spec == spec {
                alive();
                return Ok(response);
            }
            node.status = status;
            node.spec = spec;
            let precondition = Precondition::Version(node.metadata.version);
            match self.write(node, precondition).await? {
                Outcome::Written(_) => {
                    alive();
                    return Ok(response);
                }
                Outcome::Conflict { .. } => continue,
                other => return Err(unexpected(other)),
            }
        }
        Err(Status::unavailable(format!("{key} keeps changing")))
    }

    /// Writes what `node`'s host lacks to its status, if it changed.
    /// Writes the host and its pools into `node`'s status when they
    /// changed: a pool losing a device, filling by a percent, finishing a
    /// scrub; a reboot or an upgrade.
    async fn record_host(
        &self,
        node: &str,
        report: legion_api::node::HostReport,
    ) -> Result<(), Status> {
        let key = ObjectKey::new(Kind::Node, "", node);
        for _ in 0..ATTEMPTS {
            let Some(mut object) = self.get(&key)? else {
                return Ok(());
            };
            let mut status: NodeStatus =
                serde_json::from_value(object.status.clone()).map_err(internal)?;
            // An agent that could not read its host says nothing of it.
            let host = report.host.clone().or_else(|| status.host.clone());
            if status.host == host && status.pools == report.pools {
                return Ok(());
            }
            for p in &report.pools {
                let was = status.pools.iter().find(|q| q.name == p.name);
                if was.is_none_or(|q| q.state != p.state) {
                    tracing::info!(%node, pool = %p.name, state = %p.state, "pool");
                }
            }
            status.host = host;
            status.pools = report.pools.clone();
            object.status = serde_json::to_value(&status).map_err(internal)?;
            let precondition = Precondition::Version(object.metadata.version);
            match self.write(object, precondition).await? {
                Outcome::Written(_) => return Ok(()),
                Outcome::Conflict { .. } => continue,
                other => return Err(unexpected(other)),
            }
        }
        Err(Status::unavailable(format!("{key} keeps changing")))
    }

    /// Records per-node `LogSink` delivery stats onto `LogSink.status.nodes`,
    /// throttled per `(ns, name, node)` every 10s unless `last_error` changed.
    async fn record_logsinks(&self, node: &str, reports: &[legion_api::logsink::LogSinkReport]) {
        let now = Instant::now();
        for report in reports {
            let throttle_key = (
                report.namespace.clone(),
                report.name.clone(),
                node.to_owned(),
            );
            let should_write = {
                let guard = self.logsink_written.lock().unwrap();
                match guard.get(&throttle_key) {
                    None => true,
                    Some((at, prev_err)) => {
                        *prev_err != report.status.last_error
                            || now.duration_since(*at) >= Duration::from_secs(10)
                    }
                }
            };
            if !should_write {
                continue;
            }
            let key = ObjectKey::new(Kind::LogSink, &report.namespace, &report.name);
            for _ in 0..ATTEMPTS {
                let Ok(Some(mut object)) = self.get(&key) else {
                    break;
                };
                let mut status: legion_api::logsink::LogSinkStatus = if object.status.is_null() {
                    Default::default()
                } else {
                    serde_json::from_value(object.status.clone()).unwrap_or_default()
                };
                if status.nodes.get(node) == Some(&report.status) {
                    self.logsink_written.lock().unwrap().insert(
                        throttle_key.clone(),
                        (now, report.status.last_error.clone()),
                    );
                    break;
                }
                status.nodes.insert(node.to_owned(), report.status.clone());
                let Ok(val) = serde_json::to_value(&status) else {
                    break;
                };
                object.status = val;
                let precondition = Precondition::Version(object.metadata.version);
                match self.write(object, precondition).await {
                    Ok(Outcome::Written(_)) => {
                        self.logsink_written.lock().unwrap().insert(
                            throttle_key.clone(),
                            (now, report.status.last_error.clone()),
                        );
                        break;
                    }
                    Ok(Outcome::Conflict { .. }) => continue,
                    _ => break,
                }
            }
        }
    }

    async fn record_lacks(
        &self,
        node: &str,
        lacks: Vec<legion_api::node::HostLack>,
    ) -> Result<(), Status> {
        let key = ObjectKey::new(Kind::Node, "", node);
        for _ in 0..ATTEMPTS {
            let Some(mut object) = self.get(&key)? else {
                return Ok(());
            };
            let mut status: NodeStatus =
                serde_json::from_value(object.status.clone()).map_err(internal)?;
            if status.lacks == lacks {
                return Ok(());
            }
            let blocked = |s: &NodeStatus| s.host_blocked(&Default::default()).is_some();
            let (was, is) = (blocked(&status), {
                let mut s = status.clone();
                s.lacks.clone_from(&lacks);
                blocked(&s)
            });
            status.lacks.clone_from(&lacks);
            object.status = serde_json::to_value(&status).map_err(internal)?;
            let precondition = Precondition::Version(object.metadata.version);
            match self.write(object, precondition).await? {
                Outcome::Written(_) => {
                    if was != is {
                        tracing::info!(
                            %node,
                            "the host {}",
                            if is { "lacks what Legion requires: no new tasks" } else { "has what Legion requires again" }
                        );
                    }
                    return Ok(());
                }
                Outcome::Conflict { .. } => continue,
                other => return Err(unexpected(other)),
            }
        }
        Err(Status::unavailable(format!("{key} keeps changing")))
    }

    /// The node's subnet: the one it reserved before, or the lowest free one,
    /// reserved now. Reservations share one object, so two nodes registering
    /// at once conflict there rather than both taking the same subnet (their
    /// Node objects are different keys).
    async fn reserve_subnet(&self, name: &str) -> Result<legion_sys::Ipv4Net, Status> {
        let key = subnets_key();
        for _ in 0..ATTEMPTS {
            let existing = self.get(&key)?;
            let mut held: BTreeMap<String, String> = match &existing {
                Some(o) => serde_json::from_value(o.spec.clone()).map_err(internal)?,
                None => BTreeMap::new(),
            };
            if let Some(cidr) = held.get(name).and_then(|c| c.parse().ok()) {
                return Ok(cidr);
            }
            // Nodes registered before reservations existed hold theirs in
            // their status only.
            let nodes = self.store().list(Kind::Node, None).map_err(internal)?;
            let in_status = nodes.objects.iter().filter_map(|n| {
                serde_json::from_value::<NodeStatus>(n.status.clone())
                    .ok()?
                    .pod_cidr
            });
            let in_status: Vec<String> = in_status.collect();
            let names: BTreeSet<&str> = nodes
                .objects
                .iter()
                .map(|n| n.metadata.name.as_str())
                .collect();
            let (subnet, released) = choose_subnet(&held, &in_status, &names)
                .ok_or_else(|| Status::resource_exhausted("the cluster pod network is full"))?;
            if let Some(gone) = released {
                tracing::info!(node = %name, subnet = %subnet, from = %gone, "reusing a deleted node's subnet");
                held.remove(&gone);
            }
            held.insert(name.to_owned(), subnet.to_string());
            let spec = serde_json::to_value(&held).map_err(internal)?;
            let precondition = existing.map_or(Precondition::MustNotExist, |o| {
                Precondition::Version(o.metadata.version)
            });
            let object = Object::new(key.kind, &key.namespace, &key.name, spec);
            match self.write(object, precondition).await? {
                Outcome::Written(_) => return Ok(subnet),
                Outcome::Conflict { .. } => continue,
                other => return Err(unexpected(other)),
            }
        }
        Err(Status::unavailable(format!("{key} keeps changing")))
    }

    async fn report_local(
        &self,
        node: &str,
        key: &ObjectKey,
        uid: &str,
        status: serde_json::Value,
    ) -> Result<(), Status> {
        for _ in 0..ATTEMPTS {
            let Some(mut task) = self.get(key)? else {
                return Ok(());
            };
            if task.metadata.uid != uid || task.status == status {
                return Ok(());
            }
            if assignment(self.store(), &task, node).is_none() {
                return Err(Status::permission_denied(format!(
                    "{key} is not assigned to node {node}"
                )));
            }
            task.status = status.clone();
            let version = task.metadata.version;
            match self.write(task, Precondition::Version(version)).await? {
                Outcome::Written(_) => return Ok(()),
                Outcome::Conflict { .. } => continue,
                other => return Err(unexpected(other)),
            }
        }
        Err(Status::unavailable(format!("{key} keeps changing")))
    }

    async fn claim_local(
        &self,
        node: &str,
        namespace: &str,
        name: &str,
        dataset: &str,
        release: bool,
    ) -> Result<VolumeClaim, Status> {
        if release {
            return self.release_local(node, namespace, name).await;
        }
        if !self
            .tasks_of(node, namespace)?
            .iter()
            .any(|a| a.spec.uses_volume(name))
        {
            return Err(Status::permission_denied(format!(
                "no task of node {node} uses volume {namespace}/{name}"
            )));
        }
        let key = ObjectKey::new(Kind::Volume, namespace, name);
        for _ in 0..ATTEMPTS {
            let Some(mut volume) = self.get(&key)? else {
                return Ok(VolumeClaim::Missing);
            };
            let spec: VolumeSpec = serde_json::from_value(volume.spec.clone()).map_err(internal)?;
            let status: VolumeStatus =
                serde_json::from_value(volume.status.clone()).unwrap_or_default();
            // One a node provides is mounted from where it says it is.
            let Some(spec) = spec.resolved(status.export.as_ref()) else {
                let why = status
                    .export
                    .as_ref()
                    .map(|e| e.message.clone())
                    .filter(|m| !m.is_empty())
                    .map_or(String::new(), |m| format!(": {m}"));
                return Err(Status::failed_precondition(format!(
                    "volume {namespace}/{name} is not exported by {} yet{why}",
                    spec.provider().unwrap_or_default()
                )));
            };
            // A node without ZFS names no dataset (empty) or a host directory
            // path (`/...`, under `--no-zfs`). An empty name never binds a
            // local volume; a host directory path binds only volumes that do
            // not require ZFS-only features (snapshots, replicas, backups,
            // block zvols), leaving ZFS-only volumes unbound for the agent to
            // reject cleanly.
            if spec.access() == Access::Shared
                || (spec.access() == Access::Local
                    && (dataset.is_empty() || (dataset.starts_with('/') && spec.requires_zfs())))
            {
                return Ok(VolumeClaim::Claimed(Box::new(spec)));
            }
            if !status.node.is_empty() && status.node != node {
                return Ok(VolumeClaim::Elsewhere(status.node));
            }
            // Its last changes are on their way to another node.
            if let Some(m) = &status.migration
                && m.phase == MigrationPhase::Finishing
            {
                return Ok(VolumeClaim::Elsewhere(m.to.clone()));
            }
            let storage = spec.exclusive_storage();
            if status.node == node && status.dataset == dataset {
                if let Some(storage) = &storage
                    && let Some(other) = self.hold(storage, namespace, name, node).await?
                {
                    return Ok(VolumeClaim::Elsewhere(other));
                }
                return Ok(VolumeClaim::Claimed(Box::new(spec)));
            }
            let before = (status.node.clone(), status.dataset.clone());
            volume.status = serde_json::to_value(VolumeStatus {
                node: node.to_owned(),
                dataset: dataset.to_owned(),
                ..status
            })
            .map_err(internal)?;
            let version = volume.metadata.version;
            match self.write(volume, Precondition::Version(version)).await? {
                Outcome::Written(_) => {
                    // The storage behind it may be another Volume's: held
                    // by that one, this one goes back as it was.
                    if let Some(storage) = &storage
                        && let Some(other) = self.hold(storage, namespace, name, node).await?
                    {
                        self.undo_claim(&key, node, before).await;
                        return Ok(VolumeClaim::Elsewhere(other));
                    }
                    return Ok(VolumeClaim::Claimed(Box::new(spec)));
                }
                Outcome::Conflict { .. } => continue,
                other => return Err(unexpected(other)),
            }
        }
        Err(Status::unavailable(format!("{key} keeps changing")))
    }

    /// Puts back who held `key` before `node`'s claim, which lost its
    /// storage to another Volume: left in place, the claim would go on
    /// holding that storage for a node that never got it.
    async fn undo_claim(&self, key: &ObjectKey, node: &str, before: (String, String)) {
        for _ in 0..ATTEMPTS {
            let Ok(Some(mut volume)) = self.get(key) else {
                return;
            };
            let mut status: VolumeStatus =
                serde_json::from_value(volume.status.clone()).unwrap_or_default();
            if status.node != node {
                return;
            }
            (status.node, status.dataset) = before.clone();
            let Ok(value) = serde_json::to_value(status) else {
                return;
            };
            volume.status = value;
            let version = volume.metadata.version;
            match self.write(volume, Precondition::Version(version)).await {
                Ok(Outcome::Conflict { .. }) => continue,
                Ok(_) => return,
                Err(e) => {
                    tracing::warn!(%key, error = %e, "undoing a claim of storage another Volume holds");
                    return;
                }
            }
        }
        tracing::warn!(%key, "undoing a claim of storage another Volume holds: it keeps changing");
    }

    /// Records `namespace/name`, held by `node`, as what holds `storage`
    /// (a LUN or plugin volume one node at a time uses), unless another
    /// Volume naming it holds it: that one's node then. The record is the
    /// one place claims of the storage meet, so two Volumes naming it,
    /// aliases, are never held at once; an entry stands only while its
    /// Volume still names the storage and is held by its node, so a Volume
    /// deleted, changed or let go of holds nothing. Volumes held before the
    /// record was kept are found and recorded first.
    async fn hold(
        &self,
        storage: &str,
        namespace: &str,
        name: &str,
        node: &str,
    ) -> Result<Option<String>, Status> {
        let key = storage_key();
        let mine = StorageHolder {
            namespace: namespace.to_owned(),
            volume: name.to_owned(),
            node: node.to_owned(),
        };
        for _ in 0..ATTEMPTS {
            let existing = self.get(&key)?;
            let mut held: BTreeMap<String, StorageHolder> = match &existing {
                Some(o) => serde_json::from_value(o.spec.clone()).map_err(internal)?,
                None => BTreeMap::new(),
            };
            let recorded = held.get(storage).cloned();
            let holder = match recorded.clone().filter(|h| self.holds(storage, h)) {
                Some(h) => Some(h),
                None => self.found_holder(storage, namespace, name)?,
            };
            let entry = match holder {
                Some(h) if h.namespace != namespace || h.volume != name => {
                    if recorded.as_ref() == Some(&h) {
                        return Ok(Some(h.node));
                    }
                    h
                }
                _ if recorded.as_ref() == Some(&mine) => return Ok(None),
                _ => mine.clone(),
            };
            let other = (entry != mine).then(|| entry.node.clone());
            held.insert(storage.to_owned(), entry);
            let spec = serde_json::to_value(&held).map_err(internal)?;
            let precondition = existing.map_or(Precondition::MustNotExist, |o| {
                Precondition::Version(o.metadata.version)
            });
            let object = Object::new(key.kind, &key.namespace, &key.name, spec);
            match self.write(object, precondition).await? {
                Outcome::Written(_) => return Ok(other),
                Outcome::Conflict { .. } => continue,
                other => return Err(unexpected(other)),
            }
        }
        Err(Status::unavailable(format!("{key} keeps changing")))
    }

    /// Whether `h` still holds `storage`: its Volume names it and is held
    /// by its node.
    fn holds(&self, storage: &str, h: &StorageHolder) -> bool {
        let key = ObjectKey::new(Kind::Volume, &h.namespace, &h.volume);
        let Ok(Some(volume)) = self.get(&key) else {
            return false;
        };
        let names = serde_json::from_value::<VolumeSpec>(volume.spec)
            .ok()
            .and_then(|s| s.exclusive_storage())
            .is_some_and(|s| s == storage);
        let status: VolumeStatus = serde_json::from_value(volume.status).unwrap_or_default();
        names && !h.node.is_empty() && status.node == h.node
    }

    /// Another Volume naming `storage` that a node holds, though none is
    /// recorded: one held before the record was kept, or one whose claim
    /// is under way.
    fn found_holder(
        &self,
        storage: &str,
        namespace: &str,
        name: &str,
    ) -> Result<Option<StorageHolder>, Status> {
        let volumes = self.store().list(Kind::Volume, None).map_err(internal)?;
        Ok(volumes.objects.into_iter().find_map(|v| {
            if v.metadata.namespace == namespace && v.metadata.name == name {
                return None;
            }
            let spec: VolumeSpec = serde_json::from_value(v.spec).ok()?;
            let status: VolumeStatus = serde_json::from_value(v.status).unwrap_or_default();
            let held =
                spec.exclusive_storage().as_deref() == Some(storage) && !status.node.is_empty();
            held.then_some(StorageHolder {
                namespace: v.metadata.namespace,
                volume: v.metadata.name,
                node: status.node,
            })
        }))
    }

    /// Forgets that `namespace/name` holds `storage`, once let go of; an
    /// entry left behind holds nothing anyway.
    async fn unhold(&self, storage: &str, namespace: &str, name: &str) {
        let key = storage_key();
        for _ in 0..ATTEMPTS {
            let Ok(Some(existing)) = self.get(&key) else {
                return;
            };
            let Ok(mut held) =
                serde_json::from_value::<BTreeMap<String, StorageHolder>>(existing.spec.clone())
            else {
                return;
            };
            if !held
                .get(storage)
                .is_some_and(|h| h.namespace == namespace && h.volume == name)
            {
                return;
            }
            held.remove(storage);
            let Ok(spec) = serde_json::to_value(&held) else {
                return;
            };
            let object = Object::new(key.kind, &key.namespace, &key.name, spec);
            match self
                .write(object, Precondition::Version(existing.metadata.version))
                .await
            {
                Ok(Outcome::Conflict { .. }) => continue,
                Ok(_) => return,
                Err(e) => {
                    tracing::warn!(storage, error = %e, "forgetting a storage holder");
                    return;
                }
            }
        }
    }

    /// Unbinds a volume used one node at a time from `node`, which has let
    /// go of it; one bound elsewhere, or to nothing, is left alone, and its
    /// spec not told: `node` need not have a task using it.
    async fn release_local(
        &self,
        node: &str,
        namespace: &str,
        name: &str,
    ) -> Result<VolumeClaim, Status> {
        let key = ObjectKey::new(Kind::Volume, namespace, name);
        for _ in 0..ATTEMPTS {
            let Some(mut volume) = self.get(&key)? else {
                return Ok(VolumeClaim::Missing);
            };
            let spec: VolumeSpec = serde_json::from_value(volume.spec.clone()).map_err(internal)?;
            let status: VolumeStatus =
                serde_json::from_value(volume.status.clone()).unwrap_or_default();
            if spec.access() != Access::Single || status.node != node {
                return Ok(VolumeClaim::Elsewhere(String::new()));
            }
            // Let go of; where a node provides it stays said.
            volume.status = serde_json::to_value(VolumeStatus {
                export: status.export.clone(),
                ..VolumeStatus::default()
            })
            .map_err(internal)?;
            let version = volume.metadata.version;
            match self.write(volume, Precondition::Version(version)).await? {
                Outcome::Written(_) => {
                    if let Some(storage) = spec.exclusive_storage() {
                        self.unhold(&storage, namespace, name).await;
                    }
                    return Ok(VolumeClaim::Claimed(Box::new(spec)));
                }
                Outcome::Conflict { .. } => continue,
                other => return Err(unexpected(other)),
            }
        }
        Err(Status::unavailable(format!("{key} keeps changing")))
    }

    /// While this manager leads, marks nodes suspect and then down when
    /// they fall silent, and ready again when they are heard from.
    /// While leading, has a majority of managers confirm it each period,
    /// noting when one last did.
    async fn confirm(self) {
        let mut closing = self.api.closing.clone();
        let every = self.period.min(Duration::from_secs(1));
        loop {
            tokio::select! {
                _ = tokio::time::sleep(every) => {}
                _ = closing.wait_for(|c| *c) => return,
            }
            let raft = &self.store().raft;
            if raft.metrics().borrow().current_leader != Some(self.api.id) {
                *self.confirmed.lock().unwrap() = None;
                continue;
            }
            self.confirm_now().await;
        }
    }

    /// Has a majority of managers confirm this one leads, now: true if they
    /// did within the lease.
    async fn confirm_now(&self) -> bool {
        // Handing leadership on: the followers must hear nothing, and a
        // heartbeat goes unanswered for those few seconds.
        if self.store().hushed() {
            return false;
        }
        let began = Instant::now();
        let raft = &self.store().raft;
        let confirmed = matches!(
            tokio::time::timeout(self.lease(), raft.ensure_linearizable()).await,
            Ok(Ok(_))
        );
        if confirmed {
            let mut at = self.confirmed.lock().unwrap();
            *at = Some(at.map_or(began, |at| at.max(began)));
            self.store().note_leader();
        }
        confirmed
    }

    /// Whether a majority of managers confirmed this one leads within the
    /// lease: lately, or now if not lately (a leader just elected).
    async fn confirmed_lately(&self) -> bool {
        let lease = self.lease();
        let lately = self
            .confirmed
            .lock()
            .unwrap()
            .is_some_and(|at| at.elapsed() < lease);
        lately || self.confirm_now().await
    }

    /// How long a majority's confirmation lets this manager answer
    /// heartbeats as the leader: the shortest a majority waits before it
    /// elects another, so an agent's last heartbeat answered comes before
    /// any other leader could start counting its silence.
    fn lease(&self) -> Duration {
        Duration::from_millis(self.store().raft.config().election_timeout_min)
    }

    async fn monitor(self) {
        let mut closing = self.api.closing.clone();
        let grace = self.period * legion_api::node::DOWN_AFTER_HEARTBEATS;
        let suspect = self.period * SUSPECT_HEARTBEATS;
        let tick = self.period.min(Duration::from_secs(1));
        let mut leading_since: Option<Instant> = None;
        let mut stalls = Stalls::new(tick, Instant::now());
        // When this leader last found itself unconfirmed.
        let mut unconfirmed: Option<Instant> = None;
        loop {
            tokio::select! {
                _ = tokio::time::sleep(tick) => {}
                _ = closing.wait_for(|c| *c) => return,
            }
            if let Some(gap) = stalls.tick(Instant::now()) {
                tracing::warn!(
                    "this manager did not run for {gap:?}: nodes' silence is counted from now"
                );
            }
            let m = self.store().raft.metrics().borrow().clone();
            if m.current_leader != Some(self.api.id) {
                leading_since = None;
                self.seen.lock().unwrap().clear();
                continue;
            }
            // Counted only while a majority confirms this leader, within
            // its lease, and from when it last did not: so once a majority
            // of the managers last heard from a leader at some time, no
            // leader counts a node's silence from before that time and a
            // lease. A node's agent cut off asks them (`standing`) and
            // keeps its pods that must not run twice that much longer:
            // with the leader lost, the others have none for 20 to 40 s,
            // as long as it would otherwise wait (seen 2026-12-03).
            let lease = self.lease();
            if !self
                .confirmed
                .lock()
                .unwrap()
                .is_some_and(|at| at.elapsed() < lease)
            {
                unconfirmed = Some(Instant::now());
                continue;
            }
            // Not before this manager last ran again: a node is not
            // silent for the time the leader itself was not listening.
            let since = (*leading_since.get_or_insert_with(Instant::now))
                .max(stalls.resumed)
                .max(unconfirmed.unwrap_or(stalls.resumed));
            let nodes = match self.store().list(Kind::Node, None) {
                Ok(l) => l.objects,
                Err(e) => {
                    tracing::warn!("listing nodes: {e}");
                    continue;
                }
            };
            let now = Instant::now();
            for node in nodes {
                let Ok(mut status) = serde_json::from_value::<NodeStatus>(node.status.clone())
                else {
                    continue;
                };
                let seen = self.seen.lock().unwrap().get(&node.metadata.name).copied();
                let silent = now.duration_since(seen.unwrap_or(since).max(since));
                let Some(state) = heard(status.state, seen.is_some(), silent, suspect, grace)
                else {
                    continue;
                };
                let name = node.metadata.name.clone();
                status.state = state;
                let mut node = node;
                let version = node.metadata.version;
                node.status = match serde_json::to_value(&status) {
                    Ok(s) => s,
                    Err(_) => continue,
                };
                match self.write(node, Precondition::Version(version)).await {
                    Ok(Outcome::Written(_)) => match state {
                        NodeState::Down => tracing::warn!(node = %name, "node down"),
                        NodeState::Suspect => {
                            tracing::warn!(node = %name, "node silent: suspect")
                        }
                        _ => tracing::info!(node = %name, "node up"),
                    },
                    // Changed meanwhile; the next tick looks again.
                    Ok(_) => {}
                    Err(e) => tracing::debug!(node = %name, "marking node {state:?}: {e}"),
                }
            }
        }
    }
}

#[tonic::async_trait]
impl Dispatcher for DispatcherService {
    async fn register(
        &self,
        req: Request<RegisterRequest>,
    ) -> Result<Response<RegisterResponse>, Status> {
        let leader = self.leader(&req)?;
        if leader.is_none() {
            // What is checked below, a removal included, is then current.
            self.api.consistent().await?;
        }
        let node = self.node(&req, &req.get_ref().node)?;
        // A worker a manager forwards for is a worker, whatever its name.
        let forwarded = self.forwarded_worker(&req)?;
        let role = match forwarded {
            Some(_) => NodeRole::Worker,
            None => registering_role(
                crate::tls::caller(&req, self.tls)?,
                &node,
                &req.get_ref().role,
            ),
        };
        let worker = match forwarded {
            Some(w) => Some(w),
            None => self.worker(&req)?,
        };
        // Refused by the manager it talks to as by the leader; answered
        // with what both work with.
        let status: NodeStatus =
            serde_json::from_slice(&req.get_ref().status_json).map_err(invalid)?;
        let mine = self.api.protocol;
        mine.works_with(status.protocol, &format!("node {node}"))
            .map_err(Status::unimplemented)?;
        if let Some(mut leader) = leader {
            let mut inner = req.into_inner();
            inner.node = node;
            inner.role = role.as_str().to_owned();
            let mut answer = leader
                .register(to_leader(inner, &worker)?)
                .await?
                .into_inner();
            let theirs = Protocol::said(answer.protocol, answer.oldest_protocol);
            answer.protocol = theirs.speaks.min(mine.speaks);
            answer.oldest_protocol = theirs.oldest.max(mine.oldest);
            return Ok(Response::new(answer));
        }
        let issued = worker.map(|(_, issued)| issued);
        let mut answer = self.register_local(&node, role, status, issued).await?;
        answer.protocol = mine.speaks;
        answer.oldest_protocol = mine.oldest;
        Ok(Response::new(answer))
    }

    type AssignmentsStream = ReceiverStream<Result<AssignmentsUpdate, Status>>;

    async fn assignments(
        &self,
        req: Request<AssignmentsRequest>,
    ) -> Result<Response<Self::AssignmentsStream>, Status> {
        let (node, removal) = self.streaming(&req, &req.get_ref().node).await?;
        let (tx, rx) = watch::channel(None);
        tokio::spawn(follow_assignments(
            self.store().clone(),
            node,
            tx,
            self.api.closing.clone(),
        ));
        Ok(Response::new(stream(
            &self.api.closing,
            removal,
            rx,
            |set| {
                let list: Vec<&Assignment> = set.values().collect();
                AssignmentsUpdate {
                    assignments_json: serde_json::to_vec(&list).expect("assignments serialize"),
                }
            },
        )))
    }

    type EndpointsStream = ReceiverStream<Result<EndpointsUpdate, Status>>;

    async fn endpoints(
        &self,
        req: Request<EndpointsRequest>,
    ) -> Result<Response<Self::EndpointsStream>, Status> {
        let (_, removal) = self.streaming(&req, &req.get_ref().node).await?;
        let mut rx = self.endpoints.clone();
        // The current set first, if there is one.
        rx.mark_changed();
        Ok(Response::new(stream(
            &self.api.closing,
            removal,
            rx,
            |set| EndpointsUpdate {
                endpoints_json: serde_json::to_vec(set).expect("endpoints serialize"),
            },
        )))
    }

    type PeersStream = ReceiverStream<Result<PeersUpdate, Status>>;

    async fn peers(
        &self,
        req: Request<PeersRequest>,
    ) -> Result<Response<Self::PeersStream>, Status> {
        let (_, removal) = self.streaming(&req, &req.get_ref().node).await?;
        let mut rx = self.peers.clone();
        rx.mark_changed();
        Ok(Response::new(stream(
            &self.api.closing,
            removal,
            rx,
            |set| PeersUpdate {
                peers_json: serde_json::to_vec(set).expect("peers serialize"),
            },
        )))
    }

    type PoliciesStream = ReceiverStream<Result<PoliciesUpdate, Status>>;

    async fn policies(
        &self,
        req: Request<PoliciesRequest>,
    ) -> Result<Response<Self::PoliciesStream>, Status> {
        let (_, removal) = self.streaming(&req, &req.get_ref().node).await?;
        let mut rx = self.policies.clone();
        rx.mark_changed();
        Ok(Response::new(stream(
            &self.api.closing,
            removal,
            rx,
            |set| PoliciesUpdate {
                policies_json: serde_json::to_vec(set).expect("policies serialize"),
            },
        )))
    }

    type RoutesStream = ReceiverStream<Result<RoutesUpdate, Status>>;

    async fn routes(
        &self,
        req: Request<RoutesRequest>,
    ) -> Result<Response<Self::RoutesStream>, Status> {
        let (node, removal) = self.streaming(&req, &req.get_ref().node).await?;
        let speaks = self
            .store()
            .get(&ObjectKey::new(Kind::Node, "", &node))
            .ok()
            .flatten()
            .and_then(|o| serde_json::from_value::<NodeStatus>(o.status).ok())
            .map_or(legion_api::protocol::SPEAKS, |s| {
                Protocol::said(s.protocol.speaks, s.protocol.oldest).speaks
            });
        let mut rx = self.routes.clone();
        rx.mark_changed();
        Ok(Response::new(stream(
            &self.api.closing,
            removal,
            rx,
            move |set| {
                let filtered = filter_routes_for_protocol(set, speaks);
                if filtered.len() < set.len() {
                    tracing::warn!(
                        node = %node,
                        speaks,
                        skipped = set.len() - filtered.len(),
                        "omitting protocol-{} routes for older agent",
                        legion_api::route::ROUTE_CONTROLS_PROTOCOL,
                    );
                }
                RoutesUpdate {
                    routes_json: serde_json::to_vec(&filtered).expect("routes serialize"),
                }
            },
        )))
    }

    async fn report(
        &self,
        req: Request<ReportRequest>,
    ) -> Result<Response<ReportResponse>, Status> {
        let leader = self.leader(&req)?;
        if leader.is_none() {
            self.api.consistent().await?;
        }
        let node = self.node(&req, &req.get_ref().node)?;
        if let Some(mut leader) = leader {
            let worker = self.worker(&req)?;
            let mut inner = req.into_inner();
            inner.node = node;
            return leader.report(to_leader(inner, &worker)?).await;
        }
        let r = req.into_inner();
        let key = ObjectKey::new(Kind::Task, &r.namespace, &r.name);
        key.validate().map_err(invalid)?;
        let status: TaskStatus = serde_json::from_slice(&r.status_json).map_err(invalid)?;
        let status = serde_json::to_value(status).map_err(internal)?;
        self.report_local(&node, &key, &r.uid, status).await?;
        Ok(Response::new(ReportResponse {}))
    }

    async fn claim_volume(
        &self,
        req: Request<ClaimVolumeRequest>,
    ) -> Result<Response<ClaimVolumeResponse>, Status> {
        let leader = self.leader(&req)?;
        if leader.is_none() {
            self.api.consistent().await?;
        }
        let node = self.node(&req, &req.get_ref().node)?;
        if let Some(mut leader) = leader {
            let worker = self.worker(&req)?;
            let mut inner = req.into_inner();
            inner.node = node;
            return leader.claim_volume(to_leader(inner, &worker)?).await;
        }
        let r = req.into_inner();
        let claim = self
            .claim_local(&node, &r.namespace, &r.name, &r.dataset, r.release)
            .await?;
        Ok(Response::new(ClaimVolumeResponse {
            claim_json: serde_json::to_vec(&claim).map_err(internal)?,
        }))
    }

    async fn wake_service(
        &self,
        req: Request<WakeServiceRequest>,
    ) -> Result<Response<WakeServiceResponse>, Status> {
        let node = self.node(&req, &req.get_ref().node)?;
        if let Some(mut leader) = self.leader(&req)? {
            let worker = self.worker(&req)?;
            let WakeServiceRequest {
                namespace, service, ..
            } = req.into_inner();
            let forwarded = to_leader(
                WakeServiceRequest {
                    node,
                    namespace,
                    service,
                },
                &worker,
            )?;
            return leader.wake_service(forwarded).await;
        }
        let WakeServiceRequest {
            namespace, service, ..
        } = req.into_inner();
        let key = ObjectKey::new(Kind::Service, &namespace, &service);
        let eligible = self
            .get(&key)
            .ok()
            .flatten()
            .and_then(|o| legion_api::parse::<ServiceSpec>(&o.spec).ok())
            .is_some_and(|spec| {
                spec.mode == legion_api::service::ServiceMode::Replicated
                    && !spec.stopped
                    && !spec.paused
                    && spec.autoscale.as_ref().is_some_and(|a| a.min == 0)
            });
        if eligible {
            tracing::debug!(%node, %namespace, %service, "waking scale-to-zero service");
            self.api.usage.record_wake(&namespace, &service);
        }
        Ok(Response::new(WakeServiceResponse { accepted: eligible }))
    }

    type LogSinksStream = ReceiverStream<Result<LogSinksUpdate, Status>>;

    async fn log_sinks(
        &self,
        req: Request<LogSinksRequest>,
    ) -> Result<Response<Self::LogSinksStream>, Status> {
        let (node, removal) = self.streaming(&req, &req.get_ref().node).await?;
        let (tx, rx) = watch::channel(None);
        tokio::spawn(follow_log_sinks(
            self.store().clone(),
            node,
            tx,
            self.api.closing.clone(),
        ));
        Ok(Response::new(stream(
            &self.api.closing,
            removal,
            rx,
            |set| LogSinksUpdate {
                sinks_json: serde_json::to_vec(set).expect("logsinks serialize"),
            },
        )))
    }

    async fn standing(
        &self,
        req: Request<legion_proto::v1::StandingRequest>,
    ) -> Result<Response<legion_proto::v1::StandingResponse>, Status> {
        // Any node of the cluster may ask; it learns no more than timing.
        self.worker(&req)?;
        let m = self.store().raft.metrics().borrow().clone();
        let voters = m.membership_config.membership().voter_ids().collect();
        Ok(Response::new(legion_proto::v1::StandingResponse {
            id: self.api.id,
            voters,
            heard_ms_ago: self.store().heard_leader().elapsed().as_millis() as u64,
            lease_ms: self.lease().as_millis() as u64,
        }))
    }

    async fn promote(
        &self,
        req: Request<legion_proto::v1::PromoteRequest>,
    ) -> Result<Response<legion_proto::v1::PromoteResponse>, Status> {
        let forwarded_for = self.forwarded_worker(&req)?;
        let (name, issued) = match self.caller(&req)? {
            Some(id) if id.role == Role::Worker => {
                (id.name, crate::tls::caller_issued(&req, self.tls)?)
            }
            Some(id) if id.role == Role::Manager && forwarded_for.is_some() => {
                let (name, issued) = forwarded_for.clone().expect("checked");
                (name, Some(issued))
            }
            Some(id) => {
                return Err(Status::permission_denied(format!(
                    "{id}: only a worker is promoted"
                )));
            }
            None => {
                return Err(Status::failed_precondition(
                    "this manager serves without TLS",
                ));
            }
        };
        if let Some(mut leader) = self.leader(&req)? {
            let worker = self.worker(&req)?;
            return leader.promote(to_leader(req.into_inner(), &worker)?).await;
        }
        self.api.consistent().await?;
        if let Some(issued) = issued {
            crate::removed::check(self.store(), &name, issued)?;
        }
        let r = crate::roles::promote(&self.api, &name, req.into_inner()).await?;
        Ok(Response::new(r))
    }

    async fn rename_worker(
        &self,
        req: Request<legion_proto::v1::RenameWorkerRequest>,
    ) -> Result<Response<legion_proto::v1::RenameWorkerResponse>, Status> {
        let forwarded_for = self.forwarded_worker(&req)?;
        let (name, issued) = match self.caller(&req)? {
            Some(id) if id.role == Role::Worker => {
                (id.name, crate::tls::caller_issued(&req, self.tls)?)
            }
            Some(id) if id.role == Role::Manager && forwarded_for.is_some() => {
                let (name, issued) = forwarded_for.clone().expect("checked");
                (name, Some(issued))
            }
            Some(id) => {
                return Err(Status::permission_denied(format!(
                    "{id}: only a worker completes a worker rename"
                )));
            }
            None => {
                return Err(Status::failed_precondition(
                    "this manager serves without TLS",
                ));
            }
        };
        if let Some(mut leader) = self.leader(&req)? {
            let worker = self.worker(&req)?;
            return leader
                .rename_worker(to_leader(req.into_inner(), &worker)?)
                .await;
        }
        self.api.consistent().await?;
        if let Some(issued) = issued {
            crate::removed::check(self.store(), &name, issued)?;
        }
        let r = crate::renames::complete(&self.api, &name, Role::Worker, req.into_inner().csr_pem)
            .await?;
        Ok(Response::new(legion_proto::v1::RenameWorkerResponse {
            new_name: r.new_name,
            cert_pem: r.cert_pem,
            ca_pem: r.ca_pem,
        }))
    }

    async fn renew(&self, req: Request<RenewRequest>) -> Result<Response<RenewResponse>, Status> {
        let forwarded_for = self.forwarded_worker(&req)?;
        let id = match self.caller(&req)? {
            Some(id) if id.role == Role::Worker => id,
            Some(id) if id.role == Role::Manager && forwarded_for.is_some() => {
                let (name, _) = forwarded_for.as_ref().expect("checked");
                Identity::new(name, Role::Worker)
            }
            Some(id) => {
                return Err(Status::permission_denied(format!(
                    "{id}: only workers renew here; managers issue their own"
                )));
            }
            None => {
                return Err(Status::failed_precondition(
                    "this manager serves without TLS",
                ));
            }
        };
        // Signed where every removal is known: by the leader, once it has
        // applied what it committed. A follower may not know of one yet,
        // and a certificate it issued then would postdate it.
        if let Some(mut leader) = self.leader(&req)? {
            let worker = self.worker(&req)?;
            return leader.renew(to_leader(req.into_inner(), &worker)?).await;
        }
        self.api.consistent().await?;
        let issued = match &forwarded_for {
            Some((_, issued)) => Some(*issued),
            None => crate::tls::caller_issued(&req, self.tls)?,
        };
        // The removal checked against is the one compared with after
        // signing: read once, so none can come between the two.
        let checked = crate::removed::at(self.store(), &id.name)?;
        if let Some(issued) = issued {
            crate::removed::check_against(checked, &id.name, issued)?;
        }
        #[cfg(feature = "test-hooks")]
        crate::hooks::pause("renew-checked", &id.name).await;
        let cert_pem = self.api.renew(&req.get_ref().csr_pem, &id)?;
        // A removal recorded since the check may predate the new
        // certificate by a second, and not refuse it: not handed out then.
        // One recorded later refuses it.
        self.api.consistent().await?;
        if crate::removed::at(self.store(), &id.name)? != checked {
            return Err(Status::permission_denied(format!(
                "node {} was removed from the cluster, or joined again, while renewing; to come back it joins again",
                id.name
            )));
        }
        tracing::info!(%id, "renewed a worker's certificate");
        Ok(Response::new(RenewResponse { cert_pem }))
    }

    async fn issue_workload_identity(
        &self,
        req: Request<legion_proto::v1::IssueWorkloadIdentityRequest>,
    ) -> Result<Response<legion_proto::v1::IssueWorkloadIdentityResponse>, Status> {
        let leader = self.leader(&req)?;
        if leader.is_none() {
            self.api.consistent().await?;
        }
        let node = self.node(&req, &req.get_ref().node)?;
        if let Some(mut leader) = leader {
            let worker = self.worker(&req)?;
            let mut r = req.into_inner();
            r.node = node;
            return leader.issue_workload_identity(to_leader(r, &worker)?).await;
        }
        let r = req.into_inner();
        let key = ObjectKey::new(Kind::Task, &r.namespace, &r.task);
        key.validate().map_err(invalid)?;
        let Some(obj) = self.get(&key)? else {
            return Err(Status::not_found(format!("task {key} not found")));
        };
        if obj.metadata.uid != r.uid {
            return Err(Status::failed_precondition(format!(
                "task {key} uid mismatch"
            )));
        }
        let spec: TaskSpec = legion_api::parse(&obj.spec).map_err(internal)?;
        let status: TaskStatus = serde_json::from_value(obj.status.clone()).unwrap_or_default();
        if spec.node != node {
            return Err(Status::permission_denied(format!(
                "task {key} is assigned to node {:?}, not {node:?}",
                spec.node
            )));
        }
        if spec.desired_state != legion_api::task::DesiredState::Running
            || status.state.is_terminal()
        {
            return Err(Status::failed_precondition(format!(
                "task {key} is no longer active"
            )));
        }
        let resolved = crate::workload_identity::resolve_for_task(
            self.store(),
            &self.api.trust_domain,
            &obj,
            &spec,
        )?;
        let id = Identity::new(&resolved.rbac_name, Role::Workload);
        let (cert_pem, ca_pem, issuer) = self.api.sign_workload_csr(
            &r.csr_pem,
            &id,
            &resolved.spiffe_id,
            &resolved.dns_names,
            resolved.ttl,
        )?;
        let expires_ms = legion_pki::validity(&cert_pem)
            .map(|(to, _)| crate::console::ms(to))
            .unwrap_or(0);
        let token = if resolved.want_token {
            crate::workload_identity::mint_jwt(&self.api, &resolved, &r.namespace, &r.task, &r.uid)
                .await?
        } else {
            String::new()
        };
        tracing::debug!(
            node = %node,
            task = %key,
            spiffe = %resolved.spiffe_id,
            has_token = !token.is_empty(),
            "issued workload identity"
        );
        Ok(Response::new(
            legion_proto::v1::IssueWorkloadIdentityResponse {
                cert_pem,
                ca_pem,
                spiffe_id: resolved.spiffe_id,
                expires_ms,
                token,
                issuer,
            },
        ))
    }

    async fn data(&self, req: Request<DataRequest>) -> Result<Response<DataResponse>, Status> {
        // Served by the leader once it has applied what it committed: a
        // follower may still hold a task, a route or the worker's Node the
        // leader has already removed, and hand out their Secrets.
        let leader = self.leader(&req)?;
        if leader.is_none() {
            self.api.consistent().await?;
        }
        let node = self.node(&req, &req.get_ref().node)?;
        if let Some(mut leader) = leader {
            let worker = self.worker(&req)?;
            let mut r = req.into_inner();
            r.node = node;
            return leader.data(to_leader(r, &worker)?).await;
        }
        Ok(Response::new(self.data_local(&node, req.get_ref())?))
    }

    type SessionsStream = ReceiverStream<Result<SessionOffer, Status>>;

    async fn heartbeat(
        &self,
        req: Request<HeartbeatRequest>,
    ) -> Result<Response<HeartbeatResponse>, Status> {
        let node = self.node(&req, &req.get_ref().node)?;
        let issuer = self.caller_ca(&req);
        if let Some(mut leader) = self.leader(&req)? {
            let worker = self.worker(&req)?;
            let HeartbeatRequest {
                usage,
                carp,
                telemetry,
                lacks_json,
                host_json,
                members_json,
                ingress_json,
                logsinks_json,
                ..
            } = req.into_inner();
            let mut forwarded = to_leader(
                HeartbeatRequest {
                    node,
                    usage,
                    carp,
                    telemetry,
                    lacks_json,
                    host_json,
                    members_json,
                    ingress_json,
                    logsinks_json,
                },
                &worker,
            )?;
            if let Some(issuer) = issuer.and_then(|i| i.parse().ok()) {
                forwarded.metadata_mut().insert(FORWARDED_CA, issuer);
            }
            return leader.heartbeat(forwarded).await;
        }
        // Answered only as a leader a majority of managers confirmed lately.
        // One cut off from them may not know yet that another leads, which
        // counts the node's silence; answered here, the node's agent would
        // not know it is cut off, and would keep running pods that must not
        // run twice (`onPartition: stop`, docs/PARTITIONS.md).
        if !self.confirmed_lately().await {
            return Err(Status::unavailable(
                "this manager has not heard from a majority of managers lately; retry",
            ));
        }
        let HeartbeatRequest {
            usage: reported,
            carp,
            telemetry,
            lacks_json,
            host_json,
            members_json,
            ingress_json,
            logsinks_json,
            ..
        } = req.into_inner();
        if let Some(json) = host_json {
            match serde_json::from_slice::<legion_api::node::HostReport>(&json) {
                // Sent again with the next read if not written now.
                Ok(report) => {
                    if let Err(e) = self.record_host(&node, report).await {
                        tracing::debug!(%node, "the host and its pools: {e}");
                    }
                }
                Err(e) => tracing::warn!(%node, "the host and its pools, unread: {e}"),
            }
        }
        if let Some(json) = lacks_json {
            match serde_json::from_slice::<Vec<legion_api::node::HostLack>>(&json) {
                // Sent again with the next check if not written now.
                Ok(lacks) => {
                    if let Err(e) = self.record_lacks(&node, lacks).await {
                        tracing::debug!(%node, "what the host lacks: {e}");
                    }
                }
                Err(e) => tracing::warn!(%node, "what the host lacks, unread: {e}"),
            }
        }
        // What a CA rotation waits on: the CA of the node's certificate.
        // Kept, as the CARP states are, before the usage is: taking the
        // usage is what tells those following any of them (`Usage::reports`).
        if let Some(issuer) = issuer {
            self.api
                .ca_seen
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .insert(node.clone(), issuer);
        }
        self.api.balancers.record(
            &node,
            carp.into_iter()
                .filter_map(|c| Some((c.address.parse().ok()?, c.state))),
        );
        if let Some(t) = telemetry {
            let holds_volume = |namespace: &str, volume: &str| {
                let key = ObjectKey::new(Kind::Volume, namespace, volume);
                self.get(&key)
                    .ok()
                    .flatten()
                    .is_some_and(|v| v.status["node"].as_str() == Some(node.as_str()))
            };
            self.api.usage.record_node(
                &node,
                legion_api::dispatch::NodeTelemetry {
                    images_bytes: t.images_bytes,
                    jails_bytes: t.jails_bytes,
                    build_bytes: t.build_bytes,
                    zfs_used_bytes: t.zfs_used_bytes,
                    zfs_avail_bytes: t.zfs_avail_bytes,
                    net_rx_bps: t.net_rx_bps,
                    net_tx_bps: t.net_tx_bps,
                    zfs_read_bps: t.zfs_read_bps,
                    zfs_write_bps: t.zfs_write_bps,
                    zfs_read_iops: t.zfs_read_iops,
                    zfs_write_iops: t.zfs_write_iops,
                    load: [t.load1, t.load5, t.load15],
                    volumes: t
                        .volumes
                        .into_iter()
                        .map(|v| legion_api::dispatch::VolumeTelemetry {
                            namespace: v.namespace,
                            volume: v.volume,
                            used_bytes: v.used_bytes,
                            avail_bytes: v.avail_bytes,
                        })
                        .collect(),
                },
                holds_volume,
            );
        }
        // Believed only of tasks placed on the node.
        let runs_on = |task: &str| {
            let Some((namespace, name)) = task.split_once('/') else {
                return false;
            };
            let key = ObjectKey::new(Kind::Task, namespace, name);
            self.get(&key)
                .ok()
                .flatten()
                .is_some_and(|t| t.spec.get("node").and_then(|n| n.as_str()) == Some(node.as_str()))
        };
        if let Some(json) = members_json {
            match serde_json::from_slice::<Vec<legion_api::replication::MemberReport>>(&json) {
                Ok(reports) => self.api.usage.record_members(&node, reports, runs_on),
                Err(e) => tracing::warn!(%node, "its members' reports, unread: {e}"),
            }
        }
        if let Some(json) = ingress_json {
            match serde_json::from_slice::<Vec<legion_api::dispatch::ServiceIngressMetrics>>(&json)
            {
                Ok(metrics) => self.api.usage.record_ingress(&node, metrics),
                Err(e) => tracing::warn!(%node, "its ingress metrics, unread: {e}"),
            }
        }
        if let Some(json) = logsinks_json {
            match serde_json::from_slice::<Vec<legion_api::logsink::LogSinkReport>>(&json) {
                Ok(reports) => {
                    self.api.usage.record_logsinks(&node, reports.clone());
                    self.record_logsinks(&node, &reports).await;
                }
                Err(e) => tracing::warn!(%node, "its logsink reports, unread: {e}"),
            }
        }
        self.api.usage.record(
            &node,
            reported.into_iter().map(|u| {
                (
                    format!("{}/{}", u.namespace, u.task),
                    legion_api::dispatch::TaskUsage {
                        cpu: u.cpu_percent,
                        memory: u.memory_bytes,
                    },
                )
            }),
            runs_on,
        );
        self.seen
            .lock()
            .unwrap()
            .insert(node.clone(), Instant::now());
        // Only once this manager has taken up the recorded CA: else a node
        // would be sent back to the one being left.
        let (trust_pem, issuer) = match (&self.api.peer_tls, &self.api.issuer) {
            (Some(c), Some(i)) => match i.current() {
                Ok(ca) => (c.ca_pem(), ca.digest()),
                Err(_) => Default::default(),
            },
            _ => Default::default(),
        };
        // A worker asked to become a manager takes it up from here.
        let role = match crate::roles::wanted(self.store(), &node) {
            Ok(Some(legion_pki::Role::Manager)) => "manager".to_owned(),
            _ => String::new(),
        };
        // The scrubs its Node schedules or requests on demand, which its agent starts.
        let node_obj = self
            .get(&ObjectKey::new(Kind::Node, "", &node))
            .ok()
            .flatten();
        let scrub_every_days = node_obj
            .as_ref()
            .and_then(|n| n.spec["scrubEveryDays"].as_u64())
            .unwrap_or(0) as u32;
        let scrub_requests: HashMap<String, i64> = node_obj
            .as_ref()
            .and_then(|n| n.spec["scrubRequests"].as_object())
            .map(|m| {
                m.iter()
                    .filter_map(|(k, v)| Some((k.clone(), v.as_i64()?)))
                    .collect()
            })
            .unwrap_or_default();
        let registry_address = crate::registry::canonical_address(self.store())
            .or_else(|| self.api.registry.as_ref().map(|r| r.address.clone()))
            .unwrap_or_default();
        let rename_to = crate::renames::wanted(self.store(), &node)
            .ok()
            .flatten()
            .unwrap_or_default();
        Ok(Response::new(HeartbeatResponse {
            period_ms: self.period.as_millis() as u32,
            down_after_heartbeats: legion_api::node::DOWN_AFTER_HEARTBEATS,
            managers: self.managers(),
            trust_pem,
            issuer,
            role,
            scrub_every_days,
            registry_address,
            rename_to,
            scrub_requests,
        }))
    }

    async fn sessions(
        &self,
        req: Request<SessionsRequest>,
    ) -> Result<Response<Self::SessionsStream>, Status> {
        use tokio_stream::StreamExt;
        let (node, mut removal) = self.streaming(&req, &req.get_ref().node).await?;
        let mut offers = self.api.sessions.follow(&node);
        // Relayed so the stream ends when the manager shuts down.
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        let mut closing = self.api.closing.clone();
        tokio::spawn(async move {
            let end = loop {
                tokio::select! {
                    offer = offers.next() => match offer {
                        Some(o) => if tx.send(o).await.is_err() {
                            return;
                        },
                        None => return,
                    },
                    _ = tx.closed() => return,
                    e = &mut removal => break e,
                    () = crate::session::shutdown(&mut closing) => {
                        break Status::unavailable("manager shutting down");
                    }
                }
            };
            let _ = tx.send(Err(end)).await;
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }

    type AttachStream = crate::session::Frames;

    async fn attach(
        &self,
        req: Request<Streaming<SessionFrame>>,
    ) -> Result<Response<Self::AttachStream>, Status> {
        use legion_proto::v1::session_frame::Frame;
        use tokio_stream::StreamExt;
        // Caught up first, as every stream is (see `streaming`).
        self.api.consistent().await?;
        // A worker attaches only to its own node's sessions.
        let node = self
            .caller(&req)?
            .filter(|id| id.role == Role::Worker)
            .map(|id| id.name);
        let mut removal = self.removal(&req)?;
        let mut from_agent = req.into_inner();
        let first = tokio::time::timeout(crate::session::ATTACH_TIMEOUT, from_agent.next()).await;
        let id = match first {
            Ok(Some(Ok(SessionFrame {
                frame: Some(Frame::Attach(id)),
            }))) => id,
            _ => {
                return Err(Status::invalid_argument(
                    "an attach starts with the session's id",
                ));
            }
        };
        let mut to_agent = self.api.sessions.attach(node.as_deref(), &id, from_agent)?;
        // Relayed so the session ends when the node is removed, as its other
        // streams do.
        let (tx, rx) = tokio::sync::mpsc::channel(1);
        tokio::spawn(async move {
            let end = loop {
                tokio::select! {
                    frame = to_agent.next() => match frame {
                        Some(f) => if tx.send(f).await.is_err() {
                            return;
                        },
                        None => return,
                    },
                    _ = tx.closed() => return,
                    e = &mut removal => break e,
                }
            };
            let _ = tx.send(Err(end)).await;
        });
        Ok(Response::new(ReceiverStream::new(rx)))
    }
}

/// Resolves, with the refusal, when the caller's node is removed.
type Removal = Pin<Box<dyn Future<Output = Status> + Send>>;

/// A response stream with `item` of each new value of `rx`, once it has
/// one, until its sender is gone, the client goes away, the manager shuts
/// down or the caller's node is removed.
fn stream<S, T>(
    closing: &watch::Receiver<bool>,
    mut removal: Removal,
    mut rx: watch::Receiver<Option<S>>,
    item: impl Fn(&S) -> T + Send + 'static,
) -> ReceiverStream<Result<T, Status>>
where
    S: Send + Sync + 'static,
    T: Send + 'static,
{
    // Every item is a complete set, so a slow client needs only the latest.
    let (tx, out) = tokio::sync::mpsc::channel(1);
    let mut closing = closing.clone();
    tokio::spawn(async move {
        let end = loop {
            tokio::select! {
                changed = rx.changed() => if changed.is_err() {
                    return;
                },
                _ = tx.closed() => return,
                e = &mut removal => break e,
                _ = closing.wait_for(|c| *c) => {
                    break Status::unavailable("manager shutting down");
                }
            }
            let next = rx.borrow_and_update().as_ref().map(&item);
            if let Some(next) = next
                && tx.send(Ok(next)).await.is_err()
            {
                return;
            }
        };
        let _ = tx.send(Err(end)).await;
    });
    ReceiverStream::new(out)
}

/// Keeps `tx` equal to the node's tasks: list, then watch; list again
/// whenever the watch is lost. Ends when every receiver is gone or the
/// manager shuts down.
async fn follow_assignments(
    store: Store,
    node: String,
    tx: watch::Sender<Option<Assignments>>,
    mut closing: watch::Receiver<bool>,
) {
    loop {
        let listing = match store.list(Kind::Task, None) {
            Ok(l) => l,
            Err(e) => {
                tracing::warn!("listing tasks: {e}");
                if pause(&mut closing).await {
                    return;
                }
                continue;
            }
        };
        let mut current: Assignments = listing
            .objects
            .iter()
            .filter_map(|o| assignment(&store, o, &node))
            .map(|a| (a.uid.clone(), a))
            .collect();
        // A fresh listing is always published, even if equal: the first one
        // tells the agent the set is complete.
        tx.send_replace(Some(current.clone()));
        let mut watcher = match store.watch(listing.version, Some(Kind::Task)) {
            Ok(w) => w,
            Err(WatchError::Closed) => return,
            Err(e) => {
                tracing::debug!("watching tasks: {e}; listing again");
                continue;
            }
        };
        loop {
            let event = tokio::select! {
                ev = watcher.next() => ev,
                _ = tx.closed() => return,
                _ = closing.wait_for(|c| *c) => return,
            };
            match event {
                Ok(Event::Put(o)) => {
                    current.retain(|_, a| a.key != o.key());
                    if let Some(a) = assignment(&store, &o, &node) {
                        current.insert(a.uid.clone(), a);
                    }
                }
                Ok(Event::Delete(o)) => current.retain(|_, a| a.key != o.key()),
                Err(WatchError::Closed) => return,
                Ok(Event::Reset(_)) | Err(_) => break,
            }
            tx.send_if_modified(|old| replace(old, Some(&current)));
        }
    }
}

impl DispatcherService {
    /// [`Dispatcher::data`] from this manager's replica.
    fn data_local(&self, node: &str, r: &DataRequest) -> Result<DataResponse, Status> {
        let kind: Kind = r.kind.parse().map_err(invalid)?;
        if !matches!(kind, Kind::Secret | Kind::Config) {
            return Err(Status::invalid_argument("kind is Secret or Config"));
        }
        let wanted = (kind, r.name.clone());
        let used = self
            .tasks_of(node, &r.namespace)?
            .iter()
            .any(|a| a.spec.pod.data_refs().contains(&wanted));
        let route =
            !used && kind == Kind::Secret && self.route_certificate(&r.namespace, &r.name)?;
        if route && !self.serves_routes(node)? {
            return Err(Status::permission_denied(format!(
                "node {node} is not marked to serve HTTPS routes: other nodes are \
                 (`legion node label {node} {}=true`)",
                legion_api::node::LABEL_INGRESS
            )));
        }
        if !used && !route {
            return Err(Status::permission_denied(format!(
                "no task of node {node} uses {} {}/{}",
                kind.as_str().to_lowercase(),
                r.namespace,
                r.name
            )));
        }
        let value = match self.get(&ObjectKey::new(kind, &r.namespace, &r.name))? {
            Some(o) => {
                let spec: DataSpec = serde_json::from_value(o.spec).map_err(internal)?;
                spec.synced_bytes().map_err(internal)?
            }
            None => None,
        };
        // Every node may read a route's certificate, so a route must not
        // hand them any other Secret of its namespace.
        if route && value.as_deref().is_some_and(|v| !certificate_and_key(v)) {
            return Err(Status::permission_denied(format!(
                "secret {}/{} is named by a route but is not a PEM certificate and key",
                r.namespace, r.name
            )));
        }
        Ok(DataResponse { value })
    }
}

/// Keeps `endpoints` equal to the endpoints of every service and `peers` to
/// the nodes of the mesh: lists services, tasks and nodes, then follows
/// changes to them. Ends when the manager shuts down.
/// Where [`follow_cluster`] publishes what it derives from the store.
struct Followed {
    endpoints: watch::Sender<Option<Endpoints>>,
    peers: watch::Sender<Option<Peers>>,
    policies: watch::Sender<Option<Policies>>,
    routes: watch::Sender<Option<Routes>>,
}

/// The kinds [`follow_cluster`] keeps, by key.
const FOLLOWED: [Kind; 6] = [
    Kind::Service,
    Kind::Task,
    Kind::Node,
    Kind::Namespace,
    Kind::NetworkPolicy,
    Kind::Route,
];

async fn follow_cluster(store: Store, out: Followed, mut closing: watch::Receiver<bool>) {
    loop {
        let mut objects: BTreeMap<Kind, BTreeMap<ObjectKey, Object>> = BTreeMap::new();
        let mut since = u64::MAX;
        let mut listed = BTreeMap::new();
        let mut failed = None;
        for kind in FOLLOWED {
            match store.list(kind, None) {
                Ok(l) => {
                    // Changes after the oldest listing, so none is missed;
                    // those a newer listing already holds are skipped below.
                    since = since.min(l.version);
                    listed.insert(kind, l.version);
                    objects.insert(kind, l.objects.into_iter().map(|o| (o.key(), o)).collect());
                }
                Err(e) => failed = Some(e),
            }
        }
        if let Some(e) = failed {
            tracing::warn!("listing what the dispatcher follows: {e}");
            if pause(&mut closing).await {
                return;
            }
            continue;
        }
        let publish = |objects: &BTreeMap<Kind, BTreeMap<ObjectKey, Object>>, kind: Kind| {
            let of = |k: Kind| &objects[&k];
            match kind {
                // Nodes change the endpoints too: a suspect one's tasks
                // leave them.
                Kind::Node => {
                    let endpoints = out.endpoints.send_if_modified(|old| {
                        replace(
                            old,
                            Some(&endpoints(
                                of(Kind::Service),
                                of(Kind::Task),
                                of(Kind::Node),
                            )),
                        )
                    });
                    let peers = out
                        .peers
                        .send_if_modified(|old| replace(old, Some(&peers(of(Kind::Node)))));
                    endpoints || peers
                }
                Kind::Route => out
                    .routes
                    .send_if_modified(|old| replace(old, Some(&routes(of(Kind::Route))))),
                Kind::Namespace | Kind::NetworkPolicy => out.policies.send_if_modified(|old| {
                    replace(
                        old,
                        Some(&policies(of(Kind::Namespace), of(Kind::NetworkPolicy))),
                    )
                }),
                _ => out.endpoints.send_if_modified(|old| {
                    replace(
                        old,
                        Some(&endpoints(
                            of(Kind::Service),
                            of(Kind::Task),
                            of(Kind::Node),
                        )),
                    )
                }),
            }
        };
        for kind in [Kind::Service, Kind::Node, Kind::Namespace, Kind::Route] {
            publish(&objects, kind);
        }
        let mut watcher = match store.watch(since, None) {
            Ok(w) => w,
            Err(WatchError::Closed) => return,
            Err(e) => {
                tracing::debug!("watching what the dispatcher follows: {e}; listing again");
                continue;
            }
        };
        loop {
            let event = tokio::select! {
                ev = watcher.next() => ev,
                _ = closing.wait_for(|c| *c) => return,
            };
            let (o, put) = match event {
                Ok(Event::Put(o)) => (o, true),
                Ok(Event::Delete(o)) => (o, false),
                Err(WatchError::Closed) => return,
                Ok(Event::Reset(_)) | Err(_) => break,
            };
            let kind = o.kind;
            let Some(m) = objects.get_mut(&kind) else {
                continue;
            };
            // Older than its kind's listing, it would undo a newer state.
            if listed.get(&kind).is_some_and(|&v| o.metadata.version <= v) {
                continue;
            }
            if put {
                m.insert(o.key(), o);
            } else {
                m.remove(&o.key());
            }
            publish(&objects, kind);
        }
    }
}

/// Every route, with the challenges the leader is having validated for it
/// (DESIGN.md §5.8). The ACME settings stay behind: proxies do not need
/// them, and those before them refuse a `tls` they do not know. Routes for
/// a host of more than one namespace, left from before admission refused
/// them, are left out: no namespace gets the others' requests or
/// certificate.
fn routes(routes: &BTreeMap<ObjectKey, Object>) -> Routes {
    let parsed: Vec<(&Object, legion_api::route::RouteSpec)> = routes
        .values()
        .filter_map(|r| Some((r, legion_api::parse(&r.spec).ok()?)))
        .collect();
    let contested = legion_api::route::contested(
        parsed
            .iter()
            .map(|(r, spec)| (r.metadata.namespace.as_str(), spec.host.as_str())),
    );
    parsed
        .into_iter()
        .filter(|(_, spec)| !contested.contains(&spec.host))
        .map(|(r, mut spec)| {
            // Challenges only for a route still asking for ACME: one that
            // no longer does may keep an old status a while.
            let acme = spec.tls.as_mut().and_then(|t| t.acme.take()).is_some();
            let status: legion_api::route::RouteStatus =
                serde_json::from_value(r.status.clone()).unwrap_or_default();
            NamespacedRoute {
                namespace: r.metadata.namespace.clone(),
                name: r.metadata.name.clone(),
                spec,
                challenges: status
                    .acme
                    .filter(|_| acme)
                    .map(|a| a.challenges)
                    .unwrap_or_default(),
            }
        })
        .collect()
}

/// Filters routes for an agent speaking protocol `speaks`: agents before
/// protocol 6 (`ROUTE_CONTROLS_PROTOCOL`) reject unknown fields (`backends`,
/// `matches`, `stripPrefix`, `rewritePath`, `headers`, `cors`, `rateLimit`),
/// so those routes are omitted from their stream during rolling upgrades while
/// classic single-service routes continue to work.
fn filter_routes_for_protocol(all: &Routes, speaks: u32) -> Routes {
    if speaks >= legion_api::route::ROUTE_CONTROLS_PROTOCOL {
        return all.clone();
    }
    all.iter()
        .filter(|r| !r.spec.uses_v6_features())
        .cloned()
        .collect()
}

/// Namespaces' isolation, where it is not the default, and every policy.
pub(crate) fn policies(
    namespaces: &BTreeMap<ObjectKey, Object>,
    policies: &BTreeMap<ObjectKey, Object>,
) -> Policies {
    Policies {
        isolation: namespaces
            .values()
            .filter_map(|n| {
                let spec: legion_api::admit::NamespaceSpec = legion_api::parse(&n.spec).ok()?;
                (spec.isolation != Default::default())
                    .then(|| (n.metadata.name.clone(), spec.isolation))
            })
            .collect(),
        policies: policies
            .values()
            .filter_map(|p| {
                Some(NamespacedPolicy {
                    namespace: p.metadata.namespace.clone(),
                    name: p.metadata.name.clone(),
                    spec: legion_api::parse(&p.spec).ok()?,
                })
            })
            .collect(),
    }
}

/// The nodes with a pod subnet and a WireGuard key, down ones included:
/// they keep their place in the mesh until they are removed.
fn peers(nodes: &BTreeMap<ObjectKey, Object>) -> Peers {
    nodes
        .values()
        .filter_map(|n| {
            let status: NodeStatus = serde_json::from_value(n.status.clone()).ok()?;
            let wireguard = status.wireguard?;
            Some(Peer {
                node: n.metadata.name.clone(),
                public_key: wireguard.public_key,
                endpoint: wireguard.endpoint,
                pod_cidr: status.pod_cidr?,
                nat: wireguard.nat,
                relay: wireguard.relay,
            })
        })
        .collect()
}

/// Waits a second; true if the manager shuts down meanwhile.
async fn pause(closing: &mut watch::Receiver<bool>) -> bool {
    tokio::select! {
        _ = tokio::time::sleep(Duration::from_secs(1)) => false,
        _ = closing.wait_for(|c| *c) => true,
    }
}

/// The ready tasks of each service: running, ready, with an address, of
/// the service as it is now (not an earlier one of the same name), and on
/// a node neither suspect, down nor removed.
pub(crate) fn endpoints(
    services: &BTreeMap<ObjectKey, Object>,
    tasks: &BTreeMap<ObjectKey, Object>,
    nodes: &BTreeMap<ObjectKey, Object>,
) -> Endpoints {
    let heard: BTreeSet<&str> = nodes
        .values()
        .filter(|n| {
            !matches!(
                serde_json::from_value::<NodeStatus>(n.status.clone()).map(|s| s.state),
                Ok(NodeState::Suspect | NodeState::Down)
            )
        })
        .map(|n| n.metadata.name.as_str())
        .collect();
    // Nodes that may hold load balancer addresses: ready and active, with
    // what the host requires (pf among it).
    let holders: Vec<&str> = nodes
        .values()
        .filter(|n| {
            let (Ok(status), Ok(spec)) = (
                serde_json::from_value::<NodeStatus>(n.status.clone()),
                legion_api::parse::<legion_api::node::NodeSpec>(&n.spec),
            ) else {
                return false;
            };
            status.state == NodeState::Ready
                && spec.availability == legion_api::node::Availability::Active
                && status.host_blocked(&spec).is_none()
        })
        .map(|n| n.metadata.name.as_str())
        .collect();
    /// Ready and running task addresses, and ready ones by ordinal.
    type Addrs = (Vec<Ipv4Addr>, Vec<Ipv4Addr>, BTreeMap<u32, Ipv4Addr>);
    let mut by_service: BTreeMap<(&str, String), Addrs> = BTreeMap::new();
    // Jobs' running tasks, by namespace and Job: no endpoints, but sources
    // network policy lets in as its namespace's.
    let mut jobs: BTreeMap<(&str, String), (String, Vec<Ipv4Addr>)> = BTreeMap::new();
    for t in tasks.values() {
        let Ok(spec) = legion_api::parse::<TaskSpec>(&t.spec) else {
            continue;
        };
        let status: TaskStatus = serde_json::from_value(t.status.clone()).unwrap_or_default();
        // A starting task with its pod's address is a source too: its init
        // containers (a migration, a database member's `prepare`) reach
        // its namespace's services before its own containers run.
        if !matches!(status.state, TaskState::Starting | TaskState::Running) {
            continue;
        }
        let Some(ip) = status.ip.as_deref().and_then(|s| s.parse().ok()) else {
            continue;
        };
        if spec.job {
            jobs.entry((t.metadata.namespace.as_str(), spec.service_uid))
                .or_insert_with(|| (spec.service, Vec::new()))
                .1
                .push(ip);
            continue;
        }
        let ordinal = spec.ordinal();
        let entry = by_service
            .entry((t.metadata.namespace.as_str(), spec.service_uid))
            .or_default();
        entry.1.push(ip);
        if spec.desired_state == DesiredState::Running
            && status.state == TaskState::Running
            && status.ready
            && heard.contains(spec.node.as_str())
        {
            entry.0.push(ip);
            if let Some(n) = ordinal {
                entry.2.insert(n, ip);
            }
        }
    }
    services
        .values()
        .flat_map(|s| {
            let status: ServiceStatus =
                serde_json::from_value(s.status.clone()).unwrap_or_default();
            let (mut ready, mut alive, ordinals) = by_service
                .remove(&(s.metadata.namespace.as_str(), s.metadata.uid.clone()))
                .unwrap_or_default();
            ready.sort();
            alive.sort();
            let spec = legion_api::parse::<ServiceSpec>(&s.spec).ok();
            let roles = spec
                .as_ref()
                .and_then(|spec| Some((spec.replication.as_ref()?, status.replication.as_ref()?)))
                .map(|(_, st)| database_roles(&s.metadata.name, st, &ordinals));
            if let Some((primary, _)) = &roles {
                ready = primary.clone();
            }
            let load_balancer = spec
                .as_ref()
                .and_then(|spec| spec.endpoint.as_ref()?.load_balancer.as_ref())
                .map(|lb| load_balancer_holders(&s.metadata.uid, lb, &holders));
            let scale_to_zero = spec
                .as_ref()
                .filter(|spec| {
                    spec.mode == legion_api::service::ServiceMode::Replicated
                        && !spec.stopped
                        && !spec.paused
                })
                .and_then(|spec| spec.autoscale.as_ref())
                .filter(|a| a.min == 0)
                .map(|a| ScaleToZeroEndpoint {
                    wake_timeout_ms: a.effective_wake_timeout().as_millis() as u64,
                    max_wake_queue: a.effective_max_wake_queue(),
                });
            let ports: Vec<EndpointPort> = spec
                .and_then(|spec| {
                    let pod = spec.pod;
                    let ports = spec.endpoint?.ports;
                    Some(
                        ports
                            .iter()
                            .filter_map(|p| {
                                let target =
                                    p.target_port.clone().unwrap_or(PortRef::Number(p.port));
                                Some(EndpointPort {
                                    protocol: p.protocol,
                                    port: p.port,
                                    target: pod.resolve_port(&target)?,
                                    published: status
                                        .published_ports
                                        .iter()
                                        .find(|o| o.port == p.port && o.protocol == p.protocol)
                                        .map(|o| o.published_port),
                                })
                            })
                            .collect(),
                    )
                })
                .unwrap_or_default();
            // The replicas' own address, unpublished, where reads go.
            let read = roles
                .zip(
                    status
                        .read_virtual_ip
                        .as_deref()
                        .and_then(|v| v.parse().ok()),
                )
                .map(|((primary, replicas), vip)| ServiceEndpoints {
                    namespace: s.metadata.namespace.clone(),
                    name: format!("{}-read", s.metadata.name),
                    uid: format!("{}r", s.metadata.uid),
                    labels: s.metadata.labels.clone(),
                    vip: Some(vip),
                    ports: ports
                        .iter()
                        .map(|p| EndpointPort {
                            published: None,
                            ..p.clone()
                        })
                        .collect(),
                    ready: if replicas.is_empty() {
                        primary
                    } else {
                        replicas
                    },
                    alive: alive.clone(),
                    ordinals: BTreeMap::new(),
                    job: false,
                    load_balancer: None,
                    scale_to_zero: None,
                });
            std::iter::once(ServiceEndpoints {
                namespace: s.metadata.namespace.clone(),
                name: s.metadata.name.clone(),
                uid: s.metadata.uid.clone(),
                labels: s.metadata.labels.clone(),
                vip: status.virtual_ip.as_deref().and_then(|v| v.parse().ok()),
                ports,
                ready,
                alive,
                ordinals,
                job: false,
                load_balancer,
                scale_to_zero,
            })
            .chain(read)
        })
        .chain(
            jobs.into_iter()
                .map(|((namespace, uid), (name, mut alive))| {
                    alive.sort();
                    ServiceEndpoints {
                        namespace: namespace.to_owned(),
                        name,
                        uid,
                        labels: BTreeMap::new(),
                        vip: None,
                        ports: Vec::new(),
                        ready: Vec::new(),
                        alive,
                        ordinals: BTreeMap::new(),
                        job: true,
                        load_balancer: None,
                        scale_to_zero: None,
                    }
                }),
        )
        .collect()
}

/// A replicated database's ready members as its endpoints take them: the
/// primary Legion names, if it says it is primary and healthy (none during
/// a change of primary, so writes fail fast rather than reach an old one),
/// and the healthy replicas, for reads.
fn database_roles(
    service: &str,
    st: &legion_api::replication::ReplicationStatus,
    ordinals: &BTreeMap<u32, Ipv4Addr>,
) -> (Vec<Ipv4Addr>, Vec<Ipv4Addr>) {
    use legion_api::replication::spi::Role;
    let named = match &st.change {
        Some(c) if c.to.is_none() => None,
        _ => st.primary.as_deref(),
    };
    let says = |member: &str, role: Role| {
        st.members
            .get(member)
            .is_some_and(|m| m.status.role == role && m.status.healthy)
    };
    let mut primary = Vec::new();
    let mut replicas = Vec::new();
    for (n, ip) in ordinals {
        let member = format!("{service}-{n}");
        if named == Some(member.as_str()) {
            if says(&member, Role::Primary) {
                primary.push(*ip);
            }
        } else if says(&member, Role::Replica) {
            replicas.push(*ip);
        }
    }
    (primary, replicas)
}

/// Who holds a service's load balancer address: every node in `nodes`,
/// ranked by a hash of the service and the node (rendezvous hashing), so a
/// node coming or going moves only the addresses it held. The first is the
/// CARP master (the lowest skew); the password is the service's own.
fn load_balancer_holders(
    uid: &str,
    lb: &legion_api::service::LoadBalancerAddress,
    nodes: &[&str],
) -> legion_api::dispatch::LoadBalancerHolders {
    use sha2::Digest;
    let mut ranked: Vec<(Vec<u8>, &str)> = nodes
        .iter()
        .map(|n| (sha2::Sha256::digest(format!("{uid}/{n}")).to_vec(), *n))
        .collect();
    ranked.sort_by(|a, b| b.0.cmp(&a.0));
    let skews = ranked
        .iter()
        .enumerate()
        .map(|(i, (_, n))| ((*n).to_owned(), (i.min(12) * 20) as u8))
        .collect();
    let password = sha2::Sha256::digest(format!("legion-lb/{uid}"))
        .iter()
        .take(8)
        .map(|b| format!("{b:02x}"))
        .collect();
    legion_api::dispatch::LoadBalancerHolders {
        address: lb.address,
        vhid: lb.vhid,
        password,
        skews,
    }
}

fn replace<T: PartialEq + Clone>(old: &mut Option<T>, new: Option<&T>) -> bool {
    if old.as_ref() == new {
        false
    } else {
        *old = new.cloned();
        true
    }
}

/// A calling worker, and when its certificate was issued.
type Worker = Option<(String, SystemTime)>;

/// `inner` for the leader, as [`forwarded`], naming the worker it is for.
fn to_leader<U>(inner: U, worker: &Worker) -> Result<Request<U>, Status> {
    let mut req = forwarded(inner);
    if let Some((name, issued)) = worker {
        let secs = issued
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let name = name
            .parse()
            .map_err(|_| Status::invalid_argument("a node name is not a header value"))?;
        let md = req.metadata_mut();
        md.insert(FORWARDED_WORKER, name);
        md.insert(FORWARDED_ISSUED, secs.into());
    }
    Ok(req)
}

/// Follows resolved `LogSink`s active for `node`, re-resolving whenever
/// `LogSink`, `Secret`, `BackupTarget`, or `Task` objects change.
async fn follow_log_sinks(
    store: Store,
    node: String,
    tx: watch::Sender<Option<legion_api::dispatch::LogSinks>>,
    mut closing: watch::Receiver<bool>,
) {
    loop {
        let since = match store.list(Kind::LogSink, None) {
            Ok(l) => l.version,
            Err(e) => {
                tracing::warn!("listing LogSinks: {e}");
                if pause(&mut closing).await {
                    return;
                }
                continue;
            }
        };
        let mut current = match crate::logsinks::resolve_for_node(&store, &node) {
            Ok(list) => list,
            Err(e) => {
                tracing::warn!("resolving LogSinks for {node}: {e}");
                if pause(&mut closing).await {
                    return;
                }
                continue;
            }
        };
        tx.send_replace(Some(current.clone()));
        let mut watcher = match store.watch(since, None) {
            Ok(w) => w,
            Err(WatchError::Closed) => return,
            Err(e) => {
                tracing::debug!("watching LogSinks: {e}; listing again");
                continue;
            }
        };
        loop {
            let event = tokio::select! {
                ev = watcher.next() => ev,
                _ = tx.closed() => return,
                _ = closing.wait_for(|c| *c) => return,
            };
            let relevant = match event {
                Ok(Event::Put(o)) | Ok(Event::Delete(o)) => matches!(
                    o.kind,
                    Kind::LogSink | Kind::Secret | Kind::BackupTarget | Kind::Task
                ),
                Err(WatchError::Closed) => return,
                Ok(Event::Reset(_)) | Err(_) => break,
            };
            if !relevant {
                continue;
            }
            match crate::logsinks::resolve_for_node(&store, &node) {
                Ok(next) => {
                    current = next;
                    tx.send_if_modified(|old| replace(old, Some(&current)));
                }
                Err(e) => {
                    tracing::warn!("resolving LogSinks for {node}: {e}");
                    break;
                }
            }
        }
    }
}

fn assignment(store: &Store, o: &Object, node: &str) -> Option<Assignment> {
    let spec: TaskSpec = match legion_api::parse(&o.spec) {
        Ok(s) => s,
        Err(e) => {
            tracing::warn!(task = %o.key(), "unreadable task spec: {e}");
            return None;
        }
    };
    if spec.node != node {
        return None;
    }
    let status = if o.status.is_null() {
        TaskStatus::default()
    } else {
        serde_json::from_value(o.status.clone()).unwrap_or_default()
    };
    // A global task names its node before the scheduler places it there
    // (it may lack room, or its namespace quota).
    if status.state == TaskState::Pending {
        return None;
    }
    // Merge owning Service/Job labels with the Task's own labels so
    // protocol-10 agents can match `LogSink.spec.selector`.
    let owner_kind = if spec.job { Kind::Job } else { Kind::Service };
    let mut labels = store
        .get(&ObjectKey::new(
            owner_kind,
            &o.metadata.namespace,
            &spec.service,
        ))
        .ok()
        .flatten()
        .map(|owner| owner.metadata.labels)
        .unwrap_or_default();
    for (k, v) in &o.metadata.labels {
        labels.insert(k.clone(), v.clone());
    }
    Some(Assignment {
        key: o.key(),
        uid: o.metadata.uid.clone(),
        spec,
        status,
        labels,
    })
}

/// The role of `node`, registering through `caller`: its certificate's, or,
/// in a request a manager forwards for another node (or without TLS), the
/// role the request names.
fn registering_role(caller: Option<Identity>, node: &str, named: &str) -> NodeRole {
    let named = || match named {
        "manager" => NodeRole::Manager,
        _ => NodeRole::Worker,
    };
    match caller {
        None => named(),
        Some(id) if id.role == Role::Manager && id.name != node => named(),
        Some(id) if id.role == Role::Manager => NodeRole::Manager,
        Some(_) => NodeRole::Worker,
    }
}

fn invalid(e: impl std::fmt::Display) -> Status {
    Status::invalid_argument(e.to_string())
}

/// Whether `pem` holds a certificate and a private key, as a route's
/// Secret must.
fn certificate_and_key(pem: &[u8]) -> bool {
    use tokio_rustls::rustls::pki_types::pem::PemObject;
    use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer};
    CertificateDer::pem_slice_iter(pem).any(|c| c.is_ok())
        && PrivateKeyDer::from_pem_slice(pem).is_ok()
}

/// A subnet for a node not in `held`: the lowest neither reserved (`held`)
/// nor in a Node's status (`in_status`); else, the network being full,
/// the lowest reserved for a node whose Node is gone (not in `nodes`),
/// with that node's name to release. A deleted node keeps its subnet until
/// then, so one that rejoins soon has it back.
fn choose_subnet(
    held: &BTreeMap<String, String>,
    in_status: &[String],
    nodes: &BTreeSet<&str>,
) -> Option<(legion_sys::Ipv4Net, Option<String>)> {
    let taken = held
        .values()
        .chain(in_status)
        .filter_map(|c| c.parse().ok())
        .collect();
    if let Some(free) = legion_net::free_node_subnet(&taken) {
        return Some((free, None));
    }
    let in_status: BTreeSet<legion_sys::Ipv4Net> =
        in_status.iter().filter_map(|c| c.parse().ok()).collect();
    held.iter()
        .filter(|(name, _)| !nodes.contains(name.as_str()))
        .filter_map(|(name, c)| Some((c.parse::<legion_sys::Ipv4Net>().ok()?, name)))
        .filter(|(c, _)| !in_status.contains(c))
        .min_by_key(|(c, _)| *c)
        .map(|(c, name)| (c, Some(name.clone())))
}

/// Node subnets by node name, in the reserved namespace.
/// Which Volume holds each storage one node at a time uses, by
/// [`VolumeSpec::exclusive_storage`].
fn storage_key() -> ObjectKey {
    ObjectKey::new(
        Kind::Config,
        crate::join::SYSTEM_NAMESPACE,
        "exclusive-storage",
    )
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
struct StorageHolder {
    namespace: String,
    volume: String,
    node: String,
}

fn subnets_key() -> ObjectKey {
    ObjectKey::new(Kind::Config, crate::join::SYSTEM_NAMESPACE, "node-subnets")
}

fn internal(e: impl std::fmt::Display) -> Status {
    Status::internal(e.to_string())
}

fn unexpected(outcome: Outcome) -> Status {
    Status::internal(format!("unexpected outcome {outcome:?}"))
}

/// When a loop that ticks every `tick` last ran again after not running
/// for much longer (its process stopped, its VM paused, its host overrun):
/// what it measured across that time it did not see.
struct Stalls {
    tick: Duration,
    last: Instant,
    resumed: Instant,
}

impl Stalls {
    /// Late by more than this many ticks, it did not run.
    const LATE_TICKS: u32 = 3;

    fn new(tick: Duration, now: Instant) -> Stalls {
        Stalls {
            tick,
            last: now,
            resumed: now,
        }
    }

    /// The loop runs `now`: how long it did not, if it stalled.
    fn tick(&mut self, now: Instant) -> Option<Duration> {
        let gap = now.saturating_duration_since(self.last);
        self.last = now;
        (gap > self.tick * (Self::LATE_TICKS + 1)).then(|| {
            self.resumed = now;
            gap
        })
    }
}

/// The state a node's heartbeats give it, if it changes: `heard` from under
/// this leader, last `silent` ago. A node still registering (its state
/// unknown until its subnet is reserved) keeps it whatever its name was
/// heard from before (an earlier node of that name): Ready, it would take
/// tasks without a subnet.
fn heard(
    state: NodeState,
    heard: bool,
    silent: Duration,
    suspect: Duration,
    grace: Duration,
) -> Option<NodeState> {
    if state == NodeState::Unknown {
        return None;
    }
    let now = match heard {
        _ if silent >= grace => NodeState::Down,
        true if silent >= suspect => NodeState::Suspect,
        true => NodeState::Ready,
        // Not heard from yet under this leader, within grace: after an
        // election, nodes take a moment to find it.
        false => return None,
    };
    (now != state).then_some(now)
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_node_still_registering_is_not_made_ready() {
        use super::{Duration, NodeState, heard};
        let ms = Duration::from_millis;
        let (suspect, grace) = (ms(300), ms(800));
        // Heard from recently, under an earlier node of the name.
        assert_eq!(
            heard(NodeState::Unknown, true, ms(10), suspect, grace),
            None
        );
        assert_eq!(
            heard(NodeState::Unknown, true, ms(900), suspect, grace),
            None
        );
        assert_eq!(
            heard(NodeState::Down, true, ms(10), suspect, grace),
            Some(NodeState::Ready)
        );
        assert_eq!(
            heard(NodeState::Ready, true, ms(400), suspect, grace),
            Some(NodeState::Suspect)
        );
        assert_eq!(
            heard(NodeState::Ready, false, ms(900), suspect, grace),
            Some(NodeState::Down)
        );
        assert_eq!(heard(NodeState::Ready, false, ms(10), suspect, grace), None);
        assert_eq!(heard(NodeState::Ready, true, ms(10), suspect, grace), None);
    }

    /// A leader that did not run for a while (its VM paused, say) counts
    /// nodes' silence from when it ran again: they were not silent, it was
    /// not listening. Late ticks of an ordinary busy loop are no stall.
    #[test]
    fn a_leader_that_did_not_run_counts_silence_from_when_it_ran_again() {
        use super::{Duration, Instant, Stalls};
        let tick = Duration::from_secs(1);
        let t0 = Instant::now();
        let at = |s: u64| t0 + Duration::from_secs(s);
        let mut stalls = Stalls::new(tick, t0);
        assert_eq!(stalls.tick(at(1)), None);
        assert_eq!(stalls.tick(at(3)), None, "a tick or two late");
        assert_eq!(stalls.resumed, t0);
        assert_eq!(stalls.tick(at(17)), Some(Duration::from_secs(14)));
        assert_eq!(stalls.resumed, at(17));
        assert_eq!(stalls.tick(at(18)), None);
        assert_eq!(stalls.resumed, at(17), "kept until the next stall");
    }

    use super::*;

    #[test]
    fn routes_go_out_with_their_challenges_and_without_acme() {
        let mut r = Object::new(
            Kind::Route,
            "shop",
            "www",
            serde_json::json!({
                "host": "shop.example.org",
                "service": "web",
                "tls": {"secret": "cert", "acme": {"email": "ops@example.org"}},
            }),
        );
        r.status = serde_json::json!({"acme": {"challenges": {"tok": "tok.thumb"}, "failures": 2}});
        let plain = Object::new(
            Kind::Route,
            "shop",
            "plain",
            serde_json::json!({"host": "plain.example.org", "service": "web"}),
        );
        let out = routes(
            &[r, plain.clone()]
                .into_iter()
                .map(|o| (o.key(), o))
                .collect(),
        );
        let (plain_out, www) = (&out[0], &out[1]);
        assert_eq!(www.spec.tls.as_ref().unwrap().secret, "cert");
        assert_eq!(www.spec.tls.as_ref().unwrap().acme, None);
        assert_eq!(www.challenges["tok"], "tok.thumb");
        assert!(plain_out.challenges.is_empty());
        // What older agents read: no `acme`, which they would refuse.
        let json = serde_json::to_string(&out).unwrap();
        assert!(!json.contains("acme") && !json.contains("ops@"), "{json}");

        // ACME dropped from the route, its old challenges stay behind.
        let mut dropped = Object::new(
            Kind::Route,
            "shop",
            "www",
            serde_json::json!({
                "host": "shop.example.org",
                "service": "web",
                "tls": {"secret": "cert"},
            }),
        );
        dropped.status = serde_json::json!({"acme": {"challenges": {"tok": "tok.thumb"}}});
        let out = routes(&[(dropped.key(), dropped)].into_iter().collect());
        assert!(out[0].challenges.is_empty(), "{out:?}");

        // A host two namespaces route, from before admission refused that,
        // goes out for neither.
        let theirs = Object::new(
            Kind::Route,
            "evil",
            "www",
            serde_json::json!({"host": "plain.example.org", "service": "web"}),
        );
        let out = routes(&[plain, theirs].into_iter().map(|o| (o.key(), o)).collect());
        assert!(out.is_empty(), "{out:?}");
    }

    #[test]
    fn protocol_6_routes_are_filtered_for_older_agents() {
        let classic = Object::new(
            Kind::Route,
            "shop",
            "classic",
            serde_json::json!({ "host": "classic.example.org", "service": "web" }),
        );
        let weighted = Object::new(
            Kind::Route,
            "shop",
            "canary",
            serde_json::json!({
                "host": "canary.example.org",
                "backends": [
                    { "service": "web-v1", "weight": 90 },
                    { "service": "web-v2", "weight": 10 }
                ],
                "stripPrefix": true
            }),
        );
        let all = routes(
            &[classic, weighted]
                .into_iter()
                .map(|o| (o.key(), o))
                .collect(),
        );
        assert_eq!(all.len(), 2);

        let for_v5 = filter_routes_for_protocol(&all, 5);
        assert_eq!(for_v5.len(), 1);
        assert_eq!(for_v5[0].name, "classic");

        let for_v6 = filter_routes_for_protocol(&all, legion_api::route::ROUTE_CONTROLS_PROTOCOL);
        assert_eq!(for_v6.len(), 2);
    }

    /// A task still starting, its pod's address known, is a source of its
    /// namespace (network policy lets its init containers in) but no
    /// endpoint.
    #[test]
    fn a_starting_task_is_a_source_but_no_endpoint() {
        let task = |name: &str, state: &str, ip: &str| {
            let mut t = Object::new(
                Kind::Task,
                "a",
                name,
                serde_json::json!({
                    "service": "web",
                    "serviceUid": "svc-uid",
                    "serviceGeneration": 1,
                    "node": "n1",
                    "pod": {"containers": [{"name": "c", "image": "x"}]},
                }),
            );
            t.status = serde_json::json!({"state": state, "ip": ip, "ready": true});
            t
        };
        let mut web = Object::new(
            Kind::Service,
            "a",
            "web",
            serde_json::json!({"pod": {"containers": [{"name": "c", "image": "x"}]}}),
        );
        web.metadata.uid = "svc-uid".into();
        let services = [web].into_iter().map(|o| (o.key(), o)).collect();
        let tasks = [
            task("web-1-1", "running", "10.200.0.2"),
            task("web-2-1", "starting", "10.200.0.3"),
            task("web-3-1", "assigned", "10.200.0.4"),
        ]
        .into_iter()
        .map(|o| (o.key(), o))
        .collect();
        let mut n1 = Object::new(Kind::Node, "", "n1", serde_json::json!({}));
        n1.status = serde_json::json!({"state": "ready"});
        let nodes = [n1].into_iter().map(|o| (o.key(), o)).collect();
        let out = endpoints(&services, &tasks, &nodes);
        assert_eq!(
            out[0].alive,
            [Ipv4Addr::new(10, 200, 0, 2), Ipv4Addr::new(10, 200, 0, 3)]
        );
        assert_eq!(out[0].ready, [Ipv4Addr::new(10, 200, 0, 2)]);
    }

    /// A Job's running tasks go out as its namespace's, with no VIP, ports
    /// or labels: network policy lets them in; nothing balances to them.
    #[test]
    fn jobs_tasks_go_out_for_network_policy() {
        let task = |name: &str, owner: &str, uid: &str, job: bool, ip: &str| {
            let mut t = Object::new(
                Kind::Task,
                "a",
                name,
                serde_json::json!({
                    "service": owner,
                    "serviceUid": uid,
                    "serviceGeneration": 1,
                    "job": job,
                    "node": "n1",
                    "pod": {"containers": [{"name": "c", "image": "x"}]},
                }),
            );
            t.status = serde_json::json!({"state": "running", "ip": ip, "ready": true});
            t
        };
        let mut web = Object::new(
            Kind::Service,
            "a",
            "web",
            serde_json::json!({"pod": {"containers": [{"name": "c", "image": "x"}]}}),
        );
        web.metadata.uid = "svc-uid".into();
        let services = [web].into_iter().map(|o| (o.key(), o)).collect();
        let tasks = [
            task("web-1-1", "web", "svc-uid", false, "10.200.0.2"),
            task("batch-1", "batch", "job-uid", true, "10.200.0.9"),
            task("batch-2", "batch", "job-uid", true, "10.200.0.8"),
        ]
        .into_iter()
        .map(|o| (o.key(), o))
        .collect();
        let out = endpoints(&services, &tasks, &BTreeMap::new());
        assert_eq!(out.len(), 2, "{out:?}");
        assert!(!out[0].job);
        assert_eq!(out[0].alive, [Ipv4Addr::new(10, 200, 0, 2)]);
        let job = &out[1];
        assert!(job.job);
        assert_eq!((job.namespace.as_str(), job.name.as_str()), ("a", "batch"));
        assert_eq!(
            job.alive,
            [Ipv4Addr::new(10, 200, 0, 8), Ipv4Addr::new(10, 200, 0, 9)]
        );
        assert!(job.vip.is_none() && job.ports.is_empty() && job.ready.is_empty());
    }

    /// A replicated database's address goes to the primary Legion names,
    /// once it says it is primary and healthy, and to none while another is
    /// being promoted; `<service>-read` to its healthy replicas.
    #[test]
    fn a_replicated_databases_writes_go_to_its_primary_and_reads_to_its_replicas() {
        let task = |n: u32, ip: &str| {
            let mut t = Object::new(
                Kind::Task,
                "a",
                &format!("pg-{n}-1"),
                serde_json::json!({
                    "service": "pg",
                    "serviceUid": "svc-uid",
                    "serviceGeneration": 1,
                    "slot": n,
                    "stateful": true,
                    "node": "n1",
                    "pod": {"containers": [{"name": "c", "image": "x"}]},
                }),
            );
            t.status = serde_json::json!({"state": "running", "ip": ip, "ready": true});
            t
        };
        let member = |role: &str, healthy: bool| serde_json::json!({"task": "t", "at": 1, "role": role, "healthy": healthy});
        let service = |change: serde_json::Value| {
            let mut pg = Object::new(
                Kind::Service,
                "a",
                "pg",
                serde_json::json!({
                    "mode": "stateful",
                    "replicas": 3,
                    "replication": {"plugin": "postgres", "read": true},
                    "endpoint": {"ports": [{"port": 5432}]},
                    "pod": {"containers": [{"name": "c", "image": "x"}]},
                }),
            );
            pg.metadata.uid = "svc-uid".into();
            pg.status = serde_json::json!({
                "observedGeneration": 1, "desired": 3, "running": 3, "ready": 3,
                "virtualIp": "10.201.0.1",
                "readVirtualIp": "10.201.0.2",
                "replication": {
                    "epoch": 2, "primary": "pg-1", "phase": "healthy",
                    "members": {
                        "pg-0": member("replica", true),
                        "pg-1": member("primary", true),
                        "pg-2": member("replica", false),
                    },
                    "change": change,
                }
            });
            [pg].into_iter()
                .map(|o| (o.key(), o))
                .collect::<BTreeMap<_, _>>()
        };
        let tasks = [
            task(0, "10.200.0.10"),
            task(1, "10.200.0.11"),
            task(2, "10.200.0.12"),
        ]
        .into_iter()
        .map(|o| (o.key(), o))
        .collect();
        let ip = |last: u8| Ipv4Addr::new(10, 200, 0, last);
        let mut n1 = Object::new(Kind::Node, "", "n1", serde_json::json!({}));
        n1.status = serde_json::json!({"state": "ready"});
        let nodes = [n1].into_iter().map(|o| (o.key(), o)).collect();
        let out = endpoints(&service(serde_json::Value::Null), &tasks, &nodes);
        assert_eq!(out.len(), 2, "{out:?}");
        assert_eq!(out[0].name, "pg");
        assert_eq!(out[0].ready, [ip(11)], "writes: the primary alone");
        assert_eq!(out[0].alive.len(), 3);
        assert_eq!(out[0].ordinals.len(), 3, "each member keeps its own name");
        let read = &out[1];
        assert_eq!(
            (read.name.as_str(), read.uid.as_str()),
            ("pg-read", "svc-uidr")
        );
        assert_eq!(read.vip, Some(Ipv4Addr::new(10, 201, 0, 2)));
        assert_eq!(read.ready, [ip(10)], "reads: the healthy replicas");
        assert!(read.ports.iter().all(|p| p.published.is_none()));

        // Fencing the old primary before another is named: no writes.
        let change = serde_json::json!({
            "kind": "failover", "from": "pg-1", "reason": "lost", "started": 1
        });
        let out = endpoints(&service(change), &tasks, &nodes);
        assert!(out[0].ready.is_empty(), "{out:?}");
    }

    fn subnet(n: u32) -> String {
        legion_net::node_subnet(n).unwrap().to_string()
    }

    #[test]
    fn a_deleted_nodes_subnet_is_reused_only_once_the_network_is_full() {
        let mut held: BTreeMap<String, String> = [("n0", 0), ("gone", 1), ("n2", 2)]
            .into_iter()
            .map(|(name, n)| (name.to_owned(), subnet(n)))
            .collect();
        let nodes: BTreeSet<&str> = ["n0", "n2", "new"].into();
        // Room left: the lowest free subnet, the deleted node's kept.
        let (free, released) = choose_subnet(&held, &[], &nodes).unwrap();
        assert_eq!((free.to_string(), released), (subnet(3), None));

        // Full: the deleted node's subnet, and its name to release.
        let count = (0..).map_while(legion_net::node_subnet).count() as u32;
        for n in 3..count {
            held.insert(format!("n{n}"), subnet(n));
        }
        let mut nodes: BTreeSet<&str> = held.keys().map(String::as_str).collect();
        nodes.remove("gone");
        let (reused, released) = choose_subnet(&held, &[], &nodes).unwrap();
        assert_eq!(
            (reused.to_string(), released.as_deref()),
            (subnet(1), Some("gone"))
        );

        // Not one a node still holds in its status, from before
        // reservations, and nothing when no node is gone.
        assert_eq!(choose_subnet(&held, &[subnet(1)], &nodes), None);
        nodes.insert("gone");
        assert_eq!(choose_subnet(&held, &[], &nodes), None);
    }
}
