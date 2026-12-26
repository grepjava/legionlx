//! The agent's view of the manager: register the node, follow the tasks
//! assigned to it and the cluster's endpoints and peers, report their
//! status.
//!
//! The agent is written against [`Control`]; [`GrpcControl`] implements it
//! over the managers' dispatcher.

use std::future::Future;
use std::sync::{Arc, Mutex};
use std::time::Duration;

pub use legion_api::dispatch::{
    Assignment, Assignments, EndpointPort, Endpoints, LogSinks, Peer, Peers, Policies, Routes,
    ServiceEndpoints, VolumeClaim,
};
use legion_api::dispatch::{NodeTelemetry, ServiceIngressMetrics, TaskUsage};
use legion_api::node::NodeStatus;
use legion_api::task::TaskStatus;
use legion_api::{Kind, ObjectKey};
use legion_proto::tls::Credentials;
use legion_proto::v1::dispatcher_client::DispatcherClient;
use legion_proto::v1::{
    AssignmentsRequest, ClaimVolumeRequest, DataRequest, EndpointsRequest, HeartbeatRequest,
    IssueWorkloadIdentityRequest, LogSinksRequest, PeersRequest, PoliciesRequest, RegisterRequest,
    RenewRequest, ReportRequest, RoutesRequest, SessionFrame, SessionOffer, SessionsRequest,
    WakeServiceRequest,
};
use legion_sys::Ipv4Net;
use tokio::sync::{mpsc, watch};
use tonic::transport::{Channel, Endpoint};

#[derive(Debug, thiserror::Error)]
pub enum ControlError {
    /// The manager cannot take writes right now (no cluster yet, no leader);
    /// retry later.
    #[error("manager unavailable: {0}")]
    Unavailable(String),
    /// The manager and this node's builds do not work together
    /// (`legion_api::protocol`), or the manager lacks a call this node
    /// makes: one of them is to be upgraded.
    #[error("{0}")]
    Incompatible(String),
    #[error("{0}")]
    Other(String),
}

/// A short-lived workload identity certificate (and optional OIDC JWT)
/// issued by a manager for a running task (DESIGN.md §6.11).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IssuedWorkloadIdentity {
    pub cert_pem: String,
    pub ca_pem: String,
    pub spiffe_id: String,
    pub expires_ms: i64,
    pub token: String,
    pub issuer: String,
}

/// What the manager gives a node when it registers.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Registration {
    /// The node's pod subnet.
    pub pod_cidr: Ipv4Net,
    /// What the manager speaks and works with.
    pub manager: legion_api::protocol::Protocol,
}

pub trait Control: Send + Sync + 'static {
    /// Creates the node's `Node` object, or updates its status, keeping the
    /// spec and labels operators set and the pod subnet assigned on first
    /// registration.
    fn register(
        &self,
        name: &str,
        status: &NodeStatus,
    ) -> impl Future<Output = Result<Registration, ControlError>> + Send;

    /// The tasks assigned to `node`, kept current. The receiver's initial
    /// value is empty and not yet marked changed; the first change is the
    /// first complete set, which may be empty too.
    fn assignments(&self, node: &str) -> watch::Receiver<Assignments>;

    /// Every service's endpoints, kept current. As with
    /// [`Self::assignments`], the initial value is empty and not marked
    /// changed; the first change is the first complete set.
    fn endpoints(&self) -> watch::Receiver<Endpoints>;

    /// Every node of the WireGuard mesh, this one included, kept current;
    /// empty until first known.
    fn peers(&self) -> watch::Receiver<Peers>;

    /// Namespaces' isolation and every network policy, kept current; `None`
    /// until first known.
    fn policies(&self) -> watch::Receiver<Option<Policies>>;

    /// Every route, for the ingress proxy, kept current; empty until
    /// first known.
    fn routes(&self) -> watch::Receiver<Routes>;

    /// Resolved `LogSink`s active for this node (DESIGN.md §6.15, protocol 10);
    /// empty until first known or when talking to an older manager.
    fn log_sinks(&self) -> watch::Receiver<LogSinks> {
        let (_tx, rx) = watch::channel(LogSinks::new());
        rx
    }

    /// Writes a task's status. A task that is gone, or was replaced by one
    /// with another uid, is ignored.
    fn report(
        &self,
        key: &ObjectKey,
        uid: &str,
        status: &TaskStatus,
    ) -> impl Future<Output = Result<(), ControlError>> + Send;

    /// Binds a `Volume` to `node`, recording its dataset there, unless
    /// another node holds it.
    fn claim_volume(
        &self,
        namespace: &str,
        name: &str,
        node: &str,
        dataset: &str,
    ) -> impl Future<Output = Result<VolumeClaim, ControlError>> + Send;

    /// Lets go of a volume used one node at a time, which the node has
    /// unmounted and detached; the next node may then use it.
    fn release_volume(
        &self,
        namespace: &str,
        name: &str,
        node: &str,
    ) -> impl Future<Output = Result<(), ControlError>> + Send;

    /// The value of a `Secret` or `Config`; `None` if it does not exist.
    fn data(
        &self,
        namespace: &str,
        kind: Kind,
        name: &str,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, ControlError>> + Send;

    /// Tells the managers `node` is alive, with what its tasks use when
    /// read since the last heartbeat (by `namespace/task`) and the CARP
    /// state of each load balancer address it took up; returns how long to
    /// wait before the next heartbeat. `lacks`, when the host was checked
    /// since the last one: what `legion doctor` finds it lacks; `host`,
    /// when read since: the host and its pools. `members`: what the node's
    /// members of replicated databases last said.
    #[allow(clippy::too_many_arguments)]
    fn heartbeat(
        &self,
        node: &str,
        usage: Vec<(String, TaskUsage)>,
        carp: Vec<(std::net::Ipv4Addr, String)>,
        telemetry: Option<NodeTelemetry>,
        lacks: Option<Vec<legion_api::node::HostLack>>,
        host: Option<legion_api::node::HostReport>,
        members: Vec<legion_api::replication::MemberReport>,
        ingress: Option<Vec<ServiceIngressMetrics>>,
        logsinks: Option<Vec<legion_api::logsink::LogSinkReport>>,
    ) -> impl Future<Output = Result<Duration, ControlError>> + Send;

    /// Days between scrubs of the node's pools, as the last heartbeat's
    /// answer gave them; none unless the Node schedules them.
    fn scrub_every_days(&self) -> Option<u32> {
        None
    }

    /// One-shot scrub requests (`pool -> requested_ms`, `""` for every healthy
    /// pool), as the last heartbeat's answer gave them.
    fn scrub_requests(&self) -> std::collections::BTreeMap<String, i64> {
        std::collections::BTreeMap::new()
    }

    /// Heartbeat periods the leader lets a node be silent before it marks
    /// it down, as the last heartbeat's answer said.
    fn down_after_heartbeats(&self) -> u32 {
        legion_api::node::DOWN_AFTER_HEARTBEATS
    }

    /// Sessions users open with the node's tasks, as any manager offers
    /// them.
    fn sessions(&self, node: &str) -> mpsc::Receiver<Offer>;

    /// What each manager reachable says of the cluster's leadership
    /// ([`counted_from`]); none from managers before it.
    fn standing(&self) -> impl Future<Output = Vec<Standing>> + Send {
        std::future::ready(Vec::new())
    }

    /// Requests a short-lived workload identity certificate (and optional OIDC
    /// JWT) for a task assigned to this node (DESIGN.md §6.11).
    fn issue_workload_identity(
        &self,
        _namespace: &str,
        _task: &str,
        _uid: &str,
        _csr_pem: String,
    ) -> impl Future<Output = Result<IssuedWorkloadIdentity, ControlError>> + Send {
        std::future::ready(Err(ControlError::Incompatible(
            "this manager does not issue workload identities".into(),
        )))
    }

    /// The cluster's CA advice stream, so pods with workload identities rotate
    /// promptly on cluster CA rotation.
    fn cluster_ca_advice(&self) -> Option<watch::Receiver<Option<CaAdvice>>> {
        None
    }

    /// A manager `host:port` reachable from pods on this node, injected as
    /// `LEGION_SERVER` when workload identity is enabled.
    fn api_server(&self) -> Option<String> {
        None
    }

    /// Signals the leader to wake a scaled-to-zero Service immediately
    /// (DESIGN.md §6.13). Returns `Ok(true)` if the Service is waking or
    /// already running, `Ok(false)` if it cannot be woken.
    fn wake_service(
        &self,
        _node: &str,
        _namespace: &str,
        _service: &str,
    ) -> impl Future<Output = Result<bool, ControlError>> + Send {
        std::future::ready(Ok(false))
    }
}

/// A manager's word on the cluster's leadership (`Dispatcher.Standing`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Standing {
    /// Its Raft id, and the voters it knows.
    pub id: u64,
    pub voters: Vec<u64>,
    /// When it last heard from a leader, at the latest: when its answer
    /// came, less how long ago it said.
    pub heard: tokio::time::Instant,
    /// How long a leader counts nodes' silence after a majority last
    /// confirmed it.
    pub lease: Duration,
    /// When it was asked.
    pub asked: tokio::time::Instant,
}

/// Room for a leader's loop to have run past its lease, and found itself
/// unconfirmed.
pub const STANDING_MARGIN: Duration = Duration::from_secs(5);

/// How far before the managers were asked a leader may count from: its
/// loop's tick (1 s), with room.
pub const STANDING_SLACK: Duration = Duration::from_secs(2);

/// From the managers' answers, the earliest time any leader may count this
/// node's silence from, as an answered heartbeat would say: when a majority
/// of the voters answered, none of them having heard from a leader for a
/// lease and [`STANDING_MARGIN`] before they were asked.
///
/// A leader counts silence only while a majority confirmed it within its
/// lease, and anew from each tick it finds itself unconfirmed. A majority
/// that heard from no leader until it answered means no leader was
/// confirmed by then (any majority confirming one shares a manager with
/// it), and every leader had lost its confirmation (a lease after their
/// last word, and the margin for its loop): so each was still unconfirmed
/// up to a tick before they answered, and counts from no earlier than
/// that. With the leader lost, the cluster has none for 20 to 40 s; an
/// agent counting only from its last answered heartbeat stopped its pods
/// that must not run twice as one was being elected (seen 2026-12-03).
/// Cut off from a majority, it learns nothing, and stops them as before.
pub fn counted_from(answers: &[Standing]) -> Option<tokio::time::Instant> {
    let set = |v: &[u64]| -> Vec<u64> {
        let mut v = v.to_vec();
        v.sort_unstable();
        v.dedup();
        v
    };
    let voters = set(&answers.first()?.voters);
    if voters.is_empty() || answers.iter().any(|a| set(&a.voters) != voters) {
        return None;
    }
    let mine: Vec<&Standing> = answers.iter().filter(|a| voters.contains(&a.id)).collect();
    let ids = set(&mine.iter().map(|a| a.id).collect::<Vec<_>>());
    if ids.len() * 2 <= voters.len() {
        return None;
    }
    let heard = mine.iter().map(|a| a.heard).max()?;
    let lease = answers.iter().map(|a| a.lease).max()?;
    let asked = mine.iter().map(|a| a.asked).min()?;
    (asked >= heard + lease + STANDING_MARGIN).then(|| asked - STANDING_SLACK)
}

/// A session a manager offers the agent.
pub struct Offer {
    pub offer: SessionOffer,
    manager: DispatcherClient<Channel>,
}

impl Offer {
    /// Opens the session's stream with the manager that offered it.
    /// `frames` start with the session's id (`attach`).
    pub async fn attach(
        &self,
        frames: mpsc::Receiver<SessionFrame>,
    ) -> Result<tonic::Streaming<SessionFrame>, ControlError> {
        let mut manager = self.manager.clone();
        match tokio::time::timeout(
            CALL_TIMEOUT,
            manager.attach(tokio_stream::wrappers::ReceiverStream::new(frames)),
        )
        .await
        {
            Ok(Ok(resp)) => Ok(resp.into_inner()),
            Ok(Err(status)) => Err(error(status)),
            Err(_) => Err(ControlError::Unavailable(
                "the manager did not answer".into(),
            )),
        }
    }
}

/// How often the agent looks for managers to follow sessions from.
const SESSION_MANAGERS: Duration = Duration::from_secs(5);

/// How long a call to a manager may take before the agent tries another.
const CALL_TIMEOUT: Duration = Duration::from_secs(10);

/// How often an agent away from its home manager tries it again.
const HOME_RETRY: Duration = Duration::from_secs(30);

/// How long that try may take: a home manager still down delays the
/// heartbeat by this, once every [`HOME_RETRY`], never fails it.
const HOME_PROBE: Duration = Duration::from_secs(3);

/// Whether a heartbeat should go to the home manager first: the agent is
/// away from it, the cluster still lists it, and it was last tried
/// [`HOME_RETRY`] ago or never. Without this an agent that failed over
/// once (its own manager restarting) stayed on the other manager for
/// good, so a manager node's own agent reached the cluster through
/// another host: seen 2026-11-29, the leader's node judged down whenever
/// that host's Wi-Fi stalled, and its pods that must not run twice
/// stopped.
fn home_due(
    managers: &[String],
    at: usize,
    home: &str,
    tried: Option<std::time::Instant>,
    now: std::time::Instant,
) -> bool {
    managers.get(at).is_some_and(|m| m != home)
        && managers.iter().any(|m| m == home)
        && tried.is_none_or(|t| now.duration_since(t) >= HOME_RETRY)
}

/// Largest dispatcher message, matching the managers' limit.
const MAX_MESSAGE: usize = 64 * 1024 * 1024;

/// [`Control`] over the managers' dispatcher. Calls go to one manager at a
/// time; when it fails, the next one in the list takes over. Heartbeat
/// responses keep the list current.
#[derive(Clone)]
pub struct GrpcControl {
    node: String,
    tls: Option<Arc<Credentials>>,
    conn: Arc<Mutex<Conn>>,
    /// The cluster's CAs as the last heartbeat gave them.
    ca: Arc<watch::Sender<Option<CaAdvice>>>,
    /// The role the last heartbeat asked this node to take ("manager"),
    /// empty when none.
    role: Arc<watch::Sender<String>>,
    /// The new node name the last heartbeat asked this node to take, empty when none.
    rename_to: Arc<watch::Sender<String>>,
    /// Canonical built-in cluster registry `host:port`, empty when disabled.
    registry: Arc<watch::Sender<String>>,
    /// Days between scrubs, as the last heartbeat's answer gave them; 0
    /// for none.
    scrub_days: Arc<std::sync::atomic::AtomicU32>,
    /// One-shot scrub requests (`pool -> requested_ms`) from the last
    /// heartbeat's answer.
    scrub_reqs: Arc<Mutex<std::collections::BTreeMap<String, i64>>>,
    /// Periods the leader lets a node be silent, as the last heartbeat's
    /// answer said.
    down_after: Arc<std::sync::atomic::AtomicU32>,
}

/// The CAs the cluster trusts, the issuing one first, and that one's
/// digest: what a node trusts, and the CA its certificate should be of
/// (DESIGN.md §9, CA rotation).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CaAdvice {
    pub trust_pem: String,
    pub issuer: String,
}

struct Conn {
    managers: Vec<String>,
    /// `managers` stays as given ([`GrpcControl::keep_managers`]).
    keep: bool,
    at: usize,
    /// The manager the agent started with: on a manager node its own, on a
    /// worker the first it was given. After a failover the agent goes back
    /// to it once it answers again (see [`home_due`]).
    home: String,
    /// When a heartbeat last tried `home` while away from it.
    home_tried: Option<std::time::Instant>,
    /// Bumped on every switch, so concurrent failures switch only once.
    generation: u64,
    channel: Channel,
    /// The certificate `channel` was opened with: a connection presents
    /// the one current when it was made, so a renewed one (a CA rotation
    /// waits on it) takes a new channel.
    cert: String,
}

impl GrpcControl {
    /// Calls `managers` (`host:port`) for `node`, with mutual TLS when
    /// `tls` is given.
    pub fn new(
        node: &str,
        managers: Vec<String>,
        tls: Option<Arc<Credentials>>,
    ) -> Result<GrpcControl, ControlError> {
        if managers.is_empty() {
            return Err(ControlError::Other("no manager address".into()));
        }
        let channel = connect(&managers[0], tls.as_ref())?;
        let cert = tls.as_ref().map(|t| t.cert_and_key().0).unwrap_or_default();
        Ok(GrpcControl {
            node: node.to_owned(),
            tls,
            conn: Arc::new(Mutex::new(Conn {
                home: managers[0].clone(),
                home_tried: None,
                managers,
                keep: false,
                at: 0,
                generation: 0,
                channel,
                cert,
            })),
            ca: Arc::new(watch::channel(None).0),
            role: Arc::new(watch::channel(String::new()).0),
            rename_to: Arc::new(watch::channel(String::new()).0),
            registry: Arc::new(watch::channel(String::new()).0),
            scrub_days: Arc::default(),
            scrub_reqs: Arc::default(),
            down_after: Arc::new(std::sync::atomic::AtomicU32::new(
                legion_api::node::DOWN_AFTER_HEARTBEATS_BEFORE,
            )),
        })
    }

    /// Keeps to the managers it was given, whatever addresses heartbeats
    /// list: for a test whose agent must reach them one way only.
    pub fn keep_managers(self) -> Self {
        self.conn.lock().unwrap().keep = true;
        self
    }

    /// The role heartbeats ask this node to take: "manager" for a worker
    /// asked to become one (`legion node promote`), else empty.
    pub fn wanted_role(&self) -> watch::Receiver<String> {
        self.role.subscribe()
    }

    /// This worker, asked to become a manager, certified as one for the key
    /// `req.csr_pem` was made with, and added to Raft as a learner.
    pub async fn promote(
        &self,
        req: legion_proto::v1::PromoteRequest,
    ) -> Result<legion_proto::v1::PromoteResponse, ControlError> {
        self.call(|mut c| async move { c.promote(req).await }).await
    }

    /// The new node name heartbeats ask this node to take (`legion node rename`),
    /// else empty.
    pub fn wanted_rename(&self) -> watch::Receiver<String> {
        self.rename_to.subscribe()
    }

    /// Completes an in-place rename for this worker, certifying it under its
    /// new name and rewriting cluster objects referencing the old name.
    pub async fn rename_worker(
        &self,
        req: legion_proto::v1::RenameWorkerRequest,
    ) -> Result<legion_proto::v1::RenameWorkerResponse, ControlError> {
        self.call(|mut c| async move { c.rename_worker(req).await })
            .await
    }

    /// The cluster's CAs as heartbeats give them; `None` until one does
    /// (managers before CA rotation give none).
    pub fn cluster_ca(&self) -> watch::Receiver<Option<CaAdvice>> {
        self.ca.subscribe()
    }

    /// Canonical built-in cluster OCI registry `host:port`, as registration
    /// and heartbeats advertise it; empty when the registry is disabled.
    pub fn cluster_registry(&self) -> watch::Receiver<String> {
        self.registry.subscribe()
    }

    /// The managers, starting with the one in use.
    /// A new certificate for this worker, for the key `csr_pem` was made
    /// with, from any manager.
    pub async fn renew(&self, csr_pem: String) -> Result<String, ControlError> {
        let req = RenewRequest { csr_pem };
        let resp = self.call(|mut c| async move { c.renew(req).await }).await?;
        Ok(resp.cert_pem)
    }

    pub fn managers(&self) -> Vec<String> {
        let conn = self.conn.lock().unwrap();
        let mut list = conn.managers.clone();
        list.rotate_left(conn.at);
        list
    }

    fn client(&self) -> (u64, DispatcherClient<Channel>) {
        let mut conn = self.conn.lock().unwrap();
        if let Some(tls) = &self.tls {
            let cert = tls.cert_and_key().0;
            if cert != conn.cert {
                match connect(&conn.managers[conn.at], Some(tls)) {
                    Ok(channel) => {
                        tracing::debug!("calling with the renewed certificate");
                        conn.generation += 1;
                        conn.channel = channel;
                        conn.cert = cert;
                    }
                    Err(e) => tracing::warn!("{e}"),
                }
            }
        }
        let client = DispatcherClient::new(conn.channel.clone())
            .max_decoding_message_size(MAX_MESSAGE)
            .max_encoding_message_size(MAX_MESSAGE);
        (conn.generation, client)
    }

    /// Moves to the next manager after a failure on `generation`'s.
    fn failed(&self, generation: u64) {
        let mut conn = self.conn.lock().unwrap();
        if conn.generation != generation || conn.managers.len() < 2 {
            return;
        }
        let next = (conn.at + 1) % conn.managers.len();
        match connect(&conn.managers[next], self.tls.as_ref()) {
            Ok(channel) => {
                tracing::debug!(manager = %conn.managers[next], "switching manager");
                conn.at = next;
                conn.generation += 1;
                conn.channel = channel;
                if let Some(tls) = &self.tls {
                    conn.cert = tls.cert_and_key().0;
                }
            }
            Err(e) => tracing::warn!("{e}"),
        }
    }

    /// Takes the managers' current addresses, keeping the one in use.
    fn set_managers(&self, mut managers: Vec<String>) {
        if managers.is_empty() {
            return;
        }
        managers.sort();
        managers.dedup();
        let mut conn = self.conn.lock().unwrap();
        if conn.keep {
            return;
        }
        let current = conn.managers[conn.at].clone();
        match managers.iter().position(|m| *m == current) {
            Some(at) => {
                conn.managers = managers;
                conn.at = at;
            }
            // The one in use is not listed (it may be reached under another
            // address); keep it until it fails.
            None => {
                managers.insert(0, current);
                conn.managers = managers;
                conn.at = 0;
            }
        }
    }

    /// A channel to the home manager when a heartbeat should try it first
    /// ([`home_due`]), noting the try.
    fn home_channel(&self) -> Option<Channel> {
        let mut conn = self.conn.lock().unwrap();
        let now = std::time::Instant::now();
        if !home_due(&conn.managers, conn.at, &conn.home, conn.home_tried, now) {
            return None;
        }
        conn.home_tried = Some(now);
        connect(&conn.home, self.tls.as_ref()).ok()
    }

    /// Back on the home manager, through `channel`, which just answered.
    fn go_home(&self, channel: Channel) {
        let mut conn = self.conn.lock().unwrap();
        let Some(at) = conn.managers.iter().position(|m| *m == conn.home) else {
            return;
        };
        tracing::info!(manager = %conn.home, "back on this node's own manager");
        conn.at = at;
        conn.generation += 1;
        conn.channel = channel;
        conn.home_tried = None;
        if let Some(tls) = &self.tls {
            conn.cert = tls.cert_and_key().0;
        }
    }

    /// Runs one unary call against the current manager, moving on to the
    /// next if the manager cannot be reached.
    async fn call<T, F>(
        &self,
        f: impl FnOnce(DispatcherClient<Channel>) -> F,
    ) -> Result<T, ControlError>
    where
        F: Future<Output = Result<tonic::Response<T>, tonic::Status>>,
    {
        let (generation, client) = self.client();
        match tokio::time::timeout(CALL_TIMEOUT, f(client)).await {
            Ok(Ok(resp)) => Ok(resp.into_inner()),
            Ok(Err(status)) => {
                let err = error(status);
                if matches!(err, ControlError::Unavailable(_)) {
                    self.failed(generation);
                }
                Err(err)
            }
            Err(_) => {
                self.failed(generation);
                Err(ControlError::Unavailable(
                    "the manager did not answer".into(),
                ))
            }
        }
    }

    /// Keeps `tx` equal to what a dispatcher stream sends, opening it again
    /// whenever it ends. Ends when every receiver is gone.
    async fn follow<T, M, S, Fut>(
        self,
        tx: watch::Sender<T>,
        open: impl Fn(DispatcherClient<Channel>) -> Fut + Send,
        decode: impl Fn(M) -> Result<T, String> + Send,
        publish: impl Fn(&watch::Sender<T>, T) + Send,
    ) where
        T: Send + Sync,
        M: Send,
        S: futures::Stream<Item = Result<M, tonic::Status>> + Send + Unpin,
        Fut: Future<Output = Result<tonic::Response<S>, tonic::Status>> + Send,
    {
        use futures::StreamExt;
        loop {
            let (generation, client) = self.client();
            let opened = tokio::select! {
                o = tokio::time::timeout(CALL_TIMEOUT, open(client)) => o,
                _ = tx.closed() => return,
            };
            match opened {
                Ok(Ok(resp)) => {
                    let mut stream = resp.into_inner();
                    loop {
                        let next = tokio::select! {
                            n = stream.next() => n,
                            _ = tx.closed() => return,
                        };
                        match next {
                            Some(Ok(m)) => match decode(m) {
                                Ok(v) => publish(&tx, v),
                                Err(e) => {
                                    tracing::warn!("undecodable dispatcher message: {e}");
                                    break;
                                }
                            },
                            Some(Err(status)) => {
                                tracing::debug!("dispatcher stream ended: {status}");
                                self.failed(generation);
                                break;
                            }
                            None => break,
                        }
                    }
                }
                Ok(Err(status)) => {
                    let unimpl = status.code() == tonic::Code::Unimplemented;
                    tracing::debug!("opening a dispatcher stream: {status}");
                    if matches!(error(status), ControlError::Unavailable(_)) {
                        self.failed(generation);
                    }
                    if unimpl {
                        tokio::select! {
                            _ = tokio::time::sleep(Duration::from_secs(10)) => {}
                            _ = tx.closed() => return,
                        }
                        continue;
                    }
                }
                Err(_) => self.failed(generation),
            }
            tokio::select! {
                _ = tokio::time::sleep(Duration::from_millis(500)) => {}
                _ = tx.closed() => return,
            }
        }
    }
}

/// Passes on the sessions `manager` offers, following its stream again
/// whenever it ends, until `tx` is closed.
async fn follow_sessions(
    manager: String,
    tls: Option<Arc<Credentials>>,
    node: String,
    tx: mpsc::Sender<Offer>,
) {
    use futures::StreamExt;
    let channel = match connect(&manager, tls.as_ref()) {
        Ok(c) => c,
        Err(e) => {
            tracing::warn!("{e}");
            return;
        }
    };
    let client = DispatcherClient::new(channel)
        .max_decoding_message_size(MAX_MESSAGE)
        .max_encoding_message_size(MAX_MESSAGE);
    loop {
        let mut c = client.clone();
        let opened = tokio::select! {
            o = tokio::time::timeout(
                CALL_TIMEOUT,
                c.sessions(SessionsRequest { node: node.clone() }),
            ) => o.unwrap_or_else(|_| Err(tonic::Status::deadline_exceeded("timed out"))),
            _ = tx.closed() => return,
        };
        match opened {
            Ok(resp) => {
                let mut offers = resp.into_inner();
                loop {
                    let next = tokio::select! {
                        n = offers.next() => n,
                        _ = tx.closed() => return,
                    };
                    match next {
                        Some(Ok(offer)) => {
                            let offer = Offer {
                                offer,
                                manager: client.clone(),
                            };
                            if tx.send(offer).await.is_err() {
                                return;
                            }
                        }
                        Some(Err(status)) => {
                            tracing::debug!(%manager, "sessions stream ended: {status}");
                            break;
                        }
                        None => break,
                    }
                }
            }
            Err(status) => tracing::debug!(%manager, "following sessions: {status}"),
        }
        tokio::select! {
            _ = tokio::time::sleep(Duration::from_secs(1)) => {}
            _ = tx.closed() => return,
        }
    }
}

/// A lazily connected channel to a manager, with keepalives so a manager
/// that vanishes without closing the connection is noticed.
fn connect(addr: &str, tls: Option<&Arc<Credentials>>) -> Result<Channel, ControlError> {
    let bad = |e: tonic::transport::Error| ControlError::Other(format!("manager {addr}: {e}"));
    let endpoint = Endpoint::from_shared(format!("http://{addr}"))
        .map_err(bad)?
        .connect_timeout(Duration::from_secs(5))
        .http2_keep_alive_interval(Duration::from_secs(10))
        .keep_alive_timeout(Duration::from_secs(10))
        .keep_alive_while_idle(true);
    Ok(match tls {
        Some(tls) => tls.channel(endpoint),
        None => endpoint.connect_lazy(),
    })
}

/// Codes worth retrying, against this manager or another, are
/// [`ControlError::Unavailable`].
fn error(status: tonic::Status) -> ControlError {
    use tonic::Code;
    match status.code() {
        Code::Unavailable
        | Code::Unknown
        | Code::DeadlineExceeded
        | Code::Cancelled
        | Code::Aborted
        | Code::FailedPrecondition => ControlError::Unavailable(status.message().to_owned()),
        Code::Unimplemented => ControlError::Incompatible(status.message().to_owned()),
        _ => ControlError::Other(status.message().to_owned()),
    }
}

fn decode<T: serde::de::DeserializeOwned>(json: &[u8]) -> Result<T, String> {
    serde_json::from_slice(json).map_err(|e| e.to_string())
}

/// Publishes `set` if it differs from what `tx` holds.
fn publish_changed<T: PartialEq>(tx: &watch::Sender<T>, set: T) {
    tx.send_if_modified(|old| {
        if *old == set {
            false
        } else {
            *old = set;
            true
        }
    });
}

impl Control for GrpcControl {
    async fn register(
        &self,
        name: &str,
        status: &NodeStatus,
    ) -> Result<Registration, ControlError> {
        let req = RegisterRequest {
            node: name.to_owned(),
            status_json: serde_json::to_vec(status)
                .map_err(|e| ControlError::Other(e.to_string()))?,
            ..Default::default()
        };
        let resp = self
            .call(|mut c| async move { c.register(req).await })
            .await?;
        publish_changed(&self.registry, resp.registry_address);
        Ok(Registration {
            pod_cidr: resp
                .pod_cidr
                .parse()
                .map_err(|e| ControlError::Other(format!("pod subnet {:?}: {e}", resp.pod_cidr)))?,
            manager: legion_api::protocol::Protocol::said(resp.protocol, resp.oldest_protocol),
        })
    }

    fn assignments(&self, node: &str) -> watch::Receiver<Assignments> {
        let (tx, rx) = watch::channel(Assignments::new());
        let node = node.to_owned();
        tokio::spawn(self.clone().follow(
            tx,
            move |mut c| {
                let node = node.clone();
                async move { c.assignments(AssignmentsRequest { node }).await }
            },
            |m: legion_proto::v1::AssignmentsUpdate| {
                let list: Vec<Assignment> = decode(&m.assignments_json)?;
                Ok(list.into_iter().map(|a| (a.uid.clone(), a)).collect())
            },
            // Every set is published, even if equal: the first one after
            // (re)connecting tells the agent the set is complete.
            |tx, set| {
                tx.send_replace(set);
            },
        ));
        rx
    }

    fn endpoints(&self) -> watch::Receiver<Endpoints> {
        let (tx, rx) = watch::channel(Endpoints::new());
        let node = self.node.clone();
        // The first is published even if empty: a change tells receivers
        // the endpoints are known (see `Control::endpoints`).
        let first = std::sync::atomic::AtomicBool::new(true);
        tokio::spawn(self.clone().follow(
            tx,
            move |mut c| {
                let node = node.clone();
                async move { c.endpoints(EndpointsRequest { node }).await }
            },
            |m: legion_proto::v1::EndpointsUpdate| decode(&m.endpoints_json),
            move |tx: &watch::Sender<Endpoints>, set| {
                if first.swap(false, std::sync::atomic::Ordering::Relaxed) {
                    tx.send_replace(set);
                } else {
                    publish_changed(tx, set);
                }
            },
        ));
        rx
    }

    fn peers(&self) -> watch::Receiver<Peers> {
        let (tx, rx) = watch::channel(Peers::new());
        let node = self.node.clone();
        tokio::spawn(self.clone().follow(
            tx,
            move |mut c| {
                let node = node.clone();
                async move { c.peers(PeersRequest { node }).await }
            },
            |m: legion_proto::v1::PeersUpdate| decode(&m.peers_json),
            publish_changed,
        ));
        rx
    }

    fn policies(&self) -> watch::Receiver<Option<Policies>> {
        let (tx, rx) = watch::channel(None);
        let node = self.node.clone();
        tokio::spawn(self.clone().follow(
            tx,
            move |mut c| {
                let node = node.clone();
                async move { c.policies(PoliciesRequest { node }).await }
            },
            |m: legion_proto::v1::PoliciesUpdate| decode(&m.policies_json).map(Some),
            publish_changed,
        ));
        rx
    }

    fn routes(&self) -> watch::Receiver<Routes> {
        let (tx, rx) = watch::channel(Routes::new());
        let node = self.node.clone();
        tokio::spawn(self.clone().follow(
            tx,
            move |mut c| {
                let node = node.clone();
                async move { c.routes(RoutesRequest { node }).await }
            },
            |m: legion_proto::v1::RoutesUpdate| decode(&m.routes_json),
            publish_changed,
        ));
        rx
    }

    fn log_sinks(&self) -> watch::Receiver<LogSinks> {
        let (tx, rx) = watch::channel(LogSinks::new());
        let node = self.node.clone();
        tokio::spawn(self.clone().follow(
            tx,
            move |mut c| {
                let node = node.clone();
                async move { c.log_sinks(LogSinksRequest { node }).await }
            },
            |m: legion_proto::v1::LogSinksUpdate| decode(&m.sinks_json),
            publish_changed,
        ));
        rx
    }

    async fn report(
        &self,
        key: &ObjectKey,
        uid: &str,
        status: &TaskStatus,
    ) -> Result<(), ControlError> {
        let req = ReportRequest {
            node: self.node.clone(),
            namespace: key.namespace.clone(),
            name: key.name.clone(),
            uid: uid.to_owned(),
            status_json: serde_json::to_vec(status)
                .map_err(|e| ControlError::Other(e.to_string()))?,
        };
        self.call(|mut c| async move { c.report(req).await })
            .await
            .map(|_| ())
    }

    async fn claim_volume(
        &self,
        namespace: &str,
        name: &str,
        node: &str,
        dataset: &str,
    ) -> Result<VolumeClaim, ControlError> {
        let req = ClaimVolumeRequest {
            node: node.to_owned(),
            namespace: namespace.to_owned(),
            name: name.to_owned(),
            dataset: dataset.to_owned(),
            release: false,
        };
        let resp = self
            .call(|mut c| async move { c.claim_volume(req).await })
            .await?;
        decode(&resp.claim_json).map_err(ControlError::Other)
    }

    async fn release_volume(
        &self,
        namespace: &str,
        name: &str,
        node: &str,
    ) -> Result<(), ControlError> {
        let req = ClaimVolumeRequest {
            node: node.to_owned(),
            namespace: namespace.to_owned(),
            name: name.to_owned(),
            dataset: String::new(),
            release: true,
        };
        self.call(|mut c| async move { c.claim_volume(req).await })
            .await
            .map(drop)
    }

    async fn data(
        &self,
        namespace: &str,
        kind: Kind,
        name: &str,
    ) -> Result<Option<Vec<u8>>, ControlError> {
        let req = DataRequest {
            node: self.node.clone(),
            namespace: namespace.to_owned(),
            kind: kind.to_string(),
            name: name.to_owned(),
        };
        let resp = self.call(|mut c| async move { c.data(req).await }).await?;
        Ok(resp.value)
    }

    fn sessions(&self, node: &str) -> mpsc::Receiver<Offer> {
        let (tx, rx) = mpsc::channel(16);
        let this = self.clone();
        let node = node.to_owned();
        // One stream per manager, so any of them can reach the node; the
        // heartbeats keep the list of managers current.
        tokio::spawn(async move {
            let mut following: std::collections::HashMap<String, tokio::task::JoinHandle<()>> =
                Default::default();
            loop {
                let managers = this.managers();
                following.retain(|m, h| {
                    let keep = managers.contains(m);
                    if !keep {
                        h.abort();
                    }
                    keep && !h.is_finished()
                });
                for m in managers {
                    following.entry(m.clone()).or_insert_with(|| {
                        tokio::spawn(follow_sessions(
                            m,
                            this.tls.clone(),
                            node.clone(),
                            tx.clone(),
                        ))
                    });
                }
                tokio::select! {
                    _ = tokio::time::sleep(SESSION_MANAGERS) => {}
                    _ = tx.closed() => break,
                }
            }
            for h in following.values() {
                h.abort();
            }
        });
        rx
    }

    #[allow(clippy::too_many_arguments)]
    async fn heartbeat(
        &self,
        node: &str,
        usage: Vec<(String, TaskUsage)>,
        carp: Vec<(std::net::Ipv4Addr, String)>,
        telemetry: Option<NodeTelemetry>,
        lacks: Option<Vec<legion_api::node::HostLack>>,
        host: Option<legion_api::node::HostReport>,
        members: Vec<legion_api::replication::MemberReport>,
        ingress: Option<Vec<ServiceIngressMetrics>>,
        logsinks: Option<Vec<legion_api::logsink::LogSinkReport>>,
    ) -> Result<Duration, ControlError> {
        let members_json =
            (!members.is_empty()).then(|| serde_json::to_vec(&members).expect("serialises"));
        let usage = usage
            .into_iter()
            .filter_map(|(key, u)| {
                let (namespace, task) = key.split_once('/')?;
                Some(legion_proto::v1::TaskUsage {
                    namespace: namespace.to_owned(),
                    task: task.to_owned(),
                    cpu_percent: u.cpu,
                    memory_bytes: u.memory,
                })
            })
            .collect();
        let req = HeartbeatRequest {
            node: node.to_owned(),
            members_json,
            usage,
            carp: carp
                .into_iter()
                .map(|(address, state)| legion_proto::v1::CarpState {
                    address: address.to_string(),
                    state,
                })
                .collect(),
            telemetry: telemetry.map(|t| legion_proto::v1::NodeTelemetry {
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
                load1: t.load[0],
                load5: t.load[1],
                load15: t.load[2],
                volumes: t
                    .volumes
                    .into_iter()
                    .map(|v| legion_proto::v1::VolumeTelemetry {
                        namespace: v.namespace,
                        volume: v.volume,
                        used_bytes: v.used_bytes,
                        avail_bytes: v.avail_bytes,
                    })
                    .collect(),
            }),
            lacks_json: lacks.and_then(|l| serde_json::to_vec(&l).ok()),
            host_json: host.and_then(|h| serde_json::to_vec(&h).ok()),
            ingress_json: ingress.and_then(|v| serde_json::to_vec(&v).ok()),
            logsinks_json: logsinks.and_then(|v| serde_json::to_vec(&v).ok()),
        };
        let home = match self.home_channel() {
            Some(channel) => {
                let mut c = DispatcherClient::new(channel.clone())
                    .max_decoding_message_size(MAX_MESSAGE)
                    .max_encoding_message_size(MAX_MESSAGE);
                match tokio::time::timeout(HOME_PROBE, c.heartbeat(req.clone())).await {
                    Ok(Ok(resp)) => {
                        self.go_home(channel);
                        Some(resp.into_inner())
                    }
                    _ => None,
                }
            }
            None => None,
        };
        let resp = match home {
            Some(resp) => resp,
            None => {
                self.call(|mut c| async move { c.heartbeat(req).await })
                    .await?
            }
        };
        self.set_managers(resp.managers);
        publish_changed(&self.registry, resp.registry_address);
        self.role.send_if_modified(|now| {
            let changed = *now != resp.role;
            now.clone_from(&resp.role);
            changed
        });
        self.rename_to.send_if_modified(|now| {
            let changed = *now != resp.rename_to;
            now.clone_from(&resp.rename_to);
            changed
        });
        if !resp.trust_pem.is_empty() && !resp.issuer.is_empty() {
            let advice = CaAdvice {
                trust_pem: resp.trust_pem,
                issuer: resp.issuer,
            };
            self.ca.send_if_modified(|now| {
                let changed = now.as_ref() != Some(&advice);
                *now = Some(advice);
                changed
            });
        }
        self.scrub_days
            .store(resp.scrub_every_days, std::sync::atomic::Ordering::Relaxed);
        *self.scrub_reqs.lock().unwrap() = resp.scrub_requests.into_iter().collect();
        // A manager from before says nothing, and counted 8.
        let down_after = match resp.down_after_heartbeats {
            0 => legion_api::node::DOWN_AFTER_HEARTBEATS_BEFORE,
            n => n,
        };
        self.down_after
            .store(down_after, std::sync::atomic::Ordering::Relaxed);
        Ok(Duration::from_millis(resp.period_ms.max(100).into()))
    }

    fn scrub_every_days(&self) -> Option<u32> {
        Some(self.scrub_days.load(std::sync::atomic::Ordering::Relaxed)).filter(|d| *d > 0)
    }

    fn scrub_requests(&self) -> std::collections::BTreeMap<String, i64> {
        self.scrub_reqs.lock().unwrap().clone()
    }

    fn down_after_heartbeats(&self) -> u32 {
        self.down_after.load(std::sync::atomic::Ordering::Relaxed)
    }

    async fn standing(&self) -> Vec<Standing> {
        let managers = self.conn.lock().unwrap().managers.clone();
        let asks = managers.into_iter().map(|addr| {
            let tls = self.tls.clone();
            async move {
                let channel = connect(&addr, tls.as_ref()).ok()?;
                let mut c = DispatcherClient::new(channel);
                let asked = tokio::time::Instant::now();
                let r = tokio::time::timeout(
                    STANDING_TIMEOUT,
                    c.standing(legion_proto::v1::StandingRequest {}),
                )
                .await
                .ok()?
                .ok()?
                .into_inner();
                let came = tokio::time::Instant::now();
                Some(Standing {
                    id: r.id,
                    voters: r.voters,
                    // Counted back from when its answer came, not from when
                    // it was made: later, so safe. Before this clock's
                    // start: not counted.
                    heard: came.checked_sub(Duration::from_millis(r.heard_ms_ago))?,
                    lease: Duration::from_millis(r.lease_ms),
                    asked,
                })
            }
        });
        futures::future::join_all(asks)
            .await
            .into_iter()
            .flatten()
            .collect()
    }

    async fn issue_workload_identity(
        &self,
        namespace: &str,
        task: &str,
        uid: &str,
        csr_pem: String,
    ) -> Result<IssuedWorkloadIdentity, ControlError> {
        let req = IssueWorkloadIdentityRequest {
            node: self.node.clone(),
            namespace: namespace.to_owned(),
            task: task.to_owned(),
            uid: uid.to_owned(),
            csr_pem,
        };
        let resp = self
            .call(|mut c| async move { c.issue_workload_identity(req).await })
            .await?;
        Ok(IssuedWorkloadIdentity {
            cert_pem: resp.cert_pem,
            ca_pem: resp.ca_pem,
            spiffe_id: resp.spiffe_id,
            expires_ms: resp.expires_ms,
            token: resp.token,
            issuer: resp.issuer,
        })
    }

    fn cluster_ca_advice(&self) -> Option<watch::Receiver<Option<CaAdvice>>> {
        Some(self.cluster_ca())
    }

    fn api_server(&self) -> Option<String> {
        let managers = self.managers();
        managers
            .iter()
            .find(|a| !is_loopback_addr(a))
            .or_else(|| managers.first())
            .cloned()
    }

    async fn wake_service(
        &self,
        node: &str,
        namespace: &str,
        service: &str,
    ) -> Result<bool, ControlError> {
        let req = WakeServiceRequest {
            node: node.to_owned(),
            namespace: namespace.to_owned(),
            service: service.to_owned(),
        };
        match self
            .call(|mut c| async move { c.wake_service(req).await })
            .await
        {
            Ok(resp) => Ok(resp.accepted),
            // Managers before protocol 9 lack WakeService.
            Err(ControlError::Incompatible(_)) => Ok(false),
            Err(e) => Err(e),
        }
    }
}

fn is_loopback_addr(addr: &str) -> bool {
    if let Ok(sa) = addr.parse::<std::net::SocketAddr>() {
        return sa.ip().is_loopback();
    }
    addr.strip_prefix("localhost:")
        .or_else(|| addr.strip_prefix("127.0.0.1:"))
        .or_else(|| addr.strip_prefix("[::1]:"))
        .is_some()
}

/// How long a manager may take to say where it stands.
const STANDING_TIMEOUT: Duration = Duration::from_secs(3);

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Instant;

    /// A majority of the voters that heard from no leader for a lease and
    /// the margin before they were asked: no leader counts from before a
    /// leader's tick before they were asked. Fewer, disagreeing on the
    /// voters, or any of them hearing from one lately: nothing learnt.
    #[test]
    fn a_majority_hearing_from_no_leader_puts_off_when_silence_counts() {
        let t0 = tokio::time::Instant::now();
        let s = |id: u64, heard: u64, asked: u64| Standing {
            id,
            voters: vec![1, 2, 3],
            heard: t0 + Duration::from_secs(heard),
            lease: Duration::from_secs(10),
            asked: t0 + Duration::from_secs(asked),
        };
        // Two of three, last heard at 0 and 2, asked at 30: from 28, as
        // a heartbeat answered then, less a leader's tick and room.
        assert_eq!(
            counted_from(&[s(1, 0, 30), s(2, 2, 30)]),
            Some(t0 + Duration::from_secs(28))
        );
        // One of three: not a majority.
        assert_eq!(counted_from(&[s(1, 0, 30)]), None);
        // The same one twice (two addresses): still one.
        assert_eq!(counted_from(&[s(1, 0, 30), s(1, 0, 30)]), None);
        // Asked too soon after: a leader may not have found itself
        // unconfirmed yet.
        assert_eq!(counted_from(&[s(1, 0, 16), s(2, 2, 16)]), None);
        assert_eq!(
            counted_from(&[s(1, 0, 17), s(2, 2, 17)]),
            Some(t0 + Duration::from_secs(15))
        );
        // One of them heard from a leader lately: it may be counting.
        assert_eq!(counted_from(&[s(1, 0, 30), s(2, 28, 30)]), None);
        // A manager not among the voters does not make a majority.
        let mut other = s(9, 0, 30);
        other.voters = vec![1, 2, 3];
        assert_eq!(counted_from(&[s(1, 0, 30), other]), None);
        // Answers disagreeing on the voters (a change under way).
        let mut changed = s(2, 0, 30);
        changed.voters = vec![1, 2, 3, 4];
        assert_eq!(counted_from(&[s(1, 0, 30), changed]), None);
        assert_eq!(counted_from(&[]), None);
    }

    #[test]
    fn an_agent_away_from_its_own_manager_goes_back_to_it() {
        let list = |v: &[&str]| v.iter().map(|s| s.to_string()).collect::<Vec<_>>();
        let managers = list(&["10.0.0.1:7470", "10.0.0.2:7470", "10.0.0.3:7470"]);
        let now = Instant::now();
        // On its own manager: nothing to do.
        assert!(!home_due(&managers, 0, "10.0.0.1:7470", None, now));
        // Away: tried at once, then not again for HOME_RETRY.
        assert!(home_due(&managers, 1, "10.0.0.1:7470", None, now));
        assert!(!home_due(
            &managers,
            1,
            "10.0.0.1:7470",
            Some(now),
            now + Duration::from_secs(5)
        ));
        assert!(home_due(
            &managers,
            1,
            "10.0.0.1:7470",
            Some(now),
            now + HOME_RETRY
        ));
        // A home the cluster no longer lists (a manager removed): stay.
        assert!(!home_due(&managers, 1, "10.0.0.9:7470", None, now));
    }
}
