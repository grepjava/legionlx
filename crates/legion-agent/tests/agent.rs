//! The agent against a real single manager, through its dispatcher, with
//! the runtime and the system faked in memory.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use legion_agent::fake::FakeRuntime;
use legion_agent::runtime::Output;
use legion_agent::{
    Agent, AgentConfig, Assignments, Control, ControlError, Endpoints, GrpcControl, Offer, Peers,
    Registration, VolumeClaim, WireGuardConfig, WireGuardKey,
};
use legion_api::dispatch::{Policies, Routes, TaskUsage};
use legion_api::node::{NodeState, NodeStatus};
use legion_api::task::{DesiredState, TaskSpec, TaskState, TaskStatus};
use legion_api::{Kind, Object, ObjectKey, Spec};
use legion_manager::{Manager, ManagerConfig};
use legion_proto::v1 as pb;
use legion_proto::v1::pods_client::PodsClient;
use legion_proto::v1::session_frame::Frame;
use legion_proto::v1::session_open::Action;
use legion_store::{Command, Outcome, Precondition, Store};
use legion_sys::{FakeSys, JailMemory, Sys};
use openraft::BasicNode;
use tempfile::TempDir;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;

const NODE: &str = "n1";

/// The manager, as the agent reaches it; its reports can be made to fail.
struct Flaky {
    inner: GrpcControl,
    fail_reports: Arc<AtomicBool>,
    /// Releases of volumes to fail, before they go through again.
    fail_releases: Arc<std::sync::atomic::AtomicUsize>,
    /// Whether the endpoints are held back, as from a manager slow to
    /// answer: a receiver taken meanwhile sees them once released.
    hold_endpoints: Arc<AtomicBool>,
    /// The members' reports the last heartbeat carried.
    members: Members,
}

type Members = Arc<std::sync::Mutex<Vec<legion_api::replication::MemberReport>>>;

impl Control for Flaky {
    async fn register(
        &self,
        name: &str,
        status: &NodeStatus,
    ) -> Result<Registration, ControlError> {
        self.inner.register(name, status).await
    }

    fn assignments(&self, node: &str) -> tokio::sync::watch::Receiver<Assignments> {
        self.inner.assignments(node)
    }

    fn endpoints(&self) -> tokio::sync::watch::Receiver<Endpoints> {
        if !self.hold_endpoints.load(Ordering::SeqCst) {
            return self.inner.endpoints();
        }
        let (tx, rx) = tokio::sync::watch::channel(Endpoints::new());
        let mut inner = self.inner.endpoints();
        let hold = self.hold_endpoints.clone();
        tokio::spawn(async move {
            while hold.load(Ordering::SeqCst) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            while inner.changed().await.is_ok() {
                let now = inner.borrow_and_update().clone();
                if tx.send(now).is_err() {
                    return;
                }
            }
        });
        rx
    }

    fn peers(&self) -> tokio::sync::watch::Receiver<Peers> {
        self.inner.peers()
    }

    fn policies(&self) -> tokio::sync::watch::Receiver<Option<Policies>> {
        self.inner.policies()
    }

    fn routes(&self) -> tokio::sync::watch::Receiver<Routes> {
        self.inner.routes()
    }

    fn log_sinks(&self) -> tokio::sync::watch::Receiver<legion_api::dispatch::LogSinks> {
        self.inner.log_sinks()
    }

    async fn report(
        &self,
        key: &ObjectKey,
        uid: &str,
        status: &TaskStatus,
    ) -> Result<(), ControlError> {
        if self.fail_reports.load(Ordering::SeqCst) {
            return Err(ControlError::Other("refused".into()));
        }
        self.inner.report(key, uid, status).await
    }

    async fn claim_volume(
        &self,
        namespace: &str,
        name: &str,
        node: &str,
        dataset: &str,
    ) -> Result<VolumeClaim, ControlError> {
        self.inner
            .claim_volume(namespace, name, node, dataset)
            .await
    }

    async fn release_volume(
        &self,
        namespace: &str,
        name: &str,
        node: &str,
    ) -> Result<(), ControlError> {
        // One failure taken per call while any are left (not fetch_update:
        // renamed in newer toolchains).
        let mut left = self.fail_releases.load(Ordering::SeqCst);
        let failing = loop {
            if left == 0 {
                break false;
            }
            match self.fail_releases.compare_exchange(
                left,
                left - 1,
                Ordering::SeqCst,
                Ordering::SeqCst,
            ) {
                Ok(_) => break true,
                Err(now) => left = now,
            }
        };
        if failing {
            return Err(ControlError::Unavailable("the manager is away".into()));
        }
        self.inner.release_volume(namespace, name, node).await
    }

    async fn data(
        &self,
        namespace: &str,
        kind: Kind,
        name: &str,
    ) -> Result<Option<Vec<u8>>, ControlError> {
        self.inner.data(namespace, kind, name).await
    }

    #[allow(clippy::too_many_arguments)]
    async fn heartbeat(
        &self,
        node: &str,
        usage: Vec<(String, TaskUsage)>,
        carp: Vec<(std::net::Ipv4Addr, String)>,
        telemetry: Option<legion_api::dispatch::NodeTelemetry>,
        lacks: Option<Vec<legion_api::node::HostLack>>,
        host: Option<legion_api::node::HostReport>,
        members: Vec<legion_api::replication::MemberReport>,
        ingress: Option<Vec<legion_api::dispatch::ServiceIngressMetrics>>,
        logsinks: Option<Vec<legion_api::logsink::LogSinkReport>>,
    ) -> Result<Duration, ControlError> {
        *self.members.lock().unwrap() = members.clone();
        self.inner
            .heartbeat(
                node, usage, carp, telemetry, lacks, host, members, ingress, logsinks,
            )
            .await
    }

    async fn wake_service(
        &self,
        node: &str,
        namespace: &str,
        service: &str,
    ) -> Result<bool, ControlError> {
        self.inner.wake_service(node, namespace, service).await
    }

    fn sessions(&self, node: &str) -> tokio::sync::mpsc::Receiver<Offer> {
        self.inner.sessions(node)
    }
}
const INFRA: &str = "docker.io/freebsd/freebsd-runtime:15.1";

struct Harness {
    _dir: TempDir,
    /// The manager's address.
    addr: String,
    _server: JoinHandle<()>,
    store: Store,
    sys: Arc<FakeSys>,
    rt: Arc<FakeRuntime>,
    agent: Option<(oneshot::Sender<()>, JoinHandle<()>)>,
    metrics: Option<legion_agent::metrics::AgentMetrics<FakeRuntime>>,
    /// The agent's drain before stopping a ready task; none unless a test
    /// asks.
    drain: Duration,
    /// Whether the agent joins the WireGuard mesh.
    mesh: bool,
    /// Whether the agent's reports fail.
    fail_reports: Arc<AtomicBool>,
    /// Releases of volumes still to fail.
    fail_releases: Arc<std::sync::atomic::AtomicUsize>,
    /// Whether the agent's endpoints are held back.
    hold_endpoints: Arc<AtomicBool>,
    /// The members' reports the agent's last heartbeat carried.
    members: Members,
}

impl Harness {
    async fn new() -> Self {
        Self::start(false).await
    }

    async fn start(mesh: bool) -> Self {
        // RUST_LOG shows what the agent and manager do, for a failing test.
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_test_writer()
            .try_init();
        let dir = tempfile::tempdir().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        // The tests write tasks without services, which the controllers
        // would remove.
        let manager = Manager::open(ManagerConfig {
            controllers: false,
            ..ManagerConfig::new(dir.path(), &addr)
        })
        .await
        .unwrap();
        let store = manager.store().clone();
        let id = manager.id();
        store
            .raft
            .initialize(
                [(id, BasicNode { addr: addr.clone() })]
                    .into_iter()
                    .collect::<std::collections::BTreeMap<_, _>>(),
            )
            .await
            .unwrap();
        eventually("leader", || {
            store.raft.metrics().borrow().current_leader == Some(id)
        })
        .await;
        let server = tokio::spawn(async move {
            manager
                .serve(listener, std::future::pending())
                .await
                .unwrap();
        });
        let sys = Arc::new(FakeSys::new());
        let rt = Arc::new(FakeRuntime::new(sys.clone()));
        let mut h = Harness {
            _dir: dir,
            addr,
            _server: server,
            store,
            sys,
            rt,
            agent: None,
            metrics: None,
            drain: Duration::ZERO,
            mesh,
            fail_reports: Arc::default(),
            fail_releases: Arc::default(),
            hold_endpoints: Arc::default(),
            members: Arc::default(),
        };
        h.start_agent();
        h
    }

    fn start_agent(&mut self) {
        let mut config = AgentConfig::new(NODE, self.files_dir());
        config.infra_image = INFRA.into();
        config.resync = Duration::from_millis(100);
        config.memory_check = Duration::from_millis(50);
        config.drain = self.drain;
        config.zfs_root = Some("tank/legion".into());
        config.logs_dir = Some(self.logs_dir());
        if self.mesh {
            config.wireguard = Some(WireGuardConfig {
                key: WireGuardKey::File(self.key_file()),
                port: 51820,
                nat: false,
                relay: false,
            });
        }
        let agent = Agent::new(
            config,
            self.rt.clone(),
            self.sys.clone() as Arc<dyn Sys>,
            Arc::new(Flaky {
                inner: GrpcControl::new(NODE, vec![self.addr.clone()], None).unwrap(),
                fail_reports: self.fail_reports.clone(),
                fail_releases: self.fail_releases.clone(),
                hold_endpoints: self.hold_endpoints.clone(),
                members: self.members.clone(),
            }),
        );
        self.metrics = Some(agent.metrics());
        let (tx, rx) = oneshot::channel();
        let status = NodeStatus {
            state: NodeState::Ready,
            hostname: "n1.example".into(),
            addr: "192.0.2.1".into(),
            ..Default::default()
        };
        let handle = tokio::spawn(agent.run(status, async move {
            let _ = rx.await;
        }));
        self.agent = Some((tx, handle));
    }

    fn files_dir(&self) -> std::path::PathBuf {
        self._dir.path().join("tasks")
    }

    fn logs_dir(&self) -> std::path::PathBuf {
        self._dir.path().join("logs")
    }

    fn key_file(&self) -> std::path::PathBuf {
        self._dir.path().join("wg").join("wireguard.key")
    }

    async fn stop_agent(&mut self) {
        let (tx, handle) = self.agent.take().unwrap();
        tx.send(()).unwrap();
        tokio::time::timeout(Duration::from_secs(10), handle)
            .await
            .expect("agent stops")
            .unwrap();
    }

    async fn write(&self, object: Object, precondition: Precondition) -> Object {
        match self
            .store
            .raft
            .client_write(Command::Put {
                object,
                precondition,
            })
            .await
            .unwrap()
            .data
        {
            Outcome::Written(o) => o,
            other => panic!("{other:?}"),
        }
    }

    /// Creates a task for this node running `pod` (YAML).
    async fn task(&self, name: &str, pod: &str) -> ObjectKey {
        self.task_of(name, pod, false).await
    }

    /// A task of a Service, or with `job` of a Job.
    async fn task_of(&self, name: &str, pod: &str, job: bool) -> ObjectKey {
        self.task_in("shop", name, pod, job).await
    }

    /// A task whose images were pinned, as the controller makes them.
    async fn task_pinned(&self, name: &str, pod: &str, pins: &[(&str, &str)]) -> ObjectKey {
        let key = self.task(name, pod).await;
        let mut o = self.store.get(&key).unwrap().unwrap();
        let mut spec: TaskSpec = serde_json::from_value(o.spec.clone()).unwrap();
        spec.images = pins
            .iter()
            .map(|(a, b)| ((*a).to_owned(), (*b).to_owned()))
            .collect();
        o.spec = serde_json::to_value(&spec).unwrap();
        let version = o.metadata.version;
        self.write(o, Precondition::Version(version)).await;
        key
    }

    async fn task_in(&self, namespace: &str, name: &str, pod: &str, job: bool) -> ObjectKey {
        self.task_with(namespace, name, pod, serde_json::json!({ "job": job }))
            .await
    }

    /// A task whose spec has `extra`'s fields besides.
    async fn task_with(
        &self,
        namespace: &str,
        name: &str,
        pod: &str,
        extra: serde_json::Value,
    ) -> ObjectKey {
        let pod: serde_json::Value = serde_yaml_ng::from_str(pod).unwrap();
        let mut json = serde_json::json!({
            "service": "web",
            "serviceUid": "0000000000000001",
            "serviceGeneration": 1,
            "slot": 1,
            "node": NODE,
            "pod": pod,
        });
        for (k, v) in extra.as_object().unwrap() {
            json[k] = v.clone();
        }
        let mut spec: TaskSpec = legion_api::parse(&json).unwrap();
        spec.admit().unwrap();
        let mut object = Object::new(
            Kind::Task,
            namespace,
            name,
            serde_json::to_value(&spec).unwrap(),
        );
        // As the scheduler leaves it.
        object.status = serde_json::json!({ "state": "assigned" });
        self.write(object, Precondition::MustNotExist).await.key()
    }

    /// The task's spec says to pause it, or not, as the controller writes.
    async fn set_paused(&self, key: &ObjectKey, paused: bool) {
        let mut o = self.store.get(key).unwrap().unwrap();
        o.spec["paused"] = paused.into();
        let v = o.metadata.version;
        self.write(o, Precondition::Version(v)).await;
    }

    async fn shut_down(&self, key: &ObjectKey) {
        let mut o = self.store.get(key).unwrap().unwrap();
        o.spec["desiredState"] = serde_json::to_value(DesiredState::Shutdown).unwrap();
        let v = o.metadata.version;
        self.write(o, Precondition::Version(v)).await;
    }

    async fn delete(&self, key: &ObjectKey) {
        self.store
            .raft
            .client_write(Command::Delete {
                key: key.clone(),
                precondition: Precondition::None,
            })
            .await
            .unwrap();
    }

    fn status(&self, key: &ObjectKey) -> TaskStatus {
        let o = self.store.get(key).unwrap().expect("task exists");
        if o.status.is_null() {
            TaskStatus::default()
        } else {
            serde_json::from_value(o.status).unwrap()
        }
    }

    /// The id of the jail of the container named so.
    fn jid(&self, container: &str) -> u32 {
        let name = self.rt.id_of(container).expect("the container exists");
        legion_sys::Sys::jails(self.sys.as_ref())
            .unwrap()
            .into_iter()
            .find(|j| j.name == name)
            .map(|j| j.jid)
            .unwrap_or_else(|| panic!("no jail for {container}"))
    }

    async fn wait_state(&self, key: &ObjectKey, state: TaskState) -> TaskStatus {
        eventually(&format!("{key} {}", state.as_str()), || {
            self.status(key).state == state
        })
        .await;
        self.status(key)
    }

    /// Waits until no container is left, naming those that are if not.
    async fn nothing_left(&self) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        while !self.rt.containers().is_empty() {
            assert!(
                tokio::time::Instant::now() < deadline,
                "containers left: {:?}",
                self.rt.containers()
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// Names of the containers that are running.
    fn running(&self) -> Vec<String> {
        self.rt
            .containers()
            .into_iter()
            .filter(|(_, running, _)| *running)
            .map(|(n, _, _)| n)
            .collect()
    }
}

async fn eventually(what: &str, mut f: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !f() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

const WEB: &str = r#"
initContainers: [{ name: migrate, image: "web:1", command: ["/app/migrate"] }]
containers:
  - name: web
    image: "web:1"
    env: [{ name: MODE, value: prod }]
    resources: { limits: { cpu: 500m, memory: 256Mi, maxproc: 64 } }
  - name: shipper
    image: "shipper:2"
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pod_whose_limits_cannot_be_set_does_not_run() {
    let h = Harness::new().await;
    h.rt.add_image("web:1");
    h.sys.fail_next("rctl -a");
    let key = h.task("web-1", WEB).await;
    let status = h.wait_state(&key, TaskState::Failed).await;
    assert!(
        status.message.contains("setting container web's limits"),
        "{}",
        status.message
    );
    h.nothing_left().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn runs_a_pod() {
    let h = Harness::new().await;
    // Images are pulled as needed.
    h.rt.add_image("web:1");

    let key = h.task("web-1", WEB).await;
    let status = h.wait_state(&key, TaskState::Running).await;
    assert!(status.ready, "no readiness probe: ready once running");
    assert_eq!(
        h.running(),
        ["shop_web-1", "shop_web-1_shipper", "shop_web-1_web"]
    );
    // It says which jail is the pod's, for jls and jexec.
    assert_eq!(status.jid, Some(h.jid("shop_web-1")));

    // The node registered itself and loaded the modules it needs.
    let node = h
        .store
        .get(&ObjectKey::new(Kind::Node, "", NODE))
        .unwrap()
        .unwrap();
    assert_eq!(node.status["state"], "ready");
    assert_eq!(node.spec["availability"], "active");
    assert_eq!(
        h.sys.modules().into_iter().collect::<Vec<_>>(),
        ["if_bridge", "if_epair", "if_wg", "pf"]
    );

    // The pod is an infra jail with a VNET and the containers as its
    // children; limits are on the web container's own jail.
    let infra = h.rt.id_of("shop_web-1").unwrap();
    let web = h.rt.id_of("shop_web-1_web").unwrap();
    let jails = h.sys.jails().unwrap();
    let infra_jail = jails.iter().find(|j| j.name == infra).unwrap();
    assert_eq!(infra_jail.vnet, "new");
    assert_eq!(infra_jail.children_max, 3);
    assert!(jails.iter().any(|j| j.name == format!("{infra}.{web}")));
    let rules: Vec<String> = h.sys.rctl_rules().iter().map(ToString::to_string).collect();
    assert_eq!(
        rules,
        [
            format!("jail:{infra}.{web}:memoryuse:sigkill=268435456/process"),
            format!("jail:{infra}.{web}:pcpu:deny=50"),
            format!("jail:{infra}.{web}:maxproc:deny=64"),
        ]
    );

    // The node got the first pod subnet; the pod its first address, on an
    // epair from the bridge into the infra jail, with a default route.
    assert_eq!(node.status["podCidr"], "10.200.0.0/24");
    assert_eq!(status.ip.as_deref(), Some("10.200.0.2"));
    let uid = h.store.get(&key).unwrap().unwrap().metadata.uid;
    let host_end = legion_net::host_interface(&uid);
    assert_eq!(
        h.sys.interface(legion_net::BRIDGE).unwrap().members,
        std::slice::from_ref(&host_end)
    );
    let inside = h.sys.interfaces(Some(&infra)).unwrap();
    assert_eq!(inside.len(), 2, "lo0 and the pod's end: {inside:?}");
    let routes = h.sys.routes(Some(&infra));
    assert_eq!(
        routes[&legion_sys::Destination::Default].to_string(),
        "10.200.0.1"
    );

    // Shutting the task down removes the pod, its network and its limits.
    h.shut_down(&key).await;
    h.wait_state(&key, TaskState::Shutdown).await;
    assert!(h.rt.containers().is_empty());
    assert!(h.sys.rctl_rules().is_empty());
    assert!(h.sys.jails().unwrap().is_empty());
    assert!(h.sys.interface(&host_end).is_none());
    assert_eq!(h.sys.interfaces(None).unwrap(), ["lo0", legion_net::BRIDGE]);

    // The next pod reuses the freed address.
    let next = h.task("web-2", WEB).await;
    let status = h.wait_state(&next, TaskState::Running).await;
    assert_eq!(status.ip.as_deref(), Some("10.200.0.2"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restart_whose_limits_cannot_be_set_refuses_the_pod() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task(
            "app-1",
            r#"
containers:
  - name: app
    image: "app:1"
    resources: { limits: { memory: 64Mi } }
restartPolicy: { condition: on-failure, maxAttempts: 2, delay: 0s }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    h.sys.fail_next("rctl -a");
    h.rt.exit("shop_app-1_app", 1);
    let status = h.wait_state(&key, TaskState::Rejected).await;
    assert!(
        status.message.contains("setting container app's limits"),
        "{}",
        status.message
    );
    h.nothing_left().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_policy() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task(
            "app-1",
            r#"
containers: [{ name: app, image: "app:1" }]
restartPolicy: { condition: on-failure, maxAttempts: 2, delay: 0s }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;

    for attempt in 1..=2 {
        h.rt.exit("shop_app-1_app", 1);
        eventually("restart", || {
            h.rt.containers().iter().any(|(n, running, starts)| {
                n == "shop_app-1_app" && *running && *starts == attempt + 1
            })
        })
        .await;
    }
    eventually("restarts counted", || h.status(&key).restarts == 2).await;

    // Out of attempts: the task fails and the pod is removed.
    h.rt.exit("shop_app-1_app", 3);
    let status = h.wait_state(&key, TaskState::Failed).await;
    assert_eq!(status.exit_code, Some(3));
    assert!(
        status.message.contains("app exited with 3"),
        "{}",
        status.message
    );
    h.nothing_left().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_restart_is_reported_while_the_pod_runs_on() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task(
            "app-1",
            r#"
containers: [{ name: a, image: "app:1" }, { name: b, image: "app:1" }]
restartPolicy: { condition: any, delay: 0s }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    h.rt.fail_starts_of("shop_app-1_a");
    h.rt.exit("shop_app-1_a", 1);
    // b runs on; the manager learns why a does not.
    eventually("the failed restart reported", || {
        let st = h.status(&key);
        assert_eq!(st.state, TaskState::Running, "{st:?}");
        st.message.contains("restarting container a")
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_restart_is_reported_while_another_container_waits_to_restart() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task(
            "app-1",
            r#"
containers: [{ name: a, image: "app:1" }, { name: b, image: "app:1" }]
restartPolicy: { condition: any, delay: 2s }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    h.rt.fail_starts_of("shop_app-1_a");
    h.rt.exit("shop_app-1_a", 1);
    tokio::time::sleep(Duration::from_secs(1)).await;
    // b waits a second longer than a to restart: nothing of the pod runs
    // when a's restart fails, yet the task goes on.
    h.rt.exit("shop_app-1_b", 1);
    eventually("the failed restart reported", || {
        let st = h.status(&key);
        assert_eq!(st.state, TaskState::Running, "{st:?}");
        st.message.contains("restarting container a:")
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reports_the_manager_did_not_take_are_sent_again() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    // Refused while the pod starts: running, it says so once it can.
    h.fail_reports.store(true, Ordering::SeqCst);
    let key = h
        .task_of(
            "app-1",
            r#"
containers: [{ name: app, image: "app:1" }]
restartPolicy: { condition: none }
"#,
            true,
        )
        .await;
    eventually("running", || h.running().len() == 2).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(h.status(&key).state, TaskState::Assigned);
    h.fail_reports.store(false, Ordering::SeqCst);
    h.wait_state(&key, TaskState::Running).await;

    // And its end, after its worker is gone.
    h.fail_reports.store(true, Ordering::SeqCst);
    h.rt.exit("shop_app-1_app", 0);
    h.nothing_left().await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(h.status(&key).state, TaskState::Running);
    h.fail_reports.store(false, Ordering::SeqCst);
    h.wait_state(&key, TaskState::Complete).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_task_stops_only_once_its_containers_are_gone() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task("app-1", r#"containers: [{ name: app, image: "app:1" }]"#)
        .await;
    h.wait_state(&key, TaskState::Running).await;
    h.rt.fail_removes(true);
    h.shut_down(&key).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert_eq!(h.status(&key).state, TaskState::Running, "reported stopped");
    assert!(!h.rt.containers().is_empty());
    h.rt.fail_removes(false);
    h.wait_state(&key, TaskState::Shutdown).await;
    h.nothing_left().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_adopted_container_keeps_its_attempts() {
    let mut h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task(
            "app-1",
            r#"
containers: [{ name: app, image: "app:1" }]
restartPolicy: { condition: on-failure, maxAttempts: 1, delay: 0s }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    h.rt.exit("shop_app-1_app", 1);
    eventually("restart counted", || h.status(&key).restarts == 1).await;
    eventually("restarted", || h.running().len() == 2).await;

    // Its one attempt used, before and after the agent restarts.
    h.stop_agent().await;
    h.start_agent();
    h.rt.exit("shop_app-1_app", 1);
    let status = h.wait_state(&key, TaskState::Failed).await;
    assert_eq!(status.restarts, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_container_of_an_adopted_pod_keeps_its_attempts() {
    let mut h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task(
            "app-1",
            r#"
containers: [{ name: a, image: "app:1" }, { name: b, image: "app:1" }]
restartPolicy: { condition: on-failure, maxAttempts: 1, delay: 0s }
"#,
        )
        .await;
    let started = h.wait_state(&key, TaskState::Running).await.started;
    assert!(started.is_some_and(|s| s > 0), "{started:?}");
    h.rt.exit("shop_app-1_a", 1);
    eventually("restart counted", || h.status(&key).restarts == 1).await;
    eventually("restarted", || h.running().len() == 3).await;

    // a's one attempt used, before and after the agent restarts: its next
    // exit is its last, while b runs on. The pod's start is the one the
    // runtime recorded, not the restart's.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    h.stop_agent().await;
    h.start_agent();
    let adopted = h.wait_state(&key, TaskState::Running).await;
    assert_eq!(
        adopted.started, started,
        "the start kept across the agent's restart"
    );
    h.rt.exit("shop_app-1_a", 1);
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let st = h.status(&key);
    assert_eq!(st.restarts, 1, "{st:?}");
    assert_eq!(h.running().len(), 2, "{st:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_container_finished_for_good_stays_so_after_an_agent_restart() {
    let mut h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task(
            "app-1",
            r#"
containers: [{ name: a, image: "app:1" }, { name: b, image: "app:1" }]
restartPolicy: { condition: on-failure, maxAttempts: 1, delay: 0s }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    h.rt.exit("shop_app-1_a", 1);
    eventually("restart counted", || h.status(&key).restarts == 1).await;
    eventually("restarted", || h.running().len() == 3).await;
    h.rt.exit("shop_app-1_a", 1);
    // Its attempts used up: a stays down, b runs on.
    eventually("a finished", || h.running().len() == 2).await;

    // The next agent does not start it over.
    h.stop_agent().await;
    h.start_agent();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let st = h.status(&key);
    assert_eq!(st.state, TaskState::Running, "{st:?}");
    assert_eq!(st.restarts, 1, "{st:?}");
    assert_eq!(h.running().len(), 2, "{st:?}");
    // Its end still counts once b's comes.
    h.rt.exit("shop_app-1_b", 0);
    let st = h.wait_state(&key, TaskState::Failed).await;
    assert!(st.message.contains("container a exited with 1"), "{st:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn without_racct_pods_with_limits_are_refused() {
    let mut h = Harness::new().await;
    h.stop_agent().await;
    h.sys.sysctl_set("kern.racct.enable", "0").unwrap();
    h.start_agent();
    eventually("the node says limits cannot hold", || {
        h.store
            .get(&ObjectKey::new(Kind::Node, "", NODE))
            .unwrap()
            .is_some_and(|n| n.status["platform"]["noLimits"] == true)
    })
    .await;

    // The scheduler places such pods elsewhere; one assigned here anyway
    // does not run without its limits. Others run.
    h.rt.add_image("app:1");
    let capped = h
        .task(
            "capped-1",
            r#"containers: [{ name: app, image: "app:1", resources: { limits: { memory: 64Mi } } }]"#,
        )
        .await;
    let free = h
        .task("free-1", r#"containers: [{ name: app, image: "app:1" }]"#)
        .await;
    let status = h.wait_state(&capped, TaskState::Rejected).await;
    assert!(
        status.message.contains("kern.racct.enable"),
        "{}",
        status.message
    );
    h.wait_state(&free, TaskState::Running).await;
    assert_eq!(h.running(), ["shop_free-1", "shop_free-1_app"]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_late_exit_event_does_not_give_the_code() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task(
            "app-1",
            r#"
containers: [{ name: app, image: "app:1" }]
restartPolicy: { condition: on-failure, maxAttempts: 1, delay: 0s }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;

    // The resync sees the first exit and restarts the container before
    // the exit's event arrives; by then the next run has ended too.
    h.rt.hold_events(true);
    h.rt.exit("shop_app-1_app", 1);
    eventually("restart", || {
        h.rt.containers()
            .iter()
            .any(|(n, running, starts)| n == "shop_app-1_app" && *running && *starts == 2)
    })
    .await;
    h.rt.exit("shop_app-1_app", 3);
    h.rt.hold_events(false);
    let status = h.wait_state(&key, TaskState::Failed).await;
    assert_eq!(status.exit_code, Some(3), "{}", status.message);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn memory_limits_count_shared_pages_once() {
    let h = Harness::new().await;
    h.rt.add_image("db:1");
    let key = h
        .task(
            "db-1",
            r#"
containers: [{ name: db, image: "db:1", resources: { limits: { memory: 256Mi } } }]
restartPolicy: { condition: none }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    let infra = h.rt.id_of("shop_db-1").unwrap();
    let db = h.rt.id_of("shop_db-1_db").unwrap();
    let jail = format!("{infra}.{db}");

    // Its processes share most of their pages: rctl, counting them once
    // per process, says 2 GiB; counted once they are under the limit, and
    // that is what is reported too.
    h.sys.set_usage(&jail, &[("memoryuse", 2 << 30)]);
    h.sys.set_memory(
        &jail,
        JailMemory {
            bytes: 200 << 20,
            largest: Some((4242, 20 << 20)),
        },
    );
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(h.sys.kills().is_empty(), "{:?}", h.sys.kills());
    let usage = h.metrics.as_ref().unwrap().tasks().await;
    assert_eq!(usage.len(), 1);
    assert_eq!(usage[0].1.memory, 200 << 20);

    // Over it: the largest process is killed, and the exit says why.
    h.sys.set_memory(
        &jail,
        JailMemory {
            bytes: 300 << 20,
            largest: Some((4242, 120 << 20)),
        },
    );
    eventually("the largest process killed", || {
        h.sys.kills().contains(&4242)
    })
    .await;
    h.sys.set_memory(&jail, JailMemory::default());
    h.rt.exit("shop_db-1_db", 137);
    let status = h.wait_state(&key, TaskState::Failed).await;
    assert!(
        status
            .message
            .contains("db: out of memory: used 300 MiB of its 256 MiB limit; exited with 137"),
        "{}",
        status.message
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_init_container_killed_for_memory_says_so() {
    let h = Harness::new().await;
    h.rt.add_image("db:1");
    h.rt.hold_init(true);
    let key = h
        .task(
            "db-1",
            r#"
initContainers: [{ name: load, image: "db:1", resources: { limits: { memory: 256Mi } } }]
containers: [{ name: db, image: "db:1" }]
restartPolicy: { condition: none }
"#,
        )
        .await;
    eventually("the init container", || {
        h.running() == ["shop_db-1", "shop_db-1_load"]
    })
    .await;
    let infra = h.rt.id_of("shop_db-1").unwrap();
    let load = h.rt.id_of("shop_db-1_load").unwrap();
    let jail = format!("{infra}.{load}");
    h.sys.set_memory(
        &jail,
        JailMemory {
            bytes: 300 << 20,
            largest: Some((4343, 120 << 20)),
        },
    );
    eventually("the largest process killed", || {
        h.sys.kills().contains(&4343)
    })
    .await;
    h.sys.set_memory(&jail, JailMemory::default());
    h.rt.exit("shop_db-1_load", 137);
    let status = h.wait_state(&key, TaskState::Failed).await;
    assert!(
        status.message.contains(
            "init container load: out of memory: used 300 MiB of its 256 MiB limit; exited with 137"
        ),
        "{}",
        status.message
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ready_tasks_drain_before_they_stop() {
    let mut h = Harness::new().await;
    h.stop_agent().await;
    h.drain = Duration::from_millis(1500);
    h.start_agent();
    h.rt.add_image("app:1");
    let pod = r#"containers: [{ name: app, image: "app:1" }]"#;
    let web = h.task("web-1", pod).await;
    let job = h.task_of("job-1", pod, true).await;
    h.wait_state(&web, TaskState::Running).await;
    h.wait_state(&job, TaskState::Running).await;
    eventually("web ready", || h.status(&web).ready).await;

    // Other nodes may still send the service's task connections for a
    // moment: it runs on. A Job's task has nothing to drain.
    h.shut_down(&web).await;
    h.shut_down(&job).await;
    h.wait_state(&job, TaskState::Shutdown).await;
    assert!(
        h.running().iter().any(|n| n == "shop_web-1_app"),
        "web drains"
    );
    h.wait_state(&web, TaskState::Shutdown).await;
    eventually("web's pod removed", || {
        !h.running().iter().any(|n| n.starts_with("shop_web-1"))
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn late_events_do_not_restart_a_new_run() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task(
            "app-1",
            r#"
containers: [{ name: app, image: "app:1" }]
restartPolicy: { condition: any, delay: 0s }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    let starts = || {
        h.rt.containers()
            .into_iter()
            .find(|(n, ..)| n == "shop_app-1_app")
            .map_or(0, |(_, _, starts)| starts)
    };

    // The exit's event comes only after a resync has seen the exit and
    // restarted the container: it is about the run before.
    h.rt.hold_events(true);
    h.rt.exit("shop_app-1_app", 1);
    eventually("restarted by a resync", || starts() == 2).await;
    h.rt.hold_events(false);
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(starts(), 2, "the late event restarted the new run");
    assert_eq!(h.status(&key).restarts, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn run_to_completion() {
    let h = Harness::new().await;
    h.rt.add_image("job:1");
    let key = h
        .task(
            "job-1",
            r#"
containers: [{ name: a, image: "job:1" }, { name: b, image: "job:1" }]
restartPolicy: { condition: on-failure }
"#,
        )
        .await;
    let running = h.wait_state(&key, TaskState::Running).await;
    assert_eq!(running.jid, Some(h.jid("shop_job-1")));
    h.rt.exit("shop_job-1_a", 0);
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(h.status(&key).state, TaskState::Running, "b still runs");
    h.rt.exit("shop_job-1_b", 0);
    let status = h.wait_state(&key, TaskState::Complete).await;
    assert_eq!(status.exit_code, Some(0));
    assert_eq!(status.jid, None, "its jail is gone");
    h.nothing_left().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn infra_death_fails_the_task() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task("app-1", r#"containers: [{ name: app, image: "app:1" }]"#)
        .await;
    h.wait_state(&key, TaskState::Running).await;
    h.rt.exit("shop_app-1", 137);
    let status = h.wait_state(&key, TaskState::Failed).await;
    assert!(status.message.contains("infra"), "{}", status.message);
    h.nothing_left().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refuses_a_pod_without_vnet() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    h.rt.ignore_vnet();
    let key = h
        .task("app-1", r#"containers: [{ name: app, image: "app:1" }]"#)
        .await;
    let status = h.wait_state(&key, TaskState::Rejected).await;
    assert!(
        status.message.contains("vnet=inherit"),
        "{}",
        status.message
    );
    h.nothing_left().await;
    assert_eq!(h.rt.created(), 1, "no app container was created");
}

/// The profile of a pod member's jail, as `k=v` in name order.
fn jail_profile(h: &Harness, pod: &str, container: &str) -> Vec<String> {
    let jail = legion_agent::pod::child_jail(
        &h.rt.id_of(pod).unwrap(),
        &h.rt.id_of(&format!("{pod}_{container}")).unwrap(),
    );
    let params = [
        "allow.raw_sockets",
        "allow.chflags",
        "enforce_statfs",
        "securelevel",
    ];
    h.sys
        .jail_get(&jail, &params)
        .unwrap()
        .into_iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect()
}

/// A child jail may have only what its parent has: the infra jail allows
/// what any container asks for, and each container keeps its own profile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pods_infra_jail_allows_what_its_containers_ask_for() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task(
            "app-1",
            r#"
initContainers:
  - name: prepare
    image: "app:1"
    security: { allow: [chflags] }
containers:
  - { name: app, image: "app:1" }
  - name: ping
    image: "app:1"
    security: { allow: [rawSockets], enforceStatfs: 1 }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    let infra = h.rt.spec("shop_app-1").unwrap().annotations;
    assert_eq!(
        infra["legion.jail"],
        "allow.raw_sockets=true allow.chflags=true enforce_statfs=1"
    );
    assert_eq!(
        jail_profile(&h, "shop_app-1", "app"),
        [
            "allow.chflags=false",
            "allow.raw_sockets=false",
            "enforce_statfs=2",
            "securelevel=2"
        ]
    );
    assert_eq!(
        jail_profile(&h, "shop_app-1", "ping"),
        [
            "allow.chflags=false",
            "allow.raw_sockets=true",
            "enforce_statfs=1",
            "securelevel=2"
        ]
    );

    // A pod asking for nothing has an infra jail with nothing extra.
    let key = h
        .task("plain-1", "containers: [{ name: app, image: \"app:1\" }]\n")
        .await;
    h.wait_state(&key, TaskState::Running).await;
    let infra = h.rt.spec("shop_plain-1").unwrap().annotations;
    assert!(!infra.contains_key("legion.jail"), "{infra:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn jails_are_locked_down() {
    let mut h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task(
            "app-1",
            r#"
containers:
  - { name: app, image: "app:1" }
  - name: ping
    image: "app:1"
    security: { allow: [rawSockets, mlock, sysvipc], securelevel: 0 }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    let locked = [
        "allow.chflags=false",
        "allow.raw_sockets=false",
        "enforce_statfs=2",
        "securelevel=2",
    ];
    assert_eq!(jail_profile(&h, "shop_app-1", "app"), locked);
    assert_eq!(
        jail_profile(&h, "shop_app-1", "ping"),
        [
            "allow.chflags=false",
            "allow.raw_sockets=true",
            "enforce_statfs=2",
            "securelevel=0"
        ]
    );
    // What a child jail may have only if its parent has it is asked of
    // the runtime for both, and only for the container that wants it.
    let infra = h.rt.spec("shop_app-1").unwrap().annotations;
    assert_eq!(infra["org.freebsd.jail.allow.mlock"], "true");
    assert_eq!(infra["org.freebsd.jail.sysvshm"], "new");
    let ping = h.rt.spec("shop_app-1_ping").unwrap().annotations;
    assert_eq!(ping["org.freebsd.jail.sysvshm"], "inherit");
    let app = h.rt.spec("shop_app-1_app").unwrap().annotations;
    assert!(!app.contains_key("org.freebsd.jail.allow.mlock"));

    // A pod adopted from an agent older than the profile is tightened in
    // place rather than restarted.
    h.stop_agent().await;
    let jail = legion_agent::pod::child_jail(
        &h.rt.id_of("shop_app-1").unwrap(),
        &h.rt.id_of("shop_app-1_app").unwrap(),
    );
    h.sys
        .jail_set(
            &jail,
            &[("allow.raw_sockets", "true"), ("securelevel", "-1")],
        )
        .unwrap();
    let created = h.rt.created();
    h.start_agent();
    eventually("tightened", || {
        jail_profile(&h, "shop_app-1", "app") == locked
    })
    .await;
    assert_eq!(h.status(&key).state, TaskState::Running);
    assert_eq!(h.rt.created(), created);

    // Without the hook, a new pod is refused.
    h.rt.skip_jail_hook();
    let bare = h
        .task("bare-1", r#"containers: [{ name: app, image: "app:1" }]"#)
        .await;
    let status = h.wait_state(&bare, TaskState::Rejected).await;
    assert!(
        status.message.contains("jail hook did not run"),
        "{}",
        status.message
    );
    eventually("refused pod removed", || {
        !h.running().iter().any(|n| n.starts_with("shop_bare-1"))
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn init_containers_run_first_and_can_be_stopped() {
    let h = Harness::new().await;
    h.rt.add_image("web:1");
    h.rt.hold_init(true);
    let key = h.task("web-1", WEB).await;
    // The message comes as the agent turns to the container, which may
    // not have started yet.
    eventually("the init container", || {
        h.status(&key).message == "init container migrate (1/1)"
            && h.running() == ["shop_web-1", "shop_web-1_migrate"]
    })
    .await;
    assert_eq!(h.status(&key).state, TaskState::Starting);

    // An init container that never ends does not hold up a stop.
    h.shut_down(&key).await;
    h.wait_state(&key, TaskState::Shutdown).await;
    assert!(h.rt.containers().is_empty());
    assert!(h.sys.jails().unwrap().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn containers_report_their_usage() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task(
            "app-1",
            r#"
containers:
  - { name: app, image: "app:1" }
  - { name: side, image: "app:1" }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    let jail = |c: &str| {
        legion_agent::pod::child_jail(
            &h.rt.id_of("shop_app-1").unwrap(),
            &h.rt.id_of(&format!("shop_app-1_{c}")).unwrap(),
        )
    };
    h.sys.set_usage(
        &jail("app"),
        &[("cputime", 12), ("memoryuse", 4096), ("maxproc", 3)],
    );
    h.sys.set_usage(&jail("side"), &[("memoryuse", 1024)]);
    // The infra jail's usage, which counts its containers', is left out.
    h.sys
        .set_usage(&h.rt.id_of("shop_app-1").unwrap(), &[("memoryuse", 5120)]);
    let text = h.metrics.as_ref().unwrap().collect().await.finish();
    for line in [
        "legion_agent_runtime_up 1",
        "legion_agent_pods 1",
        "legion_agent_containers 2",
        "legion_agent_usage_unread 0",
        "legion_container_cpu_seconds_total{namespace=\"shop\",task=\"app-1\",container=\"app\"} 12",
        "legion_container_memory_bytes{namespace=\"shop\",task=\"app-1\",container=\"app\"} 4096",
        "legion_container_memory_bytes{namespace=\"shop\",task=\"app-1\",container=\"side\"} 1024",
        "legion_container_processes{namespace=\"shop\",task=\"app-1\",container=\"app\"} 3",
    ] {
        assert!(text.contains(&format!("\n{line}\n")), "{line} in:\n{text}");
    }
    assert!(text.contains("# TYPE legion_container_cpu_seconds_total counter\n"));
    assert!(!text.contains("5120"), "{text}");
}

/// A task runs the digest its image was pinned to, wherever it lands; one
/// with `pullPolicy: never` runs only what the node holds, and pulls nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pinned_images_and_held_ones() {
    let h = Harness::new().await;
    let digest = "docker.io/library/web@sha256:aa";
    let key = h
        .task_pinned(
            "pin-1",
            r#"containers: [{ name: app, image: "web:1" }]"#,
            &[("web:1", digest)],
        )
        .await;
    let status = h.wait_state(&key, TaskState::Running).await;
    assert_eq!(h.rt.spec("shop_pin-1_app").unwrap().image, digest);
    // What the node ran for it, under the name the pod gives it.
    assert_eq!(
        status.images["web:1"],
        format!("sha256:manifest-of-{digest}")
    );

    let held = r#"containers: [{ name: app, image: "local:1", pullPolicy: never }]"#;
    let key = h.task("held-1", held).await;
    let status = h.wait_state(&key, TaskState::Rejected).await;
    assert!(
        status.message.contains("pullPolicy is never"),
        "{}",
        status.message
    );
    h.rt.add_image("local:1");
    let key = h.task("held-2", held).await;
    let status = h.wait_state(&key, TaskState::Running).await;
    assert_eq!(h.rt.spec("shop_held-2_app").unwrap().image, "local:1");
    assert!(
        status.linux_images.is_empty(),
        "a FreeBSD image is not said to be Linux's"
    );

    // A Linux image is said to be one, by the name the pod gives it.
    h.rt.linux_image("postgres:17-alpine");
    let key = h
        .task(
            "linux-1",
            r#"containers: [{ name: app, image: "postgres:17-alpine", pullPolicy: never }]"#,
        )
        .await;
    let status = h.wait_state(&key, TaskState::Running).await;
    assert_eq!(
        status.linux_images,
        ["postgres:17-alpine".to_owned()].into()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn startup_failures() {
    let h = Harness::new().await;
    h.rt.fail_pulls_of("private:1");
    let pull = h
        .task("p-1", r#"containers: [{ name: app, image: "private:1" }]"#)
        .await;
    let status = h.wait_state(&pull, TaskState::Failed).await;
    assert!(
        status.message.contains("pulling private:1"),
        "{}",
        status.message
    );
    assert_eq!(status.wrong_platform, None);
    // An image for another platform: rejected, with the node's platform.
    h.rt.foreign_image("amd:1");
    let foreign = h
        .task("f-1", r#"containers: [{ name: app, image: "amd:1" }]"#)
        .await;
    let status = h.wait_state(&foreign, TaskState::Rejected).await;
    assert!(
        status.message.contains("no image for"),
        "{}",
        status.message
    );
    assert!(status.wrong_platform.is_some());

    h.rt.add_image("web:1");
    h.rt.set_init_exit_code(2);
    // The pod goes with the failure, so its last words are kept.
    h.rt.log("shop_i-1_migrate", Output::Stdout, "migrating\n\n");
    h.rt.log("shop_i-1_migrate", Output::Stderr, "no such table: users\n");
    let init = h.task("i-1", WEB).await;
    let status = h.wait_state(&init, TaskState::Failed).await;
    assert_eq!(
        status.message,
        "init container migrate exited with 2: migrating; no such table: users"
    );
    h.rt.set_init_exit_code(0);

    let https = h
        .task(
            "h-1",
            r#"
containers:
  - name: app
    image: "web:1"
    ports: [{ name: https, containerPort: 443 }]
    probes: { readiness: { http: { port: https, scheme: https } } }
"#,
        )
        .await;
    let status = h.wait_state(&https, TaskState::Rejected).await;
    assert!(
        status.message.contains("not supported yet"),
        "{}",
        status.message
    );
    h.nothing_left().await;
}

/// A paused task's containers are frozen and it is not ready; resumed,
/// they go on and it is ready again. A stop while paused stops it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_task_pauses_resumes_and_stops_paused() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let pod = r#"containers: [{ name: app, image: "app:1" }]"#;
    let key = h.task("web-1", pod).await;
    h.wait_state(&key, TaskState::Running).await;
    eventually("ready", || h.status(&key).ready).await;

    h.set_paused(&key, true).await;
    eventually("paused", || h.status(&key).paused).await;
    assert!(h.rt.paused("shop_web-1_app"), "its container is frozen");
    let st = h.status(&key);
    assert_eq!(st.state, TaskState::Running);
    assert!(!st.ready, "a paused task takes no traffic");
    assert_eq!(st.message, "paused");

    h.set_paused(&key, false).await;
    eventually("resumed", || !h.status(&key).paused).await;
    assert!(!h.rt.paused("shop_web-1_app"));
    eventually("ready again", || h.status(&key).ready).await;

    h.set_paused(&key, true).await;
    eventually("paused again", || h.status(&key).paused).await;
    h.shut_down(&key).await;
    let st = h.wait_state(&key, TaskState::Shutdown).await;
    assert!(!st.paused, "ended, nothing is paused");
    h.nothing_left().await;
}

/// A task paused before the agent restarts stays paused, its probes held:
/// the new agent pauses it again rather than probing it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_paused_task_stays_paused_over_an_agent_restart() {
    let mut h = Harness::new().await;
    h.rt.add_image("app:1");
    let pod = r#"containers: [{ name: app, image: "app:1" }]"#;
    let key = h.task("web-1", pod).await;
    h.wait_state(&key, TaskState::Running).await;
    h.set_paused(&key, true).await;
    eventually("paused", || h.status(&key).paused).await;
    let created = h.rt.created();

    h.stop_agent().await;
    h.start_agent();
    // Adopted, not made again, and paused as before.
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(h.rt.created(), created, "no container recreated");
    eventually("still paused", || {
        h.status(&key).paused && h.rt.paused("shop_web-1_app")
    })
    .await;
    assert!(!h.status(&key).ready);

    // Resumed after the restart: the new agent lets it go.
    h.set_paused(&key, false).await;
    eventually("resumed", || {
        !h.status(&key).paused && !h.rt.paused("shop_web-1_app")
    })
    .await;
    eventually("ready again", || h.status(&key).ready).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn pods_survive_an_agent_restart() {
    let mut h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task(
            "app-1",
            r#"
containers: [{ name: app, image: "app:1" }]
restartPolicy: { condition: any, delay: 0s }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    let created = h.rt.created();

    h.stop_agent().await;
    assert_eq!(
        h.running(),
        ["shop_app-1", "shop_app-1_app"],
        "pod keeps running"
    );

    // A container dies while no agent is watching.
    h.rt.exit("shop_app-1_app", 1);
    h.start_agent();
    // The new agent adopts the pod rather than recreating it, and applies
    // the restart policy to the exit it missed.
    eventually("restarted", || h.running().len() == 2).await;
    assert_eq!(h.rt.created(), created, "no container recreated");
    eventually("restart counted", || h.status(&key).restarts == 1).await;
    assert_eq!(h.status(&key).state, TaskState::Running);
    // The adopted pod keeps its address, and a new pod does not take it.
    assert_eq!(h.status(&key).ip.as_deref(), Some("10.200.0.2"));
    let other = h
        .task("other-1", r#"containers: [{ name: app, image: "app:1" }]"#)
        .await;
    let st = h.wait_state(&other, TaskState::Running).await;
    assert_eq!(st.ip.as_deref(), Some("10.200.0.3"));
}

/// A restarted agent leaves the services' pf rules an agent before it
/// loaded until it knows the endpoints: against none, it would drop every
/// VIP and published port of the pods still running.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restarted_agent_keeps_the_services_rules_until_it_knows_the_endpoints() {
    let mut h = Harness::new().await;
    eventually("the services' rules", || {
        h.sys.anchor(legion_net::lb::ANCHOR).is_some()
    })
    .await;
    h.stop_agent().await;
    let earlier = "rdr pass on re0 inet proto tcp to (re0) port 30000 -> 10.200.0.2 port 8080\n";
    h.sys
        .pf_load_anchor(legion_net::lb::ANCHOR, earlier)
        .unwrap();
    h.hold_endpoints.store(true, Ordering::SeqCst);
    h.start_agent();
    tokio::time::sleep(Duration::from_millis(1000)).await;
    assert_eq!(
        h.sys.anchor(legion_net::lb::ANCHOR).as_deref(),
        Some(earlier),
        "the rules were replaced before the endpoints were known"
    );
    h.hold_endpoints.store(false, Ordering::SeqCst);
    eventually("the rules of the endpoints known", || {
        h.sys.anchor(legion_net::lb::ANCHOR).as_deref() != Some(earlier)
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pod_is_adopted_after_listing_fails_for_a_while() {
    let mut h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task("app-1", r#"containers: [{ name: app, image: "app:1" }]"#)
        .await;
    h.wait_state(&key, TaskState::Running).await;
    let created = h.rt.created();

    h.stop_agent().await;
    h.rt.fail_lists(true);
    h.start_agent();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    h.rt.fail_lists(false);
    // Not knowing what runs, the new agent waited: the pod is adopted, not
    // made again over the running one.
    eventually("adopted", || {
        h.running().len() == 2 && h.rt.created() == created
    })
    .await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(h.rt.created(), created, "no container recreated");
    let st = h.status(&key);
    assert_eq!(st.state, TaskState::Running, "{st:?}");
}

/// Rules that traffic bypasses guard nothing: a pod waits until pf sees
/// bridged traffic.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pod_waits_until_pf_sees_bridged_traffic() {
    let mut h = Harness::new().await;
    h.rt.add_image("app:1");
    h.stop_agent().await;
    let name = "net.link.bridge.pfil_member";
    h.sys.sysctl_set(name, "0").unwrap();
    h.sys.fail_next(&format!("sysctl {name}"));
    h.start_agent();
    let key = h
        .task("app-1", r#"containers: [{ name: app, image: "app:1" }]"#)
        .await;
    h.wait_state(&key, TaskState::Running).await;
    assert_eq!(h.sys.sysctl(name).as_deref(), Some("1"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_agent_stops_promptly_while_a_pod_waits_for_its_guard() {
    let mut h = Harness::new().await;
    h.rt.add_image("app:1");
    h.sys.break_anchor(legion_net::policy::ANCHOR, true);
    let key = h
        .task("app-1", r#"containers: [{ name: app, image: "app:1" }]"#)
        .await;
    eventually("waiting for the guard", || {
        h.status(&key).message == "loading the pod's network policy"
    })
    .await;
    let started = std::time::Instant::now();
    h.stop_agent().await;
    // Not held up until the workers are given up on.
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stop_while_an_incomplete_pod_goes_is_kept() {
    let mut h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task("app-1", r#"containers: [{ name: app, image: "app:1" }]"#)
        .await;
    h.wait_state(&key, TaskState::Running).await;
    let created = h.rt.created();

    // The new agent finds the pod incomplete and cannot remove it yet; the
    // task is stopped meanwhile.
    h.stop_agent().await;
    h.rt.unstart("shop_app-1_app");
    h.rt.fail_removes(true);
    h.start_agent();
    tokio::time::sleep(Duration::from_millis(500)).await;
    h.shut_down(&key).await;
    tokio::time::sleep(Duration::from_millis(1500)).await;
    h.rt.fail_removes(false);
    // Stopped, not started again once the old pod is gone.
    h.wait_state(&key, TaskState::Shutdown).await;
    h.nothing_left().await;
    assert_eq!(h.rt.created(), created, "a new pod was made");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_exit_counted_before_an_agent_restart_is_not_counted_again() {
    let mut h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task(
            "app-1",
            r#"
containers: [{ name: app, image: "app:1" }]
restartPolicy: { condition: on-failure, maxAttempts: 1, delay: 1h }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    h.rt.exit("shop_app-1_app", 1);
    eventually("restart counted", || h.status(&key).restarts == 1).await;

    // The agent goes while the restart waits: the next one does not take
    // the same exit for a second, past the one attempt allowed.
    h.stop_agent().await;
    h.start_agent();
    tokio::time::sleep(Duration::from_millis(1500)).await;
    let st = h.status(&key);
    assert_eq!(st.state, TaskState::Running, "{st:?}");
    assert_eq!(st.restarts, 1, "{st:?}");
    assert!(st.message.contains("restarting in"), "{st:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pod_left_before_its_containers_started_starts_over() {
    let mut h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task_of(
            "job-1",
            r#"containers: [{ name: app, image: "app:1" }]"#,
            true,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    let created = h.rt.created();

    // The agent went after creating the container, before starting it.
    h.stop_agent().await;
    h.rt.unstart("shop_job-1_app");
    h.start_agent();
    // Not taken for a container that ran and exited with 0: the pod is
    // made again, and runs.
    eventually("the pod made again", || {
        h.rt.created() == created + 2 && h.running().len() == 2
    })
    .await;
    // Reported running once its containers are, a moment after.
    h.wait_state(&key, TaskState::Running).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_adopted_pod_is_reported_running() {
    let mut h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task("app-1", r#"containers: [{ name: app, image: "app:1" }]"#)
        .await;
    let jid = h.wait_state(&key, TaskState::Running).await.jid;
    assert!(jid.is_some());
    let created = h.rt.created();

    // The agent went after starting the pod, before saying so.
    h.stop_agent().await;
    let mut o = h.store.get(&key).unwrap().unwrap();
    o.status["state"] = "starting".into();
    let v = o.metadata.version;
    h.write(o, Precondition::Version(v)).await;
    h.start_agent();
    let status = h.wait_state(&key, TaskState::Running).await;
    assert_eq!(h.rt.created(), created, "no container recreated");
    assert_eq!(status.jid, jid, "the same jail");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_adopted_pod_reports_its_jail_id() {
    let mut h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task("app-1", r#"containers: [{ name: app, image: "app:1" }]"#)
        .await;
    let jid = h.wait_state(&key, TaskState::Running).await.jid;
    assert!(jid.is_some());

    // An agent that did not report jail ids ran it: running and ready,
    // nothing else changes on adoption.
    h.stop_agent().await;
    let mut o = h.store.get(&key).unwrap().unwrap();
    o.status.as_object_mut().unwrap().remove("jid");
    let v = o.metadata.version;
    h.write(o, Precondition::Version(v)).await;
    h.start_agent();
    eventually("the jail id reported", || h.status(&key).jid == jid).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pod_whose_address_was_not_reported_starts_over() {
    let mut h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task("app-1", r#"containers: [{ name: app, image: "app:1" }]"#)
        .await;
    h.wait_state(&key, TaskState::Running).await;
    let created = h.rt.created();

    // The agent went after giving the pod its address, before reporting
    // it: the next cannot know the address in the pod's jail.
    h.stop_agent().await;
    let mut o = h.store.get(&key).unwrap().unwrap();
    o.status["state"] = "starting".into();
    o.status["ip"] = serde_json::Value::Null;
    let v = o.metadata.version;
    h.write(o, Precondition::Version(v)).await;
    h.start_agent();
    eventually("the pod made again", || {
        h.rt.created() == created + 2 && h.running().len() == 2
    })
    .await;
    let st = h.wait_state(&key, TaskState::Running).await;
    assert_eq!(st.ip.as_deref(), Some("10.200.0.2"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removes_pods_of_deleted_tasks() {
    let mut h = Harness::new().await;
    h.rt.add_image("app:1");
    let a = h
        .task("a-1", r#"containers: [{ name: app, image: "app:1" }]"#)
        .await;
    let b = h
        .task("b-1", r#"containers: [{ name: app, image: "app:1" }]"#)
        .await;
    h.wait_state(&a, TaskState::Running).await;
    h.wait_state(&b, TaskState::Running).await;

    h.delete(&a).await;
    eventually("a removed", || h.running() == ["shop_b-1", "shop_b-1_app"]).await;

    // Deleted while the agent is down: removed as an orphan on restart.
    h.stop_agent().await;
    h.delete(&b).await;
    h.start_agent();
    eventually("b removed", || h.rt.containers().is_empty()).await;
}

const PROBED: &str = r#"
restartPolicy: { condition: any, delay: 0s }
containers:
  - name: app
    image: "app:1"
    probes:
      readiness: { exec: { command: [/ready] }, period: 20ms, failureThreshold: 1 }
      liveness: { exec: { command: [/alive] }, period: 20ms, failureThreshold: 2 }
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn readiness_decides_ready() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    // The same fake answer serves both probes: failing readiness alone is
    // not possible here, so liveness tolerates it for a while.
    let key = h
        .task(
            "app-1",
            &PROBED.replace("failureThreshold: 2", "failureThreshold: 1000"),
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    eventually("ready", || h.status(&key).ready).await;

    h.rt.set_exec("shop_app-1_app", 1);
    eventually("not ready", || !h.status(&key).ready).await;
    assert_eq!(h.status(&key).state, TaskState::Running);
    assert_eq!(h.status(&key).restarts, 0);

    h.rt.set_exec("shop_app-1_app", 0);
    eventually("ready again", || h.status(&key).ready).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn liveness_restarts_the_container() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h.task("app-1", PROBED).await;
    h.wait_state(&key, TaskState::Running).await;
    eventually("ready", || h.status(&key).ready).await;

    h.rt.set_exec("shop_app-1_app", 1);
    eventually("restarted", || h.status(&key).restarts >= 1).await;
    let st = h.status(&key);
    assert!(
        st.message.contains("liveness probe failed") || st.message.is_empty(),
        "{}",
        st.message
    );
    h.rt.set_exec("shop_app-1_app", 0);
    eventually("ready after the restart", || {
        let st = h.status(&key);
        st.ready && st.state == TaskState::Running
    })
    .await;
    let restarts = h.status(&key).restarts;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(
        h.status(&key).restarts,
        restarts,
        "healthy now: no restarts"
    );
    let (_, running, starts) =
        h.rt.containers()
            .into_iter()
            .find(|(n, ..)| n == "shop_app-1_app")
            .unwrap();
    assert!(running && starts >= 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_container_with_only_a_startup_probe_is_ready_once_started() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    h.rt.set_exec("shop_app-1_app", 1);
    let key = h
        .task(
            "app-1",
            r#"
containers:
  - name: app
    image: "app:1"
    probes:
      startup: { exec: { command: [/started] }, period: 20ms, failureThreshold: 1000 }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(!h.status(&key).ready, "not ready while starting");
    h.rt.set_exec("shop_app-1_app", 0);
    eventually("ready once started", || h.status(&key).ready).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failing_startup_probe_fails_the_task() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    h.rt.set_exec("shop_app-1_app", 1);
    let key = h
        .task(
            "app-1",
            r#"
restartPolicy: { condition: none }
containers:
  - name: app
    image: "app:1"
    probes:
      startup: { exec: { command: [/started] }, period: 20ms, failureThreshold: 3 }
      readiness: { exec: { command: [/ready] }, period: 20ms }
"#,
        )
        .await;
    let st = h.wait_state(&key, TaskState::Failed).await;
    assert!(!st.ready);
    assert!(
        st.message
            .contains("startup probe failed: \"/started\" exited with 1: unhealthy"),
        "{}",
        st.message
    );
    assert!(h.rt.containers().is_empty(), "pod removed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn private_images() {
    let h = Harness::new().await;
    let image = "ghcr.io/team/app:1";
    h.rt.private_image(image, "bot", "pw");
    for ns in ["shop", "other"] {
        let login =
            serde_json::json!({ "auths": { "ghcr.io": { "username": "bot", "password": "pw" } } });
        h.write(
            Object::new(
                Kind::Secret,
                ns,
                "ghcr",
                serde_json::json!({ "text": login.to_string() }),
            ),
            Precondition::MustNotExist,
        )
        .await;
    }
    let with = format!(
        r#"{{ imagePullSecrets: [ghcr], containers: [{{ name: app, image: "{image}" }}] }}"#
    );
    let without = format!(r#"{{ containers: [{{ name: app, image: "{image}" }}] }}"#);

    let key = h.task("p-1", &without).await;
    let status = h.wait_state(&key, TaskState::Failed).await;
    assert!(status.message.contains("denied"), "{}", status.message);
    let key = h.task("p-2", &with).await;
    h.wait_state(&key, TaskState::Running).await;
    // The login stays out of the task's files.
    let uid = h.store.get(&key).unwrap().unwrap().metadata.uid;
    assert!(!h.files_dir().join(&uid).join("secrets").exists());

    // Another namespace without the login cannot use the image the node
    // has; with its own, it can.
    let key = h.task_in("other", "p-3", &without, false).await;
    let status = h.wait_state(&key, TaskState::Failed).await;
    assert!(status.message.contains("denied"), "{}", status.message);
    let key = h.task_in("other", "p-4", &with, false).await;
    h.wait_state(&key, TaskState::Running).await;

    let missing =
        r#"{ imagePullSecrets: [nope], containers: [{ name: app, image: "ghcr.io/team/app:2" }] }"#;
    let key = h.task("p-5", missing).await;
    let status = h.wait_state(&key, TaskState::Failed).await;
    assert!(
        status.message.contains("secret nope not found"),
        "{}",
        status.message
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn secrets_and_configs() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    for (kind, name, spec) in [
        (
            Kind::Secret,
            "db-password",
            serde_json::json!({ "text": "s3cret" }),
        ),
        (
            Kind::Config,
            "app-conf",
            serde_json::json!({ "text": "level = debug\n" }),
        ),
    ] {
        h.write(
            Object::new(kind, "shop", name, spec),
            Precondition::MustNotExist,
        )
        .await;
    }
    let key = h
        .task(
            "app-1",
            r#"
containers:
  - name: app
    image: "app:1"
    secrets: [{ name: db-password }]
    configs: [{ name: app-conf, target: /etc/app.conf }]
    env: [{ name: DB_PASSWORD, secret: db-password }, { name: MODE, value: prod }]
  - name: sidecar
    image: "app:1"
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    let uid = h.store.get(&key).unwrap().unwrap().metadata.uid;
    let dir = h.files_dir().join(&uid);

    // The task's files live on a tmpfs of its own...
    let mounts = h.sys.tmpfs_mounts();
    assert_eq!(
        mounts.keys().collect::<Vec<_>>(),
        [dir.to_str().unwrap()],
        "{mounts:?}"
    );
    let secret = dir.join("secrets").join("db-password");
    let config = dir.join("configs").join("app-conf");
    assert_eq!(std::fs::read_to_string(&secret).unwrap(), "s3cret");
    assert_eq!(std::fs::read_to_string(&config).unwrap(), "level = debug\n");

    // ...mounted read-only into the container that asked for them only.
    let spec = h.rt.spec("shop_app-1_app").unwrap();
    let mounts: Vec<_> = spec
        .mounts
        .iter()
        .filter(|m| !matches!(m.destination.as_str(), "/etc/resolv.conf" | "/etc/hosts"))
        .map(|m| {
            (
                m.source.as_str(),
                m.destination.as_str(),
                m.kind.as_str(),
                m.options.clone(),
            )
        })
        .collect();
    assert_eq!(
        mounts,
        [
            (
                secret.to_str().unwrap(),
                "/run/secrets/db-password",
                "nullfs",
                vec!["ro".to_owned()]
            ),
            (
                config.to_str().unwrap(),
                "/etc/app.conf",
                "nullfs",
                vec!["ro".to_owned()]
            ),
        ]
    );
    assert_eq!(spec.env["DB_PASSWORD"], "s3cret");
    assert_eq!(spec.env["MODE"], "prod");
    // Every container gets the pod's resolv.conf and hosts, from the
    // same tmpfs, the hosts naming the pod's containers at its address.
    let sidecar = h.rt.spec("shop_app-1_sidecar").unwrap();
    assert!(sidecar.env.is_empty());
    let resolv = dir.join("resolv.conf");
    let hosts = dir.join("hosts");
    assert_eq!(
        sidecar
            .mounts
            .iter()
            .map(|m| (m.source.as_str(), m.destination.as_str()))
            .collect::<Vec<_>>(),
        [
            (resolv.to_str().unwrap(), "/etc/resolv.conf"),
            (hosts.to_str().unwrap(), "/etc/hosts")
        ]
    );
    let named = std::fs::read_to_string(&hosts).unwrap();
    assert!(
        named.contains(
            "	app-1 shop_app-1_app shop_app-1_sidecar
"
        ),
        "{named}"
    );
    assert_eq!(
        std::fs::read_to_string(&resolv).unwrap(),
        "search shop.legion legion\nnameserver 10.200.0.1\noptions ndots:2\n"
    );

    // Shutting down removes the files with the pod.
    h.shut_down(&key).await;
    h.wait_state(&key, TaskState::Shutdown).await;
    assert!(h.sys.tmpfs_mounts().is_empty());
    assert!(!dir.exists());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn files_a_start_left_before_any_container_go_first() {
    let mut h = Harness::new().await;
    h.rt.add_image("app:1");
    h.write(
        Object::new(
            Kind::Secret,
            "shop",
            "db-password",
            serde_json::json!({ "text": "s3cret" }),
        ),
        Precondition::MustNotExist,
    )
    .await;
    h.stop_agent().await;
    let key = h
        .task(
            "app-1",
            r#"
containers: [{ name: app, image: "app:1", secrets: [{ name: db-password }] }]
"#,
        )
        .await;
    // The agent before went while starting it, its files written and no
    // container yet: a tmpfs too small for them again, and a file of a
    // volume it had recorded.
    let uid = h.store.get(&key).unwrap().unwrap().metadata.uid;
    let dir = h.files_dir().join(&uid);
    std::fs::create_dir_all(dir.join("secrets")).unwrap();
    h.sys
        .mount_tmpfs(dir.to_str().unwrap(), Some(1), 0o700)
        .unwrap();
    std::fs::write(dir.join("secrets").join("db-password"), "old").unwrap();
    std::fs::write(dir.join("stale"), "left").unwrap();
    h.start_agent();
    h.wait_state(&key, TaskState::Running).await;
    assert!(!dir.join("stale").exists(), "what the start left goes");
    assert_eq!(
        std::fs::read_to_string(dir.join("secrets").join("db-password")).unwrap(),
        "s3cret"
    );
    let size = h.sys.tmpfs_mounts()[dir.to_str().unwrap()];
    assert!(size.is_some_and(|s| s > 1), "{size:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn missing_secret_fails_the_task() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task(
            "app-1",
            r#"containers: [{ name: app, image: "app:1", env: [{ name: TOKEN, secret: nope }] }]"#,
        )
        .await;
    let st = h.wait_state(&key, TaskState::Failed).await;
    assert_eq!(st.message, "secret nope not found");
    assert!(h.rt.containers().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removes_files_of_unknown_tasks() {
    let h = Harness::new().await;
    let stale = h.files_dir().join("0123456789abcdef");
    std::fs::create_dir_all(stale.join("secrets")).unwrap();
    std::fs::write(stale.join("secrets").join("old"), "x").unwrap();
    eventually("stale files removed", || !stale.exists()).await;
}

const VOLUMES: &str = r#"
containers:
  - name: db
    image: "app:1"
    volumeMounts:
      - { name: data, path: /var/db/app }
      - { name: scratch, path: /var/tmp/scratch }
  - name: backup
    image: "app:1"
    volumeMounts: [{ name: data, path: /backup/data, readOnly: true }]
volumes:
  - { name: data, volume: { name: data } }
  - { name: scratch, tmpfs: { size: 64Mi } }
"#;

/// A Volume's size may change under its tasks, in either direction.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_running_tasks_volume_follows_its_size() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let volume = ObjectKey::new(Kind::Volume, "shop", "data");
    h.write(
        Object::new(
            Kind::Volume,
            "shop",
            "data",
            serde_json::json!({ "size": "1Gi" }),
        ),
        Precondition::MustNotExist,
    )
    .await;
    let key = h.task("db-1", VOLUMES).await;
    h.wait_state(&key, TaskState::Running).await;
    let ds = "tank/legion/volumes/shop/data";
    assert_eq!(h.sys.zfs_list(ds).unwrap()[0].quota, Some(1 << 30));
    let created = h.rt.created();

    for (size, quota) in [
        (serde_json::json!("2Gi"), Some(2 << 30)),
        (serde_json::json!(null), None),
    ] {
        let mut v = h.store.get(&volume).unwrap().unwrap();
        v.spec["size"] = size;
        let version = v.metadata.version;
        h.write(v, Precondition::Version(version)).await;
        eventually("the dataset's quota to follow", || {
            h.sys.zfs_list(ds).unwrap()[0].quota == quota
        })
        .await;
    }
    assert_eq!(h.rt.created(), created, "no container recreated");
    assert_eq!(h.status(&key).state, TaskState::Running);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn volumes() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let volume = ObjectKey::new(Kind::Volume, "shop", "data");
    h.write(
        Object::new(
            Kind::Volume,
            "shop",
            "data",
            serde_json::json!({ "size": "1Gi" }),
        ),
        Precondition::MustNotExist,
    )
    .await;
    let key = h.task("db-1", VOLUMES).await;
    h.wait_state(&key, TaskState::Running).await;
    let uid = h.store.get(&key).unwrap().unwrap().metadata.uid;

    // The volume is a dataset with its quota, bound to this node.
    let ds = "tank/legion/volumes/shop/data";
    let datasets = h.sys.zfs_list(ds).unwrap();
    assert_eq!(datasets.len(), 1, "{datasets:?}");
    assert_eq!(datasets[0].quota, Some(1 << 30));
    let status = h.store.get(&volume).unwrap().unwrap().status;
    assert_eq!(status["node"], NODE);
    assert_eq!(status["dataset"], ds);

    // Each container mounts what it asks for, read-only where asked.
    let scratch = h.files_dir().join(&uid).join("volumes").join("scratch");
    let mounts = |name: &str| -> Vec<(String, String, bool)> {
        h.rt.spec(name)
            .unwrap()
            .mounts
            .iter()
            .filter(|m| !matches!(m.destination.as_str(), "/etc/resolv.conf" | "/etc/hosts"))
            .map(|m| {
                (
                    m.source.clone(),
                    m.destination.clone(),
                    m.options.contains(&"ro".to_owned()),
                )
            })
            .collect()
    };
    assert_eq!(
        mounts("shop_db-1_db"),
        [
            (
                "/tank/legion/volumes/shop/data".to_owned(),
                "/var/db/app".to_owned(),
                false
            ),
            (
                scratch.to_str().unwrap().to_owned(),
                "/var/tmp/scratch".to_owned(),
                false
            ),
        ]
    );
    assert_eq!(
        mounts("shop_db-1_backup"),
        [(
            "/tank/legion/volumes/shop/data".to_owned(),
            "/backup/data".to_owned(),
            true
        )]
    );
    let tmpfs = h.sys.tmpfs_mounts();
    assert_eq!(
        tmpfs.get(scratch.to_str().unwrap()),
        Some(&Some(64 << 20)),
        "{tmpfs:?}"
    );

    // The tmpfs goes with the pod; the dataset stays for the next task.
    h.shut_down(&key).await;
    h.wait_state(&key, TaskState::Shutdown).await;
    assert!(h.sys.tmpfs_mounts().is_empty());
    assert_eq!(h.sys.zfs_list(ds).unwrap().len(), 1);
    let next = h.task("db-2", VOLUMES).await;
    h.wait_state(&next, TaskState::Running).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stateful_tasks_mount_their_own_volumes() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    // The controller makes `<claim>-<service>-<ordinal>`.
    let volume = ObjectKey::new(Kind::Volume, "shop", "data-web-1");
    h.write(
        Object::new(
            Kind::Volume,
            "shop",
            "data-web-1",
            serde_json::json!({ "size": "1Gi" }),
        ),
        Precondition::MustNotExist,
    )
    .await;
    let pod = "containers: [{ name: db, image: \"app:1\", volumeMounts: [{ name: data, path: /var/db }] }]\nvolumes: [{ name: data, claim: { size: 1Gi } }]";
    let pod: serde_json::Value = serde_yaml_ng::from_str(pod).unwrap();
    let mut spec: TaskSpec = legion_api::parse(&serde_json::json!({
        "service": "web",
        "serviceUid": "0000000000000001",
        "serviceGeneration": 1,
        "slot": 1,
        "stateful": true,
        "node": NODE,
        "pod": pod,
    }))
    .unwrap();
    spec.admit().unwrap();
    let mut object = Object::new(
        Kind::Task,
        "shop",
        "web-1-1",
        serde_json::to_value(&spec).unwrap(),
    );
    object.status = serde_json::json!({ "state": "assigned" });
    let key = h.write(object, Precondition::MustNotExist).await.key();
    h.wait_state(&key, TaskState::Running).await;

    let ds = "tank/legion/volumes/shop/data-web-1";
    assert_eq!(h.sys.zfs_list(ds).unwrap()[0].quota, Some(1 << 30));
    assert_eq!(h.store.get(&volume).unwrap().unwrap().status["node"], NODE);
    let spec = h.rt.spec("shop_web-1-1_db").unwrap();
    assert!(
        spec.mounts
            .iter()
            .any(|m| m.source == format!("/{ds}") && m.destination == "/var/db"),
        "{:?}",
        spec.mounts
    );
    // Its pod is named for its ordinal.
    assert_eq!(spec.hostname.as_deref(), Some("web-1"));
    let infra = h.rt.spec("shop_web-1-1").unwrap();
    assert_eq!(infra.hostname.as_deref(), Some("web-1"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn volume_problems() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    // Missing: fails, so the controller tries again later.
    let key = h.task("db-1", VOLUMES).await;
    let st = h.wait_state(&key, TaskState::Failed).await;
    assert_eq!(st.message, "volume data not found");

    // Held by another node: rejected.
    let mut v = Object::new(Kind::Volume, "shop", "data", serde_json::json!({}));
    v.status = serde_json::json!({ "node": "n2", "dataset": "tank/legion/volumes/shop/data" });
    h.write(v, Precondition::MustNotExist).await;
    let key = h.task("db-2", VOLUMES).await;
    let st = h.wait_state(&key, TaskState::Rejected).await;
    assert_eq!(st.message, "volume data is held by node n2");
    assert!(h.sys.zfs_list("tank").unwrap().is_empty());
    assert!(h.rt.containers().is_empty());
}

const NETWORK_VOLUMES: &str = r#"
containers:
  - name: app
    image: "app:1"
    volumeMounts:
      - { name: files, path: /srv/files }
      - { name: block, path: /var/db }
      - { name: objects, path: /srv/objects }
volumes:
  - { name: files, volume: { name: files } }
  - { name: block, volume: { name: block } }
  - { name: objects, volume: { name: objects } }
"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn network_volumes() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let iqn = "iqn.2026-10.lan.legion:block";
    h.sys.add_iscsi_target(iqn, &[(0, "da0", Some("ufs"))]);
    // As the last node to use it left it, going down.
    h.sys.make_unclean("/dev/da0");
    // Its device node comes a moment after the session names it.
    h.sys.devices_late(3);
    let plugin = format!("{}/store", legion_agent::DEFAULT_PLUGIN_DIR);
    h.sys.add_plugin(&plugin);
    for (name, spec) in [
        (
            "files",
            serde_json::json!({ "driver": "nfs", "nfs": { "server": "files.lan", "path": "/export/shop", "options": ["nfsv3", "soft"] } }),
        ),
        (
            "block",
            serde_json::json!({ "driver": "iscsi", "iscsi": { "portal": "192.0.2.9", "target": iqn } }),
        ),
        (
            "objects",
            serde_json::json!({ "driver": "plugin", "plugin": { "name": "store", "options": { "bucket": "shop" } } }),
        ),
    ] {
        h.write(
            Object::new(Kind::Volume, "shop", name, spec),
            Precondition::MustNotExist,
        )
        .await;
    }
    let volume_node = |name: &str| {
        let v = h
            .store
            .get(&ObjectKey::new(Kind::Volume, "shop", name))
            .unwrap()
            .unwrap();
        v.status["node"].as_str().unwrap_or_default().to_owned()
    };

    let one = h.task("app-1", NETWORK_VOLUMES).await;
    eventually("app-1 running", || {
        let st = h.status(&one);
        assert!(!st.state.is_terminal(), "{st:?}");
        st.state == TaskState::Running
    })
    .await;
    let uid = |key: &ObjectKey| h.store.get(key).unwrap().unwrap().metadata.uid;
    let task_volume = |key: &ObjectKey, name: &str| {
        h.files_dir()
            .join(uid(key))
            .join("volumes")
            .join(name)
            .to_str()
            .unwrap()
            .to_owned()
    };
    // NFS, in the task's directory; bound to no node.
    assert_eq!(
        h.sys.mount_source(&task_volume(&one, "files")).as_deref(),
        Some("nfs files.lan:/export/shop")
    );
    assert_eq!(volume_node("files"), "");
    // iSCSI: logged in, mounted once for the node, bound to it.
    let block = h
        ._dir
        .path()
        .join("volumes")
        .join("iscsi")
        .join("shop")
        .join("block");
    let block = block.to_str().unwrap();
    assert_eq!(h.sys.iscsi_targets(), [iqn]);
    assert_eq!(h.sys.mount_source(block).as_deref(), Some("ufs /dev/da0"));
    assert_eq!(volume_node("block"), NODE);
    // The plugin mounted its volume, unshared, so bound as well.
    let objects = task_volume(&one, "objects");
    assert!(
        h.sys
            .programs_run()
            .contains(&format!("{plugin} mount {objects}")),
        "{:?}",
        h.sys.programs_run()
    );
    assert_eq!(volume_node("objects"), NODE);
    let spec = h.rt.spec("shop_app-1_app").unwrap();
    for (source, dest) in [
        (task_volume(&one, "files"), "/srv/files"),
        (block.to_owned(), "/var/db"),
        (objects.clone(), "/srv/objects"),
    ] {
        assert!(
            spec.mounts
                .iter()
                .any(|m| m.source == source && m.destination == dest),
            "{source} at {dest}: {:?}",
            spec.mounts
        );
    }

    // A second task here shares the iSCSI mount.
    let two = h.task("app-2", NETWORK_VOLUMES).await;
    h.wait_state(&two, TaskState::Running).await;
    assert_eq!(h.sys.iscsi_targets(), [iqn]);
    // The first goes: the second still uses the LUN and the plugin's
    // volume, so the node keeps them.
    h.delete(&one).await;
    eventually("app-1's pod is gone", || {
        h.sys.mount_source(&task_volume(&two, "files")).is_some()
            && h.rt.spec("shop_app-1_app").is_none()
            && h.sys
                .programs_run()
                .contains(&format!("{plugin} unmount {objects}"))
    })
    .await;
    // Told the volume's options, as it was when mounting.
    let unmounted = h
        .sys
        .programs_run_with_input()
        .into_iter()
        .find(|(ran, _)| *ran == format!("{plugin} unmount {objects}"))
        .unwrap();
    assert!(
        unmounted.1.contains(r#""options":{"bucket":"shop"}"#),
        "{}",
        unmounted.1
    );
    assert_eq!(h.sys.iscsi_targets(), [iqn]);
    assert!(h.sys.mount_source(block).is_some());
    assert_eq!(
        (volume_node("block"), volume_node("objects")),
        (NODE.to_owned(), NODE.to_owned())
    );
    // The last goes: unmounted, logged out, let go.
    h.delete(&two).await;
    eventually("the node lets go", || {
        h.sys.iscsi_targets().is_empty()
            && volume_node("block").is_empty()
            && volume_node("objects").is_empty()
    })
    .await;
    assert!(h.sys.mount_source(block).is_none());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn volumes_on_luns_of_one_target() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let iqn = "iqn.2026-10.lan.legion:luns";
    h.sys
        .add_iscsi_target(iqn, &[(0, "da0", Some("ufs")), (1, "da1", Some("ufs"))]);
    for (name, lun) in [("lun0", 0), ("lun1", 1)] {
        h.write(
            Object::new(
                Kind::Volume,
                "shop",
                name,
                serde_json::json!({ "driver": "iscsi", "iscsi": { "portal": "192.0.2.9", "target": iqn, "lun": lun } }),
            ),
            Precondition::MustNotExist,
        )
        .await;
    }
    let pod = |volume: &str| {
        format!(
            "containers: [{{ name: app, image: \"app:1\", volumeMounts: [{{ name: v, path: /v }}] }}]\n\
             volumes: [{{ name: v, volume: {{ name: {volume} }} }}]"
        )
    };
    let volume_node = |name: &str| {
        let v = h
            .store
            .get(&ObjectKey::new(Kind::Volume, "shop", name))
            .unwrap()
            .unwrap();
        v.status["node"].as_str().unwrap_or_default().to_owned()
    };
    let mount = |name: &str| {
        let path = h
            ._dir
            .path()
            .join("volumes")
            .join("iscsi")
            .join("shop")
            .join(name);
        h.sys.mount_source(path.to_str().unwrap())
    };
    let one = h.task("a-1", &pod("lun0")).await;
    let two = h.task("a-2", &pod("lun1")).await;
    h.wait_state(&one, TaskState::Running).await;
    h.wait_state(&two, TaskState::Running).await;
    assert_eq!(h.sys.iscsi_targets(), [iqn]);
    assert_eq!(mount("lun0").as_deref(), Some("ufs /dev/da0"));
    assert_eq!(mount("lun1").as_deref(), Some("ufs /dev/da1"));

    // The first goes: its LUN is unmounted and let go, and the target
    // stays logged in for the other.
    h.delete(&one).await;
    eventually("lun0 let go", || volume_node("lun0").is_empty()).await;
    assert_eq!(mount("lun0"), None);
    assert_eq!(h.sys.iscsi_targets(), [iqn]);
    assert_eq!(mount("lun1").as_deref(), Some("ufs /dev/da1"));
    assert_eq!(volume_node("lun1"), NODE);
    // The last goes: logged out.
    h.delete(&two).await;
    eventually("logged out", || {
        h.sys.iscsi_targets().is_empty() && volume_node("lun1").is_empty()
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_mounted_lun_is_used_only_from_its_source() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let (old, new) = ("iqn.2026-10.lan.legion:old", "iqn.2026-10.lan.legion:new");
    h.sys.add_iscsi_target(old, &[(0, "da0", Some("ufs"))]);
    h.sys.add_iscsi_target(new, &[(0, "da1", Some("ufs"))]);
    let iscsi = |target: &str| serde_json::json!({ "driver": "iscsi", "iscsi": { "portal": "192.0.2.9", "target": target } });
    h.write(
        Object::new(Kind::Volume, "shop", "block", iscsi(old)),
        Precondition::MustNotExist,
    )
    .await;
    let pod = "containers: [{ name: app, image: \"app:1\", volumeMounts: [{ name: v, path: /v }] }]\n\
               volumes: [{ name: v, volume: { name: block } }]";
    let block = h
        ._dir
        .path()
        .join("volumes")
        .join("iscsi")
        .join("shop")
        .join("block");
    let block = block.to_str().unwrap().to_owned();
    let one = h.task("app-1", pod).await;
    h.wait_state(&one, TaskState::Running).await;
    assert_eq!(h.sys.mount_source(&block).as_deref(), Some("ufs /dev/da0"));

    // The Volume names another target while the node still mounts the old
    // one for a task: a new task is not handed the old LUN.
    let key = ObjectKey::new(Kind::Volume, "shop", "block");
    let mut v = h.store.get(&key).unwrap().unwrap();
    v.spec = iscsi(new);
    h.write(v, Precondition::None).await;
    let two = h.task("app-2", pod).await;
    let st = h.wait_state(&two, TaskState::Failed).await;
    assert!(
        st.message
            .contains(&format!("mounted on this node from {old} LUN 0")),
        "{}",
        st.message
    );
    assert_eq!(h.sys.mount_source(&block).as_deref(), Some("ufs /dev/da0"));

    // Once the old one's task is gone, the new target is mounted.
    h.delete(&one).await;
    eventually("the old LUN is let go", || {
        h.sys.mount_source(&block).is_none() && !h.sys.iscsi_targets().contains(&old.to_owned())
    })
    .await;
    let three = h.task("app-3", pod).await;
    h.wait_state(&three, TaskState::Running).await;
    assert_eq!(h.sys.mount_source(&block).as_deref(), Some("ufs /dev/da1"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn network_volume_problems() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let pod = |volume: &str| {
        format!(
            "containers: [{{ name: app, image: \"app:1\", volumeMounts: [{{ name: v, path: /v }}] }}]\n\
             volumes: [{{ name: v, volume: {{ name: {volume} }} }}]"
        )
    };
    let iscsi = |target: &str| serde_json::json!({ "driver": "iscsi", "iscsi": { "portal": "192.0.2.9", "target": target } });
    // A LUN with no file system is refused, not formatted; the node lets
    // go of it.
    h.sys
        .add_iscsi_target("iqn.2026-10.lan.legion:blank", &[(0, "da1", None)]);
    h.write(
        Object::new(
            Kind::Volume,
            "shop",
            "blank",
            iscsi("iqn.2026-10.lan.legion:blank"),
        ),
        Precondition::MustNotExist,
    )
    .await;
    let key = h.task("a-1", &pod("blank")).await;
    let st = h.wait_state(&key, TaskState::Failed).await;
    assert!(
        st.message.contains("holds no file system"),
        "{}",
        st.message
    );
    eventually("logged out of the blank LUN", || {
        h.sys.iscsi_targets().is_empty()
    })
    .await;
    // A LUN another node holds: rejected.
    let mut v = Object::new(
        Kind::Volume,
        "shop",
        "held",
        iscsi("iqn.2026-10.lan.legion:held"),
    );
    v.status = serde_json::json!({ "node": "n2" });
    h.write(v, Precondition::MustNotExist).await;
    let key = h.task("a-2", &pod("held")).await;
    let st = h.wait_state(&key, TaskState::Rejected).await;
    assert_eq!(st.message, "volume held is held by node n2");
    // A plugin the node does not have.
    h.write(
        Object::new(
            Kind::Volume,
            "shop",
            "odd",
            serde_json::json!({ "driver": "plugin", "plugin": { "name": "nope", "shared": true } }),
        ),
        Precondition::MustNotExist,
    )
    .await;
    let key = h.task("a-3", &pod("odd")).await;
    let st = h.wait_state(&key, TaskState::Failed).await;
    assert!(st.message.contains("no volume plugin"), "{}", st.message);
    // Claimed, then found wanting before anything was attached: the
    // node lets go of it all the same.
    h.write(
        Object::new(
            Kind::Volume,
            "shop",
            "bare",
            serde_json::json!({ "driver": "iscsi" }),
        ),
        Precondition::MustNotExist,
    )
    .await;
    let key = h.task("a-4", &pod("bare")).await;
    let st = h.wait_state(&key, TaskState::Failed).await;
    assert!(st.message.contains("no iscsi section"), "{}", st.message);
    let bare = ObjectKey::new(Kind::Volume, "shop", "bare");
    eventually("bare let go of", || {
        let v = h.store.get(&bare).unwrap().unwrap();
        v.status["node"].as_str().unwrap_or_default().is_empty()
    })
    .await;
    assert!(h.rt.containers().is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn joins_the_mesh() {
    let mut h = Harness::start(true).await;
    let node_status = |h: &Harness, name: &str| {
        h.store
            .get(&ObjectKey::new(Kind::Node, "", name))
            .unwrap()
            .map(|n| n.status)
    };
    eventually("the node registers with its key", || {
        node_status(&h, NODE).is_some_and(|s| s.get("wireguard").is_some())
    })
    .await;

    // The key is made once and kept; the status carries its public half
    // and where other nodes send to.
    let key = std::fs::read_to_string(h.key_file()).unwrap();
    let key = key.trim();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(h.key_file())
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o777, 0o600);
    }
    let status = node_status(&h, NODE).unwrap();
    assert_eq!(
        status["wireguard"],
        serde_json::json!({ "publicKey": format!("pub:{key}"), "endpoint": "192.0.2.1:51820" })
    );
    eventually("wg0 is set up", || {
        h.sys
            .wireguard(legion_net::mesh::INTERFACE)
            .is_some_and(|wg| wg.private_key.as_deref() == Some(key))
    })
    .await;
    let wg0 = h.sys.interface(legion_net::mesh::INTERFACE).unwrap();
    assert_eq!(wg0.config.addr.unwrap().to_string(), "100.64.0.1/16");
    assert_eq!(
        h.sys.interface_routes(None)
            [&legion_sys::Destination::Net("10.200.0.0/16".parse().unwrap())],
        legion_net::mesh::INTERFACE
    );

    // Another node appears: it becomes a peer; this one does not.
    let mut other = Object::new(
        Kind::Node,
        "",
        "n2",
        serde_json::to_value(legion_api::node::NodeSpec::default()).unwrap(),
    );
    other.status = serde_json::json!({
        "state": "ready",
        "podCidr": "10.200.5.0/24",
        "wireguard": { "publicKey": "pub:other", "endpoint": "192.0.2.2:51820" },
    });
    let other = h.write(other, Precondition::MustNotExist).await;
    let peers = |h: &Harness| {
        h.sys
            .wireguard(legion_net::mesh::INTERFACE)
            .unwrap()
            .peers
            .into_values()
            .collect::<Vec<_>>()
    };
    eventually("n2 is a peer", || peers(&h).len() == 1).await;
    let peer = &peers(&h)[0];
    assert_eq!(peer.public_key, "pub:other");
    assert_eq!(peer.endpoint.as_deref(), Some("192.0.2.2:51820"));
    assert_eq!(
        peer.allowed_ips
            .iter()
            .map(ToString::to_string)
            .collect::<Vec<_>>(),
        [
            "10.200.5.0/24",
            "100.64.5.1/32",
            "fd00:10:200:5::/64",
            "fd00:100:64::5:1/128"
        ]
    );

    // A restarted agent keeps its key and its peers.
    h.stop_agent().await;
    h.start_agent();
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(std::fs::read_to_string(h.key_file()).unwrap().trim(), key);
    assert_eq!(peers(&h).len(), 1);
    assert_eq!(
        node_status(&h, NODE).unwrap()["wireguard"]["publicKey"],
        format!("pub:{key}")
    );

    // The node is removed: so is the peer.
    h.delete(&other.key()).await;
    eventually("n2 is no longer a peer", || peers(&h).is_empty()).await;
    h.stop_agent().await;
}

/// A session opened at the manager, as the CLI opens one.
struct Session {
    tx: tokio::sync::mpsc::Sender<pb::SessionFrame>,
    rx: tonic::Streaming<pb::SessionFrame>,
}

impl Session {
    /// Opens a session, waiting for the agent to be reachable through the
    /// manager.
    async fn open(h: &Harness, open: pb::SessionOpen) -> Result<Session, tonic::Status> {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let (tx, rx) = tokio::sync::mpsc::channel(16);
            tx.send(frame(Frame::Open(open.clone()))).await.unwrap();
            let mut client = PodsClient::connect(format!("http://{}", h.addr))
                .await
                .unwrap();
            match client
                .session(tokio_stream::wrappers::ReceiverStream::new(rx))
                .await
            {
                Ok(resp) => {
                    return Ok(Session {
                        tx,
                        rx: resp.into_inner(),
                    });
                }
                Err(s)
                    if s.code() == tonic::Code::Unavailable
                        && tokio::time::Instant::now() < deadline =>
                {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                Err(s) => return Err(s),
            }
        }
    }

    async fn send(&self, f: Frame) {
        self.tx.send(frame(f)).await.unwrap();
    }

    async fn next(&mut self) -> Option<Result<Frame, tonic::Status>> {
        tokio::time::timeout(Duration::from_secs(10), self.rx.message())
            .await
            .expect("a frame in time")
            .transpose()
            .map(|r| r.map(|f| f.frame.unwrap()))
    }

    /// Every frame to the end, and the error the session ended with.
    async fn rest(&mut self) -> (Vec<Frame>, Option<(tonic::Code, String)>) {
        let mut frames = Vec::new();
        loop {
            match self.next().await {
                Some(Ok(f)) => frames.push(f),
                Some(Err(s)) => return (frames, Some((s.code(), s.message().to_owned()))),
                None => return (frames, None),
            }
        }
    }
}

fn frame(f: Frame) -> pb::SessionFrame {
    pb::SessionFrame { frame: Some(f) }
}

fn open(task: &str, action: Action) -> pb::SessionOpen {
    pb::SessionOpen {
        namespace: "shop".into(),
        task: task.into(),
        container: String::new(),
        action: Some(action),
    }
}

fn exec(command: &[&str], stdin: bool, tty: bool) -> Action {
    Action::Exec(pb::ExecOptions {
        command: command.iter().map(|s| s.to_string()).collect(),
        stdin,
        tty,
        size: tty.then_some(pb::TerminalSize {
            width: 80,
            height: 24,
        }),
    })
}

fn logs(follow: bool, tail: Option<u32>) -> Action {
    Action::Logs(pb::LogsOptions {
        follow,
        tail,
        ..Default::default()
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_reach_the_pod() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task("web-1", r#"containers: [{ name: app, image: "app:1" }]"#)
        .await;
    h.wait_state(&key, TaskState::Running).await;
    const APP: &str = "shop_web-1_app";
    h.rt.log(APP, Output::Stdout, "one\n");
    h.rt.log(APP, Output::Stderr, "two\n");

    // Logs, of the task or its service's running task.
    for task in ["web-1", "web"] {
        let mut s = Session::open(&h, open(task, logs(false, None)))
            .await
            .unwrap();
        assert_eq!(
            s.rest().await,
            (
                vec![
                    Frame::Stdout(b"one\n".to_vec()),
                    Frame::Stderr(b"two\n".to_vec())
                ],
                None
            )
        );
    }
    let mut s = Session::open(&h, open("web-1", logs(false, Some(1))))
        .await
        .unwrap();
    assert_eq!(
        s.rest().await,
        (vec![Frame::Stderr(b"two\n".to_vec())], None)
    );

    // Exec with stdin: `cat` echoes until its input closes.
    let mut s = Session::open(&h, open("web-1", exec(&["cat"], true, false)))
        .await
        .unwrap();
    s.send(Frame::Input(b"abc".to_vec())).await;
    assert_eq!(
        s.next().await.unwrap().unwrap(),
        Frame::Stdout(b"abc".to_vec())
    );
    s.send(Frame::InputClosed(pb::InputClosed {})).await;
    assert_eq!(s.rest().await, (vec![Frame::ExitCode(0)], None));

    // Under a terminal of the size asked for; the exit code comes last.
    h.rt.set_exec(APP, 3);
    let mut s = Session::open(&h, open("web-1", exec(&["ls", "-l"], false, true)))
        .await
        .unwrap();
    assert_eq!(
        s.rest().await,
        (
            vec![
                Frame::Stdout(b"ran ls -l\n24 80\n".to_vec()),
                Frame::Stderr(b"failed\n".to_vec()),
                Frame::ExitCode(3),
            ],
            None
        )
    );

    // A user who goes away takes the process's streams with them, and the
    // runtime lets go of the session; so it does of those that ended.
    let s = Session::open(&h, open("web-1", exec(&["cat"], true, false)))
        .await
        .unwrap();
    eventually("cat runs", || h.rt.attached() == 1).await;
    drop(s);
    eventually("cat ends", || h.rt.attached() == 0).await;
    eventually("no sessions kept", || h.rt.exec_sessions() == 0).await;
    // So they take its input, even with a write waiting on a process that
    // reads none of it.
    let s = Session::open(&h, open("web-1", exec(&["sleep"], true, false)))
        .await
        .unwrap();
    eventually("sleep runs", || h.rt.stdin_open() == 1).await;
    s.send(Frame::Input(vec![b'x'; 64 * 1024])).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    drop(s);
    eventually("its input closed", || h.rt.stdin_open() == 0).await;

    // What cannot be opened says why.
    let refused = |r: Result<Session, tonic::Status>| {
        let s = r.err().expect("refused");
        (s.code(), s.message().to_owned())
    };
    let mut bad = open("web-1", logs(false, None));
    bad.container = "db".into();
    assert_eq!(
        refused(Session::open(&h, bad).await),
        (
            tonic::Code::NotFound,
            "task web-1 has no container db; it has app".into()
        )
    );
    assert_eq!(
        refused(Session::open(&h, open("nope", logs(false, None))).await),
        (
            tonic::Code::NotFound,
            "no task, service or job nope in namespace shop".into()
        )
    );
    // Errors from the agent end the stream.
    let mut s = Session::open(&h, open("web-1", exec(&[], false, false)))
        .await
        .unwrap();
    assert_eq!(
        s.rest().await,
        (
            vec![],
            Some((tonic::Code::InvalidArgument, "exec needs a command".into()))
        )
    );

    // Port-forward: one connection per session, to the pod's address
    // (here a local echo server standing in for the pod).
    let echo = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = echo.local_addr().unwrap().port();
    tokio::spawn(async move {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (mut c, _) = echo.accept().await.unwrap();
        let mut buf = [0u8; 64];
        loop {
            let n = c.read(&mut buf).await.unwrap();
            if n == 0 {
                return;
            }
            c.write_all(&buf[..n]).await.unwrap();
        }
    });
    let mut task = h.store.get(&key).unwrap().unwrap();
    task.status["ip"] = "127.0.0.1".into();
    let v = task.metadata.version;
    h.write(task, Precondition::Version(v)).await;
    let mut s = Session::open(&h, open("web-1", Action::Port(port.into())))
        .await
        .unwrap();
    s.send(Frame::Input(b"ping".to_vec())).await;
    assert_eq!(
        s.next().await.unwrap().unwrap(),
        Frame::Stdout(b"ping".to_vec())
    );
    s.send(Frame::InputClosed(pb::InputClosed {})).await;
    assert_eq!(s.rest().await, (vec![], None));

    // Followed logs go on until the container stops. The session is open
    // before the agent follows, so they are followed from the start: a
    // line written in between comes either way.
    let mut s = Session::open(&h, open("web-1", logs(true, None)))
        .await
        .unwrap();
    h.rt.log(APP, Output::Stdout, "three\n");
    for want in [
        Frame::Stdout(b"one\n".to_vec()),
        Frame::Stderr(b"two\n".to_vec()),
        Frame::Stdout(b"three\n".to_vec()),
    ] {
        assert_eq!(s.next().await.unwrap().unwrap(), want);
    }
    h.rt.exit(APP, 0);
    assert_eq!(s.rest().await, (vec![], None));
    // Within a time range, each line as a `line` frame with when it was
    // written: from a moment on, and before it; from a stopped container too.
    let ms = |t: std::time::SystemTime| {
        t.duration_since(std::time::UNIX_EPOCH).unwrap().as_millis() as i64
    };
    tokio::time::sleep(Duration::from_millis(20)).await;
    let split = ms(std::time::SystemTime::now());
    tokio::time::sleep(Duration::from_millis(20)).await;
    h.rt.log(APP, Output::Stdout, "four\n");
    let ranged = |since_ms, until_ms| {
        Action::Logs(pb::LogsOptions {
            since_ms,
            until_ms,
            times: true,
            ..Default::default()
        })
    };
    let lines = |frames: Vec<Frame>| -> Vec<(bool, String, i64)> {
        frames
            .into_iter()
            .map(|f| match f {
                Frame::Line(l) => (l.stderr, String::from_utf8(l.data).unwrap(), l.at_ms),
                other => panic!("a line frame, not {other:?}"),
            })
            .collect()
    };
    let mut s = Session::open(&h, open("web-1", ranged(Some(split), None)))
        .await
        .unwrap();
    let (after, end) = s.rest().await;
    assert_eq!(end, None);
    let after = lines(after);
    assert_eq!(after.len(), 1, "{after:?}");
    assert_eq!((after[0].0, after[0].1.as_str()), (false, "four\n"));
    assert!(after[0].2 >= split, "{after:?}");
    let mut s = Session::open(&h, open("web-1", ranged(None, Some(split))))
        .await
        .unwrap();
    let before: Vec<_> = lines(s.rest().await.0)
        .into_iter()
        .map(|(e, t, at)| {
            assert!(at > 0 && at < split, "{at}");
            (e, t)
        })
        .collect();
    assert_eq!(
        before,
        [
            (false, "one\n".to_owned()),
            (true, "two\n".to_owned()),
            (false, "three\n".to_owned()),
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finished_tasks_keep_their_output() {
    let h = Harness::new().await;
    h.rt.add_image("job:1");
    let key = h
        .task(
            "web-1",
            r#"
initContainers: [{ name: setup, image: "job:1" }]
containers: [{ name: app, image: "job:1" }]
restartPolicy: { condition: none }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    h.rt.log("shop_web-1_app", Output::Stdout, "done 1\ndone 2\n");
    h.rt.log("shop_web-1_app", Output::Stderr, "warned\n");
    h.rt.exit("shop_web-1_app", 0);
    h.wait_state(&key, TaskState::Complete).await;
    h.nothing_left().await;

    // By the task's name, or its owner's when nothing of it runs.
    for task in ["web-1", "web"] {
        let mut s = Session::open(&h, open(task, logs(false, None)))
            .await
            .unwrap();
        assert_eq!(
            s.rest().await,
            (
                vec![
                    Frame::Stdout(b"done 1\n".to_vec()),
                    Frame::Stdout(b"done 2\n".to_vec()),
                    Frame::Stderr(b"warned\n".to_vec()),
                ],
                None
            )
        );
    }
    let mut s = Session::open(&h, open("web-1", logs(true, Some(1))))
        .await
        .unwrap();
    assert_eq!(
        s.rest().await,
        (vec![Frame::Stderr(b"warned\n".to_vec())], None)
    );
    let mut setup = open("web-1", logs(false, None));
    setup.container = "setup".into();
    let mut s = Session::open(&h, setup).await.unwrap();
    assert_eq!(s.rest().await, (vec![], None));
    // Exec needs the pod.
    let refused = Session::open(&h, open("web-1", exec(&["ls"], false, false)))
        .await
        .err()
        .expect("refused");
    assert_eq!(refused.message(), "task web-1 is complete, not running");

    // The output goes with the task.
    let kept = h
        .logs_dir()
        .join(&h.store.get(&key).unwrap().unwrap().metadata.uid);
    assert!(kept.join("app").exists());
    h.delete(&key).await;
    eventually("output removed", || !kept.exists()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn output_asked_for_as_its_container_goes_is_read_from_what_was_kept() {
    let h = Harness::new().await;
    h.rt.add_image("job:1");
    let key = h
        .task(
            "web-1",
            r#"
containers: [{ name: app, image: "job:1" }]
restartPolicy: { condition: none }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    h.rt.log("shop_web-1_app", Output::Stdout, "done\n");
    // The teardown keeps the output, then cannot remove the container: it
    // is still listed, as while a teardown is between the two.
    h.rt.fail_removes(true);
    h.rt.exit("shop_web-1_app", 0);
    let uid = h.store.get(&key).unwrap().unwrap().metadata.uid;
    let kept = h.logs_dir().join(&uid).join("app");
    eventually("the output kept", || kept.exists()).await;
    assert!(h.rt.id_of("shop_web-1_app").is_some());
    // Removed after being listed, before its output is opened.
    h.rt.lose_logs_of("shop_web-1_app");
    let mut s = Session::open(&h, open("web-1", logs(false, None)))
        .await
        .unwrap();
    assert_eq!(
        s.rest().await,
        (vec![Frame::Stdout(b"done\n".to_vec())], None)
    );
    h.rt.fail_removes(false);
    h.wait_state(&key, TaskState::Complete).await;
}

/// Limits are on a container's jail before it starts, each time it does:
/// its first process runs within them.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn limits_hold_from_a_containers_first_process() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    let key = h
        .task(
            "app-1",
            r#"
initContainers: [{ name: setup, image: "app:1", resources: { limits: { maxproc: 8 } } }]
containers:
  - name: app
    image: "app:1"
    resources: { limits: { memory: 64Mi } }
restartPolicy: { condition: any, delay: 0s }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    let infra = h.rt.id_of("shop_app-1").unwrap();
    let setup = h.rt.id_of("shop_app-1_setup").unwrap();
    let app = h.rt.id_of("shop_app-1_app").unwrap();
    assert_eq!(
        h.rt.rules_at_start("shop_app-1_setup"),
        [format!("jail:{infra}.{setup}:maxproc:deny=8")]
    );
    let rule = format!("jail:{infra}.{app}:memoryuse:sigkill=67108864/process");
    assert_eq!(
        h.rt.rules_at_start("shop_app-1_app"),
        std::slice::from_ref(&rule)
    );

    // Lost meanwhile (removed by hand, say): set again before the restart.
    h.sys.rctl_remove_jail(&format!("{infra}.{app}")).unwrap();
    h.rt.exit("shop_app-1_app", 1);
    eventually("restarted", || h.status(&key).restarts >= 1).await;
    eventually("running again", || {
        h.running().contains(&"shop_app-1_app".to_owned())
    })
    .await;
    assert_eq!(h.rt.rules_at_start("shop_app-1_app"), [rule]);
}

/// A container stopped for failing its liveness probe failed, whatever
/// code it then exits with: restarted on failure, and the task failed once
/// its attempts are spent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_container_stopped_unhealthy_failed_though_it_exits_0() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    h.rt.stop_with("shop_app-1_app", 0);
    let key = h
        .task(
            "app-1",
            r#"
restartPolicy: { condition: on-failure, maxAttempts: 1, delay: 0s }
containers:
  - name: app
    image: "app:1"
    probes:
      liveness: { exec: { command: [/alive] }, period: 20ms, failureThreshold: 2 }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    h.rt.set_exec("shop_app-1_app", 1);
    let st = h.wait_state(&key, TaskState::Failed).await;
    assert_eq!(st.restarts, 1);
    assert!(st.message.contains("liveness"), "{}", st.message);
}

/// An unhealthy container leaves the endpoints as its stop begins, not
/// once its grace period is over; a stop that fails is tried again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unhealthy_container_is_unready_while_it_stops_and_stopped_in_the_end() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    // Liveness alone: no readiness probe to take it out first.
    let key = h
        .task(
            "app-1",
            r#"
restartPolicy: { condition: any, delay: 0s }
containers:
  - name: app
    image: "app:1"
    probes:
      liveness: { exec: { command: [/alive] }, period: 20ms, failureThreshold: 2 }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    eventually("ready", || h.status(&key).ready).await;

    h.rt.stop_slowly("shop_app-1_app", Duration::from_secs(3));
    h.rt.set_exec("shop_app-1_app", 1);
    let begun = tokio::time::Instant::now();
    eventually("not ready", || !h.status(&key).ready).await;
    assert!(
        begun.elapsed() < Duration::from_secs(2),
        "unready only after the stop"
    );
    eventually("restarted", || h.status(&key).restarts >= 1).await;
    h.rt.stop_slowly("shop_app-1_app", Duration::ZERO);
    h.rt.set_exec("shop_app-1_app", 0);
    eventually("ready after the restart", || h.status(&key).ready).await;

    // Its stop fails: it runs on, unready, until a stop goes through.
    h.rt.fail_stops_of("shop_app-1_app", true);
    let restarts = h.status(&key).restarts;
    h.rt.set_exec("shop_app-1_app", 1);
    eventually("not ready", || !h.status(&key).ready).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(h.status(&key).restarts, restarts);
    h.rt.fail_stops_of("shop_app-1_app", false);
    eventually("stopped and restarted", || {
        h.status(&key).restarts > restarts
    })
    .await;
}

/// A teardown that could not remove a container tries again, and then
/// still removes that container's limits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn limits_go_with_a_container_removed_on_a_later_try() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    h.rt.add_image("side:1");
    let key = h
        .task(
            "app-1",
            r#"
containers:
  - name: app
    image: "app:1"
    resources: { limits: { memory: 64Mi } }
  - name: side
    image: "side:1"
    resources: { limits: { maxproc: 8 } }
"#,
        )
        .await;
    h.wait_state(&key, TaskState::Running).await;
    assert_eq!(h.sys.rctl_rules().len(), 2);
    h.rt.fail_removes_of("shop_app-1_side", true);
    h.shut_down(&key).await;
    eventually("all but side removed", || {
        let left: Vec<String> = h.rt.containers().into_iter().map(|(n, ..)| n).collect();
        left == ["shop_app-1", "shop_app-1_side"]
    })
    .await;
    h.rt.fail_removes_of("shop_app-1_side", false);
    h.wait_state(&key, TaskState::Shutdown).await;
    assert!(h.rt.containers().is_empty());
    assert!(h.sys.rctl_rules().is_empty(), "{:?}", h.sys.rctl_rules());
}

/// A task whose start an agent restart found begun reports no address
/// another pod has, before its new start attaches it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pod_started_over_reports_no_address_of_anothers() {
    let mut h = Harness::new().await;
    h.rt.add_image("app:1");
    let pod = "containers: [{ name: app, image: \"app:1\" }]";
    let b = h.task("b-1", pod).await;
    let st = h.wait_state(&b, TaskState::Running).await;
    let ip = st.ip.clone().unwrap();

    // A's start went with the agent, before any container, and its status
    // names B's address.
    h.stop_agent().await;
    let a = h
        .task("a-1", "containers: [{ name: app, image: \"gone:1\" }]")
        .await;
    let mut o = h.store.get(&a).unwrap().unwrap();
    o.status = serde_json::json!({ "state": "preparing", "ip": ip });
    let uid = o.metadata.uid.clone();
    h.write(o, Precondition::None).await;
    std::fs::create_dir_all(h.files_dir().join(&uid)).unwrap();
    h.rt.fail_pulls_of("gone:1");
    h.start_agent();
    let st = h.wait_state(&a, TaskState::Failed).await;
    assert_ne!(st.ip.as_deref(), Some(ip.as_str()));
    let other = h.status(&b);
    assert_eq!(other.state, TaskState::Running);
    assert_eq!(other.ip.as_deref(), Some(ip.as_str()));
}

/// A volume used one node at a time, claimed by a start that failed before
/// attaching any of it, is let go of even if the first try fails.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_claim_a_failed_start_made_is_let_go_of_in_the_end() {
    let h = Harness::new().await;
    h.rt.add_image("app:1");
    // An iSCSI volume without its target: claimed, then refused.
    h.write(
        Object::new(
            Kind::Volume,
            "shop",
            "block",
            serde_json::json!({ "driver": "iscsi" }),
        ),
        Precondition::MustNotExist,
    )
    .await;
    h.fail_releases.store(1, Ordering::SeqCst);
    let pod = "containers: [{ name: app, image: \"app:1\", volumeMounts: [{ name: v, path: /v }] }]\n\
               volumes: [{ name: v, volume: { name: block } }]";
    let key = h.task("app-1", pod).await;
    let st = h.wait_state(&key, TaskState::Failed).await;
    assert!(st.message.contains("no iscsi section"), "{}", st.message);
    let node = || {
        let v = h
            .store
            .get(&ObjectKey::new(Kind::Volume, "shop", "block"))
            .unwrap()
            .unwrap();
        v.status["node"].as_str().unwrap_or_default().to_owned()
    };
    eventually("let go", || node().is_empty()).await;
}

/// A member of a replicated database: its plugin prepares it before its
/// container starts (waiting while it says to), is asked where it stands
/// while it runs, which goes with the heartbeats, and is promoted and
/// configured as its spec names it primary. Told to start again, the task
/// ends; refused for good at `prepare`, it fails saying why.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_database_member_is_prepared_tended_and_promoted_as_told() {
    use legion_api::replication::spi::Role;
    let h = Harness::new().await;
    h.rt.add_image("pg:17");
    // The plugin: prepare waits once, then succeeds; status says what the
    // promote has made it; configure may be told to ask for a restart.
    let state = Arc::new(std::sync::Mutex::new((0u32, Role::Replica, false)));
    let s = state.clone();
    h.rt.set_plugin(Arc::new(move |op: &str, _req: &[u8]| {
        let mut st = s.lock().unwrap();
        let fail = |code: &str, msg: &str| {
            (
                1,
                format!(r#"{{"error":{{"code":"{code}","message":"{msg}"}}}}"#),
                msg.to_owned(),
            )
        };
        match op {
            "prepare" => {
                st.0 += 1;
                if st.0 < 2 {
                    return fail("retry", "the primary is not up");
                }
                (0, r#"{"action":"cloned"}"#.into(), String::new())
            }
            "status" => (
                0,
                format!(
                    r#"{{"role":"{}","healthy":true,"position":{{"term":1,"offset":"42"}}}}"#,
                    st.1.as_str()
                ),
                String::new(),
            ),
            "promote" => {
                st.1 = Role::Primary;
                (0, "{}".into(), String::new())
            }
            "configure" if st.2 => fail("restart", "a primary told to follow"),
            _ => (0, "{}".into(), String::new()),
        }
    }));
    let pod = r#"containers: [{ name: pg, image: "pg:17" }]"#;
    let told = |role: Role, epoch: u64| {
        serde_json::json!({
            "config": { "command": ["/usr/local/bin/repl"] },
            "epoch": epoch,
            "role": role.as_str(),
            "topology": { "members": [{ "member": "pg-0" }, { "member": "pg-1" }] }
        })
    };
    let member = serde_json::json!({
        "service": "pg", "stateful": true, "replication": told(Role::Replica, 1)
    });
    let key = h.task_with("shop", "pg-1", pod, member).await;
    let set = |role: Role, epoch: u64| {
        let key = key.clone();
        let h = &h;
        async move {
            let mut o = h.store.get(&key).unwrap().unwrap();
            o.spec["replication"] = told(role, epoch);
            let v = o.metadata.version;
            h.write(o, Precondition::Version(v)).await;
        }
    };
    h.wait_state(&key, TaskState::Running).await;
    let calls = h.rt.plugin_calls();
    let prepares: Vec<_> = calls.iter().filter(|c| c.1 == "prepare").collect();
    assert_eq!(prepares.len(), 2, "waited once: {calls:?}");
    assert_eq!(prepares[0].0, "shop_pg-1_pg.prepare");
    let req: serde_json::Value = serde_json::from_slice(&prepares[0].2).unwrap();
    assert_eq!(req["role"], "replica");
    assert_eq!(req["self"]["member"], "pg-1");
    assert_eq!(req["spiVersion"], "1");

    // Running: asked where it stands, which the heartbeats carry.
    eventually("its status reported", || {
        h.members.lock().unwrap().iter().any(|m| {
            m.task == "shop/pg-1"
                && m.status.as_ref().is_some_and(|s| s.role == Role::Replica)
                && m.applied == 1
        })
    })
    .await;
    assert!(h.rt.plugin_calls().iter().any(|c| c.1 == "configure"));

    // Named primary: promoted, then configured for the new epoch.
    set(Role::Primary, 2).await;
    eventually("promoted", || {
        h.members
            .lock()
            .unwrap()
            .iter()
            .any(|m| m.status.as_ref().is_some_and(|s| s.role == Role::Primary) && m.applied == 2)
    })
    .await;
    assert_eq!(
        h.rt.plugin_calls()
            .iter()
            .filter(|c| c.1 == "promote")
            .count(),
        1,
        "promoted once"
    );

    // A topology it can only follow by starting again: the task ends.
    state.lock().unwrap().2 = true;
    set(Role::Replica, 3).await;
    let st = h.wait_state(&key, TaskState::Failed).await;
    assert!(
        st.message.contains("a primary told to follow"),
        "{}",
        st.message
    );
    eventually("its report gone", || {
        !h.members
            .lock()
            .unwrap()
            .iter()
            .any(|m| m.task == "shop/pg-1")
    })
    .await;
    h.nothing_left().await;

    // Refused at prepare: it fails, saying why.
    h.rt.set_plugin(Arc::new(|op: &str, _| match op {
        "prepare" => (
            1,
            r#"{"error":{"code":"diverged","message":"another database"}}"#.into(),
            String::new(),
        ),
        _ => (0, "{}".into(), String::new()),
    }));
    let member = serde_json::json!({
        "service": "pg", "stateful": true, "replication": told(Role::Replica, 3)
    });
    let key = h.task_with("shop", "pg-2", pod, member).await;
    let st = h.wait_state(&key, TaskState::Failed).await;
    assert!(
        st.message.contains("diverged: another database"),
        "{}",
        st.message
    );
    assert!(st.message.contains("reclone"), "{}", st.message);
    h.nothing_left().await;
}

/// A member told its primary while its pod was still being made (the agent
/// back, an incomplete pod left that it could not remove yet) prepares with
/// that topology. The worker dropped the news while it waited to remove
/// the pod, and the agent tells each change once, so the member prepared
/// for good with the topology before: "no primary named yet" (seen
/// 2026-12-03, after a failover named the other member primary).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_told_its_primary_while_its_pod_is_made_prepares_with_it() {
    use legion_api::replication::spi::Role;
    let mut h = Harness::new().await;
    h.rt.add_image("pg:17");
    // prepare waits, saying how far its data goes, until a primary is named.
    h.rt.set_plugin(Arc::new(|op: &str, req: &[u8]| {
        let req: serde_json::Value = serde_json::from_slice(req).unwrap_or_default();
        match op {
            "prepare" if req["topology"]["primary"].is_null() => (
                1,
                r#"{"error":{"code":"retry","message":"no primary named yet"},"position":{"term":1,"offset":"42"}}"#.into(),
                String::new(),
            ),
            "status" => (
                0,
                r#"{"role":"replica","healthy":true,"position":{"term":2,"offset":"50"}}"#.into(),
                String::new(),
            ),
            _ => (0, "{}".into(), String::new()),
        }
    }));
    let told = |epoch: u64, primary: bool| {
        let mut t = serde_json::json!({
            "config": { "command": ["/usr/local/bin/repl"] },
            "epoch": epoch,
            "role": Role::Replica.as_str(),
            "topology": { "members": [{ "member": "pg-0" }, { "member": "pg-1" }] }
        });
        if primary {
            t["topology"]["primary"] = serde_json::json!({ "member": "pg-0" });
        }
        t
    };
    let pod = r#"containers: [{ name: pg, image: "pg:17" }]"#;
    let member = serde_json::json!({
        "service": "pg", "stateful": true, "replication": told(1, true)
    });
    let key = h.task_with("shop", "pg-1", pod, member).await;
    h.wait_state(&key, TaskState::Running).await;

    // The agent back finds the pod incomplete and cannot remove it yet; a
    // failover under way tells the member no primary.
    h.stop_agent().await;
    {
        let mut o = h.store.get(&key).unwrap().unwrap();
        o.spec["replication"] = told(2, false);
        let v = o.metadata.version;
        h.write(o, Precondition::Version(v)).await;
    }
    h.rt.unstart("shop_pg-1_pg");
    h.rt.fail_removes(true);
    h.start_agent();
    tokio::time::sleep(Duration::from_millis(500)).await;
    // Named meanwhile, while the old pod is still in the way.
    {
        let mut o = h.store.get(&key).unwrap().unwrap();
        o.spec["replication"] = told(3, true);
        let v = o.metadata.version;
        h.write(o, Precondition::Version(v)).await;
    }
    tokio::time::sleep(Duration::from_millis(1500)).await;
    h.rt.fail_removes(false);
    eventually("prepared with the primary named", || {
        h.rt.plugin_calls().iter().any(|c| {
            let req: serde_json::Value = serde_json::from_slice(&c.2).unwrap_or_default();
            c.1 == "prepare" && req["epoch"] == 3 && req["topology"]["primary"]["member"] == "pg-0"
        })
    })
    .await;
    h.wait_state(&key, TaskState::Running).await;
}

/// A member waiting to start says how far its data goes, as its plugin
/// said, so a failover can choose it; once it runs, its status takes over.
/// A long `prepare` (a database copied or rewound for an hour) says how
/// far it has come: the plugin's last progress line is the task's status.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_preparing_shows_how_far_its_copy_has_come() {
    use legion_agent::fake::PLUGIN_RUNS_ON;
    use legion_api::replication::spi::Role;
    let h = Harness::new().await;
    h.rt.add_image("pg:17");
    h.rt.set_plugin(Arc::new(|op: &str, _req: &[u8]| match op {
        "prepare" => (
            PLUGIN_RUNS_ON,
            String::new(),
            "pg_rewind: reading source file list\nprogress: pg_rewind: 10/40 kB (25%) copied\nprogress: pg_rewind: 20/40 kB (50%) copied\n"
            .into(),
        ),
        "status" => (
            0,
            r#"{"role":"replica","healthy":true,"position":{"term":2,"offset":"50"}}"#.into(),
            String::new(),
        ),
        _ => (0, "{}".into(), String::new()),
    }));
    let pod = r#"containers: [{ name: pg, image: "pg:17" }]"#;
    let member = serde_json::json!({
        "service": "pg", "stateful": true, "replication": {
            "config": { "command": ["/usr/local/bin/repl"] },
            "epoch": 1,
            "role": Role::Replica.as_str(),
            "topology": { "members": [{ "member": "pg-0" }, { "member": "pg-1" }], "primary": { "member": "pg-0" } }
        }
    });
    let key = h.task_with("shop", "pg-1", pod, member).await;
    eventually("the copy's progress shown", || {
        let st = h.status(&key);
        st.state == TaskState::Starting
            && st.message == "replication: preparing as replica: pg_rewind: 20/40 kB (50%) copied"
    })
    .await;

    let (name, _, _) =
        h.rt.plugin_calls()
            .into_iter()
            .find(|(_, op, _)| op == "prepare")
            .expect("prepare ran");
    h.rt.exit(&name, 0);
    h.wait_state(&key, TaskState::Running).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_member_waiting_to_start_reports_how_far_its_data_goes() {
    use legion_api::replication::spi::Role;
    let h = Harness::new().await;
    h.rt.add_image("pg:17");
    h.rt.set_plugin(Arc::new(|op: &str, req: &[u8]| {
        let req: serde_json::Value = serde_json::from_slice(req).unwrap_or_default();
        match op {
            "prepare" if req["topology"]["primary"].is_null() => (
                1,
                r#"{"error":{"code":"retry","message":"no primary named yet"},"position":{"term":1,"offset":"42"}}"#.into(),
                String::new(),
            ),
            "status" => (
                0,
                r#"{"role":"replica","healthy":true,"position":{"term":2,"offset":"50"}}"#.into(),
                String::new(),
            ),
            _ => (0, "{}".into(), String::new()),
        }
    }));
    let told = |primary: bool| {
        let mut t = serde_json::json!({
            "config": { "command": ["/usr/local/bin/repl"] },
            "epoch": 1,
            "role": Role::Replica.as_str(),
            "topology": { "members": [{ "member": "pg-0" }, { "member": "pg-1" }] }
        });
        if primary {
            t["topology"]["primary"] = serde_json::json!({ "member": "pg-0" });
        }
        t
    };
    let pod = r#"containers: [{ name: pg, image: "pg:17" }]"#;
    let member = serde_json::json!({
        "service": "pg", "stateful": true, "replication": told(false)
    });
    let key = h.task_with("shop", "pg-1", pod, member).await;
    eventually("its data's position reported while it waits", || {
        h.members.lock().unwrap().iter().any(|m| {
            m.task == "shop/pg-1"
                && m.code == "retry"
                && m.status.as_ref().is_some_and(|s| {
                    s.role == Role::Unknown
                        && !s.healthy
                        && s.position.is_some_and(|p| p.term == 1 && p.offset == 42)
                })
        })
    })
    .await;

    let mut o = h.store.get(&key).unwrap().unwrap();
    o.spec["replication"] = told(true);
    let v = o.metadata.version;
    h.write(o, Precondition::Version(v)).await;
    h.wait_state(&key, TaskState::Running).await;
    eventually("its status reported once it runs", || {
        h.members.lock().unwrap().iter().any(|m| {
            m.task == "shop/pg-1"
                && m.status
                    .as_ref()
                    .is_some_and(|s| s.role == Role::Replica && s.healthy)
        })
    })
    .await;
}
