//! Managers over real gRPC on localhost.

use std::time::Duration;

use legion_api::dispatch::{Assignment, Peer, ServiceEndpoints};
use legion_manager::{
    Credentials, Manager, ManagerConfig, Tls, client_config, default_raft_config,
};
use legion_pki::{CERT_LIFETIME, Ca, Identity, Role};
use legion_proto::v1::cluster_client::ClusterClient;
use legion_proto::v1::dispatcher_client::DispatcherClient;
use legion_proto::v1::objects_client::ObjectsClient;
use legion_proto::v1::pods_client::PodsClient;
use legion_proto::v1::session_frame::Frame;
use legion_proto::v1::session_open::Action;
use legion_proto::v1::{
    ApplyRequest, ApplyResult, AssignmentsRequest, ClaimVolumeRequest, DataRequest, DeleteRequest,
    EndpointsRequest, HeartbeatRequest, InitRequest, JoinTokenRequest, ListRequest, Object,
    ObjectRef, PeersRequest, RegisterRequest, RenewRequest, ReportRequest, StatusRequest,
    WatchRequest, watch_event,
};
use legion_proto::v1::{ExecOptions, LogsOptions, SessionFrame, SessionOpen};
use legion_store::Store;
use openraft::BasicNode;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tonic::Code;
use tonic::transport::{Channel, ClientTlsConfig};

/// Short, so node-down detection is quick to test.
const HEARTBEAT: Duration = Duration::from_millis(200);
const STEADY: Duration = Duration::from_secs(600);

struct Running {
    addr: String,
    /// Admin credentials, when the manager runs with TLS.
    tls: Option<ClientTlsConfig>,
    /// The manager's own, which it serves with.
    credentials: Option<std::sync::Arc<Credentials>>,
    store: Store,
    metrics: legion_manager::metrics::ManagerMetrics,
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
    _dir: TempDir,
}

impl Running {
    async fn start() -> Running {
        Running::start_with(None).await
    }

    /// With `ca`, the manager has a certificate from it and requires one.
    async fn start_with(ca: Option<&Ca>) -> Running {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_test_writer()
            .try_init();
        let dir = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let tls = ca.map(|ca| {
            let node = ca
                .issue(
                    &Identity::new(&manager_name(&addr), Role::Manager),
                    CERT_LIFETIME,
                )
                .unwrap();
            Tls {
                ca_pem: ca.cert_pem().into(),
                cert_pem: node.cert_pem,
                key_pem: node.key_pem,
                ca_key_pem: Some(ca.key_pem().into()),
            }
        });
        let admin = ca.map(|ca| creds(ca, "admin", Role::Admin));
        Running::serve(dir, listener, tls, admin).await
    }

    /// A fresh manager that joins the cluster at `via` with `token`.
    async fn join(via: &str, token: &str, name: &str, admin: ClientTlsConfig) -> Running {
        let dir = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let id = legion_manager::node_id(dir.path()).unwrap();
        let joined = legion_manager::join(via, token, name, id, &addr)
            .await
            .unwrap();
        assert_eq!(joined.role, Role::Manager);
        let m = Running::serve(dir, listener, Some(joined.tls), Some(admin)).await;
        // Until the leader's first message reaches it, a new manager knows
        // of no cluster and refuses requests as one never initialised.
        until_within(
            "the joined manager knows the leader",
            Duration::from_secs(30),
            || m.store.raft.metrics().borrow().current_leader.is_some(),
        )
        .await;
        m
    }

    /// A fresh manager that joins at `via` as this build, then serves as
    /// one speaking `protocol`: one upgraded since it joined.
    async fn join_then_serve_as(
        via: &str,
        token: &str,
        name: &str,
        admin: ClientTlsConfig,
        protocol: legion_api::protocol::Protocol,
    ) -> Running {
        let dir = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let id = legion_manager::node_id(dir.path()).unwrap();
        let joined = legion_manager::join(via, token, name, id, &addr)
            .await
            .unwrap();
        let config = ManagerConfig {
            raft: Running::quick_raft(),
            tls: Some(joined.tls),
            heartbeat: HEARTBEAT,
            registry_loopback: true,
            protocol,
            ..ManagerConfig::new(dir.path(), &addr)
        };
        Running::serve_config(dir, listener, config, Some(admin)).await
    }

    /// With nodes that stay up however long the host stalls, for tests that
    /// are not about nodes going down: on [`HEARTBEAT`], one busy moment
    /// orphans their tasks.
    async fn start_steady() -> Running {
        let dir = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let raft = Running::quick_raft();
        Running::serve_timed(dir, listener, None, None, raft, STEADY).await
    }

    /// With the Raft timing of a real cluster rather than the tests' quick
    /// one, for calls that take longer than its heartbeat.
    async fn start_real_timing() -> Running {
        let _ = tracing_subscriber::fmt()
            .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
            .with_test_writer()
            .try_init();
        let dir = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        Running::serve_with(dir, listener, None, None, default_raft_config()).await
    }

    async fn serve(
        dir: TempDir,
        listener: TcpListener,
        tls: Option<Tls>,
        admin: Option<ClientTlsConfig>,
    ) -> Running {
        Running::serve_with(dir, listener, tls, admin, Running::quick_raft()).await
    }

    fn quick_raft() -> openraft::Config {
        openraft::Config {
            heartbeat_interval: 200,
            election_timeout_min: 1500,
            election_timeout_max: 3000,
            ..default_raft_config()
        }
    }

    async fn serve_with(
        dir: TempDir,
        listener: TcpListener,
        tls: Option<Tls>,
        admin: Option<ClientTlsConfig>,
        raft: openraft::Config,
    ) -> Running {
        Running::serve_timed(dir, listener, tls, admin, raft, HEARTBEAT).await
    }

    async fn serve_timed(
        dir: TempDir,
        listener: TcpListener,
        tls: Option<Tls>,
        admin: Option<ClientTlsConfig>,
        raft: openraft::Config,
        heartbeat: Duration,
    ) -> Running {
        let addr = listener.local_addr().unwrap().to_string();
        let config = ManagerConfig {
            raft,
            tls,
            heartbeat,
            registry_loopback: true,
            name: manager_name(&addr),
            ..ManagerConfig::new(dir.path(), &addr)
        };
        Running::serve_config(dir, listener, config, admin).await
    }

    /// Serves `config` (its address is the listener's).
    async fn serve_config(
        dir: TempDir,
        listener: TcpListener,
        config: ManagerConfig,
        admin: Option<ClientTlsConfig>,
    ) -> Running {
        let addr = listener.local_addr().unwrap().to_string();
        let manager = Manager::open(config).await.unwrap();
        let store = manager.store().clone();
        let metrics = manager.metrics();
        let credentials = manager.credentials();
        let (stop, stopped) = oneshot::channel();
        let task = tokio::spawn(async move {
            manager
                .serve(listener, async {
                    let _ = stopped.await;
                })
                .await
                .unwrap();
        });
        Running {
            addr,
            tls: admin,
            credentials,
            store,
            metrics,
            stop: Some(stop),
            task,
            _dir: dir,
        }
    }

    async fn channel(
        &self,
        tls: Option<&ClientTlsConfig>,
    ) -> Result<Channel, tonic::transport::Error> {
        match tls {
            Some(tls) => {
                Channel::from_shared(format!("https://{}", self.addr))
                    .unwrap()
                    .tls_config(tls.clone())?
                    .connect()
                    .await
            }
            None => {
                Channel::from_shared(format!("http://{}", self.addr))
                    .unwrap()
                    .connect()
                    .await
            }
        }
    }

    async fn objects(&self) -> ObjectsClient<Channel> {
        ObjectsClient::new(self.channel(self.tls.as_ref()).await.unwrap())
    }

    async fn cluster(&self) -> ClusterClient<Channel> {
        ClusterClient::new(self.channel(self.tls.as_ref()).await.unwrap())
    }

    async fn stop(self) {
        self.stop_keeping().await;
    }

    /// Stops the manager and hands back its data directory.
    async fn stop_keeping(mut self) -> TempDir {
        drop(self.store);
        self.stop.take().unwrap().send(()).unwrap();
        self.task.await.unwrap();
        self._dir
    }
}

fn service(name: &str, replicas: u64) -> Object {
    Object {
        kind: "Service".into(),
        name: name.into(),
        spec_json: format!(
            r#"{{"replicas":{replicas},"pod":{{"containers":[{{"name":"web","image":"web:1"}}]}}}}"#
        )
        .into_bytes(),
        ..Default::default()
    }
}

fn apply(object: Object) -> ApplyRequest {
    ApplyRequest {
        object: Some(object),
        ..Default::default()
    }
}

/// Retries while the cluster settles (leader election, forwarding target).
async fn eventually<T, F, Fut>(f: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, tonic::Status>>,
{
    eventually_within(Duration::from_secs(10), f).await
}

/// [`eventually`], for up to `wait`.
async fn eventually_within<T, F, Fut>(wait: Duration, mut f: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, tonic::Status>>,
{
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        match f().await {
            Ok(v) => return v,
            Err(s) if s.code() == Code::Unavailable && tokio::time::Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(s) => panic!("{s}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn single_manager_crud_and_watch() {
    let m = Running::start().await;
    let mut api = m.objects().await;

    // Nothing works before init.
    let err = api.apply(apply(service("web", 1))).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition);

    let status = m
        .cluster()
        .await
        .init(InitRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(status.state, "Leader");
    assert_eq!(status.members.len(), 1);
    let again = m.cluster().await.init(InitRequest {}).await.unwrap_err();
    assert_eq!(again.code(), Code::AlreadyExists);

    let created = api
        .apply(apply(service("web", 1)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(created.result(), ApplyResult::Created);
    let web = created.object.unwrap();
    assert_eq!((web.namespace.as_str(), web.generation), ("default", 1));

    let same = api
        .apply(apply(service("web", 1)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(same.result(), ApplyResult::Unchanged);

    // Restarted (`legion restart` writes `pod.restartedAt`), the manifest
    // applied again, which never holds it, changes nothing: dropped, every
    // task would be replaced once more.
    api.apply(apply(service("restarted", 1))).await.unwrap();
    let mut restarted = service("restarted", 1);
    restarted.spec_json = br#"{"replicas":1,"pod":{"containers":[{"name":"web","image":"web:1"}],"restartedAt":"2026-12-04T02:35:06Z"}}"#.to_vec();
    let r = api.apply(apply(restarted)).await.unwrap().into_inner();
    assert_eq!(r.result(), ApplyResult::Updated);
    let again = api
        .apply(apply(service("restarted", 1)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(again.result(), ApplyResult::Unchanged);
    let kept: serde_json::Value = serde_json::from_slice(&again.object.unwrap().spec_json).unwrap();
    assert_eq!(kept["pod"]["restartedAt"], "2026-12-04T02:35:06Z", "{kept}");
    api.delete(DeleteRequest {
        r#ref: Some(ObjectRef {
            kind: "Service".into(),
            namespace: "default".into(),
            name: "restarted".into(),
        }),
        ..Default::default()
    })
    .await
    .unwrap();

    // Status is the cluster's: what a caller sends with an object is dropped.
    let mut forged = service("forged", 1);
    forged.status_json = br#"{"update":{"state":"completed"}}"#.to_vec();
    api.apply(apply(forged)).await.unwrap();
    let key = legion_api::ObjectKey::new(legion_api::Kind::Service, "default", "forged");
    // The Service controller may write a status of its own meanwhile; the
    // forged update is never part of it.
    let status = m.store.get(&key).unwrap().unwrap().status;
    assert!(status.get("update").is_none(), "{status}");
    api.delete(DeleteRequest {
        r#ref: Some(ObjectRef {
            kind: "Service".into(),
            namespace: "default".into(),
            name: "forged".into(),
        }),
        expected_version: None,
        with_contents: false,
    })
    .await
    .unwrap();

    // Invalid specs are rejected with the field at fault.
    let mut bad = service("web", 1);
    bad.spec_json = br#"{"pod":{"containers":[{"name":"web"}]}}"#.to_vec();
    let err = api.apply(apply(bad)).await.unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(
        err.message()
            .contains("spec.pod.containers[0]: missing field `image`"),
        "{}",
        err.message()
    );

    // A dry run reports the change without making it.
    let dry = api
        .apply(ApplyRequest {
            object: Some(service("web", 2)),
            dry_run: true,
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(dry.result(), ApplyResult::Updated);
    let dry_spec: serde_json::Value =
        serde_json::from_slice(&dry.object.unwrap().spec_json).unwrap();
    assert_eq!(dry_spec["replicas"], 2);

    let listing = api
        .list(ListRequest {
            kind: "Service".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(listing.objects.len(), 1);
    let mut events = api
        .watch(WatchRequest {
            kind: "Service".into(),
            from_version: listing.version,
        })
        .await
        .unwrap()
        .into_inner();

    let updated = api
        .apply(apply(service("web", 3)))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(updated.result(), ApplyResult::Updated);
    assert_eq!(updated.object.as_ref().unwrap().generation, 2);

    // A stale expected version is rejected.
    let stale = api
        .apply(ApplyRequest {
            object: Some(service("web", 4)),
            expected_version: Some(web.version),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(stale.code(), Code::Aborted);
    let web_ref = ObjectRef {
        kind: "Service".into(),
        namespace: String::new(),
        name: "web".into(),
    };
    let got = api.get(web_ref.clone()).await.unwrap().into_inner();
    let spec: serde_json::Value = serde_json::from_slice(&got.spec_json).unwrap();
    assert_eq!(spec["replicas"], 3);
    // Stored with defaults filled in.
    assert_eq!(spec["pod"]["restartPolicy"]["condition"], "any");
    api.delete(DeleteRequest {
        r#ref: Some(web_ref.clone()),
        expected_version: None,
        with_contents: false,
    })
    .await
    .unwrap();
    assert_eq!(api.get(web_ref).await.unwrap_err().code(), Code::NotFound);

    let ev = events.message().await.unwrap().unwrap();
    assert_eq!(ev.r#type(), watch_event::Type::Put);
    assert_eq!(ev.object.unwrap().generation, 2);
    // The Service controller may write the status in between: same
    // generation, then the delete.
    loop {
        let ev = events.message().await.unwrap().unwrap();
        if ev.r#type() == watch_event::Type::Delete {
            break;
        }
        assert_eq!(ev.r#type(), watch_event::Type::Put);
        assert_eq!(ev.object.unwrap().generation, 2, "a status write");
    }

    // Version 0: made only, never written over.
    let made_only = |name: &str, replicas| ApplyRequest {
        object: Some(service(name, replicas)),
        expected_version: Some(0),
        ..Default::default()
    };
    let made = api.apply(made_only("api", 1)).await.unwrap().into_inner();
    assert_eq!(made.result(), ApplyResult::Created);
    let over = api.apply(made_only("api", 2)).await.unwrap_err();
    assert_eq!(over.code(), Code::Aborted, "{over}");
    api.delete(DeleteRequest {
        r#ref: Some(ObjectRef {
            kind: "Service".into(),
            namespace: String::new(),
            name: "api".into(),
        }),
        expected_version: None,
        with_contents: false,
    })
    .await
    .unwrap();

    // Bad input.
    let task = Object {
        kind: "Task".into(),
        name: "t".into(),
        ..Default::default()
    };
    assert_eq!(
        api.apply(apply(task)).await.unwrap_err().code(),
        Code::InvalidArgument
    );
    assert_eq!(
        api.apply(apply(service("Bad_Name", 1)))
            .await
            .unwrap_err()
            .code(),
        Code::InvalidArgument
    );

    m.stop().await;
}

/// Client credentials from `ca`.
fn creds(ca: &Ca, name: &str, role: Role) -> ClientTlsConfig {
    let issued = ca.issue(&Identity::new(name, role), CERT_LIFETIME).unwrap();
    client_config(ca.cert_pem(), &issued.cert_pem, &issued.key_pem)
}

/// Makes `managers[0]` the first member and the others voters. Leadership
/// can move on a busy host as the cluster forms, so each change goes to
/// whichever manager takes it.
async fn form_cluster(managers: &[Running]) {
    managers[0]
        .cluster()
        .await
        .init(InitRequest {})
        .await
        .unwrap();
    let mut ids = Vec::new();
    for m in managers {
        let id = m
            .cluster()
            .await
            .status(StatusRequest {})
            .await
            .unwrap()
            .into_inner()
            .node_id;
        ids.push(id);
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    for (m, id) in managers.iter().zip(&ids).skip(1) {
        let node = BasicNode {
            addr: m.addr.clone(),
        };
        'added: loop {
            for leader in managers {
                match leader.store.raft.add_learner(*id, node.clone(), true).await {
                    Ok(_) => break 'added,
                    Err(e) => assert!(tokio::time::Instant::now() < deadline, "{e}"),
                }
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    'changed: loop {
        for leader in managers {
            match leader
                .store
                .raft
                .change_membership(ids.clone(), false)
                .await
            {
                Ok(_) => break 'changed,
                Err(e) => assert!(tokio::time::Instant::now() < deadline, "{e}"),
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // Every manager knows the cluster before the test talks to it: one
    // that has not yet heard the membership says it is in none.
    for m in managers {
        m.store
            .raft
            .wait(Some(Duration::from_secs(10)))
            .metrics(
                |x| {
                    x.current_leader.is_some()
                        && x.membership_config.membership().voter_ids().count() == ids.len()
                },
                "know the leader and every voter",
            )
            .await
            .unwrap();
    }
}

/// A log of objects near the size limit, more of them than one message
/// holds: a manager that joins later still catches up, in smaller batches.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_new_manager_catches_up_on_a_log_of_large_objects() {
    let first = Running::start_real_timing().await;
    form_cluster(std::slice::from_ref(&first)).await;
    let api = first.objects().await;
    let text = "x".repeat(500_000);
    let mut writes = tokio::task::JoinSet::new();
    // A few at a time: it's the log that is under test, and 70 MB at once on
    // a busy host outlasts the commit timeout.
    let limit = std::sync::Arc::new(tokio::sync::Semaphore::new(8));
    for n in 0..140 {
        let config = Object {
            kind: "Config".into(),
            name: format!("big{n}"),
            spec_json: serde_json::to_vec(&serde_json::json!({ "text": text })).unwrap(),
            ..Default::default()
        };
        let api = api.clone();
        let limit = limit.clone();
        writes.spawn(async move {
            let _turn = limit.acquire_owned().await.unwrap();
            eventually(|| {
                let mut api = api.clone();
                let config = config.clone();
                async move { api.apply(apply(config)).await }
            })
            .await
        });
    }
    while let Some(written) = writes.join_next().await {
        written.unwrap();
    }
    let second = Running::start_real_timing().await;
    let id = second
        .cluster()
        .await
        .status(StatusRequest {})
        .await
        .unwrap()
        .into_inner()
        .node_id;
    let leader = first.store.raft.clone();
    tokio::time::timeout(
        Duration::from_secs(60),
        leader.add_learner(
            id,
            BasicNode {
                addr: second.addr.clone(),
            },
            true,
        ),
    )
    .await
    .expect("the learner catches up")
    .unwrap();
    let applied = leader.metrics().borrow().last_applied;
    let mut caught_up = second.store.raft.metrics();
    // Some 70 MB to apply, which an emulated host takes minutes over: it is
    // stuck only if it gets no further.
    let mut so_far = caught_up.borrow().last_applied;
    while so_far < applied {
        so_far = tokio::time::timeout(
            Duration::from_secs(120),
            caught_up.wait_for(|m| m.last_applied > so_far),
        )
        .await
        .unwrap_or_else(|_| panic!("the learner stuck at {so_far:?} of {applied:?}"))
        .unwrap()
        .last_applied;
    }
    let key = legion_api::ObjectKey::new(legion_api::Kind::Config, "default", "big139");
    assert!(second.store.get(&key).unwrap().is_some());
    drop(leader);
    drop(caught_up);
    second.stop().await;
    first.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn three_managers_forward_and_fail_over() {
    let mut managers = Vec::new();
    for _ in 0..3 {
        managers.push(Running::start().await);
    }
    form_cluster(&managers).await;
    let leader_raft = managers[0].store.raft.clone();

    // Writes through a follower are forwarded to the leader. On a slow host
    // (the emulated CI runner) leadership can still move here, which the API
    // reports as retryable.
    let follower = managers[2].objects().await;
    for n in 0..20 {
        eventually(|| {
            let mut follower = follower.clone();
            async move { follower.apply(apply(service(&format!("s{n}"), 1))).await }
        })
        .await;
    }
    let status = managers[2]
        .cluster()
        .await
        .status(StatusRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(status.members.iter().filter(|m| m.voter).count(), 3);

    // Stop the leader; the survivors elect a new one and keep serving.
    let old = managers.remove(0);
    drop(leader_raft);
    old.stop().await;
    let api = managers[0].objects().await;
    eventually(|| {
        let mut api = api.clone();
        async move { api.apply(apply(service("after", 1))).await }
    })
    .await;
    let listing = eventually(|| {
        let mut api = api.clone();
        async move {
            api.list(ListRequest {
                kind: "Service".into(),
                ..Default::default()
            })
            .await
        }
    })
    .await
    .into_inner();
    assert_eq!(listing.objects.len(), 21);
    eventually(|| {
        let mut api = api.clone();
        async move {
            api.get(ObjectRef {
                kind: "Service".into(),
                namespace: "default".into(),
                name: "s19".into(),
            })
            .await
        }
    })
    .await;

    for m in managers {
        m.stop().await;
    }
}

/// What tasks used is kept 30 days in a file of each manager's own (CONSOLE.md,
/// phase 12): a week kept by the first manager alone is copied by the
/// others within a minute or two, so the next leader answers for it once
/// the one that led is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_weeks_usage_outlives_a_change_of_leader() {
    const MIN: i64 = 60_000;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as i64;
    // A week, every 15 minutes, as the file has it once compacted.
    let first = (now - 7 * 24 * 60 * MIN).div_euclid(15 * MIN) * 15 * MIN + 15 * MIN;
    let mut lines = String::new();
    let mut at = first;
    while at < now - MIN {
        lines.push_str(
            &serde_json::json!({
                "k": "t/default/seed-1-1", "n": "w1", "s": "seed", "t": at,
                "v": [5.0, 64.0 * 1024.0 * 1024.0],
            })
            .to_string(),
        );
        lines.push('\n');
        at += 15 * MIN;
    }
    let kept = lines.lines().count();
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(dir.path().join("usage-history.jsonl"), lines).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut managers = vec![Running::serve(dir, listener, None, None).await];
    for _ in 0..2 {
        managers.push(Running::start().await);
    }
    form_cluster(&managers).await;

    // Each copies the week, on the minute.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(150);
    for (i, m) in managers.iter().enumerate() {
        let mut c = m.cluster().await;
        loop {
            let json = c
                .usage_archive(legion_proto::v1::UsageArchiveRequest { since_ms: i64::MIN })
                .await
                .unwrap()
                .into_inner()
                .entries_json;
            let entries: Vec<serde_json::Value> = serde_json::from_slice(&json).unwrap();
            let has = entries
                .iter()
                .filter(|e| e["k"] == "t/default/seed-1-1")
                .count();
            if has == kept {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "manager {i} has {has} of the week's {kept} samples"
            );
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    // The leader stopped; the next answers for the week.
    let mut leader = None;
    for (i, m) in managers.iter().enumerate() {
        let id = m
            .cluster()
            .await
            .status(StatusRequest {})
            .await
            .unwrap()
            .into_inner()
            .node_id;
        if m.store.raft.metrics().borrow().current_leader == Some(id) {
            leader = Some(i);
        }
    }
    let old = managers.remove(leader.expect("a leader"));
    old.stop().await;
    let c = managers[0].cluster().await;
    let r = eventually(|| {
        let mut c = c.clone();
        async move {
            c.usage_history(legion_proto::v1::UsageHistoryRequest {
                range_ms: 7 * 24 * 60 * MIN,
                ..Default::default()
            })
            .await
        }
    })
    .await
    .into_inner();
    assert_eq!(r.step_ms, 15 * MIN);
    let seed = r
        .tasks
        .iter()
        .find(|t| t.task == "seed-1-1")
        .unwrap_or_else(|| panic!("the week, from the next leader: {:?}", r.tasks));
    assert_eq!(seed.service, "seed");
    assert_eq!(seed.node, "w1");
    let span = seed.samples.last().unwrap().at_ms - seed.samples[0].at_ms;
    assert!(span > 6 * 24 * 60 * MIN + 23 * 60 * MIN, "{span} ms");
    assert!(seed.samples.iter().all(|s| s.cpu_percent == 5.0));
    // An hour, as before: the leader's own samples, none of them yet.
    let r = c
        .clone()
        .usage_history(legion_proto::v1::UsageHistoryRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(r.step_ms, 15_000);
    // Further back than kept is refused.
    let refused = c
        .clone()
        .usage_history(legion_proto::v1::UsageHistoryRequest {
            range_ms: 31 * 24 * 60 * MIN,
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
    for m in managers {
        m.stop().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mutual_tls() {
    let ca = Ca::generate().unwrap();
    let mut managers = Vec::new();
    for _ in 0..3 {
        managers.push(Running::start_with(Some(&ca)).await);
    }
    // Raft between managers and forwarding to the leader run over mTLS.
    form_cluster(&managers).await;
    let follower = managers[2].objects().await;
    eventually(|| {
        let mut follower = follower.clone();
        async move { follower.apply(apply(service("web", 1))).await }
    })
    .await;

    let m = &managers[1];
    let list = || ListRequest {
        kind: "Service".into(),
        ..Default::default()
    };
    // No certificate, a plaintext client, or one from another CA: no
    // connection at all.
    let no_cert = ClientTlsConfig::new()
        .ca_certificate(tonic::transport::Certificate::from_pem(ca.cert_pem()))
        .domain_name(legion_pki::SERVER_NAME);
    let refused = async |tls: Option<&ClientTlsConfig>| match m.channel(tls).await {
        Err(_) => true,
        Ok(ch) => ObjectsClient::new(ch).list(list()).await.is_err(),
    };
    assert!(refused(Some(&no_cert)).await, "no client certificate");
    assert!(refused(None).await, "plaintext");
    let other = Ca::generate().unwrap();
    assert!(
        refused(Some(&creds(&other, "admin", Role::Admin))).await,
        "another cluster's CA"
    );

    // A worker may not use the API; an admin may not speak Raft.
    let worker = m
        .channel(Some(&creds(&ca, "w1", Role::Worker)))
        .await
        .unwrap();
    let err = ObjectsClient::new(worker).list(list()).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied, "{err}");
    let admin = m.channel(m.tls.as_ref()).await.unwrap();
    let err = legion_proto::v1::raft_client::RaftClient::new(admin)
        .vote(legion_proto::v1::RaftPayload::default())
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied, "{err}");

    // The admin lists what was written through the follower.
    let listed = m.objects().await.list(list()).await.unwrap().into_inner();
    assert_eq!(listed.objects.len(), 1);

    for m in managers {
        m.stop().await;
    }
}

/// Whom a certificate names.
fn named(cert_pem: &str) -> Identity {
    legion_pki::Bundle {
        cert_pem: cert_pem.to_owned(),
        key_pem: String::new(),
        ca_pem: String::new(),
    }
    .identity()
    .unwrap()
}

/// The certificate the server at `addr` presents to a new connection.
async fn served(addr: &str, ca: &Ca) -> Vec<u8> {
    use tokio_rustls::rustls::pki_types::pem::PemObject;
    use tokio_rustls::rustls::pki_types::{CertificateDer, ServerName};
    let mut roots = tokio_rustls::rustls::RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_slice(ca.cert_pem().as_bytes()).unwrap())
        .unwrap();
    let config = tokio_rustls::rustls::ClientConfig::builder_with_provider(std::sync::Arc::new(
        tokio_rustls::rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_root_certificates(roots)
    .with_no_client_auth();
    let tcp = tokio::net::TcpStream::connect(addr).await.unwrap();
    let tls = tokio_rustls::TlsConnector::from(std::sync::Arc::new(config))
        .connect(ServerName::try_from(legion_pki::SERVER_NAME).unwrap(), tcp)
        .await
        .unwrap();
    tls.get_ref().1.peer_certificates().unwrap()[0].to_vec()
}

fn der(cert_pem: &str) -> Vec<u8> {
    use tokio_rustls::rustls::pki_types::CertificateDer;
    use tokio_rustls::rustls::pki_types::pem::PemObject;
    CertificateDer::from_pem_slice(cert_pem.as_bytes())
        .unwrap()
        .to_vec()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn certificates_renew_without_restart() {
    let ca = Ca::generate().unwrap();
    let m = Running::start_with(Some(&ca)).await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let endpoint =
        || tonic::transport::Endpoint::from_shared(format!("http://{}", m.addr)).unwrap();

    // A worker, calling as nodes do, gets a certificate for a new key
    // that names it as before, and calls with it from then on.
    let issued = ca
        .issue(&Identity::new("w1", Role::Worker), CERT_LIFETIME)
        .unwrap();
    let worker = Credentials::new(ca.cert_pem(), &issued.cert_pem, &issued.key_pem).unwrap();
    let renew = |channel: Channel| async move {
        let (key_pem, csr_pem) = legion_pki::request().unwrap();
        DispatcherClient::new(channel)
            .renew(RenewRequest { csr_pem })
            .await
            .map(|r| (r.into_inner().cert_pem, key_pem))
    };
    let (cert_pem, key_pem) = renew(worker.channel(endpoint())).await.unwrap();
    assert_ne!(cert_pem, issued.cert_pem);
    assert_eq!(named(&cert_pem), Identity::new("w1", Role::Worker));
    worker.renew(&cert_pem, &key_pem).unwrap();
    renew(worker.channel(endpoint())).await.unwrap();

    // Others are refused: managers issue their own, and admins and users
    // are not nodes.
    for (name, role) in [("m9", Role::Manager), ("admin", Role::Admin)] {
        let other = m.channel(Some(&creds(&ca, name, role))).await.unwrap();
        let err = renew(other).await.unwrap_err();
        assert_eq!(err.code(), Code::PermissionDenied, "{role:?}: {err}");
    }
    let err = DispatcherClient::new(worker.channel(endpoint()))
        .renew(RenewRequest {
            csr_pem: "not a request".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");

    // The manager's own certificate, renewed while it serves: the next
    // connection is shown the new one, and the API goes on.
    let credentials = m.credentials.clone().unwrap();
    let (current, _) = credentials.cert_and_key();
    assert_eq!(served(&m.addr, &ca).await, der(&current));
    let next = ca.issue(&named(&current), CERT_LIFETIME).unwrap();
    credentials.renew(&next.cert_pem, &next.key_pem).unwrap();
    assert_eq!(served(&m.addr, &ca).await, der(&next.cert_pem));
    let listed = m
        .objects()
        .await
        .list(ListRequest {
            kind: "Service".into(),
            ..Default::default()
        })
        .await;
    assert!(listed.is_ok(), "{listed:?}");

    m.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nodes_join_with_tokens() {
    let ca = Ca::generate().unwrap();
    let first = Running::start_with(Some(&ca)).await;
    first.cluster().await.init(InitRequest {}).await.unwrap();
    let token = |role: &str, rotate: bool| {
        let first = &first;
        let role = role.to_owned();
        async move {
            first
                .cluster()
                .await
                .join_token(JoinTokenRequest { role, rotate })
                .await
                .unwrap()
                .into_inner()
                .token
        }
    };
    let manager_token = token("manager", false).await;
    assert_eq!(token("manager", false).await, manager_token, "stable");
    assert!(manager_token.starts_with(&format!("LGN-1-{}-", ca.digest())));

    // Two managers join and become voters once they have caught up.
    let admin = creds(&ca, "admin", Role::Admin);
    let second = Running::join(&first.addr, &manager_token, "m2", admin.clone()).await;
    let third = Running::join(&first.addr, &manager_token, "m3", admin).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let status = third
            .cluster()
            .await
            .status(StatusRequest {})
            .await
            .unwrap()
            .into_inner();
        if status.members.iter().filter(|m| m.voter).count() == 3 {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "{status:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Writes through a joined manager reach the leader.
    let follower = third.objects().await;
    eventually(|| {
        let mut follower = follower.clone();
        async move { follower.apply(apply(service("web", 1))).await }
    })
    .await;

    // A worker gets a worker certificate and no CA key.
    let worker_token = token("worker", false).await;
    assert_ne!(worker_token, manager_token);
    let worker = legion_manager::join(&second.addr, &worker_token, "w1", 0, "")
        .await
        .unwrap();
    assert_eq!(worker.role, Role::Worker);
    assert!(worker.tls.ca_key_pem.is_none());
    let bundle = legion_pki::Bundle {
        cert_pem: worker.tls.cert_pem.clone(),
        key_pem: worker.tls.key_pem.clone(),
        ca_pem: worker.tls.ca_pem.clone(),
    };
    assert_eq!(
        bundle.identity().unwrap(),
        Identity::new("w1", Role::Worker)
    );
    // A manager must say where other managers reach it.
    let err = legion_manager::join(&first.addr, &manager_token, "m4", 9, "")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("advertised address"), "{err}");

    // Bad, rotated and foreign tokens are refused.
    let digest = ca.digest();
    let err = legion_manager::join(&first.addr, &format!("LGN-1-{digest}-nope"), "w2", 0, "")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("invalid or rotated"), "{err}");
    let rotated = token("worker", true).await;
    assert_ne!(rotated, worker_token);
    let err = legion_manager::join(&first.addr, &worker_token, "w2", 0, "")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("invalid or rotated"), "{err}");
    legion_manager::join(&first.addr, &rotated, "w2", 0, "")
        .await
        .unwrap();
    // A token certifies no node already in the cluster, under its name.
    let w5 = DispatcherClient::new(
        first
            .channel(Some(&creds(&ca, "w5", Role::Worker)))
            .await
            .unwrap(),
    );
    w5.clone()
        .register(RegisterRequest {
            node: String::new(),
            status_json: br#"{"state":"ready"}"#.to_vec(),
            role: String::new(),
        })
        .await
        .unwrap();
    let err = legion_manager::join(&first.addr, &rotated, "w5", 0, "")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("w5 is in the cluster"), "{err}");
    let other = Ca::generate().unwrap();
    let foreign = format!("LGN-1-{}-x", other.digest());
    let err = legion_manager::join(&first.addr, &foreign, "w3", 0, "")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("CA digest mismatch"), "{err}");

    // The tokens themselves stay out of the API.
    let secrets = first
        .objects()
        .await
        .list(ListRequest {
            kind: "Secret".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(secrets.objects.is_empty());
    let err = first
        .objects()
        .await
        .list(ListRequest {
            kind: "Secret".into(),
            namespace: legion_manager::SYSTEM_NAMESPACE.into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied);

    for m in [first, second, third] {
        m.stop().await;
    }
}

/// Applies an object given as JSON, retrying while the cluster settles.
async fn apply_json(m: &Running, kind: &str, name: &str, spec: serde_json::Value) {
    let objects = m.objects().await;
    let object = Object {
        kind: kind.into(),
        name: name.into(),
        spec_json: spec.to_string().into_bytes(),
        ..Default::default()
    };
    eventually(|| {
        let mut objects = objects.clone();
        let object = object.clone();
        async move { objects.apply(apply(object)).await }
    })
    .await;
}

/// The node's state as the leader's store has it.
fn node_state(m: &Running, name: &str) -> Option<String> {
    let key = legion_api::ObjectKey::new(legion_api::Kind::Node, "", name);
    let node = m.store.get(&key).unwrap()?;
    node.status["state"].as_str().map(str::to_owned)
}

async fn until(what: &str, f: impl FnMut() -> bool) {
    until_within(what, Duration::from_secs(10), f).await
}

/// [`until`] with a longer wait: a joined manager's promotion to voter
/// takes longer while the other tests load the host.
async fn until_within(what: &str, wait: Duration, mut f: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + wait;
    while !f() {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nodes_registering_at_once_get_their_own_subnets() {
    let ca = Ca::generate().unwrap();
    let first = Running::start_with(Some(&ca)).await;
    first.cluster().await.init(InitRequest {}).await.unwrap();
    async fn register(d: DispatcherClient<Channel>) -> String {
        eventually(|| {
            let mut d = d.clone();
            async move {
                d.register(RegisterRequest {
                    node: String::new(),
                    status_json: br#"{"state":"ready"}"#.to_vec(),
                    ..Default::default()
                })
                .await
            }
        })
        .await
        .into_inner()
        .pod_cidr
    }
    let mut clients = Vec::new();
    for n in 0..8 {
        let w = creds(&ca, &format!("w{n}"), Role::Worker);
        clients.push(DispatcherClient::new(
            first.channel(Some(&w)).await.unwrap(),
        ));
    }
    let mut all = tokio::task::JoinSet::new();
    for (n, d) in clients.iter().cloned().enumerate() {
        all.spawn(async move { (n, register(d).await) });
    }
    let mut subnets = std::collections::BTreeMap::new();
    while let Some(r) = all.join_next().await {
        let (n, cidr) = r.unwrap();
        subnets.insert(n, cidr);
    }
    let distinct: std::collections::BTreeSet<&String> = subnets.values().collect();
    assert_eq!(distinct.len(), 8, "{subnets:?}");
    // Registering again keeps the subnet.
    assert_eq!(register(clients[3].clone()).await, subnets[&3]);
    // So does a node deleted and joining again, with a new certificate:
    // the network is not full.
    first
        .objects()
        .await
        .delete(DeleteRequest {
            r#ref: Some(get("Node", "", "w3")),
            ..Default::default()
        })
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let w3 = creds(&ca, "w3", Role::Worker);
    let rejoined = DispatcherClient::new(first.channel(Some(&w3)).await.unwrap());
    assert_eq!(register(rejoined).await, subnets[&3]);
    assert_eq!(node_state(&first, "w3").as_deref(), Some("ready"));
}

/// The node's role as the leader's store has it.
fn node_role(m: &Running, name: &str) -> Option<String> {
    let key = legion_api::ObjectKey::new(legion_api::Kind::Node, "", name);
    let node = m.store.get(&key).unwrap()?;
    node.spec["role"].as_str().map(str::to_owned)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn nodes_register_with_their_certificates_role() {
    let ca = Ca::generate().unwrap();
    let first = Running::start_with(Some(&ca)).await;
    first.cluster().await.init(InitRequest {}).await.unwrap();
    let token = first
        .cluster()
        .await
        .join_token(JoinTokenRequest {
            role: "manager".into(),
            rotate: false,
        })
        .await
        .unwrap()
        .into_inner()
        .token;
    let admin = creds(&ca, "admin", Role::Admin);
    let follower = Running::join(&first.addr, &token, "m2", admin).await;
    until("the follower knows the leader", || {
        follower
            .store
            .raft
            .metrics()
            .borrow()
            .current_leader
            .is_some()
    })
    .await;
    async fn register(d: DispatcherClient<Channel>, role: &str) {
        eventually(|| {
            let mut d = d.clone();
            let role = role.to_owned();
            async move {
                d.register(RegisterRequest {
                    node: String::new(),
                    status_json: br#"{"state":"ready"}"#.to_vec(),
                    role,
                })
                .await
            }
        })
        .await;
    }
    let through = |m: &'static str, name: &str, role| {
        let creds = creds(&ca, name, role);
        let m = if m == "leader" { &first } else { &follower };
        async move { DispatcherClient::new(m.channel(Some(&creds)).await.unwrap()) }
    };

    // A manager, to the leader and through a follower, which forwards.
    register(through("leader", "m1", Role::Manager).await, "").await;
    assert_eq!(node_role(&first, "m1").as_deref(), Some("manager"));
    let m2 = through("follower", "m2", Role::Manager).await;
    register(m2.clone(), "").await;
    assert_eq!(node_role(&first, "m2").as_deref(), Some("manager"));
    // A worker, whatever it claims.
    register(through("follower", "w1", Role::Worker).await, "manager").await;
    assert_eq!(node_role(&first, "w1").as_deref(), Some("worker"));

    // A role edited away comes back when the node registers again.
    apply_json(
        &first,
        "Node",
        "m2",
        serde_json::json!({ "role": "worker" }),
    )
    .await;
    assert_eq!(node_role(&first, "m2").as_deref(), Some("worker"));
    register(m2, "").await;
    assert_eq!(node_role(&first, "m2").as_deref(), Some("manager"));
}

/// A name joined twice before its node registers is certified once: the
/// earlier certificate is refused from the second join on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_name_joined_twice_keeps_only_the_newest_certificate() {
    let ca = Ca::generate().unwrap();
    let m = Running::start_with(Some(&ca)).await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let token = m
        .cluster()
        .await
        .join_token(JoinTokenRequest {
            role: "worker".into(),
            rotate: false,
        })
        .await
        .unwrap()
        .into_inner()
        .token;
    let first = legion_manager::join(&m.addr, &token, "w7", 0, "")
        .await
        .unwrap();
    let second = legion_manager::join(&m.addr, &token, "w7", 0, "")
        .await
        .unwrap();
    let dispatcher = |tls: &Tls| {
        let creds = client_config(&tls.ca_pem, &tls.cert_pem, &tls.key_pem);
        let m = &m;
        async move { DispatcherClient::new(m.channel(Some(&creds)).await.unwrap()) }
    };
    let register = |mut d: DispatcherClient<Channel>| async move {
        d.register(RegisterRequest {
            node: String::new(),
            status_json: br#"{"state":"ready"}"#.to_vec(),
            role: String::new(),
        })
        .await
    };
    let err = register(dispatcher(&first.tls).await).await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied, "{err}");
    assert!(err.message().contains("joined again"), "{err}");
    register(dispatcher(&second.tls).await).await.unwrap();
    assert_eq!(node_role(&m, "w7").as_deref(), Some("worker"));
    // Registered, the name takes no more joins, and its node stays in.
    let err = legion_manager::join(&m.addr, &token, "w7", 0, "")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("w7 is in the cluster"), "{err}");
    register(dispatcher(&second.tls).await).await.unwrap();
    m.stop().await;
}

/// A join of a name that fails certifies nothing, and refuses nothing:
/// the certificate an earlier join gave the name stays good.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_join_leaves_the_names_certificate_good() {
    let ca = Ca::generate().unwrap();
    let m = Running::start_with(Some(&ca)).await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let token = |role: &str| {
        let m = &m;
        let role = role.to_owned();
        async move {
            m.cluster()
                .await
                .join_token(JoinTokenRequest {
                    role,
                    rotate: false,
                })
                .await
                .unwrap()
                .into_inner()
                .token
        }
    };
    let joined = legion_manager::join(&m.addr, &token("worker").await, "w8", 0, "")
        .await
        .unwrap();
    // A manager joins with its Raft id and address: without, it is
    // refused, and the name's record is left as it was.
    let err = legion_manager::join(&m.addr, &token("manager").await, "w8", 0, "")
        .await
        .unwrap_err();
    assert!(err.to_string().contains("node id"), "{err}");
    let creds = client_config(
        &joined.tls.ca_pem,
        &joined.tls.cert_pem,
        &joined.tls.key_pem,
    );
    DispatcherClient::new(m.channel(Some(&creds)).await.unwrap())
        .register(RegisterRequest {
            node: String::new(),
            status_json: br#"{"state":"ready"}"#.to_vec(),
            role: String::new(),
        })
        .await
        .unwrap();
    m.stop().await;
}

/// A record of the node whose write went through but whose reply was lost
/// counts as written: a join goes on and its certificate is good, and a
/// removal removes the node, rather than leave it refused while its Node
/// stays (PLAN.md, phase 4: a supersede whose write outcome is unknown).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_record_whose_reply_was_lost_counts_as_written() {
    let ca = Ca::generate().unwrap();
    let m = Running::start_with(Some(&ca)).await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let token = m
        .cluster()
        .await
        .join_token(JoinTokenRequest {
            role: "worker".into(),
            rotate: false,
        })
        .await
        .unwrap()
        .into_inner()
        .token;
    legion_manager::hooks::lose_reply("removed-write", "w10");
    let joined = legion_manager::join(&m.addr, &token, "w10", 0, "")
        .await
        .unwrap();
    let creds = client_config(
        &joined.tls.ca_pem,
        &joined.tls.cert_pem,
        &joined.tls.key_pem,
    );
    let register = || {
        let creds = creds.clone();
        let m = &m;
        async move {
            DispatcherClient::new(m.channel(Some(&creds)).await.unwrap())
                .register(RegisterRequest {
                    node: String::new(),
                    status_json: br#"{"state":"ready"}"#.to_vec(),
                    role: String::new(),
                })
                .await
        }
    };
    register().await.unwrap();
    assert_eq!(node_role(&m, "w10").as_deref(), Some("worker"));

    legion_manager::hooks::lose_reply("removed-write", "w10");
    m.objects().await.delete(delete_node("w10")).await.unwrap();
    assert_eq!(node_role(&m, "w10"), None);
    let err = register().await.unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied, "{err}");
    m.stop().await;
}

/// The Delete request for Node `name`.
fn delete_node(name: &str) -> DeleteRequest {
    DeleteRequest {
        r#ref: Some(ObjectRef {
            kind: "Node".into(),
            namespace: String::new(),
            name: name.into(),
        }),
        expected_version: None,
        with_contents: false,
    }
}

/// A second registration of a worker, checked before the worker is removed
/// and making its Node after, does not bring it back: refused, and the Node
/// it made goes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_registration_checked_before_a_removal_does_not_bring_the_node_back() {
    let ca = Ca::generate().unwrap();
    let m = Running::start_with(Some(&ca)).await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let w = DispatcherClient::new(
        m.channel(Some(&creds(&ca, "w9", Role::Worker)))
            .await
            .unwrap(),
    );
    let register = |mut d: DispatcherClient<Channel>| async move {
        d.register(RegisterRequest {
            node: String::new(),
            status_json: br#"{"state":"ready"}"#.to_vec(),
            role: String::new(),
        })
        .await
    };
    let mut paused = legion_manager::hooks::arm("register-create", "w9");
    let late = tokio::spawn(register(w.clone()));
    paused.reached().await;
    // The other registration goes through, and then the node is removed.
    register(w.clone()).await.unwrap();
    assert_eq!(node_state(&m, "w9").as_deref(), Some("ready"));
    m.objects().await.delete(delete_node("w9")).await.unwrap();
    paused.release();
    let err = late.await.unwrap().unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied, "{err}");
    let key = legion_api::ObjectKey::new(legion_api::Kind::Node, "", "w9");
    assert!(m.store.get(&key).unwrap().is_none(), "the node came back");
    m.stop().await;
}

/// A renewal checked before its node is removed, and signed after, gives
/// no certificate: one signed the second after the removal would pass it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_renewal_signed_after_its_node_is_removed_is_not_handed_out() {
    let ca = Ca::generate().unwrap();
    let m = Running::start_with(Some(&ca)).await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let mut w = DispatcherClient::new(
        m.channel(Some(&creds(&ca, "w10", Role::Worker)))
            .await
            .unwrap(),
    );
    w.register(RegisterRequest {
        node: String::new(),
        status_json: br#"{"state":"ready"}"#.to_vec(),
        role: String::new(),
    })
    .await
    .unwrap();
    let mut paused = legion_manager::hooks::arm("renew-checked", "w10");
    let (_, csr_pem) = legion_pki::request().unwrap();
    let renewing = tokio::spawn({
        let mut w = w.clone();
        async move { w.renew(RenewRequest { csr_pem }).await }
    });
    paused.reached().await;
    m.objects().await.delete(delete_node("w10")).await.unwrap();
    // Signed in a later second than the removal.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    paused.release();
    let err = renewing.await.unwrap().unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied, "{err}");
    assert!(err.message().contains("while renewing"), "{err}");
    m.stop().await;
}

/// A session with a task stopped before it was placed, asked for by the
/// task's own name, is refused at once: its node never had it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_session_with_a_task_never_placed_is_refused() {
    let m = Running::start().await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    apply_json(
        &m,
        "Service",
        "web",
        serde_json::json!({
            "replicas": 1,
            "pod": { "containers": [{ "name": "app", "image": "app:1" }] },
        }),
    )
    .await;
    let key = legion_api::ObjectKey::new(legion_api::Kind::Service, "default", "web");
    let web = m.store.get(&key).unwrap().unwrap();
    let mut task = legion_api::Object::new(
        legion_api::Kind::Task,
        "default",
        "web-1-9",
        serde_json::json!({
            "service": "web",
            "serviceUid": web.metadata.uid,
            "serviceGeneration": web.metadata.generation,
            "slot": 1,
            "node": "n1",
            "desiredState": "shutdown",
            "pod": { "containers": [{ "name": "app", "image": "app:1" }] },
        }),
    );
    task.status = serde_json::json!({
        "state": "shutdown",
        "message": legion_manager::controller::plan::NEVER_PLACED,
    });
    m.store
        .raft
        .client_write(legion_store::Command::Put {
            object: task,
            precondition: legion_store::Precondition::None,
        })
        .await
        .unwrap();
    let open = SessionFrame {
        frame: Some(Frame::Open(SessionOpen {
            namespace: "default".into(),
            task: "web-1-9".into(),
            container: String::new(),
            action: Some(Action::Logs(LogsOptions::default())),
        })),
    };
    let mut pods = PodsClient::new(m.channel(None).await.unwrap());
    let refused = tokio::time::timeout(
        Duration::from_secs(5),
        pods.session(tokio_stream::iter([open])),
    )
    .await
    .expect("refused at once, not offered to the node")
    .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition, "{refused}");
    assert!(refused.message().contains("never ran"), "{refused}");
    m.stop().await;
}

/// Deleting a worker's Node takes the worker out: its certificate is
/// refused, renewals included, until it joins again for a new one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_worker_stays_out_until_it_joins_again() {
    let ca = Ca::generate().unwrap();
    let m = Running::start_with(Some(&ca)).await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let worker = |creds: ClientTlsConfig| {
        let m = &m;
        async move { DispatcherClient::new(m.channel(Some(&creds)).await.unwrap()) }
    };
    let heartbeat = |mut d: DispatcherClient<Channel>| async move {
        d.heartbeat(HeartbeatRequest {
            node: String::new(),
            usage: Vec::new(),
            ..Default::default()
        })
        .await
    };
    let old_issued = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    let old = worker(creds(&ca, "w1", Role::Worker)).await;
    eventually(|| {
        let mut d = old.clone();
        async move {
            d.register(RegisterRequest {
                node: String::new(),
                status_json: br#"{"state":"ready"}"#.to_vec(),
                role: String::new(),
            })
            .await
        }
    })
    .await;
    heartbeat(old.clone()).await.unwrap();

    let mut admin = m.objects().await;
    let w1 = || {
        Some(ObjectRef {
            kind: "Node".into(),
            namespace: String::new(),
            name: "w1".into(),
        })
    };
    // A delete refused for a stale version removes nothing.
    let stale = admin
        .delete(DeleteRequest {
            r#ref: w1(),
            expected_version: Some(u64::MAX),
            with_contents: false,
        })
        .await
        .unwrap_err();
    assert_eq!(stale.code(), Code::Aborted, "{stale}");
    heartbeat(old.clone()).await.unwrap();
    // A stream open before the removal ends with it.
    let mut open = old
        .clone()
        .endpoints(EndpointsRequest {
            node: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    admin
        .delete(DeleteRequest {
            r#ref: w1(),
            expected_version: None,
            with_contents: false,
        })
        .await
        .unwrap();
    let refused = |r: Result<_, tonic::Status>| match r {
        Err(e) if e.code() == Code::PermissionDenied => e.message().to_owned(),
        Err(e) => panic!("{e}"),
        Ok(_) => panic!("allowed"),
    };
    let ended = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            match open.message().await {
                Ok(Some(_)) => continue,
                other => return other,
            }
        }
    })
    .await
    .expect("the stream ends");
    assert_eq!(ended.unwrap_err().code(), Code::PermissionDenied);
    let why = refused(heartbeat(old.clone()).await.map(|_| ()));
    assert!(why.contains("node w1 was removed"), "{why}");
    let (_, csr_pem) = legion_pki::request().unwrap();
    refused(
        old.clone()
            .renew(RenewRequest { csr_pem })
            .await
            .map(|_| ()),
    );

    // A manager forwarding for it is refused too: the leader checks the
    // certificate it names against what it knows, whatever the forwarding
    // manager's replica held.
    let manager = worker(creds(&ca, "m9", Role::Manager)).await;
    let forwarded_for = |issued: u64| {
        let mut req = tonic::Request::new(HeartbeatRequest {
            node: "w1".into(),
            usage: Vec::new(),
            ..Default::default()
        });
        let md = req.metadata_mut();
        md.insert("legion-forwarded-worker", "w1".parse().unwrap());
        md.insert("legion-forwarded-issued", issued.into());
        req
    };
    let why = refused(
        manager
            .clone()
            .heartbeat(forwarded_for(old_issued))
            .await
            .map(|_| ()),
    );
    assert!(why.contains("node w1 was removed"), "{why}");

    // Issued after the removal, as joining again gives it.
    tokio::time::sleep(Duration::from_millis(1100)).await;
    let new = worker(creds(&ca, "w1", Role::Worker)).await;
    heartbeat(new).await.unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs();
    manager.clone().heartbeat(forwarded_for(now)).await.unwrap();

    // A worker a manager forwards for registers as a worker, even named
    // as that manager is and asking for more.
    let mut req = tonic::Request::new(RegisterRequest {
        node: "m9".into(),
        status_json: br#"{"state":"ready"}"#.to_vec(),
        role: "manager".into(),
    });
    let md = req.metadata_mut();
    md.insert("legion-forwarded-worker", "m9".parse().unwrap());
    md.insert("legion-forwarded-issued", now.into());
    manager.clone().register(req).await.unwrap();
    assert_eq!(node_role(&m, "m9").as_deref(), Some("worker"));
    m.stop().await;
}

/// The managers' protocol floor, as recorded: 1 until raised.
fn floor(m: &Running) -> u32 {
    let key = legion_api::ObjectKey::new(
        legion_api::Kind::Config,
        legion_manager::SYSTEM_NAMESPACE,
        "protocol",
    );
    m.store
        .get(&key)
        .unwrap()
        .and_then(|o| o.spec["text"].as_str().and_then(|t| t.parse().ok()))
        .unwrap_or(1)
}

/// A manager without TLS on a free port, speaking `protocol`.
async fn start_as(protocol: legion_api::protocol::Protocol) -> Running {
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    serve_as(dir, listener, protocol).await
}

async fn serve_as(
    dir: TempDir,
    listener: TcpListener,
    protocol: legion_api::protocol::Protocol,
) -> Running {
    let addr = listener.local_addr().unwrap().to_string();
    let config = ManagerConfig {
        raft: Running::quick_raft(),
        heartbeat: HEARTBEAT,
        registry_loopback: true,
        protocol,
        ..ManagerConfig::new(dir.path(), &addr)
    };
    Running::serve_config(dir, listener, config, None).await
}

/// The floor rises to what every manager speaks, and only then: a manager
/// still on protocol 1, here the leader, holds it there until it is
/// upgraded. Risen, a build below it may neither start on the data nor
/// join, as the log may hold what it cannot apply.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_floor_rises_once_every_manager_speaks_it() {
    use legion_api::protocol::{Protocol, SPEAKS};
    const { assert!(SPEAKS >= 2) };
    let one = Protocol {
        speaks: 1,
        oldest: 1,
    };

    // The cluster of a manager on protocol 1, which leads, and one on this
    // build: the floor stays at 1.
    let mut both = vec![start_as(one).await, start_as(Protocol::current()).await];
    form_cluster(&both).await;
    let (new, old) = (both.pop().unwrap(), both.pop().unwrap());
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(floor(&old), 1);
    assert_eq!(floor(&new), 1);

    // Upgraded in place, it rises.
    let addr = old.addr.clone();
    let dir = old.stop_keeping().await;
    let listener = loop {
        match TcpListener::bind(&addr).await {
            Ok(l) => break l,
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    };
    let upgraded = serve_as(dir, listener, Protocol::current()).await;
    until_within("the floor raised", Duration::from_secs(30), || {
        floor(&upgraded) == SPEAKS && floor(&new) == SPEAKS
    })
    .await;

    // Then protocol 1 doesn't start on the data.
    let addr = upgraded.addr.clone();
    let dir = upgraded.stop_keeping().await;
    let listener = loop {
        match TcpListener::bind(&addr).await {
            Ok(l) => break l,
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    };
    let manager = Manager::open(ManagerConfig {
        raft: Running::quick_raft(),
        protocol: one,
        ..ManagerConfig::new(dir.path(), &addr)
    })
    .await
    .unwrap();
    let err = manager
        .serve(listener, async {})
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains(&format!(
            "the cluster's managers speak protocol {SPEAKS} and this build 1"
        )),
        "{err}"
    );
    new.stop().await;

    // Nor joins: a cluster of this build alone has the floor at once.
    let ca = Ca::generate().unwrap();
    let first = Running::start_with(Some(&ca)).await;
    first.cluster().await.init(InitRequest {}).await.unwrap();
    until("the floor raised", || floor(&first) == SPEAKS).await;
    let token = first
        .cluster()
        .await
        .join_token(JoinTokenRequest {
            role: "manager".into(),
            rotate: false,
        })
        .await
        .unwrap()
        .into_inner()
        .token;
    let dir = tempfile::tempdir().unwrap();
    let id = legion_manager::node_id(dir.path()).unwrap();
    let err = legion_manager::join_as(&first.addr, &token, "m3", id, "127.0.0.1:1", one)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains(&format!(
            "node m3 speaks protocol 1, older than {SPEAKS}, the oldest this one works with: upgrade it first"
        )),
        "{err}"
    );
    first.stop().await;
}

/// A manager upgraded past what the others work with takes no part in the
/// cluster: each refuses the other's Raft calls, so it neither catches up
/// nor votes, and the others go on without it. One protocol ahead, it
/// takes part.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_manager_upgraded_too_far_takes_no_part() {
    use legion_api::protocol::{OLDEST, Protocol, SPEAKS};
    let ca = Ca::generate().unwrap();
    let first = Running::start_with(Some(&ca)).await;
    first.cluster().await.init(InitRequest {}).await.unwrap();
    let token = first
        .cluster()
        .await
        .join_token(JoinTokenRequest {
            role: "manager".into(),
            rotate: false,
        })
        .await
        .unwrap()
        .into_inner()
        .token;
    let admin = creds(&ca, "admin", Role::Admin);
    let ahead = Protocol {
        speaks: SPEAKS + 2,
        oldest: SPEAKS + 1,
    };
    let far = Running::join_then_serve_as(&first.addr, &token, "m2", admin.clone(), ahead).await;
    let next = Protocol {
        speaks: SPEAKS + 1,
        oldest: OLDEST,
    };
    let near = Running::join_then_serve_as(&first.addr, &token, "m3", admin, next).await;
    let voter = |id: u64| {
        let m = first.store.raft.metrics().borrow().clone();
        m.membership_config
            .membership()
            .voter_ids()
            .any(|v| v == id)
    };
    let (far_id, near_id) = (
        far.store.raft.metrics().borrow().id,
        near.store.raft.metrics().borrow().id,
    );
    until_within("the near manager a voter", Duration::from_secs(30), || {
        voter(near_id)
    })
    .await;
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert!(!voter(far_id));
    let applied = far.store.raft.metrics().borrow().last_applied;
    assert!(applied.is_none(), "{applied:?}");
    // The two that work together still write.
    let api = near.objects().await;
    eventually(|| {
        let mut api = api.clone();
        async move { api.apply(apply(service("after", 1))).await }
    })
    .await;
    for m in [far, near, first] {
        m.stop().await;
    }
}

/// A manager or worker joins only if its build and the cluster's work
/// together, and is told which goes first; refused, it is no member.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_build_the_cluster_cannot_work_with_is_refused_its_join() {
    use legion_api::protocol::{OLDEST, Protocol, SPEAKS};
    let ca = Ca::generate().unwrap();
    let first = Running::start_with(Some(&ca)).await;
    first.cluster().await.init(InitRequest {}).await.unwrap();
    let token = first
        .cluster()
        .await
        .join_token(JoinTokenRequest {
            role: "manager".into(),
            rotate: false,
        })
        .await
        .unwrap()
        .into_inner()
        .token;
    let members = async || {
        first
            .cluster()
            .await
            .status(StatusRequest {})
            .await
            .unwrap()
            .into_inner()
            .members
            .len()
    };
    let dir = tempfile::tempdir().unwrap();
    let id = legion_manager::node_id(dir.path()).unwrap();
    let ahead = Protocol {
        speaks: SPEAKS + 2,
        oldest: SPEAKS + 1,
    };
    let err = legion_manager::join_as(&first.addr, &token, "m2", id, "127.0.0.1:1", ahead)
        .await
        .unwrap_err()
        .to_string();
    assert!(
        err.contains(&format!(
            "node m2 works with protocol {} and newer, and this one speaks {SPEAKS}: upgrade this one first",
            SPEAKS + 1
        )),
        "{err}"
    );
    assert_eq!(members().await, 1);

    // One protocol ahead, it joins.
    let next = Protocol {
        speaks: SPEAKS + 1,
        oldest: OLDEST,
    };
    legion_manager::join_as(&first.addr, &token, "m2", id, "127.0.0.1:1", next)
        .await
        .unwrap();
    first.stop().await;
}

/// A node registers only if its build and the manager's work together
/// (`legion_api::protocol`): refused, it is told which goes first, and
/// nothing of it is recorded; taken, it hears what the manager speaks.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_of_a_build_the_manager_cannot_work_with_is_refused() {
    let m = Running::start().await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let d = DispatcherClient::new(m.channel(None).await.unwrap());
    let register = |node: &str, protocol: &str| {
        let mut d = d.clone();
        let req = RegisterRequest {
            node: node.into(),
            status_json: format!(r#"{{"state":"ready"{protocol}}}"#).into_bytes(),
            ..Default::default()
        };
        async move { d.register(req).await }
    };

    use legion_api::protocol::{OLDEST, SPEAKS};
    let said = |speaks: u32, oldest: u32| {
        format!(r#","protocol":{{"speaks":{speaks},"oldest":{oldest}}}"#)
    };
    let err = register("new", &said(SPEAKS + 2, SPEAKS + 1))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::Unimplemented, "{err}");
    assert_eq!(
        err.message(),
        format!(
            "node new works with protocol {} and newer, and this one speaks {SPEAKS}: upgrade this one first",
            SPEAKS + 1
        )
    );
    assert_eq!(node_state(&m, "new"), None);

    // One protocol ahead, or from before the handshake, it is taken.
    for (node, protocol) in [
        ("next", said(SPEAKS + 1, OLDEST)),
        ("before", String::new()),
    ] {
        let answer = eventually(|| register(node, &protocol)).await.into_inner();
        assert_eq!(
            (answer.protocol, answer.oldest_protocol),
            (legion_api::protocol::SPEAKS, legion_api::protocol::OLDEST)
        );
        assert_eq!(node_state(&m, node).as_deref(), Some("ready"));
    }
    m.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workers_follow_their_work_through_any_manager() {
    let ca = Ca::generate().unwrap();
    let first = Running::start_with(Some(&ca)).await;
    first.cluster().await.init(InitRequest {}).await.unwrap();
    let token = first
        .cluster()
        .await
        .join_token(JoinTokenRequest {
            role: "manager".into(),
            rotate: false,
        })
        .await
        .unwrap()
        .into_inner()
        .token;
    let admin = creds(&ca, "admin", Role::Admin);
    // The worker calls a follower, which forwards writes to the leader.
    let follower = Running::join(&first.addr, &token, "m2", admin.clone()).await;
    until("the follower knows the leader", || {
        follower
            .store
            .raft
            .metrics()
            .borrow()
            .current_leader
            .is_some()
    })
    .await;
    let w1 = creds(&ca, "w1", Role::Worker);
    let d1 = DispatcherClient::new(follower.channel(Some(&w1)).await.unwrap());
    let ready =
        br#"{"state":"ready","wireguard":{"publicKey":"pub1","endpoint":"192.0.2.1:51820"}}"#
            .to_vec();

    let registered = eventually(|| {
        let mut d = d1.clone();
        let status_json = ready.clone();
        async move {
            d.register(RegisterRequest {
                node: String::new(),
                status_json,
                ..Default::default()
            })
            .await
        }
    })
    .await
    .into_inner();
    assert!(registered.pod_cidr.starts_with("10.200."), "{registered:?}");
    assert_eq!(node_state(&first, "w1").as_deref(), Some("ready"));

    // Its heartbeat through the follower reports holding front's load
    // balancer address as CARP master; the leader keeps it, and says so
    // asked through either manager.
    apply_json(
        &first,
        "Service",
        "front",
        serde_json::json!({
            "replicas": 0,
            "pod": { "containers": [{
                "name": "front", "image": "web:1", "ports": [{ "containerPort": 8080 }],
            }] },
            "endpoint": {
                "ports": [{ "port": 80, "targetPort": 8080 }],
                "loadBalancer": { "address": "192.0.2.250", "vhid": 77 },
            },
        }),
    )
    .await;
    d1.clone()
        .heartbeat(HeartbeatRequest {
            node: String::new(),
            carp: vec![legion_proto::v1::CarpState {
                address: "192.0.2.250".into(),
                state: "master".into(),
            }],
            ..Default::default()
        })
        .await
        .unwrap();
    for m in [&first, &follower] {
        let channel = m.channel(Some(&admin)).await.unwrap();
        let r = eventually(|| {
            let mut c = ClusterClient::new(channel.clone());
            async move {
                c.load_balancers(legion_proto::v1::LoadBalancersRequest {
                    namespace: "default".into(),
                })
                .await
            }
        })
        .await
        .into_inner();
        assert_eq!(r.balancers.len(), 1, "{r:?}");
        let front = &r.balancers[0];
        assert_eq!(
            (front.service.as_str(), front.address.as_str(), front.vhid),
            ("front", "192.0.2.250", 77)
        );
        assert_eq!(front.nodes.len(), 1, "{front:?}");
        assert_eq!(
            (front.nodes[0].node.as_str(), front.nodes[0].state.as_str()),
            ("w1", "master"),
            "{front:?}"
        );
    }
    // Followed through the follower, the leader's answer, then again as
    // the node's next heartbeat changes it.
    let mut follow = ClusterClient::new(follower.channel(Some(&admin)).await.unwrap())
        .watch_load_balancers(legion_proto::v1::LoadBalancersRequest {
            namespace: "default".into(),
        })
        .await
        .unwrap()
        .into_inner();
    // w1's state, if it may hold the address now (ready, so lately heard).
    let state = |r: legion_proto::v1::LoadBalancersResponse| {
        r.balancers[0].nodes.first().map(|n| n.state.clone())
    };
    assert_eq!(
        state(follow.message().await.unwrap().unwrap()).as_deref(),
        Some("master")
    );
    // w1 heartbeats as a node does, now saying it is CARP backup: each
    // change is sent as it comes (w1 may have been suspect meanwhile, as
    // it is heard only now), the new state among them.
    let beating = {
        let d1 = d1.clone();
        tokio::spawn(async move {
            loop {
                let _ = d1
                    .clone()
                    .heartbeat(HeartbeatRequest {
                        node: String::new(),
                        carp: vec![legion_proto::v1::CarpState {
                            address: "192.0.2.250".into(),
                            state: "backup".into(),
                        }],
                        ..Default::default()
                    })
                    .await;
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        })
    };
    tokio::time::timeout(Duration::from_secs(10), async {
        while state(follow.message().await.unwrap().unwrap()).as_deref() != Some("backup") {}
    })
    .await
    .expect("the heartbeat is sent on within seconds");
    beating.abort();
    // Without a namespace, refused before anything is followed.
    let err = ClusterClient::new(follower.channel(Some(&admin)).await.unwrap())
        .watch_load_balancers(legion_proto::v1::LoadBalancersRequest {
            namespace: String::new(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument, "{err}");
    first
        .objects()
        .await
        .delete(DeleteRequest {
            r#ref: Some(ObjectRef {
                kind: "Service".into(),
                namespace: String::new(),
                name: "front".into(),
            }),
            expected_version: None,
            with_contents: false,
        })
        .await
        .unwrap();

    // A worker acts only for itself, and admins do not dispatch.
    let err = d1
        .clone()
        .register(RegisterRequest {
            node: "w2".into(),
            status_json: ready.clone(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied, "{err}");
    let err = DispatcherClient::new(first.channel(Some(&admin)).await.unwrap())
        .heartbeat(HeartbeatRequest {
            node: "w1".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied, "{err}");

    // A renewal through the follower is signed by the leader, for the
    // worker.
    let (_, csr_pem) = legion_pki::request().unwrap();
    let cert_pem = d1
        .clone()
        .renew(RenewRequest { csr_pem })
        .await
        .unwrap()
        .into_inner()
        .cert_pem;
    let renewed = legion_pki::Bundle {
        cert_pem,
        key_pem: String::new(),
        ca_pem: String::new(),
    }
    .identity()
    .unwrap();
    assert_eq!(renewed, Identity::new("w1", Role::Worker));

    // Releasing a volume no task of the node uses tells it nothing of it.
    apply_json(&first, "Volume", "vol", serde_json::json!({})).await;
    let released = d1
        .clone()
        .claim_volume(ClaimVolumeRequest {
            node: String::new(),
            namespace: "default".into(),
            name: "vol".into(),
            dataset: String::new(),
            release: true,
        })
        .await
        .unwrap()
        .into_inner();
    let released: legion_api::dispatch::VolumeClaim =
        serde_json::from_slice(&released.claim_json).unwrap();
    assert!(
        !matches!(released, legion_api::dispatch::VolumeClaim::Claimed(_)),
        "{released:?}"
    );

    // Heartbeats keep the node up while the test runs.
    let beating = tokio::spawn({
        let d = d1.clone();
        async move {
            loop {
                let _ = d.clone().heartbeat(HeartbeatRequest::default()).await;
                tokio::time::sleep(HEARTBEAT / 2).await;
            }
        }
    });

    // A service using one of two secrets lands on the only node.
    apply_json(
        &first,
        "Secret",
        "token",
        serde_json::json!({ "text": "s3cret" }),
    )
    .await;
    apply_json(
        &first,
        "Secret",
        "other",
        serde_json::json!({ "text": "no" }),
    )
    .await;
    apply_json(
        &first,
        "Service",
        "web",
        serde_json::json!({
            "replicas": 1,
            "pod": { "containers": [{
                "name": "web", "image": "web:1", "secrets": [{ "name": "token" }],
            }] },
        }),
    )
    .await;
    let mut stream = d1
        .clone()
        .assignments(AssignmentsRequest::default())
        .await
        .unwrap()
        .into_inner();
    let task = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let update = stream.message().await.unwrap().expect("stream open");
            let set: Vec<Assignment> = serde_json::from_slice(&update.assignments_json).unwrap();
            if let Some(a) = set.into_iter().next() {
                break a;
            }
        }
    })
    .await
    .expect("the task reaches the worker");
    assert_eq!(task.spec.node, "w1");

    // The worker reads the secrets its tasks use, and no others.
    let data = |name: &str| {
        let mut d = d1.clone();
        let req = DataRequest {
            node: String::new(),
            namespace: "default".into(),
            kind: "Secret".into(),
            name: name.into(),
        };
        async move { d.data(req).await }
    };
    let value = data("token").await.unwrap().into_inner().value;
    assert_eq!(value.as_deref(), Some(&b"s3cret"[..]));
    assert_eq!(
        data("other").await.unwrap_err().code(),
        Code::PermissionDenied
    );

    // It reports on its own task through the follower; another node cannot.
    let report = |status: &str| ReportRequest {
        node: String::new(),
        namespace: task.key.namespace.clone(),
        name: task.key.name.clone(),
        uid: task.uid.clone(),
        status_json: status.as_bytes().to_vec(),
    };
    d1.clone()
        .report(report(r#"{"state":"running","ip":"10.200.0.9"}"#))
        .await
        .unwrap();
    let key = task.key.clone();
    until("the report reaches the leader", || {
        first.store.get(&key).unwrap().unwrap().status["state"] == "running"
    })
    .await;
    let w2 = creds(&ca, "w2", Role::Worker);
    let err = DispatcherClient::new(first.channel(Some(&w2)).await.unwrap())
        .report(report(r#"{"state":"failed"}"#))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::PermissionDenied, "{err}");

    // So do the nodes of the mesh, with what the worker registered.
    let mut peers = d1
        .clone()
        .peers(PeersRequest::default())
        .await
        .unwrap()
        .into_inner();
    let update = tokio::time::timeout(Duration::from_secs(10), peers.message())
        .await
        .expect("the peers arrive")
        .unwrap()
        .expect("stream open");
    let list: Vec<Peer> = serde_json::from_slice(&update.peers_json).unwrap();
    assert_eq!(
        list,
        [Peer {
            node: "w1".into(),
            public_key: "pub1".into(),
            endpoint: Some("192.0.2.1:51820".into()),
            pod_cidr: registered.pod_cidr.clone(),
            nat: false,
            relay: false,
        }]
    );

    // Endpoints come from the follower's replica.
    let mut endpoints = d1
        .clone()
        .endpoints(EndpointsRequest::default())
        .await
        .unwrap()
        .into_inner();
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let update = endpoints.message().await.unwrap().expect("stream open");
            let set: Vec<ServiceEndpoints> =
                serde_json::from_slice(&update.endpoints_json).unwrap();
            if set.iter().any(|s| {
                s.name == "web" && s.alive == ["10.200.0.9".parse::<std::net::Ipv4Addr>().unwrap()]
            }) {
                break;
            }
        }
    })
    .await
    .expect("the task's address reaches the endpoints");

    // Silent for three periods, the node is down; heard from, it is up.
    beating.abort();
    until("w1 down", || {
        node_state(&first, "w1").as_deref() == Some("down")
    })
    .await;
    // Its task lost with it, the node may no longer read the task's
    // secrets, from either manager.
    let orphaned = |m: &Running| {
        m.store
            .get(&key)
            .unwrap()
            .is_some_and(|t| t.status["state"] == "orphaned")
    };
    until("the task is orphaned on both managers", || {
        orphaned(&first) && orphaned(&follower)
    })
    .await;
    assert_eq!(
        data("token").await.unwrap_err().code(),
        Code::PermissionDenied
    );
    let beat = d1
        .clone()
        .heartbeat(HeartbeatRequest::default())
        .await
        .unwrap()
        .into_inner();
    assert_eq!(beat.period_ms, HEARTBEAT.as_millis() as u32);
    assert_eq!(beat.managers.len(), 2, "{beat:?}");
    until("w1 up", || {
        node_state(&first, "w1").as_deref() == Some("ready")
    })
    .await;

    drop((stream, endpoints, peers));
    for m in [first, follower] {
        m.stop().await;
    }
}

fn object(kind: &str, namespace: &str, name: &str, spec: serde_json::Value) -> ApplyRequest {
    apply(Object {
        kind: kind.into(),
        namespace: namespace.into(),
        name: name.into(),
        spec_json: spec.to_string().into_bytes(),
        ..Default::default()
    })
}

fn binding(namespace: &str, user: &str, role: &str) -> ApplyRequest {
    object(
        "RoleBinding",
        namespace,
        user,
        serde_json::json!({ "user": user, "role": role }),
    )
}

/// The message of a refusal.
fn denied<T>(r: Result<T, tonic::Status>) -> String {
    match r {
        Err(e) if e.code() == Code::PermissionDenied => e.message().to_owned(),
        Err(e) => panic!("{e}"),
        Ok(_) => panic!("allowed"),
    }
}

fn get(kind: &str, namespace: &str, name: &str) -> ObjectRef {
    ObjectRef {
        kind: kind.into(),
        namespace: namespace.into(),
        name: name.into(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn usage_shows_what_the_caller_may_read() {
    let ca = Ca::generate().unwrap();
    let m = Running::start_with(Some(&ca)).await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let admin = m.objects().await;
    eventually(|| {
        let mut admin = admin.clone();
        async move { admin.apply(binding("a", "alice", "view")).await }
    })
    .await;
    let w1 = creds(&ca, "w1", Role::Worker);
    let d1 = DispatcherClient::new(m.channel(Some(&w1)).await.unwrap());
    // Usage is believed only of a node's own tasks: w1 runs web in a and b.
    eventually(|| {
        let mut d = d1.clone();
        async move {
            d.register(RegisterRequest {
                node: String::new(),
                status_json: br#"{"state":"ready"}"#.to_vec(),
                ..Default::default()
            })
            .await
        }
    })
    .await;
    for namespace in ["a", "b"] {
        let object = Object {
            namespace: namespace.into(),
            ..service("web", 1)
        };
        eventually(|| {
            let mut admin = admin.clone();
            let object = object.clone();
            async move { admin.apply(apply(object)).await }
        })
        .await;
    }
    until("web runs on w1 in both namespaces", || {
        ["a", "b"].iter().all(|ns| {
            let key = legion_api::ObjectKey::new(legion_api::Kind::Task, ns, "web-1-1");
            m.store
                .get(&key)
                .unwrap()
                .is_some_and(|t| t.spec["node"] == "w1")
        })
    })
    .await;
    let task = |namespace: &str, cpu_percent| legion_proto::v1::TaskUsage {
        namespace: namespace.into(),
        task: "web-1-1".into(),
        cpu_percent,
        memory_bytes: 1 << 20,
    };
    eventually(|| {
        let mut d = d1.clone();
        let usage = vec![task("a", 25.0), task("b", 50.0)];
        async move {
            d.heartbeat(HeartbeatRequest {
                node: String::new(),
                usage,
                ..Default::default()
            })
            .await
        }
    })
    .await;
    let usage = |mut c: ClusterClient<Channel>, namespace: &str| {
        let req = legion_proto::v1::UsageRequest {
            namespace: namespace.into(),
            system: false,
        };
        async move { c.usage(req).await }
    };
    let seen = |u: legion_proto::v1::UsageResponse| -> Vec<(String, String, f64)> {
        u.nodes
            .into_iter()
            .flat_map(|n| {
                let node = n.node;
                n.tasks
                    .into_iter()
                    .map(move |t| (node.clone(), t.namespace, t.cpu_percent))
            })
            .collect()
    };
    let row = |ns: &str, cpu| ("w1".to_owned(), ns.to_owned(), cpu);

    // The admin sees every task, by node; one namespace when asked.
    let all = usage(m.cluster().await, "").await.unwrap().into_inner();
    assert_eq!(seen(all), [row("a", 25.0), row("b", 50.0)]);
    let b = usage(m.cluster().await, "b").await.unwrap().into_inner();
    assert_eq!(seen(b), [row("b", 50.0)]);
    // A user, only the namespaces they may read in.
    let alice = ClusterClient::new(
        m.channel(Some(&creds(&ca, "alice", Role::User)))
            .await
            .unwrap(),
    );
    let mine = usage(alice.clone(), "").await.unwrap().into_inner();
    assert_eq!(seen(mine), [row("a", 25.0)]);
    denied(usage(alice.clone(), "b").await);

    // Followed, the same: what she may read at once, then again when a
    // report changes it, without asking.
    let mut follow = alice
        .clone()
        .watch_usage(legion_proto::v1::UsageRequest {
            namespace: String::new(),
            system: false,
        })
        .await
        .unwrap()
        .into_inner();
    let first = follow.message().await.unwrap().unwrap();
    assert_eq!(seen(first), [row("a", 25.0)]);
    let mut d = d1.clone();
    d.heartbeat(HeartbeatRequest {
        node: String::new(),
        usage: vec![task("a", 75.0), task("b", 10.0)],
        ..Default::default()
    })
    .await
    .unwrap();
    let next = tokio::time::timeout(Duration::from_secs(10), follow.message())
        .await
        .expect("the report is sent on within seconds")
        .unwrap()
        .unwrap();
    assert_eq!(seen(next), [row("a", 75.0)]);
    let mut alice = alice;
    denied(
        alice
            .watch_usage(legion_proto::v1::UsageRequest {
                namespace: "b".into(),
                system: false,
            })
            .await,
    );

    // The history followed: what she may read, at once; another
    // namespace's refused, a task without its namespace too.
    let history = |namespace: &str, task: &str| legion_proto::v1::UsageHistoryRequest {
        namespace: namespace.into(),
        task: task.into(),
        range_ms: 0,
    };
    let mut follow = alice
        .watch_usage_history(history("a", ""))
        .await
        .unwrap()
        .into_inner();
    let first = follow.message().await.unwrap().unwrap();
    assert_eq!(first.step_ms, 15_000);
    assert!(
        !first.tasks.is_empty() && first.tasks.iter().all(|t| t.namespace == "a"),
        "{first:?}"
    );
    denied(alice.watch_usage_history(history("b", "")).await);
    let err = alice
        .watch_usage_history(history("", "web-1-1"))
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::InvalidArgument, "{err}");

    // The CA followed: the admin's, refused to her.
    denied(alice.watch_ca(legion_proto::v1::WatchCaRequest {}).await);
    let mut ca_follow = m
        .cluster()
        .await
        .watch_ca(legion_proto::v1::WatchCaRequest {})
        .await
        .unwrap()
        .into_inner();
    let ca_now = ca_follow.message().await.unwrap().unwrap();
    assert!(!ca_now.digest.is_empty(), "{ca_now:?}");
    assert!(ca_now.previous_digest.is_empty(), "{ca_now:?}");

    // The status followed, by anyone: again once a change is applied.
    let mut status = alice
        .watch_status(legion_proto::v1::StatusRequest {})
        .await
        .unwrap()
        .into_inner();
    let before = status.message().await.unwrap().unwrap().applied_version;
    admin
        .clone()
        .apply(apply(Object {
            namespace: "a".into(),
            ..service("api", 0)
        }))
        .await
        .unwrap();
    let after = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let s = status.message().await.unwrap().unwrap();
            if s.applied_version > before {
                return s.applied_version;
            }
        }
    })
    .await
    .expect("the status is sent again within seconds");
    assert!(after > before);
}

/// A manager forwards a user's request with the user's name, and the leader
/// checks the user's rights again rather than granting the manager's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_leader_checks_users_a_manager_forwards() {
    let ca = Ca::generate().unwrap();
    let m = Running::start_with(Some(&ca)).await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let admin = m.objects().await;
    eventually(|| {
        let mut admin = admin.clone();
        async move { admin.apply(binding("a", "alice", "view")).await }
    })
    .await;
    let manager = ObjectsClient::new(
        m.channel(Some(&creds(&ca, "m2", Role::Manager)))
            .await
            .unwrap(),
    );
    let as_alice = |kind: &str, namespace: &str| {
        let mut req = tonic::Request::new(get(kind, namespace, "web"));
        req.metadata_mut()
            .insert("legion-forwarded", "1".parse().unwrap());
        req.metadata_mut()
            .insert("legion-forwarded-for", "alice".parse().unwrap());
        req
    };
    // Alice may not read in b, nor read Secrets in a; the manager may.
    let why = denied(manager.clone().get(as_alice("Service", "b")).await);
    assert!(
        why.contains("user alice has no role in namespace b"),
        "{why}"
    );
    denied(manager.clone().get(as_alice("Secret", "a")).await);
    let code = |r: Result<tonic::Response<Object>, tonic::Status>| r.err().map(|e| e.code());
    assert_eq!(
        code(manager.clone().get(as_alice("Service", "a")).await),
        Some(Code::NotFound)
    );
    assert_eq!(
        code(manager.clone().get(get("Secret", "b", "web")).await),
        Some(Code::NotFound)
    );
    m.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn users_act_within_their_role_bindings() {
    let ca = Ca::generate().unwrap();
    let m = Running::start_with(Some(&ca)).await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let mut admin = m.objects().await;
    let web = |ns: &str| {
        let mut s = service("web", 1);
        s.namespace = ns.into();
        apply(s)
    };
    for req in [
        web("a"),
        web("b"),
        object(
            "Secret",
            "a",
            "key",
            serde_json::json!({ "text": "s3cret" }),
        ),
        binding("a", "alice", "view"),
        binding("a", "bob", "edit"),
        binding("a", "carol", "admin"),
    ] {
        eventually(|| {
            let mut admin = admin.clone();
            let req = req.clone();
            async move { admin.apply(req).await }
        })
        .await;
    }
    let user = |name: &str| {
        let creds = creds(&ca, name, Role::User);
        let m = &m;
        async move {
            let channel = m.channel(Some(&creds)).await.unwrap();
            (
                ObjectsClient::new(channel.clone()),
                ClusterClient::new(channel),
            )
        }
    };

    // view reads its namespace, but not Secrets, and changes nothing.
    let (mut alice, mut alice_cluster) = user("alice").await;
    alice.get(get("Service", "a", "web")).await.unwrap();
    let why = denied(alice.get(get("Service", "b", "web")).await);
    assert!(why.contains("no role in namespace b"), "{why}");
    let why = denied(alice.get(get("Secret", "a", "key")).await);
    assert!(why.contains("takes edit"), "{why}");
    denied(alice.apply(web("a")).await);
    // Across namespaces, only what it may read; nothing cluster-scoped.
    let all = alice
        .list(ListRequest {
            kind: "Service".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    let seen: Vec<&str> = all.objects.iter().map(|o| o.namespace.as_str()).collect();
    assert_eq!(seen, ["a"]);
    denied(
        alice
            .list(ListRequest {
                kind: "Node".into(),
                ..Default::default()
            })
            .await,
    );
    denied(alice_cluster.init(InitRequest {}).await);
    denied(
        alice_cluster
            .join_token(JoinTokenRequest {
                role: "worker".into(),
                rotate: false,
            })
            .await,
    );
    alice_cluster.status(StatusRequest {}).await.unwrap();

    // A watch of every namespace shows only its own.
    let from = all.version;
    let mut events = alice
        .watch(WatchRequest {
            kind: "Service".into(),
            from_version: from,
        })
        .await
        .unwrap()
        .into_inner();
    let mut other = service("other", 1);
    other.namespace = "b".into();
    admin.apply(apply(other)).await.unwrap();
    let mut mine = service("mine", 1);
    mine.namespace = "a".into();
    admin.apply(apply(mine)).await.unwrap();
    // The controller writes statuses meanwhile: read until "mine".
    loop {
        let event = tokio::time::timeout(Duration::from_secs(10), events.message())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let o = event.object.unwrap();
        assert_eq!(o.namespace, "a", "{} from another namespace", o.name);
        if o.name == "mine" {
            break;
        }
    }

    // edit reads Secrets and changes objects, but not RoleBindings, and
    // only in its namespace.
    let (mut bob, _) = user("bob").await;
    bob.get(get("Secret", "a", "key")).await.unwrap();
    bob.apply(web("a")).await.unwrap();
    let why = denied(bob.apply(binding("a", "bob", "admin")).await);
    assert!(why.contains("takes admin"), "{why}");
    denied(bob.apply(web("b")).await);
    denied(
        bob.delete(DeleteRequest {
            r#ref: Some(get("Service", "b", "web")),
            ..Default::default()
        })
        .await,
    );

    // Sessions with tasks: logs take view, exec and port-forward edit. The
    // service has no running task (no node), which is as far as a
    // permitted session gets here.
    let session = |name: &str, namespace: &str, action: Action| {
        let creds = creds(&ca, name, Role::User);
        let m = &m;
        let namespace = namespace.to_owned();
        async move {
            let channel = m.channel(Some(&creds)).await.unwrap();
            let open = SessionFrame {
                frame: Some(Frame::Open(SessionOpen {
                    namespace,
                    task: "web".into(),
                    container: String::new(),
                    action: Some(action),
                })),
            };
            PodsClient::new(channel)
                .session(tokio_stream::iter([open]))
                .await
                .map(drop)
        }
    };
    let logs = || Action::Logs(LogsOptions::default());
    let exec = || {
        Action::Exec(ExecOptions {
            command: vec!["sh".into()],
            ..Default::default()
        })
    };
    let refused = |r: Result<(), tonic::Status>| {
        let s = r.unwrap_err();
        (s.code(), s.message().to_owned())
    };
    let no_task = (
        Code::FailedPrecondition,
        "service web has no running task".to_owned(),
    );
    assert_eq!(refused(session("alice", "a", logs()).await), no_task);
    let why = denied(session("alice", "a", exec()).await);
    assert!(why.contains("to change Tasks takes edit"), "{why}");
    denied(session("alice", "a", Action::Port(80)).await);
    denied(session("alice", "b", logs()).await);
    assert_eq!(refused(session("bob", "a", exec()).await), no_task);
    assert_eq!(
        refused(session("bob", "a", Action::Port(80)).await),
        no_task
    );
    denied(session("bob", "b", exec()).await);

    // admin manages the namespace's bindings.
    let (mut carol, _) = user("carol").await;
    carol.apply(binding("a", "dave", "view")).await.unwrap();
    denied(carol.apply(binding("b", "dave", "view")).await);

    // Rights live in the bindings: deleting one takes them away at once.
    admin
        .delete(DeleteRequest {
            r#ref: Some(get("RoleBinding", "a", "alice")),
            ..Default::default()
        })
        .await
        .unwrap();
    denied(alice.get(get("Service", "a", "web")).await);
    // Her watch, open since before, ends saying so, rather than go quiet
    // on namespace a.
    let ended = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            match events.message().await {
                Ok(Some(_)) => continue,
                other => return other,
            }
        }
    })
    .await
    .expect("alice's watch ends");
    let why = denied(ended);
    assert!(why.contains("no role in namespace a"), "{why}");

    // Only the cluster admin certifies users.
    let (key_pem, csr) = legion_pki::request().unwrap();
    let issue = |name: &str| legion_proto::v1::IssueUserRequest {
        name: name.into(),
        csr_pem: csr.clone(),
        days: 7,
    };
    denied(alice_cluster.issue_user(issue("eve")).await);
    let issued = m
        .cluster()
        .await
        .issue_user(issue("eve"))
        .await
        .unwrap()
        .into_inner();
    let bundle = legion_pki::Bundle {
        cert_pem: issued.cert_pem,
        key_pem,
        ca_pem: issued.ca_pem,
    };
    assert_eq!(bundle.identity().unwrap(), Identity::new("eve", Role::User));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn namespace_quotas_refuse_what_would_not_fit() {
    let m = Running::start().await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let api = m.objects().await;
    let try_apply = |req: ApplyRequest| {
        let api = api.clone();
        async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            loop {
                match api.clone().apply(req.clone()).await {
                    Err(s)
                        if s.code() == Code::Unavailable
                            && tokio::time::Instant::now() < deadline =>
                    {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    r => return r.map(|_| ()),
                }
            }
        }
    };
    let refused = |r: Result<(), tonic::Status>| match r {
        Err(e) if e.code() == Code::FailedPrecondition => e.message().to_owned(),
        other => panic!("{other:?}"),
    };
    let quota =
        |q: serde_json::Value| object("Namespace", "", "team", serde_json::json!({ "quota": q }));
    let svc = |name: &str, replicas: u32, cpu: Option<&str>| {
        let resources = match cpu {
            Some(c) => serde_json::json!({ "requests": { "cpu": c } }),
            None => serde_json::json!({}),
        };
        object(
            "Service",
            "team",
            name,
            serde_json::json!({ "replicas": replicas, "pod": { "containers": [
                { "name": "c", "image": "c:1", "resources": resources }
            ] } }),
        )
    };
    let volume = |name: &str, size: Option<&str>| {
        let spec = match size {
            Some(s) => serde_json::json!({ "size": s }),
            None => serde_json::json!({}),
        };
        object("Volume", "team", name, spec)
    };

    try_apply(quota(
        serde_json::json!({ "cpu": "1", "tasks": 3, "volumes": 1, "storage": "10Gi" }),
    ))
    .await
    .unwrap();
    // Under a CPU quota, a pod must say what it needs.
    let why = refused(try_apply(svc("web", 2, None)).await);
    assert!(why.contains("must request cpu"), "{why}");
    try_apply(svc("web", 2, Some("400m"))).await.unwrap();
    assert_eq!(
        refused(try_apply(svc("api", 2, Some("300m"))).await),
        "over the quota of namespace team: cpu 1400m of 1, tasks 4 of 3"
    );
    // Room made, it fits.
    try_apply(svc("web", 1, Some("400m"))).await.unwrap();
    try_apply(svc("api", 2, Some("300m"))).await.unwrap();
    // So must a Job's and a CronJob's, whose tasks the scheduler holds to
    // the quota.
    let job = |cpu: Option<&str>| {
        let resources = match cpu {
            Some(c) => serde_json::json!({ "requests": { "cpu": c } }),
            None => serde_json::json!({}),
        };
        serde_json::json!({ "pod": { "containers": [
            { "name": "c", "image": "c:1", "resources": resources }
        ] } })
    };
    let why = refused(try_apply(object("Job", "team", "once", job(None))).await);
    assert!(why.contains("must request cpu"), "{why}");
    try_apply(object("Job", "team", "once", job(Some("100m"))))
        .await
        .unwrap();
    let cron = |cpu| serde_json::json!({ "schedule": "0 3 * * *", "job": job(cpu) });
    let why = refused(try_apply(object("CronJob", "team", "nightly", cron(None))).await);
    assert!(why.contains("must request cpu"), "{why}");
    try_apply(object("CronJob", "team", "nightly", cron(Some("100m"))))
        .await
        .unwrap();

    // Volumes: counted, and sized under a storage quota.
    let why = refused(try_apply(volume("data", None)).await);
    assert!(why.contains("needs a size"), "{why}");
    try_apply(volume("data", Some("10Gi"))).await.unwrap();
    assert_eq!(
        refused(try_apply(volume("logs", Some("1Gi"))).await),
        "over the quota of namespace team: volumes 2 of 1, storage 11Gi of 10Gi"
    );
    // A volume of another driver takes no storage, so has no size, and is
    // counted all the same.
    let nfs = object(
        "Volume",
        "team",
        "shared",
        serde_json::json!({ "driver": "nfs", "nfs": { "server": "files", "path": "/export" } }),
    );
    assert_eq!(
        refused(try_apply(nfs).await),
        "over the quota of namespace team: volumes 2 of 1"
    );

    // Under a lowered quota, shrinking still goes through; growing does not.
    try_apply(quota(serde_json::json!({ "tasks": 1 })))
        .await
        .unwrap();
    try_apply(svc("api", 1, Some("300m"))).await.unwrap();
    refused(try_apply(svc("api", 2, Some("300m"))).await);

    // Other namespaces are not limited.
    let mut free = svc("api", 50, None);
    free.object.as_mut().unwrap().namespace = "other".into();
    try_apply(free).await.unwrap();

    // A stateful service's claims count as the Volumes they make, made or
    // not, and once only.
    try_apply(object(
        "Namespace",
        "",
        "store",
        serde_json::json!({ "quota": { "volumes": 2, "storage": "3Gi" } }),
    ))
    .await
    .unwrap();
    let db = |replicas: u32, size: Option<&str>| {
        let claim = match size {
            Some(s) => serde_json::json!({ "size": s }),
            None => serde_json::json!({}),
        };
        object(
            "Service",
            "store",
            "db",
            serde_json::json!({ "mode": "stateful", "replicas": replicas, "pod": {
                "containers": [{ "name": "c", "image": "c:1",
                                 "volumeMounts": [{ "name": "data", "path": "/data" }] }],
                "volumes": [{ "name": "data", "claim": claim }],
            } }),
        )
    };
    let why = refused(try_apply(db(2, None)).await);
    assert!(why.contains("claim data needs a size"), "{why}");
    assert_eq!(
        refused(try_apply(db(3, Some("1Gi"))).await),
        "over the quota of namespace store: volumes 3 of 2"
    );
    try_apply(db(2, Some("1Gi"))).await.unwrap();
    let mut extra = volume("extra", Some("1Gi"));
    extra.object.as_mut().unwrap().namespace = "store".into();
    assert_eq!(
        refused(try_apply(extra.clone()).await),
        "over the quota of namespace store: volumes 3 of 2"
    );
    // Made by the controller, they still count once.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let list = api
            .clone()
            .list(ListRequest {
                kind: "Volume".into(),
                namespace: "store".into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner();
        if list.objects.len() == 2 {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "volumes not made");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    try_apply(db(2, Some("1Gi"))).await.unwrap();
    refused(try_apply(extra).await);
    // Growing the claim grows the Volumes, so it counts at its new size.
    assert_eq!(
        refused(try_apply(db(2, Some("2Gi"))).await),
        "over the quota of namespace store: storage 4Gi of 3Gi"
    );
    m.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn namespaces_decide_how_far_jails_loosen() {
    let m = Running::start().await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let api = m.objects().await;
    let try_apply = |req: ApplyRequest| {
        let mut api = api.clone();
        async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            loop {
                match api.apply(req.clone()).await {
                    Err(s)
                        if s.code() == Code::Unavailable
                            && tokio::time::Instant::now() < deadline =>
                    {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    r => return r.map(|_| ()),
                }
            }
        }
    };
    let pod = |security: serde_json::Value| {
        serde_json::json!({ "containers": [
            { "name": "c", "image": "c:1", "security": security }
        ] })
    };
    let svc = |security| {
        object(
            "Service",
            "team",
            "ping",
            serde_json::json!({ "pod": pod(security) }),
        )
    };
    let job = |security| {
        object(
            "Job",
            "team",
            "fsck",
            serde_json::json!({ "pod": pod(security) }),
        )
    };
    let cron = |security| {
        object(
            "CronJob",
            "team",
            "nightly",
            serde_json::json!({ "schedule": "0 3 * * *", "job": { "pod": pod(security) } }),
        )
    };
    let raw = serde_json::json!({ "allow": ["rawSockets"] });
    let low = serde_json::json!({ "securelevel": -1, "enforceStatfs": 1 });

    // Without a word from the namespace, nothing is loosened.
    try_apply(svc(serde_json::json!({}))).await.unwrap();
    assert_eq!(
        denied(try_apply(svc(raw.clone())).await),
        "namespace team does not allow its containers' jails rawSockets \
         (the cluster admin sets spec.security.allow on the Namespace)"
    );
    try_apply(object("Namespace", "", "team", serde_json::json!({})))
        .await
        .unwrap();
    denied(try_apply(svc(raw.clone())).await);

    try_apply(object(
        "Namespace",
        "",
        "team",
        serde_json::json!({ "security": { "allow": ["rawSockets", "securelevel"] } }),
    ))
    .await
    .unwrap();
    try_apply(svc(raw.clone())).await.unwrap();
    let why = denied(try_apply(job(low.clone())).await);
    assert!(why.contains("jails enforceStatfs ("), "{why}");
    let why = denied(try_apply(cron(low)).await);
    assert!(why.contains("jails enforceStatfs ("), "{why}");
    try_apply(cron(serde_json::json!({ "securelevel": 0 })))
        .await
        .unwrap();
    m.stop().await;
}

#[tokio::test]
async fn the_leader_reports_the_cluster() {
    let m = Running::start().await;
    let before = m.metrics.collect().finish();
    assert!(before.contains("\nlegion_raft_leader 0\n"), "{before}");
    assert!(!before.contains("legion_tasks"), "{before}");

    m.cluster().await.init(InitRequest {}).await.unwrap();
    let api = m.objects().await;
    let apply = |req: ApplyRequest| {
        let mut api = api.clone();
        async move {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
            loop {
                match api.apply(req.clone()).await {
                    Err(s)
                        if s.code() == Code::Unavailable
                            && tokio::time::Instant::now() < deadline =>
                    {
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    r => return r.unwrap(),
                }
            }
        }
    };
    apply(object(
        "Namespace",
        "",
        "team",
        serde_json::json!({ "quota": { "tasks": 5, "volumes": 3 } }),
    ))
    .await;
    apply(object(
        "Service",
        "team",
        "web",
        serde_json::json!({ "replicas": 2, "pod": { "containers": [{ "name": "c", "image": "c:1" }] } }),
    ))
    .await;
    apply(object("Volume", "team", "data", serde_json::json!({}))).await;
    apply(object(
        "Volume",
        "team",
        "pg",
        serde_json::json!({ "size": "2Gi" }),
    ))
    .await;

    // The controllers make the tasks; with no node, they wait.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let text = loop {
        let text = m.metrics.collect().finish();
        if text.contains("legion_tasks{namespace=\"team\",state=\"pending\"} 2\n") {
            break text;
        }
        assert!(tokio::time::Instant::now() < deadline, "{text}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    for line in [
        "legion_raft_leader 1",
        "legion_raft_voters 1",
        "legion_objects{kind=\"Namespace\",namespace=\"\"} 1",
        "legion_objects{kind=\"Service\",namespace=\"team\"} 1",
        "legion_objects{kind=\"Task\",namespace=\"team\"} 2",
        "legion_tasks{namespace=\"team\",state=\"running\"} 0",
        "legion_task_restarts{namespace=\"team\",task=\"web-1-1\",service=\"web\",node=\"\"} 0",
        "legion_task_info{namespace=\"team\",service=\"web\",task=\"web-1-1\",node=\"\",state=\"pending\",container=\"c\",image=\"c:1\"} 1",
        "legion_service_replicas{namespace=\"team\",service=\"web\"} 2",
        "legion_service_ready_tasks{namespace=\"team\",service=\"web\"} 0",
        "legion_nodes{state=\"ready\"} 0",
        "legion_quota_limit{namespace=\"team\",resource=\"tasks\"} 5",
        "legion_quota_limit{namespace=\"team\",resource=\"volumes\"} 3",
        "legion_quota_used{namespace=\"team\",resource=\"tasks\"} 0",
        "legion_quota_used{namespace=\"team\",resource=\"volumes\"} 2",
        "legion_volume_size_bytes{namespace=\"team\",volume=\"pg\",node=\"\"} 2147483648",
    ] {
        assert!(text.contains(&format!("\n{line}\n")), "{line} in:\n{text}");
    }
    assert!(!text.contains("resource=\"cpu\""), "{text}");

    // A scraper holding on does not keep the store open; what it reads
    // then is the requests the manager answered.
    let metrics = m.metrics.clone();
    m.stop().await;
    let text = metrics.collect().finish();
    assert!(
        text.starts_with("# HELP legion_api_requests_total"),
        "{text}"
    );
    assert!(!text.contains("legion_raft"), "{text}");
}

#[tokio::test]
async fn requests_are_counted_by_method_and_code_and_timed() {
    let m = Running::start().await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let mut api = m.objects().await;
    let missing = ObjectRef {
        kind: "Service".into(),
        namespace: String::new(),
        name: "none".into(),
    };
    for _ in 0..2 {
        assert_eq!(
            api.get(missing.clone()).await.unwrap_err().code(),
            Code::NotFound
        );
    }
    // A stream the client drops ends cancelled.
    let events = api
        .watch(WatchRequest {
            kind: "Service".into(),
            from_version: 0,
        })
        .await
        .unwrap()
        .into_inner();
    drop(events);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let text = loop {
        let text = m.metrics.collect().finish();
        let watch = "legion_api_requests_total{service=\"legion.v1.Objects\",\
                     method=\"Watch\",code=\"Cancelled\"} 1\n";
        if text.contains(watch) {
            break text;
        }
        assert!(tokio::time::Instant::now() < deadline, "{text}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    for line in [
        "legion_api_requests_total{service=\"legion.v1.Cluster\",method=\"Init\",code=\"Ok\"} 1",
        "legion_api_requests_total{service=\"legion.v1.Objects\",method=\"Get\",code=\"NotFound\"} 2",
        "legion_api_request_duration_seconds_count{service=\"legion.v1.Objects\",method=\"Get\"} 2",
        "legion_api_request_duration_seconds_bucket{service=\"legion.v1.Objects\",method=\"Get\",le=\"+Inf\"} 2",
        "legion_api_request_duration_seconds_count{service=\"legion.v1.Objects\",method=\"Watch\"} 1",
    ] {
        assert!(text.contains(&format!("\n{line}\n")), "{line} in:\n{text}");
    }
    m.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_restored_manager_leads_alone_and_ignores_the_old_cluster() {
    let mut managers = Vec::new();
    for _ in 0..3 {
        managers.push(Running::start().await);
    }
    form_cluster(&managers).await;
    let follower = managers[2].objects().await;
    for n in 0..10 {
        eventually(|| {
            let mut follower = follower.clone();
            async move { follower.apply(apply(service(&format!("s{n}"), 1))).await }
        })
        .await;
    }

    // Through a follower, which forwards to the leader.
    let third = &managers[2];
    let mut chunks = eventually(|| async move {
        third
            .cluster()
            .await
            .backup(legion_proto::v1::BackupRequest {})
            .await
    })
    .await
    .into_inner();
    let mut json = Vec::new();
    while let Some(chunk) = chunks.message().await.unwrap() {
        json.extend(chunk.data);
    }
    let backup: legion_store::Backup = serde_json::from_slice(&json).unwrap();
    let services = |objects: &[legion_api::Object]| {
        objects
            .iter()
            .filter(|o| o.kind == legion_api::Kind::Service)
            .count()
    };
    assert_eq!(services(&backup.objects), 10);
    assert_eq!(backup.managers.len(), 3);

    // Restored at the same address while the other two carry on: they
    // must not pull it back into the old cluster with what they wrote.
    eventually(|| {
        let mut follower = follower.clone();
        async move { follower.apply(apply(service("lost", 1))).await }
    })
    .await;
    let first = managers.remove(0);
    let addr = first.addr.clone();
    let dir = first.stop_keeping().await;
    let id = legion_manager::node_id(dir.path()).unwrap();
    legion_store::set_aside(dir.path(), "old").unwrap();
    legion_store::restore(dir.path(), id, &addr, &backup, None).unwrap();
    let listener = loop {
        match TcpListener::bind(&addr).await {
            Ok(l) => break l,
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    };
    let restored = Running::serve(dir, listener, None, None).await;
    let raft = restored.store.raft.clone();
    raft.wait(Some(Duration::from_secs(10)))
        .current_leader(id, "lead the restored cluster")
        .await
        .unwrap();
    // The old cluster elects at ever higher terms and keeps writing.
    for _ in 0..3 {
        for m in &managers {
            let _ = m.store.raft.trigger().elect().await;
            tokio::time::sleep(Duration::from_millis(300)).await;
        }
        // Elections forced on both at once can split their votes for a
        // while on a loaded host (it took over 10 s on the lab's VMs).
        eventually_within(Duration::from_secs(30), || {
            let mut follower = follower.clone();
            async move { follower.apply(apply(service("lost", 2))).await }
        })
        .await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    let api = restored.objects().await;
    eventually(|| {
        let mut api = api.clone();
        async move { api.apply(apply(service("after", 1))).await }
    })
    .await;
    let m = raft.metrics().borrow().clone();
    assert_eq!(m.current_leader, Some(id));
    assert_eq!(
        m.membership_config.membership().nodes().count(),
        1,
        "{:?}",
        m.membership_config
    );
    let listed = restored
        .store
        .list(legion_api::Kind::Service, None)
        .unwrap()
        .objects;
    let names: Vec<_> = listed.iter().map(|o| o.metadata.name.as_str()).collect();
    assert_eq!(names.len(), 11, "{names:?}");
    assert!(names.contains(&"after") && !names.contains(&"lost"));

    restored.stop().await;
    for m in managers {
        m.stop().await;
    }
}

/// Deleting a task that has not ended stops it: it stays until its agent
/// reports it gone, and its slot gets no other task before then.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deleting_a_running_task_stops_it_first() {
    let m = Running::start_steady().await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let d = DispatcherClient::new(m.channel(None).await.unwrap());
    let register = || {
        let mut d = d.clone();
        async move {
            d.register(RegisterRequest {
                node: "w1".into(),
                status_json: br#"{"state":"ready"}"#.to_vec(),
                ..Default::default()
            })
            .await
        }
    };
    eventually(register).await;
    apply_json(
        &m,
        "Service",
        "web",
        serde_json::json!({
            "replicas": 1,
            "pod": { "containers": [{ "name": "web", "image": "web:1" }] },
        }),
    )
    .await;
    let tasks = |m: &Running| {
        m.store
            .list(legion_api::Kind::Task, Some("default"))
            .unwrap()
            .objects
    };
    until("the task is assigned", || {
        tasks(&m).iter().any(|t| t.spec["node"] == "w1")
    })
    .await;
    let task = tasks(&m).remove(0);
    let report = |state: &str| ReportRequest {
        node: "w1".into(),
        namespace: "default".into(),
        name: task.metadata.name.clone(),
        uid: task.metadata.uid.clone(),
        status_json: format!(r#"{{"state":"{state}"}}"#).into_bytes(),
    };
    d.clone().report(report("running")).await.unwrap();
    let key = task.key();
    until("it runs", || {
        m.store.get(&key).unwrap().unwrap().status["state"] == "running"
    })
    .await;

    let objects = m.objects().await;
    let delete = || {
        let mut objects = objects.clone();
        let r#ref = Some(get("Task", "default", &task.metadata.name));
        async move {
            objects
                .delete(DeleteRequest {
                    r#ref,
                    ..Default::default()
                })
                .await
        }
    };
    delete().await.unwrap();
    let stopping = m.store.get(&key).unwrap().expect("still there");
    assert_eq!(stopping.spec["desiredState"], "shutdown");
    // Deleting it again changes nothing.
    delete().await.unwrap();
    tokio::time::sleep(Duration::from_millis(700)).await;
    let now = tasks(&m);
    assert_eq!(now.len(), 1, "no replacement while it stops: {now:?}");

    d.clone().report(report("shutdown")).await.unwrap();
    until("a replacement once it has stopped", || tasks(&m).len() == 2).await;
    // Ended, it goes when deleted.
    delete().await.unwrap();
    assert!(m.store.get(&key).unwrap().is_none());
    m.stop().await;
}

/// A task its node rejected never had a pod: no session opens on it, even
/// named directly.
/// A follower authorizes a session on what the leader has committed: it
/// sees a Service written just before, and cut off from the leader it
/// refuses sessions rather than going by what its replica last held (a
/// RoleBinding revoked since, say).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_opens_sessions_only_as_the_leader_has_it() {
    let mut managers = Vec::new();
    for _ in 0..3 {
        managers.push(Running::start().await);
    }
    form_cluster(&managers).await;
    let open = |task: &str| SessionFrame {
        frame: Some(Frame::Open(SessionOpen {
            namespace: "default".into(),
            task: task.into(),
            container: String::new(),
            action: Some(Action::Logs(LogsOptions::default())),
        })),
    };
    async fn session(m: &Running, open: SessionFrame) -> tonic::Status {
        PodsClient::new(m.channel(None).await.unwrap())
            .session(tokio_stream::iter([open]))
            .await
            .map(drop)
            .unwrap_err()
    }
    let leader = managers[0].objects().await;
    for n in 0..5 {
        let name = format!("web{n}");
        eventually(|| {
            let mut leader = leader.clone();
            let name = name.clone();
            async move { leader.apply(apply(service(&name, 1))).await }
        })
        .await;
        // At once on the follower: the Service is there (no task runs on
        // a node, there being none), never unknown.
        let refused = session(&managers[2], open(&name)).await;
        assert_eq!(refused.code(), Code::FailedPrecondition, "{refused}");
    }

    // The leader and the other follower gone, the last one is cut off.
    let follower = managers.pop().unwrap();
    for m in managers {
        m.stop().await;
    }
    let refused = session(&follower, open("web0")).await;
    assert_eq!(refused.code(), Code::Unavailable, "{refused}");
    follower.stop().await;
}

/// A watch checks rights against the follower's store as each event goes
/// out: one cut off from the leader may lack a revocation, so serves none
/// of its history, just as it reads nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_cut_off_from_the_leader_opens_no_watch() {
    let mut managers = Vec::new();
    for _ in 0..3 {
        managers.push(Running::start().await);
    }
    form_cluster(&managers).await;
    let leader = managers[0].objects().await;
    eventually(|| {
        let mut leader = leader.clone();
        async move { leader.apply(apply(service("web", 1))).await }
    })
    .await;
    async fn watch(m: &Running) -> Result<(), tonic::Status> {
        m.objects()
            .await
            .watch(WatchRequest {
                kind: "Service".into(),
                from_version: 0,
            })
            .await
            .map(drop)
    }
    // Caught up, it watches.
    eventually(|| watch(&managers[2])).await;

    let follower = managers.pop().unwrap();
    for m in managers {
        m.stop().await;
    }
    let refused = watch(&follower).await.unwrap_err();
    assert_eq!(refused.code(), Code::Unavailable, "{refused}");
    follower.stop().await;
}

/// A leader cut off from the other managers may not know yet that another
/// leads, which counts its nodes' silence: it stops answering heartbeats,
/// so their agents know they are cut off (docs/PARTITIONS.md).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leader_cut_off_from_a_majority_answers_no_heartbeats() {
    let mut managers = Vec::new();
    for _ in 0..3 {
        managers.push(Running::start().await);
    }
    form_cluster(&managers).await;
    let heartbeat = |m: &Running| {
        let m = m.addr.clone();
        async move {
            let channel = tonic::transport::Channel::from_shared(format!("http://{m}"))
                .unwrap()
                .connect()
                .await
                .map_err(|e| tonic::Status::unavailable(e.to_string()))?;
            DispatcherClient::new(channel)
                .heartbeat(HeartbeatRequest {
                    node: "w1".into(),
                    usage: Vec::new(),
                    ..Default::default()
                })
                .await
                .map(drop)
        }
    };
    let register = DispatcherClient::new(managers[0].channel(None).await.unwrap());
    eventually(|| {
        let mut d = register.clone();
        async move {
            d.register(RegisterRequest {
                node: "w1".into(),
                status_json: br#"{"state":"ready"}"#.to_vec(),
                ..Default::default()
            })
            .await
        }
    })
    .await;
    eventually(|| heartbeat(&managers[0])).await;

    let leader = managers.remove(0);
    for m in managers {
        m.stop().await;
    }
    // Within the shortest election timeout (1.5 s here), and a check.
    let start = std::time::Instant::now();
    let refused = loop {
        match heartbeat(&leader).await {
            Err(e) => break e,
            Ok(()) => {
                assert!(
                    start.elapsed() < std::time::Duration::from_secs(4),
                    "still answering"
                );
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }
    };
    assert_eq!(refused.code(), Code::Unavailable, "{refused}");
    assert!(refused.message().contains("majority"), "{refused}");
    leader.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_rejected_task_has_no_sessions() {
    let m = Running::start().await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let d = DispatcherClient::new(m.channel(None).await.unwrap());
    let register = || {
        let mut d = d.clone();
        async move {
            d.register(RegisterRequest {
                node: "w1".into(),
                status_json: br#"{"state":"ready"}"#.to_vec(),
                ..Default::default()
            })
            .await
        }
    };
    eventually(register).await;
    apply_json(
        &m,
        "Service",
        "web",
        serde_json::json!({
            "replicas": 1,
            "pod": { "containers": [{ "name": "web", "image": "web:1" }] },
        }),
    )
    .await;
    let assigned = || {
        m.store
            .list(legion_api::Kind::Task, Some("default"))
            .unwrap()
            .objects
            .into_iter()
            .find(|t| t.spec["node"] == "w1")
    };
    until("the task is assigned", || assigned().is_some()).await;
    let task = assigned().unwrap();
    d.clone()
        .report(ReportRequest {
            node: "w1".into(),
            namespace: "default".into(),
            name: task.metadata.name.clone(),
            uid: task.metadata.uid.clone(),
            status_json: br#"{"state":"rejected","message":"no such image"}"#.to_vec(),
        })
        .await
        .unwrap();
    let key = task.key();
    until("it is rejected", || {
        m.store.get(&key).unwrap().unwrap().status["state"] == "rejected"
    })
    .await;

    let open = SessionFrame {
        frame: Some(Frame::Open(SessionOpen {
            namespace: "default".into(),
            task: task.metadata.name.clone(),
            container: String::new(),
            action: Some(Action::Logs(LogsOptions::default())),
        })),
    };
    let refused = PodsClient::new(m.channel(None).await.unwrap())
        .session(tokio_stream::iter([open]))
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    assert!(
        refused.message().contains("was rejected: no such image"),
        "{}",
        refused.message()
    );
    m.stop().await;
}

/// A Volume in use keeps its storage: an agent would not see the change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_volume_in_use_keeps_its_storage() {
    let m = Running::start().await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    // The host mounts these: the namespace must allow them.
    apply_json(
        &m,
        "Namespace",
        "default",
        serde_json::json!({ "security": { "allow": ["nfsVolumes", "iscsiVolumes"] } }),
    )
    .await;
    let lun = |target: &str| {
        serde_json::json!({
            "driver": "iscsi",
            "iscsi": { "portal": "192.0.2.5", "target": target, "lun": 0 },
        })
    };
    let objects = m.objects().await;
    let try_apply = |spec: serde_json::Value| {
        let objects = objects.clone();
        async move {
            objects
                .clone()
                .apply(object("Volume", "default", "lun", spec))
                .await
        }
    };
    apply_json(&m, "Volume", "lun", lun("iqn.2026-11.test:a")).await;
    // Unused, it may name another LUN.
    try_apply(lun("iqn.2026-11.test:b")).await.unwrap();

    // Held by a node: no. One the cluster knows, or the controller frees the
    // Volume, as a removed node holds nothing.
    m.store
        .raft
        .client_write(legion_store::Command::Put {
            object: legion_api::Object::new(
                legion_api::Kind::Node,
                "",
                "w1",
                serde_json::json!({}),
            ),
            precondition: legion_store::Precondition::None,
        })
        .await
        .unwrap();
    let key = legion_api::ObjectKey::new(legion_api::Kind::Volume, "default", "lun");
    let mut held = m.store.get(&key).unwrap().unwrap();
    held.status = serde_json::json!({ "node": "w1" });
    m.store
        .raft
        .client_write(legion_store::Command::Put {
            object: held.clone(),
            precondition: legion_store::Precondition::None,
        })
        .await
        .unwrap();
    let err = try_apply(lun("iqn.2026-11.test:c")).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
    assert!(err.message().contains("held by node w1"), "{err}");

    // Mounted by a task that has not ended: no either.
    held.status = serde_json::Value::Null;
    m.store
        .raft
        .client_write(legion_store::Command::Put {
            object: held,
            precondition: legion_store::Precondition::None,
        })
        .await
        .unwrap();
    apply_json(
        &m,
        "Service",
        "db",
        serde_json::json!({
            "replicas": 1,
            "pod": {
                "containers": [{
                    "name": "db", "image": "db:1",
                    "volumeMounts": [{ "name": "data", "path": "/data" }],
                }],
                "volumes": [{ "name": "data", "volume": { "name": "lun" } }],
            },
        }),
    )
    .await;
    until("its task", || {
        !m.store
            .list(legion_api::Kind::Task, Some("default"))
            .unwrap()
            .objects
            .is_empty()
    })
    .await;
    let err = try_apply(lun("iqn.2026-11.test:c")).await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
    assert!(err.message().contains("mounted by task"), "{err}");
    m.stop().await;
}

/// A registry on plain HTTP whose one repository, `shop/app`, serves the
/// manifest in `served` for any tag but a signature's, to `bot:hunter2`
/// only.
fn registry(served: std::sync::Arc<std::sync::Mutex<String>>) -> String {
    use std::io::{BufRead, BufReader, Write};
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let name = listener.local_addr().unwrap().to_string();
    std::thread::spawn(move || {
        for stream in listener.incoming() {
            let Ok(mut stream) = stream else { return };
            let mut read = BufReader::new(stream.try_clone().unwrap());
            let mut first = String::new();
            if read.read_line(&mut first).is_err() {
                continue;
            }
            let mut auth = None;
            loop {
                let mut line = String::new();
                if read.read_line(&mut line).is_err() || line.trim().is_empty() {
                    break;
                }
                if let Some((k, v)) = line.split_once(':')
                    && k.eq_ignore_ascii_case("authorization")
                {
                    auth = Some(v.trim().to_owned());
                }
            }
            // "bot:hunter2"
            let reply = if auth.as_deref() != Some("Basic Ym90Omh1bnRlcjI=") {
                "HTTP/1.1 401 Unauthorized\r\nWWW-Authenticate: Basic realm=\"r\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    .to_owned()
            } else if first.starts_with("GET /v2/shop/app/manifests/") && !first.contains(".sig ") {
                let body = served.lock().unwrap().clone();
                format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/vnd.oci.image.manifest.v1+json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
            } else {
                "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    .to_owned()
            };
            let _ = stream.write_all(reply.as_bytes());
            let _ = stream.flush();
        }
    });
    name
}

/// A manifest that differs by `v`, and its digest.
fn manifest(v: &str) -> (String, String) {
    let body = serde_json::json!({
        "schemaVersion": 2,
        "mediaType": "application/vnd.oci.image.manifest.v1+json",
        "config": {
            "mediaType": "application/vnd.oci.image.config.v1+json",
            "digest": format!("sha256:{}", "c".repeat(64)),
            "size": 2,
        },
        "layers": [],
        "annotations": { "v": v },
    })
    .to_string();
    let digest = legion_image::sha256(body.as_bytes());
    (body, digest)
}

/// Each task made, as the env its pod has and the pin it runs.
type Made = [(String, String)];

/// What a deployment runs is the digest its tag named then, on every task:
/// scaling keeps it after the tag moves, an update takes the tag's new
/// digest, and a rollback the old one again. The login stays out of all of
/// it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_deployment_runs_what_its_tags_named_then() {
    use legion_api::{Kind, Object as Stored};
    let (one, d1) = manifest("1");
    let (two, d2) = manifest("2");
    let served = std::sync::Arc::new(std::sync::Mutex::new(one));
    let reg = registry(served.clone());
    let image = format!("{reg}/shop/app:1");
    let pinned = |d: &str| format!("{reg}/shop/app@{d}");

    let m = Running::start().await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let mut node = Stored::new(Kind::Node, "", "w1", serde_json::json!({}));
    node.status = serde_json::json!({ "state": "ready", "imagePins": true });
    m.store
        .raft
        .client_write(legion_store::Command::Put {
            object: node,
            precondition: legion_store::Precondition::None,
        })
        .await
        .unwrap();
    let login =
        format!(r#"{{"auths": {{"{reg}": {{"username": "bot", "password": "hunter2"}}}}}}"#);
    apply_json(&m, "Namespace", "shop", serde_json::json!({})).await;
    let secret = Object {
        kind: "Secret".into(),
        namespace: "shop".into(),
        name: "login".into(),
        spec_json: serde_json::json!({ "text": login })
            .to_string()
            .into_bytes(),
        ..Default::default()
    };
    let objects = m.objects().await;
    objects.clone().apply(apply(secret)).await.unwrap();
    let web = |replicas: u32, env: &str| {
        let mut container = serde_json::json!({ "name": "a", "image": image });
        if !env.is_empty() {
            container["env"] = serde_json::json!([{ "name": "E", "value": env }]);
        }
        Object {
            kind: "Service".into(),
            namespace: "shop".into(),
            name: "web".into(),
            spec_json: serde_json::json!({
                "replicas": replicas,
                "update": { "order": "start-first" },
                "pod": { "imagePullSecrets": ["login"], "containers": [container] },
            })
            .to_string()
            .into_bytes(),
            ..Default::default()
        }
    };
    // The pins of every task made, by the env their pod has: a pin is fixed
    // when a task is made, and with no agent the node goes down and they
    // are shut down.
    let tasks = || -> Vec<(String, String)> {
        let mut v: Vec<_> = m
            .store
            .list(Kind::Task, None)
            .unwrap()
            .objects
            .into_iter()
            .map(|t| {
                let env = t.spec["pod"]["containers"][0]["env"][0]["value"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                let pin = t.spec["images"][&image]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned();
                (env, pin)
            })
            .collect();
        v.sort();
        v
    };
    let until = |what: &str, want: &dyn Fn(&Made) -> bool| {
        let what = what.to_owned();
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        loop {
            let now = tasks();
            if want(&now) {
                return now;
            }
            assert!(std::time::Instant::now() < deadline, "{what}: {now:?}");
            std::thread::sleep(Duration::from_millis(100));
        }
    };

    objects.clone().apply(apply(web(2, ""))).await.unwrap();
    let all = |env: &'static str, pin: String, n: usize| {
        move |t: &[(String, String)]| {
            let made: Vec<_> = t.iter().filter(|(e, _)| e == env).collect();
            made.len() >= n && made.iter().all(|(_, p)| *p == pin)
        }
    };
    tokio::task::block_in_place(|| until("deployed", &all("", pinned(&d1), 2)));

    // The tag moves; scaling deploys nothing.
    *served.lock().unwrap() = two;
    objects.clone().apply(apply(web(3, ""))).await.unwrap();
    tokio::task::block_in_place(|| until("scaled", &all("", pinned(&d1), 3)));

    // A new pod runs what the tag names now.
    objects.clone().apply(apply(web(3, "x"))).await.unwrap();
    let new = pinned(&d2);
    tokio::task::block_in_place(|| {
        until("updated", &|t| t.iter().any(|(e, p)| e == "x" && *p == new))
    });

    // Rolled back: the old pod's digest again, though the tag names the new.
    // (With no agents its old tasks are current again, and none is made.)
    let key = legion_api::ObjectKey::new(Kind::Service, "shop", "web");
    let resolved = || {
        m.store.get(&key).unwrap().unwrap().status["images"]["resolved"][&image]
            .as_str()
            .unwrap_or_default()
            .to_owned()
    };
    assert_eq!(resolved(), new);
    objects.clone().apply(apply(web(3, ""))).await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while resolved() != pinned(&d1) {
        assert!(
            std::time::Instant::now() < deadline,
            "rolled back: {}",
            resolved()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Its tag names another image than the one it runs now: said on its
    // status, the first time a minute after the manager leads.
    let moved = || m.store.get(&key).unwrap().unwrap().status["images"]["moved"][&image].clone();
    let deadline = std::time::Instant::now() + Duration::from_secs(120);
    while moved() != serde_json::json!(d2) {
        assert!(
            std::time::Instant::now() < deadline,
            "the tag moved since the rollout: {}",
            m.store.get(&key).unwrap().unwrap().status["images"]
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    let status = m.store.get(&key).unwrap().unwrap().status.to_string();
    assert!(!status.contains("hunter2"), "{status}");
    for t in m.store.list(Kind::Task, None).unwrap().objects {
        assert!(!t.spec.to_string().contains("hunter2"));
    }
    m.stop().await;
}

/// A Volume that changes while it is deleted is checked again: a change that
/// doesn't matter is no reason to fail, and a node's claim still refuses it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_volume_changed_during_its_delete_is_checked_again() {
    use legion_api::{Kind, Object as Stored, ObjectKey};
    let m = Running::start().await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    // The host mounts these: the namespace must allow them.
    apply_json(
        &m,
        "Namespace",
        "default",
        serde_json::json!({ "security": { "allow": ["nfsVolumes", "iscsiVolumes"] } }),
    )
    .await;
    let lun = |target: &str| {
        serde_json::json!({
            "driver": "iscsi",
            "iscsi": { "portal": "192.0.2.5", "target": target, "lun": 0 },
        })
    };
    let put = |object: Stored| {
        let raft = m.store.raft.clone();
        async move {
            raft.client_write(legion_store::Command::Put {
                object,
                precondition: legion_store::Precondition::None,
            })
            .await
            .unwrap();
        }
    };
    let status = |name: &str, status: serde_json::Value| {
        let key = ObjectKey::new(Kind::Volume, "default", name);
        let mut v = m.store.get(&key).unwrap().unwrap();
        v.status = status;
        v
    };
    let objects = m.objects().await;
    let delete = |name: &str| {
        let mut objects = objects.clone();
        let name = name.to_owned();
        tokio::spawn(async move {
            objects
                .delete(DeleteRequest {
                    r#ref: Some(ObjectRef {
                        kind: "Volume".into(),
                        namespace: "default".into(),
                        name,
                    }),
                    expected_version: None,
                    with_contents: false,
                })
                .await
        })
    };
    put(Stored::new(Kind::Node, "", "w1", serde_json::json!({}))).await;

    // A change that holds nothing: the delete goes through.
    apply_json(&m, "Volume", "free", lun("iqn.2026-11.test:a")).await;
    let mut paused = legion_manager::hooks::arm("volume-delete", "free");
    let deleting = delete("free");
    paused.reached().await;
    put(status("free", serde_json::json!({}))).await;
    paused.release();
    deleting.await.unwrap().unwrap();

    // A node's claim: refused for that, and the Volume stays.
    apply_json(&m, "Volume", "claimed", lun("iqn.2026-11.test:b")).await;
    let mut paused = legion_manager::hooks::arm("volume-delete", "claimed");
    let deleting = delete("claimed");
    paused.reached().await;
    put(status("claimed", serde_json::json!({ "node": "w1" }))).await;
    paused.release();
    let err = deleting.await.unwrap().unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
    assert!(err.message().contains("held by node w1"), "{err}");
    let key = ObjectKey::new(Kind::Volume, "default", "claimed");
    assert!(m.store.get(&key).unwrap().is_some());
    m.stop().await;
}

/// A Volume in use is not deleted: it would come back unheld, for another
/// node to attach while the first still writes to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_volume_in_use_is_not_deleted() {
    use legion_api::{Kind, Object as Stored, ObjectKey};
    let m = Running::start().await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    // The host mounts these: the namespace must allow them.
    apply_json(
        &m,
        "Namespace",
        "default",
        serde_json::json!({ "security": { "allow": ["nfsVolumes", "iscsiVolumes"] } }),
    )
    .await;
    let objects = m.objects().await;
    let delete = |name: &str| {
        let mut objects = objects.clone();
        let name = name.to_owned();
        async move {
            objects
                .delete(DeleteRequest {
                    r#ref: Some(ObjectRef {
                        kind: "Volume".into(),
                        namespace: "default".into(),
                        name,
                    }),
                    expected_version: None,
                    with_contents: false,
                })
                .await
        }
    };
    let put = |object: Stored| {
        let raft = m.store.raft.clone();
        async move {
            raft.client_write(legion_store::Command::Put {
                object,
                precondition: legion_store::Precondition::None,
            })
            .await
            .unwrap();
        }
    };
    let hold = |name: &str, node: &str| {
        let key = ObjectKey::new(Kind::Volume, "default", name);
        let mut v = m.store.get(&key).unwrap().unwrap();
        v.status = serde_json::json!({ "node": node });
        v
    };
    let lun = serde_json::json!({
        "driver": "iscsi",
        "iscsi": { "portal": "192.0.2.5", "target": "iqn.2026-11.test:a", "lun": 0 },
    });

    // A LUN held by a node of the cluster stays.
    put(Stored::new(Kind::Node, "", "w1", serde_json::json!({}))).await;
    apply_json(&m, "Volume", "lun", lun.clone()).await;
    put(hold("lun", "w1")).await;
    let err = delete("lun").await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
    assert!(err.message().contains("held by node w1"), "{err}");
    let key = ObjectKey::new(Kind::Volume, "default", "lun");
    assert!(m.store.get(&key).unwrap().is_some());

    // Once that node is removed, it may go.
    m.store
        .raft
        .client_write(legion_store::Command::Delete {
            key: ObjectKey::new(Kind::Node, "", "w1"),
            precondition: legion_store::Precondition::None,
        })
        .await
        .unwrap();
    delete("lun").await.unwrap();

    // A ZFS volume keeps its node, and goes once nothing mounts it.
    apply_json(&m, "Volume", "data", serde_json::json!({})).await;
    put(Stored::new(Kind::Node, "", "w2", serde_json::json!({}))).await;
    put(hold("data", "w2")).await;
    delete("data").await.unwrap();

    // Mounted by a task that has not ended, no volume goes.
    apply_json(&m, "Volume", "lun", lun).await;
    apply_json(
        &m,
        "Service",
        "db",
        serde_json::json!({
            "replicas": 1,
            "pod": {
                "containers": [{
                    "name": "db", "image": "db:1",
                    "volumeMounts": [{ "name": "data", "path": "/data" }],
                }],
                "volumes": [{ "name": "data", "volume": { "name": "lun" } }],
            },
        }),
    )
    .await;
    until("its task", || {
        !m.store
            .list(Kind::Task, Some("default"))
            .unwrap()
            .objects
            .is_empty()
    })
    .await;
    let task = |node: &str| {
        let mut t = m
            .store
            .list(Kind::Task, Some("default"))
            .unwrap()
            .objects
            .remove(0);
        t.spec["node"] = serde_json::json!(node);
        t
    };
    // On a node of the cluster: refused.
    put(task("w2")).await;
    let err = delete("lun").await.unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
    assert!(err.message().contains("mounted by task"), "{err}");
    // On a node removed, or on none yet (a lost Volume's task waits so),
    // it mounts nothing: the Volume may go.
    put(task("gone")).await;
    delete("lun").await.unwrap();
    apply_json(
        &m,
        "Volume",
        "lun",
        serde_json::json!({
            "driver": "iscsi",
            "iscsi": { "portal": "192.0.2.5", "target": "iqn.2026-11.test:a", "lun": 0 },
        }),
    )
    .await;
    put(task("")).await;
    delete("lun").await.unwrap();
    m.stop().await;
}

/// Two Volumes naming one LUN, in two namespaces, are never held by two
/// nodes at once: each would mount the same UFS. A second one is refused,
/// and one already there (from before the check) waits for the first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lun_two_volumes_name_is_held_by_one_node() {
    use legion_api::dispatch::VolumeClaim;
    use legion_api::{Kind, Object as Stored, ObjectKey};
    let m = Running::start_steady().await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    // The host mounts these: the namespace must allow them.
    apply_json(
        &m,
        "Namespace",
        "default",
        serde_json::json!({ "security": { "allow": ["nfsVolumes", "iscsiVolumes"] } }),
    )
    .await;
    let d = DispatcherClient::new(m.channel(None).await.unwrap());
    for node in ["w1", "w2"] {
        let d = d.clone();
        eventually(move || {
            let mut d = d.clone();
            async move {
                d.register(RegisterRequest {
                    node: node.into(),
                    status_json: br#"{"state":"ready"}"#.to_vec(),
                    ..Default::default()
                })
                .await
            }
        })
        .await;
    }
    let put = |object: Stored| {
        let raft = m.store.raft.clone();
        async move {
            raft.client_write(legion_store::Command::Put {
                object,
                precondition: legion_store::Precondition::None,
            })
            .await
            .unwrap();
        }
    };
    let lun = |portal: &str, target: &str| {
        serde_json::json!({
            "driver": "iscsi",
            "iscsi": { "portal": portal, "target": target, "lun": 0 },
        })
    };
    let objects = m.objects().await;
    objects
        .clone()
        .apply(object(
            "Namespace",
            "",
            "other",
            serde_json::json!({ "security": { "allow": ["iscsiVolumes"] } }),
        ))
        .await
        .unwrap();
    apply_json(&m, "Volume", "a", lun("192.0.2.5", "iqn.2026-11.test:shop")).await;

    // Another Volume for the same LUN, by another portal and in another
    // namespace, is refused, and says nothing of the first.
    let err = objects
        .clone()
        .apply(object(
            "Volume",
            "other",
            "b",
            lun("san.test:3260", "iqn.2026-11.TEST:Shop"),
        ))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::AlreadyExists, "{err}");
    assert!(!err.message().contains("default/a"), "{err}");

    // One there already, as before the check, and a task on each node
    // using one of the two.
    put(Stored::new(
        Kind::Volume,
        "other",
        "b",
        lun("san.test:3260", "iqn.2026-11.TEST:Shop"),
    ))
    .await;
    for (namespace, task, node, volume) in
        [("default", "ta", "w1", "a"), ("other", "tb", "w2", "b")]
    {
        let mut t = Stored::new(
            Kind::Task,
            namespace,
            task,
            serde_json::json!({
                "service": task,
                "serviceUid": "0000000000000000",
                "serviceGeneration": 1,
                "slot": 1,
                "node": node,
                "pod": {
                    "containers": [{
                        "name": "db", "image": "db:1",
                        "volumeMounts": [{ "name": "data", "path": "/data" }],
                    }],
                    "volumes": [{ "name": "data", "volume": { "name": volume } }],
                },
            }),
        );
        t.status = serde_json::json!({ "state": "preparing" });
        put(t).await;
    }
    let claim = |node: &str, namespace: &str, name: &str, release: bool| {
        let mut d = d.clone();
        let (node, namespace, name) = (node.to_owned(), namespace.to_owned(), name.to_owned());
        async move {
            let r = d
                .claim_volume(ClaimVolumeRequest {
                    node,
                    namespace,
                    name,
                    dataset: String::new(),
                    release,
                })
                .await
                .unwrap()
                .into_inner();
            serde_json::from_slice::<VolumeClaim>(&r.claim_json).unwrap()
        }
    };
    let holder = |namespace: &str, name: &str| {
        m.store
            .get(&ObjectKey::new(Kind::Volume, namespace, name))
            .unwrap()
            .unwrap()
            .status
            .get("node")
            .and_then(|n| n.as_str())
            .unwrap_or("")
            .to_owned()
    };

    assert!(matches!(
        claim("w1", "default", "a", false).await,
        VolumeClaim::Claimed(_)
    ));
    let second = claim("w2", "other", "b", false).await;
    assert!(
        matches!(&second, VolumeClaim::Elsewhere(n) if n == "w1"),
        "{second:?}"
    );
    assert_eq!(holder("other", "b"), "", "the refused claim is undone");
    // The holder claims again, as after an agent restart: still its.
    assert!(matches!(
        claim("w1", "default", "a", false).await,
        VolumeClaim::Claimed(_)
    ));

    // Let go of, the LUN may be the other's.
    claim("w1", "default", "a", true).await;
    assert!(matches!(
        claim("w2", "other", "b", false).await,
        VolumeClaim::Claimed(_)
    ));
    let first = claim("w1", "default", "a", false).await;
    assert!(
        matches!(&first, VolumeClaim::Elsewhere(n) if n == "w2"),
        "{first:?}"
    );
    assert_eq!(holder("default", "a"), "");

    m.stop().await;
}

/// Two nodes claiming two Volumes of one LUN at once: one holds it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn aliases_claimed_at_once_are_held_once() {
    use legion_api::dispatch::VolumeClaim;
    use legion_api::{Kind, Object as Stored};
    let m = Running::start_steady().await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let d = DispatcherClient::new(m.channel(None).await.unwrap());
    let nodes: Vec<String> = (1..=4).map(|n| format!("w{n}")).collect();
    for node in &nodes {
        let d = d.clone();
        let node = node.clone();
        eventually(move || {
            let mut d = d.clone();
            let node = node.clone();
            async move {
                d.register(RegisterRequest {
                    node,
                    status_json: br#"{"state":"ready"}"#.to_vec(),
                    ..Default::default()
                })
                .await
            }
        })
        .await;
    }
    for (i, node) in nodes.iter().enumerate() {
        let volume = format!("v{i}");
        for object in [
            Stored::new(
                Kind::Volume,
                "default",
                &volume,
                serde_json::json!({
                    "driver": "iscsi",
                    "iscsi": { "portal": "192.0.2.5", "target": "iqn.2026-11.test:one", "lun": 3 },
                }),
            ),
            Stored {
                status: serde_json::json!({ "state": "preparing" }),
                ..Stored::new(
                    Kind::Task,
                    "default",
                    &format!("t{i}"),
                    serde_json::json!({
                            "service": format!("t{i}"),
                            "serviceUid": "0000000000000000",
                    "serviceGeneration": 1,
                            "slot": 1,
                            "node": node,
                            "pod": {
                                "containers": [{ "name": "db", "image": "db:1" }],
                                "volumes": [{ "name": "data", "volume": { "name": volume } }],
                            },
                        }),
                )
            },
        ] {
            m.store
                .raft
                .client_write(legion_store::Command::Put {
                    object,
                    precondition: legion_store::Precondition::None,
                })
                .await
                .unwrap();
        }
    }
    for _ in 0..5 {
        let mut claims = tokio::task::JoinSet::new();
        for (i, node) in nodes.iter().enumerate() {
            let mut d = d.clone();
            let node = node.clone();
            claims.spawn(async move {
                let r = d
                    .claim_volume(ClaimVolumeRequest {
                        node,
                        namespace: "default".into(),
                        name: format!("v{i}"),
                        dataset: String::new(),
                        release: false,
                    })
                    .await
                    .unwrap()
                    .into_inner();
                (
                    i,
                    serde_json::from_slice::<VolumeClaim>(&r.claim_json).unwrap(),
                )
            });
        }
        let got = claims.join_all().await;
        let held: Vec<usize> = got
            .iter()
            .filter(|(_, c)| matches!(c, VolumeClaim::Claimed(_)))
            .map(|(i, _)| *i)
            .collect();
        assert_eq!(held.len(), 1, "{got:?}");
        // Let the holder go for the next round.
        let i = held[0];
        d.clone()
            .claim_volume(ClaimVolumeRequest {
                node: nodes[i].clone(),
                namespace: "default".into(),
                name: format!("v{i}"),
                dataset: String::new(),
                release: true,
            })
            .await
            .unwrap();
    }
    m.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_host_is_routed_by_one_namespace() {
    let m = Running::start().await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let mut objects = m.objects().await;
    let route = |namespace: &str, name: &str, host: &str| {
        object(
            "Route",
            namespace,
            name,
            serde_json::json!({ "host": host, "service": "web" }),
        )
    };
    objects
        .apply(route("shop", "www", "shop.example.org"))
        .await
        .unwrap();
    // Its own namespace may route it again, on another path too.
    objects
        .apply(object(
            "Route",
            "shop",
            "api",
            serde_json::json!({ "host": "shop.example.org", "path": "/api", "service": "api" }),
        ))
        .await
        .unwrap();
    // Another may not: not the host, nor a `*.` host over it, nor a host
    // under one of theirs.
    for host in ["shop.example.org", "*.example.org"] {
        let err = objects.apply(route("evil", "www", host)).await.unwrap_err();
        assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
        assert!(err.message().contains("namespace shop"), "{err}");
    }
    objects
        .apply(route("shop", "any", "*.example.net"))
        .await
        .unwrap();
    let err = objects
        .apply(route("evil", "www", "www.example.net"))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::FailedPrecondition, "{err}");
    objects
        .apply(route("evil", "www", "evil.example.org"))
        .await
        .unwrap();
    m.stop().await;
}

/// An `ImagePolicy` is checked as it is applied, and holds an image it
/// covers that has no signature: the Service gets no tasks and says why,
/// while one no policy covers runs as before.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_image_policy_holds_an_unsigned_image() {
    use legion_api::{Kind, Object as Stored};
    let (one, _) = manifest("1");
    let reg = registry(std::sync::Arc::new(std::sync::Mutex::new(one)));
    let image = format!("{reg}/shop/app:1");
    let key = legion_image::cosign::PrivateKey::generate()
        .public()
        .to_pem();

    let m = Running::start().await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let mut node = Stored::new(Kind::Node, "", "w1", serde_json::json!({}));
    node.status = serde_json::json!({ "state": "ready", "imagePins": true });
    m.store
        .raft
        .client_write(legion_store::Command::Put {
            object: node,
            precondition: legion_store::Precondition::None,
        })
        .await
        .unwrap();
    let objects = m.objects().await;
    let policy = |images: serde_json::Value, keys: serde_json::Value| Object {
        kind: "ImagePolicy".into(),
        name: "shop".into(),
        spec_json: serde_json::json!({ "images": images, "keys": keys })
            .to_string()
            .into_bytes(),
        ..Default::default()
    };
    for (images, keys, want) in [
        (
            serde_json::json!(["shop/**"]),
            serde_json::json!([key]),
            "registry",
        ),
        (
            serde_json::json!([format!("{reg}/shop/**")]),
            serde_json::json!(["-----BEGIN PUBLIC KEY-----\nAAAA\n-----END PUBLIC KEY-----\n"]),
            "key",
        ),
    ] {
        let err = objects
            .clone()
            .apply(apply(policy(images, keys)))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument, "{err}");
        assert!(err.message().contains(want), "{err}");
    }
    objects
        .clone()
        .apply(apply(policy(
            serde_json::json!([format!("{reg}/shop/**")]),
            serde_json::json!([key]),
        )))
        .await
        .unwrap();

    let login =
        format!(r#"{{"auths": {{"{reg}": {{"username": "bot", "password": "hunter2"}}}}}}"#);
    apply_json(&m, "Namespace", "shop", serde_json::json!({})).await;
    let secret = Object {
        kind: "Secret".into(),
        namespace: "shop".into(),
        name: "login".into(),
        spec_json: serde_json::json!({ "text": login })
            .to_string()
            .into_bytes(),
        ..Default::default()
    };
    objects.clone().apply(apply(secret)).await.unwrap();
    let service = |name: &str, image: &str| Object {
        kind: "Service".into(),
        namespace: "shop".into(),
        name: name.into(),
        spec_json: serde_json::json!({
            "replicas": 1,
            "pod": {
                "imagePullSecrets": ["login"],
                "containers": [{ "name": "a", "image": image }],
            },
        })
        .to_string()
        .into_bytes(),
        ..Default::default()
    };
    objects
        .clone()
        .apply(apply(service("web", &image)))
        .await
        .unwrap();
    objects
        .clone()
        .apply(apply(service("free", "localhost/free:1")))
        .await
        .unwrap();

    let status = |name: &str| {
        let key = legion_api::ObjectKey::new(Kind::Service, "shop", name);
        m.store.get(&key).unwrap().unwrap().status["images"].clone()
    };
    let tasks_of = |name: &str| {
        m.store
            .list(Kind::Task, None)
            .unwrap()
            .objects
            .iter()
            .filter(|t| t.spec["service"] == name)
            .count()
    };
    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    while !status("web")["message"]
        .as_str()
        .unwrap_or_default()
        .contains("is unsigned")
        || tasks_of("free") == 0
    {
        assert!(
            std::time::Instant::now() < deadline,
            "web {} free {}",
            status("web"),
            tasks_of("free")
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let web = status("web");
    assert_eq!(
        web["message"],
        format!("{image} is unsigned (policy shop)"),
        "{web}"
    );
    assert!(web.get("resolved").is_none(), "{web}");
    assert_eq!(tasks_of("web"), 0);
    assert!(status("free").get("verified").is_none());
    m.stop().await;
}

/// A user's session open when their RoleBinding goes ends with it, as a
/// removed worker's streams do: the rights are checked again every few
/// seconds, not only as it opens (PLAN.md phase 7).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_users_session_ends_when_their_binding_goes() {
    use legion_proto::v1::SessionsRequest;
    use tokio_stream::StreamExt;
    let ca = Ca::generate().unwrap();
    let m = Running::start_with(Some(&ca)).await;
    m.cluster().await.init(InitRequest {}).await.unwrap();

    // A worker, w1, which stays ready while the test runs.
    let w1 = DispatcherClient::new(
        m.channel(Some(&creds(&ca, "w1", Role::Worker)))
            .await
            .unwrap(),
    );
    eventually(|| {
        let mut d = w1.clone();
        async move {
            d.register(RegisterRequest {
                node: String::new(),
                status_json: br#"{"state":"ready"}"#.to_vec(),
                role: String::new(),
            })
            .await
        }
    })
    .await;
    let beating = {
        let mut d = w1.clone();
        tokio::spawn(async move {
            loop {
                let _ = d
                    .heartbeat(HeartbeatRequest {
                        node: String::new(),
                        usage: Vec::new(),
                        ..Default::default()
                    })
                    .await;
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        })
    };

    // A task running on it, in a namespace alice may edit.
    let mut admin = m.objects().await;
    admin
        .apply(object("Namespace", "", "shop", serde_json::json!({})))
        .await
        .unwrap();
    admin.apply(binding("shop", "alice", "edit")).await.unwrap();
    let mut task = legion_api::Object::new(
        legion_api::Kind::Task,
        "shop",
        "web-1-1",
        serde_json::json!({
            "service": "web",
            "serviceUid": "0000000000000001",
            "serviceGeneration": 1,
            "slot": 1,
            "node": "w1",
            "desiredState": "running",
            "pod": { "containers": [{ "name": "app", "image": "app:1" }] },
        }),
    );
    task.status = serde_json::json!({ "state": "running" });
    m.store
        .raft
        .client_write(legion_store::Command::Put {
            object: task,
            precondition: legion_store::Precondition::None,
        })
        .await
        .unwrap();

    // alice execs into it; the worker takes the session and answers.
    let mut offers = w1
        .clone()
        .sessions(SessionsRequest {
            node: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    let alice = PodsClient::new(
        m.channel(Some(&creds(&ca, "alice", Role::User)))
            .await
            .unwrap(),
    );
    let open = SessionFrame {
        frame: Some(Frame::Open(SessionOpen {
            namespace: "shop".into(),
            task: "web-1-1".into(),
            container: String::new(),
            action: Some(Action::Exec(ExecOptions {
                command: vec!["sh".into()],
                stdin: true,
                tty: false,
                ..Default::default()
            })),
        })),
    };
    // Her input stays open: the session lasts until something ends it.
    let (_input, held) = tokio::sync::mpsc::channel::<SessionFrame>(1);
    let input = tokio_stream::iter([open]).chain(tokio_stream::wrappers::ReceiverStream::new(held));
    let mut opened = tokio::spawn({
        let mut alice = alice.clone();
        async move { alice.session(input).await }
    });
    let offer = tokio::select! {
        o = offers.message() => o.unwrap().expect("an offer"),
        r = &mut opened => panic!("the session ended before it was offered: {:?}", r.unwrap().err()),
        () = tokio::time::sleep(Duration::from_secs(10)) => panic!("no offer"),
    };
    let (to_manager, from_worker) = tokio::sync::mpsc::channel::<SessionFrame>(4);
    to_manager
        .send(SessionFrame {
            frame: Some(Frame::Attach(offer.id)),
        })
        .await
        .unwrap();
    let mut attached = w1
        .clone()
        .attach(tokio_stream::wrappers::ReceiverStream::new(from_worker))
        .await
        .unwrap()
        .into_inner();
    let mut session = opened.await.unwrap().unwrap().into_inner();
    to_manager
        .send(SessionFrame {
            frame: Some(Frame::Stdout(b"hello\n".to_vec())),
        })
        .await
        .unwrap();
    let first = tokio::time::timeout(Duration::from_secs(10), session.message())
        .await
        .expect("output reaches alice")
        .unwrap()
        .unwrap();
    assert_eq!(first.frame, Some(Frame::Stdout(b"hello\n".to_vec())));

    // Her binding goes: the session ends, saying why, and so does the
    // worker's side of it.
    admin
        .delete(DeleteRequest {
            r#ref: Some(get("RoleBinding", "shop", "alice")),
            expected_version: None,
            with_contents: false,
        })
        .await
        .unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            match session.message().await {
                Ok(Some(_)) => continue,
                other => return other,
            }
        }
    })
    .await
    .expect("the session ends");
    let why = denied(ended);
    assert!(why.contains("alice"), "{why}");
    let gone = tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match attached.message().await {
                Ok(Some(_)) => continue,
                other => return other,
            }
        }
    })
    .await
    .expect("the worker's side ends too");
    assert!(!matches!(gone, Ok(Some(_))));
    beating.abort();
    m.stop().await;
}

/// A worker's streams are served from the follower's replica: one cut off
/// from the leader may lack the node's removal, so opens none, and the
/// agent goes to another manager (PLAN.md phase 7).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_follower_cut_off_from_the_leader_opens_no_worker_stream() {
    let mut managers = Vec::new();
    for _ in 0..3 {
        managers.push(Running::start().await);
    }
    form_cluster(&managers).await;
    let dispatcher = |m: &Running| {
        let addr = m.addr.clone();
        async move {
            let channel = tonic::transport::Channel::from_shared(format!("http://{addr}"))
                .unwrap()
                .connect()
                .await
                .map_err(|e| tonic::Status::unavailable(e.to_string()))?;
            Ok::<_, tonic::Status>(DispatcherClient::new(channel))
        }
    };
    eventually(|| async {
        dispatcher(&managers[0])
            .await?
            .register(RegisterRequest {
                node: "w1".into(),
                status_json: br#"{"state":"ready"}"#.to_vec(),
                role: String::new(),
            })
            .await
    })
    .await;
    let endpoints = |m: &Running| {
        let d = dispatcher(m);
        async move {
            d.await?
                .endpoints(EndpointsRequest { node: "w1".into() })
                .await
                .map(drop)
        }
    };
    // Caught up, it serves the stream.
    eventually(|| endpoints(&managers[2])).await;

    let follower = managers.pop().unwrap();
    for m in managers {
        m.stop().await;
    }
    let refused = endpoints(&follower).await.unwrap_err();
    assert_eq!(refused.code(), Code::Unavailable, "{refused}");
    follower.stop().await;
}

/// Deleting a manager's Node removes the manager (PLAN.md phase 7): it
/// leaves the Raft membership, so it votes no more and its Raft calls are
/// refused, and its certificate is refused on the API, as a removed
/// worker's is. The leader knows each manager by name from what it says.
/// The cluster's last voter cannot be removed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_removed_manager_leaves_the_membership_and_is_refused() {
    use legion_api::{Kind, Object as Stored};
    let ca = Ca::generate().unwrap();
    let first = Running::start_with(Some(&ca)).await;
    first.cluster().await.init(InitRequest {}).await.unwrap();
    let token = first
        .cluster()
        .await
        .join_token(JoinTokenRequest {
            role: "manager".into(),
            rotate: false,
        })
        .await
        .unwrap()
        .into_inner()
        .token;
    let admin = creds(&ca, "admin", Role::Admin);
    let second = Running::join(&first.addr, &token, "m2", admin.clone()).await;
    let third = Running::join(&first.addr, &token, "m3", admin).await;
    let status = || async {
        first
            .cluster()
            .await
            .status(StatusRequest {})
            .await
            .unwrap()
            .into_inner()
    };
    let voters =
        |s: &legion_proto::v1::StatusResponse| s.members.iter().filter(|m| m.voter).count();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while voters(&status().await) != 3 {
        assert!(tokio::time::Instant::now() < deadline, "three voters");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    // Each says its name: the leader records them all.
    let first_name = status().await.name;
    assert_eq!(first_name, manager_name(&first.addr));
    let names = || {
        let key = legion_api::ObjectKey::new(Kind::Config, "legion-system", "managers");
        first
            .store
            .get(&key)
            .unwrap()
            .map(|o| o.spec["text"].as_str().unwrap_or_default().to_owned())
            .unwrap_or_default()
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while !["\"m2\"", "\"m3\"", &format!("\"{first_name}\"")]
        .iter()
        .all(|n| names().contains(n))
    {
        assert!(tokio::time::Instant::now() < deadline, "names: {}", names());
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // Each manager's agent registers a Node of its name.
    for name in [first_name.as_str(), "m2", "m3"] {
        let mut node = Stored::new(Kind::Node, "", name, serde_json::json!({}));
        node.status = serde_json::json!({ "state": "ready" });
        first
            .store
            .raft
            .client_write(legion_store::Command::Put {
                object: node,
                precondition: legion_store::Precondition::None,
            })
            .await
            .unwrap();
    }
    // m3's certificate, as it had it before.
    let old_m3 = creds(&ca, "m3", Role::Manager);
    let node = |name: &str| DeleteRequest {
        r#ref: Some(ObjectRef {
            kind: "Node".into(),
            namespace: String::new(),
            name: name.into(),
        }),
        expected_version: None,
        with_contents: false,
    };
    let mut objects = first.objects().await;
    objects.delete(node("m3")).await.unwrap();
    let s = status().await;
    assert_eq!(voters(&s), 2, "{s:?}");
    let third_id = third
        .cluster()
        .await
        .status(StatusRequest {})
        .await
        .unwrap()
        .into_inner()
        .node_id;
    assert!(
        !s.members.iter().any(|m| m.id == third_id),
        "m3 is no member: {s:?}"
    );
    // Its certificate is refused, by the API and for what it forwards.
    let mut as_m3 = ObjectsClient::new(first.channel(Some(&old_m3)).await.unwrap());
    let why = denied(
        as_m3
            .list(ListRequest {
                kind: "Service".into(),
                ..Default::default()
            })
            .await,
    );
    assert!(why.contains("node m3 was removed"), "{why}");
    // And by the Raft service (found by an audit: it did not ask).
    let raft_as = |c: &ClientTlsConfig| {
        let c = c.clone();
        let first = &first;
        async move {
            legion_proto::v1::raft_client::RaftClient::new(first.channel(Some(&c)).await.unwrap())
        }
    };
    let why = denied(
        raft_as(&old_m3)
            .await
            .read_index(legion_proto::v1::RaftPayload::default())
            .await,
    );
    assert!(why.contains("node m3 was removed"), "{why}");
    // A manager's certificate speaks only for its own id: m2's, asking a
    // vote as the first manager, is refused.
    let first_id = status().await.node_id;
    let vote = openraft::raft::VoteRequest::<u64>::new(openraft::Vote::new(9, first_id), None);
    let why = denied(
        raft_as(&creds(&ca, "m2", Role::Manager))
            .await
            .vote(legion_proto::v1::RaftPayload {
                json: serde_json::to_vec(&vote).unwrap(),
            })
            .await,
    );
    assert!(why.contains("does not speak for"), "{why}");
    // Only the leader asks a manager to stand.
    let mut as_m2 = ClusterClient::new(
        first
            .channel(Some(&creds(&ca, "m2", Role::Manager)))
            .await
            .unwrap(),
    );
    let why = denied(as_m2.campaign(legion_proto::v1::CampaignRequest {}).await);
    assert!(why.contains("only the leader"), "{why}");
    // The two left go on.
    eventually(|| {
        let mut objects = objects.clone();
        async move { objects.apply(apply(service("web", 1))).await }
    })
    .await;

    // Down to one, which is the last voter: it stays.
    objects.delete(node("m2")).await.unwrap();
    assert_eq!(voters(&status().await), 1);
    let refused = objects.delete(node(&first_name)).await.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition, "{refused}");
    assert!(refused.message().contains("last voter"), "{refused}");
    let key = legion_api::ObjectKey::new(Kind::Node, "", &first_name);
    assert!(first.store.get(&key).unwrap().is_some(), "its Node stays");
    // The cluster goes on.
    objects.apply(apply(service("web", 2))).await.unwrap();
    third.stop().await;
    second.stop().await;
    first.stop().await;
}

/// A test manager's node name, from the address it listens on: `m-<port>`.
fn manager_name(addr: &str) -> String {
    format!("m-{}", addr.rsplit(':').next().unwrap_or_default())
}

/// Revocation through a real follower (PLAN.md phase 7): a user whose
/// RoleBinding goes, and a worker whose Node goes, are refused by the
/// follower too, for what it forwards (requests, renewals) and what it
/// serves itself (streams, whichever it had open).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revocation_holds_through_a_follower() {
    use legion_proto::v1::{PoliciesRequest, RoutesRequest};
    let ca = Ca::generate().unwrap();
    let first = Running::start_with(Some(&ca)).await;
    first.cluster().await.init(InitRequest {}).await.unwrap();
    let token = first
        .cluster()
        .await
        .join_token(JoinTokenRequest {
            role: "manager".into(),
            rotate: false,
        })
        .await
        .unwrap()
        .into_inner()
        .token;
    let follower = Running::join(&first.addr, &token, "m2", creds(&ca, "admin", Role::Admin)).await;
    let mut admin = first.objects().await;
    admin
        .apply(object("Namespace", "", "shop", serde_json::json!({})))
        .await
        .unwrap();
    admin.apply(service_in("shop", "web")).await.unwrap();
    admin.apply(binding("shop", "alice", "view")).await.unwrap();

    // alice reads through the follower, and watches there.
    let mut alice = ObjectsClient::new(
        follower
            .channel(Some(&creds(&ca, "alice", Role::User)))
            .await
            .unwrap(),
    );
    eventually(|| {
        let mut alice = alice.clone();
        async move { alice.get(get("Service", "shop", "web")).await }
    })
    .await;
    let mut watching = alice
        .watch(WatchRequest {
            kind: "Service".into(),
            from_version: 0,
        })
        .await
        .unwrap()
        .into_inner();

    // w1 registers through the follower and opens its streams there.
    let w1 = DispatcherClient::new(
        follower
            .channel(Some(&creds(&ca, "w1", Role::Worker)))
            .await
            .unwrap(),
    );
    eventually(|| {
        let mut d = w1.clone();
        async move {
            d.register(RegisterRequest {
                node: String::new(),
                status_json: br#"{"state":"ready"}"#.to_vec(),
                role: String::new(),
            })
            .await
        }
    })
    .await;
    let heartbeat = || {
        let mut d = w1.clone();
        async move {
            d.heartbeat(HeartbeatRequest {
                node: String::new(),
                usage: Vec::new(),
                ..Default::default()
            })
            .await
        }
    };
    heartbeat().await.unwrap();
    let mut assignments = w1
        .clone()
        .assignments(AssignmentsRequest {
            node: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    let mut peers = w1
        .clone()
        .peers(PeersRequest {
            node: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    let mut policies = w1
        .clone()
        .policies(PoliciesRequest {
            node: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    let mut routes = w1
        .clone()
        .routes(RoutesRequest {
            node: String::new(),
        })
        .await
        .unwrap()
        .into_inner();

    // Both revoked on the leader.
    admin
        .delete(DeleteRequest {
            r#ref: Some(get("RoleBinding", "shop", "alice")),
            expected_version: None,
            with_contents: false,
        })
        .await
        .unwrap();
    admin
        .delete(DeleteRequest {
            r#ref: Some(get("Node", "", "w1")),
            expected_version: None,
            with_contents: false,
        })
        .await
        .unwrap();

    // The follower forwards alice's read, and the leader refuses it.
    let why = denied(alice.get(get("Service", "shop", "web")).await);
    assert!(why.contains("alice"), "{why}");
    // What w1 calls through the follower is refused, renewals too.
    let why = denied(heartbeat().await);
    assert!(why.contains("node w1 was removed"), "{why}");
    let (_, csr_pem) = legion_pki::request().unwrap();
    denied(w1.clone().renew(RenewRequest { csr_pem }).await);
    // And every stream either had open there ends, saying why.
    async fn ends<T>(what: &str, s: &mut tonic::Streaming<T>) {
        let ended = tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                match s.message().await {
                    Ok(Some(_)) => continue,
                    other => return other,
                }
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{what} ends"));
        assert_eq!(
            ended.err().map(|e| e.code()),
            Some(Code::PermissionDenied),
            "{what}"
        );
    }
    ends("alice's watch", &mut watching).await;
    ends("assignments", &mut assignments).await;
    ends("peers", &mut peers).await;
    ends("policies", &mut policies).await;
    ends("routes", &mut routes).await;
    // A new one opens nowhere.
    let refused = w1
        .clone()
        .endpoints(EndpointsRequest {
            node: String::new(),
        })
        .await;
    denied(refused.map(drop));
    // Users renew nothing: their certificates don't reach the dispatcher.
    let mut as_user = DispatcherClient::new(
        follower
            .channel(Some(&creds(&ca, "bob", Role::User)))
            .await
            .unwrap(),
    );
    let (_, csr_pem) = legion_pki::request().unwrap();
    denied(as_user.renew(RenewRequest { csr_pem }).await);
    follower.stop().await;
    first.stop().await;
}

/// `service` in another namespace.
fn service_in(namespace: &str, name: &str) -> ApplyRequest {
    let mut s = service(name, 1);
    s.namespace = namespace.into();
    apply(s)
}

/// The audit events the leader keeps, as `legion audit` lists them.
async fn audit_events(
    m: &Running,
    filter: serde_json::Value,
) -> Vec<legion_api::audit::AuditEvent> {
    let mut c = m.cluster().await;
    c.audit(legion_proto::v1::AuditRequest {
        filter_json: filter.to_string().into_bytes(),
        limit: 0,
    })
    .await
    .unwrap()
    .into_inner()
    .events_json
    .iter()
    .map(|e| serde_json::from_slice(e).unwrap())
    .collect()
}

/// Changes, sessions and refusals are audited where the request first
/// arrives, which knows the caller, a follower handing its events to the
/// leader (PLAN.md phase 7): who, what, to which object and how it ended,
/// never what it holds. Only the cluster admin reads the trail, and only a
/// manager adds to it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn changes_and_refusals_are_audited_without_their_contents() {
    use legion_api::audit::Outcome;
    let ca = Ca::generate().unwrap();
    let first = Running::start_with(Some(&ca)).await;
    first.cluster().await.init(InitRequest {}).await.unwrap();
    let token = first
        .cluster()
        .await
        .join_token(JoinTokenRequest {
            role: "manager".into(),
            rotate: false,
        })
        .await
        .unwrap()
        .into_inner()
        .token;
    let follower = Running::join(&first.addr, &token, "m2", creds(&ca, "admin", Role::Admin)).await;
    let mut leader = first.objects().await;
    leader
        .apply(object("Namespace", "", "shop", serde_json::json!({})))
        .await
        .unwrap();

    // Through the follower: the admin writes a Secret, alice is refused.
    let mut admin = follower.objects().await;
    eventually(|| {
        let mut admin = admin.clone();
        async move {
            admin
                .apply(object(
                    "Secret",
                    "shop",
                    "db",
                    serde_json::json!({ "text": "s3cret-value" }),
                ))
                .await
        }
    })
    .await;
    let mut alice = ObjectsClient::new(
        follower
            .channel(Some(&creds(&ca, "alice", Role::User)))
            .await
            .unwrap(),
    );
    denied(alice.apply(service_in("shop", "web")).await);
    admin
        .delete(DeleteRequest {
            r#ref: Some(get("Secret", "shop", "db")),
            expected_version: None,
            with_contents: false,
        })
        .await
        .unwrap();

    // The leader has them, the follower's included.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let events = loop {
        let events = audit_events(&first, serde_json::json!({ "namespace": "shop" })).await;
        if events.len() >= 3 {
            break events;
        }
        assert!(tokio::time::Instant::now() < deadline, "{events:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let wrote = events
        .iter()
        .find(|e| e.action == "apply" && e.target.kind == "Secret")
        .expect("the Secret's apply");
    assert_eq!(
        (wrote.actor.kind.as_str(), wrote.actor.name.as_str()),
        ("admin", "admin")
    );
    assert_eq!(
        (wrote.target.namespace.as_str(), wrote.target.name.as_str()),
        ("shop", "db")
    );
    assert_eq!(wrote.result, Outcome::Ok);
    assert_eq!(wrote.manager, "m2", "recorded where it arrived");
    let refused = events
        .iter()
        .find(|e| e.actor.name == "alice")
        .expect("alice's refusal");
    assert_eq!(refused.result, Outcome::Denied);
    assert_eq!(refused.action, "apply");
    assert!(refused.message.contains("alice"), "{refused:?}");
    assert!(
        events
            .iter()
            .any(|e| e.action == "delete" && e.result == Outcome::Ok),
        "{events:?}"
    );
    // Names only: nothing of what the Secret held.
    let all = audit_events(&first, serde_json::json!({})).await;
    let text = serde_json::to_string(&all).unwrap();
    assert!(!text.contains("s3cret-value"), "{text}");
    // A filter narrows them.
    let alices = audit_events(&first, serde_json::json!({ "actor": "alice" })).await;
    assert!(alices.iter().all(|e| e.actor.name == "alice") && !alices.is_empty());

    // Only the admin reads the trail; only a manager adds to it.
    let as_alice = ClusterClient::new(
        first
            .channel(Some(&creds(&ca, "alice", Role::User)))
            .await
            .unwrap(),
    );
    denied(
        as_alice
            .clone()
            .audit(legion_proto::v1::AuditRequest::default())
            .await,
    );
    denied(
        first
            .cluster()
            .await
            .record_audit(legion_proto::v1::RecordAuditRequest::default())
            .await,
    );
    follower.stop().await;
    first.stop().await;
}

/// The leader drops the oldest events once there are more than the
/// retention keeps.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_audit_trail_keeps_only_what_its_retention_allows() {
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let config = ManagerConfig {
        raft: Running::quick_raft(),
        heartbeat: HEARTBEAT,
        name: manager_name(&addr),
        audit: legion_manager::AuditRetention {
            events: 2,
            every: Duration::from_millis(500),
            ..Default::default()
        },
        ..ManagerConfig::new(dir.path(), &addr)
    };
    let m = Running::serve_config(dir, listener, config, None).await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    // One event a batch: each in its own second.
    let mut objects = m.objects().await;
    for i in 0..4 {
        objects
            .apply(object(
                "Namespace",
                "",
                &format!("n{i}"),
                serde_json::json!({}),
            ))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(1300)).await;
    }
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let events = audit_events(&m, serde_json::json!({ "action": "apply" })).await;
        let names: Vec<&str> = events.iter().map(|e| e.target.name.as_str()).collect();
        if names == ["n2", "n3"] {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "{names:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    m.stop().await;
}

/// PLAN.md phase 9: how long a change takes to reach its watchers, as
/// there are more of them. One manager; `n` watches on Services, each on a
/// connection of its own, as clients would; a Service applied, and the
/// time until each watch has it. A measurement, not a check: run it built
/// for release, and read what it prints.
///
/// ```sh
/// cargo test -p legion-manager --release --test api watch_fan_out -- --ignored --nocapture
/// ```
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "a measurement: run with --release --ignored --nocapture"]
async fn watch_fan_out_by_watchers() {
    let m = Running::start().await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let mut api = m.objects().await;
    eventually(|| {
        let mut api = api.clone();
        async move { api.apply(apply(service("first", 1))).await }
    })
    .await;
    eprintln!("watchers | to the first (ms) | to half | to all");
    for n in [1usize, 10, 100, 500] {
        let version = api
            .list(ListRequest {
                kind: "Service".into(),
                ..Default::default()
            })
            .await
            .unwrap()
            .into_inner()
            .version;
        let mut streams = Vec::with_capacity(n);
        for _ in 0..n {
            let mut c = m.objects().await;
            streams.push(
                c.watch(WatchRequest {
                    kind: "Service".into(),
                    from_version: version,
                })
                .await
                .unwrap()
                .into_inner(),
            );
        }
        let name = format!("watched-{n}");
        let started = tokio::time::Instant::now();
        let waits = streams.into_iter().map(|mut s| {
            let name = name.clone();
            tokio::spawn(async move {
                while let Some(ev) = s.message().await.unwrap() {
                    if ev.object.is_some_and(|o| o.name == name) {
                        return started.elapsed();
                    }
                }
                panic!("the watch ended");
            })
        });
        let waits: Vec<_> = waits.collect();
        api.apply(apply(service(&name, 1))).await.unwrap();
        let mut took = Vec::with_capacity(n);
        for w in waits {
            took.push(w.await.unwrap());
        }
        took.sort();
        let ms = |d: Duration| d.as_secs_f64() * 1e3;
        eprintln!(
            "{n:8} | {:17.2} | {:7.2} | {:6.2}",
            ms(took[0]),
            ms(took[n / 2]),
            ms(took[n - 1])
        );
    }
    m.stop().await;
}

/// The web console's sign-in (DESIGN.md §3.9): a user's code, asked
/// through a follower, is good for one session, which only a manager may
/// start; `Me` says who the caller is and their roles.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_console_code_is_good_for_one_session() {
    use legion_proto::v1::{
        ConsoleCodeRequest, ConsoleEndRequest, ConsoleSessionRequest, MeRequest,
    };
    let ca = Ca::generate().unwrap();
    let first = Running::start_with(Some(&ca)).await;
    first.cluster().await.init(InitRequest {}).await.unwrap();
    let token = first
        .cluster()
        .await
        .join_token(JoinTokenRequest {
            role: "manager".into(),
            rotate: false,
        })
        .await
        .unwrap()
        .into_inner()
        .token;
    let follower = Running::join(&first.addr, &token, "m2", creds(&ca, "admin", Role::Admin)).await;
    let mut admin = first.objects().await;
    admin
        .apply(object("Namespace", "", "shop", serde_json::json!({})))
        .await
        .unwrap();
    admin.apply(binding("shop", "alice", "edit")).await.unwrap();
    let as_who = |who: &str, role: Role| {
        let tls = creds(&ca, who, role);
        let follower = &follower;
        async move { ClusterClient::new(follower.channel(Some(&tls)).await.unwrap()) }
    };
    let mut alice = as_who("alice", Role::User).await;

    // Who alice is.
    let me = eventually(|| {
        let mut alice = alice.clone();
        async move { alice.me(MeRequest {}).await }
    })
    .await
    .into_inner();
    assert_eq!(
        (me.name.as_str(), me.role.as_str(), me.all),
        ("alice", "user", false)
    );
    assert_eq!(me.namespaces.get("shop").map(String::as_str), Some("edit"));
    let me = as_who("admin", Role::Admin)
        .await
        .me(MeRequest {})
        .await
        .unwrap()
        .into_inner();
    assert!(me.all, "{me:?}");

    // Her code, through the follower.
    let code = eventually(|| {
        let mut alice = alice.clone();
        async move { alice.console_code(ConsoleCodeRequest::default()).await }
    })
    .await
    .into_inner();
    assert_eq!(code.code.len(), 64);

    // Only a manager starts a session with it.
    let refused = alice
        .console_session(ConsoleSessionRequest {
            code: code.code.clone(),
        })
        .await;
    assert!(denied(refused).contains("managers only"));
    let mut manager = as_who("m9", Role::Manager).await;
    let session = manager
        .console_session(ConsoleSessionRequest {
            code: code.code.clone(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(
        (session.name.as_str(), session.role.as_str()),
        ("alice", "user")
    );
    assert_eq!(session.session.len(), 64);
    let hours = (session.expires_ms - code.expires_ms) / 3_600_000;
    assert!((11..=12).contains(&hours), "{hours} h");

    // Once.
    let again = manager
        .console_session(ConsoleSessionRequest {
            code: code.code.clone(),
        })
        .await;
    assert!(denied(again).contains("wrong, used or expired"));

    // The session is in every manager's replica, and goes on sign-out.
    let found = |m: &Running| legion_manager::console::session(&m.store, &session.session).unwrap();
    until("the session on the follower", || found(&follower).is_some()).await;
    assert_eq!(found(&first).unwrap().name, "alice");
    manager
        .console_end(ConsoleEndRequest {
            session: session.session.clone(),
        })
        .await
        .unwrap();
    until("the session gone", || found(&follower).is_none()).await;

    // Nodes do not sign in.
    let worker = as_who("w1", Role::Worker)
        .await
        .console_code(ConsoleCodeRequest::default())
        .await;
    assert!(worker.is_err());
    follower.stop().await;
    first.stop().await;
}

/// Alerts (`legion_api::alert`): a task whose restarts rise, a node down
/// and a Volume lost each raise theirs on `WatchAlerts` as they happen; a
/// user sees only what is in the namespaces they may read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn alerts_follow_what_goes_wrong() {
    let ca = Ca::generate().unwrap();
    let m = Running::start_with(Some(&ca)).await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let admin = m.objects().await;
    eventually(|| {
        let mut admin = admin.clone();
        async move { admin.apply(binding("a", "alice", "view")).await }
    })
    .await;
    let put = |o: legion_api::Object| {
        let raft = m.store.raft.clone();
        async move {
            raft.client_write(legion_store::Command::Put {
                object: o,
                precondition: legion_store::Precondition::None,
            })
            .await
            .unwrap();
        }
    };
    let task = |restarts: u32| {
        let mut t = legion_api::Object::new(
            legion_api::Kind::Task,
            "a",
            "web-1-1",
            serde_json::json!({ "service": "web", "node": "w9", "desiredState": "running" }),
        );
        t.status = serde_json::json!({
            "state": "running",
            "restarts": restarts,
            "message": "container app exited with 1; restarting in 1s",
        });
        t
    };
    // Seen first with no restarts: those before don't count.
    put(task(0)).await;

    let alerts = |c: Channel| async move {
        ClusterClient::new(c)
            .watch_alerts(legion_proto::v1::AlertsRequest {
                namespace: String::new(),
            })
            .await
            .unwrap()
            .into_inner()
    };
    let mut all = alerts(m.channel(m.tls.as_ref()).await.unwrap()).await;
    let mut alice = alerts(
        m.channel(Some(&creds(&ca, "alice", Role::User)))
            .await
            .unwrap(),
    )
    .await;
    let first = all.message().await.unwrap().unwrap();
    assert!(
        first.alerts.iter().all(|a| a.kind != "crash-loop"),
        "{first:?}"
    );

    for restarts in 1..=3 {
        put(task(restarts)).await;
    }
    let mut node = legion_api::Object::new(legion_api::Kind::Node, "", "w9", serde_json::json!({}));
    node.status = serde_json::json!({ "state": "down" });
    put(node).await;
    let mut volume = legion_api::Object::new(
        legion_api::Kind::Volume,
        "a",
        "data",
        serde_json::json!({ "size": "1Gi" }),
    );
    volume.status = serde_json::json!({ "node": "w9", "lost": "w9" });
    put(volume).await;

    let kinds = |r: &legion_proto::v1::AlertsResponse| -> Vec<(String, String, String)> {
        let mut v: Vec<_> = r
            .alerts
            .iter()
            .map(|a| (a.kind.clone(), a.namespace.clone(), a.object.clone()))
            .collect();
        v.sort();
        v
    };
    let want = |k: &str, ns: &str, o: &str| (k.to_owned(), ns.to_owned(), o.to_owned());
    // The list comes again as each change lands; the last has them all.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let last = loop {
        let r = tokio::time::timeout_at(deadline, all.message())
            .await
            .expect("every alert within 20 s")
            .unwrap()
            .unwrap();
        if kinds(&r).len() == 3 {
            break r;
        }
    };
    assert_eq!(
        kinds(&last),
        [
            want("crash-loop", "a", "Task/web-1-1"),
            want("node-down", "", "Node/w9"),
            want("volume-lost", "a", "Volume/data"),
        ]
    );
    let crash = last.alerts.iter().find(|a| a.kind == "crash-loop").unwrap();
    assert_eq!(crash.severity, "critical");
    assert!(crash.message.contains("restarted 3 times"), "{crash:?}");
    assert!(crash.since_ms > 0);

    // Alice may read namespace a, not nodes.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let theirs = loop {
        let r = tokio::time::timeout_at(deadline, alice.message())
            .await
            .expect("alice's alerts within 20 s")
            .unwrap()
            .unwrap();
        if kinds(&r).len() == 2 {
            break r;
        }
    };
    assert_eq!(
        kinds(&theirs),
        [
            want("crash-loop", "a", "Task/web-1-1"),
            want("volume-lost", "a", "Volume/data"),
        ]
    );
    m.stop().await;
}

/// The console's settings (CONSOLE.md phase 6): the cluster admin sets
/// them, through any manager, checked; anyone signed in reads them; a
/// session started after lasts as long as they say.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_console_settings_are_the_admins() {
    use legion_proto::v1::{
        ConsoleCodeRequest, ConsoleSessionRequest, ConsoleSettingsRequest,
        SetConsoleSettingsRequest,
    };
    let ca = Ca::generate().unwrap();
    let first = Running::start_with(Some(&ca)).await;
    first.cluster().await.init(InitRequest {}).await.unwrap();
    let token = first
        .cluster()
        .await
        .join_token(JoinTokenRequest {
            role: "manager".into(),
            rotate: false,
        })
        .await
        .unwrap()
        .into_inner()
        .token;
    let follower = Running::join(&first.addr, &token, "m2", creds(&ca, "admin", Role::Admin)).await;
    let as_who = |who: &str, role: Role| {
        let tls = creds(&ca, who, role);
        let follower = &follower;
        async move { ClusterClient::new(follower.channel(Some(&tls)).await.unwrap()) }
    };
    let mut admin = as_who("admin", Role::Admin).await;
    let mut alice = as_who("alice", Role::User).await;
    let read =
        |r: Result<tonic::Response<legion_proto::v1::ConsoleSettingsResponse>, tonic::Status>| {
            serde_json::from_slice::<serde_json::Value>(&r.unwrap().into_inner().settings_json)
                .unwrap()
        };
    let set = |v: serde_json::Value| SetConsoleSettingsRequest {
        settings_json: v.to_string().into_bytes(),
    };

    // None yet: the defaults.
    let none = eventually(|| {
        let mut alice = alice.clone();
        async move { alice.console_settings(ConsoleSettingsRequest {}).await }
    })
    .await;
    assert_eq!(read(Ok(none)), serde_json::json!({}));

    let wanted = serde_json::json!({
        "banner": { "text": "Production", "level": "danger" },
        "links": [{ "label": "Runbook", "url": "https://wiki.example/run" }],
        "defaultNamespace": "shop",
        "session": "2h",
    });
    let r = eventually(|| {
        let mut admin = admin.clone();
        let req = set(wanted.clone());
        async move { admin.set_console_settings(req).await }
    })
    .await;
    assert_eq!(read(Ok(r)), wanted);

    // A user reads them, from the follower's replica, and may not set them.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while read(alice.console_settings(ConsoleSettingsRequest {}).await) != wanted {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the settings on the follower"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let refused = alice.set_console_settings(set(serde_json::json!({}))).await;
    assert!(denied(refused).contains("console's settings"));

    // Checked.
    for bad in [
        serde_json::json!({ "session": "1m" }),
        serde_json::json!({ "links": [{ "label": "x", "url": "javascript:alert(1)" }] }),
        serde_json::json!({ "theme": "dark" }),
    ] {
        let e = admin
            .set_console_settings(set(bad.clone()))
            .await
            .unwrap_err();
        assert_eq!(e.code(), tonic::Code::InvalidArgument, "{bad}: {e:?}");
    }
    assert_eq!(
        read(admin.console_settings(ConsoleSettingsRequest {}).await),
        wanted
    );

    // A session started now lasts 2 h.
    let code = alice
        .console_code(ConsoleCodeRequest::default())
        .await
        .unwrap()
        .into_inner();
    let session = as_who("m9", Role::Manager)
        .await
        .console_session(ConsoleSessionRequest { code: code.code })
        .await
        .unwrap()
        .into_inner();
    let minutes = (session.expires_ms - code.expires_ms) / 60_000;
    assert!((118..=120).contains(&minutes), "{minutes} min");

    follower.stop().await;
    first.stop().await;
}

/// Builds (CONSOLE.md phase 5): a Build waits for a builder node, then the
/// leader offers that node's agent the build, with the registry's login
/// from the Secret named; the output it sends is the Build's log, followed
/// as written; what it pushed is the Build's status, and the Service named
/// runs the image pinned to it. A build the node fails says why. No user
/// may open a build session themselves.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_build_runs_on_a_builder_node_and_rolls_out() {
    use legion_proto::v1::{BuildLogsRequest, BuildResult, SessionError, SessionsRequest};
    let ca = Ca::generate().unwrap();
    let m = Running::start_with(Some(&ca)).await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let mut admin = m.objects().await;
    let login = br#"{"auths":{"r.example":{"auth":"dTpw"}}}"#;
    let encoded = {
        use base64::Engine;
        base64::engine::general_purpose::STANDARD.encode(login)
    };
    for req in [
        object("Namespace", "", "shop", serde_json::json!({})),
        binding("shop", "alice", "edit"),
        object(
            "Secret",
            "shop",
            "registry",
            serde_json::json!({ "data": encoded }),
        ),
        object(
            "Service",
            "shop",
            "web",
            serde_json::json!({
                "replicas": 1,
                "pod": { "containers": [{ "name": "app", "image": "r.example/shop/web:1" }] },
            }),
        ),
        object(
            "Build",
            "shop",
            "web-2",
            serde_json::json!({
                "source": { "containerfile": "FROM r.example/base:1\n" },
                "image": "r.example/shop/web:2",
                "pushSecret": "registry",
                "rollout": { "service": "web" },
            }),
        ),
    ] {
        admin.apply(req).await.unwrap();
    }
    let build_status = |name: &str| {
        let store = m.store.clone();
        let key = legion_api::ObjectKey::new(legion_api::Kind::Build, "shop", name);
        move || {
            store
                .get(&key)
                .unwrap()
                .map(|o| o.status)
                .unwrap_or_default()
        }
    };

    // No builder yet: it waits, saying so.
    let web2 = build_status("web-2");
    until_within(
        "the build waits for a builder",
        Duration::from_secs(20),
        || {
            web2()["message"]
                .as_str()
                .is_some_and(|m| m.contains("none is labelled legion.builder=true"))
        },
    )
    .await;

    // w1, ready and labelled a builder, takes it.
    let w1 = DispatcherClient::new(
        m.channel(Some(&creds(&ca, "w1", Role::Worker)))
            .await
            .unwrap(),
    );
    eventually(|| {
        let mut d = w1.clone();
        async move {
            d.register(RegisterRequest {
                node: String::new(),
                status_json: br#"{"state":"ready"}"#.to_vec(),
                role: String::new(),
            })
            .await
        }
    })
    .await;
    let beating = {
        let mut d = w1.clone();
        tokio::spawn(async move {
            loop {
                let _ = d
                    .heartbeat(HeartbeatRequest {
                        node: String::new(),
                        usage: Vec::new(),
                        ..Default::default()
                    })
                    .await;
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        })
    };
    let mut offers = w1
        .clone()
        .sessions(SessionsRequest {
            node: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    let node_key = legion_api::ObjectKey::new(legion_api::Kind::Node, "", "w1");
    let mut node = m.store.get(&node_key).unwrap().expect("w1 registered");
    node.metadata
        .labels
        .insert("legion.builder".into(), "true".into());
    m.store
        .raft
        .client_write(legion_store::Command::Put {
            object: node,
            precondition: legion_store::Precondition::None,
        })
        .await
        .unwrap();

    let offer = tokio::time::timeout(Duration::from_secs(20), offers.message())
        .await
        .expect("the build offered to w1")
        .unwrap()
        .expect("an offer");
    let open = offer.open.clone().unwrap();
    let Some(Action::Build(opts)) = open.action else {
        panic!("not a build: {open:?}");
    };
    assert_eq!(open.namespace, "shop");
    assert_eq!(opts.containerfile, "FROM r.example/base:1\n");
    assert_eq!(opts.image, "r.example/shop/web:2");
    assert_eq!(opts.auth, login.to_vec(), "the Secret's login, as stored");
    assert_eq!(web2()["phase"], "Running");
    assert_eq!(web2()["node"], "w1");

    // alice follows its log as w1 builds.
    let (to_manager, from_worker) = tokio::sync::mpsc::channel::<SessionFrame>(8);
    let send = |f: Frame| {
        let to_manager = to_manager.clone();
        async move {
            to_manager
                .send(SessionFrame { frame: Some(f) })
                .await
                .unwrap()
        }
    };
    send(Frame::Attach(offer.id)).await;
    let _attached = w1
        .clone()
        .attach(tokio_stream::wrappers::ReceiverStream::new(from_worker))
        .await
        .unwrap()
        .into_inner();
    send(Frame::Stdout(b"STEP 1/1: FROM r.example/base:1\n".to_vec())).await;
    let alice = ClusterClient::new(
        m.channel(Some(&creds(&ca, "alice", Role::User)))
            .await
            .unwrap(),
    );
    let mut log = alice
        .clone()
        .build_logs(BuildLogsRequest {
            namespace: "shop".into(),
            name: "web-2".into(),
            follow: true,
        })
        .await
        .unwrap()
        .into_inner();
    let first = tokio::time::timeout(Duration::from_secs(10), log.message())
        .await
        .expect("the log so far")
        .unwrap()
        .unwrap();
    assert_eq!(first.data, b"STEP 1/1: FROM r.example/base:1\n");
    send(Frame::Stderr(b"pushing\n".to_vec())).await;
    let pinned = "r.example/shop/web@sha256:abcd";
    send(Frame::Built(BuildResult {
        digest: "sha256:abcd".into(),
        pinned: pinned.into(),
    }))
    .await;
    send(Frame::ExitCode(0)).await;
    let mut rest = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(c) = log.message().await.unwrap() {
            rest.extend(c.data);
        }
    })
    .await
    .expect("the followed log ends with the build");
    assert_eq!(rest, b"pushing\n");

    // Succeeded, its log kept, the Service on the pinned image.
    until_within("the build succeeded", Duration::from_secs(10), || {
        web2()["phase"] == "Succeeded"
    })
    .await;
    let s = web2();
    assert_eq!(s["digest"], "sha256:abcd");
    assert_eq!(s["pinned"], pinned);
    assert_eq!(s["log"], "STEP 1/1: FROM r.example/base:1\npushing\n");
    let web = m
        .store
        .get(&legion_api::ObjectKey::new(
            legion_api::Kind::Service,
            "shop",
            "web",
        ))
        .unwrap()
        .unwrap();
    assert_eq!(web.spec["pod"]["containers"][0]["image"], pinned);

    // A build the node fails says why.
    admin
        .apply(object(
            "Build",
            "shop",
            "web-3",
            serde_json::json!({
                "source": { "git": { "url": "https://git.example/shop/web" } },
                "image": "r.example/shop/web:3",
            }),
        ))
        .await
        .unwrap();
    let offer = tokio::time::timeout(Duration::from_secs(20), offers.message())
        .await
        .expect("the second build offered")
        .unwrap()
        .expect("an offer");
    let (to_manager, from_worker) = tokio::sync::mpsc::channel::<SessionFrame>(8);
    for f in [
        Frame::Attach(offer.id),
        Frame::Error(SessionError {
            code: tonic::Code::Aborted as i32,
            message: "legion local build failed (exit status: 1)".into(),
        }),
    ] {
        to_manager
            .send(SessionFrame { frame: Some(f) })
            .await
            .unwrap();
    }
    let _attached = w1
        .clone()
        .attach(tokio_stream::wrappers::ReceiverStream::new(from_worker))
        .await
        .unwrap()
        .into_inner();
    let web3 = build_status("web-3");
    until_within("the second build failed", Duration::from_secs(10), || {
        web3()["phase"] == "Failed"
    })
    .await;
    assert_eq!(
        web3()["message"],
        "legion local build failed (exit status: 1)"
    );

    // Nor may alice ask a node to build.
    let open = SessionFrame {
        frame: Some(Frame::Open(SessionOpen {
            namespace: "shop".into(),
            task: "web".into(),
            container: String::new(),
            action: Some(Action::Build(Default::default())),
        })),
    };
    let r = PodsClient::new(
        m.channel(Some(&creds(&ca, "alice", Role::User)))
            .await
            .unwrap(),
    )
    .session(tokio_stream::iter([open]))
    .await;
    let refused = match r {
        Err(e) => e,
        Ok(s) => s.into_inner().message().await.unwrap_err(),
    };
    assert_eq!(refused.code(), Code::InvalidArgument, "{refused:?}");
    beating.abort();
    // They hold the store, which stops only once let go.
    drop((web2, web3));
    m.stop().await;
}

/// Events (CONSOLE.md phase 2): a Service's own and its tasks', followed as
/// they happen and kept for whoever asks after.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn events_say_what_happened_to_a_service_and_its_tasks() {
    use legion_proto::v1::EventsRequest;
    let m = Running::start().await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let ask = |follow| EventsRequest {
        namespace: "default".into(),
        kind: "Service".into(),
        name: "web".into(),
        follow,
    };
    let mut following = eventually(|| {
        let m = &m;
        async move { m.cluster().await.events(ask(true)).await }
    })
    .await
    .into_inner();
    let first = following.message().await.unwrap().unwrap();
    assert!(first.events.is_empty(), "{first:?}");

    let mut objects = m.objects().await;
    objects.apply(apply(service("web", 1))).await.unwrap();
    let mut seen = Vec::new();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !(seen.contains(&"Service Created".to_owned())
        && seen.iter().any(|s: &String| s.starts_with("Task Created")))
    {
        let next = tokio::time::timeout_at(deadline, following.message())
            .await
            .unwrap_or_else(|_| panic!("events so far: {seen:?}"))
            .unwrap()
            .unwrap();
        for e in next.events {
            assert!(
                (e.kind == "Service" && e.name == "web") || (e.kind == "Task" && e.owner == "web"),
                "{e:?}"
            );
            seen.push(format!("{} {}", e.kind, e.reason));
        }
    }

    // Kept for whoever asks after, oldest first.
    let mut kept = m
        .cluster()
        .await
        .events(ask(false))
        .await
        .unwrap()
        .into_inner();
    let backlog = kept.message().await.unwrap().unwrap().events;
    assert_eq!(backlog[0].kind, "Service", "{backlog:?}");
    assert_eq!(backlog[0].reason, "Created", "{backlog:?}");
    assert!(kept.message().await.unwrap().is_none(), "not followed");

    // Asked wrongly.
    for (namespace, kind, name) in [
        ("", "Service", "web"),
        ("default", "Node", "n1"),
        ("default", "", "web"),
    ] {
        let err = m
            .cluster()
            .await
            .events(EventsRequest {
                namespace: namespace.into(),
                kind: kind.into(),
                name: name.into(),
                follow: false,
            })
            .await
            .unwrap_err();
        assert_eq!(
            err.code(),
            Code::InvalidArgument,
            "{namespace}/{kind}/{name}: {err}"
        );
    }
    m.stop().await;
}

/// Long operations (CONSOLE.md phase 10): a drain and the move of a Volume
/// off its node, followed through `Cluster.Activity` stage by stage, who
/// drained it found in the audit trail; past the move's switch-over, its
/// cancels are refused: the node made active again, the Volume asked back,
/// the Volume deleted. With no controllers, so only the test moves it on.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_says_each_stage_and_refuses_a_cancel_past_its_switch_over() {
    use legion_api::activity::{Operation, OperationKind, OperationState};
    use legion_api::{Kind, Object as Stored, ObjectKey};
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let config = ManagerConfig {
        raft: Running::quick_raft(),
        heartbeat: STEADY,
        registry_loopback: true,
        controllers: false,
        name: manager_name(&addr),
        ..ManagerConfig::new(dir.path(), &addr)
    };
    let m = Running::serve_config(dir, listener, config, None).await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let put = |object: Stored| {
        let raft = m.store.raft.clone();
        async move {
            raft.client_write(legion_store::Command::Put {
                object,
                precondition: legion_store::Precondition::None,
            })
            .await
            .unwrap();
        }
    };
    for name in ["w1", "w2"] {
        let mut node = Stored::new(Kind::Node, "", name, serde_json::json!({}));
        node.status = serde_json::json!({ "state": "ready" });
        put(node).await;
    }
    let key = ObjectKey::new(Kind::Volume, "default", "data");
    let mut volume = Stored::new(Kind::Volume, "default", "data", serde_json::json!({}));
    volume.status = serde_json::json!({ "node": "w1" });
    put(volume).await;
    let mut ops = m
        .cluster()
        .await
        .activity(legion_proto::v1::ActivityRequest { follow: true })
        .await
        .unwrap()
        .into_inner();
    let first = ops.message().await.unwrap().unwrap();
    assert!(first.operations_json.is_empty(), "nothing under way yet");
    // The latest of each operation, by id, as they come.
    let mut latest: std::collections::BTreeMap<String, Operation> = Default::default();
    let mut until_op = async |what: &str, f: &dyn Fn(&Operation) -> bool| -> Operation {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
        loop {
            if let Some(op) = latest.values().find(|o| f(o)) {
                return op.clone();
            }
            let r = tokio::time::timeout_at(deadline, ops.message())
                .await
                .unwrap_or_else(|_| panic!("timed out: {what}; seen {latest:#?}"))
                .unwrap()
                .unwrap();
            for json in r.operations_json {
                let op: Operation = serde_json::from_slice(&json).unwrap();
                latest.insert(op.id.clone(), op);
            }
        }
    };
    let objects = m.objects().await;
    let set = |kind: &str, name: &str, spec: serde_json::Value| {
        let mut objects = objects.clone();
        let (kind, name) = (kind.to_owned(), name.to_owned());
        async move {
            let namespace = if kind == "Node" { "" } else { "default" };
            objects
                .apply(apply(Object {
                    kind,
                    namespace: namespace.into(),
                    name,
                    spec_json: spec.to_string().into_bytes(),
                    ..Default::default()
                }))
                .await
        }
    };

    set("Node", "w1", serde_json::json!({ "availability": "drain" }))
        .await
        .unwrap();
    let drain = until_op("the drain", &|o| o.kind == OperationKind::Drain).await;
    assert_eq!(drain.what, "drain node w1");
    let status = |s: serde_json::Value| {
        let mut v = m.store.get(&key).unwrap().unwrap();
        v.status = s;
        v
    };
    let moving = |phase: &str| serde_json::json!({ "node": "w1", "migration": { "to": "w2", "phase": phase } });
    put(status(moving("copying"))).await;
    let mv = until_op("the move", &|o| o.kind == OperationKind::Move).await;
    assert_eq!(mv.what, "move Volume default/data from w1 to w2");
    assert_eq!(mv.part_of, drain.id, "the drain's");
    assert_eq!(mv.stage.as_str(), "preparing");

    // Before the switch-over, a cancel goes through as asked.
    put(status(moving("copied"))).await;
    until_op("stopping", &|o| {
        o.kind == OperationKind::Move && o.stage.as_str() == "stopping"
    })
    .await;
    set("Volume", "data", serde_json::json!({ "node": "w1" }))
        .await
        .expect("called off before the switch-over");
    set("Volume", "data", serde_json::json!({})).await.unwrap();

    put(status(moving("finishing"))).await;
    until_op("the switch-over", &|o| {
        o.kind == OperationKind::Move && o.stage.as_str() == "switch-over"
    })
    .await;
    let refused = |r: Result<tonic::Response<legion_proto::v1::ApplyResponse>, tonic::Status>,
                   what: &str| {
        let e = r.expect_err(what);
        assert_eq!(e.code(), Code::FailedPrecondition, "{what}: {e}");
        assert!(e.message().contains("switch-over"), "{what}: {e}");
    };
    refused(
        set(
            "Node",
            "w1",
            serde_json::json!({ "availability": "active" }),
        )
        .await,
        "the drain cancelled",
    );
    refused(
        set("Volume", "data", serde_json::json!({ "node": "w1" })).await,
        "the Volume asked back",
    );
    let deleted = objects
        .clone()
        .delete(DeleteRequest {
            r#ref: Some(ObjectRef {
                kind: "Volume".into(),
                namespace: "default".into(),
                name: "data".into(),
            }),
            expected_version: None,
            with_contents: false,
        })
        .await
        .expect_err("deleted in its switch-over");
    assert_eq!(deleted.code(), Code::FailedPrecondition, "{deleted}");
    assert!(deleted.message().contains("switch-over"), "{deleted}");
    // Asked to go where it goes anyway is no cancel.
    set("Volume", "data", serde_json::json!({ "node": "w2" }))
        .await
        .expect("asked for where it goes");

    put(status(
        serde_json::json!({ "node": "w2", "leftovers": ["w1"] }),
    ))
    .await;
    until_op("the cleanup", &|o| {
        o.kind == OperationKind::Move && o.stage.as_str() == "cleanup"
    })
    .await;
    put(status(serde_json::json!({ "node": "w2" }))).await;
    let mv = until_op("the move done", &|o| {
        o.kind == OperationKind::Move && o.state == OperationState::Succeeded
    })
    .await;
    let stages: Vec<&str> = mv.stages.iter().map(|s| s.stage.as_str()).collect();
    assert_eq!(
        stages,
        ["preparing", "stopping", "switch-over", "cleanup"],
        "each stage in turn (no transfer runs here, so no full copy is seen)"
    );
    set(
        "Node",
        "w1",
        serde_json::json!({ "availability": "active" }),
    )
    .await
    .expect("made active once the move is done");
    let drain = until_op("the drain cancelled", &|o| {
        o.kind == OperationKind::Drain && o.state == OperationState::Cancelled
    })
    .await;
    assert_eq!(drain.message, "the node was made active again");
    // Who drained it, from the audit trail (no TLS here: `none`).
    let drain = until_op("who drained", &|o| {
        o.kind == OperationKind::Drain && !o.by.is_empty()
    })
    .await;
    assert_eq!(drain.by, "none");
    m.stop().await;
}

/// Asks the leader what `change` would do (`Cluster.DryRun`).
async fn dry_run(
    cluster: &mut ClusterClient<Channel>,
    change: serde_json::Value,
) -> Result<legion_api::dryrun::DryRun, tonic::Status> {
    let r = cluster
        .dry_run(legion_proto::v1::DryRunRequest {
            change_json: change.to_string().into_bytes(),
        })
        .await?;
    Ok(serde_json::from_slice(&r.into_inner().dry_run_json).unwrap())
}

/// Checks before disruption (CONSOLE.md phase 11): a drain that would
/// strand a Volume, as `legion node drain` and the console ask first, is
/// said to block, and why; nothing is changed by asking. With no
/// controllers, so only the check runs the planner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dry_run_says_a_drain_would_strand_a_volume() {
    use legion_api::dryrun::Severity;
    use legion_api::{Kind, Object as Stored, ObjectKey};
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let config = ManagerConfig {
        raft: Running::quick_raft(),
        heartbeat: STEADY,
        registry_loopback: true,
        controllers: false,
        name: manager_name(&addr),
        ..ManagerConfig::new(dir.path(), &addr)
    };
    let m = Running::serve_config(dir, listener, config, None).await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let put = |object: Stored| {
        let raft = m.store.raft.clone();
        async move {
            raft.client_write(legion_store::Command::Put {
                object,
                precondition: legion_store::Precondition::None,
            })
            .await
            .unwrap();
        }
    };
    for (name, disk) in [("w1", "ssd"), ("w2", "hdd")] {
        let mut node = Stored::new(Kind::Node, "", name, serde_json::json!({}));
        node.metadata.labels.insert("disk".into(), disk.into());
        node.status = serde_json::json!({ "state": "ready" });
        put(node).await;
    }
    let mut objects = m.objects().await;
    objects
        .apply(apply(Object {
            kind: "Service".into(),
            namespace: "default".into(),
            name: "db".into(),
            spec_json: serde_json::json!({
                "mode": "stateful",
                "replicas": 1,
                "placement": { "constraints": ["node.labels.disk == ssd"] },
                "pod": {
                    "containers": [{ "name": "db", "image": "pg:17" }],
                    "volumes": [{ "name": "data", "claim": { "size": "1G" } }]
                }
            })
            .to_string()
            .into_bytes(),
            ..Default::default()
        }))
        .await
        .unwrap();
    let mut volume = Stored::new(Kind::Volume, "default", "data-db-0", serde_json::json!({}));
    volume
        .metadata
        .labels
        .insert("legion.service".into(), "db".into());
    volume.status = serde_json::json!({ "node": "w1" });
    put(volume).await;

    let mut cluster = m.cluster().await;
    let d = dry_run(
        &mut cluster,
        serde_json::json!({ "change": "drain", "node": "w1" }),
    )
    .await
    .unwrap();
    assert!(d.blocks(), "{d:#?}");
    let stranded = d
        .findings
        .iter()
        .find(|f| f.reason == "stranded")
        .unwrap_or_else(|| panic!("{d:#?}"));
    assert_eq!(stranded.severity, Severity::Blocking);
    assert_eq!(stranded.object, "Volume default/data-db-0");
    assert_eq!(
        stranded.message,
        "stays on w1: no node takes it: 1 constraints"
    );
    assert!(
        d.render()
            .ends_with("refused (--force to go ahead anyway)."),
        "{}",
        d.render()
    );
    // Nothing was changed by asking.
    let w1 = m
        .store
        .get(&ObjectKey::new(Kind::Node, "", "w1"))
        .unwrap()
        .unwrap();
    assert_eq!(w1.spec, serde_json::json!({}));

    // The node w2, which nothing needs, drains freely.
    let d = dry_run(
        &mut cluster,
        serde_json::json!({ "change": "drain", "node": "w2" }),
    )
    .await
    .unwrap();
    assert!(!d.blocks(), "{d:#?}");
    // Removing w1, which is up, would lose the Volume's data.
    let d = dry_run(
        &mut cluster,
        serde_json::json!({ "change": "remove-node", "node": "w1" }),
    )
    .await
    .unwrap();
    assert!(
        d.findings
            .iter()
            .any(|f| f.reason == "lost" && f.severity == Severity::Blocking),
        "{d:#?}"
    );
    let e = dry_run(
        &mut cluster,
        serde_json::json!({ "change": "drain", "node": "w9" }),
    )
    .await
    .unwrap_err();
    assert_eq!(e.code(), Code::NotFound, "{e}");
    let e = dry_run(&mut cluster, serde_json::json!({ "change": "reboot" }))
        .await
        .unwrap_err();
    assert_eq!(e.code(), Code::InvalidArgument, "{e}");
    m.stop().await;
}

/// A dry run is asked by who may make the change.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dry_run_is_for_who_may_make_the_change() {
    let ca = Ca::generate().unwrap();
    let m = Running::start_with(Some(&ca)).await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let admin = m.objects().await;
    let mut web = service("web", 1);
    web.namespace = "a".into();
    for req in [
        apply(web),
        binding("a", "alice", "view"),
        binding("a", "bob", "edit"),
    ] {
        eventually(|| {
            let mut admin = admin.clone();
            let req = req.clone();
            async move { admin.apply(req).await }
        })
        .await;
    }
    let user = |name: &str| {
        let creds = creds(&ca, name, Role::User);
        let m = &m;
        async move { ClusterClient::new(m.channel(Some(&creds)).await.unwrap()) }
    };
    let delete_web =
        serde_json::json!({ "change": "delete-service", "namespace": "a", "service": "web" });
    let mut alice = user("alice").await;
    denied(dry_run(&mut alice, delete_web.clone()).await);
    let mut bob = user("bob").await;
    denied(
        dry_run(
            &mut bob,
            serde_json::json!({ "change": "drain", "node": "n1" }),
        )
        .await,
    );
    let d = dry_run(&mut bob, delete_web).await.unwrap();
    assert!(!d.blocks(), "{d:#?}");
    m.stop().await;
}

/// A fresh manager that joins at `via` as a witness: it votes, runs no
/// tasks and never stands for leader.
async fn join_witness(via: &str, token: &str, name: &str, admin: ClientTlsConfig) -> Running {
    let dir = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let id = legion_manager::node_id(dir.path()).unwrap();
    let joined = legion_manager::join(via, token, name, id, &addr)
        .await
        .unwrap();
    let config = ManagerConfig {
        raft: Running::quick_raft(),
        tls: Some(joined.tls),
        heartbeat: HEARTBEAT,
        registry_loopback: true,
        name: name.into(),
        witness: true,
        ..ManagerConfig::new(dir.path(), &addr)
    };
    let m = Running::serve_config(dir, listener, config, Some(admin)).await;
    until_within(
        "the witness knows the leader",
        Duration::from_secs(30),
        || m.store.raft.metrics().borrow().current_leader.is_some(),
    )
    .await;
    m
}

async fn availability(c: &mut ClusterClient<Channel>, namespace: &str) -> legion_api::ha::Report {
    // On a busy host the leader may miss its quorum for a moment.
    let r = eventually_within(Duration::from_secs(60), || {
        let mut c = c.clone();
        let namespace = namespace.to_owned();
        async move {
            c.availability(legion_proto::v1::AvailabilityRequest { namespace })
                .await
        }
    })
    .await
    .into_inner();
    serde_json::from_slice(&r.report_json).unwrap()
}

/// High availability (docs/HA.md): `Cluster.Availability` names the
/// single points of failure each caller may see, and a witness makes two
/// managers three: it votes, so the cluster survives losing the leader,
/// but it never leads, so a full manager takes over.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_witness_votes_but_never_leads() {
    let ca = Ca::generate().unwrap();
    let first = Running::start_with(Some(&ca)).await;
    first.cluster().await.init(InitRequest {}).await.unwrap();
    let admin_objects = first.objects().await;
    for request in [
        binding("a", "alice", "view"),
        apply(Object {
            namespace: "a".into(),
            ..service("web", 1)
        }),
        apply(Object {
            namespace: "b".into(),
            ..service("web", 1)
        }),
    ] {
        eventually(|| {
            let mut c = admin_objects.clone();
            let request = request.clone();
            async move { c.apply(request).await }
        })
        .await;
    }
    let token = first
        .cluster()
        .await
        .join_token(JoinTokenRequest {
            role: "manager".into(),
            rotate: false,
        })
        .await
        .unwrap()
        .into_inner()
        .token;
    let admin = creds(&ca, "admin", Role::Admin);
    let second = Running::join(&first.addr, &token, "m2", admin.clone()).await;

    // Two managers: losing either leaves no quorum.
    let reasons = |r: &legion_api::ha::Report| -> Vec<(String, String)> {
        r.findings
            .iter()
            .map(|f| (f.reason.clone(), f.object.clone()))
            .collect()
    };
    let mut c = first.cluster().await;
    until_within("both managers vote", Duration::from_secs(20), || {
        first
            .store
            .raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .voter_ids()
            .count()
            == 2
    })
    .await;
    let two = availability(&mut c, "").await;
    assert!(
        reasons(&two).contains(&("managers".into(), String::new())),
        "{two:?}"
    );
    assert!(
        reasons(&two).contains(&("one-replica".into(), "Service a/web".into())),
        "{two:?}"
    );
    // A user sees her namespace's, not the cluster's, and is told of the rest.
    let mut alice = ClusterClient::new(
        first
            .channel(Some(&creds(&ca, "alice", Role::User)))
            .await
            .unwrap(),
    );
    let hers = availability(&mut alice, "").await;
    assert_eq!(
        reasons(&hers),
        [("one-replica".to_owned(), "Service a/web".to_owned())]
    );
    assert!(hers.managers.is_empty() && hers.hidden >= 1, "{hers:?}");
    denied(
        alice
            .availability(legion_proto::v1::AvailabilityRequest {
                namespace: "b".into(),
            })
            .await,
    );

    // A witness joins: three voters, two that may lead.
    let witness = join_witness(&first.addr, &token, "w", admin).await;
    let witness_id = witness.store.raft.metrics().borrow().id;
    let status = witness
        .cluster()
        .await
        .status(StatusRequest {})
        .await
        .unwrap()
        .into_inner();
    assert!(status.witness, "{status:?}");
    // The leader learns it is a witness as it learns its name.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let three = loop {
        let r = availability(&mut c, "").await;
        let voters = r.managers.iter().filter(|m| m.voter).count();
        if voters == 3 && r.managers.iter().any(|m| m.witness && m.name == "w") {
            break r;
        }
        assert!(tokio::time::Instant::now() < deadline, "{r:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert!(
        !reasons(&three)
            .iter()
            .any(|(r, _)| r == "managers" || r == "leaders"),
        "{three:?}"
    );
    let members = eventually_within(Duration::from_secs(60), || {
        let mut c = c.clone();
        async move { c.status(StatusRequest {}).await }
    })
    .await
    .into_inner()
    .members;
    assert!(
        members.iter().any(|m| m.id == witness_id && m.witness),
        "{members:?}"
    );
    // Demoting the leader is checked first: an election, two voters left,
    // one of them able to lead (the Node as an agent would have made it).
    let leader_name = manager_name(&first.addr);
    eventually(|| {
        let mut admin = admin_objects.clone();
        let node = object(
            "Node",
            "",
            &leader_name,
            serde_json::json!({ "role": "manager" }),
        );
        async move { admin.apply(node).await }
    })
    .await;
    let demote = legion_proto::v1::DryRunRequest {
        change_json: serde_json::to_vec(&legion_api::dryrun::Change::Demote {
            node: leader_name.clone(),
        })
        .unwrap(),
    };
    let checked = eventually_within(Duration::from_secs(60), || {
        let mut c = c.clone();
        let demote = demote.clone();
        async move { c.dry_run(demote).await }
    })
    .await
    .into_inner();
    let d: legion_api::dryrun::DryRun = serde_json::from_slice(&checked.dry_run_json).unwrap();
    let found: Vec<&str> = d.findings.iter().map(|f| f.reason.as_str()).collect();
    assert_eq!(found, ["leaders", "quorum", "leader"], "{d:?}");
    assert!(!d.blocks(), "{d:?}");
    // Refused to a user who may not change roles.
    let err = alice
        .dry_run(legion_proto::v1::DryRunRequest {
            change_json: serde_json::to_vec(&legion_api::dryrun::Change::Demote {
                node: leader_name.clone(),
            })
            .unwrap(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::PermissionDenied, "{err}");

    // It may not start a cluster of its own.
    let err = witness
        .cluster()
        .await
        .init(InitRequest {})
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err}");

    // The leader lost: the other full manager leads, never the witness,
    // and writes go on through the witness.
    let second_id = second.store.raft.metrics().borrow().id;
    // Not before the other has all the leader wrote: where only the witness
    // had the last of it, neither could be elected.
    let written = first.store.raft.metrics().borrow().last_log_index;
    until_within("m2 has the leader's log", Duration::from_secs(60), || {
        second.store.raft.metrics().borrow().last_log_index >= written
    })
    .await;
    first.stop().await;
    until_within("m2 leads", Duration::from_secs(60), || {
        second.store.raft.metrics().borrow().current_leader == Some(second_id)
    })
    .await;
    assert_ne!(
        witness.store.raft.metrics().borrow().current_leader,
        Some(witness_id)
    );
    let through = witness.objects().await;
    eventually(|| {
        let mut c = through.clone();
        async move { c.apply(apply(service("after", 1))).await }
    })
    .await;
    witness.stop().await;
    second.stop().await;
}

/// Leadership handed on with nothing brought down (`legion node lead`,
/// docs/HA.md): the leader goes quiet until the others' leases on it run
/// out, then the manager asked for stands and is elected. A worker
/// heartbeating throughout is never marked down; the witness never leads;
/// writes go on after; and it goes back the same way.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn leadership_is_handed_on_with_nothing_down() {
    let ca = Ca::generate().unwrap();
    let first = Running::start_with(Some(&ca)).await;
    first.cluster().await.init(InitRequest {}).await.unwrap();
    let token = first
        .cluster()
        .await
        .join_token(JoinTokenRequest {
            role: "manager".into(),
            rotate: false,
        })
        .await
        .unwrap()
        .into_inner()
        .token;
    let admin = creds(&ca, "admin", Role::Admin);
    let second = Running::join(&first.addr, &token, "m2", admin.clone()).await;
    let witness = join_witness(&first.addr, &token, "w", admin.clone()).await;
    let id = |m: &Running| m.store.raft.metrics().borrow().id;
    let leads = |m: &Running| m.store.raft.metrics().borrow().current_leader;
    // Three voters, each known by name (the leader learns names in passes).
    let mut c = first.cluster().await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let managers = loop {
        let r = availability(&mut c, "").await;
        if r.managers.iter().filter(|m| m.voter).count() == 3
            && r.managers.iter().all(|m| !m.name.starts_with('#'))
        {
            break r.managers;
        }
        assert!(tokio::time::Instant::now() < deadline, "{r:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let first_name = manager_name(&first.addr);
    let second_name = managers
        .iter()
        .find(|m| m.name != first_name && !m.witness)
        .expect("the second manager")
        .name
        .clone();

    // A worker heartbeating throughout, as an agent does.
    let w1 = creds(&ca, "w1", Role::Worker);
    let d1 = DispatcherClient::new(second.channel(Some(&w1)).await.unwrap());
    eventually(|| {
        let mut d = d1.clone();
        async move {
            d.register(RegisterRequest {
                node: String::new(),
                status_json: br#"{"state":"ready"}"#.to_vec(),
                ..Default::default()
            })
            .await
        }
    })
    .await;
    let beating = {
        let d1 = d1.clone();
        tokio::spawn(async move {
            loop {
                let _ = d1
                    .clone()
                    .heartbeat(HeartbeatRequest {
                        node: String::new(),
                        ..Default::default()
                    })
                    .await;
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        })
    };
    until("w1 ready", || {
        node_state(&first, "w1").as_deref() == Some("ready")
    })
    .await;
    // An agent is told of the full managers to turn to, never the witness,
    // which serves no clients (an agent turned to a destroyed witness's
    // address and failed a task's start, 2026-11-27).
    let told = d1
        .clone()
        .heartbeat(HeartbeatRequest {
            node: String::new(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner()
        .managers;
    assert!(
        told.contains(&first.addr) && told.contains(&second.addr),
        "{told:?}"
    );
    assert!(!told.contains(&witness.addr), "{told:?}");

    // Refused: to a witness, to the leader itself, by a user.
    let err = c
        .lead(legion_proto::v1::LeadRequest { node: "w".into() })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::FailedPrecondition, "{err}");
    let err = c
        .lead(legion_proto::v1::LeadRequest {
            node: first_name.clone(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), tonic::Code::AlreadyExists, "{err}");
    let mut alice = ClusterClient::new(
        first
            .channel(Some(&creds(&ca, "alice", Role::User)))
            .await
            .unwrap(),
    );
    denied(
        alice
            .lead(legion_proto::v1::LeadRequest {
                node: second_name.clone(),
            })
            .await,
    );

    // Handed to the second manager.
    assert_eq!(leads(&first), Some(id(&first)));
    let r = c
        .lead(legion_proto::v1::LeadRequest {
            node: second_name.clone(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(r.leader, second_name);
    eprintln!("handed to {second_name} in {} ms", r.took_ms);
    // At least the followers' lease (`quick_raft`: 3 s), and not much more.
    assert!((3000..15_000).contains(&r.took_ms), "{r:?}");
    // Each hears of it with the new leader's first message.
    until("every manager follows the new leader", || {
        [&first, &second, &witness]
            .iter()
            .all(|m| leads(m) == Some(id(&second)))
    })
    .await;
    let status = witness
        .cluster()
        .await
        .status(StatusRequest {})
        .await
        .unwrap()
        .into_inner();
    assert_eq!(status.leader_name, second_name, "{status:?}");
    // The worker was never marked down, and stays ready.
    assert_eq!(node_state(&first, "w1").as_deref(), Some("ready"));
    tokio::time::sleep(Duration::from_secs(3)).await;
    assert_eq!(node_state(&second, "w1").as_deref(), Some("ready"));
    // Writes go on, through the old leader too.
    let through = first.objects().await;
    eventually(|| {
        let mut c = through.clone();
        async move { c.apply(apply(service("after", 1))).await }
    })
    .await;

    // And back.
    let r = second
        .cluster()
        .await
        .lead(legion_proto::v1::LeadRequest {
            node: first_name.clone(),
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(r.leader, first_name);
    eprintln!("handed back to {first_name} in {} ms", r.took_ms);
    until("the witness follows it", || {
        leads(&witness) == Some(id(&first))
    })
    .await;
    assert_eq!(node_state(&first, "w1").as_deref(), Some("ready"));
    beating.abort();
    witness.stop().await;
    second.stop().await;
    first.stop().await;
}

/// Every manager reports the cluster, whichever leads: its objects from
/// the manager's own replica, and what the agents report (heard by the
/// leader alone) as the leader last sent it. A scraper of one manager lost
/// the cluster's metrics while another led (seen 2026-11-23: Jax's System
/// page, scraping the Ryzen, went blank while weft led). The system
/// namespace's usage, which a follower asks for, is the admin's and the
/// managers' alone.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_manager_reports_the_cluster_whichever_leads() {
    let ca = Ca::generate().unwrap();
    let first = Running::start_with(Some(&ca)).await;
    first.cluster().await.init(InitRequest {}).await.unwrap();
    let token = first
        .cluster()
        .await
        .join_token(JoinTokenRequest {
            role: "manager".into(),
            rotate: false,
        })
        .await
        .unwrap()
        .into_inner()
        .token;
    let admin = creds(&ca, "admin", Role::Admin);
    let second = Running::join(&first.addr, &token, "m2", admin.clone()).await;
    let objects = first.objects().await;
    eventually(|| {
        let mut c = objects.clone();
        async move { c.apply(apply(service("web", 1))).await }
    })
    .await;

    // A worker heartbeating with its pool's space, through the follower.
    let w1 = creds(&ca, "w1", Role::Worker);
    let d1 = DispatcherClient::new(second.channel(Some(&w1)).await.unwrap());
    eventually(|| {
        let mut d = d1.clone();
        async move {
            d.register(RegisterRequest {
                node: String::new(),
                status_json: br#"{"state":"ready"}"#.to_vec(),
                ..Default::default()
            })
            .await
        }
    })
    .await;
    let beating = {
        let d1 = d1.clone();
        tokio::spawn(async move {
            loop {
                let _ = d1
                    .clone()
                    .heartbeat(HeartbeatRequest {
                        node: String::new(),
                        telemetry: Some(legion_proto::v1::NodeTelemetry {
                            zfs_used_bytes: 1234,
                            zfs_avail_bytes: 5678,
                            ..Default::default()
                        }),
                        ..Default::default()
                    })
                    .await;
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        })
    };
    let reports = |m: &Running| {
        let text = m.metrics.collect().finish();
        text.contains("\nlegion_objects{kind=\"Service\",namespace=\"default\"} 1\n")
            && text.contains("\nlegion_node_zfs_used_bytes{node=\"w1\"} 1234\n")
            && text.contains("\nlegion_node_zfs_available_bytes{node=\"w1\"} 5678\n")
    };
    until("the leader and the follower report the cluster", || {
        reports(&first) && reports(&second)
    })
    .await;
    let follower = second.metrics.collect().finish();
    assert!(follower.contains("\nlegion_raft_leader 0\n"), "{follower}");
    assert!(!follower.contains("legion_raft_follower_lag"), "{follower}");

    // Leadership handed on: the old leader, now following, still reports
    // it all, the agents' reports included. (The leader learns the
    // managers' names in passes.)
    let mut c = first.cluster().await;
    let first_name = manager_name(&first.addr);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let second_name = loop {
        let r = availability(&mut c, "").await;
        if let Some(m) = r
            .managers
            .iter()
            .find(|m| m.name != first_name && !m.name.starts_with('#'))
        {
            break m.name.clone();
        }
        assert!(tokio::time::Instant::now() < deadline, "{r:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    let r = c
        .lead(legion_proto::v1::LeadRequest { node: second_name })
        .await
        .unwrap()
        .into_inner();
    eprintln!("handed on in {} ms", r.took_ms);
    let second_id = second.store.raft.metrics().borrow().id;
    until("the first follows the second", || {
        first.store.raft.metrics().borrow().current_leader == Some(second_id)
    })
    .await;
    until("both report the cluster again", || {
        reports(&first) && reports(&second)
    })
    .await;
    assert!(
        first
            .metrics
            .collect()
            .finish()
            .contains("\nlegion_raft_leader 0\n")
    );

    // The system namespace's usage: refused to a user, at either manager.
    for m in [&first, &second] {
        let mut alice = ClusterClient::new(
            m.channel(Some(&creds(&ca, "alice", Role::User)))
                .await
                .unwrap(),
        );
        denied(
            alice
                .usage(legion_proto::v1::UsageRequest {
                    namespace: String::new(),
                    system: true,
                })
                .await,
        );
    }
    beating.abort();
    second.stop().await;
    first.stop().await;
}

/// A manager stops however its connections behave: a stream it passes on
/// from the leader ends with it, and a connection gone quiet (as one
/// half-open through a NAT does) is closed once the shutdown's grace is
/// up, instead of holding it forever (seen 2026-11-23 on a witness across
/// the internet).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_manager_stops_with_streams_and_quiet_connections_open() {
    let ca = Ca::generate().unwrap();
    let first = Running::start_with(Some(&ca)).await;
    first.cluster().await.init(InitRequest {}).await.unwrap();
    let token = first
        .cluster()
        .await
        .join_token(JoinTokenRequest {
            role: "manager".into(),
            rotate: false,
        })
        .await
        .unwrap()
        .into_inner()
        .token;
    let admin = creds(&ca, "admin", Role::Admin);
    let second = Running::join(&first.addr, &token, "m2", admin.clone()).await;
    until("the follower knows the leader", || {
        second.store.raft.metrics().borrow().current_leader
            == Some(first.store.raft.metrics().borrow().id)
    })
    .await;
    // A stream the follower passes on from the leader, kept open.
    let mut usage = second
        .cluster()
        .await
        .watch_usage(legion_proto::v1::UsageRequest {
            namespace: String::new(),
            system: false,
        })
        .await
        .unwrap()
        .into_inner();
    usage.message().await.unwrap().unwrap();
    // A connection that opens and says nothing more.
    let quiet = tokio::net::TcpStream::connect(&second.addr).await.unwrap();

    let began = tokio::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(30), second.stop())
        .await
        .expect("the manager stopped");
    assert!(
        began.elapsed() < Duration::from_secs(20),
        "{:?}",
        began.elapsed()
    );
    // The stream it passed on ended with it.
    let ended = tokio::time::timeout(Duration::from_secs(5), usage.message()).await;
    assert!(
        matches!(ended, Ok(Ok(None)) | Ok(Err(_))),
        "the passed-on stream ended: {ended:?}"
    );
    drop(quiet);
    first.stop().await;
}

/// Found by an audit: inspecting a registry's image needed no rights, so
/// anyone with a certificate had the manager reach any registry named and
/// learned what a namespace's ImagePolicy makes of it. It takes reading the
/// namespace's Services now.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn inspecting_a_registrys_image_takes_reading_the_namespace() {
    let ca = Ca::generate().unwrap();
    let m = Running::start_with(Some(&ca)).await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let admin = m.objects().await;
    eventually(|| {
        let mut admin = admin.clone();
        async move { admin.apply(binding("shop", "alice", "view")).await }
    })
    .await;
    let inspect = |name: &str, namespace: &str| {
        let user = creds(&ca, name, Role::User);
        let namespace = namespace.to_owned();
        let m = &m;
        async move {
            ClusterClient::new(m.channel(Some(&user)).await.unwrap())
                .inspect_registry_image(legion_proto::v1::InspectRegistryImageRequest {
                    image: "registry.invalid:1/x/y:1".into(),
                    namespace,
                    secret: String::new(),
                    node: String::new(),
                })
                .await
        }
    };
    // Nobody's: refused before anything is reached.
    denied(inspect("mallory", "shop").await);
    denied(inspect("alice", "bank").await);
    // Alice reads shop: let through (the registry, unreachable, is the
    // only failure left).
    let r = inspect("alice", "shop").await;
    assert!(
        r.as_ref()
            .is_err_and(|e| e.code() != Code::PermissionDenied),
        "{r:?}"
    );
}

/// Found by an audit: any namespace's editors could have the host mount an
/// NFS server or an iSCSI LUN of their choosing. Only where the namespace
/// allows it (as the cluster admin sets), and never `suid`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_volume_the_host_mounts_takes_its_namespaces_leave() {
    let m = Running::start().await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let objects = m.objects().await;
    let volume = |name: &str, spec: serde_json::Value| {
        let mut objects = objects.clone();
        let req = object("Volume", "shop", name, spec);
        async move { objects.apply(req).await }
    };
    let nfs =
        serde_json::json!({ "driver": "nfs", "nfs": { "server": "files", "path": "/export" } });
    let lun = serde_json::json!({
        "driver": "iscsi",
        "iscsi": { "portal": "192.0.2.5", "target": "iqn.2026-11.x:t", "lun": 0 },
    });
    // A ZFS Volume needs nothing of it.
    eventually(|| volume("data", serde_json::json!({}))).await;
    assert!(denied(volume("files", nfs.clone()).await).contains("nfsVolumes"));
    assert!(denied(volume("disk", lun.clone()).await).contains("iscsiVolumes"));
    apply_json(
        &m,
        "Namespace",
        "shop",
        serde_json::json!({ "security": { "allow": ["nfsVolumes"] } }),
    )
    .await;
    eventually(|| volume("files", nfs.clone())).await;
    assert!(denied(volume("disk", lun.clone()).await).contains("iscsiVolumes"));
    // `suid` is not an option it takes.
    let suid = serde_json::json!({
        "driver": "nfs",
        "nfs": { "server": "files", "path": "/export", "options": ["suid"] },
    });
    let e = volume("setuid", suid).await.unwrap_err();
    assert_eq!(e.code(), Code::InvalidArgument, "{e}");
}

/// Found by an audit: event, build log, connection and load balancer
/// streams went on after the user's rights were gone. Like a watch, they
/// end within a few seconds, saying why.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_users_event_stream_ends_when_their_binding_goes() {
    let ca = Ca::generate().unwrap();
    let m = Running::start_with(Some(&ca)).await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let mut admin = m.objects().await;
    eventually(|| {
        let mut admin = admin.clone();
        async move { admin.apply(binding("shop", "alice", "view")).await }
    })
    .await;
    let mut as_alice = ClusterClient::new(
        m.channel(Some(&creds(&ca, "alice", Role::User)))
            .await
            .unwrap(),
    );
    let mut events = as_alice
        .events(legion_proto::v1::EventsRequest {
            namespace: "shop".into(),
            kind: String::new(),
            name: String::new(),
            follow: true,
        })
        .await
        .unwrap()
        .into_inner();
    // The backlog, then nothing while she may read.
    assert!(events.message().await.unwrap().is_some());
    admin
        .delete(DeleteRequest {
            r#ref: Some(get("RoleBinding", "shop", "alice")),
            expected_version: None,
            with_contents: false,
        })
        .await
        .unwrap();
    let ended = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            match events.message().await {
                Ok(Some(_)) => continue,
                other => return other,
            }
        }
    })
    .await
    .expect("the stream still runs 15 s after her binding went");
    let e = ended.unwrap_err();
    assert_eq!(e.code(), Code::PermissionDenied, "{e}");
}

/// The `manager-silent` alert `m` raises now, if any: its severity and
/// object.
async fn silent_alert(m: &Running) -> Option<(String, String)> {
    let mut w = ClusterClient::new(m.channel(m.tls.as_ref()).await.unwrap())
        .watch_alerts(legion_proto::v1::AlertsRequest {
            namespace: String::new(),
        })
        .await
        .unwrap()
        .into_inner();
    let r = w.message().await.unwrap().unwrap();
    r.alerts
        .into_iter()
        .find(|a| a.kind == "manager-silent")
        .map(|a| (a.severity, a.object))
}

/// A witness whose machine is gone for good is removed by name, as a
/// manager's Node deleted removes it: it has no Node (it runs no agent), so
/// it could not be removed at all, and kept counting toward the quorum
/// without answering (found 2026-11-27, a witness's VPS destroyed). Checked
/// first like any node's removal; a second removal, or a name no manager
/// has, is not found.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_witness_gone_for_good_is_removed_by_name() {
    let ca = Ca::generate().unwrap();
    let first = Running::start_with(Some(&ca)).await;
    first.cluster().await.init(InitRequest {}).await.unwrap();
    let token = first
        .cluster()
        .await
        .join_token(JoinTokenRequest {
            role: "manager".into(),
            rotate: false,
        })
        .await
        .unwrap()
        .into_inner()
        .token;
    let admin = creds(&ca, "admin", Role::Admin);
    let second = Running::join(&first.addr, &token, "m2", admin.clone()).await;
    let witness = join_witness(&first.addr, &token, "w", admin.clone()).await;
    let witness_id = witness.store.raft.metrics().borrow().id;
    let mut c = first.cluster().await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let r = availability(&mut c, "").await;
        if r.managers.iter().filter(|m| m.voter).count() == 3
            && r.managers.iter().any(|m| m.name == "w" && m.witness)
        {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "{r:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    // Gone for good: the leader no longer hears it, and every manager says
    // so, the second as the first, as the cluster has no other to spare.
    witness.stop().await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    for m in [&first, &second] {
        loop {
            match silent_alert(m).await {
                Some(found) => {
                    assert_eq!(found, ("critical".to_owned(), "Manager/w".to_owned()));
                    break;
                }
                None => assert!(
                    tokio::time::Instant::now() < deadline,
                    "no manager-silent alert"
                ),
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    let checked = c
        .dry_run(legion_proto::v1::DryRunRequest {
            change_json: serde_json::to_vec(&legion_api::dryrun::Change::RemoveNode {
                node: "w".into(),
            })
            .unwrap(),
        })
        .await
        .unwrap()
        .into_inner();
    let d: legion_api::dryrun::DryRun = serde_json::from_slice(&checked.dry_run_json).unwrap();
    assert!(d.moves.is_empty() && d.stopped == 0, "{d:?}");
    assert!(!d.blocks(), "{d:?}");

    let remove = |name: &str| DeleteRequest {
        r#ref: Some(ObjectRef {
            kind: "Node".into(),
            namespace: String::new(),
            name: name.into(),
        }),
        expected_version: None,
        with_contents: false,
    };
    let mut o = first.objects().await;
    o.delete(remove("w")).await.unwrap();
    let members = |m: &Running| -> Vec<u64> {
        let r = m.store.raft.metrics().borrow().clone();
        r.membership_config
            .membership()
            .nodes()
            .map(|(id, _)| *id)
            .collect()
    };
    until("the witness out of the membership", || {
        !members(&first).contains(&witness_id) && !members(&second).contains(&witness_id)
    })
    .await;
    assert_eq!(
        first
            .store
            .raft
            .metrics()
            .borrow()
            .membership_config
            .membership()
            .voter_ids()
            .count(),
        2
    );
    // Out of the membership, it is silent no more.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while silent_alert(&first).await.is_some() {
        assert!(tokio::time::Instant::now() < deadline, "the alert stayed");
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    // The two left still write.
    eventually(|| {
        let mut o = o.clone();
        async move { o.apply(apply(service("after", 1))).await }
    })
    .await;
    for name in ["w", "nobody"] {
        let err = o.delete(remove(name)).await.unwrap_err();
        assert_eq!(err.code(), tonic::Code::NotFound, "{name}: {err}");
    }
    second.stop().await;
}

/// A Namespace holding anything is not deleted alone (its Services ran on
/// without its quota and isolation): the refusal says what it holds. With
/// its contents, everything in it goes, then the Namespace.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_namespace_goes_empty_or_with_what_is_in_it() {
    let m = Running::start().await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let mut api = m.objects().await;
    let put = |kind: &str, namespace: &str, name: &str, spec: serde_json::Value| Object {
        kind: kind.into(),
        namespace: namespace.into(),
        name: name.into(),
        spec_json: spec.to_string().into_bytes(),
        ..Default::default()
    };
    let ns_ref = |name: &str| ObjectRef {
        kind: "Namespace".into(),
        namespace: String::new(),
        name: name.into(),
    };
    for o in [
        put("Namespace", "", "shop", serde_json::json!({})),
        put("Namespace", "", "empty", serde_json::json!({})),
        put(
            "Secret",
            "shop",
            "key",
            serde_json::json!({ "text": "s3cret" }),
        ),
        put(
            "Secret",
            "shop",
            "cert",
            serde_json::json!({ "text": "pem" }),
        ),
        put("Volume", "shop", "data", serde_json::json!({})),
        put(
            "Service",
            "shop",
            "web",
            serde_json::json!({ "replicas": 0, "pod": { "containers": [{ "name": "web", "image": "web:1" }] } }),
        ),
    ] {
        eventually(|| {
            let mut api = api.clone();
            let o = o.clone();
            async move { api.apply(apply(o)).await }
        })
        .await;
    }

    let refused = api
        .delete(DeleteRequest {
            r#ref: Some(ns_ref("shop")),
            expected_version: None,
            with_contents: false,
        })
        .await
        .unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition, "{refused}");
    assert!(
        refused
            .message()
            .contains("holds 1 Service, 2 Secrets and 1 Volume"),
        "{refused}"
    );
    let shop = legion_api::ObjectKey::new(legion_api::Kind::Namespace, "", "shop");
    assert!(
        m.store.get(&shop).unwrap().is_some(),
        "refused, so still there"
    );

    // An empty one goes as before.
    api.delete(DeleteRequest {
        r#ref: Some(ns_ref("empty")),
        expected_version: None,
        with_contents: false,
    })
    .await
    .unwrap();

    api.delete(DeleteRequest {
        r#ref: Some(ns_ref("shop")),
        expected_version: None,
        with_contents: true,
    })
    .await
    .unwrap();
    assert!(m.store.get(&shop).unwrap().is_none());
    for kind in [
        legion_api::Kind::Service,
        legion_api::Kind::Secret,
        legion_api::Kind::Volume,
    ] {
        assert!(
            m.store.list(kind, Some("shop")).unwrap().objects.is_empty(),
            "{kind:?} left in shop"
        );
    }
    m.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn no_zfs_host_path_claim_binds_plain_volumes_and_skips_zfs_only() {
    use legion_api::dispatch::VolumeClaim;

    let m = Running::start_steady().await;
    m.cluster().await.init(InitRequest {}).await.unwrap();
    let mut d = DispatcherClient::new(m.channel(None).await.unwrap());
    let mut objects = m.objects().await;

    for node in ["n1", "n2"] {
        let d = d.clone();
        eventually(move || {
            let mut d = d.clone();
            async move {
                d.register(RegisterRequest {
                    node: node.into(),
                    status_json: br#"{"state":"ready","platform":{"os":"linux","arch":"amd64","noZfs":true}}"#.to_vec(),
                    ..Default::default()
                })
                .await
            }
        })
        .await;
    }

    for (vol_name, spec) in [
        ("plain", serde_json::json!({ "size": "10G" })),
        (
            "snapped",
            serde_json::json!({ "snapshots": [{ "every": "1h", "keep": 6 }] }),
        ),
    ] {
        objects
            .apply(object("Volume", "default", vol_name, spec))
            .await
            .unwrap();
    }

    // Create tasks on n1 and n2 using both volumes so both nodes are permitted to claim them.
    for node in ["n1", "n2"] {
        let mut task = legion_api::Object::new(
            legion_api::Kind::Task,
            "default",
            &format!("t-{node}"),
            serde_json::json!({
                "service": "app",
                "serviceUid": "0000000000000000",
                "serviceGeneration": 1,
                "node": node,
                "pod": {
                    "volumes": [
                        { "name": "a", "volume": { "name": "plain" } },
                        { "name": "b", "volume": { "name": "snapped" } }
                    ],
                    "containers": [{
                        "name": "app",
                        "image": "app:1",
                        "volumeMounts": [
                            { "name": "a", "path": "/a" },
                            { "name": "b", "path": "/b" }
                        ]
                    }]
                }
            }),
        );
        task.status = serde_json::json!({ "state": "preparing" });
        m.store
            .raft
            .client_write(legion_store::Command::Put {
                object: task,
                precondition: legion_store::Precondition::None,
            })
            .await
            .unwrap();
    }

    // Plain volume claimed with a --no-zfs host path binds to n1 and blocks n2.
    let r1 = d
        .claim_volume(ClaimVolumeRequest {
            node: "n1".into(),
            namespace: "default".into(),
            name: "plain".into(),
            dataset: "/var/lib/legion/volumes/default/plain".into(),
            release: false,
        })
        .await
        .unwrap()
        .into_inner();
    let c1: VolumeClaim = serde_json::from_slice(&r1.claim_json).unwrap();
    assert!(matches!(c1, VolumeClaim::Claimed(_)), "{c1:?}");

    let r2 = d
        .claim_volume(ClaimVolumeRequest {
            node: "n2".into(),
            namespace: "default".into(),
            name: "plain".into(),
            dataset: "/var/lib/legion/volumes/default/plain".into(),
            release: false,
        })
        .await
        .unwrap()
        .into_inner();
    let c2: VolumeClaim = serde_json::from_slice(&r2.claim_json).unwrap();
    assert!(
        matches!(c2, VolumeClaim::Elsewhere(ref who) if who == "n1"),
        "{c2:?}"
    );

    let plain_obj = m
        .store
        .get(&legion_api::ObjectKey::new(
            legion_api::Kind::Volume,
            "default",
            "plain",
        ))
        .unwrap()
        .unwrap();
    let plain_status: legion_api::volume::VolumeStatus =
        serde_json::from_value(plain_obj.status).unwrap();
    assert_eq!(plain_status.node, "n1");
    assert_eq!(
        plain_status.dataset,
        "/var/lib/legion/volumes/default/plain"
    );

    // ZFS-only volume (snapshots) claimed with a --no-zfs host path stays unbound!
    let rs = d
        .claim_volume(ClaimVolumeRequest {
            node: "n1".into(),
            namespace: "default".into(),
            name: "snapped".into(),
            dataset: "/var/lib/legion/volumes/default/snapped".into(),
            release: false,
        })
        .await
        .unwrap()
        .into_inner();
    let cs: VolumeClaim = serde_json::from_slice(&rs.claim_json).unwrap();
    assert!(matches!(cs, VolumeClaim::Claimed(_)), "{cs:?}");
    let snapped_obj = m
        .store
        .get(&legion_api::ObjectKey::new(
            legion_api::Kind::Volume,
            "default",
            "snapped",
        ))
        .unwrap()
        .unwrap();
    let snapped_status: legion_api::volume::VolumeStatus =
        serde_json::from_value(snapped_obj.status).unwrap_or_default();
    assert!(
        snapped_status.node.is_empty(),
        "ZFS-only volume must not bind to a --no-zfs host path: {snapped_status:?}"
    );

    m.stop().await;
}
