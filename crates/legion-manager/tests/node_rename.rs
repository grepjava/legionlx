//! End-to-end integration tests for in-place node rename (`legion node rename`).

use std::collections::HashMap;
use std::time::Duration;

use legion_api::{Kind, Object as ApiObject, ObjectKey};
use legion_manager::{Manager, ManagerConfig, Tls, client_config};
use legion_pki::{CERT_LIFETIME, Ca, Identity, Role};
use legion_proto::v1::cluster_client::ClusterClient;
use legion_proto::v1::dispatcher_client::DispatcherClient;
use legion_proto::v1::objects_client::ObjectsClient;
use legion_proto::v1::{
    ApplyRequest, HeartbeatRequest, InitRequest, JoinTokenRequest, Object, RegisterRequest,
    RenameNodeRequest, RenameWorkerRequest,
};
use legion_store::{Command, Precondition, Store};
use serde_json::json;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::{oneshot, watch};
use tokio::task::JoinHandle;
use tonic::Code;
use tonic::transport::{Channel, ClientTlsConfig};

const STEADY: Duration = Duration::from_secs(600);

fn quick_raft() -> openraft::Config {
    openraft::Config {
        cluster_name: "legion".into(),
        heartbeat_interval: 50,
        election_timeout_min: 150,
        election_timeout_max: 300,
        ..Default::default()
    }
}

fn tls_client(ca_pem: &str, cert_pem: &str, key_pem: &str) -> ClientTlsConfig {
    client_config(ca_pem, cert_pem, key_pem)
}

fn issue_client(ca: &Ca, name: &str, role: Role) -> ClientTlsConfig {
    let issued = ca.issue(&Identity::new(name, role), CERT_LIFETIME).unwrap();
    tls_client(ca.cert_pem(), &issued.cert_pem, &issued.key_pem)
}

async fn connect(addr: &str, tls: &ClientTlsConfig) -> Channel {
    let ep = tonic::transport::Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .tls_config(tls.clone())
        .unwrap();
    ep.connect().await.unwrap()
}

struct RunningManager {
    addr: String,
    dir: TempDir,
    store: Option<Store>,
    rename_ready: watch::Receiver<Option<String>>,
    rename_ack: legion_manager::renames::RenameAck,
    renamed: watch::Receiver<Option<legion_manager::renames::Renamed>>,
    stop: Option<oneshot::Sender<()>>,
    task: JoinHandle<()>,
}

impl RunningManager {
    async fn start_initial(ca: &Ca, name: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let issued = ca
            .issue(&Identity::new(name, Role::Manager), CERT_LIFETIME)
            .unwrap();
        let tls = Tls {
            ca_pem: ca.cert_pem().into(),
            cert_pem: issued.cert_pem,
            key_pem: issued.key_pem,
            ca_key_pem: Some(ca.key_pem().into()),
        };
        Self::spawn(dir, listener, addr, tls).await
    }

    async fn join(via: &str, token: &str, name: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let id = legion_manager::node_id(dir.path()).unwrap();
        let joined = legion_manager::join(via, token, name, id, &addr)
            .await
            .unwrap();
        assert_eq!(joined.role, Role::Manager);
        let m = Self::spawn(dir, listener, addr, joined.tls).await;
        until(
            "joined manager knows leader",
            Duration::from_secs(20),
            || m.store().raft.metrics().borrow().current_leader.is_some(),
        )
        .await;
        m
    }

    async fn spawn(dir: TempDir, listener: TcpListener, addr: String, tls: Tls) -> Self {
        let cfg = ManagerConfig {
            raft: quick_raft(),
            tls: Some(tls),
            heartbeat: STEADY,
            controllers: false,
            ..ManagerConfig::new(dir.path(), &addr)
        };
        let manager = Manager::open(cfg).await.unwrap();
        let store = manager.store().clone();
        let rename_ready = manager.rename_ready();
        let rename_ack = manager.rename_ack();
        let renamed = manager.renamed();
        let (tx, rx) = oneshot::channel();
        let task = tokio::spawn(async move {
            manager
                .serve(listener, async {
                    let _ = rx.await;
                })
                .await
                .unwrap();
        });
        Self {
            addr,
            dir,
            store: Some(store),
            rename_ready,
            rename_ack,
            renamed,
            stop: Some(tx),
            task,
        }
    }

    fn store(&self) -> &Store {
        self.store.as_ref().unwrap()
    }

    async fn stop(mut self) {
        // Drop our test clone of the store before waiting on Manager::serve,
        // so Store::shutdown verifies zero leaked handles (including in renames::follow).
        drop(self.store.take());
        if let Some(tx) = self.stop.take() {
            let _ = tx.send(());
        }
        self.task
            .await
            .expect("manager shut down cleanly without StillOpen");
    }
}

async fn until(what: &str, limit: Duration, mut pred: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + limit;
    while tokio::time::Instant::now() < deadline {
        if pred() {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("timed out waiting for: {what}");
}

async fn register_ready_node(addr: &str, tls: &ClientTlsConfig, name: &str, role: &str) {
    let ch = connect(addr, tls).await;
    let mut d = DispatcherClient::new(ch);
    let status = serde_json::to_vec(&json!({
        "state": "ready",
        "address": "127.0.0.1",
        "hostname": name,
        "protocol": { "speaks": 11, "oldest": 1 }
    }))
    .unwrap();
    d.register(RegisterRequest {
        node: name.into(),
        role: role.into(),
        status_json: status,
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn rename_worker_follower_and_leader_in_place() {
    let ca = Ca::generate().unwrap();
    let admin_tls = issue_client(&ca, "admin", Role::Admin);

    // 1. Start two managers: freebsd (leader) and intelbsd (follower).
    let mut m1 = RunningManager::start_initial(&ca, "freebsd").await;
    let mut c1 = ClusterClient::new(connect(&m1.addr, &admin_tls).await);
    c1.init(InitRequest {}).await.unwrap();
    until("m1 leads", Duration::from_secs(10), || {
        m1.store().raft.metrics().borrow().current_leader
            == Some(m1.store().raft.metrics().borrow().id)
    })
    .await;

    let token = c1
        .join_token(JoinTokenRequest {
            role: "manager".into(),
            rotate: false,
        })
        .await
        .unwrap()
        .into_inner()
        .token;
    let mut m2 = RunningManager::join(&m1.addr, &token, "intelbsd").await;
    until("m2 votes", Duration::from_secs(20), || {
        let m = m1.store().raft.metrics().borrow().clone();
        m.membership_config.membership().voter_ids().count() == 2
    })
    .await;
    // Wait until `managers` table records both names.
    until("managers table knows both", Duration::from_secs(20), || {
        let key = ObjectKey::new(Kind::Config, legion_manager::SYSTEM_NAMESPACE, "managers");
        m1.store()
            .get(&key)
            .ok()
            .flatten()
            .and_then(|o| o.spec["text"].as_str().map(str::to_owned))
            .is_some_and(|t| t.contains("\"freebsd\"") && t.contains("\"intelbsd\""))
    })
    .await;

    // 2. Register freebsd, intelbsd, and worker weft.
    let m1_tls = issue_client(&ca, "freebsd", Role::Manager);
    let m2_tls = issue_client(&ca, "intelbsd", Role::Manager);
    let worker_tls = issue_client(&ca, "weft", Role::Worker);
    register_ready_node(&m1.addr, &m1_tls, "freebsd", "manager").await;
    register_ready_node(&m1.addr, &m2_tls, "intelbsd", "manager").await;
    register_ready_node(&m1.addr, &worker_tls, "weft", "worker").await;

    // Add label to Node/freebsd so we verify labels survive rename.
    let mut obj_client = ObjectsClient::new(connect(&m1.addr, &admin_tls).await);
    obj_client
        .apply(ApplyRequest {
            object: Some(Object {
                kind: "Namespace".into(),
                namespace: String::new(),
                name: "jax".into(),
                labels: HashMap::new(),
                spec_json: b"{}".to_vec(),
                ..Default::default()
            }),
            ..Default::default()
        })
        .await
        .unwrap();

    // Seed Node/freebsd label, Volume (primary on freebsd, replica on intelbsd),
    // Service (node.name == freebsd, claim replica on intelbsd, lastTasks), and Tasks.
    let mut node_freebsd = m1
        .store()
        .get(&ObjectKey::new(Kind::Node, "", "freebsd"))
        .unwrap()
        .unwrap();
    node_freebsd
        .metadata
        .labels
        .insert("legion.lead".into(), "true".into());
    m1.store()
        .raft
        .client_write(Command::Put {
            object: node_freebsd,
            precondition: Precondition::None,
        })
        .await
        .unwrap();

    let mut vol = ApiObject::new(
        Kind::Volume,
        "jax",
        "jax-data",
        json!({
            "node": "freebsd",
            "replica": { "node": "intelbsd", "everySeconds": 60 }
        }),
    );
    vol.status = json!({
        "node": "freebsd",
        "replica": { "node": "intelbsd", "from": "freebsd" }
    });
    m1.store()
        .raft
        .client_write(Command::Put {
            object: vol,
            precondition: Precondition::None,
        })
        .await
        .unwrap();

    let mut svc = ApiObject::new(
        Kind::Service,
        "jax",
        "jax-api",
        json!({
            "placement": { "constraints": ["node.name == freebsd"] },
            "pod": {
                "containers": [{ "name": "app", "image": "app:1" }],
                "volumes": [{ "name": "d", "claim": { "replica": { "node": "intelbsd" } } }]
            }
        }),
    );
    svc.status = json!({
        "lastTasks": { "freebsd": 2, "intelbsd": 1, "weft": 3 }
    });
    m1.store()
        .raft
        .client_write(Command::Put {
            object: svc,
            precondition: Precondition::None,
        })
        .await
        .unwrap();

    for (task_name, node_name) in [
        ("jax-api-1", "freebsd"),
        ("jax-pg-1", "intelbsd"),
        ("jax-worker-1", "weft"),
    ] {
        let task = ApiObject::new(
            Kind::Task,
            "jax",
            task_name,
            json!({
                "node": node_name,
                "service": "jax-api",
                "desiredState": "running",
                "pod": {
                    "containers": [{ "name": "app", "image": "app:1" }],
                    "volumes": [{ "name": "d", "claim": { "replica": { "node": "intelbsd" } } }]
                }
            }),
        );
        m1.store()
            .raft
            .client_write(Command::Put {
                object: task,
                precondition: Precondition::None,
            })
            .await
            .unwrap();
    }

    // 3. Validation checks.
    let err = c1
        .rename_node(RenameNodeRequest {
            node: "weft".into(),
            new_name: "INVALID_NAME".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);

    let err = c1
        .rename_node(RenameNodeRequest {
            node: "weft".into(),
            new_name: "freebsd".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::AlreadyExists);

    let err = c1
        .rename_node(RenameNodeRequest {
            node: "ghost".into(),
            new_name: "newghost".into(),
        })
        .await
        .unwrap_err();
    assert_eq!(err.code(), Code::NotFound);

    // 4. Rename worker: weft -> i5bsd.
    c1.rename_node(RenameNodeRequest {
        node: "weft".into(),
        new_name: "i5bsd".into(),
    })
    .await
    .unwrap();

    let mut wd = DispatcherClient::new(connect(&m1.addr, &worker_tls).await);
    let hb = wd
        .heartbeat(HeartbeatRequest {
            node: "weft".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(hb.rename_to, "i5bsd");

    let (new_key, csr_pem) = legion_pki::request().unwrap();
    let renamed_worker = wd
        .rename_worker(RenameWorkerRequest { csr_pem })
        .await
        .unwrap()
        .into_inner();
    assert_eq!(renamed_worker.new_name, "i5bsd");

    // Old worker certificate is now revoked.
    let revoked_err = wd
        .heartbeat(HeartbeatRequest {
            node: "weft".into(),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert_eq!(revoked_err.code(), Code::PermissionDenied);

    // New worker certificate works cleanly.
    let i5_tls = tls_client(&renamed_worker.ca_pem, &renamed_worker.cert_pem, &new_key);
    let mut i5_disp = DispatcherClient::new(connect(&m1.addr, &i5_tls).await);
    let hb_new = i5_disp
        .heartbeat(HeartbeatRequest {
            node: "i5bsd".into(),
            ..Default::default()
        })
        .await
        .unwrap()
        .into_inner();
    assert!(hb_new.rename_to.is_empty());

    assert!(
        m1.store()
            .get(&ObjectKey::new(Kind::Node, "", "weft"))
            .unwrap()
            .is_none()
    );
    assert!(
        m1.store()
            .get(&ObjectKey::new(Kind::Node, "", "i5bsd"))
            .unwrap()
            .is_some()
    );
    let wt = m1
        .store()
        .get(&ObjectKey::new(Kind::Task, "jax", "jax-worker-1"))
        .unwrap()
        .unwrap();
    assert_eq!(wt.spec["node"], "i5bsd");

    // 5. Rename follower manager: intelbsd -> i7bsd.
    c1.rename_node(RenameNodeRequest {
        node: "intelbsd".into(),
        new_name: "i7bsd".into(),
    })
    .await
    .unwrap();

    // Manager's rename follower asks daemon to stop local agent first.
    tokio::time::timeout(
        Duration::from_secs(15),
        m2.rename_ready.wait_for(|v| v.as_deref() == Some("i7bsd")),
    )
    .await
    .expect("m2 signals rename_ready")
    .unwrap();
    m2.rename_ack.agent_stopped();

    let m2_renamed = tokio::time::timeout(
        Duration::from_secs(15),
        m2.renamed.wait_for(Option::is_some),
    )
    .await
    .expect("m2 completes rename")
    .unwrap()
    .clone()
    .unwrap();
    assert_eq!(m2_renamed.old_name, "intelbsd");
    assert_eq!(m2_renamed.new_name, "i7bsd");

    // Restart m2 under its new cert (simulating daemon re-exec) so it can take leadership.
    let m2_dir = m2.dir;
    m2.dir = tempfile::tempdir().unwrap(); // swap out before stop so m2_dir persists
    let m2_addr = m2.addr.clone();
    m2.stop().await;
    let m2_listener = TcpListener::bind(&m2_addr).await.unwrap();
    let m2_new_tls = Tls {
        ca_pem: m2_renamed.ca_pem.clone(),
        cert_pem: m2_renamed.cert_pem.clone(),
        key_pem: m2_renamed.key_pem.clone(),
        ca_key_pem: Some(ca.key_pem().into()),
    };
    let m2 = RunningManager::spawn(m2_dir, m2_listener, m2_addr, m2_new_tls).await;
    until("i7bsd catches up", Duration::from_secs(15), || {
        m2.store().raft.metrics().borrow().current_leader.is_some()
    })
    .await;

    // 6. Rename leader manager: freebsd -> ryzenbsd (must hand leadership over to i7bsd first).
    c1.rename_node(RenameNodeRequest {
        node: "freebsd".into(),
        new_name: "ryzenbsd".into(),
    })
    .await
    .unwrap();

    tokio::time::timeout(
        Duration::from_secs(20),
        m1.rename_ready
            .wait_for(|v| v.as_deref() == Some("ryzenbsd")),
    )
    .await
    .expect("m1 signals rename_ready")
    .unwrap();
    m1.rename_ack.agent_stopped();

    let m1_renamed = tokio::time::timeout(
        Duration::from_secs(20),
        m1.renamed.wait_for(Option::is_some),
    )
    .await
    .expect("m1 completes rename")
    .unwrap()
    .clone()
    .unwrap();
    assert_eq!(m1_renamed.old_name, "freebsd");
    assert_eq!(m1_renamed.new_name, "ryzenbsd");

    // Verify leadership moved to i7bsd and every store object was cleanly rewritten.
    let m2_id = m2.store().raft.metrics().borrow().id;
    assert_eq!(
        m2.store().raft.metrics().borrow().current_leader,
        Some(m2_id)
    );

    let node_ryzen = m2
        .store()
        .get(&ObjectKey::new(Kind::Node, "", "ryzenbsd"))
        .unwrap()
        .expect("Node/ryzenbsd exists");
    assert_eq!(
        node_ryzen
            .metadata
            .labels
            .get("legion.lead")
            .map(String::as_str),
        Some("true")
    );
    assert_eq!(node_ryzen.spec["availability"], "active");
    assert!(
        m2.store()
            .get(&ObjectKey::new(Kind::Node, "", "freebsd"))
            .unwrap()
            .is_none()
    );
    assert!(
        m2.store()
            .get(&ObjectKey::new(Kind::Node, "", "intelbsd"))
            .unwrap()
            .is_none()
    );

    let vol = m2
        .store()
        .get(&ObjectKey::new(Kind::Volume, "jax", "jax-data"))
        .unwrap()
        .unwrap();
    assert_eq!(vol.spec["node"], "ryzenbsd");
    assert_eq!(vol.spec["replica"]["node"], "i7bsd");
    assert_eq!(vol.status["node"], "ryzenbsd");
    assert_eq!(vol.status["replica"]["node"], "i7bsd");
    assert_eq!(vol.status["replica"]["from"], "ryzenbsd");

    let svc = m2
        .store()
        .get(&ObjectKey::new(Kind::Service, "jax", "jax-api"))
        .unwrap()
        .unwrap();
    assert_eq!(
        svc.spec["placement"]["constraints"],
        json!(["node.name == ryzenbsd"])
    );
    assert_eq!(
        svc.spec["pod"]["volumes"][0]["claim"]["replica"]["node"],
        "i7bsd"
    );
    assert_eq!(
        svc.status["lastTasks"],
        json!({ "ryzenbsd": 2, "i7bsd": 1, "i5bsd": 3 })
    );

    let t1 = m2
        .store()
        .get(&ObjectKey::new(Kind::Task, "jax", "jax-api-1"))
        .unwrap()
        .unwrap();
    assert_eq!(t1.spec["node"], "ryzenbsd");
    assert_eq!(
        t1.spec["pod"]["volumes"][0]["claim"]["replica"]["node"],
        "i7bsd"
    );

    let t2 = m2
        .store()
        .get(&ObjectKey::new(Kind::Task, "jax", "jax-pg-1"))
        .unwrap()
        .unwrap();
    assert_eq!(t2.spec["node"], "i7bsd");

    let subnets = m2
        .store()
        .get(&ObjectKey::new(
            Kind::Config,
            legion_manager::SYSTEM_NAMESPACE,
            "node-subnets",
        ))
        .unwrap()
        .unwrap();
    assert!(subnets.spec.get("ryzenbsd").is_some());
    assert!(subnets.spec.get("i7bsd").is_some());
    assert!(subnets.spec.get("i5bsd").is_some());
    assert!(subnets.spec.get("freebsd").is_none());
    assert!(subnets.spec.get("intelbsd").is_none());
    assert!(subnets.spec.get("weft").is_none());

    let managers = m2
        .store()
        .get(&ObjectKey::new(
            Kind::Config,
            legion_manager::SYSTEM_NAMESPACE,
            "managers",
        ))
        .unwrap()
        .unwrap();
    let managers_text = managers.spec["text"].as_str().unwrap();
    assert!(managers_text.contains("\"ryzenbsd\""));
    assert!(managers_text.contains("\"i7bsd\""));
    assert!(!managers_text.contains("\"freebsd\""));
    assert!(!managers_text.contains("\"intelbsd\""));

    m1.stop().await;
    m2.stop().await;
}

#[tokio::test]
async fn sole_leader_renames_itself_cleanly() {
    let ca = Ca::generate().unwrap();
    let admin_tls = issue_client(&ca, "admin", Role::Admin);
    let mut m1 = RunningManager::start_initial(&ca, "solo").await;
    let mut c1 = ClusterClient::new(connect(&m1.addr, &admin_tls).await);
    c1.init(InitRequest {}).await.unwrap();
    until("solo leads", Duration::from_secs(10), || {
        m1.store().raft.metrics().borrow().current_leader
            == Some(m1.store().raft.metrics().borrow().id)
    })
    .await;

    let m1_tls = issue_client(&ca, "solo", Role::Manager);
    register_ready_node(&m1.addr, &m1_tls, "solo", "manager").await;

    c1.rename_node(RenameNodeRequest {
        node: "solo".into(),
        new_name: "solo-new".into(),
    })
    .await
    .unwrap();

    tokio::time::timeout(
        Duration::from_secs(15),
        m1.rename_ready
            .wait_for(|v| v.as_deref() == Some("solo-new")),
    )
    .await
    .expect("solo signals rename_ready")
    .unwrap();
    m1.rename_ack.agent_stopped();

    let renamed = tokio::time::timeout(
        Duration::from_secs(15),
        m1.renamed.wait_for(Option::is_some),
    )
    .await
    .expect("solo completes rename")
    .unwrap()
    .clone()
    .unwrap();
    assert_eq!(renamed.old_name, "solo");
    assert_eq!(renamed.new_name, "solo-new");
    assert!(
        m1.store()
            .get(&ObjectKey::new(Kind::Node, "", "solo-new"))
            .unwrap()
            .is_some()
    );
    assert!(
        m1.store()
            .get(&ObjectKey::new(Kind::Node, "", "solo"))
            .unwrap()
            .is_none()
    );
    m1.stop().await;
}
