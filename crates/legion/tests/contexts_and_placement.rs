//! Multi-cluster CLI contexts (`legion context`, DESIGN.md §6.16) and
//! `placement.maxReplicasPerNode` (TODO.MD item 19):
//!
//! - Offline CLI test (`cli_context_lifecycle_and_permissions`):
//!   exercises `legion context add|list|current|use|rm|unset` with
//!   `LEGION_CONTEXTS_FILE`, checks `0600` permissions on Unix, validates
//!   `--context` override error handling, and verifies clean unset/removal.
//! - Live FreeBSD qualification test (`contexts_and_max_replicas_per_node_work_live`):
//!   1. Starts a single-node Legion daemon (`Lab::local`), initializes the
//!      cluster, and creates namespace `ctxtest`.
//!   2. Configures a temporary `LEGION_CONTEXTS_FILE` with two contexts:
//!      `primary` (pointing to the live lab daemon with `-n ctxtest` and
//!      `--use`) and `bogus` (pointing to an unreachable loopback port).
//!   3. Verifies `legion context current` prints `primary`, and that
//!      `legion status` and `legion list service` succeed with NO `--server`,
//!      `--identity`, or `-n` flags.
//!   4. Verifies `--context bogus` overrides `current` and fails,
//!      `legion context use bogus` makes `legion status` fail, and
//!      `legion context use primary` restores access.
//!   5. Applies Service `capped` (`replicas: 2`,
//!      `placement.maxReplicasPerNode: 1`) via the active context; verifies
//!      1 task reaches `running` while the 2nd remains `pending` with a
//!      message citing `maxReplicasPerNode`.
//!   6. Raises `maxReplicasPerNode` to `2` via `legion apply` using the active
//!      context (no `--server`, `--identity`, or `-n`); verifies both tasks
//!      reach `running` (`status.ready == 2`).
//!   7. Deletes namespace `ctxtest` with `--with-contents --yes` and verifies
//!      zero leftover tasks.

mod common;

use std::path::Path;
use std::process::{Command, Output, Stdio};

use common::{LEGION, Lab, wait};
use serde_json::Value;

const IMAGE: &str = "docker.io/library/alpine:3.21";
const NS: &str = "ctxtest";

fn run_ctx(contexts_file: &Path, args: &[&str]) -> Output {
    Command::new(LEGION)
        .args(args)
        .env("LEGION_CONTEXTS_FILE", contexts_file)
        .env_remove("LEGION_CONTEXT")
        .env_remove("LEGION_SERVER")
        .env_remove("LEGION_IDENTITY")
        .stdin(Stdio::null())
        .output()
        .expect("spawn legion")
}

fn ok_ctx(contexts_file: &Path, args: &[&str]) -> String {
    let out = run_ctx(contexts_file, args);
    assert!(
        out.status.success(),
        "legion {args:?} failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

#[test]
fn cli_context_lifecycle_and_permissions() {
    let dir = tempfile::tempdir().expect("tempdir");
    let contexts_file = dir.path().join("nested").join("contexts.yaml");

    // Empty store: current exits non-zero, list reports empty message.
    let current = run_ctx(&contexts_file, &["context", "current"]);
    assert!(
        !current.status.success(),
        "expected error when no context is active"
    );
    assert!(
        String::from_utf8_lossy(&current.stderr).contains("no active context set"),
        "unexpected current stderr: {}",
        String::from_utf8_lossy(&current.stderr)
    );
    let list = ok_ctx(&contexts_file, &["ctx", "list"]);
    assert!(
        list.contains("No contexts configured"),
        "unexpected list: {list}"
    );

    // Add two contexts, making `prod` current.
    ok_ctx(
        &contexts_file,
        &[
            "context",
            "add",
            "prod",
            "--server",
            "prod.example:7470",
            "--identity",
            "/etc/legion/prod.pem",
            "--namespace",
            "apps",
            "--use",
        ],
    );
    ok_ctx(
        &contexts_file,
        &[
            "context",
            "add",
            "staging",
            "--server",
            "staging.example:7470",
            "--identity",
            "/etc/legion/staging.pem",
        ],
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&contexts_file)
            .expect("stat contexts.yaml")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "contexts.yaml must be mode 0600");
    }

    assert_eq!(
        ok_ctx(&contexts_file, &["context", "current"]).trim(),
        "prod"
    );

    let listed = ok_ctx(&contexts_file, &["context", "list"]);
    assert!(
        listed
            .lines()
            .any(|l| l.starts_with('*') && l.contains("prod") && l.contains("prod.example:7470")),
        "expected prod as active context in list:\n{listed}"
    );
    assert!(
        listed.contains("staging") && listed.contains("staging.example:7470"),
        "expected staging in list:\n{listed}"
    );

    // Switch active context via `ctx use`.
    ok_ctx(&contexts_file, &["ctx", "use", "staging"]);
    assert_eq!(
        ok_ctx(&contexts_file, &["ctx", "current"]).trim(),
        "staging"
    );

    // Unknown `--context` fails cleanly before making any network call.
    let bad = run_ctx(&contexts_file, &["--context", "missing", "status"]);
    assert!(!bad.status.success());
    let stderr = String::from_utf8_lossy(&bad.stderr);
    assert!(
        stderr.contains("context 'missing' not found"),
        "expected unknown context error, got: {stderr}"
    );

    // Unset clears active context without removing entries.
    ok_ctx(&contexts_file, &["context", "unset"]);
    let after_unset = run_ctx(&contexts_file, &["context", "current"]);
    assert!(
        !after_unset.status.success()
            && String::from_utf8_lossy(&after_unset.stderr).contains("no active context set"),
        "expected no active context after unset"
    );

    // Remove both contexts.
    ok_ctx(&contexts_file, &["context", "rm", "prod"]);
    ok_ctx(&contexts_file, &["context", "rm", "staging"]);
    assert!(
        ok_ctx(&contexts_file, &["context", "list"]).contains("No contexts configured"),
        "expected empty context list after removals"
    );
}

#[test]
#[ignore = "needs root, ZFS and nftables on Linux; see the module docs"]
fn contexts_and_max_replicas_per_node_work_live() {
    let mut lab = Lab::local();
    let step = |what: &str| eprintln!("--- {what}");

    step("start single-node daemon and initialise");
    lab.start_host(&[]);
    lab.ok(&["init"]);

    let ns_manifest = lab.dir.join("ns.yaml");
    std::fs::write(
        &ns_manifest,
        format!("apiVersion: legion/v1\nkind: Namespace\nmetadata:\n  name: {NS}\n"),
    )
    .unwrap();
    lab.ok(&["apply", "-f", ns_manifest.to_str().unwrap()]);

    step("configure CLI contexts (primary + bogus) in a temporary contexts.yaml");
    let contexts_file = lab.dir.join("contexts.yaml");
    let server = lab.server();
    let admin = lab.admin();
    let admin_str = admin.to_str().expect("admin pem path");

    ok_ctx(
        &contexts_file,
        &[
            "context",
            "add",
            "primary",
            "--server",
            &server,
            "--identity",
            admin_str,
            "--namespace",
            NS,
            "--use",
        ],
    );
    ok_ctx(
        &contexts_file,
        &[
            "context",
            "add",
            "bogus",
            "--server",
            "127.0.0.1:1",
            "--identity",
            admin_str,
        ],
    );

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = std::fs::metadata(&contexts_file)
            .expect("stat contexts.yaml")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(mode, 0o600, "contexts.yaml must be mode 0600");
    }

    assert_eq!(
        ok_ctx(&contexts_file, &["context", "current"]).trim(),
        "primary"
    );

    step("verify context supplies server, identity, and default namespace without flags");
    let status_out = ok_ctx(&contexts_file, &["status"]);
    assert!(
        status_out.contains("Leader"),
        "expected Leader in status via context:\n{status_out}"
    );
    let nodes_out = ok_ctx(&contexts_file, &["list", "node"]);
    assert!(
        nodes_out.contains("n1"),
        "expected node n1 in list node via context:\n{nodes_out}"
    );
    let _ = ok_ctx(&contexts_file, &["list", "service"]);

    step("verify --context override and context switching");
    let override_out = run_ctx(&contexts_file, &["--context", "bogus", "status"]);
    assert!(
        !override_out.status.success(),
        "--context bogus should fail to connect"
    );

    ok_ctx(&contexts_file, &["context", "use", "bogus"]);
    let switched_out = run_ctx(&contexts_file, &["status"]);
    assert!(
        !switched_out.status.success(),
        "status with active context bogus should fail"
    );

    ok_ctx(&contexts_file, &["context", "use", "primary"]);
    ok_ctx(&contexts_file, &["status"]);

    step("apply 2-replica Service with maxReplicasPerNode: 1 via active context");
    let svc_cap1 = lab.dir.join("capped-1.yaml");
    std::fs::write(
        &svc_cap1,
        format!(
            r#"apiVersion: legion/v1
kind: Service
metadata:
  name: capped
  namespace: {NS}
spec:
  replicas: 2
  placement:
    maxReplicasPerNode: 1
  pod:
    containers:
      - name: app
        image: {IMAGE}
        command: ["/bin/sh", "-c", "while true; do sleep 5; done"]
"#
        ),
    )
    .unwrap();
    ok_ctx(&contexts_file, &["apply", "-f", svc_cap1.to_str().unwrap()]);

    wait(
        "1 running replica and 1 pending task blocked by maxReplicasPerNode",
        120,
        || {
            let raw = ok_ctx(&contexts_file, &["list", "task", "-o", "json"]);
            let tasks: Vec<Value> = serde_json::from_str(&raw).expect("task list json");
            let svc_tasks: Vec<&Value> = tasks
                .iter()
                .filter(|t| t["spec"]["service"].as_str() == Some("capped"))
                .collect();
            let running = svc_tasks
                .iter()
                .filter(|t| t["status"]["state"].as_str() == Some("running"))
                .count();
            let blocked_by_cap = svc_tasks
                .iter()
                .filter(|t| {
                    t["status"]["state"].as_str() == Some("pending")
                        && t["status"]["message"]
                            .as_str()
                            .is_some_and(|m| m.contains("maxReplicasPerNode"))
                })
                .count();
            running == 1 && blocked_by_cap == 1
        },
    );

    step("raise maxReplicasPerNode to 2 via active context and verify both replicas run");
    let svc_cap2 = lab.dir.join("capped-2.yaml");
    std::fs::write(
        &svc_cap2,
        format!(
            r#"apiVersion: legion/v1
kind: Service
metadata:
  name: capped
  namespace: {NS}
spec:
  replicas: 2
  placement:
    maxReplicasPerNode: 2
  pod:
    containers:
      - name: app
        image: {IMAGE}
        command: ["/bin/sh", "-c", "while true; do sleep 5; done"]
"#
        ),
    )
    .unwrap();
    ok_ctx(&contexts_file, &["apply", "-f", svc_cap2.to_str().unwrap()]);

    wait("capped service reaches 2 ready replicas", 120, || {
        // Notice: no -n flag! The default namespace comes from context `primary`.
        let raw = ok_ctx(&contexts_file, &["get", "service", "capped", "-o", "json"]);
        let v: Value = serde_json::from_str(&raw).expect("service json");
        v["status"]["ready"].as_u64() == Some(2)
    });

    step("delete namespace ctxtest and verify zero leftover tasks");
    ok_ctx(
        &contexts_file,
        &["delete", "namespace", NS, "--with-contents", "--yes"],
    );
    wait("no tasks remain in ctxtest", 60, || {
        lab.list("task", NS).is_empty()
    });
}
