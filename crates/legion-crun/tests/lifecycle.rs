use std::collections::BTreeMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use legion_crun::{ANNOTATION_PARENT, ANNOTATION_VNET, Config, CrunRuntime, state};
use legion_image::Store;
use legion_runtime::{ContainerSpec, Output, ResourceLimits, Runtime};
use legion_sys::{FakeSys, Sys};

fn write_fake_crun(dir: &Path) -> PathBuf {
    let path = dir.join("fake-crun");
    // A minimal OCI runtime stub that handles:
    // - `--root <r> run --bundle <b> --pid-file <p> <id>`: writes PID, emits
    //   stdout/stderr, sleeps until killed (if `STAY_ALIVE` marker exists) or exits 0.
    // - `--root <r> kill <id> <sig>`: sends signal to recorded pid.
    // - `--root <r> pause|resume|delete`: records state and exits 0.
    // - `--root <r> exec --process <p> <id>`: echoes stdin and reports process.json presence.
    std::fs::write(
        &path,
        r#"#!/bin/sh
set -eu
root=""
if [ "${1:-}" = "--root" ]; then
    root="$2"
    shift 2
fi
mkdir -p "$root"
cmd="$1"
shift
case "$cmd" in
  run)
    bundle=""
    pidfile=""
    while [ $# -gt 1 ]; do
      case "$1" in
        --bundle) bundle="$2"; shift 2 ;;
        --pid-file) pidfile="$2"; shift 2 ;;
        *) shift ;;
      esac
    done
    id="$1"
    if [ -f "$root/FAIL_START" ]; then
      echo "simulated runtime failure" >&2
      exit 1
    fi
    echo $$ > "$pidfile"
    echo $$ > "$root/$id.pid"
    cp "$bundle/config.json" "$root/$id.config.json"
    echo "container-stdout-$id"
    echo "container-stderr-$id" >&2
    if [ -f "$root/STAY_ALIVE" ]; then
      trap 'exit 143' TERM
      while true; do sleep 0.1; done
    fi
    exit 0
    ;;
  kill)
    id="$1"
    sig="$2"
    if [ -f "$root/$id.pid" ]; then
      pid=$(cat "$root/$id.pid")
      kill "-$sig" "$pid" 2>/dev/null || true
    fi
    exit 0
    ;;
  pause)
    id="$1"
    : > "$root/$id.paused"
    exit 0
    ;;
  resume)
    id="$1"
    rm -f "$root/$id.paused"
    exit 0
    ;;
  delete)
    if [ "${1:-}" = "--force" ]; then shift; fi
    id="$1"
    rm -f "$root/$id.pid" "$root/$id.paused"
    exit 0
    ;;
  exec)
    proc=""
    while [ $# -gt 1 ]; do
      case "$1" in
        --process) proc="$2"; shift 2 ;;
        --console-socket) shift 2 ;;
        *) shift ;;
      esac
    done
    id="$1"
    if [ ! -t 0 ]; then
      cat
    fi
    if [ -f "$proc" ]; then
      echo "exec-ok:$id"
    fi
    exit 0
    ;;
  *)
    echo "unknown subcommand $cmd" >&2
    exit 2
    ;;
esac
"#,
    )
    .unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    path
}

fn runtime(t: &Path, sys: Arc<FakeSys>) -> (CrunRuntime, PathBuf) {
    let fake_crun = write_fake_crun(t);
    let images = Store::open_directory(
        sys.clone(),
        &t.join("images"),
        legion_image::Client::new().unwrap(),
    )
    .unwrap();
    let shim_bin = PathBuf::from(env!("CARGO_BIN_EXE_legion-crun-shim"));
    let rt = CrunRuntime::new(
        sys,
        Arc::new(images),
        Config {
            state_dir: t.join("state"),
            dataset: None,
            shim: vec![shim_bin.into()],
            oci_runtime: fake_crun,
            prune_images: false,
        },
    )
    .unwrap();
    (rt, t.join("state/crun"))
}

fn seed_member(t: &Path, id: &str, name: &str, parent: Option<&str>, fake_crun: &Path) {
    let cdir = t.join("state").join(id);
    let root = cdir.join("root");
    std::fs::create_dir_all(&root).unwrap();
    let rec = state::Record {
        id: id.into(),
        name: name.into(),
        image: "alpine:latest".into(),
        created: state::now(),
        labels: BTreeMap::from([("app".into(), "demo".into())]),
        annotations: BTreeMap::new(),
        parent: parent.map(Into::into),
        standalone: parent.is_none(),
        netns: parent.map(Into::into),
        cgroup: Some(legion_crun::cgroup_path(parent, id)),
        root,
        dataset: None,
        argv: vec!["/bin/sh".into(), "-c".into(), "echo hi".into()],
        env: vec!["FOO=bar".into()],
        user: String::new(),
        work_dir: "/".into(),
        hostname: name.into(),
        mounts: vec![],
        params: vec![],
        stop_signal: libc::SIGTERM,
        stop_timeout: 5,
        limits: state::Limits::from(&ResourceLimits {
            memory_bytes: Some(128 << 20),
            cpu_quota_us: Some(50_000),
            cpu_period_us: None,
            pids_max: Some(32),
            openfiles: Some(1024),
            cpuset_cpus: None,
        }),
        oci_runtime: fake_crun.to_path_buf(),
        crun_root: t.join("state/crun"),
    };
    state::write(&cdir, state::RECORD, &rec).unwrap();
}

#[tokio::test]
async fn pod_and_member_full_lifecycle_with_shim_logs_exec_pause_stop_and_events() {
    let t = tempfile::tempdir().unwrap();
    let sys = Arc::new(FakeSys::new());
    let (rt, crun_root) = runtime(t.path(), sys.clone());

    // 1. Create and start a pod sandbox (named Linux netns, no image needed).
    let pod_id = rt
        .create(&ContainerSpec {
            name: "demo-pod".into(),
            image: String::new(),
            annotations: BTreeMap::from([(ANNOTATION_VNET.into(), "new".into())]),
            ..Default::default()
        })
        .await
        .unwrap();
    rt.start(&pod_id).await.unwrap();
    assert!(sys.netns_list().unwrap().contains(&pod_id));
    let pod_info = rt.inspect(&pod_id).await.unwrap();
    assert!(pod_info.state.running);
    assert_eq!(pod_info.state.status, "running");

    // 2. Subscribe to container events and start a long-running member in the pod.
    let mut events = rt.events(&[("app", "demo")]).await.unwrap();
    std::fs::write(crun_root.join("STAY_ALIVE"), b"").unwrap();
    let fake_crun = t.path().join("fake-crun");
    seed_member(t.path(), "m1", "demo-app", Some(&pod_id), &fake_crun);

    rt.start("m1").await.unwrap();
    let info = rt.inspect("m1").await.unwrap();
    assert!(info.state.running);
    assert!(info.state.pid > 0);
    assert_eq!(
        info.state.cgroup.as_deref(),
        Some(format!("legion/{pod_id}/m1").as_str())
    );

    // Verify generated OCI config.json joined the pod's network namespace.
    let spec: serde_json::Value =
        serde_json::from_slice(&std::fs::read(crun_root.join("m1.config.json")).unwrap()).unwrap();
    assert!(
        spec["linux"]["namespaces"]
            .as_array()
            .unwrap()
            .iter()
            .any(|ns| ns["type"] == "network" && ns["path"] == format!("/run/netns/{pod_id}"))
    );

    // 3. Exec & exec_input.
    let out = rt
        .exec_input("m1", &["cat".into()], b"hello-in\n")
        .await
        .unwrap();
    assert_eq!(out.exit_code, 0);
    let stdout = String::from_utf8_lossy(&out.stdout);
    assert!(stdout.contains("hello-in\n"), "stdout={stdout:?}");
    assert!(stdout.contains("exec-ok:m1"), "stdout={stdout:?}");

    // 4. Pause & resume.
    rt.pause("m1").await.unwrap();
    assert!(crun_root.join("m1.paused").exists());
    rt.resume("m1").await.unwrap();
    assert!(!crun_root.join("m1.paused").exists());

    // 5. Stop container and observe exit + died event + captured logs.
    rt.stop("m1", Duration::from_secs(5)).await.unwrap();
    let code = rt.wait("m1").await.unwrap();
    assert_eq!(code, 143);

    let ev = tokio::time::timeout(Duration::from_secs(3), events.next())
        .await
        .expect("died event within 3s")
        .expect("stream item")
        .unwrap();
    assert_eq!(ev.action, "died");
    assert_eq!(ev.actor.id, "m1");
    assert_eq!(ev.exit_code(), Some(143));

    let chunks: Vec<_> = rt
        .logs("m1", false, None)
        .await
        .unwrap()
        .collect::<Vec<_>>()
        .await;
    let out_log: String = chunks
        .iter()
        .filter_map(|r| r.as_ref().ok())
        .filter(|c| c.stream == Output::Stdout)
        .map(|c| String::from_utf8_lossy(&c.data).into_owned())
        .collect();
    let err_log: String = chunks
        .iter()
        .filter_map(|r| r.as_ref().ok())
        .filter(|c| c.stream == Output::Stderr)
        .map(|c| String::from_utf8_lossy(&c.data).into_owned())
        .collect();
    assert!(out_log.contains("container-stdout-m1"), "out={out_log:?}");
    assert!(err_log.contains("container-stderr-m1"), "err={err_log:?}");

    // 6. Remove member and pod.
    rt.remove("m1").await.unwrap();
    rt.remove(&pod_id).await.unwrap();
    assert!(!sys.netns_list().unwrap().contains(&pod_id));
    assert!(rt.inspect("m1").await.unwrap_err().is_not_found());
}

#[tokio::test]
async fn short_lived_container_records_logs_and_zero_exit() {
    let t = tempfile::tempdir().unwrap();
    let sys = Arc::new(FakeSys::new());
    let (rt, _crun_root) = runtime(t.path(), sys);
    let fake_crun = t.path().join("fake-crun");
    seed_member(t.path(), "short1", "short-app", None, &fake_crun);

    rt.start("short1").await.unwrap();
    let code = rt.wait("short1").await.unwrap();
    assert_eq!(code, 0);
    let info = rt.inspect("short1").await.unwrap();
    assert_eq!(info.state.status, "exited");
    assert_eq!(info.state.exit_code, 0);
}

#[tokio::test]
async fn startup_failure_reports_error_and_records_exit_127() {
    let t = tempfile::tempdir().unwrap();
    let sys = Arc::new(FakeSys::new());
    let (rt, crun_root) = runtime(t.path(), sys);
    std::fs::write(crun_root.join("FAIL_START"), b"").unwrap();
    let fake_crun = t.path().join("fake-crun");
    seed_member(t.path(), "bad1", "bad-app", None, &fake_crun);

    let err = rt.start("bad1").await.unwrap_err();
    assert!(
        err.to_string().contains("simulated runtime failure"),
        "err={err}"
    );
    let info = rt.inspect("bad1").await.unwrap();
    assert_eq!(info.state.status, "exited");
    assert_eq!(info.state.exit_code, 127);

    // Creating a member referencing a nonexistent pod fails with NotFound.
    let err = rt
        .create(&ContainerSpec {
            name: "orphan".into(),
            image: "alpine:latest".into(),
            annotations: BTreeMap::from([(ANNOTATION_PARENT.into(), "no-such-pod".into())]),
            ..Default::default()
        })
        .await
        .unwrap_err();
    assert!(err.is_not_found(), "err={err}");
}
