//! Built-in cluster OCI registry on a live multi-node FreeBSD 15.1 cluster
//! (DESIGN.md §6.10, TODO.MD item 13):
//!
//! 1. Manager `n1` serves the built-in HTTPS OCI Distribution v2 registry
//!    (`--registry-listen <host>:7490`) and ingress; worker `n2` joins the
//!    cluster and discovers the registry automatically via heartbeat.
//! 2. A `Build` pushes `local://default/app:v1` with NO `pushSecret` (auto-minted
//!    scoped token + cluster CA).
//! 3. A 2-replica `Service` pulls `local://default/app:v1` across BOTH `n1` and
//!    worker `n2` with NO `imagePullSecrets` (automatic cluster CA mTLS), and
//!    serves HTTP traffic through the ingress proxy.
//! 4. A second `Build` pushes `local://default/app:v2` with `rollout.service`
//!    (still no `pushSecret`), rolling the `Service` cleanly onto `v2`.
//! 5. `legion registry delete default/orphan:1` + `legion registry gc --grace 0s`
//!    reclaims the unreferenced manifest and layer blob while `v2` remains
//!    healthy and serving traffic.
//!
//! Ignored by default; run on a FreeBSD cluster lab as root:
//! ```sh
//! sudo LEGION_CLUSTER_LAB=/var/tmp/lregistry \
//!     LEGION_CLUSTER_HOST=10.78.0.1 \
//!     LEGION_CLUSTER_VMS="lab2=lab@10.78.0.2 lab3=lab@10.78.0.3" \
//!     LEGION_CLUSTER_KEY=/home/lab/.ssh/id_ed25519 \
//!     target/debug/deps/registry-<hash> --ignored --nocapture
//! ```

mod common;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::Duration;

use common::{Lab, Role, wait};
use serde_json::Value;

const BASE_IMAGE: &str = "docker.io/library/alpine:3.21";

fn http_get(addr: &str, host: &str) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(addr).map_err(|e| format!("connect {addr}: {e}"))?;
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
    let req = format!("GET / HTTP/1.0\r\nHost: {host}\r\nConnection: close\r\n\r\n");
    stream
        .write_all(req.as_bytes())
        .map_err(|e| format!("write: {e}"))?;
    let mut raw = String::new();
    stream
        .read_to_string(&mut raw)
        .map_err(|e| format!("read: {e}"))?;
    let (head, body) = raw
        .split_once("\r\n\r\n")
        .ok_or_else(|| format!("malformed HTTP response: {raw:?}"))?;
    let status = head
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| format!("bad status line: {head:?}"))?;
    Ok((status, body.trim().to_owned()))
}

fn containerfile(banner: &str) -> String {
    format!(
        "FROM {BASE_IMAGE}\n\
         RUN printf '%s\\n' '{banner}' > /etc/banner && \
         mkdir -p /usr/local/bin && \
         printf '#!/bin/sh\\nread -r m p r\\nwhile read -r l; do [ -z \"$(printf %%s \"$l\" | tr -d \"\\\\r\")\" ] && break; done\\nb=$(cat /etc/banner)\\nprintf \"HTTP/1.0 200 OK\\\\r\\\\nContent-Type: text/plain\\\\r\\\\n\\\\r\\\\n%%s\\\\n\" \"$b\"\\n' > /usr/local/bin/web.sh && \
         chmod 0755 /usr/local/bin/web.sh\n\
         CMD [\"/bin/busybox\", \"nc\", \"-lk\", \"-p\", \"8080\", \"-e\", \"/bin/sh\", \"/usr/local/bin/web.sh\"]\n"
    )
}

#[test]
#[ignore = "needs root, ZFS, nftables and a multi-node Linux cluster lab"]
fn cluster_registry_builds_pulls_rolls_out_and_gcs_without_secrets() {
    let mut lab = Lab::from_env();
    let step = |what: &str| eprintln!("--- {what}");

    let reg_addr = format!("{}:7490", lab.host);
    let reg_dir = lab.dir.join("registry");
    let local_state = lab.dir.join("local");
    let ingress_addr = format!("{}:18082", lab.host);

    step("starting manager n1 with built-in cluster registry and ingress");
    lab.start_host(&[
        "--registry-listen",
        &reg_addr,
        "--registry-dir",
        reg_dir.to_str().unwrap(),
        "--ingress-listen",
        &ingress_addr,
        "--builder-arg",
        "--state-dir",
        "--builder-arg",
        local_state.to_str().unwrap(),
        "--builder-arg",
        "--no-zfs",
    ]);
    lab.ok(&["init"]);

    step("joining worker n2");
    let worker_token = lab.ok(&["join-token", "worker"]).trim().to_owned();
    lab.join(0, &worker_token, Role::Worker);

    lab.wait_or_report("nodes n1 and n2 ready", 120, || {
        let nodes = lab.list("nodes", "");
        let ready: Vec<&str> = nodes
            .iter()
            .filter(|n| n["status"]["state"] == "ready")
            .filter_map(|n| n["metadata"]["name"].as_str())
            .collect();
        ready.contains(&"n1") && ready.contains(&"n2")
    });

    step("labelling n1 as builder");
    lab.ok(&["node", "label", "n1", "legion.builder=true"]);

    step("checking legion registry status");
    wait("built-in registry enabled and published", 60, || {
        let out = lab.ok(&["registry", "status", "--json"]);
        let v: Value = serde_json::from_str(&out).unwrap_or(Value::Null);
        v["enabled"] == Value::Bool(true) && v["address"].as_str() == Some(reg_addr.as_str())
    });

    step("running Build app-v1 -> local://default/app:v1 with NO pushSecret");
    let build_v1 = serde_json::json!({
        "apiVersion": "legion/v1",
        "kind": "Build",
        "metadata": { "name": "app-v1", "namespace": "default" },
        "spec": {
            "source": { "containerfile": containerfile("cluster-registry-v1") },
            "image": "local://default/app:v1"
        }
    });
    let f_v1 = lab.dir.join("build-v1.json");
    std::fs::write(&f_v1, build_v1.to_string()).unwrap();
    lab.ok(&["apply", "-f", f_v1.to_str().unwrap()]);

    wait("Build app-v1 succeeded", 900, || {
        let builds = lab.list("builds", "default");
        let Some(b) = builds.iter().find(|b| b["metadata"]["name"] == "app-v1") else {
            return false;
        };
        let phase = b["status"]["phase"].as_str().unwrap_or("");
        if phase.eq_ignore_ascii_case("failed") {
            panic!("Build app-v1 failed: {}", b["status"]);
        }
        phase.eq_ignore_ascii_case("succeeded")
    });

    step("verifying local://default/app:v1 in legion registry list");
    let list_json: Value = serde_json::from_str(&lab.ok(&["registry", "list", "--json"])).unwrap();
    let repos = list_json.as_array().expect("registry list JSON array");
    let app_repo = repos
        .iter()
        .find(|r| r["name"] == "default/app")
        .expect("default/app repo listed");
    assert!(
        app_repo["tags"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["tag"] == "v1"),
        "tag v1 missing: {app_repo}"
    );

    step("deploying 2-replica Service web across n1 and worker n2 with NO imagePullSecrets");
    let svc_yaml = "apiVersion: legion/v1
kind: Service
metadata: { name: web, namespace: default }
spec:
  replicas: 2
  pod:
    containers:
      - name: web
        image: local://default/app:v1
        ports: [{ name: http, containerPort: 8080 }]
        probes:
          readiness: { http: { port: http, path: / }, period: 2s }
        resources: { limits: { memory: 128Mi, maxproc: 64 } }
  endpoint:
    ports: [{ port: 8080, targetPort: http }]
---
apiVersion: legion/v1
kind: Route
metadata: { name: web, namespace: default }
spec:
  host: registry-app.test
  service: web
  port: 8080
";
    let f_svc = lab.dir.join("service.yaml");
    std::fs::write(&f_svc, svc_yaml).unwrap();
    lab.ok(&["apply", "-f", f_svc.to_str().unwrap()]);

    lab.wait_or_report(
        "Service web running and ready on BOTH n1 and n2",
        300,
        || {
            let tasks = lab.list("tasks", "default");
            let ready_nodes: Vec<&str> = tasks
                .iter()
                .filter(|t| {
                    t["spec"]["service"] == "web"
                        && t["spec"]["desiredState"] == "running"
                        && t["status"]["state"] == "running"
                        && t["status"]["ready"] == Value::Bool(true)
                })
                .filter_map(|t| t["spec"]["node"].as_str())
                .collect();
            ready_nodes.contains(&"n1") && ready_nodes.contains(&"n2")
        },
    );

    step("verifying HTTP serves cluster-registry-v1 through ingress");
    wait("HTTP 200 cluster-registry-v1", 60, || {
        matches!(
            http_get(&ingress_addr, "registry-app.test"),
            Ok((200, body)) if body == "cluster-registry-v1"
        )
    });

    step("running Build app-v2 -> local://default/app:v2 with rollout to Service web");
    let build_v2 = serde_json::json!({
        "apiVersion": "legion/v1",
        "kind": "Build",
        "metadata": { "name": "app-v2", "namespace": "default" },
        "spec": {
            "source": { "containerfile": containerfile("cluster-registry-v2") },
            "image": "local://default/app:v2",
            "rollout": { "service": "web" }
        }
    });
    let f_v2 = lab.dir.join("build-v2.json");
    std::fs::write(&f_v2, build_v2.to_string()).unwrap();
    lab.ok(&["apply", "-f", f_v2.to_str().unwrap()]);

    wait("Build app-v2 succeeded", 900, || {
        let builds = lab.list("builds", "default");
        let Some(b) = builds.iter().find(|b| b["metadata"]["name"] == "app-v2") else {
            return false;
        };
        let phase = b["status"]["phase"].as_str().unwrap_or("");
        if phase.eq_ignore_ascii_case("failed") {
            panic!("Build app-v2 failed: {}", b["status"]);
        }
        phase.eq_ignore_ascii_case("succeeded")
    });

    lab.wait_or_report("Service web rolled out to cluster-registry-v2", 180, || {
        (0..4).all(|_| {
            matches!(
                http_get(&ingress_addr, "registry-app.test"),
                Ok((200, body)) if body == "cluster-registry-v2"
            )
        })
    });

    step("deleting old tag v1 and orphan image, then running GC (--grace 0s)");
    lab.ok(&["registry", "delete", "default/app:v1"]);
    let build_orphan = serde_json::json!({
        "apiVersion": "legion/v1",
        "kind": "Build",
        "metadata": { "name": "app-orphan", "namespace": "default" },
        "spec": {
            "source": { "containerfile": containerfile("cluster-registry-orphan-payload") },
            "image": "local://default/orphan:1"
        }
    });
    let f_orphan = lab.dir.join("build-orphan.json");
    std::fs::write(&f_orphan, build_orphan.to_string()).unwrap();
    lab.ok(&["apply", "-f", f_orphan.to_str().unwrap()]);
    wait("Build app-orphan succeeded", 900, || {
        let builds = lab.list("builds", "default");
        let Some(b) = builds
            .iter()
            .find(|b| b["metadata"]["name"] == "app-orphan")
        else {
            return false;
        };
        let phase = b["status"]["phase"].as_str().unwrap_or("");
        if phase.eq_ignore_ascii_case("failed") {
            panic!("Build app-orphan failed: {}", b["status"]);
        }
        phase.eq_ignore_ascii_case("succeeded")
    });
    lab.ok(&["registry", "delete", "default/orphan:1"]);

    let gc_out = lab.ok(&["registry", "gc", "--grace", "0s", "--json"]);
    let gc: Value = serde_json::from_str(&gc_out).unwrap();
    assert!(
        gc["manifestsRemoved"].as_u64().unwrap_or(0) >= 1,
        "GC should remove orphan manifest: {gc}"
    );
    assert!(
        gc["blobsRemoved"].as_u64().unwrap_or(0) >= 1,
        "GC should remove orphan layer blob: {gc}"
    );
    assert!(
        gc["bytesReclaimed"].as_u64().unwrap_or(0) > 0,
        "GC should reclaim bytes: {gc}"
    );

    step("confirming Service web still serves cluster-registry-v2 after GC");
    let (status, body) = http_get(&ingress_addr, "registry-app.test").unwrap();
    assert_eq!(status, 200);
    assert_eq!(body, "cluster-registry-v2");

    step("cleaning up resources");
    lab.ok(&["delete", "route", "web", "-n", "default"]);
    lab.ok(&["delete", "service", "web", "-n", "default"]);
    for b in ["app-v1", "app-v2", "app-orphan"] {
        lab.ok(&["delete", "build", b, "-n", "default"]);
    }
    wait("all web tasks stopped", 90, || {
        lab.list("tasks", "default")
            .iter()
            .all(|t| t["status"]["state"] != "running")
    });
}
