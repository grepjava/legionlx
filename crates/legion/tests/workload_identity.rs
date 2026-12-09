//! Workload identities on a live multi-node FreeBSD 15.1 cluster
//! (DESIGN.md §6.11, TODO.MD item 14):
//!
//! 1. Manager `n1` starts with `--trust-domain lab.internal` and
//!    `--console-listen <host>:18443`; worker `n2` joins the cluster.
//! 2. `server` (on `n1`) and `client` (on `n2`) opt in to `pod.identity`
//!    with `ttl: 1m`, `token: true`, and custom `audiences`.
//! 3. Verifies `/var/run/legion/identity/{cert.pem,key.pem,ca.pem,bundle.pem,
//!    spiffe-id,token}` live on private `tmpfs` (never ZFS), are mounted
//!    read-only into containers, carry `spiffe://lab.internal/ns/wi/svc/...`
//!    URI SAN + service DNS SANs (never `legion`), and inject `LEGION_*` env.
//! 4. Verifies cross-node pod-to-pod mTLS (`client` on `n2` -> `server` on `n1`)
//!    with mutual certificate verification against `ca.pem`.
//! 5. Verifies zero-by-default Legion API RBAC, live `RoleBinding` grant for
//!    `service:wi/client`, cross-namespace and cluster-scope denial, and
//!    immediate live revocation when the `RoleBinding` is deleted.
//! 6. Verifies unauthenticated `/.well-known/openid-configuration` and
//!    `/.well-known/jwks.json` publish the signing `kid` of the mounted JWT.
//! 7. Waits for automatic 2/3-TTL rotation (~40s) via atomic `..data` symlink
//!    swap, confirming both certs and JWT rotate cleanly with zero container
//!    restarts and mTLS + Legion API keep working afterwards.
//!
//! Ignored by default; run on a FreeBSD cluster lab as root:
//! ```sh
//! sudo LEGION_CLUSTER_LAB=/var/tmp/lwi \
//!     LEGION_CLUSTER_HOST=10.78.0.1 \
//!     LEGION_CLUSTER_VMS="lab2=lab@10.78.0.2 lab3=lab@10.78.0.3" \
//!     LEGION_CLUSTER_KEY=/home/lab/.ssh/id_ed25519 \
//!     target/debug/deps/workload_identity-<hash> --ignored --nocapture
//! ```

mod common;

use std::process::Command;
use std::time::{Duration, Instant};

use common::{Lab, Role, text, wait};
use serde_json::Value;

const BASE_IMAGE: &str = "docker.io/library/debian:bookworm";

fn https_get_with_ca(addr: &str, ca_file: &std::path::Path, path: &str) -> String {
    let req = format!("GET {path} HTTP/1.0\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    let mut child = Command::new("/usr/bin/openssl")
        .args([
            "s_client",
            "-4",
            "-quiet",
            "-connect",
            addr,
            "-CAfile",
            ca_file.to_str().unwrap(),
            "-verify_return_error",
            "-ign_eof",
        ])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .expect("spawn openssl s_client");
    {
        use std::io::Write;
        child
            .stdin
            .as_mut()
            .unwrap()
            .write_all(req.as_bytes())
            .unwrap();
    }
    let out = child.wait_with_output().unwrap();
    assert!(
        out.status.success(),
        "openssl s_client {addr}{path} failed:\nstdout: {}\nstderr: {}",
        text(&out.stdout),
        text(&out.stderr)
    );
    let raw = text(&out.stdout);
    let (head, body) = raw
        .split_once("\r\n\r\n")
        .unwrap_or_else(|| panic!("malformed HTTP response from {addr}{path}: {raw:?}"));
    assert!(
        head.lines().next().unwrap_or("").contains(" 200 "),
        "expected HTTP 200 from {addr}{path}, got: {head:?}\nbody: {body:?}"
    );
    body.to_owned()
}

fn exec_in(lab: &Lab, task: &str, cmd: &str) -> String {
    lab.ok(&["exec", "-n", "wi", task, "--", "/bin/sh", "-c", cmd])
}

fn wait_mtls(
    lab: &Lab,
    client_task: &str,
    server_task: &str,
    mtls_cmd: &str,
    what: &str,
) -> String {
    let deadline = Instant::now() + Duration::from_secs(45);
    let mut last_out = String::new();
    while Instant::now() < deadline {
        if let Some(out) = lab.legion_within(
            10,
            &[
                "exec",
                "-n",
                "wi",
                client_task,
                "--",
                "/bin/sh",
                "-c",
                mtls_cmd,
            ],
        ) {
            let combined = format!("{}\n{}", text(&out.stdout), text(&out.stderr));
            if combined.contains("Verify return code: 0 (ok)")
                && combined.contains("service:wi/server")
                && combined.contains("HTTP/1.0 200 ok")
            {
                let logs_out = lab.legion(&["logs", "-n", "wi", server_task], &[]);
                let server_logs = format!("{}\n{}", text(&logs_out.stdout), text(&logs_out.stderr));
                assert!(
                    server_logs.contains("CN=service:wi/client, O=workload"),
                    "server did not verify client workload cert:\n{server_logs}"
                );
                return combined;
            }
            last_out = combined;
        } else {
            last_out = "<exec timed out after 10s>".to_owned();
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    let server_logs = lab.legion(&["logs", "-n", "wi", server_task], &[]);
    panic!(
        "timed out after 45s waiting for: {what}\nlast mTLS output:\n{last_out}\nserver logs:\n{}\n{}",
        text(&server_logs.stdout),
        text(&server_logs.stderr)
    );
}

#[test]
#[ignore = "needs root, ZFS, nftables and a multi-node Linux cluster lab"]
fn workload_identities_mount_mtls_rbac_oidc_and_auto_rotate_without_restart() {
    let mut lab = Lab::from_env();
    let step = |what: &str| eprintln!("--- {what}");

    let console_addr = format!("{}:18443", lab.host);

    step("starting manager n1 with --trust-domain lab.internal and console gateway");
    lab.start_host(&[
        "--trust-domain",
        "lab.internal",
        "--console-listen",
        &console_addr,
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

    step("labelling n1 (server) and n2 (client) and creating namespaces wi and other");
    lab.ok(&["node", "label", "n1", "wi.role=server"]);
    lab.ok(&["node", "label", "n2", "wi.role=client"]);
    let ns_yaml = "\
apiVersion: legion/v1
kind: Namespace
metadata: { name: wi }
---
apiVersion: legion/v1
kind: Namespace
metadata: { name: other }
";
    let ns_file = lab.dir.join("namespaces.yaml");
    std::fs::write(&ns_file, ns_yaml).unwrap();
    lab.ok(&["apply", "-f", ns_file.to_str().unwrap()]);

    step("deploying server (on n1) and client (on n2) with 1m TTL workload identity + OIDC JWT");
    let workloads_yaml = format!(
        "\
apiVersion: legion/v1
kind: Service
metadata: {{ name: server, namespace: wi }}
spec:
  replicas: 1
  placement:
    constraints: [\"node.name == n1\"]
  endpoint:
    mode: vip
    ports:
      - {{ name: tls, port: 8443, targetPort: tls }}
  pod:
    stopGracePeriod: 2s
    identity:
      enabled: true
      ttl: 1m
      token: true
      audiences: [\"https://vault.lab\"]
    containers:
      - name: tls
        image: {BASE_IMAGE}
        command:
          - /bin/sh
          - -c
          - 'trap \"exit 0\" TERM INT; while true; do /usr/bin/openssl s_server -4 -accept 0.0.0.0:8443 -naccept 1 -Verify 1 -verify_return_error -cert /var/run/legion/identity/cert.pem -key /var/run/legion/identity/key.pem -CAfile /var/run/legion/identity/ca.pem -www >/dev/null || sleep 0.2; done'
        ports: [{{ name: tls, containerPort: 8443 }}]
---
apiVersion: legion/v1
kind: Service
metadata: {{ name: client, namespace: wi }}
spec:
  replicas: 1
  placement:
    constraints: [\"node.name == n2\"]
  pod:
    stopGracePeriod: 2s
    identity:
      enabled: true
      ttl: 1m
      token: true
      audiences: [\"https://vault.lab\"]
    containers:
      - name: cli
        image: {BASE_IMAGE}
        command: [\"/bin/sleep\", \"3600\"]
"
    );
    let wl_file = lab.dir.join("workloads.yaml");
    std::fs::write(&wl_file, workloads_yaml).unwrap();
    lab.ok(&["apply", "-f", wl_file.to_str().unwrap()]);

    let find_running = |svc: &str| -> Option<(String, String, String)> {
        lab.list("tasks", "wi").into_iter().find_map(|t| {
            if t["spec"]["service"] == svc
                && t["status"]["state"] == "running"
                && t["status"]["ready"] == Value::Bool(true)
            {
                Some((
                    t["metadata"]["name"].as_str()?.to_owned(),
                    t["metadata"]["uid"].as_str()?.to_owned(),
                    t["spec"]["node"].as_str()?.to_owned(),
                ))
            } else {
                None
            }
        })
    };

    lab.wait_or_report("server and client tasks running and ready", 180, || {
        find_running("server").is_some() && find_running("client").is_some()
    });
    let (server_task, _server_uid, server_node) = find_running("server").unwrap();
    let (client_task, client_uid, client_node) = find_running("client").unwrap();
    assert_eq!(server_node, "n1");
    assert_eq!(client_node, "n2");
    eprintln!("server={server_task} (n1), client={client_task} (n2, uid={client_uid})");

    // Snapshot generation-1 hashes & PID immediately so we never race the first 40s rotation.
    let client_cert_sha1 = exec_in(
        &lab,
        &client_task,
        "sha256 -q /var/run/legion/identity/cert.pem",
    )
    .trim()
    .to_owned();
    let client_tok_sha1 = exec_in(
        &lab,
        &client_task,
        "sha256 -q /var/run/legion/identity/token",
    )
    .trim()
    .to_owned();
    let server_cert_sha1 = exec_in(
        &lab,
        &server_task,
        "sha256 -q /var/run/legion/identity/cert.pem",
    )
    .trim()
    .to_owned();
    let client_pid1 = exec_in(&lab, &client_task, "pgrep -x sleep | head -n 1")
        .trim()
        .to_owned();
    assert!(!client_pid1.is_empty(), "expected sleep PID in client");

    step("verifying mounted files, read-only nullfs, tmpfs backing, env vars, and SANs on n2");
    let check_cmd = "\
set -e
[ \"$LEGION_IDENTITY_DIR\" = \"/var/run/legion/identity\" ]
[ \"$LEGION_IDENTITY\" = \"/var/run/legion/identity/bundle.pem\" ]
[ \"$LEGION_SPIFFE_ID\" = \"spiffe://lab.internal/ns/wi/svc/client\" ]
[ -n \"$LEGION_SERVER\" ]
for f in cert.pem key.pem ca.pem bundle.pem spiffe-id token; do
  [ -s \"/var/run/legion/identity/$f\" ]
done
if touch /var/run/legion/identity/should-fail 2>/dev/null; then
  echo 'ERROR: identity dir is writable' >&2
  exit 1
fi
cat /var/run/legion/identity/spiffe-id
echo '---ENV_SERVER---'
echo \"$LEGION_SERVER\"
echo '---CERT_TEXT---'
/usr/bin/openssl x509 -in /var/run/legion/identity/cert.pem -noout -text
";
    let check_out = exec_in(&lab, &client_task, check_cmd);
    assert!(
        check_out.contains("spiffe://lab.internal/ns/wi/svc/client"),
        "spiffe-id mismatch: {check_out}"
    );
    assert!(
        check_out.contains(&format!("{}:", lab.host)),
        "LEGION_SERVER should point to manager host {}: {check_out}",
        lab.host
    );
    assert!(
        check_out.contains("URI:spiffe://lab.internal/ns/wi/svc/client"),
        "missing SPIFFE URI SAN: {check_out}"
    );
    assert!(
        check_out.contains("DNS:client.wi.legion"),
        "missing service DNS SAN: {check_out}"
    );
    assert!(
        !check_out.contains("DNS:legion,") && !check_out.contains("DNS:legion\n"),
        "workload cert must NOT carry SERVER_NAME DNS:legion: {check_out}"
    );

    // Confirm tmpfs backing on worker n2 host (never ZFS disk).
    let mounts_n2 = text(&lab.on("n2", &format!("mount | grep '{client_uid}'")).stdout);
    assert!(
        mounts_n2.contains("tmpfs"),
        "task files/identity must live on tmpfs on n2: {mounts_n2}"
    );

    step("verifying cross-node pod-to-pod mTLS (client on n2 -> server on n1)");
    let mtls_cmd = "\
printf 'GET / HTTP/1.0\\r\\n\\r\\n' | /usr/bin/openssl s_client \
  -4 \
  -connect server.wi.legion:8443 \
  -cert /var/run/legion/identity/cert.pem \
  -key /var/run/legion/identity/key.pem \
  -CAfile /var/run/legion/identity/ca.pem \
  -verify_return_error \
  -servername server.wi.legion \
  -ign_eof 2>&1
";
    let mtls_out = wait_mtls(
        &lab,
        &client_task,
        &server_task,
        mtls_cmd,
        "cross-node mTLS handshake succeeds",
    );
    assert!(
        mtls_out.contains("Verify return code: 0 (ok)"),
        "mTLS failed: {mtls_out}"
    );

    step("verifying zero-by-default Legion API RBAC, RoleBinding grant, and live revocation");
    let bundle_pem = exec_in(
        &lab,
        &client_task,
        "cat /var/run/legion/identity/bundle.pem",
    );
    let client_bundle = lab.dir.join("client-bundle.pem");
    std::fs::write(&client_bundle, &bundle_pem).unwrap();

    // Zero access before RoleBinding.
    let denied = lab.legion_as(&client_bundle, &["list", "services", "-n", "wi"], &[]);
    assert!(
        !denied.status.success(),
        "workload must have zero API access before RoleBinding"
    );

    // Grant `view` in `wi` to `service:wi/client`.
    let rb_yaml = "\
apiVersion: legion/v1
kind: RoleBinding
metadata: { name: client-view, namespace: wi }
spec:
  user: service:wi/client
  role: view
";
    let rb_file = lab.dir.join("rb.yaml");
    std::fs::write(&rb_file, rb_yaml).unwrap();
    lab.ok(&["apply", "-f", rb_file.to_str().unwrap()]);

    let allowed = lab.ok_as(&client_bundle, &["list", "services", "-n", "wi"]);
    assert!(
        allowed.contains("server") && allowed.contains("client"),
        "expected services listed with view RoleBinding: {allowed}"
    );
    assert!(
        !lab.legion_as(&client_bundle, &["list", "services", "-n", "other"], &[])
            .status
            .success(),
        "workload must not read other namespace"
    );
    assert!(
        !lab.legion_as(&client_bundle, &["list", "nodes"], &[])
            .status
            .success(),
        "workload must not read cluster-scoped nodes"
    );

    // Live revocation: delete RoleBinding -> immediate denial.
    lab.ok(&["delete", "rolebinding", "client-view", "-n", "wi"]);
    assert!(
        !lab.legion_as(&client_bundle, &["list", "services", "-n", "wi"], &[])
            .status
            .success(),
        "revoking RoleBinding must deny workload immediately"
    );

    step("verifying OIDC discovery and JWKS endpoints match mounted JWT kid");
    let ca_pem = exec_in(&lab, &client_task, "cat /var/run/legion/identity/ca.pem");
    let ca_file = lab.dir.join("workload-ca.pem");
    std::fs::write(&ca_file, &ca_pem).unwrap();

    let disc_body = https_get_with_ca(&console_addr, &ca_file, "/.well-known/openid-configuration");
    let disc: Value = serde_json::from_str(&disc_body)
        .unwrap_or_else(|e| panic!("invalid discovery JSON: {e}: {disc_body}"));
    assert_eq!(
        disc["id_token_signing_alg_values_supported"],
        serde_json::json!(["ES256"])
    );

    let jwks_body = https_get_with_ca(&console_addr, &ca_file, "/.well-known/jwks.json");
    let jwks: Value = serde_json::from_str(&jwks_body)
        .unwrap_or_else(|e| panic!("invalid JWKS JSON: {e}: {jwks_body}"));
    let token_raw = exec_in(&lab, &client_task, "cat /var/run/legion/identity/token")
        .trim()
        .to_owned();
    let hdr_b64 = token_raw.split('.').next().expect("JWT header");
    // Decode base64url header using openssl base64.
    let pad = (4 - hdr_b64.len() % 4) % 4;
    let hdr_std = format!(
        "{}{}",
        hdr_b64.replace('-', "+").replace('_', "/"),
        "=".repeat(pad)
    );
    let hdr_out = Command::new("/usr/bin/openssl")
        .args(["base64", "-d", "-A"])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .and_then(|mut c| {
            use std::io::Write;
            c.stdin.as_mut().unwrap().write_all(hdr_std.as_bytes())?;
            c.wait_with_output()
        })
        .unwrap();
    let hdr_json: Value = serde_json::from_slice(&hdr_out.stdout).unwrap();
    let kid = hdr_json["kid"].as_str().expect("JWT kid");
    assert!(
        jwks["keys"]
            .as_array()
            .unwrap()
            .iter()
            .any(|k| k["kid"].as_str() == Some(kid)),
        "mounted JWT kid {kid} missing from JWKS: {jwks}"
    );

    step("waiting for automatic 2/3-TTL (~40s) rotation with zero container restarts");
    wait(
        "both server and client certs + JWT rotate via ..data swap",
        90,
        || {
            let c_sha = exec_in(
                &lab,
                &client_task,
                "sha256 -q /var/run/legion/identity/cert.pem",
            )
            .trim()
            .to_owned();
            let t_sha = exec_in(
                &lab,
                &client_task,
                "sha256 -q /var/run/legion/identity/token",
            )
            .trim()
            .to_owned();
            let s_sha = exec_in(
                &lab,
                &server_task,
                "sha256 -q /var/run/legion/identity/cert.pem",
            )
            .trim()
            .to_owned();
            c_sha != client_cert_sha1 && t_sha != client_tok_sha1 && s_sha != server_cert_sha1
        },
    );

    let link_target = exec_in(
        &lab,
        &client_task,
        "readlink /var/run/legion/identity/..data",
    )
    .trim()
    .to_owned();
    assert!(
        link_target.starts_with("..data_") && link_target != "..data_1",
        "expected ..data symlink to advance past ..data_1, got {link_target:?}"
    );
    let client_pid2 = exec_in(&lab, &client_task, "pgrep -x sleep | head -n 1")
        .trim()
        .to_owned();
    assert_eq!(
        client_pid1, client_pid2,
        "client container PID changed during rotation (must not restart)"
    );
    for t in lab.list("tasks", "wi") {
        let restarts = t["status"]["restarts"].as_u64().unwrap_or(0);
        assert_eq!(
            restarts, 0,
            "task {} restarted during identity rotation: {}",
            t["metadata"]["name"], t["status"]
        );
    }

    step("verifying cross-node mTLS and Legion API still succeed after automatic rotation");
    wait_mtls(
        &lab,
        &client_task,
        &server_task,
        mtls_cmd,
        "post-rotation mTLS succeeds",
    );

    let bundle_pem2 = exec_in(
        &lab,
        &client_task,
        "cat /var/run/legion/identity/bundle.pem",
    );
    assert_ne!(
        bundle_pem, bundle_pem2,
        "bundle.pem must reflect rotated cert"
    );
    std::fs::write(&client_bundle, &bundle_pem2).unwrap();
    lab.ok(&["apply", "-f", rb_file.to_str().unwrap()]);
    let allowed2 = lab.ok_as(&client_bundle, &["list", "services", "-n", "wi"]);
    assert!(allowed2.contains("server") && allowed2.contains("client"));

    // Explicit cleanup so teardown leaves zero leftovers.
    let _ = lab.legion(&["delete", "namespace", "wi", "--with-contents"], &[]);
    let _ = lab.legion(&["delete", "namespace", "other", "--with-contents"], &[]);
    std::thread::sleep(Duration::from_secs(2));
}
