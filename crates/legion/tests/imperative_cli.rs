//! Imperative one-liner CLI (`legion run` and `legion expose`,
//! DESIGN.md §6.14, TODO.MD item 17):
//!
//! - Offline test (`imperative_dry_run_emits_valid_yaml_without_cluster`):
//!   invokes the compiled `legion` binary with bogus server/identity flags and
//!   verifies `legion run --dry-run -o yaml` and `legion expose --dry-run -o
//!   yaml` emit clean manifests that round-trip through
//!   `legion_api::manifest::parse` and `legion_api::admit::admit`.
//! - Live FreeBSD qualification test (`imperative_run_and_expose_deploy_https_service_live`):
//!   1. Starts a single-node Legion daemon with HTTP and HTTPS ingress.
//!   2. Creates a TLS certificate Secret in namespace `imp`.
//!   3. Runs a single `legion run` command with `--port`, `--env`, `--volume`
//!      (auto-creating a 64Mi ZFS Volume), `--memory`, `--cpu`, `--probe-http`,
//!      `--route`, `--tls-secret`, and `-- <command>...`.
//!   4. Verifies the Service becomes ready, mounts the Volume, and answers
//!      verified HTTPS requests over SNI on the ingress TLS listener.
//!   5. Runs `legion expose` to attach a second Route with `--path /v2
//!      --strip-prefix` and verifies HTTP requests succeed through it.
//!   6. Cleans up namespace `imp` with zero leftovers.

mod common;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::process::Command;
use std::time::Duration;

use common::{LEGION, Lab, wait};
use legion_api::Kind;
use legion_api::admit::admit;
use serde_json::Value;

const IMAGE: &str = "docker.io/library/alpine:3.21";
const INGRESS_HTTP: &str = "127.0.0.1:18084";
const INGRESS_TLS: &str = "127.0.0.1:18444";
const NS: &str = "imp";

fn sh(cmd: &str) -> String {
    let out = Command::new("sh")
        .args(["-c", cmd])
        .output()
        .unwrap_or_else(|e| panic!("sh -c {cmd:?}: {e}"));
    if !out.status.success() {
        panic!(
            "sh -c {cmd:?} failed ({}):\nstdout: {}\nstderr: {}",
            out.status,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn http_get(
    addr: &str,
    host: &str,
    path: &str,
    timeout: Duration,
) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(addr).map_err(|e| format!("connect {addr}: {e}"))?;
    stream
        .set_read_timeout(Some(timeout))
        .map_err(|e| e.to_string())?;
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .map_err(|e| e.to_string())?;
    let req = format!("GET {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n\r\n");
    stream
        .write_all(req.as_bytes())
        .map_err(|e| e.to_string())?;
    let mut raw = String::new();
    stream.read_to_string(&mut raw).map_err(|e| e.to_string())?;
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

#[test]
fn imperative_dry_run_emits_valid_yaml_without_cluster() {
    // Bogus server & identity prove --dry-run never touches the network or disk credentials.
    let out = Command::new(LEGION)
        .args([
            "--server",
            "127.0.0.1:1",
            "--identity",
            "/nonexistent/admin.pem",
            "run",
            "web",
            "--image",
            "nginx:1.27",
            "-n",
            "demo",
            "--replicas",
            "2",
            "--port",
            "8080",
            "--env",
            "MODE=prod",
            "--volume",
            "data:/var/data:1Gi",
            "--memory",
            "256Mi",
            "--cpu",
            "250m",
            "--probe-http",
            "/healthz",
            "--route",
            "web.example.org",
            "--acme",
            "--dry-run",
            "-o",
            "yaml",
        ])
        .output()
        .expect("run legion binary");
    assert!(
        out.status.success(),
        "dry-run failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let yaml = String::from_utf8(out.stdout).expect("utf-8");
    let mut objects = legion_api::manifest::parse(&yaml).expect("valid YAML");
    assert_eq!(objects.len(), 3, "{yaml}");
    assert_eq!(objects[0].kind, Kind::Volume);
    assert_eq!(objects[1].kind, Kind::Service);
    assert_eq!(objects[2].kind, Kind::Route);
    for o in &mut objects {
        admit(o).expect("admitted by legion-api");
    }

    let out = Command::new(LEGION)
        .args([
            "--server",
            "127.0.0.1:1",
            "--identity",
            "/nonexistent/admin.pem",
            "expose",
            "web",
            "-n",
            "demo",
            "--host",
            "grpc.example.org",
            "--port",
            "50051",
            "--protocol",
            "h2c",
            "--acme",
            "--dry-run",
            "-o",
            "yaml",
        ])
        .output()
        .expect("run legion expose");
    assert!(
        out.status.success(),
        "expose dry-run failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let yaml = String::from_utf8(out.stdout).expect("utf-8");
    let mut routes = legion_api::manifest::parse(&yaml).expect("valid Route YAML");
    assert_eq!(routes.len(), 1);
    assert_eq!(routes[0].kind, Kind::Route);
    admit(&mut routes[0]).expect("Route admitted");
    assert_eq!(routes[0].spec["protocol"], "h2c");
    assert_eq!(routes[0].spec["tls"]["secret"], "web-tls");
}

#[test]
#[ignore = "needs root, ZFS and nftables on Linux; see the module docs"]
fn imperative_run_and_expose_deploy_https_service_live() {
    let mut lab = Lab::local();
    let step = |what: &str| eprintln!("--- {what}");

    step("start single-node daemon with HTTP + HTTPS ingress and initialise");
    lab.start_host(&[
        "--ingress-listen",
        INGRESS_HTTP,
        "--ingress-tls-listen",
        INGRESS_TLS,
    ]);
    lab.ok(&["init"]);

    step("create namespace and TLS certificate Secret for app.example.org");
    let cert = lab.dir.join("app.crt");
    let key = lab.dir.join("app.key");
    sh(&format!(
        "openssl req -x509 -newkey ec -pkeyopt ec_paramgen_curve:P-256 -nodes -days 1 \
         -subj /CN=app.example.org -addext subjectAltName=DNS:app.example.org \
         -keyout {} -out {} 2>/dev/null",
        key.display(),
        cert.display()
    ));
    let pem = std::fs::read_to_string(&cert).unwrap() + &std::fs::read_to_string(&key).unwrap();
    let indented: String = pem.lines().map(|l| format!("    {l}\n")).collect();
    let prep = lab.dir.join("tls-secret.yaml");
    std::fs::write(
        &prep,
        format!(
            "apiVersion: legion/v1\nkind: Namespace\nmetadata: {{ name: {NS} }}\n---\n\
             apiVersion: legion/v1\nkind: Secret\nmetadata: {{ name: app-tls, namespace: {NS} }}\n\
             spec:\n  text: |\n{indented}"
        ),
    )
    .unwrap();
    lab.ok(&["apply", "-f", prep.to_str().unwrap()]);

    step("deploy HTTPS Service + Volume + Route in a single `legion run` command");
    let server_script = r#"mkdir -p /etc/legion /var/data && \
cat <<'EOF' > /etc/legion/web.sh
#!/bin/sh
read -r method path proto
while read -r line; do
  [ -z "$(printf %s "$line" | tr -d '\r')" ] && break
done
printf 'HTTP/1.0 200 OK\r\nContent-Type: text/plain\r\n\r\n%s %s\n' "$MSG" "$path"
EOF
touch /var/data/mounted && \
exec /bin/busybox nc -lk -p 8080 -e /bin/sh /etc/legion/web.sh"#;

    let out = lab.ok(&[
        "run",
        "app",
        "--image",
        IMAGE,
        "-n",
        NS,
        "--port",
        "8080",
        "--env",
        "MSG=hello-from-run",
        "--volume",
        "appdata:/var/data:64Mi",
        "--memory",
        "128Mi",
        "--cpu",
        "100m",
        "--probe-http",
        "/",
        "--route",
        "app.example.org",
        "--tls-secret",
        "app-tls",
        "--",
        "/bin/sh",
        "-c",
        server_script,
    ]);
    assert!(out.contains("Volume/imp/appdata created"), "{out}");
    assert!(out.contains("Service/imp/app created"), "{out}");
    assert!(out.contains("Route/imp/app created"), "{out}");

    wait("app service ready", 120, || {
        let raw = lab.ok(&["get", "service", "-n", NS, "app", "-o", "json"]);
        let v: Value = serde_json::from_str(&raw).expect("service json");
        v["status"]["ready"].as_u64() == Some(1)
    });

    step("verify HTTPS Route created by `legion run` answers with verified TLS certificate");
    let https = || {
        sh(&format!(
            "printf 'GET /https-ok HTTP/1.0\\r\\nHost: app.example.org\\r\\n\\r\\n' | \
             openssl s_client -quiet -connect {INGRESS_TLS} -servername app.example.org \
             -verify_return_error -CAfile {} 2>/dev/null || true",
            cert.display()
        ))
    };
    wait("HTTPS response from legion run Service", 30, || {
        https().contains("\r\n\r\nhello-from-run /https-ok")
    });

    step("verify ZFS Volume created by `legion run --volume` is mounted");
    let files = lab.ok(&["files", "app", "/var/data", "-n", NS]);
    assert!(
        files.contains("mounted"),
        "expected /var/data/mounted, got:\n{files}"
    );

    step("expose a second Route with `legion expose --path /v2 --strip-prefix`");
    let exp = lab.ok(&[
        "expose",
        "app",
        "-n",
        NS,
        "--name",
        "app-v2",
        "--host",
        "api.example.org",
        "--path",
        "/v2",
        "--strip-prefix",
        "--port",
        "8080",
    ]);
    assert!(exp.contains("Route/imp/app-v2 created"), "{exp}");

    wait("exposed Route answers HTTP with stripPrefix", 20, || {
        matches!(
            http_get(INGRESS_HTTP, "api.example.org", "/v2/ping", Duration::from_secs(5)),
            Ok((200, body)) if body == "hello-from-run /ping"
        )
    });

    step("clean up namespace and verify zero leftover tasks");
    lab.ok(&["delete", "namespace", NS, "--with-contents", "--yes"]);
    wait("zero tasks in namespace", 30, || {
        let out = lab.ok(&["list", "task", "-n", NS, "-o", "json"]);
        serde_json::from_str::<Vec<Value>>(&out).is_ok_and(|v| v.is_empty())
    });
}
