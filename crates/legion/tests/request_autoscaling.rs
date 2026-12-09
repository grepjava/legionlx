//! Request-based autoscaling and scale-to-zero on a live FreeBSD host
//! (DESIGN.md §6.13, TODO.MD item 16):
//!
//! 1. Starts a single-node Legion daemon with `--ingress-listen`.
//! 2. Deploys a lightweight FreeBSD jail HTTP `Service` (`api`) with
//!    `autoscale: { min: 0, max: 3, rps: 5, downDelay: 10s, idleTimeout: 12s,
//!    wakeTimeout: 45s }` behind a `Route` (`api.test`).
//! 3. Drives a burst of HTTP requests through the live ingress proxy and
//!    verifies the leader aggregates per-node ingress RPS from heartbeats and
//!    scales `api` up to `>= 2` ready replicas (`status.autoscale.rps > 0`).
//! 4. Stops traffic and verifies `api` scales down through `downDelay` and
//!    `idleTimeout` all the way to `0` replicas (`status.autoscale.scaledToZero
//!    == true`, `legion list service` shows `0/0 (idle)`).
//! 5. Sends a single HTTP request to `api.test/wake-check` while at 0 replicas
//!    and verifies the ingress proxy holds the connection, wakes `api` via
//!    `Dispatcher.WakeService`, and returns `200 OK` transparently on the very
//!    first request.
//!
//! Ignored by default; run on a FreeBSD host as root:
//! ```sh
//! sudo LEGION_CLUSTER_LAB=/var/tmp/lauto \
//!     target/debug/deps/request_autoscaling-<hash> --ignored --nocapture
//! ```

mod common;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};

use common::{Lab, wait};
use serde_json::Value;

const IMAGE: &str = "docker.io/library/alpine:3.21";
const INGRESS: &str = "127.0.0.1:18083";
const NS: &str = "autoscale";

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

fn service_json(lab: &Lab) -> Value {
    let out = lab.ok(&["get", "service", "-n", NS, "api", "-o", "json"]);
    serde_json::from_str(&out).expect("service json")
}

#[test]
#[ignore = "needs root, ZFS and nftables on Linux; see the module docs"]
fn request_autoscaling_and_scale_to_zero_work_live() {
    let mut lab = Lab::local();
    let step = |what: &str| eprintln!("--- {what}");

    step("start single-node daemon with ingress and initialise");
    lab.start_host(&["--ingress-listen", INGRESS]);
    lab.ok(&["init"]);

    step("deploy autoscaled HTTP Service (min: 0, max: 3, rps: 5) and Route");
    let manifest = lab.dir.join("autoscale.yaml");
    std::fs::write(
        &manifest,
        format!(
            r#"apiVersion: legion/v1
kind: Namespace
metadata: {{ name: {NS} }}
---
apiVersion: legion/v1
kind: Config
metadata: {{ name: web-sh, namespace: {NS} }}
spec:
  text: |
    read -r method path proto
    while read -r line; do
      [ -z "$(printf %s "$line" | tr -d '\r')" ] && break
    done
    printf 'HTTP/1.0 200 OK\r\nContent-Type: text/plain\r\n\r\nok %s\n' "$path"
---
apiVersion: legion/v1
kind: Service
metadata: {{ name: api, namespace: {NS} }}
spec:
  replicas: 1
  autoscale:
    min: 0
    max: 3
    rps: 5
    downDelay: 10s
    idleTimeout: 12s
    wakeTimeout: 45s
    maxWakeQueue: 64
  pod:
    containers:
      - name: web
        image: {IMAGE}
        command: [/bin/busybox, nc, -lk, -p, "8080", -e, /bin/sh, /etc/legion/web.sh]
        ports: [{{ name: http, containerPort: 8080 }}]
        configs:
          - {{ name: web-sh, target: /etc/legion/web.sh }}
        probes:
          readiness: {{ http: {{ port: http, path: / }}, period: 1s }}
        resources: {{ limits: {{ memory: 128Mi, maxproc: 64 }} }}
  endpoint:
    ports: [{{ port: 8080, targetPort: http }}]
---
apiVersion: legion/v1
kind: Route
metadata: {{ name: api, namespace: {NS} }}
spec:
  host: api.test
  path: /
  service: api
  port: 8080
"#
        ),
    )
    .unwrap();
    lab.ok(&["apply", "-f", manifest.to_str().unwrap()]);

    wait("initial 1 ready replica", 120, || {
        let s = service_json(&lab);
        s["status"]["ready"].as_u64() == Some(1)
    });

    wait("route answers 200 OK", 15, || {
        matches!(
            http_get(INGRESS, "api.test", "/ping", Duration::from_secs(5)),
            Ok((200, body)) if body == "ok /ping"
        )
    });

    step("drive HTTP burst through ingress and verify RPS scale-up (>= 2 ready replicas)");
    let burst_deadline = Instant::now() + Duration::from_secs(60);
    let mut saw_rps = false;
    let mut scaled_up = false;
    while Instant::now() < burst_deadline {
        // Send 20 sequential requests (~15-30 RPS, well above rps: 5 target).
        for i in 0..20 {
            let path = format!("/burst/{i}");
            let (st, body) = http_get(INGRESS, "api.test", &path, Duration::from_secs(5))
                .unwrap_or_else(|e| panic!("burst request {i} failed: {e}"));
            assert_eq!(st, 200, "unexpected status {st}: {body}");
        }
        let s = service_json(&lab);
        if s["status"]["autoscale"]["rps"].as_f64().unwrap_or(0.0) > 0.0 {
            saw_rps = true;
        }
        if s["status"]["ready"].as_u64().unwrap_or(0) >= 2
            && s["status"]["desired"].as_u64().unwrap_or(0) >= 2
        {
            scaled_up = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(200));
    }
    assert!(saw_rps, "expected status.autoscale.rps > 0 during burst");
    assert!(
        scaled_up,
        "expected RPS burst to scale api to >= 2 ready replicas; got {}",
        service_json(&lab)
    );

    step("stop traffic and wait for scale-to-zero (0/0 idle)");
    wait("scale down to 0 replicas", 90, || {
        let s = service_json(&lab);
        s["status"]["desired"].as_u64() == Some(0)
            && s["status"]["running"].as_u64() == Some(0)
            && s["status"]["ready"].as_u64() == Some(0)
            && s["status"]["autoscale"]["scaledToZero"].as_bool() == Some(true)
    });

    let listed = lab.ok(&["list", "service", "-n", NS]);
    assert!(
        listed.contains("0/0 (idle)"),
        "expected `legion list service` to display `0/0 (idle)`, got:\n{listed}"
    );

    step("send a single HTTP request while scaled to zero and verify transparent 200 OK wake");
    let started = Instant::now();
    let (status, body) = http_get(INGRESS, "api.test", "/wake-check", Duration::from_secs(45))
        .expect("cold-start wake request failed");
    eprintln!(
        "cold-start wake succeeded in {:.2}s: status={status} body={body:?}",
        started.elapsed().as_secs_f64()
    );
    assert_eq!(
        status, 200,
        "expected transparent 200 OK on wake, got {status}: {body}"
    );
    assert_eq!(body, "ok /wake-check");

    wait("service status reflects woken replica", 15, || {
        let s = service_json(&lab);
        s["status"]["ready"].as_u64().unwrap_or(0) >= 1
            && s["status"]["autoscale"]["scaledToZero"].as_bool() != Some(true)
    });

    step("clean up namespace and verify zero leftover tasks");
    lab.ok(&["delete", "namespace", NS, "--with-contents", "--yes"]);
    wait("zero tasks in namespace", 30, || {
        let out = lab.ok(&["list", "task", "-n", NS, "-o", "json"]);
        serde_json::from_str::<Vec<Value>>(&out).is_ok_and(|v| v.is_empty())
    });
}
