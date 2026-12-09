//! Weighted/canary `Route`s, path rewrites, custom headers/CORS, and rate
//! limiting on a live FreeBSD host (DESIGN.md §5.8, TODO.MD item 12):
//! deploys two real jail `Service`s (`web-v1`, `web-v2`), configures a
//! protocol-6 `Route`, and exercises weighted round-robin splits, header and
//! cookie canary match overrides, `stripPrefix` / `rewritePath`, custom
//! response headers + CORS preflight, and token-bucket `429` rate limiting
//! through the live ingress proxy.
//!
//! Drives the real daemon and CLI on one FreeBSD host as root with
//! `tests/common` ([`Lab::local`]), so it is ignored by default:
//!
//! ```sh
//! sudo LEGION_CLUSTER_LAB=/var/tmp/lroute \
//!     target/debug/deps/route_controls-<hash> --ignored --nocapture
//! ```

mod common;

use std::io::{Read, Write};
use std::net::TcpStream;
use std::time::{Duration, Instant};

use common::{Lab, wait};
use serde_json::Value;

const IMAGE: &str = "docker.io/library/alpine:3.21";
const INGRESS: &str = "127.0.0.1:18082";

struct HttpReply {
    status: u16,
    headers: Vec<(String, String)>,
    body: String,
}

impl HttpReply {
    fn header(&self, name: &str) -> Option<&str> {
        let needle = name.to_ascii_lowercase();
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(&needle))
            .map(|(_, v)| v.as_str())
    }
}

/// Sends one HTTP/1.1 request to `addr` and parses status, headers, and body.
fn http_req(
    addr: &str,
    method: &str,
    host: &str,
    path: &str,
    extra_headers: &[(&str, &str)],
) -> Result<HttpReply, String> {
    let mut stream = TcpStream::connect(addr).map_err(|e| format!("connect {addr}: {e}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .map_err(|e| e.to_string())?;
    stream
        .set_write_timeout(Some(Duration::from_secs(5)))
        .map_err(|e| e.to_string())?;
    let mut req = format!("{method} {path} HTTP/1.1\r\nHost: {host}\r\nConnection: close\r\n");
    for (k, v) in extra_headers {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    stream
        .write_all(req.as_bytes())
        .map_err(|e| e.to_string())?;
    let mut raw = String::new();
    stream.read_to_string(&mut raw).map_err(|e| e.to_string())?;
    let (head, body) = raw
        .split_once("\r\n\r\n")
        .ok_or_else(|| format!("malformed HTTP response: {raw:?}"))?;
    let mut lines = head.lines();
    let status = lines
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|s| s.parse::<u16>().ok())
        .ok_or_else(|| format!("bad status line: {head:?}"))?;
    let headers = lines
        .filter_map(|l| {
            let (k, v) = l.split_once(':')?;
            Some((k.trim().to_ascii_lowercase(), v.trim().to_owned()))
        })
        .collect();
    Ok(HttpReply {
        status,
        headers,
        body: body.trim().to_owned(),
    })
}

#[test]
#[ignore = "needs root, ZFS and nftables on Linux; see the module docs"]
fn weighted_routes_rewrites_headers_cors_and_rate_limits_work_live() {
    let mut lab = Lab::local();
    let step = |what: &str| eprintln!("--- {what}");

    step("start single-node daemon with ingress and initialise");
    lab.start_host(&["--ingress-listen", INGRESS]);
    lab.ok(&["init"]);

    let base_manifest = lab.dir.join("01-services.yaml");
    std::fs::write(
        &base_manifest,
        format!(
            "apiVersion: legion/v1
kind: Namespace
metadata: {{ name: canary }}
---
apiVersion: legion/v1
kind: Config
metadata: {{ name: web-sh, namespace: canary }}
spec:
  text: |
    read -r method path proto
    while read -r line; do
      [ -z \"$(printf %s \"$line\" | tr -d '\\r')\" ] && break
    done
    tag=$(cat /etc/legion/tag)
    printf 'HTTP/1.0 200 OK\\r\\nServer: raw-inetd\\r\\nContent-Type: text/plain\\r\\n\\r\\n%s %s\\n' \"$tag\" \"$path\"
---
apiVersion: legion/v1
kind: Config
metadata: {{ name: tag-v1, namespace: canary }}
spec:
  text: v1
---
apiVersion: legion/v1
kind: Config
metadata: {{ name: tag-v2, namespace: canary }}
spec:
  text: v2
---
apiVersion: legion/v1
kind: Service
metadata: {{ name: web-v1, namespace: canary }}
spec:
  replicas: 1
  pod:
    containers:
      - name: web
        image: {IMAGE}
        command: [/bin/busybox, nc, -lk, -p, \"8080\", -e, /bin/sh, /etc/legion/web.sh]
        ports: [{{ name: http, containerPort: 8080 }}]
        configs:
          - {{ name: web-sh, target: /etc/legion/web.sh }}
          - {{ name: tag-v1, target: /etc/legion/tag }}
        probes:
          readiness: {{ http: {{ port: http, path: / }}, period: 2s }}
        resources: {{ limits: {{ memory: 128Mi, maxproc: 64 }} }}
  endpoint:
    ports: [{{ port: 8080, targetPort: http }}]
---
apiVersion: legion/v1
kind: Service
metadata: {{ name: web-v2, namespace: canary }}
spec:
  replicas: 1
  pod:
    containers:
      - name: web
        image: {IMAGE}
        command: [/bin/busybox, nc, -lk, -p, \"8080\", -e, /bin/sh, /etc/legion/web.sh]
        ports: [{{ name: http, containerPort: 8080 }}]
        configs:
          - {{ name: web-sh, target: /etc/legion/web.sh }}
          - {{ name: tag-v2, target: /etc/legion/tag }}
        probes:
          readiness: {{ http: {{ port: http, path: / }}, period: 2s }}
        resources: {{ limits: {{ memory: 128Mi, maxproc: 64 }} }}
  endpoint:
    ports: [{{ port: 8080, targetPort: http }}]
"
        ),
    )
    .unwrap();
    lab.ok(&["apply", "-f", base_manifest.to_str().unwrap()]);

    step("apply weighted Route with matches, stripPrefix, custom headers, and CORS");
    let route_v1 = lab.dir.join("02-route-v1.yaml");
    std::fs::write(
        &route_v1,
        "apiVersion: legion/v1
kind: Route
metadata: { name: api, namespace: canary }
spec:
  host: canary.test
  path: /api
  stripPrefix: true
  backends:
    - service: web-v1
      port: 8080
      weight: 80
    - service: web-v2
      port: 8080
      weight: 20
  matches:
    - headers:
        x-canary: \"true\"
      service: web-v2
      port: 8080
    - cookies:
        beta: \"1\"
      service: web-v2
      port: 8080
  headers:
    responseSet:
      X-Frame-Options: DENY
    responseRemove:
      - Server
  cors:
    allowOrigins:
      - https://app.canary.test
    allowMethods: [GET, POST]
    allowHeaders: [Authorization]
",
    )
    .unwrap();
    lab.ok(&["apply", "-f", route_v1.to_str().unwrap()]);

    step("wait for both jail Services to become ready and serve through ingress");
    wait("both backends ready", 600, || {
        let tasks = lab.list("tasks", "canary");
        let ready = |svc: &str| {
            tasks.iter().any(|t| {
                t["spec"]["service"] == svc
                    && t["spec"]["desiredState"] == "running"
                    && t["status"]["state"] == "running"
                    && t["status"]["ready"] == Value::Bool(true)
            })
        };
        ready("web-v1") && ready("web-v2")
    });

    wait("ingress answers 200 on canary.test", 60, || {
        matches!(
            http_req(INGRESS, "GET", "canary.test", "/api/ready", &[]),
            Ok(r) if r.status == 200
        )
    });

    step("verify CLI list route and topology output");
    let get_route = lab.ok(&["list", "route", "-n", "canary"]);
    assert!(
        get_route.contains("web-v1")
            && get_route.contains("web-v2")
            && get_route.contains("stripPrefix"),
        "unexpected list route output:\n{get_route}"
    );
    let topo = lab.ok(&["topology", "-n", "canary"]);
    assert!(
        topo.contains("web-v1") && topo.contains("web-v2") && topo.contains("canary.test/api"),
        "unexpected topology output:\n{topo}"
    );

    step("verify exact 80/20 weighted split, stripPrefix query preservation, and response headers");
    let mut v1_hits = 0usize;
    let mut v2_hits = 0usize;
    for _ in 0..20 {
        let r = http_req(
            INGRESS,
            "GET",
            "canary.test",
            "/api/items?page=2",
            &[("Origin", "https://app.canary.test")],
        )
        .expect("GET /api/items");
        assert_eq!(r.status, 200);
        assert_eq!(r.header("x-frame-options"), Some("DENY"));
        assert_eq!(r.header("server"), None, "Server header must be stripped");
        assert_eq!(
            r.header("access-control-allow-origin"),
            Some("https://app.canary.test")
        );
        if r.body == "v1 /items?page=2" {
            v1_hits += 1;
        } else if r.body == "v2 /items?page=2" {
            v2_hits += 1;
        } else {
            panic!("unexpected backend body: {:?}", r.body);
        }
    }
    assert_eq!(
        (v1_hits, v2_hits),
        (16, 4),
        "expected exact 80/20 SWRR split"
    );

    step("verify header and cookie canary match rules override weighted pool");
    for _ in 0..5 {
        let r = http_req(
            INGRESS,
            "GET",
            "canary.test",
            "/api/ping",
            &[("X-Canary", "true")],
        )
        .unwrap();
        assert_eq!(r.status, 200);
        assert_eq!(r.body, "v2 /ping");
    }
    for _ in 0..5 {
        let r = http_req(
            INGRESS,
            "GET",
            "canary.test",
            "/api/ping",
            &[("Cookie", "sid=abc; beta=1")],
        )
        .unwrap();
        assert_eq!(r.status, 200);
        assert_eq!(r.body, "v2 /ping");
    }

    step("verify CORS OPTIONS preflight answered directly with 204");
    let pre = http_req(
        INGRESS,
        "OPTIONS",
        "canary.test",
        "/api/items",
        &[
            ("Origin", "https://app.canary.test"),
            ("Access-Control-Request-Method", "POST"),
            ("Access-Control-Request-Headers", "Authorization"),
        ],
    )
    .unwrap();
    assert_eq!(pre.status, 204);
    assert_eq!(
        pre.header("access-control-allow-origin"),
        Some("https://app.canary.test")
    );
    assert!(
        pre.header("access-control-allow-methods")
            .unwrap_or("")
            .contains("POST")
    );

    step("switch Route to rewritePath + rateLimit and verify 429 with Retry-After");
    let route_v2 = lab.dir.join("03-route-v2.yaml");
    std::fs::write(
        &route_v2,
        "apiVersion: legion/v1
kind: Route
metadata: { name: api, namespace: canary }
spec:
  host: canary.test
  path: /api
  rewritePath: /v2
  service: web-v2
  port: 8080
  rateLimit:
    requestsPerSecond: 1
    burst: 2
    by: clientIp
  headers:
    responseSet:
      X-Frame-Options: DENY
",
    )
    .unwrap();
    lab.ok(&["apply", "-f", route_v2.to_str().unwrap()]);

    // Wait for the updated rewritePath to reach the proxy, then pause 1.2s so
    // the burst bucket refills cleanly before firing a rapid burst.
    wait("rewritePath /v2 active", 30, || {
        matches!(
            http_req(INGRESS, "GET", "canary.test", "/api/check", &[]),
            Ok(r) if r.status == 200 && r.body == "v2 /v2/check"
        )
    });
    std::thread::sleep(Duration::from_millis(2200));

    let started = Instant::now();
    let mut ok_count = 0usize;
    let mut limited = None;
    for _ in 0..5 {
        let r = http_req(INGRESS, "GET", "canary.test", "/api/burst?k=1", &[]).unwrap();
        if r.status == 200 {
            assert_eq!(r.body, "v2 /v2/burst?k=1");
            ok_count += 1;
        } else if r.status == 429 {
            limited = Some(r);
            break;
        } else {
            panic!("unexpected status {} in rate-limit burst", r.status);
        }
    }
    let limited = limited.unwrap_or_else(|| {
        panic!(
            "expected 429 within burst (ok_count={ok_count}, elapsed={:?})",
            started.elapsed()
        )
    });
    assert!((1..=2).contains(&ok_count), "ok_count={ok_count}");
    assert!(
        limited
            .header("retry-after")
            .and_then(|v| v.parse::<u64>().ok())
            .is_some_and(|s| s >= 1),
        "expected numeric Retry-After >= 1, got {:?}",
        limited.headers
    );
    assert_eq!(limited.header("x-frame-options"), Some("DENY"));
}
