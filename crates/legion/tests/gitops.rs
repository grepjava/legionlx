//! Built-in GitOps reconciliation on a live FreeBSD host (DESIGN.md §3.3,
//! TODO.MD item 11): a `GitRepo` reconciles a real jail `Service`, its
//! mounted `Config`s, and a `Route` from a live HTTP Git repository, serves
//! HTTP traffic through the ingress proxy, heals out-of-band drift on sync,
//! updates on a new commit, prunes deleted manifests, and tears down cleanly.
//!
//! Drives the real daemon and CLI on one FreeBSD host as root with
//! `tests/common` ([`Lab::local`]), so it is ignored by default:
//!
//! ```sh
//! sudo LEGION_CLUSTER_LAB=/var/tmp/lgitops \
//!     target/debug/deps/gitops-<hash> --ignored --nocapture
//! ```

mod common;

use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use common::{Lab, text, wait};
use serde_json::Value;

const IMAGE: &str = "docker.io/library/alpine:3.21";
const INGRESS: &str = "127.0.0.1:18081";

fn git(dir: &Path, args: &[&str]) {
    let out = Command::new("git")
        .args(args)
        .current_dir(dir)
        .env("GIT_AUTHOR_NAME", "Legion Lab")
        .env("GIT_AUTHOR_EMAIL", "lab@legion.local")
        .env("GIT_COMMITTER_NAME", "Legion Lab")
        .env("GIT_COMMITTER_EMAIL", "lab@legion.local")
        .output()
        .expect("git must be installed on the lab host");
    assert!(
        out.status.success(),
        "git {:?} failed: {}",
        args,
        text(&out.stderr)
    );
}

/// Minimal single-threaded HTTP/1.0 server serving a bare Git repository at
/// `/app.git/...` (dumb HTTP transport, exercised by `CliGitFetcher`).
struct BareGitHttp {
    addr: std::net::SocketAddr,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl BareGitHttp {
    fn start(bare: PathBuf) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = stop.clone();
        let thread = std::thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let mut req_line = String::new();
                        let mut reader = BufReader::new(stream.try_clone().unwrap());
                        if reader.read_line(&mut req_line).is_ok() {
                            let path = req_line.split_whitespace().nth(1).unwrap_or("/");
                            let rel = path.strip_prefix("/app.git/").unwrap_or("");
                            let rel = rel.split('?').next().unwrap_or("");
                            let file_path = bare.join(rel);
                            if !rel.contains("..")
                                && file_path.is_file()
                                && let Ok(bytes) = std::fs::read(&file_path)
                            {
                                let hdr = format!(
                                    "HTTP/1.0 200 OK\r\nContent-Length: {}\r\n\r\n",
                                    bytes.len()
                                );
                                let _ = stream.write_all(hdr.as_bytes());
                                let _ = stream.write_all(&bytes);
                                continue;
                            }
                            let _ = stream
                                .write_all(b"HTTP/1.0 404 Not Found\r\nContent-Length: 0\r\n\r\n");
                        }
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        std::thread::sleep(Duration::from_millis(10));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            addr,
            stop,
            thread: Some(thread),
        }
    }

    fn url(&self) -> String {
        format!("http://{}/app.git", self.addr)
    }
}

impl Drop for BareGitHttp {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

/// Sends one HTTP/1.1 GET to `addr` with `Host: host` and returns `(status, body)`.
fn http_get(addr: &str, host: &str, path: &str) -> Result<(u16, String), String> {
    let mut stream = TcpStream::connect(addr).map_err(|e| format!("connect {addr}: {e}"))?;
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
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

fn write_v1_manifests(deploy: &Path) {
    std::fs::create_dir_all(deploy).unwrap();
    std::fs::write(
        deploy.join("01-configs.yaml"),
        "apiVersion: legion/v1
kind: Config
metadata: { name: web-sh }
spec:
  text: |
    read -r method path proto
    while read -r line; do
      [ -z \"$(printf %s \"$line\" | tr -d '\\r')\" ] && break
    done
    banner=$(cat /etc/legion/banner)
    printf 'HTTP/1.0 200 OK\\r\\nContent-Type: text/plain\\r\\n\\r\\n%s\\n' \"$banner\"
---
apiVersion: legion/v1
kind: Config
metadata: { name: banner }
spec:
  text: from-git-v1
",
    )
    .unwrap();

    std::fs::write(
        deploy.join("02-service.yaml"),
        format!(
            "apiVersion: legion/v1
kind: Service
metadata: {{ name: web }}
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
          - {{ name: banner, target: /etc/legion/banner }}
        probes:
          readiness: {{ http: {{ port: http, path: / }}, period: 2s }}
        resources: {{ limits: {{ memory: 128Mi, maxproc: 64 }} }}
  endpoint:
    ports: [{{ port: 8080, targetPort: http }}]
"
        ),
    )
    .unwrap();

    std::fs::write(
        deploy.join("03-route.yaml"),
        "apiVersion: legion/v1
kind: Route
metadata: { name: web }
spec:
  host: gitops.test
  service: web
  port: 8080
",
    )
    .unwrap();
}

#[test]
#[ignore = "needs root, ZFS, nftables and git on Linux; see the module docs"]
fn a_git_repo_reconciles_heals_drift_and_prunes() {
    let mut lab = Lab::local();
    let step = |what: &str| eprintln!("--- {what}");

    step("start single-node daemon with ingress and initialise");
    lab.start_host(&["--ingress-listen", INGRESS]);
    lab.ok(&["init"]);
    let ns_file = lab.dir.join("namespace.yaml");
    std::fs::write(
        &ns_file,
        "apiVersion: legion/v1\nkind: Namespace\nmetadata: { name: gitops }\n",
    )
    .unwrap();
    lab.ok(&["apply", "-f", ns_file.to_str().unwrap()]);

    step("create bare Git repository with Config, Service and Route, serve over HTTP");
    let repo_root = lab.dir.join("repo");
    let bare = repo_root.join("app.git");
    let work = repo_root.join("work");
    std::fs::create_dir_all(&bare).unwrap();
    std::fs::create_dir_all(&work).unwrap();
    git(&bare, &["init", "--bare", "-b", "main"]);
    git(&work, &["init", "-b", "main"]);
    git(&work, &["remote", "add", "origin", bare.to_str().unwrap()]);
    write_v1_manifests(&work.join("deploy"));
    git(&work, &["add", "."]);
    git(&work, &["commit", "-m", "v1: web service and route"]);
    git(&work, &["push", "-u", "origin", "main"]);
    git(&bare, &["update-server-info"]);
    let git_http = BareGitHttp::start(bare.clone());

    step("apply GitRepo and sync --wait");
    let repo_yaml = lab.dir.join("gitrepo.yaml");
    std::fs::write(
        &repo_yaml,
        format!(
            "apiVersion: legion/v1\nkind: GitRepo\nmetadata:\n  name: prod\n  namespace: gitops\nspec:\n  url: {}\n  ref: main\n  path: deploy\n  intervalSeconds: 300\n  prune: true\n",
            git_http.url()
        ),
    )
    .unwrap();
    lab.ok(&["apply", "-f", repo_yaml.to_str().unwrap()]);
    let sync_out = lab.ok(&["gitrepo", "sync", "prod", "-n", "gitops", "--wait"]);
    assert!(sync_out.contains("synced"), "{sync_out}");

    step("wait for reconciled Service/web task to run and serve from-git-v1 through ingress");
    wait("web running", 600, || {
        lab.list("tasks", "gitops").into_iter().any(|t| {
            t["spec"]["service"] == "web"
                && t["spec"]["desiredState"] == "running"
                && t["status"]["state"] == "running"
                && t["status"]["ready"] == Value::Bool(true)
        })
    });
    wait(
        "ingress serves from-git-v1",
        60,
        || matches!(http_get(INGRESS, "gitops.test", "/"), Ok((200, ref body)) if body == "from-git-v1"),
    );

    step("introduce out-of-band drift on Config/banner and Service/web, then heal on sync");
    let drift_file = lab.dir.join("drift.yaml");
    let svc_drift = std::fs::read_to_string(work.join("deploy/02-service.yaml"))
        .unwrap()
        .replace(
            "metadata: { name: web }",
            "metadata: { name: web, namespace: gitops }",
        )
        .replace("replicas: 1", "replicas: 2");
    std::fs::write(
        &drift_file,
        format!(
            "apiVersion: legion/v1\nkind: Config\nmetadata: {{ name: banner, namespace: gitops }}\nspec:\n  text: drifted-by-hand\n---\n{svc_drift}"
        ),
    )
    .unwrap();
    lab.ok(&["apply", "-f", drift_file.to_str().unwrap()]);

    let heal_out = lab.ok(&["gitrepo", "sync", "prod", "-n", "gitops", "--wait"]);
    assert!(heal_out.contains("synced"), "{heal_out}");
    let status_out = lab.ok(&["gitrepo", "status", "prod", "-n", "gitops", "--diff"]);
    assert!(
        status_out.contains("Config/banner") && status_out.contains("Service/web"),
        "expected diff to show healed Config and Service drift:\n{status_out}"
    );
    let healed_cfg: Value =
        serde_json::from_str(&lab.ok(&["get", "config", "banner", "-n", "gitops", "-o", "json"]))
            .unwrap();
    let healed_spec: legion_api::data::DataSpec =
        serde_json::from_value(healed_cfg["spec"].clone()).unwrap();
    assert_eq!(
        String::from_utf8(healed_spec.bytes().unwrap())
            .unwrap()
            .trim(),
        "from-git-v1"
    );
    let svc_json: Value =
        serde_json::from_str(&lab.ok(&["get", "service", "web", "-n", "gitops", "-o", "json"]))
            .unwrap();
    assert_eq!(svc_json["spec"]["replicas"], 1, "{svc_json}");

    step("push commit 2 updating banner to from-git-v2 and removing Route/web, then sync & prune");
    let v1_cfg = std::fs::read_to_string(work.join("deploy/01-configs.yaml")).unwrap();
    std::fs::write(
        work.join("deploy/01-configs.yaml"),
        v1_cfg.replace("from-git-v1", "from-git-v2"),
    )
    .unwrap();
    std::fs::remove_file(work.join("deploy/03-route.yaml")).unwrap();
    git(&work, &["add", "-A"]);
    git(
        &work,
        &["commit", "-m", "v2: update banner and prune route"],
    );
    git(&work, &["push", "origin", "main"]);
    git(&bare, &["update-server-info"]);

    let v2_out = lab.ok(&["gitrepo", "sync", "prod", "-n", "gitops", "--wait"]);
    assert!(v2_out.contains("synced"), "{v2_out}");

    // Route/web must be pruned and no longer routed by ingress.
    assert!(
        lab.list("routes", "gitops").is_empty(),
        "Route/web should have been pruned"
    );
    wait("ingress drops pruned route", 30, || {
        matches!(http_get(INGRESS, "gitops.test", "/"), Ok((404, _)))
    });
    // Config/banner must carry from-git-v2.
    let cfg_json: Value =
        serde_json::from_str(&lab.ok(&["get", "config", "banner", "-n", "gitops", "-o", "json"]))
            .unwrap();
    let banner_spec: legion_api::data::DataSpec =
        serde_json::from_value(cfg_json["spec"].clone()).unwrap();
    assert_eq!(
        String::from_utf8(banner_spec.bytes().unwrap())
            .unwrap()
            .trim(),
        "from-git-v2"
    );

    step("delete namespace with contents and wait for all tasks to stop");
    lab.ok(&["delete", "namespace", "gitops", "--with-contents", "--yes"]);
    let deadline = Instant::now() + Duration::from_secs(60);
    while !lab.list("tasks", "gitops").is_empty() {
        assert!(Instant::now() < deadline, "tasks in gitops did not drain");
        std::thread::sleep(Duration::from_millis(500));
    }

    drop(git_http);
    drop(lab);
}
