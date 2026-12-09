//! Multiplexed Service logs (`legion logs -f service/<name>`) and off-node log
//! shipping (`Kind::LogSink`, DESIGN.md §6.15, TODO.MD item 18):
//!
//! - Live FreeBSD qualification test (`multiplexed_service_logs_and_logsink_work_live`):
//!   1. Starts a single-node Legion daemon and deploys a 2-replica Service
//!      `chatter` in namespace `logsink` (with label `app: chatter`) whose
//!      containers emit periodic unique lines (`tick-<n>-from-<hostname>`).
//!   2. Starts `legion logs -f service/chatter -n logsink --no-color --tail 5`
//!      in the background and verifies concurrent `[<task>/app]` output from
//!      both initial replicas with zero ANSI escape codes.
//!   3. Triggers a live rolling update (`legion restart chatter -n logsink`),
//!      waits for the replacement tasks to run, and verifies the SAME running
//!      `legion logs -f` process automatically follows and prints lines from
//!      the replacement replicas without dropping them.
//!   4. Verifies `legion logs -l app=chatter -n logsink --tail 3 --no-color
//!      --timestamps` emits RFC3339-timestamped `[<task>/app]` lines.
//!   5. Starts a local HTTP Loki receiver on loopback, applies a `LogSink`
//!      targeting it, and verifies structured Loki streams arrive with the
//!      expected labels (`namespace`, `service`, `container`, `stream`, `env`)
//!      and `LogSink.status.nodes["n1"].sent > 0`.
//!   6. Shuts down the Loki receiver (genuine connection refused), verifies
//!      `LogSink.status.nodes["n1"].errors > 0` with a non-empty `lastError`
//!      while the Service stays ready and `legion logs` still streams without
//!      stalling.
//!   7. Restarts the Loki receiver on the same port and verifies delivery
//!      resumes (`sent` increases, fresh batches arrive, and `lastError`
//!      clears).
//!   8. Cleans up namespace `logsink` with zero leftover tasks.

mod common;

use std::collections::HashSet;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpListener};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::Duration;

use common::{LEGION, Lab, wait};
use serde_json::Value;

const IMAGE: &str = "docker.io/library/alpine:3.21";
const NS: &str = "logsink";

/// Controllable loopback HTTP receiver capturing Grafana Loki push payloads.
struct MockLoki {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    thread: Option<thread::JoinHandle<()>>,
}

impl MockLoki {
    fn start(bind_addr: &str, payloads: Arc<Mutex<Vec<Value>>>) -> Self {
        let listener = TcpListener::bind(bind_addr)
            .unwrap_or_else(|e| panic!("bind mock Loki on {bind_addr}: {e}"));
        let addr = listener.local_addr().unwrap();
        listener.set_nonblocking(true).unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let stop_bg = stop.clone();
        let store = payloads.clone();
        let handle = thread::spawn(move || {
            while !stop_bg.load(Ordering::SeqCst) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let _ = stream.set_write_timeout(Some(Duration::from_secs(5)));
                        if let Some(body) = read_http_body(&mut stream)
                            && let Ok(json) = serde_json::from_slice::<Value>(&body)
                        {
                            store.lock().unwrap().push(json);
                        }
                        let _ = stream.write_all(
                            b"HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        );
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(25));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            addr,
            stop,
            thread: Some(handle),
        }
    }

    fn shutdown(&mut self) {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(h) = self.thread.take() {
            let _ = h.join();
        }
    }
}

impl Drop for MockLoki {
    fn drop(&mut self) {
        self.shutdown();
    }
}

fn read_http_body(stream: &mut std::net::TcpStream) -> Option<Vec<u8>> {
    let mut raw = Vec::new();
    let mut buf = [0u8; 4096];
    let mut header_end = None;
    let mut content_len = 0usize;
    loop {
        match stream.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                raw.extend_from_slice(&buf[..n]);
                if header_end.is_none()
                    && let Some(pos) = raw.windows(4).position(|w| w == b"\r\n\r\n")
                {
                    header_end = Some(pos + 4);
                    let head = String::from_utf8_lossy(&raw[..pos]);
                    for line in head.lines().skip(1) {
                        if let Some((k, v)) = line.split_once(':')
                            && k.eq_ignore_ascii_case("content-length")
                        {
                            content_len = v.trim().parse().unwrap_or(0);
                        }
                    }
                }
                if let Some(he) = header_end
                    && raw.len() >= he + content_len
                {
                    return Some(raw[he..he + content_len].to_vec());
                }
            }
            Err(_) => break,
        }
    }
    None
}

fn running_tasks(lab: &Lab, service: &str) -> HashSet<String> {
    lab.list("task", NS)
        .into_iter()
        .filter(|t| {
            t["spec"]["service"].as_str() == Some(service)
                && t["spec"]["desiredState"].as_str() == Some("running")
                && t["status"]["state"].as_str() == Some("running")
        })
        .filter_map(|t| t["metadata"]["name"].as_str().map(str::to_owned))
        .collect()
}

#[test]
#[ignore = "needs root, ZFS and nftables on Linux; see the module docs"]
fn multiplexed_service_logs_and_logsink_work_live() {
    let mut lab = Lab::local();
    let step = |what: &str| eprintln!("--- {what}");

    step("start single-node daemon and initialise");
    lab.start_host(&[]);
    lab.ok(&["init"]);

    step("deploy 2-replica chatter Service in namespace logsink");
    let manifest = lab.dir.join("chatter.yaml");
    std::fs::write(
        &manifest,
        format!(
            r#"apiVersion: legion/v1
kind: Namespace
metadata:
  name: {NS}
---
apiVersion: legion/v1
kind: Service
metadata:
  name: chatter
  namespace: {NS}
  labels:
    app: chatter
    tier: logtest
spec:
  replicas: 2
  pod:
    containers:
      - name: app
        image: {IMAGE}
        command:
          - /bin/sh
          - -c
          - 'i=0; while true; do i=$((i + 1)); echo "tick-$i-from-$(hostname)"; sleep 1; done'
"#
        ),
    )
    .unwrap();
    lab.ok(&["apply", "-f", manifest.to_str().unwrap()]);

    wait("chatter service has 2 ready replicas", 120, || {
        let raw = lab.ok(&["get", "service", "-n", NS, "chatter", "-o", "json"]);
        let v: Value = serde_json::from_str(&raw).expect("service json");
        v["status"]["ready"].as_u64() == Some(2) && running_tasks(&lab, "chatter").len() == 2
    });
    let initial_tasks = running_tasks(&lab, "chatter");
    assert_eq!(initial_tasks.len(), 2, "expected 2 initial running tasks");

    step("start `legion logs -f service/chatter --no-color` in background");
    let mut log_child = Command::new(LEGION)
        .args(["--server", &lab.server()])
        .arg("--identity")
        .arg(lab.admin())
        .args([
            "logs",
            "-f",
            "service/chatter",
            "-n",
            NS,
            "--no-color",
            "--tail",
            "5",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn legion logs -f");

    let captured_lines: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let lines_bg = captured_lines.clone();
    let child_stdout = log_child.stdout.take().unwrap();
    let reader_thread = thread::spawn(move || {
        let reader = BufReader::new(child_stdout);
        for line in reader.lines().map_while(Result::ok) {
            lines_bg.lock().unwrap().push(line);
        }
    });

    wait(
        "multiplexed logs stream lines from both initial replicas",
        30,
        || {
            let lines = captured_lines.lock().unwrap();
            initial_tasks.iter().all(|task| {
                let prefix = format!("[{task}/app] tick-");
                lines.iter().any(|l| l.starts_with(&prefix))
            })
        },
    );
    {
        let lines = captured_lines.lock().unwrap();
        assert!(
            lines.iter().all(|l| !l.contains('\x1b')),
            "--no-color must emit no ANSI escape codes"
        );
    }

    step(
        "trigger live rolling update (`legion restart chatter`) and verify follow picks up replacement tasks",
    );
    lab.ok(&["restart", "chatter", "-n", NS]);
    wait(
        "chatter rolling update completes with 2 brand-new running tasks",
        120,
        || {
            let now = running_tasks(&lab, "chatter");
            now.len() == 2 && now.is_disjoint(&initial_tasks)
        },
    );
    let new_tasks = running_tasks(&lab, "chatter");
    assert_eq!(new_tasks.len(), 2);
    assert!(new_tasks.is_disjoint(&initial_tasks));

    wait(
        "running `legion logs -f` receives lines from both replacement replicas",
        30,
        || {
            let lines = captured_lines.lock().unwrap();
            new_tasks.iter().all(|task| {
                let prefix = format!("[{task}/app] tick-");
                lines.iter().any(|l| l.starts_with(&prefix))
            })
        },
    );

    let _ = log_child.kill();
    let _ = log_child.wait();
    let _ = reader_thread.join();

    step("verify selector + --timestamps one-shot multiplexed logs");
    let sel_out = lab.ok(&[
        "logs",
        "-l",
        "app=chatter",
        "-l",
        "tier=logtest",
        "-n",
        NS,
        "--tail",
        "2",
        "--no-color",
        "--timestamps",
    ]);
    for task in &new_tasks {
        let needle = format!("Z [{task}/app] tick-");
        assert!(
            sel_out.contains(&needle),
            "expected timestamped selector line containing {needle:?}, got:\n{sel_out}"
        );
    }

    step("start local mock Loki receiver and apply LogSink");
    let loki_payloads = Arc::new(Mutex::new(Vec::new()));
    let mut loki = MockLoki::start("127.0.0.1:0", loki_payloads.clone());
    let loki_addr = loki.addr;
    let sink_yaml = lab.dir.join("logsink.yaml");
    std::fs::write(
        &sink_yaml,
        format!(
            r#"apiVersion: legion/v1
kind: LogSink
metadata:
  name: test-loki
  namespace: {NS}
spec:
  service: chatter
  loki:
    url: http://{loki_addr}/loki/api/v1/push
    labels:
      env: qualify
  buffer:
    maxMemoryBytes: 1Mi
    maxDiskBytes: 2Mi
    batchLines: 50
    flushInterval: 1s
"#
        ),
    )
    .unwrap();
    lab.ok(&["apply", "-f", sink_yaml.to_str().unwrap()]);

    let list_out = lab.ok(&["list", "logsink", "-n", NS]);
    assert!(
        list_out.contains("test-loki") && list_out.contains("loki"),
        "expected LogSink in table output:\n{list_out}"
    );

    wait(
        "mock Loki receiver receives structured chatter logs",
        30,
        || {
            let got = loki_payloads.lock().unwrap();
            got.iter().any(|payload| {
                payload["streams"].as_array().is_some_and(|streams| {
                    streams.iter().any(|s| {
                        s["stream"]["namespace"].as_str() == Some(NS)
                            && s["stream"]["service"].as_str() == Some("chatter")
                            && s["stream"]["container"].as_str() == Some("app")
                            && s["stream"]["stream"].as_str() == Some("stdout")
                            && s["stream"]["env"].as_str() == Some("qualify")
                            && s["values"].as_array().is_some_and(|vals| {
                                vals.iter().any(|v| {
                                    v[1].as_str().is_some_and(|line| line.contains("tick-"))
                                })
                            })
                    })
                })
            })
        },
    );

    wait("LogSink status reports sent > 0 on node n1", 30, || {
        let raw = lab.ok(&["get", "logsink", "-n", NS, "test-loki", "-o", "json"]);
        let v: Value = serde_json::from_str(&raw).expect("logsink json");
        let n1 = &v["status"]["nodes"]["n1"];
        n1["sent"].as_u64().unwrap_or(0) > 0 && n1["lastError"].as_str().unwrap_or("").is_empty()
    });

    step(
        "shut down mock Loki receiver and verify zero workload/CLI stall while errors are recorded",
    );
    loki.shutdown();

    wait(
        "LogSink status records delivery errors when receiver is down",
        30,
        || {
            let raw = lab.ok(&["get", "logsink", "-n", NS, "test-loki", "-o", "json"]);
            let v: Value = serde_json::from_str(&raw).expect("logsink json");
            let n1 = &v["status"]["nodes"]["n1"];
            n1["errors"].as_u64().unwrap_or(0) > 0
                && !n1["lastError"].as_str().unwrap_or("").is_empty()
        },
    );

    // Workload stays completely healthy and `legion logs` never stalls.
    let svc_raw = lab.ok(&["get", "service", "-n", NS, "chatter", "-o", "json"]);
    let svc_val: Value = serde_json::from_str(&svc_raw).unwrap();
    assert_eq!(
        svc_val["status"]["ready"].as_u64(),
        Some(2),
        "Service must stay ready while LogSink receiver is down"
    );
    let quick_logs = lab
        .legion_within(
            10,
            &[
                "logs",
                "service/chatter",
                "-n",
                NS,
                "--tail",
                "2",
                "--no-color",
            ],
        )
        .expect("legion logs must not stall while LogSink receiver is down");
    assert!(
        quick_logs.status.success()
            && String::from_utf8_lossy(&quick_logs.stdout).contains("tick-"),
        "expected fresh logs while sink is down"
    );

    step("restart mock Loki receiver on same port and verify delivery resumes cleanly");
    let before_restart_batches = loki_payloads.lock().unwrap().len();
    let before_restart_sent: u64 = {
        let raw = lab.ok(&["get", "logsink", "-n", NS, "test-loki", "-o", "json"]);
        let v: Value = serde_json::from_str(&raw).unwrap();
        v["status"]["nodes"]["n1"]["sent"].as_u64().unwrap_or(0)
    };
    let mut loki_resumed = MockLoki::start(&loki_addr.to_string(), loki_payloads.clone());

    wait(
        "mock Loki receiver receives fresh batches after restart",
        30,
        || loki_payloads.lock().unwrap().len() > before_restart_batches,
    );
    wait(
        "LogSink status clears lastError and advances sent counter",
        30,
        || {
            let raw = lab.ok(&["get", "logsink", "-n", NS, "test-loki", "-o", "json"]);
            let v: Value = serde_json::from_str(&raw).expect("logsink json");
            let n1 = &v["status"]["nodes"]["n1"];
            n1["sent"].as_u64().unwrap_or(0) > before_restart_sent
                && n1["lastError"].as_str().unwrap_or("").is_empty()
        },
    );
    loki_resumed.shutdown();

    step("clean up namespace and verify zero leftover tasks");
    lab.ok(&["delete", "namespace", NS, "--with-contents", "--yes"]);
    wait("zero tasks in namespace", 30, || {
        lab.list("task", NS).is_empty()
    });
}
