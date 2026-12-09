//! Auto-rollout on `Config`/`Secret` change and external / `age`-encrypted
//! `Secret`s on a live FreeBSD host (DESIGN.md §6.12, TODO.MD item 15):
//!
//! 1. Starts a single-node Legion host via `Lab::local()`.
//! 2. Exercises `legion secret age-keygen` and `legion secret encrypt` offline
//!    to generate an `age` keypair and ready-to-apply `Secret` YAML manifest.
//! 3. Syncs both the `age`-encrypted `Secret` and a live HTTP Vault KV v2
//!    external `Secret`, verifying `legion list secret` source & state columns.
//! 4. Deploys two real FreeBSD jail `Service`s (`svc-auto` with
//!    `update.rollOnDataChange: true` and `svc-static` with default `false`)
//!    consuming a `Config`, the `age` `Secret`, and the Vault `Secret`, and
//!    verifies all three materialize cleanly on pod `tmpfs`.
//! 5. Edits the `Config`: `svc-auto` automatically rolls to a new task with the
//!    updated value while `svc-static` keeps its original task untouched.
//! 6. Simulates a Vault HTTP 500 outage: verifies failure retention (last known
//!    good secret preserved, `svc-auto` stays running), `external-secret-sync-failed`
//!    alert raised, and recovery with a rotated value clears the alert and
//!    automatically rolls `svc-auto` to the new secret.
//! 7. Rotates the `age` ciphertext via `legion secret encrypt`: verifies
//!    leader re-decryption and automatic `svc-auto` rollout to the new plaintext.
//!
//! Ignored by default; run on a FreeBSD host as root:
//! ```sh
//! sudo LEGION_CLUSTER_LAB=/var/tmp/lextsec \
//!     target/debug/deps/data_rollout_external_secrets-<hash> --ignored --nocapture
//! ```

mod common;

use std::io::{BufRead, BufReader, Write};
use std::net::TcpListener;
use std::process::Command;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use common::{Lab, text, wait};

const IMAGE: &str = "docker.io/library/alpine:3.21";
const NS: &str = "extsec";

struct VaultState {
    fail: bool,
    value: String,
}

struct MockVault {
    addr: std::net::SocketAddr,
    state: Arc<Mutex<VaultState>>,
    stop: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl MockVault {
    fn start(initial: &str) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap();
        let state = Arc::new(Mutex::new(VaultState {
            fail: false,
            value: initial.to_owned(),
        }));
        let stop = Arc::new(AtomicBool::new(false));
        let st_bg = state.clone();
        let stop_bg = stop.clone();
        let thread = std::thread::spawn(move || {
            while !stop_bg.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((mut stream, _)) => {
                        let _ = stream.set_nonblocking(false);
                        let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
                        let mut reader = BufReader::new(stream.try_clone().unwrap());
                        let mut req_line = String::new();
                        if reader.read_line(&mut req_line).is_err() {
                            continue;
                        }
                        let path = req_line.split_whitespace().nth(1).unwrap_or("/");
                        let mut token = String::new();
                        loop {
                            let mut hdr = String::new();
                            if reader.read_line(&mut hdr).unwrap_or(0) == 0 {
                                break;
                            }
                            let trimmed = hdr.trim();
                            if trimmed.is_empty() {
                                break;
                            }
                            if let Some((k, v)) = trimmed.split_once(':')
                                && k.eq_ignore_ascii_case("x-vault-token")
                            {
                                token = v.trim().to_owned();
                            }
                        }
                        let (status, body) = if path != "/v1/secret/data/app" {
                            ("404 Not Found", r#"{"errors":["not found"]}"#.to_owned())
                        } else if token != "lab-vault-token" {
                            (
                                "403 Forbidden",
                                r#"{"errors":["permission denied"]}"#.to_owned(),
                            )
                        } else {
                            let g = st_bg.lock().unwrap();
                            if g.fail {
                                (
                                    "500 Internal Server Error",
                                    r#"{"errors":["vault sealed"]}"#.to_owned(),
                                )
                            } else {
                                (
                                    "200 OK",
                                    serde_json::json!({
                                        "data": {
                                            "data": { "token": g.value },
                                            "metadata": { "version": 1 }
                                        }
                                    })
                                    .to_string(),
                                )
                            }
                        };
                        let resp = format!(
                            "HTTP/1.0 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\n\r\n{body}",
                            body.len()
                        );
                        let _ = stream.write_all(resp.as_bytes());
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
            state,
            stop,
            thread: Some(thread),
        }
    }

    fn url(&self) -> String {
        format!("http://{}", self.addr)
    }

    fn set(&self, fail: bool, value: &str) {
        let mut g = self.state.lock().unwrap();
        g.fail = fail;
        g.value = value.to_owned();
    }
}

impl Drop for MockVault {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        if let Some(t) = self.thread.take() {
            let _ = t.join();
        }
    }
}

fn apply_yaml(lab: &Lab, file_name: &str, yaml: &str) {
    let p = lab.dir.join(file_name);
    std::fs::write(&p, yaml).unwrap();
    lab.ok(&["apply", "-f", p.to_str().unwrap()]);
}

fn running_task(lab: &Lab, service: &str) -> Option<(String, String, Option<String>)> {
    lab.list("tasks", NS).into_iter().find_map(|t| {
        let svc = t["spec"]["service"].as_str()?;
        let state = t["status"]["state"].as_str()?;
        if svc == service && state == "running" {
            let name = t["metadata"]["name"].as_str()?.to_owned();
            let uid = t["metadata"]["uid"].as_str()?.to_owned();
            let digest = t["metadata"]["labels"]["legion.data-digest"]
                .as_str()
                .map(str::to_owned);
            Some((name, uid, digest))
        } else {
            None
        }
    })
}

fn wait_running_task(
    lab: &Lab,
    service: &str,
    exclude: Option<&str>,
) -> (String, String, Option<String>) {
    let mut found = None;
    wait(
        &format!("running task for {service} (excluding {exclude:?})"),
        120,
        || {
            if let Some((name, uid, digest)) = running_task(lab, service)
                && exclude != Some(name.as_str())
            {
                found = Some((name, uid, digest));
                return true;
            }
            false
        },
    );
    found.unwrap()
}

fn exec_read(lab: &Lab, task: &str, cmd: &str) -> String {
    let deadline = Instant::now() + Duration::from_secs(30);
    let mut last_err = String::new();
    while Instant::now() < deadline {
        if let Some(out) =
            lab.legion_within(10, &["exec", "-n", NS, task, "--", "/bin/sh", "-c", cmd])
        {
            if out.status.success() {
                return text(&out.stdout).trim().to_owned();
            }
            last_err = format!("stdout={} stderr={}", text(&out.stdout), text(&out.stderr));
        }
        std::thread::sleep(Duration::from_millis(500));
    }
    panic!("exec in {task} ({cmd}) failed: {last_err}");
}

#[test]
#[ignore = "needs root, ZFS and nftables on Linux; see the module docs"]
fn auto_rollout_age_and_vault_external_secrets_work_live() {
    let mut lab = Lab::local();
    let step = |what: &str| eprintln!("--- {what}");

    step("start single-node daemon and initialise");
    lab.start_host(&[]);
    lab.ok(&["init"]);
    apply_yaml(
        &lab,
        "ns.yaml",
        &format!("apiVersion: legion/v1\nkind: Namespace\nmetadata: {{ name: {NS} }}\n"),
    );

    step("start mock Vault KV v2 server and generate age keypair via CLI");
    let vault = MockVault::start("vault-v1");
    let keygen_out = lab.ok(&["secret", "age-keygen"]);
    let age_pub = keygen_out
        .lines()
        .find_map(|l| l.strip_prefix("# public key: "))
        .expect("age-keygen prints public key")
        .trim()
        .to_owned();
    let age_priv = keygen_out
        .lines()
        .find(|l| l.starts_with("AGE-SECRET-KEY-1"))
        .expect("age-keygen prints private key")
        .trim()
        .to_owned();

    step("apply Config, age keySecret, age-encrypted Secret (via CLI encrypt), and Vault Secret");
    apply_yaml(
        &lab,
        "cfg-v1.yaml",
        &format!(
            "apiVersion: legion/v1\nkind: Config\nmetadata: {{ name: app-cfg, namespace: {NS} }}\nspec:\n  text: cfg-v1\n"
        ),
    );
    apply_yaml(
        &lab,
        "auth-secrets.yaml",
        &format!(
            "apiVersion: legion/v1\nkind: Secret\nmetadata: {{ name: age-key, namespace: {NS} }}\nspec:\n  text: {age_priv}\n---\napiVersion: legion/v1\nkind: Secret\nmetadata: {{ name: vault-token, namespace: {NS} }}\nspec:\n  text: lab-vault-token\n"
        ),
    );
    let age_yaml_v1 = lab.ok(&[
        "secret",
        "encrypt",
        "--recipient",
        &age_pub,
        "--text",
        "age-v1",
        "--name",
        "age-secret",
        "-n",
        NS,
        "--key-secret",
        "age-key",
    ]);
    apply_yaml(&lab, "age-v1.yaml", &age_yaml_v1);
    apply_yaml(
        &lab,
        "vault-secret.yaml",
        &format!(
            "apiVersion: legion/v1\nkind: Secret\nmetadata: {{ name: vault-secret, namespace: {NS} }}\nspec:\n  external:\n    refreshInterval: 60s\n    vault:\n      addr: {}\n      path: secret/data/app\n      key: token\n      authSecret: vault-token\n",
            vault.url()
        ),
    );

    step("wait for both external secrets to reach synced state and verify list output");
    wait("external secrets synced", 30, || {
        let out = lab.ok(&["list", "secret", "-n", NS]);
        out.contains("age-secret")
            && out.contains("vault-secret")
            && out
                .lines()
                .any(|l| l.contains("age-secret") && l.contains("age") && l.contains("synced"))
            && out
                .lines()
                .any(|l| l.contains("vault-secret") && l.contains("vault") && l.contains("synced"))
            && out
                .lines()
                .any(|l| l.contains("age-key") && l.contains("static"))
    });

    step("deploy svc-auto (rollOnDataChange: true) and svc-static (default false)");
    let make_svc = |name: &str, roll: bool| {
        format!(
            r#"apiVersion: legion/v1
kind: Service
metadata: {{ name: {name}, namespace: {NS} }}
spec:
  replicas: 1
  update:
    parallelism: 1
    delay: 0s
    monitor: 0s
    order: stop-first
    rollOnDataChange: {roll}
  pod:
    containers:
      - name: app
        image: {IMAGE}
        command: ["/bin/sh", "-c", "trap 'exit 0' TERM INT; while :; do sleep 1; done"]
        configs:
          - name: app-cfg
            target: /etc/app.cfg
        secrets:
          - name: age-secret
            target: /run/secrets/age-secret
          - name: vault-secret
            target: /run/secrets/vault-secret
"#
        )
    };
    apply_yaml(&lab, "svc-auto.yaml", &make_svc("svc-auto", true));
    apply_yaml(&lab, "svc-static.yaml", &make_svc("svc-static", false));

    let (auto_t1, auto_uid1, d1) = wait_running_task(&lab, "svc-auto", None);
    let d1 = d1.expect("svc-auto task carries legion.data-digest");
    let (static_t1, _, static_d) = wait_running_task(&lab, "svc-static", None);
    assert!(
        static_d.is_none(),
        "svc-static must not stamp legion.data-digest"
    );

    step("verify initial Config, age Secret, and Vault Secret mounted inside live jails on tmpfs");
    let read_all = "printf '%s|%s|%s' \"$(cat /etc/app.cfg)\" \"$(cat /run/secrets/age-secret)\" \"$(cat /run/secrets/vault-secret)\"";
    assert_eq!(
        exec_read(&lab, &auto_t1, read_all),
        "cfg-v1|age-v1|vault-v1"
    );
    assert_eq!(
        exec_read(&lab, &static_t1, read_all),
        "cfg-v1|age-v1|vault-v1"
    );
    let host_mounts = text(&Command::new("mount").output().unwrap().stdout);
    assert!(
        host_mounts
            .lines()
            .any(|l| l.contains(&auto_uid1) && l.contains("tmpfs")),
        "task secrets must live on host tmpfs for uid {auto_uid1}; mounts:\n{host_mounts}"
    );

    step("edit Config app-cfg -> cfg-v2: svc-auto rolls automatically, svc-static stays untouched");
    apply_yaml(
        &lab,
        "cfg-v2.yaml",
        &format!(
            "apiVersion: legion/v1\nkind: Config\nmetadata: {{ name: app-cfg, namespace: {NS} }}\nspec:\n  text: cfg-v2\n"
        ),
    );
    let (auto_t2, _, d2) = wait_running_task(&lab, "svc-auto", Some(&auto_t1));
    let d2 = d2.expect("new svc-auto task carries updated digest");
    assert_ne!(d1, d2, "digest must change after Config edit");
    assert_eq!(
        exec_read(&lab, &auto_t2, read_all),
        "cfg-v2|age-v1|vault-v1"
    );
    assert_eq!(
        running_task(&lab, "svc-static")
            .map(|(n, _, _)| n)
            .as_deref(),
        Some(static_t1.as_str()),
        "svc-static must not roll on Config edit"
    );

    step("simulate Vault HTTP 500 outage: retain last good value + raise alert + no rollout");
    vault.set(true, "vault-v1");
    let failed_sync = lab.legion(
        &[
            "secret",
            "sync",
            "vault-secret",
            "-n",
            NS,
            "--wait",
            "--timeout",
            "15s",
        ],
        &[],
    );
    assert!(
        !failed_sync.status.success(),
        "sync during Vault 500 should fail; stdout={} stderr={}",
        text(&failed_sync.stdout),
        text(&failed_sync.stderr)
    );
    wait("external-secret-sync-failed alert raised", 20, || {
        let out = lab.ok(&["alerts", "-n", NS]);
        out.contains("external-secret-sync-failed") && out.contains("vault-secret")
    });
    // Task still running untouched with retained value!
    assert_eq!(
        running_task(&lab, "svc-auto").map(|(n, _, _)| n).as_deref(),
        Some(auto_t2.as_str())
    );
    assert_eq!(
        exec_read(&lab, &auto_t2, read_all),
        "cfg-v2|age-v1|vault-v1"
    );

    step("recover Vault with vault-v2: alert clears and svc-auto rolls automatically");
    vault.set(false, "vault-v2");
    lab.ok(&[
        "secret",
        "sync",
        "vault-secret",
        "-n",
        NS,
        "--wait",
        "--timeout",
        "15s",
    ]);
    wait("external-secret-sync-failed alert cleared", 20, || {
        let out = lab.ok(&["alerts", "-n", NS]);
        !out.contains("external-secret-sync-failed")
    });
    let (auto_t3, _, d3) = wait_running_task(&lab, "svc-auto", Some(&auto_t2));
    let d3 = d3.expect("digest present after Vault rotation");
    assert_ne!(d2, d3);
    assert_eq!(
        exec_read(&lab, &auto_t3, read_all),
        "cfg-v2|age-v1|vault-v2"
    );

    step("rotate age ciphertext to age-v2 via CLI encrypt: svc-auto rolls automatically");
    let age_yaml_v2 = lab.ok(&[
        "secret",
        "encrypt",
        "--recipient",
        &age_pub,
        "--text",
        "age-v2",
        "--name",
        "age-secret",
        "-n",
        NS,
        "--key-secret",
        "age-key",
    ]);
    apply_yaml(&lab, "age-v2.yaml", &age_yaml_v2);
    let (auto_t4, _, d4) = wait_running_task(&lab, "svc-auto", Some(&auto_t3));
    let d4 = d4.expect("digest present after age rotation");
    assert_ne!(d3, d4);
    assert_eq!(
        exec_read(&lab, &auto_t4, read_all),
        "cfg-v2|age-v2|vault-v2"
    );
    assert_eq!(
        running_task(&lab, "svc-static")
            .map(|(n, _, _)| n)
            .as_deref(),
        Some(static_t1.as_str()),
        "svc-static remained on its initial task throughout"
    );

    step("clean up namespace and verify zero leftover tasks");
    lab.ok(&["delete", "namespace", NS, "--with-contents", "--yes"]);
    wait("all extsec tasks removed", 60, || {
        lab.list("tasks", NS).is_empty()
    });
}
