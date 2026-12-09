//! The web console on three nodes (CONSOLE.md, phases 1 to 6), in a real
//! browser: a headless desktop Chrome signs in as a user who may only look, a
//! user who may change a namespace and the cluster admin, and does through
//! the console's pages what each phase's "done when" asks.
//!
//! - Phase 1: the viewer sees only their namespace, a change made with the
//!   CLI shows in an open page within a second, and no page offers them an
//!   action: every button is disabled, saying why.
//! - Phase 2: the editor deploys from pasted YAML (shown as changes
//!   first), scales, rolls out a new image and rolls back, reads a task's
//!   logs and types in its terminal; each of these is in `legion audit`.
//! - Phase 3: the admin takes a node out for maintenance and back, loses a
//!   node and restores its Volume from a backup downloaded in the console
//!   onto another, and rotates the CA, watching every node move to it.
//! - Phase 4: a crash-looping task and a node going down each raise an
//!   alert in the open console within 30 s, leading to the cause; a lost
//!   Volume raises its own; a service's logs are searched across its tasks.
//! - Phase 5: the editor deploys from an image with the form, saves a
//!   compose file as a template and deploys it from the catalog with its
//!   variable set, and sees both healthy in the topology.
//! - Phase 6: the admin names the cluster and sets a banner, which the
//!   editor's pages show, titled by page and cluster; the keyboard reaches
//!   the skip link first and moves along an object's tabs with the arrows;
//!   a plugin in team-a is listed, sandboxed, and reads through the console
//!   as the editor; every page passes axe's WCAG 2.2 A and AA rules
//!   (`LEGION_AXE` names axe-core's `axe.min.js`).
//!
//! `the_console_spans_two_clusters_by_single_sign_on` is phase 6's "done
//! when": two clusters, each its own console, a user signing in to both
//! with one identity provider and seeing, in each, her group's access in
//! both.
//!
//! It drives real daemons, so it is ignored by default and run on the lab
//! of `tests/common` (see there), as root, with `LEGION_BROWSER` naming
//! the lab's desktop browser (tests/common/browser.rs): this host is the manager n1 and serves the console, the first
//! VM the worker n2, the second the manager n3.

#![cfg(unix)]

mod common;

use std::path::PathBuf;
use std::process::Command;
use std::time::{Duration, Instant};

use common::browser::Browser;
use common::{Lab, STOP, text, wait};
use serde_json::Value;

const IMAGE: &str = "docker.io/freebsd/freebsd-notoolchain:15.1";
const NEXT: &str = "docker.io/freebsd/freebsd-runtime:15.1";

/// What the editor deploys: a service that writes to its log, and one task
/// keeping a Volume on the node labelled `disk=kept`.
fn app() -> String {
    format!(
        r#"apiVersion: legion/v1
kind: Service
metadata: {{ name: hello, namespace: team-a }}
spec:
  replicas: 2
  pod:
    containers:
      - name: c
        image: {IMAGE}
        command: [/bin/sh, -c, "while :; do echo tick; sleep 1; done"]
---
apiVersion: legion/v1
kind: Service
metadata: {{ name: keeper, namespace: team-a }}
spec:
  mode: stateful
  replicas: 1
  placement: {{ constraints: ["node.labels.disk == kept"] }}
  pod:
    containers:
      - name: c
        image: {IMAGE}
        command: [/bin/sleep, "86400"]
        volumeMounts: [{{ name: data, path: /data }}]
    volumes: [{{ name: data, claim: {{ size: 64Mi }} }}]
"#
    )
}

struct Console {
    lab: Lab,
    url: String,
}

impl Console {
    /// A browser signed in with the credentials in `identity`, by the link
    /// `legion console login` prints, its profile in the lab directory.
    fn sign_in(&self, who: &str, identity: &std::path::Path) -> Browser {
        let mut b = Browser::start(&self.lab.dir.join(format!("browser-{who}")));
        let out = self
            .lab
            .ok_as(identity, &["console", "login", "--url", &self.url]);
        let link = out
            .split_whitespace()
            .find(|w| w.starts_with("https://"))
            .unwrap_or_else(|| panic!("a sign-in link in {out:?}"))
            .to_owned();
        b.goto(&link);
        b.shows("Sign out", 30);
        b
    }

    fn page(&self, b: &mut Browser, path: &str) {
        b.goto(&format!("{}{path}", self.url));
    }

    /// One object as the admin sees it.
    fn get(&self, kind: &str, ns: &str, name: &str) -> Value {
        let mut args = vec!["get", kind, name, "-o", "json"];
        if !ns.is_empty() {
            args.extend(["-n", ns]);
        }
        serde_json::from_str(&self.lab.ok(&args)).unwrap()
    }

    /// `hello` has as many running tasks as it asks for, all ready, and with
    /// `current` all of its current spec. A scale makes a new generation
    /// without replacing the tasks running, so only a rollout asks that.
    fn hello_settled(&self, current: bool) -> bool {
        let s = self.get("service", "team-a", "hello");
        let generation = s["metadata"]["generation"].as_u64().unwrap_or(0);
        let replicas = s["spec"]["replicas"].as_u64().unwrap_or(0);
        let tasks: Vec<Value> = self
            .lab
            .list("tasks", "team-a")
            .into_iter()
            .filter(|t| {
                t["spec"]["service"] == "hello"
                    && t["spec"]["desiredState"] == "running"
                    && t["status"]["state"] == "running"
            })
            .collect();
        tasks.len() as u64 == replicas
            && (!current
                || tasks
                    .iter()
                    .all(|t| t["spec"]["serviceGeneration"].as_u64() == Some(generation)))
            && s["status"]["ready"].as_u64() == Some(replicas)
    }

    fn image(&self) -> String {
        self.get("service", "team-a", "hello")["spec"]["pod"]["containers"][0]["image"]
            .as_str()
            .unwrap_or_default()
            .to_owned()
    }

    /// The running task of a service, by name.
    fn task_of(&self, service: &str) -> Option<(String, String)> {
        self.lab
            .list("tasks", "team-a")
            .into_iter()
            .find(|t| {
                t["spec"]["service"] == service
                    && t["spec"]["desiredState"] == "running"
                    && t["status"]["state"] == "running"
            })
            .map(|t| {
                (
                    t["metadata"]["name"].as_str().unwrap().to_owned(),
                    t["spec"]["node"].as_str().unwrap().to_owned(),
                )
            })
    }
}

/// Every button on the page that changes something (not tabs, nor those
/// marked `data-look` that only open a view) is disabled, with a title
/// saying why; there is at least one.
fn all_disabled(b: &mut Browser) -> Vec<(String, bool, String)> {
    let v = b.eval(
        "[...document.querySelectorAll('main button:not([data-look])')].filter(H.shown)
           .filter((e) => e.getAttribute('role') !== 'tab')
           .map((e) => [e.innerText.trim(), !e.disabled, e.title ?? ''])",
    );
    v.as_array()
        .unwrap()
        .iter()
        .map(|a| {
            (
                a[0].as_str().unwrap_or("").to_owned(),
                a[1] == Value::Bool(true),
                a[2].as_str().unwrap_or("").to_owned(),
            )
        })
        .collect()
}

fn assert_read_only(b: &mut Browser, page: &str) {
    // The actions come with the object, after the page's title.
    b.until(&format!("{page}: buttons to check"), 30, |b| {
        !all_disabled(b).is_empty()
    });
    let buttons = all_disabled(b);
    for (t, enabled, title) in &buttons {
        assert!(!enabled, "{page}: {t:?} may be pressed by a viewer");
        assert!(!title.is_empty(), "{page}: {t:?} says why it is disabled");
    }
    assert!(
        b.text().contains("Read only:"),
        "{page}: says it is read only"
    );
}

/// A key pressed and let go, as the keyboard would.
fn key(b: &mut Browser, key: &str, code: u32) {
    for kind in ["rawKeyDown", "keyUp"] {
        b.page(
            "Input.dispatchKeyEvent",
            serde_json::json!({
                "type": kind, "key": key, "code": key,
                "windowsVirtualKeyCode": code, "nativeVirtualKeyCode": code,
            }),
        );
    }
}

#[test]
#[ignore = "needs root, ZFS on FreeBSD, two more nodes and the lab browser; see the module docs"]
fn the_console_runs_the_cluster() {
    let mut lab = Lab::from_env();
    let step = |what: &str| eprintln!("--- {what}");
    let listen = format!("{}:7480", lab.host);
    let url = format!("https://{listen}");

    step("three nodes, the console on n1; two namespaces, a viewer and an editor of one");
    lab.three_nodes(&["--console-listen", &listen]);
    let setup = lab.dir.join("setup.yaml");
    std::fs::write(
        &setup,
        "apiVersion: legion/v1
kind: Namespace
metadata: { name: team-a }
---
apiVersion: legion/v1
kind: Namespace
metadata: { name: team-b }
---
apiVersion: legion/v1
kind: Config
metadata: { name: hidden, namespace: team-b }
spec: { text: team-b's }
",
    )
    .unwrap();
    lab.ok(&["apply", "-f", setup.to_str().unwrap()]);
    lab.ok(&["node", "label", "n2", "disk=kept"]);
    let pem = |who: &str| -> PathBuf { lab.dir.join(format!("{who}.pem")) };
    let (vera, ed) = (pem("vera"), pem("ed"));
    lab.ok(&[
        "user",
        "create",
        "vera",
        "--role",
        "view",
        "-n",
        "team-a",
        "-o",
        vera.to_str().unwrap(),
    ]);
    lab.ok(&[
        "user",
        "create",
        "ed",
        "--role",
        "edit",
        "-n",
        "team-a",
        "-o",
        ed.to_str().unwrap(),
    ]);
    let c = Console { lab, url };

    // --- Phase 1 -------------------------------------------------------
    step("phase 1: the viewer signs in and sees only team-a");
    let mut v = c.sign_in("vera", &vera);
    let choices =
        v.eval("[...document.querySelectorAll('label.ns-picker option')].map((o) => o.value)");
    assert_eq!(
        choices,
        serde_json::json!(["", "team-a"]),
        "the namespaces offered"
    );
    c.page(&mut v, "/k/Config");
    v.shows("Configs", 30);
    std::thread::sleep(Duration::from_secs(2));
    assert!(!v.text().contains("hidden"), "team-b's Config is not shown");

    step("phase 1: a change made with the CLI shows in the open page within a second");
    let greeting = c.lab.dir.join("greeting.yaml");
    std::fs::write(
        &greeting,
        "apiVersion: legion/v1\nkind: Config\nmetadata: { name: greeting, namespace: team-a }\nspec: { text: hello }\n",
    )
    .unwrap();
    c.lab.ok(&["apply", "-f", greeting.to_str().unwrap()]);
    let applied = Instant::now();
    v.until("the new Config listed", 5, |b| {
        b.text().contains("greeting")
    });
    let shown = applied.elapsed();
    eprintln!("shown {} ms after the CLI returned", shown.as_millis());
    assert!(
        shown <= Duration::from_secs(1),
        "shown within a second: {shown:?}"
    );

    step("phase 1: no page offers the viewer an action");
    c.page(&mut v, "/k/Config/team-a/greeting");
    v.shows("greeting", 30);
    assert_read_only(&mut v, "a Config");
    c.page(&mut v, "/apply");
    v.fill("YAML", "kind: Config");
    assert_read_only(&mut v, "Apply YAML");

    // --- Phase 2 -------------------------------------------------------
    step("phase 2: the editor deploys from pasted YAML, its changes shown first");
    let mut e = c.sign_in("ed", &ed);
    c.page(&mut e, "/apply");
    e.fill("YAML", &app());
    e.click("Show changes");
    e.shows("Service/team-a/hello: would be created", 30);
    e.shows("Service/team-a/keeper: would be created", 30);
    assert!(
        c.lab.list("services", "team-a").is_empty(),
        "a dry run writes nothing"
    );
    e.click("Apply");
    e.shows("Service/team-a/hello: created, version", 30);
    e.shows("Service/team-a/keeper: created, version", 30);
    wait("hello's two tasks", 300, || c.hello_settled(true));
    c.lab.wait_or_report("keeper's task on n2", 300, || {
        c.task_of("keeper").is_some_and(|(_, n)| n == "n2")
    });

    step("phase 2: scaled to three");
    c.page(&mut e, "/k/Service/team-a/hello");
    e.shows("Scale", 30);
    e.fill("Replicas", "3");
    e.click("Scale");
    e.shows("hello scaled to 3", 30);
    wait("three tasks", 300, || {
        c.get("service", "team-a", "hello")["spec"]["replicas"] == 3 && c.hello_settled(false)
    });

    step("phase 2: a new image rolled out, and the rollout followed");
    e.click("Rollout");
    e.fill("New image for c", NEXT);
    e.click("Roll out");
    wait("the new image on every task", 600, || {
        c.image() == NEXT && c.hello_settled(true)
    });
    e.shows("completed", 60);

    step("phase 2: rolled back");
    e.click("Details");
    e.click("Roll back");
    wait("the image before", 600, || {
        c.image() == IMAGE && c.hello_settled(true)
    });

    step("phase 2: restarted: new tasks, the same image");
    let hello_tasks = || -> std::collections::BTreeSet<String> {
        c.lab
            .list("tasks", "team-a")
            .iter()
            .filter(|t| t["spec"]["service"] == "hello" && t["spec"]["desiredState"] == "running")
            .filter_map(|t| t["metadata"]["name"].as_str().map(str::to_owned))
            .collect()
    };
    let before = hello_tasks();
    e.click("Restart");
    e.shows("team-a/hello restarting", 30);
    wait("hello's tasks all new", 600, || {
        let now = hello_tasks();
        now.is_disjoint(&before) && c.image() == IMAGE && c.hello_settled(true)
    });
    step("phase 2: hello's events: the restart, its new tasks made and running");
    c.page(&mut e, "/k/Service/team-a/hello?tab=events");
    e.shows("Changed", 30);
    e.shows("Created", 30);
    e.shows("Running", 30);

    step("phase 2: a task's logs");
    let (task, _) = c.task_of("hello").expect("a hello task");
    c.page(&mut e, &format!("/k/Task/team-a/{task}"));
    e.click("Logs");
    e.shows("tick", 60);

    step("phase 2: a terminal in keeper's task, writing to its Volume");
    let (keeper, _) = c.task_of("keeper").expect("keeper's task");
    c.page(&mut e, &format!("/k/Task/team-a/{keeper}"));
    e.click("Console");
    e.fill("Command", "/bin/sh");
    e.click("Open");
    e.until("the terminal", 30, |b| {
        b.eval("!!document.querySelector('.xterm-helper-textarea')") == Value::Bool(true)
    });
    std::thread::sleep(Duration::from_secs(2));
    e.eval("document.querySelector('.xterm-helper-textarea').focus()");
    e.type_line("echo console-$((6*7)) > /data/kept; cat /data/kept");
    e.until("the command's output", 30, |b| {
        b.eval("document.querySelector('.xterm-rows')?.innerText ?? ''")
            .as_str()
            .is_some_and(|t| t.contains("console-42"))
    });
    let kept = c
        .lab
        .ok(&["exec", "keeper", "-n", "team-a", "--", "cat", "/data/kept"]);
    assert_eq!(kept.trim(), "console-42", "written through the terminal");

    step("phase 2: every action is in legion audit, as the editor");
    wait("the editor's actions audited", 60, || {
        let out = c.lab.ok(&["audit", "--actor", "ed", "-o", "json"]);
        let events: Vec<Value> = serde_json::from_str(&out).unwrap_or_default();
        let n = |a: &str| events.iter().filter(|e| e["action"] == a).count();
        // Two deployed, scaled, rolled out, rolled back; a terminal.
        n("apply") >= 5 && n("exec") >= 1 && n("logs") >= 1
    });

    step("phase 2: the viewer sees the service's buttons disabled, saying why");
    c.page(&mut v, "/k/Service/team-a/hello");
    v.shows("Scale", 30);
    assert_read_only(&mut v, "a Service");
    let (enabled, why) = v.button("Scale").expect("a Scale button");
    assert!(!enabled && why.contains("view"), "Scale: {why}");
    // A task's shell is exec: the viewer may dock its logs, not a shell.
    let (task, _) = c.task_of("hello").expect("a running hello task");
    c.page(&mut v, &format!("/k/Task/team-a/{task}"));
    v.shows("Keep a shell open", 30);
    assert_read_only(&mut v, "a Task");
    let (enabled, why) = v
        .button("Keep a shell open")
        .expect("a Keep a shell open button");
    assert!(!enabled && why.contains("view"), "Keep a shell open: {why}");
    drop(v);
    drop(e);

    // --- Phase 3 -------------------------------------------------------
    step("phase 3: the admin takes n3 out for maintenance and back");
    let mut a = c.sign_in("admin", &c.lab.admin());
    c.page(&mut a, "/k/Node/_/n3");
    a.click("Drain");
    wait("n3 drained", 300, || {
        c.get("node", "", "n3")["spec"]["availability"] == "drain"
            && !c.lab.placed("team-a", "hello").iter().any(|n| n == "n3")
            && c.hello_settled(false)
    });
    // Phase 10: the workbench's bar, always there, says the drain as it
    // runs or as it ended, and opens on the Activity tab listing it.
    let bar = "document.querySelector('.wb-status')?.textContent ?? ''";
    a.until("the bar says the drain", 60, |b| {
        b.eval(bar)
            .as_str()
            .unwrap_or_default()
            .contains("drain node n3")
    });
    a.eval("document.querySelector('.wb-status-open').click()");
    a.until("the Activity tab lists the drain", 30, |b| {
        let rows = b.eval(
            "[...document.querySelectorAll('[data-op]')].map(r => r.textContent).join('\\n')",
        );
        let rows = rows.as_str().unwrap_or_default();
        rows.contains("drain node n3") && (rows.contains("succeeded") || rows.contains("running"))
    });
    // Folded away again, as the steps after it expect.
    a.eval("document.querySelector('.wb-status-open').click()");
    a.click("Activate");
    wait("n3 active", 60, || {
        c.get("node", "", "n3")["spec"]["availability"] == "active"
    });

    // --- Phase 11 ------------------------------------------------------
    step(
        "phase 11: a drain of n2 would strand keeper's Volume: the dialog says so and holds; the CLI refuses it alike",
    );
    c.page(&mut a, "/k/Node/_/n2");
    a.click("Drain");
    let found = a.confirmation_check().expect("the drain checked first");
    eprintln!("the dialog: {found}");
    assert!(
        found.contains("Volume team-a/data-keeper-0: stays on n2: no node takes it")
            && found.contains("It would not complete"),
        "{found}"
    );
    let go = a.eval("document.querySelector('dialog.confirm[open] button[type=submit]').disabled");
    assert_eq!(
        go,
        serde_json::json!(true),
        "the drain may not be confirmed"
    );
    // Enter in the dialog does not take it either: it closes, and that is all.
    a.eval("document.querySelector('dialog.confirm[open] form').requestSubmit()");
    a.until("the dialog closed", 10, |b| {
        b.eval("!document.querySelector('dialog.confirm[open]')") == serde_json::json!(true)
    });
    assert_eq!(c.get("node", "", "n2")["spec"]["availability"], "active");
    let out = c.lab.legion(&["node", "drain", "n2", "--dry-run"], &[]);
    let said = text(&out.stdout);
    assert_eq!(out.status.code(), Some(1), "the dry run blocks: {said}");
    assert!(
        said.contains("BLOCKS (stranded): Volume team-a/data-keeper-0: stays on n2"),
        "{said}"
    );
    let out = c.lab.legion(&["node", "drain", "n2"], &[]);
    assert!(!out.status.success(), "refused: {}", text(&out.stdout));
    assert!(
        text(&out.stderr).contains("refused (--force to go ahead anyway)"),
        "{}",
        text(&out.stderr)
    );
    assert_eq!(c.get("node", "", "n2")["spec"]["availability"], "active");
    eprintln!("the CLI: {}", text(&out.stderr).trim());

    step("phase 3: keeper's Volume backed up from the console");
    let volume = "data-keeper-0";
    c.page(&mut a, &format!("/k/Volume/team-a/{volume}"));
    a.click("Data");
    a.eval("H.button('Download a backup').click()");
    let backup = a.downloaded(300);
    eprintln!(
        "backup {} ({} bytes)",
        backup.display(),
        backup.metadata().unwrap().len()
    );

    // --- Phase 4 -------------------------------------------------------
    step("phase 4: a crash-looping task raises an alert in the open console, leading to it");
    c.page(&mut a, "/alerts");
    a.shows("Alerts", 30);
    let crasher = c.lab.dir.join("crasher.yaml");
    std::fs::write(
        &crasher,
        format!(
            "apiVersion: legion/v1
kind: Service
metadata: {{ name: crasher, namespace: team-a }}
spec:
  replicas: 1
  placement: {{ constraints: [\"node.name != n2\"] }}
  pod:
    restartPolicy: {{ delay: 1s }}
    containers:
      - name: c
        image: {IMAGE}
        command: [/bin/sh, -c, \"echo crashing; exit 1\"]
"
        ),
    )
    .unwrap();
    c.lab.ok(&["apply", "-f", crasher.to_str().unwrap()]);
    let restarted = |n: u64| {
        c.lab.list("tasks", "team-a").iter().any(|t| {
            t["spec"]["service"] == "crasher" && t["status"]["restarts"].as_u64() >= Some(n)
        })
    };
    wait("crasher restarting", 300, || restarted(3));
    let looping = Instant::now();
    a.until("the crash loop shown", 30, |b| {
        b.text().contains("crash-loop")
    });
    eprintln!(
        "crash loop shown {} ms after its third restart",
        looping.elapsed().as_millis()
    );
    a.eval(
        "[...document.querySelectorAll('tr.alert a')]
           .find((l) => l.innerText.includes('Task/crasher')).click()",
    );
    a.shows("exited with 1", 30);
    c.lab.ok(&["delete", "service", "crasher", "-n", "team-a"]);
    c.page(&mut a, "/alerts");
    a.until("the crash loop gone with its task", 120, |b| {
        !b.text().contains("crash-loop")
    });

    step("phase 4: hello's logs searched across its tasks over the last hour");
    c.page(&mut a, "/k/Service/team-a/hello");
    a.click("Logs");
    a.fill("Search text", "TICK");
    a.click("Search");
    a.until("lines from more than one task", 120, |b| {
        b.eval(
            "new Set([...document.querySelectorAll('table.found tbody tr td:nth-child(2)')]
               .map((td) => td.innerText)).size",
        )
        .as_u64()
            >= Some(2)
    });
    assert!(!a.text().contains("Not searched"), "{}", a.text());

    // --- Phase 5 -------------------------------------------------------
    step("phase 5: the editor deploys from an image with the form, its YAML shown first");
    let mut e = c.sign_in("ed-5", &ed);
    c.page(&mut e, "/deploy");
    e.fill("Name", "formed");
    e.fill("Namespace", "team-a");
    e.fill("Image", IMAGE);
    e.fill(
        "Command",
        "/bin/sh\n-c\nwhile :; do echo formed; sleep 1; done",
    );
    // The form's parts are tabs: the port under Network, the memory
    // under Resources.
    e.click("Network");
    e.fill("Container port", "8080");
    e.click("Resources");
    e.fill("Memory", "64Mi");
    e.until("the YAML written", 30, |b| {
        let t = b.text();
        t.contains("kind: Service")
            && t.contains("memory: 64Mi")
            && t.contains("containerPort: 8080")
    });
    e.click("Show changes");
    e.shows("Service/team-a/formed: would be created", 30);
    e.click("Deploy");
    e.shows("Service/team-a/formed: created, version", 30);
    wait("formed's task ready", 300, || {
        c.get("service", "team-a", "formed")["status"]["ready"] == 1
    });

    step(
        "phase 5: a compose file saved as a template, deployed from the catalog with its variable set",
    );
    c.page(&mut e, "/import");
    e.fill("Stack", "draft");
    e.fill(
        "Compose file",
        "# Sleeps.\nservices:\n  sleeper:\n    image: \"${IMAGE:-localhost/none:1}\"\n    command: [/bin/sleep, \"86400\"]\n",
    );
    e.until("a field for the variable", 30, |b| {
        b.eval("!!H.field('Variable IMAGE')") == serde_json::json!(true)
    });
    e.fill("Template name", "sleeper");
    e.fill("Template namespace", "team-a");
    e.click("Save");
    e.shows("Saved as Config team-a/sleeper.", 30);
    c.page(&mut e, "/templates");
    e.shows("saved in team-a", 30);
    assert!(
        e.text().contains("counter"),
        "the examples are in the catalog"
    );
    e.eval("document.querySelector('[aria-label=\"Use sleeper\"]').click()");
    e.until("the template opened", 30, |b| {
        b.eval("H.field('Stack')?.value ?? ''") == serde_json::json!("sleeper")
    });
    e.fill("Namespace", "team-a");
    e.fill("Variable IMAGE", IMAGE);
    e.until("the objects with the image given", 30, |b| {
        let t = b.text();
        t.contains(IMAGE) && t.contains("legion.stack: sleeper")
    });
    e.click("Deploy");
    e.shows("Service/team-a/sleeper", 30);
    wait("sleeper's task ready", 300, || {
        c.get("service", "team-a", "sleeper")["status"]["ready"] == 1
    });

    step("phase 5: the topology shows them, healthy, with keeper's Volume");
    c.page(&mut e, "/topology");
    e.until("every service green and keeper's Volume", 60, |b| {
        b.eval(
            "['formed', 'sleeper', 'hello'].every((s) =>
               // Named for what it shows: its name, its port if it has one.
               document.querySelector(`[aria-label^=\"Service ${s} \"] rect`)?.classList.contains('good'))
             && !!document.querySelector('[aria-label^=\"Volume \"]')",
        ) == serde_json::json!(true)
    });
    step("phase 5: grouped by node, each pod is in its node's band");
    e.click("Node");
    // Each band is a link named for its node; each pod's names its node.
    // Every node a pod runs on has a band, and the pod is drawn inside it.
    let grouped = "(() => {
        const box = (a) => a.querySelector('rect').getBBox();
        const bands = new Map([...document.querySelectorAll('a[aria-label^=\"Node \"]')]
          .map((a) => [/^Node ([^\\s,]+)/.exec(a.getAttribute('aria-label'))[1], box(a)]));
        const pods = [...document.querySelectorAll('a[aria-label^=\"Task \"]')].map((a) =>
          [/, on (\\S+)$/.exec(a.getAttribute('aria-label'))?.[1], box(a)]);
        const inside = pods.every(([n, r]) => {
          const b = bands.get(n);
          return b && r.y >= b.y && r.y + r.height <= b.y + b.height;
        });
        return [pods.length, new Set(pods.map(([n]) => n)).size, bands.size, inside];
      })()";
    e.until("pods in their nodes' bands", 30, |b| {
        let v = b.eval(grouped);
        v[0].as_u64().unwrap_or(0) >= 3 && v[3] == serde_json::json!(true)
    });
    let v = e.eval(grouped);
    eprintln!(
        "--- grouped by node: {} pods on {} nodes, {} bands",
        v[0], v[1], v[2]
    );
    assert!(
        v[2].as_u64() >= v[1].as_u64(),
        "a band for each node a pod runs on: {v}"
    );
    // Grouped by service again, pods on more than one node carry their
    // node's colour.
    e.click("Service");
    if v[1].as_u64().unwrap_or(0) > 1 {
        e.until("pods tagged with their node's colour", 30, |b| {
            b.eval("document.querySelectorAll('a[aria-label^=\"Task \"] rect.node-tag').length")
                == v[0]
        });
    }
    // --- Phase 6 -------------------------------------------------------
    step("phase 6: the admin names the cluster and sets a banner on the settings page");
    c.page(&mut a, "/settings");
    // Typed only once the settings are read, which would replace it.
    a.until("the settings form, read", 30, |b| {
        b.eval("H.field('Cluster name')?.matches(':enabled') === true") == serde_json::json!(true)
    });
    a.fill("Cluster name", "lab");
    a.fill("Banner text", "The lab cluster");
    a.fill("Banner level", "warning");
    a.click("Save");
    a.shows("Saved.", 30);
    let saved = c.lab.ok(&["console", "settings"]);
    assert!(
        saved.contains("name: lab"),
        "the settings saved: {saved}; the form holds {}",
        a.eval("H.field('Cluster name').value")
    );
    c.page(&mut e, "/k/Service");
    e.shows("The lab cluster", 30);
    e.until("the page's title names the page and the cluster", 30, |b| {
        b.eval("document.title") == serde_json::json!("Services · lab · Legion")
    });
    assert_eq!(e.eval("document.documentElement.lang"), "en");

    step("phase 6: the keyboard: the skip link first, an object's tabs moved with the arrows");
    c.page(&mut e, "/k/Service/team-a/hello");
    e.until("the object's tabs", 30, |b| {
        b.eval("!!H.button('Rollout')") == serde_json::json!(true)
    });
    key(&mut e, "Tab", 9);
    assert_eq!(
        e.eval("[document.activeElement.innerText, document.activeElement.getBoundingClientRect().width > 1]"),
        serde_json::json!(["Skip to the page", true]),
        "the first stop is the skip link, shown when focused"
    );
    e.eval("H.button('Details').focus()");
    key(&mut e, "ArrowRight", 39);
    assert_eq!(
        e.eval("[document.activeElement.innerText, document.activeElement.getAttribute('aria-selected')]"),
        serde_json::json!(["Rollout", "true"]),
        "the arrow moved to the next tab and opened it"
    );
    key(&mut e, "End", 35);
    assert_eq!(e.eval("document.activeElement.innerText"), "YAML");

    step("phase 6: a plugin in team-a, listed, fenced in, reading through the console");
    let plugin = c.lab.dir.join("plugin.yaml");
    std::fs::write(
        &plugin,
        include_str!("../../../examples/console-plugin/plugin.yaml")
            .replace("namespace: default", "namespace: team-a"),
    )
    .unwrap();
    c.lab.ok(&["apply", "-f", plugin.to_str().unwrap()]);
    c.page(&mut e, "/");
    e.shows("services-at-a-glance", 30);
    c.page(&mut e, "/plugins/team-a/services-at-a-glance");
    e.until("the plugin's frame", 30, |b| {
        b.eval("!!document.querySelector('iframe')") == serde_json::json!(true)
    });
    assert_eq!(
        e.eval(
            "(() => { const f = document.querySelector('iframe');
               return [f.getAttribute('sandbox'), f.contentDocument === null]; })()"
        ),
        serde_json::json!(["allow-scripts", true]),
        "sandboxed, its document not this page's to reach"
    );
    // What the plugin asks, and what the console fetches for it, as this
    // page sees them; it asks again every 10 s.
    e.eval(
        "(() => {
           window.asked = []; window.fetched = [];
           addEventListener('message', (m) => asked.push(m.data?.op + ' ' + m.data?.kind));
           const real = window.fetch;
           window.fetch = (...a) => real(...a).then((r) => { fetched.push(`${a[0]} ${r.status}`); return r; });
         })()",
    );
    e.until(
        "the plugin asked for team-a's Services, read as the editor",
        60,
        |b| {
            b.eval(
                "asked.includes('list Service')
             && fetched.includes('/api/objects/Service?namespace=team-a 200')",
            ) == serde_json::json!(true)
        },
    );

    // --- Phase 12 ------------------------------------------------------
    step("phase 12: hello's usage over a day, from what the managers keep; a window on it; a PNG");
    c.page(&mut e, "/k/Service/team-a/hello?tab=usage");
    e.click("24 h");
    // Kept a sample a minute since the cluster began: more than two by now.
    e.shows("a sample every 1 min", 120);
    let strip = |b: &mut Browser| {
        b.eval("document.querySelector('[role=slider]')?.dataset.view ?? 'none'")
            .as_str()
            .unwrap_or_default()
            .to_owned()
    };
    e.until("the strip under the charts", 60, |b| strip(b) == "all");
    // Narrower with Shift and the left arrow, as a keyboard user would.
    e.eval(
        "(() => { const s = document.querySelector('[role=slider]'); s.focus();
           s.dispatchEvent(new KeyboardEvent('keydown', { key: 'ArrowLeft', shiftKey: true, bubbles: true })); })()",
    );
    e.until("a window on the day", 30, |b| strip(b) != "all");
    e.click("Whole range");
    e.until("the whole day again", 30, |b| strip(b) == "all");
    e.eval("document.querySelector('button[aria-label=\"Download CPU as PNG\"]').click()");
    let png = e.downloaded(60);
    let bytes = std::fs::read(&png).unwrap();
    assert!(
        png.extension().is_some_and(|x| x == "png") && bytes.starts_with(b"\x89PNG\r\n\x1a\n"),
        "{} is a PNG ({} bytes)",
        png.display(),
        bytes.len()
    );
    assert_eq!(
        e.eval(
            "[...document.querySelectorAll('figure.chart strong')].some((s) => s.innerText === 'Network throughput')"
        ),
        serde_json::json!(false),
        "a Service's usage is its tasks', without the nodes' network"
    );

    step("feel: a node's network received and sent on one chart, sent dashed; its CSV has both");
    c.page(&mut a, "/k/Node/_/n1?tab=usage");
    let net = "(() => { const f = [...document.querySelectorAll('figure.chart')]
                 .find((f) => f.querySelector('strong')?.innerText === 'Network throughput');
               if (!f) return null;
               const d = [...f.querySelectorAll('svg[role=img] path.line')]
                 .map((p) => getComputedStyle(p).strokeDasharray);
               return [d.length, d[0], d[1] !== undefined && d[1] !== 'none',
                 f.querySelector('.key')?.innerText.replace(/\\s+/g, ' ').trim() ?? null]; })()";
    a.until("n1's network as two lines", 120, |b| {
        b.eval(net) == serde_json::json!([2, "none", true, "received sent"])
    });
    a.eval(
        "document.querySelector('button[aria-label=\"Download Network throughput as CSV\"]').click()",
    );
    let csv = std::fs::read_to_string(a.downloaded(60)).unwrap();
    assert!(
        csv.starts_with("time,\"received\",\"sent\"\n") && csv.lines().count() > 2,
        "the network's CSV has both series: {}",
        csv.lines().take(3).collect::<Vec<_>>().join(" | ")
    );

    step("phase 12: a note on hello in Markdown, on its page as elements; the viewer reads it");
    c.page(&mut e, "/k/Service/team-a/hello");
    e.click("Add a note");
    e.fill(
        "Note on Service/hello, in Markdown",
        "## On call\n\nPage **ops** first: [the runbook](https://example.org/runbook)\n\n<img src=x onerror=\"window.noted=1\">",
    );
    e.click("Save note");
    wait("the note kept as a Config", 30, || {
        c.get("config", "team-a", "note-service-hello")["metadata"]["labels"]["legion.note"]
            == "Service/hello"
    });
    e.shows("On call", 30);
    let note = e.eval(
        "(() => { const n = document.querySelector('[data-note=\"note-service-hello\"]');
           return n && [n.querySelector('h4')?.innerText, n.querySelector('strong')?.innerText,
             n.querySelector('a[href=\"https://example.org/runbook\"]')?.rel,
             !!n.querySelector('img'), window.noted ?? null]; })()",
    );
    assert_eq!(
        note,
        serde_json::json!(["On call", "ops", "noopener noreferrer", false, null]),
        "the note's Markdown as elements, its HTML as text"
    );
    let mut v = c.sign_in("vera-12", &vera);
    c.page(&mut v, "/k/Service/team-a/hello");
    v.shows("On call", 30);
    assert!(
        matches!(v.button("Add another note"), Some((false, _))),
        "the viewer reads the note and writes none"
    );
    drop(v);

    step("phase 6: every page passes axe's WCAG 2.2 A and AA rules");
    let axe = std::fs::read_to_string(
        std::env::var("LEGION_AXE").expect("set LEGION_AXE to axe-core's axe.min.js"),
    )
    .expect("reading axe.min.js");
    let mut found = Vec::new();
    for path in [
        "/",
        "/alerts",
        "/availability",
        "/backup-targets",
        "/k/Volume/team-a/data-keeper-0?tab=protection",
        "/deploy",
        "/templates",
        "/import",
        "/apply",
        "/build",
        "/topology",
        "/network",
        "/disk",
        "/diagnostics",
        "/stacks",
        "/images",
        "/volumes",
        "/cluster",
        "/audit",
        "/settings",
        "/clusters",
        "/k/Service",
        "/k/Service/team-a/hello",
        "/k/Service/team-a/hello?tab=usage",
        "/k/Service/team-a/hello?tab=events",
        "/k/Node/_/n1",
        "/k/Node/_/n1?tab=usage",
        "/plugins/team-a/services-at-a-glance",
    ] {
        c.page(&mut a, path);
        a.until(&format!("{path} drawn"), 30, |b| {
            b.eval("!!document.querySelector('main h1')") == serde_json::json!(true)
        });
        std::thread::sleep(Duration::from_secs(2));
        a.page(
            "Runtime.evaluate",
            serde_json::json!({ "expression": axe, "returnByValue": true }),
        );
        let v = a.eval(
            "axe.run(document, { runOnly: { type: 'tag',
               values: ['wcag2a', 'wcag2aa', 'wcag21a', 'wcag21aa', 'wcag22aa'] } })
             .then((r) => r.violations.map((v) => `${v.id} (${v.impact}): ${v.help}: ` +
               v.nodes.slice(0, 3).map((n) => n.target.join(' ')).join(' | ')))",
        );
        for violation in v.as_array().cloned().unwrap_or_default() {
            found.push(format!(
                "{path}: {}",
                violation.as_str().unwrap_or_default()
            ));
        }
        // What a screen reader is given: Chromium's accessibility tree, each
        // control named, one top heading, the main landmark.
        for problem in screen_reader_problems(&mut a) {
            found.push(format!("{path}: {problem}"));
        }
    }
    assert!(
        found.is_empty(),
        "axe and the accessibility tree found:\n{}",
        found.join("\n")
    );

    step("phase 6: an inline script slipped into a page does not run");
    c.page(&mut a, "/k/Service");
    let ran = a.eval(
        "(() => { const s = document.createElement('script');
           s.textContent = 'window.__slipped = 1';
           document.body.appendChild(s);
           return window.__slipped === 1; })()",
    );
    assert_eq!(
        ran,
        Value::Bool(false),
        "the page's policy let an inline script run"
    );

    step("phase 6: single points of failure fixed from the Availability page");
    // Two tasks held to one node and published without a load balancer
    // address: a finding each, each put right by its form.
    let pinned = c.lab.dir.join("pinned.yaml");
    std::fs::write(
        &pinned,
        format!(
            r#"apiVersion: legion/v1
kind: Service
metadata: {{ name: pinned, namespace: team-a }}
spec:
  replicas: 2
  placement: {{ constraints: ["node.name == n2"] }}
  pod:
    containers:
      - name: c
        image: {IMAGE}
        command: [/bin/sleep, "86400"]
  endpoint:
    ports: [{{ port: 80, publishedPort: 18090, publish: ingress }}]
"#
        ),
    )
    .unwrap();
    c.lab.ok(&["apply", "-f", pinned.to_str().unwrap()]);
    wait("pinned's two tasks on n2", 300, || {
        c.lab.placed("team-a", "pinned") == ["n2", "n2"]
    });
    let fix = |b: &mut Browser, says: &str| {
        c.page(b, "/availability?ns=team-a");
        b.shows(says, 60);
        let opened = b.eval(&format!(
            "(() => {{ const row = [...document.querySelectorAll('main tbody tr')]
                 .find((r) => r.innerText.includes('Service team-a/pinned') && r.innerText.includes({says:?}));
               const fix = row && [...row.querySelectorAll('button')].find((x) => x.innerText.trim() === 'Fix');
               if (fix) fix.click(); return !!fix; }})()"
        ));
        assert_eq!(opened, Value::Bool(true), "a Fix for {says:?}");
    };
    let spec = |c: &Console| -> Value {
        serde_json::from_str(
            &c.lab
                .ok(&["get", "service", "pinned", "-n", "team-a", "-o", "json"]),
        )
        .map(|o: Value| o["spec"].clone())
        .unwrap_or_default()
    };
    // Its tasks all on one node: kept apart from each other.
    fix(&mut a, "All its tasks run on node n2");
    a.click("Review the change");
    a.shows("What would change", 30);
    a.click("Save");
    wait("pinned kept apart from itself", 30, || {
        // As stored: `required` written out, false.
        let anti = &spec(&c)["placement"]["antiAffinity"];
        anti[0]["service"] == "pinned" && anti[0]["required"] != true
    });
    // Published on every node: given a load balancer address.
    let lb = format!("{}.240", c.lab.host.rsplit_once('.').unwrap().0);
    fix(&mut a, "Published on port 18090");
    a.fill("Load balancer address", &lb);
    a.fill("CARP vhid (1 to 255)", "211");
    a.click("Review the change");
    a.shows("What would change", 30);
    a.click("Save");
    wait("pinned given a load balancer address", 30, || {
        let held = &spec(&c)["endpoint"]["loadBalancer"];
        held["address"] == lb.as_str() && held["vhid"] == 211
    });
    c.page(&mut a, "/availability?ns=team-a");
    a.until("the published finding gone", 60, |b| {
        let t = b.text();
        t.contains("Service team-a/pinned") && !t.contains("Published on port 18090")
            || !t.contains("Service team-a/pinned")
    });
    c.lab.ok(&["delete", "service", "pinned", "-n", "team-a"]);

    step("phase 6: cut off, the page says it is not current; back, it stops saying so");
    a.page("Network.enable", serde_json::json!({}));
    let offline = |b: &mut Browser, offline: bool| {
        b.page(
            "Network.emulateNetworkConditions",
            serde_json::json!({ "offline": offline, "latency": 0,
                "downloadThroughput": -1, "uploadThroughput": -1 }),
        );
    };
    offline(&mut a, true);
    // Emulation stops new requests but leaves open streams be: drop
    // the console's connections as a broken network would.
    // tcpdrop lists each connection from both ends: the second finds it
    // gone already, so what counts is that some were dropped.
    let dropped = Command::new("sh")
        .arg("-c")
        .arg("tcpdrop -l -a | grep -E ' 7480( |$)' | sh 2>&1")
        .output()
        .expect("tcpdrop");
    assert!(
        text(&dropped.stdout).contains("dropped"),
        "dropping the console's connections: {}",
        text(&dropped.stdout)
    );
    a.shows("Not current", 60);
    offline(&mut a, false);
    a.until("current again", 90, |b| !b.text().contains("Not current"));

    for s in ["formed", "sleeper"] {
        c.lab.ok(&["delete", "service", s, "-n", "team-a"]);
    }
    drop(e);

    step("phase 7: hello stopped from its page, its tasks gone; started, back as many");
    let desired = |c: &Console| c.get("service", "team-a", "hello")["status"]["desired"].as_u64();
    let before = desired(&c).expect("hello's desired count");
    c.page(&mut a, "/k/Service/team-a/hello");
    a.click("Stop");
    wait("hello stopped", 120, || {
        let s = c.get("service", "team-a", "hello");
        s["spec"]["stopped"] == true && s["status"]["running"].as_u64() == Some(0)
    });
    c.page(&mut a, "/k/Service");
    a.shows("stopped", 30);
    c.page(&mut a, "/k/Service/team-a/hello");
    a.click("Start");
    wait("hello started", 180, || {
        let s = c.get("service", "team-a", "hello");
        s["status"]["ready"].as_u64() == Some(before)
    });

    step("phase 7: a published port opened from the service's page");
    let web = c.lab.dir.join("published.yaml");
    std::fs::write(
        &web,
        format!(
            "apiVersion: legion/v1\nkind: Service\nmetadata: {{ name: published, namespace: team-a }}\n\
             spec:\n  pod: {{ containers: [{{ name: c, image: {IMAGE}, command: [/bin/sleep, \"86400\"] }}] }}\n\
             \x20 endpoint: {{ ports: [{{ port: 8080, publish: ingress, publishedPort: 30080 }}] }}\n"
        ),
    )
    .unwrap();
    c.lab.ok(&["apply", "-f", web.to_str().unwrap()]);
    c.page(&mut a, "/k/Service/team-a/published");
    let link = format!("http://{}:30080", c.lab.host);
    a.until("the port's link", 60, |b| {
        b.eval(&format!("!!document.querySelector('a[href=\"{link}\"]')")) == Value::Bool(true)
    });
    c.lab
        .ok(&["delete", "service", "published", "-n", "team-a"]);

    step("phase 7: an image's details: how it was built and what runs it");
    // Whichever node caches the image hello runs now, as the list says.
    let images = a.eval("fetch('/api/images').then((r) => r.json())");
    let hellos = images["images"]
        .as_array()
        .cloned()
        .unwrap_or_default()
        .into_iter()
        .find(|i| {
            i["used_by"]
                .as_array()
                .is_some_and(|u| u.iter().any(|w| w == "Service team-a/hello"))
        })
        .unwrap_or_else(|| panic!("no cached image used by hello: {images}"));
    let details = a.eval(&format!(
        "fetch('/api/registry/inspect?node={}&image=' + encodeURIComponent({})).then((r) => r.json())",
        hellos["node"].as_str().unwrap(),
        hellos["reference"]
    ));
    assert_eq!(details["os"], "freebsd", "{details}");
    assert!(
        details["used_by"]
            .as_array()
            .is_some_and(|u| u.iter().any(|w| w == "Service team-a/hello")),
        "{details}"
    );
    c.page(&mut a, "/images");
    a.click("Details");
    a.shows("Runs on", 60);

    step("phase 7: that image scanned against FreeBSD's VuXML");
    let scan = a.eval(&format!(
        "fetch('/api/images/scan?node={}&image=' + encodeURIComponent({})).then((r) => r.json())",
        hellos["node"].as_str().unwrap(),
        hellos["reference"]
    ));
    assert!(
        scan["packages"]
            .as_array()
            .is_some_and(|p| p.iter().any(|p| p["name"]
                .as_str()
                .is_some_and(|n| n.starts_with("FreeBSD-")))),
        "a FreeBSD base image's packages: {scan}"
    );
    assert!(scan["vulnerable"].is_array(), "{scan}");
    eprintln!(
        "{} packages, {} vulnerable",
        scan["packages"].as_array().map_or(0, Vec::len),
        scan["vulnerable"].as_array().map_or(0, Vec::len)
    );

    step("phase 7: a compose stack shown together, stopped and started as one");
    let compose = c.lab.dir.join("compose.yaml");
    std::fs::write(
        &compose,
        format!(
            "services:\n  web:\n    image: {IMAGE}\n    command: [/bin/sleep, \"86400\"]\n  \
             worker:\n    image: {IMAGE}\n    command: [/bin/sleep, \"86400\"]\n"
        ),
    )
    .unwrap();
    c.lab.ok(&[
        "stack",
        "deploy",
        "demo",
        "-c",
        compose.to_str().unwrap(),
        "-n",
        "team-a",
    ]);
    c.page(&mut a, "/stacks");
    a.until("the demo stack, running", 120, |b| {
        let t = b.text();
        t.contains("demo") && t.contains("2 of 2 tasks ready")
    });
    a.click("Stop all");
    a.until("the demo stack, stopped", 120, |b| {
        let t = b.text();
        t.contains("0 of 0 tasks ready")
    });
    assert!(
        c.lab
            .ok(&["stack", "ls", "-n", "team-a"])
            .contains("stopped")
    );
    a.click("Start all");
    a.until("the demo stack, back", 180, |b| {
        b.text().contains("2 of 2 tasks ready")
    });
    c.lab.ok(&["stack", "rm", "demo", "-n", "team-a"]);

    step("phase 7: the disk page says what holds each node's space");
    c.page(&mut a, "/disk");
    a.until("n1's disk", 60, |b| {
        let t = b.text();
        t.contains("n1") && t.contains("Images") && t.contains("Volumes")
    });

    step("phase 7: a file copied into keeper's Volume, listed, and copied back out");
    let local = c.lab.dir.join("hello.txt");
    std::fs::write(&local, "kept in the Volume\n").unwrap();
    let into = c.lab.ok(&[
        "cp",
        local.to_str().unwrap(),
        "keeper:/data/hello.txt",
        "-n",
        "team-a",
    ]);
    eprintln!("{into}");
    assert!(
        c.lab
            .ok(&["files", "keeper", "/data", "-n", "team-a"])
            .contains("hello.txt"),
        "legion files lists it"
    );
    let listed = a.eval("fetch('/api/files/team-a/keeper?path=/data').then((r) => r.json())");
    assert!(
        listed["entries"]
            .as_array()
            .is_some_and(|e| e.iter().any(|f| f["name"] == "hello.txt")),
        "{listed}"
    );
    let back = c.lab.dir.join("hello-back.txt");
    c.lab.ok(&[
        "cp",
        "keeper:/data/hello.txt",
        back.to_str().unwrap(),
        "-n",
        "team-a",
    ]);
    assert_eq!(
        std::fs::read_to_string(&back).unwrap(),
        "kept in the Volume\n"
    );

    step("phase 7: the nodes diagnosed, and a support bundle without the Secrets");
    let secret = c.lab.dir.join("bundled-secret.yaml");
    std::fs::write(
        &secret,
        "apiVersion: legion/v1\nkind: Secret\nmetadata: { name: kept-out, namespace: team-a }\nspec: { text: never-in-a-bundle }\n",
    )
    .unwrap();
    c.lab.ok(&["apply", "-f", secret.to_str().unwrap()]);
    c.page(&mut a, "/diagnostics");
    a.until("each node's findings", 90, |b| {
        let t = b.text();
        ["n1", "n2", "n3"].iter().all(|n| t.contains(n)) && t.contains("module.pf")
    });
    let bundle = a.eval("fetch('/api/support-bundle').then((r) => r.text())");
    let bundle = bundle.as_str().unwrap_or_default();
    assert!(
        bundle.contains("\"diagnosis\""),
        "{}",
        &bundle[..bundle.len().min(400)]
    );
    assert!(
        !bundle.contains("never-in-a-bundle"),
        "the Secret's text is in the bundle"
    );
    c.lab.ok(&["delete", "secret", "kept-out", "-n", "team-a"]);

    step("phases 3 and 4: n2 lost, alerted within 30 s, removed from the console; its Volume lost");
    // Watched where an operator would: the alerts page, open before n2 goes.
    c.page(&mut a, "/alerts");
    let out = c.lab.ssh(&c.lab.vms[0], &format!("{STOP}\ntrue\n"));
    assert!(out.status.success(), "stopping n2: {}", text(&out.stderr));
    let stopped = Instant::now();
    a.until("n2's alert", 30, |b| b.text().contains("Node/n2"));
    eprintln!(
        "n2's alert shown {} ms after its daemon stopped",
        stopped.elapsed().as_millis()
    );
    wait("n2 down", 120, || c.lab.node_state("n2") == "down");
    c.page(&mut a, "/k/Node/_/n2");
    a.click("Delete");
    a.confirm_typing("n2");
    wait("the Volume lost", 120, || {
        c.get("volume", "team-a", volume)["status"]["lost"]
            .as_str()
            .is_some_and(|l| !l.is_empty())
    });
    c.page(&mut a, "/alerts");
    a.shows(&format!("team-a/Volume/{volume}"), 30);

    step("phase 3: n1 labelled for keeper, the Volume restored onto it from the backup");
    c.page(&mut a, "/k/Node/_/n1");
    a.fill("New label", "disk=kept");
    a.eval("H.field('New label').form.requestSubmit()");
    wait("n1 labelled", 30, || {
        c.get("node", "", "n1")["metadata"]["labels"]["disk"] == "kept"
    });
    c.page(&mut a, &format!("/k/Volume/team-a/{volume}"));
    a.click("Data");
    a.shows("Lost with its node", 30);
    a.choose_file("Backup file", &backup);
    a.fill("Node", "n1");
    a.click("Restore into it");
    a.shows(&format!("restored team-a/{volume} on n1"), 300);
    wait("keeper running on n1", 600, || {
        c.task_of("keeper").is_some_and(|(_, n)| n == "n1")
    });
    let kept = c
        .lab
        .ok(&["exec", "keeper", "-n", "team-a", "--", "cat", "/data/kept"]);
    assert_eq!(kept.trim(), "console-42", "the data restored");

    step("phase 3: the audit log, filtered, in the console");
    c.page(&mut a, "/audit");
    a.fill("Actor", "ed");
    a.fill("Action", "exec");
    a.click("Show");
    a.shows("exec", 30);

    step("phase 3: the CA rotated from the console, every node moving to it");
    let before = c.lab.ok(&["ca", "status"]);
    c.page(&mut a, "/cluster");
    a.shows("Issuing:", 30);
    let issuing = "document.querySelector('main p code')?.innerText ?? ''";
    let old = a.eval(issuing);
    a.click("Rotate the CA");
    // The first table is the CA's: a row per holder, good once on the new CA.
    let mut seen = Vec::new();
    a.until("every holder on the new CA and the rotation ended", 900, |b| {
        let t = b.text();
        if let Some(m) = t.lines().find(|l| l.contains(" moved"))
            && seen.last().is_none_or(|l: &String| l != m)
        {
            eprintln!("{m}");
            seen.push(m.to_owned());
        }
        b.eval(issuing) != old
            && b.eval(
                "(() => { const rows = [...document.querySelector('main table').querySelectorAll('tbody tr')];
                   return !H.text().includes('rotating') && rows.length >= 2 &&
                     rows.every((r) => r.querySelector('.state.good')); })()",
            ) == Value::Bool(true)
    });
    assert!(!seen.is_empty(), "the rotation's progress was shown");
    let after = c.lab.ok(&["ca", "status"]);
    let digest = |s: &str| {
        s.lines()
            .find_map(|l| l.strip_prefix("CA: "))
            .unwrap_or_default()
            .trim()
            .to_owned()
    };
    assert_ne!(digest(&before), digest(&after), "a new CA issues: {after}");
    assert!(after.contains("no rotation under way"), "{after}");
    if !a.errors.is_empty() {
        eprintln!("the admin's pages reported: {:?}", a.errors);
    }
}

/// Kills a child process when dropped, as a test's tunnel must end with it.
struct Ends(std::process::Child);

impl Drop for Ends {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Phase 6's "done when": a team signs in with their company's identity
/// provider and sees two clusters, with the access each group has there.
/// Two clusters of one node each, east on this host and west on the first
/// VM, each with its own console, its own client at a provider this test
/// plays (a sign-in page with a session of its own, then codes, PKCE and
/// ES256 ID tokens), and its own RoleBinding for the group shop-team: edit
/// in east, view in west. The browser knows the consoles by name, one site
/// (`east.console.lab`, `west.console.lab`), as a company would.
#[test]
#[ignore = "needs root, ZFS on FreeBSD, a VM and the lab browser; see the module docs"]
fn the_console_spans_two_clusters_by_single_sign_on() {
    use common::idp::Idp;
    let mut lab = Lab::from_env();
    let step = |what: &str| eprintln!("--- {what}");
    let (east_ip, west_ip) = (lab.host.clone(), lab.vms[0].addr.clone());
    let east_url = "https://east.console.lab:7480";
    let west_url = "https://west.console.lab:7480";

    step("two clusters, east on this host and west on a VM, each with its console");
    lab.start_host(&["--console-listen", &format!("{east_ip}:7480")]);
    lab.ok(&["init"]);
    let west_admin = lab.start_vm_alone(0, &["--console-listen", &format!("{west_ip}:7480")]);
    let west = format!("{west_ip}:{}", common::PORT);
    let east = lab.server();

    step("a provider both consoles trust, reached from west through a tunnel");
    let idp = Idp::start(
        5556,
        &[("east", "east-secret"), ("west", "west-secret")],
        &[("alice", &["shop-team"])],
    );
    let _tunnel = Ends(lab.tunnel(0, 5556));

    // Each cluster: its settings naming the other, its client, and what
    // shop-team may do there.
    for (server, admin, name, other, other_url, url, role) in [
        (
            &east,
            lab.admin(),
            "east",
            "west",
            west_url,
            east_url,
            "edit",
        ),
        (
            &west,
            west_admin.clone(),
            "west",
            "east",
            east_url,
            west_url,
            "view",
        ),
    ] {
        let file = |what: &str, text: String| {
            let path = lab.dir.join(format!("{name}-{what}.yaml"));
            std::fs::write(&path, text).unwrap();
            path
        };
        let settings = file(
            "settings",
            format!("name: {name}\nclusters:\n  - {{ name: {other}, url: \"{other_url}\" }}\n"),
        );
        let oidc = file(
            "oidc",
            format!(
                "issuer: {}\nclientId: {name}\nclientSecret: {name}-secret\n\
                 consoleUrl: \"{url}\"\nlabel: Sign in with Lab ID\n",
                idp.issuer
            ),
        );
        let objects = file(
            "objects",
            format!(
                "apiVersion: legion/v1\nkind: Namespace\nmetadata: {{ name: shop }}\n---\n\
                 apiVersion: legion/v1\nkind: RoleBinding\n\
                 metadata: {{ name: shop-team, namespace: shop }}\n\
                 spec: {{ group: shop-team, role: {role} }}\n"
            ),
        );
        for args in [
            vec!["console", "configure", "-f", settings.to_str().unwrap()],
            vec!["console", "oidc", "-f", oidc.to_str().unwrap()],
            vec!["apply", "-f", objects.to_str().unwrap()],
        ] {
            lab.ok_at(server, &admin, &args);
        }
    }

    let mut b = Browser::start_with(
        &lab.dir.join("browser-alice"),
        &[&format!(
            "--host-resolver-rules=MAP east.console.lab {east_ip}, MAP west.console.lab {west_ip}"
        )],
    );
    let me = |b: &mut Browser| b.eval("fetch('/api/me').then((r) => r.json())");

    step("alice signs in to east with the provider, typing her name there");
    b.goto(&format!("{east_url}/login"));
    b.click("Sign in with Lab ID");
    b.until("the provider's sign-in page", 30, |b| {
        b.eval("!!H.field('Username')") == serde_json::json!(true)
    });
    b.fill("Username", "alice");
    b.click("Sign in");
    b.shows("Sign out", 30);
    let m = me(&mut b);
    assert_eq!(m["name"], "oidc:alice@example.com", "{m}");
    assert_eq!(
        m["namespaces"],
        serde_json::json!({ "shop": "edit" }),
        "{m}"
    );

    step("east's Clusters page: west not signed into yet");
    b.goto(&format!("{east_url}/clusters"));
    b.until("west's row offering to sign in", 30, |b| {
        b.eval("document.querySelector('[aria-label=\"Cluster west\"]')?.innerText ?? ''")
            .as_str()
            .is_some_and(|t| t.contains("Sign in"))
    });

    // West still reaches the provider through the tunnel.
    let out = lab.ssh(
        &lab.vms[0],
        &format!(
            "fetch -T 10 -qo - {}/.well-known/openid-configuration",
            idp.issuer
        ),
    );
    assert!(
        out.status.success(),
        "west reaches the provider: {}",
        text(&out.stderr)
    );

    step("alice signs in to west with one click: the provider remembers her");
    b.goto(&format!("{west_url}/login"));
    b.click("Sign in with Lab ID");
    b.shows("Sign out", 30);
    let m = me(&mut b);
    assert_eq!(m["name"], "oidc:alice@example.com", "{m}");
    assert_eq!(
        m["namespaces"],
        serde_json::json!({ "shop": "view" }),
        "{m}"
    );
    assert_eq!(
        (idp.asked(), idp.exchanged()),
        (1, 2),
        "her name asked once, a code exchanged by each console"
    );

    step("each console's Clusters page: both clusters, with the access shop-team has in each");
    for (url, here, there) in [
        (east_url, ("east", "shop: edit"), ("west", "shop: view")),
        (west_url, ("west", "shop: view"), ("east", "shop: edit")),
    ] {
        b.goto(&format!("{url}/clusters"));
        b.until(
            &format!("{url}: both clusters and alice's access"),
            30,
            |b| {
                let row = |b: &mut Browser, name: &str| {
                    b.eval(&format!(
                        "document.querySelector('[aria-label=\"Cluster {name}\"]')?.innerText ?? ''"
                    ))
                    .as_str()
                    .unwrap_or_default()
                    .to_owned()
                };
                let (mine, theirs) = (row(b, here.0), row(b, there.0));
                mine.contains("oidc:alice@example.com")
                    && mine.contains(here.1)
                    && theirs.contains("oidc:alice@example.com")
                    && theirs.contains(there.1)
            },
        );
    }
    if !b.errors.is_empty() {
        eprintln!("alice's pages reported: {:?}", b.errors);
    }
}

/// The registry [`the_console_builds_an_example`] runs
/// (`common::registry`).
#[test]
#[ignore = "the registry of the_console_builds_an_example, run by it"]
fn registry() {
    common::registry::run();
}

/// Phase 5's "done when", for builds: a user who has never used the CLI
/// deploys an example from the catalog, builds a new image for it from
/// the console, and sees the build's log and the rollout. One node, the
/// host, labelled a builder (the daemon's own `legion local`), and a
/// registry this test runs; the example is static-site, nginx from
/// FreeBSD's packages, its image not yet built, then built from its
/// Containerfile pasted in the console.
#[test]
#[ignore = "needs root, ZFS on FreeBSD, the lab browser and FreeBSD's packages; see the module docs"]
fn the_console_builds_an_example() {
    use common::registry::Registry;
    let mut lab = Lab::from_env();
    let step = |what: &str| eprintln!("--- {what}");
    let listen = format!("{}:7480", lab.host);
    let url = format!("https://{listen}");

    step("one node, a builder, a registry, and a namespace for ed");
    let registry = Registry::start(&lab);
    let image = format!("{}/examples/nginx:1", registry.addr);
    let state = lab.dir.join("local");
    lab.flags = format!("{} --insecure-registry {}", lab.flags, registry.addr);
    lab.start_host(&[
        "--console-listen",
        &listen,
        "--builder-arg",
        "--state-dir",
        "--builder-arg",
        state.to_str().unwrap(),
        "--builder-arg",
        "--no-zfs",
    ]);
    lab.ok(&["init"]);
    wait("n1 ready", 120, || lab.node_state("n1") == "ready");
    lab.ok(&["node", "label", "n1", "legion.builder=true"]);
    let ns = lab.dir.join("shop.yaml");
    std::fs::write(
        &ns,
        "apiVersion: legion/v1\nkind: Namespace\nmetadata: { name: shop }\n",
    )
    .unwrap();
    lab.ok(&["apply", "-f", ns.to_str().unwrap()]);
    // A signing key in shop, and a policy its builds must meet: signed,
    // with provenance and an SBOM attested by that key.
    let key = legion_image::cosign::PrivateKey::generate();
    let indent = |pem: &str, by: usize| {
        pem.lines()
            .map(|l| format!("{:by$}{l}\n", ""))
            .collect::<String>()
    };
    let signer = lab.dir.join("signer.yaml");
    std::fs::write(
        &signer,
        format!(
            "apiVersion: legion/v1\nkind: Secret\nmetadata: {{ name: signer, namespace: shop }}\nspec:\n  text: |\n{}",
            indent(&key.to_pem(), 4)
        ),
    )
    .unwrap();
    lab.ok(&["apply", "-f", signer.to_str().unwrap()]);
    let policy = lab.dir.join("policy.yaml");
    std::fs::write(
        &policy,
        format!(
            "apiVersion: legion/v1\nkind: ImagePolicy\nmetadata: {{ name: built }}\nspec:\n  images: [\"{}/examples/**\"]\n  attestations: [slsaprovenance1, spdxjson]\n  keys:\n    - |\n{}",
            registry.addr,
            indent(&key.public().to_pem(), 6)
        ),
    )
    .unwrap();
    lab.ok(&["apply", "-f", policy.to_str().unwrap()]);
    let ed = lab.dir.join("ed.pem");
    lab.ok(&[
        "user",
        "create",
        "ed",
        "--role",
        "edit",
        "-n",
        "shop",
        "-o",
        ed.to_str().unwrap(),
    ]);
    let c = Console { lab, url };
    let mut e = c.sign_in("ed", &ed);

    step("ed deploys static-site from the catalog, its image not built yet");
    c.page(&mut e, "/templates");
    e.until("the catalog", 30, |b| {
        b.eval("!!document.querySelector('[aria-label=\"Use static-site\"]')")
            == serde_json::json!(true)
    });
    e.eval("document.querySelector('[aria-label=\"Use static-site\"]').click()");
    e.until("the template opened", 30, |b| {
        b.eval("!!H.field('Variable IMAGE')") == serde_json::json!(true)
    });
    e.fill("Stack", "site");
    e.fill("Namespace", "shop");
    e.fill("Variable IMAGE", &image);
    e.until("the objects with the image given", 30, |b| {
        b.text().contains(&image)
    });
    e.click("Deploy");
    e.shows("Service/shop/web", 30);

    step("ed builds a new image for it from the console, its Containerfile pasted");
    // static-site's image is built FROM Legion's native base, which the
    // builder holds once built, as examples/README.md says to do first.
    let base = common::local::Local::new(&c.lab, &[]);
    base.build_dir(
        &std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples/base"),
        "examples/base:latest",
        &c.lab.dir.join("base.json"),
    );
    c.page(&mut e, "/k/Service/shop/web");
    e.click("Build a new image");
    // The builder's wizard: a jail image (its first step's choice), from
    // a Containerfile, pushed and signed, then reviewed and started.
    e.until("the build wizard", 30, |b| {
        b.eval("!!document.querySelector('[aria-current=step]')") == serde_json::json!(true)
    });
    e.click("Next: Source");
    e.click("Containerfile");
    e.fill(
        "Containerfile",
        include_str!("../../../examples/static-site/Containerfile"),
    );
    e.click("Next");
    e.fill("Push to", &image);
    e.fill("Signing key", "signer");
    e.click("Next: Review");
    e.click("Start Build");

    step("the build's log, live, then the rollout");
    e.until("the Build's page and its log", 60, |b| {
        b.eval("location.pathname.startsWith('/k/Build/shop/web-')") == serde_json::json!(true)
            && b.text().contains("$ ")
    });
    let build = e
        .eval("location.pathname.split('/').pop()")
        .as_str()
        .unwrap()
        .to_owned();
    e.until("the builder's output in the log as it builds", 600, |b| {
        b.text().contains("apt-get") || b.text().contains("STEP") || b.text().contains("RUN")
    });
    wait("the build to end", 1800, || {
        let s = c.get("build", "shop", &build)["status"].clone();
        let phase = s["phase"].as_str().unwrap_or_default().to_owned();
        assert_ne!(phase, "Failed", "the build failed: {}", s["message"]);
        phase == "Succeeded"
    });
    let pinned = c.get("build", "shop", &build)["status"]["pinned"]
        .as_str()
        .unwrap()
        .to_owned();
    assert!(
        pinned.starts_with(&format!("{}/examples/nginx@sha256:", registry.addr)),
        "{pinned}"
    );
    assert_eq!(
        c.get("build", "shop", &build)["status"]["attested"],
        true,
        "signed and attested"
    );
    c.page(&mut e, &format!("/k/Build/shop/{build}?tab=buildlog"));
    e.shows("The build succeeded.", 30);
    // Pushed, the build's image is gone from the builder's store; its base
    // stays.
    let images = std::process::Command::new(common::LEGION)
        .args([
            "local",
            "--state-dir",
            state.to_str().unwrap(),
            "--no-zfs",
            "images",
        ])
        .output()
        .expect("legion local images");
    let images = common::text(&images.stdout);
    assert!(!images.contains("legion-build/"), "{images}");
    assert!(images.contains("examples/base:latest"), "{images}");
    wait(
        "web rolled out to the image built, both tasks ready",
        600,
        || {
            let s = c.get("service", "shop", "web");
            s["spec"]["pod"]["containers"][0]["image"] == pinned.as_str()
                && s["status"]["ready"] == 2
        },
    );
    // Run only as the policy allowed: its key's signature and attestations.
    let verified = &c.get("service", "shop", "web")["status"]["images"]["verified"][&pinned];
    assert_eq!(verified["key"], key.public().fingerprint(), "{verified}");
    assert_eq!(
        verified["attestations"],
        serde_json::json!([
            "https://slsa.dev/provenance/v1",
            "https://spdx.dev/Document"
        ]),
        "{verified}"
    );
    let out = c.lab.legion(&["image", "sbom", &pinned], &[]);
    assert!(
        out.status.success(),
        "{}{}",
        common::text(&out.stdout),
        common::text(&out.stderr)
    );
    assert!(
        common::text(&out.stdout).contains("nginx"),
        "the SBOM lists the packages installed: {}",
        common::text(&out.stdout)
    );
    c.page(&mut e, "/topology");
    e.fill("Namespace", "shop");
    e.click("Show");
    e.until("web green in the topology", 60, |b| {
        b.eval(
            "document.querySelector('[aria-label^=\"Service web \"] rect')?.classList.contains('good') ?? false",
        ) == serde_json::json!(true)
    });
    // Asked from a VM: pf redirects what comes in, not the host's own.
    let vm = &c.lab.vms[0];
    wait("the site answering on port 30081", 60, || {
        c.lab.http_get_from(vm, &c.lab.host, 30081).is_ok()
    });
    // The page asks the nodes for their connections every 10 s: the
    // requests just answered show as an arc into web.
    e.until("the requests seen as an arc into web", 40, |b| {
        b.eval(
            "[...document.querySelectorAll('path.edge.seen title')]
               .some((t) => t.textContent.includes('→ web:'))",
        ) == serde_json::json!(true)
    });
    if !e.errors.is_empty() {
        eprintln!("ed's pages reported: {:?}", e.errors);
    }
    drop(registry);
}

/// What the page's accessibility tree, as Chromium gives it to screen
/// readers, lacks: a name on any control, exactly one level-1 heading, the
/// main landmark.
fn screen_reader_problems(b: &mut Browser) -> Vec<String> {
    const CONTROLS: [&str; 12] = [
        "button",
        "link",
        "textbox",
        "searchbox",
        "combobox",
        "checkbox",
        "radio",
        "tab",
        "spinbutton",
        "switch",
        "slider",
        "menuitem",
    ];
    b.page("Accessibility.enable", serde_json::json!({}));
    let tree = b.page("Accessibility.getFullAXTree", serde_json::json!({}));
    let nodes = tree["nodes"].as_array().cloned().unwrap_or_default();
    let mut problems = Vec::new();
    let mut h1 = 0;
    let mut main = false;
    for n in nodes.iter().filter(|n| n["ignored"] != true) {
        let role = n["role"]["value"].as_str().unwrap_or_default();
        let name = n["name"]["value"].as_str().unwrap_or_default().trim();
        if CONTROLS.contains(&role) && name.is_empty() {
            problems.push(format!("a {role} with no name (node {})", n["nodeId"]));
        }
        let level_1 = n["properties"].as_array().is_some_and(|p| {
            p.iter()
                .any(|p| p["name"] == "level" && p["value"]["value"] == 1)
        });
        if role == "heading" && level_1 {
            h1 += 1;
        }
        main |= role == "main";
    }
    if h1 != 1 {
        problems.push(format!("{h1} level-1 headings, not one"));
    }
    if !main {
        problems.push("no main landmark".to_owned());
    }
    problems
}
