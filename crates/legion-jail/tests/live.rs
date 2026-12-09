//! The jail runtime on FreeBSD itself. Ignored by default: needs root,
//! the network (it pulls `freebsd-runtime` from Docker Hub) and
//! `LEGION_JAIL_ZFS_ROOT` naming a dataset it may create children under (a
//! throwaway pool). It only touches the jails and datasets it creates.

#![cfg(unix)]

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

use futures::StreamExt;
use legion_image::{Client, Store};
use legion_jail::{Config, JailRuntime};
use legion_runtime::{ContainerSpec, Mount, Output, Runtime};
use legion_sys::{Shell, Sys};

const IMAGE: &str = "docker.io/freebsd/freebsd-runtime:15.1";

fn runtime(sys: &Arc<Shell>, images: &Arc<Store>, dir: &Path, base: &str) -> JailRuntime {
    JailRuntime::new(
        sys.clone() as Arc<dyn Sys>,
        images.clone(),
        Config {
            state_dir: dir.join("jails"),
            dataset: Some(format!("{base}/jails")),
            shim: vec![env!("CARGO_BIN_EXE_legion-jail-shim").into()],
            prune_images: false,
        },
    )
    .unwrap()
}

fn labels(task: &str, role: &str) -> BTreeMap<String, String> {
    BTreeMap::from([
        ("legion.node.id".to_owned(), "n1".to_owned()),
        ("legion.task.id".to_owned(), task.to_owned()),
        ("legion.role".to_owned(), role.to_owned()),
    ])
}

fn member(name: &str, pod: &str, script: &str) -> ContainerSpec {
    ContainerSpec {
        name: name.to_owned(),
        image: IMAGE.to_owned(),
        entrypoint: vec!["/bin/sh".into(), "-c".into(), script.into()],
        hostname: Some("web-0".into()),
        labels: labels("t1", "app"),
        annotations: BTreeMap::from([
            ("org.freebsd.parentJail".to_owned(), pod.to_owned()),
            (
                "legion.jail".to_owned(),
                "allow.raw_sockets=false allow.chflags=false enforce_statfs=2 securelevel=2"
                    .to_owned(),
            ),
        ]),
        ..Default::default()
    }
}

async fn output(rt: &JailRuntime, id: &str) -> String {
    let chunks: Vec<_> = rt.logs(id, false, None).await.unwrap().collect().await;
    chunks
        .into_iter()
        .map(|c| {
            let c = c.unwrap();
            let tag = if c.stream == Output::Stderr { "!" } else { "" };
            format!("{tag}{}", String::from_utf8_lossy(&c.data))
        })
        .collect()
}

async fn until(what: &str, mut f: impl AsyncFnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(20);
    while !f().await {
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs root, LEGION_JAIL_ZFS_ROOT and the network"]
async fn pods_of_jails() {
    let Ok(root) = std::env::var("LEGION_JAIL_ZFS_ROOT") else {
        legion_sys::live::skip("LEGION_JAIL_ZFS_ROOT not set");
        return;
    };
    let base = format!("{root}/ljail{}", std::process::id());
    // Kept until the end: a test that fails leaves jails and mounts under
    // it, which must not be deleted from under them.
    let dir = tempfile::Builder::new()
        .prefix("ljail")
        .tempdir_in("/var/tmp")
        .unwrap()
        .keep();
    let sys = Arc::new(Shell::new());
    let images = Arc::new(
        Store::open(
            sys.clone() as Arc<dyn Sys>,
            &format!("{base}/images"),
            &dir.as_path().join("images"),
            Client::new().unwrap(),
        )
        .unwrap(),
    );
    let rt = runtime(&sys, &images, dir.as_path(), &base);
    assert!(!rt.image_usable(IMAGE, "shop").await.unwrap());
    rt.pull(IMAGE, "shop", &[]).await.unwrap();
    assert!(rt.image_usable(IMAGE, "shop").await.unwrap());

    // The pod: a VNET jail running nothing.
    let pod = rt
        .create(&ContainerSpec {
            name: "shop_web".into(),
            image: IMAGE.into(),
            hostname: Some("web-0".into()),
            labels: labels("t1", "infra"),
            annotations: BTreeMap::from([("org.freebsd.jail.vnet".to_owned(), "new".to_owned())]),
            ..Default::default()
        })
        .await
        .unwrap();
    rt.start(&pod).await.unwrap();
    let jail = sys
        .jails()
        .unwrap()
        .into_iter()
        .find(|j| j.name == pod)
        .unwrap();
    assert_eq!(jail.vnet, "new");
    sys.jail_set(&pod, &[("children.max", "4")]).unwrap();
    assert!(rt.inspect(&pod).await.unwrap().state.running);

    let mut events = rt.events(&[("legion.task.id", "t1")]).await.unwrap();

    // A member with a file mounted in, its output kept by stream.
    let secret = dir.as_path().join("secret");
    std::fs::write(&secret, "s3cret\n").unwrap();
    let mut spec = member(
        "shop_web_app",
        &pod,
        "echo out; echo err >&2; cat /run/secrets/token; echo FOO=$FOO; exec sleep 60",
    );
    spec.env.insert("FOO".into(), "bar".into());
    spec.mounts.push(Mount::nullfs(
        &secret.to_string_lossy(),
        "/run/secrets/token",
        true,
    ));
    spec.stop_timeout = Some(5);
    let app = rt.create(&spec).await.unwrap();
    let started = Instant::now();
    rt.start(&app).await.unwrap();
    eprintln!("member started in {:?}", started.elapsed());
    assert!(rt.inspect(&app).await.unwrap().state.running);
    until("the app's output", async || {
        output(&rt, &app).await.contains("FOO=bar")
    })
    .await;
    assert_eq!(output(&rt, &app).await, "out\n!err\ns3cret\nFOO=bar\n");
    let child = format!("{pod}.{app}");
    let params = sys
        .jail_get(
            &child,
            &["allow.raw_sockets", "securelevel", "enforce_statfs", "vnet"],
        )
        .unwrap();
    assert_eq!(params["securelevel"], "2", "{params:?}");
    assert_eq!(params["vnet"], "inherit", "{params:?}");

    // Paused, a member's processes are frozen: its count stands still.
    // Resumed, it counts on; stopped while paused, it is let go first, so
    // its stop signal's trap runs instead of a kill at the grace's end.
    let mut spec = member(
        "shop_web_tick",
        &pod,
        "trap 'echo bye; exit 0' TERM; i=0; while :; do i=$((i+1)); echo $i; sleep 0.1; done",
    );
    // A task of its own: its end is no event of `t1`'s, which are
    // followed below.
    spec.labels = labels("t9", "app");
    spec.stop_timeout = Some(20);
    let tick = rt.create(&spec).await.unwrap();
    rt.start(&tick).await.unwrap();
    until("ticking", async || {
        output(&rt, &tick).await.lines().count() > 3
    })
    .await;
    rt.pause(&tick).await.unwrap();
    rt.pause(&tick).await.unwrap();
    // A line under way may still land.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let frozen = output(&rt, &tick).await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(
        output(&rt, &tick).await,
        frozen,
        "paused, it counts no more"
    );
    assert!(
        rt.inspect(&tick).await.unwrap().state.running,
        "paused is still running"
    );
    rt.resume(&tick).await.unwrap();
    until("ticking again", async || {
        output(&rt, &tick).await.lines().count() > frozen.lines().count() + 3
    })
    .await;
    rt.resume(&tick).await.unwrap();
    rt.pause(&tick).await.unwrap();
    let stopping = Instant::now();
    rt.stop(&tick, Duration::from_secs(20)).await.unwrap();
    assert!(
        stopping.elapsed() < Duration::from_secs(10),
        "a paused member stops at once, not at its grace's end: {:?}",
        stopping.elapsed()
    );
    assert_eq!(
        rt.inspect(&tick).await.unwrap().state.exit_code,
        0,
        "its trap ran"
    );
    assert!(output(&rt, &tick).await.ends_with("bye\n"));
    assert!(rt.pause(&tick).await.unwrap_err().is_wrong_state());
    rt.remove(&tick).await.unwrap();
    assert!(
        rt.pause(&pod).await.unwrap_err().is_wrong_state(),
        "a pod's members pause, not it"
    );

    // A child jail may have only what its parent has: a pod's allows what
    // one container asks for, and the other keeps its locked profile.
    let open = "allow.raw_sockets=true allow.chflags=true enforce_statfs=1";
    let loose_pod = rt
        .create(&ContainerSpec {
            name: "shop_loose".into(),
            image: IMAGE.into(),
            hostname: Some("loose-0".into()),
            labels: labels("t2", "infra"),
            annotations: BTreeMap::from([
                ("org.freebsd.jail.vnet".to_owned(), "new".to_owned()),
                ("legion.jail".to_owned(), open.to_owned()),
            ]),
            ..Default::default()
        })
        .await
        .unwrap();
    rt.start(&loose_pod).await.unwrap();
    sys.jail_set(&loose_pod, &[("children.max", "4")]).unwrap();
    let mut spec = member("shop_loose_open", &loose_pod, "sleep 300");
    spec.labels = labels("t2", "app");
    spec.annotations
        .insert("legion.jail".into(), format!("{open} securelevel=2"));
    let loose = rt.create(&spec).await.unwrap();
    rt.start(&loose).await.unwrap();
    let mut spec = member("shop_loose_locked", &loose_pod, "sleep 300");
    spec.labels = labels("t2", "app");
    let locked = rt.create(&spec).await.unwrap();
    rt.start(&locked).await.unwrap();
    let names = ["allow.raw_sockets", "allow.chflags", "enforce_statfs"];
    let got = sys
        .jail_get(&format!("{loose_pod}.{loose}"), &names)
        .unwrap();
    assert_eq!(got["allow.raw_sockets"], "true", "{got:?}");
    assert_eq!(got["allow.chflags"], "true", "{got:?}");
    assert_eq!(got["enforce_statfs"], "1", "{got:?}");
    let got = sys
        .jail_get(&format!("{loose_pod}.{locked}"), &names)
        .unwrap();
    assert_eq!(got["allow.raw_sockets"], "false", "{got:?}");
    assert_eq!(got["allow.chflags"], "false", "{got:?}");
    assert_eq!(got["enforce_statfs"], "2", "{got:?}");
    for id in [&loose, &locked, &loose_pod] {
        rt.stop(id, Duration::from_secs(1)).await.unwrap();
        rt.remove(id).await.unwrap();
    }

    // Exec, as the container: its environment, hostname, network.
    let out = rt
        .exec(
            &app,
            &[
                "/bin/sh".into(),
                "-c".into(),
                "echo $FOO; id -u; hostname; ifconfig -l".into(),
            ],
        )
        .await
        .unwrap();
    assert_eq!(out.exit_code, 0, "{out:?}");
    assert_eq!(String::from_utf8_lossy(&out.stdout), "bar\n0\nweb-0\nlo0\n");
    let out = rt.exec(&app, &["/nonexistent".into()]).await.unwrap();
    assert_ne!(out.exit_code, 0);
    // Output past what is kept is read all the same: it ends well.
    let noisy = "dd if=/dev/zero bs=1m count=3 2>/dev/null".to_owned();
    let out = rt
        .exec(&app, &["/bin/sh".into(), "-c".into(), noisy])
        .await
        .unwrap();
    assert_eq!((out.exit_code, out.stdout.len()), (0, 1 << 20));
    // What holds its environment is root's alone.
    use std::os::unix::fs::PermissionsExt;
    let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(&dir.join("jails")), 0o700);
    assert_eq!(
        mode(&dir.join("jails").join(&app).join("record.json")),
        0o600
    );
    // One a signal ends: 128 and the signal, as a shell gives it.
    let out = rt
        .exec(
            &app,
            &["/bin/sh".into(), "-c".into(), "kill -TERM $$".into()],
        )
        .await
        .unwrap();
    assert_eq!(out.exit_code, 143, "{out:?}");
    // With a terminal.
    let mut attached = rt
        .exec_attach(
            &app,
            &[
                "/bin/sh".into(),
                "-c".into(),
                "test -t 0 && test -t 1 && echo isatty; echo hi".into(),
            ],
            false,
            true,
        )
        .await
        .unwrap();
    rt.exec_resize(&attached.id, 100, 40).await.unwrap();
    let mut seen = Vec::new();
    while let Some(c) = attached.output.next().await {
        seen.extend_from_slice(&c.unwrap().data);
    }
    let seen = String::from_utf8_lossy(&seen);
    assert!(seen.contains("isatty") && seen.contains("hi"), "{seen}");
    assert_eq!(rt.exec_exit_code(&attached.id).await.unwrap(), 0);
    // A command that writes and ends at once loses none of it, though its
    // terminal goes with it: once in a while it lost all of it.
    // Before the fix, 300 lost the output within a few.
    for i in 0..300 {
        let mut attached = rt
            .exec_attach(
                &app,
                &[
                    "/bin/sh".into(),
                    "-c".into(),
                    format!("test -t 0 && test -t 1 && echo isatty; echo run {i}"),
                ],
                false,
                true,
            )
            .await
            .unwrap();
        let _ = rt.exec_resize(&attached.id, 100, 40).await;
        let mut seen = Vec::new();
        while let Some(c) = attached.output.next().await {
            seen.extend_from_slice(&c.unwrap().data);
        }
        let seen = String::from_utf8_lossy(&seen);
        assert!(seen.contains(&format!("run {i}")), "run {i}: {seen:?}");
        assert_eq!(rt.exec_exit_code(&attached.id).await.unwrap(), 0);
    }
    let running = |what: &'static str| {
        let child = child.clone();
        move || {
            let out = std::process::Command::new("ps")
                .args(["-J", &child, "-o", "command="])
                .output()
                .unwrap();
            // The command itself, not a shell whose script names it: that
            // runs before the script has done anything.
            String::from_utf8_lossy(&out.stdout)
                .lines()
                .any(|l| l.trim() == what)
        }
    };
    // An exec given up on (a probe timing out) ends, with what it started.
    let slow_cmd: [String; 3] = [
        "/bin/sh".into(),
        "-c".into(),
        "sleep 300 & exec sleep 301".into(),
    ];
    let slow = rt.exec(&app, &slow_cmd);
    assert!(
        tokio::time::timeout(Duration::from_secs(1), slow)
            .await
            .is_err()
    );
    let (bg, fg) = (running("sleep 300"), running("sleep 301"));
    until("the abandoned exec ends", async || !bg() && !fg()).await;
    // A terminal session let go of is hung up, even while a read of its
    // output waits on a command that says nothing more.
    let attached = rt
        .exec_attach(
            &app,
            &[
                "/bin/sh".into(),
                "-c".into(),
                "echo up; exec sleep 302".into(),
            ],
            true,
            true,
        )
        .await
        .unwrap();
    let session = attached.id.clone();
    let mut stream = attached.output;
    let reading = tokio::spawn(async move {
        let mut seen = Vec::new();
        while let Some(Ok(c)) = stream.next().await {
            seen.extend_from_slice(&c.data);
        }
        seen
    });
    let held = running("sleep 302");
    until("the silent command", async || held()).await;
    // Give the output's next read time to start waiting.
    tokio::time::sleep(Duration::from_millis(300)).await;
    reading.abort();
    drop(attached.stdin);
    rt.exec_release(&session).await;
    let held = running("sleep 302");
    until("the released terminal hangs up", async || !held()).await;
    // So does a command without a terminal, and one ignoring the hangup is
    // killed after a grace.
    // And when the command ends on the hangup but leaves behind a child
    // ignoring it, the child is killed all the same.
    for script in [
        "exec sleep 303",
        "trap '' HUP; sleep 304; sleep 304",
        "(trap '' HUP; exec sleep 305) & wait",
    ] {
        let attached = rt
            .exec_attach(
                &app,
                &["/bin/sh".into(), "-c".into(), script.into()],
                true,
                false,
            )
            .await
            .unwrap();
        let what = ["sleep 303", "sleep 304", "sleep 305"]
            .into_iter()
            .find(|w| script.contains(w))
            .unwrap();
        let alive = running(what);
        until("the command", async || alive()).await;
        let session = attached.id.clone();
        drop(attached);
        rt.exec_release(&session).await;
        until("the released command ends", async || !alive()).await;
    }

    // Another member, as another user, that ends.
    let mut spec = member("shop_web_job", &pod, "id -un; exit 3");
    spec.user = Some("nobody".into());
    let job = rt.create(&spec).await.unwrap();
    rt.start(&job).await.unwrap();
    assert_eq!(rt.wait(&job).await.unwrap(), 3);
    assert_eq!(output(&rt, &job).await, "nobody\n");
    let died = tokio::time::timeout(Duration::from_secs(10), events.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(
        (died.action.as_str(), died.actor.id.as_str()),
        ("died", job.as_str())
    );
    assert_eq!(died.exit_code(), Some(3));
    // Its jail went with its process.
    assert!(!sys.jails().unwrap().iter().any(|j| j.name.ends_with(&job)));
    // A command that is not there fails the start.
    let bad = rt
        .create(&member("shop_web_bad", &pod, "true"))
        .await
        .unwrap();
    let mut bad_spec = member("shop_web_bad2", &pod, "true");
    bad_spec.entrypoint = vec!["/no/such".into()];
    let bad2 = rt.create(&bad_spec).await.unwrap();
    let e = rt.start(&bad2).await.unwrap_err();
    assert!(e.to_string().contains("/no/such"), "{e}");

    // A new runtime (an agent restart) finds them.
    drop(rt);
    let rt = runtime(&sys, &images, dir.as_path(), &base);
    let found = rt.list(&[("legion.task.id", "t1")]).await.unwrap();
    assert_eq!(found.len(), 5);
    let state = |id: &str| found.iter().find(|c| c.id == id).unwrap().state.clone();
    assert_eq!(state(&pod), "running");
    assert_eq!(state(&app), "running");
    assert_eq!(state(&job), "exited");
    assert_eq!(state(&bad), "created");

    // Stopping: the stop signal ends the shell.
    let t = Instant::now();
    rt.stop(&app, Duration::from_secs(5)).await.unwrap();
    assert!(t.elapsed() < Duration::from_secs(4), "{:?}", t.elapsed());
    let i = rt.inspect(&app).await.unwrap();
    assert!(!i.state.running);
    assert_eq!(i.state.exit_code, 143);
    // Started again, it runs again.
    rt.start(&app).await.unwrap();
    assert!(rt.inspect(&app).await.unwrap().state.running);
    // One that ignores it is killed after the grace period.
    let stubborn = rt
        .create(&member(
            "shop_web_stubborn",
            &pod,
            "trap '' TERM; echo ready; while :; do sleep 1; done",
        ))
        .await
        .unwrap();
    rt.start(&stubborn).await.unwrap();
    until("the trap", async || {
        output(&rt, &stubborn).await.contains("ready")
    })
    .await;
    let t = Instant::now();
    rt.stop(&stubborn, Duration::from_secs(1)).await.unwrap();
    assert!(t.elapsed() >= Duration::from_secs(1));
    assert_eq!(rt.inspect(&stubborn).await.unwrap().state.exit_code, 137);

    // With its pod stopped, a member's start is refused, and its last
    // exit stays.
    rt.stop(&app, Duration::from_secs(5)).await.unwrap();
    rt.stop(&pod, Duration::from_secs(5)).await.unwrap();
    let e = rt.start(&job).await.unwrap_err();
    assert!(e.to_string().contains("not running"), "{e}");
    let i = rt.inspect(&job).await.unwrap();
    assert_eq!((i.state.running, i.state.exit_code), (false, 3));

    // Removal leaves nothing behind.
    for id in [&app, &job, &bad, &bad2, &stubborn, &pod] {
        rt.remove(id).await.unwrap();
    }
    assert!(rt.list(&[]).await.unwrap().is_empty());
    assert!(
        !sys.jails()
            .unwrap()
            .iter()
            .any(|j| j.name.starts_with(&pod))
    );
    assert!(
        sys.mounts(&dir.as_path().to_string_lossy())
            .unwrap()
            .is_empty()
    );
    assert_eq!(sys.zfs_list(&format!("{base}/jails")).unwrap().len(), 1);
    images.remove(IMAGE).await.unwrap();
    sys.zfs_destroy(&base, true).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

/// Linux images (musl and glibc), and the `ID` their os-release gives.
/// What `legion local` calls: a container with no pod, run supervised and on the
/// caller's output, found by name, and a build's steps on a directory.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs root, LEGION_JAIL_ZFS_ROOT and the network"]
async fn standalone_containers_and_build_steps() {
    use legion_jail::{Step, StepMount, StepNetwork};

    let Ok(root) = std::env::var("LEGION_JAIL_ZFS_ROOT") else {
        legion_sys::live::skip("LEGION_JAIL_ZFS_ROOT not set");
        return;
    };
    let base = format!("{root}/lstand{}", std::process::id());
    let dir = tempfile::Builder::new()
        .prefix("lstand")
        .tempdir_in("/var/tmp")
        .unwrap()
        .keep();
    let sys = Arc::new(Shell::new());
    let images = Arc::new(
        Store::open(
            sys.clone() as Arc<dyn Sys>,
            &format!("{base}/images"),
            &dir.as_path().join("images"),
            Client::new().unwrap(),
        )
        .unwrap(),
    );
    let rt = runtime(&sys, &images, dir.as_path(), &base);
    rt.pull(IMAGE, "t", &[]).await.unwrap();
    let standalone = |name: &str, script: &str| ContainerSpec {
        name: name.to_owned(),
        image: IMAGE.to_owned(),
        entrypoint: vec!["/bin/sh".into(), "-c".into(), script.into()],
        annotations: BTreeMap::from([(
            "legion.jail".to_owned(),
            "allow.raw_sockets=false allow.chflags=false enforce_statfs=2 securelevel=2".to_owned(),
        )]),
        ..Default::default()
    };

    // A supervisor that cannot record the run it started (its run.json a
    // directory here) leaves nothing behind: its process killed, its jail
    // gone, the failure in exit.json (an audit found both left running).
    let unrecorded = rt
        .create(&standalone("unrecorded", "exec sleep 300"))
        .await
        .unwrap();
    let cdir = dir.join("jails").join(&unrecorded);
    std::fs::create_dir_all(cdir.join("run.json/blocked")).unwrap();
    let jail = format!("lunrec{}", std::process::id());
    let made = std::process::Command::new("jail")
        .args(["-i", "-c", &format!("name={jail}"), "path=/", "persist"])
        .output()
        .unwrap();
    assert!(
        made.status.success(),
        "{}",
        String::from_utf8_lossy(&made.stderr)
    );
    let jid = String::from_utf8_lossy(&made.stdout).trim().to_owned();
    let shim = std::process::Command::new(env!("CARGO_BIN_EXE_legion-jail-shim"))
        .args(["supervise", cdir.to_str().unwrap(), &jid])
        .stdin(std::process::Stdio::null())
        .output()
        .unwrap();
    let said = String::from_utf8_lossy(&shim.stdout);
    assert!(said.starts_with("err writing run.json"), "{said}");
    let left = std::process::Command::new("jls")
        .args(["-j", &jid])
        .output()
        .unwrap();
    if left.status.success() {
        let _ = std::process::Command::new("jail")
            .args(["-r", &jid])
            .status();
        panic!(
            "the jail of a start that failed is left: {}",
            String::from_utf8_lossy(&left.stdout)
        );
    }
    let exit = std::fs::read_to_string(cdir.join("exit.json")).unwrap();
    assert!(exit.contains("writing run.json"), "{exit}");
    std::fs::remove_dir_all(cdir.join("run.json")).unwrap();
    rt.remove(&unrecorded).await.unwrap();

    // Supervised: a jail of its own on the host's addresses, locked down
    // as a pod's member is.
    let app = rt
        .create(&standalone("app", "hostname; echo up; exec sleep 60"))
        .await
        .unwrap();
    assert_eq!(rt.find("app").unwrap(), app);
    assert_eq!(rt.find(&app[..12]).unwrap(), app);
    assert!(rt.find("nothing").is_err());
    rt.start(&app).await.unwrap();
    until("the app's output", async || {
        output(&rt, &app).await.contains("up")
    })
    .await;
    assert_eq!(output(&rt, &app).await, "app\nup\n");
    let params = sys
        .jail_get(
            &app,
            &[
                "ip4",
                "vnet",
                "securelevel",
                "devfs_ruleset",
                "allow.chflags",
            ],
        )
        .unwrap();
    assert_eq!(params["ip4"], "inherit", "{params:?}");
    assert_eq!(params["vnet"], "inherit", "{params:?}");
    assert_eq!(params["securelevel"], "2", "{params:?}");
    assert_eq!(params["devfs_ruleset"], "4", "{params:?}");
    assert_eq!(params["allow.chflags"], "false", "{params:?}");
    // An exec on this process's output gives its exit code.
    let code = rt
        .exec_inherit(
            &app,
            &["/bin/sh".into(), "-c".into(), "exit 5".into()],
            false,
            false,
        )
        .await
        .unwrap();
    assert_eq!(code, 5);
    let code = rt
        .exec_inherit(
            &app,
            &["/bin/sh".into(), "-c".into(), "kill -KILL $$".into()],
            false,
            false,
        )
        .await
        .unwrap();
    assert_eq!(code, 137);
    // On this process's terminal, it stays in this process's session, as
    // a shell's foreground child does, rather than leading one that cannot
    // have the terminal.
    // SAFETY: a plain system call.
    let sid = unsafe { libc::getsid(0) };
    let code = rt
        .exec_inherit(
            &app,
            &[
                "/bin/sh".into(),
                "-c".into(),
                format!("[ $(ps -o sid= -p $$) = {sid} ]"),
            ],
            false,
            true,
        )
        .await
        .unwrap();
    assert_eq!(code, 0, "the exec left this process's session");
    // Dropped, an exec takes what it started with it.
    let starts = [
        "/bin/sh".into(),
        "-c".into(),
        "sleep 301 & echo $! > /started.pid; wait".into(),
    ];
    let started = rt.exec_inherit(&app, &starts, false, false);
    assert!(
        tokio::time::timeout(Duration::from_secs(2), started)
            .await
            .is_err()
    );
    let gone = [
        "/bin/sh".into(),
        "-c".into(),
        "! kill -0 $(cat /started.pid)".into(),
    ];
    until("the exec's child to go with it", async || {
        rt.exec(&app, &gone).await.unwrap().exit_code == 0
    })
    .await;
    // And on this process's terminal or input, where it shares this
    // process's group.
    for (stdin, tty) in [(false, true), (true, false)] {
        let started = rt.exec_inherit(&app, &starts, stdin, tty);
        assert!(
            tokio::time::timeout(Duration::from_secs(2), started)
                .await
                .is_err()
        );
        until("the exec's child to go with it", async || {
            rt.exec(&app, &gone).await.unwrap().exit_code == 0
        })
        .await;
    }
    rt.stop(&app, Duration::from_secs(5)).await.unwrap();
    assert!(!rt.inspect(&app).await.unwrap().state.running);

    // A command that cannot run fails its start with the reason, from the
    // supervisor's status pipe; removed straight after, its directory goes
    // even while the supervisor is ending.
    let mut spec = standalone("missing", "");
    spec.entrypoint = vec!["/nonexistent".into()];
    let missing = rt.create(&spec).await.unwrap();
    let err = rt.start(&missing).await.unwrap_err().to_string();
    assert!(err.contains("/nonexistent"), "{err}");
    rt.remove(&missing).await.unwrap();

    // An environment that cannot be passed on is named, not shown: its
    // value may be a Secret, and the error reaches the task's status.
    let mut spec = standalone("leaky", "exit 0");
    spec.env.insert("TOKEN".into(), "s3cr\0et".into());
    let leaky = rt.create(&spec).await.unwrap();
    let err = rt.start(&leaky).await.unwrap_err().to_string();
    assert!(err.contains("TOKEN") && !err.contains("s3cr"), "{err}");
    rt.remove(&leaky).await.unwrap();
    assert!(!dir.join("jails").join(&missing).exists());

    // On this process's output: its exit code, recorded too, and its jail
    // gone after.
    // A remove from another process, as a run that removes itself ends: each
    // gets it done or finds it done. Two runtimes share nothing but the files.
    let run_by = Arc::new(runtime(&sys, &images, dir.as_path(), &base));
    let other = runtime(&sys, &images, dir.as_path(), &base);
    for i in 0..8 {
        let spec = standalone(&format!("race{i}"), "exec sleep 100");
        let id = run_by.create(&spec).await.unwrap();
        let run = tokio::spawn({
            let (rt, id) = (run_by.clone(), id.clone());
            async move {
                rt.run_attached(&id, false, false).await.unwrap();
                rt.remove(&id).await
            }
        });
        until("the racing run", async || {
            other.inspect(&id).await.is_ok_and(|c| c.state.running)
        })
        .await;
        let removed = other.remove(&id).await;
        let own = run.await.unwrap();
        for result in [removed, own] {
            if let Err(e) = result {
                assert!(e.to_string().contains("no such container"), "try {i}: {e}");
            }
        }
        assert!(other.inspect(&id).await.is_err(), "try {i}");
    }

    // A stop from another process as soon as a run can be found, which is
    // during its create: it ends the command, rather than miss it.
    for i in 0..4 {
        let name = format!("stopped{i}");
        let spec = standalone(&name, "exec sleep 100");
        let run = tokio::spawn({
            let rt = run_by.clone();
            async move {
                let (id, held) = rt.create_for_run(&spec).await.unwrap();
                let code = rt.run_attached(&id, false, false).await.unwrap();
                drop(held);
                (id, code)
            }
        });
        until("the run's record", async || other.find(&name).is_ok()).await;
        let id = other.find(&name).unwrap();
        other.stop(&id, Duration::from_secs(10)).await.unwrap();
        let ended = tokio::time::timeout(Duration::from_secs(30), run).await;
        let (_, code) = ended.expect("it outlived its stop").unwrap();
        assert_ne!(code, 0, "try {i}");
        rt.remove(&id).await.unwrap();
    }

    let once = rt.create(&standalone("once", "exit 7")).await.unwrap();
    assert_eq!(rt.run_attached(&once, false, false).await.unwrap(), 7);
    let i = rt.inspect(&once).await.unwrap();
    assert_eq!((i.state.running, i.state.exit_code), (false, 7));
    assert!(!sys.jails().unwrap().iter().any(|j| j.name == once));
    // And again.
    assert_eq!(rt.run_attached(&once, false, false).await.unwrap(), 7);
    // Ended by a signal: 128 and the signal, recorded so too.
    let killed = rt
        .create(&standalone("killed", "kill -KILL $$"))
        .await
        .unwrap();
    assert_eq!(rt.run_attached(&killed, false, false).await.unwrap(), 137);
    assert_eq!(rt.inspect(&killed).await.unwrap().state.exit_code, 137);
    rt.remove(&killed).await.unwrap();
    // `HOSTNAME` once, as a direct exec of env sees each entry (a shell
    // shows only the last): an image that bakes one in is run with the
    // container's hostname, or the spec's own if it sets one.
    let base_image = images.get(IMAGE).unwrap().expect("pulled");
    let mut config = base_image.config.clone();
    config.config.env.push("HOSTNAME=baked-at-build".into());
    let baked = "localhost/baked:1";
    images
        .register_built_image(
            &images.pin().unwrap(),
            &legion_image::Reference::parse(baked).unwrap(),
            config,
            base_image.layers.clone(),
            base_image.layer_descriptors.clone(),
        )
        .await
        .unwrap();
    for (set, want) in [(None, "real-name"), (Some("x"), "x")] {
        let spec = ContainerSpec {
            name: "envy".into(),
            image: baked.into(),
            hostname: Some("real-name".into()),
            entrypoint: vec!["/usr/bin/env".into()],
            env: set
                .map(|h| BTreeMap::from([("HOSTNAME".to_owned(), h.to_owned())]))
                .unwrap_or_default(),
            ..Default::default()
        };
        let id = rt.create(&spec).await.unwrap();
        rt.start(&id).await.unwrap();
        until("env's end", async || {
            !rt.inspect(&id).await.unwrap().state.running
        })
        .await;
        let out = output(&rt, &id).await;
        let hosts: Vec<&str> = out.lines().filter(|l| l.starts_with("HOSTNAME=")).collect();
        assert_eq!(hosts, [format!("HOSTNAME={want}").as_str()], "{out}");
        rt.remove(&id).await.unwrap();
    }
    images.remove(baked).await.unwrap();
    // Stopped while it runs, from another task with a runtime of its own
    // (as another `legion local stop` is): its command is sent the stop signal,
    // not this process a SIGTERM, and ends as it chooses; the run then
    // returns, and the caller's cleanup (as `--rm`) leaves nothing.
    let trapped = rt
        .create(&standalone(
            "trapped",
            "trap \"exit 7\" TERM; sleep 60 & wait",
        ))
        .await
        .unwrap();
    let stopper = {
        let other = runtime(&sys, &images, dir.as_path(), &base);
        let id = trapped.clone();
        let sys = sys.clone();
        tokio::spawn(async move {
            // Its trap set: the shell has started `sleep` (a stop before
            // that ends it as TERM does any shell).
            let deadline = Instant::now() + Duration::from_secs(20);
            loop {
                let running = other.inspect(&id).await.unwrap().state.running;
                let sleeping = running
                    && sys.jail_get(&id, &["jid"]).is_ok_and(|p| {
                        std::process::Command::new("pgrep")
                            .args(["-j", &p["jid"], "-x", "sleep"])
                            .output()
                            .is_ok_and(|o| o.status.success())
                    });
                if sleeping {
                    break;
                }
                assert!(Instant::now() < deadline, "timed out waiting for its sleep");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            let begun = Instant::now();
            other.stop(&id, Duration::from_secs(20)).await.unwrap();
            begun.elapsed()
        })
    };
    let code = rt.run_attached(&trapped, false, false).await;
    let took = stopper.await.unwrap();
    assert_eq!(code.unwrap(), 7);
    assert!(took < Duration::from_secs(5), "stop took {took:?}");
    assert_eq!(rt.inspect(&trapped).await.unwrap().state.exit_code, 7);
    rt.remove(&trapped).await.unwrap();
    assert!(rt.find(&trapped).is_err());
    assert!(!dir.join("jails").join(&trapped).exists());
    assert!(!sys.jails().unwrap().iter().any(|j| j.name == trapped));
    let left: Vec<String> = sys.mounts(&dir.as_path().to_string_lossy()).unwrap();
    assert!(!left.iter().any(|m| m.contains(&trapped)), "{left:?}");
    // A create whose future is dropped while it makes the root is made
    // all the same, and listed, so that it can be removed.
    let spec = standalone("dropped", "true");
    let dropped = rt.create(&spec);
    assert!(tokio::time::timeout(Duration::ZERO, dropped).await.is_err());
    until("the dropped create's record", async || {
        rt.find("dropped").is_ok()
    })
    .await;
    rt.remove(&rt.find("dropped").unwrap()).await.unwrap();
    // Its future dropped while it runs: the same, and recorded as ended.
    let long = rt.create(&standalone("long", "sleep 60")).await.unwrap();
    let attached = rt.run_attached(&long, false, false);
    assert!(
        tokio::time::timeout(Duration::from_secs(2), attached)
            .await
            .is_err()
    );
    assert!(!rt.inspect(&long).await.unwrap().state.running);
    assert!(!sys.jails().unwrap().iter().any(|j| j.name == long));
    let left: Vec<String> = sys.mounts(&dir.as_path().to_string_lossy()).unwrap();
    assert!(
        !left
            .iter()
            .any(|m| m.contains(&long) && m.ends_with("/dev")),
        "{left:?}"
    );

    // Confined to some CPUs from its jail's start.
    let mut spec = standalone("pinned", "exec sleep 60");
    spec.annotations
        .insert("org.freebsd.jail.cpuset".into(), "1".into());
    let pinned = rt.create(&spec).await.unwrap();
    rt.start(&pinned).await.unwrap();
    let jid = &sys.jail_get(&pinned, &["jid"]).unwrap()["jid"];
    let mask = std::process::Command::new("cpuset")
        .args(["-g", "-j", jid])
        .output()
        .unwrap();
    let mask = String::from_utf8_lossy(&mask.stdout).into_owned();
    // Its CPUs first, then its memory domains.
    assert_eq!(
        mask.lines().next(),
        Some(format!("jail {jid} mask: 1").as_str()),
        "{mask}"
    );
    rt.remove(&pinned).await.unwrap();
    let mut spec = standalone("badcpus", "true");
    spec.annotations
        .insert("org.freebsd.jail.cpuset".into(), "all".into());
    assert!(rt.create(&spec).await.is_err());

    // Removed right after its last connection closed: its jail is dying a
    // while yet (the socket's TIME_WAIT holds it), its root still busy.
    // The host's nc (and the libraries it needs beyond the image's) serves
    // one connection and closes it first, so the TIME_WAIT is the jail's.
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut spec = standalone("server", &format!("echo hi | nc -N -l 127.0.0.1 {port}"));
    for f in [
        "/usr/bin/nc",
        "/lib/libipsec.so.4",
        "/lib/libsbuf.so.6",
        "/lib/libstats.so.0",
    ] {
        spec.mounts.push(Mount {
            destination: f.to_owned(),
            kind: "nullfs".to_owned(),
            source: f.to_owned(),
            options: vec!["ro".to_owned()],
        });
    }
    let server = rt.create(&spec).await.unwrap();
    rt.start(&server).await.unwrap();
    let mut said = String::new();
    until("the server's answer", async || {
        use std::io::Read;
        match std::net::TcpStream::connect(("127.0.0.1", port)) {
            Ok(mut c) => {
                c.read_to_string(&mut said).unwrap();
                true
            }
            Err(_) => false,
        }
    })
    .await;
    assert_eq!(said, "hi\n");
    assert_eq!(rt.wait(&server).await.unwrap(), 0);
    rt.remove(&server).await.unwrap();
    assert!(rt.find("server").is_err());

    for id in [&app, &once, &long] {
        rt.remove(id).await.unwrap();
    }
    assert!(rt.list(&[]).await.unwrap().is_empty());

    // Without a dataset for them, roots are copies of the image.
    let copies = JailRuntime::new(
        sys.clone() as Arc<dyn Sys>,
        images.clone(),
        Config {
            state_dir: dir.as_path().join("copies"),
            dataset: None,
            shim: vec![env!("CARGO_BIN_EXE_legion-jail-shim").into()],
            prune_images: false,
        },
    )
    .unwrap();
    let copy = copies
        .create(&standalone("copy", "test -x /bin/sh && exit 6"))
        .await
        .unwrap();
    let copy_root = dir.as_path().join("copies").join(&copy).join("root");
    assert!(copy_root.join("bin/sh").is_file());
    assert!(
        !sys.mounts(&dir.as_path().join("copies").to_string_lossy())
            .unwrap()
            .iter()
            .any(|m| std::path::Path::new(m) == copy_root),
        "a plain directory, not a clone"
    );
    assert_eq!(copies.run_attached(&copy, false, false).await.unwrap(), 6);
    copies.remove(&copy).await.unwrap();
    assert!(!copy_root.exists());

    // Build steps, on a plain directory (here a clone of the image).
    let image = images.get(IMAGE).unwrap().unwrap();
    let build = dir.as_path().join("build");
    std::fs::create_dir(&build).unwrap();
    sys.zfs_clone(
        &images.snapshot(&image).unwrap(),
        &format!("{base}/build"),
        &[("mountpoint", &build.to_string_lossy())],
    )
    .unwrap();
    let resolv_before = std::fs::read(build.join("etc/resolv.conf")).ok();
    let out = dir.as_path().join("out");
    std::fs::create_dir(&out).unwrap();
    // Written by nobody too.
    std::fs::set_permissions(&out, std::os::unix::fs::PermissionsExt::from_mode(0o777)).unwrap();
    let mounts = [
        StepMount::Nullfs {
            source: out.clone(),
            target: "/legion-out".into(),
            read_only: false,
        },
        StepMount::Tmpfs {
            target: "/legion-scratch".into(),
            size: Some(1 << 20),
        },
    ];
    let argv = |script: &str| vec!["/bin/sh".to_owned(), "-c".to_owned(), script.to_owned()];
    let script = "id -un > /legion-out/user; pwd > /legion-out/pwd; \
        test -s /etc/resolv.conf && echo yes > /legion-out/resolver; \
        : > /legion-scratch/x; : > /flagged && chflags schg /flagged && echo ok > /legion-out/chflags; \
        echo $GREETING > /legion-out/env";
    let step = Step {
        name: "lstand_step",
        root: &build,
        argv: &argv(script),
        env: &["GREETING=hello".to_owned()],
        user: "",
        work_dir: "/srv/app",
        mounts: &mounts,
        network: StepNetwork::Host,
        params: &[],
        cpuset: None,
    };
    assert_eq!(rt.run_step(&step).await.unwrap(), 0);
    let read = |f: &str| std::fs::read_to_string(out.join(f)).unwrap_or_default();
    assert_eq!(read("user"), "root\n");
    assert_eq!(read("pwd"), "/srv/app\n");
    assert_eq!(read("chflags"), "ok\n", "a step may set file flags");
    assert_eq!(read("env"), "hello\n");
    if std::path::Path::new("/etc/resolv.conf").exists() {
        assert_eq!(read("resolver"), "yes\n", "the host's resolver is lent");
    }
    // As another user, from the root's /etc/passwd.
    let as_nobody = Step {
        user: "nobody",
        argv: &argv("id -un > /legion-out/who"),
        ..step
    };
    assert_eq!(rt.run_step(&as_nobody).await.unwrap(), 0);
    assert_eq!(read("who"), "nobody\n");
    // What the step made for its mounts and its resolver went; what it
    // wrote stayed.
    assert!(!build.join("legion-out").exists());
    assert!(!build.join("legion-scratch").exists());
    assert_eq!(
        std::fs::read(build.join("etc/resolv.conf")).ok(),
        resolv_before
    );
    assert!(build.join("srv/app").is_dir() && build.join("flagged").exists());
    // Without a network: only lo0; and its exit code.
    let alone = Step {
        argv: &argv("ifconfig -l > /legion-out/ifs; exit 3"),
        network: StepNetwork::None,
        ..step
    };
    assert_eq!(rt.run_step(&alone).await.unwrap(), 3);
    assert_eq!(read("ifs"), "lo0\n");
    // On some CPUs only (the host's cpuset, and the libraries it needs, to
    // tell from inside).
    let mut with_cpuset = mounts.to_vec();
    for f in ["/usr/bin/cpuset", "/lib/libjail.so.1", "/lib/libutil.so.10"] {
        with_cpuset.push(StepMount::Nullfs {
            source: f.into(),
            target: f.into(),
            read_only: true,
        });
    }
    let pinned = Step {
        argv: &argv("cpuset -g > /legion-out/cpus"),
        mounts: &with_cpuset,
        cpuset: Some("0-1"),
        ..step
    };
    assert_eq!(rt.run_step(&pinned).await.unwrap(), 0);
    assert!(read("cpus").contains("mask: 0, 1\n"), "{}", read("cpus"));
    let bad = Step {
        cpuset: Some("0;reboot"),
        ..step
    };
    assert!(rt.run_step(&bad).await.is_err());
    // Its future dropped while it runs: all of that goes all the same.
    let slow = Step {
        argv: &argv("sleep 60"),
        ..step
    };
    assert!(
        tokio::time::timeout(Duration::from_secs(2), rt.run_step(&slow))
            .await
            .is_err()
    );
    assert!(!build.join("legion-out").exists());
    assert!(!build.join("legion-scratch").exists());
    assert_eq!(
        std::fs::read(build.join("etc/resolv.conf")).ok(),
        resolv_before
    );
    let steps = dir.as_path().join("jails/.steps");
    assert!(!steps.exists() || std::fs::read_dir(&steps).unwrap().next().is_none());
    assert!(!sys.jails().unwrap().iter().any(|j| j.name == "lstand_step"));
    assert!(
        sys.mounts(&build.to_string_lossy())
            .unwrap()
            .iter()
            .all(|m| std::path::Path::new(m) == build),
        "only the root's own dataset is mounted"
    );
    let _ = std::process::Command::new("chflags")
        .args(["noschg", &build.join("flagged").to_string_lossy()])
        .status();

    sys.zfs_destroy(&format!("{base}/build"), true).unwrap();
    images.remove(IMAGE).await.unwrap();
    sys.zfs_destroy(&base, true).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}
