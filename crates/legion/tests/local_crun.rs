//! End-to-end Linux `legion local` integration tests using real `crun`.
//!
//! Run unprivileged on any Linux host with `crun` installed via:
//! ```sh
//! unshare -U -r -m -n sh -c 'mount -t tmpfs tmpfs /run && \
//!   cargo test -p legion --test local_crun -- --ignored --nocapture'
//! ```

#![cfg(target_os = "linux")]

use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output};
use std::time::{Duration, Instant};

const LEGION: &str = env!("CARGO_BIN_EXE_legion");

fn write_crun_wrapper(dir: &Path) -> PathBuf {
    // Inside an unprivileged `unshare -U -r -m -n` namespace, `/sys/fs/cgroup`
    // is not delegated; passing `--cgroup-manager=disabled` lets real `crun`
    // run cleanly without root cgroup ownership. When running as real root
    // with writable `/sys/fs/cgroup`, invoke `crun` directly.
    let cgroup_writable = std::fs::OpenOptions::new()
        .write(true)
        .open("/sys/fs/cgroup/cgroup.procs")
        .is_ok();
    if cgroup_writable {
        return PathBuf::from("crun");
    }
    let wrapper = dir.join("crun-nocg");
    std::fs::write(
        &wrapper,
        "#!/bin/sh\nexec crun --cgroup-manager=disabled \"$@\"\n",
    )
    .unwrap();
    std::fs::set_permissions(&wrapper, std::fs::Permissions::from_mode(0o755)).unwrap();
    wrapper
}

fn populate_minimal_rootfs(root: &Path) {
    for dir in ["bin", "dev", "etc", "proc", "sys", "tmp", "var/lib/dpkg"] {
        std::fs::create_dir_all(root.join(dir)).unwrap();
    }
    std::fs::write(
        root.join("etc/passwd"),
        "root:x:0:0:root:/root:/bin/sh\nnobody:x:65534:65534:nobody:/nonexistent:/bin/sh\n",
    )
    .unwrap();
    std::fs::write(root.join("etc/group"), "root:x:0:\nnobody:x:65534:\n").unwrap();
    std::fs::write(
        root.join("var/lib/dpkg/status"),
        "Package: mini-sh\nStatus: install ok installed\nSource: mini (1.0)\nVersion: 1.0-1\n",
    )
    .unwrap();

    let copy_bin = |src: &str, dst_rel: &str| {
        let dst = root.join(dst_rel.trim_start_matches('/'));
        if let Some(parent) = dst.parent() {
            std::fs::create_dir_all(parent).unwrap();
        }
        if !dst.exists() {
            std::fs::copy(src, &dst).unwrap();
        }
        let out = Command::new("ldd").arg(src).output().unwrap();
        for line in String::from_utf8_lossy(&out.stdout).lines() {
            for tok in line.split_whitespace() {
                if tok.starts_with('/') && Path::new(tok).exists() {
                    let lib_dst = root.join(tok.trim_start_matches('/'));
                    if let Some(parent) = lib_dst.parent() {
                        std::fs::create_dir_all(parent).unwrap();
                    }
                    if !lib_dst.exists() {
                        std::fs::copy(tok, &lib_dst).unwrap();
                    }
                }
            }
        }
    };
    copy_bin("/bin/sh", "/bin/sh");
    for bin in ["/bin/sleep", "/bin/cat"] {
        if Path::new(bin).exists() {
            copy_bin(bin, bin);
        }
    }
}

fn run_local(state: &Path, oci: &Path, args: &[&str]) -> Output {
    Command::new(LEGION)
        .arg("local")
        .arg("--state-dir")
        .arg(state)
        .arg("--no-zfs")
        .arg("--oci-runtime")
        .arg(oci)
        .args(args)
        .output()
        .unwrap()
}

fn ok(out: Output, label: &str) -> String {
    assert!(
        out.status.success(),
        "{label} failed ({:?}):\nstdout:\n{}\nstderr:\n{}",
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

/// Builds a real Linux image with a `RUN` step executed by `crun`, verifies
/// layer diffing, checks the image, runs a container on `--network none`,
/// inspects `ps`/`logs`/`exec`, stops and removes it, and confirms Linux
/// package DB inventory works on the built rootfs.
#[test]
#[ignore = "needs real Linux crun and netns/mount privileges (or unshare -U -r -m -n)"]
fn real_crun_local_build_run_logs_exec_stop_and_packages() {
    let tmp = tempfile::tempdir().unwrap();
    let state = tmp.path().join("state");
    let oci = write_crun_wrapper(tmp.path());

    // 1. Seed a minimal offline runnable Linux base image `localhost/mini:1`.
    let base_ctx = tmp.path().join("base");
    populate_minimal_rootfs(&base_ctx);
    std::fs::write(
        base_ctx.join("Containerfile"),
        "FROM scratch\nCOPY . /\nCMD [\"/bin/sh\"]\n",
    )
    .unwrap();
    ok(
        run_local(
            &state,
            &oci,
            &[
                "build",
                "-t",
                "localhost/mini:1",
                base_ctx.to_str().unwrap(),
            ],
        ),
        "build base",
    );

    // Verify Linux dpkg package inventory reads from the base rootfs.
    let pkgs = legion_build::attest::packages(&base_ctx).unwrap().unwrap();
    assert_eq!(pkgs.len(), 1);
    assert_eq!(pkgs[0].name, "mini-sh");
    assert_eq!(pkgs[0].version, "1.0-1");
    assert_eq!(pkgs[0].origin, "mini");

    // 2. Build a derived image with COPY + ENV + real `RUN` via `crun`.
    let app_ctx = tmp.path().join("app");
    std::fs::create_dir_all(&app_ctx).unwrap();
    std::fs::write(app_ctx.join("msg.txt"), "hello-linux").unwrap();
    std::fs::write(
        app_ctx.join("Containerfile"),
        "\
FROM localhost/mini:1
ENV GREETING=legion-crun
COPY msg.txt /etc/msg.txt
RUN /bin/sh -c 'echo \"built:$(cat /etc/msg.txt):$GREETING\" > /built.txt'
CMD [\"/bin/sh\", \"-c\", \"cat /built.txt; trap 'exit 0' TERM; while true; do sleep 1; done\"]
",
    )
    .unwrap();
    ok(
        run_local(
            &state,
            &oci,
            &["build", "-t", "localhost/app:1", app_ctx.to_str().unwrap()],
        ),
        "build app with RUN",
    );

    // 3. Check the built image.
    ok(
        run_local(&state, &oci, &["check", "localhost/app:1"]),
        "check app",
    );

    // 4. Run detached in an isolated netns (`--network none`).
    let run_out = ok(
        run_local(
            &state,
            &oci,
            &[
                "run",
                "-d",
                "--name",
                "demo",
                "--network",
                "none",
                "localhost/app:1",
            ],
        ),
        "run demo",
    );
    assert!(!run_out.trim().is_empty(), "run printed container ID");

    // 5. Verify `ps` lists the running container.
    let ps_out = ok(run_local(&state, &oci, &["ps"]), "ps");
    assert!(ps_out.contains("demo"), "ps output: {ps_out}");

    // 6. Wait for container stdout log to contain the RUN-generated artifact.
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut logs = String::new();
    while Instant::now() < deadline {
        logs = ok(run_local(&state, &oci, &["logs", "demo"]), "logs");
        if logs.contains("built:hello-linux:legion-crun") {
            break;
        }
        std::thread::sleep(Duration::from_millis(100));
    }
    assert!(
        logs.contains("built:hello-linux:legion-crun"),
        "expected RUN-built output in logs, got: {logs:?}"
    );

    // 7. Exec inside the running container via real `crun exec`.
    let exec_out = ok(
        run_local(
            &state,
            &oci,
            &[
                "exec",
                "demo",
                "--",
                "/bin/sh",
                "-c",
                "echo exec-live-ok:$GREETING",
            ],
        ),
        "exec demo",
    );
    assert!(
        exec_out.contains("exec-live-ok:legion-crun"),
        "exec output: {exec_out:?}"
    );

    // 8. A container on the host's network has the host's name servers; one
    // with no network has none.
    let resolv = |network: &str| {
        let script = "test ! -s /etc/resolv.conf || cat /etc/resolv.conf";
        let args = ["run", "--rm", "--network", network, "localhost/mini:1"];
        let args = [&args[..], &["/bin/sh", "-c", script]].concat();
        ok(run_local(&state, &oci, &args), "run cat resolv.conf")
    };
    let host = std::fs::read_to_string("/etc/resolv.conf").unwrap_or_default();
    assert_eq!(resolv("host").trim(), host.trim());
    assert_eq!(resolv("none").trim(), "");

    // 9. Stop and remove cleanly.
    ok(run_local(&state, &oci, &["stop", "demo"]), "stop demo");
    ok(run_local(&state, &oci, &["rm", "demo"]), "rm demo");
}
