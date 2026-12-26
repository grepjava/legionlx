//! OCI Runtime Specification v1.0.2 `config.json` generator for `crun`
//! (and compatible OCI runtimes such as `runc`).

use std::path::Path;

use serde_json::{Value, json};

use crate::state::Record;
use crate::{ANNOTATION_MLOCK, ANNOTATION_SYSV};

const DEFAULT_PATH: &str = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin";
const DEFAULT_NOFILE: u64 = 65_536;

/// Default unprivileged Linux capability set for Legion containers.
/// Omits `CAP_NET_RAW`, `CAP_IPC_LOCK`, `CAP_LINUX_IMMUTABLE`, `CAP_SYS_ADMIN`,
/// `CAP_SYS_PTRACE`, etc. unless explicitly allowed by the pod security policy.
const BASE_CAPS: &[&str] = &[
    "CAP_AUDIT_WRITE",
    "CAP_CHOWN",
    "CAP_DAC_OVERRIDE",
    "CAP_FOWNER",
    "CAP_FSETID",
    "CAP_KILL",
    "CAP_MKNOD",
    "CAP_NET_BIND_SERVICE",
    "CAP_SETFCAP",
    "CAP_SETGID",
    "CAP_SETPCAP",
    "CAP_SETUID",
];

/// High-risk kernel syscalls denied by the default seccomp profile.
const DENIED_SYSCALLS: &[&str] = &[
    "acct",
    "add_key",
    "adjtimex",
    "bpf",
    "clock_adjtime",
    "clock_settime",
    "delete_module",
    "finit_module",
    "init_module",
    "io_uring_enter",
    "io_uring_register",
    "io_uring_setup",
    "kexec_file_load",
    "kexec_load",
    "keyctl",
    "mount",
    "name_to_handle_at",
    "open_by_handle_at",
    "perf_event_open",
    "pivot_root",
    "reboot",
    "request_key",
    "setns",
    "settimeofday",
    "swapoff",
    "swapon",
    "umount2",
    "unshare",
    "userfaultfd",
];

const MASKED_PATHS: &[&str] = &[
    "/proc/acpi",
    "/proc/asound",
    "/proc/kcore",
    "/proc/keys",
    "/proc/latency_stats",
    "/proc/sched_debug",
    "/proc/scsi",
    "/proc/timer_list",
    "/proc/timer_stats",
    "/sys/firmware",
];

const READONLY_PATHS: &[&str] = &[
    "/proc/bus",
    "/proc/fs",
    "/proc/irq",
    "/proc/sys",
    "/proc/sysrq-trigger",
];

/// Extra mount (used by build steps for tmpfs mounts).
#[derive(Debug, Clone)]
pub struct ExtraMount {
    pub destination: String,
    pub mount_type: String,
    pub source: String,
    pub options: Vec<String>,
}

/// Options controlling OCI bundle generation.
#[derive(Debug, Clone, Default)]
pub struct BundleOpts {
    /// Allocate a terminal on the container's init process.
    pub terminal: bool,
    /// Create a fresh private network namespace (used for isolated build steps).
    pub private_netns: bool,
    /// Extra mounts beyond `rec.mounts` (e.g. tmpfs mounts in build steps).
    pub extra_mounts: Vec<ExtraMount>,
    /// Disable seccomp filtering (used only for privileged/rootless testing if needed).
    pub no_seccomp: bool,
    /// Omit cgroupsPath (used for transient build steps or when cgroups are not requested).
    pub no_cgroup: bool,
}

/// Reads an optional small plain file from the container's rootfs (such as
/// `/etc/passwd` or `/etc/group`) without following symlinks outside the root
/// or blocking on FIFOs.
fn read_rootfs_file(root: &Path, rel: &str) -> String {
    use std::io::Read;
    let Ok(path) = crate::inroot::resolve(root, rel, true) else {
        return String::new();
    };
    let Ok(f) = std::fs::File::open(path) else {
        return String::new();
    };
    let Ok(meta) = f.metadata() else {
        return String::new();
    };
    if !meta.is_file() || meta.len() > (1 << 20) {
        return String::new();
    }
    let mut text = String::new();
    let _ = f.take(1 << 20).read_to_string(&mut text);
    text
}

/// Resolves `rec.user` against `<rec.root>/etc/passwd` and `/etc/group`.
pub fn resolve_user(rec: &Record) -> Result<crate::users::Account, String> {
    let passwd = read_rootfs_file(&rec.root, "/etc/passwd");
    let group = read_rootfs_file(&rec.root, "/etc/group");
    crate::users::resolve(&rec.user, &passwd, &group)
}

fn param_true(rec: &Record, key: &str) -> bool {
    rec.params
        .iter()
        .rev()
        .find(|(k, _)| k == key)
        .is_some_and(|(_, v)| v == "true" || v == "1")
}

/// Computes the OCI Linux capabilities for `rec` from Legion's security policy.
pub fn capabilities(rec: &Record) -> Vec<String> {
    let mut caps: Vec<String> = BASE_CAPS.iter().map(|s| (*s).to_owned()).collect();
    if param_true(rec, "allow.raw_sockets") {
        caps.push("CAP_NET_RAW".to_owned());
    }
    if param_true(rec, "allow.mlock")
        || rec
            .annotations
            .get(ANNOTATION_MLOCK)
            .is_some_and(|v| v == "true")
    {
        caps.push("CAP_IPC_LOCK".to_owned());
    }
    if param_true(rec, "allow.chflags") {
        caps.push("CAP_LINUX_IMMUTABLE".to_owned());
    }
    caps
}

/// Whether the container's security policy requests SysV IPC sharing.
pub fn wants_sysv_ipc(rec: &Record) -> bool {
    ANNOTATION_SYSV
        .iter()
        .any(|(ann, _)| rec.annotations.contains_key(*ann))
        || rec
            .params
            .iter()
            .any(|(k, v)| matches!(k.as_str(), "sysvmsg" | "sysvsem" | "sysvshm") && v != "disable")
}

/// Builds an OCI `process` object for `crun exec --process <file>` (or for a
/// container's `config.json`), preserving the container's resolved user,
/// environment, working directory, capabilities, and `noNewPrivileges`.
pub fn build_exec_process(rec: &Record, argv: &[String], terminal: bool) -> Result<Value, String> {
    if argv.is_empty() {
        return Err(format!("{}: no command to run", rec.name));
    }
    let user = resolve_user(rec)?;
    let mut env = rec.env.clone();
    let has_env = |env: &[String], k: &str| env.iter().any(|e| e.split('=').next() == Some(k));
    if !has_env(&env, "PATH") {
        env.push(format!("PATH={DEFAULT_PATH}"));
    }
    if !has_env(&env, "HOME") {
        env.push(format!("HOME={}", user.home));
    }
    if terminal && !has_env(&env, "TERM") {
        env.push("TERM=xterm".to_owned());
    }

    let caps = capabilities(rec);
    let nofile = rec.limits.openfiles.unwrap_or(DEFAULT_NOFILE);
    let cwd = if rec.work_dir.is_empty() {
        "/"
    } else {
        rec.work_dir.as_str()
    };

    let mut user_obj = json!({
        "uid": user.uid,
        "gid": user.gid,
        // Said, as not every runtime has a default: `runc` leaves it this
        // process's, and what a build step makes would depend on it.
        "umask": 0o022,
    });
    if !user.groups.is_empty() {
        user_obj["additionalGids"] = json!(user.groups);
    }

    Ok(json!({
        "terminal": terminal,
        "user": user_obj,
        "args": argv,
        "env": env,
        "cwd": cwd,
        "capabilities": {
            "bounding": caps,
            "effective": caps,
            "inheritable": [],
            "permitted": caps,
            "ambient": []
        },
        "rlimits": [
            {
                "type": "RLIMIT_NOFILE",
                "hard": nofile,
                "soft": nofile
            }
        ],
        "noNewPrivileges": true
    }))
}

/// Builds an OCI Runtime Specification v1.0.2 JSON document for `rec`.
pub fn build_spec(rec: &Record, opts: &BundleOpts) -> Result<Value, String> {
    let process = build_exec_process(rec, &rec.argv, opts.terminal)?;

    // Standard OCI virtual mounts.
    let mut mounts = vec![
        json!({
            "destination": "/proc",
            "type": "proc",
            "source": "proc"
        }),
        json!({
            "destination": "/dev",
            "type": "tmpfs",
            "source": "tmpfs",
            "options": ["nosuid", "strictatime", "mode=755", "size=65536k"]
        }),
        json!({
            "destination": "/dev/pts",
            "type": "devpts",
            "source": "devpts",
            "options": ["nosuid", "noexec", "newinstance", "ptmxmode=0666", "mode=0620"]
        }),
        json!({
            "destination": "/dev/shm",
            "type": "tmpfs",
            "source": "shm",
            "options": ["nosuid", "noexec", "nodev", "mode=1777", "size=65536k"]
        }),
        json!({
            "destination": "/dev/mqueue",
            "type": "mqueue",
            "source": "mqueue",
            "options": ["nosuid", "noexec", "nodev"]
        }),
        json!({
            "destination": "/sys",
            "type": "sysfs",
            "source": "sysfs",
            "options": ["nosuid", "noexec", "nodev", "ro"]
        }),
        json!({
            "destination": "/sys/fs/cgroup",
            "type": "cgroup",
            "source": "cgroup",
            "options": ["nosuid", "noexec", "nodev", "relatime", "ro"]
        }),
    ];

    for m in &rec.mounts {
        let mut options = vec!["rbind".to_owned()];
        options.push(if m.read_only { "ro" } else { "rw" }.to_owned());
        mounts.push(json!({
            "destination": m.destination,
            "type": "bind",
            "source": m.source,
            "options": options
        }));
    }

    for m in &opts.extra_mounts {
        mounts.push(json!({
            "destination": m.destination,
            "type": m.mount_type,
            "source": m.source,
            "options": m.options
        }));
    }

    // Linux namespaces.
    let mut namespaces = vec![
        json!({ "type": "pid" }),
        json!({ "type": "mount" }),
        json!({ "type": "uts" }),
        json!({ "type": "ipc" }),
        json!({ "type": "cgroup" }),
    ];
    if let Some(netns) = &rec.netns {
        namespaces.push(json!({
            "type": "network",
            "path": format!("/run/netns/{netns}")
        }));
    } else if opts.private_netns {
        namespaces.push(json!({ "type": "network" }));
    }

    // Linux cgroups v2 resources.
    let mut resources = serde_json::Map::new();
    if let Some(mem) = rec.limits.memory_bytes {
        resources.insert("memory".to_owned(), json!({ "limit": mem }));
    }
    let mut cpu = serde_json::Map::new();
    if let Some(quota) = rec.limits.cpu_quota_us {
        let period = rec
            .limits
            .cpu_period_us
            .unwrap_or(legion_sys::cgroup::DEFAULT_CPU_PERIOD_US);
        cpu.insert("quota".to_owned(), json!(quota));
        cpu.insert("period".to_owned(), json!(period));
    }
    if let Some(cpus) = &rec.limits.cpuset_cpus {
        cpu.insert("cpus".to_owned(), json!(cpus));
    }
    if !cpu.is_empty() {
        resources.insert("cpu".to_owned(), Value::Object(cpu));
    }
    if let Some(pids) = rec.limits.pids_max {
        resources.insert("pids".to_owned(), json!({ "limit": pids }));
    }

    let mut linux = serde_json::Map::new();
    linux.insert("namespaces".to_owned(), Value::Array(namespaces));
    if !opts.no_cgroup
        && let Some(cg) = &rec.cgroup
    {
        // Leading `/` ensures crun creates `/sys/fs/cgroup/<cg>` directly rather
        // than relative to the daemon's systemd slice, matching `legion_sys::cgroup`.
        let abs = format!("/{}", cg.trim_start_matches('/'));
        linux.insert("cgroupsPath".to_owned(), json!(abs));
    }
    if !resources.is_empty() {
        linux.insert("resources".to_owned(), Value::Object(resources));
    }
    linux.insert("maskedPaths".to_owned(), json!(MASKED_PATHS));
    linux.insert("readonlyPaths".to_owned(), json!(READONLY_PATHS));
    if !opts.no_seccomp {
        linux.insert("seccomp".to_owned(), default_seccomp());
    }

    Ok(json!({
        "ociVersion": "1.0.2",
        "root": {
            "path": rec.root.to_string_lossy(),
            "readonly": false
        },
        "hostname": rec.hostname,
        "process": process,
        "mounts": mounts,
        "linux": Value::Object(linux)
    }))
}

fn default_seccomp() -> Value {
    let archs = match std::env::consts::ARCH {
        "x86_64" => vec!["SCMP_ARCH_X86_64", "SCMP_ARCH_X86", "SCMP_ARCH_X32"],
        "aarch64" => vec!["SCMP_ARCH_AARCH64", "SCMP_ARCH_ARM"],
        "riscv64" => vec!["SCMP_ARCH_RISCV64"],
        _ => vec!["SCMP_ARCH_X86_64"],
    };
    json!({
        "defaultAction": "SCMP_ACT_ALLOW",
        "architectures": archs,
        "syscalls": [
            {
                "names": DENIED_SYSCALLS,
                "action": "SCMP_ACT_ERRNO",
                "errnoRet": libc::EPERM
            }
        ]
    })
}

/// Writes `bundle_dir/config.json` with `0o600` permissions (the spec contains
/// container environment variables, which may hold secrets).
pub fn write_bundle(bundle_dir: &Path, spec: &Value) -> std::io::Result<()> {
    std::fs::create_dir_all(bundle_dir)?;
    crate::state::write(bundle_dir, "config.json", spec)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;

    use super::*;
    use crate::state::{Limits, Mount};

    fn sample_record(root: PathBuf) -> Record {
        Record {
            id: "abc123".into(),
            name: "app".into(),
            image: "nginx:1".into(),
            created: 1,
            labels: BTreeMap::new(),
            annotations: BTreeMap::new(),
            parent: Some("pod1".into()),
            standalone: false,
            netns: Some("pod1".into()),
            cgroup: Some("legion/pod1/abc123".into()),
            root,
            dataset: None,
            argv: vec!["/bin/sh".into(), "-c".into(), "echo hi".into()],
            env: vec!["FOO=bar".into()],
            user: String::new(),
            work_dir: "/app".into(),
            hostname: "web".into(),
            mounts: vec![Mount {
                source: "/host/cfg".into(),
                destination: "/etc/app".into(),
                read_only: true,
            }],
            params: vec![],
            stop_signal: libc::SIGTERM,
            stop_timeout: 10,
            limits: Limits {
                memory_bytes: Some(256 << 20),
                cpu_quota_us: Some(50_000),
                cpu_period_us: None,
                pids_max: Some(64),
                openfiles: Some(4096),
                cpuset_cpus: Some("0-1".into()),
            },
            oci_runtime: PathBuf::from("crun"),
            crun_root: PathBuf::from("/run/legion/crun"),
        }
    }

    #[test]
    fn generates_valid_oci_spec_with_netns_cgroups_and_caps() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join("etc")).unwrap();
        std::fs::write(
            dir.path().join("etc/passwd"),
            "root:x:0:0:root:/root:/bin/sh\napp:x:1000:1000:app:/home/app:/bin/sh\n",
        )
        .unwrap();
        let mut rec = sample_record(dir.path().to_path_buf());
        rec.user = "app".into();
        rec.params = vec![
            ("allow.raw_sockets".into(), "true".into()),
            ("allow.mlock".into(), "true".into()),
        ];

        let spec = build_spec(&rec, &BundleOpts::default()).unwrap();
        assert_eq!(spec["ociVersion"], "1.0.2");
        assert_eq!(spec["hostname"], "web");
        assert_eq!(spec["process"]["user"]["uid"], 1000);
        assert_eq!(spec["process"]["user"]["gid"], 1000);
        assert_eq!(spec["process"]["user"]["umask"], 0o022);
        assert_eq!(spec["process"]["cwd"], "/app");
        assert_eq!(spec["process"]["rlimits"][0]["hard"], 4096);
        assert_eq!(spec["process"]["noNewPrivileges"], true);

        let caps = spec["process"]["capabilities"]["effective"]
            .as_array()
            .unwrap();
        assert!(caps.iter().any(|c| c == "CAP_NET_RAW"));
        assert!(caps.iter().any(|c| c == "CAP_IPC_LOCK"));
        assert!(!caps.iter().any(|c| c == "CAP_LINUX_IMMUTABLE"));

        let namespaces = spec["linux"]["namespaces"].as_array().unwrap();
        assert!(
            namespaces
                .iter()
                .any(|ns| { ns["type"] == "network" && ns["path"] == "/run/netns/pod1" })
        );

        assert_eq!(spec["linux"]["cgroupsPath"], "/legion/pod1/abc123");
        assert_eq!(spec["linux"]["resources"]["memory"]["limit"], 256u64 << 20);
        assert_eq!(spec["linux"]["resources"]["cpu"]["quota"], 50_000);
        assert_eq!(spec["linux"]["resources"]["cpu"]["period"], 100_000);
        assert_eq!(spec["linux"]["resources"]["cpu"]["cpus"], "0-1");
        assert_eq!(spec["linux"]["resources"]["pids"]["limit"], 64);

        let mounts = spec["mounts"].as_array().unwrap();
        assert!(mounts.iter().any(|m| {
            m["destination"] == "/etc/app"
                && m["source"] == "/host/cfg"
                && m["type"] == "bind"
                && m["options"] == json!(["rbind", "ro"])
        }));
    }

    #[test]
    fn standalone_host_network_omits_network_namespace() {
        let dir = tempfile::tempdir().unwrap();
        let mut rec = sample_record(dir.path().to_path_buf());
        rec.parent = None;
        rec.standalone = true;
        rec.netns = None;

        let spec = build_spec(&rec, &BundleOpts::default()).unwrap();
        let namespaces = spec["linux"]["namespaces"].as_array().unwrap();
        assert!(!namespaces.iter().any(|ns| ns["type"] == "network"));

        let isolated = build_spec(
            &rec,
            &BundleOpts {
                private_netns: true,
                ..Default::default()
            },
        )
        .unwrap();
        let namespaces = isolated["linux"]["namespaces"].as_array().unwrap();
        assert!(
            namespaces
                .iter()
                .any(|ns| ns["type"] == "network" && ns.get("path").is_none())
        );
    }
}
