//! [`Shell`] against Linux itself. Ignored by default; all need root (or an
//! isolated network namespace for networking tests).
//!
//! `network_and_nft` creates a throwaway bridge, named netns, veth pair,
//! routes, floating VIP, and nftables table. Run it inside an isolated network
//! namespace (or dedicated test VM):
//!
//! ```sh
//! unshare -m -n cargo test -p legion-sys --test live -- --ignored network_and_nft
//! ```
//!
//! `zfs_datasets` runs when `LEGION_SYS_ZFS_ROOT` names a dataset it may create
//! children under. `network_storage` runs when `LEGION_SYS_NFS` and
//! `LEGION_SYS_ISCSI` are set.

use std::net::Ipv4Addr;
use std::process::Command;

use legion_sys::{CgroupLimits, Destination, IfConfig, Ipv4Net, Shell, Sys};

fn sh(cmd: &str) -> String {
    let out = Command::new("/bin/sh").args(["-c", cmd]).output().unwrap();
    assert!(
        out.status.success(),
        "{cmd}: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

#[test]
#[ignore = "needs root (run in an isolated netns or test VM)"]
fn network_and_nft() {
    let sys = Shell::new();
    let pid = std::process::id();
    let pod = format!("lsyspod{pid}");
    let br = format!("lsysbr{}", pid % 1000);
    let host_veth = format!("ls{}a", pid % 10000);
    let peer_veth = format!("ls{}b", pid % 10000);
    let table = format!("lsys_nft_{pid}");

    sys.bridge_create(&br).unwrap();
    assert!(
        sys.bridge_create(&br).is_err(),
        "a second bridge with the same name"
    );
    sys.interface_configure(
        None,
        &br,
        &IfConfig {
            addr: Some("10.200.3.1/24".parse().unwrap()),
            addr6: Some("fd00:10:200:3::1/64".parse().unwrap()),
            mtu: Some(1420),
            up: true,
        },
    )
    .unwrap();

    sys.netns_create(&pod).unwrap();
    assert!(sys.netns_list().unwrap().contains(&pod));

    sys.veth_create(&host_veth, &peer_veth).unwrap();
    sys.interface_configure(
        None,
        &host_veth,
        &IfConfig {
            mtu: Some(1420),
            up: true,
            ..Default::default()
        },
    )
    .unwrap();
    sys.bridge_add_member(&br, &host_veth).unwrap();
    sys.interface_move(&peer_veth, &pod).unwrap();
    sys.interface_rename_in(Some(&pod), &peer_veth, "eth0")
        .unwrap();
    assert!(!sys.interfaces(None).unwrap().contains(&peer_veth));
    assert!(
        sys.interfaces(Some(&pod))
            .unwrap()
            .contains(&"eth0".to_owned())
    );
    sys.interface_configure(
        Some(&pod),
        "lo",
        &IfConfig {
            up: true,
            ..Default::default()
        },
    )
    .unwrap();
    sys.interface_configure(
        Some(&pod),
        "eth0",
        &IfConfig {
            addr: Some("10.200.3.17/24".parse().unwrap()),
            addr6: Some("fd00:10:200:3::11/64".parse().unwrap()),
            mtu: Some(1420),
            up: true,
        },
    )
    .unwrap();
    sys.route_add(
        Some(&pod),
        Destination::Default,
        Ipv4Addr::new(10, 200, 3, 1).into(),
    )
    .unwrap();
    sys.route_add(
        Some(&pod),
        Destination::Default6,
        "fd00:10:200:3::1".parse().unwrap(),
    )
    .unwrap();
    sh("ping -c1 -W2 10.200.3.17");
    sh(&format!("ip netns exec {pod} ping -c1 -W2 10.200.3.1"));
    sh("ping -6 -c1 -W2 fd00:10:200:3::11");
    sh(&format!(
        "ip netns exec {pod} ping -6 -c1 -W2 fd00:10:200:3::1"
    ));

    // A network route on the host side, through the pod.
    let net = Destination::Net("10.250.0.0/16".parse::<Ipv4Net>().unwrap());
    sys.route_add(None, net, Ipv4Addr::new(10, 200, 3, 17).into())
        .unwrap();
    assert!(sh("ip -4 route get 10.250.1.1").contains("via 10.200.3.17"));
    sys.route_delete(None, net).unwrap();

    // Floating VIP on the bridge.
    let vip = Ipv4Addr::new(10, 200, 3, 250);
    sys.vip_add(&br, vip).unwrap();
    assert!(sys.vip_has(&br, vip).unwrap());
    sys.vip_remove(&br, vip).unwrap();
    assert!(!sys.vip_has(&br, vip).unwrap());

    // nftables: a table with a set, updated and deleted.
    sys.nft_apply(&format!(
        "add table inet {table}\n\
         flush table inet {table}\n\
         table inet {table} {{\n\
           set svc_test {{\n\
             type ipv4_addr\n\
             elements = {{ 10.200.3.17, 10.200.3.18 }}\n\
           }}\n\
           chain input {{\n\
             type filter hook input priority 0; policy accept;\n\
             ip saddr @svc_test accept\n\
           }}\n\
         }}\n"
    ))
    .unwrap();
    let listed = sys.nft_list_table("inet", &table).unwrap();
    assert!(listed.contains("10.200.3.17"), "{listed}");
    sys.nft_replace_set("inet", &table, "svc_test", &["10.200.3.17".into()])
        .unwrap();
    assert!(sys.nft_apply("this is not nft\n").is_err());
    sys.nft_delete_table("inet", &table).unwrap();
    assert!(sys.nft_list_table("inet", &table).unwrap().is_empty());

    // Teardown.
    sys.netns_delete(&pod).unwrap();
    let _ = sys.interface_destroy(&host_veth);
    sys.interface_destroy(&br).unwrap();
    assert!(sys.interface_destroy(&br).is_err());
}

#[test]
#[ignore = "needs root on a Linux host with cgroups v2"]
fn cgroups_v2_limits_and_usage() {
    let sys = Shell::new();
    let ctrls = sys.cgroup_controllers().unwrap();
    assert!(
        ctrls.iter().any(|c| c == "memory") && ctrls.iter().any(|c| c == "pids"),
        "{ctrls:?}"
    );
    let cg = format!("legion_live_test_{}", std::process::id());
    sys.cgroup_set_limits(
        &cg,
        &CgroupLimits {
            memory_max: Some(64 << 20),
            cpu_quota_us: Some(50_000),
            cpu_period_us: Some(100_000),
            pids_max: Some(64),
            cpuset_cpus: None,
        },
    )
    .unwrap();
    let usage = sys.cgroup_usage(&cg).unwrap();
    assert_eq!(usage.pids_current, 0);
    sys.cgroup_remove(&cg).unwrap();
}

#[test]
#[ignore = "needs root and LEGION_SYS_ZFS_ROOT"]
fn zfs_datasets() {
    let Ok(root) = std::env::var("LEGION_SYS_ZFS_ROOT") else {
        legion_sys::live::skip("LEGION_SYS_ZFS_ROOT not set");
        return;
    };
    let sys = Shell::new();
    let base = format!("{root}/lsys{}", std::process::id());
    let vol = format!("{base}/volumes/shop/data");
    sys.zfs_create(&vol, &[("quota", "10737418240")]).unwrap();
    sys.zfs_create(&vol, &[]).unwrap(); // already there: fine
    let list = sys.zfs_list(&base).unwrap();
    assert_eq!(list.len(), 4, "{list:?}");
    let data = list.iter().find(|d| d.name == vol).unwrap();
    assert_eq!(data.quota, Some(10 << 30));
    assert!(data.mountpoint.is_some());
    sys.zfs_set(&vol, "quota", "none").unwrap();
    assert_eq!(sys.zfs_list(&vol).unwrap()[0].quota, None, "quota cleared");
    sys.zfs_snapshot(&format!("{vol}@t1")).unwrap();
    assert!(sys.zfs_destroy(&vol, false).is_err(), "has a snapshot");
    sys.zfs_destroy(&format!("{vol}@t1"), false).unwrap();

    // Moving a volume: a full stream, then what changed since, into a
    // dataset under another parent, left unmounted until mounted.
    let mountpoint = |ds: &str| sys.zfs_list(ds).unwrap()[0].mountpoint.clone().unwrap();
    let file = |ds: &str| format!("{}/f", mountpoint(ds));
    std::fs::write(file(&vol), "one").unwrap();
    sys.zfs_snapshot(&format!("{vol}@m1")).unwrap();
    std::fs::write(file(&vol), "two").unwrap();
    sys.zfs_snapshot(&format!("{vol}@m2")).unwrap();
    let send = |snap: &str, since: Option<&str>| {
        let mut out = Vec::new();
        sys.zfs_send(&format!("{vol}@{snap}"), since, &mut out)
            .unwrap();
        out
    };
    let moved = format!("{base}/other/shop/data");
    assert!(
        sys.zfs_receive(&moved, &mut send("m1", None).as_slice())
            .is_err(),
        "no parent"
    );
    sys.zfs_create(&format!("{base}/other/shop"), &[]).unwrap();
    sys.zfs_receive(&moved, &mut send("m1", None).as_slice())
        .unwrap();
    let mounted = sh(&format!("zfs get -H -o value mounted {moved}"));
    assert_eq!(mounted.trim(), "no", "received unmounted");
    sys.zfs_receive(&moved, &mut send("m2", Some("m1")).as_slice())
        .unwrap();
    // A full stream does not replace a dataset with snapshots.
    assert!(
        sys.zfs_receive(&moved, &mut send("m2", None).as_slice())
            .is_err()
    );
    sys.zfs_mount(&moved).unwrap();
    sys.zfs_mount(&moved).unwrap(); // mounted already: fine
    assert_eq!(std::fs::read_to_string(file(&moved)).unwrap(), "two");
    // A stream cut short fails, and the dataset stays as it was.
    let full = send("m2", None);
    let broken = format!("{base}/other/shop/broken");
    assert!(
        sys.zfs_receive(&broken, &mut &full[..full.len() / 2])
            .is_err()
    );
    assert!(sys.zfs_list(&broken).unwrap().is_empty());
    assert!(
        sys.zfs_send(&format!("{vol}@m9"), None, &mut Vec::new())
            .is_err()
    );

    // Snapshots oldest first, and a rollback of the mounted dataset to one
    // of them, which drops those after it.
    assert_eq!(sys.zfs_snapshots(&vol).unwrap(), ["m1", "m2"]);
    std::fs::write(file(&vol), "three").unwrap();
    sys.zfs_snapshot(&format!("{vol}@a0")).unwrap();
    assert_eq!(sys.zfs_snapshots(&vol).unwrap(), ["m1", "m2", "a0"]);
    sys.zfs_rollback(&format!("{vol}@m1")).unwrap();
    assert_eq!(std::fs::read_to_string(file(&vol)).unwrap(), "one");
    assert_eq!(sys.zfs_snapshots(&vol).unwrap(), ["m1"]);
    assert!(sys.zfs_rollback(&format!("{vol}@m2")).is_err());
    assert!(
        sys.zfs_snapshots(&format!("{base}/nothing"))
            .unwrap()
            .is_empty()
    );

    sys.zfs_destroy(&base, true).unwrap();
    assert!(sys.zfs_list(&base).unwrap().is_empty());
}

/// Network storage against servers set up beforehand, which it only
/// mounts, writes to and lets go of: `LEGION_SYS_NFS` names an export
/// (`server:/path`) and `LEGION_SYS_ISCSI` a target holding ext4 on
/// LUN 0 (`portal target`); open-iscsi `iscsid` must run.
#[test]
#[ignore = "needs root, LEGION_SYS_NFS and LEGION_SYS_ISCSI"]
fn network_storage() {
    if std::env::var_os("LEGION_SYS_NFS").is_none()
        || std::env::var_os("LEGION_SYS_ISCSI").is_none()
    {
        legion_sys::live::skip("LEGION_SYS_NFS or LEGION_SYS_ISCSI not set");
        return;
    }
    let sys = Shell::new();
    let dir = std::env::temp_dir().join(format!("lsysnet{}", std::process::id()));
    let (nfs_dir, blk_dir) = (dir.join("nfs"), dir.join("blk"));
    std::fs::create_dir_all(&nfs_dir).unwrap();
    std::fs::create_dir_all(&blk_dir).unwrap();
    let (nfs_path, blk_path) = (nfs_dir.to_str().unwrap(), blk_dir.to_str().unwrap());

    if let Ok(export) = std::env::var("LEGION_SYS_NFS") {
        sys.mount_fs("nfs", &export, nfs_path, "").unwrap();
        assert!(sys.mounts(nfs_path).unwrap().contains(&nfs_path.to_owned()));
        let file = nfs_dir.join(format!("legion-{}", std::process::id()));
        std::fs::write(&file, "over nfs").unwrap();
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "over nfs");
        std::fs::remove_file(&file).unwrap();
        sys.unmount(nfs_path).unwrap();
        assert!(sys.mounts(nfs_path).unwrap().is_empty());
    }

    if let Ok(spec) = std::env::var("LEGION_SYS_ISCSI") {
        let (portal, target) = spec.split_once(' ').expect("portal target");
        sys.iscsi_attach(portal, target).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
        let device = loop {
            let s = sys.iscsi_sessions().unwrap();
            let s = s.iter().find(|s| s.target == target).expect("a session");
            if s.connected()
                && let Some(d) = s.device(0)
                && std::path::Path::new(&format!("/dev/{d}")).exists()
            {
                break format!("/dev/{d}");
            }
            assert!(std::time::Instant::now() < deadline, "{s:?}");
            std::thread::sleep(std::time::Duration::from_millis(250));
        };
        let fs = sys.fs_type(&device).unwrap().expect("filesystem on lun");
        sys.mount_fs(&fs, &device, blk_path, "").unwrap();
        let file = blk_dir.join("legion");
        std::fs::write(&file, "on the lun").unwrap();
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "on the lun");
        sys.unmount(blk_path).unwrap();
        sys.iscsi_detach(target).unwrap();
        sys.iscsi_detach(target).unwrap(); // gone: fine
        assert!(
            !sys.iscsi_sessions()
                .unwrap()
                .iter()
                .any(|s| s.target == target)
        );
    }

    // Plugins are programs fed their input.
    assert_eq!(sys.run_program("/bin/cat", &[], "fed").unwrap(), "fed");
    assert!(matches!(
        sys.run_program("/nonexistent/plugin", &["mount", "/x"], ""),
        Err(legion_sys::Error::NotFound(_))
    ));
    std::fs::remove_dir_all(&dir).unwrap();
}
