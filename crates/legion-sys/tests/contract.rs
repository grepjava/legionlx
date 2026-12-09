//! What [`FakeSys`] stands in for, held to what Linux does. Every other
//! crate's tests trust the fake: a rule it doesn't have is a mistake only a
//! node finds, and a rule it has wrongly is one a test is written around.
//! So each rule here is one function over [`Sys`], run against the fake
//! always, and against [`Shell`] when qualifying.
//!
//! The `real_` tests are ignored by default and need root (or an unprivileged
//! user+network namespace for nftables). `real_netns` creates throwaway
//! namespaces named `lcontract*`; `real_zfs` needs `LEGION_SYS_ZFS_ROOT`
//! naming a dataset it may create children under.

use std::net::Ipv4Addr;

use legion_sys::{Error, FakeSys, KldState, Shell, Sys};

fn netns_and_veth(sys: &dyn Sys) {
    let ns = format!("lcontract{}", std::process::id());
    let host = format!("lc{}a", std::process::id() % 10000);
    let peer = format!("lc{}b", std::process::id() % 10000);

    sys.netns_create(&ns).unwrap();
    // Idempotent on re-creation.
    sys.netns_create(&ns).unwrap();
    assert!(sys.netns_list().unwrap().contains(&ns));

    let rules = || -> legion_sys::Result<()> {
        sys.veth_create(&host, &peer)?;
        // Duplicate link names are refused.
        assert!(sys.veth_create(&host, &peer).is_err());

        sys.interface_move(&peer, &ns)?;
        assert!(!sys.interfaces(None)?.contains(&peer));
        assert!(sys.interfaces(Some(&ns))?.contains(&peer));

        sys.interface_rename_in(Some(&ns), &peer, "eth0")?;
        let inside = sys.interfaces(Some(&ns))?;
        assert!(inside.contains(&"lo".to_owned()));
        assert!(inside.contains(&"eth0".to_owned()));

        // Moving into a missing namespace fails.
        assert!(sys.interface_move(&host, "lcontract-no-such-ns").is_err());

        sys.netns_delete(&ns)?;
        assert!(!sys.netns_list()?.contains(&ns));
        assert!(matches!(sys.netns_delete(&ns), Err(Error::NotFound(_))));
        Ok(())
    };
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(rules));
    let _ = sys.interface_destroy(&host);
    let _ = sys.netns_delete(&ns);
    match result {
        Ok(r) => r.unwrap(),
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

fn zfs(sys: &dyn Sys, root: &str) {
    let base = format!("{root}/lcontract{}", std::process::id());
    let ds = format!("{base}/a/b");
    let snap = format!("{ds}@one");
    let clone = format!("{base}/clone");

    // Made with its parents; made again, left as it is.
    sys.zfs_create(&ds, &[("quota", "1073741824"), ("mountpoint", "none")])
        .unwrap();
    sys.zfs_create(&ds, &[("quota", "2147483648")]).unwrap();
    let got = &sys.zfs_list(&ds).unwrap()[0];
    assert_eq!(got.quota, Some(1 << 30));
    assert_eq!(got.mountpoint, None);
    assert_eq!(sys.zfs_list(&base).unwrap().len(), 3, "with its parents");

    // No mountpoint is inherited, and can't be mounted until it has one.
    let under = format!("{ds}/under");
    sys.zfs_create(&under, &[]).unwrap();
    assert_eq!(sys.zfs_list(&under).unwrap()[0].mountpoint, None);
    let e = sys.zfs_mount(&under).unwrap_err().to_string();
    assert!(e.contains("no mountpoint set"), "{e}");
    let place = format!("/var/tmp/lcontract{}", std::process::id());
    sys.zfs_set(&under, "mountpoint", &place).unwrap();
    sys.zfs_mount(&under).unwrap();
    assert_eq!(
        sys.zfs_list(&under).unwrap()[0].mountpoint.as_deref(),
        Some(place.as_str())
    );
    sys.zfs_destroy(&under, false).unwrap();
    let _ = std::fs::remove_dir(&place);

    // Properties: ones it doesn't know, and values that make no sense.
    assert!(sys.zfs_set(&ds, "nonsense", "1").is_err());
    assert!(sys.zfs_set(&ds, "quota", "lots").is_err());
    assert!(
        sys.zfs_create(&format!("{base}/x"), &[("nonsense", "1")])
            .is_err()
    );
    assert!(sys.zfs_list(&format!("{base}/x")).unwrap().is_empty());
    sys.zfs_set(&ds, "quota", "none").unwrap();
    assert_eq!(sys.zfs_list(&ds).unwrap()[0].quota, None);

    // What isn't there: listed as nothing, otherwise an error.
    let missing = format!("{base}/missing");
    assert!(sys.zfs_list(&missing).unwrap().is_empty());
    assert!(sys.zfs_snapshots(&missing).unwrap().is_empty());
    assert!(sys.zfs_set(&missing, "quota", "none").is_err());
    assert!(sys.zfs_destroy(&missing, false).is_err());
    assert!(sys.zfs_snapshot(&format!("{missing}@one")).is_err());

    // Snapshots and clones hold what they came from.
    sys.zfs_snapshot(&snap).unwrap();
    assert!(sys.zfs_snapshot(&snap).is_err(), "a name is taken once");
    assert!(
        sys.zfs_clone(&format!("{ds}@nope"), &clone, &[("mountpoint", "none")])
            .is_err()
    );
    assert!(
        sys.zfs_clone(
            &snap,
            &format!("{base}/no/parent"),
            &[("mountpoint", "none")]
        )
        .is_err(),
        "a clone's parent must be there"
    );
    sys.zfs_clone(&snap, &clone, &[("mountpoint", "none")])
        .unwrap();
    assert!(
        sys.zfs_clone(&snap, &clone, &[("mountpoint", "none")])
            .is_err()
    );
    assert!(sys.zfs_destroy(&snap, false).is_err(), "it has a clone");
    assert!(sys.zfs_destroy(&ds, false).is_err(), "it has a snapshot");
    assert!(sys.zfs_destroy(&ds, true).is_err(), "its clone is outside");
    assert!(sys.zfs_destroy(&format!("{base}/a"), false).is_err());
    sys.zfs_destroy(&clone, false).unwrap();
    sys.zfs_destroy(&ds, true).unwrap();
    assert!(sys.zfs_list(&ds).unwrap().is_empty());
    assert!(sys.zfs_rollback(&snap).is_err(), "gone with its dataset");
    sys.zfs_destroy(&base, true).unwrap();
}

fn nftables(sys: &dyn Sys) {
    let table = format!("lcontract_{}", std::process::id());
    let script = format!(
        "add table inet {table}\n\
         flush table inet {table}\n\
         table inet {table} {{\n\
           set backends {{\n\
             type ipv4_addr\n\
             elements = {{ 10.99.0.1 }}\n\
           }}\n\
           chain input {{\n\
             type filter hook input priority 0; policy accept;\n\
             ip saddr @backends accept\n\
           }}\n\
         }}\n"
    );
    sys.nft_apply(&script).unwrap();
    let listed = sys.nft_list_table("inet", &table).unwrap();
    assert!(listed.contains("backends"), "{listed}");
    assert!(listed.contains("10.99.0.1"), "{listed}");

    sys.nft_replace_set(
        "inet",
        &table,
        "backends",
        &["10.99.0.3".into(), "10.99.0.4".into()],
    )
    .unwrap();
    sys.nft_replace_set("inet", &table, "backends", &[])
        .unwrap();

    sys.nft_delete_table("inet", &table).unwrap();
    assert!(sys.nft_list_table("inet", &table).unwrap().is_empty());
    // Deleting a missing table is idempotent.
    sys.nft_delete_table("inet", &table).unwrap();
}

fn vips(sys: &dyn Sys, iface: &str) {
    let addr = Ipv4Addr::new(192, 0, 2, 100);
    assert!(!sys.vip_has(iface, addr).unwrap());
    sys.vip_add(iface, addr).unwrap();
    assert!(sys.vip_has(iface, addr).unwrap());
    // Idempotent replace.
    sys.vip_add(iface, addr).unwrap();
    assert!(sys.vip_has(iface, addr).unwrap());
    sys.vip_remove(iface, addr).unwrap();
    assert!(!sys.vip_has(iface, addr).unwrap());
    // Removing a missing VIP is fine.
    sys.vip_remove(iface, addr).unwrap();
}

/// A module's state follows it into the kernel, and asking loads nothing.
fn modules(sys: &dyn Sys, name: &str) {
    assert_eq!(sys.kld_state(name).unwrap(), KldState::Available, "{name}");
    assert_eq!(sys.kld_state(name).unwrap(), KldState::Available, "{name}");
    sys.kld_load(name).unwrap();
    assert_eq!(sys.kld_state(name).unwrap(), KldState::Loaded, "{name}");
}

#[test]
fn fake_netns_and_veth() {
    netns_and_veth(&FakeSys::new());
}

#[test]
fn fake_zfs() {
    let sys = FakeSys::new();
    sys.zfs_create("tank", &[]).unwrap();
    zfs(&sys, "tank");
}

#[test]
fn fake_nftables() {
    nftables(&FakeSys::new());
}

#[test]
fn fake_vips() {
    let sys = FakeSys::new();
    sys.bridge_create("eth0").unwrap();
    vips(&sys, "eth0");
}

#[test]
fn fake_modules() {
    modules(&FakeSys::new(), "br_netfilter");
}

#[test]
#[ignore = "needs root"]
fn real_netns_and_veth() {
    netns_and_veth(&Shell::new());
}

#[test]
#[ignore = "needs root and LEGION_SYS_ZFS_ROOT"]
fn real_zfs() {
    let Ok(root) = std::env::var("LEGION_SYS_ZFS_ROOT") else {
        legion_sys::live::skip("LEGION_SYS_ZFS_ROOT not set");
        return;
    };
    zfs(&Shell::new(), &root);
}

#[test]
#[ignore = "needs CAP_NET_ADMIN (e.g. unshare -U -r -n)"]
fn real_nftables() {
    nftables(&Shell::new());
}

#[test]
#[ignore = "needs CAP_NET_ADMIN (e.g. unshare -U -r -n)"]
fn real_vips() {
    let sys = Shell::new();
    let br = format!("lcvip{}", std::process::id() % 10000);
    sys.bridge_create(&br).unwrap();
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| vips(&sys, &br)));
    let _ = sys.interface_destroy(&br);
    if let Err(panic) = result {
        std::panic::resume_unwind(panic);
    }
}
