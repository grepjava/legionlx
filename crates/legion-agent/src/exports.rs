//! What this node exports for the cluster (DESIGN.md §6.7): the NFS
//! shares and iSCSI LUNs of the Volumes it provides (`nfs: { node }`,
//! `iscsi: { node }`). The leader sends the whole list now and then
//! (`ExportSync`), and the node makes its exports exactly that: each
//! Volume's ZFS dataset under `<zfs root>/exports/<namespace>/<name>`,
//! shared over NFS with the cluster's nodes (`sharenfs`), or its ZFS
//! volume, formatted ext4 when first made, written to the Linux LIO
//! target configuration file (`--iscsi-targets`, JSON) and applied via
//! `targetctl restore` when it changes. What is there and no longer
//! listed stops being exported; its data stays, as a deleted ZFS
//! Volume's does.

use std::collections::BTreeSet;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::time::Duration;

use legion_api::quantity::Bytes;
use legion_api::volume::VolumeSpec;
use legion_proto::v1::session_frame::Frame;
use legion_proto::v1::{ExportSync, SessionFrame};
use legion_sys::Sys;
use serde::Serialize;
use tokio::sync::{Mutex, mpsc};
use tonic::Status;

/// How this node exports iSCSI LUNs.
#[derive(Debug, Clone, Default)]
pub struct IscsiConfig {
    /// The LIO `saveconfig.json` file Legion writes and restores via
    /// `targetctl restore`; none: no LUNs are exported here.
    pub targets: Option<PathBuf>,
    /// Target portal group identifier (numeric TPG tag, or default `1`).
    pub portal_group: String,
    /// `host[:port]` the nodes reach it at; by default this node's address.
    pub portal: Option<String>,
}

/// The default portal group's name (maps to LIO TPG tag `1`).
pub const PORTAL_GROUP: &str = "legion";

/// The default iSCSI target TCP port.
const DEFAULT_ISCSI_PORT: u16 = 3260;

/// The start of every target Legion makes: `<namespace>.<name>` follows.
pub const TARGET_PREFIX: &str = "iqn.2026-11.invalid.legion:";

/// What the node says of each export it was asked for.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct Said {
    pub namespace: String,
    pub volume: String,
    /// The shared directory, for NFS.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub path: String,
    /// The target, for iSCSI, and where it is reached if configured.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub target: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub portal: String,
    /// Why it isn't exported.
    #[serde(skip_serializing_if = "String::is_empty")]
    pub message: String,
}

/// A manager's session making this node's exports so: what it says of
/// each as JSON on `stdout`, then `exit_code` 0.
pub(crate) async fn sync(
    v: &crate::transfer::Volumes,
    iscsi: &IscsiConfig,
    opts: ExportSync,
    tx: &mpsc::Sender<SessionFrame>,
) -> Result<(), Status> {
    let root = v.zfs_root.clone().ok_or_else(|| {
        Status::failed_precondition("this node has no ZFS dataset to export volumes from")
    })?;
    let (lock, iscsi) = (v.lock.clone(), iscsi.clone());
    let said =
        crate::task::blocking(&v.sys, move |sys| apply(sys, &lock, &root, &iscsi, &opts)).await;
    let json = serde_json::to_vec(&said).map_err(|e| Status::internal(e.to_string()))?;
    for f in [Frame::Stdout(json), Frame::ExitCode(0)] {
        let _ = tx.send(SessionFrame { frame: Some(f) }).await;
    }
    Ok(())
}

/// Makes the exports what `opts` lists; what it says of each.
pub(crate) fn apply(
    sys: &dyn Sys,
    lock: &Mutex<()>,
    root: &str,
    iscsi: &IscsiConfig,
    opts: &ExportSync,
) -> Vec<Said> {
    let base = format!("{root}/exports");
    let _guard = lock.blocking_lock();
    let mut said = Vec::new();
    let mut luns: Vec<(String, String)> = Vec::new();
    let mut wanted = BTreeSet::new();
    for w in &opts.exports {
        let ds = format!("{base}/{}/{}", w.namespace, w.volume);
        wanted.insert(ds.clone());
        let mut s = Said {
            namespace: w.namespace.clone(),
            volume: w.volume.clone(),
            ..Default::default()
        };
        let size = (w.size > 0).then_some(w.size);
        match w.kind.as_str() {
            "nfs" => match share(sys, &ds, size, &opts.clients) {
                Ok(path) => s.path = path,
                Err(e) => s.message = e,
            },
            "iscsi" if iscsi.targets.is_none() => {
                s.message = "this node exports no iSCSI LUNs: start it with --iscsi-targets".into();
            }
            "iscsi" => match lun(sys, &ds, size.unwrap_or(0)) {
                Ok(device) => {
                    s.target = target(&w.namespace, &w.volume);
                    s.portal = iscsi.portal.clone().unwrap_or_default();
                    luns.push((s.target.clone(), device));
                }
                Err(e) => s.message = e,
            },
            other => s.message = format!("no such export: {other}"),
        }
        said.push(s);
    }
    // No longer listed: not shared any more, its data kept.
    if let Ok(found) = sys.zfs_list(&base) {
        for d in found {
            let depth = d
                .name
                .strip_prefix(&format!("{base}/"))
                .map(|r| r.split('/').count());
            if depth != Some(2) || wanted.contains(&d.name) {
                continue;
            }
            if sys
                .zfs_get(&d.name, "sharenfs")
                .ok()
                .flatten()
                .is_some_and(|v| v != "off" && v != "-")
                && let Err(e) = sys.zfs_set(&d.name, "sharenfs", "off")
            {
                tracing::warn!(dataset = %d.name, "no longer sharing it: {e}");
            }
        }
    }
    if let Some(file) = &iscsi.targets
        && let Err(e) = write_targets(
            sys,
            file,
            &iscsi.portal_group,
            iscsi.portal.as_deref(),
            &luns,
        )
    {
        for s in said.iter_mut().filter(|s| !s.target.is_empty()) {
            s.message = format!("targetctl: {e}");
        }
    }
    said
}

/// The target a provided LUN is.
pub fn target(namespace: &str, volume: &str) -> String {
    format!("{TARGET_PREFIX}{namespace}.{volume}")
}

/// Formats OpenZFS-on-Linux `sharenfs` options for `clients`.
///
/// OpenZFS on Linux separates multiple hosts in `rw=` with `:`, so IPv6
/// literals are wrapped in `[...]`. `no_root_squash` preserves container
/// root UIDs just like a node's own dataset.
fn format_sharenfs(clients: &[String]) -> String {
    let hosts: Vec<String> = clients
        .iter()
        .map(|c| {
            if c.contains(':') && !c.starts_with('[') {
                format!("[{c}]")
            } else {
                c.clone()
            }
        })
        .collect();
    format!("rw={},no_root_squash,no_subtree_check", hosts.join(":"))
}

/// Makes `ds` (its quota `size`) and shares it with `clients` over NFS;
/// where it is mounted.
fn share(sys: &dyn Sys, ds: &str, size: Option<u64>, clients: &[String]) -> Result<String, String> {
    let spec = VolumeSpec {
        size: size.map(Bytes),
        ..Default::default()
    };
    let path = crate::volumes::zfs(sys, ds, &spec)?;
    if clients.is_empty() {
        return Err("no node to share it with".to_owned());
    }
    let value = format_sharenfs(clients);
    if sys
        .zfs_get(ds, "sharenfs")
        .map_err(|e| e.to_string())?
        .as_deref()
        != Some(value.as_str())
    {
        sys.zfs_set(ds, "sharenfs", &value)
            .map_err(|e| e.to_string())?;
    }
    Ok(path)
}

/// Makes the ZFS volume `ds` of `size` bytes, formatted ext4 when it holds
/// no file system; its device.
fn lun(sys: &dyn Sys, ds: &str, size: u64) -> Result<String, String> {
    if size == 0 {
        return Err("a LUN needs a size".to_owned());
    }
    match sys
        .zfs_get(ds, "type")
        .map_err(|e| e.to_string())?
        .as_deref()
    {
        None => sys.zfs_create_volume(ds, size).map_err(|e| e.to_string())?,
        Some("volume") => {}
        Some(other) => return Err(format!("{ds} is a {other}, not a ZFS volume")),
    }
    let device = format!("/dev/zvol/{ds}");
    // The device comes a moment after the volume.
    let mut tries = 0;
    let fs = loop {
        match sys.fs_type(&device) {
            Ok(fs) => break fs,
            Err(e) if tries >= 50 => return Err(format!("{device}: {e}")),
            Err(_) => {
                tries += 1;
                std::thread::sleep(Duration::from_millis(100));
            }
        }
    };
    match fs.as_deref() {
        Some("ext4" | "xfs") => {}
        // Made here, empty: formatted once. What holds anything else is
        // someone's, and left alone.
        None => {
            sys.run_program("mkfs.ext4", &["-F", "-q", &device], "")
                .map_err(|e| format!("formatting {device}: {e}"))?;
        }
        Some(other) => return Err(format!("{device} holds {other}, not ext4/xfs: left alone")),
    }
    Ok(device)
}

/// Makes the LIO target config file, empty, if it is not there.
pub fn ensure_targets(file: &Path, group: &str) -> std::io::Result<()> {
    if file.exists() {
        return Ok(());
    }
    if let Some(dir) = file.parent() {
        std::fs::create_dir_all(dir)?;
    }
    std::fs::write(file, targets(group, None, &[]))
}

/// Writes the LIO `saveconfig.json` targets file for `luns` and restores
/// it into kernel LIO via `targetctl restore` if it changed.
fn write_targets(
    sys: &dyn Sys,
    file: &Path,
    group: &str,
    portal: Option<&str>,
    luns: &[(String, String)],
) -> Result<(), String> {
    let text = targets(group, portal, luns);
    if std::fs::read_to_string(file).is_ok_and(|now| now == text) {
        return Ok(());
    }
    if let Some(dir) = file.parent() {
        std::fs::create_dir_all(dir).map_err(|e| e.to_string())?;
    }
    let tmp = file.with_extension("new");
    std::fs::write(&tmp, &text).map_err(|e| format!("writing {}: {e}", tmp.display()))?;
    std::fs::rename(&tmp, file).map_err(|e| format!("writing {}: {e}", file.display()))?;
    let path = file
        .to_str()
        .ok_or_else(|| format!("non-UTF-8 targets path: {}", file.display()))?;
    sys.run_program("targetctl", &["restore", path], "")
        .map(drop)
        .map_err(|e| format!("reloading: {e}"))
}

/// Parses an optional `--iscsi-portal` (`ip`, `ip:port`, `[ipv6]:port`, or
/// `host:port`) into a concrete LIO portal `(ip_address, port)`.
fn portal_bind(portal: Option<&str>) -> (String, u16) {
    let Some(raw) = portal.map(str::trim).filter(|s| !s.is_empty()) else {
        return ("0.0.0.0".to_owned(), DEFAULT_ISCSI_PORT);
    };
    if let Ok(sock) = raw.parse::<SocketAddr>() {
        return (sock.ip().to_string(), sock.port());
    }
    if let Ok(ip) = raw.parse::<IpAddr>() {
        return (ip.to_string(), DEFAULT_ISCSI_PORT);
    }
    if let Some((host, port_str)) = raw.rsplit_once(':')
        && let Ok(port) = port_str.parse::<u16>()
    {
        let host = host.trim_start_matches('[').trim_end_matches(']');
        if let Ok(ip) = host.parse::<IpAddr>() {
            return (ip.to_string(), port);
        }
        return ("0.0.0.0".to_owned(), port);
    }
    ("0.0.0.0".to_owned(), DEFAULT_ISCSI_PORT)
}

/// Derives a unique LIO block backstore name from an iSCSI IQN target.
fn backstore_name(target: &str) -> String {
    let suffix = target.strip_prefix(TARGET_PREFIX).unwrap_or(target);
    let sanitized: String = suffix
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || c == '-' || c == '_' {
                c
            } else {
                '_'
            }
        })
        .collect();
    format!("legion_{sanitized}")
}

/// Linux LIO `saveconfig.json` for `luns` (target IQN, block device).
///
/// Uses demo-mode TPG attributes (no CHAP authentication, read-write access)
/// on the configured portal address; cluster network isolation restricts
/// which nodes reach the portal.
pub fn targets(group: &str, portal: Option<&str>, luns: &[(String, String)]) -> String {
    let tag: u16 = group.parse::<u16>().ok().filter(|&n| n > 0).unwrap_or(1);
    let (ip_address, port) = portal_bind(portal);

    let mut storage_objects = Vec::with_capacity(luns.len());
    let mut target_entries = Vec::with_capacity(luns.len());

    for (iqn, device) in luns {
        let name = backstore_name(iqn);
        storage_objects.push(serde_json::json!({
            "dev": device,
            "name": name,
            "plugin": "block",
            "readonly": false,
            "write_back": false,
        }));
        target_entries.push(serde_json::json!({
            "fabric": "iscsi",
            "wwn": iqn,
            "tpgs": [
                {
                    "tag": tag,
                    "enable": true,
                    "attributes": {
                        "authentication": 0,
                        "cache_dynamic_acls": 1,
                        "demo_mode_write_protect": 0,
                        "generate_node_acls": 1,
                    },
                    "luns": [
                        {
                            "index": 0,
                            "storage_object": format!("/backstores/block/{name}"),
                        }
                    ],
                    "node_acls": [],
                    "portals": [
                        {
                            "ip_address": ip_address,
                            "port": port,
                            "iser": false,
                        }
                    ],
                }
            ],
        }));
    }

    let doc = serde_json::json!({
        "fabric_modules": [],
        "storage_objects": storage_objects,
        "targets": target_entries,
    });
    let mut out = serde_json::to_string_pretty(&doc).expect("LIO config JSON serializes");
    out.push('\n');
    out
}

#[cfg(test)]
mod tests {
    use legion_proto::v1::ExportWanted;
    use legion_sys::FakeSys;

    use super::*;

    fn wanted(ns: &str, volume: &str, kind: &str, size: u64) -> ExportWanted {
        ExportWanted {
            namespace: ns.into(),
            volume: volume.into(),
            kind: kind.into(),
            size,
        }
    }

    #[test]
    fn exports_are_made_as_listed_and_others_no_longer_shared() {
        let sys = FakeSys::new();
        sys.zfs_create("tank/legion", &[]).unwrap();
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("saveconfig.json");
        let iscsi = IscsiConfig {
            targets: Some(file.clone()),
            portal_group: "2".into(),
            portal: Some("10.0.0.5:3260".into()),
        };
        let lock = Mutex::new(());
        let opts = ExportSync {
            exports: vec![
                wanted("shop", "files", "nfs", 1 << 30),
                wanted("shop", "db", "iscsi", 4 << 30),
            ],
            clients: vec!["10.0.0.1".into(), "10.0.0.2".into(), "fd00::3".into()],
        };
        let said = apply(&sys, &lock, "tank/legion", &iscsi, &opts);
        assert_eq!(said[0].path, "/tank/legion/exports/shop/files", "{said:?}");
        assert_eq!(said[0].message, "");
        assert_eq!(
            said[1].target, "iqn.2026-11.invalid.legion:shop.db",
            "{said:?}"
        );
        let files = "tank/legion/exports/shop/files";
        assert_eq!(
            sys.zfs_get(files, "sharenfs").unwrap().as_deref(),
            Some("rw=10.0.0.1:10.0.0.2:[fd00::3],no_root_squash,no_subtree_check")
        );
        assert_eq!(sys.zfs_list(files).unwrap()[0].quota, Some(1 << 30));
        // The LUN formatted once as ext4, and restored into LIO via targetctl.
        let ran = sys.programs_run();
        assert!(
            ran.contains(&"mkfs.ext4 -F -q /dev/zvol/tank/legion/exports/shop/db".to_owned()),
            "{ran:?}"
        );
        assert!(
            ran.contains(&format!("targetctl restore {}", file.display())),
            "{ran:?}"
        );
        let doc: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
        assert_eq!(
            doc["storage_objects"][0]["dev"],
            "/dev/zvol/tank/legion/exports/shop/db"
        );
        assert_eq!(doc["storage_objects"][0]["name"], "legion_shop_db");
        assert_eq!(doc["storage_objects"][0]["plugin"], "block");
        assert_eq!(
            doc["targets"][0]["wwn"],
            "iqn.2026-11.invalid.legion:shop.db"
        );
        assert_eq!(doc["targets"][0]["tpgs"][0]["tag"], 2);
        assert_eq!(
            doc["targets"][0]["tpgs"][0]["luns"][0]["storage_object"],
            "/backstores/block/legion_shop_db"
        );
        assert_eq!(
            doc["targets"][0]["tpgs"][0]["portals"][0]["ip_address"],
            "10.0.0.5"
        );
        assert_eq!(doc["targets"][0]["tpgs"][0]["portals"][0]["port"], 3260);

        // Again, the same: nothing formatted or reloaded again.
        apply(&sys, &lock, "tank/legion", &iscsi, &opts);
        assert_eq!(sys.programs_run(), ran);

        // Neither listed: not shared, no target, the data kept.
        let none = ExportSync {
            exports: Vec::new(),
            clients: opts.clients.clone(),
        };
        apply(&sys, &lock, "tank/legion", &iscsi, &none);
        assert_eq!(
            sys.zfs_get(files, "sharenfs").unwrap().as_deref(),
            Some("off")
        );
        let empty_doc: serde_json::Value =
            serde_json::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
        assert_eq!(empty_doc["targets"].as_array().unwrap().len(), 0);
        assert_eq!(empty_doc["storage_objects"].as_array().unwrap().len(), 0);
        assert!(
            !sys.zfs_list("tank/legion/exports/shop/db")
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn without_a_targets_file_no_lun_is_exported() {
        let sys = FakeSys::new();
        sys.zfs_create("tank/legion", &[]).unwrap();
        let opts = ExportSync {
            exports: vec![wanted("shop", "db", "iscsi", 1 << 30)],
            clients: vec!["10.0.0.1".into()],
        };
        let said = apply(
            &sys,
            &Mutex::new(()),
            "tank/legion",
            &IscsiConfig::default(),
            &opts,
        );
        assert!(said[0].message.contains("--iscsi-targets"), "{said:?}");
        assert!(sys.zfs_list("tank/legion/exports").unwrap().is_empty());
    }
}
