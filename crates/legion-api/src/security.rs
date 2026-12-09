//! Jail profiles (DESIGN.md §9). Every container's jail is locked down: no
//! raw sockets, no changing file flags, no mlock, no SysV IPC, no mounting,
//! `enforce_statfs=2` and `securelevel=2`. A container's `security` loosens
//! that, and only as far as its namespace's `security.allow` lets it, which
//! only the cluster admin sets. A container that is a bhyve VM counts as a
//! loosening too (`vm`): its hypervisor runs on the host, outside any
//! jail, so no namespace runs one unless the cluster admin allows it.

use std::collections::BTreeSet;

use serde::{Deserialize, Serialize};

use crate::admit::{Invalid, field};
use crate::service::PodSpec;

pub const SECURELEVEL: i8 = 2;
pub const ENFORCE_STATFS: u8 = 2;

/// What a container's jail may be allowed to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Allow {
    /// Raw sockets, as `ping` and `traceroute` use.
    RawSockets,
    /// Changing file flags (`chflags`), below securelevel 1.
    Chflags,
    /// Locking memory (`mlock`).
    Mlock,
    /// SysV message queues, semaphores and shared memory, shared by the
    /// pod's containers that allow it.
    Sysvipc,
}

/// A way a container may loosen its jail, as a namespace allows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum Loosening {
    RawSockets,
    Chflags,
    Mlock,
    Sysvipc,
    /// A `securelevel` below 2.
    Securelevel,
    /// `enforceStatfs: 1`.
    EnforceStatfs,
    /// A Volume the host mounts over NFS from a server the namespace names
    /// (`driver: nfs`).
    NfsVolumes,
    /// A Volume the host mounts from an iSCSI LUN (`driver: iscsi`): the
    /// host's kernel reads a filesystem the namespace may have written.
    IscsiVolumes,
    /// A Volume an operator's plugin makes (`driver: plugin`).
    PluginVolumes,
}

impl From<Allow> for Loosening {
    fn from(a: Allow) -> Self {
        match a {
            Allow::RawSockets => Loosening::RawSockets,
            Allow::Chflags => Loosening::Chflags,
            Allow::Mlock => Loosening::Mlock,
            Allow::Sysvipc => Loosening::Sysvipc,
        }
    }
}

impl Loosening {
    pub fn as_str(self) -> &'static str {
        match self {
            Loosening::RawSockets => "rawSockets",
            Loosening::Chflags => "chflags",
            Loosening::Mlock => "mlock",
            Loosening::Sysvipc => "sysvipc",
            Loosening::Securelevel => "securelevel",
            Loosening::EnforceStatfs => "enforceStatfs",
            Loosening::NfsVolumes => "nfsVolumes",
            Loosening::IscsiVolumes => "iscsiVolumes",
            Loosening::PluginVolumes => "pluginVolumes",
        }
    }

    /// What a Volume of `driver` takes of its namespace: none for ZFS, a
    /// dataset of the node's own; the host mounts the others (found by an
    /// audit: any namespace's editors could have it mount a server, or a
    /// filesystem image, of their choosing).
    pub fn of_volume(driver: crate::volume::VolumeDriver) -> Option<Loosening> {
        use crate::volume::VolumeDriver;
        match driver {
            VolumeDriver::Zfs => None,
            VolumeDriver::Nfs => Some(Loosening::NfsVolumes),
            VolumeDriver::Iscsi => Some(Loosening::IscsiVolumes),
            VolumeDriver::Plugin => Some(Loosening::PluginVolumes),
        }
    }
}

/// A container's jail profile.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Security {
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub allow: BTreeSet<Allow>,
    /// The jail's `securelevel`, -1 to 3.
    #[serde(default = "securelevel")]
    pub securelevel: i8,
    /// Which mounts the jail sees: 2 its root only, 1 those below it.
    #[serde(default = "enforce_statfs")]
    pub enforce_statfs: u8,
}

fn securelevel() -> i8 {
    SECURELEVEL
}

fn enforce_statfs() -> u8 {
    ENFORCE_STATFS
}

impl Default for Security {
    fn default() -> Self {
        Security {
            allow: BTreeSet::new(),
            securelevel: SECURELEVEL,
            enforce_statfs: ENFORCE_STATFS,
        }
    }
}

impl Security {
    pub fn is_default(&self) -> bool {
        *self == Security::default()
    }

    pub(crate) fn admit(&self, path: &str) -> Result<(), Invalid> {
        if !(-1..=3).contains(&self.securelevel) {
            return Err(Invalid::new(field(path, "securelevel"), "must be -1 to 3"));
        }
        // A pod's containers are children of its infra jail, which has 1;
        // a child may not see more than its parent.
        if !(1..=2).contains(&self.enforce_statfs) {
            return Err(Invalid::new(field(path, "enforceStatfs"), "must be 1 or 2"));
        }
        Ok(())
    }

    /// The parameters a container's jail must have (DESIGN.md §9), for
    /// this profile: the runtime sets them when it creates the jail (from
    /// the `legion.jail` annotation), and the agent checks them once the
    /// container runs. mlock and SysV IPC are off unless their annotations
    /// ask for them. `legion local` gives `Security::default()`'s to the images it
    /// tries, so they run as locked down as on a node.
    pub fn jail_params(&self) -> [(&'static str, String); 4] {
        let allow = |a| self.allow.contains(&a).to_string();
        [
            ("allow.raw_sockets", allow(Allow::RawSockets)),
            ("allow.chflags", allow(Allow::Chflags)),
            ("enforce_statfs", self.enforce_statfs.to_string()),
            ("securelevel", self.securelevel.to_string()),
        ]
    }

    /// [`Security::jail_params`] as the `legion.jail` annotation gives
    /// them: `name=value`, separated by spaces.
    pub fn jail_annotation(&self) -> String {
        self.jail_params()
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(" ")
    }

    /// How this profile loosens the defaults.
    pub fn loosenings(&self) -> BTreeSet<Loosening> {
        let mut l: BTreeSet<Loosening> = self.allow.iter().map(|&a| a.into()).collect();
        if self.securelevel < SECURELEVEL {
            l.insert(Loosening::Securelevel);
        }
        if self.enforce_statfs < ENFORCE_STATFS {
            l.insert(Loosening::EnforceStatfs);
        }
        l
    }
}

/// How the pod's containers, init containers included, loosen their security defaults.
pub fn pod_loosenings(pod: &PodSpec) -> BTreeSet<Loosening> {
    pod.containers()
        .flat_map(|c| c.security.loosenings())
        .collect()
}

/// A namespace's part: the loosenings its containers may use.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NamespaceSecurity {
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub allow: BTreeSet<Loosening>,
}

impl NamespaceSecurity {
    pub fn is_empty(&self) -> bool {
        self.allow.is_empty()
    }

    /// What `pod` uses that this does not allow.
    pub fn refused(&self, pod: &PodSpec) -> Vec<Loosening> {
        pod_loosenings(pod)
            .into_iter()
            .filter(|l| !self.allow.contains(l))
            .collect()
    }

    /// Why `namespace`, with this, refuses `pod`, if it does: admission and
    /// the controller say it alike.
    pub fn refusal(&self, namespace: &str, pod: &PodSpec) -> Option<String> {
        let refused = self.refused(pod);
        if refused.is_empty() {
            return None;
        }
        let items: Vec<&str> = refused.iter().map(|l| l.as_str()).collect();
        Some(format!(
            "namespace {namespace} does not allow its containers' jails {}",
            items.join(", ")
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pod(yaml: &str) -> PodSpec {
        let mut p: PodSpec = serde_yaml_ng::from_str(yaml).unwrap();
        p.admit("pod").unwrap();
        p
    }

    #[test]
    fn defaults_loosen_nothing() {
        let p = pod("containers: [{ name: a, image: x }]");
        assert!(p.containers[0].security.is_default());
        assert!(pod_loosenings(&p).is_empty());
        assert!(NamespaceSecurity::default().refused(&p).is_empty());
    }

    #[test]
    fn loosenings_of_a_pod() {
        let p = pod(
            "initContainers: [{ name: i, image: x, security: { securelevel: 0 } }]\n\
             containers:\n\
             - { name: a, image: x, security: { allow: [rawSockets, sysvipc] } }\n\
             - { name: b, image: x, security: { enforceStatfs: 1, securelevel: 3 } }",
        );
        assert_eq!(
            pod_loosenings(&p).into_iter().collect::<Vec<_>>(),
            [
                Loosening::RawSockets,
                Loosening::Sysvipc,
                Loosening::Securelevel,
                Loosening::EnforceStatfs
            ]
        );
        let ns: NamespaceSecurity =
            serde_yaml_ng::from_str("allow: [rawSockets, securelevel]").unwrap();
        assert_eq!(
            ns.refused(&p),
            [Loosening::Sysvipc, Loosening::EnforceStatfs]
        );
    }

    #[test]
    fn bounds() {
        for (yaml, path) in [
            (
                "{ securelevel: 4 }",
                "pod.containers[0].security.securelevel",
            ),
            (
                "{ securelevel: -2 }",
                "pod.containers[0].security.securelevel",
            ),
            (
                "{ enforceStatfs: 0 }",
                "pod.containers[0].security.enforceStatfs",
            ),
        ] {
            let mut p: PodSpec = serde_yaml_ng::from_str(&format!(
                "containers: [{{ name: a, image: x, security: {yaml} }}]"
            ))
            .unwrap();
            assert_eq!(p.admit("pod").unwrap_err().path, path, "{yaml}");
        }
        let unknown: Result<Security, _> = serde_yaml_ng::from_str("allow: [mount]");
        assert!(unknown.is_err());
    }

}
