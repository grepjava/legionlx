//! Reads installed packages from a container root filesystem's package database
//! (Debian/Ubuntu `dpkg`, Alpine `apk`, RPM `rpmdb`, or legacy FreeBSD `pkg`).

use std::path::Path;

/// A package registered in an image's package database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Package {
    pub name: String,
    pub version: String,
    /// Source package / origin, if recorded by the package manager.
    pub origin: String,
}

/// Reads the packages registered in the root filesystem at `root`, or returns
/// `Ok(None)` if no recognized package database is present.
pub fn from_root(root: &Path) -> std::io::Result<Option<Vec<Package>>> {
    let dpkg_status = root.join("var/lib/dpkg/status");
    if dpkg_status.is_file() {
        let text = std::fs::read_to_string(&dpkg_status)?;
        return Ok(Some(parse_dpkg_status(&text)));
    }

    let apk_db = root.join("lib/apk/db/installed");
    if apk_db.is_file() {
        let text = std::fs::read_to_string(&apk_db)?;
        return Ok(Some(parse_apk_installed(&text)));
    }

    let has_rpm = root.join("usr/lib/sysimage/rpm/rpmdb.sqlite").is_file()
        || root.join("var/lib/rpm/rpmdb.sqlite").is_file()
        || root.join("var/lib/rpm/Packages").is_file()
        || root.join("var/lib/rpm/Packages.db").is_file();
    if has_rpm {
        match std::process::Command::new("rpm")
            .arg("--root")
            .arg(root)
            .args([
                "-qa",
                "--qf",
                "%{NAME}\t%{VERSION}-%{RELEASE}\t%{SOURCERPM}\n",
            ])
            .output()
        {
            Ok(out) if out.status.success() => {
                let mut pkgs = parse_tsv(&String::from_utf8_lossy(&out.stdout));
                sort_and_dedup(&mut pkgs);
                return Ok(Some(pkgs));
            }
            Ok(out) => {
                return Err(std::io::Error::other(format!(
                    "rpm could not list the image's packages: {}",
                    String::from_utf8_lossy(&out.stderr).trim()
                )));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        }
    }

    if root.join("var/db/pkg/local.sqlite").is_file() {
        let dbdir = root.join("var/db/pkg");
        match std::process::Command::new("pkg")
            .arg("-o")
            .arg(format!("PKG_DBDIR={}", dbdir.display()))
            .args(["shell", "-separator", "\t"])
            .arg("select name, version, origin from packages order by name")
            .output()
        {
            Ok(out) if out.status.success() => {
                let mut pkgs = parse_tsv(&String::from_utf8_lossy(&out.stdout));
                sort_and_dedup(&mut pkgs);
                return Ok(Some(pkgs));
            }
            Ok(out) => {
                return Err(std::io::Error::other(format!(
                    "pkg could not list the image's packages: {}",
                    String::from_utf8_lossy(&out.stderr).trim()
                )));
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e),
        }
    }

    Ok(None)
}

/// Parses Debian/Ubuntu `/var/lib/dpkg/status`.
pub fn parse_dpkg_status(text: &str) -> Vec<Package> {
    let mut pkgs = Vec::new();
    let mut name = String::new();
    let mut version = String::new();
    let mut origin = String::new();
    let mut installed = false;

    let flush = |pkgs: &mut Vec<Package>,
                 name: &mut String,
                 version: &mut String,
                 origin: &mut String,
                 installed: &mut bool| {
        if *installed && !name.is_empty() && !version.is_empty() {
            pkgs.push(Package {
                name: std::mem::take(name),
                version: std::mem::take(version),
                origin: std::mem::take(origin),
            });
        } else {
            name.clear();
            version.clear();
            origin.clear();
        }
        *installed = false;
    };

    for raw in text.lines() {
        let line = raw.trim_end_matches('\r');
        if line.is_empty() {
            flush(
                &mut pkgs,
                &mut name,
                &mut version,
                &mut origin,
                &mut installed,
            );
            continue;
        }
        if line.starts_with([' ', '\t']) {
            continue;
        }
        let Some((key, val)) = line.split_once(':') else {
            continue;
        };
        let val = val.trim();
        match key {
            "Package" => name = val.to_owned(),
            "Version" => version = val.to_owned(),
            "Source" => {
                // `Source: foo (1.2.3-4)` -> `foo`.
                origin = val.split_whitespace().next().unwrap_or("").to_owned();
            }
            "Status" => {
                installed = val.split_whitespace().last() == Some("installed");
            }
            _ => {}
        }
    }
    flush(
        &mut pkgs,
        &mut name,
        &mut version,
        &mut origin,
        &mut installed,
    );
    sort_and_dedup(&mut pkgs);
    pkgs
}

/// Parses Alpine `/lib/apk/db/installed`.
pub fn parse_apk_installed(text: &str) -> Vec<Package> {
    let mut pkgs = Vec::new();
    let mut name = String::new();
    let mut version = String::new();
    let mut origin = String::new();

    let flush =
        |pkgs: &mut Vec<Package>, name: &mut String, version: &mut String, origin: &mut String| {
            if !name.is_empty() && !version.is_empty() {
                pkgs.push(Package {
                    name: std::mem::take(name),
                    version: std::mem::take(version),
                    origin: std::mem::take(origin),
                });
            } else {
                name.clear();
                version.clear();
                origin.clear();
            }
        };

    for raw in text.lines() {
        let line = raw.trim_end_matches('\r');
        if line.is_empty() {
            flush(&mut pkgs, &mut name, &mut version, &mut origin);
            continue;
        }
        if let Some(v) = line.strip_prefix("P:") {
            name = v.trim().to_owned();
        } else if let Some(v) = line.strip_prefix("V:") {
            version = v.trim().to_owned();
        } else if let Some(v) = line.strip_prefix("o:") {
            origin = v.trim().to_owned();
        }
    }
    flush(&mut pkgs, &mut name, &mut version, &mut origin);
    sort_and_dedup(&mut pkgs);
    pkgs
}

/// Parses tab-separated rows of `name\tversion[\torigin]`.
pub fn parse_tsv(text: &str) -> Vec<Package> {
    text.lines()
        .filter_map(|line| {
            let mut fields = line.split('\t');
            Some(Package {
                name: fields.next().filter(|n| !n.is_empty())?.to_owned(),
                version: fields.next().filter(|v| !v.is_empty())?.to_owned(),
                origin: fields
                    .next()
                    .filter(|o| *o != "(none)")
                    .unwrap_or("")
                    .to_owned(),
            })
        })
        .collect()
}

fn sort_and_dedup(pkgs: &mut Vec<Package>) {
    pkgs.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.version.cmp(&b.version)));
    pkgs.dedup_by(|a, b| a.name == b.name && a.version == b.version);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dpkg_status_lists_installed_packages_only() {
        let sample = "\
Package: zlib1g
Status: install ok installed
Priority: optional
Source: zlib (1:1.2.13.dfsg-1)
Version: 1:1.2.13.dfsg-1+b1
Description: compression library - runtime
 multiline description

Package: removed-pkg
Status: deinstall ok config-files
Version: 1.0-1

Package: curl
Status: hold ok installed
Version: 7.88.1-10+deb12u8
";
        let got = parse_dpkg_status(sample);
        assert_eq!(
            got,
            vec![
                Package {
                    name: "curl".into(),
                    version: "7.88.1-10+deb12u8".into(),
                    origin: String::new(),
                },
                Package {
                    name: "zlib1g".into(),
                    version: "1:1.2.13.dfsg-1+b1".into(),
                    origin: "zlib".into(),
                },
            ]
        );
    }

    #[test]
    fn apk_installed_parses_alpine_db() {
        let sample = "\
C:Q1abc
P:musl
V:1.2.5-r0
A:x86_64
o:musl

C:Q1def
P:busybox
V:1.36.1-r29
o:busybox
";
        let got = parse_apk_installed(sample);
        assert_eq!(
            got,
            vec![
                Package {
                    name: "busybox".into(),
                    version: "1.36.1-r29".into(),
                    origin: "busybox".into(),
                },
                Package {
                    name: "musl".into(),
                    version: "1.2.5-r0".into(),
                    origin: "musl".into(),
                },
            ]
        );
    }

    #[test]
    fn from_root_detects_dpkg_apk_or_none() {
        let dir = tempfile::tempdir().unwrap();
        assert_eq!(from_root(dir.path()).unwrap(), None);

        let dpkg = dir.path().join("var/lib/dpkg");
        std::fs::create_dir_all(&dpkg).unwrap();
        std::fs::write(
            dpkg.join("status"),
            "Package: bash\nStatus: install ok installed\nVersion: 5.2.15-2\n",
        )
        .unwrap();
        let got = from_root(dir.path()).unwrap().unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].name, "bash");

        let dir2 = tempfile::tempdir().unwrap();
        let apk = dir2.path().join("lib/apk/db");
        std::fs::create_dir_all(&apk).unwrap();
        std::fs::write(apk.join("installed"), "P:alpine-baselayout\nV:3.6.5-r0\n").unwrap();
        let got2 = from_root(dir2.path()).unwrap().unwrap();
        assert_eq!(got2.len(), 1);
        assert_eq!(got2[0].name, "alpine-baselayout");
    }
}
