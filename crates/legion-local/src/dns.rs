//! The `/etc/resolv.conf` of a container the local mode runs. An image seldom
//! holds one, and without it a container finds no name. A cluster's pods get
//! theirs from the agent, and a build's `RUN` steps are lent the host's.

use std::io::Write;
use std::net::IpAddr;
use std::path::Path;

use crate::runtime::Network;

const RESOLV_CONF: &str = "/etc/resolv.conf";
/// Where systemd-resolved keeps the servers its stub, on a loopback address,
/// passes queries to.
const UPSTREAM: &str = "/run/systemd/resolve/resolv.conf";

/// What a container on `network` should have in `/etc/resolv.conf`, if
/// anything. On the host's network, that is the host's own.
pub(crate) fn resolv_conf(network: Network) -> Option<String> {
    let read = |path: &str| std::fs::read_to_string(path).unwrap_or_default();
    match network {
        Network::Host => Some(read(RESOLV_CONF)).filter(|t| !t.trim().is_empty()),
        Network::Bridge => reachable(&read(RESOLV_CONF)).or_else(|| reachable(&read(UPSTREAM))),
        Network::None => None,
    }
}

/// `text` without the name servers a pod's network namespace cannot reach:
/// those on a loopback address, which there is the pod's own, and those on an
/// interface of the host (`fe80::1%eth0`). `None` if that leaves none.
fn reachable(text: &str) -> Option<String> {
    let mut servers = 0;
    let mut out = String::new();
    for line in text.lines() {
        let mut words = line.split_whitespace();
        if words.next() == Some("nameserver") {
            let ip = words.next().and_then(|w| w.parse::<IpAddr>().ok());
            if ip.is_none_or(|ip| ip.is_loopback()) {
                continue;
            }
            servers += 1;
        }
        out.push_str(line);
        out.push('\n');
    }
    (servers > 0).then_some(out)
}

/// Writes `text` as the `/etc/resolv.conf` of the container whose files are
/// at `root`, unless its image brought one that says something. A link there
/// is replaced, as what it leads to is another system's (`/run/systemd/...`).
pub(crate) fn write(root: &Path, text: &str) -> std::io::Result<()> {
    let etc = legion_crun::inroot::resolve(root, "/etc", true)?;
    let path = etc.join("resolv.conf");
    match std::fs::symlink_metadata(&path) {
        Ok(m) if m.is_file() && m.len() > 0 => return Ok(()),
        // Made anew rather than written over: never through a link.
        Ok(_) => std::fs::remove_file(&path)?,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => std::fs::create_dir_all(&etc)?,
        Err(e) => return Err(e),
    }
    let mut file = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)?;
    file.write_all(text.as_bytes())?;
    // Read by whatever user the image runs as, whatever the umask here.
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        file.set_permissions(std::fs::Permissions::from_mode(0o644))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_pod_keeps_only_servers_it_can_reach() {
        let text = "# made by resolved\nnameserver 127.0.0.53\nnameserver ::1\n\
                    nameserver fe80::1%2\nnameserver 192.0.2.1\noptions edns0\nsearch lan\n";
        assert_eq!(
            reachable(text).unwrap(),
            "# made by resolved\nnameserver 192.0.2.1\noptions edns0\nsearch lan\n"
        );
        assert_eq!(reachable("nameserver 127.0.0.53\nsearch lan\n"), None);
        assert_eq!(reachable(""), None);
        assert_eq!(resolv_conf(Network::None), None);
    }

    #[test]
    fn a_container_gets_one_unless_its_image_has_one() {
        const TEXT: &str = "nameserver 192.0.2.1\n";
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        let conf = root.join("etc/resolv.conf");
        std::fs::create_dir(&root).unwrap();

        // No /etc at all, then an empty file.
        write(&root, TEXT).unwrap();
        assert_eq!(std::fs::read_to_string(&conf).unwrap(), TEXT);
        std::fs::write(&conf, "").unwrap();
        write(&root, TEXT).unwrap();
        assert_eq!(std::fs::read_to_string(&conf).unwrap(), TEXT);

        // The image's own stays.
        write(&root, "nameserver 192.0.2.2\n").unwrap();
        assert_eq!(std::fs::read_to_string(&conf).unwrap(), TEXT);
    }

    #[cfg(unix)]
    #[test]
    fn links_are_not_followed_out_of_the_container() {
        use std::os::unix::fs::symlink;
        const TEXT: &str = "nameserver 192.0.2.1\n";
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        let outside = tmp.path().join("outside");
        std::fs::create_dir_all(root.join("etc")).unwrap();
        std::fs::create_dir(&outside).unwrap();
        std::fs::write(outside.join("resolv.conf"), "the host's").unwrap();

        // The file is a link to the host's.
        symlink(outside.join("resolv.conf"), root.join("etc/resolv.conf")).unwrap();
        write(&root, TEXT).unwrap();
        let made = root.join("etc/resolv.conf");
        assert!(std::fs::symlink_metadata(&made).unwrap().is_file());
        assert_eq!(std::fs::read_to_string(&made).unwrap(), TEXT);

        // /etc itself is.
        std::fs::remove_dir_all(root.join("etc")).unwrap();
        symlink(&outside, root.join("etc")).unwrap();
        write(&root, TEXT).unwrap();
        assert_eq!(
            std::fs::read_to_string(outside.join("resolv.conf")).unwrap(),
            "the host's"
        );
    }
}
