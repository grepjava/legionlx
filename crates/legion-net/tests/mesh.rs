//! Live Linux WireGuard mesh test using isolated network namespaces.
//!
//! Run with root / `CAP_NET_ADMIN`:
//!
//! ```sh
//! unshare -U -r -n --mount cargo test -p legion-net --test mesh -- --ignored --nocapture
//! ```

use legion_net::mesh::{self, Mesh, Peer};
use legion_sys::{Shell, Sys};

struct Cleanup<'a>(&'a Shell);

impl Drop for Cleanup<'_> {
    fn drop(&mut self) {
        let _ = self.0.interface_destroy(mesh::INTERFACE);
    }
}

#[test]
#[ignore = "needs root or CAP_NET_ADMIN and Linux wireguard module"]
fn wireguard_mesh_configures_interface_and_peers() {
    let sys = Shell::new();
    let _cleanup = Cleanup(&sys);
    let subnet = "10.200.1.0/24".parse().unwrap();
    let privkey = sys.wg_genkey().unwrap();
    let pubkey_self = sys.wg_pubkey(&privkey).unwrap();
    let other_priv = sys.wg_genkey().unwrap();
    let other_pub = sys.wg_pubkey(&other_priv).unwrap();

    let mesh = Mesh {
        subnet,
        private_key: privkey,
        port: 51820,
        nat: false,
    };
    let peers = vec![
        Peer {
            subnet,
            public_key: pubkey_self,
            endpoint: Some("192.0.2.1:51820".into()),
            relay: false,
            nat: false,
        },
        Peer {
            subnet: "10.200.2.0/24".parse().unwrap(),
            public_key: other_pub.clone(),
            endpoint: Some("192.0.2.2:51820".into()),
            relay: false,
            nat: false,
        },
    ];
    mesh.ensure(&sys).unwrap();
    mesh.apply(&sys, &peers, &[]).unwrap();
    let configured = sys.wg_peers(mesh::INTERFACE).unwrap();
    assert_eq!(configured.len(), 1);
    assert_eq!(configured[0].public_key, other_pub);
}
