//! The managers' floating address (DESIGN.md §3.8): leader-announced VIP on
//! Linux (`ip addr replace <addr>/32 dev <iface>` + gratuitous ARP).
//!
//! Any manager answers the API, so the address needs only to be on the Raft
//! leader; when leadership changes, the new leader assigns the `/32` address
//! and announces it via gratuitous ARP while followers release it. On shutdown
//! the leader releases the address immediately.

use std::sync::Arc;
use std::time::Duration;

use legion_store::NodeId;
use legion_sys::Sys;
use tokio::sync::watch;

/// How often the address state is reconciled, in case external link changes
/// removed or modified it.
const PERIOD: Duration = Duration::from_secs(5);

#[derive(Debug, Clone)]
pub struct VipConfig {
    pub interface: String,
    pub vhid: u8,
    pub addr: std::net::Ipv4Addr,
    pub password: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VipState {
    Active,
    Standby,
}

impl VipState {
    pub fn as_str(self) -> &'static str {
        match self {
            VipState::Active => "master",
            VipState::Standby => "backup",
        }
    }
}

/// Holds the floating address while this manager is the Raft leader.
pub async fn run(
    sys: Arc<dyn Sys>,
    config: VipConfig,
    mut metrics: watch::Receiver<openraft::RaftMetrics<NodeId, openraft::BasicNode>>,
    id: NodeId,
    mut closing: watch::Receiver<bool>,
) {
    let mut failing = false;
    loop {
        let leading = metrics.borrow().current_leader == Some(id);
        match set(&sys, &config, leading).await {
            Ok(state) => {
                if failing {
                    tracing::info!("the floating address is set again");
                    failing = false;
                }
                tracing::debug!(leading, state = state.as_str(), "floating address");
            }
            Err(e) => {
                if !failing {
                    tracing::warn!(addr = %config.addr, "setting the floating address: {e}");
                    failing = true;
                }
            }
        }
        tokio::select! {
            changed = metrics.changed() => if changed.is_err() { break },
            _ = tokio::time::sleep(PERIOD) => {}
            _ = closing.wait_for(|c| *c) => break,
        }
    }
    let (sys2, config2) = (sys.clone(), config.clone());
    match tokio::task::spawn_blocking(move || sys2.vip_remove(&config2.interface, config2.addr))
        .await
    {
        Ok(Ok(())) => tracing::info!(addr = %config.addr, "floating address released"),
        Ok(Err(e)) => tracing::warn!("releasing the floating address: {e}"),
        Err(e) => tracing::warn!("releasing the floating address: {e}"),
    }
}

/// Assigns the floating `/32` address when leading and removes it when
/// following. Returns the resulting state.
async fn set(sys: &Arc<dyn Sys>, config: &VipConfig, leading: bool) -> Result<VipState, String> {
    let (sys, config) = (sys.clone(), config.clone());
    tokio::task::spawn_blocking(move || {
        if leading {
            sys.vip_add(&config.interface, config.addr)
                .map_err(|e| e.to_string())?;
            Ok(VipState::Active)
        } else {
            if sys
                .vip_has(&config.interface, config.addr)
                .map_err(|e| e.to_string())?
            {
                sys.vip_remove(&config.interface, config.addr)
                    .map_err(|e| e.to_string())?;
            }
            Ok(VipState::Standby)
        }
    })
    .await
    .map_err(|e| e.to_string())?
}

#[cfg(test)]
mod tests {
    use super::*;
    use legion_sys::FakeSys;

    fn config() -> VipConfig {
        VipConfig {
            interface: "eth0".into(),
            vhid: 9,
            addr: "192.0.2.100".parse().unwrap(),
            password: "pw".into(),
        }
    }

    #[tokio::test]
    async fn the_leader_takes_the_address_and_followers_stand_by() {
        let fake = Arc::new(FakeSys::new());
        let sys: Arc<dyn Sys> = fake.clone();
        let cfg = config();

        assert_eq!(set(&sys, &cfg, false).await.unwrap(), VipState::Standby);
        assert!(!fake.vip_has("eth0", cfg.addr).unwrap());

        assert_eq!(set(&sys, &cfg, true).await.unwrap(), VipState::Active);
        assert!(fake.vip_has("eth0", cfg.addr).unwrap());

        // Stepping down releases the address immediately so the new leader owns it.
        assert_eq!(set(&sys, &cfg, false).await.unwrap(), VipState::Standby);
        assert!(!fake.vip_has("eth0", cfg.addr).unwrap());
    }
}
