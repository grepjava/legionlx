//! The node's host as its agent reads it for the managers: Linux OS release,
//! kernel version, boot mode and boot time, and ZFS pools' health
//! (`zpool status -j`, OpenZFS 2.3 and later), sent with heartbeats for the
//! leader to write into the Node when it changes.
//! The pools' scrubs are started here too, when the Node schedules them.

use legion_api::node::{HostFacts, HostReport, Pool, PoolScan};
use legion_sys::Sys;
use serde_json::Value;

/// What the host is and its pools, as read now; what can't be read is
/// left out rather than failing the rest.
pub fn read(sys: &dyn Sys) -> HostReport {
    let run = |program: &str, args: &[&str]| {
        sys.run_program(program, args, "")
            .ok()
            .map(|s| s.trim().to_owned())
    };
    let kernel = run("uname", &["-r"]).unwrap_or_default();
    let release = std::fs::read_to_string("/etc/os-release")
        .ok()
        .and_then(|s| parse_os_release(&s))
        .unwrap_or_else(|| kernel.clone());
    let host = if !release.is_empty() || !kernel.is_empty() {
        let boot = if std::path::Path::new("/sys/firmware/efi").exists() {
            "UEFI".to_owned()
        } else {
            "BIOS".to_owned()
        };
        let booted_ms = std::fs::read_to_string("/proc/stat")
            .ok()
            .and_then(|s| parse_proc_stat_btime(&s))
            .unwrap_or_default();
        Some(HostFacts {
            release,
            kernel,
            boot,
            booted_ms,
        })
    } else {
        None
    };
    let pools = run("zpool", &["status", "-j", "-p", "--json-int"])
        .map(|j| pools(&j))
        .unwrap_or_default();
    HostReport { host, pools }
}

/// Parses `PRETTY_NAME` (falling back to `NAME`) from `/etc/os-release`.
pub fn parse_os_release(raw: &str) -> Option<String> {
    let mut name = None;
    for line in raw.lines() {
        let line = line.trim();
        if let Some(val) = line.strip_prefix("PRETTY_NAME=") {
            return Some(val.trim_matches('"').trim_matches('\'').to_owned());
        }
        if let Some(val) = line.strip_prefix("NAME=") {
            name = Some(val.trim_matches('"').trim_matches('\'').to_owned());
        }
    }
    name
}

/// Parses `btime <unix_secs>` from Linux `/proc/stat` into milliseconds since
/// the epoch.
pub fn parse_proc_stat_btime(raw: &str) -> Option<i64> {
    for line in raw.lines() {
        let mut parts = line.split_whitespace();
        if parts.next() == Some("btime") {
            let secs: i64 = parts.next()?.parse().ok()?;
            return Some(secs * 1000);
        }
    }
    None
}

/// A number from `zpool status -j`, given as one or, without
/// `--json-int`, as a string.
fn num(v: &Value) -> u64 {
    v.as_u64()
        .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        .unwrap_or(0)
}

/// Read, write and checksum errors of a vdev and every vdev under it.
fn errors(v: &Value, out: &mut [u64; 3]) {
    out[0] += num(&v["read_errors"]);
    out[1] += num(&v["write_errors"]);
    out[2] += num(&v["checksum_errors"]);
    if let Some(children) = v["vdevs"].as_object() {
        for c in children.values() {
            errors(c, out);
        }
    }
}

/// The pools in `zpool status -j -p --json-int`'s output. A pool's space
/// moves in steps of a hundredth of its size (see [`Pool`]).
pub fn pools(json: &str) -> Vec<Pool> {
    let Ok(all) = serde_json::from_str::<Value>(json) else {
        return Vec::new();
    };
    let Some(pools) = all["pools"].as_object() else {
        return Vec::new();
    };
    let mut out: Vec<Pool> = pools
        .iter()
        .map(|(name, p)| {
            // The pool's own vdev, named as it is, holds its space.
            let root = &p["vdevs"][name];
            let size = num(&root["total_space"]);
            let step = (size / 100).max(1);
            let mut errs = [0; 3];
            if let Some(vdevs) = p["vdevs"].as_object() {
                for v in vdevs.values() {
                    errors(v, &mut errs);
                }
            }
            let s = &p["scan_stats"];
            let scan = s["function"]
                .as_str()
                .filter(|f| !f.is_empty() && *f != "NONE")
                .map(|f| {
                    let at = |k: &str| Some(num(&s[k]) as i64 * 1000).filter(|t| *t > 0);
                    PoolScan {
                        function: f.to_lowercase(),
                        state: s["state"].as_str().unwrap_or_default().to_lowercase(),
                        start_ms: at("start_time"),
                        end_ms: at("end_time"),
                        errors: num(&s["errors"]),
                    }
                });
            Pool {
                name: name.clone(),
                state: p["state"].as_str().unwrap_or("UNKNOWN").to_owned(),
                size_bytes: size,
                alloc_bytes: num(&root["alloc_space"]) / step * step,
                read_errors: errs[0],
                write_errors: errs[1],
                checksum_errors: errs[2],
                scan,
            }
        })
        .collect();
    out.sort_by(|a, b| a.name.cmp(&b.name));
    out
}

/// The pools due a scrub at `now_ms` on a node scrubbing every `days`:
/// none running, and the last ended longer ago than that, or never.
pub fn due(pools: &[Pool], days: u32, now_ms: i64) -> Vec<String> {
    let every = i64::from(days) * 86_400_000;
    pools
        .iter()
        .filter(|p| p.healthy() && !p.scanning())
        .filter(|p| p.scrubbed_ms().is_none_or(|t| now_ms - t >= every))
        .map(|p| p.name.clone())
        .collect()
}

/// The pools with an unfulfilled on-demand scrub request in `requests`
/// (`pool -> requested_ms`, with `""` applying to every healthy pool):
/// healthy, not scanning, and last scrub started more than 1 s before the
/// request (covering OpenZFS's whole-second `start_time` resolution).
pub fn requested(
    pools: &[Pool],
    requests: &std::collections::BTreeMap<String, i64>,
) -> Vec<(String, i64)> {
    if requests.is_empty() {
        return Vec::new();
    }
    let all = requests.get("").copied().filter(|&t| t > 0);
    pools
        .iter()
        .filter(|p| p.healthy() && !p.scanning())
        .filter_map(|p| {
            let specific = requests.get(&p.name).copied().filter(|&t| t > 0);
            let req_ms = match (all, specific) {
                (Some(a), Some(b)) => a.max(b),
                (Some(a), None) => a,
                (None, Some(b)) => b,
                (None, None) => return None,
            };
            let needed = p
                .scrub_started_ms()
                .is_none_or(|t| t < req_ms.saturating_sub(1_000));
            needed.then(|| (p.name.clone(), req_ms))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const STATUS: &str = r#"{"output_version":{"command":"zpool status","vers_major":0,"vers_minor":1},
      "pools":{
        "zroot":{"name":"zroot","state":"ONLINE",
          "scan_stats":{"function":"SCRUB","state":"FINISHED","start_time":1794226684,"end_time":1794226751,"errors":0},
          "vdevs":{"zroot":{"name":"zroot","vdev_type":"root","state":"ONLINE",
            "alloc_space":54541230080,"total_space":253403070464,
            "read_errors":0,"write_errors":0,"checksum_errors":0,
            "vdevs":{"nvme0n1p3":{"name":"nvme0n1p3","vdev_type":"disk","state":"ONLINE",
              "read_errors":0,"write_errors":0,"checksum_errors":0}}}},
          "error_count":0},
        "tank":{"name":"tank","state":"DEGRADED",
          "scan_stats":{"function":"NONE"},
          "vdevs":{"tank":{"name":"tank","vdev_type":"root","state":"DEGRADED",
            "alloc_space":"1000","total_space":"100000",
            "read_errors":0,"write_errors":0,"checksum_errors":0,
            "vdevs":{"mirror-0":{"name":"mirror-0","vdev_type":"mirror","state":"DEGRADED",
              "read_errors":0,"write_errors":0,"checksum_errors":0,
              "vdevs":{"/tmp/a":{"state":"ONLINE","read_errors":2,"write_errors":0,"checksum_errors":5},
                       "/tmp/b":{"state":"OFFLINE","read_errors":0,"write_errors":1,"checksum_errors":0}}}}}}}}}"#;

    #[test]
    fn pools_are_read_with_their_state_errors_space_and_scrub() {
        let p = pools(STATUS);
        assert_eq!(p.len(), 2);
        let (tank, zroot) = (&p[0], &p[1]);
        assert_eq!(
            (tank.name.as_str(), tank.state.as_str()),
            ("tank", "DEGRADED")
        );
        assert_eq!(
            (tank.read_errors, tank.write_errors, tank.checksum_errors),
            (2, 1, 5),
            "every device's errors, however deep"
        );
        assert_eq!(tank.scan, None, "never scanned");
        assert_eq!(
            (tank.size_bytes, tank.alloc_bytes),
            (100_000, 1000),
            "numbers as strings too"
        );
        assert!(zroot.healthy());
        assert_eq!(zroot.scrubbed_ms(), Some(1_794_226_751_000));
        assert_eq!(zroot.percent_used(), 21);
        assert_eq!(zroot.alloc_bytes % (253_403_070_464 / 100), 0);
    }

    #[test]
    fn unreadable_status_is_no_pools() {
        assert_eq!(pools("zpool: unrecognized option"), []);
        assert_eq!(pools(r#"{"pools":{}}"#), []);
    }

    #[test]
    fn parses_linux_os_release_and_btime() {
        assert_eq!(
            parse_os_release("NAME=Fedora\nPRETTY_NAME=\"Fedora Linux 45\"\n"),
            Some("Fedora Linux 45".to_owned())
        );
        assert_eq!(
            parse_proc_stat_btime("cpu 1 2 3\nbtime 1795035876\nprocesses 42\n"),
            Some(1_795_035_876_000)
        );
        assert_eq!(parse_proc_stat_btime("nonsense"), None);
    }

    #[test]
    fn a_scrub_is_due_when_the_last_is_older_than_the_schedule() {
        let p = pools(STATUS);
        let day = 86_400_000i64;
        let scrubbed = 1_794_226_751_000;
        assert_eq!(due(&p, 30, scrubbed + 29 * day), Vec::<String>::new());
        assert_eq!(due(&p, 30, scrubbed + 30 * day), ["zroot"]);
        let mut running = p.clone();
        running[1].scan.as_mut().unwrap().state = "scanning".into();
        assert_eq!(due(&running, 30, scrubbed + 31 * day), Vec::<String>::new());
    }

    #[test]
    fn on_demand_scrub_respects_health_scan_and_timestamps() {
        use std::collections::BTreeMap;
        let p = pools(STATUS);
        let started = 1_794_226_684_000i64;
        // Request older than (or within same second of) last scrub start is ignored.
        assert!(requested(&p, &BTreeMap::from([("".into(), started)])).is_empty());
        assert!(requested(&p, &BTreeMap::from([("zroot".into(), started + 999)])).is_empty());
        // Request after last scrub selects healthy zroot, skips degraded tank.
        assert_eq!(
            requested(&p, &BTreeMap::from([("".into(), started + 5_000)])),
            vec![("zroot".to_owned(), started + 5_000)]
        );
        // Specific pool name only selects that pool.
        assert!(requested(&p, &BTreeMap::from([("other".into(), started + 5_000)])).is_empty());
        assert_eq!(
            requested(&p, &BTreeMap::from([("zroot".into(), started + 5_000)])),
            vec![("zroot".to_owned(), started + 5_000)]
        );
        // Already scanning pool is skipped.
        let mut running = p.clone();
        running[1].scan.as_mut().unwrap().state = "scanning".into();
        assert!(requested(&running, &BTreeMap::from([("".into(), started + 5_000)])).is_empty());
    }
}
