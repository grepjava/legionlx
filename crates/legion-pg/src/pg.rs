//! The operations, over a [`Host`] that runs PostgreSQL's tools: the
//! real one ([`System`]) or a test's.

use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};

use legion_api::replication::spi::{
    self, Capabilities, Describe, Lag, Member, Position, Request, Role, Status,
};
use serde::Deserialize;
use serde_json::{Value, json};

/// The configuration file this plugin owns, included from
/// `postgresql.conf`.
pub const CONF: &str = "legion-replication.conf";
const INCLUDE: &str = "include_if_exists = 'legion-replication.conf'";
/// The replication password, as libpq's password file, for a replica's
/// `primary_conninfo`.
pub const PASSFILE: &str = "legion-replication.pgpass";
/// The spool, in the data directory, that `archive_command` leaves each
/// finished WAL file in for Legion to ship (`replication.archive`).
pub const SPOOL: &str = "legion_wal";
/// Files the spool holds at most: past them `archive-wal` fails, so
/// PostgreSQL keeps its WAL (and says why) rather than the spool filling
/// the Volume while Legion cannot ship.
pub const SPOOL_MAX: usize = 1024;
/// In the data directory: the restore it was set up for (`restore.id`).
pub const RESTORE_ID: &str = "legion_restore.id";
const HBA_BEGIN: &str = "# legion-replication begin";
const HBA_END: &str = "# legion-replication end";

/// A failed operation, with the code Legion acts on.
#[derive(Debug)]
pub struct Fail {
    pub code: &'static str,
    pub message: String,
    /// With `retry` from `prepare`: how far this member's data goes.
    pub position: Option<Position>,
}

impl Fail {
    pub fn new(message: impl Into<String>) -> Self {
        Fail {
            code: "failed",
            message: message.into(),
            position: None,
        }
    }

    fn code(code: &'static str, message: impl Into<String>) -> Self {
        Fail {
            code,
            message: message.into(),
            position: None,
        }
    }
}

type R<T> = Result<T, Fail>;

/// What a command did.
#[derive(Debug, Clone, Default)]
pub struct Output {
    pub ok: bool,
    pub stdout: String,
    pub stderr: String,
}

/// Runs PostgreSQL's tools.
pub trait Host {
    fn run(
        &mut self,
        program: &str,
        args: &[String],
        env: &[(&str, String)],
        stdin: Option<&str>,
        deadline: i64,
    ) -> R<Output>;

    /// As [`Host::run`], a long copy: what it writes to error is passed on
    /// line by line as it comes, as the plugin's progress
    /// ([`spi::PROGRESS`]), so the agent can show how far it has come.
    fn run_shown(
        &mut self,
        program: &str,
        args: &[String],
        env: &[(&str, String)],
        deadline: i64,
    ) -> R<Output> {
        self.run(program, args, env, None, deadline)
    }

    fn env(&self, key: &str) -> Option<String>;
}

/// The jail's own processes.
pub struct System;

impl Host for System {
    fn run(
        &mut self,
        program: &str,
        args: &[String],
        env: &[(&str, String)],
        stdin: Option<&str>,
        deadline: i64,
    ) -> R<Output> {
        run_system(program, args, env, stdin, deadline, false)
    }

    fn run_shown(
        &mut self,
        program: &str,
        args: &[String],
        env: &[(&str, String)],
        deadline: i64,
    ) -> R<Output> {
        run_system(program, args, env, None, deadline, true)
    }

    fn env(&self, key: &str) -> Option<String> {
        std::env::var(key).ok()
    }
}

/// The lines whole in `pending` once `more` is added, as progress lines of
/// `program`'s, the rest kept for the next. A tool redrawing one line
/// (a carriage return, on a terminal) is read as writing one line after another.
pub fn shown_lines(program: &str, pending: &mut String, more: &str) -> Vec<String> {
    pending.push_str(more);
    let Some(end) = pending.rfind(['\n', '\r']) else {
        return Vec::new();
    };
    let whole: String = pending.drain(..=end).collect();
    let mark = format!("{program}: ");
    whole
        .split(['\n', '\r'])
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .map(|l| {
            format!(
                "{}{program}: {}",
                spi::PROGRESS,
                l.strip_prefix(&mark).unwrap_or(l)
            )
        })
        .collect()
}

/// Resolves a PostgreSQL binary on `PATH`, falling back to Debian/Ubuntu's
/// `/usr/lib/postgresql/<major>/bin/<program>` (highest version first).
fn resolve_pg_program(program: &str) -> PathBuf {
    let p = Path::new(program);
    if p.components().count() > 1 {
        return p.to_path_buf();
    }
    if let Ok(path_var) = std::env::var("PATH") {
        for dir in std::env::split_paths(&path_var) {
            let cand = dir.join(program);
            if cand.is_file() {
                return cand;
            }
        }
    }
    if let Ok(entries) = std::fs::read_dir("/usr/lib/postgresql") {
        let mut versions: Vec<(u32, PathBuf)> = entries
            .flatten()
            .filter_map(|e| {
                let ver: u32 = e.file_name().to_str()?.parse().ok()?;
                let cand = e.path().join("bin").join(program);
                cand.is_file().then_some((ver, cand))
            })
            .collect();
        versions.sort_by_key(|(ver, _)| std::cmp::Reverse(*ver));
        if let Some((_, cand)) = versions.into_iter().next() {
            return cand;
        }
    }
    PathBuf::from(program)
}

/// Reads process command lines from Linux `/proc/*/cmdline` as a fallback when
/// `ps` is absent (e.g., minimal or BusyBox/Alpine containers).
fn proc_cmdlines() -> String {
    let Ok(entries) = std::fs::read_dir("/proc") else {
        return String::new();
    };
    let mut out = String::new();
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(s) = name.to_str() else { continue };
        if !s.bytes().all(|b| b.is_ascii_digit()) {
            continue;
        }
        if let Ok(bytes) = std::fs::read(entry.path().join("cmdline")) {
            let line: String = bytes
                .split(|&b| b == 0)
                .filter(|seg| !seg.is_empty())
                .map(|seg| String::from_utf8_lossy(seg).into_owned())
                .collect::<Vec<_>>()
                .join(" ");
            if !line.is_empty() {
                out.push_str(&line);
                out.push('\n');
            }
        }
    }
    out
}

fn run_system(
    program: &str,
    args: &[String],
    env: &[(&str, String)],
    stdin: Option<&str>,
    deadline: i64,
    shown: bool,
) -> R<Output> {
    use std::io::Write;
    use std::process::{Command, Stdio};
    let mut cmd = Command::new(resolve_pg_program(program));
    cmd.args(args)
        .stdin(if stdin.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    for (k, v) in env {
        cmd.env(k, v);
    }
    let mut child = cmd
        .spawn()
        .map_err(|e| Fail::new(format!("running {program}: {e}")))?;
    if let (Some(text), Some(mut pipe)) = (stdin, child.stdin.take()) {
        pipe.write_all(text.as_bytes())
            .map_err(|e| Fail::new(format!("writing to {program}: {e}")))?;
    }
    // Read both pipes aside, so a full one cannot stall the child.
    let read = |p: Option<Box<dyn std::io::Read + Send>>, show: Option<String>| {
        std::thread::spawn(move || {
            let mut s = String::new();
            let Some(mut p) = p else {
                return s;
            };
            let Some(program) = show else {
                let _ = p.read_to_string(&mut s);
                return s;
            };
            let (mut buf, mut pending) = ([0u8; 4096], String::new());
            while let Ok(n) = p.read(&mut buf) {
                if n == 0 {
                    break;
                }
                let more = String::from_utf8_lossy(&buf[..n]);
                s.push_str(&more);
                let lines = shown_lines(&program, &mut pending, &more);
                let mut e = std::io::stderr().lock();
                for l in lines {
                    let _ = writeln!(e, "{l}");
                }
            }
            let lines = shown_lines(&program, &mut pending, "\n");
            let mut e = std::io::stderr().lock();
            for l in lines {
                let _ = writeln!(e, "{l}");
            }
            s
        })
    };
    let out = read(child.stdout.take().map(|p| Box::new(p) as _), None);
    let err = read(
        child.stderr.take().map(|p| Box::new(p) as _),
        shown.then(|| program.to_owned()),
    );
    let status = loop {
        match child.try_wait() {
            Ok(Some(s)) => break s,
            Ok(None) if now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(Fail::new(format!("{program} did not finish in time")));
            }
            Ok(None) => std::thread::sleep(std::time::Duration::from_millis(50)),
            Err(e) => return Err(Fail::new(format!("waiting for {program}: {e}"))),
        }
    };
    Ok(Output {
        ok: status.success(),
        stdout: out.join().unwrap_or_default(),
        stderr: err.join().unwrap_or_default(),
    })
}

fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as i64)
}

/// The Service's `replication.options`.
#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "camelCase", default, deny_unknown_fields)]
pub struct Options {
    /// Unset, `$PGDATA`, else `/var/db/postgres/data`.
    pgdata: Option<String>,
    port: u16,
    /// Where the server's Unix socket is, for the plugin's own queries.
    socket_dir: String,
    /// The user the plugin queries the local server as, over the socket.
    superuser: String,
    /// For `initdb`: the superuser's password.
    superuser_password_file: Option<String>,
    replication_user: String,
    replication_password_file: Option<String>,
    max_slot_wal_keep_size: String,
    /// WAL every member keeps, whatever its replicas: a primary cut off and
    /// back is rewound (`pg_rewind`) from the last checkpoint before the
    /// timelines parted, which it must still hold.
    wal_keep_size: String,
    initdb_args: Vec<String>,
    /// Where replicas (and, with `allowClients`, clients) connect from.
    cidrs: Vec<String>,
    /// Let every user in from `cidrs` with a password, as a new database
    /// would otherwise refuse everyone from the network.
    allow_clients: bool,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            pgdata: None,
            port: 5432,
            socket_dir: "/tmp".into(),
            superuser: "postgres".into(),
            superuser_password_file: None,
            replication_user: "replicator".into(),
            replication_password_file: None,
            max_slot_wal_keep_size: "4GB".into(),
            wal_keep_size: "512MB".into(),
            initdb_args: Vec::new(),
            cidrs: vec!["0.0.0.0/0".into(), "::/0".into()],
            allow_clients: true,
        }
    }
}

/// Characters safe inside the quoted values this plugin writes.
fn plain(what: &str, v: &str) -> R<()> {
    let ok = !v.is_empty()
        && v.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._:/-".contains(&b));
    if ok {
        Ok(())
    } else {
        Err(Fail::new(format!(
            "{what} {v:?}: letters, digits and ._:/- only"
        )))
    }
}

fn identifier(what: &str, v: &str) -> R<()> {
    let ok = v.len() < 64
        && v.bytes()
            .next()
            .is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
        && v.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    if ok {
        Ok(())
    } else {
        Err(Fail::new(format!(
            "{what} {v:?}: a lower-case SQL name (letters, digits, _)"
        )))
    }
}

/// A member's replication slot on the primary.
pub fn slot(member: &str) -> String {
    let s: String = member
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() {
                c.to_ascii_lowercase()
            } else {
                '_'
            }
        })
        .collect();
    let mut s = format!("legion_{s}");
    s.truncate(63);
    s
}

/// A SQL string literal.
fn literal(s: &str) -> String {
    format!("'{}'", s.replace('\'', "''"))
}

/// `synchronous_standby_names` for the topology: a quorum of the members
/// named.
pub fn standby_names(t: &spi::Topology) -> String {
    match &t.synchronous {
        Some(s) if s.count > 0 && !s.members.is_empty() => {
            let names: Vec<String> = s
                .members
                .iter()
                .map(|m| format!("\"{}\"", m.replace('"', "")))
                .collect();
            format!("ANY {} ({})", s.count, names.join(", "))
        }
        _ => String::new(),
    }
}

/// What `pg_controldata` says of a data directory.
#[derive(Debug, PartialEq, Eq)]
pub struct Control {
    pub system: String,
    pub timeline: u64,
    pub state: String,
    /// How far its log goes, as far as the control file knows: its latest
    /// checkpoint, or, a standby's, where its recovery must at least end.
    /// What lies past it in `pg_wal` is not counted.
    pub position: Option<Position>,
    /// Where startup WAL replay begins (`Latest checkpoint's REDO location`).
    pub redo: Option<Position>,
    /// Where standby startup recovery must reach before accepting connections.
    pub min_recovery: Option<Position>,
    /// WAL segment size in bytes (`Bytes per WAL segment`, default 16 MiB).
    pub wal_segment_size: u64,
    /// The settings a standby must match or exceed, as the server last
    /// ran with them (`-c NAME=VALUE`).
    pub settings: Vec<(String, String)>,
}

/// `pg_controldata`'s names for the settings it records, and the
/// server's.
const RECORDED: [(&str, &str); 6] = [
    ("max_connections setting", "max_connections"),
    ("max_worker_processes setting", "max_worker_processes"),
    ("max_wal_senders setting", "max_wal_senders"),
    ("max_prepared_xacts setting", "max_prepared_transactions"),
    ("max_locks_per_xact setting", "max_locks_per_transaction"),
    ("track_commit_timestamp setting", "track_commit_timestamp"),
];

pub fn parse_controldata(text: &str) -> R<Control> {
    let get = |key: &str| {
        text.lines()
            .find_map(|l| l.strip_prefix(key))
            .map(|v| v.trim_start_matches(':').trim().to_owned())
    };
    let system = get("Database system identifier")
        .ok_or_else(|| Fail::new("pg_controldata: no system identifier"))?;
    let timeline = get("Latest checkpoint's TimeLineID")
        .and_then(|t| t.parse().ok())
        .ok_or_else(|| Fail::new("pg_controldata: no timeline"))?;
    let state = get("Database cluster state").unwrap_or_default();
    let at = |key: &str, tli: Option<u64>| -> Option<Position> {
        let offset = lsn(&get(key)?)?;
        let term = tli?;
        (term > 0 && offset > 0).then_some(Position { term, offset })
    };
    let redo = at("Latest checkpoint's REDO location", Some(timeline));
    let min_recovery = at(
        "Minimum recovery ending location",
        get("Min recovery ending loc's timeline").and_then(|t| t.parse().ok()),
    );
    let position = at("Latest checkpoint location", Some(timeline)).max(min_recovery);
    let wal_segment_size = get("Bytes per WAL segment")
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|&n| n > 0 && n.is_power_of_two())
        .unwrap_or(16 * 1024 * 1024);
    let settings = RECORDED
        .iter()
        .filter_map(|(key, name)| Some(((*name).to_owned(), get(key)?)))
        .filter(|(_, v)| !v.is_empty() && v.bytes().all(|b| b.is_ascii_alphanumeric()))
        .collect();
    Ok(Control {
        system,
        timeline,
        state,
        position,
        redo,
        min_recovery,
        wal_segment_size,
        settings,
    })
}

/// Files under `dir` that the user `owner` may not write: another's, and
/// not writable by group or others (the plugin runs as the database's
/// user, who owns the data directory). Links are not followed. The first
/// few, relative to `dir`.
pub fn foreign_files(dir: &Path, owner: u32) -> Vec<String> {
    let mut found = Vec::new();
    let mut todo = vec![dir.to_path_buf()];
    while let Some(d) = todo.pop() {
        let Ok(entries) = std::fs::read_dir(&d) else {
            continue;
        };
        for e in entries.flatten() {
            let Ok(m) = e.path().symlink_metadata() else {
                continue;
            };
            if m.file_type().is_symlink() {
                continue;
            }
            if m.uid() != owner && m.mode() & 0o022 == 0 {
                let path = e.path();
                found.push(
                    path.strip_prefix(dir)
                        .unwrap_or(&path)
                        .display()
                        .to_string(),
                );
                if found.len() >= 5 {
                    return found;
                }
            }
            if m.is_dir() {
                todo.push(e.path());
            }
        }
    }
    found.sort();
    found
}

/// A log position as PostgreSQL writes it (`1/2338A0F8`), in bytes.
fn lsn(v: &str) -> Option<u64> {
    let (hi, lo) = v.trim().split_once('/')?;
    Some((u64::from_str_radix(hi, 16).ok()? << 32) | u64::from_str_radix(lo, 16).ok()?)
}

/// Whether a `psql` failure means PostgreSQL is running and replaying WAL
/// before it can accept SQL connections.
pub fn is_starting_up(message: &str) -> bool {
    message.contains("Consistent recovery state has not been yet reached")
        || message.contains("the database system is starting up")
        || message.contains("the database system is not yet accepting connections")
}

/// Parses the WAL segment currently being replayed from `ps -ax -o args=`
/// output (e.g. `postgres: startup recovering 000000030000005A000000A5`).
pub fn parse_recovering_wal(ps_output: &str, wal_segment_size: u64) -> Option<Position> {
    if wal_segment_size == 0 || !wal_segment_size.is_power_of_two() {
        return None;
    }
    for line in ps_output.lines() {
        let Some(idx) = line.find("startup recovering ") else {
            continue;
        };
        let rest = &line[idx + "startup recovering ".len()..];
        let token = rest.split_whitespace().next()?;
        if token.len() != 24 || !token.bytes().all(|b| b.is_ascii_hexdigit()) {
            continue;
        }
        let term = u64::from_str_radix(&token[0..8], 16).ok()?;
        let log_id = u64::from_str_radix(&token[8..16], 16).ok()?;
        let seg_no = u64::from_str_radix(&token[16..24], 16).ok()?;
        let offset = (log_id << 32).checked_add(seg_no.checked_mul(wal_segment_size)?)?;
        if term > 0 {
            return Some(Position { term, offset });
        }
    }
    None
}

/// Startup WAL recovery percentage (0..=99) from `redo` to `target` at `cur`.
pub fn recovery_percent(
    redo: Option<Position>,
    cur: Option<Position>,
    target: Option<Position>,
) -> Option<u8> {
    let (redo, cur, target) = (redo?, cur?, target?);
    if redo.term != target.term || cur.term != target.term || target.offset <= redo.offset {
        return None;
    }
    let done = cur.offset.saturating_sub(redo.offset);
    let total = target.offset - redo.offset;
    Some(((done as u128 * 100) / (total as u128)).min(99) as u8)
}

/// The data of a server that ran as a primary: its history may have gone
/// past where another member took over.
fn ran_as_primary(state: &str) -> bool {
    state == "in production" || state == "shut down"
}

/// The status query: one line, fields separated by `|`.
const STATUS_SQL: &str = "SELECT pg_is_in_recovery(), \
 CASE WHEN pg_is_in_recovery() \
  THEN COALESCE((SELECT received_tli FROM pg_stat_wal_receiver), (SELECT timeline_id FROM pg_control_checkpoint())) \
  ELSE ('x' || substr(pg_walfile_name(pg_current_wal_lsn()), 1, 8))::bit(32)::int END, \
 pg_wal_lsn_diff(CASE WHEN pg_is_in_recovery() \
  THEN COALESCE(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn()) ELSE pg_current_wal_lsn() END, '0/0'), \
 COALESCE((SELECT status = 'streaming' FROM pg_stat_wal_receiver), false), \
 COALESCE((SELECT sender_host FROM pg_stat_wal_receiver), ''), \
 CASE WHEN pg_is_in_recovery() THEN pg_wal_lsn_diff(pg_last_wal_receive_lsn(), pg_last_wal_replay_lsn()) END, \
 CASE WHEN pg_is_in_recovery() THEN EXTRACT(EPOCH FROM now() - pg_last_xact_replay_timestamp()) END, \
 COALESCE((SELECT string_agg(application_name || ':' || sync_state || ':' || state, ',') FROM pg_stat_replication), '')";

/// An integer column that PostgreSQL may print as a numeric (`123` or
/// `123.000`).
fn whole(v: &str) -> Option<u64> {
    v.split('.').next()?.parse().ok()
}

/// Reads the status query's line.
pub fn parse_status(line: &str, members: &[Member]) -> R<Status> {
    let f: Vec<&str> = line.trim().split('|').collect();
    if f.len() != 8 {
        return Err(Fail::new(format!("unexpected status line {line:?}")));
    }
    let recovery = f[0] == "t";
    let position = match (f[1].parse::<u64>(), whole(f[2])) {
        (Ok(term), Some(offset)) => Some(Position { term, offset }),
        _ => None,
    };
    let upstream = (!f[4].is_empty()).then(|| {
        members
            .iter()
            .find(|m| m.address == f[4] || m.dns == f[4])
            .map_or_else(|| f[4].to_owned(), |m| m.member.clone())
    });
    let lag = recovery.then(|| Lag {
        bytes: whole(f[5]),
        seconds: f[6].parse().ok(),
    });
    let mut detail = serde_json::Map::new();
    if !f[7].is_empty() {
        let replicas: Vec<Value> = f[7]
            .split(',')
            .filter_map(|r| {
                let mut p = r.splitn(3, ':');
                Some(json!({ "name": p.next()?, "sync": p.next()?, "state": p.next()? }))
            })
            .collect();
        detail.insert("replicas".into(), Value::Array(replicas));
    }
    Ok(Status {
        role: if recovery {
            Role::Replica
        } else {
            Role::Primary
        },
        healthy: true,
        position,
        upstream,
        streaming: f[3] == "t",
        synchronous: false,
        lag,
        detail,
        spool: None,
    })
}

/// The settings file for a role: what replication needs, and for a
/// replica where its primary is.
/// `archive`: the plugin's own path, which `archive_command` runs as
/// `<plugin> archive-wal %p %f <spool>`. Every member archives
/// (`always`): a replica promoted then has what the old primary wrote
/// before, and the target takes each file once, by name.
pub fn conf(
    o: &Options,
    data: &Path,
    me: &Member,
    primary: Option<&Member>,
    archive: Option<&str>,
    restore: Option<&spi::Restore>,
) -> String {
    let mut c = format!(
        "# Written by Legion's replication plugin at each prepare and configure.\n\
         listen_addresses = '*'\n\
         port = {port}\n\
         wal_level = replica\n\
         hot_standby = on\n\
         wal_log_hints = on\n\
         max_wal_senders = 16\n\
         max_replication_slots = 16\n\
         max_slot_wal_keep_size = '{keep}'\n\
         wal_keep_size = '{wal}'\n",
        port = o.port,
        keep = o.max_slot_wal_keep_size,
        wal = o.wal_keep_size,
    );
    match archive {
        Some(exe) => c.push_str(&format!(
            "archive_mode = always\n\
             archive_command = '\"{exe}\" archive-wal \"%p\" \"%f\" \"{spool}\"'\n\
             archive_timeout = 60\n",
            spool = spool_of(data),
        )),
        None => c.push_str("archive_mode = off\n"),
    }
    // Replaying a restored backup's log: from the files Legion fetched,
    // else the member's own spool (what it archived before the backup
    // and Legion had yet to ship), up to the time asked, then promoted on
    // a timeline of its own.
    if let Some(r) = restore {
        c.push_str(&format!(
            "restore_command = 'cp \"{log}/%f\" \"%p\" 2>/dev/null || cp \"{spool}/%f\" \"%p\"'\n\
             recovery_target_timeline = 'latest'\n\
             recovery_target_action = 'promote'\n",
            log = r.log,
            spool = spool_of(data),
        ));
        if let Some(to) = &r.to {
            c.push_str(&format!("recovery_target_time = '{}'\n", pg_time(to)));
        }
    }
    if let Some(p) = primary {
        let host = if p.address.is_empty() {
            &p.dns
        } else {
            &p.address
        };
        c.push_str(&format!(
            "primary_conninfo = 'host={host} port={port} user={user} passfile={pass} application_name={name} connect_timeout=5'\n\
             primary_slot_name = '{slot}'\n\
             recovery_target_timeline = 'latest'\n",
            port = o.port,
            user = o.replication_user,
            pass = data.join(PASSFILE).display(),
            name = me.member,
            slot = slot(&me.member),
        ));
    }
    c
}

/// An RFC 3339 time in UTC (`2026-11-25T10:00:00Z`) as
/// `recovery_target_time` takes it, which refuses time zone abbreviations,
/// `Z` among them: `2026-11-25 10:00:00+00`.
pub fn pg_time(t: &str) -> String {
    match t.strip_suffix('Z') {
        Some(utc) => format!("{}+00", utc.replacen('T', " ", 1)),
        None => t.replacen('T', " ", 1),
    }
}

/// `pg_hba.conf` with this plugin's lines (between its markers) as they
/// should be.
pub fn hba(current: &str, o: &Options) -> String {
    let mut kept = String::new();
    let mut inside = false;
    for line in current.lines() {
        if line == HBA_BEGIN {
            inside = true;
        } else if line == HBA_END {
            inside = false;
        } else if !inside {
            kept.push_str(line);
            kept.push('\n');
        }
    }
    kept.push_str(HBA_BEGIN);
    kept.push('\n');
    for cidr in &o.cidrs {
        kept.push_str(&format!(
            "host replication {u} {cidr} scram-sha-256\nhost postgres {u} {cidr} scram-sha-256\n",
            u = o.replication_user
        ));
        if o.allow_clients {
            kept.push_str(&format!("host all all {cidr} scram-sha-256\n"));
        }
    }
    kept.push_str(HBA_END);
    kept.push('\n');
    kept
}

/// libpq's password file line for any server, as the replication user.
pub fn passfile(user: &str, password: &str) -> String {
    let esc = |s: &str| s.replace('\\', "\\\\").replace(':', "\\:");
    format!("*:*:*:{}:{}\n", esc(user), esc(password))
}

/// What the primary's single-user session runs: the replication role,
/// with what `pg_rewind` reads through it.
pub fn role_sql(user: &str, password: &str) -> String {
    let u = user;
    format!(
        "DO $legion$ BEGIN IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = {lit}) THEN CREATE ROLE {u}; END IF; END $legion$;\n\n\
         ALTER ROLE {u} WITH REPLICATION LOGIN PASSWORD {pw};\n\n\
         GRANT EXECUTE ON FUNCTION pg_catalog.pg_ls_dir(text, boolean, boolean) TO {u};\n\n\
         GRANT EXECUTE ON FUNCTION pg_catalog.pg_stat_file(text, boolean) TO {u};\n\n\
         GRANT EXECUTE ON FUNCTION pg_catalog.pg_read_binary_file(text) TO {u};\n\n\
         GRANT EXECUTE ON FUNCTION pg_catalog.pg_read_binary_file(text, bigint, bigint, boolean) TO {u};\n\n",
        lit = literal(user),
        pw = literal(password),
    )
}

/// Whether a connection failure is one to wait out.
fn unreachable(text: &str) -> bool {
    [
        "could not connect",
        "Connection refused",
        "timeout expired",
        "the database system is starting up",
        "the database system is shutting down",
        "No route to host",
    ]
    .iter()
    .any(|s| text.contains(s))
}

fn tail(text: &str) -> String {
    let lines: Vec<&str> = text.trim().lines().collect();
    lines[lines.len().saturating_sub(3)..].join(" / ")
}

/// One call.
struct Pg<'h, H: Host> {
    h: &'h mut H,
    req: Request,
    o: Options,
    data: PathBuf,
}

/// Runs `operation` on `input`, the request, returning the response.
pub fn handle(operation: &str, input: &str, h: &mut impl Host) -> R<String> {
    if operation == "describe" {
        return Ok(serde_json::to_string(&describe()).expect("serialises"));
    }
    let req: Request =
        serde_json::from_str(input).map_err(|e| Fail::new(format!("the request: {e}")))?;
    let o: Options = serde_json::from_value(Value::Object(req.options.clone()))
        .map_err(|e| Fail::new(format!("replication.options: {e}")))?;
    identifier("replicationUser", &o.replication_user)?;
    identifier("superuser", &o.superuser)?;
    plain("maxSlotWalKeepSize", &o.max_slot_wal_keep_size)?;
    plain("walKeepSize", &o.wal_keep_size)?;
    for c in &o.cidrs {
        plain("cidrs", c)?;
    }
    let data = PathBuf::from(
        o.pgdata
            .clone()
            .or_else(|| h.env("PGDATA"))
            .unwrap_or_else(|| "/var/db/postgres/data".into()),
    );
    plain("pgdata", &data.display().to_string())?;
    let mut pg = Pg { h, req, o, data };
    let v = match operation {
        "prepare" => pg.prepare()?,
        "status" => serde_json::to_value(pg.status()?).expect("serialises"),
        "promote" => pg.promote()?,
        "configure" => pg.configure()?,
        "probe" => pg.probe()?,
        other => return Err(Fail::new(format!("no operation {other:?}"))),
    };
    Ok(v.to_string())
}

/// The spool of the data directory `data`, as the container sees it.
fn spool_of(data: &Path) -> String {
    spool_dir(data).display().to_string()
}

/// The spool of the data directory `data`. In it: the plugin runs as the
/// database's user, who may write nothing beside it (the Volume's top is
/// root's), so whatever replaces the data directory waits until Legion
/// has shipped the spool ([`Pg::keep_unshipped`]).
fn spool_dir(data: &Path) -> PathBuf {
    // Formatted, not joined: the container's paths take `/` wherever the
    // plugin is built.
    PathBuf::from(format!("{}/{SPOOL}", data.display()))
}

/// Archives into `spool` what PostgreSQL finished in `data` but had not
/// archived yet (`pg_wal/archive_status/*.ready`), as its archiver would
/// have: a primary stopped at once (fenced, killed) leaves some, which a
/// rewind or a new copy would otherwise remove. How many.
pub fn archive_ready(data: &Path, spool: &Path) -> Result<usize, String> {
    let status = data.join("pg_wal/archive_status");
    let Ok(entries) = std::fs::read_dir(&status) else {
        return Ok(0);
    };
    let mut n = 0;
    for e in entries.flatten() {
        let file = e.file_name().to_string_lossy().into_owned();
        let Some(name) = file.strip_suffix(".ready") else {
            continue;
        };
        archive_wal(&data.join("pg_wal").join(name), name, spool)?;
        std::fs::rename(e.path(), status.join(format!("{name}.done")))
            .map_err(|err| format!("{}: {err}", e.path().display()))?;
        n += 1;
    }
    Ok(n)
}

/// The files `spool` holds, being written aside left out.
fn spooled(spool: &Path) -> usize {
    std::fs::read_dir(spool).map_or(0, |d| {
        d.flatten()
            .filter(|e| !e.file_name().to_string_lossy().ends_with(".part"))
            .count()
    })
}

/// This plugin's path, as the agent ran it (in the container, where
/// `archive_command` runs it too).
fn own_path() -> String {
    std::env::args().next().unwrap_or_default()
}

/// `archive_command`: `<plugin> archive-wal <path> <name> <spool>` keeps
/// the finished WAL file `path` (relative to the data directory, where
/// PostgreSQL runs it) as `<spool>/<name>`, whole and on disk before it
/// says so: written aside, synced, renamed, the directory synced. Kept
/// already (a retry after a crash), it succeeds. A spool of
/// [`SPOOL_MAX`] files fails it: PostgreSQL keeps the WAL and tries again.
pub fn archive_wal(path: &Path, name: &str, spool: &Path) -> Result<(), String> {
    if name.is_empty() || name.contains('/') || name.starts_with('.') {
        return Err(format!("archive-wal: {name:?} is no WAL file's name"));
    }
    let size = std::fs::metadata(path)
        .map_err(|e| format!("{}: {e}", path.display()))?
        .len();
    let kept = spool.join(name);
    if std::fs::metadata(&kept).is_ok_and(|m| m.len() == size) {
        return Ok(());
    }
    let held = std::fs::read_dir(spool)
        .map_err(|e| format!("{}: {e}", spool.display()))?
        .count();
    if held >= SPOOL_MAX {
        return Err(format!(
            "{} holds {held} files Legion has not shipped yet: see the Service's status.archive",
            spool.display()
        ));
    }
    let aside = spool.join(format!("{name}.part"));
    let copied = (|| {
        std::fs::copy(path, &aside)?;
        std::fs::OpenOptions::new()
            .write(true)
            .open(&aside)?
            .sync_all()?;
        std::fs::rename(&aside, &kept)?;
        #[cfg(unix)]
        std::fs::File::open(spool)?.sync_all()?;
        Ok::<(), std::io::Error>(())
    })();
    copied.map_err(|e| {
        let _ = std::fs::remove_file(&aside);
        format!("archive-wal {name}: {e}")
    })
}

pub fn describe() -> Describe {
    Describe {
        spi_versions: vec![spi::VERSION.into()],
        database: "postgresql".into(),
        capabilities: Capabilities {
            synchronous: true,
            readable_replicas: true,
            rewind: true,
            seed_from_snapshot: true,
            probe: true,
            archive: true,
            restore: true,
        },
    }
}

impl<H: Host> Pg<'_, H> {
    fn run(
        &mut self,
        program: &str,
        args: &[String],
        env: &[(&str, String)],
        stdin: Option<&str>,
    ) -> R<Output> {
        self.h.run(program, args, env, stdin, self.req.deadline)
    }

    fn run_shown(&mut self, program: &str, args: &[String], env: &[(&str, String)]) -> R<Output> {
        self.h.run_shown(program, args, env, self.req.deadline)
    }

    fn is_me(&self, m: Option<&Member>) -> bool {
        m.is_some_and(|m| m.member == self.req.me.member)
    }

    fn password(&self) -> R<String> {
        let f = self.o.replication_password_file.as_deref().ok_or_else(|| {
            Fail::new("replication.options.replicationPasswordFile: set it to a Secret mounted in the pod")
        })?;
        let p = std::fs::read_to_string(f).map_err(|e| Fail::new(format!("{f}: {e}")))?;
        let p = p.trim_end_matches(['\r', '\n']).to_owned();
        if p.is_empty() {
            return Err(Fail::new(format!("{f} is empty")));
        }
        Ok(p)
    }

    fn write(&self, name: &str, text: &str, private: bool) -> R<()> {
        let path = self.data.join(name);
        let aside = self.data.join(format!(".{name}.new"));
        std::fs::write(&aside, text).map_err(|e| Fail::new(format!("{}: {e}", aside.display())))?;
        #[cfg(unix)]
        if private {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&aside, std::fs::Permissions::from_mode(0o600));
        }
        #[cfg(not(unix))]
        let _ = private;
        std::fs::rename(&aside, &path).map_err(|e| Fail::new(format!("{}: {e}", path.display())))
    }

    /// Removes what the data directory holds, keeping the directory (its
    /// owner and mode are the image's).
    fn empty(&self) -> R<()> {
        let entries = std::fs::read_dir(&self.data)
            .map_err(|e| Fail::new(format!("{}: {e}", self.data.display())))?;
        for e in entries.flatten() {
            let path = e.path();
            let gone = if e.file_type().is_ok_and(|t| t.is_dir()) {
                std::fs::remove_dir_all(&path)
            } else {
                std::fs::remove_file(&path)
            };
            gone.map_err(|e| Fail::new(format!("{}: {e}", path.display())))?;
        }
        Ok(())
    }

    /// Before the data directory is replaced (rewound, or emptied for a
    /// new copy), which would take the spool in it: what PostgreSQL
    /// finished but had not archived goes to the spool (a primary stopped
    /// at once leaves some), and the spool must have been shipped, so that
    /// the archive has no gap a restore would stop at (seen 2026-11-25: an
    /// old primary rewound to rejoin lost a segment it had archived but
    /// Legion had not shipped, and a restore across it stopped short).
    /// Waiting holds up only this replica: Legion counts only replicas
    /// streaming as synchronous, so the primary goes on taking writes.
    fn keep_unshipped(&mut self) -> R<()> {
        if !self.req.archive {
            return Ok(());
        }
        let spool = spool_dir(&self.data);
        std::fs::create_dir_all(&spool)
            .map_err(|e| Fail::new(format!("{}: {e}", spool.display())))?;
        archive_ready(&self.data, &spool).map_err(|e| Fail::code(spi::RETRY, e))?;
        let held = spooled(&spool);
        if held > 0 {
            return Err(Fail::code(
                spi::RETRY,
                format!(
                    "{held} archived WAL files in {} not shipped yet: they would go with the data directory",
                    spool.display()
                ),
            ));
        }
        Ok(())
    }

    fn has_database(&self) -> bool {
        self.data.join("PG_VERSION").exists()
    }

    /// The restore this data directory was last set up for.
    fn restored_as(&self) -> Option<String> {
        std::fs::read_to_string(self.data.join(RESTORE_ID))
            .ok()
            .map(|s| s.trim().to_owned())
    }

    /// Replaying a restored log: set up for a restore, and PostgreSQL has
    /// not finished it (it removes `recovery.signal` once promoted).
    fn replaying(&self) -> bool {
        self.data.join("recovery.signal").exists()
            && !self.data.join("standby.signal").exists()
            && self.restored_as().is_some()
    }

    /// `prepare` told to restore: the data directory set up to replay the
    /// log, once per restore; told again (a restart while it replays, or
    /// after), it carries on as it is.
    fn set_up_restore(&mut self, r: &spi::Restore) -> R<bool> {
        plain("restore.log", &r.log)?;
        if let Some(to) = &r.to {
            plain("restore.to", to)?;
        }
        if self.restored_as().as_deref() == Some(r.id.as_str()) {
            return Ok(false);
        }
        if !self.has_database() {
            return Err(Fail::new(format!(
                "restore: {} holds no database: the backup restored is not of this data directory",
                self.data.display()
            )));
        }
        // The backup was taken as the server ran: its lock file, and a
        // replica's signal, are the old member's.
        let _ = std::fs::remove_file(self.data.join("postmaster.pid"));
        let _ = std::fs::remove_file(self.data.join("standby.signal"));
        self.write("recovery.signal", "", false)?;
        self.write(RESTORE_ID, &format!("{}\n", r.id), false)?;
        Ok(true)
    }

    /// The configuration for this member's role: the settings file, the
    /// include, the access lines and, for a replica, its password file.
    fn configure_files(&mut self, primary: Option<&Member>) -> R<()> {
        let exe = self.req.archive.then(own_path);
        if exe.is_some() {
            let spool = spool_dir(&self.data);
            std::fs::create_dir_all(&spool)
                .map_err(|e| Fail::new(format!("{}: {e}", spool.display())))?;
        }
        let restore = self.replaying().then(|| self.req.restore.clone()).flatten();
        let text = conf(
            &self.o,
            &self.data,
            &self.req.me,
            primary,
            exe.as_deref(),
            restore.as_ref(),
        );
        self.write(CONF, &text, false)?;
        let main = self.data.join("postgresql.conf");
        let current = std::fs::read_to_string(&main).unwrap_or_default();
        if !current.lines().any(|l| l.trim() == INCLUDE) {
            let mut c = current;
            if !c.is_empty() && !c.ends_with('\n') {
                c.push('\n');
            }
            c.push_str(INCLUDE);
            c.push('\n');
            self.write("postgresql.conf", &c, false)?;
        }
        let file = self.data.join("pg_hba.conf");
        let current = std::fs::read_to_string(&file).unwrap_or_default();
        let wanted = hba(&current, &self.o);
        if wanted != current {
            self.write("pg_hba.conf", &wanted, false)?;
        }
        if primary.is_some() {
            let pw = self.password()?;
            self.write(PASSFILE, &passfile(&self.o.replication_user, &pw), true)?;
        }
        Ok(())
    }

    fn prepare(&mut self) -> R<Value> {
        let prepared = match self.req.role {
            Some(Role::Primary) => self.prepare_primary(),
            Some(Role::Replica) => self.prepare_replica(),
            _ => Err(Fail::new("prepare needs a role")),
        };
        // Waiting, it says how far its data goes: a failover chooses among
        // the members that say so, and without it one under way while
        // every member waits for a primary to be named never ended (seen
        // 2026-12-03: both members of a database restarted during one).
        prepared.map_err(|mut f| {
            if f.code == spi::RETRY && self.data.join("global/pg_control").exists() {
                f.position = self.controldata().ok().and_then(|c| c.position);
            }
            f
        })
    }

    fn prepare_primary(&mut self) -> R<Value> {
        let mut action = "none";
        if let Some(r) = self.req.restore.clone()
            && self.set_up_restore(&r)?
        {
            action = "restoring";
        }
        if !self.has_database() {
            let empty = std::fs::read_dir(&self.data).map_or(true, |mut d| d.next().is_none());
            if !empty {
                return Err(Fail::code(
                    spi::DIVERGED,
                    format!("{} holds files but no database", self.data.display()),
                ));
            }
            let mut args = vec![
                "-D".to_owned(),
                self.data.display().to_string(),
                "-U".into(),
                self.o.superuser.clone(),
                "-E".into(),
                "UTF8".into(),
                "--no-locale".into(),
                "--data-checksums".into(),
                "--auth-local=trust".into(),
                "--auth-host=scram-sha-256".into(),
            ];
            if let Some(f) = &self.o.superuser_password_file {
                args.push(format!("--pwfile={f}"));
            }
            args.extend(self.o.initdb_args.iter().cloned());
            let out = self.run("initdb", &args, &[], None)?;
            if !out.ok {
                return Err(Fail::new(format!("initdb: {}", tail(&out.stderr))));
            }
            action = "initialized";
            // The role, before anything can connect: in single-user mode,
            // on the new database only. On data that ran, single-user mode
            // starts with the defaults, not the container's settings, and
            // logs them (max_connections and the like) into the WAL,
            // where replicas set lower then refuse to replay it. A
            // database that ran has its role made at its next configure.
            let pw = self.password()?;
            let args = vec![
                "--single".to_owned(),
                "-j".into(),
                "-D".into(),
                self.data.display().to_string(),
                "postgres".into(),
            ];
            let out = self.run(
                "postgres",
                &args,
                &[],
                Some(&role_sql(&self.o.replication_user, &pw)),
            )?;
            let said = format!("{}\n{}", out.stdout, out.stderr);
            if !out.ok || said.contains("ERROR:") || said.contains("FATAL:") {
                return Err(Fail::new(format!(
                    "making the replication role: {}",
                    tail(&said)
                )));
            }
        }
        // Named primary with a standby's data (a replica named while it
        // waited to start, a promotion cut short): it starts as a standby,
        // with no primary to follow, and is promoted once it runs (the
        // agent's `promote`), on a timeline of its own. Started without
        // the signal, it would go on on its old primary's timeline, which
        // that primary may have written further on, so it could never
        // follow again. A restore sets up its own recovery.
        if action == "restoring" {
            let _ = std::fs::remove_file(self.data.join("standby.signal"));
        }
        if self.replaying() && action == "none" {
            action = "replaying";
        }
        self.configure_files(None)?;
        Ok(json!({ "action": action }))
    }

    /// `IDENTIFY_SYSTEM` on the primary: its system identifier and
    /// timeline.
    fn identify(&mut self, p: &Member, pw: &str) -> R<(String, u64)> {
        let host = if p.address.is_empty() {
            &p.dns
        } else {
            &p.address
        };
        let args = vec![
            "-X".to_owned(),
            "-A".into(),
            "-t".into(),
            "-F".into(),
            "|".into(),
            format!(
                "host={host} port={} user={} dbname=postgres replication=database connect_timeout=5",
                self.o.port, self.o.replication_user
            ),
            "-c".into(),
            "IDENTIFY_SYSTEM".into(),
        ];
        let out = self.run("psql", &args, &[("PGPASSWORD", pw.to_owned())], None)?;
        if !out.ok {
            let code = if unreachable(&out.stderr) {
                spi::RETRY
            } else {
                "failed"
            };
            return Err(Fail::code(
                code,
                format!("the primary {}: {}", p.member, tail(&out.stderr)),
            ));
        }
        let f: Vec<&str> = out.stdout.trim().split('|').collect();
        match (f.first(), f.get(1).and_then(|t| t.parse().ok())) {
            (Some(s), Some(t)) if !s.is_empty() => Ok((s.to_string(), t)),
            _ => Err(Fail::new(format!(
                "IDENTIFY_SYSTEM said {:?}",
                out.stdout.trim()
            ))),
        }
    }

    fn controldata(&mut self) -> R<Control> {
        let out = self.run(
            "pg_controldata",
            &["-D".into(), self.data.display().to_string()],
            &[("LC_ALL", "C".into())],
            None,
        )?;
        if !out.ok {
            return Err(Fail::new(format!("pg_controldata: {}", tail(&out.stderr))));
        }
        parse_controldata(&out.stdout)
    }

    fn prepare_replica(&mut self) -> R<Value> {
        let Some(p) = self.req.topology.primary.clone() else {
            return Err(Fail::code(spi::RETRY, "no primary named yet"));
        };
        if self.is_me(Some(&p)) {
            return Err(Fail::new("this member is the named primary, not a replica"));
        }
        let pw = self.password()?;
        let host = if p.address.is_empty() {
            p.dns.clone()
        } else {
            p.address.clone()
        };
        let env = [("PGPASSWORD", pw.clone())];
        if self.req.reclone {
            self.keep_unshipped()?;
            self.empty()?;
        }
        let action;
        if !self.has_database() {
            let empty = std::fs::read_dir(&self.data).map_or(true, |mut d| d.next().is_none());
            if !empty {
                return Err(Fail::code(
                    spi::DIVERGED,
                    format!("{} holds files but no database", self.data.display()),
                ));
            }
            self.identify(&p, &pw)?;
            let args = vec![
                "-D".to_owned(),
                self.data.display().to_string(),
                "-h".into(),
                host,
                "-p".into(),
                self.o.port.to_string(),
                "-U".into(),
                self.o.replication_user.clone(),
                "-X".into(),
                "stream".into(),
                "-c".into(),
                "fast".into(),
                "-w".into(),
                // How far the copy has come, passed on.
                "--progress".into(),
            ];
            let out = self.run_shown("pg_basebackup", &args, &env)?;
            if !out.ok {
                let code = if unreachable(&out.stderr) {
                    spi::RETRY
                } else {
                    "failed"
                };
                return Err(Fail::code(
                    code,
                    format!("pg_basebackup: {}", tail(&out.stderr)),
                ));
            }
            action = "cloned";
        } else {
            // PostgreSQL is stopped during `prepare`: remove any stale
            // postmaster.pid (e.g. from a hot ZFS snapshot or prior crash).
            let _ = std::fs::remove_file(self.data.join("postmaster.pid"));
            if self.req.seeded {
                // Clean donor-only runtime state copied by a hot ZFS snapshot:
                // recovery.signal, donor replication slots for other replicas,
                // and donor WAL archive spool files.
                let _ = std::fs::remove_file(self.data.join("recovery.signal"));
                if let Ok(entries) = std::fs::read_dir(self.data.join("pg_replslot")) {
                    for e in entries.flatten() {
                        let path = e.path();
                        if e.file_type().is_ok_and(|t| t.is_dir()) {
                            let _ = std::fs::remove_dir_all(&path);
                        } else {
                            let _ = std::fs::remove_file(&path);
                        }
                    }
                }
                if let Ok(entries) = std::fs::read_dir(self.data.join(SPOOL)) {
                    for e in entries.flatten() {
                        let path = e.path();
                        if e.file_type().is_ok_and(|t| t.is_dir()) {
                            let _ = std::fs::remove_dir_all(&path);
                        } else {
                            let _ = std::fs::remove_file(&path);
                        }
                    }
                }
            }
            // A copy cut short (its process killed, its node down) leaves
            // files but no control file: what is there is no database to
            // rewind, but one to copy again, as `reclone` allows (found by
            // an audit: it failed plainly, for good).
            if !self.data.join("global/pg_control").exists() {
                return Err(Fail::code(
                    spi::DIVERGED,
                    format!(
                        "{} holds a database cut short (no global/pg_control): its copy did not finish",
                        self.data.display()
                    ),
                ));
            }
            let local = self.controldata()?;
            let (system, timeline) = self.identify(&p, &pw)?;
            if local.system != system {
                return Err(Fail::code(
                    spi::DIVERGED,
                    format!(
                        "this data is of database {}, the primary's of {system}",
                        local.system
                    ),
                ));
            }
            // A copy of the primary's data on the primary's own timeline (a
            // seed, a member's Volume restored from a backup) taken as it
            // ran: crash recovery here would end with a checkpoint record of
            // its own, at the very place the primary, recovering the same
            // log, wrote another, and pg_rewind, on one timeline, finds
            // nothing to rewind, so the copy could never follow (seen
            // 2026-11-29, seeding replicas from ZFS: "record with incorrect
            // prev-link"). As a standby it replays the same log, then the
            // primary's. An old primary always has a timeline of its own:
            // the replica promoted over it started a new one.
            let copy_of_primary = local.timeline == timeline
                && (local.state == "in production"
                    || (self.req.seeded && local.state == "shut down"));
            if !copy_of_primary && (ran_as_primary(&local.state) || local.timeline != timeline) {
                // pg_rewind needs a target stopped cleanly, which a
                // standby's signal would refuse.
                let _ = std::fs::remove_file(self.data.join("standby.signal"));
                // pg_rewind would bring a crashed one to a clean stop with
                // the configuration files' settings, not the container's,
                // and log them into the WAL, where replicas set lower then
                // refuse to replay it: done here with the settings the
                // server last ran with, which logs nothing.
                if !local.state.starts_with("shut down") {
                    let mut args = vec!["--single".to_owned()];
                    for (name, value) in &local.settings {
                        args.push("-c".into());
                        args.push(format!("{name}={value}"));
                    }
                    args.extend([
                        "-D".to_owned(),
                        self.data.display().to_string(),
                        "template1".into(),
                    ]);
                    let out = self.run("postgres", &args, &[], Some(""))?;
                    if !out.ok {
                        return Err(Fail::new(format!(
                            "finishing crash recovery before pg_rewind: {}",
                            tail(&out.stderr)
                        )));
                    }
                }
                // pg_rewind writes every file the source has, so one this
                // user may not write stops it halfway, the data then fit
                // for nothing until copied anew (seen 2026-12-03: a marker
                // file an image's entrypoint made as root). Said first.
                let owner = std::fs::metadata(&self.data).map(|m| m.uid()).ok();
                let foreign = owner
                    .map(|o| foreign_files(&self.data, o))
                    .unwrap_or_default();
                if !foreign.is_empty() {
                    return Err(Fail::new(format!(
                        "pg_rewind must write every file of {}, and these are not its owner's (uid {}): {}; give them to it (chown)",
                        self.data.display(),
                        owner.unwrap_or_default(),
                        foreign.join(", ")
                    )));
                }
                // What it removes, from here on, is only what the source
                // has: nothing archived here but not shipped.
                self.keep_unshipped()?;
                let args = vec![
                    format!("--target-pgdata={}", self.data.display()),
                    format!(
                        "--source-server=host={host} port={} user={} dbname=postgres connect_timeout=5",
                        self.o.port, self.o.replication_user
                    ),
                    // How far the copy has come, passed on.
                    "--progress".into(),
                ];
                let out = self.run_shown("pg_rewind", &args, &env)?;
                let said = format!("{}\n{}", out.stdout, out.stderr);
                if !out.ok {
                    let code = if unreachable(&said) {
                        spi::RETRY
                    } else {
                        spi::DIVERGED
                    };
                    return Err(Fail::code(code, format!("pg_rewind: {}", tail(&said))));
                }
                action = if said.contains("no rewind required") {
                    "none"
                } else {
                    "rewound"
                };
            } else {
                action = if self.req.seeded { "seeded" } else { "none" };
            }
        }
        self.configure_files(Some(&p))?;
        self.write("standby.signal", "", false)?;
        Ok(json!({ "action": action }))
    }

    fn psql(&mut self, sql: &str) -> R<String> {
        let args = vec![
            "-X".to_owned(),
            "-A".into(),
            "-t".into(),
            "-q".into(),
            "-F".into(),
            "|".into(),
            "-v".into(),
            "ON_ERROR_STOP=1".into(),
            "-h".into(),
            self.o.socket_dir.clone(),
            "-p".into(),
            self.o.port.to_string(),
            "-U".into(),
            self.o.superuser.clone(),
            "-d".into(),
            "postgres".into(),
            "-c".into(),
            sql.into(),
        ];
        let out = self.run("psql", &args, &[], None)?;
        if !out.ok {
            let code = if unreachable(&out.stderr) {
                spi::RETRY
            } else {
                "failed"
            };
            return Err(Fail::code(code, format!("psql: {}", tail(&out.stderr))));
        }
        Ok(out.stdout.trim().to_owned())
    }

    /// The conformance check's marker: a row of `legion_probe` in the
    /// `postgres` database, written on the primary as any commit is (so
    /// synchronous replicas confirm it), looked for on any member.
    fn probe(&mut self) -> R<Value> {
        let Some(p) = self.req.probe.clone() else {
            return Err(Fail::new("probe: say what to write or read"));
        };
        let key = p.key();
        if key.is_empty()
            || key.len() > 64
            || !key
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_')
        {
            return Err(Fail::new(format!("probe: bad key {key:?}")));
        }
        let found = match &p {
            spi::Probe::Write(k) => {
                self.psql(&format!(
                    "CREATE TABLE IF NOT EXISTS legion_probe (key text PRIMARY KEY, \
                     at timestamptz NOT NULL DEFAULT now()); \
                     INSERT INTO legion_probe (key) VALUES ('{k}') ON CONFLICT DO NOTHING"
                ))?;
                true
            }
            spi::Probe::Read(k) => {
                self.psql("SELECT to_regclass('public.legion_probe') IS NOT NULL")? == "t"
                    && self.psql(&format!(
                        "SELECT count(*) FROM legion_probe WHERE key = '{k}'"
                    ))? != "0"
            }
        };
        Ok(json!({ "found": found }))
    }

    fn status(&mut self) -> R<Status> {
        let line = match self.psql(STATUS_SQL) {
            Ok(line) => line,
            Err(err) if is_starting_up(&err.message) => {
                return self.recovering_status();
            }
            Err(err) => return Err(err),
        };
        let mut s = parse_status(&line, &self.req.topology.members)?;
        // Replaying a restored log: the primary to be, not yet serving.
        if s.role == Role::Replica && self.replaying() {
            s.role = Role::Primary;
            s.healthy = false;
            s.lag = None;
            s.detail.insert("restoring".into(), json!(true));
        }
        if self.req.archive {
            s.spool = Some(spool_of(&self.data));
        }
        Ok(s)
    }

    /// Status while PostgreSQL is running startup WAL recovery before it
    /// reaches a consistent recovery state and accepts SQL connections.
    fn recovering_status(&mut self) -> R<Status> {
        let ctrl = self.controldata().ok();
        let cur = ctrl.as_ref().and_then(|c| {
            let from_ps = self
                .run(
                    "ps",
                    &["-ax".into(), "-o".into(), "args=".into()],
                    &[],
                    None,
                )
                .ok()
                .filter(|out| out.ok)
                .and_then(|out| parse_recovering_wal(&out.stdout, c.wal_segment_size));
            from_ps.or_else(|| parse_recovering_wal(&proc_cmdlines(), c.wal_segment_size))
        });
        let restoring = self.replaying();
        let role = if restoring {
            Role::Primary
        } else if self.data.join("standby.signal").exists() {
            Role::Replica
        } else {
            Role::Primary
        };
        let mut detail = serde_json::Map::new();
        detail.insert("recovering".into(), json!(true));
        if restoring {
            detail.insert("restoring".into(), json!(true));
        }
        if let Some(c) = &ctrl {
            if let Some(pct) = recovery_percent(c.redo, cur, c.min_recovery) {
                detail.insert("recoveryPercent".into(), json!(pct));
            }
            if let (Some(cur), Some(target)) = (cur, c.min_recovery)
                && cur.term == target.term
            {
                detail.insert(
                    "recoveryRemainingBytes".into(),
                    json!(target.offset.saturating_sub(cur.offset)),
                );
            }
        }
        Ok(Status {
            role,
            healthy: false,
            position: ctrl.and_then(|c| c.position),
            upstream: None,
            streaming: false,
            synchronous: false,
            lag: None,
            detail,
            spool: self.req.archive.then(|| spool_of(&self.data)),
        })
    }

    fn promote(&mut self) -> R<Value> {
        if !self.is_me(self.req.topology.primary.as_ref()) {
            return Err(Fail::new("promote: the topology names another primary"));
        }
        if self.replaying() {
            return Err(Fail::code(spi::RETRY, "replaying the restored log"));
        }
        let in_recovery = match self.psql("SELECT pg_is_in_recovery()") {
            Ok(v) => v == "t",
            Err(e) if is_starting_up(&e.message) => {
                return Err(Fail::code(spi::RETRY, "replaying WAL on startup"));
            }
            Err(e) => return Err(e),
        };
        if in_recovery {
            let r = self.psql("SELECT pg_promote(true, 50)")?;
            if r != "t" {
                return Err(Fail::code(spi::RETRY, "not promoted within 50 s"));
            }
        }
        self.configure_files(None)?;
        self.configure_primary()?;
        let s = self.status()?;
        Ok(json!({ "position": s.position }))
    }

    fn configure(&mut self) -> R<Value> {
        let recovery = match self.psql("SELECT pg_is_in_recovery()") {
            Ok(v) => v == "t",
            Err(e) if is_starting_up(&e.message) => {
                return Err(Fail::code(spi::RETRY, "replaying WAL on startup"));
            }
            Err(e) => return Err(e),
        };
        let primary = self.req.topology.primary.clone();
        if self.is_me(primary.as_ref()) {
            if recovery && self.replaying() {
                return Err(Fail::code(spi::RETRY, "replaying the restored log"));
            }
            if recovery {
                return Err(Fail::new(
                    "named primary but not promoted: promote it first",
                ));
            }
            // Its settings as the Service's now (allowed clients, what WAL
            // it keeps, archiving), reloaded, as a replica's are: they
            // waited for a restart (found by an audit). `archive_mode`
            // itself still does.
            self.configure_files(None)?;
            self.configure_primary()?;
            self.psql("SELECT pg_reload_conf()")?;
        } else if !recovery {
            return Err(Fail::code(
                spi::RESTART,
                "this member runs as a primary; it must start again as a replica",
            ));
        } else if let Some(p) = primary {
            self.configure_files(Some(&p))?;
            self.psql("SELECT pg_reload_conf()")?;
        }
        Ok(json!({}))
    }

    /// A slot for each other member, none for those gone, and the
    /// synchronous quorum.
    fn configure_primary(&mut self) -> R<()> {
        // The replication role as the Secret says, on a database that ran
        // before (restored, or its password changed).
        let pw = self.password()?;
        self.psql(&role_sql(&self.o.replication_user, &pw))?;
        let wanted: Vec<String> = self
            .req
            .topology
            .members
            .iter()
            .filter(|m| m.member != self.req.me.member)
            .map(|m| slot(&m.member))
            .collect();
        let have = self.psql(
            "SELECT slot_name || '|' || active FROM pg_replication_slots WHERE slot_name LIKE 'legion\\_%'",
        )?;
        let have: Vec<(String, bool)> = have
            .lines()
            .filter_map(|l| {
                let (n, a) = l.split_once('|')?;
                Some((n.to_owned(), a == "t"))
            })
            .collect();
        for s in &wanted {
            if !have.iter().any(|(n, _)| n == s) {
                self.psql(&format!(
                    "SELECT pg_create_physical_replication_slot({}, true)",
                    literal(s)
                ))?;
            }
        }
        for (n, active) in &have {
            if !wanted.contains(n) && !active {
                self.psql(&format!("SELECT pg_drop_replication_slot({})", literal(n)))?;
            }
        }
        let names = standby_names(&self.req.topology);
        let current = self.psql("SHOW synchronous_standby_names")?;
        if current != names {
            self.psql(&format!(
                "ALTER SYSTEM SET synchronous_standby_names = {}",
                literal(&names)
            ))?;
            self.psql("SELECT pg_reload_conf()")?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests;
