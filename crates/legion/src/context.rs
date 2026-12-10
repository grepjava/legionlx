//! Multi-cluster CLI contexts (`legion context`, DESIGN.md §6.16).
//!
//! Stores named cluster endpoints (`server`, `identity` PEM path, optional
//! default `namespace`) in `~/.config/legion/contexts.yaml` (or
//! `$LEGION_CONTEXTS_FILE` / `$XDG_CONFIG_HOME/legion/contexts.yaml`) with
//! mode `0600` on Unix and atomic writes. Private key bytes are never stored
//! in this file.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};

use anyhow::{Context, bail};
use clap::Subcommand;
use serde::{Deserialize, Serialize};

use crate::cli::Format;

/// Built-in default manager address when no flag, env var, or context sets one.
pub const DEFAULT_SERVER: &str = "127.0.0.1:7470";
/// Built-in default client identity bundle path.
pub const DEFAULT_IDENTITY: &str = "/var/lib/legion/admin.pem";
/// Built-in default namespace for namespaced commands.
pub const DEFAULT_NAMESPACE: &str = "default";

static TMP_SEQ: AtomicU64 = AtomicU64::new(0);

/// Subcommands under `legion context` (alias `ctx`).
#[derive(Subcommand)]
pub enum ContextCommand {
    /// List configured cluster contexts.
    #[command(alias = "ls")]
    List {
        /// Output format.
        #[arg(short, long, value_enum, default_value_t = Format::Table)]
        output: Format,
    },
    /// Print the active context name (respects `--context` / `LEGION_CONTEXT`).
    Current,
    /// Switch the active context.
    Use {
        /// Context name.
        name: String,
    },
    /// Add or update a cluster context (uses global `--server` and `--identity`).
    Add {
        /// Context name (alphanumeric plus `-`, `_`, `.`).
        name: String,
        /// Optional default namespace for namespaced commands.
        #[arg(short, long)]
        namespace: Option<String>,
        /// Immediately switch the active context to this one.
        #[arg(long = "use")]
        activate: bool,
    },
    /// Remove a context from the contexts file.
    #[command(alias = "delete")]
    Rm {
        /// Context name.
        name: String,
    },
    /// Clear the active context (fall back to built-in defaults, env, or flags).
    Unset,
}

/// Persisted contexts file (`~/.config/legion/contexts.yaml`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContextStore {
    /// Name of the active context, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<String>,
    /// Configured cluster contexts keyed by name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub contexts: BTreeMap<String, ContextEntry>,
}

/// A single cluster context entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ContextEntry {
    /// Manager `host:port` (or `https://host:port`).
    pub server: String,
    /// Path to the client PEM bundle (`admin.pem` or user bundle).
    pub identity: PathBuf,
    /// Optional default namespace for namespaced CLI commands.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub namespace: Option<String>,
}

/// Resolved target parameters for a CLI invocation after applying precedence:
/// CLI flags > `LEGION_*` env vars > `--context` / `LEGION_CONTEXT` / `current` > defaults.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedTarget {
    pub server: String,
    pub identity: PathBuf,
    pub namespace: String,
    pub context: Option<String>,
}

/// Locate the contexts YAML file:
/// 1. `$LEGION_CONTEXTS_FILE` (if set and non-empty)
/// 2. `$XDG_CONFIG_HOME/legion/contexts.yaml` (if set and non-empty)
/// 3. `$HOME/.config/legion/contexts.yaml` (or `%USERPROFILE%\.config\legion\contexts.yaml`)
pub fn contexts_path() -> anyhow::Result<PathBuf> {
    if let Some(p) = non_empty_env("LEGION_CONTEXTS_FILE") {
        return Ok(PathBuf::from(p));
    }
    if let Some(xdg) = non_empty_env("XDG_CONFIG_HOME") {
        return Ok(PathBuf::from(xdg).join("legion").join("contexts.yaml"));
    }
    let home = non_empty_env("HOME")
        .or_else(|| non_empty_env("USERPROFILE"))
        .ok_or_else(|| {
            anyhow::anyhow!(
                "cannot locate contexts file: set LEGION_CONTEXTS_FILE, XDG_CONFIG_HOME, or HOME"
            )
        })?;
    Ok(PathBuf::from(home)
        .join(".config")
        .join("legion")
        .join("contexts.yaml"))
}

fn non_empty_env(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.is_empty())
}

/// Validate a context name: 1..=63 chars, starts with ASCII alphanumeric,
/// contains only ASCII alphanumerics, `-`, `_`, or `.`.
pub fn validate_context_name(name: &str) -> anyhow::Result<()> {
    if name.is_empty() || name.len() > 63 {
        bail!("context name must be 1 to 63 characters");
    }
    let bytes = name.as_bytes();
    if !bytes[0].is_ascii_alphanumeric() {
        bail!("context name '{name}' must start with an ASCII letter or digit");
    }
    if !bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    {
        bail!("context name '{name}' may only contain ASCII letters, digits, '-', '_', or '.'");
    }
    Ok(())
}

/// Load a `ContextStore` from `path`, returning an empty store when missing.
/// Warns on stderr on Unix if group/other permission bits are set.
pub fn load_from(path: &Path) -> anyhow::Result<ContextStore> {
    let raw = match std::fs::read_to_string(path) {
        Ok(s) => s,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(ContextStore::default()),
        Err(e) => {
            return Err(e).with_context(|| format!("reading contexts file {}", path.display()));
        }
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        if let Ok(meta) = std::fs::metadata(path) {
            let mode = meta.permissions().mode() & 0o777;
            if mode & 0o077 != 0 {
                eprintln!(
                    "warning: {} has mode {:04o}; recommend `chmod 0600 {}`",
                    path.display(),
                    mode,
                    path.display()
                );
            }
        }
    }
    if raw.trim().is_empty() {
        return Ok(ContextStore::default());
    }
    serde_yaml_ng::from_str(&raw)
        .with_context(|| format!("parsing contexts file {}", path.display()))
}

/// Atomically persist `store` to `path` with mode `0600` (and `0700` parent
/// directory creation) on Unix.
pub fn save_to(path: &Path, store: &ContextStore) -> anyhow::Result<()> {
    let parent = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    if !parent.exists() {
        std::fs::create_dir_all(parent)
            .with_context(|| format!("creating directory {}", parent.display()))?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o700));
        }
    }
    let yaml = serde_yaml_ng::to_string(store).context("serializing contexts file")?;
    let seq = TMP_SEQ.fetch_add(1, Ordering::Relaxed);
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("contexts.yaml");
    let tmp = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));
    {
        use std::io::Write;
        let mut opts = std::fs::OpenOptions::new();
        opts.create_new(true).write(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let mut f = opts
            .open(&tmp)
            .with_context(|| format!("creating temporary file {}", tmp.display()))?;
        if let Err(e) = f.write_all(yaml.as_bytes()).and_then(|()| f.sync_all()) {
            let _ = std::fs::remove_file(&tmp);
            return Err(e).with_context(|| format!("writing {}", tmp.display()));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let _ = std::fs::set_permissions(&tmp, std::fs::Permissions::from_mode(0o600));
        }
    }
    if let Err(e) = std::fs::rename(&tmp, path) {
        let _ = std::fs::remove_file(&tmp);
        return Err(e).with_context(|| format!("replacing {}", path.display()));
    }
    Ok(())
}

/// Resolve the active target using the live contexts file and `LEGION_NAMESPACE`.
pub fn resolve(
    cli_server: Option<String>,
    cli_identity: Option<PathBuf>,
    cli_context: Option<String>,
) -> anyhow::Result<ResolvedTarget> {
    let env_namespace = non_empty_env("LEGION_NAMESPACE");
    match contexts_path() {
        Ok(path) => resolve_with(cli_server, cli_identity, cli_context, env_namespace, &path),
        Err(_) if cli_context.is_none() => Ok(ResolvedTarget {
            server: cli_server.unwrap_or_else(|| DEFAULT_SERVER.to_owned()),
            identity: cli_identity.unwrap_or_else(|| PathBuf::from(DEFAULT_IDENTITY)),
            namespace: env_namespace.unwrap_or_else(|| DEFAULT_NAMESPACE.to_owned()),
            context: None,
        }),
        Err(e) => Err(e),
    }
}

/// Pure resolver parameterized by `path` and `env_namespace` for deterministic testing.
pub fn resolve_with(
    cli_server: Option<String>,
    cli_identity: Option<PathBuf>,
    cli_context: Option<String>,
    env_namespace: Option<String>,
    path: &Path,
) -> anyhow::Result<ResolvedTarget> {
    let store = load_from(path)?;
    let (active_name, entry) = if let Some(name) = cli_context {
        let e = store.contexts.get(&name).ok_or_else(|| {
            anyhow::anyhow!(
                "context '{name}' not found in {} (run `legion context list` to see configured contexts)",
                path.display()
            )
        })?;
        (Some(name), Some(e))
    } else if let Some(ref current) = store.current {
        let e = store.contexts.get(current).ok_or_else(|| {
            anyhow::anyhow!(
                "current context '{current}' not found in {} (run `legion context unset` or `legion context use <name>`)",
                path.display()
            )
        })?;
        (Some(current.clone()), Some(e))
    } else {
        (None, None)
    };

    let server = cli_server
        .or_else(|| entry.map(|e| e.server.clone()))
        .unwrap_or_else(|| DEFAULT_SERVER.to_owned());
    let identity = cli_identity
        .or_else(|| entry.map(|e| e.identity.clone()))
        .unwrap_or_else(|| PathBuf::from(DEFAULT_IDENTITY));
    let namespace = env_namespace
        .or_else(|| entry.and_then(|e| e.namespace.clone()))
        .unwrap_or_else(|| DEFAULT_NAMESPACE.to_owned());

    Ok(ResolvedTarget {
        server,
        identity,
        namespace,
        context: active_name,
    })
}

/// Execute `legion context ...` offline (never connects to a cluster).
pub fn run(
    cmd: ContextCommand,
    cli_server: Option<String>,
    cli_identity: Option<PathBuf>,
    cli_context: Option<String>,
) -> anyhow::Result<()> {
    let path = contexts_path()?;
    run_with_path(cmd, cli_server, cli_identity, cli_context, &path)
}

fn run_with_path(
    cmd: ContextCommand,
    cli_server: Option<String>,
    cli_identity: Option<PathBuf>,
    cli_context: Option<String>,
    path: &Path,
) -> anyhow::Result<()> {
    match cmd {
        ContextCommand::List { output } => {
            let store = load_from(path)?;
            let active = cli_context.as_deref().or(store.current.as_deref());
            match output {
                Format::Yaml => {
                    let s = serde_yaml_ng::to_string(&store)?;
                    print!("{s}");
                }
                Format::Json => {
                    println!("{}", serde_json::to_string_pretty(&store)?);
                }
                Format::Table => {
                    if store.contexts.is_empty() {
                        println!("No contexts configured ({}).", path.display());
                        return Ok(());
                    }
                    let mut rows: Vec<[String; 5]> = Vec::with_capacity(store.contexts.len() + 1);
                    rows.push([
                        "CURRENT".into(),
                        "NAME".into(),
                        "SERVER".into(),
                        "IDENTITY".into(),
                        "NAMESPACE".into(),
                    ]);
                    for (name, entry) in &store.contexts {
                        rows.push([
                            if active == Some(name.as_str()) {
                                "*".into()
                            } else {
                                String::new()
                            },
                            name.clone(),
                            entry.server.clone(),
                            entry.identity.display().to_string(),
                            entry
                                .namespace
                                .clone()
                                .unwrap_or_else(|| DEFAULT_NAMESPACE.to_owned()),
                        ]);
                    }
                    print_table(&rows);
                }
            }
            Ok(())
        }
        ContextCommand::Current => {
            let store = load_from(path)?;
            let name = cli_context.or(store.current);
            match name {
                Some(n) => {
                    if !store.contexts.contains_key(&n) {
                        bail!("active context '{n}' not found in {}", path.display());
                    }
                    println!("{n}");
                    Ok(())
                }
                None => bail!("no active context set (use `legion context use <name>`)"),
            }
        }
        ContextCommand::Use { name } => {
            let mut store = load_from(path)?;
            if !store.contexts.contains_key(&name) {
                bail!(
                    "context '{name}' not found in {} (run `legion context add {name} --server ... --identity ...`)",
                    path.display()
                );
            }
            store.current = Some(name.clone());
            save_to(path, &store)?;
            println!("switched to context {name}");
            Ok(())
        }
        ContextCommand::Add {
            name,
            namespace,
            activate,
        } => {
            validate_context_name(&name)?;
            let server = cli_server
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
                .ok_or_else(|| anyhow::anyhow!("--server is required when adding a context"))?;
            if server.chars().any(char::is_whitespace) {
                bail!("--server '{server}' must not contain whitespace");
            }
            let identity = cli_identity
                .ok_or_else(|| anyhow::anyhow!("--identity is required when adding a context"))?;
            if identity.as_os_str().is_empty() {
                bail!("--identity must not be empty");
            }
            if let Some(ref ns) = namespace {
                legion_api::validate_name(ns)
                    .map_err(|e| anyhow::anyhow!("invalid --namespace '{ns}': {e}"))?;
            }
            let mut store = load_from(path)?;
            let updated = store.contexts.contains_key(&name);
            store.contexts.insert(
                name.clone(),
                ContextEntry {
                    server,
                    identity,
                    namespace,
                },
            );
            if activate {
                store.current = Some(name.clone());
            }
            save_to(path, &store)?;
            let verb = if updated { "updated" } else { "added" };
            if activate {
                println!("{verb} and switched to context {name}");
            } else {
                println!("{verb} context {name}");
            }
            Ok(())
        }
        ContextCommand::Rm { name } => {
            let mut store = load_from(path)?;
            if store.contexts.remove(&name).is_none() {
                bail!("context '{name}' not found in {}", path.display());
            }
            let cleared = store.current.as_deref() == Some(name.as_str());
            if cleared {
                store.current = None;
            }
            save_to(path, &store)?;
            if cleared {
                println!("removed context {name} (active context unset)");
            } else {
                println!("removed context {name}");
            }
            Ok(())
        }
        ContextCommand::Unset => {
            let mut store = load_from(path)?;
            if store.current.take().is_some() {
                save_to(path, &store)?;
                println!("active context unset");
            } else {
                println!("no active context was set");
            }
            Ok(())
        }
    }
}

fn print_table(rows: &[[String; 5]]) {
    let mut widths = [0usize; 5];
    for row in rows {
        for (i, cell) in row.iter().enumerate() {
            widths[i] = widths[i].max(cell.len());
        }
    }
    for row in rows {
        println!(
            "{:<w0$}  {:<w1$}  {:<w2$}  {:<w3$}  {}",
            row[0],
            row[1],
            row[2],
            row[3],
            row[4],
            w0 = widths[0],
            w1 = widths[1],
            w2 = widths[2],
            w3 = widths[3],
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn temp_path(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "legion-ctx-test-{}-{tag}-{}",
            std::process::id(),
            TMP_SEQ.fetch_add(1, Ordering::Relaxed)
        ));
        dir.join("contexts.yaml")
    }

    #[test]
    fn defaults_when_file_missing() {
        let path = temp_path("missing");
        let t = resolve_with(None, None, None, None, &path).unwrap();
        assert_eq!(t.server, DEFAULT_SERVER);
        assert_eq!(t.identity, PathBuf::from(DEFAULT_IDENTITY));
        assert_eq!(t.namespace, DEFAULT_NAMESPACE);
        assert_eq!(t.context, None);
    }

    #[test]
    fn add_use_override_and_precedence() {
        let path = temp_path("prec");
        run_with_path(
            ContextCommand::Add {
                name: "prod".into(),
                namespace: Some("shop".into()),
                activate: true,
            },
            Some("10.78.0.10:7470".into()),
            Some(PathBuf::from("/etc/legion/prod.pem")),
            None,
            &path,
        )
        .unwrap();
        run_with_path(
            ContextCommand::Add {
                name: "staging".into(),
                namespace: None,
                activate: false,
            },
            Some("10.78.1.10:7470".into()),
            Some(PathBuf::from("/etc/legion/staging.pem")),
            None,
            &path,
        )
        .unwrap();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode, 0o600, "contexts file must have 0600 permissions");
        }

        // Active context (`prod`) is used when no flags/env override.
        let t = resolve_with(None, None, None, None, &path).unwrap();
        assert_eq!(t.server, "10.78.0.10:7470");
        assert_eq!(t.identity, PathBuf::from("/etc/legion/prod.pem"));
        assert_eq!(t.namespace, "shop");
        assert_eq!(t.context.as_deref(), Some("prod"));

        // Explicit --context overrides `current`.
        let t = resolve_with(None, None, Some("staging".into()), None, &path).unwrap();
        assert_eq!(t.server, "10.78.1.10:7470");
        assert_eq!(t.identity, PathBuf::from("/etc/legion/staging.pem"));
        assert_eq!(t.namespace, "default");
        assert_eq!(t.context.as_deref(), Some("staging"));

        // CLI flag / LEGION_* env overrides context fields individually.
        let t = resolve_with(
            Some("127.0.0.1:9999".into()),
            None,
            None,
            Some("override-ns".into()),
            &path,
        )
        .unwrap();
        assert_eq!(t.server, "127.0.0.1:9999");
        assert_eq!(t.identity, PathBuf::from("/etc/legion/prod.pem"));
        assert_eq!(t.namespace, "override-ns");

        // Unknown --context fails loudly rather than falling back to localhost.
        let err = resolve_with(None, None, Some("nope".into()), None, &path).unwrap_err();
        assert!(err.to_string().contains("nope"), "{err}");

        // Switch context, then remove active context -> current is cleared.
        run_with_path(
            ContextCommand::Use {
                name: "staging".into(),
            },
            None,
            None,
            None,
            &path,
        )
        .unwrap();
        let store = load_from(&path).unwrap();
        assert_eq!(store.current.as_deref(), Some("staging"));

        run_with_path(
            ContextCommand::Rm {
                name: "staging".into(),
            },
            None,
            None,
            None,
            &path,
        )
        .unwrap();
        let store = load_from(&path).unwrap();
        assert_eq!(store.current, None);
        assert!(store.contexts.contains_key("prod"));

        // Unset when already unset succeeds cleanly.
        run_with_path(ContextCommand::Unset, None, None, None, &path).unwrap();

        let _ = std::fs::remove_dir_all(path.parent().unwrap());
    }

    #[test]
    fn validates_context_names() {
        for ok in ["prod", "prod-eu1", "dev_local", "us.east.1"] {
            validate_context_name(ok).unwrap();
        }
        for bad in ["", "-bad", ".hidden", "has space", "bad/slash"] {
            assert!(validate_context_name(bad).is_err(), "{bad:?}");
        }
    }
}
