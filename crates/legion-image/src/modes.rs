//! Modes in an image that do not depend on the umask of who builds or pulls
//! it: what is made there without a mode of its own is made as under 022.

use std::path::Path;
use std::process::Command;

/// Makes `dir` and the parents it lacks, as `create_dir_all` does, each 0755
/// whatever the umask. Those already there keep their modes.
pub fn make_dirs(dir: &Path) -> std::io::Result<()> {
    let mut missing = Vec::new();
    let mut d = dir;
    while !d.as_os_str().is_empty() && !d.is_dir() {
        missing.push(d);
        let Some(parent) = d.parent() else { break };
        d = parent;
    }
    missing.into_iter().rev().try_for_each(make_dir)
}

/// Makes the directory `dir`, 0755 whatever the umask, unless it is there.
pub fn make_dir(dir: &Path) -> std::io::Result<()> {
    match std::fs::create_dir(dir) {
        Ok(()) => {}
        // Made meanwhile by someone else.
        Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists && dir.is_dir() => return Ok(()),
        Err(e) => return Err(e),
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        // A setgid bit comes from the parent, and stays.
        let special = std::fs::symlink_metadata(dir)?.permissions().mode() & 0o7000;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(special | 0o755))?;
    }
    Ok(())
}

/// Has `cmd` run under umask 022: tar gives the directories an archive only
/// implies, by the files in them, the mode the umask leaves.
pub fn standard_umask(cmd: &mut Command) -> &mut Command {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        // SAFETY: umask(2) is async-signal-safe, and cannot fail.
        unsafe {
            cmd.pre_exec(|| {
                libc::umask(0o022);
                Ok(())
            });
        }
    }
    cmd
}
