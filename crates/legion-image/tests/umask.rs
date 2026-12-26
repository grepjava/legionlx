//! What is made in an image has the same modes under any umask. On its own,
//! as the umask is the whole process's.

#![cfg(unix)]

use std::os::unix::fs::PermissionsExt;
use std::path::Path;

use legion_image::{layer, modes};

fn mode(path: &Path) -> u32 {
    std::fs::symlink_metadata(path)
        .unwrap()
        .permissions()
        .mode()
        & 0o777
}

#[test]
fn modes_do_not_depend_on_the_umask() {
    let tmp = tempfile::tempdir().unwrap();
    let old = unsafe { libc::umask(0o077) };
    for (i, mask) in [0o077, 0o002, 0o022].into_iter().enumerate() {
        unsafe { libc::umask(mask) };
        let root = tmp.path().join(format!("root{i}"));
        modes::make_dirs(&root).unwrap();
        assert_eq!(mode(&root), 0o755, "{mask:o}");

        // One already there keeps its mode; those made below it do not
        // take after it.
        std::fs::create_dir(root.join("closed")).unwrap();
        let closed = std::fs::Permissions::from_mode(0o700);
        std::fs::set_permissions(root.join("closed"), closed).unwrap();
        modes::make_dirs(&root.join("closed/a/b")).unwrap();
        modes::make_dirs(&root.join("closed/a/b")).unwrap();
        assert_eq!(mode(&root.join("closed")), 0o700, "{mask:o}");
        assert_eq!(mode(&root.join("closed/a")), 0o755, "{mask:o}");
        assert_eq!(mode(&root.join("closed/a/b")), 0o755, "{mask:o}");

        // A file in the way is an error, as for `create_dir_all`.
        std::fs::write(root.join("file"), "").unwrap();
        assert!(modes::make_dirs(&root.join("file")).is_err());
        assert!(modes::make_dirs(&root.join("file/below")).is_err());

        // A layer that lists a file and not the directories it is in.
        let tar = tmp.path().join(format!("layer{i}.tar"));
        let mut b = tar::Builder::new(std::fs::File::create(&tar).unwrap());
        let mut h = tar::Header::new_ustar();
        h.set_mode(0o640);
        h.set_size(1);
        b.append_data(&mut h, "implied/dir/f", &b"x"[..]).unwrap();
        b.finish().unwrap();
        layer::apply(&tar, &root).unwrap();
        assert_eq!(mode(&root.join("implied")), 0o755, "{mask:o}");
        assert_eq!(mode(&root.join("implied/dir")), 0o755, "{mask:o}");
        assert_eq!(mode(&root.join("implied/dir/f")), 0o640, "{mask:o}");
    }
    unsafe { libc::umask(old) };
}
