# Releasing Legion for Linux

The steps of a release, in order, and which of them a machine does. A step
marked **manual** depends on someone doing it, so check it off for each
release rather than assume it. Replace `X.Y.Z` throughout.

| Step | | Automated by |
|---|---|---|
| 1. Bump the version | required | manual |
| 2. Test | required | CI on the push, and `cargo` on a Linux host, started by hand |
| 3. Build the packages | required | `packaging/linux/release.sh`, `deb.sh`, `rpmbuild` and `makepkg`, started by hand |
| 4. Tag | required | manual |
| 5. Write the notes | required | manual |
| 6. Publish | required | manual |
| 7. Upgrade a node | recommended | manual |

Versions follow [Legion for FreeBSD](https://github.com/grepjava/legion): a
release here has the number of the one it is aligned with. The FreeBSD port,
its `distinfo` and `poudriere testport` belong to that repository alone.

## 1. Bump the version

This comes before the tests, as they have to run on the commit that is tagged.

Set `X.Y.Z` in:

- `Cargo.toml` (`[workspace.package]`), then `cargo check` to update `Cargo.lock`;
- `packaging/linux/legion.spec`: `Version`, and an entry at the top of `%changelog`;
- `CHANGELOG.md`: a heading with the version and the date, under **Unreleased**.

Commit as `Version X.Y.Z`, and push to `main`.

## 2. Test

**CI** runs on every push to `main` and every pull request: formatting, Clippy
and the unit tests; the console's checks; and, as root, the live tests of
crun, nftables, the floating address and `legion local`, with a trial build of
the tarball and the `.deb`. Wait for it to pass on the commit to be tagged.

**On a Linux host**, from a fresh clone of that commit:

```sh
umask 022
git clone https://github.com/grepjava/legionlx.git && cd legionlx
git log -1 --oneline        # the commit to be tagged
cargo fmt --all --check
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --locked --no-fail-fast
```

The umask matters before the clone: under 002, Ubuntu's default for a user, the
files are group-writable, and
`containerfiles_build_as_they_do_with_the_reference_builders` fails on their
modes.

**The other live tests** are ignored by default, and CI does not run them:
OpenZFS (`LEGION_SYS_ZFS_ROOT`), NFS and iSCSI (`LEGION_SYS_NFS`,
`LEGION_SYS_ISCSI`), and those that need several nodes. Each file says at its
top what it needs. They change the host's network and storage, so run them on a
disposable one, never on a node that serves anything.

`scripts/qualify`, its manifest `scripts/legion.qualify` and `scripts/lab` came
with the FreeBSD code. `qualify` refuses to run on Linux, so there is no single
record of a release's tests here: the notes have to say what ran and what did
not.

A failed test stops the release, and a change after the tests needs them run
again.

`scripts/attest-check.sh EMPTY-DIR` checks what `legion local` signs and attests
against `cosign` and `pyspdxtools`, on a host that has both. Say in the notes if
it was not run.

## 3. Build the packages

From the same clean clone, on a host of the release's architecture. amd64 is
published today. The host's glibc sets the oldest one the binaries may run on,
which the notes give; find it with the last command.

```sh
umask 022
cargo build --locked --release --bin legion \
    --bin legion-replication-postgres --bin legion-replication-mysql \
    --bin legion-replication-mariadb --bin legion-replication-redis
target/release/legion --version
packaging/linux/release.sh --bin target/release/legion --out dist
packaging/linux/deb.sh --bin target/release/legion --out dist
objdump -T target/release/legion | grep -o 'GLIBC_[0-9.]*' | sort -uV | tail -1
```

The RPM is made from the tarball in `dist`, so it comes last.

**On Fedora, RHEL or Rocky**, with `rpm-build` and `systemd-rpm-macros`:

```sh
rpmbuild -bb packaging/linux/legion.spec \
    --define "_topdir $PWD/target/rpm" --define "_sourcedir $PWD/dist" \
    --define "dist .linux" --define "_rpmformat 4"
```

**On Debian or Ubuntu**, with `rpm`, which lacks Fedora's macros and has other
defaults:

```sh
curl -fsSL https://raw.githubusercontent.com/systemd/systemd/v259/src/rpm/macros.systemd.in |
    sed -e 's|{{SYSTEMD_UPDATE_HELPER_PATH}}|/usr/lib/systemd/systemd-update-helper|g' \
        -e 's|{{LIBEXECDIR}}|/usr/lib/systemd|g' \
        -e 's|{{SYSTEM_DATA_UNIT_DIR}}|/usr/lib/systemd/system|' \
        -e 's|{{SYSCTL_DIR}}|/usr/lib/sysctl.d|' \
        -e 's|{{MODULESLOAD_DIR}}|/usr/lib/modules-load.d|' |
    grep -v '{{' > target/macros.systemd
rpmbuild -bb packaging/linux/legion.spec --nodeps --load target/macros.systemd \
    --define "_topdir $PWD/target/rpm" --define "_sourcedir $PWD/dist" \
    --define "dist .linux" --define "_rpmformat 4" \
    --define "_sharedstatedir /var/lib" --define "_docdir /usr/share/doc" \
    --define "_docdir_fmt %%{NAME}" --define "_defaultlicensedir /usr/share/licenses" \
    --define "__os_install_post sed -i '1s|^#!/usr/bin/env python3|#!/usr/bin/python3|' %{buildroot}/usr/share/legion/volume-plugins/*"
```

- `_rpmformat 4`: RPM 6 writes format 6 unless told, which older
  distributions cannot install.
- `__os_install_post`: names Python as Fedora's build does. Without it the
  package does not depend on `python3`, which a volume plugin needs.
- `--nodeps`: `systemd-rpm-macros` is no Debian package; the first command
  stands in for it.

Then, either way:

```sh
cp target/rpm/RPMS/*/legion-X.Y.Z-1.linux.*.rpm dist/
(cd dist && for f in legion-X.Y.Z-1.linux.*.rpm; do sha256sum "$f" > "$f.sha256"; done
 sha256sum -c ./*.sha256)
```

**The Arch package** is also made from the tarball, on Arch Linux or in its
container. First set `pkgver` and `sha256sums` in `packaging/linux/arch/PKGBUILD`
to this version and the tarball's SHA-256. The checksum exists only once the
tarball is built from the commit to be tagged, so commit it to `main` after the
tag, as `Arch: checksum for vX.Y.Z`. As root, from the clone:

```sh
mkdir -p target/arch && chmod 777 target/arch
cp packaging/linux/arch/* dist/legion-X.Y.Z-linux-amd64.tar.xz target/arch/
legion local run --rm -v "$PWD/target/arch:/w" docker.io/library/archlinux:base-devel sh -ec '
    useradd -m b && cp -r /w /home/b/p && chown -R b /home/b/p && cd /home/b/p
    runuser -u b -- makepkg --nodeps
    pacman -Syu --noconfirm && pacman -U --noconfirm legion-*.pkg.tar.zst
    legion --version && cp legion-*.pkg.tar.zst /w/'
cp target/arch/legion-X.Y.Z-1-x86_64.pkg.tar.zst dist/
(cd dist && sha256sum legion-X.Y.Z-1-x86_64.pkg.tar.zst > legion-X.Y.Z-1-x86_64.pkg.tar.zst.sha256)
```

`pacman` cannot load the kernel modules in a container and says so; the package
is installed all the same.

Compare each package with the last release's: only versions should differ, and
what the release meant to change.

```sh
diff <(rpm -qpl OLD.rpm) <(rpm -qpl NEW.rpm)
diff <(rpm -qp --requires OLD.rpm) <(rpm -qp --requires NEW.rpm)
diff <(rpm -qp --scripts OLD.rpm) <(rpm -qp --scripts NEW.rpm)
diff <(dpkg-deb -c OLD.deb | awk '{print $1,$2,$6}') <(dpkg-deb -c NEW.deb | awk '{print $1,$2,$6}')
```

## 4. Tag

Once CI and the tests have passed on the commit and its packages are built:

```sh
git tag -a vX.Y.Z -m "Legion X.Y.Z" COMMIT
git push origin vX.Y.Z
```

## 5. Write the notes

State, for people upgrading:

- what changed, and anything they must do;
- the packages, and the oldest glibc they run on;
- what was tested: the commit, the distribution and the `rustc` version;
- what was not: live tests not run, packages not installed, no upgrade tried.

## 6. Publish

```sh
gh release create vX.Y.Z --repo grepjava/legionlx --verify-tag --latest \
    --title "Legion X.Y.Z (Linux)" --notes-file NOTES.md dist/legion*
```

Give `--repo` every time: in a clone of this repository `gh` may take
`grepjava/legion` for the default. `dist` must hold this release's eight files
and nothing else: the tarball, the `.deb`, the `.rpm` and the Arch package, each
with its `.sha256`. Download them and check them again:

```sh
gh release download vX.Y.Z --repo grepjava/legionlx --dir CHECK
(cd CHECK && sha256sum -c ./*.sha256)
```

## 7. Upgrade a node

Installing the package does not restart the daemon. Its pods run on while it is
stopped, and the new one takes them over, so its state can be copied in
between:

```sh
sudo systemctl stop legion
sudo install -d -m 700 /var/lib/legion-pre-X.Y.Z.backup
sudo cp -a /var/lib/legion/{store.redb,node-id,admin.pem,pki} /var/lib/legion-pre-X.Y.Z.backup/
sudo dpkg -i --force-confold legion_X.Y.Z_amd64.deb
sudo systemctl start legion
sudo legion list nodes
sudo journalctl -u legion --since -5min | grep 'adopted running pod'
```

Every running pod should be adopted, with the processes it had before. The copy
holds private keys: delete it once the new version has proved itself.
