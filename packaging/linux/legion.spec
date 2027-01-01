%global debug_package %{nil}

%ifarch x86_64
%global legion_arch amd64
%endif
%ifarch aarch64
%global legion_arch arm64
%endif

Name:           legion
Version:        0.4.4
Release:        1%{?dist}
Summary:        Single-binary container orchestrator for Linux (crun, nftables, OpenZFS)

License:        BSD-2-Clause
URL:            https://github.com/grepjava/legionlx
Source0:        legion-%{version}-linux-%{legion_arch}.tar.xz

Requires:       crun
Requires:       nftables
Requires:       iproute
Requires:       wireguard-tools
Requires:       conntrack-tools
Recommends:     zfs
Recommends:     nfs-utils
Recommends:     iscsi-initiator-utils
Recommends:     targetcli
BuildRequires:  systemd-rpm-macros

%description
Legion is a single-binary container orchestrator for Linux built on crun
(OCI runtime), cgroups v2, nftables, WireGuard, OpenZFS, and embedded Raft.

%prep
%setup -q -n legion-%{version}-linux-%{legion_arch}

%build
# Pre-built release tarball produced by packaging/linux/release.sh.

%install
install -D -m 0755 bin/legion %{buildroot}%{_bindir}/legion
install -d -m 0755 %{buildroot}%{_libexecdir}/legion/replication
for plugin in postgres mysql mariadb redis; do
    if [ -x "libexec/legion/replication/$plugin" ]; then
        install -m 0755 "libexec/legion/replication/$plugin" \
            "%{buildroot}%{_libexecdir}/legion/replication/$plugin"
    fi
done

install -d -m 0755 %{buildroot}%{_unitdir}
sed 's|/usr/local/bin/legion|/usr/bin/legion|g' systemd/legion.service \
    > %{buildroot}%{_unitdir}/legion.service
chmod 0644 %{buildroot}%{_unitdir}/legion.service

install -D -m 0644 etc/legion.env.example %{buildroot}%{_sysconfdir}/sysconfig/legion
install -D -m 0644 sysctl.d/99-legion.conf %{buildroot}%{_sysctldir}/99-legion.conf
install -D -m 0644 modules-load.d/legion.conf %{buildroot}%{_modulesloaddir}/legion.conf

install -D -m 0644 grafana/legion.json %{buildroot}%{_datadir}/legion/grafana/legion.json
install -D -m 0644 grafana/README.md %{buildroot}%{_datadir}/legion/grafana/README.md
install -D -m 0755 volume-plugins/hostpath %{buildroot}%{_datadir}/legion/volume-plugins/hostpath
install -D -m 0755 volume-plugins/sshfs %{buildroot}%{_datadir}/legion/volume-plugins/sshfs
install -D -m 0755 volume-plugins/rclone %{buildroot}%{_datadir}/legion/volume-plugins/rclone
install -D -m 0644 volume-plugins/README.md %{buildroot}%{_datadir}/legion/volume-plugins/README.md

install -d -m 0755 %{buildroot}%{_sharedstatedir}/legion

%post
%systemd_post legion.service
%sysctl_apply 99-legion.conf

%preun
%systemd_preun legion.service

%postun
%systemd_postun_with_restart legion.service

%files
%license LICENSE
%doc README.md docs/LINUX.md
%{_bindir}/legion
%dir %{_libexecdir}/legion
%dir %{_libexecdir}/legion/replication
%{_libexecdir}/legion/replication/*
%{_unitdir}/legion.service
%config(noreplace) %{_sysconfdir}/sysconfig/legion
%{_sysctldir}/99-legion.conf
%{_modulesloaddir}/legion.conf
%dir %{_datadir}/legion
%dir %{_datadir}/legion/grafana
%{_datadir}/legion/grafana/legion.json
%{_datadir}/legion/grafana/README.md
%dir %{_datadir}/legion/volume-plugins
%{_datadir}/legion/volume-plugins/hostpath
%{_datadir}/legion/volume-plugins/sshfs
%{_datadir}/legion/volume-plugins/rclone
%{_datadir}/legion/volume-plugins/README.md
%dir %{_sharedstatedir}/legion

%changelog
* Fri Jan 01 2027 Legion Maintainers - 0.4.4-1
- Release 0.4.4: published ports of legion local answer on 127.0.0.1, a replaced task is reachable at once, and guides rewritten for Linux

* Sun Dec 27 2026 Legion Maintainers - 0.4.3-1
- Release 0.4.3: DNS in legion local run containers, images independent of the builder's umask, paused tasks not reported ready, and age 0.12

* Fri Dec 18 2026 Legion Maintainers - 0.4.2-1
- Release 0.4.2: on-demand ZFS pool scrub (Scrub now) across CLI/TUI/Web Console, --no-zfs plain-directory mode, and Linux CLI/docs updates

* Thu Dec 10 2026 Legion Maintainers - 0.4.0-1
- Release 0.4.0: Linux-only Legion port (crun/runc, nftables, cgroups v2, WireGuard, OpenZFS), rebuilt Linux web console, and /var/lib/legion default paths

* Wed Dec 09 2026 Legion Maintainers - 0.3.0-1
- Initial Linux RPM packaging (crun, nftables, cgroups v2, WireGuard, OpenZFS)
