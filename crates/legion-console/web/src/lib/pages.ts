// The console's pages, as the command palette lists them: each with what
// it is for, its `g` chord where it has one, and whether only the cluster
// admin may open it. One list, so a page added to the console is listed
// (pages.test.ts fails while one is missing; Availability, the Builder,
// Backup targets and Clusters were).
import { t } from './i18n.svelte.ts';
import { CHORDS } from './Shortcuts.svelte';

export type PageEntry = { href: string; label: string; detail: string; admin?: boolean };

export function consolePages(): PageEntry[] {
  const list: PageEntry[] = [
    { href: '/', label: t('Overview'), detail: t('the cluster at a glance') },
    { href: '/alerts', label: t('Alerts'), detail: t('what is wrong now') },
    { href: '/availability', label: t('Availability'), detail: t('what a node lost would take down, and its fixes') },
    { href: '/topology', label: t('Topology'), detail: t('services, pods and Volumes by node; nftables reachability') },
    { href: '/diagnostics', label: t('Diagnostics'), detail: t('legion doctor on every node; support bundle') },
    { href: '/stacks', label: t('Stacks'), detail: t('compose apps: stop, start or remove together') },
    { href: '/deploy', label: t('Deploy'), detail: t('a Service from an image') },
    { href: '/apps', label: t('Apps'), detail: t('ready-to-deploy applications') },
    { href: '/templates', label: t('Templates'), detail: t('compose files kept to deploy again') },
    { href: '/import', label: t('Import compose'), detail: t('a compose file as a stack') },
    { href: '/apply', label: t('Apply YAML'), detail: t('objects as YAML, with a dry-run diff') },
    { href: '/build', label: t('Builder'), detail: t('build an image on a builder node') },
    { href: '/volumes', label: t('Volumes'), detail: t('ZFS data, snapshots, moves') },
    { href: '/disk', label: t('Disk usage'), detail: t('images, tasks, Volumes and builds by node') },
    { href: '/images', label: t('Images'), detail: t('OCI images: search, pull, push, scan') },
    { href: '/backup-targets', label: t('Backup targets'), detail: t('where Volume backups are sent'), admin: true },
    { href: '/network', label: t('Network'), detail: t('who may reach whom; load balancer addresses') },
    { href: '/docs', label: t('Codex'), detail: t('the documentation') },
    { href: '/cluster', label: t('Operations'), detail: t('CA, join tokens, autolock, backups'), admin: true },
    { href: '/audit', label: t('Audit'), detail: t('who changed what'), admin: true },
    { href: '/settings', label: t('Console settings'), detail: t('banner, links, sign-in, plugins'), admin: true },
    { href: '/clusters', label: t('Clusters'), detail: t('every cluster this console knows') }
  ];
  // Its chord first, where it has one: `g t · …`.
  return list.map((p) => {
    const chord = CHORDS.find((c) => c.to === p.href);
    return chord ? { ...p, detail: `g ${chord.key} · ${p.detail}` } : p;
  });
}
