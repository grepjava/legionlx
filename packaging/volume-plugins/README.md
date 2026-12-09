# Volume plugins

Volume plugins for Legion, to copy or link into a node's plugin directory
(`legion daemon --volume-plugins DIR`, by default
`/usr/libexec/legion/volume` or `/usr/local/libexec/legion/volume`). A Volume
names one by its file name:

```yaml
apiVersion: legion/v1
kind: Volume
metadata: { name: cache, namespace: shop }
spec:
  driver: plugin
  plugin: { name: hostpath, options: { path: /srv/cache } }
```

Each is a standalone Python 3 script run by the agent as `<plugin> mount DIR`
and `<plugin> unmount DIR` with `{"namespace", "volume", "options"}` as JSON
on standard input. They are installed as examples: none runs until it is placed
in the plugin directory.

| Plugin | Mounts | Needs | Options |
|---|---|---|---|
| `hostpath` | A directory of the node via Linux bind mount (`mount --bind`). Its data is the node's: leave the Volume unshared so one node uses it at a time. | Nothing | `path` (absolute, existing), `readOnly: "true"` |
| `sshfs` | A directory of another host over SSH. | `sshfs` + `fuse3`; the host's key in root's `known_hosts` | `remote` (`[user@]host:/path`), `identity` (private key path on the node), `port` |
| `rclone` | An rclone remote: S3, B2, WebDAV, etc. | `rclone` + `fuse3`; a config naming the remote | `remote` (`remote:path`), `config` (absolute path on the node, root-only), `cache` (`--vfs-cache-mode`: `off`, `minimal`, `writes` by default, `full`) |

The FUSE plugins attempt to load the `fuse` kernel module automatically via `modprobe -q fuse`.
