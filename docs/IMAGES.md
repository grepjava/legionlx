# Images for Legion

Legion runs containers from OCI images, the same format Docker and
Kubernetes use. You build images with `legion build` or the usual tools,
push them to a registry or copy them to the nodes, and Legion pulls or
loads them. This guide covers how to
build your own images and how to get them onto a cluster.

## What Legion runs

Legion for Linux runs Linux images, each container under `crun` with the
image as its root file system. When an image is published for several systems,
Legion takes the `linux/<arch>` entry for the node's architecture. Images for
any other system are refused.

Most images from Docker Hub run unchanged. Containers get a seccomp filter, no
new privileges and a reduced set of capabilities, so images that run
containers or sandboxes of their own (Docker-in-Docker, some browsers) may not
work.

### Example base and recipes

`examples/base` builds a small Debian base with CA certificates and `curl`.
The recipes under [examples](../examples/README.md) run PostgreSQL, MySQL,
MariaDB, Redis, nginx, Node.js and Python, each with a compose file for
`legion stack deploy`; they are templates in the console too (Templates, then
Use). Build the base first, then the recipes that use it:

```sh
legion build -t examples/base:latest examples/base
legion build -t examples/nginx:1 examples/static-site
```

## Building an image

Build with `legion build`, on a Linux machine with Legion installed. It uses
`crun`, and needs no Docker, buildah or Podman. Building does not need a
running Legion node, and is best done on a build machine or in CI rather than
on a node. The rest of the local tools are under `legion local` (`legion local
build` is the same as `legion build`).

A Containerfile is written as for Docker (`legion local init` writes one for a
Rust, Go, Node, Python or C project, or one that installs packages):

```dockerfile
FROM docker.io/library/debian:bookworm-slim
RUN apt-get update \
 && apt-get install -y --no-install-recommends postgresql-15 \
 && rm -rf /var/lib/apt/lists/*
USER postgres
```

Build it and try it, as root, since `RUN` steps and test runs are containers:

```sh
sudo legion build --strict -t pg:15 .
sudo legion local run --rm pg:15 /usr/lib/postgresql/15/bin/postgres --version
```

The build checks the image against what Legion runs: that the `USER` is in
the image's `/etc/passwd`, that the entrypoint exists and is executable,
and that the stop signal is one Legion knows. It warns about package
caches left in the image and Containerfile settings Legion ignores.
`--strict` fails the build when a check fails; `legion local check` runs the
checks alone, on a Containerfile or an image. A rebuild reuses the `RUN`
steps whose inputs did not change.

`legion local` keeps its images and containers apart from a node's: in
`/var/lib/legion-local` as root (`~/.local/share/legion-local` otherwise)
and, on a host with a ZFS pool named `zroot`, under `zroot/legion-local`
(`--state-dir`, `--zfs-root` and `--no-zfs`, or `LEGION_LOCAL_STATE_DIR`,
`LEGION_LOCAL_ZFS_ROOT` and `LEGION_LOCAL_NO_ZFS`, choose otherwise).

### Publishing ports from `legion local run`

A container is on the host's network unless told otherwise. `--vnet` puts it
on a bridge of its own, `legionlocal0` on 10.77.0.0/16 (`--pod-subnet`), and
`-p` publishes its ports, which implies `--vnet`:

```sh
sudo legion local run -d -p 8080:80 nginx:alpine             # on every address of the host
sudo legion local run -d -p 127.0.0.1:8081:80 nginx:alpine   # only from the host itself
curl http://127.0.0.1:8080/
```

A port with no address given answers on the host's IPv4 addresses, 127.0.0.1
included. Legion uses nftables tables of its own for this and needs nothing
added to the host's firewall configuration, though a host firewall that drops
forwarded traffic also drops connections to published ports from other
machines. For a port on the loopback, Legion sets `route_localnet` on
`legionlocal0` alone and drops what containers send to or from 127.0.0.0/8
there, so the host's own loopback services stay out of their reach. Such
connections reach the container from the bridge's address, 10.77.0.1.

### With buildah or Podman

They build the same Containerfiles, without Legion's checks:

```sh
podman build -t registry.example/shop/pg:15 .
```

Some tips:

- **Keep images small.** Remove what the program does not need at run
  time (compilers, build dependencies, package caches), in the same `RUN`
  step that added it, as above. Smaller images pull faster to every node.
- **Set a user.** `USER` works as in Docker. Legion reads the user and
  its groups from the image's `/etc/passwd` and `/etc/group`.
- **`CMD` and `ENTRYPOINT`** work as in Docker. A Legion pod's `command`
  and `args` replace them, as in Kubernetes.
- **Health checks** in the Containerfile are not used. Give the pod
  probes instead (or, from a compose file, `healthcheck:`, which Legion
  turns into probes).

### Several architectures

Legion runs on amd64 and aarch64 nodes, and picks the entry for its own
architecture from an image index. Build the image on (or for) each
architecture and publish both under one name: `legion local publish`
builds on a host for each architecture and pushes one index of them, and
`legion local manifest push` makes an index of images already built
([RELEASE-RECORD.md](RELEASE-RECORD.md)). With buildah, use `buildah
manifest create` and `buildah manifest push --all`. A single-architecture image runs only on
nodes of that architecture.

## Getting an image to the cluster

### Through a registry

Push the image to any registry that speaks the OCI distribution API:
Docker Hub, GitHub's or GitLab's container registry, Harbor, a cloud
provider's registry, or one you run yourself.

```sh
sudo legion local login -u ci -p "$TOKEN" registry.example
sudo legion local push pg:15 registry.example/shop/pg:15
```

(Or `podman push`, for an image Podman built.)

Then name it in a pod. Each node pulls it the first time it needs it:

```yaml
pod:
  containers:
    - name: db
      image: registry.example/shop/pg:15
```

An image name without a registry means Docker Hub, as in Docker
(`nginx:1.27` is `docker.io/library/nginx:1.27`).

### What a deployment runs

When a Service or Job is deployed, the leading manager asks the registry
what each tag names, once, and every task of that deployment runs that
digest, on whichever node it lands. A tag moved since changes nothing until
the Service is deployed again; scaling it is not a deployment, a restart
is. Every 5 minutes the leader asks again what each Service's tags name,
and one that names another image now is listed under
`status.images.moved`, marked `(tag moved)` by `legion list services` and
said on the Service's page in the console, until a deployment runs it. The
digests are on the Service's status (`legion get service web -n shop`,
under `status.images`), and each task's status says which manifest its node
ran, which for an image of several platforms is the one for that node's.
A rollback runs the digests from before the update, whatever the tags name
now.

So the managers need to reach the registries, with the pod's
`imagePullSecrets`. Until a deployment's images are resolved, no task of
it starts, and its status says why; tasks of the one before keep running.
A reference by digest (`nginx@sha256:...`) and a `localhost/` name are left
as written. Pinning starts once every node runs a Legion that reads pins;
until then, tasks run images by name, as before.

A container's `pullPolicy: never` keeps its image to what each node holds
under that name: no registry is asked, by the managers or the node, and a
node without the image refuses the task.

### From a private registry

Put a Docker login in a Secret of the pod's namespace, in the format
`docker login` writes to `~/.docker/config.json`, and name it in the pod's
`imagePullSecrets`:

```yaml
apiVersion: legion/v1
kind: Secret
metadata: { name: registry-login, namespace: shop }
spec:
  text: |
    {"auths": {"registry.example": {"username": "ci", "password": "..."}}}
---
# in the Service's pod
pod:
  imagePullSecrets: [registry-login]
  containers:
    - name: db
      image: registry.example/shop/pg:15
```

`auth` (base64 of `user:password`) works in place of `username` and
`password`; credential helpers do not. An image pulled with a login is
kept private to the namespaces that pulled it: another namespace pulls it
again, with its own login, and the registry decides.

### From a registry without TLS

Legion reaches registries over HTTPS. An internal one that serves plain
HTTP has to be named on every node, managers included, as the managers
resolve tags and the nodes pull:

```sh
# /etc/default/legion (Debian, Ubuntu) or /etc/sysconfig/legion (Fedora, RHEL)
LEGION_OPTS="... --insecure-registry registry.lan:5000"
```

Then restart the daemon (`sudo systemctl restart legion`).

The flag repeats, one registry each, named as image references name them
(`host[:port]`). Anyone on the network path can read and change what is
pulled from such a registry, logins included, so keep it to networks you
trust.

### Without a registry

Save the image as an OCI archive and load it on each node that may run
it, as root:

```sh
sudo legion local export localhost/pg:15 pg.tar    # on the build machine
sudo legion image load pg.tar --zfs-root tank/legion   # on a node: the daemon's --zfs-root
```

(Or `podman save --format oci-archive -o pg.tar localhost/pg:15`.)

Name such images `localhost/...`, or give their containers
`pullPolicy: never`: Legion never tries to pull those, so a node without the
image fails the task instead of asking a registry. A cluster that can't
reach a registry has to use one of the two, as resolving a tag needs the
registry. The store finds an image by the name it was loaded under, not by
digest, so deploying the loaded image by digest asks a registry too.
(`localhost:5000/...`, with a port, is a registry on that port, and is
pulled as any other.)
Load the image on every node that may run the service, or keep the
service to those nodes with a placement constraint:

```yaml
placement:
  constraints: ["node.labels.images == local"]
```

`legion node label n1 images=local` sets that label. `legion image load`
works beside a running daemon, and `--name` loads the image under
another name than the archive gives.

## Removing images

Nodes remove images nothing has used for an hour, checked every ten
minutes, then any layers no image uses. There is nothing to clean up by
hand.
