# Images for Legion

Legion runs containers from OCI images, the same format Docker and
Kubernetes use. You build images with `legion build` (part of `legion
local`, which was the separate tool jailer), or with the usual tools,
push them to a registry or copy them to the nodes, and Legion pulls or
loads them. This guide covers where to get FreeBSD
images, how to build your own, how to get them onto a cluster, and what
to expect from Linux images.

## What Legion runs

- **FreeBSD images** run natively: each container is a jail whose root
  file system is the image (DESIGN.md §6.1).
- **Linux images** run on nodes started with `legion daemon --linux`,
  through FreeBSD's Linux compatibility layer. That is not a Linux kernel;
  see [Linux images](#linux-images) below.

When an image is published for several systems, Legion takes the
`freebsd/<arch>` entry first, then `linux/<arch>` on a node started with
`--linux`. Images for any other system are refused.

## Base images

FreeBSD publishes official base images on Docker Hub. The ones Legion's
own tests use:

| Image | What is in it | Use it for |
|---|---|---|
| `docker.io/freebsd/freebsd-runtime:15.1` | A minimal userland: shared libraries, `sh` and basic tools | Small images for programs you copy in |
| `docker.io/freebsd/freebsd-notoolchain:15.1` | The base system without compilers, with `pkg` | Installing packages with `pkg install` |

Match the base image's release to the nodes' FreeBSD release or an older
one: a jail shares the host's kernel, and programs built for a newer
release may not run on an older kernel.

### Legion's native base and recipes

`examples/base` builds Legion's own base: FreeBSD's runtime image with
`pkg` added, 35 MiB on disk against the notoolchain image's 73. Recipes
build on it, each installing one stack from FreeBSD's packages:

| Recipe | Image | What it runs |
|---|---|---|
| `examples/postgres` | `examples/postgres:17` | PostgreSQL 17, its data on a Volume, its password from a Secret |
| `examples/redis` | `examples/redis:1` | Redis, its data on a Volume |
| `examples/static-site` | `examples/nginx:1` | nginx serving a page from Configs |
| `examples/node` | `examples/node:24` | Node.js 24, for an app built FROM it |
| `examples/python` | `examples/python:3` | Python 3, for an app built FROM it |

Build the base first, then a recipe; each takes `--build-arg
BASE=<ref>` for a base pushed to a registry:

```sh
legion build -t examples/base:15.1 examples/base
legion build -t examples/postgres:17 examples/postgres
```

Every recipe is also a template in the console (Templates, then Use),
and a compose file for `legion stack deploy`. To patch them all, rebuild
the base (it takes FreeBSD's newest runtime image), then the recipes:
`pkg install` in each fetches the packages' newest versions.

A Service running a Linux image says so: `status.linuxImages` names each
one with the recipe that runs the same from FreeBSD's packages, `legion
list services` marks it `(Linux; native: <recipe>)`, and the console's
Service page links to the recipe's template.

## Building a FreeBSD image

Build with `legion build`, on a FreeBSD machine with Legion installed.
It needs nothing but the base system: no buildah, Podman or Docker.
Building does not need a running Legion node, and is best done on a
build machine or in CI rather than on a node. The rest of the local
tools are under `legion local` (`legion local build` is the same as
`legion build`); `legion build vm` builds a VM image.

A Containerfile is written as for Docker (`legion local init` writes one for a
Rust, Go, Node, Python or C project, or one that installs packages).
This one, from Legion's stateful-service test
(`crates/legion/tests/stateful/Containerfile`), installs PostgreSQL and
removes what the server does not need at run time:

```dockerfile
FROM docker.io/freebsd/freebsd-notoolchain:15.1
RUN env ASSUME_ALWAYS_YES=yes pkg bootstrap -f >/dev/null \
 && env ASSUME_ALWAYS_YES=yes pkg install -y postgresql17-server >/dev/null \
 && pkg delete -fy llvm19 python312 perl5 >/dev/null \
 && rm -f /usr/local/lib/postgresql/llvmjit* \
 && pkg clean -ay >/dev/null && rm -rf /var/db/pkg/repos /var/cache/pkg/*
USER postgres
```

Build it and try it, as root, since `RUN` steps and test runs are jails:

```sh
doas legion build --strict -t pg:17 .
doas legion local run pg:17         # in a jail set up as Legion sets one up
```

The build checks the image against what Legion runs: that the `USER` is in
the image's `/etc/passwd`, that the entrypoint exists and is executable,
and that the stop signal is one Legion knows. It warns about `pkg`
caches left in the image and Containerfile settings Legion ignores.
`--strict` fails the build when a check fails; `legion local check` runs the
checks alone, on a Containerfile or an image. A rebuild reuses the `RUN`
steps whose inputs did not change.

`legion local` keeps its images and containers apart from a node's: in
`/var/lib/legion-local` as root (`~/.local/share/legion-local` otherwise)
and, with ZFS, under `zroot/legion-local` (`--state-dir`, `--zfs-root`
and `--no-zfs`, or `LEGION_LOCAL_STATE_DIR`, `LEGION_LOCAL_ZFS_ROOT` and
`LEGION_LOCAL_NO_ZFS`, choose otherwise). `--vnet` puts a container on
its own bridge, `legionlocal0` on 10.77.0.0/16 (`--pod-subnet`), and `-p`
publishes its ports through pf, which needs `/etc/pf.conf` to call its
anchors:

```
nat-anchor "legion-local/*"
rdr-anchor "legion-local/*"
anchor "legion-local/*"
```

A host that ran jailer, which `legion local` was before it was merged
into Legion, has its state moved from `/var/db/jailer` (or
`~/.local/share/jailer`) and `zroot/jailer` on first use, when no
`--state-dir` or `--zfs-root` is given. While jailer's state still holds
containers it is left alone: remove them with jailer (its repository is
archived, and has no releases after the merge), or keep using it with
`--state-dir`.

### With buildah or Podman

They build the same Containerfiles (`pkg install buildah` or
`pkg install podman`), without Legion's checks:

```sh
podman build --network host -t registry.example/shop/pg:17 .
```

`--network host` gives the `RUN` steps the host's network, which `pkg`
needs to fetch packages.

Some tips:

- **Keep images small.** Remove what the program does not need at run
  time (compilers, scripting languages pulled in as build dependencies,
  `pkg`'s caches), in the same `RUN` step that added it, as above.
  Smaller images pull faster to every node.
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
doas legion local login -u ci -p "$TOKEN" registry.example
doas legion local push pg:17 registry.example/shop/pg:17
```

(Or `podman push`, for an image Podman built.)

Then name it in a pod. Each node pulls it the first time it needs it:

```yaml
pod:
  containers:
    - name: db
      image: registry.example/shop/pg:17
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
      image: registry.example/shop/pg:17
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
sysrc legion_args+=" --insecure-registry registry.lan:5000"
```

The flag repeats, one registry each, named as image references name them
(`host[:port]`). Anyone on the network path can read and change what is
pulled from such a registry, logins included, so keep it to networks you
trust.

### Without a registry

Save the image as an OCI archive and load it on each node that may run
it, as root:

```sh
doas legion local export localhost/pg:17 pg.tar    # on the build machine
legion image load pg.tar --zfs-root zroot/legion   # on a node: the daemon's --zfs-root
```

(Or `podman save --format oci-archive -o pg.tar localhost/pg:17`.)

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

## Linux images

A node started with `legion daemon --linux` also runs Linux images, such
as `alpine` and `debian` from Docker Hub, through FreeBSD's Linux
compatibility layer (linux(4)). Both musl and glibc programs run; Legion
gives such containers `/proc`, `/sys`, `/dev/fd` and `/dev/shm` as Linux
programs expect them.

In a cluster where only some nodes run Linux images, ask for them:

```yaml
placement:
  constraints: ["node.platform.linux == true"]
```

Many Linux images run unchanged. These do not:

- **Images that need Linux kernel features FreeBSD's layer does not
  provide:** namespaces, cgroups, seccomp, io_uring, eBPF. Images that
  run containers or sandboxes of their own (Docker-in-Docker, some
  browsers, some build tools) are among them.
- **Programs that read Linux-only files under `/proc` or `/sys`**, for
  example some monitoring agents, may fail or report wrong values.

If a program is in FreeBSD's ports, a FreeBSD image is the better choice:
it runs natively, without the compatibility layer. For PostgreSQL, Redis,
nginx, Node.js and Python, the recipes above are ready-made; a Service
running one of those as a Linux image is pointed to its recipe.

## Removing images

Nodes remove images nothing has used for an hour, checked every ten
minutes, then any layers no image uses. There is nothing to clean up by
hand.
