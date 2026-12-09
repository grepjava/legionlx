# Examples

Linux applications on Legion, each with a Compose file and a `Containerfile`
that can be built natively with `legion build` (via `crun`) or run directly
from standard Linux OCI images by setting `IMAGE`.

The Debian-based recipes (`static-site`, `redis`) build on
[base](base/Containerfile) (`debian:bookworm-slim` with `ca-certificates` and
`curl`). Build it first, once; rebuilding it and the recipes patches them all:

```sh
legion build -t examples/base:latest examples/base
legion build -t examples/nginx:1 examples/static-site
legion local export examples/nginx:1 /var/tmp/nginx.oci.tar
legion image load /var/tmp/nginx.oci.tar     # on each node
legion stack deploy site -c examples/static-site/compose.yaml
```

Each is also available as a built-in template in the web console (**Templates**
-> **Use**).

| Example | What it shows | Check |
|---|---|---|
| [postgres](postgres/compose.yaml) | PostgreSQL 17, its data on a Volume initialized by an init container, superuser password from a Secret (`POSTGRES_PASSWORD`) | `legion exec postgres -n <ns> -- env PGPASSWORD=... psql -h 127.0.0.1 -U postgres` |
| [mysql](mysql/compose.yaml) | MySQL 8.4, its data on a Volume initialized by an init container, root password from a Secret (`MYSQL_PASSWORD`) | `legion exec mysql -n <ns> -- env MYSQL_PWD=... mysql -h 127.0.0.1 -u root -e "SELECT 1"` |
| [mariadb](mariadb/compose.yaml) | MariaDB 11.4 LTS, its data on a Volume initialized by an init container, root password from a Secret (`MARIADB_PASSWORD`) | `legion exec mariadb -n <ns> -- env MYSQL_PWD=... mariadb -h 127.0.0.1 -u root -e "SELECT 1"` |
| [redis](redis/compose.yaml) | Redis, its data on a Volume (append-only), reachable as `redis` | `legion exec redis -n <ns> -- redis-cli ping` |
| [static-site](static-site/compose.yaml) | nginx, two tasks behind a VIP, page and config from Configs, health check, cgroups v2 memory and PID limits | `curl -fsS http://<any node>:30081/` |
| [node](node/compose.yaml) | Node.js 22, two tasks of an HTTP server whose code comes from a Config | `curl -fsS http://<any node>:30083/` |
| [python](python/compose.yaml) | Python 3.12, two tasks of an HTTP server whose code comes from a Config | `curl -fsS http://<any node>:30084/` |
| [counter](counter/compose.yaml) | Redis on a Volume + two Python HTTP tasks incrementing a shared counter; data moves with `legion volume move` | `curl -fsS http://<any node>:30082/` answers `hits <n>` |

[console-plugin](console-plugin/plugin.yaml) adds a custom page to the web
console sidebar listing the namespace's Services and ready tasks
(`legion apply -f examples/console-plugin/plugin.yaml`).
