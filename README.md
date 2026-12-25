# hoardDB

hoardDB is a distributed database: storage shaped by how you access your data. You pick the store that matches how you access it, and every user, order or device keeps its own queues, maps and stacks.

A bucket declares fields, and a field can be a store. Each document gets its own: `User.Purchases` is that user's own queue. You always choose the structure; hoardDB never picks one for you.

- This repository holds the server, `hoarddb-server`, and the command-line tool, `hoarddb`.
- Nodes form a ring and share the buckets between them.
- Licensed under the Business Source License 1.1. See [LICENSE](LICENSE).

## hoardDB is in beta

Releases today are **-CURRENT**. A new release may stop working with older servers, tools, drivers, dump files or data directories. You may have to load your data again from your own copy, so don't make hoardDB the only place you keep it. Read the release notes before you upgrade.

We plan to offer **-STABLE** releases that stay backwards compatible. There are none yet. To make one, we'll freeze a release, work out compatibility, and publish it as -STABLE, while new work carries on as -CURRENT.

## Quickstart

You need Go at the version on the `go` line of `go.mod` or newer (`go version`). A Go that manages toolchains downloads the right one on the first build.

1. Build both programs, in the directory that holds `go.mod`. `make build` writes `hoarddb-server` and `hoarddb` there and stamps the version into them (a plain `go build` works too, but the programs then report `devel`):

```bash
make build
```

2. Start the server. It needs no configuration. On its first start it asks you to choose a root password:

```bash
./hoarddb-server
```

With no terminal, give the password in the environment instead: `HOARDDB_ROOT_PASSWORD='choose-a-long-password' ./hoarddb-server`.

3. In a second terminal, connect as `admin`. `-password` asks for the password you chose:

```bash
./hoarddb -insecure -user admin -password
```

`-insecure` skips the check of the server's key. Use it only for a server on your own machine; elsewhere, pass `-fingerprint` with the `SHA256:...` value the server logs when it starts.

4. Make a database and a bucket, then write and read:

```text
[h]oardDB> create database app
[h]oardDB> use app
[h]oardDB [app]> create bucket User { Name string, Photos lifoStore }
[h]oardDB [app]> db.User.insert({_id_: "ada", Name: "Ada"})
[h]oardDB [app]> db.User["ada"].Photos.push({File: "beach.jpg"})
[h]oardDB [app]> db.User["ada"].Photos.peek()
{"File": "beach.jpg"}
```

`Photos` is a stack (`lifoStore`) that every `User` document carries for itself. [Getting started](docs/getting-started.md) shows the same steps with every line of output.

## The stores

| Field type | What it is | Reads back | Runs from the shell |
|---|---|---|---|
| `fifoStore` | a queue | the oldest element first | `push`, `pop`, `peek`, `claim`, `ack` and more |
| `lifoStore` | a stack | the newest element first | `push`, `pop`, `peek`, `claim`, `ack` and more |
| `hashStore` | a map | an element by its key | `put`, `get`, `take`, `inc` and more |
| `btreeStore` | an ordered map | elements in key order | `put`, `get`, `take`, `inc` and more |
| `heapStore` | a priority queue | elements by priority | `peek`, `pop`, `list`, `count`; no `push` (the Go driver's `Bucket.PushHeap` pushes) or `take` |
| `blobStore` | large values and files | its count | `count` only |

Two stores do not run every verb from the shell: a `heapStore` has no `push` or `take` statement (the Go driver's `Bucket.PushHeap` pushes), and a `blobStore` answers `count` only. In a session, `help types` lists the calls each store takes. [Store types](docs/store-types.md) has the details.

## What it does

- **HQL**, a statement language with queries and per-store verbs: `push`, `pop`, `peek`, `claim`, `ack`, `put`, `get` and more. Two stores are limited in the shell: `heapStore` has no `push` (push through the Go driver's `PushHeap`) or `take`, and `blobStore` answers `count` only. `help` lists every statement.
- **Batches** of up to 255 writes in one request. A batch is not a transaction.
- **TLS** on every connection. The server makes a self-signed certificate on its first start, and clients pin its fingerprint.
- **Logins** are always required, with roles and grants per database; the password never crosses the wire. See [Security](docs/security.md).
- **A cluster** grows one node at a time with `join <node>@<host:port> --key-id <key id>`, the key id the node prints at start. After every member runs the new build, `status upgrade` shows what each can run and `finalize to <n>` turns the version on. See [Add a node](docs/cluster-add-a-node.md) and [Upgrade a cluster](docs/cluster-upgrade.md).
- **Copies per database:** one by default. `create database app { replication_factor: 2 }` keeps two, and `alter database app { replication_factor: 2 }` raises the count later. [Replication](docs/replication.md) says what a copy promises.
- **Memory and buffered databases:** `create database cache { replication_factor: 1, storage: memory }` keeps one copy in memory, emptied by a restart. `create database app { replication_factor: 1, durability: buffered }` answers a write before it reaches disk, and a power cut can lose what has not been flushed. See [Durability](docs/durability.md).
- **Backups:** `hoarddb dump` and `hoarddb restore`. See [Backup and restore](docs/backup-restore.md).
- **Loading data:** `hoarddb ingest users.bson --into app.users` loads a BSON file or JSON Lines into a bucket. `hoarddb plan` suggests a design from a dump, a model or a SQL schema, and `hoarddb seed` loads the example data. See [Ingest](docs/ingest.md) and [Plan](docs/plan.md).
- **Scripts:** `hoarddb -insecure -c 'show databases'` runs statements and exits; `-f` runs a file and `--json` prints one JSON object per statement. See [Scripting](docs/scripting.md).
- **MCP:** `hoarddb-mcp` serves the ring to an editor such as Claude Code or Cursor with four read-only tools. See [Use hoardDB from an editor](docs/mcp.md).
- **Metrics** for Prometheus on `127.0.0.1:9433`, on by default. See [Monitoring](docs/monitoring.md).

BSON is the wire format because many developers already know it. It is not a compatibility claim.

## Drivers

Each driver has its own repository under [github.com/hoarddb](https://github.com/hoarddb), licensed under Apache-2.0. The Go driver is published at v0.6.0; the Node.js and Python drivers are pre-release in their own repositories, not on npm or PyPI:

- [hoarddb-go](https://github.com/hoarddb/hoarddb-go) for Go.
- [hoarddb-node](https://github.com/hoarddb/hoarddb-node) for Node.js.
- [hoarddb-python](https://github.com/hoarddb/hoarddb-python) for Python.

## Build and test

```bash
make build            # hoarddb-server and hoarddb, with the version stamped in
make test             # the test suite
make lint             # gofmt, go vet, the tests and golangci-lint
```

`make lint` downloads its pinned `golangci-lint` into `.ci-tools/` on first use, so it needs the network once. [CONTRIBUTING.md](CONTRIBUTING.md) has the rest.

## Documentation

| Page | Covers |
|---|---|
| [Getting started](docs/getting-started.md) | build, first run, first bucket |
| [Store types](docs/store-types.md) | the stores and when to use each |
| [Configuration](docs/configuration.md) | settings, TLS, logging, clusters |
| [Limits](docs/limits.md) | sizes and counts, and how to change them |
| [Replication](docs/replication.md) | copies across nodes |
| [Add a node](docs/cluster-add-a-node.md) | join a node and follow it |
| [Backup and restore](docs/backup-restore.md) | `dump` and `restore` |
| [Compatibility](docs/compatibility.md) | versions and upgrades |
| [HQL](docs/hql-spec.md) | every statement |
| [All user docs](docs/README.md) | every page in docs/user |

## Licence

The server is licensed under the Business Source License 1.1. See [LICENSE](LICENSE) for the full text and its parameters.
