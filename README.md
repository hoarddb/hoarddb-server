# hoardDB

hoardDB is a distributed database: storage shaped by how you access your data. You pick the store that matches how you access it, and every user, order or device keeps its own queues, maps and stacks.

A bucket declares fields, and a field can be a store. Each document gets its own: `User.Purchases` is that user's own queue. You always choose the structure; hoardDB never picks one for you.

- This repository holds the server, `hoarddb-server`, and the command-line tool, `hoarddb`.
- Nodes form a ring and share the buckets between them.
- Licensed under the Business Source License 1.1. See [LICENSE](LICENSE).

## Quickstart

You need Go 1.26.9 or later (`go version`). A Go that manages toolchains downloads the right one on the first build.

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

| Field type | What it is | Reads back |
|---|---|---|
| `fifoStore` | a queue | the oldest element first |
| `lifoStore` | a stack | the newest element first |
| `hashStore` | a map | an element by its key |
| `btreeStore` | an ordered map | elements in key order |
| `heapStore` | a priority queue | elements by priority |
| `blobStore` | large values and files | its count |

In a session, `help types` lists the calls each store takes. [Store types](docs/store-types.md) has the details.

## What it does

- **HQL**, a statement language with a verb for each store: `push`, `pop`, `peek`, `claim`, `ack`, `put`, `get` and more. `help` lists every statement.
- **Batches** of up to 255 writes in one request. A batch is not a transaction.
- **TLS** on every connection. The server makes a self-signed certificate on its first start, and clients pin its fingerprint.
- **Logins** are always required, with roles and grants per database.
- **A cluster** grows one node at a time with `join`. [Add a node](docs/cluster-add-a-node.md) has the steps.
- **Copies per database:** one by default. `create database app { replication_factor: 2 }` keeps two, and `alter database app { replication_factor: 2 }` raises the count later. [Replication](docs/replication.md) says what a copy promises.
- **Backups:** `hoarddb dump` and `hoarddb restore`. See [Backup and restore](docs/backup-restore.md).
- **Loading data:** `hoarddb ingest users.bson --into app.users` loads a BSON file into a bucket.
- **Metrics** for Prometheus on `127.0.0.1:9433`, on by default. See [Monitoring](docs/monitoring.md).

BSON is the wire format because many developers already know it. It is not a compatibility claim.

## Drivers

Each driver has its own repository under [github.com/hoarddb](https://github.com/hoarddb), licensed under Apache-2.0:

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

## Licence

The server is licensed under the Business Source License 1.1. See [LICENSE](LICENSE) for the full text and its parameters.
