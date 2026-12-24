# Installation

hoardDB is two programs. Build them from a clone of the source, or build the Docker
image from the same clone; the server then answers on port `7433`, and
[Getting started](getting-started.md) takes it from there. There is no install
script and no download to unpack: a clone, `make build` and, for Docker, one
`docker build` are the whole install. For the fastest start from a bare machine,
follow the [Quickstart](quickstart.md).

| Program | What it is |
| --- | --- |
| `hoarddb-server` | The database. With no arguments it starts a cluster of one and needs no configuration file. |
| `hoarddb` | The client: an interactive session, a script on standard input, and the `dump`, `restore` and `ingest` commands. |

There is a third program, `hoarddb-mcp`, which serves the ring to an MCP host such as
Claude Code or Cursor through four read-only tools. It is built from the same checkout;
[Use hoardDB from an editor](mcp.md) covers it.

## Supported platforms

| Operating system | Architecture | Server | CLI |
| --- | --- | --- | --- |
| Linux | amd64 (x86-64) | yes | yes |
| Linux | arm64 | yes | yes |
| macOS | amd64 (Intel) | yes | yes |
| macOS | arm64 (Apple silicon) | yes | yes |

The binaries are built with cgo off, so they have no C library dependency and a
Linux binary runs on any distribution of the matching architecture.

Windows is supported through WSL2, using the Linux binaries. The server and the
CLI do not build for native Windows: `GOOS=windows go build ./cmd/server` stops
with `undefined: syscall.O_NOFOLLOW`, because the code opens key, dump and
known-server files with a flag Windows does not have, so there is no `.exe`.

FreeBSD 15.x on amd64 also builds from source: `GOOS=freebsd go build ./cmd/server`
and `GOOS=freebsd go build ./cmd/cli`, and the port's builder ran the session in
[Getting started](getting-started.md) on FreeBSD 15.x on 2026-11-18. We do not
run FreeBSD in CI. Its interactive session is plainer: no line editing, no pager,
a password typed at a prompt is echoed, and `-password` with no value is refused,
so set `HOARDDB_ROOT_PASSWORD` or pass `-password=VALUE` instead. `status` reports
its file-descriptor, mapping and memory ceilings as unavailable there, and the
memtable takes its 128 MiB default because no memory limit can be read.

## Build from source

You need `git`, `make` and Go at the version on the `go` line of `go.mod`, or newer.
[Quickstart, step 1](quickstart.md#1-install-the-tools) shows the commands for a
stock Debian or Ubuntu machine, including the official go.dev download line. If your
Go is older but recent enough to manage toolchains (Go 1.21 or later), the `go`
command downloads the right one the first time you build; it needs network
access once to do so.

Clone the server repository and build in it:

```bash
git clone https://github.com/hoarddb/hoarddb-server
cd hoarddb-server
make build
```

That writes `hoarddb-server` and `hoarddb` into that directory,
with the version and commit stamped in. Without `make`:

```bash
go build -o hoarddb-server ./cmd/server
go build -o hoarddb ./cmd/cli
```

Check what you built:

```bash
./hoarddb-server -v
./hoarddb -v
```

```text
hoarddb-server version=8f479df commit=8f479df build_date=2026-10-03T11:47:07Z protocol=1 state_level=8 state_range=7-8
hoardDB version=8f479df commit=8f479df build_date=2026-10-03T11:47:07Z protocol=1
```

A plain `go build` reports `version=devel`. That is honest, not an error: an
untagged build is not a release.

Put them on your `PATH` if you like:

```bash
sudo mv hoarddb-server hoarddb /usr/local/bin/
```

### Build for another platform

Set `GOOS` and `GOARCH` to the target and build both programs from the root of
the checkout, for example:

```bash
GOOS=linux GOARCH=arm64 go build -o hoarddb-server ./cmd/server
GOOS=linux GOARCH=arm64 go build -o hoarddb ./cmd/cli
```

The four build targets are `linux/amd64`, `linux/arm64`, `darwin/amd64` and
`darwin/arm64`; `GOOS=darwin GOARCH=arm64` builds the macOS one the same way. It
does not compile for native Windows (see above): use WSL2.

## Start it

```bash
./hoarddb-server
```

With no configuration it creates `./data` in the working directory, generates a
self-signed certificate, creates the root user (asking for its password twice on a
terminal; only a salted record that cannot log in by itself is stored), and
listens on `127.0.0.1:7433` for clients and `127.0.0.1:4433` for its peers. That is this machine only: nothing
on the network can reach it. To accept clients from other machines set
`HOARDDB_TCP_LISTEN=0.0.0.0:7433`; to run a cluster across machines set
`HOARDDB_LISTEN` to each node's own address ([Security](security.md#opening-a-node-to-other-machines)).
Started without a terminal (a service manager, a script, a container), it does
not make a password up: it refuses to start, writes nothing to `./data`, and tells
you to set one. Give it the password for that first start only:

```bash
HOARDDB_ROOT_PASSWORD='<your password, at least 12 characters>' ./hoarddb-server
```

The password must be at least 12 characters (`HOARDDB_PASSWORD_MIN_LENGTH`).
In another terminal:

```bash
./hoarddb -insecure -user admin -password
```

A bare `-password` asks for the root password on the terminal. `-insecure` skips certificate verification and is for a server you started
yourself on the same machine. [Security](security.md) shows the other way.

## Run it in Docker

The image runs as an unprivileged user (uid 1000) on a supported, minimal base
and refuses its first start without a root password. No image is published to a
registry: you build it yourself, from a clone, in the directory that holds the
Dockerfile (the root of the checkout):

<!-- first-five: run docker-build -->
<!-- first-five: sub "docker build -t hoarddb" => "docker build --pull --no-cache -t ${FIRST_FIVE_IMAGE}" -->
```bash
docker build -t hoarddb .
```

The first build pulls the Go and Alpine base images and compiles both programs;
allow a minute or two.

Start it in the background, with a name, a volume for the data and the client port
published on this machine only:

<!-- first-five: run docker-run -->
<!-- first-five: sub "--name hoarddb" => "--name ${FIRST_FIVE_CONTAINER}" -->
<!-- first-five: sub "'<your password, at least 12 characters>'" => "\"${FIRST_FIVE_PASSWORD}\"" -->
<!-- first-five: sub "hoarddb-data:/data" => "${FIRST_FIVE_VOLUME}:/data" -->
<!-- first-five: sub "7433:7433 hoarddb" => "7433:7433 ${FIRST_FIVE_IMAGE}" -->
```bash
docker run -d --name hoarddb -e HOARDDB_ROOT_PASSWORD='<your password, at least 12 characters>' -v hoarddb-data:/data -p 127.0.0.1:7433:7433 hoarddb
```

The volume keeps `/data` when the container is removed. The image carries the
`hoarddb` client, so connect from inside the container; type the root password at
the prompt:

<!-- first-five: run docker-connect -->
<!-- first-five: sub "-it hoarddb hoarddb" => "-it ${FIRST_FIVE_CONTAINER} hoarddb" -->
<!-- first-five: expect "Authenticated as admin" -->
```bash
docker exec -it hoarddb hoarddb -insecure -user admin -password
```

From the prompt, [Quickstart step 6](quickstart.md#6-create-a-database-a-bucket-and-a-document)
onwards applies unchanged. `docker stop hoarddb` stops the server and
`docker rm hoarddb` removes the container; add `docker volume rm hoarddb-data` to
delete the data as well.

Only `7433`, the client port, needs publishing. The port other nodes use (`4433`,
the cluster listener) stays unpublished unless a node outside your Docker network must reach this
one; then publish it on an address you choose.

**The image serves metrics, on every interface inside its own namespace.** A
binary started with no arguments listens on `127.0.0.1:9433`, which a
container's `-p` cannot reach, so the image sets
`HOARDDB_METRICS_LISTEN=0.0.0.0:9433`. The image does not `EXPOSE` that port.
Nothing outside the container reaches it until you publish the port, and the
endpoint has no authentication (see
[Metrics exposure](security.md#metrics-exposure)):

```bash
# only this machine's loopback can scrape it
docker run -e HOARDDB_ROOT_PASSWORD='<your password>' -p 127.0.0.1:7433:7433 -p 127.0.0.1:9433:9433 hoarddb
# or turn the endpoint off
docker run -e HOARDDB_ROOT_PASSWORD='<your password>' -e HOARDDB_METRICS_ENABLED=false -p 127.0.0.1:7433:7433 hoarddb
```

Publishing `-p 9433:9433` instead exposes the unauthenticated endpoint on every
interface of this host.

The example three-node `docker-compose.yml` starts a ring: `node1` starts the
cluster, `node2` and `node3` wait to be joined, and every node's key is created before
the first start. Read the key ids with `docker compose exec node1 cat /pki/fingerprints`,
then run `join node2@node2:4433 --key-id SHA256:<node2's key id>` and
`join node3@node3:4433 --key-id SHA256:<node3's key id>` on `node1` to form it
([Configuration](configuration.md#cluster-mode)). It sets copies on the database, not with `HOARDDB_REPLICATION_FACTOR`, and follows the same rules. It publishes
the client ports on `127.0.0.1` only (`7433`, `7434`, `7435`) and keeps the
cluster port on the compose network. It hands the root password to the nodes as
a file (`HOARDDB_ROOT_PASSWORD_FILE`), not as an environment variable, so it does
not show in `docker inspect`, and each node gets only its own private key. Set
`HOARDDB_ROOT_PASSWORD` on the host before `docker compose up`. The compose
file's CLI example uses `--insecure` because the nodes' certificates are
self-signed; against your own nodes, pin one with `-fingerprint`
(see [Security](security.md#trusting-a-server-from-the-cli)).

The optional `proxy` profile puts every client behind one address, so the
per-address limits (the failed-login lockout and the 64-connection cap) are
shared by everyone using it. Connect to the node ports directly when more than a
few clients share the cluster.

### How much memory and CPU to give a container

Start each node, alone or in a cluster, with **1 GiB of memory and 1 CPU**:

```bash
docker run -d --name hoarddb --memory 1g --cpus 1 -e HOARDDB_ROOT_PASSWORD='<your password, at least 12 characters>' -v hoarddb-data:/data -p 127.0.0.1:7433:7433 hoarddb
```

The example `docker-compose.yml` sets the same limit on each of its three nodes.

- **Memory runs out before CPU does.** The server reads the container's memory
  limit at start and sizes itself from it: the Go runtime's soft limit (75% of
  it, logged as `go_memory_limit`; set `GOMEMLIMIT` to choose another), the
  write buffer and the block cache ([Limits](limits.md#the-memtable)). Give a
  node enough memory for its data and write-ahead log.
- **A smaller container is for trying hoardDB, not for data you need.** At too
  small a limit the kernel kills the node while clients load it. Use a larger
  limit for anything you mean to keep.
- **Half a CPU works**, more slowly. The heavy work of a load is writing to disk.

Signs a node has outgrown its size, in the order they usually show up:

- the metric `hoarddb_node_capacity_ratio{resource="memory"}` stays near 0.8 or
  above ([Configuration](configuration.md), metrics table), and `docker stats` shows
  the container's memory at its limit;
- the server's CPU climbs while the work it does stays the same: the Go garbage
  collector is running almost continuously to stay under the limit;
- `docker inspect --format '{{.State.OOMKilled}}' hoarddb` prints `true`, or
  `docker ps -a` shows the container exited with code 137.

Give it more memory first (double it, then double it again). The write buffer is
chosen once, when a node's store is created, so only a new node given a larger
memory limit starts with a larger one ([Limits](limits.md#the-memtable)). Restart
the container after changing its limit: the server reads the limit only when it
starts.

## Upgrading

Read [Compatibility and versions](compatibility.md) before you upgrade a
node that holds data you care about. In short: back up the whole data directory
first; upgrade one release at a time and one node at a time (the new build reads
the previous release's data directory, and mixed builds are supported only during
the upgrade), then turn the new version on with `status upgrade` and
`finalize to <n>` ([Upgrade a cluster and turn on a new version](cluster-upgrade.md)).
After the finalize there is no per-node rollback: the way back is the copy of every
data directory taken before the upgrade, restored on every node. From 1.2 and 1.1
there is no in-place upgrade; [Compatibility](compatibility.md#upgrading) gives the
dump-and-restore path. A 1.3 node that ran without a cluster (every 1.3 node started with no
settings) also [moves by a dump and a restore](backup-restore.md#move-a-node-that-ran-without-a-cluster).

## If it does not start

- **`bind: address already in use`** — something else holds `7433` (or `4433`).
  Stop it, or set `HOARDDB_TCP_LISTEN` (or `HOARDDB_LISTEN`) to another address.
- **A client on another machine gets "connection refused"** — the server
  listens on `127.0.0.1` unless told otherwise. Set
  `HOARDDB_TCP_LISTEN=0.0.0.0:7433` (or one interface's address) and restart.
  The start-up log says which addresses the node is listening on.
- **The server refuses to start and names `HOARDDB_LISTEN`** — it has seeds on
  other machines but is still listening on loopback, so its peers could not reach
  it. Set `HOARDDB_LISTEN` to this node's own address, for example
  `192.0.2.1:4433`.
- **The CLI says the server is not trusted** — it refuses and prints
  `The CLI trusts no server by default. Pass -fingerprint SHA256:<hex> (the server prints it when it starts), or run 'hoarddb fingerprint <data_dir>/keys/server.crt' on the server's host, or -insecure for a node you started yourself on this machine`.
  Pass `-fingerprint` with the value the server printed, run
  `hoarddb fingerprint <data_dir>/keys/server.crt` on the server's host, or pass
  `-insecure` for a local server. See [Security](security.md).
- **The CLI says no credentials** — it was given no user and password. Pass
  `-user admin -password` (a bare `-password` asks for it), or set
  `HOARDDB_ROOT_USER` and `HOARDDB_ROOT_PASSWORD`. The server does not keep the
  root password anywhere the CLI could read it: only a salted record that cannot log in by itself is stored.
- **A container or a node with `HOARDDB_REQUIRE_ROOT_PASSWORD=true` will not
  start, naming `HOARDDB_ROOT_PASSWORD`** — set it (or
  `HOARDDB_ROOT_PASSWORD_FILE`) for the first start:
  `docker run -e HOARDDB_ROOT_PASSWORD='<your password, at least 12 characters>' ...`.
