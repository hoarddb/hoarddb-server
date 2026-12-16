# hoardDB documentation

hoardDB is storage shaped by how you access your data. You pick the store that
matches how you access it, and every user, order or device keeps its own queues, maps and files.
There are six stores (FIFO, LIFO, hash, btree, heap and blob). A bucket declares
its fields, a field can be a store of any of the six types, and each document
gets its own.

You always choose the structure: `user.Purchases` is that user's own queue, and
hoardDB never picks one for you. A social network holds a person's feed, friends
and photos this way, and so can an order (its lines and events), a device (its
readings) or a session (its history).

Every node is a cluster member, and one node on its own is a cluster of one.

Start with [Installation](installation.md), then [Getting started](getting-started.md). The
sidebar lists every page.

## Start here

| Page | Use it for |
| --- | --- |
| [Installation](installation.md) | The server and the CLI on a machine, built from source |
| [Quickstart](quickstart.md) | Build to stored document, every command shown |
| [Getting started](getting-started.md) | A running server and a working bucket, with transcripts |
| [Data types](data-types.md) | The type words, and how to write a date, a decimal or a uuid |
| [Store types](store-types.md) | Choosing an engine for an access pattern |
| [Example: large file stores](large-files.md) | Tracking files that stay on your own storage |
| [How-to: from your schema to hoardDB](howto.md) | A relational, document or in-memory layout turned into buckets and stores |
| [How-to: agent memory](howto-agent-memory.md) | Sessions, scratch state, task queues and per-user memories |
| [How-to: chat rooms](howto-chat.md) | Rooms, members on both sides, a newest-first message list |
| [How-to: a ledger](howto-ledger.md) | Accounts with expenses and invoices under them, and their sums |
| [How-to: a social network](howto-social.md) | Feeds, followers on both sides, posts with comments and likes, fan-out |
| [How-to: a video library](howto-video.md) | Files on your storage, with owner, path, counters, comments and viewer progress here |
| [HQL reference](hql-spec.md) | The statement families, and `help all` for the whole list |
| [Machine-readable help](ai-help.md) | Every statement as JSON, for a tool or an agent |
| [hoardDB for an agent](ai/agent-guide.md) | The start, connect, write and read loop to copy, with the exact failure messages |
| [Use hoardDB from an editor](mcp.md) | A reader account, `mcp.json` for Claude Code and Cursor, and the four read-only tools |
| [Indexes](indexes.md) | A lookup that does not scan, and documents that expire |
| [Default settings](defaults.md) | Every setting at its value when you set nothing |
| [Configuration](configuration.md) | One key, its default and its failure mode |
| [Add a node to a cluster](cluster-add-a-node.md) | One more node in a running cluster, or a join that was refused |
| [Upgrade a cluster](cluster-upgrade.md) | Every node runs the new build; see what each member can run and turn its features on |
| [User management](user-management.md) | Creating a user, granting a role, disabling one |
| [Limitations](limitations.md) | What hoardDB does not do, before you design around it |
| [Limits](limits.md) | The largest document, blob and frame, the memtable, connections, and what bounds the bucket count |
| [Security](security.md) | What to expose, how clients trust a server, encryption, and reporting a vulnerability |
| [Monitoring](monitoring.md) | The metrics endpoint and its probes, the ring series, and an alert for each |
| [Compatibility and versions](compatibility.md) | Upgrading, mixing builds, and what stays stable |
| [Replication](replication.md) | How the ring keeps copies across nodes |
| [Durability](durability.md) | Buffered databases for a fast load, what a crash can lose, and the confirmation that ends one |
| [Backup and restore](backup-restore.md) | A `dump`/`restore` drill, what it guarantees and what it carries |
| [Scripting](scripting.md) | `-c`, `-f` and `--json`: statements without a terminal, one JSON object each, the exit codes |
| [Scripting](scripting.md) | `-c`, `-f` and `--json`: statements without a terminal, one JSON object each, the exit codes |
| [Load a file](ingest.md) | A BSON or JSON Lines file, or a directory of .bson files, into a bucket, with progress and a resume |
| [Let hoardDB suggest a design](plan.md) | A dump of your data, or a description of what you store, turned into a starting design |

## Five minutes

Start a server. With no configuration it creates `./data` in the working
directory:

```
hoarddb-server
```

On a first start from a terminal it asks you to choose the root password, twice.
It must be at least 12 characters. Started with no terminal (from a script or a
service manager) it cannot ask, so set `HOARDDB_ROOT_PASSWORD` before that start.
Only the password's hash is kept, in the cluster's state under `./data/ring`, and
the password is never printed.

To change that credential later, log in and run `alter user admin password`; see
[User management](user-management.md#keep-two-administrators).

The server generates a self-signed certificate and listens on `127.0.0.1:7433`
for drivers and the CLI. Node-to-node traffic uses a separate port, which
matters once you run a second node ([configuration.md](configuration.md#cluster-mode)).

Connect and use it. The CLI is a REPL: it opens a session, authenticates, and
takes JavaScript-like statements. A bare `-password` asks for the password on
the terminal, so it never shows in `ps`:

```
hoarddb -insecure -user admin -password
```

```
[h]oardDB> create database app
OK  created database app (replication factor 1, this node's default)
Next: use app
Then: create bucket <name> { Name string, Purchases fifoStore }   (declare every field)
[h]oardDB> use app
Switched to database 'app'
[h]oardDB [app]> create bucket User { Name string, Photos lifoStore }
OK  created bucket app.User (2 fields)
Fields: Name string, Photos lifoStore
[h]oardDB [app]> db.User.insert({_id_: "ada", Name: "Ada"})
OK  id=ada
[h]oardDB [app]> db.User["ada"].Photos.push({File: "beach.jpg"})
OK  pushed: Photos now holds 1 element
[h]oardDB [app]> db.User["ada"].Photos.peek()
{"File": "beach.jpg"}
```

`help` in the REPL is a quick start, and `help all` lists every statement.
Statements end with an optional semicolon. There are no comments in the language.

`-insecure` skips certificate verification and is for a local server you started
yourself. Against any other host, pass `-fingerprint SHA256:<hex>` with the
fingerprint the server printed instead.

## Writing a client

The Go driver is [`github.com/hoarddb/hoarddb-go`](https://github.com/hoarddb/hoarddb-go):
`go get github.com/hoarddb/hoarddb-go` and use its package `ring`. Its README starts with a
working program.

To write a driver in another language, start from the handbook in the `handbook/` directory of
[hoarddb-go](https://github.com/hoarddb/hoarddb-go). It holds what a driver
is built from: the wire
protocol, trust, the login exchange, the error codes, and the frozen test vectors
that settle any disagreement. The drivers are Apache-2.0.
