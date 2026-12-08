# Compatibility and versions

What you can rely on when you upgrade hoardDB: what talks to what, what is read
back from disk, what happens when you run two builds at once, which platforms
are built, and how a feature is retired.

hoardDB has released 1.1.0, 1.1.1 and 1.2.0, and this page describes the 1.2 release
line. Where this page says "today", it describes that build. Where it states a
rule, the rule is stated for the releases that follow 1.2.

## What carries a version

Three things are versioned, separately from the release number, because they
have different consequences when they change.

| What | Where you see it | Today |
| --- | --- | --- |
| **Wire protocol** | `hoarddb-server -v` and `hoarddb -v` print `protocol=N`; the TLS handshake negotiates `hoarddb/N` | major `1` |
| **Data directory** | Checked by the server at start | storage layout version `2` (the shared store); ring directory format `9` |
| **Dump format** | The header record of a `.hoarddump` file; `restore --verify` names a version it does not read | `2` (format `1`, written by 1.1.0 and 1.1.1, still restores) |
| **Cluster version** | `status` prints `Cluster version`; `hoarddb-server -v` prints the build's `state_level` and `state_range` | `1` |

The release (or `devel` for an untagged build) is printed by `-v` too:

```bash
hoarddb-server -v
```

```text
hoarddb-server version=devel commit= build_date= protocol=1
```

## The wire protocol

A client and a server speak the same protocol **major** or they do not talk.

- **The major is negotiated before anything is sent.** Both sides offer
  `hoarddb/1` in the TLS handshake (the ALPN identifier), and every frame also
  carries the version in its header, so a connection can never mix versions.
- **A mismatch is named, not left to a decode failure later.** A client that
  offers no major the server serves is refused in the handshake, and one that
  states a different major at login gets `server speaks protocol 1, client sent
  2`.
- **Inside a major, change is additive only.** New operations, new optional
  fields and new capability names can appear. A client ignores fields it does
  not know, and a server ignores capability names it does not know. A server
  that is asked for an operation it does not have answers `unsupported opcode`
  and the opcode's number, never silence.
- **A breaking change gets a new major.** It is never a silent reinterpretation
  of `hoarddb/1`. The server keeps serving the previous major for at least one
  release after a new one ships, and warns on every connection that uses the
  old one, with the date it will stop.

Today only major `1` exists, so no client has had to move yet. The one thing to
check when you mix versions is the line above: `hoarddb -v` and
`hoarddb-server -v` should print the same `protocol=`.

## The data directory

The server reads what is on disk at start and refuses what it does not
understand, instead of guessing:

- **The storage layout.** This build keeps every bucket in one shared store per
  node. A data directory in the per-bucket layout (it has a `catalog.json` of
  its own) is refused at start with a message that says so, and nothing in it
  is changed. Start the server with an empty data directory.
- **`users.json`.** It carries its own `format_version` (today `1`), and a file
  with another version is refused. It is sealed under a key your backups must
  keep; see [User management](user-management.md).
- **Encryption.** A node's encryption mode is fixed when its data directory is
  first started. A data directory started with encryption on is refused by a
  server configured without it, and the reverse; see
  [Configuration](configuration.md#encryption-at-rest).
- **Sealed credential files.** On a node with encryption at rest, the cluster
  token, the password key and the TLS private key are sealed under the node key.
  A node that finds them in plaintext seals them in place at its next start, and
  that is one-way. A sealed file belongs to its node;
  do not copy the file to a new node. See
  [Security](security.md#encryption-at-rest).
- **The memtable size** a store chose at its first start is saved with the store
  and kept on every restart (`store/memtable-choice.json`).
- **Dumps.** `restore` reads dump format 2, which this release writes, and format 1,
  which 1.1.0 and 1.1.1 wrote. A file of a newer format is refused with both versions in
  the message (`This dump is format version 3 and this version of hoarddb reads version 2.`),
  and the `restore` of 1.1.0 and 1.1.1 answers a format 2 file the same way. A format's
  records never change; a newer format adds records, so a newer `restore` always reads an
  older file. See [Backup and restore](backup-restore.md#dump-format-2).

A member that disagrees with the cluster about its state does not stay up: it exits with status 70 and a named line that says what to do ([A node that stops itself](cluster-add-a-node.md#a-node-that-stops-itself-exit-code-70)). Start a member that stops this way on the build the proposing member runs and keep its data directory. If it still stops, replace it: move its `ring` directory aside and run `replace-node` ([If a member lost its data](cluster-add-a-node.md#if-a-member-lost-its-data)); its slots are pulled from the other copies. There is no per-node rollback: the way back from an upgrade is the copy of the data directory taken before it, restored on every node.

### Going back is not supported

A node that has written to its data directory on a newer build cannot be started
on an older one.

So the way back is **a backup, not the old binary**: copy the whole data
directory before you upgrade, and go back by restoring that copy on every
node. [Limitations](limitations.md#cluster) and [Replication](replication.md)
have the details.

## Upgrading

**Upgrading from 1.2 to 1.3 is not an upgrade of a data directory.** A login became a
challenge-response exchange and the cluster state changed with it, so a 1.3 node
refuses a 1.2 `ring` directory at start, exits with status 70 and changes nothing in
it. Start 1.3 on an empty data directory, give `HOARDDB_ROOT_PASSWORD` for the first
administrator and create the other accounts again; in a cluster, do this on every
node and form the cluster again. Keep the 1.2 directory if you want its data: only 1.2
reads it. The `-auth-token` flag, which the CLI now refuses, and the settings that shaped
login tokens are gone ([Defaults](defaults.md#authentication)). Use the 1.3 CLI and a driver
release that speaks the exchange.

Upgrading from 1.1 to 1.2 is not an in-place upgrade: a 1.2 node refuses a 1.1
data directory, so you move the data with `dump` against the 1.1 cluster and
`restore` into a fresh 1.2 cluster ([Restore a dump](backup-restore.md#restore-a-dump)).
The procedure below is the stop-all upgrade that keeps the data directory, the
one to follow when a release's notes do not say otherwise.

1. **Stop writes and wait one minute.** The wait is the margin for the log to
   catch up.
2. **Stop every node.**
3. **Copy each node's whole data directory.** `dump` is not a substitute: it
   leaves out blob payloads and user accounts, and it does not carry data in a
   node's earlier single-node store (what programs using the earlier driver
   interface wrote: the public Node and Python drivers, the Go driver's root
   package). Since 1.3 `dump` does not carry such data and does not refuse for
   it, and `restore` cannot put it back. A copy of the directory keeps all of
   it. On a cluster, use this release's CLI for any dump:
   the 1.1.0 CLI dumped only the member it connected to.
4. **Install the new build on every node.**
5. **Start every node.** Check `hoarddb-server -v` on each, then `status` and
   `nodes` from the CLI.

### Rolling upgrades

**A cluster is not upgraded one node at a time.** Do not run two builds side by
side in one cluster. Builds can disagree about where a bucket lives, and
that disagreement is not detected. Most other mismatches are: a node whose state
version is not the cluster's is refused when it joins and when it connects (below),
and a node on this build that disagrees about the cluster's state stops with exit
status 70 and a named line ([A node that stops itself](cluster-add-a-node.md#a-node-that-stops-itself-exit-code-70)).
A member copies data from the
others when it is brought back with `replace-node`, and a node on another build
is refused there too.

The rule that follows: **upgrade every node to the same build before you add or
replace a node**, and if you find a cluster of mixed builds, finish the upgrade
first. Upgrading a cluster one node at a time, with no outage,
is not available today. In this release the stop-all rule above, or dump and
restore where a data directory is refused, is the only supported procedure.

**The cluster carries a committed cluster version.** Each build declares the
cluster versions it can run: `hoarddb-server -v` prints `state_level` (the
newest) and `state_range` (from the oldest to the newest). In this release the
level is `7` and the range is `7-7`. The cluster records the version it runs, set when it is bootstrapped,
and every member keeps it with the cluster state; `status` prints it as
`Cluster version: 1 (1.1)`. Every node checks it:

- **At start, and whenever it meets the version.** A node whose build cannot run
  the cluster's version refuses to start, or stops when it meets that version in
  a snapshot or a log entry. It exits with status 70 and a line that names the
  build to start, and changes nothing in its data directory: keep the directory
  and start the node on a build whose `state_range` includes the version
  ([A node that stops itself](cluster-add-a-node.md#a-node-that-stops-itself-exit-code-70)).
- **When a node joins.** `join` refuses a node whose build cannot act at the
  cluster's version, before anything is registered, with a line that names the
  version.
- **When a member connects.** Every member refuses the connections of a node
  whose build range does not overlap its own, logs the refusal once a minute
  and lists the node under `Refused peers` in `status`
  ([A node on another build is refused](cluster-add-a-node.md#a-node-on-another-build-is-refused)).

**Rolling upgrade.** Rolling upgrades start at 1.2, and the guarantee is on the
newer release: a cluster on 1.2 admits a node of a later release, follows it as
leader, and goes back to 1.2 on the same directory until the cluster's version
is finalized. No release after 1.2 has shipped, so no rolling upgrade from 1.2
to a later release is available or tested today: every upgrade you can run is
the stop-all one above, or dump and restore where a directory is refused. When a
later release offers a rolling upgrade, its notes are the procedure. Moving a
cluster to a newer cluster version, and turning a feature on only once every
member supports it, are not available yet. **There is no per-node rollback:** the
way back is the copy of the data directory taken before the upgrade, restored on
every node.

### Restarting a member under writes

A setting that needs a restart is applied one member at a time
([Configuration](configuration.md#write-ahead-log-segments)), and that
is a rolling restart: the members that stay up take the writes while one is away. A
write acknowledged with fewer copies than asked while a member is down is held by
one copy, and it is lost if that copy stops answering before another copy has
caught up with it. So wait before you stop the next member:

1. Stop the member, start it again, and let it rejoin.
2. Run `status` on the member you just restarted, and run it again until it
   shows `0 pairs behind` on its `Catch-up:` line. While its copies are still
   behind, the line names how many and says what that costs, for example
   `5383 pairs of this node's copies are behind their owners`, followed by why
   stopping another node now can lose writes acknowledged with one copy and what
   to do. A member that has not looked at its copies yet says so instead of a
   count.
3. Stop the next member only after its `Catch-up:` line shows `0 pairs behind`. The
   member's log says the same thing in more words: `catch-up: 5383 pairs of this
   node's copies are behind their owners`, then every minute while they still
   are, and `catch-up: done.` when it is level again. A catch-up that finishes
   in under five seconds logs no line, so a member that logs nothing is already
   level. Then repeat on the next member.

A pair is one slot of one database, the unit a member copies. The line counts
how many of this node's pairs are behind their owners, how many pairs it owns
are held until it has caught up, and how many are still being copied to it;
`status seeding` lists the last group. Stopping another member is safe only
when the member you restarted reads 0: a write acknowledged with one copy while
its other copy was down lives on the restarted member alone until catch-up
has run.

## Supported platforms

The server and the CLI are released for two platforms:

| Operating system | Architecture |
| --- | --- |
| Linux | amd64, arm64 |

Windows is supported through WSL2, using the Linux binaries. The server and the
CLI do not compile for native Windows, so there is no `.exe` to build. macOS is
not supported natively in this release; on a Mac, run the Docker image. Native
macOS is not available.

FreeBSD 15.x on amd64 builds from source and runs: the port's builder built it and
ran the getting-started path on FreeBSD 15.x on 2026-11-18. We do not run FreeBSD
in CI. It is outside the released table, so no binary ships for it, and the
only release check it gets is the compile gate `scripts/build-matrix.sh` runs for
`freebsd/amd64`. Four things differ there. The interactive session has no line
editing and no pager, a password typed at a prompt is echoed, and `-password`
with no value is refused (set `HOARDDB_ROOT_PASSWORD` or pass
`-password=VALUE`). `status` reports the
descriptor, mapping and memory ceilings as unavailable, and the memtable takes
its 128 MiB default because no memory limit can be read. A store killed during
its first flush is not repaired automatically: the server refuses to start, names
the leftover table and says to move it out by hand.

What "supported" means, precisely: the platform build produces each file and
checks that it is the architecture its name says (see [Installation](installation.md)), and the captured session in
[Getting started](getting-started.md) was run end to end on `linux/amd64`.
A platform outside that table may compile, but only linux/amd64 and linux/arm64
are released; FreeBSD builds, runs and is compile-gated; macOS is untested; and
neither FreeBSD nor macOS is supported.

Building from source needs the Go version named in `go.mod` (Go 1.26.9
at the time of writing).

## How a feature is retired

The rule (and the reason for it): hoardDB never breaks your data or your
programs silently. Trust is the whole product.

- **Deprecate loudly.** A feature that is going away — a setting, a CLI verb or
  flag, an HQL statement, a configuration key — is deprecated in a minor
  release and keeps working until the next minor release *and* at least 90
  days after the deprecation shipped, whichever is later. Each time it is
  used it prints a warning on standard error that names what to use instead
  and the date the old way stops. Removing a deprecated feature does not need
  a major release; the removal is listed under **Removed** in the release
  notes.
- **Version explicitly.** A change a program could notice — a wire change, a
  changed meaning of a setting, a new on-disk layout — is named in the
  release notes under what changed and
  what to do about it,
  and a wire change raises the protocol major as described above.
- **Refuse, do not guess.** When a form is not accepted, it fails with a
  message that says what to run instead. For example, a statement the CLI does not
  have is refused with `"find" is not a statement. Run 'help' to list them, for
  example 'show databases'`, so an old script stops at once instead of doing
  something different.
- **Never lose data on the way.** An upgrade that cannot read your data stops
  and says so. It does not discard what it does not understand.

Before 1.1 this was not always possible. Changes made before a release —
for instance, the environment variable prefix that became `HOARDDB_` — were
made without a deprecation period, and the release notes record them. From 1.1 the
rules above apply.

