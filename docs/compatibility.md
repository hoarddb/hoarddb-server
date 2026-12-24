# Compatibility and versions

What you can rely on when you upgrade hoardDB: what talks to what, what is read
back from disk, what happens when you run two builds at once, which platforms
are built, and how a feature is retired.

This page describes release 1.4. Where it states a rule, the rule is stated for the releases that
follow it.

## What carries a version

Four things are versioned, separately from the release number, because they
have different consequences when they change.

| What | Where you see it | This build |
| --- | --- | --- |
| **Wire protocol** | `hoarddb-server -v` and `hoarddb -v` print `protocol=N`; the TLS handshake negotiates `hoarddb/N` | major `1` |
| **Data directory** | Checked by the server at start; the number is the `FORMAT` file in `<data dir>/ring/` | ring directory format `16` (`15` until the cluster is finalized to version `8`) |
| **Dump format** | The header record of a `.hoarddump` file; `restore --verify` names a version it does not read | `2` (format `1`, written by 1.1.0 and 1.1.1, still restores) |
| **Cluster version** | `status` prints `Cluster version`; `hoarddb-server -v` prints the build's `state_level` and `state_range` | the build runs `7` and `8`; a new cluster starts at `8` |

The release (or `devel` for an untagged build) is printed by `-v` too:

```bash
hoarddb-server -v
```

```text
hoarddb-server version=devel commit= build_date= protocol=1 state_level=8 state_range=7-8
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
  that is asked for an operation it does not have answers `UNSUPPORTED_VERSION`,
  naming the opcode, the node's build (`hoarddb-server -v` prints it) and the fix
  (upgrade this node to a build that implements the opcode, then retry), never
  silence.
- **A breaking change gets a new major.** It is never a silent reinterpretation
  of `hoarddb/1`. Only major `1` exists. The rule for the day a major `2` does: the server will
  keep serving the previous major for at least one release after the new one ships, and will warn
  on every connection that uses the old one, with the date it will stop.

Only major `1` exists, so no client has had to move. The one thing to
check when you mix versions is the line above: `hoarddb -v` and
`hoarddb-server -v` should print the same `protocol=`.

## The data directory

The server reads what is on disk at start and refuses what it does not
understand, instead of guessing:

- **The storage layout.** This build keeps every bucket in one shared store per
  node. A data directory in the per-bucket layout (it has a `catalog.json` of
  its own) is refused at start with a message that says so, and nothing in it
  is changed. Start the server with an empty data directory.
- **Encryption.** A node's encryption mode is fixed when its data directory is
  first started. A data directory started with encryption on is refused by a
  server configured without it, and the reverse; see
  [Configuration](configuration.md#encryption-at-rest).
- **Sealed credential files.** On a node with encryption at rest, the password key and the TLS private key are sealed under the node key.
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

A member that disagrees with the cluster about its state does not stay up: it exits with status 70 and a named line that says what to do ([A node that stops itself](cluster-add-a-node.md#a-node-that-stops-itself-exit-code-70)). Start a member that stops this way on the build the proposing member runs and keep its data directory. If it still stops, replace it: move its `ring` directory aside and run `replace-node` ([If a member lost its data](cluster-add-a-node.md#if-a-member-lost-its-data)); its slots are pulled from the other copies. Once the cluster version is finalized there is no per-node rollback: the way back from an upgrade is the copy of the data directory taken before it, restored on every node. Before the finalize, a member upgraded under a rolling release can be started on the older build again on the same directory ([Upgrade a cluster and turn on a new version](cluster-upgrade.md)).

### Going back

Until the cluster is finalized, a member can be started on the older build again on its own
directory. After the finalize the way back is **a backup, not the old binary**: copy the whole
data directory before you upgrade, and go back by restoring that copy on every node
([Upgrading](#upgrading)).

## Upgrading

hoardDB upgrades **one release at a time, in place**: 1.3 to 1.4, then 1.4 to 1.5. The rules:

- **A 1.3 node that ran without a cluster cannot be upgraded in place.** A 1.3 node started without
  `HOARDDB_CLUSTER_ENABLED=true` ran that way, so this is every 1.3 node started with no settings. 1.4
  refuses its data directory at start and changes nothing in it. Move the data with a dump and a restore
  ([Move a node that ran without a cluster](backup-restore.md#move-a-node-that-ran-without-a-cluster)).
  To tell which kind you have, look in the data directory: a cluster member's holds `auth.cluster.pepper`.

- **One release at a time.** Each release reads the data directory of the release before it, and the
  directory of an older one is refused. A node on 1.4 opens a 1.3 directory; it does not open a 1.2
  directory, and 1.5 will not open a 1.3 directory that was never moved to 1.4. The refusal names the
  release to start on that directory first and changes nothing in it.
- **Finalize before the next upgrade.** After every member runs the new build you turn its features on
  with `finalize to <n>`. Nothing finalizes by itself: a cluster may stay un-finalized for as long as you
  like and keeps running the older release's behaviour. But **a cluster must be finalized to its newest
  version before you start the next release on any member.** A 1.4 cluster still at version 7 is below
  what 1.5 runs. The newer release refuses a cluster below its range, and the message tells you to
  finalize first.
- **Going back, before the finalize only.** A member upgraded to the next release can be stopped and
  started again on the older build, on its own data directory, until the cluster is finalized. After the
  finalize there is no per-node rollback: the way back is the copy of every data directory taken before
  the upgrade, restored on every node (writes made after the finalize are lost), or a dump taken before
  it restored into a cluster of the older release. Take that copy **before** you start.
- **From 1.2, and from 1.1, there is no in-place upgrade.** A login became a challenge-response exchange
  in 1.3, so a 1.3 node refuses a 1.2 `ring` directory at start and changes nothing in it. Start 1.3 on an
  empty data directory, give `HOARDDB_ROOT_PASSWORD` for the first administrator, create the other
  accounts again and `restore` the data from a dump taken on 1.2; keep the 1.2 directory if you want it,
  only 1.2 reads it. A 1.1 cluster moves the same way, through `dump` and `restore`
  ([Restore a dump](backup-restore.md#restore-a-dump)).

### What is tested, and when

1.4 is built to the rolling-upgrade rules above and tested at its own release: a build one release
ahead is admitted, follows the leader, seeds and goes back on its own directory. The 1.3 to 1.4 roll
with `finalize to 8` runs in the 1.4 release gate before 1.4 ships. **The real 1.4 to 1.5 roll cannot
run before 1.5 exists.** It runs in 1.5's release gate, with the released 1.4 build as the old side, and 1.5 does not ship
if it fails. Each release's notes say what was run for it.

### Upgrade a single node (1.3 to 1.4)

These steps are for a cluster of one: a node whose data directory holds `auth.cluster.pepper`. A 1.3 node
without that file moves by [a dump and a restore](backup-restore.md#move-a-node-that-ran-without-a-cluster).

1. **Stop writes, wait one minute, stop the node.**
2. **Copy the data directory.** `dump` is not a substitute: it leaves out user accounts, and queue
   messages under a lease. A copy of the directory keeps every byte.
3. **Install the 1.4 build and start the node on the same directory.** Check `hoarddb-server -v`:
   `state_range=7-8` means the build runs the version your 1.3 node runs and the next one.
4. **Check `status`.** It prints `Cluster version: 7 (1.3)`: the node runs 1.4, and the features of 1.4
   that need version 8 stay off.
5. **When you are sure, run `finalize to 8`.** `hoarddb dump` works as before until you do, without a
   snapshot ([What version 8 turns on](cluster-upgrade.md#what-version-8-turns-on)). A single node is both the cluster and its only member, so
   `status upgrade` reads `1 of 1 members can run version 8. Run 'finalize to 8'.`

### Upgrade a cluster, one node at a time

1. **Copy every node's data directory**, each while its node is stopped.
2. **Upgrade a member:** stop it, install the new build, start it on the same directory, and run `status`
   on it until its `Catch-up:` line shows `0 pairs behind` ([Restarting a member under
   writes](#restarting-a-member-under-writes)). Then the next member. The cluster keeps its version, and
   the members still on the old build keep serving.
3. **When every member runs the new build, run `status upgrade`.** It shows what each member can run:

```text
Cluster version: 7 (1.3). Newest version a member can run: 8.
  NODE  BUILD  VERSIONS  READY
  n1    1.4.0  7-8       yes
  n2    1.4.0  7-8       yes
  n3    1.4.0  7-8       yes
3 of 3 members can run version 8. Run 'finalize to 8'.
```

4. **Run `finalize to 8`** as a user who holds the root role. It cannot be undone, and it needs every
   member to answer: a member that is down, or still on 1.3, stops it with a line that names the member
   and the fix ([Upgrade a cluster and turn on a new version](cluster-upgrade.md)).
5. **After the finalize, `status` prints `Cluster version: 8 (1.4)`.** The directories move to ring format
   16 as each node applies it. You may now start 1.5, one member at a time, from step 2 with 1.5's build.

### Back out before the finalize

If the cluster is still at version 7, you can undo the upgrade one node at a time: stop the node, start the
1.3 build on the same directory, and wait for `0 pairs behind` before the next one. If `status` prints
`Cluster version: 8 (1.4)`, the finalize already ran, and the way back is the copy from step 1 restored on every node.

### Why upgrade one node at a time

A cluster on mixed builds is a supported state only for the length of an upgrade, and only between a
release and the one before it. Do not run two builds side by side for any other reason: builds can
disagree about where a bucket lives, and that disagreement is not detected.

**The cluster carries a committed cluster version.** Each build declares the cluster versions it can run:
`hoarddb-server -v` prints `state_level` (the newest) and `state_range` (from the oldest to the newest).
This build's level is `8` and its range is `7-8`. The cluster records the version it runs and every member
keeps it with the cluster state; `status` prints it as `Cluster version: 7 (1.3)`. Every node checks it:

- **At start, and whenever it meets the version.** A node whose build cannot run the cluster's version
  refuses to start, or stops when it meets that version in a snapshot or a log entry. It exits with status
  70 and a line that names the build to start, and changes nothing in its data directory: keep the
  directory and start the node on a build whose `state_range` includes the version
  ([A node that stops itself](cluster-add-a-node.md#a-node-that-stops-itself-exit-code-70)).
- **When a node joins.** `join` refuses a node whose build cannot act at the cluster's version, before
  anything is registered, with a line that names the version.
- **When a member connects.** Every member refuses the connections of a node whose build range does not
  overlap its own, logs the refusal once a minute and lists the node under `Refused peers` in `status`
  ([A node on another build is refused](cluster-add-a-node.md#a-node-on-another-build-is-refused)).

### Restarting a member under writes

A setting that needs a restart is applied one member at a time
([Configuration](configuration.md#write-ahead-log-segments)), and that
is a rolling restart: the members that stay up take the writes while one is away. A
write acknowledged with fewer copies than asked while a member is down is held by
one copy. If the member with that copy goes down before another copy has caught up
with it, the slots it took writes for alone are refused until it is back, and the
refusal names it. If it stays down for 10 minutes the slots open without it, and
such a write is lost. So wait before you stop the next member:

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
are held until it has caught up, how many wait for a member that is down, and how
many are still being copied to it; `status seeding` lists the last group. Stopping
another member is safe only when the member you restarted reads 0: a write
acknowledged with one copy while the restarted member was away lives on one other
member alone until catch-up has run.

If you did stop the next member too soon, the line names it and the time left:

```
Catch-up: 1357 pairs this node owns wait for n1, which is down: they open when n1 is back, or without it in 8m40s. Stopping another node now can lose writes acknowledged with one copy; wait until this reads 0 pairs behind (run 'status' again)
```

Start that member again: the slots open once it has answered, with every write it
holds. [Restart a node](replication.md#restart-a-node) shows the refusal a client
gets meanwhile. More than those slots can be refused: when one of them holds a
bucket's declaration, a node that does not have the declaration in memory refuses
every document of that bucket until the slot opens.

While a cluster still runs at version 7, in the middle of an upgrade from 1.3, slots
do not wait: they open without the member that is down, and a write only it held is
lost. Waiting for `0 pairs behind` is the only protection there.

## Drivers

A driver names itself and its version at login. Inside a protocol major a change is additive only, so
a driver ignores a field it does not know. The table lists the driver modules each server release was
built and tested with, as its `go.mod` pins them:

| Server release | `hoarddb-go` | `hoarddb-wire` | `hoarddb-bson` |
| --- | --- | --- | --- |
| 1.4 | v0.6.0 | v0.7.0 | v0.8.13 |
| 1.3 | v0.2.2 | v0.3.1 | v0.8.8 |

Use the `hoarddb-go` of your server's row; a combination the table does not list has not been tested.
`hoarddb-go` before v0.1.2 cannot read the error frames that say whether a write took effect, so do not
use it against these releases. The Go driver is published at v0.6.0, the version this release pins.
The Node.js and Python libraries are pre-release in their own repositories,
[hoarddb-node](https://github.com/hoarddb/hoarddb-node) and
[hoarddb-python](https://github.com/hoarddb/hoarddb-python), and are not on npm or PyPI. To write
another, start from the handbook in the `handbook/` directory of
[hoarddb-go](https://github.com/hoarddb/hoarddb-go).

## Supported platforms

The server and the CLI are built and tested for four platforms:

| Operating system | Architecture |
| --- | --- |
| Linux | amd64, arm64 |
| macOS | amd64, arm64 |

Windows is supported through WSL2, using the Linux binaries. The server and the
CLI do not compile for native Windows, so there is no `.exe` to build.

FreeBSD 15.x on amd64 builds from source and runs. It is outside that table,
and its only check is the compile gate `scripts/build-matrix.sh` runs for
`freebsd/amd64`. Four things differ there. The
interactive session has no line
editing and no pager, a password typed at a prompt is echoed, and `-password`
with no value is refused (set `HOARDDB_ROOT_PASSWORD` or pass
`-password=VALUE`). `status` reports the
descriptor, mapping and memory ceilings as unavailable, and the memtable takes
its 128 MiB default because no memory limit can be read. A store killed during
its first flush is not repaired automatically: the server refuses to start, names
the leftover table and says to move it out by hand.

What "supported" means, precisely: the platform build produces each file and
checks that it is the architecture its name says (see [Installation](installation.md)).
A platform outside the table above may compile, but
only the four in it are supported. FreeBSD builds from source, runs and is
compile-gated, and is not supported.

Building from source needs Go at the version `go.mod` names (the `go` line).

## How a feature is retired

The rule (and the reason for it): hoardDB never breaks your data or your
programs silently. Trust is the whole product.

- **Deprecate loudly.** A feature that is going away (a setting, a CLI verb or
  flag, an HQL statement, a configuration key, an environment variable) is deprecated in a minor
  release and keeps working until the next minor release *and* at least 90
  days after the deprecation shipped, whichever is later. Each time it is
  used it prints a warning that names what to use instead and the date the
  old way stops. Removing a deprecated feature does not need
  a major release; the removal is listed under **Removed** in the release
  notes.

  **Where the warning appears.** The `hoarddb` CLI prints it on standard error each time
  you use a deprecated statement or flag, before it runs. The server writes it to its log
  at `WARN` once at start, for each deprecated configuration key or `HOARDDB_*` variable it
  finds, and still applies the setting. A program that talks to the server through a driver
  sees neither: its warning is the release notes, so read the **Deprecated** list of each
  release before you upgrade. No release has deprecated anything yet.
- **Version explicitly.** A change a program could notice — a wire change, a
  changed meaning of a setting, a new on-disk layout — is named in the
  release notes under what changed and
  what to do about it,
  and a wire change raises the protocol major as described above. Every release states the
  numbers in the table at the top of this page, and they move independently of the release
  number: `hoarddb-server -v` prints the release, the protocol major, `state_level` and
  `state_range`; `status` prints the cluster version; the dump format is in the header of a
  `.hoarddump` file; the ring directory format is in the `FORMAT` file of `<data dir>/ring/`
  and nowhere else; a driver's version is what it sends at login.
- **Refuse, do not guess.** When a form is not accepted, it fails with a
  message that says what to run instead. For example, a statement the CLI does not
  have is refused with `"find" is not a statement. Run 'help' to list them, for
  example 'show databases'`, so an old script stops at once instead of doing
  something different.
- **The release notes say it.** `CHANGELOG.md` lists, for each release, what was **Added**,
  **Changed**, **Deprecated** and **Removed**. A deprecation names its replacement and the
  release and date it ends; a change to a state level, a ring directory format, a dump format
  or the protocol major is listed under **Changed** with what to do about it.
- **Never lose data on the way.** An upgrade that cannot read your data stops
  and says so. It does not discard what it does not understand.

