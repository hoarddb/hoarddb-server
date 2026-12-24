# Backup and restore

`hoarddb dump` writes **one file** with every database, bucket, entity and store element
the session may see. `hoarddb restore` puts it back into a ring that does not hold the
database yet.

A dump runs while the database serves: it takes no lock and blocks no write. It reads through a
**snapshot of every node**, so each node's data is from one moment and no entity is
half-updated. Each node has its own moment: stop the writers first if you need one moment of a
whole cluster in one file. A cluster that is not finalized to version 8 yet has no snapshots,
and its dumps promise less ([Before you finalize to version 8](#before-you-finalize-to-version-8)).

The file holds no users, no roles and no queue messages under a lease, and it lists what it
left out (see [What the file says it left out](#what-the-file-says-it-left-out)). A dump run
by a user who is not root holds only what that user may see, and the file records the user
in its header.

On a cluster, a dump reads every member, because each member answers only for the data it
owns (see [Dump a cluster](#dump-a-cluster)). A restore carries no users or roles either:
[Restore a dump](#restore-a-dump) covers what it carries and where it stops.

## Take a dump

With a one-node server you started yourself, a database `app` whose bucket `users` holds three
documents, and `HOARDDB_ROOT_USER` and `HOARDDB_ROOT_PASSWORD` set to its root user:

```sh
$ hoarddb dump --insecure --out app.hoarddump
WARNING: TLS certificate verification is disabled (--insecure); the connection to 127.0.0.1:7433 cannot be trusted and may be intercepted. Use this only against a local development server.
Dumping through a snapshot of every node while the database stays online. Each node's data is from one moment: no entity is half-updated, and what is written after the snapshot is not in the file. Each node has its own moment, so entities on different nodes can be from different moments. Fields follow the declaration in force when an entity is read: a field dropped during the dump is missing from the entities read after the drop. For one moment of the whole cluster, stop the writers (or dump during a quiet period) first.
Dumped what user "admin" may see. Databases that user may not see are not in this file.
Done: app.hoarddump, 3 entities, 0 elements. Each node's data is from the moment of its snapshot (see the start of this output); entities on different nodes can be from different moments.
Left out of this file:
  users: User accounts are not in this file: this version of hoarddb does not dump them. Create the accounts again on the target cluster after the restore.
```

The first line and the `Done:` line say which moment the data is from; the list after it says what the
file left out. Every line goes to standard error, so `--json` can print its one object on
standard output for a script.

Check the file before you rely on it, with no server involved:

```sh
$ hoarddb restore app.hoarddump --verify
This dump was taken online through a snapshot of every node: each node's data is from one moment, and entities that were on different nodes can be from different moments.
Left out of this file when it was dumped:
  users: User accounts are not in this file: this version of hoarddb does not dump them. Create the accounts again on the target cluster after the restore.
Verified app.hoarddump: databases 1, buckets 1, entities 3, elements 0
```

`dump` signs in with `--user` and `--password`, or with `HOARDDB_ROOT_USER` and
`HOARDDB_ROOT_PASSWORD`, which keep the password out of `ps`, as
[Get started](getting-started.md#connect-the-cli) does. It trusts no server by default.
`--insecure` skips the certificate check, so it is for a server you started yourself; against
any other host, leave it out and pass `--fingerprint SHA256:<hex>`, once for each member of a
cluster ([Dump a cluster](#dump-a-cluster)).

## Dump a cluster

Each member of a cluster answers listings for the slots it owns, so `dump` connects to every
data member and reads each one's share. You give one member's address; the dump learns the
others from it (the same list `nodes` prints) and signs in to each with the same user and
password.

- **Trust.** Every member has its own certificate, and each one prints its fingerprint when it
  starts. Pass `--fingerprint` once for each member: the dump does not take a member's
  certificate from the cluster, so the fingerprints you give are the whole of its trust. A
  member whose certificate matches none of them stops the dump, which names the member and the
  certificate it presented; the dump never falls back to an unverified connection. The
  fingerprints are one list, not one per member: a member may present any of the pinned keys,
  and the dump then checks that the server is the member it expects (its node id and the
  cluster's epoch). `--insecure` skips the check for every member.
- **Addresses.** The dump connects to the client address each member publishes. That is
  `HOARDDB_TCP_ADVERTISE`, or else the member's client listen address when another machine
  could dial it, or when it and the member's cluster address are both loopback (a cluster on one
  machine). A member with no `HOARDDB_TCP_ADVERTISE` publishes none when it listens on a
  wildcard address, or on loopback while its cluster address is not loopback. The dump then
  stops and names it. Give its address with `--member <node id>=<host:port>`, once for each
  such member, or set `HOARDDB_TCP_ADVERTISE` on it.
- **A member that is down or cannot be reached stops the dump.** Its data can be read only
  through itself while it is up, so a dump without it would look complete and not be. When the
  cluster has marked the member down, the data it owned is read from its other copies; a
  database with a single copy, or one whose every copy is down, stops the dump and is named,
  so you can start the member again or leave that database out with `--db`. `--db` and
  `--bucket` apply the same rule to their scope only.
- **The membership must not change during the dump.** The dump checks that every member is at
  the same membership epoch when it starts and again before it completes the file. If a member
  went down or came back, or a database's number of copies changed, in between, a document
  whose owner moved could be in the file twice or not at all, so the dump stops and writes no
  file: with exit `2` when a node ended its snapshot because of the change, with exit `8` when
  the dump noticed it itself. Run it again once `nodes` shows the same members everywhere.
- **Order.** Databases are in name order. Within a database, the members' shares follow each
  other in member id order, each in the member's own order. So two dumps of a quiet cluster
  hold the same records in the same order whichever member you connected to.

## What a dump guarantees

**The file is whole or it does not exist.** It ends with a summary and a footer that count
every record and carry a checksum, and `restore` checks both before it touches a server.
Each entity (a document and all of its stores) is read once. The elements of every store
are in the store's own order, so a fifo pops in the same order after a restore.

**Each node's data is from one moment.** The dump opens a snapshot on every data member
before it reads, and reads documents and stores only through it. An entity is never
half-updated: its fields and all of its stores are from the same moment. A write that lands
after the snapshot is not in the file, and a document deleted after it still is. On a single
node the documents and stores in the file are therefore all from one moment.

**Two nodes have two moments.** The snapshots are opened together, not at one instant, so on a
cluster a reference from an entity on one node to an entity on another can dangle (a feed entry
whose post was written a moment later). **For one moment of the whole cluster,** stop the writers
(or dump during a quiet period when nothing writes), then run `hoarddb dump`.

**Declarations are not in the snapshot.** The list of buckets and their fields are read as they
are when the dump reaches them:

- A field dropped during the dump is missing from the entities read after the drop.
- A bucket created during the dump, or dropped and created again, is in the file with at most
  its declaration and the documents read before that. The dump warns, lists it under
  `not-in-snapshot` and **exits 0**, so a script that must have every bucket checks `left_out` in
  the `--json` object, not only the exit code.
- A bucket dropped before the dump reached it is not in the file, and no line says so.

**A snapshot has a longest life: 30 minutes by default.** A dump that needs longer is stopped
with exit `2` and writes no file. Raise `query.dump_snapshot_max_age_seconds` on every node
([Configuration](configuration.md)) before you dump a large database, or dump one database at a
time with `--db`. [When the snapshot ends early](#when-the-snapshot-ends-early) has the other
reasons.

### Before you finalize to version 8

A cluster that still runs cluster version 7 (`status upgrade` shows it) has no snapshots. `hoarddb
dump` works there too, reads without one, and says so before anything else:

```text
This cluster runs cluster version 7, and a dump snapshot needs version 8, so this dump reads without a snapshot. To dump through one, upgrade every member ('status upgrade' shows what each can run), then run 'finalize to 8', which cannot be undone.
Dumping while the database stays online. This dump is not a point-in-time copy: each entity is read once, entities are read at different moments, and an entity that is written to while it is read can be saved half-updated. For a copy of one moment, stop the writers (or dump during a quiet period) first.
```

Such a file is **not a point-in-time copy**. Each entity is read once, at its own moment, and an
entity written to while it is read can be saved half-updated: its fields from before an update
and one of its stores from after it. The dump does not detect that or warn about single entities.
The file records it, and `restore` says it again. To get a copy of one moment, stop the writers
first; do that for the dump you keep as a way back from an upgrade.

From version 8 on, a dump never falls back to this: if it cannot open a snapshot, it stops and
writes no file.

**Queue messages under a lease, and dead-lettered messages, are not carried by an ordinary
dump.** `--settle-queues` returns the ones whose lease has run out. A message a consumer has
claimed and not yet acknowledged is under a lease and is not in a list of the queue; a
message dead-lettered after five failed deliveries is gone from it. The dump cannot tell how
many there were: it says so at its end whenever it holds a queue (`fifoStore` or `lifoStore`)
field, and restore says so too.

For an upgrade run, stop the consumers, wait out the longest lease (30 seconds unless the
consumer asked for another), and add `--settle-queues`. The dump then gives every lease that
has run out back to its queue, in its own position, before it reads anything, so those
messages are normally in the file, and some may be missing (the loop can stop early). A
message on its fifth return goes to the dead letters instead, and dead-lettered messages
cannot be included, listed or cleared: handle them before you dump.

`--settle-queues` writes to the ring: it needs the writer role on every database it dumps (a
reader is refused by name and nothing is written to the file). It costs one replicated write
per queue field of every entity per round, whether or not the field holds a lease, because a
lease cannot be seen. It is a pass of its own that ends before the dump starts to read, so a
lease that runs out after that pass is not given back. It stops on a field when one more round returns nothing, when the
field's count falls (a consumer or a writer is running, or elements expired) or after 1,000
rounds; the last two put the field under `queue-changed` in the list below. It cannot prove
everything: a lease whose messages are all on their fifth return is dead-lettered by the
round that meets it, so the count does not move and the loop can stop with a returnable
lease still waiting behind it. [What settling costs](#what-settling-costs) explains the
cost. The flag is for an upgrade run, not for nightly backups; without it the dump stays
read-only. A dump exits 0 when it wrote a whole file; the exit code says nothing about
queue messages or about writes during the dump.

**What a dump does not contain.** Users, roles, aggregate values (a restore's own writes
rebuild them), the dedupe window, claimed and dead-lettered queue messages, and anything the
user who ran it may not see. A `blobStore` field is carried as a declaration: the ring takes
no blob payload today, so there is none to carry.

Without `--settle-queues`, dump is read-only: it takes no lock and never blocks a write or a
membership change. While its snapshots are open, each node keeps the data overwritten since then
on disk; the dump closes them when it ends, also after Ctrl-C.

## What settling costs

`--settle-queues` writes once to every queue field of every entity per round, so its time grows with
the number of entities and queue fields, not with the number of messages. Each write waits for its
copies to confirm it, so on a cluster it costs about as much as any write to that database, and more
readers help little (it settles `--parallel` entities at once); members on separate machines add network time to every ack. A dump without the
flag reads only, so it costs far less. Plan an upgrade run on a large database as a long job, or
dump with `--db` one database at a time.

## What the file says it left out

A dump knows some things it did not carry, and it writes them into the file itself, so
every restore of the file says them again. At its end the dump prints the list:

```text
Left out of this file:
  queue-messages: Queue messages that are claimed or dead-lettered are not included in this dump. To include a claimed message, let its consumer acknowledge or release it before you dump. (app.Orders)
  users: User accounts are not in this file: this version of hoarddb does not dump them. Create the accounts again on the target cluster after the restore.
```

Each line names what was left out, why, what to do, and up to five of the places (a
bucket, or a node), then `and N more`. The file keeps up to 100 places per line and counts
the rest. A dump that left nothing out prints `Nothing this session could read was left out.`
The entries are:

| Entry | When |
|---|---|
| `queue-messages` | The file holds a bucket with a `fifoStore` or `lifoStore` field: messages under a lease and dead-lettered messages may exist and are not in it. With `--settle-queues`, the messages whose lease had run out are given back and are usually in it, but some may be missing (the loop can stop early), and messages under a lease that had not run out and dead letters are not. |
| `queue-changed` | `--settle-queues` saw a queue field's count fall, or still rising after 1,000 rounds: a consumer or a writer is running, or elements expired. The fields are named. |
| `dead-link` | A field links to a bucket that no longer exists (or that the session may not see). Restore creates the field without its link. |
| `users` | A whole dump (no `--db`, no `--bucket`): the accounts are not in the file. |
| `dropped-bucket` | A bucket was being dropped, or was dropped while the dump read it. |
| `not-in-snapshot` | A bucket was created, or dropped and created again, after the snapshot was taken. The file holds at most its declaration and the documents read before that. Run the dump again to include it. |

`restore` and `restore --verify` print the list under `Left out of this file when it was
dumped:` before they contact any server, and `restore` prints it again after its closing
line; `--json` carries it as `left_out`.

## Dump format 2

This build writes dump format 2 and reads formats 1 and 2. A format's records never change;
a newer format adds records, so a newer `restore` reads an older file. A file of format 1
holds no list of what was left out, and restore says so: `This file is dump format 1: it
holds no user accounts and no list of what it left out.`

A file of a newer format is refused, with both versions in the message (`This dump is format
version 3 and this version of hoarddb reads version 2.`). When `dump` meets a server that
does not know a request it needs, it stops with exit `2`, writes no file, and names the
request and the release the server runs.

## Flags

| Flag | What it does |
|---|---|
| `--out <file>` | The file to write. Default: `hoarddb-<run start, UTC>.hoarddump` in the current directory. |
| `--db <name>` | Dump only this database. Repeat for more than one. |
| `--bucket <name>` | Dump only this bucket. Needs exactly one `--db`. |
| `--parallel <n>` | How many entities of a bucket are read at once, from 1 to 64. Default 8. `--parallel 1` reads one entity at a time; for a database nobody writes to, the file is the same whatever the number. Higher values read more entities at once and hold more memory; see [Memory, speed and `--parallel`](#memory-speed-and---parallel). |
| `--settle-queues` | Give back the messages of queue leases that ran out before the dump starts to read, so they are normally in the file (some may still be missing). Writes to the ring and needs the writer role on every database; see [What settling costs](#what-settling-costs). |
| `--json` | Print one JSON object to standard output after the text report: `format_version` (the shape of this object, `1`), the file, the four counts, the consistency word and statement, `users` (what became of the accounts), `left_out` (the list the file holds), and whether queue messages were left out. |
| `--member <node id>=<host:port>` | The client address of a cluster member that publishes none. Repeat for each such member. |
| `--address`, `--user`, `--password`, `--fingerprint`, `--insecure` | The connection, as [Get started](getting-started.md#connect-the-cli) shows. On a cluster, repeat `--fingerprint` once for each member. |

## Memory, speed and `--parallel`

A dump reads the entities of a bucket one page at a time, and with `--parallel 8` (the
default) up to eight of them at once. The file lists the entities in the same order
whatever the number, so a dump of a database nobody writes to is the same file with
`--parallel 1` and with `--parallel 8`.

Memory does not grow with the size of an entity or of the database. Each entity being
read waits in a buffer of up to 1 MiB; a larger entity is held in a temporary file named
`<out>.spill.<n>` next to the output, and at most `--parallel` such files exist at a
time. The dump deletes each one as soon as it has been copied into the file, and on every
way out of the run. A spill file is a local temporary file: the file's checksum covers
the bytes as they were copied into the dump, so a byte of a spill file that is damaged
before the copy is not detected.

The ring takes a store element of at most 1 MiB, and a page of a store is capped by bytes, so a
page holds only a few maximum-size elements. A reader holds as much as the page it is reading;
`--parallel` readers hold up to that many pages, so memory grows with `--parallel` and with element
size. Lower `--parallel` on a small machine.

A dump that was killed (`kill -9`) can leave a `.partial` file and `.spill.*` files next
to `--out`: delete them and run the dump again.

## Warnings

These lines go to standard error and do not change the exit code.

- **A bucket was dropped during the dump.** The dump names the bucket and goes on with the
  next one. With `--parallel 1` the line is `Bucket app.Post was dropped while the dump was
  reading it, so this file holds only what was read before the drop; the entity being read
  at that moment may be only partly in it.`; with a higher `--parallel` it ends `the
  entities being read at that moment are not in it.` Either way the file is whole and
  `hoarddb restore --verify` passes.
- **A bucket is not in the snapshot.** The line starts `Bucket app.Post is not in the dump's
  snapshot`, and the bucket is in the list under `not-in-snapshot`.
- **The snapshot could not be closed.** Nothing to do: each node drops it by itself after the time
  the line names (60 seconds by default).

## When the snapshot ends early

A node can end the dump's snapshot before the dump is done. The dump then stops with exit `2`,
writes no file, and names the node, the reason and the fix; it never goes on without the
snapshot. The reasons are:

- it reached its longest life (`query.dump_snapshot_max_age_seconds`, 1800);
- the node committed more write batches than it allows while a snapshot is held
  (`query.dump_snapshot_max_writes`, 2000000);
- it heard nothing from the dump for a while (`query.dump_snapshot_idle_seconds`, 60; the dump
  sends a keepalive every third of that);
- the cluster's membership changed, or the node stopped or restarted.

Raise the setting the message names on every node, or run the dump again once the cluster is
steady. A node holds at most `query.dump_snapshots_max` (4) snapshots, so a fifth dump at the same
time is refused before it reads. [Configuration](configuration.md) describes the four settings.

## When the ring is changing

Before it starts, the dump refuses a member that is down while it owns data no other member
holds, and a member it cannot reach (see [Dump a cluster](#dump-a-cluster)). During the run,
a page refused because its slot is moving (or because the CLI's view of the owner is stale) is asked for again, up to 5 tries six seconds apart;
if it is still refused, the dump stops with exit `8`, names the page and the command to look at
the members (`nodes`), and no file is written. A membership change that the members finish
during the run stops the dump before the file is completed, with exit `2` (a node ended its
snapshot) or `8`. Run the same dump again.

## The file

- One file, mode `0600`, owned by the user who ran the dump.
- It is written as `<name>.partial` and renamed to `<name>` only after the footer is
  written and synced, so a cut-off file never sits under the name you would restore from.
  A failed or interrupted run removes the `.partial` file.
- An existing `<name>` is refused, never overwritten. Pick another `--out`.
- The file ends with a summary of every count and a footer with a checksum over
  everything before it.

## Exit codes

| Code | Meaning |
|---|---|
| `0` | A whole file was written. |
| `1` | Usage: a flag, a positional argument, an `--out` that cannot be written, an `--out` that already exists, or a cluster member with no client address (give it with `--member`). No file was written. |
| `2` | The server refused, or there was nothing to dump. No file was written. The message names the fix. Running the same command again gives the same refusal, except after a [snapshot that ended early](#when-the-snapshot-ends-early). |
| `4` | Interrupted; the `.partial` file was removed. |
| `6` | The connection to the address you gave, or to another member, failed, or a member's certificate matched no `--fingerprint`. |
| `7` | Sign-in failed, on the address you gave or on another member. |
| `8` | The outcome is unknown or the cluster is changing: the connection dropped before the answer arrived, a page was still refused as moved after 5 tries, a database has data on a member that is down and on no other copy, or the membership changed during the run. No complete dump file was written, because the file gets its final name only after its footer; the run says so and you can start the dump again. |

Dump never exits `3`: it writes a whole file or no file.

## When it refuses

A ring with no database this session may see is an error, not an empty file:

```text
The ring on this server holds no databases that user "<user>" may see. Check the user's permissions, or create one with 'create database <name>'.
```

A dump that finds no bucket in any database in scope is refused for the same reason:

```text
The ring holds no buckets in <scope>, so there is nothing to dump. Run 'show buckets in <database>' to list what exists, or 'create bucket <name> in <database> { Name string }' to create one.
```

A `--db` the session cannot see names the listing that shows what exists
(`Database "x" not found. Run 'show databases'...`), and a `--bucket` that is absent names
the bucket listing.

## When the log refuses a damaged entry

A node checks every entry of its write-ahead log when it starts. It treats two shapes
differently:

- **A torn tail** is an unfinished entry at the very end of the log, with no complete entry
after it. A crash or a full disk during a write leaves one. The node cuts the unfinished
bytes off and starts, reporting the cut. Nothing acknowledged is lost, because a write is
answered only after it is whole.
- **A damaged middle** is an entry that fails its checksum (or has some other invalid frame)
with at least one complete entry after it, in any segment, the active (highest) one included.
The node refuses to start and changes nothing on disk.
- **A damaged segment header** is a change to the 32 bytes at the start of a segment file,
which say how its entries are written. They carry their own checksum and the segment's number, so
a changed header, another segment's header, and a file that reads back empty, short or as zeros
are all damage, never a torn tail. The node refuses with offset 0 of the segment (`is damaged in
its segment header`) and changes nothing on disk.

Segments written by release 1.3, or by a cluster not yet
[finalized](compatibility.md) to version 8, have a 24-byte header without a checksum. The
node checks that one against the entries behind it, which misses one case and overstates another.
A newest segment holding a single entry, with three or more bits changed in the header field that
its entries' checksums depend on, is cut as a torn tail. Two torn writes right after a start are
refused as a damaged header. Finalize the cluster to end both: the next write starts a segment with
the new header.

**A power cut or kernel crash can land here.** If the host lost power or the kernel crashed,
the entries after the damage were most likely never acknowledged, because a durable database
answers a write only after the whole log is on disk. On a [buffered database](durability.md)
that writes its log in the background, the entries after the damage may have been
acknowledged, and losing them is part of that mode. If the damage came later (a media error,
bit rot, a filesystem bug or a hand edit), the entries after it were acknowledged. A process
crash (`kill -9`, the out-of-memory killer, a panic) cannot produce this shape: it leaves at
most a torn last entry.

The refusal names the path, the segment file, the offset, the last good entry and what would
be discarded:

```text
WAL segment wal_00014.log is damaged in its middle (file /var/lib/hoarddb/ring/wal/wal_00014.log): the entry at offset 66925270 failed its checksum, and 212 whole entries follow it (sequences 9811203 to 9811414). The last good entry is sequence 9811201 at offset 66924001. Opening the log would discard everything from offset 66925270 on (182723 bytes), so it was not opened and nothing was changed
```

A ring node adds advice that depends on what the node is. A single node may keep its ring
directory for now and put back a copy taken while the node was stopped, or discard what follows
the damage with the repair command:

```text
If this host lost power or its kernel crashed, the entries after the damage were most likely never acknowledged (on a database with buffered durability they may have been, and are lost by that mode's contract); otherwise they were. To keep them, stop here and put back a copy of /var/lib/hoarddb/ring taken while the node was stopped. To discard them and start, run, with the same -config and environment the node starts with:
    hoarddb-server -repair-log wal_00014.log:66925270
It copies the files it changes to /var/lib/hoarddb/ring/wal-repair-<time>/, lists every entry it discards, and makes sure no discarded sequence is used again. No other node holds this data: what it discards is lost for good unless you put back that copy or restore a dump with 'hoarddb restore <dump file>'.
```

A cluster member is told to keep its ring directory: never put back an older copy of it,
because that can lose committed cluster state. It runs the same `-repair-log` command; the node
changes only its log, copies what it changes aside, and then catches up from the other
members' copies before it serves the pairs it owns. Writes to a database with replication
factor 1 that were in the discarded entries have no other copy. A lone member is told to keep
its directory and restore from a copy or a dump, because no other member holds its data.

The refusal writes nothing, so trying again changes nothing.

### Repair the log with `hoarddb-server -repair-log`

The repair runs on a stopped node, as its own explicit command; it does not start the node.
Run it with the same `-config` and environment the node starts with, so it finds the data
directory and, on a sealed node, the log keys, and as the user that runs the node. It refuses
while a node is running on the directory, because it takes the lock a running node holds on its
log directory (`<ring>/wal`). It is Linux only: on another platform it refuses, because it cannot
prove the node is stopped. It never opens the store or the cluster state and never contacts a
peer.

A repair from start to finish, with the segment and offset the refusal printed:

```sh
# 1. Stop the node, however you run it (for example: systemctl stop <unit>).
# 2. As the user that runs the node, with its configuration file and environment:
hoarddb-server --config /etc/hoarddb/config.yaml -repair-log wal_00014.log:66925270
# 3. When the command exits 0, start the node as usual (for example: systemctl start <unit>).
```

On a zero-config node, leave out `--config` and set the same `HOARDDB_*` variables the node
starts with.

`hoarddb-server -repair-log <segment>:<offset>` takes the segment file and byte offset the
refusal printed. For a damaged segment header the offset is 0: there is no entry to start
after, so the repair lists the whole segment as one unreadable run (`the damaged segment header
and every entry after it`), records a skip over every sequence it could have held, and cuts the
segment to nothing. When the file is too short or all zeros, nothing says how many entries it
held, so the repair skips as many sequences as a full segment could hold; unused numbers do no
harm. Every entry of that segment and of the later ones is discarded, as for any
other damage. Any other offset or segment is refused, naming the first damaged entry and
the command to run instead. It:

1. verifies the whole log and refuses a format-1 segment by name, or a log with no damage
   (`the log in <dir> has no damaged entry; nothing to repair`, exit 0);
2. lists every frame it will discard once, one line per whole frame (sequence, segment,
   offset, size, operation and position key: slot, database and position) and one line per
   unreadable run of bytes. The listing goes to standard output and to `discarded.txt` in the
   aside directory. `discarded.txt` holds no values, but it is plaintext even on a sealed
   node, because op, slot, database, position, offsets and sizes are printed;
3. refuses before changing anything if the filesystem does not have enough free space to copy
   the files it changes aside and write `discarded.txt`: it names the bytes needed and the bytes
   free, and says to free space and run the same command again. The listing is written as it is
   produced, never held whole in memory, so a repair that discards a very long list of entries
   runs on a small host;
4. copies the damaged segment and the incarnation chain byte for byte into a new
   `<ring>/wal-repair-<UTC>/` directory beside `wal/`, mode `0700` with files mode `0600`, and
   writes `discarded.txt` there. Nothing original is changed before this copy is complete;
5. records a skip through the discarded sequences, merged with any earlier skip, so no
   discarded sequence is given to a new write; moves every later segment into the aside
   directory (highest number first); and cuts the damaged segment at the offset;
6. prints the summary and exits 0:

```text
repair-log: cut wal_00014.log at offset 66925270, after sequence 9811201 (every entry up to it is kept); moved 0 later segments; discarded 212 whole entries (sequences 9811203 to 9811414) and 77 unreadable bytes. No sequence up to 9811420 will be used again. The original files and the list of discarded entries (plaintext, no values) are in /var/lib/hoarddb/ring/wal-repair-20261219T101500Z/ (keep them until the node is healthy). Start the node as usual, with the same -config and environment.
```

"No sequence up to" can name a number millions above any the log used. That happens when the damage left no readable
entry and older segments had already been removed: the repair cannot read where the log ended, so it passes over every
number those segments could have used. The unused numbers cost nothing.

Keep the aside directory until the node is healthy: it holds the original damaged segment, the
later segments, the incarnation chain and `discarded.txt`. Nothing is deleted. Start the node as
usual when the repair exits 0.

#### While the repair runs

The repair holds the lock on the log directory until it exits; it does not lock the store. A
node started on the same data directory during the repair opens its store and then refuses at
its log, with:

```text
the log directory /var/lib/hoarddb/ring/wal is locked by another hoardDB process: a running node, or a hoarddb-server -repair-log run on this data directory. Stop that node, or wait for the repair to exit, then start this node again
```

That refusal does not touch the log. If a supervisor restarts the node on its own, every try is
refused the same way until the repair exits, so stop the node's service before you run the
repair. If the repair itself is stopped before it finishes (a kill, a crash, a power cut), it
leaves a `repair-in-progress` file in the log directory, and every start refuses with the
interrupted segment and offset, the aside directory and the exact command, until that command
is run again and finishes.

#### What the repair loses

It discards every entry from the damaged one to the end of the log: exactly the entries
`discarded.txt` lists, and the unreadable bytes it names. Every entry before the damage is kept,
and the store and the cluster state are not touched. On a single node the discarded entries are
gone for good unless you put back a copy of the ring directory taken while the node was stopped,
before the repair, or restore a dump. On a cluster member the node catches up from the other
members' copies before it serves the pairs it owns; writes to a database with replication
factor 1 that were in the discarded entries have no other copy and are lost.

After a crash during the repair, run the same command again. A rerun after the cut exits 0 with
`the log in <dir> has no damaged entry; nothing to repair`; a rerun after an earlier step
finishes the remaining steps in a new aside directory. If you would rather restore than
discard: on a single node, put back a copy of the ring directory taken while the node was
stopped, or restore a dump on an empty directory. A cluster member must keep its ring directory
and never put back an older copy of it; to rebuild it instead, follow
[If a member lost its data](cluster-add-a-node.md#if-a-member-lost-its-data). Do not move or
delete log segments by hand to get past the refusal: the node would start its log lower and
hand sequence numbers it has already acknowledged to new writes, and the other nodes could not
tell.

## Checking a dump

`hoarddb restore <file> --verify` reads the whole file once, checks the format, the counts
and the checksum, and prints the dump's consistency statement and the four counts. It
contacts no server, so it works with the database stopped, and it needs no running node.

## Restore a dump

Restore never merges into existing data. A ring that still holds the database refuses the
run before it writes anything, and the refusal names the two ways forward:

```sh
$ hoarddb restore app.hoarddump
This dump was taken online through a snapshot of every node: each node's data is from one moment, and entities that were on different nodes can be from different moments.
Left out of this file when it was dumped:
  users: User accounts are not in this file: this version of hoarddb does not dump them. Create the accounts again on the target cluster after the restore.
Restore refused: database "app" already holds 1 bucket (users), and restore never merges into existing data. Nothing was written.
Restore into a new name:  hoarddb restore app.hoarddump --db app --as app_restored
Or empty "app" first, then wait until 'show buckets in app' lists nothing:  drop bucket users in app
(There is no drop database statement yet, so the buckets are dropped one by one.)
```

The dump's own statement comes first, because a restore is not one moment either. Restoring
under another name leaves the original database alone:

```sh
$ hoarddb restore app.hoarddump --db app --as app_restored
This dump was taken online through a snapshot of every node: each node's data is from one moment, and entities that were on different nodes can be from different moments.
Left out of this file when it was dumped:
  users: User accounts are not in this file: this version of hoarddb does not dump them. Create the accounts again on the target cluster after the restore.
Restoring database app from app.hoarddump: databases 1, buckets 1, entities 3, elements 0
Restored app_restored.users: 3 entities, 0 elements
Restored app.hoarddump: databases 1, buckets 1, entities 3, elements 0 in <time>.
```

Every line goes to standard error, so `--json` can print its one object on standard output.
The list of what the file left out is printed again after the closing line.

### What restore does

1. It checks the whole file first, with no server involved: the same check `--verify` makes,
   of the format, the counts and the checksum. It prints the dump's consistency
   statement before anything else. A damaged or cut-off file never reaches the server, and
   the run exits `1`.
2. It reads the ring and refuses, before it creates anything, with exit `2` and text that
   names the fix. On a cluster it reads every member for this, as a dump does, because each
   member lists only the buckets it owns; the same `--fingerprint`, `--insecure` and
   `--member` rules apply. It refuses a database that already holds buckets (restore never merges and never
   overwrites — there is no flag for either and no `--resume`); a database whose buckets are
   still being dropped, because a name is free again only when its drop has finished (run
   'show buckets in <db>' until it lists nothing, then run restore again); a database that
   exists with another replication factor or storage; a database whose number of copies the
   target cannot hold (more than one copy needs at least three voters, and each copy a data
   member: form the cluster first); a link that cannot be created (see
   [Links between buckets](#links-between-buckets)).
3. It recreates each database and bucket with the same fields in the same order, then puts
   back every entity and every store element in the store's own order, so a fifo or lifo pops
   in its original order. It confirms each document's insert before it pushes into it.
   Aggregates are declared again, and the restore's own writes maintain them, so their values
   are whole when the run ends. Writes go through the member you named, which sends each one
   to its owner. A bucket that appears in the target between restore's check and its create is
   adopted when it has the same declaration; nothing else is merged. Do not write to the
   target while a restore runs.
4. It prints one line per bucket and a summary.

Restore needs a session that may create databases and buckets and write to them; a refusal
names the operation that was not allowed. The file must be a regular file that restore can
read more than once, so a pipe and standard input are refused.

### Restore fast with `--buffered`

`--buffered` creates each database buffered: one copy, and each write is answered before it
reaches disk, which makes the load much faster. The run ends by making each database
durable, which confirms every write it made before it answers:

```sh
$ hoarddb restore app.hoarddump --db app --as app_fast --buffered
This dump was taken online through a snapshot of every node: each node's data is from one moment, and entities that were on different nodes can be from different moments.
Left out of this file when it was dumped:
  users: User accounts are not in this file: this version of hoarddb does not dump them. Create the accounts again on the target cluster after the restore.
Restoring database app from app.hoarddump: databases 1, buckets 1, entities 3, elements 0
Restored app_fast.users: 3 entities, 0 elements
Restored app.hoarddump: databases 1, buckets 1, entities 3, elements 0 in <time>.
Left out of this file when it was dumped:
  users: User accounts are not in this file: this version of hoarddb does not dump them. Create the accounts again on the target cluster after the restore.
durable: confirmed on 1 node; database app_fast is now durable
```

A dump records each database's `storage` (`disk` or `memory`), so a restore recreates a
memory database in memory; it does not record durability, so a restore without the flag
creates durable databases. `--buffered` is refused, before anything is written and with
exit `2`, for a database of the dump that has more than one copy, and for a target that
already exists and is durable; the text names the command that works. An existing empty buffered database is
accepted. A power cut during the load can lose the last second of what the run wrote; restore
again under a new name with `--as`, or into a database whose buckets you dropped first, because
a restore never merges into a database that holds buckets;
[Durability](durability.md) has the whole trade. If the closing confirmation fails, the run
prints `durable: NOT confirmed:` with the node and the fix, and exits `8`.

### Links between buckets

A bucket field can be `of` another bucket. Restore creates the buckets that take part in a
link right after their database, the target first and empty, and fills them when it reaches
their records. Databases whose buckets link into each other (database a holds a bucket linked
to one in b, and b holds one linked to one in a) are created together, then every linked
bucket of theirs in one order, targets first, and only then is anything filled. It refuses,
before anything is created:

- A link to a bucket that is not in the dump, not reported by the dump as a dead link, and not on
  the target ring. A target on the
  ring is checked by name only: restore checks nothing about its fields or documents.
- Buckets that link to each other in a circle. The ring cannot make one, so a dump the ring
  wrote never holds it.

Any link from a bucket of one database to a bucket of another makes the two databases a
group, even a one-way link (z links into a): without `--db`, restore creates a group together
and restores it whole. With `--db`, a database whose links point into a database that is not
on the ring is refused, so databases that link into each other cannot be restored one at a
time; `--db a` alone works when nothing in `a` links out. A link from the selected database
into one that is already on the ring is fine.

### Large documents

A page of `list` holds at most 16 MiB of documents, and a ring node takes at most about 15.9 MiB
(16 MiB less 64 KiB) in one write, so a document is under the page size when it is written; a
document can grow past it later (an update that adds to a field) and two large documents do not
fit one page. When the ring refuses a page of the dump because its first document alone is over
the page (`RESULT_TOO_LARGE`), `dump` lists the same page again with only the ids, reads each document
by key, writes it as any other and goes on with full pages. `restore` sends such a document on
its own. A document whose own read is refused as too large cannot be in a dump: the run stops with
`Document "<id>" of <db>.<bucket> cannot be read in one frame, so the dump cannot carry it. Shrink
or delete that document, then dump again.`, exit 2 and no file, so a document is never left out
silently.

The ring takes a store element of at most 1 MiB, so a dump the ring wrote holds none bigger. A
dump edited by hand to hold a bigger one is refused at that element (exit `2`) and the restore
stops there.

### Links whose bucket was dropped

A field can still be `of` a bucket that was dropped, and this release has no statement that removes the link
from the field. The dump writes such a field as it is and lists it under `dead-link` (a field whose
link `describe bucket` prints as `<unavailable>`, or whose target the ring no longer describes).
`restore --verify` runs restore's link check with no server, so `Verified` means restore will not
refuse the file for a link, apart from what the target holds (a link to a database that is not in the file is checked against the target ring only when you restore). `restore` creates each of those fields with the same store type and no
link, restores its elements as written, and prints one line for it:

```text
Bucket "Room" field "Members" of database "lnk" was created without its link: the bucket it linked to was gone (or hidden from the session that dumped it) when the dump was taken. Its elements are restored as written.
```

`--json` counts them as `links_dropped`. A dump of one bucket (`--db app --bucket Room`) whose fields link
to buckets it leaves out prints a line for each of the first five, because restore refuses such a file
(a link to a bucket that is not in the file): dump the whole database instead. No stored element is lost; the restored declaration differs
from the source by a link that pointed nowhere. A session that may not describe a bucket sees its
links as `<unavailable>` too, so dump as a user who may see every database if a live link must stay.

A bucket created empty for a link is open to writers until the restore reaches it. Restore
reads one entry before it fills such a bucket and refuses (exit `2`) if anything is there; a
writer can still insert between that read and the first insert, as for any bucket. Restore
reads a group's database again when the file reaches it and refuses it if it holds a bucket
the restore did not make; a writer that adds one after that read is not noticed. Restore
keeps one record in memory for each bucket that declares or is the target of a link, so its
memory grows with the number of buckets a restore creates.

With `--as`, a link written `<Database>.<Bucket>` that names the renamed database follows the
new name.

### Flags

| Flag | What it does |
|---|---|
| `<file>` | The dump to restore. One file. |
| `--db <name>` | Restore only this database of the dump. Without it, every database in the file. |
| `--as <new name>` | Restore the database `--db` selects under this name. It needs `--db`. |
| `--buffered` | Create each database buffered and make it durable at the end ([Restore fast](#restore-fast-with---buffered)). |
| `--verify` | Only check the file; contact no server. |
| `--json` | Print one JSON object to standard output as well as the text lines. Its first member is `format_version`, `1`. |
| `--member <node id>=<host:port>` | The client address of a cluster member that publishes none. Repeat for each such member. |
| `--address`, `--user`, `--password`, `--fingerprint`, `--insecure` | The connection, as [Get started](getting-started.md#connect-the-cli) shows. On a cluster, repeat `--fingerprint` once for each member. |

The object of a completed restore holds `file`, `databases`, `buckets`, `entities`,
`elements`, `blob_fields_left_empty` (always 0 for a dump of this release), `aggregates_rebuilding`
(the number of aggregates declared; the name is kept for scripts, and nothing is rebuilding
when the run ends), `consistency` (its `word` and `statement`) and `left_out` (the file's
list, empty for a file of format 1); when the file has a queue field it adds
`queue_messages_left_out` and `queue_messages_left_out_text`; a run that wrote into a buffered database adds
`database_durability`, one `{database, durability, synced_nodes}` for each, and `durable_error` when the
confirmation failed. A run that failed prints `error`, `exit` and `state`, which
is what it left behind.

### When a restore stops

A restore that stops after it began writing leaves the databases and buckets it created so
far on the ring. It prints what it created: the databases written in full, the database in
progress with its complete buckets by name (the first 10, then "and N more"), the one
bucket that is not complete, the buckets it created empty ahead of their turn because
another bucket links to them, documents that exist without their stores, and a torn-group
note when a store frame failed or was not confirmed. A bucket is filled completely before
the next one starts, except for the buckets created ahead for links.

Running the same restore again is refused, because the target is no longer empty. Recovery
is per database, and the run prints one command per unfinished database: `hoarddb restore
<file> --db <name> --as <new name>` for the database in progress, `hoarddb restore <file>
--db <name>` for one it never started, and nothing for one it finished. Or drop the buckets
it names, wait until 'show buckets in <db>' lists nothing, and run the same restore again.

The commands are not quoted for a shell: add quotes yourself for a name or path that holds
a space or another shell character. A bucket whose name contains a space cannot be addressed
by any statement, so a drop command that names it cannot be typed as printed; restore under
a new name with `--as` instead.

For databases that link into each other, no command restores one of them alone and leaves the
others right (they would stay linked to the buckets left behind), so the run prints none for
them: drop every bucket in each of them, wait until `show buckets in <database>` lists nothing
for each, and run the same restore again.

Do not run two restores of one dump into one ring at once: each document is won by one of
them and the loser stops, so one or both stop, and a fifo is never pushed into twice. Wait
for drops to finish before restoring into the name of a dropped bucket. Ctrl-C stops the
restore at the next call it makes and exits `4`.

### Exit codes (restore)

| Code | Meaning |
|---|---|
| `0` | Restored everything the file holds. |
| `1` | Usage or unreadable input: a flag, a damaged or cut-off file, a file that is not a regular file, a file that changed while it was being restored, or a cluster member with no client address (give it with `--member`). |
| `2` | The ring refused: a pre-write refusal above, or a write the ring refused. The text names the entity, the operation and the server's reason. |
| `4` | Interrupted. |
| `6` | The connection to the address you gave, or to another member, failed. |
| `7` | Sign-in failed, on the address you gave or on another member. |
| `8` | The outcome is unknown: a frame was sent and never answered, even after the resends; or, before anything was written, a target database has data on a member that is down; or the closing confirmation of a `--buffered` restore failed. Read before you re-run. |

Restore never exits `3`.

### What is not carried

- **Users and roles.** A dump holds neither; create them on the target before or after the
  restore.
- **Aggregate values.** The restore's own writes rebuild them from the documents.
- **Queue messages under a lease, and dead-lettered ones.** Without `--settle-queues` they are in
  the file's list as `queue-messages`, which restore prints; with it, the ones whose lease had run
  out are given back and may be missing. A file of format 1 has no list; for it, restore
  prints `Queue messages that were claimed or dead-lettered when the dump ran are not in this file, so they are not restored.`
- **Blob payloads of a format 1 file.** A format 1 file names its
  `blobStore` fields as left empty, and restore prints `Bucket <db>.<bucket> field <field> (blobStore): payloads are not in a dump, so this field restored empty.` once per field.
- **The dedupe window.** It is not in a dump.
- **Anything the user who ran the dump could not see.**

A restore is not one moment either: it carries the dump's own statement forward.


## Move a node that ran without a cluster

Releases before this one could start a node without a cluster. Its data directory holds
`users.json` (the old single-node user list) or
`auth.token.key` (the old single-node password key file). This release does not read either: it refuses to start on such a directory, names the file
it found, and changes nothing. The data comes across by a dump and a restore:

1. Start the hoardDB release that wrote the directory on it, and run `hoarddb dump --out backup.hoarddump`
   with that release's `hoarddb`. If it says the node publishes no client address, add
   `--member <node id>=<host:port>`.
2. Stop that node and start this release on an empty data directory.
3. Run `hoarddb restore backup.hoarddump`, then create the users again: users are not in a dump.

A cluster member's directory is different. A cluster member's directory may hold
`auth.token.key` (the old single-node password key file) beside its `auth.cluster.pepper`; that
is a harmless leftover and the start only says so. A `users.json` beside the pepper is refused
until you move it out of the data directory, because its accounts are not in the cluster.
