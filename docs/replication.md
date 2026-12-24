# Replication

A database names how many copies of its data the cluster keeps, when
you create it:

```text
create database app { replication_factor: 2 }
```

Leave the option out and the database has one copy (the node's default). There is
nothing to set per bucket: every bucket of a database follows the database's
factor. `show databases` and `describe database app` print each database's factor.

A factor the cluster cannot hold is refused before anything is written: a factor
above 1 needs at least 3 voters (witnesses count) and as many data nodes as copies,
and the refusal names which is missing. A memory or buffered database keeps one copy
and refuses a higher factor.

## Raise the factor

A factor can be raised on a database that already holds data:

```text
[h]oardDB> alter database app { replication_factor: 2 }
```

The new copies are made in the background, and `describe database app` shows how
many are ready. A lower factor is refused; a database that needs fewer copies is
dumped, created again and restored.

## How long the log is kept

Every ring node keeps a write-ahead log, in `wal/` inside `ring/` under its data
directory, and appends each write to it. At every retention tick the node removes,
by itself, the log segments that are older than `replication.retained_log_seconds`
(1800 by default) or that take the log past `replication.log_max_bytes` (4 GiB by
default, spare segment included), whichever binds first, once nothing needs them.
A restart does not reset the log (each start begins a new segment and leaves the
old ones in place). The log is replayed at every start from the earliest position
any of the node's copies still needs, so a long log is a slower start too.
A damaged entry in any segment, the newest one included, is refused at start when whole
entries follow it; [Backup and restore](backup-restore.md#when-the-log-refuses-a-damaged-entry)
has the refusal and the repair.

**The window is not a safety margin.** What every member, restart and catch-up
needs is kept whatever the window says, so a short window, or 0, loses no write.
The window only keeps recent log on disk beyond that need, and spaces the passes on
a node that writes little. It is approximate after a power cut: the newest segment's
modification time may not have reached the disk, and a segment that looks older than
it is can then go sooner.

**The cap is a target, not a guarantee.** The node removes a segment only when
the same checks as a [cut you ask for](#free-the-log-once) pass, so the log grows
past the cap while one of them holds. The node logs one warning for each kind of
reason, naming what holds the log and what ends it, for as long as the log is over
the cap. The reasons that last longest:

- a member is down and this node holds a slot of a database that keeps more than one
  copy: this holds the log until the cluster declares the member dead, 10 minutes after
  it went down (a fixed value, see [Defaults](defaults.md)); a cluster that cannot
  commit that holds the log until you run `replace-node <node> --with <node>@<addr> --key-id <key id>`,
- a copy is behind or does not answer, a member is joining or leaving, a slot is
  being copied or handed over (the list under "Free the log once" below).

Set `replication.retained_log_seconds: 0` to keep only what the node needs. Set
both settings very large to keep the whole log. The start refuses a negative
window and a cap below 192 MiB (three segments), naming the key.

### Try it

Start one node that keeps 60 seconds and 192 MiB, with a 5-second tick so you do not wait a minute:

    HOARDDB_ROOT_PASSWORD='example-password-12' \
    HOARDDB_REPLICATION_RETAINED_LOG_SECONDS=60 \
    HOARDDB_REPLICATION_LOG_MAX_BYTES=201326592 \
    HOARDDB_REPLICATION_RETENTION_CHECK_SECONDS=5 \
    ./hoarddb-server

The start line about the log now says what the node does by itself:

    INFO the log holds 128.0 MiB in 1 segment (first log sequence 1, oldest segment written 1s ago); up to 0 bytes of the log could be freed; the node removes by itself what is older than 1m0s or over 192.0 MiB once nothing needs it.

In a second terminal, create a bucket and load a file of about 400 MiB (any BSON file whose documents
have an `_id` will do; see [Load a file](ingest.md) for `ingest`), then list the log and read its size:

    export HOARDDB_ROOT_USER=admin HOARDDB_ROOT_PASSWORD='example-password-12'
    ./hoarddb -insecure -c 'create database app' -c 'create bucket users in app { Name string }'
    ./hoarddb ingest users.bson --into app.users --insecure
    ls -l data/ring/wal | awk '{print $5, $9}'
    curl -s localhost:9433/metrics | grep '^hoarddb_node_log_bytes'

The load writes the log past the cap, 64 MiB at a time; the first segments are gone while the
file loads, and after the load and one more tick the log is at the cap:

    42 incarnation.bson
    67108204 wal_00007.log
    67108864 wal_00008.log
    67108864 wal_spare.ready
    hoarddb_node_log_bytes 2.01325932e+08

The server log has one line for each removal:

    INFO log retention: removed 1 segment (64.0 MiB) older than 1m0s or over 192.0 MiB, below log sequence 382235; the log now holds 192.0 MiB in 2 segments.

### Free the log once

The automatic removal above waits for nothing you do. To free everything the node
does not need now, whatever the two settings say, ask for it once. In the node's data directory:

    touch ring/CUT_LOG_ONCE

The node sees the file at its next retention tick (60 seconds by default,
`replication.retention_check_seconds`), removes the log segments it can, deletes the
file and writes one line to `ring/CUT_LOG_STATUS`. The same line is in the node's log:

    2026-12-15T11:19:00Z done: log cut: removed 121 segments (7.6 GiB) below log sequence 9402118; the log now holds 312.0 MiB in 5 segments. ...

To free the log again later, create the file again. Each node has its own log, so
arm each node whose log you want shorter. No statement, flag or restart is involved.

A cut runs only when the node can tell that no other member needs what it would
remove. Before the first segment goes, the node syncs its store and asks every other
copy of every slot it holds, whether it owns the slot or only copies it, for the
position that copy has applied. The cut waits, and `ring/CUT_LOG_STATUS` says
`waiting:` with the reason and what ends the wait, while

- the cluster has not been finalized to version 8 (`finalize to 8`, see
  [Compatibility](compatibility.md)),
- a member is down and this node holds a slot of a database that keeps more than
  one copy (a node whose databases all keep one copy does not wait for a member
  that is down), or a copy does not answer,
- a member is joining or leaving, the node is handing a slot over, or it still has
  its record of a slot it gave to another member: the member that takes a slot over
  is brought level from the log of the member that held it,
- a copy of one of this node's slots is behind, replaying its log after a restart,
  or being copied,
- this node is sending a slot to another member, or one of its own slots is not ready.

The node tries again at every tick, so a cut that waits runs by itself once the
cluster is whole and level. It stays armed for 24 hours; after that the status line
says `expired:` and nothing more is cut until you create the file again. To stop a
cut that is waiting, remove `ring/CUT_LOG_ONCE`.

What stays in the log after a cut: records not yet synced to disk, everything a
catch-up this node is serving still reads, and everything from the oldest record
that a slot of this node has in the log and has not applied. A slot that is only
idle does not hold the log. The status line names what holds
the rest.

A node that needs records a log no longer holds cannot be caught up from that log
(`LOG_BELOW_HORIZON`). The slot has to be copied whole to it from a member that
holds it; `status seeding` on that node shows the copy. Until the copy is done, a
slot that node holds a copy of is served by its owner, and a slot that node owns is
not served.

### The settings

- `replication.retained_log_seconds` (`HOARDDB_REPLICATION_RETAINED_LOG_SECONDS`) and
  `replication.log_max_bytes` (`HOARDDB_REPLICATION_LOG_MAX_BYTES`) bound the log as
  described above; the tick `ring/CUT_LOG_ONCE` is read at is the same one.
- `replication.retention_check_seconds` (`HOARDDB_REPLICATION_RETENTION_CHECK_SECONDS`)
  sets the tick of the node's background work: the log pass, dedupe entries past
  `replication.dedupe_window`, retired fields, dropped buckets, expired records.

### Watch the log

- `hoarddb_node_log_bytes` and `hoarddb_node_log_segments` give the size of
  the ring log (`ring/wal/` under the data directory) and its segment count, and
  `hoarddb_node_log_reclaimable_bytes` says how much of it a cut could free. That figure
  is an upper bound: a cut also waits for the other copies of this node's slots, which
  the figure does not look at. The same facts are in the INFO line at the end of every
  start, which names what holds the rest and, when a cut would not run now, why.
  `hoarddb_node_disk_used_bytes` shows the filesystem filling, log included.
- Free the log, free other space on this node, or grow its volume, before the disk
  high-water mark of `server.disk_high_water_pct` (85 by default). At that mark the
  node copies in no bucket it does not already hold and votes against a new member,
  though it keeps writing to the buckets it holds. Adding a member does not free
  space on this one.

A node whose disk fills cannot append to its log or commit to its store, and stops
taking writes. Plan for the log in the node's disk budget: `replication.log_max_bytes` is a target,
and while a reason above holds the log, the disk is the only bound.

## Reads from a copy

The owner of a document answers every read of it. To let a ready copy on the node you are
connected to answer one read instead, add `local: true`:

```text
[h]oardDB [app]> db.User["ada"].get({local: true})
[h]oardDB [app]> db.Message.list({expand: {Author: true}, local: true, limit: 10})
```

On a list, `local: true` applies to the documents that `expand` reads
([Data types](data-types.md#reading-the-documents-a-list-points-at)); a bucket list that expands
nothing is refused with it, because its rows always come from the owner.

The Go client takes the same flag per key on a get-many (`Local: true`). The reply says
`served: local` when the copy answered and `served: owner` when it did not: a copy that is still
being filled, or a node that holds no copy, asks the owner. The shell prints that line under an
expanded list. A copy can lag the owner by the replication delay, so a local read may miss the
latest write.

The cluster setting `stale_reads` does the same for every read by id at once. It is off by
default, and a configuration file or environment variable that sets it is refused at start.

## What an answered write promises

A write to a durable database is answered only once it is on disk on the node that owns the document.
It then waits for a majority of the database's copies: one copy at `replication_factor` 1, two at 2 or 3.
The answer says how that went:

- **`applied`** means a majority has it.
- **`applied_degraded`** means the write is stored, but fewer copies confirmed within
  `replication.wc_timeout_ms` (5000 by default), because a copy is down or slow. The shell adds
  `(applied_degraded: 1 copies confirmed, ...)` to the answer. The other copies catch up in the background.

An answered write can still be lost when the nodes that hold it are lost before the others have it:

- **After a network cut.** A node cut off from the majority goes on answering writes for up to about
  half a second. Those writes are lost when the other members take over. On three nodes, with two
  copies or more, they are answered `applied_degraded`. With five voters and three copies one can be answered `applied`, when
  the owner and one other copy are cut off together.
- **When the only holder of an `applied_degraded` write stays down** for 10 minutes, or is given up
  with `replace-node` ([Restart a node](#restart-a-node)).
- **When a database keeps one copy** and the node that holds it is lost.

After a network cut, read back the writes that must not be lost, or send them again as an `upsert`.

## Restart a node

Stop one node at a time. A node that gets `SIGTERM` (or `hoarddb-server` stopped with Ctrl-C) does
not exit at once: it refuses new writes with `STOPPING`, waits for its copies to hold every write it
acknowledged, and then exits. The wait is at most `replication.stop_drain_ms` (8000 by default;
0 turns it off). When copies were behind, the server log says `stop: draining` as the wait starts
and `stop: drained` once every copy is current; a stop with nothing owed logs neither.

Start the node again within 10 minutes. After that the cluster has declared it dead, and it comes back
only through `replace-node`
([If a member was down for more than 10 minutes](cluster-add-a-node.md#if-a-member-was-down-for-more-than-10-minutes)).

1. Stop the node. A client that writes meanwhile gets a `STOPPING` error (exit code 8) and can
   send the same write again under the same request id, which is safe. The Go driver
   retries it by itself from v0.6.0.
2. Start it. Run `status` on it and wait for `Catch-up: 0 pairs behind`.
3. Only then stop the next node.

What the wait cannot do: it cannot reach a copy that is down for good, so the log says
`stop: not draining` and names the copy, and it does not apply to a database that keeps one copy.
Writes to the slots the stopped node owns still fail for a few seconds, until the cluster commits
the node down and moves them. When the member that leads the cluster stops, the others elect a new
leader. Until they have, every member refuses writes with `NO_QUORUM`; the drivers retry it. A node that was just started has to hear from its copies before the
wait can end, which is why step 2 comes before step 3.

If the second node stops, or fails, before the first one reads `0 pairs behind`, it may hold writes
that no running node has. The first node then refuses the slots concerned with `UNAVAILABLE`
instead of answering without those writes:

```
slot 2853 of database "app" waits for n1, which is down: n1 may have ordered writes on this slot while this node was away or catching up, and they may be on no live member. Nothing was written, so a retry with the same request id is safe. Start n1 again: the slot opens as soon as n1 has answered. If n1 stays down the slot opens without it in 8m40s and what only n1 held is lost; 'replace-node n1 --with n1@<addr> --key-id <key id>' gives up n1's copy now. Run 'nodes' to see n1
```

Start the node it names again. The slots open once that node has answered, with the writes
it holds. Restarting the node that refuses does not help: it goes on with the wait, and each restart
counts as one minute of it. If the named node stays down, the slots open without it after 10 minutes
and the writes only it held are lost. If its data is gone, `replace-node` puts an empty node in its
place, which gives up the old copy and ends the wait
([If a member lost its data](cluster-add-a-node.md#if-a-member-lost-its-data)). With
three nodes and two copies of each document, about a third of a database's slots can be refused this
way; the rest are served.

## Members with data

Every node is a cluster member; one node with no settings is a cluster of one.
Form a cluster on fresh data directories, `join` each member, and only then
`create database` ([Configuration](configuration.md#cluster-mode)).

- **A join on a cluster that holds data copies the node's pairs and then activates
  it, and has no cancel.** Only a cluster of 3 or more nodes whose databases were
  created at a factor of 2 or more can take a node while the database holds data;
  with a one-copy database `join` refuses and names the database
  ([Add a node](cluster-add-a-node.md)).
- **`promote <node>` gives a vote** to a node that joined without one, while the
  cluster has a free voter slot.
- **`replace-node <node> --with <node>@<addr> --key-id <key id>` brings back a
  member that lost its data**, under its own id and at its own address, while the
  cluster holds data; a bucket whose declaration was on that member is not recovered
  ([If a member lost its data](cluster-add-a-node.md#if-a-member-lost-its-data)).
- **`status seeding`, `seeding retry` and `seeding forget` run on a node that
  belongs to a cluster.** `nodes` and `status` show the members, the leader, the
  epoch and how far a restarted member's copies are behind.

- **No shell statement takes a member out yet.** A cluster that holds data cannot
  shrink from the shell in this release, so plan the number of members you need
  before you fill the cluster.
