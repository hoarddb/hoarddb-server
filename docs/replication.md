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
and the refusal names which is missing.

## Raise the factor

A factor can be raised on a database that already holds data:

```text
[h]oardDB> alter database app { replication_factor: 2 }
```

The new copies are made in the background, and `describe database app` shows how
many are ready. A lower factor is refused; a database that needs fewer copies is
dumped, created again and restored.

## The log grows until you free it

Every ring node keeps a write-ahead log, in `wal/` inside `ring/` under its data
directory, and appends each write to it. No pass shortens the log by itself, so it
grows for as long as the node takes writes, and a restart does not reset it (each
start begins a new segment and leaves the old ones in place). The log is also
replayed at every start from the earliest position any of the node's copies still
needs, so a long log is a slower start too.

### Free the log once

A node removes the part of its log that nothing needs when you ask it to, once per
request. In the node's data directory:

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

### Settings that do not bound the log

- `replication.retained_log_seconds` (`HOARDDB_REPLICATION_RETAINED_LOG_SECONDS`)
  and `replication.log_max_bytes` (`HOARDDB_REPLICATION_LOG_MAX_BYTES`) are
  accepted and bound nothing.
- `replication.retention_check_seconds` (`HOARDDB_REPLICATION_RETENTION_CHECK_SECONDS`)
  sets the tick of the node's background reclaim work (dedupe entries past
  `replication.dedupe_window`, retired fields, dropped buckets, expired records).
  A tick removes log segments only while `ring/CUT_LOG_ONCE` exists.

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
taking writes. Plan for the log in the node's disk budget: there is no setting
that caps it, and a cut runs only when you arm one.

## Restart a node

Stop one node at a time. A node that gets `SIGTERM` (or `hoarddb-server` stopped with Ctrl-C) does
not exit at once: it refuses new writes with `STOPPING`, waits for its copies to hold every write it
acknowledged, and then exits. The wait is at most `replication.stop_drain_ms` (8000 by default;
0 turns it off). When copies were behind, the server log says `stop: draining` as the wait starts
and `stop: drained` once every copy is current; a stop with nothing owed logs neither.

1. Stop the node. A client that writes meanwhile gets a `STOPPING` error (exit code 8) and can
   send the same write again under the same request id, which is safe. The Go driver will retry
   it by itself in a coming release; until then the client's own code does.
2. Start it. Run `status` on it and wait for `Catch-up: 0 pairs behind`.
3. Only then stop the next node.

What the wait cannot do: it cannot reach a copy that is down for good, so the log says
`stop: not draining` and names the copy, and it does not apply to a database that keeps one copy.
Writes to the slots the stopped node owns still fail for a few seconds, until the cluster commits
the node down and moves them. When the member that leads the cluster stops, the others elect a new
leader. Until they have, every member refuses writes with `NO_QUORUM`; the drivers retry it. A node that was just started has to hear from its copies before the
wait can end, which is why step 2 comes before step 3.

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

- **A cluster cannot shrink while it holds data.** No member can be taken out, so
  plan the number of members you need before you fill the cluster.
