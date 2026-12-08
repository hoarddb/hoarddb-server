# Replication

A database names how many copies of its data the cluster keeps, when
you create it:

```text
create database app { replication_factor: 2 }
```

Leave the option out and the database has one copy (the node's default). There is
nothing to set per bucket: every bucket of a database follows the database's
factor. A factor can be raised afterwards, and a lower factor is refused in this
build:

```text
[h]oardDB> alter database app { replication_factor: 2 }
```

The new copies are made in the background and `describe database app` shows how
many are ready. A factor the cluster cannot hold is refused before anything is written:
a factor above 1 needs at least 3 voters (witnesses count) and as many data
nodes as copies, and the refusal names which is missing. `show databases` and `describe database app`
print each database's factor.

A server given `HOARDDB_REPLICATION_FACTOR` above 1, or `HOARDDB_SEED_NODES`, without
`HOARDDB_CLUSTER_ENABLED=true` refuses to start. Copies are set on the database as above,
and [Configuration](configuration.md#replication-factor) names the settings that replace it.

## What works today

- One node, one copy. This is the normal way to start.
- Forming a cluster. Start the members on fresh data directories, `join` each
  one, and only then `create database`. `promote <node>` gives a vote to a node
  that joined without one, and `nodes` and `status` show the members, the leader
  and the epoch. [Configuration](configuration.md#cluster-mode) has the steps.

## The log only grows

Every ring node keeps a write-ahead log, in `wal/` inside `ring/` under its data
directory, and appends each write to it. Nothing removes a segment in this build:
no pass, statement or flag shortens the log, so it grows for as long as the node
takes writes, and a restart does not reset it (each start begins a new segment
and leaves the old ones in place). The log is also replayed at every start from
the earliest position any of the node's copies still needs, so a long log is a
slower start too.

Three settings near this page do not change that:

- `replication.retained_log_seconds` (`HOARDDB_REPLICATION_RETAINED_LOG_SECONDS`)
  and `replication.log_max_bytes` (`HOARDDB_REPLICATION_LOG_MAX_BYTES`) are
  accepted and bound nothing.
- `HOARDDB_WAL_RETENTION_INTERVAL` (`server.wal_retention_seconds`) set a
  retention pass in the earlier stack, which a ring node never runs.
- `replication.retention_check_seconds` (`HOARDDB_REPLICATION_RETENTION_CHECK_SECONDS`)
  sets the tick of the node's background reclaim work (dedupe entries past
  `replication.dedupe_window`, retired fields, dropped buckets, expired records),
  and that tick removes no log segment.

What an operator can do about it today:

- Measure it. `hoarddb_node_log_bytes` and `hoarddb_node_log_segments` give the size of
  the ring log (`ring/wal/` under the data directory) and its segment count, and
  `hoarddb_node_log_reclaimable_bytes` says how much of it is below the lowest position this
  node's own slots and catch-ups still need. It is a measure only: this build removes
  nothing, and the figure leaves out what other copies of your buckets need. The same facts
  are in the INFO line at the end of every start, which also names the slot and database that
  holds the rest. `hoarddb_node_disk_used_bytes` shows the filesystem filling, log included.
- Free space on this node, or grow its volume, before the disk high-water mark of
  `server.disk_high_water_pct` (85 by default). At that mark the node copies in no
  bucket it does not already hold and votes against a new member, though it keeps
  writing to the buckets it holds. Adding a member does not free space on this one.

A node whose disk fills cannot append to its log or commit to its store, and stops
taking writes. Plan for the log in the node's disk budget: there is no setting
that caps it.

## What does not work yet

A cluster cannot shrink while it holds data, and a database with more
than one copy is not yet a promise that every copy is written and readable.

- `join` on a cluster that holds data copies the node's pairs to it and then
  activates it, and has no cancel. Only a cluster of 3 or more nodes whose
  databases were created at a factor of 2 or more can take one; with a one-copy
  database `join` refuses ([Add a node](cluster-add-a-node.md)).
- `leave` and `remove-node` parse and are refused, so a member cannot be taken
  out. `show replication` and `show placement` are refused too.
- `replace-node <node> --with <node>@<addr> --key-id <key id>` brings back a member that lost its
  data, under its own id and at its own address, while the cluster holds data; a
  bucket whose declaration was on that member is not recovered
  ([If a member lost its data](cluster-add-a-node.md#if-a-member-lost-its-data)).
- `status seeding`, `seeding retry` and `seeding forget` run on a node that
  belongs to a cluster.

[Limitations](limitations.md#cluster) lists what is missing in full.
