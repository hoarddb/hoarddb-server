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

## The log only grows

Every ring node keeps a write-ahead log, in `wal/` inside `ring/` under its data
directory, and appends each write to it. Nothing removes a segment: no pass,
statement or flag shortens the log, so it grows for as long as the node
takes writes, and a restart does not reset it (each start begins a new segment
and leaves the old ones in place). The log is also replayed at every start from
the earliest position any of the node's copies still needs, so a long log is a
slower start too.

Three settings near this page do not change that:

- `replication.retained_log_seconds` (`HOARDDB_REPLICATION_RETAINED_LOG_SECONDS`)
  and `replication.log_max_bytes` (`HOARDDB_REPLICATION_LOG_MAX_BYTES`) are
  accepted and bound nothing.
- `replication.retention_check_seconds` (`HOARDDB_REPLICATION_RETENTION_CHECK_SECONDS`)
  sets the tick of the node's background reclaim work (dedupe entries past
  `replication.dedupe_window`, retired fields, dropped buckets, expired records),
  and that tick removes no log segment.

What an operator can do:

- Measure it. `hoarddb_node_log_bytes` and `hoarddb_node_log_segments` give the size of
  the ring log (`ring/wal/` under the data directory) and its segment count, and
  `hoarddb_node_log_reclaimable_bytes` says how much of it is below the lowest position this
  node's own slots and catch-ups still need. It is a measure only: nothing removes it, and
  the figure leaves out what other copies of your buckets need. The same facts
  are in the INFO line at the end of every start, which also names the slot and database that
  holds the rest. `hoarddb_node_disk_used_bytes` shows the filesystem filling, log included.
- Free space on this node, or grow its volume, before the disk high-water mark of
  `server.disk_high_water_pct` (85 by default). At that mark the node copies in no
  bucket it does not already hold and votes against a new member, though it keeps
  writing to the buckets it holds. Adding a member does not free space on this one.

A node whose disk fills cannot append to its log or commit to its store, and stops
taking writes. Plan for the log in the node's disk budget: there is no setting
that caps it.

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
the node down and moves them. A node that was just started has to hear from its copies before the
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
