# Durability: buffered and memory databases

Every database is **durable** unless you say otherwise: hoardDB answers a write only after
the write is on disk on the node that owns the document, so an answered write survives a
power cut. With two copies or more it also waits for a majority of the copies, and answers
`applied_degraded` when they do not confirm in time
([What an answered write promises](replication.md#what-an-answered-write-promises)). A **buffered** database trades that for speed. It answers a
write as soon as the write is applied, and the node writes the log to disk in the
background, within 100 ms and never more than about one second behind. A **memory**
database keeps its documents only in the node's memory and loses them on a restart;
[Memory databases](#memory-databases) shows how to create one and what it costs.

Use a buffered database for a load you can run again: a first import, a restore, a nightly
rebuild. Keep the default for data you cannot load again.

## What a buffered database costs you

- **A power cut or a kernel crash can lose the last second of answered writes.** What is
  lost is always the newest writes of each writer, never one in the middle, and the store
  never holds a write the log lost.
- **A process kill loses nothing.** Killing `hoarddb-server` (a crash of the program, a
  `kill -9`, the out-of-memory killer) leaves every answered write in the operating
  system's hands, and a restart keeps it.
- **A buffered database keeps one copy.** `replication_factor` above 1 is refused for it, so
  a lost node is a lost database until you restore it. Make it durable before you raise the
  factor.
- **A position can repeat after a crash.** The `position` an answered write returns is not
  a promise after a power cut: the sequence numbers of the lost writes are handed out
  again, so a position you saved for a lost write can later name a different write.

If the node cannot write its log to disk, it logs which buffered databases may have lost
writes, refuses every write until it restarts, and a restart on the same data directory
keeps every write the log holds.

## Create one

```text
[h]oardDB> create database import { replication_factor: 1, durability: buffered }
OK  created database import (replication factor 1, durability: buffered)
Writes are answered before they reach disk: a crash can lose up to about 1 s of them. When the load is done run 'alter database import { durability: durable }'
Next: use import
Then: create bucket <name> { Name string, Purchases fifoStore }   (declare every field)
[h]oardDB> describe database import
DATABASE import
---
Id:                 <id>
Replication factor: 1
Storage:            disk
Durability:         buffered (a crash can lose up to about 1 s of answered writes)
Buckets:            0
```

`describe database` prints `Durability:         durable` for every other database. The mode is
set when the database is created; making a durable database buffered is refused.

## Confirm what you wrote

Writes answered by a buffered database are not confirmed on disk until you ask. Two things
ask:

```text
[h]oardDB> alter database import { durability: durable }
OK  database import is durable: writes answered while it was buffered are on disk on 1 nodes, and every later write is on disk before it is answered
```

`alter database ... { durability: durable }` first confirms that every write answered so
far is on disk on every node, then makes the database durable for good. It is safe to run
again: on a database that is already durable it only confirms again. One alter changes one
option, so a factor is raised in a second statement.

A node that is down, or that cannot write its log, makes the alter refuse and name the node
and what to do. Nothing is lost by asking; run it again once the node is back.

The drivers carry the same confirmation as `SyncDatabase`, which confirms without changing
the mode, and it is accepted on a durable database too.

## Load into a buffered database

`hoarddb restore` and `hoarddb ingest` take `--buffered`, and both end by confirming what
they wrote, so a load that finishes is on disk.

```sh
$ hoarddb restore app.hoarddump --db app --as app_fast --buffered
...
Restored app.hoarddump: databases 1, buckets 1, entities 3, elements 0 in <time>.
durable: confirmed on 1 node; database app_fast is now durable

$ hoarddb ingest events.bson --into import.events --buffered
ingest: events.bson → import.events — 100000 read, 100000 written in <time>
  created database import
durable: confirmed on 1 node (database import stays buffered: when the last file is loaded run 'alter database import { durability: durable }')
```

A restore ends by making each database durable. An ingest loads one file, so it leaves the
database buffered, and the next file goes into the same database; end the last load with the
alter. Both refuse an existing **durable** database before writing anything and print the
command that loads it as it is or into a new database.

An ingest that does not finish is run again as it was: every write is an upsert by `_id`, so
the documents that arrived are not added twice, and the run that finishes ends with the
confirmation. A restore that stopped is not run again as it was, because a restore refuses a
database that already holds buckets. Restore it again under a new name with `--as`, or into a
database whose buckets you dropped first, and run `alter database <name> { durability: durable }`
on the database that was left buffered so its writes are confirmed. The report of a stopped
restore names each such database.

## Memory databases

`create database cache { replication_factor: 1, storage: memory }` makes a database whose documents live
in the node's memory and are never written to the log, so a write is answered without waiting for the
disk. The buckets you declare in it are written to disk like any other, so after a restart the database
and its buckets exist and are empty. The node logs one line per memory database when it starts, for example
`database cache (storage: memory) restarted empty: 3 buckets, 0 documents`.

```text
[h]oardDB> create database cache { replication_factor: 1, storage: memory }
OK  created database cache (replication factor 1, storage memory; the data is lost on restart, the buckets stay)
Next: use cache
Then: create bucket <name> { Name string, Purchases fifoStore }   (declare every field)
[h]oardDB> describe database cache
DATABASE cache
---
Id:                       <id>
Replication factor:       1
Storage:                  memory
Durability:               durable
Memory store (this node): <used> bytes of <cap>, shared by every memory database on this node
Buckets:                  0
```

`describe database` prints the `Storage` row as `memory` and adds a `Memory store (this node)`
row with the bytes the node's memory store holds of its cap, shared by every memory database
on that node. A dump carries a memory database like any other: the dump records
`storage: memory`, and `hoarddb restore` recreates it in memory and loads its documents
into memory.

- **A restart empties it.** Every document, every store element and every index entry is gone. A retry
  of a write that crosses a restart is applied again, because the record that it had been applied went too.
- **One copy.** `replication_factor` above 1 is refused for a memory database.
- **It has a cap.** The memory databases on a node hold at most `storage.memory_cap_mb` together, by default
  a quarter of the node's memory. A write that would grow them past it is refused, and the refusal names the
  setting. Deletes, reads and `create bucket` still work at the cap.
- **It cannot be changed later.** To move data between disk and memory, create a new database and load the data into it.
- **It is not buffered.** `durability: buffered` is refused for a memory database: a buffered database
  is written to disk a little late, and a memory database is not written to disk at all.
- **A cluster that holds one cannot add a data node.** A memory database keeps one copy by
  definition, and a data node joins only while every database has two copies or more
  ([Limitations](limitations.md#cluster)).
