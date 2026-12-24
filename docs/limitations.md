# Limitations

What hoardDB does not do the way you might expect, and the limits you meet while
using a feature that works. The sizes and counts it enforces, with their defaults
and how to change them, are on [Limits](limits.md).

## Reading and writing

- **A `list` with a `filter` reads every document of the bucket.** No index speeds
  it up. [Indexes](indexes.md) shows a keyed lookup that does not scan.
- **A memory database lives only in its node's memory.** A restart empties every
  document, store element and index entry (its buckets stay). It keeps one copy,
  so `replication_factor` above 1 is refused; the memory databases on a node share
  the cap `storage.memory_cap_mb` (`HOARDDB_MEMORY_CAP_MB`, a quarter of the node's
  memory by default), and a write past it is refused until space is freed or the
  cap is raised; and `storage` cannot be changed after the database is created.
  See [Durability](durability.md#memory-databases).
- **A batch carries up to 255 writes in one request, to any buckets, and it is not
  a transaction.** Each write is applied or refused on its own, a refused write
  does not stop the others, and writes to one document apply in the order sent.
  After a lost answer, resend the whole request with the same request id and the
  writes that were applied answer `deduped`, for as long as they are still inside
  `replication.dedupe_window`. There is no `batch` statement in the shell; the Go
  client's `NewBatch` sends one.
- **`pop` is at-most-once: an element whose answer does not reach you is gone.**
  A `pop` removes the elements and returns them in its answer, and the answer is
  the only copy. If the connection drops before the answer arrives, run `peek` to
  see what is left, and do not pop again to look for them, because a pop takes the
  next elements. For a `fifoStore` or `lifoStore`, use `claim` and `ack`: the
  elements stay in the store under a lease, and a lost answer becomes a redelivery
  instead of a loss.
- **A message that keeps failing is dead-lettered, and it cannot be listed.**
  A lease that ends without an `ack` returns its elements to the queue. An element
  delivered 5 times without an `ack` is dead-lettered: it leaves the queue. There
  is no statement to list, requeue or discard dead-lettered messages.
- **A declared type is checked as a kind, not as a shape.** An `array` field takes
  any array and an `object` field any document: the type of what is inside is not
  declared, and a field cannot be marked `required`
  ([Data types](data-types.md#the-type-is-checked-on-write)).
- **A store's type never changes.** `alter bucket` adds and drops fields. To change
  a store's type, add a new field, copy, and drop the old one.
- **`drop bucket` asks no question, and the server checks the typed name.** It runs
  at once, with no prompt and no `--yes`. The server requires the bucket's name as a
  `confirm` member of the request, from every client. The CLI sends the name the
  statement already carries, so a statement, a piped script or an agent is never
  stopped by it; it stops a program that fills the member in silently, not a typo
  in a statement. The bucket stops answering the moment the drop starts, and its
  documents are deleted in the background. `drop database` is not available yet.
- **`list` typed in a session on a cluster answers for the member you are connected
  to.** It lists only what that member owns, so on a cluster of more than one node
  it shows part of a bucket. `get` by id reads any document from any member,
  `db.<bucket>.count()` asks every member and adds the answers, and `hoarddb dump`
  reads every member. `show buckets` is not affected: it lists every bucket of the
  database through any member, and refuses, naming the member, when one that holds
  part of the list cannot answer.

## Cluster

- **An `alter bucket` that failed can still take effect later.** A statement that
  returned an error after its new field table was written is put in force by the next
  `alter bucket` of the same bucket, or by any other schema change of the database.
  That covers the fields it added or dropped and a `set expire` or `drop expire`; an
  expiry that comes in force this way does expire documents. The stored values of a
  field it dropped stay until you repeat the statement. Repeating a failed statement
  is safe, and `describe bucket` shows what is in force.
- **While a cluster runs two versions, run the schema changes of one bucket one at a
  time.** Once every member runs this version, `alter bucket` statements of one bucket
  that overlap lose no acknowledged change. A member on the earlier version that holds
  the bucket's declaration can still write one statement's table over another's, and
  an alter sent through such a member can end in `SCHEMA_NOT_CURRENT` when an earlier
  alter of the bucket failed halfway. Nothing is lost then: send the statement through
  an upgraded member, or finish the upgrade.
- **A member that is still catching up refuses `alter bucket` and `drop bucket`.** It
  waits up to 2 seconds to apply the cluster's latest state and then answers
  `UNAVAILABLE` with the statement to run again. It wrote nothing, so repeating it is
  safe; `nodes` shows whether the member is still starting.
- **A database's copies can be raised, not lowered.** A database is created with
  `create database app` (one copy) or `create database app { replication_factor: n }`.
  `alter database app { replication_factor: n }` raises the factor and copies the
  data in the background; a lower factor is refused, so a database that needs fewer
  copies is dumped, created again and restored.
- **An answered write can be lost in a network cut.** A node cut off from the majority goes on
  answering writes for up to about half a second, and those writes are lost when the other members
  take over. On three nodes, with two copies or more, they are answered `applied_degraded`
  ([What an answered write promises](replication.md#what-an-answered-write-promises)).
- **Some slots can refuse reads and writes for up to 10 minutes after a member goes down.** That
  happens when the member that is down may hold the only copy of a write, for example when you stop a
  second node before the first has caught up. The refusal names the member: start it again and the
  slots open ([Restart a node](replication.md#restart-a-node)).
- **A member that is down for 10 minutes is declared dead and does not rejoin by a restart.** Bring it
  back with `replace-node`
  ([If a member was down for more than 10 minutes](cluster-add-a-node.md#if-a-member-was-down-for-more-than-10-minutes)).
- **A one-copy database on a cluster loses what a dead member held, and can lose whole buckets.** While
  the member is down, requests for its slots are refused. When it is declared dead, the other members
  open those slots empty, and its documents are lost. When it held a bucket's declaration, the bucket is
  gone for the cluster, with the documents of that bucket on the other members. Keep two copies
  (`replication_factor: 2`) of data you cannot load again.
- **A clean stop waits for copies only on a database with two copies or more.** A node
  that stops waits up to `replication.stop_drain_ms` for its copies to hold what it
  acknowledged; a database that keeps one copy has none to wait for, so its slots are
  unavailable from the stop until the node is back.
- **A cluster whose database keeps one copy cannot grow in place.** A data node
  joins only while every database has two copies or more, and a second copy needs a
  second data node, so one data node plus witnesses cannot reach two copies by
  itself. The way there is to dump the database (`hoarddb dump`), create it again at
  the factor you want on a cluster that has that many data nodes
  (`create database app { replication_factor: 2 }`), and restore it
  (`hoarddb restore`). A memory database keeps one copy by definition, so a cluster
  that holds one cannot add a data node. While a joining node holds pairs,
  `create database` at one copy (the default) is refused; wait for the join to
  finish (`status seeding` on the joining node follows it), or create the database
  at two copies or more.
- **A join cannot be cancelled.** A node copies its pairs and is then
  activated; a node you abandon stays `joining`. Only a cluster of 3 or more nodes
  with databases at replication factor 2 or more can take a node while it holds
  data, so a 1- or 2-node cluster with data cannot (`join` refuses and names the
  database). The steps are in [Add a node](cluster-add-a-node.md).
- **`replace-node` works at the member's own address only, and a bucket whose
  declaration was on that member is not recovered.** Start the member again with
  its own id, keys and address, then name the same node with `--with`; see
  [If a member lost its data](cluster-add-a-node.md#if-a-member-lost-its-data).
- **`seeding forget` leaves the slot's data on disk** until another copy accepts
  this node's next pull of the slot or this node leaves the slot's copy set again.
  It refuses a retired slot that no other member holds a copy of, because this node
  may hold the only copy of its data; `seeding forget <db> <slot> anyway` goes
  ahead.
  If the node is later named a copy of that slot again, or already is one when you
  run the command, the node accepts no write for the slot and queues it for a seed.
  It deletes the kept data once another copy has accepted that pull, and then seeds
  the slot again from it; `status seeding` lists the slot while that runs. While no
  other copy can be pulled from, the data stays on disk, the slot stays `seeding`
  and takes no write on this node, and its status row says so. It recovers by itself
  when a copy appears. If the node leaves the slot's copy set again before any copy
  accepted, it deletes the kept data then, as it does for any slot it was still
  seeding.
- **A member stopped while its reconcile pass runs is slow to become active again.**
  A clean stop ends the pass at the next slot; the pairs the pass had not reached
  are pulled one at a time when the member returns, and the member asks to be made
  active only once all of them are ready. The other copies serve every read and
  write meanwhile, and no data is at risk. `nodes` shows the member as `down`
  until it is active. A later release batches these pulls.

## Dumps and restores

- **A dump of a cluster is one moment per node, not one moment.** Each node's data is
  from its own snapshot, so no entity is half-updated, but entities on different nodes
  can be from different moments; stop the writers for one moment of the whole cluster.
  A cluster not yet finalized to version 8 has no snapshots: its dump reads each entity
  at its own moment, and one written to meanwhile can be half-updated. Queue messages under a lease and dead-lettered messages are not in a dump
  unless `hoarddb dump --settle-queues` gave back the ones whose lease had run out,
  and then only those, some of which may be missing
  ([Backup and restore](backup-restore.md#what-a-dump-guarantees)). A field linked
  to a bucket that was dropped is restored without its link
  ([Backup and restore](backup-restore.md#links-whose-bucket-was-dropped)).
- **A dump that runs longer than 30 minutes is stopped by default.** That is the longest
  a dump snapshot lives; raise `query.dump_snapshot_max_age_seconds` on every node for a
  large database ([Backup and restore](backup-restore.md#when-the-snapshot-ends-early)).
- **A dump of a cluster needs every member.** Each member answers only for the data
  it owns, so `hoarddb dump` reads every member, and it stops instead of writing a
  file when a member it needs is down or unreachable, when it cannot verify a
  member's certificate, or when the membership changes while it runs
  ([Dump a cluster](backup-restore.md#dump-a-cluster)).
- **`hoarddb restore` does not merge.** It puts a dump back into a ring that does
  not hold its databases yet: it refuses a database that already holds buckets when
  it starts on it, never merges and has no overwrite flag, does not restore users or
  roles, and restores a blob field empty ([Backup and restore](backup-restore.md)).
  A bucket that links to another bucket is restored (the target is created first);
  restore refuses, before it creates anything, a link whose target is not in the
  dump or on the target ring, a link to a bucket that was dropped before the dump,
  and a circle. Databases that link into each other must be restored together, and
  any link across databases makes them a group — see
  [Links between buckets](backup-restore.md#links-between-buckets). A writer that
  creates objects in the target while a restore runs can still be adopted in the one
  round trip between the restore's check and its create, and a bucket with a
  different name that appears in an existing empty database during the restore is
  not refused. A session that may create buckets but not describe them gets no
  protection against adopting an equal bucket.

## Encryption at rest

- **Encryption at rest seals what each node itself stores: its ring store, its log
  and its credential files, and nothing more.** It does not cover the cluster's
  metadata in `ring/raft` (database names, member ids and addresses, settings),
  server logs (which may contain document ids, bucket names and store-field keys),
  dumps, memory and swap, or freed disk blocks. Use disk encryption for them.
- **A node's mode cannot be switched in place, and the keys of a node that holds
  data cannot be replaced:** there is no re-key.
- **An encrypted ring store cut by a crash during its very first flush is refused
  at the next start,** not repaired as a plaintext one is.
- **The cluster does not check that every node uses the same encryption setting.**
  A node with encryption off can join a cluster whose other nodes run with it on,
  and it keeps plaintext copies of the records it holds, including copies of records
  the other nodes keep sealed. Run every node with the same setting and check each
  one ([Security](security.md#check-every-node-of-a-cluster)).

## User management and authorization

- **Users are the cluster's, also on a cluster of one node.** A user change needs a
  majority of the voters, and so does a login (the member catches up with the leader
  on users before it answers), so a member cut off from the majority refuses logins
  rather than accept an account dropped, disabled or re-passworded on the other
  side. There is an offline password reset only on a cluster whose single voter is the stopped
  node (`-reset-password`); with two or more voters it refuses, so keep two administrators.
- **Role changes apply at the next AUTH.** Authorization is decided per connection
  from the identity established at AUTH. A `grant`, `revoke`, or
  `alter user ... roles` does not change what an already authenticated connection
  may do and does not terminate it; the change takes effect when that client
  authenticates again. If you need the change to bite immediately, change the
  password or disable the user.
- **Disable, drop and a new password close that user's sessions on every member.**
  These are the deliberate exception: a disable, a drop and a password change close
  every session that user has open on a member when that member applies the change,
  normally a moment after it is answered. `grant` and `revoke` do not close
  sessions.
- **A member cut off from the majority refuses every login.** A login at a member
  first catches up with the cluster's leader on users, so it needs the majority: a
  member that cannot reach one cannot know of a drop, a disable or a new password
  made on the other side, and refuses to guess. Its open sessions of that account go
  on until it rejoins and applies the change. This is the deliberate trade-off
  against accepting a password the cluster has revoked: log in on a member that can
  reach the majority to look at a broken cluster. There is no setting that relaxes
  it.
- **Revocation is per user, not per connection.** Changing a password, disabling or
  dropping a user ends all that user's sessions, and a role change reaches a session
  at its next login. There is no way to end one connection's login without affecting
  the rest.
- **Every node that holds users holds every stored password record.** Every member,
  witnesses included, keeps the cluster's users in the cluster's metadata
  (`ring/raft`). Decommissioning a node means deleting that directory; a node taken
  out of service keeps its copy until you delete it.
- **Passwords are checked with the cluster's password key**
  (`auth.cluster.pepper`, in each data member's data directory). On a cluster of one
  node that file is the only copy: back it up with the data directory. A data member
  that does not hold it refuses every password login and says why, and asks the other
  members for it. If no member holds it any more, no password can be checked:
  restore the file from a backup of a member's own data directory.

## Expiry

- **Expiry takes a `datetime` field only.** `expire at <Field>` names a declared
  `datetime` field, not `any`. There is no duration form: you write the expiry
  instant.
- **Only `fifoStore` and `lifoStore` elements expire.** `expire at "<path>"` is
  refused on a hash, btree, heap or blob store.
- **Removal is background work, reads are not.** An expired document or element is
  invisible to every read at once, but the node removes it on its retention tick,
  within the reclaim budget; a backlog larger than the budget is removed over several
  ticks. One pop or claim removes at most 64 expired elements and may deliver fewer
  than asked when more are waiting.
- **`set expire at` is refused on a bucket that already holds documents,** and the
  check and the schema bump are two steps: a document written between them, or
  between the alter and its publication, is not covered by the expiry. Declare the
  expiry when you create the bucket.
- **A clock that steps back brings an expired document back to view until the clock
  catches up;** the removal waits for the clock too.
