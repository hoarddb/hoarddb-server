# Backup and restore

`hoarddb dump` writes **one file** with every database, bucket, entity and store element
the session may see. `hoarddb restore` puts it back into a ring that does not hold the
database yet.

A dump runs while the database serves: it takes no lock and blocks no write. **It is not a
point-in-time copy.** Stop the writers first if you need one moment in one file.

The file holds no users, no roles and no queue messages under a lease, and it lists what it
left out (see [What the file says it left out](#what-the-file-says-it-left-out)). A dump run
by a user who is not root holds only what that user may see, and the file records the user
in its header.

On a cluster, a dump reads every member, because each member answers only for the data it
owns (see [Dump a cluster](#dump-a-cluster)). A restore carries no users or roles either:
[Restore a dump](#restore-a-dump) covers what it carries and where it stops.

## Take a dump

With a database `app` whose bucket `users` holds three documents:

```sh
$ hoarddb dump --out app.hoarddump
Dumping while the database stays online. This dump is not a point-in-time copy: each entity is read once, entities are read at different moments, and an entity that is written to while it is read can be saved half-updated. For a copy of one moment, stop the writers (or dump during a quiet period) first.
Dumped what user "root" may see. Databases that user may not see are not in this file.
Done: app.hoarddump, 3 entities, 0 elements. This dump is not a point-in-time copy (see the start of this output); if writers were active, it may mix moments.
Left out of this file:
  users: User accounts are not in this file: this version of hoarddb does not dump them. Create the accounts again on the target cluster after the restore.
```

The first line and the `Done:` line say what the file is not; the list after it says what the
file left out. Every line goes to standard error, so `--json` can print its one object on
standard output for a script.

Check the file before you rely on it, with no server involved:

```sh
$ hoarddb restore app.hoarddump --verify
This dump was taken online and is not a point-in-time copy: entities were read at different moments, and an entity written to during the dump may be half-updated.
Left out of this file when it was dumped:
  users: User accounts are not in this file: this version of hoarddb does not dump them. Create the accounts again on the target cluster after the restore.
Verified app.hoarddump: databases 1, buckets 1, entities 3, elements 0
```

The commands above sign in as the root user: pass `--user` and `--password`, or set
`HOARDDB_ROOT_USER` and `HOARDDB_ROOT_PASSWORD` to keep the password out of `ps`, as
[Get started](getting-started.md#connect-the-cli) does. `--insecure` skips the certificate
check, so it is for a server you started yourself; against any other host, leave it out and
pass `--fingerprint SHA256:<hex>`.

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
- **Addresses.** The dump connects to the client address each member publishes. A member
  whose client listener is on a loopback or wildcard address and that has no
  `HOARDDB_TCP_ADVERTISE` publishes none; the dump stops and names it. Give its address with
  `--member <node id>=<host:port>`, once for each such member, or set `HOARDDB_TCP_ADVERTISE`
  on it.
- **A member that is down or cannot be reached stops the dump.** Its data can be read only
  through itself while it is up, so a dump without it would look complete and not be. When the
  cluster has marked the member down, the data it owned is read from its other copies; a
  database with a single copy, or one whose every copy is down, stops the dump and is named,
  so you can start the member again or leave that database out with `--db`. `--db` and
  `--bucket` apply the same rule to their scope only.
- **The membership must not change during the dump.** The dump checks that every member is at
  the same membership epoch when it starts and again before it completes the file. If a member
  went down or came back, or a database's number of copies changed, in between, a document
  whose owner moved could be in the file twice or not at all, so the dump stops with exit `8`
  and writes no file; run it again once `nodes` shows the same members everywhere. Writes
  during the dump are not checked: the file is not a point-in-time copy (see below).
- **Order.** Databases are in name order. Within a database, the members' shares follow each
  other in member id order, each in the member's own order. So two dumps of a quiet cluster
  hold the same records in the same order whichever member you connected to.

## What a dump guarantees

**The file is whole or it does not exist.** It ends with a summary and a footer that count
every record and carry a checksum, and `restore` checks both before it touches a server.
Each entity (a document and all of its stores) is read once. The elements of every store
are in the store's own order, so a fifo pops in the same order after a restore.

**A dump is not a point-in-time copy.** It reads while your application keeps writing, and
it reads each entity once, at its own moment. A write that lands during the dump may or may
not be in the file, and two entities can be from different moments. An entity written to
while it is being read can be saved half-updated: its fields from before an update and one
of its stores from after it. A document created after the dump passed its place is missing;
a document deleted after is still in; a reference from one entity to another can dangle (a
feed entry whose post was deleted a moment later). The dump does not detect any of this and
does not warn about single entities; it says at its start and at its end that it is not a
point-in-time copy.

**To get a copy of one moment,** stop the writers (or dump during a quiet period when
nothing writes), then run `hoarddb dump`. With no writes during the run, the file is exactly
the database as it was.

**Queue messages under a lease, and dead-lettered messages, are not carried by an ordinary
dump.** `--settle-queues` returns the ones whose lease has run out. A message a consumer has
claimed and not yet acknowledged is under a lease and is not in a list of the queue; a
message dead-lettered after five failed deliveries is gone from it. The dump cannot tell how
many there were: it says so at its end whenever it holds a queue (`fifoStore` or `lifoStore`)
field, and restore says so too.

For an upgrade run, stop the consumers, wait out the longest lease (30 seconds unless the
consumer asked for another), and add `--settle-queues`. The dump then gives every lease that
has run out back to its queue, in its own position, before it reads the queue, so those
messages are normally in the file, and some may be missing (the loop can stop early). A
message on its fifth return goes to the dead letters instead, and dead-lettered messages
cannot be included, listed or cleared: handle them before you dump.

`--settle-queues` writes to the ring: it needs the writer role on every database it dumps (a
reader is refused by name and nothing is written to the file). It costs one replicated write
per queue field of every entity per round, whether or not the field holds a lease, because a
lease cannot be seen. It stops on a field when one more round returns nothing, when the
field's count falls (a consumer or a writer is running, or elements expired) or after 1,000
rounds; the last two put the field under `queue-changed` in the list below. It cannot prove
everything: a lease whose messages are all on their fifth return is dead-lettered by the
round that meets it, so the count does not move and the loop can stop with a returnable
lease still waiting behind it. [What settling costs](#what-settling-costs) has the measured
numbers. The flag is for an upgrade run, not for nightly backups; without it the dump stays
read-only. A dump exits 0 when it wrote a whole file; the exit code says nothing about
queue messages or about writes during the dump.

**What a dump does not contain.** Users, roles, aggregate values (a restore's own writes
rebuild them), the dedupe window, claimed and dead-lettered queue messages, and anything the
user who ran it may not see. A `blobStore` field is carried as a declaration: the ring takes
no blob payload today, so there is none to carry.

Dump is read-only: it takes no lock and no pin, so it never blocks a write or a membership
change.

## What settling costs

`--settle-queues` writes once to every queue field of every entity per round, so its time grows with
the number of entities and queue fields, not with the number of messages. Measured with 10,000
entities of two queue fields each (a `fifoStore` and a `lifoStore`, no lease, so one round per
field), on a test VM with disk storage, the members of the three-member run all on that one VM:

| Layout | One ack, p50 / p99 | `dump --parallel 1` | `dump --parallel 8` | Same dump without the flag |
| --- | --- | --- | --- | --- |
| One node, one copy | 6.7 ms / 16 ms | 154 s | 82 s | 1.7 s |
| Three members, three copies | 15 ms / 31 ms | 345 s | 313 s | 3.4 s |

Extrapolated to 1,000,000 entities with two queue fields each, the same rates give about 4.3 hours
(one node, `--parallel 1`) and 2.3 hours (`--parallel 8`), and for three members at three copies
about 9.6 hours (`--parallel 1`) and 8.7 hours (`--parallel 8`). More readers help little, because
each write waits for the replicas to confirm it. Members on separate machines add network time to
every ack. Plan an upgrade run of that size as a night's work, or dump with `--db` one database at a
time. A dump without the flag takes minutes at the same size (170 and 340 seconds at the rates above), because it only reads.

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
| `--parallel <n>` | How many entities of a bucket are read at once, from 1 to 64. Default 8. `--parallel 1` reads one entity at a time; for a database nobody writes to, the file is the same whatever the number. One reader holds up to about 170 MiB with maximum-size elements, and the total is not linear in the number; see [Memory, speed and `--parallel`](#memory-speed-and---parallel). |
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
page holds at most about 31 elements of 1 MiB. One reader holds up to about 170 MiB with
maximum-size elements; the total is not linear in `--parallel`: 2 readers measured about
180 MiB and 8 readers about 290 MiB. Real runs are far below that: a run over entities of
100,000 elements of 1 KiB peaked at about 4 MiB. Lower `--parallel` on a small machine.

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

## When the ring is changing

Before it starts, the dump refuses a member that is down while it owns data no other member
holds, and a member it cannot reach (see [Dump a cluster](#dump-a-cluster)). During the run,
a page refused because its slot is moving (or because the CLI's view of the owner is stale) is asked for again, up to 5 tries six seconds apart;
if it is still refused, the dump stops with exit `8`, names the page and the command to look at
the members (`nodes`), and no file is written. A membership change that the members finish
during the run stops the dump with exit `8` before the file is completed. Run the same dump
again.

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
| `2` | The server refused, or there was nothing to dump. No file was written. The message names the fix; running the same command again gives the same refusal. |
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

A node whose log holds an entry that fails its checksum, with more entries after it, will not
start from that log. The message names the segment file, the offset and the path:

```text
WAL segment wal_00014.log: the entry at offset 66925270 failed its checksum (file <log directory>/wal_00014.log). The log is damaged there and the entries after the damage cannot be trusted. ...
```

The refusal writes nothing, so trying again changes nothing. Stop the node, then restore the
log from a replica or from a backup. To rebuild it from the other nodes instead, move that
segment and every later one out of the log directory and start the node again. Keep the
moved files until the node is healthy. The message does not yet say which entry before the
damage is the last good one.

## Checking a dump

`hoarddb restore <file> --verify` reads the whole file once, checks the format, the counts
and the checksum, and prints the dump's consistency statement and the four counts. It
contacts no server, so it works with the database stopped, and it needs no running node.

## Restore a dump

Restore never merges into existing data. A ring that still holds the database refuses the
run before it writes anything, and the refusal names the two ways forward:

```sh
$ hoarddb restore app.hoarddump
This dump was taken online and is not a point-in-time copy: entities were read at different moments, and an entity written to during the dump may be half-updated.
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
This dump was taken online and is not a point-in-time copy: entities were read at different moments, and an entity written to during the dump may be half-updated.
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
   of the format, the counts and the checksum. It prints the dump's not-point-in-time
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
This dump was taken online and is not a point-in-time copy: entities were read at different moments, and an entity written to during the dump may be half-updated.
Left out of this file when it was dumped:
  users: User accounts are not in this file: this version of hoarddb does not dump them. Create the accounts again on the target cluster after the restore.
Restoring database app from app.hoarddump: databases 1, buckets 1, entities 3, elements 0
Restored app_fast.users: 3 entities, 0 elements
Restored app.hoarddump: databases 1, buckets 1, entities 3, elements 0 in <time>.
Left out of this file when it was dumped:
  users: User accounts are not in this file: this version of hoarddb does not dump them. Create the accounts again on the target cluster after the restore.
durable: confirmed on 1 node; database app_fast is now durable
```

A dump does not say how a database was kept, so a restore without the flag creates durable
databases. `--buffered` is refused, before anything is written and with exit `2`, for a
database of the dump that has more than one copy, and for a target that already exists and is
durable; the text names the command that works. An existing empty buffered database is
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

A field can still be `of` a bucket that was dropped, and 1.1 has no statement that removes the link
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
