# Add a node to a cluster

To add a node, start it and run one `join` on any member. The existing members are not
reconfigured or restarted: each learns the new node's key from the committed member row.

The steps use three existing nodes (`node-a`, `node-b`, `node-c`) and a new one (`node-d`),
at documentation addresses; use your own.

A cluster that holds no database takes a node at any size. A cluster that holds data takes one
only when every database has two copies or more, which needs at least 3 voters and as many
data nodes as copies. `create database` without the option gives one copy, and `alter database
app { replication_factor: 2 }` raises a database afterwards, before the join. A `create
database` is refused while a joining node already holds pairs: wait for the join, or create it
with two copies or more. So **a cluster
of 3 or more nodes whose databases hold two copies or more can take a node while it holds
data**; a cluster of 1 or 2 nodes that holds data cannot, and neither can any cluster with a
one-copy database (`join` refuses and names the database; see the table at the end of this
page). To grow a cluster that will hold data, start it with at least 3 nodes and create its
databases with `{ replication_factor: 2 }`.

The new node is `joining` until it has copied the pairs it will own (a pair is one slot of one
database) from the members that hold them. The leader then makes it `active` by itself, and the
old holders delete what they no longer own. Clients keep reading and writing during the copy.

**There is no cancel.** Once `join` has answered, the node stays `joining` until it has copied
its pairs, and a node you abandon stays `joining`. Start only a node you mean to keep. A node
can be stopped, not removed from the membership: the shell runs no `leave` and no
`remove-node` yet, so plan the cluster's size before you create data.

A member that lost its data comes back under its own id and at its own address (see
[If a member lost its data](#if-a-member-lost-its-data)).

## 1. Start the new node

Start it with the nodes that already exist in its seed list, and, recommended, with
the cluster's identity. A member prints the identity on its start-up line, in the
`cluster_identity` field. Give it to the new node with `--cluster-identity`
(or `HOARDDB_CLUSTER_IDENTITY`, or `cluster.identity`; the flag wins over the
setting). With it, the new node refuses any other cluster from the start.

```bash
HOARDDB_NODE_ID=node-d \
HOARDDB_CLUSTER_LISTEN=192.0.2.4:4433 \
HOARDDB_SEED_NODES=node-a@192.0.2.1:4433,node-b@192.0.2.2:4433,node-c@192.0.2.3:4433 \
hoarddb-server --cluster-identity SHA256:<64 hex>
```

The node waits to be joined. It logs `this node holds no cluster state, so it
serves its peers only once a member admits it`, which is the expected state here.
Until a member joins it, it takes only the leader's connection on the identity
channel, and only with a trust ledger that names the leader's key. If the listen address is `0.0.0.0` or `[::]`, also set
`HOARDDB_CLUSTER_ADVERTISE=192.0.2.4:4433`: the node refuses to start without it.

On any network you do not fully control, start a joining node with `--cluster-identity`.

## 2. Read the new node's key id

The node prints its key id on every start, on the `entry-ring node open` line, in
the `key_id` field, together with the cluster's identity (`cluster_identity`):

```bash
hoarddb-server 2>&1 | grep 'entry-ring node open'
```

```
{"level":"INFO","msg":"entry-ring node open","id":"node-d","key_id":"SHA256:9f2c4e71b0a83d56c2f19e8a7d3b6c05e4f1a2b9c8d7e6f5a4b3c2d1e0f9a8b7","cluster_identity":"SHA256:41ab…","data_addr":"192.0.2.4:4433","mode":"join","dir":"data/ring"}
```

Copy the whole `SHA256:<64 hex>` value of `key_id`. A node that no cluster has
joined yet prints `none yet (waiting to be joined: run 'join <node>@<host:port> --key-id <key id>' on a member, with this node's key_id)`
in `cluster_identity`. The key is created on the node's first start and lives in
`<data dir>/keys`; it does not change on a restart.

## 3. Join

On any member, with the address the new node advertises
(`HOARDDB_CLUSTER_ADVERTISE`, else `HOARDDB_CLUSTER_LISTEN`) and the key id of step 2:

```
[h]oardDB> join node-d@192.0.2.4:4433 --key-id SHA256:9f2c4e71b0a83d56c2f19e8a7d3b6c05e4f1a2b9c8d7e6f5a4b3c2d1e0f9a8b7
```

```
Added node-d@192.0.2.4:4433 as a member: joining (not a voter: the cluster already has its 3 voters) (epoch 4)
```

The statement is forwarded to the leader. The leader dials the new node, pushes it the
cluster's trust ledger (the anchor-signed founding record and every admission since), and the
new node verifies it. The leader commits the node only if it answered with that key, then
activates it once it holds its slots. No member needs a change or a restart. Every member
checks every connection against the keys the cluster recorded before a byte is read, so there
is no trust on first use: a stranger who reaches a peer port learns nothing and can join
nothing.

A cluster has `cluster.voters` voters (3 by default, witnesses included). Whether a new data
node votes depends on the count it would make: when it fills a free voter slot and the count
becomes odd (2 to 3 voters, 4 to 5 with `cluster.voters: 5`), it votes at once. When the
count would become even (1 to 2, or 3 to 4 with `cluster.voters: 5`), it waits until it is
`active`, that is until it holds its pairs, and the leader then gives it its vote without a
command: until then a node that is still copying cannot hold up the old members' majority,
and the line says `joining, and it votes once it is active`. A witness votes at once, and so
does a node that replaces a lost voter with `replace-node`. Here all three slots are taken,
so `node-d` is a member that does not vote for now.

The count decides only at admission. After that, a member that is active and has no vote is
given one by the leader whenever a voter slot is free under `cluster.voters` and the member
answers, whatever the count has become. `promote node-d` does the same by hand. If you raise
`cluster.voters` from 3 to 5 and restart, one member without a vote is given one for each slot
that is now free. Running `join` again is safe: it commits nothing, and answers the same first
sentence (on a cluster that holds data its ready count is the current one).

On a cluster that holds data the line goes on to say how many pairs the new node will hold (one database at replication factor 2 and a fourth node: about half of its 8,192 slots, so 4,096 here):

```
Added node-d@192.0.2.4:4433 as a member: joining (not a voter: the cluster already has its 3 voters) (epoch 4). It will hold 4096 pairs (0 ready now) and is active when it holds them all. Run 'status seeding' on node-d to follow it; this version has no cancel
```

**Following it.** `status seeding` on `node-d` lists each pair it still pulls and why it
waits. On any member, the health answer's `membership_facts` says `node-d is joining: ... (N of
M pairs ready)`, read from what the members have reported; the count moves as pairs finish.
When every pair is ready the leader activates `node-d` and `nodes` lists it `active`; the old
holders then drop their copies of the pairs that moved, which `status seeding` shows as
`retired` and then gone.

If a member that is copying pairs stops, the members it copied from keep its place for
`replication.seed_resume_hold_seconds` (300 by default) so it can resume. A source has
`replication.incoming_seeds_max` places (4 by default); when all are taken it answers the new
node `SEED_BUSY`, the new node asks again every second, and the source gives the place whose
holder has been silent the longest to the new node once that holder has not called for 15
seconds. So a member that stopped while a pair was being sent to it holds a join up for about
15 seconds at a source, not for the hold: the join waits, it does not fail, and `status
seeding` on `node-d` shows the reason and the longest wait. A holder that has been sent the
last chunk of a pair keeps its place for the hold, because it makes no call while it applies
the writes it buffered; if it stopped there, the wait is the hold that is left. A member that
comes back after its place was given away copies that pair again from the start. So does a
node that is alive but asks less often than every 15 seconds, when a source is full: keep
`replication.seed_bytes_per_second` high enough that each pull gets about 70 KiB/s or more
([defaults](defaults.md)). `nodes` shows whether a member is down.

**One join at a time while data moves.** A second `join` while another node is still copying
its pairs is refused (`cannot join node-e@...: node-d is still seeding, with 120 of its 4096
pairs ready, and one join runs at a time while data moves`), and nothing is changed. Follow
the first with `status seeding` on it, and run the second `join` when it is active. Running
the same `join` again for the node already joining is safe. `nodes` lists the members that
serve.

## If a member's key changes

Each node's key is its identity, and the cluster records it in the node's member
row. A node started on a **fresh data directory** (or with both `keys/server.key` and
`keys/server.crt` moved away) generates a new key, and the other members refuse it: the
cluster recorded the old one. A node that has run before and is missing only one of the
two files does not start, and the error names the missing file. Put `keys/server.key` and `keys/server.crt` back from a backup of that
node's data directory and restart it. Nothing else changes. Back these two files up
when you create a node. A node that lost its whole data directory has also lost its
data; [If a member lost its data](#if-a-member-lost-its-data) says how to bring it
back.

## If a member lost its data

A member whose `<data dir>/ring` directory was lost, damaged or moved aside is
brought back under its own id with `replace-node`: it joins again, pulls every
slot it owns from the other copies, and becomes active when it holds them. The
steps use `node-c` at `192.0.2.3:4433`.

1. **Stop the node and move its ring directory aside.** Keep the directory you
   moved: it may hold the only copy of some data. Keep `<data dir>/keys`: its key is
   what the cluster recorded for it, so nothing changes on any member.

   ```bash
   mv <data dir>/ring <data dir>/ring.lost
   ```

2. **Start it again with the same node id, seeds and address.**
   `HOARDDB_NODE_ID`, `HOARDDB_CLUSTER_LISTEN` (and `HOARDDB_CLUSTER_ADVERTISE` if
   you set it) are the ones it had, and `HOARDDB_SEED_NODES` names the other
   members. The first node of a cluster usually lists no seeds; started on an empty
   `ring` directory with no seeds it would start a new cluster of its own, so list
   the other members before you start it. The node logs `this node holds no cluster
   state, so it serves its peers only once a member admits it` and refuses every
   member's connection until the statement of step 4 admits it. `join` does not
   bring it back: for a member that is active or down it answers from the member
   row, and for a voter that had not finished joining it is refused with `... is a
   voter of this cluster and the node at <addr> holds no cluster state`.

3. **Wait until `nodes` shows it down**, or no longer lists it, on any other member. Until then
   the cluster still counts it as active, and the statement is refused.

4. **Run `replace-node` on any member**, with the node's own id and address and the
   key id it printed on its start-up line (`key_id`); without `--key-id` the statement is refused:

   ```
   [h]oardDB> replace-node node-c --with node-c@192.0.2.3:4433 --key-id SHA256:c3d14e71b0a83d56c2f19e8a7d3b6c05e4f1a2b9c8d7e6f5a4b3c2d1e0f9a8b7
   ```

   ```
   Replacing node-c@192.0.2.3:4433: joining, then active when it holds the 5461 pairs it owns (epoch 7). Run 'status seeding' on node-c to follow it
   ```

   A pair is one slot of one database. `status seeding`, run on `node-c`, lists the
   pulls in progress; `nodes` shows it `active` when it holds them all, and it votes
   again if it voted before. Running the statement again while it is joining
   answers the same way and finishes a replace that was cut short.

While it pulls, a database with replication factor 2 or more is served by its
other copies. **A database with replication factor 1 had only that node's copy.**
`replace-node` refuses when the node held the only copy of some pairs, and changes
nothing. It counts a copy only on a member that is active (or joining) and has
reported it: a copy on a member that is down or dead does not count, and neither
does one a member has not reported yet (members report every few seconds). If
another member that holds copies is down, start it first and wait until `nodes`
shows it active; right after the data was written, wait a few seconds and retry.

Every pair the node owned counts, whether or not it holds documents, so a database
with replication factor 1 asks for `--accept-loss` even when it is empty. The count
reads what the cluster has recorded: a copy lost on a member the cluster still
shows active is not seen, so make sure the other members are healthy before you
replace a node. If a replace that accepted a loss is cut short, run it again with
`--accept-loss`, as its message says.

```
replace-node node-c would leave 2731 pairs of database "cache" (replication factor 1) with no copy: no other active member has reported one, so their documents would be lost. Nothing was changed. ...
```

Putting the moved directory back and restarting the node keeps that data. If it is
gone, add `--accept-loss`: the node is brought back with those pairs empty, and the
documents that were only on it are lost. A bucket's index entry (the document that
maps its id to its name) is derived from the bucket's declaration, so the cluster
rebuilds one lost with the node. A bucket whose declaration was on the replaced node
is not recovered: `show buckets` does not list it, and its slot's pairs stay held. To
recover that case, dump what is readable with `hoarddb dump --out app.hoarddump`,
create the database again at the replication factor you want, and restore with
`hoarddb restore app.hoarddump`. The line it answers ends with how many pairs it gave
up (`It accepted the loss of <n> pairs in <k> database(s), which only node-c held.`),
and the leader logs the same.

```
[h]oardDB> replace-node node-c --with node-c@192.0.2.3:4433 --key-id SHA256:c3d14e71b0a83d56c2f19e8a7d3b6c05e4f1a2b9c8d7e6f5a4b3c2d1e0f9a8b7 --accept-loss
```

While the replaced node is joining, another member answers for its pairs of a
database with replication factor 1, and holds the only copy of what is written to
them in that time. Once the replaced node is active it takes those writes over
from that member. **If that member is down by then, those pairs are refused until
it is back**, because serving them without it would lose the writes it
acknowledged. Start that member again to end the wait. A member that stays down is
declared dead 10 minutes after it went down (`dead_ms`); the pairs then open without
what only it held, and the replaced node's log says so. If that member lost its
data as well, replace it too with `replace-node ... --accept-loss`: the pairs open
when the statement commits, and the writes that were only on it are lost.

`replace-node` needs a leader, so a majority of the voters must be up. In a cluster
of two voters, one lost node leaves no majority and the statement cannot run:
restore that node's data (put the moved `ring` directory back and restart it) so
the cluster has a majority again before you replace any node.

`replace-node` brings a node back at its own address only, and only a node that
lost its data: a node that still holds its cluster state is refused (`holds
cluster state, so it did not lose its data`), because restarting it as it is
brings it back by itself within 10 minutes. After that, see the next section. Do not
move a running member's `ring` directory aside to repair it; stop the node first.

### If a member was down for more than 10 minutes

A member that stays down for 10 minutes is declared dead: `nodes` no longer lists it, and the
other members take over its slots. Starting it again on its old directory does not bring it
back. It refuses logins, and the other members log `refused node-c: it is dead and must be
re-admitted`. Bring it back as a member that lost its data, with the steps above: stop it, move
its `ring` directory aside, start it, and run `replace-node` with the `key_id` it prints. It
pulls its data from the other copies.

Keep the directory you moved aside. In a database with one copy, or when it was the only holder
of a write, it is the only place that data is left, and no statement puts it back into the cluster.

## The cluster's password key

A cluster's users are checked against a password key that every data node keeps in
`auth.cluster.pepper`, in its data directory. Until the cluster has users,
no node holds the key and `status` on every data node says `none yet`.

- The key is created by the data node that creates the cluster's first administrator: the first
  node, started with `HOARDDB_ROOT_PASSWORD` (or `HOARDDB_ROOT_PASSWORD_FILE`, or the password it
  asks for on its first start from a terminal). That node writes the key to its own
  `auth.cluster.pepper` before anything else, then creates the administrator through the cluster,
  and logs `created the cluster's first administrator`. Every other data node, including one that
  joins later, then asks a member for the key over the pinned connection between nodes, once the
  cluster has committed it as a member.
- Do not set a root password on a node you are adding. If you do, it changes nothing: the node logs
  and prints `HOARDDB_ROOT_PASSWORD was not used: this cluster already has users. Log in as an
  existing administrator, or unset it.` A node that joins never asks for a root password, with or
  without a terminal.
- If the first node was started without a root password, the cluster has no users and every login
  answers `this cluster has no users yet`. Stop that node, set `HOARDDB_ROOT_PASSWORD` on it (or on
  any data node of the cluster, not a witness) and start it again: the administrator is created as
  long as the cluster has no users. If two data nodes are started with a root password at once, one
  administrator is created and the other node prints the warning above.
- A witness never holds the key, never asks for it and serves no logins or statements: a login on
  a witness answers `this node is a witness: it holds no password key and serves no logins or
  statements`. Connect clients and administrators to data nodes. A witness given a root password
  prints `HOARDDB_ROOT_PASSWORD was not used: this node is a witness` at start.
- A data node reconfigured as a witness
  (`cluster.witness`) no longer reads its `auth.cluster.pepper`, but the file stays in its data
  directory; move it out if that node should hold no copy.
- The key never goes into the cluster's replicated metadata, a log line or an error.
- `status` on a node shows its `Password key`: `held` when the node holds the key, `fetching` while
  a data node waits for it, `none yet` when the cluster has no users, and `witness`. After `join`, a
  script that needs logins on the new node waits until `status` on it says `held`.
- A file that names another key than the cluster's is moved to `auth.cluster.pepper.wrong-<kid>`
  and kept for you. That copy is not sealed when encryption at rest is turned on later; delete it
  yourself once you no longer need it.

**Keep at least two copies.** Once a cluster has users, they are lost for good, while the data
stays, when every copy of the key is gone: the key cannot be recreated. Three shapes hold a single
copy:

- a cluster of one data node, with or without witnesses, always;
- any cluster, between the moment its first administrator is created and the moment a second data
  node holds the key (normally well under a second, longer while the other data nodes are down);
- at `encryption.mode: on` or `require`, any node whose node master is lost, because its sealed
  copy can no longer be opened.

Back up each data node's data directory, which holds `auth.cluster.pepper`, and, with encryption
on, its node master escrow. Run at least two data nodes so a second copy exists. A data node that
lost only its copy asks for it again; `status` shows `fetching` until it arrives. If no data node
holds the key any more, restore `auth.cluster.pepper` from a backup of that node's own data
directory: with encryption at rest on, a sealed copy opens only on the node that sealed it.

## A cluster of one that started on loopback

A node that lists no other node starts a cluster of one and commits an address only its own
machine can use: `127.0.0.1:5433` for a peer listener on port 5433, and the same for a listener
on `0.0.0.0`. Nodes on the same machine can join it at once. Each one publishes its loopback
`HOARDDB_TCP_LISTEN` (the default `127.0.0.1:7433`) as its driver address when its cluster address
is loopback too, so a driver on the same machine routes to every member. A node whose
`HOARDDB_TCP_LISTEN` is a wildcard (`0.0.0.0:7433`), or whose cluster listener is on `0.0.0.0`,
publishes none and logs `this node publishes no client address` at start; set
`HOARDDB_TCP_ADVERTISE=127.0.0.1:7433` (its own client port) on it and restart. A node on another
machine is refused, because it could not dial the founder back:

```
cannot join node-b@192.0.2.7:5433: this node (node-a) is committed at 127.0.0.1:5433, an address only this machine can use, so node-b could not dial it back. Nothing was changed. On node-a set HOARDDB_CLUSTER_ADVERTISE=...
```

Nothing was changed. Fix it on the founder, which is the only member: set `HOARDDB_CLUSTER_ADVERTISE` to this
machine's address and port (`192.0.2.1:5433`), `HOARDDB_LISTEN` to an address it listens on (`0.0.0.0:5433`),
and `HOARDDB_TCP_LISTEN` to the address drivers use (add `HOARDDB_TCP_ADVERTISE` behind NAT), then restart it.
While it is the only member, it updates its own row and its place in the Raft configuration at that start and
logs `was committed at 127.0.0.1:5433 and is now at 192.0.2.1:5433`; `nodes` shows the new address. Then run
the `join` again. Once the cluster has a second member, a member keeps its address: start it at the address
`nodes` shows. A member that is not the only one and is started with another address logs a
warning and keeps the committed one.

A node that still has a seed list (`HOARDDB_SEED_NODES`) does not update its address, even when it is the only
member left: it logs that it is the only member and keeps the committed address. Start it without the seed list so
it opens as the founder, or set the advertise address back to the committed one.

The fast path has a limit: a cluster that holds data cannot take a node while any database keeps one copy of
each document, and a zero-config node creates databases with one copy. Start small and grow later works for
a cluster that holds no data yet.

## When it refuses

| You see | It means | Fix |
| --- | --- | --- |
| `seed "..." names no node id` (at start) | A seed written as `host:port` | Write it `<node-id>@host:port` on every node |
| `cluster.advertise is not set, and the peer listener binds "0.0.0.0:4433", a wildcard address` (at start), or `this node's cluster address is "...", a wildcard that peers cannot dial` | Peers cannot dial a wildcard | Set `HOARDDB_CLUSTER_ADVERTISE=<this node's address>:<port>` and restart |
| `hash_ring.seed_nodes lists this node (...) at ..., but this node's address is ...` (at start) | The seed list gives this node another address | Write the seed with the address in `cluster.advertise`, else `cluster.listen` |
| `cannot join node-d@...: ... did not answer the identity request (...)` | The new node is down, unreachable, or refused the leader's connection | Check it is running and that the address is the one it advertises; retry |
| `cannot join node-d@...: node-d advertises <addr> (cluster.advertise, else cluster.listen)` | You typed another address than the node advertises | Run `join node-d@<addr> --key-id <key id>` with the address named, or set `cluster.advertise` on it |
| `cannot join ...: <addr> is a loopback or link-local address` | The new node listens on `127.0.0.1` while another member is on another machine | Set `HOARDDB_LISTEN` and, for a wildcard, `HOARDDB_CLUSTER_ADVERTISE` to its real address, restart, retry |
| `cannot join ...: this node (<founder>) is committed at 127.0.0.1:<port>, an address only this machine can use` | The founder started with no advertise, so a node on another machine could not dial it back. Nothing was changed | [A cluster of one that started on loopback](#a-cluster-of-one-that-started-on-loopback): on the founder set `HOARDDB_CLUSTER_ADVERTISE`, `HOARDDB_LISTEN` and `HOARDDB_TCP_LISTEN`, restart it, then run the `join` again |
| `node <node> is already a member at <existing>, so it cannot be joined again at <typed>` ... `took the name <node> from its host name` | A second machine took the same host name, so the same node id, as a member | On that machine set `HOARDDB_NODE_ID=<a unique name>`, restart it, and join it under that name |
| `cannot join ...: it has bootstrapped a cluster of its own` | The new node started with no seeds and made its own cluster, or another node reached it before the join and left it a Raft term | Stop it, start it on a fresh data directory with `HOARDDB_SEED_NODES` naming this cluster |
| `cannot join <node>@<addr>: it holds Raft state of this cluster but has no row in it` | The node is not a member, yet its data directory already holds Raft state this cluster does not vouch for: it may be left from a join that did not finish, or sent by a removed member. Nothing was changed | Stop it, move its data directory (`HOARDDB_DATA_DIR`) aside, start it on an empty one, then run `join <node>@<addr> --key-id <key id>` with the `key_id` on its new start-up line |
| `cannot join node-d@...: node node-d runs build <build>, which supports cluster versions <a> to <b>, and this cluster runs version <V>` | The new node's build is not the cluster's: older, more than one release newer, or one from before the version check (`which sends no state version`) | Run `hoarddb-server -v` on a cluster member and on `node-d`, start `node-d` on a build whose `state_range` includes the cluster's version (or the release the text names), then `join node-d@<addr> --key-id <key id>` again. Nothing was added |
| `cannot join <node>@<addr>: <other> is still seeding, with <k> of its <n> pairs ready, and one join runs at a time while data moves` | Another node is still copying its pairs | Run `status seeding` on `<other>`, and when it is active run the `join` again |
| `cannot join <node>@<addr>: memory database <memory> keeps one copy and cannot take a second one ...` | A memory database keeps one copy and cannot take a second, so the cluster cannot add a data node while it holds one. Nothing was changed | Dump the databases you keep, start the cluster with the nodes it needs, restore them there and leave the memory database out (`drop database` is not available yet) |
| `cannot join <node>@<addr>: database "<db>" keeps one copy of each document (replication factor 1) ...` | A database with one copy cannot hand its only copy of a slot to a joining node, so every slot that moved would stop answering. Nothing was changed | Raise the database's copies first: `alter database <db> { replication_factor: 2 }` needs 3 voters (witnesses count) and a second data node, and the copies are made in the background. Then run the `join` again. With no second data node, form the cluster with at least 3 nodes and create its databases with `{ replication_factor: 2 }` |
| `join <node>@<addr> needs --key-id: the key id <node> printed on its start-up line ...` | The statement has no `--key-id`. Nothing was changed | Run `join <node>@<addr> --key-id <key id>` with the `key_id` the new node printed (step 2) |
| `cannot join <node>@<addr>: the node that answered there holds key <answered>, and the join names --key-id <keyid>` | The key id you typed is not the key the node at that address answered with. Nothing was changed | If `<answered>` is the `key_id` the node printed, run `join <node>@<addr> --key-id <answered>`; if it is not, another node answers at that address |
| `Key "hash_ring.seed_fingerprints" ... is no longer a setting` (at start) | The old setting is still in the configuration file or the environment | Remove `seed_fingerprints` from the configuration file or the environment, restart the node, then join it as steps 1 to 3 say |
| `refused <member>: it asked node <node> to join cluster SHA256:..., and <node> is bound to cluster SHA256:... by ...` (the node refusing another cluster's join) | The node is bound to the cluster it first joined, or to the identity it was started with, and a member of another cluster tried to join it | Stop the node, move its data directory aside (keep it) and start it again on an empty one |
| `node <node> was started with --cluster-identity SHA256:..., and ... binds it to cluster SHA256:...` (at start) | `--cluster-identity` (or `HOARDDB_CLUSTER_IDENTITY`, `cluster.identity`) differs from the identity the node is bound to or from its own log | Start it with the identity the message names as its own, or on an empty data directory to join the cluster you meant |
| `... presented SHA256:..., but member "node-b" is pinned to SHA256:...: another member's key at this address is refused` | A member's key changed, or the address now belongs to another node | [If a member's key changes](#if-a-members-key-changes) |
| `... is not available yet` (`leave`, `remove-node`) | The shell runs neither statement | Start or stop nodes; `join`, `promote` and `replace-node` are available |
| `node node-c is active at epoch <e>, and replace-node gives the identity of a node that is down or dead to a new process` | The cluster has not seen the node down yet, or it is still running | Stop it if it runs, wait until `nodes` shows it down, run `replace-node` again |
| `cannot replace node-c at <typed>: this release replaces a node at its own address, <addr>` | You typed another address than the member's | Start the node at `<addr>` and run `replace-node node-c --with node-c@<addr> --key-id <key id>` |
| `replace-node node-c would leave <n> pairs of database "<db>" ... with no copy` | The node held the only copy of those pairs | Put the moved `ring` directory back and restart the node, or accept the loss with `replace-node node-c --with node-c@<addr> --key-id <key id> --accept-loss` |
| `slot <n> of database "<db>" waits for <node>, which is down: <node> may have ordered writes on this slot while this node was away or catching up ...` | `<node>` went down before the node that answers had caught up with it, so it may hold the only copy of some writes. Nothing was written or returned | Start `<node>` again: the slot opens once it has answered. If its data is gone, run `replace-node <node> --with <node>@<addr> --key-id <key id>`, which gives up its copy. Otherwise the slot opens without it when the time in the text has passed ([Restart a node](replication.md#restart-a-node)) |
| `cannot replace node-c: the node at <addr> holds cluster state, so it did not lose its data` | The node restarted on its own `ring` directory | Nothing to replace: it rejoins by itself; `nodes` shows it active again |
| `cannot replace node-c: <addr> did not answer the identity request` | The node is not running, or not at that address | Start it as [If a member lost its data](#if-a-member-lost-its-data) step 2 says, retry |
| `replace-node node-c: node-c is committed joining, and ... did not finish` | The statement was cut short after its first change | Run the same `replace-node` again: it finishes it |
| `this node holds no cluster state, so it serves its peers only once a member admits it` (at start), or `refused <peer> on the raft channel: this node holds no cluster state and no member has admitted it` (in its log) | The node started with no cluster state and no member has joined it yet | A new node: run `join <node>@<addr> --key-id <key id>` on any member (step 3). A member that lost its data: [If a member lost its data](#if-a-member-lost-its-data) |

## A node on another build is refused

Every node declares the cluster versions its build can run: `hoarddb-server -v` prints `state_level=<n> state_range=<min>-<max>`, and `status` prints the version the cluster runs as `Cluster version`. In this release every build prints `state_level=8 state_range=7-8`, so two nodes work together only when their ranges overlap. A node whose build cannot act at the cluster's version is refused:

- **When you add it.** `join` stops before anything is registered, with `cannot join <node>@<addr>: node <node> runs build ..., and this cluster runs version <V> ...`. A node whose build can act at the cluster's version — including a build one release ahead, such as a 1.4 node joining a cluster still at 1.3's version 7 — is admitted; mixed builds are supported only during an upgrade. A node more than one release newer is refused: the refusal says it is more than one release newer, that a cluster moves one release at a time, and names the ways out — upgrade every member to the next release and finalize the cluster (`status upgrade`, `finalize to <n>`) until it runs the node's oldest version, or start the node on a build whose `state_range` includes the cluster's version (`hoarddb-server -v` prints it). Nothing was changed; then run `join` again.
- **When a member comes back on another build.** Every member refuses its connections and logs `refused <channel> connection from node "<node>": it speaks state versions ...` once a minute. `status` lists it under `Refused peers`. Start the node on the cluster's build. A member whose own build is the older one logs `refused <channel> connection from node "<node>": it writes cluster version <w>, above the highest this build runs (<max>)` instead: the line says how to tell which side to fix. If `status` against `<node>` prints `Cluster version: <w>`, upgrade the refusing member; if the cluster still runs the refusing member's version, start `<node>` on a build whose `state_range` includes it. When a node closes the connection right after the handshake and says nothing, the members log `peer <node> closed the connection right after the handshake: it may run another build`.

Mixed builds are supported only during an upgrade, and only between a release and the one before it: upgrade one node at a time (see [Compatibility and versions](compatibility.md#upgrading)). Do not run two builds side by side for any other reason. To see what each member can run, and to turn a new cluster version on once they all can, see [Upgrade a cluster and turn on a new version](cluster-upgrade.md).

## A node that stops itself: exit code 70

A node stops with exit status **70** when its cluster state disagrees with the cluster's. It refused a committed entry that the cluster accepted (or met an entry it cannot read, or one stamped ahead of its own state), so staying up would serve a stale view and could drop writes the cluster accepted. It does not stay up quietly. Before it exits it logs one error line of this shape:

```text
this node's cluster state and the node that proposed committed entry <index> (term <term>, the leader of that term, <node>) disagree: <reason>. Stopping so this node cannot serve a stale view ...
```

Find it in the node's log:

```bash
docker compose logs <node> | grep disagree     # Docker Compose
journalctl -u <unit> | grep disagree           # systemd
```

The line ends with what to do, and in short:

1. Start the stopped nodes on the build the proposing member runs. `nodes` lists the members. Check a build with `hoarddb-server -v`.
2. Keep the data directory. Do not delete or move it: with replication factor 1 it holds the only copy.
3. If a node will not start on that build, its own start refusal is the line to follow: it names what to do for the refusal it met (a ring format, a sync marker, the cluster version or a snapshot this build cannot read), and every one of them keeps the data directory. Do not start the node on an empty directory.
4. If the node starts and stops again with the same line, its stored state or its raft log is stale or damaged. Replace the node: keep its data directory, move its `ring` directory aside and follow [If a member lost its data](#if-a-member-lost-its-data). If every node stops this way, there is no node to copy from: the way back is the copy of the data directory taken before the upgrade, restored on every node (see [Compatibility and versions](compatibility.md)).

While a node replays its log after a start, a client request to it is answered UNAVAILABLE `replaying its log`. Retry it: the node serves once its log is applied, and a node that has diverged never serves.

The `status` command says which: `Serving: replaying its log` while the log is applied and `Serving: diverged` on a node that is stopping, and a health check answers not healthy with the same reason. On a node with authentication on, a client login is refused until the node serves, so `status` can only be used once it does; before that, read the node's log.

**Restart policy.** Do not let a supervisor restart a node that exits 70 without limit.

- **Docker Compose.** `docker-compose.yml` and `docker-compose.hoarddb.yml` set `restart: unless-stopped`. Compose cannot exclude one exit code, so a node that exits 70 restarts and stops again on the same line. Each loop is one replay that ends at that line, so the loop is cheap, and the line repeats in `docker compose logs`. To end the loop, stop the node on purpose: `docker compose stop <node>`. Compose does not restart a container you stopped.
- **systemd.** No unit ships with hoardDB. If you write one, exclude the code:

  ```ini
  [Service]
  Restart=on-failure
  RestartPreventExitStatus=70
  ```

  A node that exits 70 then stays down until you start it on the right build with `systemctl start <unit>`. A start refused because this build cannot read the node's newest snapshot exits 70 too, so the same setting keeps it down.

**A node whose build cannot run the cluster version.** A node started on a build whose `state_range` does not include the cluster's version refuses to start, or stops when it meets the version in a snapshot or a log entry, with exit status 70 and a line that starts `the cluster version is <V> and this build runs versions <min> to <max>`. The line names the build to start. Nothing in the data directory is changed: keep it, and start the node on a build whose `state_range` includes `<V>` (`hoarddb-server -v` prints it). A line about the `CLUSTER_VERSION` marker file says the file is not one this build writes: move the file aside and start the node again, as the line says.
