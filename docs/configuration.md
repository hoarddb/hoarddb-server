# Configuration

All configuration is done via environment variables or a YAML config file named with `--config` (see [YAML Config File](#yaml-config-file)). Environment variables take precedence over the file, and the file over the built-in defaults.

When a variable and the file differ, the server logs one warning on stderr at start for that key. It names the key, both values and the variable to unset, for example `metrics.listen is set in the config file to 127.0.0.1:9433, but HOARDDB_METRICS_LISTEN=0.0.0.0:9433 overrides it`. The variable still wins. The image you build from the `Dockerfile` sets `HOARDDB_DATA_DIR`, `HOARDDB_LISTEN`, `HOARDDB_TCP_LISTEN` and `HOARDDB_METRICS_LISTEN` itself, so a mounted file that sets those keys needs `-e HOARDDB_METRICS_LISTEN=` (an empty variable is ignored) to take effect.

[Default settings](defaults.md) lists every setting with the value it has when you set nothing.

A variable that holds a number or a switch must parse. A number is a plain integer with no unit, space or fraction (`HOARDDB_MEMTABLE_MB=64`, not `64MB` or `64.5`); a switch is `true`, `false`, `1`, `0`, `yes` or `no`. The switches are `HOARDDB_METRICS_ENABLED`, `HOARDDB_AUDIT_ENABLED`, `HOARDDB_PPROF_ENABLED`, `HOARDDB_AUTO_REBALANCE`, `HOARDDB_AUTH_BOOTSTRAP_ROOT`, `HOARDDB_REQUIRE_ROOT_PASSWORD` and `HOARDDB_UNSAFE_ACK_BEFORE_SYNC`. Any other value stops the server at start with a message that names the variable, the value and the fix, and lists every bad variable at once. It is never replaced by the default.

## Server flags

These flags are for `hoarddb-server` itself; every one is shown by `hoarddb-server --help`.

- **`--config <file>`** names a YAML configuration file (also `HOARDDB_CONFIG`; the flag wins).
- **`--cluster-identity <SHA256:...>`** sets the cluster identity the node is allowed to join (also `cluster.identity`; the flag wins).
- **`-reset-password <user>`** resets a user's password on a stopped single-voter node, prompting twice without echo. Add **`-force`** when the cluster has other data members, which receive the change when they next connect. It works only on a cluster whose single voter is the node it runs on; [User management](user-management.md) shows the procedure.
- **`-repair-log <segment>:<offset>`** repairs a damaged log on a stopped node after the start's refusal printed `hoarddb-server -repair-log <segment>:<offset>`. It copies what it changes aside, lists every discarded entry and never reuses their sequences. Linux only; see [When the log refuses a damaged entry](backup-restore.md#when-the-log-refuses-a-damaged-entry).
- **`-export-key <file>`** and **`-import-key <file>`** export and import the node master for escrow on a stopped node; `-import-key` replaces an existing wrapped node master only with **`-force`**; see [Losing the key](#losing-the-key).
- **`-v`**, **`-version`**, **`--version`** print the version line and exit.

## Environment Variables

### Core

| Variable | Default | Description |
|----------|---------|-------------|
| `HOARDDB_TCP_LISTEN` | `127.0.0.1:7433` | TCP+TLS driver listener address. The default is this machine only; set `0.0.0.0:7433` (or one interface's address) to accept clients from other machines. |
| `HOARDDB_LISTEN` | `127.0.0.1:4433` | This node's address in the ring: the address its peers are told to reach it on. Other nodes reach this node on it. Set it to the node's own address, such as `192.0.2.1:4433`, on every node of a cluster that spans machines. A node whose seeds are on another machine but which is still on loopback is refused at start. See [Security](security.md#opening-a-node-to-other-machines). |
| `HOARDDB_TCP_ADVERTISE` | empty | The `host:port` a member of the entry-ring cluster tells drivers to connect to (yaml `tcp.advertise`); Set it when `HOARDDB_TCP_LISTEN` is a wildcard or loopback address. It must be on the same host as the node's cluster address (`cluster.advertise`, else `cluster.listen`), and a different port is fine: a node refuses to start with any other host. Empty: the node publishes `HOARDDB_TCP_LISTEN` when another machine could dial it, or when it and the cluster address are both loopback (a ring on one machine), and nothing otherwise (a wildcard address, or loopback on a ring other machines dial), with a warning at start; a member that publishes nothing has no driver address, and a driver that routes by the cluster's topology skips it. |
| `HOARDDB_DATA_DIR` | `./data` | Data directory, relative to the working directory. |
| `HOARDDB_BLOB_DIR` | `<HOARDDB_DATA_DIR>/blobs` | Where blob buckets keep their payload files. Set it to put large payloads on a volume of their own, for example `HOARDDB_BLOB_DIR=/mnt/blobs`. It belongs to one node: the server refuses to start on a directory another running node holds, refuses the data directory itself, and refuses one named `store`, `keys`, `wal` or `cluster`, or inside such a directory. The node keeps everything it holds in `<data directory>/ring`, so point it outside that directory too ([Where the data lives](store-types.md#where-the-data-lives)). A database cannot be named after the directory (`blobs` by default). When the directory is on a different filesystem from the data directory, the disk ratio and the join guard cover both (a `blob_disk` resource beside `disk`). |
| `HOARDDB_MAX_BLOB_BYTES` | `16777216` (16 MiB) | A ring node does not read this key, and a blob store takes no writes ([Limitations](limitations.md)). The real ceiling on what one write may carry is 16 MiB less 64 KiB (about 15.9 MiB), see [Limits](limits.md); keep larger files on your own storage instead, see [Large file stores](large-files.md). YAML key: `storage.max_blob_bytes`. |
| `HOARDDB_MAX_DOCUMENT_BYTES` | `25165824` (24 MiB) | A ring node does not read this key, so setting it changes nothing. The real ceiling is fixed: the values one write carries may be at most 16 MiB less 64 KiB (16,711,680 bytes, about 15.9 MiB), because a write travels to its owner and to every copy in one message of at most 16 MiB. A larger write is refused with `INVALID_ARGUMENT`, naming the size and the limit, and nothing is written. An update that would make the stored document larger than this is refused too, and nothing is written. A list that grows belongs in a nested store field, and a large value on your own storage behind a pointer document, see [Large file stores](large-files.md) and [Limits](limits.md). YAML key: `storage.max_document_bytes`. |
| `HOARDDB_NODE_ID` | `hostname` | Unique node identifier. The host name default is never matched to a `HOARDDB_SEED_NODES` entry by id, because cloned hosts share one: a node listening on `0.0.0.0` and listed as `<node-id>@<address>` must set it. A cluster node that lists no other node (it starts a cluster of one) may leave it: the host name is its id, and the start line says so. A node whose id is listed at another node's address stops at start. |
| `HOARDDB_SEED_NODES` | (none) | The nodes this node knows, as `node-id@host:port`. A node with none starts a cluster of one; a later node lists the nodes that already exist and is admitted by `join <node>@<host:port> --key-id <key id>` on a member (see [Cluster mode](#cluster-mode)). A list that names one node id at two addresses, or one address under two node ids, stops the server at start, naming both; a node whose list places a node id at another address than a member's list is never confirmed by that member and serves nothing, naming the id and both addresses. |

### TLS

| Variable | Default | Description |
|----------|---------|-------------|
| `HOARDDB_TLS_MODE` | `auto` | The only mode: every node serves the certificate it generated itself. Any other value, including `custom`, stops the server at start-up with an error (see [Custom certificates](#custom-certificates)) |
| `HOARDDB_TLS_CERT` | (none) | Refused at start: a node serves only its generated certificate, and the error names this setting (see [Custom certificates](#custom-certificates)) |
| `HOARDDB_TLS_KEY` | (none) | Refused at start: a node serves only its generated certificate, and the error names this setting (see [Custom certificates](#custom-certificates)) |
| `HOARDDB_TLS_CA` | (none) | Refused at start: there is no certificate authority to configure, and the error names this setting (see [Custom certificates](#custom-certificates)) |

### Authentication

| Variable | Default | Description |
|----------|---------|-------------|
| `HOARDDB_ROOT_USER` | `admin` | Root username for first start. |
| `HOARDDB_ROOT_PASSWORD` | asked on a terminal on first start | Root password, used only to create the root user on the first start. If unset, a first start from a terminal asks for one (twice), and a first start with no terminal refuses, writes nothing and says to set it. Only a salted record that cannot log in by itself is kept, in `<HOARDDB_DATA_DIR>/ring` (the cluster's state: the first data node started with it creates the cluster's first administrator, and a node of a cluster that has users, a joiner or a witness ignores it with a warning); the password itself is never written to disk. The server forgets the value, but the operating system keeps the process's starting environment readable by the server's user and by root (`/proc/<pid>/environ`) until the server exits. Use `HOARDDB_ROOT_PASSWORD_FILE` to avoid that. Later changes go through `alter user <name> password`, logged in as an administrator. A container always needs it (the image sets `HOARDDB_REQUIRE_ROOT_PASSWORD=true`). |
| `HOARDDB_ROOT_PASSWORD_FILE` | (none) | Path to a file holding the root password, read instead of putting it in the environment (an environment variable is visible in `docker inspect` and `/proc`; a file is readable only by whoever can read the file). Keep it at 0600; a broader mode is warned about, an empty or unreadable file stops the server at start-up. If both this and `HOARDDB_ROOT_PASSWORD` are set the file wins, and the server logs a warning when they differ. Like `HOARDDB_ROOT_PASSWORD`, it only seeds the root user on the first start. |
| `HOARDDB_REQUIRE_ROOT_PASSWORD` | `false` | With `true`, a first start that is not given `HOARDDB_ROOT_PASSWORD` or `HOARDDB_ROOT_PASSWORD_FILE` refuses to start, naming the variable, instead of asking for one on a terminal. The recommended production setting, so an unattended node never invents its own root password. Restarts are unaffected: once the root user exists, nothing is asked for. YAML: `auth.require_root_password`. |

The password settings that remain are in [Defaults](defaults.md#authentication).

### Cluster mode

Every node starts as an entry-ring cluster member: it binds the peer listener (`127.0.0.1:4433` by default) and keeps its cluster state in `<data dir>/ring`. A node with no settings is a cluster of one, which can be joined by other nodes later. There is no node without a cluster: `HOARDDB_CLUSTER_ENABLED=false` (or `cluster.enabled: false`) is refused at start, and so is a data directory that a node started without a cluster wrote (see [Backup and restore](backup-restore.md#move-a-node-that-ran-without-a-cluster)).

The peer listener binds `HOARDDB_CLUSTER_LISTEN`, which defaults to `HOARDDB_LISTEN` (port 4433). It may not share a port with the driver listener (`HOARDDB_TCP_LISTEN`): the start is refused, naming `cluster.listen`. Nodes talk to each other on this port only; this build binds no separate node-to-node listener, and a start whose file or environment still sets the earlier node-to-node listen key is refused with an error that names the key and says to unset it. Every peer connection is mutual TLS and is accepted only from a key the cluster recorded for that node: there is no trust on first use, and a connection to a node is accepted only if that node presents the key recorded under its id. A node never dials an address that no member and no configured server names: `join` registers the address first.

An address with an IPv6 zone, such as `[fe80::1%eth0]:4433`, only means something on this host, so a node in cluster mode refuses to start with one as the address peers would be told to dial: `HOARDDB_CLUSTER_LISTEN` (`cluster.listen`) or `HOARDDB_CLUSTER_ADVERTISE` (`cluster.advertise`), or, when `cluster.listen` and `cluster.advertise` are both unset, `HOARDDB_LISTEN` (`server.listen`). The message names the key you set. Use the node's routable address instead, for example `192.0.2.1:4433`.

`HOARDDB_SEED_NODES` lists the nodes of the cluster. `HOARDDB_REPLICATION_FACTOR` above 1 is refused at start: a database's copies are set with `create database <name> { replication_factor: N }`. `HOARDDB_NODE_ID` may not contain a colon.

**Which node starts the cluster.** One rule: a node starts a new cluster when `HOARDDB_SEED_NODES` is empty or names only itself, and joins when it names any other node. So the first node lists nobody (or only itself), and every later node lists the nodes that already exist, not itself. Do not give every node the same list: all of them would wait to be joined and none would start the cluster. A node that waits to be joined logs a warning, and `entry-ring node open` shows `join` instead of `bootstrap`.

**Trust.** A node is not started with its peers' keys. Each node prints its own key id on its start-up line (`entry-ring node open`, field `key_id`), and a member admits the node with `join <node>@<host:port> --key-id <key id>`. List the nodes in `HOARDDB_SEED_NODES` as `<node-id>@<address>`; seeds need no fingerprints. A seed that names this node's own id at an address other than its advertised one is refused, naming both. The start-up line shows the node id (`id`), its key id (`key_id`), the cluster's identity (`cluster_identity`, or `none yet (waiting to be joined: ...)` for a node that is joining and holds no cluster yet), its advertised address (`data_addr`), `bootstrap` or `join` (`mode`) and its directory (`dir`). A node that founds a cluster prints its cluster identity once the cluster exists; a member whose state is still loading prints the identity its ring directory recorded, or `unknown yet (its cluster state has not loaded: run 'status' once it serves)`, and says it started a new cluster only at the start that created it.

**The cluster identity.** A cluster has an identity, `SHA256:<64 hex>`: the key id of the anchor key the founding node minted. Every member prints it on its start-up line. Set it on a node that is about to join, with `HOARDDB_CLUSTER_IDENTITY` (`cluster.identity`) or `--cluster-identity` (the flag wins over the setting), and that node refuses any other cluster from the start. It is optional but recommended. Without it, a node that holds no cluster state accepts the first cluster that admits it, logs `this node joined cluster SHA256:... and is bound to it: it refuses any other cluster from now on. Start it with --cluster-identity SHA256:... to say so from the start`, and records that identity in the file `cluster.identity` in its ring directory (`<data dir>/ring/`). From then on it refuses any other cluster, with a text that names the identity it is bound to; to move the node to another cluster, stop it, move its data directory aside (keep it) and start it again on an empty one. A node started with a `--cluster-identity` that differs from the one it is bound to, or from its own log, refuses to start and names both. **Without `--cluster-identity`, whoever reaches the new node's peer port first binds it.** Any process that can connect to that port and presents a self-consistent ledger of its own (one it minted itself) is accepted as the node's cluster, and the node then refuses your real cluster. On any network you do not fully control, start a joining node with `--cluster-identity`.

**Adding a node: start it, then join it.** The full procedure, with the refusals you can meet and their fixes, is [Add a node to a cluster](cluster-add-a-node.md). A node joins in two steps. Existing members are not reconfigured or restarted: each learns the new node's key from the committed member row.

1. Start the new node with the nodes that already exist in its seed list, and, if you can, `--cluster-identity SHA256:<64 hex>` copied from a member's start-up line. The second node (`node-b`) lists `node-a` alone: `HOARDDB_SEED_NODES=node-a@192.0.2.1:4433`. The third (`node-c`) lists both: `HOARDDB_SEED_NODES=node-a@192.0.2.1:4433,node-b@192.0.2.2:4433`. The node waits to be joined and prints its own key id on its start-up line. No member answers a node it does not know, and the new node takes the leader's connection only on the identity channel and only with a trust ledger that names the leader's key.
2. Run `join` on any member, with the key id the new node printed. The statement is forwarded to the cluster's leader, which dials the new node, pushes it the cluster's trust ledger (the anchor-signed founding record and every admission since), which the new node verifies, and commits the node only if it answered with that key. A `join` without `--key-id` is refused and changes nothing:

```
join node-b@192.0.2.2:4433 --key-id SHA256:<64 hex>
join node-w@192.0.2.3:4433 --key-id SHA256:<64 hex>
join node-c@192.0.2.4:4433 --key-id SHA256:<64 hex>
```

```
Added node-b@192.0.2.2:4433 as a member: joining, then active when it holds the slots it will own (epoch 2)
Added node-w@192.0.2.3:4433 as a witness: it votes and holds no documents (epoch 2)
Added node-c@192.0.2.4:4433 as a member: joining (not a voter: the cluster already has its 3 voters) (epoch 3)
```

A node that votes is promoted by the join while the cluster has a free voter slot (`cluster.voters`, 3 by default, witnesses included); a node that finds none joins without a vote, and `promote <node>` gives it one after a slot is freed. A node that would make the voters an even number (1 to 2, 3 to 4 with `cluster.voters: 5`) is given its vote once it is active instead. After that, the leader gives any active member without a vote one whenever a slot is free and the member answers, so raising `cluster.voters` gives members without a vote their votes. A witness is a node started with `HOARDDB_CLUSTER_WITNESS=true`; the join takes that from the node itself. The address you type must be the one the node advertises (`HOARDDB_CLUSTER_ADVERTISE`, else `HOARDDB_CLUSTER_LISTEN`); if it is not, the refusal prints the one to use. Running the same `join` again answers the same line.

**Joining a cluster that holds data.** The new node copies the pairs it will own, then the leader activates it; `status seeding` on it shows the copy ([Add a node](cluster-add-a-node.md)). `join` refuses while a database keeps one copy of each document. Raise the factor first with `alter database <db> { replication_factor: 2 }`: the cluster makes the new copies in the background, and `describe database` shows `Copies` while it runs. A cluster of 1 or 2 nodes cannot reach two copies for a data node, and a memory database keeps one copy by definition, so only a cluster of 3 or more nodes whose databases hold two copies or more can take a node while it holds data. `replace-node` brings back a member that lost its data, under its own id and at its own address ([If a member lost its data](cluster-add-a-node.md#if-a-member-lost-its-data)). A joined node publishes the client address it is configured with (`HOARDDB_TCP_ADVERTISE`, else a listen address another machine can dial); a node with none publishes no driver address, and a driver that routes by the cluster's topology skips it. Set `HOARDDB_TCP_ADVERTISE` on a node before you join it if drivers should reach it directly.

`HOARDDB_CLUSTER_ALLOW_MEMBERSHIP` is the lock on these statements: `false` refuses every membership statement on this node, and on the leader on behalf of the members that forward to it. `leave` and `remove-node` are not shell statements yet; the shell runs `join`, `promote` and `replace-node`.

| Variable | Default | Description |
|----------|---------|-------------|
| `HOARDDB_CLUSTER_ENABLED` | `true` | The key is retired: every node is an entry-ring cluster member, so this is on by default. `false` is refused at start; `true` still starts and prints one line on stderr saying the key is gone. A node that lists no other node in `HOARDDB_SEED_NODES` founds a cluster of one and may leave `server.node_id` unset: it takes the host name and records it in `node.id` in the data directory, and keeps that id if the host name changes. A node that lists another node needs `server.node_id` set to a name no other node uses; a start without it is refused, naming the key to set. YAML: `cluster.enabled`. |
| `HOARDDB_CLUSTER_LISTEN` | (`HOARDDB_LISTEN`) | The address the peer listener binds, as `host:port`. Empty uses `HOARDDB_LISTEN`. YAML: `cluster.listen`. |
| `HOARDDB_CLUSTER_ADVERTISE` | (`HOARDDB_CLUSTER_LISTEN`) | The address peers are told to dial, as `host:port`. Required with cluster mode when the listen address is a wildcard (`0.0.0.0` or `::`) and the node lists another node in `HOARDDB_SEED_NODES`, because no other machine can dial a wildcard; set it to this node's own address, such as `192.0.2.1:4443`. A node that lists no other node needs none: it is seated at `127.0.0.1` until it is told otherwise. An address that is not on this machine's loopback needs a listener that serves it: with `HOARDDB_LISTEN` on loopback the start is refused and names the variable to set. YAML: `cluster.advertise`. |
| `HOARDDB_CLUSTER_IDENTITY` | (none) | The identity of the cluster this node may join, `SHA256:<64 hex>`, as a member prints it on its start-up line (`cluster_identity`). With it the node refuses any other cluster from the start; without it a node that holds no cluster state accepts the first cluster that admits it and is bound to that one from then on. Optional, recommended on every node that joins. The `hoarddb-server --cluster-identity` flag wins over it. YAML: `cluster.identity`. |
| `HOARDDB_CLUSTER_WITNESS` | `false` | Joins the node as a witness: it votes in elections and holds no data. YAML: `cluster.witness`. |
| `HOARDDB_CLUSTER_ALLOW_MEMBERSHIP` | `true` in cluster mode | `false` refuses `join`, `promote`, `leave`, `remove-node` and `replace-node` on this node and, when it leads, for the members that forward to it; a change window is the use. `leave` and `remove-node` are not shell statements yet. YAML: `cluster.allow_membership`. |

#### Cluster timing

The three Raft timers below are read at start. Each must be at least 5 ms, the election timeout must be at least the heartbeat timeout, and the leader lease must not be longer than the heartbeat; a value outside those bounds stops the server at start, naming the key. Keep `cluster.raft_heartbeat_ms` the same on every member.

| Variable | YAML key | Default | Description |
|----------|----------|---------|-------------|
| `HOARDDB_CLUSTER_RAFT_HEARTBEAT_MS` | `cluster.raft_heartbeat_ms` | `400` | Milliseconds a voter waits without hearing from the leader before it calls an election. The leader sends a heartbeat every tenth of this. |
| `HOARDDB_CLUSTER_RAFT_ELECTION_MS` | `cluster.raft_election_ms` | `400` | Milliseconds a candidate waits for votes before it calls another election. At least the heartbeat value. |
| `HOARDDB_CLUSTER_RAFT_LEADER_LEASE_MS` | `cluster.raft_leader_lease_ms` | `300` | Milliseconds a leader keeps leading without an answer from a majority of voters. At most the heartbeat value. |

### Replication

| Variable | Default | Description |
|----------|---------|-------------|
| `HOARDDB_REPLICATION_FACTOR` | `1` | Above `1` the server refuses to start: a database sets its own copies with `create database <name> { replication_factor: N }` (see [Copies per database](#copies-per-database)). |
| `HOARDDB_WRITE_CONCERN` | (empty) | No effect: a write waits for a majority of its database's copies whatever this says ([What an answered write promises](replication.md#what-an-answered-write-promises)). A value other than `1`, `one`, `majority` or `all` stops the server at start. YAML: `server.write_concern`. |
| `HOARDDB_TTL_SWEEP_SECONDS` | `60` | No effect on a ring node: it has no TTL index sweeper. An expired document or element is invisible to every read at once, and the node removes it on its retention tick (`replication.retention_check_seconds`), charged to `storage.reclaim_keys_per_second`; see [Expiry](limitations.md#expiry). |
| `HOARDDB_TTL_SWEEP_BUDGET_SECONDS` | `5` | No effect on a ring node: its expiry removal is charged to the node's one reclaim budget (`storage.reclaim_keys_per_second`) on the retention tick instead. |
| `HOARDDB_REPLICATION_RETENTION_CHECK_SECONDS` | `60` | Seconds between the entry-ring node's background reclaim ticks (YAML `replication.retention_check_seconds`, 1 to 3600). Each tick sweeps the dedupe entries that have left `replication.dedupe_window`, retired fields, dropped buckets and expired records, on the `storage.reclaim_keys_per_second` budget every background sweep shares. A tick also removes write-ahead log segments past `replication.retained_log_seconds` and `replication.log_max_bytes`, and those a log cut you armed allows ([Replication](replication.md#how-long-the-log-is-kept)). A value outside the range stops the server at start, naming the key. |
| `HOARDDB_REPLICATION_STOP_DRAIN_MS` | `8000` | Milliseconds (YAML `replication.stop_drain_ms`, 0 to 120000) a node being stopped cleanly waits, counted from the start of its stop and including the hand-over of Raft leadership, for its copies to receive what the node acknowledged. A write sent to the node meanwhile is answered `STOPPING`, which a client can send again under the same request id (the Go driver does so by itself from v0.6.0); reads are served. `0` does not wait: the stop logs what its copies lack and stops at once. The default and the closes that follow it fit inside Docker's default stop timeout of 10 seconds, after which `docker stop` sends `SIGKILL`: with a longer grace period (Kubernetes' `terminationGracePeriodSeconds` is 30 seconds by default) the value can be raised, and with a shorter one it must be lowered, or the kill arrives mid-wait and the stop is a crash. A value outside the range stops the server at start, naming the key. |
| `HOARDDB_WAL_RETENTION_INTERVAL` | `60` | No effect on a ring node: its write-ahead log is bounded by `replication.retained_log_seconds` and `replication.log_max_bytes` ([Replication](replication.md#how-long-the-log-is-kept)). (`server.wal_retention_seconds`) |
| `HOARDDB_DISK_HIGH_WATER` | `85` | Used-disk percent (0-100) at or above which this node copies in no bucket it does not already hold and votes against a new cluster member: an mmap-backed write into a full disk crashes the node (SIGBUS). A bucket it refuses stays on its other copies, and is unwritable if this node is its owner, until space is freed. `0` disables the guard. |
| `HOARDDB_AUTO_REBALANCE` | `true` | No effect: nothing reads it. YAML: `server.auto_rebalance`. |

Every ring node keeps a write-ahead log and, by itself, removes
what is older than `replication.retained_log_seconds` or beyond `replication.log_max_bytes`
once nothing needs it, even on a single node
([Replication](replication.md#how-long-the-log-is-kept)).

A cluster with exactly two members can permanently lose the ability to change
membership at all if either node dies (a majority of 2 is 2) — this is logged
loudly at startup, but there is no automatic recovery from it. Use an odd
member count of three or more in production.

### Cluster trust

hoardDB uses self-signed certificates, so a node cannot learn a peer's identity from a CA. A cluster records the key of every member in its own state: a founding record signed by the anchor key, and a signed entry for every node admitted since. A node that joins is told which node to trust by the `--key-id` of the `join` statement, and the members learn its key from the committed member row. No node is started with a list of peer keys. See [Cluster mode](#cluster-mode) and [Add a node to a cluster](cluster-add-a-node.md).

### Storage (BadgerDB tuning)

| Variable | Default | Description |
|----------|---------|-------------|
| `HOARDDB_BADGER_BLOCK_CACHE_MB` | `128` | BadgerDB block cache, in MiB. A node keeps one BadgerDB instance that every bucket shares, so this is a node-wide cost and does not multiply by bucket count. Raise it when the working set outgrows it and reads start to touch the disk. |
| `HOARDDB_BADGER_INDEX_CACHE_MB` | `64` | BadgerDB index cache, in MiB. Node-wide, like the block cache. |
| `HOARDDB_BADGER_NUM_COMPACTORS` | `4` | BadgerDB background compaction goroutines for the node. Node-wide; lower it to bound background CPU. |
| `HOARDDB_DOCUMENT_CACHE_MB` | `0` (off) | The budget of the document cache, in MiB, for the whole node. When it is on, a read of a document by its `_id_` (`get`, `get` with named fields, and each key of `get-many`) is answered from memory when the document was read before and has not changed, and every write to the document makes the next read see it. `0` turns the cache off. The smallest budget is `8`; `1` to `7`, or a negative number, stops the server from starting, with an error naming the key and both fixes. A document over 32 KiB is never cached, at any budget. It holds documents only: reads of a store field (`peek`, `list`, `count`) and `list` and `count` of a bucket do not use it. The cache is one per node and costs nothing per bucket. It uses more memory than its budget once full, and that memory is no longer available to the operating system's file cache, so set it with the block cache in mind; the server logs the budget at start and warns when the two caches together pass half of the node's memory limit. YAML key: `storage.document_cache_mb`. |
| `HOARDDB_MEMORY_CAP_MB` | `0` (a quarter of the node's memory) | The most the memory databases (`storage: memory`) on this node hold together, in MiB. `0` or unset takes 25% of the node's memory; a negative value stops the server at start. A write that would grow them past the cap is refused with `UNAVAILABLE`, naming this setting and what to do, and nothing is written; deletes, reads and `create bucket` are still admitted. YAML key: `storage.memory_cap_mb`. See [Durability](durability.md#memory-databases) and [Limits](limits.md#how-big-can-one-thing-be). |
| `HOARDDB_BADGER_TABLE_SYNC` | `msync` | How the store makes each new table file durable: `msync` or `stepwise`. `stepwise` can lower write tail latency, but has been tested only on ext4 with a journal (XFS is expected to be safe but untested); see "New table files and your filesystem" below. Any other value stops the server from starting, with an error naming the key and both values. YAML key: `storage.badger_table_sync`. |

### Storage memtable

| Variable | YAML key | Default | Range |
|----------|----------|---------|-------|
| `HOARDDB_MEMTABLE_MB` | `storage.memtable_mb` | chosen at first start from memory (`32`, `64` or `128`) | `32` to `1024` (MiB) |

The memtable is the write buffer in front of the node's one store; every bucket
shares it, so this is a per-node setting and does not multiply by bucket count.
A value outside the range, or one that is not a whole number, stops the server at start with a message that names the
value, the bound and the fix; it is not silently adjusted.

#### How big is my memtable, and why

- **A new node chooses its memtable once**, when it creates its store, from the
  memory it is allowed (its cgroup limit, or the machine's RAM): 32 MiB below
  3.5 GiB, 64 MiB from 3.5 GiB, 128 MiB from 7 GiB. It keeps that size from then on, even if the
  machine is later resized, so a node that crashed is never asked to replay its
  log into a smaller memtable. The choice is saved in
  `<data dir>/store/memtable-choice.json`; copy it with the store. A store
  that holds data and no such file keeps the size it last ran at.
- **`status` in the shell shows the size and why**, and the server logs it at every
  start, with the memory it was chosen from:

  ```text
  memtable: 64 MiB, chosen now for this new store from this node's memory limit of 3.8 GiB (the host's MemTotal; no cgroup memory limit is set). … The choice is saved in /var/lib/hoarddb/store/memtable-choice.json and kept on every restart, even if this host's memory changes. To use another size, set storage.memtable_mb (32 to 1024) in the config file.
  ```

  A size that is large for the node's memory (write bursts predicted over a
  third of it) is logged as a warning that says how much memory the node needs.
- **Set `storage.memtable_mb` to choose it yourself.** 256 MiB and above are only
  ever set this way. Prefer the config file to `HOARDDB_MEMTABLE_MB`: a variable
  lost on a restart takes the node back to its chosen size. Removing the setting
  goes back to the chosen size too.
- **A node that joins a cluster must run the cluster's size.** `join` refuses a
  node at another size and says what to set; if its machine is too small for
  the cluster's size, give it more memory before it joins. Members already
  running at different sizes log an error naming each other, and `status` shows
  `DIFFERS`. The difference is not cosmetic: a member at a smaller size cannot
  apply the larger members' biggest batches. Its replication stops at the
  first such batch, and the owner's log names the member, the batch and the
  size it needs, until you set that member to the cluster's size and restart
  it. Nothing is lost while it waits; the owner keeps the batch and re-sends it.
  A smaller member killed (`kill -9`, power loss) while it refuses such a batch
  still stalls on it after its restart, and once resized and restarted it holds
  the batch once, in a FIFO, LIFO or heap bucket as in any other.
  **Give every node the same `storage.memtable_mb`**, set explicitly in each node's config file.
- **If the choice file is missing** from a store that already exists, the node
  keeps the size the store last ran at, so that it never shrinks, and records
  that size as the store's choice, even if a setting asked for it at the last
  run. The start-up line says so.

**What it trades.**

- **Write stalls.** A bigger memtable flushes less often, so a burst of writes
  stalls less. A small one flushes more often and stalls longer under a heavy
  write load.
- **The largest batch.** Every member judges a write by the smallest batch any
  member can commit, the bound of the smallest memtable a member may run (32 MiB):
  about 4.8 MiB (5,033,164 bytes) of batch. That bound is the same on every host
  and at every memtable size. A batch over it (an insert-many, or one batch of
  `hoarddb ingest`) is refused with a message that names the limit and says how
  to split it.
- **Memory.** The node holds up to three memtables, and each takes memory only
  as it fills. A larger memtable means more memory in use under a write burst;
  plan memory for that and keep an eye on the `memory` ratio.

**Lowering it after a crash: "Memtable size mismatch".** The size is fixed when the
server starts. If the node was killed (`kill -9`, power loss, the out-of-memory
killer) while running at a larger size, the write-ahead log it left cannot be
replayed into a smaller memtable. The server refuses to start in that case. This
can also happen when you remove an explicit setting after a crash: the node goes
back to its chosen size. It then says:

```text
Memtable size mismatch: this node now runs at its chosen 64 MiB because
storage.memtable_mb is not set and HOARDDB_MEMTABLE_MB is not set, but its node
store directory /var/lib/hoarddb/store was last running with 256 MiB and was not
stopped cleanly: 1 write-ahead log file(s) of unflushed writes remain (000001.mem),
and they do not fit in a 64 MiB memtable. Nothing is lost. To fix it, set
HOARDDB_MEMTABLE_MB=256 (or storage.memtable_mb: 256 in the config file), start the
node once and wait until it is serving, then stop it cleanly (SIGTERM or Ctrl-C,
not kill -9) and remove the setting: the node goes back to its chosen 64 MiB.
```

When a setting asks for the smaller size, the message names it:

```text
Memtable size mismatch: this node is set to 128 MiB by HOARDDB_MEMTABLE_MB, but its
node store directory /var/lib/hoarddb/store was last running with 256 MiB and was
not stopped cleanly: 1 write-ahead log file(s) of unflushed writes remain
(000001.mem), and they do not fit in a 128 MiB memtable. Nothing is lost. To fix
it, set storage.memtable_mb (or HOARDDB_MEMTABLE_MB) to 256, start the node once
and wait until it is serving, then stop it cleanly (SIGTERM or Ctrl-C, not kill
-9). After that you can lower it to 128.
```

Without this check the store would exit with `Arena too small`, which names
neither the setting nor the way out; if you meet that message, this is the cause,
and the fix is the same. A node that stopped cleanly can change to any size in the
range, and raising the size is always allowed.

```yaml
storage:
  memtable_mb: 256
```

### Storage durability

| Variable | YAML key | Default |
|----------|----------|---------|
| `HOARDDB_UNSAFE_ACK_BEFORE_SYNC` | `storage.unsafe_ack_before_sync` | `false` |

A ring node answers a write to a **durable** database (the default) only once
it is on its own disk, so an acknowledged write survives a crash of the process,
a kernel crash and a power cut. With two copies or more it also waits up to
`replication.wc_timeout_ms` (5000 by default) for a majority of the copies
([What an answered write promises](replication.md#what-an-answered-write-promises)). Every ring node keeps a write-ahead log, on a single node too. It
writes each entry to that log and syncs the log before it applies the entry;
writes that arrive together share one sync, so many clients writing at once
cost far fewer syncs than writes. A client writing one document at a time waits
for one disk flush per write, and a batch insert is one sync for the whole
batch.

Two database options change that durability:

- **`durability: buffered`** answers a write before its fsync and syncs the log
  in the background. A power cut or a kernel crash can lose the last acknowledged
  writes of each writer; a process kill loses nothing. See
  [Durability](durability.md#durability-buffered-and-memory-databases).
- **`storage: memory`** keeps the database's documents only in the node's
  memory: no log append and no fsync. A restart empties it; its buckets stay.
  See [Memory databases](durability.md#memory-databases).

**`HOARDDB_UNSAFE_ACK_BEFORE_SYNC` has no effect on a ring node.** Setting
`storage.unsafe_ack_before_sync` changes nothing there; use `durability: buffered`
for a database that answers before its fsync, or `storage: memory` for one that
keeps nothing on disk.

#### Write-ahead log segments

| Variable | YAML key | Default |
|----------|----------|---------|
| `HOARDDB_WAL_PREALLOCATE` | `storage.wal_preallocate` | `auto` |

The entry-ring node's write-ahead log, which every server opens, reads this
setting.

- `auto` (the default) turns `on` for ext2, ext3 and ext4 only and leaves it off
  on every other filesystem, XFS included, until it has been measured there.
  To turn it off, set `HOARDDB_WAL_PREALLOCATE=off`.
- `off` starts each 64 MiB log segment empty and lets it grow.
- `on` writes zeros through each segment before the log uses it and keeps the
  next segment ready, so a flush of the log writes data only. It can lower the
  latency of replicated writes. It holds 128 MiB of disk ahead of the log (the
  active segment and the spare) and writes about as many bytes of zeros as of
  log entries.

Any other value (`true`, `ON`, or `wal_preallocate: ""` in the YAML file) stops the
server from starting, with an error that names the key, the variable and the three values. (An empty
`HOARDDB_WAL_PREALLOCATE=` is ignored and gives the default.) A change
needs a restart. In a cluster, change it one node at a time: change it on one
node and restart it, wait until `status` shows the expected `WAL` row, then do
the next. Wait for the restarted
node's `Catch-up: 0 pairs behind` line in `status` too, before you stop the next
node
([Restarting a member under writes](compatibility.md#restarting-a-member-under-writes)):
stop the node that holds the only copy of a write and its slots are refused until it is
back, or open without the write after 10 minutes. The setting does not
change how the log's entries are written.

**What the 128 MiB moves.** With preallocation in effect (the default on ext2/3/4, or `on`), an idle node already holds about 128 MiB
of log at rest, so the disk high-water mark (`server.disk_high_water_pct`) is reached 128 MiB sooner.
A node that cannot make its next segment because the disk has no room refuses
writes, and `status`, `HEALTH_CHECK` and `/ready` say so with the fix: free
space, or turn preallocation off. Each start begins a new log segment and leaves
the old ones, and the log is kept to its two retention settings
([Replication](replication.md#how-long-the-log-is-kept)).

**What each start logs** (INFO, with the fields `mode`, `configured`,
`filesystem` and `reason`):

    entry-ring: write-ahead log segments are preallocated (storage.wal_preallocate=on)
    entry-ring: write-ahead log segments are preallocated (storage.wal_preallocate=auto: ext2/3/4)
    entry-ring: write-ahead log segments are not preallocated (storage.wal_preallocate=off)
    entry-ring: write-ahead log segments are not preallocated (storage.wal_preallocate=auto: XFS is not measured yet)

`status` shows the same on its `WAL:` row, for example `WAL:          preallocated
(auto: ext2/3/4), spare ready`, and `HEALTH_CHECK` carries it as the `wal` field.
Three node-wide series, `hoarddb_node_log_bytes`, `hoarddb_node_log_segments`
and `hoarddb_node_log_reclaimable_bytes`, report the log on disk when metrics are
on: its bytes (the spare included), the segment files it holds, and an upper bound
of the bytes a log cut could free. None
carries a bucket or database label.

**Where to put the log.** A separate device can be mounted at
`<data_dir>/wal`; hoardDB has no setting to move the log elsewhere. A mount there
is outside the disk ratio that the capacity probe and the `status` disk row
measure. A container whose data directory is in the image's writable layer is on
overlayfs, so `auto` resolves to `off`; mount a volume to get the gain.

**A rotation can wait.** When the log fills a segment faster than a fill of the
next one, the rotation waits for the fill and every write and every
replication read waits with it, for the rest of the fill.

#### New table files and your filesystem

As writes arrive, the store writes them out to new table files in the
background, and merges older files into new ones. Each new file must be on
disk before the store's file list (its manifest) names it, or a power cut can
leave the store unable to open.

By default (`storage.badger_table_sync: msync`) the server syncs each new file
on its own before the manifest names it. That is durable on any filesystem. On
ext4 each of those syncs waits for a filesystem journal commit, and writes
queue behind it, so the slowest writes are slower than they need to be while
a file is being synced.

`stepwise` is an opt-in alternative that can lower write tail latency on
ext4. The server writes each new file to disk in 4 MiB pieces, waits until all
of it is there, and leaves the file's size and location on disk to the one
sync that records it in the manifest. That is safe only where the filesystem
commits those changes in the order they were made:

- **Tested and safe:** ext4 with its journal (how `mkfs.ext4` makes it).
- **Expected to be safe, not yet tested:** XFS.
- **Not safe:** btrfs, ZFS, and ext4 without a journal. A power cut can leave
  the manifest naming a file whose contents never reached the disk, and the
  store then refuses to open. Nothing warns you before the power cut.
- **Unknown:** ext4 with the `fast_commit` feature. Use `msync` there.

The server cannot tell these apart, which is why `stepwise` is never the
default. To see your filesystem and its options, run
`findmnt -no FSTYPE,OPTIONS -T <data dir>`, and `tune2fs -l <device>` for an
ext4 device's features (look for `has_journal` and `fast_commit`).

To turn it on, set it in the configuration file:

```yaml
storage:
  badger_table_sync: stepwise
```

or in the environment, which wins over the file:

```bash
HOARDDB_BADGER_TABLE_SYNC=stepwise hoarddb-server
```

The setting is read at start, so restart the server for a change to apply.
It affects only table files written after the restart; files already on disk
are not rewritten. Switching back to `msync` is the same: change the setting
and restart.

Where the kernel or a container's security profile refuses the call
`stepwise` uses (`sync_file_range`), the server syncs each new file the
`msync` way on its own, with nothing to set. If a table write fails with an
error that names `storage.badger_table_sync`, set it to `msync` (or remove it)
and restart.

#### Disk write volume depends on the kernel and filesystem

The store's write-ahead log is a memory-mapped file, and the sync behind each
acknowledged write asks the kernel to write the log's changed pages to disk.
Some kernels write back a whole readahead-sized unit of the file even when a few
KB changed, so a sync can cost far more than the write. hoardDB tells the kernel
its log files are not read in sequence, which keeps those units at one page.
Nothing needs to be configured.

To see what a node writes, compare `write_bytes` in `/proc/<server pid>/io`
with the data you sent; if it is hundreds of times the data, report it with
the output of `uname -r` and `cat /sys/block/<device>/queue/read_ahead_kb`.

The hint is lifted while the server reads the log through at start (after a
crash, the log holds writes not yet in the store's tables), so that replay
keeps the kernel's readahead.

### Go memory limit

With no `GOMEMLIMIT` in its environment, the server gives the Go runtime a soft
memory limit of 75% of the node's memory limit (the same limit the memtable is
chosen from) and says so in its first log line, `hoardDB server starting`, as
`go_memory_limit`. Under a write burst the garbage collector then works harder
instead of letting the heap grow to several times what it holds. Set
`GOMEMLIMIT` (for example `GOMEMLIMIT=3GiB`) to choose another value; yours is
always used.

### Networking

| Variable | Default | Description |
|----------|---------|-------------|
| `HOARDDB_MAX_CONNS` | `1000` | Max concurrent client connections |
| `HOARDDB_TCP_PIPELINE_FRAMES` | `16` | Requests a client may have in flight on one connection, 1 to 64 (YAML `tcp.pipeline_frames`). A value outside the range is clamped to the nearest end when the configuration loads |
| `HOARDDB_TCP_MAX_CONNS_PER_IP` | `64` | Concurrent connections from one address, counted from the moment a connection is accepted, before TLS; `0` turns the cap off (YAML `tcp.max_conns_per_ip`) |

### Queries

| Variable | Default | Range | What it bounds |
|----------|---------|-------|----------------|
| `HOARDDB_QUERY_CONCURRENCY` (`query.concurrency`) | twice the CPU count | 4 to 256 | No effect on a ring node's `list`, `count` and store reads: they take no query slot and are never queued behind this limit. The key is still parsed and clamped, with a warning when a value is outside the range |
| `HOARDDB_QUERY_MAX_RESULT_BYTES` (`query.max_result_bytes`) | `16777216` (16 MiB) | 1 MiB to 24 MiB; a smaller value is raised to 1 MiB, with a warning | On a ring node this caps the bytes of answers one batch reply keeps whole, at most 16 MiB; answers past the budget are not kept whole, while error answers are always kept. It does not change a `list` page, which has its own 16 MiB ceiling, or a `count` |
| `HOARDDB_QUERY_DUMP_SNAPSHOTS_MAX` (`query.dump_snapshots_max`) | `4` | 1 to 64; out of range is clamped with a warning | The most dump snapshots this node holds at once. Each open dump holds one store read transaction: while it runs, overwritten and deleted values stay on disk and committed batches are kept in memory until the node restarts |
| `HOARDDB_QUERY_DUMP_SNAPSHOT_MAX_AGE_SECONDS` (`query.dump_snapshot_max_age_seconds`) | `1800` | 60 to 86400; out of range is clamped with a warning | The longest a dump snapshot lives. The longer it lives, the longer overwritten and deleted values stay on disk, the more retained versions a read of a rewritten key walks, and the more committed batches stay in memory until the node restarts |
| `HOARDDB_QUERY_DUMP_SNAPSHOT_IDLE_SECONDS` (`query.dump_snapshot_idle_seconds`) | `60` | 10 to 3600; out of range is clamped with a warning | How long a dump snapshot with no read and no keepalive lives. It ends sooner when the dump stops, so the disk, heap and read cost of a pin is paid only while it is held |
| `HOARDDB_QUERY_DUMP_SNAPSHOT_MAX_WRITES` (`query.dump_snapshot_max_writes`) | `2000000` | 10000 to 100000000; out of range is clamped with a warning | The most write batches this node commits while one dump snapshot is held; past it the pin ends and the dump is refused, naming this setting. It bounds the memory the retained batches of one pin keep until the node restarts |

A batch reply over the result ceiling is answered with answers past the budget left out, and the connection stays up. A query whose client disconnects stops.

### Logging

| Variable | Default | Description |
|----------|---------|-------------|
| `HOARDDB_LOG_LEVEL` | `info` | `debug`, `info`, `warn`, `error` |
| `HOARDDB_LOG_FORMAT` | `json` | `json` or `text` |
| `HOARDDB_LOG_OUTPUT` | `stdout` | `stdout`, `stderr`, or file path |

### Metrics

| Variable | Default | Description |
|----------|---------|-------------|
| `HOARDDB_METRICS_ENABLED` | `true` | Enable Prometheus `/metrics` endpoint |
| `HOARDDB_METRICS_LISTEN` | `127.0.0.1:9433` | Metrics HTTP listen address. Loopback by default |

Metrics are on by default and listen on loopback only, so a scraper on the same
machine needs nothing more. Set `HOARDDB_METRICS_ENABLED=false` to turn the
endpoint off; with it off, the node's capacity warnings still go to its log and
to `status` in the shell. With it on, a start with an empty
`HOARDDB_METRICS_LISTEN` is refused, naming that variable, and a port already in
use logs an error naming the address and the variable to change: the node serves,
without the endpoint. The endpoint, its probes and the ring series are on
[Monitoring](monitoring.md).

### Audit

| Variable | Default | Description |
|----------|---------|-------------|
| `HOARDDB_AUDIT_ENABLED` | `false` | Enable audit logging |
| `HOARDDB_AUDIT_OUTPUT` | `/var/log/hoarddb/audit.jsonl` | Audit log file path |

### Encryption variables

| Variable | Default | Description |
|----------|---------|-------------|
| `HOARDDB_ENCRYPTION_KEYSTORE` | `off` | Where the key-encryption key comes from: `off`, `keyfile`, `command` or `systemd-creds`. See [Encryption at rest](#encryption-at-rest) |
| `HOARDDB_ENCRYPTION_KEY_FILE` | (none) | Path to the key file, `keystore=keyfile` only. Must be `0600` and outside the data directory |
| `HOARDDB_ENCRYPTION_MODE` | `off` | `off`, `on` or `require`. `on` and `require` need a keystore and seal the node's ring store and log; `require` also checks the structure of the node's own store before it opens. Every node of a cluster must use the same setting: the cluster does not check it. See [Encryption at rest](#encryption-at-rest) |

`key_command` (the `command` keystore's argument list) is set in the [YAML file](#yaml-config-file) only
(`--config`); it has no environment variable.

### Debug

| Variable | Default | Description |
|----------|---------|-------------|
| `HOARDDB_PPROF_ENABLED` | `false` | Enable pprof endpoint on `:6060` |
| `HOARDDB_PPROF_BLOCK_RATE_NS` | `1000000` | Only with pprof enabled: sample one blocking event per this many nanoseconds spent blocked, so `/debug/pprof/block` has data. `0` turns it off. A whole number; any other value stops the server at start. YAML key: `debug.pprof_block_rate_ns` |
| `HOARDDB_PPROF_MUTEX_FRACTION` | `100` | Only with pprof enabled: report 1 in this many contended mutex events, so `/debug/pprof/mutex` has data. `0` turns it off. A whole number; any other value stops the server at start. YAML key: `debug.pprof_mutex_fraction` |

## YAML Config File

For non-containerized deployments, name a YAML file with `--config`:

```bash
hoarddb-server --config /etc/hoarddb/config.yaml
```

`HOARDDB_CONFIG=/etc/hoarddb/config.yaml` does the same; when both are given, the flag wins. The server reads **only** the file you name: there is no search path, and no file at all is the normal zero-config start. The server logs the file it read.

Settings are layered, lowest to highest:

1. the built-in defaults;
2. the YAML file;
3. `HOARDDB_*` environment variables, which override the file one key at a time.

So a file can hold the settings a host shares, and one environment variable can still change a single value for a single start.

The server refuses to start, with a message that names the problem, when:

- the file named by `--config` or `HOARDDB_CONFIG` does not exist or cannot be read;
- the file is not valid YAML;
- the file holds a key the server does not define. The message names the key, its line and the section, and suggests the nearest valid key when there is one. A key that is ignored without a word is how a typo turns into a setting you believe is applied; here `data_dr:` stops the start instead of leaving the data in `./data`.

`key_command` (the `command` keystore's argument list, see [Encryption at rest](#encryption-at-rest)) can only be set in this file.

A complete example. Every key below is a key the server defines, and a test parses this block with unknown keys refused, so it cannot drift from the server:

```yaml
# /etc/hoarddb/config.yaml

server:
  listen: "node1:4433"         # this node's address in the ring, written exactly as the seeds below list it (each node sets its own); other nodes reach this one on it. HOARDDB_LISTEN defaults to loopback, this machine only. 0.0.0.0 here needs node_id and id@address seeds, as below
  node_id: "node1"
  max_conns: 1000

tcp:
  listen: "0.0.0.0:7433"       # driver and CLI address (TCP+TLS); the default is 127.0.0.1:7433, this machine only
  # advertise: "node1:7433"    # what drivers are told to dial in a cluster; same host as server.listen, any port

storage:
  data_dir: "/var/lib/hoarddb"
  # blob_dir: "/mnt/blobs"           # blob payloads; default <data_dir>/blobs
  # max_blob_bytes: 16777216         # ignored by a ring node (see "Limits"); one write carries at most 16711680 bytes
  # max_document_bytes: 25165824     # ignored by a ring node; the same 16711680-byte ceiling per write applies
  # memtable_mb: 256                 # see "How big is my memtable, and why"
  # memory_cap_mb: 512               # most the memory databases hold together; unset is a quarter of this node's memory
  # unsafe_ack_before_sync: true     # no effect on a ring node; see "Storage durability"
  # badger_table_sync: stepwise      # opt-in, tested on ext4 with a journal only (XFS untested); see "New table files and your filesystem"
  # wal_preallocate: auto            # auto (default; on for ext2/3/4 only), on, or off; see "Write-ahead log segments"

hash_ring:
  # As written, every node lists all three. The
  # first node (node1) lists only itself or nobody, and node2 and node3 list the nodes that
  # already exist; see "Cluster mode".
  seed_nodes:
    - "node1@node1:4433"
    - "node2@node2:4433"
    - "node3@node3:4433"
  # A node is admitted with 'join <node>@<host:port> --key-id <key id>' on a member.

cluster:
  # Optional, recommended on a node that is about to join: the identity a
  # member prints at start-up. The node then refuses any other cluster.
  # identity: "SHA256:<64 hex>"

tls:
  mode: auto                   # the only mode; any other value stops the server

auth:
  password_min_length: 12
  require_root_password: true  # a first start needs HOARDDB_ROOT_PASSWORD; recommended in production

logging:
  level: info                  # debug, info, warn, error
  format: json                 # json or text
  output: stdout               # stdout, stderr, or a file path

metrics:
  enabled: true
  listen: "127.0.0.1:9433"     # the default; use a monitoring-network address to scrape from another host

audit:
  enabled: true
  output: "/var/log/hoarddb/audit.jsonl"

encryption:
  keystore: keyfile            # off, keyfile, command or systemd-creds
  key_file: /etc/hoarddb/kek   # keystore=keyfile only; 0600, outside data_dir
  mode: require                # off, on or require
  # key_command: ["/usr/local/bin/print-kek"]   # keystore=command only; YAML only
```

## TLS

### What a node serves

Every node generates an Ed25519 keypair and a self-signed certificate on first start and serves it:

```
{data_dir}/keys/server.key
{data_dir}/keys/server.crt
```

The CLI trusts no server by default: give it the fingerprint the server prints at start (or `hoarddb fingerprint <data_dir>/keys/server.crt` prints offline) with `-fingerprint`, or pass `-insecure` for a node you started yourself on this machine ([Trusting a server from the CLI](security.md#trusting-a-server-from-the-cli)).
The transport is TCP with TLS 1.3 (no downgrade), ChaCha20-Poly1305 (preferred) or
AES-256-GCM, an X25519 key exchange and Ed25519 keys.

### Custom certificates

A node cannot be given another certificate: there is no certificate authority to
configure and no way to substitute one. The server refuses to start when
`HOARDDB_TLS_MODE` is anything but `auto`, or when `HOARDDB_TLS_CERT`,
`HOARDDB_TLS_KEY` or `HOARDDB_TLS_CA` is set, and the same applies to the `tls:`
keys of the YAML file. The error names the setting and says to remove it, or to set
`HOARDDB_TLS_MODE=auto`.

To learn what a node presents, read the `key_id` field of its `entry-ring node open`
start-up line, and give that to `join` as `--key-id` to add the node to a cluster
(see [Cluster mode](#cluster-mode)).

## Copies per database

Copies are a property of the database, not of the node or of a process setting.
Say how many when you create it:

```
create database app { replication_factor: 3 }
```

A database that names none has one copy. The create is refused, with what to do
instead, when the cluster cannot hold the factor ([Limitations](limitations.md#cluster)).
`HOARDDB_REPLICATION_FACTOR` above 1 is refused at start: unset it.
[Replication](replication.md) covers copying between nodes.

## Logging

### Levels

| Level | When | Example |
|-------|------|---------|
| `debug` | Development only | "Parsed command: insert into User" |
| `info` | Normal operations | "entry-ring node open" |
| `warn` | Degraded but functioning | "a request was refused on a held pair" |
| `error` | Requires attention | "the seeding engine failed a command" |

### Format

- `json` — Machine-readable, structured fields (production)
- `text` — Human-readable terminal output (development)

### Correlation IDs

Every request gets a UUID v7 correlation ID, propagated through all internal calls and included in every log line. Enables tracing a single request across nodes:

```
Client → node1 (correlation_id: 0192a3...) → node2 (replication)
```

## Metrics

Prometheus serves `/metrics` on the metrics listen address: `http://127.0.0.1:9433/metrics` by default, because metrics are on and listen on loopback. `HOARDDB_METRICS_ENABLED=false` turns the endpoint off. The same listener answers `/live`, `/health` and `/ready`. What the ring series mean, and one PromQL alert for each, is on [Monitoring](monitoring.md).

### Key Metrics

| Metric | Type | Description |
|--------|------|-------------|
| `hoarddb_requests_total` | counter | Total requests by method/status |
| `hoarddb_request_duration_seconds_bucket` | histogram | Request latency by method; `_sum` and `_count` are exported too, and `histogram_quantile` over `_bucket` gives a percentile |
| `hoarddb_ring_operations_total` | counter | Ring operations by `verb`, the operation class the node admitted (a batch counts each write, a get-many each key) |
| `hoarddb_ring_refusals_total` | counter | Ring operations this node refused, by the `code` the client was told: a lone request's error frame, one refused operation inside a batch or get-many reply, or `UNAVAILABLE` for a reply that could not be encoded |
| `hoarddb_ring_pairs_shipping` | gauge | Pairs this node has queued a write for and is shipping to their copies, counted as the owner of each pair; a pair it holds but has written nothing to is not one of them (`hoarddb_node_slots_ready` counts what it holds); one series per node, no label |
| `hoarddb_ring_pairs_catching_up` | gauge | Catch-ups this node is running, one per pair: a copy pulling a pair from a peer, or the new owner of a pair it is taking over. The copy-side view, where the two gauges around it are the owner-side one; one series per node, no label |
| `hoarddb_ring_pairs_behind` | gauge | Pairs being shipped one of whose copies has not acknowledged the pair's newest write, because it answered not applied or refused or its acknowledgement is older; one series per node, no label |
| `hoarddb_ring_pairs_waiting_for_down_member` | gauge | Pairs this node owns and refuses while it waits for a member that is down and may hold writes no running member has; they open when it is back, or without it after 10 minutes; one series per node, no label |
| `hoarddb_ring_worst_catch_up_seconds` | gauge | Age in seconds of the oldest catch-up this node is running, 0 when none runs; one series per node, no label |
| `hoarddb_ring_is_leader` | gauge | 1 when this node is the Raft leader, else 0; one series per node, no label |
| `hoarddb_ring_term` | gauge | This node's current Raft term; one series per node, no label |
| `hoarddb_ring_leader_changes_total` | counter | Times this node saw a different leader than before, since the process started; one series per node, no label |
| `hoarddb_ring_members` | gauge | Cluster members by `state` (`joining`, `active`, `down`, `leaving`, `dead`, `removed`, `other`); seven series per node |
| `hoarddb_ring_format` | gauge | The ring data format number this node's data directory holds; one series per node, no label |
| `hoarddb_ring_state_level` | gauge | The state level this build writes and reads; one series per node, no label |
| `hoarddb_cluster_version` | gauge | The cluster version this node has applied; one series per node, no label |
| `hoarddb_ring_wal_buffered_flushes_total` | counter | Log fsyncs made by this node's buffered-durability flusher; one series per node, no label |
| `hoarddb_ring_wal_buffered_flush_failures_total` | counter | Failed log fsyncs this node's buffered-durability window was told of; one series per node, no label |
| `hoarddb_ring_wal_buffered_capped_writes_total` | counter | Writes to buffered databases that waited for their own fsync because the oldest unsynced acknowledged write was older than one second; one series per node, no label |
| `hoarddb_ring_wal_buffered_barrier_fsyncs_total` | counter | Barriers (store sync marker, memtable flush, position answer, seed cut) that had to fsync the log; one series per node, no label |
| `hoarddb_ring_wal_buffered_unsynced_seconds` | gauge | Age in seconds of the oldest write acknowledged to a buffered database and not yet fsynced, 0 when none; one series per node, no label |
| `hoarddb_ring_store_many_ops_total` | counter | Push many and put many writes this node applied as owner, by `verb` (`push_many`, `put_many`); one series per node per verb |
| `hoarddb_ring_store_many_elements_total` | counter | Elements the writes counted by `hoarddb_ring_store_many_ops_total` carried, by `verb`; one series per node per verb |
| `hoarddb_query_in_flight` | gauge | Queries holding an execution slot (`HOARDDB_QUERY_CONCURRENCY`) |
| `hoarddb_query_admission_wait_seconds_bucket` | histogram | How long queries waited for a slot, by `pool`; `_sum` and `_count` are exported too |
| `hoarddb_query_result_too_large_total` | counter | Queries refused with `RESULT_TOO_LARGE`, by `method` |
| `hoarddb_query_cancelled_total` | counter | Queries stopped because their client disconnected |
| `hoarddb_request_faults_recovered_total` | counter | Request handler faults the server recovered from, by `port` (always `driver`): the request failed and its connection closed, and the server kept serving. Any increase is a server bug; the error-level log line with the same fault id has the detail to report |
| `hoarddb_node_capacity_ratio` | gauge | Each resource's reading over its live limit, by `resource` (`fds`, `mappings`, `memory`, `disk`, and `blob_disk` when the blob directory is on its own filesystem); absent while a resource cannot be measured |
| `hoarddb_node_capacity_threshold_ratio` | gauge | Where each resource turns red, by `resource` |
| `hoarddb_node_capacity_sample_errors_total` | counter | Samples in which a resource could not be read, by `resource` |
| `hoarddb_node_capacity_last_sample_timestamp_seconds` | gauge | When the last capacity sample completed |
| `hoarddb_node_buckets` | gauge | Buckets this node serves |
| `hoarddb_node_memtable_bytes` | gauge | The node store's memtable size for this run; one series per node |
| `hoarddb_node_encryption_sealed` | gauge | 1 when the node's store was found sealed at rest when it started, 0 otherwise; one series per node |
| `hoarddb_node_encryption_info` | gauge | Always 1; the labels are the configured `mode` and `keystore`; one series per node |
| `hoarddb_node_memory_mappings`, `hoarddb_node_memory_mappings_limit` | gauge | Memory mappings, and `vm.max_map_count` |
| `hoarddb_node_memory_anon_bytes`, `hoarddb_node_memory_limit_bytes` | gauge | Anonymous memory (resident plus swapped), and the memory limit it is measured against |
| `hoarddb_node_disk_used_bytes`, `hoarddb_node_disk_size_bytes` | gauge | The data directory's filesystem, used and total |
| `hoarddb_node_blob_disk_used_bytes`, `hoarddb_node_blob_disk_size_bytes` | gauge | The blob directory's filesystem, used and total; present only when it is not the data directory's |
| `hoarddb_node_data_bytes` | gauge | Bytes hoardDB itself holds, by `part` (`store_lsm`, `store_vlog`, `wal`) |
| `hoarddb_node_slots_ready` | gauge | Slots this node holds ready, each a copy it can serve; one series per node, no label |
| `hoarddb_node_slots_seeding` | gauge | Slots this node is copying from another node, queued or pulling; one series per node, no label |
| `hoarddb_node_slots_retired` | gauge | Slots this node gave up, retired or retiring, whose range is kept until the deletion gate passes; one series per node, no label |
| `hoarddb_node_seed_bytes_total` | counter | Bytes of seed chunks this node applied as a receiver since the process started; one series per node, no label |
| `hoarddb_node_seed_retries_total` | counter | Seed pulls this node moved to another source or restarted on a fresh cut since the process started; one series per node, no label |
| `hoarddb_node_log_bytes`, `hoarddb_node_log_segments` | gauge | Bytes the node's write-ahead log holds on disk (the spare included) and the segment files it holds; one series each per node, no label |
| `hoarddb_node_log_reclaimable_bytes` | gauge | Upper bound of the bytes a log cut could free on this node: the log below what its busy slots, its holds and the catch-ups it serves still need. A cut also waits for the other copies of this node's slots on other nodes, which the figure does not look at. A node also removes log by itself past its two retention settings ([Replication](replication.md#how-long-the-log-is-kept)). The node's start-up INFO line names what holds the rest; one series per node, no label |
| `hoarddb_document_cache_hits_total`, `hoarddb_document_cache_misses_total` | counter | Document reads the cache answered, and ones that read the store; present only when `HOARDDB_DOCUMENT_CACHE_MB` is set; one series per node, no label |
| `hoarddb_document_cache_fills_refused_total`, `hoarddb_document_cache_invalidations_total`, `hoarddb_document_cache_downgrades_total`, `hoarddb_document_cache_evictions_total` | counter | Fills the cache refused because a write landed during the read; documents it dropped because a write changed them; documents that stopped answering reads of every field because a store field changed; documents evicted to stay within the budget |
| `hoarddb_document_cache_bytes`, `hoarddb_document_cache_entries`, `hoarddb_document_cache_budget_bytes` | gauge | What the cache holds now (bytes charged, documents) and its budget |

Which resource is red decides what to do, and for disk, adding a node is not the
fix. None of these series carries a bucket label. The ring series, what each
counts and one alert for each are on [Monitoring](monitoring.md).

## Audit Logging

Append-only log of security-relevant operations. Written to a dedicated file, not stdout.

### What Gets Audited

- Authentication: login success/failure
- User management: create, alter, drop user; grant/revoke roles
- Schema changes: create database, create/alter/drop bucket
- Encryption at rest: on an encrypted node, one `key.unwrap` entry per start, naming the node
  master's key id. A start that fails to unwrap the key is refused, and the failure is still
  recorded in the audit log as a failed `key.unwrap` entry; the server's log has the error too.

### Audit Log Format

```json
{
  "time": "2026-09-11T12:00:00Z",
  "event": "auth.login",
  "user": "alice",
  "source_ip": "192.0.2.100",
  "result": "success",
  "correlation_id": "0192a3b4-c5d6-7890-abcd-ef1234567890"
}
```

Audit writes are async and non-blocking. If the queue fills (disk full), entries are dropped with a warning.

## Encryption at rest

Encryption at rest is **per node** and **off by default**, so a node with no configuration starts
exactly as before. Turn it on for a **new** node by choosing a keystore and a mode before its first
start:

```yaml
encryption:
  keystore: keyfile
  key_file: /etc/hoarddb/kek
  mode: on
```

A node with `on` or `require` seals its ring store (every database's documents, store fields and
declarations, in `<data_dir>/ring/badger`) and its ring log (`<data_dir>/ring/wal`) under keys of
its own, kept in `<data_dir>/ring/keys/` and wrapped by the node master, which the key-encryption
key from the keystore wraps in turn. The ring log is also *authenticated*, so a changed entry is
detected; the store is encrypted for confidentiality only (its storage engine encrypts without a
MAC), so a changed byte there is not. The step-by-step setup, the backups, the cluster rule and how
to check every node are on the [Security](security.md#encryption-at-rest) page.

### Encryption belongs to the node

- **Everything the node stores in its ring is sealed.** There is no per-database or per-bucket key
  or setting.
- **A node's encryption is fixed when its ring is created.** Starting a sealed ring with
  `mode: off`, or a plaintext one with `mode: on` or `require`, is refused, naming what the start
  found and the setting to use; nothing in `ring/` changes. Switching means moving the ring aside
  and starting the node again empty (a cluster member comes back with `replace-node`); see
  [Security](security.md#a-nodes-mode-is-fixed-when-its-ring-is-created).
- **`on` and `require` both seal.** `require` also checks the structure of the node's own ring store
  before the store opens (every table carries a key id, the key registry refuses an empty key) and
  refuses a store that fails it, naming the finding. `require` does not look at other nodes.
- **Every node of a cluster must use the same setting, and the cluster does not check it.** A node
  with encryption off keeps plaintext copies of the records it holds, including copies of records
  the other nodes seal. Each node makes its own keys; a node that joins seals what it copies if its
  own mode is on.
- **Creating the ring keys needs hard links.** A start on a filesystem that refuses them (some FUSE,
  SMB/CIFS and network mounts) is refused and says to put `data_dir` on a local filesystem that
  supports them (ext4, xfs, btrfs, zfs). There is no fallback.

### The node's credentials

An encrypted node seals its credential files under the node master, in the same authenticated
envelope as the cluster's state: the TLS private key (`keys/server.key`) and, on a data node, the
cluster's password key (`auth.cluster.pepper`). The certificate, `keys/server.crt`, stays
plaintext because it is public. With encryption off, `auth.cluster.pepper` is a plaintext file
readable by the owner only (`0600`).

- **A first start writes them sealed.** They are never written in the clear.
- **An existing node seals them on its next start.** A node that ran with encryption on before
  these files were sealed finds them in plaintext and replaces each with its sealed form under the
  same name, keeping the same keys and certificate. A start stopped part-way leaves
  each file either plaintext or sealed, never missing, and the next start finishes the job.
- **A file the node master does not open stops the start.** The error names the file and how to
  restore it; the node never generates a new key over a sealed file. A sealed file
  cannot be copied to another node.
- **A TLS key with no certificate beside it, or a certificate with no key, is refused**, not
  replaced: a new key would change the fingerprint every peer and client pinned. This holds with
  encryption off too. Restore the missing file from a backup, or move both files aside to generate
  a new identity. `keys/server.crt` is written owner-only (`0600`), like every
  file the server creates.
- **A credential file that is neither sealed nor a valid plaintext file stops the start**, naming
  the file; it is not sealed again as it is.
- **`auth.cluster.pepper` is the one credential file a node can get back from the cluster.** Moved
  aside or missing on a data node, it is asked for again from another member once the node is back
  in the cluster. Lost on every data node at once, it cannot be recreated, and the cluster's
  passwords can no longer be checked; restore it from a backup of the same node's data directory
  (a sealed copy opens only on the node that sealed it). See "The cluster's password key" in the
  page on adding a node for the shapes of cluster where that can happen and the backups that
  prevent it. A wrong key kept as `auth.cluster.pepper.wrong-<kid>` is not sealed in place when
  encryption is turned on; the start logs a warning naming each such plaintext copy.
- **Sealing is one-way.** A credential file sealed in place stays sealed.

### Encryption in a cluster

Each node seals only what it stores, under its own key, and only when it runs with encryption on.
Records travel between nodes decoded, over the nodes' pinned TLS connections; there is no cluster
key and no key on the wire. **The cluster does not check that its nodes use the same setting**: a
plaintext node joins a sealed cluster without a refusal, and stores its copies in plaintext. Set the
same `encryption.mode` on every node before its first start, give each node its own KEK, and check
every node after each join ([Security](security.md#check-every-node-of-a-cluster)).

What reaches every node's metadata (`ring/raft`) whatever the mode, and is not sealed there: the
names of databases, member ids and addresses, settings, and the cluster's users, roles and the masked records that check their passwords
(nothing in them can log in, and they are masked under the cluster's password key).

### The key-encryption key and the keystore

The node generates its own **node master key** on its first encrypted start and keeps it in the
data directory only in wrapped form (`keys/node-master.key.wrapped`), encrypted under a 32-byte
**key-encryption key (KEK)** that you provide and that is never in the data directory. The keystore
is where that KEK comes from:

- **`keyfile`** — a file holding exactly 32 raw bytes or 64 hex characters (one trailing newline
  is allowed). The server refuses a key file that is group- or world-readable, or that sits inside
  the data directory:

      (umask 077 && head -c 32 /dev/urandom > /etc/hoarddb/kek)

- **`command`** — a program whose standard output is the key, in the same two forms. It is run
  without a shell, with an empty environment and a 10-second timeout, and its output is never
  logged. Set it as a YAML list; anyone on the host can read a running program's arguments, so
  never put a secret in them:

      encryption:
        keystore: command
        key_command: ["/usr/local/bin/hoarddb-kek"]
        mode: require

- **`systemd-creds`** — the key is read from `$CREDENTIALS_DIRECTORY/hoarddb-dek`, which systemd
  provides to a unit that loads the credential. Encrypt it with the TPM; `--with-key=auto` falls
  back to a host key on a machine without one, which is weak against a stolen disk:

      head -c 32 /dev/urandom | systemd-creds encrypt --name=hoarddb-dek --with-key=tpm2 - /etc/credstore.encrypted/hoarddb-dek

  and in the unit:

      [Service]
      LoadCredential=hoarddb-dek:/etc/credstore.encrypted/hoarddb-dek
      LimitCORE=0

  Commands run with the server stopped (for example `hoarddb-server -reset-password`) do not see
  the unit's credentials. Run them through `systemd-run` with the same credential:

      systemd-run --wait --pipe -p LoadCredential=hoarddb-dek:/etc/credstore.encrypted/hoarddb-dek hoarddb-server -reset-password admin

Every start logs the encryption mode, and an encrypted node also logs its keystore and key ids.
The first encrypted start prints them once, in full, with the paths of the two wrapped key files.

### Checking a running node

Ask the node instead of reading its configuration. On `/metrics`,
`hoarddb_node_encryption_info` carries the configured `mode` and `keystore` as labels, and
`hoarddb_node_encryption_sealed` is `1` when the node's store files show it sealed. The start log
says `ring store and log encrypted at rest (node master kid <kid>)` or `ring store and log are not
encrypted (encryption.mode off)`.

"Sealed" is not read from `encryption.mode`. The node inspects its store's files once, right after
the store opens (every table carries a key id, the key registry refuses an empty key), so a store
that is not actually sealed is never reported as sealed. Key ids are fingerprints and are safe to
share; none of these views carries a key.

### Losing the key

**Losing the keystore is unrecoverable data loss.** Without the KEK, no bucket, user or log entry
on the node can be read again, and turning encryption off does not bring the data back as
plaintext. Back up the KEK separately from the data directory: a backup that holds both is a
backup anyone can read.

The node master can be exported and imported, with the server stopped, so that a copy of it
exists that does not depend on the KEK:

    hoarddb-server -export-key /safe/place/node-master.key
    hoarddb-server -import-key /safe/place/node-master.key

Both read the same configuration as the server (the keystore must be set up so the node can be
opened). The sealed credential files are sealed under the node master, so an imported node master
opens them as it opens the rest. `-export-key` writes the **raw 32-byte node master, unencrypted**, to a file that must be
outside the data directory, with mode `0600`; it never creates a master, and it fails if the data
directory has none. Treat that file as you treat the KEK, and encrypt it (with `gpg` or `age`)
before it leaves the host. `-import-key` wraps the file under the keystore you have configured
*now*, so it also moves a node onto a different KEK. It refuses a file that does not open the
data directory's existing sealed keys, and refuses to replace a node master that is already there
unless you add `-force`.

Without an export, keep a copy of `keys/node-master.key.wrapped` with your data directory backups
and the KEK in a separate place. That restores the node only while that KEK exists.

**Back up `ring/keys/` with the data directory.** `ring/keys/store.wrapped` and
`ring/keys/wal.wrapped` hold the keys of the node's ring store and log, wrapped under the node
master. They exist nowhere else, and the exported node master does not cover them: a sealed ring
whose `ring/keys/` is lost cannot be read, and the start says which files are missing.

**Nothing re-encrypts a node under a new node master**, and the node's ring keys
(the store key, the log's keys) cannot be rotated: a node that holds data cannot be
given new keys. Replacing the KEK by exporting and importing, as above, is the only
change of key you can make.

### When the wrapped node master is missing

If `keys/node-master.key.wrapped` is gone from a data directory that still holds sealed data, the
server **refuses to start**. It does not create a new node master, because a new one could not open
what is already there, and it writes nothing. The error names the missing file and the sealed
files it found. There are two ways out:

1. Restore `keys/node-master.key.wrapped` from a backup of this data directory (it opens with the
   KEK you have configured).
2. Import the exported node master while the server is stopped:

       hoarddb-server -import-key /safe/place/node-master.key

   Then start again.

If you meant to start a new, empty node, point `data_dir` at an empty directory instead. With no
sealed data in the directory, a missing node master is a first start and one is generated.

### What encryption at rest does not cover

- **Other nodes of the cluster**, and a node that runs with encryption off (above).
- **The cluster's metadata in `ring/raft`**: database names, member ids and addresses, settings and
  the cluster's users.
- **Server logs**, which may contain document ids, bucket names and store-field keys.
- **A `dump`**, which is plaintext whatever the mode, and the file `-export-key` writes.
- **`drop bucket` is not a cryptographic erase.** Every bucket on a node shares one key, and a
  dropped bucket's data stays in the encrypted store until it is compacted away.
- **Someone who can run code as the server's user** can ask the same keystore for the key. This
  protects a copied disk or data directory, not a running, compromised host.
- **It does not replace full-disk encryption**, which also covers swap, journals and freed blocks.
  Run with encrypted swap or none, and with core dumps off (`LimitCORE=0`): the server's memory
  holds the keys.

## File permissions and the umask

`hoarddb-server` makes everything it creates owner-only. At start-up it adds `077` to the
process's umask, so a file is `0600` and a directory `0700` whatever the umask the shell or the
service manager gave it. The server logs one line when it changes the umask, with the old and new
values.

- **It only tightens.** A process already running under `0277` keeps `0277`.
- **It does not change what exists.** Files and directories from a previous start keep their modes
  until you run `chmod -R go-rwx` on the data directory; Badger creates new table files under the
  new umask as it compacts.
- **It is process-wide.** The umask belongs to the whole process, so a program the server starts
  (the `command` keystore's program) runs under it too. There is no setting to turn it off.
- **What it breaks:** anything that read the data directory through group membership, such as a
  backup agent running as another user in the server's group, can no longer read it. Back up with
  `hoarddb dump`, or give the backup agent the server's user.

## Prompt Themes

The CLI prompt can be themed from a file. The default is the logo palette;
a theme in `~/.hoarddb/theme.yml` overrides it.

```yaml
version: 1
name: my-theme
styles:
  brand:    {fg: "#f1efe8", bg: null}      # "hoard" and the [ ] around the mark
  accent:   {fg: "#a99cf5", bg: null}      # the mark's h and "DB"
  tile:     {fg: "#f1efe8", bg: "#3c3489"} # the logo block, for a format that uses it
  database: {fg: "#6f63d6", bg: null}      # [dbname]
  error:    {fg: "#f07178", bg: null}      # the `CLI error:` prefix
prompt_format:   "{brand:[}{accent:h}{brand:]}{brand:oard}{accent:DB}{database: [%database]}> "
prompt_format_nodb: "{brand:[}{accent:h}{brand:]}{brand:oard}{accent:DB}> "
```

The default prompt is one line of foreground colour: the `[ ]` and `hoard` in
the off-white `brand`, the `h` and `DB` in the lightened indigo `accent`, so the
mark reads as part of the wordmark. No span paints a background, which keeps it
legible whatever the terminal background is — the logo indigo `#3c3489` is
1.78:1 as text on black and would be unusable, so no text span uses it. The
`tile` style still carries that logo block for a `prompt_format` that wants it,
written `{tile:[}{tile:h}{tile:]}`.

The directory is 0700, the file 0644, created only if the directory does not
exist. Precedence, lowest to highest: the built-in default, the file, the
`HOARDDB_THEME` environment variable (a path), and `--theme`.

**A partial file is a recolouring, not a replacement.** Everything it does not
name comes from the built-in theme: set only `styles.accent.fg` to change the
mark's colour and keep the rest of the prompt, styles and both format strings as
they are. This is the usual file — most people want one colour changed. Run
`theme` to see what resolved, including which file it came from.

`--theme plain` (or `HOARDDB_THEME=plain`) disables colour entirely; docs and
screenshots pin it so output does not depend on whose home directory ran it.

The format grammar: `%database` is the current database (empty when none is
selected), `{style:text}` spans colour their text, `%%`, `{{` and `}}` are the
escaped literals, and a span whose expansion is empty is omitted — which keeps
the `[ ]` around an absent database from appearing.

**Colour is on only when all of these hold**: stdout is a terminal, `NO_COLOR`
is unset, and `TERM` is set and not `dumb`. A piped session therefore carries no escape
bytes. A broken theme file — invalid YAML, a typo in a key, a colour that is
not `#rrggbb`, an unknown style name, an unclosed brace — prints one warning
naming the file and falls back to the default theme; it never stops the REPL.

The terminal's default background is queried once per session (OSC 11), and a
`tile` style swaps its two colours when the terminal answers `light` — so a
theme file that paints the logo block stays legible either way. The default
prompt paints no block, so the answer changes nothing for it.
`HOARDDB_BACKGROUND=dark|light` pins the answer for terminals that never reply.
Run `theme` in the REPL to see the resolved name, file, colour state and
background.

**The default palette is built for a dark terminal.** `brand` is 18.25:1 on
black but 1.15:1 on white, so on a light terminal the default prompt is hard to
read. That is a property of the palette: only `tile` is
ever adapted. If your terminal has a light background, either use `--theme
plain`, or write a `theme.yml` with dark foregrounds — `brand: "#1c1b18"` and
`accent: "#4a3fa8"` are 17.22:1 and 8.18:1 on white, both AAA. That pair is for
a light terminal only: no single foreground is legible on black *and* white,
which is why the terminal's background is queried rather than guessed.
