# Monitoring

Every node serves Prometheus metrics and three HTTP probes on `127.0.0.1:9433`.
Metrics are on by default and have no login. This page turns the endpoint on and
off, names the ring series, gives alerts for the ones worth paging on, and says
what the endpoint does not measure.

## Turn it on and off

A server started with no arguments and no configuration serves
`http://127.0.0.1:9433/metrics`:

```bash
curl -s http://127.0.0.1:9433/metrics | head
```

Turn the endpoint off with `HOARDDB_METRICS_ENABLED=false`, or
`metrics.enabled: false` in the YAML file. With it off, nothing listens on the
metrics address: no `/metrics` and no probes. The node's capacity warnings still
go to its log and to the shell statement `status`.

The address is `HOARDDB_METRICS_LISTEN` (`metrics.listen`), `127.0.0.1:9433` by
default. To scrape a node from another host, set the address of your monitoring
network:

```yaml
metrics:
  enabled: true
  listen: "192.0.2.5:9433"
```

`/metrics` has no authentication and no TLS. On a host that faces the internet,
bind the interface your monitoring uses, never `0.0.0.0`: anyone who reaches the
port reads every series the node exports. A scraper on the same machine needs
nothing more than the default.

Two settings mistakes are reported at start:

- An empty `HOARDDB_METRICS_LISTEN` with metrics on is refused, naming
  `HOARDDB_METRICS_LISTEN` and `HOARDDB_METRICS_ENABLED=false`.
- A port another process already holds logs an error that names the address and
  both variables. The node serves; it just has no metrics endpoint.

A minimal scrape job:

```yaml
scrape_configs:
  - job_name: hoarddb
    static_configs:
      - targets: ["127.0.0.1:9433"]
```

### In a container

The official image sets `HOARDDB_METRICS_LISTEN=0.0.0.0:9433`, so the endpoint
listens on every interface inside the container's own network namespace. The
image does not declare the port, so nothing outside the container reaches it
until you publish it. Publishing it publishes an endpoint without a login:

```bash
# this machine's loopback only
docker run -e HOARDDB_ROOT_PASSWORD='<your password>' -p 127.0.0.1:7433:7433 -p 127.0.0.1:9433:9433 hoarddb
# no endpoint at all
docker run -e HOARDDB_ROOT_PASSWORD='<your password>' -e HOARDDB_METRICS_ENABLED=false -p 127.0.0.1:7433:7433 hoarddb
```

`-p 9433:9433` instead publishes it on every interface of the host.

## The probes

The metrics listener also answers three probes. The probes and the series share
one listener, so they are on or off together.

| Path | Answer |
|------|--------|
| `/live` | 200 with the body `alive` when the process answers. It checks nothing else |
| `/health` | 200 or 503 with a JSON object: `healthy`, `node_id`, `uptime` and, when unhealthy, `reasons` |
| `/ready` | 200 with the body `ready` when the node can serve, 503 with the reason when it cannot |

`/health` and `/ready` give the same verdict. Use `/live` to decide whether to
restart a process and `/ready` to decide whether to send it traffic, the way a
load balancer does.

## The ring series

| Series | Type | Labels | What it counts |
|--------|------|--------|----------------|
| `hoarddb_ring_operations_total` | counter | `verb` | Ring operations this node admitted |
| `hoarddb_ring_refusals_total` | counter | `code` | Refusals this node answered |
| `hoarddb_ring_pairs_shipping` | gauge | none | Pairs this node has queued a write for and ships to their copies |
| `hoarddb_ring_pairs_catching_up` | gauge | none | Catch-ups this node is running, one per pair |
| `hoarddb_ring_pairs_behind` | gauge | none | Shipping pairs one of whose copies has not acknowledged the newest write |
| `hoarddb_ring_pairs_waiting_for_down_member` | gauge | none | Pairs this node owns and refuses while it waits for a member that is down |
| `hoarddb_ring_worst_catch_up_seconds` | gauge | none | Age in seconds of the oldest catch-up this node is running, 0 when none runs |
| `hoarddb_ring_is_leader` | gauge | none | 1 when this node is the Raft leader, else 0 |
| `hoarddb_ring_term` | gauge | none | This node's current Raft term |
| `hoarddb_ring_leader_changes_total` | counter | none | Times this node saw a different leader than before, since the process started |
| `hoarddb_ring_members` | gauge | `state` | Cluster members by state: `joining`, `active`, `down`, `leaving`, `dead`, `removed`, and `other` for a state this build does not know |
| `hoarddb_ring_format` | gauge | none | The ring data format number this node's data directory holds |
| `hoarddb_ring_state_level` | gauge | none | The state level this build writes and reads |
| `hoarddb_cluster_version` | gauge | none | The cluster version this node has applied |
| `hoarddb_ring_dump_snapshots_open` | gauge | none | Dump snapshot pins this node holds now |
| `hoarddb_ring_dump_snapshot_oldest_seconds` | gauge | none | Age of the oldest dump snapshot pin, 0 when none |
| `hoarddb_ring_dump_snapshots_ended_total` | counter | `reason` | Dump snapshot pins this node has ended, by reason |
| `hoarddb_ring_wal_buffered_flushes_total` | counter | none | Log fsyncs made by this node's buffered-durability flusher |
| `hoarddb_ring_wal_buffered_flush_failures_total` | counter | none | Failed log fsyncs this node's buffered-durability window was told of |
| `hoarddb_ring_wal_buffered_capped_writes_total` | counter | none | Writes to buffered databases that waited for their own fsync because the oldest unsynced acknowledged write was older than one second |
| `hoarddb_ring_wal_buffered_barrier_fsyncs_total` | counter | none | Barriers (store sync marker, memtable flush, position answer, seed cut) that had to fsync the log |
| `hoarddb_ring_wal_buffered_unsynced_seconds` | gauge | none | Age in seconds of the oldest write acknowledged to a buffered database and not yet fsynced, 0 when none |
| `hoarddb_ring_store_many_ops_total` | counter | `verb` | Push many and put many writes this node applied as owner |
| `hoarddb_ring_store_many_elements_total` | counter | `verb` | Elements the writes counted by `hoarddb_ring_store_many_ops_total` carried |

No ring series names a bucket, database, entity, slot, peer or node. The labels
are the operation's `verb`, a refusal `code`, a member `state`, or none, so they
stay small however many buckets you create.

### hoarddb_ring_operations_total

One operation, counted once: a lone keyed request, each operation of a batch,
each key of a get-many. A batch of ten writes moves the counter by ten, not by
one. A refused operation is counted too, because it was admitted before it was
refused. An operation a frame's deadline skips before admission is not counted:
nothing was attempted.

The `verb` label is the operation's class, one of 18: the writes `insert`,
`update`, `upsert`, `delete`, `store_verb`, `claim`, `ack`, `release` and
`extend`, and the reads `get`, `get_fields`, `peek`, `store_list`,
`store_count`, `lease_get`, `store_get`, `nearest` and `aggregate`.

A node that admits nothing is a node that serves nothing. Alert when the rate is
zero while the node should be in use:

```promql
sum by (instance) (rate(hoarddb_ring_operations_total[5m])) == 0
```

Hold it for 10 minutes, then run `status` and `nodes` in the shell.

### hoarddb_ring_refusals_total

Counted where the refusal is built, by the code the client is told: a lone
request's error frame, one refused operation inside a batch or get-many reply
(the frame itself is not an error), and `UNAVAILABLE` for a reply that could not
be encoded.

The `code` label is the refusal code's name, the same word the CLI prints:
`NOT_FOUND`, `PERMISSION_DENIED`, `INVALID_ARGUMENT`, `UNAVAILABLE`,
`NOT_OWNER`, `NO_QUORUM`, `STALE_EPOCH`, `OWNER_DOWN`, `DECL_UNAVAILABLE` and
the rest of the cluster's codes.

A refusal code that keeps arriving is the signal. Alert when any code is refused
more than about once every ten seconds:

```promql
sum by (code) (rate(hoarddb_ring_refusals_total[5m])) > 0.1
```

Hold it for 5 minutes. The label names the code to look up: `NO_QUORUM` means the
node cannot see a majority, `NOT_OWNER` and `STALE_EPOCH` mean a request reached a
node that no longer owns the slot, `UNAVAILABLE` is a retry that keeps failing.

### hoarddb_ring_pairs_shipping

A pair is one slot of one database. This gauge counts the pairs this node has
queued a write for and is shipping to their copies, as their owner. It is not
the pairs a node holds: `hoarddb_node_slots_ready` counts those, and a pair it
holds but has written nothing to is not shipping.

The count rises as the node writes to more pairs and does not fall for as long as
the process runs. A fall is therefore a restart:

```promql
hoarddb_ring_pairs_shipping < hoarddb_ring_pairs_shipping offset 10m
```

It fires for ten minutes after a restart. Read the node's log for the start and
run `status` in the shell to see what the node is doing now.

### hoarddb_ring_pairs_catching_up

The catch-ups this node runs, one per pair: a copy pulling a pair from a peer, or
the new owner of a pair it is taking over. It is the copy-side view, where
shipping and behind are the owner-side one.

Catch-ups during a start or a join are expected. One that stays is not: the pair
is not reachable yet, and a request for it can be refused `UNAVAILABLE` until the
catch-up ends.

```promql
hoarddb_ring_pairs_catching_up > 0
```

Hold it for 30 minutes. In the shell, `status` says how many pairs are behind and
`nodes` says whether a member is down.

### hoarddb_ring_pairs_behind

The shipping pairs one of whose copies has not acknowledged the pair's newest
queued write: the copy answered not applied or refused, or its acknowledgement is
older. It is a subset of `hoarddb_ring_pairs_shipping` and the number to watch on
an owner: a pair in it holds recent writes with fewer copies than the database
asks for.

Alert when a tenth of the shipping pairs are behind:

```promql
hoarddb_ring_pairs_behind / clamp_min(hoarddb_ring_pairs_shipping, 1) > 0.1
```

Hold it for 5 minutes, then run `nodes` in the shell on the owner to see which member
is not acknowledging. A member that is down, or restarting and still catching up,
shows there.

### hoarddb_ring_pairs_waiting_for_down_member

The pairs this node owns and refuses because a member that is down may hold writes
no running member has. It happens when a member goes down before a node that was
away has caught up with it. Requests for these pairs are refused `UNAVAILABLE`, and
the refusal names the member. The pairs open when that member is back, or without it
after 10 minutes, when the writes only it held are lost.

It stays 0 when a member goes down while the others are caught up. Alert at once,
because starting the member within those 10 minutes keeps the writes:

```promql
hoarddb_ring_pairs_waiting_for_down_member > 0
```

Run `status` in the shell on the node that reports it: the `Catch-up:` line names the
member and the time left. Start that member again.

### Leader, members and versions

`hoarddb_ring_is_leader` is 1 on the one node that leads and 0 on the others, so
`sum(hoarddb_ring_is_leader)` over the cluster is 1 when a leader exists.
`hoarddb_ring_term` and `hoarddb_ring_leader_changes_total` rise when an election
happens; a leader that keeps changing points at a node or a network that keeps
dropping out. `hoarddb_ring_members{state}` counts the members this node has
committed, by state, with `other` for a state this build does not know.
`hoarddb_ring_format`, `hoarddb_ring_state_level` and `hoarddb_cluster_version` say
what a node runs and holds, so a rolling upgrade can be watched node by node. All
of them are node-wide: none carries a bucket, database, slot or peer label.

Alert when no node leads:

```promql
sum(hoarddb_ring_is_leader) < 1
```

Hold it for 1 minute; the cluster cannot take writes that need a leader meanwhile.
Alert when leadership keeps moving:

```promql
increase(hoarddb_ring_leader_changes_total[15m]) > 3
```

Alert when a member is down for long:

```promql
hoarddb_ring_members{state="down"} > 0
```

Hold it for 5 minutes, then run `nodes` in the shell to see which one.

`hoarddb_ring_term` is this node's Raft term. Alert when it climbs quickly,
which means the cluster keeps electing a new leader:

```promql
delta(hoarddb_ring_term[15m]) > 3
```

Alert when nodes disagree on the ring format, the state level or the cluster
version, for example while a rolling upgrade is half done or a node failed to
follow it:

```promql
max(hoarddb_ring_format) != min(hoarddb_ring_format)
```

```promql
max(hoarddb_ring_state_level) != min(hoarddb_ring_state_level)
```

```promql
max(hoarddb_cluster_version) != min(hoarddb_cluster_version)
```

Hold each for 5 minutes, then compare the `status` output of the nodes the
rule names.

### hoarddb_ring_worst_catch_up_seconds

The age of the oldest catch-up this node is running; it returns to 0 when the
catch-up ends. A catch-up that does not finish keeps it climbing. Alert on a
catch-up that has run for 30 minutes:

```promql
hoarddb_ring_worst_catch_up_seconds > 1800
```

### hoarddb_ring_dump_snapshots_open

The dump snapshots this node holds now. One open dump session pins its snapshot on every ranked data member that is not down; the pin ends at `dump_close`, its bounds, an epoch move, a pair release or a restart. A snapshot held longer than its maximum age is ended by the reaper, so a long-lived pin points to a raised maximum age or a node that is not reaping.

Alert when the oldest pin has stayed open past the default 30-minute maximum age while pins remain open:

```promql
hoarddb_ring_dump_snapshots_open > 0 and hoarddb_ring_dump_snapshot_oldest_seconds > 1800
```

Hold it for 5 minutes, then check the node's log for `dump snapshot ended` and its `query.dump_snapshot_max_age_seconds` setting.

### hoarddb_ring_dump_snapshot_oldest_seconds

The age in seconds of the oldest dump snapshot pin this node holds, 0 when none. It follows a snapshot through its life, so a value above the configured maximum age means the reaper is not ending the pin.

Alert when the oldest pin passes the default 30-minute maximum age:

```promql
hoarddb_ring_dump_snapshot_oldest_seconds > 1800
```

Hold it for 5 minutes, then check `query.dump_snapshot_max_age_seconds` on every node and the node's log for the reaper's lines.

### hoarddb_ring_dump_snapshots_ended_total

The dump snapshot pins this node has ended, labelled by `reason`: `closed`, `max_age`, `idle`, `epoch`, `released`, `writes` or `stopped`. A rising `closed` rate is normal dump activity; `max_age`, `idle`, `epoch`, `released` or `writes` means dumps are ending before they finish, and `writes` names the write budget `query.dump_snapshot_max_writes`.

Alert when pins keep ending for a reason other than a close:

```promql
sum by (reason) (rate(hoarddb_ring_dump_snapshots_ended_total{reason!="closed"}[5m])) > 0
```

Hold it for 10 minutes, then read the node's log for `dump snapshot ended` to see why the dumps are being cut short.
### Buffered durability series

The five buffered-durability series count this node's buffered-durability
window, node-wide and with no label. `hoarddb_ring_wal_buffered_flushes_total`
counts the log fsyncs the flusher made; `hoarddb_ring_wal_buffered_flush_failures_total`
counts failed log fsyncs the window was told of; `hoarddb_ring_wal_buffered_capped_writes_total`
counts writes to buffered databases that waited for their own fsync because the
oldest unsynced acknowledged write was older than one second;
`hoarddb_ring_wal_buffered_barrier_fsyncs_total` counts barriers (store sync
marker, memtable flush, position answer, seed cut) that had to fsync the log; and
`hoarddb_ring_wal_buffered_unsynced_seconds` is the age of the oldest write
acknowledged to a buffered database and not yet fsynced, 0 when none.

A failed flush means a buffered database may have lost acknowledged writes. The
node logs which buffered databases may have lost writes. It refuses every write to this node
until it restarts. Alert on any failure:

```promql
increase(hoarddb_ring_wal_buffered_flush_failures_total[5m]) > 0
```

### Store many series

`hoarddb_ring_store_many_ops_total` counts push many and put many writes this
node applied as owner, and `hoarddb_ring_store_many_elements_total` the elements
they carried. Both carry a `verb` label (`push_many` or `put_many`) and no bucket
or store label, so an operator can see that a loader uses the many verbs and how
many elements each call carried.

## Ring traffic and hoarddb_requests_total

`hoarddb_requests_total` stays, and it does not count ring operations. It counts
the request frames that are not ring operations: the node-to-node door and the
opcodes the ring handler passes on to the node. A client's ring request is
answered by the ring handler itself, so it moves no `hoarddb_requests_total`
series and no `hoarddb_request_duration_seconds_bucket` series.

Ring traffic is counted per operation in
`hoarddb_ring_operations_total{verb}`. That is the counter to graph for load and
the one to watch for a node that stopped admitting work.

## What is not measured

The ring metrics cover operations, refusals and replication pairs only. There is
no series for TLS handshakes, certificate expiry or logins, so no
alert can be built on any of them; a node's failure to authenticate a peer
appears only in its log. The endpoint also does not measure how long a ring
operation took: `hoarddb_request_duration_seconds_bucket` covers the frames that are not
ring operations.
