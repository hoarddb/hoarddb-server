# Monitoring

Every node serves Prometheus metrics and three HTTP probes on `127.0.0.1:9433`.
Metrics are on by default and have no login. This page turns the endpoint on and
off, names the ring series, and gives one alert for each.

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

No ring series names a bucket, database, entity, slot, peer or node. Each is one
series per node, so the labels stay small however many buckets you create.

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

## Ring traffic and hoarddb_requests_total

`hoarddb_requests_total` stays, and it does not count ring operations. It counts
the request frames that are not ring operations: the node-to-node door and the
opcodes the ring handler passes on to the node. A client's ring request is
answered by the ring handler itself, so it moves no `hoarddb_requests_total`
series and no `hoarddb_request_duration_seconds` series.

Ring traffic is counted per operation in
`hoarddb_ring_operations_total{verb}`. That is the counter to graph for load and
the one to watch for a node that stopped admitting work.
