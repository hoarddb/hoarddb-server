# Use hoardDB from an editor (MCP)

`hoarddb-mcp` serves a hoardDB ring to an MCP host such as Claude Code or Cursor.
The host starts it, talks to it over stdin and stdout, and gives the model four
read-only tools. Your data stays where it is: every tool reads through the ring
driver, from the node that holds the bucket.

Build it from the checkout you built the server from. It is Apache-2.0 and
separate from the server: it never imports the server's code.

## Create a reader account

An editor does not need the root user. Create an account that can only read the
databases it needs, and give it the `reader` role on each, here `app`:

```bash
hoarddb -insecure -user admin -password
```

```text
[h]oardDB> create user mcp-reader roles [reader@app]
user "mcp-reader" created (revision 3)
```

`-insecure` skips the check that you reached the node you meant to, so use it only
for a node on this machine, as [Getting started](getting-started.md) does.

The password is asked for twice and is not echoed. A password shorter than the
server's minimum is refused before it is sent, and the refusal names the minimum.
`reader` covers catalog reads and the document and store reads: get, list,
count, peek, nearest, and a store's sum and count aggregates. It grants nothing outside `app`. Grant it on another database with
`alter user mcp-reader roles [reader@app, reader@logs]`. The account and the
roles are described in [User management](user-management.md#roles).

## Build it

From the root of the checkout:

```bash
cd clients/mcp
go build -o hoarddb-mcp ./cmd/hoarddb-mcp
sudo mv hoarddb-mcp /usr/local/bin/
```

`go build ./...` and `go test ./...` in that directory build and test the
module.

## Point the editor at it

Claude Code reads `mcp.json` from the project (`.mcp.json`) or from
`~/.claude.json`; Cursor reads `.cursor/mcp.json` in the project or
`~/.cursor/mcp.json`. Both use the same shape, so one entry works in both:

```json
{
  "mcpServers": {
    "hoarddb": {
      "command": "hoarddb-mcp",
      "args": ["--address", "localhost:7433", "--fingerprint", "SHA256:<the key the server printed>"],
      "env": {
        "HOARDDB_ROOT_USER": "mcp-reader",
        "HOARDDB_ROOT_PASSWORD": "<the password you set for mcp-reader>"
      }
    }
  }
}
```

`HOARDDB_ROOT_USER` takes the account name even when it is a `reader`, because
those are the two names `hoarddb` itself reads. The password comes from
`HOARDDB_ROOT_PASSWORD` and from no flag: a flag shows in `ps`, and the host
writes its arguments into the file above. **That file holds the password in
plain text**, so make it readable by you alone (`chmod 600 .mcp.json`) and keep
it out of version control.

`--fingerprint` is the key the node prints in its startup line, as
`SHA256:<hex>`. Repeat the flag once per cluster member: each member presents
its own certificate.

Then ask the editor for the tools. On the bucket `app.User`, a session logged in
as `mcp-reader` reads:

```text
describe {"target": "bucket:app/User"}
```

which answers the declaration and the entry count, with every field in the order
the bucket declared it, so a store field shows as `fifoStore`, `hashStore` or
`lifoStore`:

```json
{"target":"bucket:app/User","database":"app","bucket":"User","id":3718762277624853022,"state":"active","fields":[{"name":"_id_","type":"any"},{"name":"Name","type":"string"},{"name":"Age","type":"int"},{"name":"Purchases","type":"fifoStore"}],"entries":1}
```

The bucket's `id` differs on your machine.

## What the model can read

| Tool | Reads |
| --- | --- |
| `ping` | the node's own reply: its id, version, serving state, member and voter count, epoch |
| `describe` | `server` for the node and its databases; `db:app` for one database and its buckets; `bucket:app/User` for the fields and entry count, plus `sample: 10` for ten documents |
| `query` | `op: "list"` for one page of documents the node you reached holds (on a cluster, part of the bucket), or `op: "count"` for how many match across the cluster, from one bucket; `filter` holds equalities on declared scalar fields, and `fields` (list only) names the scalar fields to return |
| `store` | one document's own store: `peek` for the element a pop would take, `list` for a page, `count`, `get` for one keyed element, `nearest` for the elements closest to a vector |

All four are read-only, and there is no write, delete or admin tool. Write with
`hoarddb`, or with a driver. The node enforces the same rule underneath: an
account without `reader` on a database is refused there, and the model gets the
node's own `PERMISSION_DENIED` with what to ask for.

`query` compares scalar fields only. Read a store field with `store`. `fields`
projects a list: `{"bucket": "app/User", "op": "list", "fields": ["Name"]}` returns
`_id_` and `Name` for each document and nothing else, and the `next` call of a
page carries the same `fields`. Leave `fields` out for every scalar field. A name
the bucket does not declare, a store field, a name given twice and `fields` on a
`count` are each refused before anything is read, naming the field and the fix.
There is no sort: a list comes back in the server's own order, which is stable
and pageable but not meaningful, so sort a page in your program. `filter` values are converted to the field's declared
type, so `{"Age": 36}` matches the `Age int` field, and a field the bucket does
not declare is refused naming the field and `describe`.

`nearest` compares the elements of one store field of one document, up to
100,000 of them (`query.nearest_max_elements` on the server), and returns the
closest `k` with their scores.

## Large answers

One answer carries at most 100 rows and 32 KiB of encoded JSON, whichever binds
first. When a page is larger, the program asks the server for a smaller page and
returns every row of it whole, and the answer says `truncated: true`. While rows
follow, the answer also carries `next`, the exact call that reads them:

```text
truncated: true
next: {bucket: app/User, op: list, limit: <n>, cursor: <lowercase hex>}
```

Pass `next` back as the arguments and the read resumes where it stopped, on the
server's own cursor. A single document over 32 KiB is returned whole and the
answer says so; a document is never cut.

## Check it from a terminal

Before configuring an editor, prove the pin, the address and the account:

```bash
export HOARDDB_ROOT_PASSWORD='<the password you set for mcp-reader>'
export HOARDDB_ROOT_USER=mcp-reader
cd clients/mcp
go run ./examples/describe --address localhost:7433 --fingerprint SHA256:<the key the server printed>
```

It dials with the same flags and environment as the program, calls the shipped
`describe` tool, and prints the JSON the model would read:

```json
{"target":"server","node":"mcp5-live","version":"devel","uptime_ms":51533,"member_state":"active","members":1,"voters":1,"epoch":1,"leader":"mcp5-live","serving":"ok","default_rf":1,"databases":[]}
```

The node's name and uptime differ on your machine.

A startup failure names the fix and exits non-zero instead of serving half a
connection: the export for a missing password, `--fingerprint` or
`~/.hoarddb/known_servers` for a key it does not trust, and the two credential
names for a refused login.

## Flags and environment

| Flag | Default | What it does |
| --- | --- | --- |
| `--address` | `localhost:7433` | host:port of the node's client listener |
| `--user` | `admin` | account to log in as; `HOARDDB_ROOT_USER` applies when the flag is absent |
| `--fingerprint` | none | pinned `SHA256:<hex>` key; repeat it once per cluster member |
| `--known-servers` | `~/.hoarddb/known_servers` | the file of trusted server keys the driver reads. Run `hoarddb fingerprint <data_dir>/keys/server.crt` on the server's host and pass the value as `--fingerprint` |
| `--insecure` | off | skip certificate verification; needs `--insecure-reason` |
| `--insecure-reason` | none | why that node is trusted; logged to stderr |

Only two environment names are read: `HOARDDB_ROOT_USER` and
`HOARDDB_ROOT_PASSWORD`. A flag wins over the environment, so the account can be
set once in the host's `env` and overridden per project in `args`.

Every log line goes to stderr, because the host reads stdout as protocol. A
connection that ends mid-session is reopened by the driver on the next call, so
the process keeps one client for its whole life.
