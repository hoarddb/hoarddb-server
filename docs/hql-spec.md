# hoardDB Query Language (HQL)

HQL is what you type at the `hoarddb` prompt, or pipe into it. The grammar the
CLI parses is the list that runs on this build:

```text
[h]oardDB> help all
```

`help all` lists every statement, `help <word>` shows every form of one (`help create`,
`help push`), and `help types` lists the six stores and the verbs each runs.
[Getting started](getting-started.md) walks through the statements below with
their output. To run statements without a prompt, use `hoarddb -c`, `hoarddb -f` or
`--json` ([Scripting](scripting.md)).

## The statement families

Each family is shown with a runnable example. They run against a fresh server
in the order shown; `create user` asks for the password twice.

**Databases**

```text
[h]oardDB> create database app
[h]oardDB> create database cache { replication_factor: 1, storage: memory }
```

**Buckets.** A bucket declares fields; a field is a scalar or a store, and a store
belongs to each document. There are no indexes: an `index` clause in
`create bucket` or `alter bucket` is refused, and a filtered `list` reads every
document the node you are connected to holds ([Indexes](indexes.md) shows the lookup that does not).

```text
[h]oardDB> use app
[h]oardDB [app]> create bucket User { Name string, Age int, Photos lifoStore, Friends hashStore }
[h]oardDB [app]> alter bucket User { add Email string }
```

`drop bucket User` drops a bucket and its documents: the bucket's name typed as the
confirmation is checked by the server, and there is no `drop database` statement yet.

**Documents**

```text
[h]oardDB [app]> db.User.insert({_id_: "ada", Name: "Ada", Age: 36})
[h]oardDB [app]> db.User["ada"].get()
[h]oardDB [app]> db.User.list({filter: {Age: 36}, limit: 10})
[h]oardDB [app]> db.User.update({_id_: "ada", $set: {Age: 37}})
```

A bucket `list` answers only for the documents held in slots owned by the node you are
connected to; `count` asks every node and is exact, and a keyed read goes to the owner
([Limitations](limitations.md)). `upsert`, `delete` and `count` follow the same shape; `get` and `list` take `fields` to return only named scalar fields and `expand` to read referenced documents in the same call, and `update` and `delete` take `if` to guard on scalar values and `return` to get the document back. `filter` matches equality
on declared scalar fields: there is no sort and no range test, and a page that is
not the last prints the statement that fetches the next one.

**Store fields.** A document's own stack, queue, map, heap or blob is written and
read through the field.

```text
[h]oardDB [app]> db.User["ada"].Photos.push({File: "beach.jpg"})
[h]oardDB [app]> db.User["ada"].Photos.peek()
[h]oardDB [app]> db.User["ada"].Friends.put("grace", {Name: "Grace"})
```

From the prompt, `push` is for a FIFO or LIFO field and `put` for a hash or btree
field; a queue field also leases elements with `claim`, `ack`, `release` and
`extend`. A `heapStore` is pushed from the Go driver (`Bucket.PushHeap`), and
a `blobStore` answers `count`. `help types` says which verb runs on which store.

**Users**

```text
[h]oardDB> create user ada roles [reader@app]
```

**Looking around**

```text
[h]oardDB> show databases
[h]oardDB> show buckets in app
[h]oardDB> describe bucket User in app
```

**The cluster**

```text
[h]oardDB> nodes
[h]oardDB> status
[h]oardDB> status upgrade
[h]oardDB> finalize to 8
[h]oardDB> alter database app { replication_factor: 2 }
```

After every member runs the new build, `status upgrade` shows what each member can
run and `finalize to <n>` turns the version on ([Upgrade a cluster](cluster-upgrade.md)).
`join node-d@<address> --key-id <key id>` adds a node. `alter database` raises a
database's copies; they are made in the background, and `describe database app`
shows how many are ready. Raising needs at least 3 voters and one data node per
copy, and a cluster that holds a one-copy database takes no new node:
[Add a node](cluster-add-a-node.md) has the steps and [Replication](replication.md)
the rule.

`create database app { replication_factor: 1, durability: buffered }` makes a database
that acknowledges a write before it is flushed to disk, and keeps one copy. A write the
node loses in a power cut is lost with it, so keep the default, `durability: durable`,
for data you cannot load again. `alter database app { durability: durable }` confirms every
write answered so far and makes the database durable; one alter changes one option, so a
raise of the factor is its own statement. [Durability](durability.md) has the details.

**Loading and copying data.** `ingest`, `dump` and `restore` are commands of the
`hoarddb` program, not statements typed at the prompt:

```bash
hoarddb ingest users.bson --into app.users --insecure
hoarddb dump --out app.hoarddump
```

See [Ingest](ingest.md) and [Backup and restore](backup-restore.md).

## Legal notes

hoardDB is not wire-compatible with any other database and does not aim to be. HQL is
inspired by JSON syntax; it is a different language from every other query language.
No other database's tools connect to hoardDB.
