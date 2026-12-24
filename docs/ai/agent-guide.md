# hoardDB for an agent: the whole loop

One page an agent (or a script) can copy into its own project: start a server,
connect, create a bucket, write a document and read it back, and what the binaries
print when something is wrong. Every command and every quoted message below was
produced by running the built `hoarddb-server` and `hoarddb` programs; the
messages are copied, not paraphrased. The statement list as data is
`hoarddb help --json` ([Machine-readable help](../ai-help.md)).

## 1. Build

You need `git`, `make` and Go. See [Quickstart](../quickstart.md) for installing them.

```bash
git clone https://github.com/hoarddb/hoarddb-server
cd hoarddb-server
make build
```

Run `make build` in the repository root (the `cd hoarddb-server` above). That leaves
`./hoarddb-server` (the database) and `./hoarddb` (the client).

## 2. Start the server

```bash
HOARDDB_ROOT_PASSWORD='<your password, at least 12 characters>' ./hoarddb-server >server.log 2>&1 &
until grep -q 'listener listening' server.log; do sleep 1; done
```

The second line waits for the ready line (about a second). A client run straight
after the start can get `connection refused`.

The server needs no configuration file. It creates `./data`, makes a self-signed
certificate, creates the user `admin` and listens on `127.0.0.1:7433` (this machine
only). The log line that says it is ready:

```text
"msg":"TCP driver listener listening","address":"127.0.0.1:7433","fingerprint":"SHA256:..."
```

The same line carries the certificate `fingerprint`, which you need to connect from
another machine.

## 3. Connect and run statements

The client trusts no certificate unless you tell it to. For a server you started on
this machine, pass `-insecure`. For any other server, pass the fingerprint the
server logged: `-fingerprint SHA256:<hex>`.

The form for a script or an agent is `-c` (one statement; repeat for more), `-f`
(a file of one statement per line) and `--json` (one JSON object per statement).
With no statement flag the client runs the statements piped on its standard input.
The password comes from `HOARDDB_ROOT_PASSWORD`:

```bash
export HOARDDB_ROOT_PASSWORD='<the same password>'
printf '%s\n' \
  'create database app' \
  'use app' \
  'create bucket User { Name string, Age int, Purchases fifoStore }' \
  'db.User.insert({_id_: "ada", Name: "Ada", Age: 36})' \
  'db.User["ada"].get()' \
  'db.User["ada"].Purchases.push({Item: "coffee"})' \
  'db.User["ada"].Purchases.peek()' \
  | ./hoarddb -insecure -user admin
```

It prints, after a warning that certificate verification is off and a banner:

```text
OK  created database app (replication factor 1, this node's default)
Next: use app
Then: create bucket <name> { Name string, Purchases fifoStore }   (declare every field)
Switched to database 'app'
OK  created bucket app.User (3 fields)
Fields: Name string, Age int, Purchases fifoStore
OK  id=ada
{"Age": 36, "Name": "Ada", "_id_": "ada"}
OK  pushed: Purchases now holds 1 element
{"Item": "coffee"}
```

Running `create database` twice says the database already exists. Running the same
`create bucket` again succeeds again; a different declaration for an existing bucket
is refused with `BUCKET_EXISTS`. A bucket declares its fields up front, and a field can be a store
(`fifoStore` here): every document gets its own queue.

The statements you use most:

| Task | Statement |
|---|---|
| Write a document | `db.User.insert({_id_: "ada", Name: "Ada"})` |
| Change fields | `db.User.update({_id_: "ada", $set: {Age: 37}})` |
| Read one | `db.User["ada"].get()` |
| Read many | `db.User.list({limit: 10})` |
| Add to a document's queue | `db.User["ada"].Purchases.push({Item: "coffee"})` |
| Look at the next element | `db.User["ada"].Purchases.peek()` |

`help <word>` prints every form of one statement, for example `help update`.

A `-c`, `-f` or piped run stops at the first statement that fails and exits with
that statement's code (2 refused, 8 when the outcome is unknown or transient), so a
script sees the failure instead of the statements after it. Add `--continue-on-error`
to keep going; the exit code is the first failure's. Connection failures exit with 6
(cannot connect) or 7 (login refused).

## 4. The four things that bite

1. **A read covers one store of one document.** `get` shows a store field as a
   summary (`"Purchases": "fifoStore (1 element)"`), not its elements, and a
   `list` of the bucket does not look inside any store. Read a store with its own
   verb on one document: `db.User["ada"].Purchases.list({limit: 10})`.
2. **A request carrying several writes is not a transaction.** A batch carries up to
   255 writes, each applied or refused on its own, and a refused write does not
   stop the others. The shell has no batch statement; the Go client's `NewBatch`
   sends one. [Limitations](../limitations.md) has the retry rule.
3. **A `list` with a `filter` reads every document of the bucket.** No index speeds
   it up, so keep filtered lists to small buckets or look a document up by `_id_`.
   The filter goes inside the `filter:` key: `db.User.list({filter: {Name: "Ada"}, limit: 10})`.
4. **An `insert` with no `_id_` gets an id you must read back.** The answer is
   `OK  id=ef537b7f-250b-4850-ab05-3456565b4f59 (no _id_ was given, so one was made)`;
   keep that id, because nothing else finds the document again except a `list`.

## 5. What the binaries say when it goes wrong

Each message below names the fix. The text after `CLI error:` is the server's.

**No root password on a first start with no terminal** (the server logs this text as the
`error` field of a JSON line, `"msg":"failed to prepare server"`, and exits with status 1):

```text
no root password was supplied, and there is no terminal to ask for one, so this first start will not create the root user "admin". Set it and start again: HOARDDB_ROOT_PASSWORD='<your password, at least 12 characters>' hoarddb-server (or HOARDDB_ROOT_PASSWORD_FILE), or start hoarddb-server once from a terminal and type one. Nothing was written to ./data
```

**The server is not running:**

```text
Failed to connect to 127.0.0.1:7433: connecting to 127.0.0.1:7433: dial tcp 127.0.0.1:7433: connect: connection refused. Check that hoarddb-server is running there and, with -fingerprint, that it matches the one the server printed
```

**Neither `-insecure` nor `-fingerprint` given:**

```text
The CLI trusts no server by default. Pass -fingerprint SHA256:<hex> (the server prints it when it starts), or run 'hoarddb fingerprint <data_dir>/keys/server.crt' on the server's host, or -insecure for a node you started yourself on this machine
```

**Wrong password:**

```text
Failed to connect to 127.0.0.1:7433: 127.0.0.1:7433: the server refused the scram-argon2id login for "admin" (CREDENTIALS): invalid username or password. Check both; if the password was changed, connect with the new one; an administrator can set a new one with 'alter user <name> password'. Check the user name and password this command was given (-user and -password, or HOARDDB_ROOT_USER and HOARDDB_ROOT_PASSWORD)
```

**A statement before `use`:**

```text
CLI error: PARSE_ERROR: "db.User.list()" needs a database, and none is selected: run 'use <db>' first ('show databases' lists them, 'create database <name>' makes one) (the CLI does not run this; 'help' lists the statements it runs)
```

**An unknown database** (`use nodb`):

```text
CLI error: NOT_FOUND: database "nodb" not found. Run 'show databases' to list what exists, or 'create database nodb' to create it
```

**An unknown bucket** (`db.Nope.list()`):

```text
CLI error: NOT_FOUND: no bucket named "Nope" in database "app". Run 'show buckets in app' to list what exists, or 'create bucket Nope { <Field> string }' to create it
```

**An id that is already taken:**

```text
CLI error: DOCUMENT_EXISTS: document "ada" is already in app.User, and insert never replaces. Run 'db.User.upsert({_id_: "ada", …})' to replace it, or 'db.User["ada"].get()' to read what is there
```

**An id that does not exist** (`db.User["zed"].get()`):

```text
CLI error: NOT_FOUND: document "zed" is not in app.User. Run 'db.User.list({limit: 10})' to see what exists, or 'db.User.insert({_id_: "zed", <field>: <value>})' to create it
```

**A value of the wrong type** (`Name: 5` on a `string` field):

```text
CLI error: FIELD_TYPE: Field "Name" in bucket "User" (database "app") is declared string, but this document's Name is a 64-bit integer, so the document was not written. Send Name as string, for example {Name: "text"}; or declare a field that takes any value: 'alter bucket User in app { add <NewField> any }'
```

**A field the bucket does not declare:**

```text
CLI error: FIELD_TYPE: bucket app.User declares no field "Colour". Its scalar fields are: Name string, Age int. Check the spelling; the document id is the id argument, not a field
```

**An update of a document that is not there:**

```text
CLI error: NOT_FOUND: document "nobody" does not exist in bucket "User" of database "app", so it cannot be updated. Nothing was changed. Insert it with db.User.insert({_id_: "nobody", …}), or write it with db.User.upsert({_id_: "nobody", …})
```

**A `pop` on an empty queue** (after the `push` above has been popped once):

```text
CLI error: NOT_FOUND: Purchases of "ada" in app.User is empty, so there is nothing to pop. Run 'db.User["ada"].Purchases.count()' to look without removing, or 'db.User["ada"].Purchases.push({…})' to add
```

**A filter written without the `filter:` key** (`db.User.list({Name: "Ada"})`):

```text
CLI error: PARSE_ERROR: list takes filter, fields, limit, cursor, expand, where, local, and "Name" is not one. Run 'db.User.list({filter: …, fields: …, limit: …, cursor: …, expand: …, where: …, local: …})'
```

## Where next

- [Quickstart](../quickstart.md): the same path with the interactive prompt
- [Getting started](../getting-started.md): updates, conditional writes, every store type
- [Scripting](../scripting.md): `-c`, `-f`, `--json` and the exit codes
- [Durability](../durability.md): buffered and memory databases and what a crash can lose
- [Machine-readable help](../ai-help.md): every statement as JSON
- [Use hoardDB from an editor](../mcp.md): the read-only tools for Claude Code and Cursor
- [Limitations](../limitations.md): what hoardDB does not do, before you design around it
