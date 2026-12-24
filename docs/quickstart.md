# Quickstart

From a clean machine to a stored document in about five minutes. The five minutes
start at step 3: installing Go and the build tools (steps 1 and 2) and downloading
the code depend on your network, so they are not counted. The commands run as
printed on 64-bit Linux (Debian or Ubuntu shown); [Installation](installation.md)
covers the other platforms and Docker.

## 1. Install the tools

You need `git`, `make`, `curl` and Go. On Debian or Ubuntu:

<!-- first-five: run deps -->
<!-- first-five: sub "sudo " => "" -->
```bash
sudo apt-get update && sudo apt-get install -y git make curl ca-certificates
```

Distribution packages of Go are often too old, so take Go from go.dev. This
installs the latest release into `/usr/local/go` (on 64-bit ARM, `linux-arm64` in
place of `linux-amd64`):

<!-- first-five: run go -->
<!-- first-five: sub "sudo " => "" -->
```bash
curl -fsSL "https://go.dev/dl/$(curl -fsSL 'https://go.dev/VERSION?m=text' | head -1).linux-amd64.tar.gz" | sudo tar -C /usr/local -xz
export PATH=$PATH:/usr/local/go/bin
```

Add the `export` line to your shell profile to keep it. The download page,
<https://go.dev/dl/>, has every release and platform.

## 2. Get the code

<!-- first-five: run clone -->
<!-- first-five: sub "git clone https://github.com/hoarddb/hoarddb-server" => "cp -a \"${FIRST_FIVE_TREE}\" hoarddb-server" -->
```bash
git clone https://github.com/hoarddb/hoarddb-server
cd hoarddb-server
```

## 3. Build

<!-- first-five: run build -->
```bash
make build
```

You get two programs in that directory: `hoarddb-server` is the database and
`hoarddb` is the client.

## 4. Start the server

Choose a root password of at least 12 characters and start the server with it:

<!-- first-five: run start -->
<!-- first-five: sub "'<your password, at least 12 characters>'" => "\"${FIRST_FIVE_PASSWORD}\"" -->
```bash
HOARDDB_ROOT_PASSWORD='<your password, at least 12 characters>' ./hoarddb-server
```

No configuration file is needed. The server creates `./data`, generates a
self-signed certificate and starts a cluster of one node, which keeps its users in
`./data/ring`, and listens on `127.0.0.1:7433`, so only this machine can connect.
Leave it running. (Started from a terminal with no `HOARDDB_ROOT_PASSWORD`, it asks
you to choose the password, twice. With no terminal, a script or a container, it
refuses to start without one.) Back up `./data` whole, including
`auth.cluster.pepper`: while the node is alone, that file is the only copy of the
key that checks passwords.

## 5. Connect

In a second terminal, in the same directory:

<!-- first-five: run connect -->
<!-- first-five: expect "Authenticated as admin" -->
```bash
./hoarddb -insecure -user admin -password
```

Type the root password at the `Password:` prompt. In a script, give it as
`-password=VALUE` or set `HOARDDB_ROOT_PASSWORD`. `-insecure` skips certificate
verification, which is right for a server you started yourself on this machine
and wrong for any other. The client warns that verification is off, prints
`Authenticated as admin` and gives you the `[h]oardDB>` prompt.

## 6. Create a database, a bucket and a document

Type these at the prompt, one statement per line:

<!-- first-five: run hql -->
<!-- first-five: expect "OK  id=ada" -->
<!-- first-five: expect "{\"Name\": \"Ada\", \"_id_\": \"ada\"}" -->
<!-- first-five: expect "OK  pushed: Purchases now holds 1 element" -->
<!-- first-five: expect "{\"Item\": \"coffee\"}" -->
```text
create database app
use app
create bucket User { Name string, Purchases fifoStore }
db.User.insert({_id_: "ada", Name: "Ada"})
db.User["ada"].get()
db.User.list()
db.User["ada"].Purchases.push({Item: "coffee"})
db.User["ada"].Purchases.peek()
```

`create database app` makes the database and `use app` selects it: the prompt
becomes `[h]oardDB [app]>`. The bucket declares its fields: `Purchases` is a
store, so each user document gets a queue of its own. `insert` answers
`OK  id=ada`, `get` prints `{"Name": "Ada", "_id_": "ada"}`, and `list` prints
every document in the bucket that this node holds (the quickstart runs one node, so that is all of them). `push` adds an item to Ada's queue and answers
`OK  pushed: Purchases now holds 1 element`; `peek` reads the next one back
without removing it: `{"Item": "coffee"}`.

## 7. Stop, and start again

<!-- first-five: action stop -->
<!-- first-five: expect "server stopped" -->
Type `exit` at the prompt. In the server's terminal, press Ctrl-C; the last
line the server logs is `server stopped`, once it has shut down cleanly. Stop the
server before you start it again in the same directory: a second server would find
`./data` and port `7433` taken.

<!-- first-five: action restart -->
Databases, buckets and documents survive a restart. Start the server again from
the same directory with the same command as in step 4 (the password is only used
for the first start), connect as in step 5 and type:

<!-- first-five: run recheck -->
<!-- first-five: expect "\"Purchases\": \"fifoStore (1 element)\"" -->
```text
use app
db.User["ada"].get()
```

Ada is still there, now shown with her queue:
`{"Name": "Ada", "Purchases": "fifoStore (1 element)", "_id_": "ada"}`.

## Where next

- [Getting started](getting-started.md): updates, conditional writes, every store type
- [Load a file](ingest.md): load a BSON or JSON Lines file into a bucket
- [Configuration](configuration.md): every setting and its default
