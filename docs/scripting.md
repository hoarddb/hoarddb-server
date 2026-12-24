# Scripting hoardDB: `-c`, `-f` and `--json`

`hoarddb` runs statements without a terminal. `-c` runs one statement and exits, `-f` runs a file of
them, and `--json` prints one JSON object per statement, so a shell script, a CI job or a program
reads fields instead of text. This page has every flag, the output, the exit codes and the one
habit that keeps a script fast. Every command below was run against a one-node server.

You need a running server and its credentials. The [Quickstart](quickstart.md) gets you there. The
examples assume the server runs on this machine at its default address and the administrator's
password is in the environment:

```bash
export HOARDDB_ROOT_USER=admin
export HOARDDB_ROOT_PASSWORD='the-password-the-server-printed-or-you-set'
export FP="$(hoarddb fingerprint ./data/keys/server.crt)"
```

`./data/keys/server.crt` is the path to the server's certificate in its data directory (`<data_dir>/keys/server.crt`); change it if the server's data directory is elsewhere. Run this step on the machine that holds the file, or copy the certificate (it is public) to the machine that runs the script.
`FP` is its pin, `SHA256:` and 64 hex digits. Passing it as `--fingerprint "$FP"` makes the client
refuse any server that is not this one, so the script needs neither `--insecure` nor a saved list of
known servers.

## One statement, then several

```bash
hoarddb --fingerprint "$FP" --json -c 'create database app'
```

```text
{"format_version":1,"index":1,"origin":"-c","ok":true,"elapsed_ms":17,"result":{"database":"app","durability":"durable","id":"0000000000000001","replication_factor":1,"storage":"disk"}}
```

`storage` is `disk` or `memory`; a memory database keeps one copy and a restart empties it. `durability` is `durable` or `buffered`; a buffered database answers a write before it reaches disk, and a power cut can lose what has not been flushed. [Durability](durability.md) has the full meaning of both.

Repeat `-c` for more statements. They run in order, in one connection, and the run stops at the first
failure unless you add `--continue-on-error`:

```bash
hoarddb --fingerprint "$FP" --json \
  -c 'create bucket Users in app { Name string, Age int }' \
  -c 'use app' \
  -c 'db.Users.insert({_id_: "ada", Name: "Ada", Age: 36})' \
  -c 'db.Users.count()'
```

Each statement's object carries its own `origin`, `-c#1` to `-c#4` here, and `index` 1 to 4:

```text
{"format_version":1,"index":1,"origin":"-c#1","ok":true,"elapsed_ms":16,"result":{"bucket":"Users",...}}
{"format_version":1,"index":2,"origin":"-c#2","ok":true,"elapsed_ms":13,"result":{"database":"app"}}
{"format_version":1,"index":3,"origin":"-c#3","ok":true,"elapsed_ms":16,"result":{"id_made":false,"key":"ada","outcome":"applied"}}
{"format_version":1,"index":4,"origin":"-c#4","ok":true,"elapsed_ms":18,"result":{"count":1}}
```

`--db app` does the work of a leading `use app`. If the run itself creates that database
(`create database app`), the `use` is applied as soon as the create succeeds, so one invocation
can create and fill the database. A file takes one statement per line, and blank lines are
skipped:

```bash
cat > load.hql <<'EOF'
db.Users.insert({_id_: "grace", Name: "Grace", Age: 45})
db.Users.insert({_id_: "alan", Name: "Alan", Age: 41})
EOF
hoarddb --fingerprint "$FP" --json --db app -f load.hql
```

`-f -` reads the statements from standard input (`origin` is then `stdin:<line>`). A `-c` run never reads standard input and never asks a question: a statement that
would prompt (a password, a confirmation) is refused before anything runs.

Every statement is parsed before the first one is sent. A typo on line 50 stops the run with exit 1
and sends nothing, so a file is never half applied because of a mistake in it.

## What comes back

One line per statement, in order, so `jq -s '.[-1]'` is the last statement's object:

| Key | Meaning |
| --- | --- |
| `format_version` | `1`. Keys are only ever added, so a script can check it first. |
| `index` | The statement's position, from 1. `0` is a failure that belongs to no statement: a flag, the connection, a login, an interrupt. |
| `origin` | Where the statement came from: `-c` when the run has one `-c`; `-c#1`, `-c#2` and so on when it has several; `load.hql:7` (file and line) for `-f`; `stdin:<line>` for `-f -`. `invocation` for index 0. |
| `ok` | `true` or `false`. |
| `elapsed_ms` | How long the statement took. |
| `result` | The statement's answer, when `ok` is `true`. |
| `error` | `{"class", "code", "message"}` when it is `false`, and `wire_code` when the server refused it. |

```bash
hoarddb --fingerprint "$FP" --json --db app -c 'db.Users.count()' | jq '.result.count'
```

```text
3
```

```bash
hoarddb --fingerprint "$FP" --json --db app -c 'db.Users["ada"].get()' | jq -c '.result'
```

```text
{"bucket":"Users","database":"app","document":{"_id_":"ada","Name":"Ada","Age":36},"found":true,"key":"ada"}
```

A failure keeps the same shape. Its `class` is the exit class (below) and its `code` is the name of
the server's refusal:

```bash
hoarddb --fingerprint "$FP" --json --db app \
  -c 'create bucket Users in app { Other string }' | jq -c '.error | {class, code}'
echo "exit: ${PIPESTATUS[0]}"
```

```text
{"class":"refused","code":"BUCKET_EXISTS"}
exit: 2
```

**`class` against `code`.** Branch on `class` when you decide what to do (retry, fix the command,
give up). It is one of seven words and each is a whole exit code. Branch on `code` when you need the
exact reason; the list of codes grows, and the message names the command that fixes it.

## Exit codes

| Code | `class` | Meaning |
| --- | --- | --- |
| 0 | | every statement succeeded |
| 1 | `usage` | bad flag or flag combination, unreadable input, pre-flight refusal, or client-side validation; no write was sent |
| 2 | `refused` | the server answered and did not apply the request |
| 3 | `partial` | dump/restore: some buckets succeeded and some failed; ingest: completed with documents skipped; batch: some statements were not a success |
| 4 | `interrupted` | SIGINT or SIGTERM stopped the run early |
| 5 | | restore: accounts awaiting passwords |
| 6 | `connect` | no session could be established; nothing was sent |
| 7 | `auth` | the server refused the credentials; never auto-retry |
| 8 | `unavailable` | the request was sent and its outcome is unknown or transient |

What a wrapper does with them:

- **6:** nothing reached the server, so trying again after a pause is safe. A script that starts
  with the server (a CI job) retries a few times.
- **7:** do not retry. Repeated wrong passwords lock the account.
- **2:** do not retry unchanged. Read `error.message`; it names the fix.
- **8:** the statement was sent and you do not know whether it applied. Read the data before you
  repeat a write, or write it so that repeating is harmless: an `_id_` you chose makes a repeated
  `insert` fail with a refusal (exit 2) instead of adding a second document.
- **1:** fix the command. Nothing ran.

With `--continue-on-error` the run goes on after a failure and the exit code is the first failure's.
It applies to `-c`, `-f` and piped standard input alike; if standard input later cannot be read,
the run still exits with that first failure's code.

## Which statements have a `--json` form

Under `--json` these statements run:

| Family | Statements |
| --- | --- |
| Session | `use`, `show databases`, `show buckets`, `status` |
| Databases and buckets | `create database`, `alter database`, `create bucket`, `alter bucket`, `drop bucket`, `describe bucket` |
| Documents | `insert`, `get`, `list`, `count`, `update`, `delete` |

Anything else is refused with the code `JSON_UNSUPPORTED`, exit 1, **before the client connects to
the server**, and nothing in the run is sent, the statements before it included:

```bash
hoarddb --fingerprint "$FP" --json --db app -c 'db.Users.upsert({_id_: "x", Name: "X"})'
echo "exit: $?"
```

```text
{"format_version":1,"index":1,"origin":"-c","ok":false,"elapsed_ms":0,"error":{"class":"usage","code":"JSON_UNSUPPORTED","message":"--json does not support \"upsert\" yet; run it without --json"}}
CLI error: statement 1 (-c): --json does not support "upsert" yet; run it without --json
exit: 1
```

`JSON_UNSUPPORTED` means this statement has no `--json` form yet, not that it is wrong. Run it
without `--json` (the text output works in a script too, and the exit codes are the same), or leave
it out of the batch. Not yet available with `--json`: `upsert`, the store-field verbs (`push`,
`pop`, `peek`, `take`, `claim`, `ack`, `put`, `inc` and the rest), `drop database` and
`describe database`, and the user and cluster statements (`create user`, `show users`, `nodes`,
`join`, `finalize to`, `status upgrade` and so on).

## Credentials and the pin

The login comes from the environment: `HOARDDB_ROOT_USER` and `HOARDDB_ROOT_PASSWORD`. The script
above also works with `-user` and `-password=VALUE`, but a value on the command line is visible to
every user of the machine in the process list, so prefer the environment.

The environment is not a secret store either. On Linux, `/proc/<pid>/environ` of your own process
is readable by you and by root, and a child process inherits the variable. Set it for the script
and not for the whole shell session, keep it out of shell history, and give a CI job its password
from the CI system's secret store. The client never prints the password: a statement that echoes it
back shows `[REDACTED]`.

`--fingerprint SHA256:<64 hex>` pins the server's certificate. `hoarddb fingerprint <server.crt>`
prints the pin from the certificate file with no server running, and the server prints the same
value in its start-up log. A pin that does not match is exit 6, and the message names the
fingerprint the server showed so you can compare it with the one you trust.

## Batch statements into one invocation

Each `hoarddb` run opens a connection and logs in, and a login costs one Argon2 verification on the
server, deliberately slow so a stolen password file is hard to guess against. A script that runs
`hoarddb -c` a hundred times pays for a hundred logins; one `-c` run with a hundred `-c` flags, or
one file with a hundred lines, pays for one. Put the statements of a step together:

```bash
for i in $(seq 1 100); do
  printf 'db.Users.insert({_id_: "u%s", Name: "User %s", Age: %s})\n' "$i" "$i" "$i"
done > seed.hql
hoarddb --fingerprint "$FP" --json --db app -f seed.hql | jq -s 'all(.ok)'
```

```text
true
```

## Stopping a run

The first Ctrl-C (SIGINT) or SIGTERM stops the run **between statements**. The statement in flight
finishes and reports its true outcome, later statements do not run, and an `INTERRUPTED` object at
index 0 says how far it got, with exit 4:

```text
{"format_version":1,"index":0,"origin":"invocation","ok":false,"elapsed_ms":0,"error":{"class":"interrupted","code":"INTERRUPTED","message":"interrupted after 6 of 3000 statements"}}
```

Every object printed before it is true. A second signal exits at once with the statement in flight
unresolved: it may or may not have been applied, so read the data before you repeat it.

## Documents in the output

A document is an object in `result`, not a string. It is written in Relaxed Extended JSON, so a date
is `{"$date": "..."}` and a number is a number. JSON has one number type, and many readers (JavaScript
among them) hold it as a 64-bit float, so an integer larger than 2^53 (9007199254740992) can lose its
last digits when such a reader parses it. If you store integers that large, read them as strings or
with a parser that keeps 64-bit integers.

If a document holds a value that is also a registered credential (the login password, a new
password in `create user`), the output shows `[REDACTED]` in its place.

## All the flags

| Flag | What it does |
| --- | --- |
| `-c`, `--eval` `<statement>` | run one statement and exit; repeat for more |
| `-f`, `--file` `<file>` | run the statements in a file, one per line; `-` reads standard input |
| `--db <name>` | start in this database, as if the run began with `use <name>` |
| `--json` | one JSON object per statement |
| `--continue-on-error` | keep going after a failure; the exit code is the first failure's |
| `--address <host:port>` | the server. Without it the client dials the `tcp.listen` address of the loaded configuration (or `HOARDDB_TCP_LISTEN`), and `127.0.0.1:7433` when nothing is configured |
| `--fingerprint <SHA256:...>` | pin the server's certificate |
| `--user`, `--password` | the login, if not in the environment |
| `--password-file <path>` | read the new password for `create user` or `alter user ... password` from a file; warns when the file is readable beyond you |
| `--password-stdin` | read the new password as one line of standard input; not with `-f -`, and one password statement per run |

A `-c` or `-f` run never prompts for a password: `create user` and `alter user ... password` take the new password from `--password-file <path>` or `--password-stdin`, and the run never prints it (it shows `[REDACTED]`).

`hoarddb --help` lists the rest, with examples.

## Check your script before you trust it

This is the shape of a CI step. It stops at the first failure, reads a field with `jq` and not a
pattern in the text, and tells a connection that is not up yet (6) from every other failure:

```bash
set -euo pipefail
for attempt in 1 2 3 4 5; do
  status=0
  hoarddb --fingerprint "$FP" --json --db app -c 'db.Users.count()' > out.jsonl || status=$?
  [ "$status" -eq 6 ] || break
  sleep "$attempt"
done
[ "$status" -eq 0 ] || { echo "hoarddb exited $status" >&2; exit "$status"; }
test "$(jq -s '.[-1].result.count' out.jsonl)" -ge 100
```
