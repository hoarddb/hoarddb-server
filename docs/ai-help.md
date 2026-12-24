# Machine-readable help for tools and agents

`hoarddb help --json` prints every statement the CLI parses, the flags of `hoarddb`
itself and the standalone commands (`dump`, `restore`, `ingest`, `plan`, `seed`), and
the server's configuration keys as one JSON document, for an editor, a script or an
agent that needs the command list as data.

```console
$ hoarddb help --json > help.json
$ python3 -c 'import json; card = json.load(open("help.json")); print(card["tool"], card["schema"])'
hoarddb 1
```

The website publishes the same document at
[hoarddb.com/ai/help.json](https://hoarddb.com/ai/help.json) and a short summary at
[hoarddb.com/llms.txt](https://hoarddb.com/llms.txt).

The document has a header (`tool`, `version`, `schema`), then `statements`,
`commands` and `config_keys`. Each statement is one entry under `statements`,
sorted by `id`:

```json
{
  "id": "form.create-bucket",
  "verb": "create bucket",
  "group": "Schema",
  "syntax": "create bucket <name> [in <db>] { <Field> <type>, … }",
  "arguments": [
    { "name": "bucket", "kind": "new_name", "show": "<name>", "optional": false },
    { "name": "database", "kind": "database", "show": "<db>", "optional": true },
    { "name": "fields", "kind": "field_declarations", "show": "{ <Field> <type>, … }", "optional": false }
  ],
  "examples": [
    "create bucket User { Name string, Purchases fifoStore }",
    "create bucket Order in shop { Total double, Lines fifoStore, Notes hashStore }"
  ],
  "needs_database": true
}
```

## What the fields say

| Field | Meaning |
| --- | --- |
| `id` | The statement's stable name: `form.` and the statement's words joined with hyphens (`form.create-bucket`), or `store.` and the verb for a store verb (`store.push`). `list`, `count` and `get` are a statement and a store verb each, which is why the prefix is there. |
| `verb` | The statement's words, as you type them. |
| `group` | The heading `help all` prints it under. Store verbs are `Store`. |
| `syntax` | The line `help` prints, with `<name>` where a value goes and brackets around what you can leave out. |
| `arguments` | What the statement takes, in the order the CLI reads it: `name`, `kind` (how the tokens are read, `flag` for a switch), `show` (how the syntax line prints it), `optional`, `choices` for a `choice` argument, and `keys` for a `database_options` argument (`replication_factor`, `storage`, `durability`). |
| `examples` | The help page's runnable statements, the headline first. |
| `needs_database` | The statement runs inside a database, which `use <db>` can select so the line can leave it out. |
| `unavailable` | Present on a statement the CLI parses but the wire cannot run: `reason` says why and what to use instead, and `help` (the Quick Start) and Tab completion leave it out. |
| `unavailable_on` | Present on a store verb that is refused on some store types, naming them: `heapStore` for `push` and `take`, `blobStore` for `put`. |

The output is sorted by `id` and the same build prints the same bytes twice, so
two versions can be diffed. `version` is the build's version, the same one
`hoarddb -v` reports.

A store verb's `arguments` list is empty on purpose: its parameters (`<key>`, the
element, `{limit: <n>}`) are only in `syntax`, because they are read by the
store, not by the statement grammar. Its first `examples` entry is the runnable
statement the help page shows.

## The flags of hoarddb and the standalone commands

`commands` has one entry per command that takes flags, sorted by `id`:
`cli.hoarddb`, `cli.dump`, `cli.ingest`, `cli.plan`, `cli.plan-trace-from-profile`,
`cli.restore` and `cli.seed`. `cli.hoarddb` is the binary itself: its flags are the
one-shot form (`-c`, `-f`, `--db`, `--json`, `--continue-on-error`,
`-password-file`, `-password-stdin`, `-fingerprint`, `-insecure`) and the session
flags. The retired `-auth-token` flag is left out. Each entry has `examples`, a
command line you can run (the first is the verb's own help example), and lists its
flags, sorted by name:

```json
{
  "name": "parallel",
  "kind": "integer",
  "usage": "how many entities of a bucket are read at once, from 1 to 64; ...",
  "default": "8"
}
```

`kind` is `boolean`, `integer`, `string` or `list`; a `list` flag is one you
repeat (`--fingerprint`, `--member`). `default` is left out when the default is
empty, zero or false. `dump --out` shows the pattern `hoarddb-<UTC time>.hoarddump`,
because the real default is named for the second the dump starts. `help` and
`fingerprint` are not listed as commands: `help --json` is this document, and
`fingerprint` takes no flag. The one-shot flags are on `cli.hoarddb`.

## The configuration keys

`config_keys` has one entry per usable server setting, sorted by file path with the settings only the environment sets first. Settings nothing reads (`server.auto_rebalance`, `server.write_concern`) are left out:

```json
{ "yaml": "server.max_conns", "env": "HOARDDB_MAX_CONNS", "type": "integer", "default": "1000" }
```

`yaml` is the path in the configuration file and is left out for a setting the file
never carries (the root user and password come from the environment only). `env`
is the environment variable and is left out for a setting only the file carries.
`type` is `integer`, `boolean`, `string`, `duration` or `list`. `HOARDDB_CONFIG` and
`HOARDDB_ROOT_PASSWORD_FILE` are listed too: the server reads them directly, so
they have no file path. A `default` that is empty is
left out: the setting is unset, or its default is worked out from the machine, and
[Defaults](defaults.md) says which. A retired setting carries `"retired": true`
(`cluster.enabled`); a setting whose values are refused carries `"refused"` with the
rule (`server.replication_factor` is refused above 1 at start).

## Related

- `hoarddb help` prints the Quick Start, the statements of a first session.
- `help all` inside a session lists every statement; `help <word>` shows one
  with its examples.
