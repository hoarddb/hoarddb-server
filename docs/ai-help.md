# Machine-readable help for tools and agents

`hoarddb help --json` prints every statement the CLI parses as one JSON
document, for an editor, a script or an agent that needs the command list as
data.

```console
$ hoarddb help --json > help.json
$ python3 -c 'import json; card = json.load(open("help.json")); print(card["tool"], card["schema"])'
hoarddb 1
```

The website publishes the same document at
[hoarddb.com/ai/help.json](https://hoarddb.com/ai/help.json) and a short summary at
[hoarddb.com/llms.txt](https://hoarddb.com/llms.txt).

The document has a header (`tool`, `version`, `schema`), then one entry per
statement under `statements`, sorted by `id`:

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
| `arguments` | What the statement takes, in the order the CLI reads it: `name`, `kind` (how the tokens are read, `flag` for a switch), `show` (how the syntax line prints it), `optional`, and `choices` for a `choice` argument. |
| `examples` | The help page's runnable statements, the headline first. |
| `needs_database` | The statement runs inside a database, which `use <db>` can select so the line can leave it out. |
| `unavailable` | Present on a statement the CLI parses but the wire cannot run: `reason` says why, and `help` (the Quick Start) and Tab completion leave it out. |
| `unavailable_on` | Present on a store verb that is refused on some store types, naming them: `heapStore` for `push` and `take`, `blobStore` for `put`. |

The output is sorted by `id` and the same build prints the same bytes twice, so
two versions can be diffed. `version` is the build's version, the same one
`hoarddb -v` reports.

A store verb's `arguments` list is empty on purpose: its parameters (`<key>`, the
element, `{limit: <n>}`) are only in `syntax`, because they are read by the
store, not by the statement grammar. Its first `examples` entry is the runnable
statement the help page shows.

## Related

- `hoarddb help` prints the Quick Start, the statements of a first session.
- `help all` inside a session lists every statement; `help <word>` shows one
  with its examples.
