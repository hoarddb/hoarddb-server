# Let hoardDB suggest a design: `hoarddb plan`

`hoarddb plan` reads what your application stores and how it reads it, and prints a
design you can read, edit and run: `create bucket` statements, the evidence for each,
what each design costs, and a scorecard that says how well the application fits
hoardDB at all. It creates nothing, and it connects to a server only when you pass
`--from`. **You pick the
structure; the command never applies its own suggestion.**

It takes one of four inputs:

- **a sample of your data**: BSON files or JSON Lines files, read the way
  [`hoarddb ingest`](ingest.md) reads them, at most 10,000 documents per file;
- **a model file**: a small JSON description of your kinds, their fields and what
  refers to what. You, a script or an AI agent can write one. A single file ending in `.json` is read as a model
  when its first object has `version` and `kinds`; otherwise it is read as a JSON Lines dump;
- **a running database**: `--from <database>` reads the declarations of a database you
  already created (see [Plan from a database that is running](#plan-from-a-database-that-is-running));
- **a SQL schema**: the file a schema-only dump writes (see
  [Plan from a SQL schema](#plan-from-a-sql-schema)).

Either input can come with an **access trace**: one line per thing your application
does ("list comments by post, oldest first"). The data cannot tell a queue from a
stack; the trace can.

## Try it in two minutes

Save a model of a small blog (three kinds, 24,000 comments) and a three-line trace:

```sh
cat > blog.model.json <<'EOF'
{
 "version": 1,
 "source": "hand",
 "app": "blog",
 "kinds": [
  {"name": "users", "documents": 200, "sampled": 200, "fields": [
   {"name": "_id", "type": "string", "present_permille": 1000, "distinct_permille": 1000},
   {"name": "name", "type": "string", "present_permille": 1000}]},
  {"name": "posts", "documents": 2000, "sampled": 2000, "fields": [
   {"name": "_id", "type": "string", "present_permille": 1000, "distinct_permille": 1000},
   {"name": "title", "type": "string", "present_permille": 1000},
   {"name": "author_id", "type": "string", "present_permille": 1000, "ref": {"to": "users", "resolve_permille": 1000}}]},
  {"name": "comments", "documents": 24000, "sampled": 24000, "fields": [
   {"name": "_id", "type": "string", "present_permille": 1000, "distinct_permille": 1000},
   {"name": "post_id", "type": "string", "present_permille": 1000, "ref": {"to": "posts", "resolve_permille": 999}},
   {"name": "author_id", "type": "string", "present_permille": 1000, "ref": {"to": "users", "resolve_permille": 1000}},
   {"name": "body", "type": "string", "present_permille": 1000},
   {"name": "ts", "type": "datetime", "present_permille": 1000}]}
 ]
}
EOF
cat > blog.trace.jsonl <<'EOF'
{"op": "get",  "coll": "users",    "by": ["_id"]}
{"op": "list", "coll": "comments", "by": ["post_id"],   "sort": ["ts:asc"],  "limit": 20, "weight": 10}
{"op": "list", "coll": "comments", "by": ["author_id"], "sort": ["ts:desc"], "limit": 10}
EOF
```

Ask for a plan, with no questions:

```sh
hoarddb plan blog.model.json --trace blog.trace.jsonl --no-input
```

```text
wrote hoarddb-plan.md: 2 buckets, 1 choice open; verdict: yes
```

That wrote `hoarddb-plan.md`. Use `--out -` to print it instead. This is the whole file:

````text
<!-- hoarddb-plan v1 -->
# hoardDB plan

A suggestion, not a change: nothing here was created, and you pick every structure.

## 1. Inputs

- source: hand; thresholds version 1
- comments: 24,000 documents (24,000 sampled)
- posts: 2,000 documents (2,000 sampled)
- users: 200 documents (200 sampled)
- trace: 3 lines

## 2. Scorecard

| # | Rule | Cell | Finding |
| --- | --- | --- | --- |
| 1 | dynamic filters | P | none found |
| 2 | client sorting | P | none found |
| 3 | non-reducible joins | P | none found |
| 4 | permissions in the query | P | none found |
| 5 | atomic multi-entity writes | P | none found |

P is a pass, p is partial (admin surface only, or a sort that comes from a setting), F is a fail.

### Verdict: yes

#### Confidence and limits

No rule found a trace line to count against.
This verdict is built on what the inputs claim: the sample, the model and the trace. It does not see how often each read runs (only the `weight` you gave), which lines are on the admin surface (only the `surface` you gave), the counts and fans you supplied, or any query you left out. A line left out can only make the verdict kinder.
To change a verdict, change the design the trace describes and then update the trace. Editing a line to move a cell changes the claim, not the application.

## 3. Query reductions

- key read (trace line 1)
  - source: `get users by _id`
  - hoardDB: `db.User["<id>"].get()`
  - cost: seek
- child rows by parent key, ordered (trace line 2)
  - source: `list comments by post_id sort ts:asc limit 20`
  - hoardDB: `db.Post["<id>"].Comments.list({limit: 20})  (fifoStore)`
  - cost: seek
- read across owners (trace line 3)
  - source: `list comments by author_id sort ts:desc limit 10`
  - hoardDB: `not served by the store field; choose the bucket design`
  - cost: scan  needs indexes (not available yet)

## 4. Kinds and suggestions

### Post (from posts; grade: conflict)

- Comments is a store field (fifoStore; grade: conflict), from comments
  - [S1] comments has _id in every sampled document: the key
  - [S5] comments.author_id refers to users (1000 per mille resolve)
  - [T6] trace line 3 reads comments by author_id: a read across owners, so a bucket
  - [S5] comments.post_id refers to posts (999 per mille resolve)
  - [S6] comments refers only to posts through post_id (999 per mille resolve) and nothing refers to comments: a candidate owned collection of posts
  - [T2] trace line 2 lists comments within one document of posts sorted ts:asc
  - alternatives: bucket Comment; both: Comments and a Comment bucket written twice
- [S1] posts has _id in every sampled document: the key
- open choice: comments.placement

### User (from users; grade: trace)

- [S1] users has _id in every sampled document: the key
- [T1] trace line 1 reads users by _id

## 5. Will not port

Nothing in the inputs is outside what hoardDB serves.

## 6. Cost

Computed from the formats, not measured. A bucket costs no file, descriptor, mapping or goroutine.

| Design | Buckets | Store fields | Declaration bytes | Documents | Store elements | Keys per document |
| --- | --- | --- | --- | --- | --- | --- |
| Design A (as suggested) | 2 | 1 | 898 | 2,200 | 24,000 | Post 1+2+12, User 1+1+0 |
| Design B (each conflict as its own bucket) | 3 | 0 | 1308 | 26,200 | 0 | Post 1+2+0, User 1+1+0 |
| Design C (both: store field and bucket, written twice) | 3 | 1 | 1334 | 26,200 | 24,000 | Post 1+2+12, User 1+1+0 |

Design A (as suggested): reads that scan today or cannot be served: not possible with the store field: list comments by author_id sort ts:desc limit 10 (weight 1)

Design B (each conflict as its own bucket): reads that scan today or cannot be served: scan of every comments document: list comments by post_id sort ts:asc limit 20 (weight 10); scan: list comments by author_id sort ts:desc limit 10 (weight 1)

Design C (both: store field and bucket, written twice): reads that scan today or cannot be served: scan of every comments document: list comments by post_id sort ts:asc limit 20 (weight 10); scan: list comments by author_id sort ts:desc limit 10 (weight 1)

## 7. HQL

1 choice is open; this section has more than one statement for `Comment`. Pick one.

### Post

```text
create bucket Post { title string, author_id string, Comments fifoStore }
```

### Comment (alternative: Comments as its own bucket)

```text
create bucket Comment { post_id string, author_id string, body string, ts datetime }
-- instead of the Comments field above; with both, keep Post and add this bucket
-- not available yet: index Comment.author_id (list filters scan)
```

### User

```text
create bucket User { name string }
```

## Next

1. In a hoardDB shell, pick a database: `create database blog`, then `use blog`.
2. Run the statement you picked for each bucket.
3. Load the files, one command each, with your connection flags added:
   - `hoarddb ingest <posts-file> --into blog.Post`
   - comments (<comments-file>) has no ingest target: it becomes the Comments field of Post, and ingest loads documents into buckets, not elements into a store field. Add its elements from your application, or choose the design that makes it its own bucket and load it into that bucket
   - `hoarddb ingest <users-file> --into blog.User`
````

Read it in this order:

1. **Scorecard.** Five rules decide whether an application fits: dynamic filters,
   client-chosen sorting, joins that are not a fetch by key, permissions evaluated
   inside the query, and writes to several kinds that must commit together. `P` is a
   pass, `p` a partial, `F` a fail. The verdict is one of `yes`, `yes with caveats`,
   `only with redesign of ...` and `not a good candidate for hoardDB`. A no is printed
   as plainly as a yes.
2. **Query reductions.** Each traced read, and the hoardDB read that replaces it, with
   its cost: `seek`, `keyed batch`, `merge`, `scatter` or `scan`.
3. **Kinds and suggestions.** One block per bucket, with the evidence behind each choice.
4. **Will not port.** What hoardDB does not serve (text search, ad-hoc grouping, joins on
   non-keys, writes that must commit together across kinds), and what to use instead.
5. **Cost.** Declaration bytes per design, computed from the storage format and not
   measured.
6. **HQL.** The statements. When a choice is open, every candidate is its own complete
   statement under its own heading: copy exactly one per bucket.

## When it asks

The example has one conflict: `comments` belong to a post (oldest first, 24,000 of them),
but one traced read lists them by author, across posts, which a store field cannot serve.
In a terminal, without `--no-input`, the command asks:

```text

comments: store field of Post, or its own bucket?
  The data says: comments refers only to posts through post_id (999 per mille resolve) and nothing refers to comments: a candidate owned collection of posts
  The trace says: trace line 3 reads comments by author_id: a read across owners, so a bucket; trace line 2 lists comments within one document of posts sorted ts:asc
  1) Comments fifoStore on Post  - one seek per owner; a read of comments across owners is not possible
  2) bucket Comment  - both reads work; each owner's list is a scan: indexes are not available yet
  3) Comments fifoStore on Post, and a Comment bucket the application writes twice  - two writes per element; the application keeps them consistent
  [1/2/3/s/q]: 
```

The three answers:

| Answer | What you get | What it costs |
| --- | --- | --- |
| `1` store field | `Comments fifoStore` on `Post`: one seek per post | reading comments by author is not possible |
| `2` bucket | a `Comment` bucket | both reads work; a list by post is a scan, because there are no indexes ([Indexes](indexes.md)) |
| `3` both | the store field and a bucket | your application writes every comment twice and keeps them consistent |

`s` leaves the choice open and `q` stops asking. Save your answers, and the next run asks
nothing:

```sh
hoarddb plan blog.model.json --trace blog.trace.jsonl --save-answers blog.answers.jsonl
hoarddb plan blog.model.json --trace blog.trace.jsonl --answers blog.answers.jsonl
```

An answer is final. The plan prints your design first and keeps the evidence you overruled
beneath it, marked `overruled:`.

## Run what you picked

The plan's statements are for you to run. Pick a database and run one statement per bucket:

```text
create database blog
use blog
create bucket Post { title string, author_id string, Comments fifoStore }
create bucket User { name string }
```

The plan names one database everywhere: the `app` your model file declares, or `app` when it
names none. The `create database` line, the `use` line and every `--into` line use that same
name, so the load commands run in the database the statements create.

The buckets keep your field names (`author_id`, not `AuthorId`), so the files load as they
are. A bucket is named for the kind it came from, in the singular (`posts` becomes `Post`).
A kind whose name starts with a digit becomes a bucket name starting with `F`, and the plan
marks the rename under the statement, the same way it marks a renamed field; the heading,
the statement and the load line then all use that one name.
The last step of the plan prints one load command per file, with the bucket it goes to. When
you planned from your own files, the file names are yours and the commands run as printed once
you add your connection flags; a model file has no files, so the plan prints
`<users-file>` for you to fill in:

```sh
$ hoarddb ingest users.bson --into blog.User
ingest: users.bson → blog.User — 3 read, 3 written in <time>
```

A kind the plan folds into a store field of another bucket, such as `comments` becoming the
`Comments` field of `Post` above, has no ingest target today: ingest loads documents into
buckets, not elements into a store field. The plan says so on that line instead of printing a
command that would create a second bucket beside the one it suggested. Fill the store field
from your application or a driver, or choose the design that makes the kind its own bucket
and load it into that bucket. The store fields the plan designs, such as `fifoStore` and
`hashStore`, are filled by your application or a driver, not by ingest.

A field name in the file that is not letters, digits and underscores cannot be declared as it
is; the statement then carries a note naming the field and the name it was given. Rename the
field in the file before you load it, because ingest refuses a field the bucket does not
declare.

Lines that start with `--` under a statement are notes, not part of it. `-- not available yet:` marks
something hoardDB does not accept today, such as a unique field or an index; keep the line
as a reminder.
`-- cannot be written on this build:` marks a store that a build cannot write to yet,
with the alternative that works today.

## Plan from a SQL schema

If your application already has a SQL schema, it already says what refers to what.
Dump it with no data, and give the file to `hoarddb plan`:

```sh
mysqldump --no-data app > schema.sql      # schema-only SQL dump
pg_dump --schema-only app > schema.sql    # schema-only SQL dump
```

Here is a small schema, and the row counts that come from the database's own statistics
(optional; a schema holds no rows, so without them the plan says the sizes are unknown):

```sh
cat > schema.sql <<'EOF'
CREATE TABLE `users` (
  `id` int NOT NULL AUTO_INCREMENT,
  `name` varchar(120) NOT NULL,
  PRIMARY KEY (`id`)
) ENGINE=InnoDB;

CREATE TABLE `posts` (
  `id` int NOT NULL AUTO_INCREMENT,
  `author_id` int NOT NULL,
  `title` varchar(200) NOT NULL,
  PRIMARY KEY (`id`),
  KEY `posts_author` (`author_id`),
  CONSTRAINT `posts_ibfk_1` FOREIGN KEY (`author_id`) REFERENCES `users` (`id`)
) ENGINE=InnoDB;

CREATE TABLE `comments` (
  `id` int NOT NULL AUTO_INCREMENT,
  `post_id` int NOT NULL,
  `body` text NOT NULL,
  `created_at` datetime NOT NULL,
  PRIMARY KEY (`id`),
  KEY `comments_post` (`post_id`,`created_at`)
) ENGINE=InnoDB;
EOF
printf 'users\t200\nposts\t2000\ncomments\t24000\n' > counts.tsv
hoarddb plan schema.sql --counts counts.tsv --no-input --save-model app.model.json
```

```text
wrote the model to app.model.json
wrote hoarddb-plan.md: 2 buckets, 1 choice open; verdict: not decided: no query log, so no rule has anything to count. Add --log
```

The plan's Inputs part says what it read:

```text
- source: sql; thresholds version 1
- comments: about 24,000 documents (estimate from --counts)
- posts: about 2,000 documents (estimate from --counts)
- users: about 200 documents (estimate from --counts)
- note: 1 reference is declared by a foreign key
- note: references inferred from the column name, with no declared key: comments.post_id -> posts
```

and the kinds follow from the keys: `comments` has no foreign key, but `post_id` names the
table `posts`, so the plan reads it as a reference, says so, and suggests the comments as a
store field of each post:

```text
create bucket Post { author_id int, title string, Comments fifoStore }
```

What to know about the result:

- **There is no verdict without a query log.** A schema says what the data is, not how the
  application reads it, and a schema cannot fail a rule, so a "yes" would be a false pass.
  The verdict reads `not decided`. The five rules need the reads, which a schema does not
  hold: add a query log with `--log`, as the next part shows.
- **Keys.** A single-column primary key becomes `_id`. A table keyed by two columns has no
  `_id`, because a bucket needs one text key: the plan says so, and the export joins them.
  A table keyed by exactly two references (and at most two other columns) is read as a
  link table.
- **References.** A foreign key is a declared reference. Without one, a column named
  `post_id`, `postId` or `id_post` whose stem names a table with a one-column key (the table
  `posts` or `post`) is read as a reference and listed as inferred from the name. A column
  named like a reference that names no table is listed, not guessed.
- **Numbered tables of one shape** (`events_001`, `events_002`) become one kind, and the
  plan says so. Partitions are read as their parent.
- **A dump with data is accepted.** `INSERT` and `COPY` rows are skipped unread, and the
  plan says how many bytes it skipped. No value from the file reaches the plan, the model
  file or a message; a comment or a default in the schema is not printed either.
- **Sizes are unknown unless you pass `--counts`.** The file has one `table<TAB>rows` line
  per table, and the numbers are estimates. Make it with the command for your database:

  ```sh
  mysql -B -N -e "SELECT table_name, table_rows FROM information_schema.tables WHERE table_schema = DATABASE()" app > counts.tsv
  psql -At -F $'\t' -c "SELECT relname, n_live_tup FROM pg_stat_user_tables" app > counts.tsv
  ```

- **`--dialect mysql` or `--dialect postgres`** is needed only for a file with no dump
  header and no syntax that only one of them accepts.
- **`--save-model <file>`** writes the model the schema was read into. Edit it (add a
  `trace`, or `fans`, the children per parent) and plan the file: `hoarddb plan app.model.json
  --trace app.trace.jsonl`. It will not replace a file it did not write unless you add
  `--force`.
- **Loading is not one command.** `hoarddb ingest` reads BSON and JSON Lines, and refuses a
  document with no `_id` or with a field the bucket did not declare. So the plan's Next part
  prints, for each bucket, the command that exports its table as JSON Lines with the key as
  `_id` and the columns under the declared field names, then the ingest line. A table placed
  as a store field is marked not loadable by ingest today: your application or a driver
  writes it.
- **The export commands are written to run against a real server.** Every table and column
  name is quoted, so a column called `user` or a table called `groups` exports its own
  values; dates are written as UTC with their fractions, decimals, money and uuids as the
  extended JSON `hoarddb ingest` reads, and a key of two or more columns is joined with
  `:` into `_id` (check that no key column can hold a `:`). Numbered tables that become one
  bucket have their own ids, so each `_id` is written as `<table>:<id>`. Binary columns are
  not exported: add them from your application. A column of `bigint unsigned` can hold a
  value an int cannot, and the plan lists those columns. A table that sits outside the
  dump's default schema is read from its own schema, and two tables of one name in two
  schemas are refused: plan one schema at a time with `pg_dump --schema-only -n <schema>`.
- A file that is not a schema is refused with the command that makes one, a dump that holds
  no `CREATE TABLE` is refused, and so is a compressed file (run `gunzip -k` first), a dump
  that is cut off, UTF-16 text (convert it with `iconv -f UTF-16 -t UTF-8`) and a `pg_dump`
  archive (run `pg_restore -s -f schema.sql <archive>`).

## Add the query log: how the application reads

A query log says what the application asks and how often, which is what the five rules
count. Capture one while you exercise the application (the screens, the jobs, a report or
two), then give it to the same command, after the schema:

```sh
hoarddb plan schema.sql --log general.log --out -
```

Capture the log with the command for your database. Each one needs the schema it was
recorded against, so make the schema file first (the part above):

| Log | How to capture it |
| --- | --- |
| General query log | `SET GLOBAL general_log = ON;` then `OFF` when you are done |
| Slow query log of every query | `SET GLOBAL long_query_time = 0; SET GLOBAL slow_query_log = ON;`, reconnect the application (open sessions keep the old value), capture, then set it back |
| Statement digest table | `mysql -B -e "SELECT COUNT_STAR, DIGEST_TEXT FROM performance_schema.events_statements_summary_by_digest WHERE SCHEMA_NAME = DATABASE() AND DIGEST_TEXT IS NOT NULL" app > digest.tsv`; it needs no logging, so it is the lowest-friction capture on a production server |
| Text query log | `ALTER SYSTEM SET log_min_duration_statement = 0; SELECT pg_reload_conf();`, with `log_destination = 'stderr'` and a `log_line_prefix` that has `%p` (the default `'%m [%p] '` does), then `ALTER SYSTEM RESET log_min_duration_statement; SELECT pg_reload_conf();` |
| Statement statistics export | `\copy (SELECT calls, query FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = current_database())) TO 'pgss.csv' WITH (FORMAT csv, HEADER)` |

`--log` may be given more than once, for the rotated files of one log. Files of two
formats are refused together: plan them separately.

**A log never prints a value from your data.** Every string and number in a statement is
replaced by `?` before anything reads it, and so is the length of an `IN` list. A
comment, a user, a host, a bound parameter and a statement the reader does not understand
are dropped; a statement it cannot read is counted by its first keyword (`select`,
`update`, `with`, or `other`) and never shown.

What the plan does with it:

- **The trace comes from the statements.** Each shape of statement is one trace line,
  weighted by how often it ran: a read by key, a list with a fixed sort, a range, a
  claim (`ORDER BY ... LIMIT 1 FOR UPDATE SKIP LOCKED`, or a `DELETE` through a locked
  subquery) as a take, a hand counter (`SET n = n + 1`), a guarded update (`WHERE id = ?
  AND status = ?`), an aggregate, and a join line for each join, classed as a fetch by the
  other side's key, a join on non-key columns, a sort by a joined column, or an aggregate.
  A join the schema does not declare becomes a reference marked as found in the log.
- **Variation shows what one statement cannot.** Three or more statements on one table
  that differ only in which columns they filter on make one list whose extra filters are
  optional (rule 1); three or more sort columns make the sort the client's (rule 2);
  two or more groupings make the aggregate dynamic (rule 3). A log cannot tell a sort the
  client chooses from one the application stores: the plan says so, and you change
  `sort_from` to `setting` in the saved model if it is a stored setting. Lookups of one
  table by different keys are not a family.
- **Transactions need connections.** Writes between `BEGIN` and `COMMIT` on one
  connection to two or more tables are one atomic group (rule 5), unless a write is
  guarded. A general or slow query log, and a text log whose prefix has `%p`, carry
  the connection.
  The statement-statistics export and the digest table do not, and the plan says rule 5
  is not decided. At most 4,096 connections are tracked; the oldest is dropped, with its
  open transaction, and the plan counts them.
- **Permissions are found in the reads.** A read that joins a grant table, or asks `IN
  (SELECT ... FROM grants WHERE ...)`, where the grant table refers to the user, group or
  role pinned by a parameter, has a visibility predicate: `membership` (two references and
  no permission column), `container`, `object_scoped` or `object_global` (a per-object
  grant with no container pinned, which fails rule 4). A view's joins count: a read of a
  view that hides a permission join is read through it.
- **A workload line says how much of the log could be served.** Under the scorecard: the
  share of executions that are seeks or keyed batches, merges or scatters, scans, and
  reads that will not port, and the share the reader did not understand. Over a tenth not
  understood, the plan says the verdict rests on the rest.
- **When half or more cannot be served, the verdict is `not a good candidate`.** If scans
  plus the reads that will not port are 50 % or more of the understood executions, the
  reason says so (for example `94.8 % of statement executions in the log have no hoardDB
  read that serves them`). This is the one place where how often a statement runs decides
  the verdict, because only a log measures it. The constant is printed by `--thresholds`
  and is not yet ratified.
- **A source map says where each decision came from.** After the kinds, each bucket lists
  its tables and, for each store field and each read, the statement shape behind it (cut at
  160 bytes) and how many times it ran.
- **The capture window is a limit.** The plan prints the first and last time in the log:
  a report that runs monthly is missing from a one-hour log, and the verdict can only be
  kinder for it. Every shape counts as a primary read, so mark the lines of an admin
  screen with `surface: admin` in the saved model.

An example, from a blog's general log (123 statements, comments read newest-last under a
post, posts read by author across owners):

```text
Workload: of 123 understood statement executions in the log, 85.3 % are seeks or keyed batches, 0 % are merges or scatters, 14.6 % are scans and 0 % will not port.

### Verdict: yes
```

A log is refused, with the command that fixes it, when it is not a format above, when it
is compressed (run `gunzip -k`), when it holds no statement (a slow log with
`long_query_time` above the time of any query, a text log with
`log_min_duration_statement` off), when it is a CSV or JSON log (set
`log_destination = 'stderr'`, or export `pg_stat_statements`), when it is decoded binary
log output (which records writes only), when none of its statements names a table of the
schema (the log and the schema come from different databases), and when `--log` is given
with `--trace`. To add hand-written lines to a plan made from a log, run with
`--save-model app.model.json`, edit its trace, and plan the model file.

## Plan from a database that is running

If you guessed a design on day one, check the guess on day thirty. `--from` reads the
buckets of a database and each bucket's declaration, builds the same model a dump would,
and advises on it:

```sh
hoarddb plan --from app --address localhost:7433 --insecure --trace app.trace.jsonl
```

It takes the connection flags `dump` and `restore` take: `--address`, `--user`,
`--password` (or the environment and the configuration file they read), `--fingerprint`
and `--insecure`. It is the only form of `hoarddb plan` that connects, and it sends
two kinds of read: `show buckets in <database>`, and `describe bucket` for each
bucket. Both are answered for the whole cluster, not for the member you dialled:
the listing is read from every owner of a slot and a declaration from its own
owner, so one member plans the same database on a ring of one and a ring of many.
It reads declarations, never documents, and it creates nothing. Document counts are
left out unless you ask with `--count`.

What to know about the result:

- A declaration holds no counts, so by default the plan says "documents not counted" and the
  cost table's document and element columns read 0. They are not measured. Add `--count` to
  count them: it prints how many buckets it will walk, then sends one count per bucket, and
  the server walks every document of a bucket to answer, so it can take a while on a large
  database. Counting is the only thing that reads more than declarations, and it still reads
  no document's contents.
- The trace names buckets (`"coll": "Post"`), because a bucket is what the database has.
  A store field is not a name a trace line can use yet.
- The closing steps of the plan assume a new database; skip the `create database` step,
  because yours exists. The `use` line and every `--into` line already name the database you
  planned, so the rest runs as printed.
- A database with more than `--max-buckets` buckets (default 1000) is refused, with the
  number to pass.

## The access trace

One JSON object per line. Every field except `op` and `coll` is optional.

| Field | Values | Meaning |
| --- | --- | --- |
| `op` | `get`, `list`, `range`, `insert`, `update`, `delete`, `take`, `put`, `join`, `aggregate`, `search` | what the application does; `take` reads one and removes it |
| `coll` | a kind name | which kind |
| `by` | field names | the fields the operation selects on; `["_id"]` is a read by key |
| `sort` | `field:asc` or `field:desc` | the order of the result |
| `order` | `oldest`, `newest`, `priority:<field>` | for `take`: which element comes out |
| `key` | a field | for `range`: the field whose range is read |
| `limit` | a number | the usual page size |
| `bytes_p50` | a number | for `put`: the usual size of the bytes |
| `weight` | a number, default 1 | how often, relative to a line with no weight |
| `surface` | `primary` or `admin` | admin lines can only earn a partial on the scorecard |
| `filters` | `[{"field": "status", "optional": true}]` | filters a list composes at run time |
| `sort_from` | `client`, `fixed`, `setting` | who chooses the sort |
| `visibility` | `owner`, `membership`, `container`, `object_scoped`, `object_global` | the permission predicate on the read |
| `atomic_with` | a name | writes that one transaction performs together; two kinds in one group fail rule 5 |
| `guard` | `{"field": "value"}` | an update that runs only if a field holds a value; a guarded group can be folded into one document |
| `inc` | field names | an update that increments fields by hand; the plan notes the counter |
| `join` | `{"to": "kind", "on": "field", "kind": "pk"}` | a join; `kind` is `pk`, `nonkey`, `visibility`, `aggregate` or `sort`. Only `pk` is a plain fetch by key |
| `dynamic` | `true` | the dimension of an aggregate, or the segment of a list, is chosen at run time |
| `substring` | `true` | a substring, regex or full-text match on a field. It fails rule 1 unless a `search` line for the same kind says a search engine serves it |

A line with an unknown `op`, an unknown `coll` or an unknown field is refused with its
line number and the accepted values.

## Make a trace from a profiler dump

If your application already keeps an operation profiler dump, it has recorded what the
application does. `trace-from-profile` turns a profiler dump (a BSON file of profile
documents) into an access trace you can hand to `--trace`:

```sh
mongodump --db app --collection system.profile --out profile/
hoarddb plan trace-from-profile profile/app/system.profile.bson > app.trace.jsonl
hoarddb plan dump/ --trace app.trace.jsonl
```

It reads the file, or standard input when you pass `-`. It writes the trace to stdout (or to a new file with `--out`, which never replaces a file
unless you add `--force`), and everything else to stderr. It reads documents that have a
`command` member, which is the operation profiler's document shape from version 3.6
onward. For each operation it keeps
the shape and drops every value:

| The profiler recorded | The trace line |
| --- | --- |
| a find on `_id` alone | `get` by `_id` |
| a find or an aggregate of `$match`, `$sort` and `$limit` | `list` by the fields matched, with `sort` and `limit` |
| a find with a `$gt`, `$gte`, `$lt` or `$lte` on a field | `range`, with that field as `key` |
| a `$regex` or `$text` match | the same line with `"substring": true` |
| an insert | `insert` |
| an update, with `$inc` | `update` by the filter fields, with `inc` listing the fields |
| a delete (`remove`) | `delete` by the filter fields |
| a `findAndModify` that removes, or has a sort and an update | `take` by the filter fields; `order` is `oldest` or `newest` when the sort field is a time (`_id`, `ts`, `created...`, `...At`, `..._at`), otherwise `priority:<field>` |
| an aggregate with `$group`, a `count` or a `distinct` | `aggregate` by the fields matched |

Identical shapes become one line, and its `weight` is how many times the profiler recorded
it, so ten recorded reads of "comments by post, oldest first" are one line with `"weight": 10`.
The fields of `by` are listed in name order, so the same shape always groups together.

It refuses what it cannot describe in one line and goes on with the rest. Each of the first
20 refused documents gets a message with its position in the file and the reason; after that
the rest are counted by reason, because a profiler records the same operations over and
over:

```text
profile document 30: refused: the stage $lookup has no trace form (a join or a write stage); write the trace line by hand
profile document 31: refused: an $or filter has several access paths; write one trace line per branch by hand
```

It refuses a `getMore` (it continues a find that is counted on its own line), an `$or`, a
`$lookup` or any other join stage, a command that is not an operation on data (`hello`,
`listIndexes`) and any operation word it does not know. A refused operation is missing from
the trace, which can only make the verdict kinder; the summary line on stderr says how many.
If the profile holds more than one database, pass `--db <database>`: a trace names
collections, not databases. The collection names in the trace must be the kinds of your
model, or the plan refuses the line with the kinds it knows.

Nothing in the output is a value from your data: not a filter value, not a document, not a
cursor id. Check it yourself before you share a trace: it is a small file.

## For an agent

An AI agent can read your code in any language and write the model file; `hoarddb plan`
then judges it the same way every time. Two commands give the agent what it needs:

```sh
hoarddb plan guide > plan-rules.md
hoarddb plan schema > plan-model.schema.json
```

`guide` prints the rules as Markdown sized for a system prompt: the placement rule, the
patterns, the five scorecard rules with their thresholds, and the loop below. `schema`
prints the JSON Schema of the model file. The loop:

1. Write a model file that validates against the schema.
2. Run `hoarddb plan model.json --json`.
3. Revise the design the model describes, or accept the fail. Do not edit trace lines, `surface`,
   counts or fans to move a cell: that changes the claim, not the application. A refusal under
   `--json` is `{"error": {"message": "...", "fix": "..."}}`, and `fix` is what to do.
4. Put the open choices to the person, with the plan's cost lines beside each option.

The agent does not pick the structure either: you do.

## Flags

| Flag | Meaning |
| --- | --- |
| `<file-or-dir>...` | BSON or JSON Lines files, a directory of `.bson` files, one `model.json`, or one SQL schema file |
| `--log <file>` | a query log the schema was recorded against: a slow, general or digest query log, a text query log or a statement-statistics CSV; repeat it for rotated files; not with `--trace` |
| `--counts <file>` | row counts for a SQL schema, one `table<TAB>rows` per line |
| `--dialect mysql` or `--dialect postgres` | the SQL of a schema file, when its header and syntax do not say |
| `--database <name>` | for a SQL dump of several databases: the one to plan; the server's own databases (`mysql`, `sys`, `information_schema`, `performance_schema`) are never planned |
| `--save-model <file>` | write the model built from the inputs, to edit and plan again |
| `--trace <file>` | the access trace |
| `--answers <file>`, `--save-answers <file>` | read, or write, the answers to the questions |
| `--sample <n>` or `--sample all` | documents read per file; default 10000 |
| `--out <file>` or `--out -` | where the plan goes; default `hoarddb-plan.md`. A file the command did not write is never replaced unless you add `--force` |
| `--json` | the plan as one JSON object on stdout: `inputs`, `database` (the name its commands use), `scorecard` (with `decided_by` and `limits`), `reductions`, `suggestions`, `wont_port`, `cost`, `hql`, `load` (one line per file: the `hoarddb ingest` command, or why that kind has no ingest target); a plan made from a log adds `workload` and `source_map` |
| `--no-input` | ask nothing; leave every choice open. This is the default when stdin is not a terminal |
| `--from <database>` | plan from the declarations of a database on a running server; takes `--address`, `--user`, `--password`, `--fingerprint`, `--insecure` |
| `--count` | with `--from`: count each bucket's documents too (the server walks every document of every bucket) |
| `--max-buckets <n>` | the most files read from one directory, tables read from a schema, or buckets read with `--from`; default 1000 |
| `--thresholds` | print every constant the detectors use |
| `guide`, `schema` | as the first word: print the rules for an agent, or the model file's JSON Schema |
| `trace-from-profile <file or ->` | as the first word: turn a profiler dump into a trace; takes `--db <database>`, `--out <file>` and `--force` |

The command is deterministic: the same files give the same plan, byte for byte. Without
`--from` it issues no network call.
