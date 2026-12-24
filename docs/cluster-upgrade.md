# Upgrade a cluster and turn on a new version

A hoardDB cluster carries one **cluster version**. A new release can run older versions
and newer ones, and a feature of a newer version stays off until you turn the version on.
Two statements do that: `status upgrade` shows what every member can run, and
`finalize to <n>` moves the whole cluster to version `n`.

**Finalize cannot be undone.** Once the cluster runs version `n`, a member on a build that
cannot run it is refused by every other member, and a node cannot start on the old build
on the same directory. The way back is the copy of every data directory you took before
the upgrade, restored on every node (writes made after the finalize are lost). There is no
prompt: the statement names the version, so check it first.

## What version 8 turns on

Release 1.4 runs cluster versions 7 and 8. A cluster upgraded from 1.3 stays at 7, and keeps
running 1.3's behaviour in these places, until you run `finalize to 8`:

- **Dumps through a snapshot.** `hoarddb dump` works as before until you finalize: it reads
  without a snapshot, says so first, and an entity written to meanwhile can be half-updated
  ([Before you finalize to version 8](backup-restore.md#before-you-finalize-to-version-8)).
- **Buffered databases**: `durability: buffered`, and `alter database` to durable
  ([Durability](durability.md)).
- **Slots that wait for a member that is down.** At version 7 they open without it, and a write
  only it held is lost ([Restart a node](replication.md#restart-a-node)).
- **The `STOPPING` refusal** of a node in a clean stop. At version 7 it answers `UNAVAILABLE`
  with the same text.
- **`drop bucket` and `alter bucket` through any member.** At version 7 only the member that
  holds the bucket's declaration runs them.
- **Removing old log**, by the retention settings and by `ring/CUT_LOG_ONCE`
  ([How long the log is kept](replication.md#how-long-the-log-is-kept)). At version 7 the log only grows.
- **The checksummed log header and ring directory format 16.** The directory stays at format 15,
  which 1.3 reads, until the finalize.

A new 1.4 cluster starts at version 8, with nothing to finalize.

## Before you start

- Take a copy of every node's data directory while the node is stopped
  (see [Backup and restore](backup-restore.md)).
- Upgrade every node to the new build, one at a time. After each, run `status` on it and wait
  until its `Catch-up:` line shows `0 pairs behind` before you stop the next. Which builds can mix, and for which releases an upgrade
  one node at a time is available, is in [Compatibility and versions](compatibility.md); when a
  release does not say that its directory opens in place, stop every node and upgrade them
  together.
- Run `status upgrade` and `finalize to <n>` as a user who holds the roles below.

| Statement | Role it needs |
|---|---|
| `status upgrade` | `cluster-manager` on all databases (`cluster-manager@*`) |
| `finalize to <n>` | `root` on all databases (`root@*`) |

## See what every member can run

```
status upgrade
```

```
Cluster version: 7 (1.3). Newest version a member can run: 8.
  NODE  BUILD  VERSIONS  READY
  n3    1.3.4  7-7       no: runs versions up to 7
  n4    -      -         no: did not answer (connection refused)
  n1    1.4.0  7-8       yes
  n2    1.4.0  7-8       yes
2 of 4 members can run version 8. Version 8 stays off until every member can and you run 'finalize to 8'.
```

`BUILD` is the version `hoarddb-server -v` prints, so a build from source shows its own.
Members that cannot run the newest version, and members that did not answer, are listed first.
A member that did not answer shows `-` for its build and versions and says why. When more than 64
members would be listed, the line `(<k> more members not shown)` says how many are left out.

If every member runs a build at the version the cluster runs, the answer is one line:
`Cluster version: 7 (1.3). No member runs a build above version 7, so there is nothing to finalize.`
If members run different newest versions, a line `Version <m> can be finalized now: run 'finalize to <m>'.`
names the highest version every member can run.

## Turn the version on

```
finalize to 8
```

```
OK  the cluster now runs version 8. Features of version 8 are on, and a member on a build that cannot run it is refused by every other member.
Finalize cannot be undone: the way back is the copy of every data directory you took before the upgrade.
```

Any member can take the statement. The leader checks every member again before it commits, so a member
that went down or was downgraded since your `status upgrade` stops it.

## When finalize refuses

A refusal changes nothing. Each says what to run next.

| The line starts | It means | What to do |
|---|---|---|
| `cannot finalize to version <n>: node <id> runs build <build>, which supports cluster versions <min> to <max>` | A member's build cannot run `n` | Upgrade that node, then run `finalize to <n>` again |
| `cannot finalize to version <n>: node <id> did not answer (<cause>)` | A member did not answer, so the cluster cannot tell whether it can run `n`; a member that is gone blocks a finalize | Start the node or fix the network to it, or bring it back with `replace-node <id> --with <id>@<addr> --key-id <key id>` if it is gone for good |
| `cannot finalize while node <id> is joining` (or `leaving`) | A membership change is in progress | Wait until `nodes` shows it active (or gone), then run it again |
| `the cluster already runs version <V>; nothing to finalize` | The cluster is at or past `n` | Nothing to do; `status upgrade` shows what each member can run |
| `cannot finalize to version <n>: the cluster runs version <V>, and ...` | `n` is above what every member can run | Run `status upgrade` and finalize to the version it names |
| `the members changed while finalize checked them` or `the cluster moved to version <V> while finalize checked it` | The cluster changed during the check | Run `status upgrade`, then `finalize to <n>` again |
| `finalize to version <n> was sent, but the leader changed before this node saw it commit` | The outcome is not known | Run `status`: if the cluster version is still the old one, run `finalize to <n>` again; repeating it is safe |

A newer CLI against a node that predates these statements prints
`this node does not know the statement '<statement>': it runs a build older than this CLI.`
Upgrade the node to the CLI's release and run it again.

## Going back

- **Before you finalize**, a member upgraded under a rolling release can be started on the older build
  again on its own directory: the directory keeps the older release's format until the cluster version moves.
  This holds for releases that offer a rolling upgrade; for any other, take the copy first and go back to it.
- **After you finalize** there is no per-node rollback; the way back is the copy of every data directory you took before the upgrade,
  restored on every node, or a dump taken before it. Writes made after the finalize are lost.
