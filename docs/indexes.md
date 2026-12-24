# Indexes

hoardDB keeps no indexes. `db.User.list({filter: …})` reads every document of
the bucket that the node you are connected to holds (on a cluster that is part of the bucket,
see [Limitations](limitations.md)), and an `index` clause in `create bucket` or `alter bucket` is
refused, so a filtered list costs more as the bucket grows.

A read by `_id_` does not: `db.User["ada"].get()` goes to the node that owns
that document.

For a lookup by some other value, give that value its own bucket, keyed by the
value, and keep the first bucket's `_id_` in it:

```text
create bucket UserByEmail { UserId string }
db.UserByEmail.insert({_id_: "ada@example.com", UserId: "ada"})
db.UserByEmail["ada@example.com"].get()
```

Your program writes both documents. hoardDB does not keep them in step: update
both when the email changes, and delete both when the user goes.

A document, or the elements of a queue field, can also leave at a time you
choose: [Store types](store-types.md#documents-and-queue-elements-that-expire)
has `expire at`.

To read a referenced document across buckets without scanning, declare a
reference field with `of` and use `expand` and `where` on `get` and `list`
([Data types](data-types.md#reading-the-documents-a-list-points-at)).
