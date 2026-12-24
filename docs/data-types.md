# Data types

A field of a bucket is either a **store** (a queue, a stack, a map, a file store; see [Store types](store-types.md)) or a **scalar**: one value per document, such as a name, a count or a date. This page is the scalar types. You declare one when you create the bucket:

```text
[h]oardDB [app]> create bucket Event { Title string, Seats int, Price decimal, Starts datetime, Ref uuid, Tags array, Venue object, Open bool }
OK  created bucket app.Event (8 fields)
Fields: Title string, Seats int, Price decimal, Starts datetime, Ref uuid, Tags array, Venue object, Open bool
```

Documents are stored as BSON, so the types are BSON's. `describe bucket Event` lists each field with its type.

## The types

| Type | Meant to hold | Write it as |
|------|-------|-------------|
| `string` | UTF-8 text | `"Launch"` |
| `int32` | a whole number that fits in 32 bits | `5`, or `{$numberInt: "5"}` |
| `int` | a whole number that fits in 64 bits | `120`, or `{$numberLong: "9007199254740993"}` |
| `double` | a 64-bit floating point number | `1.5`, or `{$numberDouble: "2.5"}` |
| `decimal` | an exact decimal, for money | `{$numberDecimal: "19.99"}` |
| `number` | any of the four numeric types above | any of the forms above |
| `bool` | true or false | `true` |
| `datetime` | a moment in time, to the millisecond | `{$date: "2026-12-01T18:30:00Z"}`, or milliseconds since 1970: `{$date: 1730628000000}` |
| `bsontimestamp` | BSON's internal timestamp: a count of seconds and an ordinal inside that second | `{$timestamp: {t: 1, i: 1}}` |
| `binary` | raw bytes | `{$binary: {base64: "aGk=", subType: "00"}}` |
| `uuid` | a 16-byte universally unique identifier | `{$uuid: "0192a3b4-c5d6-7890-abcd-ef1234567890"}` |
| `objectid` | a 12-byte object id | `{$oid: "507f1f77bcf86cd799439011"}` |
| `object` | a nested document | `{City: "Tirana", Room: 2}` |
| `array` | a list of values of any type | `["talk", "free"]` |
| `regex` | a regular expression | `{$regularExpression: {pattern: "a", options: "i"}}` |
| `null` | no value | `null` |
| `any` | any of the types above | any of the forms above |

The forms in braces with a `$` are Extended JSON: they are how a value that JSON has no word for is written. A date, a uuid, a decimal, an object id, bytes and a regular expression have no plain literal, so write them in these forms. A plain `"2026-12-01T18:30:00Z"` is a string, not a date.

A document reads back as you wrote it:

```text
[h]oardDB [app]> db.Event.insert({_id_: "e1", Title: "Launch", Seats: 120, Price: {$numberDecimal: "19.99"}, Starts: {$date: "2026-12-01T18:30:00Z"}, Ref: {$uuid: "0192a3b4-c5d6-7890-abcd-ef1234567890"}, Tags: ["talk", "free"], Venue: {City: "Tirana", Room: 2}, Open: true})
OK  id=e1
[h]oardDB [app]> db.Event["e1"].get()
{"Open": true, "Price": {"$numberDecimal":"19.99"}, "Ref": {"$uuid":"0192a3b4-c5d6-7890-abcd-ef1234567890"}, "Seats": 120, "Starts": "2026-12-01T18:30:00Z", "Tags": ["talk","free"], "Title": "Launch", "Venue": {"City":"Tirana","Room":2}, "_id_": "e1"}
```

Keys print in sorted order. A `datetime` prints as its text; start the client with `-extjson` to print it as `{"$date": ...}`, so a script can tell it from a string. A whole number above 9223372036854775807 is stored as a `double`, so it loses precision; write it as a string, or as a `decimal`, if you need every digit.

## The type is checked on write

A write of a value that the declared type does not take is refused, and nothing is written. A field declared `int` does not hold a string:

```text
[h]oardDB [app]> db.Event.insert({_id_: "e2", Seats: "many"})
CLI error: FIELD_TYPE: Field "Seats" in bucket "Event" (database "app") is declared int, but this document's Seats is a string, so the document was not written. Send Seats as int, for example {Seats: 36}; or declare a field that takes any value: 'alter bucket Event in app { add <NewField> any }'
```

The message never repeats the value, only its type. The check covers `insert`, `upsert`, and the `set`, `min` and `max` of an update, from the CLI and from every driver. These rules decide what a type takes:

- **Null and a missing field are always accepted.** A declared field is optional; `{Seats: null}` is stored, and a document with no `Seats` is stored.
- **A whole number fits `int`, `int32`, `double` and `number`, within limits.** `int` takes 32-bit and 64-bit integers. `int32` takes a 64-bit integer only when it fits in 32 bits. `double` takes an integer only up to 2^53 in magnitude, where every integer is held exactly.
- **A double is never an integer**, even a whole one such as `36.0`: send `36`.
- **`decimal` takes a decimal only**: write `{$numberDecimal: "10"}`, not `10`.
- **`number` takes any of the four numeric types**, and `any` takes any value.
- **`uuid` is a 16-byte binary of subtype 4.** A string such as `"0192a3b4-..."` is a string, not a uuid; write `{$uuid: "..."}`.
- **`array` and `object` check the kind of value only.** What is inside them is not declared.
- **`inc`, `mul`, `push` and `addToSet` are not checked against the field's type, and this is a known gap.** On a field that holds no value yet, `inc` and `mul` write a number and `push` and `addToSet` write an array, whatever the field declares, and the update is accepted: `inc` on an absent `string` field leaves the number. A field that already holds a value is protected: these operators refuse a value that is not a number (`inc`, `mul`) or not an array (`push`, `addToSet`), and nothing is written. A number is the exception: on an `int` field, `inc` or `mul` by a double leaves a double, and on an `int32` field `inc` by a larger integer leaves a 64-bit one. To write a field's own type, use `set`, which is checked.

There is no `required` modifier and no mode that turns the check off. What the server also refuses is a field name the bucket does not declare, with the list of the names it does:

```text
[h]oardDB [app]> db.Event.insert({_id_: "e3", Capacity: 10})
CLI error: FIELD_TYPE: bucket app.Event declares no field "Capacity". Its scalar fields are: Title string, Seats int, Price decimal, Starts datetime, Ref uuid, Tags array, Venue object, Open bool. Check the spelling; the document id is the id argument, not a field
```

## Spelling

A type word is spelled exactly as in the table, in lower case. Other spellings are refused, and the refusal names the word to use:

```text
[h]oardDB [app]> create bucket Z { A integer }
CLI error: PARSE_ERROR: "integer" is not a type word here: the catalog records one spelling, and it is "int" ('A int') (character 21). ...
```

`integer` and `int64` are `int`, `float` is `double`, `boolean` is `bool`, and `date` and `timestamp` are `datetime`. A word that is not a type at all is refused with the full list. A field is declared once: naming it twice is refused.

## Reading the documents a list points at

A hash store or a B+Tree store often holds ids of another bucket: a room's `Members` are the ids of users. Reading them one by one is the loop every application writes. `expand` makes the node do it, in one call and one round trip.

Declare the reference once and `expand` needs no argument. The bucket it names must exist first:

```text
[h]oardDB [app]> create bucket User { Name string }
OK  created bucket app.User (1 fields)
Fields: Name string
[h]oardDB [app]> create bucket Room { Name string, Members hashStore of User }
OK  created bucket app.Room (2 fields)
Fields: Name string, Members hashStore of User
[h]oardDB [app]> create bucket Message { Author string of User, Text string }
OK  created bucket app.Message (2 fields)
Fields: Author string of User, Text string
[h]oardDB [app]> db.User.insert({_id_: "ada", Name: "Ada"})
OK  id=ada
[h]oardDB [app]> db.Room.insert({_id_: "general", Name: "General"})
OK  id=general
[h]oardDB [app]> db.Room["general"].Members.put("ada", {since: 2024})
OK  put "ada": Members now holds 1 element
[h]oardDB [app]> db.Message.insert({_id_: "m1", Author: "ada", Text: "hello"})
OK  id=m1
```

Then:

```text
[h]oardDB [app]> db.Room["general"].Members.list({expand: true})
ada  {"since": 2024}
  Members -> {"Name": "Ada", "_id_": "ada"}
served: owner
[h]oardDB [app]> db.Message.list({expand: {Author: true}, limit: 20})
{"Author": "ada", "Text": "hello", "_id_": "m1"}
  Author -> {"Name": "Ada", "_id_": "ada"}
served: owner
[h]oardDB [app]> db.Message["m1"].get({expand: {Author: true}})
{"Author": "ada", "Text": "hello", "_id_": "m1"}
  Author -> {"Name": "Ada", "_id_": "ada"}
```

Each row prints, and under it the far document, or `(not found)` when that document is gone. A reference you did not declare takes the bucket's name: `expand: {Author: "User"}` or `expand: "User"` on a store (and `"ref.User"` for another database). `{bucket: "User", fields: ["Name"]}` returns only the fields you name, which keeps wide profiles out of the page.

- **Cost.** One read per distinct id on the page, grouped by the node that holds each one, never a scan. A page of 100 messages by 7 authors reads 7 documents. A call expands at most 8 fields and one level: the far document's own references come back as plain ids.
- **Ids are text.** A field declared `of` holds the target's `_id_`, which is a string, so only `string` fields and hash or B+Tree stores can be declared `of`. A write that sends a number to such a field is refused. Whether the document exists is not checked at write time: a dangling id reads back as `(not found)`.
- **`where`.** `where: {Name: "Ada"}` keeps only the rows whose far document matches, from the page already read. It is not an index: the page may come back short with `more` still true.
- **`local: true`.** Lets a copy of the far document on the node you are connected to answer, when that copy is ready. The reply says `served: local` or `served: owner`. A copy can lag the owner by the replication delay.
- **Down nodes.** If a node that holds one of the documents cannot be reached, the whole call fails and says which. A page with some rows silently unexpanded would look complete.

## Changing a type

A field's type never changes. `alter bucket` adds a field or drops one (`alter bucket Event { add Email string }`). To change a type, add a field of the type you want, copy the values across, and drop the old field.

## Not written the way you might expect

- There is no `now()` and no `ISODate(...)`: a statement that uses either is refused as "not a value". Write the date as `{$date: ...}`.
- `_id_` is not a declared field. It is the document's id and is always there; it must be valid UTF-8 text of at most 1,021 bytes (it encodes to at most 1,024 bytes), and one write's values stay under 16 MiB less 64 KiB (about 15.9 MiB) ([Limits](limits.md)); see [Getting started](getting-started.md).
- A store is not a scalar. `Photos lifoStore` declares a stack that belongs to each document, and it holds elements, not a value: see [Store types](store-types.md).
