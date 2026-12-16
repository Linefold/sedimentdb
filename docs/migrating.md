# Migrating to sedimentdb

This guide moves an existing browser app's data into sedimentdb: from raw IndexedDB, Dexie, localForage, PouchDB,
SQLite in WebAssembly (sql.js, `@sqlite.org/sqlite-wasm`) or a server export. It maps the concepts you already use, gives
a complete recipe per source, and covers a cutover that keeps the old store as a fallback until you trust the new one.

The helpers live in a subpath of the package and have no dependencies:

```ts
import { importDocuments, importFromIndexedDB, fromNDJSON, inferSchema } from "sedimentdb/migrate";
```

| Helper | What it does |
|---|---|
| `importDocuments(db, index, source, options)` | Writes documents from an array, an iterable or an async iterable in batches (default 1,000). `transform` reshapes or skips records, `key` names the key, `onProgress` reports, `signal` aborts. Returns `{ imported, skipped, ms }`. |
| `importFromIndexedDB(db, index, { database, store, ... })` | Streams an IndexedDB object store, a batch at a time (`getAll` / `getAllKeys` over key ranges). Opens the source read-only and never changes it. |
| `fromNDJSON(stream)` | Turns a byte stream of newline-delimited JSON (a `fetch` body) into documents for `importDocuments`. |
| `inferSchema(samples, { key })` | Suggests a schema from sample documents, with a note explaining every choice. |

## Why and when to migrate

Move when your app has outgrown what an IndexedDB wrapper does well:

- **Queries that combine filters and sorts.** In IndexedDB every combination you query (team + status sorted by
  date) needs its own compound index, designed up front, and anything else becomes a JavaScript filter over a cursor.
  In sedimentdb you declare which fields are indexed and combine `eq`, `in`, `range`, `exists`, `text` with
  `and` / `or` / `not`, sorted by any field declared `sort`.
- **Full-text search.** No more multiEntry "words" indexes: a `text` field is tokenized and ranked with BM25.
- **Counts and aggregates** (`count`, `sum`, `avg`, `min`, `max`, grouped by values, array elements or date buckets)
  without reading every record into JavaScript.
- **A lot of data.** Queries run in a worker, so a large result does not block the page.

Stay where you are when:

- your data is a handful of settings (`localStorage` or a single IndexedDB record is fine);
- you mostly store binary data (Blobs, images, files). sedimentdb stores JSON documents; keep files in OPFS, the Cache
  API or IndexedDB and store their names in sedimentdb;
- you must support browsers without the Origin Private File System and `createSyncAccessHandle()` in workers.

## Concepts, side by side

| IndexedDB / Dexie | sedimentdb |
|---|---|
| database | database: `open(name, schema)` |
| object store / Dexie table | index (a named collection of documents in the schema) |
| `keyPath` / out-of-line key / `++id` | the document key, one of `uuid`, `u64` or `string`, given on every write; filter or sort on it as `_key` |
| compound primary key `[a+b]` | a `string` key; `importFromIndexedDB` turns array keys into JSON text, or pass a `key` function |
| index on a property | a declared field: strings get a keyword index unless `index: false`; add `range: true` / `sort: true` per field |
| compound index `[team+status+updatedAt]` | nothing to declare: `and` of `eq` filters plus `sort` on any `sort: true` field |
| `multiEntry` index | a field that holds an array: `eq` / `in` match any element, `unnest` groups by elements |
| `IDBKeyRange.bound(a, b)`, `.lowerBound`, `.upperBound` | `{ type: "range", field, gte / gt, lte / lt }` on a field declared `range: true` |
| cursor, `openCursor(null, "prev")` | `query` with `sort` (`asc` / `desc`) and `limit`; continue with `after: page.cursor`; `db.scan()` to read everything |
| `get`, `getAll`, `count` | `db.get`, `db.getMany`, `db.scan`, `db.count` |
| `put` / `add`, `delete`, `clear` | `db.write([{ type: "upsert" \| "delete" \| "clear", ... }])` |
| readwrite transaction | `db.transaction()`: snapshot reads, staged writes, conflicts detected at commit |
| `onupgradeneeded` / Dexie `version(n).stores(...)` | the `schema` passed to `open`; a different schema is a new database (see [Schema changes](#schema-changes)) |
| any structured-clone value | JSON: `Date` becomes ISO 8601 text on import; Blobs, Maps and typed arrays must be converted in `transform` |

Two differences to keep in mind:

- **Only declared fields are checked and queryable.** Undeclared fields are stored and returned with the document, but a
  filter or sort on them is an error. Declare a field to query it.
- **A cursor belongs to one snapshot.** `page.cursor` stops working once anything is written to the database (the error
  says the cursor is stale). To walk a whole index while writes may happen, use `db.scan()`, which pages inside one
  read-only transaction, or run the paged queries in your own `db.transaction({ mode: "readonly" })`.

## Step 1: a schema

Write it by hand, or start from a suggestion made from your real records:

```ts
import { inferSchema } from "sedimentdb/migrate";

// A sample: the first 1,000 records of the old store (Dexie: await db.issues.limit(1000).toArray()).
const { schema, notes } = inferSchema(sample, { key: "id" });
console.log(JSON.stringify(schema, null, 2));
console.log(notes.join("\n"));
```

`inferSchema` reads every sample and picks, per field:

- the type: `string`, `uuid`, `boolean`, `i64` (integers), `f64` (fractions), `datetime` (ISO 8601 text or `Date`
  objects; integers named like a time in the range of Unix seconds or milliseconds, flagged to check), arrays of any
  of these, and nested objects (`type: "object", index: false`);
- `nullable: true` when it saw `null`;
- a conservative index: `text` for free text (three or more words on average, or long values), a keyword index for
  strings with few distinct values (team, status, assignee), `range` + `sort` for numbers and dates, and `index: false`
  for short text with many distinct values (URLs, emails) that you probably do not filter on.

Fields it cannot decide (mixed types, arrays of objects, only nulls) are left out with a note; they are still stored.
The key field is left out of `fields` (you reach it as `_key`). **It is a starting point: read the notes and edit the
schema** (add `sort: true` where you order lists, drop indexes you never filter on) before you ship it, because
changing a schema later means copying into a new database.

For the issue-tracker records used in this repository's benchmarks it suggests:

```ts
const schema = {
  issues: {
    key: { type: "uuid" },
    fields: {
      title: { type: "string", index: { type: "text", analyzer: "standard" } },
      description: { type: "string", index: { type: "text", analyzer: "standard" } },
      team: { type: "string", index: { type: "keyword" } },
      status: { type: "string", index: { type: "keyword" } },
      priority: { type: "i64", index: { range: true, sort: true } },
      assignee: { type: "string", index: { type: "keyword" }, nullable: true },
      labels: { type: "string", index: { type: "keyword" } },
      estimate: { type: "i64", index: { range: true, sort: true }, nullable: true },
      createdAt: { type: "datetime", format: "iso8601", index: { range: true, sort: true } },
      updatedAt: { type: "datetime", format: "iso8601", index: { range: true, sort: true } },
      comments: { type: "i64", index: { range: true, sort: true } },
    },
  },
} as const;
```

## Step 2: import

Every recipe below ends in `importDocuments` or `importFromIndexedDB`. What they share:

- **Batches.** 1,000 documents per write by default (`batchSize`, 1 to 100,000). A batch over the write size limit is
  split in halves until it fits. While one batch is written the next is read.
- **Idempotent.** Each document is an upsert under its key, so an import can be run again after an error or an abort
  without duplicating anything. Batches already committed stay committed.
- **`transform(record)`** returns the document to store, or `null` to skip the record (counted in `skipped`).
  Returning `undefined` is an error, so a forgotten `return` does not silently skip everything. Write `transform`
  before `key` in the options so TypeScript infers the document type from it.
- **`key`** is a field name of the transformed document (`"id"`) or a function `(document, record) => key`.
  `importFromIndexedDB` defaults to the record's primary key.
- **JSON only.** `Date` values become ISO 8601 text and `undefined` properties are dropped. Anything else JSON cannot
  hold (Blob, Map, Set, typed arrays, bigint, `NaN`, class instances) is an error naming the record and the field:
  convert it in `transform`. A document above 8 MiB needs `open(name, schema, { uploadLargeDocuments: true })`.
- **Errors name the record.** An invalid document fails the import with
  `Record 1234 (key "…"): Field "priority" has an invalid value`; fix it in `transform` and run the import again.
- **Progress and abort.** `onProgress({ imported, skipped, total, ms })` runs after each committed batch and once at
  the end; `total` is known for arrays and IndexedDB stores. `signal` stops between batches with the signal's reason.

```ts
const ac = new AbortController();
cancelButton.onclick = () => ac.abort();
const result = await importFromIndexedDB(db, "issues", {
  database: "tracker", store: "issues", signal: ac.signal,
  onProgress: ({ imported, total }) => (bar.value = imported / (total ?? imported)),
});
console.log(`${result.imported} imported, ${result.skipped} skipped in ${Math.round(result.ms)} ms`);
```

### Raw IndexedDB

```ts
import { open } from "sedimentdb";
import { importFromIndexedDB } from "sedimentdb/migrate";

const db = await open("tracker", schema);
await importFromIndexedDB(db, "issues", { database: "tracker-idb", store: "issues" });
```

The source is opened without a version (so no upgrade runs), read in key order one short read-only transaction per
batch, and closed at the end. If it does not exist it is not created: the import fails with a `NotFoundError`. The
connection closes itself if your app later upgrades that database, so it never blocks your own code. You can also
pass an open `IDBDatabase` as `database`; it is left open.

Records keep their shape. Out-of-line keys and keyPath keys both come from the primary key; pass `key` to choose
another field, and `transform` to rename or drop fields:

```ts
await importFromIndexedDB(db, "issues", {
  database: "tracker-idb", store: "issues",
  transform: ({ _localOnly, ...issue }) => (issue.deleted ? null : issue),
  key: "id",
});
```

### Dexie

Dexie keeps each table in an IndexedDB object store of the same name, in a database named like your `Dexie`
instance, so the IndexedDB import reads it directly; Dexie does not need to be loaded.

```ts
// Before: const old = new Dexie("FriendsDB"); old.version(1).stores({ friends: "++id, name, age, [name+age], *tags" });
const db = await open("friends", {
  friends: {
    key: { type: "u64" },                                   // ++id: auto-incremented numbers
    fields: {
      name: { type: "string", index: { type: "keyword", sort: true } },
      age: { type: "i64", index: { range: true, sort: true } },
      email: { type: "string", index: false },
      tags: { type: "string" },                              // *tags: an array field
    },
  },
});
await importFromIndexedDB(db, "friends", { database: "FriendsDB", store: "friends" });
```

With Dexie already open, pass `old.backendDB()` as `database`. A table with a compound primary key (`[a+b]`) gives
JSON text keys such as `'["ENG",42]'` (use a `string` key), or pass `key: d => \`${d.a}/${d.b}\``.

### localForage

localForage's IndexedDB driver keeps values under string keys in the database `localforage`, store `keyvaluepairs`
(or the `name` / `storeName` you configured). Values can be anything, so wrap the ones that are not objects:

```ts
const db = await open("app", {
  kv: { key: { type: "string" }, fields: { done: { type: "boolean" } } },
});
await importFromIndexedDB(db, "kv", {
  database: "localforage", store: "keyvaluepairs",
  transform: v => (typeof v === "object" && v !== null ? v : { value: v }),
});
await db.get("kv", "settings:theme"); // { value: "dark" }
```

If your keys follow a pattern (`todo:1`, `settings:theme`), split them into several indexes with one import each:
`importFromIndexedDB` passes the primary key to `transform` as its second argument.

```ts
await importFromIndexedDB(db, "todos", {
  database: "localforage", store: "keyvaluepairs",
  transform: (value, key) => (String(key).startsWith("todo:") ? value : null),
});
```

### PouchDB

Page through `allDocs` with `startkey` and skip design documents. Revisions (`_rev`) and attachments stay behind:

```ts
async function* pouchDocs(pouch: PouchDB.Database, pageSize = 1000) {
  let startkey: string | undefined;
  for (;;) {
    const page = await pouch.allDocs({ include_docs: true, limit: pageSize, ...(startkey === undefined ? {} : { startkey, skip: 1 }) });
    for (const row of page.rows) yield row.doc!;
    if (page.rows.length < pageSize) return;
    startkey = page.rows[page.rows.length - 1]!.id;
  }
}

await importDocuments(db, "notes", pouchDocs(pouch), {
  transform: ({ _id, _rev, _attachments, ...doc }) => (_id.startsWith("_design/") ? null : { id: _id, ...doc }),
  key: "id",
});
```

### SQLite in WebAssembly (sql.js, @sqlite.org/sqlite-wasm)

Rows become documents. Page by `rowid` (or your primary key) so the table is never loaded at once, and convert what
SQLite cannot type: booleans stored as `0` / `1`, JSON in text columns, dates as text or numbers.

```ts
// sql.js: a prepared statement steps row by row, so a plain generator streams the table.
function* rows(sqlite: import("sql.js").Database) {
  const stmt = sqlite.prepare("SELECT * FROM issues");
  try { while (stmt.step()) yield stmt.getAsObject(); } finally { stmt.free(); }
}

// @sqlite.org/sqlite-wasm (oo1 API): a page of objects at a time.
async function* rowsWasm(sqlite: { selectObjects(sql: string, bind?: unknown[]): Record<string, unknown>[] }) {
  for (let after = 0; ;) {
    const page = sqlite.selectObjects("SELECT rowid AS _rowid, * FROM issues WHERE rowid > ? ORDER BY rowid LIMIT 1000", [after]);
    for (const { _rowid, ...row } of page) yield row;
    if (page.length < 1000) return;
    after = page[page.length - 1]!._rowid as number;
  }
}

await importDocuments(db, "issues", rows(sqlite), {
  transform: r => ({
    ...r,
    archived: r.archived === 1,                       // INTEGER 0/1 → boolean
    labels: JSON.parse((r.labels as string) ?? "[]"), // a JSON text column → an array field
  }),
  key: "id",
});
```

A joined table (labels in their own table) is easiest to fold in with SQL (`json_group_array`) so that each row
already is the whole document.

### A server snapshot (NDJSON)

To bootstrap a new device, or a first run, stream an export from your server: one JSON document per line, read while
it downloads, never held in memory as a whole.

```ts
const res = await fetch("/api/export/issues.ndjson");
if (!res.ok || !res.body) throw new Error(`export failed: ${res.status}`);
await importDocuments(db, "issues", fromNDJSON(res.body), { key: "id" });
```

Blank lines are skipped, `\r\n` line ends work, and a bad line fails with its line number. A compressed export
decompresses on the way: `fromNDJSON(res.body.pipeThrough(new DecompressionStream("gzip")))`. If the import stops
early (error or abort), the download is cancelled.

## Step 3: switch over safely

Keep the old store until the new one has proved itself:

1. **Import** in the background on first run of the new version, with progress if it is large.
2. **Dual-write.** From the moment the import starts, every write goes to both stores (old first, it is still the
   source of truth). An import is a set of upserts, so writes that race with it are simply written again.
3. **Verify** the counts (and, if you like, a sample of documents) match.
4. **Flip a flag** that sends reads to sedimentdb. Keep dual-writing for a release or two, so turning the flag off is
   a rollback with no data loss.
5. **Delete** the old store in a later release, once nobody needs the rollback.

```ts
const MIGRATED = "issues-in-sedimentdb";

export async function migrate(db: Database) {
  if (localStorage.getItem(MIGRATED)) return;
  await importFromIndexedDB(db, "issues", { database: "tracker-idb", store: "issues" });
  const old = await new Promise<number>((resolve, reject) => {
    const r = indexedDB.open("tracker-idb");
    r.onerror = () => reject(r.error);
    r.onsuccess = () => {
      const c = r.result.transaction("issues").objectStore("issues").count();
      c.onsuccess = () => { resolve(c.result); r.result.close(); };
      c.onerror = () => reject(c.error);
    };
  });
  const now = await db.count("issues");
  if (now !== old) throw new Error(`migration incomplete: ${now} of ${old}`);
  localStorage.setItem(MIGRATED, String(Date.now()));
}

export async function saveIssue(db: Database, issue: Issue) {
  await oldStore.put(issue);                                   // still written while the flag can be turned off
  await db.write([{ type: "upsert", index: "issues", key: issue.id, document: issue }]);
}

// Later release, once the flag has been on everywhere: indexedDB.deleteDatabase("tracker-idb").
```

If the import fails half way (quota, a bad record), leave the flag off: the app keeps working on the old store, and the
next start runs the import again.

## Translating queries

The schema here is the one from Step 1. Text filters need a `text` field, `range` needs `range: true`, `sort` needs
`sort: true`; `eq` / `in` work on any indexed non-text field.

```ts
import { asc, desc, count } from "sedimentdb";
```

| Before (Dexie) | After (sedimentdb) |
|---|---|
| `db.issues.get(id)` | `db.get("issues", id)` |
| `db.issues.bulkGet(ids)` | `db.getMany("issues", ids)` |
| `db.issues.where("team").equals("ENG").count()` | `db.count("issues", { type: "eq", field: "team", value: "ENG" })` |
| `db.issues.where("labels").anyOf(["bug", "perf"])` | `where: { type: "in", field: "labels", values: ["bug", "perf"] }` |
| `db.issues.where("updatedAt").between(a, b)` | `where: { type: "range", field: "updatedAt", gte: a, lt: b }` |
| `db.issues.where("priority").above(2)` | `where: { type: "range", field: "priority", gt: 2 }` |
| `db.issues.filter(i => i.assignee === null)` | `where: { type: "not", clause: { type: "exists", field: "assignee" } }` |
| `.reverse().sortBy("updatedAt")` | `sort: [desc("updatedAt")]` |
| `.offset(50).limit(50)` | `limit: 50, after: previous.page.cursor` |
| words index + `startsWithAnyOf(words)` | `where: { type: "text", field: "title", query: "login crash" }` (ranked by BM25) |

The page query from the benchmarks, a compound index in Dexie:

```ts
// Before: a [team+status+updatedAt] index, one query per status, merged in JavaScript.
const rows = await old.issues
  .where("[team+status+updatedAt]")
  .between(["ENG", "todo", Dexie.minKey], ["ENG", "todo", Dexie.maxKey])
  .reverse()
  .limit(50)
  .toArray();

// After: any combination, no compound index.
const page = await db.query({
  from: "issues",
  where: { type: "and", clauses: [
    { type: "eq", field: "team", value: "ENG" },
    { type: "in", field: "status", values: ["todo", "in_progress"] },
  ] },
  sort: [desc("updatedAt")],
  limit: 50,
  total: true,
});
page.hits;          // [{ key, document }]
page.total;         // every match, not just this page
page.page.cursor;   // pass as `after` for the next 50 (until the next write)
```

The same query with the builder:

```ts
const page = await db.query().from("issues")
  .where({ type: "eq", field: "team", value: "ENG" })
  .where({ type: "in", field: "status", values: ["todo", "in_progress"] })
  .sort(desc("updatedAt")).limit(50);
```

A count per status, which in IndexedDB means a cursor over every record:

```ts
const { groups } = await db.query({
  from: "issues",
  where: { type: "eq", field: "team", value: "ENG" },
  select: { status: "status", issues: count("*") },
  groupBy: ["status"],
});
// [{ status: "backlog", issues: 41 }, { status: "done", issues: 97 }, ...]
```

Raw IndexedDB translates the same way:

| Before (IndexedDB) | After (sedimentdb) |
|---|---|
| `store.index("updatedAt").openCursor(IDBKeyRange.lowerBound(t), "prev")` | `db.query({ from: "issues", where: { type: "range", field: "updatedAt", gte: t }, sort: [desc("updatedAt")] })` |
| `store.getAll()` | `for await (const { key, document } of db.scan("issues")) …` |
| `store.put(doc)` | `db.write([{ type: "upsert", index: "issues", key: doc.id, document: doc }])` |
| `store.delete(id)` | `db.write([{ type: "delete", index: "issues", key: id }])` |
| `store.clear()` | `db.write([{ type: "clear", index: "issues" }])` |
| a readwrite transaction that reads then writes | `const tx = await db.transaction(); const doc = await tx.get("issues", id); await tx.write([...]); await tx.commit();` |

## Schema changes

`open(name, schema)` with a schema different from the stored one fails with `SCHEMA_MISMATCH`. Where IndexedDB runs
`onupgradeneeded`, version the database name instead and copy: `db.scan` yields every document of an index from one
snapshot, and `importDocuments` takes it as a source.

```ts
import { open, removeDatabase } from "sedimentdb";
import { importDocuments } from "sedimentdb/migrate";

const v2 = await open("tracker-v2", schemaV2);
if (localStorage.getItem("schema") !== "2") {
  const v1 = await open("tracker-v1", schemaV1);
  await importDocuments(v2, "issues", v1.scan("issues"), {
    transform: hit => ({ assignee: null, ...(hit.document as Issue) }), // reshape here if the new schema needs it
    key: (_doc, hit) => hit.key,
  });
  await v1.close();
  localStorage.setItem("schema", "2");
  await removeDatabase("tracker-v1");
}
```

Adding a whole new index (collection) to an existing database does not need a copy: `db.unsafeCreateIndex(name, def)`
creates it in place. From then on, open the database with a schema that includes it.
