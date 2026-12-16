# Use cases

sedimentdb is a document database that runs inside one browser origin. It is for apps that keep a real amount of
structured data on the device and need to ask it questions: filter and sort it, page through it, search its text, count
and sum it. Its engine runs in a worker, so a query does not block the page. The data persists in the Origin Private
File System.

This guide covers who it suits, what the data and queries look like in each case, a minimal schema and query using the
real API, and what to watch for. It ends with the cases where you should use something else.

- [What you get, in one paragraph](#what-you-get-in-one-paragraph)
- [Sizing today](#sizing-today)
- [Local-first and sync-engine apps](#local-first-and-sync-engine-apps)
- [Email, chat and inbox clients](#email-chat-and-inbox-clients)
- [Notes, docs and knowledge bases](#notes-docs-and-knowledge-bases)
- [Offline-first field apps and PWAs](#offline-first-field-apps-and-pwas)
- [Catalogs and faceted browsing](#catalogs-and-faceted-browsing)
- [Local analytics, dashboards, log and trace viewers](#local-analytics-dashboards-log-and-trace-viewers)
- [Devtools and browser extensions](#devtools-and-browser-extensions)
- [AI apps](#ai-apps)
- [Games and saved state](#games-and-saved-state)
- [When not to use sedimentdb](#when-not-to-use-sedimentdb)
- [API reminders](#api-reminders)

## What you get, in one paragraph

You declare a schema of indexes (collections) and fields. Field types are `string`, `boolean`, `i64`, `u64`, `f64`,
`datetime` and `object`. A field can carry a keyword index (`eq`, `in`, optional `range` and `sort`), a text index
(`text`, BM25-ranked), or no index. A query combines `eq`, `in`, `range`, `exists` and `text` with `and` / `or` /
`not`, sorts on several fields, returns a page and a cursor, and can include the total. A query whose `select` is a
record of names and expressions groups instead: `count`, `sum`, `avg`, `min`, `max` by field values, by the elements of
an array (`unnest`) or by date buckets (`dateTrunc`), with `having`, `orderBy` and `limit`. Writes are batched and
durable when they resolve (`durability: "strict"`, the default). Transactions have snapshot isolation. Several tabs share
one database. Compared with plain IndexedDB, you write a query instead of choosing an index, walking a cursor and doing
the rest in JavaScript. Full-text search, ranking and aggregates come built in. Compared with a server, an answer never
leaves the device, so it works offline and costs no round trip.

## Sizing today

Measured on 2026-12-16 with 100,000 issues (20–80 word descriptions) on an Apple M3 Pro. See `BENCHMARKS.md` and
[the issue tracker example](../examples/issue-tracker/README.md#measured).

- **Queries use the indexes.** At 100,000 documents a filtered, sorted page took 0.43 ms, a count 0.09 ms, a grouped
  count 0.58 ms, a ranked text search 0.12 ms and a date range 0.12 ms (engine medians). The same operations on
  IndexedDB took from 1 ms (a page that its index already sorts) to 89 ms (a count it has to walk). In the example's UI,
  where each interaction is a page plus its counts, sedimentdb answered in 2–16 ms and IndexedDB in 42–150 ms.
- **Open early.** Opening loads every segment into the worker's memory, so it grows with the database. Show something
  while it opens, or open as the page starts.
- **Memory.** The whole database lives in the worker's memory while it is open. Plan for memory close to its size on
  disk (about 70 MB for those 100,000 issues).
- **Loading** 100,000 documents took 5.0 s (about 20,000 per second). IndexedDB took 14.3 s.

So the fit is data that is per user and per device, up to hundreds of thousands of documents, where memory and a
sub-second open are acceptable. The sections below say where a case pushes past that.

## Local-first and sync-engine apps

Issue trackers, project and task tools, CRMs, anything that loads "the workspace" once and then works from a local copy.

**Shape.** A few indexes (issues, projects, users, comments) with uuid keys. Short keyword fields (team, status,
assignee, labels as an array), numbers (priority, estimate), timestamps (createdAt, updatedAt), a title with a text
index and a body that is stored but not indexed.

**Queries that matter.** The boot query (the first screen) has to be on screen at once. Lists use `team = X and status
in (…)`, sorted by updatedAt, paged. The sidebar shows counts per status or per assignee. Search goes over titles. Opening
an item is a get by id. Sync deltas are upserts.

**Why a local engine.** The app answers from the device and syncs in the background, so a click never waits on the
network. Plain IndexedDB can store the same documents, but each list view needs its own compound index and a cursor
walk, each count needs a pass, and search needs a hand-made word index with no ranking. Here a list view is one query
and its counts are a second one, and `db.read` returns both from one snapshot in one message.

```ts
import { open, desc, count } from "sedimentdb";

const db = await open("workspace", {
  issues: {
    key: { type: "uuid" },
    fields: {
      title: { type: "string", index: { type: "text", analyzer: "standard" } },
      team: { type: "string", index: { range: true, sort: true } },
      status: { type: "string", index: { sort: true } },
      assignee: { type: "string", nullable: true },
      labels: { type: "string" },                       // an array of strings: every element is indexed
      priority: { type: "i64", index: { range: true, sort: true } },
      updatedAt: { type: "datetime", format: "iso8601", index: { range: true, sort: true } },
      body: { type: "string", index: false },
    },
  },
});

// Apply a sync delta: one write, one commit.
await db.write(delta.map(d => d.deleted
  ? { type: "delete", index: "issues", key: d.id }
  : { type: "upsert", index: "issues", key: d.id, document: d.issue }));

// One screen: the page and its counts, in one snapshot.
const where = { type: "and", clauses: [{ type: "eq", field: "team", value: "ENG" }, { type: "in", field: "status", values: ["todo", "in_progress"] }] };
const [page, perStatus] = await db.read([
  { type: "query", query: { from: "issues", where, sort: [desc("updatedAt")], limit: 50, total: true, select: ["title", "status", "priority", "updatedAt"] } },
  { type: "query", query: { from: "issues", where: { type: "eq", field: "team", value: "ENG" }, select: { status: "status", n: count("*") }, groupBy: ["status"] } },
]);
```

### Pairing it with a sync engine

A sync engine moves changes between the server and the device and decides who wins a conflict. Engines that hand you a
stream of changes (ElectricSQL's shapes, a change feed from your backend, your own protocol over WebSockets) leave the
local side to you: storing the replica, and answering the UI's questions from it fast enough that every click feels
local. sedimentdb is that local side. Engines that ship their own client store (Replicache, Zero, PowerSync, Triplit)
can still feed it: mirror their changes into sedimentdb for search, counts and aggregates, at the cost of a second copy
on the device.

| | the sync engine | sedimentdb |
|---|---|---|
| owns | transport, auth, the server's authority, conflict resolution, the sync checkpoint's meaning | storage, indexes, queries, search, aggregates, durability, sharing one database across tabs |
| writes | decides what changed | applies it: one `write` is one commit, all or nothing |
| reads | none | every list, count, board column and search box |

How it helps, with the numbers from the [benchmarks](../BENCHMARKS.md) at 100,000 documents:

- **Re-query instead of maintaining views.** With no change feed, the simplest correct way to keep a screen fresh is
  to run its queries again after each delta. That only works when queries are cheap: a filtered count took 0.09 ms, a
  board's group-by 0.58 ms and a ranked search 0.12 ms here, against 89, 62 and 18 ms on IndexedDB. In the
  [issue tracker example](../examples/issue-tracker/README.md#measured), the list read again after an edit in 6–10 ms on
  sedimentdb and in 435–451 ms on IndexedDB. You don't need incremental view maintenance in JavaScript.
- **Delta and checkpoint in one commit.** Write the sync cursor in the same `write` as the changes it covers. A crash
  or a closed tab then never leaves the cursor ahead of the data (which loses changes) or behind it (which replays
  them).
- **A faster first sync.** The initial snapshot went in 2.8× faster than with IndexedDB (100,000 documents in 5.0 s,
  against 14.3 s). Write it in batches of a few thousand. [docs/migrating.md](migrating.md) covers importing server
  snapshots as NDJSON.
- **Optimistic edits that notice conflicts.** Edit through a transaction (`tx.get`, `tx.write`, `tx.commit`). If a
  sync delta changed the same document in between, the commit fails with `CONFLICT` and you re-apply the user's edit on
  top of the server's version, instead of silently overwriting it.
- **One replica for every tab.** Tabs share one database (one tab runs the worker and the others forward to it), so
  one copy on disk serves them all. Run the sync connection in a single tab, for example the holder of a
  `navigator.locks` lock, and let every tab query. With no change feed, the sync tab tells the others when a delta
  lands (a `BroadcastChannel` message is enough) and they run their visible queries again.

```ts
const db = await open("workspace", {
  issues: { key: { type: "uuid" }, fields: { /* as above */ } },
  sync: { key: { type: "string" }, fields: { cursor: { type: "string", index: false } } },
});

// On every message from the sync engine: the changes and the new checkpoint, one commit.
async function applyDelta({ changes, cursor }: Delta) {
  await db.write([
    ...changes.map(c => c.deleted
      ? { type: "delete" as const, index: "issues", key: c.id }
      : { type: "upsert" as const, index: "issues", key: c.id, document: c.issue }),
    { type: "upsert", index: "sync", key: "issues", document: { cursor } },
  ]);
  rerenderVisibleQueries(); // sub-millisecond queries: just run them again
}

// On start: resume from the checkpoint that was committed with the data.
const resumeFrom = (await db.get("sync", "issues") as { cursor: string } | null)?.cursor;
```

**Caveats.**
- sedimentdb stores and queries. It does not sync. Your sync layer decides what to write and resolves conflicts between
  devices.
- A cursor belongs to the commit it was read at. After any write it fails with `INVALID_CURSOR`. A list that receives
  sync writes while the user scrolls should read again from the top, with `limit` equal to what is loaded.
- No change feed. `db.subscribe` reports engine lifecycle events, not data changes. Re-run a query after your own
  writes, or after your sync layer tells you something changed.
- The first screen after a reload waits for `open()` (see [Sizing today](#sizing-today)). Open the database as early as
  the page starts.

## Email, chat and inbox clients

Mail, chat, notification and support inboxes that must search history offline.

**Shape.** Many small, append-mostly documents: messages with a thread or channel id, sender, timestamps, flags (read,
starred, archived), labels, a subject or first line, and a body. Threads or channels go in a second index.

**Queries that matter.** "Inbox": not archived, newest first, paged. "Unread per folder or channel": a grouped count.
Full-text search over subject and body, ranked, restricted to a folder or a sender. Open a thread: all messages of a
thread id in date order.

**Why a local engine.** Offline search is the feature. The server cannot help on a plane, and IndexedDB has no text
index. BM25 ranking puts the message that says "invoice" three times in its subject above the one that mentions it
once. Unread counts per folder are one grouped query, not one cursor per folder.

```ts
const db = await open("mail", {
  messages: {
    key: { type: "string" },                            // the server's message id
    fields: {
      thread: { type: "string" },
      folder: { type: "string" },
      from: { type: "string" },
      unread: { type: "boolean" },
      sentAt: { type: "datetime", format: "unix-milliseconds", index: { range: true, sort: true } },
      subject: { type: "string", index: { type: "text", analyzer: "standard" } },
      text: { type: "string", index: { type: "text", analyzer: "standard" } },
      html: { type: "string", index: false },
    },
  },
});

const found = await db.query({
  from: "messages",
  where: { type: "and", clauses: [
    { type: "text", field: "text", query: "invoice march", operator: "and" },
    { type: "eq", field: "folder", value: "inbox" },
  ] },
  limit: 20,                                            // no sort: ranked by score, best first
  select: ["subject", "from", "sentAt"],
});
const unread = await db.query({ from: "messages", where: { type: "eq", field: "unread", value: true }, select: { folder: "folder", n: count("*") }, groupBy: ["folder"] });
const thread = await db.query({ from: "messages", where: { type: "eq", field: "thread", value: threadId }, sort: [asc("sentAt")], limit: 500 });
```

**Caveats.**
- Words match whole. There is no prefix match ("inv" does not find "invoice"), no stemming ("invoices" does not match
  "invoice") and no fuzzy matching. One analyzer splits on anything that is not a letter or digit and lower-cases.
- The whole database stays in memory (see [Sizing today](#sizing-today)). An archive of years of mail belongs on
  the server, with a local window of recent mail.
- Large HTML bodies can be stored unindexed. Documents above 256 KiB can be uploaded in chunks with
  `uploadLargeDocuments: true`.

## Notes, docs and knowledge bases

Note-taking apps, wikis, personal knowledge bases, documentation readers that work offline.

**Shape.** Pages with a string key (a slug or an id), a title, a plain-text rendering of the body for search, the body
itself (rich text JSON, unindexed), a parent or folder, tags as an array, timestamps.

**Queries that matter.** Search over title and text, ranked, where a title match counts for more than a body match.
Recently edited. Pages in a folder or with a tag. Tag counts for a sidebar.

**Why a local engine.** Search has to work on the train, and it has to rank. A word index in IndexedDB finds pages, but
it cannot tell you which one is best. Here you get BM25 over two text fields, and you can run them as separate queries
to weight titles yourself.

```ts
const db = await open("notes", {
  pages: {
    key: { type: "string" },
    fields: {
      title: { type: "string", index: { type: "text", analyzer: "standard" } },
      text: { type: "string", index: { type: "text", analyzer: "standard" } },
      folder: { type: "string" },
      tags: { type: "string" },
      editedAt: { type: "datetime", format: "iso8601", index: { range: true, sort: true } },
      doc: { type: "object", index: false, fields: {} },  // the editor's JSON, stored as is
    },
  },
});

// Title hits first, then body hits, from one snapshot.
const [byTitle, byText] = await db.read([
  { type: "query", query: { from: "pages", where: { type: "text", field: "title", query: q }, limit: 10, select: ["title"] } },
  { type: "query", query: { from: "pages", where: { type: "text", field: "text", query: q }, limit: 30, select: ["title", "folder"] } },
]);
const tagCounts = await db.query({ from: "pages", select: { tag: unnest("tags"), n: count("*") }, groupBy: ["tag"], orderBy: [desc("n")], limit: 50 });
```

**Caveats.**
- Words only (see the mail caveats). Search-as-you-type matches a word once it is complete.
- Text must be plain. Index a text rendering of the document, not the editor's JSON.
- Collaborative editing (CRDTs, presence) is outside the database. Store the merged result.

## Offline-first field apps and PWAs

Inspections, surveys, field service, delivery, point of sale, sales reps' CRMs: work that happens where the network
does not reach, and syncs later.

**Shape.** Reference data downloaded ahead of time (sites, assets, customers, products with prices) and records created
offline (inspections, orders, visits), each with a status such as `draft`, `pending_upload` or `synced`.

**Queries that matter.** Look up a customer or asset by name or code. Today's jobs by date range and status. Totals for
a day's orders. "What still has to be uploaded?"

**Why a local engine.** The app has to work with no signal at all, and a write must not be lost when the battery dies.
A write resolves after its log is flushed to disk (strict durability). Totals and per-status counts are aggregates you
do not have to code. Search across customers or parts by any word of their name is a text query.

```ts
const db = await open("field", {
  orders: {
    key: { type: "uuid" },
    fields: {
      customer: { type: "string" },
      state: { type: "string" },                        // draft | pending_upload | synced
      total: { type: "f64", index: { range: true, sort: true } },
      createdAt: { type: "datetime", format: "iso8601", index: { range: true, sort: true } },
    },
  },
  customers: {
    key: { type: "string" },
    fields: { name: { type: "string", index: { type: "text", analyzer: "standard" } }, region: { type: "string" } },
  },
});

await db.write([{ type: "upsert", index: "orders", key: crypto.randomUUID(), document: { customer: "C-1042", state: "pending_upload", total: 129.5, createdAt: new Date().toISOString() } }]);

const day = { type: "range", field: "createdAt", gte: "2026-12-16T00:00:00Z", lt: "2026-12-17T00:00:00Z" };
const today = await db.query({ from: "orders", where: day, select: { state: "state", orders: count("*"), revenue: sum("total") }, groupBy: ["state"] });
for await (const hit of db.scan("orders", { where: { type: "eq", field: "state", value: "pending_upload" } })) upload(hit.key, hit.document);
```

**Caveats.**
- Browsers can evict origin storage under pressure. Call `navigator.storage.persist()` and ask the user to install the
  PWA. Treat the device copy as a cache plus an outbox, not the only copy.
- iOS Safari supports OPFS sync access handles in workers on current releases only. Test the devices you deploy to.
- sedimentdb does not upload anything. The outbox is a query (`state = pending_upload`). Sending it is your code.

## Catalogs and faceted browsing

Product catalogs, store locators, documentation or recipe browsers, real estate listings: browse a fixed set with
filters, facet counts and search, offline or with no server round trip per click.

**Shape.** Items with categories and attributes as keyword fields (brand, color, size, often arrays), numbers (price,
rating), a title and description with text indexes, a popularity or date to sort by.

**Queries that matter.** A result page under several filters, with the count next to every facet value under the
current filters. Price ranges. Sort by price or rating. Search inside the result.

**Why a local engine.** Facet counts are the expensive part. Each facet is a grouped count under the other filters, and
`unnest` counts array fields (one item, several colors) correctly. Send them all in one `db.read` and the page and its
facets come from the same snapshot. On the server each click is a round trip. In IndexedDB each facet is a pass over the
matches.

```ts
const filters = [{ type: "in", field: "brand", values: ["acme", "globex"] }, { type: "range", field: "price", lt: 100 }];
const where = { type: "and", clauses: filters };
const [page, colors, brands] = await db.read([
  { type: "query", query: { from: "products", where, sort: [desc("rating")], limit: 24, total: true } },
  { type: "query", query: { from: "products", where, select: { color: unnest("colors"), n: count("*") }, groupBy: ["color"], orderBy: [desc("n")] } },
  // a facet's own filter is left out of its counts, so the other values stay visible
  { type: "query", query: { from: "products", where: filters[1], select: { brand: "brand", n: count("*") }, groupBy: ["brand"] } },
]);
```

**Caveats.**
- A catalog of up to hundreds of thousands of items fits. A store with millions of SKUs needs server search.
- The data ships to every visitor, so ship only what they may see. Prices and stock change, so sync them.
- `in` takes up to 1,024 values. A sort takes up to 16 columns.

## Local analytics, dashboards, log and trace viewers

Dashboards over data the user already has, log viewers in devtools or desktop apps, trace and profile explorers,
personal finance and fitness apps, admin tools that export a dataset and explore it locally.

**Shape.** Many rows with a timestamp, a few keyword dimensions (service, level, route, category), numeric measures
(duration, bytes, amount), sometimes a message with a text index.

**Queries that matter.** Counts and sums per hour or day (`dateTrunc`), per dimension, top N by a measure, slow
requests above a threshold, search in messages within a time window.

**Why a local engine.** Aggregates by date bucket, with `having` and `orderBy`, run where the data is, with no upload
and no warehouse. The page stays responsive because the work is in a worker. The equivalent with IndexedDB is a full
cursor pass per chart, written by hand.

```ts
const db = await open("logs", {
  events: {
    key: { type: "u64" },                               // a sequence number
    fields: {
      at: { type: "datetime", format: "unix-milliseconds", index: { range: true, sort: true } },
      service: { type: "string" },
      level: { type: "string" },
      ms: { type: "f64", index: { range: true, sort: true } },
      message: { type: "string", index: { type: "text", analyzer: "standard" } },
    },
  },
});

const lastDay = { type: "range", field: "at", gte: Date.now() - 86_400_000 };
const perHour = await db.query({
  from: "events", where: lastDay,
  select: { hour: dateTrunc("at", "hour"), service: "service", requests: count("*"), p_avg: avg("ms"), worst: max("ms") },
  groupBy: ["hour", "service"], orderBy: [asc("hour")], limit: 5000,
});
const noisy = await db.query({ from: "events", where: { type: "eq", field: "level", value: "error" }, select: { service: "service", n: count("*") }, groupBy: ["service"], having: { gte: { n: 100 } }, orderBy: [desc("n")], limit: 10 });
const slow = await db.query({ from: "events", where: { type: "and", clauses: [lastDay, { type: "range", field: "ms", gte: 1000 }] }, sort: [desc("ms")], limit: 50 });
```

**Caveats.**
- `avg`, `min`, `max` and `sum` only. No percentiles (compute p95 from a sorted page or a histogram of buckets you
  store). No joins.
- A field used in a filter, a group or a measure must be indexed (not `index: false`). `range` filters need
  `range: true`, sorts need `sort: true`.
- The database stays in the worker's memory, so keep a rolling window (delete old rows) rather than an unbounded log.
  A group query returns at most 10,000 groups.
- For millions of rows of columnar analytics, a columnar engine (DuckDB-wasm) fits better.

## Devtools and browser extensions

Network and console recorders, state inspectors, tab and history managers, reading-list and bookmark tools, page
archivers.

**Shape.** Captured records (requests, events, snapshots, pages) with a session or tab id, a URL and host, timestamps,
status codes, sizes, and text worth searching (a URL, a title, a page's text).

**Queries that matter.** Filter a capture by host, status range or type. Search page text or URLs. Group by host to
find what is heavy. Keep the last N sessions and drop the rest.

**Why a local engine.** Captures stay on the user's machine, which is the privacy promise of such tools. A recorder can
capture faster than it renders, so the writes have to be cheap and batched, and queries must not freeze the panel.
Writes made in the same microtask become one commit.

```ts
// In an extension page or devtools panel (a window context: workers and OPFS are available there).
await Promise.all(captured.map(r => db.write([{ type: "upsert", index: "requests", key: r.id, document: r }])));  // one commit

const heavy = await db.query({ from: "requests", where: { type: "eq", field: "session", value: sessionId }, select: { host: "host", bytes: sum("size"), n: count("*") }, groupBy: ["host"], orderBy: [desc("bytes")], limit: 20 });
await db.write([{ type: "clear", index: "requests" }]);  // drop a capture
```

**Caveats.**
- The engine needs a dedicated worker and OPFS. Manifest V3 service workers cannot start a dedicated worker, so open the
  database from an extension page, side panel, offscreen document or devtools panel, not from the background service
  worker.
- Use `durability: "relaxed"` for high-rate captures where losing the last moment in an OS crash is acceptable.

## AI apps

Chat apps with local history, assistants that retrieve from the user's documents, agents that cache tool results.

**Shape.** Conversations and messages (role, timestamps, model, token counts, text). Document chunks (source, position,
text). Tool calls (tool name, a hash of the arguments, the result, an expiry).

**Queries that matter.** Recent conversations. Search past chats. Retrieve the top-k chunks for a question to put in a
prompt. Look up a cached tool result by its argument hash. Token use per day and model.

**Why a local engine.** BM25 is a strong baseline for retrieval (the "R" in RAG), and it needs no embedding model,
no network and no GPU. Chat history stays on the device. Cached tool results by exact key save calls and money.

```ts
const db = await open("assistant", {
  chunks: {
    key: { type: "string" },                            // `${docId}:${n}`
    fields: { doc: { type: "string" }, n: { type: "u64", index: { sort: true } }, text: { type: "string", index: { type: "text", analyzer: "standard" } } },
  },
  messages: {
    key: { type: "uuid" },
    fields: {
      chat: { type: "string" }, role: { type: "string" }, model: { type: "string" },
      at: { type: "datetime", format: "iso8601", index: { range: true, sort: true } },
      tokens: { type: "u64", index: { range: true } },
      text: { type: "string", index: { type: "text", analyzer: "standard" } },
    },
  },
  toolCache: {
    key: { type: "string" },                            // tool name + a hash of its arguments
    fields: { expires: { type: "datetime", format: "unix-milliseconds", index: { range: true } }, result: { type: "object", index: false, fields: {} } },
  },
});

const context = await db.query({ from: "chunks", where: { type: "text", field: "text", query: question }, limit: 8 });
const prompt = context.hits.map(h => (h.document as { text: string }).text).join("\n---\n");

const cached = await db.get("toolCache", `weather:${await sha256(args)}`);
const spend = await db.query({ from: "messages", select: { day: dateTrunc("at", "day"), model: "model", tokens: sum("tokens") }, groupBy: ["day", "model"] });
```

**Caveats.**
- **No vector search.** There is no embedding field type and no nearest-neighbour index. For semantic retrieval, keep
  embeddings elsewhere (or brute-force a small set in JavaScript) and use sedimentdb for the text, the metadata and
  BM25. A hybrid of the two ranks well.
- A text query takes up to 1,024 distinct words. Turn a long question into its key words first. The default `or`
  operator scores documents that match any word, so you do not need all of them to match.
- Hit scores are BM25 values, comparable within one query, not across queries.

## Games and saved state

Browser games with save slots, level editors, simulation state, leaderboards kept on the device.

**Shape.** A few large documents (the world, the player) and many small ones (inventory items, quests, replays,
high scores).

**Queries that matter.** Load a slot. List saves by date. Inventory by type, sorted by rarity. Best scores per level.

**Why a local engine.** A save must not be half written. A transaction writes the world and the player together, or
neither. Saves above 256 KiB written with `db.write` upload in chunks (`uploadLargeDocuments`) and are stored in their
own files. Inventory and score
screens are queries, not loops over a blob.

```ts
const db = await open("game", {
  saves: { key: { type: "string" }, fields: { savedAt: { type: "datetime", format: "unix-milliseconds", index: { sort: true } }, world: { type: "object", index: false, fields: {} } } },
  scores: { key: { type: "uuid" }, fields: { level: { type: "u64" }, points: { type: "u64", index: { range: true, sort: true } } } },
}, { uploadLargeDocuments: true });

const tx = await db.transaction();
await tx.write([
  { type: "upsert", index: "saves", key: "slot-1", document: { savedAt: Date.now(), world } },
  ...newScores.map(s => ({ type: "upsert" as const, index: "scores", key: s.id, document: s })),
]);
await tx.commit();

const best = await db.query({ from: "scores", select: { level: "level", best: max("points") }, groupBy: ["level"] });
```

**Caveats.**
- Inside a transaction, documents travel inline, up to 8 MiB each. Write a larger save with `db.write`, not in a
  transaction.
- For one small save blob, `localStorage` or a single IndexedDB record is simpler (see below).
- A write that conflicts with a concurrent transaction on the same keys fails at commit with `CONFLICT`. Retry it.
- A transaction commit is cheap (a read-change-write transaction measured 0.5 ms with 100,000 documents), so use one
  wherever two writes must land together.

## When not to use sedimentdb

- **Tiny key-value needs.** A theme, a token, a few settings, one JSON blob: use `localStorage` or one IndexedDB
  record. sedimentdb loads a 1 MB wasm engine and starts a worker. That cost buys you nothing if you never query.
- **The server.** sedimentdb runs in browsers: OPFS sync access handles in a dedicated worker. On a server use SQLite,
  Postgres or your server's database. (The package's tests run under Node with an OPFS shim, not as a product.)
- **Sharing between devices or users without a sync layer.** Data stays in one browser profile on one device. For
  several devices, several people, or a backup, you need a server and a sync protocol. sedimentdb is the local side of
  that, not the whole of it.
- **Vector or semantic search.** No embeddings, no ANN index today (see [AI apps](#ai-apps)).
- **Large datasets.** The database is held in the worker's memory and opening loads all of it (see
  [Sizing today](#sizing-today)). Millions of rows need a server or a columnar engine.
- **Relational queries.** No joins, no SQL. If your app is mostly joins across normalized tables, SQLite in the browser
  (wasm on OPFS) fits better. Denormalize into documents if you choose sedimentdb.
- **Fuzzy or language-aware search.** Whole-word matching with one analyzer: no stemming, no prefixes, no typo
  tolerance, no CJK word segmentation.
- **Browsers without OPFS sync access handles** in workers. `open()` fails there (`UNSUPPORTED_ENVIRONMENT` where OPFS is missing). Older Safari
  and some embedded webviews are in this group.

## API reminders

Checked against `packages/sedimentdb/src`.

- `open(name, schema?, { durability, maxOpenTransactions, uploadLargeDocuments, workerUrl, wasmUrl })`. Reopen with no
  schema to use the stored one. A different schema fails with `SCHEMA_MISMATCH`. Add or drop an index with
  `db.unsafeCreateIndex` / `db.unsafeDeleteIndex`.
- `configure({ workerUrl, wasmUrl })` for bundlers that do not follow `new URL(…, import.meta.url)` (esbuild, plain
  static servers). See the [issue tracker example](../examples/issue-tracker/README.md#how-the-worker-and-the-wasm-are-served).
- Writes: `db.write([{ type: "upsert" | "delete" | "clear", index, key?, document? }])`. Writes in one microtask share
  a commit. More than 100,000 operations go through a transaction for you.
- Reads: `db.get`, `db.getMany`, `db.count(index, where?)`, `db.query({...})` or the builder
  `db.query().from(…).where(…).sort(…).limit(…)`, `db.read([...])` for several requests in one snapshot, and
  `db.scan(index, q)` for every hit in pages.
- Hits: `{ from, where?, sort?, select?: string[], limit?: 1–100000 (default 100), after?: cursor, total? }` returns
  `{ hits: [{ key, document, score? }], total?, commit, page: { hasNext, cursor? } }`. Sort on `_key` or `_score`
  too, and say where documents with no value go with `missing: "first" | "last"`.
- Groups: `{ from, where?, select: { name: field | unnest(f) | dateTrunc(f, unit) | count/sum/avg/min/max(...) },
  groupBy, having?, orderBy?, limit?: 1–10000 (default 1000), count? }` returns `{ groups, count? }`. Up to 8 keys and
  16 measures.
- Transactions: `db.transaction({ mode: "readonly" | "readwrite" })` → `tx.get / query / write / commit / abort`.
- Housekeeping: `db.flush()`, `db.stats()`, `db.close()`, `db.delete()`, `databases()`, `removeDatabase(name)`,
  `removeDatabases()`.
