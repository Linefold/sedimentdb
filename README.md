# sedimentdb

A local database for the browser. Documents live in the [Origin Private File System][opfs], an engine written in Rust
and compiled to WebAssembly runs them in a worker, and your app talks to it from the main thread with a small typed API:
filters, sorting, cursor paging, full-text search with BM25 ranking, aggregates and transactions, all offline.

```sh
npm install sedimentdb
```

```ts
import { open, desc, count } from "sedimentdb";

const db = await open("app", {
  issues: {
    key: { type: "uuid" },
    fields: {
      title: { type: "string", index: { type: "text", analyzer: "standard" } },
      team: { type: "string", index: { range: true, sort: true } },
      priority: { type: "i64", index: { range: true, sort: true } },
      createdAt: { type: "datetime", format: "iso8601", index: { range: true, sort: true } },
      body: { type: "string", index: false },
    },
  },
});

await db.write([
  { type: "upsert", index: "issues", key: crypto.randomUUID(), document: { title: "Fix the login bug", team: "ENG", priority: 2, createdAt: new Date().toISOString() } },
]);

// Filter, sort and page.
const page = await db.query({ from: "issues", where: { type: "eq", field: "team", value: "ENG" }, sort: [desc("priority")], limit: 50, total: true });
const next = page.page.hasNext ? await db.query({ from: "issues", sort: [desc("priority")], limit: 50, after: page.page.cursor }) : undefined;

// Full-text search, ranked by BM25.
const found = await db.query({ from: "issues", where: { type: "text", field: "title", query: "login bug" } });

// Aggregates.
const perTeam = await db.query({ from: "issues", select: { team: "team", issues: count("*") }, groupBy: ["team"] });

// Transactions: snapshot reads, staged writes, conflicts detected at commit.
const tx = await db.transaction();
const one = await tx.get("issues", someId);
await tx.write([{ type: "upsert", index: "issues", key: someId, document: { ...one, priority: 1 } }]);
await tx.commit();
```

## How it works

```text
main thread                      dedicated worker                       OPFS
┌──────────────┐   messages   ┌─────────────────────────────┐   sync    ┌─────────────────────┐
│ open / write │ ───────────▶ │ write-ahead log (append)    │ ───────▶  │ wal-<id>            │
│ query / get  │ ◀─────────── │ sedimentdb engine (wasm)     │ ◀───────  │ segment-<id>.seg    │
│ transactions │              │  hot layer → frozen layer   │  access   │ manifest-<id>.json  │
└──────────────┘              │  → immutable segments       │  handles  │ source-<id>.src     │
                              │  → compaction               │           └─────────────────────┘
                              └─────────────────────────────┘
```

Every write is appended to a write-ahead log and applied to an in-memory **hot layer**. When the hot layer grows, it is
frozen and written out as an immutable, indexed **segment**; a manifest records which segments make up the database.
Small segments are **compacted** into larger ones in the background, dropping deleted and overwritten versions — data
settles in layers, hence the name. Opening a database recovers from the newest valid manifest and replays the log, so a
crash loses nothing that was committed.

Queries see one consistent snapshot across the hot layer and every segment. Several tabs can open the same database:
one owns the worker and the others forward their requests to it, taking over if it closes.

## Features

- **Schema-checked documents** with uuid, u64 or string keys; fields of type string, boolean, i64, u64, f64, datetime and
  nested objects; per-field indexes for equality, ranges, sorting and full-text search.
- **Queries**: `eq`, `in`, `range`, `exists`, `text`, combined with `and` / `or` / `not`; multi-column sort; stable
  cursors; projections; totals.
- **Full-text search**: a Unicode-aware tokenizer and BM25 scoring (`k1 = 1.2`, `b = 0.75`).
- **Aggregates**: `count`, `sum`, `avg`, `min`, `max`, grouped by values, by the elements of arrays (`unnest`) or by date
  buckets (`dateTrunc`: hour, day, week, month), with `having`, ordering and limits.
- **Transactions** with snapshot isolation and conflict detection; read-only and read-write modes.
- **Durability**: `"strict"` (default) flushes the log on every commit; `"relaxed"` trades the flush for speed.
- **Large documents** are stored in their own files and streamed back.

## Requirements

A browser with the Origin Private File System and `createSyncAccessHandle()` in workers (current Chromium, Firefox and
Safari releases). The client starts its
worker and loads `sedimentdb.wasm` with `new URL(…, import.meta.url)`. Vite, webpack 5 and Rollup bundle both as
assets; with esbuild or a plain static server, serve the package's `dist/` folder and `sedimentdb.wasm` as they are laid
out in the package. Either URL can be overridden per database (`open(name, schema, { workerUrl, wasmUrl })`) or for the
whole app (`configure({ workerUrl, wasmUrl })`).

## Repository

```text
crates/sedimentdb-core     values, analyzer, hot layer, queries, aggregates, segment format
crates/sedimentdb-engine   commands: writes, transactions, reads, freeze, compaction, recovery, sources
crates/sedimentdb-wasm     the WebAssembly module (imports a file system and a clock from the worker)
packages/sedimentdb        the npm package: main-thread client and worker (TypeScript, no runtime dependencies)
```

See [CONTRIBUTING.md](CONTRIBUTING.md) to build and test.

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.
Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in this project by you, as
defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.

[opfs]: https://developer.mozilla.org/en-US/docs/Web/API/File_System_API/Origin_private_file_system
