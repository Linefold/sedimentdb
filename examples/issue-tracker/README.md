# Issue tracker on sedimentdb

A local-first issue tracker with 100,000 issues stored in the browser. Every interaction (search, filters, sort,
paging, the counts in the sidebar, opening an issue, editing it) is a query against sedimentdb running in a worker on
the Origin Private File System. There is no server. A latency panel shows how long each operation took, and a toggle
runs the same interaction on plain IndexedDB so you can compare the two on your own machine.

![Dark mode: filtered list, issue detail, latency panel](screenshots/dark.png)

![Light mode: sorted by priority, latency table open](screenshots/light.png)

## Run it

```sh
npm install
npm run dev          # builds into dist/, rebuilds on change, serves http://localhost:8080
```

`npm run build` writes a static site to `dist/`, `npm run serve` serves an existing `dist/`, and `npm run typecheck`
type-checks the sources. Use `PORT=9000 npm run dev` for another port. The example uses the package in this repository
(`file:../../packages/sedimentdb`). Build it first (`cargo build --release --target wasm32-unknown-unknown` at the repo
root, then `npm run build` in `packages/sedimentdb`). In your own app, `npm install sedimentdb`.

The page needs a browser with OPFS and `createSyncAccessHandle()` in workers: current Chrome, Edge, Firefox or Safari.

## What it shows

- **First run.** 100,000 issues are generated with the benchmark dataset (`bench/src/dataset.ts`) and written in batches
  of 2,000, with a progress bar. The data stays in OPFS: later visits open it instead of seeding. **Reset data** removes
  the databases and seeds again.

  ![Seeding progress](screenshots/seeding.png)

- **Search as you type** over titles: a `text` filter with `operator: "and"`, ranked by BM25 under **Best match**.
  Matching is by whole word (no prefix matching), like the engine's standard analyzer.
- **Filter chips** for team and label, and the status list in the sidebar (several values in one group make an `in`,
  groups combine with `and`). **Sort** by best match, updated, priority or created.
- **A virtualized list** with cursor paging: the first 100 rows come with the total, more pages load with `after` as you
  scroll. Only the rows on screen are in the DOM.
- **The sidebar counts** per status are a group query (`count("*")` grouped by `status`) over the same filter. The list
  page and the counts are sent as one `db.read([...])`, so they come from one snapshot in one round trip.
- **The detail pane** reads the issue with `db.get`. A status or priority edit is a transaction (`tx.get`, `tx.write`,
  `tx.commit`), so an edit made to the same issue in another tab at the same moment fails with `CONFLICT` and is not
  silently overwritten. Edits survive a reload.
- **Cold start.** Reload the page: the panel shows how long `open()` took and when the first page was on screen, counted
  from navigation.
- **The latency panel** shows the last operation and the median of the last 50 of that kind, per engine. **All
  operations** lists the median of every kind. The time runs from the call to the result in hand on the main thread.
  Rendering is not included.
- **IndexedDB.** The **Engine** switch makes plain IndexedDB drive the UI. **Also time the other engine** runs every
  interaction on both, the visible one first. The IndexedDB copy is filled from sedimentdb with `db.scan` the first time
  you need it, and later edits go to both copies. `src/idb.ts` is the IndexedDB code you would write by hand: an index
  per sort order, `[team, status]` for counts, multiEntry indexes for labels and for title words (the usual way to search
  text in IndexedDB), cursors for paging and JavaScript for the rest. IndexedDB has no ranking, so its search results come
  back by update time. If the two engines ever disagree on a total, the panel says so.

Keys: <kbd>/</kbd> search, <kbd>Esc</kbd> clear the search, <kbd>↓</kbd> from the search box into the list,
<kbd>j</kbd>/<kbd>k</kbd> or arrows to move, <kbd>s</kbd> status, <kbd>p</kbd> priority. Every control is a button or a
native select, so <kbd>Tab</kbd> reaches all of them. The open database is `db` in the browser console.

## How the worker and the wasm are served

sedimentdb starts its worker with `new URL("./worker-entry.js", import.meta.url)` and loads `sedimentdb.wasm` with
`new URL("../sedimentdb.wasm", import.meta.url)`. esbuild does not follow those URLs, so `build.mjs` copies the package's
`dist/` folder and `sedimentdb.wasm` into the site, laid out as they are in the package:

```text
dist/
  index.html  style.css  app.js
  sedimentdb/dist/worker-entry.js (+ the modules it imports)
  sedimentdb/sedimentdb.wasm
```

The app then points the package at them once, before opening a database (`src/main.ts`):

```ts
configure({
  workerUrl: new URL("sedimentdb/dist/worker-entry.js", location.href),
  wasmUrl: new URL("sedimentdb/sedimentdb.wasm", location.href),
});
```

Any static server works if it sends `.js` as JavaScript and `.wasm` as `application/wasm`. Vite, webpack 5 and Rollup
bundle both files themselves and need no `configure` call.

## Measured

Run on 2026-12-16 with sedimentdb built from this repository, in Chrome 159 on an Apple M3 Pro (36 GB), with 100,000
issues and "Also time the other engine" on. Each figure is the median (p50) the panel showed, in ms, timed from the call
to the result on the main thread. A range covers runs with either engine driving the UI. The engine that renders also
waits for the page's own rendering, so the shadow engine's times are lower. Your numbers will differ. The panel shows
your own.

| operation | sedimentdb | IndexedDB |
|---|---:|---:|
| seed 100,000 issues | 5.2 s | 15.6 s (copied from sedimentdb) |
| cold start: `open()` | 496–511 | under 1 |
| cold start: first page on screen, from navigation | 521–534 | |
| first page + total + status counts | 11 | |
| filter (team / status / label chips, with counts) | 4–16 | 143–152 |
| change sort | 4–6 | 132–137 |
| next page (100 rows, scrolling) | 3.3 | 8.5 |
| search "crash" (about 2% of titles, with counts) | 2.5–4.6 | 42–45 |
| search "fix login" | 1.9–2.2 | 60–63 |
| open an issue (`get`) | 1.5–4.1 | 2.3–4.0 |
| edit status or priority (transaction) | 2.2–7.2 | 2.0–4.0 |
| list again after an edit | 6–10 | 435–451 |

Outside the UI, with nothing else running, the engine alone answered "crash" in 0.4 ms and "fix login" in 0.3 ms (p50 of
20). A transaction edit (`get`, `write`, `commit`) took 0.5 ms and a plain `get` + `write` 0.7 ms. That is why the demo
edits through a transaction: it costs nothing extra and catches conflicting edits.

Where IndexedDB is still ahead:

- **Cold start.** sedimentdb takes about half a second to open 100,000 issues (it loads its segments into the worker).
  IndexedDB opens in under a millisecond and reads its first 100 rows in about 3 ms. sedimentdb's first page arrives
  about 25 ms after `open()` returns.
- **Seeding writes the whole dataset once**, in about 5 s. A real app would sync it in the background.
- **Single-document reads and writes** cost about the same in both, a few milliseconds in the UI.

sedimentdb is far ahead wherever IndexedDB has to walk records in JavaScript: filters with counts, sorts other than the
one an index is built for, text search with ranking, and re-reading a list after an edit.
