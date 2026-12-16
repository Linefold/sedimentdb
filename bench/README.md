# Benchmarks

sedimentdb against raw IndexedDB, Dexie, SQLite-wasm (OPFS) and PGlite (OPFS) in headless Chromium, plus an in-memory
JS reference. Every run is also a correctness test: each engine's answers are compared with the reference and any
difference fails the run. Results: [BENCHMARKS.md](../BENCHMARKS.md).

## Run

Build the package first (the benchmarks use `packages/sedimentdb` as it is on disk):

```sh
cargo build --release --target wasm32-unknown-unknown
(cd packages/sedimentdb && npm ci && npm run build)

cd bench
npm ci
npx playwright install chromium

npm run bench:smoke                 # 1,000 documents, all engines, few iterations: correctness only (~15 s)
npm run bench                       # 10,000 documents → results/latest.json and results/<size>-<date>.json
BENCH_SIZE=100000 npm run bench     # a larger dataset
BENCH_ENGINES=sedimentdb,indexeddb npm run bench   # a subset (memory, sedimentdb, sedimentdb-relaxed, indexeddb, dexie, sqlite, pglite)
npm run bench:check                 # results/latest.json against baseline.json
```

`BENCH_REOPENS` (default 5) sets how many page loads `reopen` times.

## What is measured

The dataset is an issue tracker (`src/dataset.ts`, deterministic from a seed): titles, descriptions, team, status,
priority, assignee, labels, timestamps. The operations model what such an app does:

| op | models | timed |
|---|---|---|
| load | first sync / import | all documents in batches of 1,000, each batch committed |
| reopen | opening the app again | a new page load: import the adapter, open the database, first list query |
| get | opening one issue | one document by id |
| page | a list view: one team, two statuses, newest first | 50 ids in order |
| count | a filter badge: team + label | a count |
| groups | a board's column counts | COUNT(*) GROUP BY status for one team |
| search | the search box | titles containing every word; match count + top 20 |
| range | an activity chart | COUNT of documents updated in a date window |
| update | changing an issue's status | one document, awaited until committed |

`src/run.ts` bundles `src/page.ts` with esbuild, serves it (cross-origin isolated, for 5 µs timers) and drives
Playwright Chromium. Each engine gets a fresh browser profile on disk and goes through three phases: `load` (then
close), `reopen` (new page loads on the same storage, the first one untimed), `run` (warm-up calls, then timed calls
for every read op, then the updates, then the final-state checks). Times are taken on the main thread from the call to
the result in hand. The adapters (`src/engines/`) each use their library's documented fast paths; BENCHMARKS.md lists
which.

## Baseline and approval

`baseline.json` holds the approved results, one per dataset size. `npm run bench:check` compares `results/latest.json`
with the baseline of the same size and fails when:

- any engine's answers differ from the reference (or an engine did not finish), or
- for sedimentdb or sedimentdb-relaxed, an op's speedup over IndexedDB measured in the same run (IndexedDB p50 ÷
  sedimentdb p50) falls below 0.7 × its baseline speedup. A ratio within one run cancels most of the machine's speed,
  so a CI runner can be checked against a baseline taken elsewhere.

Approval is a deliberate step in a pull request; CI never rewrites the baseline:

1. Run `npm run bench` (and `BENCH_SIZE=100000 npm run bench` if you want that size), or download the `bench-results`
   artifact of the `benchmarks` workflow into `bench/results/`.
2. `npm run bench:check` and read what changed.
3. `npm run bench:approve` writes the newest result of every size in `results/` into `baseline.json` (or pass files:
   `npm run bench:approve -- results/10000-….json`) and regenerates `../BENCHMARKS.md`, `charts/` and the README's
   performance block from it (see [Charts](#charts)). It
   refuses smoke runs and runs with a correctness failure.
4. Commit `baseline.json`, `BENCHMARKS.md`, `charts/` and `../README.md` with the change that moved the numbers, and say
   why in the PR.

The `benchmarks` workflow (manual) builds the package, runs `npm run bench` and `npm run bench:check`, and uploads
`results/`. The `ci` workflow can run `npm run bench:smoke` as a cross-engine correctness test.

## Charts

`npm run bench:charts` (also run by `bench:approve`) redraws everything below from `baseline.json`, for every size. It
needs Playwright's Chromium.

- `charts/p50-<size>.svg`: every operation and engine on a log scale, for BENCHMARKS.md.
- `charts/highlights-<size>`, `speedup-<size>` and `versus-<size>` (`.svg`, plus a 2× `.png` for READMEs and posts):
  dark cards in the style of [Linear's CI post](https://linear.app/now/ci-bottleneck-reworked), drawn by
  `src/charts.ts`. They show only the operations sedimentdb wins: at least 1.5× faster than IndexedDB and no slower than
  SQLite (`wins` in `src/charts.ts`).
- The block between the `bench:start` and `bench:end` markers in `../README.md`: the table of those operations at the
  largest size, and the PNGs.
