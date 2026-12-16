# Changelog

## Unreleased

- **Much faster queries.** Filters, counts, groups, ranges and pages now run on per-field indexes (postings, ordered
  value indexes, top-k with early exit, cursor resume) and BM25 corpus statistics are kept up to date as documents
  change. At 100,000 documents a filtered count takes 0.09 ms (was 9.7 ms) and a ranked search 0.12 ms (was 464 ms).
  Answers are unchanged (checked against the previous engine by a randomized differential test).
- **Faster open.** Segments store each document's indexed values and words (segment format 2; format 1 still reads),
  so opening no longer re-parses and re-analyses documents (100,000 documents: 2.7 s → 0.49 s). The first tab no
  longer waits 150 ms for another tab before starting its engine (empty database: ~180 ms → ~15 ms). Small
  transactions commit in microseconds instead of copying the index.
- **`sedimentdb/migrate`**: `importFromIndexedDB` (raw IndexedDB, Dexie, localForage), `importDocuments`,
  `fromNDJSON` and `inferSchema`; guide in docs/migrating.md.
- **Benchmarks** against IndexedDB, Dexie, SQLite (wasm, OPFS) and PGlite in `bench/`, with cross-engine correctness
  checks and an approved baseline that gates releases; results in BENCHMARKS.md.
- examples/issue-tracker (100,000 issues, side-by-side IndexedDB latency) and docs/use-cases.md.
- CI, benchmarks and releases run only when started by hand (`workflow_dispatch`).

## 0.1.0 (unreleased)

First public release.

- Rust engine compiled to WebAssembly: schema-checked documents, equality / range / text indexes, BM25 full-text
  search, aggregates, snapshot-isolated transactions, a write-ahead log with immutable segments, compaction and crash
  recovery, large documents in their own files.
- `sedimentdb` npm package: main-thread client and dedicated worker on OPFS, multi-tab ownership, strict durability by
  default.
