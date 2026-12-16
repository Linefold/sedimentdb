# Changelog

## 0.1.0 (unreleased)

First public release.

- Rust engine compiled to WebAssembly: schema-checked documents, equality / range / text indexes, BM25 full-text
  search, aggregates, snapshot-isolated transactions, a write-ahead log with immutable segments, compaction and crash
  recovery, large documents in their own files.
- `sedimentdb` npm package: main-thread client and dedicated worker on OPFS, multi-tab ownership, strict durability by
  default.
