# Contributing

Thanks for helping. Bug reports with a small reproduction are the most useful thing you can send.

## Build and test

You need Rust (stable) with the `wasm32-unknown-unknown` target and Node.js 24.

```sh
rustup target add wasm32-unknown-unknown
cargo test --workspace                                   # engine unit + integration tests
cargo build --release --target wasm32-unknown-unknown    # target/wasm32-unknown-unknown/release/sedimentdb_wasm.wasm

cd packages/sedimentdb
npm ci
npx tsc --noEmit
npm test                                                 # client + worker against the built wasm (Node, OPFS shim)
npm run build && npm pack --dry-run                      # what would be published
```

`npm test` runs the client and worker in Node with an in-memory stand-in for OPFS and `navigator.locks`. Before a
release, also run the browser smoke test (`node test/browser-smoke.mjs`), which opens a real Chrome on real OPFS.

## Layout

- `crates/sedimentdb-core`: data model and algorithms with no I/O (values, analyzer, hot layer, queries, aggregates,
  segment encoding).
- `crates/sedimentdb-engine`: the command protocol the worker speaks, durability (freeze, segments, manifests,
  recovery), compaction and transactions.
- `crates/sedimentdb-wasm`: the exported functions and the imported file system / clock.
- `packages/sedimentdb`: the npm package. `src/worker.ts` owns the files (write-ahead log, segments, manifests) and
  drives the engine; `src/database.ts` is the public client.

## Changes

- Keep the engine deterministic: given the same requests, clock and files, it must answer the same bytes.
- Every behaviour change comes with a test (`cargo test` for the engine, `packages/sedimentdb/test` for the client).
- No new runtime dependencies in the npm package; in Rust, prefer the standard library.
- Run `cargo fmt` and keep `cargo build --target wasm32-unknown-unknown` free of warnings.

## License

By contributing you agree that your contributions are dual licensed under MIT OR Apache-2.0, as the project is.
