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

## CI and releases (all manual)

No workflow runs on push or pull request; start them when you need them (Actions tab → Run workflow, or `gh`):

```sh
gh workflow run ci -R Linefold/sedimentdb --ref <branch>                        # tests (add -f bench_smoke=true for the cross-engine check)
gh workflow run benchmarks -R Linefold/sedimentdb --ref <branch> -f size=10000  # benchmarks vs the committed baseline
gh workflow run release -R Linefold/sedimentdb --ref main                       # publish the version in package.json
```

A release publishes `packages/sedimentdb/package.json`'s version (bump it and the `version` constant in
`src/database.ts` first; a test keeps them equal), gated by default on the benchmark check, then tags `v<version>` and
creates the GitHub release. `dry_run: true` builds and tests without publishing.

## Benchmarks are tests

`bench/` runs the same workloads against sedimentdb, IndexedDB, Dexie, SQLite (wasm, OPFS) and PGlite in headless
Chromium, checks that every engine returns the same answers, and compares the speedups with `bench/baseline.json`.

```sh
cd bench && npm ci && npx playwright install chromium
npm run bench:smoke        # 1,000 documents, correctness across engines
npm run bench              # BENCH_SIZE=10000 by default
npm run bench:check        # fails on a wrong answer or a speedup more than 30 % below the baseline
npm run bench:approve      # accept the new numbers: rewrites bench/baseline.json, BENCHMARKS.md, bench/charts/ and the README table
```

A change that moves the numbers on purpose ships with `bench:approve`'s output in the same pull request, so the new
baseline is reviewed like code. CI never rewrites the baseline.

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
