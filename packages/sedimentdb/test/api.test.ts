// The API script (scenario.ts) against the expected answers in golden/api.json. Re-record the golden only for an
// intended change of behaviour: GOLDEN=write node --test test/api.test.ts
import assert from "node:assert/strict";
import fs from "node:fs";
import { test } from "node:test";
import { WASM, openHandleCount, useOpfs, useWasm } from "./shims.ts";
import { scenario } from "./scenario.ts";
import { crc32c } from "../src/wire.ts";

const GOLDEN = new URL("./golden/api.json", import.meta.url);
const norm = (v: unknown) => (v === undefined ? null : JSON.parse(JSON.stringify(v, (_k, x) => (typeof x === "bigint" ? `${x}n` : x))));

test("crc32c check value", () => assert.equal(crc32c(new TextEncoder().encode("123456789")), 0xe3069283));

test("the API answers as recorded in golden/api.json", { timeout: 600_000 }, async () => {
  assert.ok(fs.existsSync(WASM), `missing ${WASM}: run cargo build --release --target wasm32-unknown-unknown at the repo root`);
  useOpfs(); useWasm();
  const log: [string, unknown][] = [];
  await scenario((label, value) => log.push([label, norm(value)]));
  if (process.env.GOLDEN === "write") fs.writeFileSync(GOLDEN, "[\n" + log.map(x => JSON.stringify(x)).join(",\n") + "\n]\n");
  const golden = JSON.parse(fs.readFileSync(GOLDEN, "utf8")) as [string, unknown][];
  const show = (v: unknown) => JSON.stringify(v)?.slice(0, 400);
  const diffs = golden.flatMap(([label, want], i) => {
    const [l, got] = log[i] ?? [];
    return l === label && JSON.stringify(got) === JSON.stringify(want) ? [] : [`${label}\n  want: ${show(want)}\n  got:  ${l} ${show(got)}`];
  });
  assert.deepEqual(diffs, [], `${diffs.length} of ${golden.length} steps differ`);
  assert.equal(log.length, golden.length, "step count");
  assert.equal(openHandleCount(), 0, "every sync access handle closed");
});
