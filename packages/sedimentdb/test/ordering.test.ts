// Read-your-writes within one tick: a write that is not awaited must still come before a read, a transaction or a
// close started right after it (reads see earlier writes). The batch joins the write queue at once.
import assert from "node:assert/strict";
import { test } from "node:test";
import { useOpfs, useWasm } from "./shims.ts";
import * as api from "../src/index.ts";

const SCHEMA = { t: { key: { type: "string" }, fields: { v: { type: "string" } } } } as const;

test("same-tick reads, transactions and close see a pending write", { timeout: 60_000 }, async () => {
  useOpfs(); useWasm();
  const db = await api.open("order", SCHEMA);
  const w1 = db.write([{ type: "upsert", index: "t", key: "a", document: { v: "1" } }]);
  const got = db.get("t", "a");
  const counted = db.count("t");
  assert.deepEqual(await got, { v: "1" }, "a get in the same tick sees the write");
  assert.equal(await counted, 1);
  await w1;
  const w2 = db.write([{ type: "upsert", index: "t", key: "b", document: { v: "2" } }]);
  const tx = await db.transaction({ mode: "readonly" });
  assert.equal(await tx.count("t"), 2, "a transaction begun in the same tick sees the write");
  await tx.commit?.() ?? tx.abort?.();
  await w2;
  const w3 = db.write([{ type: "upsert", index: "t", key: "c", document: { v: "3" } }]);
  const closed = db.close();
  await w3; await closed;
  const again = await api.open("order");
  assert.equal(await again.count("t"), 3, "close waits for the pending write");
  await again.close();
});
