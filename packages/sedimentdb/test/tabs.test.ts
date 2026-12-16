// Two tabs on one database: tab A (this thread) owns the engine worker; tab B (a worker thread with its own client) is a
// follower whose requests are tunnelled to A over BroadcastChannel. When A closes, B elects itself and carries on.
// navigator.locks and BroadcastChannel are shared by the threads of one Node process, like the tabs of one origin.
import assert from "node:assert/strict";
import { test } from "node:test";
import { Worker } from "node:worker_threads";
import { WASM, useOpfs, useWasm } from "./shims.ts";
import * as api from "../src/index.ts";

const TAB_B = `
import { workerData, parentPort } from "node:worker_threads";
const { useOpfs, useWasm } = await import(new URL("./test/shims.ts", workerData.base).href);
const api = await import(new URL("./src/index.ts", workerData.base).href);
useOpfs(workerData.root); useWasm(workerData.wasm);
const db = await api.open("shared");
const ask = async () => [await db.count("t"), (await db.get("t", "a"))?.v];
parentPort.postMessage(["follower sees", await ask()]);
parentPort.postMessage(["follower write", await db.write([{ type: "upsert", index: "t", key: "b", document: { v: "from B" } }])]);
parentPort.on("message", async m => {
  if (m === "after owner left") {
    let r; for (let i = 0; i < 50; i++) { try { r = await ask(); break; } catch (e) { r = e.code; await new Promise(s => setTimeout(s, 100)); } }
    parentPort.postMessage(["new owner sees", r]);
    parentPort.postMessage(["new owner write", await db.write([{ type: "upsert", index: "t", key: "c", document: { v: "from B again" } }])]);
    parentPort.postMessage(["new owner count", await db.count("t")]);
    await db.close();
    parentPort.postMessage(["done"]);
  }
});
`;

test("a follower tab reads and writes through the owner, then takes over", { timeout: 60_000 }, async () => {
  const root = useOpfs(), wasm = WASM; useWasm(wasm);
  const a = await api.open("shared", { t: { key: { type: "string" }, fields: { v: { type: "string" } } } });
  await a.write([{ type: "upsert", index: "t", key: "a", document: { v: "from A" } }]);
  const b = new Worker(TAB_B, { eval: true, workerData: { root, wasm, base: new URL("../", import.meta.url).href } });
  const msgs: unknown[][] = [];
  const next = () => new Promise<unknown[]>((res, rej) => { b.once("message", m => { msgs.push(m); res(m); }); b.once("error", rej); });
  assert.deepEqual(await next(), ["follower sees", [1, "from A"]]);
  assert.deepEqual(((await next())[1] as { operations: number }).operations, 1);
  assert.equal(await a.count("t"), 2, "the follower's write is in the owner's database");
  await a.close();
  b.postMessage("after owner left");
  assert.deepEqual(await next(), ["new owner sees", [2, "from A"]]);
  assert.equal(((await next())[1] as { operations: number }).operations, 1);
  assert.deepEqual(await next(), ["new owner count", 3]);
  assert.deepEqual(await next(), ["done"]);
  await b.terminate();
});
