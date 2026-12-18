// Durability: many segments (compaction), a WAL tail, a crash copy of the directory with a torn last frame, recovery +
// replay, and the same answers before the crash, after recovery and after a reopen.
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { test } from "node:test";
import { useOpfs, useWasm } from "./shims.ts";
import * as api from "../src/index.ts";
import { SCHEMA, id, issue } from "./scenario.ts";

const hits = (r: any) => ({ keys: r.hits.map((h: any) => h.key), total: r.total, commit: r.commit });
async function run(): Promise<unknown[]> {
  const root = useOpfs(); useWasm();
  const out: unknown[] = [];
  const db = await api.open("d", SCHEMA);
  for (let round = 0; round < 12; round++) {
    await db.write(Array.from({ length: 30 }, (_, i) => ({ type: "upsert" as const, index: "issues", key: id(round * 20 + i + 1), document: issue(round * 20 + i + 1) })));
    await db.write([{ type: "delete", index: "issues", key: id(round * 7 + 3) }]);
    if (round < 10) await db.flush();
  }
  const s = await db.stats();
  out.push(["live", s.engine.indexes.map((i: any) => [i.name, String(i.liveDocuments)]), s.storage.segmentCount < 10 ? "compacted" : `segments ${s.storage.segmentCount}`]);
  const ask = async (d: api.Database) => [
    await d.count("issues"),
    hits(await d.query({ from: "issues", where: { type: "text", field: "title", query: "sync crash" }, total: true, limit: 10 })),
    hits(await d.query({ from: "issues", sort: [api.desc("createdAt"), api.asc("priority")], limit: 15, total: true })),
    await d.query({ from: "issues", select: { team: "team", n: api.count("*"), p: api.sum("priority") }, groupBy: ["team"] }),
  ];
  out.push(["before crash", await ask(db)]);
  // Crash: the directory as it is now, plus half of a frame at the WAL's end (a torn write).
  fs.cpSync(path.join(root, "d"), path.join(root, "c"), { recursive: true });
  const wal = fs.readdirSync(path.join(root, "c")).filter(n => n.startsWith("wal-")).sort().at(-1)!;
  const walFile = path.join(root, "c", wal), b = fs.readFileSync(walFile);
  // A whole frame header and part of its body: the frame claims more bytes than the file has.
  fs.appendFileSync(walFile, b.subarray(44, 44 + Math.min(120, b.length - 44)));
  await db.close();
  const c = await api.open("c");
  out.push(["recovered", await ask(c)]);
  await c.write([{ type: "upsert", index: "issues", key: id(9999), document: issue(9999) }]);
  out.push(["after recovery write", await c.count("issues"), (await c.get("issues", id(9999)) as any)?.title]);
  await c.close();
  const again = await api.open("c");
  out.push(["reopened", await ask(again)]);
  await again.close();
  out.push(["files", fs.readdirSync(path.join(root, "c")).filter(n => !/^(segment|manifest|wal|mask)-/.test(n))]);
  return out;
}

test("crash recovery keeps every committed write and drops the torn tail", { timeout: 300_000 }, async () => {
  const out = await run();
  assert.equal((out[0] as unknown[])[2], "compacted");
  const [, before] = out[1] as [string, unknown[]], [, after] = out[2] as [string, unknown[]], [, reopened] = out[4] as [string, unknown[]];
  assert.deepEqual(after, before, "recovered");
  assert.deepEqual(out[3], ["after recovery write", (before[0] as number) + 1, issue(9999).title]);
  assert.equal(reopened[0], (before[0] as number) + 1, "reopened count");
  assert.deepEqual(out[5], ["files", ["catalog.json"]], "no temporary files left");
});

test("a clean close publishes the WAL: the next open loads a segment, not WAL frames", { timeout: 60_000 }, async () => {
  const root = useOpfs(); useWasm();
  const db = await api.open("w", SCHEMA);
  await db.write(Array.from({ length: 40 }, (_, i) => ({ type: "upsert" as const, index: "issues", key: id(i + 1), document: issue(i + 1) })));
  assert.equal((await db.stats()).storage.segmentCount, 0, "written, not yet published");
  const want = await db.query({ from: "issues", sort: [api.desc("createdAt")], limit: 40 });
  await db.close();
  assert.ok(fs.readdirSync(path.join(root, "w")).some(n => n.startsWith("segment-")), "close wrote a segment");
  const again = await api.open("w");
  assert.equal((await again.stats()).storage.segmentCount, 1);
  assert.deepEqual((await again.query({ from: "issues", sort: [api.desc("createdAt")], limit: 40 })).hits, want.hits);
  await again.close();
});
