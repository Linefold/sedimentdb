// One API script over the whole public surface (api.test.ts compares it to test/golden/api.json). Every answer is
// logged as [label, value]; an error as {code} only, so messages may change freely. Commits, cursors and scores count.
import * as api from "../src/index.ts";

export const SCHEMA: api.Schema = {
  issues: { key: { type: "uuid" }, fields: {
    title: { type: "string", index: { type: "text", analyzer: "standard" } },
    team: { type: "string", index: { range: true, sort: true } },
    priority: { type: "i64", index: { range: true, sort: true } },
    estimate: { type: "f64" },
    done: { type: "boolean" },
    labels: { type: "string" },
    createdAt: { type: "datetime", format: "iso8601", index: { range: true, sort: true } },
    body: { type: "string", index: false },
    meta: { type: "object", index: false, fields: { source: { type: "string" } } },
  } },
  notes: { key: { type: "string" }, fields: { text: { type: "string", index: { type: "text", analyzer: "standard" } }, n: { type: "u64", index: { sort: true } } } },
};
export const id = (n: number) => `00000000-0000-4000-8000-${String(n).padStart(12, "0")}`;
const TEAMS = ["ENG", "DES", "OPS"], WORDS = ["login", "bug", "page", "crash", "fix", "slow", "search", "sync"];
export const issue = (n: number) => ({
  title: `${WORDS[n % 8]} ${WORDS[(n * 3) % 8]} issue ${n}`, team: TEAMS[n % 3], priority: n % 5, estimate: (n % 7) / 2, done: n % 4 === 0,
  labels: n % 2 ? ["a", "b"] : ["c"], createdAt: `2024-${String(1 + (n % 12)).padStart(2, "0")}-0${1 + (n % 9)}T0${n % 10}:00:00Z`, meta: { source: "seed" },
});

type Log = (label: string, value: unknown) => void;
const err = (e: unknown) => ({ code: (e as api.SedimentError).code ?? (e as Error).name });
async function step(log: Log, label: string, fn: () => Promise<unknown>): Promise<any> {
  try { const v = await fn(); log(label, v); return v; } catch (e) { log(label, err(e)); return undefined; }
}
const hits = (r: any) => r && { hits: r.hits, total: r.total, commit: r.commit, hasNext: r.page.hasNext, cursor: r.page.cursor };

export async function scenario(log: Log): Promise<void> {
  const db = await api.open("main", SCHEMA);
  log("open schema", db.schema);
  await step(log, "write 60", () => db.write(Array.from({ length: 60 }, (_, i) => ({ type: "upsert", index: "issues", key: id(i + 1), document: issue(i + 1) }))));
  await step(log, "write notes", () => db.write(Array.from({ length: 20 }, (_, i) => ({ type: "upsert", index: "notes", key: `note-${i}`, document: { text: `note ${WORDS[i % 8]} ${i}`, n: i * 7 } }))));
  await step(log, "count", () => db.count("issues"));
  await step(log, "count eq", () => db.count("issues", { type: "eq", field: "team", value: "ENG" }));
  await step(log, "count and/not", () => db.count("issues", { type: "and", clauses: [{ type: "in", field: "team", values: ["ENG", "OPS"] }, { type: "not", clause: { type: "eq", field: "done", value: true } }] }));
  await queries(db, log, "live");

  // Paging with cursors, a stale cursor, read-your-writes.
  let after: string | undefined, pages = 0;
  do {
    const r = await step(log, `page ${pages}`, async () => hits(await db.query({ from: "issues", sort: [api.desc("priority")], limit: 7, total: true, after, select: ["team", "priority"] })));
    after = r?.cursor; pages++;
  } while (after && pages < 20);
  const first = await db.query({ from: "issues", limit: 5 });
  await db.write([{ type: "upsert", index: "issues", key: id(3), document: { ...issue(3), title: "rewritten login" } }, { type: "delete", index: "issues", key: id(4) }]);
  await step(log, "stale cursor", () => db.query({ from: "issues", limit: 5, after: first.page.cursor }));
  await step(log, "after rewrite", async () => hits(await db.query({ from: "issues", where: { type: "text", field: "title", query: "rewritten" } })));
  await step(log, "get", () => db.get("issues", id(3)));
  await step(log, "getMany", () => db.getMany("issues", [id(1), id(4), id(5), id(999)], { select: ["team"] }));
  await step(log, "get missing", () => db.get("issues", id(4)));
  await step(log, "batched writes", () => Promise.all([0, 1, 2].map(i => db.write([{ type: "upsert", index: "notes", key: `batch-${i}`, document: { text: "batched", n: 1000 + i } }]))));
  await step(log, "empty write", () => db.write([]));
  await step(log, "read batch", () => db.read([{ type: "count", index: "notes" }, { type: "get", index: "notes", key: "batch-1" }, { type: "query", query: { from: "notes", where: { type: "text", field: "text", query: "batched" }, sort: [api.asc("n")] } }]).then(r => [r[0], r[1], hits(r[2])]));
  await step(log, "readSnapshot", () => db.readSnapshot([{ type: "count", index: "issues" }]));
  await step(log, "builder", async () => hits(await db.query().from("issues").where({ type: "eq", field: "team", value: "DES" }).where({ type: "range", field: "priority", gte: 2 }).sort(api.asc("createdAt")).limit(4)));

  // Errors.
  await step(log, "unknown index", () => db.count("nope"));
  await step(log, "unknown field", () => db.query({ from: "issues", where: { type: "eq", field: "nope", value: "x" } }));
  await step(log, "range without flag", () => db.query({ from: "issues", where: { type: "range", field: "labels", gte: "a" } }));
  await step(log, "bad value", () => db.query({ from: "issues", where: { type: "eq", field: "priority", value: "x" } }));
  await step(log, "bad document", () => db.write([{ type: "upsert", index: "issues", key: id(1), document: { priority: 1.5 } }]));
  await step(log, "bad key", () => db.write([{ type: "upsert", index: "issues", key: "x", document: {} }]));
  await step(log, "groups text key", () => db.query({ from: "issues", select: { t: "title", n: api.count("*") }, groupBy: ["t"] }));

  // Transactions.
  const t1 = await db.transaction();
  await step(log, "tx read", () => t1.count("issues"));
  await step(log, "tx write", () => t1.write([{ type: "upsert", index: "issues", key: id(100), document: issue(100) }, { type: "delete", index: "issues", key: id(1) }]));
  await step(log, "tx sees own", async () => [await t1.count("issues"), await t1.get("issues", id(100)), await t1.get("issues", id(1))]);
  await step(log, "outside does not", async () => [await db.count("issues"), await db.get("issues", id(100))]);
  await step(log, "tx commit", () => t1.commit());
  await step(log, "after commit", async () => [await db.count("issues"), await db.get("issues", id(100))]);
  await step(log, "tx ended", () => t1.count("issues"));
  const ro = await db.transaction({ mode: "readonly" });
  await db.write([{ type: "upsert", index: "issues", key: id(101), document: issue(101) }]);
  await step(log, "readonly snapshot", async () => [await ro.count("issues"), await db.count("issues")]);
  await step(log, "readonly write", () => ro.write([{ type: "delete", index: "issues", key: id(2) }]));
  await ro.close();
  const a = await db.transaction(), b = await db.transaction();
  await a.get("issues", id(5)); await b.get("issues", id(5));
  await a.write([{ type: "upsert", index: "issues", key: id(5), document: { ...issue(5), priority: 4 } }]);
  await b.write([{ type: "upsert", index: "issues", key: id(5), document: { ...issue(5), priority: 0 } }]);
  await step(log, "first commit", () => a.commit());
  await step(log, "conflicting commit", () => b.commit());
  const ab = await db.transaction();
  await ab.write([{ type: "clear", index: "notes" }]);
  await ab.abort();
  await step(log, "after abort", () => db.count("notes"));
  await step(log, "scan", async () => { const out = []; for await (const h of db.scan("issues", { where: { type: "eq", field: "team", value: "OPS" }, select: [] }, { pageSize: 4 })) out.push(h.key); return out; });

  // Large documents: 3 MiB of JSON inline, and a write of more than 100,000 operations (staged in a write transaction).
  const big = "x".repeat(3 * 1024 * 1024);
  await step(log, "large document", () => db.write([{ type: "upsert", index: "issues", key: id(500), document: { ...issue(500), body: big } }]));
  await step(log, "large read", async () => { const d = (await db.get("issues", id(500))) as { body: string }; return d.body.length; });
  await step(log, "large hit", async () => { const r = await db.query({ from: "issues", where: { type: "eq", field: "team", value: issue(500).team }, sort: [api.desc("createdAt")], limit: 3 }); return r.hits.map((h: any) => [h.key, JSON.stringify(h.document).length]); });

  // Segments, schema change, reopen.
  await step(log, "flush", () => db.flush().then(() => "flushed"));
  await queries(db, log, "flushed");
  await step(log, "create index", () => db.unsafeCreateIndex("tags", { key: { type: "u64" }, fields: { name: { type: "string" } } }));
  await step(log, "write tags", () => db.write([{ type: "upsert", index: "tags", key: 7, document: { name: "seven" } }, { type: "upsert", index: "tags", key: 2, document: { name: "two" } }]));
  await step(log, "tags", async () => hits(await db.query({ from: "tags" })));
  await step(log, "delete index", () => db.unsafeDeleteIndex("notes"));
  await step(log, "deleted index", () => db.count("notes"));
  await step(log, "stats", async () => { const s = await db.stats(); return s.engine.indexes.map((i: any) => [i.name, i.liveDocuments]); });
  await db.close();
  await step(log, "closed", () => db.count("issues"));
  const again = await api.open("main");
  await step(log, "reopened schema", async () => Object.keys(again.schema));
  await queries(again, log, "reopened");
  await step(log, "reopened tags", async () => hits(await again.query({ from: "tags", sort: [api.desc("_key")] })));
  await step(log, "reopened large", async () => ((await again.get("issues", id(500))) as { body: string }).body.length);
  await again.close();
  await step(log, "schema mismatch", () => api.open("main", { other: { key: { type: "string" }, fields: {} } }));

  // More than 100,000 operations: staged through a write transaction (frames ≤ 4 MiB / 10,000 operations).
  const bulk = await api.open("bulk", { tags: { key: { type: "u64" }, fields: { t: { type: "string" } } } });
  const bigWrite = bulk.write(Array.from({ length: 100_001 }, (_, i) => ({ type: "upsert", index: "tags", key: i, document: { t: WORDS[i % 8] } })));
  const late = bulk.write([{ type: "upsert", index: "tags", key: 0, document: { t: "late" } }]); // issued after: must land after
  await step(log, "write 100,001", () => bigWrite);
  await step(log, "late write", () => late.then(r => r.operations));
  await step(log, "late write wins", async () => ((await bulk.get("tags", 0)) as { t: string }).t);
  await step(log, "bulk counts", async () => [await bulk.count("tags"), await bulk.count("tags", { type: "eq", field: "t", value: "crash" })]);
  await bulk.close();
  // Uploaded large documents: with uploadLargeDocuments, a document above 256 KiB goes to the worker in chunks.
  const ls = await api.open("sources", { docs: { key: { type: "string" }, fields: { kind: { type: "string" }, body: { type: "string", index: false } } } }, { uploadLargeDocuments: true });
  const huge = (n: number) => ({ kind: n % 2 ? "odd" : "even", body: `${n}:` + "y".repeat(1_500_000 + n) });
  await step(log, "source write", () => ls.write([{ type: "upsert", index: "docs", key: "big-1", document: huge(1) }, { type: "upsert", index: "docs", key: "small", document: { kind: "odd", body: "s" } }, { type: "upsert", index: "docs", key: "big-2", document: huge(2) }]));
  const lens = (docs: unknown[]) => docs.map(d => (d ? (d as { body: string }).body.length : null));
  const sourceReads = async (label: string, d: api.Database) => {
    await step(log, `${label} get`, async () => lens(await d.getMany("docs", ["big-1", "small", "big-2", "none"])));
    await step(log, `${label} query`, async () => { const r = await d.query({ from: "docs", where: { type: "eq", field: "kind", value: "odd" }, total: true }); return [r.total, r.hits.map((h: any) => h.key), lens(r.hits.map((h: any) => h.document))]; });
    await step(log, `${label} count`, () => d.count("docs"));
  };
  await sourceReads("sources", ls);
  await step(log, "source overwrite", () => ls.write([{ type: "upsert", index: "docs", key: "big-1", document: { kind: "even", body: "now small" } }, { type: "delete", index: "docs", key: "big-2" }]));
  await sourceReads("overwritten", ls);
  await step(log, "source flush", () => ls.flush().then(() => "flushed"));
  await step(log, "source write 2", () => ls.write([{ type: "upsert", index: "docs", key: "big-3", document: huge(3) }]));
  await sourceReads("flushed", ls);
  await ls.close();
  const ls2 = await api.open("sources", undefined, { uploadLargeDocuments: true });
  await sourceReads("sources reopened", ls2);
  await step(log, "big-3 body", async () => ((await ls2.get("docs", "big-3")) as { body: string }).body.slice(0, 8));
  await ls2.close();
  await step(log, "databases", () => api.databases());
  await step(log, "remove", () => api.removeDatabase("bulk"));
  await step(log, "databases after", () => api.databases());
}

/** The same queries at several points: filters, sorts, text, projection, groups. */
async function queries(db: api.Database, log: Log, at: string): Promise<void> {
  const q = (label: string, r: Parameters<api.Database["query"]>[0]) => step(log, `${at} ${label}`, async () => { const x = await db.query(r!); return "groups" in x ? x : hits(x); });
  await q("all", { from: "issues", limit: 5, total: true });
  await q("eq sort", { from: "issues", where: { type: "eq", field: "team", value: "ENG" }, sort: [api.asc("priority"), api.desc("createdAt")], limit: 6, total: true });
  await q("text", { from: "issues", where: { type: "text", field: "title", query: "login bug" }, limit: 8, total: true, select: ["title"] });
  await q("text and", { from: "issues", where: { type: "text", field: "title", query: "login crash", operator: "and" }, select: [] });
  await q("range", { from: "issues", where: { type: "range", field: "createdAt", gte: "2024-03-01T00:00:00Z", lt: "2024-06-01T00:00:00Z" }, sort: [api.desc("createdAt")], limit: 5 });
  await q("in/exists", { from: "issues", where: { type: "or", clauses: [{ type: "in", field: "labels", values: ["a"] }, { type: "not", clause: { type: "exists", field: "estimate" } }] }, limit: 4, select: ["labels"] });
  await q("key in", { from: "issues", where: { type: "in", field: "_key", values: [id(2), id(9), id(4)] }, select: [] });
  await q("groups", { from: "issues", select: { team: "team", n: api.count("*"), est: api.sum("estimate"), avg: api.avg("estimate"), lo: api.min("priority"), hi: api.max("createdAt") }, groupBy: ["team"], orderBy: [api.desc("n")], count: true });
  await q("groups month", { from: "issues", where: { type: "eq", field: "done", value: false }, select: { m: api.dateTrunc("createdAt", "month"), l: api.unnest("labels"), n: api.count("*") }, groupBy: ["m", "l"], having: { gte: { n: 2 } }, limit: 20 });
}
