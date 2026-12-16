// The benchmark page. The runner (run.ts) opens it once per phase with ?engine=&size=&phase=[&smoke=1]; it answers
// through `window.__bench`, a promise of { timings (ms), answers } that the runner compares across engines.
//   load    open an empty database, insert all documents in batches of 1,000, count them, close
//   reopen  (a fresh page load on the same storage) import the adapter, open, first `page` query; timed as one
//   run     open, then every read and write op: warm-up calls first (untimed), then the timed calls
//   all     load + run in one page (the in-memory reference, which keeps nothing across pages)
import { issues, queries, STATUSES, type Issue } from "./dataset.ts";
import { words, type Engine } from "./engines/engine.ts";

const ENGINES: Record<string, () => Promise<Engine>> = {
  sedimentdb: () => import("./engines/sedimentdb.ts").then(m => m.create("strict")),
  "sedimentdb-relaxed": () => import("./engines/sedimentdb.ts").then(m => m.create("relaxed")),
  indexeddb: () => import("./engines/indexeddb.ts").then(m => m.create()),
  dexie: () => import("./engines/dexie.ts").then(m => m.create()),
  sqlite: () => import("./engines/sqlite.ts").then(m => m.create()),
  pglite: () => import("./engines/pglite.ts").then(m => m.create()),
  memory: () => import("./engines/memory.ts").then(m => m.create()),
};

const p = new URLSearchParams(location.search);
const name = p.get("engine")!, size = Number(p.get("size")), phase = p.get("phase")!, smoke = p.get("smoke") === "1";
// Warm-up and timed calls per op.
const N = smoke ? { warm: 2, reads: 10, gets: 20, updates: 20 } : { warm: 10, reads: 50, gets: 500, updates: 200 };
const BATCH = 1000, DAY = 86_400_000;
const FIELDS = ["id", "title", "description", "team", "status", "priority", "assignee", "labels", "estimate", "createdAt", "updatedAt", "comments"] as const;
/** A document as comparable text, independent of key order and of extra stored fields. */
const canon = (d: Issue | null) => d && JSON.stringify(FIELDS.map(f => d[f] ?? null));
const sorted = (o: Record<string, number>) => Object.fromEntries(Object.entries(o).sort(([a], [b]) => (a < b ? -1 : 1)));

async function timed<T, A>(items: T[], warm: number, fn: (x: T, i: number) => Promise<A>) {
  const ms: number[] = [], answers: A[] = [];
  for (let i = 0; i < items.length; i++) {
    const t0 = performance.now();
    const a = await fn(items[i]!, i);
    const t = performance.now() - t0;
    if (i >= warm) { ms.push(t); answers.push(a); }
  }
  return { ms, answers };
}

async function main() {
  const docs = issues(size, 1);
  const qs = queries(docs, N.warm + N.reads, 99);
  const out: { timings: Record<string, number[]>; answers: Record<string, unknown[]>; params: Record<string, unknown[]> } = { timings: {}, answers: {}, params: {} };
  const record = (op: string, r: { ms: number[]; answers: unknown[] }, params: unknown[]) => { out.timings[op] = r.ms; out.answers[op] = r.answers; out.params[op] = params; };

  if (phase === "reopen") {
    const q = qs[0]!, t0 = performance.now();
    const e = await ENGINES[name]!();
    await e.open();
    const ids = await e.page(q.team, q.statuses);
    record("reopen", { ms: [performance.now() - t0], answers: [ids] }, [{ team: q.team, statuses: q.statuses }]);
    return out; // no close: a reload does not close either
  }

  const e = await ENGINES[name]!();
  await e.open();
  if (phase === "load" || phase === "all") {
    const batches: Issue[][] = [];
    for (let i = 0; i < docs.length; i += BATCH) batches.push(docs.slice(i, i + BATCH));
    const t0 = performance.now();
    const b = await timed(batches, 0, x => e.load(x));
    out.timings.load = [performance.now() - t0];
    out.timings.loadBatch = b.ms;
    out.answers.load = [await e.total()];
    out.params.load = [{ n: size }];
    if (phase === "load") { await e.close(); return out; }
    // The reference answer of `reopen` (memory cannot reopen; its first page after load stands in, untimed).
    out.answers.reopen = [await e.page(qs[0]!.team, qs[0]!.statuses)];
  }

  const reads = qs.slice(N.warm);
  const getIds = queries(docs, N.warm + N.gets, 7).map(q => q.id);
  record("get", await timed(getIds, N.warm, async id => canon(await e.get(id))), getIds.slice(N.warm));
  record("page", await timed(qs, N.warm, q => e.page(q.team, q.statuses)), reads.map(q => ({ team: q.team, statuses: q.statuses })));
  record("count", await timed(qs, N.warm, q => e.count(q.team, q.label)), reads.map(q => ({ team: q.team, label: q.label })));
  record("groups", await timed(qs, N.warm, async q => sorted(await e.groups(q.team))), reads.map(q => ({ team: q.team })));
  // Only the match count is compared: relevance orders differ by design (BM25, FTS5 rank, ts_rank, key order).
  record("search", await timed(qs, N.warm, async q => (await e.search(words(q.text))).total), reads.map(q => ({ text: q.text })));
  const to = (q: (typeof qs)[number]) => new Date(Date.parse(q.from) + q.days * DAY).toISOString();
  record("range", await timed(qs, N.warm, q => e.range(q.from, to(q))), reads.map(q => ({ from: q.from, to: to(q) })));

  // Sequential single-document updates; the adapter gets the current version of the document, as an app holds it.
  const current = new Map(docs.map(d => [d.id, d]));
  const upd = queries(docs, N.warm + N.updates, 5).map((q, i) => ({ id: q.id, status: STATUSES[i % STATUSES.length]!, updatedAt: new Date(Date.UTC(2026, 0, 1) + i * 1000).toISOString() }));
  const u = await timed(upd, N.warm, async x => {
    const doc = current.get(x.id)!;
    await e.update(doc, x.status, x.updatedAt);
    current.set(x.id, { ...doc, status: x.status, updatedAt: x.updatedAt });
    return null;
  });
  out.timings.update = u.ms;
  const touched = [...new Set(upd.map(x => x.id))].sort();
  out.answers.update = await Promise.all(touched.map(async id => canon(await e.get(id))));
  out.params.update = touched;
  out.answers.updatePage = [await e.page(qs[0]!.team, qs[0]!.statuses), await e.total()];
  out.params.updatePage = ["page and total after the updates"];
  await e.close();
  return out;
}

(window as any).__bench = main();
