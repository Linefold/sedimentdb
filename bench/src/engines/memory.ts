// The reference: plain JS objects in a Map, every query a scan over them. No persistence, no worker, no copies, so it is
// a floor for the work itself, not a database. Its answers are the ones every other engine is checked against.
import type { Issue } from "../dataset.ts";
import { PAGE, TOP, byUpdatedDescId, words, type Engine } from "./engine.ts";

// The map outlives open/close within one page; `reopen` (a new page) starts empty, so the runner skips it for memory.
const store = new Map<string, Issue>();

export function create(): Engine {
  const all = () => store.values();
  return {
    async open() {},
    async load(docs) { for (const d of docs) store.set(d.id, d); },
    async total() { return store.size; },
    async get(id) { return store.get(id) ?? null; },
    async page(team, statuses) {
      const out: Issue[] = [];
      for (const d of all()) if (d.team === team && statuses.includes(d.status)) out.push(d);
      return out.sort(byUpdatedDescId).slice(0, PAGE).map(d => d.id);
    },
    async count(team, label) { let n = 0; for (const d of all()) if (d.team === team && d.labels.includes(label)) n++; return n; },
    async groups(team) {
      const g: Record<string, number> = {};
      for (const d of all()) if (d.team === team) g[d.status] = (g[d.status] ?? 0) + 1;
      return g;
    },
    async search(ws) {
      const hits: Issue[] = [];
      for (const d of all()) { const t = words(d.title); if (ws.every(w => t.includes(w))) hits.push(d); }
      return { total: hits.length, ids: hits.slice(0, TOP).map(d => d.id) };
    },
    async range(from, to) { let n = 0; for (const d of all()) if (d.updatedAt >= from && d.updatedAt < to) n++; return n; },
    async update(doc, status, updatedAt) { store.set(doc.id, { ...doc, status, updatedAt }); },
    async close() {},
  };
}
