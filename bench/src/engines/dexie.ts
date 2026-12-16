// Dexie.js over IndexedDB with the same indexes as the raw adapter. Load uses bulkPut, updates use Table.update (a
// partial change), text search uses Dexie's documented full-text pattern: a multiEntry "*words" index.
import Dexie, { type Table } from "dexie";
import { STATUSES, type Issue } from "../dataset.ts";
import { PAGE, TOP, byUpdatedDescId, words, type Engine } from "./engine.ts";

type Row = Issue & { words: string[] };
const row = (d: Issue): Row => ({ ...d, words: words(d.title) });
const issue = (r: Row | undefined): Issue | null => { if (!r) return null; const { words: _, ...d } = r; return d; };
const intersect = (a: string[], b: string[]) => { const s = new Set(b); return a.filter(k => s.has(k)); };

export function create(): Engine {
  let db: Dexie, t: Table<Row, string>;
  return {
    async open() {
      db = new Dexie("bench");
      db.version(1).stores({ issues: "id, [team+status+updatedAt], team, *labels, updatedAt, *words" });
      await db.open();
      t = db.table("issues");
    },
    async load(docs) { await t.bulkPut(docs.map(row)); },
    total: () => t.count(),
    async get(id) { return issue(await t.get(id)); },
    async page(team, statuses) {
      const parts = await Promise.all([...new Set(statuses)].map(s =>
        t.where("[team+status+updatedAt]").between([team, s, Dexie.minKey], [team, s, Dexie.maxKey]).reverse().limit(PAGE + 1).toArray()));
      return parts.flat().sort(byUpdatedDescId).slice(0, PAGE).map(d => d.id);
    },
    async count(team, label) {
      const [a, b] = await Promise.all([t.where("labels").equals(label).primaryKeys(), t.where("team").equals(team).primaryKeys()]);
      return intersect(a, b).length;
    },
    async groups(team) {
      const n = await Promise.all(STATUSES.map(s => t.where("[team+status+updatedAt]").between([team, s, Dexie.minKey], [team, s, Dexie.maxKey]).count()));
      return Object.fromEntries(STATUSES.map((s, k) => [s, n[k]!]).filter(([, c]) => c));
    },
    async search(ws) {
      return db.transaction("r", t, async () => {
        const keys = (await Promise.all(ws.map(w => t.where("words").equals(w).primaryKeys()))).reduce(intersect);
        const top = await t.bulkGet(keys.slice(0, TOP));
        return { total: keys.length, ids: top.map(r => r!.id) };
      });
    },
    range: (from, to) => t.where("updatedAt").between(from, to, true, false).count(),
    async update(doc, status, updatedAt) { await t.update(doc.id, { status, updatedAt }); },
    async close() { db.close(); },
  };
}
