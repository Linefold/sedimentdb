// Raw IndexedDB, written the way the API is meant to be used: one transaction per batch or query, the indexes a query
// needs (compound [team,status,updatedAt], team, multiEntry labels, updatedAt, multiEntry words for text search), key
// ranges and counts on indexes, getAllKeys / getAllRecords instead of cursors where they exist. Durability "default".
import type { Issue } from "../dataset.ts";
import { PAGE, TOP, byUpdatedDescId, words, type Engine } from "./engine.ts";
import { STATUSES } from "../dataset.ts";

type Row = Issue & { words: string[] };
const req = <T>(r: IDBRequest<T>) => new Promise<T>((resolve, reject) => { r.onsuccess = () => resolve(r.result); r.onerror = () => reject(r.error); });
const done = (tx: IDBTransaction) => new Promise<void>((resolve, reject) => { tx.oncomplete = () => resolve(); tx.onerror = tx.onabort = () => reject(tx.error); });
const row = (d: Issue): Row => ({ ...d, words: words(d.title) });
const issue = (r: Row | undefined): Issue | null => { if (!r) return null; const { words: _, ...d } = r; return d; };
const intersect = (a: IDBValidKey[], b: IDBValidKey[]) => { const s = new Set(b as string[]); return (a as string[]).filter(k => s.has(k)); };
// Chromium 141+ has IDBIndex.getAllRecords({ query, count, direction }): a page in one request instead of a cursor.
const hasRecords = typeof IDBIndex !== "undefined" && "getAllRecords" in IDBIndex.prototype;

export function create(): Engine {
  let db: IDBDatabase;
  const tx = (mode: IDBTransactionMode = "readonly") => db.transaction("issues", mode, { durability: "default" });
  const ix = (t: IDBTransaction, name: string) => t.objectStore("issues").index(name);
  return {
    async open() {
      const r = indexedDB.open("bench", 1);
      r.onupgradeneeded = () => {
        const s = r.result.createObjectStore("issues", { keyPath: "id" });
        s.createIndex("team_status_updated", ["team", "status", "updatedAt"]);
        s.createIndex("team", "team");
        s.createIndex("labels", "labels", { multiEntry: true });
        s.createIndex("updatedAt", "updatedAt");
        s.createIndex("words", "words", { multiEntry: true });
      };
      db = await req(r);
    },
    async load(docs) {
      const t = tx("readwrite"), s = t.objectStore("issues");
      for (const d of docs) s.put(row(d));
      await done(t);
    },
    total: () => req(tx().objectStore("issues").count()),
    async get(id) { return issue(await req(tx().objectStore("issues").get(id))); },
    async page(team, statuses) {
      // One reverse scan per status over [team, status, updatedAt], at most 50 each, then merge.
      const t = tx(), i = ix(t, "team_status_updated");
      const parts = await Promise.all([...new Set(statuses)].map(async s => {
        const query = IDBKeyRange.bound([team, s, ""], [team, s, "\uffff"]);
        if (hasRecords) return ((await req((i as any).getAllRecords({ query, count: PAGE + 1, direction: "prev" }))) as { value: Row }[]).map(r => r.value);
        const out: Row[] = [];
        await new Promise<void>((resolve, reject) => {
          const c = i.openCursor(query, "prev");
          c.onerror = () => reject(c.error);
          c.onsuccess = () => { const cur = c.result; if (!cur || out.length > PAGE) return resolve(); out.push(cur.value); cur.continue(); };
        });
        return out;
      }));
      return parts.flat().sort(byUpdatedDescId).slice(0, PAGE).map(d => d.id);
    },
    async count(team, label) {
      const t = tx();
      const [a, b] = await Promise.all([req(ix(t, "labels").getAllKeys(label)), req(ix(t, "team").getAllKeys(team))]);
      return intersect(a, b).length;
    },
    async groups(team) {
      const t = tx(), i = ix(t, "team_status_updated");
      const n = await Promise.all(STATUSES.map(s => req(i.count(IDBKeyRange.bound([team, s, ""], [team, s, "\uffff"])))));
      return Object.fromEntries(STATUSES.map((s, k) => [s, n[k]!]).filter(([, c]) => c));
    },
    async search(ws) {
      // The multiEntry words index: primary keys per word, intersected; IndexedDB has no ranking, so the "top 20" are
      // the first 20 matches in key order, read in the same transaction.
      const t = tx(), i = ix(t, "words");
      const keys = (await Promise.all(ws.map(w => req(i.getAllKeys(w))))).reduce(intersect);
      const s = t.objectStore("issues");
      const top = await Promise.all(keys.slice(0, TOP).map(k => req(s.get(k))));
      return { total: keys.length, ids: top.map(r => (r as Row).id) };
    },
    range: (from, to) => req(tx().objectStore("issues").index("updatedAt").count(IDBKeyRange.bound(from, to, false, true))),
    async update(doc, status, updatedAt) {
      const t = tx("readwrite");
      t.objectStore("issues").put(row({ ...doc, status, updatedAt }));
      await done(t);
    },
    async close() { db.close(); },
  };
}
