// The same store on plain IndexedDB, written the way you would without a query engine: an index per sort order, a
// compound [team, status] index for counts, multiEntry indexes for labels and for title words (the usual full-text
// workaround), cursors for paging, and JavaScript for whatever an index cannot answer. It has no relevance ranking:
// search results come back in the chosen sort (relevance falls back to "updated").
import { STATUSES, type Issue } from "../../../bench/src/dataset.ts";
import { row, words, type Engine, type Filters, type Page, type View } from "./engine.ts";

const NAME = "issue-tracker-idb";
type Rec = Issue & { words: string[] };
const INDEX = { relevance: "updatedAt", updated: "updatedAt", priority: "priority", created: "createdAt" } as const;
const DIR = { relevance: "prev", updated: "prev", priority: "next", created: "prev" } as const;

const req = <T>(r: IDBRequest<T>) => new Promise<T>((ok, no) => { r.onsuccess = () => ok(r.result); r.onerror = () => no(r.error); });
const done = (t: IDBTransaction) => new Promise<void>((ok, no) => { t.oncomplete = () => ok(); t.onerror = t.onabort = () => no(t.error); });

function matches(f: Filters, d: Issue, withStatus = true): boolean {
  return (!f.teams.length || f.teams.includes(d.team)) && (!withStatus || !f.statuses.length || f.statuses.includes(d.status))
    && (!f.labels.length || d.labels.some(l => f.labels.includes(l)));
}
const sortValue = (f: Filters, d: Issue) => d[INDEX[f.sort]];
function compare(f: Filters) {
  const dir = DIR[f.sort] === "prev" ? -1 : 1;
  return (a: Issue, b: Issue) => { const x = sortValue(f, a), y = sortValue(f, b); return x < y ? -dir : x > y ? dir : a.id < b.id ? -dir : a.id > b.id ? dir : 0; };
}

export class Idb implements Engine {
  readonly name = "IndexedDB";
  private constructor(private db: IDBDatabase) {}
  static async open(): Promise<Idb> {
    const r = indexedDB.open(NAME, 1);
    r.onupgradeneeded = () => {
      const s = r.result.createObjectStore("issues", { keyPath: "id" });
      s.createIndex("updatedAt", "updatedAt");
      s.createIndex("createdAt", "createdAt");
      s.createIndex("priority", "priority");
      s.createIndex("status", "status");
      s.createIndex("team_status", ["team", "status"]);
      s.createIndex("labels", "labels", { multiEntry: true });
      s.createIndex("words", "words", { multiEntry: true });
    };
    return new Idb(await req(r));
  }
  private store(mode: IDBTransactionMode = "readonly") { return this.db.transaction("issues", mode).objectStore("issues"); }

  count() { return req(this.store().count()); }
  async load(docs: Issue[]) {
    const t = this.db.transaction("issues", "readwrite"), s = t.objectStore("issues");
    for (const d of docs) s.put({ ...d, words: [...new Set(words(d.title))] });
    await done(t);
  }

  /** Every issue matching the filter's text and labels/teams parts, or undefined when indexes can count it directly. */
  private async candidates(f: Filters, s: IDBObjectStore): Promise<Issue[] | undefined> {
    if (f.words.length) {
      // Intersect the key sets of each word, then fetch the documents.
      const sets = await Promise.all([...new Set(f.words)].map(w => req(s.index("words").getAllKeys(w))));
      sets.sort((a, b) => a.length - b.length);
      let keys = sets[0] ?? [];
      for (const other of sets.slice(1)) { const o = new Set(other.map(String)); keys = keys.filter(k => o.has(String(k))); }
      return (await Promise.all(keys.map(k => req(s.get(k))))).filter(d => matches(f, d, false));
    }
    if (f.labels.length) {
      const seen = new Map<string, Issue>();
      for (const l of f.labels) for (const d of await req(s.index("labels").getAll(l)) as Issue[]) if (matches(f, d, false)) seen.set(d.id, d);
      return [...seen.values()];
    }
    return undefined;
  }

  async view(f: Filters, limit: number): Promise<View> {
    const s = this.store(), docs = await this.candidates(f, s), counts: Record<string, number> = {};
    if (docs) {
      for (const d of docs) counts[d.status] = (counts[d.status] ?? 0) + 1;
      const list = docs.filter(d => matches(f, d)).sort(compare(f));
      return { rows: list.slice(0, limit).map(d => row(d.id, d)), next: list.length > limit ? { list, at: limit } : undefined, total: list.length, counts };
    }
    // Teams and statuses only: the compound index counts without reading documents.
    await Promise.all(STATUSES.map(async st => {
      const n = await Promise.all((f.teams.length ? f.teams : [null]).map(t =>
        req(t === null ? s.index("status").count(st) : s.index("team_status").count([t, st]))));
      if (n.reduce((a, b) => a + b, 0)) counts[st] = n.reduce((a, b) => a + b, 0);
    }));
    const total = (f.statuses.length ? f.statuses : STATUSES).reduce((a, st) => a + (counts[st] ?? 0), 0);
    return { ...await this.walk(f, this.store(), undefined, limit), total, counts };
  }

  async more(f: Filters, next: unknown, limit: number): Promise<Page> {
    const n = next as { list?: Issue[]; at?: number; key?: IDBValidKey; id?: string };
    if (n.list) return { rows: n.list.slice(n.at, n.at! + limit).map(d => row(d.id, d)), next: n.list.length > n.at! + limit ? { list: n.list, at: n.at! + limit } : undefined };
    return this.walk(f, this.store(), n, limit);
  }

  /** Walk the sort order's index with a cursor from just after `from`, keeping matching documents. */
  private walk(f: Filters, s: IDBObjectStore, from: { key?: IDBValidKey; id?: string } | undefined, limit: number): Promise<Page> {
    return new Promise((ok, no) => {
      const out: Issue[] = [], r = s.index(INDEX[f.sort]).openCursor(null, DIR[f.sort]);
      let positioned = !from;
      r.onerror = () => no(r.error);
      r.onsuccess = () => {
        const c = r.result;
        if (!c) return ok({ rows: out.map(d => row(d.id, d)) });
        if (!positioned) { positioned = true; return c.continuePrimaryKey(from!.key!, from!.id!); }
        if (from && c.primaryKey === from.id) return c.continue();
        const d = c.value as Issue;
        if (matches(f, d)) {
          if (out.length === limit) return ok({ rows: out.map(d => row(d.id, d)), next: { key: sortValue(f, out[limit - 1]!), id: out[limit - 1]!.id } });
          out.push(d);
        }
        c.continue();
      };
    });
  }

  async get(id: string) { const d = await req(this.store().get(id)) as Rec | undefined; if (!d) return null; const { words: _, ...doc } = d; return doc; }
  async update(id: string, patch: Partial<Issue>) {
    const t = this.db.transaction("issues", "readwrite"), s = t.objectStore("issues");
    const d = await req(s.get(id)) as Rec | undefined;
    if (!d) return null;
    const next = { ...d, ...patch, updatedAt: new Date().toISOString() };
    s.put(next);
    await done(t);
    const { words: _, ...doc } = next;
    return doc;
  }
  async remove() { this.db.close(); await req(indexedDB.deleteDatabase(NAME)); }
}
