// The sedimentdb store: one index, the shared benchmark schema, every list view = one read of two queries.
import { open, asc, desc, count, type Database, type Schema } from "sedimentdb";
import { SEDIMENT_SCHEMA, type Issue } from "../../../bench/src/dataset.ts";
import { row, type Engine, type Filters, type Page, type Row, type View } from "./engine.ts";

const NAME = "issue-tracker";
const SELECT = ["title", "team", "status", "priority", "labels", "updatedAt", "assignee"];
const SORT = { relevance: undefined, updated: [desc("updatedAt")], priority: [asc("priority")], created: [desc("createdAt")] };

function where(f: Filters, withStatus: boolean) {
  const c: unknown[] = [];
  if (f.words.length) c.push({ type: "text", field: "title", query: f.words.join(" "), operator: "and" });
  if (f.teams.length) c.push({ type: "in", field: "team", values: f.teams });
  if (withStatus && f.statuses.length) c.push({ type: "in", field: "status", values: f.statuses });
  if (f.labels.length) c.push({ type: "in", field: "labels", values: f.labels });
  return c.length > 1 ? { type: "and", clauses: c } : c[0];
}
// With words and no explicit sort, sedimentdb ranks by BM25 score (then key).
const list = (f: Filters, limit: number) =>
  ({ from: "issues", where: where(f, true), sort: f.sort === "relevance" && !f.words.length ? SORT.updated : SORT[f.sort], select: SELECT, limit });
const rows = (r: { hits: { key: string | number; document: unknown }[] }) => r.hits.map(h => row(String(h.key), h.document as Row));

export class Sediment implements Engine {
  readonly name = "sedimentdb";
  private constructor(readonly db: Database) {}
  static async open(): Promise<Sediment> { return new Sediment(await open(NAME, SEDIMENT_SCHEMA as unknown as Schema)); }

  count() { return this.db.count("issues"); }
  async load(docs: Issue[]) { await this.db.write(docs.map(d => ({ type: "upsert", index: "issues", key: d.id, document: d }))); }

  async view(f: Filters, limit: number): Promise<View> {
    // One round trip, one snapshot: the page with its total, and the counts per status.
    const [page, groups] = await this.db.read([
      { type: "query", query: { ...list(f, limit), total: true } },
      { type: "query", query: { from: "issues", where: where(f, false), select: { status: "status", n: count("*") }, groupBy: ["status"] } },
    ]) as [any, { groups: { status: string; n: number }[] }];
    return { rows: rows(page), next: page.page.cursor, total: page.total, counts: Object.fromEntries(groups.groups.map(g => [g.status, g.n])) };
  }
  async more(f: Filters, next: unknown, limit: number): Promise<Page> {
    const page = await this.db.query({ ...list(f, limit), after: next as string });
    return { rows: rows(page), next: page.page.cursor };
  }
  async get(id: string) { return (await this.db.get("issues", id)) as Issue | null; }
  async update(id: string, patch: Partial<Issue>) {
    // Read, change and write in one transaction: a concurrent change of the same issue (another tab) fails the commit
    // with CONFLICT instead of being overwritten.
    const tx = await this.db.transaction();
    try {
      const doc = (await tx.get("issues", id)) as Issue | null;
      if (!doc) return null;
      const next = { ...doc, ...patch, updatedAt: new Date().toISOString() };
      await tx.write([{ type: "upsert", index: "issues", key: id, document: next }]);
      await tx.commit();
      return next;
    } finally { await tx.close(); }
  }
  async remove() { await this.db.delete(); }
}
