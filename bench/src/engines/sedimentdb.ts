// sedimentdb: the engine in its worker on OPFS, the client on the main thread. Bulk load = one write() of 1,000 upserts
// (one WAL frame, one commit); queries use the schema's keyword, sort, range and text indexes.
import { open, count as countAll, desc, asc, type Database } from "sedimentdb";
import { SEDIMENT_SCHEMA, type Issue } from "../dataset.ts";
import { PAGE, TOP, type Engine } from "./engine.ts";

export function create(durability: "strict" | "relaxed"): Engine {
  let db: Database;
  const eq = (field: string, value: unknown) => ({ type: "eq", field, value });
  return {
    async open() { db = await open("bench", SEDIMENT_SCHEMA, { durability }); },
    async load(docs) { await db.write(docs.map(d => ({ type: "upsert", index: "issues", key: d.id, document: d }))); },
    total: () => db.count("issues"),
    async get(id) { return (await db.get("issues", id)) as Issue | null; },
    async page(team, statuses) {
      const r = await db.query({ from: "issues", where: { type: "and", clauses: [eq("team", team), { type: "in", field: "status", values: statuses }] },
        sort: [desc("updatedAt"), asc("_key")], limit: PAGE });
      return r.hits.map((h: { key: string }) => h.key);
    },
    count: (team, label) => db.count("issues", { type: "and", clauses: [eq("team", team), eq("labels", label)] }),
    async groups(team) {
      const r = await db.query({ from: "issues", where: eq("team", team), select: { status: "status", n: countAll("*") }, groupBy: ["status"] });
      return Object.fromEntries(r.groups.map((g: { status: string; n: number }) => [g.status, g.n]));
    },
    async search(ws) {
      const r = await db.query({ from: "issues", where: { type: "text", field: "title", query: ws.join(" "), operator: "and" }, sort: [desc("_score")], limit: TOP, total: true });
      return { total: r.total, ids: r.hits.map((h: { key: string }) => h.key) };
    },
    range: (from, to) => db.count("issues", { type: "range", field: "updatedAt", gte: from, lt: to }),
    async update(doc, status, updatedAt) { await db.write([{ type: "upsert", index: "issues", key: doc.id, document: { ...doc, status, updatedAt } }]); },
    close: () => db.close(),
  };
}
