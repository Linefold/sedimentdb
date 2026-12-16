// PGlite (Postgres in wasm) through PGliteWorker, its documented way to run in a worker, on OPFS. Load = one
// INSERT … SELECT FROM jsonb_populate_recordset per 1,000 documents (one statement, one transaction); queries use
// parameters; text search is a stored tsvector ('simple' configuration: no stemming, no stop words) with a GIN index;
// labels are a text[] with a GIN index.
import { PGliteWorker } from "@electric-sql/pglite/worker";
import type { Issue } from "../dataset.ts";
import { PAGE, TOP, type Engine } from "./engine.ts";

export const PG_FS = "opfs-ahp";
const COLS = `id, title, description, team, status, priority, assignee, labels, estimate, "createdAt", "updatedAt", comments`;
const SCHEMA = `
CREATE TABLE IF NOT EXISTS issues(id uuid PRIMARY KEY, title text NOT NULL, description text NOT NULL, team text NOT NULL,
  status text NOT NULL, priority int NOT NULL, assignee text, labels text[] NOT NULL, estimate double precision,
  "createdAt" text NOT NULL, "updatedAt" text NOT NULL, comments int NOT NULL,
  tsv tsvector GENERATED ALWAYS AS (to_tsvector('simple', title)) STORED);
CREATE INDEX IF NOT EXISTS issues_team_status_updated ON issues(team, status, "updatedAt");
CREATE INDEX IF NOT EXISTS issues_updated ON issues("updatedAt");
CREATE INDEX IF NOT EXISTS issues_labels ON issues USING gin(labels);
CREATE INDEX IF NOT EXISTS issues_tsv ON issues USING gin(tsv);`;

export function create(): Engine {
  let pg: PGliteWorker;
  const rows = async (sql: string, params: unknown[] = []) => (await pg.query<any>(sql, params)).rows;
  const one = async (sql: string, params: unknown[] = []) => Object.values((await rows(sql, params))[0])[0] as number;
  return {
    async open() {
      const w = new Worker(new URL(`./pglite-worker.js?pgfs=${PG_FS}`, import.meta.url), { type: "module" });
      pg = await PGliteWorker.create(w);
      await pg.exec(SCHEMA);
    },
    async load(docs) { await pg.query(`INSERT INTO issues(${COLS}) SELECT ${COLS} FROM jsonb_populate_recordset(null::issues, $1::jsonb)`, [JSON.stringify(docs)]); },
    total: () => one("SELECT count(*)::int FROM issues"),
    async get(id) {
      const r = (await rows(`SELECT ${COLS} FROM issues WHERE id = $1`, [id]))[0];
      return r ? (r as Issue) : null;
    },
    async page(team, statuses) {
      return (await rows(`SELECT id FROM issues WHERE team = $1 AND status = ANY($2::text[]) ORDER BY "updatedAt" DESC, id ASC LIMIT ${PAGE}`, [team, statuses])).map(r => r.id);
    },
    count: (team, label) => one("SELECT count(*)::int FROM issues WHERE team = $1 AND labels @> ARRAY[$2]::text[]", [team, label]),
    async groups(team) { return Object.fromEntries((await rows("SELECT status, count(*)::int AS n FROM issues WHERE team = $1 GROUP BY status", [team])).map(r => [r.status, r.n])); },
    async search(ws) {
      const q = ws.join(" ");
      const total = await one("SELECT count(*)::int FROM issues WHERE tsv @@ plainto_tsquery('simple', $1)", [q]);
      const ids = (await rows(`SELECT id FROM issues WHERE tsv @@ plainto_tsquery('simple', $1) ORDER BY ts_rank(tsv, plainto_tsquery('simple', $1)) DESC LIMIT ${TOP}`, [q])).map(r => r.id);
      return { total, ids };
    },
    range: (from, to) => one(`SELECT count(*)::int FROM issues WHERE "updatedAt" >= $1 AND "updatedAt" < $2`, [from, to]),
    async update(doc, status, updatedAt) { await pg.query(`UPDATE issues SET status = $1, "updatedAt" = $2 WHERE id = $3`, [status, updatedAt, doc.id]); },
    async close() { await pg.close(); },
  };
}
