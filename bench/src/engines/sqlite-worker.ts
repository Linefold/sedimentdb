// The SQLite engine's worker: @sqlite.org/sqlite-wasm on OPFS through the opfs-sahpool VFS (sync access handles, no
// SharedArrayBuffer needed). Prepared statements are made once and reused; each load batch is one transaction; an
// update is one autocommit UPDATE. Text search is an FTS5 table over title (external content, unicode61 tokenizer).
import sqlite3InitModule from "@sqlite.org/sqlite-wasm";
import type { Issue } from "../dataset.ts";
import { PAGE, TOP } from "./engine.ts";

const COLS = ["id", "title", "description", "team", "status", "priority", "assignee", "labels", "estimate", "createdAt", "updatedAt", "comments"];
const SCHEMA = `
CREATE TABLE IF NOT EXISTS issues(id TEXT PRIMARY KEY, title TEXT NOT NULL, description TEXT NOT NULL, team TEXT NOT NULL,
  status TEXT NOT NULL, priority INTEGER NOT NULL, assignee TEXT, labels TEXT NOT NULL, estimate REAL, createdAt TEXT NOT NULL,
  updatedAt TEXT NOT NULL, comments INTEGER NOT NULL);
CREATE INDEX IF NOT EXISTS issues_team_status_updated ON issues(team, status, updatedAt);
CREATE INDEX IF NOT EXISTS issues_updated ON issues(updatedAt);
CREATE TABLE IF NOT EXISTS issue_labels(label TEXT NOT NULL, issue TEXT NOT NULL, PRIMARY KEY(label, issue)) WITHOUT ROWID;
CREATE VIRTUAL TABLE IF NOT EXISTS issues_fts USING fts5(title, content='issues', content_rowid='rowid');`;

let db: any;
const stmts = new Map<string, any>();
const prep = (sql: string) => { let s = stmts.get(sql); if (!s) stmts.set(sql, (s = db.prepare(sql))); return s; };
function rows(sql: string, bind?: unknown[]): Record<string, any>[] {
  const s = prep(sql), out: Record<string, any>[] = [];
  try { if (bind?.length) s.bind(bind); while (s.step()) out.push(s.get({})); } finally { s.reset(true); }
  return out;
}
const value = (sql: string, bind?: unknown[]) => { const s = prep(sql); try { if (bind?.length) s.bind(bind); s.step(); return s.get(0); } finally { s.reset(true); } };
const run = (sql: string, bind: unknown[]) => { const s = prep(sql); try { s.bind(bind).step(); } finally { s.reset(true); } };
const issue = (r: Record<string, any>): Issue => ({ ...r, labels: JSON.parse(r.labels) } as Issue);
const inList = (n: number) => Array(n).fill("?").join(",");

const ops: Record<string, (...a: any[]) => unknown> = {
  async open() {
    const sqlite3 = await sqlite3InitModule();
    const pool = await sqlite3.installOpfsSAHPoolVfs({ name: "bench-sahpool" });
    db = new pool.OpfsSAHPoolDb("/bench.sqlite3");
    db.exec(SCHEMA);
  },
  load(docs: Issue[]) {
    db.exec("BEGIN");
    try {
      for (const d of docs) {
        run(`INSERT INTO issues(${COLS}) VALUES(${inList(COLS.length)})`, COLS.map(c => c === "labels" ? JSON.stringify(d.labels) : (d as any)[c]));
        run("INSERT INTO issues_fts(rowid, title) VALUES(last_insert_rowid(), ?)", [d.title]);
        for (const l of d.labels) run("INSERT OR IGNORE INTO issue_labels(label, issue) VALUES(?, ?)", [l, d.id]);
      }
      db.exec("COMMIT");
    } catch (e) { db.exec("ROLLBACK"); throw e; }
  },
  total: () => value("SELECT count(*) FROM issues"),
  get: (id: string) => { const r = rows("SELECT * FROM issues WHERE id = ?", [id])[0]; return r ? issue(r) : null; },
  page: (team: string, statuses: string[]) => rows(`SELECT id FROM issues WHERE team = ? AND status IN (${inList(statuses.length)}) ORDER BY updatedAt DESC, id ASC LIMIT ${PAGE}`, [team, ...statuses]).map(r => r.id),
  count: (team: string, label: string) => value("SELECT count(*) FROM issue_labels l JOIN issues i ON i.id = l.issue WHERE l.label = ? AND i.team = ?", [label, team]),
  groups: (team: string) => Object.fromEntries(rows("SELECT status, count(*) AS n FROM issues WHERE team = ? GROUP BY status", [team]).map(r => [r.status, r.n])),
  search(ws: string[]) {
    const match = ws.map(w => `"${w}"`).join(" ");
    const total = value("SELECT count(*) FROM issues_fts WHERE issues_fts MATCH ?", [match]);
    const ids = rows(`SELECT i.id FROM issues_fts f JOIN issues i ON i.rowid = f.rowid WHERE issues_fts MATCH ? ORDER BY f.rank LIMIT ${TOP}`, [match]).map(r => r.id);
    return { total, ids };
  },
  range: (from: string, to: string) => value("SELECT count(*) FROM issues WHERE updatedAt >= ? AND updatedAt < ?", [from, to]),
  update: (id: string, status: string, updatedAt: string) => run("UPDATE issues SET status = ?, updatedAt = ? WHERE id = ?", [status, updatedAt, id]),
  close() { for (const s of stmts.values()) s.finalize(); stmts.clear(); db.close(); },
};

onmessage = async (e: MessageEvent) => {
  const { id, op, args } = e.data;
  try { postMessage({ id, result: await ops[op]!(...args) }); } catch (err) { postMessage({ id, error: String((err as Error)?.stack ?? err) }); }
};
