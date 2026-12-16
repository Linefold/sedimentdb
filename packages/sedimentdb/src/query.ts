// Queries on the main thread: compile a request into the engine's read request, decode result envelopes, bind
// cursors to an index, filter, sort and view. Plus the select helpers and the query builder.
import { SedimentError } from "./errors.ts";
import { R, decodeKey, text, type KeyType } from "./wire.ts";

const MAX_LIMIT = 100_000, MAX_GROUP_LIMIT = 10_000, DEFAULT_LIMIT = 100, DEFAULT_GROUP_LIMIT = 1000;
const invalid = (m: string): never => { throw new SedimentError("INVALID_QUERY", m, { operation: "query" }); };
const isObj = (v: unknown): v is Record<string, any> => typeof v === "object" && v !== null && !Array.isArray(v);

// ---- select helpers ----
export const count = (f: string | { unnest: string }) => ({ count: f });
export const sum = (f: string | { unnest: string }) => ({ sum: f });
export const avg = (f: string | { unnest: string }) => ({ avg: f });
export const min = (f: string) => ({ min: f });
export const max = (f: string) => ({ max: f });
export const unnest = (f: string) => ({ unnest: f });
export const dateTrunc = (f: string, unit: "hour" | "day" | "week" | "month") => ({ dateTrunc: { [f]: unit } });
export const asc = (field: string) => ({ field, direction: "asc" as const });
export const desc = (field: string) => ({ field, direction: "desc" as const });

/** Canonical JSON text of a filter / sort: keys sorted by UTF-16 code unit, "" when absent. */
export function queryJson(v: unknown, what: string): string {
  if (v == null) return "";
  try {
    return JSON.stringify(v, (_k, x) => isObj(x) ? Object.fromEntries(Object.entries(x).sort(([a], [b]) => (a < b ? -1 : 1))) : x);
  } catch { return invalid(`The query ${what} must be JSON`); }
}

export interface Cursor { values: (string | null)[]; key: string }
export interface HitsQuery { from?: string; where?: unknown; select?: string[] | "*"; sort?: unknown; limit?: number; after?: string; total?: boolean }
export interface CompiledHits { filter: string; sort: string; fields?: string[]; limit: number; binding: () => string; after?: Cursor; cursorView?: string }

export function compileHits(q: HitsQuery, index: string, indexId: number): CompiledHits {
  const extra = ["groupBy", "having", "orderBy", "measures"].filter(k => (q as Record<string, unknown>)[k] !== undefined);
  if (extra.length) invalid(`A query of hits does not take ${extra.join(", ")}. Only a query with a select record of names and expressions groups.${extra.includes("orderBy") ? " A query of hits orders its hits with sort." : ""}`);
  const filter = queryJson(q.where, "filter"), sort = queryJson(q.sort, "sort"), limit = q.limit ?? DEFAULT_LIMIT;
  checkLimit(limit, MAX_LIMIT);
  let b: string | undefined;
  const binding = () => (b ??= JSON.stringify({ index, indexId, filter, sort }));
  const parsed = q.after === undefined ? undefined : readCursor(q.after, index, binding());
  const fields = q.select === undefined || q.select === "*" ? undefined : [...new Set(q.select)];
  return { filter, sort, fields, limit, binding, after: parsed?.cursor, cursorView: parsed?.view };
}
function checkLimit(n: unknown, max: number): void {
  if (!(Number.isSafeInteger(n) && (n as number) >= 1 && (n as number) <= max)) throw new SedimentError("LIMIT_EXCEEDED", `limit must be an integer from 1 through ${max}`, { operation: "query" });
}

// ---- cursors ----
const b64url = (b: Uint8Array) => btoa(String.fromCharCode(...b)).replaceAll("+", "-").replaceAll("/", "_").replace(/=+$/, "");
export function writeCursor(index: string, binding: string, c: Cursor, view: string): string {
  return b64url(new TextEncoder().encode(JSON.stringify({ version: 4, index, binding, view, ...c })));
}
const isCommit = (v: unknown) => typeof v === "string" && /^(0|[1-9]\d*)$/.test(v) && BigInt(v) < 1n << 64n;
const isView = (v: unknown) => isCommit(v) || (typeof v === "string" && /^transaction:[0-9a-f-]{36}:(0|[1-9]\d*)$/.test(v));
function readCursor(s: string, index: string, binding: string): { cursor: Cursor; view: string } {
  try {
    const t = s.replaceAll("-", "+").replaceAll("_", "/"), bytes = Uint8Array.from(atob(t.padEnd(Math.ceil(t.length / 4) * 4, "=")), c => c.charCodeAt(0));
    if (b64url(bytes) !== s) throw new Error("invalid cursor");
    const o = JSON.parse(text(bytes));
    if (o.version !== 4 || o.index !== index || o.binding !== binding || !isView(o.view) || !Array.isArray(o.values) || o.values.some((v: unknown) => v !== null && typeof v !== "string")
      || typeof o.key !== "string" || !o.key || o.key.includes("\0")) throw new Error("invalid cursor");
    return { cursor: { values: o.values, key: o.key }, view: o.view };
  } catch (e) { throw new SedimentError("INVALID_CURSOR", "The query cursor is invalid", { operation: "query", cause: e }); }
}
/** A cursor is only valid in the view it came from. */
export function checkCursorView(cursorView: string | undefined, view: string): void {
  if (cursorView === undefined || cursorView === view) return;
  throw new SedimentError("INVALID_CURSOR", isCommit(cursorView) && isCommit(view)
    ? "The query cursor is stale because the commit sequence of the read changed"
    : "The query cursor belongs to another view: another transaction, a staged write, or the database", { operation: "query" });
}
export function page(index: string, binding: () => string, hasNext: boolean, cursor: Cursor | undefined, view: string) {
  let c: string | undefined;
  return { hasNext, get cursor() { return hasNext && cursor ? (c ??= writeCursor(index, binding(), cursor, view)) : undefined; } };
}

// ---- groups ----
export interface GroupsQuery { from?: string; where?: unknown; select: Record<string, unknown>; groupBy?: string[]; having?: unknown; orderBy?: { field: string; direction: "asc" | "desc" }[]; limit?: number; count?: boolean; measures?: unknown }
export const isGroups = (q: Record<string, unknown>) => isObj(q.select);
const UNITS = new Set(["hour", "day", "week", "month"]), KINDS = ["count", "sum", "avg", "min", "max"];
const one = (v: unknown): [string, any] | undefined => { if (!isObj(v)) return; const e = Object.entries(v); return e.length === 1 ? e[0] : undefined; };
const Q = JSON.stringify;

export function compileGroups(q: GroupsQuery): { filter: string; aggregate: Record<string, unknown> } {
  if (q.measures !== undefined) invalid("A query does not take measures. Put the aggregate functions in select");
  const extra = ["sort", "after", "total"].filter(k => (q as unknown as Record<string, unknown>)[k] !== undefined);
  if (extra.length) invalid(`A query that groups does not take ${extra.join(", ")}`);
  if (!isObj(q.select)) invalid("A query that groups needs a select record of names and expressions");
  if (q.count !== undefined && typeof q.count !== "boolean") invalid("count must be true or false");
  const keys = new Map<string, Record<string, unknown>>(), measures: Record<string, unknown>[] = [];
  for (const [col, v] of Object.entries(q.select)) {
    if (typeof v === "string") { keys.set(col, { name: col, field: v, form: "value" }); continue; }
    const [op, arg] = one(v) ?? [];
    if (op === "unnest") { if (typeof arg !== "string") invalid(`The unnest of ${Q(col)} must name a field`); keys.set(col, { name: col, field: arg, form: "expand" }); continue; }
    if (op === "dateTrunc") {
      const [f, unit] = one(arg) ?? [];
      if (f === undefined) invalid(`The dateTrunc of ${Q(col)} must name exactly one field`);
      if (!UNITS.has(unit)) invalid(`The dateTrunc of ${Q(col)} has an invalid unit`);
      keys.set(col, { name: col, field: f, form: "bucket", bucket: unit }); continue;
    }
    if (!KINDS.includes(op as string)) invalid(`The select entry ${Q(col)} must be a field name, unnest, dateTrunc, or one aggregate function`);
    if (typeof arg === "string") { measures.push(op === "count" && arg === "*" ? { name: col, kind: "countAll", elements: false } : { name: col, kind: op, field: arg, elements: false }); continue; }
    if (!["count", "sum", "avg"].includes(op!)) invalid(`The ${op} of ${Q(col)} must name a field. Only count, sum, and avg take unnest`);
    const [u, f] = one(arg) ?? [];
    if (u !== "unnest" || typeof f !== "string") invalid(`The ${op} of ${Q(col)} must name a field or an unnest of a field`);
    measures.push({ name: col, kind: op, field: f, elements: true });
  }
  const groupBy = q.groupBy ?? [];
  if (!Array.isArray(groupBy)) invalid("groupBy must be a list of select key names");
  const groups: Record<string, unknown>[] = [], seen = new Set<string>();
  for (const g of groupBy) {
    if (typeof g !== "string") invalid("groupBy must be a list of select key names");
    if (seen.has(g)) invalid(`groupBy names ${Q(g)} two times`);
    seen.add(g);
    const k = keys.get(g);
    if (!k) { if (measures.some(m => m.name === g)) invalid(`groupBy names the aggregate function ${Q(g)}`); invalid(`groupBy names ${Q(g)}, which is not in select`); }
    groups.push(k!);
  }
  const missing = [...keys.keys()].filter(k => !seen.has(k));
  if (missing.length) invalid(`groupBy must name the select key ${missing.map(x => Q(x)).join(", ")}`);
  if (!measures.length) invalid("A select needs at least one aggregate function");
  const order = (q.orderBy ?? []).map(o => {
    if (!isObj(o)) invalid("An orderBy term must be an object");
    const more = Object.keys(o).filter(k => k !== "field" && k !== "direction");
    if (more.length) invalid(`An orderBy term of a query that groups takes only field and direction, not ${more.join(", ")}`);
    if (typeof o.field !== "string") invalid("An orderBy term must name a select column");
    if (o.direction !== "asc" && o.direction !== "desc") invalid("An orderBy term needs the direction asc or desc");
    return { column: o.field, descending: o.direction === "desc" };
  });
  if (q.orderBy !== undefined && !Array.isArray(q.orderBy)) invalid("orderBy must be a list of terms");
  const limit = q.limit ?? DEFAULT_GROUP_LIMIT;
  checkLimit(limit, MAX_GROUP_LIMIT);
  const aggregate: Record<string, unknown> = { groups, measures, order, limit };
  if (q.having !== undefined) aggregate.having = having(q.having);
  return { filter: queryJson(q.where, "filter"), aggregate };
}
/** Client `having` syntax → engine nodes ({type, column, value(s), lower/upper}). */
function having(h: unknown): Record<string, unknown> {
  const [op, arg] = one(h) ?? invalid("A having node must have exactly one key, the operator");
  const value = (o: string, v: unknown) => { if (v === null) invalid(`A having ${o} node cannot take null. Use isNull`); if (typeof v === "string" || typeof v === "boolean" || (typeof v === "number" && Number.isFinite(v))) return v; return invalid(`A having ${o} node has an invalid value`); };
  const col = (o: string) => one(arg) ?? invalid(`A having ${o} node must name exactly one column`);
  switch (op) {
    case "and": case "or": if (!Array.isArray(arg)) invalid(`A having ${op} node takes a list of nodes`); return { type: op, clauses: arg.map(having) };
    case "not": return { type: "not", clause: having(arg) };
    case "isNull": case "isNotNull": { if (typeof arg !== "string") invalid(`A having ${op} node must name a column`); const e = { type: "exists", column: arg }; return op === "isNotNull" ? e : { type: "not", clause: e }; }
    case "eq": case "ne": { const [c, v] = col(op); const n = { type: "eq", column: c, value: value(op, v) }; return op === "eq" ? n : { type: "not", clause: n }; }
    case "in": case "notIn": { const [c, v] = col(op); if (!Array.isArray(v)) invalid(`A having ${op} node takes a list of values`); const n = { type: "in", column: c, values: v.map((x: unknown) => value(op, x)) }; return op === "in" ? n : { type: "not", clause: n }; }
    case "lt": case "lte": case "gt": case "gte": { const [c, v] = col(op); const b = { value: value(op, v), inclusive: op.endsWith("e") }; return { type: "range", column: c, [op.startsWith("g") ? "lower" : "upper"]: b }; }
  }
  return invalid(`A having node has the unknown operator ${Q(op)}`);
}

// ---- result envelopes ----
const TYPE = { hits: 1, get: 2, count: 3, groups: 4 } as const;
function envelope(buf: ArrayBuffer, type: number, streamed: boolean): R {
  const b = new Uint8Array(buf), r = new R(b);
  if (b.length < 8) throw new Error("The result envelope is truncated");
  if (r.u16() !== type) throw new Error("The result type is invalid");
  if (r.u16() !== (streamed ? 1 : 0)) throw new Error("The result documents place is invalid or its streamed documents are missing");
  if (r.u32() !== b.length - 8) throw new Error("The result length is invalid");
  if (streamed) r.u32();
  return r;
}
export interface Hit { key: string | number; document: unknown; score?: number }
function hits(r: R, keyType: KeyType, documents?: unknown[]): Hit[] {
  const out: Hit[] = Array.from({ length: r.u32() }, () => {
    const key = decodeKey(r.bytes32(), keyType), s = r.u8();
    if (s > 1) throw new Error("The result score state is invalid");
    return s ? { key, document: undefined, score: r.f64() } : { key, document: undefined };
  });
  const raw = r.bytes32(), docs = documents ?? JSON.parse(text(raw));
  if (!Array.isArray(docs) || docs.length !== out.length) throw new Error("The result document batch is invalid");
  out.forEach((h, i) => (h.document = docs[i]));
  return out;
}
export function decodeHits(buf: ArrayBuffer, keyType: KeyType, documents?: unknown[]): { total?: number; hits: Hit[] } {
  const r = envelope(buf, TYPE.hits, documents !== undefined), total = r.u8() === 1 ? r.u64Number() : undefined, h = hits(r, keyType, documents);
  r.finish(); return { total, hits: h };
}
export function decodeGet(buf: ArrayBuffer, keyType: KeyType, documents?: unknown[]): (Hit | null)[] {
  const r = envelope(buf, TYPE.get, documents !== undefined), h = hits(r, keyType, documents);
  const slots = Array.from({ length: r.u32() }, () => { const i = r.u32(); if (i === 0) return null; const x = h[i - 1]; if (!x) throw new Error("The get-many result has an invalid slot"); return x; });
  r.finish(); return slots;
}
export function decodeCount(buf: ArrayBuffer): number { const r = envelope(buf, TYPE.count, false), n = r.u64Number(); r.finish(); return n; }
export function decodeGroups(buf: ArrayBuffer): { groups: Record<string, unknown>[]; total: number } {
  const r = envelope(buf, TYPE.groups, false), total = r.u64();
  if (total > BigInt(Number.MAX_SAFE_INTEGER)) throw new RangeError("The aggregate total exceeds the safe integer range");
  const cols = Array.from({ length: r.u16() }, () => r.string16());
  const groups = Array.from({ length: r.u32() }, () => {
    const row: Record<string, unknown> = {};
    for (const c of cols) {
      const t = r.u8();
      if (t === 0) continue;
      row[c] = t === 1 ? null : t === 2 ? false : t === 3 ? true : t === 4 ? r.f64() : t === 5 ? r.string32() : (() => { throw new Error("The aggregate value tag is invalid"); })();
    }
    return row;
  });
  r.finish(); return { groups, total: Number(total) };
}

// ---- builder (`query()` with no argument) ----
export class QueryBuilder implements PromiseLike<unknown> {
  private q: Record<string, unknown> = {};
  private runner: (q: Record<string, unknown>) => Promise<unknown>;
  constructor(runner: (q: Record<string, unknown>) => Promise<unknown>) { this.runner = runner; }
  from(index: string): this { this.q.from = index; return this; }
  where(w: unknown): this { this.q.where = this.q.where === undefined ? w : { type: "and", clauses: [this.q.where, w] }; return this; }
  select(s: unknown): this { this.q.select = s; return this; }
  sort(...s: unknown[]): this { this.q.sort = s.flat(); return this; }
  limit(n: number): this { this.q.limit = n; return this; }
  after(c: string | undefined): this { this.q.after = c; return this; }
  total(t = true): this { this.q.total = t; return this; }
  groupBy(...g: string[]): this { this.q.groupBy = g.flat(); return this; }
  having(h: unknown): this { this.q.having = h; return this; }
  orderBy(...o: unknown[]): this { this.q.orderBy = o.flat(); return this; }
  count(c = true): this { this.q.count = c; return this; }
  toQuery(): Record<string, unknown> { return { ...this.q }; }
  run(): Promise<unknown> { return this.runner(this.toQuery()); }
  then<A = unknown, B = never>(ok?: ((v: unknown) => A | PromiseLike<A>) | null, no?: ((e: unknown) => B | PromiseLike<B>) | null): Promise<A | B> { return this.run().then(ok, no); }
}
