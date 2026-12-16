// Schemas, keys, documents and the write payload.
import { SedimentError } from "./errors.ts";
import { UUID_RE, W, keyBytes, utf8, type KeyType } from "./wire.ts";

export type Field =
  | { type: "string" | "uuid"; nullable?: boolean; index?: false | { type?: "keyword"; range?: boolean; sort?: boolean } | { type: "text"; analyzer: "standard" } }
  | { type: "boolean"; nullable?: boolean; index?: false }
  | { type: "i64" | "u64" | "f64"; nullable?: boolean; index?: false | { range?: boolean; sort?: boolean } }
  | { type: "datetime"; format: "iso8601" | "unix-seconds" | "unix-milliseconds"; nullable?: boolean; index?: false | { range?: boolean; sort?: boolean } }
  | { type: "object"; nullable?: boolean; index: false; fields: Record<string, Field> };
export interface IndexSchema { key: { type: KeyType }; fields: Record<string, Field> }
export type Schema = Record<string, IndexSchema>;
export interface EngineField { type: string; cardinality: "many"; analyzer?: "standard"; range?: boolean; sort?: boolean; format?: string }
export interface EngineIndex { key: { type: KeyType }; fields: Record<string, EngineField>; source: IndexSchema }

const bad = (m: string): never => { throw new SedimentError("INVALID_SCHEMA", m, { operation: "schema" }); };
const isObj = (v: unknown): v is Record<string, any> => typeof v === "object" && v !== null && !Array.isArray(v);
const name = (n: string, what: "index" | "field") => { const b = utf8(n).length; if (b < 1 || b > 255 || n.includes("\0")) bad(`A ${what} name must contain 1 to 255 UTF-8 bytes and no NUL byte`); };
const only = (o: Record<string, unknown>, keys: string[], msg: (p: string) => string) => { for (const k of Object.keys(o)) if (!keys.includes(k)) bad(msg(k)); };
const bool = (v: unknown) => v === undefined || typeof v === "boolean";

/** Validate a user schema; throws INVALID_SCHEMA. */
export function validateSchema(s: unknown): Schema {
  if (!isObj(s) || Object.keys(s).length === 0) bad("A schema needs an index");
  for (const [i, idx] of Object.entries(s as Record<string, unknown>)) {
    name(i, "index");
    if (!isObj(idx)) bad(`Index ${JSON.stringify(i)} must be an object`);
    const x = idx as Record<string, any>;
    only(x, ["key", "fields"], p => `Index ${JSON.stringify(i)} has an unknown ${JSON.stringify(p)} property`);
    if (!isObj(x.key) || !["uuid", "u64", "string"].includes(x.key.type)) bad(`Index ${JSON.stringify(i)} needs a uuid, u64, or string key`);
    only(x.key, ["type"], p => `Index ${JSON.stringify(i)} key has an unknown ${JSON.stringify(p)} property`);
    if (!isObj(x.fields)) bad(`Index ${JSON.stringify(i)} needs fields`);
    fields(x.fields, 1);
  }
  return s as Schema;
}
function fields(fs: Record<string, any>, depth: number): void {
  if (depth > 64) bad("Object fields can nest through 64 levels");
  for (const [f, d] of Object.entries(fs)) {
    name(f, "field");
    if (f === "_key" || f === "_score") bad(`Field ${JSON.stringify(f)} is reserved`);
    const q = JSON.stringify(f);
    if (!isObj(d)) bad(`Field ${q} must be an object`);
    if (!bool(d.nullable)) bad(`Field ${q} needs a boolean nullable`);
    const ix = d.index;
    switch (d.type) {
      case "object": if (ix !== false) bad(`Object field ${q} must use index: false`); if (!isObj(d.fields)) bad(`Field ${q} has an invalid type`); fields(d.fields, depth + 1); break;
      case "string": case "uuid":
        if (ix === undefined || ix === false) break;
        if (!isObj(ix)) bad(`String field ${q} has an invalid index`);
        if (ix.type === "text") {
          if (d.type === "uuid") bad(`UUID field ${q} cannot use a text index`);
          if (ix.analyzer !== "standard") bad(`Text field ${q} must use the standard analyzer`);
          only(ix, ["type", "analyzer"], p => `Text index ${q} has an unknown ${JSON.stringify(p)} property`);
        } else {
          if (ix.type !== undefined && ix.type !== "keyword") bad(`String field ${q} has an invalid index type`);
          only(ix, ["type", "range", "sort"], () => `String field ${q} has an invalid index`);
          for (const k of ["range", "sort"]) if (!bool(ix[k])) bad(`Keyword index ${q} needs a boolean ${k}`);
        }
        break;
      case "boolean": if (ix !== undefined && ix !== false) bad(`Boolean field ${q} only accepts index: false`); break;
      case "datetime": if (!["iso8601", "unix-seconds", "unix-milliseconds"].includes(d.format)) bad(`Datetime field ${q} needs an explicit format`); // falls through
      case "i64": case "u64": case "f64":
        if (ix === undefined || ix === false) break;
        if (!isObj(ix)) bad(`Field ${q} has an invalid index`);
        only(ix, ["range", "sort"], () => `Field ${q} has an invalid index`);
        for (const k of ["range", "sort"]) if (!bool(ix[k])) bad(`Index ${q} needs a boolean ${k}`);
        break;
      default: bad(`Field ${q} has an invalid type`);
    }
  }
}

/** The engine schema the wasm receives: indexed fields only, all cardinality "many". */
export function engineSchema(s: Schema): Record<string, EngineIndex> {
  return Object.fromEntries(Object.entries(s).map(([i, idx]) => {
    const out: Record<string, EngineField> = {};
    for (const [f, d] of Object.entries(idx.fields)) {
      if (d.type === "object" || d.index === false) continue;
      const ix = (d.index ?? {}) as { type?: string; range?: boolean; sort?: boolean };
      const flags = { ...(ix.range !== undefined ? { range: ix.range } : {}), ...(ix.sort !== undefined ? { sort: ix.sort } : {}) };
      if (d.type === "string" || d.type === "uuid") out[f] = ix.type === "text" ? { type: "text", analyzer: "standard", cardinality: "many" } : { type: "keyword", cardinality: "many", ...flags };
      else if (d.type === "boolean") out[f] = { type: "boolean", cardinality: "many" };
      else if (d.type === "datetime") out[f] = { type: "datetime", format: d.format, cardinality: "many", ...flags };
      else out[f] = { type: d.type, cardinality: "many", ...flags };
    }
    return [i, { key: idx.key, fields: out, source: idx }];
  }));
}

// ---- keys ----
export function checkKey(key: unknown, type: KeyType, operation: string): void {
  const no = (m: string) => { throw new SedimentError("INVALID_DOCUMENT", m, { operation }); };
  if (type === "uuid") { if (typeof key !== "string" || !UUID_RE.test(key)) no("A document key of a uuid index must be a canonical lower-case UUID"); }
  else if (type === "u64") { if (typeof key !== "number" || !Number.isSafeInteger(key) || key < 0) no("A document key of a u64 index must be a non-negative safe integer"); }
  else if (typeof key !== "string" || !key || key.includes("\0") || !wellFormed(key) || utf8(key).length > 65_528)
    no("A document key of a string index must be valid Unicode text of 1 to 65528 UTF-8 bytes without U+0000");
}
const wellFormed = (s: string) => !/[\uD800-\uDBFF](?![\uDC00-\uDFFF])|(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/.test(s);

// ---- documents ----
const MAX_VALUES = 65_535, MAX_VALUE_BYTES = 4096, MAX_DOCUMENT = 8_388_608;
const INT = /^(0|-?[1-9]\d*)$/, ISO = /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(\.\d{1,3})?(Z|([+-])(\d{2}):(\d{2}))$/;
/** A declared value is valid for its field type (the engine can encode it). */
export function validValue(v: unknown, f: Field): boolean {
  switch (f.type) {
    case "string": case "uuid": return typeof v === "string";
    case "boolean": return typeof v === "boolean";
    case "f64": return typeof v === "number" && Number.isFinite(v);
    case "i64": return int(v, -(1n << 63n), (1n << 63n) - 1n);
    case "u64": return int(v, 0n, (1n << 64n) - 1n);
    case "datetime":
      if (f.format !== "iso8601") return int(v, -(1n << 63n), (1n << 63n) - 1n);
      if (typeof v !== "string") return false;
      { const m = ISO.exec(v); if (!m) return false;
        const [y, mo, d, h, mi, s] = m.slice(1, 7).map(Number) as number[];
        if (m[9] && (Number(m[10]) * 60 + Number(m[11]) > 14 * 60 || Number(m[11]) > 59)) return false;
        const t = new Date(Date.UTC(y!, mo! - 1, d!, h!, mi!, s!));
        return t.getUTCFullYear() === y && t.getUTCMonth() === mo! - 1 && t.getUTCDate() === d && h! < 24 && mi! < 60 && s! < 60; }
    default: return false;
  }
}
const isText = (f: Field) => typeof f.index === "object" && f.index !== null && (f.index as { type?: string }).type === "text";
function int(v: unknown, lo: bigint, hi: bigint): boolean {
  if (typeof v === "number") return Number.isSafeInteger(v);
  if (typeof v !== "string" || !INT.test(v)) return false;
  const b = BigInt(v); return b >= lo && b <= hi;
}
/** The document's JSON text after checking it is plain JSON and its declared fields are valid (indexed ones also for
 *  the engine's value-count and value-size limits). */
export function documentJson(index: string, doc: unknown, s: IndexSchema, operation: string, maxBytes = MAX_DOCUMENT): string {
  if (!plain(doc, new Set()) || !isObj(doc)) throw new SedimentError("INVALID_DOCUMENT", "The document is not valid JSON", { operation });
  checkFields(doc, s.fields, index, operation);
  const json = JSON.stringify(doc);
  if (utf8(json).length > maxBytes) throw new SedimentError("LIMIT_EXCEEDED", "The source input exceeds its byte limit", { operation });
  return json;
}
function checkFields(d: Record<string, unknown>, fs: Record<string, Field>, index: string | undefined, operation: string): void {
  const no = (m: string): never => { throw new SedimentError("INVALID_DOCUMENT", m, { operation }); };
  for (const [f, def] of Object.entries(fs)) {
    const v = d[f], q = JSON.stringify(f);
    if (v === undefined) continue;
    if (v === null) { if (!def.nullable) no(`Field ${q} does not accept null`); continue; }
    if (def.type === "object") { if (!isObj(v)) no(`Field ${q} must contain one object`); checkFields(v as Record<string, unknown>, def.fields, undefined, operation); continue; }
    const indexed = index !== undefined && def.index !== false, values = Array.isArray(v) ? v : [v];
    if (indexed && values.length > MAX_VALUES && new Set(values).size > MAX_VALUES) no(`Index ${JSON.stringify(index)} field ${q} has more than MAX_VALUES values`);
    for (const x of values) {
      if (x === null || Array.isArray(x) || !validValue(x, def)) no(`Field ${q} has an invalid value`);
      if (indexed && !isText(def) && typeof x === "string" && (def.type === "string" || def.type === "uuid") && utf8(x).length + 2 > MAX_VALUE_BYTES)
        no(`Index ${JSON.stringify(index)} field ${q} has an indexed value above MAX_INDEXED_VALUE_BYTES`);
    }
  }
}
function plain(v: unknown, seen: Set<object>): boolean {
  if (v === null || typeof v === "string" || typeof v === "boolean") return true;
  if (typeof v === "number") return Number.isFinite(v);
  if (typeof v !== "object" || seen.has(v)) return false;
  if (!Array.isArray(v) && Object.getPrototypeOf(v) !== Object.prototype && Object.getPrototypeOf(v) !== null) return false;
  seen.add(v);
  const ok = Array.isArray(v) ? v.every(x => plain(x, seen)) : Object.values(v).every(x => x !== undefined && plain(x, seen));
  seen.delete(v);
  return ok;
}

// ---- write payload ----
export type WriteOp =
  | { type: "upsert"; index: string; key: string | number; document: unknown }
  | { type: "delete"; index: string; key: string | number }
  | { type: "clear"; index: string };
/** One mutation: u8 op (upsert 6, delete 7, clear 5), string16 index, [bytes32 key], [bytes32 document]. */
export function mutation(op: WriteOp, keyType: KeyType, json?: string): Uint8Array {
  const w = new W().u8(op.type === "upsert" ? 6 : op.type === "delete" ? 7 : 5).string16(op.index);
  if (op.type !== "clear") w.bytes32(keyBytes(op.key, keyType));
  if (op.type === "upsert") w.bytes32(utf8(json!));
  return w.done();
}
/** A document sent as a source upload: u8 9, string16 index, bytes32 key, u32 ordinal (its place in the frame). */
export function sourceMutation(index: string, key: string | number, keyType: KeyType, ordinal: number): Uint8Array {
  return new W().u8(9).string16(index).bytes32(keyBytes(key, keyType)).u32(ordinal).done();
}
export function mutationPayload(list: Uint8Array[]): Uint8Array { const w = new W().u32(list.length); for (const m of list) w.bytes32(m); return w.done(); }
