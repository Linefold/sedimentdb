// sedimentdb/migrate: move an existing app's data into sedimentdb.
// - importDocuments: bulk import from an array, iterable or async iterable, in batches, with transform / progress / abort.
// - importFromIndexedDB: stream an IndexedDB object store (raw, Dexie, localForage) without changing it.
// - fromNDJSON: parse a byte stream of newline-delimited JSON (a server export) into documents.
// - inferSchema: suggest a schema from sample documents, with a note for every choice.
// No dependencies. Imports are idempotent upserts: running one again after an error or an abort is safe.
import type { Database } from "./database.ts";
import { SedimentError, fail } from "./errors.ts";
import { documentJson, validValue, validateSchema, type Field, type IndexSchema, type WriteOp } from "./schema.ts";
import { UUID_RE, type KeyType } from "./wire.ts";

export type DocumentKey = string | number;
export interface ImportResult { imported: number; skipped: number; ms: number }
export interface ImportProgress extends ImportResult { /** Records in the source, when known (array length, store count). */ total?: number }
export interface ImportOptions<R = any, D = any> {
  /** Reshape a record into a document, or return null to skip it. Runs before `key` (write it before `key` in the
   *  options too, so TypeScript infers the document type from it). `importFromIndexedDB` also passes the record's
   *  primary key, e.g. to split a localForage store by key prefix. */
  transform?: (record: R, primaryKey?: IDBValidKey) => D | null;
  /** The document key: a field name of the (transformed) document, or a function of the document and its source record. */
  key: string | ((document: D, record: R) => DocumentKey);
  /** Documents per write (default 1,000, at most 100,000). A batch over the write size limit is split automatically. */
  batchSize?: number;
  /** Called after every committed batch, and once at the end. */
  onProgress?: (progress: ImportProgress) => void;
  /** Stops between batches; batches already committed stay. */
  signal?: AbortSignal;
  /** The number of source records, for `onProgress` (arrays report their length themselves). */
  total?: number;
}
export interface IndexedDBImportOptions<R = any, D = any> extends Omit<ImportOptions<R, D>, "key" | "total"> {
  /** The source database: its name (opened read-only, without a version, then closed) or an open IDBDatabase (left open). */
  database: string | IDBDatabase;
  /** The object store to copy. */
  store: string;
  /** Default: the record's primary key (its keyPath value, or the out-of-line key). Compound keys become JSON text. */
  key?: ImportOptions<R, D>["key"];
}

type Item = { record: unknown; primaryKey?: unknown };
const MAX_BATCH = 100_000;

/** Import documents from an array, an iterable or an async iterable into `index`. */
export async function importDocuments<R = any, D = R>(db: Database, index: string, source: Iterable<R> | AsyncIterable<R>, options: ImportOptions<R, D>): Promise<ImportResult> {
  const s = source as { [Symbol.iterator]?: unknown; [Symbol.asyncIterator]?: unknown } | null;
  if (!s || (typeof s[Symbol.iterator] !== "function" && typeof s[Symbol.asyncIterator] !== "function"))
    fail("INVALID_DOCUMENT", "importDocuments takes an array, an iterable or an async iterable of records", "import");
  if (!options || (typeof options.key !== "string" && typeof options.key !== "function"))
    fail("INVALID_DOCUMENT", "importDocuments needs a key: a field name or a function (document, record) => key", "import");
  async function* items() { for await (const record of source) yield { record }; }
  return run(db, index, items(), options, options.key, Array.isArray(source) ? source.length : options.total);
}

/** Copy an IndexedDB object store into `index`, reading `batchSize` records at a time (getAll / getAllKeys over key ranges,
 *  so the whole store is never in memory). The source is opened read-only and never changed. Works for raw IndexedDB,
 *  Dexie tables (database = the Dexie name, store = the table) and localForage (database "localforage", store
 *  "keyvaluepairs", unless configured otherwise). */
export async function importFromIndexedDB<R = any, D = R>(db: Database, index: string, options: IndexedDBImportOptions<R, D>): Promise<ImportResult> {
  if (!options || typeof options.store !== "string" || !options.store) fail("INVALID_DOCUMENT", "importFromIndexedDB needs store: the name of the object store", "import");
  if (options.key !== undefined && typeof options.key !== "string" && typeof options.key !== "function") fail("INVALID_DOCUMENT", "key must be a field name or a function", "import");
  checkBatch(options.batchSize);
  db.definition(index, "import");
  const source = typeof options.database === "string" ? await openReadOnly(options.database) : options.database;
  if (!source || typeof source.transaction !== "function") fail("INVALID_DOCUMENT", "database must be a database name or an open IDBDatabase", "import");
  try {
    if (!source.objectStoreNames.contains(options.store))
      throw Object.assign(new Error(`IndexedDB database ${JSON.stringify(source.name)} has no object store ${JSON.stringify(options.store)} (it has ${JSON.stringify(Array.from(source.objectStoreNames))})`), { name: "NotFoundError" });
    const total = await request(source.transaction(options.store, "readonly").objectStore(options.store).count());
    return await run(db, index, readStore(source, options.store, options.batchSize ?? 1000, options.signal), options, options.key ?? primaryKey, total);
  } finally { if (typeof options.database === "string") source.close(); }
}
const primaryKey = Symbol("primaryKey");

/** Parse newline-delimited JSON (one document per line, blank lines ignored) from a byte stream, e.g. `(await fetch(url)).body`. */
export function fromNDJSON<T = any>(stream: ReadableStream<Uint8Array>): AsyncGenerator<T> {
  if (!stream || typeof (stream as { getReader?: unknown }).getReader !== "function") fail("INVALID_DOCUMENT", "fromNDJSON takes a ReadableStream of bytes, such as the body of a fetch Response", "import");
  return (async function* () {
    const reader = stream.getReader(), decoder = new TextDecoder();
    let text = "", line = 0, finished = false;
    const parse = (s: string): T => {
      try { return JSON.parse(s); } catch (e) { throw new SedimentError("INVALID_DOCUMENT", `NDJSON line ${line} is not valid JSON: ${(e as Error).message}`, { operation: "import", cause: e }); }
    };
    try {
      for (;;) {
        const r = await reader.read();
        text += r.done ? decoder.decode() : decoder.decode(r.value, { stream: true });
        let start = 0;
        for (let nl; (nl = text.indexOf("\n", start)) >= 0; start = nl + 1) { line++; const s = text.slice(start, nl); if (s.trim()) yield parse(s); }
        text = text.slice(start);
        if (r.done) { finished = true; line++; if (text.trim()) yield parse(text); return; }
      }
    } finally {
      // Stopped early (break, error, abort): cancel the download instead of leaving it running.
      if (!finished) await reader.cancel().catch(() => {});
      reader.releaseLock();
    }
  })();
}

// ---- the import loop ----

async function run(db: Database, index: string, items: AsyncIterable<Item>, options: Omit<ImportOptions, "key" | "total">, key: ImportOptions["key"] | typeof primaryKey, total: number | undefined): Promise<ImportResult> {
  const started = performance.now(), { transform, onProgress, signal } = options, size = options.batchSize ?? 1000;
  checkBatch(size);
  db.definition(index, "import"); // INDEX_NOT_FOUND before reading anything
  if (transform !== undefined && typeof transform !== "function") fail("INVALID_DOCUMENT", "transform must be a function", "import");
  signal?.throwIfAborted();
  let imported = 0, skipped = 0, position = -1, ops: WriteOp[] = [], positions: number[] = [];
  let inFlight: Promise<void> = Promise.resolve();
  const progress = () => onProgress?.({ imported, skipped, ms: performance.now() - started, ...(total !== undefined ? { total } : {}) });
  // One batch is written while the next is read: the write is awaited before the next one starts, so order holds.
  const send = async () => {
    const batch = ops, at = positions; ops = []; positions = [];
    await inFlight;
    signal?.throwIfAborted();
    const p = writeBatch(db, batch, at, signal).then(() => { imported += batch.length; progress(); });
    p.catch(() => {}); // rejections surface at the next await of inFlight, not as unhandled
    inFlight = p;
  };
  for await (const { record, primaryKey: pk } of items) {
    position++;
    const raw = transform ? transform(record, pk as IDBValidKey | undefined) : record;
    if (raw === null) { skipped++; continue; }
    if (raw === undefined) fail("INVALID_DOCUMENT", `Record ${position}: transform returned undefined (return null to skip a record)`, "import");
    const document = toPlain(raw, position, "");
    const k = key === primaryKey ? pk : typeof key === "string" ? (document as Record<string, unknown>)[key] : key(document, record);
    if (k === undefined || k === null) fail("INVALID_DOCUMENT", `Record ${position} has no key${typeof key === "string" ? ` field ${JSON.stringify(key)}` : ""}`, "import");
    ops.push({ type: "upsert", index, key: toKey(k, position), document }); positions.push(position);
    if (ops.length >= size) await send();
  }
  if (ops.length) await send();
  await inFlight;
  progress();
  return { imported, skipped, ms: performance.now() - started };
}

/** Write one batch. Too large for one write → split in halves. An invalid document → name the record that failed. */
async function writeBatch(db: Database, ops: WriteOp[], positions: number[], signal?: AbortSignal): Promise<void> {
  try { await db.write(ops, { signal }); } catch (e) {
    if (signal?.aborted) throw e;
    const code = (e as SedimentError).code;
    if (code === "LIMIT_EXCEEDED" && ops.length > 1) {
      const h = ops.length >> 1;
      await writeBatch(db, ops.slice(0, h), positions.slice(0, h), signal);
      return writeBatch(db, ops.slice(h), positions.slice(h), signal);
    }
    if (code === "INVALID_DOCUMENT" || code === "LIMIT_EXCEEDED") {
      for (let i = 0; i < ops.length; i++) {
        try { db.encode([ops[i]!], "import"); } catch (x) {
          throw new SedimentError((x as SedimentError).code ?? code, `Record ${positions[i]} (key ${JSON.stringify((ops[i] as { key: DocumentKey }).key)}): ${(x as Error).message}`, { operation: "import", cause: x });
        }
      }
    }
    throw e;
  }
}

function checkBatch(n: unknown): void {
  if (n !== undefined && !(Number.isSafeInteger(n) && (n as number) >= 1 && (n as number) <= MAX_BATCH)) fail("LIMIT_EXCEEDED", `batchSize must be an integer from 1 through ${MAX_BATCH}`, "import");
}

/** A key the index can take: strings and numbers as they are, Dates as ISO text, compound (array) keys as JSON text. */
function toKey(k: unknown, position: number): DocumentKey {
  if (typeof k === "string" || typeof k === "number") return k;
  if (k instanceof Date) return k.toISOString();
  if (Array.isArray(k)) return JSON.stringify(k.map(x => toKey(x, position)));
  return fail("INVALID_DOCUMENT", `Record ${position} has a ${kind(k)} key; pass a key function that returns a string or a number`, "import");
}

/** Records as JSON documents: Dates become ISO 8601 text and undefined properties are dropped (as IndexedDB apps commonly
 *  store them); anything else JSON cannot hold (Blob, Map, Set, typed arrays, bigint, NaN, class instances) is an error
 *  that names the field, to be converted in `transform`. */
function toPlain(v: unknown, position: number, path: string): unknown {
  if (v === null || typeof v === "string" || typeof v === "boolean") return v;
  if (typeof v === "number" && Number.isFinite(v)) return v;
  if (v instanceof Date && !Number.isNaN(v.getTime())) return v.toISOString();
  if (Array.isArray(v)) return v.map((x, i) => (x === undefined ? null : toPlain(x, position, `${path}[${i}]`)));
  if (typeof v === "object" && (Object.getPrototypeOf(v) === Object.prototype || Object.getPrototypeOf(v) === null)) {
    const out: Record<string, unknown> = {};
    for (const [k, x] of Object.entries(v)) if (x !== undefined) out[k] = toPlain(x, position, path ? `${path}.${k}` : k);
    return out;
  }
  return fail("INVALID_DOCUMENT", `Record ${position}: ${path ? `field ${JSON.stringify(path)}` : "the record"} is ${kind(v)}, which JSON cannot hold; convert it in transform`, "import");
}
const kind = (v: unknown) => v === null ? "null" : typeof v !== "object" ? (typeof v === "number" ? String(v) : `a ${typeof v}`) : `a ${(v as object).constructor?.name ?? "object"}`;

// ---- IndexedDB ----

const request = <T>(r: IDBRequest<T>) => new Promise<T>((resolve, reject) => { r.onsuccess = () => resolve(r.result); r.onerror = () => reject(r.error); });

/** Open an existing database at its current version. One that does not exist is not created: its upgrade is aborted. */
function openReadOnly(name: string): Promise<IDBDatabase> {
  if (typeof indexedDB === "undefined") fail("UNSUPPORTED_ENVIRONMENT", "IndexedDB is not available here", "import");
  return new Promise((resolve, reject) => {
    const r = indexedDB.open(name);
    let missing = false;
    r.onupgradeneeded = () => { missing = true; r.transaction!.abort(); };
    r.onsuccess = () => { const d = r.result; d.onversionchange = () => d.close(); resolve(d); }; // never block the app's own upgrade
    r.onerror = e => {
      e.preventDefault();
      reject(missing ? Object.assign(new Error(`IndexedDB database ${JSON.stringify(name)} does not exist`), { name: "NotFoundError" }) : r.error);
    };
  });
}

/** Records in primary-key order, `size` at a time: one short readonly transaction per batch (IndexedDB transactions
 *  cannot stay open across the awaits of the import), continuing after the last key read. */
async function* readStore(source: IDBDatabase, store: string, size: number, signal?: AbortSignal): AsyncGenerator<Item> {
  for (let after: IDBValidKey | undefined; ;) {
    signal?.throwIfAborted();
    const range = after === undefined ? undefined : IDBKeyRange.lowerBound(after, true);
    const os = source.transaction(store, "readonly").objectStore(store);
    const [keys, values] = await Promise.all([request(os.getAllKeys(range, size)), request(os.getAll(range, size))]);
    for (let i = 0; i < keys.length; i++) yield { record: values[i], primaryKey: keys[i] };
    if (keys.length < size) return;
    after = keys[keys.length - 1];
  }
}

// ---- schema inference ----

export interface InferOptions {
  /** The key: the field that holds it (its values decide uuid / u64 / string, and it is left out of `fields`, since
   *  queries reach it as `_key`), or the key type itself when the key lives outside the documents. */
  key: string | { type: KeyType };
}
export interface InferredSchema { schema: IndexSchema; notes: string[] }

/** Suggest an index schema from sample documents. A starting point to read and edit, not a verdict: it only knows the
 *  samples. Every field gets a note saying what was chosen and why; ambiguous fields are left out with a note (they are
 *  still stored, just not checked or queryable). Dates in the samples count as ISO 8601 text, as importDocuments stores them. */
export function inferSchema(samples: Iterable<unknown>, options: InferOptions): InferredSchema {
  if (!samples || typeof (samples as { [Symbol.iterator]?: unknown })[Symbol.iterator] !== "function") fail("INVALID_DOCUMENT", "inferSchema takes an array (or iterable) of sample documents", "inferSchema");
  const docs = [...samples].map((d, i) => toPlain(d, i, ""));
  if (!docs.length) fail("INVALID_DOCUMENT", "inferSchema needs at least one sample document", "inferSchema");
  docs.forEach((d, i) => { if (typeof d !== "object" || d === null || Array.isArray(d)) fail("INVALID_DOCUMENT", `Sample ${i} is not an object; wrap such values in transform, e.g. { value }`, "inferSchema"); });
  const objs = docs as Record<string, unknown>[], notes = ["A suggestion from " + objs.length + " samples: review every field before you open a database with it (changing a schema later means a new index)."];
  if (objs.length < 50) notes.push("Few samples: the index choices below (which depend on how many distinct values a field has) are rough guesses.");

  let keyType: KeyType;
  if (typeof options?.key === "string") {
    const f = options.key, ks = objs.map(d => d[f]);
    if (ks.some(k => k === undefined || k === null)) fail("INVALID_DOCUMENT", `Some samples have no key field ${JSON.stringify(f)}`, "inferSchema");
    keyType = ks.every(k => typeof k === "string" && UUID_RE.test(k)) ? "uuid" : ks.every(k => Number.isSafeInteger(k) && (k as number) >= 0) ? "u64" : "string";
    if (keyType === "string" && ks.some(k => typeof k !== "string")) notes.push(`key: ${JSON.stringify(f)} mixes numbers and text: use a string key and String(...) it in the key function.`);
    notes.push(`key: ${JSON.stringify(f)} → ${keyType} key (left out of fields; filter and sort on it as "_key").`);
    objs.forEach((d, i) => { const { [f]: _, ...rest } = d; objs[i] = rest; });
  } else if (options?.key && ["uuid", "u64", "string"].includes(options.key.type)) keyType = options.key.type;
  else return fail("INVALID_DOCUMENT", 'inferSchema needs key: the key field name or { type: "uuid" | "u64" | "string" }', "inferSchema");

  const schema: IndexSchema = { key: { type: keyType }, fields: inferFields(objs, "", false, notes) };
  validateSchema({ inferred: schema });
  objs.forEach((d, i) => { try { documentJson("inferred", d, schema, "inferSchema"); } catch (e) { notes.push(`Sample ${i} does not fit the suggestion: ${(e as Error).message}`); } });
  return { schema, notes };
}

function inferFields(docs: Record<string, unknown>[], prefix: string, nested: boolean, notes: string[]): Record<string, Field> {
  const names = [...new Set(docs.flatMap(d => Object.keys(d)))], out: Record<string, Field> = {};
  for (const name of names) {
    const q = JSON.stringify(prefix + name), note = (s: string) => notes.push(`${q}: ${s}`);
    if (name === "_key" || name === "_score") { note("reserved name, left out (rename it in transform to query it)."); continue; }
    let present = 0, nulls = 0, arrays = 0;
    const values: unknown[] = [], objects: Record<string, unknown>[] = [];
    let objectInArray = false;
    for (const d of docs) {
      const v = d[name];
      if (v === undefined) continue;
      present++;
      if (v === null) { nulls++; continue; }
      if (Array.isArray(v)) { arrays++; for (const x of v) { if (x !== null && typeof x === "object") objectInArray = true; else if (x !== null) values.push(x); } }
      else if (typeof v === "object") objects.push(v as Record<string, unknown>);
      else values.push(v);
    }
    const extra = [present < docs.length ? `missing in ${docs.length - present} of ${docs.length}` : "", nulls ? "nullable (null seen)" : "",
      arrays ? `holds arrays in ${arrays} samples (eq / in match any element; group with unnest)` : ""].filter(Boolean).join("; ");
    const nullable = nulls ? { nullable: true } : {};
    if (objectInArray) { note("an array of objects: left out (stored, not checked or indexed). To query it, flatten it in transform (e.g. tags: items.map(i => i.name))."); continue; }
    if (objects.length && (values.length || arrays)) { note("mixes objects and other values: left out; normalise it in transform."); continue; }
    if (objects.length) {
      out[name] = { type: "object", index: false, ...nullable, fields: inferFields(objects, prefix + name + ".", true, notes) };
      note(`object (its fields are checked, never indexed; to filter on one, copy it to a top-level field in transform)${extra ? "; " + extra : ""}.`);
      continue;
    }
    if (!values.length) { note("no values in the samples (only null, empty arrays or missing): left out; declare it by hand if you need it."); continue; }
    const kinds = new Set(values.map(v => typeof v));
    if (kinds.size > 1) { note(`mixes ${[...kinds].join(" and ")}: left out (stored, unchecked); normalise it in transform.`); continue; }
    const [field, why] = pick(name, values, nested);
    out[name] = { ...field, ...nullable } as Field;
    note(`${why}${extra ? "; " + extra : ""}.`);
  }
  return out;
}

/** One scalar field: its type and, outside objects, a conservative index. */
function pick(name: string, values: unknown[], nested: boolean): [Field, string] {
  const ix = <const T,>(index: T) => (nested ? {} : { index }) as { index?: T };
  if (typeof values[0] === "boolean") return [{ type: "boolean" }, "boolean (filterable with eq)"];
  if (typeof values[0] === "number") {
    const nums = values as number[];
    if (nums.every(Number.isSafeInteger)) {
      const lo = Math.min(...nums), hi = Math.max(...nums), timeish = /(at|date|time|timestamp|ts|ms|millis)$/i.test(name);
      // ponytail: epoch detection is a name + magnitude heuristic; the note asks the user to confirm it.
      if (timeish && lo >= 1e11 && hi < 1e14) return [{ type: "datetime", format: "unix-milliseconds", ...ix({ range: true, sort: true }) }, "integers named like a time, in the range of Unix milliseconds → datetime unix-milliseconds with range + sort (check that it is a timestamp)"];
      if (timeish && lo >= 1e8 && hi < 1e11) return [{ type: "datetime", format: "unix-seconds", ...ix({ range: true, sort: true }) }, "integers named like a time, in the range of Unix seconds → datetime unix-seconds with range + sort (check that it is a timestamp)"];
      return [{ type: "i64", ...ix({ range: true, sort: true }) }, "integers → i64 with range + sort (use f64 if fractions can occur)"];
    }
    return [{ type: "f64", ...ix({ range: true, sort: true }) }, "numbers with fractions → f64 with range + sort"];
  }
  const strs = values as string[];
  if (strs.every(s => validValue(s, { type: "datetime", format: "iso8601" }))) return [{ type: "datetime", format: "iso8601", ...ix({ range: true, sort: true }) }, "ISO 8601 date-times → datetime with range + sort"];
  if (strs.every(s => UUID_RE.test(s))) return [{ type: "uuid", ...ix({ type: "keyword" }) }, "UUIDs → uuid with a keyword index (eq / in)"];
  const distinct = new Set(strs).size, words = strs.reduce((a, s) => a + s.split(/\s+/).filter(Boolean).length, 0) / strs.length;
  const longest = Math.max(...strs.map(s => new TextEncoder().encode(s).length));
  if (words >= 3 || longest > 1024) return [{ type: "string", ...ix({ type: "text", analyzer: "standard" }) }, `free text (${words.toFixed(1)} words on average) → text index (full-text search, BM25)`];
  if (distinct <= Math.min(100, Math.max(2, strs.length / 2))) return [{ type: "string", ...ix({ type: "keyword" }) }, `${distinct} distinct values → keyword index (eq / in / group by; add sort: true to order by it, range: true for ranges)`];
  return [{ type: "string", ...ix(false) }, `short text with many distinct values (${distinct}) → not indexed; give it index: { type: "keyword" } if you filter on it`];
}
