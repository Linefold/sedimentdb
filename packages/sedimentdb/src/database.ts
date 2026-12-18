// The public API: open, Database, Transaction, databases, removeDatabase(s).
import type { Packet } from "./channel.ts";
import { Connection } from "./connection.ts";
import { DatabaseClosedError, RetryError, SedimentError, mapError, fail } from "./errors.ts";
import {
  QueryBuilder, checkCursorView, compileGroups, compileHits, decodeCount, decodeGet, decodeGroups, decodeHits, isGroups, page,
  type GroupsQuery, type Hit, type HitsQuery,
} from "./query.ts";
import { checkKey, documentJson, engineSchema, mutation, mutationPayload, sourceMutation, validateSchema, type IndexSchema, type Schema, type WriteOp } from "./schema.ts";
import { FRAME_OVERHEAD, MAX_FRAME, canonicalJson, frame, keyHex, utf8, type KeyType } from "./wire.ts";

/** The package version; test/version.test.ts keeps it equal to package.json. */
export const version = "0.2.0";
/** The on-disk format. A database written by another format version must be removed and rebuilt. */
export const storageVersion = 1;
const SOURCE_INLINE = 262_144, MAX_SOURCES = 268_435_456, SOURCE_CHUNK = 262_144, MAX_OPS = 100_000, TXN_OPS = 10_000, TXN_FRAME = 4 * 1024 * 1024, MAX_GET = 100_000;
const NAME = /^[a-zA-Z0-9._-]+$/;

export interface OpenOptions {
  /** Transactions open at once, 1–4096 (default 256). */
  maxOpenTransactions?: number;
  /** "strict" (default): a write resolves after the WAL is flushed to disk. "relaxed": it resolves once the WAL write is
   *  done, without waiting for the flush; faster, but a crash of the OS or the device can lose the last writes. */
  durability?: "relaxed" | "strict";
  /** Send documents above 256 KiB to the worker in chunks (up to 256 MiB per write) instead of inline (8 MiB each). */
  uploadLargeDocuments?: boolean;
  /** Where to load the engine worker from (default: `dist/worker-entry.js` of this package). The tab that owns the
   *  database starts the worker, so give every tab the same URLs. */
  workerUrl?: string | URL;
  /** Where to load `sedimentdb.wasm` from (default: the package root). */
  wasmUrl?: string | URL;
}
type Signal = { signal?: AbortSignal };
type ReadRequest = { type: "get"; index: string; key: string | number; select?: string[] | "*" } | { type: "getMany"; index: string; keys: (string | number)[]; select?: string[] | "*" }
  | { type: "count"; index: string; where?: unknown } | { type: "query"; query: (HitsQuery | GroupsQuery) & { from: string } };
interface Compiled { requests: Record<string, unknown>[]; decode(results: { data: any; buffer: ArrayBuffer }[], view: string): unknown }
interface CatalogIndex { id: number; name: string; key: { type: KeyType }; source: IndexSchema }

const checkName = (name: unknown) => {
  if (typeof name !== "string" || !NAME.test(name) || name === "." || name === ".." || utf8(name).length > 128) fail("INVALID_NAME", "Invalid database name", "open");
};
const local = new Map<string, { conn: Promise<Connection>; dbs: Set<Database> }>();

/** Validate a schema and return it unchanged. */
export function schema<S extends Schema>(s: S): S { validateSchema(s); return s; }

export async function open(name: string, userSchema?: Schema, options: OpenOptions = {}): Promise<Database> {
  checkName(name);
  const max = options.maxOpenTransactions ?? 256;
  if (!Number.isSafeInteger(max) || max < 1 || max > 4096) fail("LIMIT_EXCEEDED", "maxOpenTransactions must be an integer from 1 through 4096", "open");
  const schemas = userSchema && Object.keys(userSchema).length ? engineSchema(validateSchema(userSchema)) : undefined;
  try {
    let entry = local.get(name);
    if (!entry) {
      const durability = options.durability ?? "strict";
      if (durability !== "strict" && durability !== "relaxed") fail("INVALID_SCHEMA", 'durability must be "strict" or "relaxed"', "open");
      entry = { conn: Connection.open(name, { schemas, maxOpenTransactions: max, durability, uploads: options.uploadLargeDocuments === true, urls: { workerUrl: options.workerUrl, wasmUrl: options.wasmUrl } }), dbs: new Set() };
      local.set(name, entry);
      entry.conn.catch(() => local.delete(name));
    }
    const conn = await entry.conn;
    if (schemas) {
      const have = Object.fromEntries(conn.catalog.indexes.map((i: CatalogIndex) => [i.name, i.source]));
      if (canonicalJson(have) !== canonicalJson(Object.fromEntries(Object.entries(schemas).map(([k, v]) => [k, v.source]))))
        throw Object.assign(new Error("The stored schema differs from the requested one"), { code: "SCHEMA_MISMATCH" });
    }
    const db = new Database(name, conn);
    entry.dbs.add(db);
    conn.onRemoved = () => { for (const d of entry!.dbs) void d.closeFor(new DatabaseClosedError("Another instance removed the database", { operation: "close", reason: "removed" })); };
    return db;
  } catch (e) {
    const entry = local.get(name);
    if (entry && !entry.dbs.size) { local.delete(name); void entry.conn.then(c => c.close(), () => {}); }
    throw mapError(e, "open");
  }
}

export class Database {
  readonly name: string;
  private conn: Connection;
  private writeTail: Promise<unknown> = Promise.resolve();
  /** The batch of writes made in this microtask. It joins `writeTail` when it is created (prev → done), so a read,
   *  close or transaction started in the same tick waits for it (reads see earlier writes). */
  private batch: { ops: Uint8Array[]; calls: { n: number; resolve(v: { commit: string; operations: number }): void; reject(e: unknown): void }[];
    prev: Promise<unknown>; done: (v: unknown) => void } | undefined;
  private lastCommit = "0";
  private closedBy: Error | undefined;
  private closing: Promise<void> | undefined;
  private errorListeners = new Set<(e: Error) => void>();
  private closeListeners = new Set<() => void>();

  constructor(name: string, conn: Connection) { this.name = name; this.conn = conn; }
  get closed(): boolean { return this.closedBy !== undefined; }
  get schema(): Schema { return Object.fromEntries(this.conn.catalog.indexes.map((i: CatalogIndex) => [i.name, i.source])); }
  onError(cb: (e: Error) => void): () => void { this.errorListeners.add(cb); return () => this.errorListeners.delete(cb); }
  onClose(cb: () => void): () => void { this.closeListeners.add(cb); return () => this.closeListeners.delete(cb); }
  subscribe(cb: (event: unknown) => void): () => void { let on = true; this.conn.on("lifecycle", p => on && cb(p.data)); return () => (on = false); }

  private check(op: string): void { if (this.closedBy) throw this.closedBy instanceof SedimentError ? this.closedBy : new DatabaseClosedError("The database handle is closed", { operation: op, reason: "closed" }); }
  private async run<T>(op: string, fn: () => Promise<T>, signal?: AbortSignal): Promise<T> {
    this.check(op); signal?.throwIfAborted();
    try { return await fn(); } catch (e) {
      if (signal?.aborted) throw signal.reason;
      const err = mapError(e, op);
      if ((err as SedimentError).code === "INTERNAL" || (err as SedimentError).code === "CORRUPTION") for (const l of this.errorListeners) queueMicrotask(() => l(err));
      throw err;
    }
  }
  definition(index: string, op: string): CatalogIndex {
    const d = this.conn.catalog.indexes.find((i: CatalogIndex) => i.name === index);
    if (!d) throw new SedimentError("INDEX_NOT_FOUND", `Index ${JSON.stringify(index)} does not exist`, { operation: op });
    return d;
  }
  request(command: string, packet: Packet = { data: null }, signal?: AbortSignal): Promise<Packet> { return this.conn.request(command, packet, { signal }); }

  // ---- writes ----
  /** Validate and encode write operations. With `uploadLargeDocuments`, a document above 256 KiB travels as an upload
   *  (op 9 + chunks) instead of inline, up to 256 MiB of uploads per write. */
  encode(ops: WriteOp[], op = "write", sources?: { ordinal: number; index: string; key: string; json: Uint8Array }[]): Uint8Array[] {
    if (!Array.isArray(ops)) fail("INVALID_DOCUMENT", "write takes a list of operations", op);
    let sourceBytes = 0;
    return ops.map((o, ordinal) => {
      if (!o || typeof o !== "object" || !["upsert", "delete", "clear"].includes(o.type)) fail("INVALID_DOCUMENT", "An operation needs the type upsert, delete, or clear", op);
      const d = this.definition(o.index, op);
      if (o.type !== "clear") checkKey(o.key, d.key.type, op);
      if (o.type !== "upsert") return mutation(o, d.key.type);
      const json = documentJson(o.index, o.document, d.source, op, sources ? MAX_SOURCES : undefined), bytes = utf8(json);
      if (!sources || bytes.length <= SOURCE_INLINE) {
        if (bytes.length > 8_388_608) fail("LIMIT_EXCEEDED", "The source input exceeds its byte limit", op);
        return mutation(o, d.key.type, json);
      }
      if ((sourceBytes += bytes.length) > MAX_SOURCES) fail("LIMIT_EXCEEDED", "The source input exceeds its byte limit", op);
      sources.push({ ordinal, index: o.index, key: keyHex(o.key, d.key.type), json: bytes });
      return sourceMutation(o.index, o.key, d.key.type, ordinal);
    });
  }
  /** One write whose large documents are uploaded first (sourceBegin, group / chunks / end per document, seal, commit). */
  private async writeSources(muts: Uint8Array[], sources: { ordinal: number; index: string; key: string; json: Uint8Array }[]): Promise<{ commit: string; operations: number }> {
    const f = frame(mutationPayload(muts)), total = sources.reduce((a, x) => a + x.json.length, 0);
    const req = (command: string, data: unknown, buffers?: Record<string, ArrayBuffer>) => this.conn.request(command, { data, buffers });
    const send = async () => {
      const { token } = (await req("sourceBegin", { catalogVersion: this.conn.catalog.version, sourceBytes: total, stagedBytes: total, frameBytes: f.length + 76 * sources.length }, { frame: f.buffer as ArrayBuffer })).data as { token: bigint };
      try {
        for (const x of sources) {
          await req("sourceControl", { token, operation: "group", ordinal: x.ordinal, index: x.index, key: x.key });
          for (let at = 0, sequence = 0; at < x.json.length; at += SOURCE_CHUNK, sequence++) await req("sourceChunk", { token, sequence }, { chunk: x.json.slice(at, at + SOURCE_CHUNK).buffer as ArrayBuffer });
          await req("sourceControl", { token, operation: "end" });
        }
        await req("sourceControl", { token, operation: "seal" });
        return (await req("sourceCommit", { token })).data as { commitSeq: bigint };
      } catch (e) { await req("sourceControl", { token, operation: "abort" }).catch(() => {}); throw e; }
    };
    const sent = this.writeTail.catch(() => {}).then(send);
    this.writeTail = sent;
    const r = await sent;
    this.lastCommit = String(r.commitSeq);
    return { commit: this.lastCommit, operations: muts.length };
  }
  write(ops: WriteOp[], opts: Signal = {}): Promise<{ commit: string; operations: number }> {
    return this.run("write", async () => {
      const sources = this.conn.uploads ? [] as Parameters<Database["writeSources"]>[1] : undefined, encoded = this.encode(ops, "write", sources);
      if (sources?.length) { if (this.batch) this.flushBatch(); return this.writeSources(encoded, sources); }
      if (encoded.length === 0) { await this.writeTail.catch(() => {}); return { commit: this.lastCommit, operations: 0 }; }
      if (encoded.length > MAX_OPS) { const p = this.staged(encoded); this.writeTail = p; return p; }
      if (encoded.reduce((a, m) => a + 4 + m.length, 4 + FRAME_OVERHEAD) > MAX_FRAME) fail("LIMIT_EXCEEDED", "The write exceeds the WAL frame limit", "write");
      return new Promise((resolve, reject) => {
        // A batch takes a call while it stays within 4 MiB and 10,000 operations; else the batch goes now.
        const b = this.batch, bytes = (ms: Uint8Array[]) => ms.reduce((a, m) => a + 4 + m.length, 0);
        if (b && (bytes(b.ops) + bytes(encoded) + 4 + FRAME_OVERHEAD > TXN_FRAME || b.ops.length + encoded.length > TXN_OPS)) this.flushBatch();
        if (!this.batch) {
          let done!: (v: unknown) => void;
          const nb = this.batch = { ops: [], calls: [], prev: this.writeTail, done: v => done(v) };
          this.writeTail = new Promise(r => { done = r; });
          queueMicrotask(() => this.batch === nb && this.flushBatch());
        }
        this.batch.ops.push(...encoded); this.batch.calls.push({ n: encoded.length, resolve, reject });
      });
    }, opts.signal);
  }
  /** Writes made in one microtask become one frame; frames go out in order. */
  private flushBatch(): void {
    const b = this.batch!; this.batch = undefined;
    const f = frame(mutationPayload(b.ops));
    const sent = b.prev.catch(() => {}).then(() => this.conn.request("write", { data: { catalogVersion: this.conn.catalog.version }, buffers: { frame: f.buffer as ArrayBuffer } }));
    // The tail already holds this batch's place (`done`); settle it when the write does, whatever the outcome.
    sent.then(() => b.done(undefined), () => b.done(undefined));
    sent.then(r => { this.lastCommit = String((r.data as { commitSeq: bigint }).commitSeq); for (const c of b.calls) c.resolve({ commit: this.lastCommit, operations: c.n }); },
      e => { for (const c of b.calls) c.reject(e); });
  }
  /** More than 100,000 operations: a write transaction of frames ≤ 10,000 operations and 4 MiB. */
  private async staged(ops: Uint8Array[]): Promise<{ commit: string; operations: number }> {
    if (this.batch) this.flushBatch();
    await this.writeTail.catch(() => {});
    const tx = await Transaction.begin(this, "write", 30_000);
    try {
      for (let i = 0; i < ops.length;) {
        const part: Uint8Array[] = []; let bytes = 4 + FRAME_OVERHEAD;
        while (i < ops.length && part.length < TXN_OPS && (part.length === 0 || bytes + 4 + ops[i]!.length <= TXN_FRAME)) { bytes += 4 + ops[i]!.length; part.push(ops[i++]!); }
        await tx.stageFrame(frame(mutationPayload(part)));
      }
      const r = await tx.commit();
      this.lastCommit = r.commit;
      return { commit: r.commit, operations: ops.length };
    } finally { await tx.close(); }
  }

  // ---- reads ----
  compileRead(req: ReadRequest): Compiled {
    if (!req || typeof req !== "object") fail("INVALID_QUERY", "A request must be an object with from: the name of the index to read", "read");
    switch (req.type) {
      case "count": return { requests: [{ type: "count", index: (this.definition(req.index, "read"), req.index), filter: compileHits({ where: req.where }, req.index, 0).filter }], decode: ([r]) => decodeCount(r!.buffer) };
      case "get": case "getMany": {
        const d = this.definition(req.index, "read"), keys = req.type === "get" ? [req.key] : [...req.keys];
        const hex = keys.map(k => (checkKey(k, d.key.type, "read"), keyHex(k, d.key.type)));
        const fields = req.select === undefined || req.select === "*" ? undefined : [...new Set(req.select)];
        const chunks = Array.from({ length: Math.max(1, Math.ceil(hex.length / MAX_GET)) }, (_, i) => hex.slice(i * MAX_GET, (i + 1) * MAX_GET));
        return { requests: chunks.map(k => ({ type: "get", index: req.index, keys: k, fields })), decode: rs => {
          const docs = rs.flatMap(r => decodeGet(r.buffer, d.key.type, r.data.documents).map(h => h?.document ?? null));
          return req.type === "get" ? docs[0] ?? null : docs;
        } };
      }
      case "query": {
        const q = req.query as unknown as Record<string, unknown>;
        if (!q || typeof q.from !== "string") fail("INVALID_QUERY", "A query request of read() needs query.from: the name of the index to read", "read");
        const index = q.from as string, d = this.definition(index, "query");
        if (isGroups(q)) {
          const { filter, aggregate } = compileGroups(q as unknown as GroupsQuery), withCount = q.count === true;
          return { requests: [{ type: "query", index, filter, aggregate }], decode: ([r]) => { const g = decodeGroups(r!.buffer); return withCount ? { groups: g.groups, count: g.total } : { groups: g.groups }; } };
        }
        const c = compileHits(q as HitsQuery, index, d.id), total = q.total === true;
        return {
          requests: [{ type: "query", index, filter: c.filter, first: c.limit, after: c.after, fields: c.fields, sort: c.sort, includeTotal: total }],
          decode: ([r], view) => {
            checkCursorView(c.cursorView, view);
            const h = decodeHits(r!.buffer, d.key.type, r!.data.documents);
            return { hits: h.hits, total: total ? h.total : undefined, commit: String(r!.data.commitSeq), page: page(index, c.binding, r!.data.hasNextPage, r!.data.cursor, view) };
          },
        };
      }
    }
    if ((req as { type?: string }).type === "aggregate") fail("INVALID_QUERY", 'read() has no aggregate request. A query with a select record groups, as in { type: "query", query: { from, select, groupBy } }', "read");
    return fail("INVALID_QUERY", "Unknown read request type", "read");
  }
  /** One `read` command for many requests: one consistent snapshot. */
  async readWith(reqs: ReadRequest[], tx?: Transaction, signal?: AbortSignal): Promise<{ commit: string; results: unknown[] }> {
    const compiled = reqs.map(r => this.compileRead(r));
    if (!tx) await this.writeTail.catch(() => {});
    const r = await this.conn.request("read", { data: { requests: compiled.flatMap(c => c.requests), transaction: tx?.id } }, { signal });
    const data = r.data as { commitSeq: bigint; results: any[] }, commit = String(data.commitSeq), view = tx ? tx.view : commit;
    let at = 0;
    return { commit, results: compiled.map(c => { const n = c.requests.length, slice = data.results.slice(at, at + n).map((d, i) => ({ data: d, buffer: r.buffers![at + i]! })); at += n; return c.decode(slice, view); }) };
  }
  read(requests: ReadRequest[], opts: Signal = {}): Promise<unknown[]> { return this.run("read", async () => (await this.readWith(requests, undefined, opts.signal)).results, opts.signal); }
  readSnapshot(requests: ReadRequest[], opts: Signal = {}): Promise<{ commit: string; results: unknown[] }> { return this.run("read", () => this.readWith(requests, undefined, opts.signal), opts.signal); }
  get(index: string, key: string | number, opts: Signal & { select?: string[] | "*" } = {}): Promise<unknown> {
    return this.run("get", async () => (await this.readWith([{ type: "get", index, key, select: opts.select }], undefined, opts.signal)).results[0], opts.signal);
  }
  getMany(index: string, keys: (string | number)[], opts: Signal & { select?: string[] | "*" } = {}): Promise<unknown[]> {
    return this.run("getMany", async () => (await this.readWith([{ type: "getMany", index, keys, select: opts.select }], undefined, opts.signal)).results[0] as unknown[], opts.signal);
  }
  count(index: string, where?: unknown, opts: Signal = {}): Promise<number> {
    return this.run("count", async () => (await this.readWith([{ type: "count", index, where }], undefined, opts.signal)).results[0] as number, opts.signal);
  }
  query(): QueryBuilder;
  query(request: (HitsQuery | GroupsQuery) & { from: string }, opts?: Signal): Promise<any>;
  query(request?: (HitsQuery | GroupsQuery) & { from: string }, opts: Signal = {}): any {
    if (request === undefined) return new QueryBuilder(q => this.query(q as any));
    if (typeof request !== "object" || request === null || typeof (request as { from?: unknown }).from !== "string") fail("INVALID_QUERY", "A request needs from: the name of the index to read", "query");
    return this.run("query", async () => (await this.readWith([{ type: "query", query: request }], undefined, opts.signal)).results[0], opts.signal);
  }
  /** Every hit of a query, in pages, inside one readonly transaction (snapshot-consistent). */
  async *scan(index: string, q: { where?: unknown; sort?: unknown; select?: string[] | "*" } = {}, opts: Signal & { pageSize?: number; idleTimeoutMs?: number } = {}): AsyncGenerator<Hit> {
    const size = opts.pageSize ?? 256;
    if (!Number.isSafeInteger(size) || size < 1 || size > MAX_OPS) fail("LIMIT_EXCEEDED", "pageSize must be an integer from 1 through 100000", "scan");
    const tx = await this.transaction({ mode: "readonly", idleTimeoutMs: opts.idleTimeoutMs, signal: opts.signal });
    try {
      let after: string | undefined;
      do {
        let r: { hits: Hit[]; page: { cursor?: string } };
        try { r = await tx.query({ from: index, ...q, limit: size, after }); }
        catch (e) { if ((e as SedimentError).code === "TRANSACTION_COMPLETE") fail("LIMIT_EXCEEDED", "The scan idle timeout expired", "scan"); throw e; }
        yield* r.hits;
        after = r.page.cursor;
      } while (after);
    } finally { await tx.close(); }
  }
  transaction(opts: Signal & { mode?: "readonly" | "readwrite"; idleTimeoutMs?: number } = {}): Promise<Transaction> {
    return this.run("transaction", async () => {
      const mode = opts.mode ?? "readwrite";
      if (mode !== "readonly" && mode !== "readwrite") fail("INVALID_DOCUMENT", 'mode must be "readonly" or "readwrite"', "transaction");
      const idle = opts.idleTimeoutMs ?? 30_000;
      if (!Number.isSafeInteger(idle) || idle < 1000 || idle > 600_000) fail("LIMIT_EXCEEDED", "idleTimeoutMs must be an integer from 1000 through 600000", "transaction");
      await this.writeTail.catch(() => {});
      return Transaction.begin(this, mode, idle, opts.signal);
    }, opts.signal);
  }

  // ---- schema, diagnostics, lifecycle ----
  unsafeCreateIndex(name: string, def: IndexSchema, opts: Signal = {}): Promise<void> {
    return this.run("unsafeCreateIndex", async () => {
      if (this.conn.catalog.indexes.some((i: CatalogIndex) => i.name === name)) fail("INDEX_EXISTS", `Index ${JSON.stringify(name)} already exists`, "unsafeCreateIndex");
      const s = engineSchema(validateSchema({ [name]: def }))[name];
      await this.writeTail.catch(() => {});
      const r = await this.conn.request("schema", { data: { type: "create", name, schema: s } }, { signal: opts.signal });
      this.conn.catalog = (r.data as { catalog: unknown }).catalog;
    }, opts.signal);
  }
  unsafeDeleteIndex(name: string, opts: Signal = {}): Promise<void> {
    return this.run("unsafeDeleteIndex", async () => {
      this.definition(name, "unsafeDeleteIndex");
      await this.writeTail.catch(() => {});
      const r = await this.conn.request("schema", { data: { type: "delete", name } }, { signal: opts.signal });
      this.conn.catalog = (r.data as { catalog: unknown }).catalog;
    }, opts.signal);
  }
  flush(): Promise<{ segmentId: string }> {
    return this.run("flush", async () => {
      await this.writeTail.catch(() => {});
      const r = (await this.conn.request("flush")).data as { segmentId: string };
      if (r.segmentId === "0") fail("INTERNAL", "There are no WAL transactions to flush", "flush");
      return r;
    });
  }
  stats(): Promise<any> { return this.run("stats", async () => (await this.conn.request("stats")).data); }
  /** Close this handle. Closing a tab's last handle stops its engine, which first publishes what the write-ahead log
   *  still holds: the next open then loads already-indexed segments instead of indexing those writes again. */
  close(): Promise<void> { return this.closeFor(new DatabaseClosedError("The database handle is closed", { operation: "close", reason: "closed" })); }
  closeFor(reason: Error): Promise<void> {
    if (this.closing) return this.closing;
    this.closedBy = reason;
    if (reason instanceof DatabaseClosedError && reason.reason !== "closed") for (const l of this.errorListeners) queueMicrotask(() => l(reason));
    for (const l of this.closeListeners) queueMicrotask(l);
    return (this.closing = (async () => {
      await this.writeTail.catch(() => {});
      const entry = local.get(this.name);
      entry?.dbs.delete(this);
      if (entry && !entry.dbs.size) { local.delete(this.name); await this.conn.close(); }
    })());
  }
  async delete(): Promise<void> { await this.close(); await removeDatabase(this.name); }
}

export class Transaction {
  readonly db: Database;
  readonly id: number;
  readonly uuid = crypto.randomUUID();
  private stages = 0;
  private operations = 0;
  private ended = false;
  private readonly mode: string;
  private constructor(db: Database, id: number, mode: string) { this.db = db; this.id = id; this.mode = mode; }
  static async begin(db: Database, mode: string, idleTimeoutMs: number, signal?: AbortSignal): Promise<Transaction> {
    const r = await db.request("beginTransaction", { data: { mode, idleTimeoutMs } }, signal);
    return new Transaction(db, (r.data as { transaction: number }).transaction, mode);
  }
  get view(): string { return `transaction:${this.uuid}:${this.stages}`; }
  get closed(): boolean { return this.ended; }
  private async run<T>(op: string, fn: () => Promise<T>): Promise<T> {
    if (this.ended) throw new SedimentError("TRANSACTION_COMPLETE", "The transaction ended", { operation: op });
    try { return await fn(); } catch (e) {
      const err = mapError(e, op);
      if (["TRANSACTION_COMPLETE", "CONFLICT", "SCHEMA_CHANGED"].includes((err as SedimentError).code)) this.ended = true;
      throw err;
    }
  }
  get(index: string, key: string | number, opts: { select?: string[] | "*" } = {}) { return this.run("get", async () => (await this.db.readWith([{ type: "get", index, key, select: opts.select }], this)).results[0]); }
  getMany(index: string, keys: (string | number)[], opts: { select?: string[] | "*" } = {}) { return this.run("getMany", async () => (await this.db.readWith([{ type: "getMany", index, keys, select: opts.select }], this)).results[0] as unknown[]); }
  count(index: string, where?: unknown) { return this.run("count", async () => (await this.db.readWith([{ type: "count", index, where }], this)).results[0] as number); }
  query(request: (HitsQuery | GroupsQuery) & { from: string }): Promise<any> { return this.run("query", async () => (await this.db.readWith([{ type: "query", query: request }], this)).results[0]); }
  read(requests: ReadRequest[]) { return this.run("read", async () => (await this.db.readWith(requests, this)).results); }
  write(ops: WriteOp[]): Promise<{ operations: number }> {
    return this.run("write", async () => {
      if (this.mode === "readonly") fail("INVALID_DOCUMENT", "A readonly transaction cannot write", "write");
      const encoded = this.db.encode(ops);
      for (let i = 0; i < encoded.length;) {
        const part: Uint8Array[] = []; let bytes = 4 + FRAME_OVERHEAD;
        while (i < encoded.length && part.length < TXN_OPS && (part.length === 0 || bytes + 4 + encoded[i]!.length <= TXN_FRAME)) { bytes += 4 + encoded[i]!.length; part.push(encoded[i++]!); }
        // A write is all or nothing: if a later frame fails, the frames before it must not be committed.
        try { await this.stageFrame(frame(mutationPayload(part))); } catch (e) { if (i > part.length) await this.abort().catch(() => {}); throw e; }
      }
      return { operations: encoded.length };
    });
  }
  async stageFrame(f: Uint8Array): Promise<void> {
    const r = (await this.db.request("write", { data: { transaction: this.id }, buffers: { frame: f.buffer as ArrayBuffer } })).data as { mutations: number; stages: number };
    this.stages = r.stages; this.operations += r.mutations;
  }
  commit(): Promise<{ commit: string; operations: number }> {
    return this.run("commit", async () => {
      this.ended = true;
      const r = (await this.db.request("commitTransaction", { data: { transaction: this.id } })).data as { commitSeq: bigint };
      return { commit: String(r.commitSeq), operations: this.operations };
    });
  }
  async abort(): Promise<void> {
    if (this.ended) return;
    this.ended = true;
    try { await this.db.request("abortTransaction", { data: { transaction: this.id } }); } catch (e) { throw mapError(e, "abort"); }
  }
  async close(): Promise<void> { await this.abort().catch(() => {}); }
}

// ---- databases, removal ----
async function root(): Promise<FileSystemDirectoryHandle> {
  if (!navigator.storage?.getDirectory) fail("UNSUPPORTED_ENVIRONMENT", "OPFS is not available");
  return navigator.storage.getDirectory();
}
export async function databases(): Promise<{ name: string }[]> {
  const out: { name: string }[] = [], r = await root();
  for await (const [name, h] of (r as any).entries() as AsyncIterable<[string, FileSystemHandle]>) {
    if (h.kind !== "directory") continue;
    try { const t = await (await (await (h as FileSystemDirectoryHandle).getFileHandle("catalog.json")).getFile()).text(); const c = JSON.parse(t); if (c && typeof c === "object" && !Array.isArray(c)) out.push({ name }); } catch {}
  }
  return out.sort((a, b) => (a.name < b.name ? -1 : a.name > b.name ? 1 : 0));
}
export async function removeDatabase(name: string): Promise<void> {
  checkName(name);
  Connection.broadcastRemoved(name);
  const entry = local.get(name);
  if (entry) for (const d of entry.dbs) await d.closeFor(new DatabaseClosedError("The database was removed", { operation: "removeDatabase", reason: "removed" }));
  const signal = AbortSignal.timeout(10_000);
  try {
    await navigator.locks.request(`sedimentdb:${name}:open`, { mode: "exclusive", signal }, () =>
      navigator.locks.request(`sedimentdb:${name}:writer`, { mode: "exclusive", signal }, async () => {
        try { await (await root()).removeEntry(name, { recursive: true }); } catch (e) { if ((e as Error).name !== "NotFoundError") throw e; }
      }));
  } catch (e) {
    if (signal.aborted) throw new RetryError(`Timed out while waiting for other instances to close database ${JSON.stringify(name)}`, { operation: "removeDatabase", reason: "busy" });
    throw mapError(e, "removeDatabase");
  }
}
export async function removeDatabases(): Promise<void> {
  const errors: unknown[] = [];
  for (const { name } of await databases()) await removeDatabase(name).catch(e => errors.push(e));
  if (errors.length === 1) throw errors[0];
  if (errors.length > 1) throw new AggregateError(errors, "Some databases could not be removed");
}
