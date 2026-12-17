// The engine worker: drives the sedimentdb wasm over OPFS sync access handles. It owns the WAL file, the manifest and
// the segment files; the wasm owns the indexes.
//
// ponytail: one worker. The WAL writer and the segment builder are objects here, and the segment builder is runtime 3
// of the same wasm instance. One serial queue orders every engine call (writes, reads, freezes, compaction). Split them
// into workers when segment builds must stop blocking reads.
import { Channel, Failure, type Packet, type PortLike } from "./channel.ts";
import { Dir, Engine, STATUS, WasmError, instantiate, type DirectoryLike } from "./engine.ts";
import {
  CATALOG, CONTINUES, FRAME_HEADER, FRAME_TRAILER, R, W, canonicalJson, emptyManifest, frame, frameChecksumOk, frameHeader, framePayload,
  fromHex, manifestName, markerName, maskName, readPublication, readManifest, readWalHeader, segmentName, sourceName, stampFrame, text, utf8,
  walHeader, walName, writeManifest, writeSegment, type Manifest, type Segment,
} from "./wire.ts";

export interface WorkerArgs { name: string; wasm: string; life: string; durability: "relaxed" | "strict"; uploads: boolean }
const TAG = {
  DUMP: 7, COMMIT_SEGMENT: 9, PLAN_QUERY: 13, SELECT_COMPACTION: 26, START_COMPACTION: 27, STEP_COMPACTION: 28, FINISH_COMPACTION: 29,
  PLAN_COMPACTION: 30, ABORT_COMPACTION: 31, PLAN_MULTI_GET: 32, EXECUTE: 43, MATERIALIZE: 44, MATERIALIZE_MULTI_GET: 45, COMMIT_COMPACTION: 52,
  PLAN_RECOVERY: 53, RECOVER: 54, PLAN_SEGMENT: 55, INSTALL: 62, INSTALL_COMPACTED: 63, CONFIGURE_CATALOG: 64, SEAL_NEXT: 82, SEAL_ABORT: 83,
  FREEZE: 86, REFERENCED: 87, BEGIN: 94, COMMIT_TXN: 96, ABORT_TXN: 97,
} as const;
const MAX_FRAME_BYTES = 67_108_864, DEFAULT_FIRST = 100, IDLE_CHECKPOINT_MS = 5_000, AGE_CHECKPOINT_MS = 60_000;

/** A worker-side error the main thread maps by code: REJECTED / CAPACITY / LIMIT_EXCEEDED leave the database usable. */
const rejected = (msg: string, code = "REJECTED") => new Failure(code, msg);
const closedError = () => new Failure("CLOSED", "The database is not open");
const randomU64 = () => crypto.getRandomValues(new BigUint64Array(1))[0]! || 1n;
const u64 = (b: Uint8Array) => new R(b).u64();

/** Hold a Web Lock until the returned release is called. */
function hold(name: string, mode: LockMode, signal?: AbortSignal): Promise<() => void> {
  return new Promise((granted, fail) => {
    navigator.locks.request(name, { mode, signal }, () => new Promise<void>(release => granted(release))).catch(fail);
  });
}

async function compile(url: string): Promise<WebAssembly.Module> {
  try {
    const res = await fetch(url);
    if (!res.ok) throw new Error(`HTTP ${res.status}`);
    return await WebAssembly.compile(await res.arrayBuffer());
  } catch (e) {
    throw new Failure("UNSUPPORTED_ENVIRONMENT", `The sedimentdb engine did not load: ${(e as Error).message}`);
  }
}
async function databaseDir(name: string): Promise<DirectoryLike> {
  if (!navigator.storage?.getDirectory) throw new Failure("UNSUPPORTED_ENVIRONMENT", "OPFS is not available");
  const root = await navigator.storage.getDirectory();
  return (await root.getDirectoryHandle(name, { create: true })) as unknown as DirectoryLike;
}

/** Serve one engine worker on `port` (the port of the main thread's `connect` message). Returns `stop` (terminate). */
export function serve(port: PortLike, args: WorkerArgs): { stop(): Promise<void> } {
  const ch = new Channel(port);
  let state: "idle" | "opening" | "open" | "closed" = "idle", db: Database | undefined;
  let releaseLife: () => void = () => {};
  const life = hold(args.life, "exclusive").then(r => { releaseLife = r; });
  let stopping: Promise<void> | undefined;
  const stop = () => stopping ??= (async () => {
    state = "closed";
    await db?.close().catch(() => {});
    await life; releaseLife();
    setTimeout(() => ch.close(), 0); // after the reply of the request that stopped us
  })();
  const ready = () => { if (state !== "open" || !db) throw closedError(); return db; };

  ch.on("hidden", () => db?.checkpoint());
  ch.handle("open", async ({ data }, progress, signal) => {
    if (state !== "idle") throw new Error("The engine has already started or closed");
    state = "opening";
    try {
      const d = data as { schemas?: Record<string, unknown>; maxOpenTransactions?: number } | null;
      db = await Database.open(args, d?.schemas, () => progress({ data: "elected" }), signal, e => ch.emit(e.name, e.packet));
      db.e.setOpenTransactionLimit(d?.maxOpenTransactions ?? 256);
      state = "open";
      return { data: { nextCommitSeq: db.visible + 1n, catalog: db.catalog() } };
    } catch (e) { await stop(); throw e; }
  });
  ch.handle("schema", async ({ data }) => ({ data: await ready().changeSchema(data) }));
  ch.handle("write", async ({ data, buffers }) => {
    const d = data as { catalogVersion?: number; transaction?: number } | null, f = new Uint8Array(buffers!.frame!);
    return { data: d?.transaction !== undefined ? await ready().stage(d.transaction, f) : await ready().write(f, d?.catalogVersion) };
  });
  ch.handle("read", async ({ data }) => ready().read(data as ReadData));
  ch.handle("sourceBegin", async ({ data, buffers }) => ({ data: await ready().sourceBegin(data as SourceBegin, new Uint8Array(buffers!.frame!)) }));
  ch.handle("sourceControl", async ({ data }) => (await ready().sourceControl(data as SourceControl), { data: null }));
  ch.handle("sourceChunk", async ({ data, buffers }) => (await ready().sourceChunk((data as { token: bigint }).token, new Uint8Array(buffers!.chunk!)), { data: null }));
  ch.handle("sourceCommit", async ({ data }) => ({ data: await ready().sourceCommit((data as { token: bigint }).token) }));
  ch.handle("beginTransaction", async ({ data }, _p, signal) => ({ data: await ready().txns.begin(data as any, signal) }));
  ch.handle("commitTransaction", async ({ data }) => ({ data: await ready().commit((data as any).transaction) }));
  ch.handle("abortTransaction", async ({ data }) => (await ready().txns.abort((data as any).transaction), { data: null }));
  ch.handle("holdTransaction", ({ data }) => (ready().txns.hold((data as any).transaction), { data: null }));
  ch.handle("flush", async () => ({ data: await ready().flush() }));
  ch.handle("stats", async () => ({ data: await ready().stats() }));
  ch.handle("close", async () => { await stop(); return { data: null }; });
  ch.handle("shutdown", async () => { await stop(); return { data: null }; });
  ch.onClose = () => { void stop(); };
  return { stop };
}

interface SourceBegin { catalogVersion: number; sourceBytes: number; stagedBytes: number; frameBytes: number }
interface SourceControl { token: bigint; operation: "group" | "end" | "seal" | "abort"; ordinal?: number; index?: string; key?: string }
const MAX_SOURCE_BYTES = 268_435_456, SOURCE_CHUNK = 262_144, MAX_UPLOADS = 64, UPLOAD_IDLE_MS = 30_000;

interface ReadRequest {
  type: "query" | "count" | "get"; index: string; filter?: string; sort?: string; first?: number; after?: { values: (string | null)[]; key: string };
  fields?: string[]; includeTotal?: boolean; aggregate?: Aggregate; keys?: string | string[];
}
interface ReadData { requests: ReadRequest[]; transaction?: number }
interface Aggregate {
  groups: { name: string; field: string; form: "value" | "expand" | "bucket"; bucket?: string }[];
  measures: { name: string; kind: string; field?: string; elements: boolean }[];
  having?: HavingNode; order: { column: string; descending: boolean }[]; limit: number;
}
type HavingNode = { type: string; clauses?: HavingNode[]; clause?: HavingNode; column?: string; value?: unknown; values?: unknown[]; lower?: { value: unknown; inclusive: boolean }; upper?: { value: unknown; inclusive: boolean } };

/** An open database: engine runtime, segment runtime, WAL, manifest, the serial queue. */
class Database {
  readonly dir: Dir;
  readonly e: Engine;
  readonly seg: Engine;
  readonly args: WorkerArgs;
  readonly emit: (ev: { name: string; packet: Packet }) => void;
  readonly txns: Transactions;
  catalogText = "";
  manifest: Manifest = emptyManifest();
  wal = { id: 1n, salt: 1n, first: 1n, end: 0 };
  visible = 0n;
  walBytes = 0;
  failure: Failure | undefined;
  private tail: Promise<unknown> = Promise.resolve();
  private releases: (() => void)[] = [];
  private idleTimer: ReturnType<typeof setTimeout> | undefined;
  private ageTimer: ReturnType<typeof setTimeout> | undefined;
  private obsoleteSegments = new Set<bigint>();
  private seedBase = randomU64();

  private constructor(args: WorkerArgs, dir: Dir, e: Engine, seg: Engine, emit: Database["emit"]) {
    this.args = args; this.dir = dir; this.e = e; this.seg = seg; this.emit = emit; this.txns = new Transactions(this);
  }

  /** Open: wasm + locks, catalog, fresh start or recovery, replay, open bookkeeping. */
  static async open(args: WorkerArgs, schemas: Record<string, unknown> | undefined, elected: () => void, signal: AbortSignal, emit: Database["emit"]): Promise<Database> {
    if (!navigator.locks) throw new Failure("UNSUPPORTED_ENVIRONMENT", "Web Locks are not available");
    const [module, releases] = await Promise.all([compile(args.wasm), (async () => {
      const open = await hold(`sedimentdb:${args.name}:open`, "shared", signal);
      try { const writer = await hold(`sedimentdb:${args.name}:writer`, "exclusive", signal); elected(); return [open, writer]; }
      catch (e) { open(); throw e; }
    })()]);
    const dir = new Dir(await databaseDir(args.name), args.durability === "strict"), x = await instantiate(module, dir);
    const db = new Database(args, dir, new Engine(x, 1), new Engine(x, 3), emit);
    db.releases = releases;
    try { await db.start(schemas); } catch (err) { await db.close(); throw err; }
    return db;
  }

  private async start(schemas: Record<string, unknown> | undefined): Promise<void> {
    const list = await this.dir.list();
    if (this.args.uploads) { this.e.storage(32, new Uint8Array([1])); this.seg.storage(32, new Uint8Array([1])); }
    const stored = list.includes(CATALOG) ? text(await this.dir.readFile(CATALOG)) : undefined;
    if (stored !== undefined) {
      try { this.e.schema(0, stored); } catch (e) { throw new Failure("CORRUPTION", `The stored catalog is invalid: ${(e as Error).message}`); }
    } else this.e.schema(3, JSON.stringify(schemas ?? {}));
    this.e.releaseBuffers();
    this.catalogText = text(this.e.schema(2));
    if (stored === undefined) {
      if (list.length) throw new Failure("CORRUPTION", "An existing database requires its catalog");
      await this.dir.writeFile(CATALOG, utf8(this.catalogText), { always: true });
    }
    let orphans: string[] = [], fresh = false;
    if (list.every(n => n === CATALOG || n === walName(1))) {
      const have = list.includes(walName(1)), header = have ? readWalHeader(await this.peek(walName(1), 44)) : "empty";
      if (have && header !== "empty" && typeof header !== "object") throw new Failure("CORRUPTION", "Invalid initial WAL");
      if (typeof header === "object" && header.id !== 1n) throw new Failure("CORRUPTION", "Invalid initial WAL identity");
      fresh = true;
      this.manifest = emptyManifest();
      this.wal = { id: 1n, salt: typeof header === "object" ? header.salt : randomU64(), first: 1n, end: 0 };
      if (typeof header !== "object") await this.dir.writeFile(walName(1), walHeader(1n, this.wal.salt), { always: true });
    } else orphans = await this.recover(list);
    await this.replay();
    this.catalogText = text(this.e.schema(2)); // schema records in segments and the WAL may have changed it
    if (fresh && this.visible === 0n && this.catalog().indexes.length) await this.writeNow(frame(this.e.schema(4)));
    await this.afterOpen(orphans);
    this.check(schemas);
    this.started = true;
  }
  /** `start` finished: the database is open (a failed open closes without a checkpoint). */
  private started = false;
  catalog(): { version: number; indexes: { name: string; source: unknown }[] } { return JSON.parse(this.catalogText); }
  /** The requested schema must equal the stored one (canonical JSON of {index: source}). */
  private check(schemas: Record<string, unknown> | undefined): void {
    if (!schemas) return;
    const have = Object.fromEntries(this.catalog().indexes.map(i => [i.name, i.source]));
    const want = Object.fromEntries(Object.entries(schemas).map(([k, v]) => [k, (v as { source: unknown }).source]));
    if (canonicalJson(have) !== canonicalJson(want)) throw new Failure("SCHEMA_MISMATCH", "The stored schema differs from the requested one");
  }
  private async peek(name: string, n: number): Promise<Uint8Array> {
    const h = this.dir.handle(await this.dir.open(name, false)), b = new Uint8Array(Math.min(n, h.getSize()));
    h.read(b, { at: 0 }); return b;
  }

  // ---- the serial queue ----
  private run<T>(job: () => T | Promise<T>): Promise<T> {
    const p = this.tail.then(() => { if (this.failure) throw this.failure; return job(); });
    this.tail = p.catch(() => {});
    return p;
  }
  /** Any failure after the engine changed state stops the database until it is reopened (RECOVERY_REQUIRED). */
  private stop(e: unknown): never {
    if (!this.failure) this.failure = new Failure("RECOVERY_REQUIRED", (e as Error)?.message ?? String(e), { cause: e });
    this.emit({ name: "failed", packet: { data: { message: this.failure.message } } });
    throw this.failure;
  }
  /** Map an engine error on a read or transaction path to a channel code, by status. */
  mapError(e: unknown, txn?: number): never {
    if (txn !== undefined && e instanceof WasmError && e.ended) this.txns.ended(txn);
    if (e instanceof Failure) throw e;
    if (e instanceof WasmError) {
      const code = ({ [STATUS.CAPACITY]: "CAPACITY", [STATUS.CONFLICT]: "CONFLICT", [STATUS.SCHEMA_CHANGED]: "SCHEMA_CHANGED", [STATUS.COMPLETE]: "TRANSACTION_COMPLETE", [STATUS.LIMIT]: "LIMIT_EXCEEDED", [STATUS.NEEDS_FREEZE]: "NEEDS_FREEZE", [STATUS.INDEX_NOT_FOUND]: "INDEX_NOT_FOUND" } as Record<number, string>)[e.status];
      throw new Failure(code ?? "REJECTED", e.message);
    }
    if (e instanceof RangeError || e instanceof TypeError) throw new Failure("REJECTED", e.message);
    this.stop(e);
  }

  // ---- WAL ----
  private async walHandle() { return this.dir.handle(await this.dir.open(walName(this.wal.id))); }
  /** Stamp and append one frame at the WAL end; `flush`: "mode" (strict only), "later" (never), "always". */
  private async append(f: Uint8Array, seq: bigint, flush: "mode" | "later" | "always"): Promise<{ offset: number; length: number }> {
    const h = await this.walHandle(), offset = this.wal.end;
    stampFrame(f, this.wal.id, this.wal.salt, seq);
    try {
      if (h.write(f, { at: offset }) !== f.length) throw new Error("Short WAL write");
      if (flush !== "later") this.dir.flush(h, flush === "always");
    } catch (e) { try { h.truncate(offset); } catch {} throw e; }
    this.wal.end += f.length;
    return { offset, length: f.length };
  }
  /** Frames of the active WAL from its first commit, complete commits only (a torn tail ends the scan). */
  private async frames(): Promise<{ frame: Uint8Array; seq: bigint }[]> {
    const h = await this.walHandle(), b = new Uint8Array(h.getSize());
    h.read(b, { at: 0 });
    const out: { frame: Uint8Array; seq: bigint }[] = [];
    let o = FRAME_HEADER, seq = this.wal.first, closed = 0, closedEnd = FRAME_HEADER;
    while (b.length - o >= FRAME_HEADER) {
      let head;
      try { head = frameHeader(b, o); } catch { break; }
      if (head.length > b.length - o) break;
      if (head.walId !== this.wal.id || head.salt !== this.wal.salt || head.commitSeq !== seq) throw new Failure("CORRUPTION", "Invalid WAL frame identity or sequence");
      const f = b.slice(o, o + head.length);
      if (!frameChecksumOk(f)) break;
      out.push({ frame: f, seq }); o += head.length; seq++;
      if (!(head.flags & CONTINUES)) { closed = out.length; closedEnd = o; }
    }
    this.wal.end = closedEnd;
    return out.slice(0, closed);
  }
  /** A new WAL file with the frames from `first` on, stamped with the new identity. */
  private async rotate(id: bigint, salt: bigint, first: bigint): Promise<void> {
    const kept = (await this.frames()).filter(f => f.seq >= first), name = walName(id);
    if (id <= this.wal.id) throw new Error("A WAL rotation must move to a newer WAL");
    const h = this.dir.handle(await this.dir.open(name));
    if (h.getSize() !== 0) throw new Error("The new WAL already exists");
    let end = FRAME_HEADER;
    // Every write is checked: publication deletes the old WAL next, so a short write here would lose committed frames.
    const header = walHeader(id, salt);
    if (h.write(header, { at: 0 }) !== header.length) throw new Error("Short WAL write");
    for (const { frame: f, seq } of kept) { stampFrame(f, id, salt, seq); if (h.write(f, { at: end }) !== f.length) throw new Error("Short WAL write"); end += f.length; }
    this.dir.flush(h, true);
    this.wal = { id, salt, first, end };
  }

  // ---- writes ----
  private payloadOf(f: Uint8Array): Uint8Array { frameHeader(f); return framePayload(f); }
  /** A live write: catalog check, admission, prepare, append, durable. */
  write(f: Uint8Array, catalogVersion: number | undefined): Promise<unknown> {
    return this.run(async () => {
      if (catalogVersion !== this.e.catalogVersion()) throw new Failure("SCHEMA_CHANGED", "The schema changed before the write");
      return this.writeNow(f);
    });
  }
  private async writeNow(f: Uint8Array, sourceBytes = 0): Promise<{ commitSeq: bigint; offset: number; length: number; frames: number; mutations: number }> {
    const head = frameHeader(f);
    if (head.flags & CONTINUES) throw rejected("A write frame cannot continue a commit");
    for (let i = 0; i < 8 && this.e.needsSegmentBeforeWrite(f.length, sourceBytes); i++) if (!(await this.freezeOrStop())) break;
    let r = this.e.prepare(framePayload(f), f.length);
    for (let i = 0; r.status === STATUS.NEEDS_FREEZE && i < 8; i++) {
      if (!(await this.freezeOrStop())) break;
      r = this.e.prepare(framePayload(f), f.length);
    }
    if (r.status) {
      const msg = text(r.bytes);
      const code = ({ 1: "REJECTED", 3: "CAPACITY", 11: "LIMIT_EXCEEDED", 12: "CAPACITY", 13: "INDEX_NOT_FOUND" } as Record<number, string>)[r.status];
      if (code) throw new Failure(code, `sedimentdb error ${r.status}: ${msg}`);
      this.stop(new Error(msg));
    }
    const resp = new R(r.bytes), mutations = resp.u32(), firstVersion = resp.u32();
    new DataView(f.buffer, f.byteOffset).setUint32(36, firstVersion, true);
    const seq = this.visible + 1n;
    let receipt;
    try { receipt = await this.append(f, seq, "mode"); } catch (e) { this.stop(e); }
    this.visible = seq;
    this.wrote(f.length);
    return { commitSeq: seq, ...receipt, frames: 1, mutations };
  }
  /** After a durable write: checkpoint timers, and the background segment check. */
  private wrote(bytes: number): void {
    this.walBytes += bytes;
    clearTimeout(this.idleTimer);
    this.idleTimer = setTimeout(() => this.checkpoint(), IDLE_CHECKPOINT_MS);
    this.ageTimer ??= setTimeout(() => this.checkpoint(), AGE_CHECKPOINT_MS);
    if (this.e.needsSegment()) void this.run(() => this.maintain()).catch(() => {});
  }
  /** Freeze while the engine asks for a segment, then compact until nothing is selected. */
  private async maintain(): Promise<void> {
    for (let i = 0; i < 8 && this.e.needsSegment(); i++) if (!(await this.freezeOrStop())) break;
    for (let i = 0; i < 8 && (await this.compact()); i++);
  }
  /** Idle / age / hidden checkpoint: freeze what the WAL holds. */
  checkpoint(): void {
    clearTimeout(this.idleTimer); clearTimeout(this.ageTimer); this.idleTimer = this.ageTimer = undefined;
    if (this.failure || this.closing) return;
    void this.run(() => this.publishWal(() => this.freezeOrStop())).catch(() => {});
  }
  /** Freeze what the WAL holds into a segment, then merge segments while the compaction policy selects some. */
  private async publishWal(freeze: () => Promise<bigint>): Promise<void> {
    if (this.walBytes > 0 && (await freeze())) for (let i = 0; i < 8 && (await this.compact()); i++);
  }
  private async freezeOrStop(durable = this.visible): Promise<bigint> {
    try { return await this.freeze(durable); } catch (e) { this.stop(e); }
  }

  /** Schema change (`schema` command): sedimentdb_schema(1) → a live write → new catalog. */
  changeSchema(change: unknown): Promise<unknown> {
    return this.run(async () => {
      const payload = this.e.schema(1, JSON.stringify(change));
      const receipt = await this.writeNow(frame(payload));
      this.catalogText = text(this.e.schema(2));
      const catalog = this.catalog();
      this.emit({ name: "catalog", packet: { data: catalog } });
      this.txns.schemaChanged();
      return { catalog, commitSeq: receipt.commitSeq };
    });
  }

  // ---- transactions ----
  stage(txn: number, f: Uint8Array): Promise<unknown> {
    return this.txns.statement(txn, () => this.run(async () => {
      const payload = this.payloadOf(f);
      let r = this.e.prepare(payload, f.length, 0n, 0, txn);
      for (let i = 0; (r.status & 0x7fff) === STATUS.NEEDS_FREEZE && i < 8; i++) { if (!(await this.freezeOrStop())) break; r = this.e.prepare(payload, f.length, 0n, 0, txn); }
      if (r.status) this.mapError(new WasmError(r.status, text(r.bytes)), txn);
      const resp = new R(r.bytes);
      if (r.bytes.length !== 8) throw new Error("The engine returned an invalid staged response");
      return { mutations: resp.u32(), stages: resp.u32() };
    }));
  }
  commit(txn: number): Promise<unknown> {
    return this.txns.statement(txn, () => this.run(async () => {
      for (let i = 0; i < 8 && this.e.needsSegmentBeforeWrite(this.e.commitFrameBytes(txn)); i++) if (!(await this.freezeOrStop())) break;
      let begin: bigint, frames: number;
      try { const r = new R(this.e.dispatch(TAG.COMMIT_TXN, new W().u32(txn).done())); begin = r.u64(); frames = r.u32(); r.finish(); }
      catch (e) {
        if (!(e instanceof WasmError && e.ended)) try { this.abortEngine(txn); } catch {}
        this.txns.ended(txn); this.mapError(e, txn);
      }
      this.txns.ended(txn);
      if (frames === 0) return { commitSeq: begin, mutations: 0 };
      try {
        const parts: Uint8Array[] = [];
        for (let i = 0; i < frames; i++) parts.push(this.e.takeCommitFrame());
        const first = this.visible + 1n, last = this.visible + BigInt(frames);
        for (const [i, f] of parts.entries()) await this.append(f, first + BigInt(i), frames === 1 ? "mode" : i < frames - 1 ? "later" : "always");
        let mutations = 0;
        for (let i = 0; i < frames; i++) {
          while (this.e.needsSegmentBeforeCommitPart()) if (!(await this.freeze(last))) break;
          mutations += this.e.applyCommit(first + BigInt(i));
        }
        this.visible = last;
        this.wrote(parts.reduce((a, f) => a + f.length, 0));
        return { commitSeq: last, mutations };
      } catch (e) { this.stop(e); }
    }), true);
  }
  beginEngine(mode: number): { kind: "full" } | { kind: "begun"; transaction: number; beginSequence: bigint } {
    try {
      const r = new R(this.e.dispatch(TAG.BEGIN, new Uint8Array([mode])));
      const transaction = r.u32(), beginSequence = r.u64(); r.finish();
      return { kind: "begun", transaction, beginSequence };
    } catch (e) {
      if (e instanceof WasmError && e.status === STATUS.FULL) return { kind: "full" };
      this.mapError(e);
    }
  }
  abortEngine(txn: number): void {
    try { this.e.dispatch(TAG.ABORT_TXN, new W().u32(txn).done()); this.txns.ended(txn); }
    catch (e) { if (e instanceof WasmError && e.status === STATUS.COMPLETE) { this.txns.ended(txn); return; } this.mapError(e, txn); }
  }
  queue<T>(job: () => T | Promise<T>): Promise<T> { return this.run(job); }

  // ---- uploads: documents too large to travel inline are streamed into a source file ----
  private uploads = new Map<bigint, { frame: Uint8Array; frameBytes: number; sourceBytes: number; timer?: ReturnType<typeof setTimeout> }>();
  private nextToken = 0n;
  sourceBegin(d: SourceBegin, f: Uint8Array): Promise<{ token: bigint }> {
    return this.run(async () => {
      if (!this.args.uploads) throw new Failure("CLOSED", "Uploads are off for this database");
      if (d.catalogVersion !== this.e.catalogVersion()) throw new Failure("SCHEMA_CHANGED", "The schema changed before the write");
      if (!(d.sourceBytes >= 1 && d.sourceBytes <= MAX_SOURCE_BYTES && d.stagedBytes >= 1 && d.stagedBytes <= d.sourceBytes && f.length <= d.frameBytes && d.frameBytes <= MAX_FRAME_BYTES))
        throw rejected("The source upload is invalid", "LIMIT_EXCEEDED");
      if (this.uploads.size >= MAX_UPLOADS) throw new Failure("CAPACITY", "Too many source uploads are active");
      frameHeader(f);
      const token = ++this.nextToken;
      try {
        const file = u64(this.e.storage(1, new W().u64(token).u32(d.stagedBytes).done()));
        await this.persistMarker(file);
        this.e.storage(2, new W().u64(token).u32(await this.dir.open(sourceName(file))).done());
      } catch (e) { await this.dropUpload(token); this.mapError(e); }
      this.uploads.set(token, { frame: f, frameBytes: d.frameBytes, sourceBytes: d.sourceBytes });
      this.touchUpload(token);
      return { token };
    });
  }
  private touchUpload(token: bigint): void {
    const u = this.uploads.get(token);
    if (!u) throw new Failure("REJECTED", "no active source upload");
    clearTimeout(u.timer);
    u.timer = setTimeout(() => void this.run(() => this.dropUpload(token)).catch(() => {}), UPLOAD_IDLE_MS);
  }
  private async dropUpload(token: bigint): Promise<void> {
    clearTimeout(this.uploads.get(token)?.timer); this.uploads.delete(token);
    try { this.e.storage(7, new W().u64(token).done()); } catch {}
    await this.cleanupSources();
  }
  private async upload<T>(token: bigint, job: () => T | Promise<T>): Promise<T> {
    return this.run(async () => {
      this.touchUpload(token);
      try { return await job(); } catch (e) { await this.dropUpload(token); this.mapError(e); }
    });
  }
  sourceControl(c: SourceControl): Promise<void> {
    if (c.operation === "abort") return this.run(() => this.dropUpload(c.token));
    return this.upload(c.token, () => {
      const t = new W().u64(c.token);
      if (c.operation === "group") this.e.storage(3, t.u32(c.ordinal!).string16(c.index!).bytes32(fromHex(c.key!)).done());
      else this.e.storage(c.operation === "end" ? 5 : 6, t.done());
    });
  }
  sourceChunk(token: bigint, chunk: Uint8Array): Promise<void> {
    if (chunk.length > SOURCE_CHUNK) return Promise.reject(rejected("A source chunk is too large"));
    return this.upload(token, () => { this.e.storage(4, new W().u64(token).bytes32(chunk).done()); });
  }
  /** Seal → metadata frame (storage op 14) → a live write → the engine learns it is durable (commit_write, op 8). */
  sourceCommit(token: bigint): Promise<unknown> {
    return this.upload(token, async () => {
      const u = this.uploads.get(token)!;
      const meta = this.e.storage(14, new W().u64(token).bytes32(framePayload(u.frame)).done());
      if (meta.length + FRAME_HEADER + FRAME_TRAILER > u.frameBytes) throw rejected("The source metadata exceeds its frame", "LIMIT_EXCEEDED");
      const receipt = await this.writeNow(frame(meta), u.sourceBytes);
      try { this.e.commitWrite(receipt.commitSeq); this.e.storage(8, new W().u64(token).u64(this.wal.id).done()); } catch (e) { this.stop(e); }
      clearTimeout(u.timer); this.uploads.delete(token);
      return receipt;
    });
  }

  // ---- reads ----
  read(data: ReadData): Promise<Packet> {
    const txn = data.transaction;
    const job = () => this.run(() => {
      const commitSeq = txn === undefined ? this.visible : this.txns.beginSequence(txn) ?? 0n;
      const results: unknown[] = [], buffers: Record<string, ArrayBuffer> = {};
      try {
        for (const [i, q] of data.requests.entries()) {
          const t = txn ?? 0;
          if (q.type === "get") {
            const keys = typeof q.keys === "string" ? [q.keys] : q.keys ?? [];
            const w = new W().u32(t).string16(q.index).u32(keys.length);
            for (const k of keys) w.bytes32(fromHex(k));
            projection(w, q.fields);
            const id = new R(this.e.dispatch(TAG.PLAN_MULTI_GET, w.done())).u32();
            const env = this.e.dispatch(TAG.MATERIALIZE_MULTI_GET, new W().u32(t).u32(id).done());
            results.push({ type: "get", commitSeq, documents: this.pull(env, t) }); buffers[i] = env.buffer as ArrayBuffer;
            continue;
          }
          const id = new R(this.e.dispatch(TAG.PLAN_QUERY, new W().u32(t).raw(readBody(q)).done())).u32();
          const x = new R(this.e.dispatch(TAG.EXECUTE, new W().u32(t).u32(id).done()));
          x.u32(); if (x.u8()) x.u64(); for (let n = x.u32(); n--;) x.bytes(20);
          let hasNextPage = false, cursor: { values: (string | null)[]; key: string } | undefined;
          if (x.u8()) {
            hasNextPage = true;
            const values = Array.from({ length: x.u16() }, () => (x.u8() ? x.string32() : null));
            cursor = { values, key: Array.from(x.bytes32(), b => b.toString(16).padStart(2, "0")).join("") };
          }
          const env = this.e.dispatch(TAG.MATERIALIZE, new W().u32(t).u32(id).done());
          results.push(q.type === "count" ? { type: "count", commitSeq } : q.aggregate ? { type: "query", commitSeq, hasNextPage: false } : { type: "query", commitSeq, hasNextPage, cursor, documents: this.pull(env, t) });
          buffers[i] = env.buffer as ArrayBuffer;
        }
      } catch (e) { this.mapError(e, txn); }
      return { data: { commitSeq, results }, buffers };
    });
    return txn === undefined ? job() : this.txns.statement(txn, job);
  }
  /** A streamed result (documents place 1): pull every document (storage op 30), then release it (op 31). */
  private pull(env: Uint8Array, txn: number): unknown[] | undefined {
    const dv = new DataView(env.buffer, env.byteOffset, env.byteLength);
    if (env.length < 12 || dv.getUint16(2, true) !== 1) return undefined;
    const token = dv.getUint32(8, true), docs: unknown[] = [];
    let cur: Uint8Array[] = [];
    try {
      for (;;) {
        const p = this.e.storage(30, new W().u32(txn).u32(token).done()), r = new R(p), done = r.u8(), docDone = r.u8(); r.u32();
        cur.push(p.subarray(6));
        if (docDone) { const all = new W(); for (const c of cur) all.raw(c); docs.push(JSON.parse(text(all.done()))); cur = []; }
        if (done) break;
      }
    } finally { this.e.storage(31, new W().u32(txn).u32(token).done()); }
    return docs;
  }

  // ---- segments: freeze → seal → build → install → publish → commit ----
  async freeze(durable = this.visible): Promise<bigint> {
    this.e.x.sedimentdb_request_release(1);
    const fr = this.e.dispatch(TAG.FREEZE, writeManifest(new W(), this.manifest).u64(durable).done());
    if (fr.length === 0) { this.walBytes = 0; return 0n; }
    const r = new R(fr), id = r.u64(), minCommitSeq = r.u64(), maxCommitSeq = r.u64(), payloadBytes = Number(r.u64());
    const agreementIndexes = Array.from({ length: r.u32() }, () => r.string16()); r.finish();
    const payload = new Uint8Array(payloadBytes);
    try {
      for (let at = 0; at < payloadBytes;) {
        const c = this.e.dispatch(TAG.SEAL_NEXT);
        if (c.length === 0) throw new Error(`sedimentdb stopped the segment at ${at} of ${payloadBytes} bytes`);
        payload.set(c, at); at += c.length;
      }
    } catch (e) { this.e.dispatch(TAG.SEAL_ABORT); throw e; }
    this.e.x.sedimentdb_response_release(1);
    this.walBytes = 0;
    this.emit({ name: "lifecycle", packet: { data: { name: "segment.started", detail: { id: String(id) }, at: Date.now(), level: "debug" } } });

    // Build the segment file.
    const s = this.seg, name = segmentName(id);
    s.dispatch(TAG.CONFIGURE_CATALOG, this.catalogWire());
    const cat = utf8(this.catalogText), fits = 9 + cat.length + agreementIndexes.reduce((a, n) => a + 2 + utf8(n).length, 0) <= 67_108_854;
    const aw = new W().bytes32(fits ? cat : new Uint8Array()).u32(fits ? agreementIndexes.length : 0);
    if (fits) for (const n of agreementIndexes) aw.string16(n);
    s.storage(35, aw.done()); s.releaseBuffers();
    let bytes: bigint, agreement: Uint8Array = new Uint8Array();
    const out = await this.dir.open(name), outH = this.dir.handle(out);
    try {
      if (outH.getSize() !== 0) throw new Error(`The segment ${name} already exists`);
      const ir = new R(s.storage(20, payload)), sources = Array.from({ length: ir.u32() }, () => ir.u64()); ir.finish();
      const seed = [(this.seedBase + id) % (1n << 64n) || 1n, this.seedBase];
      if (!sources.length) {
        const built = s.storage(25, new W().u64(seed[0]!).u64(seed[1]!).done());
        outH.write(built, { at: 0 }); this.dir.flush(outH, true);
        bytes = BigInt(built.length);
        agreement = s.storage(36);
      } else {
        const sw = new W().u32(out).u64(seed[0]!).u64(seed[1]!).u32(sources.length);
        for (const sid of sources) sw.u64(sid).u32(await this.dir.open(sourceName(sid), false));
        s.storage(21, sw.done());
        for (let i = 0; !s.storage(22, new W().u32(64).done())[0]; i++) if (i % 64 === 63) await new Promise(r => setTimeout(r, 0));
        bytes = u64(s.storage(23));
        this.dir.flush(outH, true);
      }
    } finally { try { s.storage(24); } catch {} s.releaseBuffers(); }

    // Publish.
    const desc: Segment = { id, bytes, minCommitSeq, maxCommitSeq };
    let committed = false;
    try {
      const ir = new R(this.e.dispatch(TAG.INSTALL, new W().u64(id).u64(bytes).u32(out).bytes32(agreement).done()));
      ir.u64(); const retained = ir.u8() === 1; ir.finish();
      if (retained) desc.sourceAgreement = agreement;
      const pw = writeSegment(writeManifest(new W(), this.manifest), desc).bytes32(desc.sourceAgreement ?? new Uint8Array()).u64(randomU64());
      const pub = readPublication(new R(this.e.dispatch(TAG.PLAN_SEGMENT, pw.done())));
      await this.publish(pub, () => { this.e.dispatch(TAG.COMMIT_SEGMENT, new W().u64(id).done()); committed = true; }, true);
    } catch (e) {
      if (!committed) { try { this.e.storage(37, new W().u64(id).done()); } catch {} }
      throw e;
    }
    this.emit({ name: "lifecycle", packet: { data: { name: "segment.published", detail: { id: String(id) }, at: Date.now(), level: "debug" } } });
    return id;
  }
  /** Rotate the WAL if the new manifest names another one, write masks + manifest, commit, delete what became obsolete. */
  private async publish(pub: ReturnType<typeof readPublication>, commit: () => void, rotates: boolean): Promise<void> {
    const man = pub.manifest, old = this.manifest;
    if (rotates) {
      await this.rotate(man.activeWalId, man.activeWalSalt, man.lastCommitSeq + 1n);
      this.e.storage(13, new W().u64(man.activeWalId).u64(man.lastCommitSeq).done());
    }
    for (const m of pub.masks) await this.dir.writeFile(m.name, m.bytes, { always: true });
    await this.dir.writeFile(manifestName(man.id), pub.json, { mustBeNew: true, always: true });
    commit();
    this.manifest = man;
    const live = new Set(man.segments.flatMap(s => (s.mask ? [maskName(s.id, s.mask.manifestId)] : [])));
    const obsolete = [...(rotates ? [walName(old.activeWalId)] : []), ...(old.id > 0n ? [manifestName(old.id)] : []),
      ...old.segments.flatMap(s => (s.mask ? [maskName(s.id, s.mask.manifestId)] : [])).filter(n => !live.has(n))];
    await this.removeOwned(obsolete);
    await this.cleanupSources();
  }
  /** WAL / manifest deletions are announced to the source store (op 15 before, op 12 after). */
  private async removeOwned(names: string[]): Promise<void> {
    const owner = (op: number, n: string) => {
      const m = /^wal-(\d{16})$/.exec(n) ?? /^manifest-(\d{16})\.json$/.exec(n);
      if (m) this.e.storage(op, new W().u8(n.startsWith("wal") ? 1 : 2).u64(BigInt(m[1]!)).done());
    };
    for (const n of names) owner(15, n);
    for (const n of names) await this.dir.remove(n);
    for (const n of names) owner(12, n);
  }
  /** Source files no layer needs any more (op 10) → delete → report (op 11). */
  private async cleanupSources(): Promise<void> {
    const r = new R(this.e.storage(10)), ids = Array.from({ length: r.u32() }, () => r.u64());
    for (const id of ids) {
      let removed = 1;
      try { await this.dir.remove(sourceName(id)); } catch { removed = 0; }
      this.e.storage(11, new W().u64(id).u8(removed).done());
    }
  }
  catalogWire(): Uint8Array { return catalogWire(this.catalogText); }

  /** One compaction, if the engine selects one. Returns whether it published. */
  private async compact(): Promise<boolean> {
    await this.dropObsoleteSegments();
    const segs = this.manifest.segments, sw = new W().u32(segs.length);
    for (const s of segs) writeSegment(sw, s);
    const sr = new R(this.e.dispatch(TAG.SELECT_COMPACTION, sw.done()));
    if (!sr.u8()) return false;
    sr.u8(); const start = sr.u32(), count = sr.u32(); sr.u64(); sr.u64();
    const outId = sr.u64(), minCommitSeq = sr.u64(), maxCommitSeq = sr.u64(), mask = sr.bytes32(); sr.finish();
    const inputs = segs.slice(start, start + count), s = this.seg, out = segmentName(outId), scratch = `${out}.tmp`;
    let outputBytes: bigint;
    try {
      s.dispatch(TAG.CONFIGURE_CATALOG, this.catalogWire());
      const oh = await this.dir.open(out), sh = await this.dir.open(scratch);
      if (this.dir.handle(oh).getSize() !== 0) throw new Error(`The segment ${out} already exists`);
      const st = new W().u32(oh).u32(sh).u64(outId).u64((this.seedBase + outId) % (1n << 64n) || 1n).u64(this.seedBase).bytes32(mask).u32(inputs.length);
      for (const x of inputs) writeSegment(st.u32(await this.dir.open(segmentName(x.id), false)), x);
      s.dispatch(TAG.START_COMPACTION, st.done());
      while (s.dispatch(TAG.STEP_COMPACTION, new W().u32(64).done())[1] !== 1);
      const f = new R(s.dispatch(TAG.FINISH_COMPACTION)); f.u64(); f.u64(); outputBytes = f.u64();
      this.dir.flush(this.dir.handle(oh), true);
    } catch (e) {
      this.emit({ name: "lifecycle", packet: { data: { name: "compaction.failed", detail: { message: String((e as Error).message) }, at: Date.now(), level: "warning" } } });
      try { s.dispatch(TAG.ABORT_COMPACTION); } catch {}
      await this.dir.remove(scratch); await this.dir.remove(out);
      return false;
    } finally { try { s.dispatch(TAG.ABORT_COMPACTION); } catch {} await this.dir.remove(scratch); s.releaseBuffers(); }
    try {
      const iw = new W().u32(inputs.length); for (const x of inputs) iw.u64(x.id);
      this.e.dispatch(TAG.INSTALL_COMPACTED, iw.u64(outId).u64(outputBytes).u32(await this.dir.open(out)).done());
    } catch (e) { try { this.e.dispatch(TAG.ABORT_COMPACTION); } catch {} await this.dir.remove(out); this.stop(e); }
    try {
      const pw = writeManifest(new W(), this.manifest).u32(inputs.length);
      for (const x of inputs) pw.u64(x.id);
      writeSegment(pw, { id: outId, bytes: outputBytes, minCommitSeq, maxCommitSeq });
      const pub = readPublication(new R(this.e.dispatch(TAG.PLAN_COMPACTION, pw.done())));
      await this.publish(pub, () => this.e.dispatch(TAG.COMMIT_COMPACTION), false);
    } catch (e) { this.stop(e); }
    for (const x of inputs) this.obsoleteSegments.add(x.id);
    await this.dropObsoleteSegments();
    return true;
  }
  /** Compaction inputs are deleted once no reader references them. */
  private async dropObsoleteSegments(): Promise<void> {
    if (!this.obsoleteSegments.size) return;
    const r = new R(this.e.dispatch(TAG.REFERENCED)), held = new Set(Array.from({ length: r.u32() }, () => r.u64()));
    for (const id of [...this.obsoleteSegments]) if (!held.has(id)) { await this.dir.remove(segmentName(id)); this.obsoleteSegments.delete(id); }
  }

  // ---- recovery ----
  private async recover(list: string[]): Promise<string[]> {
    const pw = new W().u32(list.length); for (const n of list) pw.string16(n);
    let plan: Uint8Array;
    try { plan = this.e.dispatch(TAG.PLAN_RECOVERY, pw.done()); } catch (e) { throw new Failure("CORRUPTION", (e as Error).message); }
    const r = new R(plan); r.u8();
    const kinds = ["", "manifest", "wal", "segment", "temporary", "source", "source-id", "mask"];
    const resources = Array.from({ length: r.u32() }, () => ({ kind: kinds[r.u8()] ?? "temporary", name: r.string16() })); r.finish();
    const w = new W().u32(resources.length);
    for (const x of resources) {
      const code = ({ manifest: 1, wal: 2, segment: 3, source: 5, "source-id": 6, mask: 7 } as Record<string, number>)[x.kind] ?? 4;
      const exists = list.includes(x.name);
      w.u8(code).string16(x.name).u8(exists ? 1 : 0);
      if (!exists) continue;
      if (x.kind === "manifest" || x.kind === "mask") w.bytes32(await this.dir.readFile(x.name));
      else if (x.kind === "wal") { const id = readWalHeader(await this.peek(x.name, 44)); id === "empty" ? w.u8(0) : id === "invalid" ? w.u8(2) : w.u8(1).u64(id.id).u64(id.salt).u64(0n); }
      else if (x.kind === "segment" || x.kind === "source") w.u32(await this.dir.open(x.name, false));
    }
    let rec: R;
    try { rec = new R(this.e.dispatch(TAG.RECOVER, w.done())); } catch (e) { throw new Failure("CORRUPTION", (e as Error).message); }
    const man = readManifest(rec), orphans = Array.from({ length: rec.u32() }, () => rec.string16());
    const wal = { id: rec.u64(), salt: rec.u64(), first: rec.u64(), end: 0 }; rec.finish();
    this.manifest = man; this.wal = wal; this.visible = man.lastCommitSeq;
    return orphans;
  }
  /** WAL replay with held frames: a frame that needs a segment first is applied after a checkpoint of what came before. */
  private async replay(): Promise<void> {
    const frames = await this.frames();
    (await this.walHandle()).truncate(this.wal.end);
    const prepare = (f: Uint8Array, seq: bigint) => this.e.prepare(framePayload(f), f.length, seq, new DataView(f.buffer, f.byteOffset).getUint32(36, true));
    for (const { frame: f, seq } of frames) {
      if (seq <= this.visible) continue;
      if (this.e.needsSegmentBeforeFrame(framePayload(f), f.length)) await this.freeze(seq - 1n);
      let r = prepare(f, seq);
      if (r.status === STATUS.NEEDS_FREEZE) { await this.freeze(seq - 1n); r = prepare(f, seq); }
      if (r.status) throw new Failure("CORRUPTION", `The WAL frame ${seq} could not be replayed: ${text(r.bytes)}`);
      this.visible = seq;
      this.walBytes += f.length;
    }
  }
  private async afterOpen(orphans: string[]): Promise<void> {
    for (const n of orphans) await this.dir.remove(n);
    for (const n of orphans) {
      const m = /^wal-(\d{16})$/.exec(n) ?? /^manifest-(\d{16})\.json$/.exec(n);
      if (m) this.e.storage(12, new W().u8(n.startsWith("wal") ? 1 : 2).u64(BigInt(m[1]!)).done());
    }
    const marker = this.e.storage(18);
    if (marker.length === 8 && u64(marker)) await this.persistMarker(u64(marker));
    this.e.storage(13, new W().u64(this.wal.id).u64(this.manifest.lastCommitSeq).done());
    this.e.storage(9);
    await this.cleanupSources();
    if (this.walBytes > 0) this.wrote(0);
  }
  private async persistMarker(id: bigint): Promise<void> {
    await this.dir.writeFile(markerName(id), new Uint8Array(), { always: true });
    const prev = this.e.storage(19, new W().u64(id).done());
    if (prev.length === 8 && u64(prev)) await this.dir.remove(markerName(u64(prev)));
  }

  // ---- diagnostics ----
  flush(): Promise<{ segmentId: string }> {
    return this.run(async () => {
      const id = await this.freezeOrStop();
      if (id) for (let i = 0; i < 8 && (await this.compact()); i++);
      return { segmentId: String(id) };
    });
  }
  stats(): Promise<unknown> {
    return this.run(() => ({
      engine: decodeDump(this.e.dispatch(TAG.DUMP)),
      wal: { bytes: this.wal.end, nextCommitSeq: this.visible + 1n },
      storage: { manifestId: this.manifest.id, segmentCount: this.manifest.segments.length, segmentBytes: this.manifest.segments.reduce((a, s) => a + s.bytes, 0n), activeWalId: this.wal.id, lastCommitSeq: this.manifest.lastCommitSeq },
    }));
  }
  private closing = false;
  async close(): Promise<void> {
    if (this.closing) return;
    this.closing = true;
    clearTimeout(this.idleTimer); clearTimeout(this.ageTimer);
    for (const u of this.uploads.values()) clearTimeout(u.timer);
    this.txns.close();
    // A clean close publishes what the WAL still holds, as the idle checkpoint would have: the next open then loads
    // segments, whose documents are already indexed, instead of indexing every WAL frame again. A failure here is not
    // reported (the WAL still holds every write; the next open replays it).
    if (this.started) await this.run(() => this.publishWal(() => this.freeze())).catch(() => {});
    await this.tail.catch(() => {});
    this.dir.closeAll();
    for (const r of this.releases) r();
  }
}

/** Open transactions: idle timers, and waiting for a slot when the engine is full. */
class Transactions {
  private db: Database;
  private open = new Map<number, { beginSequence: bigint; idleMs: number; timer?: ReturnType<typeof setTimeout>; statements: number; held: boolean }>();
  private waiters: (() => void)[] = [];
  private closed = false;
  constructor(db: Database) { this.db = db; }
  async begin(data: { mode: string; idleTimeoutMs: number }, signal?: AbortSignal): Promise<{ transaction: number; commitSeq: bigint }> {
    const idle = data.idleTimeoutMs;
    if (!Number.isInteger(idle) || idle < 1000 || idle > 600_000) throw new Failure("REJECTED", "idleTimeoutMs must be an integer from 1000 through 600000");
    const mode = ({ readonly: 0, readwrite: 1, write: 2 } as Record<string, number>)[data.mode];
    if (mode === undefined) throw new Failure("REJECTED", "unknown transaction mode");
    for (;;) {
      if (this.closed) throw closedError();
      signal?.throwIfAborted();
      const r = await this.db.queue(() => this.db.beginEngine(mode));
      if (r.kind === "begun") {
        this.open.set(r.transaction, { beginSequence: r.beginSequence, idleMs: idle, statements: 0, held: false });
        this.idle(r.transaction);
        return { transaction: r.transaction, commitSeq: r.beginSequence };
      }
      await new Promise<void>((res, rej) => {
        // A cancelled waiter leaves the queue, so it cannot swallow the wake-up meant for the next one.
        const wake = () => { signal?.removeEventListener("abort", gone); res(); };
        const gone = () => { const i = this.waiters.indexOf(wake); if (i >= 0) this.waiters.splice(i, 1); rej(signal!.reason); };
        signal?.addEventListener("abort", gone, { once: true });
        this.waiters.push(wake);
      });
    }
  }
  beginSequence(txn: number): bigint | undefined { return this.open.get(txn)?.beginSequence; }
  /** Runs one statement of `txn` with its idle timer stopped. */
  async statement<T>(txn: number, job: () => Promise<T>, ends = false): Promise<T> {
    const t = this.open.get(txn);
    if (!t) { if (ends) return job(); throw new Failure("TRANSACTION_COMPLETE", "The transaction ended"); }
    t.statements++; t.held = false; clearTimeout(t.timer);
    try { return await job(); } finally { t.statements--; this.idle(txn); }
  }
  hold(txn: number): void { const t = this.open.get(txn); if (t) { t.held = true; clearTimeout(t.timer); } }
  abort(txn: number): Promise<void> { return this.db.queue(() => this.db.abortEngine(txn)); }
  ended(txn: number): void {
    const t = this.open.get(txn);
    if (!t) return;
    clearTimeout(t.timer); this.open.delete(txn);
    this.waiters.shift()?.();
  }
  schemaChanged(): void { for (const w of this.waiters.splice(0)) w(); }
  private idle(txn: number): void {
    const t = this.open.get(txn);
    if (!t || this.closed || t.statements > 0 || t.held) return;
    clearTimeout(t.timer);
    t.timer = setTimeout(() => { if (this.open.get(txn) === t && t.statements === 0 && !t.held) void this.abort(txn).catch(() => {}); }, t.idleMs);
  }
  close(): void {
    this.closed = true;
    for (const w of this.waiters.splice(0)) w();
    for (const txn of [...this.open.keys()]) { clearTimeout(this.open.get(txn)!.timer); void this.abort(txn).catch(() => {}); }
  }
}

// ---- request bodies ----
function projection(w: W, fields?: string[]): void {
  if (fields === undefined) { w.u16(0xffff); return; }
  w.u16(fields.length); for (const f of fields) w.string16(f);
}
function readBody(q: ReadRequest): Uint8Array {
  const w = new W().string16(q.index);
  if (q.type === "count") return w.u8(1).text32(q.filter ?? "").done();
  if (q.aggregate) return aggregate(w.u8(2).text32(q.filter ?? ""), q.aggregate).done();
  w.u8(0).u32(q.first ?? DEFAULT_FIRST).u8(q.includeTotal ? 1 : 0);
  if (q.after) { w.u8(1).bytes32(fromHex(q.after.key)).u16(q.after.values.length); for (const v of q.after.values) v === null ? w.u8(0) : w.u8(1).string32(v); }
  else w.u8(0);
  projection(w, q.fields);
  return w.text32(q.sort ?? "").text32(q.filter ?? "").done();
}
const FORM: Record<string, number> = { value: 0, expand: 1, bucket: 2 }, BUCKET: Record<string, number> = { hour: 0, day: 1, week: 2, month: 3 };
const MEASURE: Record<string, number> = { countAll: 0, count: 1, sum: 2, avg: 3, min: 4, max: 5 };
function aggregate(w: W, a: Aggregate): W {
  w.u16(a.groups.length);
  for (const g of a.groups) { w.string16(g.name).u8(FORM[g.form]!).string16(g.field); if (g.form === "bucket") w.u8(BUCKET[g.bucket!]!); }
  w.u16(a.measures.length);
  for (const m of a.measures) { w.string16(m.name).u8(MEASURE[m.kind]!); m.field === undefined ? w.u16(0) : w.string16(m.field); w.u8(m.elements ? 1 : 0); }
  if (a.having) having(w.u8(1), a.having); else w.u8(0);
  w.u16(a.order.length); for (const o of a.order) w.string16(o.column).u8(o.descending ? 1 : 0);
  return w.u32(a.limit);
}
function havingValue(w: W, v: unknown): void {
  if (v === null) w.u8(1); else if (typeof v === "boolean") w.u8(v ? 3 : 2); else if (typeof v === "number") w.u8(4).f64(v); else w.u8(5).text32(String(v));
}
function having(w: W, h: HavingNode): void {
  switch (h.type) {
    case "and": case "or": w.u8(h.type === "and" ? 0 : 1).u16(h.clauses!.length); for (const c of h.clauses!) having(w, c); return;
    case "not": w.u8(2); having(w, h.clause!); return;
    case "eq": w.u8(3).string16(h.column!); havingValue(w, h.value); return;
    case "in": w.u8(4).string16(h.column!).u16(h.values!.length); for (const v of h.values!) havingValue(w, v); return;
    case "range": w.u8(5).string16(h.column!); for (const b of [h.lower, h.upper]) { if (!b) w.u8(0); else { w.u8(1).u8(b.inclusive ? 1 : 0); havingValue(w, b.value); } } return;
    case "exists": w.u8(6).string16(h.column!); return;
  }
  throw new Failure("REJECTED", "invalid aggregate filter");
}
/** The CONFIGURE_CATALOG request body, from catalog JSON. */
export function catalogWire(catalogText: string): Uint8Array {
  const cat = JSON.parse(catalogText), kind: Record<string, number> = { uuid: 1, u64: 2, string: 3 };
  const ty: Record<string, number> = { text: 1, keyword: 2, boolean: 3, i64: 4, u64: 5, f64: 6, datetime: 7 };
  const w = new W().u32(cat.version).string32(cat.fingerprint).u32(cat.indexes.length);
  for (const i of cat.indexes) {
    w.u32(i.id).string16(i.name).u8(kind[i.key.type]!).u32(i.fields.length);
    for (const f of i.fields) w.u32(f.id).string16(f.name).u8(ty[f.type]!).u8(f.cardinality === "one" ? 1 : 2).u8(f.range ? 1 : 0).u8(f.sort ? 1 : 0).u8(f.type === "text" && f.analyzer === "standard" ? 1 : 0);
  }
  return w.done();
}
function decodeDump(b: Uint8Array): unknown {
  const r = new R(b), types = ["", "text", "keyword", "boolean", "i64", "u64", "f64", "datetime"], indexes = [];
  for (let n = r.u32(); n--;) {
    const id = r.u32(), name = r.string16(), fields = [];
    for (let f = r.u16(); f--;) { const fid = r.u32(), fname = r.string16(), type = types[r.u8()]; r.u8(); const range = r.u8() === 1, sort = r.u8() === 1; r.u8(); fields.push({ id: fid, name: fname, type, range, sort }); }
    indexes.push({ id, name, fields, liveDocuments: r.u64(), activeTerms: r.u64(), distinctTerms: r.u64(), postingMemberships: r.u64(), storedTerms: r.u64(), storedPostingMemberships: r.u64() });
  }
  const out = { indexes, segmentCount: r.u32(), allocatedVersionIds: r.u64() }; r.finish();
  return out;
}
