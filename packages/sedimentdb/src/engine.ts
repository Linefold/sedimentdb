// The wasm side of the worker: the OPFS-backed VFS the module imports, and a thin wrapper over its exports. One module
// instance serves two runtimes: role 1 (engine) and role 3 (segment builder).
import { Failure } from "./channel.ts";
import { W, R, text, utf8 } from "./wire.ts";

/** The subset of `FileSystemSyncAccessHandle` the worker uses. */
export interface SyncHandle {
  read(buffer: Uint8Array, options?: { at?: number }): number;
  write(buffer: Uint8Array, options?: { at?: number }): number;
  getSize(): number;
  truncate(size: number): void;
  flush(): void;
  close(): void;
}
interface FileHandleLike { createSyncAccessHandle(): Promise<SyncHandle>; move?(name: string): Promise<void> }
export interface DirectoryLike {
  getFileHandle(name: string, options?: { create?: boolean }): Promise<FileHandleLike>;
  removeEntry(name: string, options?: { recursive?: boolean }): Promise<void>;
  keys(): AsyncIterable<string>;
}

/** One database directory: open sync handles by name (OPFS allows one per file), durability-aware flush. */
export class Dir {
  readonly dir: DirectoryLike;
  readonly strict: boolean;
  private byName = new Map<string, { id: number; h: SyncHandle }>();
  private byId = new Map<number, { name: string; h: SyncHandle }>();
  private next = 1;
  lastError: unknown;
  constructor(dir: DirectoryLike, strict: boolean) { this.dir = dir; this.strict = strict; }

  async list(): Promise<string[]> { const out: string[] = []; for await (const k of this.dir.keys()) out.push(k); return out.sort(); }
  /** Open (or reuse) a sync handle; returns the VFS handle number. `create:false` throws NotFoundError. */
  async open(name: string, create = true): Promise<number> {
    const have = this.byName.get(name);
    if (have) return have.id;
    const fh = await this.dir.getFileHandle(name, { create });
    const h = await withRetry(() => fh.createSyncAccessHandle());
    const id = this.next++;
    this.byName.set(name, { id, h }); this.byId.set(id, { name, h });
    return id;
  }
  handle(id: number): SyncHandle { const f = this.byId.get(id); if (!f) throw new Error(`Unknown VFS handle ${id}`); return f.h; }
  close(name: string): void { const f = this.byName.get(name); if (!f) return; f.h.close(); this.byName.delete(name); this.byId.delete(f.id); }
  closeAll(): void { for (const n of [...this.byName.keys()]) this.close(n); }
  async remove(name: string): Promise<void> {
    this.close(name);
    try { await withRetry(() => this.dir.removeEntry(name)); } catch (e) { if ((e as Error)?.name !== "NotFoundError") throw e; }
  }
  async rename(from: string, to: string): Promise<void> {
    this.close(from);
    const fh = await this.dir.getFileHandle(from, { create: false });
    if (!fh.move) throw new Failure("UNSUPPORTED_ENVIRONMENT", "OPFS cannot rename files here");
    await withRetry(() => fh.move!(to));
  }
  async readFile(name: string): Promise<Uint8Array> {
    const id = await this.open(name, false), h = this.handle(id), b = new Uint8Array(h.getSize());
    h.read(b, { at: 0 }); this.close(name);
    return b;
  }
  /** Write a whole small file (catalog, manifest, mask); `mustBeNew` refuses a non-empty existing file. */
  async writeFile(name: string, bytes: Uint8Array, { mustBeNew = false, always = false } = {}): Promise<void> {
    const h = this.handle(await this.open(name));
    if (mustBeNew && h.getSize() !== 0) { this.close(name); throw new Failure("CORRUPTION", `The file ${name} already exists`); }
    h.truncate(0); h.write(bytes, { at: 0 }); this.flush(h, always); this.close(name);
  }
  flush(h: SyncHandle, always = false): void { if (this.strict || always) h.flush(); }

  /** The `sedimentdb_vfs` imports: failures become -1 / -1n and are kept in `lastError`. */
  imports(memory: () => WebAssembly.Memory) {
    const guard = <T>(fail: T, fn: () => T): T => { try { return fn(); } catch (e) { this.lastError = e; return fail; } };
    const at = (o: bigint) => { if (o < 0n || o > BigInt(Number.MAX_SAFE_INTEGER)) throw new RangeError("Invalid VFS offset"); return Number(o); };
    const view = (p: number, n: number) => new Uint8Array(memory().buffer, p, n);
    return {
      size: (h: number) => guard(-1n, () => BigInt(this.handle(h).getSize())),
      read: (h: number, o: bigint, p: number, n: number) => guard(-1, () => this.handle(h).read(view(p, n), { at: at(o) })),
      write: (h: number, o: bigint, p: number, n: number) => guard(-1, () => this.handle(h).write(view(p, n), { at: at(o) })),
      flush: (h: number) => guard(-1, () => (this.flush(this.handle(h)), 0)),
      truncate: (h: number, n: bigint) => guard(-1, () => (this.handle(h).truncate(at(n)), 0)),
    };
  }
}
/** OPFS answers NoModificationAllowed / InvalidState while another handle is closing: retry 20 × 100 ms. */
async function withRetry<T>(fn: () => Promise<T>): Promise<T> {
  for (let i = 0; ; i++) {
    try { return await fn(); } catch (e) {
      const n = (e as Error)?.name;
      if (i >= 20 || (n !== "NoModificationAllowedError" && n !== "InvalidStateError")) throw e;
      await new Promise(r => setTimeout(r, 100));
    }
  }
}

/** A non-zero engine status: `status` without the 0x8000 "transaction ended" bit. */
export class WasmError extends Error {
  status: number;
  ended: boolean;
  text: string;
  constructor(status: number, msg: string) {
    super(`sedimentdb error ${status & 0x7fff}: ${msg}`);
    this.name = "EngineError"; this.status = status & 0x7fff; this.ended = (status & 0x8000) !== 0; this.text = msg;
  }
}
export const STATUS = { CAPACITY: 6, CONFLICT: 7, SCHEMA_CHANGED: 8, COMPLETE: 9, FULL: 10, LIMIT: 11, NEEDS_FREEZE: 12, INDEX_NOT_FOUND: 13 } as const;

type Exports = Record<string, any> & { memory: WebAssembly.Memory };

export async function instantiate(module: WebAssembly.Module, dir: Dir): Promise<Exports> {
  let x: Exports | undefined;
  const instance = await WebAssembly.instantiate(module, {
    sedimentdb_vfs: dir.imports(() => x!.memory),
    sedimentdb_scheduler: { now_ms: () => performance.now() },
  });
  x = instance.exports as Exports;
  if (typeof SharedArrayBuffer !== "undefined" && x.memory.buffer instanceof SharedArrayBuffer) throw new Error("The engine requires private Wasm memory");
  x.sedimentdb_install_panic_hook();
  return x;
}

/** One runtime (role 1 engine, 3 segment) of an instance. */
export class Engine {
  readonly x: Exports;
  readonly role: number;
  private nextId = 1;
  constructor(x: Exports, role: number) { this.x = x; this.role = role; }

  private mem(): Uint8Array { return new Uint8Array(this.x.memory.buffer); }
  private put(bytes: Uint8Array): void {
    const p = this.x.sedimentdb_request_reserve(this.role, bytes.length);
    if (!p) throw new Failure("CAPACITY", "The engine could not allocate its input buffer");
    this.mem().set(bytes, p);
  }
  private response(): Uint8Array {
    return new Uint8Array(this.x.memory.buffer, this.x.sedimentdb_response_ptr(this.role), this.x.sedimentdb_response_len(this.role)).slice();
  }
  private trap<T>(fn: () => T): T {
    try { return fn(); } catch (e) {
      if (!(e instanceof WebAssembly.RuntimeError)) throw e;
      const n = this.x.sedimentdb_panic_message_len();
      const t = n ? text(new Uint8Array(this.x.memory.buffer, this.x.sedimentdb_panic_message_ptr(), n)) : `no panic text, so probably an allocation failure (${this.x.sedimentdb_allocator_live_bytes()} live bytes of ${this.x.memory.buffer.byteLength})`;
      throw new WebAssembly.RuntimeError(`${e.message}: ${t}`);
    }
  }
  releaseBuffers(): void { this.x.sedimentdb_request_release(this.role); this.x.sedimentdb_response_release(this.role); }

  /** sedimentdb_schema(op, input?) → output bytes; failure → LIMIT_EXCEEDED, INDEX_NOT_FOUND or REJECTED by status. */
  schema(op: number, input?: string | Uint8Array): Uint8Array {
    return this.trap(() => {
      const bytes = input === undefined ? new Uint8Array() : typeof input === "string" ? utf8(input) : input;
      if (bytes.length) this.put(bytes);
      const status = this.x.sedimentdb_schema(this.role, op, bytes.length), out = this.response();
      if (status === STATUS.LIMIT) throw new Failure("LIMIT_EXCEEDED", text(out));
      if (status === STATUS.INDEX_NOT_FOUND) throw new Failure("INDEX_NOT_FOUND", text(out));
      if (status !== 0) throw new Failure("REJECTED", text(out));
      return out;
    });
  }
  /** dispatch(tag, payload) → response bytes; a non-zero status throws WasmError. */
  dispatch(tag: number, payload: Uint8Array = new Uint8Array()): Uint8Array {
    return this.trap(() => {
      const id = this.nextId; this.nextId = this.nextId >= 0xffffffff ? 1 : this.nextId + 1;
      const head = new W().u32(id).u32(payload.length).u16(tag).done(), all = new Uint8Array(10 + payload.length);
      all.set(head); all.set(payload, 10);
      this.put(all);
      const abi = this.x.sedimentdb_dispatch_payload(this.role, all.length);
      if (abi !== 0) throw new Error(`sedimentdb dispatch failed with status ${abi}`);
      if (this.x.sedimentdb_response_request_id(this.role) >>> 0 !== id) throw new Error("Mismatched request ID");
      const status = this.x.sedimentdb_response_status(this.role), out = this.response();
      if (status !== 0) throw new WasmError(status, text(out));
      return out;
    });
  }
  /** sedimentdb_prepare_write: live/replay (txn 0) or staged (txn ≠ 0). Returns status and response bytes. */
  prepare(payload: Uint8Array, frameLength: number, commitSeq = 0n, firstVersionId = 0, txn = 0): { status: number; bytes: Uint8Array } {
    return this.trap(() => {
      this.put(payload);
      const status = this.x.sedimentdb_prepare_write(this.role, payload.length, frameLength, commitSeq, firstVersionId, txn);
      return { status, bytes: this.response() };
    });
  }
  takeCommitFrame(): Uint8Array {
    return this.trap(() => {
      const s = this.x.sedimentdb_take_commit_frame(this.role), out = this.response();
      this.x.sedimentdb_response_release(this.role);
      if (s !== 0) throw new WasmError(s, text(out));
      return out;
    });
  }
  applyCommit(seq: bigint): number {
    return this.trap(() => {
      const s = this.x.sedimentdb_apply_commit(this.role, seq), out = this.response();
      if (s !== 0) throw new Error(text(out));
      if (out.length !== 4) throw new Error("The engine returned an invalid commit response");
      return new R(out).u32();
    });
  }
  commitWrite(seq: bigint): void { if (!this.x.sedimentdb_commit_write(this.role, seq)) throw new Error("The engine could not retain the source commit"); }
  commitFrameBytes(txn: number): number { return this.x.sedimentdb_commit_frame_bytes(this.role, txn) >>> 0; }
  catalogVersion(): number { return this.x.sedimentdb_catalog_version(this.role) >>> 0; }
  setOpenTransactionLimit(n: number): void { if (!this.x.sedimentdb_set_open_transaction_limit(this.role, n)) throw new RangeError(`The open transaction limit ${n} is invalid`); }
  needsSegment(): boolean { return this.x.sedimentdb_needs_segment(this.role) !== 0; }
  needsSegmentBeforeWrite(frameBytes: number, sourceBytes = 0): boolean { return this.x.sedimentdb_needs_segment_before_write(this.role, frameBytes, sourceBytes) !== 0; }
  needsSegmentBeforeFrame(payload: Uint8Array, frameLength: number): boolean { this.put(payload); return this.x.sedimentdb_needs_segment_before_frame(this.role, payload.length, frameLength) !== 0; }
  needsSegmentBeforeCommitPart(): boolean { return this.x.sedimentdb_needs_segment_before_commit_part(this.role) !== 0; }
  /** The large-document storage command (tag 90) with a sub-op and body. */
  storage(sub: number, body: Uint8Array = new Uint8Array()): Uint8Array { const p = new Uint8Array(1 + body.length); p[0] = sub; p.set(body, 1); return this.dispatch(90, p); }
}
