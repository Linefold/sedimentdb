// The main thread's link to an engine worker: the owner tab runs the worker; other tabs are followers whose requests
// are tunnelled to the owner over a BroadcastChannel.
//
// ponytail: election is "when a connection lock is held, ask for its leader for 150 ms; else start a worker that waits
// for the writer lock"; a follower
// watches the owner's connection lock and re-elects when it is released. No route/protocol upgrade handover.
import { Channel, Failure, type Packet, type PortLike } from "./channel.ts";
import type { WorkerArgs } from "./worker.ts";

export interface WorkerLike { postMessage(m: unknown, transfer?: Transferable[]): void; terminate(): void }
export interface Assets {
  /** URL of the worker module (default: `./worker-entry.js` next to this file). */
  workerUrl?: string | URL;
  /** URL of `sedimentdb.wasm` (default: the one at the package root). */
  wasmUrl?: string | URL;
  /** Make the engine worker yourself (tests, custom hosts). It receives one `connect` message. */
  createWorker?: () => WorkerLike;
}
let assets: Assets = {};
/** App-wide defaults for where the worker and the wasm come from (`open()` options win), for databases opened after this. */
export function configure(options: Assets): void { assets = { ...options }; }

// The literal `new Worker(new URL(...), { type: "module" })` and `new URL("../sedimentdb.wasm", import.meta.url)` are the
// patterns Vite, webpack and Parcel follow to bundle the worker and the wasm.
function createWorker(url = assets.workerUrl): WorkerLike {
  if (assets.createWorker) return assets.createWorker();
  if (url) return new Worker(url, { type: "module" });
  return new Worker(new URL("./worker-entry.js", import.meta.url), { type: "module" });
}

/** Start an engine worker and connect a channel to it. `stop` resolves once the worker's life lock is free. */
export function startWorker(args: Omit<WorkerArgs, "life" | "wasm">, urls: Omit<Assets, "createWorker"> = {}): { ch: Channel; stop(): Promise<void> } {
  const wasm = String(urls.wasmUrl ?? assets.wasmUrl ?? new URL("../sedimentdb.wasm", import.meta.url));
  const full: WorkerArgs = { ...args, wasm, life: `sedimentdb:${args.name}:worker:${crypto.randomUUID()}` };
  const w = createWorker(urls.workerUrl ?? assets.workerUrl);
  const mc = new MessageChannel();
  w.postMessage({ type: "connect", port: mc.port2, args: full }, [mc.port2]);
  const ch = new Channel(mc.port1 as PortLike);
  return {
    ch,
    async stop() {
      await ch.request("close").catch(() => {});
      ch.close();
      w.terminate();
      await navigator.locks.request(full.life, () => {}); // the worker is gone once its life lock is free
    },
  };
}

const WRITES = new Set(["write", "commitTransaction", "schema", "sourceCommit"]);
type Msg =
  | { kind: "hello"; sender: string } | { kind: "leader"; sender: string } | { kind: "close-database"; sender: string }
  | { kind: "packet"; sender: string; to: string; rid: number; command: string; packet: Packet }
  | { kind: "reply"; to: string; rid: number; packet?: Packet; error?: { code: string; name: string; message: string } }
  | { kind: "event"; sender: string; name: string; packet: Packet };

export class Connection {
  readonly name: string;
  readonly id = crypto.randomUUID();
  catalog: any;
  failure: Error | undefined;
  private bc: BroadcastChannel;
  private owner?: { ch: Channel; stop(): Promise<void>; releaseLock(): void };
  private leader?: string;
  private ready: Promise<void> = Promise.resolve();
  private rid = 1;
  private pending = new Map<number, { command: string; resolve(p: Packet): void; reject(e: unknown): void }>();
  private listeners = new Map<string, ((p: Packet) => void)[]>();
  private args: { schemas?: unknown; maxOpenTransactions: number; durability: "relaxed" | "strict"; uploads: boolean; urls: Omit<Assets, "createWorker"> };
  private closed = false;
  onRemoved?: () => void;

  private constructor(name: string, args: Connection["args"]) {
    this.name = name; this.args = args;
    this.bc = new BroadcastChannel(`sedimentdb:${name}:connection:v1`);
    this.bc.onmessage = ev => this.receive(ev.data as Msg);
  }
  static async open(name: string, args: Connection["args"]): Promise<Connection> {
    const c = new Connection(name, args);
    try { await (c.ready = c.elect()); } catch (e) { c.bc.close(); throw e; }
    return c;
  }
  get isOwner(): boolean { return !!this.owner; }
  get uploads(): boolean { return this.args.uploads; }
  on(name: string, fn: (p: Packet) => void): void { this.listeners.set(name, [...(this.listeners.get(name) ?? []), fn]); }
  private fire(name: string, p: Packet): void {
    if (name === "catalog") this.catalog = p.data;
    for (const fn of this.listeners.get(name) ?? []) fn(p);
  }

  /** Find a leader; else run a worker that waits for the writer lock, unless a leader shows up first. */
  private async elect(): Promise<void> {
    // Only wait for a leader's answer when some tab holds this database's connection lock; otherwise none exists and
    // the first open starts its worker at once. Two tabs racing here are settled by the worker's writer lock below.
    const mayExist = await this.leaderMayExist();
    const found = mayExist ? await this.findLeader(150) : undefined;
    if (found) return this.follow(found);
    const w = startWorker({ name: this.name, durability: this.args.durability, uploads: this.args.uploads }, this.args.urls);
    for (const ev of ["catalog", "lifecycle", "failed", "trace"]) w.ch.on(ev, p => { this.fire(ev, p); this.post({ kind: "event", sender: this.id, name: ev, packet: p }); });
    const cancel = new AbortController();
    let other: string | undefined;
    const announced = new Promise<string>(res => (this.onLeader = res));
    // Without the wait, still say hello: a leader the lock check could not see answers, and we follow it.
    if (!mayExist) this.post({ kind: "hello", sender: this.id });
    try {
      const opened = w.ch.request("open", { data: { schemas: this.args.schemas, maxOpenTransactions: this.args.maxOpenTransactions } }, { signal: cancel.signal });
      const r = await Promise.race([opened, announced.then(id => (other = id))]);
      if (typeof r === "string") { cancel.abort(); opened.catch(() => {}); await w.stop(); return this.follow(r); }
      this.catalog = ((r as Packet).data as { catalog: unknown }).catalog;
    } catch (e) { await w.stop(); if (other) return this.follow(other); throw e; }
    finally { this.onLeader = undefined; }
    const releaseLock = await new Promise<() => void>(granted => {
      void navigator.locks.request(`sedimentdb:${this.name}:connection:${this.id}`, () => new Promise<void>(r => granted(r)));
    });
    this.owner = { ...w, releaseLock };
    // The worker died under us: free the connection lock so followers re-elect, and elect again ourselves.
    w.ch.onClose = () => {
      if (this.closed || this.owner?.ch !== w.ch) return;
      const lost = this.owner; this.owner = undefined;
      lost.releaseLock(); void lost.stop();
      this.ready = this.elect();
      this.ready.catch(e => (this.failure = e));
    };
    this.post({ kind: "leader", sender: this.id });
  }
  private async leaderMayExist(): Promise<boolean> {
    const locks = navigator.locks as LockManager & { query?: () => Promise<LockManagerSnapshot> };
    if (typeof locks.query !== "function") return true;
    const prefix = `sedimentdb:${this.name}:connection:`;
    const { held = [], pending = [] } = await locks.query();
    return [...held, ...pending].some(l => l.name?.startsWith(prefix));
  }
  private onLeader?: (id: string) => void;
  private findLeader(ms: number): Promise<string | undefined> {
    return new Promise(res => {
      const t = setTimeout(() => { this.onLeader = undefined; res(undefined); }, ms);
      this.onLeader = id => { clearTimeout(t); this.onLeader = undefined; res(id); };
      this.post({ kind: "hello", sender: this.id });
    });
  }
  private async follow(leader: string): Promise<void> {
    this.leader = leader;
    const info = await this.tunnel("connect", { data: null });
    this.catalog = (info.data as { catalog: unknown }).catalog;
    // The leader holds its connection lock while it lives: when we get it, elect again.
    void navigator.locks.request(`sedimentdb:${this.name}:connection:${leader}`, () => {
      if (this.leader !== leader || this.closed) return;
      this.leader = undefined;
      // A write the old owner received may have committed: its outcome is unknown, not retryable.
      for (const p of this.pending.values()) p.reject(WRITES.has(p.command)
        ? new Failure("UNKNOWN_WRITE_OUTCOME", "The database owner left before the write was confirmed")
        : new Failure("LEADERSHIP_LOST", "The database owner changed; retry"));
      this.pending.clear();
      this.ready = this.elect();
      this.ready.catch(e => (this.failure = e));
    });
  }

  async request(command: string, packet: Packet = { data: null }, opts: { signal?: AbortSignal; progress?: (p: Packet) => void } = {}): Promise<Packet> {
    if (this.closed) throw new Failure("CLOSED", "The database handle is closed");
    await this.ready;
    if (this.failure) throw this.failure;
    return this.owner ? this.owner.ch.request(command, packet, opts) : this.tunnel(command, packet);
  }
  private tunnel(command: string, packet: Packet): Promise<Packet> {
    const rid = this.rid++;
    return new Promise((resolve, reject) => {
      this.pending.set(rid, { command, resolve, reject });
      this.post({ kind: "packet", sender: this.id, to: this.leader!, rid, command, packet });
    });
  }
  private post(m: Msg): void { if (!this.closed) this.bc.postMessage(m); }
  private async receive(m: Msg): Promise<void> {
    switch (m.kind) {
      case "hello": if (this.owner) this.post({ kind: "leader", sender: this.id }); return;
      case "leader": this.onLeader?.(m.sender); return;
      case "close-database": this.onRemoved?.(); return;
      case "event": if (m.sender === this.leader) this.fire(m.name, m.packet); return;
      case "reply": {
        if (m.to !== this.id) return;
        const p = this.pending.get(m.rid); this.pending.delete(m.rid);
        if (!p) return;
        if (m.error) { const f = new Failure(m.error.code, m.error.message); f.name = m.error.name; p.reject(f); } else p.resolve(m.packet!);
        return;
      }
      case "packet": {
        if (m.to !== this.id || !this.owner) return;
        try {
          const packet = m.command === "connect" ? { data: { catalog: this.catalog } } : await this.owner.ch.request(m.command, m.packet);
          this.post({ kind: "reply", to: m.sender, rid: m.rid, packet });
        } catch (e) {
          const err = e as Failure;
          this.post({ kind: "reply", to: m.sender, rid: m.rid, error: { code: err.code ?? "HANDLER", name: err.name, message: err.message } });
        }
      }
    }
  }
  /** Tell other tabs a database is being removed (they close their handles). */
  static broadcastRemoved(name: string): void { const bc = new BroadcastChannel(`sedimentdb:${name}:connection:v1`); bc.postMessage({ kind: "close-database", sender: "" }); bc.close(); }

  async close(): Promise<void> {
    if (this.closed) return;
    await this.ready.catch(() => {});
    this.closed = true;
    for (const p of this.pending.values()) p.reject(new Failure("CLOSED", "The database handle is closed"));
    this.pending.clear();
    if (this.owner) { await this.owner.stop(); this.owner.releaseLock(); }
    this.bc.close();
  }
}
