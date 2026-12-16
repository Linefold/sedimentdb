// The message protocol on every port: request / result / error / progress / cancel / event / close.
// `packet = {data, buffers?}`; buffers are transferred.

export interface Packet { data: unknown; buffers?: Record<string, ArrayBuffer> }
export interface PortLike {
  postMessage(message: unknown, transfer?: Transferable[]): void;
  onmessage: ((ev: MessageEvent) => unknown) | null;
  close?(): void;
  start?(): void;
}
type Handler = (packet: Packet, progress: (p: Packet) => void, signal: AbortSignal) => Packet | Promise<Packet>;

/** An error that crosses a channel; the client maps it by `code`. */
export class Failure extends Error {
  code: string;
  spans?: unknown[];
  constructor(code: string, message: string, options?: { cause?: unknown }) { super(message, options); this.code = code; this.name = "ChannelError"; }
}

interface Wire { code: string; name: string; message: string; stack?: string; cause?: Wire }
function toWire(e: unknown, depth = 0): Wire {
  const err = e instanceof Error ? e : new Error(String(e));
  const w: Wire = { code: err instanceof Failure ? err.code : "HANDLER", name: err.name, message: err.message, stack: err.stack };
  if (err.cause !== undefined && depth < 8) w.cause = toWire(err.cause, depth + 1);
  return w;
}
function fromWire(w: Wire): Failure {
  const f = new Failure(w.code, w.message, w.cause ? { cause: fromWire(w.cause) } : undefined);
  f.name = w.name;
  return f;
}
const transfer = (p?: Packet): Transferable[] => [...new Set(Object.values(p?.buffers ?? {}))];

export class Channel {
  private port: PortLike;
  private nextId = 1;
  private pending = new Map<number, { resolve(p: Packet): void; reject(e: unknown): void; progress?: (p: Packet) => void }>();
  private handlers = new Map<string, Handler>();
  private listeners = new Map<string, ((p: Packet) => void)[]>();
  private running = new Map<number, AbortController>();
  private closedWith: Failure | undefined;
  onClose?: () => void;

  constructor(port: PortLike) {
    this.port = port;
    port.onmessage = ev => this.receive(ev.data);
    port.start?.();
  }
  get closed(): boolean { return this.closedWith !== undefined; }
  handle(command: string, fn: Handler): void { this.handlers.set(command, fn); }
  on(event: string, fn: (p: Packet) => void): void { this.listeners.set(event, [...(this.listeners.get(event) ?? []), fn]); }
  emit(name: string, packet: Packet = { data: null }): void { this.post({ kind: "event", name, packet }, transfer(packet)); }

  request(command: string, packet: Packet = { data: null }, opts: { signal?: AbortSignal; progress?: (p: Packet) => void } = {}): Promise<Packet> {
    if (this.closedWith) return Promise.reject(this.closedWith);
    const id = this.nextId++;
    return new Promise<Packet>((resolve, reject) => {
      this.pending.set(id, { resolve, reject, progress: opts.progress });
      opts.signal?.addEventListener("abort", () => this.post({ kind: "cancel", id }), { once: true });
      this.post({ kind: "request", id, command, packet }, transfer(packet));
    });
  }

  close(): void {
    if (this.closedWith) return;
    this.post({ kind: "close" });
    this.shut(new Failure("CLOSED", "The channel is closed"));
    this.port.close?.();
  }

  private post(message: unknown, t: Transferable[] = []): void { if (!this.closedWith) this.port.postMessage(message, t); }
  private shut(reason: Failure): void {
    this.closedWith = reason;
    for (const p of this.pending.values()) p.reject(reason);
    this.pending.clear();
    for (const c of this.running.values()) c.abort(reason);
    this.onClose?.();
  }
  private async receive(m: any): Promise<void> {
    switch (m?.kind) {
      case "result": { const p = this.pending.get(m.id); this.pending.delete(m.id); p?.resolve(m.packet); return; }
      case "error": { const p = this.pending.get(m.id); this.pending.delete(m.id); p?.reject(fromWire(m.error)); return; }
      case "progress": this.pending.get(m.id)?.progress?.(m.packet); return;
      case "cancel": this.running.get(m.id)?.abort(new Failure("ABORTED", "The request was cancelled")); return;
      case "event": for (const fn of this.listeners.get(m.name) ?? []) fn(m.packet); return;
      case "close": this.shut(new Failure("CLOSED", "The peer closed the channel")); this.port.close?.(); return;
      case "request": {
        const fn = this.handlers.get(m.command), ctl = new AbortController();
        this.running.set(m.id, ctl);
        try {
          if (!fn) throw new Failure("UNKNOWN_COMMAND", `Unknown command: ${m.command}`);
          const out = await fn(m.packet, p => this.post({ kind: "progress", id: m.id, packet: p }, transfer(p)), ctl.signal);
          this.post({ kind: "result", id: m.id, packet: out }, transfer(out));
        } catch (e) {
          this.post({ kind: "error", id: m.id, error: toWire(e) });
        } finally { this.running.delete(m.id); }
      }
    }
  }
}
