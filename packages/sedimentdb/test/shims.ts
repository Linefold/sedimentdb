// Node stand-ins for what the worker and client use in a browser:
// - OPFS: navigator.storage.getDirectory() over a real directory; FileSystemSyncAccessHandle over files (read / write /
//   getSize / truncate / flush / close), with OPFS's rule of one sync handle per file and no removal while one is open.
// - Workers: configure({ createWorker }) runs `serve` in this thread over the MessageChannel of the connect message.
// - fetch of file: URLs (the wasm).
// navigator.locks and BroadcastChannel are Node's own (Node ≥ 24).
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";
import { configure } from "../src/connection.ts";
import { serve } from "../src/worker.ts";

const domError = (name: string, message: string) => Object.assign(new Error(message), { name });
const openFiles = new Set<string>();

class SyncAccessHandle {
  private fd: number;
  private file: string;
  constructor(file: string) { this.file = file; this.fd = fs.openSync(file, "r+"); openFiles.add(file); }
  read(b: Uint8Array, o: { at?: number } = {}): number { return fs.readSync(this.fd, b, 0, b.length, o.at ?? 0); }
  write(b: Uint8Array, o: { at?: number } = {}): number { return fs.writeSync(this.fd, b, 0, b.length, o.at ?? 0); }
  getSize(): number { return fs.fstatSync(this.fd).size; }
  truncate(n: number): void { fs.ftruncateSync(this.fd, n); }
  flush(): void { fs.fsyncSync(this.fd); }
  close(): void { if (this.fd < 0) return; fs.closeSync(this.fd); this.fd = -1; openFiles.delete(this.file); }
}
class FileHandle {
  readonly kind = "file";
  name: string;
  private p: string;
  constructor(p: string) { this.p = p; this.name = path.basename(p); }
  async createSyncAccessHandle() {
    if (openFiles.has(this.p)) throw domError("NoModificationAllowedError", `${this.name} already has an open access handle`);
    return new SyncAccessHandle(this.p);
  }
  async getFile() { return new Blob([fs.readFileSync(this.p)]); }
  async move(name: string) {
    if (openFiles.has(this.p)) throw domError("NoModificationAllowedError", `${this.name} is open`);
    const to = path.join(path.dirname(this.p), name); fs.renameSync(this.p, to); this.p = to; this.name = name;
  }
}
class DirHandle {
  readonly kind = "directory";
  name: string;
  private p: string;
  constructor(p: string) { this.p = p; this.name = path.basename(p); }
  async getDirectoryHandle(name: string, o: { create?: boolean } = {}) {
    const p = path.join(this.p, name);
    if (!fs.existsSync(p)) { if (!o.create) throw domError("NotFoundError", name); fs.mkdirSync(p); }
    return new DirHandle(p);
  }
  async getFileHandle(name: string, o: { create?: boolean } = {}) {
    const p = path.join(this.p, name);
    if (!fs.existsSync(p)) { if (!o.create) throw domError("NotFoundError", name); fs.writeFileSync(p, ""); }
    return new FileHandle(p);
  }
  async removeEntry(name: string, o: { recursive?: boolean } = {}) {
    const p = path.join(this.p, name);
    if (!fs.existsSync(p)) throw domError("NotFoundError", name);
    if ([...openFiles].some(f => f === p || f.startsWith(p + path.sep))) throw domError("NoModificationAllowedError", `${name} is open`);
    fs.rmSync(p, { recursive: !!o.recursive });
  }
  async *keys() { for (const n of fs.readdirSync(this.p).sort()) yield n; }
  async *entries() { for (const n of fs.readdirSync(this.p).sort()) yield [n, fs.statSync(path.join(this.p, n)).isDirectory() ? new DirHandle(path.join(this.p, n)) : new FileHandle(path.join(this.p, n))] as const; }
}

/** Point OPFS at a fresh temporary directory; returns its path. */
export function useOpfs(dir = fs.mkdtempSync(path.join(os.tmpdir(), "sedimentdb-opfs-"))): string {
  Object.defineProperty(navigator, "storage", { configurable: true, value: { getDirectory: async () => new DirHandle(dir) } });
  return dir;
}
export const openHandleCount = () => openFiles.size;

const realFetch = globalThis.fetch;
globalThis.fetch = (async (url: string | URL | Request, init?: RequestInit) => {
  const u = String(url instanceof Request ? url.url : url);
  return u.startsWith("file:") ? new Response(fs.readFileSync(fileURLToPath(u))) : realFetch(url, init);
}) as typeof fetch;

const here = path.dirname(fileURLToPath(import.meta.url));
/** The engine built from crates/ (`cargo build --release --target wasm32-unknown-unknown` at the repo root). */
export const WASM = path.resolve(here, "../../../target/wasm32-unknown-unknown/release/sedimentdb_wasm.wasm");
/** Workers run in this thread and load `file` (default: WASM). */
export function useWasm(file = WASM): void {
  configure({
    wasmUrl: pathToFileURL(file),
    createWorker() {
      let s: { stop(): Promise<void> } | undefined;
      return { postMessage(m: any) { s = serve(m.port, m.args); }, terminate() { void s?.stop(); } };
    },
  });
}
