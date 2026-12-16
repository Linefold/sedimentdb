// Bytes the JS side owns: little-endian codecs, WAL frames and their CRC-32C, WAL file headers, the binary manifest,
// file names, key bytes.

const enc = new TextEncoder(), dec = new TextDecoder("utf-8", { fatal: true });
export const utf8 = (s: string): Uint8Array => enc.encode(s);
export const text = (b: Uint8Array): string => dec.decode(b);

/** Little-endian writer. */
export class W {
  private parts: Uint8Array[] = [];
  private n = 0;
  raw(b: Uint8Array | ArrayLike<number>): this { const u = b instanceof Uint8Array ? b : Uint8Array.from(b); this.parts.push(u); this.n += u.length; return this; }
  private num(size: number, set: (d: DataView) => void): this { const b = new Uint8Array(size); set(new DataView(b.buffer)); return this.raw(b); }
  u8(v: number): this { return this.raw([v & 255]); }
  u16(v: number): this { if (!Number.isInteger(v) || v < 0 || v > 0xffff) throw new RangeError("u16 overflow"); return this.num(2, d => d.setUint16(0, v, true)); }
  u32(v: number): this { if (!Number.isInteger(v) || v < 0 || v > 0xffffffff) throw new RangeError("u32 overflow"); return this.num(4, d => d.setUint32(0, v, true)); }
  u64(v: bigint | number): this { const b = BigInt(v); if (b < 0n || b >= 1n << 64n) throw new RangeError("u64 overflow"); return this.num(8, d => d.setBigUint64(0, b, true)); }
  f64(v: number): this { return this.num(8, d => d.setFloat64(0, v, true)); }
  bytes32(b: Uint8Array): this { return this.u32(b.length).raw(b); }
  string16(s: string): this { if (!s) throw new TypeError("sedimentdb names and keys must be non-empty strings"); const b = utf8(s); return this.u16(b.length).raw(b); }
  string32(s: string): this { if (!s) throw new TypeError("sedimentdb names and keys must be non-empty strings"); return this.bytes32(utf8(s)); }
  text32(s: string): this { return this.bytes32(utf8(s)); }
  get length(): number { return this.n; }
  done(): Uint8Array { const out = new Uint8Array(this.n); let o = 0; for (const p of this.parts) { out.set(p, o); o += p.length; } return out; }
}

/** Little-endian reader. */
export class R {
  private dv: DataView;
  o = 0;
  readonly b: Uint8Array;
  constructor(b: Uint8Array) { this.b = b; this.dv = new DataView(b.buffer, b.byteOffset, b.byteLength); }
  private need(n: number): number { if (this.o + n > this.b.length) throw new Error("Truncated response"); const o = this.o; this.o += n; return o; }
  u8(): number { return this.b[this.need(1)]!; }
  u16(): number { return this.dv.getUint16(this.need(2), true); }
  u32(): number { return this.dv.getUint32(this.need(4), true); }
  u64(): bigint { return this.dv.getBigUint64(this.need(8), true); }
  u64Number(): number { const v = this.u64(); if (v > BigInt(Number.MAX_SAFE_INTEGER)) throw new RangeError("Value exceeds safe integer range"); return Number(v); }
  f64(): number { return this.dv.getFloat64(this.need(8), true); }
  bytes(n: number): Uint8Array { const o = this.need(n); return this.b.slice(o, o + n); }
  bytes32(): Uint8Array { return this.bytes(this.u32()); }
  string16(): string { return text(this.bytes(this.u16())); }
  string32(): string { return text(this.bytes32()); }
  get rest(): number { return this.b.length - this.o; }
  finish(): void { if (this.o !== this.b.length) throw new Error("Response has trailing bytes"); }
}

// ---- WAL ----
// File: a 44-byte header ("SDWF", header length, WAL id, salt, CRC-32C at 36), then frames. Frame: a 44-byte header
// ("SDWL", frame length, payload length, WAL id, salt, commit sequence, first version id, flags), the payload, and an
// 8-byte trailer (u32 CRC-32C of everything before it, u32 0).
export const FRAME_HEADER = 44, FRAME_TRAILER = 8, FRAME_OVERHEAD = 52, MAX_FRAME = 67_108_864, CONTINUES = 1;
const WAL_MAGIC = 0x46574453, FRAME_MAGIC = 0x4c574453; // "SDWF", "SDWL" as u32 LE

const CRC_TABLE = (() => {
  const t = new Uint32Array(256);
  for (let i = 0; i < 256; i++) { let c = i; for (let k = 0; k < 8; k++) c = c & 1 ? (c >>> 1) ^ 0x82f63b78 : c >>> 1; t[i] = c; }
  return t;
})();
/** CRC-32C (Castagnoli, reflected): crc32c("123456789") = 0xE3069283. */
export function crc32c(b: Uint8Array): number {
  let c = ~0;
  for (let i = 0; i < b.length; i++) c = CRC_TABLE[(c ^ b[i]!) & 255]! ^ (c >>> 8);
  return ~c >>> 0;
}
function putChecksum(b: Uint8Array, at: number, over: Uint8Array): void {
  const dv = new DataView(b.buffer, b.byteOffset + at, 8);
  dv.setUint32(0, crc32c(over), true); dv.setUint32(4, 0, true);
}

export function walHeader(id: bigint, salt: bigint): Uint8Array {
  const h = new Uint8Array(FRAME_HEADER), dv = new DataView(h.buffer);
  dv.setUint32(0, WAL_MAGIC, true); dv.setUint32(4, FRAME_HEADER, true); dv.setBigUint64(8, id, true); dv.setBigUint64(16, salt, true);
  putChecksum(h, 36, h.subarray(0, 36));
  return h;
}
/** "empty" | "invalid" | {id, salt}: a header is valid only if byte-identical to the rebuilt one, id and salt ≠ 0. */
export function readWalHeader(b: Uint8Array): "empty" | "invalid" | { id: bigint; salt: bigint } {
  if (b.length === 0) return "empty";
  if (b.length < FRAME_HEADER) return "invalid";
  const dv = new DataView(b.buffer, b.byteOffset, b.byteLength), id = dv.getBigUint64(8, true), salt = dv.getBigUint64(16, true);
  const want = walHeader(id, salt);
  for (let i = 0; i < FRAME_HEADER; i++) if (b[i] !== want[i]) return "invalid";
  return id && salt ? { id, salt } : "invalid";
}

/** A fresh client frame around a mutation payload: header zero except magic and lengths, trailer zero. */
export function frame(payload: Uint8Array): Uint8Array {
  if (payload.length + FRAME_OVERHEAD > MAX_FRAME) throw new RangeError("Invalid WAL frame length");
  const f = new Uint8Array(payload.length + FRAME_OVERHEAD), dv = new DataView(f.buffer);
  dv.setUint32(0, FRAME_MAGIC, true); dv.setUint32(4, f.length, true); dv.setUint32(8, payload.length, true); f.set(payload, FRAME_HEADER);
  return f;
}
export interface FrameHeader { length: number; walId: bigint; salt: bigint; commitSeq: bigint; firstVersionId: number; flags: number }
/** Validates a frame's header (magic, lengths, flags) and returns it. */
export function frameHeader(f: Uint8Array, at = 0): FrameHeader {
  const dv = new DataView(f.buffer, f.byteOffset + at, Math.min(FRAME_HEADER, f.length - at));
  if (dv.byteLength < FRAME_HEADER || dv.getUint32(0, true) !== FRAME_MAGIC) throw new Error("Invalid WAL frame header");
  const length = dv.getUint32(4, true), flags = dv.getUint32(40, true);
  if (length <= FRAME_OVERHEAD || length > MAX_FRAME || dv.getUint32(8, true) !== length - FRAME_OVERHEAD || (flags & ~CONTINUES) !== 0) throw new Error("Invalid WAL frame header");
  return { length, walId: dv.getBigUint64(12, true), salt: dv.getBigUint64(20, true), commitSeq: dv.getBigUint64(28, true), firstVersionId: dv.getUint32(36, true), flags };
}
export const framePayload = (f: Uint8Array): Uint8Array => f.subarray(FRAME_HEADER, f.length - FRAME_TRAILER);
/** Stamp magic, WAL identity, commit sequence and the trailer CRC (the WAL writer's job). */
export function stampFrame(f: Uint8Array, walId: bigint, salt: bigint, commitSeq: bigint): void {
  const dv = new DataView(f.buffer, f.byteOffset, f.byteLength);
  dv.setUint32(0, FRAME_MAGIC, true); dv.setBigUint64(12, walId, true); dv.setBigUint64(20, salt, true); dv.setBigUint64(28, commitSeq, true);
  putChecksum(f, f.length - FRAME_TRAILER, f.subarray(0, f.length - FRAME_TRAILER));
}
export function frameChecksumOk(f: Uint8Array): boolean {
  const dv = new DataView(f.buffer, f.byteOffset + f.length - FRAME_TRAILER, 8);
  return dv.getUint32(0, true) === crc32c(f.subarray(0, f.length - FRAME_TRAILER)) && dv.getUint32(4, true) === 0;
}

// ---- file names ----
export const pad16 = (n: bigint | number): string => String(n).padStart(16, "0");
export const CATALOG = "catalog.json";
export const walName = (id: bigint | number) => `wal-${pad16(id)}`;
export const manifestName = (id: bigint | number) => `manifest-${pad16(id)}.json`;
export const segmentName = (id: bigint | number) => `segment-${pad16(id)}.seg`;
export const maskName = (seg: bigint, man: bigint) => `mask-${pad16(seg)}-${pad16(man)}.mask`;
export const sourceName = (id: bigint) => `source-${pad16(id)}.src`;
export const markerName = (id: bigint) => `source-id-${pad16(id)}.reserve`;

// ---- manifest ----
export interface Segment { id: bigint; bytes: bigint; minCommitSeq: bigint; maxCommitSeq: bigint; sourceAgreement?: Uint8Array; mask?: { manifestId: bigint; bytes: bigint } }
export interface Manifest { id: bigint; lastCommitSeq: bigint; activeWalId: bigint; activeWalSalt: bigint; segments: Segment[] }
export const emptyManifest = (): Manifest => ({ id: 0n, lastCommitSeq: 0n, activeWalId: 1n, activeWalSalt: 0n, segments: [] });
export function writeSegment(w: W, s: Segment): W { return w.u64(s.id).u64(s.bytes).u64(s.minCommitSeq).u64(s.maxCommitSeq); }
export function writeManifest(w: W, m: Manifest): W {
  w.u64(m.id).u64(m.lastCommitSeq).u64(m.activeWalId).u64(m.activeWalSalt).u32(m.segments.length);
  for (const s of m.segments) writeSegment(w, s);
  const a = m.segments.filter(s => s.sourceAgreement); w.u32(a.length); for (const s of a) w.u64(s.id).bytes32(s.sourceAgreement!);
  const k = m.segments.filter(s => s.mask); w.u32(k.length); for (const s of k) w.u64(s.id).u64(s.mask!.manifestId).u64(s.mask!.bytes);
  return w;
}
export function readManifest(r: R): Manifest {
  const m: Manifest = { id: r.u64(), lastCommitSeq: r.u64(), activeWalId: r.u64(), activeWalSalt: r.u64(), segments: [] };
  for (let n = r.u32(); n--;) m.segments.push({ id: r.u64(), bytes: r.u64(), minCommitSeq: r.u64(), maxCommitSeq: r.u64() });
  const find = (id: bigint, what: string) => { const s = m.segments.find(s => s.id === id); if (!s) throw new Error(`Invalid manifest ${what} segment`); return s; };
  const na = r.u32(); if (na > m.segments.length) throw new Error("Invalid manifest agreement count");
  for (let n = na; n--;) find(r.u64(), "agreement").sourceAgreement = r.bytes32();
  for (let n = r.u32(); n--;) find(r.u64(), "mask").mask = { manifestId: r.u64(), bytes: r.u64() };
  return m;
}
/** Publication: manifest, manifest file bytes, mask files. */
export function readPublication(r: R): { manifest: Manifest; json: Uint8Array; masks: { name: string; bytes: Uint8Array }[] } {
  const manifest = readManifest(r), json = r.bytes32(), masks = Array.from({ length: r.u32() }, () => ({ name: r.string16(), bytes: r.bytes32() }));
  r.finish();
  return { manifest, json, masks };
}

// ---- keys ----
export type KeyType = "uuid" | "u64" | "string";
export const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
export const toHex = (b: Uint8Array): string => Array.from(b, x => x.toString(16).padStart(2, "0")).join("");
export const fromHex = (h: string): Uint8Array => Uint8Array.from(h.match(/../g) ?? [], x => parseInt(x, 16));
/** Key bytes: uuid → 16 raw bytes, u64 → 8 bytes big-endian, string → UTF-8. */
export function keyBytes(key: string | number, type: KeyType): Uint8Array {
  if (type === "uuid") return fromHex(String(key).replace(/-/g, ""));
  if (type === "u64") { const b = new Uint8Array(8); new DataView(b.buffer).setBigUint64(0, BigInt(key)); return b; }
  return utf8(String(key));
}
export const keyHex = (key: string | number, type: KeyType): string => toHex(keyBytes(key, type));
export function decodeKey(b: Uint8Array, type: KeyType): string | number {
  if (type === "uuid") { const h = toHex(b); return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`; }
  if (type === "u64") return Number(new DataView(b.buffer, b.byteOffset, 8).getBigUint64(0));
  return text(b);
}

/** Canonical JSON: object keys sorted by UTF-8 bytes, undefined members dropped. */
export function canonicalJson(v: unknown): string {
  if (Array.isArray(v)) return `[${v.map(x => x === undefined ? "null" : canonicalJson(x)).join(",")}]`;
  if (v && typeof v === "object") {
    const o = v as Record<string, unknown>;
    return `{${Object.keys(o).filter(k => o[k] !== undefined).sort(byUtf8).map(k => `${JSON.stringify(k)}:${canonicalJson(o[k])}`).join(",")}}`;
  }
  return JSON.stringify(v) ?? "null";
}
function byUtf8(a: string, b: string): number {
  const x = utf8(a), y = utf8(b);
  for (let i = 0; i < Math.min(x.length, y.length); i++) if (x[i] !== y[i]) return x[i]! - y[i]!;
  return x.length - y.length;
}
