// The interface every engine adapter implements: one method per benchmark operation, each answering in a shape the
// runner can compare across engines.
import type { Issue } from "../dataset.ts";

export interface Engine {
  /** Open (or create) the database on this origin's storage. */
  open(): Promise<void>;
  /** Insert one batch of documents (the runner calls it with batches of 1,000). */
  load(docs: Issue[]): Promise<void>;
  /** Documents stored. */
  total(): Promise<number>;
  get(id: string): Promise<Issue | null>;
  /** team = team AND status IN statuses ORDER BY updatedAt DESC, id ASC LIMIT 50 → the ids, in order. */
  page(team: string, statuses: string[]): Promise<string[]>;
  /** team = team AND labels contains label → how many. */
  count(team: string, label: string): Promise<number>;
  /** COUNT(*) GROUP BY status WHERE team = team. */
  groups(team: string): Promise<Record<string, number>>;
  /** Titles containing every word: how many match, and the ids of the top 20 by the engine's relevance. */
  search(words: string[]): Promise<{ total: number; ids: string[] }>;
  /** COUNT WHERE updatedAt in [from, to). */
  range(from: string, to: string): Promise<number>;
  /** Set status and updatedAt of `doc` (the current version, as an app holds it); resolves once committed. */
  update(doc: Issue, status: string, updatedAt: string): Promise<void>;
  close(): Promise<void>;
}

/** Lower-case alphanumeric words, as the full-text indexes split text (sedimentdb's standard analyzer, FTS5's
 *  unicode61, Postgres's simple configuration agree on the dataset's vocabulary). */
export const words = (text: string): string[] => [...new Set(text.toLowerCase().match(/[\p{L}\p{N}]+/gu) ?? [])];

export const PAGE = 50, TOP = 20;

/** Sort helper for `page`: updatedAt DESC, id ASC. */
export const byUpdatedDescId = (a: Issue, b: Issue) =>
  a.updatedAt < b.updatedAt ? 1 : a.updatedAt > b.updatedAt ? -1 : a.id < b.id ? -1 : a.id > b.id ? 1 : 0;

/** A worker engine's request/response plumbing (SQLite and PGlite adapters run their database in a worker). */
export function rpc(worker: Worker): (op: string, ...args: unknown[]) => Promise<any> {
  let seq = 0;
  const waiting = new Map<number, { resolve(v: unknown): void; reject(e: Error): void }>();
  worker.onmessage = (e: MessageEvent) => {
    const w = waiting.get(e.data.id)!;
    waiting.delete(e.data.id);
    if ("error" in e.data) w.reject(new Error(e.data.error)); else w.resolve(e.data.result);
  };
  worker.onerror = e => { for (const w of waiting.values()) w.reject(new Error(e.message)); waiting.clear(); };
  return (op, ...args) => new Promise((resolve, reject) => { const id = ++seq; waiting.set(id, { resolve, reject }); worker.postMessage({ id, op, args }); });
}
