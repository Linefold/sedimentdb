// What the UI needs from a store. Two implementations: sedimentdb (sediment.ts) and plain IndexedDB (idb.ts).
import type { Issue } from "../../../bench/src/dataset.ts";

export type Sort = "relevance" | "updated" | "priority" | "created";
export interface Filters { words: string[]; teams: string[]; statuses: string[]; labels: string[]; sort: Sort }
export type Row = Pick<Issue, "id" | "title" | "team" | "status" | "priority" | "labels" | "updatedAt" | "assignee">;
export interface Page { rows: Row[]; next?: unknown }
/** The first page of a list, its total, and the per-status counts of the same filter without its status part. */
export interface View extends Page { total: number; counts: Record<string, number> }

export interface Engine {
  readonly name: "sedimentdb" | "IndexedDB";
  count(): Promise<number>;
  load(docs: Issue[]): Promise<void>;
  view(f: Filters, limit: number): Promise<View>;
  more(f: Filters, next: unknown, limit: number): Promise<Page>;
  get(id: string): Promise<Issue | null>;
  update(id: string, patch: Partial<Pick<Issue, "status" | "priority">>): Promise<Issue | null>;
  remove(): Promise<void>;
}

/** Lower-case alphanumeric words, the same split as sedimentdb's standard analyzer. */
export const words = (s: string): string[] => s.toLowerCase().match(/[\p{L}\p{N}]+/gu) ?? [];
export const row = (id: string, d: Row): Row =>
  ({ id, title: d.title, team: d.team, status: d.status, priority: d.priority, labels: d.labels, updatedAt: d.updatedAt, assignee: d.assignee });
