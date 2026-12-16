// SQLite-wasm adapter: the database lives in its own worker (sqlite-worker.ts); this side only posts requests.
import { rpc, type Engine } from "./engine.ts";

export function create(): Engine {
  const call = rpc(new Worker(new URL("./sqlite-worker.js", import.meta.url), { type: "module" }));
  return {
    open: () => call("open"),
    load: docs => call("load", docs),
    total: () => call("total"),
    get: id => call("get", id),
    page: (team, statuses) => call("page", team, statuses),
    count: (team, label) => call("count", team, label),
    groups: team => call("groups", team),
    search: ws => call("search", ws),
    range: (from, to) => call("range", from, to),
    update: (doc, status, updatedAt) => call("update", doc.id, status, updatedAt),
    close: () => call("close"),
  };
}
