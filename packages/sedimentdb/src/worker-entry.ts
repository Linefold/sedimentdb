// Browser entry of the engine worker: `new Worker(url, { type: "module" })`; the main thread then posts
// { type: "connect", port, args } once.
import { serve, type WorkerArgs } from "./worker.ts";

const scope = globalThis as unknown as { onmessage: ((ev: MessageEvent) => void) | null };
scope.onmessage = ev => {
  scope.onmessage = null;
  const { port, args } = ev.data as { port: MessagePort; args: WorkerArgs };
  serve(port, args);
};
