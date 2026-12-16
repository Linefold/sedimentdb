// node test/browser-smoke.mjs (after `npm run build`): serve this package, open test/smoke.html in Chrome (agent-browser)
// on real OPFS, with the default worker and wasm URLs of dist/; it must finish with the expected answers.
import { execFile, execFileSync } from "node:child_process";
import { promisify } from "node:util";
import fs from "node:fs";
import http from "node:http";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const types = { ".js": "text/javascript", ".html": "text/html", ".wasm": "application/wasm", ".json": "application/json" };
const server = http.createServer((req, res) => {
  const p = path.join(root, decodeURIComponent(new URL(req.url, "http://x").pathname));
  if (!p.startsWith(root) || !fs.existsSync(p) || fs.statSync(p).isDirectory()) { res.writeHead(404).end(); return; }
  res.writeHead(200, { "content-type": types[path.extname(p)] ?? "application/octet-stream" }).end(fs.readFileSync(p));
}).listen(0, "127.0.0.1");
await new Promise(r => server.once("listening", r));
const port = server.address().port;
const session = execFileSync("agent-browser", ["session", "id", "--scope", "worktree", "--prefix", "sedimentdb-smoke"], { encoding: "utf8" }).trim();
// Async: the static server runs in this process and must answer while agent-browser waits for the page.
const ab = async (...a) => (await promisify(execFile)("agent-browser", ["--session", session, ...a], { encoding: "utf8" })).stdout.trim();
let result;
try {
  await ab("open", `http://127.0.0.1:${port}/test/smoke.html`);
  let title = "";
  for (let i = 0; i < 120 && !["done", "failed"].includes(title); i++) { title = JSON.parse(await ab("eval", "document.title")); if (!["done", "failed"].includes(title)) await new Promise(r => setTimeout(r, 500)); }
  result = JSON.parse(await ab("eval", "JSON.stringify(window.__result ?? null)"));
  if (typeof result === "string") result = JSON.parse(result);
  console.log(title);
  for (const [l, v] of result ?? []) console.log(`  ${l} ${JSON.stringify(v).slice(0, 160)}`);
  if (title !== "done") process.exitCode = 1;
} finally { await ab("close").catch(() => {}); server.close(); }
const get = l => result?.find(([x]) => x === l)?.[1];
const want = { count: 200, "page 1": [["d199", "d198", "d197"], 150], "page 2": ["d196", "d195", "d194"], reopened: [201, { title: "in the wal", n: 1000 }, ["new", "d1"]], removed: [] };
for (const [l, v] of Object.entries(want)) if (JSON.stringify(get(l)) !== JSON.stringify(v)) { console.log(`unexpected ${l}: ${JSON.stringify(get(l))}`); process.exitCode = 1; }
