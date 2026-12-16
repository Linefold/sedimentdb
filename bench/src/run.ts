// npm run bench / bench:smoke: bundle the page, serve it, and run every engine in headless Chromium, each in a fresh
// browser profile (fresh storage). Phases per engine: load → reopen (new page loads on the same storage) → run.
// Answers are compared with the in-memory reference; a mismatch prints a diff and fails the run.
//   BENCH_SIZE (default 10000)  BENCH_ENGINES=a,b (default all)  BENCH_REOPENS (default 5)  BENCH_SMOKE=1
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import http from "node:http";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import * as esbuild from "esbuild";
import { chromium } from "playwright";

const bench = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const ALL = ["memory", "sedimentdb", "sedimentdb-relaxed", "indexeddb", "dexie", "sqlite", "pglite"];
const smoke = process.env.BENCH_SMOKE === "1";
const size = smoke ? 1000 : Number(process.env.BENCH_SIZE ?? 10000);
const engines = process.env.BENCH_ENGINES ? process.env.BENCH_ENGINES.split(",") : ALL;
const reopens = smoke ? 1 : Number(process.env.BENCH_REOPENS ?? 5);
for (const e of engines) if (!ALL.includes(e)) throw new Error(`Unknown engine ${e}; known: ${ALL.join(", ")}`);
if (!Number.isSafeInteger(size) || size < 1000) throw new Error("BENCH_SIZE must be an integer ≥ 1000");

// ---- bundle: our code is bundled; libraries that fetch their own wasm/workers next to themselves stay external and
// are served from node_modules as published.
const EXTERNAL: Record<string, string> = {
  sedimentdb: "/node_modules/sedimentdb/dist/index.js",
  "@sqlite.org/sqlite-wasm": "/node_modules/@sqlite.org/sqlite-wasm/dist/index.mjs",
  "@electric-sql/pglite": "/node_modules/@electric-sql/pglite/dist/index.js",
  "@electric-sql/pglite/worker": "/node_modules/@electric-sql/pglite/dist/worker/index.js",
};
await esbuild.build({
  entryPoints: [{ in: "src/page.ts", out: "page" }, { in: "src/engines/sqlite-worker.ts", out: "sqlite-worker" }, { in: "src/engines/pglite-worker.ts", out: "pglite-worker" }],
  absWorkingDir: bench, outdir: "dist", bundle: true, splitting: true, format: "esm", target: "es2022", logLevel: "warning",
  plugins: [{ name: "external-urls", setup(b) { b.onResolve({ filter: /^(sedimentdb|@sqlite\.org\/sqlite-wasm|@electric-sql\/pglite(\/worker)?)$/ }, a => ({ path: EXTERNAL[a.path]!, external: true })); } }],
});

// ---- static server (cross-origin isolated, for 5 µs timer resolution)
const TYPES: Record<string, string> = { ".js": "text/javascript", ".mjs": "text/javascript", ".html": "text/html", ".wasm": "application/wasm", ".data": "application/octet-stream", ".json": "application/json" };
const server = http.createServer((req, res) => {
  let rel = decodeURIComponent(new URL(req.url!, "http://x").pathname);
  if (rel === "/") rel = "/page.html";
  const file = path.join(bench, rel);
  if (!file.startsWith(bench + path.sep) || !/^\/(page\.html|dist\/|node_modules\/)/.test(rel) || !fs.existsSync(file) || fs.statSync(file).isDirectory()) { res.writeHead(404).end(); return; }
  res.writeHead(200, { "content-type": TYPES[path.extname(file)] ?? "application/octet-stream", "cross-origin-opener-policy": "same-origin", "cross-origin-embedder-policy": "require-corp", "cache-control": "no-cache" });
  fs.createReadStream(file).pipe(res);
}).listen(0, "127.0.0.1");
await new Promise(r => server.once("listening", r));
const origin = `http://127.0.0.1:${(server.address() as { port: number }).port}`;

// ---- run
type Out = { timings: Record<string, number[]>; answers: Record<string, unknown[]>; params: Record<string, unknown[]> };
const raw: Record<string, Out | { error: string }> = {};
let chromiumVersion = "";
for (const name of engines) {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), `bench-${name}-`));
  const ctx = await chromium.launchPersistentContext(dir, { headless: true });
  const page = ctx.pages()[0] ?? await ctx.newPage();
  chromiumVersion ||= ctx.browser()?.version() ?? (await page.evaluate(() => navigator.userAgent)).match(/Chrome\/([\d.]+)/)?.[1] ?? "";
  page.on("pageerror", e => console.error(`  [${name}] page error: ${e.message}`));
  page.on("console", m => { if (m.type() === "error") console.error(`  [${name}] ${m.text()}`); });
  const phase = async (ph: string): Promise<Out> => {
    await page.goto(`${origin}/?engine=${name}&size=${size}&phase=${ph}${smoke ? "&smoke=1" : ""}`, { timeout: 0 });
    return page.evaluate("window.__bench") as Promise<Out>;
  };
  const t0 = Date.now();
  try {
    if (name === "memory") raw[name] = await phase("all");
    else {
      const load = await phase("load"), re: Out[] = [];
      for (let i = 0; i <= reopens; i++) re.push(await phase("reopen")); // the first one is the warm-up
      const run = await phase("run");
      raw[name] = {
        timings: { ...load.timings, reopen: re.slice(1).flatMap(r => r.timings.reopen!), ...run.timings },
        answers: { ...load.answers, reopen: re[0]!.answers.reopen!, ...run.answers },
        params: { ...load.params, reopen: re[0]!.params.reopen!, ...run.params },
      };
    }
    console.log(`${name}: done in ${((Date.now() - t0) / 1000).toFixed(1)} s`);
  } catch (e) {
    raw[name] = { error: String((e as Error).message ?? e).split("\n").slice(0, 6).join("\n") };
    console.error(`${name}: FAILED\n${(raw[name] as { error: string }).error}`);
  } finally {
    await ctx.close();
    fs.rmSync(dir, { recursive: true, force: true });
  }
}
server.close();

// ---- stats
const stat = (ms: number[]) => {
  const s = [...ms].sort((a, b) => a - b), q = (p: number) => s[Math.max(0, Math.ceil(p * s.length) - 1)]!;
  const mean = s.reduce((a, b) => a + b, 0) / s.length;
  return { n: s.length, p50: q(0.5), p95: q(0.95), mean, opsPerSec: 1000 / mean };
};
const OPS = ["reopen", "get", "page", "count", "groups", "search", "range", "update"];
const results: Record<string, unknown> = {};
for (const [name, r] of Object.entries(raw)) {
  if ("error" in r) { results[name] = { error: r.error }; continue; }
  const ops: Record<string, unknown> = {};
  for (const op of OPS) if (r.timings[op]?.length) ops[op] = stat(r.timings[op]!);
  results[name] = { load: { ms: r.timings.load![0], docsPerSec: size / (r.timings.load![0]! / 1000), batchP50: stat(r.timings.loadBatch!).p50 }, ops };
}

// ---- correctness: every engine against the reference (memory, else the first engine that ran)
const ref = engines.find(e => raw[e] && !("error" in raw[e]!));
const mismatches: { engine: string; op: string; index: number; params: unknown; expected: unknown; got: unknown }[] = [];
const failed: string[] = [];
const clip = (v: unknown) => { const s = JSON.stringify(v); return s && s.length > 400 ? s.slice(0, 400) + "…" : s; };
for (const name of engines) {
  const r = raw[name]!;
  if ("error" in r) { failed.push(name); continue; }
  if (name === ref) continue;
  const want = raw[ref!] as Out;
  for (const [op, exp] of Object.entries(want.answers)) {
    const got = r.answers[op] ?? [];
    let shown = 0;
    for (let i = 0; i < Math.max(exp.length, got.length); i++) {
      if (JSON.stringify(exp[i]) === JSON.stringify(got[i])) continue;
      if (shown++ < 3) mismatches.push({ engine: name, op, index: i, params: want.params[op]?.[i], expected: exp[i], got: got[i] });
    }
  }
}
const correctness = { reference: ref, ok: mismatches.length === 0 && failed.length === 0, failedEngines: failed, mismatches };

// ---- environment
const pkg = (p: string) => JSON.parse(fs.readFileSync(path.join(bench, "node_modules", p, "package.json"), "utf8")).version;
const git = (...a: string[]) => { try { return execFileSync("git", a, { cwd: bench, encoding: "utf8" }).trim(); } catch { return ""; } };
const env = {
  date: new Date().toISOString(),
  machine: `${os.cpus()[0]?.model ?? "?"} (${os.cpus().length} cores), ${Math.round(os.totalmem() / 2 ** 30)} GB`,
  os: `${os.type()} ${os.release()} ${os.arch()}`, node: process.version, chromium: chromiumVersion, headless: true,
  commit: git("rev-parse", "--short", "HEAD") + (git("status", "--porcelain", "--", "../packages", "../crates") ? "+dirty" : ""),
  versions: { sedimentdb: pkg("sedimentdb"), dexie: pkg("dexie"), "@sqlite.org/sqlite-wasm": pkg("@sqlite.org/sqlite-wasm"), "@electric-sql/pglite": pkg("@electric-sql/pglite"), playwright: pkg("playwright") },
};
const doc = { size, smoke, reopens, iterations: smoke ? { warm: 2, reads: 10, gets: 20, updates: 20 } : { warm: 10, reads: 50, gets: 500, updates: 200 }, env, engines: results, correctness };

fs.mkdirSync(path.join(bench, "results"), { recursive: true });
if (smoke) fs.writeFileSync(path.join(bench, "results/smoke.json"), JSON.stringify(doc, null, 1));
else {
  fs.writeFileSync(path.join(bench, "results/latest.json"), JSON.stringify(doc, null, 1));
  fs.writeFileSync(path.join(bench, `results/${size}-${env.date.slice(0, 19).replaceAll(":", "")}.json`), JSON.stringify(doc, null, 1));
}

// ---- report
const f = (x: number) => (x >= 100 ? x.toFixed(0) : x >= 10 ? x.toFixed(1) : x.toFixed(2));
console.log(`\n${size.toLocaleString("en")} documents, p50 ms (load: total ms)`);
const ok = Object.entries(results).filter(([, r]) => !(r as { error?: string }).error) as [string, any][];
console.log(["op".padEnd(8), ...ok.map(([n]) => n.padStart(19))].join(""));
console.log(["load".padEnd(8), ...ok.map(([, r]) => f(r.load.ms).padStart(19))].join(""));
for (const op of OPS) console.log([op.padEnd(8), ...ok.map(([, r]) => (r.ops[op] ? f(r.ops[op].p50) : "—").padStart(19))].join(""));
if (correctness.ok) console.log(`\ncorrectness: every engine agrees with ${ref}`);
else {
  console.error(`\ncorrectness: FAILED${failed.length ? ` (engines that did not finish: ${failed.join(", ")})` : ""}`);
  for (const m of mismatches) console.error(`  ${m.engine} ${m.op}[${m.index}] ${clip(m.params)}\n    expected ${clip(m.expected)}\n    got      ${clip(m.got)}`);
  process.exitCode = 1;
}
