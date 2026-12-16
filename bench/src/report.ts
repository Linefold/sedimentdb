// npm run bench:check    results/latest.json against bench/baseline.json: exit 1 on a correctness failure, or when an
//                        op's speedup of sedimentdb over IndexedDB (same run) falls below 0.7 × its baseline speedup.
// npm run bench:approve [-- files…]   write those results (default: the newest results/<size>-*.json of every size) into
//                        bench/baseline.json, and regenerate ../BENCHMARKS.md, charts/ and the README's performance block.
// npm run bench:charts   regenerate charts/ and the README's performance block from bench/baseline.json alone.
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { chromium } from "playwright";
import { charts, ENGINE_TEXT, ms, OP_TEXT, RIVALS, times, wins } from "./charts.ts";

const bench = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const OPS = ["load", "reopen", "get", "page", "count", "groups", "search", "range", "update"];
const GATED = ["sedimentdb", "sedimentdb-relaxed"], TOLERANCE = 0.7;
const ENGINE_ORDER = ["sedimentdb", "sedimentdb-relaxed", "indexeddb", "dexie", "sqlite", "pglite", "memory"];
type Stat = { n: number; p50: number; p95: number; mean: number; opsPerSec: number };
type Engine = { error?: string; load: { ms: number; docsPerSec: number; batchP50: number }; ops: Record<string, Stat> };
type Results = { size: number; smoke: boolean; reopens: number; iterations: Record<string, number>; env: any; engines: Record<string, Engine>; correctness: { ok: boolean; reference: string; failedEngines: string[]; mismatches: any[] } };
const read = (f: string) => JSON.parse(fs.readFileSync(f, "utf8"));
const baselineFile = path.join(bench, "baseline.json");

/** p50 of an op (load: total ms). */
const p50 = (e: Engine | undefined, op: string) => (!e || e.error ? undefined : op === "load" ? e.load.ms : e.ops[op]?.p50);
const speedup = (r: Results, engine: string, op: string) => { const a = p50(r.engines.indexeddb, op), b = p50(r.engines[engine], op); return a !== undefined && b !== undefined && b > 0 ? a / b : undefined; };


function check() {
  const r: Results = read(path.join(bench, "results/latest.json"));
  let bad = false;
  if (!r.correctness.ok) {
    bad = true;
    console.error(`correctness: FAILED${r.correctness.failedEngines.length ? `, did not finish: ${r.correctness.failedEngines.join(", ")}` : ""}`);
    for (const m of r.correctness.mismatches) console.error(`  ${m.engine} ${m.op}[${m.index}] ${JSON.stringify(m.params)}\n    expected ${JSON.stringify(m.expected)}\n    got      ${JSON.stringify(m.got)}`);
  } else console.log(`correctness: every engine agrees with ${r.correctness.reference}`);
  const base: Results | undefined = fs.existsSync(baselineFile) ? read(baselineFile).sizes?.[r.size] : undefined;
  if (!base) console.log(`no baseline for ${r.size} documents: speedups not checked`);
  else {
    console.log(`speedup vs IndexedDB (p50), ${r.size.toLocaleString("en")} documents: now / baseline (fails below ${TOLERANCE} × baseline)`);
    for (const engine of GATED) for (const op of OPS) {
      const was = speedup(base, engine, op), now = speedup(r, engine, op);
      if (was === undefined) continue;
      const fail = now === undefined || now < was * TOLERANCE;
      bad ||= fail;
      console.log(`  ${fail ? "FAIL" : "ok  "} ${engine.padEnd(19)} ${op.padEnd(7)} ${now === undefined ? "missing" : now.toFixed(2) + "×"} / ${was.toFixed(2)}×`);
    }
  }
  if (bad) process.exit(1);
}

async function approve(args: string[]) {
  const dir = path.join(bench, "results");
  if (!args.length) {
    const newest = new Map<string, string>();
    for (const f of fs.readdirSync(dir).filter(f => /^\d+-\d{4}-.*\.json$/.test(f)).sort()) newest.set(f.split("-")[0]!, path.join(dir, f));
    args = [...newest.values()];
  }
  if (!args.length) { console.error("no results to approve: run npm run bench first"); process.exit(1); }
  const baseline = fs.existsSync(baselineFile) ? read(baselineFile) : { sizes: {} };
  for (const f of args) {
    const r: Results = read(path.resolve(f));
    if (r.smoke) { console.error(`${f}: a smoke run cannot be a baseline`); process.exit(1); }
    if (!r.correctness.ok) { console.error(`${f}: its answers disagree across engines; fix that first (npm run bench:check)`); process.exit(1); }
    baseline.sizes[r.size] = r;
    console.log(`approved ${path.relative(process.cwd(), path.resolve(f))} as the ${r.size}-document baseline`);
  }
  fs.writeFileSync(baselineFile, JSON.stringify(baseline, null, 1) + "\n");
  const all: Results[] = Object.values(baseline.sizes as Record<string, Results>).sort((a, b) => a.size - b.size);
  fs.writeFileSync(path.join(bench, "../BENCHMARKS.md"), markdown(all));
  await renderCharts(all);
  console.log("wrote bench/baseline.json, BENCHMARKS.md, bench/charts/, the README's performance block");
}

/** charts/p50-<size>.svg (every op, for BENCHMARKS.md), the Linear-style SVG + 2× PNG charts of charts.ts, and the
 *  README block between the bench markers, from the largest size */
async function renderCharts(all: Results[] = Object.values(read(baselineFile).sizes as Record<string, Results>).sort((a, b) => a.size - b.size)) {
  const dir = path.join(bench, "charts");
  fs.mkdirSync(dir, { recursive: true });
  // a chart or a size that is no longer drawn must not linger (or stay linked from the README)
  for (const f of fs.readdirSync(dir)) if (/^(highlights|speedup|versus)-\d+\.(svg|png)$/.test(f)) fs.rmSync(path.join(dir, f));
  const drawn = new Set<string>(), browser = await chromium.launch();
  try {
    for (const r of all) {
      fs.writeFileSync(path.join(dir, `p50-${r.size}.svg`), chart(r));
      for (const c of charts(r)) {
        const [, w, h] = c.svg.match(/viewBox="0 0 (\d+) (\d+)"/)!;
        const page = await browser.newPage({ viewport: { width: +w!, height: +h! }, deviceScaleFactor: 2 });
        await page.setContent(`<!doctype html><style>html,body{margin:0}svg{display:block}</style>${c.svg}`);
        await page.evaluate(() => document.fonts.ready);
        const png = await page.screenshot({ type: "png" });
        await page.close();
        fs.writeFileSync(path.join(dir, `${c.file}.svg`), c.svg);
        fs.writeFileSync(path.join(dir, `${c.file}.png`), png);
        drawn.add(c.file);
      }
    }
  } finally { await browser.close(); }
  if (!all.length) return;
  const readme = path.join(bench, "../README.md"), text = fs.readFileSync(readme, "utf8");
  const START = "<!-- bench:start (generated by npm run bench:charts) -->", END = "<!-- bench:end -->";
  const a = text.indexOf(START), b = text.indexOf(END);
  if (a < 0 || b < a) { console.error(`README.md has no ${START} … ${END} block: left as it is`); return; }
  fs.writeFileSync(readme, text.slice(0, a + START.length) + "\n" + readmeBlock(all[all.length - 1]!, drawn) + "\n" + text.slice(b));
}

/** the README's performance table: only the operations sedimentdb wins (charts.ts `wins`), with the multipliers */
function readmeBlock(r: Results, drawn: Set<string>) {
  const ws = wins(r), n = r.size.toLocaleString("en"), rival = (e: string) => ENGINE_TEXT[e] ?? e;
  const img = (kind: string, alt: string) => drawn.has(`${kind}-${r.size}`) ? [`![${alt}](bench/charts/${kind}-${r.size}.png)`, ``] : [];
  return [
    `Medians at ${n} issue-tracker documents in ${r.env.chromium ? `Chromium ${r.env.chromium.split(".")[0]}` : "Chromium"} (${r.env.machine.split(" (")[0]}), from the benchmark suite in [\`bench/\`](bench/):`,
    ``,
    ...img("highlights", `sedimentdb against IndexedDB: the largest speedups at ${n} documents`),
    ...(ws.length ? [
      `| operation | sedimentdb | ${RIVALS.map(rival).join(" | ")} | ${RIVALS.map(e => `vs ${rival(e)}`).join(" | ")} |`,
      `|---|--:|${RIVALS.map(() => "--:|--:").join("|")}|`,
      ...ws.map(w => `| ${OP_TEXT[w.op]} | **${ms(w.ms)}** | ${w.rivals.map(o => o.ms === undefined ? "—" : ms(o.ms)).join(" | ")} | ${w.rivals.map((o, i) => o.ms === undefined ? "—" : i ? times(o.ms / w.ms) : `**${times(o.ms / w.ms)}**`).join(" | ")} |`),
      ``,
    ] : [`No operation in this run is a clear win; see [BENCHMARKS.md](BENCHMARKS.md).`, ``]),
    ...img("versus", `Median time per query: sedimentdb, ${RIVALS.map(rival).join(" and ")} at ${n} documents`),
    ...img("speedup", `How many times faster than IndexedDB, per operation`),
  ].join("\n").trimEnd();
}

// ---- BENCHMARKS.md
const fmt = (x: number | undefined) => x === undefined ? "—" : x >= 1000 ? Math.round(x).toLocaleString("en") : x >= 100 ? x.toFixed(0) : x >= 10 ? x.toFixed(1) : x >= 0.01 ? x.toFixed(2) : "<0.01";
const fx = (x: number | undefined) => x === undefined ? "—" : `${x >= 10 ? x.toFixed(0) : x >= 1 ? x.toFixed(1) : x.toPrecision(2)}×`;
const engines = (r: Results) => ENGINE_ORDER.filter(e => r.engines[e]);
const LABEL: Record<string, string> = { load: "load (total)", reopen: "reopen", get: "get", page: "page", count: "count", groups: "groups", search: "search", range: "range", update: "update" };

function markdown(all: Results[]): string {
  const env = all[all.length - 1]!.env;
  const out: string[] = [];
  out.push(`# Benchmarks

sedimentdb against raw IndexedDB, Dexie, SQLite (wasm, OPFS) and PGlite (Postgres in wasm, OPFS) in headless Chromium,
on an issue-tracker dataset. Generated by \`npm run bench:approve\` from \`bench/baseline.json\`; see
[bench/README.md](bench/README.md) to run them yourself. Lower is better; every number is a median (p50) in milliseconds
unless it says otherwise. **Your numbers will differ**: hardware, browser version and storage all move them. Compare
engines within one table, not across machines.

Every run is also a test: the answers of every engine are compared with an in-memory reference, and the run fails on
any difference.
`);
  for (const r of all) {
    const es = engines(r), n = r.size.toLocaleString("en");
    out.push(`## ${n} documents\n\nRun ${r.env.date.slice(0, 10)}, ${r.env.chromium ? `Chromium ${r.env.chromium}` : "Chromium"} (headless), ${r.env.machine}.\n`);
    out.push(`### Median time per operation (ms)\n`);
    out.push(`| op | ${es.join(" | ")} |`, `|---|${es.map(() => "--:").join("|")}|`);
    for (const op of OPS) out.push(`| ${LABEL[op]} | ${es.map(e => r.engines[e]!.error ? "failed" : e === "memory" && op === "reopen" ? "n/a" : fmt(p50(r.engines[e], op))).join(" | ")} |`);
    out.push(`| load (docs/s) | ${es.map(e => r.engines[e]!.error ? "failed" : Math.round(r.engines[e]!.load.docsPerSec).toLocaleString("en")).join(" | ")} |`);
    out.push(`\n![p50 per operation, ${n} documents, log scale](bench/charts/p50-${r.size}.svg)\n`);
    const others = es.filter(e => e !== "indexeddb" && e !== "memory");
    out.push(`### Speedup over raw IndexedDB (IndexedDB p50 ÷ engine p50; above 1× is faster)\n`);
    out.push(`| op | ${others.join(" | ")} |`, `|---|${others.map(() => "--:").join("|")}|`);
    for (const op of OPS) out.push(`| ${LABEL[op]} | ${others.map(e => fx(speedup(r, e, op))).join(" | ")} |`);
    out.push(`\n<details><summary>p50 / p95 / mean (ms) and operations per second</summary>\n`);
    out.push(`| engine | op | n | p50 | p95 | mean | ops/s |`, `|---|---|--:|--:|--:|--:|--:|`);
    for (const e of es) {
      const x = r.engines[e]!;
      if (x.error) { out.push(`| ${e} | failed: ${x.error.split("\n")[0]} | | | | | |`); continue; }
      out.push(`| ${e} | load | 1 | ${fmt(x.load.ms)} total | batch of 1,000: ${fmt(x.load.batchP50)} | | ${Math.round(x.load.docsPerSec).toLocaleString("en")} docs/s |`);
      for (const op of OPS.slice(1)) { const s = x.ops[op]; if (s) out.push(`| ${e} | ${op} | ${s.n} | ${fmt(s.p50)} | ${fmt(s.p95)} | ${fmt(s.mean)} | ${Math.round(s.opsPerSec).toLocaleString("en")} |`); }
    }
    out.push(`\n</details>\n`);
  }
  out.push(`## What each operation does

The dataset (\`bench/src/dataset.ts\`) is deterministic: issues with a uuid id, a 4–9 word title, a 20–80 word description,
one of 8 teams (skewed), 6 statuses, a priority, an assignee, 0–3 of 20 labels, timestamps over three years. Queries
draw their parameters from a seeded generator, so every engine answers the same questions.

| op | what is timed | checked across engines |
|---|---|---|
| load | all documents inserted in batches of 1,000, each batch committed before the next | count = n |
| reopen | a new page load on the same storage: import the adapter, open the database, first \`page\` query | same ids |
| get | one document by id (${all[0]!.iterations.gets} random ids, one call each) | same documents |
| page | team = ? AND status IN (?, ?) ORDER BY updatedAt DESC, id ASC LIMIT 50 | same ids, same order |
| count | team = ? AND labels contains ? | same number |
| groups | COUNT(*) GROUP BY status WHERE team = ? | same counts |
| search | titles containing every word of a two-word query; the top 20 by the engine's relevance | same match count |
| range | COUNT WHERE updatedAt in [from, from + 7…66 days) | same number |
| update | one document's status and updatedAt, awaited until committed (${all[0]!.iterations.updates} in a row) | same final documents |

## Methodology

- **Browser**: Playwright's headless Chromium. Each engine gets a fresh browser profile on disk (so fresh, persistent
  storage, not an in-memory incognito profile) and one tab. The page is cross-origin isolated (COOP/COEP), which gives
  \`performance.now()\` 5 µs resolution.
- **Timing**: on the main thread, from the call to the result in hand, so worker round trips and result decoding count.
  Each read op runs ${all[0]!.iterations.warm} warm-up calls (untimed), then ${all[0]!.iterations.reads} timed calls with different parameters; \`get\` and \`update\`
  run their warm-ups and then ${all[0]!.iterations.gets} and ${all[0]!.iterations.updates} timed calls. \`reopen\` is timed over ${all[0]!.reopens} page loads after one warm-up load. Reported:
  p50, p95, mean, operations per second (1000 / mean). Ops run one at a time, never concurrently.
- **Load** is one measurement (total ms for all batches).
- **Phases**: load (then close) → reopen × ${all[0]!.reopens + 1} → run (every read op, then the updates, then the checks). The in-memory
  reference keeps nothing across page loads, so it loads and runs in one page and has no \`reopen\`.

What each engine uses (each adapter is in \`bench/src/engines/\`; the fast paths are the ones each project documents):

| engine | storage, thread | load | queries | update |
|---|---|---|---|---|
| sedimentdb | OPFS, its own worker; \`durability: "strict"\` (default): a write resolves after the log is flushed | one \`write()\` of 1,000 upserts | keyword / sort / range indexes on team, status, updatedAt; labels as a multi-value keyword; text index on title (BM25) | an upsert of the whole document |
| sedimentdb-relaxed | as above, \`durability: "relaxed"\`: resolves once the log write is done, without the flush | same | same | same |
| indexeddb | IndexedDB, main thread API; transactions with \`durability: "default"\` | one readwrite transaction of \`put\`s per batch | indexes [team, status, updatedAt], team, labels (multiEntry), updatedAt, words of the title (multiEntry); counts on key ranges; \`getAllKeys\` intersections; \`getAllRecords\` (Chromium 141+) for pages | \`put\` of the document in its own transaction |
| dexie | IndexedDB through Dexie ${env.versions.dexie} | \`bulkPut\` | the same indexes (\`[team+status+updatedAt]\`, \`*labels\`, \`*words\`), \`where().between().reverse().limit()\`, \`primaryKeys()\`, \`count()\` | \`Table.update(id, changes)\` |
| sqlite | @sqlite.org/sqlite-wasm ${env.versions["@sqlite.org/sqlite-wasm"]} in a dedicated worker, OPFS through the \`opfs-sahpool\` VFS, default pragmas | prepared statements in one transaction per batch | B-tree indexes (team, status, updatedAt) and (updatedAt); a labels join table; FTS5 (unicode61) on title, ranked by \`rank\` | one autocommit \`UPDATE\` |
| pglite | @electric-sql/pglite ${env.versions["@electric-sql/pglite"]} through \`PGliteWorker\`, OPFS through the \`opfs-ahp\` file system (their fastest browser option) | one \`INSERT … SELECT FROM jsonb_populate_recordset($1)\` per batch | B-tree (team, status, "updatedAt"), ("updatedAt"); GIN on labels \`text[]\`; GIN on a stored \`tsvector\` ('simple' configuration), ranked by \`ts_rank\` | one \`UPDATE\` |
| memory | a JS \`Map\` on the main thread, full scans, no persistence | \`Map.set\` | scans | replace the object |

Timestamps are stored as ISO 8601 text everywhere (they sort correctly as text), so every engine compares the same values.

## Caveats

- **Durability differs.** sedimentdb strict flushes its log on every commit. IndexedDB with \`durability: "default"\`
  leaves the flush policy to the browser; SQLite through opfs-sahpool (default \`synchronous\`) and PGlite through
  opfs-ahp (no \`relaxedDurability\`) call \`flush()\` on their OPFS sync access handles at commit. sedimentdb-relaxed shows the cost of the flush. None of the numbers say a
  write survived a power cut on this machine.
- **Workers.** sedimentdb, SQLite and PGlite run in workers, so every call pays a \`postMessage\` round trip and a
  structured clone of its result; IndexedDB and Dexie run their API on the main thread (Chromium does the storage work
  in another process). The main thread stays free during a worker engine's work, which these numbers do not show.
- **Search relevance differs**: BM25 (sedimentdb), FTS5 \`rank\` (BM25 too), \`ts_rank\` (PGlite), and none for
  IndexedDB/Dexie (the first 20 matches in key order). Only the match count is checked, not the top 20.
- **reopen** includes loading each engine's code and wasm (from the HTTP cache), starting its worker, and whatever the
  engine reads back before it can answer (recovery, indexes held in memory). IndexedDB and Dexie start no worker and
  load no wasm.
- **The in-memory reference** is not a database: no copies, no persistence, no isolation. It is there as a floor and as
  the answer key.
- **Small numbers are noisy.** Medians under ~0.1 ms move by tens of percent between runs; the gate in \`bench:check\`
  allows 30%.
- One machine, one browser. Firefox and Safari implement OPFS and IndexedDB differently.

## Environment

| | |
|---|---|
${all.map(r => `| run (${r.size.toLocaleString("en")}) | ${r.env.date} |`).join("\n")}
| machine | ${env.machine} |
| OS | ${env.os} |
| browser | Chromium ${env.chromium} (Playwright ${env.versions.playwright}, headless) |
| Node.js | ${env.node} |
| sedimentdb | ${env.versions.sedimentdb} (commit ${env.commit}) |
| Dexie | ${env.versions.dexie} |
| @sqlite.org/sqlite-wasm | ${env.versions["@sqlite.org/sqlite-wasm"]} |
| @electric-sql/pglite | ${env.versions["@electric-sql/pglite"]} |
`);
  return out.join("\n");
}

// ---- charts: static SVG, horizontal grouped bars on a log scale, light and dark via prefers-color-scheme
const COLORS: Record<string, [string, string]> = {
  sedimentdb: ["#257de0", "#338ced"], "sedimentdb-relaxed": ["#00b894", "#00a888"], indexeddb: ["#f47230", "#e76624"],
  dexie: ["#f2a600", "#d28e05"], sqlite: ["#6a4ce2", "#9887ef"], pglite: ["#ee7fac", "#e24d8b"], memory: ["#8a8a8a", "#7a7a7a"],
};
const esc = (s: string) => s.replace(/[&<>]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;" })[c]!);

function chart(r: Results): string {
  const es = engines(r).filter(e => !r.engines[e]!.error);
  const ops = OPS.map(op => ({ op, bars: es.map(e => ({ e, v: e === "memory" && op === "reopen" ? undefined : p50(r.engines[e], op) })).filter(b => b.v !== undefined) as { e: string; v: number }[] }));
  const vals = ops.flatMap(o => o.bars.map(b => b.v));
  const lo = Math.pow(10, Math.floor(Math.log10(Math.max(0.001, Math.min(...vals.map(v => Math.max(v, 0.001))))))), hi = Math.pow(10, Math.ceil(Math.log10(Math.max(...vals))));
  const W = 760, L = 120, R = 70, plot = W - L - R, BAR = 11, GAP = 2, GROUP = 14, TOPY = 58;
  const x = (v: number) => L + (Math.log10(Math.max(v, lo)) - Math.log10(lo)) / (Math.log10(hi) - Math.log10(lo)) * plot;
  let y = TOPY;
  const body: string[] = [];
  for (const { op, bars } of ops) {
    const h = bars.length * (BAR + GAP) - GAP;
    body.push(`<text class="t" x="${L - 10}" y="${y + h / 2 + 4}" text-anchor="end" font-weight="600">${esc(LABEL[op]!)}</text>`);
    for (const b of bars) {
      const w = Math.max(2, x(b.v) - L);
      body.push(`<rect class="${b.e}" x="${L}" y="${y}" width="${w.toFixed(1)}" height="${BAR}" rx="2"><title>${esc(b.e)} ${esc(op)}: ${esc(fmt(b.v))} ms</title></rect>`);
      body.push(`<text class="s" x="${(L + w + 4).toFixed(1)}" y="${y + BAR - 2}">${esc(fmt(b.v))}</text>`);
      y += BAR + GAP;
    }
    y += GROUP;
  }
  const H = y + 26, ticks: string[] = [];
  for (let v = lo; v <= hi * 1.0001; v *= 10) {
    const tx = x(v).toFixed(1);
    ticks.push(`<line class="g" x1="${tx}" x2="${tx}" y1="${TOPY - 6}" y2="${y - GROUP + 4}"/><text class="s" x="${tx}" y="${y - GROUP + 18}" text-anchor="middle">${v >= 1 ? v.toLocaleString("en") : String(+v.toPrecision(1))}</text>`);
  }
  let lx = L;
  const legend = es.map(e => { const s = `<rect class="${e}" x="${lx}" y="30" width="10" height="10" rx="2"/><text class="t" x="${lx + 14}" y="39">${esc(e)}</text>`; lx += 24 + e.length * 6.6; return s; }).join("");
  const css = (i: 0 | 1) => es.map(e => `.${e}{fill:${COLORS[e]![i]}}`).join("");
  return `<svg xmlns="http://www.w3.org/2000/svg" width="${W}" height="${H}" viewBox="0 0 ${W} ${H}" font-family="-apple-system,BlinkMacSystemFont,'Segoe UI',Helvetica,Arial,sans-serif" font-size="11">
<style>.t{fill:#191919}.s{fill:#666}.g{stroke:#d0d0d0;stroke-width:1}${css(0)}
@media (prefers-color-scheme: dark){.t{fill:#efefef}.s{fill:#9c9c9c}.g{stroke:#3a3a3a}${css(1)}}</style>
<text class="t" x="${L}" y="18" font-size="13" font-weight="600">p50 per operation, ${r.size.toLocaleString("en")} documents (ms, log scale; lower is better)</text>
${legend}
${ticks.join("\n")}
${body.join("\n")}
<text class="s" x="${L + plot / 2}" y="${H - 4}" text-anchor="middle">milliseconds (log scale) · load = total for all documents</text>
</svg>
`;
}

const [cmd, ...files] = process.argv.slice(2);
if (cmd === "check") check();
else if (cmd === "approve") await approve(files);
else if (cmd === "charts") await renderCharts();
else { console.error("usage: report.ts check | approve [results files…] | charts"); process.exit(2); }
