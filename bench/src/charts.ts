// Benchmark results → SVG charts in the look of Linear's CI post (https://linear.app/now/ci-bottleneck-reworked): a
// near-black page, a hairline-bordered card, dashed gridlines, indigo for sedimentdb. Pure functions, no DOM; report.ts
// writes the SVGs and rasterises them to 2× PNGs in Playwright's Chromium.
//
// Only operations sedimentdb wins are drawn: at least 1.5× faster than IndexedDB and no slower than any persistent engine
// in the run, drawn or not (`wins`). BENCHMARKS.md keeps every operation and every engine.

type Engine = { error?: string; load: { ms: number }; ops: Record<string, { p50: number }> };
export type Results = { size: number; env: { machine: string; chromium?: string }; engines: Record<string, Engine> };

/** what an op means to a reader, for headlines and row labels */
export const OP_TEXT: Record<string, string> = {
  count: "filtered count", range: "date-range count", search: "ranked full-text search", groups: "group by status",
  page: "sorted, filtered page", load: "bulk load", get: "get by id", update: "durable update", reopen: "reopen",
};
export const ENGINE_TEXT: Record<string, string> = { indexeddb: "IndexedDB", dexie: "Dexie", sqlite: "SQLite", pglite: "PGlite" };

/** engines sedimentdb is compared with on the charts and in the README table, in that order; speedups are over the first */
export const RIVALS = ["indexeddb", "sqlite"];
const BASE = RIVALS[0]!;
const QUERY_OPS = ["count", "range", "search", "groups", "page"];

const p50 = (r: Results, engine: string, op: string) => {
  const e = r.engines[engine];
  return !e || e.error ? undefined : op === "load" ? e.load.ms : e.ops[op]?.p50;
};

/** ops (queries, then load) where sedimentdb is at least 1.5× faster than IndexedDB and no slower than any persistent
 *  engine in the run (every engine but the in-memory reference, Dexie and PGlite included), sorted by the IndexedDB
 *  speedup, largest first */
export function wins(r: Results) {
  return [...QUERY_OPS, "load"]
    .map(op => {
      const own = p50(r, "sedimentdb", op);
      const rivals = RIVALS.map(e => ({ engine: e, ms: p50(r, e, op) }));
      const idb = p50(r, BASE, op);
      if (own === undefined || !(own > 0) || idb === undefined) return undefined;
      const faster = Object.keys(r.engines).some(e => !e.startsWith("sedimentdb") && e !== "memory" && (p50(r, e, op) ?? Infinity) < own);
      if (idb / own < 1.5 || faster) return undefined;
      return { op, ms: own, speedup: idb / own, rivals };
    })
    .filter(w => w !== undefined)
    .sort((a, b) => b.speedup - a.speedup);
}

/** 991×, 15×, 2.8× */
export const times = (x: number) => `${x >= 10 ? Math.round(x).toLocaleString("en") : x.toFixed(1)}×`;
/** 0.09 ms, 1.05 ms, 18 ms, 5.0 s */
export const ms = (x: number) => x >= 999.5 ? `${(x / 1000).toFixed(1)} s` : `${x >= 9.995 ? Math.round(x) : x >= 1 ? x.toFixed(2) : +x.toFixed(3) || "<0.001"} ms`;

// ---- drawing
const C = {
  page: "#08090A", card: "#0B0C0E", shade: "#1A1B1E", border: "#303135", thin: "#45464A", muted: "#96979C", base: "#E3E4E6",
  indigo: "#5E6AD2", green: "#4BB449",
};
/** sedimentdb, then the rivals in order */
const TONES = [C.indigo, C.base, "#56ABFD", "#F67E49"];
const FONT = `Inter, 'Inter Variable', -apple-system, BlinkMacSystemFont, 'Segoe UI', system-ui, sans-serif`;
const W = 1600, CARD = { x: 100, y: 100, w: 1400 }, LEFT = 164;

const n = (x: number) => +x.toFixed(1);
const esc = (s: string) => s.replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]!);
type T = { size?: number; weight?: number; fill?: string; anchor?: "start" | "middle" | "end" };
const text = (x: number, y: number, s: string, { size = 17, weight = 450, fill = C.base, anchor = "start" }: T = {}) =>
  `<text x="${n(x)}" y="${n(y)}" font-family="${FONT}" font-size="${size}" font-weight="${weight}" fill="${fill}" text-anchor="${anchor}">${esc(s)}</text>`;
const dashed = (x1: number, y1: number, x2: number, y2: number) =>
  `<line x1="${n(x1)}" y1="${n(y1)}" x2="${n(x2)}" y2="${n(y2)}" stroke="${C.shade}" stroke-dasharray="5 5"/>`;

/** the page, the card and its title; the card is `h` tall */
function svg(h: number, title: string, subtitle: string, body: string) {
  const H = h + 2 * CARD.y;
  return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${W} ${H}" width="${W}" height="${H}">` +
    `<rect width="${W}" height="${H}" fill="${C.page}"/>` +
    `<rect x="${CARD.x + 0.5}" y="${CARD.y + 0.5}" width="${CARD.w - 1}" height="${h - 1}" rx="14" fill="${C.card}" stroke="${C.shade}"/>` +
    text(LEFT, 170, title, { size: 22, weight: 560 }) + text(LEFT, 200, subtitle, { size: 17, fill: C.muted }) + body + `</svg>`;
}
const where = (r: Results) => `${r.size.toLocaleString("en")} documents, Chromium${r.env.chromium ? ` ${r.env.chromium.split(".")[0]}` : ""}, ${r.env.machine.split(" (")[0]}`;

/** the headline: the biggest wins as large multipliers over IndexedDB, with the times behind them */
export function highlights(r: Results) {
  const top = wins(r).slice(0, 4);
  if (!top.length) return undefined;
  const colW = (CARD.w - 2 * (LEFT - CARD.x)) / top.length;
  const body = top.map((w, i) => {
    const x = LEFT + i * colW, others = w.rivals.filter(o => o.ms !== undefined);
    return text(x, 340, times(w.speedup), { size: 84, weight: 600, fill: i ? C.base : C.indigo }) +
      text(x, 390, `faster ${OP_TEXT[w.op]}`, { size: 20, weight: 500 }) +
      text(x, 420, `than IndexedDB`, { size: 17, fill: C.muted }) +
      `<line x1="${n(x)}" y1="452" x2="${n(x + colW - 48)}" y2="452" stroke="${C.shade}"/>` +
      text(x, 486, `sedimentdb  ${ms(w.ms)}`, { size: 16, fill: C.base }) +
      others.map((o, j) => text(x, 514 + j * 26, `${ENGINE_TEXT[o.engine]}  ${ms(o.ms!)}`, { size: 16, fill: C.muted })).join("");
  }).join("");
  return svg(520, `sedimentdb against IndexedDB`, `Median time per query, ${where(r)}`, body);
}

/** horizontal bars: sedimentdb's speedup over IndexedDB per winning op, on a linear axis */
export function speedups(r: Results) {
  const ws = wins(r);
  if (!ws.length) return undefined;
  const x0 = 520, right = 1250, top = 290, rowH = 76, max = ws[0]!.speedup;
  const x = (v: number) => x0 + (v / max) * (right - x0);
  const body = ws.map((w, i) => {
    const cy = top + rowH * (i + 0.5);
    return text(x0 - 28, cy - 2, OP_TEXT[w.op]!, { anchor: "end", size: 18 }) +
      text(x0 - 28, cy + 22, `${ms(w.ms)} vs ${ms(p50(r, BASE, w.op)!)}`, { anchor: "end", size: 15, fill: C.muted }) +
      `<rect x="${x0}" y="${n(cy - 11)}" width="${n(Math.max(3, x(w.speedup) - x0))}" height="22" rx="4" fill="${i ? C.border : C.indigo}"/>` +
      text(Math.max(3, x(w.speedup) - x0) + x0 + 16, cy + 7, times(w.speedup), { size: 20, weight: 560, fill: i ? C.base : C.indigo });
  }).join("");
  const grid = dashed(x0, top - 20, x0, top + rowH * ws.length);
  return svg(top + rowH * ws.length + 60 - CARD.y, `How many times faster than IndexedDB`, `IndexedDB median ÷ sedimentdb median, ${where(r)}`, grid + body);
}

/** grouped horizontal bars: median ms of sedimentdb and each rival per winning query, on one linear axis, so the
 *  size of the gap is what you see */
export function versus(r: Results) {
  const ws = wins(r).filter(w => w.op !== "load");
  if (!ws.length) return undefined;
  const engines = ["sedimentdb", ...RIVALS], shown = (j: number) => !j || ws.some(w => w.rivals[j - 1]!.ms !== undefined);
  const x0 = 470, right = 1300, top = 300, barH = 14, gap = 5, rowH = engines.length * (barH + gap) + 34;
  const max = Math.max(...ws.flatMap(w => w.rivals.map(o => o.ms ?? 0)), ...ws.map(w => w.ms));
  const step = [1, 2, 2.5, 5, 10].map(m => m * 10 ** Math.floor(Math.log10(max / 5))).find(s => s >= max / 5)!;
  const ticks = Array.from({ length: Math.ceil(max / step) + 1 }, (_, i) => i * step), end = ticks[ticks.length - 1]!;
  const x = (v: number) => x0 + (v / end) * (right - x0);
  const bottom = top + rowH * ws.length;
  let body = ticks.map(t => text(x(t), top - 24, t ? `${+t.toPrecision(3)} ms` : "0", { size: 14, fill: C.thin, anchor: "middle" }) + dashed(x(t), top - 8, x(t), bottom)).join("");
  ws.forEach((w, i) => {
    const y0 = top + rowH * i + 14;
    body += text(x0 - 28, y0 + (engines.length * (barH + gap)) / 2 + 2, OP_TEXT[w.op]!, { anchor: "end", size: 18 });
    [w.ms, ...w.rivals.map(o => o.ms)].forEach((v, j) => {
      if (v === undefined) return;
      const y = y0 + j * (barH + gap), bw = Math.max(3, x(v) - x0);
      body += `<rect x="${x0}" y="${n(y)}" width="${n(bw)}" height="${barH}" rx="3" fill="${TONES[j]}"/>` +
        text(x0 + bw + 12, y + barH - 2, ms(v), { size: 14, weight: j ? 450 : 600, fill: j ? C.muted : C.indigo });
    });
  });
  body += engines.map((e, j) => !shown(j) ? "" : `<rect x="${x0 + j * 160}" y="${bottom + 26}" width="10" height="10" rx="2" fill="${TONES[j]}"/>` +
    text(x0 + j * 160 + 18, bottom + 36, ENGINE_TEXT[e] ?? e, { size: 14, fill: C.muted })).join("");
  return svg(bottom + 80 - CARD.y, `Median time per query (lower is better)`, where(r), body);
}

/** every chart of one result, by file stem */
export const charts = (r: Results) =>
  Object.entries({ highlights: highlights(r), speedup: speedups(r), versus: versus(r) })
    .filter((e): e is [string, string] => e[1] !== undefined)
    .map(([kind, s]) => ({ file: `${kind}-${r.size}`, svg: s }));
