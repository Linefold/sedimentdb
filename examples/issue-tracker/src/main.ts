// The issue tracker: 100,000 issues in sedimentdb, every interaction a local query, timed on the main thread from the
// call to the result in hand (rendering excluded). The same interactions can run on plain IndexedDB for comparison.
import { configure } from "sedimentdb";
import { issues, LABELS, STATUSES, TEAMS, type Issue } from "../../../bench/src/dataset.ts";
import { words, type Engine, type Filters, type Row, type Sort } from "./engine.ts";
import { Sediment } from "./sediment.ts";
import { Idb } from "./idb.ts";

const N = 100_000, BATCH = 2_000, PAGE = 100, ROW = 36;
const STATUS_NAME: Record<string, string> = { backlog: "Backlog", todo: "Todo", in_progress: "In progress", in_review: "In review", done: "Done", canceled: "Canceled" };
const PRIORITY_NAME = ["No priority", "Urgent", "High", "Medium", "Low"];
const IDB_FLAG = "issue-tracker:idb-seeded";

// The worker and the wasm are served next to the page, laid out as in the package (see build.mjs).
configure({ workerUrl: new URL("sedimentdb/dist/worker-entry.js", location.href), wasmUrl: new URL("sedimentdb/sedimentdb.wasm", location.href) });

const $ = <T extends HTMLElement = HTMLElement>(id: string) => document.getElementById(id) as T;
const esc = (s: string) => s.replace(/[&<>"]/g, c => `&${{ "&": "amp", "<": "lt", ">": "gt", '"': "quot" }[c]};`);
const fmt = (ms: number) => (ms < 10 ? ms.toFixed(2) : ms < 100 ? ms.toFixed(1) : ms.toFixed(0));
const date = new Intl.DateTimeFormat(undefined, { month: "short", day: "numeric", year: "2-digit" });
const shortId = (r: { team: string; id: string }) => `${r.team}-${r.id.slice(0, 4).toUpperCase()}`;
const statusGlyph = (s: string) => `<span class="st ${s}" style="--c: var(--s-${s})" aria-hidden="true"></span>`;
const priGlyph = (p: number) => `<span class="pri" data-p="${p}" title="${PRIORITY_NAME[p]}" aria-hidden="true">${p === 1 ? "!" : "<i></i><i></i><i></i>"}</span>`;

// ---- latency HUD: per engine, per operation, the last 50 timings ----
const samples = new Map<string, Map<string, number[]>>();
const last = new Map<string, { op: string; ms: number }>();
const p50 = (xs: number[]) => { const s = [...xs].sort((a, b) => a - b); return s.length % 2 ? s[s.length >> 1]! : (s[s.length / 2 - 1]! + s[s.length / 2]!) / 2; };
async function timed<T>(e: Engine, op: string, fn: () => Promise<T>): Promise<T> {
  const t = performance.now(), r = await fn(), ms = performance.now() - t;
  const ops = samples.get(e.name) ?? samples.set(e.name, new Map()).get(e.name)!, xs = ops.get(op) ?? ops.set(op, []).get(op)!;
  xs.push(ms); if (xs.length > 50) xs.shift();
  last.set(e.name, { op, ms });
  queueMicrotask(hud);
  return r;
}
let note = "", startNote = "";
function hud() {
  $("hud-rows").innerHTML = (["sedimentdb", "IndexedDB"] as const).filter(n => last.has(n)).map(n => {
    const l = last.get(n)!, xs = samples.get(n)!.get(l.op)!;
    return `<div class="hud-row${n === primary.name ? "" : " dim"}"><b>${n}</b><span>${l.op} <span class="ms">${fmt(l.ms)} ms</span></span>`
      + `<span class="p50">p50 ${fmt(p50(xs))} ms <small>(${xs.length})</small></span></div>`;
  }).join("") || `<div class="hud-row"><b>sedimentdb</b><span>waiting…</span><span></span></div>`;
  $("hud-note").innerHTML = note;
  const ops = [...new Set([...samples.values()].flatMap(m => [...m.keys()]))];
  const names = [...samples.keys()];
  $("hud-table").innerHTML = `<tr><th>p50 of last 50</th>${names.map(n => `<th>${n}</th>`).join("")}</tr>`
    + ops.map(op => `<tr><td>${op}</td>${names.map(n => { const xs = samples.get(n)!.get(op); return `<td>${xs ? `${fmt(p50(xs))} ms` : "–"}</td>`; }).join("")}</tr>`).join("");
}

// ---- state ----
let sed: Sediment, idb: Idb | undefined, primary: Engine;
const filters: Filters = { words: [], teams: [], statuses: [], labels: [], sort: "relevance" };
let rows: Row[] = [], total = 0, next: unknown, gen = 0, loadingMore = false, selectedId: string | undefined;
const shadow = () => ($<HTMLInputElement>("compare").checked ? (primary === sed ? idb : sed) : undefined);

/** Run the list view (first page + total + status counts) on the primary engine, render it, then time the other one. */
async function refresh(op: string, keep = false) {
  const my = ++gen, limit = keep ? Math.max(PAGE, rows.length) : PAGE, f = structuredClone(filters);
  const v = await timed(primary, op, () => primary.view(f, limit));
  if (my !== gen) return;
  rows = v.rows; total = v.total; next = v.next;
  renderCounts(v.counts);
  $("total").textContent = `${total.toLocaleString()} issue${total === 1 ? "" : "s"}`;
  $("spacer").style.height = `${total * ROW}px`;
  if (!keep) $("list").scrollTop = 0;
  renderRows();
  const other = shadow();
  let warn = "";
  if (other) {
    const o = await timed(other, op, () => other.view(f, limit));
    if (my !== gen) return;
    if (o.total !== v.total) warn = `<span class="warn">The engines disagree: ${v.total} vs ${o.total} issues.</span>`;
  }
  const rank = f.words.length && f.sort === "relevance" && (primary.name === "IndexedDB" || other) ? "IndexedDB has no ranking: its matches come back by update time." : "";
  note = [startNote, warn, rank].filter(Boolean).join("<br>");
  hud();
}

async function loadMore() {
  if (loadingMore || next === undefined) return;
  loadingMore = true;
  const my = gen;
  try {
    const p = await timed(primary, "next page", () => primary.more(filters, next, PAGE));
    if (my !== gen) return;
    rows = rows.concat(p.rows); next = p.next;
    renderRows();
  } catch (e) {
    // A sedimentdb cursor belongs to the snapshot it came from; after a write, read the list again.
    if ((e as { code?: string }).code === "INVALID_CURSOR") await refresh("filter", true); else throw e;
  } finally { loadingMore = false; }
}

// ---- rendering ----
function renderCounts(counts: Record<string, number>) {
  const all = Object.values(counts).reduce((a, b) => a + b, 0);
  $("all-n").textContent = all.toLocaleString();
  $("all").setAttribute("aria-pressed", String(!filters.statuses.length));
  for (const s of STATUSES) {
    const b = document.querySelector(`[data-status="${s}"]`)!;
    b.setAttribute("aria-pressed", String(filters.statuses.includes(s)));
    b.querySelector(".n")!.textContent = (counts[s] ?? 0).toLocaleString();
  }
}
function renderRows() {
  const list = $("list"), from = Math.max(0, Math.floor(list.scrollTop / ROW) - 10), to = Math.min(total, Math.ceil((list.scrollTop + list.clientHeight) / ROW) + 10);
  let html = "";
  for (let i = from; i < Math.min(to, rows.length); i++) {
    const r = rows[i]!;
    html += `<div class="row" role="option" id="r-${r.id}" data-i="${i}" aria-selected="${r.id === selectedId}" style="top:${i * ROW}px">`
      + `${priGlyph(r.priority)}<span class="id">${shortId(r)}</span>${statusGlyph(r.status)}<span class="title">${esc(r.title)}</span>`
      + r.labels.map(l => `<span class="lab">${esc(l)}</span>`).join("") + `<span class="date">${date.format(new Date(r.updatedAt))}</span></div>`;
  }
  $("spacer").innerHTML = html || (total ? "" : `<p class="empty">No issues match.</p>`);
  list.setAttribute("aria-activedescendant", selectedId && rows.some(r => r.id === selectedId) ? `r-${selectedId}` : "");
  if (to > rows.length - 30) void loadMore();
}

async function select(i: number) {
  const r = rows[i];
  if (!r) return;
  selectedId = r.id;
  const list = $("list");
  if (i * ROW < list.scrollTop) list.scrollTop = i * ROW;
  else if ((i + 1) * ROW > list.scrollTop + list.clientHeight) list.scrollTop = (i + 1) * ROW - list.clientHeight;
  renderRows();
  const doc = await timed(primary, "get", () => primary.get(r.id));
  if (selectedId !== r.id) return;
  renderDetail(doc);
  const other = shadow();
  if (other) await timed(other, "get", () => other.get(r.id));
}
function renderDetail(d: Issue | null) {
  if (!d) { $("detail").innerHTML = `<p class="empty">Select an issue</p>`; return; }
  const opt = (v: string | number, label: string, cur: string | number) => `<option value="${v}"${v === cur ? " selected" : ""}>${label}</option>`;
  $("detail").innerHTML = `<div class="key">${shortId(d)} · ${d.id}</div><h2>${esc(d.title)}</h2><dl class="props">`
    + `<dt>Status</dt><dd>${statusGlyph(d.status)}<select id="d-status" aria-label="Status">${STATUSES.map(s => opt(s, STATUS_NAME[s]!, d.status)).join("")}</select></dd>`
    + `<dt>Priority</dt><dd>${priGlyph(d.priority)}<select id="d-priority" aria-label="Priority">${PRIORITY_NAME.map((p, i) => opt(i, p, d.priority)).join("")}</select></dd>`
    + `<dt>Team</dt><dd>${d.team}</dd><dt>Assignee</dt><dd>${d.assignee ?? "Unassigned"}</dd>`
    + `<dt>Labels</dt><dd>${d.labels.map(l => `<span class="chip">${esc(l)}</span>`).join("") || "–"}</dd>`
    + `<dt>Estimate</dt><dd>${d.estimate ?? "–"}</dd><dt>Comments</dt><dd>${d.comments}</dd>`
    + `<dt>Created</dt><dd>${new Date(d.createdAt).toLocaleString()}</dd><dt>Updated</dt><dd>${new Date(d.updatedAt).toLocaleString()}</dd></dl>`
    + `<p class="desc">${esc(d.description)}</p>`;
  $<HTMLSelectElement>("d-status").onchange = e => void edit(d.id, { status: (e.target as HTMLSelectElement).value });
  $<HTMLSelectElement>("d-priority").onchange = e => void edit(d.id, { priority: Number((e.target as HTMLSelectElement).value) });
}
async function edit(id: string, patch: Partial<Pick<Issue, "status" | "priority">>) {
  const focused = document.activeElement?.id;
  // Both copies stay in sync, so each engine applies the edit (and is timed doing it).
  const doc = await timed(primary, "update", () => primary.update(id, patch));
  const other = primary === sed ? idb : sed;
  if (other) await timed(other, "update", () => other.update(id, patch));
  if (selectedId === id) { renderDetail(doc); if (focused) $(focused)?.focus(); }
  await refresh("refresh after edit", true);
}

// ---- seeding ----
function progress(title: string, done: number, t0: number) {
  $("seed").hidden = false;
  $("seed-title").textContent = title;
  $("seed-bar").style.width = `${(100 * done) / N}%`;
  $("seed-text").textContent = `${done.toLocaleString()} / ${N.toLocaleString()} issues · ${((performance.now() - t0) / 1000).toFixed(1)} s`;
}
const frame = () => new Promise(r => requestAnimationFrame(() => setTimeout(r)));
async function seedSediment() {
  progress("Generating 100,000 issues", 0, performance.now());
  await frame();
  const docs = issues(N), t0 = performance.now();
  for (let i = 0; i < N; i += BATCH) { await sed.load(docs.slice(i, i + BATCH)); progress("Writing to sedimentdb (OPFS)", i + BATCH, t0); }
  $("seed").hidden = true;
  return performance.now() - t0;
}
/** Copy sedimentdb's issues (edits included) into IndexedDB, through a snapshot scan. */
async function seedIdb() {
  const e = await Idb.open();
  if ((await e.count()) !== N || localStorage.getItem(IDB_FLAG) !== "1") {
    const t0 = performance.now();
    let batch: Issue[] = [], n = 0;
    progress("Copying into IndexedDB", 0, t0);
    for await (const h of sed.db.scan("issues", {}, { pageSize: BATCH })) {
      batch.push(h.document as Issue);
      if (batch.length === BATCH) { await e.load(batch); n += batch.length; batch = []; progress("Copying into IndexedDB", n, t0); }
    }
    if (batch.length) await e.load(batch);
    localStorage.setItem(IDB_FLAG, "1");
    startNote = `IndexedDB filled with ${N.toLocaleString()} issues in ${((performance.now() - t0) / 1000).toFixed(1)} s.`;
    $("seed").hidden = true;
  }
  return (idb = e);
}

// ---- controls ----
function chips(el: HTMLElement, label: string, values: string[], key: "teams" | "labels") {
  el.innerHTML = `<span class="chip-label">${label}</span>` + values.map(v => `<button class="chip" data-v="${v}" aria-pressed="false">${v}</button>`).join("");
  el.onclick = e => {
    const b = (e.target as HTMLElement).closest<HTMLButtonElement>(".chip");
    if (!b) return;
    const v = b.dataset.v!, on = !filters[key].includes(v);
    filters[key] = on ? [...filters[key], v] : filters[key].filter(x => x !== v);
    b.setAttribute("aria-pressed", String(on));
    void refresh("filter");
  };
}
function wire() {
  $("statuses").innerHTML = STATUSES.map(s => `<button class="nav" data-status="${s}" aria-pressed="false">${statusGlyph(s)}<span class="lbl">${STATUS_NAME[s]}</span><span class="n"></span></button>`).join("");
  chips($("teams"), "Team", TEAMS, "teams");
  chips($("labels"), "Label", LABELS, "labels");
  const search = $<HTMLInputElement>("search");
  search.oninput = () => { filters.words = words(search.value); void refresh("search"); };
  $<HTMLSelectElement>("sort").onchange = e => { filters.sort = (e.target as HTMLSelectElement).value as Sort; void refresh("sort"); };
  $("statuses").onclick = e => {
    const s = (e.target as HTMLElement).closest<HTMLElement>("[data-status]")?.dataset.status;
    if (!s) return;
    filters.statuses = filters.statuses.includes(s) ? filters.statuses.filter(x => x !== s) : [...filters.statuses, s];
    void refresh("filter");
  };
  $("all").onclick = () => { filters.statuses = []; void refresh("filter"); };
  $("list").onscroll = () => renderRows();
  $("list").onclick = e => { const i = (e.target as HTMLElement).closest<HTMLElement>(".row")?.dataset.i; if (i) void select(Number(i)); };
  for (const b of document.querySelectorAll<HTMLButtonElement>("[data-engine]")) b.onclick = () => void useEngine(b.dataset.engine!);
  $<HTMLInputElement>("compare").onchange = async e => {
    if ((e.target as HTMLInputElement).checked && !idb) await seedIdb();
    void refresh("filter", true);
  };
  $("reset").onclick = async () => {
    if (!confirm("Remove the local databases and seed 100,000 issues again?")) return;
    await sed.remove();
    await (idb ?? (localStorage.getItem(IDB_FLAG) ? await Idb.open() : undefined))?.remove();
    localStorage.removeItem(IDB_FLAG);
    location.reload();
  };
  addEventListener("keydown", e => {
    const t = e.target as HTMLElement, typing = t instanceof HTMLInputElement || t instanceof HTMLSelectElement;
    if (e.metaKey || e.ctrlKey || e.altKey) return;
    if (e.key === "Escape" && t === search) { if (search.value) { search.value = ""; filters.words = []; void refresh("search"); } else search.blur(); return; }
    if (t === search && e.key === "ArrowDown") { e.preventDefault(); $("list").focus(); void select(0); return; }
    if (typing) return;
    const i = rows.findIndex(r => r.id === selectedId);
    if (e.key === "/") { e.preventDefault(); search.focus(); search.select(); }
    else if (e.key === "j" || e.key === "ArrowDown") { e.preventDefault(); void select(Math.min(rows.length - 1, i + 1)); }
    else if (e.key === "k" || e.key === "ArrowUp") { e.preventDefault(); void select(Math.max(0, i - 1)); }
    else if (e.key === "s" && selectedId) { e.preventDefault(); $("d-status")?.focus(); }
    else if (e.key === "p" && selectedId) { e.preventDefault(); $("d-priority")?.focus(); }
  });
}
async function useEngine(name: string) {
  if (name === "IndexedDB" && !idb) await seedIdb();
  primary = name === "IndexedDB" ? idb! : sed;
  for (const b of document.querySelectorAll("[data-engine]")) b.setAttribute("aria-checked", String((b as HTMLElement).dataset.engine === name));
  await refresh("filter", true);
}

// ---- start ----
async function start() {
  try {
    const t0 = performance.now();
    sed = await Sediment.open();
    const openMs = performance.now() - t0, have = await sed.count();
    let seeded: number | undefined;
    if (have !== N) {
      if (have) { await sed.remove(); sed = await Sediment.open(); }
      seeded = await seedSediment();
    }
    primary = sed;
    Object.assign(globalThis, { db: sed.db }); // the open database, for the console
    if (localStorage.getItem(IDB_FLAG) === "1") idb = await Idb.open();
    wire();
    await refresh("first page");
    const shown = performance.now();
    note = startNote = seeded !== undefined
      ? `Seeded ${N.toLocaleString()} issues in ${(seeded / 1000).toFixed(1)} s. Reload the page: they are there at once.`
      : `Cold start: database open in ${fmt(openMs)} ms, ${N.toLocaleString()} issues on screen ${fmt(shown)} ms after navigation.`;
    hud();
    $("search").focus();
  } catch (e) {
    $("seed").hidden = false;
    $("seed-title").textContent = "Could not open the database";
    $("seed-text").textContent = `${(e as Error).name}: ${(e as Error).message}`;
    throw e;
  }
}
void start();
