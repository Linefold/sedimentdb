// sedimentdb/migrate against a real database (engine in this thread, OPFS shim) and fake-indexeddb sources shaped like
// raw IndexedDB, Dexie and localForage stores. The recipes in docs/migrating.md follow these tests.
import "fake-indexeddb/auto";
import assert from "node:assert/strict";
import { after, test } from "node:test";
import { useOpfs, useWasm } from "./shims.ts";
import { open, asc, desc, count, type Schema } from "../src/index.ts";
import { fromNDJSON, importDocuments, importFromIndexedDB, inferSchema } from "../src/migrate.ts";
import { issues, SEDIMENT_SCHEMA } from "../../../bench/src/dataset.ts";

useOpfs(); useWasm();
const request = <T>(r: IDBRequest<T>) => new Promise<T>((res, rej) => { r.onsuccess = () => res(r.result); r.onerror = () => rej(r.error); });
/** Create an IndexedDB database the way an app would (upgrade callback), then fill one store. */
async function idb(name: string, upgrade: (d: IDBDatabase) => void, store: string, fill: (s: IDBObjectStore) => void): Promise<IDBDatabase> {
  const r = indexedDB.open(name, 1);
  r.onupgradeneeded = () => upgrade(r.result);
  const d = await request(r);
  const tx = d.transaction(store, "readwrite");
  fill(tx.objectStore(store));
  await new Promise((res, rej) => { tx.oncomplete = res; tx.onerror = () => rej(tx.error); });
  return d;
}
const SCHEMA = SEDIMENT_SCHEMA as unknown as Schema;
const opened: { close(): Promise<void> }[] = [];
after(() => Promise.all(opened.map(d => d.close()))); // a failed test must not leave a worker keeping the process alive
let n = 0;
const fresh = async (schema: Schema) => { const db = await open(`migrate-${n++}`, schema); opened.push(db); return db; };

test("raw IndexedDB store: streamed in batches, Dates become ISO text, the source is unchanged", async () => {
  const docs = issues(2500, 3);
  const src = await idb("tracker", d => {
    const s = d.createObjectStore("issues", { keyPath: "id" });
    s.createIndex("team_status_updated", ["team", "status", "updatedAt"]);
    s.createIndex("labels", "labels", { multiEntry: true });
  }, "issues", s => { for (const x of docs) s.put({ ...x, createdAt: new Date(x.createdAt) }); });
  src.close();

  const db = await fresh(SCHEMA), seen: unknown[] = [];
  const r = await importFromIndexedDB(db, "issues", { database: "tracker", store: "issues", batchSize: 1000, onProgress: p => seen.push([p.imported, p.total]) });
  assert.deepEqual([r.imported, r.skipped], [2500, 0]);
  assert.deepEqual(seen, [[1000, 2500], [2000, 2500], [2500, 2500], [2500, 2500]]);
  assert.equal(await db.count("issues"), 2500);
  const { id, ...want } = docs[1234]!;
  assert.deepEqual(await db.get("issues", id), { id, ...want });

  // The compound-index query of the source, as a sedimentdb query.
  const team = docs[0]!.team, status = docs[0]!.status;
  const page = await db.query({ from: "issues", where: { type: "and", clauses: [{ type: "eq", field: "team", value: team }, { type: "eq", field: "status", value: status }] }, sort: [desc("updatedAt"), asc("_key")], limit: 50 });
  const expect = docs.filter(d => d.team === team && d.status === status).sort((a, b) => b.updatedAt.localeCompare(a.updatedAt) || (a.id < b.id ? -1 : 1)).slice(0, 50).map(d => d.id);
  assert.deepEqual(page.hits.map((h: { key: string }) => h.key), expect);
  assert.equal(await db.count("issues", { type: "eq", field: "labels", value: "bug" }), docs.filter(d => d.labels.includes("bug")).length);

  const again = await request(indexedDB.open("tracker"));
  assert.equal(again.version, 1);
  assert.equal(await request(again.transaction("issues").objectStore("issues").count()), 2500);
  again.close();
  await db.close();
});

test("Dexie-shaped table: ++id keys, transform + skip, an open IDBDatabase, Dexie queries translated", async () => {
  const people = Array.from({ length: 300 }, (_, i) => ({ name: `person ${i % 40}`, age: i % 70, email: `p${i}@example.com`, tags: i % 3 ? ["a"] : [] }));
  // Dexie: new Dexie("FriendsDB").version(1).stores({ friends: "++id, name, age, [name+age], *tags" })
  const src = await idb("FriendsDB", d => {
    const s = d.createObjectStore("friends", { keyPath: "id", autoIncrement: true });
    s.createIndex("name", "name"); s.createIndex("age", "age"); s.createIndex("[name+age]", ["name", "age"]); s.createIndex("tags", "tags", { multiEntry: true });
  }, "friends", s => { for (const p of people) s.add(p); });

  const db = await fresh({ friends: { key: { type: "u64" }, fields: {
    name: { type: "string", index: { type: "keyword", sort: true } }, age: { type: "i64", index: { range: true, sort: true } },
    email: { type: "string", index: false }, tags: { type: "string" },
  } } });
  const r = await importFromIndexedDB(db, "friends", { database: src, store: "friends", batchSize: 64,
    transform: (f: { id: number; age: number }) => (f.age < 18 ? null : f) });
  const adults = people.filter(p => p.age >= 18).length;
  assert.deepEqual([r.imported, r.skipped], [adults, 300 - adults]);
  assert.equal((await request(src.transaction("friends").objectStore("friends").count())), 300, "an IDBDatabase passed in stays open and unchanged");
  src.close();

  // db.friends.where("age").between(30, 40).count()
  assert.equal(await db.count("friends", { type: "range", field: "age", gte: 30, lt: 40 }), people.filter(p => p.age >= 30 && p.age < 40).length);
  // db.friends.where("[name+age]").equals(["person 7", 47]).toArray()
  const exact = await db.query({ from: "friends", where: { type: "and", clauses: [{ type: "eq", field: "name", value: "person 7" }, { type: "eq", field: "age", value: 47 }] } });
  assert.deepEqual(exact.hits.map((h: { document: { age: number } }) => h.document.age), people.filter(p => p.name === "person 7" && p.age === 47).map(p => p.age));
  // db.friends.where("name").equals("person 3").sortBy("age")  (reverse() → desc)
  const sorted = await db.query({ from: "friends", where: { type: "eq", field: "name", value: "person 3" }, sort: [asc("age")] });
  const ages = sorted.hits.map((h: { document: { age: number } }) => h.document.age);
  assert.deepEqual(ages, [...ages].sort((a, b) => a - b));
  assert.equal(ages.length, people.filter(p => p.name === "person 3" && p.age >= 18).length);
  // db.friends.where("tags").equals("a").count()  (multiEntry → an array field)
  assert.equal(await db.count("friends", { type: "eq", field: "tags", value: "a" }), people.filter((p, ) => p.age >= 18 && p.tags.includes("a")).length);
  await db.close();
});

test("localForage store: out-of-line string keys, non-object values wrapped in transform", async () => {
  const src = await idb("localforage", d => { d.createObjectStore("keyvaluepairs"); }, "keyvaluepairs", s => {
    s.put({ text: "buy milk", done: false }, "todo:1"); s.put({ text: "call mum", done: true, at: new Date("2024-05-01T10:00:00Z") }, "todo:2");
    s.put("dark", "settings:theme"); s.put(3, "settings:fontSize");
  });
  src.close();
  const db = await fresh({ kv: { key: { type: "string" }, fields: { done: { type: "boolean" }, at: { type: "datetime", format: "iso8601" } } } });
  const r = await importFromIndexedDB(db, "kv", { database: "localforage", store: "keyvaluepairs", transform: v => (typeof v === "object" && v !== null ? v : { value: v }) });
  assert.equal(r.imported, 4);
  assert.deepEqual(await db.getMany("kv", ["todo:2", "settings:theme"]), [{ text: "call mum", done: true, at: "2024-05-01T10:00:00.000Z" }, { value: "dark" }]);
  assert.equal(await db.count("kv", { type: "eq", field: "done", value: true }), 1);
  // One index per key prefix: transform sees the primary key.
  const todos = await importFromIndexedDB(db, "kv", { database: "localforage", store: "keyvaluepairs", transform: (v, key) => (String(key).startsWith("todo:") ? v : null) });
  assert.deepEqual([todos.imported, todos.skipped], [2, 2]);
  await db.close();
});

test("sources that do not exist are reported, and not created", async () => {
  const db = await fresh(SCHEMA);
  await assert.rejects(importFromIndexedDB(db, "issues", { database: "nope", store: "x" }), { name: "NotFoundError", message: /does not exist/ });
  assert.ok(!(await indexedDB.databases()).some(d => d.name === "nope"), "the missing database was not created");
  await assert.rejects(importFromIndexedDB(db, "issues", { database: "tracker", store: "nope" }), { name: "NotFoundError", message: /no object store "nope".*"issues"/ });
  await assert.rejects(importFromIndexedDB(db, "missing", { database: "tracker", store: "issues" }), { code: "INDEX_NOT_FOUND" });
  await assert.rejects(importFromIndexedDB(db, "issues", { database: "tracker", store: "issues", batchSize: 0 }), { code: "LIMIT_EXCEEDED" });
  await db.close();
});

test("abort: stops between batches, committed batches stay, a rerun completes it", async () => {
  const db = await fresh(SCHEMA), ac = new AbortController();
  await assert.rejects(importFromIndexedDB(db, "issues", { database: "tracker", store: "issues", batchSize: 1000, signal: ac.signal, onProgress: () => ac.abort() }), { name: "AbortError" });
  assert.equal(await db.count("issues"), 1000);
  const r = await importFromIndexedDB(db, "issues", { database: "tracker", store: "issues" });
  assert.equal(r.imported, 2500);
  assert.equal(await db.count("issues"), 2500, "upserts: the rerun does not duplicate");
  await assert.rejects(importDocuments(db, "issues", [], { key: "id", signal: AbortSignal.abort() }), { name: "AbortError" });
  await db.close();
});

test("importDocuments: arrays, generators, key functions, the failing record named, oversized batches split", async () => {
  const db = await fresh({ notes: { key: { type: "string" }, fields: { n: { type: "i64", index: { range: true, sort: true } }, body: { type: "string", index: false } } } });
  function* gen() { for (let i = 0; i < 25; i++) yield { slug: `note-${i}`, n: i }; }
  const progress: number[] = [];
  const r = await importDocuments(db, "notes", gen(), { key: d => d.slug, batchSize: 10, total: 25, onProgress: p => progress.push(p.imported) });
  assert.equal(r.imported, 25);
  assert.deepEqual(progress, [10, 20, 25, 25]);

  const bad = [{ slug: "a", n: 1 }, { slug: "b", n: 2 }, { slug: "c", n: "three" }];
  await assert.rejects(importDocuments(db, "notes", bad, { key: "slug" }), { code: "INVALID_DOCUMENT", message: /^Record 2 \(key "c"\): Field "n" has an invalid value/ });
  await assert.rejects(importDocuments(db, "notes", [{ n: 1 }], { key: "slug" }), { code: "INVALID_DOCUMENT", message: /Record 0 has no key field "slug"/ });
  await assert.rejects(importDocuments(db, "notes", [{ slug: "x", blob: new Map() }], { key: "slug" }), { code: "INVALID_DOCUMENT", message: /field "blob" is a Map/ });
  await assert.rejects(importDocuments(db, "notes", [{ slug: "x" }], { key: "slug", transform: () => undefined as never }), { message: /return null to skip/ });
  await assert.rejects(importDocuments(db, "notes", 42 as never, { key: "slug" }), { code: "INVALID_DOCUMENT" });

  // 80 documents of 1 MB in one batch exceed a write's 64 MiB: the batch is split until it fits.
  const big = "x".repeat(1_000_000);
  const r2 = await importDocuments(db, "notes", Array.from({ length: 80 }, (_, i) => ({ slug: `big-${i}`, n: i, body: big })), { key: "slug", batchSize: 80 });
  assert.equal(r2.imported, 80);
  assert.equal(await db.count("notes", { type: "range", field: "n", gte: 0 }), 105);
  await db.close();
});

test("fromNDJSON: chunks split mid-line and mid-character, blank lines, CRLF; bad lines named", async () => {
  const docs = issues(300, 5), text = docs.map(d => JSON.stringify({ ...d, title: d.title + " é✓" })).join("\r\n") + "\n\n";
  const bytes = new TextEncoder().encode(text), cuts: Uint8Array[] = [];
  for (let at = 0; at < bytes.length; at += 997) cuts.push(bytes.slice(at, at + 997));
  const stream = new ReadableStream<Uint8Array>({ start(c) { for (const x of cuts) c.enqueue(x); c.close(); } });
  const db = await fresh(SCHEMA);
  const r = await importDocuments(db, "issues", fromNDJSON(stream), { key: "id", transform: ({ id, ...rest }) => ({ id, ...rest }) });
  assert.equal(r.imported, 300);
  assert.equal(((await db.get("issues", docs[299]!.id)) as { title: string }).title, docs[299]!.title + " é✓");

  // A server export through fetch: the same body type.
  const res = new Response('{"id":"00000000-0000-4000-8000-000000000001","team":"ENG"}\n{"id": oops}\n');
  await assert.rejects(importDocuments(db, "issues", fromNDJSON(res.body!), { key: "id" }), { code: "INVALID_DOCUMENT", message: /NDJSON line 2 is not valid JSON/ });
  assert.throws(() => fromNDJSON("{}" as never), { code: "INVALID_DOCUMENT" });
  await db.close();
});

test("inferSchema: the benchmark dataset, then a database opened with the suggestion", async () => {
  const docs = issues(1000, 9), { schema, notes } = inferSchema(docs, { key: "id" });
  assert.deepEqual(schema, {
    key: { type: "uuid" },
    fields: {
      title: { type: "string", index: { type: "text", analyzer: "standard" } },
      description: { type: "string", index: { type: "text", analyzer: "standard" } },
      team: { type: "string", index: { type: "keyword" } },
      status: { type: "string", index: { type: "keyword" } },
      priority: { type: "i64", index: { range: true, sort: true } },
      assignee: { type: "string", index: { type: "keyword" }, nullable: true },
      labels: { type: "string", index: { type: "keyword" } },
      estimate: { type: "i64", index: { range: true, sort: true }, nullable: true },
      createdAt: { type: "datetime", format: "iso8601", index: { range: true, sort: true } },
      updatedAt: { type: "datetime", format: "iso8601", index: { range: true, sort: true } },
      comments: { type: "i64", index: { range: true, sort: true } },
    },
  });
  assert.ok(notes.some(n => /^"labels": .*holds arrays/.test(n)));
  assert.ok(notes.some(n => /^"assignee": .*nullable/.test(n)));
  assert.ok(notes.some(n => /review every field/.test(n)));
  const db = await fresh({ issues: schema });
  assert.equal((await importDocuments(db, "issues", docs, { key: "id" })).imported, 1000);
  assert.equal(await db.count("issues", { type: "text", field: "title", query: "login" }) > 0, true);
  await db.close();
});

test("inferSchema: nested objects, arrays of objects, mixed types, epochs, Dates, few samples", () => {
  const { schema, notes } = inferSchema([
    { slug: "a", meta: { source: "web", rank: 1 }, items: [{ sku: 1 }], mixed: 1, updatedAtMs: 1_700_000_000_000, seen: new Date(0), url: "https://x/1", only: null },
    { slug: "b", meta: { source: "app", rank: 2.5 }, items: [], mixed: "one", updatedAtMs: 1_700_000_000_500, seen: new Date(1), url: "https://x/2", only: null },
    { slug: "c", meta: { source: "app", rank: 3 }, items: [{ sku: 2 }], mixed: 2, updatedAtMs: 1_700_000_001_000, seen: new Date(2), url: "https://x/3" },
  ], { key: "slug" });
  assert.deepEqual(schema, {
    key: { type: "string" },
    fields: {
      meta: { type: "object", index: false, fields: { source: { type: "string" }, rank: { type: "f64" } } },
      updatedAtMs: { type: "datetime", format: "unix-milliseconds", index: { range: true, sort: true } },
      seen: { type: "datetime", format: "iso8601", index: { range: true, sort: true } },
      url: { type: "string", index: false },
    },
  });
  for (const re of [/"items": an array of objects/, /"mixed": mixes number and string/, /"only": no values/, /Few samples/, /"meta.source"/, /check that it is a timestamp/])
    assert.ok(notes.some(n => re.test(n)), String(re));
  assert.deepEqual(inferSchema([{ v: 1 }], { key: { type: "u64" } }).schema, { key: { type: "u64" }, fields: { v: { type: "i64", index: { range: true, sort: true } } } });
  assert.throws(() => inferSchema([], { key: "id" }), { code: "INVALID_DOCUMENT" });
  assert.throws(() => inferSchema([{ a: 1 }], { key: "id" }), { message: /no key field "id"/ });
  assert.throws(() => inferSchema(["x"], { key: { type: "string" } }), { message: /not an object/ });
});

test("schema upgrade: copy into a new database with scan + importDocuments", async () => {
  const v1 = await fresh(SCHEMA), docs = issues(700, 11);
  await importDocuments(v1, "issues", docs, { key: "id" });
  const fields = { ...SCHEMA.issues!.fields, assignee: { type: "string", nullable: true, index: { type: "keyword", sort: true } } } as const;
  const v2 = await fresh({ issues: { key: { type: "uuid" }, fields } });
  const r = await importDocuments(v2, "issues", v1.scan("issues", {}, { pageSize: 250 }), { transform: hit => hit.document, key: (_doc, hit) => hit.key });
  assert.equal(r.imported, 700);
  const first = await v2.query({ from: "issues", where: { type: "exists", field: "assignee" }, sort: [asc("assignee")], limit: 1 });
  assert.equal(first.hits[0].document.assignee, docs.map(d => d.assignee).filter(a => a !== null).sort()[0]);
});

test("the query translations in docs/migrating.md", async () => {
  const docs = issues(2000, 13), db = await fresh(SCHEMA);
  await importDocuments(db, "issues", docs, { key: "id" });
  const eng = docs.filter(d => d.team === "ENG");
  const want = eng.filter(d => ["todo", "in_progress"].includes(d.status)).sort((a, b) => b.updatedAt.localeCompare(a.updatedAt) || (a.id < b.id ? -1 : 1));
  const page = await db.query({ from: "issues", where: { type: "and", clauses: [{ type: "eq", field: "team", value: "ENG" }, { type: "in", field: "status", values: ["todo", "in_progress"] }] }, sort: [desc("updatedAt")], limit: 50, total: true });
  assert.equal(page.total, want.length);
  assert.deepEqual(page.hits.map((h: { key: string }) => h.key), want.slice(0, 50).map(d => d.id));
  const built: any = await db.query().from("issues").where({ type: "eq", field: "team", value: "ENG" }).where({ type: "in", field: "status", values: ["todo", "in_progress"] }).sort(desc("updatedAt")).limit(50);
  assert.deepEqual(built.hits.map((h: { key: string }) => h.key), want.slice(0, 50).map(d => d.id));
  const next = await db.query({ from: "issues", where: { type: "and", clauses: [{ type: "eq", field: "team", value: "ENG" }, { type: "in", field: "status", values: ["todo", "in_progress"] }] }, sort: [desc("updatedAt")], limit: 50, after: page.page.cursor });
  assert.deepEqual(next.hits.map((h: { key: string }) => h.key), want.slice(50, 100).map(d => d.id));
  const { groups } = await db.query({ from: "issues", where: { type: "eq", field: "team", value: "ENG" }, select: { status: "status", issues: count("*") }, groupBy: ["status"] });
  assert.deepEqual(Object.fromEntries(groups.map((g: { status: string; issues: number }) => [g.status, g.issues])), Object.fromEntries([...new Set(eng.map(d => d.status))].map(s => [s, eng.filter(d => d.status === s).length])));
  assert.equal(await db.count("issues", { type: "not", clause: { type: "exists", field: "assignee" } }), docs.filter(d => d.assignee === null).length);
  assert.equal(await db.count("issues", { type: "range", field: "priority", gt: 2 }), docs.filter(d => d.priority > 2).length);
  assert.equal(await db.count("issues", { type: "in", field: "labels", values: ["bug", "perf"] }), docs.filter(d => d.labels.includes("bug") || d.labels.includes("perf")).length);
  let n = 0; for await (const hit of db.scan("issues")) { assert.ok(hit.key); n++; }
  assert.equal(n, 2000);
});
