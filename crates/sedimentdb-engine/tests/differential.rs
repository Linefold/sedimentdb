//! The indexed read path against a straightforward full-scan evaluator on random documents, writes and queries.
//!
//! The reference below is the engine's read path as it was before postings: every document kept with its analyzed
//! words, filters evaluated on each document, BM25 corpus statistics recounted over every document per term per hit,
//! every match sorted, the cursor applied by comparison, then truncated. Hits, scores (bit for bit), totals and next
//! cursors must agree, page after page, through upserts, overwrites, deletes and clears.

#![allow(clippy::type_complexity)]

mod common;
use common::{compact, Db};
use sedimentdb_core::catalog::{Catalog, FieldType};
use sedimentdb_core::hot::{IndexStore, Key};
use sedimentdb_core::query::{self, Column, Cursor, Filter, SortColumn};
use sedimentdb_core::{analyzer, value};
use sedimentdb_engine::read::{self, Kind, Plan};
use serde_json::{json, Value};
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};

const SCHEMA: &str = r#"{"issues":{"key":{"type":"u64"},"fields":{
  "title":{"type":"text","cardinality":"many"},
  "body":{"type":"text","cardinality":"many"},
  "team":{"type":"keyword","cardinality":"many","range":true,"sort":true},
  "tags":{"type":"keyword","cardinality":"many"},
  "prio":{"type":"i64","cardinality":"many","range":true,"sort":true},
  "score":{"type":"f64","cardinality":"many","range":true,"sort":true},
  "at":{"type":"datetime","format":"unix-milliseconds","cardinality":"many","range":true,"sort":true},
  "flag":{"type":"boolean","cardinality":"many"}},"source":{}}}"#;

/// xorshift64*: deterministic, no dependencies.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 { self.0 ^= self.0 >> 12; self.0 ^= self.0 << 25; self.0 ^= self.0 >> 27; self.0.wrapping_mul(0x2545F4914F6CDD1D) }
    fn below(&mut self, n: u64) -> u64 { self.next() % n }
    fn chance(&mut self, pct: u64) -> bool { self.below(100) < pct }
    fn pick<'a, T>(&mut self, a: &'a [T]) -> &'a T { &a[self.below(a.len() as u64) as usize] }
}

const WORDS: [&str; 12] = ["crash", "login", "dark", "mode", "sync", "slow", "fix", "the", "a", "Crash", "ünï", "42"];
const TEAMS: [&str; 5] = ["core", "web", "ios", "ops", ""];
const TAGS: [&str; 6] = ["bug", "p0", "ux", "perf", "docs", "a"];

fn text(r: &mut Rng) -> Value {
    let one = |r: &mut Rng| -> String { (0..r.below(7)).map(|_| *r.pick(&WORDS)).collect::<Vec<_>>().join(if r.chance(50) { " " } else { "-" }) };
    match r.below(10) {
        0 => json!(""),
        1 => json!([]),
        2 => { let s = one(r); json!([s.clone(), s, one(r)]) }
        _ => json!(one(r)),
    }
}
fn many(r: &mut Rng, f: impl Fn(&mut Rng) -> Value) -> Value {
    match r.below(6) { 0 => json!([]), 1 => { let n = 1 + r.below(3); Value::Array((0..n).map(|_| f(r)).collect()) } _ => f(r) }
}
fn doc(r: &mut Rng) -> Value {
    let mut d = serde_json::Map::new();
    let fields: [(&str, fn(&mut Rng) -> Value); 8] = [
        ("title", text), ("body", text),
        ("team", |r| json!(*r.pick(&TEAMS))),
        ("tags", |r| json!(*r.pick(&TAGS))),
        ("prio", |r| json!(r.below(7) as i64 - 2)),
        ("score", |r| json!([0.5, -1.0, 2.25, 0.0, 1e10][r.below(5) as usize])),
        ("at", |r| json!(1_700_000_000_000i64 + r.below(5) as i64 * 86_400_000)),
        ("flag", |r| json!(r.chance(50))),
    ];
    for (name, f) in fields {
        if r.chance(20) { continue; }
        let v = if matches!(name, "title" | "body") { f(r) } else { many(r, f) };
        d.insert(name.into(), v);
    }
    d.insert("n".into(), json!(r.below(1000)));
    Value::Object(d)
}

fn filter(r: &mut Rng, depth: u32) -> Value {
    let keyword = |r: &mut Rng, f: &str| -> Value { if f == "team" { json!(*r.pick(&TEAMS)) } else { json!(*r.pick(&TAGS)) } };
    match r.below(if depth >= 3 { 6 } else { 10 }) {
        0 => { let f = *r.pick(&["team", "tags"]); json!({"type":"eq","field":f,"value":keyword(r, f)}) }
        1 => { let f = *r.pick(&["team", "tags"]); let n = 1 + r.below(3); json!({"type":"in","field":f,"values":(0..n).map(|_| keyword(r, f)).collect::<Vec<_>>()}) }
        2 => {
            let (f, a, b): (&str, Value, Value) = match r.below(4) {
                0 => ("prio", json!(r.below(7) as i64 - 3), json!(r.below(7) as i64 - 2)),
                1 => ("score", json!([0.0, 0.5, -1.0, 3.0][r.below(4) as usize]), json!([0.0, 2.25, 1e10][r.below(3) as usize])),
                2 => ("at", json!(1_700_000_000_000i64 + r.below(5) as i64 * 86_400_000), json!(1_700_000_000_000i64 + r.below(6) as i64 * 86_400_000)),
                _ => ("team", json!(*r.pick(&TEAMS)), json!(*r.pick(&TEAMS))),
            };
            let mut o = json!({"type":"range","field":f});
            match r.below(3) { 0 => { o["gte"] = a; } 1 => { o["gt"] = a; o[if r.chance(50) { "lt" } else { "lte" }] = b; } _ => { o[if r.chance(50) { "lt" } else { "lte" }] = b; } }
            o
        }
        3 => json!({"type":"exists","field":*r.pick(&["title", "body", "team", "tags", "prio", "flag"])}),
        4 => {
            let q: Vec<&str> = (0..r.below(4)).map(|_| *r.pick(&WORDS)).collect();
            let mut o = json!({"type":"text","field":*r.pick(&["title", "body"]),"query":q.join(" ")});
            match r.below(3) { 0 => {} 1 => { o["operator"] = json!("and"); } _ => { o["operator"] = json!("or"); } }
            o
        }
        5 if r.chance(50) => json!({"type":"eq","field":"_key","value":r.below(60)}),
        5 => { let n = r.below(4); json!({"type":"in","field":"_key","values":(0..n).map(|_| r.below(60)).collect::<Vec<_>>()}) }
        6 | 7 => { let n = r.below(4); json!({"type":"and","clauses":(0..n).map(|_| filter(r, depth + 1)).collect::<Vec<_>>()}) }
        8 => { let n = r.below(4); json!({"type":"or","clauses":(0..n).map(|_| filter(r, depth + 1)).collect::<Vec<_>>()}) }
        _ => json!({"type":"not","clause":filter(r, depth + 1)}),
    }
}

fn sort(r: &mut Rng) -> String {
    if r.chance(25) { return String::new(); }
    let n = r.below(4);
    let cols: Vec<Value> = (0..n).map(|_| {
        let mut c = json!({"field":*r.pick(&["team", "prio", "score", "at", "_score", "_key"]),"direction":*r.pick(&["asc", "desc"])});
        if r.chance(30) { c["missing"] = json!(*r.pick(&["first", "last"])); }
        c
    }).collect();
    Value::Array(cols).to_string()
}

// ---- the reference: the pre-postings read path over plain documents ----

struct RefDoc { version: u64, values: Vec<Vec<String>>, words: Vec<Vec<String>>, present: Vec<bool> }

fn ref_doc(store: &IndexStore, json: &Value, version: u64) -> RefDoc {
    let obj = json.as_object().unwrap();
    let (mut values, mut words, mut present) = (Vec::new(), Vec::new(), Vec::new());
    for f in &store.index.fields {
        let scalars: Vec<&Value> = match obj.get(&f.name) { None => vec![], Some(Value::Array(a)) => a.iter().collect(), Some(x) => vec![x] };
        present.push(!scalars.is_empty());
        if f.ty == FieldType::Text {
            let mut seen = BTreeSet::new();
            let mut w = Vec::new();
            for s in scalars { let t = s.as_str().unwrap(); if seen.insert(t) { w.extend(analyzer::words(t)); } }
            values.push(Vec::new());
            words.push(w);
        } else {
            let mut set: Vec<String> = scalars.into_iter().map(|s| value::canonical(f, s).unwrap()).collect();
            set.sort();
            set.dedup();
            values.push(set);
            words.push(Vec::new());
        }
    }
    RefDoc { version, values, words, present }
}

fn ref_matches(f: &Filter, key: &[u8], d: &RefDoc) -> bool {
    match f {
        Filter::All => true,
        Filter::And(c) => c.iter().all(|x| ref_matches(x, key, d)),
        Filter::Or(c) => c.iter().any(|x| ref_matches(x, key, d)),
        Filter::Not(c) => !ref_matches(c, key, d),
        Filter::In(p, set) => d.values[*p].iter().any(|v| set.contains(v)),
        Filter::Keys(set) => set.contains(key),
        Filter::Exists(p) => !d.values[*p].is_empty() || !d.words[*p].is_empty(),
        Filter::Range(p, lo, hi) => d.values[*p].iter().any(|v| {
            lo.as_ref().is_none_or(|(b, inc)| if *inc { v >= b } else { v > b }) && hi.as_ref().is_none_or(|(b, inc)| if *inc { v <= b } else { v < b })
        }),
        Filter::Text(p, terms, all, _) => {
            let has = |t: &String| d.words[*p].contains(t);
            if *all { !terms.is_empty() && terms.iter().all(has) } else { terms.iter().any(has) }
        }
    }
}

fn scoring_terms(f: &Filter, out: &mut BTreeSet<(usize, String)>) {
    match f {
        Filter::And(c) | Filter::Or(c) => c.iter().for_each(|x| scoring_terms(x, out)),
        Filter::Not(c) => scoring_terms(c, out),
        Filter::Text(p, terms, ..) => out.extend(terms.iter().map(|t| (*p, t.clone()))),
        _ => {}
    }
}

fn ref_bm25(all: &BTreeMap<Key, RefDoc>, f: &Filter, doc: &RefDoc) -> f64 {
    let mut pairs = BTreeSet::new();
    scoring_terms(f, &mut pairs);
    let mut score = 0.0;
    for (p, term) in pairs {
        let (mut n_docs, mut total_len, mut n_term) = (0u64, 0u64, 0u64);
        for d in all.values() {
            if !d.present[p] { continue; }
            n_docs += 1;
            total_len += d.words[p].len() as u64;
            if d.words[p].contains(&term) { n_term += 1; }
        }
        if n_docs == 0 || n_term == 0 { continue; }
        let tf = doc.words[p].iter().filter(|w| **w == term).count() as f64;
        if tf == 0.0 { continue; }
        let (nn, n) = (n_docs as f64, n_term as f64);
        let idf = (1.0 + (nn - n + 0.5) / (n + 0.5)).ln();
        let avgdl = (total_len as f64) / (n_docs as f64);
        let dl = doc.words[p].len() as f64;
        let k = if avgdl > 0.0 { (dl / avgdl * 0.75 + 0.25) * 1.2 } else { 0.3 };
        score += idf * (tf * 2.2) / (k + tf);
    }
    score
}

fn ref_sort_values(store: &IndexStore, cols: &[SortColumn], key: &[u8], d: &RefDoc, score: Option<f64>) -> Vec<Option<String>> {
    cols.iter().map(|c| match c.column {
        Column::Key => Some(query::key_text(store.index.key, key)),
        Column::Score => Some(format!("{:016x}", score.unwrap_or(0.0).to_bits())),
        Column::Field(p) => if c.descending { d.values[p].last().cloned() } else { d.values[p].first().cloned() },
    }).collect()
}

fn ref_compare(cols: &[SortColumn], a: (&[Option<String>], &[u8], Option<f64>), b: (&[Option<String>], &[u8], Option<f64>)) -> Ordering {
    for (i, c) in cols.iter().enumerate() {
        let o = match c.column {
            Column::Key => a.1.cmp(b.1),
            Column::Score => a.2.unwrap_or(0.0).total_cmp(&b.2.unwrap_or(0.0)),
            Column::Field(_) => match (&a.0[i], &b.0[i]) {
                (Some(x), Some(y)) => x.as_bytes().cmp(y.as_bytes()),
                (None, None) => Ordering::Equal,
                (None, Some(_)) => return if c.missing_first { Ordering::Less } else { Ordering::Greater },
                (Some(_), None) => return if c.missing_first { Ordering::Greater } else { Ordering::Less },
            },
        };
        let o = if c.descending { o.reverse() } else { o };
        if o != Ordering::Equal { return o; }
    }
    Ordering::Equal
}

type Out = (Option<u64>, Vec<(Key, Option<u64>)>, Option<(Vec<Option<String>>, Key)>);

fn ref_execute(store: &IndexStore, all: &BTreeMap<Key, RefDoc>, f: &Filter, sort: &[SortColumn], limit: u32, total: bool, after: Option<&Cursor>) -> Out {
    let scored = query::has_text(f);
    let mut rows: Vec<(&Key, Option<f64>, Vec<Option<String>>)> = all.iter().filter(|(k, d)| ref_matches(f, k, d)).map(|(k, d)| {
        let score = scored.then(|| ref_bm25(all, f, d));
        (k, score, ref_sort_values(store, sort, k, d, score))
    }).collect();
    let count = rows.len() as u64;
    rows.sort_by(|a, b| ref_compare(sort, (&a.2, a.0, a.1), (&b.2, b.0, b.1)));
    if let Some(a) = after {
        let ascore = a.score(sort);
        rows.retain(|r| ref_compare(sort, (&r.2, r.0, r.1), (&a.values, &a.key, ascore)) == Ordering::Greater);
    }
    let more = rows.len() > limit as usize;
    rows.truncate(limit as usize);
    let next = (more && !rows.is_empty()).then(|| { let l = rows.last().unwrap(); (l.2.clone(), l.0.clone()) });
    (total.then_some(count), rows.into_iter().map(|(k, s, _)| (k.clone(), s.map(f64::to_bits))).collect(), next)
}

/// The engine's answer, checked to be the same whether it walks the first sort column's index or selects among all
/// matches.
fn execute(store: &IndexStore, f: &Filter, sort: &[SortColumn], limit: u32, total: bool, after: Option<&Cursor>) -> Out {
    let p = Plan { index: "t".into(), filter: f.clone(), kind: Kind::Hits { limit, total, after: after.cloned(), fields: None, sort: sort.to_vec() }, result: None };
    let run = |walk| { let e = read::execute_with(store, &p, walk); (e.total, e.hits.into_iter().map(|(k, s)| (k, s.map(f64::to_bits))).collect::<Vec<_>>(), e.next.map(|c| (c.values, c.key))) };
    let (walked, selected) = (run(Some(true)), run(Some(false)));
    assert_eq!(walked, selected, "walk vs select: {sort:?}");
    assert_eq!(run(None), selected);
    selected
}

fn count(store: &IndexStore, f: &Filter) -> u64 {
    read::execute(store, &Plan { index: "t".into(), filter: f.clone(), kind: Kind::Count, result: None }).total.unwrap()
}

#[test]
fn indexed_reads_match_a_full_scan() {
    let catalog = Catalog::create(SCHEMA.as_bytes()).unwrap();
    let (mut checked, mut pages) = (0, 0);
    for seed in 1..=12u64 {
        let mut r = Rng(seed.wrapping_mul(0x9E3779B97F4A7C15) | 1);
        let mut store = IndexStore::new(catalog.indexes[0].clone());
        let mut all: BTreeMap<Key, RefDoc> = BTreeMap::new();
        let mut version = 0;
        for round in 0..30 {
            // A burst of writes: upserts (often over existing keys), deletes, now and then a clear.
            for _ in 0..r.below(40) {
                let key = r.below(60).to_be_bytes().to_vec();
                match r.below(100) {
                    0 => { store.clear(); all.clear(); }
                    1..=20 => { store.remove(&key); all.remove(&key); }
                    _ => {
                        version += 1;
                        let d = doc(&mut r);
                        let bytes = d.to_string();
                        store.upsert(key.clone(), store.document(bytes.as_bytes(), version).unwrap());
                        all.insert(key, ref_doc(&store, &d, version));
                    }
                }
            }
            // A snapshot taken now must keep answering as of now while the store moves on.
            let snapshot = (round % 7 == 3).then(|| (store.clone(), all.iter().map(|(k, d)| (k.clone(), RefDoc { version: d.version, values: d.values.clone(), words: d.words.clone(), present: d.present.clone() })).collect::<BTreeMap<_, _>>()));
            for _ in 0..25 {
                let ftext = if r.chance(10) { String::new() } else { filter(&mut r, 0).to_string() };
                let Ok(f) = query::compile_filter(&store, &ftext) else { continue };
                let stext = sort(&mut r);
                let Ok(cols) = query::compile_sort(&store, &stext, &f) else { continue };
                let limit = [0, 1, 2, 3, 5, 8, 1000][r.below(7) as usize];
                let total = r.chance(50);
                assert_eq!(count(&store, &f), all.iter().filter(|(k, d)| ref_matches(&f, k, d)).count() as u64, "count {ftext}");
                // Page through with cursors; every page agrees.
                let mut after: Option<Cursor> = None;
                let (mut f, mut cols) = (f, cols);
                for page in 0..6 {
                    // Now and then the data changes between pages: the cursor resumes after its position all the same.
                    if page > 0 && r.chance(30) {
                        let key = r.below(60).to_be_bytes().to_vec();
                        if r.chance(40) { store.remove(&key); all.remove(&key); } else {
                            version += 1;
                            let d = doc(&mut r);
                            store.upsert(key.clone(), store.document(d.to_string().as_bytes(), version).unwrap());
                            all.insert(key, ref_doc(&store, &d, version));
                        }
                        f = query::compile_filter(&store, &ftext).unwrap();
                        cols = query::compile_sort(&store, &stext, &f).unwrap();
                    }
                    let want = ref_execute(&store, &all, &f, &cols, limit, total, after.as_ref());
                    let got = execute(&store, &f, &cols, limit, total, after.as_ref());
                    assert_eq!(got, want, "seed {seed} round {round}: filter {ftext} sort {cols:?} limit {limit} after {after:?}");
                    pages += 1;
                    match got.2 { Some((values, key)) => after = Some(Cursor { values, key }), None => break }
                }
                checked += 1;
            }
            if let Some((snap, snap_all)) = snapshot {
                for _ in 0..r.below(30) {
                    let key = r.below(60).to_be_bytes().to_vec();
                    if r.chance(30) { store.remove(&key); all.remove(&key); } else {
                        version += 1;
                        let d = doc(&mut r);
                        store.upsert(key.clone(), store.document(d.to_string().as_bytes(), version).unwrap());
                        all.insert(key, ref_doc(&store, &d, version));
                    }
                }
                let f = query::compile_filter(&snap, r#"{"type":"text","field":"title","query":"crash dark"}"#).unwrap();
                let cols = query::compile_sort(&snap, "", &f).unwrap();
                assert_eq!(execute(&snap, &f, &cols, 1000, true, None), ref_execute(&snap, &snap_all, &f, &cols, 1000, true, None), "snapshot");
            }
        }
    }
    assert!(checked > 5000 && pages > 8000, "{checked} queries, {pages} pages");
}

/// Segments written by freezes and by compactions read back (format 2: extracted values, word tables) to an engine that
/// answers every query the same, and keeps the same term statistics.
#[test]
fn reopened_and_compacted_databases_answer_the_same() {
    for seed in 1..=8u64 {
        let mut r = Rng(seed.wrapping_mul(0xD1B54A32D192ED03) | 1);
        let mut db = Db::open_with(SCHEMA);
        for _ in 0..10 {
            let muts: Vec<Vec<u8>> = (0..1 + r.below(30)).map(|_| match r.below(100) {
                0 => common::clear(),
                1..=20 => common::delete(r.below(60)),
                _ => common::upsert(r.below(60), doc(&mut r)),
            }).collect();
            db.write(&muts);
            if r.chance(60) { db.publish(); }
        }
        let store = || -> IndexStore { let c = Catalog::create(SCHEMA.as_bytes()).unwrap(); IndexStore::new(c.indexes[0].clone()) };
        let s = store();
        let queries: Vec<(String, String)> = (0..80).filter_map(|_| {
            let f = if r.chance(10) { String::new() } else { filter(&mut r, 0).to_string() };
            let so = sort(&mut r);
            let cf = query::compile_filter(&s, &f).ok()?;
            query::compile_sort(&s, &so, &cf).ok()?;
            Some((f, so))
        }).collect();
        let answers = |db: &mut Db| -> Vec<(Vec<u64>, Vec<Option<u64>>, u64, u64, (u64, u64, u64))> {
            let stats = db.p.indexes["issues"].term_stats();
            queries.iter().map(|(f, so)| {
                let p = db.page(0, f, so, 1000, None);
                (p.keys, p.scores.iter().map(|s| s.map(f64::to_bits)).collect(), p.total, db.count(f), stats)
            }).collect()
        };
        // Stored statistics (DUMP storedTerms, storedPostingMemberships): counted at publication, recounted at reopen.
        let stored = |db: &Db| db.p.durable.index_stats("issues", &db.p.indexes["issues"].index.fields)[3..].to_vec();
        db.publish();
        let want = answers(&mut db);
        let mut again = db.reopen();
        assert_eq!(answers(&mut again), want, "seed {seed}: reopened");
        assert_eq!(stored(&again), stored(&db), "seed {seed}: stored statistics");
        while compact(&mut db) {
            let mut again = db.reopen();
            assert_eq!(answers(&mut again), want, "seed {seed}: compacted");
            assert_eq!(stored(&again), stored(&db), "seed {seed}: stored statistics after compaction");
        }
    }
}
