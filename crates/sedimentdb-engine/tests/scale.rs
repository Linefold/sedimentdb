//! Native timings of the benchmark's operations (bench/src/dataset.ts) through `Protocol`, the way the worker drives it.
//! Not a test: run `cargo test --release -p sedimentdb-engine --test scale -- --ignored --nocapture` with
//! `SD_DATA=<dir>` holding `schema.json`, `docs-<n>.jsonl` and `queries-<n>.json` (written from the bench's dataset
//! with `engineSchema`), and `SD_N=<n>`.

mod common;
use common::*;
use sedimentdb_core::wire::{Cursor, Writer};
use sedimentdb_engine::protocol::tag;
use serde_json::{json, Value};
use std::time::Instant;

fn uuid(s: &str) -> Vec<u8> {
    let h: String = s.chars().filter(|c| *c != '-').collect();
    (0..16).map(|i| u8::from_str_radix(&h[2 * i..2 * i + 2], 16).unwrap()).collect()
}
fn up(key: &[u8], doc: &Value) -> Vec<u8> {
    let mut w = Writer::new();
    w.u8(6).string16("issues").bytes32(key).bytes32(doc.to_string().as_bytes());
    w.finish()
}

type After = (Vec<Option<String>>, Vec<u8>);

/// A hits query: (keys, next cursor).
fn query(db: &mut Db, txn: u32, filter: &Value, sort: &Value, limit: u32, total: bool, after: Option<&After>) -> (Vec<Vec<u8>>, Option<After>) {
    let mut w = Writer::new();
    w.u32(txn).string16("issues").u8(0).u32(limit).u8(total as u8);
    match after {
        Some((values, k)) => {
            w.u8(1).bytes32(k).u16(values.len() as u16);
            for v in values { match v { Some(s) => { w.u8(1).string32(s); } None => { w.u8(0); } } }
        }
        None => { w.u8(0); }
    }
    w.u16(0xFFFF).string32(&sort.to_string()).string32(&if filter.is_null() { String::new() } else { filter.to_string() });
    let id = db.ok(tag::PLAN_QUERY_EXACT, &w.finish());
    let mut w = Writer::new();
    w.u32(txn).bytes(&id[0..4]);
    let req = w.finish();
    let ex = db.ok(tag::EXECUTE_QUERY_VFS, &req);
    let mut c = Cursor::new(&ex);
    c.u32().unwrap();
    if c.u8().unwrap() == 1 { c.u64().unwrap(); }
    c.u32().unwrap();
    let next = (c.u8().unwrap() == 1).then(|| {
        let n = c.u16().unwrap();
        let values = (0..n).map(|_| (c.u8().unwrap() == 1).then(|| c.string32().unwrap().to_string())).collect();
        (values, c.bytes32().unwrap().to_vec())
    });
    let out = db.ok(tag::MATERIALIZE_QUERY_VFS, &req);
    let mut c = Cursor::new(&out);
    c.u16().unwrap();
    c.u16().unwrap();
    let mut c = Cursor::new(c.bytes32().unwrap());
    if c.u8().unwrap() == 1 { c.u64().unwrap(); }
    let keys = (0..c.u32().unwrap()).map(|_| { let k = c.bytes32().unwrap().to_vec(); if c.u8().unwrap() == 1 { c.f64().unwrap(); } k }).collect();
    (keys, next)
}

fn run_simple(db: &mut Db, body: Vec<u8>) -> Vec<u8> {
    let id = db.ok(tag::PLAN_QUERY_EXACT, &body);
    let mut w = Writer::new();
    w.u32(0).bytes(&id[0..4]);
    let req = w.finish();
    db.ok(tag::EXECUTE_QUERY_VFS, &req);
    db.ok(tag::MATERIALIZE_QUERY_VFS, &req)
}
fn count(db: &mut Db, filter: &Value) -> u64 {
    let mut w = Writer::new();
    w.u32(0).string16("issues").u8(1).string32(&filter.to_string());
    u64::from_le_bytes(run_simple(db, w.finish())[8..16].try_into().unwrap())
}
fn groups(db: &mut Db, team: &str) -> Vec<u8> {
    let mut w = Writer::new();
    w.u32(0).string16("issues").u8(2).string32(&json!({"type":"eq","field":"team","value":team}).to_string());
    w.u16(1).string16("status").u8(0).string16("status");
    w.u16(1).string16("n").u8(0).string16("").u8(0);
    w.u8(0).u16(0).u32(1000);
    run_simple(db, w.finish())
}
fn get(db: &mut Db, txn: u32, key: &[u8]) -> Vec<u8> {
    let mut w = Writer::new();
    w.u32(txn).string16("issues").u32(1).bytes32(key).u16(0xFFFF);
    let id = db.ok(tag::PLAN_MULTI_GET, &w.finish());
    let mut w = Writer::new();
    w.u32(txn).bytes(&id[0..4]);
    db.ok(tag::MATERIALIZE_MULTI_GET_VFS, &w.finish())
}

fn p50(mut v: Vec<f64>) -> f64 { v.sort_by(f64::total_cmp); v[v.len() / 2] }
fn time<T>(f: impl FnOnce() -> T) -> (T, f64) { let t = Instant::now(); let r = f(); (r, t.elapsed().as_secs_f64() * 1000.0) }

#[test]
#[ignore]
fn scale() {
    let dir = std::env::var("SD_DATA").unwrap_or("/tmp/sd-bench".into());
    let n: usize = std::env::var("SD_N").unwrap_or("10000".into()).parse().unwrap();
    let schema = std::fs::read_to_string(format!("{dir}/schema.json")).unwrap();
    let docs: Vec<Value> = std::fs::read_to_string(format!("{dir}/docs-{n}.jsonl")).unwrap().lines().map(|l| serde_json::from_str(l).unwrap()).collect();
    let qs: Vec<Value> = serde_json::from_str(&std::fs::read_to_string(format!("{dir}/queries-{n}.json")).unwrap()).unwrap();
    let mut db = Db::open_with(&schema);
    if std::env::var("SD_LOOP").as_deref() == Ok("load") {
        let t0 = Instant::now();
        while t0.elapsed().as_secs() < 6 {
            let mut db = Db::open_with(&schema);
            for batch in docs.chunks(1000) {
                db.write(&batch.iter().map(|d| up(&uuid(d["id"].as_str().unwrap()), d)).collect::<Vec<_>>());
                if db.p.needs_segment() { db.publish(); }
            }
            db.publish();
        }
        return;
    }

    // SD_LOADS=k: load k times into fresh databases, report the median (the machine is shared and noisy).
    let mut loads = Vec::new();
    for i in 0..std::env::var("SD_LOADS").map_or(1, |v| v.parse().unwrap()) {
        if i > 0 { db = Db::open_with(&schema); }
        let (_, ms) = time(|| {
            for batch in docs.chunks(1000) {
                db.write(&batch.iter().map(|d| up(&uuid(d["id"].as_str().unwrap()), d)).collect::<Vec<_>>());
                if db.p.needs_segment() { db.publish(); }
            }
            db.publish();
        });
        loads.push(ms);
    }
    let load = p50(loads.clone());
    println!("n={n} load {load:.1} ms (of {loads:.0?}, with the final publication; {} segments, {} WAL frames to replay)", db.manifest.segments.len(), db.replay.len());

    let page_q = |q: &Value| (json!({"type":"and","clauses":[{"type":"eq","field":"team","value":q["team"]},{"type":"in","field":"status","values":q["statuses"]}]}),
        json!([{"field":"updatedAt","direction":"desc"},{"field":"_key","direction":"asc"}]));
    let mut t: std::collections::BTreeMap<&str, Vec<f64>> = Default::default();
    // SD_LOOP=<op>: repeat one operation for a profiler, then stop.
    if let Ok(op) = std::env::var("SD_LOOP") {
        let t0 = Instant::now();
        while t0.elapsed().as_secs() < 5 {
            for q in &qs {
                let (f, s) = page_q(q);
                match op.as_str() {
                    "groups" => { groups(&mut db, q["team"].as_str().unwrap()); }
                    "page" => { query(&mut db, 0, &f, &s, 50, false, None); }
                    _ => { query(&mut db, 0, &json!(null), &json!([{"field":"updatedAt","direction":"desc"}]), 50, false, None); }
                }
            }
        }
        return;
    }
    for q in &qs {
        let (f, s) = page_q(q);
        let ((_, next), ms) = time(|| query(&mut db, 0, &f, &s, 50, false, None));
        t.entry("page").or_default().push(ms);
        if let Some(a) = next { t.entry("page 2 (cursor)").or_default().push(time(|| query(&mut db, 0, &f, &s, 50, false, Some(&a))).1); }
        let f = json!({"type":"and","clauses":[{"type":"eq","field":"team","value":q["team"]},{"type":"eq","field":"labels","value":q["label"]}]});
        t.entry("count").or_default().push(time(|| count(&mut db, &f)).1);
        let team = q["team"].as_str().unwrap();
        t.entry("groups").or_default().push(time(|| groups(&mut db, team)).1);
        let f = json!({"type":"text","field":"title","query":q["text"],"operator":"and"});
        t.entry("search").or_default().push(time(|| query(&mut db, 0, &f, &json!([{"field":"_score","direction":"desc"}]), 20, true, None)).1);
        let from = q["from"].as_str().unwrap();
        let ms = sedimentdb_core::value::iso8601_ms(from).unwrap() + q["days"].as_i64().unwrap() * 86_400_000;
        let to = iso(ms);
        let f = json!({"type":"range","field":"updatedAt","gte":from,"lt":to});
        t.entry("range").or_default().push(time(|| count(&mut db, &f)).1);
        let k = uuid(q["id"].as_str().unwrap());
        t.entry("get").or_default().push(time(|| get(&mut db, 0, &k)).1);
    }
    let unfiltered = json!([{"field":"updatedAt","direction":"desc"}]);
    for _ in 0..10 { t.entry("page unfiltered").or_default().push(time(|| query(&mut db, 0, &json!(null), &unfiltered, 50, false, None)).1); }
    for (i, q) in qs.iter().take(20).enumerate() {
        let k = uuid(q["id"].as_str().unwrap());
        let doc = docs.iter().find(|d| d["id"] == q["id"]).unwrap();
        let mut d2 = doc.clone();
        d2["status"] = json!("done");
        t.entry("update").or_default().push(time(|| db.write(&[up(&k, &d2)])).1);
        d2["comments"] = json!(i);
        t.entry("transaction").or_default().push(time(|| {
            let id = u32::from_le_bytes(db.ok(tag::BEGIN_TRANSACTION, &[1])[0..4].try_into().unwrap());
            get(&mut db, id, &k);
            db.p.prepare_write(&payload(&[up(&k, &d2)]), 0, 0, 0, id).unwrap();
            db.ok(tag::COMMIT_TRANSACTION, &id.to_le_bytes());
            db.p.take_commit_frame().unwrap();
            db.seq += 1;
            db.p.apply_commit(db.seq).unwrap();
        }).1);
    }
    // A write while a read-only transaction is open: the live index is copied once for the reader (copy-on-write).
    for (i, q) in qs.iter().take(10).enumerate() {
        let k = uuid(q["id"].as_str().unwrap());
        let mut d2 = docs.iter().find(|d| d["id"] == q["id"]).unwrap().clone();
        d2["comments"] = json!(1000 + i);
        let ro = u32::from_le_bytes(db.ok(tag::BEGIN_TRANSACTION, &[0])[0..4].try_into().unwrap());
        t.entry("write beside a reader").or_default().push(time(|| db.write(&[up(&k, &d2)])).1);
        db.ok(tag::ABORT_TRANSACTION, &ro.to_le_bytes());
    }
    for (op, v) in &t { println!("{op:>18} p50 {:8.3} ms", p50(v.clone())); }

    let (f, s) = page_q(&qs[0]);
    let want = query(&mut db, 0, &f, &s, 50, false, None).0;
    for _ in 0..std::env::var("SD_REOPENS").map_or(1, |v| v.parse().unwrap()) {
        let (mut again, recover) = time(|| db.reopen());
        let (got, first) = time(|| query(&mut again, 0, &f, &s, 50, false, None).0);
        assert_eq!(got, want);
        println!("reopen {:.1} ms (recover + replay {recover:.1}, first page {first:.2})", recover + first);
    }
}

/// `Date.prototype.toISOString` for the years the dataset uses.
fn iso(ms: i64) -> String {
    let (days, rest) = (ms.div_euclid(86_400_000), ms.rem_euclid(86_400_000));
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + (m <= 2) as i64;
    format!("{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{:03}Z", rest / 3_600_000, rest / 60_000 % 60, rest / 1000 % 60, rest % 1000)
}
