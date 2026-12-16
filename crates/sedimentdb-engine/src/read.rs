//! Reads: PLAN_QUERY_EXACT → EXECUTE_QUERY_VFS → MATERIALIZE_QUERY_VFS.
//! Every document is in memory, so plans hold no block reads (ReadList is always empty). Execution takes the matching
//! rows from the postings (`query::rows`), scores them once each, drops those at or before the cursor, and keeps the
//! first `limit + 1` with a partial selection before sorting only those: the same hits, order and cursor as sorting
//! every match.

use sedimentdb_core::aggregate;
use sedimentdb_core::error::{Error, Result};
use sedimentdb_core::hot::{Doc, IndexStore, Key, Row};
use sedimentdb_core::query::{self, Column, Cursor, Filter, SortColumn};
use sedimentdb_core::wire::{Cursor as Wire, Writer};

pub enum Kind { Groups(aggregate::Bound), Hits { limit: u32, total: bool, after: Option<Cursor>, fields: Option<Vec<String>>, sort: Vec<SortColumn> }, Count }

pub struct Plan {
    pub index: String,
    pub filter: Filter,
    pub kind: Kind,
    /// Filled by execute.
    pub result: Option<Executed>,
}

pub struct Executed {
    pub total: Option<u64>,
    pub hits: Vec<(Key, Option<f64>)>,
    pub next: Option<Cursor>,
}

/// Decode a read body and compile it against the index.
pub fn plan<'a>(store_of: impl FnOnce(&str) -> Option<&'a IndexStore>, c: &mut Wire) -> Result<Plan> {
    let index = c.string16()?.to_string();
    let kind = c.u8()?;
    let store = store_of(&index);
    match kind {
        0 => {
            let limit = c.u32()?;
            let total = c.u8()? == 1;
            let after = if c.u8()? == 1 {
                let key = c.bytes32()?.to_vec();
                let n = c.u16()? as usize;
                let n = c.counted(n, 1)?;
                let values = (0..n).map(|_| Ok(if c.u8()? == 1 { Some(c.string32()?.to_string()) } else { None })).collect::<Result<Vec<_>>>()?;
                Some(Cursor { values, key })
            } else { None };
            let nf = c.u16()?;
            let fields = if nf == 0xFFFF { None } else { Some((0..nf).map(|_| Ok(c.string16()?.to_string())).collect::<Result<Vec<_>>>()?) };
            let sort_text = c.string32()?.to_string();
            let filter_text = c.string32()?.to_string();
            c.finish()?;
            let store = store.ok_or_else(|| Error::index_not_found(&index))?;
            let filter = query::compile_filter(store, &filter_text)?;
            let sort = query::compile_sort(store, &sort_text, &filter)?;
            if let Some(a) = &after { a.validate(store, &sort)?; }
            Ok(Plan { index, filter, kind: Kind::Hits { limit, total, after, fields, sort }, result: None })
        }
        1 => {
            let filter_text = c.string32()?.to_string();
            c.finish()?;
            let store = store.ok_or_else(|| Error::index_not_found(&index))?;
            Ok(Plan { index, filter: query::compile_filter(store, &filter_text)?, kind: Kind::Count, result: None })
        }
        2 => {
            let filter_text = c.string32()?.to_string();
            let request = aggregate::decode(c)?;
            c.finish()?;
            let store = store.ok_or_else(|| Error::index_not_found(&index))?;
            let filter = query::compile_filter(store, &filter_text)?;
            Ok(Plan { index, filter, kind: Kind::Groups(aggregate::bind(store, request)?), result: None })
        }
        k => Err(Error::invalid(format!("query kind {k} is unknown"))),
    }
}

pub fn execute(store: &IndexStore, p: &Plan) -> Executed { execute_with(store, p, None) }

/// `execute`, with the choice between walking the first sort column's index and selecting among all matches forced
/// (`Some(true)`: walk wherever the column allows) or left to the estimate (`None`). Every choice gives the same answer.
pub fn execute_with(store: &IndexStore, p: &Plan, walk_index: Option<bool>) -> Executed {
    let rows = query::rows(store, &p.filter);
    match &p.kind {
        Kind::Count => Executed { total: Some(rows.len() as u64), hits: Vec::new(), next: None },
        // The fold runs at materialize, so its errors arrive with the result.
        Kind::Groups(_) => Executed { total: None, hits: Vec::new(), next: None },
        Kind::Hits { limit, total, after, sort, .. } => {
            let scorer = query::has_text(&p.filter).then(|| query::Scorer::new(store, &p.filter));
            let hit = |r: Row| {
                let (key, doc) = store.docs.at(r);
                // The first column's value is fetched once per hit; the rest only when it ties.
                Hit { key, doc, score: scorer.as_ref().map(|s| s.score(doc)), v0: query::column_value(&sort[0], doc) }
            };
            let order = |a: &Hit, b: &Hit| query::compare(sort, a.side(sort), b.side(sort));
            let cursor = after.as_ref().map(|c| (c, c.score(sort)));
            let past = |h: &Hit| cursor.as_ref().is_none_or(|(c, score)| {
                query::compare(sort, h.side(sort), query::Side { value: |i: usize| c.values[i].as_deref(), key: &c.key, score: *score }) == std::cmp::Ordering::Greater
            });
            let limit = *limit as usize;
            let walked = if walk_index == Some(false) { None } else { walk(store, &rows, sort, limit, after.as_ref(), walk_index.is_some(), &hit, &order, &past) };
            let mut hits = match walked {
                Some(h) => h,
                None => {
                    let mut hits: Vec<Hit> = rows.iter().map(|&r| hit(r)).filter(|h| past(h)).collect();
                    if hits.len() > limit {
                        hits.select_nth_unstable_by(limit, order);
                        hits.truncate(limit + 1);
                    }
                    hits.sort_unstable_by(order);
                    hits
                }
            };
            let more = hits.len() > limit;
            hits.truncate(limit);
            let next = (more && !hits.is_empty()).then(|| {
                let last = hits.last().unwrap();
                Cursor { values: query::sort_values(store, sort, last.key, last.doc, last.score), key: last.key.clone() }
            });
            Executed { total: total.then_some(rows.len() as u64), hits: hits.into_iter().map(|h| (h.key.clone(), h.score)).collect(), next }
        }
    }
}

/// The hits after the cursor in order, at least `limit + 1` of them when there are that many, by walking the ordered
/// index of the first sort column (keys, or a field's values) and keeping the matching rows, instead of looking at every
/// match. Worth it when matches are many; None = not worth it, or the first column cannot be walked (the score, or a
/// field whose missing values sort first).
#[allow(clippy::too_many_arguments)]
fn walk<'a>(store: &'a IndexStore, rows: &[Row], sort: &[SortColumn], limit: usize, after: Option<&Cursor>, force: bool, hit: &dyn Fn(Row) -> Hit<'a>,
    order: &dyn Fn(&Hit, &Hit) -> std::cmp::Ordering, past: &dyn Fn(&Hit) -> bool) -> Option<Vec<Hit<'a>>> {
    let n = store.docs.len();
    if !force && (rows.len() < 64 || (limit + 1).saturating_mul(n) >= rows.len() * rows.len()) { return None; }
    let c = &sort[0];
    let mut matching = vec![0u64; store.docs.row_end().div_ceil(64)];
    for r in rows { matching[*r as usize >> 6] |= 1 << (r & 63); }
    let matches = |r: Row| matching[r as usize >> 6] & (1 << (r & 63)) != 0;
    let mut out: Vec<Hit> = Vec::new();
    match c.column {
        Column::Score => return None,
        Column::Key => {
            // Keys are distinct: each one is its own group. The walk starts at the cursor's key.
            let keys = store.docs.key_rows();
            let from = after.map(|a| a.key.clone());
            let it: Box<dyn Iterator<Item = (&Key, &Row)>> = match (&from, c.descending) {
                (None, false) => Box::new(keys.iter()),
                (None, true) => Box::new(keys.iter().rev()),
                (Some(k), false) => Box::new(keys.range(k.clone()..)),
                (Some(k), true) => Box::new(keys.range(..=k.clone()).rev()),
            };
            for (_, r) in it {
                if !matches(*r) { continue; }
                let h = hit(*r);
                if past(&h) { out.push(h); if out.len() > limit { break; } }
            }
        }
        Column::Field(p) => {
            if c.missing_first { return None; }
            // Values in column order; a document belongs to the value it sorts by (its least ascending, its greatest
            // descending), and documents sharing that value are ordered by the remaining columns.
            let values = &store.values[p];
            let from = after.map(|a| a.values[0].clone());
            if !matches!(from, Some(None)) {
                let it: Box<dyn Iterator<Item = (&String, &Vec<Row>)>> = match (from.flatten(), c.descending) {
                    (None, false) => Box::new(values.iter()),
                    (None, true) => Box::new(values.iter().rev()),
                    (Some(v), false) => Box::new(values.range::<str, _>((std::ops::Bound::Included(v.as_str()), std::ops::Bound::Unbounded))),
                    (Some(v), true) => Box::new(values.range::<str, _>((std::ops::Bound::Unbounded, std::ops::Bound::Included(v.as_str()))).rev()),
                };
                let mut group = Vec::new();
                for (v, list) in it {
                    group.clear();
                    group.extend(list.iter().filter(|r| matches(**r)).map(|r| hit(*r)).filter(|h| h.v0 == Some(v.as_str()) && past(h)));
                    group.sort_unstable_by(|a, b| order(a, b));
                    out.append(&mut group);
                    if out.len() > limit { return Some(out); }
                }
            }
            // Then the matches without a value (missing sorts last), ordered by the remaining columns.
            let mut missing: Vec<Hit> = rows.iter().filter(|r| store.docs.doc(**r).values[p].is_empty()).map(|r| hit(*r)).filter(|h| past(h)).collect();
            missing.sort_unstable_by(|a, b| order(a, b));
            out.append(&mut missing);
        }
    }
    Some(out)
}

struct Hit<'a> { key: &'a Key, doc: &'a Doc, score: Option<f64>, v0: Option<&'a str> }

impl<'a> Hit<'a> {
    fn side<'s>(&'s self, sort: &'s [SortColumn]) -> query::Side<'a, impl Fn(usize) -> Option<&'a str> + 's> {
        query::Side { value: move |i: usize| if i == 0 { self.v0 } else { query::column_value(&sort[i], self.doc) }, key: self.key, score: self.score }
    }
}

/// EXECUTE_QUERY_VFS answer: `u32 queryId, u8 hasTotal [u64], ReadList, u8 hasNextPage [cursor]`.
pub fn encode_execution(id: u32, e: &Executed) -> Vec<u8> {
    let mut w = Writer::new();
    w.u32(id);
    match e.total { Some(t) => { w.u8(1).u64(t); } None => { w.u8(0); } }
    w.u32(0);
    match &e.next {
        Some(c) => {
            w.u8(1).u16(c.values.len() as u16);
            for v in &c.values { match v { Some(s) => { w.u8(1).string32(s); } None => { w.u8(0); } } }
            w.bytes32(&c.key);
        }
        None => { w.u8(0); }
    }
    w.finish()
}

/// MATERIALIZE_QUERY_VFS answer: `u16 type (1 hits, 3 count, 4 groups), u16 place (0 inline), u32 bodyLength, body`.
pub fn materialize(store: &IndexStore, p: &Plan, e: &Executed) -> Result<Vec<u8>> {
    let mut body = Writer::new();
    let ty = match &p.kind {
        Kind::Count => { body.u64(e.total.unwrap_or(0)); 3 }
        Kind::Groups(b) => { body.bytes(&aggregate::run(store, &p.filter, b)?); 4 }
        Kind::Hits { fields, .. } => {
            match e.total { Some(t) => { body.u8(1).u64(t); } None => { body.u8(0); } }
            body.u32(e.hits.len() as u32);
            let mut docs = String::from("[");
            for (i, (k, score)) in e.hits.iter().enumerate() {
                body.bytes32(k);
                match score { Some(s) => { body.u8(1).f64(*s); } None => { body.u8(0); } }
                if i > 0 { docs.push(','); }
                let json = &store.docs[k].json;
                match fields { None => docs.push_str(json), Some(f) => docs.push_str(&query::project(json, f)) }
            }
            docs.push(']');
            body.bytes32(docs.as_bytes());
            1
        }
    };
    let body = body.finish();
    let mut w = Writer::new();
    w.u16(ty).u16(0).u32(body.len() as u32).bytes(&body);
    Ok(w.finish())
}

/// A hits result holding a streamed document (sources.rs): the hits body without its documents, and per hit the bytes
/// to stream (projected or whole) with whether the document is streamed. None = answer inline.
pub fn streamed_parts(store: &IndexStore, p: &Plan, e: &Executed) -> Option<(Vec<u8>, Vec<(Vec<u8>, bool)>)> {
    let Kind::Hits { fields, .. } = &p.kind else { return None };
    if !e.hits.iter().any(|(k, _)| store.docs[k].streamed) { return None; }
    let mut body = Writer::new();
    match e.total { Some(t) => { body.u8(1).u64(t); } None => { body.u8(0); } }
    body.u32(e.hits.len() as u32);
    let mut parts = Vec::new();
    for (k, score) in &e.hits {
        body.bytes32(k);
        match score { Some(s) => { body.u8(1).f64(*s); } None => { body.u8(0); } }
        let d = &store.docs[k];
        let bytes = match fields { None => d.json.clone(), Some(f) => query::project(&d.json, f) };
        // Whole documents stream as they are; a projection reads the source first (sources.rs).
        parts.push((bytes.into_bytes(), d.streamed && fields.is_some()));
    }
    Some((body.finish(), parts))
}
