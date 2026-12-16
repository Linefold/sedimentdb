//! Reads: PLAN_QUERY_EXACT → EXECUTE_QUERY_VFS → MATERIALIZE_QUERY_VFS.
//! ponytail: every document is in memory, so plans hold no block reads (ReadList is always empty) and execution scans
//! the index; posting lists are the upgrade when scans get slow.

use sedimentdb_core::aggregate;
use sedimentdb_core::error::{Error, Result};
use sedimentdb_core::hot::{IndexStore, Key};
use sedimentdb_core::query::{self, Cursor, Filter, SortColumn};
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

pub fn execute(store: &IndexStore, p: &Plan) -> Executed {
    let matching = store.docs.iter().filter(|(k, d)| query::matches(&p.filter, k, d));
    match &p.kind {
        Kind::Count => Executed { total: Some(matching.count() as u64), hits: Vec::new(), next: None },
        // The fold runs at materialize, so its errors arrive with the result.
        Kind::Groups(_) => Executed { total: None, hits: Vec::new(), next: None },
        Kind::Hits { limit, total, after, sort, .. } => {
            let scored = query::has_text(&p.filter);
            let mut rows: Vec<(&Key, Option<f64>, Vec<Option<String>>)> = matching.map(|(k, d)| {
                let score = scored.then(|| query::bm25(store, &p.filter, d));
                (k, score, query::sort_values(store, sort, k, d, score))
            }).collect();
            let count = rows.len() as u64;
            rows.sort_by(|a, b| query::compare(sort, (&a.2, a.0, a.1), (&b.2, b.0, b.1)));
            if let Some(a) = after {
                let ascore = a.score(sort);
                rows.retain(|r| query::compare(sort, (&r.2, r.0, r.1), (&a.values, &a.key, ascore)) == std::cmp::Ordering::Greater);
            }
            let more = rows.len() > *limit as usize;
            rows.truncate(*limit as usize);
            let next = (more && !rows.is_empty()).then(|| { let last = rows.last().unwrap(); Cursor { values: last.2.clone(), key: last.0.clone() } });
            Executed { total: total.then_some(count), hits: rows.into_iter().map(|(k, s, _)| (k.clone(), s)).collect(), next }
        }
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
