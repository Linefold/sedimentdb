//! Multi-get: PLAN_MULTI_GET (32) → MATERIALIZE_MULTI_GET_VFS (45).
//! Hits are the found keys in the order they were first asked for; slots point at them (0 = missing).

use sedimentdb_core::error::{Error, Result};
use sedimentdb_core::hot::{IndexStore, Key};
use sedimentdb_core::query;
use sedimentdb_core::wire::{Cursor, Writer};

pub const MAX_KEYS: usize = 100_000;

pub struct Get {
    pub index: String,
    pub keys: Vec<Key>,
    pub fields: Option<Vec<String>>,
}

/// `string16 index, u32 n, n × bytes32 key, projection`.
pub fn decode(c: &mut Cursor) -> Result<Get> {
    let index = c.string16()?.to_string();
    let n = c.u32()? as usize;
    if n > MAX_KEYS { return Err(Error::invalid(format!("multi-get asks for {n} keys; the limit is {MAX_KEYS}"))); }
    let keys = (0..n).map(|_| Ok(c.bytes32()?.to_vec())).collect::<Result<Vec<_>>>()?;
    let nf = c.u16()?;
    let fields = if nf == 0xFFFF { None } else { Some((0..nf).map(|_| Ok(c.string16()?.to_string())).collect::<Result<Vec<_>>>()?) };
    c.finish()?;
    Ok(Get { index, keys, fields })
}

pub fn check(store: &IndexStore, g: &Get) -> Result<()> {
    for k in &g.keys { store.check_key(k).map_err(|e| Error::invalid(e.text))?; }
    Ok(())
}

/// The found keys in first-asked order, and per asked key its hit (1-based; 0 = missing).
fn hits<'a>(store: &IndexStore, g: &'a Get) -> (Vec<&'a Key>, Vec<u32>) {
    let mut hits: Vec<&Key> = Vec::new();
    let mut seen: std::collections::HashMap<&Key, u32> = std::collections::HashMap::new();
    let slots = g.keys.iter().map(|k| {
        if !store.docs.contains_key(k) { return 0; }
        *seen.entry(k).or_insert_with(|| { hits.push(k); hits.len() as u32 })
    }).collect();
    (hits, slots)
}

/// A get holding a streamed document (sources.rs) answers streamed, like hits: the Hits head without documents, the
/// slots after them, and per hit the bytes to stream with the reads a projection of a streamed document takes first.
pub fn streamed_parts(store: &IndexStore, g: &Get) -> Option<(Vec<u8>, Vec<u8>, Vec<(Vec<u8>, usize)>)> {
    let (hits, slots) = hits(store, g);
    if !hits.iter().any(|k| store.docs[*k].streamed) { return None; }
    let mut head = Writer::new();
    head.u32(hits.len() as u32);
    let parts = hits.iter().map(|k| {
        head.bytes32(k).u8(0);
        let d = &store.docs[*k];
        let bytes = match &g.fields { None => d.json.clone(), Some(f) => query::project(&d.json, f) };
        let reads = if d.streamed && g.fields.is_some() { d.json.len().div_ceil(crate::sources::PIECE).max(1) } else { 0 };
        (bytes.into_bytes(), reads)
    }).collect();
    let mut tail = Writer::new();
    tail.u32(slots.len() as u32);
    for s in slots { tail.u32(s); }
    Some((head.finish(), tail.finish(), parts))
}

/// The result envelope: `u16 2 (get), u16 0 (inline), u32 bodyLength`, Hits, `u32 nslots, nslots × u32`.
pub fn materialize(store: &IndexStore, g: &Get) -> Vec<u8> {
    let (hits, slots) = hits(store, g);
    let mut body = Writer::new();
    body.u32(hits.len() as u32);
    let mut docs = String::from("[");
    for (i, k) in hits.iter().enumerate() {
        body.bytes32(k).u8(0);
        if i > 0 { docs.push(','); }
        let json = &store.docs[*k].json;
        match &g.fields { None => docs.push_str(json), Some(f) => docs.push_str(&query::project(json, f)) }
    }
    docs.push(']');
    body.bytes32(docs.as_bytes()).u32(slots.len() as u32);
    for s in slots { body.u32(s); }
    let body = body.finish();
    let mut w = Writer::new();
    w.u16(2).u16(0).u32(body.len() as u32).bytes(&body);
    w.finish()
}
