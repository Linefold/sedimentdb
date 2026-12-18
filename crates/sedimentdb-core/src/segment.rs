//! Layers and the segment file.
//!
//! A `Layer` is the set of changes applied since the last freeze: schema events (create/delete index, clear) in order, and the
//! final state per (index, key): a document version or a tombstone. A layer whose events/entries are replayed in that
//! order over the older layers gives the newer state, so a segment is simply a layer written to a file:
//!
//! ```text
//! u32 "SDSG" magic, u32 format 2, u64 segment id, u64 min commit seq, u64 max commit seq, u64 allocated version ids
//! u32 n, n × record:   u8 1 create   bytes32 createIndex mutation (mutation op 1)
//!                      u8 2 delete   string16 index
//!                      u8 3 clear    string16 index
//!                      u8 4 upsert   string16 index, bytes32 key, u64 version, bytes32 json
//!                      u8 5 remove   string16 index, bytes32 key
//!                      u8 6 unstated string16 index, string16 field (no stored statistics for that field: see `unstated`)
//!                      u8 7 streamed upsert: as 4, a large document read back by streaming (`INLINE_SOURCE`)
//!                      u8 8 source   u64 source file id the layer's documents came from (SOURCE_STORAGE 20)
//!                      u8 9 retained string16 index, u32 field position, string32 value, u64 memberships (`Layer::retained`)
//!                      u8 10 indexed upsert: string16 index, bytes32 key, u64 version, u8 streamed (as 7), bytes32 json,
//!                            bytes32 extracted (below)
//!                      u8 11 table   string16 index, u32 field position, u8 kind (0 values, 1 words), u32 n,
//!                            n × string32, ascending
//! u32 CRC32C of every byte before it, u32 "SDFT"
//! ```
//! Events come first, then tables, then entries in (index, key) order: an entry always postdates its index's last
//! clear/delete.
//!
//! Format 2 keeps what a document's indexing extracted next to its JSON (record 10), so opening a database rebuilds the
//! postings without parsing or analyzing any JSON. `extracted` = `varint fields`, per field `u8 flags` (1 present,
//! 2 values follow, 4 text follows); values: `varint n`, n × `varint` gap between ascending positions in the field's
//! values table; text: `varint length, varint n`, n × (`varint` gap between ascending positions in the field's words
//! table, `varint` count). Tables hold the distinct values / words the segment's documents use. Format 1 files (and
//! documents without extracted values: the segment role's raw documents) use records 4 and 7 and are analyzed at open.

use crate::error::{Error, Result};
use crate::hot::{Doc, Key};
use crate::wire::{Cursor, Writer};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

pub const MAGIC: u32 = u32::from_le_bytes(*b"SDSG");
pub const FOOTER: u32 = u32::from_le_bytes(*b"SDFT");
/// An uploaded document up to this size (one streamed piece) is stored inline once its layer becomes a segment; a
/// larger one stays streamed after a reopen too.
pub const INLINE_SOURCE: usize = 262_144;

#[derive(Debug, Clone)]
pub enum Event {
    /// The createIndex mutation bytes.
    Create(Vec<u8>),
    Delete(String),
    Clear(String),
}

#[derive(Debug, Clone, Default)]
pub struct Layer {
    pub events: Vec<Event>,
    pub entries: BTreeMap<(String, Key), Option<Arc<Doc>>>,
    /// Our estimate of the layer's memory (`needs_segment*`, MEMORY.activeLayer): see `doc_bytes`.
    pub bytes: u64,
    /// (index, field) whose stored statistics (DUMP stored*) the segment does not carry: range/sort fields none of its
    /// documents has a value of, and fields with too many distinct values. Written at freeze, unioned by compaction.
    pub unstated: BTreeSet<(String, String)>,
    /// A write landed that left no record (a delete of a missing key): the layer still freezes.
    pub dirty: bool,
    /// Per index, the terms of versions this layer held that were replaced while a transaction could still read them:
    /// their postings stay in the layer until no reader needs them, and DUMP counts them (not stored statistics).
    pub retained: BTreeMap<String, Terms>,
    /// The versions behind `retained` while the layer is active: (index, version id, write clock when it was replaced,
    /// indexed values). A freeze keeps only those an open reader still needs (`prune_retained`).
    pub retained_versions: Vec<(String, u64, u64, Vec<Vec<String>>)>,
}

/// (field position, canonical value) → memberships.
pub type Terms = BTreeMap<(usize, String), u64>;

/// The index a createIndex mutation names.
pub fn create_name(m: &[u8]) -> String {
    let mut c = Cursor::new(m);
    c.u8().ok().and_then(|_| c.string16().ok()).unwrap_or_default().to_string()
}

/// Bytes a document is charged in a hot layer: its JSON, a fixed 272 for the map entry and bookkeeping, and 64 per
/// indexed value. ponytail: an estimate, not allocator truth; it only decides when the 64 MiB hot rule asks for a freeze.
pub fn doc_bytes(d: &Doc) -> u64 { 272 + d.json.len() as u64 + 64 * d.values.iter().map(|v| v.len() as u64).sum::<u64>() }

impl Layer {
    pub fn is_empty(&self) -> bool { !self.dirty && self.events.is_empty() && self.entries.is_empty() }
    pub fn put(&mut self, index: &str, key: Key, doc: Option<Arc<Doc>>) {
        let add = doc.as_ref().map_or(0, |d| doc_bytes(d));
        if let Some(Some(old)) = self.entries.insert((index.to_string(), key), doc) { self.bytes -= doc_bytes(&old); }
        self.bytes += add;
    }
    /// A clear or an index deletion supersedes everything the layer holds for that index.
    pub fn event(&mut self, e: Event) {
        if let Event::Delete(i) | Event::Clear(i) = &e {
            let gone: Vec<_> = self.entries.range((i.clone(), Vec::new())..).take_while(|((n, _), _)| n == i).map(|(k, _)| k.clone()).collect();
            for k in gone { if let Some(Some(d)) = self.entries.remove(&k) { self.bytes -= doc_bytes(&d); } }
        }
        self.events.push(e);
        self.bytes += 32; // a schema event is charged a little, so a layer holding only one is not "empty" to needs_segment
    }
    /// Keep the postings of the version of `key` this layer holds if a reader that sees versions up to `visible` can see it.
    /// `clock`: the write clock now (when the version is replaced).
    pub fn retain(&mut self, index: &str, key: &[u8], visible: u64, clock: u64) {
        let Some(Some(d)) = self.entries.get(&(index.to_string(), key.to_vec())) else { return };
        if d.version > visible { return; }
        let t = self.retained.entry(index.to_string()).or_default();
        for (i, set) in d.values.iter().enumerate() { for v in set { *t.entry((i, v.clone())).or_default() += 1; } }
        self.retained_versions.push((index.to_string(), d.version, clock, d.values.clone()));
    }
    /// At freeze: keep the retained versions `needed(version, replaced at)` says a reader still needs.
    pub fn prune_retained(&mut self, needed: impl Fn(u64, u64) -> bool) {
        self.retained.clear();
        for (i, v, at, values) in std::mem::take(&mut self.retained_versions) {
            if !needed(v, at) { continue; }
            let t = self.retained.entry(i).or_default();
            for (p, set) in values.iter().enumerate() { for x in set { *t.entry((p, x.clone())).or_default() += 1; } }
        }
    }
    /// Distinct (field, value) terms and memberships of the layer's documents in one index (DUMP).
    pub fn terms(&self, index: &str) -> BTreeMap<(usize, String), u64> {
        let mut t = BTreeMap::new();
        for ((_, _), d) in self.entries.range((index.to_string(), Vec::new())..).take_while(|((n, _), _)| n == index) {
            if let Some(d) = d { for (i, set) in d.values.iter().enumerate() { for v in set { *t.entry((i, v.clone())).or_default() += 1; } } }
        }
        for (k, n) in self.retained.get(index).into_iter().flatten() { *t.entry(k.clone()).or_default() += n; }
        t
    }
    /// Indexes the segment has a section for: it created or cleared them, or holds a version or tombstone of theirs.
    pub fn touched(&self) -> BTreeSet<String> {
        let mut t: BTreeSet<String> = self.entries.keys().map(|(i, _)| i.clone()).collect();
        for e in &self.events { match e { Event::Create(m) => { t.insert(create_name(m)); } Event::Clear(i) => { t.insert(i.clone()); } Event::Delete(_) => {} } }
        t.extend(self.unstated.iter().map(|(i, _)| i.clone()));
        t
    }
    pub fn docs(&self, index: &str) -> usize {
        self.entries.range((index.to_string(), Vec::new())..).take_while(|((n, _), _)| n == index).filter(|(_, d)| d.is_some()).count()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Header { pub id: u64, pub min_commit_seq: u64, pub max_commit_seq: u64, pub allocated_versions: u64 }

/// A decoded segment: the header and its records (documents still as JSON; the caller rebuilds them against its indexes).
/// Documents, index names and keys of upserts and removals borrow from the file's bytes (opening a database parses
/// every record once; owned copies are made only where something keeps them).
pub struct Decoded<'a> {
    pub header: Header,
    pub records: Vec<Record<'a>>,
}
pub enum Record<'a> {
    Create(Vec<u8>), Delete(String), Clear(String), Unstated(String, String),
    /// `extracted`: format 2's indexing data (`extract` reads it against the segment's tables).
    Upsert { index: &'a str, key: &'a [u8], version: u64, json: &'a [u8], streamed: bool, extracted: Option<&'a [u8]> },
    Remove { index: &'a str, key: &'a [u8] }, Source(u64), Retained { index: String, field: usize, value: String, count: u64 },
    Table { index: String, field: usize, words: bool, entries: Vec<String> },
}

/// A document's indexing data read back from a segment: per field present, values (and their positions in the values
/// table), BM25 length, and (word table position, count) ascending by position.
pub struct Extracted { pub present: Vec<bool>, pub values: Vec<Vec<String>>, pub lens: Vec<u32>, pub terms: Vec<Vec<(u32, u32)>>, pub positions: Vec<Vec<u32>> }

fn varint(w: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 { w.push(v as u8 | 0x80); v >>= 7; }
    w.push(v as u8);
}
/// A reader of `extracted` blobs: bytes and varints (opening a database reads millions).
struct Blob<'a> { b: &'a [u8], at: usize }

impl Blob<'_> {
    fn bad() -> Error { Error::corruption("segment file is damaged: extracted values do not match their tables") }
    #[inline]
    fn u8(&mut self) -> Result<u8> { let x = *self.b.get(self.at).ok_or_else(Self::bad)?; self.at += 1; Ok(x) }
    #[inline]
    fn varint(&mut self) -> Result<u64> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.u8()?;
            v |= ((b & 0x7f) as u64) << shift;
            if b < 0x80 { return Ok(v); }
        }
        Err(Self::bad())
    }
    /// A count of items of at least `min` bytes each that the rest can hold.
    fn counted(&mut self, min: usize) -> Result<usize> {
        let n = self.varint()? as usize;
        if n.saturating_mul(min) > self.b.len() - self.at { return Err(Self::bad()); }
        Ok(n)
    }
}

/// Read an `extracted` blob. `table(field)` gives the segment's values table for a field of the document's index;
/// word positions are left to the caller (who maps them through the words table).
pub fn extract<'t>(data: &[u8], table: impl Fn(usize) -> &'t [String]) -> Result<Extracted> {
    let bad = || Error::corruption("segment file is damaged: extracted values do not match their tables");
    let mut c = Blob { b: data, at: 0 };
    let n = c.counted(1)?;
    let mut x = Extracted { present: Vec::with_capacity(n), values: Vec::with_capacity(n), lens: vec![0; n], terms: Vec::with_capacity(n), positions: Vec::with_capacity(n) };
    for p in 0..n {
        let flags = c.u8()?;
        x.present.push(flags & 1 != 0);
        let (mut vals, mut at_list) = (Vec::new(), Vec::new());
        if flags & 2 != 0 {
            let t = table(p);
            let k = c.counted(1)?;
            vals.reserve(k);
            at_list.reserve(k);
            let mut at = 0usize;
            for i in 0..k {
                at += c.varint()? as usize + (i > 0) as usize;
                vals.push(t.get(at).ok_or_else(bad)?.clone());
                at_list.push(at as u32);
            }
        }
        x.values.push(vals);
        x.positions.push(at_list);
        let mut terms = Vec::new();
        if flags & 4 != 0 {
            x.lens[p] = u32::try_from(c.varint()?).map_err(|_| bad())?;
            let k = c.counted(2)?;
            terms.reserve(k);
            let mut at = 0usize;
            for i in 0..k {
                at += c.varint()? as usize + (i > 0) as usize;
                terms.push((at as u32, u32::try_from(c.varint()?).map_err(|_| bad())?));
            }
        }
        x.terms.push(terms);
    }
    if c.at != data.len() { return Err(bad()); }
    Ok(x)
}

/// A document has extracted values to store (raw documents of the segment role do not).
fn extracted(d: &Doc) -> bool { !d.present.is_empty() }

/// Write a layer. `words(index, field)` is the dictionary its documents' term ids index (the live store's, or a
/// compaction's merged one).
pub fn encode<'w>(h: &Header, layer: &Layer, words: &dyn Fn(&str, usize) -> &'w [String]) -> Vec<u8> {
    use crate::hot::FxMap;
    // Tables: per (index, field), the distinct values / words of the layer's documents, ascending.
    let mut values: BTreeMap<(&str, usize), Vec<&str>> = BTreeMap::new();
    let mut ids: BTreeMap<(&str, usize), Vec<u32>> = BTreeMap::new();
    for ((index, _), d) in &layer.entries {
        let Some(d) = d.as_ref().filter(|d| extracted(d)) else { continue };
        for (p, set) in d.values.iter().enumerate() { if !set.is_empty() { values.entry((index, p)).or_default().extend(set.iter().map(String::as_str)); } }
        for (p, t) in d.terms.iter().enumerate() { if !t.is_empty() { ids.entry((index, p)).or_default().extend(t.iter().map(|x| x.0)); } }
        debug_assert!(d.values.len() == d.present.len() && d.lens.len() == d.present.len() && d.terms.len() == d.present.len());
    }
    let mut value_at: BTreeMap<(&str, usize), FxMap<&str, u32>> = BTreeMap::new();
    for (k, v) in &mut values {
        v.sort_unstable();
        v.dedup();
        value_at.insert(*k, v.iter().enumerate().map(|(i, s)| (*s, i as u32)).collect());
    }
    let mut word_tables: BTreeMap<(&str, usize), Vec<String>> = BTreeMap::new();
    let mut word_at: BTreeMap<(&str, usize), FxMap<u32, u32>> = BTreeMap::new();
    for (k, v) in &mut ids {
        v.sort_unstable();
        v.dedup();
        let dict = words(k.0, k.1);
        let mut w: Vec<(&str, u32)> = v.iter().map(|id| (dict[*id as usize].as_str(), *id)).collect();
        w.sort_unstable();
        word_at.insert(*k, w.iter().enumerate().map(|(i, (_, id))| (*id, i as u32)).collect());
        word_tables.insert(*k, w.into_iter().map(|(s, _)| s.to_string()).collect());
    }

    let size = layer.entries.iter().map(|((i, k), d)| 64 + i.len() + k.len() + d.as_ref().map_or(0, |d| d.json.len() + 8 * d.present.len())).sum::<usize>();
    let mut w = Writer(Vec::with_capacity(size + 4096));
    w.u32(MAGIC).u32(2).u64(h.id).u64(h.min_commit_seq).u64(h.max_commit_seq).u64(h.allocated_versions);
    let sources: BTreeSet<u64> = layer.entries.values().flatten().filter_map(|d| d.source).collect();
    let retained: usize = layer.retained.values().map(|t| t.len()).sum();
    w.u32((layer.events.len() + values.len() + word_tables.len() + layer.entries.len() + layer.unstated.len() + sources.len() + retained) as u32);
    for e in &layer.events {
        match e { Event::Create(m) => { w.u8(1).bytes32(m); } Event::Delete(i) => { w.u8(2).string16(i); } Event::Clear(i) => { w.u8(3).string16(i); } }
    }
    for ((i, p), v) in &values { w.u8(11).string16(i).u32(*p as u32).u8(0).u32(v.len() as u32); for s in v { w.string32(s); } }
    for ((i, p), v) in &word_tables { w.u8(11).string16(i).u32(*p as u32).u8(1).u32(v.len() as u32); for s in v { w.string32(s); } }
    let mut x = Vec::new();
    let mut at: Vec<u32> = Vec::new();
    let mut terms: Vec<(u32, u32)> = Vec::new();
    for ((index, key), d) in &layer.entries {
        let streamed = |d: &Doc| d.streamed && d.json.len() > INLINE_SOURCE;
        match d {
            Some(d) if extracted(d) => {
                x.clear();
                varint(&mut x, d.present.len() as u64);
                for p in 0..d.present.len() {
                    let (vals, t) = (&d.values[p], &d.terms[p]);
                    let text = d.lens[p] > 0 || !t.is_empty();
                    x.push(d.present[p] as u8 | (!vals.is_empty() as u8) << 1 | (text as u8) << 2);
                    if !vals.is_empty() {
                        let m = &value_at[&(index.as_str(), p)];
                        at.clear();
                        at.extend(vals.iter().map(|v| m[v.as_str()]));
                        varint(&mut x, at.len() as u64);
                        for (i, a) in at.iter().enumerate() { varint(&mut x, if i == 0 { *a as u64 } else { (a - at[i - 1] - 1) as u64 }); }
                    }
                    if text {
                        varint(&mut x, d.lens[p] as u64);
                        varint(&mut x, t.len() as u64);
                        if !t.is_empty() {
                            let m = &word_at[&(index.as_str(), p)];
                            terms.clear();
                            terms.extend(t.iter().map(|(id, tf)| (m[id], *tf)));
                            terms.sort_unstable();
                            for (i, (a, tf)) in terms.iter().enumerate() {
                                varint(&mut x, if i == 0 { *a as u64 } else { (a - terms[i - 1].0 - 1) as u64 });
                                varint(&mut x, *tf as u64);
                            }
                        }
                    }
                }
                w.u8(10).string16(index).bytes32(key).u64(d.version).u8(streamed(d) as u8).bytes32(d.json.as_bytes()).bytes32(&x);
            }
            Some(d) => { w.u8(if streamed(d) { 7 } else { 4 }).string16(index).bytes32(key).u64(d.version).bytes32(d.json.as_bytes()); }
            None => { w.u8(5).string16(index).bytes32(key); }
        }
    }
    for (i, f) in &layer.unstated { w.u8(6).string16(i).string16(f); }
    for id in sources { w.u8(8).u64(id); }
    for (i, t) in &layer.retained { for ((p, v), n) in t { w.u8(9).string16(i).u32(*p as u32).string32(v).u64(*n); } }
    let crc = crc32c(&w.0);
    w.u32(crc).u32(FOOTER);
    w.finish()
}

/// Check a segment file's footer, checksum and format, and read its header (not its records).
pub fn verify(b: &[u8]) -> Result<Header> {
    let bad = |why: &str| Error::corruption(format!("segment file is damaged: {why}"));
    if b.len() < 44 + 8 { return Err(bad("too short")); }
    let (body, tail) = b.split_at(b.len() - 8);
    if u32::from_le_bytes(tail[4..8].try_into().unwrap()) != FOOTER { return Err(bad("no footer")); }
    if u32::from_le_bytes(tail[0..4].try_into().unwrap()) != crc32c(body) { return Err(bad("checksum mismatch")); }
    let mut c = Cursor::new(body);
    if c.u32()? != MAGIC || !matches!(c.u32()?, 1 | 2) { return Err(bad("unknown magic or format")); }
    Ok(Header { id: c.u64()?, min_commit_seq: c.u64()?, max_commit_seq: c.u64()?, allocated_versions: c.u64()? })
}

pub fn decode(b: &[u8]) -> Result<Decoded<'_>> { verify(b)?; parse(b) }

/// `decode` of a file `verify` already accepted (its checksum is not computed again).
pub fn parse(b: &[u8]) -> Result<Decoded<'_>> {
    let bad = |why: &str| Error::corruption(format!("segment file is damaged: {why}"));
    if b.len() < 44 + 8 { return Err(bad("too short")); }
    let mut c = Cursor::new(&b[..b.len() - 8]);
    if c.u32()? != MAGIC || !matches!(c.u32()?, 1 | 2) { return Err(bad("unknown magic or format")); }
    let header = Header { id: c.u64()?, min_commit_seq: c.u64()?, max_commit_seq: c.u64()?, allocated_versions: c.u64()? };
    let n = c.u32()? as usize;
    let n = c.counted(n, 1).map_err(|_| bad("record count too large"))?;
    let mut records = Vec::with_capacity(n);
    for _ in 0..n {
        records.push(match c.u8()? {
            1 => Record::Create(c.bytes32()?.to_vec()),
            2 => Record::Delete(c.string16()?.to_string()),
            3 => Record::Clear(c.string16()?.to_string()),
            k @ (4 | 7) => Record::Upsert { index: c.string16()?, key: c.bytes32()?, version: c.u64()?, json: c.bytes32()?, streamed: k == 7, extracted: None },
            10 => Record::Upsert { index: c.string16()?, key: c.bytes32()?, version: c.u64()?, streamed: c.u8()? == 1, json: c.bytes32()?, extracted: Some(c.bytes32()?) },
            11 => {
                let (index, field, words) = (c.string16()?.to_string(), c.u32()? as usize, c.u8()? == 1);
                let n = c.u32()? as usize;
                let entries = (0..c.counted(n, 4)?).map(|_| c.string32().map(str::to_string)).collect::<Result<Vec<_>>>()?;
                Record::Table { index, field, words, entries }
            }
            5 => Record::Remove { index: c.string16()?, key: c.bytes32()? },
            6 => Record::Unstated(c.string16()?.to_string(), c.string16()?.to_string()),
            8 => Record::Source(c.u64()?),
            9 => Record::Retained { index: c.string16()?.to_string(), field: c.u32()? as usize, value: c.string32()?.to_string(), count: c.u64()? },
            _ => return Err(bad("unknown record kind")),
        });
    }
    c.finish().map_err(|_| bad("bytes after the last record"))?;
    Ok(Decoded { header, records })
}

/// CRC32C (Castagnoli, reflected 0x82F63B78): segment files and compaction masks; the worker uses it for WAL frames.
/// Slicing-by-8: eight bytes per step (opening a database checks every segment byte).
pub fn crc32c(b: &[u8]) -> u32 {
    static TABLES: std::sync::OnceLock<[[u32; 256]; 8]> = std::sync::OnceLock::new();
    let t = TABLES.get_or_init(|| {
        let mut t = [[0u32; 256]; 8];
        for (i, x) in t[0].iter_mut().enumerate() { *x = (0..8).fold(i as u32, |c, _| if c & 1 != 0 { 0x82F6_3B78 ^ (c >> 1) } else { c >> 1 }); }
        for k in 1..8 { for i in 0..256 { t[k][i] = (t[k - 1][i] >> 8) ^ t[0][(t[k - 1][i] & 0xFF) as usize]; } }
        t
    });
    let mut c = !0u32;
    let end = b.len() / 8 * 8;
    for x in b[..end].chunks(8) {
        let lo = c ^ u32::from_le_bytes(x[0..4].try_into().unwrap());
        let hi = u32::from_le_bytes(x[4..8].try_into().unwrap());
        c = t[7][(lo & 0xFF) as usize] ^ t[6][((lo >> 8) & 0xFF) as usize] ^ t[5][((lo >> 16) & 0xFF) as usize] ^ t[4][(lo >> 24) as usize]
            ^ t[3][(hi & 0xFF) as usize] ^ t[2][((hi >> 8) & 0xFF) as usize] ^ t[1][((hi >> 16) & 0xFF) as usize] ^ t[0][(hi >> 24) as usize];
    }
    for &x in &b[end..] { c = t[0][((c ^ x as u32) & 0xFF) as usize] ^ (c >> 8); }
    !c
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn crc32c_check_value() {
        assert_eq!(crc32c(b"123456789"), 0xE306_9283);
        // Slicing-by-8 agrees with the bytewise definition at every length and alignment.
        let bytewise = |b: &[u8]| !b.iter().fold(!0u32, |c, &x| (0..8).fold(c ^ x as u32, |c, _| if c & 1 != 0 { 0x82F6_3B78 ^ (c >> 1) } else { c >> 1 }));
        let data: Vec<u8> = (0..300u32).map(|i| (i.wrapping_mul(2654435761) >> 13) as u8).collect();
        for s in 0..9 { for e in (s..data.len()).step_by(7) { assert_eq!(crc32c(&data[s..e]), bytewise(&data[s..e])); } }
    }
    #[test]
    fn round_trip_and_corruption() {
        let mut l = Layer::default();
        l.event(Event::Create(vec![1, 2, 3]));
        l.put("i", vec![1], Some(Arc::new(Doc::raw(7, b"{}"))));
        l.put("i", vec![2], None);
        let h = Header { id: 3, min_commit_seq: 4, max_commit_seq: 5, allocated_versions: 7 };
        let mut b = encode(&h, &l, &|_, _| &[]);
        let d = decode(&b).unwrap();
        assert_eq!(d.header, h);
        assert_eq!(d.records.len(), 3);
        assert!(matches!(&d.records[1], Record::Upsert { version: 7, .. }));
        b[20] ^= 1;
        assert!(decode(&b).is_err());
    }
}
