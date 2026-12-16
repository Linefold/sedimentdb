//! Layers and the segment file.
//!
//! A `Layer` is the set of changes applied since the last freeze: schema events (create/delete index, clear) in order, and the
//! final state per (index, key): a document version or a tombstone. A layer whose events/entries are replayed in that
//! order over the older layers gives the newer state, so a segment is simply a layer written to a file:
//!
//! ```text
//! u32 "SDSG" magic, u32 format 1, u64 segment id, u64 min commit seq, u64 max commit seq, u64 allocated version ids
//! u32 n, n × record:   u8 1 create   bytes32 createIndex mutation (mutation op 1)
//!                      u8 2 delete   string16 index
//!                      u8 3 clear    string16 index
//!                      u8 4 upsert   string16 index, bytes32 key, u64 version, bytes32 json
//!                      u8 5 remove   string16 index, bytes32 key
//!                      u8 6 unstated string16 index, string16 field (no stored statistics for that field: see `unstated`)
//!                      u8 7 streamed upsert: as 4, a large document read back by streaming (`INLINE_SOURCE`)
//!                      u8 8 source   u64 source file id the layer's documents came from (SOURCE_STORAGE 20)
//!                      u8 9 retained string16 index, u32 field position, string32 value, u64 memberships (`Layer::retained`)
//! u32 CRC32C of every byte before it, u32 "SDFT"
//! ```
//! Events come first, then entries in (index, key) order: an entry always postdates its index's last clear/delete.

use crate::error::{Error, Result};
use crate::hot::{Doc, Key};
use crate::wire::{Cursor, Writer};
use std::collections::{BTreeMap, BTreeSet};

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
    pub entries: BTreeMap<(String, Key), Option<Doc>>,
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
    pub fn put(&mut self, index: &str, key: Key, doc: Option<Doc>) {
        let add = doc.as_ref().map_or(0, doc_bytes);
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
pub struct Decoded {
    pub header: Header,
    pub records: Vec<Record>,
}
pub enum Record { Create(Vec<u8>), Delete(String), Clear(String), Unstated(String, String), Upsert { index: String, key: Key, version: u64, json: Vec<u8>, streamed: bool }, Remove { index: String, key: Key }, Source(u64), Retained { index: String, field: usize, value: String, count: u64 } }

pub fn encode(h: &Header, layer: &Layer) -> Vec<u8> {
    let mut w = Writer::new();
    w.u32(MAGIC).u32(1).u64(h.id).u64(h.min_commit_seq).u64(h.max_commit_seq).u64(h.allocated_versions);
    let sources: BTreeSet<u64> = layer.entries.values().flatten().filter_map(|d| d.source).collect();
    let retained: usize = layer.retained.values().map(|t| t.len()).sum();
    w.u32((layer.events.len() + layer.entries.len() + layer.unstated.len() + sources.len() + retained) as u32);
    for e in &layer.events {
        match e { Event::Create(m) => { w.u8(1).bytes32(m); } Event::Delete(i) => { w.u8(2).string16(i); } Event::Clear(i) => { w.u8(3).string16(i); } }
    }
    for ((index, key), d) in &layer.entries {
        match d {
            Some(d) => { w.u8(if d.streamed && d.json.len() > INLINE_SOURCE { 7 } else { 4 }).string16(index).bytes32(key).u64(d.version).bytes32(d.json.as_bytes()); }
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

pub fn decode(b: &[u8]) -> Result<Decoded> {
    let bad = |why: &str| Error::corruption(format!("segment file is damaged: {why}"));
    if b.len() < 44 + 8 { return Err(bad("too short")); }
    let (body, tail) = b.split_at(b.len() - 8);
    if u32::from_le_bytes(tail[4..8].try_into().unwrap()) != FOOTER { return Err(bad("no footer")); }
    if u32::from_le_bytes(tail[0..4].try_into().unwrap()) != crc32c(body) { return Err(bad("checksum mismatch")); }
    let mut c = Cursor::new(body);
    if c.u32()? != MAGIC || c.u32()? != 1 { return Err(bad("unknown magic or format")); }
    let header = Header { id: c.u64()?, min_commit_seq: c.u64()?, max_commit_seq: c.u64()?, allocated_versions: c.u64()? };
    let n = c.u32()? as usize;
    let n = c.counted(n, 1).map_err(|_| bad("record count too large"))?;
    let mut records = Vec::with_capacity(n);
    for _ in 0..n {
        records.push(match c.u8()? {
            1 => Record::Create(c.bytes32()?.to_vec()),
            2 => Record::Delete(c.string16()?.to_string()),
            3 => Record::Clear(c.string16()?.to_string()),
            k @ (4 | 7) => Record::Upsert { index: c.string16()?.to_string(), key: c.bytes32()?.to_vec(), version: c.u64()?, json: c.bytes32()?.to_vec(), streamed: k == 7 },
            5 => Record::Remove { index: c.string16()?.to_string(), key: c.bytes32()?.to_vec() },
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
pub fn crc32c(b: &[u8]) -> u32 {
    static TABLE: std::sync::OnceLock<[u32; 256]> = std::sync::OnceLock::new();
    let t = TABLE.get_or_init(|| std::array::from_fn(|i| (0..8).fold(i as u32, |c, _| if c & 1 != 0 { 0x82F6_3B78 ^ (c >> 1) } else { c >> 1 })));
    !b.iter().fold(!0u32, |c, &x| t[((c ^ x as u32) & 0xFF) as usize] ^ (c >> 8))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn crc32c_check_value() { assert_eq!(crc32c(b"123456789"), 0xE306_9283); }
    #[test]
    fn round_trip_and_corruption() {
        let mut l = Layer::default();
        l.event(Event::Create(vec![1, 2, 3]));
        l.put("i", vec![1], Some(Doc::raw(7, b"{}")));
        l.put("i", vec![2], None);
        let h = Header { id: 3, min_commit_seq: 4, max_commit_seq: 5, allocated_versions: 7 };
        let mut b = encode(&h, &l);
        let d = decode(&b).unwrap();
        assert_eq!(d.header, h);
        assert_eq!(d.records.len(), 3);
        assert!(matches!(&d.records[1], Record::Upsert { version: 7, .. }));
        b[20] ^= 1;
        assert!(decode(&b).is_err());
    }
}
