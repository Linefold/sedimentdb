//! The durable side of the engine: freeze → seal → (segment role: build) → install → publish → commit,
//! `needs_segment*`, and the layer statistics DUMP and MEMORY report.
//!
//! ponytail: every live document stays in `Protocol::indexes` (the merged view queries read), so committed segments are
//! durability, read through the VFS at install (validation) and at recovery (load). A lazy, block-by-block segment
//! reader is the upgrade when databases outgrow memory.

use crate::manifest::{Manifest, SegmentDescriptor};
use crate::protocol::{tag, Protocol};
use std::collections::{BTreeMap, BTreeSet};
use sedimentdb_core::error::{Error, Result};
use sedimentdb_core::catalog::Field;
use sedimentdb_core::hot::{Doc, FxMap, IndexStore, Key};
use sedimentdb_core::segment::{self, Event, Header, Layer};
use sedimentdb_core::vfs::{Handle, Vfs};
use sedimentdb_core::wire::{Cursor, Writer};

const MIB: u64 = 1 << 20;
/// SEAL_SEGMENT_NEXT chunk limit (the worker's buffer).
const SEAL_CHUNK: usize = 262_144;
/// At most this many resident layers are kept; past it the cheapest adjacent pair is merged.
const RESIDENT_LIMIT: usize = 8;

/// The frozen layer between FREEZE_HOT and COMMIT_PREPARED_SEGMENT.
struct Frozen { header: Header, layer: Layer, installed: bool, planned: bool, bytes: u64, generation: u64, payload: (u64, [u8; 8]) }

/// A resident layer as far as statistics go: per (index, key) the indexed values of the version it holds (None = deleted),
/// and the indexes it cleared. Only used for DUMP's `distinctTerms` / `postingMemberships`.
#[derive(Default)]
pub(crate) struct Resident {
    pub(crate) entries: BTreeMap<(String, Key), Option<Vec<Vec<String>>>>,
    cleared: BTreeSet<String>,
    /// The segments it holds (SELECT_COMPACTION's resident flag looks segments up here).
    pub(crate) ids: BTreeSet<u64>,
    /// Index creations only: compaction never replaces it.
    pub(crate) schema: bool,
    /// The source file each document version it holds came from (sources.rs: kept while a resident layer holds it).
    pub(crate) sources: BTreeMap<(String, Key), u64>,
    /// Postings of versions kept for readers (`Layer::retained`): counted like its entries.
    pub(crate) retained: BTreeMap<String, segment::Terms>,
}

impl Resident {
    pub(crate) fn of(layer: &Layer, id: u64) -> Self {
        let mut r = Resident { ids: BTreeSet::from([id]), ..Resident::default() };
        for e in &layer.events { if let Event::Delete(i) | Event::Clear(i) = e { r.cleared.insert(i.clone()); } }
        for (k, d) in &layer.entries { r.entries.insert(k.clone(), d.as_ref().map(|d| d.values.clone())); }
        r.retained = layer.retained.clone();
        r.sources = layer.entries.iter().filter_map(|(k, d)| Some((k.clone(), d.as_ref()?.source?))).collect();
        r
    }
}

/// What the engine keeps of a committed segment: the keys it holds a version (true) or tombstone (false) of and the
/// indexes it cleared or deleted (what it hides of older segments: compaction masks), and its stored statistics (DUMP).
#[derive(Default, Clone)]
pub(crate) struct SegmentInfo { pub keys: BTreeMap<(String, Key), bool>, pub cleared: BTreeSet<String>, pub stored: BTreeMap<String, segment::Terms> }

/// A field with more distinct values than this in one layer keeps no statistics there (they would cost more than they
/// tell): no stored statistics in a segment, and for a range/sort field no DUMP term counts either.
pub(crate) const MAX_FIELD_TERMS: usize = 1024;

/// (distinct terms, memberships) of one layer's (field position, count) terms, without range/sort fields past the limit.
fn layer_counts(terms: impl Iterator<Item = (usize, u64)>, fields: &[Field]) -> (u64, u64) {
    let mut per: BTreeMap<usize, (u64, u64)> = BTreeMap::new();
    for (p, n) in terms { let e = per.entry(p).or_default(); e.0 += 1; e.1 += n; }
    per.into_iter().filter(|(p, (d, _))| !(*d as usize > MAX_FIELD_TERMS && fields.get(*p).is_some_and(|f| f.range || f.sort))).fold((0, 0), |a, (_, (d, m))| (a.0 + d, a.1 + m))
}

/// The documents a layer holds of index `i`.
fn layer_docs<'a>(layer: &'a Layer, i: &str) -> Vec<&'a Doc> {
    layer.entries.range((i.to_string(), Vec::new())..).take_while(|((n, _), _)| n == i).filter_map(|(_, d)| d.as_deref()).collect()
}

/// Per (index, field): the values of a layer's documents with their memberships, when the caller counted them.
pub(crate) type Counted<'c> = dyn Fn(&str, usize) -> Option<Vec<(&'c str, u64)>> + 'c;

/// The documents' values of field `p` with their memberships.
fn doc_values<'a: 'b, 'b>(docs: &'b [&'a Doc], p: usize) -> impl Iterator<Item = (&'a str, u64)> + 'b {
    docs.iter().copied().flat_map(move |d| d.values.get(p).into_iter().flatten().map(|v| (v.as_str(), 1)))
}

/// The distinct values of field `p` with their memberships over the documents' `values` and the retained versions, or
/// None once there are more than `MAX_FIELD_TERMS`.
fn field_terms<'a>(values: impl Iterator<Item = (&'a str, u64)>, retained: Option<&'a segment::Terms>, p: usize) -> Option<FxMap<&'a str, u64>> {
    let mut m: FxMap<&str, u64> = FxMap::default();
    let kept = retained.into_iter().flatten().filter(|((q, _), _)| *q == p).map(|((_, v), n)| (v.as_str(), *n));
    for (v, n) in values.chain(kept) {
        *m.entry(v).or_default() += n;
        if m.len() > MAX_FIELD_TERMS { return None; }
    }
    Some(m)
}

/// Fields of the indexes a layer has a section for that keep no stored statistics: range/sort fields none of its
/// documents has a value of, and any field with more than `MAX_FIELD_TERMS` distinct values.
pub(crate) fn empty_ordered_fields(layer: &Layer, indexes: &BTreeMap<String, IndexStore>) -> BTreeSet<(String, String)> {
    let mut out = BTreeSet::new();
    for i in layer.touched() {
        let Some(store) = indexes.get(&i) else { continue };
        let docs = layer_docs(layer, &i);
        for (p, f) in store.index.fields.iter().enumerate() {
            if field_terms(doc_values(&docs, p), layer.retained.get(&i), p).is_none_or(|m| (f.range || f.sort) && m.is_empty()) { out.insert((i.clone(), f.name.clone())); }
        }
    }
    out
}

impl SegmentInfo {
    /// `indexes` = the live indexes (field definitions for the stored statistics).
    pub(crate) fn of(layer: &Layer, indexes: &BTreeMap<String, IndexStore>) -> Self {
        let mut info = Self::stats(layer, indexes, &|_, _| None);
        info.keys = layer.entries.iter().map(|(k, d)| (k.clone(), d.is_some())).collect();
        info
    }
    /// As `of`, taking the layer's keys. `counted(index, field)`: the values of the layer's documents with their
    /// memberships when the caller counted them already (recovery, from the segment's tables).
    pub(crate) fn of_owned<'c>(layer: Layer, indexes: &BTreeMap<String, IndexStore>, counted: &Counted<'c>) -> Self {
        let mut info = Self::stats(&layer, indexes, counted);
        info.keys = layer.entries.into_iter().map(|(k, d)| (k, d.is_some())).collect();
        info
    }
    fn stats<'c>(layer: &Layer, indexes: &BTreeMap<String, IndexStore>, counted: &Counted<'c>) -> Self {
        let mut cleared = BTreeSet::new();
        for e in &layer.events { if let Event::Delete(i) | Event::Clear(i) = e { cleared.insert(i.clone()); } }
        let mut stored = BTreeMap::new();
        for i in layer.touched() {
            let Some(store) = indexes.get(&i) else { continue };
            let docs = layer_docs(layer, &i);
            let mut t = segment::Terms::new();
            for (p, f) in store.index.fields.iter().enumerate() {
                // Fields the layer already knows keep no statistics; the rest unless `empty_ordered_fields` says so.
                if layer.unstated.contains(&(i.clone(), f.name.clone())) { continue; }
                let m = match counted(&i, p) {
                    Some(c) => field_terms(c.into_iter(), layer.retained.get(&i), p).map(|m| m.into_iter().map(|(v, n)| (v.to_string(), n)).collect::<Vec<_>>()),
                    None => field_terms(doc_values(&docs, p), layer.retained.get(&i), p).map(|m| m.into_iter().map(|(v, n)| (v.to_string(), n)).collect()),
                };
                let Some(m) = m else { continue };
                t.extend(m.into_iter().map(|(v, n)| ((p, v), n)));
            }
            stored.insert(i, t);
        }
        SegmentInfo { keys: BTreeMap::new(), cleared, stored }
    }
}

#[derive(Default)]
pub struct Durable {
    /// Changes since the last freeze.
    pub active: Layer,
    frozen: Option<Frozen>,
    /// The frozen payload being streamed by SEAL_SEGMENT_NEXT, and how far.
    streaming: Option<(Vec<u8>, usize)>,
    /// Committed segments, in manifest order, and what the engine keeps of each.
    pub segments: Vec<SegmentDescriptor>,
    pub(crate) info: Vec<SegmentInfo>,
    pub(crate) resident: Vec<Resident>,
    /// DUMP's segmentCount: the recovered segments plus every publication since (a compaction leaves it alone).
    pub(crate) published: u32,
    /// Engine role: an installed compaction output waiting for publication (compaction.rs).
    pub(crate) compacted: Option<crate::compaction::Installed>,
    /// Segment role: fields per index with whether they are range/sort (CONFIGURE_CATALOG), for a compaction output's
    /// stored statistics.
    pub(crate) fields: BTreeMap<String, Vec<(String, bool)>>,
    /// Segment role: the compaction job between START and FINISH (compaction.rs).
    pub(crate) job: Option<crate::compaction::Job>,
    /// Source files, uploads, streamed reads (sources.rs).
    pub(crate) sources: crate::sources::Sources,
}

pub(crate) fn read_file(vfs: &mut dyn Vfs, h: Handle) -> Result<Vec<u8>> {
    let io = || Error::corruption(format!("reading file handle {h} failed"));
    let n = vfs.size(h).map_err(|_| io())?;
    let mut b = vec![0; usize::try_from(n).map_err(|_| io())?];
    if !b.is_empty() && vfs.read(h, 0, &mut b).map_err(|_| io())? != b.len() { return Err(io()); }
    Ok(b)
}

impl Durable {
    fn segment_ids_match(&self, m: &Manifest) -> bool { m.segments.iter().map(|s| s.id).eq(self.segments.iter().map(|s| s.id)) }

    /// Account a layer that just became a segment: stored statistics, and (live path) a new resident layer.
    pub(crate) fn add_segment(&mut self, d: SegmentDescriptor, layer: &Layer, resident: bool, indexes: &BTreeMap<String, IndexStore>) {
        self.add_info(d, SegmentInfo::of(layer, indexes));
        if !resident { return; }
        // Index creations published with documents stay a resident layer of their own, which no compaction replaces:
        // the schema outlives any merge of the data.
        let creates = layer.events.iter().any(|e| matches!(e, Event::Create(_)));
        if creates { self.resident.push(Resident { ids: BTreeSet::from([d.id]), schema: true, ..Resident::default() }); }
        if !creates || !layer.entries.is_empty() || layer.events.iter().any(|e| !matches!(e, Event::Create(_))) { self.resident.push(Resident::of(layer, d.id)); }
        self.limit_resident();
    }

    /// Account a recovered segment (never resident).
    pub(crate) fn add_info(&mut self, d: SegmentDescriptor, info: SegmentInfo) {
        self.segments.push(d);
        self.info.push(info);
        self.published += 1;
    }

    pub(crate) fn limit_resident(&mut self) {
        while self.resident.len() > RESIDENT_LIMIT {
            // ponytail: "cheapest" = fewest entries, not bytes; it only shapes DUMP's diagnostics.
            let i = (0..self.resident.len() - 1).min_by_key(|&i| self.resident[i].entries.len() + self.resident[i + 1].entries.len()).unwrap();
            let b = self.resident.remove(i + 1);
            let masked = |k: &(String, Key), newer: &[Resident]| newer.iter().any(|n| n.cleared.contains(&k.0) || n.entries.contains_key(k));
            let (older, newer) = self.resident.split_at_mut(i + 1);
            let a = &mut older[i];
            a.entries.retain(|k, _| !b.entries.contains_key(k) && !b.cleared.contains(&k.0) && !masked(k, newer));
            a.entries.extend(b.entries.into_iter().filter(|(k, _)| !masked(k, newer)));
            a.cleared.extend(b.cleared);
            a.ids.extend(b.ids);
            a.sources.extend(b.sources);
            for (i, t) in b.retained { let at = a.retained.entry(i).or_default(); for (k, n) in t { *at.entry(k).or_default() += n; } }
            let kept = &a.entries;
            a.sources.retain(|k, _| matches!(kept.get(k), Some(Some(_))));
            a.schema &= b.schema;
        }
    }

    /// DUMP per index: activeTerms, distinctTerms, postingMemberships, storedTerms, storedPostingMemberships.
    /// `fields` = the index's fields (range/sort ones past `MAX_FIELD_TERMS` distinct values in a layer are not counted).
    pub fn index_stats(&self, index: &str, fields: &[Field]) -> [u64; 5] {
        let count = |t: &BTreeMap<(usize, String), u64>| layer_counts(t.iter().map(|((p, _), n)| (*p, *n)), fields);
        let (active, mut distinct, mut memberships) = { let (d, m) = count(&self.active.terms(index)); (d, d, m) };
        if let Some(f) = &self.frozen { let (d, m) = count(&f.layer.terms(index)); distinct += d; memberships += m; }
        for r in &self.resident {
            let mut t: BTreeMap<(usize, &str), u64> = BTreeMap::new();
            for (_, v) in r.entries.range((index.to_string(), Vec::new())..).take_while(|((n, _), _)| n == index) {
                for (i, set) in v.iter().flatten().enumerate() { for s in set { *t.entry((i, s)).or_default() += 1; } }
            }
            for ((i, s), n) in r.retained.get(index).into_iter().flatten() { *t.entry((*i, s)).or_default() += n; }
            let (d, m) = layer_counts(t.iter().map(|((p, _), n)| (*p, *n)), fields);
            distinct += d;
            memberships += m;
        }
        let (mut terms, mut sm) = (BTreeSet::new(), 0);
        for t in self.info.iter().filter_map(|i| i.stored.get(index)) { sm += t.values().sum::<u64>(); terms.extend(t.keys()); }
        [active, distinct, memberships, terms.len() as u64, sm]
    }

    pub(crate) fn frozen_layer(&self) -> Option<&Layer> { self.frozen.as_ref().map(|f| &f.layer) }

    /// DUMP's segmentCount: committed segments plus a frozen one.
    pub fn segment_count(&self) -> u32 { self.published + self.frozen.is_some() as u32 }

    pub(crate) fn reset(&mut self) { *self = Durable::default(); }
}

impl Protocol {
    /// The segment, recovery and diagnostics commands; None for any other tag.
    pub(crate) fn durable_execute(&mut self, t: u16, payload: &[u8]) -> Option<Result<Vec<u8>>> {
        let mut c = Cursor::new(payload);
        Some(match t {
            tag::FREEZE_HOT => self.freeze_hot(&mut c),
            tag::SEAL_SEGMENT_NEXT => c.finish().and_then(|_| self.seal_next()),
            tag::SEAL_SEGMENT_ABORT => c.finish().and_then(|_| match self.durable.streaming.take() {
                Some(_) => Ok(Vec::new()),
                None => Err(Error::corruption("no frozen segment is being sealed")),
            }),
            tag::INSTALL_VFS_SEGMENT => self.install_segment(&mut c),
            tag::PLAN_SEGMENT_PUBLICATION => self.plan_segment_publication(&mut c),
            tag::COMMIT_PREPARED_SEGMENT => self.commit_prepared_segment(&mut c),
            tag::REFERENCED_SEGMENTS => {
                if !payload.is_empty() { return Some(Err(Error::invalid("referenced-segments takes no payload"))); }
                let mut ids: Vec<u64> = self.durable.segments.iter().map(|s| s.id).collect();
                ids.sort();
                let mut w = Writer::new();
                w.u32(ids.len() as u32);
                for id in ids { w.u64(id); }
                Ok(w.finish())
            }
            tag::PLAN_RECOVERY => self.plan_recovery(&mut c),
            tag::SELECT_COMPACTION | tag::START_COMPACTION | tag::STEP_COMPACTION | tag::FINISH_COMPACTION | tag::ABORT_COMPACTION
            | tag::INSTALL_COMPACTED_VFS_SEGMENT | tag::PLAN_COMPACTION_PUBLICATION | tag::COMMIT_COMPACTION => self.compaction(t, &mut c),
            tag::RECOVER_DURABLE_STATE => self.recover_durable_state(&mut c),
            tag::SOURCE_STORAGE => self.source_storage(&mut c),
            // Segment role, before a build: the catalog the frozen payload was written under. Our payload carries its
            // own index definitions, so there is nothing to keep. ponytail: not validated.
            tag::CONFIGURE_CATALOG => self.configure_catalog(&mut c),
            tag::MEMORY => c.finish().map(|_| self.memory()),
            // Segments are read whole, never through a block cache, so every cache counter is 0.
            tag::VFS_CACHE_METRICS => c.finish().map(|_| vec![0; 32]),
            tag::QUERY_METRICS => c.finish().map(|_| vec![0; 29 * 8]),
            _ => return None,
        })
    }

    /// CONFIGURE_CATALOG = 64 (segment role): `u32 version, string32 fingerprint, u32 n, n × (u32 id, string16 name, u8 key,
    /// u32 f, f × (u32 id, string16 name, u8 type, u8 cardinality, u8 range, u8 sort, u8 analyzer))`. A frozen payload or
    /// segment of ours carries its own index definitions; compaction needs which fields are range/sort.
    fn configure_catalog(&mut self, c: &mut Cursor) -> Result<Vec<u8>> {
        c.u32()?;
        c.string32()?;
        let mut all = BTreeMap::new();
        for _ in 0..c.u32()? {
            c.u32()?;
            let name = c.string16()?.to_string();
            c.u8()?;
            let mut fields = Vec::new();
            for _ in 0..c.u32()? {
                c.u32()?;
                let f = c.string16()?.to_string();
                c.u8()?; c.u8()?;
                let (range, sort) = (c.u8()?, c.u8()?);
                c.u8()?;
                fields.push((f, range != 0 || sort != 0));
            }
            all.insert(name, fields);
        }
        c.finish()?;
        self.durable.fields = all;
        Ok(Vec::new())
    }

    /// FREEZE_HOT = 86: `Manifest, u64 durableCommitSeq` → empty (nothing to freeze), or `u64 id, u64 min, u64 max,
    /// u64 payloadBytes, u32 n, n × string16 index`. The index list asks the worker for per-index source records; this
    /// engine keeps large documents in its own segments, so it is always empty.
    fn freeze_hot(&mut self, c: &mut Cursor) -> Result<Vec<u8>> {
        let m = Manifest::decode(c)?;
        let durable = c.u64()?;
        c.finish()?;
        if durable < m.last_commit_seq { return Err(Error::invalid(format!("durable commit {durable} is behind the manifest's {}", m.last_commit_seq))); }
        if durable == m.last_commit_seq { return Ok(Vec::new()); }
        if !self.durable.segment_ids_match(&m) { return Err(Error::invalid("freeze manifest lists other segments than the engine holds")); }
        if self.durable.frozen.is_some() { return Err(Error::corruption("a frozen segment is still waiting to be published")); }
        if self.durable.active.is_empty() { return Ok(Vec::new()); }
        let id = self.durable.segments.iter().map(|s| s.id).max().unwrap_or(0).checked_add(1).ok_or_else(|| Error::corruption("segment ids are exhausted"))?;
        let header = Header { id, min_commit_seq: m.last_commit_seq + 1, max_commit_seq: durable, allocated_versions: self.allocated_versions };
        let mut layer = std::mem::take(&mut self.durable.active);
        layer.prune_retained(|v, at| self.reader_needs(v, at));
        layer.unstated = empty_ordered_fields(&layer, &self.indexes);
        let indexes = &self.indexes;
        let payload = segment::encode(&header, &layer, &|i, p| indexes.get(i).map_or(&[][..], |s| s.text[p].words()));
        let mut w = Writer::new();
        w.u64(id).u64(header.min_commit_seq).u64(durable).u64(payload.len() as u64).u32(0);
        // Its length and checksum: what install checks the file against.
        let sealed = (payload.len() as u64, payload[payload.len() - 8..].try_into().unwrap());
        self.durable.streaming = Some((payload, 0));
        let generation = self.durable.sources.generation;
        self.durable.sources.generation += 1;
        self.durable.frozen = Some(Frozen { header, layer, installed: false, planned: false, bytes: 0, generation, payload: sealed });
        self.wal_bytes = 0;
        Ok(w.finish())
    }

    fn seal_next(&mut self) -> Result<Vec<u8>> {
        let (payload, at) = self.durable.streaming.as_mut().ok_or_else(|| Error::corruption("no frozen segment is being sealed"))?;
        let end = (*at + SEAL_CHUNK).min(payload.len());
        let chunk = payload[*at..end].to_vec();
        *at = end;
        if end == payload.len() { self.durable.streaming = None; }
        Ok(chunk)
    }

    /// INSTALL_VFS_SEGMENT = 62: `u64 id, u64 bytes, u32 handle, bytes32 sourceRecord` → `u64 id, u8 kept`. The file is
    /// read back through the VFS and must be the frozen segment, whole: intact (checksum), with its header, length and
    /// checksum. Source records are never kept (`kept` = 0).
    fn install_segment(&mut self, c: &mut Cursor) -> Result<Vec<u8>> {
        let (id, bytes, handle) = (c.u64()?, c.u64()?, c.u32()?);
        c.bytes32()?;
        c.finish()?;
        let mismatch = || Error::corruption(format!("file for segment {id} does not hold the frozen segment"));
        let Some(f) = self.durable.frozen.as_ref().filter(|f| f.header.id == id) else { return Err(mismatch()) };
        let vfs = self.vfs.as_deref_mut().ok_or_else(mismatch)?;
        let file = read_file(vfs, handle).map_err(|_| mismatch())?;
        let ok = file.len() as u64 == bytes && (bytes, &file[file.len().saturating_sub(8)..]) == (f.payload.0, &f.payload.1[..]) && segment::verify(&file).is_ok_and(|h| h == f.header);
        if !ok { return Err(mismatch()); }
        let f = self.durable.frozen.as_mut().unwrap();
        f.installed = true;
        f.bytes = bytes;
        let mut w = Writer::new();
        w.u64(id).u8(0);
        Ok(w.finish())
    }

    /// PLAN_SEGMENT_PUBLICATION = 55: `Manifest, SegmentDescriptor, bytes32 sourceRecord (empty), u64 newWalSalt` →
    /// Publication: the next manifest (id + 1, WAL id + 1 with the new salt, lastCommitSeq = the segment's max), its
    /// JSON, no masks.
    fn plan_segment_publication(&mut self, c: &mut Cursor) -> Result<Vec<u8>> {
        let m = Manifest::decode(c)?;
        let d = SegmentDescriptor::decode(c)?;
        let record = c.bytes32()?;
        let salt = c.u64()?;
        c.finish()?;
        if !record.is_empty() { return Err(Error::invalid("publication carries a source record; this engine never makes one")); }
        let bad = || Error::corruption("publication does not follow the frozen segment and the engine's manifest");
        let f = self.durable.frozen.as_mut().ok_or_else(bad)?;
        let h = f.header;
        if (d.id, d.min_commit_seq, d.max_commit_seq) != (h.id, h.min_commit_seq, h.max_commit_seq) || d.bytes == 0 || salt == 0 { return Err(bad()); }
        if !m.segments.iter().map(|s| s.id).eq(self.durable.segments.iter().map(|s| s.id)) { return Err(bad()); }
        let mut next = Manifest {
            id: m.id.checked_add(1).ok_or_else(bad)?,
            last_commit_seq: d.max_commit_seq,
            active_wal_id: m.active_wal_id.checked_add(1).ok_or_else(bad)?,
            active_wal_salt: salt,
            segments: m.segments,
        };
        next.segments.push(d);
        self.durable.frozen.as_mut().unwrap().planned = true;
        let mut w = Writer::new();
        next.encode(&mut w);
        w.bytes32(next.to_json().as_bytes()).u32(0);
        Ok(w.finish())
    }

    /// COMMIT_PREPARED_SEGMENT = 9: `u64 id` → `u64 id, u32 segmentCount`. The frozen layer becomes a segment (resident).
    fn commit_prepared_segment(&mut self, c: &mut Cursor) -> Result<Vec<u8>> {
        let id = c.u64()?;
        c.finish()?;
        let f = self.durable.frozen.as_ref().ok_or_else(|| Error::corruption("no segment is prepared"))?;
        if f.header.id != id { return Err(Error::corruption(format!("the prepared segment is {}, not {id}", f.header.id))); }
        if !f.installed { return Err(Error::corruption(format!("segment {id} was not installed{}", if f.planned { " before publication" } else { "" }))); }
        let f = self.durable.frozen.take().unwrap();
        self.durable.sources.published(f.generation);
        let h = f.header;
        self.durable.add_segment(SegmentDescriptor { id, bytes: f.bytes, min_commit_seq: h.min_commit_seq, max_commit_seq: h.max_commit_seq }, &f.layer, true, &self.indexes);
        let mut w = Writer::new();
        w.u64(id).u32(self.durable.published);
        Ok(w.finish())
    }

    /// MEMORY = 93: 13 × u64: budget, headroom, hot bytes (active + frozen, active, frozen), 0, resident layers, zeros.
    /// Byte figures are estimates (`segment::doc_bytes`).
    fn memory(&self) -> Vec<u8> {
        let active = self.durable.active.bytes;
        let frozen = self.durable.frozen.as_ref().map_or(0, |f| f.layer.bytes);
        let mut w = Writer::new();
        for v in [512 * MIB, 192 * MIB, active + frozen, active, frozen, 0, self.durable.resident.len() as u64, 0, 0, 0, 0, 0, 0] { w.u64(v); }
        w.finish()
    }

    /// `sedimentdb_needs_segment`: a freeze is due (8 MiB of WAL or 64 MiB of hot layer since the last one).
    pub fn needs_segment(&self) -> bool {
        !self.durable.active.is_empty() && (self.wal_bytes >= 8 * MIB || self.durable.active.bytes >= 64 * MIB)
    }
    /// `needs_segment_before_write` / `_before_frame`: freeze before admitting `frame_bytes` more WAL and `source_bytes`.
    pub fn needs_segment_before_sources(&self, frame_bytes: u32, source_bytes: u64) -> bool {
        let f = frame_bytes as u64;
        !self.durable.active.is_empty() && (self.wal_bytes.saturating_add(f) > 96 * MIB || source_bytes > 96 * MIB || self.durable.active.bytes.saturating_add(f) > 64 * MIB)
    }

    /// Record an applied mutation in the active layer (called by `prepare_write` for every mutation it applies).
    pub(crate) fn record(&mut self, e: Option<Event>, entry: Option<(&str, Key, Option<std::sync::Arc<sedimentdb_core::hot::Doc>>)>) {
        if let Some(e) = e { self.durable.active.event(e); }
        if let Some((i, k, d)) = entry { self.durable.active.put(i, k, d); }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{cell::RefCell, collections::HashMap, rc::Rc};
    use sedimentdb_core::vfs::VfsError;

    #[derive(Clone, Default)]
    struct MemVfs(Rc<RefCell<HashMap<Handle, Vec<u8>>>>);
    impl Vfs for MemVfs {
        fn size(&mut self, h: Handle) -> std::result::Result<u64, VfsError> { self.0.borrow().get(&h).map(|f| f.len() as u64).ok_or(VfsError) }
        fn read(&mut self, h: Handle, at: u64, buf: &mut [u8]) -> std::result::Result<usize, VfsError> {
            let files = self.0.borrow(); let f = files.get(&h).ok_or(VfsError)?;
            buf.copy_from_slice(f.get(at as usize..at as usize + buf.len()).ok_or(VfsError)?); Ok(buf.len())
        }
        fn write(&mut self, _: Handle, _: u64, _: &[u8]) -> std::result::Result<usize, VfsError> { Err(VfsError) }
        fn flush(&mut self, _: Handle) -> std::result::Result<(), VfsError> { Ok(()) }
        fn truncate(&mut self, _: Handle, _: u64) -> std::result::Result<(), VfsError> { Err(VfsError) }
    }
    fn call(p: &mut Protocol, t: u16, payload: &[u8]) -> Vec<u8> {
        let mut f = Writer::new();
        f.u32(1).u32(payload.len() as u32).u16(t).bytes(payload);
        let r = p.dispatch(&f.finish());
        assert_eq!(r.status, 0, "tag {t}: {}", String::from_utf8_lossy(&r.bytes));
        r.bytes
    }
    fn upsert(key: u8, json: &str) -> Vec<u8> {
        let mut m = Writer::new();
        m.u8(6).string16("t").bytes32(&[0, 0, 0, 0, 0, 0, 0, key]).bytes32(json.as_bytes());
        let mut w = Writer::new();
        w.u32(1).bytes32(&m.finish());
        w.finish()
    }
    fn live(p: &Protocol) -> usize { p.indexes["t"].docs.len() }

    /// freeze → seal → install → publish → commit, then a new engine recovers the same documents from the files.
    #[test]
    fn publish_then_recover() {
        let files = MemVfs::default();
        let mut p = Protocol::new();
        p.vfs = Some(Box::new(files.clone()));
        p.schema(3, br#"{"t":{"key":{"type":"u64"},"fields":{"team":{"type":"keyword","cardinality":"many"}},"source":{}}}"#).unwrap();
        let catalog = p.schema(2, b"").unwrap();
        let initial = p.schema(4, b"").unwrap();
        p.prepare_write(&initial, 100, 0, 0, 0).unwrap();
        p.prepare_write(&upsert(1, r#"{"team":"a"}"#), 100, 0, 0, 0).unwrap();
        p.prepare_write(&upsert(2, r#"{"team":"b"}"#), 100, 0, 0, 0).unwrap();
        let base = Manifest { active_wal_id: 1, ..Manifest::default() };
        let mut req = Writer::new();
        base.encode(&mut req);
        req.u64(3);
        let head = call(&mut p, tag::FREEZE_HOT, &req.finish());
        let mut c = Cursor::new(&head);
        let (id, min, max, len) = (c.u64().unwrap(), c.u64().unwrap(), c.u64().unwrap(), c.u64().unwrap());
        assert_eq!((id, min, max), (1, 1, 3));
        let mut payload = Vec::new();
        while (payload.len() as u64) < len { payload.extend(call(&mut p, tag::SEAL_SEGMENT_NEXT, &[])); }
        files.0.borrow_mut().insert(7, payload);
        let mut inst = Writer::new();
        inst.u64(1).u64(len).u32(7).u32(0);
        assert_eq!(call(&mut p, tag::INSTALL_VFS_SEGMENT, &inst.finish()), [1, 0, 0, 0, 0, 0, 0, 0, 0]);
        let mut plan = Writer::new();
        base.encode(&mut plan);
        SegmentDescriptor { id: 1, bytes: len, min_commit_seq: 1, max_commit_seq: 3 }.encode(&mut plan);
        plan.u32(0).u64(42);
        let publication = call(&mut p, tag::PLAN_SEGMENT_PUBLICATION, &plan.finish());
        let mut c = Cursor::new(&publication);
        let next = Manifest::decode(&mut c).unwrap();
        let json = c.bytes32().unwrap().to_vec();
        assert_eq!((next.id, next.last_commit_seq, next.active_wal_id, next.active_wal_salt), (1, 3, 2, 42));
        call(&mut p, tag::COMMIT_PREPARED_SEGMENT, &1u64.to_le_bytes());
        p.prepare_write(&upsert(1, r#"{"team":"c"}"#), 100, 0, 0, 0).unwrap();
        assert_eq!(p.durable.index_stats("t", &p.indexes["t"].index.fields), [1, 3, 3, 2, 2]);

        let mut q = Protocol::new();
        q.vfs = Some(Box::new(files));
        q.schema(0, &catalog).unwrap();
        let mut rec = Writer::new();
        rec.u32(3).u8(1).string16("manifest-0000000000000001.json").u8(1).bytes32(&json);
        rec.u8(2).string16("wal-0000000000000002").u8(1).u8(1).u64(2).u64(42).u64(0);
        rec.u8(3).string16("segment-0000000000000001.seg").u8(1).u32(7);
        let out = call(&mut q, tag::RECOVER_DURABLE_STATE, &rec.finish());
        assert!(out.ends_with(&[&0u32.to_le_bytes()[..], &2u64.to_le_bytes(), &42u64.to_le_bytes(), &4u64.to_le_bytes()].concat()));
        assert_eq!((live(&q), q.allocated_versions, q.durable.segment_count()), (2, 2, 1));
        assert_eq!(q.indexes["t"].docs[&vec![0, 0, 0, 0, 0, 0, 0, 1]].json, r#"{"team":"a"}"#);
    }
}
