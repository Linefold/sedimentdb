//! PLAN_RECOVERY = 53 and RECOVER_DURABLE_STATE = 54: classify the directory's files, pick the newest manifest whose WAL
//! and segments are all present and intact, rebuild the engine from its segments, and name every other file an orphan
//! (the worker deletes them; source files stay with source storage).

use crate::manifest::{manifest_file, segment_file, wal_file, Manifest};
use crate::protocol::Protocol;
use crate::segment::read_file;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use sedimentdb_core::catalog::Catalog;
use sedimentdb_core::error::{Error, Result};
use sedimentdb_core::hot::{Doc, IndexStore, Load};
use sedimentdb_core::mutation::{self, Mutation};
use sedimentdb_core::segment::{self, Event, Layer, Record};
use sedimentdb_core::wire::{Cursor, Writer};

#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Debug)]
enum Kind { Manifest = 1, Wal = 2, Segment = 3, Temporary = 4, Source = 5, SourceId = 6, Mask = 7 }

/// `<prefix><16 digits><suffix>` → the id.
fn id_of(name: &str, prefix: &str, suffix: &str) -> Option<u64> {
    let d = name.strip_prefix(prefix)?.strip_suffix(suffix)?;
    (d.len() == 16 && d.bytes().all(|b| b.is_ascii_digit())).then(|| d.parse().ok()).flatten()
}

fn classify(name: &str) -> Option<Kind> {
    let is = |p: &str, s: &str| id_of(name, p, s).is_some();
    if is("manifest-", ".json") { return Some(Kind::Manifest); }
    if is("wal-", "") { return Some(Kind::Wal); }
    if is("segment-", ".seg") { return Some(Kind::Segment); }
    if is("segment-", ".seg.tmp") { return Some(Kind::Temporary); }
    if is("source-id-", ".reserve") { return Some(Kind::SourceId); }
    if is("source-", ".src") { return Some(Kind::Source); }
    let m = name.strip_prefix("mask-")?.strip_suffix(".mask")?;
    (m.len() == 33 && m.as_bytes()[16] == b'-' && m.bytes().enumerate().all(|(i, b)| i == 16 || b.is_ascii_digit())).then_some(Kind::Mask)
}

/// A WAL's identity: `None` = empty file, `Some(None)` = invalid header.
enum Available { No, Bytes(Vec<u8>), Wal(Option<Option<(u64, u64)>>), Handle(u32), Yes }
struct Resource { kind: Kind, name: String, available: Available }
enum Rebuilt { Yes, Damaged }

impl Protocol {
    /// `u32 n, n × string16 name` → `u8 implicit, u32 m, m × (u8 kind, string16 name)`, sorted by kind then name.
    pub(crate) fn plan_recovery(&mut self, c: &mut Cursor) -> Result<Vec<u8>> {
        let n = c.u32()? as usize;
        let mut seen = BTreeSet::new();
        for _ in 0..n {
            let name = c.string16()?;
            if !seen.insert(name) { return Err(Error::invalid(format!("recovery lists {name:?} twice"))); }
        }
        c.finish()?;
        let mut out: Vec<(Kind, &str)> = seen.into_iter().filter_map(|n| Some((classify(n)?, n))).collect();
        out.sort();
        // Implicit: no manifest yet, the database still lives in its first WAL. Source files or id markers mean large
        // documents were written, which only happens once the database is set up, so then it is not implicit.
        let implicit = !out.iter().any(|(k, _)| matches!(k, Kind::Manifest | Kind::Source | Kind::SourceId)) && out.iter().any(|(_, n)| *n == wal_file(1));
        let mut w = Writer::new();
        w.u8(implicit as u8).u32(out.len() as u32);
        for (k, n) in out { w.u8(k as u8).string16(n); }
        Ok(w.finish())
    }

    /// Resources → `Manifest, u32 k, k × string16 orphan, u64 walId, u64 walSalt, u64 firstCommitSeq`, and the engine state
    /// rebuilt from the chosen manifest's segments (read through the VFS).
    pub(crate) fn recover_durable_state(&mut self, c: &mut Cursor) -> Result<Vec<u8>> {
        let n = c.u32()? as usize;
        let mut res = Vec::new();
        for _ in 0..c.counted(n, 4)? {
            let kind = match c.u8()? { 1 => Kind::Manifest, 2 => Kind::Wal, 3 => Kind::Segment, 4 => Kind::Temporary, 5 => Kind::Source, 6 => Kind::SourceId, 7 => Kind::Mask, k => return Err(Error::invalid(format!("recovery resource kind {k} is unknown"))) };
            let name = c.string16()?.to_string();
            let available = if c.u8()? == 0 { Available::No } else {
                match kind {
                    Kind::Manifest | Kind::Mask => Available::Bytes(c.bytes32()?.to_vec()),
                    Kind::Wal => Available::Wal(match c.u8()? { 0 => None, 1 => { let (id, salt) = (c.u64()?, c.u64()?); c.u64()?; Some(Some((id, salt))) } _ => Some(None) }),
                    Kind::Segment | Kind::Source => Available::Handle(c.u32()?),
                    _ => Available::Yes,
                }
            };
            res.push(Resource { kind, name, available });
        }
        c.finish()?;

        let wal = |id: u64| res.iter().find(|r| r.kind == Kind::Wal && r.name == wal_file(id)).and_then(|r| match r.available { Available::Wal(w) => Some(w), _ => None });
        let mut manifests: Vec<(u64, &Resource)> = res.iter().filter(|r| r.kind == Kind::Manifest).filter_map(|r| Some((id_of(&r.name, "manifest-", ".json")?, r))).collect();
        manifests.sort_by_key(|(id, _)| std::cmp::Reverse(*id));
        let stored = self.stored_catalog.clone();
        // Newest first: rebuild from a manifest's segments in one pass (each file read, checked and applied once). A segment
        // that is missing or fails its checks undoes the attempt, and the next older manifest is tried.
        let mut chosen = None;
        for (id, r) in manifests.iter().copied() {
            let Available::Bytes(b) = &r.available else { continue };
            let Some(m) = Manifest::from_json(b).filter(|m| m.id == id) else { continue };
            // The manifest's WAL, or an empty file in its place (a WAL not written to yet).
            if !matches!(wal(m.active_wal_id), Some(None)) && wal(m.active_wal_id) != Some(Some(Some((m.active_wal_id, m.active_wal_salt)))) { continue; }
            match self.rebuild(&m, &res, &stored)? { Rebuilt::Yes => { chosen = Some(m); break; } Rebuilt::Damaged => continue }
        }
        let (m, salt) = match chosen {
            Some(m) => { let s = m.active_wal_salt; (m, s) }
            None => match (manifests.is_empty(), wal(1).flatten().flatten()) {
                // Never published: the first WAL is the whole database.
                (true, Some((1, salt))) => {
                    let m = Manifest { active_wal_id: 1, ..Manifest::default() };
                    self.rebuild(&m, &res, &stored)?;
                    (m, salt)
                }
                _ => return Err(Error::corruption("no manifest in the directory has its WAL and segments intact")),
            },
        };

        // Keep the chosen manifest, its WAL and segments, and source files (owned by source storage); delete the rest.
        let mut keep: BTreeSet<String> = m.segments.iter().map(|s| segment_file(s.id)).collect();
        keep.insert(wal_file(m.active_wal_id));
        if m.id > 0 { keep.insert(manifest_file(m.id)); }
        let mut orphans: Vec<&str> = res.iter().filter(|r| !matches!(r.kind, Kind::Source | Kind::SourceId) && !keep.contains(&r.name)).map(|r| r.name.as_str()).collect();
        orphans.sort();

        let mut w = Writer::new();
        m.encode(&mut w);
        w.u32(orphans.len() as u32);
        for o in orphans { w.string16(o); }
        w.u64(m.active_wal_id).u64(salt).u64(m.last_commit_seq + 1);
        Ok(w.finish())
    }

    /// Rebuild the engine from a manifest's segments, one file at a time (at most one segment's bytes in memory besides the
    /// documents). `Damaged` = a segment is missing or fails its length, checksum or header checks, found before anything of
    /// it was applied: the caller tries an older manifest (and rebuilds from scratch). Any other error stops recovery.
    fn rebuild(&mut self, m: &Manifest, res: &[Resource], stored: &Catalog) -> Result<Rebuilt> {
        // Segments replay schema changes onto the stored catalog: every attempt starts from it again.
        self.catalog = stored.clone();
        // The catalog's indexes exist from the start; segments then replay their own creations, deletions and data.
        self.indexes = self.catalog.indexes.iter().map(|i| (i.name.clone(), IndexStore::new(i.clone()))).collect();
        self.durable.reset();
        self.allocated_versions = 0;
        self.wal_bytes = 0;
        // Source files and id markers stay with source storage (sources.rs); WAL replay ties files to documents again.
        let handle = |r: &Resource| match r.available { Available::Handle(h) => Some(h), _ => None };
        self.durable.sources.recovered(
            res.iter().filter(|r| r.kind == Kind::Source).filter_map(|r| Some((crate::sources::file_id(&r.name, "source-", ".src")?, handle(r)))),
            res.iter().filter(|r| r.kind == Kind::SourceId).filter_map(|r| crate::sources::file_id(&r.name, "source-id-", ".reserve")),
        );
        for s in &m.segments {
            let Some(h) = res.iter().find(|r| r.kind == Kind::Segment && r.name == segment_file(s.id)).and_then(handle) else { return Ok(Rebuilt::Damaged) };
            let vfs = self.vfs.as_deref_mut().ok_or_else(|| Error::corruption("recovery has no file access"))?;
            let Ok(file) = read_file(vfs, h) else { return Ok(Rebuilt::Damaged) };
            if file.len() as u64 != s.bytes { return Ok(Rebuilt::Damaged); }
            let Ok(header) = segment::verify(&file) else { return Ok(Rebuilt::Damaged) };
            if (header.id, header.min_commit_seq, header.max_commit_seq) != (s.id, s.min_commit_seq, s.max_commit_seq) { return Ok(Rebuilt::Damaged); }
            let (layer, counted) = self.apply_segment(segment::parse(&file)?)?;
            let count = |i: &str, p: usize| -> Option<Vec<(&str, u64)>> {
                let (values, counts) = counted.get(i)?;
                let (t, c) = (values.get(&p).map_or(&[][..], |v| &v[..]), counts.get(p).map_or(&[][..], |v| &v[..]));
                Some(c.iter().enumerate().filter(|(_, n)| **n > 0).map(|(at, n)| (t[at].as_str(), *n)).collect())
            };
            let info = crate::segment::SegmentInfo::of_owned(layer, &self.indexes, &count);
            self.durable.add_info(*s, info);
        }
        Ok(Rebuilt::Yes)
    }

    /// Apply a segment's records to the live indexes; returns them as a layer (for statistics). Documents with extracted
    /// values (format 2) are rebuilt from them and the segment's tables, without parsing their JSON.
    /// Also answers, per index whose documents all came with extracted values, its values tables and per field and
    /// table position the documents holding that value (the segment's statistics without hashing every value).
    #[allow(clippy::type_complexity)]
    fn apply_segment(&mut self, d: segment::Decoded) -> Result<(Layer, BTreeMap<String, (BTreeMap<usize, Vec<String>>, Vec<Vec<u64>>)>)> {
        let mut layer = Layer::default();
        // Per index and field: the values table, and the words table as the store's term ids.
        let mut values: BTreeMap<String, BTreeMap<usize, Vec<String>>> = BTreeMap::new();
        let mut words: BTreeMap<String, BTreeMap<usize, Vec<u32>>> = BTreeMap::new();
        let mut loads: BTreeMap<String, Load> = BTreeMap::new();
        let mut counts: BTreeMap<String, Vec<Vec<u64>>> = BTreeMap::new();
        let mut uncounted: BTreeSet<String> = BTreeSet::new();
        // The layer's entries in file order, which is (index, key) order: built into its map in one pass at the end.
        let mut entries: Vec<((String, Vec<u8>), Option<Arc<Doc>>)> = Vec::new();
        for r in d.records {
            match r {
                Record::Create(m) => {
                    let mut payload = 1u32.to_le_bytes().to_vec();
                    payload.extend((m.len() as u32).to_le_bytes());
                    payload.extend(&m);
                    if let Some(Mutation::CreateIndex { index, schema_version }) = mutation::decode(&payload, false)?.pop() {
                        // A create recorded after the stored catalog was written (a schema change that reached a segment
                        // before this open): the catalog takes the index and the version the change made.
                        if self.catalog.indexes.iter().all(|i| i.id != index.id) {
                            if self.catalog.index(&index.name).is_some() { return Err(Error::corruption(format!("segment creates index {:?}, which exists", index.name))); }
                            let next = index.id.checked_add(1).ok_or_else(|| Error::corruption("segment index id is out of range"))?;
                            self.catalog.next_index_id = self.catalog.next_index_id.max(next);
                            self.catalog.indexes.push(index.clone());
                            self.catalog.fingerprint = None;
                        }
                        self.catalog.version = self.catalog.version.max(schema_version);
                        self.indexes.insert(index.name.clone(), IndexStore::new(index));
                    }
                    layer.event(Event::Create(m));
                }
                Record::Delete(i) => {
                    flush(&mut layer, &mut entries);
                    // A deletion is one schema change: one catalog version.
                    if let Some(at) = self.catalog.indexes.iter().position(|x| x.name == i) {
                        self.catalog.indexes.remove(at);
                        self.catalog.version = self.catalog.version.checked_add(1).ok_or_else(|| Error::corruption("catalog version out of range"))?;
                        self.catalog.fingerprint = None;
                    }
                    self.indexes.remove(&i);
                    layer.event(Event::Delete(i));
                }
                Record::Clear(i) => { flush(&mut layer, &mut entries); if let Some(s) = self.indexes.get_mut(&i) { s.clear(); } layer.event(Event::Clear(i)); }
                Record::Table { index, field, words: false, entries } => { values.entry(index).or_default().insert(field, entries); }
                Record::Table { index, field, words: true, entries } => {
                    let store = self.indexes.get_mut(&index).ok_or_else(|| Error::index_not_found(&index))?;
                    if field >= store.index.fields.len() { return Err(Error::corruption(format!("segment table names field {field} of index {index:?}"))); }
                    let ids = entries.iter().map(|w| store.intern(field, w)).collect();
                    words.entry(index).or_default().insert(field, ids);
                }
                Record::Upsert { index, key, version, json, streamed, extracted } => {
                    let store = self.indexes.get_mut(index).ok_or_else(|| Error::index_not_found(index))?;
                    let (vt, wt) = (values.get(index), words.get(index));
                    let x = extracted.map(|data| segment::extract(data, |p| vt.and_then(|m| m.get(&p)).map_or(&[][..], |v| &v[..]))).transpose()?;
                    let doc = match x {
                        // Extracted under the index definition the segment was written with: the same field count.
                        Some(x) if x.present.len() == store.index.fields.len() => {
                            let mut terms = x.terms;
                            for (p, t) in terms.iter_mut().enumerate() {
                                if t.is_empty() { continue; }
                                let ids = wt.and_then(|m| m.get(&p)).map_or(&[][..], |v| &v[..]);
                                for e in t.iter_mut() { e.0 = *ids.get(e.0 as usize).ok_or_else(|| Error::corruption("segment file is damaged: a word is not in its table"))?; }
                                t.sort_unstable();
                            }
                            let json = std::str::from_utf8(json).map_or_else(|_| String::from_utf8_lossy(json).into_owned(), str::to_string);
                            let doc = Doc { version, json, values: x.values, present: x.present, lens: x.lens, terms, streamed, epoch: store.epoch(), ..Doc::default() };
                            let c = match counts.get_mut(index) { Some(c) => c, None => counts.entry(index.to_string()).or_default() };
                            if c.len() < x.positions.len() { c.resize(x.positions.len(), Vec::new()); }
                            for (p, at) in x.positions.iter().enumerate() {
                                for a in at { let a = *a as usize; if c[p].len() <= a { c[p].resize(a + 1, 0); } c[p][a] += 1; }
                            }
                            let load = match loads.get_mut(index) { Some(l) => l, None => loads.entry(index.to_string()).or_default() };
                            store.upsert_loaded(key.to_vec(), doc, &x.positions, load)
                        }
                        _ => { uncounted.insert(index.to_string()); let mut doc = store.document(json, version)?; doc.streamed = streamed; store.upsert(key.to_vec(), doc) }
                    };
                    entries.push(((index.to_string(), key.to_vec()), Some(doc)));
                }
                Record::Unstated(i, f) => { layer.unstated.insert((i, f)); }
                Record::Source(_) => {}
                Record::Retained { index, field, value, count } => { *layer.retained.entry(index).or_default().entry((field, value)).or_default() += count; }
                Record::Remove { index, key } => {
                    if let Some(s) = self.indexes.get_mut(index) { s.remove(key); }
                    entries.push(((index.to_string(), key.to_vec()), None));
                }
            }
        }
        flush(&mut layer, &mut entries);
        for (index, load) in loads {
            let vt = values.get(&index);
            if let Some(s) = self.indexes.get_mut(&index) { s.finish_load(load, |p| vt.and_then(|m| m.get(&p)).map_or(&[][..], |v| &v[..])); }
        }
        self.allocated_versions = self.allocated_versions.max(d.header.allocated_versions);
        let mut counted = BTreeMap::new();
        for (i, v) in values { if !uncounted.contains(&i) { let c = counts.remove(&i).unwrap_or_default(); counted.insert(i, (v, c)); } }
        for (i, c) in counts { if !uncounted.contains(&i) { counted.insert(i, (BTreeMap::new(), c)); } }
        Ok((layer, counted))
    }
}

/// Move collected entries into a layer: sorted input (a segment's) builds the map in one pass instead of an insert per
/// entry. A later entry for the same key wins, as `Layer::put`'s would.
fn flush(layer: &mut Layer, entries: &mut Vec<((String, Vec<u8>), Option<Arc<Doc>>)>) {
    if entries.is_empty() { return; }
    if layer.entries.is_empty() {
        layer.bytes += entries.iter().filter_map(|(_, d)| d.as_deref()).map(segment::doc_bytes).sum::<u64>();
        layer.entries = std::mem::take(entries).into_iter().collect();
    } else {
        for ((i, k), d) in entries.drain(..) { layer.put(&i, k, d); }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn classification() {
        assert_eq!(classify("wal-0000000000000001"), Some(Kind::Wal));
        assert_eq!(classify("mask-0000000000000001-0000000000000002.mask"), Some(Kind::Mask));
        assert_eq!(classify("source-id-0000000000000004.reserve"), Some(Kind::SourceId));
        assert_eq!(classify("source-0000000000000004.src"), Some(Kind::Source));
        assert_eq!(classify("segment-0000000000000001.seg"), Some(Kind::Segment));
        assert_eq!(classify("segment-0000000000000001.seg.tmp"), Some(Kind::Temporary));
        assert_eq!(classify("import-0000000000000001.bin"), None);
        assert_eq!(classify("wal-1"), None);
        assert_eq!(classify("manifest-x.json"), None);
    }
}
