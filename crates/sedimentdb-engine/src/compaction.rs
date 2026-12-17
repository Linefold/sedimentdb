//! Compaction: merging adjacent segments into one.
//!
//! Engine role: SELECT_COMPACTION picks a window of adjacent segments (`select`) and hands the worker a mask blob; the
//! worker passes it unchanged to the segment role. The blob names, per input, what anything newer than the merge hides:
//! `u32 n, n × bytes32 mask`, mask = `u32 "SDMK", u32 count, count × entry, u32 CRC32C` with entry
//! `u8 1, string16 index, bytes32 key` (that key's versions are hidden), `u8 2, string16 index` (the whole index was
//! cleared or deleted later) or `u8 3` (nothing is older than the merge: tombstones and clears may go).
//! Segment role: START reads the inputs and merges them (newer wins, masked versions dropped), STEP reports done, FINISH
//! answers the job's counters. Engine role again: INSTALL_COMPACTED reads the output back, PLAN_COMPACTION_PUBLICATION
//! replaces the inputs in the manifest, COMMIT_COMPACTION swaps them in the engine's segment list.
//!
//! A version hidden by anything newer is dropped; a tombstone or clear stays unless the merge starts at the oldest
//! segment, because it still hides versions in older segments.

use crate::manifest::{Manifest, SegmentDescriptor};
use crate::protocol::{tag, Protocol};
use crate::segment::{read_file, Resident, SegmentInfo};
use crate::select;
use std::collections::{BTreeMap, BTreeSet};
use sedimentdb_core::error::{Error, Result};
use sedimentdb_core::hot::FxMap;
use sedimentdb_core::hot::{Doc, Key};
use sedimentdb_core::segment::{self, crc32c, Event, Header, Layer, Record};
use sedimentdb_core::wire::{Cursor, Writer};

/// An installed compaction output waiting for publication and commit.
pub(crate) struct Installed { inputs: Vec<u64>, start: usize, desc: SegmentDescriptor, layer: Layer, planned: bool }

/// The segment role's job between START and FINISH.
pub(crate) struct Job { output_id: u64, input_bytes: u64, output_bytes: u64, input_docs: u64, output_docs: u64, stepped: bool }

#[derive(Default)]
struct Mask { keys: BTreeSet<(String, Key)>, indexes: BTreeSet<String>, nothing_older: bool }

const MASK_MAGIC: u32 = u32::from_le_bytes(*b"SDMK");

fn encode_mask(entries: &[(u8, &str, Option<&[u8]>)]) -> Vec<u8> {
    let mut w = Writer::new();
    w.u32(MASK_MAGIC).u32(entries.len() as u32);
    for (kind, index, key) in entries {
        w.u8(*kind);
        if *kind != 3 { w.string16(index); }
        if let Some(k) = key { w.bytes32(k); }
    }
    let crc = crc32c(&w.0);
    w.u32(crc);
    w.finish()
}

fn decode_mask(b: &[u8]) -> Result<Mask> {
    let bad = || Error::invalid("compaction mask is damaged");
    if b.len() < 12 || crc32c(&b[..b.len() - 4]).to_le_bytes() != b[b.len() - 4..] { return Err(bad()); }
    let mut c = Cursor::new(&b[..b.len() - 4]);
    if c.u32()? != MASK_MAGIC { return Err(bad()); }
    let mut m = Mask::default();
    let n = c.u32()? as usize;
    for _ in 0..c.counted(n, 1).map_err(|_| bad())? {
        match c.u8()? {
            1 => { let i = c.string16()?.to_string(); m.keys.insert((i, c.bytes32()?.to_vec())); }
            2 => { m.indexes.insert(c.string16()?.to_string()); }
            3 => m.nothing_older = true,
            _ => return Err(bad()),
        }
    }
    c.finish().map_err(|_| bad())?;
    Ok(m)
}

/// The word dictionaries of a compaction's output, per index and field: word → id, and the words by id.
#[derive(Default)]
struct Dict(BTreeMap<String, BTreeMap<usize, Words>>);
type Words = (FxMap<String, u32>, Vec<String>);

impl Dict {
    fn id(&mut self, index: &str, field: usize, word: String) -> u32 {
        let (ids, words) = self.0.entry(index.to_string()).or_default().entry(field).or_default();
        *ids.entry(word).or_insert_with_key(|w| { words.push(w.clone()); words.len() as u32 - 1 })
    }
    fn words(&self, index: &str, field: usize) -> &[String] { self.0.get(index).and_then(|m| m.get(&field)).map_or(&[][..], |x| &x.1[..]) }
}

/// A segment's records as a layer of raw documents (the segment role has no indexes to extract values with); documents
/// a format 2 segment stored with their extracted values keep them, their words as ids of `dict`.
fn raw_layer(records: Vec<Record>, dict: &mut Dict) -> Result<(Layer, Vec<Event>)> {
    let mut l = Layer::default();
    let mut events = Vec::new();
    let mut values: BTreeMap<String, BTreeMap<usize, Vec<String>>> = BTreeMap::new();
    let mut words: BTreeMap<String, BTreeMap<usize, Vec<u32>>> = BTreeMap::new();
    for r in records {
        match r {
            Record::Create(m) => events.push(Event::Create(m)),
            Record::Delete(i) => events.push(Event::Delete(i)),
            Record::Clear(i) => events.push(Event::Clear(i)),
            Record::Unstated(i, f) => { l.unstated.insert((i, f)); }
            Record::Table { index, field, words: false, entries } => { values.entry(index).or_default().insert(field, entries); }
            Record::Table { index, field, words: true, entries } => {
                let ids = entries.into_iter().map(|w| dict.id(&index, field, w)).collect();
                words.entry(index).or_default().insert(field, ids);
            }
            Record::Upsert { index, key, version, json, streamed, extracted } => {
                let mut d = Doc::raw(version, json);
                d.streamed = streamed;
                if let Some(data) = extracted {
                    let (vt, wt) = (values.get(index), words.get(index));
                    let x = segment::extract(data, |p| vt.and_then(|m| m.get(&p)).map_or(&[][..], |v| &v[..]))?;
                    let mut terms = x.terms;
                    for (p, t) in terms.iter_mut().enumerate() {
                        let ids = wt.and_then(|m| m.get(&p)).map_or(&[][..], |v| &v[..]);
                        for e in t.iter_mut() { e.0 = *ids.get(e.0 as usize).ok_or_else(|| Error::corruption("segment file is damaged: a word is not in its table"))?; }
                    }
                    (d.present, d.values, d.lens, d.terms) = (x.present, x.values, x.lens, terms);
                }
                l.entries.insert((index.to_string(), key.to_vec()), Some(std::sync::Arc::new(d)));
            }
            // Versions kept for readers are masked versions: compaction drops them.
            Record::Source(_) | Record::Retained { .. } => {}
            Record::Remove { index, key } => { l.entries.insert((index.to_string(), key.to_vec()), None); }
        }
    }
    l.events = events.clone();
    Ok((l, events))
}

impl Protocol {
    pub(crate) fn compaction(&mut self, t: u16, c: &mut Cursor) -> Result<Vec<u8>> {
        match t {
            tag::SELECT_COMPACTION => self.select_compaction(c),
            tag::START_COMPACTION => self.start_compaction(c),
            tag::STEP_COMPACTION => {
                c.u32()?;
                c.finish()?;
                let job = self.durable.job.as_mut().ok_or_else(|| Error::corruption("no compaction is running"))?;
                job.stepped = true;
                let mut w = Writer::new();
                w.u8(6).u8(1).u32(1);
                Ok(w.finish())
            }
            tag::FINISH_COMPACTION => {
                c.finish()?;
                let job = self.durable.job.as_ref().ok_or_else(|| Error::corruption("no compaction is running"))?;
                if !job.stepped { return Err(Error::corruption("compaction finished before it was stepped")); }
                let mut w = Writer::new();
                let v = [job.output_id, job.input_bytes, job.output_bytes, job.input_docs, job.output_docs, job.output_docs, job.input_docs - job.output_docs,
                    job.output_bytes, 0, 0, 0, job.input_bytes, job.output_bytes, 512 << 20, 0, 0, 0, 0, 0];
                for x in v { w.u64(x); }
                for _ in 0..5 * 12 { w.u64(0); }
                Ok(w.finish())
            }
            tag::ABORT_COMPACTION => { self.durable.job = None; self.durable.compacted = None; Ok(Vec::new()) }
            tag::INSTALL_COMPACTED_VFS_SEGMENT => self.install_compacted(c),
            tag::PLAN_COMPACTION_PUBLICATION => self.plan_compaction_publication(c),
            _ => { c.finish()?; self.commit_compaction() }
        }
    }

    /// SELECT_COMPACTION = 26: `u32 n, SegmentDescriptor × n` → the selection (`select::encode_response`).
    fn select_compaction(&mut self, c: &mut Cursor) -> Result<Vec<u8>> {
        let mut req = select::decode_request(c)?;
        for s in &mut req {
            s.docs = self.durable.segments.iter().position(|x| (x.id, x.bytes, x.min_commit_seq, x.max_commit_seq) == (s.id, s.bytes, s.min, s.max)).map(|i| self.segment_stats(i));
        }
        let Some(s) = select::select(&req)? else { return Ok(select::encode_response(None, &[])) };
        let d = &self.durable;
        let (start, count) = (s.start, s.count);
        // Per input, what anything newer than the merge hides: later segments, and writes not yet published (the frozen
        // and hot layers).
        let last = d.segments.iter().position(|x| x.id == req[start + count - 1].id);
        let layers: Vec<&Layer> = d.frozen_layer().into_iter().chain([&d.active]).collect();
        let (mut hkeys, mut hidx) = (BTreeSet::new(), BTreeSet::new());
        for l in last.map_or(&[][..], |e| &d.info[e + 1..]) { hkeys.extend(l.keys.keys().cloned()); hidx.extend(l.cleared.iter().cloned()); }
        for l in &layers {
            hkeys.extend(l.entries.keys().cloned());
            for e in &l.events { if let Event::Clear(i) | Event::Delete(i) = e { hidx.insert(i.clone()); } }
        }
        let masks: Vec<Vec<u8>> = (start..start + count).map(|i| {
            let Some(at) = d.segments.iter().position(|x| x.id == req[i].id) else { return encode_mask(&[]) };
            let mut entries: Vec<(u8, &str, Option<&[u8]>)> = d.info[at].keys.keys().filter(|k| hkeys.contains(*k)).map(|(i, k)| (1, i.as_str(), Some(k.as_slice()))).collect();
            entries.extend(hidx.iter().map(|i| (2, i.as_str(), None)));
            if at == 0 && i == start { entries.push((3, "", None)); }
            encode_mask(&entries)
        }).collect();
        Ok(select::encode_response(Some(&s), &masks))
    }

    /// (documents a committed segment stores, those no newer write (segment, frozen or hot) hides yet).
    fn segment_stats(&self, i: usize) -> (u64, u64) {
        let d = &self.durable;
        let info = &d.info[i];
        let newer_layers: Vec<&Layer> = d.frozen_layer().into_iter().chain([&d.active]).collect();
        let hidden = |k: &(String, Key)| d.info[i + 1..].iter().any(|l| l.keys.contains_key(k) || l.cleared.contains(&k.0))
            || newer_layers.iter().any(|l| l.entries.contains_key(k) || l.events.iter().any(|e| matches!(e, Event::Clear(x) | Event::Delete(x) if *x == k.0)));
        (info.keys.values().filter(|d| **d).count() as u64, info.keys.iter().filter(|(k, d)| **d && !hidden(k)).count() as u64)
    }

    /// START_COMPACTION = 27 (segment role): `u32 outputHandle, u32 scratchHandle, u64 outputId, u64 seed0, u64 seed1,
    /// bytes32 mask, u32 n, n × (u32 handle, SegmentDescriptor)`. The whole merge happens here; STEP only reports it done.
    fn start_compaction(&mut self, c: &mut Cursor) -> Result<Vec<u8>> {
        let (out, _scratch, output_id) = (c.u32()?, c.u32()?, c.u64()?);
        c.u64()?;
        c.u64()?;
        let blob = c.bytes32()?;
        let n = c.u32()? as usize;
        let mut inputs = Vec::new();
        for _ in 0..c.counted(n, 36)? { inputs.push((c.u32()?, SegmentDescriptor::decode(c)?)); }
        c.finish()?;
        if self.durable.job.is_some() { return Err(Error::corruption("another compaction is running")); }
        if inputs.len() < 2 { return Err(Error::invalid(format!("compaction merges at least two segments, got {}", inputs.len()))); }
        let mut b = Cursor::new(blob);
        let masks = (0..b.u32()? as usize).map(|_| decode_mask(b.bytes32()?)).collect::<Result<Vec<_>>>()?;
        b.finish()?;
        if masks.len() != inputs.len() { return Err(Error::invalid(format!("{} masks for {} compaction inputs", masks.len(), inputs.len()))); }
        let vfs = self.vfs.as_deref_mut().ok_or_else(|| Error::corruption("compaction has no file access"))?;
        let mut merged = Layer::default();
        let mut dict = Dict::default();
        let (mut input_bytes, mut input_docs, mut allocated) = (0u64, 0u64, 0u64);
        for ((h, d), mask) in inputs.iter().zip(&masks) {
            let unreadable = |e: Error| Error::corruption(format!("compaction input segment {}: {}", d.id, e.text));
            let file = read_file(vfs, *h).map_err(unreadable)?;
            let dec = segment::decode(&file).map_err(unreadable)?;
            if (dec.header.id, dec.header.min_commit_seq, dec.header.max_commit_seq) != (d.id, d.min_commit_seq, d.max_commit_seq) { return Err(Error::corruption(format!("compaction input segment {} does not match its descriptor", d.id))); }
            input_bytes += file.len() as u64;
            allocated = allocated.max(dec.header.allocated_versions);
            let (layer, events) = raw_layer(dec.records, &mut dict).map_err(unreadable)?;
            input_docs += layer.entries.values().filter(|d| d.is_some()).count() as u64;
            merged.unstated.extend(layer.unstated.iter().cloned());
            for e in events { merged.event(e); }
            for (k, v) in layer.entries {
                if mask.indexes.contains(&k.0) || mask.keys.contains(&k) { merged.entries.remove(&k); continue; }
                merged.put(&k.0.clone(), k.1, v);
            }
        }
        if masks[0].nothing_older {
            merged.entries.retain(|_, d| d.is_some());
            merged.events.retain(|e| !matches!(e, Event::Clear(_)));
        }
        // The output's own fields without statistics (`empty_ordered_fields`; documents are raw JSON here: a value = an
        // element that is not null, distinct by its JSON text).
        for i in merged.touched() {
            let docs: Vec<serde_json::Value> = merged.entries.range((i.clone(), Vec::new())..).take_while(|((n, _), _)| *n == i)
                .filter_map(|(_, d)| serde_json::from_str(&d.as_ref()?.json).ok()).collect();
            for (f, ordered) in self.durable.fields.get(&i).into_iter().flatten() {
                let values: BTreeSet<String> = docs.iter().filter_map(|d| d.get(f)).flat_map(|v| match v { serde_json::Value::Array(a) => a.clone(), v => vec![v.clone()] })
                    .filter(|v| !v.is_null()).map(|v| v.to_string()).collect();
                if (*ordered && values.is_empty()) || values.len() > crate::segment::MAX_FIELD_TERMS { merged.unstated.insert((i.clone(), f.clone())); }
            }
        }
        let output_docs = merged.entries.values().filter(|d| d.is_some()).count() as u64;
        let header = Header { id: output_id, min_commit_seq: inputs[0].1.min_commit_seq, max_commit_seq: inputs[inputs.len() - 1].1.max_commit_seq, allocated_versions: allocated };
        let bytes = segment::encode(&header, &merged, &|i, p| dict.words(i, p));
        let io = |_| Error::corruption(format!("writing compaction output segment {output_id} failed"));
        let mut at = 0;
        while at < bytes.len() { at += vfs.write(out, at as u64, &bytes[at..]).map_err(io)?.max(1); }
        vfs.flush(out).map_err(io)?;
        self.durable.job = Some(Job { output_id, input_bytes, output_bytes: bytes.len() as u64, input_docs, output_docs, stepped: false });
        Ok(Vec::new())
    }

    /// INSTALL_COMPACTED_VFS_SEGMENT = 63: `u32 n, u64 × n inputIds, u64 outputId, u64 outputBytes, u32 handle` → empty.
    fn install_compacted(&mut self, c: &mut Cursor) -> Result<Vec<u8>> {
        let n = c.u32()? as usize;
        let inputs = (0..c.counted(n, 8)?).map(|_| c.u64()).collect::<Result<Vec<_>>>()?;
        let (id, bytes, handle) = (c.u64()?, c.u64()?, c.u32()?);
        c.finish()?;
        let bad = || Error::corruption("compaction inputs are no longer adjacent segments of the engine");
        let start = self.durable.segments.iter().position(|s| Some(&s.id) == inputs.first()).ok_or_else(bad)?;
        if inputs.len() < 2 || !self.durable.segments.get(start..start + inputs.len()).is_some_and(|r| r.iter().map(|s| s.id).eq(inputs.iter().copied())) { return Err(bad()); }
        let vfs = self.vfs.as_deref_mut().ok_or_else(bad)?;
        let file = read_file(vfs, handle)?;
        let mismatch = || Error::corruption(format!("file for compaction output {id} does not hold that segment"));
        let dec = segment::decode(&file).map_err(|_| mismatch())?;
        if file.len() as u64 != bytes || dec.header.id != id { return Err(mismatch()); }
        let desc = SegmentDescriptor { id, bytes, min_commit_seq: dec.header.min_commit_seq, max_commit_seq: dec.header.max_commit_seq };
        let layer = self.layer_of(dec.records);
        self.durable.compacted = Some(Installed { inputs, start, desc, layer, planned: false });
        Ok(Vec::new())
    }

    /// A segment's records as a layer of documents with their indexed values (stored with them, or extracted by the live
    /// indexes).
    pub(crate) fn layer_of(&self, records: Vec<Record>) -> Layer {
        let mut l = Layer::default();
        let mut values: BTreeMap<String, BTreeMap<usize, Vec<String>>> = BTreeMap::new();
        for r in records {
            match r {
                Record::Create(m) => l.event(Event::Create(m)),
                Record::Delete(i) => l.event(Event::Delete(i)),
                Record::Clear(i) => l.event(Event::Clear(i)),
                Record::Unstated(i, f) => { l.unstated.insert((i, f)); }
                Record::Source(_) => {}
                Record::Table { index, field, words: false, entries } => { values.entry(index).or_default().insert(field, entries); }
                Record::Table { .. } => {}
                Record::Retained { index, field, value, count } => { *l.retained.entry(index).or_default().entry((field, value)).or_default() += count; }
                Record::Upsert { index, key, version, json, streamed, extracted } => {
                    let vt = values.get(index);
                    let stored = extracted.and_then(|data| segment::extract(data, |p| vt.and_then(|m| m.get(&p)).map_or(&[][..], |v| &v[..])).ok());
                    let mut doc = match stored {
                        Some(x) => Doc { values: x.values, present: x.present, lens: x.lens, ..Doc::raw(version, json) },
                        None => self.indexes.get(index).and_then(|s| s.document(json, version).ok()).unwrap_or_else(|| Doc::raw(version, json)),
                    };
                    doc.streamed = streamed;
                    l.put(index, key.to_vec(), Some(std::sync::Arc::new(doc)));
                }
                Record::Remove { index, key } => l.put(index, key.to_vec(), None),
            }
        }
        l
    }

    /// PLAN_COMPACTION_PUBLICATION = 30: `Manifest, u32 n, u64 × n inputIds, SegmentDescriptor output` → Publication: the
    /// next manifest id, the same WAL and lastCommitSeq, the output in place of the inputs.
    fn plan_compaction_publication(&mut self, c: &mut Cursor) -> Result<Vec<u8>> {
        let m = Manifest::decode(c)?;
        let n = c.u32()? as usize;
        let ids = (0..c.counted(n, 8)?).map(|_| c.u64()).collect::<Result<Vec<_>>>()?;
        let d = SegmentDescriptor::decode(c)?;
        c.finish()?;
        let bad = || Error::corruption("compaction publication does not match the installed output and the manifest");
        let inst = self.durable.compacted.as_mut().ok_or_else(bad)?;
        if ids != inst.inputs || (d.id, d.bytes, d.min_commit_seq, d.max_commit_seq) != (inst.desc.id, inst.desc.bytes, inst.desc.min_commit_seq, inst.desc.max_commit_seq) { return Err(bad()); }
        let at = m.segments.iter().position(|s| s.id == ids[0]).ok_or_else(bad)?;
        if !m.segments.get(at..at + ids.len()).is_some_and(|r| r.iter().map(|s| s.id).eq(ids.iter().copied())) { return Err(bad()); }
        let mut next = Manifest { id: m.id.checked_add(1).ok_or_else(bad)?, ..m };
        next.segments.splice(at..at + ids.len(), [d]);
        inst.planned = true;
        let mut w = Writer::new();
        next.encode(&mut w);
        w.bytes32(next.to_json().as_bytes()).u32(0);
        Ok(w.finish())
    }

    /// COMMIT_COMPACTION = 52 → empty. The output replaces the inputs; resident inputs become one resident layer (DUMP
    /// distinctTerms, MEMORY residentLayerCount); DUMP's segmentCount counts publications, so it stays.
    fn commit_compaction(&mut self) -> Result<Vec<u8>> {
        let inst = self.durable.compacted.take_if(|i| i.planned).ok_or_else(|| Error::corruption("no planned compaction to commit"))?;
        let d = &mut self.durable;
        let range = inst.start..inst.start + inst.inputs.len();
        d.segments.splice(range.clone(), [inst.desc]);
        let info = SegmentInfo::of(&inst.layer, &self.indexes);
        let d = &mut self.durable;
        d.info.splice(range, [info]);
        let inputs: BTreeSet<u64> = inst.inputs.iter().copied().collect();
        if let Some(first) = d.resident.iter().position(|r| !r.schema && !r.ids.is_disjoint(&inputs)) {
            let mut r = Resident::of(&inst.layer, inst.desc.id);
            // The merged resident layer keeps the source file of each version that survives the merge, so source cleanup
            // stays correct; newer inputs come later in the list.
            let mut from = BTreeMap::new();
            d.resident.retain(|x| { let hit = !x.schema && !x.ids.is_disjoint(&inputs); if hit { r.ids.extend(x.ids.difference(&inputs)); for k in x.entries.keys() { match x.sources.get(k) { Some(f) => { from.insert(k.clone(), *f); } None => { from.remove(k); } } } } !hit });
            r.sources = from.into_iter().filter(|(k, _)| matches!(inst.layer.entries.get(k), Some(Some(_)))).collect();
            d.resident.insert(first, r);
            d.limit_resident();
        }
        Ok(Vec::new())
    }
}
