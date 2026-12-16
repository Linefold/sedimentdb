//! SOURCE_STORAGE = 90: large documents.
//!
//! The main thread writes op 9 (index, key, ordinal) and uploads the document's JSON separately; the worker reserves a
//! source file id (1, persisted by a `source-id-<id>.reserve` marker: 18/19), opens `source-<id>.src` (2: the engine
//! writes the magic "SDSR"), streams groups and chunks into it (3/4/5), seals (6), and asks for the metadata frame (14):
//! the write with each op 9 turned into a reference `u64 file, u64 offset, u64 length` that `prepare_write` reads back
//! through the file's handle, now and at WAL replay. The WAL frame stays small whatever the document's size.
//!
//! Reads: a result holding a streamed document is answered with place 1 and a token, then pulled (30) one document per
//! answer, `PIECE` bytes at a time; a projected streamed document first costs one empty answer per `PIECE` bytes of
//! source read, which paces the worker like the reads it replaces. openSource / readSource (33/34) read one document
//! the same way.
//!
//! Ownership: a source file is kept while an upload holds it, while the WAL still holds the write that references it
//! (until the segment that covers it is published), or while an in-memory layer holds a version from it (its JSON also
//! lives in our segments, so a reopen drops that tie). Cleanup (10/11) names the others. Per-index source records
//! (35/36) are never admitted: segments already carry the documents.

use crate::protocol::Protocol;
use std::collections::{BTreeMap, BTreeSet};
use sedimentdb_core::error::{Error, Result};
use sedimentdb_core::mutation::{self, Mutation};
use sedimentdb_core::segment::{self, Record};
use sedimentdb_core::vfs::Handle;
use sedimentdb_core::wire::{Cursor, Writer};

/// One answer of a streamed read or a source read carries at most this many bytes (the worker's buffer).
pub(crate) const PIECE: usize = 262_144;
/// The first 4 bytes of every source file.
const MAGIC: [u8; 4] = *b"SDSR";

struct Group { ordinal: u32, index: String, key: Vec<u8>, offset: u64, length: u64 }
struct Upload { file: u64, handle: Option<Handle>, at: u64, groups: Vec<Group>, open: bool, sealed: bool }

#[derive(Default)]
struct SourceFile { handle: Option<Handle>, wal_generation: Option<u64> }

/// A result being pulled: per document its bytes and the empty answers (source reads) before them.
struct Stream { parts: Vec<(Vec<u8>, usize)>, doc: usize, at: usize }
/// A document being read with readSource.
struct Reader { bytes: Vec<u8>, at: usize, finished: bool }

#[derive(Default)]
pub(crate) struct Sources {
    uploads: BTreeMap<u64, Upload>,
    files: BTreeMap<u64, SourceFile>,
    /// The highest source file id handed out or seen, and the persisted marker.
    watermark: u64,
    marker: u64,
    tokens: u32,
    /// Streamed results by (view, token) (0 = the database). Tokens count per view: the database's shares `tokens` with
    /// source readers, each transaction has its own from 1.
    streams: BTreeMap<(u32, u32), Stream>,
    view_tokens: BTreeMap<u32, u32>,
    readers: BTreeMap<u32, Reader>,
    /// Segment role: the frozen payload of a build and the output handle of a source build.
    build: Option<Vec<u8>>,
    build_output: Option<Handle>,
    /// Freezes so far: a file written in the active layer of generation g is published with the segment of g.
    pub generation: u64,
    /// The engine knows its WAL (activateWal, or recovery): it can keep a source commit.
    pub wal_active: bool,
}

impl Sources {
    fn token(&mut self) -> u32 { self.tokens = self.tokens.wrapping_add(1).max(1); self.tokens }

    /// Recovery: the source files and markers in the directory.
    pub(crate) fn recovered(&mut self, files: impl Iterator<Item = (u64, Option<Handle>)>, markers: impl Iterator<Item = u64>) {
        let generation = self.generation;
        *self = Sources { generation, wal_active: true, ..Sources::default() };
        for (id, handle) in files { self.watermark = self.watermark.max(id); self.files.insert(id, SourceFile { handle, wal_generation: None }); }
        for m in markers { self.marker = self.marker.max(m); }
        self.watermark = self.watermark.max(self.marker);
    }

    /// A segment of generation `g` was published: the writes it covers no longer need their source files in the WAL.
    pub(crate) fn published(&mut self, g: u64) {
        for f in self.files.values_mut() { if f.wal_generation.is_some_and(|x| x <= g) { f.wal_generation = None; } }
    }

    /// A streamed result envelope of type `ty` (1 hits, 2 get), place 1: `u32 token, head, bytes32 "[]", tail`. The
    /// documents are pulled (SOURCE_STORAGE 30) from `view`; `parts` = per hit (bytes, empty answers before them).
    pub(crate) fn stream(&mut self, view: u32, ty: u16, head: &[u8], tail: &[u8], parts: Vec<(Vec<u8>, usize)>) -> Vec<u8> {
        let token = if view == 0 { self.token() } else { let t = self.view_tokens.entry(view).or_default(); *t = t.wrapping_add(1).max(1); *t };
        self.streams.insert((view, token), Stream { parts, doc: 0, at: 0 });
        let mut body = Writer::new();
        body.u32(token).bytes(head).bytes32(b"[]").bytes(tail);
        let body = body.finish();
        let mut w = Writer::new();
        w.u16(ty).u16(1).u32(body.len() as u32).bytes(&body);
        w.finish()
    }
}

impl Protocol {
    /// SOURCE_STORAGE = 90.
    pub(crate) fn source_storage(&mut self, c: &mut Cursor) -> Result<Vec<u8>> {
        let op = c.u8()?;
        let empty = |c: &mut Cursor| c.finish().map(|_| Vec::new());
        match op {
            1 => {
                let (token, _staged) = (c.u64()?, c.u32()?);
                c.finish()?;
                let s = &mut self.durable.sources;
                if s.uploads.contains_key(&token) { return Err(Error::invalid(format!("upload token {token} is already in use"))); }
                s.watermark += 1;
                let file = s.watermark;
                s.files.insert(file, SourceFile::default());
                s.uploads.insert(token, Upload { file, handle: None, at: 0, groups: Vec::new(), open: false, sealed: false });
                Ok(file.to_le_bytes().to_vec())
            }
            2 => {
                let (token, handle) = (c.u64()?, c.u32()?);
                c.finish()?;
                let s = &mut self.durable.sources;
                let u = s.uploads.get_mut(&token).ok_or_else(|| no_upload(token))?;
                if u.handle.is_some() { return Err(Error::invalid(format!("upload {token} already has a file"))); }
                let vfs = self.vfs.as_deref_mut().ok_or_else(write_failed)?;
                write_all(vfs, handle, 0, &MAGIC)?;
                u.handle = Some(handle);
                u.at = MAGIC.len() as u64;
                if let Some(f) = s.files.get_mut(&u.file) { f.handle = Some(handle); }
                Ok(Vec::new())
            }
            3 => {
                let (token, ordinal, index, key) = (c.u64()?, c.u32()?, c.string16()?.to_string(), c.bytes32()?.to_vec());
                c.finish()?;
                let u = self.upload(token)?;
                if u.open { return Err(Error::invalid(format!("upload {token} already has an open document"))); }
                if u.groups.iter().any(|g| g.ordinal == ordinal) { return Err(Error::invalid(format!("upload {token} already has document {ordinal}"))); }
                u.groups.push(Group { ordinal, index, key, offset: u.at, length: 0 });
                u.open = true;
                Ok(Vec::new())
            }
            4 => {
                let token = c.u64()?;
                let chunk = c.bytes32()?;
                c.finish()?;
                let u = self.durable.sources.uploads.get_mut(&token).filter(|u| !u.sealed).ok_or_else(|| no_upload(token))?;
                if !u.open { return Err(Error::invalid(format!("upload {token} has no open document"))); }
                let h = u.handle.ok_or_else(|| Error::invalid(format!("upload {token} has no file yet")))?;
                let vfs = self.vfs.as_deref_mut().ok_or_else(write_failed)?;
                write_all(vfs, h, u.at, chunk)?;
                u.at += chunk.len() as u64;
                u.groups.last_mut().unwrap().length += chunk.len() as u64;
                Ok(Vec::new())
            }
            5 => { let token = c.u64()?; c.finish()?; let u = self.upload(token)?; if !u.open { return Err(Error::invalid(format!("upload {token} has no open document"))); } u.open = false; Ok(Vec::new()) }
            6 => {
                let token = c.u64()?;
                c.finish()?;
                let u = self.upload(token)?;
                if u.open { return Err(Error::invalid(format!("upload {token} still has an open document"))); }
                u.sealed = true;
                let h = u.handle;
                if let (Some(h), Some(vfs)) = (h, self.vfs.as_deref_mut()) { vfs.flush(h).map_err(|_| write_failed())?; }
                Ok(Vec::new())
            }
            // discard: the upload's file id (the worker deletes the file), 0 without one
            7 => { let token = c.u64()?; c.finish()?; Ok(self.durable.sources.uploads.remove(&token).map_or(0, |u| u.file).to_le_bytes().to_vec()) }
            8 => { c.u64()?; c.u64()?; empty(c) }                     // committed: the write is in the WAL (see prepare_write)
            9 => empty(c),                                             // finishInventory
            10 => { c.finish()?; Ok(self.source_cleanup()) }
            11 => {
                let (id, removed) = (c.u64()?, c.u8()?);
                c.finish()?;
                if removed == 1 { self.durable.sources.files.remove(&id); }
                Ok(Vec::new())
            }
            12 | 15 => {                                                // release / retain an obsolete WAL or manifest
                let k = c.u8()?;
                if !matches!(k, 1 | 2) { return Err(Error::invalid(format!("source owner kind {k} is unknown"))); }
                c.u64()?;
                empty(c)
            }
            13 => { c.u64()?; c.u64()?; c.finish()?; self.durable.sources.wal_active = true; Ok(Vec::new()) } // activateWal
            14 => self.metadata_frame(c),
            18 => {
                c.finish()?;
                let s = &self.durable.sources;
                Ok(if s.watermark > s.marker { s.watermark } else { 0 }.to_le_bytes().to_vec())
            }
            19 => {
                let id = c.u64()?;
                c.finish()?;
                let s = &mut self.durable.sources;
                let prev = s.marker;
                s.marker = id;
                s.watermark = s.watermark.max(id);
                Ok(if prev == id { 0 } else { prev }.to_le_bytes().to_vec())
            }
            // Segment role: our frozen payload names the source files its documents came from; their bytes are in it.
            20 => {
                let payload = c.rest().to_vec();
                let ids: Vec<u64> = segment::decode(&payload).map(|d| d.records.iter().filter_map(|r| match r { Record::Source(id) => Some(*id), _ => None }).collect()).unwrap_or_default();
                self.durable.sources.build = Some(payload);
                let mut w = Writer::new();
                w.u32(ids.len() as u32);
                for id in ids { w.u64(id); }
                Ok(w.finish())
            }
            21 => {
                let (out, _, _) = (c.u32()?, c.u64()?, c.u64()?);
                let n = c.u32()? as usize;
                for _ in 0..c.counted(n, 12)? { c.u64()?; c.u32()?; }
                c.finish()?;
                if self.durable.sources.build.is_none() { return Err(Error::corruption("segment build has no frozen payload")); }
                self.durable.sources.build_output = Some(out);
                Ok(Vec::new())
            }
            22 => { c.u32()?; c.finish()?; if self.durable.sources.build_output.is_none() { return Err(Error::corruption("segment build has no output file")); } Ok(vec![1]) }
            23 => {
                c.finish()?;
                let s = &mut self.durable.sources;
                let (Some(bytes), Some(out)) = (s.build.as_ref(), s.build_output) else { return Err(Error::corruption("segment build has no payload or output file")) };
                let vfs = self.vfs.as_deref_mut().ok_or_else(write_failed)?;
                write_all(vfs, out, 0, bytes)?;
                vfs.flush(out).map_err(|_| write_failed())?;
                Ok((bytes.len() as u64).to_le_bytes().to_vec())
            }
            24 => { c.finish()?; self.durable.sources.build = None; self.durable.sources.build_output = None; Ok(Vec::new()) }
            25 => { c.u64()?; c.u64()?; c.finish()?; self.durable.sources.build.clone().ok_or_else(|| Error::corruption("segment build has no frozen payload")) }
            30 => { let view = c.u32()?; let token = c.u32()?; c.finish()?; self.pull(view, token) }
            31 => {
                let view = c.u32()?;
                let token = c.u32()?;
                c.finish()?;
                let s = &mut self.durable.sources;
                s.streams.remove(&(view, token));
                s.readers.remove(&token);
                Ok(Vec::new())
            }
            32 => { c.u8()?; empty(c) }                                // enableLargeSources
            33 => {
                let (index, key) = (c.string16()?.to_string(), c.bytes32()?.to_vec());
                c.finish()?;
                self.next_query_id += 1; // an open is a lookup and takes a query id, found or not
                let Some(json) = self.indexes.get(&index).and_then(|s| s.docs.get(&key)).map(|d| d.json.clone().into_bytes()) else { return Ok(vec![0; 8]) };
                let s = &mut self.durable.sources;
                let token = s.token();
                let mut w = Writer::new();
                w.u32(token).u32(json.len() as u32);
                s.readers.insert(token, Reader { bytes: json, at: 0, finished: false });
                Ok(w.finish())
            }
            34 => {
                let token = c.u32()?;
                c.finish()?;
                let r = self.durable.sources.readers.get_mut(&token).filter(|r| !r.finished).ok_or_else(|| Error::invalid(format!("no open source reader {token}")))?;
                // `u8 done, u8 last, u8 0, u8 0, u8 0, u8 0` + bytes: pieces with `last` set on the final one, then one empty
                // answer with `done` set.
                if r.at < r.bytes.len() {
                    let end = (r.at + PIECE).min(r.bytes.len());
                    let mut out = vec![0, (end == r.bytes.len()) as u8, 0, 0, 0, 0];
                    out.extend_from_slice(&r.bytes[r.at..end]);
                    r.at = end;
                    return Ok(out);
                }
                r.finished = true;
                Ok(vec![1, 1, 1, 0, 0, 0])
            }
            // Per-index source records: never admitted (`u8 0`), nothing to drop.
            35 => { c.bytes32()?; let n = c.u32()? as usize; for _ in 0..c.counted(n, 2)? { c.string16()?; } c.finish()?; Ok(vec![0]) }
            36 => empty(c),
            37 => { c.u64()?; empty(c) }                               // abortPreparedPublication
            op => Err(Error::invalid(format!("source storage op {op} is unknown"))),
        }
    }

    fn upload(&mut self, token: u64) -> Result<&mut Upload> {
        self.durable.sources.uploads.get_mut(&token).filter(|u| !u.sealed).ok_or_else(|| no_upload(token))
    }

    /// 14: `u64 token, bytes32 clientPayload` → the payload with every op 9 naming its uploaded document.
    fn metadata_frame(&mut self, c: &mut Cursor) -> Result<Vec<u8>> {
        let token = c.u64()?;
        let client = c.bytes32()?.to_vec();
        c.finish()?;
        let u = self.durable.sources.uploads.get(&token).filter(|u| u.sealed).ok_or_else(|| Error::invalid(format!("upload {token} is not sealed")))?;
        let muts = mutation::decode(&client, false)?;
        let mut c2 = Cursor::new(&client);
        c2.u32()?;
        let mut w = Writer::new();
        w.u32(muts.len() as u32);
        for m in &muts {
            let raw = c2.bytes32()?;
            match m {
                Mutation::SourceUpload { index, key, ordinal } => {
                    let g = u.groups.iter().find(|g| g.ordinal == *ordinal && g.index == *index && g.key == *key).ok_or_else(|| Error::invalid(format!("upload {token} has no document {ordinal} for that index and key")))?;
                    let mut r = Writer::new();
                    r.u64(u.file).u64(g.offset).u64(g.length);
                    let mut x = Writer::new();
                    x.u8(9).string16(index).bytes32(key).bytes32(&r.finish());
                    w.bytes32(&x.finish());
                }
                _ => { w.bytes32(raw); }
            }
        }
        self.durable.sources.uploads.remove(&token);
        Ok(w.finish())
    }

    /// The JSON an op 9 reference names, read through the source file's handle.
    pub(crate) fn source_document(&mut self, reference: &[u8]) -> Result<(u64, Vec<u8>)> {
        let bad = || Error::corruption("large-document reference is damaged or names a missing source file");
        let mut c = Cursor::new(reference);
        let (file, offset, length) = (c.u64().map_err(|_| bad())?, c.u64().map_err(|_| bad())?, c.u64().map_err(|_| bad())?);
        c.finish().map_err(|_| bad())?;
        let h = self.durable.sources.files.get(&file).and_then(|f| f.handle).ok_or_else(bad)?;
        let vfs = self.vfs.as_deref_mut().ok_or_else(bad)?;
        let mut magic = [0; 4];
        if offset < 4 || vfs.read(h, 0, &mut magic).map_err(|_| bad())? != 4 || magic != MAGIC {
            return Err(Error::corruption(format!("source file {file} does not start with the source file magic")));
        }
        let mut b = vec![0; usize::try_from(length).map_err(|_| bad())?];
        if !b.is_empty() && vfs.read(h, offset, &mut b).map_err(|_| bad())? != b.len() { return Err(bad()); }
        Ok((file, b))
    }

    /// `prepare_write` applied an op 9 of `file`: the WAL now holds it until the segment of this layer is published.
    pub(crate) fn source_written(&mut self, file: u64) {
        let g = self.durable.sources.generation;
        self.durable.sources.files.entry(file).or_default().wal_generation = Some(g);
    }

    /// 10: source files nothing holds any more.
    fn source_cleanup(&mut self) -> Vec<u8> {
        let s = &self.durable.sources;
        let mut held: BTreeSet<u64> = s.uploads.values().map(|u| u.file).collect();
        held.extend(s.files.iter().filter(|(_, f)| f.wal_generation.is_some()).map(|(id, _)| *id));
        // A file stays while an in-memory layer holds a version from it (hot, frozen, resident), even one a newer write
        // superseded; segments read back from files hold their own copy.
        let d = &self.durable;
        for l in d.frozen_layer().into_iter().chain([&d.active]) { held.extend(l.entries.values().flatten().filter_map(|x| x.source)); }
        for r in &d.resident { held.extend(r.sources.values().copied()); }
        let ids: Vec<u64> = s.files.keys().filter(|id| !held.contains(id)).copied().collect();
        let mut w = Writer::new();
        w.u32(ids.len() as u32);
        for id in ids { w.u64(id); }
        w.finish()
    }

    /// 30: the next answer of a streamed result: `u8 done, u8 documentDone, u32 document` + bytes.
    fn pull(&mut self, view: u32, token: u32) -> Result<Vec<u8>> {
        let s = self.durable.sources.streams.get_mut(&(view, token)).ok_or_else(|| Error::invalid(format!("no streamed result {token} in view {view}")))?;
        let last = s.parts.len().saturating_sub(1);
        let Some((bytes, reads)) = s.parts.get_mut(s.doc) else { return Ok(vec![1, 1, 0, 0, 0, 0]) };
        let doc = s.doc as u32;
        let mut out = vec![0, 0];
        out.extend(doc.to_le_bytes());
        if *reads > 0 { *reads -= 1; return Ok(out); }
        let end = (s.at + PIECE).min(bytes.len());
        out.extend_from_slice(&bytes[s.at..end]);
        if end == bytes.len() {
            out[1] = 1;
            out[0] = (s.doc == last) as u8;
            s.doc += 1;
            s.at = 0;
        } else {
            s.at = end;
        }
        Ok(out)
    }
}

fn no_upload(token: u64) -> Error { Error::invalid(format!("no open upload {token}")) }
fn write_failed() -> Error { Error::corruption("writing a source file failed") }

fn write_all(vfs: &mut dyn sedimentdb_core::vfs::Vfs, h: Handle, at: u64, bytes: &[u8]) -> Result<()> {
    let mut done = 0;
    while done < bytes.len() { done += vfs.write(h, at + done as u64, &bytes[done..]).map_err(|_| write_failed())?.max(1); }
    Ok(())
}

/// Recovery: the id in a source file or marker name.
pub(crate) fn file_id(name: &str, prefix: &str, suffix: &str) -> Option<u64> {
    let d = name.strip_prefix(prefix)?.strip_suffix(suffix)?;
    (d.len() == 16 && d.bytes().all(|b| b.is_ascii_digit())).then(|| d.parse().ok()).flatten()
}
