//! Transactions: BEGIN/COMMIT/ABORT, staged writes, read views, conflicts and commit frames.
//!
//! - A transaction reads the database as it was at BEGIN plus its own staged writes. Views are copy-on-write: a view
//!   shares the live index (`IndexStore` clones are O(1)) until the live index changes, which then copies once for all
//!   views sharing it. Staged writes wait beside the view's store and are applied (copying it, if still shared) only
//!   when the transaction reads through the view (`View::settle`), so a transaction that only writes copies nothing.
//! - Reads leave records: a query (PLAN_QUERY_EXACT) records its whole index, a multi-get or a staged write its key with
//!   the version the transaction saw (first record wins). Nothing read or staged in an index after the transaction
//!   staged a clear of it is recorded (it no longer sees anyone else's data there); earlier records stay. COMMIT of a
//!   read-write transaction with staged writes fails with CONFLICT when an index it read whole changed at a commit sequence above its begin
//!   sequence, or when a recorded key's index did and the key's live version is no longer the one it saw.
//! - Changes get the commit sequence the engine learns with them (WAL replay, `apply_commit`); live client writes do not
//!   know theirs, so they wait in `pending` and take the next sequence the engine learns (`commit_write`, `apply_commit`,
//!   a replayed frame).
//! - Applying a read-write transaction's commit, a delete removes a key only if it still holds the version the
//!   transaction's snapshot had: a document a live write put there after BEGIN survives, though the frame says delete.
//!   Write-mode deletes and every clear are blind.
//! - COMMIT turns the staged writes into WAL frames of at most 4 MiB (one final op per key, clears first, keys in byte
//!   order, indexes in name order); version ids are handed out at commit. The worker takes every frame, then applies them.

use crate::protocol::Protocol;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use sedimentdb_core::error::{Error, Result, TRANSACTION_ENDED, status};
use sedimentdb_core::hot::{Doc, IndexStore, Key};
use sedimentdb_core::mutation::{self, Mutation};
use sedimentdb_core::wire::{Cursor, Writer};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Mode { ReadOnly, ReadWrite, Write }

pub struct Transaction {
    pub mode: Mode,
    pub begin_seq: u64,
    /// Versions with ids up to this one were written before BEGIN (the transaction can see them).
    begin_version: u64,
    /// `Changes::clock` at BEGIN.
    begin_clock: u64,
    catalog_version: u32,
    /// Indexes whose state differs from the live one for this transaction: its begin state plus its staged writes.
    pub views: BTreeMap<String, View>,
    staged: BTreeMap<String, Staged>,
    stages: u32,
    /// Query ids count per view (the database has its own counter).
    pub next_query_id: u32,
    read_indexes: BTreeSet<String>,
    /// Keys read by multi-gets or staged, with the version the transaction saw (None = missing).
    read_keys: BTreeMap<(String, Key), Option<u64>>,
}

impl Transaction {
    fn cleared(&self, index: &str) -> bool { self.staged.get(index).is_some_and(|s| s.clear) }
}

/// One index as a transaction sees it: its store (as at BEGIN plus applied staged writes) and staged writes not yet
/// applied, per key the final state.
#[derive(Clone)]
pub struct View { pub store: IndexStore, pending: BTreeMap<Key, Option<Doc>> }

impl View {
    fn new(store: IndexStore) -> View { View { store, pending: BTreeMap::new() } }
    /// The version of `key` the view holds (staged documents have version 0).
    fn version(&self, key: &[u8]) -> Option<u64> {
        match self.pending.get(key) { Some(d) => d.as_ref().map(|d| d.version), None => self.store.docs.get(key).map(|d| d.version) }
    }
    /// Stage a write: a clear starts from an empty store; a document write goes into the store when the view owns it,
    /// else waits.
    fn stage(&mut self, key: Option<Key>, doc: Option<Doc>) {
        let Some(k) = key else { self.pending.clear(); self.store.clear(); return };
        if !self.store.exclusive() { self.pending.insert(k, doc); return; }
        self.settle();
        match doc { Some(d) => { self.store.upsert(k, d); } None => self.store.remove(&k) }
    }
    /// Apply the waiting writes before a read.
    pub(crate) fn settle(&mut self) {
        for (k, d) in std::mem::take(&mut self.pending) { match d { Some(d) => { self.store.upsert(k, d); } None => self.store.remove(&k) } }
    }
}

/// One index's staged writes after an optional clear, per key: the final state (None = delete) and the snapshot's
/// version of it (what a read-write delete removes).
#[derive(Default)]
struct Staged {
    clear: bool,
    writes: BTreeMap<Key, StagedWrite>,
}

struct StagedWrite { state: Option<(Vec<u8>, u64)>, snapshot: Option<u64> }

/// The commit sequence of each index's last change, for conflict checks. Kept only while a transaction is open (live
/// changes waiting for their sequence are always kept).
#[derive(Default)]
pub struct Changes {
    index: HashMap<String, u64>,
    pending: BTreeSet<String>,
    /// Counts replaced versions (`Layer::retain`), to tell which readers began before a replacement.
    pub(crate) clock: u64,
}

impl Changes {
    pub fn record(&mut self, index: &str, seq: Option<u64>) {
        match seq { Some(s) => self.stamp_one(index.to_string(), s), None => { self.pending.insert(index.to_string()); } }
    }
    fn stamp_one(&mut self, i: String, s: u64) { let m = self.index.entry(i).or_default(); *m = (*m).max(s); }
    /// Live writes so far get commit sequence `s`.
    pub fn stamp(&mut self, s: u64) { for i in std::mem::take(&mut self.pending) { self.stamp_one(i, s); } }
    fn forget_stamped(&mut self) { self.index.clear(); }
    fn index_after(&self, i: &str, s: u64) -> bool { self.index.get(i).is_some_and(|&c| c > s) }
}

/// A committed transaction whose frames the worker is appending to the WAL and applying.
pub struct PendingCommit {
    frames: Vec<Vec<u8>>,
    /// Each frame's length, kept after the worker takes the frame (`needs_segment_before_commit_part`).
    lengths: Vec<u32>,
    parts: Vec<Vec<Write>>,
    taken: usize,
    applied: usize,
}

/// A write as applied. `Delete(_, _, Some(seen))` removes the key only if its live version is still `seen`; None = blind.
enum Write { Clear(String), Upsert(String, Key, Vec<u8>), Delete(String, Key, Option<Option<u64>>) }

/// Frames hold at most 4 MiB (payload ≤ 4 MiB − 52); a larger single write gets a frame of its own.
const FRAME_LIMIT: usize = (4 << 20) - 52;
/// Staged writes of one transaction may hold at most this much estimated memory.
const MEMORY_LIMIT: u64 = 64 << 20;

fn ended() -> Error { Error::new(TRANSACTION_ENDED | status::TRANSACTION_COMPLETE, "the transaction is not open") }
fn ending(e: Error) -> Error { Error::new(e.status | TRANSACTION_ENDED, e.text) }

/// Estimated staged memory of one document: a fixed 742 for the entry and its view copy, and 4 bytes per analyzed text
/// byte (word list plus postings). ponytail: an estimate, not allocator truth.
fn staged_memory(doc: &Doc) -> u64 { 742 + 4 * doc.text_bytes }

impl Protocol {
    pub(crate) fn begin_transaction(&mut self, c: &mut Cursor) -> Result<Vec<u8>> {
        let mode = c.u8()?;
        c.finish()?;
        let mode = match mode { 0 => Mode::ReadOnly, 1 => Mode::ReadWrite, 2 => Mode::Write, m => return Err(Error::invalid(format!("transaction mode {m} is unknown"))) };
        if self.txns.len() >= self.open_transaction_limit as usize { return Err(Error::new(status::TOO_MANY_TRANSACTIONS, format!("{} transactions are already open", self.txns.len()))); }
        self.next_txn += 1;
        let id = self.next_txn;
        self.txns.insert(id, Transaction {
            mode, begin_seq: self.commit_seq, begin_version: self.allocated_versions, begin_clock: self.changes.clock, catalog_version: self.catalog.version, views: BTreeMap::new(), staged: BTreeMap::new(),
            stages: 0, next_query_id: 0, read_indexes: BTreeSet::new(), read_keys: BTreeMap::new(),
        });
        let mut w = Writer::new();
        w.u32(id).u64(self.commit_seq);
        Ok(w.finish())
    }

    /// The open transaction `id`, or the error that ends it (unknown → ended, schema changed since BEGIN → removed).
    fn live_transaction(&mut self, id: u32) -> Result<&mut Transaction> {
        let version = self.catalog.version;
        let t = self.txns.get(&id).ok_or_else(ended)?;
        if t.catalog_version != version {
            let began = t.catalog_version;
            self.txns.remove(&id);
            self.forget_if_idle();
            return Err(Error::new(TRANSACTION_ENDED | status::SCHEMA_CHANGED, format!("the schema changed (catalog version {began} → {version}) after transaction {id} began")));
        }
        Ok(self.txns.get_mut(&id).unwrap())
    }

    /// The read prefix of tags 13/32/43/44/45: check the transaction can read.
    pub(crate) fn read_view(&mut self, txn: u32) -> Result<()> {
        if txn == 0 { return Ok(()); }
        if self.live_transaction(txn)?.mode == Mode::Write { return Err(Error::invalid(format!("transaction {txn} is write-only and cannot read"))); }
        Ok(())
    }

    /// An index as transaction `txn` (0 = the database) sees it.
    pub(crate) fn store(&self, txn: u32, name: &str) -> Option<&IndexStore> {
        self.txns.get(&txn).and_then(|t| t.views.get(name)).map(|v| &v.store).or_else(|| self.indexes.get(name))
    }

    /// Before transaction `txn` reads index `name`: apply its waiting staged writes there.
    pub(crate) fn settle(&mut self, txn: u32, name: &str) {
        if let Some(v) = self.txns.get_mut(&txn).and_then(|t| t.views.get_mut(name)) { v.settle(); }
    }

    pub(crate) fn record_index_read(&mut self, txn: u32, index: &str) {
        if let Some(t) = self.txns.get_mut(&txn).filter(|t| !t.cleared(index)) { t.read_indexes.insert(index.to_string()); }
    }
    pub(crate) fn record_key_reads(&mut self, txn: u32, index: &str, keys: &[Key]) {
        let Some(store) = self.store(txn, index) else { return };
        let seen: Vec<_> = keys.iter().map(|k| (k.clone(), store.docs.get(k).map(|d| d.version))).collect();
        if let Some(t) = self.txns.get_mut(&txn).filter(|t| !t.cleared(index)) {
            for (k, v) in seen { t.read_keys.entry((index.to_string(), k)).or_insert(v); }
        }
    }

    /// Before the live index `name` changes, give every reading transaction that still shares it its begin state.
    /// Answers the newest version id an open reader can see: postings of replaced versions up to it are retained.
    pub(crate) fn detach(&mut self, name: &str) -> Option<u64> {
        let readers = self.txns.values().filter(|t| t.mode != Mode::Write).map(|t| t.begin_version).max();
        let Some(live) = self.indexes.get(name) else { return readers };
        for t in self.txns.values_mut().filter(|t| t.mode != Mode::Write && !t.views.contains_key(name)) {
            t.views.insert(name.to_string(), View::new(live.clone()));
        }
        readers
    }

    /// `sedimentdb_prepare_write(…, transaction)`: stage a frame into an open transaction. Every failure ends it.
    pub(crate) fn stage(&mut self, id: u32, payload: &[u8]) -> Result<Vec<u8>> {
        let t = self.live_transaction(id)?;
        if t.mode == Mode::ReadOnly {
            self.txns.remove(&id);
            self.forget_if_idle();
            return Err(Error::new(TRANSACTION_ENDED | status::INVALID, format!("transaction {id} is read-only and cannot write")));
        }
        let r = self.stage_checked(id, payload);
        if r.is_err() { self.txns.remove(&id); self.forget_if_idle(); }
        r.map_err(ending)
    }

    fn stage_checked(&mut self, id: u32, payload: &[u8]) -> Result<Vec<u8>> {
        let muts = mutation::decode(payload, true)?;
        // Validate against the transaction's view of each index before staging anything.
        let mut docs = Vec::with_capacity(muts.len());
        for m in &muts {
            let index = match m { Mutation::Clear { index } | Mutation::Upsert { index, .. } | Mutation::Delete { index, .. } | Mutation::SourceUpload { index, .. } | Mutation::SourceUpsert { index, .. } => *index, _ => unreachable!() };
            let store = self.store(id, index).ok_or_else(|| Error::index_not_found(index))?;
            let key_ok = |k: &[u8]| store.check_key(k).map_err(|e| Error::invalid(e.text));
            docs.push(match m {
                Mutation::Upsert { key, json, .. } => { key_ok(key)?; Some(store.document(json, 0)?) }
                Mutation::Delete { key, .. } => { key_ok(key)?; None }
                Mutation::SourceUpload { .. } | Mutation::SourceUpsert { .. } => return Err(Error::unsupported("transactions cannot stage large-document uploads")),
                _ => None,
            });
        }
        let live = &self.indexes;
        let t = self.txns.get_mut(&id).unwrap();
        let viewed = t.mode != Mode::Write;
        for (m, doc) in muts.iter().zip(docs) {
            let (index, key) = match m { Mutation::Clear { index } => (*index, None), Mutation::Upsert { index, key, .. } | Mutation::Delete { index, key } => (*index, Some(key.to_vec())), _ => unreachable!() };
            let s = t.staged.entry(index.to_string()).or_default();
            let view = viewed.then(|| t.views.entry(index.to_string()).or_insert_with(|| View::new(live[index].clone())));
            let Some(k) = key else {
                s.clear = true;
                s.writes.clear();
                if let Some(v) = view { v.stage(None, None); }
                continue;
            };
            let state = match m { Mutation::Upsert { json, .. } => Some((json.to_vec(), staged_memory(doc.as_ref().unwrap()))), _ => None };
            let seen = view.as_ref().and_then(|v| v.version(&k));
            if !s.clear { t.read_keys.entry((index.to_string(), k.clone())).or_insert(seen); }
            match s.writes.get_mut(&k) {
                Some(w) => w.state = state,
                None => { s.writes.insert(k.clone(), StagedWrite { state, snapshot: seen }); }
            }
            if let Some(v) = view { v.stage(Some(k), doc); }
        }
        let memory: u64 = t.staged.values().flat_map(|s| s.writes.values()).map(|w| w.state.as_ref().map_or(0, |(_, m)| *m)).sum();
        if memory > MEMORY_LIMIT { return Err(Error::limit(format!("staged writes need about {memory} bytes; the limit is {MEMORY_LIMIT}"))); }
        let upserts = t.staged.values().flat_map(|s| s.writes.values()).filter(|w| w.state.is_some()).count() as u64;
        if self.allocated_versions + upserts > u32::MAX as u64 { return Err(Error::limit("version ids are exhausted (u32)")); }
        t.stages += 1;
        let stages = t.stages;
        self.clear_reads();
        let mut w = Writer::new();
        w.u32(muts.len() as u32).u32(stages);
        Ok(w.finish())
    }

    /// `u32 id`; bytes after it still end the transaction.
    fn transaction_id(&mut self, c: &mut Cursor) -> Result<u32> {
        let id = c.u32()?;
        if let Err(e) = c.finish() {
            if self.txns.remove(&id).is_some() { self.forget_if_idle(); return Err(ending(e)); }
            return Err(e);
        }
        Ok(id)
    }

    pub(crate) fn abort_transaction(&mut self, c: &mut Cursor) -> Result<Vec<u8>> {
        let id = self.transaction_id(c)?;
        self.txns.remove(&id).ok_or_else(ended)?;
        self.forget_if_idle();
        Ok(Vec::new())
    }

    /// COMMIT_TRANSACTION: `u64 beginSeq, u32 frames`; the frames wait in `pending_commit`.
    pub(crate) fn commit_transaction(&mut self, c: &mut Cursor) -> Result<Vec<u8>> {
        let id = self.transaction_id(c)?;
        self.live_transaction(id)?;
        let t = self.txns.remove(&id).unwrap();
        // Write-mode transactions write blind: nothing they do can conflict.
        let live_version = |i: &str, k: &Key| self.indexes.get(i).and_then(|s| s.docs.get(k)).map(|d| d.version);
        let conflict = !t.staged.is_empty() && t.mode == Mode::ReadWrite && (
            t.read_indexes.iter().any(|i| self.changes.index_after(i, t.begin_seq))
            || t.read_keys.iter().any(|((i, k), seen)| self.changes.index_after(i, t.begin_seq) && live_version(i, k) != *seen));
        let frames = if conflict || t.staged.is_empty() { 0 } else { self.plan_commit(&t) };
        self.forget_if_idle();
        if conflict { return Err(Error::new(TRANSACTION_ENDED | status::CONFLICT, format!("data transaction {id} read was changed by a later commit"))); }
        let mut w = Writer::new();
        w.u64(t.begin_seq).u32(frames as u32);
        Ok(w.finish())
    }

    /// The writes of `t` in frame order, packed into frames.
    fn frame_parts(&self, t: &Transaction) -> Vec<(Vec<u8>, Vec<Write>)> {
        let mut parts: Vec<(Vec<u8>, Vec<Write>)> = Vec::new();
        let mut size = 4;
        let mut push = |bytes: Vec<u8>, write: Write| {
            if parts.is_empty() || (size + 4 + bytes.len() > FRAME_LIMIT && !parts.last().unwrap().1.is_empty()) { parts.push((Vec::new(), Vec::new())); size = 4; }
            size += 4 + bytes.len();
            let p = parts.last_mut().unwrap();
            p.0.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
            p.0.extend_from_slice(&bytes);
            p.1.push(write);
        };
        let rw = t.mode == Mode::ReadWrite;
        for (name, s) in &t.staged {
            if s.clear { let mut w = Writer::new(); mutation::encode_clear(&mut w, name); push(w.finish(), Write::Clear(name.clone())); }
            for (k, sw) in &s.writes {
                let mut w = Writer::new();
                match &sw.state {
                    Some((json, _)) => { mutation::encode_upsert(&mut w, name, k, json); push(w.finish(), Write::Upsert(name.clone(), k.clone(), json.clone())); }
                    None => {
                        mutation::encode_delete(&mut w, name, k);
                        push(w.finish(), Write::Delete(name.clone(), k.clone(), (rw && !s.clear).then_some(sw.snapshot)));
                    }
                }
            }
        }
        parts
    }

    fn plan_commit(&mut self, t: &Transaction) -> usize {
        let parts = self.frame_parts(t);
        let n = parts.len();
        let mut version = self.allocated_versions + 1;
        let mut frames = Vec::with_capacity(n);
        let mut writes = Vec::with_capacity(n);
        for (i, (body, ws)) in parts.into_iter().enumerate() {
            let mut payload = Vec::with_capacity(4 + body.len());
            payload.extend_from_slice(&(ws.len() as u32).to_le_bytes());
            payload.extend_from_slice(&body);
            frames.push(frame(&payload, u32::try_from(version).unwrap_or(u32::MAX), i + 1 < n));
            version += ws.iter().filter(|w| matches!(w, Write::Upsert(..))).count() as u64;
            writes.push(ws);
        }
        let lengths = frames.iter().map(|f| f.len() as u32).collect();
        self.pending_commit = Some(PendingCommit { frames, lengths, parts: writes, taken: 0, applied: 0 });
        n
    }

    /// `sedimentdb_commit_frame_bytes`: the WAL bytes an open transaction's commit would take (0 = none).
    pub fn commit_frame_bytes(&self, id: u32) -> u32 {
        let Some(t) = self.txns.get(&id) else { return 0 };
        self.frame_parts(t).iter().map(|(body, _)| 4 + body.len() as u32 + 52).sum()
    }

    /// `sedimentdb_take_commit_frame`: the next whole WAL frame of the pending commit.
    pub fn take_commit_frame(&mut self) -> Result<Vec<u8>> {
        let p = self.pending_commit.as_mut().filter(|p| p.taken < p.frames.len()).ok_or_else(|| Error::unsupported("no commit frame is waiting"))?;
        p.taken += 1;
        Ok(std::mem::take(&mut p.frames[p.taken - 1]))
    }

    /// `sedimentdb_needs_segment_before_commit_part`: freeze before applying the next part of a pending commit when that
    /// part's frame would not fit the hot budget (the same rule as a live write's admission).
    pub fn needs_segment_before_commit_part(&self) -> bool {
        let Some(p) = &self.pending_commit else { return false };
        p.applied < p.lengths.len() && self.needs_segment_before_sources(p.lengths[p.applied], 0)
    }

    /// `sedimentdb_apply_commit(seq)`: apply the next frame of the pending commit at WAL sequence `seq`.
    pub fn apply_commit(&mut self, seq: u64) -> Result<Vec<u8>> {
        let p = self.pending_commit.as_mut().ok_or_else(|| Error::unsupported("no commit is being applied"))?;
        if p.taken < p.frames.len() {
            let left = p.frames.len() - p.taken;
            self.pending_commit = None;
            return Err(Error::unsupported(format!("apply_commit came before {left} commit frames were taken; the commit is dropped")));
        }
        let part = std::mem::take(&mut p.parts[p.applied]);
        p.applied += 1;
        if p.applied == p.frames.len() { self.pending_commit = None; }
        let n = part.len() as u32;
        for w in part {
            match w {
                Write::Clear(i) => self.apply_clear(&i, Some(seq)),
                Write::Delete(i, k, seen) => {
                    if seen.is_none_or(|v| self.indexes[&i].docs.get(&k).map(|d| d.version) == v) { self.apply_delete(&i, &k, Some(seq)); }
                    else { self.changes.record(&i, Some(seq)); }
                }
                Write::Upsert(i, k, json) => {
                    self.allocated_versions += 1;
                    let doc = self.indexes[&i].document(&json, self.allocated_versions).expect("a staged document was validated when it was staged");
                    self.apply_upsert(&i, k, doc, Some(seq));
                }
            }
        }
        self.learn_sequence(seq);
        self.clear_reads();
        self.forget_if_idle();
        Ok(n.to_le_bytes().to_vec())
    }

    /// The engine learned that commit sequence `seq` is durable: stamp waiting live changes and move the sequence.
    pub(crate) fn learn_sequence(&mut self, seq: u64) {
        self.changes.stamp(seq);
        self.commit_seq = self.commit_seq.max(seq);
    }

    /// With no transaction open no stamped change can conflict any more (later BEGINs start at or above them).
    pub(crate) fn forget_if_idle(&mut self) { if self.txns.is_empty() { self.changes.forget_stamped(); } }

    /// Does an open reader still need version `v` that was replaced at clock `at`? (It began after `v` and before `at`.)
    pub(crate) fn reader_needs(&self, v: u64, at: u64) -> bool {
        self.txns.values().any(|t| t.mode != Mode::Write && t.begin_version >= v && t.begin_clock < at)
    }

    /// Keep `key`'s active-layer version for readers before a write replaces it (`visible` from `detach`).
    fn retain(&mut self, index: &str, key: &[u8], visible: u64) {
        self.changes.clock += 1;
        self.durable.active.retain(index, key, visible, self.changes.clock);
    }

    /// The three ways a write changes an index, shared by live writes, replay and commits: copy-on-write for readers,
    /// conflict records, and the durability record (segment.rs).
    pub(crate) fn apply_clear(&mut self, index: &str, seq: Option<u64>) {
        if let Some(v) = self.detach(index) {
            let keys: Vec<Key> = self.durable.active.entries.range((index.to_string(), Vec::new())..).take_while(|((n, _), _)| n == index).map(|((_, k), _)| k.clone()).collect();
            for k in keys { self.retain(index, &k, v); }
        }
        self.indexes.get_mut(index).unwrap().clear();
        self.changes.record(index, seq);
        self.record(Some(sedimentdb_core::segment::Event::Clear(index.to_string())), None);
    }
    pub(crate) fn apply_upsert(&mut self, index: &str, key: Key, doc: Doc, seq: Option<u64>) {
        if let Some(v) = self.detach(index) { self.retain(index, &key, v); }
        self.changes.record(index, seq);
        let doc = self.indexes.get_mut(index).unwrap().upsert(key.clone(), doc);
        self.record(None, Some((index, key, Some(doc))));
    }
    pub(crate) fn apply_delete(&mut self, index: &str, key: &[u8], seq: Option<u64>) {
        if let Some(v) = self.detach(index) { self.retain(index, key, v); }
        let store = self.indexes.get_mut(index).unwrap();
        // A delete of a key with no live version leaves no tombstone: there is nothing older for it to hide.
        if store.docs.contains_key(key) { store.remove(key); self.record(None, Some((index, key.to_vec(), None))); } else { self.durable.active.dirty = true; }
        self.changes.record(index, seq);
    }
}

/// A whole WAL frame: `u32 "SDWL", u32 frameLength, u32 payloadLength, 24 bytes the worker fills (WAL id, sequence,
/// salt), u32 firstVersionId, u32 continues`, payload, `u32 CRC32C, u32 0` (the worker fills the checksum).
fn frame(payload: &[u8], first_version: u32, continues: bool) -> Vec<u8> {
    let mut f = Vec::with_capacity(payload.len() + 52);
    f.extend_from_slice(b"SDWL");
    f.extend_from_slice(&(payload.len() as u32 + 52).to_le_bytes());
    f.extend_from_slice(&(payload.len() as u32).to_le_bytes());
    f.extend_from_slice(&[0; 24]);
    f.extend_from_slice(&first_version.to_le_bytes());
    f.extend_from_slice(&(continues as u32).to_le_bytes());
    f.extend_from_slice(payload);
    f.extend_from_slice(&[0; 8]);
    f
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn frames_carry_header_fields() {
        let f = frame(&[1, 0, 0, 0], 7, true);
        assert_eq!(f.len(), 56);
        assert_eq!(&f[0..4], b"SDWL");
        assert_eq!(u32::from_le_bytes(f[4..8].try_into().unwrap()), 56);
        assert_eq!(u32::from_le_bytes(f[36..40].try_into().unwrap()), 7);
        assert_eq!(u32::from_le_bytes(f[40..44].try_into().unwrap()), 1);
    }

    #[test]
    fn pending_changes_take_the_next_sequence() {
        let mut c = Changes::default();
        c.record("i", None);
        assert!(!c.index_after("i", 0));
        c.stamp(5);
        assert!(c.index_after("i", 4) && !c.index_after("i", 5));
        c.record("j", Some(9));
        c.record("j", Some(7));
        assert!(c.index_after("j", 8));
    }
}
