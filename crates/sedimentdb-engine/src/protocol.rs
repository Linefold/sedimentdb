//! Request framing, command dispatch and the direct write ABI.

use std::collections::BTreeMap;
use sedimentdb_core::catalog::Catalog;
use sedimentdb_core::error::{Error, Result};
use sedimentdb_core::hot::IndexStore;
use sedimentdb_core::mutation::{self, Mutation};
use sedimentdb_core::wire::{Cursor, Writer};
use crate::transaction::{Changes, PendingCommit, Transaction};
use crate::{get, read};
use sedimentdb_core::segment::Event;

/// Command tags of framed requests.
pub mod tag {
    pub const DUMP: u16 = 7;
    pub const COMMIT_PREPARED_SEGMENT: u16 = 9;
    pub const PLAN_QUERY_EXACT: u16 = 13;
    pub const SELECT_COMPACTION: u16 = 26;
    pub const START_COMPACTION: u16 = 27;
    pub const STEP_COMPACTION: u16 = 28;
    pub const FINISH_COMPACTION: u16 = 29;
    pub const PLAN_COMPACTION_PUBLICATION: u16 = 30;
    pub const ABORT_COMPACTION: u16 = 31;
    pub const COMMIT_COMPACTION: u16 = 52;
    pub const INSTALL_COMPACTED_VFS_SEGMENT: u16 = 63;
    pub const PLAN_MULTI_GET: u16 = 32;
    pub const EXECUTE_QUERY_VFS: u16 = 43;
    pub const MATERIALIZE_QUERY_VFS: u16 = 44;
    pub const MATERIALIZE_MULTI_GET_VFS: u16 = 45;
    pub const VFS_CACHE_METRICS: u16 = 48;
    pub const RECOVER_DURABLE_STATE: u16 = 54;
    pub const PLAN_RECOVERY: u16 = 53;
    pub const PLAN_SEGMENT_PUBLICATION: u16 = 55;
    pub const INSTALL_VFS_SEGMENT: u16 = 62;
    pub const CONFIGURE_CATALOG: u16 = 64;
    pub const QUERY_METRICS: u16 = 74;
    pub const SEAL_SEGMENT_NEXT: u16 = 82;
    pub const SEAL_SEGMENT_ABORT: u16 = 83;
    pub const FREEZE_HOT: u16 = 86;
    pub const REFERENCED_SEGMENTS: u16 = 87;
    pub const SOURCE_STORAGE: u16 = 90;
    pub const INSPECT_FILE: u16 = 91;
    pub const MEMORY: u16 = 93;
    pub const BEGIN_TRANSACTION: u16 = 94;
    pub const COMMIT_TRANSACTION: u16 = 96;
    pub const ABORT_TRANSACTION: u16 = 97;
}

/// Largest request, and the larger limit for SOURCE_STORAGE 20 (a whole frozen payload in one request).
pub const MAX_REQUEST: usize = 64 << 20;
pub const MAX_SOURCE_BUILD_REQUEST: usize = (128 << 20) + 26;

/// The answer to one dispatch: status (0 ok) and the payload or the error text.
pub struct Response {
    pub request_id: u32,
    pub status: u16,
    pub bytes: Vec<u8>,
}

/// A result waiting for MATERIALIZE_*: a query's (44) or a multi-get's (45).
pub(crate) enum Pending { Query(read::Plan), Get(get::Get) }

#[derive(Default)]
pub struct Protocol {
    pub catalog: Catalog,
    /// The catalog as loaded from its file (schema op 0) or created (op 3): recovery replays segments' schema changes
    /// onto it, however often it runs.
    pub(crate) stored_catalog: Catalog,
    pub(crate) open_transaction_limit: u32,
    /// Live indexes by name (created by createIndex mutations, not by the catalog alone).
    pub indexes: BTreeMap<String, IndexStore>,
    /// Version ids handed out so far; the next upsert gets `allocated + 1`.
    pub allocated_versions: u64,
    /// WAL bytes written since the last freeze (`needs_segment*`).
    pub wal_bytes: u64,
    /// The one planned query (txn, id) awaiting EXECUTE, and the one result awaiting MATERIALIZE. A successful plan
    /// replaces the query, EXECUTE / PLAN_MULTI_GET replace the result, any write drops both.
    pending_query: Option<(u32, u32, read::Plan)>,
    pending_result: Option<(u32, u32, Pending)>,
    pub(crate) next_query_id: u32,
    /// Open transactions by id, the last id handed out, the commit sequence the engine knows, change history.
    pub(crate) txns: BTreeMap<u32, Transaction>,
    pub(crate) next_txn: u32,
    pub(crate) commit_seq: u64,
    pub(crate) changes: Changes,
    pub(crate) pending_commit: Option<PendingCommit>,
    /// Freeze, segments, publication, recovery (segment.rs).
    pub durable: crate::segment::Durable,
    /// A fresh write applied an uploaded document and the worker has not yet reported it durable (`commit_write`).
    pub(crate) source_commit_pending: bool,
    /// The worker's files (`sedimentdb_vfs` imports in wasm).
    pub vfs: Option<Box<dyn sedimentdb_core::vfs::Vfs>>,
}

/// The `u32 queryId` body of tags 43/44/45.
fn vfs_id(c: &mut Cursor, text: &str) -> Result<u32> {
    let id = c.u32().map_err(|_| Error::invalid(text))?;
    c.finish().map_err(|_| Error::invalid(text))?;
    Ok(id)
}

/// Tags that may run while a transaction's commit frames are being applied (durability and diagnostics only).
const RUN_WHILE_COMMITTING: [u16; 13] = [9, 48, 53, 54, 55, 62, 74, 82, 83, 86, 87, 90, 91];

impl Protocol {
    pub fn new() -> Self { Self { open_transaction_limit: 256, ..Self::default() } }

    pub fn catalog_version(&self) -> u32 { self.catalog.version }

    pub fn set_open_transaction_limit(&mut self, limit: u32) -> bool {
        if !(1..=4096).contains(&limit) { return false; }
        self.open_transaction_limit = limit;
        true
    }

    /// `sedimentdb_schema(op)`: 0 load a stored catalog, 1 plan a change (→ its schema record), 2 the catalog JSON,
    /// 3 create from index schemas, 4 the createIndex payload of every index.
    pub fn schema(&mut self, op: u32, input: &[u8]) -> Result<Vec<u8>> {
        match op {
            0 => { self.catalog = Catalog::decode(input)?; self.stored_catalog = self.catalog.clone(); Ok(Vec::new()) }
            1 => Ok(self.catalog.change(input)?.schema_record()),
            2 => Ok(if self.catalog.is_configured() { self.catalog.encode().into_bytes() } else { Vec::new() }),
            3 => { self.catalog = Catalog::create(input)?; self.stored_catalog = self.catalog.clone(); Ok(Vec::new()) }
            4 if !self.catalog.is_configured() => Err(Error::invalid("no schema is configured yet")),
            4 => Ok(self.catalog.initial_payload()),
            _ => Err(Error::invalid(format!("schema operation {op} is unknown"))),
        }
    }

    /// `sedimentdb_dispatch_payload`: one framed request `u32 requestId, u32 payloadLength, u16 tag, payload`.
    pub fn dispatch(&mut self, frame: &[u8]) -> Response {
        let fail = |id, e: Error| Response { request_id: id, status: e.status, bytes: e.text.into_bytes() };
        let first_u32 = |b: &[u8]| if b.len() >= 4 { u32::from_le_bytes(b[0..4].try_into().unwrap()) } else { 0 };
        if frame.len() < 10 { return fail(first_u32(frame), Error::invalid(format!("request of {} bytes is shorter than its 10-byte header", frame.len()))); }
        let id = first_u32(frame);
        let payload_len = u32::from_le_bytes(frame[4..8].try_into().unwrap()) as usize;
        let tag = u16::from_le_bytes(frame[8..10].try_into().unwrap());
        let limit = if tag == tag::SOURCE_STORAGE && frame.get(10) == Some(&20) { MAX_SOURCE_BUILD_REQUEST } else { MAX_REQUEST };
        if frame.len() > limit { return fail(id, Error::invalid(format!("request of {} bytes is over the {limit}-byte limit", frame.len()))); }
        if payload_len.checked_add(10) != Some(frame.len()) { return fail(id, Error::invalid(format!("header says {payload_len} payload bytes, the request has {}", frame.len() - 10))); }
        match self.execute(tag, &frame[10..]) {
            Ok(bytes) => Response { request_id: id, status: 0, bytes },
            Err(e) => fail(id, e),
        }
    }

    fn execute(&mut self, tag: u16, payload: &[u8]) -> Result<Vec<u8>> {
        if self.pending_commit.is_some() && !RUN_WHILE_COMMITTING.contains(&tag) { return Err(Error::corruption(format!("command {tag} must wait: a transaction commit is being applied"))); }
        let mut c = Cursor::new(payload);
        let txn = if matches!(tag, tag::PLAN_QUERY_EXACT | tag::PLAN_MULTI_GET | tag::EXECUTE_QUERY_VFS | tag::MATERIALIZE_QUERY_VFS | tag::MATERIALIZE_MULTI_GET_VFS) {
            let txn = c.u32()?;
            self.read_view(txn)?;
            // A plan reads the index its body names first: the transaction's staged writes there take effect now.
            if txn != 0 && matches!(tag, tag::PLAN_QUERY_EXACT | tag::PLAN_MULTI_GET) && let Ok(name) = Cursor::new(&payload[4..]).string16() {
                self.settle(txn, name);
            }
            txn
        } else { 0 };
        match tag {
            tag::DUMP => { c.finish()?; Ok(self.dump()) }
            tag::PLAN_QUERY_EXACT => {
                let plan = read::plan(|name| self.store(txn, name), &mut c)?;
                self.record_index_read(txn, &plan.index);
                let id = self.next_query_id(txn);
                self.pending_query = Some((txn, id, plan));
                let mut w = Writer::new();
                w.u32(id).u32(0).u32(0);
                Ok(w.finish())
            }
            tag::EXECUTE_QUERY_VFS => {
                let id = vfs_id(&mut c, "execute takes a transaction and a query id only")?;
                if !matches!(&self.pending_query, Some((t, i, _)) if (*t, *i) == (txn, id)) { return Err(Error::corruption(format!("query {id} is not the planned query"))); }
                let (_, _, mut plan) = self.pending_query.take().unwrap();
                let store = self.store(txn, &plan.index).ok_or_else(|| Error::index_not_found(&plan.index))?;
                let e = read::execute(store, &plan);
                let out = read::encode_execution(id, &e);
                plan.result = Some(e);
                self.pending_result = Some((txn, id, Pending::Query(plan)));
                Ok(out)
            }
            tag::PLAN_MULTI_GET => {
                let g = get::decode(&mut c)?;
                get::check(self.store(txn, &g.index).ok_or_else(|| Error::index_not_found(&g.index))?, &g)?;
                self.record_key_reads(txn, &g.index, &g.keys);
                let id = self.next_query_id(txn);
                self.pending_result = Some((txn, id, Pending::Get(g)));
                let mut w = Writer::new();
                w.u32(id).u32(0);
                Ok(w.finish())
            }
            tag::MATERIALIZE_QUERY_VFS | tag::MATERIALIZE_MULTI_GET_VFS => {
                let id = vfs_id(&mut c, "materialize takes a transaction and a result id only")?;
                let Some((_, _, p)) = self.pending_result.as_ref().filter(|(t, i, _)| (*t, *i) == (txn, id)) else {
                    return Err(Error::corruption(format!("no result {id} is waiting")));
                };
                if matches!(p, Pending::Get(_)) != (tag == tag::MATERIALIZE_MULTI_GET_VFS) { return Err(Error::invalid(format!("result {id} is of the other kind (query vs multi-get)"))); }
                let Some((_, _, p)) = self.pending_result.take() else { unreachable!() };
                match p {
                    Pending::Query(plan) => {
                        let store = self.store(txn, &plan.index).ok_or_else(|| Error::index_not_found(&plan.index))?;
                        let e = plan.result.as_ref().expect("a waiting query result was executed");
                        // Large documents (sources.rs) are streamed, from any view.
                        if let Some((body, parts)) = read::streamed_parts(store, &plan, e) {
                            let reads: Vec<(Vec<u8>, usize)> = parts.into_iter().zip(&e.hits)
                                .map(|((b, read_first), (k, _))| { let n = if read_first { store.docs[k].json.len().div_ceil(crate::sources::PIECE).max(1) } else { 0 }; (b, n) }).collect();
                            return Ok(self.durable.sources.stream(txn, 1, &body, &[], reads));
                        }
                        read::materialize(store, &plan, e)
                    }
                    Pending::Get(g) => {
                        let store = self.store(txn, &g.index).ok_or_else(|| Error::index_not_found(&g.index))?;
                        match get::streamed_parts(store, &g) {
                            Some((head, tail, parts)) => Ok(self.durable.sources.stream(txn, 2, &head, &tail, parts)),
                            None => Ok(get::materialize(store, &g)),
                        }
                    }
                }
            }
            tag::BEGIN_TRANSACTION => self.begin_transaction(&mut c),
            tag::COMMIT_TRANSACTION => self.commit_transaction(&mut c),
            tag::ABORT_TRANSACTION => self.abort_transaction(&mut c),
            _ => self.durable_execute(tag, payload).unwrap_or_else(|| Err(Error::unsupported(format!("unsupported command {tag}")))),
        }
    }

    fn next_query_id(&mut self, txn: u32) -> u32 {
        let n = match self.txns.get_mut(&txn) { Some(t) => &mut t.next_query_id, None => &mut self.next_query_id };
        *n += 1;
        *n
    }

    /// Any write drops the planned query and the waiting result.
    pub(crate) fn clear_reads(&mut self) { self.pending_query = None; self.pending_result = None; }

    /// `sedimentdb_commit_write(seq)`: the worker's WAL holds the last write at `seq`; the engine learns `seq` (for
    /// transaction conflicts). Answers false for a large-document write before the engine knows its WAL (activateWal or
    /// recovery): that write's source file could not be tied to a WAL yet. A write after a large-document write is
    /// refused until this came.
    pub fn commit_write(&mut self, seq: u64) -> bool {
        if self.source_commit_pending && !self.durable.sources.wal_active { return false; }
        self.source_commit_pending = false;
        self.learn_sequence(seq);
        true
    }

    /// `sedimentdb_prepare_write`: apply one write frame's payload now; answer
    /// `u32 mutations, u32 first version id` (the next version id before this write, or the replayed frame's).
    /// With `transaction != 0` the frame is staged into that transaction instead (`u32 mutations, u32 stages`).
    pub fn prepare_write(&mut self, payload: &[u8], frame_len: u32, commit_seq: u64, first_version_id: u32, transaction: u32) -> std::result::Result<Vec<u8>, Error> {
        if self.pending_commit.is_some() {
            let text = "writes must wait: a transaction commit is being applied";
            return Err(if transaction != 0 { Error::corruption(text) } else { Error::unsupported(text) });
        }
        if transaction != 0 { return self.stage(transaction, payload); }
        if self.source_commit_pending { return Err(Error::unsupported("the previous large-document write is not durable yet")); }
        // A frame that names its first version id (WAL replay) takes ids from there: the counter moves to just below
        // it before the payload is even decoded. 0 = allocate the next ids.
        let next = self.allocated_versions + 1;
        // A frame that names its first id must not reuse one. Ids are u32 on the wire, so the comparison is too.
        if first_version_id != 0 && first_version_id < next as u32 {
            return Err(Error::unsupported(format!("replayed frame starts at version {first_version_id}, below the next free id {}", next as u32)));
        }
        let first = if first_version_id != 0 { first_version_id as u64 } else { next };
        self.allocated_versions = first - 1;
        let seq = (commit_seq != 0).then_some(commit_seq);
        let muts = mutation::decode(payload, false)?;
        if muts.iter().any(|m| matches!(m, Mutation::Schema { .. })) {
            let [Mutation::Schema { catalog }] = muts.as_slice() else { return Err(Error::invalid("a schema record must be the only mutation of its write")) };
            self.apply_schema_record(catalog)?;
        } else {
            self.apply_writes(&muts, first, seq)?;
        }
        if let Some(s) = seq { self.learn_sequence(s); }
        self.clear_reads();
        self.wal_bytes = self.wal_bytes.saturating_add(frame_len as u64);
        let mut w = Writer::new();
        w.u32(muts.len() as u32).u32(u32::try_from(first).unwrap_or(u32::MAX));
        Ok(w.finish())
    }

    /// Document writes (and createIndex) of one frame: validate everything first, so a failed frame leaves no trace.
    fn apply_writes(&mut self, muts: &[Mutation], first_version: u64, seq: Option<u64>) -> Result<()> {
        let mut planned = Vec::with_capacity(muts.len());
        let mut version = first_version;
        let mut new_indexes: Vec<String> = Vec::new();
        for m in muts {
            match m {
                Mutation::CreateIndex { index, .. } => new_indexes.push(index.name.clone()),
                Mutation::Upsert { index, key, json } => {
                    let store = self.indexes.get(*index).ok_or_else(|| Error::index_not_found(index))?;
                    // An empty key is a malformed write (status 1); other bad keys do not fit the index (status 2).
                    if key.is_empty() { return Err(Error::invalid("document key is empty")); }
                    store.check_key(key)?;
                    if version > u32::MAX as u64 { return Err(Error::limit("version ids are exhausted (u32)")); }
                    planned.push(Some(store.document(json, version)?));
                    version += 1;
                    continue;
                }
                // A large document (sources.rs): read from its source file, read back by streaming.
                Mutation::SourceUpsert { index, key, reference } => {
                    if !self.indexes.contains_key(*index) { return Err(Error::index_not_found(index)); }
                    self.indexes[*index].check_key(key)?;
                    let (file, json) = self.source_document(reference)?;
                    let mut doc = self.indexes[*index].document(&json, version)?;
                    doc.streamed = true;
                    doc.source = Some(file);
                    planned.push(Some(doc));
                    version += 1;
                    continue;
                }
                Mutation::SourceUpload { .. } => return Err(Error::invalid("a large document must be uploaded through source storage first")),
                Mutation::Delete { index, key } => {
                    let store = self.indexes.get(*index).ok_or_else(|| Error::index_not_found(index))?;
                    store.check_key(key)?;
                }
                Mutation::Clear { index } => {
                    if !self.indexes.contains_key(*index) && !new_indexes.iter().any(|n| n == index) { return Err(Error::index_not_found(index)); }
                }
                Mutation::DeleteIndex { .. } => return Err(Error::invalid("indexes are deleted by schema records, not by a mutation")),
                Mutation::Schema { .. } => unreachable!(),
            }
            planned.push(None);
        }
        for (m, doc) in muts.iter().zip(planned) {
            match m {
                Mutation::CreateIndex { index, schema_version } => {
                    self.indexes.insert(index.name.clone(), IndexStore::new(index.clone()));
                    self.record(Some(Event::Create(sedimentdb_core::catalog::create_index_mutation(index, *schema_version))), None);
                }
                Mutation::Clear { index } => self.apply_clear(index, seq),
                Mutation::Upsert { index, key, .. } | Mutation::SourceUpsert { index, key, .. } => {
                    let doc = doc.unwrap();
                    if let Some(f) = doc.source { self.source_written(f); if seq.is_none() { self.source_commit_pending = true; } }
                    self.apply_upsert(index, key.to_vec(), doc, seq);
                }
                Mutation::Delete { index, key } => self.apply_delete(index, key, seq),
                _ => unreachable!(),
            }
        }
        self.allocated_versions = version - 1;
        Ok(())
    }

    /// A schema record (mutation op 8): the next catalog version. Indexes it drops lose their data; new ones start empty.
    fn apply_schema_record(&mut self, json: &[u8]) -> Result<()> {
        let next = Catalog::decode(json)?;
        if Some(next.version) != self.catalog.version.checked_add(1) { return Err(Error::invalid(format!("schema record has catalog version {}, expected {}", next.version, self.catalog.version as u64 + 1))); }
        // Exactly one change: one index created with the next id, or one deleted; every other index unchanged.
        let old = &self.catalog;
        let added: Vec<_> = next.indexes.iter().filter(|i| old.indexes.iter().all(|o| o.id != i.id)).collect();
        let removed = old.indexes.iter().filter(|o| next.indexes.iter().all(|i| i.id != o.id)).count();
        let kept = old.indexes.iter().all(|o| next.indexes.iter().find(|i| i.id == o.id).is_none_or(|i| i == o));
        let one_create = removed == 0 && added.len() == 1 && added[0].id == old.next_index_id && Some(next.next_index_id) == old.next_index_id.checked_add(1);
        let one_delete = removed == 1 && added.is_empty() && next.next_index_id == old.next_index_id;
        if !kept || !(one_create || one_delete) { return Err(Error::invalid("a schema record must add or remove exactly one index and keep the others")); }
        // Recorded like createIndex / deleteIndex, so segments and recovery replay the change.
        let gone: Vec<String> = self.catalog.indexes.iter().filter(|o| next.indexes.iter().all(|i| i.id != o.id)).map(|o| o.name.clone()).collect();
        for name in gone { self.indexes.remove(&name); self.record(Some(Event::Delete(name)), None); }
        let version = next.version;
        let new: Vec<_> = next.indexes.iter().filter(|n| self.catalog.indexes.iter().all(|o| o.id != n.id)).cloned().collect();
        for n in new {
            self.record(Some(Event::Create(sedimentdb_core::catalog::create_index_mutation(&n, version))), None);
            self.indexes.insert(n.name.clone(), IndexStore::new(n));
        }
        self.catalog = next;
        Ok(())
    }

    /// DUMP = 7: per index its definition, document count and term statistics; then segment count and versions.
    fn dump(&self) -> Vec<u8> {
        let mut w = Writer::new();
        let stores: Vec<&IndexStore> = self.indexes.values().collect();
        w.u32(stores.len() as u32);
        for s in stores {
            w.u32(s.index.id).string16(&s.index.name).u16(s.index.fields.len() as u16);
            for f in &s.index.fields {
                w.u32(f.id).string16(&f.name).u8(f.ty as u8).u8(f.cardinality as u8).u8(f.range as u8).u8(f.sort as u8).u8(f.standard_analyzer as u8);
            }
            w.u64(s.docs.len() as u64);
            for v in self.durable.index_stats(&s.index.name, &s.index.fields) { w.u64(v); }
        }
        w.u32(self.durable.segment_count()).u64(self.allocated_versions);
        w.finish()
    }
}
