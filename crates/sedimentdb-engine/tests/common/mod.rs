//! The worker as the tests drive it: framed requests, direct write calls, files in an in-memory VFS.
#![allow(dead_code)]

use sedimentdb_core::vfs::{Handle, Vfs, VfsError};
use sedimentdb_core::wire::{Cursor, Writer};
use sedimentdb_engine::manifest::{Manifest, SegmentDescriptor};
use sedimentdb_engine::protocol::tag;
use sedimentdb_engine::Protocol;
use serde_json::Value;
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;

#[derive(Clone, Default)]
pub struct MemVfs(pub Rc<RefCell<HashMap<Handle, Vec<u8>>>>);

impl Vfs for MemVfs {
    fn size(&mut self, h: Handle) -> Result<u64, VfsError> { self.0.borrow().get(&h).map(|f| f.len() as u64).ok_or(VfsError) }
    fn read(&mut self, h: Handle, at: u64, buf: &mut [u8]) -> Result<usize, VfsError> {
        let files = self.0.borrow();
        let f = files.get(&h).ok_or(VfsError)?;
        let at = (at as usize).min(f.len());
        let n = buf.len().min(f.len() - at);
        buf[..n].copy_from_slice(&f[at..at + n]);
        Ok(n)
    }
    fn write(&mut self, h: Handle, at: u64, buf: &[u8]) -> Result<usize, VfsError> {
        let mut files = self.0.borrow_mut();
        let f = files.entry(h).or_default();
        let end = at as usize + buf.len();
        if f.len() < end { f.resize(end, 0); }
        f[at as usize..end].copy_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self, _: Handle) -> Result<(), VfsError> { Ok(()) }
    fn truncate(&mut self, h: Handle, size: u64) -> Result<(), VfsError> {
        self.0.borrow_mut().entry(h).or_default().resize(size as usize, 0);
        Ok(())
    }
}

pub const SCHEMA: &str = r#"{"issues":{"key":{"type":"u64"},"fields":{
  "title":{"type":"text","cardinality":"one"},
  "team":{"type":"keyword","cardinality":"one"},
  "priority":{"type":"i64","cardinality":"one","range":true,"sort":true},
  "tags":{"type":"keyword","cardinality":"many"}},"source":{}}}"#;

pub fn key(k: u64) -> [u8; 8] { k.to_be_bytes() }

pub fn payload(muts: &[Vec<u8>]) -> Vec<u8> {
    let mut w = Writer::new();
    w.u32(muts.len() as u32);
    for m in muts { w.bytes32(m); }
    w.finish()
}
pub fn upsert(k: u64, doc: Value) -> Vec<u8> {
    let mut w = Writer::new();
    w.u8(6).string16("issues").bytes32(&key(k)).bytes32(doc.to_string().as_bytes());
    w.finish()
}
pub fn delete(k: u64) -> Vec<u8> {
    let mut w = Writer::new();
    w.u8(7).string16("issues").bytes32(&key(k));
    w.finish()
}
pub fn clear() -> Vec<u8> {
    let mut w = Writer::new();
    w.u8(5).string16("issues");
    w.finish()
}

#[derive(Debug, Clone, PartialEq)]
pub struct Page { pub keys: Vec<u64>, pub raw_keys: Vec<Vec<u8>>, pub scores: Vec<Option<f64>>, pub docs: Vec<Value>, pub total: u64, pub next: Option<(Vec<Option<String>>, Vec<u8>)>, pub streamed: bool }

/// A database as the worker sees it: the engine, its files by name, the manifest, and the WAL frames since the last
/// publication (what a reopen replays).
pub struct Db {
    pub p: Protocol,
    pub vfs: MemVfs,
    pub dir: BTreeMap<String, Handle>,
    pub wals: BTreeMap<String, (u64, u64)>,
    pub next_handle: Handle,
    pub manifest: Manifest,
    pub catalog: Vec<u8>,
    pub seq: u64,
    pub replay: Vec<(Vec<u8>, u64, u32)>,
}

impl Db {
    pub fn open() -> Db { Db::open_with(SCHEMA) }
    pub fn open_with(schema: &str) -> Db {
        let vfs = MemVfs::default();
        let mut p = Protocol::new();
        p.vfs = Some(Box::new(vfs.clone()));
        p.schema(3, schema.as_bytes()).unwrap();
        let catalog = p.schema(2, b"").unwrap();
        let initial = p.schema(4, b"").unwrap();
        let mut db = Db {
            p, vfs, dir: BTreeMap::new(), wals: BTreeMap::from([("wal-0000000000000001".into(), (1, 7))]), next_handle: 1,
            manifest: Manifest { active_wal_id: 1, active_wal_salt: 7, ..Manifest::default() }, catalog, seq: 0, replay: Vec::new(),
        };
        db.source_op(&[13], |w| { w.u64(1).u64(7); });
        db.write_raw(initial).unwrap();
        db
    }

    pub fn call(&mut self, t: u16, body: &[u8]) -> Result<Vec<u8>, (u16, String)> {
        let mut f = Writer::new();
        f.u32(9).u32(body.len() as u32).u16(t).bytes(body);
        let r = self.p.dispatch(&f.finish());
        assert_eq!(r.request_id, 9);
        if r.status == 0 { Ok(r.bytes) } else { Err((r.status, String::from_utf8_lossy(&r.bytes).into_owned())) }
    }
    pub fn ok(&mut self, t: u16, body: &[u8]) -> Vec<u8> { self.call(t, body).unwrap_or_else(|e| panic!("tag {t}: {e:?}")) }

    /// A live write as the worker makes it: apply, then report it durable in the WAL.
    pub fn write_raw(&mut self, payload: Vec<u8>) -> Result<(), (u16, String)> {
        let r = self.p.prepare_write(&payload, payload.len() as u32 + 52, 0, 0, 0).map_err(|e| (e.status, e.text))?;
        self.seq += 1;
        assert!(self.p.commit_write(self.seq));
        let first = u32::from_le_bytes(r[4..8].try_into().unwrap());
        self.replay.push((payload, self.seq, first));
        Ok(())
    }
    pub fn write(&mut self, muts: &[Vec<u8>]) { self.write_raw(payload(muts)).unwrap() }

    pub fn new_file(&mut self, name: String, bytes: Vec<u8>) -> Handle {
        let h = self.next_handle;
        self.next_handle += 1;
        self.vfs.0.borrow_mut().insert(h, bytes);
        self.dir.insert(name, h);
        h
    }

    pub fn source_op(&mut self, op: &[u8], body: impl FnOnce(&mut Writer)) -> Vec<u8> {
        let mut w = Writer::new();
        w.bytes(op);
        body(&mut w);
        self.ok(tag::SOURCE_STORAGE, &w.finish())
    }

    pub fn plan(&mut self, txn: u32, index: &str, filter: &str, sort: &str, limit: u32, after: Option<&(Vec<Option<String>>, Vec<u8>)>) -> Result<u32, (u16, String)> {
        let mut w = Writer::new();
        w.u32(txn).string16(index).u8(0).u32(limit).u8(1);
        match after {
            Some((values, k)) => {
                w.u8(1).bytes32(k).u16(values.len() as u16);
                for v in values { match v { Some(s) => { w.u8(1).string32(s); } None => { w.u8(0); } } }
            }
            None => { w.u8(0); }
        }
        w.u16(0xFFFF).string32(sort).string32(filter);
        let out = self.call(tag::PLAN_QUERY_EXACT, &w.finish())?;
        Ok(u32::from_le_bytes(out[0..4].try_into().unwrap()))
    }

    pub fn page(&mut self, txn: u32, filter: &str, sort: &str, limit: u32, after: Option<&(Vec<Option<String>>, Vec<u8>)>) -> Page {
        let id = self.plan(txn, "issues", filter, sort, limit, after).unwrap();
        let mut w = Writer::new();
        w.u32(txn).u32(id);
        let req = w.finish();
        let ex = self.ok(tag::EXECUTE_QUERY_VFS, &req);
        let mut c = Cursor::new(&ex);
        assert_eq!(c.u32().unwrap(), id);
        if c.u8().unwrap() == 1 { c.u64().unwrap(); }
        assert_eq!(c.u32().unwrap(), 0);
        let next = (c.u8().unwrap() == 1).then(|| {
            let n = c.u16().unwrap();
            let values = (0..n).map(|_| (c.u8().unwrap() == 1).then(|| c.string32().unwrap().to_string())).collect();
            (values, c.bytes32().unwrap().to_vec())
        });
        let out = self.ok(tag::MATERIALIZE_QUERY_VFS, &req);
        let mut c = Cursor::new(&out);
        assert_eq!(c.u16().unwrap(), 1);
        let place = c.u16().unwrap();
        let body = c.bytes32().unwrap();
        let mut c = Cursor::new(body);
        let token = (place == 1).then(|| c.u32().unwrap());
        let total = if c.u8().unwrap() == 1 { c.u64().unwrap() } else { u64::MAX };
        let n = c.u32().unwrap();
        let (mut keys, mut raw_keys, mut scores) = (Vec::new(), Vec::new(), Vec::new());
        for _ in 0..n {
            let k = c.bytes32().unwrap().to_vec();
            if let Ok(b) = <[u8; 8]>::try_from(k.as_slice()) { keys.push(u64::from_be_bytes(b)); }
            raw_keys.push(k);
            scores.push((c.u8().unwrap() == 1).then(|| c.f64().unwrap()));
        }
        let docs = c.bytes32().unwrap();
        let docs: Vec<Value> = match token {
            None => serde_json::from_slice::<Vec<Value>>(docs).unwrap(),
            Some(t) => self.pull(txn, t, n as usize).iter().map(|b| serde_json::from_slice(b).unwrap()).collect(),
        };
        Page { keys, raw_keys, scores, docs, total, next, streamed: token.is_some() }
    }

    /// Pull every document of a streamed result.
    pub fn pull(&mut self, view: u32, token: u32, n: usize) -> Vec<Vec<u8>> {
        let mut docs = vec![Vec::new(); n];
        loop {
            let out = self.source_op(&[30], |w| { w.u32(view).u32(token); });
            let doc = u32::from_le_bytes(out[2..6].try_into().unwrap()) as usize;
            if doc < n { docs[doc].extend_from_slice(&out[6..]); }
            if out[0] == 1 { return docs; }
        }
    }

    pub fn keys(&mut self, filter: &str, sort: &str) -> Vec<u64> { self.page(0, filter, sort, 1000, None).keys }

    pub fn count(&mut self, filter: &str) -> u64 {
        let mut w = Writer::new();
        w.u32(0).string16("issues").u8(1).string32(filter);
        let id = u32::from_le_bytes(self.ok(tag::PLAN_QUERY_EXACT, &w.finish())[0..4].try_into().unwrap());
        let mut w = Writer::new();
        w.u32(0).u32(id);
        let req = w.finish();
        self.ok(tag::EXECUTE_QUERY_VFS, &req);
        let out = self.ok(tag::MATERIALIZE_QUERY_VFS, &req);
        assert_eq!(&out[0..2], &[3, 0]);
        u64::from_le_bytes(out[8..16].try_into().unwrap())
    }

    /// Groups by team: (team, count, sum of priority), most issues first.
    pub fn by_team(&mut self) -> Vec<(String, f64, f64)> {
        let mut w = Writer::new();
        w.u32(0).string16("issues").u8(2).string32("");
        w.u16(1).string16("team").u8(0).string16("team");
        w.u16(2).string16("n").u8(0).string16("").u8(0).string16("sum").u8(2).string16("priority").u8(0);
        w.u8(0).u16(1).string16("n").u8(1).u32(100);
        let id = u32::from_le_bytes(self.ok(tag::PLAN_QUERY_EXACT, &w.finish())[0..4].try_into().unwrap());
        let mut w = Writer::new();
        w.u32(0).u32(id);
        let req = w.finish();
        self.ok(tag::EXECUTE_QUERY_VFS, &req);
        let out = self.ok(tag::MATERIALIZE_QUERY_VFS, &req);
        let mut c = Cursor::new(&out);
        assert_eq!(c.u16().unwrap(), 4);
        c.u16().unwrap();
        let mut c = Cursor::new(c.bytes32().unwrap());
        c.u64().unwrap();
        let cols: Vec<String> = (0..c.u16().unwrap()).map(|_| c.string16().unwrap().to_string()).collect();
        assert_eq!(cols, ["team", "n", "sum"]);
        let mut rows = Vec::new();
        for _ in 0..c.u32().unwrap() {
            assert_eq!(c.u8().unwrap(), 5);
            let team = c.string32().unwrap().to_string();
            assert_eq!(c.u8().unwrap(), 4);
            let n = c.f64().unwrap();
            assert_eq!(c.u8().unwrap(), 4);
            rows.push((team, n, c.f64().unwrap()));
        }
        rows
    }

    /// Everything a test compares before and after a reopen or a compaction.
    pub fn answers(&mut self) -> (Vec<u64>, Vec<u64>, Vec<u64>, u64, Vec<(String, f64, f64)>, Vec<Value>) {
        let all = self.page(0, "", "", 1000, None);
        (
            all.keys,
            self.keys(r#"{"type":"eq","field":"team","value":"core"}"#, r#"[{"field":"priority","direction":"desc"}]"#),
            self.keys(r#"{"type":"text","field":"title","query":"crash"}"#, ""),
            self.count(r#"{"type":"range","field":"priority","gte":2}"#),
            self.by_team(),
            all.docs,
        )
    }

    /// freeze → seal → install → publish → commit, as the worker does it. False when there was nothing to freeze.
    pub fn publish(&mut self) -> bool {
        let mut req = Writer::new();
        self.manifest.encode(&mut req);
        req.u64(self.seq);
        let head = self.ok(tag::FREEZE_HOT, &req.finish());
        if head.is_empty() { return false; }
        let mut c = Cursor::new(&head);
        let (id, min, max, len) = (c.u64().unwrap(), c.u64().unwrap(), c.u64().unwrap(), c.u64().unwrap());
        assert_eq!(c.u32().unwrap(), 0);
        let mut bytes = Vec::new();
        while (bytes.len() as u64) < len { bytes.extend(self.ok(tag::SEAL_SEGMENT_NEXT, &[])); }
        let h = self.new_file(format!("segment-{id:016}.seg"), bytes);
        let mut w = Writer::new();
        w.u64(id).u64(len).u32(h).u32(0);
        self.ok(tag::INSTALL_VFS_SEGMENT, &w.finish());
        let mut w = Writer::new();
        self.manifest.encode(&mut w);
        SegmentDescriptor { id, bytes: len, min_commit_seq: min, max_commit_seq: max }.encode(&mut w);
        w.u32(0).u64(self.manifest.active_wal_salt + 1);
        let out = self.ok(tag::PLAN_SEGMENT_PUBLICATION, &w.finish());
        self.install_manifest(&out);
        let out = self.ok(tag::COMMIT_PREPARED_SEGMENT, &id.to_le_bytes());
        assert_eq!(u64::from_le_bytes(out[0..8].try_into().unwrap()), id);
        self.replay.clear();
        true
    }

    /// Write a planned manifest's file, switch WALs, drop the old manifest (as the worker does after a publication).
    pub fn install_manifest(&mut self, publication: &[u8]) {
        let mut c = Cursor::new(publication);
        let next = Manifest::decode(&mut c).unwrap();
        let json = c.bytes32().unwrap().to_vec();
        assert_eq!(c.u32().unwrap(), 0, "no mask files");
        c.finish().unwrap();
        self.dir.remove(&format!("manifest-{:016}.json", self.manifest.id));
        self.new_file(format!("manifest-{:016}.json", next.id), json);
        if next.active_wal_id != self.manifest.active_wal_id {
            self.wals.clear();
            self.wals.insert(format!("wal-{:016}", next.active_wal_id), (next.active_wal_id, next.active_wal_salt));
        }
        let live: Vec<String> = next.segments.iter().map(|s| format!("segment-{:016}.seg", s.id)).collect();
        self.dir.retain(|n, _| !n.starts_with("segment-") || live.contains(n));
        self.manifest = next;
    }

    /// A new engine over the same files: plan recovery, recover, replay the WAL since the last publication.
    pub fn reopen(&self) -> Db {
        let mut db = Db {
            p: Protocol::new(), vfs: self.vfs.clone(), dir: self.dir.clone(), wals: self.wals.clone(), next_handle: self.next_handle,
            manifest: Manifest::default(), catalog: self.catalog.clone(), seq: self.seq, replay: Vec::new(),
        };
        db.p.vfs = Some(Box::new(db.vfs.clone()));
        db.p.schema(0, &db.catalog).unwrap();
        let names: Vec<String> = db.dir.keys().chain(db.wals.keys()).cloned().collect();
        let mut w = Writer::new();
        w.u32(names.len() as u32);
        for n in &names { w.string16(n); }
        let plan = db.ok(tag::PLAN_RECOVERY, &w.finish());
        let mut c = Cursor::new(&plan);
        assert_eq!(c.u8().unwrap(), 0, "a published database is not implicit");
        let kinds: Vec<(u8, String)> = (0..c.u32().unwrap()).map(|_| (c.u8().unwrap(), c.string16().unwrap().to_string())).collect();
        let mut w = Writer::new();
        w.u32(kinds.len() as u32);
        for (k, name) in &kinds {
            w.u8(*k).string16(name).u8(1);
            match k {
                1 | 7 => { let h = db.dir[name]; w.bytes32(&db.vfs.0.borrow()[&h]); }
                2 => { let (id, salt) = db.wals[name]; w.u8(1).u64(id).u64(salt).u64(0); }
                3 | 5 => { w.u32(db.dir[name]); }
                _ => {}
            }
        }
        let out = db.ok(tag::RECOVER_DURABLE_STATE, &w.finish());
        let mut c = Cursor::new(&out);
        db.manifest = Manifest::decode(&mut c).unwrap();
        assert_eq!(db.manifest, self.manifest);
        let orphans: Vec<String> = (0..c.u32().unwrap()).map(|_| c.string16().unwrap().to_string()).collect();
        assert!(orphans.is_empty(), "{orphans:?}");
        assert_eq!((c.u64().unwrap(), c.u64().unwrap(), c.u64().unwrap()), (self.manifest.active_wal_id, self.manifest.active_wal_salt, self.manifest.last_commit_seq + 1));
        for (payload, seq, first) in &self.replay {
            db.p.prepare_write(payload, payload.len() as u32 + 52, *seq, *first, 0).unwrap();
        }
        db.replay = self.replay.clone();
        db
    }
}

/// One compaction round as the worker runs it: select, build in the segment role, install, publish, commit.
pub fn compact(db: &mut Db) -> bool {
    let mut w = Writer::new();
    w.u32(db.manifest.segments.len() as u32);
    for s in &db.manifest.segments { s.encode(&mut w); }
    let sel = db.ok(tag::SELECT_COMPACTION, &w.finish());
    let mut c = Cursor::new(&sel);
    if c.u8().unwrap() == 0 { return false; }
    c.u8().unwrap();
    let (start, count) = (c.u32().unwrap() as usize, c.u32().unwrap() as usize);
    let (input, _est, out_id, min, max) = (c.u64().unwrap(), c.u64().unwrap(), c.u64().unwrap(), c.u64().unwrap(), c.u64().unwrap());
    let masks = c.bytes32().unwrap().to_vec();
    c.finish().unwrap();
    let inputs: Vec<SegmentDescriptor> = db.manifest.segments[start..start + count].to_vec();
    assert!(count >= 2);
    assert!(inputs.windows(2).all(|p| p[1].min_commit_seq == p[0].max_commit_seq + 1));
    assert_eq!(input, inputs.iter().map(|s| s.bytes).sum::<u64>());
    assert_eq!((min, max), (inputs[0].min_commit_seq, inputs[count - 1].max_commit_seq));

    // The segment role merges the files.
    let mut builder = Protocol::new();
    builder.vfs = Some(Box::new(db.vfs.clone()));
    let out_h = db.new_file(format!("segment-{out_id:016}.seg"), Vec::new());
    let mut w = Writer::new();
    w.u32(out_h).u32(0).u64(out_id).u64(0).u64(0).bytes32(&masks).u32(count as u32);
    for s in &inputs { w.u32(db.dir[&format!("segment-{:016}.seg", s.id)]); s.encode(&mut w); }
    let mut frame = Writer::new();
    let body = w.finish();
    frame.u32(1).u32(body.len() as u32).u16(tag::START_COMPACTION).bytes(&body);
    assert_eq!(builder.dispatch(&frame.finish()).status, 0);
    for (t, body) in [(tag::STEP_COMPACTION, vec![0; 4]), (tag::FINISH_COMPACTION, vec![])] {
        let mut f = Writer::new();
        f.u32(1).u32(body.len() as u32).u16(t).bytes(&body);
        assert_eq!(builder.dispatch(&f.finish()).status, 0);
    }
    let out_bytes = db.vfs.0.borrow()[&out_h].len() as u64;

    // The engine installs, publishes and commits the output.
    let mut w = Writer::new();
    w.u32(count as u32);
    for s in &inputs { w.u64(s.id); }
    w.u64(out_id).u64(out_bytes).u32(out_h);
    db.ok(tag::INSTALL_COMPACTED_VFS_SEGMENT, &w.finish());
    let mut w = Writer::new();
    db.manifest.encode(&mut w);
    w.u32(count as u32);
    for s in &inputs { w.u64(s.id); }
    SegmentDescriptor { id: out_id, bytes: out_bytes, min_commit_seq: min, max_commit_seq: max }.encode(&mut w);
    let publication = db.ok(tag::PLAN_COMPACTION_PUBLICATION, &w.finish());
    let before = db.manifest.segments.len();
    db.install_manifest(&publication);
    db.ok(tag::COMMIT_COMPACTION, &[]);
    assert_eq!(db.manifest.segments.len(), before - count + 1);
    true
}
