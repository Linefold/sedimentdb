//! End to end through `Protocol`, the way the worker drives it: framed requests, direct write calls, files in an
//! in-memory VFS. Assertions are on answers (documents, order, counts, statuses), not on engine internals.

use sedimentdb_core::vfs::{Handle, Vfs, VfsError};
use sedimentdb_core::wire::{Cursor, Writer};
use sedimentdb_engine::manifest::{Manifest, SegmentDescriptor};
use sedimentdb_engine::protocol::tag;
use sedimentdb_engine::Protocol;
use serde_json::{json, Value};
use std::cell::RefCell;
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;

#[derive(Clone, Default)]
struct MemVfs(Rc<RefCell<HashMap<Handle, Vec<u8>>>>);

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

const SCHEMA: &str = r#"{"issues":{"key":{"type":"u64"},"fields":{
  "title":{"type":"text","cardinality":"one"},
  "team":{"type":"keyword","cardinality":"one"},
  "priority":{"type":"i64","cardinality":"one","range":true,"sort":true},
  "tags":{"type":"keyword","cardinality":"many"}},"source":{}}}"#;

fn key(k: u64) -> [u8; 8] { k.to_be_bytes() }

fn payload(muts: &[Vec<u8>]) -> Vec<u8> {
    let mut w = Writer::new();
    w.u32(muts.len() as u32);
    for m in muts { w.bytes32(m); }
    w.finish()
}
fn upsert(k: u64, doc: Value) -> Vec<u8> {
    let mut w = Writer::new();
    w.u8(6).string16("issues").bytes32(&key(k)).bytes32(doc.to_string().as_bytes());
    w.finish()
}
fn delete(k: u64) -> Vec<u8> {
    let mut w = Writer::new();
    w.u8(7).string16("issues").bytes32(&key(k));
    w.finish()
}
fn clear() -> Vec<u8> {
    let mut w = Writer::new();
    w.u8(5).string16("issues");
    w.finish()
}

#[derive(Debug, Clone, PartialEq)]
struct Page { keys: Vec<u64>, scores: Vec<Option<f64>>, docs: Vec<Value>, total: u64, next: Option<(Vec<Option<String>>, Vec<u8>)>, streamed: bool }

/// A database as the worker sees it: the engine, its files by name, the manifest, and the WAL frames since the last
/// publication (what a reopen replays).
struct Db {
    p: Protocol,
    vfs: MemVfs,
    dir: BTreeMap<String, Handle>,
    wals: BTreeMap<String, (u64, u64)>,
    next_handle: Handle,
    manifest: Manifest,
    catalog: Vec<u8>,
    seq: u64,
    replay: Vec<(Vec<u8>, u64, u32)>,
}

impl Db {
    fn open() -> Db {
        let vfs = MemVfs::default();
        let mut p = Protocol::new();
        p.vfs = Some(Box::new(vfs.clone()));
        p.schema(3, SCHEMA.as_bytes()).unwrap();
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

    fn call(&mut self, t: u16, body: &[u8]) -> Result<Vec<u8>, (u16, String)> {
        let mut f = Writer::new();
        f.u32(9).u32(body.len() as u32).u16(t).bytes(body);
        let r = self.p.dispatch(&f.finish());
        assert_eq!(r.request_id, 9);
        if r.status == 0 { Ok(r.bytes) } else { Err((r.status, String::from_utf8_lossy(&r.bytes).into_owned())) }
    }
    fn ok(&mut self, t: u16, body: &[u8]) -> Vec<u8> { self.call(t, body).unwrap_or_else(|e| panic!("tag {t}: {e:?}")) }

    /// A live write as the worker makes it: apply, then report it durable in the WAL.
    fn write_raw(&mut self, payload: Vec<u8>) -> Result<(), (u16, String)> {
        let r = self.p.prepare_write(&payload, payload.len() as u32 + 52, 0, 0, 0).map_err(|e| (e.status, e.text))?;
        self.seq += 1;
        assert!(self.p.commit_write(self.seq));
        let first = u32::from_le_bytes(r[4..8].try_into().unwrap());
        self.replay.push((payload, self.seq, first));
        Ok(())
    }
    fn write(&mut self, muts: &[Vec<u8>]) { self.write_raw(payload(muts)).unwrap() }

    fn new_file(&mut self, name: String, bytes: Vec<u8>) -> Handle {
        let h = self.next_handle;
        self.next_handle += 1;
        self.vfs.0.borrow_mut().insert(h, bytes);
        self.dir.insert(name, h);
        h
    }

    fn source_op(&mut self, op: &[u8], body: impl FnOnce(&mut Writer)) -> Vec<u8> {
        let mut w = Writer::new();
        w.bytes(op);
        body(&mut w);
        self.ok(tag::SOURCE_STORAGE, &w.finish())
    }

    fn plan(&mut self, txn: u32, index: &str, filter: &str, sort: &str, limit: u32, after: Option<&(Vec<Option<String>>, Vec<u8>)>) -> Result<u32, (u16, String)> {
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

    fn page(&mut self, txn: u32, filter: &str, sort: &str, limit: u32, after: Option<&(Vec<Option<String>>, Vec<u8>)>) -> Page {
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
        let (mut keys, mut scores) = (Vec::new(), Vec::new());
        for _ in 0..n {
            keys.push(u64::from_be_bytes(c.bytes32().unwrap().try_into().unwrap()));
            scores.push((c.u8().unwrap() == 1).then(|| c.f64().unwrap()));
        }
        let docs = c.bytes32().unwrap();
        let docs: Vec<Value> = match token {
            None => serde_json::from_slice::<Vec<Value>>(docs).unwrap(),
            Some(t) => self.pull(txn, t, n as usize).iter().map(|b| serde_json::from_slice(b).unwrap()).collect(),
        };
        Page { keys, scores, docs, total, next, streamed: token.is_some() }
    }

    /// Pull every document of a streamed result.
    fn pull(&mut self, view: u32, token: u32, n: usize) -> Vec<Vec<u8>> {
        let mut docs = vec![Vec::new(); n];
        loop {
            let out = self.source_op(&[30], |w| { w.u32(view).u32(token); });
            let doc = u32::from_le_bytes(out[2..6].try_into().unwrap()) as usize;
            if doc < n { docs[doc].extend_from_slice(&out[6..]); }
            if out[0] == 1 { return docs; }
        }
    }

    fn keys(&mut self, filter: &str, sort: &str) -> Vec<u64> { self.page(0, filter, sort, 1000, None).keys }

    fn count(&mut self, filter: &str) -> u64 {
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
    fn by_team(&mut self) -> Vec<(String, f64, f64)> {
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
    fn answers(&mut self) -> (Vec<u64>, Vec<u64>, Vec<u64>, u64, Vec<(String, f64, f64)>, Vec<Value>) {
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
    fn publish(&mut self) -> bool {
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
    fn install_manifest(&mut self, publication: &[u8]) {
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
    fn reopen(&self) -> Db {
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

fn issue(title: &str, team: &str, priority: i64, tags: &[&str]) -> Value { json!({"title": title, "team": team, "priority": priority, "tags": tags}) }

fn seed(db: &mut Db) {
    db.write(&[
        upsert(1, issue("Crash on login", "core", 3, &["bug"])),
        upsert(2, issue("Dark mode", "design", 1, &["feature"])),
        upsert(3, issue("Crash crash when saving", "core", 2, &["bug", "p0"])),
        upsert(4, issue("Sync is slow", "core", 4, &[])),
    ]);
    db.write(&[upsert(5, issue("Onboarding copy", "design", 2, &["copy"])), upsert(6, issue("Search crash on empty query", "infra", 1, &["bug"]))]);
}

#[test]
fn filters_sort_cursors_bm25_and_groups() {
    let mut db = Db::open();
    seed(&mut db);
    assert_eq!(db.keys("", ""), [1, 2, 3, 4, 5, 6]);
    let core = r#"{"type":"eq","field":"team","value":"core"}"#;
    assert_eq!(db.keys(core, r#"[{"field":"priority","direction":"desc"}]"#), [4, 1, 3]);
    assert_eq!(db.keys(r#"{"type":"and","clauses":[{"type":"in","field":"tags","values":["bug"]},{"type":"not","clause":{"type":"eq","field":"team","value":"infra"}}]}"#, ""), [1, 3]);
    assert_eq!(db.keys(r#"{"type":"range","field":"priority","gt":1,"lte":3}"#, r#"[{"field":"priority","direction":"asc"}]"#), [3, 5, 1]);
    assert_eq!(db.keys(r#"{"type":"eq","field":"_key","value":5}"#, ""), [5]);
    assert_eq!(db.count(r#"{"type":"exists","field":"tags"}"#), 5);

    // Paging with cursors visits every hit once, in order.
    let sort = r#"[{"field":"priority","direction":"desc"}]"#;
    let full = db.keys("", sort);
    assert_eq!(full, [4, 1, 3, 5, 2, 6]);
    let (mut seen, mut after) = (Vec::new(), None);
    loop {
        let p = db.page(0, "", sort, 2, after.as_ref());
        assert_eq!(p.total, 6);
        seen.extend(p.keys);
        match p.next { Some(n) => after = Some(n), None => break }
    }
    assert_eq!(seen, full);

    // BM25: the title saying "crash" twice in few words ranks first; scores fall.
    let p = db.page(0, r#"{"type":"text","field":"title","query":"crash"}"#, "", 10, None);
    assert_eq!(p.keys, [3, 1, 6]);
    let s: Vec<f64> = p.scores.iter().map(|s| s.unwrap()).collect();
    assert!(s[0] > s[1] && s[1] > s[2] && s[2] > 0.0, "{s:?}");
    assert_eq!(p.docs[0]["title"], "Crash crash when saving");

    assert_eq!(db.by_team(), [("core".to_string(), 3.0, 9.0), ("design".into(), 2.0, 3.0), ("infra".into(), 1.0, 1.0)]);

    // Bad requests answer with their status.
    assert_eq!(db.plan(0, "missing", "", "", 10, None).unwrap_err().0, 13);
    assert_eq!(db.plan(0, "issues", r#"{"type":"range","field":"team","gt":"a"}"#, "", 10, None).unwrap_err().0, 1);
    assert_eq!(db.plan(0, "issues", "", r#"[{"field":"title","direction":"asc"}]"#, 10, None).unwrap_err().0, 1);
}

#[test]
fn writes_validate_and_report_statuses() {
    let mut db = Db::open();
    let mut w = Writer::new();
    w.u8(6).string16("nope").bytes32(&key(1)).bytes32(b"{}");
    assert_eq!(db.write_raw(payload(&[w.finish()])).unwrap_err().0, 13);
    assert_eq!(db.write_raw(payload(&[upsert(1, json!({"priority": "high"}))])).unwrap_err().0, 1);
    assert_eq!(db.write_raw(payload(&[upsert(1 << 60, json!({}))])).unwrap_err().0, 2);
    // A failed write leaves nothing behind, even its valid mutations.
    assert_eq!(db.write_raw(payload(&[upsert(1, json!({})), upsert(2, json!({"team": 5}))])).unwrap_err().0, 1);
    assert_eq!(db.keys("", ""), Vec::<u64>::new());
    for t in 75..=80 { assert_eq!(db.call(t, &[]).unwrap_err().0, 2, "tag {t}"); }
    // Schema changes: deleting an unknown index is INDEX_NOT_FOUND.
    assert_eq!(db.p.schema(1, br#"{"type":"delete","name":"nope"}"#).unwrap_err().status, 13);
}

#[test]
fn transactions_snapshot_commit_and_conflict() {
    let mut db = Db::open();
    seed(&mut db);
    let begin = |db: &mut Db, mode: u8| u32::from_le_bytes(db.ok(tag::BEGIN_TRANSACTION, &[mode])[0..4].try_into().unwrap());

    // A read-only transaction keeps seeing the database as it was at BEGIN.
    let ro = begin(&mut db, 0);
    db.write(&[delete(1), upsert(7, issue("New", "core", 1, &[]))]);
    assert_eq!(db.page(ro, "", "", 100, None).keys, [1, 2, 3, 4, 5, 6]);
    assert_eq!(db.keys("", ""), [2, 3, 4, 5, 6, 7]);
    db.ok(tag::ABORT_TRANSACTION, &ro.to_le_bytes());

    // A read-write transaction commits through WAL frames the worker takes and applies.
    let rw = begin(&mut db, 1);
    let staged = payload(&[upsert(8, issue("Staged", "infra", 5, &[])), delete(2)]);
    db.p.prepare_write(&staged, 0, 0, 0, rw).unwrap();
    assert_eq!(db.page(rw, "", "", 100, None).keys, [3, 4, 5, 6, 7, 8]);
    assert_eq!(db.keys("", ""), [2, 3, 4, 5, 6, 7], "staged writes stay private");
    let out = db.ok(tag::COMMIT_TRANSACTION, &rw.to_le_bytes());
    let frames = u32::from_le_bytes(out[8..12].try_into().unwrap());
    assert_eq!(frames, 1);
    let frame = db.p.take_commit_frame().unwrap();
    assert_eq!(&frame[0..4], b"SDWL");
    db.seq += 1;
    db.p.apply_commit(db.seq).unwrap();
    assert_eq!(db.keys("", ""), [3, 4, 5, 6, 7, 8]);

    // Conflict: the transaction read the index, someone else changed it, its commit fails and ends it.
    let rw = begin(&mut db, 1);
    assert_eq!(db.page(rw, core_filter(), "", 100, None).keys, [3, 4, 7]);
    db.p.prepare_write(&payload(&[upsert(3, issue("Fixed", "core", 0, &[]))]), 0, 0, 0, rw).unwrap();
    db.write(&[upsert(4, issue("Sync is fast", "core", 4, &[]))]);
    let (status, _) = db.call(tag::COMMIT_TRANSACTION, &rw.to_le_bytes()).unwrap_err();
    assert_eq!(status, 0x8000 | 7);
    assert_eq!(db.call(tag::ABORT_TRANSACTION, &rw.to_le_bytes()).unwrap_err().0, 0x8000 | 9, "the transaction is gone");
    assert_eq!(db.page(0, r#"{"type":"eq","field":"_key","value":3}"#, "", 1, None).docs[0]["title"], "Crash crash when saving");
}

fn core_filter() -> &'static str { r#"{"type":"eq","field":"team","value":"core"}"# }

#[test]
fn published_segments_recover_to_the_same_answers() {
    let mut db = Db::open();
    seed(&mut db);
    assert!(db.publish());
    db.write(&[delete(2), upsert(3, issue("Crash fixed", "core", 1, &["bug"]))]);
    assert!(db.publish());
    assert!(!db.publish(), "nothing new to freeze");
    db.write(&[upsert(9, issue("Crash in WAL only", "infra", 2, &[]))]);
    let want = db.answers();
    assert_eq!(want.0, [1, 3, 4, 5, 6, 9]);
    assert_eq!(db.manifest.segments.len(), 2);

    let mut again = db.reopen();
    assert_eq!(again.answers(), want);
    // The reopened engine keeps working: write, publish, reopen once more.
    again.write(&[upsert(10, issue("After reopen", "design", 3, &[]))]);
    assert!(again.publish());
    let want = again.answers();
    assert_eq!(again.reopen().answers(), want);
}

#[test]
fn compaction_merges_across_deletes_and_clears() {
    let mut db = Db::open();
    seed(&mut db);
    assert!(db.publish());
    db.write(&[delete(2), upsert(7, issue("Crash seven", "core", 2, &[]))]);
    assert!(db.publish());
    db.write(&[clear()]);
    db.write(&[upsert(8, issue("After the clear", "infra", 1, &[])), upsert(9, issue("Crash nine", "core", 3, &["bug"]))]);
    assert!(db.publish());
    db.write(&[upsert(1, issue("Back again", "design", 5, &[])), delete(8)]);
    assert!(db.publish());
    db.write(&[upsert(10, issue("Hot only", "core", 1, &[]))]);
    let want = db.answers();
    assert_eq!(want.0, [1, 9, 10]);
    let input_total: u64 = db.manifest.segments.iter().map(|s| s.bytes).sum();

    // Merge whatever the policy selects until it selects nothing; every step keeps the answers.
    let mut rounds = 0;
    while compact(&mut db) {
        rounds += 1;
        assert_eq!(db.answers(), want, "after round {rounds}");
        assert_eq!(db.reopen().answers(), want, "reopened after round {rounds}");
    }
    assert!(rounds >= 1);
    assert!(db.manifest.segments.len() < 4, "{:?}", db.manifest.segments);
    assert!(db.manifest.segments.iter().map(|s| s.bytes).sum::<u64>() < input_total, "dead versions were dropped");
}

/// One compaction round as the worker runs it: select, build in the segment role, install, publish, commit.
fn compact(db: &mut Db) -> bool {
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

#[test]
fn large_documents_stream_and_survive_reopen() {
    let mut db = Db::open();
    seed(&mut db);
    let big = json!({"title": "Crash dump attached", "team": "infra", "priority": 9, "tags": ["dump"], "dump": "x".repeat(300_000)});
    let json_bytes = big.to_string().into_bytes();

    // Upload: reserve a file, give it a handle, stream the document in pieces, seal, get the rewritten write.
    let file = u64::from_le_bytes(db.source_op(&[1], |w| { w.u64(77).u32(0); }).try_into().unwrap());
    let h = db.new_file(format!("source-{file:016}.src"), Vec::new());
    db.source_op(&[2], |w| { w.u64(77).u32(h); });
    db.source_op(&[3], |w| { w.u64(77).u32(0).string16("issues").bytes32(&key(42)); });
    for piece in json_bytes.chunks(100_000) { db.source_op(&[4], |w| { w.u64(77).bytes32(piece); }); }
    db.source_op(&[5], |w| { w.u64(77); });
    db.source_op(&[6], |w| { w.u64(77); });
    assert_eq!(&db.vfs.0.borrow()[&h][0..4], b"SDSR");
    let mut m = Writer::new();
    m.u8(9).string16("issues").bytes32(&key(42)).u32(0);
    let client = payload(&[m.finish()]);
    let rewritten = db.source_op(&[14], |w| { w.u64(77).bytes32(&client); });
    assert!(rewritten.len() < 100, "the WAL frame carries a reference, not the document");
    db.write_raw(rewritten).unwrap();

    let read_big = |db: &mut Db| {
        let p = db.page(0, r#"{"type":"eq","field":"_key","value":42}"#, "", 10, None);
        assert_eq!(p.keys, [42]);
        assert!(p.streamed, "a large document is read back by streaming");
        p.docs[0].clone()
    };
    assert_eq!(read_big(&mut db), big);
    assert_eq!(db.keys(r#"{"type":"text","field":"title","query":"crash"}"#, ""), [3, 1, 42, 6]);

    // While the WAL still needs it, cleanup keeps the source file.
    let cleanup = |db: &mut Db| { let out = db.source_op(&[10], |_| {}); out[4..].chunks(8).map(|b| u64::from_le_bytes(b.try_into().unwrap())).collect::<Vec<_>>() };
    assert_eq!(cleanup(&mut db), Vec::<u64>::new());
    assert!(db.publish());
    let mut again = db.reopen();
    assert_eq!(read_big(&mut again), big);
    // The segment holds the document now, so after a reopen the source file is no longer needed.
    assert_eq!(cleanup(&mut again), [file]);
    assert_eq!(again.answers(), db.answers());
}
