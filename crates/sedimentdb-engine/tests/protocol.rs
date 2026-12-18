//! End to end through `Protocol`, the way the worker drives it: framed requests, direct write calls, files in an
//! in-memory VFS. Assertions are on answers (documents, order, counts, statuses), not on engine internals.


mod common;
use common::*;
use sedimentdb_core::wire::Writer;
use sedimentdb_engine::protocol::tag;
use serde_json::{json, Value};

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

#[test]
fn a_damaged_segment_falls_back_to_the_previous_manifest() {
    use sedimentdb_core::wire::Cursor;
    use sedimentdb_engine::manifest::Manifest;
    let mut db = Db::open();
    seed(&mut db);
    assert!(db.publish());
    let (old, old_files, old_wals, want) = (db.manifest.clone(), db.dir.clone(), db.wals.clone(), db.answers());
    db.write(&[delete(2), upsert(7, issue("Newer", "core", 1, &[]))]);
    assert!(db.publish());
    // The newest manifest's own segment is damaged; the previous manifest, its WAL and segment are all still there.
    let newest = format!("segment-{:016}.seg", db.manifest.segments.last().unwrap().id);
    db.vfs.0.borrow_mut().get_mut(&db.dir[&newest]).unwrap()[60] ^= 0xFF;

    let mut files = old_files.clone();
    files.extend(db.dir.clone());
    let mut wals = old_wals.clone();
    wals.extend(db.wals.clone());
    let mut again = Db { p: sedimentdb_engine::Protocol::new(), vfs: db.vfs.clone(), dir: files.clone(), wals: wals.clone(), next_handle: db.next_handle,
        manifest: Manifest::default(), catalog: db.catalog.clone(), seq: db.seq, replay: Vec::new() };
    again.p.vfs = Some(Box::new(again.vfs.clone()));
    again.p.schema(0, &again.catalog).unwrap();
    let mut w = Writer::new();
    w.u32((files.len() + wals.len()) as u32);
    for (name, h) in &files {
        if name.starts_with("manifest-") { w.u8(1).string16(name).u8(1).bytes32(&again.vfs.0.borrow()[h]); } else { w.u8(3).string16(name).u8(1).u32(*h); }
    }
    for (name, (id, salt)) in &wals { w.u8(2).string16(name).u8(1).u8(1).u64(*id).u64(*salt).u64(0); }
    let out = again.ok(tag::RECOVER_DURABLE_STATE, &w.finish());
    let mut c = Cursor::new(&out);
    assert_eq!(Manifest::decode(&mut c).unwrap(), old);
    let orphans: Vec<String> = (0..c.u32().unwrap()).map(|_| c.string16().unwrap().to_string()).collect();
    assert!(orphans.contains(&newest) && orphans.iter().any(|o| o.starts_with("manifest-")), "{orphans:?}");
    again.manifest = old;
    assert_eq!(again.answers(), want, "the previous manifest's state, nothing of the damaged one");
}

#[test]
fn schema_changes_published_in_a_segment_survive_reopen() {
    let catalog = |db: &mut Db| -> Value { serde_json::from_slice(&db.p.schema(2, b"").unwrap()).unwrap() };
    let change = |db: &mut Db, c: &str| { let rec = db.p.schema(1, c.as_bytes()).unwrap(); db.write_raw(rec).unwrap(); };
    let mut db = Db::open();
    seed(&mut db);
    assert!(db.publish());
    change(&mut db, r#"{"type":"create","name":"tags","schema":{"key":{"type":"u64"},"fields":{"name":{"type":"keyword","cardinality":"one"}},"source":{}}}"#);
    assert!(db.publish(), "the create is the segment's only content");
    for k in 20..23 { db.write(&[upsert(k, issue("More", "core", 1, &[]))]); assert!(db.publish()); }
    let before = db.manifest.segments.len();
    let mut merged = false;
    while compact(&mut db) { merged = true; }
    assert!(merged && db.manifest.segments.len() < before, "segments merged: the create must survive compaction too");
    let want = catalog(&mut db);
    let mut again = db.reopen();
    assert_eq!(catalog(&mut again), want);
    assert_eq!(again.answers(), db.answers());
    // The recovered catalog version lines up with the next change, which a later reopen replays from the WAL.
    change(&mut again, r#"{"type":"delete","name":"tags"}"#);
    assert!(again.publish());
    let want = catalog(&mut again);
    assert_eq!(want["indexes"].as_array().unwrap().len(), 1);
    let mut third = again.reopen();
    assert_eq!(catalog(&mut third), want);
    // Delete and re-create one name inside one segment, then a change only the WAL holds.
    let tags = r#"{"type":"create","name":"tags","schema":{"key":{"type":"u64"},"fields":{"name":{"type":"keyword","cardinality":"one"}},"source":{}}}"#;
    change(&mut third, tags);
    change(&mut third, r#"{"type":"delete","name":"tags"}"#);
    change(&mut third, tags);
    assert!(third.publish());
    change(&mut third, r#"{"type":"create","name":"labels","schema":{"key":{"type":"u64"},"fields":{"name":{"type":"keyword","cardinality":"one"}},"source":{}}}"#);
    let want = catalog(&mut third);
    assert_eq!(want["indexes"].as_array().unwrap().iter().map(|i| i["name"].as_str().unwrap()).collect::<Vec<_>>(), ["issues", "tags", "labels"]);
    let mut fourth = third.reopen();
    assert_eq!(catalog(&mut fourth), want);
    assert_eq!(fourth.answers(), third.answers());
}

#[test]
fn a_segment_that_passes_its_checksum_but_does_not_parse_stops_recovery() {
    // Damage the checksum cannot see is a writer bug, not lost storage: recovery reports it instead of quietly opening an
    // older manifest's state.
    let mut db = Db::open();
    seed(&mut db);
    assert!(db.publish());
    let name = format!("segment-{:016}.seg", db.manifest.segments[0].id);
    {
        let mut files = db.vfs.0.borrow_mut();
        let f = files.get_mut(&db.dir[&name]).unwrap();
        f[44] = 0xEE; // the first record's kind
        let n = f.len() - 8;
        let crc = sedimentdb_core::segment::crc32c(&f[..n]);
        f[n..n + 4].copy_from_slice(&crc.to_le_bytes());
    }
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| db.reopen()));
    let err = result.err().and_then(|e| e.downcast_ref::<String>().cloned()).unwrap_or_default();
    assert!(err.contains("unknown record kind"), "{err}");
}
