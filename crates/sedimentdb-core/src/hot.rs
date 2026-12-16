//! The live index: every document of an index, and the postings queries read instead of scanning.
//!
//! - Documents live in rows (dense `u32` ids, in write order; an overwrite keeps its row, a delete leaves a hole until
//!   holes outnumber documents and the rows are renumbered). `docs` maps keys to rows.
//! - Per non-text field: canonical value → the rows holding it, ascending (equality, `in`, ranges over the ordered map,
//!   DUMP's term counts).
//! - Per text field: word → term id, per term id the rows holding it with their term frequency, and the BM25 corpus
//!   statistics (documents with the field present, total length). A stored document keeps its words as term ids.
//! - Everything sits behind one `Arc`: cloning a store (a transaction's read view) is O(1), and the first write to a
//!   shared store copies it (`Arc::make_mut`), which is what a reader that began earlier needs.
//!
//! Segments are the durable copy; this is what queries read.
//! ponytail: every document in memory; a lazy segment reader is the upgrade for data that outgrows it. Term ids are
//! never reused: a word no document holds any more keeps its (empty) slot until the store is cleared.

use crate::catalog::{Field, FieldType, Index, KeyType};
use crate::error::{Error, Result};
use crate::{analyzer, value};
use std::collections::{BTreeMap, HashMap};
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::Arc;

pub type Key = Vec<u8>;
/// A document's position in its store.
pub type Row = u32;

#[derive(Debug, Clone, Default)]
pub struct Doc {
    pub version: u64,
    /// The document JSON as written.
    pub json: String,
    /// Per field (same order as the index's fields): sorted, deduplicated canonical values (text fields: empty).
    pub values: Vec<Vec<String>>,
    /// Per field: the document has a value (BM25 counts a present text field with no words in its corpus).
    pub present: Vec<bool>,
    /// Per field: the number of words of a text field (its BM25 length; identical values are analyzed once).
    pub lens: Vec<u32>,
    /// Per field: the distinct words of a text field the store had no term id for when `document` analyzed it, with
    /// their counts; `upsert` gives them ids and moves them into `terms`.
    pub words: Vec<Vec<(String, u32)>>,
    /// Per field: (term id, count), by term id: of a stored document, or the words `document` found ids for.
    pub terms: Vec<Vec<(u32, u32)>>,
    /// The `IndexStore::epoch` the term ids are of.
    pub epoch: u64,
    /// Bytes of every analyzed word, repeats included (a transaction's memory estimate).
    pub text_bytes: u64,
    /// A large document: read back by streaming (MATERIALIZE place 1, SOURCE_STORAGE 30) rather than inline; and the
    /// uploaded source file it came from, while that file still holds it (ownership for cleanup).
    pub streamed: bool,
    pub source: Option<u64>,
}

impl Doc {
    /// A document as stored, without extracted values (the segment role has no indexes to extract them with).
    pub fn raw(version: u64, json: &[u8]) -> Doc {
        Doc { version, json: String::from_utf8_lossy(json).into_owned(), ..Doc::default() }
    }
    /// The term frequency of term `id` in text field `p` (a stored document).
    pub fn tf(&self, p: usize, id: u32) -> u32 {
        let t = &self.terms[p];
        t.binary_search_by_key(&id, |x| x.0).map_or(0, |i| t[i].1)
    }
}

/// FxHash: the word → term id map is hashed for every word of every document written or reopened.
#[derive(Default, Clone, Copy)]
pub struct Fx(u64);
impl Hasher for Fx {
    fn write(&mut self, bytes: &[u8]) {
        let mut i = 0;
        while i + 8 <= bytes.len() { self.add(u64::from_le_bytes(bytes[i..i + 8].try_into().unwrap())); i += 8; }
        for &b in &bytes[i..] { self.add(b as u64); }
    }
    fn write_u8(&mut self, b: u8) { self.add(b as u64); }
    fn write_usize(&mut self, n: usize) { self.add(n as u64); }
    fn finish(&self) -> u64 { self.0 }
}
impl Fx { fn add(&mut self, w: u64) { self.0 = (self.0.rotate_left(5) ^ w).wrapping_mul(0x51_7c_c1_b7_27_22_0a_95); } }
pub type FxMap<K, V> = HashMap<K, V, BuildHasherDefault<Fx>>;

/// The documents of a store by key, and by row.
#[derive(Debug, Clone, Default)]
pub struct Docs {
    keys: BTreeMap<Key, Row>,
    rows: Vec<Option<(Key, Arc<Doc>)>>,
    /// Per row the document's version (read without touching the document: groups fold in version order).
    versions: Vec<u64>,
}

impl Docs {
    pub fn len(&self) -> usize { self.keys.len() }
    pub fn is_empty(&self) -> bool { self.keys.is_empty() }
    pub fn get(&self, key: &[u8]) -> Option<&Doc> { self.keys.get(key).map(|r| self.doc(*r)) }
    pub fn contains_key(&self, key: &[u8]) -> bool { self.keys.contains_key(key) }
    pub fn row(&self, key: &[u8]) -> Option<Row> { self.keys.get(key).copied() }
    /// The key and document of a live row.
    pub fn at(&self, r: Row) -> (&Key, &Doc) { let (k, d) = self.rows[r as usize].as_ref().expect("a live row"); (k, d) }
    pub fn doc(&self, r: Row) -> &Doc { &self.rows[r as usize].as_ref().expect("a live row").1 }
    pub fn version(&self, r: Row) -> u64 { self.versions[r as usize] }
    /// Documents in key order.
    pub fn iter(&self) -> impl Iterator<Item = (&Key, &Doc)> { self.keys.iter().map(|(k, r)| (k, self.doc(*r))) }
    /// Keys in order with their rows.
    pub fn key_rows(&self) -> &BTreeMap<Key, Row> { &self.keys }
    /// Live rows, ascending.
    pub fn rows(&self) -> impl Iterator<Item = Row> + '_ { self.rows.iter().enumerate().filter(|(_, x)| x.is_some()).map(|(i, _)| i as Row) }
    /// One past the highest row.
    pub fn row_end(&self) -> usize { self.rows.len() }
}

impl std::ops::Index<&Key> for Docs {
    type Output = Doc;
    fn index(&self, k: &Key) -> &Doc { self.get(k).expect("a live key") }
}

/// Rows holding one value, ascending.
pub type Postings = Vec<Row>;

/// Postings collected while a segment loads (`IndexStore::upsert_loaded`): per field, per values table position, rows.
#[derive(Default)]
pub struct Load(Vec<Vec<Vec<Row>>>);

#[derive(Debug, Clone, Default)]
pub struct TextIndex {
    ids: FxMap<String, u32>,
    /// Per term id: the word.
    words: Vec<String>,
    /// Per term id: (row, term frequency), rows ascending.
    pub postings: Vec<Vec<(Row, u32)>>,
    /// BM25 corpus: documents with the field present, and the sum of their lengths.
    pub docs: u64,
    pub total_len: u64,
}

impl TextIndex {
    pub fn id(&self, word: &str) -> Option<u32> { self.ids.get(word).copied() }
    /// Every word by term id.
    pub fn words(&self) -> &[String] { &self.words }
    fn intern(&mut self, word: &str) -> u32 {
        if let Some(id) = self.ids.get(word) { return *id; }
        let id = self.postings.len() as u32;
        self.postings.push(Vec::new());
        self.words.push(word.to_string());
        self.ids.insert(word.to_string(), id);
        id
    }
}

#[derive(Debug, Clone, Default)]
pub struct Inner {
    pub docs: Docs,
    /// Per field: canonical value → rows (text fields: empty). Lists are never empty.
    pub values: Vec<BTreeMap<String, Postings>>,
    /// Per field: the text index (non-text fields: empty).
    pub text: Vec<TextIndex>,
}

#[derive(Debug, Clone)]
pub struct IndexStore {
    pub index: Index,
    inner: Arc<Inner>,
    /// Identifies the term ids: a new or cleared store starts a new epoch; a clone keeps it (its ids stay valid there).
    epoch: u64,
}

static EPOCHS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

impl std::ops::Deref for IndexStore {
    type Target = Inner;
    fn deref(&self) -> &Inner { &self.inner }
}

fn insert_row(list: &mut Postings, r: Row) {
    match list.last() {
        Some(&l) if l >= r => { if let Err(i) = list.binary_search(&r) { list.insert(i, r); } }
        _ => list.push(r),
    }
}
fn remove_row(list: &mut Postings, r: Row) { if let Ok(i) = list.binary_search(&r) { list.remove(i); } }
fn set_tf(list: &mut Vec<(Row, u32)>, r: Row, tf: u32) {
    if tf > 0 && list.last().is_none_or(|l| l.0 < r) { list.push((r, tf)); return; }
    match list.binary_search_by_key(&r, |x| x.0) {
        Ok(i) if tf == 0 => { list.remove(i); }
        Ok(i) => list[i].1 = tf,
        Err(_) if tf == 0 => {}
        Err(i) => list.insert(i, (r, tf)),
    }
}

/// Walk two lists sorted by `cmp`: `f(Some(old), None)` left, `f(None, Some(new))` came, `f(Some, Some)` in both.
fn merge<T>(old: &[T], new: &[T], cmp: impl Fn(&T, &T) -> std::cmp::Ordering, mut f: impl FnMut(Option<&T>, Option<&T>)) {
    let (mut i, mut j) = (0, 0);
    loop {
        match (old.get(i), new.get(j)) {
            (None, None) => return,
            (Some(a), Some(b)) => match cmp(a, b) {
                std::cmp::Ordering::Equal => { f(Some(a), Some(b)); i += 1; j += 1; }
                std::cmp::Ordering::Less => { f(Some(a), None); i += 1; }
                std::cmp::Ordering::Greater => { f(None, Some(b)); j += 1; }
            },
            (Some(a), None) => { f(Some(a), None); i += 1; }
            (None, Some(b)) => { f(None, Some(b)); j += 1; }
        }
    }
}

impl IndexStore {
    pub fn new(index: Index) -> Self {
        let n = index.fields.len();
        let epoch = EPOCHS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Self { index, inner: Arc::new(Inner { docs: Docs::default(), values: vec![BTreeMap::new(); n], text: vec![TextIndex::default(); n] }), epoch }
    }

    /// DUMP's `activeTerms`, `distinctTerms`, `postingMemberships` (hot only).
    pub fn term_stats(&self) -> (u64, u64, u64) {
        let n = self.values.iter().map(|m| m.len() as u64).sum();
        (n, n, self.values.iter().flat_map(|m| m.values()).map(|l| l.len() as u64).sum())
    }

    pub fn check_key(&self, key: &[u8]) -> Result<()> {
        // u64 keys are 8 big-endian bytes up to 2^53 − 1 (exact in JS numbers); string keys 1..=65,528 UTF-8 bytes, no NUL.
        let ok = match self.index.key {
            KeyType::Uuid => key.len() == 16,
            KeyType::U64 => key.len() == 8 && u64::from_be_bytes(key.try_into().unwrap()) < 1 << 53,
            KeyType::String => (1..=65_528).contains(&key.len()) && !key.contains(&0) && std::str::from_utf8(key).is_ok(),
        };
        if ok { Ok(()) } else { Err(Error::unsupported(format!("document key does not fit index {:?} (key type {})", self.index.name, self.index.key.name()))) }
    }

    /// Build a document from JSON, checking indexed values against their field types.
    pub fn document(&self, json: &[u8], version: u64) -> Result<Doc> {
        let not_object = || Error::invalid(format!("document for index {:?} is not a JSON object", self.index.name));
        let v: serde_json::Value = serde_json::from_slice(json).map_err(|_| not_object())?;
        let obj = v.as_object().ok_or_else(not_object)?;
        let n = self.index.fields.len();
        let mut d = Doc { version, values: Vec::with_capacity(n), present: Vec::with_capacity(n), lens: vec![0; n], words: vec![Vec::new(); n], terms: vec![Vec::new(); n], epoch: self.epoch, ..Doc::default() };
        for (p, f) in self.index.fields.iter().enumerate() {
            let bad = || Error::invalid(format!("field {:?} holds a value its type ({}) does not accept", f.name, f.ty.name()));
            let scalars: Vec<&serde_json::Value> = match obj.get(&f.name) {
                None => vec![],
                // `null` means "no value" only where the user's schema declares the field nullable.
                Some(serde_json::Value::Null) if self.index.source["fields"][&f.name]["nullable"] == serde_json::Value::Bool(true) => vec![],
                Some(serde_json::Value::Null) => return Err(bad()),
                Some(serde_json::Value::Array(a)) => {
                    if a.iter().any(|x| x.is_null()) { return Err(bad()); }
                    a.iter().collect()
                }
                Some(x) => vec![x],
            };
            d.present.push(!scalars.is_empty());
            if f.ty == FieldType::Text {
                // A field's values are a set: identical strings are analyzed once (and count once in BM25 lengths).
                let mut seen = std::collections::BTreeSet::new();
                // Words the store knows are counted by term id; the others by text.
                let (t, mut ids, mut new) = (&self.text[p], Vec::new(), Vec::<String>::new());
                for s in scalars {
                    let s = s.as_str().ok_or_else(bad)?;
                    if !seen.insert(s) { continue; }
                    analyzer::each_word(s, |w| {
                        d.lens[p] += 1;
                        d.text_bytes += w.len() as u64;
                        match t.id(w) { Some(id) => ids.push(id), None => new.push(w.to_string()) }
                    });
                }
                ids.sort_unstable();
                for id in ids { match d.terms[p].last_mut() { Some((l, n)) if *l == id => *n += 1, _ => d.terms[p].push((id, 1)) } }
                new.sort_unstable();
                for w in new { match d.words[p].last_mut() { Some((l, n)) if *l == w => *n += 1, _ => d.words[p].push((w, 1)) } }
                d.values.push(Vec::new());
            } else {
                let mut set = scalars.into_iter().map(|s| value::canonical(f, s).ok_or_else(bad)).collect::<Result<Vec<_>>>()?;
                set.sort();
                set.dedup();
                d.values.push(set);
            }
        }
        d.json = String::from_utf8_lossy(json).into_owned();
        Ok(d)
    }

    /// Store a document under `key` (replacing its version); answers the stored document, shared with the caller's layer.
    pub fn upsert(&mut self, key: Key, doc: Doc) -> Arc<Doc> {
        self.put(key, doc, |m, v, _, _, row| match m.get_mut(v) { Some(l) => insert_row(l, row), None => { m.insert(v.clone(), vec![row]); } })
    }

    /// `upsert` while a segment loads (opening a database): the rows of values new to the document wait in `load`, by
    /// field and position in the segment's values table (`positions`, parallel to `doc.values`), for `finish_load`.
    pub fn upsert_loaded(&mut self, key: Key, doc: Doc, positions: &[Vec<u32>], load: &mut Load) -> Arc<Doc> {
        self.put(key, doc, |_, _, p, j, row| {
            let at = positions[p][j] as usize;
            let per = &mut load.0;
            if per.len() <= p { per.resize(p + 1, Vec::new()); }
            if per[p].len() <= at { per[p].resize(at + 1, Vec::new()); }
            per[p][at].push(row);
        })
    }

    /// Add the postings a segment's load collected: one ordered pass over each field's values instead of a lookup per
    /// document value. `table(field)` = the segment's values table.
    pub fn finish_load<'t>(&mut self, load: Load, table: impl Fn(usize) -> &'t [String]) {
        if load.0.iter().all(|f| f.iter().all(Vec::is_empty)) { return; }
        let s = Arc::make_mut(&mut self.inner);
        for (p, per) in load.0.into_iter().enumerate() {
            let t = table(p);
            let new: Vec<(String, Postings)> = per.into_iter().enumerate().filter(|(_, r)| !r.is_empty()).map(|(at, mut r)| { r.sort_unstable(); (t[at].clone(), r) }).collect();
            if new.is_empty() { continue; }
            let m = &mut s.values[p];
            if m.is_empty() { *m = new.into_iter().collect(); continue; }
            let (mut old, mut new) = (std::mem::take(m).into_iter().peekable(), new.into_iter().peekable());
            let mut out = Vec::with_capacity(old.len() + new.len());
            loop {
                let take_old = match (old.peek(), new.peek()) {
                    (None, None) => break,
                    (Some(_), None) => true,
                    (None, Some(_)) => false,
                    (Some(a), Some(b)) if a.0 == b.0 => {
                        let (v, mut l) = old.next().unwrap();
                        for r in new.next().unwrap().1 { insert_row(&mut l, r); }
                        out.push((v, l));
                        continue;
                    }
                    (Some(a), Some(b)) => a.0 < b.0,
                };
                out.push(if take_old { old.next().unwrap() } else { new.next().unwrap() });
            }
            *m = out.into_iter().collect();
        }
    }

    fn put(&mut self, key: Key, mut doc: Doc, mut add: impl FnMut(&mut BTreeMap<String, Postings>, &String, usize, usize, Row)) -> Arc<Doc> {
        let n = self.index.fields.len();
        // Term ids of another epoch (the store was cleared or replaced since `document`) mean nothing here: analyze again.
        if doc.epoch != self.epoch && doc.terms.iter().any(|t| !t.is_empty()) {
            let fresh = self.document(doc.json.as_bytes(), doc.version).expect("a document that was accepted once");
            (doc.terms, doc.words) = (fresh.terms, fresh.words);
        }
        let s = Arc::make_mut(&mut self.inner);
        if doc.terms.len() != n { doc.terms = vec![Vec::new(); n]; }
        for (p, words) in std::mem::take(&mut doc.words).into_iter().enumerate() {
            if words.is_empty() { continue; }
            let t = &mut s.text[p];
            let terms = &mut doc.terms[p];
            terms.extend(words.iter().map(|(w, tf)| (t.intern(w), *tf)));
            terms.sort_unstable();
        }
        doc.epoch = self.epoch;
        if doc.lens.len() < n { doc.lens.resize(n, 0); }
        if doc.present.len() < n { doc.present.resize(n, false); }
        if doc.values.len() < n { doc.values.resize(n, Vec::new()); }
        let doc = Arc::new(doc);
        let (row, old) = match s.docs.keys.get(&key) {
            Some(&r) => (r, s.docs.rows[r as usize].take().map(|x| x.1)),
            None => {
                let r = s.docs.rows.len() as Row;
                s.docs.rows.push(None);
                s.docs.versions.push(0);
                s.docs.keys.insert(key.clone(), r);
                (r, None)
            }
        };
        let empty = Doc::default();
        let o: &Doc = old.as_deref().unwrap_or(&empty);
        for p in 0..n {
            let (ov, nv) = (o.values.get(p).map_or(&[][..], |v| &v[..]), &doc.values[p][..]);
            if ov != nv {
                // Both sorted: remove what left, add what came.
                let m = &mut s.values[p];
                let (mut i, mut j) = (0, 0);
                while i < ov.len() || j < nv.len() {
                    match (ov.get(i), nv.get(j)) {
                        (Some(a), Some(b)) if a == b => { i += 1; j += 1; }
                        (Some(a), b) if b.is_none_or(|b| a < b) => {
                            let l = m.get_mut(a).expect("a value of a stored document");
                            remove_row(l, row);
                            if l.is_empty() { m.remove(a); }
                            i += 1;
                        }
                        _ => { add(m, &nv[j], p, j, row); j += 1; }
                    }
                }
            }
            if self.index.fields[p].ty != FieldType::Text { continue; }
            let t = &mut s.text[p];
            t.docs = t.docs + doc.present[p] as u64 - o.present.get(p).copied().unwrap_or(false) as u64;
            t.total_len = t.total_len + doc.lens[p] as u64 - o.lens.get(p).copied().unwrap_or(0) as u64;
            let (ot, nt) = (o.terms.get(p).map_or(&[][..], |v| &v[..]), &doc.terms[p][..]);
            merge(ot, nt, |a, b| a.0.cmp(&b.0), |was, is| match (was, is) {
                (Some(a), Some(b)) => if a.1 != b.1 { set_tf(&mut t.postings[a.0 as usize], row, b.1) },
                (Some(a), None) => set_tf(&mut t.postings[a.0 as usize], row, 0),
                (None, Some(b)) => set_tf(&mut t.postings[b.0 as usize], row, b.1),
                (None, None) => {}
            });
        }
        s.docs.versions[row as usize] = doc.version;
        s.docs.rows[row as usize] = Some((key, doc.clone()));
        doc
    }

    pub fn remove(&mut self, key: &[u8]) {
        if !self.docs.contains_key(key) { return; }
        let s = Arc::make_mut(&mut self.inner);
        let row = s.docs.keys.remove(key).unwrap();
        let (_, old) = s.docs.rows[row as usize].take().unwrap();
        for (p, set) in old.values.iter().enumerate() {
            let m = &mut s.values[p];
            for v in set {
                let l = m.get_mut(v).expect("a value of a stored document");
                remove_row(l, row);
                if l.is_empty() { m.remove(v); }
            }
        }
        for (p, terms) in old.terms.iter().enumerate() {
            if self.index.fields[p].ty != FieldType::Text { continue; }
            let t = &mut s.text[p];
            t.docs -= old.present[p] as u64;
            t.total_len -= old.lens[p] as u64;
            for (id, _) in terms { set_tf(&mut t.postings[*id as usize], row, 0); }
        }
        // Renumber once holes outnumber documents, so rows stay dense.
        let rows = s.docs.rows.len();
        if rows > 64 && s.docs.keys.len() * 2 < rows { s.renumber(); }
    }

    pub fn clear(&mut self) { *self = IndexStore::new(self.index.clone()); }

    /// The epoch of this store's term ids (`Doc::epoch`).
    pub fn epoch(&self) -> u64 { self.epoch }

    /// The term id of a word of text field `p`, added if new.
    pub fn intern(&mut self, p: usize, word: &str) -> u32 { Arc::make_mut(&mut self.inner).text[p].intern(word) }

    /// No clone shares this store's contents (a write will not copy them).
    pub fn exclusive(&mut self) -> bool { Arc::get_mut(&mut self.inner).is_some() }

    pub fn field_position(&self, name: &str) -> Option<(usize, &Field)> { self.index.fields.iter().enumerate().find(|(_, f)| f.name == name) }
}

impl Inner {
    /// Close the holes deletes left: rows keep their order, so every postings list stays sorted.
    fn renumber(&mut self) {
        let mut to = vec![Row::MAX; self.docs.rows.len()];
        let mut next = 0;
        for (i, r) in self.docs.rows.iter().enumerate() { if r.is_some() { to[i] = next; next += 1; } }
        let rows = &self.docs.rows;
        let mut i = 0;
        self.docs.versions.retain(|_| { i += 1; rows[i - 1].is_some() });
        self.docs.rows.retain(Option::is_some);
        for r in self.docs.keys.values_mut() { *r = to[*r as usize]; }
        for m in &mut self.values { for l in m.values_mut() { for r in l.iter_mut() { *r = to[*r as usize]; } } }
        for t in &mut self.text { for l in &mut t.postings { for x in l.iter_mut() { x.0 = to[x.0 as usize]; } } }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::Catalog;

    pub(crate) fn store() -> IndexStore {
        let c = Catalog::create(br#"{"t":{"key":{"type":"u64"},"fields":{"title":{"type":"text","cardinality":"many"},"tag":{"type":"keyword","cardinality":"many"}},"source":{}}}"#).unwrap();
        IndexStore::new(c.indexes[0].clone())
    }
    fn k(n: u64) -> Key { n.to_be_bytes().to_vec() }
    fn put(s: &mut IndexStore, n: u64, json: &str) { let d = s.document(json.as_bytes(), n).unwrap(); s.upsert(k(n), d); }

    /// Postings and corpus statistics rebuilt from scratch, as a reference.
    fn check(s: &IndexStore) {
        let mut values: Vec<BTreeMap<String, Vec<Row>>> = vec![BTreeMap::new(); s.index.fields.len()];
        let (mut docs, mut len) = (vec![0u64; 2], vec![0u64; 2]);
        let mut tfs: BTreeMap<(usize, u32), Vec<(Row, u32)>> = BTreeMap::new();
        for r in s.docs.rows() {
            let d = s.docs.doc(r);
            assert_eq!(s.docs.row(s.docs.at(r).0), Some(r));
            assert_eq!(s.docs.version(r), d.version);
            for (p, set) in d.values.iter().enumerate() { for v in set { values[p].entry(v.clone()).or_default().push(r); } }
            for (p, t) in d.terms.iter().enumerate() {
                if s.index.fields[p].ty != FieldType::Text { continue; }
                docs[p] += d.present[p] as u64;
                len[p] += d.lens[p] as u64;
                for (id, tf) in t { tfs.entry((p, *id)).or_default().push((r, *tf)); }
            }
        }
        assert_eq!(s.values, values);
        for p in 0..2 {
            assert_eq!((s.text[p].docs, s.text[p].total_len), (docs[p], len[p]), "field {p}");
            for (id, l) in s.text[p].postings.iter().enumerate() { assert_eq!(l, tfs.get(&(p, id as u32)).unwrap_or(&Vec::new()), "term {id}"); }
        }
        assert_eq!(s.docs.rows().count(), s.docs.len());
    }

    #[test]
    fn postings_follow_upserts_deletes_and_clears() {
        let mut s = store();
        put(&mut s, 1, r#"{"title":"crash crash on login","tag":["bug","p0"]}"#);
        put(&mut s, 2, r#"{"title":["dark mode","dark mode"],"tag":"ux"}"#);
        put(&mut s, 3, r#"{"title":"","tag":[]}"#);
        check(&s);
        // Identical values count once; a present empty text field counts in the corpus.
        assert_eq!(s.docs.get(&k(2)).unwrap().lens[1], 2);
        assert_eq!((s.text[1].docs, s.text[1].total_len), (3, 6));
        let crash = s.text[1].id("crash").unwrap();
        assert_eq!(s.text[1].postings[crash as usize], [(0, 2)]);
        // Overwrites move postings and statistics; the row stays.
        put(&mut s, 1, r#"{"title":"login crash","tag":["bug"]}"#);
        check(&s);
        assert_eq!(s.text[1].postings[crash as usize], [(0, 1)]);
        assert_eq!(s.values[0].get("s:p0"), None);
        put(&mut s, 2, r#"{"tag":"ux"}"#);
        check(&s);
        assert_eq!((s.text[1].docs, s.text[1].total_len), (2, 2));
        s.remove(&k(1));
        s.remove(&k(9));
        check(&s);
        assert!(s.text[1].postings[crash as usize].is_empty());
        assert_eq!(s.term_stats(), (1, 1, 1));
        // Many deletes renumber the rows.
        for n in 10..200 { put(&mut s, n, &format!(r#"{{"title":"w{} common","tag":"t{}"}}"#, n % 7, n % 3)); }
        for n in 10..190 { s.remove(&k(n)); }
        check(&s);
        assert!(s.docs.row_end() < 100);
        // A clone is a snapshot: writes to either side leave the other alone.
        let snap = s.clone();
        put(&mut s, 500, r#"{"title":"new","tag":"x"}"#);
        s.remove(&k(195));
        check(&s);
        check(&snap);
        assert!(snap.docs.contains_key(&k(195)) && !snap.docs.contains_key(&k(500)));
        s.clear();
        check(&s);
        assert_eq!(s.docs.len(), 0);
        assert_eq!(snap.docs.len(), 12);
        // A document analyzed before a clear (one write frame: upsert, clear, upsert) knows ids of the old store: they are
        // not reused, the document is analyzed again.
        let mut s = store();
        put(&mut s, 1, r#"{"title":"alpha beta"}"#);
        let d = s.document(br#"{"title":"beta gamma beta"}"#, 2).unwrap();
        assert_eq!((d.terms[1].len(), d.words[1].len()), (1, 1));
        s.clear();
        put(&mut s, 3, r#"{"title":"zeta"}"#);
        s.upsert(k(2), d);
        check(&s);
        let beta = s.text[1].id("beta").unwrap();
        assert_eq!(s.text[1].postings[beta as usize], [(1, 2)]);
        assert_eq!(s.docs.get(&k(2)).unwrap().terms[1].iter().map(|(id, n)| (s.text[1].words()[*id as usize].as_str(), *n)).collect::<Vec<_>>(), [("beta", 2), ("gamma", 1)]);
    }
}
