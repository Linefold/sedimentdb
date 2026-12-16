//! The live index: every document of an index with its canonical value sets and analyzed text, plus term counters for
//! DUMP. Segments are the durable copy; this map is what queries read.
//! ponytail: one BTreeMap per index, every document in memory; a lazy segment reader is the upgrade for bigger data.

use crate::catalog::{Field, FieldType, Index, KeyType};
use crate::error::{Error, Result};
use crate::{analyzer, value};
use std::collections::BTreeMap;

pub type Key = Vec<u8>;

#[derive(Debug, Clone)]
pub struct Doc {
    pub version: u64,
    /// The document JSON as written.
    pub json: String,
    /// Per field (same order as the index's fields): sorted, deduplicated canonical values (text fields: empty).
    pub values: Vec<Vec<String>>,
    /// Per field: analyzed words of text fields, in order (other fields: empty).
    pub words: Vec<Vec<String>>,
    /// Per field: the document has a value (BM25 counts a present text field with no words in its corpus).
    pub present: Vec<bool>,
    /// A large document: read back by streaming (MATERIALIZE place 1, SOURCE_STORAGE 30) rather than inline; and the
    /// uploaded source file it came from, while that file still holds it (ownership for cleanup).
    pub streamed: bool,
    pub source: Option<u64>,
}

impl Doc {
    /// A document as stored, without extracted values (the segment role has no indexes to extract them with).
    pub fn raw(version: u64, json: &[u8]) -> Doc {
        Doc { version, json: String::from_utf8_lossy(json).into_owned(), values: vec![], words: vec![], present: vec![], streamed: false, source: None }
    }
}

#[derive(Debug, Clone)]
pub struct IndexStore {
    pub index: Index,
    pub docs: BTreeMap<Key, Doc>,
    /// (field position, canonical value) → documents holding it.
    terms: BTreeMap<(usize, String), u64>,
}

impl IndexStore {
    pub fn new(index: Index) -> Self { Self { index, docs: BTreeMap::new(), terms: BTreeMap::new() } }

    /// DUMP's `activeTerms`, `distinctTerms`, `postingMemberships` (hot only).
    pub fn term_stats(&self) -> (u64, u64, u64) {
        let n = self.terms.len() as u64;
        (n, n, self.terms.values().sum())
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
        let mut values = Vec::with_capacity(self.index.fields.len());
        let mut words = Vec::with_capacity(self.index.fields.len());
        let mut present = Vec::with_capacity(self.index.fields.len());
        for f in &self.index.fields {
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
            present.push(!scalars.is_empty());
            if f.ty == FieldType::Text {
                // A field's values are a set: identical strings are analyzed once (and count once in BM25 lengths).
                let mut seen = std::collections::BTreeSet::new();
                let mut w = Vec::new();
                for s in scalars { let t = s.as_str().ok_or_else(bad)?; if seen.insert(t) { w.extend(analyzer::words(t)); } }
                values.push(Vec::new());
                words.push(w);
            } else {
                let mut set = scalars.into_iter().map(|s| value::canonical(f, s).ok_or_else(bad)).collect::<Result<Vec<_>>>()?;
                set.sort();
                set.dedup();
                values.push(set);
                words.push(Vec::new());
            }
        }
        Ok(Doc { version, json: String::from_utf8_lossy(json).into_owned(), values, words, present, streamed: false, source: None })
    }

    pub fn upsert(&mut self, key: Key, doc: Doc) {
        self.remove(&key);
        for (i, set) in doc.values.iter().enumerate() { for t in set { *self.terms.entry((i, t.clone())).or_default() += 1; } }
        self.docs.insert(key, doc);
    }

    pub fn remove(&mut self, key: &[u8]) {
        let Some(old) = self.docs.remove(key) else { return };
        for (i, set) in old.values.iter().enumerate() {
            for t in set {
                let k = (i, t.clone());
                let n = self.terms.get_mut(&k).expect("term of a live document");
                *n -= 1;
                if *n == 0 { self.terms.remove(&k); }
            }
        }
    }

    pub fn clear(&mut self) { self.docs.clear(); self.terms.clear(); }

    pub fn field_position(&self, name: &str) -> Option<(usize, &Field)> { self.index.fields.iter().enumerate().find(|(_, f)| f.name == name) }
}
