//! Queries over an index: filter compile + evaluate, sort, cursors, BM25 scoring, projection.

use crate::analyzer;
use crate::catalog::{FieldType, KeyType};
use crate::error::{Error, Result};
use crate::hot::{Doc, IndexStore, Key};
use crate::value;
use serde_json::Value as J;
use std::cmp::Ordering;
use std::collections::BTreeSet;

const MAX_NODES: usize = 1024;
const MAX_DEPTH: usize = 32;
const MAX_IN_VALUES: usize = 1024;
const MAX_TEXT_TERMS: usize = 1024;
const MAX_SORT_COLUMNS: usize = 16;

#[derive(Debug, Clone)]
pub enum Filter {
    All,
    And(Vec<Filter>),
    Or(Vec<Filter>),
    Not(Box<Filter>),
    /// Field position, accepted canonical values.
    In(usize, BTreeSet<String>),
    Keys(BTreeSet<Key>),
    Exists(usize),
    Range(usize, Option<(String, bool)>, Option<(String, bool)>),
    /// Text field position, analyzed terms, require all.
    Text(usize, Vec<String>, bool),
}

fn invalid_filter() -> Error { Error::invalid("filter is malformed: expected an object with a known \"type\" and its members") }

/// Compile the filter JSON text ("" = every document).
pub fn compile_filter(store: &IndexStore, text: &str) -> Result<Filter> {
    if text.is_empty() { return Ok(Filter::All); }
    let v: J = serde_json::from_str(text).map_err(|_| invalid_filter())?;
    let mut nodes = 0;
    node(store, &v, 0, &mut nodes)
}

fn node(store: &IndexStore, v: &J, depth: usize, nodes: &mut usize) -> Result<Filter> {
    *nodes += 1;
    if *nodes > MAX_NODES || depth >= MAX_DEPTH { return Err(Error::limit(format!("filter has more than {MAX_NODES} nodes or {MAX_DEPTH} levels"))); }
    let o = v.as_object().ok_or_else(invalid_filter)?;
    let ty = o.get("type").and_then(J::as_str).ok_or_else(invalid_filter)?;
    let clauses = |nodes: &mut usize| -> Result<Vec<Filter>> {
        o.get("clauses").and_then(J::as_array).ok_or_else(invalid_filter)?.iter().map(|c| node(store, c, depth + 1, nodes)).collect()
    };
    let field = || -> Result<(usize, &crate::catalog::Field)> {
        let name = o.get("field").and_then(J::as_str).ok_or_else(invalid_filter)?;
        store.field_position(name).ok_or_else(|| Error::invalid(format!("index {:?} has no field {name:?}", store.index.name)))
    };
    let encode = |f: &crate::catalog::Field, v: &J| -> Result<String> {
        value::canonical(f, v).ok_or_else(|| Error::invalid(format!("value does not fit field {:?} ({})", f.name, f.ty.name())))
    };
    Ok(match ty {
        "and" => Filter::And(clauses(nodes)?),
        "or" => Filter::Or(clauses(nodes)?),
        "not" => Filter::Not(Box::new(node(store, o.get("clause").ok_or_else(invalid_filter)?, depth + 1, nodes)?)),
        "eq" | "in" => {
            let values: Vec<&J> = if ty == "eq" { vec![o.get("value").ok_or_else(invalid_filter)?] } else {
                let a = o.get("values").and_then(J::as_array).ok_or_else(invalid_filter)?;
                if a.len() > MAX_IN_VALUES { return Err(invalid_filter()); }
                a.iter().collect()
            };
            if o.get("field").and_then(J::as_str) == Some("_key") {
                return Ok(Filter::Keys(values.into_iter().map(|v| key_literal(store.index.key, v)).collect::<Option<_>>().ok_or_else(invalid_filter)?));
            }
            let (pos, f) = field()?;
            if f.ty == FieldType::Text { return Err(Error::invalid(format!("value does not fit field {:?} ({})", f.name, f.ty.name()))); }
            Filter::In(pos, values.into_iter().map(|v| encode(f, v)).collect::<Result<_>>()?)
        }
        "exists" => Filter::Exists(field()?.0),
        "range" => {
            let (pos, f) = field()?;
            if !f.range || f.ty == FieldType::Text || f.ty == FieldType::Boolean {
                return Err(Error::invalid(format!("field {:?} is not declared range", f.name)));
            }
            let bound = |a: &str, b: &str| -> Result<Option<(String, bool)>> {
                match (o.get(a), o.get(b)) {
                    (Some(_), Some(_)) => Err(Error::invalid(format!("range on {:?} needs a lower or upper bound, and at most one of each", f.name))),
                    (Some(v), None) => Ok(Some((encode(f, v)?, false))),
                    (None, Some(v)) => Ok(Some((encode(f, v)?, true))),
                    (None, None) => Ok(None),
                }
            };
            let (lo, hi) = (bound("gt", "gte")?, bound("lt", "lte")?);
            if lo.is_none() && hi.is_none() { return Err(Error::invalid(format!("range on {:?} needs a lower or upper bound, and at most one of each", f.name))); }
            Filter::Range(pos, lo, hi)
        }
        "text" => {
            let (pos, f) = field()?;
            let bad = || Error::invalid(format!("text query on {:?} needs a text field, a string query, at most {MAX_TEXT_TERMS} words and operator \"and\" or \"or\"", f.name));
            if f.ty != FieldType::Text { return Err(bad()); }
            let q = o.get("query").and_then(J::as_str).ok_or_else(bad)?;
            let all = match o.get("operator").map(|v| v.as_str()) { None => false, Some(Some("or")) => false, Some(Some("and")) => true, _ => return Err(bad()) };
            let terms: BTreeSet<String> = analyzer::words(q).into_iter().collect();
            if terms.len() > MAX_TEXT_TERMS { return Err(bad()); }
            Filter::Text(pos, terms.into_iter().collect(), all)
        }
        _ => return Err(invalid_filter()),
    })
}

/// A `_key` literal: uuid text, u64 number, or string.
fn key_literal(ty: KeyType, v: &J) -> Option<Key> {
    match ty {
        KeyType::Uuid => {
            let s = v.as_str()?;
            let hex: String = s.chars().filter(|c| *c != '-').collect();
            if hex.len() != 32 { return None; }
            (0..16).map(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).ok()).collect()
        }
        KeyType::U64 => Some(v.as_u64()?.to_be_bytes().to_vec()),
        KeyType::String => Some(v.as_str()?.as_bytes().to_vec()),
    }
}

/// The key as cursor text: uuid with dashes, u64 decimal, string as is.
pub fn key_text(ty: KeyType, key: &[u8]) -> String {
    match ty {
        KeyType::Uuid => {
            let h: String = key.iter().map(|b| format!("{b:02x}")).collect();
            format!("{}-{}-{}-{}-{}", &h[0..8], &h[8..12], &h[12..16], &h[16..20], &h[20..32])
        }
        KeyType::U64 => u64::from_be_bytes(key.try_into().unwrap_or([0; 8])).to_string(),
        KeyType::String => String::from_utf8_lossy(key).into_owned(),
    }
}

pub fn matches(f: &Filter, key: &[u8], doc: &Doc) -> bool {
    match f {
        Filter::All => true,
        Filter::And(c) => c.iter().all(|x| matches(x, key, doc)),
        Filter::Or(c) => c.iter().any(|x| matches(x, key, doc)),
        Filter::Not(c) => !matches(c, key, doc),
        Filter::In(p, set) => doc.values[*p].iter().any(|v| set.contains(v)),
        Filter::Keys(set) => set.contains(key),
        Filter::Exists(p) => !doc.values[*p].is_empty() || !doc.words[*p].is_empty(),
        Filter::Range(p, lo, hi) => doc.values[*p].iter().any(|v| {
            lo.as_ref().is_none_or(|(b, inc)| if *inc { v >= b } else { v > b }) && hi.as_ref().is_none_or(|(b, inc)| if *inc { v <= b } else { v < b })
        }),
        Filter::Text(p, terms, all) => {
            let has = |t: &String| doc.words[*p].contains(t);
            if *all { !terms.is_empty() && terms.iter().all(has) } else { terms.iter().any(has) }
        }
    }
}

/// (field, term) pairs that score, in BTreeMap order.
fn scoring_terms(f: &Filter, out: &mut BTreeSet<(usize, String)>) {
    match f {
        Filter::And(c) | Filter::Or(c) => c.iter().for_each(|x| scoring_terms(x, out)),
        Filter::Not(c) => scoring_terms(c, out),
        Filter::Text(p, terms, _) => out.extend(terms.iter().map(|t| (*p, t.clone()))),
        _ => {}
    }
}

pub fn has_text(f: &Filter) -> bool {
    match f { Filter::Text(..) => true, Filter::And(c) | Filter::Or(c) => c.iter().any(has_text), Filter::Not(c) => has_text(c), _ => false }
}

/// BM25 (k1 1.2, b 0.75), with every live document of the index that has the field as the corpus.
pub fn bm25(store: &IndexStore, f: &Filter, doc: &Doc) -> f64 {
    let mut pairs = BTreeSet::new();
    scoring_terms(f, &mut pairs);
    let mut score = 0.0;
    for (p, term) in pairs {
        let (mut n_docs, mut total_len, mut n_term) = (0u64, 0u64, 0u64);
        for d in store.docs.values() {
            if !d.present[p] { continue; }
            n_docs += 1;
            total_len += d.words[p].len() as u64;
            if d.words[p].contains(&term) { n_term += 1; }
        }
        if n_docs == 0 || n_term == 0 { continue; }
        let tf = doc.words[p].iter().filter(|w| **w == term).count() as f64;
        if tf == 0.0 { continue; }
        let (nn, n) = (n_docs as f64, n_term as f64);
        let idf = (1.0 + (nn - n + 0.5) / (n + 0.5)).ln();
        let avgdl = (total_len as f64) / (n_docs as f64);
        let dl = doc.words[p].len() as f64;
        // Keep this operation order: scores are compared bit for bit in cursors, so it must never change between builds.
        let k = if avgdl > 0.0 { (dl / avgdl * 0.75 + 0.25) * 1.2 } else { 0.3 };
        score += idf * (tf * 2.2) / (k + tf);
    }
    score
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Column { Key, Score, Field(usize) }

#[derive(Debug, Clone)]
pub struct SortColumn { pub column: Column, pub descending: bool, pub missing_first: bool }

pub fn compile_sort(store: &IndexStore, text: &str, filter: &Filter) -> Result<Vec<SortColumn>> {
    let bad = || Error::invalid("sort must be an array of {field, direction: \"asc\"|\"desc\", missing?: \"first\"|\"last\"}");
    let mut cols = Vec::new();
    if !text.is_empty() {
        let v: J = serde_json::from_str(text).map_err(|_| bad())?;
        for item in v.as_array().ok_or_else(bad)? {
            let o = item.as_object().ok_or_else(bad)?;
            let name = o.get("field").and_then(J::as_str).ok_or_else(bad)?;
            let column = match name {
                "_key" => Column::Key,
                "_score" => Column::Score,
                _ => {
                    let (p, f) = store.field_position(name).ok_or_else(|| Error::invalid(format!("index {:?} has no sort field {name:?}", store.index.name)))?;
                    if !f.sort { return Err(Error::invalid(format!("field {name:?} is not declared sort"))); }
                    Column::Field(p)
                }
            };
            // The field is checked before the direction, so a wrong field is reported first.
            let descending = match o.get("direction").and_then(J::as_str) { Some("asc") => false, Some("desc") => true, _ => return Err(bad()) };
            let missing_first = match o.get("missing") { None => false, Some(m) => match m.as_str() { Some("first") => true, Some("last") => false, _ => return Err(bad()) } };
            cols.push(SortColumn { column, descending, missing_first });
        }
    } else if has_text(filter) {
        cols.push(SortColumn { column: Column::Score, descending: true, missing_first: false });
    }
    if !matches!(cols.last(), Some(SortColumn { column: Column::Key, descending: false, .. })) {
        cols.push(SortColumn { column: Column::Key, descending: false, missing_first: false });
    }
    if cols.len() > MAX_SORT_COLUMNS { return Err(Error::invalid(format!("sort has more than {MAX_SORT_COLUMNS} columns"))); }
    Ok(cols)
}

/// One hit with its sort values (None = missing).
#[derive(Debug, Clone)]
pub struct Hit<'a> { pub key: &'a Key, pub doc: &'a Doc, pub score: Option<f64>, pub values: Vec<Option<String>> }

pub fn sort_values(store: &IndexStore, cols: &[SortColumn], key: &[u8], doc: &Doc, score: Option<f64>) -> Vec<Option<String>> {
    cols.iter().map(|c| match c.column {
        Column::Key => Some(key_text(store.index.key, key)),
        Column::Score => Some(format!("{:016x}", score.unwrap_or(0.0).to_bits())),
        Column::Field(p) => {
            let vals = &doc.values[p];
            // A many-valued field sorts by its least value ascending, its greatest descending.
            if c.descending { vals.last().cloned() } else { vals.first().cloned() }
        }
    }).collect()
}

/// Order of two hits under the columns; keys break ties in byte order.
pub fn compare(cols: &[SortColumn], a: (&[Option<String>], &[u8], Option<f64>), b: (&[Option<String>], &[u8], Option<f64>)) -> Ordering {
    for (i, c) in cols.iter().enumerate() {
        let o = match c.column {
            Column::Key => a.1.cmp(b.1),
            Column::Score => a.2.unwrap_or(0.0).total_cmp(&b.2.unwrap_or(0.0)),
            Column::Field(_) => match (&a.0[i], &b.0[i]) {
                (Some(x), Some(y)) => x.as_bytes().cmp(y.as_bytes()),
                (None, None) => Ordering::Equal,
                (None, Some(_)) => return if c.missing_first { Ordering::Less } else { Ordering::Greater },
                (Some(_), None) => return if c.missing_first { Ordering::Greater } else { Ordering::Less },
            },
        };
        let o = if c.descending { o.reverse() } else { o };
        if o != Ordering::Equal { return o; }
    }
    Ordering::Equal
}

/// A resume position: sort values (canonical) and the key.
#[derive(Debug, Clone)]
pub struct Cursor { pub values: Vec<Option<String>>, pub key: Key }

impl Cursor {
    pub fn validate(&self, store: &IndexStore, cols: &[SortColumn]) -> Result<()> {
        let bad = || Error::invalid("cursor does not belong to this query (column count or key)");
        if self.values.len() != cols.len() || store.check_key(&self.key).is_err() { return Err(bad()); }
        for (c, v) in cols.iter().zip(&self.values) {
            let ok = match (c.column, v) {
                (Column::Key, Some(s)) => *s == key_text(store.index.key, &self.key),
                (Column::Score, Some(s)) => s.len() == 16 && s.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase()),
                (Column::Field(_), None) => true,
                (Column::Field(p), Some(s)) => canonical_like(store, p, s),
                _ => false,
            };
            if !ok { return Err(Error::invalid("cursor holds a value of the wrong type for its sort column")); }
        }
        Ok(())
    }
    pub fn score(&self, cols: &[SortColumn]) -> Option<f64> {
        cols.iter().zip(&self.values).find(|(c, _)| c.column == Column::Score).and_then(|(_, v)| u64::from_str_radix(v.as_deref()?, 16).ok()).map(f64::from_bits)
    }
}

fn canonical_like(store: &IndexStore, p: usize, s: &str) -> bool {
    let f = &store.index.fields[p];
    let hex16 = |t: &str| t.len() == 16 && t.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    match f.ty {
        FieldType::Keyword | FieldType::Text => s.starts_with("s:"),
        FieldType::Boolean => s == "b:0" || s == "b:1",
        FieldType::I64 | FieldType::Datetime => s.strip_prefix("i:").is_some_and(hex16),
        FieldType::U64 => s.strip_prefix("u:").is_some_and(hex16),
        FieldType::F64 => s.strip_prefix("f:").is_some_and(hex16),
    }
}

/// Top-level members of a JSON object text, in written order, each with its raw value text.
pub fn project(json: &str, names: &[String]) -> String {
    use serde::de::{Deserializer, MapAccess, Visitor};
    struct Members;
    impl<'de> Visitor<'de> for Members {
        type Value = Vec<(String, &'de serde_json::value::RawValue)>;
        fn expecting(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result { f.write_str("a JSON object") }
        fn visit_map<A: MapAccess<'de>>(self, mut m: A) -> std::result::Result<Self::Value, A::Error> {
            let mut out = Vec::new();
            while let Some((k, v)) = m.next_entry::<String, &'de serde_json::value::RawValue>()? { out.push((k, v)); }
            Ok(out)
        }
    }
    let mut de = serde_json::Deserializer::from_str(json);
    let members = de.deserialize_map(Members).unwrap_or_default();
    let mut out = String::from("{");
    for (k, v) in members.iter().filter(|(k, _)| names.iter().any(|n| n == k)) {
        if out.len() > 1 { out.push(','); }
        out.push_str(&serde_json::to_string(k).unwrap());
        out.push(':');
        out.push_str(v.get());
    }
    out.push('}');
    out
}
