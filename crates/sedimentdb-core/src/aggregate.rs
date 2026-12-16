//! GROUPS reads: decode the aggregate request, bind it to an index, fold the matching documents into groups, filter
//! (having), order, page and encode the rows.
//!
//! Rules:
//! - group keys use the document's distinct indexed values; measures with `elements` read the raw source elements
//!   (duplicates and source order kept), without `elements` the distinct values in value order;
//! - documents fold in version (write) order; float sums start at +0 and add value by value (no compensation);
//! - a missing key is an absent cell, an empty measure is null; both sort last in either direction, ties by keys ascending;
//! - integers outside ±(2^53−1) and datetimes (ISO 8601 text, JS style, extended years) are emitted as text.

use crate::catalog::FieldType;
use crate::error::{status, Error, Result};
use crate::hot::{Doc, FxMap, IndexStore};
use crate::query::{self, Filter};
use crate::value;
use crate::wire::{Cursor, Writer};
use std::cmp::Ordering;

const MAX_KEYS: usize = 8;
const MAX_MEASURES: usize = 16;
const MAX_PAGE_GROUPS: u32 = 10_000;
const MAX_TUPLES: u64 = 10_000_000;
const MAX_STATE_BYTES: usize = 100_663_296;
const MAX_FILTER_NODES: usize = 1024;
const MAX_FILTER_DEPTH: usize = 32;
const MAX_FILTER_VALUES: usize = 1024;
const SAFE: i128 = (1 << 53) - 1;

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Form { Value, Expand, Bucket(u8) }

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Kind { CountAll, Count, Sum, Avg, Min, Max }

#[derive(Debug, Clone)]
pub enum Lit { Null, Bool(bool), Num(f64), Text(String) }

/// A having node over columns `C` (names when decoded, positions once bound).
#[derive(Debug, Clone)]
pub enum Having<C> {
    And(Vec<Having<C>>),
    Or(Vec<Having<C>>),
    Not(Box<Having<C>>),
    Eq(C, Lit),
    In(C, Vec<Lit>),
    Range(C, Option<(Lit, bool)>, Option<(Lit, bool)>),
    Exists(C),
}

#[derive(Debug, Clone)]
pub struct Request {
    keys: Vec<(String, Form, String)>,
    measures: Vec<(String, Kind, Option<String>, bool)>,
    having: Option<Having<String>>,
    order: Vec<(String, bool)>,
    limit: u32,
}

fn invalid(t: &str) -> Error { Error::invalid(t) }
fn bad(t: impl Into<String>) -> Error { Error::new(status::CORRUPTION, t) }
fn limit(t: impl Into<String>) -> Error { Error::new(status::LIMIT, t) }

fn flag(c: &mut Cursor, what: &str) -> Result<bool> {
    match c.u8()? { 0 => Ok(false), 1 => Ok(true), v => Err(invalid(&format!("{what} must be 0 or 1, not {v}"))) }
}

/// The aggregate part of a GROUPS read body.
pub fn decode(c: &mut Cursor) -> Result<Request> {
    let n = c.u16()? as usize;
    let n = c.counted(n, 5)?;
    let mut keys = Vec::with_capacity(n);
    for _ in 0..n {
        let name = c.string16()?.to_string();
        let form = c.u8()?;
        if form > 2 { return Err(invalid(&format!("group key form {form} is unknown"))); }
        let field = c.string16()?.to_string();
        let form = match form {
            0 => Form::Value,
            1 => Form::Expand,
            _ => { let b = c.u8()?; if b > 3 { return Err(invalid(&format!("time bucket {b} is unknown"))); } Form::Bucket(b) }
        };
        keys.push((name, form, field));
    }
    let n = c.u16()? as usize;
    let n = c.counted(n, 6)?;
    let mut measures = Vec::with_capacity(n);
    for _ in 0..n {
        let name = c.string16()?.to_string();
        let kind = match c.u8()? {
            0 => Kind::CountAll, 1 => Kind::Count, 2 => Kind::Sum, 3 => Kind::Avg, 4 => Kind::Min, 5 => Kind::Max,
            k => return Err(invalid(&format!("measure kind {k} is unknown"))),
        };
        let field = c.string16()?;
        let field = (!field.is_empty()).then(|| field.to_string());
        if (kind == Kind::CountAll) != field.is_none() { return Err(invalid(&format!("measure {name:?}: count-all takes no field, every other measure needs one"))); }
        let elements = flag(c, "measure elements flag")?;
        measures.push((name, kind, field, elements));
    }
    let having = if flag(c, "having flag")? { let mut nodes = 1; Some(node(c, 1, &mut nodes)?) } else { None };
    let n = c.u16()? as usize;
    let n = c.counted(n, 3)?;
    let mut order = Vec::with_capacity(n);
    for _ in 0..n {
        let col = c.string16()?.to_string();
        order.push((col, flag(c, "order direction")?));
    }
    let limit = c.u32()?;
    Ok(Request { keys, measures, having, order, limit })
}

fn node(c: &mut Cursor, depth: usize, nodes: &mut usize) -> Result<Having<String>> {
    if depth > MAX_FILTER_DEPTH { return Err(limit(format!("having filter exceeds {MAX_FILTER_DEPTH} levels, {MAX_FILTER_NODES} nodes or {MAX_FILTER_VALUES} values per list"))); }
    Ok(match c.u8()? {
        t @ (0 | 1) => {
            let n = c.u16()? as usize;
            if *nodes + n > MAX_FILTER_NODES { return Err(limit(format!("having filter exceeds {MAX_FILTER_DEPTH} levels, {MAX_FILTER_NODES} nodes or {MAX_FILTER_VALUES} values per list"))); }
            *nodes += n;
            let n = c.counted(n, 1)?;
            let children = (0..n).map(|_| node(c, depth + 1, nodes)).collect::<Result<Vec<_>>>()?;
            if t == 0 { Having::And(children) } else { Having::Or(children) }
        }
        2 => Having::Not(Box::new(node(c, depth + 1, nodes)?)),
        3 => { let col = c.string16()?.to_string(); Having::Eq(col, lit(c)?) }
        4 => {
            let col = c.string16()?.to_string();
            let n = c.u16()? as usize;
            if n > MAX_FILTER_VALUES { return Err(limit(format!("having filter exceeds {MAX_FILTER_DEPTH} levels, {MAX_FILTER_NODES} nodes or {MAX_FILTER_VALUES} values per list"))); }
            let n = c.counted(n, 1)?;
            Having::In(col, (0..n).map(|_| lit(c)).collect::<Result<_>>()?)
        }
        5 => {
            let col = c.string16()?.to_string();
            let mut bound = || -> Result<Option<(Lit, bool)>> {
                if !flag(c, "having range bound flag")? { return Ok(None); }
                let inclusive = flag(c, "having range inclusive flag")?;
                Ok(Some((lit(c)?, inclusive)))
            };
            let (lo, hi) = (bound()?, bound()?);
            if lo.is_none() && hi.is_none() { return Err(invalid(&format!("having range on {col:?} needs a lower or upper bound"))); }
            Having::Range(col, lo, hi)
        }
        6 => Having::Exists(c.string16()?.to_string()),
        k => return Err(invalid(&format!("having node kind {k} is unknown"))),
    })
}

fn lit(c: &mut Cursor) -> Result<Lit> {
    Ok(match c.u8()? {
        0 => return Err(invalid("having value kind 0 is not a value")),
        1 => Lit::Null,
        2 => Lit::Bool(false),
        3 => Lit::Bool(true),
        4 => { let f = c.f64()?; if f.is_nan() { return Err(invalid("having number is NaN")); } Lit::Num(f) }
        5 => Lit::Text(c.string32()?.to_string()),
        k => return Err(invalid(&format!("having value kind {k} is unknown"))),
    })
}

struct BKey { pos: usize, ty: FieldType, form: Form }
struct BMeasure { kind: Kind, pos: usize, ty: FieldType, elements: bool }

pub struct Bound {
    names: Vec<String>,
    keys: Vec<BKey>,
    measures: Vec<BMeasure>,
    having: Option<Having<usize>>,
    order: Vec<(usize, bool)>,
    limit: usize,
}

/// Check the request against the index: limits first, then names, fields and columns.
pub fn bind(store: &IndexStore, r: Request) -> Result<Bound> {
    if r.keys.len() > MAX_KEYS { return Err(bad(format!("a groups query takes at most {MAX_KEYS} group keys"))); }
    if r.measures.is_empty() { return Err(bad("a groups query needs at least one measure")); }
    if r.measures.len() > MAX_MEASURES { return Err(bad(format!("a groups query takes at most {MAX_MEASURES} measures"))); }
    if r.limit == 0 || r.limit > MAX_PAGE_GROUPS { return Err(bad(format!("groups limit {} is outside 1 to {MAX_PAGE_GROUPS}", r.limit))); }
    let names: Vec<String> = r.keys.iter().map(|k| k.0.clone()).chain(r.measures.iter().map(|m| m.0.clone())).collect();
    for (i, n) in names.iter().enumerate() {
        if n.is_empty() { return Err(bad("group key and measure names cannot be empty")); }
        if names[..i].contains(n) { return Err(bad(format!("column name {n:?} is used twice"))); }
    }
    let field = |name: &str| store.field_position(name).map(|(p, f)| (p, f.ty)).ok_or_else(|| bad(format!("index {:?} has no field {name:?}", store.index.name)));
    let mut keys = Vec::new();
    for (_, form, name) in &r.keys {
        let (pos, ty) = field(name)?;
        if ty == FieldType::Text { return Err(bad(format!("text field {name:?} cannot be a group key"))); }
        if matches!(form, Form::Bucket(_)) && ty != FieldType::Datetime { return Err(bad(format!("time buckets need a datetime field, {name:?} is {}", ty.name()))); }
        keys.push(BKey { pos, ty, form: *form });
    }
    let mut measures = Vec::new();
    for (_, kind, name, elements) in &r.measures {
        let (pos, ty) = match (kind, name) {
            (Kind::CountAll, _) => {
                if *elements { return Err(bad("count-all takes no elements flag")); }
                (0, FieldType::Boolean)
            }
            (_, Some(name)) => field(name)?,
            (_, None) => return Err(bad("this measure needs a field")),
        };
        match kind {
            Kind::Sum | Kind::Avg if !matches!(ty, FieldType::I64 | FieldType::U64 | FieldType::F64) => return Err(bad(format!("sum and avg need a numeric field, {name:?} is {}", ty.name()))),
            Kind::Min | Kind::Max if matches!(ty, FieldType::Boolean | FieldType::Text) => return Err(bad(format!("min and max need an ordered field, {name:?} is {}", ty.name()))),
            Kind::Min | Kind::Max if *elements => return Err(bad("min and max take no elements flag")),
            _ => {}
        }
        measures.push(BMeasure { kind: *kind, pos, ty, elements: *elements });
    }
    let having = match r.having { Some(h) => Some(resolve(h, &names)?), None => None };
    let order = r.order.iter().map(|(c, d)| names.iter().position(|n| n == c).map(|i| (i, *d)).ok_or_else(|| bad(format!("order column {c:?} is not a group key or measure")))).collect::<Result<_>>()?;
    Ok(Bound { names, keys, measures, having, order, limit: r.limit as usize })
}

fn resolve(h: Having<String>, names: &[String]) -> Result<Having<usize>> {
    let col = |c: String| names.iter().position(|n| *n == c).ok_or_else(|| bad(format!("having column {c:?} is not a group key or measure")));
    let all = |v: Vec<Having<String>>| v.into_iter().map(|x| resolve(x, names)).collect::<Result<Vec<_>>>();
    Ok(match h {
        Having::And(v) => Having::And(all(v)?),
        Having::Or(v) => Having::Or(all(v)?),
        Having::Not(x) => Having::Not(Box::new(resolve(*x, names)?)),
        Having::Eq(c, l) => Having::Eq(col(c)?, l),
        Having::In(c, l) => Having::In(col(c)?, l),
        Having::Range(c, lo, hi) => Having::Range(col(c)?, lo, hi),
        Having::Exists(c) => Having::Exists(col(c)?),
    })
}

/// One output cell. Datetimes are ms since the epoch (i128: buckets of extreme values leave the i64 range).
#[derive(Debug, Clone, PartialEq)]
enum Cell { Absent, Null, Bool(bool), Int(i128), Float(f64), Text(String), Time(i128) }

impl Cell {
    fn missing(&self) -> bool { matches!(self, Cell::Absent | Cell::Null) }
    /// Hash text of a key cell (keys are never Null; floats never -0, they come from canonical values).
    fn hash_text(&self, out: &mut String) {
        use std::fmt::Write;
        let _ = match self {
            Cell::Absent => write!(out, "a;"),
            Cell::Null => write!(out, "n;"),
            Cell::Bool(b) => write!(out, "b{};", *b as u8),
            Cell::Int(i) => write!(out, "i{i};"),
            Cell::Float(f) => write!(out, "f{};", f.to_bits()),
            Cell::Time(t) => write!(out, "t{t};"),
            Cell::Text(s) => write!(out, "s{}:{s}", s.len()),
        };
    }
}

/// Order of two present cells of one column.
fn cmp_cells(a: &Cell, b: &Cell) -> Ordering {
    match (a, b) {
        (Cell::Bool(x), Cell::Bool(y)) => x.cmp(y),
        (Cell::Int(x), Cell::Int(y)) | (Cell::Time(x), Cell::Time(y)) => x.cmp(y),
        (Cell::Float(x), Cell::Float(y)) => x.total_cmp(y),
        (Cell::Text(x), Cell::Text(y)) => x.as_bytes().cmp(y.as_bytes()),
        _ => Ordering::Equal,
    }
}

/// Missing cells last in either direction.
fn cmp_column(a: &Cell, b: &Cell, descending: bool) -> Ordering {
    match (a.missing(), b.missing()) {
        // A field written as `[]` (null cell) sorts before a missing one (absent cell).
        (true, true) => (matches!(a, Cell::Absent)).cmp(&matches!(b, Cell::Absent)),
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        _ => { let o = cmp_cells(a, b); if descending { o.reverse() } else { o } }
    }
}

/// A canonical value back to a cell of its field type.
fn decode_canonical(ty: FieldType, s: &str) -> Cell {
    let hex = |t: &str| u64::from_str_radix(&t[2..], 16).unwrap_or(0);
    match ty {
        FieldType::Keyword | FieldType::Text => Cell::Text(s[2..].to_string()),
        FieldType::Boolean => Cell::Bool(s == "b:1"),
        FieldType::I64 => Cell::Int((hex(s) ^ (1 << 63)) as i64 as i128),
        FieldType::Datetime => Cell::Time((hex(s) ^ (1 << 63)) as i64 as i128),
        FieldType::U64 => Cell::Int(hex(s) as i128),
        FieldType::F64 => { let b = hex(s); Cell::Float(f64::from_bits(if b >> 63 == 1 { b ^ (1 << 63) } else { !b })) }
    }
}

fn bucket(ms: i128, b: u8) -> i128 {
    const DAY: i128 = 86_400_000;
    match b {
        0 => ms.div_euclid(3_600_000) * 3_600_000,
        1 => ms.div_euclid(DAY) * DAY,
        2 => { let d = ms.div_euclid(DAY); (d - (d + 3).rem_euclid(7)) * DAY }
        _ => { let (y, m, _) = civil_from_days(ms.div_euclid(DAY) as i64); value::days_from_civil(y, m, 1) as i128 * DAY }
    }
}

/// Days since 1970-01-01 → (year, month, day) (Howard Hinnant).
fn civil_from_days(z: i64) -> (i64, i64, i64) {
    let z = z + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    (yoe + era * 400 + (m <= 2) as i64, m, d)
}

/// `Date.prototype.toISOString` over the whole i64 range: years outside 0..=9999 get a sign and at least 6 digits.
fn iso(ms: i128) -> String {
    let (days, rest) = (ms.div_euclid(86_400_000) as i64, ms.rem_euclid(86_400_000) as i64);
    let (y, m, d) = civil_from_days(days);
    let year = if (0..=9999).contains(&y) { format!("{y:04}") } else { format!("{}{:06}", if y < 0 { '-' } else { '+' }, y.unsigned_abs()) };
    format!("{year}-{m:02}-{d:02}T{:02}:{:02}:{:02}.{:03}Z", rest / 3_600_000, rest / 60_000 % 60, rest / 1000 % 60, rest % 1000)
}

/// Integer text `0|-?[1-9]\d*` (no sign on zero, no leading zeros).
fn int_text(s: &str) -> Option<i128> {
    let digits = s.strip_prefix('-').unwrap_or(s);
    let ok = s == "0" || (!digits.is_empty() && !digits.starts_with('0') && digits.len() <= 30 && digits.bytes().all(|b| b.is_ascii_digit()));
    ok.then(|| s.parse().ok()).flatten()
}

/// Exact order of an integer and a float.
fn cmp_int_float(i: i128, f: f64) -> Ordering {
    if f.is_infinite() { return if f > 0.0 { Ordering::Less } else { Ordering::Greater }; }
    let t = f.trunc();
    if t >= 1.0e38 { return Ordering::Less; }
    if t <= -1.0e38 { return Ordering::Greater; }
    match i.cmp(&(t as i128)) {
        Ordering::Equal => 0.0.partial_cmp(&(f - t)).unwrap_or(Ordering::Equal),
        o => o,
    }
}

/// The order of a cell against a having literal, None when they cannot compare (missing cell, mismatched type).
fn cmp_literal(cell: &Cell, l: &Lit) -> Option<Ordering> {
    match (cell, l) {
        (Cell::Bool(a), Lit::Bool(b)) => Some(a.cmp(b)),
        (Cell::Int(a), Lit::Num(f)) => Some(cmp_int_float(*a, *f)),
        (Cell::Int(a), Lit::Text(s)) => Some(a.cmp(&int_text(s)?)),
        (Cell::Float(a), Lit::Num(f)) => a.partial_cmp(f),
        (Cell::Text(a), Lit::Text(s)) => Some(a.as_bytes().cmp(s.as_bytes())),
        (Cell::Time(a), Lit::Text(s)) => Some(a.cmp(&(value::iso8601_ms(s)? as i128))),
        _ => None,
    }
}

fn having(h: &Having<usize>, row: &[Cell]) -> bool {
    match h {
        Having::And(v) => v.iter().all(|x| having(x, row)),
        Having::Or(v) => v.iter().any(|x| having(x, row)),
        Having::Not(x) => !having(x, row),
        Having::Eq(c, l) => cmp_literal(&row[*c], l) == Some(Ordering::Equal),
        Having::In(c, ls) => ls.iter().any(|l| cmp_literal(&row[*c], l) == Some(Ordering::Equal)),
        Having::Range(c, lo, hi) => {
            let ok = |b: &Option<(Lit, bool)>, want: Ordering| b.as_ref().is_none_or(|(l, inc)| match cmp_literal(&row[*c], l) {
                Some(o) => o == want || (*inc && o == Ordering::Equal),
                None => false,
            });
            ok(lo, Ordering::Greater) && ok(hi, Ordering::Less)
        }
        Having::Exists(c) => !row[*c].missing(),
    }
}

/// A measure's state in one group.
#[derive(Clone)]
enum Acc { Count(u64), Int(i128, u64), Float(f64, u64), Extreme(Option<Cell>) }

/// What one document gives a measure (the same for each of its tuples).
enum Give { Nothing, Count(u64), Ints(Vec<i128>), Floats(Vec<f64>), Cell(Cell) }

fn number(ty: FieldType, canonical: &str) -> Cell { decode_canonical(ty, canonical) }

/// The field's member of the stored source (parsed once per document), None when missing or null.
fn raw_field<'a>(store: &IndexStore, doc: &Doc, pos: usize, raw: &'a mut Option<serde_json::Value>) -> Option<&'a serde_json::Value> {
    let v = raw.get_or_insert_with(|| serde_json::from_str(&doc.json).unwrap_or(serde_json::Value::Null));
    v.get(&store.index.fields[pos].name).filter(|x| !x.is_null())
}

fn gives(m: &BMeasure, store: &IndexStore, doc: &Doc, raw: &mut Option<serde_json::Value>) -> Give {
    let field = &store.index.fields[m.pos];
    let mut raw_elements = || -> Vec<serde_json::Value> {
        match raw_field(store, doc, m.pos, raw) {
            None => vec![],
            Some(serde_json::Value::Array(a)) => a.clone(),
            Some(x) => vec![x.clone()],
        }
    };
    match m.kind {
        Kind::CountAll => Give::Nothing,
        Kind::Count => Give::Count(if m.elements { raw_elements().len() as u64 } else { doc.present[m.pos] as u64 }),
        Kind::Sum | Kind::Avg => {
            let canon: Vec<String> = if m.elements { raw_elements().iter().filter_map(|x| value::canonical(field, x)).collect() } else { doc.values[m.pos].clone() };
            let cells = canon.iter().map(|s| number(m.ty, s));
            if m.ty == FieldType::F64 {
                Give::Floats(cells.map(|c| if let Cell::Float(f) = c { f } else { 0.0 }).collect())
            } else {
                Give::Ints(cells.map(|c| if let Cell::Int(i) = c { i } else { 0 }).collect())
            }
        }
        Kind::Min => Give::Cell(doc.values[m.pos].first().map_or(Cell::Null, |s| decode_canonical(m.ty, s))),
        Kind::Max => Give::Cell(doc.values[m.pos].last().map_or(Cell::Null, |s| decode_canonical(m.ty, s))),
    }
}

fn new_acc(m: &BMeasure) -> Acc {
    match m.kind {
        Kind::CountAll | Kind::Count => Acc::Count(0),
        Kind::Sum | Kind::Avg if m.ty == FieldType::F64 => Acc::Float(0.0, 0),
        Kind::Sum | Kind::Avg => Acc::Int(0, 0),
        Kind::Min | Kind::Max => Acc::Extreme(None),
    }
}

fn add(acc: &mut Acc, kind: Kind, give: &Give) {
    match (acc, give) {
        (Acc::Count(n), _) if kind == Kind::CountAll => *n += 1,
        (Acc::Count(n), Give::Count(k)) => *n += k,
        (Acc::Int(s, n), Give::Ints(v)) => { for x in v { *s += x; } *n += v.len() as u64; }
        (Acc::Float(s, n), Give::Floats(v)) => { for x in v { *s += x; } *n += v.len() as u64; }
        (Acc::Extreme(cur), Give::Cell(c)) if !c.missing() => {
            let better = match cur { None => true, Some(x) => { let o = cmp_cells(c, x); if kind == Kind::Min { o == Ordering::Less } else { o == Ordering::Greater } } };
            if better { *cur = Some(c.clone()); }
        }
        _ => {}
    }
}

fn finish(acc: &Acc, kind: Kind) -> Cell {
    match (acc, kind) {
        (Acc::Count(n), _) => Cell::Int(*n as i128),
        (_, Kind::Sum) | (_, Kind::Avg) if matches!(acc, Acc::Int(_, 0) | Acc::Float(_, 0)) => Cell::Null,
        (Acc::Int(s, _), Kind::Sum) => Cell::Int(*s),
        (Acc::Float(s, _), Kind::Sum) => Cell::Float(*s),
        (Acc::Int(s, n), _) => Cell::Float(*s as f64 / *n as f64),
        (Acc::Float(s, n), _) => Cell::Float(*s / *n as f64),
        (Acc::Extreme(c), _) => c.clone().unwrap_or(Cell::Null),
    }
}

/// The distinct cells of each key column, by id (ids follow the cells' hash text), and per canonical value its id.
struct Cells<'a> { cells: Vec<Vec<Cell>>, ids: Vec<FxMap<String, u32>>, memo: Vec<FxMap<&'a str, u32>> }

impl<'a> Cells<'a> {
    fn intern(&mut self, col: usize, c: Cell) -> u32 {
        let mut h = String::new();
        c.hash_text(&mut h);
        let cells = &mut self.cells[col];
        *self.ids[col].entry(h).or_insert_with(|| { cells.push(c); cells.len() as u32 - 1 })
    }
    /// The id of a key column's cell for canonical value `s`.
    fn value(&mut self, col: usize, k: &BKey, s: &'a str) -> u32 {
        if let Some(id) = self.memo[col].get(s) { return *id; }
        let c = match (decode_canonical(k.ty, s), k.form) { (Cell::Time(t), Form::Bucket(u)) => Cell::Time(bucket(t, u)), (c, _) => c };
        let id = self.intern(col, c);
        self.memo[col].insert(s, id);
        id
    }
}

/// Fold the documents matching `filter`, then having, order, limit: the groups result body.
pub fn run(store: &IndexStore, filter: &Filter, b: &Bound) -> Result<Vec<u8>> {
    // Version order, ties (staged documents of a transaction, all version 0) in key order.
    let mut rows = query::rows(store, filter);
    let docs = &store.docs;
    rows.sort_unstable_by(|a, b| docs.version(*a).cmp(&docs.version(*b)).then_with(|| docs.at(*a).0.cmp(docs.at(*b).0)));
    // Each key column's distinct cells get ids (by their hash text), memoized per canonical value: a group is found by
    // its tuple of cell ids, the same identity as the tuple's hash text, without building cells per document.
    let nk = b.keys.len();
    let mut cells = Cells { cells: vec![Vec::new(); nk], ids: vec![FxMap::default(); nk], memo: vec![FxMap::default(); nk] };
    // A single-valued key column is read from its postings (one pass in row order) rather than from every document,
    // unless the field has far more postings than there are matching documents: per row its cell id, or NONE (no
    // value), or MANY (several values).
    const NONE: u32 = u32::MAX;
    const MANY: u32 = u32::MAX - 1;
    let by_row: Vec<Option<Vec<u32>>> = b.keys.iter().enumerate().map(|(col, k)| {
        if k.form == Form::Expand { return None; }
        let m = &store.values[k.pos];
        if m.values().map(Vec::len).sum::<usize>() > rows.len() * 32 { return None; }
        let mut ids = vec![NONE; docs.row_end()];
        for (s, list) in m {
            let id = cells.value(col, k, s);
            for r in list { let x = &mut ids[*r as usize]; *x = if *x == NONE { id } else { MANY }; }
        }
        Some(ids)
    }).collect();
    let mut index: FxMap<Vec<u32>, usize> = FxMap::default();
    let mut groups: Vec<(Vec<Cell>, Vec<Acc>)> = Vec::new();
    let (mut tuples, mut state) = (0u64, 0usize);
    let fresh = || b.measures.iter().map(new_acc).collect::<Vec<_>>();
    let mut lists: Vec<Vec<u32>> = vec![Vec::new(); nk];
    let mut tuple: Vec<u32> = Vec::with_capacity(nk);
    let mut give: Vec<Give> = Vec::with_capacity(b.measures.len());
    let mut at = vec![0usize; nk];
    for r in rows {
        let doc = docs.doc(r);
        let mut raw = None;
        for (col, k) in b.keys.iter().enumerate() {
            let list = &mut lists[col];
            list.clear();
            let several = || bad(format!("field {:?} has several values in one document; group by its expanded form", store.index.fields[k.pos].name));
            match by_row[col].as_ref().map(|ids| ids[r as usize]) {
                Some(MANY) => return Err(several()),
                Some(NONE) => {}
                Some(id) => { list.push(id); continue; }
                None => {
                    let vals = &doc.values[k.pos];
                    if k.form != Form::Expand && vals.len() > 1 { return Err(several()); }
                    if !vals.is_empty() || k.form == Form::Expand {
                        for s in vals { list.push(cells.value(col, k, s)); }
                        continue;
                    }
                }
            }
            let c = if raw_field(store, doc, k.pos, &mut raw).is_some() { Cell::Null } else { Cell::Absent };
            list.push(cells.intern(col, c));
        }
        if lists.iter().any(Vec::is_empty) { continue; }
        give.clear();
        give.extend(b.measures.iter().map(|m| gives(m, store, doc, &mut raw)));
        // Cartesian product, first key outermost.
        at.iter_mut().for_each(|x| *x = 0);
        loop {
            tuples += 1;
            if tuples > MAX_TUPLES { return Err(limit(format!("groups query passes {MAX_TUPLES} key tuples"))); }
            tuple.clear();
            tuple.extend(lists.iter().zip(&at).map(|(l, i)| l[*i]));
            let g = match index.get(&tuple[..]) {
                Some(g) => *g,
                None => {
                    let row: Vec<Cell> = tuple.iter().enumerate().map(|(col, id)| cells.cells[col][*id as usize].clone()).collect();
                    // ponytail: estimated state bytes per group, not allocator truth; good enough to stop runaway queries.
                    state += 32 * (row.len() + b.measures.len()) + 64 + row.iter().map(|c| if let Cell::Text(s) = c { s.len() } else { 0 }).sum::<usize>();
                    if state > MAX_STATE_BYTES { return Err(limit(format!("groups query state passes {MAX_STATE_BYTES} bytes"))); }
                    groups.push((row, fresh()));
                    index.insert(tuple.clone(), groups.len() - 1);
                    groups.len() - 1
                }
            };
            for ((acc, m), give) in groups[g].1.iter_mut().zip(&b.measures).zip(&give) { add(acc, m.kind, give); }
            let mut i = nk;
            loop {
                if i == 0 { break; }
                i -= 1;
                at[i] += 1;
                if at[i] < lists[i].len() { break; }
                at[i] = 0;
            }
            if at.iter().all(|x| *x == 0) { break; }
        }
    }
    finish_rows(groups, b)
}

/// Having, order, limit and the encoded rows of folded groups.
fn finish_rows(mut groups: Vec<(Vec<Cell>, Vec<Acc>)>, b: &Bound) -> Result<Vec<u8>> {
    if b.keys.is_empty() && groups.is_empty() { groups.push((Vec::new(), b.measures.iter().map(new_acc).collect())); }
    let mut rows: Vec<Vec<Cell>> = groups.into_iter().map(|(mut cells, accs)| {
        cells.extend(accs.iter().zip(&b.measures).map(|(a, m)| finish(a, m.kind)));
        cells
    }).filter(|r| b.having.as_ref().is_none_or(|h| having(h, r))).collect();
    let nkeys = b.keys.len();
    rows.sort_by(|x, y| {
        for (c, desc) in &b.order { let o = cmp_column(&x[*c], &y[*c], *desc); if o != Ordering::Equal { return o; } }
        (0..nkeys).map(|c| cmp_column(&x[c], &y[c], false)).find(|o| *o != Ordering::Equal).unwrap_or(Ordering::Equal)
    });
    let total = rows.len() as u64;
    rows.truncate(b.limit);
    let mut w = Writer::new();
    w.u64(total).u16(b.names.len() as u16);
    for n in &b.names { w.string16(n); }
    w.u32(rows.len() as u32);
    for row in &rows {
        for (i, cell) in row.iter().enumerate() {
            match cell {
                Cell::Absent => { w.u8(0); }
                Cell::Null => { w.u8(1); }
                Cell::Bool(v) => { w.u8(if *v { 3 } else { 2 }); }
                Cell::Int(v) if v.abs() <= SAFE => { w.u8(4).f64(*v as f64); }
                Cell::Int(v) => { w.u8(5).string32(&v.to_string()); }
                Cell::Float(f) if f.is_finite() => { w.u8(4).f64(*f); }
                Cell::Float(_) => return Err(bad(format!("measure {:?} is not a finite number", b.names[i]))),
                Cell::Text(s) => { w.u8(5).string32(s); }
                Cell::Time(t) => { w.u8(5).string32(&iso(*t)); }
            }
        }
    }
    Ok(w.finish())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    /// The fold as it was before postings and cell ids: every document checked by `matches`, groups found by the hash
    /// text of their cells.
    fn run_reference(store: &IndexStore, filter: &Filter, b: &Bound) -> Result<Vec<u8>> {
        let mut docs: Vec<(&Vec<u8>, &Doc)> = store.docs.iter().filter(|(k, d)| query::matches(filter, k, d)).collect();
        docs.sort_by_key(|(_, d)| d.version);
        let mut index: HashMap<String, usize> = HashMap::new();
        let mut groups: Vec<(Vec<Cell>, Vec<Acc>)> = Vec::new();
        let (mut tuples, mut state) = (0u64, 0usize);
        let fresh = || b.measures.iter().map(new_acc).collect::<Vec<_>>();
        for (_, doc) in docs {
            let mut lists = Vec::with_capacity(b.keys.len());
            let mut raw = None;
            for k in &b.keys {
                let vals = &doc.values[k.pos];
                let cells: Vec<Cell> = match k.form {
                    Form::Expand => vals.iter().map(|s| decode_canonical(k.ty, s)).collect(),
                    _ if vals.len() > 1 => return Err(bad(format!("field {:?} has several values in one document; group by its expanded form", store.index.fields[k.pos].name))),
                    _ => match (vals.first(), k.form) {
                        (None, _) => vec![if raw_field(store, doc, k.pos, &mut raw).is_some() { Cell::Null } else { Cell::Absent }],
                        (Some(s), Form::Bucket(u)) => match decode_canonical(k.ty, s) { Cell::Time(t) => vec![Cell::Time(bucket(t, u))], c => vec![c] },
                        (Some(s), _) => vec![decode_canonical(k.ty, s)],
                    },
                };
                lists.push(cells);
            }
            if lists.iter().any(Vec::is_empty) { continue; }
            let give: Vec<Give> = b.measures.iter().map(|m| gives(m, store, doc, &mut raw)).collect();
            let mut at = vec![0usize; lists.len()];
            loop {
                tuples += 1;
                if tuples > MAX_TUPLES { return Err(limit(format!("groups query passes {MAX_TUPLES} key tuples"))); }
                let mut h = String::new();
                for (l, i) in lists.iter().zip(&at) { l[*i].hash_text(&mut h); }
                let g = match index.get(&h) {
                    Some(g) => *g,
                    None => {
                        let cells: Vec<Cell> = lists.iter().zip(&at).map(|(l, i)| l[*i].clone()).collect();
                        state += 32 * (cells.len() + b.measures.len()) + 64 + cells.iter().map(|c| if let Cell::Text(s) = c { s.len() } else { 0 }).sum::<usize>();
                        if state > MAX_STATE_BYTES { return Err(limit(format!("groups query state passes {MAX_STATE_BYTES} bytes"))); }
                        groups.push((cells, fresh()));
                        index.insert(h, groups.len() - 1);
                        groups.len() - 1
                    }
                };
                for ((acc, m), give) in groups[g].1.iter_mut().zip(&b.measures).zip(&give) { add(acc, m.kind, give); }
                let mut i = lists.len();
                loop {
                    if i == 0 { break; }
                    i -= 1;
                    at[i] += 1;
                    if at[i] < lists[i].len() { break; }
                    at[i] = 0;
                }
                if at.iter().all(|x| *x == 0) { break; }
            }
        }
        finish_rows(groups, b)
    }

    #[test]
    fn groups_match_the_scanning_fold() {
        let schema = br#"{"t":{"key":{"type":"u64"},"fields":{"team":{"type":"keyword","cardinality":"many"},"tags":{"type":"keyword","cardinality":"many"},
            "prio":{"type":"i64","cardinality":"many"},"est":{"type":"f64","cardinality":"many"},"at":{"type":"datetime","format":"unix-milliseconds","cardinality":"many"},
            "flag":{"type":"boolean","cardinality":"many"}},"source":{}}}"#;
        let index = crate::catalog::Catalog::create(schema).unwrap().indexes[0].clone();
        let mut x = 0x9E3779B97F4A7C15u64;
        let mut next = move |n: u64| { x ^= x >> 12; x ^= x << 25; x ^= x >> 27; x.wrapping_mul(0x2545F4914F6CDD1D) % n };
        let mut checked = 0;
        for _ in 0..40 {
            let mut store = IndexStore::new(index.clone());
            for v in 1..=(next(200) + 1) {
                let mut d = serde_json::Map::new();
                let pick = |n: &mut dyn FnMut(u64) -> u64, f: &dyn Fn(u64) -> serde_json::Value| match n(5) { 0 => serde_json::json!([]), 1 => serde_json::json!([f(n(9)), f(n(9))]), _ => f(n(9)) };
                if next(5) > 0 { d.insert("team".into(), pick(&mut next, &|i| serde_json::json!(["a", "b", "c", "dd"][i as usize % 4]))); }
                if next(5) > 0 { d.insert("tags".into(), pick(&mut next, &|i| serde_json::json!(format!("t{}", i % 3)))); }
                if next(5) > 0 { d.insert("prio".into(), pick(&mut next, &|i| serde_json::json!(i as i64 - 4))); }
                if next(5) > 0 { d.insert("est".into(), pick(&mut next, &|i| serde_json::json!([0.1, 0.2, 1e300, -0.3, 7.0, 1e-9, 3.5, -1e300, 0.7][i as usize]))); }
                if next(5) > 0 { d.insert("at".into(), pick(&mut next, &|i| serde_json::json!(1_700_000_000_000i64 + i as i64 * 7_000_000_000))); }
                if next(5) > 0 { d.insert("flag".into(), pick(&mut next, &|i| serde_json::json!(i % 2 == 0))); }
                let json = serde_json::Value::Object(d).to_string();
                let key = next(80).to_be_bytes().to_vec();
                if next(6) == 0 { store.remove(&key); continue; }
                store.upsert(key, store.document(json.as_bytes(), v).unwrap());
            }
            for _ in 0..30 {
                let fields = ["team", "tags", "prio", "est", "at", "flag"];
                let mut w = crate::wire::Writer::new();
                let nk = next(3) as usize;
                w.u16(nk as u16);
                let mut names = Vec::new();
                for i in 0..nk {
                    let f = fields[next(6) as usize];
                    let form = if f == "at" { next(3) as u8 } else { next(2) as u8 };
                    names.push(format!("k{i}"));
                    w.string16(&format!("k{i}")).u8(form).string16(f);
                    if form == 2 { w.u8(next(4) as u8); }
                }
                let nm = 1 + next(3) as usize;
                w.u16(nm as u16);
                for i in 0..nm {
                    let kind = next(6) as u8;
                    let f = match kind { 0 => "", 2 | 3 => ["prio", "est"][next(2) as usize], 4 | 5 => ["prio", "est", "at", "team"][next(4) as usize], _ => fields[next(6) as usize] };
                    names.push(format!("m{i}"));
                    w.string16(&format!("m{i}")).u8(kind).string16(f).u8((kind != 0 && kind < 4 && next(2) == 0) as u8);
                }
                w.u8(0);
                let no = next(3) as usize;
                w.u16(no as u16);
                for _ in 0..no { w.string16(&names[next(names.len() as u64) as usize]).u8(next(2) as u8); }
                w.u32(1 + next(20) as u32);
                let bytes = w.finish();
                let Ok(b) = decode(&mut Cursor::new(&bytes)).and_then(|r| bind(&store, r)) else { continue };
                let filter = match next(4) {
                    0 => Filter::All,
                    1 => query::compile_filter(&store, r#"{"type":"in","field":"team","values":["a","dd"]}"#).unwrap(),
                    2 => query::compile_filter(&store, r#"{"type":"not","clause":{"type":"exists","field":"tags"}}"#).unwrap(),
                    _ => query::compile_filter(&store, r#"{"type":"or","clauses":[{"type":"eq","field":"flag","value":true},{"type":"eq","field":"prio","value":2}]}"#).unwrap(),
                };
                assert_eq!(run(&store, &filter, &b), run_reference(&store, &filter, &b));
                checked += 1;
            }
        }
        assert!(checked > 500, "{checked}");
    }
    #[test]
    fn dates() {
        assert_eq!(iso(0), "1970-01-01T00:00:00.000Z");
        assert_eq!(iso(-62167219200001), "-000001-12-31T23:59:59.999Z");
        assert_eq!(iso(253402300800000), "+010000-01-01T00:00:00.000Z");
        assert_eq!(iso(i64::MAX as i128), "+292278994-08-17T07:12:55.807Z");
        assert_eq!(iso(bucket(1700000000123, 2)), "2023-11-13T00:00:00.000Z");
        assert_eq!(iso(bucket(-62167219200001, 3)), "-000001-12-01T00:00:00.000Z");
        assert_eq!(iso(bucket(i64::MIN as i128, 2)), "-292275055-05-10T00:00:00.000Z");
    }
    #[test]
    fn numbers() {
        assert_eq!(int_text("-0"), None);
        assert_eq!(int_text("01"), None);
        assert_eq!(int_text("9007199254740992"), Some(9007199254740992));
        assert_eq!(cmp_int_float(1, 0.5), Ordering::Greater);
        assert_eq!(cmp_int_float(9007199254740993, 9007199254740992.0), Ordering::Greater);
        assert_eq!(cmp_int_float(-1, -0.5), Ordering::Less);
    }
}
