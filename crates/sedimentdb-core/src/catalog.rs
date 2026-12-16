//! The catalog: indexes and their fields, as JSON (`sedimentdb_schema` ops 0–4) and as createIndex mutations (op 4).
//! The JSON is serde_json with sorted keys, indexes in id order, field ids assigned in field-name order from 1, and
//! `fingerprint` = the JSON of `indexes`, so the same schemas always give the same bytes. A field keeps the members it
//! was given verbatim (`range: "yes"` stays), except that `sort: true` implies `range: true`.

use crate::error::{Error, Result};
use crate::wire::Writer;
use serde_json::{Map, Value, json};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeyType { Uuid = 1, U64 = 2, String = 3 }

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum FieldType { Text = 1, Keyword = 2, Boolean = 3, I64 = 4, U64 = 5, F64 = 6, Datetime = 7 }

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Cardinality { One = 1, Many = 2 }

#[derive(Debug, Clone, PartialEq)]
pub struct Field {
    pub id: u32,
    pub name: String,
    pub ty: FieldType,
    pub cardinality: Cardinality,
    pub range: bool,
    pub sort: bool,
    /// The analyzer byte of createIndex / DUMP: set for every text field.
    pub standard_analyzer: bool,
    /// Datetime fields: iso8601 | unix-seconds | unix-milliseconds.
    pub format: Option<String>,
    /// The field's members as stored (`type`, `cardinality`, `range`, `sort`, `analyzer`, `format`), no id/name.
    pub spec: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Index {
    pub id: u32,
    pub name: String,
    pub key: KeyType,
    pub fields: Vec<Field>,
    /// The user's schema for this index, kept verbatim (sorted keys).
    pub source: Value,
}

#[derive(Debug, Clone, PartialEq, Default)]
pub struct Catalog {
    pub version: u32,
    pub next_index_id: u32,
    /// In the order stored (creates append).
    pub indexes: Vec<Index>,
    /// A stored catalog's fingerprint, kept as given; None = the JSON of `indexes`.
    pub fingerprint: Option<String>,
}

impl KeyType {
    fn parse(s: &str) -> Option<Self> { Some(match s { "uuid" => Self::Uuid, "u64" => Self::U64, "string" => Self::String, _ => return None }) }
    pub fn name(self) -> &'static str { match self { Self::Uuid => "uuid", Self::U64 => "u64", Self::String => "string" } }
}

impl FieldType {
    fn parse(s: &str) -> Option<Self> {
        Some(match s { "text" => Self::Text, "keyword" => Self::Keyword, "boolean" => Self::Boolean, "i64" => Self::I64, "u64" => Self::U64, "f64" => Self::F64, "datetime" => Self::Datetime, _ => return None })
    }
    pub fn name(self) -> &'static str {
        match self { Self::Text => "text", Self::Keyword => "keyword", Self::Boolean => "boolean", Self::I64 => "i64", Self::U64 => "u64", Self::F64 => "f64", Self::Datetime => "datetime" }
    }
    pub fn from_code(c: u8) -> Option<Self> {
        Some(match c { 1 => Self::Text, 2 => Self::Keyword, 3 => Self::Boolean, 4 => Self::I64, 5 => Self::U64, 6 => Self::F64, 7 => Self::Datetime, _ => return None })
    }
}

const FIELD_KEYS: [&str; 6] = ["analyzer", "cardinality", "format", "range", "sort", "type"];

impl Field {
    /// A field from its stored members (`spec` without id/name).
    pub fn from_spec(id: u32, name: &str, mut spec: Map<String, Value>) -> Result<Self> {
        if let Some(k) = spec.keys().find(|k| !FIELD_KEYS.contains(&k.as_str())) { return Err(Error::invalid(format!("field {name:?} has unknown member {k:?}"))); }
        let ty = spec.get("type").and_then(Value::as_str).ok_or_else(|| Error::invalid(format!("field {name:?} needs a string \"type\"")))?;
        let ty = FieldType::parse(ty).ok_or_else(|| Error::invalid(format!("field {name:?} has unsupported type {ty:?}")))?;
        let cardinality = match spec.get("cardinality").and_then(Value::as_str) {
            Some("one") => Cardinality::One,
            Some("many") => Cardinality::Many,
            _ => return Err(Error::invalid(format!("field {name:?} needs \"cardinality\": \"one\" or \"many\""))),
        };
        let range = spec.get("range") == Some(&Value::Bool(true));
        let sort = spec.get("sort") == Some(&Value::Bool(true));
        if (range || sort) && matches!(ty, FieldType::Text | FieldType::Boolean) { return Err(Error::invalid(format!("field {name:?}: {} fields cannot be range or sort fields", ty.name()))); }
        if sort { spec.insert("range".into(), Value::Bool(true)); }
        let format = spec.get("format").and_then(Value::as_str).map(str::to_string);
        Ok(Field { id, name: name.to_string(), ty, cardinality, range: range || sort, sort, standard_analyzer: ty == FieldType::Text, format, spec })
    }
    /// The field in the catalog's `fields` array.
    fn catalog_json(&self) -> Value {
        let mut m = self.spec.clone();
        m.insert("id".into(), json!(self.id));
        m.insert("name".into(), json!(self.name));
        Value::Object(m)
    }
    /// u8 flags of a createIndex mutation: range = 1, sort = 2.
    pub fn flags(&self) -> u8 { (self.range as u8) | ((self.sort as u8) << 1) }
}

impl Index {
    /// `{fields:{name:spec}, key:{type}, source}`: the per-index fingerprint in createIndex mutations.
    pub fn fingerprint(&self) -> String {
        let fields: Map<String, Value> = self.fields.iter().map(|f| (f.name.clone(), Value::Object(f.spec.clone()))).collect();
        json!({ "fields": fields, "key": { "type": self.key.name() }, "source": self.source }).to_string()
    }
    fn catalog_json(&self) -> Value {
        json!({ "fields": self.fields.iter().map(Field::catalog_json).collect::<Vec<_>>(), "id": self.id, "key": { "type": self.key.name() }, "name": self.name, "source": self.source })
    }
    pub fn field(&self, name: &str) -> Option<&Field> { self.fields.iter().find(|f| f.name == name) }
}

impl Catalog {
    pub fn is_configured(&self) -> bool { self.version > 0 }
    pub fn index(&self, name: &str) -> Option<&Index> { self.indexes.iter().find(|i| i.name == name) }

    /// `sedimentdb_schema` op 2.
    pub fn encode(&self) -> String {
        let indexes = Value::Array(self.indexes.iter().map(Index::catalog_json).collect());
        json!({ "fingerprint": self.fingerprint.clone().unwrap_or_else(|| indexes.to_string()), "indexes": indexes, "nextIndexId": self.next_index_id, "version": self.version }).to_string()
    }

    /// `sedimentdb_schema` op 0 and schema records (mutation op 8): a stored catalog, kept as given (order, fingerprint:
    /// a string whose content is not checked).
    pub fn decode(text: &[u8]) -> Result<Self> {
        let v = parse_json(text)?;
        let top = v.as_object().ok_or_else(|| Error::invalid("catalog must be a JSON object"))?;
        if let Some(k) = top.keys().find(|k| !["fingerprint", "indexes", "nextIndexId", "version"].contains(&k.as_str())) { return Err(Error::invalid(format!("unknown catalog member {k:?}"))); }
        let version = id_of(top.get("version"))?;
        let fingerprint = top.get("fingerprint").and_then(Value::as_str).ok_or_else(|| Error::invalid("catalog fingerprint must be a string"))?.to_string();
        let mut indexes: Vec<Index> = Vec::new();
        for i in top.get("indexes").and_then(Value::as_array).ok_or_else(|| Error::invalid("catalog indexes must be an array"))? {
            let obj = i.as_object().ok_or_else(|| Error::invalid("each catalog index must be a JSON object"))?;
            if let Some(k) = obj.keys().find(|k| !["fields", "id", "key", "name", "source"].contains(&k.as_str())) { return Err(Error::invalid(format!("unknown member {k:?} in a catalog index"))); }
            let id = id_of(obj.get("id"))?;
            let name = obj.get("name").and_then(Value::as_str).ok_or_else(|| Error::invalid("catalog index name must be a string"))?;
            check_name(name)?;
            let (key, source) = index_metadata(obj)?;
            let mut fields = Vec::new();
            for f in obj.get("fields").and_then(Value::as_array).ok_or_else(|| Error::invalid(format!("index {name:?}: fields must be an array")))? {
                let mut spec = f.as_object().cloned().ok_or_else(|| Error::invalid(format!("index {name:?}: each field must be an object")))?;
                let fid = id_of(spec.remove("id").as_ref())?;
                let fname = match spec.remove("name") { Some(Value::String(s)) => s, _ => return Err(Error::invalid(format!("index {name:?}: a field has no string name"))) };
                check_field_name(&fname)?;
                if fields.iter().any(|x: &Field| x.id == fid || x.name == fname) { return Err(Error::invalid(format!("index {name:?} declares field {fname:?} or field id {fid} twice"))); }
                fields.push(Field::from_spec(fid, &fname, spec)?);
            }
            if indexes.iter().any(|x| x.id == id || x.name == name) { return Err(Error::invalid(format!("catalog declares index {name:?} or index id {id} twice"))); }
            indexes.push(Index { id, name: name.to_string(), key, fields, source });
        }
        let next_index_id = id_of(top.get("nextIndexId"))?;
        if indexes.iter().any(|i| i.id >= next_index_id) { return Err(Error::invalid(format!("nextIndexId {next_index_id} must be above every index id"))); }
        Ok(Self { version, next_index_id, indexes, fingerprint: Some(fingerprint) })
    }

    /// `sedimentdb_schema` op 3: the schemas a database is opened with. Index ids and field ids follow name order.
    pub fn create(text: &[u8]) -> Result<Self> {
        let v = parse_json(text)?;
        let obj = v.as_object().ok_or_else(|| Error::invalid("index schemas must be a JSON object"))?;
        let mut cat = Catalog { version: 1, next_index_id: 1, indexes: Vec::new(), fingerprint: None };
        for (name, spec) in obj {
            check_name(name)?;
            cat.indexes.push(parse_index(name, cat.next_index_id, spec)?);
            cat.next_index_id += 1;
        }
        Ok(cat)
    }

    /// `sedimentdb_schema` op 1: a schema change request `{type:"create", name, schema}` / `{type:"delete", name}` →
    /// the catalog it leads to (version + 1). Nothing changes until its schema record is written.
    pub fn change(&self, text: &[u8]) -> Result<Self> {
        if !self.is_configured() { return Err(Error::invalid("no schema is configured yet")); }
        let v = parse_json(text)?;
        let text_err = || Error::invalid("a schema change needs string members \"type\" and \"name\"");
        let obj = v.as_object().ok_or_else(text_err)?;
        let kind = obj.get("type").and_then(Value::as_str).ok_or_else(text_err)?;
        let name = obj.get("name").and_then(Value::as_str).ok_or_else(text_err)?;
        let mut next = self.clone();
        next.fingerprint = None;
        next.version = self.version.checked_add(1).ok_or_else(|| Error::invalid("the catalog version cannot grow any further"))?;
        match kind {
            "delete" => {
                let at = self.indexes.iter().position(|i| i.name == name).ok_or_else(|| Error::index_not_found(name))?;
                next.indexes.remove(at);
            }
            "create" => {
                if self.index(name).is_some() { return Err(Error::invalid(format!("index {name:?} already exists"))); }
                check_name(name)?;
                next.indexes.push(parse_index(name, self.next_index_id, obj.get("schema").unwrap_or(&Value::Null))?);
                next.next_index_id = self.next_index_id.checked_add(1).ok_or_else(|| Error::invalid("no index ids are left"))?;
            }
            k => return Err(Error::invalid(format!("unknown schema change type {k:?}"))),
        }
        Ok(next)
    }

    /// Mutation op 8 carrying this catalog: `u32 1, bytes32 (u8 8, catalog JSON)`.
    pub fn schema_record(&self) -> Vec<u8> {
        let json = self.encode();
        let mut m = Vec::with_capacity(json.len() + 1);
        m.push(8);
        m.extend_from_slice(json.as_bytes());
        let mut w = Writer::new();
        w.u32(1).bytes32(&m);
        w.finish()
    }

    /// `sedimentdb_schema` op 4: `u32 count, count × bytes32 createIndex`.
    pub fn initial_payload(&self) -> Vec<u8> {
        let mut w = Writer::new();
        w.u32(self.indexes.len() as u32);
        for i in &self.indexes { w.bytes32(&create_index_mutation(i, self.version)); }
        w.finish()
    }
}

/// JSON nested at most 256 deep, checked before parsing so serde's own recursion limit never decides.
/// ponytail: a bracket pre-scan is what bounds recursion once serde's limit is off; keep them together.
fn parse_json(text: &[u8]) -> Result<Value> {
    let (mut depth, mut max, mut in_str, mut esc) = (0usize, 0usize, false, false);
    for &b in text {
        if in_str {
            if esc { esc = false } else if b == b'\\' { esc = true } else if b == b'"' { in_str = false }
            continue;
        }
        match b { b'"' => in_str = true, b'[' | b'{' => { depth += 1; max = max.max(depth); } b']' | b'}' => depth = depth.saturating_sub(1), _ => {} }
    }
    if max > 256 { return Err(Error::invalid(format!("catalog JSON nests {max} levels deep; the limit is 256"))); }
    let mut de = serde_json::Deserializer::from_slice(text);
    de.disable_recursion_limit();
    let v = serde::Deserialize::deserialize(&mut de).map_err(|e| Error::invalid(format!("catalog is not valid JSON: {e}")))?;
    de.end().map_err(|e| Error::invalid(format!("catalog is not valid JSON: {e}")))?;
    Ok(v)
}

fn id_of(v: Option<&Value>) -> Result<u32> {
    v.and_then(Value::as_u64).filter(|n| (1..=u32::MAX as u64).contains(n)).map(|n| n as u32).ok_or_else(|| Error::invalid("catalog ids and versions are integers from 1 to 4294967295"))
}

fn check_name(name: &str) -> Result<()> {
    if name.is_empty() || name.len() > 255 || name.contains('\0') { return Err(Error::invalid(format!("name {name:?} must be 1 to 255 bytes without NUL"))); }
    Ok(())
}

fn check_field_name(name: &str) -> Result<()> {
    check_name(name)?;
    if name == "_key" || name == "_score" { return Err(Error::invalid(format!("field name {name:?} is reserved"))); }
    Ok(())
}

/// `key` and `source` of an index object.
fn index_metadata(spec: &Map<String, Value>) -> Result<(KeyType, Value)> {
    let key = spec.get("key").and_then(Value::as_object).ok_or_else(|| Error::invalid("an index needs a \"key\" object"))?;
    if let Some(k) = key.keys().find(|k| *k != "type") { return Err(Error::invalid(format!("unknown member {k:?} in an index key"))); }
    let key = key.get("type").and_then(Value::as_str).and_then(KeyType::parse).ok_or_else(|| Error::invalid("index key type must be \"uuid\", \"u64\" or \"string\""))?;
    let source = spec.get("source").filter(|s| s.is_object()).cloned().ok_or_else(|| Error::invalid("an index needs a \"source\" object"))?;
    Ok((key, source))
}

/// An index of a create request (op 3, op 1): `{key:{type}, fields:{name: spec}, source}`; other members are ignored.
fn parse_index(name: &str, id: u32, spec: &Value) -> Result<Index> {
    let empty = Map::new();
    let obj = spec.as_object().unwrap_or(&empty);
    let fields_obj = obj.get("fields").and_then(Value::as_object).ok_or_else(|| Error::invalid(format!("index {name:?} needs a \"fields\" object")))?;
    let (key, source) = index_metadata(obj)?;
    let mut fields = Vec::new();
    for (i, (fname, f)) in fields_obj.iter().enumerate() {
        check_field_name(fname)?;
        let mut f = f.as_object().cloned().ok_or_else(|| Error::invalid(format!("field {fname:?} must be an object")))?;
        f.remove("id");
        f.remove("name");
        fields.push(Field::from_spec(i as u32 + 1, fname, f)?);
    }
    Ok(Index { id, name: name.to_string(), key, fields, source })
}

/// Mutation op 1: `u8 1, string16 index, u32 indexId, u32 schemaVersion, string32 fingerprint, u8 keyType, u16 n, fields`.
pub fn create_index_mutation(i: &Index, schema_version: u32) -> Vec<u8> {
    let mut w = Writer::new();
    w.u8(1).string16(&i.name).u32(i.id).u32(schema_version).string32(&i.fingerprint()).u8(i.key as u8).u16(i.fields.len() as u16);
    for f in &i.fields {
        w.u32(f.id).string16(&f.name).u8(f.ty as u8).u8(f.cardinality as u8).u8(f.flags()).u8(f.standard_analyzer as u8);
    }
    w.finish()
}
