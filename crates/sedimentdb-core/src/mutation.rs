//! Mutation payloads (the body of a WAL frame): `u32 count, count × bytes32 mutation`, each `u8 op, …`.

use crate::catalog::{Field, Index, KeyType};
use crate::error::{Error, Result};
use crate::wire::{Cursor, Writer};

/// Most mutations in one frame.
pub const MAX_MUTATIONS: usize = 100_000;

#[derive(Debug, Clone)]
pub enum Mutation<'a> {
    CreateIndex { index: Index, schema_version: u32 },
    DeleteIndex { index: &'a str },
    Clear { index: &'a str },
    Upsert { index: &'a str, key: &'a [u8], json: &'a [u8] },
    Delete { index: &'a str, key: &'a [u8] },
    /// op 9 as the main thread writes it (a large document uploaded separately, named by its ordinal in the write), and
    /// as the engine rewrites it (SOURCE_STORAGE 14): a reference into the uploaded source file.
    SourceUpload { index: &'a str, key: &'a [u8], ordinal: u32 },
    SourceUpsert { index: &'a str, key: &'a [u8], reference: &'a [u8] },
    /// op 8: a schema record, the whole new catalog as JSON (`sedimentdb_schema` op 1 makes them).
    Schema { catalog: &'a [u8] },
}

/// Decode a frame payload. `staged`: the transaction decoder, which reads `u8 op, string16 index` for every op (so a
/// schema record is truncated) and accepts document writes only.
pub fn decode(payload: &[u8], staged: bool) -> Result<Vec<Mutation<'_>>> {
    let mut c = Cursor::new(payload);
    let n = c.u32()? as usize;
    if n == 0 || n > MAX_MUTATIONS { return Err(Error::invalid(format!("a write holds 1 to {MAX_MUTATIONS} mutations, not {n}"))); }
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let mut m = Cursor::new(c.bytes32()?);
        let op = m.u8()?;
        if op == 8 && !staged { out.push(Mutation::Schema { catalog: m.rest() }); continue; }
        let index = m.string16()?;
        out.push(match op {
            1 => create_index(index, &mut m)?,
            4 => Mutation::DeleteIndex { index },
            5 => Mutation::Clear { index },
            6 => { let key = m.bytes32()?; let json = m.bytes32()?; Mutation::Upsert { index, key, json } }
            7 => Mutation::Delete { index, key: m.bytes32()? },
            9 => {
                let key = m.bytes32()?;
                if m.remaining() == 4 { Mutation::SourceUpload { index, key, ordinal: m.u32()? } } else { Mutation::SourceUpsert { index, key, reference: m.bytes32()? } }
            }
            k => return Err(Error::invalid(format!("unknown mutation op {k}"))),
        });
        m.finish()?;
    }
    c.finish()?;
    if staged && out.iter().any(|m| !matches!(m, Mutation::Clear { .. } | Mutation::Upsert { .. } | Mutation::Delete { .. } | Mutation::SourceUpload { .. } | Mutation::SourceUpsert { .. })) {
        return Err(Error::invalid("transactions stage document writes only (upsert, delete, clear)"));
    }
    Ok(out)
}

fn create_index<'a>(index: &str, m: &mut Cursor<'a>) -> Result<Mutation<'a>> {
    let id = m.u32()?;
    let schema_version = m.u32()?;
    let fingerprint = m.string32()?;
    let key = match m.u8()? { 1 => KeyType::Uuid, 2 => KeyType::U64, 3 => KeyType::String, k => return Err(Error::invalid(format!("createIndex {index:?}: unknown key type {k}"))) };
    let nf = m.u16()? as usize;
    // The binary field list repeats what the fingerprint says; the fingerprint has each field's stored members.
    let fp: serde_json::Value = serde_json::from_str(fingerprint).map_err(|_| Error::invalid(format!("createIndex {index:?}: fingerprint is not JSON")))?;
    let mut fields = Vec::with_capacity(nf);
    for _ in 0..nf {
        let fid = m.u32()?;
        let name = m.string16()?.to_string();
        let (_ty, _card, _flags, _analyzer) = (m.u8()?, m.u8()?, m.u8()?, m.u8()?);
        let spec = fp["fields"][&name].as_object().cloned().ok_or_else(|| Error::invalid(format!("createIndex {index:?}: field {name:?} is missing from the fingerprint")))?;
        fields.push(Field::from_spec(fid, &name, spec)?);
    }
    Ok(Mutation::CreateIndex { index: Index { id, name: index.to_string(), key, fields, source: fp["source"].clone() }, schema_version })
}

/// Encode document writes as a mutation payload (commit frames): clear = op 5, upsert = 6, delete = 7.
pub fn encode_clear(w: &mut Writer, index: &str) { w.u8(5).string16(index); }
pub fn encode_upsert(w: &mut Writer, index: &str, key: &[u8], json: &[u8]) { w.u8(6).string16(index).bytes32(key).bytes32(json); }
pub fn encode_delete(w: &mut Writer, index: &str, key: &[u8]) { w.u8(7).string16(index).bytes32(key); }
