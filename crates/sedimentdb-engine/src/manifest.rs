//! Manifests: the binary form exchanged with the worker and the JSON file the worker writes. A manifest names the
//! segments in order, the active WAL and its salt, and the last commit sequence the segments cover. This engine never
//! needs mask files or per-segment source records (newer layers hide older versions themselves), so it writes none.

use sedimentdb_core::error::{Error, Result};
use sedimentdb_core::wire::{Cursor, Writer};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentDescriptor { pub id: u64, pub bytes: u64, pub min_commit_seq: u64, pub max_commit_seq: u64 }

#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Manifest {
    pub id: u64,
    pub last_commit_seq: u64,
    pub active_wal_id: u64,
    pub active_wal_salt: u64,
    pub segments: Vec<SegmentDescriptor>,
}

pub fn segment_file(id: u64) -> String { format!("segment-{id:016}.seg") }
pub fn manifest_file(id: u64) -> String { format!("manifest-{id:016}.json") }
pub fn wal_file(id: u64) -> String { format!("wal-{id:016}") }

impl SegmentDescriptor {
    pub fn decode(c: &mut Cursor) -> Result<Self> { Ok(Self { id: c.u64()?, bytes: c.u64()?, min_commit_seq: c.u64()?, max_commit_seq: c.u64()? }) }
    pub fn encode(&self, w: &mut Writer) { w.u64(self.id).u64(self.bytes).u64(self.min_commit_seq).u64(self.max_commit_seq); }
}

impl Manifest {
    /// `u64 id, u64 lastCommitSeq, u64 walId, u64 walSalt, u32 n, n × SegmentDescriptor, u32 a, a × (u64 segment,
    /// bytes32 sourceRecord), u32 k, k × (u64 segment, u64 manifest, u64 bytes) masks`. Source records and masks are
    /// read and dropped: this engine has no use for them.
    pub fn decode(c: &mut Cursor) -> Result<Self> {
        let mut m = Manifest { id: c.u64()?, last_commit_seq: c.u64()?, active_wal_id: c.u64()?, active_wal_salt: c.u64()?, segments: Vec::new() };
        let n = c.u32()? as usize;
        for _ in 0..c.counted(n, 32)? { m.segments.push(SegmentDescriptor::decode(c)?); }
        let a = c.u32()? as usize;
        if a > m.segments.len() { return Err(Error::invalid(format!("manifest has {a} source records for {} segments", m.segments.len()))); }
        for _ in 0..a { c.u64()?; c.bytes32()?; }
        let k = c.u32()? as usize;
        for _ in 0..c.counted(k, 24)? { c.u64()?; c.u64()?; c.u64()?; }
        Ok(m)
    }
    pub fn encode(&self, w: &mut Writer) {
        w.u64(self.id).u64(self.last_commit_seq).u64(self.active_wal_id).u64(self.active_wal_salt).u32(self.segments.len() as u32);
        for s in &self.segments { s.encode(w); }
        w.u32(0).u32(0);
    }
    pub fn to_json(&self) -> String {
        let segs: Vec<String> = self.segments.iter().map(|s| format!(
            r#"{{"id":{},"file":"{}","bytes":{},"minCommitSeq":"{}","maxCommitSeq":"{}"}}"#, s.id, segment_file(s.id), s.bytes, s.min_commit_seq, s.max_commit_seq)).collect();
        format!(r#"{{"id":{},"lastCommitSeq":"{}","activeWalId":{},"activeWalSalt":"{}","segments":[{}]}}"#,
            self.id, self.last_commit_seq, self.active_wal_id, self.active_wal_salt, segs.join(","))
    }
    /// Our JSON file back; None when it is not one we wrote (recovery then tries an older manifest).
    pub fn from_json(b: &[u8]) -> Option<Self> {
        let v: serde_json::Value = serde_json::from_slice(b).ok()?;
        let num = |v: &serde_json::Value| v.as_u64().or_else(|| v.as_str()?.parse().ok());
        let mut m = Manifest { id: num(&v["id"])?, last_commit_seq: num(&v["lastCommitSeq"])?, active_wal_id: num(&v["activeWalId"])?, active_wal_salt: num(&v["activeWalSalt"])?, segments: Vec::new() };
        for s in v["segments"].as_array()? {
            m.segments.push(SegmentDescriptor { id: num(&s["id"])?, bytes: num(&s["bytes"])?, min_commit_seq: num(&s["minCommitSeq"])?, max_commit_seq: num(&s["maxCommitSeq"])? });
        }
        Some(m)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn json_round_trip() {
        let m = Manifest { id: 3, last_commit_seq: u64::MAX, active_wal_id: 4, active_wal_salt: 1 << 63, segments: vec![SegmentDescriptor { id: 1, bytes: 9, min_commit_seq: 1, max_commit_seq: 2 }] };
        assert_eq!(Manifest::from_json(m.to_json().as_bytes()), Some(m));
        assert_eq!(Manifest::from_json(b"{}"), None);
    }
}
