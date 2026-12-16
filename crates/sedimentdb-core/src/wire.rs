//! The binary codec of requests and responses: little-endian integers, length-prefixed UTF-8.

use crate::error::{Error, Result};

/// Reads a request payload; every failure is status 1 (INVALID).
#[cold]
fn short(n: usize, left: usize) -> Error { Error::invalid(format!("request ends early: a field needs {n} bytes, {left} are left")) }

pub struct Cursor<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> Cursor<'a> {
    pub fn new(bytes: &'a [u8]) -> Self { Self { bytes, pos: 0 } }
    pub fn remaining(&self) -> usize { self.bytes.len() - self.pos }
    #[inline]
    pub fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let end = self.pos.checked_add(n).ok_or_else(|| Error::invalid("request field length overflows"))?;
        if end > self.bytes.len() { return Err(short(n, self.remaining())); }
        let out = &self.bytes[self.pos..end];
        self.pos = end;
        Ok(out)
    }
    pub fn rest(&mut self) -> &'a [u8] { let out = &self.bytes[self.pos..]; self.pos = self.bytes.len(); out }
    #[inline]
    pub fn u8(&mut self) -> Result<u8> { Ok(self.take(1)?[0]) }
    #[inline]
    pub fn u16(&mut self) -> Result<u16> { Ok(u16::from_le_bytes(self.take(2)?.try_into().unwrap())) }
    #[inline]
    pub fn u32(&mut self) -> Result<u32> { Ok(u32::from_le_bytes(self.take(4)?.try_into().unwrap())) }
    #[inline]
    pub fn u64(&mut self) -> Result<u64> { Ok(u64::from_le_bytes(self.take(8)?.try_into().unwrap())) }
    pub fn f64(&mut self) -> Result<f64> { Ok(f64::from_le_bytes(self.take(8)?.try_into().unwrap())) }
    #[inline]
    pub fn bytes32(&mut self) -> Result<&'a [u8]> { let n = self.u32()? as usize; self.take(n) }
    #[inline]
    pub fn string16(&mut self) -> Result<&'a str> { let n = self.u16()? as usize; utf8(self.take(n)?) }
    /// string32 / text32: at most 1 MiB.
    pub fn string32(&mut self) -> Result<&'a str> {
        let n = self.u32()? as usize;
        if n > 1 << 20 { return Err(Error::invalid(format!("string of {n} bytes is longer than 1 MiB"))); }
        utf8(self.take(n)?)
    }
    /// An element count whose elements take at least `min` bytes each.
    pub fn counted(&mut self, n: usize, min: usize) -> Result<usize> {
        if n.saturating_mul(min) > self.remaining() { return Err(Error::invalid(format!("count {n} cannot fit in the {} bytes left", self.remaining()))); }
        Ok(n)
    }
    pub fn finish(&self) -> Result<()> {
        if self.pos != self.bytes.len() { return Err(Error::invalid(format!("request has {} unread bytes at its end", self.remaining()))); }
        Ok(())
    }
}

fn utf8(b: &[u8]) -> Result<&str> { std::str::from_utf8(b).map_err(|_| Error::invalid("string is not valid UTF-8")) }

/// Builds a response payload.
#[derive(Default)]
pub struct Writer(pub Vec<u8>);

impl Writer {
    pub fn new() -> Self { Self(Vec::new()) }
    pub fn u8(&mut self, v: u8) -> &mut Self { self.0.push(v); self }
    pub fn u16(&mut self, v: u16) -> &mut Self { self.0.extend_from_slice(&v.to_le_bytes()); self }
    pub fn u32(&mut self, v: u32) -> &mut Self { self.0.extend_from_slice(&v.to_le_bytes()); self }
    pub fn u64(&mut self, v: u64) -> &mut Self { self.0.extend_from_slice(&v.to_le_bytes()); self }
    pub fn f64(&mut self, v: f64) -> &mut Self { self.0.extend_from_slice(&v.to_le_bytes()); self }
    pub fn bytes(&mut self, v: &[u8]) -> &mut Self { self.0.extend_from_slice(v); self }
    pub fn bytes32(&mut self, v: &[u8]) -> &mut Self { self.u32(v.len() as u32).bytes(v) }
    pub fn string16(&mut self, v: &str) -> &mut Self { self.u16(v.len() as u16).bytes(v.as_bytes()) }
    pub fn string32(&mut self, v: &str) -> &mut Self { self.u32(v.len() as u32).bytes(v.as_bytes()) }
    pub fn finish(self) -> Vec<u8> { self.0 }
}
