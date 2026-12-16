//! The file interface the engine sees: OPFS sync access handles behind the `sedimentdb_vfs` imports in wasm, memory in tests.

/// An open file, named by a handle the worker registered.
pub type Handle = u32;

/// What the engine needs from storage. Mirrors the wasm imports `sedimentdb_vfs.{size,read,write,flush,truncate}`.
pub trait Vfs {
    fn size(&mut self, handle: Handle) -> Result<u64, VfsError>;
    fn read(&mut self, handle: Handle, at: u64, buf: &mut [u8]) -> Result<usize, VfsError>;
    fn write(&mut self, handle: Handle, at: u64, buf: &[u8]) -> Result<usize, VfsError>;
    fn flush(&mut self, handle: Handle) -> Result<(), VfsError>;
    fn truncate(&mut self, handle: Handle, size: u64) -> Result<(), VfsError>;
}

/// A failed storage call; the worker keeps the underlying error for itself (`takeError`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VfsError;
