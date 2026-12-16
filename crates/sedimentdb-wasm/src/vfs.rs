//! The `sedimentdb_vfs` and `sedimentdb_scheduler` imports, wrapped as sedimentdb_core::vfs::Vfs.

#[cfg(target_arch = "wasm32")]
use sedimentdb_core::vfs::{Handle, Vfs, VfsError};

#[cfg(target_arch = "wasm32")]
mod imports {
    #[link(wasm_import_module = "sedimentdb_vfs")]
    unsafe extern "C" {
        pub fn size(handle: u32) -> i64;
        pub fn read(handle: u32, at: i64, ptr: *mut u8, len: u32) -> i32;
        pub fn write(handle: u32, at: i64, ptr: *const u8, len: u32) -> i32;
        pub fn flush(handle: u32) -> i32;
        pub fn truncate(handle: u32, size: i64) -> i32;
    }
    #[link(wasm_import_module = "sedimentdb_scheduler")]
    unsafe extern "C" {
        pub fn now_ms() -> f64;
    }
}

/// Storage through the worker's imports.
pub struct WasmVfs;

#[cfg(target_arch = "wasm32")]
impl Vfs for WasmVfs {
    fn size(&mut self, handle: Handle) -> Result<u64, VfsError> {
        let n = unsafe { imports::size(handle) };
        if n < 0 { Err(VfsError) } else { Ok(n as u64) }
    }
    fn read(&mut self, handle: Handle, at: u64, buf: &mut [u8]) -> Result<usize, VfsError> {
        let n = unsafe { imports::read(handle, at as i64, buf.as_mut_ptr(), buf.len() as u32) };
        if n < 0 { Err(VfsError) } else { Ok(n as usize) }
    }
    fn write(&mut self, handle: Handle, at: u64, buf: &[u8]) -> Result<usize, VfsError> {
        let n = unsafe { imports::write(handle, at as i64, buf.as_ptr(), buf.len() as u32) };
        if n < 0 { Err(VfsError) } else { Ok(n as usize) }
    }
    fn flush(&mut self, handle: Handle) -> Result<(), VfsError> {
        if unsafe { imports::flush(handle) } != 0 { Err(VfsError) } else { Ok(()) }
    }
    fn truncate(&mut self, handle: Handle, size: u64) -> Result<(), VfsError> {
        if unsafe { imports::truncate(handle, size as i64) } != 0 { Err(VfsError) } else { Ok(()) }
    }
}

/// Milliseconds from the worker's clock (`performance.now()`).
#[cfg(target_arch = "wasm32")]
pub fn now_ms() -> f64 { unsafe { imports::now_ms() } }
