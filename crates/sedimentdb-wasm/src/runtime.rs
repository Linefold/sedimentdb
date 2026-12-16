//! Panic text and allocator accounting, read by the worker when a call traps.

use std::alloc::{GlobalAlloc, Layout, System};
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

/// The system allocator, counting live and peak bytes for `sedimentdb_allocator_{live,peak}_bytes`.
pub struct TrackingAllocator;
static LIVE: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);

unsafe impl GlobalAlloc for TrackingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let p = unsafe { System.alloc(layout) };
        if !p.is_null() { let live = LIVE.fetch_add(layout.size(), Relaxed) + layout.size(); PEAK.fetch_max(live, Relaxed); }
        p
    }
    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) { unsafe { System.dealloc(ptr, layout) }; LIVE.fetch_sub(layout.size(), Relaxed); }
}

#[cfg(target_arch = "wasm32")]
#[global_allocator]
static ALLOCATOR: TrackingAllocator = TrackingAllocator;

#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_allocator_live_bytes() -> i32 { LIVE.load(Relaxed) as i32 }
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_allocator_peak_bytes() -> i32 { PEAK.load(Relaxed) as i32 }

const PANIC_CAP: usize = 1024;
struct PanicText(std::cell::UnsafeCell<[u8; PANIC_CAP]>);
// Safety: wasm32 is single-threaded; only the panic hook writes it.
unsafe impl Sync for PanicText {}
static PANIC_TEXT: PanicText = PanicText(std::cell::UnsafeCell::new([0; PANIC_CAP]));
static PANIC_LEN: AtomicUsize = AtomicUsize::new(0);
static HOOKED: AtomicUsize = AtomicUsize::new(0);

#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_install_panic_hook() {
    if HOOKED.swap(1, Relaxed) == 1 { return; }
    std::panic::set_hook(Box::new(|info| {
        let text = info.to_string();
        let n = text.len().min(PANIC_CAP);
        unsafe { (&mut *PANIC_TEXT.0.get())[..n].copy_from_slice(&text.as_bytes()[..n]) };
        PANIC_LEN.store(n, Relaxed);
    }));
}
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_panic_message_ptr() -> i32 { PANIC_TEXT.0.get() as i32 }
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_panic_message_len() -> i32 { PANIC_LEN.load(Relaxed) as i32 }
