//! The exports. Two runtimes per module: role 1 = engine, role 3 = segment builder; any other role gets the export's
//! failure value (0, or 1/2 for calls that return a status).

use std::cell::RefCell;
use sedimentdb_engine::Protocol;

#[derive(Default)]
pub struct Runtime {
    pub protocol: Protocol,
    request: Vec<u8>,
    response: Vec<u8>,
    spans: Vec<u8>,
    request_id: u32,
    status: u16,
}

thread_local! {
    static ENGINE: RefCell<Option<Runtime>> = const { RefCell::new(None) };
    static SEGMENT: RefCell<Option<Runtime>> = const { RefCell::new(None) };
}

/// Run `f` on the role's runtime (created on first use); `None` for an invalid role.
fn with<R>(role: i32, f: impl FnOnce(&mut Runtime) -> R) -> Option<R> {
    let cell = match role { 1 => &ENGINE, 3 => &SEGMENT, _ => return None };
    Some(cell.with(|c| {
        let mut slot = c.borrow_mut();
        f(slot.get_or_insert_with(|| {
            #[allow(unused_mut)] // only wasm32 installs the VFS
            let mut protocol = Protocol::new();
            #[cfg(target_arch = "wasm32")]
            { protocol.vfs = Some(Box::new(crate::vfs::WasmVfs)); }
            Runtime { protocol, ..Runtime::default() }
        }))
    }))
}

const MAX_RESERVE: usize = (128 << 20) + 26;

#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_request_reserve(role: i32, len: i32) -> i32 {
    with(role, |rt| {
        let len = len as u32 as usize;
        if len == 0 || len > MAX_RESERVE { return 0; }
        let grow = len.saturating_sub(rt.request.len());
        if rt.request.try_reserve_exact(grow).is_err() { return 0; }
        rt.request.resize(len, 0);
        rt.request.as_mut_ptr() as i32
    }).unwrap_or(0)
}
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_request_len(role: i32) -> i32 { with(role, |rt| rt.request.len() as i32).unwrap_or(0) }
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_request_capacity(role: i32) -> i32 { with(role, |rt| rt.request.capacity() as i32).unwrap_or(0) }
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_request_release(role: i32) { with(role, |rt| rt.request = Vec::new()); }

#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_response_ptr(role: i32) -> i32 { with(role, |rt| rt.response.as_ptr() as i32).unwrap_or(0) }
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_response_len(role: i32) -> i32 { with(role, |rt| rt.response.len() as i32).unwrap_or(0) }
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_response_capacity(role: i32) -> i32 { with(role, |rt| rt.response.capacity() as i32).unwrap_or(0) }
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_response_status(role: i32) -> i32 { with(role, |rt| rt.status as i32).unwrap_or(-1) }
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_response_request_id(role: i32) -> i32 { with(role, |rt| rt.request_id as i32).unwrap_or(0) }
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_response_release(role: i32) { with(role, |rt| rt.response = Vec::new()); }

#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_dispatch_payload(role: i32, len: i32) -> i32 {
    with(role, |rt| {
        let len = len as u32 as usize;
        if len > rt.request.len() { rt.response.clear(); return 1; }
        let owned_source_build = len > 10 && u16::from_le_bytes([rt.request[8], rt.request[9]]) == sedimentdb_engine::protocol::tag::SOURCE_STORAGE && rt.request[10] == 20;
        let r = rt.protocol.dispatch(&rt.request[..len]);
        rt.request_id = r.request_id;
        rt.status = r.status;
        rt.response = r.bytes;
        if owned_source_build { rt.request = Vec::new(); }
        0
    }).unwrap_or(1)
}

#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_schema(role: i32, op: i32, len: i32) -> i32 {
    with(role, |rt| {
        let len = len as u32 as usize;
        if len > rt.request.len() { rt.response.clear(); return 1; }
        let input = rt.request[..len].to_vec();
        match rt.protocol.schema(op as u32, &input) {
            Ok(out) => { rt.response = out; 0 }
            Err(e) => { rt.response.clear(); rt.response.extend_from_slice(e.text.as_bytes()); e.status as i32 }
        }
    }).unwrap_or(2)
}

#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_catalog_version(role: i32) -> i32 { with(role, |rt| rt.protocol.catalog_version() as i32).unwrap_or(0) }
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_set_open_transaction_limit(role: i32, limit: i32) -> i32 {
    with(role, |rt| rt.protocol.set_open_transaction_limit(limit as u32) as i32).unwrap_or(0)
}

impl Runtime {
    /// Put a direct export's result in the response buffer and return its status.
    fn answer(&mut self, r: Result<Vec<u8>, sedimentdb_core::error::Error>) -> i32 {
        match r {
            Ok(bytes) => { self.response = bytes; 0 }
            Err(e) => { self.response.clear(); self.response.extend_from_slice(e.text.as_bytes()); e.status as i32 }
        }
    }
}

// ---- direct write calls (no request framing) ----
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_prepare_write(role: i32, payload_len: i32, frame_len: i32, commit_seq: i64, first_version_id: i32, txn: i32) -> i32 {
    with(role, |rt| {
        let len = payload_len as u32 as usize;
        if len > rt.request.len() { rt.response.clear(); return 1; }
        let payload = std::mem::take(&mut rt.request);
        let r = rt.protocol.prepare_write(&payload[..len], frame_len as u32, commit_seq as u64, first_version_id as u32, txn as u32);
        rt.answer(r)
    }).unwrap_or(2)
}
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_commit_write(role: i32, commit_seq: i64) -> i32 { with(role, |rt| rt.protocol.commit_write(commit_seq as u64) as i32).unwrap_or(0) }
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_commit_frame_bytes(role: i32, txn: i32) -> i32 { with(role, |rt| rt.protocol.commit_frame_bytes(txn as u32) as i32).unwrap_or(0) }
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_take_commit_frame(role: i32) -> i32 { with(role, |rt| { let r = rt.protocol.take_commit_frame(); rt.answer(r) }).unwrap_or(2) }
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_apply_commit(role: i32, commit_seq: i64) -> i32 { with(role, |rt| { let r = rt.protocol.apply_commit(commit_seq as u64); rt.answer(r) }).unwrap_or(2) }
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_needs_segment(role: i32) -> i32 { with(role, |rt| rt.protocol.needs_segment() as i32).unwrap_or(0) }
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_needs_segment_before_write(role: i32, frame_bytes: i32, source_bytes: i32) -> i32 {
    with(role, |rt| rt.protocol.needs_segment_before_sources(frame_bytes as u32, source_bytes as u32 as u64) as i32).unwrap_or(0)
}
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_needs_segment_before_frame(role: i32, payload_len: i32, frame_len: i32) -> i32 {
    // The payload must be in the request buffer; only the frame length decides the answer.
    with(role, |rt| (payload_len as u32 as usize <= rt.request.len() && rt.protocol.needs_segment_before_sources(frame_len as u32, 0)) as i32).unwrap_or(0)
}
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_needs_segment_before_commit_part(role: i32) -> i32 { with(role, |rt| rt.protocol.needs_segment_before_commit_part() as i32).unwrap_or(0) }

// ---- spans ----
// ponytail: the engine records no spans, so every take answers an empty list; the worker only uses them for traces.
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_take_spans(role: i32) -> i32 { with(role, |rt| { rt.spans.clear(); 0 }).unwrap_or(0) }
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_take_transaction_spans(role: i32, _txn: i32) -> i32 { with(role, |rt| { rt.spans.clear(); 0 }).unwrap_or(0) }
#[unsafe(no_mangle)]
pub extern "C" fn sedimentdb_spans_ptr(role: i32) -> i32 { with(role, |rt| rt.spans.as_ptr() as i32).unwrap_or(0) }
