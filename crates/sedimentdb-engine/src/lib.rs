//! sedimentdb-engine: the request protocol between the worker and the engine. `Protocol` is one engine instance; the
//! wasm crate owns one per role (engine, segment builder) and moves bytes in and out of it.

pub mod compaction;
pub mod manifest;
pub mod select;
pub mod get;
pub mod protocol;
pub mod recovery;
pub mod segment;
pub mod sources;
pub mod read;
pub mod transaction;
pub use protocol::Protocol;
