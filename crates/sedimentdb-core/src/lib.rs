//! sedimentdb-core: documents, the hot index, segment files, queries and aggregates. No I/O of its own: files come
//! through the `vfs::Vfs` trait.

pub mod aggregate;
pub mod analyzer;
pub mod catalog;
pub mod error;
pub mod hot;
pub mod mutation;
pub mod query;
pub mod segment;
pub mod value;
pub mod vfs;
pub mod wire;
