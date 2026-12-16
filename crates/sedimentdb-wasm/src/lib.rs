//! sedimentdb-wasm: the module the worker instantiates. It exports `sedimentdb_*` functions and imports
//! `sedimentdb_vfs` (files) and `sedimentdb_scheduler` (clock); everything behind them lives in sedimentdb-engine and
//! sedimentdb-core.

pub mod abi;
pub mod runtime;
pub mod vfs;
