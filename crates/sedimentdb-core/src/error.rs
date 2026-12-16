//! Engine errors: a status the worker maps to an error code, and a message for people.

pub type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Error {
    pub status: u16,
    pub text: String,
}

/// Bit 15 of a status: the transaction ended.
pub const TRANSACTION_ENDED: u16 = 0x8000;

/// Status numbers are the contract with the worker; messages are free text. 5 is unused.
pub mod status {
    pub const INVALID: u16 = 1;
    pub const UNSUPPORTED: u16 = 2;
    pub const CAPACITY: u16 = 3;
    pub const CORRUPTION: u16 = 4;
    pub const ENGINE_CAPACITY: u16 = 6;
    pub const CONFLICT: u16 = 7;
    pub const SCHEMA_CHANGED: u16 = 8;
    pub const TRANSACTION_COMPLETE: u16 = 9;
    pub const TOO_MANY_TRANSACTIONS: u16 = 10;
    pub const LIMIT: u16 = 11;
    pub const NEEDS_FREEZE: u16 = 12;
    pub const INDEX_NOT_FOUND: u16 = 13;
}

impl Error {
    pub fn new(status: u16, text: impl Into<String>) -> Self { Self { status, text: text.into() } }
    pub fn invalid(text: impl Into<String>) -> Self { Self::new(status::INVALID, text) }
    pub fn unsupported(text: impl Into<String>) -> Self { Self::new(status::UNSUPPORTED, text) }
    pub fn corruption(text: impl Into<String>) -> Self { Self::new(status::CORRUPTION, text) }
    pub fn limit(text: impl Into<String>) -> Self { Self::new(status::LIMIT, text) }
    pub fn index_not_found(name: &str) -> Self { Self::new(status::INDEX_NOT_FOUND, format!("no index named {name:?}")) }
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(f, "{} (status {})", self.text, self.status) }
}
