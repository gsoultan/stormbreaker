//! Errors. One enum for the whole crate, so a caller matches once.

use std::fmt;

/// The crate's result type.
pub type Result<T, E = Error> = std::result::Result<T, E>;

/// Everything stormbreaker can fail with.
#[derive(Debug)]
#[non_exhaustive]
pub enum Error {
    /// The driver reported an error. Constraint violations arrive as
    /// [`Error::Constraint`] instead, so a handler is written once for every
    /// dialect.
    Driver(Box<dyn std::error::Error + Send + Sync>),
    /// A unique, foreign key, not-null or check constraint was violated.
    Constraint(ConstraintError),
    /// A value read from the database did not fit the field it was read into.
    Decode(DecodeError),
    /// A query that must return a row returned none.
    NotFound,
    /// A migration plan held destructive steps that were not allowed.
    /// Nothing was applied.
    Destructive(crate::migrate::DestructiveError),
    /// The request cannot be expressed on this dialect.
    Unsupported(String),
    /// A shard key resolved to no shard: a key missing from a lookup
    /// table, or a locator built for another shard count.
    NoShard(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Driver(e) => write!(f, "stormbreaker: driver: {e}"),
            Error::Constraint(e) => write!(f, "{e}"),
            Error::Decode(e) => write!(f, "{e}"),
            Error::NotFound => f.write_str("stormbreaker: no rows"),
            Error::Destructive(e) => write!(f, "{e}"),
            Error::Unsupported(s) => write!(f, "stormbreaker: unsupported: {s}"),
            Error::NoShard(s) => write!(f, "stormbreaker/shard: no shard for this key: {s}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Error::Driver(e) => Some(e.as_ref()),
            _ => None,
        }
    }
}

impl From<DecodeError> for Error {
    fn from(e: DecodeError) -> Self {
        Error::Decode(e)
    }
}

/// The kind of constraint a write violated.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConstraintKind {
    Unique,
    ForeignKey,
    NotNull,
    Check,
}

/// A constraint violation, the same shape whichever engine reported it.
#[derive(Debug, Clone)]
pub struct ConstraintError {
    pub kind: ConstraintKind,
    /// The constraint's name when the engine reports one.
    pub constraint: Option<String>,
    /// The engine's own message.
    pub message: String,
}

impl fmt::Display for ConstraintError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "stormbreaker: {:?} constraint violated", self.kind)?;
        if let Some(c) = &self.constraint {
            write!(f, " ({c})")?;
        }
        write!(f, ": {}", self.message)
    }
}

/// A database value that did not fit the Rust type it was read into.
#[derive(Debug, Clone)]
pub struct DecodeError {
    pub column: Option<&'static str>,
    pub expected: &'static str,
    pub found: String,
}

impl fmt::Display for DecodeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "stormbreaker: decode")?;
        if let Some(c) = self.column {
            write!(f, " column {c}")?;
        }
        write!(f, ": expected {}, found {}", self.expected, self.found)
    }
}

impl DecodeError {
    pub(crate) fn new(expected: &'static str, found: &crate::Value) -> Self {
        DecodeError {
            column: None,
            expected,
            found: found.kind_name().to_string(),
        }
    }

    /// Names the column the value came from.
    pub fn in_column(mut self, column: &'static str) -> Self {
        self.column = Some(column);
        self
    }
}
