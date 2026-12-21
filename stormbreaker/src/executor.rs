//! The driver port.
//!
//! storm's `Executor` is four methods with a budget of five (its ADR-0005), so
//! driver churn cannot reach the rest of the tree and a test can count round
//! trips by decorating it. This is the same port: two statement methods, and
//! a transaction contract beside it rather than inside it (storm's ADR-0011).
//!
//! The port blocks, as storm's does in Go and as dbio's connections do. Call
//! it from a thread, or from an async task through your runtime's
//! `spawn_blocking`.

use crate::dialect::Dialect;
use crate::error::Result;
use crate::value::{Row, Value};

/// Runs statements. Implemented by every connection pool and transaction.
pub trait Executor: Send + Sync {
    /// The engine this executor speaks. Fixed by the type, never by a value.
    type Dialect: Dialect;

    /// Runs a statement that returns rows.
    fn query(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>>;

    /// Runs a statement and returns the number of rows it affected.
    fn execute(&self, sql: &str, args: &[Value]) -> Result<u64>;
}

/// An executor that can start a transaction.
pub trait Database: Executor {
    type Tx: Transaction<Dialect = Self::Dialect>;

    fn begin(&self) -> Result<Self::Tx>;
}

/// A transaction. Dropping one without committing rolls it back.
pub trait Transaction: Executor + Sized + 'static {
    fn commit(self) -> Result<()>;
    fn rollback(self) -> Result<()>;
}

impl<E: Executor + ?Sized> Executor for &E {
    type Dialect = E::Dialect;

    fn query(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
        (**self).query(sql, args)
    }

    fn execute(&self, sql: &str, args: &[Value]) -> Result<u64> {
        (**self).execute(sql, args)
    }
}
