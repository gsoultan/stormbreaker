//! The driver port.
//!
//! storm's `Executor` is four methods with a budget of five (its ADR-0005), so
//! driver churn cannot reach the rest of the tree and a test can count round
//! trips by decorating it. This is the same port: two statement methods, and
//! a transaction contract beside it rather than inside it (storm's ADR-0011).

use std::future::Future;
use std::pin::Pin;

use crate::dialect::Dialect;
use crate::error::Result;
use crate::value::{Row, Value};

/// A boxed, sendable future: the port is object-safe so it can be decorated.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Runs statements. Implemented by every connection, pool and transaction.
pub trait Executor: Send + Sync {
    /// The engine this executor speaks. Fixed by the type, never by a value.
    type Dialect: Dialect;

    /// Runs a statement that returns rows.
    fn query<'a>(&'a self, sql: &'a str, args: &'a [Value]) -> BoxFuture<'a, Result<Vec<Row>>>;

    /// Runs a statement and returns the number of rows it affected.
    fn execute<'a>(&'a self, sql: &'a str, args: &'a [Value]) -> BoxFuture<'a, Result<u64>>;
}

/// An executor that can start a transaction.
pub trait Database: Executor {
    type Tx: Transaction<Dialect = Self::Dialect>;

    fn begin(&self) -> BoxFuture<'_, Result<Self::Tx>>;
}

/// A transaction. Dropping one without committing rolls it back.
pub trait Transaction: Executor + Sized + 'static {
    fn commit(self) -> BoxFuture<'static, Result<()>>;
    fn rollback(self) -> BoxFuture<'static, Result<()>>;
}

impl<E: Executor + ?Sized> Executor for &E {
    type Dialect = E::Dialect;

    fn query<'a>(&'a self, sql: &'a str, args: &'a [Value]) -> BoxFuture<'a, Result<Vec<Row>>> {
        (**self).query(sql, args)
    }

    fn execute<'a>(&'a self, sql: &'a str, args: &'a [Value]) -> BoxFuture<'a, Result<u64>> {
        (**self).execute(sql, args)
    }
}
