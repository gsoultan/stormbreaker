//! The driver port.
//!
//! storm's `Executor` is four methods with a budget of five (its ADR-0005), so
//! driver churn cannot reach the rest of the tree and a test can count round
//! trips by decorating it. This is the same port, at five: `query`, its
//! streaming form `query_each`, `execute`, a bulk load and `insert_keys`,
//! with a transaction contract beside it rather than inside it (storm's
//! ADR-0011). Only `query` and `execute` are required; a decorator that
//! implements just those still sees every statement.
//!
//! The port blocks, as storm's does in Go and as dbio's blocking connections
//! do. Call it from a thread, or from an async task through your runtime's
//! `spawn_blocking`; on dbio's kinetio runtime, use the async port in
//! [`aio`](crate::aio) instead.

use crate::dialect::Dialect;
use crate::error::Result;
use crate::value::{Row, Value};

/// Runs statements. Implemented by every connection pool and transaction.
pub trait Executor: Send + Sync {
    /// The engine this executor speaks. Fixed by the type, never by a value.
    type Dialect: Dialect;

    /// Runs a statement that returns rows.
    fn query(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>>;

    /// Runs a statement that returns rows and hands each row's values to
    /// `f` in column order, without collecting the row first: the path
    /// `Query::all` takes, so a scan allocates nothing per row beyond what
    /// the values themselves hold. The default goes through
    /// [`query`](Self::query), so a decorator that only implements `query`
    /// still sees every statement.
    fn query_each(&self, sql: &str, args: &[Value], f: &mut RowFn<'_>) -> Result<()> {
        for row in self.query(sql, args)? {
            f(&mut row.into_iter().map(Ok))?;
        }
        Ok(())
    }

    /// Runs a statement and returns the number of rows it affected.
    fn execute(&self, sql: &str, args: &[Value]) -> Result<u64>;

    /// Loads rows into `table`'s `columns` in bulk and returns how many
    /// were loaded: storm's `CopyFrom`. PostgreSQL uses binary `COPY`; the
    /// default sends multi-row INSERTs, as many rows per statement as the
    /// parameter limit allows. Each row holds one value per column.
    fn copy_from(&self, table: &str, columns: &[&str], rows: &[Vec<Value>]) -> Result<u64> {
        copy_by_insert::<Self>(self, table, columns, rows)
    }

    /// Runs an INSERT of `rows` rows and returns the keys the table
    /// generated for the rows it wrote, in row order. Where the dialect has
    /// `RETURNING` the statement carries it and this is a query; MySQL
    /// reads the connection's last insert id instead.
    fn insert_keys(&self, sql: &str, args: &[Value], rows: usize) -> Result<Vec<Value>> {
        let _ = rows;
        Ok(self
            .query(sql, args)?
            .into_iter()
            .filter_map(|r| r.into_iter().next())
            .collect())
    }
}

/// What [`Executor::query_each`] calls once per row: the row's values, in
/// column order, each one read from the wire as it is taken.
pub type RowFn<'a> = dyn FnMut(&mut dyn Iterator<Item = Result<Value>>) -> Result<()> + 'a;

/// The most bind parameters one statement may carry on any engine
/// stormbreaker targets (SQLite's default is 32766, PostgreSQL's 65535).
pub(crate) const MAX_PARAMS: usize = 32_000;

/// [`Executor::copy_from`] as multi-row INSERTs.
pub fn copy_by_insert<E: Executor + ?Sized>(db: &E, table: &str, columns: &[&str], rows: &[Vec<Value>]) -> Result<u64> {
    if columns.is_empty() || rows.is_empty() {
        return Ok(0);
    }
    if let Some(bad) = rows.iter().find(|r| r.len() != columns.len()) {
        return Err(crate::Error::Unsupported(format!(
            "copy_from row has {} values for {} columns",
            bad.len(),
            columns.len()
        )));
    }
    let per = (MAX_PARAMS / columns.len()).clamp(1, 1000);
    let mut n = 0;
    for chunk in rows.chunks(per) {
        let mut s = String::from("INSERT INTO ");
        E::Dialect::quote(&mut s, table);
        s.push_str(" (");
        for (i, c) in columns.iter().enumerate() {
            if i > 0 {
                s.push_str(", ");
            }
            E::Dialect::quote(&mut s, c);
        }
        s.push_str(") VALUES ");
        let mut p = 0;
        for (r, _) in chunk.iter().enumerate() {
            if r > 0 {
                s.push_str(", ");
            }
            s.push('(');
            for i in 0..columns.len() {
                if i > 0 {
                    s.push_str(", ");
                }
                p += 1;
                E::Dialect::placeholder(&mut s, p);
            }
            s.push(')');
        }
        let args: Vec<Value> = chunk.iter().flatten().cloned().collect();
        n += db.execute(&s, &args)?;
    }
    Ok(n)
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

    fn query_each(&self, sql: &str, args: &[Value], f: &mut RowFn<'_>) -> Result<()> {
        (**self).query_each(sql, args, f)
    }

    fn execute(&self, sql: &str, args: &[Value]) -> Result<u64> {
        (**self).execute(sql, args)
    }

    fn copy_from(&self, table: &str, columns: &[&str], rows: &[Vec<Value>]) -> Result<u64> {
        (**self).copy_from(table, columns, rows)
    }

    fn insert_keys(&self, sql: &str, args: &[Value], rows: usize) -> Result<Vec<Value>> {
        (**self).insert_keys(sql, args, rows)
    }
}
