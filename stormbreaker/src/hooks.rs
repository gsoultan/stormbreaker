//! Statement hooks: storm's `hooks.Wrap`. [`Hooked`] decorates an executor
//! and calls [`StatementHooks`] around every statement it sends — the one
//! place that sees every query, whichever model issued it, for logging,
//! tracing and metrics.
//!
//! ```no_run
//! use std::sync::Arc;
//! use stormbreaker::hooks::{Hooked, Outcome, Statement, StatementHooks};
//!
//! struct Log;
//! impl StatementHooks for Log {
//!     fn after(&self, s: &Statement<'_>, o: &Outcome) {
//!         eprintln!("{:?} {} took {:?} rows={:?} err={:?}", s.kind, s.sql, o.duration, o.rows, o.error);
//!     }
//! }
//!
//! # fn f(db: stormbreaker::driver::sqlite::SqliteDb) {
//! let db = Hooked::new(db, Arc::new(Log));
//! # }
//! ```
//!
//! Lifecycle hooks — code that runs around one model's writes and reads —
//! are [`crate::Hooks`].

use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::error::Result;
use crate::executor::{Database, Executor, Transaction};
use crate::value::{Row, Value};

/// Which port method a statement went through.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Query,
    Execute,
    /// A bulk load through `copy_from`. The statement's `sql` describes it
    /// (`COPY "t" ("a", "b")`); `args` is empty, as the rows can be many.
    Copy,
}

/// A statement about to be sent.
///
/// `args` are the bound values. Logging them logs whatever the caller bound,
/// which can be a password or a token: keep them at debug level or leave
/// them out.
#[derive(Debug)]
pub struct Statement<'a> {
    pub kind: Kind,
    pub sql: &'a str,
    pub args: &'a [Value],
}

/// How a statement ended.
#[derive(Debug)]
pub struct Outcome {
    pub duration: Duration,
    /// Rows returned by a query, or affected by an execute.
    pub rows: Option<u64>,
    /// The error's text, if it failed.
    pub error: Option<String>,
}

/// Callbacks around every statement. Both have no-op defaults.
pub trait StatementHooks: Send + Sync + 'static {
    /// Runs before the statement is sent. An error stops it: nothing is
    /// sent, `after` is not called, and the error is returned to the caller
    /// as it is — which makes `before` a guard as well as an observer
    /// (refusing writes on a read replica, say).
    fn before(&self, _s: &Statement<'_>) -> Result<()> {
        Ok(())
    }

    /// Runs once the statement has finished.
    fn after(&self, _s: &Statement<'_>, _o: &Outcome) {}
}

/// An executor with statement hooks installed. A `Hooked` database hands
/// out `Hooked` transactions, so statements in a transaction are seen too.
pub struct Hooked<E> {
    inner: E,
    hooks: Arc<dyn StatementHooks>,
}

impl<E> Hooked<E> {
    pub fn new(inner: E, hooks: Arc<dyn StatementHooks>) -> Self {
        Hooked { inner, hooks }
    }

    /// The executor underneath.
    pub fn inner(&self) -> &E {
        &self.inner
    }
}

impl<E: Clone> Clone for Hooked<E> {
    fn clone(&self) -> Self {
        Hooked {
            inner: self.inner.clone(),
            hooks: self.hooks.clone(),
        }
    }
}

impl<E> std::fmt::Debug for Hooked<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Hooked(..)")
    }
}

fn around<T>(
    hooks: &dyn StatementHooks,
    s: Statement<'_>,
    count: impl Fn(&T) -> u64,
    run: impl FnOnce() -> Result<T>,
) -> Result<T> {
    hooks.before(&s)?;
    let start = Instant::now();
    let r = run();
    let o = Outcome {
        duration: start.elapsed(),
        rows: r.as_ref().ok().map(&count),
        error: r.as_ref().err().map(|e| e.to_string()),
    };
    hooks.after(&s, &o);
    r
}

impl<E: Executor> Executor for Hooked<E> {
    type Dialect = E::Dialect;

    fn query(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
        around(
            &*self.hooks,
            Statement {
                kind: Kind::Query,
                sql,
                args,
            },
            |rows: &Vec<Row>| rows.len() as u64,
            || self.inner.query(sql, args),
        )
    }

    fn execute(&self, sql: &str, args: &[Value]) -> Result<u64> {
        around(
            &*self.hooks,
            Statement {
                kind: Kind::Execute,
                sql,
                args,
            },
            |n: &u64| *n,
            || self.inner.execute(sql, args),
        )
    }

    fn insert_keys(&self, sql: &str, args: &[Value], rows: usize) -> Result<Vec<Value>> {
        around(
            &*self.hooks,
            Statement {
                kind: Kind::Query,
                sql,
                args,
            },
            |keys: &Vec<Value>| keys.len() as u64,
            || self.inner.insert_keys(sql, args, rows),
        )
    }

    fn copy_from(&self, table: &str, columns: &[&str], rows: &[Vec<Value>]) -> Result<u64> {
        let mut sql = String::from("COPY ");
        <E::Dialect as crate::dialect::Dialect>::quote(&mut sql, table);
        sql.push_str(" (");
        for (i, c) in columns.iter().enumerate() {
            if i > 0 {
                sql.push_str(", ");
            }
            <E::Dialect as crate::dialect::Dialect>::quote(&mut sql, c);
        }
        sql.push(')');
        around(
            &*self.hooks,
            Statement {
                kind: Kind::Copy,
                sql: &sql,
                args: &[],
            },
            |n: &u64| *n,
            || self.inner.copy_from(table, columns, rows),
        )
    }
}

impl<E: Database> Database for Hooked<E> {
    type Tx = Hooked<E::Tx>;

    fn begin(&self) -> Result<Self::Tx> {
        Ok(Hooked {
            inner: self.inner.begin()?,
            hooks: self.hooks.clone(),
        })
    }
}

impl<T: Transaction> Transaction for Hooked<T> {
    fn commit(self) -> Result<()> {
        self.inner.commit()
    }

    fn rollback(self) -> Result<()> {
        self.inner.rollback()
    }
}
