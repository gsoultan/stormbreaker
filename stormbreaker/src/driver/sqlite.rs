//! SQLite, through rusqlite's bundled libsqlite3: no server and no system
//! library. dbio has no SQLite driver, so this adapter is the one driver
//! outside it, as SQLite is outside caduceus in storm.

use std::path::PathBuf;
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::Duration;

use rusqlite::types::{Assign, ValueRef};
use rusqlite::{Connection, OpenFlags};

use crate::dialect::Sqlite;
use crate::error::{ConstraintKind, Error, Result};
use crate::value::{Row, Value};

/// How long a connection waits on another's write lock before failing.
const BUSY_TIMEOUT: Duration = Duration::from_secs(5);

enum Target {
    File(PathBuf),
    Memory,
}

struct Inner {
    target: Target,
    max: usize,
    state: Mutex<State>,
    freed: Condvar,
}

struct State {
    idle: Vec<Connection>,
    open: usize,
}

/// A small pool of connections to one database file, or the single
/// connection that holds a private in-memory database.
#[derive(Clone)]
pub struct SqliteDb {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for SqliteDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SqliteDb(..)")
    }
}

impl SqliteDb {
    /// Opens (creating if need be) the database file at `path`, with
    /// foreign keys enforced. `sqlite://` URLs are accepted too, so
    /// `sqlite://app.db?mode=rwc` opens `app.db`.
    pub fn connect(path: &str) -> Result<Self> {
        let path = path.strip_prefix("sqlite://").unwrap_or(path);
        let path = path.split('?').next().unwrap_or(path);
        if path.is_empty() || path == ":memory:" {
            return Self::memory();
        }
        Self::open(Target::File(PathBuf::from(path)), 8)
    }

    /// A private in-memory database. It lives on one connection, which the
    /// pool keeps open for as long as the `SqliteDb` lives; a transaction
    /// holds it, so other calls wait until the transaction ends.
    pub fn memory() -> Result<Self> {
        Self::open(Target::Memory, 1)
    }

    fn open(target: Target, max: usize) -> Result<Self> {
        let inner = Arc::new(Inner {
            target,
            max,
            state: Mutex::new(State {
                idle: Vec::new(),
                open: 0,
            }),
            freed: Condvar::new(),
        });
        let db = SqliteDb { inner };
        // Open the first connection now, so a bad path fails here.
        let c = db.inner.acquire()?;
        db.inner.release(c);
        Ok(db)
    }
}

impl Inner {
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn acquire(&self) -> Result<Connection> {
        let mut st = self.lock();
        loop {
            if let Some(c) = st.idle.pop() {
                return Ok(c);
            }
            if st.open < self.max {
                st.open += 1;
                drop(st);
                return self.connect().inspect_err(|_| self.lock().open -= 1);
            }
            st = self.freed.wait(st).unwrap_or_else(|e| e.into_inner());
        }
    }

    fn release(&self, c: Connection) {
        if c.is_autocommit() {
            self.lock().idle.push(c);
        } else {
            // Left mid-transaction: close it rather than lend it out. An
            // in-memory database dies with its connection, so roll back
            // instead.
            let _ = c.execute_batch("ROLLBACK");
            if c.is_autocommit() {
                self.lock().idle.push(c);
            } else {
                self.lock().open -= 1;
            }
        }
        self.freed.notify_one();
    }

    fn connect(&self) -> Result<Connection> {
        let c = match &self.target {
            Target::File(p) => Connection::open_with_flags(
                p,
                OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_CREATE | OpenFlags::SQLITE_OPEN_NO_MUTEX,
            ),
            Target::Memory => Connection::open_in_memory(),
        }
        .map_err(map_err)?;
        c.busy_timeout(BUSY_TIMEOUT).map_err(map_err)?;
        c.execute_batch("PRAGMA foreign_keys = ON").map_err(map_err)?;
        Ok(c)
    }
}

/// A connection lent by the pool, returned when dropped.
struct Lent<'p> {
    inner: &'p Inner,
    conn: Option<Connection>,
}

impl Drop for Lent<'_> {
    fn drop(&mut self) {
        if let Some(c) = self.conn.take() {
            self.inner.release(c);
        }
    }
}

impl SqliteDb {
    fn lend(&self) -> Result<Lent<'_>> {
        Ok(Lent {
            inner: &self.inner,
            conn: Some(self.inner.acquire()?),
        })
    }
}

impl crate::Executor for SqliteDb {
    type Dialect = Sqlite;

    fn query(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
        let lent = self.lend()?;
        query(lent.conn.as_ref().ok_or_else(ended)?, sql, args)
    }

    fn query_each(&self, sql: &str, args: &[Value], f: &mut crate::RowFn<'_>) -> Result<()> {
        let lent = self.lend()?;
        query_each(lent.conn.as_ref().ok_or_else(ended)?, sql, args, f)
    }

    fn execute(&self, sql: &str, args: &[Value]) -> Result<u64> {
        let lent = self.lend()?;
        execute(lent.conn.as_ref().ok_or_else(ended)?, sql, args)
    }
}

impl crate::Database for SqliteDb {
    type Tx = SqliteTx;

    fn begin(&self) -> Result<SqliteTx> {
        let c = self.inner.acquire()?;
        if let Err(e) = c.execute_batch("BEGIN") {
            self.inner.release(c);
            return Err(map_err(e));
        }
        Ok(SqliteTx {
            pool: self.inner.clone(),
            conn: Mutex::new(Some(c)),
        })
    }
}

/// A transaction on one connection. Dropped without
/// [`commit`](crate::Transaction::commit), it rolls back.
pub struct SqliteTx {
    pool: Arc<Inner>,
    // `Some` until the transaction ends.
    conn: Mutex<Option<Connection>>,
}

impl std::fmt::Debug for SqliteTx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SqliteTx(..)")
    }
}

impl SqliteTx {
    fn lock(&self) -> MutexGuard<'_, Option<Connection>> {
        self.conn.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn finish(&self, sql: &str) -> Result<()> {
        let c = self.lock().take().ok_or_else(ended)?;
        let r = c.execute_batch(sql).map_err(map_err);
        self.pool.release(c);
        r
    }
}

impl crate::Executor for SqliteTx {
    type Dialect = Sqlite;

    fn query(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
        let g = self.lock();
        query(g.as_ref().ok_or_else(ended)?, sql, args)
    }

    fn query_each(&self, sql: &str, args: &[Value], f: &mut crate::RowFn<'_>) -> Result<()> {
        let g = self.lock();
        query_each(g.as_ref().ok_or_else(ended)?, sql, args, f)
    }

    fn execute(&self, sql: &str, args: &[Value]) -> Result<u64> {
        let g = self.lock();
        execute(g.as_ref().ok_or_else(ended)?, sql, args)
    }
}

impl crate::Transaction for SqliteTx {
    fn commit(self) -> Result<()> {
        self.finish("COMMIT")
    }

    fn rollback(self) -> Result<()> {
        self.finish("ROLLBACK")
    }
}

impl Drop for SqliteTx {
    fn drop(&mut self) {
        if let Some(c) = self.lock().take() {
            // `release` rolls back a connection left mid-transaction.
            self.pool.release(c);
        }
    }
}

fn ended() -> Error {
    Error::Unsupported("the transaction has already ended".into())
}

fn query(c: &Connection, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
    let mut out = Vec::new();
    query_each(c, sql, args, &mut |vals| {
        out.push(vals.collect::<Result<Row>>()?);
        Ok(())
    })?;
    Ok(out)
}

/// [`query`], handing each row to `f` as it is stepped instead of collecting.
fn query_each(c: &Connection, sql: &str, args: &[Value], f: &mut crate::RowFn<'_>) -> Result<()> {
    let mut st = c.prepare_cached(sql).map_err(map_err)?;
    let n = st.column_count();
    let mut rows = st
        .query(rusqlite::params_from_iter(args.iter().map(Arg)))
        .map_err(map_err)?;
    while let Some(r) = rows.next().map_err(map_err)? {
        f(&mut (0..n).map(|i| read_col(r, i)))?;
    }
    Ok(())
}

/// Column `i` of `r`, typed by the value's storage class, read from the
/// value itself: SQLite's declared types are only affinities.
fn read_col(r: &rusqlite::Row<'_>, i: usize) -> Result<Value> {
    Ok(match r.get_ref(i).map_err(map_err)? {
        ValueRef::Null => Value::Null(crate::schema::ColumnType::Text),
        ValueRef::Integer(n) => Value::I64(n),
        ValueRef::Real(f) => Value::F64(f),
        ValueRef::Text(t) => Value::Text(String::from_utf8_lossy(t).into_owned()),
        ValueRef::Blob(b) => Value::Bytes(b.to_vec()),
    })
}

fn execute(c: &Connection, sql: &str, args: &[Value]) -> Result<u64> {
    let mut st = c.prepare_cached(sql).map_err(map_err)?;
    // A statement that returns rows (`PRAGMA`, `RETURNING`) is stepped
    // through; `execute` refuses those.
    if st.column_count() > 0 {
        let mut rows = st
            .query(rusqlite::params_from_iter(args.iter().map(Arg)))
            .map_err(map_err)?;
        while rows.next().map_err(map_err)?.is_some() {}
        drop(rows);
        return Ok(c.changes());
    }
    let n = st
        .execute(rusqlite::params_from_iter(args.iter().map(Arg)))
        .map_err(map_err)?;
    Ok(n as u64)
}

/// The form `CURRENT_TIMESTAMP` writes, with fractional seconds when there
/// are any, so text comparison orders instants correctly.
const TS_FORMAT: &str = "%Y-%m-%d %H:%M:%S%.f";

struct Arg<'a>(&'a Value);

impl rusqlite::ToSql for Arg<'_> {
    fn to_sql(&self, a: Assign) -> rusqlite::Result<()> {
        use rusqlite::types::Value as V;
        let owned = match self.0 {
            Value::Null(_) => V::Null,
            Value::Bool(b) => V::Integer((*b).into()),
            Value::I16(n) => V::Integer((*n).into()),
            Value::I32(n) => V::Integer((*n).into()),
            Value::I64(n) => V::Integer(*n),
            Value::F32(f) => V::Real((*f).into()),
            Value::F64(f) => V::Real(*f),
            Value::Text(s) => return ValueRef::Text(s.as_bytes()).to_sql(a),
            Value::Bytes(b) => return ValueRef::Blob(b).to_sql(a),
            // SQLite has no such types: each is stored as text that sorts
            // and compares the way the value does.
            Value::Uuid(u) => V::Text(u.to_string()),
            Value::Timestamp(t) => V::Text(t.naive_utc().format(TS_FORMAT).to_string()),
            Value::DateTime(t) => V::Text(t.format(TS_FORMAT).to_string()),
            Value::Date(d) => V::Text(d.format("%Y-%m-%d").to_string()),
            Value::Json(j) => V::Text(j.to_string()),
            Value::Decimal(d) => V::Text(d.to_string()),
            Value::Array(_, items) => V::Text(Value::array_json(items).to_string()),
        };
        owned.into_sql(a)
    }
}

/// Turns a rusqlite error into the crate's, lifting constraint violations
/// into [`Error::Constraint`].
fn map_err(e: rusqlite::Error) -> Error {
    if let rusqlite::Error::SqliteFailure(f, msg) = &e {
        use rusqlite::ffi;
        let kind = match f.extended_code.get() {
            ffi::SQLITE_CONSTRAINT_UNIQUE | ffi::SQLITE_CONSTRAINT_PRIMARYKEY => Some(ConstraintKind::Unique),
            ffi::SQLITE_CONSTRAINT_FOREIGNKEY => Some(ConstraintKind::ForeignKey),
            ffi::SQLITE_CONSTRAINT_NOTNULL => Some(ConstraintKind::NotNull),
            ffi::SQLITE_CONSTRAINT_CHECK => Some(ConstraintKind::Check),
            _ => None,
        };
        if let Some(kind) = kind {
            let message = msg.clone().unwrap_or_else(|| e.to_string());
            return super::constraint(kind, None, message);
        }
    }
    Error::Driver(Box::new(e))
}
