//! MySQL and MariaDB, through dbio-mysql: a driver written from the protocol
//! up, with statements prepared once and cached by their SQL text.
//!
//! Timestamps are written and read as UTC: `Timestamp` columns are
//! `DATETIME(6)`, which MySQL never shifts by the session's time zone, and
//! soft delete stamps `UTC_TIMESTAMP(6)`.

use std::str::FromStr;
use std::sync::{Mutex, MutexGuard};

use dbio_mysql::types::{column_type as ct, ParamType, BINARY_FLAG};
use dbio_mysql::{Conn, Manager, Pool, PoolConfig, ToSql};

use crate::dialect::MySql;
use crate::error::{ConstraintKind, DecodeError, Error, Result};
use crate::schema::ColumnType;
use crate::value::{Row, Value};

type PooledOwned = dbio_core::pool::PooledOwned<Manager>;

/// The character set number MySQL gives binary strings and BLOBs.
const BINARY_CHARSET: u16 = 63;

/// A pool of connections to one MySQL or MariaDB database.
#[derive(Clone)]
pub struct MySqlDb {
    pool: Pool,
}

impl std::fmt::Debug for MySqlDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MySqlDb(..)")
    }
}

impl MySqlDb {
    /// Connects a pool to a URL such as `mysql://user:pass@host/db`. The
    /// first connection is opened now, so a bad URL or password fails here
    /// rather than at the first query.
    pub fn connect(url: &str) -> Result<Self> {
        Self::connect_with(url, PoolConfig::default())
    }

    /// Connects with your own pool settings.
    pub fn connect_with(url: &str, config: PoolConfig) -> Result<Self> {
        let pool = dbio_mysql::pool(url, config).map_err(map_err)?;
        let db = MySqlDb { pool };
        db.pool.get().map_err(pool_err)?;
        Ok(db)
    }

    /// Wraps a pool you configured yourself.
    pub fn from_pool(pool: Pool) -> Self {
        MySqlDb { pool }
    }

    /// The underlying dbio pool.
    pub fn pool(&self) -> &Pool {
        &self.pool
    }

    /// Closes the pool: idle connections now, lent ones as they come back.
    pub fn close(&self) {
        self.pool.close()
    }
}

impl crate::Executor for MySqlDb {
    type Dialect = MySql;

    fn query(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
        let mut conn = self.pool.get().map_err(pool_err)?;
        query(&mut conn, sql, args)
    }

    fn query_each(&self, sql: &str, args: &[Value], f: &mut crate::RowFn<'_>) -> Result<()> {
        let mut conn = self.pool.get().map_err(pool_err)?;
        query_each(&mut conn, sql, args, f)
    }

    fn execute(&self, sql: &str, args: &[Value]) -> Result<u64> {
        let mut conn = self.pool.get().map_err(pool_err)?;
        execute(&mut conn, sql, args)
    }

    fn insert_keys(&self, sql: &str, args: &[Value], rows: usize) -> Result<Vec<Value>> {
        let mut conn = self.pool.get().map_err(pool_err)?;
        insert_keys(&mut conn, sql, args, rows)
    }
}

impl crate::Database for MySqlDb {
    type Tx = MySqlTx;

    fn begin(&self) -> Result<MySqlTx> {
        let mut conn = self.pool.get_owned().map_err(pool_err)?;
        conn.execute("START TRANSACTION", &()).map_err(map_err)?;
        Ok(MySqlTx {
            conn: Mutex::new(Some(conn)),
        })
    }
}

/// A transaction on one pooled connection. Dropped without
/// [`commit`](crate::Transaction::commit), it rolls back.
///
/// MySQL commits implicitly before and after DDL, so a migration's schema
/// changes are not undone by a rollback there.
pub struct MySqlTx {
    // `Some` until the transaction ends.
    conn: Mutex<Option<PooledOwned>>,
}

impl std::fmt::Debug for MySqlTx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MySqlTx(..)")
    }
}

impl MySqlTx {
    fn lock(&self) -> MutexGuard<'_, Option<PooledOwned>> {
        self.conn.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn finish(&self, sql: &str) -> Result<()> {
        match self.lock().take() {
            Some(mut conn) => conn.execute(sql, &()).map(|_| ()).map_err(map_err),
            None => Err(ended()),
        }
    }
}

impl crate::Executor for MySqlTx {
    type Dialect = MySql;

    fn query(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
        let mut g = self.lock();
        query(g.as_mut().ok_or_else(ended)?, sql, args)
    }

    fn query_each(&self, sql: &str, args: &[Value], f: &mut crate::RowFn<'_>) -> Result<()> {
        let mut g = self.lock();
        query_each(g.as_mut().ok_or_else(ended)?, sql, args, f)
    }

    fn execute(&self, sql: &str, args: &[Value]) -> Result<u64> {
        let mut g = self.lock();
        execute(g.as_mut().ok_or_else(ended)?, sql, args)
    }

    fn insert_keys(&self, sql: &str, args: &[Value], rows: usize) -> Result<Vec<Value>> {
        let mut g = self.lock();
        insert_keys(g.as_mut().ok_or_else(ended)?, sql, args, rows)
    }
}

impl crate::Transaction for MySqlTx {
    fn commit(self) -> Result<()> {
        self.finish("COMMIT")
    }

    fn rollback(self) -> Result<()> {
        self.finish("ROLLBACK")
    }
}

impl Drop for MySqlTx {
    fn drop(&mut self) {
        if let Some(mut conn) = self.lock().take() {
            let _ = conn.execute("ROLLBACK", &());
        }
    }
}

fn ended() -> Error {
    Error::Unsupported("the transaction has already ended".into())
}

fn params<'a>(args: &'a [Value]) -> Vec<Arg<'a>> {
    args.iter().map(Arg).collect()
}

fn query(conn: &mut Conn, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
    let ps = params(args);
    let refs: Vec<&(dyn ToSql + Sync)> = ps.iter().map(|a| a as &(dyn ToSql + Sync)).collect();
    let mut rows = conn.query(sql, &refs).map_err(map_err)?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().map_err(map_err)? {
        out.push(read_row(&row)?);
    }
    Ok(out)
}

/// [`query`], handing each row to `f` as it arrives instead of collecting.
fn query_each(conn: &mut Conn, sql: &str, args: &[Value], f: &mut crate::RowFn<'_>) -> Result<()> {
    let ps = params(args);
    let refs: Vec<&(dyn ToSql + Sync)> = ps.iter().map(|a| a as &(dyn ToSql + Sync)).collect();
    let mut rows = conn.query(sql, &refs).map_err(map_err)?;
    while let Some(row) = rows.next().map_err(map_err)? {
        let n = row.columns().len();
        f(&mut (0..n).map(|i| read_col(&row, i)))?;
    }
    Ok(())
}

fn execute(conn: &mut Conn, sql: &str, args: &[Value]) -> Result<u64> {
    let ps = params(args);
    let refs: Vec<&(dyn ToSql + Sync)> = ps.iter().map(|a| a as &(dyn ToSql + Sync)).collect();
    conn.execute(sql, &refs).map_err(map_err)
}

/// Keys from the connection's last insert id. A multi-row INSERT with a
/// VALUES list is a "simple insert", whose keys InnoDB allocates as one
/// consecutive run (in every `innodb_autoinc_lock_mode`), spaced by
/// `auto_increment_increment`.
fn insert_keys(conn: &mut Conn, sql: &str, args: &[Value], rows: usize) -> Result<Vec<Value>> {
    let written = execute(conn, sql, args)?;
    if written == 0 {
        return Ok(Vec::new());
    }
    let first = i64::try_from(conn.last_insert_id())
        .map_err(|_| Error::Unsupported("a generated key above i64::MAX".into()))?;
    if rows <= 1 {
        return Ok(vec![Value::I64(first)]);
    }
    let step: i64 = conn
        .query_scalar::<i64, _, _>("SELECT @@SESSION.auto_increment_increment", &())
        .map_err(map_err)?;
    Ok((0..rows as i64).map(|i| Value::I64(first + i * step)).collect())
}

/// Turns a dbio error into the crate's, lifting constraint violations into
/// [`Error::Constraint`].
fn map_err(e: dbio_mysql::Error) -> Error {
    if let Some(db) = e.as_db() {
        let kind = match db.code {
            1062 | 1586 => Some(ConstraintKind::Unique),
            1451 | 1452 | 1216 | 1217 => Some(ConstraintKind::ForeignKey),
            1048 | 1364 => Some(ConstraintKind::NotNull),
            3819 | 4025 => Some(ConstraintKind::Check),
            _ => None,
        };
        if let Some(kind) = kind {
            return super::constraint(kind, constraint_name(&db.message), db.message.clone());
        }
    }
    Error::Driver(Box::new(e))
}

/// The constraint a MySQL message names: `... for key 'users.users_email_key'`,
/// `... CONSTRAINT `fk` FOREIGN KEY ...`, `Check constraint 'c' is violated`.
fn constraint_name(msg: &str) -> Option<String> {
    let quoted = |after: &str, open: char, close: char| -> Option<String> {
        let rest = &msg[msg.find(after)? + after.len()..];
        let rest = rest.trim_start().strip_prefix(open)?;
        Some(rest[..rest.find(close)?].to_string())
    };
    if let Some(k) = quoted("for key", '\'', '\'') {
        // MySQL 8 prefixes the table: `table.key`.
        return Some(k.rsplit('.').next().unwrap_or(&k).to_string());
    }
    quoted("CONSTRAINT", '`', '`')
        .or_else(|| quoted("constraint", '\'', '\''))
        .or_else(|| quoted("CONSTRAINT", '\'', '\''))
        .or_else(|| quoted("constraint", '`', '`'))
}

fn pool_err(e: dbio_mysql::PoolError<dbio_mysql::Error>) -> Error {
    match e {
        dbio_mysql::PoolError::Connect(e) => map_err(e),
        other => Error::Driver(other.to_string().into()),
    }
}

fn naive(t: chrono::NaiveDateTime) -> dbio_mysql::DateTime {
    dbio_mysql::DateTime::from_unix_micros(t.and_utc().timestamp_micros())
}

/// A [`Value`] as a dbio parameter.
struct Arg<'a>(&'a Value);

impl ToSql for Arg<'_> {
    fn to_sql(&self, out: &mut Vec<u8>) -> dbio_mysql::Result<Option<ParamType>> {
        match self.0 {
            Value::Null(_) => Ok(None),
            Value::Bool(b) => b.to_sql(out),
            Value::I16(n) => n.to_sql(out),
            Value::I32(n) => n.to_sql(out),
            Value::I64(n) => n.to_sql(out),
            Value::F32(f) => f.to_sql(out),
            Value::F64(f) => f.to_sql(out),
            Value::Text(s) => s.as_str().to_sql(out),
            Value::Bytes(b) => b.as_slice().to_sql(out),
            Value::Uuid(u) => u.hyphenated().to_string().to_sql(out),
            Value::Timestamp(t) => naive(t.naive_utc()).to_sql(out),
            Value::DateTime(t) => naive(*t).to_sql(out),
            Value::Date(d) => {
                use chrono::Datelike;
                dbio_mysql::Date {
                    year: u16::try_from(d.year()).unwrap_or(0),
                    month: d.month() as u8,
                    day: d.day() as u8,
                }
                .to_sql(out)
            }
            Value::Json(j) => j.to_string().to_sql(out),
            Value::Decimal(d) => dbio_mysql::Decimal(d.to_string()).to_sql(out),
            Value::Array(_, items) => Value::array_json(items).to_string().to_sql(out),
        }
    }
}

fn decode(found: String) -> Error {
    Error::Decode(DecodeError {
        column: None,
        expected: "a value stormbreaker maps",
        found,
    })
}

fn read_row(row: &dbio_mysql::Row<'_>) -> Result<Row> {
    (0..row.columns().len()).map(|i| read_col(row, i)).collect()
}

/// Column `i` of `row`, decoded.
fn read_col(row: &dbio_mysql::Row<'_>, i: usize) -> Result<Value> {
    {
        let col = &row.columns()[i];
        if row.raw(i).is_none() {
            return Ok(Value::Null(ColumnType::Text));
        }
        let binary = col.flags() & BINARY_FLAG != 0 && col.charset() == BINARY_CHARSET;
        let v = match col.column_type() {
            ct::TINY | ct::SHORT | ct::LONG | ct::INT24 | ct::LONGLONG | ct::YEAR => {
                Value::I64(row.get(i).map_err(map_err)?)
            }
            ct::FLOAT => Value::F32(row.get(i).map_err(map_err)?),
            ct::DOUBLE => Value::F64(row.get(i).map_err(map_err)?),
            ct::DECIMAL | ct::NEWDECIMAL => {
                let d: dbio_mysql::Decimal = row.get(i).map_err(map_err)?;
                Value::Decimal(
                    rust_decimal::Decimal::from_str(&d.0)
                        .or_else(|_| rust_decimal::Decimal::from_scientific(&d.0))
                        .map_err(|e| decode(format!("decimal {} in column {i}: {e}", d.0)))?,
                )
            }
            ct::DATE | ct::NEWDATE => {
                let d: dbio_mysql::Date = row.get(i).map_err(map_err)?;
                Value::Date(
                    chrono::NaiveDate::from_ymd_opt(d.year.into(), d.month.into(), d.day.into())
                        .ok_or_else(|| decode(format!("date {d:?} in column {i}")))?,
                )
            }
            ct::DATETIME | ct::TIMESTAMP => {
                let t: dbio_mysql::DateTime = row.get(i).map_err(map_err)?;
                let us = t.unix_micros();
                let t = chrono::DateTime::from_timestamp_micros(us)
                    .ok_or_else(|| decode(format!("datetime {us}us out of range in column {i}")))?;
                Value::DateTime(t.naive_utc())
            }
            ct::JSON => {
                let s: &str = row.get(i).map_err(map_err)?;
                Value::Json(serde_json::from_str(s).map_err(|e| decode(format!("json in column {i}: {e}")))?)
            }
            ct::BIT | ct::GEOMETRY => Value::Bytes(row.get(i).map_err(map_err)?),
            _ if binary => Value::Bytes(row.get(i).map_err(map_err)?),
            // Strings, TEXT, ENUM, SET, TIME and anything else as text.
            _ => Value::Text(row.get(i).map_err(map_err)?),
        };
        Ok(v)
    }
}

#[cfg(test)]
mod tests {
    use super::constraint_name;

    #[test]
    fn names_from_messages() {
        assert_eq!(
            constraint_name("Duplicate entry 'a' for key 'users.users_email_key'").as_deref(),
            Some("users_email_key")
        );
        assert_eq!(
            constraint_name("Duplicate entry 'a' for key 'users_email_key'").as_deref(),
            Some("users_email_key")
        );
        assert_eq!(
            constraint_name("Check constraint 'teams_size_check' is violated.").as_deref(),
            Some("teams_size_check")
        );
        assert_eq!(
            constraint_name(
                "Cannot add or update a child row: a foreign key constraint fails (`sb`.`p`, CONSTRAINT `p_team_fk` FOREIGN KEY (`t`) REFERENCES `t` (`id`))"
            )
            .as_deref(),
            Some("p_team_fk")
        );
    }
}

#[cfg(feature = "kinetio")]
pub use self::kinetio::{AsyncMySqlDb, AsyncMySqlTx};

/// The async driver, on the kinetio runtime.
#[cfg(feature = "kinetio")]
mod kinetio {
    use std::cell::RefCell;

    use dbio_mysql::kinetio::{Conn, Pool, PooledConn};
    use dbio_mysql::{PoolConfig, ToSql};

    use super::{ended, map_err, params, pool_err, read_col, read_row};
    use crate::aio::{AsyncDatabase, AsyncExecutor, AsyncTransaction};
    use crate::dialect::MySql;
    use crate::error::{Error, Result};
    use crate::value::{Row, Value};

    /// A pool of connections to one MySQL or MariaDB database for the
    /// current kinetio core. Clone it freely on that core; give each core
    /// its own.
    #[derive(Clone)]
    pub struct AsyncMySqlDb {
        pool: Pool,
    }

    impl std::fmt::Debug for AsyncMySqlDb {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("AsyncMySqlDb(..)")
        }
    }

    impl AsyncMySqlDb {
        /// Connects a pool to a URL such as `mysql://user:pass@host/db`,
        /// opening the first connection now.
        pub async fn connect(url: &str) -> Result<Self> {
            Self::connect_with(url, PoolConfig::default()).await
        }

        /// Connects with your own pool settings.
        pub async fn connect_with(url: &str, config: PoolConfig) -> Result<Self> {
            let pool = dbio_mysql::kinetio::pool(url, config).map_err(map_err)?;
            pool.get().await.map_err(pool_err)?;
            Ok(AsyncMySqlDb { pool })
        }

        /// Wraps a pool you configured yourself.
        pub fn from_pool(pool: Pool) -> Self {
            AsyncMySqlDb { pool }
        }

        /// The underlying dbio pool.
        pub fn pool(&self) -> &Pool {
            &self.pool
        }

        /// Closes the pool: idle connections now, lent ones as they come
        /// back.
        pub fn close(&self) {
            self.pool.close()
        }
    }

    impl AsyncExecutor for AsyncMySqlDb {
        type Dialect = MySql;

        async fn query(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
            let mut conn = self.pool.get().await.map_err(pool_err)?;
            query(&mut conn, sql, args).await
        }

        async fn query_each(&self, sql: &str, args: &[Value], f: &mut crate::RowFn<'_>) -> Result<()> {
            let mut conn = self.pool.get().await.map_err(pool_err)?;
            query_each(&mut conn, sql, args, f).await
        }

        async fn execute(&self, sql: &str, args: &[Value]) -> Result<u64> {
            let mut conn = self.pool.get().await.map_err(pool_err)?;
            execute(&mut conn, sql, args).await
        }

        async fn insert_keys(&self, sql: &str, args: &[Value], rows: usize) -> Result<Vec<Value>> {
            let mut conn = self.pool.get().await.map_err(pool_err)?;
            insert_keys(&mut conn, sql, args, rows).await
        }
    }

    impl AsyncDatabase for AsyncMySqlDb {
        type Tx = AsyncMySqlTx;

        async fn begin(&self) -> Result<AsyncMySqlTx> {
            let mut conn = self.pool.get().await.map_err(pool_err)?;
            conn.execute("START TRANSACTION", &()).await.map_err(map_err)?;
            Ok(AsyncMySqlTx {
                conn: RefCell::new(Some(conn)),
            })
        }
    }

    /// A transaction on one pooled connection. Dropped without `commit`,
    /// its connection is closed and the server rolls it back.
    ///
    /// One statement at a time: a statement started while another is still
    /// running on the same transaction fails rather than waits.
    pub struct AsyncMySqlTx {
        // `Some` while idle; taken out while a statement runs.
        conn: RefCell<Option<PooledConn>>,
    }

    impl std::fmt::Debug for AsyncMySqlTx {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("AsyncMySqlTx(..)")
        }
    }

    impl AsyncMySqlTx {
        fn take(&self) -> Result<PooledConn> {
            self.conn.borrow_mut().take().ok_or_else(ended)
        }

        fn put(&self, conn: PooledConn) {
            *self.conn.borrow_mut() = Some(conn);
        }

        async fn finish(self, sql: &str) -> Result<()> {
            let mut conn = self.take()?;
            conn.execute(sql, &()).await.map(|_| ()).map_err(map_err)
        }
    }

    impl AsyncExecutor for AsyncMySqlTx {
        type Dialect = MySql;

        async fn query(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
            let mut conn = self.take()?;
            let out = query(&mut conn, sql, args).await;
            self.put(conn);
            out
        }

        async fn query_each(&self, sql: &str, args: &[Value], f: &mut crate::RowFn<'_>) -> Result<()> {
            let mut conn = self.take()?;
            let out = query_each(&mut conn, sql, args, f).await;
            self.put(conn);
            out
        }

        async fn execute(&self, sql: &str, args: &[Value]) -> Result<u64> {
            let mut conn = self.take()?;
            let out = execute(&mut conn, sql, args).await;
            self.put(conn);
            out
        }

        async fn insert_keys(&self, sql: &str, args: &[Value], rows: usize) -> Result<Vec<Value>> {
            let mut conn = self.take()?;
            let out = insert_keys(&mut conn, sql, args, rows).await;
            self.put(conn);
            out
        }
    }

    impl AsyncTransaction for AsyncMySqlTx {
        async fn commit(self) -> Result<()> {
            self.finish("COMMIT").await
        }

        async fn rollback(self) -> Result<()> {
            self.finish("ROLLBACK").await
        }
    }

    async fn query(conn: &mut Conn, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
        let ps = params(args);
        let refs: Vec<&(dyn ToSql + Sync)> = ps.iter().map(|a| a as &(dyn ToSql + Sync)).collect();
        let mut rows = conn.query(sql, &refs).await.map_err(map_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(map_err)? {
            out.push(read_row(&row)?);
        }
        Ok(out)
    }

    /// [`query`], handing each row to `f` as it arrives instead of collecting.
    async fn query_each(conn: &mut Conn, sql: &str, args: &[Value], f: &mut crate::RowFn<'_>) -> Result<()> {
        let ps = params(args);
        let refs: Vec<&(dyn ToSql + Sync)> = ps.iter().map(|a| a as &(dyn ToSql + Sync)).collect();
        let mut rows = conn.query(sql, &refs).await.map_err(map_err)?;
        while let Some(row) = rows.next().await.map_err(map_err)? {
            let n = row.columns().len();
            f(&mut (0..n).map(|i| read_col(&row, i)))?;
        }
        Ok(())
    }

    async fn execute(conn: &mut Conn, sql: &str, args: &[Value]) -> Result<u64> {
        let ps = params(args);
        let refs: Vec<&(dyn ToSql + Sync)> = ps.iter().map(|a| a as &(dyn ToSql + Sync)).collect();
        conn.execute(sql, &refs).await.map_err(map_err)
    }

    /// The blocking driver's `insert_keys`, awaited.
    async fn insert_keys(conn: &mut Conn, sql: &str, args: &[Value], rows: usize) -> Result<Vec<Value>> {
        let written = execute(conn, sql, args).await?;
        if written == 0 {
            return Ok(Vec::new());
        }
        let first = i64::try_from(conn.last_insert_id())
            .map_err(|_| Error::Unsupported("a generated key above i64::MAX".into()))?;
        if rows <= 1 {
            return Ok(vec![Value::I64(first)]);
        }
        let step: i64 = conn
            .query_scalar::<i64, _, _>("SELECT @@SESSION.auto_increment_increment", &())
            .await
            .map_err(map_err)?;
        Ok((0..rows as i64).map(|i| Value::I64(first + i * step)).collect())
    }
}
