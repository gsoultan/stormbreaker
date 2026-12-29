//! PostgreSQL, through dbio-postgres: a driver written from the protocol up,
//! with a statement cache keyed by SQL text and binary formats for the
//! common types.

use std::str::FromStr;
use std::sync::{Mutex, MutexGuard};

use dbio_postgres::types::{oid, Date as PgDate, IsNull, Numeric, Timestamp as PgTimestamp};
use dbio_postgres::{Conn, Manager, Pool, PoolConfig, ToSql, Uuid as PgUuid};

use crate::dialect::Postgres;
use crate::error::{ConstraintKind, DecodeError, Error, Result};
use crate::schema::{ColumnType, Elem};
use crate::value::{Row, SqlType, Value};

type PooledOwned = dbio_core::pool::PooledOwned<Manager>;

/// A pool of connections to one database.
#[derive(Clone)]
pub struct PgDb {
    pool: Pool,
}

impl std::fmt::Debug for PgDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PgDb(..)")
    }
}

impl PgDb {
    /// Connects a pool to a URL such as `postgres://user:pass@host/db`.
    /// The first connection is opened now, so a bad URL or password fails
    /// here rather than at the first query.
    pub fn connect(url: &str) -> Result<Self> {
        Self::connect_with(url, PoolConfig::default())
    }

    /// Connects with your own pool settings.
    pub fn connect_with(url: &str, config: PoolConfig) -> Result<Self> {
        let pool = dbio_postgres::pool(url, config).map_err(map_err)?;
        let db = PgDb { pool };
        db.pool.get().map_err(pool_err)?;
        Ok(db)
    }

    /// Wraps a pool you configured yourself.
    pub fn from_pool(pool: Pool) -> Self {
        PgDb { pool }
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

impl crate::Executor for PgDb {
    type Dialect = Postgres;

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

    fn copy_from(&self, table: &str, columns: &[&str], rows: &[Vec<Value>]) -> Result<u64> {
        let mut conn = self.pool.get().map_err(pool_err)?;
        copy(&mut conn, table, columns, rows)
    }
}

impl crate::Database for PgDb {
    type Tx = PgTx;

    fn begin(&self) -> Result<PgTx> {
        let mut conn = self.pool.get_owned().map_err(pool_err)?;
        conn.batch_execute("BEGIN").map_err(map_err)?;
        Ok(PgTx {
            conn: Mutex::new(Some(conn)),
        })
    }
}

/// A transaction on one pooled connection. Dropped without
/// [`commit`](crate::Transaction::commit), it rolls back.
pub struct PgTx {
    // `Some` until the transaction ends.
    conn: Mutex<Option<PooledOwned>>,
}

impl std::fmt::Debug for PgTx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("PgTx(..)")
    }
}

impl PgTx {
    fn lock(&self) -> MutexGuard<'_, Option<PooledOwned>> {
        // A panic mid-statement leaves the connection mid-protocol, but the
        // pool discards a connection that is not idle when it comes back.
        self.conn.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn finish(&self, sql: &str) -> Result<()> {
        match self.lock().take() {
            Some(mut conn) => conn.batch_execute(sql).map_err(map_err),
            None => Err(Error::Unsupported("the transaction has already ended".into())),
        }
    }
}

impl crate::Executor for PgTx {
    type Dialect = Postgres;

    fn query(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
        let mut g = self.lock();
        let conn = g.as_mut().ok_or_else(ended)?;
        query(conn, sql, args)
    }

    fn query_each(&self, sql: &str, args: &[Value], f: &mut crate::RowFn<'_>) -> Result<()> {
        let mut g = self.lock();
        let conn = g.as_mut().ok_or_else(ended)?;
        query_each(conn, sql, args, f)
    }

    fn execute(&self, sql: &str, args: &[Value]) -> Result<u64> {
        let mut g = self.lock();
        let conn = g.as_mut().ok_or_else(ended)?;
        execute(conn, sql, args)
    }

    fn copy_from(&self, table: &str, columns: &[&str], rows: &[Vec<Value>]) -> Result<u64> {
        let mut g = self.lock();
        let conn = g.as_mut().ok_or_else(ended)?;
        copy(conn, table, columns, rows)
    }
}

impl crate::Transaction for PgTx {
    fn commit(self) -> Result<()> {
        self.finish("COMMIT")
    }

    fn rollback(self) -> Result<()> {
        self.finish("ROLLBACK")
    }
}

impl Drop for PgTx {
    fn drop(&mut self) {
        if let Some(mut conn) = self.lock().take() {
            // If this fails the connection is not idle, and the pool drops it.
            let _ = conn.batch_execute("ROLLBACK");
        }
    }
}

fn ended() -> Error {
    Error::Unsupported("the transaction has already ended".into())
}

fn query(conn: &mut Conn, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
    let params: Vec<Arg<'_>> = args.iter().map(Arg).collect();
    let refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|a| a as &(dyn ToSql + Sync)).collect();
    let mut rows = conn.query(sql, &refs).map_err(map_err)?;
    let mut out = Vec::new();
    while let Some(row) = rows.next().map_err(map_err)? {
        out.push(read_row(&row)?);
    }
    Ok(out)
}

fn execute(conn: &mut Conn, sql: &str, args: &[Value]) -> Result<u64> {
    let params: Vec<Arg<'_>> = args.iter().map(Arg).collect();
    let refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|a| a as &(dyn ToSql + Sync)).collect();
    conn.execute(sql, &refs).map_err(map_err)
}

/// Binary `COPY ... FROM STDIN`: one round trip for the whole load.
fn copy(conn: &mut Conn, table: &str, columns: &[&str], rows: &[Vec<Value>]) -> Result<u64> {
    if columns.is_empty() || rows.is_empty() {
        return Ok(0);
    }
    if let Some(bad) = rows.iter().find(|r| r.len() != columns.len()) {
        return Err(Error::Unsupported(format!(
            "copy_from row has {} values for {} columns",
            bad.len(),
            columns.len()
        )));
    }
    let args: Vec<Vec<Arg<'_>>> = rows.iter().map(|r| r.iter().map(Arg).collect()).collect();
    let refs: Vec<Vec<&(dyn ToSql + Sync)>> = args
        .iter()
        .map(|r| r.iter().map(|a| a as &(dyn ToSql + Sync)).collect())
        .collect();
    conn.copy_in_rows(&[table], columns, refs.iter()).map_err(map_err)
}

/// Turns a dbio error into the crate's, lifting constraint violations
/// (SQLSTATE class 23) into [`Error::Constraint`].
fn map_err(e: dbio_postgres::Error) -> Error {
    if let Some(db) = e.as_db() {
        let kind = match db.code.as_str() {
            "23505" => Some(ConstraintKind::Unique),
            "23503" => Some(ConstraintKind::ForeignKey),
            "23502" => Some(ConstraintKind::NotNull),
            "23514" => Some(ConstraintKind::Check),
            _ => None,
        };
        if let Some(kind) = kind {
            return super::constraint(kind, db.constraint.clone(), db.message.clone());
        }
    }
    Error::Driver(Box::new(e))
}

fn pool_err(e: dbio_postgres::PoolError<dbio_postgres::Error>) -> Error {
    match e {
        dbio_postgres::PoolError::Connect(e) => map_err(e),
        other => Error::Driver(other.to_string().into()),
    }
}

/// Microseconds between the Unix epoch and a chrono instant.
fn micros(t: chrono::NaiveDateTime) -> i64 {
    t.and_utc().timestamp_micros()
}

/// A [`Value`] as a dbio parameter. The server says each parameter's type,
/// and the value is encoded for that type.
struct Arg<'a>(&'a Value);

impl ToSql for Arg<'_> {
    fn type_oid(&self) -> u32 {
        match self.0 {
            Value::Null(ty) => null_oid(ty),
            Value::Bool(_) => oid::BOOL,
            Value::I16(_) => oid::INT2,
            Value::I32(_) => oid::INT4,
            Value::I64(_) => oid::INT8,
            Value::F32(_) => oid::FLOAT4,
            Value::F64(_) => oid::FLOAT8,
            Value::Text(_) => oid::TEXT,
            Value::Bytes(_) => oid::BYTEA,
            Value::Uuid(_) => oid::UUID,
            Value::Timestamp(_) => oid::TIMESTAMPTZ,
            Value::DateTime(_) => oid::TIMESTAMP,
            Value::Date(_) => oid::DATE,
            Value::Json(_) => oid::JSONB,
            Value::Decimal(_) => oid::NUMERIC,
            Value::Array(e, _) => array_oid(*e),
        }
    }

    fn to_sql(&self, ty: u32, out: &mut Vec<u8>) -> dbio_postgres::Result<IsNull> {
        match self.0 {
            Value::Null(_) => Ok(IsNull::Yes),
            Value::Bool(b) => b.to_sql(ty, out),
            Value::I16(n) => n.to_sql(ty, out),
            Value::I32(n) => n.to_sql(ty, out),
            Value::I64(n) => n.to_sql(ty, out),
            Value::F32(f) => f.to_sql(ty, out),
            Value::F64(f) => f.to_sql(ty, out),
            Value::Text(s) => s.as_str().to_sql(ty, out),
            Value::Bytes(b) => b.as_slice().to_sql(ty, out),
            Value::Uuid(u) => PgUuid(*u.as_bytes()).to_sql(ty, out),
            Value::Timestamp(t) => PgTimestamp::from_unix_micros(t.timestamp_micros()).to_sql(ty, out),
            Value::DateTime(t) => PgTimestamp::from_unix_micros(micros(*t)).to_sql(ty, out),
            Value::Date(d) => PgDate(days_since_2000(*d)).to_sql(ty, out),
            Value::Json(j) => j.to_string().to_sql(ty, out),
            Value::Decimal(d) => Numeric(d.to_string()).to_sql(ty, out),
            Value::Array(e, items) => match e {
                Elem::Bool => typed::<bool>(items).to_sql(ty, out),
                Elem::SmallInt => typed::<i16>(items).to_sql(ty, out),
                Elem::Int => typed::<i32>(items).to_sql(ty, out),
                Elem::BigInt => typed::<i64>(items).to_sql(ty, out),
                Elem::Real => typed::<f32>(items).to_sql(ty, out),
                Elem::Double => typed::<f64>(items).to_sql(ty, out),
                Elem::Text => text_array(items, out),
                Elem::Uuid => typed::<uuid::Uuid>(items)
                    .into_iter()
                    .map(|u| PgUuid(*u.as_bytes()))
                    .collect::<Vec<_>>()
                    .to_sql(ty, out),
            },
        }
    }
}

fn null_oid(ty: &ColumnType) -> u32 {
    match ty {
        ColumnType::Bool => oid::BOOL,
        ColumnType::SmallInt => oid::INT2,
        ColumnType::Int => oid::INT4,
        ColumnType::BigInt => oid::INT8,
        ColumnType::Real => oid::FLOAT4,
        ColumnType::Double => oid::FLOAT8,
        ColumnType::Text | ColumnType::Varchar(_) => oid::TEXT,
        ColumnType::Bytes => oid::BYTEA,
        ColumnType::Uuid => oid::UUID,
        ColumnType::Timestamp => oid::TIMESTAMPTZ,
        ColumnType::DateTime => oid::TIMESTAMP,
        ColumnType::Date => oid::DATE,
        ColumnType::Json => oid::JSONB,
        ColumnType::Decimal => oid::NUMERIC,
        ColumnType::Array(e) => array_oid(*e),
        // tsvector: dbio names no constant for it.
        ColumnType::TsVector => 3614,
    }
}

fn array_oid(e: Elem) -> u32 {
    match e {
        Elem::Bool => oid::BOOL_ARRAY,
        Elem::SmallInt => oid::INT2_ARRAY,
        Elem::Int => oid::INT4_ARRAY,
        Elem::BigInt => oid::INT8_ARRAY,
        Elem::Real => oid::FLOAT4_ARRAY,
        Elem::Double => oid::FLOAT8_ARRAY,
        Elem::Text => oid::TEXT_ARRAY,
        Elem::Uuid => oid::UUID_ARRAY,
    }
}

/// An array's elements as `T`. `Value::Array` is built from a `Vec<T>`, so
/// every element is already a `T`.
fn typed<T: SqlType>(items: &[Value]) -> Vec<T> {
    items.iter().filter_map(|v| T::from_value(v.clone()).ok()).collect()
}

/// A one-dimensional `text[]` in the binary format, written by hand: the
/// driver sends a lone string in the text format, which an array element
/// cannot be.
fn text_array(items: &[Value], out: &mut Vec<u8>) -> dbio_postgres::Result<IsNull> {
    let put = |out: &mut Vec<u8>, n: i32| out.extend_from_slice(&n.to_be_bytes());
    put(out, 1); // dimensions
    put(out, 0); // no NULLs
    put(out, oid::TEXT as i32);
    put(out, i32::try_from(items.len()).unwrap_or(i32::MAX));
    put(out, 1); // lower bound
    for v in items {
        let s = match v {
            Value::Text(s) => s.as_str(),
            _ => "",
        };
        put(out, i32::try_from(s.len()).unwrap_or(i32::MAX));
        out.extend_from_slice(s.as_bytes());
    }
    Ok(IsNull::No(dbio_postgres::types::Format::Binary))
}

fn array_value<T: SqlType>(e: Elem, items: Vec<T>) -> Value {
    Value::Array(e, items.iter().map(SqlType::to_value).collect())
}

fn pg_epoch() -> chrono::NaiveDate {
    chrono::NaiveDate::from_ymd_opt(2000, 1, 1).unwrap_or_default()
}

fn days_since_2000(d: chrono::NaiveDate) -> i32 {
    i32::try_from((d - pg_epoch()).num_days()).unwrap_or(if d > pg_epoch() { i32::MAX } else { i32::MIN })
}

fn decode(found: String) -> Error {
    Error::Decode(DecodeError {
        column: None,
        expected: "a value stormbreaker maps",
        found,
    })
}

fn read_row(row: &dbio_postgres::Row<'_>) -> Result<Row> {
    (0..row.columns().len()).map(|i| read_col(row, i)).collect()
}

/// Column `i` of `row`, decoded.
fn read_col(row: &dbio_postgres::Row<'_>, i: usize) -> Result<Value> {
    if row.raw(i).is_none() {
        return Ok(Value::Null(ColumnType::Text));
    }
    let ty = row.columns()[i].type_oid();
    Ok({
        match ty {
            oid::BOOL => Value::Bool(row.get(i).map_err(map_err)?),
            oid::INT2 => Value::I16(row.get(i).map_err(map_err)?),
            oid::INT4 => Value::I32(row.get(i).map_err(map_err)?),
            oid::INT8 => Value::I64(row.get(i).map_err(map_err)?),
            oid::FLOAT4 => Value::F32(row.get(i).map_err(map_err)?),
            oid::FLOAT8 => Value::F64(row.get(i).map_err(map_err)?),
            oid::BYTEA => Value::Bytes(row.get(i).map_err(map_err)?),
            oid::UUID => Value::Uuid(uuid::Uuid::from_bytes(row.get::<PgUuid, _>(i).map_err(map_err)?.0)),
            oid::TIMESTAMPTZ | oid::TIMESTAMP => {
                let us = row.get::<PgTimestamp, _>(i).map_err(map_err)?.unix_micros();
                let t = chrono::DateTime::from_timestamp_micros(us)
                    .ok_or_else(|| decode(format!("timestamp {us}us out of range in column {i}")))?;
                if ty == oid::TIMESTAMPTZ {
                    Value::Timestamp(t)
                } else {
                    Value::DateTime(t.naive_utc())
                }
            }
            oid::DATE => {
                let d = row.get::<PgDate, _>(i).map_err(map_err)?.0;
                let date = pg_epoch()
                    .checked_add_signed(chrono::Duration::days(d.into()))
                    .ok_or_else(|| decode(format!("date {d} out of range in column {i}")))?;
                Value::Date(date)
            }
            oid::JSON | oid::JSONB => {
                let s: &str = row.get(i).map_err(map_err)?;
                Value::Json(serde_json::from_str(s).map_err(|e| decode(format!("json in column {i}: {e}")))?)
            }
            oid::NUMERIC => {
                let n: Numeric = row.get(i).map_err(map_err)?;
                Value::Decimal(
                    rust_decimal::Decimal::from_str(&n.0)
                        .or_else(|_| rust_decimal::Decimal::from_scientific(&n.0))
                        .map_err(|e| decode(format!("numeric {} in column {i}: {e}", n.0)))?,
                )
            }
            oid::BOOL_ARRAY => array_value(Elem::Bool, row.get::<Vec<bool>, _>(i).map_err(map_err)?),
            oid::INT2_ARRAY => array_value(Elem::SmallInt, row.get::<Vec<i16>, _>(i).map_err(map_err)?),
            oid::INT4_ARRAY => array_value(Elem::Int, row.get::<Vec<i32>, _>(i).map_err(map_err)?),
            oid::INT8_ARRAY => array_value(Elem::BigInt, row.get::<Vec<i64>, _>(i).map_err(map_err)?),
            oid::FLOAT4_ARRAY => array_value(Elem::Real, row.get::<Vec<f32>, _>(i).map_err(map_err)?),
            oid::FLOAT8_ARRAY => array_value(Elem::Double, row.get::<Vec<f64>, _>(i).map_err(map_err)?),
            oid::TEXT_ARRAY | oid::VARCHAR_ARRAY => {
                // The strings are moved in, not copied.
                let items: Vec<String> = row.get(i).map_err(map_err)?;
                Value::Array(Elem::Text, items.into_iter().map(Value::Text).collect())
            }
            oid::UUID_ARRAY => {
                let us: Vec<PgUuid> = row.get(i).map_err(map_err)?;
                array_value(
                    Elem::Uuid,
                    us.into_iter().map(|u| uuid::Uuid::from_bytes(u.0)).collect(),
                )
            }
            // Text and everything else PostgreSQL can print.
            _ => Value::Text(row.get(i).map_err(map_err)?),
        }
    })
}

/// [`query`], handing each row to `f` as it arrives instead of collecting.
fn query_each(conn: &mut Conn, sql: &str, args: &[Value], f: &mut crate::RowFn<'_>) -> Result<()> {
    let params: Vec<Arg<'_>> = args.iter().map(Arg).collect();
    let refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|a| a as &(dyn ToSql + Sync)).collect();
    let mut rows = conn.query(sql, &refs).map_err(map_err)?;
    while let Some(row) = rows.next().map_err(map_err)? {
        let n = row.columns().len();
        f(&mut (0..n).map(|i| read_col(&row, i)))?;
    }
    Ok(())
}

#[cfg(feature = "kinetio")]
pub use self::kinetio::{AsyncPgDb, AsyncPgTx};

/// The async driver, on the kinetio runtime.
#[cfg(feature = "kinetio")]
mod kinetio {
    use std::cell::RefCell;

    use dbio_postgres::kinetio::{Conn, Pool, PooledConn};
    use dbio_postgres::{PoolConfig, ToSql};

    use super::{ended, map_err, pool_err, read_col, read_row, Arg};
    use crate::aio::{AsyncDatabase, AsyncExecutor, AsyncTransaction};
    use crate::dialect::Postgres;
    use crate::error::Result;
    use crate::value::{Row, Value};

    /// A pool of connections to one database for the current kinetio core.
    /// Clone it freely on that core; give each core its own.
    #[derive(Clone)]
    pub struct AsyncPgDb {
        pool: Pool,
    }

    impl std::fmt::Debug for AsyncPgDb {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("AsyncPgDb(..)")
        }
    }

    impl AsyncPgDb {
        /// Connects a pool to a URL such as `postgres://user:pass@host/db`,
        /// opening the first connection now.
        pub async fn connect(url: &str) -> Result<Self> {
            Self::connect_with(url, PoolConfig::default()).await
        }

        /// Connects with your own pool settings.
        pub async fn connect_with(url: &str, config: PoolConfig) -> Result<Self> {
            let pool = dbio_postgres::kinetio::pool(url, config).map_err(map_err)?;
            pool.get().await.map_err(pool_err)?;
            Ok(AsyncPgDb { pool })
        }

        /// Wraps a pool you configured yourself.
        pub fn from_pool(pool: Pool) -> Self {
            AsyncPgDb { pool }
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

    impl AsyncExecutor for AsyncPgDb {
        type Dialect = Postgres;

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
    }

    impl AsyncDatabase for AsyncPgDb {
        type Tx = AsyncPgTx;

        async fn begin(&self) -> Result<AsyncPgTx> {
            let mut conn = self.pool.get().await.map_err(pool_err)?;
            conn.batch_execute("BEGIN").await.map_err(map_err)?;
            Ok(AsyncPgTx {
                conn: RefCell::new(Some(conn)),
            })
        }
    }

    /// A transaction on one pooled connection. Dropped without `commit`,
    /// its connection is closed and the server rolls it back.
    ///
    /// One statement at a time: a statement started while another is still
    /// running on the same transaction fails rather than waits.
    pub struct AsyncPgTx {
        // `Some` while idle; taken out while a statement runs.
        conn: RefCell<Option<PooledConn>>,
    }

    impl std::fmt::Debug for AsyncPgTx {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("AsyncPgTx(..)")
        }
    }

    impl AsyncPgTx {
        fn take(&self) -> Result<PooledConn> {
            self.conn.borrow_mut().take().ok_or_else(ended)
        }

        fn put(&self, conn: PooledConn) {
            *self.conn.borrow_mut() = Some(conn);
        }

        async fn finish(self, sql: &str) -> Result<()> {
            let mut conn = self.take()?;
            conn.batch_execute(sql).await.map_err(map_err)
        }
    }

    impl AsyncExecutor for AsyncPgTx {
        type Dialect = Postgres;

        async fn query(&self, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
            // Taken out for the statement: a future dropped mid-statement
            // drops the connection with it, ending the transaction.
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
    }

    impl AsyncTransaction for AsyncPgTx {
        async fn commit(self) -> Result<()> {
            self.finish("COMMIT").await
        }

        async fn rollback(self) -> Result<()> {
            self.finish("ROLLBACK").await
        }
    }

    async fn query(conn: &mut Conn, sql: &str, args: &[Value]) -> Result<Vec<Row>> {
        let params: Vec<Arg<'_>> = args.iter().map(Arg).collect();
        let refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|a| a as &(dyn ToSql + Sync)).collect();
        let mut rows = conn.query(sql, &refs).await.map_err(map_err)?;
        let mut out = Vec::new();
        while let Some(row) = rows.next().await.map_err(map_err)? {
            out.push(read_row(&row)?);
        }
        Ok(out)
    }

    /// [`query`], handing each row to `f` as it arrives instead of collecting.
    async fn query_each(conn: &mut Conn, sql: &str, args: &[Value], f: &mut crate::RowFn<'_>) -> Result<()> {
        let params: Vec<Arg<'_>> = args.iter().map(Arg).collect();
        let refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|a| a as &(dyn ToSql + Sync)).collect();
        let mut rows = conn.query(sql, &refs).await.map_err(map_err)?;
        while let Some(row) = rows.next().await.map_err(map_err)? {
            let n = row.columns().len();
            f(&mut (0..n).map(|i| read_col(&row, i)))?;
        }
        Ok(())
    }

    async fn execute(conn: &mut Conn, sql: &str, args: &[Value]) -> Result<u64> {
        let params: Vec<Arg<'_>> = args.iter().map(Arg).collect();
        let refs: Vec<&(dyn ToSql + Sync)> = params.iter().map(|a| a as &(dyn ToSql + Sync)).collect();
        conn.execute(sql, &refs).await.map_err(map_err)
    }
}
