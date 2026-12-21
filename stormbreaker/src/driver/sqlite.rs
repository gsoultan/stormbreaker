//! SQLite, through sqlx's bundled libsqlite3: no server, no system library.

use std::str::FromStr;

use sqlx::sqlite::{SqliteArguments, SqliteConnectOptions, SqlitePoolOptions, SqliteRow};
use sqlx::{Row as _, Sqlite as Backend, ValueRef as _};

use crate::dialect::Sqlite;
use crate::error::Result;
use crate::schema::ColumnType;
use crate::value::{Row, Value};

super::sqlx_adapter!(SqliteDb, SqliteTx, Backend, Sqlite);

impl SqliteDb {
    /// Opens a database from a URL such as `sqlite://app.db?mode=rwc`, with
    /// foreign keys enforced.
    pub async fn connect(url: &str) -> Result<Self> {
        let opts = SqliteConnectOptions::from_str(url)
            .map_err(super::map_err)?
            .foreign_keys(true);
        let pool = SqlitePoolOptions::new()
            .connect_with(opts)
            .await
            .map_err(super::map_err)?;
        Ok(Self::from_pool(pool))
    }

    /// A private in-memory database. It lives on one connection, which the
    /// pool keeps open for as long as the `SqliteDb` lives.
    pub async fn memory() -> Result<Self> {
        let opts = SqliteConnectOptions::from_str("sqlite::memory:")
            .map_err(super::map_err)?
            .foreign_keys(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .min_connections(1)
            .idle_timeout(None)
            .max_lifetime(None)
            .connect_with(opts)
            .await
            .map_err(super::map_err)?;
        Ok(Self::from_pool(pool))
    }
}

/// The form `CURRENT_TIMESTAMP` writes, with fractional seconds when there
/// are any, so text comparison orders instants correctly.
const TS_FORMAT: &str = "%Y-%m-%d %H:%M:%S%.f";

type Query<'q> = sqlx::query::Query<'q, Backend, SqliteArguments<'q>>;

fn bind_all<'q>(mut q: Query<'q>, args: &'q [Value]) -> Query<'q> {
    for a in args {
        q = match a {
            Value::Null(ty) => match ty {
                ColumnType::Real | ColumnType::Double => q.bind(None::<f64>),
                ColumnType::Text | ColumnType::Varchar(_) => q.bind(None::<String>),
                ColumnType::Bytes => q.bind(None::<Vec<u8>>),
                ColumnType::Bool | ColumnType::SmallInt | ColumnType::Int | ColumnType::BigInt => q.bind(None::<i64>),
                _ => q.bind(None::<String>),
            },
            Value::Bool(b) => q.bind(*b),
            Value::I16(n) => q.bind(*n),
            Value::I32(n) => q.bind(*n),
            Value::I64(n) => q.bind(*n),
            Value::F32(f) => q.bind(*f),
            Value::F64(f) => q.bind(*f),
            Value::Text(s) => q.bind(s.as_str()),
            Value::Bytes(b) => q.bind(b.as_slice()),
            // SQLite has no such types: each is stored as text that sorts
            // and compares the way the value does.
            Value::Uuid(u) => q.bind(u.to_string()),
            Value::Timestamp(t) => q.bind(t.naive_utc().format(TS_FORMAT).to_string()),
            Value::DateTime(t) => q.bind(t.format(TS_FORMAT).to_string()),
            Value::Date(d) => q.bind(d.format("%Y-%m-%d").to_string()),
            Value::Json(j) => q.bind(j.to_string()),
            Value::Decimal(d) => q.bind(d.to_string()),
        };
    }
    q
}

fn read_row(row: &SqliteRow) -> Result<Row> {
    let n = row.len();
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let raw = row.try_get_raw(i).map_err(super::map_err)?;
        if raw.is_null() {
            out.push(Value::Null(ColumnType::Text));
            continue;
        }
        // The value's storage class, read from the value itself: SQLite's
        // declared types are only affinities.
        let class = sqlx::TypeInfo::name(&*raw.type_info()).to_string();
        let v = match class.as_str() {
            "INTEGER" => Value::I64(row.try_get_unchecked::<i64, _>(i).map_err(super::map_err)?),
            "REAL" => Value::F64(row.try_get_unchecked::<f64, _>(i).map_err(super::map_err)?),
            "BLOB" => Value::Bytes(row.try_get_unchecked::<Vec<u8>, _>(i).map_err(super::map_err)?),
            _ => Value::Text(row.try_get_unchecked::<String, _>(i).map_err(super::map_err)?),
        };
        out.push(v);
    }
    Ok(out)
}
