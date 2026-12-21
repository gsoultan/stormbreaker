//! PostgreSQL, through sqlx's pure-Rust client.

use sqlx::postgres::{PgArguments, PgPoolOptions, PgRow};
use sqlx::{Postgres as Backend, Row as _, TypeInfo as _, ValueRef as _};

use crate::dialect::Postgres;
use crate::error::{DecodeError, Error, Result};
use crate::schema::ColumnType;
use crate::value::{Row, Value};

super::sqlx_adapter!(PgDb, PgTx, Backend, Postgres);

impl PgDb {
    /// Connects a pool to a URL such as `postgres://user:pass@host/db`.
    pub async fn connect(url: &str) -> Result<Self> {
        let pool = PgPoolOptions::new().connect(url).await.map_err(super::map_err)?;
        Ok(Self::from_pool(pool))
    }
}

type Query<'q> = sqlx::query::Query<'q, Backend, PgArguments>;

fn bind_all<'q>(mut q: Query<'q>, args: &'q [Value]) -> Query<'q> {
    for a in args {
        // A NULL is bound with its column's type: PostgreSQL types every
        // parameter, and a bigint NULL is not assignable to a text column.
        q = match a {
            Value::Null(ty) => match ty {
                ColumnType::Bool => q.bind(None::<bool>),
                ColumnType::SmallInt => q.bind(None::<i16>),
                ColumnType::Int => q.bind(None::<i32>),
                ColumnType::BigInt => q.bind(None::<i64>),
                ColumnType::Real => q.bind(None::<f32>),
                ColumnType::Double => q.bind(None::<f64>),
                ColumnType::Text | ColumnType::Varchar(_) => q.bind(None::<String>),
                ColumnType::Bytes => q.bind(None::<Vec<u8>>),
                ColumnType::Uuid => q.bind(None::<uuid::Uuid>),
                ColumnType::Timestamp => q.bind(None::<chrono::DateTime<chrono::Utc>>),
                ColumnType::DateTime => q.bind(None::<chrono::NaiveDateTime>),
                ColumnType::Date => q.bind(None::<chrono::NaiveDate>),
                ColumnType::Json => q.bind(None::<sqlx::types::Json<serde_json::Value>>),
                ColumnType::Decimal => q.bind(None::<rust_decimal::Decimal>),
            },
            Value::Bool(b) => q.bind(*b),
            Value::I16(n) => q.bind(*n),
            Value::I32(n) => q.bind(*n),
            Value::I64(n) => q.bind(*n),
            Value::F32(f) => q.bind(*f),
            Value::F64(f) => q.bind(*f),
            Value::Text(s) => q.bind(s.as_str()),
            Value::Bytes(b) => q.bind(b.as_slice()),
            Value::Uuid(u) => q.bind(*u),
            Value::Timestamp(t) => q.bind(*t),
            Value::DateTime(t) => q.bind(*t),
            Value::Date(d) => q.bind(*d),
            Value::Json(j) => q.bind(sqlx::types::Json(j)),
            Value::Decimal(d) => q.bind(*d),
        };
    }
    q
}

fn read_row(row: &PgRow) -> Result<Row> {
    let n = row.len();
    let mut out = Vec::with_capacity(n);
    for i in 0..n {
        let raw = row.try_get_raw(i).map_err(super::map_err)?;
        if raw.is_null() {
            out.push(Value::Null(ColumnType::Text));
            continue;
        }
        let ty = raw.type_info().name().to_string();
        let v = match ty.as_str() {
            "BOOL" => Value::Bool(row.try_get(i).map_err(super::map_err)?),
            "INT2" => Value::I16(row.try_get(i).map_err(super::map_err)?),
            "INT4" => Value::I32(row.try_get(i).map_err(super::map_err)?),
            "INT8" => Value::I64(row.try_get(i).map_err(super::map_err)?),
            "FLOAT4" => Value::F32(row.try_get(i).map_err(super::map_err)?),
            "FLOAT8" => Value::F64(row.try_get(i).map_err(super::map_err)?),
            "TEXT" | "VARCHAR" | "BPCHAR" | "NAME" | "CHAR" => {
                Value::Text(row.try_get_unchecked::<String, _>(i).map_err(super::map_err)?)
            }
            "BYTEA" => Value::Bytes(row.try_get(i).map_err(super::map_err)?),
            "UUID" => Value::Uuid(row.try_get(i).map_err(super::map_err)?),
            "TIMESTAMPTZ" => Value::Timestamp(row.try_get(i).map_err(super::map_err)?),
            "TIMESTAMP" => Value::DateTime(row.try_get(i).map_err(super::map_err)?),
            "DATE" => Value::Date(row.try_get(i).map_err(super::map_err)?),
            "JSON" | "JSONB" => Value::Json(
                row.try_get::<sqlx::types::Json<serde_json::Value>, _>(i)
                    .map_err(super::map_err)?
                    .0,
            ),
            "NUMERIC" => Value::Decimal(row.try_get(i).map_err(super::map_err)?),
            "VOID" => Value::Null(ColumnType::Text),
            other => {
                return Err(Error::Decode(DecodeError {
                    column: None,
                    expected: "a type stormbreaker maps",
                    found: format!("PostgreSQL type {other} in column {i}"),
                }))
            }
        };
        out.push(v);
    }
    Ok(out)
}
