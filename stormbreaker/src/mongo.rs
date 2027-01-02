//! MongoDB as a back end, through dbio-mongo (feature `mongo`).
//!
//! MongoDB is a back end, not a dialect: there is no SQL. The same models
//! and the same typed queries are lowered to filter documents instead, and
//! run through [`MongoDb`] (a pool) or [`MongoTx`] (a transaction):
//!
//! ```ignore
//! use stormbreaker::mongo::MongoDb;
//!
//! let db = MongoDb::connect("mongodb://localhost:27017/shop")?;
//! db.migrate(&[User::TABLE])?;                       // validators and indexes
//! let mut u = User { id: uuid::Uuid::new_v4(), email: "a@x".into(), name: None };
//! db.insert(&mut u)?;
//! let found: Vec<User> = db.all(&User::query().filter(User::EMAIL.eq("a@x")))?;
//! db.transaction(|tx| {
//!     tx.update(&User::query().filter(User::ID.eq(u.id)), vec![User::NAME.set(Some("Ada".to_string()))])
//! })?;
//! ```
//!
//! # How a model maps
//!
//! storm's mapping (its `DIALECTS.md`), kept where this port has the
//! construct:
//!
//! - A table is a collection; the primary key is `_id`, which has an index
//!   already. A key the database generates (`auto_increment`) is refused:
//!   MongoDB has no sequence, and a counter document is a race. Use a key
//!   the model supplies, such as a `Uuid`.
//! - [`MongoDb::migrate`] writes each collection a `$jsonSchema` validator
//!   (types, NOT NULL, `max_len`) and its indexes. A unique index on a
//!   soft-delete table covers live documents only, and one over a nullable
//!   column covers documents that hold a value, as SQL's UNIQUE does. CHECK
//!   constraints and full-text indexes are refused; foreign keys are stored
//!   as they are and not enforced.
//! - Filters keep SQL's answer where MongoDB's differs: `ne` and `not_in`
//!   leave out NULLs (`$nin: [v, null]`); `is_null` matches a null or a
//!   missing field; `like` is an anchored regex over escaped text. `not` is
//!   refused, because `$nor` matches a NULL where SQL's NOT does not.
//!   `contains` on an array column matches an element.
//! - Soft delete stamps the server's clock (`$$NOW`), as SQL's does.
//! - Timestamps are BSON datetimes: milliseconds, so a value written and
//!   read back is truncated to the millisecond. A date is midnight UTC.
//!   Decimals are Decimal128 and keep their scale.
//! - Ascending order puts NULLs first, MongoDB's fixed placement.
//! - Transactions need a replica set or a mongos; a standalone server
//!   refuses them.
//!
//! Only unsharded models run here: a model with a `#[storm(shard_key)]`
//! field is a compile error, since MongoDB spreads data across nodes
//! itself, and a [`Set`](crate::shard::Set) routes SQL executors only.
//!
//! Joins, grouping, unions, eager loading, upserts, row locks and
//! `copy_from` are not lowered yet. Lifecycle hooks run with an executor
//! that refuses SQL statements.

use std::cell::RefCell;

use dbio_mongo::bson::{Binary, Bson, DateTime, Decimal128, Doc, Document, Null, Regex, ToBson, Writer};
use dbio_mongo::{FindOptions, Pool, PoolConfig};

use crate::aio::Offline;
use crate::dialect::Postgres;
use crate::error::{ConstraintError, ConstraintKind, DecodeError, Error, Result};
use crate::model::Model;
use crate::query::{Assign, CmpOp, Columns, Deleted, Expr, Select};
use crate::schema::{ColumnDef, ColumnType, TableDef};
use crate::shard::Unsharded;
use crate::value::{Row, SqlType, Value};

/// How many documents one insert command carries.
const INSERT_CHUNK: usize = 1000;

/// An owned BSON value, built from a [`Value`] or a filter.
#[derive(Debug, Clone, PartialEq)]
enum B {
    Null,
    Bool(bool),
    I32(i32),
    I64(i64),
    F64(f64),
    Str(String),
    Bin(u8, Vec<u8>),
    Date(i64),
    Dec([u8; 16]),
    Doc(D),
    Arr(Vec<B>),
    Regex(String, String),
}

/// An owned document, its fields in order.
#[derive(Debug, Clone, Default, PartialEq)]
struct D(Vec<(String, B)>);

impl D {
    fn with(mut self, k: impl Into<String>, v: B) -> Self {
        self.0.push((k.into(), v));
        self
    }

    fn one(k: impl Into<String>, v: B) -> Self {
        D::default().with(k, v)
    }
}

impl Document for D {
    fn write_fields(&self, w: &mut Writer<'_>) {
        for (k, v) in &self.0 {
            v.write_bson(k, w);
        }
    }
}

impl ToBson for D {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        w.document(key, self)
    }
}

impl ToBson for B {
    fn write_bson(&self, key: &str, w: &mut Writer<'_>) {
        match self {
            B::Null => Null.write_bson(key, w),
            B::Bool(x) => x.write_bson(key, w),
            B::I32(x) => x.write_bson(key, w),
            B::I64(x) => x.write_bson(key, w),
            B::F64(x) => x.write_bson(key, w),
            B::Str(x) => x.write_bson(key, w),
            B::Bin(subtype, bytes) => Binary {
                subtype: *subtype,
                bytes,
            }
            .write_bson(key, w),
            B::Date(ms) => DateTime(*ms).write_bson(key, w),
            B::Dec(d) => Decimal128(*d).write_bson(key, w),
            B::Doc(d) => d.write_bson(key, w),
            B::Arr(items) => items.write_bson(key, w),
            B::Regex(pattern, options) => Regex { pattern, options }.write_bson(key, w),
        }
    }
}

// ---------------------------------------------------------------------
// Values to BSON and back.

fn to_b(v: &Value) -> Result<B> {
    Ok(match v {
        Value::Null(_) => B::Null,
        Value::Bool(x) => B::Bool(*x),
        Value::I16(x) => B::I32(i32::from(*x)),
        Value::I32(x) => B::I32(*x),
        Value::I64(x) => B::I64(*x),
        Value::F32(x) => B::F64(f64::from(*x)),
        Value::F64(x) => B::F64(*x),
        Value::Text(s) => B::Str(s.clone()),
        Value::Bytes(b) => B::Bin(0, b.clone()),
        Value::Uuid(u) => B::Bin(4, u.as_bytes().to_vec()),
        Value::Timestamp(t) => B::Date(t.timestamp_millis()),
        Value::DateTime(t) => B::Date(t.and_utc().timestamp_millis()),
        Value::Date(d) => B::Date(d.and_time(chrono::NaiveTime::MIN).and_utc().timestamp_millis()),
        Value::Json(j) => json_to_b(j),
        Value::Decimal(d) => B::Dec(decimal128(d)),
        Value::Array(_, items) => B::Arr(items.iter().map(to_b).collect::<Result<_>>()?),
    })
}

fn json_to_b(j: &serde_json::Value) -> B {
    match j {
        serde_json::Value::Null => B::Null,
        serde_json::Value::Bool(b) => B::Bool(*b),
        serde_json::Value::Number(n) => match n.as_i64() {
            Some(i) => B::I64(i),
            None => B::F64(n.as_f64().unwrap_or(f64::NAN)),
        },
        serde_json::Value::String(s) => B::Str(s.clone()),
        serde_json::Value::Array(a) => B::Arr(a.iter().map(json_to_b).collect()),
        serde_json::Value::Object(o) => B::Doc(D(o.iter().map(|(k, v)| (k.clone(), json_to_b(v))).collect())),
    }
}

/// A decimal as IEEE 754-2008 decimal128 (binary integer decimal), bytes
/// little-endian: sign, exponent biased by 6176, a 113-bit coefficient.
fn decimal128(d: &rust_decimal::Decimal) -> [u8; 16] {
    let coefficient = d.mantissa().unsigned_abs();
    let exponent = 6176u128 - u128::from(d.scale());
    let mut bits = (exponent << 113) | coefficient;
    if d.is_sign_negative() {
        bits |= 1 << 127;
    }
    bits.to_le_bytes()
}

fn from_decimal128(b: [u8; 16]) -> Option<rust_decimal::Decimal> {
    let bits = u128::from_le_bytes(b);
    let negative = bits >> 127 == 1;
    // `11` in the two bits after the sign: infinity, NaN or a coefficient
    // past 34 digits, none of which a Decimal holds.
    if (bits >> 125) & 0b11 == 0b11 {
        return None;
    }
    let exponent = ((bits >> 113) & 0x3fff) as i64 - 6176;
    let mut coefficient = bits & ((1u128 << 113) - 1);
    let mut scale = -exponent;
    while scale < 0 {
        coefficient = coefficient.checked_mul(10)?;
        scale += 1;
    }
    while scale > 28 && coefficient.is_multiple_of(10) && coefficient != 0 {
        coefficient /= 10;
        scale -= 1;
    }
    if scale > 28 && coefficient == 0 {
        scale = 28;
    }
    let mantissa = i128::try_from(coefficient).ok()?;
    let d = rust_decimal::Decimal::try_from_i128_with_scale(if negative { -mantissa } else { mantissa }, scale as u32)
        .ok()?;
    Some(d)
}

fn bson_name(b: &Bson<'_>) -> String {
    match b {
        Bson::Double(_) => "a double",
        Bson::String(_) => "a string",
        Bson::Document(_) => "a document",
        Bson::Array(_) => "an array",
        Bson::Binary(_) => "binary data",
        Bson::ObjectId(_) => "an ObjectId",
        Bson::Boolean(_) => "a boolean",
        Bson::DateTime(_) => "a datetime",
        Bson::Null => "null",
        Bson::Int32(_) => "an int32",
        Bson::Int64(_) => "an int64",
        Bson::Decimal128(_) => "a decimal128",
        _ => "another BSON type",
    }
    .to_string()
}

fn bson_to_json(b: Bson<'_>) -> Option<serde_json::Value> {
    Some(match b {
        Bson::Null => serde_json::Value::Null,
        Bson::Boolean(x) => serde_json::Value::Bool(x),
        Bson::Int32(x) => serde_json::Value::from(x),
        Bson::Int64(x) => serde_json::Value::from(x),
        Bson::Double(x) => serde_json::Value::from(x),
        Bson::String(s) => serde_json::Value::String(s.to_string()),
        Bson::Array(a) => {
            serde_json::Value::Array(a.iter().map(|x| x.ok().and_then(bson_to_json)).collect::<Option<_>>()?)
        }
        Bson::Document(d) => {
            let mut m = serde_json::Map::new();
            for f in d.iter() {
                let (k, v) = f.ok()?;
                m.insert(k.to_string(), bson_to_json(v)?);
            }
            serde_json::Value::Object(m)
        }
        Bson::Decimal128(d) => serde_json::Value::from(from_decimal128(d.0)?.to_string().parse::<f64>().ok()?),
        _ => return None,
    })
}

fn read_value(b: Option<Bson<'_>>, ty: ColumnType, column: &'static str) -> Result<Value> {
    let Some(b) = b else {
        return Ok(Value::Null(ty));
    };
    let bad = |expected: &'static str| {
        Error::Decode(DecodeError {
            column: Some(column),
            expected,
            found: bson_name(&b),
        })
    };
    let int = |b: &Bson<'_>| match b {
        Bson::Int32(x) => Some(i64::from(*x)),
        Bson::Int64(x) => Some(*x),
        _ => None,
    };
    if matches!(b, Bson::Null) {
        return Ok(Value::Null(ty));
    }
    Ok(match ty {
        ColumnType::Bool => match b {
            Bson::Boolean(x) => Value::Bool(x),
            _ => return Err(bad("a boolean")),
        },
        ColumnType::SmallInt => Value::I16(
            int(&b)
                .and_then(|x| i16::try_from(x).ok())
                .ok_or_else(|| bad("a 16-bit integer"))?,
        ),
        ColumnType::Int => Value::I32(
            int(&b)
                .and_then(|x| i32::try_from(x).ok())
                .ok_or_else(|| bad("a 32-bit integer"))?,
        ),
        ColumnType::BigInt => Value::I64(int(&b).ok_or_else(|| bad("an integer"))?),
        ColumnType::Real => match b {
            Bson::Double(x) => Value::F32(x as f32),
            _ => return Err(bad("a double")),
        },
        ColumnType::Double => match b {
            Bson::Double(x) => Value::F64(x),
            _ => return Err(bad("a double")),
        },
        ColumnType::Text | ColumnType::Varchar(_) | ColumnType::TsVector => match b {
            Bson::String(s) => Value::Text(s.to_string()),
            _ => return Err(bad("a string")),
        },
        ColumnType::Bytes => match b {
            Bson::Binary(x) => Value::Bytes(x.bytes.to_vec()),
            _ => return Err(bad("binary data")),
        },
        ColumnType::Uuid => match b {
            Bson::Binary(x) if x.bytes.len() == 16 => {
                Value::Uuid(uuid::Uuid::from_slice(x.bytes).map_err(|_| bad("a uuid"))?)
            }
            _ => return Err(bad("a uuid")),
        },
        ColumnType::Timestamp | ColumnType::DateTime | ColumnType::Date => match b {
            Bson::DateTime(DateTime(ms)) => {
                let t = chrono::DateTime::from_timestamp_millis(ms).ok_or_else(|| bad("a datetime"))?;
                match ty {
                    ColumnType::Timestamp => Value::Timestamp(t),
                    ColumnType::DateTime => Value::DateTime(t.naive_utc()),
                    _ => Value::Date(t.date_naive()),
                }
            }
            _ => return Err(bad("a datetime")),
        },
        ColumnType::Json => Value::Json(bson_to_json(b).ok_or_else(|| bad("a JSON value"))?),
        ColumnType::Decimal => match b {
            Bson::Decimal128(d) => Value::Decimal(from_decimal128(d.0).ok_or_else(|| bad("a decimal"))?),
            _ => return Err(bad("a decimal128")),
        },
        ColumnType::Array(e) => match b {
            Bson::Array(a) => {
                let mut items = Vec::with_capacity(a.len());
                for x in a.iter() {
                    let x = x.map_err(|e| Error::Driver(Box::new(e)))?;
                    if matches!(x, Bson::Null) {
                        return Err(bad("an array with no NULL element"));
                    }
                    items.push(read_value(Some(x), e.column_type(), column)?);
                }
                Value::Array(e, items)
            }
            _ => return Err(bad("an array")),
        },
    })
}

// ---------------------------------------------------------------------
// Models to documents and back.

fn field(c: &ColumnDef) -> &str {
    if c.primary_key {
        "_id"
    } else {
        c.name
    }
}

/// The key column, refusing what MongoDB cannot store as `_id`.
fn key_of(t: &TableDef) -> Result<(usize, &'static ColumnDef)> {
    let keys: Vec<_> = t.columns.iter().enumerate().filter(|(_, c)| c.primary_key).collect();
    match keys.as_slice() {
        [(_, c)] if c.auto_increment => Err(Error::Unsupported(format!(
            "{}.{}: MongoDB generates no keys (no sequence; a counter document is a race); supply the key, \
             such as a Uuid",
            t.name, c.name
        ))),
        [(i, c)] => Ok((*i, c)),
        [] => Err(Error::Unsupported(format!("{} has no primary key", t.name))),
        _ => Err(Error::Unsupported(format!(
            "{}: a composite primary key is not lowered to MongoDB yet",
            t.name
        ))),
    }
}

fn to_doc<M: Model<Shard = Unsharded>>(m: &M) -> Result<D> {
    let t = M::TABLE;
    key_of(t)?;
    let mut d = D::default();
    for (c, v) in t.columns.iter().zip(m.to_values()) {
        d.0.push((field(c).to_string(), to_b(&v)?));
    }
    Ok(d)
}

fn from_doc<M: Model<Shard = Unsharded>>(doc: &Doc<'_>, cols: &[usize]) -> Result<Row> {
    let t = M::TABLE;
    let mut row = Vec::with_capacity(cols.len());
    for &i in cols {
        let c = &t.columns[i];
        let b = doc.value(field(c)).map_err(|e| Error::Driver(Box::new(e)))?;
        row.push(read_value(b, c.ty, c.name)?);
    }
    Ok(row)
}

// ---------------------------------------------------------------------
// Queries to filters.

fn nothing() -> D {
    D::one("_id", B::Doc(D::one("$in", B::Arr(Vec::new()))))
}

/// `%` and `_` to their regex, everything else literal, anchored.
fn like_regex(pattern: &str) -> String {
    let mut r = String::from("^");
    for ch in pattern.chars() {
        match ch {
            '%' => r.push_str(".*"),
            '_' => r.push('.'),
            c if "\\^$.|?*+()[]{}".contains(c) => {
                r.push('\\');
                r.push(c);
            }
            c => r.push(c),
        }
    }
    r.push('$');
    r
}

fn lower(t: &TableDef, e: &Expr) -> Result<D> {
    let f = |col: usize| field(&t.columns[col]).to_string();
    Ok(match e {
        Expr::Cmp { col, op, arg } => {
            let name = f(*col);
            match (op, arg.is_null()) {
                (CmpOp::Eq, true) => D::one(name, B::Null),
                (CmpOp::Ne, true) => D::one(name, B::Doc(D::one("$ne", B::Null))),
                (_, true) => nothing(),
                (CmpOp::Eq, false) => D::one(name, B::Doc(D::one("$eq", to_b(arg)?))),
                // SQL's <> is UNKNOWN for a NULL; MongoDB's $ne matches one.
                (CmpOp::Ne, false) => D::one(name, B::Doc(D::one("$nin", B::Arr(vec![to_b(arg)?, B::Null])))),
                (CmpOp::Lt, _) => D::one(name, B::Doc(D::one("$lt", to_b(arg)?))),
                (CmpOp::Le, _) => D::one(name, B::Doc(D::one("$lte", to_b(arg)?))),
                (CmpOp::Gt, _) => D::one(name, B::Doc(D::one("$gt", to_b(arg)?))),
                (CmpOp::Ge, _) => D::one(name, B::Doc(D::one("$gte", to_b(arg)?))),
                (CmpOp::Like, _) => {
                    let Value::Text(p) = arg else {
                        return Err(Error::Unsupported("LIKE takes text".into()));
                    };
                    D::one(name, B::Regex(like_regex(p), "s".into()))
                }
            }
        }
        Expr::In { col, args, negated } => {
            let list = B::Arr(args.iter().map(to_b).collect::<Result<_>>()?);
            if *negated {
                D::one(f(*col), B::Doc(D::one("$nin", list).with("$ne", B::Null)))
            } else {
                D::one(f(*col), B::Doc(D::one("$in", list)))
            }
        }
        Expr::Null { col, negated: false } => D::one(f(*col), B::Null),
        Expr::Null { col, negated: true } => D::one(f(*col), B::Doc(D::one("$ne", B::Null))),
        Expr::And(xs) => D::one(
            "$and",
            B::Arr(xs.iter().map(|x| lower(t, x).map(B::Doc)).collect::<Result<_>>()?),
        ),
        Expr::Or(xs) => D::one(
            "$or",
            B::Arr(xs.iter().map(|x| lower(t, x).map(B::Doc)).collect::<Result<_>>()?),
        ),
        Expr::Not(_) => {
            return Err(Error::Unsupported(
                "NOT on MongoDB: $nor matches a NULL where SQL's NOT does not; state the negation directly".into(),
            ))
        }
        Expr::Match { .. } => return Err(Error::Unsupported("full-text search on MongoDB".into())),
        Expr::Contains { col, arg } => D::one(f(*col), B::Doc(D::one("$eq", to_b(arg)?))),
    })
}

/// The query's filter with soft delete applied, as `mode` says.
fn filter_of<M: Model<Shard = Unsharded>>(q: &Select<M>, mode: Deleted) -> Result<D> {
    let t = M::TABLE;
    if q.is_locking() {
        return Err(Error::Unsupported("row locks on MongoDB".into()));
    }
    let mut parts = Vec::new();
    if let Some(c) = t.soft_delete() {
        match mode {
            Deleted::Exclude => parts.push(B::Doc(D::one(c.name, B::Null))),
            Deleted::Only => parts.push(B::Doc(D::one(c.name, B::Doc(D::one("$ne", B::Null))))),
            Deleted::Include => {}
        }
    }
    if let Some(e) = q.filter_expr() {
        parts.push(B::Doc(lower(t, e)?));
    }
    Ok(match parts.len() {
        0 => D::default(),
        1 => match parts.pop() {
            Some(B::Doc(d)) => d,
            _ => D::default(),
        },
        _ => D::one("$and", B::Arr(parts)),
    })
}

fn sort_of<M: Model<Shard = Unsharded>>(q: &Select<M>) -> D {
    D(q.order_terms()
        .iter()
        .map(|(i, desc)| {
            (
                field(&M::TABLE.columns[*i]).to_string(),
                B::I32(if *desc { -1 } else { 1 }),
            )
        })
        .collect())
}

// ---------------------------------------------------------------------
// Errors.

fn map_err(e: dbio_mongo::Error) -> Error {
    let (code, message) = match &e {
        dbio_mongo::Error::Write(w) => (w.code, w.message.clone()),
        dbio_mongo::Error::Db(d) => (d.code, d.message.clone()),
        _ => return Error::Driver(Box::new(e)),
    };
    let kind = match code {
        11000 | 11001 => ConstraintKind::Unique,
        121 => ConstraintKind::Check,
        _ => return Error::Driver(Box::new(e)),
    };
    let constraint = message
        .split_once("index: ")
        .and_then(|(_, rest)| rest.split_whitespace().next())
        .map(str::to_string);
    Error::Constraint(ConstraintError {
        kind,
        constraint,
        message,
    })
}

fn pool_err(e: dbio_mongo::PoolError<dbio_mongo::Error>) -> Error {
    match e {
        dbio_mongo::PoolError::Connect(e) => map_err(e),
        e => Error::Driver(e.to_string().into()),
    }
}

// ---------------------------------------------------------------------
// The commands, on a pool or in a transaction.

/// A filter and how to read what it matches.
struct Find<'a> {
    filter: &'a D,
    sort: Option<&'a D>,
    projection: Option<&'a D>,
    skip: u64,
    limit: u64,
}

trait Docs {
    fn find(&self, coll: &str, f: &Find<'_>, each: &mut dyn FnMut(&Doc<'_>) -> Result<()>) -> Result<()>;
    fn count(&self, coll: &str, filter: &D) -> Result<u64>;
    fn insert(&self, coll: &str, docs: &[D]) -> Result<u64>;
    /// Matched, not modified: SQL counts the rows a WHERE found.
    fn update(&self, coll: &str, filter: &D, update: &B) -> Result<u64>;
    fn delete(&self, coll: &str, filter: &D) -> Result<u64>;
}

macro_rules! docs_body {
    ($coll:ident, $self:ident, $name:ident) => {
        fn find(&$self, $name: &str, f: &Find<'_>, each: &mut dyn FnMut(&Doc<'_>) -> Result<()>) -> Result<()> {
            docs_body!(@coll $coll, $self, $name, c);
            let opts = FindOptions {
                sort: f.sort.map(|s| s as &dyn Document),
                projection: f.projection.map(|s| s as &dyn Document),
                skip: f.skip,
                limit: f.limit,
                ..FindOptions::default()
            };
            let mut cur = c.find_with(f.filter, &opts).map_err(map_err)?;
            while let Some(d) = cur.next().map_err(map_err)? {
                each(&d)?;
            }
            Ok(())
        }

        fn count(&$self, $name: &str, filter: &D) -> Result<u64> {
            docs_body!(@coll $coll, $self, $name, c);
            c.count(filter).map_err(map_err)
        }

        fn insert(&$self, $name: &str, docs: &[D]) -> Result<u64> {
            docs_body!(@coll $coll, $self, $name, c);
            c.insert_many(docs.iter()).map_err(map_err)
        }

        fn update(&$self, $name: &str, filter: &D, update: &B) -> Result<u64> {
            docs_body!(@coll $coll, $self, $name, c);
            Ok(c.update_many(filter, update).map_err(map_err)?.matched)
        }

        fn delete(&$self, $name: &str, filter: &D) -> Result<u64> {
            docs_body!(@coll $coll, $self, $name, c);
            c.delete_many(filter).map_err(map_err)
        }
    };
    (@coll pool, $self:ident, $name:ident, $c:ident) => {
        let mut conn = $self.pool.get().map_err(pool_err)?;
        let mut $c = conn.collection(&$self.db, $name);
    };
    (@coll tx, $self:ident, $name:ident, $c:ident) => {
        let mut tx = $self.tx.borrow_mut();
        let mut $c = tx.collection(&$self.db, $name);
    };
}

/// A pool of connections to one MongoDB database: the one the URL names.
#[derive(Clone)]
pub struct MongoDb {
    pool: Pool,
    db: String,
}

impl std::fmt::Debug for MongoDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "MongoDb({:?})", self.db)
    }
}

impl Docs for MongoDb {
    docs_body!(pool, self, coll);
}

/// A transaction on one connection: see [`MongoDb::transaction`].
pub struct MongoTx<'t> {
    tx: RefCell<dbio_mongo::Transaction<'t>>,
    db: String,
}

impl std::fmt::Debug for MongoTx<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "MongoTx({:?})", self.db)
    }
}

impl Docs for MongoTx<'_> {
    docs_body!(tx, self, coll);
}

impl MongoDb {
    /// Connects a pool to a URL such as `mongodb://user:pass@host/shop`,
    /// opening the first connection now. The URL's database is the one
    /// every model's collection lives in.
    pub fn connect(url: &str) -> Result<Self> {
        Self::connect_with(url, PoolConfig::default())
    }

    /// Connects with your own pool settings.
    pub fn connect_with(url: &str, config: PoolConfig) -> Result<Self> {
        let pool = dbio_mongo::pool(url, config).map_err(map_err)?;
        let db = pool.get().map_err(pool_err)?.default_db().to_string();
        Ok(MongoDb { pool, db })
    }

    /// The underlying dbio pool.
    pub fn pool(&self) -> &Pool {
        &self.pool
    }

    /// The database the collections live in.
    pub fn database(&self) -> &str {
        &self.db
    }

    /// Runs `f` in a transaction: committed when it returns `Ok`, aborted
    /// when it returns an error. Needs a replica set or a mongos.
    pub fn transaction<T>(&self, f: impl FnOnce(&MongoTx<'_>) -> Result<T>) -> Result<T> {
        let mut conn = self.pool.get().map_err(pool_err)?;
        let tx = conn.transaction().map_err(map_err)?;
        let tx = MongoTx {
            tx: RefCell::new(tx),
            db: self.db.clone(),
        };
        match f(&tx) {
            Ok(v) => {
                tx.tx.into_inner().commit().map_err(map_err)?;
                Ok(v)
            }
            Err(e) => {
                let _ = tx.tx.into_inner().abort();
                Err(e)
            }
        }
    }

    /// Drops each model's collection, documents and indexes with it. A
    /// collection that does not exist is skipped.
    pub fn drop(&self, models: &[&TableDef]) -> Result<()> {
        let mut conn = self.pool.get().map_err(pool_err)?;
        for t in models {
            match conn.run_command(&self.db, &D::one("drop", B::Str(t.name.to_string()))) {
                Ok(_) => {}
                Err(dbio_mongo::Error::Db(e)) if e.code == 26 => {}
                Err(e) => return Err(map_err(e)),
            }
        }
        Ok(())
    }

    /// Creates each model's collection with a `$jsonSchema` validator, or
    /// updates the validator of one that exists, and creates its indexes.
    /// Safe to run at every start-up.
    pub fn migrate(&self, models: &[&TableDef]) -> Result<()> {
        let mut conn = self.pool.get().map_err(pool_err)?;
        for t in models {
            let validator = validator(t)?;
            let create = D::one("create", B::Str(t.name.to_string()))
                .with("validator", B::Doc(validator.clone()))
                .with("validationLevel", B::Str("strict".into()))
                .with("validationAction", B::Str("error".into()));
            match conn.run_command(&self.db, &create) {
                Ok(_) => {}
                Err(dbio_mongo::Error::Db(e)) if e.code == 48 => {
                    let modify = D::one("collMod", B::Str(t.name.to_string()))
                        .with("validator", B::Doc(validator))
                        .with("validationLevel", B::Str("strict".into()))
                        .with("validationAction", B::Str("error".into()));
                    conn.run_command(&self.db, &modify).map_err(map_err)?;
                }
                Err(e) => return Err(map_err(e)),
            }
            let indexes = indexes(t)?;
            if !indexes.is_empty() {
                let cmd = D::one("createIndexes", B::Str(t.name.to_string())).with("indexes", B::Arr(indexes));
                conn.run_command(&self.db, &cmd).map_err(map_err)?;
            }
        }
        Ok(())
    }
}

fn bson_type(ty: ColumnType) -> Option<&'static str> {
    Some(match ty {
        ColumnType::Bool => "bool",
        ColumnType::SmallInt | ColumnType::Int => "int",
        ColumnType::BigInt => "long",
        ColumnType::Real | ColumnType::Double => "double",
        ColumnType::Text | ColumnType::Varchar(_) | ColumnType::TsVector => "string",
        ColumnType::Bytes | ColumnType::Uuid => "binData",
        ColumnType::Timestamp | ColumnType::DateTime | ColumnType::Date => "date",
        ColumnType::Json => return None,
        ColumnType::Decimal => "decimal",
        ColumnType::Array(_) => "array",
    })
}

fn validator(t: &TableDef) -> Result<D> {
    key_of(t)?;
    if let Some(c) = t.checks.first() {
        return Err(Error::Unsupported(format!(
            "{}: CHECK constraint {} is SQL text, which MongoDB cannot evaluate",
            t.name, c.name
        )));
    }
    let mut props = D::default();
    let mut required = Vec::new();
    for c in t.columns {
        let mut p = D::default();
        if let Some(bt) = bson_type(c.ty) {
            p = if c.nullable {
                p.with("bsonType", B::Arr(vec![B::Str(bt.into()), B::Str("null".into())]))
            } else {
                p.with("bsonType", B::Str(bt.into()))
            };
        } else if !c.nullable {
            p = p.with("not", B::Doc(D::one("bsonType", B::Str("null".into()))));
        }
        if let ColumnType::Varchar(n) = c.ty {
            p = p.with("maxLength", B::I64(i64::from(n)));
        }
        if let ColumnType::Array(e) = c.ty {
            if let Some(bt) = bson_type(e.column_type()) {
                p = p.with("items", B::Doc(D::one("bsonType", B::Str(bt.into()))));
            }
        }
        // Every field is written, a NULL as an explicit null.
        required.push(B::Str(field(c).to_string()));
        props.0.push((field(c).to_string(), B::Doc(p)));
    }
    Ok(D::one(
        "$jsonSchema",
        B::Doc(
            D::one("bsonType", B::Str("object".into()))
                .with("required", B::Arr(required))
                .with("properties", B::Doc(props)),
        ),
    ))
}

fn indexes(t: &TableDef) -> Result<Vec<B>> {
    let table = t.to_table();
    let col = |name: &str| t.columns.iter().find(|c| c.name == name);
    let mut out = Vec::new();
    for i in &table.indexes {
        if i.full_text {
            return Err(Error::Unsupported(format!(
                "{}: full-text index {} on MongoDB",
                t.name, i.name
            )));
        }
        let mut keys = D::default();
        let mut partial = Vec::new();
        for c in &i.columns {
            let def = col(c).ok_or_else(|| Error::Unsupported(format!("{}: no column {c}", t.name)))?;
            keys.0.push((field(def).to_string(), B::I32(1)));
            // MongoDB indexes a missing field as null and admits one such
            // document; SQL's UNIQUE admits any number of NULLs.
            if i.unique && def.nullable {
                if let Some(bt) = bson_type(def.ty) {
                    partial.push((field(def).to_string(), B::Doc(D::one("$type", B::Str(bt.into())))));
                }
            }
        }
        if let Some(pred) = &i.predicate {
            // The only predicate a model declares: live rows of a
            // soft-delete table.
            match t.soft_delete() {
                Some(c) if pred == &format!("{} IS NULL", c.name) => partial.push((c.name.to_string(), B::Null)),
                _ => {
                    return Err(Error::Unsupported(format!(
                        "{}: index {} has a predicate MongoDB cannot state",
                        t.name, i.name
                    )))
                }
            }
        }
        let mut spec = D::one("key", B::Doc(keys))
            .with("name", B::Str(i.name.clone()))
            .with("unique", B::Bool(i.unique));
        if !partial.is_empty() {
            spec = spec.with("partialFilterExpression", B::Doc(D(partial)));
        }
        out.push(B::Doc(spec));
    }
    Ok(out)
}

// ---------------------------------------------------------------------
// The operations, written once over both.

fn hooks() -> Offline<Postgres> {
    Offline::new()
}

fn all<M: Model<Shard = Unsharded>, X: Docs>(x: &X, q: &Select<M>) -> Result<Vec<M>> {
    let rows = rows(x, q, &(0..M::TABLE.columns.len()).collect::<Vec<_>>())?;
    let h = hooks();
    let mut out = Vec::with_capacity(rows.len());
    for r in rows {
        let mut m = M::from_row(r)?;
        m.__after_find(&h)?;
        out.push(m);
    }
    Ok(out)
}

fn rows<M: Model<Shard = Unsharded>, X: Docs>(x: &X, q: &Select<M>, cols: &[usize]) -> Result<Vec<Row>> {
    let filter = filter_of(q, q.deleted_mode())?;
    let sort = sort_of(q);
    let all_columns = cols.len() == M::TABLE.columns.len();
    let projection = if all_columns {
        None
    } else {
        let mut p = D::default();
        if !cols.iter().any(|i| M::TABLE.columns[*i].primary_key) {
            p.0.push(("_id".into(), B::I32(0)));
        }
        for i in cols {
            p.0.push((field(&M::TABLE.columns[*i]).to_string(), B::I32(1)));
        }
        Some(p)
    };
    let (limit, offset) = q.page();
    let mut out = Vec::new();
    x.find(
        M::TABLE.name,
        &Find {
            filter: &filter,
            sort: (!sort.0.is_empty()).then_some(&sort),
            projection: projection.as_ref(),
            skip: offset.unwrap_or(0),
            limit: limit.unwrap_or(0),
        },
        &mut |d| {
            out.push(from_doc::<M>(d, cols)?);
            Ok(())
        },
    )?;
    if limit == Some(0) {
        out.clear();
    }
    Ok(out)
}

fn count<M: Model<Shard = Unsharded>, X: Docs>(x: &X, q: &Select<M>) -> Result<i64> {
    let n = x.count(M::TABLE.name, &filter_of(q, q.deleted_mode())?)?;
    let (limit, offset) = q.page();
    let n = n.saturating_sub(offset.unwrap_or(0));
    let n = limit.map_or(n, |l| n.min(l));
    i64::try_from(n).map_err(|_| Error::Unsupported("a count past i64::MAX".into()))
}

fn require_filter<M: Model<Shard = Unsharded>>(q: &Select<M>, what: &str) -> Result<()> {
    if q.filter_expr().is_none() {
        return Err(Error::Unsupported(format!("{what} with no filter")));
    }
    Ok(())
}

fn set_doc<M: Model<Shard = Unsharded>>(set: &[(usize, B)]) -> B {
    B::Doc(D::one(
        "$set",
        B::Doc(D(set
            .iter()
            .map(|(i, v)| (field(&M::TABLE.columns[*i]).to_string(), v.clone()))
            .collect())),
    ))
}

fn update_where<M: Model<Shard = Unsharded>, X: Docs>(x: &X, q: &Select<M>, set: &[Assign<M>]) -> Result<u64> {
    require_filter(q, "UPDATE")?;
    if set.is_empty() {
        return Ok(0);
    }
    let vals = set
        .iter()
        .map(|a| {
            let (i, v) = a.parts();
            if M::TABLE.columns[i].primary_key {
                return Err(Error::Unsupported("MongoDB's _id cannot change".into()));
            }
            Ok((i, to_b(v)?))
        })
        .collect::<Result<Vec<_>>>()?;
    x.update(M::TABLE.name, &filter_of(q, Deleted::Exclude)?, &set_doc::<M>(&vals))
}

/// `$set` of the soft-delete column to the server's clock.
fn stamp_now(c: &ColumnDef) -> B {
    B::Arr(vec![B::Doc(D::one(
        "$set",
        B::Doc(D::one(c.name, B::Str("$$NOW".into()))),
    ))])
}

fn delete_where<M: Model<Shard = Unsharded>, X: Docs>(x: &X, q: &Select<M>, all: bool, force: bool) -> Result<u64> {
    if !all {
        require_filter(q, "DELETE")?;
    }
    match M::TABLE.soft_delete() {
        Some(c) if !force => x.update(M::TABLE.name, &filter_of(q, Deleted::Exclude)?, &stamp_now(c)),
        _ => x.delete(M::TABLE.name, &filter_of(q, Deleted::Include)?),
    }
}

fn restore_where<M: Model<Shard = Unsharded>, X: Docs>(x: &X, q: &Select<M>) -> Result<u64> {
    let c = M::TABLE
        .soft_delete()
        .ok_or_else(|| Error::Unsupported(format!("{} has no soft_delete column", M::TABLE.name)))?;
    x.update(
        M::TABLE.name,
        &filter_of(q, Deleted::Only)?,
        &B::Doc(D::one("$set", B::Doc(D::one(c.name, B::Null)))),
    )
}

fn by_key<M: Model<Shard = Unsharded>>(m: &M) -> Result<D> {
    let (ki, _) = key_of(M::TABLE)?;
    Ok(D::one("_id", to_b(&m.to_values().swap_remove(ki))?))
}

fn insert<M: Model<Shard = Unsharded>, X: Docs>(x: &X, rows: &mut [M]) -> Result<()> {
    let h = hooks();
    for r in rows.iter_mut() {
        r.__before_create(&h)?;
    }
    let docs = rows.iter().map(to_doc).collect::<Result<Vec<_>>>()?;
    for chunk in docs.chunks(INSERT_CHUNK) {
        x.insert(M::TABLE.name, chunk)?;
    }
    for r in rows.iter_mut() {
        r.__after_create(&h)?;
    }
    Ok(())
}

fn find<M: Model<Shard = Unsharded>, X: Docs>(x: &X, key: Value) -> Result<Option<M>> {
    let t = M::TABLE;
    key_of(t)?;
    let mut filter = D::one("_id", to_b(&key)?);
    if let Some(c) = t.soft_delete() {
        filter = filter.with(c.name, B::Null);
    }
    let cols: Vec<usize> = (0..t.columns.len()).collect();
    let mut found = None;
    x.find(
        t.name,
        &Find {
            filter: &filter,
            sort: None,
            projection: None,
            skip: 0,
            limit: 1,
        },
        &mut |d| {
            found = Some(from_doc::<M>(d, &cols)?);
            Ok(())
        },
    )?;
    let mut found = found.map(M::from_row).transpose()?;
    if let Some(m) = &mut found {
        m.__after_find(&hooks())?;
    }
    Ok(found)
}

fn update_row<M: Model<Shard = Unsharded>, X: Docs>(x: &X, m: &mut M, cols: Option<&[usize]>) -> Result<u64> {
    let (ki, _) = key_of(M::TABLE)?;
    let h = hooks();
    m.__before_update(&h)?;
    let values = m.to_values();
    let idx: Vec<usize> = match cols {
        Some(c) => c.iter().copied().filter(|i| *i != ki).collect(),
        None => (0..values.len()).filter(|i| *i != ki).collect(),
    };
    let n = if idx.is_empty() {
        0
    } else {
        let set = idx
            .iter()
            .map(|i| Ok((*i, to_b(&values[*i])?)))
            .collect::<Result<Vec<_>>>()?;
        x.update(M::TABLE.name, &by_key(m)?, &set_doc::<M>(&set))?
    };
    m.__after_update(&h)?;
    Ok(n)
}

fn delete_row<M: Model<Shard = Unsharded>, X: Docs>(x: &X, m: &M, force: bool) -> Result<u64> {
    let h = hooks();
    let filter = by_key(m)?;
    m.__before_delete(&h)?;
    let n = match M::TABLE.soft_delete() {
        Some(c) if !force => x.update(M::TABLE.name, &filter.with(c.name, B::Null), &stamp_now(c))?,
        _ => x.delete(M::TABLE.name, &filter)?,
    };
    m.__after_delete(&h)?;
    Ok(n)
}

fn restore_row<M: Model<Shard = Unsharded>, X: Docs>(x: &X, m: &M) -> Result<u64> {
    let c = M::TABLE
        .soft_delete()
        .ok_or_else(|| Error::Unsupported(format!("{} has no soft_delete column", M::TABLE.name)))?;
    x.update(
        M::TABLE.name,
        &by_key(m)?.with(c.name, B::Doc(D::one("$ne", B::Null))),
        &B::Doc(D::one("$set", B::Doc(D::one(c.name, B::Null)))),
    )
}

macro_rules! ops {
    () => {
        /// Every matching document, as models: [`Select::all`].
        pub fn all<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<Vec<M>> {
            all(self, q)
        }

        /// The first matching document: [`Select::first`].
        pub fn first<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<Option<M>> {
            Ok(all(self, &q.first_query())?.into_iter().next())
        }

        /// How many documents match: [`Select::count`].
        pub fn count<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<i64> {
            count(self, q)
        }

        /// Whether any document matches: [`Select::exists`].
        pub fn exists<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<bool> {
            Ok(!rows(self, &q.first_query(), &[0])?.is_empty())
        }

        /// Only the given fields of each match: [`Select::project`].
        pub fn project<M: Model<Shard = Unsharded>, C: Columns<M>>(
            &self,
            q: &Select<M>,
            cols: C,
        ) -> Result<Vec<C::Out>> {
            rows(self, q, &cols.indexes())?
                .into_iter()
                .map(C::decode)
                .collect()
        }

        /// One field of each match: [`Select::pluck`].
        pub fn pluck<M: Model<Shard = Unsharded>, T: SqlType>(
            &self,
            q: &Select<M>,
            col: crate::Col<M, T>,
        ) -> Result<Vec<T>> {
            self.project(q, col)
        }

        /// Sets fields on the matching documents: [`Select::update`].
        /// Returns how many matched.
        pub fn update<M: Model<Shard = Unsharded>>(&self, q: &Select<M>, set: Vec<Assign<M>>) -> Result<u64> {
            update_where(self, q, &set)
        }

        /// Deletes the matching documents, or marks them deleted:
        /// [`Select::delete`]. Refuses a query with no filter.
        pub fn delete<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<u64> {
            delete_where(self, q, false, false)
        }

        /// [`Select::delete_all`].
        pub fn delete_all<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<u64> {
            delete_where(self, q, true, false)
        }

        /// [`Select::force_delete`].
        pub fn force_delete<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<u64> {
            delete_where(self, q, false, true)
        }

        /// [`Select::restore`].
        pub fn restore<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<u64> {
            restore_where(self, q)
        }

        /// Inserts the document: [`Crud::insert`](crate::Crud::insert).
        pub fn insert<M: Model<Shard = Unsharded>>(&self, m: &mut M) -> Result<()> {
            insert(self, std::slice::from_mut(m))
        }

        /// Inserts documents, a thousand to a command.
        pub fn insert_many<M: Model<Shard = Unsharded>>(&self, rows: &mut [M]) -> Result<()> {
            insert(self, rows)
        }

        /// The document with this key: [`Crud::find`](crate::Crud::find).
        pub fn find<M: Model<Shard = Unsharded>, K: SqlType>(&self, key: K) -> Result<Option<M>> {
            find(self, key.to_value())
        }

        /// The document with this key, or [`Error::NotFound`].
        pub fn get<M: Model<Shard = Unsharded>, K: SqlType>(&self, key: K) -> Result<M> {
            find(self, key.to_value())?.ok_or(Error::NotFound)
        }

        /// Writes every field of the document with this key:
        /// [`Crud::update`](crate::Crud::update).
        pub fn update_row<M: Model<Shard = Unsharded>>(&self, m: &mut M) -> Result<u64> {
            update_row(self, m, None)
        }

        /// Writes only the named fields:
        /// [`Crud::update_columns`](crate::Crud::update_columns).
        pub fn update_columns<M: Model<Shard = Unsharded>>(&self, m: &mut M, cols: &[crate::AnyCol<M>]) -> Result<u64> {
            let idx: Vec<usize> = cols.iter().map(|c| c.index).collect();
            update_row(self, m, Some(&idx))
        }

        /// Deletes the document, or marks it deleted:
        /// [`Crud::delete`](crate::Crud::delete).
        pub fn delete_row<M: Model<Shard = Unsharded>>(&self, m: &M) -> Result<u64> {
            delete_row(self, m, false)
        }

        /// Removes the document for good.
        pub fn force_delete_row<M: Model<Shard = Unsharded>>(&self, m: &M) -> Result<u64> {
            delete_row(self, m, true)
        }

        /// Clears the document's soft-delete marker.
        pub fn restore_row<M: Model<Shard = Unsharded>>(&self, m: &M) -> Result<u64> {
            restore_row(self, m)
        }
    };
}

impl MongoDb {
    ops!();
}

impl MongoTx<'_> {
    ops!();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decimals_round_trip_through_decimal128() {
        for s in [
            "0",
            "1.50",
            "-12.3400",
            "79228162514264337593543950335",
            "0.0000000000000000000000000001",
        ] {
            let d: rust_decimal::Decimal = s.parse().unwrap();
            let back = from_decimal128(decimal128(&d)).unwrap();
            assert_eq!(back.to_string(), d.to_string(), "{s}");
        }
        // 1E+3 (exponent 3) reads as 1000.
        let bits: u128 = ((6176u128 + 3) << 113) | 1;
        assert_eq!(from_decimal128(bits.to_le_bytes()).unwrap().to_string(), "1000");
        // NaN is refused.
        assert!(from_decimal128((0b11111u128 << 122).to_le_bytes()).is_none());
    }

    #[test]
    fn like_is_an_anchored_escaped_regex() {
        assert_eq!(like_regex("a%b_c"), "^a.*b.c$");
        assert_eq!(like_regex("1.5$ (x)"), "^1\\.5\\$ \\(x\\)$");
    }
}
