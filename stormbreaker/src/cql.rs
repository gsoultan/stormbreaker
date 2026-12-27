//! Cassandra and ScyllaDB, through dbio-cassandra (feature `cassandra`).
//!
//! CQL answers far less than SQL: no joins, no filter on a column without
//! `ALLOW FILTERING`, no NOT NULL, no unique key but the primary key, and an
//! `UPDATE` that creates the row it does not find. So [`CqlDb`] runs the same
//! models and typed queries the way storm's `cqldrv` does: CQL answers what
//! it can, and the rest is finished here, over the rows it returned.
//!
//! ```ignore
//! use stormbreaker::cql::CqlDb;
//!
//! let db = CqlDb::connect("cassandra://localhost:9042/shop")?;
//! db.migrate(&[User::TABLE])?;
//! let mut u = User { id: uuid::Uuid::new_v4(), email: "a@x".into(), age: 30 };
//! db.insert(&mut u)?;
//! let adults: Vec<User> = db.all(&User::query().filter(User::AGE.ge(18)).order_by(User::AGE.desc()))?;
//! ```
//!
//! # How a model maps
//!
//! - One table per model, its primary key the partition key. A key the
//!   database generates (`auto_increment`) and a composite key are refused.
//! - Native types: boolean, smallint, int, bigint, float, double, text,
//!   blob, uuid, timestamp, date, decimal, `list<..>`. JSON is text.
//!   Timestamps hold milliseconds. An empty list reads back as empty, but
//!   CQL stores it as no value.
//! - The rules CQL lacks come from the model and are kept here: NOT NULL,
//!   `max_len`, and unique keys (a unique value is looked up before a row
//!   takes it). The lookup and the write are not locked together, so two
//!   writers racing for one value can both win. Foreign keys are not
//!   enforced; CHECK constraints and full-text indexes are refused.
//!
//! # How a statement runs
//!
//! - A read whose filter pins the key with `eq` or `is_in` reads those
//!   partitions alone. Any other read is a scan: equality on a plain column
//!   is filtered by the server (`ALLOW FILTERING`), and the rest of the
//!   filter, the order, the paging and the counts are applied here with
//!   SQL's semantics (three-valued logic; NULLs sort last ascending, as on
//!   PostgreSQL; `like` is case-sensitive).
//! - An insert is `IF NOT EXISTS`, so a duplicate key is a unique-key
//!   error, not an overwrite.
//! - An update or delete reads its rows, then writes each with a
//!   lightweight transaction conditioned on the row still holding what was
//!   read. A row changed in between is read again and written if it still
//!   matches. Each row is atomic; a statement over several rows is not, and
//!   there are no transactions.
//! - Soft delete stamps the server's clock, `toTimestamp(now())`.
//!
//! Only unsharded models run here: a model with a `#[storm(shard_key)]`
//! field is a compile error, since Cassandra spreads data across nodes
//! itself, and a [`Set`](crate::shard::Set) routes SQL executors only.
//!
//! Joins, grouping, unions, eager loading, upserts, row locks, `copy_from`
//! and the async API are not lowered yet. Lifecycle hooks run with an
//! executor that refuses SQL statements.

use std::cmp::Ordering;
use std::collections::HashSet;
use std::time::SystemTime;

use dbio_cassandra::{IsNull, Pool, PoolConfig, ToCql, Type};

use crate::aio::Offline;
use crate::dialect::Postgres;
use crate::error::{ConstraintError, ConstraintKind, DecodeError, Error, Result};
use crate::model::Model;
use crate::query::{Assign, CmpOp, Columns, Deleted, Expr, Select};
use crate::schema::{ColumnDef, ColumnType, Elem, TableDef};
use crate::shard::Unsharded;
use crate::value::{Row, SqlType, Value};

/// How often a conditional write is tried again on a row that keeps
/// changing under it.
const MAX_TRIES: usize = 16;

/// A pool of connections to one keyspace: the one the URL names.
#[derive(Clone)]
pub struct CqlDb {
    pool: Pool,
    keyspace: String,
}

impl std::fmt::Debug for CqlDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "CqlDb({:?})", self.keyspace)
    }
}

// ---------------------------------------------------------------------
// Values to CQL and back.

/// A value bound for a marker of whatever type the statement declares.
struct P<'a>(&'a Value);

impl ToCql for P<'_> {
    fn to_cql(&self, ty: Type<'_>, out: &mut Vec<u8>) -> dbio_cassandra::Result<IsNull> {
        match self.0 {
            Value::Null(_) => Ok(IsNull::Yes),
            Value::Bool(x) => x.to_cql(ty, out),
            Value::I16(x) => x.to_cql(ty, out),
            Value::I32(x) => x.to_cql(ty, out),
            Value::I64(x) => x.to_cql(ty, out),
            Value::F32(x) => x.to_cql(ty, out),
            Value::F64(x) => x.to_cql(ty, out),
            Value::Text(s) => s.as_str().to_cql(ty, out),
            Value::Bytes(b) => b.as_slice().to_cql(ty, out),
            Value::Uuid(u) => dbio_cassandra::Uuid(*u.as_bytes()).to_cql(ty, out),
            Value::Timestamp(t) => SystemTime::from(*t).to_cql(ty, out),
            Value::DateTime(t) => SystemTime::from(t.and_utc()).to_cql(ty, out),
            Value::Date(d) => {
                let days = d.signed_duration_since(chrono::NaiveDate::default()).num_days();
                match dbio_cassandra::Date::from_days_since_epoch(days) {
                    Some(d) => d.to_cql(ty, out),
                    None => Ok(IsNull::Yes),
                }
            }
            Value::Json(j) => j.to_string().to_cql(ty, out),
            Value::Decimal(d) => dbio_cassandra::Decimal {
                unscaled: d.mantissa(),
                scale: d.scale() as i32,
            }
            .to_cql(ty, out),
            // CQL stores an empty collection as no value: bind it so, which
            // keeps a condition on it true.
            Value::Array(_, items) if items.is_empty() => Ok(IsNull::Yes),
            Value::Array(_, items) => items.iter().map(P).collect::<Vec<_>>().to_cql(ty, out),
        }
    }
}

fn params<'a>(vals: &[&'a Value]) -> Vec<P<'a>> {
    vals.iter().map(|v| P(v)).collect()
}

fn refs<'a>(ps: &'a [P<'_>]) -> Vec<&'a dyn ToCql> {
    ps.iter().map(|p| p as &dyn ToCql).collect()
}

fn driver(e: dbio_cassandra::Error) -> Error {
    Error::Driver(Box::new(e))
}

fn pool_err(e: dbio_cassandra::PoolError<dbio_cassandra::Error>) -> Error {
    match e {
        dbio_cassandra::PoolError::Connect(e) => driver(e),
        e => Error::Driver(e.to_string().into()),
    }
}

fn decode_err(column: &'static str, expected: &'static str, e: impl std::fmt::Display) -> Error {
    Error::Decode(DecodeError {
        column: Some(column),
        expected,
        found: e.to_string(),
    })
}

fn decimal_from(d: dbio_cassandra::Decimal) -> Option<rust_decimal::Decimal> {
    let (mut unscaled, mut scale) = (d.unscaled, d.scale);
    while scale < 0 {
        unscaled = unscaled.checked_mul(10)?;
        scale += 1;
    }
    while scale > 28 && unscaled % 10 == 0 {
        unscaled /= 10;
        scale -= 1;
    }
    rust_decimal::Decimal::try_from_i128_with_scale(unscaled, u32::try_from(scale).ok()?).ok()
}

fn read_elems(row: &dbio_cassandra::Row<'_>, i: usize, e: Elem, column: &'static str) -> Result<Vec<Value>> {
    let err = |x: dbio_cassandra::Error| decode_err(column, "a list", x);
    Ok(match e {
        Elem::Bool => row
            .get::<Option<Vec<bool>>, _>(i)
            .map_err(err)?
            .unwrap_or_default()
            .into_iter()
            .map(Value::Bool)
            .collect(),
        Elem::SmallInt => row
            .get::<Option<Vec<i16>>, _>(i)
            .map_err(err)?
            .unwrap_or_default()
            .into_iter()
            .map(Value::I16)
            .collect(),
        Elem::Int => row
            .get::<Option<Vec<i32>>, _>(i)
            .map_err(err)?
            .unwrap_or_default()
            .into_iter()
            .map(Value::I32)
            .collect(),
        Elem::BigInt => row
            .get::<Option<Vec<i64>>, _>(i)
            .map_err(err)?
            .unwrap_or_default()
            .into_iter()
            .map(Value::I64)
            .collect(),
        Elem::Real => row
            .get::<Option<Vec<f32>>, _>(i)
            .map_err(err)?
            .unwrap_or_default()
            .into_iter()
            .map(Value::F32)
            .collect(),
        Elem::Double => row
            .get::<Option<Vec<f64>>, _>(i)
            .map_err(err)?
            .unwrap_or_default()
            .into_iter()
            .map(Value::F64)
            .collect(),
        Elem::Text => row
            .get::<Option<Vec<String>>, _>(i)
            .map_err(err)?
            .unwrap_or_default()
            .into_iter()
            .map(Value::Text)
            .collect(),
        Elem::Uuid => row
            .get::<Option<Vec<dbio_cassandra::Uuid>>, _>(i)
            .map_err(err)?
            .unwrap_or_default()
            .into_iter()
            .map(|u| Value::Uuid(uuid::Uuid::from_bytes(u.0)))
            .collect(),
    })
}

/// One column of a row read with every column of the model, in order.
fn read_value(row: &dbio_cassandra::Row<'_>, i: usize, c: &'static ColumnDef) -> Result<Value> {
    let ty = c.ty;
    let n = c.name;
    macro_rules! get {
        ($t:ty, $what:literal) => {
            match row.get::<Option<$t>, _>(i).map_err(|e| decode_err(n, $what, e))? {
                Some(v) => v,
                None => return Ok(Value::Null(ty)),
            }
        };
    }
    Ok(match ty {
        ColumnType::Bool => Value::Bool(get!(bool, "a boolean")),
        ColumnType::SmallInt => Value::I16(get!(i16, "a smallint")),
        ColumnType::Int => Value::I32(get!(i32, "an int")),
        ColumnType::BigInt => Value::I64(get!(i64, "a bigint")),
        ColumnType::Real => Value::F32(get!(f32, "a float")),
        ColumnType::Double => Value::F64(get!(f64, "a double")),
        ColumnType::Text | ColumnType::Varchar(_) | ColumnType::TsVector => Value::Text(get!(String, "text")),
        ColumnType::Bytes => Value::Bytes(get!(Vec<u8>, "a blob")),
        ColumnType::Uuid => Value::Uuid(uuid::Uuid::from_bytes(get!(dbio_cassandra::Uuid, "a uuid").0)),
        ColumnType::Timestamp => Value::Timestamp(get!(SystemTime, "a timestamp").into()),
        ColumnType::DateTime => {
            Value::DateTime(chrono::DateTime::<chrono::Utc>::from(get!(SystemTime, "a timestamp")).naive_utc())
        }
        ColumnType::Date => {
            let d = get!(dbio_cassandra::Date, "a date");
            let date = chrono::NaiveDate::default()
                .checked_add_signed(chrono::TimeDelta::days(d.days_since_epoch()))
                .ok_or_else(|| decode_err(n, "a date", "a date out of range"))?;
            Value::Date(date)
        }
        ColumnType::Json => {
            let s = get!(String, "JSON text");
            Value::Json(serde_json::from_str(&s).map_err(|e| decode_err(n, "JSON text", e))?)
        }
        ColumnType::Decimal => {
            let d = get!(dbio_cassandra::Decimal, "a decimal");
            Value::Decimal(decimal_from(d).ok_or_else(|| decode_err(n, "a decimal", d))?)
        }
        ColumnType::Array(e) => Value::Array(e, read_elems(row, i, e, n)?),
    })
}

fn cql_type(ty: ColumnType) -> String {
    match ty {
        ColumnType::Bool => "boolean".into(),
        ColumnType::SmallInt => "smallint".into(),
        ColumnType::Int => "int".into(),
        ColumnType::BigInt => "bigint".into(),
        ColumnType::Real => "float".into(),
        ColumnType::Double => "double".into(),
        ColumnType::Text | ColumnType::Varchar(_) | ColumnType::Json | ColumnType::TsVector => "text".into(),
        ColumnType::Bytes => "blob".into(),
        ColumnType::Uuid => "uuid".into(),
        ColumnType::Timestamp | ColumnType::DateTime => "timestamp".into(),
        ColumnType::Date => "date".into(),
        ColumnType::Decimal => "decimal".into(),
        ColumnType::Array(e) => format!("list<{}>", cql_type(e.column_type())),
    }
}

fn quote(s: &mut String, name: &str) {
    s.push('"');
    s.push_str(&name.replace('"', "\"\""));
    s.push('"');
}

// ---------------------------------------------------------------------
// SQL's semantics, applied here.

/// SQL's comparison of two values: `None` when either is NULL or they do
/// not compare.
fn compare(a: &Value, b: &Value) -> Option<Ordering> {
    use Value as V;
    let int = |v: &Value| match v {
        V::I16(x) => Some(i64::from(*x)),
        V::I32(x) => Some(i64::from(*x)),
        V::I64(x) => Some(*x),
        _ => None,
    };
    let float = |v: &Value| match v {
        V::F32(x) => Some(f64::from(*x)),
        V::F64(x) => Some(*x),
        _ => int(v).map(|i| i as f64),
    };
    let dec = |v: &Value| match v {
        V::Decimal(d) => Some(*d),
        _ => int(v).map(rust_decimal::Decimal::from),
    };
    match (a, b) {
        (V::Null(_), _) | (_, V::Null(_)) => None,
        (V::Bool(x), V::Bool(y)) => Some(x.cmp(y)),
        (V::Text(x), V::Text(y)) => Some(x.cmp(y)),
        (V::Bytes(x), V::Bytes(y)) => Some(x.cmp(y)),
        (V::Uuid(x), V::Uuid(y)) => Some(x.cmp(y)),
        (V::Timestamp(x), V::Timestamp(y)) => Some(x.cmp(y)),
        (V::DateTime(x), V::DateTime(y)) => Some(x.cmp(y)),
        (V::Date(x), V::Date(y)) => Some(x.cmp(y)),
        (V::Json(x), V::Json(y)) => Some(x.to_string().cmp(&y.to_string())),
        (V::Array(_, x), V::Array(_, y)) => {
            for (p, q) in x.iter().zip(y) {
                match compare(p, q)? {
                    Ordering::Equal => {}
                    o => return Some(o),
                }
            }
            Some(x.len().cmp(&y.len()))
        }
        (V::Decimal(_), _) | (_, V::Decimal(_)) => dec(a)?.partial_cmp(&dec(b)?),
        _ => match (int(a), int(b)) {
            (Some(x), Some(y)) => Some(x.cmp(&y)),
            _ => float(a)?.partial_cmp(&float(b)?),
        },
    }
}

/// SQL's LIKE: `%` any run, `_` one character, case-sensitive.
fn like(s: &str, pattern: &str) -> bool {
    let s: Vec<char> = s.chars().collect();
    let p: Vec<char> = pattern.chars().collect();
    let (mut i, mut j) = (0, 0);
    let mut star: Option<(usize, usize)> = None;
    while i < s.len() {
        if j < p.len() && (p[j] == '_' || (p[j] != '%' && p[j] == s[i])) {
            i += 1;
            j += 1;
        } else if j < p.len() && p[j] == '%' {
            star = Some((j, i));
            j += 1;
        } else if let Some((sj, si)) = star {
            j = sj + 1;
            i = si + 1;
            star = Some((sj, si + 1));
        } else {
            return false;
        }
    }
    p[j..].iter().all(|c| *c == '%')
}

/// SQL's three-valued answer of `e` for `row`: `None` is UNKNOWN. (An
/// interpreter over the typed filter tree; nothing is parsed.)
fn eval(e: &Expr, row: &[Value]) -> Option<bool> {
    match e {
        Expr::Cmp { col, op, arg } => {
            let v = &row[*col];
            if let CmpOp::Like = op {
                return match (v, arg) {
                    (Value::Text(s), Value::Text(p)) => Some(like(s, p)),
                    _ => None,
                };
            }
            let o = compare(v, arg)?;
            Some(match op {
                CmpOp::Eq => o == Ordering::Equal,
                CmpOp::Ne => o != Ordering::Equal,
                CmpOp::Lt => o == Ordering::Less,
                CmpOp::Le => o != Ordering::Greater,
                CmpOp::Gt => o == Ordering::Greater,
                CmpOp::Ge => o != Ordering::Less,
                CmpOp::Like => false,
            })
        }
        Expr::In { col, args, negated } => {
            let v = &row[*col];
            if v.is_null() {
                return if args.is_empty() { Some(*negated) } else { None };
            }
            let mut unknown = false;
            for a in args {
                match compare(v, a) {
                    Some(Ordering::Equal) => return Some(!negated),
                    None => unknown = true,
                    _ => {}
                }
            }
            if unknown {
                None
            } else {
                Some(*negated)
            }
        }
        Expr::Null { col, negated } => Some(row[*col].is_null() != *negated),
        Expr::And(xs) => {
            let mut unknown = false;
            for x in xs {
                match eval(x, row) {
                    Some(false) => return Some(false),
                    None => unknown = true,
                    _ => {}
                }
            }
            if unknown {
                None
            } else {
                Some(true)
            }
        }
        Expr::Or(xs) => {
            let mut unknown = false;
            for x in xs {
                match eval(x, row) {
                    Some(true) => return Some(true),
                    None => unknown = true,
                    _ => {}
                }
            }
            if unknown {
                None
            } else {
                Some(false)
            }
        }
        Expr::Not(x) => eval(x, row).map(|b| !b),
        // Refused before any row is read.
        Expr::Match { .. } => None,
        Expr::Contains { col, arg } => match &row[*col] {
            Value::Array(_, items) => {
                if items.iter().any(|x| compare(x, arg) == Some(Ordering::Equal)) {
                    Some(true)
                } else {
                    Some(false)
                }
            }
            _ => None,
        },
    }
}

fn refuse_unsupported(e: &Expr) -> Result<()> {
    match e {
        Expr::Match { .. } => Err(Error::Unsupported("full-text search on Cassandra".into())),
        Expr::And(xs) | Expr::Or(xs) => xs.iter().try_for_each(refuse_unsupported),
        Expr::Not(x) => refuse_unsupported(x),
        _ => Ok(()),
    }
}

/// The top-level conjuncts of a filter.
fn conjuncts(e: &Expr) -> Vec<&Expr> {
    match e {
        Expr::And(xs) => xs.iter().flat_map(conjuncts).collect(),
        e => vec![e],
    }
}

/// A value CQL can compare with a column of this type at the server.
fn bindable(v: &Value, ty: ColumnType) -> bool {
    matches!(
        (v, ty),
        (Value::Bool(_), ColumnType::Bool)
            | (Value::I16(_), ColumnType::SmallInt)
            | (Value::I32(_), ColumnType::Int)
            | (Value::I64(_), ColumnType::BigInt)
            | (Value::Text(_), ColumnType::Text | ColumnType::Varchar(_))
            | (Value::Bytes(_), ColumnType::Bytes)
            | (Value::Uuid(_), ColumnType::Uuid)
    )
}

/// What a read needs the server to return.
enum Plan<'a> {
    /// These keys' partitions, and nothing else.
    Keys(Vec<&'a Value>),
    /// A scan, with these columns filtered at the server.
    Scan(Vec<(usize, &'a Value)>),
}

fn plan<'a>(t: &TableDef, ki: usize, filter: Option<&'a Expr>) -> Plan<'a> {
    let Some(f) = filter else {
        return Plan::Scan(Vec::new());
    };
    let parts = conjuncts(f);
    for p in &parts {
        match p {
            Expr::Cmp {
                col,
                op: CmpOp::Eq,
                arg,
            } if *col == ki => return Plan::Keys(if arg.is_null() { vec![] } else { vec![arg] }),
            Expr::In {
                col,
                args,
                negated: false,
            } if *col == ki => return Plan::Keys(args.iter().filter(|a| !a.is_null()).collect()),
            _ => {}
        }
    }
    let mut eqs = Vec::new();
    for p in parts {
        if let Expr::Cmp {
            col,
            op: CmpOp::Eq,
            arg,
        } = p
        {
            if !arg.is_null() && bindable(arg, t.columns[*col].ty) {
                eqs.push((*col, arg));
            }
        }
    }
    Plan::Scan(eqs)
}

/// The key column, refusing what CQL cannot store as a partition key here.
fn key_of(t: &TableDef) -> Result<usize> {
    let keys: Vec<_> = t.columns.iter().enumerate().filter(|(_, c)| c.primary_key).collect();
    match keys.as_slice() {
        [(_, c)] if c.auto_increment => Err(Error::Unsupported(format!(
            "{}.{}: Cassandra generates no keys (no sequence); supply the key, such as a Uuid",
            t.name, c.name
        ))),
        [(i, _)] => Ok(*i),
        [] => Err(Error::Unsupported(format!("{} has no primary key", t.name))),
        _ => Err(Error::Unsupported(format!(
            "{}: a composite primary key is not lowered to Cassandra yet",
            t.name
        ))),
    }
}

/// The soft-delete condition for `mode`, as an expression.
fn deleted_expr(t: &TableDef, mode: Deleted) -> Option<Expr> {
    let col = t.columns.iter().position(|c| c.soft_delete)?;
    match mode {
        Deleted::Exclude => Some(Expr::Null { col, negated: false }),
        Deleted::Only => Some(Expr::Null { col, negated: true }),
        Deleted::Include => None,
    }
}

fn matches(filter: Option<&Expr>, deleted: Option<&Expr>, row: &[Value]) -> bool {
    filter.is_none_or(|f| eval(f, row) == Some(true)) && deleted.is_none_or(|d| eval(d, row) == Some(true))
}

/// SQL's order: NULLs last ascending, first descending, as on PostgreSQL.
fn order_rows(rows: &mut [Row], terms: &[(usize, bool)]) {
    if terms.is_empty() {
        return;
    }
    rows.sort_by(|a, b| {
        for (i, desc) in terms {
            let o = match (a[*i].is_null(), b[*i].is_null()) {
                (true, true) => Ordering::Equal,
                (true, false) => Ordering::Greater,
                (false, true) => Ordering::Less,
                _ => compare(&a[*i], &b[*i]).unwrap_or(Ordering::Equal),
            };
            let o = if *desc { o.reverse() } else { o };
            if o != Ordering::Equal {
                return o;
            }
        }
        Ordering::Equal
    });
}

/// A unique key that CQL does not keep: its columns, and whether it covers
/// live rows only.
struct Unique {
    name: String,
    cols: Vec<usize>,
    live_only: bool,
}

fn uniques(t: &TableDef) -> Result<Vec<Unique>> {
    let table = t.to_table();
    let mut out = Vec::new();
    for i in &table.indexes {
        if i.full_text {
            return Err(Error::Unsupported(format!(
                "{}: full-text index {} on Cassandra",
                t.name, i.name
            )));
        }
        if !i.unique {
            continue;
        }
        let cols = i
            .columns
            .iter()
            .map(|c| {
                t.columns
                    .iter()
                    .position(|d| d.name == c)
                    .ok_or_else(|| Error::Unsupported(format!("{}: no column {c}", t.name)))
            })
            .collect::<Result<Vec<_>>>()?;
        // The key is unique already.
        if cols.iter().any(|c| t.columns[*c].primary_key) {
            continue;
        }
        let live_only = match (&i.predicate, t.soft_delete()) {
            (None, _) => false,
            (Some(p), Some(c)) if p == &format!("{} IS NULL", c.name) => true,
            _ => {
                return Err(Error::Unsupported(format!(
                    "{}: index {} has a predicate Cassandra cannot state",
                    t.name, i.name
                )))
            }
        };
        out.push(Unique {
            name: i.name.clone(),
            cols,
            live_only,
        });
    }
    Ok(out)
}

fn is_live(t: &TableDef, row: &[Value]) -> bool {
    t.columns
        .iter()
        .position(|c| c.soft_delete)
        .is_none_or(|i| row[i].is_null())
}

/// The values `u` holds for `row`, if the row takes part in it.
fn unique_vals<'r>(t: &TableDef, u: &Unique, row: &'r [Value]) -> Option<Vec<&'r Value>> {
    if u.live_only && !is_live(t, row) {
        return None;
    }
    let vals: Vec<&Value> = u.cols.iter().map(|c| &row[*c]).collect();
    if vals.iter().any(|v| v.is_null()) {
        None
    } else {
        Some(vals)
    }
}

fn same(a: &[&Value], b: &[&Value]) -> bool {
    a.len() == b.len() && a.iter().zip(b).all(|(x, y)| compare(x, y) == Some(Ordering::Equal))
}

/// NOT NULL and `max_len`, which CQL does not keep.
fn check_row(t: &TableDef, row: &[Value]) -> Result<()> {
    for (c, v) in t.columns.iter().zip(row) {
        if v.is_null() && !c.nullable && !matches!(c.ty, ColumnType::Array(_)) {
            return Err(Error::Constraint(ConstraintError {
                kind: ConstraintKind::NotNull,
                constraint: None,
                message: format!(
                    "null value in column \"{}\" of \"{}\" violates not-null constraint",
                    c.name, t.name
                ),
            }));
        }
        if let (ColumnType::Varchar(n), Value::Text(s)) = (c.ty, v) {
            if s.chars().count() > n as usize {
                return Err(Error::Constraint(ConstraintError {
                    kind: ConstraintKind::Check,
                    constraint: Some(format!("{}_{}_max_len", t.name, c.name)),
                    message: format!("value too long for {}.{} (at most {n} characters)", t.name, c.name),
                }));
            }
        }
    }
    Ok(())
}

fn unique_violation(name: &str, t: &TableDef) -> Error {
    Error::Constraint(ConstraintError {
        kind: ConstraintKind::Unique,
        constraint: Some(name.to_string()),
        message: format!(
            "duplicate key value violates unique constraint \"{name}\" on \"{}\"",
            t.name
        ),
    })
}

/// A write to one row, conditioned on what was read.
enum Change<'a> {
    Set(Vec<(usize, &'a Value)>),
    /// The soft-delete column to the server's clock.
    Stamp(usize),
    Delete,
}

fn hooks() -> Offline<Postgres> {
    Offline::new()
}

impl CqlDb {
    /// Connects a pool to a URL such as `cassandra://user:pass@host:9042/shop`,
    /// opening the first connection now. The URL's keyspace, which must
    /// exist, is the one every model's table lives in.
    pub fn connect(url: &str) -> Result<Self> {
        Self::connect_with(url, PoolConfig::default())
    }

    /// Connects with your own pool settings.
    pub fn connect_with(url: &str, config: PoolConfig) -> Result<Self> {
        let pool = dbio_cassandra::pool(url, config).map_err(driver)?;
        let keyspace = pool.get().map_err(pool_err)?.keyspace().to_string();
        if keyspace.is_empty() {
            return Err(Error::Unsupported("the Cassandra URL names no keyspace".into()));
        }
        Ok(CqlDb { pool, keyspace })
    }

    /// The underlying dbio pool, for CQL of your own.
    pub fn pool(&self) -> &Pool {
        &self.pool
    }

    /// The keyspace the tables live in.
    pub fn keyspace(&self) -> &str {
        &self.keyspace
    }

    fn table(&self, s: &mut String, t: &TableDef) {
        quote(s, &self.keyspace);
        s.push('.');
        quote(s, t.name);
    }

    fn select_list(&self, t: &TableDef) -> String {
        let mut s = String::from("SELECT ");
        for (i, c) in t.columns.iter().enumerate() {
            if i > 0 {
                s.push_str(", ");
            }
            quote(&mut s, c.name);
        }
        s.push_str(" FROM ");
        self.table(&mut s, t);
        s
    }

    fn fetch(&self, t: &'static TableDef, cql: &str, vals: &[&Value], out: &mut Vec<Row>) -> Result<()> {
        let mut conn = self.pool.get().map_err(pool_err)?;
        let ps = params(vals);
        let mut rows = conn.query(cql, &refs(&ps)).map_err(driver)?;
        while let Some(r) = rows.next().map_err(driver)? {
            let row = t
                .columns
                .iter()
                .enumerate()
                .map(|(i, c)| read_value(&r, i, c))
                .collect::<Result<Vec<_>>>()?;
            out.push(row);
        }
        Ok(())
    }

    fn by_key(&self, t: &'static TableDef, ki: usize, key: &Value) -> Result<Option<Row>> {
        let mut cql = self.select_list(t);
        cql.push_str(" WHERE ");
        quote(&mut cql, t.columns[ki].name);
        cql.push_str(" = ?");
        let mut out = Vec::new();
        self.fetch(t, &cql, &[key], &mut out)?;
        Ok(out.pop())
    }

    /// Every row the plan reads, before the filter here.
    fn read(&self, t: &'static TableDef, ki: usize, plan: Plan<'_>) -> Result<Vec<Row>> {
        let mut out = Vec::new();
        match plan {
            Plan::Keys(keys) => {
                let mut seen: Vec<&Value> = Vec::new();
                for k in keys {
                    if seen.iter().any(|s| compare(s, k) == Some(Ordering::Equal)) {
                        continue;
                    }
                    seen.push(k);
                    out.extend(self.by_key(t, ki, k)?);
                }
            }
            Plan::Scan(eqs) => {
                let mut cql = self.select_list(t);
                for (n, (col, _)) in eqs.iter().enumerate() {
                    cql.push_str(if n == 0 { " WHERE " } else { " AND " });
                    quote(&mut cql, t.columns[*col].name);
                    cql.push_str(" = ?");
                }
                if !eqs.is_empty() {
                    cql.push_str(" ALLOW FILTERING");
                }
                let vals: Vec<&Value> = eqs.iter().map(|(_, v)| *v).collect();
                self.fetch(t, &cql, &vals, &mut out)?;
            }
        }
        Ok(out)
    }

    /// The rows a query matches, every column, in no order.
    fn matching<M: Model<Shard = Unsharded>>(&self, q: &Select<M>, mode: Deleted) -> Result<Vec<Row>> {
        let t = M::TABLE;
        let ki = key_of(t)?;
        if q.is_locking() {
            return Err(Error::Unsupported("row locks on Cassandra".into()));
        }
        let filter = q.filter_expr();
        if let Some(f) = filter {
            refuse_unsupported(f)?;
        }
        let deleted = deleted_expr(t, mode);
        let mut rows = self.read(t, ki, plan(t, ki, filter))?;
        rows.retain(|r| matches(filter, deleted.as_ref(), r));
        Ok(rows)
    }

    /// The rows a query returns: filtered, ordered and paged.
    fn rows<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<Vec<Row>> {
        let mut rows = self.matching(q, q.deleted_mode())?;
        order_rows(&mut rows, q.order_terms());
        let (limit, offset) = q.page();
        let skip = usize::try_from(offset.unwrap_or(0)).unwrap_or(usize::MAX);
        let take = limit.map_or(usize::MAX, |l| usize::try_from(l).unwrap_or(usize::MAX));
        Ok(rows.into_iter().skip(skip).take(take).collect())
    }

    /// Another row holding `row`'s value for a unique key `row` takes part
    /// in, unless `before` held the same values already.
    fn check_unique(&self, t: &'static TableDef, ki: usize, row: &[Value], before: Option<&[Value]>) -> Result<()> {
        for u in uniques(t)? {
            let Some(vals) = unique_vals(t, &u, row) else {
                continue;
            };
            if let Some(b) = before.and_then(|b| unique_vals(t, &u, b)) {
                if same(&vals, &b) {
                    continue;
                }
            }
            let eqs: Vec<(usize, &Value)> = u
                .cols
                .iter()
                .zip(&vals)
                .filter(|(c, v)| bindable(v, t.columns[**c].ty))
                .map(|(c, v)| (*c, *v))
                .collect();
            for other in self.read(t, ki, Plan::Scan(eqs))? {
                if compare(&other[ki], &row[ki]) == Some(Ordering::Equal) {
                    continue;
                }
                if unique_vals(t, &u, &other).is_some_and(|o| same(&o, &vals)) {
                    return Err(unique_violation(&u.name, t));
                }
            }
        }
        Ok(())
    }

    /// Writes `change` to the row `old` was read from, if it still holds
    /// what was read: a lightweight transaction conditioned on every
    /// column, the key aside. Whether it applied.
    fn write_if(&self, t: &'static TableDef, ki: usize, old: &[Value], change: &Change<'_>) -> Result<bool> {
        let mut cql = String::new();
        let mut vals: Vec<&Value> = Vec::new();
        match change {
            Change::Set(set) => {
                cql.push_str("UPDATE ");
                self.table(&mut cql, t);
                cql.push_str(" SET ");
                for (n, (i, v)) in set.iter().enumerate() {
                    if n > 0 {
                        cql.push_str(", ");
                    }
                    quote(&mut cql, t.columns[*i].name);
                    cql.push_str(" = ?");
                    vals.push(v);
                }
            }
            Change::Stamp(i) => {
                cql.push_str("UPDATE ");
                self.table(&mut cql, t);
                cql.push_str(" SET ");
                quote(&mut cql, t.columns[*i].name);
                cql.push_str(" = toTimestamp(now())");
            }
            Change::Delete => {
                cql.push_str("DELETE FROM ");
                self.table(&mut cql, t);
            }
        }
        cql.push_str(" WHERE ");
        quote(&mut cql, t.columns[ki].name);
        cql.push_str(" = ?");
        vals.push(&old[ki]);
        let mut first = true;
        for (i, c) in t.columns.iter().enumerate() {
            if i == ki {
                continue;
            }
            cql.push_str(if first { " IF " } else { " AND " });
            first = false;
            quote(&mut cql, c.name);
            cql.push_str(" = ?");
            vals.push(&old[i]);
        }
        if first {
            cql.push_str(" IF EXISTS");
        }
        let mut conn = self.pool.get().map_err(pool_err)?;
        let ps = params(&vals);
        conn.execute(&cql, &refs(&ps)).map_err(driver)
    }

    /// Writes each row that still matches, reading it again when it
    /// changed in between. How many were written.
    fn write_each<'v>(
        &self,
        t: &'static TableDef,
        rows: Vec<Row>,
        still: impl Fn(&[Value]) -> bool,
        change: impl Fn(&[Value]) -> Result<(Change<'v>, Option<Row>)>,
    ) -> Result<u64> {
        let ki = key_of(t)?;
        let mut n = 0;
        for mut row in rows {
            let mut tries = 0;
            loop {
                let (c, after) = change(&row)?;
                if let Some(after) = &after {
                    check_row(t, after)?;
                    self.check_unique(t, ki, after, Some(&row))?;
                }
                if self.write_if(t, ki, &row, &c)? {
                    n += 1;
                    break;
                }
                tries += 1;
                if tries == MAX_TRIES {
                    return Err(Error::Driver(
                        format!("{}: a row kept changing under a conditional write", t.name).into(),
                    ));
                }
                match self.by_key(t, ki, &row[ki])? {
                    Some(r) if still(&r) => row = r,
                    _ => break,
                }
            }
        }
        Ok(n)
    }

    fn update_where<M: Model<Shard = Unsharded>>(&self, q: &Select<M>, set: &[Assign<M>]) -> Result<u64> {
        let t = M::TABLE;
        let filter = q
            .filter_expr()
            .ok_or_else(|| Error::Unsupported("UPDATE with no filter".into()))?;
        if set.is_empty() {
            return Ok(0);
        }
        let parts: Vec<(usize, &Value)> = set.iter().map(|a| a.parts()).collect();
        if parts.iter().any(|(i, _)| t.columns[*i].primary_key) {
            return Err(Error::Unsupported("a Cassandra primary key cannot change".into()));
        }
        let deleted = deleted_expr(t, Deleted::Exclude);
        let rows = self.matching(q, Deleted::Exclude)?;
        self.write_each(
            t,
            rows,
            |r| matches(Some(filter), deleted.as_ref(), r),
            |r| {
                let mut after = r.to_vec();
                for (i, v) in &parts {
                    after[*i] = (*v).clone();
                }
                Ok((Change::Set(parts.clone()), Some(after)))
            },
        )
    }

    fn delete_where<M: Model<Shard = Unsharded>>(&self, q: &Select<M>, all: bool, force: bool) -> Result<u64> {
        let t = M::TABLE;
        let filter = q.filter_expr();
        if filter.is_none() && !all {
            return Err(Error::Unsupported("DELETE with no filter".into()));
        }
        let soft = t.columns.iter().position(|c| c.soft_delete).filter(|_| !force);
        let mode = if soft.is_some() {
            Deleted::Exclude
        } else {
            Deleted::Include
        };
        let deleted = deleted_expr(t, mode);
        let rows = self.matching(q, mode)?;
        self.write_each(
            t,
            rows,
            |r| matches(filter, deleted.as_ref(), r),
            |_| {
                Ok((
                    match soft {
                        Some(i) => Change::Stamp(i),
                        None => Change::Delete,
                    },
                    None,
                ))
            },
        )
    }

    fn restore_rows(&self, t: &'static TableDef, rows: Vec<Row>, still: impl Fn(&[Value]) -> bool) -> Result<u64> {
        let i = t
            .columns
            .iter()
            .position(|c| c.soft_delete)
            .ok_or_else(|| Error::Unsupported(format!("{} has no soft_delete column", t.name)))?;
        let null = Value::Null(t.columns[i].ty);
        self.write_each(t, rows, still, |r| {
            let mut after = r.to_vec();
            after[i] = null.clone();
            Ok((Change::Set(vec![(i, &null)]), Some(after)))
        })
    }

    // -----------------------------------------------------------------
    // Typed queries.

    /// Every matching row, as models: [`Select::all`].
    pub fn all<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<Vec<M>> {
        let h = hooks();
        self.rows(q)?
            .into_iter()
            .map(|r| {
                let mut m = M::from_row(r)?;
                m.__after_find(&h)?;
                Ok(m)
            })
            .collect()
    }

    /// The first matching row: [`Select::first`].
    pub fn first<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<Option<M>> {
        Ok(self.all(&q.first_query())?.into_iter().next())
    }

    /// How many rows match: [`Select::count`].
    pub fn count<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<i64> {
        Ok(self.rows(q)?.len() as i64)
    }

    /// Whether any row matches: [`Select::exists`].
    pub fn exists<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<bool> {
        Ok(!self.rows(&q.first_query())?.is_empty())
    }

    /// Only the given columns of each match: [`Select::project`].
    pub fn project<M: Model<Shard = Unsharded>, C: Columns<M>>(&self, q: &Select<M>, cols: C) -> Result<Vec<C::Out>> {
        let idx = cols.indexes();
        self.rows(q)?
            .into_iter()
            .map(|r| C::decode(idx.iter().map(|i| r[*i].clone()).collect()))
            .collect()
    }

    /// One column of each match: [`Select::pluck`].
    pub fn pluck<M: Model<Shard = Unsharded>, T: SqlType>(
        &self,
        q: &Select<M>,
        col: crate::Col<M, T>,
    ) -> Result<Vec<T>> {
        self.project(q, col)
    }

    /// Sets columns on the matching rows: [`Select::update`]. Returns how
    /// many were written.
    pub fn update<M: Model<Shard = Unsharded>>(&self, q: &Select<M>, set: Vec<Assign<M>>) -> Result<u64> {
        self.update_where(q, &set)
    }

    /// Deletes the matching rows, or marks them deleted: [`Select::delete`].
    /// Refuses a query with no filter.
    pub fn delete<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<u64> {
        self.delete_where(q, false, false)
    }

    /// [`Select::delete_all`].
    pub fn delete_all<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<u64> {
        self.delete_where(q, true, false)
    }

    /// [`Select::force_delete`].
    pub fn force_delete<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<u64> {
        self.delete_where(q, false, true)
    }

    /// [`Select::restore`].
    pub fn restore<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<u64> {
        let filter = q.filter_expr();
        let deleted = deleted_expr(M::TABLE, Deleted::Only);
        let rows = self.matching(q, Deleted::Only)?;
        self.restore_rows(M::TABLE, rows, |r| matches(filter, deleted.as_ref(), r))
    }

    // -----------------------------------------------------------------
    // Rows by key.

    /// Inserts the row, `IF NOT EXISTS`: [`Crud::insert`](crate::Crud::insert).
    pub fn insert<M: Model<Shard = Unsharded>>(&self, m: &mut M) -> Result<()> {
        self.insert_many(std::slice::from_mut(m))
    }

    /// Inserts rows, one lightweight transaction each.
    pub fn insert_many<M: Model<Shard = Unsharded>>(&self, rows: &mut [M]) -> Result<()> {
        let t = M::TABLE;
        let ki = key_of(t)?;
        let us = uniques(t)?;
        let h = hooks();
        let mut cql = String::from("INSERT INTO ");
        self.table(&mut cql, t);
        cql.push_str(" (");
        for (i, c) in t.columns.iter().enumerate() {
            if i > 0 {
                cql.push_str(", ");
            }
            quote(&mut cql, c.name);
        }
        cql.push_str(") VALUES (");
        cql.push_str(&vec!["?"; t.columns.len()].join(", "));
        cql.push_str(") IF NOT EXISTS");
        // Unique values the rows before took, by key.
        let mut taken: Vec<Vec<Value>> = Vec::new();
        let mut keys: HashSet<String> = HashSet::new();
        for m in rows.iter_mut() {
            m.__before_create(&h)?;
            let vals = m.to_values();
            check_row(t, &vals)?;
            if !keys.insert(format!("{:?}", vals[ki])) {
                return Err(unique_violation(&format!("{}_pkey", t.name), t));
            }
            for (n, u) in us.iter().enumerate() {
                if let Some(v) = unique_vals(t, u, &vals) {
                    let earlier = taken
                        .iter()
                        .filter_map(|r| unique_vals(t, &us[n], r))
                        .any(|o| same(&o, &v));
                    if earlier {
                        return Err(unique_violation(&u.name, t));
                    }
                }
            }
            self.check_unique(t, ki, &vals, None)?;
            let refs_v: Vec<&Value> = vals.iter().collect();
            let ps = params(&refs_v);
            let applied = {
                let mut conn = self.pool.get().map_err(pool_err)?;
                conn.execute(&cql, &refs(&ps)).map_err(driver)?
            };
            if !applied {
                return Err(unique_violation(&format!("{}_pkey", t.name), t));
            }
            taken.push(vals);
            m.__after_create(&h)?;
        }
        Ok(())
    }

    fn find_value<M: Model<Shard = Unsharded>>(&self, key: &Value) -> Result<Option<M>> {
        let t = M::TABLE;
        let ki = key_of(t)?;
        let row = self.by_key(t, ki, key)?.filter(|r| is_live(t, r));
        let mut m = row.map(M::from_row).transpose()?;
        if let Some(m) = &mut m {
            m.__after_find(&hooks())?;
        }
        Ok(m)
    }

    /// The live row with this key: [`Crud::find`](crate::Crud::find).
    pub fn find<M: Model<Shard = Unsharded>, K: SqlType>(&self, key: K) -> Result<Option<M>> {
        self.find_value(&key.to_value())
    }

    /// The live row with this key, or [`Error::NotFound`].
    pub fn get<M: Model<Shard = Unsharded>, K: SqlType>(&self, key: K) -> Result<M> {
        self.find(key)?.ok_or(Error::NotFound)
    }

    fn update_by_key<M: Model<Shard = Unsharded>>(&self, m: &mut M, cols: Option<&[usize]>) -> Result<u64> {
        let t = M::TABLE;
        let ki = key_of(t)?;
        let h = hooks();
        m.__before_update(&h)?;
        let vals = m.to_values();
        let idx: Vec<usize> = match cols {
            Some(c) => c.iter().copied().filter(|i| *i != ki).collect(),
            None => (0..vals.len()).filter(|i| *i != ki).collect(),
        };
        let n = if idx.is_empty() {
            0
        } else {
            let rows: Vec<Row> = self.by_key(t, ki, &vals[ki])?.into_iter().collect();
            let set: Vec<(usize, &Value)> = idx.iter().map(|i| (*i, &vals[*i])).collect();
            self.write_each(
                t,
                rows,
                |_| true,
                |r| {
                    let mut after = r.to_vec();
                    for (i, v) in &set {
                        after[*i] = (*v).clone();
                    }
                    Ok((Change::Set(set.clone()), Some(after)))
                },
            )?
        };
        m.__after_update(&h)?;
        Ok(n)
    }

    /// Writes every column of the row with this key:
    /// [`Crud::update`](crate::Crud::update).
    pub fn update_row<M: Model<Shard = Unsharded>>(&self, m: &mut M) -> Result<u64> {
        self.update_by_key(m, None)
    }

    /// Writes only the named columns:
    /// [`Crud::update_columns`](crate::Crud::update_columns).
    pub fn update_columns<M: Model<Shard = Unsharded>>(&self, m: &mut M, cols: &[crate::AnyCol<M>]) -> Result<u64> {
        let idx: Vec<usize> = cols.iter().map(|c| c.index).collect();
        self.update_by_key(m, Some(&idx))
    }

    fn delete_by_key<M: Model<Shard = Unsharded>>(&self, m: &M, force: bool) -> Result<u64> {
        let t = M::TABLE;
        let ki = key_of(t)?;
        let h = hooks();
        m.__before_delete(&h)?;
        let soft = t.columns.iter().position(|c| c.soft_delete).filter(|_| !force);
        let key = m.to_values().swap_remove(ki);
        let live = move |r: &[Value]| soft.is_none() || is_live(t, r);
        let rows: Vec<Row> = self.by_key(t, ki, &key)?.into_iter().filter(|r| live(r)).collect();
        let n = self.write_each(t, rows, live, |_| {
            Ok((
                match soft {
                    Some(i) => Change::Stamp(i),
                    None => Change::Delete,
                },
                None,
            ))
        })?;
        m.__after_delete(&h)?;
        Ok(n)
    }

    /// Deletes the row, or marks it deleted: [`Crud::delete`](crate::Crud::delete).
    pub fn delete_row<M: Model<Shard = Unsharded>>(&self, m: &M) -> Result<u64> {
        self.delete_by_key(m, false)
    }

    /// Removes the row for good.
    pub fn force_delete_row<M: Model<Shard = Unsharded>>(&self, m: &M) -> Result<u64> {
        self.delete_by_key(m, true)
    }

    /// Clears the row's soft-delete marker.
    pub fn restore_row<M: Model<Shard = Unsharded>>(&self, m: &M) -> Result<u64> {
        let t = M::TABLE;
        let ki = key_of(t)?;
        let key = m.to_values().swap_remove(ki);
        let rows: Vec<Row> = self
            .by_key(t, ki, &key)?
            .into_iter()
            .filter(|r| !is_live(t, r))
            .collect();
        self.restore_rows(t, rows, |r| !is_live(t, r))
    }

    // -----------------------------------------------------------------
    // Schema.

    /// Creates each model's table, or adds the columns it lacks. Safe to
    /// run at every start-up. Refuses what CQL cannot hold or this driver
    /// cannot keep, before anything is created.
    pub fn migrate(&self, models: &[&'static TableDef]) -> Result<()> {
        for t in models {
            key_of(t)?;
            uniques(t)?;
            if let Some(c) = t.checks.first() {
                return Err(Error::Unsupported(format!(
                    "{}: CHECK constraint {} is SQL text, which Cassandra cannot evaluate",
                    t.name, c.name
                )));
            }
        }
        let mut conn = self.pool.get().map_err(pool_err)?;
        for t in models {
            let ki = key_of(t)?;
            let mut cql = String::from("CREATE TABLE IF NOT EXISTS ");
            self.table(&mut cql, t);
            cql.push_str(" (");
            for c in t.columns {
                quote(&mut cql, c.name);
                cql.push(' ');
                cql.push_str(&cql_type(c.ty));
                cql.push_str(", ");
            }
            cql.push_str("PRIMARY KEY (");
            quote(&mut cql, t.columns[ki].name);
            cql.push_str("))");
            conn.execute(&cql, &()).map_err(driver)?;

            let have: Vec<(String, String)> = conn
                .query_all(
                    "SELECT column_name, type FROM system_schema.columns WHERE keyspace_name = ? AND table_name = ?",
                    &(self.keyspace.as_str(), t.name),
                )
                .map_err(driver)?;
            for c in t.columns {
                let want = cql_type(c.ty);
                match have.iter().find(|(n, _)| n == c.name) {
                    Some((_, ty)) if *ty == want => {}
                    Some((_, ty)) => {
                        return Err(Error::Unsupported(format!(
                            "{}.{} is {ty} in Cassandra, and the model wants {want}; CQL cannot change a column's type",
                            t.name, c.name
                        )))
                    }
                    None => {
                        let mut cql = String::from("ALTER TABLE ");
                        self.table(&mut cql, t);
                        cql.push_str(" ADD ");
                        quote(&mut cql, c.name);
                        cql.push(' ');
                        cql.push_str(&want);
                        conn.execute(&cql, &()).map_err(driver)?;
                    }
                }
            }
        }
        Ok(())
    }

    /// Drops each model's table, rows with it. A table that does not exist
    /// is skipped.
    pub fn drop(&self, models: &[&'static TableDef]) -> Result<()> {
        let mut conn = self.pool.get().map_err(pool_err)?;
        for t in models {
            let mut cql = String::from("DROP TABLE IF EXISTS ");
            self.table(&mut cql, t);
            conn.execute(&cql, &()).map_err(driver)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn like_matches_as_sql_does() {
        assert!(like("ann@x", "a%"));
        assert!(like("ann@x", "%@_"));
        assert!(like("", "%"));
        assert!(!like("ann", "A%"));
        assert!(like("abcabc", "%bc"));
        assert!(!like("ab", "a_b"));
        assert!(like("a%b", "a%b"));
    }

    #[test]
    fn three_valued_logic() {
        let row = vec![Value::I32(1), Value::Null(ColumnType::Text)];
        let null_eq = Expr::Cmp {
            col: 1,
            op: CmpOp::Eq,
            arg: Value::Text("x".into()),
        };
        assert_eq!(eval(&null_eq, &row), None);
        assert_eq!(eval(&Expr::Not(Box::new(null_eq.clone())), &row), None);
        let one = Expr::Cmp {
            col: 0,
            op: CmpOp::Eq,
            arg: Value::I64(1),
        };
        assert_eq!(eval(&Expr::Or(vec![null_eq.clone(), one.clone()]), &row), Some(true));
        assert_eq!(eval(&Expr::And(vec![null_eq, one]), &row), None);
        let not_in = Expr::In {
            col: 0,
            args: vec![Value::I32(2), Value::Null(ColumnType::Int)],
            negated: true,
        };
        assert_eq!(eval(&not_in, &row), None);
    }

    #[test]
    fn nulls_sort_last_ascending() {
        let mut rows = vec![
            vec![Value::Null(ColumnType::Int)],
            vec![Value::I32(2)],
            vec![Value::I32(1)],
        ];
        order_rows(&mut rows, &[(0, false)]);
        assert_eq!(rows[0][0], Value::I32(1));
        assert!(rows[2][0].is_null());
        order_rows(&mut rows, &[(0, true)]);
        assert!(rows[0][0].is_null());
    }

    #[test]
    fn decimals_keep_their_value() {
        let d = decimal_from(dbio_cassandra::Decimal {
            unscaled: 1050,
            scale: 2,
        })
        .unwrap();
        assert_eq!(d.to_string(), "10.50");
        let d = decimal_from(dbio_cassandra::Decimal {
            unscaled: 12,
            scale: -2,
        })
        .unwrap();
        assert_eq!(d.to_string(), "1200");
    }
}
