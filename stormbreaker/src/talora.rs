//! TaloraDB as a back end (feature `talora`): an embedded store for records
//! that are written once, read by time and fields, and dropped when they
//! age out, such as an audit log.
//!
//! TaloraDB is a back end, not a dialect: there is no SQL and no server. The
//! database is a folder that one program opens for writing ([`TaloraDb`]),
//! while any number of others may read it ([`TaloraDb::read_only`]). The
//! same models and typed queries are lowered to TaloraDB's rows and filters:
//!
//! ```ignore
//! use stormbreaker::talora::TaloraDb;
//!
//! let db = TaloraDb::open("/var/lib/app/audit")?;
//! db.migrate(&[Event::TABLE])?;                  // checks the models fit
//! db.insert(&mut Event { id: new_id(), time: Utc::now(), action: "user.add".into(), team: None })?;
//! let last: Vec<Event> = db.all(
//!     &Event::query()
//!         .filter(Event::ACTION.like("user.%"))
//!         .order_by(Event::TIME.desc())
//!         .limit(50),
//! )?;
//! db.delete(&Event::query().filter(Event::TIME.lt(cut_off)))?; // retention
//! ```
//!
//! # How a model maps
//!
//! - Every model needs a **time column**: its first `NOT NULL` timestamp
//!   (`chrono::DateTime<Utc>`). That is the row's TaloraDB timestamp, in
//!   nanoseconds since 1970, so a time before 1970 or after 2262 is refused.
//! - A table is a TaloraDB source, so several models can share one folder.
//! - Every other column is a field, and a NULL leaves the field out. Fields
//!   hold booleans, integers (`i16`, `i32`, `i64`), floats (`f32`, `f64`),
//!   text (`String`, bounded or not, `Uuid` as its hyphenated text and JSON
//!   as its text) and timestamps (nanoseconds). Bytes, decimals, dates,
//!   arrays and full-text columns are refused by [`TaloraDb::migrate`] and by
//!   every call.
//! - Keys the database generates (`auto_increment`) are refused: supply the
//!   key, such as a UUID v7. Nothing is unique: the store does not check
//!   keys, so a key written twice is two rows.
//! - Soft delete, foreign keys, CHECK constraints and indexes are not kept.
//!   TaloraDB indexes every field itself.
//!
//! # What the queries can say
//!
//! - Filters: `eq`, `ne`, `lt`, `le`, `gt`, `ge`, `between`, `is_in`,
//!   `not_in`, `is_null`, `is_not_null`, and `like` with a plain prefix
//!   (`"user.%"`) or no wildcard at all, combined with `and` and `or`. A
//!   filter on the time column must be at the top of the filter (joined with
//!   `and`), where it narrows the time range the scan reads. `not`, full-text
//!   matches and `contains` are refused. `ne` and `not_in` leave out NULLs,
//!   as SQL's do.
//! - Order: by the time column first, either way; further terms break ties
//!   between rows of the same time. With no order, oldest first.
//! - `limit` and `offset`, `count`, `exists`, `find` and `get` by key.
//! - Deletes: only by time, older than a cut-off (`lt` or `le` on the time
//!   column, nothing else), and `delete_all`. TaloraDB deletes whole files, so
//!   a few rows older than the cut-off that share a file with newer ones may
//!   stay until a later delete covers them. Filter reads by time as well
//!   when that matters.
//! - Updates, transactions, joins, grouping, upserts, row locks and
//!   `copy_from` are refused: the rows do not change once written.
//!
//! Lifecycle hooks run with an executor that refuses SQL statements, as on
//! the other back ends without SQL.

use std::path::Path;

use chrono::{DateTime, TimeZone, Utc};
use talora::{Filter, Query, Reader, Talora, WriteBatch};

/// TaloraDB's own options, for [`TaloraDb::open_with`].
pub use talora::{Durability, Options};

use crate::aio::Offline;
use crate::dialect::Postgres;
use crate::error::{DecodeError, Error, Result};
use crate::model::Model;
use crate::query::{CmpOp, Expr, Select};
use crate::schema::{ColumnDef, ColumnType, TableDef};
use crate::shard::Unsharded;
use crate::value::{Row, SqlType, Value};

/// The severity every row is written with. The store keeps it; the models
/// have no use for it.
const SEVERITY: u8 = 0;

/// Where the rows are read from: the writer itself, or a reader beside it.
enum Handle {
    Write(Talora),
    Read(Box<Reader>),
}

/// A TaloraDB folder, open for writing (or, from [`TaloraDb::read_only`], for
/// reading only). Share it behind an `Arc`: every call takes `&self`.
pub struct TaloraDb {
    handle: Handle,
    durability: Durability,
}

impl std::fmt::Debug for TaloraDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.handle {
            Handle::Write(_) => f.write_str("TaloraDb(write)"),
            Handle::Read(_) => f.write_str("TaloraDb(read only)"),
        }
    }
}

fn driver(e: talora::Error) -> Error {
    Error::Driver(Box::new(e))
}

fn unsupported(what: impl Into<String>) -> Error {
    Error::Unsupported(what.into())
}

impl TaloraDb {
    /// Opens (or creates) the database in `dir` for writing, with TaloraDB's
    /// default options. Only one program can have a folder open for writing:
    /// a second open fails until the first is closed.
    pub fn open(dir: impl AsRef<Path>) -> Result<Self> {
        Self::open_with(dir, Options::default())
    }

    /// Opens (or creates) the database in `dir` for writing, with `options`.
    /// Writes return as [`Options::durability`] says; TaloraDB's own
    /// retention, if set there, runs beside the deletes made here.
    pub fn open_with(dir: impl AsRef<Path>, options: Options) -> Result<Self> {
        let durability = options.durability;
        let db = Talora::open_with(talora::RealEnv::new(), dir.as_ref(), options).map_err(driver)?;
        Ok(TaloraDb {
            handle: Handle::Write(db),
            durability,
        })
    }

    /// Opens the database in `dir` to read it while another program (or
    /// nobody) has it open for writing. Each query sees everything written
    /// up to its start. Inserts and deletes are refused.
    pub fn read_only(dir: impl AsRef<Path>) -> Result<Self> {
        let r = Reader::open(dir).map_err(driver)?;
        Ok(TaloraDb {
            handle: Handle::Read(Box::new(r)),
            durability: Durability::Written,
        })
    }

    /// Whether this handle reads only.
    pub fn is_read_only(&self) -> bool {
        matches!(self.handle, Handle::Read(_))
    }

    /// Writes everything still in memory to disk and syncs it, then closes
    /// the folder so another program may open it. Dropping the handle does
    /// the same, without saying whether it worked.
    pub fn close(self) -> Result<()> {
        match self.handle {
            Handle::Write(db) => db.close().map_err(driver),
            Handle::Read(_) => Ok(()),
        }
    }

    /// Writes what is in memory to disk and syncs it, keeping the folder
    /// open.
    pub fn flush(&self) -> Result<()> {
        let db = self.writer("flush")?;
        db.flush().and_then(|()| db.sync()).map_err(driver)
    }

    /// The bytes the folder's data files take on disk, for a settings page.
    pub fn disk_bytes(&self) -> u64 {
        match &self.handle {
            Handle::Write(db) => db.stats().file_bytes,
            Handle::Read(r) => r.stats().file_bytes,
        }
    }

    /// Checks that each model fits the store. There is nothing to create:
    /// a table's rows appear with its first insert.
    pub fn migrate(&self, models: &[&TableDef]) -> Result<()> {
        models.iter().try_for_each(|t| Layout::of(t).map(|_| ()))
    }

    fn writer(&self, what: &str) -> Result<&Talora> {
        match &self.handle {
            Handle::Write(db) => Ok(db),
            Handle::Read(_) => Err(unsupported(format!("{what} on a read-only TaloraDB handle"))),
        }
    }

    /// Runs one scan on whichever handle this is.
    fn scan(&self, q: &Query<'_>, f: impl FnMut(talora::Row<'_>) -> bool) -> Result<()> {
        match &self.handle {
            Handle::Write(db) => {
                let mut s = db.scanner();
                db.scan(q, &mut s, f).map(|_| ()).map_err(driver)
            }
            Handle::Read(r) => {
                r.refresh().map_err(driver)?;
                let mut s = r.scanner();
                r.scan(q, &mut s, f).map(|_| ()).map_err(driver)
            }
        }
    }

    /// Every row the query selects, decoded, after the model's `after_find`
    /// hook.
    pub fn all<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<Vec<M>> {
        let h = hooks();
        let mut out = Vec::new();
        for r in self.rows(q)? {
            let mut m = M::from_row(r)?;
            m.__after_find(&h)?;
            out.push(m);
        }
        Ok(out)
    }

    /// The first row the query selects.
    pub fn first<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<Option<M>> {
        Ok(self.all(&q.first_query())?.pop())
    }

    /// How many rows the query selects, after its offset and limit.
    pub fn count<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<i64> {
        let layout = Layout::of(M::TABLE)?;
        let plan = Plan::of(&layout, q)?;
        let mut n: u64 = 0;
        if !plan.empty {
            let query = plan.query(M::TABLE.name.as_bytes());
            let query = query.without_body().select(&[]);
            self.scan(&query, |_| {
                n += 1;
                true
            })?;
        }
        let (limit, offset) = q.page();
        let n = n.saturating_sub(offset.unwrap_or(0));
        let n = limit.map_or(n, |l| n.min(l));
        i64::try_from(n).map_err(|_| unsupported("a count past i64::MAX"))
    }

    /// Whether the query selects any row.
    pub fn exists<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<bool> {
        Ok(self.count(&q.first_query())? > 0)
    }

    /// The row whose primary key is `key`.
    pub fn find<M: Model<Shard = Unsharded>, K: SqlType>(&self, key: K) -> Result<Option<M>> {
        let (ki, _) = key_of(M::TABLE)?;
        let layout = Layout::of(M::TABLE)?;
        let want = key.to_value();
        let f = if ki == layout.time {
            None
        } else {
            Some(field_cmp(&M::TABLE.columns[ki], CmpOp::Eq, &want)?)
        };
        let (start, end) = if ki == layout.time {
            let t = nanos(&want)?;
            (t, t.saturating_add(1))
        } else {
            (0, u64::MAX)
        };
        let mut q = Query::range(start, end).source(M::TABLE.name.as_bytes()).limit(1);
        if let Some(f) = &f {
            q = q.filter(f);
        }
        let mut found = None;
        let mut failed = None;
        self.scan(&q, |r| {
            match row_of(M::TABLE, &layout, &r) {
                Ok(row) => found = Some(row),
                Err(e) => failed = Some(e),
            }
            false
        })?;
        if let Some(e) = failed {
            return Err(e);
        }
        let Some(row) = found else { return Ok(None) };
        let mut m = M::from_row(row)?;
        m.__after_find(&hooks())?;
        Ok(Some(m))
    }

    /// Like [`find`](Self::find), with [`Error::NotFound`] for no row.
    pub fn get<M: Model<Shard = Unsharded>, K: SqlType>(&self, key: K) -> Result<M> {
        self.find(key)?.ok_or(Error::NotFound)
    }

    /// Appends one row, after the model's `before_create` hook.
    pub fn insert<M: Model<Shard = Unsharded>>(&self, m: &mut M) -> Result<()> {
        self.insert_many(std::slice::from_mut(m))
    }

    /// Appends rows in one write: every row is kept, or none is.
    pub fn insert_many<M: Model<Shard = Unsharded>>(&self, rows: &mut [M]) -> Result<()> {
        let db = self.writer("INSERT")?;
        let layout = Layout::of(M::TABLE)?;
        key_of(M::TABLE)?;
        if rows.is_empty() {
            return Ok(());
        }
        let h = hooks();
        for r in rows.iter_mut() {
            r.__before_create(&h)?;
        }
        let mut batch = WriteBatch::new();
        for r in rows.iter() {
            push(&mut batch, M::TABLE, &layout, r.to_values())?;
        }
        db.write_with(&batch, self.durability).map_err(driver)?;
        for r in rows.iter_mut() {
            r.__after_create(&h)?;
        }
        Ok(())
    }

    /// Deletes the rows older than a cut-off: the query's filter must be
    /// `lt` or `le` on the time column and nothing else. Returns how many
    /// rows went, which can be fewer than match (see the module's notes).
    pub fn delete<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<u64> {
        let db = self.writer("DELETE")?;
        let layout = Layout::of(M::TABLE)?;
        let before = match q.filter_expr() {
            Some(Expr::Cmp {
                col,
                op: CmpOp::Lt,
                arg,
            }) if *col == layout.time => nanos(arg)?,
            Some(Expr::Cmp {
                col,
                op: CmpOp::Le,
                arg,
            }) if *col == layout.time => nanos(arg)?.saturating_add(1),
            None => return Err(unsupported("DELETE with no filter")),
            Some(_) => {
                return Err(unsupported(format!(
                    "{}: TaloraDB deletes only by time: filter on {} with lt or le and nothing else",
                    M::TABLE.name,
                    M::TABLE.columns[layout.time].name
                )))
            }
        };
        Ok(db.drop_before(before).map_err(driver)?.rows)
    }

    /// Deletes every row that is on disk. Rows still in memory stay until
    /// the next delete, so flush first to drop everything.
    pub fn delete_all<M: Model<Shard = Unsharded>>(&self, _q: &Select<M>) -> Result<u64> {
        let db = self.writer("DELETE")?;
        Layout::of(M::TABLE)?;
        Ok(db.drop_before(u64::MAX).map_err(driver)?.rows)
    }

    /// Refused: rows do not change once written.
    pub fn update<M: Model<Shard = Unsharded>>(&self, _q: &Select<M>, _set: Vec<crate::Assign<M>>) -> Result<u64> {
        Err(unsupported(format!(
            "{}: UPDATE on TaloraDB, whose rows do not change once written",
            M::TABLE.name
        )))
    }

    fn rows<M: Model<Shard = Unsharded>>(&self, q: &Select<M>) -> Result<Vec<Row>> {
        let layout = Layout::of(M::TABLE)?;
        let plan = Plan::of(&layout, q)?;
        let (limit, offset) = q.page();
        let want = limit.map(|l| l.saturating_add(offset.unwrap_or(0)));
        if plan.empty || want == Some(0) {
            return Ok(Vec::new());
        }
        let query = plan.query(M::TABLE.name.as_bytes());
        // Rows come in time order. Ties are put in order below, so the scan
        // goes on past the limit while rows share the time of the last one.
        let ties = !plan.then.is_empty();
        let mut out: Vec<(u64, Row)> = Vec::new();
        let mut failed = None;
        self.scan(&query, |r| {
            if let Some(w) = want {
                if out.len() as u64 >= w && (!ties || out.last().is_some_and(|(t, _)| *t != r.ts)) {
                    return false;
                }
            }
            match row_of(M::TABLE, &layout, &r) {
                Ok(row) => {
                    out.push((r.ts, row));
                    true
                }
                Err(e) => {
                    failed = Some(e);
                    false
                }
            }
        })?;
        if let Some(e) = failed {
            return Err(e);
        }
        if ties {
            out.sort_by(|(ta, a), (tb, b)| {
                let by_time = if plan.newest_first { tb.cmp(ta) } else { ta.cmp(tb) };
                plan.then.iter().fold(by_time, |o, (i, desc)| {
                    o.then_with(|| {
                        let c = cmp_values(&a[*i], &b[*i]);
                        if *desc {
                            c.reverse()
                        } else {
                            c
                        }
                    })
                })
            });
        }
        let skip = usize::try_from(offset.unwrap_or(0)).unwrap_or(usize::MAX);
        let take = limit.map_or(usize::MAX, |l| usize::try_from(l).unwrap_or(usize::MAX));
        Ok(out.into_iter().skip(skip).take(take).map(|(_, r)| r).collect())
    }
}

fn hooks() -> Offline<Postgres> {
    Offline::new()
}

fn key_of(t: &TableDef) -> Result<(usize, &'static ColumnDef)> {
    match t.primary_key() {
        Some((_, c)) if c.auto_increment => Err(unsupported(format!(
            "{}.{}: TaloraDB generates no keys; supply the key, such as a UUID v7",
            t.name, c.name
        ))),
        Some(k) => Ok(k),
        None => Err(unsupported(format!(
            "{}: TaloraDB needs a single-column primary key",
            t.name
        ))),
    }
}

/// Where a model's time is, once its columns are checked.
struct Layout {
    time: usize,
}

impl Layout {
    fn of(t: &TableDef) -> Result<Self> {
        for c in t.columns {
            if c.soft_delete {
                return Err(unsupported(format!(
                    "{}.{}: soft delete on TaloraDB, whose rows do not change once written",
                    t.name, c.name
                )));
            }
            if c.generated.is_some() {
                return Err(unsupported(format!(
                    "{}.{}: a generated column on TaloraDB",
                    t.name, c.name
                )));
            }
            if !fits(c.ty) {
                return Err(unsupported(format!(
                    "{}.{}: TaloraDB fields hold booleans, numbers, text and timestamps, not {:?}",
                    t.name, c.name, c.ty
                )));
            }
        }
        let time = t
            .columns
            .iter()
            .position(|c| c.ty == ColumnType::Timestamp && !c.nullable)
            .ok_or_else(|| {
                unsupported(format!(
                    "{}: TaloraDB needs a time column, a NOT NULL timestamp",
                    t.name
                ))
            })?;
        Ok(Layout { time })
    }
}

fn fits(ty: ColumnType) -> bool {
    matches!(
        ty,
        ColumnType::Bool
            | ColumnType::SmallInt
            | ColumnType::Int
            | ColumnType::BigInt
            | ColumnType::Real
            | ColumnType::Double
            | ColumnType::Text
            | ColumnType::Varchar(_)
            | ColumnType::Uuid
            | ColumnType::Json
            | ColumnType::Timestamp
    )
}

/// A time as TaloraDB's nanoseconds.
fn nanos(v: &Value) -> Result<u64> {
    let Value::Timestamp(t) = v else {
        return Err(unsupported(format!(
            "a {} where the time column wants a timestamp",
            v.kind_name()
        )));
    };
    t.timestamp_nanos_opt()
        .and_then(|n| u64::try_from(n).ok())
        .ok_or_else(|| unsupported(format!("{t}: TaloraDB keeps times from 1970 to 2262")))
}

fn time_of(ts: u64) -> Result<DateTime<Utc>> {
    let n = i64::try_from(ts).map_err(|_| unsupported(format!("a TaloraDB time past 2262: {ts}")))?;
    Ok(Utc.timestamp_nanos(n))
}

fn decode(column: &'static str, expected: &'static str, found: &Value) -> Error {
    Error::Decode(DecodeError::new(expected, found).in_column(column))
}

/// A value as a TaloraDB field, owned, since the field borrows its text.
enum Field {
    Int(i64),
    Float(f64),
    Bool(bool),
    Str(String),
}

impl Field {
    fn of(c: &ColumnDef, v: &Value) -> Result<Option<Self>> {
        Ok(Some(match v {
            Value::Null(_) => return Ok(None),
            Value::Bool(b) => Field::Bool(*b),
            Value::I16(n) => Field::Int((*n).into()),
            Value::I32(n) => Field::Int((*n).into()),
            Value::I64(n) => Field::Int(*n),
            Value::F32(n) => Field::Float((*n).into()),
            Value::F64(n) => Field::Float(*n),
            Value::Text(s) => Field::Str(s.clone()),
            Value::Uuid(u) => Field::Str(u.hyphenated().to_string()),
            Value::Json(j) => Field::Str(j.to_string()),
            Value::Timestamp(t) => Field::Int(
                t.timestamp_nanos_opt()
                    .ok_or_else(|| unsupported(format!("{}: {t} is past what nanoseconds hold", c.name)))?,
            ),
            other => {
                return Err(unsupported(format!(
                    "{}: a {} in a TaloraDB field",
                    c.name,
                    other.kind_name()
                )))
            }
        }))
    }

    fn value(&self) -> talora::Value<'_> {
        match self {
            Field::Int(n) => talora::Value::Int(*n),
            Field::Float(n) => talora::Value::Float(*n),
            Field::Bool(b) => talora::Value::Bool(*b),
            Field::Str(s) => talora::Value::Str(s.as_bytes()),
        }
    }
}

fn push(batch: &mut WriteBatch, t: &TableDef, layout: &Layout, values: Vec<Value>) -> Result<()> {
    if values.len() != t.columns.len() {
        return Err(unsupported(format!("{}: a row of {} values", t.name, values.len())));
    }
    let ts = nanos(&values[layout.time])?;
    batch.push(ts, t.name.as_bytes(), SEVERITY, b"").map_err(driver)?;
    for (i, (c, v)) in t.columns.iter().zip(values.iter()).enumerate() {
        if i == layout.time {
            continue;
        }
        if let Some(f) = Field::of(c, v)? {
            batch.field(c.name, f.value()).map_err(driver)?;
        }
    }
    Ok(())
}

/// A row read back, as the model's values in declaration order.
fn row_of(t: &'static TableDef, layout: &Layout, r: &talora::Row<'_>) -> Result<Row> {
    t.columns
        .iter()
        .enumerate()
        .map(|(i, c)| {
            if i == layout.time {
                return time_of(r.ts).map(Value::Timestamp);
            }
            match r.fields.get(c.name) {
                None => Ok(Value::Null(c.ty)),
                Some(v) => value_of(c, v),
            }
        })
        .collect()
}

fn value_of(c: &'static ColumnDef, v: talora::Value<'_>) -> Result<Value> {
    let found = match v {
        talora::Value::Int(n) => Value::I64(n),
        talora::Value::Float(n) => Value::F64(n),
        talora::Value::Bool(b) => Value::Bool(b),
        talora::Value::Str(s) => Value::Text(String::from_utf8_lossy(s).into_owned()),
    };
    let wrong = || decode(c.name, "a field of the column's type", &found);
    Ok(match (c.ty, v) {
        (ColumnType::Bool, talora::Value::Bool(b)) => Value::Bool(b),
        (ColumnType::SmallInt, talora::Value::Int(n)) => Value::I16(i16::try_from(n).map_err(|_| wrong())?),
        (ColumnType::Int, talora::Value::Int(n)) => Value::I32(i32::try_from(n).map_err(|_| wrong())?),
        (ColumnType::BigInt, talora::Value::Int(n)) => Value::I64(n),
        // An f32 widened to f64 comes back exactly.
        #[allow(clippy::cast_possible_truncation)]
        (ColumnType::Real, talora::Value::Float(n)) => Value::F32(n as f32),
        (ColumnType::Double, talora::Value::Float(n)) => Value::F64(n),
        (ColumnType::Text | ColumnType::Varchar(_), talora::Value::Str(s)) => {
            Value::Text(String::from_utf8(s.to_vec()).map_err(|_| decode(c.name, "UTF-8 text", &found))?)
        }
        (ColumnType::Uuid, talora::Value::Str(s)) => Value::Uuid(
            std::str::from_utf8(s)
                .ok()
                .and_then(|s| uuid::Uuid::parse_str(s).ok())
                .ok_or_else(|| decode(c.name, "a UUID", &found))?,
        ),
        (ColumnType::Json, talora::Value::Str(s)) => {
            Value::Json(serde_json::from_slice(s).map_err(|_| decode(c.name, "JSON", &found))?)
        }
        (ColumnType::Timestamp, talora::Value::Int(n)) => Value::Timestamp(Utc.timestamp_nanos(n)),
        _ => return Err(wrong()),
    })
}

/// How a query runs: the time range, the field filter and the order.
struct Plan {
    start: u64,
    end: u64,
    filter: Option<Filter>,
    newest_first: bool,
    /// The order terms after the time, to break ties: (column, descending).
    then: Vec<(usize, bool)>,
    /// The time range is empty, so nothing matches.
    empty: bool,
}

impl Plan {
    fn of<M: Model<Shard = Unsharded>>(layout: &Layout, q: &Select<M>) -> Result<Self> {
        let t = M::TABLE;
        if q.is_locking() {
            return Err(unsupported("row locks on TaloraDB"));
        }
        let (newest_first, then) = match q.order_terms() {
            [] => (false, Vec::new()),
            [(c, desc), rest @ ..] if *c == layout.time => (*desc, rest.to_vec()),
            _ => {
                return Err(unsupported(format!(
                    "{}: TaloraDB orders by time first: order by {} before any other column",
                    t.name, t.columns[layout.time].name
                )))
            }
        };
        let mut plan = Plan {
            start: 0,
            end: u64::MAX,
            filter: None,
            newest_first,
            then,
            empty: false,
        };
        let parts = match q.filter_expr() {
            None => &[][..],
            Some(Expr::And(parts)) => parts.as_slice(),
            Some(e) => std::slice::from_ref(e),
        };
        let mut rest = Vec::new();
        for p in parts {
            if !plan.narrow(layout, p)? {
                rest.push(p);
            }
        }
        let mut filter: Option<Filter> = None;
        for e in rest {
            let f = lower(t, layout, e)?;
            filter = Some(match filter {
                None => f,
                Some(g) => g.and(f),
            });
        }
        plan.filter = filter;
        if plan.start >= plan.end {
            plan.empty = true;
        }
        Ok(plan)
    }

    /// Narrows the time range by a comparison on the time column. Says
    /// whether `e` was one.
    fn narrow(&mut self, layout: &Layout, e: &Expr) -> Result<bool> {
        let Expr::Cmp { col, op, arg } = e else {
            if let Expr::In { col, .. } | Expr::Null { col, .. } = e {
                if *col == layout.time {
                    return Err(unsupported("is_in or is_null on the time column of TaloraDB"));
                }
            }
            return Ok(false);
        };
        if *col != layout.time {
            return Ok(false);
        }
        let n = nanos(arg)?;
        match op {
            CmpOp::Eq => {
                self.start = self.start.max(n);
                self.end = self.end.min(n.saturating_add(1));
            }
            CmpOp::Lt => self.end = self.end.min(n),
            CmpOp::Le => self.end = self.end.min(n.saturating_add(1)),
            CmpOp::Gt => self.start = self.start.max(n.saturating_add(1)),
            CmpOp::Ge => self.start = self.start.max(n),
            CmpOp::Ne | CmpOp::Like => {
                return Err(unsupported("ne or like on the time column of TaloraDB"));
            }
        }
        Ok(true)
    }

    fn query<'a>(&'a self, source: &'a [u8]) -> Query<'a> {
        let mut q = Query::range(self.start, self.end).source(source);
        if let Some(f) = &self.filter {
            q = q.filter(f);
        }
        if self.newest_first {
            q = q.newest_first();
        }
        q
    }
}

/// Lowers a filter over fields to TaloraDB's.
fn lower(t: &TableDef, layout: &Layout, e: &Expr) -> Result<Filter> {
    let column = |col: usize| -> Result<&'static ColumnDef> {
        if col == layout.time {
            return Err(unsupported(format!(
                "{}: a filter on the time column {} inside or: put it at the top of the filter, joined with and",
                t.name, t.columns[layout.time].name
            )));
        }
        t.columns
            .get(col)
            .ok_or_else(|| unsupported("a column the model does not have"))
    };
    Ok(match e {
        Expr::Cmp { col, op, arg } => field_cmp(column(*col)?, *op, arg)?,
        Expr::In { col, args, negated } => {
            let c = column(*col)?;
            let vals = args.iter().map(|v| Field::of(c, v)).collect::<Result<Vec<_>>>()?;
            // SQL's IN never matches NULL, whatever the list holds.
            let vals: Vec<Field> = vals.into_iter().flatten().collect();
            let key = talora::field(c.name);
            let any = if vals.is_empty() {
                Filter::all().not()
            } else {
                key.is_in(vals.iter().map(Field::value))
            };
            if *negated {
                any.not().and(key.exists())
            } else {
                any
            }
        }
        Expr::Null { col, negated } => {
            let key = talora::field(column(*col)?.name);
            if *negated {
                key.exists()
            } else {
                key.missing()
            }
        }
        Expr::And(parts) => fold(t, layout, parts, Filter::and, true)?,
        Expr::Or(parts) => fold(t, layout, parts, Filter::or, false)?,
        Expr::Not(_) => {
            return Err(unsupported(
                "not on TaloraDB: it would match a NULL where SQL's NOT does not; write the opposite comparison",
            ))
        }
        Expr::Match { .. } => return Err(unsupported("full-text search on TaloraDB")),
        Expr::Contains { .. } => return Err(unsupported("contains on TaloraDB, which keeps no arrays")),
    })
}

fn fold(
    t: &TableDef,
    layout: &Layout,
    parts: &[Expr],
    join: fn(Filter, Filter) -> Filter,
    empty_is_all: bool,
) -> Result<Filter> {
    let mut out: Option<Filter> = None;
    for p in parts {
        let f = lower(t, layout, p)?;
        out = Some(match out {
            None => f,
            Some(g) => join(g, f),
        });
    }
    // An empty `and` matches every row; an empty `or` none.
    Ok(out.unwrap_or_else(|| {
        if empty_is_all {
            Filter::all()
        } else {
            Filter::all().not()
        }
    }))
}

fn field_cmp(c: &ColumnDef, op: CmpOp, arg: &Value) -> Result<Filter> {
    let key = talora::field(c.name);
    if op == CmpOp::Like {
        let Value::Text(p) = arg else {
            return Err(unsupported("like with a pattern that is not text"));
        };
        return like(&key, c, p);
    }
    let Some(v) = Field::of(c, arg)? else {
        // A comparison with NULL is never true in SQL.
        return Ok(Filter::all().not());
    };
    let v = v.value();
    Ok(match op {
        CmpOp::Eq => key.eq(v),
        // SQL's <> leaves out NULLs.
        CmpOp::Ne => key.ne(v).and(key.exists()),
        CmpOp::Lt => key.lt(v),
        CmpOp::Le => key.le(v),
        CmpOp::Gt => key.gt(v),
        CmpOp::Ge => key.ge(v),
        CmpOp::Like => return Err(unsupported("like")),
    })
}

/// `like` with a plain prefix (`"user.%"`) or no wildcard at all.
fn like(key: &talora::FieldRef<'_>, c: &ColumnDef, p: &str) -> Result<Filter> {
    let refuse = || {
        unsupported(format!(
            "{}: like {p:?} on TaloraDB, which takes a plain prefix such as \"user.%\" or no wildcard",
            c.name
        ))
    };
    if p.contains('_') || p.contains('\\') {
        return Err(refuse());
    }
    match p.find('%') {
        None => Ok(key.eq(p)),
        Some(i) if i + 1 == p.len() => {
            let prefix = &p[..i];
            Ok(if prefix.is_empty() {
                key.exists()
            } else {
                key.starts_with(prefix)
            })
        }
        Some(_) => Err(refuse()),
    }
}

/// Orders two values of one column for breaking ties, NULLs first.
fn cmp_values(a: &Value, b: &Value) -> std::cmp::Ordering {
    use std::cmp::Ordering::{Equal, Greater, Less};
    match (a, b) {
        (Value::Null(_), Value::Null(_)) => Equal,
        (Value::Null(_), _) => Less,
        (_, Value::Null(_)) => Greater,
        (Value::Bool(x), Value::Bool(y)) => x.cmp(y),
        (Value::I16(x), Value::I16(y)) => x.cmp(y),
        (Value::I32(x), Value::I32(y)) => x.cmp(y),
        (Value::I64(x), Value::I64(y)) => x.cmp(y),
        (Value::F32(x), Value::F32(y)) => x.total_cmp(y),
        (Value::F64(x), Value::F64(y)) => x.total_cmp(y),
        (Value::Text(x), Value::Text(y)) => x.cmp(y),
        (Value::Uuid(x), Value::Uuid(y)) => x.cmp(y),
        (Value::Timestamp(x), Value::Timestamp(y)) => x.cmp(y),
        (Value::Json(x), Value::Json(y)) => x.to_string().cmp(&y.to_string()),
        _ => Equal,
    }
}
