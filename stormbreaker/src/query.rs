//! The typed query builder.
//!
//! Columns are typed handles the derive emits as associated constants
//! (`User::EMAIL`), so a predicate on a column that does not exist, or with a
//! value of the wrong type, is a compile error. Building a query records its
//! structure and its values separately: the structure is the cache key of
//! [`crate::cache`], so the SQL text for a shape is built once.

use std::collections::hash_map::DefaultHasher;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;

use crate::cache;
use crate::dialect::Dialect;
use crate::error::{Error, Result};
use crate::executor::Executor;
use crate::model::{select_list, Model};
use crate::schema::{ColumnType, TableDef};
use crate::value::{SqlType, Value};

/// A typed column of model `M` holding Rust type `T`.
pub struct Col<M, T> {
    index: usize,
    name: &'static str,
    _m: PhantomData<fn() -> (M, T)>,
}

impl<M, T> Clone for Col<M, T> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<M, T> Copy for Col<M, T> {}

impl<M, T> std::fmt::Debug for Col<M, T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Col({})", self.name)
    }
}

impl<M, T> Col<M, T> {
    #[doc(hidden)]
    pub const fn new(index: usize, name: &'static str) -> Self {
        Col {
            index,
            name,
            _m: PhantomData,
        }
    }

    /// The column's name in the database.
    pub const fn name(&self) -> &'static str {
        self.name
    }

    /// Ascending order on this column.
    pub fn asc(self) -> Order<M> {
        Order {
            col: self.index,
            desc: false,
            _m: PhantomData,
        }
    }

    /// Descending order on this column.
    pub fn desc(self) -> Order<M> {
        Order {
            col: self.index,
            desc: true,
            _m: PhantomData,
        }
    }

    /// The column with its Rust type erased, for lists of columns of one
    /// model: an upsert's conflict target and its updated columns.
    pub fn any(self) -> AnyCol<M> {
        AnyCol {
            index: self.index,
            _m: PhantomData,
        }
    }

    pub fn is_null(self) -> Pred<M> {
        Pred::new(Expr::Null {
            col: self.index,
            negated: false,
        })
    }

    pub fn is_not_null(self) -> Pred<M> {
        Pred::new(Expr::Null {
            col: self.index,
            negated: true,
        })
    }
}

impl<M, T: crate::value::ArrayElem> Col<M, Vec<T>> {
    /// The array holds `v`: `v = ANY (col)` on PostgreSQL, a search of the
    /// JSON array elsewhere. Not indexed on MySQL or SQLite.
    pub fn contains(self, v: impl Into<T>) -> Pred<M> {
        Pred::new(Expr::Contains {
            col: self.index,
            arg: v.into().to_value(),
        })
    }
}

impl<M, T: SqlType> Col<M, T> {
    fn cmp(self, op: CmpOp, v: T) -> Pred<M> {
        Pred::new(Expr::Cmp {
            col: self.index,
            op,
            arg: v.to_value(),
        })
    }

    /// `= v`. Comparing with `None` becomes `IS NULL`, which is what was meant.
    pub fn eq(self, v: impl Into<T>) -> Pred<M> {
        self.cmp(CmpOp::Eq, v.into())
    }
    /// `<> v`. Comparing with `None` becomes `IS NOT NULL`.
    pub fn ne(self, v: impl Into<T>) -> Pred<M> {
        self.cmp(CmpOp::Ne, v.into())
    }
    pub fn lt(self, v: impl Into<T>) -> Pred<M> {
        self.cmp(CmpOp::Lt, v.into())
    }
    pub fn le(self, v: impl Into<T>) -> Pred<M> {
        self.cmp(CmpOp::Le, v.into())
    }
    pub fn gt(self, v: impl Into<T>) -> Pred<M> {
        self.cmp(CmpOp::Gt, v.into())
    }
    pub fn ge(self, v: impl Into<T>) -> Pred<M> {
        self.cmp(CmpOp::Ge, v.into())
    }

    /// `LIKE pattern`. The pattern is bound, never spliced into the SQL.
    pub fn like(self, pattern: impl Into<String>) -> Pred<M> {
        Pred::new(Expr::Cmp {
            col: self.index,
            op: CmpOp::Like,
            arg: Value::Text(pattern.into()),
        })
    }

    /// `IN (...)`. An empty list matches nothing.
    pub fn is_in<I, V>(self, values: I) -> Pred<M>
    where
        I: IntoIterator<Item = V>,
        V: Into<T>,
    {
        let args = values.into_iter().map(|v| v.into().to_value()).collect();
        Pred::new(Expr::In {
            col: self.index,
            args,
            negated: false,
        })
    }

    /// `NOT IN (...)`. An empty list matches everything.
    pub fn not_in<I, V>(self, values: I) -> Pred<M>
    where
        I: IntoIterator<Item = V>,
        V: Into<T>,
    {
        let args = values.into_iter().map(|v| v.into().to_value()).collect();
        Pred::new(Expr::In {
            col: self.index,
            args,
            negated: true,
        })
    }

    /// `BETWEEN lo AND hi`, inclusive.
    pub fn between(self, lo: impl Into<T>, hi: impl Into<T>) -> Pred<M> {
        self.ge(lo).and(self.le(hi))
    }

    /// A full-text match on a `#[storm(fulltext)]` column: PostgreSQL's
    /// `websearch_to_tsquery`, MySQL's `MATCH ... AGAINST`, or SQLite FTS5.
    /// Words are ANDed; the search text is bound, never spliced.
    pub fn matches(self, search: impl Into<String>) -> Pred<M> {
        Pred::new(Expr::Match {
            col: self.index,
            arg: search.into(),
        })
    }

    /// An assignment for [`Select::update`].
    pub fn set(self, v: impl Into<T>) -> Assign<M> {
        Assign {
            col: self.index,
            value: v.into().to_value(),
            _m: PhantomData,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum CmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Like,
}

impl CmpOp {
    fn sql(self) -> &'static str {
        match self {
            CmpOp::Eq => " = ",
            CmpOp::Ne => " <> ",
            CmpOp::Lt => " < ",
            CmpOp::Le => " <= ",
            CmpOp::Gt => " > ",
            CmpOp::Ge => " >= ",
            CmpOp::Like => " LIKE ",
        }
    }
}

#[derive(Debug, Clone)]
pub(crate) enum Expr {
    Cmp {
        col: usize,
        op: CmpOp,
        arg: Value,
    },
    In {
        col: usize,
        args: Vec<Value>,
        negated: bool,
    },
    Null {
        col: usize,
        negated: bool,
    },
    And(Vec<Expr>),
    Or(Vec<Expr>),
    Not(Box<Expr>),
    Match {
        col: usize,
        arg: String,
    },
    /// An array column holds `arg`.
    Contains {
        col: usize,
        arg: Value,
    },
}

impl Expr {
    /// Hashes the structure and none of the values — except what changes the
    /// text: a list's length, and whether an equality compares with NULL.
    fn shape(&self, h: &mut impl Hasher) {
        match self {
            Expr::Cmp { col, op, arg } => {
                0u8.hash(h);
                col.hash(h);
                op.hash(h);
                arg.is_null().hash(h);
            }
            Expr::In { col, args, negated } => {
                1u8.hash(h);
                col.hash(h);
                args.len().hash(h);
                negated.hash(h);
            }
            Expr::Null { col, negated } => {
                2u8.hash(h);
                col.hash(h);
                negated.hash(h);
            }
            Expr::And(xs) | Expr::Or(xs) => {
                (if matches!(self, Expr::And(_)) { 3u8 } else { 4u8 }).hash(h);
                xs.len().hash(h);
                for x in xs {
                    x.shape(h);
                }
            }
            Expr::Not(x) => {
                5u8.hash(h);
                x.shape(h);
            }
            Expr::Match { col, .. } => {
                6u8.hash(h);
                col.hash(h);
            }
            Expr::Contains { col, .. } => {
                7u8.hash(h);
                col.hash(h);
            }
        }
    }

    /// The first column a full-text match names that has no full-text
    /// index.
    fn unindexed_match(&self, t: &TableDef) -> Option<&'static str> {
        match self {
            Expr::Match { col, .. } => Some(t.columns[*col]).filter(|c| !c.full_text).map(|c| c.name),
            Expr::And(xs) | Expr::Or(xs) => xs.iter().find_map(|x| x.unindexed_match(t)),
            Expr::Not(x) => x.unindexed_match(t),
            _ => None,
        }
    }

    /// Renders the condition. `q` qualifies every column with a table
    /// alias, for a join.
    fn render<D: Dialect>(&self, t: &TableDef, q: Option<&str>, buf: &mut String, n: &mut usize) {
        let col = |buf: &mut String, i: usize| {
            if let Some(q) = q {
                D::quote(buf, q);
                buf.push('.');
            }
            D::quote(buf, t.columns[i].name)
        };
        match self {
            Expr::Cmp { col: c, op, arg } => {
                col(buf, *c);
                match (op, arg.is_null()) {
                    (CmpOp::Eq, true) => buf.push_str(" IS NULL"),
                    (CmpOp::Ne, true) => buf.push_str(" IS NOT NULL"),
                    _ => {
                        buf.push_str(op.sql());
                        *n += 1;
                        D::placeholder(buf, *n);
                    }
                }
            }
            Expr::In { col: c, args, negated } => {
                if args.is_empty() {
                    buf.push_str(if *negated { "1 = 1" } else { "1 = 0" });
                    return;
                }
                col(buf, *c);
                buf.push_str(if *negated { " NOT IN (" } else { " IN (" });
                for i in 0..args.len() {
                    if i > 0 {
                        buf.push_str(", ");
                    }
                    *n += 1;
                    D::placeholder(buf, *n);
                }
                buf.push(')');
            }
            Expr::Null { col: c, negated } => {
                col(buf, *c);
                buf.push_str(if *negated { " IS NOT NULL" } else { " IS NULL" });
            }
            Expr::And(xs) | Expr::Or(xs) => {
                let sep = if matches!(self, Expr::And(_)) { " AND " } else { " OR " };
                buf.push('(');
                for (i, x) in xs.iter().enumerate() {
                    if i > 0 {
                        buf.push_str(sep);
                    }
                    x.render::<D>(t, q, buf, n);
                }
                buf.push(')');
            }
            Expr::Not(x) => {
                buf.push_str("NOT (");
                x.render::<D>(t, q, buf, n);
                buf.push(')');
            }
            Expr::Match { col: c, .. } => {
                let name = t.columns[*c].name;
                *n += 1;
                D::full_text_match(buf, q, name, &format!("{}_{name}_fts", t.name), *n);
            }
            Expr::Contains { col: c, .. } => {
                let mut col = String::new();
                crate::dialect::qualify::<D>(&mut col, q);
                D::quote(&mut col, t.columns[*c].name);
                *n += 1;
                D::array_contains(buf, &col, *n);
            }
        }
    }

    fn bind<D: Dialect>(&self, out: &mut Vec<Value>) {
        match self {
            Expr::Cmp { arg, .. } => {
                if !arg.is_null() {
                    out.push(arg.clone());
                }
            }
            Expr::In { args, .. } => out.extend(args.iter().cloned()),
            Expr::Null { .. } => {}
            Expr::And(xs) | Expr::Or(xs) => xs.iter().for_each(|x| x.bind::<D>(out)),
            Expr::Not(x) => x.bind::<D>(out),
            Expr::Match { arg, .. } => out.push(Value::Text(D::full_text_query(arg))),
            Expr::Contains { arg, .. } => out.push(D::array_elem_arg(arg)),
        }
    }
}

/// A condition on model `M`. Combine with [`Pred::and`], [`Pred::or`] and
/// [`Pred::not`].
#[derive(Debug)]
pub struct Pred<M> {
    expr: Expr,
    _m: PhantomData<fn() -> M>,
}

impl<M> Clone for Pred<M> {
    fn clone(&self) -> Self {
        Pred::new(self.expr.clone())
    }
}

impl<M> Pred<M> {
    fn new(expr: Expr) -> Self {
        Pred { expr, _m: PhantomData }
    }

    pub fn and(self, other: Pred<M>) -> Pred<M> {
        match self.expr {
            Expr::And(mut xs) => {
                xs.push(other.expr);
                Pred::new(Expr::And(xs))
            }
            e => Pred::new(Expr::And(vec![e, other.expr])),
        }
    }

    pub fn or(self, other: Pred<M>) -> Pred<M> {
        match self.expr {
            Expr::Or(mut xs) => {
                xs.push(other.expr);
                Pred::new(Expr::Or(xs))
            }
            e => Pred::new(Expr::Or(vec![e, other.expr])),
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn not(self) -> Pred<M> {
        Pred::new(Expr::Not(Box::new(self.expr)))
    }
}

/// An ORDER BY term.
#[derive(Debug)]
pub struct Order<M> {
    col: usize,
    desc: bool,
    _m: PhantomData<fn() -> M>,
}

impl<M> Clone for Order<M> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<M> Copy for Order<M> {}

/// A column of model `M` of any type. See [`Col::any`].
#[derive(Debug)]
pub struct AnyCol<M> {
    pub(crate) index: usize,
    _m: PhantomData<fn() -> M>,
}

impl<M> Clone for AnyCol<M> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<M> Copy for AnyCol<M> {}

/// A `SET column = value` term.
#[derive(Debug)]
pub struct Assign<M> {
    col: usize,
    value: Value,
    _m: PhantomData<fn() -> M>,
}

impl<M> Assign<M> {
    #[cfg_attr(not(any(feature = "mongo", feature = "cassandra")), allow(dead_code))]
    pub(crate) fn parts(&self) -> (usize, &Value) {
        (self.col, &self.value)
    }
}

/// How a locking read waits for rows another transaction holds.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum LockWait {
    /// Wait for the lock.
    Wait,
    /// Leave out locked rows: a queue worker's claim.
    SkipLocked,
    /// Fail at once if any row is locked.
    NoWait,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
struct Lock {
    share: bool,
    wait: LockWait,
}

/// Which rows of a soft-delete table a query sees.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub(crate) enum Deleted {
    #[default]
    Exclude,
    Include,
    Only,
}

/// An aggregate function.
#[derive(Debug, Hash, Clone, Copy, PartialEq, Eq)]
enum Agg {
    Sum,
    Avg,
    Min,
    Max,
}

#[derive(Hash, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Select,
    Count,
    /// One aggregate over a column.
    Aggregate(Agg, usize),
    /// `SELECT col, COUNT(*) ... GROUP BY col`.
    CountBy(usize),
    Delete,
    Update,
    /// Sets the soft-delete marker.
    SoftDelete,
    /// Clears it.
    Restore,
}

/// Writes `AGG("col")`, cast so the result decodes as the column's Rust type
/// (SUM widens to the widest type of its family) or, for AVG, as `f64`.
fn push_agg<D: Dialect>(s: &mut String, f: Agg, col: &str, ty: ColumnType) {
    let mut inner = String::from(match f {
        Agg::Sum => "SUM(",
        Agg::Avg => "AVG(",
        Agg::Min => "MIN(",
        Agg::Max => "MAX(",
    });
    D::quote(&mut inner, col);
    inner.push(')');
    match agg_cast(f, ty) {
        Some(ty) => {
            s.push_str("CAST(");
            s.push_str(&inner);
            s.push_str(" AS ");
            s.push_str(&D::cast_type(ty));
            s.push(')');
        }
        None => s.push_str(&inner),
    }
}

/// The type an aggregate is cast to, if any.
fn agg_cast(f: Agg, ty: ColumnType) -> Option<ColumnType> {
    match (f, ty) {
        (Agg::Avg, _) => Some(ColumnType::Double),
        (Agg::Sum, ColumnType::SmallInt | ColumnType::Int | ColumnType::BigInt) => Some(ColumnType::BigInt),
        (Agg::Sum, ColumnType::Real | ColumnType::Double) => Some(ColumnType::Double),
        _ => None,
    }
}

/// A query over one model's table. Start one with [`Model::query`].
///
/// On a model with a `#[storm(soft_delete)]` column, every query leaves out
/// deleted rows unless it says [`Select::with_deleted`] or
/// [`Select::only_deleted`], and [`Select::delete`] marks rows deleted
/// rather than removing them.
#[derive(Debug)]
pub struct Select<M> {
    filter: Option<Expr>,
    order: Vec<(usize, bool)>,
    limit: Option<u64>,
    offset: Option<u64>,
    lock: Option<Lock>,
    deleted: Deleted,
    /// The columns a projection selects; empty selects the whole row.
    project: Vec<usize>,
    _m: PhantomData<fn() -> M>,
}

impl<M> Clone for Select<M> {
    fn clone(&self) -> Self {
        Select {
            filter: self.filter.clone(),
            order: self.order.clone(),
            limit: self.limit,
            offset: self.offset,
            lock: self.lock,
            deleted: self.deleted,
            project: self.project.clone(),
            _m: PhantomData,
        }
    }
}

impl<M> Default for Select<M> {
    fn default() -> Self {
        Select {
            filter: None,
            order: Vec::new(),
            limit: None,
            offset: None,
            lock: None,
            deleted: Deleted::Exclude,
            project: Vec::new(),
            _m: PhantomData,
        }
    }
}

impl<M: Model> Select<M> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a condition. Several calls are ANDed.
    pub fn filter(mut self, p: Pred<M>) -> Self {
        self.filter = Some(and(self.filter.take(), p.expr));
        self
    }

    pub fn order_by(mut self, o: Order<M>) -> Self {
        self.order.push((o.col, o.desc));
        self
    }

    pub fn limit(mut self, n: u64) -> Self {
        self.limit = Some(n);
        self
    }

    pub fn offset(mut self, n: u64) -> Self {
        self.offset = Some(n);
        self
    }

    /// `FOR UPDATE`: lock the rows read until the transaction ends.
    pub fn for_update(mut self) -> Self {
        self.lock = Some(Lock {
            share: false,
            wait: LockWait::Wait,
        });
        self
    }

    /// `FOR SHARE`: block writers, not other readers.
    pub fn for_share(mut self) -> Self {
        self.lock = Some(Lock {
            share: true,
            wait: LockWait::Wait,
        });
        self
    }

    /// With a lock: leave out rows another transaction holds (`SKIP LOCKED`).
    /// Without one, locks `FOR UPDATE` first.
    pub fn skip_locked(mut self) -> Self {
        let share = self.lock.is_some_and(|l| l.share);
        self.lock = Some(Lock {
            share,
            wait: LockWait::SkipLocked,
        });
        self
    }

    /// With a lock: fail rather than wait (`NOWAIT`). Without one, locks
    /// `FOR UPDATE` first.
    pub fn no_wait(mut self) -> Self {
        let share = self.lock.is_some_and(|l| l.share);
        self.lock = Some(Lock {
            share,
            wait: LockWait::NoWait,
        });
        self
    }

    /// Includes soft-deleted rows.
    pub fn with_deleted(mut self) -> Self {
        self.deleted = Deleted::Include;
        self
    }

    /// Only soft-deleted rows.
    pub fn only_deleted(mut self) -> Self {
        self.deleted = Deleted::Only;
        self
    }

    /// The filter with the soft-delete predicate folded in.
    fn effective_filter(&self) -> Option<Expr> {
        let marker = M::TABLE.columns.iter().position(|c| c.soft_delete);
        match (marker, self.deleted) {
            (Some(col), Deleted::Exclude) => Some(and(self.filter.clone(), Expr::Null { col, negated: false })),
            (Some(col), Deleted::Only) => Some(and(self.filter.clone(), Expr::Null { col, negated: true })),
            _ => self.filter.clone(),
        }
    }

    fn shape(&self, kind: Kind, assigns: &[Assign<M>]) -> u64 {
        let mut h = DefaultHasher::new();
        "select".hash(&mut h);
        kind.hash(&mut h);
        match &self.effective_filter() {
            Some(e) => {
                true.hash(&mut h);
                e.shape(&mut h);
            }
            None => false.hash(&mut h),
        }
        if matches!(kind, Kind::Select) {
            self.project.hash(&mut h);
            self.order.hash(&mut h);
            self.limit.is_some().hash(&mut h);
            self.offset.is_some().hash(&mut h);
            self.lock.hash(&mut h);
        }
        for a in assigns {
            a.col.hash(&mut h);
        }
        h.finish()
    }

    fn render<D: Dialect>(&self, kind: Kind, assigns: &[Assign<M>]) -> String {
        self.render_at::<D>(kind, assigns, &mut 0)
    }

    /// Renders with placeholders numbered after `n`, for a statement that
    /// embeds this one.
    fn render_at<D: Dialect>(&self, kind: Kind, assigns: &[Assign<M>], n: &mut usize) -> String {
        let t = M::TABLE;
        let mut s = String::with_capacity(128);
        match kind {
            Kind::Select => {
                s.push_str("SELECT ");
                if self.project.is_empty() {
                    select_list::<D>(&mut s, t);
                } else {
                    for (i, c) in self.project.iter().enumerate() {
                        if i > 0 {
                            s.push_str(", ");
                        }
                        D::quote(&mut s, t.columns[*c].name);
                    }
                }
                s.push_str(" FROM ");
                D::quote(&mut s, t.name);
            }
            Kind::Count => {
                s.push_str("SELECT COUNT(*) FROM ");
                D::quote(&mut s, t.name);
            }
            Kind::Aggregate(f, c) => {
                s.push_str("SELECT ");
                push_agg::<D>(&mut s, f, t.columns[c].name, t.columns[c].ty);
                s.push_str(" FROM ");
                D::quote(&mut s, t.name);
            }
            Kind::CountBy(c) => {
                s.push_str("SELECT ");
                D::quote(&mut s, t.columns[c].name);
                s.push_str(", COUNT(*) FROM ");
                D::quote(&mut s, t.name);
            }
            Kind::Delete => {
                s.push_str("DELETE FROM ");
                D::quote(&mut s, t.name);
            }
            Kind::SoftDelete | Kind::Restore => {
                let marker = t.soft_delete().map(|c| c.name).unwrap_or_default();
                s.push_str("UPDATE ");
                D::quote(&mut s, t.name);
                s.push_str(" SET ");
                D::quote(&mut s, marker);
                if kind == Kind::SoftDelete {
                    s.push_str(" = ");
                    s.push_str(D::now());
                } else {
                    s.push_str(" = NULL");
                }
            }
            Kind::Update => {
                s.push_str("UPDATE ");
                D::quote(&mut s, t.name);
                s.push_str(" SET ");
                for (i, a) in assigns.iter().enumerate() {
                    if i > 0 {
                        s.push_str(", ");
                    }
                    D::quote(&mut s, t.columns[a.col].name);
                    s.push_str(" = ");
                    *n += 1;
                    D::placeholder(&mut s, *n);
                }
            }
        }
        if let Some(e) = &self.effective_filter() {
            s.push_str(" WHERE ");
            e.render::<D>(t, None, &mut s, n);
        }
        if let Kind::CountBy(c) = kind {
            s.push_str(" GROUP BY ");
            D::quote(&mut s, t.columns[c].name);
            s.push_str(" ORDER BY ");
            D::quote(&mut s, t.columns[c].name);
        }
        if matches!(kind, Kind::Select) {
            for (i, (c, desc)) in self.order.iter().enumerate() {
                s.push_str(if i == 0 { " ORDER BY " } else { ", " });
                D::quote(&mut s, t.columns[*c].name);
                if *desc {
                    s.push_str(" DESC");
                }
            }
            if self.limit.is_some() {
                s.push_str(" LIMIT ");
                *n += 1;
                D::placeholder(&mut s, *n);
            }
            if self.offset.is_some() {
                if self.limit.is_none() {
                    D::no_limit(&mut s);
                }
                s.push_str(" OFFSET ");
                *n += 1;
                D::placeholder(&mut s, *n);
            }
            if let Some(l) = self.lock {
                D::lock_clause(&mut s, l.share, l.wait);
            }
        }
        s
    }

    fn args<D: Dialect>(&self, kind: Kind, assigns: &[Assign<M>]) -> Vec<Value> {
        let mut out: Vec<Value> = assigns.iter().map(|a| a.value.clone()).collect();
        if let Some(e) = &self.effective_filter() {
            e.bind::<D>(&mut out);
        }
        if matches!(kind, Kind::Select) {
            // Bound, not spliced: the text stays the same for every page.
            if let Some(l) = self.limit {
                out.push(Value::I64(l.min(i64::MAX as u64) as i64));
            }
            if let Some(o) = self.offset {
                out.push(Value::I64(o.min(i64::MAX as u64) as i64));
            }
        }
        out
    }

    fn build<D: Dialect>(&self, kind: Kind, assigns: &[Assign<M>]) -> Result<Stmt> {
        if self.lock.is_some() && kind == Kind::Select && !D::ROW_LOCKS {
            return Err(Error::Unsupported(format!("row locks on {}", D::NAME)));
        }
        if let Some(c) = self.filter.as_ref().and_then(|e| e.unindexed_match(M::TABLE)) {
            return Err(Error::Unsupported(format!(
                "{}.{c} has no full-text index; mark it #[storm(fulltext)]",
                M::TABLE.name
            )));
        }
        let sql = cache::sql_for::<M, D>(self.shape(kind, assigns), || self.render::<D>(kind, assigns));
        Ok((sql, self.args::<D>(kind, assigns)))
    }

    /// The SELECT statement and its arguments, for dialect `D`.
    pub fn to_sql<D: Dialect>(&self) -> Result<(String, Vec<Value>)> {
        let (s, a) = self.build::<D>(Kind::Select, &[])?;
        Ok((s.to_string(), a))
    }

    // What another back end (MongoDB) lowers the query from.

    #[cfg_attr(not(any(feature = "mongo", feature = "cassandra")), allow(dead_code))]
    pub(crate) fn filter_expr(&self) -> Option<&Expr> {
        self.filter.as_ref()
    }

    #[cfg_attr(not(any(feature = "mongo", feature = "cassandra")), allow(dead_code))]
    pub(crate) fn order_terms(&self) -> &[(usize, bool)] {
        &self.order
    }

    #[cfg_attr(not(any(feature = "mongo", feature = "cassandra")), allow(dead_code))]
    pub(crate) fn page(&self) -> (Option<u64>, Option<u64>) {
        (self.limit, self.offset)
    }

    #[cfg_attr(not(any(feature = "mongo", feature = "cassandra")), allow(dead_code))]
    pub(crate) fn deleted_mode(&self) -> Deleted {
        self.deleted
    }

    #[cfg_attr(not(any(feature = "mongo", feature = "cassandra")), allow(dead_code))]
    pub(crate) fn is_locking(&self) -> bool {
        self.lock.is_some()
    }

    // The statements behind each terminal, shared by the blocking ones here
    // and the async ones in `aio`.

    pub(crate) fn select_stmt<D: Dialect>(&self) -> Result<Stmt> {
        self.build::<D>(Kind::Select, &[])
    }

    pub(crate) fn first_query(&self) -> Self {
        Select {
            limit: Some(1),
            ..self.clone()
        }
    }

    pub(crate) fn count_stmt<D: Dialect>(&self) -> Result<Stmt> {
        self.build::<D>(Kind::Count, &[])
    }

    pub(crate) fn exists_stmt<D: Dialect>(&self) -> Result<Stmt> {
        // first() would run after_find hooks; existence needs none.
        self.clone().limit(1).build::<D>(Kind::Select, &[])
    }

    pub(crate) fn project_stmt<D: Dialect>(&self, project: Vec<usize>) -> Result<Stmt> {
        Select {
            project,
            ..self.clone()
        }
        .build::<D>(Kind::Select, &[])
    }

    pub(crate) fn delete_stmt<D: Dialect>(&self, all: bool) -> Result<Stmt> {
        if !all && self.filter.is_none() {
            return Err(Error::Unsupported(
                "DELETE with no filter; call delete_all to delete every row".into(),
            ));
        }
        if M::TABLE.soft_delete().is_some() {
            Select {
                deleted: Deleted::Exclude,
                ..self.clone()
            }
            .build::<D>(Kind::SoftDelete, &[])
        } else {
            self.build::<D>(Kind::Delete, &[])
        }
    }

    pub(crate) fn force_delete_stmt<D: Dialect>(&self) -> Result<Stmt> {
        if self.filter.is_none() {
            return Err(Error::Unsupported("DELETE with no filter".into()));
        }
        self.build::<D>(Kind::Delete, &[])
    }

    pub(crate) fn restore_stmt<D: Dialect>(&self) -> Result<Stmt> {
        if M::TABLE.soft_delete().is_none() {
            return Err(Error::Unsupported(format!(
                "{} has no soft_delete column",
                M::TABLE.name
            )));
        }
        Select {
            deleted: Deleted::Only,
            ..self.clone()
        }
        .build::<D>(Kind::Restore, &[])
    }

    /// `None` when there is nothing to set.
    pub(crate) fn update_stmt<D: Dialect>(&self, set: &[Assign<M>]) -> Result<Option<Stmt>> {
        if self.filter.is_none() {
            return Err(Error::Unsupported("UPDATE with no filter".into()));
        }
        if set.is_empty() {
            return Ok(None);
        }
        self.build::<D>(Kind::Update, set).map(Some)
    }

    /// Every matching row. Runs the model's `after_find` hook on each.
    pub fn all<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized>(&self, db: &E) -> Result<Vec<M>> {
        let (sql, args) = self.select_stmt::<E::Dialect>()?;
        let mut out = Vec::new();
        db.query_each(&sql, &args, &mut |vals| {
            out.push(M::from_values(vals)?);
            Ok(())
        })?;
        for m in &mut out {
            m.__after_find(db)?;
        }
        Ok(out)
    }

    /// The first matching row, if any. Applies `LIMIT 1`.
    pub fn first<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized>(&self, db: &E) -> Result<Option<M>> {
        Ok(self.first_query().all(db)?.into_iter().next())
    }

    /// How many rows match.
    pub fn count<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized>(&self, db: &E) -> Result<i64> {
        let (sql, args) = self.count_stmt::<E::Dialect>()?;
        scalar_count(db.query(&sql, &args)?)
    }

    fn aggregate<E: Executor + ?Sized>(&self, db: &E, f: Agg, col: usize) -> Result<Value> {
        let (sql, args) = self.build::<E::Dialect>(Kind::Aggregate(f, col), &[])?;
        Ok(db
            .query(&sql, &args)?
            .into_iter()
            .next()
            .and_then(|r| r.into_iter().next())
            .unwrap_or(Value::Null(ColumnType::Text)))
    }

    /// `SUM(col)` over the matching rows; `None` when no row matches. Integer
    /// columns are summed as 64-bit, then narrowed (checked) to `T`.
    pub fn sum<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized, T: SqlType>(
        &self,
        db: &E,
        col: Col<M, T>,
    ) -> Result<Option<T>> {
        decode_opt(self.aggregate(db, Agg::Sum, col.index)?)
    }

    /// `AVG(col)` over the matching rows, as `f64`; `None` when no row
    /// matches.
    pub fn avg<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized, T>(
        &self,
        db: &E,
        col: Col<M, T>,
    ) -> Result<Option<f64>> {
        decode_opt(self.aggregate(db, Agg::Avg, col.index)?)
    }

    /// `MIN(col)` over the matching rows; `None` when no row matches.
    pub fn min<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized, T: SqlType>(
        &self,
        db: &E,
        col: Col<M, T>,
    ) -> Result<Option<T>> {
        decode_opt(self.aggregate(db, Agg::Min, col.index)?)
    }

    /// `MAX(col)` over the matching rows; `None` when no row matches.
    pub fn max<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized, T: SqlType>(
        &self,
        db: &E,
        col: Col<M, T>,
    ) -> Result<Option<T>> {
        decode_opt(self.aggregate(db, Agg::Max, col.index)?)
    }

    /// How many matching rows hold each value of `col`, in the column's
    /// order: `GROUP BY col`.
    pub fn count_by<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized, T: SqlType>(
        &self,
        db: &E,
        col: Col<M, T>,
    ) -> Result<Vec<(T, i64)>> {
        let (sql, args) = self.count_by_stmt::<E::Dialect, T>(col)?;
        db.query(&sql, &args)?.into_iter().map(count_pair).collect()
    }

    pub(crate) fn count_by_stmt<D: Dialect, T>(&self, col: Col<M, T>) -> Result<Stmt> {
        self.build::<D>(Kind::CountBy(col.index), &[])
    }

    /// Only the given columns of each matching row, decoded as a value or a
    /// tuple: `project(db, (User::ID, User::EMAIL))` returns
    /// `Vec<(i64, String)>`. No model is built, so no hook runs.
    pub fn project<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized, C: Columns<M>>(
        &self,
        db: &E,
        cols: C,
    ) -> Result<Vec<C::Out>> {
        let (sql, args) = self.project_stmt::<E::Dialect>(cols.indexes())?;
        db.query(&sql, &args)?.into_iter().map(C::decode).collect()
    }

    /// One column of each matching row.
    pub fn pluck<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized, T: SqlType>(
        &self,
        db: &E,
        col: Col<M, T>,
    ) -> Result<Vec<T>> {
        self.project(db, col)
    }

    /// Joins `O` on `self_col = other_col`: each result pairs a row of `M`
    /// with a row of `O`. Filters, order and limit on this query apply to
    /// `M`; [`Join::filter_other`] and [`Join::order_by_other`] reach `O`.
    pub fn join<O: Model, T: JoinKey<U>, U>(self, on: (Col<M, T>, Col<O, U>)) -> Join<M, O> {
        Join::new(self, on.0.index, on.1.index, false)
    }

    /// A LEFT JOIN: every row of `M`, with its row of `O` or `None`.
    pub fn left_join<O: Model, T: JoinKey<U>, U>(self, on: (Col<M, T>, Col<O, U>)) -> LeftJoin<M, O> {
        LeftJoin(Join::new(self, on.0.index, on.1.index, true))
    }

    /// Groups the matching rows by `key`, for aggregates per group and a
    /// `HAVING` condition on them. The groups come in `key` order.
    pub fn group_by<K: SqlType>(self, key: Col<M, K>) -> Grouped<M, K> {
        Grouped {
            rows: self,
            key: key.index,
            having: Vec::new(),
            limit: None,
            _k: PhantomData,
        }
    }

    /// `self UNION other`: the rows of both, duplicates removed. Each side
    /// keeps its own filter, order and limit.
    pub fn union(self, other: Select<M>) -> Union<M> {
        Union::new(self).union(other)
    }

    /// `self UNION ALL other`: the rows of both, duplicates kept.
    pub fn union_all(self, other: Select<M>) -> Union<M> {
        Union::new(self).union_all(other)
    }

    /// Loads, with each row, the rows of `C` linked to it through a join
    /// table `J`: `left` holds this row's primary key and `right` holds the
    /// value of `target` in `C`. Three queries, however many rows.
    ///
    /// ```ignore
    /// let posts: Vec<(Post, Vec<Tag>)> = Post::query()
    ///     .with_many_through(PostTag::POST_ID, PostTag::TAG_ID, Tag::ID)
    ///     .all(&db)?;
    /// ```
    pub fn with_many_through<J: Model, C: Model, A, B: JoinKey<T>, T>(
        self,
        left: Col<J, A>,
        right: Col<J, B>,
        target: Col<C, T>,
    ) -> WithManyThrough<M, J, C> {
        WithManyThrough {
            parents: self,
            children: Select::new(),
            left: left.index,
            right: right.index,
            target: target.index,
            _j: PhantomData,
        }
    }

    /// Loads, with each row, the rows of `C` whose foreign key `fk` holds
    /// this row's primary key: two queries, however many rows.
    pub fn with_many<C: Model, T: SqlType>(self, fk: Col<C, T>) -> WithMany<M, C> {
        WithMany {
            parents: self,
            children: Select::new(),
            fk: fk.index,
        }
    }

    /// Loads, with each row, the row of `P` its foreign key `fk` points at:
    /// two queries, however many rows.
    pub fn with_one<P: Model, T: SqlType>(self, fk: Col<M, T>) -> WithOne<M, P> {
        WithOne {
            children: self,
            fk: fk.index,
            _p: PhantomData,
        }
    }

    /// Whether any row matches.
    pub fn exists<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized>(&self, db: &E) -> Result<bool> {
        let (sql, args) = self.exists_stmt::<E::Dialect>()?;
        Ok(!db.query(&sql, &args)?.is_empty())
    }

    /// Deletes the matching rows — on a soft-delete table, marks them
    /// deleted. Refuses a query with no filter: use [`Select::delete_all`]
    /// to say that is what you mean.
    pub fn delete<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized>(&self, db: &E) -> Result<u64> {
        let (sql, args) = self.delete_stmt::<E::Dialect>(false)?;
        db.execute(&sql, &args)
    }

    /// Deletes (or, on a soft-delete table, marks deleted) the matching rows,
    /// every row if there is no filter.
    pub fn delete_all<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized>(&self, db: &E) -> Result<u64> {
        let (sql, args) = self.delete_stmt::<E::Dialect>(true)?;
        db.execute(&sql, &args)
    }

    /// Removes the matching rows for good, soft-delete table or not.
    /// Refuses a query with no filter.
    pub fn force_delete<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized>(&self, db: &E) -> Result<u64> {
        let (sql, args) = self.force_delete_stmt::<E::Dialect>()?;
        db.execute(&sql, &args)
    }

    /// Clears the soft-delete marker on the matching deleted rows.
    pub fn restore<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized>(&self, db: &E) -> Result<u64> {
        let (sql, args) = self.restore_stmt::<E::Dialect>()?;
        db.execute(&sql, &args)
    }

    /// Sets columns on the matching rows. Refuses a query with no filter, as
    /// [`Select::delete`] does.
    pub fn update<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized>(
        &self,
        db: &E,
        set: Vec<Assign<M>>,
    ) -> Result<u64> {
        match self.update_stmt::<E::Dialect>(&set)? {
            Some((sql, args)) => db.execute(&sql, &args),
            None => Ok(0),
        }
    }
}

/// A statement and its arguments.
pub(crate) type Stmt = (std::sync::Arc<str>, Vec<Value>);

/// The single count a COUNT query returns.
pub(crate) fn scalar_count(rows: Vec<crate::value::Row>) -> Result<i64> {
    let v = rows
        .into_iter()
        .next()
        .and_then(|r| r.into_iter().next())
        .ok_or(Error::NotFound)?;
    Ok(i64::from_value(v)?)
}

/// One row of a `GROUP BY` count: the value and how many rows hold it.
pub(crate) fn count_pair<T: SqlType>(r: crate::value::Row) -> Result<(T, i64)> {
    let mut it = r.into_iter();
    let v = it.next().ok_or(Error::NotFound)?;
    let n = it.next().ok_or(Error::NotFound)?;
    Ok((T::from_value(v)?, i64::from_value(n)?))
}

fn and(a: Option<Expr>, b: Expr) -> Expr {
    match a {
        None => b,
        Some(Expr::And(mut xs)) => {
            xs.push(b);
            Expr::And(xs)
        }
        Some(e) => Expr::And(vec![e, b]),
    }
}

fn decode_opt<T: SqlType>(v: Value) -> Result<Option<T>> {
    if v.is_null() {
        return Ok(None);
    }
    Ok(Some(T::from_value(v)?))
}

/// A relation's key value, as a map key: integers of any width compare
/// equal, so an `i32` key finds the `i64` that SQLite hands back.
fn key_of(v: &Value) -> Option<String> {
    match v {
        Value::Null(_) => None,
        Value::I16(n) => Some(format!("i{n}")),
        Value::I32(n) => Some(format!("i{n}")),
        Value::I64(n) => Some(format!("i{n}")),
        other => Some(format!("{other:?}")),
    }
}

/// How many keys one `IN (...)` list carries.
const KEYS_PER_QUERY: usize = 1000;

/// The primary key's column of `M`, or an error naming the model.
fn primary_key<M: Model>() -> Result<usize> {
    M::TABLE.primary_key().map(|(i, _)| i).ok_or_else(|| {
        Error::Unsupported(format!(
            "{} has no single-column primary key, so it cannot be one side of a relation",
            M::TABLE.name
        ))
    })
}

/// Rows of `C` whose column `col` holds one of `keys`, in chunks.
fn load_in<C: Model, E: Executor + crate::shard::Reaches<C::Shard> + ?Sized>(
    base: &Select<C>,
    col: usize,
    keys: Vec<Value>,
    db: &E,
) -> Result<Vec<C>> {
    let mut out = Vec::new();
    for chunk in keys.chunks(KEYS_PER_QUERY) {
        let q = Select {
            filter: Some(and(
                base.filter.clone(),
                Expr::In {
                    col,
                    args: chunk.to_vec(),
                    negated: false,
                },
            )),
            ..base.clone()
        };
        out.extend(q.all(db)?);
    }
    Ok(out)
}

/// Distinct non-NULL key values, in first-seen order.
fn distinct(values: impl Iterator<Item = Value>) -> Vec<Value> {
    let mut seen = std::collections::HashSet::new();
    values.filter(|v| key_of(v).is_some_and(|k| seen.insert(k))).collect()
}

/// A query for rows of `M` with their rows of `C`. See [`Select::with_many`].
#[derive(Debug)]
pub struct WithMany<M, C> {
    parents: Select<M>,
    children: Select<C>,
    fk: usize,
}

impl<M: Model, C: Model> WithMany<M, C> {
    /// Narrows, orders or limits the children loaded for each row. A limit
    /// applies to all of them together, not to each row's.
    pub fn children(mut self, f: impl FnOnce(Select<C>) -> Select<C>) -> Self {
        self.children = f(self.children);
        self
    }

    /// Every matching row of `M`, each with its rows of `C`, in the order the
    /// children query returns them.
    pub fn all<E: Executor + crate::shard::Reaches<M::Shard> + crate::shard::Reaches<C::Shard> + ?Sized>(
        &self,
        db: &E,
    ) -> Result<Vec<(M, Vec<C>)>> {
        let pk = primary_key::<M>()?;
        let parents = self.parents.all(db)?;
        let keys: Vec<Value> = parents.iter().map(|p| p.to_values().swap_remove(pk)).collect();
        let mut slot = std::collections::HashMap::new();
        for (i, k) in keys.iter().enumerate() {
            if let Some(k) = key_of(k) {
                slot.insert(k, i);
            }
        }
        let mut out: Vec<(M, Vec<C>)> = parents.into_iter().map(|p| (p, Vec::new())).collect();
        let kids = load_in(&self.children, self.fk, distinct(keys.into_iter()), db)?;
        for c in kids {
            let k = key_of(&c.to_values().swap_remove(self.fk));
            if let Some(&i) = k.as_ref().and_then(|k| slot.get(k)) {
                out[i].1.push(c);
            }
        }
        Ok(out)
    }
}

/// A query for rows of `M` with the row of `P` each points at. See
/// [`Select::with_one`].
#[derive(Debug)]
pub struct WithOne<M, P> {
    children: Select<M>,
    fk: usize,
    _p: PhantomData<fn() -> P>,
}

impl<M: Model, P: Model + Clone> WithOne<M, P> {
    /// Every matching row of `M`, each with the row of `P` its foreign key
    /// holds: `None` for a NULL key or a key with no row.
    pub fn all<E: Executor + crate::shard::Reaches<M::Shard> + crate::shard::Reaches<P::Shard> + ?Sized>(
        &self,
        db: &E,
    ) -> Result<Vec<(M, Option<P>)>> {
        let pk = primary_key::<P>()?;
        let rows = self.children.all(db)?;
        let fks: Vec<Value> = rows.iter().map(|r| r.to_values().swap_remove(self.fk)).collect();
        let parents = load_in(&Select::<P>::new(), pk, distinct(fks.iter().cloned()), db)?;
        let by_key: std::collections::HashMap<String, P> = parents
            .into_iter()
            .filter_map(|p| key_of(&p.to_values().swap_remove(pk)).map(|k| (k, p)))
            .collect();
        Ok(rows
            .into_iter()
            .zip(fks)
            .map(|(r, k)| {
                let p = key_of(&k).and_then(|k| by_key.get(&k).cloned());
                (r, p)
            })
            .collect())
    }
}

/// Columns of `M` to project: one [`Col`], or a tuple of up to six.
pub trait Columns<M> {
    /// What each row decodes to.
    type Out;
    #[doc(hidden)]
    fn indexes(&self) -> Vec<usize>;
    #[doc(hidden)]
    fn decode(row: crate::value::Row) -> Result<Self::Out>;
}

impl<M, A: SqlType> Columns<M> for Col<M, A> {
    type Out = A;
    fn indexes(&self) -> Vec<usize> {
        vec![self.index]
    }
    fn decode(row: crate::value::Row) -> Result<A> {
        let v = row.into_iter().next().ok_or(Error::NotFound)?;
        Ok(A::from_value(v).map_err(|e| e.in_column("projection"))?)
    }
}

macro_rules! tuple_columns {
    ($($t:ident $i:tt),+) => {
        impl<M, $($t: SqlType),+> Columns<M> for ($(Col<M, $t>,)+) {
            type Out = ($($t,)+);
            fn indexes(&self) -> Vec<usize> {
                vec![$(self.$i.index),+]
            }
            fn decode(row: crate::value::Row) -> Result<Self::Out> {
                let mut it = row.into_iter();
                Ok(($($t::from_value(it.next().ok_or(Error::NotFound)?)?,)+))
            }
        }
    };
}

tuple_columns!(A 0);
tuple_columns!(A 0, B 1);
tuple_columns!(A 0, B 1, C 2);
tuple_columns!(A 0, B 1, C 2, D 3);
tuple_columns!(A 0, B 1, C 2, D 3, E 4);
tuple_columns!(A 0, B 1, C 2, D 3, E 4, F 5);

/// Column types a join may compare: the same type, or one side nullable
/// (a nullable foreign key against the key it references).
pub trait JoinKey<U> {}
impl<T> JoinKey<T> for T {}
impl<T> JoinKey<T> for Option<T> {}
impl<T> JoinKey<Option<T>> for T {}

/// A two-table query: rows of `M` joined to rows of `O`. Start one with
/// [`Select::join`]. Tables are aliased `t0` and `t1`, so a model can be
/// joined to itself.
#[derive(Debug)]
pub struct Join<M, O> {
    left: Select<M>,
    other: Option<Expr>,
    other_order: Vec<(usize, bool)>,
    on: (usize, usize),
    outer: bool,
    _o: PhantomData<fn() -> O>,
}

impl<M, O> Clone for Join<M, O> {
    fn clone(&self) -> Self {
        Join {
            left: self.left.clone(),
            other: self.other.clone(),
            other_order: self.other_order.clone(),
            on: self.on,
            outer: self.outer,
            _o: PhantomData,
        }
    }
}

/// A LEFT JOIN: every row of `M`, with its row of `O` when there is one.
/// Start one with [`Select::left_join`].
#[derive(Debug)]
pub struct LeftJoin<M, O>(Join<M, O>);

impl<M, O> Clone for LeftJoin<M, O> {
    fn clone(&self) -> Self {
        LeftJoin(self.0.clone())
    }
}

const ALIASES: (&str, &str) = ("t0", "t1");

impl<M: Model, O: Model> Join<M, O> {
    fn new(left: Select<M>, a: usize, b: usize, outer: bool) -> Self {
        Join {
            left,
            other: None,
            other_order: Vec::new(),
            on: (a, b),
            outer,
            _o: PhantomData,
        }
    }

    /// Adds a condition on `O`. In a LEFT JOIN it narrows which row of `O`
    /// pairs with each row of `M`; it does not drop rows of `M`.
    pub fn filter_other(mut self, p: Pred<O>) -> Self {
        self.other = Some(and(self.other.take(), p.expr));
        self
    }

    /// Orders by a column of `O`, after any order on `M`.
    pub fn order_by_other(mut self, o: Order<O>) -> Self {
        self.other_order.push((o.col, o.desc));
        self
    }

    /// The condition on `O`, with its soft-delete predicate folded in.
    fn other_filter(&self) -> Option<Expr> {
        match O::TABLE.columns.iter().position(|c| c.soft_delete) {
            Some(col) => Some(and(self.other.clone(), Expr::Null { col, negated: false })),
            None => self.other.clone(),
        }
    }

    fn shape(&self) -> u64 {
        let mut h = DefaultHasher::new();
        "join".hash(&mut h);
        std::any::TypeId::of::<O>().hash(&mut h);
        self.on.hash(&mut h);
        self.outer.hash(&mut h);
        self.left.shape(Kind::Select, &[]).hash(&mut h);
        match &self.other_filter() {
            Some(e) => {
                true.hash(&mut h);
                e.shape(&mut h);
            }
            None => false.hash(&mut h),
        }
        self.other_order.hash(&mut h);
        h.finish()
    }

    fn render<D: Dialect>(&self) -> String {
        let (a, b) = ALIASES;
        let (lt, rt) = (M::TABLE, O::TABLE);
        let mut s = String::from("SELECT ");
        for (alias, t, first) in [(a, lt, true), (b, rt, false)] {
            for (i, c) in t.columns.iter().enumerate() {
                if i > 0 || !first {
                    s.push_str(", ");
                }
                D::quote(&mut s, alias);
                s.push('.');
                D::quote(&mut s, c.name);
            }
        }
        s.push_str(" FROM ");
        D::quote(&mut s, lt.name);
        s.push_str(" AS ");
        D::quote(&mut s, a);
        s.push_str(if self.outer { " LEFT JOIN " } else { " JOIN " });
        D::quote(&mut s, rt.name);
        s.push_str(" AS ");
        D::quote(&mut s, b);
        s.push_str(" ON ");
        D::quote(&mut s, a);
        s.push('.');
        D::quote(&mut s, lt.columns[self.on.0].name);
        s.push_str(" = ");
        D::quote(&mut s, b);
        s.push('.');
        D::quote(&mut s, rt.columns[self.on.1].name);
        let mut n = 0usize;
        // Conditions on O go in ON, so a LEFT JOIN keeps rows of M that no
        // row of O matches.
        if let Some(e) = &self.other_filter() {
            s.push_str(" AND ");
            e.render::<D>(rt, Some(b), &mut s, &mut n);
        }
        if let Some(e) = &self.left.effective_filter() {
            s.push_str(" WHERE ");
            e.render::<D>(lt, Some(a), &mut s, &mut n);
        }
        let order = self
            .left
            .order
            .iter()
            .map(|(c, d)| (a, lt.columns[*c].name, *d))
            .chain(self.other_order.iter().map(|(c, d)| (b, rt.columns[*c].name, *d)));
        for (i, (alias, col, desc)) in order.enumerate() {
            s.push_str(if i == 0 { " ORDER BY " } else { ", " });
            D::quote(&mut s, alias);
            s.push('.');
            D::quote(&mut s, col);
            if desc {
                s.push_str(" DESC");
            }
        }
        if self.left.limit.is_some() {
            s.push_str(" LIMIT ");
            n += 1;
            D::placeholder(&mut s, n);
        }
        if self.left.offset.is_some() {
            if self.left.limit.is_none() {
                D::no_limit(&mut s);
            }
            s.push_str(" OFFSET ");
            n += 1;
            D::placeholder(&mut s, n);
        }
        s
    }

    fn build<D: Dialect>(&self) -> Result<(std::sync::Arc<str>, Vec<Value>)> {
        if self.left.lock.is_some() {
            return Err(Error::Unsupported("row locks on a join".into()));
        }
        let unindexed = self
            .left
            .filter
            .as_ref()
            .and_then(|e| e.unindexed_match(M::TABLE))
            .or_else(|| self.other.as_ref().and_then(|e| e.unindexed_match(O::TABLE)));
        if let Some(c) = unindexed {
            return Err(Error::Unsupported(format!(
                "{c} has no full-text index; mark it #[storm(fulltext)]"
            )));
        }
        let sql = cache::sql_for::<M, D>(self.shape(), || self.render::<D>());
        let mut args = Vec::new();
        if let Some(e) = &self.other_filter() {
            e.bind::<D>(&mut args);
        }
        if let Some(e) = &self.left.effective_filter() {
            e.bind::<D>(&mut args);
        }
        if let Some(l) = self.left.limit {
            args.push(Value::I64(l.min(i64::MAX as u64) as i64));
        }
        if let Some(o) = self.left.offset {
            args.push(Value::I64(o.min(i64::MAX as u64) as i64));
        }
        Ok((sql, args))
    }

    /// The SELECT statement and its arguments, for dialect `D`.
    pub fn to_sql<D: Dialect>(&self) -> Result<(String, Vec<Value>)> {
        let (s, a) = self.build::<D>()?;
        Ok((s.to_string(), a))
    }

    /// Rows split into the `M` half and the `O` half, the `O` half `None`
    /// when the outer join found no row (its key is NULL).
    fn rows<E: Executor + ?Sized>(&self, db: &E) -> Result<Vec<(M, Option<O>)>> {
        let (sql, args) = self.build::<E::Dialect>()?;
        let split = M::TABLE.columns.len();
        let okey = O::TABLE.primary_key().map(|(i, _)| i);
        let mut out = Vec::new();
        for mut row in db.query(&sql, &args)? {
            let right = row.split_off(split);
            let missing = match okey {
                Some(k) => right[k].is_null(),
                None => right.iter().all(Value::is_null),
            };
            let mut m = M::from_row(row)?;
            m.__after_find(db)?;
            let o = if missing {
                None
            } else {
                let mut o = O::from_row(right)?;
                o.__after_find(db)?;
                Some(o)
            };
            out.push((m, o));
        }
        Ok(out)
    }

    /// Every matching pair.
    pub fn all<E: Executor + crate::shard::Reaches<M::Shard> + crate::shard::Reaches<O::Shard> + ?Sized>(
        &self,
        db: &E,
    ) -> Result<Vec<(M, O)>> {
        Ok(self
            .rows(db)?
            .into_iter()
            .filter_map(|(m, o)| o.map(|o| (m, o)))
            .collect())
    }
}

impl<M: Model, O: Model> LeftJoin<M, O> {
    /// Narrows which row of `O` pairs with each row of `M`.
    pub fn filter_other(self, p: Pred<O>) -> Self {
        LeftJoin(self.0.filter_other(p))
    }

    /// Orders by a column of `O`, after any order on `M`.
    pub fn order_by_other(self, o: Order<O>) -> Self {
        LeftJoin(self.0.order_by_other(o))
    }

    /// The SELECT statement and its arguments, for dialect `D`.
    pub fn to_sql<D: Dialect>(&self) -> Result<(String, Vec<Value>)> {
        self.0.to_sql::<D>()
    }

    /// Every matching row of `M`, with its row of `O` or `None`.
    pub fn all<E: Executor + crate::shard::Reaches<M::Shard> + crate::shard::Reaches<O::Shard> + ?Sized>(
        &self,
        db: &E,
    ) -> Result<Vec<(M, Option<O>)>> {
        self.0.rows(db)
    }
}

/// A grouped query. Start one with [`Select::group_by`].
#[derive(Debug)]
pub struct Grouped<M, K> {
    rows: Select<M>,
    key: usize,
    having: Vec<Having<M>>,
    limit: Option<u64>,
    _k: PhantomData<fn() -> K>,
}

impl<M, K> Clone for Grouped<M, K> {
    fn clone(&self) -> Self {
        Grouped {
            rows: self.rows.clone(),
            key: self.key,
            having: self.having.clone(),
            limit: self.limit,
            _k: PhantomData,
        }
    }
}

/// What a `HAVING` condition measures in each group.
#[derive(Debug, Clone, Copy, Hash, PartialEq, Eq)]
enum Measure {
    Count,
    Of(Agg, usize),
}

/// An aggregate over each group, to compare in a `HAVING` condition:
/// `Aggregate::count().gt(3)` or `Aggregate::sum(Player::SCORE).ge(100)`.
#[derive(Debug)]
pub struct Aggregate<M, T> {
    measure: Measure,
    _m: PhantomData<fn() -> (M, T)>,
}

impl<M, T> Clone for Aggregate<M, T> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<M, T> Copy for Aggregate<M, T> {}

impl<M> Aggregate<M, i64> {
    /// `COUNT(*)`.
    pub fn count() -> Self {
        Aggregate {
            measure: Measure::Count,
            _m: PhantomData,
        }
    }
}

impl<M, T> Aggregate<M, T> {
    fn of(f: Agg, col: usize) -> Self {
        Aggregate {
            measure: Measure::Of(f, col),
            _m: PhantomData,
        }
    }

    /// `SUM(col)`.
    pub fn sum(col: Col<M, T>) -> Self {
        Self::of(Agg::Sum, col.index)
    }

    /// `MIN(col)`.
    pub fn min(col: Col<M, T>) -> Self {
        Self::of(Agg::Min, col.index)
    }

    /// `MAX(col)`.
    pub fn max(col: Col<M, T>) -> Self {
        Self::of(Agg::Max, col.index)
    }
}

impl<M> Aggregate<M, f64> {
    /// `AVG(col)`, compared as `f64`.
    pub fn avg<C>(col: Col<M, C>) -> Self {
        Self::of(Agg::Avg, col.index)
    }
}

impl<M: Model, T: SqlType> Aggregate<M, T> {
    fn cmp(self, op: CmpOp, v: T) -> Having<M> {
        // Compare in the type the aggregate is cast to, so the engine sees
        // matching types on both sides.
        let mut arg = v.to_value();
        if let Measure::Of(f, c) = self.measure {
            arg = match (agg_cast(f, M::TABLE.columns[c].ty), arg) {
                (Some(ColumnType::BigInt), Value::I16(x)) => Value::I64(x.into()),
                (Some(ColumnType::BigInt), Value::I32(x)) => Value::I64(x.into()),
                (Some(ColumnType::Double), Value::F32(x)) => Value::F64(x.into()),
                (_, a) => a,
            };
        }
        Having {
            measure: self.measure,
            op,
            arg,
            _m: PhantomData,
        }
    }

    /// `= v`.
    pub fn eq(self, v: impl Into<T>) -> Having<M> {
        self.cmp(CmpOp::Eq, v.into())
    }
    /// `<> v`.
    pub fn ne(self, v: impl Into<T>) -> Having<M> {
        self.cmp(CmpOp::Ne, v.into())
    }
    /// `< v`.
    pub fn lt(self, v: impl Into<T>) -> Having<M> {
        self.cmp(CmpOp::Lt, v.into())
    }
    /// `<= v`.
    pub fn le(self, v: impl Into<T>) -> Having<M> {
        self.cmp(CmpOp::Le, v.into())
    }
    /// `> v`.
    pub fn gt(self, v: impl Into<T>) -> Having<M> {
        self.cmp(CmpOp::Gt, v.into())
    }
    /// `>= v`.
    pub fn ge(self, v: impl Into<T>) -> Having<M> {
        self.cmp(CmpOp::Ge, v.into())
    }
}

/// One `HAVING` condition. Build one from an [`Aggregate`].
#[derive(Debug)]
pub struct Having<M> {
    measure: Measure,
    op: CmpOp,
    arg: Value,
    _m: PhantomData<fn() -> M>,
}

impl<M> Clone for Having<M> {
    fn clone(&self) -> Self {
        Having {
            measure: self.measure,
            op: self.op,
            arg: self.arg.clone(),
            _m: PhantomData,
        }
    }
}

fn push_measure<D: Dialect>(s: &mut String, t: &TableDef, m: Measure) {
    match m {
        Measure::Count => s.push_str("COUNT(*)"),
        Measure::Of(f, c) => push_agg::<D>(s, f, t.columns[c].name, t.columns[c].ty),
    }
}

impl<M: Model, K: SqlType> Grouped<M, K> {
    /// Keeps only the groups that meet `h`. Conditions add up with `AND`.
    pub fn having(mut self, h: Having<M>) -> Self {
        self.having.push(h);
        self
    }

    /// At most `n` groups.
    pub fn limit(mut self, n: u64) -> Self {
        self.limit = Some(n);
        self
    }

    fn build<D: Dialect>(&self, m: Measure) -> Result<(std::sync::Arc<str>, Vec<Value>)> {
        if self.rows.lock.is_some() {
            return Err(Error::Unsupported("row locks on a grouped query".into()));
        }
        if self.having.iter().any(|h| h.arg.is_null()) {
            return Err(Error::Unsupported("a HAVING comparison with NULL".into()));
        }
        let filter = self.rows.effective_filter();
        let mut h = DefaultHasher::new();
        "group".hash(&mut h);
        (self.key, m, self.limit.is_some()).hash(&mut h);
        match &filter {
            Some(e) => {
                true.hash(&mut h);
                e.shape(&mut h);
            }
            None => false.hash(&mut h),
        }
        for x in &self.having {
            (x.measure, x.op).hash(&mut h);
        }
        let t = M::TABLE;
        let sql = cache::sql_for::<M, D>(h.finish(), || {
            let mut s = String::from("SELECT ");
            let key = t.columns[self.key].name;
            D::quote(&mut s, key);
            s.push_str(", ");
            push_measure::<D>(&mut s, t, m);
            s.push_str(" FROM ");
            D::quote(&mut s, t.name);
            let mut n = 0usize;
            if let Some(e) = &filter {
                s.push_str(" WHERE ");
                e.render::<D>(t, None, &mut s, &mut n);
            }
            s.push_str(" GROUP BY ");
            D::quote(&mut s, key);
            for (i, x) in self.having.iter().enumerate() {
                s.push_str(if i == 0 { " HAVING " } else { " AND " });
                push_measure::<D>(&mut s, t, x.measure);
                s.push_str(x.op.sql());
                n += 1;
                D::placeholder(&mut s, n);
            }
            s.push_str(" ORDER BY ");
            D::quote(&mut s, key);
            if self.limit.is_some() {
                s.push_str(" LIMIT ");
                n += 1;
                D::placeholder(&mut s, n);
            }
            s
        });
        let mut args = Vec::new();
        if let Some(e) = &filter {
            e.bind::<D>(&mut args);
        }
        args.extend(self.having.iter().map(|x| x.arg.clone()));
        if let Some(l) = self.limit {
            args.push(Value::I64(l.min(i64::MAX as u64) as i64));
        }
        Ok((sql, args))
    }

    fn run<E: Executor + ?Sized, V>(&self, db: &E, m: Measure, f: impl Fn(Value) -> Result<V>) -> Result<Vec<(K, V)>> {
        let (sql, args) = self.build::<E::Dialect>(m)?;
        db.query(&sql, &args)?
            .into_iter()
            .map(|r| {
                let mut it = r.into_iter();
                let k = it.next().ok_or(Error::NotFound)?;
                let v = it.next().ok_or(Error::NotFound)?;
                Ok((K::from_value(k)?, f(v)?))
            })
            .collect()
    }

    /// The SELECT for `COUNT(*)` per group, for dialect `D`.
    pub fn to_sql<D: Dialect>(&self) -> Result<(String, Vec<Value>)> {
        let (s, a) = self.build::<D>(Measure::Count)?;
        Ok((s.to_string(), a))
    }

    /// How many rows each group holds.
    pub fn count<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized>(&self, db: &E) -> Result<Vec<(K, i64)>> {
        self.run(db, Measure::Count, |v| Ok(i64::from_value(v)?))
    }

    /// `SUM(col)` per group.
    pub fn sum<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized, T: SqlType>(
        &self,
        db: &E,
        col: Col<M, T>,
    ) -> Result<Vec<(K, Option<T>)>> {
        self.run(db, Measure::Of(Agg::Sum, col.index), decode_opt)
    }

    /// `AVG(col)` per group, as `f64`.
    pub fn avg<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized, T>(
        &self,
        db: &E,
        col: Col<M, T>,
    ) -> Result<Vec<(K, Option<f64>)>> {
        self.run(db, Measure::Of(Agg::Avg, col.index), decode_opt)
    }

    /// `MIN(col)` per group.
    pub fn min<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized, T: SqlType>(
        &self,
        db: &E,
        col: Col<M, T>,
    ) -> Result<Vec<(K, Option<T>)>> {
        self.run(db, Measure::Of(Agg::Min, col.index), decode_opt)
    }

    /// `MAX(col)` per group.
    pub fn max<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized, T: SqlType>(
        &self,
        db: &E,
        col: Col<M, T>,
    ) -> Result<Vec<(K, Option<T>)>> {
        self.run(db, Measure::Of(Agg::Max, col.index), decode_opt)
    }
}

/// Queries over one model combined with `UNION` or `UNION ALL`. Start one
/// with [`Select::union`] or [`Select::union_all`].
#[derive(Debug)]
pub struct Union<M> {
    parts: Vec<(Select<M>, bool)>,
    order: Vec<(usize, bool)>,
    limit: Option<u64>,
    offset: Option<u64>,
}

impl<M> Clone for Union<M> {
    fn clone(&self) -> Self {
        Union {
            parts: self.parts.clone(),
            order: self.order.clone(),
            limit: self.limit,
            offset: self.offset,
        }
    }
}

impl<M: Model> Union<M> {
    fn new(first: Select<M>) -> Self {
        Union {
            parts: vec![(first, false)],
            order: Vec::new(),
            limit: None,
            offset: None,
        }
    }

    /// Adds `UNION other`.
    pub fn union(mut self, other: Select<M>) -> Self {
        self.parts.push((other, false));
        self
    }

    /// Adds `UNION ALL other`.
    pub fn union_all(mut self, other: Select<M>) -> Self {
        self.parts.push((other, true));
        self
    }

    /// Orders the combined rows.
    pub fn order_by(mut self, o: Order<M>) -> Self {
        self.order.push((o.col, o.desc));
        self
    }

    /// At most `n` of the combined rows.
    pub fn limit(mut self, n: u64) -> Self {
        self.limit = Some(n);
        self
    }

    /// Skips the first `n` of the combined rows.
    pub fn offset(mut self, n: u64) -> Self {
        self.offset = Some(n);
        self
    }

    fn build<D: Dialect>(&self) -> Result<(std::sync::Arc<str>, Vec<Value>)> {
        let mut h = DefaultHasher::new();
        "union".hash(&mut h);
        for (q, all) in &self.parts {
            if q.lock.is_some() {
                return Err(Error::Unsupported("row locks in a union".into()));
            }
            if let Some(c) = q.filter.as_ref().and_then(|e| e.unindexed_match(M::TABLE)) {
                return Err(Error::Unsupported(format!(
                    "{}.{c} has no full-text index; mark it #[storm(fulltext)]",
                    M::TABLE.name
                )));
            }
            (q.shape(Kind::Select, &[]), all).hash(&mut h);
        }
        (&self.order, self.limit.is_some(), self.offset.is_some()).hash(&mut h);
        let t = M::TABLE;
        let sql = cache::sql_for::<M, D>(h.finish(), || {
            let mut s = String::new();
            let mut n = 0usize;
            for (i, (q, all)) in self.parts.iter().enumerate() {
                if i > 0 {
                    s.push_str(if *all { " UNION ALL " } else { " UNION " });
                }
                // Each side in a subquery, so its own ORDER BY and LIMIT
                // stay its own on every engine.
                s.push_str("SELECT * FROM (");
                s.push_str(&q.render_at::<D>(Kind::Select, &[], &mut n));
                s.push_str(") AS ");
                D::quote(&mut s, &format!("u{i}"));
            }
            for (i, (c, desc)) in self.order.iter().enumerate() {
                s.push_str(if i == 0 { " ORDER BY " } else { ", " });
                D::quote(&mut s, t.columns[*c].name);
                if *desc {
                    s.push_str(" DESC");
                }
            }
            if self.limit.is_some() {
                s.push_str(" LIMIT ");
                n += 1;
                D::placeholder(&mut s, n);
            }
            if self.offset.is_some() {
                if self.limit.is_none() {
                    D::no_limit(&mut s);
                }
                s.push_str(" OFFSET ");
                n += 1;
                D::placeholder(&mut s, n);
            }
            s
        });
        let mut args = Vec::new();
        for (q, _) in &self.parts {
            args.extend(q.args::<D>(Kind::Select, &[]));
        }
        if let Some(l) = self.limit {
            args.push(Value::I64(l.min(i64::MAX as u64) as i64));
        }
        if let Some(o) = self.offset {
            args.push(Value::I64(o.min(i64::MAX as u64) as i64));
        }
        Ok((sql, args))
    }

    /// The statement and its arguments, for dialect `D`.
    pub fn to_sql<D: Dialect>(&self) -> Result<(String, Vec<Value>)> {
        let (s, a) = self.build::<D>()?;
        Ok((s.to_string(), a))
    }

    /// The combined rows. Runs `after_find` on each.
    pub fn all<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized>(&self, db: &E) -> Result<Vec<M>> {
        let (sql, args) = self.build::<E::Dialect>()?;
        let mut out = Vec::new();
        db.query_each(&sql, &args, &mut |vals| {
            out.push(M::from_values(vals)?);
            Ok(())
        })?;
        for m in &mut out {
            m.__after_find(db)?;
        }
        Ok(out)
    }

    /// How many combined rows there are.
    pub fn count<E: Executor + crate::shard::Reaches<M::Shard> + ?Sized>(&self, db: &E) -> Result<i64> {
        let (sql, args) = self.build::<E::Dialect>()?;
        let mut wrapped = format!("SELECT COUNT(*) FROM ({sql}) AS ");
        <E::Dialect as Dialect>::quote(&mut wrapped, "uc");
        let v = db
            .query(&wrapped, &args)?
            .into_iter()
            .next()
            .and_then(|r| r.into_iter().next())
            .ok_or(Error::NotFound)?;
        Ok(i64::from_value(v)?)
    }
}

/// A query for rows of `M` with the rows of `C` linked to them through a
/// join table `J`. See [`Select::with_many_through`].
#[derive(Debug)]
pub struct WithManyThrough<M, J, C> {
    parents: Select<M>,
    children: Select<C>,
    left: usize,
    right: usize,
    target: usize,
    _j: PhantomData<fn() -> J>,
}

impl<M: Model, J: Model, C: Model + Clone> WithManyThrough<M, J, C> {
    /// Narrows or orders the linked rows. A limit applies to all of them
    /// together, not to each row's.
    pub fn children(mut self, f: impl FnOnce(Select<C>) -> Select<C>) -> Self {
        self.children = f(self.children);
        self
    }

    /// Every matching row of `M`, each with its linked rows of `C`, in the
    /// order the children query returns them.
    pub fn all<
        E: Executor
            + crate::shard::Reaches<M::Shard>
            + crate::shard::Reaches<J::Shard>
            + crate::shard::Reaches<C::Shard>
            + ?Sized,
    >(
        &self,
        db: &E,
    ) -> Result<Vec<(M, Vec<C>)>> {
        let pk = primary_key::<M>()?;
        let parents = self.parents.all(db)?;
        let mut slot = std::collections::HashMap::new();
        let keys: Vec<Value> = parents.iter().map(|p| p.to_values().swap_remove(pk)).collect();
        for (i, k) in keys.iter().enumerate() {
            if let Some(k) = key_of(k) {
                slot.insert(k, i);
            }
        }
        let mut out: Vec<(M, Vec<C>)> = parents.into_iter().map(|p| (p, Vec::new())).collect();
        // The links, as (parent key, child key) pairs only.
        let mut owners: std::collections::HashMap<String, Vec<usize>> = std::collections::HashMap::new();
        let mut wanted = Vec::new();
        for chunk in distinct(keys.into_iter()).chunks(KEYS_PER_QUERY) {
            let q = Select::<J> {
                filter: Some(Expr::In {
                    col: self.left,
                    args: chunk.to_vec(),
                    negated: false,
                }),
                project: vec![self.left, self.right],
                ..Select::new()
            };
            let (sql, args) = q.build::<E::Dialect>(Kind::Select, &[])?;
            for row in db.query(&sql, &args)? {
                let mut it = row.into_iter();
                let (l, r) = (it.next().ok_or(Error::NotFound)?, it.next().ok_or(Error::NotFound)?);
                if let (Some(&i), Some(rk)) = (key_of(&l).as_ref().and_then(|k| slot.get(k)), key_of(&r)) {
                    let list = owners.entry(rk).or_default();
                    if !list.contains(&i) {
                        list.push(i);
                    }
                    wanted.push(r);
                }
            }
        }
        for c in load_in(&self.children, self.target, distinct(wanted.into_iter()), db)? {
            let k = key_of(&c.to_values().swap_remove(self.target));
            if let Some(list) = k.as_ref().and_then(|k| owners.get(k)) {
                for &i in list {
                    out[i].1.push(c.clone());
                }
            }
        }
        Ok(out)
    }
}
