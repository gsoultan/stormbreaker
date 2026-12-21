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
use crate::schema::TableDef;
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
enum CmpOp {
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
enum Expr {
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
        }
    }

    fn render<D: Dialect>(&self, t: &TableDef, buf: &mut String, n: &mut usize) {
        let col = |buf: &mut String, i: usize| D::quote(buf, t.columns[i].name);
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
                    x.render::<D>(t, buf, n);
                }
                buf.push(')');
            }
            Expr::Not(x) => {
                buf.push_str("NOT (");
                x.render::<D>(t, buf, n);
                buf.push(')');
            }
        }
    }

    fn bind(&self, out: &mut Vec<Value>) {
        match self {
            Expr::Cmp { arg, .. } => {
                if !arg.is_null() {
                    out.push(arg.clone());
                }
            }
            Expr::In { args, .. } => out.extend(args.iter().cloned()),
            Expr::Null { .. } => {}
            Expr::And(xs) | Expr::Or(xs) => xs.iter().for_each(|x| x.bind(out)),
            Expr::Not(x) => x.bind(out),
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
enum Deleted {
    #[default]
    Exclude,
    Include,
    Only,
}

#[derive(Hash, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Select,
    Count,
    Delete,
    Update,
    /// Sets the soft-delete marker.
    SoftDelete,
    /// Clears it.
    Restore,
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
        let t = M::TABLE;
        let mut s = String::with_capacity(128);
        let mut n = 0usize;
        match kind {
            Kind::Select => {
                s.push_str("SELECT ");
                select_list::<D>(&mut s, t);
                s.push_str(" FROM ");
                D::quote(&mut s, t.name);
            }
            Kind::Count => {
                s.push_str("SELECT COUNT(*) FROM ");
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
                s.push_str(if kind == Kind::SoftDelete {
                    " = CURRENT_TIMESTAMP"
                } else {
                    " = NULL"
                });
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
                    n += 1;
                    D::placeholder(&mut s, n);
                }
            }
        }
        if let Some(e) = &self.effective_filter() {
            s.push_str(" WHERE ");
            e.render::<D>(t, &mut s, &mut n);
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
            if let Some(l) = self.lock {
                D::lock_clause(&mut s, l.share, l.wait);
            }
        }
        s
    }

    fn args(&self, kind: Kind, assigns: &[Assign<M>]) -> Vec<Value> {
        let mut out: Vec<Value> = assigns.iter().map(|a| a.value.clone()).collect();
        if let Some(e) = &self.effective_filter() {
            e.bind(&mut out);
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

    fn build<D: Dialect>(&self, kind: Kind, assigns: &[Assign<M>]) -> Result<(std::sync::Arc<str>, Vec<Value>)> {
        if self.lock.is_some() && kind == Kind::Select && !D::ROW_LOCKS {
            return Err(Error::Unsupported(format!("row locks on {}", D::NAME)));
        }
        let sql = cache::sql_for::<M, D>(self.shape(kind, assigns), || self.render::<D>(kind, assigns));
        Ok((sql, self.args(kind, assigns)))
    }

    /// The SELECT statement and its arguments, for dialect `D`.
    pub fn to_sql<D: Dialect>(&self) -> Result<(String, Vec<Value>)> {
        let (s, a) = self.build::<D>(Kind::Select, &[])?;
        Ok((s.to_string(), a))
    }

    /// Every matching row. Runs the model's `after_find` hook on each.
    pub async fn all<E: Executor + ?Sized>(&self, db: &E) -> Result<Vec<M>> {
        let (sql, args) = self.build::<E::Dialect>(Kind::Select, &[])?;
        let mut out = db
            .query(&sql, &args)
            .await?
            .into_iter()
            .map(M::from_row)
            .collect::<Result<Vec<M>>>()?;
        for m in &mut out {
            m.__after_find(db).await?;
        }
        Ok(out)
    }

    /// The first matching row, if any. Applies `LIMIT 1`.
    pub async fn first<E: Executor + ?Sized>(&self, db: &E) -> Result<Option<M>> {
        let q = Select {
            limit: Some(1),
            ..self.clone()
        };
        Ok(q.all(db).await?.into_iter().next())
    }

    /// How many rows match.
    pub async fn count<E: Executor + ?Sized>(&self, db: &E) -> Result<i64> {
        let (sql, args) = self.build::<E::Dialect>(Kind::Count, &[])?;
        let rows = db.query(&sql, &args).await?;
        let v = rows
            .into_iter()
            .next()
            .and_then(|r| r.into_iter().next())
            .ok_or(Error::NotFound)?;
        Ok(i64::from_value(v)?)
    }

    /// Whether any row matches.
    pub async fn exists<E: Executor + ?Sized>(&self, db: &E) -> Result<bool> {
        Ok(self.clone().limit(1).count_limited(db).await? > 0)
    }

    async fn count_limited<E: Executor + ?Sized>(&self, db: &E) -> Result<i64> {
        // first() would run after_find hooks; existence needs none.
        let (sql, args) = self.build::<E::Dialect>(Kind::Select, &[])?;
        Ok(db.query(&sql, &args).await?.len() as i64)
    }

    /// Deletes the matching rows — on a soft-delete table, marks them
    /// deleted. Refuses a query with no filter: use [`Select::delete_all`]
    /// to say that is what you mean.
    pub async fn delete<E: Executor + ?Sized>(&self, db: &E) -> Result<u64> {
        if self.filter.is_none() {
            return Err(Error::Unsupported(
                "DELETE with no filter; call delete_all to delete every row".into(),
            ));
        }
        self.delete_all(db).await
    }

    /// Deletes (or, on a soft-delete table, marks deleted) the matching rows,
    /// every row if there is no filter.
    pub async fn delete_all<E: Executor + ?Sized>(&self, db: &E) -> Result<u64> {
        let kind = if M::TABLE.soft_delete().is_some() {
            Kind::SoftDelete
        } else {
            Kind::Delete
        };
        let q = if kind == Kind::SoftDelete {
            Select {
                deleted: Deleted::Exclude,
                ..self.clone()
            }
        } else {
            self.clone()
        };
        let (sql, args) = q.build::<E::Dialect>(kind, &[])?;
        db.execute(&sql, &args).await
    }

    /// Removes the matching rows for good, soft-delete table or not.
    /// Refuses a query with no filter.
    pub async fn force_delete<E: Executor + ?Sized>(&self, db: &E) -> Result<u64> {
        if self.filter.is_none() {
            return Err(Error::Unsupported("DELETE with no filter".into()));
        }
        let (sql, args) = self.build::<E::Dialect>(Kind::Delete, &[])?;
        db.execute(&sql, &args).await
    }

    /// Clears the soft-delete marker on the matching deleted rows.
    pub async fn restore<E: Executor + ?Sized>(&self, db: &E) -> Result<u64> {
        if M::TABLE.soft_delete().is_none() {
            return Err(Error::Unsupported(format!(
                "{} has no soft_delete column",
                M::TABLE.name
            )));
        }
        let q = Select {
            deleted: Deleted::Only,
            ..self.clone()
        };
        let (sql, args) = q.build::<E::Dialect>(Kind::Restore, &[])?;
        db.execute(&sql, &args).await
    }

    /// Sets columns on the matching rows. Refuses a query with no filter, as
    /// [`Select::delete`] does.
    pub async fn update<E: Executor + ?Sized>(&self, db: &E, set: Vec<Assign<M>>) -> Result<u64> {
        if self.filter.is_none() {
            return Err(Error::Unsupported("UPDATE with no filter".into()));
        }
        if set.is_empty() {
            return Ok(0);
        }
        let (sql, args) = self.build::<E::Dialect>(Kind::Update, &set)?;
        db.execute(&sql, &args).await
    }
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
